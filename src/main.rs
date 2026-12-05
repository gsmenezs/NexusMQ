mod binary;
mod engine;
mod group_commit;
mod wal;
use axum::{
    extract::{ConnectInfo, DefaultBodyLimit, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use engine::{Actor, Command, Engine, Failure, Principal, Role};
use group_commit::{CommandJob, Settings, Work, CAPACITY};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{
        mpsc::{SyncSender, TrySendError},
        Arc,
    },
};
use subtle::ConstantTimeEq;
use tokio::sync::{oneshot, Semaphore};

#[derive(Clone)]
struct App {
    worker: SyncSender<Work>,
    principals: Arc<Vec<(Principal, [u8; 32])>>,
    capacity: Arc<Semaphore>,
}
impl App {
    fn authenticate(&self, headers: &HeaderMap, peer: SocketAddr) -> Actor {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|h| h.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        let digest: [u8; 32] = Sha256::digest(token.unwrap_or("").as_bytes()).into();
        let principal = self
            .principals
            .iter()
            .find(|(_, h)| bool::from(h.ct_eq(&digest)))
            .map(|(p, _)| p.clone());
        Actor {
            principal,
            peer_ip: peer.ip().to_string(),
        }
    }
}
fn error(f: Failure) -> Response {
    (
        StatusCode::from_u16(f.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        Json(json!({"error":f.message})),
    )
        .into_response()
}
fn admission_error(failure: TrySendError<Work>) -> Response {
    match failure {
        TrySendError::Full(_) => error(Failure::new(503, "busy; retry with backoff")),
        TrySendError::Disconnected(_) => error(Failure::new(503, "worker unavailable")),
    }
}
async fn command(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(cmd): Json<Command>,
) -> Response {
    let actor = app.authenticate(&headers, peer);
    let permit = match app.capacity.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => return error(Failure::new(503, "busy; retry with backoff")),
    };
    let (reply, receiver) = oneshot::channel();
    let work = Work::Command(Box::new(CommandJob {
        actor,
        command: cmd,
        reply,
        permit,
    }));
    if let Err(failure) = app.worker.try_send(work) {
        return admission_error(failure);
    }
    match receiver.await {
        Ok(Ok(value)) => ([(header::CACHE_CONTROL, "no-store")], Json(value)).into_response(),
        Ok(Err(failure)) => error(failure),
        Err(_) => error(Failure::new(
            503,
            "worker unavailable; outcome may be unknown",
        )),
    }
}
async fn metrics(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    let actor = app.authenticate(&headers, peer);
    match actor.principal.as_ref().map(|p| p.role) {
        Some(Role::Metrics | Role::Admin) => {}
        None => return error(Failure::new(401, "authentication required")),
        _ => return error(Failure::new(403, "forbidden")),
    }
    let permit = match app.capacity.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => return error(Failure::new(503, "busy")),
    };
    let (reply, receiver) = oneshot::channel();
    if let Err(failure) = app.worker.try_send(Work::Metrics { reply, permit }) {
        return admission_error(failure);
    }
    match receiver.await {
        Ok(Ok(value)) => (
            [
                (
                    header::CONTENT_TYPE,
                    "text/plain; version=0.0.4; charset=utf-8",
                ),
                (header::CACHE_CONTROL, "no-store"),
            ],
            value,
        )
            .into_response(),
        Ok(Err(failure)) => error(failure),
        Err(_) => error(Failure::new(503, "worker unavailable")),
    }
}
async fn index() -> impl IntoResponse {
    ([(header::CONTENT_SECURITY_POLICY,"default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"),(header::CACHE_CONTROL,"no-store"),(header::X_CONTENT_TYPE_OPTIONS,"nosniff")],Html(include_str!("../console/index.html")))
}
async fn js() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "application/javascript"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        include_str!("../console/app.js"),
    )
}
async fn css() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/css"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        include_str!("../console/style.css"),
    )
}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config =
        std::env::var("NEXUS_PRINCIPALS").unwrap_or_else(|_| "config/principals.json".into());
    let principals: Vec<Principal> = serde_json::from_slice(&std::fs::read(config)?)?;
    let mut identities = HashSet::new();
    let mut hashes = HashSet::new();
    let mut resolved = Vec::new();
    for p in principals {
        p.validate().map_err(|e| std::io::Error::other(e.message))?;
        if !identities.insert(p.id.clone()) {
            return Err("duplicate principal id".into());
        }
        let secret = std::env::var(&p.token_env)?;
        if secret.len() < 32 {
            return Err("tokens must contain at least 32 characters".into());
        }
        let digest: [u8; 32] = Sha256::digest(secret.as_bytes()).into();
        if !hashes.insert(digest) {
            return Err("duplicate token".into());
        }
        resolved.push((p, digest));
    }
    if resolved.is_empty() {
        return Err("no principals configured".into());
    }
    let addr: SocketAddr = std::env::var("NEXUS_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    if !addr.ip().is_loopback() {
        return Err("alpha is local only; TLS/network policy not implemented".into());
    }
    let audit = match std::env::var("NEXUS_AUDIT")
        .unwrap_or_else(|_| "true".into())
        .as_str()
    {
        "true" => true,
        "false" => false,
        _ => return Err("NEXUS_AUDIT must be true or false".into()),
    };
    let data = std::env::var("NEXUS_DATA").unwrap_or_else(|_| "data".into());
    let engine = Engine::open(std::path::Path::new(&data), audit)?;
    let worker = group_commit::start(engine, Settings::from_env()?)?;
    let state = App {
        worker,
        principals: Arc::new(resolved),
        capacity: Arc::new(Semaphore::new(CAPACITY)),
    };
    let app = Router::new()
        .route("/", get(index))
        .route("/app.js", get(js))
        .route("/style.css", get(css))
        .route("/v1/command", post(command))
        .route("/metrics", get(metrics))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    eprintln!("NexusMQ alpha local-only at http://{addr}; audit={audit}");
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}
