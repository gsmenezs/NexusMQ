mod binary;
mod engine;
mod global_ops;
mod group_commit;
mod shard_router;
mod shard_workers;
use shard_router::{Route, ShardRouter};
mod wal;
use axum::{
    extract::{ConnectInfo, DefaultBodyLimit, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use engine::{Actor, Command, Failure, Principal, Role};
use group_commit::{CommandJob, Settings, Work};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    net::SocketAddr,
    sync::{mpsc::TrySendError, Arc},
};
use subtle::ConstantTimeEq;
use tokio::sync::{oneshot, Semaphore};

#[derive(Clone)]
struct App {
    router: ShardRouter,
    workers: Arc<Vec<shard_workers::ShardWorker>>,
    global_queries: Arc<Semaphore>,
    principals: Arc<Vec<(Principal, [u8; 32])>>,
    capacity: Arc<Semaphore>,
}
impl App {
    fn worker_for(&self, command: &Command) -> Option<&shard_workers::ShardWorker> {
        match self.router.route(command) {
            Route::Shard(id) => self.workers.get(id),
            Route::Global if self.workers.len() == 1 => self.workers.first(),
            Route::Global => None,
        }
    }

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
    if app.workers.len() > 1 && app.router.route(&cmd) == Route::Global {
        return match global_ops::command(&app, actor, cmd).await {
            Ok(value) => ([(header::CACHE_CONTROL, "no-store")], Json(value)).into_response(),
            Err(failure) => error(failure),
        };
    }

    let Some(worker) = app.worker_for(&cmd) else {
        // Do not return a misleading partial global result in multi-shard mode.
        return error(match actor.principal.as_ref() {
            None => Failure::new(401, "authentication required"),
            Some(p) if !cmd.allowed(p) => Failure::new(403, "forbidden"),
            Some(_) => Failure::new(
                503,
                "global operations unavailable in experimental multi-shard mode",
            ),
        });
    };
    let permit = match worker.admit(&app.capacity) {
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
    if let Err(failure) = worker.sender.try_send(work) {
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
    if app.workers.len() != 1 {
        return match global_ops::metrics(&app).await {
            Ok(value) => (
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
            Err(failure) => error(failure),
        };
    }
    let worker = &app.workers[0];
    let permit = match worker.admit(&app.capacity) {
        Ok(permit) => permit,
        Err(_) => return error(Failure::new(503, "busy")),
    };
    let (reply, receiver) = oneshot::channel();
    if let Err(failure) = worker.sender.try_send(Work::Metrics { reply, permit }) {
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
    let mut args = std::env::args_os().skip(1);
    if let Some(command) = args.next() {
        if command != "migrate-single-to-shards" {
            return Err(
                "usage: nexusmq [migrate-single-to-shards SOURCE DESTINATION SHARDS]".into(),
            );
        }
        let source = args.next().ok_or("missing source data directory")?;
        let destination = args.next().ok_or("missing destination data directory")?;
        let count = args.next().ok_or("missing shard count")?;
        let count: usize = count.to_str().ok_or("invalid shard count")?.parse()?;
        if args.next().is_some() {
            return Err("unexpected migration argument".into());
        }
        let records = shard_workers::migrate_single(
            std::path::Path::new(&source),
            std::path::Path::new(&destination),
            count,
        )?;
        println!("PASS: OFFLINE SHARD MIGRATION; records={records}; shards={count}");
        return Ok(());
    }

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
    let count = shard_workers::count_from_env()?;
    let router = ShardRouter::new(count)?;
    let workers = shard_workers::start(
        std::path::Path::new(&data),
        count,
        audit,
        Settings::from_env()?,
    )?;
    let state = App {
        router,
        workers: Arc::new(workers),
        global_queries: Arc::new(Semaphore::new(1)),
        principals: Arc::new(resolved),
        capacity: Arc::new(Semaphore::new(shard_workers::global_capacity(count))),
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
    eprintln!("NexusMQ alpha local-only at http://{addr}; audit={audit}; shards={count}");
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}
