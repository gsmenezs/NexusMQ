//! Single-owner coordinator. Replies are released only after the batch is durable.
use crate::engine::{Actor, Command, Engine, Failure};
use serde_json::Value;
use std::{
    io,
    sync::mpsc::{self, Receiver, SyncSender},
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, OwnedSemaphorePermit};

pub const CAPACITY: usize = 32;

pub struct Settings {
    max_batch: usize,
    wait: Duration,
}

impl Settings {
    pub fn from_env() -> io::Result<Self> {
        fn setting(name: &str, default: usize, min: usize, max: usize) -> io::Result<usize> {
            let invalid = || {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{name} must be an integer in {min}..={max}"),
                )
            };
            match std::env::var(name) {
                Ok(raw) => raw
                    .parse::<usize>()
                    .ok()
                    .filter(|n| (min..=max).contains(n))
                    .ok_or_else(invalid),
                Err(std::env::VarError::NotPresent) => Ok(default),
                Err(_) => Err(invalid()),
            }
        }
        Ok(Self {
            max_batch: setting("NEXUS_GROUP_MAX_BATCH", 32, 1, CAPACITY)?,
            wait: Duration::from_micros(setting("NEXUS_GROUP_WAIT_US", 0, 0, 2000)? as u64),
        })
    }
}

pub struct CommandJob {
    pub actor: Actor,
    pub command: Command,
    pub reply: oneshot::Sender<Result<Value, Failure>>,
    // Keep admission reserved even if the HTTP client disconnects.
    pub permit: OwnedSemaphorePermit,
}

pub enum Work {
    Command(Box<CommandJob>),
    Metrics {
        reply: oneshot::Sender<Result<String, Failure>>,
        permit: OwnedSemaphorePermit,
    },
}

pub fn start(engine: Engine, settings: Settings) -> io::Result<SyncSender<Work>> {
    let (tx, rx) = mpsc::sync_channel(CAPACITY);
    let _worker = std::thread::Builder::new()
        .name("nexus-commit".into())
        .spawn(move || run(engine, &rx, settings))?;
    Ok(tx)
}

fn run(mut engine: Engine, rx: &Receiver<Work>, settings: Settings) {
    let mut pending = None;
    while let Some(work) = pending.take().or_else(|| rx.recv().ok()) {
        match work {
            Work::Metrics { reply, permit } => {
                let _ = reply.send(engine.metrics());
                drop(permit);
            }
            Work::Command(first) => {
                let deadline = Instant::now() + settings.wait;
                let mut batch = vec![*first];
                while batch.len() < settings.max_batch {
                    let next = if settings.wait.is_zero() {
                        rx.try_recv().ok()
                    } else {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            break;
                        }
                        rx.recv_timeout(remaining).ok()
                    };
                    match next {
                        Some(Work::Command(job)) => batch.push(*job),
                        Some(other) => {
                            pending = Some(other);
                            break;
                        }
                        None => break,
                    }
                }
                let (commands, replies): (Vec<_>, Vec<_>) = batch
                    .into_iter()
                    .map(|job| ((job.actor, job.command), (job.reply, job.permit)))
                    .unzip();
                let results = engine.execute_batch(commands);
                for ((reply, permit), result) in replies.into_iter().zip(results) {
                    let _ = reply.send(result);
                    drop(permit);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Principal, Role};
    use serde_json::json;
    use std::{
        fs,
        sync::Arc,
        time::{SystemTime, UNIX_EPOCH},
    };
    use tokio::sync::Semaphore;

    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn coordinator_groups_commands_and_keeps_metrics_barrier() {
        let dir = Temp(std::env::temp_dir().join(format!("nexus-group-test-{}-{}",
            std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos())));
        let engine = Engine::open(&dir.0, true).unwrap();
        let (tx, rx) = mpsc::sync_channel(CAPACITY);
        let capacity = Arc::new(Semaphore::new(CAPACITY));
        let enqueue = |command| {
            let (reply, receiver) = oneshot::channel();
            let actor = Actor {
                principal: Some(Principal {
                    id: "admin".into(),
                    application: "test".into(),
                    platform: "test".into(),
                    role: Role::Admin,
                    destinations: vec!["*".into()],
                    token_env: "TEST".into(),
                }),
                peer_ip: "127.0.0.1".into(),
            };
            assert!(tx
                .try_send(Work::Command(Box::new(CommandJob {
                    actor,
                    command,
                    reply,
                    permit: capacity.clone().try_acquire_owned().unwrap(),
                })))
                .is_ok());
            receiver
        };
        let create = enqueue(
            serde_json::from_value(json!({"op":"create_topic","topic":"payments"})).unwrap(),
        );
        let first = enqueue(
            serde_json::from_value(
                json!({"op":"publish","topic":"payments","idempotency_key":"a","payload":1}),
            )
            .unwrap(),
        );
        let (reply, metrics) = oneshot::channel();
        assert!(tx
            .try_send(Work::Metrics {
                reply,
                permit: capacity.clone().try_acquire_owned().unwrap()
            })
            .is_ok());
        let second = enqueue(
            serde_json::from_value(
                json!({"op":"publish","topic":"payments","idempotency_key":"b","payload":2}),
            )
            .unwrap(),
        );
        drop(tx);
        run(
            engine,
            &rx,
            Settings {
                max_batch: CAPACITY,
                wait: Duration::ZERO,
            },
        );
        assert!(matches!(create.blocking_recv(), Ok(Ok(_))));
        assert!(matches!(first.blocking_recv(), Ok(Ok(v)) if v["offset"] == 0));
        assert!(matches!(second.blocking_recv(), Ok(Ok(v)) if v["offset"] == 1));
        let metrics = metrics
            .blocking_recv()
            .unwrap()
            .unwrap_or_else(|_| panic!("metrics failed"));
        assert!(metrics.contains("nexus_wal_syncs_total 1\n"));
        assert!(metrics.contains("nexus_wal_synced_events_total 2\n"));
        assert!(metrics.contains("nexus_wal_max_batch_events 2\n"));
        assert_eq!(capacity.available_permits(), CAPACITY);
    }
}
