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

#[derive(Clone, Copy)]
pub struct Settings {
    max_batch: usize,
    max_bytes: u64,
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
            max_bytes: setting(
                "NEXUS_GROUP_MAX_BYTES",
                2 * 1024 * 1024,
                1,
                64 * 1024 * 1024,
            )? as u64,
            wait: Duration::from_micros(setting("NEXUS_GROUP_WAIT_US", 0, 0, 2000)? as u64),
        })
    }
}

pub struct Admission {
    _global: OwnedSemaphorePermit,
    _local: Option<OwnedSemaphorePermit>,
}
impl Admission {
    pub(crate) fn new(global: OwnedSemaphorePermit, local: Option<OwnedSemaphorePermit>) -> Self {
        Self {
            _global: global,
            _local: local,
        }
    }
}

pub struct CommandJob {
    pub actor: Actor,
    pub command: Command,
    pub reply: oneshot::Sender<Result<Value, Failure>>,
    // Keep admission reserved even if the HTTP client disconnects.
    pub permit: Admission,
}

pub enum Work {
    GlobalRead(Box<CommandJob>),
    Command(Box<CommandJob>),
    Metrics {
        reply: oneshot::Sender<Result<String, Failure>>,
        permit: Admission,
    },
}

pub fn start(
    engine: Engine,
    settings: Settings,
    layout_guard: Option<std::sync::Arc<std::fs::File>>,
    shard_id: usize,
) -> io::Result<SyncSender<Work>> {
    let (tx, rx) = mpsc::sync_channel(CAPACITY);
    let _worker = std::thread::Builder::new()
        .name(format!("nexus-commit-{shard_id}"))
        .spawn(move || {
            // Keep the root lock until this engine and all its queued work are dropped.
            let _layout_guard = layout_guard;
            run(engine, &rx, settings);
        })?;
    Ok(tx)
}

#[derive(Clone, Copy)]
enum CloseReason {
    Bytes,
    Commands,
    Drained,
    Deadline,
    Metrics,
}

#[derive(Default)]
struct BatchStats {
    bytes: u64,
    commands: u64,
    drained: u64,
    deadline: u64,
    metrics: u64,
}
impl BatchStats {
    fn record(&mut self, reason: CloseReason) {
        let count = match reason {
            CloseReason::Bytes => &mut self.bytes,
            CloseReason::Commands => &mut self.commands,
            CloseReason::Drained => &mut self.drained,
            CloseReason::Deadline => &mut self.deadline,
            CloseReason::Metrics => &mut self.metrics,
        };
        *count = count.saturating_add(1);
    }
    fn metrics(&self, settings: &Settings) -> String {
        format!(concat!(
            "# TYPE nexus_group_target_bytes gauge\nnexus_group_target_bytes {}\n",
            "# TYPE nexus_group_closed_by_bytes_total counter\nnexus_group_closed_by_bytes_total {}\n",
            "# TYPE nexus_group_closed_by_commands_total counter\nnexus_group_closed_by_commands_total {}\n",
            "# TYPE nexus_group_closed_by_drained_total counter\nnexus_group_closed_by_drained_total {}\n",
            "# TYPE nexus_group_closed_by_deadline_total counter\nnexus_group_closed_by_deadline_total {}\n",
            "# TYPE nexus_group_closed_by_metrics_total counter\nnexus_group_closed_by_metrics_total {}\n"
        ), settings.max_bytes, self.bytes, self.commands, self.drained, self.deadline, self.metrics)
    }
}

type PendingReply = (
    oneshot::Sender<Result<Value, Failure>>,
    Admission,
    Result<Value, Failure>,
);

fn finish(
    engine: &mut Engine,
    replies: &mut Vec<PendingReply>,
    stats: &mut BatchStats,
    reason: CloseReason,
) {
    if replies.is_empty() {
        return;
    }
    let durable = engine.finish_batch();
    if durable {
        stats.record(reason);
    }
    for (reply, permit, result) in replies.drain(..) {
        let answer = if durable {
            result
        } else {
            Err(Failure::new(
                503,
                "storage unavailable; outcome may be unknown; restart required",
            ))
        };
        let _ = reply.send(answer);
        drop(permit);
    }
}

fn run(mut engine: Engine, rx: &Receiver<Work>, settings: Settings) {
    let mut pending = None;
    let mut stats = BatchStats::default();
    while let Some(work) = pending.take().or_else(|| rx.recv().ok()) {
        match work {
            Work::GlobalRead(job) => {
                let CommandJob {
                    actor,
                    command,
                    reply,
                    permit,
                } = *job;
                let _ = reply.send(engine.global_read(&actor, &command));
                drop(permit);
            }
            Work::Metrics { reply, permit } => {
                let _ = reply.send(engine.metrics().map(|mut text| {
                    text.push_str(&stats.metrics(&settings));
                    text
                }));
                drop(permit);
            }
            Work::Command(first) => {
                // Preserve the previous opportunistic collection strategy.
                let deadline = Instant::now() + settings.wait;
                let mut batch = vec![*first];
                let mut reason = CloseReason::Commands;
                while batch.len() < settings.max_batch {
                    let next = if settings.wait.is_zero() {
                        rx.try_recv().ok()
                    } else {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            reason = CloseReason::Deadline;
                            break;
                        }
                        rx.recv_timeout(remaining).ok()
                    };
                    match next {
                        Some(Work::Command(job)) => batch.push(*job),
                        Some(other) => {
                            pending = Some(other);
                            reason = CloseReason::Metrics;
                            break;
                        }
                        None => {
                            reason = if settings.wait.is_zero() {
                                CloseReason::Drained
                            } else {
                                CloseReason::Deadline
                            };
                            break;
                        }
                    }
                }
                // Charge actual encoded WAL frame bytes exactly once, including
                // audit and activity. A command is indivisible: the threshold
                // can be exceeded by at most the final command's frame.
                let mut replies = Vec::with_capacity(batch.len());
                for job in batch {
                    let result = engine.execute_pending(job.actor, job.command);
                    replies.push((job.reply, job.permit, result));
                    if engine.pending_bytes() >= settings.max_bytes {
                        finish(&mut engine, &mut replies, &mut stats, CloseReason::Bytes);
                    }
                }
                finish(&mut engine, &mut replies, &mut stats, reason);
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
                    permit: Admission::new(capacity.clone().try_acquire_owned().unwrap(), None),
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
                permit: Admission::new(capacity.clone().try_acquire_owned().unwrap(), None)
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
                max_bytes: 128 * 1024,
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
    #[test]
    fn byte_target_splits_collected_commands_and_keeps_fifo() {
        let dir = Temp(std::env::temp_dir().join(format!("nexus-byte-test-{}-{}",
            std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos())));
        let engine = Engine::open(&dir.0, true).unwrap();
        let (tx, rx) = mpsc::sync_channel(CAPACITY);
        let capacity = Arc::new(Semaphore::new(CAPACITY));
        let enqueue = |value: Value| {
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
                    command: serde_json::from_value(value).unwrap(),
                    reply,
                    permit: Admission::new(capacity.clone().try_acquire_owned().unwrap(), None),
                })))
                .is_ok());
            receiver
        };
        let create = enqueue(json!({"op":"create_topic","topic":"payments"}));
        let first = enqueue(
            json!({"op":"publish","topic":"payments","idempotency_key":"a","payload":"x".repeat(8000)}),
        );
        let second = enqueue(
            json!({"op":"publish","topic":"payments","idempotency_key":"b","payload":"y".repeat(8000)}),
        );
        let third =
            enqueue(json!({"op":"publish","topic":"payments","idempotency_key":"c","payload":3}));
        let (reply, metrics) = oneshot::channel();
        assert!(tx
            .try_send(Work::Metrics {
                reply,
                permit: Admission::new(capacity.clone().try_acquire_owned().unwrap(), None)
            })
            .is_ok());
        let fourth =
            enqueue(json!({"op":"publish","topic":"payments","idempotency_key":"d","payload":4}));
        drop(tx);
        run(
            engine,
            &rx,
            Settings {
                max_batch: CAPACITY,
                max_bytes: 4096,
                wait: Duration::ZERO,
            },
        );
        assert!(matches!(create.blocking_recv(), Ok(Ok(_))));
        for (offset, response) in [first, second, third, fourth].into_iter().enumerate() {
            assert!(matches!(response.blocking_recv(), Ok(Ok(v)) if v["offset"] == offset as u64));
        }
        let text = metrics
            .blocking_recv()
            .unwrap()
            .unwrap_or_else(|_| panic!("metrics failed"));
        assert!(text.contains("nexus_wal_syncs_total 3\n"));
        assert!(text.contains("nexus_wal_synced_events_total 4\n"));
        assert!(text.contains("nexus_wal_max_batch_events 2\n"));
        assert!(text.contains("nexus_group_closed_by_bytes_total 2\n"));
        assert!(text.contains("nexus_group_closed_by_metrics_total 1\n"));
        assert!(text.contains("nexus_group_target_bytes 4096\n"));
        assert_eq!(capacity.available_permits(), CAPACITY);
    }
}
