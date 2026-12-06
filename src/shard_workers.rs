//! Experimental fixed-count, topic-owned worker pool. Existing single-WAL
//! stores retain their original layout. Offline migration creates a separate root.
use crate::{
    engine::{Engine, Event},
    group_commit::{self, Admission, Settings, Work, CAPACITY},
    shard_router::ShardRouter,
    wal::{ensure_dir, sync_dir},
};
use fs2::FileExt;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{mpsc::SyncSender, Arc},
};
use tokio::sync::{Semaphore, TryAcquireError};

const INITIALIZING: &[u8] = b"NXSHD000\n";
const GLOBAL_CAP: usize = 128;

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub(crate) fn count_from_env() -> io::Result<usize> {
    match std::env::var("SPLAV_SHARDS") {
        Ok(raw) => raw
            .parse()
            .map_err(|_| invalid("SPLAV_SHARDS must be in 1..=64")),
        Err(std::env::VarError::NotPresent) => Ok(1),
        Err(e) => Err(io::Error::other(e)),
    }
}

pub(crate) struct ShardWorker {
    rejected: std::sync::atomic::AtomicU64,
    pub(crate) sender: SyncSender<Work>,
    capacity: Arc<Semaphore>,
}

impl ShardWorker {
    pub(crate) fn inflight(&self) -> usize {
        CAPACITY - self.capacity.available_permits()
    }
    pub(crate) fn rejected(&self) -> u64 {
        self.rejected.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn admit(&self, global: &Arc<Semaphore>) -> Result<Admission, TryAcquireError> {
        let result = (|| {
            let global = global.clone().try_acquire_owned()?;
            let local = self.capacity.clone().try_acquire_owned()?;
            Ok(Admission::new(global, Some(local)))
        })();
        if result.is_err() {
            self.rejected
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        result
    }
}

pub(crate) fn global_capacity(count: usize) -> usize {
    (CAPACITY * count).min(GLOBAL_CAP)
}

fn marker(count: usize) -> Vec<u8> {
    format!("NXSHD001\nfnv1a64-topic-v1\nshards={count}\n").into_bytes()
}

fn migrated_marker(count: usize, records: u64) -> Vec<u8> {
    format!("NXSHD002\nfnv1a64-topic-v1\nshards={count}\nsource_records={records}\n").into_bytes()
}

fn parse_marker(count: usize, bytes: &[u8]) -> io::Result<Option<u64>> {
    if bytes == marker(count) {
        return Ok(None);
    }
    let prefix = format!("NXSHD002\nfnv1a64-topic-v1\nshards={count}\nsource_records=");
    let records: u64 = std::str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.strip_prefix(prefix.as_str()))
        .and_then(|s| s.strip_suffix('\n'))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid("shard layout/count mismatch; migration required"))?;
    if records >= u64::MAX / 128 || bytes != migrated_marker(count, records) {
        return Err(invalid("invalid migrated layout marker"));
    }
    Ok(Some(records))
}

fn owner_marker(count: usize, id: usize, migration_base: Option<u64>) -> Vec<u8> {
    match migration_base {
        None => format!("NXOWN001\nfnv1a64-topic-v1\nshards={count}\nid={id}\n").into_bytes(),
        Some(records) => format!(
            "NXOWN002\nfnv1a64-topic-v1\nshards={count}\nid={id}\nsource_records={records}\n"
        )
        .into_bytes(),
    }
}

fn shard_dir(root: &Path, id: usize) -> PathBuf {
    root.join("shards").join(format!("{id:04}"))
}

fn regular(path: &Path) -> io::Result<()> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(invalid("expected regular storage file"));
    }
    Ok(())
}

fn directory(path: &Path) -> io::Result<()> {
    if !fs::symlink_metadata(path)?.is_dir() {
        return Err(invalid("expected storage directory"));
    }
    Ok(())
}

fn present(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn require_bytes(path: &Path, expected: &[u8]) -> io::Result<()> {
    regular(path)?;
    if fs::metadata(path)?.len() != expected.len() as u64 || fs::read(path)?.as_slice() != expected
    {
        return Err(invalid("unexpected storage marker"));
    }
    Ok(())
}

type OpenedEngines = (Vec<Engine>, Option<Arc<File>>);

fn open_engines(root: &Path, count: usize, audit: bool) -> io::Result<OpenedEngines> {
    open_engines_inner(root, count, audit, None)
}

fn open_engines_inner(
    root: &Path,
    count: usize,
    audit: bool,
    migration: Option<Vec<Event>>,
) -> io::Result<OpenedEngines> {
    let router = ShardRouter::new(count)?;
    if count == 1 {
        if migration.is_some() {
            return Err(invalid("migration requires at least two shards"));
        }
        if present(&root.join("shards"))? || present(&root.join("owner"))? {
            return Err(invalid(
                "sharded storage requires the original root and shard count",
            ));
        }
        return Ok((vec![Engine::open(root, audit)?], None));
    }

    ensure_dir(root)?;
    directory(root)?;
    let guard_path = root.join("events.wal");
    let fresh = !present(&guard_path)?;
    if migration.is_some() && !fresh {
        return Err(invalid("migration destination must be new"));
    }
    let mut guard = if fresh {
        if fs::read_dir(root)?.next().transpose()?.is_some() {
            return Err(invalid(
                "multi-shard initialization requires an empty data directory",
            ));
        }
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&guard_path)?
    } else {
        regular(&guard_path)?;
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&guard_path)?
    };
    // Same file and flock as the old single-WAL writer. A legacy binary cannot
    // acquire the lock during operation or interpret the committed shard magic.
    FileExt::try_lock_exclusive(&guard)?;
    let mut migration_base = migration.as_ref().map(|events| events.len() as u64);
    if migration_base.is_some_and(|records| records >= u64::MAX / 128) {
        return Err(invalid("migration source sequence too large"));
    }
    if fresh {
        if guard.metadata()?.len() != 0 {
            return Err(invalid("storage changed during initialization"));
        }
        guard.write_all(INITIALIZING)?;
        guard.sync_all()?;
        sync_dir(root)?;
        fs::create_dir(root.join("shards"))?;
        sync_dir(root)?;
    } else {
        if guard.metadata()?.len() > 128 {
            return Err(invalid(
                "legacy, incomplete or mismatched shard layout; refusing startup",
            ));
        }
        let mut bytes = Vec::new();
        (&mut guard).take(129).read_to_end(&mut bytes)?;
        migration_base = parse_marker(count, &bytes)?;
        if present(&root.join("segments"))?
            || present(&root.join(".segments-staging"))?
            || present(&root.join("owner"))?
        {
            return Err(invalid("conflicting storage layout"));
        }
        directory(&root.join("shards"))?;
        if fs::read_dir(root.join("shards"))?
            .collect::<io::Result<Vec<_>>>()?
            .len()
            != count
        {
            return Err(invalid("missing or unexpected shard directories"));
        }
        // Validate every shard before invoking any WAL recovery.
        for id in 0..count {
            let dir = shard_dir(root, id);
            directory(&dir)?;
            require_bytes(&dir.join("owner"), &owner_marker(count, id, migration_base))?;
            require_bytes(&dir.join("events.wal"), b"NXWAL003")?;
            directory(&dir.join("segments"))?;
        }
    }
    let mut engines = Vec::with_capacity(count);
    for id in 0..count {
        let dir = shard_dir(root, id);
        if fresh {
            fs::create_dir(&dir)?;
            sync_dir(&root.join("shards"))?;
            let mut owner = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(dir.join("owner"))?;
            owner.write_all(&owner_marker(count, id, migration_base))?;
            owner.sync_all()?;
            sync_dir(&dir)?;
        }
        let mut engine = Engine::open(&dir, audit)?;
        engine.bind_shard(router, id, migration_base.unwrap_or(0))?;
        engines.push(engine);
    }
    if let Some(events) = migration {
        Engine::import_history(events, &mut engines, router)?;
    }
    if let Some(records) = migration_base {
        let recovered = engines.iter().try_fold(0u64, |sum, engine| {
            sum.checked_add(engine.event_count())
                .ok_or_else(|| invalid("recovered record count overflow"))
        })?;
        if recovered < records || (fresh && recovered != records) {
            return Err(invalid("recovered history does not cover migration source"));
        }
    }
    if fresh {
        let expected = match migration_base {
            None => marker(count),
            Some(records) => migrated_marker(count, records),
        };
        // Publish the immutable topology only after every child WAL is durable.
        guard.seek(SeekFrom::Start(0))?;
        guard.write_all(&expected)?;
        guard.set_len(expected.len() as u64)?;
        guard.sync_all()?;
        sync_dir(root)?;
    }
    // An interrupted initialization is intentionally not resumed automatically.
    // The initializing marker makes the root fail closed.
    Ok((engines, Some(Arc::new(guard))))
}

/// Offline copy migration. Never replace, repair or remove source files.
/// After the initialization guard is synced, incomplete imports fail closed.
/// Never start a destination unless the migration reports success.
pub(crate) fn migrate_single(source: &Path, destination: &Path, count: usize) -> io::Result<u64> {
    ShardRouter::new(count)?;
    if count < 2 {
        return Err(invalid("migration requires 2..=64 shards"));
    }
    directory(source)?;
    let source = fs::canonicalize(source)?;
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let parent = fs::canonicalize(parent)?;
    let name = destination
        .file_name()
        .ok_or_else(|| invalid("missing destination name"))?;
    let destination = parent.join(name);
    if destination.starts_with(&source) || present(&destination)? {
        return Err(invalid(
            "destination must be a new directory outside source",
        ));
    }
    let (source_guard, events) = Engine::migration_source(&source)?;
    let records = events.len() as u64;
    // Atomic directory creation prevents accidental overwrite of a pre-existing path.
    fs::create_dir(&destination)?;
    sync_dir(&parent)?;
    let (engines, guard) = open_engines_inner(&destination, count, true, Some(events))?;
    drop(engines);
    drop(guard);
    drop(source_guard);
    Ok(records)
}

pub(crate) fn start(
    root: &Path,
    count: usize,
    audit: bool,
    settings: Settings,
) -> io::Result<Vec<ShardWorker>> {
    let (engines, guard) = open_engines(root, count, audit)?;
    engines
        .into_iter()
        .enumerate()
        .map(|(id, engine)| {
            let sender = group_commit::start(engine, settings, guard.clone(), id)?;
            Ok(ShardWorker {
                rejected: std::sync::atomic::AtomicU64::new(0),
                sender,
                capacity: Arc::new(Semaphore::new(CAPACITY)),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!(
                    "splav-shards-{}-{}",
                    std::process::id(),
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_nanos()
                )))
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn fixed_layout_reopens_and_rejects_count_changes_and_second_owner() {
        let root = Temp::new();
        let (engines, guard) = open_engines(&root.0, 4, true).unwrap();
        assert_eq!(engines.len(), 4);
        assert!(open_engines(&root.0, 4, true).is_err());
        drop(engines);
        drop(guard);
        assert!(open_engines(&root.0, 1, true).is_err());
        assert!(open_engines(&root.0, 2, true).is_err());
        assert!(Engine::open(&root.0, true).is_err());
        assert!(open_engines(&root.0, 4, true).is_ok());
    }
    #[test]
    fn legacy_and_incomplete_layouts_are_not_reinitialized() {
        let root = Temp::new();
        drop(Engine::open(&root.0, true).unwrap());
        let before = fs::read(root.0.join("events.wal")).unwrap();
        assert!(open_engines(&root.0, 2, true).is_err());
        assert_eq!(fs::read(root.0.join("events.wal")).unwrap(), before);
        let incomplete = Temp::new();
        fs::create_dir(&incomplete.0).unwrap();
        fs::write(incomplete.0.join("events.wal"), INITIALIZING).unwrap();
        assert!(open_engines(&incomplete.0, 2, true).is_err());
        assert!(open_engines(&incomplete.0, 1, true).is_err());
    }
    #[test]
    fn missing_or_swapped_shards_fail_closed() {
        let root = Temp::new();
        drop(open_engines(&root.0, 2, true).unwrap());
        let a = shard_dir(&root.0, 0);
        let b = shard_dir(&root.0, 1);
        let tmp = root.0.join("swap");
        fs::rename(&a, &tmp).unwrap();
        fs::rename(&b, &a).unwrap();
        fs::rename(&tmp, &b).unwrap();
        assert!(open_engines(&root.0, 2, true).is_err());
        fs::remove_dir_all(&a).unwrap();
        assert!(open_engines(&root.0, 2, true).is_err());
        assert!(!a.exists());
    }
    #[test]
    fn independent_workers_fence_only_misrouted_owner() {
        use crate::engine::{Actor, Principal, Role};
        use crate::group_commit::CommandJob;
        use serde_json::json;
        let root = Temp::new();
        let workers = start(&root.0, 2, true, Settings::from_env().unwrap()).unwrap();
        let router = ShardRouter::new(2).unwrap();
        let topic = (0..100)
            .map(|i| format!("topic-{i}"))
            .find(|t| router.owner(t) == 1)
            .unwrap();
        let global = Arc::new(Semaphore::new(global_capacity(2)));
        let enqueue = |worker: &ShardWorker, value: serde_json::Value| {
            let (reply, receiver) = tokio::sync::oneshot::channel();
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
            let job = CommandJob {
                actor,
                command: serde_json::from_value(value).unwrap(),
                reply,
                permit: worker.admit(&global).unwrap(),
            };
            assert!(worker.sender.try_send(Work::Command(Box::new(job))).is_ok());
            receiver
        };
        let wrong = enqueue(&workers[0], json!({"op":"create_topic","topic":topic}));
        let right = enqueue(&workers[1], json!({"op":"create_topic","topic":topic}));
        assert!(matches!(wrong.blocking_recv(), Ok(Err(e)) if e.status == 503));
        assert!(matches!(right.blocking_recv(), Ok(Ok(_))));
        let publish = enqueue(
            &workers[1],
            json!({"op":"publish","topic":topic,"idempotency_key":"k","payload":1}),
        );
        assert!(matches!(publish.blocking_recv(), Ok(Ok(v)) if v["offset"] == 0));
    }
    #[test]
    fn admission_is_bounded_per_shard_and_globally() {
        let (sender, _receiver) = std::sync::mpsc::sync_channel(CAPACITY);
        let worker = ShardWorker {
            rejected: std::sync::atomic::AtomicU64::new(0),
            sender: sender.clone(),
            capacity: Arc::new(Semaphore::new(CAPACITY)),
        };
        let other = ShardWorker {
            rejected: std::sync::atomic::AtomicU64::new(0),
            sender,
            capacity: Arc::new(Semaphore::new(CAPACITY)),
        };
        let global = Arc::new(Semaphore::new(CAPACITY + 1));
        let permits: Vec<_> = (0..CAPACITY)
            .map(|_| worker.admit(&global).unwrap())
            .collect();
        assert!(worker.admit(&global).is_err());
        assert_eq!(global.available_permits(), 1);
        let last = other.admit(&global).unwrap();
        assert!(other.admit(&global).is_err());
        drop(last);
        drop(permits);
        assert_eq!(global.available_permits(), CAPACITY + 1);
        assert_eq!(worker.capacity.available_permits(), CAPACITY);
        assert_eq!(global_capacity(64), 128);
    }
}

#[cfg(test)]
mod migration_tests {
    use super::*;
    use crate::engine::{Actor, Principal, Role};
    use serde_json::{json, Value};
    use std::time::{SystemTime, UNIX_EPOCH};

    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "splav-migration-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            fs::create_dir(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn run(engine: &mut Engine, command: Value) -> Value {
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
        let result = engine.execute_pending(actor, serde_json::from_value(command).unwrap());
        assert!(engine.finish_batch());
        match result {
            Ok(v) => v,
            Err(e) => panic!("{}: {}", e.status, e.message),
        }
    }
    #[test]
    fn offline_migration_preserves_active_receipts_and_topic_state() {
        let tmp = Temp::new();
        let source = tmp.0.join("source");
        let destination = tmp.0.join("destination");
        let router = ShardRouter::new(2).unwrap();
        let topic = (0..20)
            .map(|i| format!("topic-{i}"))
            .find(|t| router.owner(t) == 1)
            .unwrap();
        let mut old = Engine::open(&source, true).unwrap();
        run(&mut old, json!({"op":"create_topic","topic":topic}));
        run(
            &mut old,
            json!({"op":"create_subscription","topic":topic,"subscription":"q","mode":"queue","lease_ms":3600000}),
        );
        run(
            &mut old,
            json!({"op":"create_subscription","topic":topic,"subscription":"s","mode":"stream"}),
        );
        for i in 0..3 {
            run(
                &mut old,
                json!({"op":"publish","topic":topic,"idempotency_key":format!("k-{i}"),"payload":i}),
            );
        }
        run(
            &mut old,
            json!({"op":"commit","topic":topic,"subscription":"s","expected":0,"next":1}),
        );
        let lease = run(
            &mut old,
            json!({"op":"poll","topic":topic,"subscription":"q"}),
        );
        run(&mut old, json!({"op":"overview"}));
        let original_count = old.event_count();
        drop(old);
        let guard = fs::read(source.join("events.wal")).unwrap();
        let segment = source.join("segments/00000000000000000000.seg");
        let before = fs::read(&segment).unwrap();
        assert_eq!(
            migrate_single(&source, &destination, 2).unwrap(),
            original_count
        );
        assert_eq!(fs::read(source.join("events.wal")).unwrap(), guard);
        assert_eq!(fs::read(segment).unwrap(), before);
        let (mut engines, lock) = open_engines(&destination, 2, true).unwrap();
        assert_eq!(
            engines.iter().map(Engine::event_count).sum::<u64>(),
            original_count
        );
        let e = &mut engines[1];
        let duplicate = run(
            e,
            json!({"op":"publish","topic":topic,"idempotency_key":"k-0","payload":0}),
        );
        assert_eq!(duplicate["duplicate"], true);
        let fetched = run(e, json!({"op":"fetch","topic":topic,"subscription":"s"}));
        assert_eq!(fetched["cursor"], 1);
        run(
            e,
            json!({"op":"ack","topic":topic,"subscription":"q","offset":0,"receipt":lease["receipt"]}),
        );
        let new_lease = run(e, json!({"op":"poll","topic":topic,"subscription":"q"}));
        assert_eq!(new_lease["message"]["offset"], 1);
        assert!(new_lease["receipt"].as_u64().unwrap() > original_count);
        drop(engines);
        drop(lock);
        assert!(open_engines(&destination, 2, true).is_ok());
        assert!(open_engines(&destination, 4, true).is_err());
    }
    #[test]
    fn offline_migration_rejects_live_source_existing_target_and_partial_tail() {
        let tmp = Temp::new();
        let source = tmp.0.join("source");
        let destination = tmp.0.join("destination");
        let old = Engine::open(&source, true).unwrap();
        assert!(migrate_single(&source, &destination, 2).is_err());
        assert!(!destination.exists());
        drop(old);
        fs::create_dir(&destination).unwrap();
        assert!(migrate_single(&source, &destination, 2).is_err());
        assert!(migrate_single(&source, &source.join("nested"), 2).is_err());
        let new = tmp.0.join("new");
        let segment = source.join("segments/00000000000000000000.seg");
        OpenOptions::new()
            .append(true)
            .open(&segment)
            .unwrap()
            .write_all(b"partial")
            .unwrap();
        let bytes = fs::read(&segment).unwrap();
        assert!(migrate_single(&source, &new, 2).is_err());
        assert!(!new.exists());
        assert_eq!(fs::read(segment).unwrap(), bytes);
    }
    #[test]
    fn migrated_marker_rejects_changed_base_and_incomplete_destination() {
        let tmp = Temp::new();
        let source = tmp.0.join("source");
        let destination = tmp.0.join("destination");
        drop(Engine::open(&source, true).unwrap());
        migrate_single(&source, &destination, 2).unwrap();
        fs::write(destination.join("events.wal"), migrated_marker(2, 1)).unwrap();
        assert!(open_engines(&destination, 2, true).is_err());
        fs::write(destination.join("events.wal"), INITIALIZING).unwrap();
        assert!(open_engines(&destination, 2, true).is_err());
    }
}
