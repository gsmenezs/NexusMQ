use crate::wal::Wal;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

pub struct Failure {
    pub status: u16,
    pub message: String,
}
impl Failure {
    pub fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}
type Result<T> = std::result::Result<T, Failure>;
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}
fn valid(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
fn bad(s: &str) -> Failure {
    Failure::new(400, s)
}
fn missing() -> Failure {
    Failure::new(404, "destination or subscription not found")
}
fn conflict(s: &str) -> Failure {
    Failure::new(409, s)
}
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Admin,
    Publisher,
    Consumer,
    Viewer,
    Auditor,
    Metrics,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Principal {
    pub id: String,
    pub application: String,
    pub platform: String,
    pub role: Role,
    pub destinations: Vec<String>,
    pub token_env: String,
}
impl Principal {
    pub fn validate(&self) -> Result<()> {
        if !valid(&self.id)
            || !valid(&self.application)
            || !valid(&self.platform)
            || !self.destinations.iter().all(|d| d == "*" || valid(d))
        {
            return Err(bad("invalid principal metadata"));
        }
        Ok(())
    }
}
#[derive(Clone)]
pub struct Actor {
    pub principal: Option<Principal>,
    pub peer_ip: String,
}
#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Queue,
    Stream,
}
#[derive(Clone, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    CreateTopic {
        topic: String,
    },
    CreateSubscription {
        topic: String,
        subscription: String,
        mode: Mode,
        max_attempts: Option<u32>,
        lease_ms: Option<u64>,
        retry_ms: Option<u64>,
    },
    Publish {
        topic: String,
        idempotency_key: String,
        payload: Value,
    },
    Poll {
        topic: String,
        subscription: String,
    },
    Ack {
        topic: String,
        subscription: String,
        offset: u64,
        receipt: u64,
    },
    Nack {
        topic: String,
        subscription: String,
        offset: u64,
        receipt: u64,
    },
    Fetch {
        topic: String,
        subscription: String,
        limit: Option<usize>,
    },
    Commit {
        topic: String,
        subscription: String,
        expected: u64,
        next: u64,
    },
    ResetOffset {
        topic: String,
        subscription: String,
        expected: u64,
        next: u64,
    },
    Redrive {
        topic: String,
        subscription: String,
        offset: u64,
    },
    Overview,
    Audit {
        limit: Option<usize>,
    },
}
impl Command {
    fn name(&self) -> &'static str {
        match self {
            Self::CreateTopic { .. } => "create_topic",
            Self::CreateSubscription { .. } => "create_subscription",
            Self::Publish { .. } => "publish",
            Self::Poll { .. } => "poll",
            Self::Ack { .. } => "ack",
            Self::Nack { .. } => "nack",
            Self::Fetch { .. } => "fetch",
            Self::Commit { .. } => "commit",
            Self::ResetOffset { .. } => "reset_offset",
            Self::Redrive { .. } => "redrive",
            Self::Overview => "overview",
            Self::Audit { .. } => "audit",
        }
    }
    pub(crate) fn resource(&self) -> (Option<&str>, Option<&str>) {
        match self {
            Self::CreateTopic { topic } | Self::Publish { topic, .. } => (Some(topic), None),
            Self::CreateSubscription {
                topic,
                subscription,
                ..
            }
            | Self::Poll {
                topic,
                subscription,
            }
            | Self::Ack {
                topic,
                subscription,
                ..
            }
            | Self::Nack {
                topic,
                subscription,
                ..
            }
            | Self::Fetch {
                topic,
                subscription,
                ..
            }
            | Self::Commit {
                topic,
                subscription,
                ..
            }
            | Self::ResetOffset {
                topic,
                subscription,
                ..
            }
            | Self::Redrive {
                topic,
                subscription,
                ..
            } => (Some(topic), Some(subscription)),
            Self::Overview | Self::Audit { .. } => (None, None),
        }
    }
    pub(crate) fn allowed(&self, p: &Principal) -> bool {
        let role = match self {
            Self::Publish { .. } => p.role == Role::Publisher,
            Self::Poll { .. }
            | Self::Ack { .. }
            | Self::Nack { .. }
            | Self::Fetch { .. }
            | Self::Commit { .. } => p.role == Role::Consumer,
            Self::Overview => p.role == Role::Viewer,
            Self::Audit { .. } => p.role == Role::Auditor,
            _ => false,
        };
        if !(role || p.role == Role::Admin) {
            return false;
        }
        self.resource()
            .0
            .map(|t| p.destinations.iter().any(|x| x == "*" || x == t))
            .unwrap_or_else(|| p.destinations.iter().any(|x| x == "*"))
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Message {
    offset: u64,
    id: String,
    key: String,
    payload: Value,
    published_ms: u64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Policy {
    mode: Mode,
    max_attempts: u32,
    lease_ms: u64,
    retry_ms: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum Delivery {
    Leased {
        attempt: u32,
        receipt: u64,
        owner: String,
        until: u64,
    },
    Retry {
        attempt: u32,
        ready: u64,
    },
    Done,
    Dlq {
        attempt: u32,
    },
}
// The existing alpha limit bounds the sparse radix tree to 17 levels.
const MAX_TOPIC_MESSAGES: usize = 100_000;
const DEADLINE_ROOT_BIT: u64 = 1 << 16;

/// Sparse offset-ordered tree. Each subtree stores its earliest deadline.
/// Unlike a time-ordered heap, this selects the lowest *eligible offset*,
/// even if deadlines differ or the wall clock moves backwards.
struct DeadlineNode {
    min_deadline: u64,
    left: Option<Box<DeadlineNode>>,
    right: Option<Box<DeadlineNode>>,
}

impl DeadlineNode {
    fn update(root: &mut Option<Box<Self>>, bit: u64, offset: u64, deadline: Option<u64>) {
        if bit == 0 {
            *root = deadline.map(|min_deadline| {
                Box::new(Self {
                    min_deadline,
                    left: None,
                    right: None,
                })
            });
            return;
        }
        if root.is_none() && deadline.is_none() {
            return;
        }
        let node = root.get_or_insert_with(|| {
            Box::new(Self {
                min_deadline: u64::MAX,
                left: None,
                right: None,
            })
        });
        let child = if offset & bit == 0 {
            &mut node.left
        } else {
            &mut node.right
        };
        Self::update(child, bit >> 1, offset, deadline);
        let minimum = match (node.left.as_deref(), node.right.as_deref()) {
            (None, None) => None,
            (Some(a), None) | (None, Some(a)) => Some(a.min_deadline),
            (Some(a), Some(b)) => Some(a.min_deadline.min(b.min_deadline)),
        };
        if let Some(minimum) = minimum {
            node.min_deadline = minimum;
        } else {
            *root = None;
        }
    }

    fn first_due(&self, bit: u64, prefix: u64, ts: u64) -> Option<u64> {
        if self.min_deadline > ts {
            return None;
        }
        if bit == 0 {
            return Some(prefix);
        }
        self.left
            .as_ref()
            .and_then(|left| left.first_due(bit >> 1, prefix, ts))
            .or_else(|| {
                self.right
                    .as_ref()
                    .and_then(|right| right.first_due(bit >> 1, prefix | bit, ts))
            })
    }
}

#[derive(Default)]
struct QueueIndex {
    frontier: u64,
    deadlines: Option<Box<DeadlineNode>>,
    leases: BTreeSet<(u64, u64)>,
    retries: u64,
    dlq: BTreeSet<u64>,
}

impl QueueIndex {
    fn first_due(&self, ts: u64) -> Option<u64> {
        self.deadlines
            .as_ref()
            .and_then(|root| root.first_due(DEADLINE_ROOT_BIT, 0, ts))
    }

    fn next_offset(&self, end: u64, ts: u64) -> Option<u64> {
        // Every previously delivered offset is strictly below frontier.
        self.first_due(ts)
            .or((self.frontier < end).then_some(self.frontier))
    }

    fn replace(&mut self, offset: u64, old: Option<&Delivery>, new: &Delivery) -> Result<()> {
        if offset >= MAX_TOPIC_MESSAGES as u64 {
            return Err(conflict("delivery offset exceeds alpha limit"));
        }
        match old {
            None => {
                if offset != self.frontier || !matches!(new, Delivery::Leased { .. }) {
                    return Err(conflict("invalid first delivery in WAL"));
                }
                self.frontier += 1;
            }
            Some(_) if offset >= self.frontier => {
                return Err(conflict("invalid delivery frontier"))
            }
            Some(Delivery::Leased { until, .. }) => {
                self.leases.remove(&(*until, offset));
            }
            Some(Delivery::Retry { .. }) => {
                self.retries -= 1;
            }
            Some(Delivery::Dlq { .. }) => {
                self.dlq.remove(&offset);
            }
            Some(Delivery::Done) => {}
        }
        let deadline = match new {
            Delivery::Leased { until, .. } => {
                self.leases.insert((*until, offset));
                Some(*until)
            }
            Delivery::Retry { ready, .. } => {
                self.retries += 1;
                Some(*ready)
            }
            Delivery::Dlq { .. } => {
                self.dlq.insert(offset);
                None
            }
            Delivery::Done => None,
        };
        DeadlineNode::update(&mut self.deadlines, DEADLINE_ROOT_BIT, offset, deadline);
        Ok(())
    }
}

struct Subscription {
    policy: Policy,
    deliveries: BTreeMap<u64, Delivery>,
    cursor: u64,
    queue: QueueIndex,
}

#[derive(Default)]
struct Topic {
    messages: Vec<Message>,
    dedup: HashMap<String, u64>,
    subs: BTreeMap<String, Subscription>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Audit {
    event_id: u64,
    at_ms: u64,
    actor: String,
    application: String,
    platform_registered: String,
    peer_ip: String,
    operation: String,
    topic: Option<String>,
    subscription: Option<String>,
    outcome: String,
    detail: Value,
}
#[derive(Clone, Serialize, Deserialize)]
struct Activity {
    principal: String,
    application: String,
    platform_registered: String,
    operation: String,
    topic: String,
    count: u64,
    at_ms: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Change {
    Noop,
    Topic {
        topic: String,
    },
    Subscription {
        topic: String,
        subscription: String,
        policy: Policy,
    },
    Publish {
        topic: String,
        message: Message,
    },
    Delivery {
        topic: String,
        subscription: String,
        offset: u64,
        delivery: Delivery,
    },
    Cursor {
        topic: String,
        subscription: String,
        next: u64,
    },
}
#[derive(Serialize, Deserialize)]
pub(crate) struct Event {
    id: u64,
    change: Change,
    audit: Option<Audit>,
    activity: Option<Activity>,
}
struct RecordContext<'a> {
    op: &'a str,
    topic: Option<&'a str>,
    sub: Option<&'a str>,
    outcome: &'a str,
    detail: Value,
    change: Change,
    count: u64,
}

pub struct Engine {
    sequence_base: u64,
    shard: Option<(crate::shard_router::ShardRouter, usize)>,
    wal: Wal,
    topics: BTreeMap<String, Topic>,
    audit_enabled: bool,
    audits: Vec<Audit>,
    activity: BTreeMap<(String, String, String), Activity>,
    seq: u64,
    failed: bool,
}
impl Engine {
    /// Read-only, authorized snapshot at a coordinator barrier. Global query
    /// auditing is performed once on the designated owner, not on every shard.
    pub(crate) fn global_read(&self, actor: &Actor, cmd: &Command) -> Result<Value> {
        if self.failed || self.wal.append_watermark() != self.wal.durable_watermark() {
            return Err(Failure::new(503, "engine unavailable"));
        }
        if !matches!(cmd, Command::Overview | Command::Audit { .. }) {
            return Err(Failure::new(503, "invalid global read"));
        }
        let principal = actor
            .principal
            .as_ref()
            .ok_or_else(|| Failure::new(401, "authentication required"))?;
        if !cmd.allowed(principal) {
            return Err(Failure::new(403, "forbidden"));
        }
        self.plan(principal, cmd).map(|(_, value, _, _)| value)
    }

    pub(crate) fn event_count(&self) -> u64 {
        self.seq
    }

    /// Read the source history under its original exclusive storage lock.
    pub(crate) fn migration_source(dir: &Path) -> std::io::Result<(std::fs::File, Vec<Event>)> {
        let (guard, events) = Wal::read_migration_source::<Event>(dir)?;
        for (index, event) in events.iter().enumerate() {
            let id = index as u64 + 1;
            if event.id != id || event.audit.as_ref().is_some_and(|a| a.event_id != id) {
                return Err(std::io::Error::other(
                    "invalid source event or audit sequence",
                ));
            }
            if matches!(&event.change, Change::Delivery { delivery: Delivery::Leased { receipt, .. }, .. } if *receipt != id)
            {
                return Err(std::io::Error::other("invalid source single-shard receipt"));
            }
        }
        Ok((guard, events))
    }

    /// Redistribute history, not requests. Keep message IDs, offsets, delivery
    /// receipts, timestamps, historical audit IDs and activity unchanged.
    pub(crate) fn import_history(
        events: Vec<Event>,
        engines: &mut [Self],
        router: crate::shard_router::ShardRouter,
    ) -> std::io::Result<()> {
        for mut event in events {
            let topic = match &event.change {
                Change::Topic { topic }
                | Change::Subscription { topic, .. }
                | Change::Publish { topic, .. }
                | Change::Delivery { topic, .. }
                | Change::Cursor { topic, .. } => Some(topic.as_str()),
                Change::Noop => event
                    .activity
                    .as_ref()
                    .map(|a| a.topic.as_str())
                    .or_else(|| event.audit.as_ref().and_then(|a| a.topic.as_deref())),
            };
            let owner = topic.map_or(0, |t| router.owner(t));
            let engine = engines
                .get_mut(owner)
                .ok_or_else(|| std::io::Error::other("migration owner unavailable"))?;
            event.id = engine
                .seq
                .checked_add(1)
                .ok_or_else(|| std::io::Error::other("migration sequence exhausted"))?;
            engine.wal.append(&event)?;
            engine
                .apply(event)
                .map_err(|e| std::io::Error::other(e.message))?;
            if (engine.pending_bytes() >= 2 * 1024 * 1024 || engine.seq.is_multiple_of(128))
                && !engine.finish_batch()
            {
                return Err(std::io::Error::other(
                    "migration group synchronization failed",
                ));
            }
        }
        for engine in engines {
            if !engine.finish_batch() {
                return Err(std::io::Error::other(
                    "migration final synchronization failed",
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn bind_shard(
        &mut self,
        router: crate::shard_router::ShardRouter,
        id: usize,
        sequence_base: u64,
    ) -> std::io::Result<()> {
        if self.topics.keys().any(|topic| router.owner(topic) != id) {
            return Err(std::io::Error::other(
                "recovered topic belongs to another shard",
            ));
        }
        self.shard = Some((router, id));
        self.sequence_base = sequence_base;
        Ok(())
    }

    fn next_receipt(&self) -> Result<u64> {
        let seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| Failure::new(503, "sequence exhausted"))?;
        match self.shard {
            None => Ok(seq),
            Some((_, id)) => self
                .sequence_base
                .checked_add(seq)
                .and_then(|n| n.checked_mul(64))
                .and_then(|n| n.checked_add(id as u64))
                .ok_or_else(|| Failure::new(503, "receipt sequence exhausted")),
        }
    }

    pub fn open(dir: &Path, audit_enabled: bool) -> std::io::Result<Self> {
        let (wal, events) = Wal::open::<Event>(dir)?;
        let mut e = Self {
            sequence_base: 0,
            shard: None,
            wal,
            topics: BTreeMap::new(),
            audit_enabled,
            audits: Vec::new(),
            activity: BTreeMap::new(),
            seq: 0,
            failed: false,
        };
        for event in events {
            if event.id != e.seq + 1 {
                return Err(std::io::Error::other("noncontiguous WAL event"));
            }
            e.apply(event)
                .map_err(|x| std::io::Error::other(x.message))?;
        }
        Ok(e)
    }
    fn apply(&mut self, event: Event) -> Result<()> {
        match event.change {
            Change::Noop => {}
            Change::Topic { topic } => {
                if self.topics.insert(topic, Topic::default()).is_some() {
                    return Err(conflict("duplicate topic in WAL"));
                }
            }
            Change::Subscription {
                topic,
                subscription,
                policy,
            } => {
                if self
                    .topics
                    .get_mut(&topic)
                    .ok_or_else(missing)?
                    .subs
                    .insert(
                        subscription,
                        Subscription {
                            policy,
                            deliveries: BTreeMap::new(),
                            cursor: 0,
                            queue: QueueIndex::default(),
                        },
                    )
                    .is_some()
                {
                    return Err(conflict("duplicate subscription in WAL"));
                }
            }
            Change::Publish { topic, message } => {
                let t = self.topics.get_mut(&topic).ok_or_else(missing)?;
                if message.offset != t.messages.len() as u64 || t.dedup.contains_key(&message.key) {
                    return Err(conflict("invalid publish event"));
                }
                t.dedup.insert(message.key.clone(), message.offset);
                t.messages.push(message);
            }
            Change::Delivery {
                topic,
                subscription,
                offset,
                delivery,
            } => {
                let t = self.topics.get_mut(&topic).ok_or_else(missing)?;
                if offset >= t.messages.len() as u64 {
                    return Err(missing());
                }
                let s = t.subs.get_mut(&subscription).ok_or_else(missing)?;
                if s.policy.mode != Mode::Queue {
                    return Err(bad("delivery event for non-queue"));
                }
                s.queue
                    .replace(offset, s.deliveries.get(&offset), &delivery)?;
                s.deliveries.insert(offset, delivery);
            }
            Change::Cursor {
                topic,
                subscription,
                next,
            } => {
                let t = self.topics.get_mut(&topic).ok_or_else(missing)?;
                if next > t.messages.len() as u64 {
                    return Err(bad("invalid persisted cursor"));
                }
                t.subs.get_mut(&subscription).ok_or_else(missing)?.cursor = next;
            }
        }
        if let Some(a) = event.audit {
            self.audits.push(a);
        }
        if let Some(a) = event.activity {
            let key = (a.principal.clone(), a.topic.clone(), a.operation.clone());
            let entry = self.activity.entry(key).or_insert_with(|| Activity {
                count: 0,
                ..a.clone()
            });
            entry.count = entry.count.saturating_add(a.count);
            entry.at_ms = a.at_ms;
            entry.application = a.application;
            entry.platform_registered = a.platform_registered;
        }
        self.seq = event.id;
        Ok(())
    }
    fn record(&mut self, actor: &Actor, context: RecordContext<'_>) -> Result<()> {
        let RecordContext {
            op,
            topic,
            sub,
            outcome,
            detail,
            change,
            count,
        } = context;
        let ts = now();
        let id = self
            .seq
            .checked_add(1)
            .ok_or_else(|| Failure::new(503, "sequence exhausted"))?;
        let audit_id = self
            .sequence_base
            .checked_add(id)
            .ok_or_else(|| Failure::new(503, "audit sequence exhausted"))?;
        let p = actor.principal.as_ref();
        let audit = self.audit_enabled.then(|| Audit {
            event_id: audit_id,
            at_ms: ts,
            actor: p.map(|v| v.id.as_str()).unwrap_or("anonymous").into(),
            application: p
                .map(|v| v.application.as_str())
                .unwrap_or("unknown")
                .into(),
            platform_registered: p.map(|v| v.platform.as_str()).unwrap_or("unknown").into(),
            peer_ip: actor.peer_ip.clone(),
            operation: op.into(),
            topic: topic.map(|s| s.chars().take(128).collect()),
            subscription: sub.map(|s| s.chars().take(128).collect()),
            outcome: outcome.into(),
            detail,
        });
        let activity = if outcome == "success" && count > 0 {
            p.zip(topic).map(|(v, t)| Activity {
                principal: v.id.clone(),
                application: v.application.clone(),
                platform_registered: v.platform.clone(),
                operation: op.into(),
                topic: t.into(),
                count,
                at_ms: ts,
            })
        } else {
            None
        };
        let event = Event {
            id,
            change,
            audit,
            activity,
        };
        if let Err(e) = self.wal.append(&event) {
            self.failed = true;
            eprintln!("WAL write failed: {e}");
            return Err(Failure::new(
                503,
                "storage unavailable; outcome may be unknown",
            ));
        }
        if self.apply(event).is_err() {
            self.failed = true;
            return Err(Failure::new(
                503,
                "state application failed; restart required",
            ));
        }
        Ok(())
    }
    pub(crate) fn execute_pending(&mut self, actor: Actor, cmd: Command) -> Result<Value> {
        if self
            .shard
            .is_some_and(|(router, id)| match router.route(&cmd) {
                crate::shard_router::Route::Shard(owner) => owner != id,
                crate::shard_router::Route::Global => id != 0,
            })
        {
            self.failed = true;
            return Err(Failure::new(
                503,
                "shard ownership invariant violated; restart required",
            ));
        }

        if self.failed {
            return Err(Failure::new(503, "engine unavailable"));
        }
        let op = cmd.name();
        let (t, s) = cmd.resource();
        let topic = t.map(str::to_owned);
        let sub = s.map(str::to_owned);
        let result = match actor.principal.as_ref() {
            None => Err(Failure::new(401, "authentication required")),
            Some(p) if !cmd.allowed(p) => Err(Failure::new(403, "forbidden")),
            Some(p) => self.plan(p, &cmd),
        };
        if matches!(&result, Err(Failure { status: 503, .. })) {
            self.failed = true;
            return Err(Failure::new(503, "engine unavailable; restart required"));
        }
        match result {
            Ok((change, value, detail, count)) => {
                if !matches!(&change, Change::Noop) || self.audit_enabled || count > 0 {
                    self.record(
                        &actor,
                        RecordContext {
                            op,
                            topic: topic.as_deref(),
                            sub: sub.as_deref(),
                            outcome: "success",
                            detail,
                            change,
                            count,
                        },
                    )?;
                }
                Ok(value)
            }
            Err(e) => {
                if self.audit_enabled {
                    self.record(
                        &actor,
                        RecordContext {
                            op,
                            topic: topic.as_deref(),
                            sub: sub.as_deref(),
                            outcome: "denied_or_failed",
                            detail: json!({"status": e.status}),
                            change: Change::Noop,
                            count: 0,
                        },
                    )?;
                }
                Err(e)
            }
        }
    }
    /// Bytes of complete frames appended since the last successful group commit.
    pub(crate) fn pending_bytes(&self) -> u64 {
        self.wal.pending_bytes()
    }

    /// Only the coordinator may release results, and only after this succeeds.
    pub(crate) fn finish_batch(&mut self) -> bool {
        if self.failed {
            return false;
        }
        let required = self.wal.append_watermark();
        if required.records != self.seq {
            self.failed = true;
            eprintln!("WAL append watermark disagrees with applied event sequence");
            return false;
        }
        let sync_result = self.wal.sync_pending();
        if let Err(error) = sync_result {
            self.failed = true;
            eprintln!("WAL sync failed: {error}");
        }
        if !self.failed && self.wal.durable_watermark() != required {
            self.failed = true;
            eprintln!("WAL durable watermark did not reach the required group boundary");
        }
        !self.failed
    }

    #[cfg(test)]
    fn execute_batch(&mut self, commands: Vec<(Actor, Command)>) -> Vec<Result<Value>> {
        let mut results = Vec::with_capacity(commands.len());
        for (actor, command) in commands {
            results.push(self.execute_pending(actor, command));
        }
        if !self.finish_batch() {
            for result in &mut results {
                *result = Err(Failure::new(
                    503,
                    "storage unavailable; outcome may be unknown; restart required",
                ));
            }
        }
        results
    }

    #[cfg(test)]
    fn execute(&mut self, actor: Actor, cmd: Command) -> Result<Value> {
        self.execute_batch(vec![(actor, cmd)])
            .pop()
            .expect("one result")
    }

    fn lookup(&self, t: &str, s: &str) -> Result<(&Topic, &Subscription)> {
        let t = self.topics.get(t).ok_or_else(missing)?;
        let sub = t.subs.get(s).ok_or_else(missing)?;
        Ok((t, sub))
    }
    fn plan(&self, p: &Principal, cmd: &Command) -> Result<(Change, Value, Value, u64)> {
        let ts = now();
        let noop = |value, detail, count| Ok((Change::Noop, value, detail, count));
        let (topic, sub) = cmd.resource();
        if topic.into_iter().chain(sub).any(|s| !valid(s)) {
            return Err(bad("invalid destination/subscription name"));
        }
        match cmd {
            Command::CreateTopic { topic } => {
                if self.topics.contains_key(topic) {
                    return Err(conflict("topic exists"));
                }
                if self.topics.len() >= 100 {
                    return Err(Failure::new(429, "alpha topic limit"));
                }
                Ok((
                    Change::Topic {
                        topic: topic.clone(),
                    },
                    json!({"topic":topic}),
                    json!({}),
                    0,
                ))
            }
            Command::CreateSubscription {
                topic,
                subscription,
                mode,
                max_attempts,
                lease_ms,
                retry_ms,
            } => {
                let t = self.topics.get(topic).ok_or_else(missing)?;
                if t.subs.contains_key(subscription) {
                    return Err(conflict("subscription exists"));
                }
                if t.subs.len() >= 100 {
                    return Err(Failure::new(429, "alpha subscription limit"));
                }
                let policy = Policy {
                    mode: *mode,
                    max_attempts: max_attempts.unwrap_or(3),
                    lease_ms: lease_ms.unwrap_or(30000),
                    retry_ms: retry_ms.unwrap_or(1000),
                };
                if !(1..=20).contains(&policy.max_attempts)
                    || !(100..=3600000).contains(&policy.lease_ms)
                    || !(100..=60000).contains(&policy.retry_ms)
                {
                    return Err(bad("invalid retry or lease policy"));
                }
                Ok((
                    Change::Subscription {
                        topic: topic.clone(),
                        subscription: subscription.clone(),
                        policy,
                    },
                    json!({"subscription":subscription}),
                    json!({}),
                    0,
                ))
            }
            Command::Publish {
                topic,
                idempotency_key,
                payload,
            } => {
                if idempotency_key.is_empty() || idempotency_key.len() > 256 {
                    return Err(bad("invalid idempotency key"));
                }
                if serde_json::to_vec(payload)
                    .map_err(|_| bad("invalid payload"))?
                    .len()
                    > 256 * 1024
                {
                    return Err(Failure::new(413, "payload too large"));
                }
                let t = self.topics.get(topic).ok_or_else(missing)?;
                if let Some(&offset) = t.dedup.get(idempotency_key) {
                    let m = &t.messages[offset as usize];
                    if &m.payload != payload {
                        return Err(conflict("idempotency key conflict"));
                    }
                    return noop(
                        json!({"id":m.id,"offset":offset,"duplicate":true}),
                        json!({"id":m.id,"offset":offset,"duplicate":true}),
                        0,
                    );
                }
                if t.messages.len() >= MAX_TOPIC_MESSAGES {
                    return Err(Failure::new(429, "alpha topic message limit"));
                }
                let offset = t.messages.len() as u64;
                let id = format!("{}:{}", topic, offset);
                let message = Message {
                    offset,
                    id: id.clone(),
                    key: idempotency_key.clone(),
                    payload: payload.clone(),
                    published_ms: ts,
                };
                Ok((
                    Change::Publish {
                        topic: topic.clone(),
                        message,
                    },
                    json!({"id":id,"offset":offset,"duplicate":false}),
                    json!({"id":id,"offset":offset}),
                    1,
                ))
            }
            Command::Poll {
                topic,
                subscription,
            } => {
                let (t, s) = self.lookup(topic, subscription)?;
                if s.policy.mode != Mode::Queue {
                    return Err(bad("not a queue subscription"));
                }
                let Some(offset) = s.queue.next_offset(t.messages.len() as u64, ts) else {
                    return noop(json!({"message":null}), json!({}), 0);
                };
                let m = &t.messages[offset as usize];
                let delivery = match s.deliveries.get(&offset) {
                    None => Delivery::Leased {
                        attempt: 1,
                        receipt: self.next_receipt()?,
                        owner: p.id.clone(),
                        until: ts + s.policy.lease_ms,
                    },
                    Some(Delivery::Retry { attempt, ready }) if *ready <= ts => Delivery::Leased {
                        attempt: *attempt + 1,
                        receipt: self.next_receipt()?,
                        owner: p.id.clone(),
                        until: ts + s.policy.lease_ms,
                    },
                    Some(Delivery::Leased { attempt, until, .. }) if *until <= ts => {
                        Self::retry(&s.policy, *attempt, ts)
                    }
                    _ => {
                        return Err(Failure::new(
                            503,
                            "queue index inconsistent; restart required",
                        ))
                    }
                };
                let value = match &delivery {
                    Delivery::Leased {
                        attempt,
                        receipt,
                        until,
                        ..
                    } => {
                        json!({"message":m,"attempt":attempt,"receipt":receipt,"lease_until_ms":until})
                    }
                    _ => json!({"message":null,"maintenance":true}),
                };
                let count = if matches!(&delivery, Delivery::Leased { .. }) {
                    1
                } else {
                    0
                };
                let detail = json!({"offset":offset,"transition":match &delivery { Delivery::Leased { .. }=>"leased",Delivery::Retry { .. }=>"retry",Delivery::Dlq { .. }=>"dlq",_=>"done" }});
                Ok((
                    Change::Delivery {
                        topic: topic.clone(),
                        subscription: subscription.clone(),
                        offset,
                        delivery,
                    },
                    value,
                    detail,
                    count,
                ))
            }
            Command::Ack {
                topic,
                subscription,
                offset,
                receipt,
            }
            | Command::Nack {
                topic,
                subscription,
                offset,
                receipt,
            } => {
                let (_, s) = self.lookup(topic, subscription)?;
                if s.policy.mode != Mode::Queue {
                    return Err(bad("not a queue subscription"));
                }
                let attempt = match s.deliveries.get(offset) {
                    Some(Delivery::Leased {
                        attempt,
                        receipt: r,
                        owner,
                        until,
                    }) if r == receipt && owner == &p.id && *until > ts => *attempt,
                    _ => return Err(conflict("stale or unauthorized receipt")),
                };
                let delivery = if matches!(cmd, Command::Ack { .. }) {
                    Delivery::Done
                } else {
                    Self::retry(&s.policy, attempt, ts)
                };
                let detail = json!({"offset":offset,"transition":match &delivery{Delivery::Done=>"done",Delivery::Retry{..}=>"retry",_=>"dlq"}});
                Ok((
                    Change::Delivery {
                        topic: topic.clone(),
                        subscription: subscription.clone(),
                        offset: *offset,
                        delivery,
                    },
                    detail.clone(),
                    detail,
                    1,
                ))
            }
            Command::Fetch {
                topic,
                subscription,
                limit,
            } => {
                let (t, s) = self.lookup(topic, subscription)?;
                if s.policy.mode != Mode::Stream {
                    return Err(bad("not a stream subscription"));
                }
                let start = s.cursor as usize;
                let end = (start + limit.unwrap_or(10).clamp(1, 50)).min(t.messages.len());
                noop(
                    json!({"cursor":s.cursor,"next":end,"messages":&t.messages[start..end]}),
                    json!({"from":start,"next":end}),
                    (end - start) as u64,
                )
            }
            Command::Commit {
                topic,
                subscription,
                expected,
                next,
            }
            | Command::ResetOffset {
                topic,
                subscription,
                expected,
                next,
            } => {
                let (t, s) = self.lookup(topic, subscription)?;
                if s.policy.mode != Mode::Stream {
                    return Err(bad("not a stream subscription"));
                }
                if *expected != s.cursor {
                    return Err(conflict("cursor changed"));
                }
                if *next > t.messages.len() as u64
                    || matches!(cmd, Command::Commit { .. }) && next < expected
                {
                    return Err(bad("invalid cursor"));
                }
                let detail = json!({"previous":s.cursor,"next":next});
                Ok((
                    Change::Cursor {
                        topic: topic.clone(),
                        subscription: subscription.clone(),
                        next: *next,
                    },
                    detail.clone(),
                    detail,
                    1,
                ))
            }
            Command::Redrive {
                topic,
                subscription,
                offset,
            } => {
                let (_, s) = self.lookup(topic, subscription)?;
                if !matches!(s.deliveries.get(offset), Some(Delivery::Dlq { .. })) {
                    return Err(conflict("not in DLQ"));
                }
                Ok((
                    Change::Delivery {
                        topic: topic.clone(),
                        subscription: subscription.clone(),
                        offset: *offset,
                        delivery: Delivery::Retry {
                            attempt: 0,
                            ready: ts,
                        },
                    },
                    json!({"offset":offset,"redriven":true}),
                    json!({"offset":offset}),
                    1,
                ))
            }
            Command::Overview => noop(self.overview(ts), json!({}), 0),
            Command::Audit { limit } => {
                let n = limit.unwrap_or(100).clamp(1, 1000);
                noop(
                    json!({"enabled":self.audit_enabled,"events":self.audits.iter().rev().take(n).collect::<Vec<_>>()}),
                    json!({}),
                    0,
                )
            }
        }
    }
    fn retry(p: &Policy, attempt: u32, ts: u64) -> Delivery {
        if attempt >= p.max_attempts {
            Delivery::Dlq { attempt }
        } else {
            Delivery::Retry {
                attempt,
                ready: ts.saturating_add(
                    p.retry_ms
                        .saturating_mul(1u64 << attempt.saturating_sub(1))
                        .min(3600000),
                ),
            }
        }
    }
    fn overview(&self, ts: u64) -> Value {
        let mut subs = Vec::new();
        let mut topics = Vec::new();
        for (name, t) in &self.topics {
            let end = t.messages.len() as u64;
            topics.push(json!({"topic":name,"messages":end,"subscriptions":t.subs.len()}));
            for (sn, s) in &t.subs {
                let (ready, inflight, retry, done, dlq, overdue, lag, oldest_offset, dlq_offsets) =
                    if s.policy.mode == Mode::Stream {
                        (
                            0,
                            0,
                            0,
                            0,
                            0,
                            0,
                            end - s.cursor,
                            (s.cursor < end).then_some(s.cursor),
                            Vec::new(),
                        )
                    } else {
                        let q = &s.queue;
                        let ready = end - q.frontier;
                        let inflight = q.leases.len() as u64;
                        let retry = q.retries;
                        let dlq = q.dlq.len() as u64;
                        let done = q.frontier - inflight - retry - dlq;
                        let overdue = q.leases.range(..=(ts, u64::MAX)).count() as u64;
                        let oldest = q.next_offset(end, u64::MAX);
                        (
                            ready,
                            inflight,
                            retry,
                            done,
                            dlq,
                            overdue,
                            ready + inflight + retry,
                            oldest,
                            q.dlq.iter().take(100).copied().collect::<Vec<_>>(),
                        )
                    };
                let oldest = oldest_offset.map_or(0, |offset| {
                    ts.saturating_sub(t.messages[offset as usize].published_ms)
                });
                subs.push(json!({"topic":name,"subscription":sn,"mode":s.policy.mode,"cursor":s.cursor,"lag":lag,"ready":ready,"inflight":inflight,"retry":retry,"acked":done,"dlq":dlq,"overdue":overdue,"oldest_pending_ms":oldest,"dlq_offsets_sample":dlq_offsets}));
            }
        }
        json!({"node":"local","mode":"single_node_alpha","audit_enabled":self.audit_enabled,"topics":topics,"subscriptions":subs,"applications":self.activity.values().collect::<Vec<_>>()})
    }
    pub fn metrics(&self) -> Result<String> {
        if self.failed {
            return Err(Failure::new(503, "engine unavailable"));
        }
        let overview = self.overview(now());
        let mut out = String::new();
        for (name, field) in [
            ("nexus_subscription_pending_messages", "lag"),
            ("nexus_subscription_ready_messages", "ready"),
            ("nexus_subscription_inflight_messages", "inflight"),
            ("nexus_subscription_retry_messages", "retry"),
            ("nexus_subscription_dlq_messages", "dlq"),
            ("nexus_subscription_overdue_leases", "overdue"),
            (
                "nexus_subscription_oldest_pending_milliseconds",
                "oldest_pending_ms",
            ),
        ] {
            out.push_str(&format!("# TYPE {name} gauge\n"));
            for s in overview["subscriptions"].as_array().unwrap() {
                out.push_str(&format!(
                    "{}{{topic=\"{}\",subscription=\"{}\"}} {}\n",
                    name,
                    s["topic"].as_str().unwrap(),
                    s["subscription"].as_str().unwrap(),
                    s[field]
                ));
            }
        }
        out.push_str("# TYPE nexus_application_operations_total counter\n");
        for a in self.activity.values() {
            out.push_str(&format!("nexus_application_operations_total{{principal=\"{}\",topic=\"{}\",operation=\"{}\"}} {}\n",a.principal,a.topic,a.operation,a.count));
        }
        out.push_str(&format!(
            "# TYPE nexus_wal_events_total counter\nnexus_wal_events_total {}\n",
            self.seq
        ));
        out.push_str(&self.wal.metrics());
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        sync::atomic::{AtomicU64, Ordering},
        time::Duration,
    };
    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Temp(std::path::PathBuf);
    impl Temp {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "nexusmq-{}-{}-{}",
                std::process::id(),
                now(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn actor(role: Role, id: &str) -> Actor {
        Actor {
            principal: Some(Principal {
                id: id.into(),
                application: id.into(),
                platform: "test".into(),
                role,
                destinations: vec!["*".into()],
                token_env: "TEST".into(),
            }),
            peer_ip: "127.0.0.1".into(),
        }
    }
    fn run(e: &mut Engine, role: Role, id: &str, v: Value) -> Value {
        match e.execute(actor(role, id), serde_json::from_value(v).unwrap()) {
            Ok(v) => v,
            Err(e) => panic!("{}: {}", e.status, e.message),
        }
    }
    fn setup(e: &mut Engine) {
        run(
            e,
            Role::Admin,
            "admin",
            json!({"op":"create_topic","topic":"payments"}),
        );
        for (s, m) in [("queue", "queue"), ("stream", "stream")] {
            run(
                e,
                Role::Admin,
                "admin",
                json!({"op":"create_subscription","topic":"payments","subscription":s,"mode":m,"max_attempts":2,"lease_ms":100,"retry_ms":100}),
            );
        }
    }
    fn publish(e: &mut Engine, payload: i32) -> Value {
        run(
            e,
            Role::Publisher,
            "publisher",
            json!({"op":"publish","topic":"payments","idempotency_key":"k1","payload":payload}),
        )
    }
    #[test]
    fn replay_and_idempotency() {
        let dir = Temp::new();
        {
            let mut e = Engine::open(&dir.0, true).unwrap();
            setup(&mut e);
            assert_eq!(publish(&mut e, 5)["duplicate"], false);
            assert_eq!(publish(&mut e, 5)["duplicate"], true);
            let err = e.execute(
                actor(Role::Publisher, "publisher"),
                serde_json::from_value(
                    json!({"op":"publish","topic":"payments","idempotency_key":"k1","payload":6}),
                )
                .unwrap(),
            );
            assert!(matches!(err, Err(Failure { status: 409, .. })));
        }
        let mut e = Engine::open(&dir.0, true).unwrap();
        assert_eq!(publish(&mut e, 5)["duplicate"], true);
        let result = run(&mut e, Role::Viewer, "viewer", json!({"op":"overview"}));
        assert_eq!(result["topics"][0]["messages"], 1);
        assert!(e
            .metrics()
            .unwrap_or_else(|_| panic!("metrics failed"))
            .contains("nexus_subscription_pending_messages"));
    }
    #[test]
    fn retry_dlq_and_redrive() {
        let dir = Temp::new();
        let mut e = Engine::open(&dir.0, true).unwrap();
        setup(&mut e);
        publish(&mut e, 5);
        let poll = json!({"op":"poll","topic":"payments","subscription":"queue"});
        let a = run(&mut e, Role::Consumer, "worker", poll.clone());
        let r = a["receipt"].as_u64().unwrap();
        let nack = |receipt| json!({"op":"nack","topic":"payments","subscription":"queue","offset":0,"receipt":receipt});
        run(&mut e, Role::Consumer, "worker", nack(r));
        std::thread::sleep(Duration::from_millis(130));
        let b = run(&mut e, Role::Consumer, "worker", poll.clone());
        assert_eq!(b["attempt"], 2);
        run(
            &mut e,
            Role::Consumer,
            "worker",
            nack(b["receipt"].as_u64().unwrap()),
        );
        assert_eq!(
            run(&mut e, Role::Consumer, "worker", poll.clone())["message"],
            Value::Null
        );
        run(
            &mut e,
            Role::Admin,
            "admin",
            json!({"op":"redrive","topic":"payments","subscription":"queue","offset":0}),
        );
        let c = run(&mut e, Role::Consumer, "worker", poll);
        let receipt = c["receipt"].as_u64().unwrap();
        assert_ne!(receipt, r);
        run(
            &mut e,
            Role::Consumer,
            "worker",
            json!({"op":"ack","topic":"payments","subscription":"queue","offset":0,"receipt":receipt}),
        );
    }
    #[test]
    fn stream_and_authorization() {
        let dir = Temp::new();
        let mut e = Engine::open(&dir.0, true).unwrap();
        setup(&mut e);
        publish(&mut e, 5);
        let fetch = run(
            &mut e,
            Role::Consumer,
            "worker",
            json!({"op":"fetch","topic":"payments","subscription":"stream"}),
        );
        assert_eq!(fetch["messages"][0]["payload"], 5);
        let v =
            json!({"op":"commit","topic":"payments","subscription":"stream","expected":0,"next":1});
        run(&mut e, Role::Consumer, "worker", v);
        let reset = json!({"op":"reset_offset","topic":"payments","subscription":"stream","expected":1,"next":0});
        let denied = e.execute(
            actor(Role::Viewer, "viewer"),
            serde_json::from_value(reset.clone()).unwrap(),
        );
        assert!(matches!(denied, Err(Failure { status: 403, .. })));
        run(&mut e, Role::Admin, "admin", reset);
        let audit = run(&mut e, Role::Auditor, "auditor", json!({"op":"audit"}));
        assert!(audit["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["outcome"] == "denied_or_failed"));
    }
    #[test]
    fn partial_tail_recovery() {
        use std::io::Write;
        let dir = Temp::new();
        {
            let mut e = Engine::open(&dir.0, false).unwrap();
            setup(&mut e);
            publish(&mut e, 5);
        }
        let path = dir.0.join("segments/00000000000000000000.seg");
        let length = fs::metadata(&path).unwrap().len();
        {
            let mut f = fs::OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[1, 2, 3]).unwrap();
            f.sync_all().unwrap();
        }
        let mut e = Engine::open(&dir.0, false).unwrap();
        assert_eq!(fs::metadata(path).unwrap().len(), length);
        assert_eq!(publish(&mut e, 5)["duplicate"], true);
    }

    #[test]
    fn group_commit_dedup_and_replay() {
        let dir = Temp::new();
        {
            let mut engine = Engine::open(&dir.0, true).unwrap();
            setup(&mut engine);
            let publish = |key: &str, payload: i32| {
                (
                actor(Role::Publisher, "publisher"),
                serde_json::from_value(json!({"op":"publish","topic":"payments","idempotency_key":key,"payload":payload})).unwrap()
            )
            };
            let results = engine.execute_batch(vec![
                publish("k1", 5),
                publish("k1", 5),
                publish("k1", 6),
                publish("k2", 7),
            ]);
            assert!(matches!(&results[0], Ok(value) if value["duplicate"] == false));
            assert!(
                matches!(&results[1], Ok(value) if value["duplicate"] == true && value["offset"] == 0)
            );
            assert!(matches!(&results[2], Err(Failure { status: 409, .. })));
            assert!(matches!(&results[3], Ok(value) if value["offset"] == 1));
            let metrics = engine
                .metrics()
                .unwrap_or_else(|_| panic!("metrics failed"));
            assert!(metrics.contains("nexus_wal_syncs_total 4\n"));
            assert!(metrics.contains("nexus_wal_synced_events_total 7\n"));
            assert!(metrics.contains("nexus_wal_max_batch_events 4\n"));
        }
        let mut engine = Engine::open(&dir.0, true).unwrap();
        assert_eq!(publish(&mut engine, 5)["duplicate"], true);
        let state = run(
            &mut engine,
            Role::Viewer,
            "viewer",
            json!({"op":"overview"}),
        );
        assert_eq!(state["topics"][0]["messages"], 2);
    }

    #[test]
    fn watermark_covers_speculative_state_and_read_only_command() {
        let dir = Temp::new();
        let mut engine = Engine::open(&dir.0, false).unwrap();
        let create =
            serde_json::from_value(json!({"op":"create_topic","topic":"payments"})).unwrap();
        assert!(engine
            .execute_pending(actor(Role::Admin, "admin"), create)
            .is_ok());
        let required = engine.wal.append_watermark();
        assert_eq!(required.records, 1);
        assert_eq!(engine.wal.durable_watermark().records, 0);
        assert!(engine
            .execute_pending(actor(Role::Viewer, "viewer"), Command::Overview)
            .is_ok());
        assert_eq!(engine.wal.append_watermark(), required);
        assert!(engine.finish_batch());
        assert_eq!(engine.wal.durable_watermark(), required);
        assert!(engine.finish_batch());
        // Deliberately break the state/WAL invariant; the coordinator must not release success.
        engine.seq += 1;
        assert!(!engine.finish_batch());
        assert!(matches!(engine.metrics(), Err(Failure { status: 503, .. })));
    }
    #[test]
    fn group_commit_sync_failure_fences_engine() {
        let dir = Temp::new();
        let mut engine = Engine::open(&dir.0, true).unwrap();
        setup(&mut engine);
        engine.wal.inject_sync_failure();
        let results = engine.execute_batch(vec![
            (
                actor(Role::Publisher, "publisher"),
                serde_json::from_value(
                    json!({"op":"publish","topic":"payments","idempotency_key":"k1","payload":5}),
                )
                .unwrap(),
            ),
            (actor(Role::Viewer, "viewer"), Command::Overview),
        ]);
        assert_eq!(results.len(), 2);
        assert!(results
            .iter()
            .all(|result| matches!(result, Err(Failure { status: 503, .. }))));
        assert!(matches!(engine.metrics(), Err(Failure { status: 503, .. })));
        assert!(matches!(
            engine.execute(actor(Role::Viewer, "viewer"), Command::Overview),
            Err(Failure { status: 503, .. })
        ));
    }
    #[test]
    fn deadline_tree_matches_linear_selection() {
        let mut q = QueueIndex::default();
        let mut states = BTreeMap::new();
        let lease = |until| Delivery::Leased {
            attempt: 1,
            receipt: 1,
            owner: "worker".into(),
            until,
        };
        // Non-monotonic deadlines, expiry boundaries, clock rollback, deletion,
        // redrive and multiple simultaneously eligible offsets.
        let changes = vec![
            (0, lease(500)),
            (1, lease(100)),
            (2, lease(300)),
            (3, lease(300)),
            (
                0,
                Delivery::Retry {
                    attempt: 1,
                    ready: 200,
                },
            ),
            (1, Delivery::Done),
            (2, Delivery::Dlq { attempt: 2 }),
            (
                2,
                Delivery::Retry {
                    attempt: 0,
                    ready: 50,
                },
            ),
            (3, Delivery::Done),
            (0, lease(900)),
            (2, lease(1000)),
            (0, Delivery::Done),
            (2, Delivery::Done),
        ];
        for (offset, state) in changes {
            q.replace(offset, states.get(&offset), &state)
                .unwrap_or_else(|e| panic!("{}", e.message));
            states.insert(offset, state);
            for ts in [
                0,
                49,
                50,
                99,
                100,
                199,
                200,
                299,
                300,
                499,
                500,
                899,
                900,
                999,
                1000,
                u64::MAX,
            ] {
                let expected = (0..8).find(|i| match states.get(i) {
                    None => true,
                    Some(Delivery::Leased { until, .. }) => *until <= ts,
                    Some(Delivery::Retry { ready, .. }) => *ready <= ts,
                    _ => false,
                });
                assert_eq!(q.next_offset(8, ts), expected);
                assert_eq!(
                    q.leases.range(..=(ts, u64::MAX)).count(),
                    states
                        .values()
                        .filter(|d| matches!(d, Delivery::Leased { until, .. } if *until<=ts))
                        .count()
                );
            }
            assert_eq!(
                q.retries,
                states
                    .values()
                    .filter(|d| matches!(d, Delivery::Retry { .. }))
                    .count() as u64
            );
            assert_eq!(
                q.dlq.len(),
                states
                    .values()
                    .filter(|d| matches!(d, Delivery::Dlq { .. }))
                    .count()
            );
        }
        assert!(q.deadlines.is_none());
        assert_eq!(q.next_offset(4, u64::MAX), None);
    }

    #[test]
    fn sparse_index_large_offsets_and_pruning() {
        let mut root = None;
        for offset in [0, 1, 32768, 65536, 99999] {
            DeadlineNode::update(
                &mut root,
                DEADLINE_ROOT_BIT,
                offset,
                Some(1000 - offset / 100),
            );
        }
        assert_eq!(
            root.as_ref()
                .and_then(|n| n.first_due(DEADLINE_ROOT_BIT, 0, 1)),
            Some(99999)
        );
        assert_eq!(
            root.as_ref()
                .and_then(|n| n.first_due(DEADLINE_ROOT_BIT, 0, 1000)),
            Some(0)
        );
        for offset in [0, 99999, 1, 65536, 32768] {
            DeadlineNode::update(&mut root, DEADLINE_ROOT_BIT, offset, None);
        }
        assert!(root.is_none());
    }

    #[test]
    fn indexed_queue_replay_and_late_subscription() {
        let dir = Temp::new();
        {
            let mut e = Engine::open(&dir.0, true).unwrap();
            run(
                &mut e,
                Role::Admin,
                "admin",
                json!({"op":"create_topic","topic":"payments"}),
            );
            for i in 0..4 {
                run(
                    &mut e,
                    Role::Publisher,
                    "publisher",
                    json!({"op":"publish","topic":"payments","idempotency_key":format!("key-{i}"),"payload":i}),
                );
            }
            run(
                &mut e,
                Role::Admin,
                "admin",
                json!({"op":"create_subscription","topic":"payments","subscription":"queue","mode":"queue","lease_ms":3600000,"retry_ms":60000}),
            );
            let poll = json!({"op":"poll","topic":"payments","subscription":"queue"});
            let a = run(&mut e, Role::Consumer, "worker", poll.clone());
            let b = run(&mut e, Role::Consumer, "worker", poll.clone());
            assert_eq!(a["message"]["offset"], 0);
            assert_eq!(b["message"]["offset"], 1);
            run(
                &mut e,
                Role::Consumer,
                "worker",
                json!({"op":"ack","topic":"payments","subscription":"queue","offset":0,"receipt":a["receipt"]}),
            );
            run(
                &mut e,
                Role::Consumer,
                "worker",
                json!({"op":"nack","topic":"payments","subscription":"queue","offset":1,"receipt":b["receipt"]}),
            );
        }
        let mut e = Engine::open(&dir.0, true).unwrap();
        let state = e.overview(now());
        let q = &state["subscriptions"][0];
        assert_eq!(q["ready"], 2);
        assert_eq!(q["retry"], 1);
        assert_eq!(q["acked"], 1);
        assert_eq!(q["lag"], 3);
        let a = run(
            &mut e,
            Role::Consumer,
            "worker",
            json!({"op":"poll","topic":"payments","subscription":"queue"}),
        );
        assert_eq!(a["message"]["offset"], 2);
        assert_eq!(e.overview(now())["subscriptions"][0]["inflight"], 1);
    }
}

#[cfg(test)]
mod migration_history_tests {
    use super::*;
    use std::{fs, path::PathBuf};
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "nexus-history-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    #[test]
    fn migration_preserves_complete_history_and_fences_failed_import() {
        let temp = Temp::new();
        let source = temp.0.join("source");
        let destination = temp.0.join("destination");
        let mut engine = Engine::open(&source, true).unwrap();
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
        for command in [
            json!({"op":"create_topic","topic":"alpha"}),
            json!({"op":"create_topic","topic":"beta"}),
            json!({"op":"publish","topic":"alpha","idempotency_key":"k","payload":{"nested":[1,2,3]}}),
            json!({"op":"overview"}),
            json!({"op":"audit"}),
        ] {
            let result =
                engine.execute_pending(actor.clone(), serde_json::from_value(command).unwrap());
            assert!(result.is_ok());
            assert!(engine.finish_batch());
        }
        drop(engine);
        let (lock, original) = Engine::migration_source(&source).unwrap();
        drop(lock);
        let expected: Vec<Value> = original
            .iter()
            .map(|event| serde_json::to_value(event).unwrap())
            .collect();
        crate::shard_workers::migrate_single(&source, &destination, 4).unwrap();
        let mut recovered = Vec::new();
        for shard in 0..4 {
            let path = destination.join("shards").join(format!("{shard:04}"));
            let (wal, events) = Wal::open::<Event>(&path).unwrap();
            for event in events {
                let audit_id = event.audit.as_ref().unwrap().event_id;
                let mut value = serde_json::to_value(event).unwrap();
                value["id"] = json!(audit_id);
                recovered.push(value);
            }
            drop(wal);
        }
        recovered.sort_by_key(|event| event["id"].as_u64().unwrap());
        assert_eq!(recovered, expected);

        // A semantically invalid, CRC-valid source must not commit a new root.
        let bad = temp.0.join("bad-source");
        let rejected = temp.0.join("rejected-destination");
        let (mut wal, _) = Wal::open::<Event>(&bad).unwrap();
        let event = Event {
            id: 1,
            change: Change::Topic {
                topic: "duplicate".into(),
            },
            audit: None,
            activity: None,
        };
        wal.append(&event).unwrap();
        let event = Event { id: 2, ..event };
        wal.append(&event).unwrap();
        wal.sync_pending().unwrap();
        drop(wal);
        assert!(crate::shard_workers::migrate_single(&bad, &rejected, 2).is_err());
        assert_eq!(
            fs::read(rejected.join("events.wal")).unwrap(),
            b"NXSHD000\n"
        );
    }
}
