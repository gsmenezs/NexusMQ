//! Global queries over independently durable shard snapshots.
use crate::{
    engine::{Actor, Command, Failure},
    group_commit::{CommandJob, Work},
    App,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use tokio::sync::oneshot;

type Result<T> = std::result::Result<T, Failure>;
fn unavailable() -> Failure {
    Failure::new(503, "global snapshot unavailable; retry with backoff")
}
fn malformed() -> Failure {
    Failure::new(503, "invalid shard snapshot")
}

async fn read(
    app: &App,
    id: usize,
    actor: Actor,
    command: Command,
    audited: bool,
) -> Result<Value> {
    let worker = app.workers.get(id).ok_or_else(unavailable)?;
    let permit = worker.admit(&app.capacity).map_err(|_| unavailable())?;
    let (reply, receiver) = oneshot::channel();
    let job = Box::new(CommandJob {
        actor,
        command,
        reply,
        permit,
    });
    let work = if audited {
        Work::Command(job)
    } else {
        Work::GlobalRead(job)
    };
    worker.sender.try_send(work).map_err(|_| unavailable())?;
    receiver.await.map_err(|_| unavailable())?
}

pub(crate) async fn command(app: &App, actor: Actor, command: Command) -> Result<Value> {
    // At most one global fanout, including metrics, may be active. Per-worker
    // admission remains held by the job even when the HTTP client disconnects.
    let _query = app
        .global_queries
        .try_acquire()
        .map_err(|_| unavailable())?;
    if !actor.principal.as_ref().is_some_and(|p| command.allowed(p)) {
        // Preserve denied-query auditing on the designated global owner.
        return read(app, 0, actor, command, true).await;
    }
    let limit = match &command {
        Command::Overview => None,
        Command::Audit { limit } => Some(limit.unwrap_or(100).clamp(1, 1000)),
        _ => return Err(malformed()),
    };
    let mut snapshots = Vec::with_capacity(app.workers.len());
    for id in 1..app.workers.len() {
        snapshots.push((
            id,
            read(app, id, actor.clone(), command.clone(), false).await?,
        ));
    }
    // One durable audit record, on shard zero, only after the other reads succeed.
    snapshots.push((0, read(app, 0, actor, command, true).await?));
    match limit {
        None => merge_overview(snapshots),
        Some(n) => merge_audit(snapshots, n),
    }
}

fn take_array(value: &mut Value, name: &str) -> Result<Vec<Value>> {
    value
        .get_mut(name)
        .and_then(|v| v.as_array_mut())
        .map(std::mem::take)
        .ok_or_else(malformed)
}
fn tag(row: &mut Value, shard: usize) -> Result<()> {
    row.as_object_mut()
        .ok_or_else(malformed)?
        .insert("shard".into(), json!(shard));
    Ok(())
}
fn merge_overview(snapshots: Vec<(usize, Value)>) -> Result<Value> {
    let count = snapshots.len();
    let mut topics = Vec::new();
    let mut subscriptions = Vec::new();
    let mut applications = Vec::new();
    let mut owners = BTreeMap::new();
    let mut enabled = None;
    for (id, mut snapshot) in snapshots {
        let audit = snapshot["audit_enabled"].as_bool().ok_or_else(malformed)?;
        if enabled.is_some_and(|v| v != audit) {
            return Err(malformed());
        }
        enabled = Some(audit);
        for mut topic in take_array(&mut snapshot, "topics")? {
            let name = topic["topic"].as_str().ok_or_else(malformed)?.to_owned();
            if owners.insert(name, id).is_some() {
                return Err(malformed());
            }
            tag(&mut topic, id)?;
            topics.push(topic);
        }
        for mut sub in take_array(&mut snapshot, "subscriptions")? {
            if sub["topic"].as_str().and_then(|t| owners.get(t)) != Some(&id) {
                return Err(malformed());
            }
            tag(&mut sub, id)?;
            subscriptions.push(sub);
        }
        for mut app in take_array(&mut snapshot, "applications")? {
            tag(&mut app, id)?;
            applications.push(app);
        }
    }
    topics.sort_by(|a, b| a["topic"].as_str().cmp(&b["topic"].as_str()));
    subscriptions.sort_by(|a, b| {
        (a["topic"].as_str(), a["subscription"].as_str())
            .cmp(&(b["topic"].as_str(), b["subscription"].as_str()))
    });
    applications.sort_by(|a, b| {
        (
            a["principal"].as_str(),
            a["topic"].as_str(),
            a["operation"].as_str(),
        )
            .cmp(&(
                b["principal"].as_str(),
                b["topic"].as_str(),
                b["operation"].as_str(),
            ))
    });
    Ok(
        json!({"node":"local", "mode":"single_node_sharded_alpha", "shard_count":count,
        "snapshot_consistency":"per_shard_durable", "audit_enabled":enabled.ok_or_else(malformed)?,
        "topics":topics,"subscriptions":subscriptions,"applications":applications}),
    )
}

fn merge_audit(snapshots: Vec<(usize, Value)>, limit: usize) -> Result<Value> {
    let count = snapshots.len();
    let mut enabled = None;
    let mut tails = Vec::with_capacity(count);
    for (id, mut snapshot) in snapshots {
        let audit = snapshot["enabled"].as_bool().ok_or_else(malformed)?;
        if enabled.is_some_and(|v| v != audit) {
            return Err(malformed());
        }
        enabled = Some(audit);
        let mut events = take_array(&mut snapshot, "events")?;
        let mut last = None;
        for event in &mut events {
            let seq = event["event_id"].as_u64().ok_or_else(malformed)?;
            if event["at_ms"].as_u64().is_none() || last.is_some_and(|n| seq >= n) {
                return Err(malformed());
            }
            last = Some(seq);
            tag(event, id)?;
            event["audit_id"] = json!(format!("{id}:{seq}"));
        }
        tails.push((id, VecDeque::from(events)));
    }
    // Merge only the newest local suffixes; preserve each shard's reverse WAL
    // order even if the wall clock moves backwards. Timestamps break ties
    // between the current heads, not between all historical events.
    let mut events = Vec::new();
    while events.len() < limit {
        let Some(index) = tails
            .iter()
            .enumerate()
            .filter_map(|(i, (id, tail))| {
                tail.front().map(|v| {
                    (
                        i,
                        (
                            v["at_ms"].as_u64().unwrap_or(0),
                            *id,
                            v["event_id"].as_u64().unwrap_or(0),
                        ),
                    )
                })
            })
            .max_by_key(|(_, key)| *key)
            .map(|(i, _)| i)
        else {
            break;
        };
        if let Some(event) = tails[index].1.pop_front() {
            events.push(event);
        }
    }
    Ok(
        json!({"enabled":enabled.ok_or_else(malformed)?,"events":events,"shard_count":count,
        "snapshot_consistency":"per_shard_durable","ordering":"merge_local_reverse_sequence_by_head_timestamp"}),
    )
}

async fn read_metrics(app: &App, id: usize) -> Result<String> {
    let worker = app.workers.get(id).ok_or_else(unavailable)?;
    let permit = worker.admit(&app.capacity).map_err(|_| unavailable())?;
    let (reply, receiver) = oneshot::channel();
    worker
        .sender
        .try_send(Work::Metrics { reply, permit })
        .map_err(|_| unavailable())?;
    receiver.await.map_err(|_| unavailable())?
}

pub(crate) async fn metrics(app: &App) -> Result<String> {
    let _query = app
        .global_queries
        .try_acquire()
        .map_err(|_| unavailable())?;
    let mut snapshots = Vec::with_capacity(app.workers.len());
    for id in 0..app.workers.len() {
        snapshots.push((id, read_metrics(app, id).await?));
    }
    let mut out = merge_metrics(snapshots)?;
    out.push_str(&format!(
        "# TYPE nexus_shards_configured gauge\nnexus_shards_configured {}\n",
        app.workers.len()
    ));
    for (name, kind) in [
        ("nexus_shard_healthy", "gauge"),
        ("nexus_shard_inflight_commands", "gauge"),
        ("nexus_shard_admission_rejected_total", "counter"),
    ] {
        out.push_str(&format!("# TYPE {name} {kind}\n"));
        for (id, worker) in app.workers.iter().enumerate() {
            let value = match name {
                "nexus_shard_healthy" => 1,
                "nexus_shard_inflight_commands" => worker.inflight() as u64,
                _ => worker.rejected(),
            };
            out.push_str(&format!("{name}{{shard=\"{id}\"}} {value}\n"));
        }
    }
    Ok(out)
}

// Internal exposition has only TYPE metadata and scalar samples with validated
// ASCII labels. Group families together and add one bounded shard dimension.
// Reject unexpected format rather than publish invalid or duplicate series.
fn merge_metrics(snapshots: Vec<(usize, String)>) -> Result<String> {
    let mut families: BTreeMap<String, (String, Vec<String>)> = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for (id, text) in snapshots {
        let mut types = BTreeMap::new();
        for line in text.lines() {
            if let Some(meta) = line.strip_prefix("# TYPE ") {
                let (name, kind) = meta.split_once(' ').ok_or_else(malformed)?;
                if !matches!(kind, "counter" | "gauge") || types.insert(name, kind).is_some() {
                    return Err(malformed());
                }
                let entry = families
                    .entry(name.to_owned())
                    .or_insert_with(|| (kind.to_owned(), Vec::new()));
                if entry.0 != kind {
                    return Err(malformed());
                }
            } else if !line.is_empty() {
                let (series, value) = line.split_once(' ').ok_or_else(malformed)?;
                if value.parse::<f64>().ok().is_none_or(|n| !n.is_finite()) {
                    return Err(malformed());
                }
                let (name, labeled) = if let Some((name, labels)) = series.split_once('{') {
                    let labels = labels.strip_suffix('}').ok_or_else(malformed)?;
                    if labels.is_empty() || labels.contains("shard=") {
                        return Err(malformed());
                    }
                    (name, format!("{name}{{{labels},shard=\"{id}\"}}"))
                } else {
                    (series, format!("{series}{{shard=\"{id}\"}}"))
                };
                if !types.contains_key(name) || !seen.insert(labeled.clone()) {
                    return Err(malformed());
                }
                families
                    .get_mut(name)
                    .ok_or_else(malformed)?
                    .1
                    .push(format!("{labeled} {value}\n"));
            }
        }
    }
    let mut out = String::new();
    for (name, (kind, lines)) in families {
        out.push_str(&format!("# TYPE {name} {kind}\n"));
        for line in lines {
            out.push_str(&line);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn ok<T>(r: Result<T>) -> T {
        r.unwrap_or_else(|e| panic!("{}: {}", e.status, e.message))
    }
    fn overview(topic: &str) -> Value {
        json!({"audit_enabled":true,"topics":[{"topic":topic}],"subscriptions":[{"topic":topic,"subscription":"q"}],"applications":[]})
    }
    #[test]
    fn overview_merges_sorted_topics_and_rejects_duplicate_owners() {
        let v = ok(merge_overview(vec![(1, overview("b")), (0, overview("a"))]));
        assert_eq!(v["topics"][0]["topic"], "a");
        assert_eq!(v["subscriptions"][1]["shard"], 1);
        assert!(merge_overview(vec![(0, overview("a")), (1, overview("a"))]).is_err());
    }
    #[test]
    fn audit_ids_are_scoped_and_local_order_survives_clock_regression() {
        let v = ok(merge_audit(
            vec![
                (
                    0,
                    json!({"enabled":true,"events":[{"event_id":2,"at_ms":1},{"event_id":1,"at_ms":10}]}),
                ),
                (
                    1,
                    json!({"enabled":true,"events":[{"event_id":2,"at_ms":5}]}),
                ),
            ],
            3,
        ));
        assert_eq!(v["events"][0]["audit_id"], "1:2");
        assert_eq!(v["events"][1]["audit_id"], "0:2");
        assert_eq!(v["events"][2]["audit_id"], "0:1");
    }
    #[test]
    fn audit_limit_is_global_and_rejects_invalid_sequence() {
        let a =
            json!({"enabled":true,"events":[{"event_id":2,"at_ms":2},{"event_id":1,"at_ms":1}]});
        let v = ok(merge_audit(vec![(0, a.clone()), (1, a)], 1));
        assert_eq!(v["events"].as_array().unwrap().len(), 1);
        assert!(merge_audit(
            vec![(
                0,
                json!({"enabled":true,"events":[{"event_id":1,"at_ms":1},{"event_id":1,"at_ms":2}]})
            )],
            2
        )
        .is_err());
    }
    #[test]
    fn prometheus_families_are_grouped_and_samples_are_shard_scoped() {
        let a = "# TYPE wal gauge\nwal 4\n# TYPE sub gauge\nsub{topic=\"a\"} 2\n".to_owned();
        let out = ok(merge_metrics(vec![(0, a.clone()), (1, a)]));
        assert_eq!(out.matches("# TYPE wal gauge").count(), 1);
        assert!(out.contains("wal{shard=\"0\"} 4\nwal{shard=\"1\"} 4\n"));
        assert!(out.contains("sub{topic=\"a\",shard=\"1\"} 2\n"));
        assert!(merge_metrics(vec![(0, "# TYPE wal gauge\nwal 1\nwal 2\n".into())]).is_err());
    }
    #[test]
    fn global_read_is_read_only_and_rejects_fenced_worker() {
        use crate::engine::{Engine, Principal, Role};
        use crate::shard_router::ShardRouter;
        let dir = std::env::temp_dir().join(format!(
            "nexus-global-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        struct Temp(std::path::PathBuf);
        impl Drop for Temp {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let temp = Temp(dir);
        let mut engine = Engine::open(&temp.0, true).unwrap();
        engine
            .bind_shard(ShardRouter::new(2).unwrap(), 1, 0)
            .unwrap();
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
        assert!(engine.global_read(&actor, &Command::Overview).is_ok());
        assert_eq!(engine.event_count(), 0);
        let anonymous = Actor {
            principal: None,
            peer_ip: "127.0.0.1".into(),
        };
        assert!(
            matches!(engine.global_read(&anonymous, &Command::Overview),Err(e) if e.status==401)
        );
        assert!(
            matches!(engine.execute_pending(actor.clone(),Command::Overview),Err(e) if e.status==503)
        );
        assert!(matches!(engine.global_read(&actor,&Command::Overview),Err(e) if e.status==503));
    }
}
