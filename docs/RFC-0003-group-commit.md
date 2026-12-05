# RFC-0003 — Group Commit (increment 1)

Status: development candidate; requires Rust compilation and acceptance tests.
Scope: single-node alpha, existing NXWAL001 format. No changes to API, Event schema, ACLs, or default audit policy. Apache-2.0 project.

## Design

An exclusive engine worker receives commands over a bounded synchronous channel. The HTTP tasks use nonblocking admission and await a oneshot response. The 32 admission permits are held until the worker completes each job, even when a client disconnects. Commands are processed in arrival order; each plans against the previous speculative state. The WAL appends the same length/CRC/JSON record format as alpha.1. A single sync_all() makes the pending records durable before any reply in the group is released. Metrics requests act as barriers and run outside speculative batches. A group is not an atomic multi-command transaction: after a failure, complete unacknowledged records may be recovered. Use the same idempotency key and payload to retry an uncertain publication. Do not assume a 503 after admission means no operation occurred.

If a write, state application or sync fails, the engine is fenced: all replies for the affected batch are 503 and subsequent command and metrics requests fail closed until restart. Recovery uses the existing partial-tail and checksum rules and syncs recovered records before accepting requests. This design relies on the filesystem and storage honoring sync_all; it is not replicated durability.

## Settings

- NEXUS_GROUP_MAX_BATCH: 1..32 commands, default 32. A value of 1 preserves one-command sync semantics without a batching delay.
- NEXUS_GROUP_WAIT_US: 0..2000 microseconds, default 0. Zero drains already queued jobs without deliberate waiting. Positive values are a collection budget, not a hard real-time deadline.
- Existing HTTP request body and payload limits remain. Admission bounds the number of accepted jobs, not total process memory or HTTP parsing/response buffers. No exact byte budget is implemented in this increment.

## Metrics

Successful runtime WAL synchronizations, events synchronized, cumulative sync duration and largest successful group are exported as nexus_wal_syncs_total, nexus_wal_synced_events_total, nexus_wal_sync_duration_seconds_total and nexus_wal_max_batch_events. Startup/recovery syncs are excluded; these counters reset on restart. The benchmark adds a metrics read after its timed stages only. Its original workload and integrity checks remain unchanged. The mean events per sync is across all phases, not just publication.

## Acceptance

Run rustfmt, cargo check, Clippy with -D warnings, all unit tests, cargo deny, cargo audit, and the same NexusBench workload used for alpha.1. New tests cover ordered group processing, same-batch duplicate/conflict handling, replay, sync failure fencing, and a metrics barrier. Repeat with max batch 1 / wait 0 and with defaults to distinguish batching from worker changes. Real power-loss, disk failure, and sustained overload testing remain necessary. Single-owner processing, JSON WAL, linear queue scanning, no TLS and no replication remain limitations. No performance or security certification is claimed.
