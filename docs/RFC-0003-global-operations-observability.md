# RFC-0003 — Global Operations & Observability

Status: Alpha.2.5-D development candidate.

## Scope

Restore `overview`, `audit` and `/metrics` in fixed-count multi-shard mode.
The default single-shard API and its metric exposition remain unchanged.
No on-disk format, topology, codec, dependency or routing change is required.

## Durable reads and admission

Global HTTP queries use a bounded fanout: at most one overview, audit or
metrics query may execute at a time. Each shard read is submitted sequentially
through its existing bounded worker admission. The read-only worker message
is a FIFO barrier, like the existing metrics message. It does not append a
record. No successful partial response is returned; a busy, disconnected or
fenced worker makes the query fail with HTTP 503. Existing authentication and
role/destination restrictions apply. The worker independently checks global
read authorization and equality of local append and durable positions.

Shard zero is the designated owner of global audit records. For authorized
queries, read the other shards before executing the normal audited command on
shard zero. The normal durability boundary applies to that audit record.
Denied queries are routed only to shard zero for existing denial auditing.
A query rejected by admission or an earlier failed worker may not have an audit
record; a locally successful audit record is not a proof that the HTTP response
was delivered or that later aggregation succeeded. Metrics reads are not audited.
No global transaction or atomic all-shard snapshot is provided. A worker's
state may advance after its read. There is no new explicit query deadline;
client timeouts do not cancel admitted worker operations.

## Overview

The response retains `node`, `audit_enabled`, `topics`, `subscriptions` and
`applications` and adds `shard_count` and `snapshot_consistency: per_shard_durable`.
Multi-shard mode is identified by `single_node_sharded_alpha`. Rows carry a
numeric `shard` field; topics and subscriptions are sorted by name. Duplicate
topic ownership or invalid snapshot structure is rejected. This is not a
cross-shard atomic snapshot or a global capacity guarantee.

## Audit

Local historical numeric `event_id` values are preserved, including migrated
records. Return `shard` and a composite string `audit_id` (`shard:event_id`).
The composite identity is scoped to a storage root/topology, not globally
unique across independent broker installations. Each shard returns a bounded
reverse-sequence suffix. Merge the current heads by timestamp, shard ID, and
local event ID, preserving local append order even when wall clocks regress.
Apply the requested limit once to the merged response (default 100, clamp
1..1000). This is not a globally ordered audit log, and timestamp regression
may make the result differ from a global timestamp sort. Audit entries retain
the existing metadata fields and no new payload or token fields are recorded.

## Prometheus

Every existing metric family is exposed with an additional bounded `shard`
label in multi-shard mode. Emit TYPE metadata once per family and group its
samples. No implicit sum is emitted for local watermarks. The internal text
merger accepts the scalar counter/gauge format currently emitted by the engine;
it is not a general Prometheus exposition parser.

New multi-shard-only series:

- `splav_shards_configured` (gauge): configured number of shards.
- `splav_shard_healthy{shard}` (gauge): 1 for each worker read successfully
  during a successful scrape. A failed/incomplete scrape returns 503 instead
  of synthetic zero values; use Prometheus `up` for scrape failure detection.
- `splav_shard_inflight_commands{shard}` (gauge): occupied admission permits
  sampled after collection, including internal reads and metrics requests;
  not a count of messages in delivery leases.
- `splav_shard_admission_rejected_total{shard}` (counter): failures to acquire
  global or local worker admission, attributed to the target shard. Does not
  count every possible HTTP 503. Resets on broker restart.

Existing subscription metrics include queue/stream lag, ready, inflight,
retry, DLQ and overdue leases. Existing label names and metric types remain.
The group metric `splav_group_closed_by_metrics_total` also counts closing a
batch at a global read barrier in this increment. Watermarks are local positions,
not broker-wide sequence numbers; summing them gives a volume, not a commit
position. Pending WAL metrics usually read zero because of worker barriers.
Shard label cardinality is bounded to 64; topic/subscription/principal labels
retain their pre-existing cardinality constraints. No message ID or receipt
labels are added. No new audit IDs or tokens are exposed via metrics.

## Validation

Five new Rust tests cover merge ordering and duplicate ownership, scoped audit
identity and clock regression, global audit limits and invalid sequences,
Prometheus family uniqueness and shard samples, and read-only/failed worker
behavior. Existing worker integration checks now exercise global queries.
A separate integration script opens actual Alpha.2.5-B data with the new
binary, validates lag and authorization, compares local record/byte watermarks
with physical segments, and verifies audit recovery. Execute these against
fresh temporary data before release. Rust compilation is pending on the
project development environment. No production availability or performance
claim is made.
