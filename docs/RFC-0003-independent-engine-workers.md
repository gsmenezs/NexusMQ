# RFC-0003 — Independent Engine Workers (Alpha.2.5-B)

Status: development candidate. No distributed consensus or production HA.

## Scope

`NEXUS_SHARDS` accepts 1..64, defaults to 1, and is immutable for an initialized multi-shard data root. Topic ownership uses `fnv1a64-topic-v1`. Each worker owns an independent engine, queue, group commit coordinator, WAL and watermarks. No topic or subscription state is shared between workers. Topics preserve their existing topic-local offsets, idempotency keys and message IDs. A single hot topic remains limited to its owner. Cross-topic order and cross-shard transactions are not provided.

The HTTP adapter routes commands after authentication, and the owner executes existing authorization and durable completion logic. A misrouted internal command fences the affected engine. On replay the recovered topic names must belong to that engine. Delivery receipts remain scoped to `(topic, subscription, offset, principal)`; multi-shard numeric receipts encode `64 * event_sequence + shard_id` with checked arithmetic. The single-shard receipt format remains unchanged. Receipts are not cryptographic capabilities.

## Admission

Each worker has 32 outstanding command permits. The global cap is `min(32 * shard_count, 128)`. Both permits are held until completion, including when the client disconnects. Saturation returns HTTP 503; clients must retry with backoff. These are operation limits, not byte limits or process memory limits. Per-engine alpha limits (100 topics, 100,000 messages per topic) remain in effect; total topic capacity therefore increases with shard count. No hot-shard fairness guarantee beyond the individual admission cap is claimed.

## Storage safety (minimum prerequisites brought forward from stage C)

Single-shard mode retains the existing root `events.wal` / `segments` layout. Multi-shard initialization requires an empty root. The root `events.wal` is an exclusive layout guard using the same advisory lock as the legacy writer. An initializing marker `NXSHD000` is synced before creating child directories. Each child has a synced ownership marker and an independent `NXWAL003` WAL. After all child WALs have been initialized and synced, the root guard is committed with `NXSHD001`, routing version and shard count. The lock stays alive in each worker for its lifetime. This is a minimal fixed-layout manifest embedded in the guard, not the final migration manifest.

Multi-shard startup validates the count, routing identifier, directory set, owner markers, WAL guards and segment directories, and then replays all engines before opening the HTTP listener. A missing, swapped or partially initialized shard fails closed. No implicit migration, resizing, directory recreation, downgrade or direct opening of a child directory is supported. An interrupted initialization requires explicit operator recovery; there is no automatic cleanup. Existing single-WAL stores must remain at one shard. Do not manually change the markers. This is not protection against arbitrary external modification, deletion of a final segment, power loss, or device failure.

## Global operations and observability

Until stage D, `overview`, `audit` and `/metrics` return HTTP 503 for authorized clients in multi-shard mode rather than pretending shard zero is the complete broker. Existing authentication/authorization checks apply; these rejected global requests are not recorded in a shard audit. Topic-local audit/activity records and durable watermarks continue to be persisted. Audit event IDs are local sequences; global audit identity will include shard identity in stage D. The console and existing NexusBench require the global APIs and must use single-shard mode until stage D. Multi-shard mode is opt-in and experimental.

## Validation

Run the full Rust quality gate, then the isolated `scripts/nexusmq-shard-workers-check.py`, single-shard cross-version compatibility and smoke tests. Measure throughput only after global observability and the multi-topic benchmark are implemented. A shared storage device can limit scaling; this design does not promise linear speedup.
