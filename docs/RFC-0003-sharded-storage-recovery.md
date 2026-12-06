# RFC-0003 — Sharded Storage & Recovery (Alpha.2.5-C)

Status: development candidate. Offline single-node copy migration, not online rebalancing or distributed consensus.

## Offline migration contract

Stop all publishers, consumers and the source broker. Back up the source and ensure that a single-shard broker has recovered it cleanly. The source must be a committed single-WAL `NXWAL003` root. Legacy JSON/V1 stores must first be upgraded and recovered using the existing supported single-shard path. The destination must be a new directory outside the source; its parent must exist. Use a dedicated destination path and do not start any broker there until successful completion. Never open a shard child as a standalone broker, edit markers, or run two independent brokers against the same logical data.

```
splavmq migrate-single-to-shards /path/to/source /path/to/new-destination 4
```

The CLI does not start HTTP or require application tokens. It acquires the same exclusive source guard lock as the single-shard broker and holds it until the destination is synced. The reader opens source files read-only, verifies segment headers, sequence, lengths, CRCs and decoded events, and refuses incomplete final frames and unfinished rotations. It does not repair, rewrite, rename or remove source files. A source with a retained legacy guard payload is accepted if the committed guard prefix is `NXWAL003` and committed segments are present. The reader uses memory proportional to decoded history; this is not yet a streaming migration tool. The source must be trusted and exclusive; protection against arbitrary external edits, hard-link manipulation and concurrent manual filesystem changes is outside scope.

The original per-topic history is redistributed by `fnv1a64-topic-v1`; records within a shard retain source order. Mutating records route by `Change` topic; no-op history routes by activity topic or the stored audit topic, or shard zero when neither exists. Event IDs are renumbered contiguously per shard. Message IDs, offsets, payload, timestamps, subscription policy, delivery state, existing receipts, idempotency keys, historical audit IDs and activity fields are preserved. Global audit entries are retained on shard zero. This does not preserve a single execution order for future commands across shards.

The original source record count is stored as the sequence base. Future multi-shard receipts use `64 * (source_records + local_sequence) + shard_id`, with checked arithmetic, so they cannot collide with historical single-shard receipts. Future audit IDs use `source_records + local_sequence` and must be interpreted with shard identity. An existing lease still obeys its original owner and absolute expiry. Downgrading a migrated root to stage B or older is not supported.

## Persistent layout and commit

The root lock and initializing marker `NXSHD000` are synchronized before writing child WALs. The importer validates replay while writing the new history, periodically syncs groups, then confirms every engine's final watermark. The root becomes `NXSHD002` only after all child WALs are synced. It stores routing version, shard count and source record count. Each child ownership marker `NXOWN002` repeats routing version, count, shard ID and source record count. Existing fresh stage-B layouts (`NXSHD001`/`NXOWN001`) remain supported with sequence base zero. Single-shard layout and `NXWAL003`/`NXSEG001` segment formats remain unchanged.

Startup checks the fixed layout and every owner marker, replays all shards and rejects a migrated root whose aggregate recovered record count is below the imported source record count. This lower bound is not a complete final-segment-loss detector or a per-shard history proof after subsequent writes. It is not a durable external commit index. A failure after the initial marker is synced leaves a fenced incomplete root; a crash before that marker may leave an empty directory or empty guard. Do not start a failed or interrupted destination even if it looks empty. Do not resume, delete or overwrite it automatically; inspect it and retry into another unused path from the unchanged source. Only use the destination after an explicit successful migration and validation. No automatic cutover occurs. Keep the source stopped until cutover; switching back after new writes to the destination would discard those writes. Do not advertise rollback as lossless once the destination has accepted writes.

To start a successfully migrated destination, use the same principals and `SPLAV_SHARDS=4 SPLAV_DATA=/path/to/new-destination` (replace four with the recorded count). Global overview, audit queries and metrics remain unavailable in multi-shard mode until stage D. Audit and activity history are stored and replayed but cannot yet be queried globally through HTTP. The migration does not add external services or Rust dependencies. No power-loss/device-failure proof, online migration, shard resizing, cross-shard transactions, replication, HA or production scalability guarantee is claimed.

## Validation

Full Rust quality gate, isolated `scripts/splavmq-sharded-migration-check.py`, existing stage-B multi-shard integration, single-shard compatibility and smoke. Tests compare source file hashes, physical frame counts, historical event content, active receipts, queue and DLQ state, stream cursors, deduplication and restart. A semantically invalid CRC-valid source must leave a fenced destination. This candidate requires real compilation and execution before use.
