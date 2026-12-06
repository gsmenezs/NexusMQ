# RFC-0003 — Byte-Aware Batching (Alpha.2.4-B)

Status: development candidate; Rust quality gate and integration tests required.
Scope: single-owner, single-node engine; no protocol, event schema, codec, WAL guard, segment or frame format changes. No new dependencies.

## Accounting and boundaries

The existing bounded coordinator collects at most SPLAV_GROUP_MAX_BATCH commands in FIFO order. With zero wait, it only collects already-ready jobs. Execute them against the preceding speculative state, append each event once and charge the actual encoded frame length (12-byte frame header plus encoded data), including audit and activity metadata. No second serialization is introduced for accounting. An operation that does not create an event adds zero bytes.

After each command, close the current logical group when its accumulated frame bytes reach or exceed SPLAV_GROUP_MAX_BYTES. Synchronize the WAL and release only that group's replies before executing the remaining collected commands. The next logical group starts at zero pending bytes. Also close at the collection boundary (count, no ready work, configured wait budget or metrics barrier). The byte budget is an after-append target, not a strict cap: one final indivisible command may overshoot it. Current commands produce at most one WAL event. Do not fragment records. Existing HTTP payload limits still apply.

Pending bytes span segment rotation: sealing a segment may physically synchronize part of the group, but does not complete the logical group or release replies. At its end all frames must have been synchronized successfully. A failed append, state application or sync fences the engine, makes all affected group's replies 503 (unknown outcome) and rejects later work until restart. Replies from already completed groups remain valid. No multi-command transaction or new on-disk commit marker is introduced. Recovery may replay complete unacknowledged events; retry uncertain publishes using the original idempotency key and payload.

Metrics requests remain FIFO barriers and never observe speculative state. Admission permits stay held through the corresponding group's reply, even if the client disconnected. The 32-job admission cap is unchanged. The byte budget does NOT bound in-flight HTTP body buffers, admitted jobs, total memory, OS dirty pages or physical disk I/O. Byte-weighted ingress admission is a separate design task. This increment does not coalesce write syscalls or promise improved throughput: a smaller target can increase synchronization frequency.

## Configuration

- SPLAV_GROUP_MAX_BATCH: 1..32 commands, default 32.
- SPLAV_GROUP_MAX_BYTES: 1..67108864 bytes, default 2097152 (2 MiB). Experimental tuning parameter, not a production recommendation.
- SPLAV_GROUP_WAIT_US: 0..2000 microseconds, default 0 (changed from the original coordinator default of 250). Positive values explicitly opt into a bounded collection wait; not a real-time deadline.
- SPLAV_SEGMENT_BYTES: unchanged, independent from the group target.

## Runtime metrics

All counters reset at process startup. WAL byte counters exclude startup/recovery, segment headers, guard, metadata fsync and failed groups. The synced bytes counter advances only after a logical group's successful completion, even if some of its data was synchronized during rotation. Max/last batch bytes refer to groups containing at least one event; they may exceed the target by one final record. Physical fsync counters keep their previous meaning.

- splav_wal_synced_bytes_total: successfully completed logical group frame bytes.
- splav_wal_max_batch_bytes: maximum successful logical group frame bytes.
- splav_wal_last_batch_bytes: most recent non-empty successful logical group frame bytes.
- splav_group_target_bytes: effective configured target.
- splav_group_closed_by_{bytes,commands,drained,deadline,metrics}_total: mutually exclusive successful logical group closure reasons, including groups with zero WAL events. Bytes takes precedence when the final command reaches the target. Drained includes channel closure in zero-wait mode; deadline includes timeout/disconnection in positive-wait mode. Counts need not match physical syncs.

## Acceptance

- Preserve all 20 prior tests and add two tests: exact frame accounting across rotation and failed sync, and byte-target splitting with FIFO replies, an oversized record and metrics barrier.
- Repeat multi-segment SIGKILL recovery with a low byte target; verify fresh isolated storage. This does not establish power-loss durability.
- Benchmark the preserved Alpha.2.4-A executable and the new candidate with identical payloads and explicit zero wait. SplavBench --binary selects an executable without replacing target/release/splavmq. Optional byte metrics are accepted for the new executable and omitted for the baseline. Confirm SHA-256 and integrity, verify closure reasons and compare matched runs. Use both small payloads and larger payloads to exercise the threshold. Do not assume lower latency or higher throughput.
- Do not update Cargo package version or publish until Alpha.2.4-C and the final release gate.
