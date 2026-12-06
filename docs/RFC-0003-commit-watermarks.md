# RFC-0003 extension: Commit Watermarks (Alpha.2.4-C)

Status: development candidate. Single-owner, single-node WAL.

## Definitions

A watermark is an exclusive prefix position (record count and total frame bytes).
Zero denotes an empty log. Records include all WAL events, including audit-only
and activity-only records, not just published messages. Frame bytes include
12-byte frame headers and encoded data, excluding segment headers, guard and
retained legacy file bytes. Positions span segments, not topic offsets.

Append advances only after a complete frame write succeeds. Durable advances
only at a successful logical group boundary, after all its frames are synced.
A rotation may sync a subset of an unfinished group: durable intentionally
lags those physical writes. The WAL checks that appended minus durable equals
pending counts and bytes. The engine checks that the append record position
matches the applied event sequence and that the durable position reaches the
required group boundary before returning success to the coordinator. Existing
FIFO and metrics barriers are unchanged. A failed write, sync or invariant
fences execution; it does not imply that uncertain writes were discarded.
No extra fsync, file, wire format or dependency is introduced.

## Recovery

Replay validates frames, segment ordering and state, repairs an incomplete
active tail, and syncs the retained prefix using the existing recovery logic.
Both watermarks initialize to that recovered prefix, while per-process sync
counters initialize to zero. Complete frames whose original acknowledgement
was uncertain may be recovered. This does not reconstruct historical ACKs or
prove power-loss durability. Positions are monotonic within a healthy process;
across restart the recovered prefix is authoritative. No separate persisted
commit marker, distributed quorum, transactional batch, retention or checkpoint
is introduced. Future compaction requires a durable base-position design.

## Metrics

All are gauges, with no additional labels:

- splav_wal_append_watermark_records
- splav_wal_durable_watermark_records
- splav_wal_append_watermark_bytes
- splav_wal_durable_watermark_bytes
- splav_wal_pending_records
- splav_wal_pending_bytes

A successful metrics request is a coordinator barrier and normally observes
zero pending frames. These gauges are not live in-flight telemetry; a fenced
engine returns HTTP 503. Existing sync counters remain process-local.

## Validation

Unit tests cover rotation, failed synchronization, recovered prefix, zero-work
commit, pending accounting mismatch, and a read-only command observing a
speculative group. The dedicated process-crash test checks both watermarks and
frame CRC/length/sequence against actual files before crash, immediately after
restart and after retries and consumption. SplavBench checks all six gauges
and file size/accounting for fresh directories when the metrics are available.
No production performance or power-loss claims are made.
