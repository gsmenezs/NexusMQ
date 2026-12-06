# RFC-0003: Binary Segmented Log (Alpha.2.3 candidate)

Status: experimental implementation; Rust build and runtime validation pending.

## Scope

Replace the JSON WAL stream with a versioned binary representation of the existing
Serde data model, using the existing dependencies. The codec uses serde_json::Value
as an intermediate in memory; the on-disk representation is not JSON text.
This is not a schema-specialized event codec, compression, byte-aware batching,
physical topic-offset indexing, or disk-backed payload lookup. Those are separate
work items. The existing engine event schema and queue state machine are preserved.

## Storage format

All multibyte fields are little-endian. `events.wal` remains the exclusive lock
inode shared with legacy binaries. Its magic becomes `NXWAL002` for segmented stores.
It contains no new events after migration. Legacy bytes after the header are retained
as a pre-migration archive, not as a rollback mechanism. New stores use an 8-byte guard.

`segments/00000000000000000000.seg`, etc., are ordered by contiguous segment ID.
Each segment has a 32-byte header: magic `NXSEG001` (8), segment ID (u64), first
zero-based record ordinal (u64), IEEE CRC32 over first 24 bytes (u32), reserved zero
(u32). The highest numbered segment is active. Earlier segments are logically sealed.
A record is length (u32), bitwise complement of length (u32), IEEE CRC32 of the
payload (u32), then the binary payload. CRC32 uses the existing crc32fast dependency;
CRC32C is not implemented. A checksum is not an authentication mechanism.

The binary value tags are: 0 null; 1 false; 2 true; 3 u64; 4 i64; 5 IEEE-754 f64;
6 UTF-8 string; 7 array; 8 object. Strings have u32 byte length, arrays u32 element
count, objects u32 pair count followed by length-prefixed UTF-8 keys and values.
Numbers have eight-byte payloads. Object keys follow the deterministic map iteration
order of the current serde_json configuration. Unknown tags, duplicate keys, invalid
UTF-8, nonfinite floats, trailing bytes and impossible lengths are rejected. Encoded
frames are limited to 16 MiB, nesting to 256 and values to 2,100,000 nodes.
These limits are local alpha safeguards, not a production memory budget.

## Rotation and commit

`SPLAV_SEGMENT_BYTES` defaults to 268435456 (256 MiB) and accepts 65536..4294967296.
The target is soft for a single record larger than the target. No preallocation.
Before writing a record that would exceed the target, sync any dirty old segment,
create `.next`, write and sync the header, rename to the next segment name and sync
the segment directory. The new record is then appended. The final group barrier
syncs the active segment. No successful response is released until the entire group
barrier succeeds; earlier segments may contain durable but unacknowledged records.
A storage failure fences the engine. A group is not an atomic multi-command transaction.

The original sync counter counts record-bearing file syncs, including dirty rotations;
header and directory syncs are additional and excluded. Synced-event and max-batch
metrics refer to completed group barriers. New metrics expose segment count, total
segment bytes, active bytes and runtime rotations. Metrics reset on restart where
appropriate. Benchmark `wal_bytes` sums logical file sizes, not filesystem allocation.

## Migration and startup

1. Take the exclusive `events.wal` lock (same inode as old writers).
2. Validate the legacy header, frame CRCs and lengths. Repair only an incomplete tail
   as in the legacy format. Decode the legacy records.
3. Rebuild `.segments-staging` from the authoritative legacy WAL. Sync all files and
   directory metadata, including the data directory.
4. Overwrite the eight-byte guard magic in place with `NXWAL002` and sync the guard.
5. Rename staging to `segments`, sync the data directory, and replay the binary store.

If interrupted before step 4, the legacy guard stays authoritative and staging is
rebuilt on the next start. If interrupted after step 4, a committed staging directory
is published on the next start. The old binary refuses the changed magic and cannot
open the new store. Unknown/torn guard magic, missing guard with segments, or ambiguous
final/staging directories fail closed. There is no automatic downgrade. Back up the
entire stopped data directory before migration; restore the entire backup to revert,
which necessarily excludes writes performed after migration. Never edit the guard to
force a rollback. Migration needs space for both copies and may take substantial RAM.
Do not use the candidate against real or irreplaceable data before validation.

## Recovery model

Validate contiguous segment IDs, header CRC/ordinal, frame length complement, payload
CRC, binary structure and existing event sequence/state invariants. Truncate only an
incomplete final frame in the highest segment; incomplete sealed frames and complete
bad checksums fail closed. Discard an unpublished `.next` after checking the published
segments. Synchronize recovered records before serving them. The model assumes a
local filesystem honoring fsync and atomic same-directory rename and a trusted data
directory. Arbitrary deletion of the last segment or truncation that looks like an
incomplete tail cannot be distinguished from a crash; there is no durable external
commit manifest, authenticated storage, media-loss protection, or power-loss proof.
No retention, payload eviction, or checkpointing is added here.

## Validation gates

- Existing ten unit tests plus codec and five WAL tests (16 total expected).
- No new dependency, warnings or unresolved reported security advisories.
- Forced rotations, replay, old-writer migration, old-binary refusal and restart.
- Process SIGKILL during normal operation with small segments.
- Complete checksum corruption and sealed tail rejection, incomplete active tail repair.
- Measure publish, queue, stream, CPU, memory and total storage bytes on matched runs.
- Record regressions and storage sync variability; do not claim production CLL8.
