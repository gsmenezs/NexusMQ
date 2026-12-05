# RFC-0003 supplement: Compact Event Codec (Alpha.2.4-A)

Status: development candidate; Rust execution and benchmark validation required.

## Motivation and scope

Alpha.2.3 established segmented durable storage. The generic binary v1
encoding used 33,083,226 bytes for a 10,000-message comparative workload,
versus 29,968,676 bytes for the legacy JSON WAL (+10.39%). This stage changes
only the record payload encoding, reader compatibility and format guard;
Group Commit admission, queue semantics, segment rotation and sync policy
are unchanged. No new Rust dependencies. This is a dictionary-specialized
serde value codec, not a direct typed Event encoder; serde_json::Value is
still the intermediate representation.

## Wire format

The segment header (NXSEG001, 32 bytes), frame length, complemented length,
and CRC32 over encoded bytes remain unchanged. A v1 payload starts with a
tag 0 through 8. A v2 payload starts with 0xF2 followed by a value. The
value tags keep their v1 meanings. V2 changes the following representations:

- Unsigned integers: canonical unsigned LEB128, at most ten bytes.
- Negative signed integers: unsigned LEB128 of absolute magnitude, 1 through
  2^63 inclusive. The signed tag determines the sign. Positive integers use
  the unsigned tag. IEEE 754 binary64 values remain eight little-endian bytes.
- String lengths, object field counts and array lengths: unsigned LEB128.
- Object keys: one-byte ID; 0 means a literal UTF-8 key with a varint length.
  IDs 1 through 43 are fixed by the KEYS table in src/binary.rs. IDs may
  never be reordered or reused. All unknown names use the literal encoding.
  Known keys can be used anywhere, including arbitrary user payloads, with
  no semantic interpretation. Unknown nonzero IDs and duplicate keys fail closed.

The decoder rejects truncated, overflowing and noncanonical varints,
unknown tags, invalid UTF-8, duplicate keys, excess structural depth/node
counts and trailing bytes. Existing 16 MiB record, 256 depth and 2,100,000
node limits remain in force. Key/value semantics and JSON number categories
are preserved subject to the existing serde data model. No compression or
per-topic offset index is introduced.

## Upgrade contract

NXWAL003 is the incompatible-writer guard. Readers accept legacy JSON
(NXWAL001), old segmented storage (NXWAL002) and compact-capable segmented
storage (NXWAL003). A v1 segmented store is structurally validated and synced
before the guard is upgraded under the existing exclusive lock. Old frames
are not rewritten, except existing active-tail repair for incomplete writes.
New records use v2; old and new records may share the same segment. A store
with NXWAL002 must contain v1 frames only. The guard is synchronized before
new v2 appends are permitted. The Alpha.2.3 broker must reject NXWAL003 even
if no v2 record has been appended. Legacy JSON migration retains the existing
staging protocol; a new migration stages v2 records and commits NXWAL003.
A previously committed v1 staging directory is recoverable.

The guard update is one in-place format marker transition, not a general
transactional migration facility. Back up the entire offline data directory
before an upgrade. No automatic downgrade, power-loss certification, or
protection against arbitrary external deletion is provided. Restoring the
pre-upgrade backup discards subsequent writes. Do not use production data.

## Validation plan

- Golden fixtures for v1 and v2; arbitrary keys, integer limits, floats and
  nested values; malformed varints and duplicate field IDs.
- Mixed v1/v2 frames in a real segment and subsequent rotation; guard update
  only after structural validation; unchanged v1 prefix; full replay.
- All previous unit tests, Clippy, RustSec and cargo-deny gates.
- Real Alpha.2.3 writer -> candidate reader, subsequent append and restart,
  and rejection by old writer. Repeat legacy JSON migration as a separate test.
- Multi-segment crash regression and smoke test.
- Compare 10,000 messages with identical producer count, payload and segment
  target. Record binary hashes, CPU, latency, sync duration, disk size and
  integrity. Repeat before attributing measured performance differences.

No performance target is guaranteed. The next stages (byte-aware batching
and commit watermarks) are intentionally not included in this candidate.
