# SplavMQ v0.1.0-alpha.2.4 — Compact WAL, Byte-Aware Batching & Commit Watermarks

> Historical release: terminology updated for the current documentation. Consult the original Git tag for the exact historical text and configuration.

Development preview of the Splav Engine. This release candidate remains a single-node, single-owner broker. It is not production-ready.

## Changes

- **Compact Event Codec:** binary v2 uses canonical variable-length integers and a fixed dictionary of 43 field names, with literal fallback for arbitrary keys. Frame checksums, segment layout, and mixed v1/v2 replay are preserved. This is a compact encoding, not compression.
- **Byte-Aware Batching:** group boundaries account for encoded frame bytes, including frame headers and audit metadata. The default target is 2 MiB, with at most 32 admitted commands and zero configured collection wait. The target is checked after each command; an indivisible record can overshoot it. This is not a hard memory or ingress admission limit.
- **Commit Watermarks:** explicit append and durable prefix positions in records and frame bytes. Durable positions advance only after successful logical group synchronization. Successful replies require the durable position to cover the relevant applied events. Inconsistent accounting or failed persistence fences the engine.
- **Observability:** group size and closure-reason metrics, six watermark gauges, and benchmark validation of frame accounting. Watermarks are reconstructed during recovery; process-local counters reset. Metrics requests remain coordinator barriers, so pending gauges normally read zero after successful collection.
- **Tooling:** benchmark executable selection by `--binary`, executable SHA-256 reporting, watermark recovery checks, and a publish-only ABBA diagnostic. No new Rust dependencies in this increment.

## Configuration

| Environment variable | Default |
|---|---:|
| `SPLAV_GROUP_MAX_BATCH` | 32 |
| `SPLAV_GROUP_MAX_BYTES` | 2097152 |
| `SPLAV_GROUP_WAIT_US` | 0 |
| `SPLAV_SEGMENT_BYTES` | 268435456 |

These are experimental defaults, not production sizing recommendations.

## Storage compatibility

The current format guard is `NXWAL003`. Legacy JSON (`NXWAL001`) and segmented binary v1 (`NXWAL002`) are supported upgrade sources. Existing v1 frames may coexist with new v2 frames after upgrade. The older writer is expected to reject the upgraded guard. There is no supported automatic downgrade. Take an offline backup of the entire data directory before upgrading; restoring that backup discards subsequent writes. This development preview must not be used with production data.

## Validation evidence (pre-version-bump candidate)

- Rust quality gate passed (format, check, Clippy with warnings denied, unit tests, cargo-deny, cargo-audit, release build); final versioned release gate is separate.
- Four distinct cross-version recovery paths passed: Alpha.2.2, Alpha.2.3, Alpha.2.4-A and Alpha.2.4-B writers to the consolidated candidate. Older format migration and legacy-writer rejection were checked.
- Five dedicated watermark SIGKILL recovery runs passed at byte targets of 1, 4096, 131072 and 2097152 bytes (the last twice). All 320 confirmed publishes were recovered; 80 uncertain publishes were exercised through recovery/retry. Queue ACKs, stream cursor, payload replay, deduplication and audit checks passed.
- Five candidate watermark benchmark reports passed, including forced rotation across 62 segments. The integrated 100,000-message run and the final candidate smoke test passed.
- The integrated run ended at 304,204 appended and durable records, 197,305,635 durable frame bytes, and zero pending records/bytes at the metrics barrier.

## Measured performance and storage

Measurements are from Linux x86_64 WSL2, 22 logical CPUs, HTTP/1.1 loopback, 16 producers, 1 KiB JSON payloads, audit enabled, and 64 MiB segments. The integrated workload uses sequential publish, queue and stream stages. These are request/response timings, not end-to-end live delivery latency.

| Integrated 100,000-message workload | Alpha.2.3 | Alpha.2.4 candidate |
|---|---:|---:|
| WAL bytes | 330,360,554 | 197,305,739 |
| Segments | 5 | 3 |
| Persisted records | 304,204 | 304,204 |
| Publish messages/s | 2,480.16 | 1,928.56 |
| Queue messages/s | 113.39 | 107.92 |
| Stream messages/s | 5,052.82 | 5,028.54 |
| Publish p99 (ms) | 11.134 | 12.058 |
| Publish p99.99 (ms) | 20.240 | 26.075 |
| CPU seconds | 70.45 | 77.16 |
| RSS (KiB) | 505,304 | 505,012 |

The measured WAL footprint fell by **40.28%** for the equivalent workload. Memory use was essentially unchanged. The historical throughput comparison showed a 22.24% publication decrease and is not a controlled paired comparison.

A subsequent publish-only ABBA diagnostic used four fresh 100,000-message runs (old, new, new, old). All four passed. Median publication throughput was 2,172.66 vs 3,912.66 messages/s; median p99 was 12.318 vs 7.073 ms; median p99.99 was 23.496 vs 25.397 ms. Mean-sync-time medians were 3.379 vs 1.311 ms, respectively. The old binary's two runs varied from 2,671.86 to 1,673.46 messages/s without code changes. Different I/O conditions confound the version comparison. The initial throughput decrease did not reproduce in this diagnostic, but neither a causal speedup nor performance non-regression has been established. No throughput or latency SLO is claimed.

Candidate executable SHA-256: `1774aa1c0151083a8721efcf395a8ff72ce9407ea91ca76d4c627a6a47475d5e`. The versioned release build will have a different identity; reports must retain their original hashes.

## Known limitations and next steps

- Process SIGKILL recovery is not certification against power loss, device failure, or node loss.
- The local durable watermark is not a distributed quorum commit index or a separately persisted historical acknowledgement marker.
- The broker still uses a single engine owner and memory-resident state. There is no Raft replication, production HA, bounded cache, tiered storage, or production protocol/security stack in this increment.
- Next: Alpha.2.5 Parallel Shard Engine, followed by batch poll/ACK/prefetch and checkpoint/bounded-cache work. Multi-Raft remains a later milestone.

## Versioned release validation

- Version: `0.1.0-alpha.2.4`
- Release quality gate: PASS
- Release executable SHA-256:
  `63d30c8b99af0f33412d2bb04ed8381373b47953ee395049c67b554097dd781f`

The benchmark reports retain the original executable hashes
used during candidate validation.
