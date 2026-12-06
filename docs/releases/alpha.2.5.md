# 0.1.0-alpha.2.5 — Parallel Shard Engine (release draft)

Status: experimental local broker; functional validation completed before rebranding. The renamed executable, final version, and release tag are not yet validated or published.

## Changes

- Deterministic topic ownership (FNV-1a 64-bit), up to 64 independent workers and WALs, local and global bounded admission.
- Persistent topology and exclusive storage ownership; reject incompatible topology changes and implicit migration.
- Explicit offline single-shard-to-multishard migration into a new directory; historical state and source bytes preserved in tests.
- Global overview, audit and Prometheus metrics, with per-shard durable reads (not an atomic cross-shard snapshot).
- Multishard benchmark, crash-recovery tools, and storage calibration.

## Pre-rebranding validation

Stage-D executable SHA-256: `0e4c79278a62661cb75ad278de202a42760c8caad6997402167fb9a9febffb54`.

User-reported Linux WSL2 results: 45 unit tests passed; Clippy with warnings denied; cargo-deny and cargo-audit passed (67 dependencies scanned). Five stage-B recoveries, five stage-C migrations (137 historical records each), five stage-D global-operation tests and five in-flight process SIGKILL tests passed. In the in-flight tests, 415 confirmed publications were recovered before retry, and 31 of 79 uncertain publications were recovered before retry. These are process crash tests, not proof of power-loss or device-failure durability.

Thirty broker benchmark executions: 2,560,000 publications in total (two 16k pilots, fifteen 100k scaling runs at 16 producers, five 100k runs at 64 producers, four 32k wait calibration runs, four 100k hot-topic runs). All reported PASS. No claim of independent CI verification.

| Shards | 16 producers: median of 3 runs, msg/s | 64 producers: one run, msg/s |
|---:|---:|---:|
| 1 | 3129.86 | 3282.97 |
| 2 | 1054.75 | 4022.13 |
| 4 | 1005.50 | 3902.85 |
| 8 | 1027.82 | 3733.67 |
| 16 | 2430.91 | 3850.78 |

100k messages per run, 16 topics, JSON payload 1024 bytes, audit enabled, HTTP loopback, group wait 0 us, max batch 32, group byte target 2 MiB, segment size 64 MiB, WSL2 ext4 virtual storage. Single-shard has lower admission capacity; its 64-producer run recorded 21,249 HTTP 503 retries, versus zero on multishard. The observed +22.51% at two shards is exploratory, not a general scaling claim. At 16 producers all multishard median results were lower than single-shard. Hot-topic ABBA averages: 2937.64 vs 2969.32 msg/s (1 vs 16 shards), not a meaningful gain amid observed variability.

With four shards and 64 producers, the 1 ms group-wait calibration increased average events/sync from 2.335 to 3.160, but mean throughput rose only 1.47% and mean p99.99 increased. Keep default wait 0 us. A separate synthetic fixed-writer probe showed that restricting sync concurrency to one instead of 16 reduced throughput and increased end-to-end p99; no central sync limiter was added.

## Defaults and limitations

Default one shard, group max batch 32, group target 2 MiB, wait 0 us, segment 256 MiB. No change to durability or existing WAL codecs. Topic-level sharding does not parallelize a single hot topic; fixed topology requires explicit migration. No distributed consensus, HA, production TLS, native protocol, linear speedup or CLL8 claim. Global snapshots are per-shard durable, not atomic; migration loads decoded history in memory. Local WSL2 measurements are not production capacity figures. The current model is memory-resident and not production-ready.

## Before publication

Complete rebranding compatibility gate, confirm new name availability, preserve raw benchmark evidence and candidate checksums, bump Cargo version and lock root version, run the final gate and publish annotated tag only after approval.
