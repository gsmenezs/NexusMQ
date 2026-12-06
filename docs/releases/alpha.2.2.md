# SplavMQ v0.1.0-alpha.2.2

> Historical release: terminology updated for the current documentation. Consult the original Git tag for the exact historical text and configuration.

## Indexed Queue Engine

### Architecture

- Offset frontier for previously undelivered messages.
- Sparse deadline tree for eligible retries and leases.
- Indexed dead-letter state.
- Incremental queue counters.
- Direct payload lookup by offset.
- Index reconstruction during WAL replay.
- Opportunistic Group Commit preserved.
- Backward-compatible WAL format.
- No additional Rust dependencies.

### Benchmark environment

- Linux WSL2 x86_64.
- 22 logical CPUs.
- 10,000 messages.
- 16 concurrent producers.
- 1 KiB JSON payload.
- HTTP/1.1 loopback with keep-alive.
- Audit enabled.
- Group Commit: 32 operations, zero artificial delay.

### Comparative benchmark

| Metric | Alpha.2.1 | Alpha.2.2 | Variation |
|---|---:|---:|---:|
| Publish msg/s | 3845.31 | 3912.48 | +1.75% |
| Queue msg/s | 286.87 | 313.87 | +9.41% |
| Stream msg/s | 14629.98 | 16420.09 | +12.24% |
| Publish p99 (ms) | 7.394 | 6.950 | -6.01% |
| Queue Poll p99 (ms) | 3.498 | 2.971 | -15.06% |
| Queue Poll+ACK p99 (ms) | 6.080 | 5.620 | -7.57% |
| CPU time (s) | 8.85 | 6.00 | -32.20% |
| RSS (KiB) | 54692 | 54912 | +0.40% |
| WAL bytes | 29968676 | 29968676 | 0% |

### Baseline benchmark

2,000 messages per scenario:

| Producers | Publish msg/s | Queue msg/s | Stream msg/s |
|---:|---:|---:|---:|
| 1 | 622.72 | 312.95 | 16123.23 |
| 4 | 1557.50 | 360.98 | 17167.06 |
| 16 | 3737.16 | 353.85 | 16307.93 |

### Observed regressions

- Duplicate publish throughput decreased by 9.04%.
- Duplicate publish p99 increased from 2.099 to 3.010 ms.
- Queue Poll+ACK requests exceeding 8 ms increased from 22 to 28.

These results represent individual experimental runs.
They do not establish causality, statistical significance,
or production performance guarantees.

### Validation

- Ten unit tests passed.
- Zero Clippy warnings.
- Cargo Deny passed.
- Cargo Audit passed.
- Ten process SIGKILL recovery runs passed.
- Cross-version WAL recovery passed.
- Smoke test passed.
- Five benchmark scenarios passed integrity checks.

### Known limitations

- Single-node engine.
- Centralized command execution.
- JSON-based WAL.
- Memory-resident payloads.
- Sequential durable Poll and ACK operations.
- Maximum 100,000 messages per topic.
- Workloads above 10,000 messages remain unvalidated.
- Storage latency variability under WSL2.
- End-to-end CLL8 remains unvalidated.
- Physical storage and power-loss recovery remain unvalidated.

### Next milestone

Alpha.2.3 - Binary Segmented Log.
