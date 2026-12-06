# SplavMQ v0.1.0-alpha.2.1

> Historical release: terminology updated for the current documentation. Consult the original Git tag for the exact historical text and configuration.

## Opportunistic Group Commit

### Architecture

- Dedicated engine coordinator.
- Bounded command admission and backpressure.
- Opportunistic batching of available operations.
- Maximum batch size: 32 operations.
- Default artificial batching delay: 0 microseconds.
- Durable WAL synchronization before acknowledgement.
- Engine fencing on WAL synchronization failure.
- Backward-compatible WAL format.
- No additional Rust dependencies.

### Performance

Reference workload:
- Linux WSL2 x86_64.
- 22 logical CPUs.
- 2,000 messages per scenario.
- 1,024-byte JSON payload.
- HTTP/1.1 loopback.
- Audit enabled.
- 16 concurrent producers.

| Metric | Alpha.1 | Alpha.2.1 |
|---|---:|---:|
| Publish throughput (msg/s) | 856.79 | 4072.79 |
| Publish p99 (ms) | 22.777 | 6.723 |
| Publish p99.9 (ms) | 23.240 | 7.682 |
| Publish max (ms) | 23.321 | 8.203 |
| Publish requests above 8 ms | 1996 | 1 |
| Queue throughput (msg/s) | 363.84 | 357.69 |
| Stream throughput (msg/s) | 17880.79 | 17044.61 |

Observed publish throughput improvement: 4.75x.
Observed publish p99 reduction: approximately 70.5%.

### Durability and recovery

- Seven unit tests passed.
- Five process SIGKILL recovery tests passed.
- Confirmed publications recovered successfully.
- Idempotency preserved across process restarts.
- Queue ACKs, stream cursors and audit records recovered.
- Power-loss and physical storage failure guarantees
  remain unvalidated.

### Storage diagnostics

Independent fio tests on WSL2 ext4 storage measured
approximately 4.74 ms average fsync latency and
210 synchronized writes per second.

Larger workloads demonstrated significant storage
latency variability and lower queue throughput.

### Known limitations

- Single-node engine.
- Centralized command processing.
- Linear queue lookup.
- Memory-resident message and delivery state.
- JSON-based WAL.
- No distributed consensus or replication.
- No validated end-to-end CLL8 guarantee.
- Repeat benchmark reports contain ambiguous default
  batching configuration metadata.

### Next milestone

Alpha.2.2 - Indexed Queue Engine.

Eliminate repetitive linear scans while preserving
durability, idempotency, ordering, retry, lease,
dead-letter and recovery semantics.
