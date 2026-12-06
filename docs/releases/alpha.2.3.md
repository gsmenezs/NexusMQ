# SplavMQ v0.1.0-alpha.2.3

> Historical release: terminology updated for the current documentation. Consult the original Git tag for the exact historical text and configuration.

## Binary Segmented Log

### Architecture

- Versioned binary event encoding.
- Configurable segment size.
- Automatic segment rotation.
- CRC32 record integrity verification.
- Segment header and sequence validation.
- Active segment partial-tail recovery.
- Fail-closed behavior on detected corruption.
- Exclusive storage locking.
- Legacy JSON WAL migration.
- Protection against incompatible downgrade.
- Opportunistic Group Commit preserved.
- Indexed Queue Engine preserved.
- No additional Rust dependencies.

### Storage configuration

- Default segment size: 256 MiB.
- Minimum segment size: 64 KiB.
- Maximum segment size: 4 GiB.
- Configuration: SPLAV_SEGMENT_BYTES.
- Explicit little-endian encoding.

### Storage metrics

- splav_wal_segments
- splav_wal_segment_bytes
- splav_wal_active_segment_bytes
- splav_wal_segment_rotations_total

### Benchmark environment

- Linux WSL2 x86_64.
- 22 logical CPUs.
- HTTP/1.1 loopback with keep-alive.
- 16 concurrent producers.
- 1 KiB JSON payload.
- Audit enabled.
- Group Commit: 32 operations.
- Artificial batching delay: zero.

### Comparative benchmark

10,000 messages, 256 MiB segment target.

| Metric | Alpha.2.2 | Alpha.2.3 |
|---|---:|---:|
| Publish msg/s | 3679.31 | 3922.91 |
| Queue msg/s | 315.55 | 337.60 |
| Stream msg/s | 14201.97 | 14541.89 |
| Publish p99 (ms) | 7.617 | 6.971 |
| Queue Poll p99 (ms) | 3.237 | 2.700 |
| Queue Poll+ACK p99 (ms) | 6.030 | 5.224 |
| CPU time (s) | 6.48 | 5.76 |
| RSS (KiB) | 55184 | 55616 |
| WAL bytes | 29968676 | 33083226 |

### Observed improvements

- Publish throughput: +6.62%.
- Queue throughput: +6.99%.
- Stream throughput: +2.39%.
- Broker CPU time: -11.11%.
- Queue Poll p99 latency: -16.58%.

### Observed regressions

- WAL storage size increased by 10.39%.
- Duplicate publish throughput decreased by 15.97%.
- Duplicate publish p99 increased from 1.889 to 3.571 ms.
- Stream Fetch+Commit p99 increased from 6.145 to 7.206 ms.
- Queue Poll+ACK maximum latency increased to 37.219 ms.

These measurements represent individual experimental runs.
They do not establish statistical significance or causality.
Storage synchronization latency also varied between runs.

### Volume benchmarks

| Metric | 10000 | 50000 | 100000 |
|---|---:|---:|---:|
| Publish msg/s | 3922.91 | 3756.51 | 2480.16 |
| Queue msg/s | 337.60 | 132.79 | 113.39 |
| Stream msg/s | 14541.89 | 5225.21 | 5052.82 |
| Publish p99 (ms) | 6.971 | 7.614 | 11.134 |
| Publish p99.99 (ms) | 9.284 | 12.496 | 20.240 |
| CPU time (s) | 5.76 | 31.07 | 70.45 |
| RSS (KiB) | 55616 | 254704 | 505304 |
| WAL bytes | 33083226 | 165206490 | 330360554 |
| Segments | 1 | 3 | 5 |
| Integrity | PASS | PASS | PASS |

The 10000-message test used 256 MiB segments.
The larger volume tests used 64 MiB segments.

### Forced rotation benchmark

- 2000 messages.
- 64 KiB segment target.
- 104 segments created.
- Publish throughput: 2746.17 msg/s.
- Queue throughput: 316.96 msg/s.
- Stream throughput: 14283.94 msg/s.
- Integrity: PASS.

### Validation

- Sixteen unit tests passed.
- Zero Clippy warnings.
- Cargo Deny passed.
- Cargo Audit passed.
- Five multi-segment SIGKILL recovery runs passed.
- Cross-version WAL migration passed.
- Incompatible downgrade rejection passed.
- Restart after migration passed.
- Smoke test passed.
- All five benchmark scenarios passed integrity checks.

### Known limitations

- Experimental single-node broker.
- Centralized command execution.
- Generic binary event codec.
- Binary encoding is currently larger than legacy JSON.
- Memory-resident payloads and delivery state.
- Maximum 100000 messages per topic.
- Sequential durable Poll and ACK operations.
- No physical per-topic offset index yet.
- No bounded payload cache or compression yet.
- Large-volume crash recovery remains unvalidated.
- Power-loss and physical storage failure remain unvalidated.
- Migration requires additional storage space and a backup.
- Automatic downgrade is not supported.
- End-to-end CLL8 remains unvalidated.
- Benchmark results are not production guarantees.

### Next milestone

Alpha.2.4 - Byte-Aware Batching and Commit Watermarks.

Evaluate specialized binary encoding independently
before introducing byte-aware batching optimizations.
