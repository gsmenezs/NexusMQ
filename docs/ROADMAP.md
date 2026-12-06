# SplavMQ Engineering Roadmap

## Strategic phases

| Phase | Deliverables | Status |
|---|---|---|
| 0 - Local alpha | WAL, queues, streams, idempotency, retry, DLQ, audit, console and metrics | Completed |
| 1 - Robust core | Binary format, segments, indexes, limits, scheduler, clocks, GC and sequence deduplication | In progress |
| 2 - Local HA | Multi-Raft, snapshots, metadata, fencing and zone/rack placement | Planned |
| 3 - Security and telemetry | TLS/mTLS, granular ACLs, channel isolation, SSO, tracing, WORM audit, OTLP and console RBAC | Planned |
| 4 - Protocols | Kafka, Connect, MM2, AMQP 0-9-1, AMQP 1.0, MQTT and STOMP | Planned |
| 5 - Cloud and performance | Operator, KEDA, tiered storage, adaptive sharding, quotas and CLL8 | Planned |
| 6 - Geo-distribution | Federation, global namespace, ownership, active-active, active-standby and witness | Planned |
| 7 - Enterprise | z/OS bridges, XA, SDKs, schema registry, s390x, POWER and compliance | Planned |

## Nexus Adaptive Log Engine (Splav Engine)

| Milestone | Component | Status |
|---|---|---|
| Alpha.1 | Foundation Engine | Completed |
| Alpha.2.1 | Opportunistic Group Commit | Completed |
| Alpha.2.2 | Indexed Queue Engine | Completed |
| Alpha.2.3 | Binary Segmented Log | Completed |
| Alpha.2.4 | Compact Codec, Byte-Aware Batching and Commit Watermarks | Completed |
| Alpha.2.5 | Parallel Shard Engine | Next |
| Alpha.2.6 | Batch Poll, Batch ACK and Prefetch | Planned |
| Alpha.2.7 | Checkpoints and Bounded Cache | Planned |
| Alpha.2.8 | Adaptive Compression | Planned |
| Alpha.3 | Multi-Raft and Durable Quorum Replication | Planned |

## Architectural invariants

- Never acknowledge an uncommitted durable operation.
- Never require a full segment before message delivery.
- Preserve message ordering within its ordering domain.
- Preserve idempotency across recovery.
- Protect messages referenced by pending deliveries.
- Bound memory consumption and apply backpressure.
- Expose operational metrics and durable audit events.
- Validate performance through reproducible benchmarks.
- Never trade message integrity for benchmark results.
- Fail closed when durable state cannot be guaranteed.
- Security and testing accompany every development phase.

## Release gates

- Successful compilation and release builds.
- Zero compiler and Clippy warnings.
- No unresolved known vulnerabilities reported by release security checks.
- Unit, integration and recovery tests.
- Backward compatibility or explicit migration procedures.
- Reproducible benchmark reports.
- Documented limitations and operational boundaries.

## Current limitations

- Experimental single-node broker.
- Memory-resident payloads and delivery state.
- Generic binary segmented WAL.
- Centralized command execution.
- No distributed consensus or durable quorum replication yet.
- No production-grade remote exposure yet.
- Workloads above 100,000 messages per topic remain unvalidated.
- End-to-end CLL8 remains an engineering objective.
- Physical storage failure and power-loss durability remain unvalidated.

## Next priority

Alpha.2.5 - Parallel Shard Engine.

Introduce independent shard execution and WAL ownership.
Preserve ordering, idempotency, durable acknowledgements,
bounded admission and deterministic recovery.
Measure scalability across producer concurrency and CPU cores.
