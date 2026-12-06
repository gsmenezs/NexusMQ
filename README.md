<p align="center">
  <img src="assets/branding/splavmq-banner.png" alt="SplavMQ — unified messaging for queues and streams" width="100%" />
</p>

<h1 align="center">SplavMQ</h1>
<p align="center"><strong>Many protocols. One engine. One vision.</strong></p>
<p align="center">
  <img alt="Language: Rust" src="https://img.shields.io/badge/language-Rust-CE422B?logo=rust" />
  <img alt="License: Apache 2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue" />
  <img alt="Stage: experimental alpha" src="https://img.shields.io/badge/stage-experimental%20alpha-orange" />
  <img alt="Target: Linux" src="https://img.shields.io/badge/platform-Linux-222222?logo=linux" />
</p>
<p align="center">
  <a href="#quickstart">Quickstart</a> · <a href="#architecture">Architecture</a> · <a href="#performance">Performance</a> · <a href="docs/ROADMAP.md">Roadmap</a> · <a href="CONTRIBUTING.md">Contribute</a>
</p>

## Why SplavMQ?

Messaging infrastructure often forces a choice between task-oriented queues and replayable event streams. Applications that need both may end up operating several brokers, duplicating events and maintaining different delivery, retry, monitoring and security models.

SplavMQ is an open-source, Rust-powered messaging engine designed to bring these models together. Its central idea is simple: **store a message once in a logical append-only log and let independent subscriptions choose how to consume it.** A queue can process work with leases and acknowledgements while a stream can replay the same events using an independent cursor. No payload copy per subscription is required.

Our ambition is a cloud-native messaging platform with predictable durability, efficient batching, transparent observability and interoperable protocols. We invite systems engineers, messaging practitioners and curious contributors to help build it in the open.

> [!IMPORTANT]
> **Development milestone: 0.1.0-alpha.2.5 — Parallel Shard Engine.** The current implementation is a single-node, loopback-only HTTP/JSON broker for development and experimentation. It is not production-ready, a replicated cluster, a Kubernetes-certified product or a drop-in replacement for Kafka, RabbitMQ or IBM MQ. The banner depicts the project vision; see the capability table for what is implemented today.

## What you can use today

| Capability | Current alpha implementation |
| --- | --- |
| Unified log | Topics with independent queue and stream subscriptions |
| Queue delivery | Poll, lease, receipt-scoped ACK/NACK, retry, dead-letter queue and redrive |
| Stream delivery | Bounded fetch, explicit compare-and-set cursor commit, replay and administrative reset |
| Idempotent publishing | Topic-scoped keys; matching retries return the existing identity; conflicting payloads return HTTP 409 |
| Durable storage | Segmented binary WAL, CRC32 frames, compact event encoding and durable commit watermarks |
| Group commit | Command- and byte-aware batching with configurable wait window |
| Parallel execution | Deterministic whole-topic ownership, independent workers and WALs; 1–64 configured shards |
| Admission control | Bounded per-shard and global in-flight operations; overload returns HTTP 503 |
| Offline migration | Single-shard history copied to a new multishard directory with fixed topology |
| Observability | Global overview, scoped audit identifiers and Prometheus metrics with shard labels in multishard mode |
| Access control | Bearer-token authentication, role and topic authorization, optional persisted audit records |
| Development tools | Browser console, reproducible benchmarks, compatibility and crash-recovery checks |

### One event, different consumption models

| Queue subscription | Stream subscription |
| --- | --- |
| Work is claimed with a time-limited lease | Events are read from an explicit cursor |
| Individual ACK/NACK and retry | Batch fetch and explicit cursor commit |
| Logical DLQ and redrive | Replay and offset reset |
| Useful for task processing | Useful for event processing and replay |

The current queue model can redeliver a message. Publish deduplication does not guarantee exactly-once processing in external systems; consumers should make side effects idempotent. Stream consumer-group coordination and fencing are not implemented yet.

## Architecture

```mermaid
flowchart TD
    P[Producers] --> H[Local HTTP / JSON API]
    H --> A[Authentication and bounded admission]
    A --> R[Deterministic topic router]
    R --> E0[Shard 0 engine]
    R --> E1[Shard 1 engine]
    R --> EN[Shard N engine]
    E0 --> W0[Independent segmented WAL]
    E1 --> W1[Independent segmented WAL]
    EN --> WN[Independent segmented WAL]
    E0 --> Q[Queue subscriptions]
    E0 --> S[Stream subscriptions]
    Q --> C[Consumers]
    S --> C
    E0 --> G[Global operations]
    E1 --> G
    EN --> G
    G --> M[Overview / Audit / Prometheus]
```

The subscription paths shown for shard 0 also exist on the other shards. A single broker process owns the storage; each worker owns its engine and WAL. The configured shard count is persistent, not automatically resized. Whole-topic sharding does not split a hot topic across cores.

**Durability:** successful mutation replies follow successful WAL synchronization and watermark verification. Recovery validates frames and replays the log; an incomplete active tail can be recovered, while detected corruption fails closed. Process-crash tests are not proof of survival of power loss or device failure. A local WAL is not replication or backup.

**Global reads:** the coordinator collects durable per-shard results, not a globally atomic snapshot. It rejects incomplete global responses rather than reporting misleading partial totals.

### Source layout

| Module | Responsibility |
| --- | --- |
| `src/main.rs` | HTTP interface, authentication and command admission |
| `src/engine.rs` | Messaging state, authorization, queue and stream semantics |
| `src/binary.rs` | Compact binary event codec |
| `src/wal.rs` | Segmented storage, checksums, replay and watermarks |
| `src/group_commit.rs` | Bounded worker batching and durable completion |
| `src/shard_router.rs` | Deterministic topic ownership |
| `src/shard_workers.rs` | Worker lifecycle, layout and offline migration |
| `src/global_ops.rs` | Global overview, audit and metric aggregation |
| `scripts/` | Smoke, integrity, recovery and performance tools |
| `config/` | Development identity and monitoring examples |

## Technology stack

The core is written in Rust (edition 2021), with a deliberately compact dependency surface and a committed Cargo lockfile. The following core libraries provide infrastructure rather than a prebuilt messaging engine:

| Library | Role |
| --- | --- |
| [Axum](https://crates.io/crates/axum) | HTTP routing, extraction and API responses |
| [Tokio](https://crates.io/crates/tokio) | Async runtime, networking and synchronization primitives |
| [Serde](https://crates.io/crates/serde) / [serde_json](https://crates.io/crates/serde_json) | Typed serialization, command parsing and JSON payloads |
| [crc32fast](https://crates.io/crates/crc32fast) | CRC32 integrity checks for WAL frames; not cryptographic authentication |
| [fs2](https://crates.io/crates/fs2) | Exclusive filesystem locking |
| [sha2](https://crates.io/crates/sha2) | SHA-256 token digest computation |
| [subtle](https://crates.io/crates/subtle) | Constant-time comparison primitives |

Python 3 provides integration tests and SplavBench without requiring a separate client SDK. The browser console uses web technologies. Prometheus and an OpenTelemetry Collector example support monitoring; these are not mandatory broker dependencies. Native distributed tracing is a future capability. See `Cargo.toml` and `Cargo.lock` for the authoritative dependency list and resolved versions.

## Quickstart

Use Linux or WSL2 with a stable Rust toolchain, Cargo, Bash, Python 3 (3.11+ recommended), OpenSSL, curl and Git. Install Rust via [rustup](https://rustup.rs/). The commands below are intended for Bash; use a fresh temporary data directory and do not run them on real data.

```bash
git clone https://github.com/gsmenezs/SplavMQ.git
cd SplavMQ
cargo build --release --locked
```

Run a local broker and the smoke test in the same Bash session (port 8080 must be free):

```bash
source scripts/dev-env.sh
export SPLAV_SHARDS=4
export SPLAV_BIND=127.0.0.1:8080
export SPLAV_DATA="$(mktemp -d)"
export SPLAV_PRINCIPALS="$PWD/config/principals.json"
./target/release/splavmq &
broker_pid=$!
trap 'kill "$broker_pid" 2>/dev/null || true' EXIT
```

After the broker reports that it is listening with `shards=4`:

```bash
python3 scripts/smoke.py
curl -fsS http://127.0.0.1:8080/metrics \
  -H "Authorization: Bearer $SPLAV_METRICS_TOKEN"
```

Expected smoke result: `Smoke test: OK`. Open <http://127.0.0.1:8080/> for the development console, using the viewer or auditor token as appropriate. Keep tokens local; do not include them in issue reports or screenshots. Stop the broker with `kill "$broker_pid"` when done.

### API example

On a separate fresh local broker (or use another topic when authenticated as admin):

```bash
curl -fsS http://127.0.0.1:8080/v1/command \
  -H "Authorization: Bearer $SPLAV_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"op":"create_topic","topic":"demo"}'

curl -fsS http://127.0.0.1:8080/v1/command \
  -H "Authorization: Bearer $SPLAV_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"op":"publish","topic":"demo","idempotency_key":"demo-1","payload":{"event":"created"}}'
```

Repeating the second request with the same key and payload returns the existing message identity. A different payload with that key returns a conflict. Admin credentials are for local development; configure separate scoped principals for applications.

| Command | Essential fields (in addition to `op`) |
| --- | --- |
| `create_topic` | `topic` |
| `create_subscription` | `topic`, `subscription`, `mode` (`queue` or `stream`); optional retry/lease settings |
| `publish` | `topic`, `idempotency_key`, `payload` |
| `poll` | `topic`, `subscription` |
| `ack`, `nack` | `topic`, `subscription`, `offset`, `receipt` |
| `fetch` | `topic`, `subscription`, optional `limit` (1–50) |
| `commit`, `reset_offset` | `topic`, `subscription`, `expected`, `next` |
| `redrive` | `topic`, `subscription`, `offset` |
| `overview` | none |
| `audit` | optional `limit` (1–1000) |

### Configuration

| Setting | Default / purpose |
| --- | --- |
| `SPLAV_BIND` | Loopback `127.0.0.1:8080` |
| `SPLAV_DATA` | `data/`; exclusive ownership required |
| `SPLAV_PRINCIPALS` | `config/principals.json` |
| `SPLAV_AUDIT` | `true` |
| `SPLAV_SHARDS` | `1` (1–64; fixed for a storage layout) |
| `SPLAV_GROUP_MAX_BATCH` | `32` |
| `SPLAV_GROUP_MAX_BYTES` | `2097152` (soft target, 2 MiB) |
| `SPLAV_GROUP_WAIT_US` | `0` (0–2000 µs) |
| `SPLAV_SEGMENT_BYTES` | `268435456` (256 MiB) |
| `SPLAV_*_TOKEN` | Development identity secrets; generated by the Bash helper |

For offline migration, stop the source broker and use `splavmq migrate-single-to-shards SOURCE DESTINATION SHARDS` with a new destination outside the source directory. Back up first; do not start both copies as active brokers. See [the migration RFC](docs/RFC-0003-sharded-storage-recovery.md).

## Observability

The authenticated `/metrics` endpoint exposes Prometheus-format metrics. Example queries for Grafana:

```promql
sum by (topic, subscription) (splav_subscription_pending_messages)
```

```promql
sum by (shard) (splav_subscription_dlq_messages)
```

```promql
1000 * rate(splav_wal_sync_duration_seconds_total[5m])
     / rate(splav_wal_syncs_total[5m])
```

See [Prometheus configuration](config/prometheus.yml), [Collector configuration](config/otel-collector.yml) and [global operations RFC](docs/RFC-0003-global-operations-observability.md). Shard labels are present in multishard mode. Keep metrics private and protect tokens. A failed scrape is not a zero-valued metric; monitor `up` separately.

## Performance

We publish reproducible measurements, including regressions. Performance is an engineering target, not a marketing guarantee.

The Alpha.2.5 development campaign recorded 30 successful broker benchmarks totaling 2,560,000 publications. The following figures were measured with the pre-identity-cutover engine build on WSL2/ext4 virtual storage (22 logical CPUs), local HTTP, audit enabled, 1 KiB JSON payloads, 100,000 messages and 16 topics per run.

| Shards | 16 producers — median of 3 runs | 64 producers — one run |
| ---: | ---: | ---: |
| 1 | 3,129.86 msg/s | 3,282.97 msg/s |
| 2 | 1,054.75 msg/s | 4,022.13 msg/s |
| 4 | 1,005.50 msg/s | 3,902.85 msg/s |
| 8 | 1,027.82 msg/s | 3,733.67 msg/s |
| 16 | 2,430.91 msg/s | 3,850.78 msg/s |

Two shards delivered an exploratory 22.51% improvement over one shard with 64 producers, with no HTTP 503 retries versus 21,249 on one shard. Admission capacity differs between those configurations, and storage timings varied considerably. All multishard medians at 16 producers were lower than the single-shard median. These results do not establish linear scalability or production capacity.

In two 16,000-message four-shard pilots, the best observed queue Poll+ACK throughput was 1,909.58 msg/s and stream Fetch+Commit throughput was 70,296.64 msg/s (batches of up to 50). Different workloads are not directly comparable. The target of p99.99 end-to-end delivery within 8 ms under qualified conditions is aspirational and has not been achieved or measured end-to-end.

Run your own isolated benchmark:

```bash
python3 scripts/splavbench-sharded.py \
  --shards 4 --workers 16 --topics 16 --messages 16000 \
  --consume --output "$(mktemp -d)/result.json"
```

See [benchmark methodology](docs/RFC-0003-multicore-validation.md), [persistence calibration](docs/RFC-0003-persistence-calibration.md) and [Alpha.2.5 development notes](docs/releases/alpha.2.5.md).

## Reliability and security

The latest identity-cutover candidate passed the local Quality Gate and the identity integration test, including 36 metric families and exact disk watermarks. Earlier Alpha.2.5 development and rebranding builds passed 45 unit tests, repeated migration/recovery tests and process-crash checks. These are maintainer-reported local results, not independently verified CI certification.

The current engine is memory-resident and lacks retention, bounded caching, production TLS, consensus, multi-node failover and geo-replication. It has no background lease scheduler; queue maintenance occurs during polling. Access control is role/topic scoped, not full enterprise RBAC. Do not expose the loopback development interface publicly or use it for critical workloads.

## Roadmap

The long-term goal is a unified, cloud-native messaging platform, built incrementally with explicit correctness contracts.

| Milestone | Direction |
| --- | --- |
| Alpha.2.5 | Parallel shard engine and observability (current) |
| Alpha.2.6 | Native batch publish, batch poll/ACK, prefetch and byte-aware admission |
| Alpha.2.7–2.8 | Checkpoints, bounded cache and adaptive compression |
| Future distributed engine | Multi-Raft consensus, replication and failure recovery |
| Future security and protocols | TLS/mTLS, enterprise identity, native binary protocol, Kafka, AMQP, MQTT and STOMP interoperability |
| Future cloud and enterprise | Kubernetes/OpenShift operator, geo-federation and mainframe integration |

Key-based partitioning, protocol compatibility, exchanges and distributed guarantees remain planned capabilities. Read the [roadmap](docs/ROADMAP.md) and [architecture RFC](docs/RFC-0001.md) for design direction; roadmap ordering may evolve.

## Contribute

We welcome contributions of every size: correctness tests, benchmark reproductions, Rust improvements, storage and protocol design reviews, documentation, security hardening and monitoring examples.

A useful first contribution could be a focused regression test, a benchmark report from a different storage environment, or a review of the batching and durability RFCs. You do not need to be a distributed-systems expert to help.

- Read [CONTRIBUTING.md](CONTRIBUTING.md) for the local workflow and Quality Gate.
- Explore the [issue tracker](https://github.com/gsmenezs/SplavMQ/issues) or propose an idea in a new issue.
- Open a focused pull request with the rationale, tests and limitations of your change.
- If the vision resonates with you, consider starring the project and sharing feedback.

**Help us build a messaging engine where queues and streams are not competing choices, but complementary views of the same event log.**

## License

SplavMQ is licensed under [Apache License 2.0](LICENSE).
