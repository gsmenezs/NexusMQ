# Splav Engine — Multicore Scalability & Validation (Alpha.2.5-E)

Status: experimental validation tooling. No broker source, storage, or dependency changes.

## Controlled measurement

Use one binary, audit enabled, loopback HTTP, fixed 32-command batches, 2 MiB byte target, zero batch wait, 64 MiB segments, 1 KiB JSON payload. Fresh temporary storage per run. Sixteen identical topic names cover every residue modulo 16 and hence balance all powers-of-two shard counts through 16. Fixed worker-to-topic mapping; 16/32/64 producers. One-topic case tests a hot owner. Compare matched runs, repeat in varying order, and report variation, not a single best run. Separate old Alpha.2.4 single-shard comparison if desired. Run on the same filesystem; record I/O conditions externally. No claim of linear speedup.

Publish throughput measures confirmed logical messages per wall-clock second; latency includes client serialization, HTTP, explicit 503 retries and backoff. It excludes verification and setup. Nearest-rank percentiles are not end-to-end delivery latency; p99.99 at small sample sizes is unstable. Only explicit HTTP 503 admission-busy responses are retried; any unexpected status/transport error fails the run. All offsets and topic counts, one duplicate per producer, disk CRCs and durable watermarks are verified. Per-shard WAL deltas exclude setup and verification. Sync durations across shards overlap; their sum is not wall time. CPU is broker-only process CPU seconds; peak RSS includes startup. Optional queue poll+ack and stream fetch+commit phases use one consumer per topic, independent from publishing; stream latency is per batch.

## Recovery

Four shards, sixteen producers, 64 warm confirmed publishes, 64 KiB segments. Send SIGKILL after concurrent sent-but-unresolved requests on at least two shards are observed. Verify the recovered WAL CRCs, offsets, payloads and every confirmed reply before retrying uncertain or explicitly rejected keys. Verify the retry classification and deduplication of all attempted keys. No exact injection point inside fsync is guaranteed; client-observed outstanding requests may not have reached the broker. Not a power-loss/device-failure/HA proof. Temporary data only.

## Commands

```
python3 scripts/splavmq-sharded-crash-check.py --group-bytes 2097152
python3 scripts/splavbench-sharded.py --shards 4 --messages 16000 --output /tmp/nx25e-pilot.json --consume
```

Use `--data-root` to select an existing scratch directory on the same filesystem for every run. Output JSON must not exist. Benchmarks and crash checks use ephemeral credentials and never use the live broker's data or bind address. Do not run concurrent benchmarks. Existing global queries have no explicit deadline inside the broker; client timeouts bound individual test calls.
