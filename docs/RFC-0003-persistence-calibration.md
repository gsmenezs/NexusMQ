# Persistence calibration (Alpha.2.5-F, diagnostic candidate)

No Rust or on-disk format changes. The stage-E benchmark now explicitly accepts
`--group-wait-us` (0..2000, default 0), passes it to the broker, and records it in
JSON. Existing callers of the shared broker helper retain zero wait by default.
The byte budget, audit, batch limit, durable barriers and verification are unchanged.

Compare fixed shards, worker count, topics, payload, binary, storage and message
count, alternating 0 and 1000 microseconds; compare throughput, retries, p99,
p99.99, sync count, mean sync and events per sync. A fixed wait may increase
latency without increasing batch size, especially at low concurrency. It does
not change the default server configuration. Do not claim adaptive behavior.

The storage probe creates isolated temporary files and appends 4096 bytes per
fsync, varying concurrent writers, in alternating orders. It measures guest
filesystem behavior without broker/HTTP work. It is not equivalent to the WAL
workload, physical device IOPS, or a power-loss test. Run separately from the
broker benchmark. No direct device writes, mount changes or cache dropping.

The 64-producer results are exploratory, not a proof of repeatable scale-up.
Only consider an engine-level bounded sync concurrency experiment after
calibration. Preserve per-file durable confirmation and failure fencing.
