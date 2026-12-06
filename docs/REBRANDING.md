# Identity transition: NexusMQ to SplavMQ

SplavMQ is the proposed new public identity of the project formerly known as NexusMQ. This local transition does not establish trademark or domain availability. Do not rename the public repository or publish a release until the name has been reviewed.

## Current transition

- Cargo package and executable: `splavmq` (version unchanged until the release gate).
- Product name in the console, startup banner and current documentation: SplavMQ.
- Benchmark and validation scripts retain their existing filenames for reproducibility; their default **candidate** executable becomes `target/release/splavmq`. Explicit `--binary`, `--reader-binary`, `--writer-binary`, `--old` and historical baseline paths keep their existing semantics.
- Historical tags, release notes, RFCs, raw benchmark JSON and preserved binaries are not rewritten. The local checkout and remote URL remain unchanged.

## Compatibility contracts retained intentionally

`NEXUS_*` environment variables and token references, `nexus_*` Prometheus metric families, scrape job names, HTTP paths, JSON fields, authentication, topic hash and persisted identities remain unchanged. This transition introduces no `SPLAV_*` environment aliases or `splav_*` metric families. Introduce those separately with explicit conflict handling, metric cardinality and migration tests rather than breaking existing configurations or duplicating measurements.

The WAL and layout identifiers `NXWAL001`, `NXWAL002`, `NXWAL003`, `NXSEG001`, `NXSHD000`, `NXSHD001`, `NXSHD002`, `NXOWN001`, `NXOWN002` and routing algorithm `fnv1a64-topic-v1` must remain stable. No on-disk migration is required for this branding change.

## Release gate

Run formatting, locked check, Clippy with warnings denied, all unit tests, dependency policy and vulnerability checks, and a locked release build. Verify the new executable explicitly: old `target/release/nexusmq` may remain in the build directory and must not be mistaken for the renamed candidate. Run the original single-shard smoke test using the renamed binary, cross-version WAL recovery using the preserved alpha.2.4 writer, global operations recovery using the stage-B writer, offline migration and in-flight multishard recovery. These tests are pending for the renamed executable.

After the local gate and name review, rename the GitHub repository in its settings (not by deleting/recreating it), update the existing origin URL and documentation links, then verify remotes and existing tags. Publish only after version and release gate approval.
