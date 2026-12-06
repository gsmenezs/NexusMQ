# Contributing to SplavMQ

Thank you for helping build a unified messaging engine. Contributions are welcome whether you are new to Rust, operate messaging platforms, or work on storage and distributed systems.

## Where to start

Read the [README](README.md), [roadmap](docs/ROADMAP.md) and [architecture RFC](docs/RFC-0001.md). Browse the [issue tracker](https://github.com/gsmenezs/SplavMQ/issues). If you want to propose a substantial change, discuss its semantics and trade-offs before writing a large patch.

Good starting points include reproducible bug reports, documentation fixes, queue and stream regression tests, benchmark results from Linux hardware, Prometheus examples and reviews of the current RFCs.

## Development workflow

1. Fork the repository on GitHub and clone your fork. Create a focused branch from the current development base.
2. Use stable Rust and Cargo on Linux or WSL2, Bash, Python 3.11+, OpenSSL and curl. Follow the isolated setup in the README.
3. Add tests for behavior changes. Never run migration or crash tests against valuable data.
4. Run the Quality Gate and report exact commands, results and any checks you could not run.
5. Use descriptive conventional commits (for example `fix(storage): reject invalid segment header`), then open a pull request. Keep unrelated refactoring out of the change.

## Quality Gate

Install the project's development tools if missing (`cargo install cargo-deny --locked` and `cargo install cargo-audit --locked`). Use the committed lockfile; dependency changes must be intentional and reviewed.

```bash
cargo fmt --all -- --check && \
cargo check --locked --all-targets && \
cargo clippy --locked --all-targets --all-features -- -D warnings && \
cargo test --locked --all-targets -- --nocapture && \
cargo deny check && \
cargo audit && \
cargo build --release --locked && \
git diff --check
```

Current-build integration checks:

```bash
python3 scripts/splavmq-identity-check.py
python3 scripts/splavmq-sharded-crash-check.py
```

Cross-version checks require preserved historical executables and an external test protocol registry; consult [identity notes](docs/REBRANDING.md). Do not disable those checks to make a failure disappear.

## Correctness first

- Preserve successful mutation replies only after durable synchronization.
- Keep persisted format identifiers, checksums, message offsets and receipt semantics stable unless a reviewed migration explicitly changes them.
- Specify deduplication scope, ordering, failure handling and authorization for new APIs.
- Bound admission and memory use; avoid unbounded queues and high-cardinality metric labels.
- Never log tokens or message payloads unnecessarily. Do not attach production credentials, real message contents or private data to reports.
- Report benchmark hardware, workload, concurrency, durability settings, binary hash and raw results. Do not describe an isolated fast run as a general performance guarantee.

## Reporting issues

Include the version or commit, operating system, exact reproduction steps, expected and observed behavior, and sanitized logs. For a suspected security vulnerability, use GitHub's private vulnerability reporting if enabled; otherwise contact the maintainer privately for a secure reporting channel rather than posting exploit details publicly.

By contributing, you agree that your contributions are provided under the project's [Apache 2.0 license](LICENSE). Only submit material you have the right to contribute.
