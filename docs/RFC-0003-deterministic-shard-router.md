# Splav Engine: Deterministic Shard Router (Alpha.2.5-A)

Status: development candidate. Scope: topic ownership and command classification only.

## Routing contract

The proposed routing algorithm identifier is `fnv1a64-topic-v1`.
Hash the exact UTF-8 bytes of the topic name using 64-bit FNV-1a:
initial value `0xcbf29ce484222325`, XOR each byte and multiply by
`0x100000001b3` with unsigned 64-bit wrapping. The owner is the hash
modulo the configured shard count, producing a zero-based index.
A count of one always maps topic commands to shard zero. The pure router
accepts counts from 1 through 64 inclusive; these are not runtime settings.
No normalization, case folding, process-randomized hash seed, or use of
subscription, payload, receipt, idempotency key, or caller identity is permitted.
FNV-1a is not cryptographic and does not defend against adversarial skew.

The existing `Command::resource` is shared with authorization and auditing.
Its match is exhaustive: topic and subscription commands are routed to the
topic owner; overview and audit are explicitly classified as global.
HTTP metrics remain on the existing worker in this increment. The engine
continues to validate names and enforce all existing authorization checks;
routing does not grant permissions or reject malformed names early.

## Runtime activation and persistence

The HTTP command path uses the router, instantiated with exactly one shard.
Both global operations and shard zero select the original worker. An
unavailable route returns 503 rather than falling back to a different owner.
No multi-shard configuration is exposed; no manifest, additional workers,
threads, queues, filesystem directories or storage migration are introduced.
The existing WAL format, paths, group commit, watermarks, ACK semantics,
metrics, and 32-operation admission budget are unchanged.

The count is not a live scaling parameter. Changing the modulus remaps
ownership, so a later multi-shard storage implementation must persist and
validate both the algorithm version and count, with an explicit migration
or a fresh-store requirement. A hot topic remains bound to one worker.
The next increment must define admission and independent worker lifecycle
alongside storage ownership before enabling multi-shard writes. A shared
WAL must never be opened by multiple independent workers.

## Validation

Golden vectors pin the byte-level hash and selected owner mappings. Tests
exercise valid and invalid counts, all existing command variants, case
sensitivity, stable ownership across router instances and reachability of
all shards for a fixed synthetic topic set. The latter is not a uniformity
or performance guarantee. The existing quality gate, smoke and WAL recovery
checks remain applicable. This increment makes no throughput improvement
claim: all commands still execute on one worker.
