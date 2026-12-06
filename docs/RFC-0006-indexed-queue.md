# RFC-0006: Indexed queue selection (Alpha.2.2 candidate)

Status: experimental, pending native Rust compilation and acceptance tests.

## Invariants

- A topic's offsets are contiguous, zero-based, append-only and limited to 100,000 messages in this alpha.
- A queue's frontier is the first offset never delivered. Every first delivery is a lease at that frontier. Every previously delivered offset is below it. New subscriptions start at zero, even when created after publication.
- The first eligible offset is selected in ascending offset order, not in deadline order. An expired lease still produces exactly the legacy maintenance response and retry/DLQ transition; it is not silently acknowledged or immediately redelivered.
- The original delivery map remains authoritative for individual states and receipt/owner validation. The sparse deadline tree contains precisely the leased and retry offsets and their absolute deadlines. A subtree stores its minimum deadline; a left-first query prunes subtrees whose minimum exceeds the supplied clock time. Equal timestamps and backwards clock movement preserve legacy eligibility semantics.
- Completed and DLQ entries do not occupy the deadline tree. Empty branches are pruned. A separate lease set supports overdue counts; a DLQ offset set supports the ordered sample. Retry count is maintained on every delivery transition. ACK count is derived from frontier minus leased, retry and DLQ counts.
- No indexes are serialized. All changes flow through the existing WAL event application path, including speculative batch state and replay. The coordinator still releases responses only after WAL synchronization, and storage failure still fences the engine. WAL schema, wire protocol, audit and authentication remain unchanged.

## Complexity and limits

Frontier access is constant time. Deadline search and update descend at most 17 offset bits (plus the leaf) for the existing topic limit. BTreeMap and BTreeSet operations have logarithmic cost. Overdue lease counting still iterates over overdue leases, and DLQ sampling examines at most 100 entries. Stream metrics use the cursor directly. There is no full message scan in queue selection or subscription overview.

The sparse tree allocates nodes only for active lease/retry paths; it has a memory cost proportional to occupied paths, and worst-case memory is not constant. Delivery state, payloads, audit history and deduplication remain memory-resident. The 100,000-message cap is deliberately unchanged; any future increase requires changing the tree domain or using a different index. No batching or fsync reduction is introduced here. Queue throughput may remain storage-bound on WSL2.

## Acceptance

Run the existing seven unit tests plus three new tests (linear selection oracle, boundary/pruning, WAL replay and late subscription). Run smoke and process-kill recovery. Compare the same SplavBench settings (32 operations, zero intentional wait, 1 KiB, audit enabled). For a future independent algorithm benchmark, measure index selection and transition CPU separately from durable I/O. Report latency and throughput with the environment and effective configuration. Confirm opening an actual Alpha.2.1 WAL copy before release. Do not claim power-loss safety, production scalability or CLL8 based on these tests.
