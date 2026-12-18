# Development Plan

## Overarching Goal

Build the InodeDB that `DESIGN.md` describes: a transactional metadata store over a tree of inodes, with O(1) directory rename, per-op conditions, coherent caches, subtree keys, and freeing that waits for readers. One writer runs its logic as a deterministic core, proven in a simulator before it runs over gRPC and real storage. Each core feature lands with the simulator model and properties that test it. The server track runs the same core over SQLite, RocksDB and FoundationDB, and passes the storage and API conformance suites on each.

Non-goals until a phase names them: more than one writer, sharding, offline key attenuation, per-tenant release horizons, a storage engine of our own, enforcing POSIX permissions, symlinks, and writes through the FUSE view.

## Implementation Principles

- `DESIGN.md` is the design contract. A change that alters the design updates `DESIGN.md` in the same commit.
- The core does no I/O, reads no clocks and starts no threads (`AGENTS.md`). The server and the simulator carry out its actions.
- InodeDB's semantics live once, in `core`. Backends implement only the `Storage` trait.
- Every core feature ships with its simulator model, a property that fails on a wrong answer, and a planted bug that some layer catches.
- Build the smallest implementation that meets the phase gate. Add abstraction when a later phase needs it.
- Execution order: Phase 0, Phase 1, Phase 2, S1, Phase 3, Phase 4, Phase 5, Phase 6, S2, S3, Phase 7, Phase 8.

## Testing Strategy

- **Unit tests** for pure logic: key encoding, name and path validation, cache eviction, MAC handles.
- **Simulator:** `cargo test` runs a fixed seed range, and CI runs the commit hash as a seed. A phase closes with a 10,000-seed sweep and no failures; Phase 7 sweeps 100,000.
- **Planted bugs:** `scripts/mutants` applies known bugs to a scratch copy and reports which layer catches each. Every phase adds its own and must catch all of them.
- **Regression tests:** a bug the simulator finds becomes a test in `crates/sim/tests` that runs its seed, with the seed and failing commit in the commit message.
- **Storage conformance:** `storage-conformance` passes on every backend, from Phase 2 on.
- **API conformance:** the suite in `tests/` passes against a server on each backend, from S1 on.
- **POSIX differential:** the POSIX subset matches a real filesystem on Linux, from Phase 1 on.
- **Code review:** each phase ends with `/code-review high`. Findings are fixed or recorded in the phase ledger before the phase closes.

## Phase 0: Scaffold

Goal:
A workspace with a deterministic core, a simulator, planted-bug tooling and CI.

Scope:
- 0A Git repository and Cargo workspace (edition 2024, pinned toolchain) with `core` and `sim`.
- 0B `clippy.toml` in `core` and `sim` forbidding unordered collections, clocks and threads.
- 0C Simulator entry point: the PRNG (xoshiro256** through SplitMix64, with `Prng::stream`), seeds from numbers or commit hashes, `--seeds N` sweeps on every core, and a regression-seed test harness.
- 0D `scripts/mutants`, adapted from s3-accelerator.
- 0E CI: fmt, clippy with `-D warnings`, tests, and a simulator run seeded by the commit hash.

Out of scope:
- Any inode logic (Phase 1).

Completion gate:
CI passes on `main`.

Testing plan:
- PRNG stability and bounds unit tests; a mutants run against a trivial planted bug.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 0A: Git repository and workspace | `.git`, `Cargo.toml` (edition 2024), `rust-toolchain.toml` (1.98.0), `crates/core`, `crates/sim`. |
| Complete | Work | 0B: Clippy restrictions | `crates/core/clippy.toml`, `crates/sim/clippy.toml`; `cargo clippy --workspace --all-targets --features rocksdb -- -D warnings` is clean. |
| Complete | Work | 0C: Simulator entry point and PRNG | `crates/sim/src/{main,prng}.rs`; `prng::tests::{sequence_is_stable, below_stays_in_bounds, streams_are_independent}`; `cargo run --release -p inodedb-sim -- --seeds N`. |
| Complete | Work | 0D: Planted-bug tooling | `scripts/mutants`; "the PRNG ignores its bound" is caught by the sim tests. |
| Complete | Work | 0E: CI | `.github/workflows/ci.yml` on `github.com/danthegoodman1/inodedb` runs fmt, clippy, every test with RocksDB, `scripts/fdb`, and the commit hash's seed plus a 2,000-seed sweep from it. |
| Complete | Gate | CI passes on `main` | Run 41396101260 passed on 6a7cb2f. |
| Complete | Risk | RocksDB API tests abort at exit | Run 41384872814 on 9407362: `tests/tests/rocksdb.rs` passed, then printed `pthread lock: Invalid argument` and died of SIGABRT. A stack from an `LD_PRELOAD` shim: `rocksdb_close`, `UnlockFile`, `port::Mutex::Lock` on a Tokio worker that `shutdown_background` left running while `exit` destroyed RocksDB's static mutex. `inodedb_server::end_runtime` now joins the runtime's end on a thread of its own, before a dropped server returns. `api::dropping_a_server_closes_its_store`; M"a dropped server leaves its tasks running"; 500 runs of the test that ran last in the failed run, no aborts. |

## Phase 1: The Tree

Goal:
The core applies batches of POSIX-style ops to an inode tree in storage, one at a time, and the simulator checks every op's outcome against a naive path model.

Scope:
- 1A `storage` crate: the trait from `DESIGN.md` and the memory backend, without fault hooks.
- 1B Data model and key layout: inode records, entries, back-pointers, values under their versions, the root, the inode id counter, and name and path validation.
- 1C Sans-I/O execution: path resolution from a root inode; a batch run returns a write set and response, or the keys it lacks, and runs again once they arrive.
- 1D Ops: `Mkdir` (`Parents`, `IfAbsent`), `Put` (`Create`, `Replace`, `Upsert`, mtime), `Link`, `Unlink` (`IfExists`), `Rmdir`, `Rename` (`Replace`, `NoReplace`, `Exchange`, cycle checks in both directions, renames onto the same inode), `SetAttr`, POSIX directory mtime, and `Invalid` for ops on the caller's root.
- 1E Batches: per-op outcomes and cascades, conditions (path predicates and `Applied(i)`), `when`, `all_or_nothing`, batches that apply nothing taking no version, batch-level errors, and limits counting every derived write.
- 1F Versions and the log: the writer's u64 counter, one log entry per commit with effects carrying prior and new state, entries split across keys.
- 1G Free-queue entries written for freed inodes and replaced values (release comes in Phase 6).
- 1H `fsck` over storage.
- 1I Simulator: one writer over the memory backend; clients issuing random batches over a small namespace, so conditions and collisions are frequent; the naive model, which evaluates every op itself.
- 1J POSIX differential: mkdir, rename and its flags, link, unlink and rmdir, with their errors, against a real filesystem on Linux.

Out of scope:
- Group commit, faults, request ids (Phase 3).
- Caches and `Watch` (Phase 4).
- Keys and handles (Phase 5).
- `RemoveAll`, leases, release, snapshots (Phase 6).

Completion gate:
All scope items have tests; a 10,000-seed sweep passes; `scripts/mutants` catches every Phase 1 planted bug; `/code-review` findings are resolved.

Testing plan:
- Unit tests for key encoding and name validation.
- Scenario tests for each op's errors, each rename rule, and cascades through `Applied`.
- Simulator properties 1 (responses and op outcomes match the model at their version), 3 (a failed `when` or a skipped op in an `all_or_nothing` batch applies nothing) and 5 (`fsck` after every commit).
- Planted bugs: skipping the cycle check; skipping its reverse for `Exchange`; keeping a file's link count on unlink; an op that applies although its `Applied` dependency was skipped; an `all_or_nothing` batch applying part of itself; a rename onto another link to the same file unlinking it; a replaced value left out of the free queue.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 1A: Storage trait and memory backend | `crates/storage/src/{lib,memory,occ}.rs`. |
| Complete | Work | 1B: Data model and key layout | `crates/core/src/{keys,codec,types}.rs`; `keys::tests::{keys_parse_back, entries_scan_in_name_order_within_their_directory, prefix_end_carries}`, `types::tests::{names_follow_the_rules, paths_parse, records_round_trip}`, `codec::tests`. |
| Complete | Work | 1C: Sans-I/O execution and path resolution | `crates/core/src/{exec,view,overlay}.rs`; `ops.rs::a_restarted_writer_reads_what_it_needs`. |
| Complete | Work | 1D: Ops and rename rules | `crates/sim/tests/ops.rs`: `mkdir_reports_each_error`, `put_creates_replaces_and_frees_the_old_value`, `hardlinks_share_a_file_and_count_links`, `rmdir_needs_an_empty_directory`, `rename_follows_rename_2`, `renames_onto_the_same_file_change_nothing`, `exchange_checks_cycles_both_ways`, `directory_mtime_follows_its_entries`. |
| Complete | Work | 1E: Batch semantics and limits | `ops.rs`: `skips_cascade_through_state_and_applied`, `a_failed_when_applies_nothing`, `all_or_nothing_applies_nothing_when_any_op_skips`, `a_batch_that_changes_nothing_takes_no_version`, `malformed_batches_are_rejected`. |
| Complete | Work | 1F: Versions and log entries | `crates/core/src/log.rs`: one entry per commit with prior and new state and ancestor chains; `log::tests::entries_round_trip`. FoundationDB splits an entry across keys (`crates/storage-fdb`), and `storage-conformance::log_order_and_truncation` reads an entry of twice the value limit back whole on every backend. |
| Complete | Work | 1G: Free-queue entries | `keys::free_range`; `put_creates_replaces_and_frees_the_old_value`; checked by `fsck`. |
| Complete | Work | 1H: `fsck` | `crates/core/src/fsck.rs` checks directories, files, back-pointers, reachability, request records, keys, each entry against its directory's version, and the log (`LogCheck`: entries decode, run without gaps, end at the head), after every simulated commit and at each run's end. `crates/sim/tests/fsck.rs`: 29 tests, each breaking one invariant in a sound store. |
| Complete | Work | 1I: Simulator and naive model | `crates/sim/src/{lib,model,generate}.rs`; properties 1 and 5 checked on every seed. |
| Complete | Test | 1J: POSIX differential | `crates/sim/tests/posix.rs::inodedb_matches_a_real_filesystem` (400 seeds of 100 ops) passes under `scripts/posix` (Linux in Docker); CI's Linux job runs it with the workspace tests (0E). |
| Complete | Test | Planted bugs for Phase 1 | The seven in the testing plan are in `scripts/mutants`; every Phase 0–3 bug (36 of 36) was caught. |
| Complete | Gate | 10,000-seed sweep | `cargo run --release -p inodedb-sim -- --seeds 10000`: 0 failures. |
| Complete | Gate | Code review | `/code-review high` on the design and the core; findings fixed, the scope checks on reads by handle in Phase 5, free-queue holders in Phase 6, and the gaps in 1F and 1H above. |

## Phase 2: Storage Contract and Local Backends

Goal:
The storage contract is a test suite, and the memory, SQLite and RocksDB backends pass it.

Scope:
- 2A `storage-conformance`: the contract's tests from `DESIGN.md`, generic over `Storage`.
- 2B Memory backend fault hooks: unknown outcomes, latency, crashes, and fence conflicts.
- 2C SQLite backend: rusqlite with SQLite bundled, WAL mode, `synchronous = FULL`, one writing process.
- 2D RocksDB backend behind the `rocksdb` feature: the log in its own column family, the WAL synced per commit, the lock file.
- 2E FoundationDB's limits enforced on every backend.
- 2F CI runs the suite on memory (faults off and on), SQLite and RocksDB.

Out of scope:
- FoundationDB (S2).

Completion gate:
The suite passes on all three backends in CI; the Phase 1 simulator tests still pass; `/code-review` findings are resolved.

Testing plan:
- The conformance suite itself, including close-and-reopen durability.
- Planted bugs: a scan whose end bound is inclusive; a limit left unenforced; a scan that misses a conflicting insert.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 2A: Conformance suite | `crates/storage-conformance/src/lib.rs`: 15 checks, from `byte_order` to `durable_across_reopen` and `commit_and_resolve`. |
| Complete | Work | 2B: Memory fault hooks | `memory::Fault::{UnknownApplied, UnknownDropped, Unavailable}`, each tested in `crates/storage-conformance/tests/memory.rs`. The simulator's driver supplies latency and crashes; fence conflicts come from the head compare (`reading_the_head_fences`). |
| Complete | Work | 2C: SQLite backend | `crates/storage-sqlite`; `crates/storage-conformance/tests/sqlite.rs`. |
| Complete | Work | 2D: RocksDB backend | `crates/storage-rocksdb`; `crates/storage-conformance/tests/rocksdb.rs` with `--features rocksdb`. |
| Complete | Work | 2E: Limits on every backend | `limits_hold` on all three backends. |
| Complete | Test | 2F: Conformance in CI | `ci.yml` runs `cargo test --workspace --features rocksdb` and `scripts/fdb`; run 41396101260 passed. |
| Complete | Test | Planted bugs for Phase 2 | "a scan includes its end key", "a transaction over the size limit commits", "a scan misses an insert into its range": all caught. |
| Complete | Gate | Code review | Reviewed with the core; fixes: a commit error after the write reports `Unknown`, and reads run in `spawn_blocking`. |

## Phase S1: gRPC Server and CLI

Goal:
The `inodedb` binary serves batches and reads over gRPC on SQLite or RocksDB, and the API conformance suite passes against it.

Scope:
- S1A `proto` crate: the service from `DESIGN.md`. RPCs later phases fill answer `Unimplemented`.
- S1B Server: tonic on tokio, a TOML config naming the backend, a writer task running batches one at a time, `Stat`, `Read`, and `List` with paging, a name prefix and optional attributes and values, all responses under 4 MiB.
- S1C A static admin key from the config, rooted at the tree's root, until Phase 5 replaces it.
- S1D `client` crate without a cache: connection, the batch builder with op references, reads.
- S1E `cli`: `ls`, `stat`, `put`, `mkdir`, `mv`, `rm`, reading `INODEDB_ENDPOINT` and `INODEDB_KEY`.
- S1F `tests/`: API conformance against a server on SQLite and on RocksDB, in CI.

Out of scope:
- Group commit and request ids (Phase 3), `Watch` (Phase 4), real keys (Phase 5), FoundationDB (S2).

Completion gate:
API conformance passes on both backends in CI; `/code-review` findings are resolved.

Testing plan:
- Server unit tests for config parsing and response paging.
- API conformance covering every op, every condition, cascades and `all_or_nothing`.
- Planted bugs: a listing page that drops its last entry; a response over 4 MiB; a request without the admin key accepted.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | S1A: Proto | `proto/inodedb.proto`, `crates/proto`; `Lease`, `ClaimFreed`, `AckFreed`, `MintKey` and `RevokeKey` answer `Unimplemented`. |
| Complete | Work | S1B: Server and writer task | `crates/server/src/{lib,service,engine,config,convert}.rs`; `config::tests::{parses_a_minimal_config, rejects_unknown_keys, rejects_unsafe_values}`; API checks `listings_page_by_count`, `listings_page_by_bytes`, `listings_filter`, `responses_fit_default_limits` on every backend. |
| Complete | Work | S1C: Static admin key | `crates/server/src/auth.rs`; `refuses_bad_requests`. |
| Complete | Work | S1D: Client without cache | `crates/client/src/{lib,ops,types}.rs`. |
| Complete | Work | S1E: CLI basics | `crates/cli` (`ls`, `stat`, `cat`, `put`, `mkdir`, `mv`, `rm`, `rmdir`, `ln`); `crates/cli/tests/cli.rs`. |
| Complete | Test | S1F: API conformance in CI | `tests/tests/{memory,sqlite,rocksdb}.rs` run `api_conformance!` in `ci.yml`; run 41396101260 passed. |
| Complete | Test | Planted bugs for S1 | "a listing page drops its last entry", "a listing page outgrows gRPC's default message limit", "a read answers more targets than a default message holds", "a request without a key is accepted", "a wrong key is accepted": all caught. |
| Complete | Gate | Code review | Review of the server, client and CLI; findings fixed. |

## Phase 3: Group Commit and Faults

Goal:
The writer commits batches in groups, and every acknowledged batch applies exactly once through storage faults, crashes and lost responses.

Scope:
- 3A Group commit in the core: one transaction in flight; batches run against committed state plus changes in flight; groups close at `group_max_bytes` and commit one at a time, in order; every group reads and sets the head record.
- 3B Answers: a batch hears back after its group commits; a batch that applies nothing waits for every group it was evaluated against.
- 3C Failed groups: the writer drops changes from the failed group on and runs those batches again.
- 3D `Unknown` outcomes resolved through the head record.
- 3E Request ids: version and result recorded for batches that apply anything, large results split across keys, 10-minute retention, retries answered from the record.
- 3F Restart: the writer resumes from the head record's version and the id counter.
- 3G Simulator faults: unknown outcomes, latency and crashes in storage; delay, loss, duplication, reordering and partitions on the network; writer crashes mid-group; clients retrying with request ids.
- 3H Server: group commit over SQLite and RocksDB; the client retries `Unavailable` and lost responses with the same request id.
- 3I A different batch under a kept request id refused, by a digest of the batch kept with its answer.

Out of scope:
- Takeover by another server (S2).

Completion gate:
All scope items have tests; a 10,000-seed sweep passes; `scripts/mutants` catches every Phase 3 planted bug; `/code-review` findings are resolved.

Testing plan:
- Simulator properties 1 with real-time order, and 2 (exactly once).
- Scenarios: a group that fails mid-flight; an `Unknown` that committed and one that didn't; a group cut at `group_max_bytes`.
- Measurement: batches per second with group commit on SQLite and RocksDB, recorded in `BENCHMARKS.md`.
- Planted bugs: answering before the group commits; answering a batch that applied nothing early; dropping the request-id lookup; treating `Unknown` as failure; a second transaction in flight; keeping changes after a failed group.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 3A: Group commit | `crates/core/src/writer.rs` (`Group`, `MAX_GROUP_BYTES`); `groups.rs::batches_wait_for_their_group_and_groups_close_at_their_size`. |
| Complete | Work | 3B: Answer ordering | Held answers in `writer.rs`; planted bugs "a batch hears back before its group commits" and "a batch that changed nothing answers before the groups it saw commit" caught. |
| Complete | Work | 3C: Failed groups | `groups.rs::a_failed_group_runs_its_batches_again`. |
| Complete | Work | 3D: Unknown outcomes | `groups.rs`: `an_unknown_commit_that_applied_is_answered_as_committed`, `an_unknown_commit_that_did_not_apply_runs_again`, `a_resolve_that_finds_another_writers_commit_stops`. |
| Complete | Work | 3E: Request ids | `groups.rs`: `a_long_result_spans_record_parts`, `records_go_once_their_lifetime_ends`, `a_record_written_again_survives_its_old_records_deletion`, `a_retry_of_a_batch_that_changed_nothing_gets_the_first_answer`; retention is `request_ttl`, 10 minutes by default. |
| Complete | Work | 3F: Restart | `groups.rs::a_restarted_writer_answers_retries_from_records`; simulated writer crashes. |
| Complete | Work | 3G: Simulator faults | `crates/sim/src/lib.rs`: failed and unknown commits, stalls, loss, duplication, partitions, writer crashes, client retries; property 2 checked on every seed. |
| Complete | Work | 3H: Server group commit and client retries | `engine.rs` commit backoff; `client::Retry`; API checks `lost_answers_apply_once`, `retries_answer_once`, `concurrent_commits_all_apply`. |
| Complete | Work | 3I: Reused request ids | BigHouse's clients repeated request ids across processes, and the writer answered each repeat with an earlier batch's result without applying it. `Batch::digest` hashes a batch's ops, conditions and flags with XXH3-128; each request record and each answer kept in memory carries it (`ops::Recorded`, with a record that has none answering any batch), and a batch under a kept id with another digest is refused with `BatchError::Reused`, which the server sends as `AlreadyExists` tagged `reused-request-id` and the client as `Rejection::Reused` (`core/ops::{a_digest_tells_batches_apart, records_keep_their_batchs_digest}`, `ops::another_batch_under_a_recorded_id_is_refused`, `groups::{a_restarted_writer_refuses_another_batch_under_a_recorded_id, another_batch_under_the_id_of_one_that_changed_nothing_is_refused}`, `api::reused_request_ids_are_refused`; four planted bugs, each failing those tests in a debug build). The check found the same bug in `sim/tests/fsck.rs`: its fixture committed under `1 << 64 \| 1`, the first id the harness's counter gives out, so in some test orders its `set_mtime` heard an earlier batch's answer and never applied; it now uses an id outside the counter's range. |
| Complete | Test | Group commit measurement | `BENCHMARKS.md`, "Group commit". |
| Complete | Test | Planted bugs for Phase 3 | The testing plan's six plus five for request records and resolves: all caught. |
| Complete | Gate | 10,000-seed sweep | `cargo run --release -p inodedb-sim -- --seeds 10000`, with faults and crashes: 0 failures. |
| Complete | Gate | Code review | A review of Phases 3 and 4 found ten defects, all fixed: a subscriber kept records behind a directory it lacked (`feed.rs::a_directory_that_returns_brings_nothing_stale`); the cached client filed a listing under the wrong directory, filled at the client's floor rather than the response's version, and lost non-UTF-8 names (`caches_follow_the_feed`); `List` pages and resumed listings re-resolved their path (`listings_follow_their_directory`); shutdown waited on open streams (`shutdown_ends_streams`); unreadable ops lacked the `malformed` tag (`refuses_bad_requests`); `Watch` could announce a version the writer had yet to record; unknown outcomes retried without backoff. |

## Phase 4: Changefeed and Caches

Goal:
Caches in the writer and in clients stay coherent through renames by applying the changefeed, and most reads cost no round trip.

Scope:
- 4A The cache in `core`: entries as a tree, negative entries, complete directories, inode records with back-pointers, values; budgets per kind of record, evicting what was written longest ago and sparing what reads in progress wrote.
- 4B The writer runs batches against its cache and reads storage only for misses.
- 4C `Watch`: effects routed by parent ancestry and back-pointers; `Entered` and removals for renames across the subtree's edge.
- 4D Truncation by `log.min_retention_ms`; `Compacted`; resync by paged listing and replay, skipping older effects.
- 4E Consistency: `Latest`, `AtLeast(v)` and `Cached`; every response carries its version; `wait_for` in the client.
- 4F Client cache kept current by `Watch`.
- 4G Server: the `Watch` RPC, and `wait_past` driving the tail.

Out of scope:
- Lease positions in truncation, and snapshots (Phase 6).

Completion gate:
All scope items have tests; a 10,000-seed sweep passes; `scripts/mutants` catches every Phase 4 planted bug; `/code-review` findings are resolved.

Testing plan:
- Unit tests for eviction order, sparing, and completeness lost with an evicted directory.
- Simulator: clients with caches, cut watch streams, truncation forcing resyncs; property 6 for caches, property 9 within retention.
- Measurement: cached path resolution for a six-level path, recorded in `BENCHMARKS.md`.
- Planted bugs: a cache keeping a name a commit removed; a negative entry kept after a create; an entered directory unreported, or keeping its cached listing; what leaves a subtree staying cached; a read moved forward across a forget; a read newer than the feed filled at once; chains before a commit taken from after it; compaction past the truncated log unreported; eviction dropping what a blocked batch read; forgetting the tree resetting the marks.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 4A: Cache | `crates/core/src/cache.rs` (`Budget`, `Queue`, `evict`); `cache::tests::{eviction_drops_what_was_written_longest_ago, eviction_spares_what_reads_in_progress_wrote, forgetting_the_tree_spares_reads_in_progress}`; `view::tests::layered_listings_match_merging_everything`. |
| Complete | Work | 4B: Writer against its cache | `groups.rs::a_warm_writer_reads_nothing` counts storage reads. |
| Complete | Work | 4C: `Watch` routing | `crates/core/src/feed.rs` (`route`, `Subscriber`), chains in `exec.rs` and `log.rs`; simulated subscribers on the root and on directories renamed in and out; API check `watch_streams_a_subtree`. |
| Complete | Work | 4D: Truncation and resync | `crates/server/src/feed.rs` (`truncate`, `Retention`); `watch_reports_compaction`; simulated cut streams (`feed_cut_percent`). |
| Complete | Work | 4E: Consistency levels | `Answer::NotYet` answered as `OutOfRange`; `Client::wait_for`; API check `floors_past_the_store_fail_fast`; simulated `at_least` floors. |
| Complete | Work | 4F: Client cache | `crates/client/src/cache.rs` (`Cached`); API check `caches_follow_the_feed`. |
| Complete | Work | 4G: Server `Watch` and tail | `crates/server/src/feed.rs::watch` with `wait_past`; API check `watch_replays_from_a_version`. |
| Complete | Test | Path resolution measurement | `BENCHMARKS.md`, "Path resolution". |
| Complete | Test | Planted bugs for Phase 4 | Eleven in `scripts/mutants`. A run of every mutant through Phase 5 caught 60 of 61; the miss, shutdown waiting on open streams, now keeps its sender alive and is caught by API conformance. |
| Complete | Gate | 10,000-seed sweep | `cargo run --release -p inodedb-sim -- --seeds 10000`, with subscribers and small cache budgets: 0 failures. |
| Complete | Gate | Code review | A review of Phases 3 and 4 found ten defects, all fixed: a subscriber kept records behind a directory it lacked (`feed.rs::a_directory_that_returns_brings_nothing_stale`); the cached client filed a listing under the wrong directory, filled at the client's floor rather than the response's version, and lost non-UTF-8 names (`caches_follow_the_feed`); `List` pages and resumed listings re-resolved their path (`listings_follow_their_directory`); shutdown waited on open streams (`shutdown_ends_streams`); unreadable ops lacked the `malformed` tag (`refuses_bad_requests`); `Watch` could announce a version the writer had yet to record; unknown outcomes retried without backoff. |

## Phase 5: Keys and Handles

Goal:
Every request runs under a key rooted at a directory inode, and no key reads or writes outside its root, by path or by handle.

Scope:
- 5A Key records: hashed secret, root inode, grants, expiry, minting key.
- 5B `inodedb --init-key`, `MintKey` and `RevokeKey` with cascading revocation, `idb key mint` and `idb key revoke`; grants enforced per RPC; S1's static key removed.
- 5C Roots follow renames; a commit that frees a key's root, or detaches a directory at or above it, revokes the key and those minted from it.
- 5D Handles: a MAC over key and inode under a secret in storage; reads by handle checked against the key's root through back-pointers and parent ids.
- 5E `Watch` shows only the subscriber's tree, with handles for its key.
- 5F Key expiry: the writer indexes keys by expiry and deletes expired ones, with the keys they minted, in commits of at most 1,000 once a second and back to back through a backlog. A key minted by a key takes its minting version as its id, so deletion leaves no tombstone; only the operator's keys keep tombstones.

Out of scope:
- Scope checks on freed inodes (Phase 6); until then a file with no links is readable by handle only under keys rooted at the tree's root.

Completion gate:
All scope items have tests; a 10,000-seed sweep passes; `scripts/mutants` catches every Phase 5 planted bug; `/code-review` findings are resolved.

Testing plan:
- Simulator: keys with nested and disjoint roots, and renames moving directories across them; property 8.
- Measurement: the scope check on a read by handle, recorded in `BENCHMARKS.md`, against the design's estimate of about a microsecond.
- Planted bugs: a read by handle that skips the scope check; a wrong secret, an expired key, or a key revoked ahead of a batch accepted; a handle's MAC unchecked; a minted key outliving its minter; a key revoking keys it never minted; revocation leaving minted keys; a freed or detached root leaving its key; a stream outliving its key; `Link` resolving `to` from the tree's root; expired keys left in the store, deleted early, deleted all in one commit, or held back a second per commit through a backlog; an expired key's deletion leaving the keys it minted; a tombstone for a key minted by a key, or none for the operator's; a mint taking the id it names; the server handing out an id the writer didn't mint.
- 5F: the swarm draws a TTL for the keys clients mint in half its seeds and checks property 8's expiry clauses; scripted scenarios check deletion within a second, cascades, commit bounds, restarts and tombstones; the API suite checks expiry and deletion on every backend.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 5A: Key records | `crates/core/src/auth.rs` (`KeyRecord`, `Keys`, `authorize`, `MAX_KEYS`); `fsck::check_keys`; `keys.rs::keys_survive_a_restart`. |
| Complete | Work | 5B: Bootstrap, minting, revocation, grants | `--init-key` (`crates/server/src/lib.rs::init_key`); `MintKey` and `RevokeKey` in `service.rs`; `idb key mint` and `idb key revoke` with seven CLI tests; `keys.rs::grants_bound_what_a_key_does`; API check `keys_bound_their_reach`. |
| Complete | Work | 5C: Roots across renames and frees | `keys.rs::{a_key_follows_its_root_through_renames, freeing_or_detaching_a_root_revokes_its_keys, revoking_a_key_revokes_what_it_minted, a_revoked_id_never_mints_again}`. |
| Complete | Work | 5D: Handles and scope checks | HMAC handles in `crates/server/src/auth.rs`; `keys.rs::{a_read_by_handle_stays_within_the_key, a_freed_file_stays_within_the_keys_that_held_it}`; simulated keyed clients check property 8 (`keyed_percent`). |
| Complete | Work | 5E: Scoped `Watch` | `feed::route` takes the key's root; API checks `watch_stays_in_its_keys_tree` and `watch_ends_with_its_key`. |
| Complete | Test | Scope check measurement | `BENCHMARKS.md`, "Path resolution": a stat by handle under a key five levels up, and making and checking a handle. |
| Complete | Test | Planted bugs for Phase 5 | The testing plan's bugs and the review's, in `scripts/mutants`, all caught in the run through Phase 5. |
| Complete | Gate | 10,000-seed sweep | `inodedb-sim 0 --seeds 10000` with keyed clients: 0 failures. |
| Complete | Gate | Code review | Six findings, all fixed: a `Watch` from past the version its key was checked at kept streaming after revocation, so `Watch` refuses such a `from`; a `Watch` followed its directory out of its key's tree and replayed what happened before it entered, so `route` filters by the key's root and the stream ends (`watch_stays_in_its_keys_tree`); `--init-key` re-minted a revoked bootstrap key, so revoked ids keep tombstones (`a_revoked_id_never_mints_again`); revocation cost grew with the square of the keys, so key indexes make it linear, 64,000 keys in 52 ms (`BENCHMARKS.md`, "Revocation"; `revoking_a_key_revokes_thousands_minted_from_it`), with `MAX_KEYS` and a size check on key groups; a request id answered any key that sent it, so ids are scoped to keys (`a_request_id_answers_only_its_own_key`); the cached client kept answering after its key was refused, so it stops (`caches_stop_with_their_key`). |
| Complete | Work | 5F: Key expiry and version ids | The expiry index and `Keys::expired` in `crates/core/src/auth.rs`; `exec::{execute_expiry, minted_id}`; `Work::Expire` in `writer.rs`, once a second and back to back through a backlog, up to `EXPIRE_KEYS_BUDGET` keys a commit; `MintKey` names each key by its minting version (`service.rs::mint_key`); tombstones for the operator's keys alone (`KeyRecord::leaves_tombstone`). `keys.rs::{a_key_minted_by_a_key_takes_its_version_as_its_id, an_expired_key_leaves_nothing_behind, an_expired_key_takes_what_it_minted_in_one_commit, expired_keys_go_in_bounded_commits_one_after_another, a_writer_deletes_keys_that_expired_while_none_ran}`; API check `keys_expire_and_leave_the_store` on every backend, FoundationDB through `scripts/fdb`; the swarm's keys take TTLs in half its seeds, and property 8 checks their ids, refusals and the writer's deletions. |
| Complete | Test | 5F measurement | `BENCHMARKS.md`: in "Footprint", a live key with a TTL holds 225 bytes of the writer's memory and a deleted one none; in "Revocation", the writer deletes 64,000 expired keys in 64 commits and 33 ms. |
| Complete | Test | Planted bugs for 5F | Nine in `scripts/mutants`, from "expired keys stay in the store" to "the server hands out an id the writer didn't mint", all caught in one run with "a revoked key's id mints again", "an expired key still works" and "a minted key outlives its minter", after an unmutated baseline passed every layer. |
| Complete | Gate | 5F sweep | `inodedb-sim 0 --seeds 10000` passes. |
| Incomplete | Gate | 5F code review | Missing: `/code-review high` on the 5F change. |

## Phase 6: Leases, Freeing and Snapshots

Goal:
Freed inodes and replaced values outlive every reader that might use them, removing a subtree is O(1), and every read through a snapshot sees one version.

Scope:
- 6A Free-queue entries record the directories above the inode; records stay until acknowledged.
- 6B Leases: the `Lease` stream, heartbeats, `lease_ttl`, an oldest version that only moves forward, `LeaseExpired`, `TooOld` below the horizon, persistence in the next group, fresh TTLs when a writer starts.
- 6C Release and claiming: the horizon, `ClaimFreed` scoped by recorded ancestors, `AckFreed`, `claim_ttl`.
- 6D Reads by handle of freed inodes and old value versions until acknowledged, checked against recorded ancestors.
- 6E `RemoveAll`: the detach commit, revocation of keys rooted inside, background freeing in transactions of at most 1,000 inodes, links outside the subtree kept.
- 6F Truncation by live leases' positions.
- 6G Snapshots in the client: undo records, the read rule, misses waiting for the feed, old values by handle and version, `undo_bytes` and `SnapshotTooOld`.
- 6H `ListFreed`: every free-queue entry under the caller's root, whether a lease holds it or a consumer claimed it, with what it kept, in pages, with `freed_through` for detached subtrees; it claims nothing.

Out of scope:
- Per-tenant release horizons (open question).

Completion gate:
All scope items have tests; a 10,000-seed sweep passes; `scripts/mutants` catches every Phase 6 planted bug; `/code-review` findings are resolved.

Testing plan:
- Simulator: replicas with long snapshots, consumers that claim entries, list the queue and delete from a model of an external store, partitions that expire leases; properties 6 (snapshots), 7, 9 and 10.
- Planted bugs: releasing below a lease; claiming outside the consumer's root; a snapshot that ignores its undo records; deleting a record before its entry is acknowledged; accepting a heartbeat that lowers the oldest version; a detach that leaves keys rooted inside it working; a listing that stops at the horizon, skips claimed entries, or reports freeing done past a detached subtree.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 6A: Free-queue ancestors | `exec.rs::free` records them, `delta.rs::encode_ancestors` stores them; `fsck` requires every free entry and detach record to name the root; `leases.rs::freed_records_wait_for_every_lease`. |
| Complete | Work | 6B: Leases | `crates/core/src/lease.rs`; the `Lease` stream in `service.rs`; `leases.rs::{a_lease_starts_at_the_horizon_and_runs_out, a_lease_survives_its_writer}`; API check `leases_hold_freed_records`. The client's `Lease` resumes on a new stream and releases when dropped (`caches_hold_a_lease`). Simulated subscribers hold leases through heartbeat gaps (`lease_gap_percent`) and writer crashes. |
| Complete | Work | 6C: Release and claiming | `leases.rs::{claims_stay_under_the_consumers_root, a_claim_that_runs_out_returns_its_entries, a_replaced_value_goes_alone}`; the simulated consumer claims, lets claims lapse, and acknowledges, and every claim checks property 7. |
| Complete | Work | 6D: Reads of freed inodes and old values | `keys.rs::a_freed_file_stays_within_the_keys_that_held_it`; API checks `leases_hold_freed_records` and `snapshots_hold_their_version`, which reads an unlinked file through a snapshot. |
| Complete | Work | 6E: `RemoveAll` and background freeing | `exec.rs::{execute_reap, Exec::reap, Exec::prefetch}`; `ops.rs::{remove_all_detaches_a_subtree_then_frees_it, a_large_subtree_frees_in_bounded_commits}`, which frees 2,803 inodes from a cold cache in 4 commits and 14 storage reads; detach records hold the subtree's ancestors (`seeds.rs::seed_403`); eviction spares the reaper's reads (`seeds.rs::seed_130`). |
| Complete | Work | 6F: Truncation by lease positions | `Retention::keeps` and `feed::truncate` in `crates/server/src/feed.rs`, with `log.max_retention_ms`; `feed::tests::leases_keep_what_their_positions_need_up_to_the_maximum`; API check `leases_hold_the_log`; the simulator checks the writer's lease position against every live lease (property 9). |
| Complete | Work | 6G: Snapshots | `crates/core/src/snapshot.rs` and `Subscriber::run_at`; `snapshots.rs`, five scenarios; the client's `Snapshot` (API checks `snapshots_hold_their_version` and `snapshots_hold_what_they_read`); simulated subscribers read through snapshots and check each answer against the model at the snapshot's version (property 6). |
| Complete | Test | Planted bugs for Phase 6 | Twenty-eight in `scripts/mutants`, from "the horizon passes a live lease" to "a lease opens at the version the cache read", all caught: the sixteen added or changed for the review in one run, its two misses after `ops.rs::a_wide_directory_frees_over_several_commits` and the `slow_lease_opens` fault in `caches_start_under_steady_writes`. |
| Complete | Gate | 10,000-seed sweep | `inodedb-sim 0 --seeds 10000` and 10,000 seeds from a random start pass on the reviewed code. |
| Complete | Gate | Code review | Twelve findings, each fixed: (1) lease ids reused after a restart: the release record `s z` stores the next id; (2) a new writer's horizon fell back to stale lease records: the release record stores the horizon, and claims use only the stored one; (3) a snapshot past `undo_bytes` stopped pinning its lease: an ended snapshot pins until dropped; (4) a claim lost a replaced value once its file's record went: `Query::Kept` reads the kept value directly (`claims_read_values_their_file_outlived`); (5) each reap step listed a whole directory: listings stop at the step's remaining budget; (6) every request scanned every lease: `Leases` indexes oldest versions, positions and expiries; (7) every claim scanned the free queue from its start: claims resume from a cursor per root; (8) MAC pruning stopped while a snapshot was open: it keeps what the cache holds or an undo record names; (9) retried acknowledgements failed, and claim ids repeated across writers: acknowledged claims linger until they expire, and ids start from the writer's id; (10) reaping starved under steady load: it runs every 100 ms regardless; (11) reaps routed through the detached top's stale parent: detach records hold the ancestors at detach time; (12) heartbeats stopped while the Watch reconnected: a heartbeat task runs apart from the stream. |
| Complete | Work | 6H: Listing the free queue | `Writer::list_freed` in `crates/core/src/writer.rs`, `ListFreed` in `service.rs`, `Client::list_freed`; `leases.rs::{a_listing_holds_every_entry_and_claims_none, a_listing_holds_a_replaced_value, listings_stay_under_their_root_and_page_through_the_queue, a_listing_reports_freeing_done_only_past_every_detached_subtree}`; API check `listings_hold_the_whole_free_queue` on every backend, FoundationDB through `scripts/fdb`; the simulated consumer lists the queue page by page and checks property 10. |
| Complete | Test | Planted bugs for 6H | Eight in `scripts/mutants`, from "a listing of the free queue stops at the release horizon" to "a listing leaves out what its entries kept", all caught in one run: six by the API suite, two by the simulator's tests. Before that run, 500-seed sweeps caught the horizon, claimed-entry, cursor and `freed_through` bugs in 251, 123, 231 and 77 seeds, and 2,000 seeds caught the lapsed-lease one in 104. |
| Complete | Gate | 6H sweep | `inodedb-sim 0 --seeds 10000` passes. A first sweep failed seed 2051 on a gap in the simulator's model, not the core: a file created inside a subtree its own batch detached never had its inode seen, so the model kept counting the link freeing removed. Property 10 now skips such files, and `seeds.rs::seed_2051` runs it. |
| Incomplete | Gate | 6H code review | Missing: `/code-review high` on the 6H change. |

## Phase S2: FoundationDB and Takeover

Goal:
InodeDB runs on FoundationDB with one fenced writer and warm standbys, and a takeover loses no acknowledged batch.

Scope:
- S2A `storage-fdb` behind the `fdb` feature: the log under `l` keys, `wait_past` through a watch on the head record, the limits; `scripts/fdb` starts a FoundationDB container.
- S2B The writer record: epoch, address, a lease renewed every second; takeover after `writer_lease` plus the margin; every transaction checks the epoch.
- S2C The old writer stops answering `writer_lease` after the start of its last successful renewal.
- S2D Standbys: tail the log, serve `AtLeast(v)` and `Watch`, answer the rest with `NotWriter`, take over with a warm cache.
- S2E Client: follows `NotWriter` to the address it names.
- S2F Simulator: takeovers while the old writer still runs, clock rate drift within the margin, fence conflicts from the memory backend.
- S2G `deploy/kubernetes`: a writer and standbys as a StatefulSet.

Out of scope:
- More than one writer.

Completion gate:
Storage and API conformance pass on FoundationDB in CI; a 10,000-seed sweep with takeovers passes; `scripts/mutants` catches every S2 planted bug; `/code-review` findings are resolved.

Testing plan:
- Simulator property 4, and property 2 across takeovers.
- An API test that kills the writer mid-group on FoundationDB and checks every acknowledged batch after takeover.
- Measurement: failover time and group commit rate on FoundationDB, recorded in `BENCHMARKS.md`.
- Planted bugs: skipping the epoch check; an old writer answering `Latest` after its lease; a takeover without the margin; a standby accepting a write.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | S2A: FoundationDB backend | `crates/storage-fdb` (prefix layout, chunked log, newest-version key for `wait_past`, a read round's keys fetched at once); `scripts/fdb` runs storage conformance (13 checks) and API conformance (42 checks, the standby checks among them) against FoundationDB 7.3.79 in a container, all passing. CI run 41335409728 on `danthegoodman1/inodedb` (commit `7e667fa`) passed every job: `test` (fmt, clippy, and every test on memory, SQLite and RocksDB, the POSIX test among them), `foundationdb` (both conformance suites and the mount test) and `simulate` (2,000 seeds). |
| Complete | Work | S2B: Writer record and fencing | The head record is the writer record (`writer.rs::Head`: id, epoch, beat, address); every commit expects the head its writer last wrote; a starting writer commits its claim before it answers (`Writer::started`, `send_claim`, `claimed`); idle writers renew every `renew_every` (`send_chore`); `standby.rs::Successor`; scenarios `standby.rs::{a_standby_takes_over_with_its_cache, a_standby_waits_while_the_writer_renews}`; storage conformance's head check. |
| Complete | Work | S2C: Fenced reads | `Writer::is_fresh` gates queries (`stale`), batches that changed nothing (`hold`), heartbeats and releases; `standby.rs::a_standby_takes_over_only_after_the_writers_lease_on_drifting_clocks` checks the margin against clocks 9% apart each way; the simulator checks property 4 on every answer (`Simulator::answer`, `landed`). |
| Complete | Work | S2D: Standbys | `standby.rs::Follower` (a cache of the whole tree fed by `Change::whole`, `AtLeast` reads, `NotWriter` for the newest state and for keys newer than its log, `hand_over` to a warm writer); the engine's `Role::{Follow, Write}` in `crates/server/src/engine.rs`, which polls the head every 100 ms, follows the log, takes over, and follows again once fenced; truncation runs only while writing within the lease; API checks `standbys_serve_reads_and_send_writes_on` and `takeovers_keep_every_acknowledged_batch` on memory and FoundationDB; the simulator's standbys run followers that answer reads and take over warm (`standby::a_standby_follows_links_through_renames`). |
| Complete | Work | S2E: Client redirect | `Client::redirect` follows `NotWriter` for every clone; `go_home` returns to the configured endpoint after a retriable failure; lease streams redirect too; connection failures that arrive as `Internal` retry (`transport`). Checked by both standby API checks. |
| Complete | Work | S2F: Takeover simulation | `crates/sim/src/lib.rs`: writers by generation with clocks drifting up to 9% (drawn at the extremes); standbys whose followers read the log, answer half the reads at a version storage holds, send unknown keys on to the writer, and hand their caches and waiting reads to the writers they start; storage stalls long enough for a takeover while the old writer runs; stats by inode, inside and outside keys' roots; clients that stay with the writer they reached; read-only clients; crashes that restart at once only when the dead writer held the store. Property 4 covers every answer drawn from a writer's state. |
| Complete | Work | S2G: Kubernetes example | `deploy/kubernetes/{Dockerfile, fdb.yaml, inodedb.yaml, README.md}`. Run on kind: three servers raced for the empty store and one won; writes through the service; the writer pod force-deleted; the next write landed on its first try 7.5 s later through the standby that took over; the restarted pod rejoined as a standby. |
| Complete | Test | Kill-mid-group API test | `tests/src/lib.rs::takeovers_keep_every_acknowledged_batch`: four clients commit through the standby's address, the writer's runtime is shut down mid-load (every task it started ends, as in a process kill), and every acknowledged batch is present once after the standby takes over; passes on memory and FoundationDB. |
| Complete | Test | Failover and commit rate measurement | `BENCHMARKS.md` "Failover" (6.1 s at the default lease, 0.9 s at 600 ms, on memory and FoundationDB) and FoundationDB rows in "Group commit" (about 5 ms a commit; grouping multiplies throughput by 46 at 128 clients). |
| Complete | Test | Planted bugs for S2 | Eleven in `scripts/mutants`, from "a commit skips the head check" to "a standby refuses a key newer than the log it has read"; all caught in the full run under Phase 7. |
| Complete | Gate | 10,000-seed sweep with takeovers | `inodedb-sim 0 --seeds 10000` and `inodedb-sim 7392011 --seeds 10000`: no failures. |
| Complete | Gate | Code review | A review of the fencing, takeover and standby code found twelve issues, all resolved: back-pointers a feed left stale, which let a standby read across a key's root and a warm writer leave a back-pointer behind (`cache.rs::relink`, also in `rebase`); wall-clock steps stretching leases (`engine.rs::now`, a monotonic timer from the wall time); keys refused while a role starts (`Unavailable`) or unknown to a standby (`NotWriter`); a restarting standby dropping its waiting reads; groups sized without heartbeats (`LEASE_BYTES`); a standby dropping reads that straddle any removal (whole-tree feeds keep no forget barrier) and rescanning waiting reads (`Waiting::reading`); truncation racing a role switch (one `Keep` watch, checked again before deleting); claims and acknowledgments without the lease gate; a zero takeover margin, an unreachable advertised address, readiness before serving (the listener binds once the engine is ready); stale comments; and an acknowledged file's value kept by a standby. Releasing the writer lease on a graceful shutdown stays unbuilt (`EVIDENCE.md`, "Gaps"). |

## Phase S3: Operations Tooling

Goal:
Operators can inspect, check and browse a tree from the command line.

Scope:
- S3A `idb fsck` against a live server or a backend directly.
- S3B The rest of the CLI in `DESIGN.md`: `watch`, `rm -r`, `key`.
- S3C `idb mount`: a read-only FUSE view on Linux and macOS.

Out of scope:
- Writes through FUSE.

Completion gate:
Every command in `DESIGN.md`'s CLI section exists with a test; `/code-review` findings are resolved.

Testing plan:
- CLI tests per command; `fsck` against a backend with a planted corruption; a FUSE test that lists and reads a tree on Linux in CI.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | S3A: `idb fsck` | The `Check` call (`proto/inodedb.proto`, `service.rs::check`, root admin keys only) over `inodedb_storage::dump` and the log, at most 1,000 problems, run once with a 30-minute deadline (`Client::check`); and `idb fsck --sqlite PATH` against an existing store directly (`Sqlite::open_existing`); `cli.rs::{fsck_finds_a_planted_corruption, fsck_reads_a_sqlite_store_directly}` and `api::checks_take_a_root_admin_key`. |
| Complete | Work | S3B: Remaining CLI commands | `idb watch` over the new `Client::watch`, printing paths by each inode's current names (`cli.rs::watch_prints_changes_as_paths`, through a directory rename and a removed link); `rm -r`, `key mint` and `key revoke` (`cli.rs::{rm_rmdir_and_ln, keys_mint_and_revoke}`); every command in `DESIGN.md`'s CLI section has a test. |
| Complete | Work | S3C: `idb mount` | `crates/cli/src/mount.rs` behind the `mount` feature (`fuser`, no C library on Linux): lookups and listings go by handle, an open directory lists once and an open file reads once, and calls give up after 5 seconds; `tests/mount.rs::a_mount_lists_and_reads_the_tree` lists and reads through the kernel, is refused a write, sees a later commit, lists an open directory after it is renamed and replaced, lists 3,000 names once each, and unmounts, run by `scripts/fdb cargo test -p inodedb-cli --features mount` and CI's `foundationdb` job. macOS needs macFUSE, which this machine lacks, so the feature is untested there. |
| Complete | Gate | Code review | A review of the CLI, `Check`, mount and the footprint benchmark found ten issues, all resolved: `Check` restarting its dump on timeout; `readdir` relisting a directory per call and paging by index; the mount resolving stale paths; `idb watch` printing stale paths; `fsck --sqlite` creating a store at a wrong path; an unbounded `Check` response; no test of `Check`'s root gate; `idb fsck` skipping the log; the mount blocking for two minutes on an outage; and the footprint's undo row echoing a constant, which hid that undo records held 288 bytes against 64 charged (slots now one queue: 162 bytes, charged 160). |

## Phase 7: Design Reconciliation

Goal:
`DESIGN.md` and the code agree, every behavior it names has a test and a planted bug, and the defaults rest on measurements.

Scope:
- 7A Walk each `DESIGN.md` section and record the test, property or planted bug behind each behavior.
- 7B Set defaults from measurements: writer lease, lease TTL, log retention, request-id retention, `group_max_bytes`, `undo_bytes`, cache budgets.
- 7C Resolve or restate each open question.

Completion gate:
Every behavior maps to evidence; a 100,000-seed sweep passes; `/code-review` findings are resolved.

Testing plan:
- A 100,000-seed sweep; a full `scripts/mutants` run.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | 7A: Behavior-to-evidence map | `EVIDENCE.md` maps each behavior to its tests, properties and planted bugs, and lists the gaps left. The walk found fourteen places `DESIGN.md` and the code disagreed, now agreeing: CI's backends (FoundationDB and mount added to `ci.yml`, with a 2,000-seed sweep), the memory backend's hooks, the 5-second limit, `fsck`'s log check (built), the PRNG module, settings (`[cache]`, `writer.lease_ttl_ms` and `claim_ttl_ms`, `Client::cached_within`), request id zero, randomness into the core, the simulator's standbys (built) and storage faults, the oracle's independence, the POSIX test's filesystem, property 9's wording, and stream endings. `server/config::defaults_match_the_design` pins every default. |
| Complete | Work | 7B: Measured defaults | `BENCHMARKS.md` "Failover", "Footprint" and FoundationDB "Group commit"; `DESIGN.md` "Defaults" gives each default and its basis. The measurements moved two: the cache's inode budget fell from 4 Mi to 1 Mi and its directories from 1 Mi to 256 Ki, since a cached file costs 830 bytes; and the writer keeps only live request records' ids, 98 bytes each rather than 231 (`cache.rs::apply`). |
| Complete | Work | 7C: Open questions | `DESIGN.md` "Open questions": the defaults moved to "Defaults"; per-tenant horizons, offline attenuation, the ClickHouse client and scale beyond one writer stay open, each with its trade-off. |
| Complete | Gate | 100,000-seed sweep | `cargo run --release -p inodedb-sim -- 0 --seeds 100000`: no failures, on the final code. Its first run, before the last two fixes, failed two seeds, now regressions: `seeds::seed_97619` (a successor writer expired request records by other writers' clocks, so a retry ran twice) and `seeds::seed_75494` (a subscriber kept a removed directory's files cached, and one with a link elsewhere came back stale). |
| Complete | Gate | Full mutants run | `scripts/mutants`: all 116 caught. The latest full run caught 115; the miss, a starting writer expiring records by other writers' clocks, had been caught only by `seeds::seed_97619`, whose run read-ahead had changed, and `groups::a_starting_writer_keeps_records_a_lifetime_by_its_own_clock` now catches it (`--only`). Read-ahead likewise left `seeds::seed_541` short of the detached-subtree scope bug, which `groups::a_detached_subtree_stays_within_the_directories_above_it_as_it_detached` now catches. |
| Complete | Test | Operations through the API | `tests/examples/ops.rs` on an EC2 i7ie.6xlarge with every store on local NVMe and on gp3 at 80,000 IOPS (`scripts/bench/{setup,run}`); `BENCHMARKS.md` "Devices", "Operations" and "Group commit" give each result. Measuring found two slow paths, now fixed with a test and a planted bug each: listings waiting 40 ms on Nagle's algorithm (`server/lib::accepted_connections_send_at_once`), and batches behind a cache miss reading one round at a time (`groups::queued_batches_that_miss_the_cache_read_together`), which with FoundationDB's one-key-at-a-time reads held new-file puts to 445 a second at 64 clients. A Codex review of the fixes found read-ahead re-running cached batches each round, now capped at 1,024 ops a round (`groups::reading_ahead_runs_a_bounded_number_of_ops_a_round`). |
| Complete | Gate | Code review | A review of this phase's changes found no wrong answer in the core's changes and ten issues elsewhere, resolved: a standby with a small cache evicting what its reads fetched, so they never answered (`Subscriber::spare`); the simulator accepting any stat of an unnamed inode, which once tightened (the model records the directories above each name a node lost) found a scope leak in the core, now fixed: a read by inode inside a removed subtree walked up through the top's old parent, wherever it had moved (`query.rs::detached_within` over the detach record, `seeds::seed_541`); a monotonic timer that stops while the host sleeps (the writer now takes the later of it and the wall clock); a value under a version not yet reached cached as absent; a claim cursor advanced by a claim that answered `Unavailable`; shutdown ignored while the engine starts; a tail truncated during a check reported as missing; redirects repeated without backoff; `open_existing`'s doc; and TTLs past `u64` milliseconds. The small cache, the detached scope and the value version each have a test the unfixed code fails and a planted bug; the other fixes have no test, since they need a sleeping host, a race with truncation or misdirected servers. |

## Phase S4: Performance

Goal:
Cut storage round trips, wire bytes and failover time where measurements show them, without weakening any guarantee.

Scope:
- S4A Listings answered without a task for one page, each handle made once.
- S4B Handle MACs as one AES block, and each handle sent once.
- S4C A writer's storage handle; FoundationDB's reuses its latest commit's read version.
- S4D A tail of decoded log entries in memory for streams.
- S4E SQLite checkpoints on a thread of the store's own.
- S4F A clean shutdown releases the store to a standby.
- S4G A startup preload of the tree into the cache, entries first, up to its budget.
- S4J Cache budgets in bytes, each record charged at least what it holds, and SIEVE eviction.
- S4H Warm reads answered on the request's task, and a profile of what sets their ceiling.
- S4I A trace of one-client commit latency on Linux, and the fixes it names.
- S4K A gRPC transport over `h2` for the server and the client.
- S4L Bursts of engine commands, and groups committed from their write sets.
- S4M WAL files written at open and overwritten from then on, on SQLite and RocksDB.
- S4N A preload of values, and on standbys.
- S4O Shallow idle states held by the server, and mimalloc.
- S4P FoundationDB groups that skip the read of the head, and benchmarks with one process per role.
- S4S A detach that finds the keys beneath it in one pass over the directories keys are rooted at.
- S4T Freeing commits that take several detached subtrees, within one budget.
- S4U Free-queue keys under each directory above an entry, so a consumer reads its root's entries alone.
- S4V Batch and group sizes counted as FoundationDB charges them.
- S4W A cover of the directories above key roots, so a detach outside it looks at no key, and batches run ahead that leave the key search to their turn.
- S4X Freeing that reads the directories inside subtrees in shared rounds, and `freed_through` from a count of the subtrees waiting under each directory.
- S4Y A server that keeps the memory it frees, and a put's value copied out of its request's buffer.
- S4Z lionturtle 0.6.0, with each group's writes passed as borrowed keys and values.
- S4AA A build that refuses an SQLite that would sync with `fsync`.
- S4AB lionturtle 0.9.0 with the existing store format and lock.
- S4AC Pick up requests that queue while the writer prepares a group, within the same 256-command limit. Measure independent requests and multi-op batches on FoundationDB.
- S4AD Read nearby keys together within one FoundationDB snapshot. Measure the storage reads, cold API calls and write latency against S4AC.
- S4AE Share a range page across adjoining scans in a FoundationDB snapshot. Measure cold writes that need each file's links, and puts alongside link scans.
- S4AF Skip read-your-writes bookkeeping for FoundationDB groups that follow the writer's own head. Compare cold batches and continuous small writes.
- S4AG Edit a file's links in place within a batch. Measure links, renames and unlinks of one file and of separate files on FoundationDB.
- S4AH Read a full page from the first request for a batch of 256 or more FoundationDB log entries. Measure reading a backlog and check whole entries across pages.
- S4AI Gather reads across cold predicates and ops joined by `Applied`. Measure conditional and independent puts on FoundationDB and check skip order and the read limit.
- S4AJ Read adjoining versioned values together on FoundationDB and request each missing inode and value once per listing in key order.
- S4AK Bound a cold listing by its page size and cache the known ranges. Measure short listings with and without a writer on FoundationDB.
- S4AL Reuse a batch's shared checks while their inputs stay unchanged. Exercise edits to names, directories and files with more than one name.
- S4AM Borrow the file's link set and visit distinct parents for handle checks, freeing values and routing the changefeed. Measure replacements and reads on FoundationDB.
- S4AN Use the first FoundationDB page to size parallel follow-up reads when old values fill the page.
- S4AO Read across small gaps in increasing keys on FoundationDB. Check interleaved directories, descending keys and sparse controls.
- S4AP Include batches queued before dispatch in the first round of cold reads, within the existing read and op limits. Check the latency of the first answer as well as all answers.
- S4AQ Protect a retry's record from expiry between the first miss and dispatch. Replay the seeds that exposed this race.
- S4AR Upgrade lionturtle to 0.9.1 and check recovery and rollback with stores from 0.9.0 and 0.6.0.

Out of scope:
- Merging cold reads across queries: with read versions reused, each FoundationDB round costs one trip, and merging would trade query latency for fewer transactions.

Completion gate:
Each change lands with tests and planted bugs, and `BENCHMARKS.md` reports its effect on the benchmark machine.

Testing plan:
- Storage conformance on every backend, `scripts/fdb`, simulator sweeps, `scripts/mutants`, and `tests/examples/ops.rs` before and after.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | S4A: One-page listings, handles made once | `crates/server/src/service.rs` `Pages`; M"a listing page drops its last entry" and the other listing mutants caught by API conformance; 100-entry listings about 30% faster on the Mac. |
| Complete | Work | S4B: AES handle MACs, handles sent once | `server/auth::a_handle_mac_is_one_aes_block` (checked against OpenSSL), `api::inodes_share_their_handle`; four mutants caught; `BENCHMARKS.md` "Path resolution": 30 ns to make and check, from 146 ns. |
| Complete | Work | S4C: Writer's handle, FoundationDB read versions | `sc::a_writers_handle_reads_its_commits` on every backend, `sc::a_writers_handle_reads_from_its_latest_commit` and the API suite on FoundationDB (`scripts/fdb`); the simulator's pinned reads over 10,000 seeds. On the Mac's FoundationDB container, puts went from 170/s to 330/s for one client and 7,000/s to 10,100/s for 64, cold stats from 9,500-14,400/s to 21,700-22,600/s. `scripts/mutants --fdb` holds eight planted bugs, all caught on a cluster. |
| Complete | Work | S4D: Stream tail | `server/feed::{the_tail_holds_the_newest_young_entries_without_gaps, the_tail_drops_its_oldest_entries_past_its_bound, a_stream_that_keeps_up_reads_no_storage}`, `server/engine::a_standbys_reads_fill_its_tail`, `api::streams_that_keep_up_read_no_log`; five mutants. |
| Complete | Work | S4E: SQLite checkpoint thread | `sqlite::a_thread_checkpoints_the_wal`; M"commits checkpoint the WAL themselves", M"commits never wake the checkpointing thread". On the Mac, puts from 64 clients went from 20,000-20,500/s to 26,900-27,000/s, their p99 from 10.2-10.4 ms to 3.4-3.9 ms; one client's puts slowed from 5,400/s to 4,800/s. On gp3, S4M's written WAL takes one client's put to 1.12 ms and 64 clients' to 11,972/s. |
| Complete | Work | S4F: Release on clean shutdown | `standby::a_released_store_passes_to_a_standby_at_once`, `core/standby::a_standby_takes_over_a_released_head_at_once`, `api-sb::a_clean_stop_hands_the_store_to_a_standby`; clean shutdowns in the swarm over 10,000 seeds; four mutants. |
| Complete | Work | S4G: Startup preload | `crates/core/src/preload.rs`; `preload::*` scripted scenarios, `api::preloaded_servers_answer_without_reads` on every backend, preloading writers in the swarm over 10,000 seeds; ten mutants caught. Entries load first and the preload stops at the first record the budget has no room for: in `preload::a_preload_stops_at_the_cache_budget_with_the_entries_first`, a tree whose inode records outgrow the budget resolves a path from the cache and reads only the file's record. `cache.preload` is on by default. On the Mac, a tree of 10,231 inodes preloads in 5-9 ms; 16 clients' first stats of 10,000 files run at 92,000-99,000/s as a preloading server starts, against 40,000-45,000/s cold on SQLite and RocksDB; one client's puts into a complete directory gain about 12%. S4N adds values and standbys. |
| Complete | Work | S4J: Byte budgets and SIEVE eviction | `crates/core/src/cache.rs` (`Budget::tree_bytes`, the charges, `Queue::next`); `core/cache::*` unit tests, `cache::records_reads_use_stay_cached_as_new_files_pass_through`, small tree budgets in the swarm over 10,000 seeds; five mutants caught. `BENCHMARKS.md` "Footprint": each record's charge covers what the allocator holds for it, and a cached empty file holds 910 bytes and is charged 983. On the Mac, `tests/examples/ops.rs` runs within noise of the commit before on memory, SQLite and RocksDB. The change exposed that M"a removed directory leaves what lies beneath it cached" rested on `seeds::seed_75494` alone, whose run the new eviction moved; `feed::a_file_beneath_a_removed_directory_is_read_again_when_it_returns` now scripts it. |
| Complete | Work | S4H: Warm reads on the request's task | A profile of 64 clients' stats on 05703a0: the engine's task took 3.7% of samples, and HTTP/2's layers over half of each side, so the engine set no ceiling. `Writer::answer_cached` and `Follower::answer_cached`, run under a shared lock by `Engine::query`, make the same checks as the engine: lease, floor, key, stopped and releasing writers. `server/engine::a_read_the_cache_holds_needs_no_engine_task`, half the swarm's reads through `answer_cached`, ten mutants. With S4K, on EC2 local NVMe: 64 clients' stats from 223,000/s to 438,000/s, one client's p50 from 49 µs to 23 µs, listings from about 35,000/s to about 175,000/s. |
| Complete | Test | S4I: One-client commit trace | The 1.35-1.6 ms on EC2 was idle-state wake-ups at each thread hop (about 92 µs a hop), XFS's journal at each sync, and two trips to a blocking thread. What the plan called a 0.32 ms device sync measured extent conversion: overwriting written blocks takes 17 µs on NVMe and 668 µs on gp3 (`BENCHMARKS.md` "Devices"). With S4L, S4M and S4O, one client's put takes 0.090 ms on RocksDB and 0.172 ms on SQLite on NVMe, and 0.758 ms and 1.124 ms on gp3. |
| Complete | Work | S4K: Transport | `crates/transport`: a reply's headers and data in one write, a request whose answer is ready polled inline, reconnection, attempt timeouts, keepalive. `transport::*`, `api::{a_stream_ends_when_its_client_leaves, a_stream_outlives_its_client_handle, clients_reconnect_to_a_restarted_server, lease_streams_send_every_beat}`; six mutants, with the transport's tests as a layer. |
| Complete | Work | S4L: Bursts and `commit_group` | `Storage::commit_group` commits a group from its write set in one trip, checked for the head, limits and conflicts; the engine takes up to 256 commands with one look at the clock and one trip through the writer's actions. `sc::{commit_group_checks_the_head, a_writers_groups_conflict_with_another_writer}` on every backend, `groups::batches_queued_before_a_drain_commit_together`, `server/engine::{a_burst_answers_as_a_standby_takes_over, a_burst_answers_as_a_standby_starts_over}`; eight mutants, two of them with `--rocksdb`. On EC2 NVMe, 64 clients' puts: memory 41,236/s to 71,769/s, RocksDB 40,304/s to 62,314/s, SQLite 24,938/s to 35,985/s. |
| Complete | Work | S4M: WALs overwritten in place | SQLite's WAL holds 128 MiB of zeros from the open, wraps at half its size, and syncs with `fdatasync`. RocksDB writes five WAL files at the open, a key in a family of its own holding them until all are written, and a flush comes due at three memtables' worth of live WAL. `sqlite::{commits_keep_overwriting_a_written_wal, commits_in_the_wal_survive_a_crash}`, `rocks::{the_wal_starts_written, a_store_opens_after_a_crash_amid_writing_its_wal}`; five mutants. A gp3 run found only two RocksDB files written at first: renames ran at 1.43 ms against puts' 0.75 ms, and 0.76 ms once fixed. |
| Complete | Work | S4N: Preload of values, and on standbys | `crates/core/src/preload.rs`, `crates/core/src/standby.rs`; `preload::*`, `api::preloaded_servers_answer_without_reads`; four mutants. On EC2 NVMe, 16 clients' stats run at 194,000-290,000/s as a server starts. |
| Complete | Work | S4O: Shallow idle states and mimalloc | `shallow_idle` holds `/dev/cpu_dma_latency` at a microsecond. `server/lib::shallow_idle_asks_for_a_microsecond`, `server/config::defaults_match_the_design`; one mutant. `BENCHMARKS.md` "Idle states": default states take one client's put on RocksDB from 0.090 ms to 0.798 ms, and FoundationDB's 64-client puts from 19,638/s to 9,755/s. |
| Complete | Work | S4P: FoundationDB groups and per-role benchmarks | A group after the handle's own commit runs at that commit's version with a read conflict on the head and no read of it. `sc::{a_writers_groups_conflict_with_another_writer, large_scans_arrive_whole}` on a cluster; eight mutants, caught with `--fdb` on EC2's cluster. `scripts/bench/run` runs eleven processes, one per role, and checks it. On EC2 NVMe, per-role, puts from 64 clients went from 12,828/s to 19,638/s, their p99 from 6.66 ms to 3.76 ms. The commit proxy's window sets one client's 1.0 ms: at 0.1 ms, a put took 0.49 ms. |
| Complete | Test | Full mutants run after S4J | `scripts/mutants` at 05703a0: all 145 caught. |
| Complete | Test | Full mutants run after S4P | All 175 caught. A full run on the final tree caught 173 and missed "a stopped writer answers from its cache" and "a releasing writer's cached reads go on", whose states the swarm rarely reaches; `standby::{a_fenced_writer_answers_nothing_from_its_cache, a_releasing_writer_answers_nothing_from_its_cache}` now catch both under `--only`. `--rocksdb`: all 6 caught. `--fdb`: all 8 caught. |
| Complete | Test | Simulator sweep after S4P | A first 100,000-seed sweep found seeds 927052834940686739 and 927052834940736596: the model refused a stat by inode that a link in a removed subtree rightly allowed, for a file with a name outside the key's root. The model is fixed, and `groups::a_detached_link_keeps_its_file_under_the_directories_above_it_until_freed` and both seeds pass. On the fixed model: 0 of 100,000 seeds from 11097099793066296151 failed. |
| Complete | Gate | EC2 benchmarks after S4A-S4P | `scripts/bench/run` on the final tree. The memory backend's cold reads at half SQLite's were an idle-state effect: with shallow states, memory runs at 124,443/s and SQLite at 88,616/s. `BENCHMARKS.md` keeps this sitting's gp3 and idle-state numbers. |
| Complete | Work | S4Q: lionturtle backend | `crates/storage-lionturtle`: one keyspace with the tree under `00` and the log under `01`, range clears key by key, truncation oldest first in chunks, a lock file, and a stopped store answering nothing. `sc::*` (20), `api::*` (48), `lion::*` (4) with a crash test on lionturtle's simulated disk, `init_key::a_server_keeps_a_lionturtle_store`. Two tests joined the suite for every backend: `sc::{a_group_applies_its_writes_in_order, a_limit_counts_what_a_scan_returns}`. `scripts/mutants --lionturtle`: all 11 caught, the last by the second of those tests. |
| Complete | Gate | Metal benchmarks after S4Q | `scripts/bench/run` on a Latitude.sh `f4.metal.medium`, every backend and 05703a0 in one sitting, after EC2 instances read 15% to 34% below the earlier sitting on the same code. lionturtle led RocksDB by 11% on puts and 21% on renames at 64 clients over four passes each. A new benchmark, `tests/examples/expiry.rs`, shows RocksDB falling 94% once request records expire. |
| Complete | Work | S4R: Request records deleted by key | Each group names every key of an expired request record, with the record's part count in its expiry key, in place of one range clear per record. While records expire, RocksDB falls 11% instead of 94%, and lionturtle 12% instead of 32%; `perf` had put over 40% of RocksDB's CPU in the fragmented range tombstones each read rebuilds. The core no longer writes `KvWrite::ClearRange`, and the storage contract and its conformance tests keep it. `groups::{a_long_record_goes_whole, a_restarted_writer_deletes_every_part, a_failed_group_keeps_a_long_records_parts}`, `fsck::an_expiry_that_miscounts_its_record`, seven planted bugs. |
| Complete | Test | Simulator sweeps after S4R | Two 100,000-seed sweeps found core bugs older than this work. Seed 15179128079008634066, failing at 05703a0: a file moved into a directory that left the subtree in the same commit counted as gained, so a subscriber recorded no leave and an older snapshot read later state. Seed 16586037544200087192, failing at 1ee2dd5: a writer whose first commit failed kept the lease deletions queued while it started, and its next commit removed leases it had loaded afresh. Each has its seed, scenarios in `snapshots::*` and `leases::*`, and planted bugs. On the fixes: 0 of 100,000 seeds from 8548318552064279598 failed. |
| Complete | Risk | CI's test job ran out of disk | Run 41549128350 on 1ee2dd5 failed archiving `librocksdb.a` with `No space left on device`: a cold build of RocksDB for clippy and again for the tests, at 2.9 GB each, over a restored cache. 9a25742 drops RocksDB's debug info from dev builds, which takes clippy and the test build from cold to 8.5 GB, and clears unused SDKs, which leaves 33 GB free. Run 41559622950 passes. |
| Complete | Risk | SQLite's lock outlived its last handle | Run 41564665181 on 0bc6ec8: `fsck_reads_a_sqlite_store_directly` found the store "open in another process" after the server stopped. The checkpointing thread holds the store during a pass, so a handle dropped then left the connections and lock to close on that thread. It dates from S4E. The last handle's drop now ends the thread and joins it. `sqlite::dropping_the_last_handle_frees_the_store` failed in about half of 200-round runs before the fix, at round 49 to 199, and passes after it; M"a dropped SQLite store leaves its lock to the checkpointing thread". |
| Complete | Risk | API tests that assumed a fast disk | Run 41567779118 on a7aa4a6 failed `leases_hold_the_log` on SQLite. With temp files on a drive under write load, three copies of the suite on four cores had a failure in 7 of 18 runs, and 9a25742 fails the same way. `leases_hold_the_log` and `watch_reports_compaction` gave truncation 200 ms, `snapshots_hold_what_they_read` used a 300 ms lease, and `preloaded_servers_answer_without_reads` took 100 ms without a new read as the preload's end. They now poll with a deadline, use a 1,500 ms lease, and count reads under way: 0 of 27 runs fail under the same load, and M"truncation passes a live lease's position", M"the writer never preloads", M"an ended snapshot stops holding its lease" and M"a dropped lease is left to run out" stay caught. |
| Complete | Risk | A WAL test that a delayed thread could fail | A planted bug in the size limit was credited to `commits_keep_overwriting_a_written_wal`, which commits 2 KB at a time and ended with 17 MiB of WAL against a 16 MiB bound. The bound depended on the checkpointing thread's turns, and the 5 ms hold a7aa4a6 added to each test pass stretched a test's looks from 5 ms to 10 ms. On tmpfs it failed 0 of 200 idle runs and 50 of 1,600 under CPU load at 0bc6ec8, and 30 of 200 and 117 of 1,600 at 099a7f0. A test now looks every 5 ms and writes six times the WAL's size against a bound of five, where a WAL that never wraps reaches 224 MiB. It fails 0 of 200 idle runs and 0 of 1,600 under load, and M"SQLite's WAL never goes back to its start" and M"a dropped SQLite store leaves its lock to the checkpointing thread" each fail all 50 runs. |
| Complete | Test | Full mutants run after S4R | Main: 185 of 185 caught on a copy from before a7aa4a6. Rerun at 099a7f0 with each failing test named: all 58 that API conformance caught or that sit in SQLite code, and all 29 that server, CLI, storage and transport tests caught. The 99 others fall to core unit tests, simulator tests and seeds, which these commits leave unchanged. M"a detach leaves keys rooted inside it working" moved from API conformance to the simulator: `keys_bound_their_reach` fails it in 4 of 30 runs, when its stat beats the freeing that also revokes the key, and six regression seeds fail it on every run. After the WAL test's fix, the 9 in SQLite code and M"a transaction over the size limit commits" stay caught by tests that fit them. `--fdb` at 099a7f0: all 8 caught. `--rocksdb`: all 6, and `--lionturtle`: all 11, caught by storage conformance and unit tests these commits leave unchanged. |
| Complete | Test | Where lionturtle trails RocksDB | On metal, no option beat lionturtle's defaults at 64 clients: preallocation off cost 10% of puts, the skiplist memtable 19% to 45%, and a larger cache, fewer merge threads, no LZ4, a longer checkpoint distance and no pacing stayed within noise. lionturtle's median commit runs 17% to 37% faster. Its losses on reads and the mix came within noise once each backend had its own process, and a 4.7% listing gap fell to 0.8% over ten more passes, on a path that reaches no storage. It keeps a higher write p99 at 64 clients and longer slowest commits, which `BENCHMARKS.md` reports. |
| Complete | Gate | Metal benchmarks after S4R | `scripts/bench/run` on a second `f4.metal.medium` with each backend in its own process, three passes of "Operations", and six alternating passes of RocksDB and lionturtle, going first in turn. lionturtle won every pass on puts and renames, at 8% and 18% at 64 clients and 11% and 10% at one client. Controls after the sitting stayed within 2% on stats and 4% on puts. |
| Complete | Work | S4S: A detach's search for keys | libch's demo of 10,000 tenants on one SQLite store, at be669f1, lost 15 times its insert rate once housekeeping detached part directories, and its report named this search. Each detach checked every key against every directory its commit detached, and from a cold cache it read one key root's record a round, running the batch again each time. A detach now follows each directory a key is rooted at up to the root once for its commit, settling the directories it passes, and asks for every record it lacks in a round per level (`exec.rs` `revoke_orphans`; `View::key_roots` gives the directories). `keys::{a_batch_that_detaches_several_directories_revokes_the_keys_beneath_each, a_detach_revokes_a_key_minted_in_its_own_group, a_detach_looks_up_each_key_root_once_however_many_directories_go, a_detach_reads_the_key_roots_a_cold_cache_lacks_in_rounds}`, `core/delta::key_roots_follow_the_keys_a_delta_mints_and_deletes`, `core/overlay::key_roots_follow_the_keys_uncommitted_batches_mint_and_delete`; nine planted bugs, and M"detaching a key's ancestor leaves the key" rewritten. On the Linux desktop a commit that detaches 50 directories beside 20,000 keys went from 19.67 ms to 1.35 ms, and beside 100,000 keys from 106 ms to 6.25 ms (`BENCHMARKS.md` "Detaching beside many keys"). M"a detach leaves keys rooted inside it working", which a race in `keys_bound_their_reach` and six seeds caught, now fails `keys::a_batch_that_detaches_several_directories_revokes_the_keys_beneath_each` on every run: the test checks which commit deleted the keys. |
| Complete | Work | S4T: Several subtrees a freeing commit | The same demo detached about 300 part directories a second, and a busy writer freed one subtree every 100 ms, so `freed_through` trailed ingest by ten minutes and more. One freeing commit now takes the detached subtrees oldest first, within 1,000 inodes in all and 10,000 queue keys, and subtrees freed together ask for their records in the same rounds (`exec::execute_reap`, `Work::Reap`). `ops::{detached_subtrees_free_together_in_one_commit, a_freeing_commit_spends_one_budget_across_subtrees, a_freeing_commit_deep_in_the_tree_stops_at_its_keys, cold_subtrees_ask_for_their_records_in_the_same_rounds}`; nine planted bugs, and four rewritten for the new code. Forty cold subtrees free in 3 rounds of reads, where a round for each directory's own record took 43. |
| Complete | Work | S4U: The free queue under each directory | The same demo's claims under tenant roots read the whole queue, and 16 at once ran past 120 s behind the entries of 50,000 removed parts. Each entry's key now lies again under every directory it names apart from the root (`u <dir> <version> <ino> [<value>]`), and a consumer under a directory reads that directory's keys and then the entries they name. A record (`s q`) holds the version the keys begin at; a store from before them keeps its older entries claimable from the whole queue until they are gone. `leases::{a_claim_reads_its_own_roots_entries_alone, a_listing_reads_its_own_roots_entries_alone, an_entry_is_queued_under_every_directory_above_it, a_roots_claims_go_on_through_its_part_of_the_queue, a_claim_reads_on_through_its_part_until_it_has_its_fill, an_entry_acknowledged_as_a_claim_or_a_listing_reads_stays_out_of_it, a_claim_goes_on_past_an_entry_acknowledged_as_it_read, a_listing_under_a_directory_holds_every_entry_and_claims_none, a_store_from_before_the_queue_had_parts_keeps_its_entries_claimable, a_claim_from_the_queues_start_shows_a_store_from_before_holds_nothing_older, an_empty_listing_shows_a_store_from_before_holds_nothing_older, a_store_whose_queue_is_empty_has_nothing_older}`, nine `fsck::` scenarios, `core/keys::a_directorys_part_of_the_queue_scans_in_the_queues_order`, `api::consumers_take_their_own_roots_entries` on every backend; 31 planted bugs. The swarm's consumer claims and lists under directories it picks on a share of its turns (`scoped_percent`), checked by P7 and P10. On the Linux desktop a claim under one of 10,000 tenants' roots, in a queue of 210,000 entries, went from 205 reads and 29 ms to 2 reads and 0.13 ms; a queued entry six directories deep takes 190 bytes against 35, and a commit that removes 50 parts 1.8 times the writer's time (`BENCHMARKS.md` "Freeing and claiming across tenants"). |
| Complete | Test | Seeds 6959 and 9832 | A 10,000-seed sweep on the S4U working tree failed two seeds: "a listing reports freeing done through 47, but the subtree detached at 29 still links node 24". The core was right. A writer crashed after committing a batch that made a file inside a subtree it went on to detach; its successor freed the subtree in the commit that let the batch's reply go, a round of reads sooner than before S4T, so the model learned the file's inode after the freeing and kept counting the link. The model now takes each inode from the record its commit writes (`sim/lib.rs` `durable`). `seeds::{seed_6959, seed_9832}`. |
| Complete | Work | S4V: Sizes as FoundationDB charges them | S4U's keys under directories are all key, and FoundationDB charges a 26-byte key 243 bytes when set and 302 when cleared: three and four times the key with the store's prefix, and 66 bytes a write (`BENCHMARKS.md` "What FoundationDB charges small keys"). The limits counted keys and values once, so a batch of 9,000 unlinks six directories down passed the 8 MiB limit at 3 MiB, FoundationDB refused its transaction, and the writer retried it without end. `WriteSet::charged` counts as FoundationDB does, with room for a 16-byte store prefix. Groups pack by it, a batch charged more than a group holds is refused as too large, and a freeing commit stops at 10,000 queue keys. `ops::a_batch_is_too_large_by_what_its_small_keys_are_charged`, `groups::batches_wait_for_their_group_and_groups_close_at_their_size`, `core/keys::writes_are_charged_as_foundationdb_charges_them`, `api::deep_batches_of_unlinks_commit_or_are_refused` on every backend, `fdb::small_keys_fit_a_transaction_as_they_are_charged`; four planted bugs. Ten thousand small `Put`s still fit one batch, and 6,000 unlinks one directory down; 6,000 unlinks six directories down are refused, and commit in halves. |
| Complete | Gate | Code review of S4S-S4U | `/code-review high` on the working tree: ten findings. Fixed: FoundationDB's charge for small keys (S4V); a claim under a directory that answered short or empty when an entry it named was acknowledged before its record was read, and whose cursor passed up to 964 keys it had not examined (the scan now stops at the key that fills the claim: `leases::{a_claim_goes_on_past_an_entry_acknowledged_as_it_read, a_roots_claims_go_on_through_its_part_of_the_queue}`, two planted bugs); the Limits paragraph without a test; the swarm's consumer leaving the root in a quarter of seeds (`scoped_percent` now draws 0, 20, 40 or 60); the cold search's rounds, which `DESIGN.md` understated; each run of a freeing commit copying every subtree's directories; a third copy of the key-to-`Freed` mapping. Recorded, not changed: a server from before S4U that writes after a current one leaves entries under no directory, and only `DESIGN.md` warns against it, where a head format old servers refuse would stop it; a store from before S4U reads the whole queue until its older entries are acknowledged, where a background backfill would converge it; a detach still walks every key root, 1.3 ms beside 20,000 keys, where an index of directories above key roots would skip most detaches. |
| Complete | Test | Simulator sweep after S4V | 0 of 100,000 seeds from 0 failed on the final tree. The swarm's consumer claims and lists under directories on up to 60% of its turns. |
| Complete | Test | Backends after S4V | `cargo test --workspace --features rocksdb` and clippy pass. `scripts/fdb`: 21 storage conformance tests and 55 API tests pass on FoundationDB, `small_keys_fit_a_transaction_as_they_are_charged` and `deep_batches_of_unlinks_commit_or_are_refused` among them. |
| Complete | Gate | libch's 10,000-tenant demo against S4S-S4V | `demo/run wide` against a server built at 3f4ff2d (10,000 tenants and 20,000 keys on one SQLite store, 20,000 rows a second for 1,000 s, 16 operations in flight) ended exact: 20,000,000 rows, 195,526 inserts, 373,022 part directories removed and none left. Inserts held at 111 to 128 a second beside 221 to 263 part directories removed a second, where be669f1 gave 13 to 26 beside 26 to 50. The last housekeeping pass, whose claims under tenant roots ran past 120 s on be669f1, reached 6,477 tenants in 2,720 s. `demo/run gate` (1,000 tenants, 100,000 rows a second) ended exact at 142 inserts a second against 149, removed 233 to 300 part directories a second all through ingest, and its free queue had caught up when ingest ended, where it trailed by 611 s. At 10,000 tenants the last pass ran at 86 to 96 part directories a second with the server at one core, and `freed_through` trailed it: right after the pass, `ListFreed` under 17 of 100 tenants' roots had yet to reach the version read within 30 s. A second run, beside four busy cores, ended exact with the pass at 72 part directories a second for 3,520 s, and the last of 100 tenants' listings caught up 234 s after it: S4W. |
| Complete | Test | A profile of libch's last housekeeping pass | A server at 3f4ff2d that samples its own stacks (`pprof`, 199 Hz) under libch's demo of 10,000 tenants. In the last housekeeping pass the server used 1.01 cores, and 80.5% of its samples sat in `revoke_orphans`, 67.0 points of them under `read_ahead`: each housekeeping reached a tenant the server had last seen minutes before, so its batch waited on rounds of reads, and every round ran the batches queued behind it, each of which followed all 10,000 key roots again. Freeing commits took 7.6% and SQLite 4.1%. During ingest the search took 11.0% of 0.62 cores. `perf` is closed to users on that machine (`perf_event_paranoid` 4), so the sampler ran in the server. |
| Complete | Work | S4W: The cover | The writer keeps the directories that hold or lie above a key's root (`Cache::cover`), and a detach of directories outside it looks at no key (`exec.rs` `revoke_orphans`). A writer's first detach searches as before, and the directories its search passes become the cover. A mint adds its root and the directories above it (`cover_from`), a rename that moves a directory of the cover adds those above its new place (`cover_move`), a freed directory leaves, and a batch sees what uncommitted batches cover (`Overlay`, `Delta::covered`). A batch run ahead of its turn leaves its search out (`Input::ahead`). `keys::{a_detach_outside_every_key_root_searches_for_no_keys, a_detach_takes_a_key_minted_since_the_search, a_detach_takes_a_key_whose_root_moved_beneath_it, a_batch_that_moves_a_root_and_detaches_what_it_moved_under_revokes_the_key, a_detach_takes_a_key_an_uncommitted_batch_brought_beneath_it, a_key_minted_beside_the_first_search_joins_its_cover, the_cover_drops_freed_directories_and_starts_over_with_its_writer, a_batch_run_ahead_leaves_out_its_search_for_keys}`; 16 planted bugs, and M"a detach leaves keys rooted inside it working" rewritten. On the Linux desktop a commit that detaches 50 directories beside 20,000 keys went from 1.32 ms to 0.21 ms, and beside 100,000 keys from 6.22 ms to 0.21 ms, the same as beside none; a commit that detaches a key's root still follows every root, 1.10 ms beside 20,000 keys and 5.99 ms beside 100,000 (`BENCHMARKS.md` "Detaching beside many keys"). |
| Complete | Test | Simulator sweep after S4W | 0 of 100,000 seeds from 0 failed on the final tree. P8 checks that each commit revokes exactly the keys whose roots it removed. |
| Complete | Test | Backends after S4W | `cargo test --workspace --features rocksdb` (567 tests) and clippy pass. `scripts/fdb`: 21 storage conformance tests and 55 API tests pass on FoundationDB. |
| Complete | Test | Planted bugs after S4W | Each of the 272 went into a copy of the final tree and met the core's and the simulator's tests in a debug build, then 300 seeds, then every other workspace test: all caught, 208 by the core's and the simulator's tests, 2 by seeds and 62 by the others. The same pass at 3f4ff2d missed M"a writer that starts over keeps the lease deletions it queued", and so did be669f1: its scenario renewed the lease before the writer's next commit, and the renewal replaced the queued deletion. `leases::a_writer_that_starts_over_keeps_the_leases_it_loads` now commits first and finds the lease in a copy of the store. Twelve of the 62 named `cli::fsck_reads_a_sqlite_store_directly`, which fails beside other tests on a loaded machine. Run again with every failing test named, ten fail a test of their own and M"a reply stops short of its trailers" hangs its callers; M"SQLite's WAL never goes back to its start" passes a debug build and falls to the SQLite tests under `scripts/mutants --only`, which builds in release. `scripts/mutants` over all 272 takes about nine hours on this machine and has yet to run on this tree. |
| Complete | Gate | libch's 10,000-tenant demo against S4W | `demo/run wide` against a server built at 1191cde ended exact in 3,091 s, against 4,809 s at 3f4ff2d, and libch's suite passes (275 tests). The last housekeeping pass removed 262 to 271 part directories a second, 6.8 tenants a second, where 3f4ff2d removed 94 to 98 beside the same 10,000 keys. Inserts beside housekeeping ran at 125 to 147 a second with 250 to 310 directories removed, up from 111 to 128 with 221 to 263. The server still used 1.11 to 1.13 cores through the pass, and freeing trailed it: the last of 100 tenants' `ListFreed` caught up 411 s after the pass, so freeing drained 180 to 200 directories a second while housekeeping detached 267. |
| Complete | Test | A profile of libch's last housekeeping pass at 1191cde | The sampling build at 1191cde under libch's 10,000-tenant demo, 16 housekeeps in flight. The pass removed 494 part directories a second with freeing level, where 3f4ff2d removed 82 in the same scenario. `revoke_orphans` took under 0.3% of samples in every phase. Of the pass's 0.96 sampled cores the writer's task took 55.5%: freeing commits 39.8% (unlinking files 19.8, finding the records a directory still lacks 11.9, listing 5.2), read-ahead 5.3%, preparing batches 0.8%. SQLite took 22.3%: commits 13.0, scans 5.9, point reads 3.8. Freeing is now the writer's largest cost: about 0.38 cores for 494 directories a second. |
| Complete | Test | The same pass with 32 housekeeps in flight | libch's build of 1191cde removed 242 part directories a second, half the rate at 16 in flight, with each housekeep 4.7 times slower. The server used 1.20 to 1.24 cores through the pass. `ListFreed` trailed by 300 s when the pass ended, and the server used 1.02 to 1.04 cores while freeing caught up with nothing else to do. |
| Complete | Test | A housekeeping pass over flat parts against a server that counts its queue's time | A load generator against 1191cde with counters, SQLite on the drive: 10,000 tenants, each with a key and 19 part directories of 20 files; a housekeep lists the table, removes 17 parts one commit each, then claims and acknowledges. At 16 in flight the pass removed 1,274 directories a second with the server at 0.81 to 0.89 cores; at 32, 1,672 a second at 0.85 to 1.11 cores with up to 14,228 subtrees waiting. Freeing was level a second after each pass. A freeing commit of 1,000 inodes held the queue's front 7 to 10 ms over two or three rounds of reads, 24 to 37 commits a second, 21% to 37% of the queue's time; a storage commit was in flight 63% to 77% of the time. So with flat parts more housekeeps in flight go faster and a backlog costs little. A `ListFreed` under a tenant's root scans the subtrees waiting: 0.02 ms with 10,000, 0.22 ms with 50,000, 0.45 ms with 100,000. |
| Complete | Test | What halves libch's pass when freeing trails | `tests/examples/housekeep.rs` gives the store libch's shape: two tables a tenant, parts of 12 inodes and of 25 with a directory `by_kind.proj` inside, eight parts and their claim files removed in one commit, a lease held through each housekeep, and rounds of `ListFreed`, claim and acknowledgement. Against 1191cde with counters and 10,000 tenants it matches both of libch's states. At 16 in flight: 573 part directories a second, server 1.25 to 1.29 cores, freeing level (libch: 494, 1.33 to 1.40). At 32: 307 a second, 1.11 to 1.16 cores, freeing level 288 s after the pass and 0.96 to 0.99 cores while it drains alone (libch: 242, 1.20 to 1.24, 300 s, 1.02 to 1.04). The cause is the directory inside a part. A freeing commit runs again after each round of reads, and a part that had its own records still waited for every earlier part's reads before it asked for the listing of the directory inside it, so such parts advanced one at a time, two rounds each: 40 runs for each freeing commit while level, holding the queue's front 37 ms, and 53 runs once every commit is full, holding it 220 ms for 206 ms of CPU, four commits and 4,100 inodes a second. Level, housekeeping detached about as many inodes as that pace frees; at 32 in flight it detached more, every commit became a full one, and the batches waited behind them. |
| Complete | Work | S4X: Shared rounds for the directories inside subtrees, and `freed_through` by lookup | A directory being freed halts only for the records it lacks itself (`exec.rs` `prefetch`), so one that has its records goes on to the directories inside it while earlier subtrees wait, and the directories inside every subtree of a commit ask for their records in the same rounds: forty cold subtrees that each hold a directory free in 5 rounds of reads where they took 83 (`ops::cold_subtrees_with_directories_inside_share_their_rounds`; M"a subtree that has its records waits for the reads of those before it"). The writer counts the detached subtrees waiting under each directory by the version that detached them (`writer.rs` `Detached`), so a listing's `freed_through` takes one lookup where it scanned every subtree waiting, 0.45 ms a call with 100,000 (`leases::a_listing_under_a_root_waits_for_the_subtrees_detached_beneath_it`; four planted bugs, and M"a listing reports freeing done past a detached subtree" rewritten). |
| Complete | Test | The housekeeping pass after S4X | `tests/examples/housekeep.rs`, 10,000 tenants, against the final tree with counters (`BENCHMARKS.md` "A housekeeping pass over tenants' tables"). At 16 in flight the pass removed 1,404 part directories a second where 1191cde removed 573; at 32 in flight 2,639 where it removed 307. A freeing commit takes 2 to 4 runs and holds the queue's front 8 to 12 ms, where it took 40 to 53 runs and 37 to 220 ms. Freeing was level 8 s and 46 s after the passes, where it trailed the pass at 32 in flight by 288 s. The listings' scan of waiting subtrees, 15% to 42% of the writer's time once the first cost was gone, takes none. Freeing still trails a pass that detaches more inodes than it frees: one freeing commit of 1,000 inodes runs at a time, 18 to 25 a second beside that pass and 38 a second alone. |
| Complete | Test | Simulator sweep after S4X | 0 of 100,000 seeds from 0 failed on the final tree. |
| Complete | Test | Backends after S4X | `cargo test --workspace --features rocksdb` (569 tests) and clippy pass. |
| Complete | Test | Planted bugs after S4X and S4Y | Each of the 279 went into a copy of the tree and met the core's and the simulator's tests, then 300 seeds, then every other test, in debug builds. All are caught: 213 by the core's and the simulator's tests, 2 by seeds and 64 by the other tests, each by a test aimed at it. The first pass missed M"freeing reads a directory's own record in a round of its own": since subtrees go on past the reads of those before them, that bug costs a commit one more round where it cost one for each subtree, and the tests allowed a round of slack. `ops::{cold_subtrees_ask_for_their_records_in_the_same_rounds, cold_subtrees_with_directories_inside_share_their_rounds}` now hold the counts, three rounds and five, and catch it. CI's FoundationDB job passes on eeca4a0. |
| Complete | Gate | libch's 10,000-tenant demo against S4X | libch's suite passes against 70531bf (275 tests), and its threshold-2 scenario (10,000 tenants, 8,000,000 rows over 400 s) ended exact on the counter build of 70531bf at both widths. At 16 housekeeps in flight the last pass took 160 s where 1191cde took 269 s: 807 part directories a second against 494, the server at 1.47 to 1.63 cores, and freeing level, with under 100 subtrees waiting and 20 to 26 freeing commits a second of 600 to 680 inodes, each 4.7 runs and 13 ms at the queue's front. At 32 in flight the pass took 121 s where 1191cde took 679 s: 1,371 a second against 242, the server at 1.89 to 1.99 cores, and `ListFreed` at most 30 s behind where it trailed by 300 s. There the pass detached about 25,000 inodes a second and full freeing commits freed 17,400, 17 to 18 commits a second of 3.2 runs and 22 ms at the front, so up to 51,000 subtrees waited; they drained at 29 commits a second once the pass ended. A listing's `freed_through` lookup took under 0.1 ms of each second of the writer's time, and `revoke_orphans` 0.1% of the pass's samples. On a quiet machine `demo/run wide` and `demo/run gate` ended exact against eeca4a0. `wide` took 1,976 s against 3,091 s on 1191cde and 4,809 s on 3f4ff2d: its last pass 256.1 s against 1,002.0 s, 194 inserts a second against 187, and `ListFreed` level for 90 of 100 checked tenants within 31 s and for all by 54 s, against 411 s. `gate` ran 148 inserts a second against 142 on 3f4ff2d, with its last pass in 49.8 s and the free queue level at the end. Freeing still trails `wide`'s last pass, by 54 s here and by 81 s and 86 s in two later runs, since one freeing commit of 1,000 inodes runs at a time. |
| Complete | Test | Where lionturtle's lead over RocksDB goes | On a Latitude.sh `f4.metal.medium` (Samsung PM9A3 drive, Linux 6.8) a probe timed each phase of every group commit in both backends, and each rotation, zero fill, checkpoint stage and memtable drop inside lionturtle 0.5.3. Both engines do the same work for a group: one durable log write and one thread's memtable inserts. At 64 clients a group of 32 puts carries 257 writes and 13 KB; lionturtle commits it in 205 to 250 us at the median (log write 46 to 50, inserts 115 to 145) and RocksDB in 270 to 280 (inserts 160 to 175), and one client's commit takes 52 us against 67. The engine's task bounds throughput: it is busy 76% to 80% of the time while a commit is in flight 52% to 58% of it, and in 30-second runs the memory backend, whose commits take microseconds, reaches 83,000 to 87,000 puts a second against lionturtle's 75,000 to 76,000. Two costs inside lionturtle take the rest of its lead. Its memtable is millions of small heap allocations that the checkpoint frees at once, 480 ms a memtable; mimalloc then returns the memory to the kernel on the committing thread, where `perf` shows `madvise` splitting huge pages for 4 to 40 ms, and the next memtable faults it back at 3.4 to 5.8 page faults a commit. Over two minutes of puts at 64 clients lionturtle reached 67,001 a second against RocksDB's 68,324; with `MIMALLOC_PURGE_DELAY=-1` it reached 74,109 against 68,905, its slowest commit 4.0 ms against 27.0 ms; a 30-second run then peaks at 11.0 GB of memory against 10.3. A 10-second delay recovered a third of that, and turning huge pages off alone none. On a new store, lionturtle zero-fills its log as it goes: the first rotation holds the writer 6 to 9 ms, and a log write that overlaps a 16 MiB fill takes 219 us at the median against 46. Those are the slowest commit and the log write's p99 of a 5-second run; RocksDB's backend writes its WAL files as the store opens. The lionturtle session has both findings. |
| Complete | Work | S4Y: Kept memory and copied values | `keep_memory`, on by default, has the server tell mimalloc to keep freed memory, before the runtime starts its threads (`server/lib::keep_freed_memory`; `server/lib::the_server_keeps_freed_memory`, `server/config::defaults_match_the_design`; M"the server returns freed memory to the kernel"). A put's value is copied out of its request's buffer as the request converts (`server/convert::a_puts_value_leaves_its_requests_buffer`; M"a cached value holds its request's buffer"): a profile of the writer's task found each request's buffer coming from a fresh page, because the cache kept each value as a slice that held its 8 KiB buffer, about 7 GiB at the default budget for values. The benchmarks set the allocator as the server does. |
| Complete | Test | Backends after S4Y | `cargo test --workspace --features rocksdb` (571 tests) and clippy pass. |
| Complete | Test | Sustained puts after S4Y | On a second `f4.metal.medium`, two minutes of puts at 64 clients on eeca4a0 and on this tree, each backend in its own process (`BENCHMARKS.md`, "Sustained puts"). lionturtle went from 65,947 puts a second to 72,148 and from 10.3 GiB at the peak to 5.5; RocksDB from 67,945 to 69,504 and from 10.3 GiB to 3.7; SQLite from 29,756 to 30,072 and from 8.9 GiB to 2.2; memory from 72,927 to 74,702 and from 21.9 GiB to 15.6. In 30-second runs there, three lionturtle changes were tried through a patched copy: a write that takes its ops by value cut the mean commit from 227 to 208 us; inserts run on other threads beside the log's write cut it to 148 us while the rate fell 14%, the writer's task slowed by the pool beside it; and the BTree memtable, checkpoint distances of 8 and 128, two merge threads and no compression stayed within noise. The lionturtle session has the first two. |
| Complete | Work | S4Z: lionturtle 0.6.0, and borrowed writes | The dependency moves to lionturtle 0.6.0, which the lionturtle session cut from the probe's findings (danthegoodman1/lionturtle#25): a memtable's memory is the store's own and passes to the next memtable, each log segment is written whole before it takes writes, and a write copies what it keeps. The backend lays a group's keys in one buffer and passes each write as a borrowed key and value (`storage-lionturtle` `Batch`), three allocations a commit where it made about 514. Three of the backend's planted bugs follow the new code: M"a commit on lionturtle answers before it is durable", M"a range on lionturtle keeps what the group set before it" and M"a range on lionturtle keeps what the store holds". |
| Complete | Test | Backends after S4Z | `cargo test --workspace --features rocksdb` (571 tests) and clippy pass. `scripts/mutants --lionturtle`: all 11 caught. |
| Complete | Gate | Metal benchmarks after S4Y and S4Z | One sitting of about three hours on a Latitude.sh `f4.metal.medium`: `scripts/bench/run`, two more passes of "Operations" for its medians, six alternating passes of RocksDB and lionturtle, 05703a0, failover, path resolution and the two-minute puts, with each backend in its own process. lionturtle won every alternating pass on puts and renames, by 10% and 15% at 64 clients and by 11% and 13% at one. Its commit takes 178 to 182 us at the median against RocksDB's 264 to 266, and 357 to 363 us at p99.9 against 644 to 889; RocksDB keeps the lower p99 at 64 clients, 1.06 ms against 1.15 ms on puts, which the probe places on the writer's side of a group's cycle. Two minutes of puts run at 75,581 a second against RocksDB's 68,976, where eeca4a0 ran 65,947 against 67,945. A thread of the store's own for commits cut lionturtle's mean commit from 175 to 180 us to 154 to 160 and one client's put by 2% to 4%, and left the rate at 64 clients where it was, so commits stay on the blocking pool. Controls after the sitting stayed within 3% of its start on stats and within 5% on puts. `README.md` and its three charts, drawn from `docs/images/charts.html`, carry the sitting's figures. |
| Complete | Work | S4AA: A build that keeps SQLite's `fdatasync` | libch found BigHouse's server syncing with `fsync`. BigHouse builds its pinned InodeDB with `--manifest-path` from its own root, and cargo reads `.cargo/config.toml`, which carries `-DHAVE_FDATASYNC=1` for SQLite, only when it runs inside the repository. Counted with `strace` on eeca4a0 over a 60-tenant libch setup, that build made 1,166 `fsync` calls and no `fdatasync`, where a build inside the checkout made 1,309 `fdatasync` and one `fsync`. On one libch commit, each run alone on the machine, the `fsync` build answered 135 inserts a second in the 1,000-tenant gate against 151, and took 830.5 s to set up 10,000 tenants against 573.8 s and 2,254 s for that whole run against 1,951 s; on tmpfs the two builds agree. `crates/storage-sqlite/build.rs` reads the same `LIBSQLITE3_FLAGS` and stops a build that lacks the flag, naming three ways to carry it (`sqlite/sync::{only_the_defined_flag_selects_fdatasync, this_build_syncs_with_fdatasync}`; M"a build without the flag keeps SQLite's fsync"). CI builds the crate from outside the repository, expects the refusal, and builds it again with `--config`. |
| Complete | Work | S4AB: lionturtle 0.9.0 | Kept values in the tree and retained the outer lock. The server at `f7ce02f` and the upgraded server each wrote a 64 KiB file to the same store. Each refused to open it while the other held it. Both read back both files byte for byte after restart and `idb fsck` found all 18 keys sound. All 20 lionturtle storage tests, 53 API tests and 5 backend unit tests passed. |
| Complete | Work | S4AC, requests queued during a burst | `engine::handle_burst` polls for queued work before draining the writer and takes at most 256 commands in total. `tests/examples/bursts.rs` on FoundationDB, three passes per build against `79ad264`, raised throughput for 16 independent requests from 2,614 to 4,630 batches/s and cut p99 from 8.803 to 5.991 ms (`BENCHMARKS.md`, “Bursts on FoundationDB”). `engine::tests::a_burst_takes_submissions_as_it_runs_up_to_its_limit` caught both planted bugs. All 585 workspace tests with RocksDB passed, along with clippy and the 21 storage and 56 API tests on FoundationDB. |
| Complete | Work | S4AD, nearby gets on FoundationDB | `Fdb::read_run` matches a bounded range page to increasing gets, finishing short pages with point reads in the same snapshot. Over three runs per build against `6aa4a3c`, `tests/examples/nearby.rs` measured 18.57× for consecutive inode gets, 4.46× for cold stats of 1,000 paths and 1.17× for batches of 1,000 cold creates. With 16 readers fetching 1,000 consecutive records each directly from storage, one gRPC writer went from 26 to 253 puts/s and its p99 from 88.250 to 7.184 ms (`BENCHMARKS.md`, “Nearby keys on FoundationDB”). `fdb::nearby_gets_match_only_their_keys_and_finish_the_run` covers gaps, large values, extra keys, duplicate reads and scans. Storage conformance caught both planted bugs. All 585 workspace tests with RocksDB passed, along with clippy and the 22 storage and 56 API tests on FoundationDB. |
| Complete | Work | S4AE, adjoining scans on FoundationDB | `Fdb::read_run` splits a single range page at the original scan boundaries and retries unfinished scans in parallel. Against `a8d50d5`, `nearby --links` measured 22.3× for back-pointer reads and 14% to 45% more files/s in cold write batches. With 16 concurrent storage readers, one gRPC writer went from 27 to 250 puts/s (`BENCHMARKS.md`, “Adjoining scans on FoundationDB”). `fdb::adjoining_scans_keep_their_boundaries_and_finish_short_pages` covers gaps, limits, empty scans, exclusive ends and a page split. All four planted bugs were caught. All 23 storage and 56 API tests on FoundationDB passed. |
| Complete | Work | S4AF, write-only groups on FoundationDB | `Fdb::trx_after` disables read-your-writes only on a group that already knows the head and declares a read conflict on it. Against `981615c`, cold replacements rose from 47,349 to 56,024 files/s and p99 fell from 27.174 to 23.380 ms (`BENCHMARKS.md`, “Write-only groups on FoundationDB”). `fdb::a_write_only_group_keeps_order_and_conflicts` checks order, conflicts and ordinary transactions. Storage conformance caught all nine selected mutants. All 585 workspace tests with RocksDB, 24 storage and 56 API tests on FoundationDB and clippy passed. |
| Complete | Work | S4AG, repeated hardlink edits | `Exec::prepare_links` reads the original names on the first edit. `Exec::edit_links` returns the working set for subsequent edits. Against `47e89c1`, `tests/examples/hardlinks.rs` on FoundationDB measured 6.91× for renaming 8,192 links to one file and 13.68× for adding 1,024 to a file with 16,384 extra names. With 2,048 names on separate files, rename throughput stayed within 1% (`BENCHMARKS.md`, “Hardlink batches on FoundationDB”). `ops::a_batch_keeps_the_first_and_last_names_of_each_file` checks back-pointers and routing after mixed edits, and `api::hard_links_count` checks names and link counts. API conformance caught both planted bugs. All 586 workspace tests with RocksDB, 24 storage and 56 API tests on FoundationDB and clippy passed. |
| Complete | Work | S4AH, FoundationDB log batches | `Fdb::read_log` asks for a 256 KiB page from the start for 256 or more entries. Against `5cdec6c`, `tests/examples/catchup.rs` measured 943,120 → 1,763,705 entries/s at 256 per call and p99 of 0.331 → 0.197 ms (`BENCHMARKS.md`, “Log batches on FoundationDB”). `fdb::a_log_batch_finishes_every_chunk_of_its_last_version` covers empty entries, both sides of the cutoff and a last version spanning pages. Storage conformance caught both planted bugs. All 586 workspace tests with RocksDB, 25 storage and 56 API tests on FoundationDB and clippy passed. |
| Complete | Work | S4AI, cold conditional writes | `Exec::check` collects predicate misses. `exec::execute` lets dependent ops ask for reads in the same round. Against `b44fe67` on FoundationDB, `tests/examples/puts.rs` measured 13.0× for 512 cold creates in a chain, 26.6× for replacements and 23.9× for one put checking 512 files. Independent cold creates fell 3% (`BENCHMARKS.md`, “Conditional writes on FoundationDB”). `ops::cold_puts_linked_by_applied_read_together`, `ops::cold_predicates_read_together_in_bounded_rounds`, `groups::queued_predicates_share_one_read_limit`, `api::cold_conditions_preserve_the_first_failure` and four planted bugs cover read rounds, the shared limit and skip order. All 593 workspace tests with RocksDB, 25 storage and 57 API tests on FoundationDB and clippy passed. |
| Complete | Work | S4AJ, versioned files | `Fdb` recognizes runs whose suffixes vary. `query::run` asks once for each missing record in key order. With 1,000 separately committed files per directory on FoundationDB, `tests/examples/versions.rs` measured 17.98× for direct value reads and 3.34× for gRPC listings with values against `159f8d8` (`BENCHMARKS.md`, “Files at different versions on FoundationDB”). `listings::a_listing_reads_each_inode_and_value_once_in_key_order`, `api::cold_pages_follow_edits`, `fdb::neighboring_keys_with_different_suffixes_match_the_exact_version` and two planted bugs cover hardlinks, ordering and exact keys. |
| Complete | Work | S4AK, cold directory pages | The server scans from the requested name for the page plus one entry. The cache joins the ranges it knows and charges them to the tree budget. With a 512 KiB cache and 32,768 files, `tests/examples/pages.rs` measured 114.8× for short gRPC listings alongside a writer and 1.91× for the writer on FoundationDB against `159f8d8`. With 4,096 files the writer stayed within 1% (`BENCHMARKS.md`, “Short listings on FoundationDB”). `listings::short_listings_read_one_page_and_reuse_only_covered_names`, `standby::a_standby_rechecks_the_gap_after_an_inflight_page_loses_names`, cache unit tests, API conformance and three planted bugs cover bounds, eviction, accounting and edits. `tests/examples/footprint.rs` measured 163 bytes held per disjoint range of one name against 229 charged. With both changes, 602 workspace tests with RocksDB, 26 storage and 58 API tests on FoundationDB and clippy passed. |
| Complete | Work | S4AL, shared batch conditions | On FoundationDB against `6292852`, `tests/examples/guards.rs` measured 17.10× for 2,048 creates under 2,048 stable version checks, 1.24× at 128 of each, and 0.97× at 2,048 without checks (`BENCHMARKS.md`, “Shared conditions on FoundationDB”). `keys::stable_batch_checks_read_each_input_version_once`, `ops::a_batch_rechecks_changed_paths_and_inodes_before_the_next_op`, `api::when_fences_the_batch` and three planted bugs check lookup counts and invalidation. |
| Complete | Work | S4AM, linked files | `View::backptrs` lends the ordered set and `delta::parents` visits each parent once. On FoundationDB against `6292852`, `tests/examples/aliases.rs` measured 5.33× for replacements and 22.83× for scoped handle stats of files with 2,048 extra names in one directory (`BENCHMARKS.md`, “Replacing linked files on FoundationDB”). `ops::replacing_a_linked_file_reaches_each_parent_once`, `delta::link_parents_are_distinct_and_complete` and a planted bug check files in multiple directories. |
| Complete | Work | S4AN, old values | `Fdb::read_run` uses the number of gets answered on the first page to split the remaining gets across one round of bounded pages. With one older value per file `tests/examples/versions.rs` measured 6.02× for direct reads and 2.16× for gRPC listings on FoundationDB against `2bcbcbb` (`BENCHMARKS.md`, “Old values on FoundationDB”). `fdb::short_follow_up_pages_keep_order_and_finish_every_get` and two planted bugs check ordering and fallback. |
| Complete | Work | S4AO, interleaved files | The range matcher tolerates small forward steps. With writes alternating between two directories, `tests/examples/versions.rs` measured 11.09× for direct reads and 2.79× for gRPC listings against the change for old values alone (`BENCHMARKS.md`, “Interleaved directories on FoundationDB”). `fdb::interleaved_gets_skip_other_files_and_stop_at_a_reversal` and a planted bug check the direction of the run. |
| Complete | Work | S4AP, cold bursts | `Writer::drain` collects other queued misses when dispatching a batch read. Against the prior scheduling, `tests/examples/bursts.rs` measured 354 → 631 puts/s in pairs on FoundationDB and first-response p50 of 2.859 → 2.845 ms. Sixteen cold puts still took two commits over gRPC (`BENCHMARKS.md`, “Cold bursts on FoundationDB”). `groups::cold_names_in_one_burst_share_the_first_read_and_commit`, `groups::queued_predicates_share_one_read_limit` and a planted bug check the shared first read, commit and limit. With S4AL through S4AP, 607 workspace tests with RocksDB, 28 storage tests and 58 API tests on FoundationDB and clippy passed. |
| Complete | Test | S4AQ, pending request reads | At `e94a8de`, seeds `16810404575340057643` and `16810404575340070610` both committed a request twice within the lifetime of its new record. A group deleted an expired record while its read was waiting for dispatch. The cached miss survived a fresh commit. `Writer::take_expired` now protects these reads along with those in flight. Both seeds and `groups::expiry_spares_a_request_read_waiting_for_dispatch` pass and all three catch the planted bug. |
| Complete | Gate | v0.3.0 benchmarks after S4AQ | One EC2 `i7i.8xlarge` with local NVMe and eleven FoundationDB processes. `BENCHMARKS.md` records three passes of `ops` on all five backends at `bbedae9`, group commit, expiry and five failovers per lease. On the same instance against `79ad264`, FoundationDB rose from 19,930 to 22,885 puts/s at 64 clients and p99 fell from 3.554 to 3.101 ms. In bursts of 16 commits the first reply's p50 rose from 0.790 to 0.927 ms. With 2,048 shared version checks, 2,048 puts ran at 62,321 files/s against 2,772. The README tables and both themes of all three charts use the new results. |
| Complete | Work | S4AR, lionturtle 0.9.1 | Reopened stores written by InodeDB `3356607` (lionturtle 0.9.0) and `f7ce02f` (0.6.0). After the upgraded server committed a 64 KiB file and a hard link, it was killed without shutdown. Both older servers recovered their respective stores, read the values byte for byte, overwrote the linked file and renamed the original. The upgraded server read the changes on reopening. At each step the other server was locked out and `idb fsck` passed. |

## Phase S5: Releases

Goal:
libch, BigHouse and other Rust programs depend on InodeDB's client by version from crates.io, and each merge to `main` releases it.

Scope:
- S5A `inodedb-client`, `inodedb-core`, `inodedb-proto` and `inodedb-transport` packaged under Apache-2.0, building from their packages without `protoc`.
- S5B `bump.yml` and `release.yml` as lionturtle runs them: a version escalated until `cargo-semver-checks` accepts it, published over Trusted Publishing.
- S5C `main` under a ruleset, the release commit pushed past it with a deploy key, and outside contributors' workflows held for approval.

Out of scope:
- Publishing the server, CLI, backends or simulator.

Completion gate:
The four crates are on crates.io, and a merge to `main` publishes the next version through Trusted Publishing.

Testing plan:
- `cargo package` of the four crates in CI; the first release by hand; the Auto Release run of the next merge.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Complete | Work | S5A: Packaged crates | The four crates take the workspace's version, license and repository, and the workspace names a version for each beside its path. `crates/proto` holds its generated code in `src/inodedb.v1.rs` in place of a build script, so a consumer needs no `protoc`; `proto/tests/generated.rs::the_checked_in_code_matches_the_proto_file` regenerates it with `protoc`, rewrites the file when it differs and fails, and failed on a file with a line appended. `cargo package` of the four builds each from its package against the others' packages, and CI runs it. |
| Complete | Work | S5B: Release workflows | `.github/workflows/{bump,release}.yml` and `RELEASING.md`, from lionturtle's: the four crates release together at one version, the bump rewrites the workspace's version and the four requirements on it and stops unless it finds all five, `cargo-semver-checks` runs over the four, and `release.yml` publishes each crate crates.io lacks at that version. |
| Complete | Gate | First release and Trusted Publishing | 0.1.0 of the four crates went to crates.io by hand from 718d394 on 2026-11-14, tagged `v0.1.0`, and each crate lists `release.yml` and `bump.yml` as Trusted Publishers, added through crates.io's API. A crate outside the repository builds against `inodedb-client` 0.1 from crates.io. Merging #12 started Auto Release run 43620753322: `cargo-semver-checks` accepted a patch over the four crates, the bot committed `chore(release): v0.1.1` (7a9f562) and tagged it, and `release.yml` published 0.1.1 of each, which crates.io records as published by that run over Trusted Publishing. |
| Complete | Work | S5C: Protected main | The `main` ruleset blocks deletion and force pushes and takes changes only through merged or squashed pull requests whose `test`, `foundationdb` and `simulate` checks pass; deploy keys alone bypass it, since GitHub refuses the Actions app as a bypass actor on a user's repository. `bump.yml` checks out with the `RELEASE_DEPLOY_KEY` deploy key and pushes the release commit and tag over SSH; the tag push starts `release.yml`, which publishes and creates the GitHub release, so each crate needs only the `release.yml` publisher. A probe ruleset over a scratch branch refused a push with the owner's credentials and took the deploy key's, and the `main` ruleset refused a direct push to `main`. Pull requests from outside collaborators wait for approval before their workflows run (`fork-pr-contributor-approval`: `all_external_contributors`). |
| Complete | Test | A release through the ruleset | Merging #15 started Auto Release run 43662634615, which pushed `chore(release): v0.1.2` (c30603a) and its tag to the protected `main` with the deploy key. The tag push started `release.yml` run 43662998993, which published 0.1.2 of the four crates, recorded by crates.io as that run's over Trusted Publishing, and created the `v0.1.2` release. The Auto Release run on c30603a skipped it as a release commit. Each crate then dropped its `bump.yml` publisher, leaving `release.yml`. |

## Phase 8: ClickHouse Metadata Type

Goal:
A ClickHouse object-storage disk with `metadata_type` `inodedb` runs MergeTree with one writer and read replicas. This work lives in a ClickHouse checkout, and this plan tracks it.

Scope:
- 8A A C++ bridge to the Rust client and its cache, built in ClickHouse's Rust workspace.
- 8B `IMetadataStorage` and `IMetadataTransaction` over InodeDB, registered as `inodedb`, reading endpoint and key from the disk's config.
- 8C `tmp_*` directories staged locally and sent as one `all_or_nothing` batch at their rename.
- 8D The owner fence as a `when` on an owner file's version.
- 8E Replicas: snapshots, `refresh` through `wait_for`, removed parts reported by the changefeed.
- 8F Blob removal through `ClaimFreed` and `AckFreed`.
- 8G Small files stored inline, which needs a change to the disk's write path.
- 8H An orphan sweep when a writer starts: once it has bumped the owner fence, it deletes the blobs uploaded before the bump that neither a snapshot of the tree nor a `ListFreed` listing names, under a prefix only the fenced writer uploads to.

Out of scope:
- Changes to MergeTree's refresh beyond what 8E needs.

Completion gate:
ClickHouse's stateless tests pass with tables on the disk, and a server killed mid-insert and mid-merge starts with consistent parts.

Testing plan:
- Stateless tests on the disk; kill tests mid-insert and mid-merge; a replica that sees new and dropped parts within one refresh.

Status ledger:

| Status | Type | Item | Evidence / Gap |
| --- | --- | --- | --- |
| Incomplete | Work | 8A: C++ bridge | Missing: bridge crate and a ClickHouse build. |
| Incomplete | Work | 8B: Metadata storage and transaction | Missing: classes and registration. |
| Incomplete | Work | 8C: Staged parts | Missing: staging layer and an insert test. |
| Incomplete | Work | 8D: Owner fence | Missing: a test that a fenced writer applies nothing. |
| Incomplete | Work | 8E: Replicas | Missing: a replica test with dropped parts. |
| Incomplete | Work | 8F: Blob removal | Missing: a test that blobs go only after acknowledgment. |
| Incomplete | Work | 8G: Inline small files | Missing: write-path change and a cold-load test. |
| Incomplete | Work | 8H: Orphan sweep | InodeDB side complete (6H). Missing: the sweep in the disk, and a crash test whose leftover objects equal the set the metadata names. |
| Incomplete | Gate | Stateless tests and kill tests | Missing: test run results. |
