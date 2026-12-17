# InodeDB

[![CI](https://github.com/danthegoodman1/inodedb/actions/workflows/ci.yml/badge.svg)](https://github.com/danthegoodman1/inodedb/actions/workflows/ci.yml)

InodeDB is a transactional metadata database whose keyspace is a tree of inodes, so renaming a directory rewrites one entry however much lies beneath it. It is built for systems that keep their data in object storage and commit by renaming directories, such as a ClickHouse object-storage disk, with InodeDB holding the file tree and S3 the blobs. Clients speak gRPC to a Rust server. One server writes at a time, keeping its records in SQLite, RocksDB, [lionturtle](https://github.com/danthegoodman1/lionturtle) or FoundationDB behind one storage trait.

The writer serves warm reads from memory. On an EC2 `i7i.8xlarge`, 64 clients read 471,000 to 478,000 files a second depending on the backend. A single client waited 24 µs at the median. With all stores on the same local NVMe drive, 64 clients created 77,000 files a second on lionturtle, 65,000 on RocksDB, 38,000 on SQLite and 23,000 on FoundationDB. [BENCHMARKS.md](BENCHMARKS.md) has the measurements and commands to reproduce them. [DESIGN.md](DESIGN.md) describes how InodeDB works.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/ops-dark.png">
  <img src="docs/images/ops-light.png" alt="Operations per second through gRPC with 64 clients on an EC2 i7i.8xlarge and one local NVMe drive. Values for memory, SQLite, RocksDB, lionturtle and FoundationDB, in that order. Stat by path 474,716, 469,525, 470,262, 472,606 and 479,336. Read a 100-byte value 474,913, 472,389, 471,559, 470,980 and 478,257. List 100 entries 184,972, 186,270, 184,856, 186,922 and 188,583. Put a new 100-byte file 74,043, 37,913, 65,449, 77,223 and 22,885. Rename a file 80,018, 41,476, 68,855, 80,258 and 23,529. Nine stats for each put 329,621, 265,445, 307,130, 307,551 and 172,528.">
</picture>

**Status: experimental.** InodeDB passes its storage and API conformance suites on memory, SQLite, RocksDB, lionturtle and FoundationDB, a 100,000-seed simulation sweep, and a run of 279 planted bugs, and has run in tests and benchmarks only. The ClickHouse integration is unbuilt.

## Features

**O(1) directory rename.** Directories map names to inodes, and an inode knows its parent, so a rename moves one entry. Paths resolve through the cache one directory at a time: a six-level path takes under 200 ns.

**Atomic batches with conditions.** A batch holds POSIX-style ops: `Mkdir`, `Put`, `Link`, `Unlink`, `Rmdir`, `RemoveAll`, `Rename` with `Replace`, `NoReplace` or `Exchange`, and `SetAttr`. Each op can carry a condition on a path's existence, kind, emptiness or version, or on whether an earlier op applied. A `when` condition fences the whole batch, and `all_or_nothing` applies every op or none. Renames follow `rename(2)`, down to Linux's error order, and a differential test checks them against a real filesystem.

**Exactly-once retries.** Each batch carries a request id, and a retry gets the first answer, across timeouts, lost responses and writer takeovers.

**Coherent caches.** The writer's cache holds every committed batch. Standbys and clients keep their own caches current from the changefeed, and a client's `snapshot()` reads one version until it drops, so most reads cost no round trip.

**A changefeed of any subtree.** `Watch` streams a directory's changes from any retained version. A rename is two entry effects, however much it moves.

**Subtree keys.** Each key acts as a chroot onto one directory, and its root follows that directory through renames. Removing the directory revokes the key and every key minted from it. Handles to inodes carry a MAC, so a handle works only with the key it was issued to.

**Safe freeing.** A freed file's bytes, and whatever they name outside InodeDB, outlive every reader that might still use them. Readers hold leases, and a consumer claims freed files once no lease can reach them, deletes their blobs, and acknowledges them.

**Group commit and fenced failover.** One storage transaction is in flight at a time, and the batches that arrive meanwhile commit together in the next. On FoundationDB, standbys follow the log and take over once the writer's lease lapses, or at once when it stops cleanly, keeping their caches warm. Every commit expects the head record its writer last wrote, so an old writer can never commit after its successor.

**Reads with no hop.** A read the cache holds answers on the request's own task, under a shared lock on the writer, so reads scale with the server's threads. `crates/transport` drives HTTP/2 directly: a reply's headers and data leave in one write, and a request whose answer is ready needs no task of its own.

**Commits that overwrite.** SQLite, RocksDB and lionturtle write their log files when a store opens, so a durable commit can overwrite a block without committing the file system's journal. On the EC2 instance below, syncing a 4 KiB overwrite took 15 µs at the median. One client's put on lionturtle took 77 µs.

**A warm start.** A starting writer or standby reads the tree into its cache while it serves, directories first and up to its budget. During preload, 16 clients could stat 218,000 to 284,000 files a second.

**Checked by deterministic simulation.** Each seed runs random batches from several clients through writer crashes, storage faults and stalls, network loss and reordering, drifting clocks, and standby takeovers, and checks every answer against a naive path model. A failing seed replays exactly, and each of the 302 planted bugs in the default suite must be caught by some test.

## Performance

We measured [v0.3.0](BENCHMARKS.md#reproducing-the-v030-run) on one EC2 `i7i.8xlarge` (16-core Xeon Platinum 8559C, 32 vCPUs, 247 GiB of usable RAM). Each backend ran in its own process. All stores used one local NVMe drive with XFS. FoundationDB 7.3.79 ran one process per role with single replication and the `ssd-2` engine.

The operations benchmark used 8 server threads and 8 client threads, with one gRPC connection per client. The tree held 10,000 files of 100 bytes and a separate directory of 100 files for listings. The throughput and latency tables report the median of three passes.

Throughput in operations per second at 64 clients with a warm cache

| Operation | memory | SQLite | RocksDB | lionturtle | FoundationDB |
|---|--:|--:|--:|--:|--:|
| Stat | 474,716 | 469,525 | 470,262 | 472,606 | 479,336 |
| Read a 100-byte value | 474,913 | 472,389 | 471,559 | 470,980 | 478,257 |
| List 100 entries | 184,972 | 186,270 | 184,856 | 186,922 | 188,583 |
| Put a new 100-byte file | 74,043 | 37,913 | 65,449 | 77,223 | 22,885 |
| Rename a file | 80,018 | 41,476 | 68,855 | 80,258 | 23,529 |
| Nine stats for each put | 329,621 | 265,445 | 307,130 | 307,551 | 172,528 |

Latency for one client at p50 and 64 clients at p99

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/latency-dark.png">
  <img src="docs/images/latency-light.png" alt="Latency on an EC2 i7i.8xlarge with one local NVMe drive. Values for memory, SQLite, RocksDB, lionturtle and FoundationDB, in that order. One client, p50 for reads in ms. Stat 0.024, 0.024, 0.025, 0.024 and 0.024. Read 0.024, 0.024, 0.024, 0.024 and 0.024. List 0.067, 0.065, 0.066, 0.065 and 0.065. 64 clients, p99 for reads in ms. Stat 0.224, 0.228, 0.228, 0.226 and 0.224. Read 0.222, 0.225, 0.226, 0.225 and 0.222. List 0.674, 0.671, 0.677, 0.669 and 0.661. One client, p50 for writes in ms. Put 0.048, 0.132, 0.085, 0.077 and 1.004. Rename 0.046, 0.123, 0.082, 0.076 and 1.003. 64 clients, p99 for writes in ms. Put 1.224, 2.442, 1.286, 1.088 and 3.101. Rename 1.076, 2.065, 1.131, 1.090 and 2.944.">
</picture>

Median latency for one client in milliseconds

| Operation | memory | SQLite | RocksDB | lionturtle | FoundationDB |
|---|--:|--:|--:|--:|--:|
| Stat | 0.024 | 0.024 | 0.025 | 0.024 | 0.024 |
| Read a 100-byte value | 0.024 | 0.024 | 0.024 | 0.024 | 0.024 |
| List 100 entries | 0.067 | 0.065 | 0.066 | 0.065 | 0.065 |
| Put a new 100-byte file | 0.048 | 0.132 | 0.085 | 0.077 | 1.004 |
| Rename a file | 0.046 | 0.123 | 0.082 | 0.076 | 1.003 |

The writer answers cached reads without contacting storage. A put checks that the name is free and waits for a durable commit. At 64 clients, lionturtle handled the most puts on this machine, with p99 of 1.088 ms. FoundationDB took about 1 ms for a single client, close to its commit proxy's default batching window.

In a [same-host comparison](BENCHMARKS.md#foundationdb-across-releases) on FoundationDB, 64 clients handled 19,930 puts a second on v0.2.1 and 22,885 on v0.3.0. Their p99 fell from 3.554 to 3.101 ms. One client's median stayed at 1.004 ms. The largest gain came from reusing version checks within a batch. With 2,048 new files under 2,048 shared checks, throughput rose from 2,772 to 62,321 files a second.

Every batch leaves a request record. Once records reach their lifetime, the writer deletes expired records as it commits new ones. The [expiry benchmark](BENCHMARKS.md#expiring-records) uses 64 clients on one connection. It measures 60 seconds before expiry and another 60 seconds during expiry, with one file per batch.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/expiry-dark.png">
  <img src="docs/images/expiry-light.png" alt="Before and during request expiry on an EC2 i7i.8xlarge with 64 clients, one file per batch. Batches per second for memory 32,685 and 29,288, SQLite 23,502 and 19,920, RocksDB 29,460 and 26,734, lionturtle 32,131 and 29,957, FoundationDB 17,820 and 15,519. p99 latency in ms for memory 2.44 and 2.66, SQLite 3.81 and 20.75, RocksDB 2.76 and 3.03, lionturtle 2.51 and 2.68, FoundationDB 4.11 and 4.89.">
</picture>

| 64 clients, batches a second | memory | SQLite | RocksDB | lionturtle | FoundationDB |
|---|--:|--:|--:|--:|--:|
| Before records expire | 32,685 | 23,502 | 29,460 | 32,131 | 17,820 |
| While records expire | 29,288 | 19,920 | 26,734 | 29,957 | 15,519 |

At 128 clients, [grouping](BENCHMARKS.md#group-commit) raised FoundationDB's throughput from 994 to 26,066 batches a second. Each group shares the cost of one durable commit. On [network storage](BENCHMARKS.md#network-storage), grouping gave SQLite, RocksDB and FoundationDB a 17× to 18× gain in an earlier EC2 run.

In the [FoundationDB failover test](BENCHMARKS.md#failover), we stopped the InodeDB writer five times per lease setting without releasing its lease. The first successful commit came after a median of 6.25 seconds with the default lease and 0.91 seconds with a 600 ms lease. A clean stop releases the store immediately.

When several writes can share one version, send them in one `Client::commit`. For separate versions, issue concurrent commits through clones of one `Client`. In [bursts of 16 puts](BENCHMARKS.md#foundationdb-across-releases) on FoundationDB, one commit handled 15,848 files a second and separate commits handled 13,380.

### Trade-offs

- **One writer.** Every write goes through one server. At 64 clients, that server handled 77,223 puts a second on lionturtle. On FoundationDB the writer must wait for each group's commit, so even at 128 clients it handled 26,066 single-file batches a second.
- **Cold starts.** A restarted server fetches missing records from storage until preload finishes. A tree larger than `cache.tree_bytes` stays partly cold. On FoundationDB, 16 clients could stat 19,554 files a second from a cold cache and 218,398 a second during preload. [Cold results varied with run order](BENCHMARKS.md#foundationdb-across-releases). A standby that takes over brings its cache with it.
- **Memory.** The cache charges each record at least what it holds, a cached file about 980 bytes, so the default `tree_bytes` of 1 GiB holds about a million files in at most 1 GiB. Raising the `[cache]` budgets keeps more of the tree in memory.
- **Expiring records.** The writer starts deleting old request records after 10 minutes by default. With a 60-second lifetime, throughput fell by 7% on lionturtle, 9% on RocksDB, 13% on FoundationDB and 15% on SQLite. SQLite's p99 rose from 3.81 to 20.75 ms.
- **Network storage.** In an [earlier EC2 comparison](BENCHMARKS.md#network-storage), a put on gp3 took 2.2 to 8.4 times as long as on that instance's local NVMe. At 64 clients, gp3 sustained about a third to a half of the local rate. That run predates lionturtle.
- **Disk at open.** Opening a store writes its log files: 128 MiB on SQLite, 235 MiB on RocksDB, and 144 MiB on lionturtle, which writes two more segments of that size behind it. They stay at about that size whatever the store holds.
- **A failed write on lionturtle.** It stops the store, which answers `Unavailable` until the server restarts and recovers from its log.
- **Idle power.** A running server keeps every core out of idle states deeper than C1, which costs power. On EC2, a put on RocksDB took 9 times as long without that ([Idle states](BENCHMARKS.md#idle-states)). `shallow_idle = false` leaves the states alone.
- **Memory.** A server keeps the memory it frees for its next allocations, so it holds the most it has used. Returning it stalled commits on lionturtle for 4 to 40 ms ([Sustained puts](BENCHMARKS.md#sustained-puts)). `keep_memory = false` returns it.
- **Small values.** A file holds up to 64 KiB. Larger data belongs in object storage, with its location in the file.
- **Replication.** Standbys need FoundationDB. SQLite, RocksDB and lionturtle keep one copy on one host.

## Compared with ZooKeeper and etcd

| | InodeDB | ZooKeeper or ClickHouse Keeper | etcd |
|---|---|---|---|
| Keyspace | A tree of inodes; directories map names to them | A tree of nodes named by path | Flat keys in byte order |
| Renaming a directory | Rewrites one entry | Rewrites every node beneath it | Rewrites every key under the prefix |
| Transactions | Batches of POSIX-style ops, each with a condition, fenced by `when` | `multi`: every op or none, with version checks | Compare, then put or delete |
| Change feed | A subtree's changes from any retained version | Watches on nodes, from when they are set | Watches on a key or prefix, from any retained revision |
| Caches | The server's, standbys' and clients', kept current by the feed | Left to the client | Left to the client |
| Scoped access | Keys rooted at a directory, revoked with it | Per-node ACLs, and a chroot per connection | Roles over key ranges |
| Freeing external data | Leases hold freed files until no reader can reach them | Left to the client | Leases expire keys |
| Replication | FoundationDB's | ZAB or Raft | Raft |

## Quick start

```console
cat > inodedb.toml <<'EOF'
listen = "127.0.0.1:7070"

[storage]
backend = "sqlite"
path = "data/db.sqlite"
EOF
cargo run --release -p inodedb-server -- --config inodedb.toml --init-key admin.key
```

`--init-key` gives an empty store its first admin key: the one in the file, or a new one written there. `idb` reads its key and endpoint from `INODEDB_KEY` and `INODEDB_ENDPOINT`:

```console
export INODEDB_KEY=$(cat admin.key)
cargo run -p inodedb-cli -- mkdir -p tables/t1/tmp_insert_all_5_5_0
cargo run -p inodedb-cli -- put tables/t1/tmp_insert_all_5_5_0/checksums.txt "..."
cargo run -p inodedb-cli -- mv tables/t1/tmp_insert_all_5_5_0 tables/t1/all_5_5_0
cargo run -p inodedb-cli -- ls -l tables/t1
cargo run -p inodedb-cli -- watch tables/t1
```

From Rust, with the client from crates.io (`cargo add inodedb-client`, imported as `inodedb`):

```rust
use inodedb::{Client, Cond, Op};

let db = Client::connect("http://127.0.0.1:7070", key).await?;
db.commit([Op::mkdir("tables/t1").parents()]).await?;

// Publish a part in one atomic batch, fenced on the owner file's version.
let mut batch = db
    .batch()
    .when(Cond::version_is("tables/t1/.owner", owner_version))
    .all_or_nothing();
let part = batch.push(Op::mkdir("tables/t1/all_5_5_0"));
batch.push(Op::put("tables/t1/all_5_5_0/checksums.txt", checksums).if_applied(part));
let commit = batch.commit().await?;

// A cache kept current by the changefeed, read through one snapshot.
let replica = db.cached();
replica.wait_for(commit.version).await?;
let snap = replica.snapshot().await?;
for part in snap.list("tables/t1").await?.entries {
    let path = [b"tables/t1/", &part.name[..]].concat();
    let files = snap.list_with_values(&path).await?; // answered from the cache
}
```

The client retries with the same request id, follows `NotWriter` to the writer, and resumes listings cut off midway. `mint_key` and `revoke_key` manage keys, and `watch` streams a subtree's changes.

## Configuration

The server reads one TOML file. Fields, with defaults:

| Field | Default | Effect |
|---|---|---|
| `listen` | | The address to serve gRPC on |
| `advertise` | `http://` and `listen` | The address standbys send clients to for this server |
| `shallow_idle` | on | Keep every core out of idle states deeper than C1 while the server runs; it needs root or a device rule for `/dev/cpu_dma_latency` |
| `keep_memory` | on | Keep freed memory for the server's next allocations, where the allocator would return it to the kernel |
| `storage.backend` | | `memory`; `sqlite`, `rocksdb` or `lionturtle` with a `path`; or `fdb` with a `prefix` and an optional `cluster_file` |
| `writer.group_max_bytes` | 9 MB | The most one group commits, under FoundationDB's 10 MB transaction limit |
| `writer.request_ttl_ms` | 10 min | How long a request id answers retries |
| `writer.lease_ms` | 5 s | How long the writer answers reads after a commit; standbys wait this long plus the margin |
| `writer.renew_every_ms` | 1 s | How often an idle writer commits to renew its lease |
| `writer.takeover_margin_ms` | 1 s | What standbys wait beyond the lease, covering clock drift |
| `writer.lease_ttl_ms` | 30 s | How long a reader's lease lasts past its last heartbeat |
| `writer.claim_ttl_ms` | 60 s | How long a consumer's claim on freed files lasts past its last acknowledgment |
| `log.min_retention_ms`, `max_retention_ms` | 5 min, 1 h | How long the changefeed keeps entries, and how long a reader's lease may hold them |
| `cache.tree_bytes`, `value_bytes` | 1 GiB, 256 MiB | What the writer's cache, and a standby's, holds |
| `cache.preload` | on | Read the tree into the cache as the server starts, up to those budgets |

[deploy/kubernetes](deploy/kubernetes/README.md) runs a writer and standbys on FoundationDB as a StatefulSet.

## Documentation

- [DESIGN.md](DESIGN.md): the data model, operations and batches, consistency, the changefeed, caches and snapshots, keys, leases and freeing, the storage contract, the writer and its fencing, the API, the client and CLI, the simulator, and each default with its basis.
- [BENCHMARKS.md](BENCHMARKS.md): every benchmark result, how each ran, and the commands to reproduce it.
- [EVIDENCE.md](EVIDENCE.md): the tests, simulator properties and planted bugs that check each behavior the design names, and the gaps.
- [PLAN.md](PLAN.md): the development plan, with the evidence for each finished item and the work that remains.
- [RELEASING.md](RELEASING.md): how each merge to `main` publishes the client's crates to crates.io.

## Development

The tests need `protoc` (`brew install protobuf` or `apt-get install protobuf-compiler`): `crates/proto` holds the code generated from `proto/inodedb.proto`, and its test checks that code and rewrites it when the proto file changes.

Run cargo inside the repository. Its `.cargo/config.toml` builds SQLite to sync with `fdatasync`, and cargo reads that file only from there, so a build started elsewhere stops and says so. To build from another directory, pass the file along:

```console
cargo build --release --config inodedb/.cargo/config.toml --manifest-path inodedb/Cargo.toml -p inodedb-server
```

```console
cargo test --workspace                                   # unit, scenario and API tests on memory, SQLite and lionturtle
cargo test --workspace --features rocksdb                # and on RocksDB
scripts/fdb                                              # storage and API conformance on FoundationDB, in Docker
cargo run --release -p inodedb-sim -- --seeds 10000      # 10,000 simulation seeds from a random start
cargo run --release -p inodedb-sim -- 541                # replay one seed
scripts/posix                                            # the POSIX differential test on Linux, in Docker
scripts/mutants                                          # every planted bug against every test layer
scripts/mutants --rocksdb                                # the planted bugs in the RocksDB backend
scripts/mutants --lionturtle                             # the planted bugs in the lionturtle backend
scripts/fdb python3 scripts/mutants --fdb                # the planted bugs in the FoundationDB backend
scripts/bench/setup && scripts/bench/run                 # the benchmarks on a machine with local NVMe, and gp3 on EC2
node docs/images/render.mjs                              # the README's charts, from docs/images/charts.html
```

The README's charts come from the data in `docs/images/charts.html`; after editing it, `docs/images/render.mjs` renders each in both themes with headless Chrome.

| Path | Contents |
|---|---|
| `crates/core` | Inode semantics, batch execution, the cache and snapshots, changefeed effects, leases, `fsck`; no I/O, clocks or threads |
| `crates/storage` | The storage trait, key encoding and the memory backend |
| `crates/storage-sqlite`, `storage-rocksdb`, `storage-lionturtle`, `storage-fdb` | The backends |
| `crates/storage-conformance` | The storage contract as a test suite for any backend |
| `crates/server` | The gRPC service, auth, the writer with group commit and fencing, standbys |
| `crates/transport` | gRPC over `h2`, for the server and the client: one write per reply, and no task for a request whose answer is ready |
| `crates/client` | The Rust client, with its cache, leases and snapshots |
| `crates/cli` | `idb`, with `fsck`, `watch` and a read-only FUSE `mount` |
| `crates/sim` | The deterministic simulator and its scenarios |
| `tests` | API conformance against a running server, and the benchmarks |

CI runs rustfmt, clippy with warnings as errors, and every test on memory, SQLite, RocksDB and lionturtle, the POSIX differential test among them; storage and API conformance and the FUSE mount test on FoundationDB; and 2,000 simulation seeds from the commit hash.
