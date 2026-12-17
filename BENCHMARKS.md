# Benchmarks

Measurements that guide InodeDB's design. Each names its command, so it can be run again after a change.

The [README](README.md#performance) reports the [v0.3.0 run](#reproducing-the-v030-run). Compare releases on the same machine. Host and device differences can be larger than the effect of a code change.

- **The v0.3.0 benchmarks** ran on an EC2 `i7i.8xlarge` with an Intel Xeon Platinum 8559C (16 cores, 32 threads, one NUMA node), 247 GiB of usable RAM and Ubuntu 24.04.5 with Linux 7.0.0-1021-aws. Every store used the same local NVMe drive under XFS. FoundationDB 7.3.79 used single replication and the `ssd-2` engine with eleven processes, one per role.
- **Metal,** for "Devices", "Operations", "Before and after", "Group commit", "Expiring records", "Sustained puts", "Failover" and "Path resolution": a Latitude.sh `f4.metal.medium` (AMD EPYC 4564P, 16 cores and 32 threads in two L3 groups, one NUMA node, 187 GiB) on Ubuntu 24.04 with Linux 6.8, its CPU governor at `performance`. Every store sits on one Micron 7450 NVMe drive (MTFDKCC1T9TFR), which reports no volatile write cache, under XFS. FoundationDB 7.3.79 runs one process per role on the `ssd-2` engine, with single replication and its data on the same drive: coordinator, cluster controller, master, commit proxy, GRV proxy, resolver, log, storage, ratekeeper, data distributor and consistency scan. `scripts/bench/setup` prepares the machine, and `scripts/bench/run` runs the benchmarks, checks that each role holds a process of its own, and records them in `fdb-roles.txt`. Every metal table comes from one sitting of about three hours. Each backend runs in its own process: in one process, whichever backend ran second lost up to 3%. Controls after the sitting stayed within 3% of its start on stats and within 5% on puts.
- **The earlier EC2 run** measured "Network storage" and "Idle states" on an i7ie.6xlarge (Intel Xeon Platinum 8559C, 24 vCPUs, 192 GiB) on Ubuntu 24.04 with Linux 7.0. Its gp3 volume used 80,000 IOPS and 2,000 MiB/s. Those runs predate lionturtle. Two instances launched later that day on the same code and kernel ran about 15% slower across the board. Path resolution, which touches neither disk nor network, ran 34% slower.
- **A Mac** for "Footprint" and "Freeing a subtree", which measure memory and CPU, and beside metal in "Path resolution": an Apple M3 Max (16 cores, 128 GB) on macOS 26.6.
- **A Linux desktop** with an Intel Core Ultra 9 285 (24 cores, 125 GiB) on Ubuntu 26.04 with Linux 7.0 for "Bursts on FoundationDB", "Nearby keys on FoundationDB", "Hardlink batches on FoundationDB", "Log batches on FoundationDB", "Conditional writes on FoundationDB", "Files at different versions on FoundationDB", "Short listings on FoundationDB", "Shared conditions on FoundationDB", "Replacing linked files on FoundationDB", "Old values on FoundationDB", "Interleaved directories on FoundationDB", "Cold bursts on FoundationDB", "Revocation", "Detaching beside many keys", "Freeing and claiming across tenants", "What FoundationDB charges small keys" and the key rows of "Footprint". The Footprint rows it shares with the Mac match byte for byte.

Every run uses a release build.

## Reproducing the v0.3.0 run

The [release comparison](#foundationdb-across-releases) runs v0.2.1 (`79ad264`) and v0.3.0 (`bbedae9`) on one instance. For the older build, we copied the two new benchmarks, `bursts.rs` and `guards.rs`, from v0.3.0. The two releases have identical `ops.rs`.

On a fresh Ubuntu host with an empty local NVMe drive, `scripts/bench/setup` formats the drive and installs the tools. The run used the local NVMe setup from `scripts/bench/run`, including `deep_idle_off 1`, `fdb_on` and `fio_sync`. C1E and C6 stayed disabled throughout. FoundationDB ran on one cluster with a fresh prefix per store. The role check passed before the first operation and after the last benchmark.

Build both releases from the repository root at `bbedae9`. The commands below use a temporary directory for the older sources.

```bash
export old
old=$(mktemp -d)
git archive 79ad264 | tar -x -C "$old"
cp tests/examples/{bursts,guards}.rs "$old/tests/examples/"
cargo build --locked --release -p inodedb-tests --features rocksdb,fdb \
  --example ops --example commits --example expiry --example failover --example bursts --example guards
(cd "$old" && cargo build --locked --release -p inodedb-tests --features rocksdb,fdb \
  --example ops --example bursts --example guards)
```

The following commands replace the three calls to `each_backend` after `fio_sync` in the NVMe run. Run them before restoring default idle states. Each invocation starts a separate process. The second pass reverses the order, including which FoundationDB build runs first. The last loop checks cold reads separately.

```bash
export TMPDIR=/mnt/nvme/tmp
new=target/release/examples
old="$old/target/release/examples"
for pass in 1 2 3; do
  if [ "$pass" = 2 ]; then
    "$new/ops" 5 fdb
    "$old/ops" 5 fdb
    for b in lionturtle rocksdb sqlite memory; do "$new/ops" 5 "$b"; done
  else
    for b in memory sqlite rocksdb lionturtle; do "$new/ops" 5 "$b"; done
    "$old/ops" 5 fdb
    "$new/ops" 5 fdb
  fi
done
for b in sqlite rocksdb lionturtle fdb; do "$new/commits" 3 "$b"; done
for pass in 1 2 3; do
  order=("$old" "$new")
  if [ "$pass" = 2 ]; then order=("$new" "$old"); fi
  for build in "${order[@]}"; do
    "$build/bursts" 5 16
    "$build/guards" 2048 12
  done
done
for b in memory sqlite rocksdb lionturtle fdb; do "$new/expiry" 60 60 "$b"; done
"$new/failover" 5
for pair in {1..12}; do
  order=("$old" "$new")
  if ((pair % 2 == 0)); then order=("$new" "$old"); fi
  for build in "${order[@]}"; do "$build/ops" 5 fdb cold; done
done
```

## Devices

Each `fio` test runs for 15 seconds. It writes 4 KiB, waits for a sync and repeats. The first table gives sync latency on the i7i.8xlarge used for v0.3.0.

| 4 KiB write and sync | p50 | p99 |
| --- | ---: | ---: |
| Written blocks, `fdatasync` | 15 µs | 23 µs |
| Written blocks, `fsync` | 15 µs | 43 µs |
| Appending to a file, `fdatasync` | 45 µs | 121 µs |
| New blocks of an allocated file, `fdatasync` | 118 µs | 159 µs |

Earlier measurements on Latitude.sh and the EC2 i7ie.6xlarge follow.

| 4 KiB write and sync | Metal p50 | Metal p99 | EC2 NVMe p50 | EC2 NVMe p99 | gp3 p50 | gp3 p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Written blocks, `fdatasync` | 24 µs | 27 µs | 17 µs | 24 µs | 668 µs | 807 µs |
| Written blocks, `fsync` | 24 µs | 54 µs | 17 µs | 44 µs | 1,352 µs | 1,630 µs |
| Appending to a file, `fdatasync` | 59 µs | 66 µs | 46 µs | 130 µs | 1,352 µs | 1,565 µs |
| New blocks of an allocated file, `fdatasync` | 83 µs | 125 µs | 126 µs | 167 µs | 1,466 µs | 1,761 µs |

- Overwriting a written block with `fdatasync` costs the device alone. Growing a file or converting an allocated extent also commits XFS's journal, which costs 2.5 to 3.5 times as much on the metal drive and twice as much on gp3. So SQLite and RocksDB write their logs' files when a store opens, lionturtle writes each log segment whole before the segment takes writes, and all three overwrite those blocks from then on. SQLite syncs with `fdatasync`.
- Provisioned IOPS set how many writes a gp3 volume takes at once, and each still crosses the network: its cheapest sync costs 39 times EC2 NVMe's.

## Operations

```console
scripts/bench/run
cargo run --release -p inodedb-tests --example ops --features rocksdb,fdb -- 5 lionturtle
```

Each operation through the gRPC API, with each cell the median of three passes. The server runs on 8 threads and the clients on 8 more, each client on its own connection, waiting for each answer before sending the next. The tree holds 10,000 files of 100 bytes, and a directory of 100 for listings. A server restarted over the store starts cold: 16 clients stat each file once, then read each value once. A second restart measures the same stats as a preloading server starts. A put creates a new file. "Nine stats for each put" has each client do both, on one connection.

### v0.3.0 on EC2

Operations per second

| Operation | Clients | memory | SQLite | RocksDB | lionturtle | FoundationDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stat, cold cache | 16 | 122,764 | 84,526 | 99,650 | 102,125 | 19,554 |
| read a 100-byte value, cold cache | 16 | 162,728 | 121,128 | 138,697 | 141,260 | 51,544 |
| stat, as a preloading server starts | 16 | 283,852 | 239,778 | 256,877 | 245,027 | 218,398 |
| stat | 64 | 474,716 | 469,525 | 470,262 | 472,606 | 479,336 |
| read a 100-byte value | 64 | 474,913 | 472,389 | 471,559 | 470,980 | 478,257 |
| list 100 entries | 64 | 184,972 | 186,270 | 184,856 | 186,922 | 188,583 |
| put a new 100-byte file | 64 | 74,043 | 37,913 | 65,449 | 77,223 | 22,885 |
| rename a file | 64 | 80,018 | 41,476 | 68,855 | 80,258 | 23,529 |
| nine stats for each put | 64 | 329,621 | 265,445 | 307,130 | 307,551 | 172,528 |

Latency in milliseconds

| Operation | Latency | memory | SQLite | RocksDB | lionturtle | FoundationDB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| stat | one client, p50 | 0.024 | 0.024 | 0.025 | 0.024 | 0.024 |
| read a 100-byte value | one client, p50 | 0.024 | 0.024 | 0.024 | 0.024 | 0.024 |
| list 100 entries | one client, p50 | 0.067 | 0.065 | 0.066 | 0.065 | 0.065 |
| put a new 100-byte file | one client, p50 | 0.048 | 0.132 | 0.085 | 0.077 | 1.004 |
| rename a file | one client, p50 | 0.046 | 0.123 | 0.082 | 0.076 | 1.003 |
| stat | 64 clients, p99 | 0.224 | 0.228 | 0.228 | 0.226 | 0.224 |
| read a 100-byte value | 64 clients, p99 | 0.222 | 0.225 | 0.226 | 0.225 | 0.222 |
| list 100 entries | 64 clients, p99 | 0.674 | 0.671 | 0.677 | 0.669 | 0.661 |
| put a new 100-byte file | 64 clients, p99 | 1.224 | 2.442 | 1.286 | 1.088 | 3.101 |
| rename a file | 64 clients, p99 | 1.076 | 2.065 | 1.131 | 1.090 | 2.944 |
| nine stats for each put | 64 clients, p99 | 0.459 | 2.042 | 0.645 | 0.564 | 3.163 |

The five backends served 471,000 to 478,000 warm value reads per second at 64 clients. The writer answers them from memory. The durable backends diverged on writes. Of those four, lionturtle had the highest throughput for puts and renames and the lowest p99 for both in this run.

### FoundationDB across releases

Each cell shows v0.2.1 → v0.3.0 on the same EC2 instance. The first ten rows come from `ops`. Each client has one request in flight at a time. The remaining rows count files per second, with latency per request. In the burst test one client has 16 puts ready together. In the last two rows one client writes 2,048 new files in one batch. The checks guard a separate set of input files that stay unchanged. With 12 batches per pass, p99 is the slowest batch in a pass. The table reports the median of three passes.

| Workload | Ops/s | p50 ms | p99 ms |
| --- | ---: | ---: | ---: |
| Stat, cold cache, 16 clients | 27,130 → 19,554 | 0.585 → 0.619 | 0.663 → 2.868 |
| Read a 100-byte value, cold cache, 16 clients | 55,656 → 51,544 | 0.294 → 0.316 | 0.380 → 0.414 |
| Stat, as a preloading server starts, 16 clients | 218,385 → 218,398 | 0.041 → 0.042 | 0.638 → 0.713 |
| Stat, 64 clients | 480,042 → 479,336 | 0.133 → 0.133 | 0.223 → 0.224 |
| Read a 100-byte value, 64 clients | 483,717 → 478,257 | 0.132 → 0.133 | 0.219 → 0.222 |
| List 100 entries, 64 clients | 186,759 → 188,583 | 0.338 → 0.336 | 0.668 → 0.661 |
| Put a new 100-byte file, 1 client | 993 → 994 | 1.004 → 1.004 | 1.083 → 1.083 |
| Put a new 100-byte file, 64 clients | 19,930 → 22,885 | 3.179 → 2.774 | 3.554 → 3.101 |
| Rename a file, 64 clients | 20,333 → 23,529 | 3.100 → 2.696 | 3.579 → 2.944 |
| Nine stats for each put, 64 clients | 156,183 → 172,528 | 0.081 → 0.079 | 3.637 → 3.163 |
| 16 independent commits on one connection | 7,918 → 13,380 | 1.975 → 1.006 | 2.301 → 1.738 |
| One commit with 16 puts | 15,846 → 15,848 | 1.003 → 1.003 | 1.125 → 1.110 |
| 2,048 puts without checks | 53,593 → 63,823 | 37.942 → 32.017 | 41.436 → 35.139 |
| 2,048 puts with 2,048 version checks | 2,772 → 62,321 | 737.284 → 32.576 | 754.521 → 37.827 |

- At 64 clients, v0.3.0 handled 14.8% more puts and 15.7% more renames per second. Every pass improved both throughput and p99 for both operations. For one client, put p50 and p99 were unchanged at the precision shown.
- In bursts of 16 separate commits, the writer grouped 15.90 requests per storage transaction, up from 8.00. The median over all replies fell from 1.975 to 1.006 ms, but the first reply in each burst took longer. Its p50 went from 0.790 to 0.927 ms and its p99 from 1.126 to 1.620 ms.
- Shared checks help most when the inputs stay unchanged. With 2,048 version checks the batch ran 22.5× as fast. Without checks the same number of puts ran 1.19× as fast.

Cold stats varied with run order. In the three full passes, v0.2.1 served 17,005 to 27,511 cold stats per second and v0.3.0 served 18,721 to 19,916. We repeated just the cold phases in 12 more pairs, alternating which build ran first. Each build won six pairs. The second build to run was faster in ten pairs. Median throughput went from 25,267 to 24,328 stats per second, a 3.7% drop compared with 28% in the full passes. The size of the drop is uncertain.

### Operations on Latitude.sh

These are the earlier measurements from `eb1a018`, in operations per second.

| Operation | Clients | memory | SQLite | RocksDB | lionturtle | FoundationDB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stat, cold cache | 16 | 179,437 | 84,046 | 105,306 | 110,027 | 40,948 |
| read a value, cold cache | 16 | 188,656 | 112,587 | 151,234 | 162,883 | 68,018 |
| stat, as a preloading server starts | 16 | 248,228 | 232,035 | 236,555 | 255,144 | 223,718 |
| stat | 64 | 383,880 | 392,433 | 400,626 | 390,760 | 400,025 |
| read a 100-byte value | 64 | 390,314 | 387,962 | 390,105 | 388,694 | 389,710 |
| list 100 entries | 64 | 168,008 | 173,103 | 168,283 | 165,466 | 169,647 |
| put a new 100-byte file | 64 | 95,960 | 36,680 | 84,118 | 92,673 | 22,851 |
| rename a file | 64 | 103,663 | 41,603 | 90,673 | 101,991 | 21,894 |
| nine stats for each put | 64 | 303,729 | 249,206 | 290,512 | 288,500 | 175,669 |

Latency in ms, p50 for one client and p99 for 64:

| Operation | Latency | memory | SQLite | RocksDB | lionturtle | FoundationDB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| stat | one client, p50 | 0.023 | 0.023 | 0.023 | 0.023 | 0.022 |
| read a 100-byte value | one client, p50 | 0.023 | 0.023 | 0.023 | 0.023 | 0.023 |
| list 100 entries | one client, p50 | 0.058 | 0.058 | 0.058 | 0.058 | 0.058 |
| put a new 100-byte file | one client, p50 | 0.051 | 0.164 | 0.108 | 0.093 | 1.005 |
| rename a file | one client, p50 | 0.048 | 0.150 | 0.103 | 0.094 | 1.004 |
| stat | 64 clients, p99 | 0.310 | 0.282 | 0.289 | 0.282 | 0.290 |
| read a 100-byte value | 64 clients, p99 | 0.293 | 0.294 | 0.290 | 0.282 | 0.286 |
| list 100 entries | 64 clients, p99 | 0.809 | 0.758 | 0.780 | 0.815 | 0.787 |
| put a new 100-byte file | 64 clients, p99 | 1.053 | 3.460 | 1.032 | 1.143 | 3.221 |
| rename a file | 64 clients, p99 | 1.015 | 2.053 | 0.961 | 1.048 | 3.478 |
| nine stats for each put | 64 clients, p99 | 0.477 | 2.003 | 0.817 | 0.629 | 3.021 |

- The writer answers warm reads from its cache, on the request's own task, so they cost the same on every backend: about 390,000 a second at 64 clients with p99 about 0.3 ms, and 23 µs for one client.
- A listing of 100 entries runs at 165,000 to 173,000 a second, and one client's takes 58 µs. A listing's rate varies by up to 11% between passes on one backend, so the gaps between these medians are noise.
- A cold read costs a storage read: 84,000 to 110,000 a second on SQLite, RocksDB and lionturtle, 179,000 on memory, and 41,000 on FoundationDB, whose reads cross to its storage process. A server that preloads the tree as it starts serves the same stats at 224,000 to 255,000 a second.
- A write costs a durable commit, and a put first reads storage to learn its new name is absent. At one client, a put takes 0.093 ms on lionturtle, 0.108 ms on RocksDB, 0.164 ms on SQLite and 1.0 ms on FoundationDB, against 0.051 ms on memory.
- At 64 clients, writes gather into groups. lionturtle's 92,700 puts a second come within 4% of the memory backend's, and its 102,000 renames within 2%.
- lionturtle and RocksDB ran alternately in six more passes, with each going first in three. lionturtle won every pass on puts and renames: by 10% and 15% at 64 clients, and by 11% and 13% at one client. It also led cold stats in every pass, by 4%. Warm reads, listings and "nine stats for each put" ran level, within 1% over the six passes with no steady winner, and the stats of a preloading server swung 10% either way between passes.
- RocksDB keeps the lower p99 on writes at 64 clients: 1.06 ms against 1.15 ms on puts, and 0.94 ms against 1.02 ms on renames. lionturtle's p50 runs lower: 0.64 ms against 0.72 ms, and 0.57 ms against 0.66 ms.
- That p99 comes from the writer's side of a group's cycle, since lionturtle's commits are the shorter at every percentile. A temporary probe timed each commit over 30 seconds of puts at 64 clients: lionturtle's took 178 to 182 µs at the median against RocksDB's 264 to 266, 275 to 280 µs at p99 against 405 to 425, and 357 to 363 µs at p99.9 against 644 to 889. lionturtle's slowest commit took 3.5 ms. RocksDB's ran 16 to 26 ms several times a run, and one waited 206 ms on RocksDB's own write delay. One client's commit took 42 to 46 µs on lionturtle against 58 to 59.
- FoundationDB's commit takes 1.00 ms at one client. That is its commit proxy's batching window: with `knob_commit_transaction_batch_interval_min` and `knob_commit_transaction_batch_interval_from_idle` at 0.0001, one client's put took 0.58 ms, and 64 clients' 25,600 a second against 21,500 in the same pair of runs. These runs leave FoundationDB's knobs at their defaults.

## Before and after

```console
git worktree add ../inodedb-05703a0 05703a0
(cd ../inodedb-05703a0 && cargo build --release -p inodedb-tests --examples --features rocksdb,fdb)
for backend in memory sqlite rocksdb fdb; do
  TMPDIR=/mnt/nvme/tmp ../inodedb-05703a0/target/release/examples/ops 5 $backend
done
```

The same benchmark on commits `05703a0` and `eb1a018`, in the same Latitude.sh session, using the FoundationDB cluster `scripts/bench/run` leaves running. 05703a0 ran one pass, so small differences mean little: FoundationDB's cold stats on it read 37,362 a second here and 30,679 on another machine of this type.

| Measure | memory | SQLite | RocksDB | FoundationDB |
| --- | ---: | ---: | ---: | ---: |
| stat, 64 clients, /s | 228,009 → 383,880 | 230,926 → 392,433 | 229,794 → 400,626 | 225,341 → 400,025 |
| list, 64 clients, /s | 50,534 → 168,008 | 45,589 → 173,103 | 44,874 → 168,283 | 55,471 → 169,647 |
| put, 64 clients, /s | 51,669 → 95,960 | 24,397 → 36,680 | 53,478 → 84,118 | 15,007 → 22,851 |
| rename, 64 clients, /s | 64,301 → 103,663 | 28,060 → 41,603 | 50,392 → 90,673 | 13,313 → 21,894 |
| cold stat, 16 clients, /s | 137,785 → 179,437 | 70,852 → 84,046 | 92,937 → 105,306 | 37,362 → 40,948 |
| stat, one client, p50 ms | 0.042 → 0.023 | 0.041 → 0.023 | 0.042 → 0.023 | 0.042 → 0.022 |
| list, one client, p50 ms | 0.091 → 0.058 | 0.089 → 0.058 | 0.092 → 0.058 | 0.089 → 0.058 |
| put, one client, p50 ms | 0.086 → 0.051 | 0.270 → 0.164 | 0.193 → 0.108 | 1.004 → 1.005 |
| put, 64 clients, p99 ms | 1.749 → 1.053 | 3.386 → 3.460 | 1.569 → 1.032 | 5.421 → 3.221 |

Where the time went, and what changed:

- **Warm reads.** Profiled on EC2 at 64 clients on 05703a0, the engine's task took 3.7% of all CPU samples, so it set no ceiling. HTTP/2 took over half of each side, in hyper's and tonic's layers and the tasks between them. `crates/transport` drives `h2` directly: a reply's headers and data go out in one write, and a request whose answer is ready needs no task. A read the cache holds answers on the request's task, under a shared lock on the role, with one look at the clock.
- **Listings.** A page the cache holds answers on the request's task too. That, with the transport, took listings from about 45,000 a second to about 170,000.
- **One client's commit.** On EC2 at default idle states, a commit on 05703a0 took 1.35 to 1.6 ms on RocksDB and SQLite, against a device sync of 17 µs: idle-state wake-ups at each hop, the file system's journal at each sync, and two trips to a blocking thread, one to open a transaction and one to commit it. Shallow idle states, logs written ahead of time, and `commit_group`, which commits a group from its write set in one trip, took that to 0.09 ms on RocksDB and 0.17 ms on SQLite there. The metal machine has no deep idle states to leave, so the table here shows the other changes alone.
- **Grouped commits.** The engine takes up to 256 commands at once, with one look at the clock and one trip through the writer's actions, so everything that queued during a commit joins the next group. On RocksDB, the backend drops concurrent-memtable machinery the one writer never needs; on FoundationDB, a group after the handle's own commit reads no head, since its read version covers it.
- **Memory.** The server and benchmarks allocate with mimalloc and keep the memory they free, the server copies a put's value out of its request's buffer, and the tail decodes an entry only when a stream asks for it ("Sustained puts").

## Group commit

```console
scripts/bench/run
cargo run --release -p inodedb-tests --example commits --features rocksdb,fdb -- 3
```

Each client commits one 100-byte file per batch into its own directory, waiting for each answer before sending the next. "One per group" caps every group at one batch. "Grouped" uses the default cap of 9 MB. Each combination runs for three seconds.

### Group commit on EC2 with v0.3.0

| Backend | Clients | One per group, batches/s | p50 ms | p99 ms | Grouped, batches/s | p50 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | 1 | 8,995 | 0.11 | 0.18 | 8,854 | 0.11 | 0.20 |
| SQLite | 16 | 12,863 | 1.21 | 1.86 | 33,685 | 0.46 | 0.78 |
| SQLite | 128 | 12,051 | 10.53 | 12.64 | 27,698 | 4.80 | 6.22 |
| RocksDB | 1 | 12,798 | 0.08 | 0.10 | 12,735 | 0.08 | 0.10 |
| RocksDB | 16 | 20,516 | 0.77 | 0.87 | 42,124 | 0.35 | 0.65 |
| RocksDB | 128 | 18,419 | 6.90 | 8.39 | 32,560 | 4.00 | 5.15 |
| lionturtle | 1 | 13,575 | 0.07 | 0.10 | 13,741 | 0.07 | 0.10 |
| lionturtle | 16 | 23,496 | 0.67 | 0.82 | 43,858 | 0.34 | 0.61 |
| lionturtle | 128 | 21,037 | 6.02 | 7.59 | 35,873 | 3.64 | 4.65 |
| FoundationDB | 1 | 994 | 1.00 | 1.09 | 994 | 1.00 | 1.08 |
| FoundationDB | 16 | 995 | 16.08 | 16.47 | 7,927 | 2.01 | 2.24 |
| FoundationDB | 128 | 994 | 128.65 | 130.10 | 26,066 | 4.83 | 7.01 |

At 128 clients grouping raised throughput by 26.2× on FoundationDB, 2.3× on SQLite, 1.8× on RocksDB and 1.7× on lionturtle. One client issues one batch at a time, so it has nothing to group.

### Group commit on Latitude.sh

| Backend | Commit | Clients | Batches/s | p50 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| SQLite | one per group | 1 | 6,333 | 0.16 | 0.21 |
| SQLite | grouped | 1 | 6,043 | 0.16 | 0.22 |
| SQLite | one per group | 16 | 9,187 | 1.71 | 2.36 |
| SQLite | grouped | 16 | 30,259 | 0.51 | 0.70 |
| SQLite | one per group | 128 | 9,016 | 14.09 | 16.03 |
| SQLite | grouped | 128 | 29,797 | 4.46 | 6.50 |
| RocksDB | one per group | 1 | 10,291 | 0.09 | 0.12 |
| RocksDB | grouped | 1 | 9,274 | 0.11 | 0.14 |
| RocksDB | one per group | 16 | 17,193 | 0.90 | 1.13 |
| RocksDB | grouped | 16 | 54,336 | 0.28 | 0.54 |
| RocksDB | one per group | 128 | 16,810 | 7.57 | 9.32 |
| RocksDB | grouped | 128 | 40,013 | 3.17 | 4.62 |
| lionturtle | one per group | 1 | 11,144 | 0.09 | 0.11 |
| lionturtle | grouped | 1 | 11,092 | 0.09 | 0.12 |
| lionturtle | one per group | 16 | 19,967 | 0.79 | 1.11 |
| lionturtle | grouped | 16 | 60,542 | 0.25 | 0.52 |
| lionturtle | one per group | 128 | 18,653 | 6.94 | 8.39 |
| lionturtle | grouped | 128 | 45,098 | 2.84 | 4.30 |
| FoundationDB | one per group | 1 | 995 | 1.00 | 1.08 |
| FoundationDB | grouped | 1 | 994 | 1.00 | 1.08 |
| FoundationDB | one per group | 16 | 996 | 16.07 | 16.44 |
| FoundationDB | grouped | 16 | 7,954 | 2.01 | 2.14 |
| FoundationDB | one per group | 128 | 995 | 128.65 | 129.82 |
| FoundationDB | grouped | 128 | 29,427 | 4.28 | 6.91 |

- Grouping changes little for one client, which never has a second batch waiting.
- With one batch per group, every batch waits for its own durable commit, so 128 clients get at most 1.7 times one client's throughput.
- At 128 clients, grouping multiplies FoundationDB's throughput by 30, SQLite's by 3.3, and RocksDB's and lionturtle's by 2.4, since a sync there takes 24 µs and the device no longer sets the pace.
- At 128 clients, grouped commits reach 45,000 batches a second on lionturtle, 40,000 on RocksDB, 30,000 on SQLite and 29,000 on FoundationDB.

## Bursts on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --example bursts --features fdb -- 5 16
```

One Rust client on one connection creates 100-byte files. It waits for every answer before starting the next burst. All writes in a burst are ready together. Each latency runs from that instant through building the requests to the individual reply. The benchmark checks every outcome and the number of committed versions. Batches per storage transaction come from the changes in the head's version and beat, including any background commits in the beat.

The Linux desktop ran FoundationDB 7.3.79 in a container with one process, single replication and the memory storage engine, with 4 GiB available to storage. The server ran on two threads and the client on one. Each cell is the median of three five-second passes, alternating the same benchmark on `79ad264` and `6aa4a3c`, each pass on fresh prefixes.

| Server | Requests per burst | Puts per request | Files/s | Batches/s | Batches per storage transaction | p50 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `79ad264` | 1 | 1 | 346 | 346 | 1.00 | 2.754 | 5.376 |
| `6aa4a3c` | 1 | 1 | 343 | 343 | 1.00 | 2.757 | 5.729 |
| `79ad264` | 16 | 1 | 2,614 | 2,614 | 8.00 | 5.922 | 8.803 |
| `6aa4a3c` | 16 | 1 | 4,630 | 4,630 | 15.65 | 3.302 | 5.991 |
| `79ad264` | 1 | 16 | 5,121 | 320 | 1.00 | 2.999 | 6.024 |
| `6aa4a3c` | 1 | 16 | 4,983 | 311 | 1.00 | 3.002 | 6.388 |

The connection was still queuing requests when the engine took the first ones. On `79ad264` a burst of 16 independent requests averaged two storage commits. Checking the queue again as the writer works usually fits them into one, with no timer. For that same workload, throughput rose 77% and median latency fell 44%. Each request still has its own request id, version and log entry.

The larger gain comes from having work ready together. Against one put at a time on `6aa4a3c`, 16 independent requests gave 13.5 times the throughput for 0.55 ms more at the median. One batch of 16 puts gave 14.5 times the file rate for 0.25 ms more, with one request id and one version for all 16 files. Waiting for more writes to arrive would add that wait to latency.

Continuous writes already collect behind the commit in flight. In the `ops` benchmark at 64 clients on the same cluster, the median rate across five passes went from 8,928 to 8,840 puts/s and p50 from 6.58 to 6.62 ms. The median p99 rose from 14.72 to 15.98 ms, with no consistent direction. In the first three passes of two seconds each, p99 ranged from 13.98 to 32.12 ms before and 15.98 to 17.83 ms after. In two more passes of seven seconds each, reversing which build went first, the ranges were 14.10 to 16.50 ms before and 13.57 to 14.11 ms after.

## Nearby keys on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- 6 1
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- 6 16
```

The Linux desktop ran FoundationDB 7.3.79 with one process, single replication and the memory engine with 6 GiB for storage. The baseline is the burst change above, `6aa4a3c`, with the same example copied in. Each cell is the median of three runs per build, reversing the order on the second pair, with a fresh store each run and ten seconds between runs.

The first command creates 100 directories of 1,000 files of 100 bytes each. A writer's storage handle with a known read version fetches 1,000 consecutive inode records per snapshot. The three API passes each start a new server without preload. One client stats every file by path, lists each directory with values, then creates another 1,000 files per directory. Each sample covers a whole directory, including the durable commit for the creates.

| Work per call | Files/s before | Files/s after | Throughput | p50 ms before → after | p99 ms before → after |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1,000 gets in `snapshot_read` | 286,921 | 5,329,317 | 18.57× | 3.472 → 0.181 | 3.941 → 0.397 |
| 1,000 paths in `stat_many` | 121,580 | 542,206 | 4.46× | 8.215 → 1.839 | 8.994 → 2.231 |
| 1,000 files in `list_with_values` | 119,051 | 551,567 | 4.63× | 8.382 → 1.801 | 9.003 → 2.117 |
| 1,000 creates in one commit | 38,540 | 45,005 | 1.17× | 23.704 → 21.829 | 49.324 → 26.857 |

The backend used to send 1,000 point reads in parallel. Now four range requests usually suffice for those inode records. Runs of at least 16 nearby gets share a page for up to 256 keys with a 64 KiB byte target. If an intervening key or large value fills the page, the remaining keys cost another round of point reads on the same transaction. Scattered keys and single gets still use point reads. The speedup applies to the storage work in a dense snapshot. The API also resolves paths, fills the cache and encodes replies, and a create still waits for its commit.

In a separate check with `bursts` above, also three passes per build, 16 independent puts went from 4,488 to 4,555 batches/s, p50 from 3.347 to 3.268 ms and p99 from 6.253 to 6.038 ms. One batch of 16 puts went from 5,037 to 5,049 files/s, p50 from 2.997 to 2.981 ms and p99 from 5.932 to 6.655 ms. Disk sync times varied across runs. A single put's p99 ranged from 4.445 to 36.596 ms before and from 5.369 to 5.828 ms after.

### Writes alongside storage reads

The next two commands keep one gRPC client creating 100-byte files, one durable put at a time. In the same process, one or 16 readers loop over 20 directories of 1,000 files, fetching each directory's 1,000 consecutive inode records directly through `Storage::snapshot_read` at the latest read version. Each reader waits for its results before asking again. The readers bypass the server cache and share the FoundationDB client with the writer. The server and the benchmark each have two threads. Each cell is the median of three six-second passes per build, reversing the order on the second pair.

| Readers | Operation | Rate/s before | Rate/s after | p50 ms before → after | p99 ms before → after |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Inode records | 235,953 | 4,170,921 | 4.098 → 0.226 | 6.027 → 0.362 |
| 1 | Puts | 234 | 341 | 4.154 → 2.801 | 8.744 → 5.312 |
| 16 | Inode records | 185,186 | 10,239,191 | 85.816 → 1.546 | 121.463 → 2.439 |
| 16 | Puts | 26 | 253 | 31.057 → 3.856 | 88.250 → 7.184 |

Read rates count records and read latencies cover 1,000 records. With 16 readers competing for the FoundationDB client, puts rose 9.7×. The three passes delivered 26 puts/s each before, and 253, 255 and 181 after. This workload deliberately saturates the storage read path. Cached reads never reach it, and the write-only controls above show little change at 16 puts per burst.

Two more pairs ran for 20 seconds per build with 16 readers (`-- 20 16`). The new build went first in the first pair, partly overlapping the workspace tests. Writes went from 24 to 225 puts/s, p99 from 92.489 to 10.308 ms. With the tests finished and the baseline going first, writes went from 25 to 268 puts/s, p99 from 90.236 to 5.719 ms.

### Adjoining scans on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- --links
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- --links 6 16
```

Changing a file can require finding all its names. On a cold cache the writer asks for one scan of the file's back-pointers per inode. The earlier change (`a8d50d5`) grouped point reads but still sent these scans individually. Adjoining scans with no limit now share the first page, with the same 256-read cap and 64 KiB byte target. A scan that crosses the page boundary runs again in full alongside the remaining scans.

On the same Linux desktop with FoundationDB 7.3.79, one process, single replication and an 8 GiB memory storage engine, the first command uses the same 100 directories and 1,000 files per directory as above. Each file has one name. The storage pass reads all 1,000 link sets per snapshot. Each gRPC pass starts a fresh server without preload, then changes modes, replaces 100-byte values or unlinks files in batches of 1,000. Only the one client runs. Each cell is the median of three runs with the same example on fresh prefixes.

| Work per call | Files/s at `a8d50d5` | Files/s with adjoining scans | p50 ms before → after | p99 ms before → after |
| --- | ---: | ---: | ---: | ---: |
| 1,000 link scans | 208,376 | 4,646,535 | 4.774 → 0.210 | 5.620 → 0.360 |
| 1,000 mode changes | 66,517 | 96,259 | 14.687 → 10.213 | 23.032 → 22.857 |
| 1,000 replacements | 35,866 | 47,349 | 25.071 → 20.964 | 51.627 → 27.174 |
| 1,000 unlinks | 28,749 | 32,757 | 31.388 → 27.265 | 69.587 → 50.982 |

The second command uses the 16-reader stress test above with back-pointer scans in place of inode gets. Across three six-second runs per build, reversing the order on the second pair, storage readers went from 148,291 to 9,917,020 files/s. The one gRPC writer went from 27 to 250 puts/s (9.26×), p50 from 30.783 to 3.875 ms and p99 from 82.356 to 7.282 ms. This comparison isolates scan contention. The cold API passes above put the gain for writes alone at 14% to 45%.

### Write-only groups on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example ops -- 5 fdb put
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- --links 15 16
```

A group following the writer's own head uses an explicit conflict range and never reads its writes. Setting `ReadYourWritesDisable` on that transaction saves the client the cost of indexing those writes. The three cold passes above also ran a third build with this option on top of the adjoining scans change (`981615c`). Each row shows the extra gain from the option alone.

| Work per call | Files/s at `981615c` | Files/s with option | p50 ms before → after | p99 ms before → after |
| --- | ---: | ---: | ---: | ---: |
| 1,000 mode changes | 96,259 | 100,414 | 10.213 → 9.806 | 22.857 → 22.974 |
| 1,000 replacements | 47,349 | 56,024 | 20.964 → 17.525 | 27.174 → 23.380 |
| 1,000 unlinks | 32,757 | 34,751 | 27.265 → 24.178 | 50.982 → 48.116 |

With both changes, cold replacements gained 56% over `a8d50d5`. One 15-second run per build of the 16-reader link stress test, starting with the new build, measured 27 → 262 puts/s, p50 of 31.147 → 3.613 ms and p99 of 74.122 → 8.212 ms.

Continuous 100-byte creates varied more. Two preliminary two-second runs of the new build overlapped other test clusters starting up and saw p99 of 67 and 218 ms at 64 clients. FoundationDB logged a 205 ms disk sync. We repeated the test in isolation on a fresh cluster for five seconds per client count, three times per build. Medians against `a8d50d5` were 192 → 206 puts/s at one client and 8,224 → 8,525 at 64. At 64 clients p50 went from 6.736 to 6.840 ms and p99 from 13.757 to 13.735 ms. Rates on the new build ranged from 5,648 to 9,881 puts/s, so these runs establish no clear speedup for small writes alone.

A longer check of the option alone ran `ops` for 12 seconds per client count on `981615c` and then with the option. One client measured 349 → 343 puts/s and p99 of 4.411 → 5.600 ms. At 64 clients the figures were 8,392 → 8,146 puts/s and 18.869 → 17.344 ms.

## Hardlink batches on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example hardlinks -- 2048 20 2048
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example hardlinks -- 2048 20 1
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example hardlinks -- 8192 6 1
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example hardlinks -- 1024 20 1 8192
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example hardlinks -- 1024 20 1 16384
```

One gRPC client adds names for existing files, renames those names into a second directory and unlinks them. Each step is one commit. The arguments give the names per commit, repetitions, source files and extra names already in place. Setup and the final link count check run outside the timing. Latencies cover building a whole batch through its reply. No other clients run.

Previously each edit copied the file's current link set. A batch now keeps the original names and edits one working copy per file. This change is in the core shared by all backends. These measurements used the Linux desktop and single-process FoundationDB 7.3.79 cluster with the 8 GiB memory engine described above. Cells are medians of three passes per build against `47e89c1`, alternating the order of each pair, using the same example and fresh prefixes.

| Names per batch | Source files | Extra names | Operation | Ops/s before → after | Batch p50 ms before → after |
| ---: | ---: | ---: | --- | ---: | ---: |
| 2,048 | 2,048 | 0 | Link | 75,883 → 79,569 | 26.940 → 25.531 |
| 2,048 | 2,048 | 0 | Rename | 56,433 → 56,360 | 35.745 → 35.796 |
| 2,048 | 2,048 | 0 | Unlink | 73,206 → 72,710 | 27.814 → 28.017 |
| 2,048 | 1 | 0 | Link | 52,447 → 104,803 | 38.991 → 18.926 |
| 2,048 | 1 | 0 | Rename | 27,403 → 58,243 | 74.024 → 34.867 |
| 2,048 | 1 | 0 | Unlink | 51,635 → 107,263 | 39.500 → 18.910 |
| 8,192 | 1 | 0 | Rename | 11,564 → 79,873 | 706.623 → 102.934 |
| 1,024 | 1 | 8,192 | Link | 11,157 → 73,788 | 90.811 → 11.762 |
| 1,024 | 1 | 16,384 | Link | 6,248 → 85,485 | 165.281 → 11.254 |
| 1,024 | 1 | 16,384 | Rename | 5,791 → 49,648 | 175.049 → 20.613 |
| 1,024 | 1 | 16,384 | Unlink | 6,237 → 74,109 | 164.204 → 13.566 |

The largest gains depend on editing many names of one heavily linked file. Adding 1,024 names with 16,384 already present was 13.68× faster. The slowest link batch in each 20-batch pass took a median of 174.591 → 18.629 ms. With one edit per source file the rates stayed within 5% of the baseline.

## Log batches on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example catchup
```

A standby asks storage for 256 log entries at a time. FoundationDB's iterator starts with small pages and increases their size as the reader asks for more. For a request of 256 or more entries the backend now asks for a 256 KiB page from the first trip. The entry count still applies to whole versions across pages.

On the same Linux desktop and single-process FoundationDB 7.3.79 cluster, the example commits 16,384 individual 100-byte puts through gRPC, stops the server, then reads that log through `Storage::read_log`. At each width it makes 1,024 calls in version order, returning to the start of the puts as needed. It checks every version. This measures reading the backlog from storage. Applying the entries to the standby and serving live streams from memory are outside the measurement.

Each cell is the median of three runs per build against `5cdec6c` with the same example on fresh prefixes. The new build ran first in the second pair.

| Entries per call | Entries/s before → after | p50 ms before → after | p99 ms before → after |
| ---: | ---: | ---: | ---: |
| 1 | 10,535 → 10,488 | 0.092 → 0.094 | 0.128 → 0.113 |
| 16 | 172,525 → 168,763 | 0.091 → 0.093 | 0.108 → 0.114 |
| 256 | 943,120 → 1,763,705 | 0.269 → 0.142 | 0.331 → 0.197 |

### Small writes with both changes

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example ops -- 5 fdb put
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example ops -- 10 fdb put
```

The control compared the hardlink and log changes together against `47e89c1`. Each row gives the median of three runs per build, alternating which ran first and reversing that order for the longer runs. The direction of the difference at 64 clients reversed between the two sets of runs. These results show no consistent gain for continuous 100-byte creates.

| Seconds per client count | Clients | Puts/s before → after | p50 ms before → after | p99 ms before → after |
| ---: | ---: | ---: | ---: | ---: |
| 5 | 1 | 331 → 325 | 2.769 → 2.755 | 6.437 → 7.288 |
| 5 | 64 | 9,768 → 8,958 | 6.283 → 6.964 | 12.514 → 10.831 |
| 10 | 1 | 343 → 342 | 2.759 → 2.758 | 5.623 → 5.965 |
| 10 | 64 | 8,482 → 9,142 | 6.555 → 6.370 | 17.725 → 16.470 |

## Conditional writes on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example puts -- 512 100
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example puts -- 512 50 chain
```

One gRPC client writes 512 files of 100 bytes in one commit, replaces them in another, then writes a single manifest if all 512 paths are files. Each commit in a pass uses a different directory. The server restarts without preload between passes. The warm control creates each directory immediately before timing the puts into it. With `chain`, each put after the first requires its predecessor to have applied. The manifest always uses `IsFile` checks.

On the Linux desktop with single-process FoundationDB 7.3.79, single replication and an 8 GiB memory engine, each cell is the median of three runs per build, against `b44fe67` with the same example. The order reverses on the second pair. Runs use fresh prefixes and six seconds of idle time before each command. Rates count puts. Latency runs from building a batch through its reply. The manifest row uses the first command. With 50 or 100 samples per pass the reported p99 is the slowest batch.

| Workload | Puts/s before → after | Ratio | Batch p50 ms before → after | Batch p99 ms before → after |
| --- | ---: | ---: | ---: | ---: |
| Cold creates in a chain | 4,102 → 53,281 | 12.99× | 120.505 → 8.901 | 248.601 → 12.808 |
| Cold replacements in a chain | 1,815 → 48,206 | 26.56× | 278.512 → 10.193 | 315.208 → 13.587 |
| One manifest after 512 file checks | 10.2 → 243.9 | 23.91× | 92.316 → 4.044 | 259.360 → 5.867 |
| Cold independent creates | 56,995 → 55,214 | 0.97× | 8.680 → 9.214 | 12.394 → 19.169 |
| Cold independent replacements | 48,556 → 47,843 | 0.99× | 10.110 → 10.262 | 16.162 → 14.063 |
| Warm creates in a chain | 60,183 → 58,457 | 0.97× | 8.406 → 8.608 | 12.484 → 10.749 |
| Warm independent creates | 59,700 → 61,168 | 1.02× | 8.386 → 8.168 | 13.188 → 11.229 |

The shared core used to treat an op waiting on a read as skipped, hiding the misses of dependent ops. A list of predicates stopped at its first miss too. The writer now collects misses across both before retrying the batch. In the simulator, 512 cold creates in a chain took 515 → 4 rounds of reads and replacements took 1,539 → 6. One manifest with 512 checks took 1,028 → 6. A failing condition can cause extra reads for work the writer eventually skips. The ops in a batch share a limit of 1,024 reads with queued work.

### Independent puts and run order

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example ops -- 5 fdb put
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example ops -- 10 fdb put
```

Continuous, independent creates of 100-byte files, three passes per build, alternating which ran first. The five-second runs preceded the final cap on reads of queued conditions. The ten-second runs included the cap and reversed the order. One five-second pass with the change reached only 4,569 puts/s at 64 clients with p99 of 58.520 ms. The three longer passes reached 9,169 to 9,365 puts/s. Neither test shows a large gain for ordinary individual writes.

| Seconds per client count | Clients | Puts/s before → after | p50 ms before → after | p99 ms before → after |
| ---: | ---: | ---: | ---: | ---: |
| 5 | 1 | 337 → 319 | 2.758 → 2.774 | 8.549 → 9.656 |
| 5 | 64 | 9,756 → 8,948 | 6.308 → 6.930 | 9.896 → 11.909 |
| 10 | 1 | 338 → 350 | 2.759 → 2.766 | 8.213 → 5.278 |
| 10 | 64 | 9,212 → 9,230 | 6.353 → 6.357 | 16.207 → 14.829 |

Shorter batch trials took 30 samples with `chain` and 20 without. Running them before the five-second controls gave 14.1× for chained creates and 25.8× for chained replacements. Running them two seconds after the ten-second controls gave 8.7× and 24.4×. Independent replacements went from 45,829 to 51,106 puts/s in the first series and from 45,161 to 34,664 in the second. The isolated runs above separate the batch trials from the continuous load.

## Files at different versions on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions
```

Each of eight directories holds 1,000 files of 100 bytes each. The example submits a separate commit per file, 128 at a time, with names permuted so that name order differs from inode order. A writer's storage handle reads the values of one directory per snapshot in key order. A gRPC client lists one directory with values per request, after warming the directory entries and inode records, with zero value cache. Each pass visits the directories in turn 256 times in all and checks every payload. Rates count values and latencies cover 1,000 values.

The baseline is `159f8d8` with the same example. The middle build allows a changing suffix after the counter in the backend's nearby reads. The last build also sorts and deduplicates the records a listing needs. These runs precede the change to cold directory scans below. Each cell is the median of three runs per build with fresh prefixes on the Linux desktop's single-process FoundationDB 7.3.79 cluster, single replication and an 8 GiB memory engine. The second pass reversed the order of the builds.

| Workload | Baseline | Changing suffix | Changing suffix and key order |
| --- | ---: | ---: | ---: |
| Snapshot values/s | 278,852 | 5,190,837 | 5,013,566 |
| Snapshot p50 / p99 ms | 3.503 / 4.400 | 0.181 / 0.315 | 0.188 / 0.356 |
| Listing values/s | 213,212 | 210,923 | 711,671 |
| Listing p50 / p99 ms | 4.663 / 5.482 | 4.725 / 6.225 | 1.379 / 1.813 |

The earlier nearby read required a matching suffix. Files created in one batch share a value version, but files created separately usually broke the run. Relaxing that test helps when keys arrive in order. With names shuffled, the gRPC gain comes when the listing also asks for misses in key order. The server builds its answer in name order. Old versions and large values can still fill a range page early, in which case the remaining keys take another round on the same snapshot.

## Short listings on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example pages -- 5 4096
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example pages -- 5 32768
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example pages -- 5 131072
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example ops -- 5 fdb put
```

A gRPC client lists 32 names after a cursor that advances 997 places each call, wrapping before the last page. It checks every name. The mixed pass adds a second client creating 100-byte files in a different directory, waiting for each durable commit. The server starts cold for each pass, with two workers, preload off and a 512 KiB tree cache. The 4,096 names fit in that cache. The two larger directories exceed it. The clients run on a separate runtime in the same process.

The baseline is `159f8d8` plus the benchmark. The other build includes the versioned reads above and the cold listing change. Both used fresh prefixes on the cluster above. Each cell is the median of three five-second runs per build, seven runs for 131,072 files because write latency varied. The build that went first alternated between pairs. Each rate counts completed calls per second, each latency one call. The write-only controls use the standard `ops` benchmark with its usual cache and eight server workers.

| Files | Operation | Calls/s before → after | Ratio | p50 ms before → after | p99 ms before → after |
| ---: | --- | ---: | ---: | ---: | ---: |
| 4,096 | List alone | 30,919.6 → 29,733.9 | 0.96× | 0.025 → 0.025 | 0.035 → 0.036 |
| 4,096 | List with puts | 28,565.0 → 30,573.9 | 1.07× | 0.030 → 0.025 | 0.038 → 0.038 |
| 4,096 | Put with lists | 352.7 → 351.9 | 1.00× | 2.774 → 2.775 | 4.305 → 4.382 |
| 32,768 | List alone | 97.0 → 11,027.8 | 113.69× | 10.283 → 0.081 | 11.772 → 0.162 |
| 32,768 | List with puts | 87.5 → 10,045.1 | 114.80× | 11.081 → 0.089 | 28.887 → 0.157 |
| 32,768 | Put with lists | 180.5 → 344.7 | 1.91× | 5.082 → 2.735 | 10.800 → 6.014 |
| 131,072 | List alone | 19.1 → 9,357.9 | 489.94× | 48.379 → 0.089 | 157.161 → 0.171 |
| 131,072 | List with puts | 20.9 → 9,884.3 | 472.93× | 45.958 → 0.088 | 117.861 → 0.153 |
| 131,072 | Put with lists | 157.0 → 335.7 | 2.14× | 2.953 → 2.731 | 29.914 → 6.913 |
| | Put alone, 1 client | 333 → 327 | 0.98× | 2.763 → 2.759 | 6.229 → 7.388 |
| | Put alone, 64 clients | 9,706 → 9,677 | 1.00× | 6.328 → 6.309 | 11.019 → 11.843 |

On a miss the server used to fetch the entire directory. When it exceeded the cache budget the next short listing could pay the same cost again. Now a miss here reads at most 33 names, including the one that tells the server more follow. The cache remembers the bounds it covered. Walking a whole cold directory can take more storage round trips, one per page. The large ratios apply to short listings under cache pressure.

Across the seven largest mixed passes, writes ranged from 73.4 to 167.1/s before and 192.1 to 342.3/s after. The first two passes with the change saw p50 write latency of 4.72 to 4.73 ms and p99 of 19.60 to 22.66 ms. The remaining five saw p50 of 2.72 to 2.73 ms and p99 of 6.42 to 7.70 ms. With no listings, median write latency moved less than 1% and p99 rose in both controls.

## Shared conditions on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example guards -- 128 100
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example guards -- 2048 12
```

One gRPC client writes a fresh batch of 100-byte files under a shared `when`. It checks versions of separate input files created in one earlier commit. No operation touches an input. The timed interval includes building the batch and waiting for its durable response. A retry, a change to a checked inode through a hardlink or a change to a name on the path requires a fresh check.

This section and the linked file measurements below compare `6292852` with both core changes using the same examples. Each cell is the median of three runs with fresh prefixes on the Linux desktop's FoundationDB 7.3.79 cluster, one process, single replication and an 8 GiB memory engine. The second pass reversed the order. Latencies cover an entire request. With at most 100 batches per case the reported p99 is the slowest sample in each run.

| Puts | Checks | Puts/s before → after | Ratio | p50 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 0 | 35,050 → 35,311 | 1.01× | 3.554 → 3.529 | 5.295 → 5.039 |
| 128 | 1 | 34,430 → 33,525 | 0.97× | 3.645 → 3.724 | 5.311 → 5.746 |
| 128 | 128 | 23,458 → 29,101 | 1.24× | 5.017 → 3.902 | 8.779 → 8.865 |
| 2,048 | 0 | 61,436 → 59,880 | 0.97× | 33.486 → 34.110 | 35.108 → 36.746 |
| 2,048 | 1 | 65,890 → 64,221 | 0.97× | 31.055 → 31.030 | 33.501 → 35.754 |
| 2,048 | 2,048 | 3,730 → 63,791 | 17.10× | 549.041 → 31.869 | 561.140 → 36.060 |

The largest case used to check 4,194,304 versions per batch. Checking 2,048 once and tracking names and inodes removes most of that work. A single ownership check offers little to save.

## Replacing linked files on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example aliases -- 64 2048 50
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example aliases -- 64 0 100
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example aliases -- 64 0 500
```

One client under a scoped key alternates replacing 64 files in one batch and checking their versions with one `stat_many` by handle. All names share one directory. The cache holds the link sets. Rates count files in each operation's own timed intervals. Replacing values still records the ancestors of every directory holding each file. Looking up handles still checks the caller's scope.

| Extra names per file | Operation | Files/s before → after | Ratio | p50 ms | p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 2,048 | Replace | 3,505 → 18,687 | 5.33× | 14.011 → 3.392 | 39.173 → 4.513 |
| 2,048 | Stat | 39,823 → 909,131 | 22.83× | 1.543 → 0.065 | 2.100 → 0.157 |
| 0 | Replace | 18,671 → 18,340 | 0.98× | 3.371 → 3.390 | 6.125 → 6.188 |
| 0 | Stat | 967,536 → 569,999 | 0.59× | 0.062 → 0.113 | 0.185 → 0.250 |

The short control varied considerably. At 100 rounds, two of three runs after the change saw median stats around 0.11 ms. At 500 rounds one of five baseline runs saw 0.12 ms. In five alternating pairs of 500 rounds, replacements ran at 16,907 → 16,893 files/s (p50 3.469 → 3.450 ms, p99 11.332 → 8.440 ms), and stats at 846,203 → 853,833 files/s (p50 0.065 → 0.064 ms, p99 0.205 → 0.209 ms). That repeat included the subsequent change to FoundationDB reads and an experiment with scheduling cache misses. Both operations here use warm data.

## Old values on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions -- 0
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions -- 1
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions -- 3
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions -- 7
```

As in “Files at different versions on FoundationDB”, each call reads 1,000 values from one of eight directories. The first argument gives the number of earlier 100-byte values for each file. Each replacement has its own commit. The baseline is `2bcbcbb` with the same workload. The comparison changes only how the backend finishes a short page of gets. This section and the next report median cells of three pairs per workload with the second pair reversed on the same Linux desktop and cluster as “Shared conditions on FoundationDB”.

| Old values | Operation | Values/s before → after | Ratio | p50 ms | p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 0 | Snapshot | 5,197,115 → 5,037,443 | 0.97× | 0.179 → 0.186 | 0.404 → 0.341 |
| 0 | List | 758,456 → 709,760 | 0.94× | 1.316 → 1.407 | 1.553 → 1.727 |
| 1 | Snapshot | 512,486 → 3,083,780 | 6.02× | 1.916 → 0.312 | 2.371 → 0.500 |
| 1 | List | 302,614 → 652,305 | 2.16× | 3.101 → 1.507 | 7.749 → 2.101 |
| 3 | Snapshot | 346,031 → 1,410,865 | 4.08× | 2.873 → 0.687 | 3.520 → 1.007 |
| 3 | List | 250,063 → 472,235 | 1.89× | 3.992 → 2.122 | 4.545 → 2.705 |
| 7 | Snapshot | 288,902 → 515,528 | 1.78× | 3.475 → 1.912 | 4.221 → 2.673 |
| 7 | List | 226,340 → 300,459 | 1.33× | 4.333 → 3.308 | 6.717 → 3.941 |

With one old version a 256-row page can answer about 128 gets. The remaining 128 used to take individual calls. Estimating the next page from the first lets most of the remainder fit in one call. Uneven history can fill a follow-up page early too, costing an extra round trip for the individual gets. Each page keeps the original row limit and a 64 KiB target. Large values and long histories can make the backend fall back immediately.

## Interleaved directories on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions -- 0 1
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions -- 0 2
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions -- 0 4
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions -- 0 8
```

The second argument gives the number of directories to write in turn. For example, alternating between two means a listing typically wants every second file by inode. Each request reads one directory. Both builds use the follow-up pages above. The first requires the first differing byte of two keys to increase by one. The second is an intermediate build allowing an increase of up to four. The match always checks the entire key.

| Directories | Operation | Values/s before → after | Ratio | p50 ms | p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Snapshot | 5,476,810 → 5,180,636 | 0.95× | 0.176 → 0.177 | 0.318 → 0.332 |
| 1 | List | 710,234 → 730,698 | 1.03× | 1.404 → 1.362 | 1.706 → 1.655 |
| 2 | Snapshot | 275,351 → 3,054,587 | 11.09× | 3.495 → 0.308 | 4.323 → 0.536 |
| 2 | List | 212,901 → 594,773 | 2.79× | 4.634 → 1.649 | 5.723 → 2.163 |
| 4 | Snapshot | 285,737 → 1,382,057 | 4.84× | 3.487 → 0.703 | 4.004 → 1.137 |
| 4 | List | 214,219 → 519,152 | 2.42× | 4.588 → 1.907 | 6.003 → 2.245 |
| 8 | Snapshot | 284,239 → 289,152 | 1.02× | 3.495 → 3.459 | 4.013 → 3.984 |
| 8 | List | 214,631 → 216,516 | 1.01× | 4.611 → 4.596 | 5.130 → 5.103 |

In another three pairs with no gaps and no history, comparing `2bcbcbb` to both FoundationDB changes together, snapshots ran at 4,993,459 → 5,181,825 values/s and listings at 729,886 → 738,384. The no-history differences varied in both directions.

A second comparison widened the step from four to eight, the setting used in the backend. The workload again interleaves eight directories. To repeat the last two rows, pass `3 8` to `versions`.

| Old values | Operation | Values/s at four → eight | Ratio | p50 ms | p99 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 0 | Snapshot | 286,231 → 609,715 | 2.13× | 3.482 → 1.645 | 3.990 → 2.353 |
| 0 | List | 218,208 → 339,700 | 1.56× | 4.567 → 2.895 | 5.048 → 3.564 |
| 3 | Snapshot | 285,550 → 270,198 | 0.95× | 3.489 → 3.673 | 4.034 → 4.012 |
| 3 | List | 214,932 → 208,096 | 0.97× | 4.645 → 4.798 | 5.141 → 5.272 |

With three old values and eight interleaved directories the page can find only about eight requested values in 256 rows. This costs one speculative read before falling back. Even without old values there was a slow run at a step of eight, with snapshot p99 at 13.558 ms.

## Cold bursts on FoundationDB

```console
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example bursts -- 3 2 cold
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example bursts -- 3 4 cold
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example bursts -- 4 16 cold
scripts/fdb cargo run --release -p inodedb-tests --features fdb --example bursts -- 4 16
```

As in “Bursts on FoundationDB”, a single connection submits all requests together and waits for the last response. A cold run restarts with preload off and warms just the root and parent directory. Every new name requires a lookup. The writer now gathers misses from other submissions at dispatch, so the first round can include every batch already queued within the existing bounds. It adds no timer and never holds a ready group for another round of reads.

Medians of three pairs per case on the Linux desktop's single-process FoundationDB 7.3.79 cluster, with fresh prefixes and the second pair reversed. The two- and four-request runs pinned the benchmark to CPUs 0–7 with the cluster otherwise idle. The first response is the minimum elapsed time in a burst, measured from the same start as every other response. The earlier 16-request runs used the default CPU affinity and predate this extra measurement. Each comparison includes the two core changes in `2bcbcbb` and the parallel FoundationDB pages on both sides. For bursts below 16, the two builds used step limits of four and eight respectively. These requests have too few gets to use a range.

| Requests × puts | Files/s before → after | Batches/txn | p50 ms | p99 ms | First p50 ms | First p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Cold, 1 × 1 | 343 → 345 | 1.00 → 1.00 | 2.826 → 2.826 | 4.612 → 4.368 | 2.826 → 2.826 | 4.612 → 4.368 |
| Cold, 2 × 1 | 354 → 631 | 1.00 → 1.84 | 5.347 → 2.852 | 7.360 → 5.600 | 2.859 → 2.845 | 4.724 → 4.338 |
| Cold, 1 × 2 | 685 → 687 | 1.00 → 1.00 | 2.832 → 2.836 | 4.554 → 4.554 | 2.832 → 2.836 | 4.554 → 4.554 |
| Cold, 4 × 1 | 697 → 1,009 | 2.00 → 2.96 | 5.580 → 2.941 | 7.873 → 6.579 | 2.874 → 2.914 | 4.596 → 4.574 |
| Cold, 16 × 1 | 2,588 → 2,601 | 8.00 → 8.00 | 5.978 → 5.918 | 8.617 → 8.259 | — | — |
| Warm, 16 × 1 | 4,723 → 4,709 | 15.76 → 15.74 | 3.245 → 3.252 | 5.755 → 5.861 | — | — |

How many callers gain depends on how many submissions have reached the writer. With sixteen cold requests, the first read typically left before all sixteen arrived, and the burst still took two commits. A separate experiment held a ready group for one more round of name lookups. That raised throughput from 2,591 to 4,584 files/s but increased first-response p50 from 2.955 to 3.301 ms and p99 from 5.285 to 5.502 ms. The writer keeps sending ready groups immediately.

In a separate control, `ops 7 fdb put` on `6292852` and the build with the shared conditions, linked file lookups and parallel pages gave 336 → 336 puts/s at one client (p50 2.763 → 2.762 ms, p99 6.680 → 6.335 ms) and 8,731 → 8,694 at 64 clients (p50 7.006 → 7.007 ms, p99 13.408 → 13.045 ms). Those runs preceded the wider steps and cold burst change.

## Expiring records

```console
scripts/bench/run
cargo run --release -p inodedb-tests --example expiry --features rocksdb,fdb -- 60 60 lionturtle
```

Every batch leaves a request record. Once records reach `request_ttl`, each group deletes as many as it writes under steady load. The default lifetime is 10 minutes. Here 64 clients each commit one file per batch for 60 seconds with a 60-second lifetime, then continue for another 60 seconds as records expire.

### Request expiry on EC2 with v0.3.0

| Backend | Before, /s | p50 ms | p99 ms | While expiring, /s | p50 ms | p99 ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| memory | 32,685 | 1.95 | 2.44 | 29,288 | 2.17 | 2.66 | −10% |
| SQLite | 23,502 | 2.73 | 3.81 | 19,920 | 2.98 | 20.75 | −15% |
| RocksDB | 29,460 | 2.18 | 2.76 | 26,734 | 2.40 | 3.03 | −9% |
| lionturtle | 32,131 | 2.00 | 2.51 | 29,957 | 2.13 | 2.68 | −7% |
| FoundationDB | 17,820 | 3.55 | 4.11 | 15,519 | 4.08 | 4.89 | −13% |

All 64 clients share one gRPC connection in this benchmark. The initial rate can differ from the five-second put test, which uses one connection per client. This run measures one minute per phase. SQLite had the largest change in p99, from 3.81 to 20.75 ms.

### Request expiry on Latitude.sh

| Backend | Before, /s | p50 ms | p99 ms | While expiring, /s | p50 ms | p99 ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| memory | 44,989 | 1.42 | 2.22 | 41,549 | 1.54 | 2.62 | −8% |
| SQLite | 26,824 | 2.37 | 4.81 | 21,007 | 2.68 | 27.36 | −22% |
| RocksDB | 37,156 | 1.71 | 2.44 | 32,753 | 1.95 | 2.80 | −12% |
| lionturtle | 40,297 | 1.58 | 2.26 | 36,872 | 1.72 | 2.53 | −8% |
| FoundationDB | 19,663 | 3.31 | 3.97 | 16,423 | 3.88 | 4.62 | −16% |

- RocksDB falls 12% and lionturtle 8%, to 32,800 and 36,900 batches a second with p99 under 3 ms. Each group names every key it deletes, so it reads nothing and leaves no range tombstones.
- Range deletes would cost far more here. With one per record, RocksDB fell 94%, with p99 at 130 ms, and a profile put over 40% of its CPU in the fragmented range tombstones each read rebuilds. lionturtle, which reads a range to clear it, fell 32%.
- SQLite falls 22%, with p99 at 27 ms, FoundationDB 16% and memory 8%.
- A 10-minute lifetime leaves more records to delete, and older ones, which these 60 seconds don't measure.

## Sustained puts

```console
/usr/bin/time -v target/release/examples/ops 120 lionturtle put
```

Two minutes of puts from one client, then two from 64, each backend in its own process, on commits `eeca4a0` and `eb1a018` on Latitude.sh. Peak memory is the whole process's: the server and the benchmark's clients. At 64 clients:

| Backend | Puts/s at eeca4a0 | Puts/s now | p99 ms at eeca4a0 | p99 ms now | Peak GiB at eeca4a0 | Peak GiB now |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| memory | 72,927 | 74,763 | 1.281 | 1.249 | 21.9 | 15.6 |
| SQLite | 29,756 | 30,154 | 2.866 | 2.809 | 8.9 | 2.2 |
| RocksDB | 67,945 | 68,976 | 1.237 | 1.245 | 10.3 | 3.7 |
| lionturtle | 65,947 | 75,581 | 1.509 | 1.430 | 10.3 | 5.6 |

Three changes separate the columns:

- **A cached value held its request's buffer.** The decoder hands a put's value over as a slice of the request's buffer, 8 KiB or more, and the cache kept the slice: 300 bytes charged and 8 KiB held, about 7 GiB at the default 256 MiB of values. The server now copies the value out. Peak memory fell by 5 to 7 GiB on every backend. Each request's buffer had also come from a fresh page, which the kernel zeroes: 3.4% of all CPU samples in a profile of puts on lionturtle, beside 2.6% in the allocator beneath the decoder.
- **The server keeps the memory it frees.** mimalloc returned it to the kernel a second after it came free, on whichever thread allocated next. lionturtle 0.5.3 kept its memtable in millions of allocations and freed them all at each checkpoint, every four seconds under this load. `perf` found commits after a checkpoint inside `madvise` for 4 to 40 ms, splitting huge pages, and the commits after them took 3 to 6 page faults each to map the memory again. With purging off and nothing else changed, on another machine of this type, lionturtle ran these two minutes at 74,109 puts a second against 67,001, and its slowest commit took 4.0 ms against 27.0. RocksDB's memtable sits in an arena of its own, outside the allocator, and moved from 68,324 to 68,905. A 10-second delay recovered a third of the gain, and turning huge pages off alone none.
- **lionturtle 0.6.0.** It keeps a memtable's memory to itself and reuses it for the next, writes each log segment whole before the segment takes writes, and copies what a write gives it, so InodeDB passes a group's keys and values where they lie. With the two changes above and lionturtle 0.5.3, these two minutes ran at 72,148 puts a second. Over 30 seconds of puts, the mean commit fell from 214 µs on 0.5.3 to 175 to 180, its p99 from 330 to 341 µs to 275 to 280, and its p99.9 from 484 to 514 µs to 357 to 363. A new store on 0.5.3 also zero-filled its log as it went: its first rotation held a commit 6 to 9 ms, and a log write that overlapped a fill took 219 µs at the median against 46.

What they leave:

- **lionturtle leads RocksDB by 10% over two minutes,** where it trailed by 3%, and matches the memory backend, whose own maps grow through the run.
- **The writer's task bounds these rates, on every backend.** At 64 clients a group of 32 puts carries 257 writes and 13 KB. lionturtle commits it in 178 to 182 µs at the median and RocksDB in 264 to 266, of which about 160 is one thread's inserts into its memtable. A commit is in flight 48% of the time on lionturtle while the writer's task is busy 79%. On 0.5.3, a prototype that ran lionturtle's inserts on other threads beside the log's write cut its commit from 229 to 148 µs, and the rate rose not at all. In a profile of that run, lionturtle's commits took 8.6% of the process's CPU samples and the writer's task 13.3%; HTTP/2, the codec and the runtime's scheduling took 62.6%, clients included.
- **A thread of the store's own for commits** shortens lionturtle's mean commit from 175 to 180 µs to 154 to 160 and one client's put by 2% to 4%, and leaves 64 clients' rate where it was. InodeDB runs commits on the runtime's blocking pool.

## Network storage

```console
scripts/bench/run
```

On EC2, with every store on the instance's local NVMe, then on the gp3 volume. Grouping hides most of a sync's cost: gp3's syncs take 39 times as long, and cost RocksDB 61% of its puts, SQLite 67% and FoundationDB 48%.

Operations a second:

| Operation | Device | Clients | memory | SQLite | RocksDB | FoundationDB |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| put a new 100-byte file | NVMe | 64 | 71,769 | 35,985 | 62,314 | 19,638 |
| put a new 100-byte file | gp3 | 64 | 70,188 | 11,972 | 24,504 | 10,292 |
| rename a file | NVMe | 64 | 81,029 | 40,099 | 64,141 | 18,048 |
| rename a file | gp3 | 64 | 79,201 | 12,543 | 27,345 | 10,757 |
| nine stats for each put | NVMe | 64 | 301,852 | 252,981 | 287,955 | 159,879 |
| nine stats for each put | gp3 | 64 | 305,683 | 79,909 | 178,007 | 114,473 |

Latency in ms, p50 for one client and p99 for 64:

| Operation | Device | Latency | memory | SQLite | RocksDB | FoundationDB |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| put a new 100-byte file | NVMe | one client, p50 | 0.046 | 0.172 | 0.090 | 1.004 |
| put a new 100-byte file | gp3 | one client, p50 | 0.046 | 1.124 | 0.758 | 2.220 |
| rename a file | NVMe | one client, p50 | 0.043 | 0.165 | 0.095 | 1.006 |
| rename a file | gp3 | one client, p50 | 0.043 | 1.029 | 0.762 | 2.202 |
| put a new 100-byte file | NVMe | 64 clients, p99 | 1.258 | 3.753 | 1.405 | 3.764 |
| put a new 100-byte file | gp3 | 64 clients, p99 | 1.287 | 9.816 | 4.035 | 7.159 |
| rename a file | NVMe | 64 clients, p99 | 1.036 | 2.268 | 1.209 | 4.185 |
| rename a file | gp3 | 64 clients, p99 | 1.054 | 11.360 | 2.675 | 6.731 |
| nine stats for each put | NVMe | 64 clients, p99 | 0.545 | 2.025 | 0.790 | 3.483 |
| nine stats for each put | gp3 | 64 clients, p99 | 0.540 | 7.639 | 2.553 | 5.135 |

Batches a second through the group commit benchmark, with p50 and p99 in ms:

| Backend | Commit | Clients | NVMe | p50 | p99 | gp3 | p50 | p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| SQLite | one per group | 1 | 6,532 | 0.16 | 0.34 | 908 | 1.09 | 1.40 |
| SQLite | grouped | 1 | 6,458 | 0.16 | 0.25 | 907 | 1.09 | 1.45 |
| SQLite | one per group | 16 | 9,258 | 1.71 | 2.39 | 948 | 16.94 | 17.96 |
| SQLite | grouped | 16 | 27,212 | 0.57 | 0.96 | 4,390 | 3.69 | 4.66 |
| SQLite | one per group | 128 | 8,785 | 14.54 | 16.60 | 934 | 137.08 | 144.08 |
| SQLite | grouped | 128 | 25,794 | 5.12 | 6.77 | 15,872 | 8.14 | 16.24 |
| RocksDB | one per group | 1 | 10,913 | 0.08 | 0.28 | 1,325 | 0.75 | 0.88 |
| RocksDB | grouped | 1 | 11,930 | 0.08 | 0.16 | 1,333 | 0.75 | 0.92 |
| RocksDB | one per group | 16 | 18,597 | 0.84 | 1.08 | 1,415 | 11.29 | 12.22 |
| RocksDB | grouped | 16 | 34,232 | 0.46 | 0.77 | 10,075 | 1.58 | 1.91 |
| RocksDB | one per group | 128 | 16,770 | 7.49 | 9.57 | 1,414 | 91.03 | 92.93 |
| RocksDB | grouped | 128 | 30,582 | 4.27 | 5.53 | 23,554 | 5.69 | 8.00 |
| FoundationDB | one per group | 1 | 992 | 1.00 | 1.09 | 748 | 1.47 | 1.69 |
| FoundationDB | grouped | 1 | 994 | 1.00 | 1.09 | 736 | 1.49 | 1.67 |
| FoundationDB | one per group | 16 | 994 | 16.08 | 16.57 | 920 | 17.17 | 19.87 |
| FoundationDB | grouped | 16 | 7,936 | 2.01 | 2.25 | 4,576 | 3.48 | 3.94 |
| FoundationDB | one per group | 128 | 994 | 128.72 | 129.60 | 910 | 139.97 | 151.15 |
| FoundationDB | grouped | 128 | 24,883 | 5.03 | 7.74 | 16,783 | 7.53 | 9.88 |

- gp3 multiplies one client's put by 8.4 on RocksDB, 6.5 on SQLite and 2.2 on FoundationDB.
- At 128 clients on gp3, where each sync costs most, grouping multiplies throughput by 17 to 18.

## Idle states

```console
scripts/bench/run
```

Measured on EC2, whose cores offer C1, C1E and C6, with C6 taking 190 µs to leave. The metal machine's kernel offers no idle states to manage, so these runs alone show what they cost. A thread woken on a core in C6 pays that before it runs, so each hop between threads cost about 92 µs on average with the instance's default states, and a request makes several. The server asks for shallow idle states by holding `/dev/cpu_dma_latency` at a microsecond, which forbids C1E and C6 while it runs (`shallow_idle`, on by default; it needs root or a device rule, and says so in its log without them). The benchmark's server runs in-process, so `scripts/bench/run` sets the same limit through sysfs, then makes a last pass on local NVMe with the default states.

Default states, then C1 alone:

| Measure | memory | SQLite | RocksDB | FoundationDB |
| --- | ---: | ---: | ---: | ---: |
| stat, one client, p50 ms | 0.032 → 0.023 | 0.032 → 0.023 | 0.032 → 0.023 | 0.032 → 0.023 |
| list, one client, p50 ms | 0.071 → 0.062 | 0.074 → 0.062 | 0.070 → 0.061 | 0.076 → 0.062 |
| stat, 64 clients, /s | 328,826 → 440,140 | 309,778 → 438,301 | 352,105 → 436,641 | 422,208 → 436,267 |
| put, one client, p50 ms | 0.316 → 0.046 | 1.013 → 0.172 | 0.798 → 0.090 | 3.095 → 1.004 |
| put, 64 clients, /s | 57,784 → 71,769 | 25,578 → 35,985 | 31,509 → 62,314 | 9,755 → 19,638 |
| cold stat, 16 clients, /s | 49,936 → 124,443 | 67,008 → 88,616 | 75,113 → 102,762 | 8,249 → 28,107 |

- A read the cache holds wakes no thread inside the server, so one client's stat takes only 1.4 times as long under the default states. A commit hops to a blocking thread and back, so a put on RocksDB takes 9 times as long.
- FoundationDB's processes wake each other on every commit, so the default states cost it half its commit throughput and three times its latency.
- The default states explain why the memory backend's cold reads once ran at half SQLite's on this instance and at twice SQLite's on a Mac. They take memory's cold stats from 124,443 a second to 49,936, and SQLite's only from 88,616 to 67,008: memory's threads do the least work per read, so they sleep most.

## Failover

```console
cargo run --release -p inodedb-tests --example failover --features fdb -- 5
```

A writer and a standby share a store. Eight clients that know only the standby's address commit one file per batch, following `NotWriter` to the writer; the writer's server stops mid-load, five times for each lease, as a killed process does: its runtime ends at once, closing its connections without releasing its lease. Failover is the time from the kill to the first answer after it; the client gap is the longest any client waited between answers. A host or network failure leaves connections open, so clients there also wait out their attempt timeout before they look for the new writer.

### Failover on EC2 with v0.3.0

| Backend | Lease | Takeover wait ms | Fastest s | Median s | Longest client gap s |
| --- | --- | ---: | ---: | ---: | ---: |
| memory | default | 6,000 | 6.03 | 6.24 | 9.65 |
| memory | 600 ms lease | 800 | 0.81 | 0.92 | 3.90 |
| FoundationDB | default | 6,000 | 6.14 | 6.25 | 9.21 |
| FoundationDB | 600 ms lease | 800 | 0.85 | 0.91 | 3.89 |

### Failover on Latitude.sh

| Backend | Lease | Takeover wait ms | Fastest s | Median s | Longest client gap s |
| --- | --- | ---: | ---: | ---: | ---: |
| memory | default | 6,000 | 6.01 | 6.13 | 9.28 |
| memory | 600 ms | 800 | 0.85 | 0.92 | 3.88 |
| FoundationDB | default | 6,000 | 6.12 | 6.29 | 9.56 |
| FoundationDB | 600 ms | 800 | 0.90 | 0.92 | 3.67 |

- Failover is the takeover wait, the lease plus the margin, and about 200 ms more: the standby reads the head every 100 ms, then reads the store and commits its claim. Its cache is warm, so the first batches after the takeover read little.
- A client's gap runs about 3 seconds past failover, since it backs off between tries, up to 2 seconds a try, while the standby still sends it to the dead writer.
- The lease trades failover against clock trust: the margin must cover how far two servers' clocks drift apart over a lease, and the writer renews every second however idle.
- A clean stop releases the store, so a standby takes over at once.

## Footprint

```console
cargo run --release -p inodedb-tests --example footprint
```

What state costs. Log and storage bytes come from the harness's writer over the memory backend; the tree's directories are three deep, and each batch carries a request id. Memory counts the bytes allocations ask for, for the writer alone, over 200,000 batches each adding one item, against storage that keeps nothing, beside what its cache charges for them. Each key is one of 50,000 that an admin key mints, measured while they live and again once they have expired and the writer has deleted them. Each cached record is 200,000 of its kind filled into an empty cache. The undo is what a subscriber holding a snapshot open keeps beyond one without, over 10,000 replaced values, beside what the `undo_bytes` budget charges for it.

| Batch | Log entry bytes | Tree and record bytes |
| --- | ---: | ---: |
| put a new 100-byte file | 57 | 223 |
| replace its value | 43 | 202 |
| mkdir | 63 | 84 |
| rename a file across directories | 74 | 53 |
| unlink a file | 67 | 42 |

| State | Held | Charged |
| --- | ---: | ---: |
| Live request record, in the writer's memory | 98 | none |
| Cached empty file: inode, entry, back-pointer and value | 910 | 983 |
| Live key with a TTL, in the writer's memory | 225 | none |
| Key minted by a key, once expired and deleted | 0 | none |
| Snapshot undo per replaced value | 162 | 160 |

| Cached record | Held | Charged |
| --- | ---: | ---: |
| Inode record | 247 | 250 |
| Empty directory | 188 | 570 |
| Directory of one 7-byte name | 651 | 657 |
| Directory with one cached range | 1,111 | 1,823 |
| Disjoint range with one name | 163 | 229 |
| 7-byte name in a large directory | 86 | 87 |
| File's one link, by a 7-byte name | 446 | 447 |
| Empty value | 188 | 200 |
| 100-byte value | 288 | 300 |

- The log stays small: varint-coded effects and ancestor chains, no values. Even an hour of it at 1,000 batches a second is about 216 MB.
- The writer keeps only a live record's id, and a retry reads the record from storage, so a large batch's result costs no memory while its record lives.
- A cached file holds 910 bytes, mostly map nodes and eviction bookkeeping, and the cache charges 983, so the default `tree_bytes` of 1 GiB holds about a million files in at most 1 GiB.
- Each charge covers what its record holds. A directory's first name allocates a node of its map, which the directory's charge covers, so an empty directory is charged three times what it holds.
- The undo budget charges what a record holds, so 64 MiB of `undo_bytes` is 64 MiB of memory.

## Path resolution

```console
cargo run --release -p inodedb-tests --example resolve
```

A six-level path, every level a directory of 1,001 cached entries, resolved through the cache 2,000,000 times; then the same file read by handle, and a handle's MAC made and checked, 2,000,000 times each.

| Operation | Mac, at 05703a0 | Metal |
| --- | ---: | ---: |
| Resolve the path to its inode | 197 ns | 149 ns |
| `Stat` through the query engine | 194 ns | 155 ns |
| `Stat` by handle under a key rooted five levels up | 75 ns | 66 ns |
| Make a handle's MAC and check it | 30 ns | 109 ns |

Resolution walks one map per level, so its cost grows with depth and the logarithm of each directory's size, and a rename costs the same whatever lies beneath. A read by handle skips resolution and follows the file's back-pointer and its directories' parents up to the key's root instead, well under the design's estimate of a microsecond. The server makes a MAC for each handle it sends and checks one for each it receives: one AES-256 block.

## Revocation

```console
cargo run --release -p inodedb-tests --example revoke
```

Keys minted under one admin key, through the harness's writer over the memory backend, revoked in one commit by revoking the admin key or by removing the directory every key is rooted at. The last column mints them each with the same TTL under an admin key that never expires, and times the writer's deletions once they expire: a thousand keys to a commit, each commit sent as the one before lands. Four runs stayed within 5% of one another; the table is the last.

| Keys | Revoke the minter | Remove their root | Delete them once expired |
| ---: | ---: | ---: | ---: |
| 4,000 | 1.9 ms | 1.8 ms | 1.5 ms |
| 16,000 | 8.6 ms | 8.1 ms | 6.4 ms |
| 64,000 | 44.8 ms | 49.6 ms | 33.3 ms |

Deleting an expired key costs the writer about half a microsecond. Finding that none is due reads the first entry of an index ordered by expiry.

Revocation follows each key's minted keys through an index, so its cost grows with the keys it revokes. A store holds at most 100,000 keys, so revoking all of them fits one commit.

## Detaching beside many keys

```console
cargo run --release -p inodedb-tests --example detach
```

Tenants, each a directory with two keys rooted at it, through the harness's writer over the memory backend, with the freeing that follows each commit: the median of 20 commits. One commit removes 50 empty directories under one tenant, none of them a key's root. The other removes one tenant, which is a key's root. The first row holds no keys.

| Tenants | Keys | Removing 50 directories | Removing a tenant |
| ---: | ---: | ---: | ---: |
| 10,000 | 0 | 0.19 ms | 0.01 ms |
| 1,000 | 2,000 | 0.19 ms | 0.10 ms |
| 10,000 | 20,000 | 0.21 ms | 1.10 ms |
| 50,000 | 100,000 | 0.21 ms | 5.99 ms |

The 50 directories lie outside the cover, the directories that hold or lie above a key's root, so their commit looks at no key and costs the same beside any number of keys. A tenant lies inside it, so its commit searches: it follows each directory a key is rooted at up to the tree's root once, about 110 ns a root, whatever the commit detaches. A writer's first detach searches too, whatever it removes, and leaves the cover.

These runs kept every record cached. From a cold cache the search asks for every record it lacks in one round per level (`keys::a_detach_reads_the_key_roots_a_cold_cache_lacks_in_rounds`: 9 rounds for 300 roots).

## Freeing a subtree

```console
cargo test --release -p inodedb-sim --test ops a_large_subtree_frees_in_bounded_commits
```

A restarted writer, its cache empty, frees a detached subtree of 2,803 inodes: 2,500 files in one directory and 300 empty directories in another. The count is of storage round trips, each carrying any number of reads.

| Reads per round | Commits | Round trips |
| --- | ---: | ---: |
| Each directory's entries, then everything freeing them needs | 3 | 14 |
| One fact, as the freeing first finds it missing | 3 | 5,611 |

The writer frees subtrees only when it has nothing else to do, but a batch that arrives meanwhile waits until the commit being prepared has read what it needs. At about a millisecond per FoundationDB round trip, gathering each directory's reads keeps that wait to a few milliseconds rather than seconds.

## Freeing and claiming across tenants

```console
cargo run --release -p inodedb-tests --example claims
```

Tenants through the harness's writer over the memory backend, each a directory `tenants/tN` holding one part, `store/aa/table/part`, of 20 files, so six directories lie between a file and the tree's root. The run removes every tenant's part, 50 to a commit, and times each commit with the freeing that follows. It then claims up to 60 entries under one tenant's root and acknowledges them, for 20 tenants spread across the queue, and reports the median. "Before" is commit be669f1.

| Tenants | Queue entries | | Queue bytes an entry | One commit removing 50 parts | Reads for a claim | A claim and its acknowledgement |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 100 | 2,100 | Before | 29 | 2.95 ms | 2 | 0.227 ms |
| | | Now | 184 | 4.98 ms | 2 | 0.068 ms |
| 1,000 | 21,000 | Before | 31 | 2.80 ms | 21 | 1.899 ms |
| | | Now | 186 | 4.71 ms | 2 | 0.088 ms |
| 10,000 | 210,000 | Before | 35 | 2.97 ms | 205 | 29.070 ms |
| | | Now | 190 | 5.38 ms | 2 | 0.126 ms |

A claim under a tenant's root reads that root's part of the queue and then the entries it names: two reads, whatever the queue holds for other tenants. Before, it read the whole queue, a page of 1,024 entries at a time. The queue's keys under directories cost the removal: each freed inode writes a key of 26 bytes under each of the six directories above it, so a queued entry takes 5.4 times the bytes, and a commit that removes 50 parts, 1,050 inodes, takes 1.8 times as long in the writer. The freeing itself went from 50 commits, one for each part, to two of at most 1,000 inodes.

## A housekeeping pass over tenants' tables

```console
cargo run --release -p inodedb-server -- --config inodedb.toml --init-key admin.key
cargo run --release -p inodedb-tests --example housekeep -- setup http://127.0.0.1:7070 admin.key keys.txt 10000 8
cargo run --release -p inodedb-tests --example housekeep -- pass http://127.0.0.1:7070 admin.key keys.txt 32
```

10,000 tenants on one SQLite store on the Linux desktop's drive, about 4 million inodes in the shape a ClickHouse disk gives them: a tenant has a key and two tables of ten parts, a part of one table holds 11 files, and a part of the other holds 13 files and a directory of 10. `setup` ran once and each pass started from a copy of its store with a server just started. A pass housekeeps every tenant once, a fixed number at a time: each housekeep holds a lease, removes eight parts of a table and their claim files in one commit, then lists the free queue, claims and acknowledges until a round claims nothing. The pass removes 160,000 parts. "Before" is commit 1191cde. Both servers carried a stack sampler and counters of what the writer's queue spends its time on.

| Housekeeps in flight | | Parts removed a second | Server cores | Runs of a freeing commit | A freeing commit holds the queue | Freeing level after the pass |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 16 | Before | 573 | 1.25 to 1.29 | 40 | 37 ms | at once |
| | Now | 1,404 | 1.44 to 1.53 | 4 | 8 ms | 8 s |
| 32 | Before | 307 | 1.11 to 1.16 | 53 | 220 ms | 288 s |
| | Now | 2,639 | up to 2.08 | 2 to 3 | 12 ms | 46 s |

A freeing commit runs again after each round of reads it waits for, and batches wait behind it meanwhile. Before, a part that held a directory asked for that directory's listing only once every earlier part in the commit had its records, so such parts advanced one at a time, two rounds each. While freeing kept level a commit freed about 700 inodes in 40 runs. At 32 in flight housekeeping detached more than that pace freed, every commit became a full one of 53 runs and 206 ms of CPU, and freeing fell to 4,100 inodes a second with the batches queued behind it: twice the housekeeps removed half the parts. Now the directories inside every part of a commit ask in the same rounds, and a commit takes two to four runs.

A listing of the free queue reports how far freeing has reached under its root. Before, it scanned every detached subtree waiting, 0.22 ms a call with 50,000 and 0.45 ms with 100,000; with the first cost gone and 40,000 to 70,000 subtrees waiting, these listings took 15% to 42% of the writer's time. Now the writer counts the subtrees waiting under each directory and a listing takes one lookup.

## What FoundationDB charges small keys

```console
scripts/fdb cargo test --release -p inodedb-storage-conformance --features fdb --test fdb what_foundationdb_charges_small_keys -- --ignored --nocapture
```

FoundationDB 7.3.79 in the test container, a store whose prefix holds 32 bytes, with one more for the tree. The run finds the most sets, and the most clears, of keys of one length that a transaction commits, and divides FoundationDB's 10,000,000 bytes by it.

| Key bytes | A set | A clear |
| ---: | ---: | ---: |
| 26 | 243 bytes | 302 bytes |
| 34 | 268 bytes | 334 bytes |
| 100 | 465 bytes | 599 bytes |

FoundationDB counts a key three times over when set, once written and twice in the range that guards it from conflicts, and four times when cleared, each time with the store's prefix, and 66 bytes more for each write: 3 × (26 + 33) + 66 = 243. The backends' own limit counts the key once, so a transaction of 80,000 sets of 26-byte keys, 2 MB by that count, is refused. The writer sizes its groups, and refuses a batch, by `WriteSet::charged`, which counts as FoundationDB does with 72 bytes a write and room for a prefix of 16 bytes: `fdb::small_keys_fit_a_transaction_as_they_are_charged`.
