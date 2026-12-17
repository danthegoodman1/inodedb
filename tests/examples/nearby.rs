//! The same thousand consecutive files per snapshot, cold stat and listing.
//! A final pass creates a thousand more in each cold directory.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby
//!
//! Pass a duration in seconds to run storage reads and single puts together.
//! The second argument sets the number of readers, one by default.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- 6
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- 6 16
//!
//! Start with `--links` to scan back-pointers instead of reading inodes.
//! The cold passes change modes, replace values and unlink the files.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- --links
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example nearby -- --links 6 16

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use inodedb::{Client, Op};
use inodedb_core::keys::{self, KeyRange, KvRead, KvResult};
use inodedb_core::writer::Config;
use inodedb_storage::Storage;
use inodedb_storage_conformance::Backend;
use std::time::{Duration, Instant};

const KEY: &str = "0000000000000001.0123456789abcdef";
const DIRS: usize = 100;
const MIXED_DIRS: usize = 20;
const FILES: usize = 1_000;

fn path(dir: usize, file: usize) -> String {
    format!("d{dir}/f{file:04}")
}

async fn create(db: &Client, dir: usize, start: usize) {
    let ops = (start..start + FILES).map(|i| Op::put(path(dir, i), vec![7; 100]).create());
    let commit = db.commit(ops).await.expect("commits");
    assert!(commit.committed && commit.all_applied());
}

async fn snapshot(store: &impl Storage, first: u64, dir: usize, links: bool) {
    let base = first + (dir * FILES) as u64;
    let reads = (base..base + FILES as u64).map(|ino| {
        if links {
            KvRead::Scan {
                range: KeyRange::prefix(keys::backptr_prefix(ino)),
                limit: usize::MAX,
            }
        } else {
            KvRead::Get(keys::inode(ino))
        }
    });
    let results = store.snapshot_read(reads.collect()).await.expect("reads");
    assert_eq!(results.len(), FILES);
    if links {
        assert!(
            results
                .iter()
                .all(|r| matches!(r, KvResult::Scan(pairs) if pairs.len() == 1))
        );
    } else {
        assert!(results.iter().all(|r| matches!(r, KvResult::Get(Some(_)))));
    }
}

fn report(case: &str, mut samples: Vec<Duration>, width: usize, elapsed: Option<Duration>) {
    samples.sort_unstable();
    let ms = |p: usize| samples[p * samples.len() / 100].as_secs_f64() * 1_000.0;
    let elapsed = elapsed.unwrap_or_else(|| samples.iter().sum());
    let rate = (samples.len() * width) as f64 / elapsed.as_secs_f64();
    println!("| {case} | {rate:.0} | {:.3} | {:.3} |", ms(50), ms(99));
}

// Keep one snapshot per reader and one put outstanding. The readers use
// a separate storage handle and ask for the latest version on each round.
async fn mixed(
    store: impl Storage + Clone,
    db: &Client,
    first: u64,
    duration: Duration,
    clients: usize,
    links: bool,
) {
    db.commit([Op::mkdir("p")])
        .await
        .expect("makes a directory");
    let started = Instant::now();
    let until = started + duration;
    let mut readers = tokio::task::JoinSet::new();
    for client in 0..clients {
        let store = store.clone();
        readers.spawn(async move {
            let mut samples = Vec::new();
            while Instant::now() < until {
                let sent = Instant::now();
                snapshot(&store, first, (client + samples.len()) % MIXED_DIRS, links).await;
                samples.push(sent.elapsed());
            }
            samples
        });
    }
    let mut writes = Vec::new();
    while Instant::now() < until {
        let sent = Instant::now();
        let op = Op::put(format!("p/f{}", writes.len()), vec![7; 100]).create();
        let commit = db.commit([op]).await.expect("commits");
        assert!(commit.committed && commit.all_applied());
        writes.push(sent.elapsed());
    }
    let mut reads = Vec::new();
    while let Some(done) = readers.join_next().await {
        reads.extend(done.expect("reader finishes"));
    }
    let elapsed = Some(started.elapsed());
    report("snapshot_read", reads, FILES, elapsed);
    report("put", writes, 1, elapsed);
}

fn main() {
    inodedb_server::keep_freed_memory();
    let mut args = std::env::args().skip(1).peekable();
    let links = args.next_if_eq("--links").is_some();
    let duration = args.next().map(|s| {
        let seconds = s.parse().expect("seconds");
        assert!(seconds > 0);
        Duration::from_secs(seconds)
    });
    let clients = args
        .next()
        .map_or(1, |s| s.parse::<usize>().expect("readers"));
    assert!(clients > 0);
    let mut runtime = if duration.is_some() {
        let mut builder = tokio::runtime::Builder::new_multi_thread();
        builder.worker_threads(2);
        builder
    } else {
        tokio::runtime::Builder::new_current_thread()
    };
    runtime
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(run(duration, clients, links));
}

async fn run(duration: Option<Duration>, clients: usize, links: bool) {
    #[cfg(feature = "fdb")]
    let store = inodedb_storage_conformance::backends::Fdb::new().fresh();
    #[cfg(not(feature = "fdb"))]
    let store = inodedb_storage_conformance::backends::Mem.fresh();
    let start = || {
        inodedb_server::start(
            store.clone(),
            KEY,
            Config {
                preload: false,
                ..Config::default()
            },
        )
    };
    let server = start().await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("connects");
    let dirs = if duration.is_some() { MIXED_DIRS } else { DIRS };
    db.commit((0..dirs).map(|i| Op::mkdir(format!("d{i}"))))
        .await
        .expect("creates the directories");
    for dir in 0..dirs {
        create(&db, dir, 0).await;
    }
    let first = db.stat(path(0, 0)).await.expect("first file").handle.ino;
    println!("| Operation | Files/s | p50 ms | p99 ms |");
    println!("| --- | ---: | ---: | ---: |");
    if let Some(duration) = duration {
        mixed(store, &db, first, duration, clients, links).await;
        server.stop().await;
        return;
    }
    server.stop().await;
    let writer = store.for_writer();
    // As on a running writer, the first round already has a read version.
    writer
        .snapshot_read(vec![KvRead::Get(keys::head())])
        .await
        .expect("reads the head");
    let mut samples = Vec::new();
    for dir in 0..DIRS {
        let sent = Instant::now();
        snapshot(&writer, first, dir, links).await;
        samples.push(sent.elapsed());
    }
    report("snapshot_read", samples, FILES, None);

    // Restart between passes so each starts with a cold cache.
    let cases = if links {
        ["set_mode", "replace", "unlink"]
    } else {
        ["stat_many", "list_with_values", "create"]
    };
    for case in cases {
        let server = start().await;
        let db = Client::connect(server.endpoint(), KEY)
            .await
            .expect("connects");
        db.stat("d0").await.expect("writer ready");
        let mut samples = Vec::new();
        for dir in 0..DIRS {
            let sent = Instant::now();
            match case {
                "stat_many" => {
                    let files = (0..FILES).map(|i| path(dir, i));
                    let stats = db.stat_many(files).await.expect("stats");
                    assert_eq!(stats.len(), FILES);
                    assert!(stats.iter().all(Result::is_ok));
                }
                "list_with_values" => {
                    let list = db.list_with_values(format!("d{dir}")).await.expect("lists");
                    assert_eq!(list.entries.len(), FILES);
                    assert!(list.entries.iter().all(|e| e.value.is_some()));
                }
                "create" => create(&db, dir, FILES).await,
                _ => {
                    let ops = (0..FILES).map(|i| match case {
                        "set_mode" => Op::set_mode(path(dir, i), 0o600),
                        "replace" => Op::put(path(dir, i), vec![9; 100]).replace(),
                        "unlink" => Op::unlink(path(dir, i)),
                        _ => unreachable!(),
                    });
                    let commit = db.commit(ops).await.expect("commits");
                    assert!(commit.committed && commit.all_applied());
                }
            }
            samples.push(sent.elapsed());
        }
        report(case, samples, FILES, None);
        server.stop().await;
    }
}
