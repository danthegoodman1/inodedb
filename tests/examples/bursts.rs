//! Throughput and latency when one client has several puts ready at once.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --example bursts --features fdb -- 5 16
//!
//! Arguments are seconds per case and files per burst. Add `cold` to
//! restart before the run so every new name needs a lookup. Without the fdb
//! feature this runs on memory. The client shares one connection and waits
//! for the whole burst before starting another.

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use inodedb::{Client, Op};
use inodedb_core::keys::{self, KvRead, KvResult};
use inodedb_core::types::MAX_OPS;
use inodedb_core::writer::{Config, Head};
use inodedb_storage::Storage;
use inodedb_storage_conformance::Backend;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

const KEY: &str = "0000000000000001.0123456789abcdef";

// The version counts batches and the beat counts storage commits, including
// any background work. Read both outside the timed interval.
async fn head(store: &impl Storage) -> Head {
    let mut results = store
        .snapshot_read(vec![KvRead::Get(keys::head())])
        .await
        .expect("reads the head");
    let Some(KvResult::Get(Some(bytes))) = results.pop() else {
        panic!("the writer has committed");
    };
    Head::decode(&bytes).expect("a head")
}

async fn measure<S: Storage + Clone>(
    store: S,
    duration: Duration,
    requests: usize,
    puts: usize,
    cold: bool,
) {
    let server = inodedb_server::start(store.clone(), KEY, Config::default()).await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("connects");
    db.commit([Op::mkdir("t")])
        .await
        .expect("makes the directory");
    let (server, db) = if cold {
        server.stop().await;
        let config = Config {
            preload: false,
            ..Config::default()
        };
        let server = inodedb_server::start(store.clone(), KEY, config).await;
        let db = Client::connect(server.endpoint(), KEY)
            .await
            .expect("reconnects");
        db.stat("").await.expect("warms the root");
        db.stat("t").await.expect("warms just the directory");
        (server, db)
    } else {
        (server, db)
    };
    let before = head(&store).await;
    let mut firsts = Vec::new();
    let mut latencies = Vec::new();
    let mut pending = JoinSet::new();
    let mut files = 0;
    let start = Instant::now();
    while start.elapsed() < duration {
        // Charge each write from when it was ready, including the time to
        // build and send its request and the requests ahead of it.
        let ready = Instant::now();
        for _ in 0..requests {
            let db = db.clone();
            let range = files..files + puts;
            files += puts;
            pending.spawn(async move {
                let ops = range.map(|i| Op::put(format!("t/f{i}"), vec![7u8; 100]).create());
                let commit = db.commit(ops).await.expect("commits");
                assert_eq!(commit.outcomes.len(), puts);
                assert!(commit.committed && commit.all_applied());
                ready.elapsed()
            });
        }
        let n = latencies.len();
        while let Some(result) = pending.join_next().await {
            latencies.push(result.expect("joins"));
        }
        firsts.push(*latencies[n..].iter().min().expect("burst"));
    }
    let elapsed = start.elapsed().as_secs_f64();
    let after = head(&store).await;
    server.stop().await;
    let batches = after.version - before.version;
    assert_eq!(batches, latencies.len() as u64);
    assert_eq!(files, latencies.len() * puts);
    firsts.sort_unstable();
    let first = |p: usize| firsts[firsts.len() * p / 100].as_secs_f64() * 1_000.0;
    latencies.sort_unstable();
    let ms = |p: usize| latencies[latencies.len() * p / 100].as_secs_f64() * 1_000.0;
    println!(
        "| {requests} | {puts} | {:.0} | {:.0} | {:.2} | {:.3} | {:.3} | {:.3} | {:.3} |",
        files as f64 / elapsed,
        batches as f64 / elapsed,
        batches as f64 / (after.beat - before.beat) as f64,
        ms(50),
        ms(99),
        first(50),
        first(99),
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    inodedb_server::keep_freed_memory();
    let mut args = std::env::args().skip(1);
    let seconds = args.next().map_or(5, |s| s.parse().expect("seconds"));
    let width = args.next().map_or(16, |s| s.parse().expect("files"));
    let cold = match args.next().as_deref() {
        Some("cold") => true,
        None => false,
        _ => panic!("expected cold or no third argument"),
    };
    assert!(seconds > 0 && (1..=MAX_OPS).contains(&width));
    #[cfg(feature = "fdb")]
    let mut backend = inodedb_storage_conformance::backends::Fdb::new();
    #[cfg(not(feature = "fdb"))]
    let mut backend = inodedb_storage_conformance::backends::Mem;
    println!(
        "| Requests/burst | Puts/request | Files/s | Batches/s | Batches/txn | p50 ms | p99 ms | First p50 ms | First p99 ms |"
    );
    println!("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (requests, puts) in [(1, 1), (width, 1), (1, width)] {
        measure(
            backend.fresh(),
            Duration::from_secs(seconds),
            requests,
            puts,
            cold,
        )
        .await;
    }
}
