//! A gRPC writer alongside short listings in a directory larger than the cache.
//! Pass a duration in seconds and a number of files.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example pages -- 5 32768

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use inodedb::{Client, List, Op};
use inodedb_core::cache::Budget;
use inodedb_core::writer::Config;
use inodedb_storage_conformance::Backend;
use std::time::{Duration, Instant};

const KEY: &str = "0000000000000001.0123456789abcdef";
const PAGE: usize = 32;

fn report(case: &str, mut times: Vec<Duration>, elapsed: Duration) {
    times.sort_unstable();
    let ms = |p: usize| times[p * times.len() / 100].as_secs_f64() * 1000.0;
    let rate = times.len() as f64 / elapsed.as_secs_f64();
    println!("| {case} | {rate:.1} | {:.3} | {:.3} |", ms(50), ms(99));
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    inodedb_server::keep_freed_memory();
    let mut args = std::env::args().skip(1);
    let seconds = args.next().map_or(5, |n| n.parse().expect("seconds"));
    let files = args.next().map_or(32768, |n| n.parse().expect("files"));
    assert!(seconds > 0 && (2 * PAGE..=1_000_000).contains(&files));
    #[cfg(feature = "fdb")]
    let store = inodedb_storage_conformance::backends::Fdb::new().fresh();
    #[cfg(not(feature = "fdb"))]
    let store = inodedb_storage_conformance::backends::Mem.fresh();
    let server = inodedb_server::start(store.clone(), KEY, Config::default()).await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("connects");
    assert!(
        db.commit([Op::mkdir("d"), Op::mkdir("p")])
            .await
            .expect("dirs")
            .all_applied()
    );
    for start in (0..files).step_by(1024) {
        let ops =
            (start..files.min(start + 1024)).map(|f| Op::put(format!("d/f{f:06}"), vec![7; 100]));
        assert!(db.commit(ops).await.expect("fill").all_applied());
    }
    server.stop().await;

    println!("| Operation | Calls/s | p50 ms | p99 ms |");
    println!("| --- | ---: | ---: | ---: |");
    for mixed in [false, true] {
        let server = inodedb_server::start(
            store.clone(),
            KEY,
            Config {
                cache: Budget {
                    tree_bytes: 512 * 1024,
                    ..Budget::default()
                },
                preload: false,
                ..Config::default()
            },
        )
        .await;
        let reader = Client::connect(server.endpoint(), KEY)
            .await
            .expect("reader");
        let writer = Client::connect(server.endpoint(), KEY)
            .await
            .expect("writer");
        reader.stat("d").await.expect("ready");
        let started = Instant::now();
        let until = started + Duration::from_secs(seconds);
        let pages = tokio::spawn(async move {
            let mut times = Vec::new();
            while Instant::now() < until {
                let after = times.len() * 997 % (files - PAGE);
                let options = List {
                    after: Some(format!("f{after:06}").into()),
                    limit: PAGE as u64,
                    ..List::default()
                };
                let now = Instant::now();
                let list = reader.list_with("d", &options).await.expect("list");
                times.push(now.elapsed());
                assert_eq!(list.entries.len(), PAGE);
                for (i, entry) in list.entries.iter().enumerate() {
                    assert_eq!(entry.name, format!("f{:06}", after + i + 1));
                }
            }
            times
        });
        let mut writes = Vec::new();
        while mixed && Instant::now() < until {
            let put = Op::put(format!("p/f{}", writes.len()), vec![9; 100]).create();
            let now = Instant::now();
            let result = writer.commit([put]).await.expect("put");
            writes.push(now.elapsed());
            assert!(result.committed && result.all_applied());
        }
        let reads = pages.await.expect("reader completes");
        let elapsed = started.elapsed();
        report(
            if mixed { "list with puts" } else { "list" },
            reads,
            elapsed,
        );
        if mixed {
            report("put with lists", writes, elapsed);
        }
        server.stop().await;
    }
}
