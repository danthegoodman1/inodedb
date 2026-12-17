//! One gRPC client creates and replaces 100-byte files, a directory per
//! batch. With "chain" each put requires the preceding one to apply.
//! Publishing a manifest requires every file in its directory to exist.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example puts -- 512 20 chain
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example puts -- 512 20

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use inodedb::{Client, Cond, Op};
use inodedb_core::types::MAX_OPS;
use inodedb_core::writer::Config;
use inodedb_storage_conformance::Backend;
use std::time::{Duration, Instant};

const KEY: &str = "0000000000000001.0123456789abcdef";

#[tokio::main(flavor = "current_thread")]
async fn main() {
    inodedb_server::keep_freed_memory();
    let mut args = std::env::args().skip(1);
    let width = args.next().map_or(512, |s| s.parse().expect("puts"));
    let rounds = args.next().map_or(20, |s| s.parse().expect("rounds"));
    let chain = match args.next().as_deref() {
        Some("chain") => true,
        None => false,
        _ => panic!("expected 'chain' or no third argument"),
    };
    assert!((1..=MAX_OPS).contains(&width) && (1..=MAX_OPS).contains(&rounds));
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
    assert!(
        db.commit((0..rounds).map(|i| Op::mkdir(format!("d{i}"))))
            .await
            .expect("directories")
            .all_applied()
    );
    server.stop().await;

    println!("| Case | Files | Chained | Batches/s | Puts/s | p50 ms | p99 ms |");
    println!("| --- | ---: | --- | ---: | ---: | ---: | ---: |");
    for case in ["create", "replace", "manifest", "warm"] {
        let server = start().await;
        let db = Client::connect(server.endpoint(), KEY)
            .await
            .expect("connects");
        db.stat("").await.expect("ready");
        let mut times = Vec::new();
        let puts = if case == "manifest" { 1 } else { width };
        let chained = chain && puts > 1;
        for dir in 0..rounds {
            let prefix = if case == "warm" { "w" } else { "d" };
            let path = format!("{prefix}{dir}");
            if case == "warm" {
                assert!(
                    db.commit([Op::mkdir(&path)])
                        .await
                        .expect("warm directory")
                        .all_applied()
                );
            }
            let sent = Instant::now();
            let mut batch = db.batch();
            if case == "manifest" {
                let mut manifest = Op::put(format!("{path}/manifest"), vec![1; 100]).create();
                for i in 0..width {
                    manifest = manifest.if_(Cond::is_file(format!("{path}/f{i:05}")));
                }
                batch.push(manifest);
            } else {
                let mut previous = None;
                for i in 0..width {
                    let name = format!("{path}/f{i:05}");
                    let mut put = if case == "replace" {
                        Op::put(name, vec![9; 100]).replace()
                    } else {
                        Op::put(name, vec![7; 100]).create()
                    };
                    if chained && let Some(last) = previous {
                        put = put.if_applied(last);
                    }
                    previous = Some(batch.push(put));
                }
            }
            let result = batch.commit().await.expect("commit");
            times.push(sent.elapsed());
            assert!(result.committed && result.all_applied());
            assert_eq!(result.outcomes.len(), puts);
        }
        server.stop().await;
        times.sort_unstable();
        let ms = |p: usize| times[p * rounds / 100].as_secs_f64() * 1000.0;
        let rate = rounds as f64 / times.iter().sum::<Duration>().as_secs_f64();
        println!(
            "| {case} | {width} | {chained} | {rate:.1} | {:.0} | {:.3} | {:.3} |",
            rate * puts as f64,
            ms(50),
            ms(99)
        );
    }
}
