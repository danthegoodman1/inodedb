//! One gRPC writer links, renames and unlinks a batch of names at a time.
//! Arguments are names per batch, repetitions, number of source files and
//! the number of additional names to leave in place across all rounds.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example hardlinks -- 2048 20 1
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example hardlinks -- 2048 20 2048
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example hardlinks -- 1024 20 1 8192

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use inodedb::{Client, Op};
use inodedb_core::types::MAX_OPS;
use inodedb_core::writer::Config;
use inodedb_storage_conformance::Backend;
use std::time::{Duration, Instant};

const KEY: &str = "0000000000000001.0123456789abcdef";

#[tokio::main(flavor = "current_thread")]
async fn main() {
    inodedb_server::keep_freed_memory();
    let mut args = std::env::args()
        .skip(1)
        .map(|s| s.parse::<usize>().expect("number"));
    let names = args.next().unwrap_or(2048);
    let rounds = args.next().unwrap_or(20);
    let files = args.next().unwrap_or(1);
    let existing = args.next().unwrap_or(0);
    assert!((1..=MAX_OPS).contains(&names) && rounds > 0 && (1..=names).contains(&files));
    #[cfg(feature = "fdb")]
    let store = inodedb_storage_conformance::backends::Fdb::new().fresh();
    #[cfg(not(feature = "fdb"))]
    let store = inodedb_storage_conformance::backends::Mem.fresh();
    let server = inodedb_server::start(store, KEY, Config::default()).await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("connects");
    let setup = db
        .commit([Op::mkdir("src"), Op::mkdir("a"), Op::mkdir("b")])
        .await
        .expect("dirs");
    assert!(setup.all_applied());
    let setup = db
        .commit((0..files).map(|i| Op::put(format!("src/f{i}"), vec![7; 100])))
        .await
        .expect("files");
    assert!(setup.all_applied());
    for start in (0..existing).step_by(MAX_OPS) {
        let extra = (start..existing.min(start + MAX_OPS))
            .map(|i| Op::link(format!("src/f{}", i % files), format!("src/l{i}")));
        let setup = db.commit(extra).await.expect("existing links");
        assert!(setup.all_applied());
    }
    let mut samples = [Vec::new(), Vec::new(), Vec::new()];
    for _ in 0..rounds {
        for (case, times) in samples.iter_mut().enumerate() {
            let start = Instant::now();
            let ops = (0..names).map(|i| match case {
                0 => Op::link(format!("src/f{}", i % files), format!("a/l{i}")),
                1 => Op::rename(format!("a/l{i}"), format!("b/l{i}")),
                _ => Op::unlink(format!("b/l{i}")),
            });
            let result = db.commit(ops).await.expect("commit");
            times.push(start.elapsed());
            assert!(result.committed && result.all_applied());
            assert_eq!(result.outcomes.len(), names);
        }
    }
    assert_eq!(
        db.stat("src/f0").await.expect("source").nlink as usize,
        1 + existing.div_ceil(files)
    );
    server.stop().await;
    println!("| Operation | Names | Files | Existing links | Ops/s | p50 ms | p99 ms |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: |");
    for (case, mut times) in ["link", "rename", "unlink"].into_iter().zip(samples) {
        times.sort_unstable();
        let rate = (rounds * names) as f64 / times.iter().sum::<Duration>().as_secs_f64();
        let ms = |p: usize| times[p * rounds / 100].as_secs_f64() * 1000.0;
        println!(
            "| {case} | {names} | {files} | {existing} | {rate:.0} | {:.3} | {:.3} |",
            ms(50),
            ms(99)
        );
    }
}
