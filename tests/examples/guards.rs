//! Put a batch of files under a shared set of version checks.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example guards -- 1024 20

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
    let mut args = std::env::args()
        .skip(1)
        .map(|s| s.parse::<usize>().expect("number"));
    let width = args.next().unwrap_or(1024);
    let rounds = args.next().unwrap_or(20);
    assert!((2..=MAX_OPS).contains(&width) && rounds > 0);
    #[cfg(feature = "fdb")]
    let store = inodedb_storage_conformance::backends::Fdb::new().fresh();
    #[cfg(not(feature = "fdb"))]
    let store = inodedb_storage_conformance::backends::Mem.fresh();
    let server = inodedb_server::start(store, KEY, Config::default()).await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("connects");
    assert!(
        db.commit([Op::mkdir("in"), Op::mkdir("out")])
            .await
            .expect("dirs")
            .all_applied()
    );
    let inputs = db
        .commit((0..width).map(|i| Op::put(format!("in/f{i}"), "input")))
        .await
        .expect("inputs");
    assert!(inputs.all_applied());
    println!("| Checks | Puts per batch | Puts/s | p50 ms | p99 ms |");
    println!("| ---: | ---: | ---: | ---: | ---: |");
    for checks in [0, 1, width] {
        let mut times = Vec::new();
        for n in 0..rounds {
            let start = Instant::now();
            let mut batch = db.batch();
            for i in 0..checks {
                batch = batch.when(Cond::version_is(format!("in/f{i}"), inputs.version));
            }
            for i in 0..width {
                batch.push(Op::put(format!("out/{checks}-{n}-{i}"), vec![7; 100]).create());
            }
            let result = batch.commit().await.expect("puts");
            times.push(start.elapsed());
            assert!(result.committed && result.all_applied());
            assert_eq!(result.outcomes.len(), width);
        }
        times.sort_unstable();
        let ms = |p: usize| times[p * rounds / 100].as_secs_f64() * 1000.0;
        let rate = (width * rounds) as f64 / times.iter().sum::<Duration>().as_secs_f64();
        println!(
            "| {checks} | {width} | {rate:.0} | {:.3} | {:.3} |",
            ms(50),
            ms(99)
        );
    }
    server.stop().await;
}
