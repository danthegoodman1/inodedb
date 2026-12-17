//! Read a backlog of small commits in the batches a standby requests.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example catchup

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use inodedb::{Client, Op};
use inodedb_core::writer::Config;
use inodedb_storage::Storage;
use inodedb_storage_conformance::Backend;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

const KEY: &str = "0000000000000001.0123456789abcdef";
const ENTRIES: usize = 16_384;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    inodedb_server::keep_freed_memory();
    #[cfg(feature = "fdb")]
    let store = inodedb_storage_conformance::backends::Fdb::new().fresh();
    #[cfg(not(feature = "fdb"))]
    let store = inodedb_storage_conformance::backends::Mem.fresh();
    let server = inodedb_server::start(store.clone(), KEY, Config::default()).await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("connects");
    let first = db.commit([Op::mkdir("t")]).await.expect("mkdir").version + 1;
    let mut pending = JoinSet::new();
    for i in 0..ENTRIES {
        let db = db.clone();
        pending.spawn(async move {
            let result = db
                .commit([Op::put(format!("t/f{i}"), vec![7; 100])])
                .await
                .expect("commit");
            assert!(result.committed && result.all_applied());
        });
        if pending.len() == 128 {
            while let Some(done) = pending.join_next().await {
                done.expect("joins");
            }
        }
    }
    server.stop().await;
    println!("| Entries per call | Entries/s | p50 ms | p99 ms |");
    println!("| ---: | ---: | ---: | ---: |");
    for width in [1, 16, 256] {
        let mut times = Vec::new();
        for i in 0..1024 {
            let from = first + (i * width % ENTRIES) as u64;
            let start = Instant::now();
            let entries = store.read_log(from, width).await.expect("log");
            times.push(start.elapsed());
            assert_eq!(entries.len(), width);
            for (offset, (version, bytes)) in entries.iter().enumerate() {
                assert_eq!(*version, from + offset as u64);
                assert!(!bytes.is_empty());
            }
        }
        times.sort_unstable();
        let rate = (times.len() * width) as f64 / times.iter().sum::<Duration>().as_secs_f64();
        let ms = |p: usize| times[p * times.len() / 100].as_secs_f64() * 1000.0;
        println!("| {width} | {rate:.0} | {:.3} | {:.3} |", ms(50), ms(99));
    }
}
