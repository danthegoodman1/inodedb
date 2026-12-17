//! Replace files with many names and read them by handle under a scoped key.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example aliases -- 64 2048 30

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use inodedb::{Client, Grant, Op};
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
    let files = args.next().unwrap_or(64);
    let extra = args.next().unwrap_or(2048);
    let rounds = args.next().unwrap_or(30);
    assert!((1..=1000).contains(&files) && rounds > 0);
    #[cfg(feature = "fdb")]
    let store = inodedb_storage_conformance::backends::Fdb::new().fresh();
    #[cfg(not(feature = "fdb"))]
    let store = inodedb_storage_conformance::backends::Mem.fresh();
    let server = inodedb_server::start(store, KEY, Config::default()).await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("connects");
    assert!(
        db.commit([Op::mkdir("d")])
            .await
            .expect("dir")
            .all_applied()
    );
    assert!(
        db.commit((0..files).map(|i| Op::put(format!("d/f{i}"), vec![1; 100])))
            .await
            .expect("files")
            .all_applied()
    );
    for start in (0..files * extra).step_by(MAX_OPS) {
        let links = (start..(files * extra).min(start + MAX_OPS))
            .map(|i| Op::link(format!("d/f{}", i % files), format!("d/link{i}")));
        assert!(db.commit(links).await.expect("links").all_applied());
    }
    let key = db
        .mint_key("d", Grant::Write, Duration::from_secs(3600))
        .await
        .expect("mint");
    let scoped = Client::connect(server.endpoint(), &key)
        .await
        .expect("connects");
    let mut handles = Vec::new();
    for i in 0..files {
        let inode = scoped.stat(format!("f{i}")).await.expect("stat");
        assert_eq!(inode.nlink as usize, 1 + extra);
        handles.push(inode.handle);
    }
    println!("| Operation | Files | Extra names each | Files/s | p50 ms | p99 ms |");
    println!("| --- | ---: | ---: | ---: | ---: | ---: |");
    let mut times = [Vec::new(), Vec::new()];
    for n in 0..rounds {
        let start = Instant::now();
        let batch = scoped
            .commit((0..files).map(|i| Op::put(format!("f{i}"), vec![n as u8; 100]).replace()))
            .await
            .expect("replaces");
        times[0].push(start.elapsed());
        assert!(batch.committed && batch.all_applied());
        let start = Instant::now();
        let stats = scoped
            .stat_many(handles.iter().cloned())
            .await
            .expect("stats");
        times[1].push(start.elapsed());
        assert_eq!(stats.len(), files);
        for stat in stats {
            assert_eq!(stat.expect("found").version, batch.version);
        }
    }
    server.stop().await;
    for (op, mut samples) in ["replace", "stat by handle"].into_iter().zip(times) {
        samples.sort_unstable();
        let ms = |p: usize| samples[p * rounds / 100].as_secs_f64() * 1000.0;
        let rate = (files * rounds) as f64 / samples.iter().sum::<Duration>().as_secs_f64();
        println!(
            "| {op} | {files} | {extra} | {rate:.0} | {:.3} | {:.3} |",
            ms(50),
            ms(99)
        );
    }
}
