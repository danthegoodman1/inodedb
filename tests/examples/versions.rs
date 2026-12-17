//! Read values of neighboring files with distinct versions, through storage
//! and through gRPC. Each file was written in a separate commit.
//!
//!     scripts/fdb cargo run --release -p inodedb-tests --features fdb --example versions

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use inodedb::{Client, Op, Outcome};
use inodedb_core::cache::Budget;
use inodedb_core::keys::{self, KvRead, KvResult};
use inodedb_core::writer::Config;
use inodedb_storage::Storage;
use inodedb_storage_conformance::Backend;
use std::time::{Duration, Instant};

const KEY: &str = "0000000000000001.0123456789abcdef";
const WIDTH: usize = 1000;
const DIRS: usize = 8;
const ROUNDS: usize = 256;

fn report(case: &str, mut times: Vec<Duration>) {
    times.sort_unstable();
    let ms = |p: usize| times[p * times.len() / 100].as_secs_f64() * 1000.0;
    let rate = (times.len() * WIDTH) as f64 / times.iter().sum::<Duration>().as_secs_f64();
    println!("| {case} | {rate:.0} | {:.3} | {:.3} |", ms(50), ms(99));
}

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
    let mut keys = Vec::new();
    assert!(
        db.commit((0..DIRS).map(|d| Op::mkdir(format!("d{d}"))))
            .await
            .expect("dirs")
            .all_applied()
    );
    for dir in 0..DIRS {
        let mut pending = tokio::task::JoinSet::new();
        for index in 0..WIDTH {
            // Interleave file names so directory order differs from inode order.
            let i = index * 173 % WIDTH;
            let db = db.clone();
            pending.spawn(async move {
                let commit = db
                    .commit([Op::put(format!("d{dir}/f{i:04}"), vec![i as u8; 100])])
                    .await
                    .expect("put");
                let [Outcome::Applied(Some(h))] = commit.outcomes.as_slice() else {
                    panic!("one new file")
                };
                (h.ino, commit.version, i as u8)
            });
            if pending.len() >= 128 || index + 1 == WIDTH {
                while let Some(done) = pending.join_next().await {
                    keys.push(done.expect("created"));
                }
            }
        }
    }
    server.stop().await;
    keys.sort_unstable();
    println!("| Case | Values/s | p50 ms | p99 ms |");
    println!("| --- | ---: | ---: | ---: |");
    let writer = store.for_writer();
    let mut samples = Vec::new();
    for index in 0..ROUNDS {
        let j = index % DIRS * WIDTH;
        let group = &keys[j..j + WIDTH];
        let reads = group
            .iter()
            .map(|&(ino, v, _)| KvRead::Get(keys::value(ino, v)))
            .collect();
        let now = Instant::now();
        let results = writer.snapshot_read(reads).await.expect("read");
        samples.push(now.elapsed());
        assert_eq!(results.len(), WIDTH);
        for (item, (_, _, expected)) in results.iter().zip(group) {
            assert!(matches!(item, KvResult::Get(Some(v)) if v == &[*expected; 100]));
        }
    }
    report("snapshot_read", samples);
    let server = inodedb_server::start(
        store,
        KEY,
        Config {
            cache: Budget {
                value_bytes: 0,
                ..Budget::default()
            },
            preload: false,
            ..Config::default()
        },
    )
    .await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("reader");
    let mut times = Vec::new();
    for i in 0..ROUNDS + DIRS {
        let now = Instant::now();
        let list = db
            .list_with_values(format!("d{}", i % DIRS))
            .await
            .expect("list");
        if i >= DIRS {
            times.push(now.elapsed());
        }
        assert_eq!(list.entries.len(), WIDTH);
        for (j, entry) in list.entries.iter().enumerate() {
            assert_eq!(entry.value.as_deref(), Some(&[j as u8; 100][..]));
        }
    }
    report("list_with_values", times);
    server.stop().await;
}
