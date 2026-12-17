//! Read values of neighboring files with distinct versions, through storage
//! and through gRPC. Each file was written in a separate commit.
//! Optional arguments give the number of old versions per file and the
//! number of directories to write to in turn (1, 2, 4 or 8).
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
    let mut args = std::env::args().skip(1);
    let old = args
        .next()
        .map_or(0, |s| s.parse::<usize>().expect("old versions"));
    let stride = args
        .next()
        .map_or(1, |s| s.parse::<usize>().expect("directories"));
    assert!(stride > 0 && DIRS.is_multiple_of(stride));
    #[cfg(feature = "fdb")]
    let store = inodedb_storage_conformance::backends::Fdb::new().fresh();
    #[cfg(not(feature = "fdb"))]
    let store = inodedb_storage_conformance::backends::Mem.fresh();
    let server = inodedb_server::start(store.clone(), KEY, Config::default()).await;
    let db = Client::connect(server.endpoint(), KEY)
        .await
        .expect("connects");
    let mut keys = vec![Vec::new(); DIRS];
    assert!(
        db.commit((0..DIRS).map(|d| Op::mkdir(format!("d{d}"))))
            .await
            .expect("dirs")
            .all_applied()
    );
    for generation in 0..=old {
        for start in (0..DIRS).step_by(stride) {
            let mut pending = tokio::task::JoinSet::new();
            for index in 0..WIDTH * stride {
                let dir = start + index % stride;
                // Interleave file names so directory order differs from inode order.
                let i = (index / stride) * 173 % WIDTH;
                let db = db.clone();
                pending.spawn(async move {
                    let commit = db
                        .commit([Op::put(
                            format!("d{dir}/f{i:04}"),
                            vec![(i + old - generation) as u8; 100],
                        )])
                        .await
                        .expect("put");
                    let [Outcome::Applied(Some(h))] = commit.outcomes.as_slice() else {
                        panic!("one put")
                    };
                    (dir, (h.ino, commit.version, i as u8))
                });
                if pending.len() >= 128 || index + 1 == WIDTH * stride {
                    while let Some(done) = pending.join_next().await {
                        let (dir, key) = done.expect("written");
                        if generation == old {
                            keys[dir].push(key);
                        }
                    }
                }
            }
        }
    }
    server.stop().await;
    for group in &mut keys {
        group.sort_unstable();
    }
    println!("| Case | Values/s | p50 ms | p99 ms |");
    println!("| --- | ---: | ---: | ---: |");
    let writer = store.for_writer();
    let mut samples = Vec::new();
    for index in 0..ROUNDS {
        let group = &keys[index % DIRS];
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
