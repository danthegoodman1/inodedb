#![cfg(feature = "fdb")]

use inodedb_storage_conformance::backends::Fdb;
use inodedb_storage_conformance::conformance;

conformance!(Fdb::new());
conformance!(@tests Fdb::new(); a_writers_handle_reads_from_its_latest_commit);

/// A standby reads 256 versions per call. One log entry may take more
/// than a page, including the last version the reader asked for.
#[tokio::test(flavor = "multi_thread")]
async fn a_log_batch_finishes_every_chunk_of_its_last_version() {
    use inodedb_storage::{MAX_VALUE, Storage, Txn};
    use inodedb_storage_conformance::Backend;

    let store = Fdb::new().fresh();
    let mut txn = store.begin().await.expect("begin");
    let mut expected = Vec::new();
    for version in 1..=257 {
        let size = match version {
            20 | 256 => 3 * MAX_VALUE + 17,
            42 => 0,
            _ => 100,
        };
        let entry = vec![version as u8; size];
        txn.append_log(version, &entry);
        expected.push((version, entry));
    }
    txn.commit().await.expect("commit");
    for (from, limit) in [
        (0, 0),
        (20, 1),
        (1, 255),
        (1, 256),
        (2, 256),
        (1, usize::MAX),
    ] {
        let got = store.read_log(from, limit).await.expect("log");
        let want = expected.iter().filter(|(v, _)| *v >= from).take(limit);
        assert!(got.iter().eq(want), "from {from}, limit {limit}");
    }
}

/// A writer can skip read-your-writes bookkeeping only for a write-only
/// group. The group still applies in order and conflicts with other readers.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_only_group_keeps_order_and_conflicts() {
    use inodedb_core::keys::{self, KeyRange, KvWrite, WriteSet};
    use inodedb_core::writer::CommitOutcome;
    use inodedb_storage::{CommitError, Storage, Txn};
    use inodedb_storage_conformance::Backend;

    let store = Fdb::new().fresh();
    let writer = store.for_writer();
    let mut first = WriteSet::default();
    first.set(keys::head(), b"h1".to_vec());
    assert_eq!(
        writer.commit_group(None, first.into()).await,
        CommitOutcome::Committed
    );

    let mut reader = writer.begin().await.expect("begin");
    reader.set(b"own", b"value");
    assert_eq!(
        reader.get(b"own").await.expect("read own write"),
        Some(b"value".to_vec())
    );
    assert_eq!(reader.get(b"r/b").await.expect("read"), None);

    let mut next = WriteSet::default();
    next.set(b"r/a".to_vec(), vec![1]);
    next.writes
        .push(KvWrite::ClearRange(KeyRange::prefix(b"r/".to_vec())));
    next.set(b"r/b".to_vec(), vec![2]);
    next.set(keys::head(), b"h2".to_vec());
    assert_eq!(
        writer.commit_group(Some(b"h1".to_vec()), next.into()).await,
        CommitOutcome::Committed
    );
    assert_eq!(reader.commit().await, Err(CommitError::Conflict));

    let mut check = store.begin().await.expect("begin");
    assert_eq!(check.get(b"r/a").await.expect("cleared"), None);
    assert_eq!(check.get(b"r/b").await.expect("set"), Some(vec![2]));
}

/// A run of gets may share a range page. Missing keys, unrequested keys
/// and the page ending early must leave each result in its own place.
#[tokio::test(flavor = "multi_thread")]
async fn nearby_gets_match_only_their_keys_and_finish_the_run() {
    use inodedb_core::keys::{KeyRange, KvRead, KvResult};
    use inodedb_storage::{MAX_VALUE, Storage, Txn};
    use inodedb_storage_conformance::Backend;

    let store = Fdb::new().fresh();
    let mut txn = store.begin().await.expect("begin");
    let key = |i: u16| i.to_be_bytes().to_vec();
    let value = |i: u16| match i {
        300 => Some(vec![3; MAX_VALUE]),
        700.. => None,
        _ if i.is_multiple_of(5) => None,
        _ => Some(key(i)),
    };
    for i in 0..800 {
        if let Some(bytes) = value(i) {
            txn.set(&key(i), &bytes);
        }
        // More than a page of unrelated keys between keys we do want.
        if (512..680).contains(&i) {
            for suffix in [0, 1] {
                let mut extra = key(i);
                extra.push(suffix);
                txn.set(&extra, b"other");
            }
        }
    }
    txn.commit().await.expect("commit");

    let mut reads = vec![KvRead::Get(key(42))];
    let mut expected = vec![KvResult::Get(value(42))];
    for i in (0..800).chain([799, 22, 22, 21]) {
        reads.push(KvRead::Get(key(i)));
        expected.push(KvResult::Get(value(i)));
    }
    reads.push(KvRead::Scan {
        range: KeyRange {
            start: key(1),
            end: key(8),
        },
        limit: 1,
    });
    expected.push(KvResult::Scan(vec![(key(1), key(1))]));
    let results = store.snapshot_read(reads).await.expect("snapshot");
    assert_eq!(results.len(), expected.len());
    for (index, (got, want)) in results.iter().zip(&expected).enumerate() {
        assert!(got == want, "read {index}");
    }
}

/// Neighboring ranges can share a page. Each scan still owns its lower
/// bound and stops at its own limit, even if the page breaks mid-scan.
#[tokio::test(flavor = "multi_thread")]
async fn adjoining_scans_keep_their_boundaries_and_finish_short_pages() {
    use inodedb_core::keys::{KeyRange, KvRead, KvResult};
    use inodedb_storage::{MAX_VALUE, Storage, Txn};
    use inodedb_storage_conformance::Backend;

    let store = Fdb::new().fresh();
    let mut txn = store.begin().await.expect("begin");
    let mut stored = Vec::new();
    for i in 0..100u8 {
        // Empty ranges, exact boundary keys, and one range larger than a page.
        if !i.is_multiple_of(7) {
            stored.push((vec![i], vec![i]));
            stored.push((vec![i, 0], vec![i; if i == 60 { MAX_VALUE } else { 2 }]));
            stored.push((vec![i, 1], Vec::new()));
        }
    }
    for (key, value) in &stored {
        txn.set(key, value);
    }
    txn.commit().await.expect("commit");

    let mut reads = Vec::new();
    let mut expected = Vec::new();
    // Keys in the gap at 43 belong to neither neighboring scan.
    for i in (0..99).filter(|&i| i != 43).chain([8, 9, 8]) {
        let limit = match i {
            24 => 1,
            25 => 0,
            _ => usize::MAX,
        };
        let range = KeyRange {
            start: vec![i],
            end: vec![i + 1],
        };
        let pairs = stored
            .iter()
            .filter(|(key, _)| range.contains(key))
            .take(limit)
            .cloned()
            .collect();
        expected.push(KvResult::Scan(pairs));
        reads.push(KvRead::Scan { range, limit });
    }
    let actual = store.snapshot_read(reads).await.expect("snapshot");
    assert_eq!(actual.len(), expected.len());
    for (index, (got, want)) in actual.iter().zip(&expected).enumerate() {
        assert!(got == want, "scan {index}");
    }
}

/// FoundationDB charges a write of a small key several times the key's
/// bytes: the key three times over when set, four when cleared, and a fixed
/// sum for each write. A transaction of small keys fits as
/// `WriteSet::charged` counts it, where the bytes of its keys and values
/// say little.
#[tokio::test(flavor = "multi_thread")]
async fn small_keys_fit_a_transaction_as_they_are_charged() {
    use inodedb_core::keys::{KvWrite, WriteSet};
    use inodedb_storage::{CommitError, Storage, Txn};
    use inodedb_storage_conformance::Backend;
    let mut backend = Fdb::new();
    let store = backend.fresh();
    let key = |index: usize| {
        let mut key = vec![0x02];
        key.extend_from_slice(&[7; 17]);
        key.extend_from_slice(&(index as u64).to_be_bytes());
        key
    };
    for clear in [false, true] {
        let writes = |count: usize| WriteSet {
            writes: (0..count)
                .map(|index| match clear {
                    false => KvWrite::Set(key(index), Vec::new()),
                    true => KvWrite::Clear(key(index)),
                })
                .collect(),
            log: Vec::new(),
        };
        let commit = |writes: WriteSet| {
            let store = store.clone();
            async move {
                let mut txn = store.begin().await.expect("begin");
                for write in &writes.writes {
                    match write {
                        KvWrite::Set(key, value) => txn.set(key, value),
                        KvWrite::Clear(key) => txn.clear(key),
                        KvWrite::ClearRange(range) => txn.clear_range(range.clone()),
                    }
                }
                txn.commit().await
            }
        };
        // Charged 6 MB, the writes commit under this store's longer
        // prefix too.
        let mut count = 10_000;
        while writes(count + 1_000).charged() <= 6_000_000 {
            count += 1_000;
        }
        assert!(writes(count).bytes() < 1_000_000);
        assert_eq!(commit(writes(count)).await, Ok(()), "{count} small keys");
        // Three times as many hold 3 MB of keys at most, and FoundationDB
        // refuses them.
        assert!(writes(3 * count).bytes() < 3_000_000);
        assert!(writes(3 * count).charged() > 10_000_000);
        assert_eq!(
            commit(writes(3 * count)).await,
            Err(CommitError::TooLarge),
            "{} small keys",
            3 * count
        );
    }
}

/// Prints what FoundationDB charges for a set and a clear of keys of a few
/// lengths, from the most of each one transaction takes; `BENCHMARKS.md`
/// records a run.
///
///     scripts/fdb cargo test --release -p inodedb-storage-conformance --features fdb --test fdb what_foundationdb_charges_small_keys -- --ignored --nocapture
#[tokio::test(flavor = "multi_thread")]
#[ignore = "a measurement"]
async fn what_foundationdb_charges_small_keys() {
    use inodedb_storage::{Storage, Txn};
    use inodedb_storage_conformance::Backend;
    let mut backend = Fdb::new();
    let store = backend.fresh();
    let key_of = |len: usize, index: usize| {
        let mut key = vec![0x02];
        key.extend_from_slice(&(index as u64).to_be_bytes());
        key.resize(len, 7);
        key
    };
    println!("| Key bytes | A set | A clear |");
    println!("| ---: | ---: | ---: |");
    for len in [26usize, 34, 100] {
        let mut charge = [0, 0];
        for clear in [false, true] {
            let (mut fit, mut over) = (10_000usize, 200_000usize);
            while over - fit > 200 {
                let count = (fit + over) / 2;
                let mut txn = store.begin().await.expect("begin");
                for index in 0..count {
                    match clear {
                        false => txn.set(&key_of(len, index), b""),
                        true => txn.clear(&key_of(len, index)),
                    }
                }
                match txn.commit().await {
                    Ok(()) => fit = count,
                    Err(_) => over = count,
                }
            }
            charge[usize::from(clear)] = 10_000_000 / fit;
        }
        println!("| {len} | {} bytes | {} bytes |", charge[0], charge[1]);
    }
}

/// A counter followed by a changing suffix may have many stored versions.
/// Request both missing and present keys across a carry and a large value.
#[tokio::test(flavor = "multi_thread")]
async fn neighboring_keys_with_different_suffixes_match_the_exact_version() {
    use inodedb_core::keys::{self, KvRead, KvResult};
    use inodedb_storage::{MAX_VALUE, Storage, Txn};
    use inodedb_storage_conformance::Backend;

    let store = Fdb::new().fresh();
    let mut txn = store.begin().await.expect("begin");
    let mut reads = Vec::new();
    let mut expected = Vec::new();
    for i in 240..540 {
        let version = 900 - i;
        txn.set(&keys::value(i, version - 1), b"older");
        txn.set(&keys::value(i, version + 1), b"newer");
        let key = keys::value(i, version);
        let value = (i % 7 != 0).then(|| vec![i as u8; if i == 260 { MAX_VALUE } else { 20 }]);
        if let Some(bytes) = &value {
            txn.set(&key, bytes);
        }
        reads.push(KvRead::Get(key));
        expected.push(KvResult::Get(value));
    }
    txn.commit().await.expect("commit");
    let actual = store.snapshot_read(reads).await.expect("snapshot");
    assert_eq!(actual.len(), expected.len());
    for (got, want) in actual.iter().zip(expected) {
        assert_eq!(got, &want);
    }
}

/// The first page fits about 64 requested keys. Some later pieces fit
/// fewer, so even the parallel follow-up reads need individual lookups.
#[tokio::test(flavor = "multi_thread")]
async fn short_follow_up_pages_keep_order_and_finish_every_get() {
    use inodedb_core::keys::{self, KvRead, KvResult};
    use inodedb_storage::{MAX_VALUE, Storage, Txn};
    use inodedb_storage_conformance::Backend;

    let store = Fdb::new().fresh();
    let mut txn = store.begin().await.expect("begin");
    let mut reads = Vec::new();
    let mut expected = Vec::new();
    for i in 1..=256 {
        let older = if (70..=140).contains(&i) { 10 } else { 3 };
        for version in 0..older {
            txn.set(&keys::value(i, version), b"old");
        }
        if i == 180 {
            txn.set(&keys::value(i, 99), &vec![0; MAX_VALUE]);
        }
        let key = keys::value(i, 100);
        let value = (i % 17 != 0).then(|| i.to_be_bytes().to_vec());
        if let Some(bytes) = &value {
            txn.set(&key, bytes);
        }
        reads.push(KvRead::Get(key));
        expected.push(KvResult::Get(value));
    }
    txn.commit().await.expect("commit");
    assert_eq!(
        store.snapshot_read(reads).await.expect("snapshot"),
        expected
    );
}

/// Gaps can stand for another directory's files. A short step backwards
/// or a repeated key must still end the increasing run.
#[tokio::test(flavor = "multi_thread")]
async fn interleaved_gets_skip_other_files_and_stop_at_a_reversal() {
    use inodedb_core::keys::{self, KvRead, KvResult};
    use inodedb_storage::{Storage, Txn};
    use inodedb_storage_conformance::Backend;

    let store = Fdb::new().fresh();
    let mut txn = store.begin().await.expect("begin");
    for i in 1..=400 {
        if i % 19 != 0 {
            txn.set(&keys::value(i, 500 - i), &i.to_be_bytes());
        }
    }
    txn.commit().await.expect("commit");
    let mut reads = Vec::new();
    let mut expected = Vec::new();
    // Put a reversal on a page that fits. On a sparse page the fallback
    // to point reads can hide an incorrect choice of the end key.
    for i in (140..=170)
        .chain([169, 169])
        .chain((4..=200).step_by(4))
        .chain([197, 197])
        .chain((200..400).step_by(3))
    {
        reads.push(KvRead::Get(keys::value(i, 500 - i)));
        expected.push(KvResult::Get(
            (i % 19 != 0).then(|| i.to_be_bytes().to_vec()),
        ));
    }
    assert_eq!(
        store.snapshot_read(reads).await.expect("snapshot"),
        expected
    );
}
