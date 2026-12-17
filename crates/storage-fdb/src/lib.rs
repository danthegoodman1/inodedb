//! InodeDB's FoundationDB backend. A store lives under one key prefix: the
//! tree beneath `<prefix> 0x00` and the log beneath `<prefix> 0x01`, keyed
//! by big-endian version and then a chunk number, since an entry can pass
//! FoundationDB's value limit; `<prefix> 0x02` holds the newest logged
//! version. Stores share a cluster without touching. Each `Txn` is one
//! FoundationDB transaction, whose serializable reads and conflict checks
//! are the trait's. `wait_past` watches the newest version's key, which
//! every transaction that appends to the log sets.
//!
//! A writer's handle starts its reads and transactions from the read version
//! of its latest commit, or of its latest request for one, for up to a
//! second, so a round of reads or a commit skips asking the cluster for a
//! read version first. A commit that follows the handle's own also skips
//! reading the head it wrote: it runs at that commit's version and declares a
//! read of the head, so another writer's commit since then still conflicts.
//!
//! The client library runs a network thread per process; `boot` starts it,
//! and the returned guard stops it when dropped.
#![cfg(feature = "fdb")]

use foundationdb::api::NetworkAutoStop;
use foundationdb::options::{ConflictRangeType, StreamingMode, TransactionOption};
use foundationdb::{Database, FdbError, RangeOption, Transaction};
use futures_util::future::try_join_all;
use inodedb_core::keys::{self, KeyRange, KvRead, KvResult, KvWrite, Pairs, WriteSet};
use inodedb_core::types::Version;
use inodedb_core::writer::CommitOutcome;
use inodedb_storage::{
    CommitError, MAX_KEY, MAX_TRANSACTION, MAX_VALUE, Storage, StorageError, Txn,
};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const TREE: u8 = 0x00;
const LOG: u8 = 0x01;
const LATEST: u8 = 0x02;

/// How long a writer's handle reuses a read version it knows, well inside
/// the five seconds FoundationDB keeps old versions readable.
const REUSE: Duration = Duration::from_secs(1);

/// A range pays for itself over a run of small, nearby reads. Bound each
/// page and fall back to point reads when too few keys match.
const MIN_RUN: usize = 16;
const MAX_RUN: usize = 256;
const PAGE_BYTES: usize = 64 * 1024;
const MAX_STEP: u8 = 8;

/// The longest prefix, which with the tree's byte keeps the trait's keys
/// within FoundationDB's.
pub const MAX_PREFIX: usize = 10_000 - MAX_KEY - 1;

/// What the network thread needs stopped before the process exits.
pub struct Network(#[allow(dead_code)] NetworkAutoStop);

static BOOTED: Mutex<bool> = Mutex::new(false);

/// Starts the client's network thread. It runs once per process: a second
/// call returns None.
pub fn boot() -> Option<Network> {
    let mut booted = BOOTED.lock().expect("no panics holding the boot flag");
    if *booted {
        return None;
    }
    *booted = true;
    // Safety: the caller holds the guard until the process is done with
    // FoundationDB, and drops it before exiting.
    Some(Network(unsafe { foundationdb::boot() }))
}

/// Starts the network thread for a process that never stops it, such as a
/// test binary; once it runs, does nothing.
pub fn boot_for_process() {
    if let Some(network) = boot() {
        std::mem::forget(network);
    }
}

#[derive(Clone)]
pub struct Fdb {
    db: Arc<Database>,
    prefix: Arc<[u8]>,
    /// On a writer's handle, a read version that holds every commit the
    /// handle made, and when the handle learned it.
    known: Option<Arc<Mutex<Known>>>,
    /// On a writer's handle, the head of its latest commit, the version that
    /// commit took, and when.
    wrote: Option<Arc<Mutex<Wrote>>>,
}

type Known = Option<(i64, Instant)>;
type Wrote = Option<(Vec<u8>, i64, Instant)>;

fn unavailable(error: impl std::fmt::Display) -> StorageError {
    StorageError::Unavailable(error.to_string())
}

/// Runs contain either increasing gets or adjoining scans. Keep scans
/// with their own limits separate, since each can skip part of its range.
fn nearby(left: &KvRead, right: &KvRead) -> bool {
    match (left, right) {
        (KvRead::Get(a), KvRead::Get(b)) if a.len() == b.len() => {
            // An increasing counter can skip a few numbers when files in
            // several directories were written together. A suffix such as
            // a version can vary independently. Bound the first differing
            // byte and let the page limit bound the intervening records.
            let Some(i) = a.iter().zip(b).position(|(x, y)| x != y) else {
                return false;
            };
            matches!(b[i].checked_sub(a[i]), Some(1..=MAX_STEP))
        }
        (
            KvRead::Scan {
                range: a,
                limit: usize::MAX,
            },
            KvRead::Scan {
                range: b,
                limit: usize::MAX,
            },
        ) => a.start < a.end && a.end == b.start && b.start < b.end,
        _ => false,
    }
}

impl Fdb {
    /// Opens the store under `prefix` in the cluster `cluster_file` names,
    /// or the default cluster. The network thread must be running.
    pub fn open(cluster_file: Option<&str>, prefix: &[u8]) -> Result<Fdb, StorageError> {
        if prefix.len() > MAX_PREFIX {
            return Err(StorageError::Unavailable(format!(
                "a store's prefix holds at most {MAX_PREFIX} bytes"
            )));
        }
        let db = Database::new(cluster_file).map_err(unavailable)?;
        Ok(Fdb {
            db: Arc::new(db),
            prefix: prefix.into(),
            known: None,
            wrote: None,
        })
    }

    fn tree(&self, key: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.prefix.len() + 1 + key.len());
        out.extend_from_slice(&self.prefix);
        out.push(TREE);
        out.extend_from_slice(key);
        out
    }

    /// Where a version's log chunks begin.
    fn log(&self, version: Version) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.prefix.len() + 11);
        out.extend_from_slice(&self.prefix);
        out.push(LOG);
        out.extend_from_slice(&version.to_be_bytes());
        out
    }

    fn chunk(&self, version: Version, index: u16) -> Vec<u8> {
        let mut out = self.log(version);
        out.extend_from_slice(&index.to_be_bytes());
        out
    }

    /// Just past every log key.
    fn log_end(&self) -> Vec<u8> {
        let mut out = self.prefix.to_vec();
        out.push(LOG + 1);
        out
    }

    fn latest_key(&self) -> Vec<u8> {
        let mut out = self.prefix.to_vec();
        out.push(LATEST);
        out
    }

    /// A transaction at the latest committed state.
    fn latest_trx(&self) -> Result<Transaction, StorageError> {
        self.db.create_trx().map_err(unavailable)
    }

    /// A transaction for the trait's reads and commits: on a writer's
    /// handle, from a recent read version it knows.
    async fn trx(&self) -> Result<Transaction, StorageError> {
        let trx = self.latest_trx()?;
        let Some(known) = &self.known else {
            return Ok(trx);
        };
        let recent = known
            .lock()
            .expect("no thread panics holding the read version")
            .filter(|(_, at)| at.elapsed() < REUSE);
        match recent {
            Some((version, _)) => trx.set_read_version(version),
            None => {
                let asked = Instant::now();
                let version = trx.get_read_version().await.map_err(unavailable)?;
                self.learn(version, asked);
            }
        }
        Ok(trx)
    }

    /// Records a read version that holds every commit so far.
    fn learn(&self, version: i64, at: Instant) {
        if let Some(known) = &self.known {
            let mut known = known
                .lock()
                .expect("no thread panics holding the read version");
            if known.is_none_or(|(newest, _)| version > newest) {
                *known = Some((version, at));
            }
        }
    }

    /// Drops the known read version, so the next transaction asks for the
    /// latest.
    fn forget(&self) {
        if let Some(known) = &self.known {
            *known
                .lock()
                .expect("no thread panics holding the read version") = None;
        }
        if let Some(wrote) = &self.wrote {
            *wrote.lock().expect("no thread panics holding the head") = None;
        }
    }

    /// The version of this handle's latest commit, if it wrote `expect` as the
    /// head and went out recently enough to read from.
    fn wrote_head(&self, expect: Option<&[u8]>) -> Option<i64> {
        let wrote = self
            .wrote
            .as_ref()?
            .lock()
            .expect("no thread panics holding the head");
        let (head, version, at) = wrote.as_ref()?;
        (Some(head.as_slice()) == expect && at.elapsed() < REUSE).then_some(*version)
    }

    /// Starts a transaction that commits only if the head still holds what
    /// this handle's latest commit wrote at `version`. It needs no read: the
    /// declared read makes any commit to the head since then conflict.
    fn trx_after(&self, version: i64) -> Result<Transaction, StorageError> {
        let trx = self.latest_trx()?;
        // Only commit_group uses this transaction. It issues no reads, so
        // the client needn't index mutations for later reads in the group.
        trx.set_option(TransactionOption::ReadYourWritesDisable)
            .map_err(unavailable)?;
        trx.set_read_version(version);
        let head = self.tree(&keys::head());
        let mut end = head.clone();
        end.push(0);
        trx.add_conflict_range(&head, &end, ConflictRangeType::Read)
            .map_err(unavailable)?;
        Ok(trx)
    }

    /// Up to `limit` pairs of a range of the tree, with the prefix taken
    /// off their keys.
    async fn scan(
        &self,
        trx: &Transaction,
        range: &KeyRange,
        limit: usize,
        snapshot: bool,
    ) -> Result<Pairs, StorageError> {
        let begin = self.tree(&range.start);
        let end = self.tree(&range.end);
        let strip = self.prefix.len() + 1;
        scan(trx, &begin, &end, limit, snapshot).await.map(|pairs| {
            pairs
                .into_iter()
                .map(|(key, value)| (key[strip..].to_vec(), value))
                .collect()
        })
    }

    /// Send independent reads together, including any explicit scans.
    async fn individual(
        &self,
        trx: &Transaction,
        reads: &[KvRead],
    ) -> Result<Vec<KvResult>, StorageError> {
        try_join_all(reads.iter().map(|read| async {
            Ok(match read {
                KvRead::Get(key) => KvResult::Get(
                    trx.get(&self.tree(key), true)
                        .await
                        .map_err(unavailable)?
                        .map(|value| value.to_vec()),
                ),
                KvRead::Scan { range, limit } => {
                    KvResult::Scan(self.scan(trx, range, *limit, true).await?)
                }
            })
        }))
        .await
    }

    /// Match one range page to the reads it answers in full. If the page
    /// ends mid-scan, retry that scan and the rest in parallel, so a long
    /// scan never makes the others wait for all its pages.
    async fn read_run(
        &self,
        trx: &Transaction,
        reads: &[KvRead],
    ) -> Result<Vec<KvResult>, StorageError> {
        if reads.len() < MIN_RUN {
            return self.individual(trx, reads).await;
        }
        let mut results = self.read_page(trx, reads, reads.len()).await?;
        let rest = &reads[results.len()..];
        if rest.is_empty() {
            return Ok(results);
        }
        // Interleaved keys (for example older values) can fill the first
        // page well before the end. Its yield estimates how many gets
        // another page can answer. Make at most one more round of pages,
        // all in parallel, then finish any stragglers individually.
        if matches!(reads[0], KvRead::Get(_)) && results.len() >= MIN_RUN && rest.len() >= MIN_RUN {
            let pages = rest.chunks(results.len()).map(|part| async move {
                let mut got = self.read_page(trx, part, reads.len()).await?;
                if got.len() < part.len() {
                    got.extend(self.individual(trx, &part[got.len()..]).await?);
                }
                Ok::<_, StorageError>(got)
            });
            results.extend(try_join_all(pages).await?.into_iter().flatten());
        } else {
            results.extend(self.individual(trx, rest).await?);
        }
        Ok(results)
    }

    /// The prefix of a run answered in full by a single bounded page.
    async fn read_page(
        &self,
        trx: &Transaction,
        reads: &[KvRead],
        rows: usize,
    ) -> Result<Vec<KvResult>, StorageError> {
        let mut option = match (&reads[0], &reads[reads.len() - 1]) {
            (KvRead::Get(first), KvRead::Get(last)) => RangeOption {
                limit: Some(rows),
                ..RangeOption::from(self.tree(first)..=self.tree(last))
            },
            (KvRead::Scan { range: first, .. }, KvRead::Scan { range: last, .. }) => {
                RangeOption::from(self.tree(&first.start)..self.tree(&last.end))
            }
            _ => unreachable!("a run never mixes gets and scans"),
        };
        option.target_bytes = PAGE_BYTES;
        option.mode = StreamingMode::WantAll;
        let mut results = Vec::with_capacity(reads.len());
        {
            let page = trx.get_range(&option, 1, true).await.map_err(unavailable)?;
            let strip = self.prefix.len() + 1;
            let last = page.last().map(|pair| &pair.key()[strip..]);
            let mut pairs = page
                .iter()
                .map(|p| (&p.key()[strip..], p.value()))
                .peekable();
            for read in reads {
                match read {
                    KvRead::Get(wanted) => {
                        let wanted = wanted.as_slice();
                        while pairs.next_if(|(k, _)| *k < wanted).is_some() {}
                        if pairs.peek().is_none() && page.more() {
                            break;
                        }
                        let found = pairs.next_if(|(k, _)| *k == wanted);
                        results.push(KvResult::Get(found.map(|(_, value)| value.to_vec())));
                    }
                    KvRead::Scan { range, .. } => {
                        // A key at the exclusive end belongs to the next scan.
                        if page.more() && last.is_none_or(|key| key < range.end.as_slice()) {
                            break;
                        }
                        let mut part = Vec::new();
                        while let Some((k, v)) = pairs.next_if(|(k, _)| *k < range.end.as_slice()) {
                            part.push((k.to_vec(), v.to_vec()));
                        }
                        results.push(KvResult::Scan(part));
                    }
                }
            }
        }
        Ok(results)
    }

    /// The newest logged version, or zero.
    async fn latest(&self, trx: &Transaction) -> Result<Version, StorageError> {
        match trx
            .get(&self.latest_key(), true)
            .await
            .map_err(unavailable)?
        {
            Some(bytes) => bytes
                .as_ref()
                .try_into()
                .map(u64::from_be_bytes)
                .map_err(|_| StorageError::Corrupt("the newest version".into())),
            None => Ok(0),
        }
    }

    fn version_of(&self, key: &[u8]) -> Result<Version, StorageError> {
        let start = self.prefix.len() + 1;
        key.get(start..start + 8)
            .and_then(|bytes| bytes.try_into().ok())
            .map(u64::from_be_bytes)
            .ok_or_else(|| StorageError::Corrupt("a log key".into()))
    }
}

/// Up to `limit` pairs from `begin` to `end`, paging as FoundationDB
/// returns them.
async fn scan(
    trx: &Transaction,
    begin: &[u8],
    end: &[u8],
    limit: usize,
    snapshot: bool,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
    let mut pairs = Vec::new();
    if limit == 0 {
        return Ok(pairs);
    }
    let mut option = Some(RangeOption {
        limit: (limit != usize::MAX).then_some(limit),
        mode: StreamingMode::WantAll,
        ..RangeOption::from((begin, end))
    });
    let mut iteration = 1;
    while let Some(current) = option {
        let values = trx
            .get_range(&current, iteration, snapshot)
            .await
            .map_err(unavailable)?;
        pairs.extend(
            values
                .iter()
                .map(|pair| (pair.key().to_vec(), pair.value().to_vec())),
        );
        option = current.next_range(&values);
        iteration += 1;
    }
    Ok(pairs)
}

/// What a failed commit means for the trait.
fn commit_error(error: &FdbError) -> CommitError {
    match error.code() {
        1020 => CommitError::Conflict,
        2101..=2103 => CommitError::TooLarge,
        _ if error.is_maybe_committed() => CommitError::Unknown,
        _ => CommitError::Unavailable(error.to_string()),
    }
}

impl Storage for Fdb {
    type Txn = FdbTxn;

    fn for_writer(&self) -> Fdb {
        Fdb {
            known: Some(Arc::default()),
            wrote: Some(Arc::default()),
            ..self.clone()
        }
    }

    async fn snapshot_read(&self, reads: Vec<KvRead>) -> Result<Vec<KvResult>, StorageError> {
        let trx = self.trx().await?;
        let results =
            if reads.len() < MIN_RUN || !reads.chunk_by(nearby).any(|r| r.len() >= MIN_RUN) {
                self.individual(&trx, &reads).await
            } else {
                let runs = reads.chunk_by(nearby).flat_map(|r| r.chunks(MAX_RUN));
                try_join_all(runs.map(|run| self.read_run(&trx, run)))
                    .await
                    .map(|parts| parts.into_iter().flatten().collect())
            };
        // A read version too old to read, among other failures.
        if results.is_err() {
            self.forget();
        }
        results
    }

    async fn begin(&self) -> Result<FdbTxn, StorageError> {
        Ok(FdbTxn {
            store: self.clone(),
            trx: self.trx().await?,
            bytes: 0,
            too_large: false,
            latest: None,
        })
    }

    async fn commit_group(&self, expect: Option<Vec<u8>>, writes: Arc<WriteSet>) -> CommitOutcome {
        let after = self.wrote_head(expect.as_deref());
        let txn = match after {
            Some(version) => self.trx_after(version).map(|trx| FdbTxn {
                store: self.clone(),
                trx,
                bytes: 0,
                too_large: false,
                latest: None,
            }),
            None => self.begin().await,
        };
        let Ok(mut txn) = txn else {
            return CommitOutcome::Failed;
        };
        if after.is_none() {
            match txn.get(&keys::head()).await {
                Ok(head) if head == expect => {}
                Ok(_) => return CommitOutcome::Fenced,
                Err(_) => return CommitOutcome::Failed,
            }
        }
        inodedb_storage::apply(&mut txn, &writes);
        let head = writes.writes.iter().rev().find_map(|write| match write {
            KvWrite::Set(key, value) if *key == keys::head() => Some(value),
            _ => None,
        });
        let sent = Instant::now();
        match txn.commit_at().await {
            Ok(version) => {
                if let (Some(wrote), Some(head), Some(version)) = (&self.wrote, head, version) {
                    *wrote.lock().expect("no thread panics holding the head") =
                        Some((head.clone(), version, sent));
                }
                CommitOutcome::Committed
            }
            Err(CommitError::Conflict) => CommitOutcome::Fenced,
            Err(CommitError::Unknown) => CommitOutcome::Unknown,
            Err(CommitError::TooLarge | CommitError::Unavailable(_)) => CommitOutcome::Failed,
        }
    }

    async fn read_log(
        &self,
        from: Version,
        limit: usize,
    ) -> Result<Vec<(Version, Vec<u8>)>, StorageError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let trx = self.latest_trx()?;
        let (begin, end) = (self.log(from), self.log_end());
        let mut entries: Vec<(Version, Vec<u8>)> = Vec::new();
        let mut range = RangeOption::from((begin.as_slice(), end.as_slice()));
        // A standby asks for 256 entries at once. Start with a full page
        // for a request that large, leaving smaller reads on the iterator.
        // A byte target allows one entry to span many rows.
        if limit >= 256 {
            range.mode = StreamingMode::WantAll;
            range.target_bytes = 256 * 1024;
        }
        let mut option = Some(range);
        let mut iteration = 1;
        // Chunks arrive in order, each entry's together.
        'pages: while let Some(current) = option {
            let values = trx
                .get_range(&current, iteration, true)
                .await
                .map_err(unavailable)?;
            for pair in values.iter() {
                let version = self.version_of(pair.key())?;
                if let Some((last, bytes)) = entries.last_mut()
                    && *last == version
                {
                    bytes.extend_from_slice(pair.value());
                } else if entries.len() == limit {
                    break 'pages;
                } else {
                    entries.push((version, pair.value().to_vec()));
                }
            }
            option = current.next_range(&values);
            iteration += 1;
        }
        Ok(entries)
    }

    async fn wait_past(&self, version: Version) -> Result<Version, StorageError> {
        let key = self.latest_key();
        loop {
            let trx = self.latest_trx()?;
            let latest = self.latest(&trx).await?;
            if latest > version {
                return Ok(latest);
            }
            // The watch fires once the key differs from what this
            // transaction's read version saw.
            let watch = trx.watch(&key);
            trx.commit().await.map_err(|error| unavailable(*error))?;
            watch.await.map_err(unavailable)?;
        }
    }

    async fn truncate_log(&self, below: Version) -> Result<(), StorageError> {
        let mut trx = self.latest_trx()?;
        loop {
            trx.clear_range(&self.log(0), &self.log(below));
            match trx.commit().await {
                Ok(_) => return Ok(()),
                Err(error) => trx = error.on_error().await.map_err(unavailable)?,
            }
        }
    }
}

pub struct FdbTxn {
    store: Fdb,
    trx: Transaction,
    /// Bytes written so far, as the limits count them.
    bytes: usize,
    too_large: bool,
    /// The newest version this transaction logs.
    latest: Option<Version>,
}

impl FdbTxn {
    fn count(&mut self, key: &[u8], value: usize) {
        self.too_large |= key.len() > MAX_KEY || value > MAX_VALUE;
        self.bytes += key.len() + value;
    }
}

impl Txn for FdbTxn {
    async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self
            .trx
            .get(&self.store.tree(key), false)
            .await
            .map_err(unavailable)?
            .map(|value| value.to_vec()))
    }

    async fn scan(&mut self, range: KeyRange, limit: usize) -> Result<Pairs, StorageError> {
        self.store.scan(&self.trx, &range, limit, false).await
    }

    fn set(&mut self, key: &[u8], value: &[u8]) {
        self.count(key, value.len());
        self.trx.set(&self.store.tree(key), value);
    }

    fn clear(&mut self, key: &[u8]) {
        self.count(key, 0);
        self.trx.clear(&self.store.tree(key));
    }

    fn clear_range(&mut self, range: KeyRange) {
        self.bytes += range.start.len() + range.end.len();
        self.trx
            .clear_range(&self.store.tree(&range.start), &self.store.tree(&range.end));
    }

    fn append_log(&mut self, version: Version, entry: &[u8]) {
        self.bytes += entry.len() + 18;
        self.latest = self.latest.max(Some(version));
        let chunks = entry.chunks(MAX_VALUE).enumerate();
        if entry.is_empty() {
            self.trx.set(&self.store.chunk(version, 0), entry);
        }
        for (index, chunk) in chunks {
            self.trx
                .set(&self.store.chunk(version, index as u16), chunk);
        }
    }

    async fn commit(self) -> Result<(), CommitError> {
        self.commit_at().await.map(|_| ())
    }
}

impl FdbTxn {
    /// Commits, and reports the version the commit took, if it wrote anything.
    async fn commit_at(self) -> Result<Option<i64>, CommitError> {
        if self.too_large || self.bytes > MAX_TRANSACTION {
            self.store.forget();
            return Err(CommitError::TooLarge);
        }
        if let Some(latest) = self.latest {
            self.trx
                .set(&self.store.latest_key(), &latest.to_be_bytes());
        }
        match self.trx.commit().await {
            Ok(committed) => {
                // A transaction that wrote nothing reports -1.
                let version = committed
                    .committed_version()
                    .ok()
                    .filter(|version| *version >= 0);
                if let Some(version) = version {
                    self.store.learn(version, Instant::now());
                }
                Ok(version)
            }
            Err(error) => {
                self.store.forget();
                Err(commit_error(&error))
            }
        }
    }
}
