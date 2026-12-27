use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::{Bound, ControlFlow};
use std::sync::Arc;

use elmdb_storage::locks::sync::{AtomicU32, Ordering as AtomicOrdering, PlainMutex as Mutex};
use elmdb_storage::{
    CommitReceipt, DbFlags, JournalCommitChanges, KvBytes, KvCursor, KvEntry, KvMut, KvRead, KvStore, KvWrite,
    LockScopeId, OwnedKvEntry, StorageError, SubDbHandle, USED_IN_ITS_OWN_CALLBACK, range_within,
};

/// The longest key a put takes, as `elmdb-hardwood`'s `MAX_KEY_BYTES` (`H12`).
pub const MAX_KEY_BYTES: usize = 960 << 10;
/// Maximum named tree length matching `elmdb-hardwood`'s `MAX_TREE_NAME_BYTES` (`H12`).
pub const MAX_TREE_NAME_BYTES: usize = 1024;
const SIM_JOURNAL_WINDOW: usize = 4096;
const SIM_JOURNAL_POINT_KEY_CAP: usize = 256;
/// How many of the newest unsynced commits a crash may stop at. Each is a copy of the whole store.
const CRASH_POINTS: usize = 16;

/// Packs `(epoch, place)` into `hardwood`'s 64-bit monotonic sequence layout `(epoch << 32) | place`.
#[inline]
#[must_use]
pub const fn pack_sim_seq(epoch: u32, place: u32) -> u64 {
    let hi = epoch.to_be_bytes();
    let lo = place.to_be_bytes();
    u64::from_be_bytes([hi[0], hi[1], hi[2], hi[3], lo[0], lo[1], lo[2], lo[3]])
}

#[inline]
#[must_use]
const fn unpack_sim_seq(seq: u64) -> (u32, u32) {
    let b = seq.to_be_bytes();
    (u32::from_be_bytes([b[0], b[1], b[2], b[3]]), u32::from_be_bytes([b[4], b[5], b[6], b[7]]))
}

/// Configuration for `SimKvStore` limits.
#[derive(Debug, Clone, Copy)]
pub struct SimKvConfig {
    pub map_size: usize,
    pub page_size: usize,
}

impl Default for SimKvConfig {
    fn default() -> Self {
        Self { map_size: 64 * 1024 * 1024, page_size: 4096 }
    }
}

/// Ordered key wrapper implementing byte vs. fixed 8-byte native `u64` integer comparison.
#[derive(Debug, Clone)]
enum SimKey {
    Bytes(Vec<u8>),
    Int(u64, [u8; 8]),
}

impl SimKey {
    fn from_slice(flags: DbFlags, bytes: &[u8]) -> Result<Self, StorageError> {
        if flags.integer_key {
            if bytes.len() != 8 {
                return Err(StorageError::BadValSize { len: bytes.len() });
            }
            let arr: [u8; 8] = bytes.try_into().expect("8 bytes");
            Ok(Self::Int(u64::from_ne_bytes(arr), arr))
        } else {
            if bytes.is_empty() || bytes.len() > MAX_KEY_BYTES {
                return Err(StorageError::BadValSize { len: bytes.len() });
            }
            Ok(Self::Bytes(bytes.to_vec()))
        }
    }

    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Bytes(b) => b.as_slice(),
            Self::Int(_, arr) => arr.as_slice(),
        }
    }
}

impl PartialEq for SimKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for SimKey {}

impl Ord for SimKey {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b),
            (Self::Int(a, _), Self::Int(b, _)) => a.cmp(b),
            (Self::Bytes(_), Self::Int(_, _)) => Ordering::Less,
            (Self::Int(_, _), Self::Bytes(_)) => Ordering::Greater,
        }
    }
}

impl PartialOrd for SimKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone)]
struct SimSubDb {
    name: String,
    flags: DbFlags,
    entries: BTreeMap<SimKey, Vec<u8>>,
}

#[derive(Debug, Clone, Default)]
struct SimCommitWriteLog {
    txnid: u64,
    catalog_changed: BTreeSet<String>,
    broad_trees: BTreeSet<String>,
    point_keys: Vec<(String, SimKey)>,
}

#[derive(Debug, Default)]
struct SimReadSet {
    catalog_probes: BTreeSet<String>,
    ranges: Vec<(String, Bound<SimKey>, Bound<SimKey>)>,
}

impl SimReadSet {
    fn record_point(&mut self, tree: &str, key: SimKey) {
        self.ranges.push((tree.to_owned(), Bound::Included(key.clone()), Bound::Included(key)));
    }

    fn record_range(&mut self, tree: &str, lo: Bound<SimKey>, hi: Bound<SimKey>) {
        self.ranges.push((tree.to_owned(), lo, hi));
    }

    fn record_full_tree(&mut self, tree: &str) {
        self.ranges.push((tree.to_owned(), Bound::Unbounded, Bound::Unbounded));
    }

    fn conflicts_with(&self, commit: &SimCommitWriteLog) -> bool {
        if self.catalog_probes.iter().any(|n| commit.catalog_changed.contains(n)) {
            return true;
        }
        for (tree, lo, hi) in &self.ranges {
            if commit.catalog_changed.contains(tree) || commit.broad_trees.contains(tree) {
                return true;
            }
            for (mut_tree, mut_key) in &commit.point_keys {
                if mut_tree == tree && key_in_bounds(mut_key, lo, hi) {
                    return true;
                }
            }
        }
        false
    }
}

fn key_in_bounds(key: &SimKey, lo: &Bound<SimKey>, hi: &Bound<SimKey>) -> bool {
    let after_lo = match lo {
        Bound::Unbounded => true,
        Bound::Included(b) => key >= b,
        Bound::Excluded(b) => key > b,
    };
    let before_hi = match hi {
        Bound::Unbounded => true,
        Bound::Included(b) => key <= b,
        Bound::Excluded(b) => key < b,
    };
    after_lo && before_hi
}

#[derive(Debug, Clone)]
enum SimUnitPoison {
    WriteConflict(String),
    SnapshotExpired(String),
}

impl SimUnitPoison {
    fn to_storage_error(&self) -> StorageError {
        match self {
            Self::WriteConflict(msg) => StorageError::WriteConflict(msg.clone()),
            Self::SnapshotExpired(msg) => StorageError::SnapshotExpired(msg.clone()),
        }
    }
}

#[derive(Debug, Clone)]
struct KvSnapshot {
    txnid: u64,
    by_name: BTreeMap<String, SubDbHandle>,
    dbs: BTreeMap<SubDbHandle, SimSubDb>,
    approx_bytes: usize,
    /// Tracks whether this write snapshot contains any mutation since txn start
    /// (committing a no-op write txn does not bump `txnid`).
    dirty: bool,
    pending_maintains: bool,
    pending_broad_change: bool,
    pending_point_keys: Vec<(String, Vec<u8>)>,
    pending_write_log: SimCommitWriteLog,
}

impl KvSnapshot {
    fn empty() -> Self {
        Self {
            txnid: pack_sim_seq(1, 1),
            by_name: BTreeMap::new(),
            dbs: BTreeMap::new(),
            approx_bytes: 0,
            dirty: false,
            pending_maintains: false,
            pending_broad_change: false,
            pending_point_keys: Vec::new(),
            pending_write_log: SimCommitWriteLog::default(),
        }
    }

    fn record_point_key(&mut self, tree_name: &str, key: &SimKey) {
        self.pending_write_log.point_keys.push((tree_name.to_owned(), key.clone()));
        if self.pending_broad_change {
            return;
        }
        if !matches!(tree_name, "meta" | "entities" | "adj" | "embeddings") {
            return;
        }
        if tree_name == "embeddings" || self.pending_point_keys.len() == SIM_JOURNAL_POINT_KEY_CAP {
            self.pending_broad_change = true;
            self.pending_point_keys.clear();
            return;
        }
        let encoded = match key {
            SimKey::Int(n, _) => n.to_be_bytes().to_vec(),
            SimKey::Bytes(b) => b.clone(),
        };
        self.pending_point_keys.push((tree_name.to_owned(), encoded));
    }
}

struct StoreInner {
    config: SimKvConfig,
    lock_scope: LockScopeId,
    /// Latest committed snapshot in memory (may include unsynced commits).
    mem_snap: Arc<KvSnapshot>,
    /// Latest synced snapshot persisted to durable storage.
    disk_snap: Arc<KvSnapshot>,
    /// The newest commits since the last sync, oldest first, of which a crash keeps some.
    unsynced: VecDeque<Arc<KvSnapshot>>,
    /// How many recoveries there were. A write begun before one cannot commit after it.
    recoveries: u64,
    active_writer: bool,
    /// Store-level monotonic 0-based handle counter (never recycled across savepoint/txn aborts).
    next_handle: u32,
    /// Highest epoch ever begun or scheduled on this store.
    max_seen_epoch: u32,
    /// Unbegun recovery epoch (`Some(E)`) waiting for the next write or sync to seal `(E, 1)`.
    pending_epoch: Option<u32>,
    /// Recorded durable end `place` for closed pre-crash epochs (`epoch -> max_durable_place`).
    epoch_ends: BTreeMap<u32, u32>,
    /// Minimum live snapshot generation (bumped by `expire_open_snapshots`).
    min_live_snap_gen: u64,
    /// Bounded in-memory change journal mirroring `hardwood::Db::changes`.
    journal: VecDeque<JournalCommitChanges>,
    journal_evicted_through: u64,
    /// Per-commit conflict log for optimistic lazy `begin_lazy_write` read-set validation.
    commit_log: VecDeque<SimCommitWriteLog>,
    commit_log_evicted_through: u64,
    /// What becomes of the next commit, whose maker is told that nobody knows.
    unknown_commit: Option<bool>,
}

impl StoreInner {
    fn preview_next_write_txnid(&self) -> u64 {
        match self.pending_epoch {
            Some(ep) => pack_sim_seq(ep, 2),
            None => self.mem_snap.txnid.saturating_add(1),
        }
    }

    fn alloc_next_write_txnid(&mut self) -> u64 {
        match self.pending_epoch.take() {
            Some(ep) => pack_sim_seq(ep, 2),
            None => self.mem_snap.txnid.saturating_add(1),
        }
    }

    fn seal_pending_epoch_for_sync(&mut self) {
        if let Some(ep) = self.pending_epoch.take() {
            let mut sealed = (*self.mem_snap).clone();
            sealed.txnid = pack_sim_seq(ep, 1);
            sealed.dirty = false;
            self.mem_snap = Arc::new(sealed);
        }
    }

    /// Whether a recovery took commit `seq` back.
    fn is_lost(&self, seq: u64) -> bool {
        let (epoch, place) = unpack_sim_seq(seq);
        self.epoch_ends.get(&epoch).is_some_and(|end| place > *end)
    }

    /// Ends the session with `kept` as the newest commit there is, as a recovery finds it. Every transaction open
    /// before is refused after, and the next write or sync begins a new epoch.
    fn recover(&mut self, kept: Arc<KvSnapshot>) {
        let newest = kept.txnid;
        let (epoch, place) = unpack_sim_seq(newest);
        self.epoch_ends.insert(epoch, place);
        for later in epoch + 1..=self.max_seen_epoch {
            self.epoch_ends.insert(later, 0);
        }
        self.max_seen_epoch = self.max_seen_epoch.saturating_add(1);
        self.pending_epoch = Some(self.max_seen_epoch);
        self.mem_snap = kept;
        self.unsynced.retain(|commit| commit.txnid <= newest);
        self.recoveries += 1;
        self.active_writer = false;
        self.min_live_snap_gen = self.min_live_snap_gen.saturating_add(1);
        self.journal.retain(|entry| entry.txnid <= newest);
        self.journal_evicted_through = self.journal_evicted_through.min(newest);
        self.commit_log.retain(|entry| entry.txnid <= newest);
        self.commit_log_evicted_through = self.commit_log_evicted_through.min(newest);
    }

    fn sync(&mut self) {
        self.seal_pending_epoch_for_sync();
        self.disk_snap = Arc::clone(&self.mem_snap);
        self.unsynced.clear();
    }

    fn alloc_handle(&mut self) -> Result<SubDbHandle, StorageError> {
        let raw = self.next_handle;
        self.next_handle = self
            .next_handle
            .checked_add(1)
            .ok_or_else(|| StorageError::ResourceLimit("simulated sub-DB handle space exhausted".to_owned()))?;
        Ok(SubDbHandle::from_raw(raw))
    }
}

/// Deterministic in-memory MVCC KV store that behaves as `HardwoodKvStore` does towards the layers above it
/// (`H12`): epoch-packed `(epoch << 32) | place` sequences, optimistic lazy read-to-write units with
/// tracked read-set `WriteConflict` detection, sequence-verified `sync_seq`, `SnapshotExpired` fault
/// injection, 0-based never-recycled `SubDbHandle`s, native counted B-tree operations, and recoveries that take
/// back unsynced commits and end every open transaction.
///
/// It differs where a test needs the real store:
/// - a second writer is refused with `InvalidState`, where Hardwood waits for the first
/// - a lazy unit that stops a scan early depends on the whole range it asked for, so it conflicts more often
/// - an expired snapshot refuses the next read, where Hardwood may answer it and say so once the transaction ends
/// - there is no change feed or cursor, wake pump, durability worker, replacement or storage thread
#[derive(Clone)]
pub struct SimKvStore {
    inner: Arc<Mutex<StoreInner>>,
    staging: Arc<elmdb_storage::locks::sync::RwLock<()>>,
    inject_commit_io_fails: Arc<AtomicU32>,
    inject_commit_corrupt_fails: Arc<AtomicU32>,
    inject_sync_io_fails: Arc<AtomicU32>,
    inject_snapshot_expired_fails: Arc<AtomicU32>,
}

impl SimKvStore {
    pub fn new(config: SimKvConfig) -> Self {
        let initial = Arc::new(KvSnapshot::empty());
        Self {
            inner: Arc::new(Mutex::new(StoreInner {
                config,
                lock_scope: LockScopeId::fresh(),
                mem_snap: Arc::clone(&initial),
                disk_snap: initial,
                unsynced: VecDeque::new(),
                recoveries: 0,
                active_writer: false,
                next_handle: 0,
                max_seen_epoch: 1,
                pending_epoch: None,
                epoch_ends: BTreeMap::new(),
                min_live_snap_gen: 0,
                journal: VecDeque::new(),
                journal_evicted_through: 0,
                commit_log: VecDeque::new(),
                commit_log_evicted_through: 0,
                unknown_commit: None,
            })),
            staging: Arc::new(elmdb_storage::locks::sync::RwLock::new(())),
            inject_commit_io_fails: Arc::new(AtomicU32::new(0)),
            inject_commit_corrupt_fails: Arc::new(AtomicU32::new(0)),
            inject_sync_io_fails: Arc::new(AtomicU32::new(0)),
            inject_snapshot_expired_fails: Arc::new(AtomicU32::new(0)),
        }
    }

    /// Injects `count` simulated I/O failures on upcoming `KvWrite::commit` calls.
    pub fn inject_commit_io_failures(&self, count: u32) {
        self.inject_commit_io_fails.store(count, AtomicOrdering::SeqCst);
    }

    /// Injects `count` simulated corruption failures on upcoming `KvWrite::commit` calls.
    pub fn inject_commit_corruption_failures(&self, count: u32) {
        self.inject_commit_corrupt_fails.store(count, AtomicOrdering::SeqCst);
    }

    /// Injects `count` simulated I/O failures on upcoming `sync()` / `sync_seq()` calls.
    pub fn inject_sync_io_failures(&self, count: u32) {
        self.inject_sync_io_fails.store(count, AtomicOrdering::SeqCst);
    }

    /// Injects `count` simulated `StorageError::SnapshotExpired` errors on upcoming snapshot reads.
    pub fn inject_snapshot_expired_failures(&self, count: u32) {
        self.inject_snapshot_expired_fails.store(count, AtomicOrdering::SeqCst);
    }

    /// Expires all currently open `SimRoTxn` and un-upgraded lazy `SimRwTxn` snapshots.
    pub fn expire_open_snapshots(&self) {
        let mut inner = self.inner.lock();
        inner.min_live_snap_gen = inner.min_live_snap_gen.saturating_add(1);
    }

    /// Makes the next commit that changes something answer that its outcome is unknown, as Hardwood does when the
    /// session fails while the commit's record is on its way. `made` says whether the recovery that follows finds the
    /// commit. It finds every commit before it.
    pub fn inject_unknown_commit(&self, made: bool) {
        self.inner.lock().unknown_commit = Some(made);
    }

    /// Simulates a loss of power that takes every unsynced commit with it.
    pub fn crash_power_loss(&self) {
        let mut inner = self.inner.lock();
        let synced = Arc::clone(&inner.disk_snap);
        inner.recover(synced);
    }

    /// Simulates a loss of power that the last sync and any number of the commits after it survive, as a disk may have
    /// written some that nobody waited for. Those are still not synced, so the next loss may take them. Returns the
    /// newest commit there is.
    pub fn crash_power_loss_at_random(&self, rng: &mut crate::SimRng) -> u64 {
        let mut inner = self.inner.lock();
        let kept = match rng.gen_range(inner.unsynced.len() + 1) {
            0 => Arc::clone(&inner.disk_snap),
            n => Arc::clone(&inner.unsynced[n - 1]),
        };
        inner.recover(kept);
        inner.mem_snap.txnid
    }

    fn take_fault(counter: &AtomicU32) -> bool {
        let mut cur = counter.load(AtomicOrdering::SeqCst);
        while cur > 0 {
            match counter.compare_exchange_weak(cur, cur - 1, AtomicOrdering::SeqCst, AtomicOrdering::SeqCst) {
                Ok(_) => return true,
                Err(next) => cur = next,
            }
        }
        false
    }
}

impl Default for SimKvStore {
    fn default() -> Self {
        Self::new(SimKvConfig::default())
    }
}

/// Whether a callback of a transaction is running, during which nothing may use that transaction ([`KvRead`]).
///
/// Nothing in the simulator would mind, but Hardwood refuses it. Here it is a panic, so that no test can miss it.
#[derive(Debug, Default)]
struct InCallback(Cell<bool>);

impl InCallback {
    fn check(&self) {
        assert!(!self.0.get(), "{USED_IN_ITS_OWN_CALLBACK}");
    }

    /// A callback runs until the answer is dropped.
    fn enter(&self) -> impl Drop + '_ {
        struct Left<'a>(&'a Cell<bool>);
        impl Drop for Left<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }
        self.check();
        self.0.set(true);
        Left(&self.0)
    }
}

pub struct SimRoTxn {
    inner: Arc<Mutex<StoreInner>>,
    inject_snapshot_expired_fails: Arc<AtomicU32>,
    snap_gen: u64,
    snapshot: Arc<KvSnapshot>,
    in_callback: InCallback,
}

impl SimRoTxn {
    fn check_live(&self) -> Result<(), StorageError> {
        self.in_callback.check();
        if SimKvStore::take_fault(&self.inject_snapshot_expired_fails)
            || self.snap_gen < self.inner.lock().min_live_snap_gen
        {
            return Err(StorageError::SnapshotExpired("simulated read snapshot expired".to_owned()));
        }
        Ok(())
    }
}

pub struct SimRwTxn {
    inner: Arc<Mutex<StoreInner>>,
    inject_commit_io_fails: Arc<AtomicU32>,
    inject_commit_corrupt_fails: Arc<AtomicU32>,
    inject_snapshot_expired_fails: Arc<AtomicU32>,
    snap_gen: u64,
    /// How many recoveries there had been when this transaction became the writer.
    recoveries: u64,
    is_lazy: bool,
    upgraded: bool,
    reads_from: u64,
    started_non_empty: bool,
    pending_commit_seq: Option<u64>,
    read_set: Mutex<Option<SimReadSet>>,
    poison: Option<SimUnitPoison>,
    /// Stack of CoW working snapshots; index 0 is the root write txn, indices 1.. are nested savepoints.
    stack: Vec<KvSnapshot>,
    in_callback: InCallback,
    finished: bool,
}

#[derive(Debug, Clone, Copy)]
enum CursorPos<'txn> {
    Unpositioned,
    At(&'txn SimKey),
    Bof,
    Eof,
}

pub struct SimCursor<'txn> {
    db: &'txn SimSubDb,
    /// The keys it stays among. All of the tree's, but after a `seek_within`
    within: (Bound<SimKey>, Bound<SimKey>),
    pos: CursorPos<'txn>,
    in_callback: &'txn InCallback,
}

const WHOLE_TREE: (Bound<SimKey>, Bound<SimKey>) = (Bound::Unbounded, Bound::Unbounded);

impl<'txn> SimCursor<'txn> {
    /// Goes to an entry, or to the end of the keys where there is none.
    fn go_to(&mut self, entry: Option<(&'txn SimKey, &'txn Vec<u8>)>, end: CursorPos<'txn>) -> Option<KvEntry<'txn>> {
        self.pos = entry.map_or(end, |(k, _)| CursorPos::At(k));
        entry.map(|(k, v)| (Cow::Borrowed(k.as_bytes()), Cow::Borrowed(v.as_slice())))
    }

    fn first_within(&mut self) -> Option<KvEntry<'txn>> {
        let entry = self.db.entries.range(self.within.clone()).next();
        self.go_to(entry, CursorPos::Eof)
    }

    fn last_within(&mut self) -> Option<KvEntry<'txn>> {
        let entry = self.db.entries.range(self.within.clone()).next_back();
        self.go_to(entry, CursorPos::Bof)
    }
}

impl<'txn> KvCursor<'txn> for SimCursor<'txn> {
    fn first(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError> {
        self.in_callback.check();
        self.within = WHOLE_TREE;
        Ok(self.first_within())
    }

    fn last(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError> {
        self.in_callback.check();
        self.within = WHOLE_TREE;
        Ok(self.last_within())
    }

    fn seek_ge(&mut self, key: &[u8]) -> Result<Option<KvEntry<'txn>>, StorageError> {
        self.in_callback.check();
        let parsed = SimKey::from_slice(self.db.flags, key)?;
        self.within = WHOLE_TREE;
        let entry = self.db.entries.range((Bound::Included(parsed), Bound::Unbounded)).next();
        Ok(self.go_to(entry, CursorPos::Eof))
    }

    fn seek_within(&mut self, prefix: &[u8], from: &[u8]) -> Result<Option<KvEntry<'txn>>, StorageError> {
        self.in_callback.check();
        let (_, end) = range_within(self.db.flags, prefix, from)?;
        let start = Bound::Included(SimKey::from_slice(self.db.flags, from)?);
        let end = end.map(SimKey::Bytes);
        let entry = self.db.entries.range((start, end.clone())).next();
        self.within = (Bound::Included(SimKey::Bytes(prefix.to_vec())), end);
        Ok(self.go_to(entry, CursorPos::Eof))
    }

    fn seek_exact(&mut self, key: &[u8]) -> Result<Option<KvBytes<'txn>>, StorageError> {
        self.in_callback.check();
        let parsed = SimKey::from_slice(self.db.flags, key)?;
        self.within = WHOLE_TREE;
        let entry = self.db.entries.get_key_value(&parsed);
        Ok(self.go_to(entry, CursorPos::Unpositioned).map(|(_, v)| v))
    }

    fn next(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError> {
        self.in_callback.check();
        Ok(match self.pos {
            CursorPos::Unpositioned | CursorPos::Bof => self.first_within(),
            CursorPos::Eof => None,
            CursorPos::At(cur) => {
                let rest = (Bound::Excluded(cur), self.within.1.as_ref());
                let entry = self.db.entries.range::<SimKey, _>(rest).next();
                self.go_to(entry, CursorPos::Eof)
            }
        })
    }

    fn prev(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError> {
        self.in_callback.check();
        Ok(match self.pos {
            CursorPos::Unpositioned | CursorPos::Eof => self.last_within(),
            CursorPos::Bof => None,
            CursorPos::At(cur) => {
                let rest = (self.within.0.as_ref(), Bound::Excluded(cur));
                let entry = self.db.entries.range::<SimKey, _>(rest).next_back();
                self.go_to(entry, CursorPos::Bof)
            }
        })
    }
}

fn validate_subdb_name(name: &str) -> Result<(), StorageError> {
    if name.is_empty() || name.len() > MAX_TREE_NAME_BYTES {
        return Err(StorageError::BadValSize { len: name.len() });
    }
    if name.starts_with('\0') {
        return Err(StorageError::InvalidArgument("sub-DB name cannot start with reserved NUL byte".into()));
    }
    if name.as_bytes().contains(&0) {
        return Err(StorageError::InvalidState("sub-DB name contains interior NUL".into()));
    }
    Ok(())
}

fn read_get<'a>(
    snap: &'a KvSnapshot,
    db: SubDbHandle,
    key: &[u8],
    track: Option<&mut SimReadSet>,
) -> Result<Option<KvBytes<'a>>, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    let parsed = SimKey::from_slice(sub.flags, key)?;
    if let Some(rs) = track {
        rs.record_point(&sub.name, parsed.clone());
    }
    Ok(sub.entries.get(&parsed).map(|v| Cow::Borrowed(v.as_slice())))
}

fn read_get_with<R, E>(
    snap: &KvSnapshot,
    db: SubDbHandle,
    key: &[u8],
    track: Option<&mut SimReadSet>,
    f: impl FnOnce(&[u8]) -> Result<R, E>,
) -> Result<Option<R>, E>
where
    E: From<StorageError>,
{
    let sub = snap.dbs.get(&db).ok_or_else(|| E::from(StorageError::InvalidSubDb { handle: db.raw() }))?;
    let parsed = SimKey::from_slice(sub.flags, key).map_err(E::from)?;
    if let Some(rs) = track {
        rs.record_point(&sub.name, parsed.clone());
    }
    match sub.entries.get(&parsed) {
        Some(v) => f(v.as_slice()).map(Some),
        None => Ok(None),
    }
}

fn read_get_many_with<K, E>(
    snap: &KvSnapshot,
    db: SubDbHandle,
    keys: &[K],
    track: Option<&mut SimReadSet>,
    mut each: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
) -> Result<(), E>
where
    K: AsRef<[u8]>,
    E: From<StorageError>,
{
    let sub = snap.dbs.get(&db).ok_or_else(|| E::from(StorageError::InvalidSubDb { handle: db.raw() }))?;
    let mut parsed = Vec::with_capacity(keys.len());
    for k in keys {
        let sk = SimKey::from_slice(sub.flags, k.as_ref()).map_err(E::from)?;
        if let Some(prev) = parsed.last()
            && sk < *prev
        {
            return Err(E::from(StorageError::InvalidArgument(
                "get_many_with keys must be sorted in ascending sub-DB order".to_owned(),
            )));
        }
        parsed.push(sk);
    }
    if let Some(rs) = track {
        for sk in &parsed {
            rs.record_point(&sub.name, sk.clone());
        }
    }
    for (idx, sk) in parsed.iter().enumerate() {
        match sub.entries.get(sk) {
            Some(v) => each(idx, Some(v.as_slice()))?,
            None => each(idx, None)?,
        }
    }
    Ok(())
}

fn parse_sim_bound(flags: DbFlags, bound: Bound<&[u8]>) -> Result<Bound<SimKey>, StorageError> {
    Ok(match bound {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(b) => {
            if flags.integer_key {
                Bound::Included(SimKey::from_slice(flags, b)?)
            } else {
                Bound::Included(SimKey::Bytes(b.to_vec()))
            }
        }
        Bound::Excluded(b) => {
            if flags.integer_key {
                Bound::Excluded(SimKey::from_slice(flags, b)?)
            } else {
                Bound::Excluded(SimKey::Bytes(b.to_vec()))
            }
        }
    })
}

fn sim_range_is_empty(start: &Bound<SimKey>, end: &Bound<SimKey>) -> bool {
    match (start, end) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
        (Bound::Included(lo), Bound::Included(hi)) => lo > hi,
        (Bound::Included(lo), Bound::Excluded(hi))
        | (Bound::Excluded(lo), Bound::Included(hi))
        | (Bound::Excluded(lo), Bound::Excluded(hi)) => lo >= hi,
    }
}

fn read_scan_with<B, E>(
    snap: &KvSnapshot,
    db: SubDbHandle,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    reverse: bool,
    track: Option<&mut SimReadSet>,
    mut each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
) -> Result<Option<B>, E>
where
    E: From<StorageError>,
{
    let sub = snap.dbs.get(&db).ok_or_else(|| E::from(StorageError::InvalidSubDb { handle: db.raw() }))?;
    let lo = parse_sim_bound(sub.flags, start).map_err(E::from)?;
    let hi = parse_sim_bound(sub.flags, end).map_err(E::from)?;
    if let Some(rs) = track {
        rs.record_range(&sub.name, lo.clone(), hi.clone());
    }
    if sim_range_is_empty(&lo, &hi) {
        return Ok(None);
    }
    if !reverse {
        for (k, v) in sub.entries.range((lo, hi)) {
            if let ControlFlow::Break(b) = each(k.as_bytes(), v.as_slice())? {
                return Ok(Some(b));
            }
        }
    } else {
        for (k, v) in sub.entries.range((lo, hi)).rev() {
            if let ControlFlow::Break(b) = each(k.as_bytes(), v.as_slice())? {
                return Ok(Some(b));
            }
        }
    }
    Ok(None)
}

fn read_count_in(
    snap: &KvSnapshot,
    db: SubDbHandle,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    track: Option<&mut SimReadSet>,
) -> Result<Option<u64>, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    let lo = parse_sim_bound(sub.flags, start)?;
    let hi = parse_sim_bound(sub.flags, end)?;
    if let Some(rs) = track {
        rs.record_range(&sub.name, lo.clone(), hi.clone());
    }
    if sim_range_is_empty(&lo, &hi) {
        return Ok(Some(0));
    }
    Ok(Some(sub.entries.range((lo, hi)).count() as u64))
}

fn read_rank(
    snap: &KvSnapshot,
    db: SubDbHandle,
    key: &[u8],
    track: Option<&mut SimReadSet>,
) -> Result<Option<u64>, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    let sk = if sub.flags.integer_key { SimKey::from_slice(sub.flags, key)? } else { SimKey::Bytes(key.to_vec()) };
    if let Some(rs) = track {
        rs.record_full_tree(&sub.name);
    }
    Ok(Some(sub.entries.range((Bound::Unbounded, Bound::Excluded(sk))).count() as u64))
}

fn read_select<'a>(
    snap: &'a KvSnapshot,
    db: SubDbHandle,
    n: u64,
    track: Option<&mut SimReadSet>,
) -> Result<Option<Option<KvEntry<'a>>>, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    if let Some(rs) = track {
        rs.record_full_tree(&sub.name);
    }
    let Ok(idx) = usize::try_from(n) else {
        return Ok(Some(None));
    };
    Ok(Some(sub.entries.iter().nth(idx).map(|(k, v)| (Cow::Borrowed(k.as_bytes()), Cow::Borrowed(v.as_slice())))))
}

fn read_scan_range_bounded(
    snap: &KvSnapshot,
    db: SubDbHandle,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    reverse: bool,
    limit: usize,
    track: Option<&mut SimReadSet>,
) -> Result<Option<Vec<OwnedKvEntry>>, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    let lo = parse_sim_bound(sub.flags, start)?;
    let hi = parse_sim_bound(sub.flags, end)?;
    if let Some(rs) = track {
        rs.record_range(&sub.name, lo.clone(), hi.clone());
    }
    if limit == 0 || sim_range_is_empty(&lo, &hi) {
        return Ok(Some(Vec::new()));
    }
    let mut out = Vec::new();
    if !reverse {
        for (k, v) in sub.entries.range((lo, hi)).take(limit) {
            out.push((k.as_bytes().to_vec(), v.clone()));
        }
    } else {
        for (k, v) in sub.entries.range((lo, hi)).rev().take(limit) {
            out.push((k.as_bytes().to_vec(), v.clone()));
        }
    }
    Ok(Some(out))
}

fn read_cursor<'a>(
    snap: &'a KvSnapshot,
    db: SubDbHandle,
    in_callback: &'a InCallback,
    track: Option<&mut SimReadSet>,
) -> Result<SimCursor<'a>, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    if let Some(rs) = track {
        rs.record_full_tree(&sub.name);
    }
    Ok(SimCursor { db: sub, within: WHOLE_TREE, pos: CursorPos::Unpositioned, in_callback })
}

fn read_entries(snap: &KvSnapshot, db: SubDbHandle, track: Option<&mut SimReadSet>) -> Result<u64, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    if let Some(rs) = track {
        rs.record_full_tree(&sub.name);
    }
    Ok(sub.entries.len() as u64)
}

fn read_open_existing(
    snap: &KvSnapshot,
    name: &str,
    flags: DbFlags,
    track: Option<&mut SimReadSet>,
) -> Result<Option<SubDbHandle>, StorageError> {
    validate_subdb_name(name)?;
    if let Some(rs) = track {
        rs.catalog_probes.insert(name.to_owned());
    }
    let Some(&handle) = snap.by_name.get(name) else {
        return Ok(None);
    };
    let sub = snap.dbs.get(&handle).ok_or(StorageError::InvalidSubDb { handle: handle.raw() })?;
    if sub.flags != flags {
        return Err(StorageError::InvalidState(format!(
            "sub-DB '{name}' opened with conflicting flags ({flags:?} vs {:?})",
            sub.flags
        )));
    }
    Ok(Some(handle))
}

fn read_is_integer_key(snap: &KvSnapshot, db: SubDbHandle) -> Result<bool, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    Ok(sub.flags.integer_key)
}

impl KvRead for SimRoTxn {
    type Cursor<'a> = SimCursor<'a>;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
        self.check_live()?;
        read_get(&self.snapshot, db, key, None)
    }

    fn get_with<R, E>(&self, db: SubDbHandle, key: &[u8], f: impl FnOnce(&[u8]) -> Result<R, E>) -> Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        self.check_live().map_err(E::from)?;
        let _in_callback = self.in_callback.enter();
        read_get_with(&self.snapshot, db, key, None, f)
    }

    fn get_many_with<K, E>(
        &self,
        db: SubDbHandle,
        keys: &[K],
        each: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E>
    where
        K: AsRef<[u8]>,
        E: From<StorageError>,
    {
        self.check_live().map_err(E::from)?;
        let _in_callback = self.in_callback.enter();
        read_get_many_with(&self.snapshot, db, keys, None, each)
    }

    fn scan_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<Option<B>, E>
    where
        E: From<StorageError>,
    {
        self.check_live().map_err(E::from)?;
        let _in_callback = self.in_callback.enter();
        read_scan_with(&self.snapshot, db, start, end, reverse, None, each)
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        self.check_live()?;
        read_cursor(&self.snapshot, db, &self.in_callback, None)
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        self.check_live()?;
        read_entries(&self.snapshot, db, None)
    }

    fn count_in(&self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<Option<u64>, StorageError> {
        self.check_live()?;
        read_count_in(&self.snapshot, db, start, end, None)
    }

    fn rank(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<u64>, StorageError> {
        self.check_live()?;
        read_rank(&self.snapshot, db, key, None)
    }

    fn select(&self, db: SubDbHandle, n: u64) -> Result<Option<Option<KvEntry<'_>>>, StorageError> {
        self.check_live()?;
        read_select(&self.snapshot, db, n, None)
    }

    fn scan_range_bounded(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Option<Vec<OwnedKvEntry>>, StorageError> {
        self.check_live()?;
        read_scan_range_bounded(&self.snapshot, db, start, end, reverse, limit, None)
    }

    fn txnid(&self) -> u64 {
        self.snapshot.txnid
    }

    fn is_read_only(&self) -> bool {
        true
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        self.check_live()?;
        read_open_existing(&self.snapshot, name, flags, None)
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
        read_is_integer_key(&self.snapshot, db)
    }
}

impl SimRwTxn {
    fn top(&self) -> &KvSnapshot {
        self.stack.last().expect("write txn always has root snapshot")
    }

    fn top_mut(&mut self) -> &mut KvSnapshot {
        self.stack.last_mut().expect("write txn always has root snapshot")
    }

    /// Refuses a write that was open when the store was recovered: what it read may be gone.
    fn check_same_session(&self, inner: &StoreInner) -> Result<(), StorageError> {
        if self.upgraded && self.recoveries != inner.recoveries {
            return Err(StorageError::SnapshotExpired("simulated write was open across a recovery".to_owned()));
        }
        Ok(())
    }

    fn check_read_live(&self) -> Result<(), StorageError> {
        self.in_callback.check();
        if let Some(ref p) = self.poison {
            return Err(p.to_storage_error());
        }
        self.check_same_session(&self.inner.lock())?;
        if self.is_lazy
            && !self.upgraded
            && (SimKvStore::take_fault(&self.inject_snapshot_expired_fails)
                || self.snap_gen < self.inner.lock().min_live_snap_gen)
        {
            return Err(StorageError::SnapshotExpired("simulated lazy unit snapshot expired".to_owned()));
        }
        Ok(())
    }

    fn upgrade_if_lazy(&mut self) -> Result<(), StorageError> {
        if let Some(ref p) = self.poison {
            return Err(p.to_storage_error());
        }
        if !self.is_lazy || self.upgraded {
            return self.check_same_session(&self.inner.lock());
        }
        if SimKvStore::take_fault(&self.inject_snapshot_expired_fails) {
            let p = SimUnitPoison::SnapshotExpired("simulated lazy unit snapshot expired on upgrade".to_owned());
            let err = p.to_storage_error();
            self.poison = Some(p);
            self.finished = true;
            return Err(err);
        }
        let mut inner = self.inner.lock();
        if self.snap_gen < inner.min_live_snap_gen {
            let p = SimUnitPoison::SnapshotExpired("simulated lazy unit snapshot expired on upgrade".to_owned());
            let err = p.to_storage_error();
            self.poison = Some(p);
            self.finished = true;
            return Err(err);
        }
        if inner.active_writer {
            return Err(StorageError::InvalidState("concurrent write transaction already active".into()));
        }
        let taken_rs = self.read_set.lock().take().unwrap_or_default();
        if self.reads_from < inner.commit_log_evicted_through {
            let p = SimUnitPoison::SnapshotExpired("simulated lazy unit fell behind commit conflict window".to_owned());
            let err = p.to_storage_error();
            self.poison = Some(p);
            self.finished = true;
            return Err(err);
        }
        for entry in &inner.commit_log {
            if entry.txnid > self.reads_from && taken_rs.conflicts_with(entry) {
                let p = SimUnitPoison::WriteConflict("simulated lazy unit read-set conflict on upgrade".to_owned());
                let err = p.to_storage_error();
                self.poison = Some(p);
                self.finished = true;
                return Err(err);
            }
        }
        inner.active_writer = true;
        self.recoveries = inner.recoveries;
        let new_reads_from = inner.mem_snap.txnid;
        let next_seq = inner.preview_next_write_txnid();
        let depth = self.stack.len();
        let mut rebased = (*inner.mem_snap).clone();
        rebased.dirty = false;
        rebased.pending_maintains = false;
        rebased.pending_broad_change = false;
        rebased.pending_point_keys.clear();
        rebased.pending_write_log = SimCommitWriteLog::default();
        self.stack = vec![rebased; depth];
        self.reads_from = new_reads_from;
        self.started_non_empty = !inner.mem_snap.dbs.is_empty();
        self.pending_commit_seq = Some(next_seq);
        self.upgraded = true;
        Ok(())
    }
}

impl Drop for SimRwTxn {
    fn drop(&mut self) {
        if !self.finished && self.upgraded {
            let mut inner = self.inner.lock();
            // After a recovery the writer may be someone else.
            if inner.recoveries == self.recoveries {
                inner.active_writer = false;
            }
        }
    }
}

impl KvRead for SimRwTxn {
    type Cursor<'a> = SimCursor<'a>;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
        self.check_read_live()?;
        let mut guard = self.read_set.lock();
        read_get(self.top(), db, key, guard.as_mut())
    }

    fn get_with<R, E>(&self, db: SubDbHandle, key: &[u8], f: impl FnOnce(&[u8]) -> Result<R, E>) -> Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        self.check_read_live().map_err(E::from)?;
        let _in_callback = self.in_callback.enter();
        let mut guard = self.read_set.lock();
        read_get_with(self.top(), db, key, guard.as_mut(), f)
    }

    fn get_many_with<K, E>(
        &self,
        db: SubDbHandle,
        keys: &[K],
        each: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E>
    where
        K: AsRef<[u8]>,
        E: From<StorageError>,
    {
        self.check_read_live().map_err(E::from)?;
        let _in_callback = self.in_callback.enter();
        let mut guard = self.read_set.lock();
        read_get_many_with(self.top(), db, keys, guard.as_mut(), each)
    }

    fn scan_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<Option<B>, E>
    where
        E: From<StorageError>,
    {
        self.check_read_live().map_err(E::from)?;
        let _in_callback = self.in_callback.enter();
        let mut guard = self.read_set.lock();
        read_scan_with(self.top(), db, start, end, reverse, guard.as_mut(), each)
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        self.check_read_live()?;
        let mut guard = self.read_set.lock();
        read_cursor(self.top(), db, &self.in_callback, guard.as_mut())
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        self.check_read_live()?;
        let mut guard = self.read_set.lock();
        read_entries(self.top(), db, guard.as_mut())
    }

    fn count_in(&self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<Option<u64>, StorageError> {
        self.check_read_live()?;
        let mut guard = self.read_set.lock();
        read_count_in(self.top(), db, start, end, guard.as_mut())
    }

    fn rank(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<u64>, StorageError> {
        self.check_read_live()?;
        let mut guard = self.read_set.lock();
        read_rank(self.top(), db, key, guard.as_mut())
    }

    fn select(&self, db: SubDbHandle, n: u64) -> Result<Option<Option<KvEntry<'_>>>, StorageError> {
        self.check_read_live()?;
        let mut guard = self.read_set.lock();
        read_select(self.top(), db, n, guard.as_mut())
    }

    fn scan_range_bounded(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Option<Vec<OwnedKvEntry>>, StorageError> {
        self.check_read_live()?;
        let mut guard = self.read_set.lock();
        read_scan_range_bounded(self.top(), db, start, end, reverse, limit, guard.as_mut())
    }

    fn txnid(&self) -> u64 {
        self.pending_commit_seq.unwrap_or(self.reads_from)
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        self.check_read_live()?;
        let mut guard = self.read_set.lock();
        read_open_existing(self.top(), name, flags, guard.as_mut())
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
        if let Some(ref p) = self.poison {
            return Err(p.to_storage_error());
        }
        read_is_integer_key(self.top(), db)
    }
}

impl KvMut for SimRwTxn {
    fn open_subdb(&mut self, name: &str, flags: DbFlags) -> Result<SubDbHandle, StorageError> {
        validate_subdb_name(name)?;
        self.upgrade_if_lazy()?;
        if let Some(&handle) = self.top().by_name.get(name) {
            let sub = self.top().dbs.get(&handle).ok_or(StorageError::InvalidSubDb { handle: handle.raw() })?;
            if sub.flags != flags {
                return Err(StorageError::InvalidState(format!(
                    "sub-DB '{name}' opened with conflicting flags ({flags:?} vs {:?})",
                    sub.flags
                )));
            }
            return Ok(handle);
        }
        let handle = self.inner.lock().alloc_handle()?;
        let snap = self.top_mut();
        snap.by_name.insert(name.to_owned(), handle);
        snap.dbs.insert(handle, SimSubDb { name: name.to_owned(), flags, entries: BTreeMap::new() });
        snap.pending_write_log.catalog_changed.insert(name.to_owned());
        snap.dirty = true;
        Ok(handle)
    }

    fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<(), StorageError> {
        self.upgrade_if_lazy()?;
        let map_size = self.inner.lock().config.map_size;
        let snap = self.top_mut();
        let (parsed, tree_name, next_bytes) = {
            let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
            let parsed = SimKey::from_slice(sub.flags, key)?;
            let prev_len = sub.entries.get(&parsed).map(|v| parsed.as_bytes().len() + v.len()).unwrap_or(0);
            let new_len = parsed.as_bytes().len() + val.len();
            let next_bytes = snap.approx_bytes.saturating_sub(prev_len).saturating_add(new_len);
            if next_bytes > map_size {
                return Err(StorageError::StorageFull(format!(
                    "simulated store capacity exceeded ({next_bytes} > {map_size})"
                )));
            }
            (parsed, sub.name.clone(), next_bytes)
        };
        snap.record_point_key(&tree_name, &parsed);
        snap.dbs.get_mut(&db).expect("subdb verified").entries.insert(parsed, val.to_vec());
        snap.approx_bytes = next_bytes;
        snap.dirty = true;
        Ok(())
    }

    fn put_no_overwrite(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<bool, StorageError> {
        self.upgrade_if_lazy()?;
        let snap = self.top();
        let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
        let parsed = SimKey::from_slice(sub.flags, key)?;
        if sub.entries.contains_key(&parsed) {
            return Ok(false);
        }
        self.put(db, key, val)?;
        Ok(true)
    }

    fn del(&mut self, db: SubDbHandle, key: &[u8]) -> Result<bool, StorageError> {
        self.upgrade_if_lazy()?;
        let snap = self.top_mut();
        let (parsed, tree_name) = {
            let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
            (SimKey::from_slice(sub.flags, key)?, sub.name.clone())
        };
        let removed = snap.dbs.get_mut(&db).expect("subdb verified").entries.remove(&parsed);
        match removed {
            Some(old) => {
                let freed = parsed.as_bytes().len() + old.len();
                snap.approx_bytes = snap.approx_bytes.saturating_sub(freed);
                snap.record_point_key(&tree_name, &parsed);
                snap.dirty = true;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn truncate(&mut self, db: SubDbHandle) -> Result<(), StorageError> {
        self.upgrade_if_lazy()?;
        let snap = self.top_mut();
        let sub = snap.dbs.get_mut(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
        let tree_name = sub.name.clone();
        if !sub.entries.is_empty() {
            let freed: usize = sub.entries.iter().map(|(k, v)| k.as_bytes().len() + v.len()).sum();
            sub.entries.clear();
            snap.approx_bytes = snap.approx_bytes.saturating_sub(freed);
        }
        let is_feed = tree_name == "feed";
        snap.pending_write_log.broad_trees.insert(tree_name);
        if !is_feed {
            snap.pending_broad_change = true;
            snap.pending_point_keys.clear();
        }
        snap.dirty = true;
        Ok(())
    }

    fn drop_subdb(&mut self, name: &str) -> Result<bool, StorageError> {
        validate_subdb_name(name)?;
        self.upgrade_if_lazy()?;
        let snap = self.top_mut();
        let Some(handle) = snap.by_name.remove(name) else {
            return Ok(false);
        };
        if let Some(sub) = snap.dbs.remove(&handle) {
            let freed: usize = sub.entries.iter().map(|(k, v)| k.as_bytes().len() + v.len()).sum();
            snap.approx_bytes = snap.approx_bytes.saturating_sub(freed);
        }
        snap.pending_write_log.catalog_changed.insert(name.to_owned());
        snap.pending_write_log.broad_trees.insert(name.to_owned());
        if name != "feed" {
            snap.pending_broad_change = true;
            snap.pending_point_keys.clear();
        }
        snap.dirty = true;
        Ok(true)
    }

    fn delete_range(&mut self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<u64, StorageError> {
        self.upgrade_if_lazy()?;
        let snap = self.top_mut();
        let sub = snap.dbs.get_mut(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
        let lo = parse_sim_bound(sub.flags, start)?;
        let hi = parse_sim_bound(sub.flags, end)?;
        if sim_range_is_empty(&lo, &hi) {
            return Ok(0);
        }
        let keys: Vec<SimKey> = sub.entries.range((lo, hi)).map(|(k, _)| k.clone()).collect();
        if keys.is_empty() {
            return Ok(0);
        }
        let tree_name = sub.name.clone();
        let mut freed = 0usize;
        for k in &keys {
            if let Some(old) = sub.entries.remove(k) {
                freed += k.as_bytes().len() + old.len();
            }
        }
        snap.approx_bytes = snap.approx_bytes.saturating_sub(freed);
        let is_feed = tree_name == "feed";
        snap.pending_write_log.broad_trees.insert(tree_name);
        if !is_feed {
            snap.pending_broad_change = true;
            snap.pending_point_keys.clear();
        }
        snap.dirty = true;
        Ok(keys.len() as u64)
    }
}

impl KvWrite for SimRwTxn {
    fn started_non_empty(&mut self) -> Result<bool, StorageError> {
        self.upgrade_if_lazy()?;
        Ok(self.started_non_empty)
    }

    fn begin_savepoint(&mut self) -> Result<u32, StorageError> {
        if let Some(ref p) = self.poison {
            return Err(p.to_storage_error());
        }
        let cloned = self.top().clone();
        self.stack.push(cloned);
        Ok(u32::try_from(self.stack.len() - 1).expect("savepoint depth fits u32"))
    }

    fn commit_savepoint(&mut self, depth: u32) -> Result<(), StorageError> {
        let actual = self.savepoint_depth();
        if actual == 0 || depth != actual {
            return Err(StorageError::SavepointMismatch { expected: depth, actual });
        }
        if let Some(ref p) = self.poison {
            return Err(p.to_storage_error());
        }
        let child = self.stack.pop().expect("child present");
        *self.top_mut() = child;
        Ok(())
    }

    fn abort_savepoint(&mut self, depth: u32) -> Result<(), StorageError> {
        let actual = self.savepoint_depth();
        if actual == 0 || depth != actual {
            return Err(StorageError::SavepointMismatch { expected: depth, actual });
        }
        self.stack.pop();
        Ok(())
    }

    fn savepoint_depth(&self) -> u32 {
        u32::try_from(self.stack.len().saturating_sub(1)).expect("depth fits u32")
    }

    fn reads_from_seq(&self) -> Option<u64> {
        Some(self.reads_from)
    }

    fn commit_seq_override(&self) -> Option<u64> {
        self.pending_commit_seq
    }

    fn ensure_write_upgraded(&mut self) -> Result<(), StorageError> {
        self.upgrade_if_lazy()
    }

    fn unit_poison_error(&self) -> Option<StorageError> {
        self.poison.as_ref().map(SimUnitPoison::to_storage_error)
    }

    fn mark_maintains(&mut self) -> Result<(), StorageError> {
        self.upgrade_if_lazy()?;
        self.top_mut().pending_maintains = true;
        Ok(())
    }

    fn commit(mut self) -> Result<CommitReceipt, StorageError> {
        let depth = self.savepoint_depth();
        if depth != 0 {
            return Err(StorageError::SavepointMismatch { expected: 0, actual: depth });
        }
        if let Some(ref p) = self.poison {
            return Err(p.to_storage_error());
        }
        if SimKvStore::take_fault(&self.inject_commit_io_fails) {
            return Err(StorageError::Io(std::io::Error::other("injected simulated commit I/O error")));
        }
        if SimKvStore::take_fault(&self.inject_commit_corrupt_fails) {
            return Err(StorageError::Corrupted("injected simulated commit corruption".to_owned()));
        }
        let mut final_snap = self.stack.pop().expect("root snapshot");
        let was_dirty = final_snap.dirty;
        let maintains = final_snap.pending_maintains;
        let has_broad_change = final_snap.pending_broad_change;
        let point_keys = std::mem::take(&mut final_snap.pending_point_keys);
        let mut write_log = std::mem::take(&mut final_snap.pending_write_log);
        final_snap.dirty = false;
        final_snap.pending_maintains = false;
        final_snap.pending_broad_change = false;

        let mut inner = self.inner.lock();
        self.check_same_session(&inner)?;
        if was_dirty {
            let unknown = inner.unknown_commit.take();
            let outcome_unknown =
                || StorageError::DurabilityFailed("simulated commit has an unknown outcome".to_owned());
            if unknown == Some(false) {
                let before = Arc::clone(&inner.mem_snap);
                inner.recover(before);
                self.finished = true;
                return Err(outcome_unknown());
            }
            let txnid = inner.alloc_next_write_txnid();
            final_snap.txnid = txnid;
            write_log.txnid = txnid;
            let arc = Arc::new(final_snap);
            inner.mem_snap = Arc::clone(&arc);
            inner.unsynced.push_back(Arc::clone(&arc));
            if inner.unsynced.len() > CRASH_POINTS {
                inner.unsynced.pop_front();
            }
            inner.journal.push_back(JournalCommitChanges { txnid, maintains, has_broad_change, point_keys });
            while inner.journal.len() > SIM_JOURNAL_WINDOW {
                if let Some(evicted) = inner.journal.pop_front() {
                    inner.journal_evicted_through = inner.journal_evicted_through.max(evicted.txnid);
                }
            }
            inner.commit_log.push_back(write_log);
            while inner.commit_log.len() > SIM_JOURNAL_WINDOW {
                if let Some(evicted) = inner.commit_log.pop_front() {
                    inner.commit_log_evicted_through = inner.commit_log_evicted_through.max(evicted.txnid);
                }
            }
            if self.upgraded {
                inner.active_writer = false;
            }
            self.finished = true;
            if unknown == Some(true) {
                inner.recover(arc);
                return Err(outcome_unknown());
            }
            Ok(CommitReceipt { txnid })
        } else {
            let txnid = if self.upgraded { inner.mem_snap.txnid } else { self.reads_from };
            if self.upgraded {
                inner.active_writer = false;
            }
            self.finished = true;
            Ok(CommitReceipt { txnid })
        }
    }

    fn abort(self) {}
}

impl KvStore for SimKvStore {
    type RoTxn<'a> = SimRoTxn;
    type DirectRoTxn<'a> = SimRoTxn;
    type RwTxn = SimRwTxn;

    fn begin_read(&self) -> Result<Self::RoTxn<'_>, StorageError> {
        let inner = self.inner.lock();
        Ok(SimRoTxn {
            inner: Arc::clone(&self.inner),
            inject_snapshot_expired_fails: Arc::clone(&self.inject_snapshot_expired_fails),
            snap_gen: inner.min_live_snap_gen,
            snapshot: Arc::clone(&inner.mem_snap),
            in_callback: InCallback::default(),
        })
    }

    fn with_read<R, E, F>(&self, f: F) -> Result<R, E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> Result<R, E>,
    {
        let ro = self.begin_read().map_err(E::from)?;
        f(&ro)
    }

    fn staging_lease(&self) -> Result<impl Sized + '_, StorageError> {
        Ok(self.staging.read().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    fn try_staging_reclaim(&self) -> Result<Option<impl Sized + '_>, StorageError> {
        Ok(self.staging.try_write().ok())
    }

    fn begin_write(&self) -> Result<Self::RwTxn, StorageError> {
        let mut inner = self.inner.lock();
        if inner.active_writer {
            return Err(StorageError::InvalidState("concurrent write transaction already active".into()));
        }
        inner.active_writer = true;
        let reads_from = inner.mem_snap.txnid;
        let next_seq = inner.preview_next_write_txnid();
        let snap_gen = inner.min_live_snap_gen;
        let recoveries = inner.recoveries;
        let mut snap = (*inner.mem_snap).clone();
        snap.dirty = false;
        snap.pending_write_log = SimCommitWriteLog::default();
        drop(inner);
        Ok(SimRwTxn {
            inner: Arc::clone(&self.inner),
            inject_commit_io_fails: Arc::clone(&self.inject_commit_io_fails),
            inject_commit_corrupt_fails: Arc::clone(&self.inject_commit_corrupt_fails),
            inject_snapshot_expired_fails: Arc::clone(&self.inject_snapshot_expired_fails),
            snap_gen,
            recoveries,
            is_lazy: false,
            upgraded: true,
            reads_from,
            started_non_empty: !snap.dbs.is_empty(),
            pending_commit_seq: Some(next_seq),
            read_set: Mutex::new(None),
            poison: None,
            stack: vec![snap],
            in_callback: InCallback::default(),
            finished: false,
        })
    }

    fn begin_lazy_write(&self) -> Result<Self::RwTxn, StorageError> {
        let inner = self.inner.lock();
        let reads_from = inner.mem_snap.txnid;
        let snap_gen = inner.min_live_snap_gen;
        let mut snap = (*inner.mem_snap).clone();
        snap.dirty = false;
        snap.pending_write_log = SimCommitWriteLog::default();
        drop(inner);
        Ok(SimRwTxn {
            inner: Arc::clone(&self.inner),
            inject_commit_io_fails: Arc::clone(&self.inject_commit_io_fails),
            inject_commit_corrupt_fails: Arc::clone(&self.inject_commit_corrupt_fails),
            inject_snapshot_expired_fails: Arc::clone(&self.inject_snapshot_expired_fails),
            snap_gen,
            recoveries: 0,
            is_lazy: true,
            upgraded: false,
            reads_from,
            // The writer's base is established only on upgrade.
            started_non_empty: false,
            pending_commit_seq: None,
            read_set: Mutex::new(Some(SimReadSet::default())),
            poison: None,
            stack: vec![snap],
            in_callback: InCallback::default(),
            finished: false,
        })
    }

    fn sync(&self) -> Result<(), StorageError> {
        if Self::take_fault(&self.inject_sync_io_fails) {
            return Err(StorageError::Io(std::io::Error::other("injected simulated sync I/O error")));
        }
        self.inner.lock().sync();
        Ok(())
    }

    fn sync_seq(&self, seq: u64) -> Result<(), StorageError> {
        if seq == 0 {
            return Ok(());
        }
        if Self::take_fault(&self.inject_sync_io_fails) {
            return Err(StorageError::Io(std::io::Error::other("injected simulated sync I/O error")));
        }
        let mut inner = self.inner.lock();
        if unpack_sim_seq(seq).1 == 0 {
            return Err(StorageError::DurabilityFailed(format!("invalid sequence {seq:#x} with place == 0")));
        }
        if inner.is_lost(seq) {
            return Err(StorageError::DurabilityFailed(format!(
                "commit sequence {seq:#x} was lost across crash recovery"
            )));
        }
        inner.seal_pending_epoch_for_sync();
        if seq > inner.mem_snap.txnid {
            return Err(StorageError::DurabilityFailed(format!(
                "commit sequence {seq:#x} is beyond committed head {:#x}",
                inner.mem_snap.txnid
            )));
        }
        inner.sync();
        Ok(())
    }

    fn lock_scope_id(&self) -> LockScopeId {
        self.inner.lock().lock_scope
    }

    fn last_txnid(&self) -> Result<u64, StorageError> {
        Ok(self.inner.lock().mem_snap.txnid)
    }

    fn map_size(&self) -> usize {
        self.inner.lock().config.map_size
    }

    fn page_size(&self) -> usize {
        self.inner.lock().config.page_size
    }

    fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> std::result::Result<bool, StorageError> {
        ro.check_live()?;
        Ok(!ro.snapshot.dbs.is_empty())
    }

    fn journal_changes_since(&self, after_txnid: u64) -> Result<Option<Vec<JournalCommitChanges>>, StorageError> {
        let inner = self.inner.lock();
        if after_txnid < inner.journal_evicted_through || inner.is_lost(after_txnid) {
            return Ok(None);
        }
        Ok(Some(inner.journal.iter().filter(|c| c.txnid > after_txnid).cloned().collect()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lazy_writer_checks_the_catalog_at_upgrade_even_if_the_new_tree_is_empty() {
        let store = SimKvStore::default();
        let mut lazy = store.begin_lazy_write().unwrap();
        let mut peer = store.begin_write().unwrap();
        peer.open_subdb("foreign", DbFlags::DEFAULT).unwrap();
        assert!(!peer.started_non_empty().unwrap());
        peer.commit().unwrap();

        assert!(lazy.started_non_empty().unwrap());
        assert!(matches!(store.begin_write(), Err(StorageError::InvalidState(_))));
        drop(lazy);
        assert!(store.begin_write().unwrap().started_non_empty().unwrap());
    }

    #[test]
    fn a_seek_within_a_prefix_stays_there_until_the_cursor_is_sent_elsewhere() {
        let store = SimKvStore::default();
        let mut rw = store.begin_write().unwrap();
        let db = rw.open_subdb("kv", DbFlags::DEFAULT).unwrap();
        for key in ["a9", "b1", "b2", "b3", "c1"] {
            rw.put(db, key.as_bytes(), b"v").unwrap();
        }
        let mut cur = rw.cursor(db).unwrap();
        let key = |entry: Result<Option<KvEntry<'_>>, StorageError>| {
            entry.unwrap().map(|(key, _)| String::from_utf8(key.into_owned()).unwrap())
        };
        assert_eq!(key(cur.seek_within(b"b", b"b2")).as_deref(), Some("b2"));
        assert_eq!(key(cur.next()).as_deref(), Some("b3"));
        assert_eq!(key(cur.next()), None);
        assert_eq!(key(cur.prev()).as_deref(), Some("b3"));
        assert_eq!(key(cur.seek_within(b"b", b"b")).as_deref(), Some("b1"));
        assert_eq!(key(cur.prev()), None);
        assert_eq!(key(cur.next()).as_deref(), Some("b1"));
        assert_eq!(key(cur.seek_within(b"b", b"b4")), None);
        assert_eq!(key(cur.seek_ge(b"b3")).as_deref(), Some("b3"));
        assert_eq!(key(cur.next()).as_deref(), Some("c1"));
    }

    #[test]
    fn commit_fault_injections_and_power_loss_rollback() {
        let store = SimKvStore::default();

        // Synced commit survives power loss; unsynced commit is rolled back.
        let h = {
            let mut rw = store.begin_write().unwrap();
            let h = rw.open_subdb("kv", DbFlags::DEFAULT).unwrap();
            rw.put(h, b"k", b"v1").unwrap();
            let r = rw.commit().unwrap();
            assert_eq!(r.txnid, pack_sim_seq(1, 2));
            store.sync().unwrap();
            h
        };
        {
            let mut rw = store.begin_write().unwrap();
            rw.put(h, b"k", b"v2").unwrap();
            let r = rw.commit().unwrap();
            assert_eq!(r.txnid, pack_sim_seq(1, 3));
        }
        store.crash_power_loss();
        {
            let ro = store.begin_read().unwrap();
            assert_eq!(ro.txnid(), pack_sim_seq(1, 2));
            assert_eq!(ro.get(h, b"k").unwrap().as_deref(), Some(b"v1".as_slice()));
        }

        // Fault injections decrement once per failing attempt and recover cleanly.
        store.inject_commit_io_failures(1);
        let mut rw = store.begin_write().unwrap();
        rw.put(h, b"k", b"v3").unwrap();
        assert!(matches!(rw.commit(), Err(StorageError::Io(_))));

        store.inject_commit_corruption_failures(1);
        let mut rw2 = store.begin_write().unwrap();
        rw2.put(h, b"k", b"v4").unwrap();
        assert!(matches!(rw2.commit(), Err(StorageError::Corrupted(_))));

        store.inject_sync_io_failures(1);
        assert!(matches!(store.sync(), Err(StorageError::Io(_))));
        store.sync().unwrap();
    }

    #[test]
    fn stage2a_drop_subdb_reclaims_approx_bytes_and_validates_name() {
        let store = SimKvStore::new(SimKvConfig { map_size: 100, ..SimKvConfig::default() });
        {
            let mut rw = store.begin_write().unwrap();
            assert!(matches!(rw.drop_subdb(""), Err(StorageError::BadValSize { len: 0 })));
            assert!(matches!(rw.drop_subdb("bad\0name"), Err(StorageError::InvalidState(_))));
            assert!(!rw.drop_subdb("idx/1/0").unwrap());

            let h1 = rw.open_subdb("idx/1/0", DbFlags::DEFAULT).unwrap();
            rw.put(h1, &[b'k'; 10], &[b'v'; 50]).unwrap();
            assert!(matches!(rw.put(h1, &[b'm'; 10], &[b'w'; 50]), Err(StorageError::StorageFull(_))));
            assert!(rw.drop_subdb("idx/1/0").unwrap());
            assert!(!rw.drop_subdb("idx/1/0").unwrap());

            let h2 = rw.open_subdb("idx/1/1", DbFlags::DEFAULT).unwrap();
            rw.put(h2, &[b'a'; 10], &[b'b'; 80]).unwrap();
            assert!(matches!(rw.put(h2, &[b'c'; 5], &[b'd'; 10]), Err(StorageError::StorageFull(_))));
            assert!(rw.drop_subdb("idx/1/1").unwrap());

            let h3 = rw.open_subdb("idx/1/2", DbFlags::DEFAULT).unwrap();
            rw.put(h3, &[b'e'; 40], &[b'f'; 40]).unwrap();
            let h4 = rw.open_subdb("idx/2/0", DbFlags::DEFAULT).unwrap();
            rw.put(h4, &[b'g'; 5], &[b'h'; 5]).unwrap();
            assert!(rw.drop_subdb("idx/2/0").unwrap()); // reclaims 5+5=10 (NOT 5*5=25!)
            assert!(matches!(rw.put(h3, &[b'x'; 1], &[b'y'; 20]), Err(StorageError::StorageFull(_))));
            rw.put(h3, &[b'x'; 1], &[b'y'; 19]).unwrap();
            rw.commit().unwrap();
        }
        let ro = store.begin_read().unwrap();
        assert!(ro.open_subdb_existing("idx/1/0", DbFlags::DEFAULT).unwrap().is_none());
        assert!(ro.open_subdb_existing("idx/1/1", DbFlags::DEFAULT).unwrap().is_none());
        assert!(ro.open_subdb_existing("idx/2/0", DbFlags::DEFAULT).unwrap().is_none());
        assert!(ro.open_subdb_existing("idx/1/2", DbFlags::DEFAULT).unwrap().is_some());
    }

    #[test]
    fn sim_kv_flags_byte_accounting_no_overwrite_del_and_read_helpers() {
        let store = SimKvStore::new(SimKvConfig { map_size: 80, ..SimKvConfig::default() });
        let init_seq = pack_sim_seq(1, 1);
        assert_eq!(store.last_txnid().unwrap(), init_seq);

        // Non-dirty commit leaves txnid unchanged (kills `!was_dirty` branch mutations).
        {
            let rw = store.begin_write().unwrap();
            assert_eq!(rw.commit().unwrap().txnid, init_seq);
        }
        assert_eq!(store.last_txnid().unwrap(), init_seq);
        store
            .with_read(|ro| -> Result<(), StorageError> {
                assert_eq!(ro.txnid(), init_seq);
                Ok(())
            })
            .unwrap();

        // Subdb flags (`DEFAULT` vs `INTEGER_KEY`), flag mismatch refusal, `put_no_overwrite`,
        // overwrite byte accounting, and `del` byte reclamation.
        let c1 = pack_sim_seq(1, 2);
        let c2 = pack_sim_seq(1, 3);
        let (h_def, h_int) = {
            let mut rw = store.begin_write().unwrap();
            let h_def = rw.open_subdb("def", DbFlags::DEFAULT).unwrap();
            let h_int = rw.open_subdb("int", DbFlags::INTEGER_KEY).unwrap();
            assert!(!rw.is_integer_key(h_def).unwrap());
            assert!(rw.is_integer_key(h_int).unwrap());
            assert_eq!(rw.open_subdb("def", DbFlags::DEFAULT).unwrap(), h_def);
            assert!(matches!(rw.open_subdb("def", DbFlags::INTEGER_KEY), Err(StorageError::InvalidState(_))));

            // `put_no_overwrite`: true on new key, false on existing key (20 B sibling kept alive).
            assert!(rw.put_no_overwrite(h_def, b"0123456789", &[b'x'; 10]).unwrap());
            assert!(!rw.put_no_overwrite(h_def, b"0123456789", &[b'y'; 10]).unwrap());
            assert_eq!(rw.get(h_def, b"0123456789").unwrap().as_deref(), Some(&[b'x'; 10][..]));

            // Overwrite byte accounting (`prev_len = key + val`, killing `+` -> `*` and `+` -> `-`):
            rw.put(h_def, b"12345", b"abcde").unwrap();
            rw.put(h_def, b"12345", b"z").unwrap();
            assert!(matches!(rw.put(h_def, b"over55", &[b'o'; 49]), Err(StorageError::StorageFull(_))));
            rw.put(h_def, b"fill54", &[b'f'; 48]).unwrap();

            // `del` byte reclamation (`freed = key + val`, killing `+` -> `*` and `+` -> `-`):
            assert!(rw.del(h_def, b"fill54").unwrap());
            assert!(!rw.del(h_def, b"fill54").unwrap());
            rw.put(h_def, b"mnopqrstuv", &[b'w'; 39]).unwrap();
            assert!(matches!(rw.put(h_def, b"k", &[b'o'; 5]), Err(StorageError::StorageFull(_))));
            rw.put(h_def, b"k", &[b'o'; 4]).unwrap();

            let rec = rw.commit().unwrap();
            assert_eq!(rec.txnid, c1);
            (h_def, h_int)
        };

        assert_eq!(store.last_txnid().unwrap(), c1);
        store
            .with_read(|ro| -> Result<(), StorageError> {
                assert_eq!(ro.txnid(), c1);
                assert!(ro.is_read_only());
                assert!(!ro.is_integer_key(h_def)?);
                assert!(ro.is_integer_key(h_int)?);
                assert_eq!(ro.open_subdb_existing("def", DbFlags::DEFAULT)?, Some(h_def));
                assert_eq!(ro.open_subdb_existing("missing", DbFlags::DEFAULT)?, None);
                assert_eq!(ro.entries(h_def)?, 4);
                assert_eq!(ro.entries(h_int)?, 0);
                assert_eq!(ro.get(h_def, b"0123456789")?.as_deref(), Some(&[b'x'; 10][..]));
                let mut cur = ro.cursor(h_def)?;
                assert!(cur.first()?.is_some());
                Ok(())
            })
            .unwrap();

        // Advance to `c2` and assert both `SimRwTxn` and `SimRoTxn` read-helpers return exact values.
        {
            let mut rw = store.begin_write().unwrap();
            assert_eq!(rw.txnid(), c2);
            assert!(!rw.is_read_only());
            assert_eq!(rw.open_subdb_existing("def", DbFlags::DEFAULT).unwrap(), Some(h_def));
            assert_eq!(rw.open_subdb_existing("missing", DbFlags::DEFAULT).unwrap(), None);
            assert_eq!(rw.entries(h_def).unwrap(), 4);
            assert!(rw.cursor(h_def).unwrap().first().unwrap().is_some());
            rw.del(h_def, b"k").unwrap();
            assert_eq!(rw.entries(h_def).unwrap(), 3);
            assert_eq!(rw.commit().unwrap().txnid, c2);
        }
        {
            let rw = store.begin_write().unwrap();
            assert_eq!(rw.txnid(), pack_sim_seq(1, 4));
            assert_eq!(rw.entries(h_def).unwrap(), 3);
            rw.abort();
        }
        store
            .with_read(|ro| -> Result<(), StorageError> {
                assert_eq!(ro.txnid(), c2);
                assert_eq!(ro.entries(h_def)?, 3);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn stage2d_journal_changes_savepoints_broad_crash_and_overflow() {
        let store = SimKvStore::default();
        let s1 = pack_sim_seq(1, 2);
        let s2 = pack_sim_seq(1, 3);
        let s3_wiped = pack_sim_seq(1, 4);
        // 1. Point keys (INTEGER_KEY encoded BE + meta/adj bytes trees), del(), and ignored non-tracked trees.
        let (h_meta, h_ent, h_adj, h_emb, h_other) = {
            let mut rw = store.begin_write().unwrap();
            assert_eq!(rw.commit_seq_override(), Some(s1));
            let h_meta = rw.open_subdb("meta", DbFlags::DEFAULT).unwrap();
            let h_ent = rw.open_subdb("entities", DbFlags::INTEGER_KEY).unwrap();
            let h_adj = rw.open_subdb("adj", DbFlags::DEFAULT).unwrap();
            let h_emb = rw.open_subdb("embeddings", DbFlags::DEFAULT).unwrap();
            let h_other = rw.open_subdb("blobs", DbFlags::DEFAULT).unwrap();
            rw.put(h_meta, b"commit_seq", &s1.to_le_bytes()).unwrap();
            rw.put(h_ent, &42u64.to_ne_bytes(), b"row").unwrap();
            rw.put(h_adj, b"\x05\x00\x01", b"").unwrap();
            rw.put(h_other, b"ignored", b"blob").unwrap();
            // Savepoint rollback discards its point keys + broad flag + maintains flag!
            let sp = rw.begin_savepoint().unwrap();
            rw.put(h_emb, b"emb", b"v").unwrap();
            rw.mark_maintains().unwrap();
            rw.abort_savepoint(sp).unwrap();
            let rec = rw.commit().unwrap();
            assert_eq!(rec.txnid, s1);
            (h_meta, h_ent, h_adj, h_emb, h_other)
        };
        store.sync().unwrap();

        let changes = store.journal_changes_since(0).unwrap().expect("within window");
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].txnid, s1);
        assert!(!changes[0].maintains);
        assert!(!changes[0].has_broad_change);
        assert_eq!(
            changes[0].point_keys,
            vec![
                ("meta".to_owned(), b"commit_seq".to_vec()),
                ("entities".to_owned(), 42u64.to_be_bytes().to_vec()),
                ("adj".to_owned(), b"\x05\x00\x01".to_vec()),
            ]
        );

        // 2. `del()` records deleted point key in journal; sync at `s2` so both `<` (`s1`) and
        //    `==` (`s2`) exist in `journal` when testing `crash_power_loss()`.
        {
            let mut rw = store.begin_write().unwrap();
            assert!(rw.del(h_adj, b"\x05\x00\x01").unwrap());
            assert_eq!(rw.commit().unwrap().txnid, s2);
        }
        store.sync().unwrap();
        let c_del = store.journal_changes_since(s1).unwrap().unwrap();
        assert_eq!(c_del.len(), 1);
        assert!(!c_del[0].has_broad_change);
        assert_eq!(c_del[0].point_keys, vec![("adj".to_owned(), b"\x05\x00\x01".to_vec())]);

        // 3. Embeddings write + subsequent point write + maintains flag stays broad with empty point_keys;
        //    power-loss crash prunes unsynced `s3_wiped` while keeping BOTH `s1` (`<`) and `s2` (`==`).
        {
            let mut rw = store.begin_write().unwrap();
            assert_eq!(rw.commit_seq_override(), Some(s3_wiped));
            rw.put(h_emb, b"e1", b"v").unwrap();
            rw.put(h_ent, &99u64.to_ne_bytes(), b"after-broad").unwrap();
            rw.mark_maintains().unwrap();
            assert_eq!(rw.commit().unwrap().txnid, s3_wiped);
        }
        let c3 = store.journal_changes_since(s2).unwrap().unwrap();
        assert_eq!(c3.len(), 1);
        assert_eq!(c3[0].txnid, s3_wiped);
        assert!(c3[0].maintains);
        assert!(c3[0].has_broad_change);
        assert!(c3[0].point_keys.is_empty());

        store.crash_power_loss();
        let after_crash_0 = store.journal_changes_since(0).unwrap().expect("synced txnids retained");
        assert_eq!(after_crash_0.iter().map(|c| c.txnid).collect::<Vec<_>>(), vec![s1, s2]);
        assert!(store.journal_changes_since(s2).unwrap().unwrap().is_empty());

        // 4. Post-crash writes enter Epoch 2 (`pack_sim_seq(2, 2)..`): `truncate()` and `drop_subdb()`
        //    set broad change AND clear previously buffered point keys.
        let e2_2 = pack_sim_seq(2, 2);
        let e2_3 = pack_sim_seq(2, 3);
        let e2_4 = pack_sim_seq(2, 4);
        let e2_5 = pack_sim_seq(2, 5);
        {
            let mut rw = store.begin_write().unwrap();
            rw.put(h_meta, b"k", b"v").unwrap();
            rw.truncate(h_other).unwrap();
            assert_eq!(rw.commit().unwrap().txnid, e2_2);
        }
        let c_trunc = store.journal_changes_since(s2).unwrap().unwrap();
        assert!(c_trunc[0].has_broad_change);
        assert!(c_trunc[0].point_keys.is_empty());
        {
            let mut rw = store.begin_write().unwrap();
            rw.put(h_meta, b"k2", b"v2").unwrap();
            assert!(rw.drop_subdb("blobs").unwrap());
            assert_eq!(rw.commit().unwrap().txnid, e2_3);
        }
        let c_drop = store.journal_changes_since(e2_2).unwrap().unwrap();
        assert!(c_drop[0].has_broad_change);
        assert!(c_drop[0].point_keys.is_empty());

        // 5. Exact `SIM_JOURNAL_POINT_KEY_CAP` boundary: 256 point keys stays non-broad, 257th trips broad.
        {
            let mut rw = store.begin_write().unwrap();
            for i in 0..SIM_JOURNAL_POINT_KEY_CAP {
                rw.put(h_adj, &(i as u64).to_be_bytes(), b"").unwrap();
            }
            assert_eq!(rw.commit().unwrap().txnid, e2_4);
        }
        let c_cap_ok = store.journal_changes_since(e2_3).unwrap().unwrap();
        assert!(!c_cap_ok[0].has_broad_change);
        assert_eq!(c_cap_ok[0].point_keys.len(), SIM_JOURNAL_POINT_KEY_CAP);
        {
            let mut rw = store.begin_write().unwrap();
            for i in 0..=SIM_JOURNAL_POINT_KEY_CAP {
                rw.put(h_adj, &(i as u64).to_be_bytes(), b"").unwrap();
            }
            assert_eq!(rw.commit().unwrap().txnid, e2_5);
        }
        let c_cap_over = store.journal_changes_since(e2_4).unwrap().unwrap();
        assert!(c_cap_over[0].has_broad_change);
        assert!(c_cap_over[0].point_keys.is_empty());

        // 6. Exceeding SIM_JOURNAL_WINDOW evicts oldest commits and returns None below watermark,
        //    Some right AT watermark; crashing back to `disk_txnid = s2` clamps `journal_evicted_through`
        //    so post-crash commits in Epoch 3 remain visible via `journal_changes_since(s2)`!
        for i in 0..SIM_JOURNAL_WINDOW {
            let mut rw = store.begin_write().unwrap();
            rw.put(h_adj, &(i as u64).to_be_bytes(), b"").unwrap();
            rw.commit().unwrap();
        }
        assert!(store.journal_changes_since(0).unwrap().is_none());
        assert!(store.journal_changes_since(e2_4).unwrap().is_none());
        let at_evicted = store.journal_changes_since(e2_5).unwrap().expect("exact watermark still complete");
        assert_eq!(at_evicted.len(), SIM_JOURNAL_WINDOW);

        store.crash_power_loss();
        let e3_2 = pack_sim_seq(3, 2);
        {
            let mut rw = store.begin_write().unwrap();
            rw.put(h_adj, b"post-crash", b"").unwrap();
            assert_eq!(rw.commit().unwrap().txnid, e3_2);
        }
        let post_crash = store
            .journal_changes_since(s2)
            .unwrap()
            .expect("crash_power_loss must clamp journal_evicted_through to disk_txnid");
        assert_eq!(post_crash.len(), 1);
        assert_eq!(post_crash[0].txnid, e3_2);
    }

    #[test]
    fn sim_borrowed_reads_get_with_get_many_with_and_scan_with() {
        let store = SimKvStore::default();
        let (h_bytes, h_int) = {
            let mut rw = store.begin_write().unwrap();
            let hb = rw.open_subdb("bytes", DbFlags::DEFAULT).unwrap();
            let hi = rw.open_subdb("ints", DbFlags::INTEGER_KEY).unwrap();
            for (k, v) in [(&b"a"[..], &b"1"[..]), (&b"c"[..], &b"3"[..]), (&b"e"[..], &b"5"[..])] {
                rw.put(hb, k, v).unwrap();
            }
            for (k, v) in [(255u64, &b"255"[..]), (256u64, &b"256"[..]), (512u64, &b"512"[..])] {
                rw.put(hi, &k.to_ne_bytes(), v).unwrap();
            }
            // Verify RYOW on `SimRwTxn` before commit.
            assert_eq!(rw.get_with::<_, StorageError>(hb, b"c", |v| Ok(v.to_vec())).unwrap(), Some(b"3".to_vec()));
            let mut rw_many = Vec::new();
            rw.get_many_with::<_, StorageError>(
                hi,
                &[100u64.to_ne_bytes(), 255u64.to_ne_bytes(), 255u64.to_ne_bytes(), 256u64.to_ne_bytes()],
                |idx, v| {
                    rw_many.push((idx, v.map(<[u8]>::to_vec)));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                rw_many,
                vec![(0, None), (1, Some(b"255".to_vec())), (2, Some(b"255".to_vec())), (3, Some(b"256".to_vec()))]
            );
            let mut rw_rev = Vec::new();
            let _: Option<()> = rw
                .scan_with(
                    hi,
                    Bound::Included(&255u64.to_ne_bytes()[..]),
                    Bound::Excluded(&512u64.to_ne_bytes()[..]),
                    true,
                    |k, v| {
                        let n = u64::from_ne_bytes(k.try_into().unwrap());
                        rw_rev.push((n, v.to_vec()));
                        Ok::<_, StorageError>(ControlFlow::Continue(()))
                    },
                )
                .unwrap();
            assert_eq!(rw_rev, vec![(256, b"256".to_vec()), (255, b"255".to_vec())]);
            rw.commit().unwrap();
            (hb, hi)
        };

        let ro = store.begin_read().unwrap();
        assert_eq!(ro.get_with::<_, StorageError>(h_bytes, b"a", |v| Ok(v.to_vec())).unwrap(), Some(b"1".to_vec()));
        assert_eq!(ro.get_with::<_, StorageError>(h_bytes, b"z", |v| Ok(v.to_vec())).unwrap(), None);

        // Out-of-order `get_many_with` rejects before invoking closure on both byte and INTEGER_KEY trees.
        let mut called = 0usize;
        assert!(matches!(
            ro.get_many_with::<_, StorageError>(h_bytes, &[&b"e"[..], &b"a"[..]], |_, _| {
                called += 1;
                Ok(())
            }),
            Err(StorageError::InvalidArgument(_))
        ));
        assert!(matches!(
            ro.get_many_with::<_, StorageError>(h_int, &[256u64.to_ne_bytes(), 255u64.to_ne_bytes()], |_, _| {
                called += 1;
                Ok(())
            }),
            Err(StorageError::InvalidArgument(_))
        ));
        assert_eq!(called, 0);

        // Singleton inclusive range `[c, c]` returns 1 row (kills `lo > hi` -> `lo >= hi` in `sim_range_is_empty`).
        let mut single = Vec::new();
        let _: Option<()> = ro
            .scan_with(h_bytes, Bound::Included(&b"c"[..]), Bound::Included(&b"c"[..]), false, |k, v| {
                single.push((k.to_vec(), v.to_vec()));
                Ok::<_, StorageError>(ControlFlow::Continue(()))
            })
            .unwrap();
        assert_eq!(single, vec![(b"c".to_vec(), b"3".to_vec())]);

        // Empty / inverted ranges (both `lo == hi` and `lo > hi`) never panic `BTreeMap::range`.
        for (lo, hi) in [
            (Bound::Included(&b"e"[..]), Bound::Included(&b"a"[..])),
            (Bound::Excluded(&b"e"[..]), Bound::Excluded(&b"a"[..])),
            (Bound::Included(&b"e"[..]), Bound::Excluded(&b"a"[..])),
            (Bound::Excluded(&b"e"[..]), Bound::Included(&b"a"[..])),
            (Bound::Excluded(&b"c"[..]), Bound::Excluded(&b"c"[..])),
            (Bound::Included(&b"c"[..]), Bound::Excluded(&b"c"[..])),
            (Bound::Excluded(&b"c"[..]), Bound::Included(&b"c"[..])),
            (Bound::Included(&b""[..]), Bound::Excluded(&b"a"[..])),
        ] {
            for rev in [false, true] {
                let mut rows = 0usize;
                let _: Option<()> = ro
                    .scan_with(h_bytes, lo, hi, rev, |_, _| {
                        rows += 1;
                        Ok::<_, StorageError>(ControlFlow::Continue(()))
                    })
                    .unwrap();
                assert_eq!(rows, 0);
            }
        }

        // Early `ControlFlow::Break` in forward & reverse `scan_with`.
        let b1 = ro
            .scan_with(h_bytes, Bound::Included(&b""[..]), Bound::Unbounded, false, |k, v| {
                if k == b"c" {
                    Ok::<_, StorageError>(ControlFlow::Break(v.to_vec()))
                } else {
                    Ok(ControlFlow::Continue(()))
                }
            })
            .unwrap();
        assert_eq!(b1, Some(b"3".to_vec()));
        let b2 = ro
            .scan_with(h_bytes, Bound::Unbounded, Bound::Unbounded, true, |k, v| {
                if k == b"c" {
                    Ok::<_, StorageError>(ControlFlow::Break(v.to_vec()))
                } else {
                    Ok(ControlFlow::Continue(()))
                }
            })
            .unwrap();
        assert_eq!(b2, Some(b"3".to_vec()));
    }

    #[test]
    fn h12_hardwood_behavioral_twin_epochs_lazy_conflicts_sync_seq_and_counted_ops() {
        let store = SimKvStore::default();

        // 1. Fresh DB starts at packed `(epoch = 1, place = 1)` (`(1 << 32) | 1`), while still
        //    reporting `has_user_trees == false` before any tree exists.
        store
            .with_read(|ro| {
                assert_eq!(ro.txnid(), (1u64 << 32) | 1);
                assert!(!store.has_user_trees(ro).unwrap());
                Ok::<_, StorageError>(())
            })
            .unwrap();

        // 2. 0-based never-recycled `SubDbHandle`, Hardwood key size (> 511 B), `\0`-prefix refusal,
        //    and native `count_in` / `rank` / `select` / `scan_range_bounded`.
        let (h0, c1) = {
            let mut w = store.begin_write().unwrap();
            assert!(w.open_subdb("\0internal", DbFlags::DEFAULT).is_err());
            assert!(!w.started_non_empty().unwrap());
            let h = w.open_subdb("items", DbFlags::DEFAULT).unwrap();
            assert!(!w.started_non_empty().unwrap(), "opening a tree cannot change the writer's base");
            assert_eq!(h.raw(), 0, "first SubDbHandle must be 0-based matching SubDbRegistry");
            let sp = w.begin_savepoint().unwrap();
            let h_aborted = w.open_subdb("rolled_back_tree", DbFlags::DEFAULT).unwrap();
            assert_eq!(h_aborted.raw(), 1);
            w.abort_savepoint(sp).unwrap();
            let h_next = w.open_subdb("items_2", DbFlags::DEFAULT).unwrap();
            assert_eq!(h_next.raw(), 2, "savepoint rollback must never recycle SubDbHandle IDs");
            let long_key = vec![b'x'; 1024];
            w.put(h, &long_key, b"long").unwrap();
            w.put(h, b"a", b"1").unwrap();
            w.put(h, b"b", b"2").unwrap();
            w.put(h, b"c", b"3").unwrap();
            let c1 = w.commit().unwrap().txnid;
            (h, c1)
        };
        assert_eq!(c1, (1u64 << 32) | 2);
        store.sync_seq(0).unwrap();
        store.sync_seq(c1).unwrap();

        let ro = store.begin_read().unwrap();
        assert!(store.has_user_trees(&ro).unwrap(), "non-empty SimKvStore must report has_user_trees == true");
        {
            let empty_store = SimKvStore::new(SimKvConfig::default());
            let empty_ro = empty_store.begin_read().unwrap();
            assert!(!empty_store.has_user_trees(&empty_ro).unwrap());
        }
        assert_eq!(unpack_sim_seq(pack_sim_seq(7, 42)), (7, 42));
        assert_eq!(ro.count_in(h0, Bound::Included(b"a"), Bound::Excluded(b"c")).unwrap(), Some(2));
        assert_eq!(ro.count_in(h0, Bound::Included(b"c"), Bound::Excluded(b"a")).unwrap(), Some(0));
        assert_eq!(ro.rank(h0, b"a").unwrap(), Some(0));
        assert_eq!(ro.rank(h0, b"b").unwrap(), Some(1));
        assert_eq!(ro.rank(h0, b"c").unwrap(), Some(2));
        assert_eq!(ro.select(h0, 1).unwrap(), Some(Some((Cow::Borrowed(&b"b"[..]), Cow::Borrowed(&b"2"[..])))));
        assert_eq!(ro.select(h0, 99).unwrap(), Some(None));
        assert_eq!(
            ro.scan_range_bounded(h0, Bound::Included(b"a"), Bound::Included(b"c"), false, 2).unwrap(),
            Some(vec![(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), b"2".to_vec())])
        );
        assert_eq!(
            ro.scan_range_bounded(h0, Bound::Included(b"a"), Bound::Included(b"c"), true, 2).unwrap(),
            Some(vec![(b"c".to_vec(), b"3".to_vec()), (b"b".to_vec(), b"2".to_vec())])
        );
        assert_eq!(
            ro.scan_range_bounded(h0, Bound::Included(b"a"), Bound::Included(b"c"), false, 0).unwrap(),
            Some(Vec::new())
        );
        // Inverted range `lo > hi` with `limit > 0` returns empty (#301), and sub-DB name length boundaries (#279, #281).
        assert_eq!(
            ro.scan_range_bounded(h0, Bound::Included(b"z"), Bound::Included(b"a"), false, 4).unwrap(),
            Some(Vec::new())
        );
        drop(ro);
        {
            let mut w_names = store.begin_write().unwrap();
            let ok_1024 = "x".repeat(MAX_TREE_NAME_BYTES);
            let bad_1025 = "x".repeat(MAX_TREE_NAME_BYTES + 1);
            let _ = w_names.open_subdb(&ok_1024, DbFlags::DEFAULT).unwrap();
            assert!(matches!(
                w_names.open_subdb(&bad_1025, DbFlags::DEFAULT),
                Err(StorageError::BadValSize { len: 1025 })
            ));
            assert!(w_names.drop_subdb(&ok_1024).unwrap());
            w_names.abort();
        }

        // Snapshot expiration fault injection (`expire_open_snapshots` + `inject_snapshot_expired_failures`).
        let ro = store.begin_read().unwrap();
        store.expire_open_snapshots();
        assert!(matches!(ro.get(h0, b"a"), Err(StorageError::SnapshotExpired(_))));
        drop(ro);
        let ro_fresh = store.begin_read().unwrap();
        store.inject_snapshot_expired_failures(1);
        assert!(matches!(ro_fresh.get(h0, b"a"), Err(StorageError::SnapshotExpired(_))));
        assert_eq!(ro_fresh.get(h0, b"a").unwrap().as_deref(), Some(&b"1"[..]));
        drop(ro_fresh);

        // Un-upgraded lazy `SimRwTxn` checks snapshot expiry on reads & upgrade (#333-#352) + dropping
        // lazy unit while an eager `begin_write()` is active must not release the eager writer (#358)!
        {
            let lazy_exp_read = store.begin_lazy_write().unwrap();
            let mut lazy_exp_upg = store.begin_lazy_write().unwrap();
            let lazy_drop_under_eager = store.begin_lazy_write().unwrap();
            let eager_w = store.begin_write().unwrap();
            drop(lazy_drop_under_eager);
            // `eager_w` must still hold `active_writer == true`: a second eager `begin_write` must fail (#366)!
            assert!(matches!(store.begin_write(), Err(StorageError::InvalidState(_))));
            eager_w.abort();

            store.expire_open_snapshots();
            assert!(matches!(lazy_exp_read.get(h0, b"a"), Err(StorageError::SnapshotExpired(_))));
            assert!(matches!(lazy_exp_upg.ensure_write_upgraded(), Err(StorageError::SnapshotExpired(_))));
            // Poisoned unit must refuse subsequent reads with its poison error (#333)!
            assert!(matches!(lazy_exp_upg.get(h0, b"a"), Err(StorageError::SnapshotExpired(_))));
            lazy_exp_read.abort();
            lazy_exp_upg.abort();
        }

        // 3. True optimistic `begin_lazy_write`: two concurrent lazy units can open simultaneously,
        //    a non-conflicting external commit allows clean rebase upgrade, and a conflicting
        //    external commit fails upgrade with `StorageError::WriteConflict`.
        //    Also test `Bound::Excluded` range tracking (#249-#255), `record_full_tree` (`rank`) (#240),
        //    and whole-tree mutation (`delete_range`) conflict (#243)!
        let mut lazy_ok = store.begin_lazy_write().unwrap();
        let mut lazy_conflict = store.begin_lazy_write().unwrap();
        let mut lazy_range_conflict = store.begin_lazy_write().unwrap();
        let mut lazy_excl_lo_ok = store.begin_lazy_write().unwrap();
        let mut lazy_excl_hi_ok = store.begin_lazy_write().unwrap();
        let mut lazy_excl_hit = store.begin_lazy_write().unwrap();
        let mut lazy_full_tree = store.begin_lazy_write().unwrap();
        assert_eq!(lazy_ok.commit_seq_override(), None);
        assert_eq!(lazy_ok.reads_from_seq(), Some(c1));
        assert_eq!(lazy_ok.get(h0, b"a").unwrap().as_deref(), Some(&b"1"[..]));
        assert_eq!(lazy_conflict.get(h0, b"b").unwrap().as_deref(), Some(&b"2"[..]));
        assert_eq!(lazy_range_conflict.count_in(h0, Bound::Included(b"b"), Bound::Included(b"c")).unwrap(), Some(2));
        // `(Excluded("b"), Included("c"))` does NOT contain `"b"`!
        assert_eq!(lazy_excl_lo_ok.count_in(h0, Bound::Excluded(b"b"), Bound::Included(b"c")).unwrap(), Some(1));
        // `(Included("a"), Excluded("b"))` does NOT contain `"b"`!
        assert_eq!(lazy_excl_hi_ok.count_in(h0, Bound::Included(b"a"), Bound::Excluded(b"b")).unwrap(), Some(1));
        // `(Excluded("a"), Excluded("c"))` DOES contain `"b"`!
        assert_eq!(lazy_excl_hit.count_in(h0, Bound::Excluded(b"a"), Bound::Excluded(b"c")).unwrap(), Some(1));
        // `rank` on `SimRwTxn` (#373) records full-tree read (#240).
        assert_eq!(lazy_full_tree.rank(h0, b"a").unwrap(), Some(0));
        assert_eq!(lazy_full_tree.rank(h0, b"b").unwrap(), Some(1));
        assert_eq!(lazy_full_tree.rank(h0, b"c").unwrap(), Some(2));
        assert_eq!(
            lazy_full_tree.select(h0, 0).unwrap(),
            Some(Some((Cow::Borrowed(&b"a"[..]), Cow::Borrowed(&b"1"[..]))))
        );
        assert_eq!(
            lazy_full_tree.select(h0, 1).unwrap(),
            Some(Some((Cow::Borrowed(&b"b"[..]), Cow::Borrowed(&b"2"[..]))))
        );
        assert_eq!(
            lazy_full_tree.scan_range_bounded(h0, Bound::Included(b"a"), Bound::Excluded(b"b"), false, 5).unwrap(),
            Some(vec![(b"a".to_vec(), b"1".to_vec())])
        );

        let c2 = {
            let mut w = store.begin_write().unwrap();
            w.put(h0, b"b", b"2_updated").unwrap();
            w.commit().unwrap().txnid
        };
        assert_eq!(c2, (1u64 << 32) | 3);

        // `lazy_excl_lo_ok` & `lazy_excl_hi_ok` excluded `"b"`, so both upgrade cleanly!
        lazy_excl_lo_ok.ensure_write_upgraded().unwrap();
        lazy_excl_lo_ok.abort();
        lazy_excl_hi_ok.ensure_write_upgraded().unwrap();
        lazy_excl_hi_ok.abort();
        // `lazy_excl_hit` & `lazy_full_tree` observed `"b"` / full tree, so both fail with `WriteConflict`!
        assert!(matches!(lazy_excl_hit.ensure_write_upgraded(), Err(StorageError::WriteConflict(_))));
        lazy_excl_hit.abort();
        assert!(matches!(lazy_full_tree.ensure_write_upgraded(), Err(StorageError::WriteConflict(_))));
        lazy_full_tree.abort();

        // Whole-tree `delete_range` conflicts with a point read on `h0` even if no point_keys match (#243)
        // AND accurately removes keys, returns deleted count, and reclaims `approx_bytes` (#397-#402)!
        {
            let mut lazy_vs_delrange = store.begin_lazy_write().unwrap();
            assert_eq!(lazy_vs_delrange.get(h0, b"a").unwrap().as_deref(), Some(&b"1"[..]));
            let mut w_dr = store.begin_write().unwrap();
            let h_tmp = w_dr.open_subdb("dr_tree", DbFlags::DEFAULT).unwrap();
            w_dr.put(h_tmp, b"k1", &[b'x'; 256]).unwrap();
            w_dr.put(h_tmp, b"k2", &[b'y'; 256]).unwrap();
            w_dr.put(h_tmp, b"k3", &[b'z'; 256]).unwrap();
            let _ = w_dr.commit().unwrap();

            let mut lazy_on_tmp = store.begin_lazy_write().unwrap();
            let _ = lazy_on_tmp.get(h_tmp, b"k2").unwrap();

            let bytes_before = store.inner.lock().mem_snap.approx_bytes;
            let mut w_dr2 = store.begin_write().unwrap();
            assert!(matches!(w_dr2.commit_savepoint(1), Err(StorageError::SavepointMismatch { .. })));
            let sp_outer = w_dr2.begin_savepoint().unwrap();
            let sp_inner = w_dr2.begin_savepoint().unwrap();
            let removed = w_dr2.delete_range(h_tmp, Bound::Included(b"k1"), Bound::Excluded(b"k3")).unwrap();
            assert_eq!(removed, 2, "delete_range [k1, k3) must remove k1 and k2");
            assert_eq!(w_dr2.get(h_tmp, b"k1").unwrap(), None);
            assert_eq!(w_dr2.get(h_tmp, b"k2").unwrap(), None);
            assert!(w_dr2.get(h_tmp, b"k3").unwrap().is_some());
            assert!(matches!(w_dr2.commit_savepoint(sp_outer), Err(StorageError::SavepointMismatch { .. })));
            w_dr2.commit_savepoint(sp_inner).unwrap();
            assert_eq!(w_dr2.savepoint_depth(), 1);
            w_dr2.commit_savepoint(sp_outer).unwrap();
            assert_eq!(w_dr2.savepoint_depth(), 0);
            let _ = w_dr2.commit().unwrap();
            assert_eq!(
                bytes_before - store.inner.lock().mem_snap.approx_bytes,
                2 * (2 + 256),
                "delete_range must reclaim exact key+value approx_bytes"
            );

            assert!(matches!(lazy_on_tmp.ensure_write_upgraded(), Err(StorageError::WriteConflict(_))));
            lazy_on_tmp.abort();
            lazy_vs_delrange.ensure_write_upgraded().unwrap();
            lazy_vs_delrange.abort();
        }

        // Re-seed clean conflict scenario on `store` for `lazy_ok`, `lazy_conflict`, `lazy_range_conflict`:
        // (Note: `lazy_ok`, `lazy_conflict`, `lazy_range_conflict` were opened at `c1` before `c2`!)
        let c_tip = store.last_txnid().unwrap();
        // `lazy_ok` only read `"a"` on `h0` (untouched by `c2` and `dr_tree`), so upgrade rebases onto `c_tip` cleanly!
        lazy_ok.ensure_write_upgraded().unwrap();
        assert_eq!(lazy_ok.reads_from_seq(), Some(c_tip));
        assert_eq!(lazy_ok.commit_seq_override(), Some(c_tip + 1));
        assert_eq!(lazy_ok.get(h0, b"b").unwrap().as_deref(), Some(&b"2_updated"[..]));
        // Upgrading inside a savepoint and rolling back commits no-op returning `c_tip`.
        let sp = lazy_ok.begin_savepoint().unwrap();
        lazy_ok.put(h0, b"temp", b"x").unwrap();
        lazy_ok.abort_savepoint(sp).unwrap();
        assert_eq!(lazy_ok.commit().unwrap().txnid, c_tip);

        // `lazy_conflict` & `lazy_range_conflict` read `"b"`, so upgrade fails with `WriteConflict`!
        let conflict_err = lazy_conflict.ensure_write_upgraded().expect_err("conflicting lazy upgrade must fail");
        assert!(matches!(conflict_err, StorageError::WriteConflict(_)), "got {conflict_err:?}");
        assert!(matches!(lazy_conflict.unit_poison_error(), Some(StorageError::WriteConflict(_))));
        lazy_conflict.abort();

        let range_err = lazy_range_conflict.ensure_write_upgraded().expect_err("range conflict must fail");
        assert!(matches!(range_err, StorageError::WriteConflict(_)), "got {range_err:?}");
        lazy_range_conflict.abort();

        // 4. Lazy unit opened pre-crash whose `reads_from` is wiped by `crash_power_loss()` fails upgrade (#350-#352),
        //    `sync()` before any post-crash write seals Epoch 2 place 1 (`seal_pending_epoch_for_sync`, #264),
        //    `sync_seq(c1)` on an already-durable pre-crash commit succeeds (#430),
        //    and multi-epoch `crash_power_loss()` advances to `disk_ep + 1` (#269-#271)!
        let mut lazy_wiped = store.begin_lazy_write().unwrap();
        assert_eq!(lazy_wiped.reads_from_seq(), Some(c_tip));
        store.crash_power_loss();
        assert!(matches!(lazy_wiped.ensure_write_upgraded(), Err(StorageError::SnapshotExpired(_))));
        lazy_wiped.abort();

        assert!(matches!(store.sync_seq(c2), Err(StorageError::DurabilityFailed(_))));
        assert!(matches!(store.sync_seq((99u64 << 32) | 1), Err(StorageError::DurabilityFailed(_))));
        // `sync_seq(c1)` on the durable boundary commit `c1` (`ask_place == end_place`) MUST succeed (#430)
        // AND seal Epoch 2 place 1 before any write (#264)!
        store.sync_seq(c1).expect("durable pre-crash boundary commit c1 must remain durable after crash");
        assert_eq!(store.begin_read().unwrap().txnid(), pack_sim_seq(2, 1));

        let c_e2 = {
            let mut w = store.begin_write().unwrap();
            w.put(h0, b"e2", b"ok").unwrap();
            w.commit().unwrap().txnid
        };
        assert_eq!(c_e2, pack_sim_seq(2, 2), "write after sealed Epoch 2 place 1 must be Epoch 2 place 2");

        // Crash again while `c_e2` is unsynced (durable disk state is Epoch 2 place 1): next epoch must be Epoch 3 (#269),
        // and crashing a third time with an unsynced Epoch-3 commit without sealing Epoch 3 records Epoch 3 as wiped!
        store.crash_power_loss();
        assert!(matches!(store.sync_seq(c_e2), Err(StorageError::DurabilityFailed(_))));
        let c_e3_wiped = {
            let mut w = store.begin_write().unwrap();
            w.put(h0, b"e3_wiped", b"no").unwrap();
            w.commit().unwrap().txnid
        };
        assert_eq!(c_e3_wiped, pack_sim_seq(3, 2));
        store.crash_power_loss();
        assert!(matches!(store.sync_seq(c_e3_wiped), Err(StorageError::DurabilityFailed(_))));
        store.sync().unwrap();
        assert_eq!(store.begin_read().unwrap().txnid(), pack_sim_seq(4, 1));

        // A recovery ends the units open across it, as Hardwood's does, whether or not their snapshot survived. One
        // begun after it does not conflict with a commit that was wiped (`commit_log.retain`, #279).
        {
            let lazy_before_sync = store.begin_lazy_write().unwrap();
            let _ = lazy_before_sync.get(h0, b"retain_k").unwrap();
            {
                let mut w = store.begin_write().unwrap();
                w.put(h0, b"retain_k", b"synced_v").unwrap();
                w.commit().unwrap();
            }
            store.sync().unwrap();
            let lazy_at_sync = store.begin_lazy_write().unwrap();
            assert_eq!(lazy_at_sync.get(h0, b"retain_k").unwrap().as_deref(), Some(&b"synced_v"[..]));
            {
                let mut w = store.begin_write().unwrap();
                w.put(h0, b"retain_k", b"wiped_v").unwrap();
                w.commit().unwrap();
            }
            store.crash_power_loss();
            for mut lazy in [lazy_before_sync, lazy_at_sync] {
                assert!(matches!(lazy.ensure_write_upgraded(), Err(StorageError::SnapshotExpired(_))));
                lazy.abort();
            }
            let mut lazy_after = store.begin_lazy_write().unwrap();
            assert_eq!(lazy_after.get(h0, b"retain_k").unwrap().as_deref(), Some(&b"synced_v"[..]));
            lazy_after.ensure_write_upgraded().expect("wiped commit must be pruned from commit_log on crash");
            lazy_after.abort();
        }

        // 5. Exact journal window eviction boundaries (`SIM_JOURNAL_WINDOW = 4096`, #355, #357, #425, #427):
        //    Open `lazy_at_init` at `(1, 1)` BEFORE the seed commit and `lazy_at_seed` at `(1, 2)` AFTER the seed commit:
        //    - At 4096 total commits (`commit_log.len() == 4096`, `commit_log_evicted_through == 0`), `lazy_at_init` upgrades cleanly!
        //    - At 4097 total commits (`commit_log_evicted_through == (1, 2)`), `lazy_at_init2` (`reads_from = (1, 1) < (1, 2)`)
        //      fails with `SnapshotExpired`, while `lazy_at_seed` (`reads_from = (1, 2) == evicted_through`) upgrades cleanly!
        {
            let jstore = SimKvStore::new(SimKvConfig::default());
            let mut lazy_at_init = jstore.begin_lazy_write().unwrap();
            let mut lazy_at_init2 = jstore.begin_lazy_write().unwrap();
            let hj = {
                let mut w = jstore.begin_write().unwrap();
                let h = w.open_subdb("j", DbFlags::DEFAULT).unwrap();
                w.put(h, b"seed", b"0").unwrap();
                w.commit().unwrap();
                h
            };
            let mut lazy_at_seed = jstore.begin_lazy_write().unwrap();
            // `1` seed commit + `4095` loop commits = `4096` total commits in `commit_log`:
            for i in 0..(SIM_JOURNAL_WINDOW - 1) {
                let mut w = jstore.begin_write().unwrap();
                w.put(hj, &(i as u32).to_be_bytes(), b"v").unwrap();
                w.commit().unwrap();
            }
            lazy_at_init.ensure_write_upgraded().expect("4096 commits must still fit in SIM_JOURNAL_WINDOW");
            lazy_at_init.abort();

            // 4097th commit evicts the seed commit `(1, 2)` (`commit_log_evicted_through = (1, 2)`):
            {
                let mut w = jstore.begin_write().unwrap();
                w.put(hj, &99_999u32.to_be_bytes(), b"v").unwrap();
                w.commit().unwrap();
            }
            assert!(matches!(lazy_at_init2.ensure_write_upgraded(), Err(StorageError::SnapshotExpired(_))));
            lazy_at_init2.abort();
            lazy_at_seed.ensure_write_upgraded().expect("reads_from == commit_log_evicted_through is still in window");
            lazy_at_seed.abort();
        }

        // 6. `TREE_FEED` (`"feed"`) `delete_range`, `truncate`, and `drop_subdb` must NOT mark
        //    `journal_changes_since` `has_broad_change = true` (whereas non-`"feed"` trees MUST).
        {
            let fstore = SimKvStore::new(SimKvConfig::default());
            let base = {
                let mut w = fstore.begin_write().unwrap();
                let feed = w.open_subdb("feed", DbFlags::DEFAULT).unwrap();
                let other = w.open_subdb("other", DbFlags::DEFAULT).unwrap();
                let _ = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
                w.put(feed, b"f1", b"\x02").unwrap();
                w.put(feed, b"f2", b"\x02").unwrap();
                w.put(other, b"o1", b"1").unwrap();
                w.put(other, b"o2", b"2").unwrap();
                w.commit().unwrap().txnid
            };

            // `delete_range`, `truncate`, `drop_subdb` on `"feed"` keep `has_broad_change == false` and preserve `meta` point keys:
            {
                let mut w = fstore.begin_write().unwrap();
                let feed = w.open_subdb("feed", DbFlags::DEFAULT).unwrap();
                let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
                w.put(meta, b"commit_seq", &1u64.to_le_bytes()).unwrap();
                assert_eq!(w.delete_range(feed, Bound::Included(&b"f1"[..]), Bound::Excluded(&b"f2"[..])).unwrap(), 1);
                w.commit().unwrap();
            }
            {
                let mut w = fstore.begin_write().unwrap();
                let feed = w.open_subdb("feed", DbFlags::DEFAULT).unwrap();
                let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
                w.put(meta, b"commit_seq", &2u64.to_le_bytes()).unwrap();
                w.truncate(feed).unwrap();
                w.commit().unwrap();
            }
            {
                let mut w = fstore.begin_write().unwrap();
                let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
                w.put(meta, b"commit_seq", &3u64.to_le_bytes()).unwrap();
                assert!(w.drop_subdb("feed").unwrap());
                w.commit().unwrap();
            }
            let feed_commits = fstore.journal_changes_since(base).unwrap().unwrap();
            assert_eq!(feed_commits.len(), 3);
            for c in &feed_commits {
                assert!(!c.has_broad_change);
                assert_eq!(c.point_keys, vec![("meta".to_owned(), b"commit_seq".to_vec())]);
            }

            // `delete_range` on `"other"` MUST set `has_broad_change == true` and clear `point_keys`:
            let before_other = feed_commits[2].txnid;
            {
                let mut w = fstore.begin_write().unwrap();
                let other = w.open_subdb("other", DbFlags::DEFAULT).unwrap();
                let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
                w.put(meta, b"commit_seq", &2u64.to_le_bytes()).unwrap();
                assert_eq!(w.delete_range(other, Bound::Included(&b"o1"[..]), Bound::Unbounded).unwrap(), 2);
                w.commit().unwrap();
            }
            let other_commits = fstore.journal_changes_since(before_other).unwrap().unwrap();
            assert_eq!(other_commits.len(), 1);
            assert!(other_commits[0].has_broad_change);
            assert!(other_commits[0].point_keys.is_empty());
        }
    }

    #[test]
    fn sim_key_cursor_truncate_savepoint_and_metadata_contracts() {
        // 1. Metadata accessors & unique non-zero LockScopeId:
        let cfg = SimKvConfig { map_size: 120, page_size: 8192 };
        let s1 = SimKvStore::new(cfg);
        let s2 = SimKvStore::default();
        assert_eq!(s1.map_size(), 120);
        assert_eq!(s1.page_size(), 8192);
        assert_ne!(s1.lock_scope_id(), LockScopeId::default());
        assert_eq!(s1.lock_scope_id(), s1.lock_scope_id());
        assert_ne!(s1.lock_scope_id(), s2.lock_scope_id());

        // 2. `SimKey::from_slice` boundary checks & `PartialEq`:
        assert!(matches!(SimKey::from_slice(DbFlags::DEFAULT, b""), Err(StorageError::BadValSize { len: 0 })));
        let max_key = vec![b'k'; MAX_KEY_BYTES];
        let over_key = vec![b'k'; MAX_KEY_BYTES + 1];
        let k_max = SimKey::from_slice(DbFlags::DEFAULT, &max_key).expect("exact MAX_KEY_BYTES must succeed");
        assert!(matches!(
            SimKey::from_slice(DbFlags::DEFAULT, &over_key),
            Err(StorageError::BadValSize { len }) if len == MAX_KEY_BYTES + 1
        ));
        assert_eq!(k_max, SimKey::from_slice(DbFlags::DEFAULT, &max_key).unwrap());
        assert_ne!(k_max, SimKey::from_slice(DbFlags::DEFAULT, b"other").unwrap());

        // 3. `SimRwTxn::abort_savepoint(0)` & `commit_savepoint(0)` at depth 0, plus `truncate` clearing & byte accounting:
        {
            let mut w = s1.begin_write().unwrap();
            assert!(matches!(w.abort_savepoint(0), Err(StorageError::SavepointMismatch { expected: 0, actual: 0 })));
            assert!(matches!(w.commit_savepoint(0), Err(StorageError::SavepointMismatch { expected: 0, actual: 0 })));

            let db1 = w.open_subdb("db1", DbFlags::DEFAULT).unwrap();
            let db2 = w.open_subdb("db2", DbFlags::DEFAULT).unwrap();
            // `db1` uses 10 + 50 = 60 bytes; `db2` uses 3 + 40 = 43 bytes (total = 103 <= 120).
            // Notice `3 * 40 = 120 != 43` and `3 < 40` so `+ -> *` and `+ -> -` both diverge from `3 + 40 = 43`.
            w.put(db1, &[b'a'; 10], &[b'x'; 50]).unwrap();
            w.put(db2, b"k23", &[b'y'; 40]).unwrap();
            assert!(matches!(w.put(db1, &[b'b'; 10], &[b'z'; 20]), Err(StorageError::StorageFull(_))));

            w.truncate(db2).unwrap();
            assert_eq!(w.get(db2, b"k23").unwrap(), None, "truncate must clear non-empty tree");

            // Now `approx_bytes` must be `103 - 43 = 60`: a 50-byte entry fits (`60 + 50 = 110 <= 120`),
            // while an additional 20-byte entry exceeds `120` (`110 + 20 = 130 > 120` -> `StorageFull`, catching `+ -> *`
            // which would saturate `approx_bytes` to `0`).
            w.put(db1, &[b'c'; 10], &[b'w'; 40]).unwrap();
            assert!(matches!(w.put(db1, &[b'd'; 10], &[b'q'; 10]), Err(StorageError::StorageFull(_))));
            w.commit().unwrap();
        }

        // 4. `SimCursor` (`first`, `last`, `seek_ge`, `seek_exact`, `next`, `prev`) on empty and populated trees:
        let cstore = SimKvStore::default();
        let (empty_db, pop_db) = {
            let mut w = cstore.begin_write().unwrap();
            let empty_db = w.open_subdb("empty", DbFlags::DEFAULT).unwrap();
            let pop_db = w.open_subdb("pop", DbFlags::DEFAULT).unwrap();
            w.put(pop_db, b"a", b"1").unwrap();
            w.put(pop_db, b"c", b"3").unwrap();
            w.put(pop_db, b"e", b"5").unwrap();
            w.commit().unwrap();
            (empty_db, pop_db)
        };
        let ro = cstore.begin_read().unwrap();
        {
            let mut ec = ro.cursor(empty_db).unwrap();
            assert_eq!(ec.first().unwrap(), None);
            assert_eq!(ec.next().unwrap(), None);
            assert_eq!(ec.last().unwrap(), None);
            assert_eq!(ec.prev().unwrap(), None);
            assert_eq!(ec.seek_ge(b"a").unwrap(), None);
            assert_eq!(ec.seek_exact(b"a").unwrap(), None);
        }
        {
            let mut pc = ro.cursor(pop_db).unwrap();
            let as_pair = |e: Option<KvEntry<'_>>| e.map(|(k, v)| (k.into_owned(), v.into_owned()));
            assert_eq!(as_pair(pc.first().unwrap()), Some((b"a".to_vec(), b"1".to_vec())));
            assert_eq!(as_pair(pc.next().unwrap()), Some((b"c".to_vec(), b"3".to_vec())));
            assert_eq!(as_pair(pc.next().unwrap()), Some((b"e".to_vec(), b"5".to_vec())));
            assert_eq!(as_pair(pc.next().unwrap()), None);
            // From Eof, `prev()` positions at `last()`:
            assert_eq!(as_pair(pc.prev().unwrap()), Some((b"e".to_vec(), b"5".to_vec())));
            assert_eq!(as_pair(pc.prev().unwrap()), Some((b"c".to_vec(), b"3".to_vec())));
            assert_eq!(as_pair(pc.prev().unwrap()), Some((b"a".to_vec(), b"1".to_vec())));
            assert_eq!(as_pair(pc.prev().unwrap()), None);
            // From Bof, `next()` positions at `first()`:
            assert_eq!(as_pair(pc.next().unwrap()), Some((b"a".to_vec(), b"1".to_vec())));
            assert_eq!(as_pair(pc.last().unwrap()), Some((b"e".to_vec(), b"5".to_vec())));
            assert_eq!(as_pair(pc.seek_ge(b"b").unwrap()), Some((b"c".to_vec(), b"3".to_vec())));
            assert_eq!(as_pair(pc.seek_ge(b"z").unwrap()), None);
            assert_eq!(pc.seek_exact(b"c").unwrap().map(|v| v.into_owned()), Some(b"3".to_vec()));
            assert_eq!(pc.seek_exact(b"b").unwrap(), None);
        }
    }

    #[test]
    fn a_callback_may_not_use_the_transaction_that_runs_it() {
        type Nested<'a, T> = (&'a str, &'a dyn Fn(&T, SubDbHandle) -> Result<(), StorageError>);
        fn refused(what: &str, run: impl FnOnce()) {
            let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).expect_err(what);
            assert_eq!(panic.downcast_ref::<String>().map(String::as_str), Some(USED_IN_ITS_OWN_CALLBACK), "{what}");
        }
        fn check<T: KvRead>(txn: &T, db: SubDbHandle) {
            let all = (Bound::Unbounded, Bound::Unbounded);
            let uses: [Nested<'_, T>; 5] = [
                ("get", &|txn, db| txn.get(db, b"a").map(drop)),
                ("get_with", &|txn, db| txn.get_with(db, b"a", |_| Ok(())).map(drop)),
                ("entries", &|txn, db| txn.entries(db).map(drop)),
                ("cursor", &|txn, db| txn.cursor(db).map(drop)),
                ("open_subdb_existing", &|txn, _| txn.open_subdb_existing("kv", DbFlags::DEFAULT).map(drop)),
            ];
            for (what, using) in uses {
                let row = |_: &[u8], _: &[u8]| using(txn, db).map(ControlFlow::<()>::Continue);
                refused(what, || drop(txn.get_with(db, b"a", |_| using(txn, db))));
                refused(what, || drop(txn.get_many_with(db, &[b"a"], |_, _| using(txn, db))));
                refused(what, || drop(txn.scan_with(db, all.0, all.1, false, row)));
                refused(what, || drop(txn.scan_bounded_with(db, all.0, all.1, true, 5, row)));
            }
            let mut cursor = txn.cursor(db).unwrap();
            refused("moving a cursor", || drop(txn.get_with(db, b"a", |_| cursor.next().map(drop))));
            // The refusals end with their callbacks.
            assert_eq!(cursor.next().unwrap().unwrap().0.as_ref(), b"a");
            assert_eq!(txn.entries(db).unwrap(), 2);
        }

        let store = SimKvStore::default();
        let mut write = store.begin_write().unwrap();
        let db = write.open_subdb("kv", DbFlags::DEFAULT).unwrap();
        write.put(db, b"a", b"1").unwrap();
        write.put(db, b"b", b"2").unwrap();
        check(&write, db);
        write.commit().unwrap();
        check(&store.begin_lazy_write().unwrap(), db);
        let read = store.begin_read().unwrap();
        check(&read, db);

        // Another transaction is not in the way.
        let other = store.begin_read().unwrap();
        let both =
            read.get_with(db, b"a", |a| Ok::<_, StorageError>((a.to_vec(), other.get(db, b"b")?.unwrap().to_vec())));
        assert_eq!(both.unwrap(), Some((b"1".to_vec(), b"2".to_vec())));
    }

    /// One key that counts the commits, and the numbers of those commits.
    fn counted(store: &SimKvStore, commits: std::ops::Range<u64>) -> Vec<u64> {
        commits
            .map(|n| {
                let mut write = store.begin_write().unwrap();
                let db = write.open_subdb("kv", DbFlags::DEFAULT).unwrap();
                write.put(db, b"n", &n.to_be_bytes()).unwrap();
                write.commit().unwrap().txnid
            })
            .collect()
    }

    fn count(store: &SimKvStore) -> u64 {
        let read = store.begin_read().unwrap();
        let db = read.open_subdb_existing("kv", DbFlags::DEFAULT).unwrap().unwrap();
        let bytes = read.get(db, b"n").unwrap().unwrap();
        u64::from_be_bytes(bytes.as_ref().try_into().unwrap())
    }

    #[test]
    fn a_loss_of_power_stops_at_any_commit_since_the_last_sync() {
        let mut rng = crate::SimRng::seeded(7);
        let mut stopped_at = BTreeSet::new();
        for _ in 0..200 {
            let store = SimKvStore::default();
            let synced = *counted(&store, 0..3).last().unwrap();
            store.sync().unwrap();
            let unsynced = counted(&store, 3..8);
            let kept = store.crash_power_loss_at_random(&mut rng);
            let n = count(&store);
            stopped_at.insert(n);
            assert!(kept >= synced);
            assert_eq!(kept, if n == 2 { synced } else { unsynced[n as usize - 3] });
            assert_eq!(store.last_txnid().unwrap(), kept);
            for seq in unsynced {
                assert_eq!(store.journal_changes_since(seq).unwrap().is_none(), seq > kept, "{seq:#x} after {kept:#x}");
                if seq > kept {
                    assert!(matches!(store.sync_seq(seq), Err(StorageError::DurabilityFailed(_))));
                }
            }

            // What the first loss spared was not synced, so a second one may take it.
            let newer = counted(&store, 20..21)[0];
            assert!(unpack_sim_seq(newer).0 > unpack_sim_seq(kept).0);
            let kept_again = store.crash_power_loss_at_random(&mut rng);
            assert!(kept_again == newer || kept_again <= kept);
            assert_eq!(store.sync_seq(newer).is_ok(), kept_again == newer);
            assert_eq!(store.sync_seq(kept).is_ok(), kept_again >= kept);
            store.sync().unwrap();
            let synced_now = count(&store);
            store.crash_power_loss_at_random(&mut rng);
            assert_eq!(count(&store), synced_now);
        }
        assert_eq!(stopped_at.into_iter().collect::<Vec<_>>(), (2..8).collect::<Vec<_>>());
    }

    #[test]
    fn a_loss_of_power_may_stop_at_each_of_the_newest_commits_a_store_keeps() {
        let mut rng = crate::SimRng::seeded(11);
        let mut stopped_at = BTreeSet::new();
        let unsynced = CRASH_POINTS as u64 + 4;
        for _ in 0..400 {
            let store = SimKvStore::default();
            counted(&store, 0..1);
            store.sync().unwrap();
            counted(&store, 1..unsynced + 1);
            store.crash_power_loss_at_random(&mut rng);
            stopped_at.insert(count(&store));
        }
        // The synced commit, or one of the newest `CRASH_POINTS`; the four before those are not kept.
        assert_eq!(stopped_at.into_iter().collect::<Vec<_>>(), [0].into_iter().chain(5..=unsynced).collect::<Vec<_>>());
    }

    #[test]
    fn a_write_open_across_a_recovery_changes_nothing_after_it() {
        let store = SimKvStore::default();
        counted(&store, 0..1);
        store.sync().unwrap();
        counted(&store, 1..2);
        let mut stale = store.begin_write().unwrap();
        let db = stale.open_subdb("kv", DbFlags::DEFAULT).unwrap();
        stale.put(db, b"n", &9u64.to_be_bytes()).unwrap();
        let reader = store.begin_read().unwrap();

        store.crash_power_loss();
        assert!(matches!(reader.get(db, b"n"), Err(StorageError::SnapshotExpired(_))));
        assert!(matches!(stale.get(db, b"n"), Err(StorageError::SnapshotExpired(_))));
        assert!(matches!(stale.put(db, b"n", b"10"), Err(StorageError::SnapshotExpired(_))));
        let writer = store.begin_write().unwrap();
        assert!(matches!(stale.commit(), Err(StorageError::SnapshotExpired(_))), "it would bring the lost rows back");
        assert!(
            matches!(store.begin_write(), Err(StorageError::InvalidState(_))),
            "the new writer still has the store"
        );
        drop(writer);
        assert_eq!(count(&store), 0);
    }

    #[test]
    fn a_commit_of_unknown_outcome_was_made_or_not() {
        for made in [false, true] {
            let store = SimKvStore::default();
            let before = *counted(&store, 0..2).last().unwrap();
            store.inject_unknown_commit(made);
            let mut write = store.begin_write().unwrap();
            let db = write.open_subdb("kv", DbFlags::DEFAULT).unwrap();
            write.put(db, b"n", &7u64.to_be_bytes()).unwrap();
            let seq = write.commit_seq_override().unwrap();
            assert!(matches!(write.commit(), Err(StorageError::DurabilityFailed(_))));

            assert_eq!(count(&store), if made { 7 } else { 1 });
            assert_eq!(store.last_txnid().unwrap(), if made { seq } else { before });
            assert_eq!(store.sync_seq(seq).is_ok(), made, "asking is how its maker finds out");
            assert!(counted(&store, 8..9)[0] > seq, "the session is over");
            assert_eq!(count(&store), 8, "and it is told once");
        }
    }
}
