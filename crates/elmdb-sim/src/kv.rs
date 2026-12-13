use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::{BTreeMap, VecDeque};
use std::ops::{Bound, ControlFlow};
use std::sync::Arc;

use elmdb_storage::locks::sync::{AtomicU32, Ordering as AtomicOrdering, PlainMutex as Mutex};
use elmdb_storage::{
    CommitReceipt, DbFlags, JournalCommitChanges, KvBytes, KvCursor, KvEntry, KvMut, KvRead, KvStore, KvWrite,
    LockScopeId, StorageError, SubDbHandle,
};

/// Maximum key size matching the engine's 511-byte key ceiling.
pub const MAX_KEY_BYTES: usize = 511;
const SIM_JOURNAL_WINDOW: usize = 4096;
const SIM_JOURNAL_POINT_KEY_CAP: usize = 256;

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

#[derive(Debug, Clone)]
struct KvSnapshot {
    txnid: u64,
    next_handle: u32,
    by_name: BTreeMap<String, SubDbHandle>,
    dbs: BTreeMap<SubDbHandle, SimSubDb>,
    approx_bytes: usize,
    /// Tracks whether this write snapshot contains any mutation since txn start
    /// (committing a no-op write txn does not bump `txnid`).
    dirty: bool,
    pending_maintains: bool,
    pending_broad_change: bool,
    pending_point_keys: Vec<(String, Vec<u8>)>,
}

impl KvSnapshot {
    fn empty() -> Self {
        Self {
            txnid: 0,
            next_handle: 1,
            by_name: BTreeMap::new(),
            dbs: BTreeMap::new(),
            approx_bytes: 0,
            dirty: false,
            pending_maintains: false,
            pending_broad_change: false,
            pending_point_keys: Vec::new(),
        }
    }

    fn record_point_key(&mut self, tree_name: &str, key: &SimKey) {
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
    active_writer: bool,
    /// Bounded in-memory change journal mirroring `hardwood::Db::changes`.
    journal: VecDeque<JournalCommitChanges>,
    journal_evicted_through: u64,
}

/// Deterministic in-memory MVCC KV store with nested savepoints, `drop_subdb`, fault injection,
/// and crash/power-loss rollback to the last `sync()`ed snapshot.
#[derive(Clone)]
pub struct SimKvStore {
    inner: Arc<Mutex<StoreInner>>,
    inject_commit_io_fails: Arc<AtomicU32>,
    inject_commit_corrupt_fails: Arc<AtomicU32>,
    inject_sync_io_fails: Arc<AtomicU32>,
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
                active_writer: false,
                journal: VecDeque::new(),
                journal_evicted_through: 0,
            })),
            inject_commit_io_fails: Arc::new(AtomicU32::new(0)),
            inject_commit_corrupt_fails: Arc::new(AtomicU32::new(0)),
            inject_sync_io_fails: Arc::new(AtomicU32::new(0)),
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

    /// Injects `count` simulated I/O failures on upcoming `sync()` calls.
    pub fn inject_sync_io_failures(&self, count: u32) {
        self.inject_sync_io_fails.store(count, AtomicOrdering::SeqCst);
    }

    /// Simulates an abrupt power loss: discards all unsynced commits, rolling back memory state to
    /// the last `sync()`ed durable snapshot.
    pub fn crash_power_loss(&self) {
        let mut inner = self.inner.lock();
        let disk_txnid = inner.disk_snap.txnid;
        inner.mem_snap = Arc::clone(&inner.disk_snap);
        inner.active_writer = false;
        inner.journal.retain(|entry| entry.txnid <= disk_txnid);
        inner.journal_evicted_through = inner.journal_evicted_through.min(disk_txnid);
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

pub struct SimRoTxn {
    snapshot: Arc<KvSnapshot>,
}

pub struct SimRwTxn {
    inner: Arc<Mutex<StoreInner>>,
    inject_commit_io_fails: Arc<AtomicU32>,
    inject_commit_corrupt_fails: Arc<AtomicU32>,
    /// Stack of CoW working snapshots; index 0 is the root write txn, indices 1.. are nested savepoints.
    stack: Vec<KvSnapshot>,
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
    pos: CursorPos<'txn>,
}

impl<'txn> KvCursor<'txn> for SimCursor<'txn> {
    fn first(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError> {
        match self.db.entries.first_key_value() {
            Some((k, v)) => {
                self.pos = CursorPos::At(k);
                Ok(Some((Cow::Borrowed(k.as_bytes()), Cow::Borrowed(v.as_slice()))))
            }
            None => {
                self.pos = CursorPos::Eof;
                Ok(None)
            }
        }
    }

    fn last(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError> {
        match self.db.entries.last_key_value() {
            Some((k, v)) => {
                self.pos = CursorPos::At(k);
                Ok(Some((Cow::Borrowed(k.as_bytes()), Cow::Borrowed(v.as_slice()))))
            }
            None => {
                self.pos = CursorPos::Bof;
                Ok(None)
            }
        }
    }

    fn seek_ge(&mut self, key: &[u8]) -> Result<Option<KvEntry<'txn>>, StorageError> {
        let parsed = SimKey::from_slice(self.db.flags, key)?;
        match self.db.entries.range((Bound::Included(parsed), Bound::Unbounded)).next() {
            Some((k, v)) => {
                self.pos = CursorPos::At(k);
                Ok(Some((Cow::Borrowed(k.as_bytes()), Cow::Borrowed(v.as_slice()))))
            }
            None => {
                self.pos = CursorPos::Eof;
                Ok(None)
            }
        }
    }

    fn seek_exact(&mut self, key: &[u8]) -> Result<Option<KvBytes<'txn>>, StorageError> {
        let parsed = SimKey::from_slice(self.db.flags, key)?;
        match self.db.entries.get_key_value(&parsed) {
            Some((k, v)) => {
                self.pos = CursorPos::At(k);
                Ok(Some(Cow::Borrowed(v.as_slice())))
            }
            None => {
                self.pos = CursorPos::Unpositioned;
                Ok(None)
            }
        }
    }

    fn next(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError> {
        match self.pos {
            CursorPos::Unpositioned | CursorPos::Bof => self.first(),
            CursorPos::Eof => Ok(None),
            CursorPos::At(cur) => match self.db.entries.range((Bound::Excluded(cur), Bound::Unbounded)).next() {
                Some((k, v)) => {
                    self.pos = CursorPos::At(k);
                    Ok(Some((Cow::Borrowed(k.as_bytes()), Cow::Borrowed(v.as_slice()))))
                }
                None => {
                    self.pos = CursorPos::Eof;
                    Ok(None)
                }
            },
        }
    }

    fn prev(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError> {
        match self.pos {
            CursorPos::Unpositioned | CursorPos::Eof => self.last(),
            CursorPos::Bof => Ok(None),
            CursorPos::At(cur) => match self.db.entries.range((Bound::Unbounded, Bound::Excluded(cur))).next_back() {
                Some((k, v)) => {
                    self.pos = CursorPos::At(k);
                    Ok(Some((Cow::Borrowed(k.as_bytes()), Cow::Borrowed(v.as_slice()))))
                }
                None => {
                    self.pos = CursorPos::Bof;
                    Ok(None)
                }
            },
        }
    }
}

fn validate_subdb_name(name: &str) -> Result<(), StorageError> {
    if name.is_empty() || name.len() > MAX_KEY_BYTES {
        return Err(StorageError::BadValSize { len: name.len() });
    }
    if name.as_bytes().contains(&0) {
        return Err(StorageError::InvalidState("sub-DB name contains interior NUL".into()));
    }
    Ok(())
}

fn read_get<'a>(snap: &'a KvSnapshot, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'a>>, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    let parsed = SimKey::from_slice(sub.flags, key)?;
    Ok(sub.entries.get(&parsed).map(|v| Cow::Borrowed(v.as_slice())))
}

fn read_get_with<R, E>(
    snap: &KvSnapshot,
    db: SubDbHandle,
    key: &[u8],
    f: impl FnOnce(&[u8]) -> Result<R, E>,
) -> Result<Option<R>, E>
where
    E: From<StorageError>,
{
    let sub = snap.dbs.get(&db).ok_or_else(|| E::from(StorageError::InvalidSubDb { handle: db.raw() }))?;
    let parsed = SimKey::from_slice(sub.flags, key).map_err(E::from)?;
    match sub.entries.get(&parsed) {
        Some(v) => f(v.as_slice()).map(Some),
        None => Ok(None),
    }
}

fn read_get_many_with<K, E>(
    snap: &KvSnapshot,
    db: SubDbHandle,
    keys: &[K],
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
    mut each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
) -> Result<Option<B>, E>
where
    E: From<StorageError>,
{
    let sub = snap.dbs.get(&db).ok_or_else(|| E::from(StorageError::InvalidSubDb { handle: db.raw() }))?;
    let lo = parse_sim_bound(sub.flags, start).map_err(E::from)?;
    let hi = parse_sim_bound(sub.flags, end).map_err(E::from)?;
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

fn read_cursor<'a>(snap: &'a KvSnapshot, db: SubDbHandle) -> Result<SimCursor<'a>, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    Ok(SimCursor { db: sub, pos: CursorPos::Unpositioned })
}

fn read_entries(snap: &KvSnapshot, db: SubDbHandle) -> Result<u64, StorageError> {
    let sub = snap.dbs.get(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
    Ok(sub.entries.len() as u64)
}

fn read_open_existing(snap: &KvSnapshot, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
    validate_subdb_name(name)?;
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
        read_get(&self.snapshot, db, key)
    }

    fn get_with<R, E>(&self, db: SubDbHandle, key: &[u8], f: impl FnOnce(&[u8]) -> Result<R, E>) -> Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        read_get_with(&self.snapshot, db, key, f)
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
        read_get_many_with(&self.snapshot, db, keys, each)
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
        read_scan_with(&self.snapshot, db, start, end, reverse, each)
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        read_cursor(&self.snapshot, db)
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        read_entries(&self.snapshot, db)
    }

    fn txnid(&self) -> u64 {
        self.snapshot.txnid
    }

    fn is_read_only(&self) -> bool {
        true
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        read_open_existing(&self.snapshot, name, flags)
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
}

impl Drop for SimRwTxn {
    fn drop(&mut self) {
        if !self.finished {
            let mut inner = self.inner.lock();
            inner.active_writer = false;
        }
    }
}

impl KvRead for SimRwTxn {
    type Cursor<'a> = SimCursor<'a>;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
        read_get(self.top(), db, key)
    }

    fn get_with<R, E>(&self, db: SubDbHandle, key: &[u8], f: impl FnOnce(&[u8]) -> Result<R, E>) -> Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        read_get_with(self.top(), db, key, f)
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
        read_get_many_with(self.top(), db, keys, each)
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
        read_scan_with(self.top(), db, start, end, reverse, each)
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        read_cursor(self.top(), db)
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        read_entries(self.top(), db)
    }

    fn txnid(&self) -> u64 {
        self.top().txnid
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        read_open_existing(self.top(), name, flags)
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
        read_is_integer_key(self.top(), db)
    }
}

impl KvMut for SimRwTxn {
    fn open_subdb(&mut self, name: &str, flags: DbFlags) -> Result<SubDbHandle, StorageError> {
        validate_subdb_name(name)?;
        let snap = self.top_mut();
        if let Some(&handle) = snap.by_name.get(name) {
            let sub = snap.dbs.get(&handle).ok_or(StorageError::InvalidSubDb { handle: handle.raw() })?;
            if sub.flags != flags {
                return Err(StorageError::InvalidState(format!(
                    "sub-DB '{name}' opened with conflicting flags ({flags:?} vs {:?})",
                    sub.flags
                )));
            }
            return Ok(handle);
        }
        let handle = SubDbHandle::from_raw(snap.next_handle);
        snap.next_handle = snap
            .next_handle
            .checked_add(1)
            .ok_or_else(|| StorageError::ResourceLimit("simulated sub-DB handle space exhausted".to_owned()))?;
        snap.by_name.insert(name.to_owned(), handle);
        snap.dbs.insert(handle, SimSubDb { name: name.to_owned(), flags, entries: BTreeMap::new() });
        snap.dirty = true;
        Ok(handle)
    }

    fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<(), StorageError> {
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
        let snap = self.top_mut();
        let sub = snap.dbs.get_mut(&db).ok_or(StorageError::InvalidSubDb { handle: db.raw() })?;
        if !sub.entries.is_empty() {
            let freed: usize = sub.entries.iter().map(|(k, v)| k.as_bytes().len() + v.len()).sum();
            sub.entries.clear();
            snap.approx_bytes = snap.approx_bytes.saturating_sub(freed);
        }
        snap.pending_broad_change = true;
        snap.pending_point_keys.clear();
        snap.dirty = true;
        Ok(())
    }

    fn drop_subdb(&mut self, name: &str) -> Result<bool, StorageError> {
        validate_subdb_name(name)?;
        let snap = self.top_mut();
        let Some(handle) = snap.by_name.remove(name) else {
            return Ok(false);
        };
        if let Some(sub) = snap.dbs.remove(&handle) {
            let freed: usize = sub.entries.iter().map(|(k, v)| k.as_bytes().len() + v.len()).sum();
            snap.approx_bytes = snap.approx_bytes.saturating_sub(freed);
        }
        snap.pending_broad_change = true;
        snap.pending_point_keys.clear();
        snap.dirty = true;
        Ok(true)
    }
}

impl KvWrite for SimRwTxn {
    fn begin_savepoint(&mut self) -> Result<u32, StorageError> {
        let cloned = self.top().clone();
        self.stack.push(cloned);
        Ok(u32::try_from(self.stack.len() - 1).expect("savepoint depth fits u32"))
    }

    fn commit_savepoint(&mut self, depth: u32) -> Result<(), StorageError> {
        let actual = self.savepoint_depth();
        if actual == 0 || depth != actual {
            return Err(StorageError::SavepointMismatch { expected: depth, actual });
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

    fn commit_seq_override(&self) -> Option<u64> {
        Some(self.stack[0].txnid.saturating_add(1))
    }

    fn mark_maintains(&mut self) -> Result<(), StorageError> {
        self.top_mut().pending_maintains = true;
        Ok(())
    }

    fn commit(mut self) -> Result<CommitReceipt, StorageError> {
        let depth = self.savepoint_depth();
        if depth != 0 {
            return Err(StorageError::SavepointMismatch { expected: 0, actual: depth });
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
        final_snap.dirty = false;
        final_snap.pending_maintains = false;
        final_snap.pending_broad_change = false;

        let mut inner = self.inner.lock();
        if was_dirty {
            final_snap.txnid = inner.mem_snap.txnid.saturating_add(1);
            let txnid = final_snap.txnid;
            let arc = Arc::new(final_snap);
            inner.mem_snap = Arc::clone(&arc);
            inner.journal.push_back(JournalCommitChanges { txnid, maintains, has_broad_change, point_keys });
            while inner.journal.len() > SIM_JOURNAL_WINDOW {
                if let Some(evicted) = inner.journal.pop_front() {
                    inner.journal_evicted_through = inner.journal_evicted_through.max(evicted.txnid);
                }
            }
            inner.active_writer = false;
            self.finished = true;
            Ok(CommitReceipt { txnid })
        } else {
            let txnid = inner.mem_snap.txnid;
            inner.active_writer = false;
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
        Ok(SimRoTxn { snapshot: Arc::clone(&inner.mem_snap) })
    }

    fn with_read<R, E, F>(&self, f: F) -> Result<R, E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> Result<R, E>,
    {
        let ro = self.begin_read().map_err(E::from)?;
        f(&ro)
    }

    fn begin_write(&self) -> Result<Self::RwTxn, StorageError> {
        let mut inner = self.inner.lock();
        if inner.active_writer {
            return Err(StorageError::InvalidState("concurrent write transaction already active".into()));
        }
        inner.active_writer = true;
        let mut snap = (*inner.mem_snap).clone();
        snap.dirty = false;
        drop(inner);
        Ok(SimRwTxn {
            inner: Arc::clone(&self.inner),
            inject_commit_io_fails: Arc::clone(&self.inject_commit_io_fails),
            inject_commit_corrupt_fails: Arc::clone(&self.inject_commit_corrupt_fails),
            stack: vec![snap],
            finished: false,
        })
    }

    fn open_subdb_ro(
        &self,
        txn: &Self::RoTxn<'_>,
        name: &str,
        flags: DbFlags,
    ) -> Result<Option<SubDbHandle>, StorageError> {
        txn.open_subdb_existing(name, flags)
    }

    fn sync(&self) -> Result<(), StorageError> {
        if Self::take_fault(&self.inject_sync_io_fails) {
            return Err(StorageError::Io(std::io::Error::other("injected simulated sync I/O error")));
        }
        let mut inner = self.inner.lock();
        inner.disk_snap = Arc::clone(&inner.mem_snap);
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

    fn journal_changes_since(&self, after_txnid: u64) -> Result<Option<Vec<JournalCommitChanges>>, StorageError> {
        let inner = self.inner.lock();
        if after_txnid < inner.journal_evicted_through {
            return Ok(None);
        }
        Ok(Some(inner.journal.iter().filter(|c| c.txnid > after_txnid).cloned().collect()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_fault_injections_and_power_loss_rollback() {
        let store = SimKvStore::default();

        // Synced commit survives power loss; unsynced commit is rolled back.
        let h = {
            let mut rw = store.begin_write().unwrap();
            let h = rw.open_subdb("kv", DbFlags::DEFAULT).unwrap();
            rw.put(h, b"k", b"v1").unwrap();
            let r = rw.commit().unwrap();
            assert_eq!(r.txnid, 1);
            store.sync().unwrap();
            h
        };
        {
            let mut rw = store.begin_write().unwrap();
            rw.put(h, b"k", b"v2").unwrap();
            let r = rw.commit().unwrap();
            assert_eq!(r.txnid, 2);
        }
        store.crash_power_loss();
        {
            let ro = store.begin_read().unwrap();
            assert_eq!(ro.txnid(), 1);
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
        assert_eq!(store.last_txnid().unwrap(), 0);

        // Non-dirty commit leaves txnid unchanged (kills `!was_dirty` branch mutations).
        {
            let rw = store.begin_write().unwrap();
            assert_eq!(rw.commit().unwrap().txnid, 0);
        }
        assert_eq!(store.last_txnid().unwrap(), 0);
        store
            .with_read(|ro| -> Result<(), StorageError> {
                assert_eq!(ro.txnid(), 0);
                Ok(())
            })
            .unwrap();

        // Subdb flags (`DEFAULT` vs `INTEGER_KEY`), flag mismatch refusal, `put_no_overwrite`,
        // overwrite byte accounting, and `del` byte reclamation.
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
            // sibling (20 B) + target (5 + 5 = 10 B) = 30 B. Overwrite target to 5 + 1 = 6 B -> 26 B
            // (under `*`: prev_len = 25 -> 11 B; under `-`: prev_len = 0 -> 36 B).
            rw.put(h_def, b"12345", b"abcde").unwrap();
            rw.put(h_def, b"12345", b"z").unwrap();
            // 26 + 55 = 81 > 80 fails (under `*`: 11 + 55 = 66 <= 80 would pass!).
            assert!(matches!(rw.put(h_def, b"over55", &[b'o'; 49]), Err(StorageError::StorageFull(_))));
            // 26 + 54 = 80 <= 80 succeeds (under `-`: 36 + 54 = 90 > 80 would fail!).
            rw.put(h_def, b"fill54", &[b'f'; 48]).unwrap();

            // `del` byte reclamation (`freed = key + val`, killing `+` -> `*` and `+` -> `-`):
            // Deleting `fill54` (6 + 48 = 54 B) brings total back to 26 B (under `*`: 80 - 288 -> 0 B).
            assert!(rw.del(h_def, b"fill54").unwrap());
            assert!(!rw.del(h_def, b"fill54").unwrap());
            // Insert 49 B -> total = 75 B (under `*`: 49 B).
            rw.put(h_def, b"mnopqrstuv", &[b'w'; 39]).unwrap();
            // 75 + 6 = 81 > 80 fails (under `*`: 49 + 6 = 55 <= 80 would pass!).
            assert!(matches!(rw.put(h_def, b"k", &[b'o'; 5]), Err(StorageError::StorageFull(_))));
            // 75 + 5 = 80 <= 80 succeeds!
            rw.put(h_def, b"k", &[b'o'; 4]).unwrap();

            let rec = rw.commit().unwrap();
            assert_eq!(rec.txnid, 1);
            (h_def, h_int)
        };

        assert_eq!(store.last_txnid().unwrap(), 1);
        store
            .with_read(|ro| -> Result<(), StorageError> {
                assert_eq!(ro.txnid(), 1);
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

        // Advance to txnid=2 and assert both `SimRwTxn` and `SimRoTxn` read-helpers (`txnid`,
        // `entries`, `is_read_only`, `open_subdb_existing`, `cursor`) return exact values.
        {
            let mut rw = store.begin_write().unwrap();
            assert_eq!(rw.txnid(), 1);
            assert!(!rw.is_read_only());
            assert_eq!(rw.open_subdb_existing("def", DbFlags::DEFAULT).unwrap(), Some(h_def));
            assert_eq!(rw.open_subdb_existing("missing", DbFlags::DEFAULT).unwrap(), None);
            assert_eq!(rw.entries(h_def).unwrap(), 4);
            assert!(rw.cursor(h_def).unwrap().first().unwrap().is_some());
            rw.del(h_def, b"k").unwrap();
            assert_eq!(rw.entries(h_def).unwrap(), 3);
            assert_eq!(rw.commit().unwrap().txnid, 2);
        }
        {
            let rw = store.begin_write().unwrap();
            assert_eq!(rw.txnid(), 2);
            assert_eq!(rw.entries(h_def).unwrap(), 3);
            rw.abort();
        }
        store
            .with_read(|ro| -> Result<(), StorageError> {
                assert_eq!(ro.txnid(), 2);
                assert_eq!(ro.entries(h_def)?, 3);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn stage2d_journal_changes_savepoints_broad_crash_and_overflow() {
        let store = SimKvStore::default();
        // 1. Point keys (INTEGER_KEY encoded BE + meta/adj bytes trees), del(), and ignored non-tracked trees.
        let (h_meta, h_ent, h_adj, h_emb, h_other) = {
            let mut rw = store.begin_write().unwrap();
            assert_eq!(rw.commit_seq_override(), Some(1));
            let h_meta = rw.open_subdb("meta", DbFlags::DEFAULT).unwrap();
            let h_ent = rw.open_subdb("entities", DbFlags::INTEGER_KEY).unwrap();
            let h_adj = rw.open_subdb("adj", DbFlags::DEFAULT).unwrap();
            let h_emb = rw.open_subdb("embeddings", DbFlags::DEFAULT).unwrap();
            let h_other = rw.open_subdb("blobs", DbFlags::DEFAULT).unwrap();
            rw.put(h_meta, b"commit_seq", &1u64.to_le_bytes()).unwrap();
            rw.put(h_ent, &42u64.to_ne_bytes(), b"row").unwrap();
            rw.put(h_adj, b"\x05\x00\x01", b"").unwrap();
            rw.put(h_other, b"ignored", b"blob").unwrap();
            // Savepoint rollback discards its point keys + broad flag + maintains flag!
            let sp = rw.begin_savepoint().unwrap();
            rw.put(h_emb, b"emb", b"v").unwrap();
            rw.mark_maintains().unwrap();
            rw.abort_savepoint(sp).unwrap();
            let rec = rw.commit().unwrap();
            assert_eq!(rec.txnid, 1);
            (h_meta, h_ent, h_adj, h_emb, h_other)
        };
        store.sync().unwrap();

        let changes = store.journal_changes_since(0).unwrap().expect("within window");
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].txnid, 1);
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

        // 2. `del()` records deleted point key in journal; sync at txnid == 2 so both `<` (1) and
        //    `==` (2) exist in `journal` when testing `crash_power_loss()`.
        {
            let mut rw = store.begin_write().unwrap();
            assert!(rw.del(h_adj, b"\x05\x00\x01").unwrap());
            assert_eq!(rw.commit().unwrap().txnid, 2);
        }
        store.sync().unwrap();
        let c_del = store.journal_changes_since(1).unwrap().unwrap();
        assert_eq!(c_del.len(), 1);
        assert!(!c_del[0].has_broad_change);
        assert_eq!(c_del[0].point_keys, vec![("adj".to_owned(), b"\x05\x00\x01".to_vec())]);

        // 3. Embeddings write + subsequent point write + maintains flag stays broad with empty point_keys;
        //    power-loss crash prunes unsynced txnid 3 while keeping BOTH txnid 1 (`<`) and txnid 2 (`==`).
        {
            let mut rw = store.begin_write().unwrap();
            assert_eq!(rw.commit_seq_override(), Some(3));
            rw.put(h_emb, b"e1", b"v").unwrap();
            // Subsequent tracked write after `pending_broad_change` must NOT append to `point_keys`.
            rw.put(h_ent, &99u64.to_ne_bytes(), b"after-broad").unwrap();
            rw.mark_maintains().unwrap();
            assert_eq!(rw.commit().unwrap().txnid, 3);
        }
        let c3 = store.journal_changes_since(2).unwrap().unwrap();
        assert_eq!(c3.len(), 1);
        assert_eq!(c3[0].txnid, 3);
        assert!(c3[0].maintains);
        assert!(c3[0].has_broad_change);
        assert!(c3[0].point_keys.is_empty());

        store.crash_power_loss();
        let after_crash_0 = store.journal_changes_since(0).unwrap().expect("synced txnids 1..=2 retained");
        assert_eq!(after_crash_0.iter().map(|c| c.txnid).collect::<Vec<_>>(), vec![1, 2]);
        assert!(store.journal_changes_since(2).unwrap().unwrap().is_empty());

        // 4. `truncate()` and `drop_subdb()` set broad change AND clear previously buffered point keys.
        {
            let mut rw = store.begin_write().unwrap();
            rw.put(h_meta, b"k", b"v").unwrap();
            rw.truncate(h_other).unwrap();
            assert_eq!(rw.commit().unwrap().txnid, 3);
        }
        let c_trunc = store.journal_changes_since(2).unwrap().unwrap();
        assert!(c_trunc[0].has_broad_change);
        assert!(c_trunc[0].point_keys.is_empty());
        {
            let mut rw = store.begin_write().unwrap();
            rw.put(h_meta, b"k2", b"v2").unwrap();
            assert!(rw.drop_subdb("blobs").unwrap());
            assert_eq!(rw.commit().unwrap().txnid, 4);
        }
        let c_drop = store.journal_changes_since(3).unwrap().unwrap();
        assert!(c_drop[0].has_broad_change);
        assert!(c_drop[0].point_keys.is_empty());

        // 5. Exact `SIM_JOURNAL_POINT_KEY_CAP` boundary: 256 point keys stays non-broad, 257th trips broad.
        {
            let mut rw = store.begin_write().unwrap();
            for i in 0..SIM_JOURNAL_POINT_KEY_CAP {
                rw.put(h_adj, &(i as u64).to_be_bytes(), b"").unwrap();
            }
            assert_eq!(rw.commit().unwrap().txnid, 5);
        }
        let c_cap_ok = store.journal_changes_since(4).unwrap().unwrap();
        assert!(!c_cap_ok[0].has_broad_change);
        assert_eq!(c_cap_ok[0].point_keys.len(), SIM_JOURNAL_POINT_KEY_CAP);
        {
            let mut rw = store.begin_write().unwrap();
            for i in 0..=SIM_JOURNAL_POINT_KEY_CAP {
                rw.put(h_adj, &(i as u64).to_be_bytes(), b"").unwrap();
            }
            assert_eq!(rw.commit().unwrap().txnid, 6);
        }
        let c_cap_over = store.journal_changes_since(5).unwrap().unwrap();
        assert!(c_cap_over[0].has_broad_change);
        assert!(c_cap_over[0].point_keys.is_empty());

        // 6. Exceeding SIM_JOURNAL_WINDOW evicts oldest commits and returns None below watermark,
        //    Some right AT watermark; crashing back to `disk_txnid = 2` clamps `journal_evicted_through`
        //    so post-crash commits remain visible via `journal_changes_since(2)`!
        for i in 0..SIM_JOURNAL_WINDOW {
            let mut rw = store.begin_write().unwrap();
            rw.put(h_adj, &(i as u64).to_be_bytes(), b"").unwrap();
            rw.commit().unwrap();
        }
        assert!(store.journal_changes_since(0).unwrap().is_none());
        assert!(store.journal_changes_since(5).unwrap().is_none());
        let at_evicted = store.journal_changes_since(6).unwrap().expect("exact watermark still complete");
        assert_eq!(at_evicted.len(), SIM_JOURNAL_WINDOW);

        store.crash_power_loss();
        {
            let mut rw = store.begin_write().unwrap();
            rw.put(h_adj, b"post-crash", b"").unwrap();
            assert_eq!(rw.commit().unwrap().txnid, 3);
        }
        let post_crash = store
            .journal_changes_since(2)
            .unwrap()
            .expect("crash_power_loss must clamp journal_evicted_through to disk_txnid");
        assert_eq!(post_crash.len(), 1);
        assert_eq!(post_crash[0].txnid, 3);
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
}
