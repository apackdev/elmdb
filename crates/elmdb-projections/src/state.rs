//! Watermark-bounded `BuildState`, `IndexStatus`, `CheckReport`, `ProjectionStats`,
//! and an in-memory single-sub-DB `KvRead`/`KvWrite` scratchpad used by `check()` to prove
//! exact `derived == rebuild(primary)` equivalence via the single authoritative projection code.

use std::borrow::Cow;
use std::collections::BTreeMap;

use elmdb_engine::{EntityKey, IndexId, SystemDbs};
pub use elmdb_storage::KvMut;
use elmdb_storage::{DbFlags, KvBytes, KvCursor, KvEntry, KvRead, StorageError, SubDbHandle};
use elmdb_wire::{ElmdbError, ErrorCode, Result};
use serde::{Deserialize, Serialize};

const IDX_STATE_PREFIX: &[u8] = b"idx_state:";

// Older rank readers consult build state but never read rank metadata before
// using order keys as exact scores. A distinct persisted variant makes them
// reject a cell index at that boundary. The public state remains Ready.
const RANK_CELLS_READY: &[u8] = br#""RankCellsV3Ready""#;

/// Default chunk size for watermark-bounded background index builds.
pub const DEFAULT_BUILD_CHUNK: usize = 1000;

/// Watermark-bounded lifecycle state of a single projection, persisted in `meta`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BuildState {
    /// Background build is walking `(built_up_to, high_water]` in chunks.
    /// Foreground writes apply ONLY for `key <= built_up_to || key > high_water` (zero double-work!).
    Building { built_up_to: EntityKey, high_water: EntityKey },
    /// Index requires a clean ping-pong rebuild (e.g., ICU collator/CLDR version stamp change).
    /// Queries fall back to primary scan and foreground writes skip this index until rebuild swaps it in.
    Rebuilding { built_up_to: EntityKey, high_water: EntityKey },
    /// Projection is fully caught up and maintained synchronously on every commit.
    Ready,
    /// Build encountered repeated non-deterministic failures and was paused to avoid wedging maintenance.
    Degraded { code: ErrorCode, message: String },
    /// Build encountered a fatal constraint violation (e.g., `UniqueViolation` on existing data).
    Failed { code: ErrorCode, message: String },
}

impl BuildState {
    /// Returns `true` iff a foreground write to `key` must be applied immediately to this index.
    #[inline]
    pub fn should_apply_foreground(&self, key: EntityKey) -> bool {
        match *self {
            Self::Ready => true,
            Self::Building { built_up_to, high_water } => key <= built_up_to || key > high_water,
            Self::Rebuilding { .. } | Self::Degraded { .. } | Self::Failed { .. } => false,
        }
    }

    #[inline]
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Ready)
    }
}

/// Public status snapshot of one index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexStatus {
    pub index_id: IndexId,
    pub name: String,
    pub state: BuildState,
}

/// Storage statistics for one projection tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectionStats {
    pub index_id: IndexId,
    pub name: String,
    pub entry_count: u64,
    pub key_bytes: u64,
    pub value_bytes: u64,
}

/// A single discrepancy detected by `ProjectionRegistry::check`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexMismatch {
    pub index_id: IndexId,
    pub index_name: String,
    pub detail: String,
}

/// Result of verifying `derived == rebuild(primary)` across one or all indexes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckReport {
    pub checked_indexes: usize,
    pub mismatches: Vec<IndexMismatch>,
}

impl CheckReport {
    pub fn is_ok(&self) -> bool {
        self.mismatches.is_empty()
    }
}

pub fn idx_state_key(id: IndexId) -> [u8; 14] {
    let mut k = [0u8; 14];
    k[0..10].copy_from_slice(IDX_STATE_PREFIX);
    k[10..14].copy_from_slice(&id.0.to_be_bytes());
    k
}

pub fn read_build_state<R: KvRead>(txn: &R, dbs: &SystemDbs, id: IndexId) -> Result<Option<BuildState>> {
    let Some(raw) = txn.get(dbs.meta, &idx_state_key(id))? else {
        return Ok(None);
    };
    if raw.as_ref() == RANK_CELLS_READY {
        return Ok(Some(BuildState::Ready));
    }
    let state: BuildState =
        serde_json::from_slice(&raw).map_err(|e| ElmdbError::new(ErrorCode::Corrupted, e.to_string()))?;
    Ok(Some(state))
}

pub(crate) fn publish_rank_cells<W: KvMut>(txn: &mut W, dbs: &SystemDbs, id: IndexId) -> Result<()> {
    txn.put(dbs.meta, &idx_state_key(id), RANK_CELLS_READY)?;
    Ok(())
}

pub fn write_build_state<W: KvMut>(txn: &mut W, dbs: &SystemDbs, id: IndexId, state: &BuildState) -> Result<()> {
    let encoded = serde_json::to_vec(state).map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;
    txn.put(dbs.meta, &idx_state_key(id), &encoded)?;
    Ok(())
}

pub fn delete_build_state<W: KvMut>(txn: &mut W, dbs: &SystemDbs, id: IndexId) -> Result<()> {
    txn.remove(dbs.meta, &idx_state_key(id))?;
    Ok(())
}

pub fn list_persisted_state_ids<R: KvRead>(txn: &R, dbs: &SystemDbs) -> Result<Vec<IndexId>> {
    let mut cur = txn.cursor(dbs.meta)?;
    let mut out = Vec::new();
    let mut step = cur.seek_ge(IDX_STATE_PREFIX)?;
    while let Some((k, _)) = step {
        if !k.starts_with(IDX_STATE_PREFIX) || k.len() != 14 {
            break;
        }
        let id = u32::from_be_bytes(k[10..14].try_into().expect("4"));
        out.push(IndexId(id));
        step = cur.next()?;
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// In-memory single-sub-DB overlay (`MemCheckTxn`) for exact `check()` diffing
// ---------------------------------------------------------------------------

/// Read-write overlay redirecting writes for `target_db` into an in-memory `BTreeMap` while
/// forwarding reads for all other sub-DBs (e.g., `entities`, `blobs`) to the live RO snapshot.
/// Allows `check()` to execute the EXACT same projection `apply_delta` logic without mutating disk!
pub(crate) struct MemCheckTxn<'a, R: KvRead> {
    backing: &'a R,
    target_db: SubDbHandle,
    map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl<'a, R: KvRead> MemCheckTxn<'a, R> {
    pub fn new(backing: &'a R, target_db: SubDbHandle) -> Self {
        Self { backing, target_db, map: BTreeMap::new() }
    }

    pub fn into_map(self) -> BTreeMap<Vec<u8>, Vec<u8>> {
        self.map
    }
}

pub(crate) struct MemCheckCursor<'txn> {
    map: &'txn BTreeMap<Vec<u8>, Vec<u8>>,
    cur_key: Option<&'txn [u8]>,
}

impl<'txn> KvCursor<'txn> for MemCheckCursor<'txn> {
    fn first(&mut self) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        match self.map.first_key_value() {
            Some((k, v)) => {
                self.cur_key = Some(k.as_slice());
                Ok(Some((Cow::Borrowed(k.as_slice()), Cow::Borrowed(v.as_slice()))))
            }
            None => {
                self.cur_key = None;
                Ok(None)
            }
        }
    }

    fn last(&mut self) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        match self.map.last_key_value() {
            Some((k, v)) => {
                self.cur_key = Some(k.as_slice());
                Ok(Some((Cow::Borrowed(k.as_slice()), Cow::Borrowed(v.as_slice()))))
            }
            None => {
                self.cur_key = None;
                Ok(None)
            }
        }
    }

    fn seek_ge(&mut self, key: &[u8]) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        match self.map.range::<[u8], _>((std::ops::Bound::Included(key), std::ops::Bound::Unbounded)).next() {
            Some((k, v)) => {
                self.cur_key = Some(k.as_slice());
                Ok(Some((Cow::Borrowed(k.as_slice()), Cow::Borrowed(v.as_slice()))))
            }
            None => {
                self.cur_key = None;
                Ok(None)
            }
        }
    }

    fn seek_exact(&mut self, key: &[u8]) -> std::result::Result<Option<KvBytes<'txn>>, StorageError> {
        match self.map.get_key_value(key) {
            Some((k, v)) => {
                self.cur_key = Some(k.as_slice());
                Ok(Some(Cow::Borrowed(v.as_slice())))
            }
            None => {
                self.cur_key = None;
                Ok(None)
            }
        }
    }

    fn next(&mut self) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        let Some(cur) = self.cur_key else { return Ok(None) };
        match self.map.range::<[u8], _>((std::ops::Bound::Excluded(cur), std::ops::Bound::Unbounded)).next() {
            Some((k, v)) => {
                self.cur_key = Some(k.as_slice());
                Ok(Some((Cow::Borrowed(k.as_slice()), Cow::Borrowed(v.as_slice()))))
            }
            None => {
                self.cur_key = None;
                Ok(None)
            }
        }
    }

    fn prev(&mut self) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        let Some(cur) = self.cur_key else { return Ok(None) };
        match self.map.range::<[u8], _>((std::ops::Bound::Unbounded, std::ops::Bound::Excluded(cur))).next_back() {
            Some((k, v)) => {
                self.cur_key = Some(k.as_slice());
                Ok(Some((Cow::Borrowed(k.as_slice()), Cow::Borrowed(v.as_slice()))))
            }
            None => {
                self.cur_key = None;
                Ok(None)
            }
        }
    }
}

pub(crate) enum OverlayCursor<'txn, C> {
    Mem(MemCheckCursor<'txn>),
    Backing(C),
}

impl<'txn, C: KvCursor<'txn>> KvCursor<'txn> for OverlayCursor<'txn, C> {
    fn first(&mut self) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        match self {
            Self::Mem(c) => c.first(),
            Self::Backing(c) => c.first(),
        }
    }

    fn last(&mut self) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        match self {
            Self::Mem(c) => c.last(),
            Self::Backing(c) => c.last(),
        }
    }

    fn seek_ge(&mut self, key: &[u8]) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        match self {
            Self::Mem(c) => c.seek_ge(key),
            Self::Backing(c) => c.seek_ge(key),
        }
    }

    fn seek_exact(&mut self, key: &[u8]) -> std::result::Result<Option<KvBytes<'txn>>, StorageError> {
        match self {
            Self::Mem(c) => c.seek_exact(key),
            Self::Backing(c) => c.seek_exact(key),
        }
    }

    fn next(&mut self) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        match self {
            Self::Mem(c) => c.next(),
            Self::Backing(c) => c.next(),
        }
    }

    fn prev(&mut self) -> std::result::Result<Option<KvEntry<'txn>>, StorageError> {
        match self {
            Self::Mem(c) => c.prev(),
            Self::Backing(c) => c.prev(),
        }
    }
}

impl<'a, R: KvRead> KvRead for MemCheckTxn<'a, R> {
    type Cursor<'txn>
        = OverlayCursor<'txn, R::Cursor<'txn>>
    where
        Self: 'txn;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
        if db == self.target_db {
            Ok(self.map.get(key).map(|v| Cow::Borrowed(v.as_slice())))
        } else {
            self.backing.get(db, key)
        }
    }

    fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
        if db == self.target_db {
            Ok(OverlayCursor::Mem(MemCheckCursor { map: &self.map, cur_key: None }))
        } else {
            Ok(OverlayCursor::Backing(self.backing.cursor(db)?))
        }
    }

    fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
        if db == self.target_db { Ok(self.map.len() as u64) } else { self.backing.entries(db) }
    }

    fn count_in(
        &self,
        db: SubDbHandle,
        start: std::ops::Bound<&[u8]>,
        end: std::ops::Bound<&[u8]>,
    ) -> std::result::Result<Option<u64>, StorageError> {
        if db == self.target_db { Ok(None) } else { self.backing.count_in(db, start, end) }
    }

    fn rank(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<u64>, StorageError> {
        if db == self.target_db { Ok(None) } else { self.backing.rank(db, key) }
    }

    fn select(&self, db: SubDbHandle, n: u64) -> std::result::Result<Option<Option<KvEntry<'_>>>, StorageError> {
        if db == self.target_db { Ok(None) } else { self.backing.select(db, n) }
    }

    fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
        if db == self.target_db { Ok(false) } else { self.backing.is_integer_key(db) }
    }

    fn txnid(&self) -> u64 {
        self.backing.txnid()
    }

    fn open_subdb_existing(
        &self,
        name: &str,
        flags: DbFlags,
    ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
        self.backing.open_subdb_existing(name, flags)
    }
}

impl<'a, R: KvRead> KvMut for MemCheckTxn<'a, R> {
    fn open_subdb(&mut self, _name: &str, _flags: DbFlags) -> std::result::Result<SubDbHandle, StorageError> {
        Ok(self.target_db)
    }

    fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<(), StorageError> {
        debug_assert_eq!(db, self.target_db);
        self.map.insert(key.to_vec(), val.to_vec());
        Ok(())
    }

    fn put_no_overwrite(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<bool, StorageError> {
        debug_assert_eq!(db, self.target_db);
        if self.map.contains_key(key) {
            return Ok(false);
        }
        self.map.insert(key.to_vec(), val.to_vec());
        Ok(true)
    }

    fn del(&mut self, db: SubDbHandle, key: &[u8]) -> std::result::Result<bool, StorageError> {
        debug_assert_eq!(db, self.target_db);
        Ok(self.map.remove(key).is_some())
    }

    fn truncate(&mut self, db: SubDbHandle) -> std::result::Result<(), StorageError> {
        debug_assert_eq!(db, self.target_db);
        self.map.clear();
        Ok(())
    }
}

/// An entry of an index tree that is computed from primary rows.
pub(crate) type StoredEntry = std::result::Result<(Vec<u8>, Vec<u8>), StorageError>;

#[cfg(test)]
std::thread_local! {
    /// Makes incremental text and trigram updates on this thread count one document too many.
    pub(crate) static MISCOUNT_WRITES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Compares a live sub-DB cursor against the expected entries, which come in key order, using
/// constant-memory streaming merge-compare (never materializes the actual sub-DB into RAM!).
/// `same_value` gets a key, the value expected for it and the stored one.
pub(crate) fn diff_subdb_against_expected<R: KvRead>(
    txn: &R,
    db: Option<SubDbHandle>,
    expected: impl Iterator<Item = StoredEntry>,
    same_value: impl Fn(&[u8], &[u8], &[u8]) -> bool,
    index_id: IndexId,
    index_name: &str,
    max_mismatches: usize,
) -> Result<Vec<IndexMismatch>> {
    let mut mismatches = Vec::new();
    let mut cur_opt = match db {
        Some(handle) => Some(txn.cursor(handle)?),
        None => None,
    };
    let mut act_cur = match cur_opt.as_mut() {
        Some(cur) => cur.first()?,
        None => None,
    };
    let mut exp_iter = expected;
    let mut exp_cur = exp_iter.next().transpose()?;

    while mismatches.len() < max_mismatches {
        match (exp_cur.as_ref(), act_cur.as_ref()) {
            (None, None) => break,
            (Some((ek, _)), None) => {
                mismatches.push(IndexMismatch {
                    index_id,
                    index_name: index_name.to_owned(),
                    detail: format!(
                        "missing derived key (len={}, tag=0x{:02x})",
                        ek.len(),
                        ek.first().copied().unwrap_or(0)
                    ),
                });
                exp_cur = exp_iter.next().transpose()?;
            }
            (None, Some((ak, _))) => {
                mismatches.push(IndexMismatch {
                    index_id,
                    index_name: index_name.to_owned(),
                    detail: format!(
                        "unexpected extra derived key (len={}, tag=0x{:02x})",
                        ak.len(),
                        ak.first().copied().unwrap_or(0)
                    ),
                });
                act_cur = match cur_opt.as_mut() {
                    Some(cur) => cur.next()?,
                    None => None,
                };
            }
            (Some((ek, ev)), Some((ak, av))) => match ek.as_slice().cmp(ak.as_ref()) {
                std::cmp::Ordering::Equal => {
                    if !same_value(ek, ev, av.as_ref()) {
                        mismatches.push(IndexMismatch {
                            index_id,
                            index_name: index_name.to_owned(),
                            detail: format!(
                                "value mismatch on key (tag=0x{:02x}, expected {}B, actual {}B)",
                                ek.first().copied().unwrap_or(0),
                                ev.len(),
                                av.len()
                            ),
                        });
                    }
                    exp_cur = exp_iter.next().transpose()?;
                    act_cur = match cur_opt.as_mut() {
                        Some(cur) => cur.next()?,
                        None => None,
                    };
                }
                std::cmp::Ordering::Less => {
                    mismatches.push(IndexMismatch {
                        index_id,
                        index_name: index_name.to_owned(),
                        detail: format!(
                            "missing derived key (len={}, tag=0x{:02x})",
                            ek.len(),
                            ek.first().copied().unwrap_or(0)
                        ),
                    });
                    exp_cur = exp_iter.next().transpose()?;
                }
                std::cmp::Ordering::Greater => {
                    mismatches.push(IndexMismatch {
                        index_id,
                        index_name: index_name.to_owned(),
                        detail: format!(
                            "unexpected extra derived key (len={}, tag=0x{:02x})",
                            ak.len(),
                            ak.first().copied().unwrap_or(0)
                        ),
                    });
                    act_cur = match cur_opt.as_mut() {
                        Some(cur) => cur.next()?,
                        None => None,
                    };
                }
            },
        }
    }
    Ok(mismatches)
}

#[cfg(test)]
mod tests {
    use super::*;
    use elmdb_storage::{DbFlags, KvBytes, KvCursor, KvEntry, KvRead};
    use std::borrow::Cow;

    struct DummyCursor;
    impl<'a> KvCursor<'a> for DummyCursor {
        fn first(&mut self) -> std::result::Result<Option<KvEntry<'a>>, StorageError> {
            Ok(None)
        }
        fn last(&mut self) -> std::result::Result<Option<KvEntry<'a>>, StorageError> {
            Ok(None)
        }
        fn seek_ge(&mut self, _key: &[u8]) -> std::result::Result<Option<KvEntry<'a>>, StorageError> {
            Ok(None)
        }
        fn seek_exact(&mut self, _key: &[u8]) -> std::result::Result<Option<KvBytes<'a>>, StorageError> {
            Ok(None)
        }
        fn next(&mut self) -> std::result::Result<Option<KvEntry<'a>>, StorageError> {
            Ok(None)
        }
        fn prev(&mut self) -> std::result::Result<Option<KvEntry<'a>>, StorageError> {
            Ok(None)
        }
    }

    struct RankSelectShim;

    impl KvRead for RankSelectShim {
        type Cursor<'c>
            = DummyCursor
        where
            Self: 'c;

        fn get(&self, _db: SubDbHandle, _key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            Ok(None)
        }
        fn cursor(&self, _db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            Ok(DummyCursor)
        }
        fn entries(&self, _db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            Ok(0)
        }
        fn rank(&self, _db: SubDbHandle, _key: &[u8]) -> std::result::Result<Option<u64>, StorageError> {
            Ok(Some(2))
        }
        fn select(&self, _db: SubDbHandle, _n: u64) -> std::result::Result<Option<Option<KvEntry<'_>>>, StorageError> {
            Ok(Some(Some((Cow::Borrowed(b"b"), Cow::Borrowed(b"2")))))
        }
        fn txnid(&self) -> u64 {
            1
        }
        fn open_subdb_existing(
            &self,
            _name: &str,
            _flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            Ok(None)
        }
    }

    #[test]
    fn mem_check_txn_rank_and_select_delegate_for_non_target_db() {
        let other_db = SubDbHandle::from_raw(1);
        let target_db = SubDbHandle::from_raw(2);
        let shim = RankSelectShim;
        let mem = MemCheckTxn::new(&shim, target_db);
        assert_eq!(mem.rank(target_db, b"a").unwrap(), None);
        assert!(mem.select(target_db, 0).unwrap().is_none());
        assert_eq!(mem.rank(other_db, b"c").unwrap(), Some(2));
        let sel = mem.select(other_db, 1).unwrap().expect("select supported").expect("row 1");
        assert_eq!(sel.0.as_ref(), b"b");
        assert_eq!(sel.1.as_ref(), b"2");

        // Lazy `MemCheckCursor` exercises all `KvCursor` methods on empty & populated maps.
        let mut cur_empty = mem.cursor(target_db).unwrap();
        assert!(cur_empty.first().unwrap().is_none());
        assert!(cur_empty.last().unwrap().is_none());
        assert!(cur_empty.seek_ge(b"a").unwrap().is_none());
        assert!(cur_empty.seek_exact(b"a").unwrap().is_none());
        assert!(cur_empty.next().unwrap().is_none());
        assert!(cur_empty.prev().unwrap().is_none());

        let mut mem_pop = MemCheckTxn::new(&shim, target_db);
        mem_pop.put(target_db, b"a", b"1").unwrap();
        mem_pop.put(target_db, b"c", b"3").unwrap();
        mem_pop.put(target_db, b"e", b"5").unwrap();
        let mut cur = mem_pop.cursor(target_db).unwrap();
        assert!(cur.next().unwrap().is_none());
        assert!(cur.prev().unwrap().is_none());
        let (k, v) = cur.first().unwrap().unwrap();
        assert_eq!((k.as_ref(), v.as_ref()), (b"a".as_slice(), b"1".as_slice()));
        assert!(cur.prev().unwrap().is_none());
        assert!(cur.prev().unwrap().is_none());
        let (k, v) = cur.seek_ge(b"b").unwrap().unwrap();
        assert_eq!((k.as_ref(), v.as_ref()), (b"c".as_slice(), b"3".as_slice()));
        let (k, v) = cur.next().unwrap().unwrap();
        assert_eq!((k.as_ref(), v.as_ref()), (b"e".as_slice(), b"5".as_slice()));
        assert!(cur.next().unwrap().is_none());
        assert!(cur.next().unwrap().is_none());
        let (k, v) = cur.last().unwrap().unwrap();
        assert_eq!((k.as_ref(), v.as_ref()), (b"e".as_slice(), b"5".as_slice()));
        let (k, v) = cur.prev().unwrap().unwrap();
        assert_eq!((k.as_ref(), v.as_ref()), (b"c".as_slice(), b"3".as_slice()));
        assert_eq!(cur.seek_exact(b"a").unwrap().unwrap().as_ref(), b"1");
        let (k, _) = cur.next().unwrap().unwrap();
        assert_eq!(k.as_ref(), b"c");
        assert!(cur.seek_exact(b"missing").unwrap().is_none());
        assert!(cur.next().unwrap().is_none());
        assert!(cur.seek_ge(b"z").unwrap().is_none());
        assert!(cur.prev().unwrap().is_none());
    }
}
