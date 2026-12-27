use std::borrow::Cow;
use std::ops::{Bound, ControlFlow};

use crate::error::StorageError;
use crate::locks::LockScopeId;

/// Flags controlling key ordering of a named sub-database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DbFlags {
    pub integer_key: bool,
}

impl DbFlags {
    pub const DEFAULT: Self = Self { integer_key: false };
    pub const INTEGER_KEY: Self = Self { integer_key: true };
}

/// Opaque handle to an open sub-database within a `KvStore`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubDbHandle(u32);

impl SubDbHandle {
    pub const fn from_raw(raw: u32) -> Self {
        Self(raw)
    }

    pub const fn raw(self) -> u32 {
        self.0
    }
}

/// Compact per-commit key-change record surfaced from a backend's in-memory change journal
/// (e.g. `hardwood::Db::changes`) so `InvalidationIndex` can perform selective cross-process
/// catch-up without persisting a separate per-commit `commit_log` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalCommitChanges {
    /// Storage transaction/commit sequence number (`hardwood::Seq` encoded as `u64`).
    pub txnid: u64,
    /// `true` when the commit marked itself as internal index maintenance.
    pub maintains: bool,
    /// `true` when any catalog mutation, non-point key range, or key-cap overflow occurred
    /// (callers must fail strictly safe with full invalidation).
    pub has_broad_change: bool,
    /// Exact point keys modified on tracked trees (`(tree_name, key_bytes)`), where `INTEGER_KEY`
    /// trees encode keys as 8-byte big-endian `u64`.
    pub point_keys: Vec<(String, Vec<u8>)>,
}

/// Metadata returned when a write transaction commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitReceipt {
    pub txnid: u64,
}

/// Canonical lifecycle phase of a write or lazy read-to-write unit (`C1`, `M7`).
///
/// Centralizes `(reads_from, pending_commit_seq)` in one state machine so lazy-unit upgrades,
/// `{ holds }` checks, rolled-back savepoints, in-transaction `changedSince`, `lastCommit`, and
/// post-commit receipts can never drift out of sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitPhase {
    /// Optimistic tracked read phase before acquiring the writer lock.
    Reading { read_seq: u64 },
    /// Active writer phase reading from `reads_from` and scheduled to publish `commit_seq`.
    Writing { reads_from: u64, commit_seq: u64 },
}

impl UnitPhase {
    /// Committed storage sequence this unit reads from (`read_seq` before upgrade, `reads_from` after).
    #[inline]
    #[must_use]
    pub const fn reads_from(self) -> u64 {
        match self {
            Self::Reading { read_seq } => read_seq,
            Self::Writing { reads_from, .. } => reads_from,
        }
    }

    /// Assigned pending commit sequence if upgraded to a writer, or `None` while still reading.
    #[inline]
    #[must_use]
    pub const fn pending_commit_seq(self) -> Option<u64> {
        match self {
            Self::Reading { .. } => None,
            Self::Writing { commit_seq, .. } => Some(commit_seq),
        }
    }

    /// Effective sequence visible to `KvRead::txnid()` and `TxnCtx::commit_seq()` (never `0` on
    /// un-upgraded lazy units).
    #[inline]
    #[must_use]
    pub const fn effective_seq(self) -> u64 {
        match self {
            Self::Reading { read_seq } => read_seq,
            Self::Writing { commit_seq, .. } => commit_seq,
        }
    }
}

/// Borrowed (Sim zero-copy) or owned (Hardwood) byte slice returned by KV reads.
pub type KvBytes<'a> = Cow<'a, [u8]>;

/// Ordered `(key, value)` pair returned by a cursor.
pub type KvEntry<'txn> = (KvBytes<'txn>, KvBytes<'txn>);

/// Owned `(key, value)` pair returned by single-call bounded range scans.
pub type OwnedKvEntry = (Vec<u8>, Vec<u8>);

/// Ordered cursor over a sub-database within a transaction.
pub trait KvCursor<'txn> {
    fn first(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError>;
    fn last(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError>;
    /// Goes to the first entry at or after `key`. The cursor can't know how far its caller will go, so a tracked read
    /// counts what was fetched ahead as read, and everything to the end of the tree where that ran out. To read what
    /// lies under a prefix, use [`Self::seek_within`].
    fn seek_ge(&mut self, key: &[u8]) -> Result<Option<KvEntry<'txn>>, StorageError>;
    /// Goes to the first entry at or after `from` among those whose key starts with `prefix`, and stays among them:
    /// past the last one [`Self::next`] answers `None`, and so does [`Self::prev`] before the first, until the cursor
    /// is sent elsewhere. A tracked read counts no other key as read. `from` has to start with `prefix`, and the
    /// sub-DB can't be one of integer keys.
    fn seek_within(&mut self, prefix: &[u8], from: &[u8]) -> Result<Option<KvEntry<'txn>>, StorageError>;
    fn seek_exact(&mut self, key: &[u8]) -> Result<Option<KvBytes<'txn>>, StorageError>;
    fn next(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError>;
    fn prev(&mut self) -> Result<Option<KvEntry<'txn>>, StorageError>;
}

/// Returns the smallest byte vector strictly greater than every byte slice starting with `prefix`.
pub fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut out = prefix.to_vec();
    while let Some(last) = out.pop() {
        if last < u8::MAX {
            out.push(last + 1);
            return Some(out);
        }
    }
    None
}

/// Where a range of keys starts and ends.
pub type KeyRange = (Bound<Vec<u8>>, Bound<Vec<u8>>);

/// The keys that start with `prefix` and come no earlier than `from`: what [`KvCursor::seek_within`] reads. Refuses what it
/// can't be asked for.
pub fn range_within(flags: DbFlags, prefix: &[u8], from: &[u8]) -> Result<KeyRange, StorageError> {
    if flags.integer_key {
        return Err(StorageError::InvalidArgument("an integer key has no prefix".to_owned()));
    }
    if !from.starts_with(prefix) {
        return Err(StorageError::InvalidArgument("the key to start from has to start with the prefix".to_owned()));
    }
    Ok((Bound::Included(from.to_vec()), next_prefix(prefix).map_or(Bound::Unbounded, Bound::Excluded)))
}

/// Outcome of [`KvRead::scan_bounded_with`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundedScanStop<B> {
    /// Range `(start, end)` finished after `< limit` entries.
    Exhausted(usize),
    /// Stopped after visiting `limit` entries (`each` returned `Continue` on the `limit`-th entry).
    ReachedLimit,
    /// `each` returned `ControlFlow::Break(b)`.
    Break(B),
}

/// What a store says when a transaction is used from inside a callback of its own (see [`KvRead`]).
pub const USED_IN_ITS_OWN_CALLBACK: &str = "a transaction cannot be read or written, nor a cursor of it moved, from \
     inside a callback of its own get_with, get_many_with, scan_with or scan_bounded_with; collect what the callback \
     needs and read it after the scan";

/// Read interface shared by read-only and read-write transactions across Hardwood and Sim.
///
/// A callback given to [`Self::get_with`], [`Self::get_many_with`], [`Self::scan_with`] or
/// [`Self::scan_bounded_with`] borrows bytes of a page the transaction is holding. It must not read or write that
/// same transaction, nor move a cursor of it: collect the keys, then read them after the scan. A Hardwood snapshot
/// refuses it with [`StorageError::InvalidArgument`], and the simulator panics. A Hardwood transaction that runs on
/// another thread happens to allow it, so code tested on one of those alone is not known to follow the rule.
pub trait KvRead {
    type Cursor<'a>: KvCursor<'a>
    where
        Self: 'a;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError>;
    /// Invokes `f` on the borrowed bytes of `key` in `db` without allocating an intermediate
    /// `Vec<u8>` when natively supported by the backend (`HardwoodSnapTxn`, `HardwoodWriteTxn`,
    /// `SimRoTxn`, `SimRwTxn`). `f` must not use this transaction (see [`KvRead`]).
    fn get_with<R, E>(&self, db: SubDbHandle, key: &[u8], f: impl FnOnce(&[u8]) -> Result<R, E>) -> Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        match self.get(db, key).map_err(E::from)? {
            Some(v) => f(v.as_ref()).map(Some),
            None => Ok(None),
        }
    }
    /// Fetches a slice of keys sorted in ascending sub-DB order (numeric `u64` order for
    /// [`DbFlags::INTEGER_KEY`] trees, lexicographical byte order otherwise) in a single merged
    /// B-tree descent, invoking `each(index, Some(value_bytes))` or `each(index, None)` in order.
    ///
    /// Duplicate adjacent keys are allowed and answered in order. Returns
    /// [`StorageError::InvalidArgument`] (without invoking `each`) if `keys` are out of order, and
    /// [`StorageError::BadValSize`] if any key in an `INTEGER_KEY` tree is not 8 bytes. `each` must not use this
    /// transaction (see [`KvRead`]).
    fn get_many_with<K, E>(
        &self,
        db: SubDbHandle,
        keys: &[K],
        mut each: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E>
    where
        K: AsRef<[u8]>,
        E: From<StorageError>,
    {
        let int_key = self.is_integer_key(db).map_err(E::from)?;
        if int_key {
            let mut prev: Option<u64> = None;
            for k in keys {
                let raw = k.as_ref();
                let arr: [u8; 8] = raw.try_into().map_err(|_| E::from(StorageError::BadValSize { len: raw.len() }))?;
                let v = u64::from_ne_bytes(arr);
                if let Some(p) = prev
                    && v < p
                {
                    return Err(E::from(StorageError::InvalidArgument(
                        "get_many_with keys must be sorted in ascending INTEGER_KEY order".to_owned(),
                    )));
                }
                prev = Some(v);
            }
        } else if keys.windows(2).any(|w| w[0].as_ref() > w[1].as_ref()) {
            return Err(E::from(StorageError::InvalidArgument(
                "get_many_with keys must be sorted in ascending byte order".to_owned(),
            )));
        }
        for (idx, k) in keys.iter().enumerate() {
            match self.get(db, k.as_ref()).map_err(E::from)? {
                Some(val) => each(idx, Some(val.as_ref()))?,
                None => each(idx, None)?,
            }
        }
        Ok(())
    }
    /// Streams entries in `(start, end)` in ascending (`reverse = false`) or descending
    /// (`reverse = true`) sub-DB order directly to `each(key_bytes, val_bytes)` without allocating
    /// owned `(Vec<u8>, Vec<u8>)` pairs per row when natively supported by the backend.
    ///
    /// Stops immediately when `each` returns `Ok(ControlFlow::Break(b))` (returning `Ok(Some(b))`)
    /// or `Err(e)`. Returns `Ok(None)` when the range is exhausted. Callers scanning a prefix
    /// should pass an explicit upper/lower bound rather than `Bound::Unbounded` + manual `Break` so
    /// tracked lazy write units record tight conflict intervals. `each` must not use this transaction (see
    /// [`KvRead`]).
    fn scan_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        mut each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<Option<B>, E>
    where
        E: From<StorageError>,
    {
        default_scan_with(self, db, start, end, reverse, &mut each)
    }
    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError>;
    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError>;
    /// Optional O(log N) exact key count within `(start, end)` when natively supported by the backend
    /// (`Some(n)` on Hardwood via `Snap::count_in` / `Tx::count_in`; `None` on Sim).
    fn count_in(
        &self,
        _db: SubDbHandle,
        _start: Bound<&[u8]>,
        _end: Bound<&[u8]>,
    ) -> Result<Option<u64>, StorageError> {
        Ok(None)
    }
    /// Optional O(log N) 0-based positional rank of `key` in `db` (number of keys strictly `< key`)
    /// when natively supported by order-statistic B-trees (`Some(rank)` on Hardwood; `None` on Sim).
    fn rank(&self, _db: SubDbHandle, _key: &[u8]) -> Result<Option<u64>, StorageError> {
        Ok(None)
    }
    /// Optional O(log N) positional lookup returning the `n`-th (0-based) `(key, value)` entry in `db`
    /// when natively supported by order-statistic B-trees (`Some(opt_entry)` on Hardwood; `None` on Sim).
    fn select(&self, _db: SubDbHandle, _n: u64) -> Result<Option<Option<KvEntry<'_>>>, StorageError> {
        Ok(None)
    }
    /// Zero-copy bounded range scan visiting at most `limit` `(key, value)` entries in `(start, end)`:
    /// - Zero-copy in-place B-tree leaf traversal on direct readers/writers (`0` `Vec<u8>` allocations),
    /// - Single `ScanRangeBounded(..., limit)` message on actor readers/writers (`1` actor hop, `0` overshoot).
    ///
    /// `each` must not use this transaction (see [`KvRead`]).
    fn scan_bounded_with<B, E>(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
        mut each: impl FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>,
    ) -> Result<BoundedScanStop<B>, E>
    where
        E: From<StorageError>,
    {
        if limit == 0 {
            let _ = self.is_integer_key(db).map_err(E::from)?;
            return Ok(BoundedScanStop::ReachedLimit);
        }
        enum InnerStop<U> {
            Limit,
            User(U),
        }
        let mut count = 0usize;
        let res = self.scan_with(db, start, end, reverse, |k, v| -> Result<ControlFlow<InnerStop<B>>, E> {
            match each(k, v)? {
                ControlFlow::Break(b) => return Ok(ControlFlow::Break(InnerStop::User(b))),
                ControlFlow::Continue(()) => {}
            }
            count += 1;
            if count == limit { Ok(ControlFlow::Break(InnerStop::Limit)) } else { Ok(ControlFlow::Continue(())) }
        })?;
        Ok(match res {
            None => BoundedScanStop::Exhausted(count),
            Some(InnerStop::Limit) => BoundedScanStop::ReachedLimit,
            Some(InnerStop::User(b)) => BoundedScanStop::Break(b),
        })
    }

    /// Optional single-call bounded range scan returning up to `limit` `(key, value)` entries inside
    /// `(start, end)` in ascending (`reverse = false`) or descending (`reverse = true`) order without
    /// geometric cursor prefetch ramp or overshoot past `end` (`Some(rows)` on Hardwood; `None` on Sim).
    fn scan_range_bounded(
        &self,
        _db: SubDbHandle,
        _start: Bound<&[u8]>,
        _end: Bound<&[u8]>,
        _reverse: bool,
        _limit: usize,
    ) -> Result<Option<Vec<OwnedKvEntry>>, StorageError> {
        Ok(None)
    }
    /// Returns the MVCC snapshot transaction ID (`seq` on Hardwood, monotonic txnid on Sim).
    fn txnid(&self) -> u64;
    /// Returns `true` iff this transaction is an immutable MVCC read-only snapshot (never a RW txn).
    fn is_read_only(&self) -> bool {
        false
    }
    /// True when skipping physical reads would omit a dependency from a tracked snapshot.
    fn tracks_reads(&self) -> bool {
        false
    }
    /// Opens an already-existing named sub-DB visible in this transaction (`Ok(None)` if absent).
    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError>;
    /// Opens an existing named sub-DB for read-only engine initialization.
    ///
    /// Defaults to [`Self::open_subdb_existing`]; backends whose catalog omits empty primary trees
    /// (such as `hardwood` after `clear()`) may override this to return registered handles for
    /// primary tables once `meta` exists.
    fn open_subdb_ro(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        self.open_subdb_existing(name, flags)
    }
    /// Returns `true` when `db` was opened with [`DbFlags::INTEGER_KEY`] (8-byte native-endian `u64`
    /// keys ordered numerically rather than lexicographically).
    fn is_integer_key(&self, _db: SubDbHandle) -> Result<bool, StorageError> {
        Ok(false)
    }
}

/// Narrow write-mutation capability shared across write transactions and in-memory `check()`
/// overlays without exposing commit/abort controls.
pub trait KvMut: KvRead {
    fn open_subdb(&mut self, name: &str, flags: DbFlags) -> Result<SubDbHandle, StorageError>;
    /// Puts `val` under `key`. A store may hold this back and send several writes together. It refuses a key it could
    /// never take at once. Any other failure may come from a later call instead: the next read, savepoint or commit
    /// reports it, and so does every call after that until the savepoint it happened in is aborted.
    fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<(), StorageError>;
    /// Inserts `(key, val)` only if `key` does not already exist. Returns `true` if inserted.
    fn put_no_overwrite(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<bool, StorageError>;
    /// Deletes `key`. Returns `true` if the key existed.
    fn del(&mut self, db: SubDbHandle, key: &[u8]) -> Result<bool, StorageError>;
    /// Deletes `key` where it does not matter whether it existed. A store whose writes run on another thread need not
    /// wait for the answer, as it need not for [`Self::put`].
    fn remove(&mut self, db: SubDbHandle, key: &[u8]) -> Result<(), StorageError> {
        self.del(db, key).map(drop)
    }
    /// Empties all entries from `db`.
    fn truncate(&mut self, db: SubDbHandle) -> Result<(), StorageError>;
    /// Drops a named sub-DB/tree if it exists, returning `true` if removed.
    fn drop_subdb(&mut self, name: &str) -> Result<bool, StorageError> {
        if let Some(db) = self.open_subdb_existing(name, DbFlags::DEFAULT)? {
            self.truncate(db)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }
    /// Deletes all keys in `(start, end)` and returns how many keys were removed.
    ///
    /// Respects [`DbFlags::INTEGER_KEY`] numeric ordering (8-byte native-endian `u64`) when
    /// `self.is_integer_key(db)?` is `true`. Backends with native range delete (such as Hardwood's
    /// `Tx::delete_range`) override this for fast bulk pruning.
    fn delete_range(&mut self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<u64, StorageError> {
        let keys = collect_keys_in_range(self, db, start, end)?;
        let mut deleted = 0u64;
        for key in keys {
            if self.del(db, &key)? {
                deleted += 1;
            }
        }
        Ok(deleted)
    }
}

fn parse_int_bound(bound: Bound<&[u8]>) -> Result<Bound<u64>, StorageError> {
    Ok(match bound {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(b) => {
            let arr: [u8; 8] = b.try_into().map_err(|_| StorageError::BadValSize { len: b.len() })?;
            Bound::Included(u64::from_ne_bytes(arr))
        }
        Bound::Excluded(b) => {
            let arr: [u8; 8] = b.try_into().map_err(|_| StorageError::BadValSize { len: b.len() })?;
            Bound::Excluded(u64::from_ne_bytes(arr))
        }
    })
}

fn key_above_start(
    integer_key: bool,
    start: Bound<&[u8]>,
    start_u64: Bound<u64>,
    key: &[u8],
) -> Result<bool, StorageError> {
    if integer_key {
        let arr: [u8; 8] = key
            .try_into()
            .map_err(|_| StorageError::Corrupted(format!("corrupt INTEGER_KEY length {} in scan_with", key.len())))?;
        let kv = u64::from_ne_bytes(arr);
        Ok(match start_u64 {
            Bound::Unbounded => true,
            Bound::Included(lo) => kv >= lo,
            Bound::Excluded(lo) => kv > lo,
        })
    } else {
        Ok(match start {
            Bound::Unbounded => true,
            Bound::Included(lo) => key >= lo,
            Bound::Excluded(lo) => key > lo,
        })
    }
}

fn key_below_end(integer_key: bool, end: Bound<&[u8]>, end_u64: Bound<u64>, key: &[u8]) -> Result<bool, StorageError> {
    if integer_key {
        let arr: [u8; 8] = key
            .try_into()
            .map_err(|_| StorageError::Corrupted(format!("corrupt INTEGER_KEY length {} in scan_with", key.len())))?;
        let kv = u64::from_ne_bytes(arr);
        Ok(match end_u64 {
            Bound::Unbounded => true,
            Bound::Included(hi) => kv <= hi,
            Bound::Excluded(hi) => kv < hi,
        })
    } else {
        Ok(match end {
            Bound::Unbounded => true,
            Bound::Included(hi) => key <= hi,
            Bound::Excluded(hi) => key < hi,
        })
    }
}

type ScanWithFn<'a, B, E> = &'a mut dyn FnMut(&[u8], &[u8]) -> Result<ControlFlow<B>, E>;

fn default_scan_with<R: KvRead + ?Sized, B, E: From<StorageError>>(
    txn: &R,
    db: SubDbHandle,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
    reverse: bool,
    each: ScanWithFn<'_, B, E>,
) -> Result<Option<B>, E> {
    let integer_key = txn.is_integer_key(db).map_err(E::from)?;
    let (start_u64, end_u64) = if integer_key {
        (parse_int_bound(start).map_err(E::from)?, parse_int_bound(end).map_err(E::from)?)
    } else {
        (Bound::Unbounded, Bound::Unbounded)
    };
    let mut cur = txn.cursor(db).map_err(E::from)?;
    if !reverse {
        let mut entry = match start {
            Bound::Unbounded => cur.first().map_err(E::from)?,
            Bound::Included(k) => cur.seek_ge(k).map_err(E::from)?,
            Bound::Excluded(k) => match cur.seek_ge(k).map_err(E::from)? {
                Some((found, _)) if found.as_ref() == k => cur.next().map_err(E::from)?,
                other => other,
            },
        };
        while let Some((k, v)) = entry {
            if !key_below_end(integer_key, end, end_u64, k.as_ref()).map_err(E::from)? {
                break;
            }
            if let ControlFlow::Break(b) = each(k.as_ref(), v.as_ref())? {
                return Ok(Some(b));
            }
            entry = cur.next().map_err(E::from)?;
        }
    } else {
        let mut entry = match end {
            Bound::Unbounded => cur.last().map_err(E::from)?,
            Bound::Included(k) => match cur.seek_ge(k).map_err(E::from)? {
                Some((found, val)) if found.as_ref() == k => Some((found, val)),
                Some(_) => cur.prev().map_err(E::from)?,
                None => cur.last().map_err(E::from)?,
            },
            Bound::Excluded(k) => match cur.seek_ge(k).map_err(E::from)? {
                Some(_) => cur.prev().map_err(E::from)?,
                None => cur.last().map_err(E::from)?,
            },
        };
        while let Some((k, v)) = entry {
            if !key_above_start(integer_key, start, start_u64, k.as_ref()).map_err(E::from)? {
                break;
            }
            if let ControlFlow::Break(b) = each(k.as_ref(), v.as_ref())? {
                return Ok(Some(b));
            }
            entry = cur.prev().map_err(E::from)?;
        }
    }
    Ok(None)
}

fn collect_keys_in_range<R: KvRead + ?Sized>(
    txn: &R,
    db: SubDbHandle,
    start: Bound<&[u8]>,
    end: Bound<&[u8]>,
) -> Result<Vec<Vec<u8>>, StorageError> {
    let mut keys: Vec<Vec<u8>> = Vec::new();
    let _: Option<()> = txn.scan_with(db, start, end, false, |k, _| {
        keys.push(k.to_vec());
        Ok::<_, StorageError>(ControlFlow::Continue(()))
    })?;
    Ok(keys)
}

/// Write transaction interface with native LIFO nested savepoints and streaming sorted bulk load.
pub trait KvWrite: KvMut + Sized {
    /// Called under the writer lock before creating the first elmdb trees. A store without
    /// elmdb metadata must refuse initialization if another consumer has already used it.
    fn started_non_empty(&mut self) -> Result<bool, StorageError>;

    /// Opens a native nested savepoint and returns its 1-based depth.
    fn begin_savepoint(&mut self) -> Result<u32, StorageError>;
    /// Commits (merges into parent) the top-most savepoint at `depth`.
    fn commit_savepoint(&mut self, depth: u32) -> Result<(), StorageError>;
    /// Aborts (rolls back) the top-most savepoint at `depth`.
    fn abort_savepoint(&mut self, depth: u32) -> Result<(), StorageError>;
    fn savepoint_depth(&self) -> u32;

    /// Runs `f` inside a panic-safe nested savepoint, committing on `Ok` and rolling back to
    /// `depth - 1` on `Err` or unwind.
    fn with_savepoint<R, E, F>(&mut self, f: F) -> Result<R, E>
    where
        E: From<StorageError>,
        F: FnOnce(&mut Self) -> Result<R, E>,
    {
        with_savepoint(self, f)
    }

    /// Returns the exact root snapshot sequence this write transaction reads from when provided
    /// natively by the backend (Hardwood `Tx::reads_from()`), avoiding `seq - 1` arithmetic.
    fn reads_from_seq(&self) -> Option<u64> {
        None
    }

    /// Returns the exact commit sequence this write transaction will receive on commit when
    /// assigned natively by the backend (Hardwood `tx.seq()`), or `None` if not yet upgraded.
    fn commit_seq_override(&self) -> Option<u64> {
        None
    }

    /// Upgrades a lazy read-to-write unit (`hardwood::Db::begin`) to holding the writer lock
    /// before its first mutation. No-op for eager write transactions.
    fn ensure_write_upgraded(&mut self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Returns the sticky poison error if a lazy unit failed to upgrade (e.g. `DATA_REPLACED`
    /// or `WRITE_CONFLICT`), so normal-return commit/exit still surfaces the refusal.
    fn unit_poison_error(&self) -> Option<StorageError> {
        None
    }

    /// Marks this write transaction as a maintenance commit (ignored by external-change wake
    /// notifications on storage backends that support maintenance tagging).
    fn mark_maintains(&mut self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Replaces the entire contents of `db` with a strictly ascending `(key, value)` stream.
    ///
    /// Backends with native streaming B-tree bulk loaders (such as `hardwood`'s `Tx::load()` +
    /// `Tx::plant()`) build pages directly onto disk in O(1) heap with zero per-key journal
    /// buffering; other backends fall back to `truncate` + `put`.
    fn replace_subdb_sorted(
        &mut self,
        db: SubDbHandle,
        entries: &mut dyn Iterator<Item = Result<(Vec<u8>, Vec<u8>), StorageError>>,
    ) -> Result<(), StorageError> {
        self.truncate(db)?;
        for item in entries {
            let (k, v) = item?;
            self.put(db, &k, &v)?;
        }
        Ok(())
    }

    /// Commits the root transaction, returning its commit receipt.
    /// Must fail if any nested savepoint is still open.
    fn commit(self) -> Result<CommitReceipt, StorageError>;
    fn abort(self);
}

/// Storage kernel abstraction implemented by `elmdb-hardwood` (production) and `elmdb-sim` (DST).
pub trait KvStore: Send + Sync {
    type RoTxn<'a>: KvRead
    where
        Self: 'a;
    /// Direct read transaction passed to [`KvStore::with_read`].
    ///
    /// Equals `Self::RoTxn<'a>` on Sim; on `HardwoodKvStore` this executes directly against
    /// a per-thread long-lived `hardwood::Db` snapshot with zero actor-thread channel hops.
    type DirectRoTxn<'a>: KvRead;
    type RwTxn: KvWrite + 'static;

    /// Opens a snapshot for the caller to hold.
    ///
    /// A store may take a snapshot away from a read that lasts too long, and find that out only when the read ends.
    /// What was read of it is then not to be used. [`KvStore::with_read`] answers `SnapshotExpired` in that case, and
    /// dropping this transaction says nothing: use `with_read` for whatever is handed on.
    fn begin_read(&self) -> Result<Self::RoTxn<'_>, StorageError>;

    /// Executes `f` inside a single read snapshot directly on the owner thread without per-call
    /// actor-thread channel hops (on `HardwoodKvStore`, uses an expirable `db.read()` slot so
    /// ordinary reads do not pin free space).
    fn with_read<R, E, F>(&self, f: F) -> Result<R, E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> Result<R, E>;

    /// Executes `f` inside a kept read snapshot (`hardwood::Db::read_kept`) that cannot be
    /// expired by concurrent writers. Reserved for long-running maintenance scans (`dump`,
    /// `visit_primary`, `check`, `backup`) because a kept slot holds back free-space reclamation.
    fn with_read_kept<R, E, F>(&self, f: F) -> Result<R, E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> Result<R, E>,
    {
        self.with_read(f)
    }

    /// Hold across all chunks so a concurrent writable open can distinguish
    /// a live builder from abandoned staging. Shared across competing builders;
    /// their attempt IDs still fence publication. Acquire before opening any
    /// write transaction. Wrappers must forward both lease methods. Only stores
    /// that guarantee a single owner may explicitly return a no-op guard.
    fn staging_lease(&self) -> Result<impl Sized + '_, StorageError>;

    /// Try to exclude new builders while reclaiming staging on open. Skip
    /// cleanup immediately if any builder still holds its shared lease.
    fn try_staging_reclaim(&self) -> Result<Option<impl Sized + '_>, StorageError>;

    /// Begins an eager write transaction.
    fn begin_write(&self) -> Result<Self::RwTxn, StorageError>;

    /// Begins a lazy read-to-write unit (`hardwood::Db::begin`) that upgrades to a write
    /// transaction only on its first mutation. Defaults to [`Self::begin_write`].
    fn begin_lazy_write(&self) -> Result<Self::RwTxn, StorageError> {
        self.begin_write()
    }

    fn sync(&self) -> Result<(), StorageError>;

    /// Waits until the specific commit sequence `seq` is durable on stable storage.
    ///
    /// Backends with native sequence durability (Hardwood) verify `seq` directly instead of
    /// syncing whatever `committed()` currently happens to be, preventing false durability if
    /// crash recovery rolled back `seq` before sync ran.
    fn sync_seq(&self, _seq: u64) -> Result<(), StorageError> {
        self.sync()
    }

    /// Returns the debug lock-hierarchy scope ID for this store instance so higher layers
    /// (`Engine`) bind their L1–L3 locks to the same per-database scope.
    fn lock_scope_id(&self) -> LockScopeId;

    fn last_txnid(&self) -> Result<u64, StorageError>;
    fn map_size(&self) -> usize {
        0
    }
    fn page_size(&self) -> usize;

    /// Whether this snapshot contains any user trees, including empty named trees.
    /// An epoch or sequence number alone cannot establish catalog presence. Propagate
    /// snapshot errors so an expired read can be retried before deciding to initialize.
    fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> Result<bool, StorageError>;

    /// Returns per-commit key-change records published after `after_txnid`, or `Ok(None)` when
    /// this backend does not expose an in-memory change journal or `after_txnid` fell behind the
    /// retained journal window.
    fn journal_changes_since(&self, _after_txnid: u64) -> Result<Option<Vec<JournalCommitChanges>>, StorageError> {
        Ok(None)
    }

    /// Writes a consistent compacted copy of the store into `target_dir` and returns its receipt.
    fn copy_compacted(&self, _target_dir: &std::path::Path) -> Result<CommitReceipt, StorageError> {
        Err(StorageError::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "copy_compacted is not supported by this storage backend",
        )))
    }
}

/// Executes `f` inside a native nested savepoint, committing on `Ok` and aborting on `Err`.
///
/// If `f` panics, the enclosing `RwTxn`'s `Drop` unwinds and aborts all open savepoints safely.
pub fn with_savepoint<W, T, E, F>(txn: &mut W, f: F) -> Result<T, E>
where
    W: KvWrite,
    E: From<StorageError>,
    F: FnOnce(&mut W) -> Result<T, E>,
{
    let depth = txn.begin_savepoint().map_err(E::from)?;
    struct Guard<'a, W: KvWrite> {
        txn: &'a mut W,
        depth: u32,
        armed: bool,
    }
    impl<W: KvWrite> Drop for Guard<'_, W> {
        fn drop(&mut self) {
            if self.armed {
                while self.txn.savepoint_depth() >= self.depth {
                    let d = self.txn.savepoint_depth();
                    if self.txn.abort_savepoint(d).is_err() {
                        break;
                    }
                }
            }
        }
    }
    let mut guard = Guard { txn, depth, armed: true };
    match f(guard.txn) {
        Ok(value) => {
            guard.txn.commit_savepoint(depth).map_err(E::from)?;
            guard.armed = false;
            Ok(value)
        }
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod kv_read_default_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct MemCursor<'a> {
        entries: Vec<(&'a [u8], &'a [u8])>,
        within: Vec<u8>,
        pos: Option<usize>,
        int_key: bool,
    }
    impl<'a> MemCursor<'a> {
        fn go_to(&mut self, pos: Option<usize>) -> Option<KvEntry<'a>> {
            self.pos = pos.filter(|&at| self.entries.get(at).is_some_and(|(k, _)| k.starts_with(&self.within)));
            self.pos.map(|at| (Cow::Borrowed(self.entries[at].0), Cow::Borrowed(self.entries[at].1)))
        }
    }
    fn mem_key_cmp(int_key: bool, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
        if int_key && let (Ok(aa), Ok(bb)) = (<[u8; 8]>::try_from(a), <[u8; 8]>::try_from(b)) {
            return u64::from_ne_bytes(aa).cmp(&u64::from_ne_bytes(bb));
        }
        a.cmp(b)
    }
    impl<'a> KvCursor<'a> for MemCursor<'a> {
        fn first(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
            self.within.clear();
            Ok(self.go_to(Some(0)))
        }
        fn last(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
            self.within.clear();
            Ok(self.go_to(self.entries.len().checked_sub(1)))
        }
        fn seek_ge(&mut self, key: &[u8]) -> Result<Option<KvEntry<'a>>, StorageError> {
            self.seek_within(&[], key)
        }
        fn seek_within(&mut self, prefix: &[u8], from: &[u8]) -> Result<Option<KvEntry<'a>>, StorageError> {
            self.within = prefix.to_vec();
            Ok(self.go_to(Some(self.entries.partition_point(|(k, _)| mem_key_cmp(self.int_key, k, from).is_lt()))))
        }
        fn seek_exact(&mut self, key: &[u8]) -> Result<Option<KvBytes<'a>>, StorageError> {
            self.within.clear();
            let found = self.entries.binary_search_by(|(k, _)| mem_key_cmp(self.int_key, k, key));
            Ok(self.go_to(found.ok()).map(|(_, v)| v))
        }
        fn next(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
            Ok(self.go_to(self.pos.map(|at| at + 1)))
        }
        fn prev(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
            Ok(self.go_to(self.pos.and_then(|at| at.checked_sub(1))))
        }
    }

    struct MemRw {
        map: BTreeMap<Vec<u8>, Vec<u8>>,
        txnid: u64,
        int_key: bool,
        fail_abort: bool,
        sp_depth: u32,
        abort_calls: Arc<AtomicUsize>,
    }

    impl MemRw {
        fn empty() -> Self {
            Self {
                map: BTreeMap::new(),
                txnid: 99,
                int_key: false,
                fail_abort: false,
                sp_depth: 0,
                abort_calls: Arc::new(AtomicUsize::new(0)),
            }
        }
    }

    impl KvRead for MemRw {
        type Cursor<'a> = MemCursor<'a>;
        fn get(&self, _db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
            Ok(self.map.get(key).map(|v| Cow::Borrowed(v.as_slice())))
        }
        fn cursor(&self, _db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
            let mut entries: Vec<(&[u8], &[u8])> = self.map.iter().map(|(k, v)| (k.as_slice(), v.as_slice())).collect();
            let int_key = self.int_key;
            if int_key {
                entries.sort_by(|(a, _), (b, _)| mem_key_cmp(true, a, b));
            }
            Ok(MemCursor { entries, within: Vec::new(), pos: None, int_key })
        }
        fn entries(&self, _db: SubDbHandle) -> Result<u64, StorageError> {
            Ok(self.map.len() as u64)
        }
        fn txnid(&self) -> u64 {
            self.txnid
        }
        fn open_subdb_existing(&self, name: &str, _flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
            if name == "missing" { Ok(None) } else { Ok(Some(SubDbHandle::from_raw(1))) }
        }
        fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
            if db.raw() == 99 {
                return Err(StorageError::InvalidArgument("invalid handle".into()));
            }
            Ok(self.int_key)
        }
    }

    impl KvMut for MemRw {
        fn open_subdb(&mut self, _name: &str, _flags: DbFlags) -> Result<SubDbHandle, StorageError> {
            Ok(SubDbHandle::from_raw(1))
        }
        fn put(&mut self, _db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<(), StorageError> {
            self.map.insert(key.to_vec(), val.to_vec());
            Ok(())
        }
        fn put_no_overwrite(&mut self, _db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<bool, StorageError> {
            if self.map.contains_key(key) {
                return Ok(false);
            }
            self.map.insert(key.to_vec(), val.to_vec());
            Ok(true)
        }
        fn del(&mut self, _db: SubDbHandle, key: &[u8]) -> Result<bool, StorageError> {
            Ok(self.map.remove(key).is_some())
        }
        fn truncate(&mut self, _db: SubDbHandle) -> Result<(), StorageError> {
            self.map.clear();
            Ok(())
        }
    }

    impl KvWrite for MemRw {
        fn started_non_empty(&mut self) -> Result<bool, StorageError> {
            Ok(true) // The fixture always includes the named tree "present".
        }
        fn begin_savepoint(&mut self) -> Result<u32, StorageError> {
            self.sp_depth += 1;
            Ok(self.sp_depth)
        }
        fn commit_savepoint(&mut self, _depth: u32) -> Result<(), StorageError> {
            if self.fail_abort {
                return Err(StorageError::Closed);
            }
            self.sp_depth -= 1;
            Ok(())
        }
        fn abort_savepoint(&mut self, _depth: u32) -> Result<(), StorageError> {
            self.abort_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_abort {
                return Err(StorageError::Closed);
            }
            self.sp_depth -= 1;
            Ok(())
        }
        fn savepoint_depth(&self) -> u32 {
            self.sp_depth
        }
        fn commit(self) -> Result<CommitReceipt, StorageError> {
            Ok(CommitReceipt { txnid: 99 })
        }
        fn abort(self) {}
    }

    struct DefaultMethodStore {
        syncs: AtomicUsize,
        reads: AtomicUsize,
        writes: AtomicUsize,
    }

    impl KvStore for DefaultMethodStore {
        type RoTxn<'a> = MemRw;
        type DirectRoTxn<'a> = MemRw;
        type RwTxn = MemRw;

        fn begin_read(&self) -> Result<MemRw, StorageError> {
            Ok(MemRw::empty())
        }
        fn with_read<R, E: From<StorageError>, F: FnOnce(&MemRw) -> Result<R, E>>(&self, f: F) -> Result<R, E> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            f(&MemRw::empty())
        }
        fn staging_lease(&self) -> Result<impl Sized + '_, StorageError> {
            Ok(())
        }
        fn try_staging_reclaim(&self) -> Result<Option<impl Sized + '_>, StorageError> {
            Ok(Some(()))
        }
        fn begin_write(&self) -> Result<MemRw, StorageError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            Ok(MemRw::empty())
        }
        fn sync(&self) -> Result<(), StorageError> {
            self.syncs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn lock_scope_id(&self) -> LockScopeId {
            LockScopeId::DEFAULT
        }
        fn last_txnid(&self) -> Result<u64, StorageError> {
            Ok(0)
        }
        fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> Result<bool, StorageError> {
            Ok(ro.open_subdb_ro("present", DbFlags::DEFAULT)?.is_some())
        }
        fn page_size(&self) -> usize {
            4096
        }
    }

    #[test]
    fn a_prefix_ends_where_the_next_one_begins() {
        for (prefix, next) in [
            (&b"ab"[..], Some(b"ac".to_vec())),
            (&[0], Some(vec![1])),
            (&[1, 0xfe], Some(vec![1, 0xff])),
            (&[1, 0xff, 0xff], Some(vec![2])),
            (&[0xff, 0xff], None),
            (&[], None),
        ] {
            assert_eq!(next_prefix(prefix), next, "after {prefix:?}");
        }

        let within = |prefix: &[u8], from: &[u8]| range_within(DbFlags::DEFAULT, prefix, from);
        let from = Bound::Included(b"ab7".to_vec());
        assert_eq!(within(b"ab", b"ab7").unwrap(), (from.clone(), Bound::Excluded(b"ac".to_vec())));
        assert_eq!(within(b"", b"ab7").unwrap(), (from, Bound::Unbounded));
        for (prefix, from) in [(&b"ab"[..], &b"a"[..]), (b"ab", b"ac")] {
            assert!(matches!(within(prefix, from), Err(StorageError::InvalidArgument(_))), "{prefix:?} from {from:?}");
        }
        assert!(matches!(range_within(DbFlags::INTEGER_KEY, b"ab", b"ab"), Err(StorageError::InvalidArgument(_))));
    }

    #[test]
    fn a_store_without_its_own_remove_deletes_the_key() {
        let sub = SubDbHandle::from_raw(1);
        let mut rw = MemRw::empty();
        rw.put(sub, b"a", b"1").unwrap();
        rw.put(sub, b"b", b"2").unwrap();
        rw.remove(sub, b"a").unwrap();
        assert!(rw.get(sub, b"a").unwrap().is_none());
        // Unlike `del`, it does not tell whether the key was there.
        rw.remove(sub, b"a").unwrap();
        assert_eq!(rw.get(sub, b"b").unwrap().as_deref(), Some(&b"2"[..]));
    }

    #[test]
    fn kv_trait_defaults_savepoints_and_range_delete_boundaries() {
        let sub = SubDbHandle::from_raw(1);

        // 1. KvRead default methods.
        let base = MemRw::empty();
        assert!(!base.is_read_only());
        assert_eq!(base.open_subdb_ro("present", DbFlags::DEFAULT).unwrap(), Some(SubDbHandle::from_raw(1)));
        assert_eq!(base.open_subdb_ro("missing", DbFlags::DEFAULT).unwrap(), None);
        assert_eq!(base.count_in(sub, Bound::Unbounded, Bound::Unbounded).unwrap(), None);
        assert_eq!(base.rank(sub, b"a").unwrap(), None);
        assert!(base.select(sub, 0).unwrap().is_none());
        assert_eq!(base.scan_range_bounded(sub, Bound::Unbounded, Bound::Unbounded, false, 10).unwrap(), None);
        assert!(base.reads_from_seq().is_none());
        assert!(base.commit_seq_override().is_none());
        assert!(base.unit_poison_error().is_none());

        // 2. Default `KvStore` delegations (`with_read_kept`, `begin_lazy_write`, `sync_seq`, `map_size`, `copy_compacted`).
        let store =
            DefaultMethodStore { syncs: AtomicUsize::new(0), reads: AtomicUsize::new(0), writes: AtomicUsize::new(0) };
        assert_eq!(store.map_size(), 0);
        assert!(store.has_user_trees(&MemRw { txnid: 0, ..MemRw::empty() }).unwrap());
        assert_eq!(store.journal_changes_since(0).unwrap(), None);
        store.with_read_kept::<(), StorageError, _>(|_| Ok(())).unwrap();
        assert_eq!(store.reads.load(Ordering::SeqCst), 1);
        let lazy = store.begin_lazy_write().unwrap();
        lazy.abort();
        assert_eq!(store.writes.load(Ordering::SeqCst), 1);
        store.sync_seq(42).unwrap();
        assert_eq!(store.syncs.load(Ordering::SeqCst), 1);
        assert!(matches!(store.copy_compacted(std::path::Path::new("/tmp")), Err(StorageError::Io(_))));

        // 3. `collect_keys_in_range`, `KvMut::delete_range`, `KvMut::drop_subdb`, `KvWrite::replace_subdb_sorted`.
        let mut rw = MemRw {
            map: BTreeMap::from([
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2".to_vec()),
                (b"c".to_vec(), b"3".to_vec()),
                (b"d".to_vec(), b"4".to_vec()),
                (b"e".to_vec(), b"5".to_vec()),
            ]),
            ..MemRw::empty()
        };
        assert_eq!(
            collect_keys_in_range(&rw, sub, Bound::Excluded(&b"a"[..]), Bound::Included(&b"c"[..])).unwrap(),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(
            collect_keys_in_range(&rw, sub, Bound::Excluded(&b"aa"[..]), Bound::Excluded(&b"d"[..])).unwrap(),
            vec![b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(rw.delete_range(sub, Bound::Included(&b"b"[..]), Bound::Excluded(&b"d"[..])).unwrap(), 2);
        assert_eq!(rw.map.len(), 3);

        // Default `KvWrite::replace_subdb_sorted` truncates and loads sorted stream.
        let mut iter = [Ok((b"k1".to_vec(), b"v1".to_vec())), Ok((b"k2".to_vec(), b"v2".to_vec()))].into_iter();
        rw.replace_subdb_sorted(sub, &mut iter).unwrap();
        assert_eq!(rw.map.len(), 2);
        assert!(rw.drop_subdb("idx/1/0").unwrap());
        assert!(rw.map.is_empty());
        assert!(!rw.drop_subdb("missing").unwrap());

        // Integer-key validation & range bounds.
        rw.int_key = true;
        rw.map.insert(1u64.to_ne_bytes().to_vec(), b"one".to_vec());
        rw.map.insert(2u64.to_ne_bytes().to_vec(), b"two".to_vec());
        assert!(matches!(
            collect_keys_in_range(&rw, sub, Bound::Included(&b"short"[..]), Bound::Unbounded),
            Err(StorageError::BadValSize { len: 5 })
        ));
        assert!(matches!(
            collect_keys_in_range(&rw, sub, Bound::Unbounded, Bound::Included(&b"short"[..])),
            Err(StorageError::BadValSize { len: 5 })
        ));
        assert!(matches!(
            collect_keys_in_range(&rw, sub, Bound::Unbounded, Bound::Excluded(&b"short"[..])),
            Err(StorageError::BadValSize { len: 5 })
        ));
        assert_eq!(
            collect_keys_in_range(
                &rw,
                sub,
                Bound::Included(&1u64.to_ne_bytes()[..]),
                Bound::Included(&2u64.to_ne_bytes()[..]),
            )
            .unwrap()
            .len(),
            2
        );
        assert_eq!(
            collect_keys_in_range(
                &rw,
                sub,
                Bound::Included(&1u64.to_ne_bytes()[..]),
                Bound::Excluded(&2u64.to_ne_bytes()[..]),
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(collect_keys_in_range(&rw, sub, Bound::Unbounded, Bound::Unbounded).unwrap().len(), 2);
        rw.map.insert(b"bad".to_vec(), b"x".to_vec());
        assert!(matches!(
            collect_keys_in_range(&rw, sub, Bound::Unbounded, Bound::Included(&2u64.to_ne_bytes()[..])),
            Err(StorageError::Corrupted(_))
        ));

        // 4. `with_savepoint`: Ok commits, Err aborts, and abort_savepoint error breaks instead of spinning.
        let mut sp = MemRw::empty();
        assert_eq!(sp.with_savepoint(|_| Ok::<_, StorageError>(7)).unwrap(), 7);
        assert_eq!(with_savepoint(&mut sp, |_| Ok::<_, StorageError>(8)).unwrap(), 8);
        assert_eq!(sp.savepoint_depth(), 0);
        assert!(
            with_savepoint(&mut sp, |_| Err::<(), StorageError>(StorageError::InvalidArgument("abort".into())))
                .is_err()
        );
        assert_eq!(sp.savepoint_depth(), 0);
        assert_eq!(sp.abort_calls.load(Ordering::SeqCst), 1);

        sp.fail_abort = true;
        assert!(with_savepoint(&mut sp, |_| Err::<(), StorageError>(StorageError::Closed)).is_err());
        assert_eq!(sp.abort_calls.load(Ordering::SeqCst), 2, "must break immediately when abort_savepoint errs");

        // 5. Default `get_with`, `get_many_with` (byte + integer_key + duplicates + out-of-order), and `scan_with` (fwd + rev + break + inverted).
        let mut mr = MemRw {
            map: BTreeMap::from([
                (b"a".to_vec(), b"1".to_vec()),
                (b"c".to_vec(), b"3".to_vec()),
                (b"e".to_vec(), b"5".to_vec()),
            ]),
            ..MemRw::empty()
        };
        assert_eq!(mr.get_with::<_, StorageError>(sub, b"c", |v| Ok(v.to_vec())).unwrap(), Some(b"3".to_vec()));
        assert_eq!(mr.get_with::<_, StorageError>(sub, b"missing", |v| Ok(v.to_vec())).unwrap(), None);

        let mut got = Vec::new();
        mr.get_many_with::<_, StorageError>(sub, &[&b"a"[..], &b"b"[..], &b"c"[..], &b"c"[..]], |i, v| {
            got.push((i, v.map(<[u8]>::to_vec)));
            Ok(())
        })
        .unwrap();
        assert_eq!(got, vec![(0, Some(b"1".to_vec())), (1, None), (2, Some(b"3".to_vec())), (3, Some(b"3".to_vec())),]);
        let mut called = 0usize;
        assert!(matches!(
            mr.get_many_with::<_, StorageError>(sub, &[&b"c"[..], &b"a"[..]], |_, _| {
                called += 1;
                Ok(())
            }),
            Err(StorageError::InvalidArgument(_))
        ));
        assert_eq!(called, 0, "out-of-order get_many_with must reject before calling closure");

        // Forward and reverse `scan_with` with inclusive/exclusive/unbounded/inverted bounds & early Break.
        let collect_scan = |txn: &MemRw, lo: Bound<&[u8]>, hi: Bound<&[u8]>, rev: bool| -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            let _: Option<()> = txn
                .scan_with(sub, lo, hi, rev, |k, v| {
                    out.push((k.to_vec(), v.to_vec()));
                    Ok::<_, StorageError>(ControlFlow::Continue(()))
                })
                .unwrap();
            out
        };
        assert_eq!(
            collect_scan(&mr, Bound::Unbounded, Bound::Unbounded, true),
            vec![(b"e".to_vec(), b"5".to_vec()), (b"c".to_vec(), b"3".to_vec()), (b"a".to_vec(), b"1".to_vec()),]
        );
        assert_eq!(
            collect_scan(&mr, Bound::Excluded(&b"a"[..]), Bound::Included(&b"c"[..]), true),
            vec![(b"c".to_vec(), b"3".to_vec())]
        );
        assert_eq!(
            collect_scan(&mr, Bound::Included(&b"a"[..]), Bound::Included(&b"d"[..]), true),
            vec![(b"c".to_vec(), b"3".to_vec()), (b"a".to_vec(), b"1".to_vec())]
        );
        assert_eq!(
            collect_scan(&mr, Bound::Included(&b"a"[..]), Bound::Included(&b"z"[..]), true),
            vec![(b"e".to_vec(), b"5".to_vec()), (b"c".to_vec(), b"3".to_vec()), (b"a".to_vec(), b"1".to_vec())]
        );
        assert_eq!(
            collect_scan(&mr, Bound::Included(&b"c"[..]), Bound::Excluded(&b"z"[..]), true),
            vec![(b"e".to_vec(), b"5".to_vec()), (b"c".to_vec(), b"3".to_vec())]
        );
        assert_eq!(
            collect_scan(&mr, Bound::Included(&b"a"[..]), Bound::Excluded(&b"e"[..]), true),
            vec![(b"c".to_vec(), b"3".to_vec()), (b"a".to_vec(), b"1".to_vec())]
        );
        // Inverted range yields empty in both directions.
        assert!(collect_scan(&mr, Bound::Included(&b"d"[..]), Bound::Included(&b"b"[..]), false).is_empty());
        assert!(collect_scan(&mr, Bound::Included(&b"d"[..]), Bound::Included(&b"b"[..]), true).is_empty());

        let broke = mr
            .scan_with(sub, Bound::Unbounded, Bound::Unbounded, false, |k, _| {
                if k == b"c" {
                    Ok::<_, StorageError>(ControlFlow::Break(42usize))
                } else {
                    Ok(ControlFlow::Continue(()))
                }
            })
            .unwrap();
        assert_eq!(broke, Some(42));
        let broke_rev = mr
            .scan_with(sub, Bound::Unbounded, Bound::Unbounded, true, |k, _| {
                if k == b"c" {
                    Ok::<_, StorageError>(ControlFlow::Break(99usize))
                } else {
                    Ok(ControlFlow::Continue(()))
                }
            })
            .unwrap();
        assert_eq!(broke_rev, Some(99));

        // Integer-key `get_many_with` and reverse `scan_with` (where 0x0100 > 0x00ff numerically even though LE byte [0x00, 0x01] < [0xff, 0x00]).
        mr.map.clear();
        mr.int_key = true;
        let k_lo = 255u64.to_ne_bytes();
        let k_hi = 256u64.to_ne_bytes();
        let k_top = 512u64.to_ne_bytes();
        mr.map.insert(k_lo.to_vec(), b"255".to_vec());
        mr.map.insert(k_hi.to_vec(), b"256".to_vec());
        mr.map.insert(k_top.to_vec(), b"512".to_vec());
        let mut igot = Vec::new();
        mr.get_many_with::<_, StorageError>(sub, &[k_lo, k_lo, k_hi], |i, v| {
            igot.push((i, v.unwrap().to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(igot, vec![(0, b"255".to_vec()), (1, b"255".to_vec()), (2, b"256".to_vec())]);
        assert!(matches!(
            mr.get_many_with::<_, StorageError>(sub, &[k_hi, k_lo], |_, _| Ok(())),
            Err(StorageError::InvalidArgument(_))
        ));
        assert!(matches!(
            mr.get_many_with::<_, StorageError>(sub, &[&b"short"[..]], |_, _| Ok(())),
            Err(StorageError::BadValSize { len: 5 })
        ));
        assert_eq!(
            collect_scan(&mr, Bound::Included(&k_lo[..]), Bound::Included(&k_hi[..]), true),
            vec![(k_hi.to_vec(), b"256".to_vec()), (k_lo.to_vec(), b"255".to_vec())]
        );
        assert_eq!(
            collect_scan(&mr, Bound::Excluded(&k_lo[..]), Bound::Excluded(&k_top[..]), false),
            vec![(k_hi.to_vec(), b"256".to_vec())]
        );
        assert_eq!(
            collect_scan(&mr, Bound::Excluded(&k_lo[..]), Bound::Excluded(&k_top[..]), true),
            vec![(k_hi.to_vec(), b"256".to_vec())]
        );
        assert_eq!(
            collect_scan(&mr, Bound::Excluded(&k_lo[..]), Bound::Excluded(&k_hi[..]), true),
            Vec::<(Vec<u8>, Vec<u8>)>::new()
        );
        mr.map.insert(b"bad".to_vec(), b"x".to_vec());
        assert!(matches!(
            mr.scan_with::<(), StorageError>(sub, Bound::Included(&k_lo[..]), Bound::Unbounded, true, |_, _| {
                Ok(ControlFlow::Continue(()))
            }),
            Err(StorageError::Corrupted(_))
        ));
    }

    #[test]
    fn unit_phase_accessors_cover_reading_and_writing_transitions() {
        let reading = UnitPhase::Reading { read_seq: 42 };
        assert_eq!(reading.reads_from(), 42);
        assert_eq!(reading.pending_commit_seq(), None);
        assert_eq!(reading.effective_seq(), 42);

        let writing = UnitPhase::Writing { reads_from: 50, commit_seq: 51 };
        assert_eq!(writing.reads_from(), 50);
        assert_eq!(writing.pending_commit_seq(), Some(51));
        assert_eq!(writing.effective_seq(), 51);
    }

    #[test]
    fn scan_bounded_with_covers_zero_limit_invalid_handle_limit_exhausted_and_break() {
        let mut mr = MemRw::empty();
        mr.map.insert(b"a".to_vec(), b"1".to_vec());
        mr.map.insert(b"b".to_vec(), b"2".to_vec());
        mr.map.insert(b"c".to_vec(), b"3".to_vec());
        let sub = SubDbHandle::from_raw(1);

        // `limit == 0` validates `db` handle via `is_integer_key` and returns `ReachedLimit` without calling closure.
        assert!(matches!(
            mr.scan_bounded_with::<(), StorageError>(
                SubDbHandle::from_raw(99),
                Bound::Unbounded,
                Bound::Unbounded,
                false,
                0,
                |_, _| {
                    panic!("closure must not run on invalid handle");
                }
            ),
            Err(StorageError::InvalidArgument(_))
        ));
        assert_eq!(
            mr.scan_bounded_with::<(), StorageError>(sub, Bound::Unbounded, Bound::Unbounded, false, 0, |_, _| {
                panic!("closure must not run when limit == 0");
            })
            .unwrap(),
            BoundedScanStop::ReachedLimit
        );

        let mut got = Vec::new();
        let stop_lim = mr
            .scan_bounded_with::<(), StorageError>(sub, Bound::Unbounded, Bound::Unbounded, false, 2, |k, v| {
                got.push((k.to_vec(), v.to_vec()));
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        assert_eq!(stop_lim, BoundedScanStop::ReachedLimit);
        assert_eq!(got, vec![(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), b"2".to_vec())]);

        let mut got_all = Vec::new();
        let stop_exh = mr
            .scan_bounded_with::<(), StorageError>(sub, Bound::Unbounded, Bound::Unbounded, true, 5, |k, _| {
                got_all.push(k.to_vec());
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        assert_eq!(stop_exh, BoundedScanStop::Exhausted(3));
        assert_eq!(got_all, vec![b"c".to_vec(), b"b".to_vec(), b"a".to_vec()]);

        let stop_brk = mr
            .scan_bounded_with::<Vec<u8>, StorageError>(sub, Bound::Unbounded, Bound::Unbounded, false, 3, |k, v| {
                if k == b"b" { Ok(ControlFlow::Break(v.to_vec())) } else { Ok(ControlFlow::Continue(())) }
            })
            .unwrap();
        assert_eq!(stop_brk, BoundedScanStop::Break(b"2".to_vec()));
    }
}
