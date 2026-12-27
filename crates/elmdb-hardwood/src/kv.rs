//! `elmdb_storage::{KvRead, KvMut, KvCursor}` adapter over `hardwood::Snap` and `hardwood::Tx`.
//!
//! Enables `elmdb-engine`, `elmdb-projections`, `elmdb-vec`, and `elmdb-query` to execute
//! directly against `HardwoodStore`, with
//! transparent `DbFlags::INTEGER_KEY` numeric ordering (`ne <-> be`), O(log N) `Snap::count_in`,
//! native `Tx::delete_range`, RAII transactional `SubDbRegistry` rollback, and adaptive-prefetch
//! bidirectional cursors.

use std::borrow::Cow;
use std::cell::{RefCell, RefMut};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::{Bound, ControlFlow};

use elmdb_storage::locks::sync::{Arc, RwLock};
use elmdb_storage::{
    DbFlags, KeyRange, KvBytes, KvCursor, KvEntry, KvMut, KvRead, StorageError, SubDbHandle, USED_IN_ITS_OWN_CALLBACK,
    range_within,
};
use hardwood::{Commit, Row, Seq, Snap};

use crate::cursors::{DumpCursorEntry, StoredCursorValue, list_cursors_for_dump_snap, read_cursor_snap};
use crate::error::HardwoodError;
use crate::feed::{ChangedEntities, ChangedPosition, changed_since_snap};
use crate::layout::{PRIMARY_TREES, seq_to_u64, validate_tree_name};
use crate::replace::{register_dynamic_trees_tx, unregister_dynamic_trees_tx};
use crate::store::HardwoodStore;
use crate::tx::Tx;

/// Initial prefetch on `seek_ge` / direction reversal (minimizes wasted rows on single-step seeks
/// such as `ValueIndexChunkCursor::advance_main_key` and `seek_ge` + `prev()`).
const CURSOR_INITIAL_PREFETCH: usize = 2;
/// Initial prefetch on explicit full-scan entrypoints (`first()` / `last()`).
const CURSOR_SCAN_START_PREFETCH: usize = 16;
/// Maximum prefetch chunk size reached via geometric ramp (`2 -> 8 -> 32 -> 64`) on sequential scans.
const CURSOR_MAX_PREFETCH: usize = 64;
/// A cursor reads no more rows ahead once it holds this much. The last row may exceed it.
const CURSOR_PREFETCH_BYTES: usize = 1 << 20;

#[derive(Debug, Clone)]
pub(crate) struct SubDbEntry {
    pub(crate) tree: Arc<Vec<u8>>,
    pub(crate) flags: DbFlags,
    /// A commit dropped the tree. Older snapshots still have it, and no write may.
    dropped: bool,
}

impl SubDbEntry {
    fn new(name: &str, flags: DbFlags) -> Self {
        Self { tree: Arc::new(name.as_bytes().to_vec()), flags, dropped: false }
    }
}

/// Append-only committed `(name <-> SubDbHandle, DbFlags)` table for a `HardwoodStore` handle.
///
/// Handle IDs are allocated strictly monotonically and NEVER recycled, and uncommitted write
/// allocations live exclusively in a per-write [`WriteSubDbOverlay`] until root commit. As a
/// result, an aborted write or rolled-back savepoint can NEVER destroy or alias a committed
/// `SubDbHandle` held by a concurrent zero-hop reader or cached in `SnapshotMetaCache`.
///
/// On replacement (`reset_on_replacement`), existing mappings are cleared while preserving
/// `next_id`, so pre-reset handles fail closed with `StorageError::InvalidSubDb` and post-reset
/// handles can never collide with them.
#[derive(Debug, Default)]
pub struct SubDbRegistry {
    by_name: HashMap<String, SubDbHandle>,
    entries: HashMap<u32, SubDbEntry>,
    next_id: u32,
    generation: u64,
}

impl SubDbRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Current replacement generation of this registry.
    #[must_use]
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Clears committed handle mappings after a replacement / clear / reset / adopt while
    /// preserving monotonic `next_id` and bumping `generation`, so stale pre-reset `SubDbHandle`s
    /// fail closed with `StorageError::InvalidSubDb` and in-flight pre-reset overlays cannot merge.
    pub(crate) fn reset_on_replacement(&mut self) {
        self.by_name.clear();
        self.entries.clear();
        self.generation = self.generation.wrapping_add(1);
    }

    /// Allocates a fresh, never-recycled `SubDbHandle` ID for an uncommitted write overlay.
    pub(crate) fn alloc_handle(&mut self) -> Result<SubDbHandle, StorageError> {
        let raw = self.next_id;
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| StorageError::InvalidState("sub-DB registry exceeded u32::MAX entries".to_owned()))?;
        Ok(SubDbHandle::from_raw(raw))
    }

    /// Validates `name` and checks flag consistency against any already-committed handle without
    /// mutating the registry.
    pub(crate) fn check_flags(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        validate_tree_name(name.as_bytes()).map_err(StorageError::from)?;
        let Some(&handle) = self.by_name.get(name) else {
            return Ok(None);
        };
        let Some(entry) = self.entries.get(&handle.raw()) else {
            return Ok(None);
        };
        if entry.flags != flags {
            return Err(StorageError::InvalidState(format!(
                "sub-DB '{name}' reopened with mismatched integer_key flag (existing={}, requested={})",
                entry.flags.integer_key, flags.integer_key
            )));
        }
        Ok(Some(handle))
    }

    /// Registers committed `name` with `flags` or returns its existing handle (failing on mismatched flags).
    pub fn register(&mut self, name: &str, flags: DbFlags) -> Result<SubDbHandle, StorageError> {
        if let Some(existing) = self.check_flags(name, flags)? {
            return Ok(existing);
        }
        let handle = self.alloc_handle()?;
        self.entries.insert(handle.raw(), SubDbEntry::new(name, flags));
        self.by_name.insert(name.to_owned(), handle);
        Ok(handle)
    }

    /// Commits a write transaction's [`WriteSubDbOverlay`] entries into the shared registry if
    /// its replacement `generation` still matches the registry.
    pub(crate) fn commit_overlay(&mut self, overlay: WriteSubDbOverlay) {
        if let Some(overlay_gen) = overlay.generation
            && overlay_gen != self.generation
        {
            return;
        }
        for change in overlay.changes {
            match change {
                SubDbChange::Added(handle, name, entry) => {
                    self.entries.insert(handle.raw(), entry);
                    self.by_name.entry(name).or_insert(handle);
                }
                SubDbChange::Dropped(name) => {
                    self.by_name.remove(&name);
                    for entry in self.entries.values_mut().filter(|entry| *entry.tree == name.as_bytes()) {
                        entry.dropped = true;
                    }
                }
            }
        }
    }

    /// Resolves `handle` to `(Arc<[u8]>, flags)` so callers can drop the registry read lock
    /// immediately before invoking `hardwood` disk I/O or `fsync`.
    pub(crate) fn resolve_arc(&self, handle: SubDbHandle) -> Result<(Arc<Vec<u8>>, DbFlags), StorageError> {
        let entry = self.entries.get(&handle.raw()).ok_or(StorageError::InvalidSubDb { handle: handle.raw() })?;
        Ok((Arc::clone(&entry.tree), entry.flags))
    }

    /// [`Self::resolve_arc`] for a write, which sees the newest snapshot.
    pub(crate) fn resolve_for_write(&self, handle: SubDbHandle) -> Result<(Arc<Vec<u8>>, DbFlags), StorageError> {
        if self.entries.get(&handle.raw()).is_some_and(|entry| entry.dropped) {
            return Err(StorageError::InvalidSubDb { handle: handle.raw() });
        }
        self.resolve_arc(handle)
    }

    /// Resolves `handle` to owned `(tree_name, flags)`.
    pub(crate) fn resolve(&self, handle: SubDbHandle) -> Result<(Vec<u8>, DbFlags), StorageError> {
        let (tree, flags) = self.resolve_arc(handle)?;
        Ok((tree.to_vec(), flags))
    }
}

/// Write-transaction-private overlay for uncommitted `open_subdb` registrations and dropped trees.
///
/// Savepoint and transaction rollbacks truncate ONLY this overlay — never the shared
/// [`SubDbRegistry`] — eliminating concurrent-reader handle invalidation and slot aliasing.
#[derive(Debug, Default, Clone)]
pub(crate) struct WriteSubDbOverlay {
    generation: Option<u64>,
    changes: Vec<SubDbChange>,
    /// What `changes` come to.
    names: OverlayNames,
}

#[derive(Debug, Clone)]
enum SubDbChange {
    Added(SubDbHandle, String, SubDbEntry),
    Dropped(String),
}

#[derive(Debug, Default, Clone)]
struct OverlayNames {
    by_name: HashMap<String, SubDbHandle>,
    by_handle: HashMap<u32, SubDbEntry>,
    /// Trees that were dropped. The handles that were committed for them are no longer good here.
    dropped: HashSet<Vec<u8>>,
}

impl OverlayNames {
    fn apply(&mut self, change: &SubDbChange) {
        match change {
            SubDbChange::Added(handle, name, entry) => {
                self.by_handle.insert(handle.raw(), entry.clone());
                self.by_name.insert(name.clone(), *handle);
            }
            SubDbChange::Dropped(name) => {
                self.by_name.remove(name);
                self.by_handle.retain(|_, entry| *entry.tree != name.as_bytes());
                self.dropped.insert(name.as_bytes().to_vec());
            }
        }
    }
}

impl WriteSubDbOverlay {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn checkpoint(&self) -> usize {
        self.changes.len()
    }

    pub(crate) fn rollback_to(&mut self, mark: usize) {
        if mark >= self.changes.len() {
            return;
        }
        self.changes.truncate(mark);
        self.names = OverlayNames::default();
        for change in &self.changes {
            self.names.apply(change);
        }
    }

    fn push(&mut self, change: SubDbChange) {
        self.names.apply(&change);
        self.changes.push(change);
    }

    /// Records that this write dropped the tree `name`. Only opening it again gives a handle that can be used.
    pub(crate) fn drop_tree(&mut self, name: &str) {
        self.push(SubDbChange::Dropped(name.to_owned()));
    }

    /// The handle of `name` if this write or an earlier commit has one, which must have been opened with `flags`.
    pub(crate) fn find(
        &self,
        registry: &RwLock<SubDbRegistry>,
        name: &str,
        flags: DbFlags,
    ) -> Result<Option<SubDbHandle>, StorageError> {
        validate_tree_name(name.as_bytes()).map_err(StorageError::from)?;
        let Some(&handle) = self.names.by_name.get(name) else {
            if self.names.dropped.contains(name.as_bytes()) {
                return Ok(None);
            }
            return registry.read().unwrap_or_else(|e| e.into_inner()).check_flags(name, flags);
        };
        let Some(entry) = self.names.by_handle.get(&handle.raw()) else {
            return Ok(None);
        };
        if entry.flags != flags {
            return Err(StorageError::InvalidState(format!(
                "sub-DB '{name}' reopened with mismatched integer_key flag (existing={}, requested={})",
                entry.flags.integer_key, flags.integer_key
            )));
        }
        Ok(Some(handle))
    }

    pub(crate) fn resolve_arc_with_registry(
        &self,
        registry: &RwLock<SubDbRegistry>,
        handle: SubDbHandle,
    ) -> Result<(Arc<Vec<u8>>, DbFlags), StorageError> {
        if let Some(entry) = self.names.by_handle.get(&handle.raw()) {
            return Ok((Arc::clone(&entry.tree), entry.flags));
        }
        let (tree, flags) = registry.read().unwrap_or_else(|e| e.into_inner()).resolve_for_write(handle)?;
        if self.names.dropped.contains(&*tree) {
            return Err(StorageError::InvalidSubDb { handle: handle.raw() });
        }
        Ok((tree, flags))
    }

    pub(crate) fn insert_or_get(
        &mut self,
        registry: &RwLock<SubDbRegistry>,
        name: &str,
        flags: DbFlags,
    ) -> Result<SubDbHandle, StorageError> {
        if let Some(known) = self.find(registry, name, flags)? {
            return Ok(known);
        }
        let (handle, reg_gen) = {
            let mut reg = registry.write().unwrap_or_else(|e| e.into_inner());
            if !self.names.dropped.contains(name.as_bytes())
                && let Some(committed) = reg.check_flags(name, flags)?
            {
                return Ok(committed);
            }
            (reg.alloc_handle()?, reg.generation())
        };
        if self.generation.is_none() {
            self.generation = Some(reg_gen);
        }
        self.push(SubDbChange::Added(handle, name.to_owned(), SubDbEntry::new(name, flags)));
        Ok(handle)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

#[inline]
pub(crate) fn encode_int_key_be(key: &[u8]) -> Result<[u8; 8], StorageError> {
    let arr: [u8; 8] = key.try_into().map_err(|_| StorageError::BadValSize { len: key.len() })?;
    Ok(u64::from_ne_bytes(arr).to_be_bytes())
}

pub(crate) fn encode_key<'a>(flags: DbFlags, key: &'a [u8]) -> Result<Cow<'a, [u8]>, StorageError> {
    if !flags.integer_key {
        return Ok(Cow::Borrowed(key));
    }
    Ok(Cow::Owned(encode_int_key_be(key)?.to_vec()))
}

/// The longest key a put takes, 960 KiB. An empty one is refused too. The journal holds a key, its tree's name and a value that lies in a page in
/// one record of 1 MiB. Hardwood takes a longer key and then refuses the whole commit.
pub const MAX_KEY_BYTES: usize = 960 << 10;

/// [`encode_key`] for a key to be put.
pub(crate) fn encode_put_key<'a>(flags: DbFlags, key: &'a [u8]) -> Result<Cow<'a, [u8]>, StorageError> {
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return Err(StorageError::BadValSize { len: key.len() });
    }
    encode_key(flags, key)
}

fn decode_key(flags: DbFlags, key: Vec<u8>) -> Result<Vec<u8>, StorageError> {
    if !flags.integer_key {
        return Ok(key);
    }
    let arr: [u8; 8] = key
        .as_slice()
        .try_into()
        .map_err(|_| StorageError::Corrupted(format!("corrupt INTEGER_KEY length {} in hardwood tree", key.len())))?;
    let val = u64::from_be_bytes(arr);
    Ok(val.to_ne_bytes().to_vec())
}

fn encode_bound(flags: DbFlags, bound: Bound<&[u8]>) -> Result<Bound<Vec<u8>>, StorageError> {
    Ok(match bound {
        Bound::Unbounded => Bound::Unbounded,
        Bound::Included(k) => Bound::Included(encode_key(flags, k)?.into_owned()),
        Bound::Excluded(k) => Bound::Excluded(encode_key(flags, k)?.into_owned()),
    })
}

#[derive(Debug, Clone)]
enum CursorPos {
    Unpositioned,
    Positioned(Vec<u8>),
    Bof,
    Eof,
}

pub(crate) mod sealed {
    use std::ops::Bound;

    use elmdb_storage::StorageError;
    use hardwood::Row;

    pub trait HardwoodAccess {
        fn hw_get(&self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, StorageError>;
        /// Reads ahead for a cursor, as [`super::read_ahead`] does.
        fn hw_scan(
            &self,
            tree: &[u8],
            range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
            reverse: bool,
            limit: usize,
        ) -> Result<Vec<Row>, StorageError>;
    }
}

pub(crate) use sealed::HardwoodAccess;

/// Takes at most `limit` rows from `scan`, and fewer if they are large ([`CURSOR_PREFETCH_BYTES`]), but at least one if
/// there is any.
pub(crate) fn read_ahead(
    limit: usize,
    scan: impl FnOnce(ScanWithVisitor<'_>) -> Result<(), hardwood::Error>,
) -> Result<Vec<Row>, StorageError> {
    let (mut rows, mut bytes) = (Vec::new(), 0);
    scan(&mut |key, value| {
        bytes += key.len() + value.len();
        rows.push((key.to_vec(), value.to_vec()));
        if rows.len() >= limit || bytes >= CURSOR_PREFETCH_BYTES {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .map_err(|e| StorageError::from(HardwoodError::from(e)))?;
    crate::op_counts::record_hw_scan(rows.len());
    Ok(rows)
}

const WHOLE_TREE: KeyRange = (Bound::Unbounded, Bound::Unbounded);

/// Adaptive-prefetch bidirectional `KvCursor` backed by `HardwoodSnapTxn` or `HardwoodWriteTxn`.
///
/// - Starts `seek_ge` with a 2-row prefetch and ramps geometrically (`2 -> 8 -> 32 -> 64`) on
///   consecutive same-direction steps, avoiding 64x–128x read amplification on single-step seeks
///   and `seek_ge` + `prev()` reverse probes while preserving full-scan throughput.
/// - Releases the internal `RefCell` borrow between every call so callers can hold multiple live
///   cursors and invoke `txn.get(...)` freely inside cursor loops.
pub struct HardwoodCursor<'a, A> {
    access: &'a A,
    tree: Arc<Vec<u8>>,
    flags: DbFlags,
    /// The keys it stays among. All of the tree's, but after a `seek_within`
    within: KeyRange,
    pos: CursorPos,
    fwd_buf: VecDeque<Row>,
    rev_buf: VecDeque<Row>,
    fwd_prefetch: usize,
    rev_prefetch: usize,
}

#[allow(private_bounds)]
impl<'a, A: HardwoodAccess> HardwoodCursor<'a, A> {
    pub(crate) fn new(access: &'a A, tree: Arc<Vec<u8>>, flags: DbFlags) -> Self {
        Self {
            access,
            tree,
            flags,
            within: WHOLE_TREE,
            pos: CursorPos::Unpositioned,
            fwd_buf: VecDeque::new(),
            rev_buf: VecDeque::new(),
            fwd_prefetch: CURSOR_INITIAL_PREFETCH,
            rev_prefetch: CURSOR_INITIAL_PREFETCH,
        }
    }

    fn clear_bufs(&mut self) {
        self.fwd_buf.clear();
        self.rev_buf.clear();
    }

    fn first_within(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
        self.clear_bufs();
        self.fwd_prefetch = CURSOR_MAX_PREFETCH;
        self.rev_prefetch = CURSOR_INITIAL_PREFETCH;
        let rows = self.access.hw_scan(&self.tree, &self.within, false, CURSOR_SCAN_START_PREFETCH)?;
        self.go_to_first_of(rows)
    }

    fn last_within(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
        self.clear_bufs();
        self.rev_prefetch = CURSOR_MAX_PREFETCH;
        self.fwd_prefetch = CURSOR_INITIAL_PREFETCH;
        let rows = self.access.hw_scan(&self.tree, &self.within, true, CURSOR_SCAN_START_PREFETCH)?;
        self.rev_buf = rows.into();
        match self.rev_buf.pop_front() {
            Some(row) => Ok(Some(self.finish_row(row)?)),
            None => {
                self.pos = CursorPos::Bof;
                Ok(None)
            }
        }
    }

    fn go_to_first_of(&mut self, rows: Vec<Row>) -> Result<Option<KvEntry<'a>>, StorageError> {
        self.fwd_buf = rows.into();
        match self.fwd_buf.pop_front() {
            Some(row) => Ok(Some(self.finish_row(row)?)),
            None => {
                self.pos = CursorPos::Eof;
                Ok(None)
            }
        }
    }

    fn finish_row(&mut self, (raw_k, v): Row) -> Result<KvEntry<'a>, StorageError> {
        let user_k = decode_key(self.flags, raw_k.clone())?;
        self.pos = CursorPos::Positioned(raw_k);
        Ok((Cow::Owned(user_k), Cow::Owned(v)))
    }
}

#[allow(private_bounds)]
impl<'a, A: HardwoodAccess> KvCursor<'a> for HardwoodCursor<'a, A> {
    fn first(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
        self.within = WHOLE_TREE;
        self.first_within()
    }

    fn last(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
        self.within = WHOLE_TREE;
        self.last_within()
    }

    fn seek_ge(&mut self, key: &[u8]) -> Result<Option<KvEntry<'a>>, StorageError> {
        // Validate key length BEFORE mutating cursor buffers so invalid keys leave cursor untouched.
        let enc = encode_key(self.flags, key)?.into_owned();
        self.clear_bufs();
        self.fwd_prefetch = CURSOR_INITIAL_PREFETCH * 4;
        self.rev_prefetch = CURSOR_INITIAL_PREFETCH;
        let range = (Bound::Included(enc), Bound::Unbounded);
        let rows = self.access.hw_scan(&self.tree, &range, false, CURSOR_INITIAL_PREFETCH)?;
        self.within = WHOLE_TREE;
        self.go_to_first_of(rows)
    }

    fn seek_within(&mut self, prefix: &[u8], from: &[u8]) -> Result<Option<KvEntry<'a>>, StorageError> {
        // As `seek_ge`: what it refuses leaves the cursor where it was.
        let range = range_within(self.flags, prefix, from)?;
        self.clear_bufs();
        self.fwd_prefetch = CURSOR_INITIAL_PREFETCH * 4;
        self.rev_prefetch = CURSOR_INITIAL_PREFETCH;
        let rows = self.access.hw_scan(&self.tree, &range, false, CURSOR_INITIAL_PREFETCH)?;
        self.within = (Bound::Included(prefix.to_vec()), range.1);
        self.go_to_first_of(rows)
    }

    fn seek_exact(&mut self, key: &[u8]) -> Result<Option<KvBytes<'a>>, StorageError> {
        // Validate key length BEFORE mutating cursor buffers so invalid keys leave cursor untouched.
        let enc = encode_key(self.flags, key)?.into_owned();
        self.clear_bufs();
        self.within = WHOLE_TREE;
        self.fwd_prefetch = CURSOR_INITIAL_PREFETCH;
        self.rev_prefetch = CURSOR_INITIAL_PREFETCH;
        match self.access.hw_get(&self.tree, &enc)? {
            Some(v) => {
                self.pos = CursorPos::Positioned(enc);
                Ok(Some(Cow::Owned(v)))
            }
            None => {
                self.pos = CursorPos::Unpositioned;
                Ok(None)
            }
        }
    }

    fn next(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
        self.rev_buf.clear();
        self.rev_prefetch = CURSOR_INITIAL_PREFETCH;
        match &self.pos {
            CursorPos::Unpositioned | CursorPos::Bof => self.first_within(),
            CursorPos::Eof => Ok(None),
            CursorPos::Positioned(_) => {
                if let Some(row) = self.fwd_buf.pop_front() {
                    return Ok(Some(self.finish_row(row)?));
                }
                let CursorPos::Positioned(cur_k) = std::mem::replace(&mut self.pos, CursorPos::Eof) else {
                    unreachable!("matched Positioned above");
                };
                let limit = self.fwd_prefetch;
                self.fwd_prefetch = (self.fwd_prefetch.saturating_mul(4)).min(CURSOR_MAX_PREFETCH);
                let range = (Bound::Excluded(cur_k), self.within.1.clone());
                let rows = match self.access.hw_scan(&self.tree, &range, false, limit) {
                    Ok(rows) => rows,
                    Err(e) => {
                        if let (Bound::Excluded(cur_k), _) = range {
                            self.pos = CursorPos::Positioned(cur_k);
                        }
                        return Err(e);
                    }
                };
                self.fwd_buf = rows.into();
                match self.fwd_buf.pop_front() {
                    Some(row) => Ok(Some(self.finish_row(row)?)),
                    None => Ok(None),
                }
            }
        }
    }

    fn prev(&mut self) -> Result<Option<KvEntry<'a>>, StorageError> {
        self.fwd_buf.clear();
        self.fwd_prefetch = CURSOR_INITIAL_PREFETCH;
        match &self.pos {
            CursorPos::Unpositioned | CursorPos::Eof => self.last_within(),
            CursorPos::Bof => Ok(None),
            CursorPos::Positioned(_) => {
                if let Some(row) = self.rev_buf.pop_front() {
                    return Ok(Some(self.finish_row(row)?));
                }
                let CursorPos::Positioned(cur_k) = std::mem::replace(&mut self.pos, CursorPos::Bof) else {
                    unreachable!("matched Positioned above");
                };
                let limit = self.rev_prefetch;
                self.rev_prefetch = (self.rev_prefetch.saturating_mul(4)).min(CURSOR_MAX_PREFETCH);
                let range = (self.within.0.clone(), Bound::Excluded(cur_k));
                let rows = match self.access.hw_scan(&self.tree, &range, true, limit) {
                    Ok(rows) => rows,
                    Err(e) => {
                        if let (_, Bound::Excluded(cur_k)) = range {
                            self.pos = CursorPos::Positioned(cur_k);
                        }
                        return Err(e);
                    }
                };
                self.rev_buf = rows.into();
                match self.rev_buf.pop_front() {
                    Some(row) => Ok(Some(self.finish_row(row)?)),
                    None => Ok(None),
                }
            }
        }
    }
}

type GetManyVisitor<'a> = &'a mut dyn FnMut(usize, Option<&[u8]>);
type ScanWithVisitor<'a> = &'a mut dyn FnMut(&[u8], &[u8]) -> ControlFlow<()>;

/// Internal object-safe bridge erasing `Snap`'s outer lifetime so `HardwoodSnapTxn<'s>` has a
/// single lifetime parameter (compatible with `KvStore::DirectRoTxn<'a>` HRTB with zero `unsafe`).
trait SnapBridge {
    fn get(&mut self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, hardwood::Error>;
    fn get_with(&mut self, tree: &[u8], key: &[u8], with: &mut dyn FnMut(&[u8])) -> Result<bool, hardwood::Error>;
    fn get_many_fixed8(
        &mut self,
        tree: &[u8],
        keys: &[[u8; 8]],
        each: GetManyVisitor<'_>,
    ) -> Result<(), hardwood::Error>;
    fn get_many_slices(&mut self, tree: &[u8], keys: &[&[u8]], each: GetManyVisitor<'_>)
    -> Result<(), hardwood::Error>;
    fn scan(
        &mut self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<Row>, hardwood::Error>;
    fn scan_with(
        &mut self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        each: ScanWithVisitor<'_>,
    ) -> Result<(), hardwood::Error>;
    fn count(&mut self, tree: &[u8]) -> Result<u64, hardwood::Error>;
    fn count_in(&mut self, tree: &[u8], range: &(Bound<Vec<u8>>, Bound<Vec<u8>>)) -> Result<u64, hardwood::Error>;
    fn rank(&mut self, tree: &[u8], key: &[u8]) -> Result<u64, hardwood::Error>;
    fn select(&mut self, tree: &[u8], n: u64) -> Result<Option<Row>, hardwood::Error>;
    fn made(&mut self, tree: &[u8]) -> Result<Option<Seq>, hardwood::Error>;
    fn has_catalog(&mut self) -> Result<bool, hardwood::Error>;
    fn ranges_changed_since(&mut self, ranges: &hardwood::Ranges, since: Seq) -> Result<bool, hardwood::Error>;
    fn changed_since(
        &mut self,
        type_ids: &[u16],
        position: &ChangedPosition,
        upper_seq: Seq,
        limit: usize,
        trimmed_through: Option<Seq>,
    ) -> Result<ChangedEntities, HardwoodError>;
    fn read_cursor(&mut self, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError>;
    fn list_cursors_for_dump(&mut self) -> Result<Vec<DumpCursorEntry>, HardwoodError>;
}

impl SnapBridge for Snap<'_> {
    fn get(&mut self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, hardwood::Error> {
        Snap::get(self, tree, key)
    }
    fn get_with(&mut self, tree: &[u8], key: &[u8], with: &mut dyn FnMut(&[u8])) -> Result<bool, hardwood::Error> {
        Ok(Snap::get_with(self, tree, key, |val| {
            with(val);
        })?
        .is_some())
    }
    fn get_many_fixed8(
        &mut self,
        tree: &[u8],
        keys: &[[u8; 8]],
        each: &mut dyn FnMut(usize, Option<&[u8]>),
    ) -> Result<(), hardwood::Error> {
        Snap::get_many_with(self, tree, keys, each)
    }
    fn get_many_slices(
        &mut self,
        tree: &[u8],
        keys: &[&[u8]],
        each: &mut dyn FnMut(usize, Option<&[u8]>),
    ) -> Result<(), hardwood::Error> {
        Snap::get_many_with(self, tree, keys, each)
    }
    fn scan(
        &mut self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<Row>, hardwood::Error> {
        Snap::scan(self, tree, range, reverse, limit)
    }
    fn scan_with(
        &mut self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        each: &mut dyn FnMut(&[u8], &[u8]) -> ControlFlow<()>,
    ) -> Result<(), hardwood::Error> {
        let _ = Snap::scan_with(self, tree, range, reverse, each)?;
        Ok(())
    }
    fn count(&mut self, tree: &[u8]) -> Result<u64, hardwood::Error> {
        Snap::count(self, tree)
    }
    fn count_in(&mut self, tree: &[u8], range: &(Bound<Vec<u8>>, Bound<Vec<u8>>)) -> Result<u64, hardwood::Error> {
        Snap::count_in(self, tree, range)
    }
    fn rank(&mut self, tree: &[u8], key: &[u8]) -> Result<u64, hardwood::Error> {
        Snap::rank(self, tree, key)
    }
    fn select(&mut self, tree: &[u8], n: u64) -> Result<Option<Row>, hardwood::Error> {
        Snap::select(self, tree, n)
    }
    fn made(&mut self, tree: &[u8]) -> Result<Option<Seq>, hardwood::Error> {
        Snap::made(self, tree)
    }
    fn has_catalog(&mut self) -> Result<bool, hardwood::Error> {
        Snap::has_user_trees(self)
    }
    fn ranges_changed_since(&mut self, ranges: &hardwood::Ranges, since: Seq) -> Result<bool, hardwood::Error> {
        Snap::ranges_changed_since(self, ranges, since)
    }
    fn changed_since(
        &mut self,
        type_ids: &[u16],
        position: &ChangedPosition,
        upper_seq: Seq,
        limit: usize,
        trimmed_through: Option<Seq>,
    ) -> Result<ChangedEntities, HardwoodError> {
        changed_since_snap(self, type_ids, position, upper_seq, limit, trimmed_through)
    }
    fn read_cursor(&mut self, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
        read_cursor_snap(self, name)
    }
    fn list_cursors_for_dump(&mut self) -> Result<Vec<DumpCursorEntry>, HardwoodError> {
        list_cursors_for_dump_snap(self)
    }
}

/// Read-only `KvRead` view over an active `hardwood::Snap<'_>`.
pub struct HardwoodSnapTxn<'s> {
    pub(crate) feed_journal: Option<crate::feed::FeedJournal<'s>>,
    pub(crate) tracked: bool,
    snap: RefCell<&'s mut (dyn SnapBridge + 's)>,
    registry: &'s RwLock<SubDbRegistry>,
    overlay: Option<&'s WriteSubDbOverlay>,
    /// `hardwood` snapshot `Seq` encoded as `u64` (pinned to the exact snapshot via `Snap::seq()`).
    txnid: u64,
}

impl<'s> HardwoodSnapTxn<'s> {
    pub fn new<'r: 's>(snap: &'s mut Snap<'r>, registry: &'s RwLock<SubDbRegistry>, seq: Seq) -> Self {
        Self {
            feed_journal: None,
            tracked: false,
            snap: RefCell::new(snap),
            registry,
            overlay: None,
            txnid: seq_to_u64(seq),
        }
    }

    pub(crate) fn new_with_overlay<'r: 's>(
        snap: &'s mut Snap<'r>,
        registry: &'s RwLock<SubDbRegistry>,
        overlay: &'s WriteSubDbOverlay,
        seq: Seq,
    ) -> Self {
        Self { overlay: Some(overlay), ..Self::new(snap, registry, seq) }
    }

    /// The snapshot, unless a callback it runs is what asks for it.
    fn snap(&self) -> Result<RefMut<'_, &'s mut (dyn SnapBridge + 's)>, HardwoodError> {
        self.snap.try_borrow_mut().map_err(|_| HardwoodError::InvalidArgument(USED_IN_ITS_OWN_CALLBACK.to_owned()))
    }

    pub(crate) fn resolve_arc(&self, db: SubDbHandle) -> Result<(Arc<Vec<u8>>, DbFlags), StorageError> {
        if let Some(ov) = self.overlay {
            ov.resolve_arc_with_registry(self.registry, db)
        } else {
            self.registry.read().unwrap_or_else(|e| e.into_inner()).resolve_arc(db)
        }
    }

    pub fn changed_since(
        &self,
        type_ids: &[u16],
        position: &ChangedPosition,
        upper_seq: Seq,
        limit: usize,
    ) -> Result<ChangedEntities, HardwoodError> {
        let unreadable = match self.feed_journal {
            Some(journal) => journal.unreadable_through(position.read_through()?)?,
            None => None,
        };
        self.snap()?.changed_since(type_ids, position, upper_seq, limit, unreadable)
    }

    pub fn read_cursor(&self, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
        self.snap()?.read_cursor(name)
    }

    pub fn list_cursors_for_dump(&self) -> Result<Vec<DumpCursorEntry>, HardwoodError> {
        self.snap()?.list_cursors_for_dump()
    }

    pub(crate) fn has_catalog(&self) -> Result<bool, StorageError> {
        self.snap()?.has_catalog().map_err(|e| StorageError::from(HardwoodError::from(e)))
    }

    /// Keep tracked dependencies opaque. They include native cursor pins whose tree cannot be
    /// queried through the public user-tree interface.
    pub(crate) fn ranges_changed_since(&self, ranges: &hardwood::Ranges, since: Seq) -> Result<bool, StorageError> {
        self.snap()?.ranges_changed_since(ranges, since).map_err(|e| StorageError::from(HardwoodError::from(e)))
    }
}

impl HardwoodAccess for HardwoodSnapTxn<'_> {
    fn hw_get(&self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        crate::op_counts::record_hw_get(tree);
        self.snap()?.get(tree, key).map_err(|e| StorageError::from(HardwoodError::from(e)))
    }

    fn hw_scan(
        &self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<Row>, StorageError> {
        let mut snap = self.snap()?;
        read_ahead(limit, |each| snap.scan_with(tree, range, reverse, each))
    }
}

impl KvRead for HardwoodSnapTxn<'_> {
    type Cursor<'a>
        = HardwoodCursor<'a, Self>
    where
        Self: 'a;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let be_buf: [u8; 8];
        let enc: &[u8] = if flags.integer_key {
            be_buf = encode_int_key_be(key)?;
            &be_buf
        } else {
            key
        };
        Ok(self.hw_get(&tree, enc)?.map(Cow::Owned))
    }

    fn get_with<R, E>(&self, db: SubDbHandle, key: &[u8], f: impl FnOnce(&[u8]) -> Result<R, E>) -> Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        let (tree, flags) = self.resolve_arc(db).map_err(E::from)?;
        let be_buf: [u8; 8];
        let enc: &[u8] = if flags.integer_key {
            be_buf = encode_int_key_be(key).map_err(E::from)?;
            &be_buf
        } else {
            key
        };
        crate::op_counts::record_hw_get(&tree);
        let mut f_slot = Some(f);
        let mut out: Option<Result<R, E>> = None;
        // Check `hardwood::Error` (`Expired` -> `SnapshotExpired`) strictly BEFORE inspecting `out`,
        // because an optimistic `Snap` that expires mid-read may have shown stale recycled-page bytes.
        let found = self
            .snap()
            .map_err(|e| E::from(StorageError::from(e)))?
            .get_with(&tree, enc, &mut |val| {
                if let Some(cb) = f_slot.take() {
                    out = Some(cb(val));
                }
            })
            .map_err(|e| E::from(StorageError::from(HardwoodError::from(e))))?;
        if !found {
            return Ok(None);
        }
        match out {
            Some(res) => res.map(Some),
            None => Ok(None),
        }
    }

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
        let (tree, flags) = self.resolve_arc(db).map_err(E::from)?;
        let mut first_err: Option<E> = None;
        let mut on_item = |idx: usize, opt_val: Option<&[u8]>| {
            if first_err.is_none()
                && let Err(err) = each(idx, opt_val)
            {
                first_err = Some(err);
            }
        };
        if flags.integer_key {
            let mut stack_keys = [[0u8; 8]; 32];
            let heap_keys: Vec<[u8; 8]>;
            let enc_slice: &[[u8; 8]] = if let Some(dst_slice) = stack_keys.get_mut(..keys.len()) {
                for (dst, k) in dst_slice.iter_mut().zip(keys.iter()) {
                    *dst = encode_int_key_be(k.as_ref()).map_err(E::from)?;
                }
                dst_slice
            } else {
                heap_keys = keys
                    .iter()
                    .map(|k| encode_int_key_be(k.as_ref()).map_err(E::from))
                    .collect::<Result<Vec<_>, E>>()?;
                &heap_keys
            };
            crate::op_counts::record_hw_get_many(&tree, keys.len());
            self.snap()
                .map_err(|e| E::from(StorageError::from(e)))?
                .get_many_fixed8(&tree, enc_slice, &mut on_item)
                .map_err(|e| E::from(StorageError::from(HardwoodError::from(e))))?;
        } else {
            let mut stack_slices: [&[u8]; 32] = [&[]; 32];
            let heap_slices: Vec<&[u8]>;
            let slices: &[&[u8]] = if let Some(dst_slice) = stack_slices.get_mut(..keys.len()) {
                for (dst, k) in dst_slice.iter_mut().zip(keys.iter()) {
                    *dst = k.as_ref();
                }
                dst_slice
            } else {
                heap_slices = keys.iter().map(K::as_ref).collect();
                &heap_slices
            };
            crate::op_counts::record_hw_get_many(&tree, keys.len());
            self.snap()
                .map_err(|e| E::from(StorageError::from(e)))?
                .get_many_slices(&tree, slices, &mut on_item)
                .map_err(|e| E::from(StorageError::from(HardwoodError::from(e))))?;
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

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
        let (tree, flags) = self.resolve_arc(db).map_err(E::from)?;
        let range = (encode_bound(flags, start).map_err(E::from)?, encode_bound(flags, end).map_err(E::from)?);
        let mut rows_visited = crate::op_counts::ScanRowCounter::new();
        let mut broke: Option<B> = None;
        let mut closure_err: Option<E> = None;
        self.snap()
            .map_err(|e| E::from(StorageError::from(e)))?
            .scan_with(&tree, &range, reverse, &mut |raw_k, raw_v| {
                rows_visited.tick();
                let step = if flags.integer_key {
                    match <[u8; 8]>::try_from(raw_k) {
                        Ok(arr) => {
                            let ne = u64::from_be_bytes(arr).to_ne_bytes();
                            each(&ne, raw_v)
                        }
                        Err(_) => Err(E::from(StorageError::Corrupted(format!(
                            "corrupt INTEGER_KEY length {} in hardwood tree",
                            raw_k.len()
                        )))),
                    }
                } else {
                    each(raw_k, raw_v)
                };
                match step {
                    Ok(ControlFlow::Continue(())) => ControlFlow::Continue(()),
                    Ok(ControlFlow::Break(val)) => {
                        broke = Some(val);
                        ControlFlow::Break(())
                    }
                    Err(err) => {
                        closure_err = Some(err);
                        ControlFlow::Break(())
                    }
                }
            })
            .map_err(|e| E::from(StorageError::from(HardwoodError::from(e))))?;
        rows_visited.finish();
        if let Some(err) = closure_err {
            return Err(err);
        }
        Ok(broke)
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        Ok(HardwoodCursor::new(self, tree, flags))
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        let (tree, _) = self.resolve_arc(db)?;
        crate::op_counts::record_hw_count();
        self.snap()?.count(&tree).map_err(|e| StorageError::from(HardwoodError::from(e)))
    }

    fn count_in(&self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<Option<u64>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let range = (encode_bound(flags, start)?, encode_bound(flags, end)?);
        crate::op_counts::record_hw_count();
        let n = self.snap()?.count_in(&tree, &range).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        Ok(Some(n))
    }

    fn rank(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<u64>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let enc = encode_key(flags, key)?;
        crate::op_counts::record_hw_count();
        let r = self.snap()?.rank(&tree, &enc).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        Ok(Some(r))
    }

    fn select(&self, db: SubDbHandle, n: u64) -> Result<Option<Option<KvEntry<'_>>>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        crate::op_counts::record_hw_count();
        let row = self.snap()?.select(&tree, n).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        match row {
            Some((k, v)) => {
                let user_k = decode_key(flags, k)?;
                Ok(Some(Some((Cow::Owned(user_k), Cow::Owned(v)))))
            }
            None => Ok(Some(None)),
        }
    }

    fn scan_range_bounded(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Option<Vec<elmdb_storage::OwnedKvEntry>>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let range = (encode_bound(flags, start)?, encode_bound(flags, end)?);
        if limit == 0 {
            return Ok(Some(Vec::new()));
        }
        let rows =
            self.snap()?.scan(&tree, &range, reverse, limit).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        crate::op_counts::record_hw_scan(rows.len());
        let mut out = Vec::with_capacity(rows.len());
        for (k, v) in rows {
            out.push((decode_key(flags, k)?, v));
        }
        Ok(Some(out))
    }

    fn txnid(&self) -> u64 {
        self.txnid
    }

    fn tracks_reads(&self) -> bool {
        self.tracked
    }
    fn is_read_only(&self) -> bool {
        true
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
        Ok(self.resolve_arc(db)?.1.integer_key)
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        validate_tree_name(name.as_bytes()).map_err(StorageError::from)?;
        // Always check live existence in `hardwood` first — SubDbRegistry never fabricates existence.
        let exists = {
            let mut snap = self.snap()?;
            let made = snap.made(name.as_bytes()).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
            if made.is_some() {
                true
            } else {
                crate::op_counts::record_hw_count();
                snap.count(name.as_bytes()).map_err(|e| StorageError::from(HardwoodError::from(e)))? > 0
            }
        };
        if !exists {
            return Ok(None);
        }
        Ok(Some(self.registry.write().unwrap_or_else(|e| e.into_inner()).register(name, flags)?))
    }

    fn open_subdb_ro(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        match self.open_subdb_existing(name, flags) {
            Ok(Some(h)) => Ok(Some(h)),
            Ok(None)
                if name.as_bytes() != crate::layout::TREE_META
                    && crate::layout::PRIMARY_TREES.contains(&name.as_bytes()) =>
            {
                let has_meta = self
                    .snap()?
                    .made(crate::layout::TREE_META)
                    .map_err(|e| StorageError::from(HardwoodError::from(e)))?
                    .is_some();
                if has_meta {
                    Ok(Some(self.registry.write().unwrap_or_else(|e| e.into_inner()).register(name, flags)?))
                } else {
                    Ok(None)
                }
            }
            other => other,
        }
    }
}

/// Read-write `KvRead + KvMut` view over an active `hardwood::Tx<'_>`.
///
/// Uncommitted sub-DB allocations are staged in `overlay` and merged into `registry` ONLY on
/// root commit, so concurrent readers never observe rolled-back handles or slot reuse.
pub struct HardwoodWriteTxn<'t, 'w> {
    tx: RefCell<Tx<'t, 'w>>,
    registry: &'t RwLock<SubDbRegistry>,
    overlay: RefCell<WriteSubDbOverlay>,
    txnid: u64,
}

impl<'t, 'w> HardwoodWriteTxn<'t, 'w> {
    pub fn new(tx: &'t mut Tx<'_, 'w>, registry: &'t RwLock<SubDbRegistry>) -> Result<Self, HardwoodError> {
        let next = crate::store::tx_commit_seq(tx)?;
        Ok(Self {
            tx: RefCell::new(tx.reborrow()),
            registry,
            overlay: RefCell::new(WriteSubDbOverlay::new()),
            txnid: seq_to_u64(next),
        })
    }

    pub(crate) fn with_txnid_and_overlay(
        tx: &'t mut Tx<'_, 'w>,
        registry: &'t RwLock<SubDbRegistry>,
        overlay: WriteSubDbOverlay,
        txnid: u64,
    ) -> Self {
        Self { tx: RefCell::new(tx.reborrow()), registry, overlay: RefCell::new(overlay), txnid }
    }

    pub(crate) fn into_overlay(self) -> WriteSubDbOverlay {
        self.overlay.into_inner()
    }

    /// Executes `f` inside a native `hardwood::Tx::unit` savepoint, rolling back both `hardwood`
    /// mutations and any uncommitted `WriteSubDbOverlay` allocations on `Err` or panic.
    pub fn with_unit<T, E>(&mut self, f: impl FnOnce(&mut HardwoodWriteTxn<'_, '_>) -> Result<T, E>) -> Result<T, E>
    where
        E: From<HardwoodError>,
    {
        let registry = self.registry;
        let txnid = self.txnid;
        let parent_overlay = self.overlay.get_mut();
        let mark = parent_overlay.checkpoint();
        let child_overlay = parent_overlay.clone();
        let inner_tx = self.tx.get_mut();
        let mut out_overlay = None;
        let res = inner_tx
            .unit(|sub_tx| {
                let mut child = HardwoodWriteTxn {
                    tx: RefCell::new(sub_tx.reborrow()),
                    registry,
                    overlay: RefCell::new(child_overlay),
                    txnid,
                };
                let r = f(&mut child).map_err(UnitErrAdapter)?;
                out_overlay = Some(child.into_overlay());
                Ok(r)
            })
            .map_err(|e: UnitErrAdapter<E>| e.0);
        match res {
            Ok(val) => {
                if let Some(updated) = out_overlay {
                    *parent_overlay = updated;
                }
                Ok(val)
            }
            Err(err) => {
                parent_overlay.rollback_to(mark);
                Err(err)
            }
        }
    }

    /// Marks this write transaction as a maintenance commit (`Tx::maintains()`).
    pub fn mark_maintains(&mut self) -> Result<(), HardwoodError> {
        self.tx.get_mut().maintains()?;
        Ok(())
    }

    /// The transaction, unless a callback it runs is what asks for it.
    fn tx(&self) -> Result<RefMut<'_, Tx<'t, 'w>>, HardwoodError> {
        self.tx.try_borrow_mut().map_err(|_| HardwoodError::InvalidArgument(USED_IN_ITS_OWN_CALLBACK.to_owned()))
    }

    pub(crate) fn resolve_arc(&self, db: SubDbHandle) -> Result<(Arc<Vec<u8>>, DbFlags), StorageError> {
        self.overlay.borrow().resolve_arc_with_registry(self.registry, db)
    }
}

struct UnitErrAdapter<E>(E);

impl<E: From<HardwoodError>> From<hardwood::Error> for UnitErrAdapter<E> {
    fn from(err: hardwood::Error) -> Self {
        Self(E::from(HardwoodError::from(err)))
    }
}

impl HardwoodAccess for HardwoodWriteTxn<'_, '_> {
    fn hw_get(&self, tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        crate::op_counts::record_hw_get(tree);
        self.tx()?.get(tree, key).map_err(|e| StorageError::from(HardwoodError::from(e)))
    }

    fn hw_scan(
        &self,
        tree: &[u8],
        range: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
        reverse: bool,
        limit: usize,
    ) -> Result<Vec<Row>, StorageError> {
        let mut tx = self.tx()?;
        read_ahead(limit, |each| tx.scan_with(tree, range, reverse, each).map(drop))
    }
}

impl KvRead for HardwoodWriteTxn<'_, '_> {
    type Cursor<'a>
        = HardwoodCursor<'a, Self>
    where
        Self: 'a;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<KvBytes<'_>>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let be_buf: [u8; 8];
        let enc: &[u8] = if flags.integer_key {
            be_buf = encode_int_key_be(key)?;
            &be_buf
        } else {
            key
        };
        Ok(self.hw_get(&tree, enc)?.map(Cow::Owned))
    }

    fn get_with<R, E>(&self, db: SubDbHandle, key: &[u8], f: impl FnOnce(&[u8]) -> Result<R, E>) -> Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        let (tree, flags) = self.resolve_arc(db).map_err(E::from)?;
        let be_buf: [u8; 8];
        let enc: &[u8] = if flags.integer_key {
            be_buf = encode_int_key_be(key).map_err(E::from)?;
            &be_buf
        } else {
            key
        };
        crate::op_counts::record_hw_get(&tree);
        let out = self
            .tx()
            .map_err(|e| E::from(StorageError::from(e)))?
            .get_with(&tree, enc, f)
            .map_err(|e| E::from(StorageError::from(HardwoodError::from(e))))?;
        match out {
            Some(res) => res.map(Some),
            None => Ok(None),
        }
    }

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
        let (tree, flags) = self.resolve_arc(db).map_err(E::from)?;
        let mut first_err: Option<E> = None;
        let mut on_item = |idx: usize, opt_val: Option<&[u8]>| {
            if first_err.is_none()
                && let Err(err) = each(idx, opt_val)
            {
                first_err = Some(err);
            }
        };
        if flags.integer_key {
            let mut stack_keys = [[0u8; 8]; 32];
            let heap_keys: Vec<[u8; 8]>;
            let enc_slice: &[[u8; 8]] = if let Some(dst_slice) = stack_keys.get_mut(..keys.len()) {
                for (dst, k) in dst_slice.iter_mut().zip(keys.iter()) {
                    *dst = encode_int_key_be(k.as_ref()).map_err(E::from)?;
                }
                dst_slice
            } else {
                heap_keys = keys
                    .iter()
                    .map(|k| encode_int_key_be(k.as_ref()).map_err(E::from))
                    .collect::<Result<Vec<_>, E>>()?;
                &heap_keys
            };
            crate::op_counts::record_hw_get_many(&tree, keys.len());
            self.tx()
                .map_err(|e| E::from(StorageError::from(e)))?
                .get_many_with(&tree, enc_slice, &mut on_item)
                .map_err(|e| E::from(StorageError::from(HardwoodError::from(e))))?;
        } else {
            crate::op_counts::record_hw_get_many(&tree, keys.len());
            self.tx()
                .map_err(|e| E::from(StorageError::from(e)))?
                .get_many_with(&tree, keys, &mut on_item)
                .map_err(|e| E::from(StorageError::from(HardwoodError::from(e))))?;
        }
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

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
        let (tree, flags) = self.resolve_arc(db).map_err(E::from)?;
        let range = (encode_bound(flags, start).map_err(E::from)?, encode_bound(flags, end).map_err(E::from)?);
        let mut rows_visited = crate::op_counts::ScanRowCounter::new();
        let mut closure_err: Option<E> = None;
        let broke = self
            .tx()
            .map_err(|e| E::from(StorageError::from(e)))?
            .scan_with(&tree, &range, reverse, |raw_k, raw_v| {
                rows_visited.tick();
                let step = if flags.integer_key {
                    match <[u8; 8]>::try_from(raw_k) {
                        Ok(arr) => {
                            let ne = u64::from_be_bytes(arr).to_ne_bytes();
                            each(&ne, raw_v)
                        }
                        Err(_) => Err(E::from(StorageError::Corrupted(format!(
                            "corrupt INTEGER_KEY length {} in hardwood tree",
                            raw_k.len()
                        )))),
                    }
                } else {
                    each(raw_k, raw_v)
                };
                match step {
                    Ok(ControlFlow::Continue(())) => ControlFlow::Continue(()),
                    Ok(ControlFlow::Break(val)) => ControlFlow::Break(Some(val)),
                    Err(err) => {
                        closure_err = Some(err);
                        ControlFlow::Break(None)
                    }
                }
            })
            .map_err(|e| E::from(StorageError::from(HardwoodError::from(e))))?
            .flatten();
        rows_visited.finish();
        if let Some(err) = closure_err {
            return Err(err);
        }
        Ok(broke)
    }

    fn cursor(&self, db: SubDbHandle) -> Result<Self::Cursor<'_>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        Ok(HardwoodCursor::new(self, tree, flags))
    }

    fn entries(&self, db: SubDbHandle) -> Result<u64, StorageError> {
        let (tree, _) = self.resolve_arc(db)?;
        crate::op_counts::record_hw_count();
        self.tx()?.count(&tree).map_err(|e| StorageError::from(HardwoodError::from(e)))
    }

    fn count_in(&self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<Option<u64>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let range = (encode_bound(flags, start)?, encode_bound(flags, end)?);
        crate::op_counts::record_hw_count();
        let n = self.tx()?.count_in(&tree, &range).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        Ok(Some(n))
    }

    fn rank(&self, db: SubDbHandle, key: &[u8]) -> Result<Option<u64>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let enc = encode_key(flags, key)?;
        crate::op_counts::record_hw_count();
        let r = self.tx()?.rank(&tree, &enc).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        Ok(Some(r))
    }

    fn select(&self, db: SubDbHandle, n: u64) -> Result<Option<Option<KvEntry<'_>>>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        crate::op_counts::record_hw_count();
        let row = self.tx()?.select(&tree, n).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        match row {
            Some((k, v)) => {
                let user_k = decode_key(flags, k)?;
                Ok(Some(Some((Cow::Owned(user_k), Cow::Owned(v)))))
            }
            None => Ok(Some(None)),
        }
    }

    fn scan_range_bounded(
        &self,
        db: SubDbHandle,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        reverse: bool,
        limit: usize,
    ) -> Result<Option<Vec<elmdb_storage::OwnedKvEntry>>, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let range = (encode_bound(flags, start)?, encode_bound(flags, end)?);
        if limit == 0 {
            return Ok(Some(Vec::new()));
        }
        let rows =
            self.tx()?.scan(&tree, &range, reverse, limit).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        crate::op_counts::record_hw_scan(rows.len());
        let mut out = Vec::with_capacity(rows.len());
        for (k, v) in rows {
            out.push((decode_key(flags, k)?, v));
        }
        Ok(Some(out))
    }

    fn txnid(&self) -> u64 {
        self.txnid
    }

    fn is_integer_key(&self, db: SubDbHandle) -> Result<bool, StorageError> {
        Ok(self.resolve_arc(db)?.1.integer_key)
    }

    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Result<Option<SubDbHandle>, StorageError> {
        validate_tree_name(name.as_bytes()).map_err(StorageError::from)?;
        // Always check live existence in `hardwood` first — never return a dropped or rolled-back tree.
        let exists = {
            let mut tx = self.tx()?;
            let made = tx.made(name.as_bytes()).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
            if made.is_some() {
                true
            } else {
                crate::op_counts::record_hw_count();
                tx.count(name.as_bytes()).map_err(|e| StorageError::from(HardwoodError::from(e)))? > 0
            }
        };
        if !exists {
            return Ok(None);
        }
        self.overlay.borrow_mut().insert_or_get(self.registry, name, flags).map(Some)
    }
}

impl KvMut for HardwoodWriteTxn<'_, '_> {
    fn open_subdb(&mut self, name: &str, flags: DbFlags) -> Result<SubDbHandle, StorageError> {
        // Validate name and flag compatibility BEFORE mutating hardwood or overlay.
        let _ = self.overlay.get_mut().find(self.registry, name, flags)?;

        let tx = self.tx.get_mut();
        // Wrap empty-tree materialization + dynamic manifest registration in an atomic unit so a
        // mid-way failure never leaves an untracked materialized tree if the caller catches Err.
        tx.unit(|sub_tx| -> Result<(), UnitErrAdapter<HardwoodError>> {
            if sub_tx.made(name.as_bytes())?.is_none() {
                let empty = sub_tx.load().seal()?;
                sub_tx.plant(name.as_bytes(), &empty)?;
            }
            if !PRIMARY_TREES.contains(&name.as_bytes()) {
                register_dynamic_trees_tx(sub_tx, &[name.as_bytes()]).map_err(UnitErrAdapter)?;
            }
            Ok(())
        })
        .map_err(|e| StorageError::from(e.0))?;
        self.overlay.get_mut().insert_or_get(self.registry, name, flags)
    }

    fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<(), StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let enc = encode_put_key(flags, key)?;
        self.tx.get_mut().put(&tree, &enc, val).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        Ok(())
    }

    fn put_no_overwrite(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> Result<bool, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let enc = encode_put_key(flags, key)?;
        crate::op_counts::record_hw_get(&tree);
        let tx = self.tx.get_mut();
        if tx.get(&tree, &enc).map_err(|e| StorageError::from(HardwoodError::from(e)))?.is_some() {
            return Ok(false);
        }
        tx.put(&tree, &enc, val).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        Ok(true)
    }

    fn del(&mut self, db: SubDbHandle, key: &[u8]) -> Result<bool, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let enc = encode_key(flags, key)?;
        self.tx.get_mut().delete(&tree, &enc).map_err(|e| StorageError::from(HardwoodError::from(e)))
    }

    fn truncate(&mut self, db: SubDbHandle) -> Result<(), StorageError> {
        let (tree, _) = self.resolve_arc(db)?;
        // O(1) zero-page-read range clear in hardwood that preserves the tree's `made()` catalog entry.
        let all = (Bound::Unbounded, Bound::Unbounded);
        let _ = self.tx.get_mut().delete_range(&tree, &all).map_err(|e| StorageError::from(HardwoodError::from(e)))?;
        Ok(())
    }

    fn drop_subdb(&mut self, name: &str) -> Result<bool, StorageError> {
        validate_tree_name(name.as_bytes()).map_err(StorageError::from)?;
        let tx = self.tx.get_mut();
        let dropped = tx
            .unit(|sub_tx| -> Result<bool, UnitErrAdapter<HardwoodError>> {
                let dropped = sub_tx.drop_tree(name.as_bytes())?;
                if !PRIMARY_TREES.contains(&name.as_bytes()) {
                    unregister_dynamic_trees_tx(sub_tx, &[name.as_bytes()]).map_err(UnitErrAdapter)?;
                }
                Ok(dropped)
            })
            .map_err(|e| StorageError::from(e.0))?;
        if dropped {
            self.overlay.get_mut().drop_tree(name);
        }
        Ok(dropped)
    }

    fn delete_range(&mut self, db: SubDbHandle, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Result<u64, StorageError> {
        let (tree, flags) = self.resolve_arc(db)?;
        let range = (encode_bound(flags, start)?, encode_bound(flags, end)?);
        self.tx.get_mut().delete_range(&tree, &range).map_err(|e| StorageError::from(HardwoodError::from(e)))
    }
}

impl HardwoodStore {
    /// Runs a `KvRead` closure directly over a `hardwood` snapshot using this store's sub-DB registry.
    pub fn read_kv<T, E>(&self, f: impl FnOnce(&HardwoodSnapTxn<'_>) -> Result<T, E>) -> Result<(T, Seq), E>
    where
        E: From<HardwoodError>,
    {
        self.read(|snap| {
            let snap_seq = snap.seq().map_err(|e| E::from(HardwoodError::from(e)))?;
            let txn = HardwoodSnapTxn::new(snap, self.registry(), snap_seq);
            f(&txn)
        })
    }

    /// Runs a `KvRead + KvMut` closure directly inside a `replacement_epoch`-fenced `hardwood` write.
    ///
    /// Uncommitted sub-DB registrations are staged in a private overlay and merged into the shared
    /// `SubDbRegistry` ONLY if the write commits.
    pub fn write_kv<T, E>(
        &self,
        f: impl FnOnce(&mut HardwoodWriteTxn<'_, '_>) -> Result<T, E>,
    ) -> Result<(T, Commit), E>
    where
        E: From<HardwoodError>,
    {
        let mut committed_overlay: Option<WriteSubDbOverlay> = None;
        let res = self.write(|tx| {
            let mut txn = HardwoodWriteTxn::new(tx, self.registry()).map_err(E::from)?;
            let val = f(&mut txn)?;
            committed_overlay = Some(txn.into_overlay());
            Ok(val)
        });
        if res.is_ok()
            && let Some(overlay) = committed_overlay
            && !overlay.is_empty()
        {
            self.registry().write().unwrap_or_else(|e| e.into_inner()).commit_overlay(overlay);
        }
        res
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod cursor_tests {
    use std::collections::BTreeMap;

    use super::*;

    /// A tree in memory, which remembers how many rows each scan of it asked for.
    struct Rows {
        rows: BTreeMap<Vec<u8>, Vec<u8>>,
        asked: RefCell<Vec<usize>>,
    }

    impl Rows {
        fn new(keys: impl IntoIterator<Item = String>) -> Self {
            let rows = keys.into_iter().map(|key| (key.clone().into_bytes(), format!("of {key}").into_bytes()));
            Self { rows: rows.collect(), asked: RefCell::default() }
        }

        fn cursor(&self) -> HardwoodCursor<'_, Self> {
            HardwoodCursor::new(self, Arc::new(b"rows".to_vec()), DbFlags::DEFAULT)
        }
    }

    impl HardwoodAccess for Rows {
        fn hw_get(&self, _tree: &[u8], key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
            Ok(self.rows.get(key).cloned())
        }

        fn hw_scan(
            &self,
            _tree: &[u8],
            range: &KeyRange,
            reverse: bool,
            limit: usize,
        ) -> Result<Vec<Row>, StorageError> {
            self.asked.borrow_mut().push(limit);
            let found = self.rows.range(range.clone()).map(|(key, value)| (key.clone(), value.clone()));
            Ok(if reverse { found.rev().take(limit).collect() } else { found.take(limit).collect() })
        }
    }

    /// The key it stopped at, once its value has been held to it.
    fn key(entry: Result<Option<KvEntry<'_>>, StorageError>) -> Option<String> {
        let (key, value) = entry.unwrap()?;
        let key = String::from_utf8(key.into_owned()).unwrap();
        assert_eq!(&*value, format!("of {key}").as_bytes());
        Some(key)
    }

    #[test]
    fn a_cursor_goes_both_ways_and_past_each_end() {
        let rows = Rows::new(["a1", "b1", "b2", "b3", "c1"].map(String::from));
        let mut cur = rows.cursor();
        let at = |key: &str| Some(key.to_owned());
        assert_eq!(key(cur.first()), at("a1"));
        assert_eq!(key(cur.prev()), None);
        assert_eq!(key(cur.prev()), None);
        assert_eq!(key(cur.next()), at("a1"));
        assert_eq!(key(cur.last()), at("c1"));
        assert_eq!(key(cur.prev()), at("b3"));
        assert_eq!(key(cur.next()), at("c1"));
        assert_eq!(key(cur.next()), None);
        assert_eq!(key(cur.next()), None);
        assert_eq!(key(cur.prev()), at("c1"));
        assert_eq!(key(cur.seek_ge(b"b11")), at("b2"));
        assert_eq!(key(cur.prev()), at("b1"));
        assert_eq!(key(cur.seek_ge(b"d")), None);

        assert_eq!(key(cur.seek_within(b"b", b"b2")), at("b2"));
        assert_eq!(key(cur.next()), at("b3"));
        assert_eq!(key(cur.next()), None);
        assert_eq!(key(cur.prev()), at("b3"));
        assert_eq!(key(cur.seek_within(b"b", b"b")), at("b1"));
        assert_eq!(key(cur.prev()), None);
        assert_eq!(key(cur.next()), at("b1"));

        assert_eq!(cur.seek_exact(b"b3").unwrap().as_deref(), Some(&b"of b3"[..]));
        assert_eq!(key(cur.next()), at("c1"));
        assert_eq!(cur.seek_exact(b"b4").unwrap(), None);
    }

    #[test]
    fn a_cursor_reads_further_ahead_the_longer_it_goes_one_way() {
        let rows = Rows::new((0..200).map(|n| format!("k{n:03}")));
        type Start = fn(&mut HardwoodCursor<'_, Rows>);
        let starts: [(&str, Start, &[usize]); 4] = [
            ("first", |cur| assert_eq!(key(cur.first()).unwrap(), "k000"), &[16, 64, 64]),
            ("seek_ge", |cur| assert_eq!(key(cur.seek_ge(b"k")).unwrap(), "k000"), &[2, 8, 32, 64]),
            ("seek_within", |cur| assert_eq!(key(cur.seek_within(b"k", b"k")).unwrap(), "k000"), &[2, 8, 32, 64]),
            ("seek_exact", |cur| assert!(cur.seek_exact(b"k000").unwrap().is_some()), &[2, 8, 32, 64]),
        ];
        for (name, start, asked) in starts {
            let mut cur = rows.cursor();
            start(&mut cur);
            for n in 1..106 {
                assert_eq!(key(cur.next()), Some(format!("k{n:03}")), "{name}");
            }
            assert_eq!(rows.asked.take(), asked, "{name}");
            // Turning round starts over
            for n in (90..105).rev() {
                assert_eq!(key(cur.prev()), Some(format!("k{n:03}")), "{name}");
            }
            assert_eq!(rows.asked.take(), [2, 8, 32], "{name}, back");
        }
        let mut cur = rows.cursor();
        assert_eq!(key(cur.last()).unwrap(), "k199");
        for n in (100..199).rev() {
            assert_eq!(key(cur.prev()), Some(format!("k{n:03}")));
        }
        assert_eq!(rows.asked.take(), [16, 64, 64]);
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod borrowed_read_expiry_tests {
    use super::*;

    /// Mock `SnapBridge` simulating an optimistic reader whose page is recycled mid-read:
    /// feeds stale/corrupt bytes to the caller's closure (which returns `Err(Corrupted)`),
    /// then returns `Err(hardwood::Error::Expired)`.
    struct ExpiredAfterStaleCallSnap;

    impl SnapBridge for ExpiredAfterStaleCallSnap {
        fn get(&mut self, _: &[u8], _: &[u8]) -> Result<Option<Vec<u8>>, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn get_with(&mut self, _: &[u8], _: &[u8], with: &mut dyn FnMut(&[u8])) -> Result<bool, hardwood::Error> {
            with(b"stale-garbage-from-recycled-page");
            Err(hardwood::Error::Expired)
        }
        fn get_many_fixed8(
            &mut self,
            _: &[u8],
            keys: &[[u8; 8]],
            each: &mut dyn FnMut(usize, Option<&[u8]>),
        ) -> Result<(), hardwood::Error> {
            for idx in 0..keys.len() {
                each(idx, Some(b"stale-garbage-from-recycled-page"));
            }
            Err(hardwood::Error::Expired)
        }
        fn get_many_slices(
            &mut self,
            _: &[u8],
            keys: &[&[u8]],
            each: &mut dyn FnMut(usize, Option<&[u8]>),
        ) -> Result<(), hardwood::Error> {
            for idx in 0..keys.len() {
                each(idx, Some(b"stale-garbage-from-recycled-page"));
            }
            Err(hardwood::Error::Expired)
        }
        fn scan(
            &mut self,
            _: &[u8],
            _: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
            _: bool,
            _: usize,
        ) -> Result<Vec<Row>, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn scan_with(
            &mut self,
            _: &[u8],
            _: &(Bound<Vec<u8>>, Bound<Vec<u8>>),
            _: bool,
            each: &mut dyn FnMut(&[u8], &[u8]) -> ControlFlow<()>,
        ) -> Result<(), hardwood::Error> {
            let _ = each(b"short", b"stale-garbage");
            Err(hardwood::Error::Expired)
        }
        fn count(&mut self, _: &[u8]) -> Result<u64, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn count_in(&mut self, _: &[u8], _: &(Bound<Vec<u8>>, Bound<Vec<u8>>)) -> Result<u64, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn rank(&mut self, _: &[u8], _: &[u8]) -> Result<u64, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn select(&mut self, _: &[u8], _: u64) -> Result<Option<Row>, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn made(&mut self, _: &[u8]) -> Result<Option<Seq>, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn has_catalog(&mut self) -> Result<bool, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn ranges_changed_since(&mut self, _: &hardwood::Ranges, _: Seq) -> Result<bool, hardwood::Error> {
            Err(hardwood::Error::Expired)
        }
        fn changed_since(
            &mut self,
            _: &[u16],
            _: &ChangedPosition,
            _: Seq,
            _: usize,
            _: Option<Seq>,
        ) -> Result<ChangedEntities, HardwoodError> {
            Err(HardwoodError::SnapshotExpired("expired".into()))
        }
        fn read_cursor(&mut self, _: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
            Err(HardwoodError::SnapshotExpired("expired".into()))
        }
        fn list_cursors_for_dump(&mut self) -> Result<Vec<DumpCursorEntry>, HardwoodError> {
            Err(HardwoodError::SnapshotExpired("expired".into()))
        }
    }

    #[test]
    fn snapshot_expired_strictly_overrides_closure_decode_errors_in_borrowed_reads() {
        let reg = RwLock::new(SubDbRegistry::new());
        let h_bytes = reg.write().unwrap().register("bytes", DbFlags::DEFAULT).unwrap();
        let h_int = reg.write().unwrap().register("entities", DbFlags::INTEGER_KEY).unwrap();
        let mut mock = ExpiredAfterStaleCallSnap;
        let txn = HardwoodSnapTxn {
            feed_journal: None,
            tracked: false,
            snap: RefCell::new(&mut mock),
            registry: &reg,
            overlay: None,
            txnid: 1,
        };

        let e1 = txn
            .get_with::<(), StorageError>(h_bytes, b"k", |_| Err(StorageError::Corrupted("stale decode".into())))
            .unwrap_err();
        assert!(matches!(e1, StorageError::SnapshotExpired(_)), "get_with must surface SnapshotExpired, got {e1:?}");

        let e2 = txn
            .get_many_with::<_, StorageError>(h_bytes, &[&b"a"[..], &b"b"[..]], |_, _| {
                Err(StorageError::Corrupted("stale decode".into()))
            })
            .unwrap_err();
        assert!(
            matches!(e2, StorageError::SnapshotExpired(_)),
            "get_many_with(bytes) must surface SnapshotExpired, got {e2:?}"
        );

        let e3 = txn
            .get_many_with::<_, StorageError>(h_int, &[1u64.to_ne_bytes(), 2u64.to_ne_bytes()], |_, _| {
                Err(StorageError::Corrupted("stale decode".into()))
            })
            .unwrap_err();
        assert!(
            matches!(e3, StorageError::SnapshotExpired(_)),
            "get_many_with(int) must surface SnapshotExpired, got {e3:?}"
        );

        let e4 = txn
            .scan_with::<(), StorageError>(h_bytes, Bound::Unbounded, Bound::Unbounded, false, |_, _| {
                Err(StorageError::Corrupted("stale decode".into()))
            })
            .unwrap_err();
        assert!(
            matches!(e4, StorageError::SnapshotExpired(_)),
            "scan_with(bytes) must surface SnapshotExpired, got {e4:?}"
        );

        // On INTEGER_KEY, mock yields 5-byte `b"short"`, triggering internal corrupt-length check,
        // which MUST ALSO be overridden by `SnapshotExpired`!
        let e5 = txn
            .scan_with::<(), StorageError>(h_int, Bound::Unbounded, Bound::Unbounded, false, |_, _| {
                Ok(ControlFlow::Continue(()))
            })
            .unwrap_err();
        assert!(
            matches!(e5, StorageError::SnapshotExpired(_)),
            "scan_with(int corrupt len) must surface SnapshotExpired, got {e5:?}"
        );
    }

    #[test]
    fn subdb_registry_generation_rejects_stale_overlay_across_replacement() {
        let rw_reg = RwLock::new(SubDbRegistry::new());
        assert_eq!(rw_reg.read().unwrap().generation(), 0);

        let mut stale_ov = WriteSubDbOverlay::new();
        let h_stale = stale_ov.insert_or_get(&rw_reg, "pre_replace_idx", DbFlags::DEFAULT).unwrap();

        rw_reg.write().unwrap().reset_on_replacement();
        assert_eq!(rw_reg.read().unwrap().generation(), 1);

        // Stale overlay from generation 0 must be ignored after replacement.
        rw_reg.write().unwrap().commit_overlay(stale_ov);
        assert!(matches!(rw_reg.read().unwrap().resolve(h_stale), Err(StorageError::InvalidSubDb { .. })));
        assert_eq!(rw_reg.read().unwrap().check_flags("pre_replace_idx", DbFlags::DEFAULT).unwrap(), None);

        // Fresh overlay captured at generation 1 must merge cleanly.
        let mut fresh_ov = WriteSubDbOverlay::new();
        let h_fresh = fresh_ov.insert_or_get(&rw_reg, "post_replace_idx", DbFlags::INTEGER_KEY).unwrap();
        assert!(h_fresh.raw() > h_stale.raw());
        rw_reg.write().unwrap().commit_overlay(fresh_ov);
        assert_eq!(
            rw_reg.read().unwrap().check_flags("post_replace_idx", DbFlags::INTEGER_KEY).unwrap(),
            Some(h_fresh)
        );
    }

    #[test]
    fn a_cursor_reads_ahead_a_bounded_number_of_rows_and_bytes() {
        let read = |limit: usize, key: usize, value: usize| {
            let (key, value) = (vec![b'k'; key], vec![b'v'; value]);
            let scan = |visit: ScanWithVisitor<'_>| {
                for _ in 0..100 {
                    if visit(&key, &value).is_break() {
                        break;
                    }
                }
                Ok(())
            };
            read_ahead(limit, scan).unwrap().len()
        };
        let part = CURSOR_PREFETCH_BYTES / 8;
        assert_eq!(read(64, 1, 1), 64);
        assert_eq!(read(1000, 1, 1), 100);
        assert_eq!(read(64, 1, part), 8);
        assert_eq!(read(64, part, 0), 8, "keys count too");
        assert_eq!(read(64, part, part), 4);
        assert_eq!(read(64, 1, 2 * CURSOR_PREFETCH_BYTES), 1, "a large row comes by itself");
    }

    #[test]
    fn a_dropped_tree_takes_only_its_own_handles_with_it() {
        let registry = RwLock::new(SubDbRegistry::new());
        let mut overlay = WriteSubDbOverlay::new();
        let [kept, gone] =
            ["kept", "gone"].map(|name| overlay.insert_or_get(&registry, name, DbFlags::DEFAULT).unwrap());
        overlay.drop_tree("gone");
        let refused = overlay.resolve_arc_with_registry(&registry, gone);
        assert!(matches!(refused, Err(StorageError::InvalidSubDb { .. })), "{refused:?}");
        assert_eq!(*overlay.resolve_arc_with_registry(&registry, kept).unwrap().0, b"kept");
        assert_eq!(overlay.find(&registry, "kept", DbFlags::DEFAULT).unwrap(), Some(kept));
        // The same name again is another tree.
        assert_eq!(overlay.find(&registry, "gone", DbFlags::DEFAULT).unwrap(), None);
        let again = overlay.insert_or_get(&registry, "gone", DbFlags::DEFAULT).unwrap();
        assert_ne!(again, gone);
        assert_eq!(*overlay.resolve_arc_with_registry(&registry, again).unwrap().0, b"gone");
    }

    #[test]
    fn a_write_counts_the_rows_of_a_range_with_its_own() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        store
            .write_kv(|txn| {
                let rows = txn.open_subdb("rows", DbFlags::DEFAULT)?;
                let numbers = txn.open_subdb("numbers", DbFlags::INTEGER_KEY)?;
                for n in 0..5u8 {
                    txn.put(rows, &[n], b"")?;
                    txn.put(numbers, &(u64::from(n) << 8).to_ne_bytes(), b"")?;
                }
                assert_eq!(txn.count_in(rows, Bound::Unbounded, Bound::Unbounded)?, Some(5));
                assert_eq!(txn.count_in(rows, Bound::Included(&[1]), Bound::Excluded(&[4]))?, Some(3));
                assert_eq!(txn.count_in(rows, Bound::Excluded(&[1]), Bound::Included(&[4]))?, Some(3));
                assert_eq!(txn.count_in(rows, Bound::Included(&[5]), Bound::Unbounded)?, Some(0));
                let above = txn.count_in(numbers, Bound::Excluded(&256u64.to_ne_bytes()), Bound::Unbounded)?;
                assert_eq!(above, Some(3), "in the order of the numbers and not of their bytes");
                Ok::<_, StorageError>(())
            })
            .unwrap();
    }

    #[test]
    fn a_commit_that_opened_no_new_tree_leaves_the_registry_alone() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let open = |txn: &mut HardwoodWriteTxn<'_, '_>| txn.open_subdb("rows", DbFlags::DEFAULT);
        let (rows, _) = store.write_kv(open).unwrap();
        // Another thread may be looking a tree up while it commits.
        let (reads, reading) = std::sync::mpsc::channel();
        let (committed, wait) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let registry = store.registry();
            let reader = scope.spawn(move || {
                let _tree = registry.read().unwrap();
                reads.send(()).unwrap();
                wait.recv_timeout(std::time::Duration::from_secs(10)).is_ok()
            });
            reading.recv().unwrap();
            let write = |txn: &mut HardwoodWriteTxn<'_, '_>| {
                assert_eq!(txn.open_subdb("rows", DbFlags::DEFAULT)?, rows);
                txn.put(rows, b"k", b"v")
            };
            store.write_kv(write).unwrap();
            let _ = committed.send(());
            assert!(reader.join().unwrap(), "the commit had to wait for the reader");
        });
        let mut overlay = WriteSubDbOverlay::new();
        assert!(overlay.is_empty());
        overlay.insert_or_get(store.registry(), "more", DbFlags::DEFAULT).unwrap();
        assert!(!overlay.is_empty());
    }
}
