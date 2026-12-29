//! Same-commit `TREE_FEED` delta encoding, bounded `changedSince`, and two-part pruning
//! (`api-decisions.md` §14).
//!
//! - Feed keys are `seq_to_be_bytes(seq) || type_id.to_be_bytes() || entity_id_utf8`, giving
//!   strict `(Seq, TypeId, entity_id)` order across type renames and same-commit cross-type
//!   destroy+create pairs.
//! - Inside a lazy `transact()` catch-up unit, `changed_since_*` strictly bounds its scan at
//!   `<= BE(upper_seq)` so it never tracks the tail gap past the unit's snapshot `S`.
//! - Never calls `Db::changes()` inside `Db::write` (uses `meta["feed_deleted_through"]` plus the
//!   store's monotonic cached `known_trimmed_through` watermark).

use std::collections::BTreeMap;
use std::ops::Bound;

use elmdb_storage::locks::sync::Mutex;
use hardwood::{Db, Seq, Snap};

use crate::cursors::cursor_env_range;
use crate::error::HardwoodError;
use crate::journal::LastReading;
use crate::layout::{
    META_FEED_DELETED_THROUGH, TREE_FEED, TREE_META, seq_from_be_bytes, seq_to_be_bytes, seq_to_u64, u64_to_seq,
};
use crate::store::HardwoodStore;
use crate::tx::Tx;

const FLAG_DESTROYED: u8 = 0x01;
const FLAG_CHANGED: u8 = 0x02;
const FEED_SCAN_CHUNK: usize = 64;

/// A single entity delta recorded in `TREE_FEED` in the same commit as the mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedDeltaEntry {
    /// External entity ID (`ext_id`).
    pub entity_id: String,
    /// Immutable catalog `TypeId(u16)` so `TREE_FEED` entries remain stable across O(1) `renameType`.
    pub type_id: u16,
    /// `true` if the entity was destroyed in this commit; `false` for create/update/trash/restore/link.
    pub destroyed: bool,
}

/// Zero-allocation-for-common-schemas (`type_id < 128`) bitset filter over requested `TypeId`s.
#[derive(Debug, Clone, Default)]
struct FeedTypeMask {
    low: u128,
    high: Vec<u16>,
}

impl FeedTypeMask {
    fn from_slice(type_ids: &[u16]) -> Self {
        let mut mask = Self::default();
        for &tid in type_ids {
            if tid < 128 {
                mask.low |= 1u128 << u32::from(tid);
            } else {
                mask.high.push(tid);
            }
        }
        if !mask.high.is_empty() {
            mask.high.sort_unstable();
            mask.high.dedup();
        }
        mask
    }

    fn is_empty(&self) -> bool {
        self.low == 0 && self.high.is_empty()
    }

    fn contains(&self, tid: u16) -> bool {
        if tid < 128 { (self.low & (1u128 << u32::from(tid))) != 0 } else { self.high.binary_search(&tid).is_ok() }
    }
}

/// Cursor position within `TREE_FEED` (`api-decisions.md` §14 `ChangedPosition`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangedPosition {
    /// Commit sequence number (`Seq::NONE` = start of history).
    pub sequence: Seq,
    /// Where a page ended within that commit, and which commit was the newest when it was read. Opaque to callers.
    pub key: Option<String>,
}

impl ChangedPosition {
    #[must_use]
    pub const fn at(sequence: Seq) -> Self {
        Self { sequence, key: None }
    }

    /// The newest commit whose data the reader may have taken. A page that is not the last ends at an older commit than
    /// the one that its entities were read at.
    pub(crate) fn read_through(&self) -> Result<Seq, HardwoodError> {
        let key = self.key.as_deref().map(ContinuationKey::parse).transpose()?;
        Ok(key.map_or(self.sequence, |key| key.read_at.max(self.sequence)))
    }
}

/// Page returned by `changed_since` (`api-decisions.md` §14 `ChangedEntities`).
///
/// A reader that keeps a copy outside the database must read the entities of a page in the snapshot that the page came
/// from. A later snapshot can show a newer commit. If a recovery then loses that commit, no page says so.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangedEntities {
    /// IDs of the entities that a commit created or changed, in `(Seq, TypeId, entity_id)` order. One that a later commit
    /// destroyed is here as well, and one that was destroyed and made again is in `destroyed` too. Only a look at the
    /// snapshot of the page tells whether an entity exists.
    pub ids: Vec<String>,
    /// Commit `Seq` corresponding 1-to-1 with `ids`.
    pub sequences: Vec<Seq>,
    /// IDs of the entities that a commit destroyed, in `(Seq, TypeId, entity_id)` order.
    pub destroyed: Vec<String>,
    /// `true` when no further matching changes exist up to the snapshot boundary.
    pub done: bool,
    /// Position to pass to the next `changed_since` call.
    pub next: ChangedPosition,
    /// `false` if history at/after `position` was pruned or fell behind `hardwood`'s journal, or if a recovery lost
    /// the commit of `position`: what the reader took from it was taken back. A read-only mount has no journal and
    /// cannot tell the last.
    pub complete: bool,
}

/// Encodes a `TREE_FEED` key: `BE(seq)[8] || BE(type_id)[2] || entity_id_utf8`.
#[must_use]
pub fn encode_feed_key(seq: Seq, type_id: u16, entity_id: &str) -> Vec<u8> {
    [&seq_to_be_bytes(seq)[..], &type_id.to_be_bytes()[..], entity_id.as_bytes()].concat()
}

/// Decodes a `TREE_FEED` key into `(Seq, type_id, borrowed entity_id)` with zero heap allocation.
pub fn decode_feed_key(raw: &[u8]) -> Result<(Seq, u16, &str), HardwoodError> {
    if raw.len() < 10 {
        return Err(HardwoodError::Corrupted(format!("feed key too short ({} bytes, expected >= 10)", raw.len())));
    }
    let seq_bytes: [u8; 8] = raw[..8].try_into().expect("checked len >= 10");
    let type_id = u16::from_be_bytes([raw[8], raw[9]]);
    let entity_id = std::str::from_utf8(&raw[10..])
        .map_err(|e| HardwoodError::Corrupted(format!("invalid UTF-8 entity_id in feed key: {e}")))?;
    Ok((seq_from_be_bytes(seq_bytes), type_id, entity_id))
}

/// Encodes a 1-byte `TREE_FEED` value: `[FLAG_DESTROYED]` or `[FLAG_CHANGED]`.
#[must_use]
pub const fn encode_feed_value(destroyed: bool) -> [u8; 1] {
    [if destroyed { FLAG_DESTROYED } else { FLAG_CHANGED }]
}

/// Decodes a 1-byte `TREE_FEED` value into `destroyed: bool`.
pub fn decode_feed_value(raw: &[u8]) -> Result<bool, HardwoodError> {
    if raw.len() != 1 {
        return Err(HardwoodError::Corrupted(format!("feed value length mismatch (expected 1, got {})", raw.len())));
    }
    match raw[0] {
        FLAG_DESTROYED => Ok(true),
        FLAG_CHANGED => Ok(false),
        flags => Err(HardwoodError::Corrupted(format!("invalid feed value flags 0x{flags:02x}"))),
    }
}

/// `{type_id:04x}@{read_at:016x}:{entity_id}`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ContinuationKey<'a> {
    type_id: u16,
    /// The newest commit of the snapshot that the page was read in.
    read_at: Seq,
    entity_id: &'a str,
}

impl<'a> ContinuationKey<'a> {
    pub(crate) fn parse(key: &'a str) -> Result<Self, HardwoodError> {
        Self::parts(key)
            .ok_or_else(|| HardwoodError::InvalidArgument(format!("invalid changedSince continuation key '{key}'")))
    }

    fn parts(key: &'a str) -> Option<Self> {
        let hex = |digits: &str, len: usize| {
            let valid = digits.len() == len && digits.bytes().all(|b| b.is_ascii_hexdigit());
            valid.then(|| u64::from_str_radix(digits, 16).ok()).flatten()
        };
        let (place, entity_id) = key.split_once(':')?;
        let (type_id, read_at) = place.split_once('@')?;
        let type_id = u16::try_from(hex(type_id, 4)?).ok()?;
        Some(Self { type_id, read_at: u64_to_seq(hex(read_at, 16)?), entity_id })
    }

    fn format(type_id: u16, read_at: Seq, entity_id: &str) -> String {
        format!("{type_id:04x}@{:016x}:{entity_id}", seq_to_u64(read_at))
    }
}

/// Records same-commit entity deltas into `TREE_FEED` keyed by `(BE(commit_seq), BE(type_id), entity_id)`.
///
/// Deduplicates multiple mutations to the same `(type_id, entity_id)` within one commit using
/// last-write-wins (so update-then-destroy records `destroyed = true`, destroy-then-recreate of the
/// same type records `destroyed = false`, and cross-type destroy+create keeps both entries).
pub fn write_feed_entries_tx(
    tx: &mut Tx<'_, '_>,
    commit_seq: Seq,
    entries: &[FeedDeltaEntry],
) -> Result<usize, HardwoodError> {
    if entries.is_empty() {
        return Ok(0);
    }
    let mut dedup: BTreeMap<(u16, &str), bool> = BTreeMap::new();
    for entry in entries {
        dedup.insert((entry.type_id, entry.entity_id.as_str()), entry.destroyed);
    }
    let count = dedup.len();
    for ((type_id, entity_id), destroyed) in dedup {
        let k = encode_feed_key(commit_seq, type_id, entity_id);
        let v = encode_feed_value(destroyed);
        tx.put(TREE_FEED, &k, &v)?;
    }
    Ok(count)
}

/// Reads `meta["feed_deleted_through"]` from a `Snap` (`Seq::NONE` when absent).
pub fn read_feed_deleted_through_snap(snap: &mut Snap<'_>) -> Result<Seq, HardwoodError> {
    match snap.get(TREE_META, META_FEED_DELETED_THROUGH)? {
        Some(bytes) => decode_seq_meta(&bytes, "feed_deleted_through"),
        None => Ok(Seq::NONE),
    }
}

/// Returns `true` if any `TREE_FEED` entry exists strictly after `after` (or if `feed_deleted_through`
/// already advanced past `after`, meaning un-seen changes may have been pruned).
pub fn has_feed_entries_after_snap(snap: &mut Snap<'_>, after: Seq) -> Result<bool, HardwoodError> {
    let deleted_through = read_feed_deleted_through_snap(snap)?;
    if deleted_through > after {
        return Ok(true);
    }
    let Some(next_u64) = seq_to_u64(after).checked_add(1) else {
        return Ok(false);
    };
    let start = seq_to_be_bytes(u64_to_seq(next_u64)).to_vec();
    let rows = snap.scan(TREE_FEED, &(Bound::Included(start), Bound::Unbounded), false, 1)?;
    Ok(!rows.is_empty())
}

/// Reads `meta["feed_deleted_through"]` from a `Tx` (`Seq::NONE` when absent).
pub fn read_feed_deleted_through_tx(tx: &mut Tx<'_, '_>) -> Result<Seq, HardwoodError> {
    match tx.get(TREE_META, META_FEED_DELETED_THROUGH)? {
        Some(bytes) => decode_seq_meta(&bytes, "feed_deleted_through"),
        None => Ok(Seq::NONE),
    }
}

fn decode_seq_meta(bytes: &[u8], label: &str) -> Result<Seq, HardwoodError> {
    let arr: [u8; 8] = bytes.try_into().map_err(|_| {
        HardwoodError::Corrupted(format!("meta key '{label}' has invalid length {} (expected 8 bytes)", bytes.len()))
    })?;
    Ok(seq_from_be_bytes(arr))
}

fn position_is_pruned(position: &ChangedPosition, feed_deleted_through: Seq) -> bool {
    if feed_deleted_through == Seq::NONE {
        return false;
    }
    match position.key {
        None => position.sequence < feed_deleted_through,
        Some(_) => position.sequence <= feed_deleted_through,
    }
}

type KeyRange = (Bound<Vec<u8>>, Bound<Vec<u8>>);

fn position_bounds(position: &ChangedPosition, upper_seq: Seq) -> Result<Option<KeyRange>, HardwoodError> {
    if position.read_through()? > upper_seq {
        return Ok(None);
    }
    let lower = match &position.key {
        Some(k) => {
            let key = ContinuationKey::parse(k)?;
            Bound::Excluded(encode_feed_key(position.sequence, key.type_id, key.entity_id))
        }
        None => {
            let Some(next_u64) = seq_to_u64(position.sequence).checked_add(1) else {
                return Ok(None);
            };
            Bound::Included(next_u64.to_be_bytes().to_vec())
        }
    };
    let upper = match seq_to_u64(upper_seq).checked_add(1) {
        Some(next_u64) => Bound::Excluded(next_u64.to_be_bytes().to_vec()),
        None => Bound::Unbounded,
    };
    Ok(Some((lower, upper)))
}

/// Runs a bounded `changed_since` scan over `TREE_FEED` on a `Snap` (`<= BE(upper_seq)`).
pub fn changed_since_snap(
    snap: &mut Snap<'_>,
    type_ids: &[u16],
    position: &ChangedPosition,
    upper_seq: Seq,
    limit: usize,
    known_trimmed_through: Option<Seq>,
) -> Result<ChangedEntities, HardwoodError> {
    if limit == 0 {
        return Err(HardwoodError::InvalidArgument("changedSince limit must be > 0".to_owned()));
    }
    position.read_through()?;
    let deleted_through = read_feed_deleted_through_snap(snap)?;
    if position_is_pruned(position, deleted_through)
        || known_trimmed_through.is_some_and(|trimmed| position.sequence <= trimmed)
    {
        return Ok(ChangedEntities {
            ids: Vec::new(),
            sequences: Vec::new(),
            destroyed: Vec::new(),
            done: true,
            next: position.clone(),
            complete: false,
        });
    }
    scan_feed_bounded(
        |range, chunk_limit| Ok(snap.scan(TREE_FEED, range, false, chunk_limit)?),
        type_ids,
        position,
        upper_seq,
        limit,
    )
}

/// Runs a bounded `changed_since` scan over `TREE_FEED` inside an open `Tx` (`<= BE(upper_seq)`).
///
/// Never calls `Db::changes()` (avoids `RefCell<Hold>` double-borrow inside `Db::write`), relying
/// on `meta["feed_deleted_through"]`, the store's monotonic cached `known_trimmed_through` and `Tx::holds`.
pub fn changed_since_tx(
    tx: &mut Tx<'_, '_>,
    type_ids: &[u16],
    position: &ChangedPosition,
    upper_seq: Seq,
    limit: usize,
    known_trimmed_through: Option<Seq>,
) -> Result<ChangedEntities, HardwoodError> {
    if limit == 0 {
        return Err(HardwoodError::InvalidArgument("changedSince limit must be > 0".to_owned()));
    }
    let read_through = position.read_through()?;
    let deleted_through = read_feed_deleted_through_tx(tx)?;
    if position_is_pruned(position, deleted_through)
        || known_trimmed_through.is_some_and(|trimmed| position.sequence <= trimmed)
        || !tx.holds(read_through)?
    {
        return Ok(ChangedEntities {
            ids: Vec::new(),
            sequences: Vec::new(),
            destroyed: Vec::new(),
            done: true,
            next: position.clone(),
            complete: false,
        });
    }
    scan_feed_bounded(
        |range, chunk_limit| Ok(tx.scan(TREE_FEED, range, false, chunk_limit)?),
        type_ids,
        position,
        upper_seq,
        limit,
    )
}

fn scan_feed_bounded(
    mut scan: impl FnMut(&KeyRange, usize) -> Result<Vec<hardwood::Row>, HardwoodError>,
    type_ids: &[u16],
    position: &ChangedPosition,
    upper_seq: Seq,
    limit: usize,
) -> Result<ChangedEntities, HardwoodError> {
    let mask = FeedTypeMask::from_slice(type_ids);
    let bounds = position_bounds(position, upper_seq)?;
    // Never rewind `next` below what the reader has.
    let ahead = position.read_through()? > upper_seq;
    let end_next = if ahead { position.clone() } else { ChangedPosition::at(upper_seq) };
    let Some((mut lower, upper)) = bounds else {
        return Ok(ChangedEntities {
            ids: Vec::new(),
            sequences: Vec::new(),
            destroyed: Vec::new(),
            done: true,
            next: end_next,
            complete: !ahead,
        });
    };
    if mask.is_empty() {
        return Ok(ChangedEntities {
            ids: Vec::new(),
            sequences: Vec::new(),
            destroyed: Vec::new(),
            done: true,
            next: end_next,
            complete: true,
        });
    }

    let mut ids = Vec::new();
    let mut sequences = Vec::new();
    let mut destroyed = Vec::new();
    let mut emitted = 0usize;
    let mut last_emitted: Option<(Seq, u16, String)> = None;
    let chunk_size = FEED_SCAN_CHUNK.max(limit.min(512));

    loop {
        let range = (lower, upper.clone());
        let rows = scan(&range, chunk_size)?;
        let got = rows.len();
        if got == 0 {
            break;
        }
        let last_raw_key = rows[got - 1].0.clone();
        for (raw_k, raw_v) in rows {
            let (seq, type_id, entity_id) = decode_feed_key(&raw_k)?;
            let is_destroyed = decode_feed_value(&raw_v)?;
            if !mask.contains(type_id) {
                continue;
            }
            if emitted >= limit {
                // At least one more matching entry exists beyond `limit`: return continuation key.
                let (next_seq, next_tid, next_eid) = last_emitted.expect("limit > 0 implies emitted >= 1");
                return Ok(ChangedEntities {
                    ids,
                    sequences,
                    destroyed,
                    done: false,
                    next: ChangedPosition {
                        sequence: next_seq,
                        key: Some(ContinuationKey::format(next_tid, upper_seq, &next_eid)),
                    },
                    complete: true,
                });
            }
            let owned_id = entity_id.to_owned();
            if is_destroyed {
                destroyed.push(owned_id.clone());
            } else {
                ids.push(owned_id.clone());
                sequences.push(seq);
            }
            last_emitted = Some((seq, type_id, owned_id));
            emitted += 1;
        }
        if got < chunk_size {
            break;
        }
        lower = Bound::Excluded(last_raw_key);
    }

    Ok(ChangedEntities { ids, sequences, destroyed, done: true, next: end_next, complete: true })
}

/// Prunes all `TREE_FEED` entries strictly before `cursor_floor` (`< BE(cursor_floor)`) inside an
/// open write transaction and raises `meta["feed_deleted_through"]` to the highest `Seq` actually
/// deleted (no-op if no entries exist below `cursor_floor`).
///
/// Preserves any in-commit continuation entries at `cursor_floor` itself.
pub fn prune_feed_below_tx(tx: &mut Tx<'_, '_>, cursor_floor: Seq) -> Result<Option<Seq>, HardwoodError> {
    if cursor_floor == Seq::NONE {
        return Ok(None);
    }
    let upper = Bound::Excluded(seq_to_be_bytes(cursor_floor).to_vec());
    let range = (Bound::Unbounded, upper);
    let highest = tx.scan(TREE_FEED, &range, true, 1)?;
    let Some((highest_raw_key, _)) = highest.into_iter().next() else {
        return Ok(None);
    };
    let (highest_deleted_seq, _, _) = decode_feed_key(&highest_raw_key)?;
    let deleted = tx.delete_range(TREE_FEED, &range)?;
    if deleted == 0 {
        return Ok(None);
    }
    let existing = read_feed_deleted_through_tx(tx)?;
    let new_watermark = existing.max(highest_deleted_seq);
    if new_watermark > existing {
        tx.put(TREE_META, META_FEED_DELETED_THROUGH, &seq_to_be_bytes(new_watermark))?;
    }
    Ok(Some(highest_deleted_seq))
}

enum MaintTxErr {
    NoOp,
    Store(HardwoodError),
}

impl From<HardwoodError> for MaintTxErr {
    fn from(err: HardwoodError) -> Self {
        Self::Store(err)
    }
}

impl From<hardwood::Error> for MaintTxErr {
    fn from(err: hardwood::Error) -> Self {
        Self::Store(HardwoodError::from(err))
    }
}

/// Borrowed only by snapshots and pre-upgrade units. An open writer must
/// use the last observed trim instead of borrowing the journal again.
#[derive(Clone, Copy)]
pub(crate) struct FeedJournal<'a> {
    pub(crate) db: &'a Db,
    pub(crate) trimmed: &'a Mutex<Option<Seq>>,
    pub(crate) last: &'a LastReading,
}

impl FeedJournal<'_> {
    fn floor(self) -> Result<Seq, HardwoodError> {
        let floor = self.db.changes_floor()?;
        // The cache is inclusive. A continuation at the floor is still valid.
        if let Some(through) = seq_to_u64(floor).checked_sub(1) {
            let mut known = self.trimmed.lock().unwrap_or_else(|e| e.into_inner());
            *known = (*known).max(Some(u64_to_seq(through)));
        }
        Ok(floor)
    }

    /// The newest position no reader can go on from, `since` among them if it is one: the journal no longer holds the
    /// commits after it, or a recovery lost the commit it names. What the reader took from a lost commit was taken
    /// back, and no later commit tells it so.
    pub(crate) fn unreadable_through(self, since: Seq) -> Result<Option<Seq>, HardwoodError> {
        let known = *self.trimmed.lock().unwrap_or_else(|e| e.into_inner());
        if known.is_some_and(|t| since <= t) || since == self.db.committed() {
            return Ok(known);
        }
        self.floor()?;
        let known = *self.trimmed.lock().unwrap_or_else(|e| e.into_inner());
        if known.is_some_and(|t| since <= t) || self.last.holds(self.db, since)? {
            return Ok(known);
        }
        Ok(Some(since))
    }
}

impl HardwoodStore {
    /// Read-only media have no journal. They rely on the durable feed watermark.
    pub(crate) fn feed_unreadable_through(&self, position: &ChangedPosition) -> Result<Option<Seq>, HardwoodError> {
        match self.feed_journal()? {
            Some(journal) => journal.unreadable_through(position.read_through()?),
            None => Ok(None),
        }
    }

    /// Reads a bounded `changedSince` page outside `Db::write`, combining
    /// `meta["feed_deleted_through"]` with `hardwood`'s journal retention check (`Db::changes_floor()`
    /// + monotonic `known_trimmed_through`).
    pub fn changed_since(
        &self,
        type_ids: &[u16],
        position: &ChangedPosition,
        limit: usize,
    ) -> Result<ChangedEntities, HardwoodError> {
        if limit == 0 {
            return Err(HardwoodError::InvalidArgument("changedSince limit must be > 0".to_owned()));
        }
        // Check retention outside the writer, including the initial position after a trim.
        let unreadable = self.feed_unreadable_through(position)?;
        // A position ahead of the snapshot, of a commit that a recovery lost for example, is incomplete.
        let (page, _) = self.read(|snap| {
            let newest = snap.seq()?;
            changed_since_snap(snap, type_ids, position, newest, limit, unreadable)
        })?;
        Ok(page)
    }

    /// Part-2 maintenance pruner (`api-decisions.md` §14 item 4). An abandoned cursor
    /// cannot protect rows older than the journal. Only an entirely unpinned feed
    /// can lose additional rows to the cap. Always prune whole commits.
    pub fn prune_unretained_feed_maint(&self, unpinned_max_rows: Option<u64>) -> Result<Option<Seq>, HardwoodError> {
        let Some(plan) = self.plan_feed_prune(unpinned_max_rows)? else { return Ok(None) };
        plan.apply()
    }

    fn plan_feed_prune(&self, unpinned_max_rows: Option<u64>) -> Result<Option<FeedPrune<'_>>, HardwoodError> {
        let Some(journal) = self.feed_journal()? else { return Ok(None) };
        let floor = journal.floor()?;
        let (plan, _) = self.read(|snap| {
            let count = snap.count(TREE_FEED)?;
            if count == 0 {
                return Ok::<_, HardwoodError>(None);
            }
            if let Some(max_rows) = unpinned_max_rows
                && count > max_rows
                && snap.scan(TREE_META, &cursor_env_range(), false, 1)?.is_empty()
                && let Some((key, _)) = snap.select(TREE_FEED, count - max_rows - 1)?
            {
                // Choose the last excess row from the same snapshot as the count.
                // Round out to its commit boundary, including for a zero cap.
                let last = decode_feed_key(&key)?.0;
                let cap = u64_to_seq(seq_to_u64(last).saturating_add(1));
                return Ok(Some(FeedPrune { store: self, floor, unpinned: Some(cap) }));
            }
            // No writer acquisition for a retained feed, even with a stale cursor.
            if floor != Seq::NONE
                && let Some((key, _)) = snap.select(TREE_FEED, 0)?
                && decode_feed_key(&key)?.0 < floor
            {
                return Ok(Some(FeedPrune { store: self, floor, unpinned: None }));
            }
            Ok(None)
        })?;
        Ok(plan)
    }
}

/// The journal floor can only advance. A cap chosen without cursors is
/// conditional until the writer rechecks the cursor catalog.
struct FeedPrune<'a> {
    store: &'a HardwoodStore,
    floor: Seq,
    unpinned: Option<Seq>,
}

impl FeedPrune<'_> {
    fn apply(self) -> Result<Option<Seq>, HardwoodError> {
        // Store::write checks the replacement fence. A newly registered cursor
        // cancels only the cap. A concurrent prune can leave no work at all.
        match self.store.write(|tx| {
            tx.maintains()?;
            let effective_cutoff = match self.unpinned {
                Some(cap) if tx.scan(TREE_META, &cursor_env_range(), false, 1)?.is_empty() => self.floor.max(cap),
                _ => self.floor,
            };
            match prune_feed_below_tx(tx, effective_cutoff)? {
                Some(highest_deleted) => Ok(highest_deleted),
                None => Err(MaintTxErr::NoOp),
            }
        }) {
            Ok((pruned, _commit)) => Ok(Some(pruned)),
            Err(MaintTxErr::NoOp) => Ok(None),
            Err(MaintTxErr::Store(err)) => Err(err),
        }
    }
}

#[cfg(test)]
#[cfg(not(loom))]
mod tests {
    use super::*;

    fn append(store: &HardwoodStore, ids: &[&str]) -> Seq {
        let entries: Vec<_> =
            ids.iter().map(|id| FeedDeltaEntry { entity_id: (*id).to_owned(), type_id: 1, destroyed: false }).collect();
        let (_, commit) = store
            .write(|tx| {
                let seq = crate::tx_commit_seq(tx)?;
                write_feed_entries_tx(tx, seq, &entries)
            })
            .unwrap();
        commit.seq
    }

    // Hardwood reads only the newest contiguous run of journal segments. An empty
    // run puts the floor at the committed head without writing multiple 16 MiB segments.
    // Leave the live segment intact so the store can still read its current snapshot.
    fn expose_only_head(dir: &std::path::Path) {
        use std::io::{Read, Write};

        let mut header = [0; crate::layout::HARDWOOD_JOURNAL_HEADER_BYTES];
        std::fs::File::open(dir.join("journal-0000000000000000")).unwrap().read_exact(&mut header).unwrap();
        header[32..40].copy_from_slice(&3u64.to_le_bytes());
        let crc = crate::layout::crc32c_castagnoli(&header[..40]);
        header[40..].copy_from_slice(&crc.to_le_bytes());
        std::fs::File::create_new(dir.join("journal-0000000000000003")).unwrap().write_all(&header).unwrap();
    }

    #[test]
    fn a_position_at_a_lost_commit_is_told_from_one_that_the_journal_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let [first, old] = ["first", "old"].map(|id| append(&store, &[id]));
        store.close();
        let store = HardwoodStore::open(dir.path()).unwrap();
        append(&store, &["new"]);
        *store.feed_journal().unwrap().unwrap().trimmed.lock().unwrap() = Some(first);

        let unreadable = |at| store.feed_unreadable_through(&ChangedPosition::at(at)).unwrap();
        assert_eq!(unreadable(first), Some(first));
        assert_eq!(unreadable(old), Some(first), "the journal has all that came after it");
        // The first session never got that far, so far as the history goes.
        let lost = Seq::new(old.epoch(), old.place() + 1);
        assert_eq!(unreadable(lost), Some(lost));
        store.close();
    }

    #[test]
    fn deferred_maintenance_waits_for_a_published_write() {
        use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite};

        use crate::HardwoodKvStore;

        for begin in [HardwoodKvStore::begin_write, HardwoodKvStore::begin_lazy_write] {
            let dir = tempfile::tempdir().unwrap();
            let raw = HardwoodStore::open(dir.path()).unwrap();
            append(&raw, &["first"]);
            let head = append(&raw, &["second"]);
            let store = HardwoodKvStore::open(dir.path(), false).unwrap();
            expose_only_head(dir.path());
            store.start_feed_maintenance(true).unwrap();
            let deleted_through = || {
                // The actor replies to a commit before it runs maintenance. Queue
                // a command behind it so the watermark check cannot race the pass.
                store.replaced_elsewhere().unwrap();
                raw.read(read_feed_deleted_through_snap).unwrap().0
            };
            let empty = begin(&store).unwrap().commit().unwrap();
            assert_eq!(u64_to_seq(empty.txnid), head);
            assert_eq!(deleted_through(), Seq::NONE);

            let mut tx = begin(&store).unwrap();
            let meta = tx.open_subdb("meta", DbFlags::DEFAULT).unwrap();
            tx.put(meta, b"key", b"value").unwrap();
            tx.commit().unwrap();
            assert_eq!(deleted_through(), head);
        }
    }

    #[test]
    fn changed_since_refreshes_unknown_positions_and_preserves_a_continuation_at_the_floor() {
        let dir = tempfile::tempdir().unwrap();
        let writer = HardwoodStore::open(dir.path()).unwrap();
        let first = append(&writer, &["a"]);
        let reader = HardwoodStore::open_existing(dir.path()).unwrap();
        let middle = append(&writer, &["b"]);
        let head = append(&writer, &["c", "d"]);
        let page = reader.changed_since(&[1], &ChangedPosition::at(middle), 1).unwrap();
        assert_eq!(page.ids, ["c"]);
        assert_eq!(page.next.sequence, head);

        expose_only_head(dir.path());
        // Polling proves only the reader's last observed commit fell behind.
        assert!(reader.poll_external_changes().unwrap().changes.is_none());
        assert_eq!(reader.known_trimmed_through(), Some(first));
        assert!(!reader.changed_since(&[1], &ChangedPosition::at(first), 1).unwrap().complete);
        let rest = reader.changed_since(&[1], &page.next, 1).unwrap();
        assert!(rest.complete && rest.done);
        assert_eq!(rest.ids, ["d"]);
        assert_eq!(reader.known_trimmed_through(), Some(first), "both positions were already decidable");

        let stale = reader.changed_since(&[1], &ChangedPosition::at(middle), 1).unwrap();
        assert!(!stale.complete);
        assert_eq!(stale.next, ChangedPosition::at(middle));
        assert_eq!(reader.known_trimmed_through(), Some(middle));
    }

    #[test]
    fn a_cursor_registered_between_planning_and_writing_cancels_only_the_cap() {
        use crate::{CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, advance_cursor_tx};

        for trimmed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = HardwoodStore::open(dir.path()).unwrap();
            let first = append(&store, &["a"]);
            append(&store, &["b"]);
            if trimmed {
                expose_only_head(dir.path());
            }

            let plan = store.plan_feed_prune(Some(0)).unwrap().unwrap();
            let spec = CursorAdvanceSpec {
                position: CursorPositionTarget::Concrete(ChangedPosition::at(first)),
                pass: CursorPassTarget::None,
                version: 1,
            };
            let (_, registered) = store.write(|tx| advance_cursor_tx(tx, "new", None, &spec)).unwrap();
            assert_eq!(plan.apply().unwrap(), trimmed.then_some(first));
            assert_eq!(
                store.read(|snap| snap.count(TREE_FEED).map_err(HardwoodError::from)).unwrap().0,
                if trimmed { 1 } else { 2 }
            );
            if !trimmed {
                assert_eq!(store.committed().unwrap(), registered.seq, "a cancelled pass publishes nothing");
            }
        }
    }

    #[test]
    fn stale_cursor_allows_only_the_prefix_strictly_below_the_journal_floor_to_be_pruned() {
        use crate::{CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, advance_cursor_tx};

        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let old = append(&store, &["a"]);
        let spec =
            CursorAdvanceSpec { position: CursorPositionTarget::ReadsFrom, pass: CursorPassTarget::None, version: 1 };
        store.write(|tx| advance_cursor_tx(tx, "projection", None, &spec)).unwrap();
        let head = append(&store, &["b", "c"]);
        assert_eq!(store.prune_unretained_feed_maint(Some(0)).unwrap(), None);
        assert_eq!(store.committed().unwrap(), head);

        expose_only_head(dir.path());
        assert_eq!(store.prune_unretained_feed_maint(Some(0)).unwrap(), Some(old));
        assert_eq!(store.read(read_feed_deleted_through_snap).unwrap().0, old);
        let (kept, _) =
            store.read(|snap| changed_since_snap(snap, &[1], &ChangedPosition::at(old), head, 2, None)).unwrap();
        assert_eq!(kept.ids, ["b", "c"]);
    }

    #[test]
    fn oldest_row_at_the_floor_does_not_acquire_the_writer() {
        let dir = tempfile::tempdir().unwrap();
        let stale = HardwoodStore::open(dir.path()).unwrap();
        let writer = HardwoodStore::open_existing(dir.path()).unwrap();
        writer.write_replacement(|_, _| Ok::<_, HardwoodError>(())).unwrap();
        append(&writer, &["at-floor"]);
        expose_only_head(dir.path());

        // The replacement fence would reject a write, even one that ultimately deletes nothing.
        assert_eq!(stale.prune_unretained_feed_maint(None).unwrap(), None);
        assert!(matches!(stale.prune_unretained_feed_maint(Some(0)), Err(HardwoodError::DataReplaced { .. })));
    }

    #[test]
    fn unpinned_cap_cannot_retain_more_history_than_the_journal() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        append(&store, &["a"]);
        let middle = append(&store, &["b"]);
        append(&store, &["c"]);
        expose_only_head(dir.path());
        // The cap alone would remove only "a".
        assert_eq!(store.prune_unretained_feed_maint(Some(2)).unwrap(), Some(middle));
    }

    #[test]
    fn unpinned_cap_selects_the_last_excess_row_and_removes_its_entire_commit() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        append(&store, &["a", "b"]);
        let middle = append(&store, &["c"]);
        let head = append(&store, &["d", "e"]);

        assert_eq!(store.prune_unretained_feed_maint(Some(5)).unwrap(), None);
        assert_eq!(store.committed().unwrap(), head);
        assert_eq!(store.prune_unretained_feed_maint(Some(2)).unwrap(), Some(middle));
        let page = store.changed_since(&[1], &ChangedPosition::at(middle), 1).unwrap();
        assert_eq!(page.ids, ["d"]);
        assert!(!page.done);
        assert_eq!(store.prune_unretained_feed_maint(Some(1)).unwrap(), Some(head));
        assert!(!store.changed_since(&[1], &page.next, 1).unwrap().complete);
        assert_eq!(store.prune_unretained_feed_maint(Some(0)).unwrap(), None);
    }

    #[test]
    fn feed_type_mask_key_value_and_continuation_codec_boundaries() {
        let empty = FeedTypeMask::from_slice(&[]);
        assert!(empty.is_empty());
        assert!(!empty.contains(0));
        assert!(!empty.contains(128));

        // Duplicate & out-of-order IDs across `< 128` (`0`, `1`, `127`) and `>= 128` (`500`, `128`, `u16::MAX`):
        let mask = FeedTypeMask::from_slice(&[0, 1, 1, 127, 127, 500, 128, u16::MAX, 128]);
        assert!(!mask.is_empty());
        for expected in [0, 1, 127, 128, 500, u16::MAX] {
            assert!(mask.contains(expected), "mask must contain {expected}");
        }
        for absent in [2, 126, 129, 499, u16::MAX - 1] {
            assert!(!mask.contains(absent), "mask must not contain {absent}");
        }
        let low_only = FeedTypeMask::from_slice(&[1]);
        assert!(!low_only.is_empty());
        assert!(low_only.contains(1));
        assert!(!low_only.contains(128));
        let high_only = FeedTypeMask::from_slice(&[128]);
        assert!(!high_only.is_empty());
        assert!(!high_only.contains(127));
        assert!(high_only.contains(128));

        let seq = Seq::new(3, 7);
        let k = encode_feed_key(seq, 0x1234, "note:1");
        assert_eq!(decode_feed_key(&k).unwrap(), (seq, 0x1234, "note:1"));
        let empty_eid = encode_feed_key(seq, 1, "");
        assert_eq!(empty_eid.len(), 10);
        assert_eq!(decode_feed_key(&empty_eid).unwrap(), (seq, 1, ""));
        assert!(matches!(decode_feed_key(&empty_eid[..9]), Err(HardwoodError::Corrupted(_))));
        let mut bad_utf8 = empty_eid.clone();
        bad_utf8.push(0xFF);
        assert!(matches!(decode_feed_key(&bad_utf8), Err(HardwoodError::Corrupted(_))));

        assert!(decode_feed_value(&encode_feed_value(true)).unwrap());
        assert!(!decode_feed_value(&encode_feed_value(false)).unwrap());
        assert!(matches!(decode_feed_value(&[]), Err(HardwoodError::Corrupted(_))));
        assert!(matches!(decode_feed_value(&[FLAG_CHANGED, 0]), Err(HardwoodError::Corrupted(_))));
        assert!(matches!(decode_feed_value(&[0x00]), Err(HardwoodError::Corrupted(_))));
        assert!(matches!(decode_feed_value(&[0x03]), Err(HardwoodError::Corrupted(_))));

        let read_at = Seq::new(3, 0x2a);
        let cont = ContinuationKey::format(0x00ab, read_at, "ent:@99");
        assert_eq!(cont, "00ab@000000030000002a:ent:@99");
        let parsed = |type_id, read_at, entity_id| ContinuationKey { type_id, read_at, entity_id };
        assert_eq!(ContinuationKey::parse(&cont).unwrap(), parsed(0x00ab, read_at, "ent:@99"));
        assert_eq!(ContinuationKey::parse("0001@000000030000002a:").unwrap(), parsed(1, read_at, ""));
        for bad in [
            "",
            "0001",
            "000g:a",
            "+001:a",
            "-001:a",
            "0001:a",
            "0001x",
            "0001-a",
            "1:a",
            "00001:a",
            "0001@:a",
            "0001@2a:a",
            "0001@+00000030000002a:a",
            "@000000030000002a:a",
            "0001@000000030000002a",
        ] {
            assert!(
                matches!(ContinuationKey::parse(bad), Err(HardwoodError::InvalidArgument(_))),
                "bad continuation key {bad:?} must fail"
            );
        }

        // Upfront continuation-key validation in `HardwoodStore::changed_since`, `changed_since_snap`,
        // and `changed_since_tx` even when `position.sequence` is ahead of `upper_seq` or pruned!
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let future_bad = ChangedPosition { sequence: Seq::new(99, 99), key: Some("bad-key".into()) };
        assert!(matches!(store.changed_since(&[1], &future_bad, 10), Err(HardwoodError::InvalidArgument(_))));
        let snap_err = store
            .read(|snap| changed_since_snap(snap, &[1], &future_bad, Seq::NONE, 10, Some(Seq::new(99, 99))))
            .unwrap_err();
        assert!(matches!(snap_err, HardwoodError::InvalidArgument(_)));
        let tx_err = store
            .write(|tx| changed_since_tx(tx, &[1], &future_bad, Seq::NONE, 10, Some(Seq::new(99, 99))))
            .unwrap_err();
        assert!(matches!(tx_err, HardwoodError::InvalidArgument(_)));
        store.close();
    }

    #[test]
    fn a_read_in_a_write_continues_within_the_newest_commit_it_may_see() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        append(&store, &["a"]);
        let head = append(&store, &["b", "c", "d"]);
        let read = |position: &ChangedPosition, upper| {
            store.write(|tx| changed_since_tx(tx, &[1], position, upper, 1, None)).unwrap().0
        };
        let first = read(&ChangedPosition::at(Seq::new(head.epoch(), head.place() - 1)), head);
        assert_eq!((first.ids.as_slice(), first.done, first.complete), (["b".to_owned()].as_slice(), false, true));
        let second = read(&first.next, head);
        assert_eq!((second.ids.as_slice(), second.done, second.complete), (["c".to_owned()].as_slice(), false, true));
        let last = read(&second.next, head);
        assert_eq!((last.ids.as_slice(), last.done, last.complete), (["d".to_owned()].as_slice(), true, true));
        assert_eq!(last.next, ChangedPosition::at(head));
    }

    #[test]
    fn a_read_in_a_write_is_incomplete_from_where_the_journal_or_the_feed_was_trimmed() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let commits = ["a", "b", "c", "d"].map(|id| append(&store, &[id]));
        let read = |position: Seq, trimmed: Option<Seq>| {
            let position = ChangedPosition::at(position);
            let page = store.write(|tx| changed_since_tx(tx, &[1], &position, commits[3], 10, trimmed)).unwrap().0;
            assert!(page.complete || (page.ids.is_empty() && page.next == position), "{page:?}");
            page.complete.then_some(page.ids)
        };
        assert_eq!(read(commits[1], None).unwrap(), ["c", "d"]);
        assert_eq!(read(commits[1], Some(commits[0])).unwrap(), ["c", "d"]);
        assert_eq!(read(commits[1], Some(commits[1])), None);
        assert_eq!(read(commits[1], Some(commits[2])), None);

        // The feed itself lost the rows of the first two commits.
        store.write(|tx| prune_feed_below_tx(tx, commits[2])).unwrap();
        assert_eq!(read(commits[0], None), None);
        assert_eq!(read(commits[1], None).unwrap(), ["c", "d"]);
    }

    #[test]
    fn a_position_behind_the_pruned_feed_is_given_back_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let commits = ["a", "b", "c", "d"].map(|id| append(&store, &[id]));
        store.write(|tx| prune_feed_below_tx(tx, commits[2])).unwrap();
        let behind = store.changed_since(&[1], &ChangedPosition::at(commits[0]), 10).unwrap();
        assert!(!behind.complete && behind.done && behind.ids.is_empty());
        assert_eq!(behind.next, ChangedPosition::at(commits[0]), "it may not pass for a position that was read up to");
        let kept = store.changed_since(&[1], &ChangedPosition::at(commits[1]), 10).unwrap();
        assert_eq!((kept.complete, kept.ids), (true, vec!["c".to_owned(), "d".to_owned()]));
        assert_eq!(kept.next, ChangedPosition::at(store.committed().unwrap()));
    }

    #[test]
    fn a_scan_ends_at_the_first_chunk_that_is_not_full() {
        // By how many rows there are: how many chunks are asked for.
        let full = FEED_SCAN_CHUNK;
        for (count, chunks) in
            [(0, 1), (1, 1), (full - 1, 1), (full, 2), (full + 1, 2), (2 * full, 3), (2 * full + 5, 3)]
        {
            let rows: Vec<hardwood::Row> = (0..count)
                .map(|n| (encode_feed_key(Seq::new(1, 2), 1, &format!("{n:04}")), encode_feed_value(false).to_vec()))
                .collect();
            let mut asked = 0;
            let scan = |(lower, _): &KeyRange, limit: usize| {
                asked += 1;
                let from = match lower {
                    Bound::Excluded(last) => rows.partition_point(|(key, _)| key <= last),
                    _ => 0,
                };
                Ok(rows[from..].iter().take(limit).cloned().collect())
            };
            let position = ChangedPosition::at(Seq::new(1, 1));
            let limit = FEED_SCAN_CHUNK;
            let page = scan_feed_bounded(scan, &[1], &position, Seq::new(1, 2), limit).unwrap();
            assert_eq!(page.ids.len(), count.min(limit), "{count} rows");
            assert_eq!(page.done, count <= limit, "{count} rows");
            // One that finds more than the limit ends there.
            assert_eq!(asked, if count > limit { 2 } else { chunks }, "{count} rows");
        }
    }

    #[test]
    fn a_prune_moves_the_mark_of_what_was_deleted_only_forward() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let commits = ["a", "b", "c"].map(|id| append(&store, &[id]));
        let again = |seq: Seq| {
            let entry = FeedDeltaEntry { entity_id: "again".to_owned(), type_id: 1, destroyed: false };
            store.write(|tx| write_feed_entries_tx(tx, seq, &[entry])).unwrap();
        };
        let prune = || {
            let before = store.committed().unwrap();
            let (deleted, _) = store.write(|tx| prune_feed_below_tx(tx, commits[2])).unwrap();
            let changes = store.changes(before).unwrap().unwrap();
            let marked = changes.iter().any(|(_, ranges)| ranges.of_trees().any(|(tree, _)| tree == TREE_META));
            (deleted, store.read(read_feed_deleted_through_snap).unwrap().0, marked)
        };
        assert_eq!(prune(), (Some(commits[1]), commits[1], true));
        assert_eq!(prune(), (None, commits[1], false));
        for seq in [commits[0], commits[1]] {
            again(seq);
            assert_eq!(prune(), (Some(seq), commits[1], false), "the mark says so already");
        }
    }
}
