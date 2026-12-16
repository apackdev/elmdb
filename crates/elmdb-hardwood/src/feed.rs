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

use hardwood::{Seq, Snap, Tx};

use crate::error::HardwoodError;
use crate::layout::{
    META_FEED_DELETED_THROUGH, TREE_FEED, TREE_META, seq_from_be_bytes, seq_to_be_bytes, seq_to_u64, u64_to_seq,
};
use crate::store::HardwoodStore;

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
    /// Optional in-commit `"{type_id:04x}:{entity_id}"` continuation key when a single commit spans pages.
    pub key: Option<String>,
}

impl ChangedPosition {
    #[must_use]
    pub const fn at(sequence: Seq) -> Self {
        Self { sequence, key: None }
    }
}

/// Page returned by `changed_since` (`api-decisions.md` §14 `ChangedEntities`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangedEntities {
    /// Non-destroyed mutated entity IDs in `(Seq, TypeId, entity_id)` order.
    pub ids: Vec<String>,
    /// Commit `Seq` corresponding 1-to-1 with `ids`.
    pub sequences: Vec<Seq>,
    /// Destroyed entity IDs in `(Seq, TypeId, entity_id)` order.
    pub destroyed: Vec<String>,
    /// `true` when no further matching changes exist up to the snapshot boundary.
    pub done: bool,
    /// Position to pass to the next `changed_since` call.
    pub next: ChangedPosition,
    /// `false` if history at/after `position` was pruned or fell behind `hardwood`'s journal.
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

fn format_continuation_key(type_id: u16, entity_id: &str) -> String {
    format!("{type_id:04x}:{entity_id}")
}

pub(crate) fn parse_continuation_key(key: &str) -> Result<(u16, &str), HardwoodError> {
    let bytes = key.as_bytes();
    if bytes.len() < 5 || bytes[4] != b':' || !bytes[..4].iter().all(u8::is_ascii_hexdigit) {
        return Err(HardwoodError::InvalidArgument(format!("invalid changedSince continuation key '{key}'")));
    }
    let type_id = u16::from_str_radix(&key[..4], 16)
        .map_err(|_| HardwoodError::InvalidArgument(format!("invalid changedSince continuation key '{key}'")))?;
    Ok((type_id, &key[5..]))
}

/// Records same-commit entity deltas into `TREE_FEED` keyed by `(BE(commit_seq), BE(type_id), entity_id)`.
///
/// Deduplicates multiple mutations to the same `(type_id, entity_id)` within one commit using
/// last-write-wins (so update-then-destroy records `destroyed = true`, destroy-then-recreate of the
/// same type records `destroyed = false`, and cross-type destroy+create keeps both entries).
pub fn write_feed_entries_tx(
    tx: &mut Tx<'_>,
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
pub fn read_feed_deleted_through_tx(tx: &mut Tx<'_>) -> Result<Seq, HardwoodError> {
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
    if position.sequence > upper_seq {
        return Ok(None);
    }
    let lower = match &position.key {
        Some(k) => {
            let (tid, eid) = parse_continuation_key(k)?;
            Bound::Excluded(encode_feed_key(position.sequence, tid, eid))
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
    if let Some(ref k) = position.key {
        let _ = parse_continuation_key(k)?;
    }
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
/// on `meta["feed_deleted_through"]` and the store's monotonic cached `known_trimmed_through`.
pub fn changed_since_tx(
    tx: &mut Tx<'_>,
    type_ids: &[u16],
    position: &ChangedPosition,
    upper_seq: Seq,
    limit: usize,
    known_trimmed_through: Option<Seq>,
) -> Result<ChangedEntities, HardwoodError> {
    if limit == 0 {
        return Err(HardwoodError::InvalidArgument("changedSince limit must be > 0".to_owned()));
    }
    if let Some(ref k) = position.key {
        let _ = parse_continuation_key(k)?;
    }
    let deleted_through = read_feed_deleted_through_tx(tx)?;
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
    // Never rewind `next` below `position` when `position.sequence > upper_seq`.
    let end_next = if position.sequence > upper_seq { position.clone() } else { ChangedPosition::at(upper_seq) };
    let Some((mut lower, upper)) = bounds else {
        return Ok(ChangedEntities {
            ids: Vec::new(),
            sequences: Vec::new(),
            destroyed: Vec::new(),
            done: true,
            next: end_next,
            complete: position.sequence <= upper_seq,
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
                        key: Some(format_continuation_key(next_tid, &next_eid)),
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
pub fn prune_feed_below_tx(tx: &mut Tx<'_>, cursor_floor: Seq) -> Result<Option<Seq>, HardwoodError> {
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

enum MaintPrunePlan {
    /// Journal trimmed through at least `unretained_through`; prune all entries `<= unretained_through`
    /// even if an abandoned cursor is still pinned inside the unretained range.
    Unretained { through: Seq },
    /// Zero active cursors & feed exceeded `unpinned_max_rows`; prune entries `< cutoff_exclusive`
    /// only if zero active cursors still exist under the writer lock.
    UnpinnedCap { cutoff_exclusive: Seq },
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

impl HardwoodStore {
    /// Reads a bounded `changedSince` page outside `Db::write`, combining
    /// `meta["feed_deleted_through"]` with `hardwood`'s journal retention check (`Db::changes(P)`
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
        if let Some(ref k) = position.key {
            let _ = parse_continuation_key(k)?;
        }
        // Check hardwood journal retention outside `Db::write` (including `Seq::NONE`, since
        // `Hold::changes(Seq::NONE)` returns `None` once segment 0 is trimmed).
        if !self.check_journal_retains(position.sequence)? {
            return Ok(ChangedEntities {
                ids: Vec::new(),
                sequences: Vec::new(),
                destroyed: Vec::new(),
                done: true,
                next: position.clone(),
                complete: false,
            });
        }
        let trimmed = self.known_trimmed_through();
        let (mut page, snap_seq) = self.read(|snap| {
            // `snap` is snapshot-isolated at `snap_seq`, so scanning up to `u64::MAX` never
            // observes rows beyond `snap_seq`; we validate `position.sequence <= snap_seq` below.
            changed_since_snap(snap, type_ids, position, u64_to_seq(u64::MAX), limit, trimmed)
        })?;
        // If `position.sequence` is ahead of `snap_seq` (e.g., rolled back by crash recovery or
        // fabricated from a lost epoch), signal `complete: false` instead of rewinding `next`.
        if position.sequence > snap_seq {
            return Ok(ChangedEntities {
                ids: Vec::new(),
                sequences: Vec::new(),
                destroyed: Vec::new(),
                done: true,
                next: position.clone(),
                complete: false,
            });
        }
        if page.complete && page.done && page.next.key.is_none() {
            page.next.sequence = snap_seq;
        }
        Ok(page)
    }

    /// Checks whether `hardwood`'s retained journal still covers commits after `since`, caching
    /// only the strictly monotonic `known_trimmed_through` floor (and short-circuiting the
    /// always-retained `since == committed()` case) so background checkpoint trims are never missed.
    pub(crate) fn check_journal_retains(&self, since: Seq) -> Result<bool, HardwoodError> {
        if self.known_trimmed_through().is_some_and(|t| since <= t) {
            return Ok(false);
        }
        if self.is_read_only() {
            // `hardwood::ReadOnly` holds a point-in-time snapshot without a journal changes feed;
            // rely on `META_FEED_DELETED_THROUGH` inside `changed_since_snap` without poisoning
            // `known_trimmed_through`.
            return Ok(true);
        }
        if since == self.committed()? {
            return Ok(true);
        }
        match self.changes(since)? {
            Some(_) => Ok(true),
            None => {
                self.record_trimmed_through(since);
                Ok(false)
            }
        }
    }

    /// Part-2 maintenance pruner (`api-decisions.md` §14 item 4): removes `TREE_FEED` entries
    /// whose commits have fallen behind `hardwood`'s retained journal (or exceed
    /// `unpinned_max_rows` when zero active cursors exist) inside a **`Tx::maintains()`** write.
    ///
    /// Aborts cleanly without writing an empty commit if nothing can be pruned under the write lock.
    pub fn prune_unretained_feed_maint(&self, unpinned_max_rows: Option<u64>) -> Result<Option<Seq>, HardwoodError> {
        // 1. Inspect oldest/newest feed entry and active cursor state outside `Db::write`.
        let ((oldest_opt, newest_opt, total_rows, has_active_cursors), _) = self.read(|snap| {
            let oldest = snap.scan(TREE_FEED, &(Bound::Unbounded, Bound::Unbounded), false, 1)?;
            let oldest_seq = match oldest.into_iter().next() {
                Some((k, _)) => Some(decode_feed_key(&k)?.0),
                None => None,
            };
            let newest = snap.scan(TREE_FEED, &(Bound::Unbounded, Bound::Unbounded), true, 1)?;
            let newest_seq = match newest.into_iter().next() {
                Some((k, _)) => Some(decode_feed_key(&k)?.0),
                None => None,
            };
            let count = snap.count(TREE_FEED)?;
            let has_cursors = crate::cursors::min_active_cursor_pin_snap(snap)?.is_some();
            Ok::<_, HardwoodError>((oldest_seq, newest_seq, count, has_cursors))
        })?;

        let (Some(oldest_seq), Some(newest_seq)) = (oldest_opt, newest_opt) else {
            return Ok(None);
        };

        // 2. Determine prune plan strictly outside `Db::write` (so `self.changes()` never runs inside `write`).
        let plan = if !self.check_journal_retains(oldest_seq)? {
            // Binary-search the highest feed row index whose `Seq` is proven unretained by `changes(seq) == None`
            // so we prune the entire unretained prefix in one maintenance pass without ever evicting retained rows.
            let mut lo = 0u64;
            let mut hi = total_rows.saturating_sub(1);
            let mut highest_unretained = oldest_seq;
            while lo < hi {
                let mid = lo + (hi - lo).div_ceil(2);
                let (mid_seq_opt, _) = self.read(|snap| match snap.select(TREE_FEED, mid)? {
                    Some((k, _)) => Ok::<_, HardwoodError>(Some(decode_feed_key(&k)?.0)),
                    None => Ok(None),
                })?;
                let Some(mid_seq) = mid_seq_opt else {
                    hi = mid.saturating_sub(1);
                    continue;
                };
                if !self.check_journal_retains(mid_seq)? {
                    highest_unretained = highest_unretained.max(mid_seq);
                    lo = mid;
                } else {
                    hi = mid.saturating_sub(1);
                }
            }
            Some(MaintPrunePlan::Unretained { through: highest_unretained })
        } else if !has_active_cursors
            && let Some(max_rows) = unpinned_max_rows
            && total_rows > max_rows
        {
            let cutoff_exclusive = if max_rows == 0 {
                Some(u64_to_seq(seq_to_u64(newest_seq).saturating_add(1)))
            } else {
                let drop_count = total_rows - max_rows;
                let (pivot_opt, _) = self.read(|snap| match snap.select(TREE_FEED, drop_count)? {
                    Some((k, _)) => Ok::<_, HardwoodError>(Some(decode_feed_key(&k)?.0)),
                    None => Ok(None),
                })?;
                match pivot_opt {
                    Some(pivot_seq) if pivot_seq > oldest_seq => Some(pivot_seq),
                    // If a single commit at `oldest_seq` has more rows than `max_rows`, drop `oldest_seq`.
                    Some(_) => Some(u64_to_seq(seq_to_u64(oldest_seq).saturating_add(1))),
                    // Concurrent prune/clear already shrank `TREE_FEED` below `drop_count`: re-evaluate next pass.
                    None => None,
                }
            };
            cutoff_exclusive.map(|c| MaintPrunePlan::UnpinnedCap { cutoff_exclusive: c })
        } else {
            None
        };

        let Some(plan) = plan else {
            return Ok(None);
        };

        // 3. Apply prune inside a `Tx::maintains()` write; abort with `NoOp` if nothing is deleted
        //    under the writer lock (zero spurious empty maintenance commits).
        match self.write(|tx| {
            tx.maintains()?;
            let effective_cutoff = match plan {
                MaintPrunePlan::Unretained { through } => {
                    // Entries `<= through` are already gone from hardwood's journal, so prune them
                    // unconditionally even if an abandoned cursor is pinned at or below `through`.
                    u64_to_seq(seq_to_u64(through).saturating_add(1))
                }
                MaintPrunePlan::UnpinnedCap { cutoff_exclusive } => {
                    // Unpinned cap only applies when zero active cursors exist: abort if a cursor
                    // was registered concurrently so we never evict rows retained for an active cursor.
                    if crate::cursors::min_active_cursor_pin_tx(tx)?.is_some() {
                        return Err(MaintTxErr::NoOp);
                    }
                    cutoff_exclusive
                }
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

        let cont = format_continuation_key(0x00ab, "ent:99");
        assert_eq!(cont, "00ab:ent:99");
        assert_eq!(parse_continuation_key(&cont).unwrap(), (0x00ab, "ent:99"));
        assert_eq!(parse_continuation_key("0001:").unwrap(), (1, ""));
        for bad in ["", "0001", "000g:a", "+001:a", "-001:a", "0001x", "0001-a"] {
            assert!(
                matches!(parse_continuation_key(bad), Err(HardwoodError::InvalidArgument(_))),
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
}
