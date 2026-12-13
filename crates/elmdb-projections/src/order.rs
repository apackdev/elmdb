//! ICU Collation Order projection (1 sub-DB per index, 1-byte table tags).
//!
//! Layout inside the index's pooled `SubDbSlot`:
//! - `0x00` -> 32-byte `CollatorStamp` (SHA-256 of locale, layout, sort-key cap, and 24 probe sort keys)
//! - `0x01 || escaped_sort_key_prefix || 0x00 0x00 || cut(1B: 0|1) || EntityKey(8B BE)` -> `ext_id_utf8` (when `store_ext_id`) or `""`
//! - `0x02 || EntityKey(8B BE)` -> `ext_id_utf8` (when `store_ext_id`) or `""` (missing / null / non-string)

use std::ops::Bound;
use std::sync::Arc;

use elmdb_engine::{EntityKey, FieldId, PackedRow, SystemDbs, read_packed_row};
use elmdb_storage::{KvCursor, KvRead, LockScopeId, MetaLock, SubDbHandle};
use elmdb_wire::{CanonicalValue, ElmdbError, ErrorCode, Result};
use icu_collator::{CollationKeySink, CollatorBorrowed, CollatorPreferences, options::CollatorOptions};
use icu_locale_core::Locale;
use rustc_hash::FxHashMap;
use sha2::{Digest, Sha256};

use crate::state::KvMut;
use crate::value::encode_order_preserving_bytes;

pub const TAG_STAMP: u8 = 0x00;
pub const TAG_ORDER: u8 = 0x01;
pub const TAG_MISSING: u8 = 0x02;

/// Single-sourced sub-DB half-open byte range covering all Order index data entries (`TAG_ORDER..=TAG_MISSING`).
pub const RANGE_DATA: (&[u8], &[u8]) = (&[TAG_ORDER], &[TAG_MISSING + 1]);

/// Sort-key byte cap leaving ample headroom under LMDB's 511-byte key limit even if every byte escaped.
pub const MAX_SORT_KEY_BYTES: usize = 240;

const LAYOUT_VERSION: u32 = 2;

const PROBES: [&str; 24] = [
    "", "a", "A", "b", "z", "ab", "a b", "a-b", "é", "e\u{301}", "ö", "å", "ß", "ı", "İ", "10", "9", "α", "я", "あ",
    "カ", "中", "한", "ก",
];

pub type CollatorStamp = [u8; 32];

pub struct CachedCollator {
    pub locale: String,
    pub collator: CollatorBorrowed<'static>,
    pub stamp: CollatorStamp,
}

/// Process-wide thread-safe cache of compiled ICU collators + stamps keyed by locale string.
pub struct CollatorCache {
    inner: MetaLock<FxHashMap<String, Arc<CachedCollator>>>,
}

impl Default for CollatorCache {
    fn default() -> Self {
        Self { inner: MetaLock::new_in_scope(LockScopeId::fresh(), FxHashMap::default()) }
    }
}

impl CollatorCache {
    pub fn get_or_build(&self, locale: &str) -> Result<Arc<CachedCollator>> {
        {
            let guard = self.inner.lock();
            if let Some(c) = guard.get(locale) {
                return Ok(Arc::clone(c));
            }
        }
        let collator = build_collator(locale)?;
        let stamp = compute_stamp(locale, &collator);
        let built = Arc::new(CachedCollator { locale: locale.to_owned(), collator, stamp });
        let mut guard = self.inner.lock();
        Ok(Arc::clone(guard.entry(locale.to_owned()).or_insert(built)))
    }
}

pub fn build_collator(locale: &str) -> Result<CollatorBorrowed<'static>> {
    let prefs = if locale == "root" || locale.is_empty() {
        CollatorPreferences::default()
    } else {
        let parsed: Locale = locale
            .parse()
            .map_err(|_| ElmdbError::new(ErrorCode::InvalidSchema, format!("invalid collation locale '{locale}'")))?;
        CollatorPreferences::from(&parsed)
    };
    CollatorBorrowed::try_new(prefs, CollatorOptions::default())
        .map_err(|e| ElmdbError::new(ErrorCode::InvalidSchema, format!("unsupported collation '{locale}': {e}")))
}

struct BoundedSink {
    bytes: Vec<u8>,
    room: usize,
}

struct SinkFull;

impl CollationKeySink for BoundedSink {
    type Error = SinkFull;
    type State = ();
    type Output = ();

    fn write(&mut self, (): &mut (), bytes: &[u8]) -> std::result::Result<(), SinkFull> {
        let left = self.room - self.bytes.len();
        if bytes.len() <= left {
            self.bytes.extend_from_slice(bytes);
            Ok(())
        } else {
            self.bytes.extend_from_slice(&bytes[..left]);
            Err(SinkFull)
        }
    }

    fn finish(&mut self, (): ()) -> std::result::Result<(), SinkFull> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortKey {
    pub bytes: Vec<u8>,
    pub cut: bool,
}

pub fn sort_key(collator: &CollatorBorrowed<'static>, text: &str, room: usize) -> SortKey {
    let mut sink = BoundedSink { bytes: Vec::with_capacity(room.min(text.len().saturating_mul(2) + 8)), room };
    let cut = collator.write_sort_key_to(text, &mut sink).is_err();
    SortKey { bytes: sink.bytes, cut }
}

/// Explicit ICU4X crate + CLDR data version included in `CollatorStamp` so any ICU/CLDR upgrade
/// deterministically invalidates stale persisted sort keys even if the 24 probe strings happen
/// to collate identically.
pub const ICU_COLLATOR_STAMP_VERSION: &str = "icu_collator-2.4.0-cldr-46";

pub fn compute_stamp(locale: &str, collator: &CollatorBorrowed<'static>) -> CollatorStamp {
    let mut hash = Sha256::new();
    let mut part = |b: &[u8]| {
        hash.update((b.len() as u64).to_be_bytes());
        hash.update(b);
    };
    part(ICU_COLLATOR_STAMP_VERSION.as_bytes());
    part(locale.as_bytes());
    part(&LAYOUT_VERSION.to_be_bytes());
    part(&(MAX_SORT_KEY_BYTES as u64).to_be_bytes());
    for probe in PROBES {
        part(&sort_key(collator, probe, usize::MAX).bytes);
    }
    hash.finalize().into()
}

fn order_key(collator: &CollatorBorrowed<'static>, text: &str, key: EntityKey) -> Vec<u8> {
    let sk = sort_key(collator, text, MAX_SORT_KEY_BYTES);
    let mut out = Vec::with_capacity(1 + sk.bytes.len() + 11);
    out.push(TAG_ORDER);
    encode_order_preserving_bytes(&sk.bytes, &mut out);
    out.push(u8::from(sk.cut));
    out.extend_from_slice(&key.to_be_bytes());
    out
}

fn missing_key(key: EntityKey) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[0] = TAG_MISSING;
    out[1..9].copy_from_slice(&key.to_be_bytes());
    out
}

fn extract_str(row: &PackedRow, field: FieldId) -> Option<&str> {
    match row.fields.get(&field) {
        Some(CanonicalValue::String(s)) => Some(s.as_str()),
        _ => None,
    }
}

pub fn write_stamp<W: KvMut>(txn: &mut W, db: SubDbHandle, cached: &CachedCollator) -> Result<()> {
    txn.put(db, &[TAG_STAMP], &cached.stamp)?;
    Ok(())
}

pub fn stamp_matches<R: KvRead>(txn: &R, db: SubDbHandle, cached: &CachedCollator) -> Result<bool> {
    Ok(txn.get(db, &[TAG_STAMP])?.as_deref() == Some(cached.stamp.as_slice()))
}

fn decode_optional_ext_id(v: &[u8]) -> Result<Option<String>> {
    if v.is_empty() {
        return Ok(None);
    }
    let s =
        std::str::from_utf8(v).map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "non-UTF-8 ext_id in order index"))?;
    Ok(Some(s.to_owned()))
}

#[allow(clippy::too_many_arguments)]
pub fn apply_delta<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    cached: &CachedCollator,
    field: FieldId,
    store_ext_id: bool,
    key: EntityKey,
    before: Option<&PackedRow>,
    after: Option<&PackedRow>,
) -> Result<()> {
    // Enforce collator stamp on write: never silently mix keys from mismatched ICU collator versions!
    match txn.get(db, &[TAG_STAMP])? {
        None => write_stamp(txn, db, cached)?,
        Some(existing) if existing == cached.stamp.as_slice() => {}
        Some(_) => {
            return Err(ElmdbError::new(
                ErrorCode::IndexNotReady,
                format!("order index collator stamp mismatch for locale '{}'; rebuild required", cached.locale),
            ));
        }
    }
    let old_s = before.and_then(|r| extract_str(r, field));
    let new_s = after.and_then(|r| extract_str(r, field));
    let ext_id_changed = store_ext_id
        && match (before, after) {
            (Some(b), Some(a)) => b.header.ext_id != a.header.ext_id,
            _ => false,
        };
    if before.is_some() == after.is_some() && old_s == new_s && !ext_id_changed {
        return Ok(());
    }

    if before.is_some() {
        match old_s {
            Some(s) => {
                txn.del(db, &order_key(&cached.collator, s, key))?;
            }
            None => {
                txn.del(db, &missing_key(key))?;
            }
        }
    }

    if let Some(after_row) = after {
        let val: &[u8] = if store_ext_id { after_row.header.ext_id.as_bytes() } else { &[] };
        match new_s {
            Some(s) => {
                txn.put(db, &order_key(&cached.collator, s, key), val)?;
            }
            None => {
                txn.put(db, &missing_key(key), val)?;
            }
        }
    }
    Ok(())
}

/// Verifies that the persisted collator stamp matches `cached`, returning `IndexNotReady` on mismatch.
pub fn ensure_stamp_matches<R: KvRead>(txn: &R, db: SubDbHandle, cached: &CachedCollator) -> Result<()> {
    if !stamp_matches(txn, db, cached)? {
        return Err(ElmdbError::new(
            ErrorCode::IndexNotReady,
            format!("order index collator stamp mismatch for locale '{}'; rebuild required", cached.locale),
        ));
    }
    Ok(())
}

/// Counts entries in `TAG_MISSING` in O(log N) via `KvRead::count_in`, returning `Ok(None)` on
/// backends without counted B-trees.
pub fn count_missing_keys<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<Option<u64>> {
    Ok(txn.count_in(db, Bound::Included(&[TAG_MISSING]), Bound::Excluded(&[TAG_MISSING + 1]))?)
}

/// Counts entries in `TAG_ORDER` in O(log N) via `KvRead::count_in`, returning `Ok(None)` on
/// backends without counted B-trees.
pub fn count_order_keys<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<Option<u64>> {
    Ok(txn.count_in(db, Bound::Included(&[TAG_ORDER]), Bound::Excluded(&[TAG_ORDER + 1]))?)
}

/// Streams `EntityKey`s in exact ICU collation order (resolving rare >240 B cut-key ties via primary lookup).
pub fn scan_ordered<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    db: SubDbHandle,
    cached: &CachedCollator,
    field: FieldId,
    reverse: bool,
    limit: Option<usize>,
) -> Result<Vec<EntityKey>> {
    let pairs = scan_ordered_with_ext_ids(txn, dbs, db, cached, field, reverse, 0, limit, false)?;
    Ok(pairs.into_iter().map(|(k, _)| k).collect())
}

/// Streams `(EntityKey, Option<ext_id>)` pairs in exact ICU collation order starting at 0-based `offset`.
///
/// Uses O(log N) `KvRead::rank` + `KvRead::select` on `TAG_ORDER` when `offset > 0` and supported
/// by the backend, backing up across any >240 B cut-key tie group that straddles `offset` so
/// tie resolution matches a full scan identically. Skips UTF-8 `ext_id` allocation when
/// `decode_ext_ids == false`.
#[allow(clippy::too_many_arguments)]
pub fn scan_ordered_with_ext_ids<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    db: SubDbHandle,
    cached: &CachedCollator,
    field: FieldId,
    reverse: bool,
    offset: u64,
    limit: Option<usize>,
    decode_ext_ids: bool,
) -> Result<Vec<(EntityKey, Option<String>)>> {
    let cap = limit.unwrap_or(usize::MAX);
    if cap == 0 {
        return Ok(Vec::new());
    }
    // Enforce collator stamp on read: refuse silently mis-ordered scans after ICU upgrades or corruption!
    ensure_stamp_matches(txn, db, cached)?;
    // Collect entries grouped by identical cut prefix so cut ties resolve cleanly.
    struct Entry {
        prefix: Vec<u8>,
        cut: bool,
        key: EntityKey,
        ext_id: Option<String>,
    }

    let mut skip_resolved: usize = 0;
    let mut start_key_override: Option<Vec<u8>> = None;
    if offset > 0 {
        if let (Some(base_rank), Some(end_rank)) = (txn.rank(db, &[TAG_ORDER])?, txn.rank(db, &[TAG_ORDER + 1])?) {
            let total = end_rank.saturating_sub(base_rank);
            if offset >= total {
                return Ok(Vec::new());
            }
            let target_rank = if !reverse { base_rank + offset } else { end_rank - 1 - offset };
            let Some(Some((sel_k, _))) = txn.select(db, target_rank)? else {
                return Ok(Vec::new());
            };
            if sel_k.first() != Some(&TAG_ORDER) || sel_k.len() < 12 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated order index key"));
            }
            let sel_cut = sel_k[sel_k.len() - 9] != 0;
            if !sel_cut {
                start_key_override = Some(sel_k.into_owned());
            } else {
                // Walk backwards across the single >240 B cut-key tie group straddling `target_rank`.
                let sel_prefix = sel_k[1..sel_k.len() - 9].to_vec();
                let mut cur = txn.cursor(db)?;
                let mut back_steps = 0usize;
                let mut group_start = sel_k.into_owned();
                let _ = cur.seek_ge(&group_start)?;
                loop {
                    let prev_step = if reverse { cur.next()? } else { cur.prev()? };
                    let Some((pk, _)) = prev_step else {
                        break;
                    };
                    if pk.first() != Some(&TAG_ORDER) || pk.len() < 12 {
                        break;
                    }
                    let p_cut = pk[pk.len() - 9] != 0;
                    if !p_cut || pk[1..pk.len() - 9] != sel_prefix[..] {
                        break;
                    }
                    back_steps += 1;
                    group_start = pk.into_owned();
                }
                skip_resolved = back_steps;
                start_key_override = Some(group_start);
            }
        } else {
            skip_resolved = offset.min(usize::MAX as u64) as usize;
        }
    }

    let want_total = if cap == usize::MAX { usize::MAX } else { skip_resolved.saturating_add(cap) };

    let mut raw_entries: Vec<Entry> = Vec::new();
    {
        let mut cur = txn.cursor(db)?;
        let mut step = if let Some(ref start_k) = start_key_override {
            cur.seek_ge(start_k)?
        } else if !reverse {
            cur.seek_ge(&[TAG_ORDER])?
        } else {
            match cur.seek_ge(&[TAG_ORDER + 1])? {
                Some(_) => cur.prev()?,
                None => cur.last()?,
            }
        };
        while let Some((k, v)) = step {
            if k.first() != Some(&TAG_ORDER) {
                break;
            }
            if k.len() < 12 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated order index key"));
            }
            let key = EntityKey::from_be_bytes(k[k.len() - 8..].try_into().expect("8"));
            let cut = k[k.len() - 9] != 0;
            let prefix = k[1..k.len() - 9].to_vec();
            let ext_id = if decode_ext_ids { decode_optional_ext_id(&v)? } else { None };
            raw_entries.push(Entry { prefix, cut, key, ext_id });
            // Stop once we have `want_total` entries and the next entry cannot tie with `raw_entries[want_total - 1]` on a cut prefix.
            if raw_entries.len() == want_total && !cut {
                break;
            }
            if raw_entries.len() > want_total {
                let last_idx = raw_entries.len() - 1;
                if !raw_entries[last_idx].cut || raw_entries[last_idx].prefix != raw_entries[want_total - 1].prefix {
                    raw_entries.pop();
                    break;
                }
            }
            step = if reverse { cur.prev()? } else { cur.next()? };
        }
    }

    // Resolve any adjacent cut-key ties using full collator comparison on the primary field value.
    let mut out = Vec::with_capacity(raw_entries.len().saturating_sub(skip_resolved).min(cap));
    let mut skipped = 0usize;
    let mut i = 0;
    while i < raw_entries.len() && out.len() < cap {
        let mut j = i + 1;
        if raw_entries[i].cut {
            while j < raw_entries.len() && raw_entries[j].cut && raw_entries[j].prefix == raw_entries[i].prefix {
                j += 1;
            }
        }
        if j - i == 1 {
            if skipped < skip_resolved {
                skipped += 1;
            } else {
                out.push((raw_entries[i].key, raw_entries[i].ext_id.take()));
            }
        } else {
            let mut group: Vec<(EntityKey, Option<String>, String)> = Vec::with_capacity(j - i);
            for e in &mut raw_entries[i..j] {
                let s = read_packed_row(txn, dbs, e.key)?
                    .and_then(|r| extract_str(&r, field).map(ToOwned::to_owned))
                    .unwrap_or_default();
                group.push((e.key, e.ext_id.take(), s));
            }
            group.sort_by(|(ka, _, sa), (kb, _, sb)| {
                let ord = cached.collator.compare(sa, sb);
                let ord = if reverse { ord.reverse() } else { ord };
                ord.then_with(|| if reverse { kb.cmp(ka) } else { ka.cmp(kb) })
            });
            for (k, ext_id, _) in group {
                if skipped < skip_resolved {
                    skipped += 1;
                    continue;
                }
                out.push((k, ext_id));
                if out.len() >= cap {
                    break;
                }
            }
        }
        i = j;
    }
    Ok(out)
}
/// Scans entities stored in `TAG_MISSING` (missing, null, or non-string field values) in `EntityKey` order.
pub fn scan_missing_keys<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    cached: &CachedCollator,
    reverse: bool,
    limit: Option<usize>,
) -> Result<Vec<EntityKey>> {
    let pairs = scan_missing_keys_with_ext_ids(txn, db, cached, reverse, 0, limit, false)?;
    Ok(pairs.into_iter().map(|(k, _)| k).collect())
}

/// Scans `(EntityKey, Option<ext_id>)` pairs stored in `TAG_MISSING` starting at 0-based `offset`,
/// using O(log N) `KvRead::rank` + `KvRead::select` when `offset > 0` and supported by the backend.
pub fn scan_missing_keys_with_ext_ids<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    cached: &CachedCollator,
    reverse: bool,
    offset: u64,
    limit: Option<usize>,
    decode_ext_ids: bool,
) -> Result<Vec<(EntityKey, Option<String>)>> {
    let cap = limit.unwrap_or(usize::MAX);
    if cap == 0 {
        return Ok(Vec::new());
    }
    ensure_stamp_matches(txn, db, cached)?;
    let mut skip_cursor: u64 = 0;
    let mut start_key_override: Option<Vec<u8>> = None;
    if offset > 0 {
        if let (Some(base_rank), Some(end_rank)) = (txn.rank(db, &[TAG_MISSING])?, txn.rank(db, &[TAG_MISSING + 1])?) {
            let total = end_rank.saturating_sub(base_rank);
            if offset >= total {
                return Ok(Vec::new());
            }
            let target_rank = if !reverse { base_rank + offset } else { end_rank - 1 - offset };
            let Some(Some((sel_k, _))) = txn.select(db, target_rank)? else {
                return Ok(Vec::new());
            };
            start_key_override = Some(sel_k.into_owned());
        } else {
            skip_cursor = offset;
        }
    }
    let mut out = Vec::new();
    let mut cur = txn.cursor(db)?;
    let mut step = if let Some(ref start_k) = start_key_override {
        cur.seek_ge(start_k)?
    } else if !reverse {
        cur.seek_ge(&[TAG_MISSING])?
    } else {
        match cur.seek_ge(&[TAG_MISSING + 1])? {
            Some(_) => cur.prev()?,
            None => cur.last()?,
        }
    };
    while let Some((k, v)) = step {
        if k.first() != Some(&TAG_MISSING) {
            break;
        }
        if k.len() != 9 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated order missing key"));
        }
        if skip_cursor > 0 {
            skip_cursor -= 1;
        } else {
            let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
            let ext_id = if decode_ext_ids { decode_optional_ext_id(&v)? } else { None };
            out.push((ek, ext_id));
            if out.len() >= cap {
                break;
            }
        }
        step = if reverse { cur.prev()? } else { cur.next()? };
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrderChunkPhase {
    Missing,
    Ordered,
    Done,
}

/// Resumable, pull-based chunked cursor over an ICU-collated `Order` index (`TAG_ORDER` + `TAG_MISSING`).
///
/// Supports O(log N) `rank`/`select` offset jumps on counted B-trees, reverse scans, exact cut-key
/// (>240 B) tie resolution, and bounded O(batch) heap even on unbounded `ORDER BY` queries.
pub struct OrderIndexChunkCursor {
    db: SubDbHandle,
    field: FieldId,
    collator: std::sync::Arc<CachedCollator>,
    reverse: bool,
    decode_ext_ids: bool,
    phase: OrderChunkPhase,
    /// Exact key to seek to on the next chunk (`None` = start of current phase).
    resume_key: Option<Vec<u8>>,
    /// Remaining entries to skip before emitting (used only on non-counted backends or cut-key straddles).
    skip_remaining: usize,
    /// Overflow entries from a resolved cut-key tie group larger than the caller's chunk demand.
    buffered: std::collections::VecDeque<(EntityKey, Option<String>)>,
}

#[inline]
fn is_valid_order_key(k: &[u8]) -> bool {
    k.first() == Some(&TAG_ORDER) && k.len() >= 12
}

#[inline]
fn is_cut_order_key(k: &[u8]) -> bool {
    k[k.len() - 9] != 0
}

impl OrderIndexChunkCursor {
    pub fn new<R: KvRead>(
        txn: &R,
        db: SubDbHandle,
        collator: std::sync::Arc<CachedCollator>,
        field: FieldId,
        reverse: bool,
        offset: u64,
        decode_ext_ids: bool,
    ) -> Result<Self> {
        ensure_stamp_matches(txn, db, &collator)?;
        let mut phase = if reverse { OrderChunkPhase::Ordered } else { OrderChunkPhase::Missing };
        let mut resume_key: Option<Vec<u8>> = None;
        let mut skip_remaining: usize = 0;

        if offset != 0 {
            if !reverse {
                match count_missing_keys(txn, db)? {
                    Some(missing_cnt) if offset >= missing_cnt => {
                        phase = OrderChunkPhase::Ordered;
                        Self::init_ordered_offset(
                            txn,
                            db,
                            false,
                            offset - missing_cnt,
                            &mut phase,
                            &mut resume_key,
                            &mut skip_remaining,
                        )?;
                    }
                    Some(_) => {
                        Self::init_missing_offset(
                            txn,
                            db,
                            false,
                            offset,
                            &mut phase,
                            &mut resume_key,
                            &mut skip_remaining,
                        )?;
                    }
                    None => {
                        skip_remaining = offset.min(usize::MAX as u64) as usize;
                    }
                }
            } else {
                match count_order_keys(txn, db)? {
                    Some(order_cnt) if offset >= order_cnt => {
                        phase = OrderChunkPhase::Missing;
                        Self::init_missing_offset(
                            txn,
                            db,
                            true,
                            offset - order_cnt,
                            &mut phase,
                            &mut resume_key,
                            &mut skip_remaining,
                        )?;
                    }
                    Some(_) => {
                        Self::init_ordered_offset(
                            txn,
                            db,
                            true,
                            offset,
                            &mut phase,
                            &mut resume_key,
                            &mut skip_remaining,
                        )?;
                    }
                    None => {
                        skip_remaining = offset.min(usize::MAX as u64) as usize;
                    }
                }
            }
        }

        Ok(Self {
            db,
            field,
            collator,
            reverse,
            decode_ext_ids,
            phase,
            resume_key,
            skip_remaining,
            buffered: std::collections::VecDeque::new(),
        })
    }

    fn init_missing_offset<R: KvRead>(
        txn: &R,
        db: SubDbHandle,
        reverse: bool,
        offset: u64,
        phase: &mut OrderChunkPhase,
        resume_key: &mut Option<Vec<u8>>,
        skip_remaining: &mut usize,
    ) -> Result<()> {
        if offset == 0 {
            return Ok(());
        }
        if let (Some(base_rank), Some(end_rank)) = (txn.rank(db, &[TAG_MISSING])?, txn.rank(db, &[TAG_MISSING + 1])?) {
            let total = end_rank.saturating_sub(base_rank);
            if offset >= total {
                *phase = if reverse { OrderChunkPhase::Done } else { OrderChunkPhase::Ordered };
                return Ok(());
            }
            let target_rank = if !reverse { base_rank + offset } else { end_rank - 1 - offset };
            match txn.select(db, target_rank)? {
                Some(Some((sel_k, _))) => *resume_key = Some(sel_k.into_owned()),
                _ => *phase = if reverse { OrderChunkPhase::Done } else { OrderChunkPhase::Ordered },
            }
        } else {
            *skip_remaining = offset.min(usize::MAX as u64) as usize;
        }
        Ok(())
    }

    fn init_ordered_offset<R: KvRead>(
        txn: &R,
        db: SubDbHandle,
        reverse: bool,
        offset: u64,
        phase: &mut OrderChunkPhase,
        resume_key: &mut Option<Vec<u8>>,
        skip_remaining: &mut usize,
    ) -> Result<()> {
        if offset == 0 {
            return Ok(());
        }
        if let (Some(base_rank), Some(end_rank)) = (txn.rank(db, &[TAG_ORDER])?, txn.rank(db, &[TAG_ORDER + 1])?) {
            let total = end_rank.saturating_sub(base_rank);
            if offset >= total {
                *phase = if reverse { OrderChunkPhase::Missing } else { OrderChunkPhase::Done };
                return Ok(());
            }
            let target_rank = if !reverse { base_rank + offset } else { end_rank - 1 - offset };
            let Some(Some((sel_k, _))) = txn.select(db, target_rank)? else {
                *phase = if reverse { OrderChunkPhase::Missing } else { OrderChunkPhase::Done };
                return Ok(());
            };
            if !is_valid_order_key(&sel_k) {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated order index key"));
            }
            let sel_cut = is_cut_order_key(&sel_k);
            if !sel_cut {
                *resume_key = Some(sel_k.into_owned());
            } else {
                let sel_prefix = sel_k[1..sel_k.len() - 9].to_vec();
                let mut cur = txn.cursor(db)?;
                let mut back_steps = 0usize;
                let mut group_start = sel_k.into_owned();
                let _ = cur.seek_ge(&group_start)?;
                loop {
                    let prev_step = if reverse { cur.next()? } else { cur.prev()? };
                    let Some((pk, _)) = prev_step else { break };
                    if !is_valid_order_key(&pk) {
                        break;
                    }
                    let p_cut = is_cut_order_key(&pk);
                    if !p_cut || pk[1..pk.len() - 9] != sel_prefix[..] {
                        break;
                    }
                    back_steps += 1;
                    group_start = pk.into_owned();
                }
                *skip_remaining = back_steps;
                *resume_key = Some(group_start);
            }
        } else {
            *skip_remaining = offset.min(usize::MAX as u64) as usize;
        }
        Ok(())
    }

    fn advance_phase(&mut self) {
        self.resume_key = None;
        self.phase = match (self.phase, self.reverse) {
            (OrderChunkPhase::Missing, false) => OrderChunkPhase::Ordered,
            (OrderChunkPhase::Ordered, true) => OrderChunkPhase::Missing,
            _ => OrderChunkPhase::Done,
        };
    }

    /// Pulls up to `want` `(EntityKey, Option<ext_id>)` items into `out`. Returns number appended.
    pub fn next_chunk<R: KvRead>(
        &mut self,
        txn: &R,
        dbs: &SystemDbs,
        want: usize,
        out: &mut Vec<(EntityKey, Option<String>)>,
    ) -> Result<usize> {
        let start_len = out.len();
        if want == 0 {
            return Ok(0);
        }
        while out.len() - start_len < want {
            if let Some(item) = self.buffered.pop_front() {
                out.push(item);
                continue;
            }
            match self.phase {
                OrderChunkPhase::Done => break,
                OrderChunkPhase::Missing => {
                    let mut cur = txn.cursor(self.db)?;
                    let mut step = if let Some(ref rk) = self.resume_key {
                        cur.seek_ge(rk)?
                    } else if !self.reverse {
                        cur.seek_ge(&[TAG_MISSING])?
                    } else {
                        match cur.seek_ge(&[TAG_MISSING + 1])? {
                            Some(_) => cur.prev()?,
                            None => cur.last()?,
                        }
                    };
                    let mut exhausted = true;
                    while let Some((k, v)) = step {
                        if k.first() != Some(&TAG_MISSING) {
                            break;
                        }
                        if k.len() != 9 {
                            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated order missing key"));
                        }
                        if out.len() - start_len == want {
                            self.resume_key = Some(k.into_owned());
                            exhausted = false;
                            break;
                        }
                        if self.skip_remaining > 0 {
                            self.skip_remaining -= 1;
                        } else {
                            let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
                            let ext_id = if self.decode_ext_ids { decode_optional_ext_id(&v)? } else { None };
                            out.push((ek, ext_id));
                        }
                        step = if self.reverse { cur.prev()? } else { cur.next()? };
                    }
                    if exhausted {
                        self.advance_phase();
                    }
                }
                OrderChunkPhase::Ordered => {
                    let mut cur = txn.cursor(self.db)?;
                    let mut step = if let Some(ref rk) = self.resume_key {
                        cur.seek_ge(rk)?
                    } else if !self.reverse {
                        cur.seek_ge(&[TAG_ORDER])?
                    } else {
                        match cur.seek_ge(&[TAG_ORDER + 1])? {
                            Some(_) => cur.prev()?,
                            None => cur.last()?,
                        }
                    };
                    let mut exhausted = true;
                    while let Some((k, v)) = step {
                        if k.first() != Some(&TAG_ORDER) {
                            break;
                        }
                        if !is_valid_order_key(&k) {
                            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated order index key"));
                        }
                        if out.len() - start_len == want {
                            self.resume_key = Some(k.into_owned());
                            exhausted = false;
                            break;
                        }
                        let ek = EntityKey::from_be_bytes(k[k.len() - 8..].try_into().expect("8"));
                        let cut = is_cut_order_key(&k);
                        let ext_id = if self.decode_ext_ids { decode_optional_ext_id(&v)? } else { None };
                        if !cut {
                            if self.skip_remaining > 0 {
                                self.skip_remaining -= 1;
                            } else {
                                out.push((ek, ext_id));
                            }
                            step = if self.reverse { cur.prev()? } else { cur.next()? };
                            continue;
                        }
                        // Collect the full adjacent >240 B cut-key tie group and resolve via full collator.
                        let prefix = k[1..k.len() - 9].to_vec();
                        let mut group: Vec<(EntityKey, Option<String>)> = vec![(ek, ext_id)];
                        let mut next_step = if self.reverse { cur.prev()? } else { cur.next()? };
                        while let Some((nk, nv)) = next_step {
                            if nk.first() != Some(&TAG_ORDER) {
                                next_step = None;
                                break;
                            }
                            if !is_valid_order_key(&nk) {
                                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated order index key"));
                            }
                            let n_cut = is_cut_order_key(&nk);
                            if !n_cut || nk[1..nk.len() - 9] != prefix[..] {
                                next_step = Some((nk, nv));
                                break;
                            }
                            let nek = EntityKey::from_be_bytes(nk[nk.len() - 8..].try_into().expect("8"));
                            let next_ext = if self.decode_ext_ids { decode_optional_ext_id(&nv)? } else { None };
                            group.push((nek, next_ext));
                            next_step = if self.reverse { cur.prev()? } else { cur.next()? };
                        }
                        let emit_group: Vec<(EntityKey, Option<String>)> = if group.len() == 1 {
                            group
                        } else {
                            let mut with_str: Vec<(EntityKey, Option<String>, String)> =
                                Vec::with_capacity(group.len());
                            for (gk, gext) in group {
                                let s = read_packed_row(txn, dbs, gk)?
                                    .and_then(|r| extract_str(&r, self.field).map(ToOwned::to_owned))
                                    .unwrap_or_default();
                                with_str.push((gk, gext, s));
                            }
                            with_str.sort_by(|(ka, _, sa), (kb, _, sb)| {
                                let ord = self.collator.collator.compare(sa, sb);
                                let ord = if self.reverse { ord.reverse() } else { ord };
                                ord.then_with(|| if self.reverse { kb.cmp(ka) } else { ka.cmp(kb) })
                            });
                            with_str.into_iter().map(|(gk, gext, _)| (gk, gext)).collect()
                        };
                        for item in emit_group {
                            if self.skip_remaining > 0 {
                                self.skip_remaining -= 1;
                                continue;
                            }
                            if out.len() - start_len < want {
                                out.push(item);
                            } else {
                                self.buffered.push_back(item);
                            }
                        }
                        step = next_step;
                    }
                    if exhausted {
                        self.advance_phase();
                    }
                }
            }
        }
        Ok(out.len() - start_len)
    }
}

#[cfg(test)]
mod stage3b_chunk_cursor_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use elmdb_engine::{Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::DbFlags;
    use elmdb_wire::{CanonicalValue, WireOp};

    use super::*;
    use crate::{BuildPolicy, ProjectionRegistry};

    #[test]
    fn order_index_chunk_cursor_matches_full_scan_asc_desc_offset_and_cut_ties() {
        let store = SimKvStore::new(SimKvConfig::default());
        let clock = SimClock::new(1_000);
        let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let eng = Engine::open_with_options(store, clock, reg, false).unwrap();

        let raw = RawSchema {
            types: BTreeMap::from([(
                "Doc".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "title".into(),
                        RawField { kind: RawFieldKind::String, optional: true, nullable: true },
                    )]),
                    indexes: BTreeMap::from([(
                        "by_title".into(),
                        RawIndex {
                            kind: RawIndexKind::Order {
                                field: "title".into(),
                                locale: "en".into(),
                                store_ext_id: true,
                            },
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        eng.set_schema(&raw).unwrap();

        let long_prefix = "m".repeat(260);
        let ops = vec![
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-null-1".into()),
                fields: vec![("title".into(), CanonicalValue::Null)],
            },
            // Empty string produces the shortest valid ICU `TAG_ORDER` key.
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-empty".into()),
                fields: vec![("title".into(), CanonicalValue::String(String::new()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-a".into()),
                fields: vec![("title".into(), CanonicalValue::String("alpha".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-cut-c".into()),
                fields: vec![("title".into(), CanonicalValue::String(format!("{long_prefix}-c")))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-cut-a".into()),
                fields: vec![("title".into(), CanonicalValue::String(format!("{long_prefix}-a")))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-cut-b".into()),
                fields: vec![("title".into(), CanonicalValue::String(format!("{long_prefix}-b")))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-cut2-b".into()),
                fields: vec![("title".into(), CanonicalValue::String(format!("{}-b", "n".repeat(260))))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-cut2-a".into()),
                fields: vec![("title".into(), CanonicalValue::String(format!("{}-a", "n".repeat(260))))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-z".into()),
                fields: vec![("title".into(), CanonicalValue::String("zulu".into()))],
            },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("d-null-2".into()), fields: vec![] },
        ];
        eng.execute_batch(&ops).unwrap();

        let dbs = eng.dbs();
        let collators = CollatorCache::default();
        let coll = collators.get_or_build("en").unwrap();

        /// Test wrapper providing counted-B-tree `rank()` and `select()` over any `KvRead`
        /// so `OrderIndexChunkCursor`'s O(log N) rank/select offset paths run in unit tests.
        struct CountedReadTxn<'a, R: KvRead>(&'a R);
        impl<R: KvRead> KvRead for CountedReadTxn<'_, R> {
            type Cursor<'a>
                = R::Cursor<'a>
            where
                Self: 'a;
            fn get(
                &self,
                db: SubDbHandle,
                key: &[u8],
            ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, elmdb_storage::StorageError> {
                self.0.get(db, key)
            }
            fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, elmdb_storage::StorageError> {
                self.0.cursor(db)
            }
            fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, elmdb_storage::StorageError> {
                self.0.entries(db)
            }
            fn txnid(&self) -> u64 {
                self.0.txnid()
            }
            fn open_subdb_existing(
                &self,
                name: &str,
                flags: DbFlags,
            ) -> std::result::Result<Option<SubDbHandle>, elmdb_storage::StorageError> {
                self.0.open_subdb_existing(name, flags)
            }
            fn count_in(
                &self,
                db: SubDbHandle,
                start: std::ops::Bound<&[u8]>,
                end: std::ops::Bound<&[u8]>,
            ) -> std::result::Result<Option<u64>, elmdb_storage::StorageError> {
                let mut cur = self.0.cursor(db)?;
                let mut n = 0u64;
                let mut step = cur.first()?;
                while let Some((k, _)) = step {
                    let after_start = match start {
                        std::ops::Bound::Unbounded => true,
                        std::ops::Bound::Included(s) => k.as_ref() >= s,
                        std::ops::Bound::Excluded(s) => k.as_ref() > s,
                    };
                    let before_end = match end {
                        std::ops::Bound::Unbounded => true,
                        std::ops::Bound::Included(e) => k.as_ref() <= e,
                        std::ops::Bound::Excluded(e) => k.as_ref() < e,
                    };
                    if after_start && before_end {
                        n += 1;
                    }
                    step = cur.next()?;
                }
                Ok(Some(n))
            }
            fn rank(
                &self,
                db: SubDbHandle,
                key: &[u8],
            ) -> std::result::Result<Option<u64>, elmdb_storage::StorageError> {
                let mut cur = self.0.cursor(db)?;
                let mut r = 0u64;
                let mut step = cur.first()?;
                while let Some((k, _)) = step {
                    if k.as_ref() >= key {
                        break;
                    }
                    r += 1;
                    step = cur.next()?;
                }
                Ok(Some(r))
            }
            fn select(
                &self,
                db: SubDbHandle,
                rank: u64,
            ) -> std::result::Result<
                Option<Option<(elmdb_storage::KvBytes<'_>, elmdb_storage::KvBytes<'_>)>>,
                elmdb_storage::StorageError,
            > {
                let mut cur = self.0.cursor(db)?;
                let mut idx = 0u64;
                let mut step = cur.first()?;
                while let Some((k, v)) = step {
                    if idx == rank {
                        return Ok(Some(Some((
                            std::borrow::Cow::Owned(k.into_owned()),
                            std::borrow::Cow::Owned(v.into_owned()),
                        ))));
                    }
                    idx += 1;
                    step = cur.next()?;
                }
                Ok(Some(None))
            }
        }

        eng.with_read_pinned(|ro, schema| {
            let def = &schema.indexes[0];
            let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?.expect("order subdb");
            let fid = schema.types[0].fields()[0].id;
            let counted = CountedReadTxn(ro);

            for reverse in [false, true] {
                let mut full_cur = OrderIndexChunkCursor::new(ro, db, Arc::clone(&coll), fid, reverse, 0, true)?;
                let mut all = Vec::new();
                assert_eq!(full_cur.next_chunk(ro, &dbs, 0, &mut all)?, 0);
                loop {
                    let n = full_cur.next_chunk(ro, &dbs, 2, &mut all)?;
                    assert!(n <= 2, "next_chunk must not exceed want=2 (got {n})");
                    if n == 0 {
                        break;
                    }
                }
                let ids: Vec<String> = all.iter().map(|(_, e)| e.clone().expect("ext_id")).collect();
                if !reverse {
                    assert_eq!(
                        ids,
                        vec![
                            "d-null-1", "d-null-2", "d-empty", "d-a", "d-cut-a", "d-cut-b", "d-cut-c", "d-cut2-a",
                            "d-cut2-b", "d-z"
                        ]
                    );
                } else {
                    assert_eq!(
                        ids,
                        vec![
                            "d-z", "d-cut2-b", "d-cut2-a", "d-cut-c", "d-cut-b", "d-cut-a", "d-a", "d-empty",
                            "d-null-2", "d-null-1"
                        ]
                    );
                }

                // Adjacent cut-key groups (`"m"*260` vs `"n"*260`) must stop at the group boundary on
                // both rewind (`init_ordered_offset`) and forward scan (`next_chunk`), killing `|| -> &&`.
                if !reverse {
                    let mut c_cut2 = OrderIndexChunkCursor::new(&counted, db, Arc::clone(&coll), fid, false, 7, true)?;
                    assert_eq!(c_cut2.skip_remaining, 0, "rewind at start of 2nd cut group must stop at 1st cut group");
                    let mut one = Vec::new();
                    assert_eq!(c_cut2.next_chunk(&counted, &dbs, 1, &mut one)?, 1);
                    assert_eq!(c_cut2.buffered.len(), 1, "2nd cut group of size 2 leaves exactly 1 buffered");

                    let mut c_cut1 = OrderIndexChunkCursor::new(&counted, db, Arc::clone(&coll), fid, false, 4, true)?;
                    let mut one1 = Vec::new();
                    assert_eq!(c_cut1.next_chunk(&counted, &dbs, 1, &mut one1)?, 1);
                    assert_eq!(c_cut1.buffered.len(), 2, "1st cut group of size 3 must not swallow 2nd cut group");
                } else {
                    let mut c_rev1 = OrderIndexChunkCursor::new(&counted, db, Arc::clone(&coll), fid, true, 3, true)?;
                    assert_eq!(c_rev1.skip_remaining, 0, "reverse rewind at start of 1st cut group must stop at 2nd");
                    let mut one = Vec::new();
                    assert_eq!(c_rev1.next_chunk(&counted, &dbs, 1, &mut one)?, 1);
                    assert_eq!(c_rev1.buffered.len(), 2, "reverse 1st cut group must not swallow non-cut/other groups");
                }

                // Every offset 0..=all.len()+1 must yield the exact suffix of `all` on BOTH uncounted
                // (`UncountedReadTxn`) and counted (`rank`/`select`) backends!
                struct UncountedReadTxn<'a, R: KvRead>(&'a R);
                impl<R: KvRead> KvRead for UncountedReadTxn<'_, R> {
                    type Cursor<'c>
                        = R::Cursor<'c>
                    where
                        Self: 'c;
                    fn get(
                        &self,
                        db: SubDbHandle,
                        key: &[u8],
                    ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, elmdb_storage::StorageError>
                    {
                        self.0.get(db, key)
                    }
                    fn cursor(
                        &self,
                        db: SubDbHandle,
                    ) -> std::result::Result<Self::Cursor<'_>, elmdb_storage::StorageError> {
                        self.0.cursor(db)
                    }
                    fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, elmdb_storage::StorageError> {
                        self.0.entries(db)
                    }
                    fn txnid(&self) -> u64 {
                        self.0.txnid()
                    }
                    fn open_subdb_existing(
                        &self,
                        name: &str,
                        flags: DbFlags,
                    ) -> std::result::Result<Option<SubDbHandle>, elmdb_storage::StorageError> {
                        self.0.open_subdb_existing(name, flags)
                    }
                    fn is_integer_key(
                        &self,
                        db: SubDbHandle,
                    ) -> std::result::Result<bool, elmdb_storage::StorageError> {
                        self.0.is_integer_key(db)
                    }
                }
                let uncounted = UncountedReadTxn(ro);
                for offset in 0..=(all.len() + 1) {
                    let expected = &all[offset.min(all.len())..];
                    let mut off_cur = OrderIndexChunkCursor::new(
                        &uncounted,
                        db,
                        Arc::clone(&coll),
                        fid,
                        reverse,
                        offset as u64,
                        true,
                    )?;
                    let mut suffix = Vec::new();
                    loop {
                        let n = off_cur.next_chunk(&uncounted, &dbs, 1, &mut suffix)?;
                        assert!(n <= 1, "next_chunk must not exceed want=1 (got {n})");
                        if n == 0 {
                            break;
                        }
                    }
                    assert_eq!(suffix, expected, "uncounted reverse={reverse} offset={offset}");

                    let mut cnt_cur =
                        OrderIndexChunkCursor::new(&counted, db, Arc::clone(&coll), fid, reverse, offset as u64, true)?;
                    let mut cnt_suffix = Vec::new();
                    loop {
                        let n = cnt_cur.next_chunk(&counted, &dbs, 1, &mut cnt_suffix)?;
                        assert!(n <= 1, "counted next_chunk must not exceed want=1 (got {n})");
                        if n == 0 {
                            break;
                        }
                    }
                    assert_eq!(cnt_suffix, expected, "counted reverse={reverse} offset={offset}");
                }
            }
            Ok(())
        })
        .unwrap();

        // Direct boundary coverage of `is_valid_order_key` and `is_cut_order_key` (kills `==`, `&&`, `>=`, `- -> /`).
        assert!(!is_valid_order_key(b""));
        assert!(!is_valid_order_key(&[TAG_MISSING; 12]));
        assert!(!is_valid_order_key(&[TAG_ORDER; 11]));
        assert!(is_valid_order_key(&[TAG_ORDER; 12]));
        assert!(!is_cut_order_key(&[TAG_ORDER, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]));
        assert!(is_cut_order_key(&[TAG_ORDER, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1]));
    }
}
