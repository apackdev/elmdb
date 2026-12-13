use super::*;

// ---------------------------------------------------------------------------
// Query read helpers (consumed by `elmdb-query`)
// ---------------------------------------------------------------------------

/// Exact prefix lookup in `TAG_MAIN` returning all matching `EntityKey`s in ascending order.
/// When `encode_compound_values(vals).is_cut` is `true`, returns all `cut`-prefix candidates.
pub fn lookup_eq<R: KvRead>(txn: &R, db: SubDbHandle, vals: &[&CanonicalValue]) -> Result<Vec<EntityKey>> {
    let enc = encode_compound_values(vals);
    let prefix = main_key_prefix(&enc.payload);
    let expected_len = prefix.len() + 8;
    let mut cur = txn.cursor(db)?;
    let mut out = Vec::new();
    let mut step = cur.seek_ge(&prefix)?;
    while let Some((k, _)) = step {
        if !k.starts_with(&prefix) {
            break;
        }
        if k.len() == expected_len {
            let ek = EntityKey::from_be_bytes(k[prefix.len()..].try_into().expect("8"));
            out.push(ek);
        }
        step = cur.next()?;
    }
    Ok(out)
}

/// Exact prefix lookup in `TAG_MAIN` returning `(EntityKey, Option<ext_id>)` pairs in ascending
/// order (avoiding primary-row lookups when `store_ext_id` is enabled on the index).
pub fn lookup_eq_with_ext_ids<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    vals: &[&CanonicalValue],
    is_covering: bool,
) -> Result<Vec<(EntityKey, Option<String>)>> {
    let enc = encode_compound_values(vals);
    let prefix = main_key_prefix(&enc.payload);
    let expected_len = prefix.len() + 8;
    let mut cur = txn.cursor(db)?;
    let mut out = Vec::new();
    let mut step = cur.seek_ge(&prefix)?;
    while let Some((k, v)) = step {
        if !k.starts_with(&prefix) {
            break;
        }
        if k.len() == expected_len {
            let ek = EntityKey::from_be_bytes(k[prefix.len()..].try_into().expect("8"));
            let ext_id = decode_ext_id_from_main_value(&v, is_covering)?;
            out.push((ek, ext_id));
        }
        step = cur.next()?;
    }
    Ok(out)
}

/// O(log N) exact equality count pushdown using `KvRead::count_in` (or bounded cursor fallback).
/// Exact whenever `!encode_compound_values(vals).is_cut`.
pub fn count_eq<R: KvRead>(txn: &R, db: SubDbHandle, vals: &[&CanonicalValue]) -> Result<u64> {
    let enc = encode_compound_values(vals);
    let prefix = main_key_prefix(&enc.payload);
    let end = next_main_prefix(&prefix);
    count_range_headers(txn, db, &prefix, &end)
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

/// Returns the exclusive upper bound for a `TAG_MAIN`-prefixed slice (`prefix[0] == TAG_MAIN < 0xFF`).
pub fn next_main_prefix(prefix: &[u8]) -> Vec<u8> {
    next_prefix(prefix).unwrap_or_else(|| RANGE_MAIN.1.to_vec())
}

/// Range scan over `TAG_MAIN` returning matching `EntityKey`s in index order (ascending or descending).
///
/// - Handles both full-arity bounds and compound prefix bounds via self-delimiting `next_prefix`.
/// - Enforces domain-matched `PART_*` ranks per column so `Any` fields never bleed across distinct types.
/// - Includes the full `cut` tie group whenever a bound is `cut` (`> 240 B`) so zero false negatives occur.
pub fn scan_range<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    low: Option<(&[&CanonicalValue], bool)>,
    high: Option<(&[&CanonicalValue], bool)>,
    reverse: bool,
    limit: Option<usize>,
) -> Result<Vec<EntityKey>> {
    let mut out = Vec::new();
    scan_range_inner(txn, db, low, high, reverse, limit, |ek, _v| {
        out.push(ek);
        Ok(())
    })?;
    Ok(out)
}

/// Range scan over `TAG_MAIN` returning `(EntityKey, Option<ext_id>)` pairs in index order.
pub fn scan_range_with_ext_ids<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    low: Option<(&[&CanonicalValue], bool)>,
    high: Option<(&[&CanonicalValue], bool)>,
    reverse: bool,
    limit: Option<usize>,
    is_covering: bool,
) -> Result<Vec<(EntityKey, Option<String>)>> {
    let mut out = Vec::new();
    scan_range_inner(txn, db, low, high, reverse, limit, |ek, v| {
        let ext_id = decode_ext_id_from_main_value(v, is_covering)?;
        out.push((ek, ext_id));
        Ok(())
    })?;
    Ok(out)
}

pub(super) fn scan_range_inner<R: KvRead, F>(
    txn: &R,
    db: SubDbHandle,
    low: Option<(&[&CanonicalValue], bool)>,
    high: Option<(&[&CanonicalValue], bool)>,
    reverse: bool,
    limit: Option<usize>,
    mut on_entry: F,
) -> Result<()>
where
    F: FnMut(EntityKey, &[u8]) -> Result<()>,
{
    let cap = limit.unwrap_or(usize::MAX);
    if cap == 0 {
        return Ok(());
    }
    if let (Some((l_vals, l_inc)), Some((h_vals, h_inc))) = (low, high) {
        if l_vals.iter().zip(h_vals.iter()).any(|(lv, hv)| type_rank(lv) != type_rank(hv)) {
            return Ok(());
        }
        let mut prefix_ord = std::cmp::Ordering::Equal;
        for (lv, hv) in l_vals.iter().zip(h_vals.iter()) {
            let ord = compare_values_total(lv, hv);
            if ord != std::cmp::Ordering::Equal {
                prefix_ord = ord;
                break;
            }
        }
        if prefix_ord == std::cmp::Ordering::Greater
            || (prefix_ord == std::cmp::Ordering::Equal && l_vals.len() == h_vals.len() && (!l_inc || !h_inc))
        {
            return Ok(());
        }
    }
    let low_enc = low.map(|(vals, inc)| {
        let enc = encode_compound_values(vals);
        (main_key_prefix(&enc.payload), inc || enc.is_cut)
    });
    let high_enc = high.map(|(vals, inc)| {
        let enc = encode_compound_values(vals);
        (main_key_prefix(&enc.payload), inc || enc.is_cut)
    });

    let start_inc: Vec<u8> = match (&low_enc, &high_enc) {
        (Some((lb, true)), _) => lb.clone(),
        (Some((lb, false)), _) => next_main_prefix(lb),
        (None, Some((hb, _))) => match hb.get(1) {
            Some(&tag) => vec![TAG_MAIN, tag],
            None => RANGE_MAIN.0.to_vec(),
        },
        (None, None) => RANGE_MAIN.0.to_vec(),
    };

    let end_exc: Vec<u8> = match (&high_enc, &low_enc) {
        (Some((hb, true)), _) => next_main_prefix(hb),
        (Some((hb, false)), _) => hb.clone(),
        (None, Some((lb, _))) => match lb.get(1) {
            Some(&tag) => vec![TAG_MAIN, tag + 1],
            None => RANGE_MAIN.1.to_vec(),
        },
        (None, None) => RANGE_MAIN.1.to_vec(),
    };

    let mut count = 0usize;
    let mut cur = txn.cursor(db)?;
    let mut step = if !reverse {
        cur.seek_ge(&start_inc)?
    } else {
        match cur.seek_ge(&end_exc)? {
            Some(_) => cur.prev()?,
            None => cur.last()?,
        }
    };

    while let Some((k, v)) = step {
        if k.as_ref() < start_inc.as_slice() || k.as_ref() >= end_exc.as_slice() {
            break;
        }
        let (_, ek) = decode_main_entry_key(&k)?;
        on_entry(ek, &v)?;
        count += 1;
        if count >= cap {
            break;
        }
        step = if reverse { cur.prev()? } else { cur.next()? };
    }
    Ok(())
}

/// Scans entities whose first indexed string field starts with `prefix` (exact when `prefix.len() <= 240`,
/// or `cut`-prefix candidates when `prefix.len() > 240`).
pub fn scan_prefix_string<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    prefix: &str,
    limit: Option<usize>,
) -> Result<Vec<EntityKey>> {
    let mut out = Vec::new();
    scan_prefix_string_inner(txn, db, prefix, limit, |ek, _v| {
        out.push(ek);
        Ok(())
    })?;
    Ok(out)
}

/// Scans entities whose first indexed string field starts with `prefix`, returning `(EntityKey, Option<ext_id>)`.
pub fn scan_prefix_string_with_ext_ids<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    prefix: &str,
    limit: Option<usize>,
    is_covering: bool,
) -> Result<Vec<(EntityKey, Option<String>)>> {
    let mut out = Vec::new();
    scan_prefix_string_inner(txn, db, prefix, limit, |ek, v| {
        let ext_id = decode_ext_id_from_main_value(v, is_covering)?;
        out.push((ek, ext_id));
        Ok(())
    })?;
    Ok(out)
}

pub(super) fn scan_prefix_string_inner<R: KvRead, F>(
    txn: &R,
    db: SubDbHandle,
    prefix: &str,
    limit: Option<usize>,
    mut on_entry: F,
) -> Result<()>
where
    F: FnMut(EntityKey, &[u8]) -> Result<()>,
{
    let cap = limit.unwrap_or(usize::MAX);
    if cap == 0 {
        return Ok(());
    }
    let CompoundBounds::Range { start_inc, end_exc, .. } =
        compute_compound_bounds(&[], TrailingBound::StartsWith(prefix))
    else {
        return Ok(());
    };

    let mut count = 0usize;
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(&start_inc)?;
    while let Some((k, v)) = step {
        if k.as_ref() >= end_exc.as_slice() {
            break;
        }
        let (_, ek) = decode_main_entry_key(&k)?;
        on_entry(ek, &v)?;
        count += 1;
        if count >= cap {
            break;
        }
        step = cur.next()?;
    }
    Ok(())
}

/// Trailing range or string-prefix constraint on column `m` immediately following an equality
/// prefix `eq_prefix[0..m]` in a compound `Value` index.
#[derive(Debug, Clone, Copy)]
pub enum TrailingBound<'a> {
    None,
    Range { low: Option<(&'a CanonicalValue, bool)>, high: Option<(&'a CanonicalValue, bool)> },
    StartsWith(&'a str),
}

/// Result of computing compound `TAG_MAIN` byte boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompoundBounds {
    /// Non-empty half-open `[start_inc, end_exc)` byte range over `TAG_MAIN`.
    /// When `has_cut_bound` is `true`, at least one bound exceeded `240` bytes (`[0x00, 0x01]`),
    /// so `[start_inc, end_exc)` conservatively includes the full `cut` tie group (zero false
    /// negatives) and callers must apply residual primary-row filtering.
    Range { start_inc: Vec<u8>, end_exc: Vec<u8>, has_cut_bound: bool },
    /// Bounds are valid and provably match zero `TAG_MAIN` keys (e.g. `low > high` or cross-type).
    Empty,
}

/// Computes exact half-open `[start_inc, end_exc)` byte boundaries over `TAG_MAIN` for a compound
/// prefix `eq_prefix[0..m]` plus an optional [`TrailingBound`] on column `m`.
pub fn compute_compound_bounds(eq_prefix: &[&CanonicalValue], trailing: TrailingBound<'_>) -> CompoundBounds {
    // Fast provably-empty check on trailing `Range` before prefix encoding.
    if let TrailingBound::Range { low: Some((lv, l_inc)), high: Some((hv, h_inc)) } = trailing {
        if type_rank(lv) != type_rank(hv) {
            return CompoundBounds::Empty;
        }
        match compare_values_total(lv, hv) {
            std::cmp::Ordering::Greater => return CompoundBounds::Empty,
            std::cmp::Ordering::Equal if !l_inc || !h_inc => return CompoundBounds::Empty,
            _ => {}
        }
    }

    let mut prefix = Vec::new();
    prefix.push(TAG_MAIN);
    for v in eq_prefix {
        let part = encode_value_part(v, &mut prefix);
        if part.is_cut {
            // Compound tuple encoding stops immediately at the first `cut` column, so all matching
            // postings sit under `prefix .. next_main_prefix(&prefix)`.
            let end_exc = next_main_prefix(&prefix);
            return CompoundBounds::Range { start_inc: prefix, end_exc, has_cut_bound: true };
        }
    }

    let (start_inc, end_exc, has_cut_bound) = match trailing {
        TrailingBound::None => {
            if eq_prefix.is_empty() {
                (RANGE_MAIN.0.to_vec(), RANGE_MAIN.1.to_vec(), false)
            } else {
                let end = next_main_prefix(&prefix);
                (prefix, end, false)
            }
        }
        TrailingBound::Range { low, high } => {
            let low_part = low.map(|(v, inc)| {
                let mut buf = Vec::new();
                let p = encode_value_part(v, &mut buf);
                (buf, inc, p.is_cut)
            });
            let high_part = high.map(|(v, inc)| {
                let mut buf = Vec::new();
                let p = encode_value_part(v, &mut buf);
                (buf, inc, p.is_cut)
            });
            let has_cut =
                low_part.as_ref().is_some_and(|(_, _, c)| *c) || high_part.as_ref().is_some_and(|(_, _, c)| *c);
            let start = match (&low_part, &high_part) {
                (Some((lp, inc, l_cut)), _) => {
                    let mut k = prefix.clone();
                    k.extend_from_slice(lp);
                    if *inc || *l_cut { k } else { next_main_prefix(&k) }
                }
                (None, Some((hp, _, _))) => {
                    let mut k = prefix.clone();
                    k.push(hp[0]);
                    k
                }
                (None, None) => prefix.clone(),
            };
            let end = match (&high_part, &low_part) {
                (Some((hp, inc, h_cut)), _) => {
                    let mut k = prefix.clone();
                    k.extend_from_slice(hp);
                    if *inc || *h_cut { next_main_prefix(&k) } else { k }
                }
                (None, Some((lp, _, _))) => {
                    let mut k = prefix.clone();
                    k.push(lp[0]);
                    next_main_prefix(&k)
                }
                (None, None) => next_main_prefix(&prefix),
            };
            (start, end, has_cut)
        }
        TrailingBound::StartsWith(s) => {
            let raw = s.as_bytes();
            let mut start = prefix;
            start.push(PART_STRING);
            if raw.len() <= MAX_VALUE_PART_BYTES {
                for &b in raw {
                    if b == 0x00 {
                        start.push(0x00);
                        start.push(0xFF);
                    } else {
                        start.push(b);
                    }
                }
                let end = next_main_prefix(&start);
                (start, end, false)
            } else {
                encode_capped_order_bytes(&raw[..MAX_VALUE_PART_BYTES], true, &mut start);
                let end = next_main_prefix(&start);
                (start, end, true)
            }
        }
    };

    if start_inc == end_exc {
        return CompoundBounds::Empty;
    }
    CompoundBounds::Range { start_inc, end_exc, has_cut_bound }
}

/// Boundary filter applied ONLY to the initial `> 240 B` `cut` tie group when a keyset pagination
/// cursor (`afterCursor`) itself landed on a `cut` tuple.
#[derive(Debug, Clone, PartialEq)]
pub struct CutCursorFilter {
    pub cut_payload: Vec<u8>,
    pub cursor_tuple: Vec<CanonicalValue>,
    pub after_key: EntityKey,
}

/// Result of tightening `[base_start_inc, base_end_exc)` against a keyset pagination boundary.
#[derive(Debug, Clone, PartialEq)]
pub enum ValueKeysetBounds {
    Range { start_inc: Vec<u8>, end_exc: Vec<u8>, cut_filter: Option<CutCursorFilter> },
    Empty,
}

/// Intersects `[base_start_inc, base_end_exc)` with the strict keyset continuation after
/// `(cursor_val, after_key)` in ascending (`reverse = false`) or descending (`reverse = true`) order.
///
/// - `eq_prefix_vals`: bound equality prefix columns `index_fields[0..m]` (`&[]` on single-column indexes).
/// - `const_order_val`: `Some(v_j)` when `m == index_fields.len()` so the order column is already
///   fixed to `v_j`; `None` when the order column is `index_fields[m]`.
pub fn tighten_value_keyset_bounds(
    base_start_inc: &[u8],
    base_end_exc: &[u8],
    eq_prefix_vals: &[&CanonicalValue],
    const_order_val: Option<&CanonicalValue>,
    cursor_val: &CanonicalValue,
    after_key: EntityKey,
    reverse: bool,
) -> ValueKeysetBounds {
    if base_start_inc >= base_end_exc {
        return ValueKeysetBounds::Empty;
    }
    if let Some(const_val) = const_order_val {
        let ord = compare_values_total(const_val, cursor_val);
        let effective = if reverse { ord.reverse() } else { ord };
        return match effective {
            std::cmp::Ordering::Less => ValueKeysetBounds::Empty,
            std::cmp::Ordering::Greater => ValueKeysetBounds::Range {
                start_inc: base_start_inc.to_vec(),
                end_exc: base_end_exc.to_vec(),
                cut_filter: None,
            },
            std::cmp::Ordering::Equal => {
                let enc = encode_compound_values(eq_prefix_vals);
                if !enc.is_cut {
                    let (start_inc, end_exc) = if !reverse {
                        let Some(next_ek) = after_key.0.checked_add(1) else {
                            return ValueKeysetBounds::Empty;
                        };
                        let cur_lo = main_entity_key(&enc.payload, EntityKey(next_ek));
                        (base_start_inc.max(cur_lo.as_slice()).to_vec(), base_end_exc.to_vec())
                    } else {
                        if after_key.0 == 0 {
                            return ValueKeysetBounds::Empty;
                        }
                        let cur_hi = main_entity_key(&enc.payload, after_key);
                        (base_start_inc.to_vec(), base_end_exc.min(cur_hi.as_slice()).to_vec())
                    };
                    if start_inc >= end_exc {
                        ValueKeysetBounds::Empty
                    } else {
                        ValueKeysetBounds::Range { start_inc, end_exc, cut_filter: None }
                    }
                } else {
                    let cursor_tuple = eq_prefix_vals.iter().map(|v| (*v).clone()).collect();
                    ValueKeysetBounds::Range {
                        start_inc: base_start_inc.to_vec(),
                        end_exc: base_end_exc.to_vec(),
                        cut_filter: Some(CutCursorFilter { cut_payload: enc.payload, cursor_tuple, after_key }),
                    }
                }
            }
        };
    }

    let mut full_vals: Vec<&CanonicalValue> = Vec::with_capacity(eq_prefix_vals.len() + 1);
    full_vals.extend_from_slice(eq_prefix_vals);
    full_vals.push(cursor_val);
    let enc = encode_compound_values(&full_vals);

    if !enc.is_cut {
        let (start_inc, end_exc) = if !reverse {
            let cur_lo = match after_key.0.checked_add(1) {
                Some(next_ek) => main_entity_key(&enc.payload, EntityKey(next_ek)),
                None => next_main_prefix(&main_key_prefix(&enc.payload)),
            };
            (base_start_inc.max(cur_lo.as_slice()).to_vec(), base_end_exc.to_vec())
        } else {
            let cur_hi = main_entity_key(&enc.payload, after_key);
            (base_start_inc.to_vec(), base_end_exc.min(cur_hi.as_slice()).to_vec())
        };
        if start_inc >= end_exc {
            ValueKeysetBounds::Empty
        } else {
            ValueKeysetBounds::Range { start_inc, end_exc, cut_filter: None }
        }
    } else {
        let cur_prefix = main_key_prefix(&enc.payload);
        let (start_inc, end_exc) = if !reverse {
            (base_start_inc.max(cur_prefix.as_slice()).to_vec(), base_end_exc.to_vec())
        } else {
            let cur_hi = next_main_prefix(&cur_prefix);
            (base_start_inc.to_vec(), base_end_exc.min(cur_hi.as_slice()).to_vec())
        };
        if start_inc >= end_exc {
            ValueKeysetBounds::Empty
        } else {
            let cursor_tuple = full_vals.into_iter().cloned().collect();
            ValueKeysetBounds::Range {
                start_inc,
                end_exc,
                cut_filter: Some(CutCursorFilter { cut_payload: enc.payload, cursor_tuple, after_key }),
            }
        }
    }
}

fn compare_tuple_prefix(a: &[CanonicalValue], b: &[CanonicalValue]) -> std::cmp::Ordering {
    for (va, vb) in a.iter().zip(b.iter()) {
        let ord = compare_values_total(va, vb);
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

/// Resumable, pull-based forward/reverse cursor over a `TAG_MAIN` byte range `[start_inc, end_exc)`.
///
/// Streams 1-entry-per-entity `(EntityKey, payload, raw_value)` items directly from `TAG_MAIN` in
/// bounded batches, supporting O(log N) `rank`/`select` offset jumps on counted B-trees and exact
/// primary-row tie sorting on `> 240 B` `cut` groups when ordered (`order_tie_ctx.is_some()`).
#[derive(Debug, Clone)]
pub struct ValueIndexChunkCursor {
    pub(super) start_inc: Vec<u8>,
    pub(super) end_exc: Vec<u8>,
    pub(super) start_override: Option<Vec<u8>>,
    pub(super) reverse: bool,
    pub(super) started: bool,
    pub(super) done: bool,
    /// Last raw B-tree key consumed from `TAG_MAIN` (used as the exclusive resume bound on the next pull).
    pub(super) resume_key: Vec<u8>,
    /// Most recently yielded `(EntityKey, payload_bytes)` (distinct from `resume_key` when a `cut` tie group was re-ordered).
    pub(super) last_yielded: Option<(EntityKey, Vec<u8>)>,
    pub(super) order_tie_ctx: Option<(SystemDbs, Vec<FieldId>)>,
    pub(super) cut_cursor_filter: Option<CutCursorFilter>,
    pub(super) skip_remaining: usize,
    pub(super) buffered: VecDeque<(EntityKey, Vec<u8>, Vec<u8>)>,
}

impl ValueIndexChunkCursor {
    pub fn new(start_inc: Vec<u8>, end_exc: Vec<u8>, reverse: bool) -> Self {
        let done = start_inc >= end_exc;
        Self {
            start_inc,
            end_exc,
            start_override: None,
            reverse,
            started: false,
            done,
            resume_key: Vec::new(),
            last_yielded: None,
            order_tie_ctx: None,
            cut_cursor_filter: None,
            skip_remaining: 0,
            buffered: VecDeque::new(),
        }
    }

    /// Creates an ordered cursor that resolves `> 240 B` `cut` tie groups in exact `(tie_fields, EntityKey)`
    /// order and optionally filters an initial `cut` keyset pagination boundary (`cut_cursor_filter`).
    pub fn with_order(
        start_inc: Vec<u8>,
        end_exc: Vec<u8>,
        reverse: bool,
        dbs: SystemDbs,
        tie_fields: Vec<FieldId>,
        cut_cursor_filter: Option<CutCursorFilter>,
    ) -> Self {
        let mut cur = Self::new(start_inc, end_exc, reverse);
        cur.order_tie_ctx = Some((dbs, tie_fields));
        cur.cut_cursor_filter = cut_cursor_filter;
        cur
    }

    pub fn is_done(&self) -> bool {
        self.done && self.buffered.is_empty()
    }

    /// Returns `(EntityKey, encoded_payload)` for the most recently yielded `TAG_MAIN` entry, if any.
    pub fn last_entry(&self) -> Option<(EntityKey, &[u8])> {
        self.last_yielded.as_ref().map(|(ek, p)| (*ek, p.as_slice()))
    }

    /// Advances the cursor's starting position by `offset` matching entries in O(log N) using
    /// `KvRead::rank` + `KvRead::select` when supported by the backend (with cursor-skip fallback).
    pub fn skip_offset<R: KvRead>(&mut self, txn: &R, db: SubDbHandle, offset: u64) -> Result<()> {
        if self.done || offset == 0 {
            return Ok(());
        }
        debug_assert!(!self.started, "skip_offset must be called before pulling entries");
        if self.cut_cursor_filter.is_none()
            && let (Some(base_rank), Some(end_rank)) = (txn.rank(db, &self.start_inc)?, txn.rank(db, &self.end_exc)?)
        {
            let total = end_rank.saturating_sub(base_rank);
            if offset >= total {
                self.done = true;
                return Ok(());
            }
            let target_rank = if !self.reverse { base_rank + offset } else { end_rank - 1 - offset };
            let Some(Some((k, _))) = txn.select(db, target_rank)? else {
                self.done = true;
                return Ok(());
            };
            let k_owned = k.into_owned();
            if let Some((_, ref tie_fields)) = self.order_tie_ctx {
                let (sel_payload, _) = decode_main_entry_key(&k_owned)?;
                if payload_is_cut(sel_payload, tie_fields.len())? {
                    let sel_prefix = k_owned[..k_owned.len() - 8].to_vec();
                    let mut cur = txn.cursor(db)?;
                    let mut back_steps = 0usize;
                    let mut group_start = k_owned;
                    let _ = cur.seek_ge(&group_start)?;
                    loop {
                        let prev_step = if self.reverse { cur.next()? } else { cur.prev()? };
                        let Some((pk, _)) = prev_step else { break };
                        if pk.len() < 10 || pk[..pk.len() - 8] != sel_prefix[..] {
                            break;
                        }
                        back_steps += 1;
                        group_start = pk.into_owned();
                    }
                    self.skip_remaining = back_steps;
                    self.start_override = Some(group_start);
                    return Ok(());
                }
            }
            self.start_override = Some(k_owned);
            return Ok(());
        }

        // Fallback for backends without counted B-trees (or when `cut_cursor_filter` is active): skip via cursor.
        let mut remaining = offset;
        let mut sink = Vec::with_capacity(256);
        while !self.is_done() && remaining > 0 {
            sink.clear();
            let want = remaining.min(256) as usize;
            let got = self.next_keys(txn, db, want, &mut sink)?;
            if got == 0 {
                break;
            }
            remaining -= got as u64;
        }
        self.last_yielded = None;
        Ok(())
    }

    fn fetch_raw_batch<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        raw_want: usize,
    ) -> Result<(Vec<elmdb_storage::OwnedKvEntry>, bool)> {
        let (start_b, end_b) = if !self.started {
            if let Some(ref start_k) = self.start_override {
                if !self.reverse {
                    (Bound::Included(start_k.as_slice()), Bound::Excluded(self.end_exc.as_slice()))
                } else {
                    (Bound::Included(self.start_inc.as_slice()), Bound::Included(start_k.as_slice()))
                }
            } else {
                (Bound::Included(self.start_inc.as_slice()), Bound::Excluded(self.end_exc.as_slice()))
            }
        } else if !self.reverse {
            (Bound::Excluded(self.resume_key.as_slice()), Bound::Excluded(self.end_exc.as_slice()))
        } else {
            (Bound::Included(self.start_inc.as_slice()), Bound::Excluded(self.resume_key.as_slice()))
        };

        if let Some(rows) = txn.scan_range_bounded(db, start_b, end_b, self.reverse, raw_want)? {
            self.started = true;
            let exhausted = rows.len() < raw_want;
            return Ok((rows, exhausted));
        }

        let mut rows = Vec::new();
        let broke = txn.scan_with(db, start_b, end_b, self.reverse, |k, v| -> Result<_> {
            rows.push((k.to_vec(), v.to_vec()));
            if rows.len() == raw_want {
                Ok(std::ops::ControlFlow::Break(()))
            } else {
                Ok(std::ops::ControlFlow::Continue(()))
            }
        })?;
        self.started = true;
        Ok((rows, broke.is_none()))
    }

    pub(super) fn pull_entries<R: KvRead, F>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        demand: usize,
        mut on_entry: F,
    ) -> Result<usize>
    where
        F: FnMut(EntityKey, &[u8], &[u8]) -> Result<()>,
    {
        if demand == 0 {
            return Ok(0);
        }
        let mut emitted = 0usize;
        while emitted < demand {
            let Some((ek, payload, v)) = self.buffered.pop_front() else {
                break;
            };
            on_entry(ek, &payload, &v)?;
            self.last_yielded = Some((ek, payload));
            emitted += 1;
        }
        if emitted == demand || self.done {
            return Ok(emitted);
        }

        while !self.done && emitted < demand {
            let raw_want = (demand - emitted).saturating_add(self.skip_remaining);
            let (mut rows, mut exhausted) = self.fetch_raw_batch(txn, db, raw_want)?;
            if rows.is_empty() {
                self.done = true;
                break;
            }
            self.resume_key.clear();
            self.resume_key.extend_from_slice(&rows.last().expect("non-empty").0);

            let Some((dbs, ref tie_fields)) = self.order_tie_ctx.clone() else {
                for (k, v) in rows {
                    let (payload, ek) = decode_main_entry_key(&k)?;
                    if self.skip_remaining > 0 {
                        self.skip_remaining -= 1;
                        continue;
                    }
                    on_entry(ek, payload, &v)?;
                    self.last_yielded = Some((ek, payload.to_vec()));
                    emitted += 1;
                }
                if exhausted {
                    self.done = true;
                }
                continue;
            };

            let arity = tie_fields.len();
            let mut any_cut = false;
            for (k, _) in &rows {
                let (payload, _) = decode_main_entry_key(k)?;
                if payload_is_cut(payload, arity)? {
                    any_cut = true;
                    break;
                }
            }

            if !any_cut {
                for (k, v) in rows {
                    let (payload, ek) = decode_main_entry_key(&k)?;
                    if self.skip_remaining > 0 {
                        self.skip_remaining -= 1;
                        continue;
                    }
                    on_entry(ek, payload, &v)?;
                    self.last_yielded = Some((ek, payload.to_vec()));
                    emitted += 1;
                }
                if exhausted {
                    self.done = true;
                }
                continue;
            }

            // If the final entry of a full batch is `cut`, drain any remaining adjacent keys of
            // that same `cut` tie group so a tie group is never split across chunk boundaries!
            if !exhausted {
                let last_k = rows.last().expect("non-empty").0.clone();
                let (last_p, _) = decode_main_entry_key(&last_k)?;
                if payload_is_cut(last_p, arity)? {
                    let tie_prefix = &last_k[..last_k.len() - 8];
                    let mut cur = txn.cursor(db)?;
                    let _ = cur.seek_ge(&last_k)?;
                    loop {
                        let next_step = if self.reverse { cur.prev()? } else { cur.next()? };
                        let Some((nk, nv)) = next_step else {
                            exhausted = true;
                            break;
                        };
                        if nk.len() < 10 || &nk[..nk.len() - 8] != tie_prefix {
                            break;
                        }
                        let nk_owned = nk.into_owned();
                        self.resume_key.clear();
                        self.resume_key.extend_from_slice(&nk_owned);
                        rows.push((nk_owned, nv.into_owned()));
                    }
                }
            }

            let mut idx = 0usize;
            while idx < rows.len() {
                let (payload_0, ek_0) = decode_main_entry_key(&rows[idx].0)?;
                if !payload_is_cut(payload_0, arity)? {
                    let p_vec = payload_0.to_vec();
                    let v_vec = std::mem::take(&mut rows[idx].1);
                    idx += 1;
                    if self.skip_remaining > 0 {
                        self.skip_remaining -= 1;
                    } else if emitted < demand {
                        on_entry(ek_0, &p_vec, &v_vec)?;
                        self.last_yielded = Some((ek_0, p_vec));
                        emitted += 1;
                    } else {
                        self.buffered.push_back((ek_0, p_vec, v_vec));
                    }
                    continue;
                }

                // Collect contiguous `cut` tie group sharing `cut_payload`.
                let cut_payload = payload_0.to_vec();
                let g_start = idx;
                idx += 1;
                while idx < rows.len() {
                    let (p_i, _) = decode_main_entry_key(&rows[idx].0)?;
                    if p_i != cut_payload.as_slice() {
                        break;
                    }
                    idx += 1;
                }
                let g_len = idx - g_start;
                let matches_cut_filter =
                    self.cut_cursor_filter.as_ref().is_some_and(|cf| cf.cut_payload == cut_payload);

                if g_len == 1 && !matches_cut_filter {
                    let v_vec = std::mem::take(&mut rows[g_start].1);
                    if self.skip_remaining > 0 {
                        self.skip_remaining -= 1;
                    } else if emitted < demand {
                        on_entry(ek_0, &cut_payload, &v_vec)?;
                        self.last_yielded = Some((ek_0, cut_payload));
                        emitted += 1;
                    } else {
                        self.buffered.push_back((ek_0, cut_payload, v_vec));
                    }
                    continue;
                }

                struct TieEntry {
                    ek: EntityKey,
                    val_bytes: Vec<u8>,
                    tuple: Vec<CanonicalValue>,
                }
                let mut group = Vec::with_capacity(g_len);
                for slot in &mut rows[g_start..idx] {
                    let (_, ek) = decode_main_entry_key(&slot.0)?;
                    let partial = read_packed_row_projected(txn, &dbs, ek, |fid| tie_fields.contains(&fid))?;
                    let tuple: Vec<CanonicalValue> = tie_fields
                        .iter()
                        .map(|fid| {
                            partial.as_ref().and_then(|r| r.fields.get(fid).cloned()).unwrap_or(CanonicalValue::Null)
                        })
                        .collect();
                    if matches_cut_filter {
                        let cf = self.cut_cursor_filter.as_ref().expect("checked");
                        let ord = compare_tuple_prefix(&tuple, &cf.cursor_tuple).then_with(|| ek.cmp(&cf.after_key));
                        let keep = if self.reverse {
                            ord == std::cmp::Ordering::Less
                        } else {
                            ord == std::cmp::Ordering::Greater
                        };
                        if !keep {
                            continue;
                        }
                    }
                    group.push(TieEntry { ek, val_bytes: std::mem::take(&mut slot.1), tuple });
                }

                let rev = self.reverse;
                group.sort_by(|a, b| {
                    let ord = compare_tuple_prefix(&a.tuple, &b.tuple).then_with(|| a.ek.cmp(&b.ek));
                    if rev { ord.reverse() } else { ord }
                });

                for item in group {
                    if self.skip_remaining > 0 {
                        self.skip_remaining -= 1;
                    } else if emitted < demand {
                        on_entry(item.ek, &cut_payload, &item.val_bytes)?;
                        self.last_yielded = Some((item.ek, cut_payload.clone()));
                        emitted += 1;
                    } else {
                        self.buffered.push_back((item.ek, cut_payload.clone(), item.val_bytes));
                    }
                }
            }

            if exhausted {
                self.done = true;
            }
        }
        Ok(emitted)
    }

    /// Pulls up to `demand` matching `EntityKey`s into `out`, returning the number of keys pushed.
    pub fn next_keys<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        demand: usize,
        out: &mut Vec<EntityKey>,
    ) -> Result<usize> {
        self.pull_entries(txn, db, demand, |ek, _payload, _v| {
            out.push(ek);
            Ok(())
        })
    }

    /// Pulls up to `demand` matching `(EntityKey, Option<ext_id>)` pairs into `out`.
    pub fn next_keys_with_ext_ids<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        demand: usize,
        is_covering: bool,
        out: &mut Vec<(EntityKey, Option<String>)>,
    ) -> Result<usize> {
        self.pull_entries(txn, db, demand, |ek, _payload, v| {
            let ext_id = decode_ext_id_from_main_value(v, is_covering)?;
            out.push((ek, ext_id));
            Ok(())
        })
    }

    /// Pulls up to `demand` matching `(EntityKey, payload_bytes)` pairs for covering-index scans.
    pub fn next_covered<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        demand: usize,
        out: &mut Vec<(EntityKey, Vec<u8>)>,
    ) -> Result<usize> {
        self.pull_entries(txn, db, demand, |ek, payload, _v| {
            out.push((ek, payload.to_vec()));
            Ok(())
        })
    }

    /// Pulls up to `demand` matching `(EntityKey, key_payload_bytes, raw_value_bytes)` tuples for
    /// zero-entity-get covering-index scans (supporting both plain `ext_id` and covering `INCLUDE` values).
    pub fn next_covered_raw<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        demand: usize,
        out: &mut Vec<(EntityKey, Vec<u8>, Vec<u8>)>,
    ) -> Result<usize> {
        self.pull_entries(txn, db, demand, |ek, payload, v| {
            out.push((ek, payload.to_vec(), v.to_vec()));
            Ok(())
        })
    }

    /// Pulls up to `demand` matching `(EntityKey, payload_bytes, Option<ext_id>)` tuples for
    /// zero-entity-get covering-index scans.
    pub fn next_covered_with_ext_ids<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        demand: usize,
        is_covering: bool,
        out: &mut Vec<(EntityKey, Vec<u8>, Option<String>)>,
    ) -> Result<usize> {
        self.pull_entries(txn, db, demand, |ek, payload, v| {
            let ext_id = decode_ext_id_from_main_value(v, is_covering)?;
            out.push((ek, payload.to_vec(), ext_id));
            Ok(())
        })
    }
}

/// Counts total matching entities across `[start_inc, end_exc)` in `TAG_MAIN` in O(log N) via
/// `KvRead::count_in` (with cursor fallback on uncounted backends).
pub fn count_range_headers<R: KvRead>(txn: &R, db: SubDbHandle, start_inc: &[u8], end_exc: &[u8]) -> Result<u64> {
    if start_inc >= end_exc {
        return Ok(0);
    }
    if let Some(n) = txn.count_in(db, Bound::Included(start_inc), Bound::Excluded(end_exc))? {
        return Ok(n);
    }
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(start_inc)?;
    let mut total = 0u64;
    while let Some((k, _)) = step {
        if k.as_ref() >= end_exc {
            break;
        }
        let _ = decode_main_entry_key(&k)?;
        total = total.saturating_add(1);
        step = cur.next()?;
    }
    Ok(total)
}

/// Visits every distinct `(payload, count)` group in `[start_inc, end_exc)` over `TAG_MAIN` —
/// ideal for zero-entity covering `Sum` and `GroupBy(counts_only)`!
pub fn for_each_range_header<R: KvRead, F>(
    txn: &R,
    db: SubDbHandle,
    start_inc: &[u8],
    end_exc: &[u8],
    mut f: F,
) -> Result<()>
where
    F: FnMut(&[u8], u64) -> Result<()>,
{
    if start_inc >= end_exc {
        return Ok(());
    }
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(start_inc)?;
    let mut cur_payload: Vec<u8> = Vec::new();
    let mut cur_count: u64 = 0;
    while let Some((k, _)) = step {
        if k.as_ref() >= end_exc {
            break;
        }
        let (payload, _) = decode_main_entry_key(&k)?;
        if cur_count > 0 && payload == cur_payload.as_slice() {
            cur_count = cur_count.saturating_add(1);
        } else {
            if cur_count > 0 {
                f(&cur_payload, cur_count)?;
            }
            cur_payload.clear();
            cur_payload.extend_from_slice(payload);
            cur_count = 1;
        }
        step = cur.next()?;
    }
    if cur_count > 0 {
        f(&cur_payload, cur_count)?;
    }
    Ok(())
}

/// Visits every individual `(payload, EntityKey)` posting in `[start_inc, end_exc)` over `TAG_MAIN`
/// so callers (`CoveringGroupBy`) can decode exact non-cut keys in 0 gets while resolving `cut`
/// (`> 240 B`) postings individually from primary rows.
pub fn for_each_range_posting<R: KvRead, F>(
    txn: &R,
    db: SubDbHandle,
    start_inc: &[u8],
    end_exc: &[u8],
    mut f: F,
) -> Result<()>
where
    F: FnMut(&[u8], EntityKey) -> Result<()>,
{
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(start_inc)?;
    while let Some((k, _)) = step {
        if k.as_ref() >= end_exc {
            break;
        }
        let (payload, ek) = decode_main_entry_key(&k)?;
        f(payload, ek)?;
        step = cur.next()?;
    }
    Ok(())
}

/// Bounded O(log N) / O(1) cardinality probe over `[start_inc, end_exc)`.
///
/// Uses exact `KvRead::count_in` when supported by the backend (`exact == true`), or samples up
/// to `max_probe_keys` entries on uncounted backends.
pub fn probe_range_cardinality<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    start_inc: &[u8],
    end_exc: &[u8],
    max_probe_keys: usize,
) -> Result<(u64, bool)> {
    if start_inc >= end_exc || max_probe_keys == 0 {
        return Ok((0, start_inc >= end_exc));
    }
    if let Some(n) = txn.count_in(db, Bound::Included(start_inc), Bound::Excluded(end_exc))? {
        return Ok((n, true));
    }
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(start_inc)?;
    let mut total = 0u64;
    while let Some((k, _)) = step {
        if k.as_ref() >= end_exc {
            return Ok((total, true));
        }
        if total as usize >= max_probe_keys {
            return Ok((total, false));
        }
        let _ = decode_main_entry_key(&k)?;
        total = total.saturating_add(1);
        step = cur.next()?;
    }
    Ok((total, true))
}

/// Control decision returned by a caller's DFA/automaton during [`scan_string_keys_guided`].
#[derive(Debug, Clone, PartialEq)]
pub enum GuidedAction {
    Accept(f64),
    Skip,
    SeekTo(Vec<u8>),
    Stop,
}

pub type GuidedStringScanResult = (Vec<(EntityKey, f64)>, Vec<EntityKey>);

/// DFA-guided sorted B+Tree scan over the `PART_STRING` partition of a single-field `Value` index,
/// returning `(accepted_non_cut_hits, cut_candidates)` so `> 240 B` `cut` strings are collected in
/// the same pass with zero extra seeks and never decoded as truncated UTF-8.
pub fn scan_string_keys_guided_with_cut_candidates<R: KvRead, F>(
    txn: &R,
    db: SubDbHandle,
    mut decide: F,
) -> Result<GuidedStringScanResult>
where
    F: FnMut(&str) -> Result<GuidedAction>,
{
    let mut out: Vec<(EntityKey, f64)> = Vec::new();
    let mut cut_candidates: Vec<EntityKey> = Vec::new();
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(&[TAG_MAIN, PART_STRING])?;
    let mut last_payload: Vec<u8> = Vec::new();
    let mut last_accept: Option<f64> = None;
    let mut last_skip = false;
    while let Some((k, _)) = step {
        if k.len() < 2 || k[0] != TAG_MAIN || k[1] != PART_STRING {
            break;
        }
        let (payload, ek) = decode_main_entry_key(&k)?;
        if payload_is_cut(payload, 1)? {
            // Validate framing integrity without running `from_utf8` on a 240-byte cut slice.
            let _ = decode_capped_order_bytes(&payload[1..])?;
            cut_candidates.push(ek);
            step = cur.next()?;
            continue;
        }
        if !last_payload.is_empty() && payload == last_payload.as_slice() {
            if let Some(score) = last_accept {
                out.push((ek, score));
                step = cur.next()?;
                continue;
            }
            if last_skip {
                step = cur.next()?;
                continue;
            }
        }
        let (raw_str, _, _) = decode_capped_order_bytes(&payload[1..])?;
        let s = String::from_utf8(raw_str)
            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in string value index key"))?;
        last_payload.clear();
        last_payload.extend_from_slice(payload);
        last_accept = None;
        last_skip = false;
        match decide(&s)? {
            GuidedAction::Accept(score) => {
                last_accept = Some(score);
                out.push((ek, score));
                step = cur.next()?;
            }
            GuidedAction::Skip => {
                last_skip = true;
                step = cur.next()?;
            }
            GuidedAction::SeekTo(target_bytes) => {
                let mut seek_key = Vec::new();
                seek_key.push(TAG_MAIN);
                seek_key.push(PART_STRING);
                for &b in target_bytes.iter().take(MAX_VALUE_PART_BYTES) {
                    if b == 0x00 {
                        seek_key.push(0x00);
                        seek_key.push(0xFF);
                    } else {
                        seek_key.push(b);
                    }
                }
                if target_bytes.len() > MAX_VALUE_PART_BYTES {
                    seek_key.push(0x00);
                    seek_key.push(0x01);
                }
                if seek_key.as_slice() > k.as_ref() {
                    step = cur.seek_ge(&seek_key)?;
                } else {
                    last_skip = true;
                    step = cur.next()?;
                }
            }
            GuidedAction::Stop => break,
        }
    }
    Ok((out, cut_candidates))
}

/// DFA-guided sorted B+Tree scan over non-cut `PART_STRING` keys of a single-field `Value` index.
pub fn scan_string_keys_guided<R: KvRead, F>(txn: &R, db: SubDbHandle, decide: F) -> Result<Vec<(EntityKey, f64)>>
where
    F: FnMut(&str) -> Result<GuidedAction>,
{
    Ok(scan_string_keys_guided_with_cut_candidates(txn, db, decide)?.0)
}
