use super::*;
use crate::CutScan;

// ---------------------------------------------------------------------------
// Query read helpers (consumed by `elmdb-query`)
// ---------------------------------------------------------------------------

/// Exact prefix lookup in `TAG_MAIN` returning all matching `EntityKey`s in ascending order.
/// When `encode_compound_values(vals).is_cut` is `true`, returns all `cut`-prefix candidates.
pub fn lookup_eq<R: KvRead>(txn: &R, db: SubDbHandle, vals: &[&CanonicalValue]) -> Result<Vec<EntityKey>> {
    lookup_eq_budgeted(txn, db, vals, &mut crate::ScanBudget::unbounded())
}

pub fn lookup_eq_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    vals: &[&CanonicalValue],
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<EntityKey>> {
    let enc = encode_compound_values(vals);
    let prefix = main_key_prefix(&enc.payload);
    let end_exc = next_main_prefix(&prefix);
    let expected_len = prefix.len() + 8;
    budget.check_cancel()?;
    let mut out = Vec::new();
    txn.scan_with(
        db,
        Bound::Included(prefix.as_slice()),
        Bound::Excluded(end_exc.as_slice()),
        false,
        |k, _| -> Result<std::ops::ControlFlow<()>> {
            if k.len() == expected_len {
                budget.charge(8)?;
                let ek = EntityKey::from_be_bytes(k[prefix.len()..].try_into().expect("8"));
                out.push(ek);
            }
            Ok(std::ops::ControlFlow::Continue(()))
        },
    )?;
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
    lookup_eq_with_ext_ids_budgeted(txn, db, vals, is_covering, &mut crate::ScanBudget::unbounded())
}

pub fn lookup_eq_with_ext_ids_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    vals: &[&CanonicalValue],
    is_covering: bool,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<(EntityKey, Option<String>)>> {
    let enc = encode_compound_values(vals);
    let prefix = main_key_prefix(&enc.payload);
    let end_exc = next_main_prefix(&prefix);
    let expected_len = prefix.len() + 8;
    budget.check_cancel()?;
    let mut out = Vec::new();
    txn.scan_with(
        db,
        Bound::Included(prefix.as_slice()),
        Bound::Excluded(end_exc.as_slice()),
        false,
        |k, v| -> Result<std::ops::ControlFlow<()>> {
            if k.len() == expected_len {
                let ek = EntityKey::from_be_bytes(k[prefix.len()..].try_into().expect("8"));
                let ext_id = decode_ext_id_from_main_value(v, is_covering)?;
                budget.charge(16 + ext_id.as_ref().map_or(0, String::len))?;
                out.push((ek, ext_id));
            }
            Ok(std::ops::ControlFlow::Continue(()))
        },
    )?;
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
    scan_range_budgeted(txn, db, low, high, reverse, limit, &mut crate::ScanBudget::unbounded())
}

pub fn scan_range_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    low: Option<(&[&CanonicalValue], bool)>,
    high: Option<(&[&CanonicalValue], bool)>,
    reverse: bool,
    limit: Option<usize>,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<EntityKey>> {
    budget.check_cancel()?;
    let mut out = Vec::new();
    scan_range_inner(txn, db, low, high, reverse, limit, |ek, _v| {
        budget.charge(8)?;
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
    scan_range_with_ext_ids_budgeted(
        txn,
        db,
        low,
        high,
        reverse,
        limit,
        is_covering,
        &mut crate::ScanBudget::unbounded(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn scan_range_with_ext_ids_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    low: Option<(&[&CanonicalValue], bool)>,
    high: Option<(&[&CanonicalValue], bool)>,
    reverse: bool,
    limit: Option<usize>,
    is_covering: bool,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<(EntityKey, Option<String>)>> {
    budget.check_cancel()?;
    let mut out = Vec::new();
    scan_range_inner(txn, db, low, high, reverse, limit, |ek, v| {
        let ext_id = decode_ext_id_from_main_value(v, is_covering)?;
        budget.charge(16 + ext_id.as_ref().map_or(0, String::len))?;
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

    if start_inc >= end_exc {
        return Ok(());
    }
    let mut count = 0usize;
    txn.scan_with(
        db,
        Bound::Included(start_inc.as_slice()),
        Bound::Excluded(end_exc.as_slice()),
        reverse,
        |k, v| -> Result<std::ops::ControlFlow<()>> {
            let (_, ek) = decode_main_entry_key(k)?;
            on_entry(ek, v)?;
            count += 1;
            if count == cap { Ok(std::ops::ControlFlow::Break(())) } else { Ok(std::ops::ControlFlow::Continue(())) }
        },
    )?;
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
    scan_prefix_string_budgeted(txn, db, prefix, limit, &mut crate::ScanBudget::unbounded())
}

pub fn scan_prefix_string_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    prefix: &str,
    limit: Option<usize>,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<EntityKey>> {
    budget.check_cancel()?;
    let mut out = Vec::new();
    scan_prefix_string_inner(txn, db, prefix, limit, |ek, _v| {
        budget.charge(8)?;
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
    scan_prefix_string_with_ext_ids_budgeted(txn, db, prefix, limit, is_covering, &mut crate::ScanBudget::unbounded())
}

pub fn scan_prefix_string_with_ext_ids_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    prefix: &str,
    limit: Option<usize>,
    is_covering: bool,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<(EntityKey, Option<String>)>> {
    budget.check_cancel()?;
    let mut out = Vec::new();
    scan_prefix_string_inner(txn, db, prefix, limit, |ek, v| {
        let ext_id = decode_ext_id_from_main_value(v, is_covering)?;
        budget.charge(16 + ext_id.as_ref().map_or(0, String::len))?;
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
    txn.scan_with(
        db,
        Bound::Included(start_inc.as_slice()),
        Bound::Excluded(end_exc.as_slice()),
        false,
        |k, v| -> Result<std::ops::ControlFlow<()>> {
            let (_, ek) = decode_main_entry_key(k)?;
            on_entry(ek, v)?;
            count += 1;
            if count == cap { Ok(std::ops::ControlFlow::Break(())) } else { Ok(std::ops::ControlFlow::Continue(())) }
        },
    )?;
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

/// Owned by exactly one immutable snapshot. Retain at most one ordered
/// collision group, capped independently of the caller's query budget.
#[derive(Default)]
pub struct CutCache(elmdb_storage::locks::sync::RwLock<Option<Arc<CutGroup>>>);

const MAX_CACHED_GROUP_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
struct CutGroup {
    bytes: usize,
    db: SubDbHandle,
    first: Vec<u8>,
    end: Vec<u8>,
    reverse: bool,
    fields: Vec<FieldId>,
    resume: Vec<u8>,
    exhausted: bool,
    rows: Vec<CutRow>,
}

#[derive(Debug)]
struct CutRow {
    key: EntityKey,
    posting: Vec<u8>,
    tuple: Vec<CanonicalValue>,
}

impl CutGroup {
    fn payload(&self) -> &[u8] {
        &self.first[1..self.first.len() - 8]
    }
}

fn load_tie_fields<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    fields: &[FieldId],
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<CanonicalValue>> {
    use elmdb_engine::{
        PackedRowRef,
        row::{blob_key, decode_spilled_blob_budgeted},
    };
    let Some((mut row, _, spills)) = txn.get_with(dbs.entities, &key.to_ne_bytes(), |raw| {
        PackedRowRef::parse(raw)?.decode_inline_and_plan_blobs_budgeted(
            false,
            false,
            |fid| fields.contains(&fid),
            budget,
        )
    })?
    else {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "missing row in ordered index"));
    };
    budget.charge(fields.len().saturating_mul(std::mem::size_of::<CanonicalValue>()))?;
    for (fid, len) in spills {
        let value = txn
            .get_with(dbs.blobs, &blob_key(key, fid), |raw| decode_spilled_blob_budgeted(len, raw, None, budget))?
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing ordered field blob"))?;
        row.fields.insert(fid, value);
    }
    Ok(fields.iter().map(|id| row.fields.remove(id).unwrap_or(CanonicalValue::Null)).collect())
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
    buffered: Option<(Arc<CutGroup>, usize)>,
    // The snapshot retains one group even after the cursor exhausts it.
    cache_bytes: usize,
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
            buffered: None,
            cache_bytes: 0,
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
        self.done && self.buffered.is_none()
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
        // Backends without rank/select skip through the normal pull, keeping
        // cancellation and the query budget active even for skipped groups.
        self.skip_remaining = usize::try_from(offset).unwrap_or(usize::MAX);
        if self.cut_cursor_filter.is_some() {
            return Ok(());
        }
        let (Some(base), Some(end)) = (txn.rank(db, &self.start_inc)?, txn.rank(db, &self.end_exc)?) else {
            return Ok(());
        };
        if offset >= end.saturating_sub(base) {
            self.done = true;
            return Ok(());
        }
        let target = if self.reverse { end - 1 - offset } else { base + offset };
        let Some(Some((k, _))) = txn.select(db, target)? else {
            return Ok(());
        };
        if let Some((_, fields)) = &self.order_tie_ctx
            && payload_is_cut(decode_main_entry_key(&k)?.0, fields.len())?
        {
            // A cut group is physically in entity-key order. Jump to its edge
            // by rank, then skip within the logically sorted group in O(1).
            let prefix = &k[..k.len() - 8];
            let edge = if self.reverse {
                let Some(upper) = txn.rank(db, &next_main_prefix(prefix))? else { return Ok(()) };
                upper.min(end).saturating_sub(1)
            } else {
                let Some(lower) = txn.rank(db, prefix)? else { return Ok(()) };
                lower.max(base)
            };
            let Some(Some((first, _))) = txn.select(db, edge)? else { return Ok(()) };
            self.start_override = Some(first.into_owned());
            self.skip_remaining = edge.abs_diff(target) as usize;
        } else {
            self.start_override = Some(k.into_owned());
            self.skip_remaining = 0;
        }
        Ok(())
    }

    /// Streams up to `demand` matching `(EntityKey, borrowed_payload, borrowed_value)` entries
    /// directly from B-tree leaf pages with zero `Vec<u8>` allocations per non-cut row.
    pub fn visit_entries<R: KvRead, F>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        demand: usize,
        mut on_entry: F,
    ) -> Result<usize>
    where
        F: FnMut(EntityKey, &[u8], &[u8]) -> Result<()>,
    {
        self.visit_budgeted(
            txn,
            db,
            demand,
            CutScan { cache: None, budget: crate::ScanBudget::unbounded() },
            |key, payload, value, _| on_entry(key, payload, value),
        )
    }

    pub fn visit_budgeted<R: KvRead, F>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        demand: usize,
        scan: CutScan<'_>,
        mut on_entry: F,
    ) -> Result<usize>
    where
        F: FnMut(EntityKey, &[u8], &[u8], &mut crate::ScanBudget<'_>) -> Result<()>,
    {
        let mut budget = scan.budget;
        let mut emitted = 0usize;
        let tie_arity = self.order_tie_ctx.as_ref().map(|(_, fids)| fids.len());

        while emitted < demand {
            if let Some((group, mut pos)) = self.buffered.take() {
                let skip = self.skip_remaining.min(group.rows.len() - pos);
                self.skip_remaining -= skip;
                pos += skip;
                let end = group.rows.len().min(pos.saturating_add(demand - emitted));
                for row in &group.rows[pos..end] {
                    budget.check_cancel()?;
                    on_entry(row.key, group.payload(), &row.posting, &mut budget)?;
                    self.last_yielded = Some((row.key, group.payload().to_vec()));
                    emitted += 1;
                }
                if end < group.rows.len() {
                    self.buffered = Some((group, end));
                } else if scan.cache.is_none() || group.bytes > MAX_CACHED_GROUP_BYTES {
                    budget.release(group.bytes);
                }
                continue;
            }
            if self.done {
                break;
            }
            let mut hit_cut: Option<(Vec<u8>, Vec<u8>)> = None;
            let mut next_resume: Option<Vec<u8>> = None;
            let stop = {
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
                let reverse = self.reverse;
                let scan_limit = (demand - emitted).saturating_add(self.skip_remaining);
                let skip_rem = &mut self.skip_remaining;
                let last_yielded = &mut self.last_yielded;
                txn.scan_bounded_with(
                    db,
                    start_b,
                    end_b,
                    reverse,
                    scan_limit,
                    |k, v| -> Result<std::ops::ControlFlow<()>> {
                        budget.check_cancel()?;
                        let (payload, ek) = decode_main_entry_key(k)?;
                        if let Some(arity) = tie_arity
                            && payload_is_cut(payload, arity)?
                        {
                            hit_cut = Some((k.to_vec(), v.to_vec()));
                            return Ok(std::ops::ControlFlow::Break(()));
                        }
                        match &mut next_resume {
                            Some(buf) => {
                                buf.clear();
                                buf.extend_from_slice(k);
                            }
                            slot @ None => {
                                *slot = Some(k.to_vec());
                            }
                        }
                        if *skip_rem > 0 {
                            *skip_rem -= 1;
                            return Ok(std::ops::ControlFlow::Continue(()));
                        }
                        on_entry(ek, payload, v, &mut budget)?;
                        if let Some((prev_ek, prev_p)) = last_yielded.as_mut() {
                            *prev_ek = ek;
                            prev_p.clear();
                            prev_p.extend_from_slice(payload);
                        } else {
                            *last_yielded = Some((ek, payload.to_vec()));
                        }
                        emitted += 1;
                        Ok(std::ops::ControlFlow::Continue(()))
                    },
                )?
            };
            if let Some(nr) = next_resume {
                self.started = true;
                self.resume_key = nr;
            }

            if let Some((first_k, first_v)) = hit_cut {
                let (dbs, fields) = self.order_tie_ctx.as_ref().expect("ordered scan");
                let (payload, first_key) = decode_main_entry_key(&first_k)?;
                let end = if self.reverse { &self.start_inc } else { &self.end_exc };
                let cached = scan.cache.and_then(|cache| {
                    cache
                        .0
                        .read()
                        .unwrap_or_else(|e| e.into_inner())
                        .as_ref()
                        .filter(|g| {
                            g.db == db
                                && g.reverse == self.reverse
                                && g.first == first_k
                                && g.end == *end
                                && g.fields == *fields
                        })
                        .cloned()
                });
                let group = if let Some(group) = cached {
                    // A warm query observes the same limit as a cold query.
                    budget.charge(group.bytes)?;
                    group
                } else {
                    let before = budget.used();
                    let (lower, upper) = if self.reverse {
                        (Bound::Included(end.as_slice()), Bound::Excluded(first_k.as_slice()))
                    } else {
                        (Bound::Excluded(first_k.as_slice()), Bound::Excluded(end.as_slice()))
                    };
                    let mut resume = first_k.clone();
                    let mut rows = Vec::new();
                    // Reserve for geometric capacity as well as the actual posting bytes.
                    let slot = 2 * std::mem::size_of::<CutRow>();
                    budget.charge(slot + first_v.len() + 2 * first_k.len() + end.len())?;
                    rows.push(CutRow { key: first_key, posting: first_v, tuple: Vec::new() });
                    let stop = txn.scan_with(db, lower, upper, self.reverse, |k, v| -> Result<_> {
                        let (other, key) = decode_main_entry_key(k)?;
                        if other != payload {
                            return Ok(std::ops::ControlFlow::Break(()));
                        }
                        budget.charge(slot + v.len())?;
                        resume.clear();
                        resume.extend_from_slice(k);
                        rows.push(CutRow { key, posting: v.to_vec(), tuple: Vec::new() });
                        Ok(std::ops::ControlFlow::Continue(()))
                    })?;
                    // A unique prefix needs no primary fetch unless it contains
                    // the cursor boundary. Never cache an unresolved tuple.
                    if rows.len() == 1 && self.cut_cursor_filter.as_ref().is_none_or(|f| f.cut_payload != payload) {
                        self.started = true;
                        self.resume_key = resume;
                        self.done = stop.is_none();
                        let temporary = budget.used() - before;
                        if self.skip_remaining > 0 {
                            self.skip_remaining -= 1;
                        } else {
                            on_entry(first_key, payload, &rows[0].posting, &mut budget)?;
                            self.last_yielded = Some((first_key, payload.to_vec()));
                            emitted += 1;
                        }
                        budget.release(temporary);
                        continue;
                    }
                    for row in &mut rows {
                        budget.check_cancel()?;
                        row.tuple = load_tie_fields(txn, dbs, row.key, fields, &mut budget)?;
                    }
                    rows.sort_unstable_by(|a, b| {
                        let cmp = compare_tuple_prefix(&a.tuple, &b.tuple).then_with(|| a.key.cmp(&b.key));
                        if self.reverse { cmp.reverse() } else { cmp }
                    });
                    budget.check_cancel()?;
                    let group = Arc::new(CutGroup {
                        bytes: budget.used() - before,
                        db,
                        reverse: self.reverse,
                        first: first_k,
                        end: end.clone(),
                        fields: fields.clone(),
                        resume,
                        exhausted: stop.is_none(),
                        rows,
                    });
                    if group.bytes <= MAX_CACHED_GROUP_BYTES
                        && let Some(cache) = scan.cache
                    {
                        *cache.0.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&group));
                    }
                    group
                };
                if scan.cache.is_some() && group.bytes <= MAX_CACHED_GROUP_BYTES {
                    budget.release(self.cache_bytes);
                    self.cache_bytes = group.bytes;
                }
                self.started = true;
                self.resume_key.clone_from(&group.resume);
                self.done = group.exhausted;
                let mut pos = 0;
                if let Some(cf) = &self.cut_cursor_filter
                    && cf.cut_payload == group.payload()
                {
                    pos = group.rows.partition_point(|row| {
                        let ord =
                            compare_tuple_prefix(&row.tuple, &cf.cursor_tuple).then_with(|| row.key.cmp(&cf.after_key));
                        if self.reverse { !ord.is_lt() } else { !ord.is_gt() }
                    });
                }
                self.buffered = Some((group, pos));
            } else {
                self.started = true;
                if matches!(stop, elmdb_storage::BoundedScanStop::Exhausted(_)) {
                    self.done = true;
                }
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
        self.visit_entries(txn, db, demand, |ek, _payload, _v| {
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
        self.visit_entries(txn, db, demand, |ek, _payload, v| {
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
        self.visit_entries(txn, db, demand, |ek, payload, _v| {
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
        self.visit_entries(txn, db, demand, |ek, payload, v| {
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
        self.visit_entries(txn, db, demand, |ek, payload, v| {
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
    let mut cur_payload: Vec<u8> = Vec::new();
    let mut cur_count: u64 = 0;
    txn.scan_with(
        db,
        Bound::Included(start_inc),
        Bound::Excluded(end_exc),
        false,
        |k, _| -> Result<std::ops::ControlFlow<()>> {
            let (payload, _) = decode_main_entry_key(k)?;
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
            Ok(std::ops::ControlFlow::Continue(()))
        },
    )?;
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
    if start_inc >= end_exc {
        return Ok(());
    }
    txn.scan_with(
        db,
        Bound::Included(start_inc),
        Bound::Excluded(end_exc),
        false,
        |k, _| -> Result<std::ops::ControlFlow<()>> {
            let (payload, ek) = decode_main_entry_key(k)?;
            f(payload, ek)?;
            Ok(std::ops::ControlFlow::Continue(()))
        },
    )?;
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
    CheckPrimary,
    Skip,
    SeekTo(Vec<u8>),
    Stop,
}

pub type GuidedStringScanResult = (Vec<(EntityKey, f64)>, Vec<EntityKey>);
pub type GuidedStringScanExtResult = (Vec<(EntityKey, f64, Option<String>)>, Vec<EntityKey>);

fn valid_cut_utf8_prefix(bytes: &[u8]) -> Result<&str> {
    match std::str::from_utf8(bytes) {
        Ok(s) => Ok(s),
        Err(e) if e.error_len().is_none() => {
            Ok(std::str::from_utf8(&bytes[..e.valid_up_to()]).expect("valid_up_to is utf8"))
        }
        Err(_) => Err(ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in cut string value index key")),
    }
}

/// DFA-guided sorted B+Tree scan over the `PART_STRING` partition of a single-field `Value` index,
/// optionally decoding inline `ext_id` values on accepted non-cut hits and charging `budget`.
///
/// Calls `decide(str_or_prefix, is_cut_prefix)`:
/// - On non-cut keys (`is_cut_prefix == false`), `Accept(score)` emits `(ek, score, ext_id)`.
/// - On `> 240 B` cut keys (`is_cut_prefix == true`), if the 240-byte prefix already reached a dead
///   DFA state (`SINK_STATE`), `decide` may return `SeekTo(target)` / `Stop` to jump past the dead
///   cut subtree with `0` primary-row reads; if the prefix is still viable, `decide` returns
///   `CheckPrimary` to queue `ek` for exact residual verification.
pub fn scan_string_keys_guided_with_ext_ids<R: KvRead, F>(
    txn: &R,
    db: SubDbHandle,
    is_covering: bool,
    collect_ext_ids: bool,
    budget: &mut crate::ScanBudget<'_>,
    mut decide: F,
) -> Result<GuidedStringScanExtResult>
where
    F: FnMut(&str, bool) -> Result<GuidedAction>,
{
    budget.check_cancel()?;
    let mut out: Vec<(EntityKey, f64, Option<String>)> = Vec::new();
    let mut cut_candidates: Vec<EntityKey> = Vec::new();
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(&[TAG_MAIN, PART_STRING])?;
    let mut last_payload: Vec<u8> = Vec::new();
    let mut last_accept: Option<f64> = None;
    let mut last_check_primary = false;
    let mut last_skip = false;
    let mut visited = 0usize;
    while let Some((k, v)) = step {
        visited = visited.wrapping_add(1);
        if (visited & 255) == 0 {
            budget.check_cancel()?;
        }
        if k.len() < 2 || k[0] != TAG_MAIN || k[1] != PART_STRING {
            break;
        }
        let (payload, ek) = decode_main_entry_key(&k)?;
        let is_cut = payload_is_cut(payload, 1)?;
        if !last_payload.is_empty() && payload == last_payload.as_slice() {
            if let Some(score) = last_accept {
                let ext_id = if collect_ext_ids { decode_ext_id_from_main_value(&v, is_covering)? } else { None };
                budget.charge(24 + ext_id.as_ref().map_or(0, String::len))?;
                out.push((ek, score, ext_id));
                step = cur.next()?;
                continue;
            }
            if last_check_primary {
                budget.charge(8)?;
                cut_candidates.push(ek);
                step = cur.next()?;
                continue;
            }
            if last_skip {
                step = cur.next()?;
                continue;
            }
        }
        let (raw_str, _, _) = decode_capped_order_bytes(&payload[1..])?;
        let s_ref: &str = if is_cut {
            valid_cut_utf8_prefix(&raw_str)?
        } else {
            std::str::from_utf8(&raw_str)
                .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in string value index key"))?
        };
        last_payload.clear();
        last_payload.extend_from_slice(payload);
        last_accept = None;
        last_check_primary = false;
        last_skip = false;
        match decide(s_ref, is_cut)? {
            GuidedAction::Accept(score) => {
                if is_cut {
                    last_check_primary = true;
                    budget.charge(8)?;
                    cut_candidates.push(ek);
                } else {
                    last_accept = Some(score);
                    let ext_id = if collect_ext_ids { decode_ext_id_from_main_value(&v, is_covering)? } else { None };
                    budget.charge(24 + ext_id.as_ref().map_or(0, String::len))?;
                    out.push((ek, score, ext_id));
                }
                step = cur.next()?;
            }
            GuidedAction::CheckPrimary => {
                last_check_primary = true;
                budget.charge(8)?;
                cut_candidates.push(ek);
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
                // mutant-skip: replace > with >= in scan_string_keys_guided_with_ext_ids
                // The two are never equal. In `k` the terminator of the string is followed by the eight bytes of the
                // entity key. A seek key has no terminator (a NUL in the target becomes `00 FF`), or ends with it.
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
    let (hits, cuts) = scan_string_keys_guided_with_ext_ids(
        txn,
        db,
        false,
        false,
        &mut crate::ScanBudget::unbounded(),
        |s, is_cut| {
            if is_cut { Ok(GuidedAction::CheckPrimary) } else { decide(s) }
        },
    )?;
    Ok((hits.into_iter().map(|(ek, s, _)| (ek, s)).collect(), cuts))
}

/// DFA-guided sorted B+Tree scan over non-cut `PART_STRING` keys of a single-field `Value` index.
pub fn scan_string_keys_guided<R: KvRead, F>(txn: &R, db: SubDbHandle, decide: F) -> Result<Vec<(EntityKey, f64)>>
where
    F: FnMut(&str) -> Result<GuidedAction>,
{
    Ok(scan_string_keys_guided_with_cut_candidates(txn, db, decide)?.0)
}
