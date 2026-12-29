//! Rule & cost optimizer, regex-HIR trigram literal extraction, `Spread`-adaptive
//! multi-index Leapfrog intersection, and structured `ExplainPlan` telemetry.

use std::collections::BTreeSet;
use std::sync::Arc;

use elmdb_engine::{
    CompiledSchema, EntityKey, FieldId, IndexDef, IndexId, IndexKind, SystemDbs, TypeId, read_maint_seq,
};
use elmdb_projections::{
    BuildState,
    state::read_build_state,
    trigram,
    value::{self, TrailingBound},
};
use elmdb_storage::locks::sync::RwLock;
use elmdb_storage::{DbFlags, KvRead, LockScopeId, SubDbHandle};
use elmdb_wire::{CanonicalValue, ElmdbError, ErrorCode, Result, compare_numeric};
use regex_syntax::hir::{Hir, HirKind};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};

/// Snapshot-immutable cache of `meta["maint_seq"]`, per-index `BuildState::Ready`, order-index
/// collator stamp checks, and opened index `SubDbHandle`s for a single read-only `(scope, txnid,
/// schema_epoch)` snapshot.
pub(crate) struct SnapshotMetaCache {
    pub(crate) cut_cache: value::CutCache,
    scope: LockScopeId,
    txnid: u64,
    schema_epoch: u64,
    maint_seq: u64,
    ready: RwLock<FxHashMap<IndexId, bool>>,
    order_stamps: RwLock<FxHashMap<IndexId, bool>>,
    handles: RwLock<FxHashMap<IndexId, Option<SubDbHandle>>>,
}

impl SnapshotMetaCache {
    pub(crate) fn new(scope: LockScopeId, txnid: u64, schema_epoch: u64, maint_seq: u64) -> Self {
        Self {
            scope,
            txnid,
            schema_epoch,
            maint_seq,
            cut_cache: Default::default(),
            ready: RwLock::new(FxHashMap::default()),
            order_stamps: RwLock::new(FxHashMap::default()),
            handles: RwLock::new(FxHashMap::default()),
        }
    }

    #[inline]
    pub(crate) fn matches(&self, scope: LockScopeId, txnid: u64, schema_epoch: u64) -> bool {
        self.scope == scope && self.txnid == txnid && self.schema_epoch == schema_epoch
    }

    #[inline]
    pub(crate) fn maint_seq(&self) -> u64 {
        self.maint_seq
    }

    pub(crate) fn is_index_ready<R: KvRead>(&self, txn: &R, dbs: &SystemDbs, index_id: IndexId) -> Result<bool> {
        if let Some(&v) = self.ready.read().unwrap_or_else(|e| e.into_inner()).get(&index_id) {
            return Ok(v);
        }
        let v = is_index_ready(txn, dbs, index_id)?;
        self.ready.write().unwrap_or_else(|e| e.into_inner()).insert(index_id, v);
        Ok(v)
    }

    pub(crate) fn open_index_ro<R: KvRead>(
        &self,
        txn: &R,
        schema: &CompiledSchema,
        index_id: IndexId,
    ) -> Result<Option<SubDbHandle>> {
        if let Some(&h) = self.handles.read().unwrap_or_else(|e| e.into_inner()).get(&index_id) {
            return Ok(h);
        }
        let def = schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        let h = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?;
        self.handles.write().unwrap_or_else(|e| e.into_inner()).insert(index_id, h);
        Ok(h)
    }

    pub(crate) fn order_index_stamp_matches<R: KvRead>(
        &self,
        txn: &R,
        schema: &CompiledSchema,
        collators: &elmdb_projections::CollatorCache,
        def: &IndexDef,
        locale: &str,
    ) -> Result<bool> {
        if let Some(&ok) = self.order_stamps.read().unwrap_or_else(|e| e.into_inner()).get(&def.id) {
            return Ok(ok);
        }
        let Some(db) = self.open_index_ro(txn, schema, def.id)? else {
            self.order_stamps.write().unwrap_or_else(|e| e.into_inner()).insert(def.id, false);
            return Ok(false);
        };
        let cached = collators.get_or_build(locale)?;
        let ok = elmdb_projections::order::stamp_matches(txn, db, &cached)?;
        self.order_stamps.write().unwrap_or_else(|e| e.into_inner()).insert(def.id, ok);
        Ok(ok)
    }
}

#[inline]
pub(crate) fn is_index_ready_cached<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    index_id: IndexId,
) -> Result<bool> {
    match meta {
        Some(m) => m.is_index_ready(txn, dbs, index_id),
        None => is_index_ready(txn, dbs, index_id),
    }
}

use crate::cache::{CachedStrategy, OrderPlan, PlanCache, PlanShapeKey, TOP_K_HEAP_THRESHOLD};
use crate::ir::{
    Cursor, FilterExpr, LogicalNode, LogicalPlan, OrderDir, OrderSpec, SourceSpec, TerminalSpec, offset_of,
};

/// Structured `EXPLAIN` output. It describes what the query did, not what the planner expected.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainPlan {
    /// Where the first rows came from: `PrimaryScan`, `TypeCount`, `ExternalIds`, `Ids` (the caller's
    /// list), `Links` (the links of one entity), `GraphCache`, an index such as `ValueIndex(name)`,
    /// or `Empty` when nothing had to be read.
    pub access_path: String,
    /// The indexes that supplied rows, values or scores, in the order of first use.
    pub chosen_indexes: Vec<String>,
    pub pushed_filters: Vec<String>,
    pub residual_filters: usize,
    pub count_pushdown: bool,
    pub order_pushdown: Option<String>,
    pub plan_cache_hit: bool,
    pub batches_pulled: u64,
    /// Entity rows looked at, for their header or their fields. A row that two steps look at
    /// counts twice. Entries of indexes do not count.
    pub rows_scanned: u64,
    /// Links read from the adjacency lists of entities.
    pub links_scanned: u64,
    pub rows_returned: u64,
}

/// Checks whether `index_id` is persisted in `BuildState::Ready`.
pub fn is_index_ready<R: KvRead>(txn: &R, dbs: &SystemDbs, index_id: IndexId) -> Result<bool> {
    Ok(matches!(read_build_state(txn, dbs, index_id)?, None | Some(BuildState::Ready)))
}

/// Finds a ready `Value` index on `(type_id, field)` whose leading field is `field`.
pub fn find_ready_value_index<'a, R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    schema: &'a CompiledSchema,
    type_id: TypeId,
    field: FieldId,
) -> Result<Option<&'a IndexDef>> {
    find_ready_value_index_with_meta(txn, dbs, None, schema, type_id, field)
}

pub(crate) fn find_ready_value_index_with_meta<'a, R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &'a CompiledSchema,
    type_id: TypeId,
    field: FieldId,
) -> Result<Option<&'a IndexDef>> {
    let mut fallback = None;
    for def in &schema.indexes {
        if def.type_id != type_id {
            continue;
        }
        if let IndexKind::Value { fields, .. } = &def.kind
            && fields.first() == Some(&field)
            && is_index_ready_cached(txn, dbs, meta, def.id)?
        {
            if fields.len() == 1 {
                return Ok(Some(def));
            }
            if fallback.is_none() {
                fallback = Some(def);
            }
        }
    }
    Ok(fallback)
}

/// Matched compound (or single-column) `Value` index access plan over flattened `AND` conjuncts
/// and an optional aligned `OrderSpec::Field { field, locale: None, .. }`.
#[derive(Debug, Clone)]
pub struct CompoundIndexMatch {
    pub index_id: IndexId,
    pub index_name: String,
    pub index_fields: Vec<FieldId>,
    /// Indices into `conjuncts` matched as contiguous equality prefix `index_fields[0..m]`.
    pub eq_conjuncts: Vec<usize>,
    /// Optional index into `conjuncts` matched as trailing `Range` or `StartsWith` on `index_fields[m]`.
    pub trailing_conjunct: Option<usize>,
    /// True iff scanning this index in forward/reverse order produces exact `OrderSpec` + `EntityKey` tie-break order.
    pub order_aligned: bool,
    /// True iff at least one bound column exceeded `240` bytes (`cut`), requiring residual primary-row verification.
    pub has_cut_bound: bool,
    /// Exact half-open `TAG_MAIN` byte range `[start_inc, end_exc)`, or `None` when provably empty.
    pub byte_range: Option<(Vec<u8>, Vec<u8>)>,
}

impl CompoundIndexMatch {
    pub fn bound_cols(&self) -> usize {
        self.eq_conjuncts.len() + usize::from(self.trailing_conjunct.is_some())
    }

    /// True iff every conjunct index `0..total_conjuncts` is consumed by this compound match
    /// (safe even if a schema defines duplicate index fields).
    pub fn covers_all_conjuncts(&self, total_conjuncts: usize) -> bool {
        (0..total_conjuncts).all(|ci| self.eq_conjuncts.contains(&ci) || self.trailing_conjunct == Some(ci))
    }

    /// True iff every conjunct index `0..total_conjuncts` is consumed WITHOUT any `> 240 B` `cut`
    /// truncation (zero residual primary-row filtering required).
    pub fn covers_all_conjuncts_exact(&self, total_conjuncts: usize) -> bool {
        !self.has_cut_bound && self.covers_all_conjuncts(total_conjuncts)
    }

    /// True when every column of the index is bound by an equality or trailing range/prefix predicate.
    pub fn binds_all_columns(&self) -> bool {
        self.bound_cols() == self.index_fields.len()
    }
}

pub(crate) fn bounds_comparable(a: &CanonicalValue, b: &CanonicalValue) -> bool {
    if compare_numeric(a, b).is_some() {
        return true;
    }
    matches!(
        (a, b),
        (CanonicalValue::Bool(_), CanonicalValue::Bool(_))
            | (CanonicalValue::Timestamp { .. }, CanonicalValue::Timestamp { .. })
            | (CanonicalValue::EntityRef(_), CanonicalValue::EntityRef(_))
            | (CanonicalValue::String(_), CanonicalValue::String(_))
            | (CanonicalValue::DanglingRef(_), CanonicalValue::DanglingRef(_))
    )
}

pub(crate) type CompoundMatchScore = (bool, usize, usize, bool, std::cmp::Reverse<usize>);

/// Matches a single `Value` `IndexDef` against `conjuncts` and an optional `order_field`
/// (with `locale: None`), returning `(score, CompoundIndexMatch)` when at least one prefix column binds.
pub(crate) fn match_compound_value_index_def(
    def: &IndexDef,
    conjuncts: &[FilterExpr],
    order_field: Option<FieldId>,
) -> Option<(CompoundMatchScore, CompoundIndexMatch)> {
    let IndexKind::Value { fields, .. } = &def.kind else {
        return None;
    };
    if fields.is_empty() {
        return None;
    }

    // 1. Match longest contiguous equality prefix `fields[0..m]` (including `IsNull`, never binding
    //    the same conjunct index twice if a schema declares duplicate field names in an index).
    let mut eq_conjuncts: Vec<usize> = Vec::new();
    let mut eq_vals: Vec<&CanonicalValue> = Vec::new();
    for &col_fid in fields {
        let found = conjuncts.iter().enumerate().find_map(|(ci, expr)| {
            if eq_conjuncts.contains(&ci) {
                return None;
            }
            match expr {
                FilterExpr::Eq(f, v) if *f == col_fid => Some((ci, v)),
                FilterExpr::IsNull(f) if *f == col_fid => Some((ci, &CanonicalValue::Null)),
                _ => None,
            }
        });
        if let Some((ci, v)) = found {
            eq_conjuncts.push(ci);
            eq_vals.push(v);
        } else {
            break;
        }
    }

    let m = eq_conjuncts.len();

    // 2. Match optional trailing `Range` or `StartsWith` on `fields[m]`.
    let mut trailing_conjunct: Option<usize> = None;
    let mut trailing_bound = TrailingBound::None;
    let mut cross_type_empty = false;
    if m < fields.len() {
        let trail_fid = fields[m];
        for (ci, expr) in conjuncts.iter().enumerate() {
            if eq_conjuncts.contains(&ci) {
                continue;
            }
            match expr {
                FilterExpr::Range { field, low, high } if *field == trail_fid && (low.is_some() || high.is_some()) => {
                    let lo_comp = low.as_ref().is_none_or(|(v, _)| bounds_comparable(v, v));
                    let hi_comp = high.as_ref().is_none_or(|(v, _)| bounds_comparable(v, v));
                    let pair_comp = matches!((low, high), (Some((lv, _)), Some((hv, _))) if !bounds_comparable(lv, hv));
                    trailing_conjunct = Some(ci);
                    if !lo_comp || !hi_comp || pair_comp {
                        cross_type_empty = true;
                    } else {
                        trailing_bound = TrailingBound::Range {
                            low: low.as_ref().map(|(v, inc)| (v, *inc)),
                            high: high.as_ref().map(|(v, inc)| (v, *inc)),
                        };
                    }
                    break;
                }
                FilterExpr::StartsWith(field, prefix) if *field == trail_fid => {
                    trailing_conjunct = Some(ci);
                    trailing_bound = TrailingBound::StartsWith(prefix.as_str());
                    break;
                }
                FilterExpr::Eq(..)
                | FilterExpr::Ne(..)
                | FilterExpr::In(..)
                | FilterExpr::SameIds { .. }
                | FilterExpr::Range { .. }
                | FilterExpr::IsPresent(..)
                | FilterExpr::IsNull(..)
                | FilterExpr::StartsWith(..)
                | FilterExpr::Contains(..)
                | FilterExpr::Regex(..)
                | FilterExpr::OfTypes(..)
                | FilterExpr::HasLink { .. }
                | FilterExpr::And(..)
                | FilterExpr::Or(..)
                | FilterExpr::Not(..) => {}
            }
        }
    }

    if eq_conjuncts.is_empty() && trailing_conjunct.is_none() {
        return None;
    }

    let (byte_range, has_cut_bound) = if cross_type_empty {
        (None, false)
    } else {
        match value::compute_compound_bounds(&eq_vals, trailing_bound) {
            value::CompoundBounds::Range { start_inc, end_exc, has_cut_bound } => {
                (Some((start_inc, end_exc)), has_cut_bound)
            }
            value::CompoundBounds::Empty => (None, false),
        }
    };

    // 3. Verify exact order alignment including `EntityKey` tie-break preservation:
    //    - `order_field == fields[m]` AND `m + 1 == fields.len()` (last column of index -> exact `(field, EntityKey)` order!)
    //    - OR `m == fields.len()` AND `fields.contains(order_field)` (constant bound -> single posting list in exact `EntityKey` order!).
    let order_aligned = match order_field {
        Some(of) => {
            (m < fields.len() && fields[m] == of && m + 1 == fields.len())
                || (m == fields.len() && fields.contains(&of))
        }
        None => false,
    };

    let bound_cols = eq_conjuncts.len() + usize::from(trailing_conjunct.is_some());
    let exact_arity = bound_cols == fields.len();
    let score = (order_aligned, bound_cols, eq_conjuncts.len(), exact_arity, std::cmp::Reverse(fields.len()));

    let candidate = CompoundIndexMatch {
        index_id: def.id,
        index_name: def.name.clone(),
        index_fields: fields.clone(),
        eq_conjuncts,
        trailing_conjunct,
        order_aligned,
        has_cut_bound,
        byte_range,
    };
    Some((score, candidate))
}

/// Selects the highest-scoring ready `Value` index for `conjuncts` and optional `order_field`
/// (with `locale: None`), maximizing order alignment, bound column prefix length, and exact arity.
pub fn find_best_compound_value_index<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    schema: &CompiledSchema,
    type_id: TypeId,
    conjuncts: &[FilterExpr],
    order_field: Option<FieldId>,
) -> Result<Option<CompoundIndexMatch>> {
    find_best_compound_value_index_with_meta(txn, dbs, None, schema, type_id, conjuncts, order_field)
}

pub(crate) fn find_best_compound_value_index_with_meta<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &CompiledSchema,
    type_id: TypeId,
    conjuncts: &[FilterExpr],
    order_field: Option<FieldId>,
) -> Result<Option<CompoundIndexMatch>> {
    let mut best: Option<(CompoundMatchScore, CompoundIndexMatch)> = None;
    for def in &schema.indexes {
        if def.type_id != type_id {
            continue;
        }
        let Some((score, candidate)) = match_compound_value_index_def(def, conjuncts, order_field) else {
            continue;
        };
        if !is_index_ready_cached(txn, dbs, meta, def.id)? {
            continue;
        }
        if best.as_ref().is_none_or(|(best_score, _)| score > *best_score) {
            best = Some((score, candidate));
        }
    }
    Ok(best.map(|(_, m)| m))
}

/// Finds a ready `Order` index on `(type_id, field, locale)` whose persisted ICU collator stamp
/// matches the current binary's collator.
pub fn find_ready_order_index<'a, R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    schema: &'a CompiledSchema,
    collators: &elmdb_projections::CollatorCache,
    type_id: TypeId,
    field: FieldId,
    locale: &str,
) -> Result<Option<&'a IndexDef>> {
    find_ready_order_index_with_meta(txn, dbs, None, schema, collators, type_id, field, locale)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn find_ready_order_index_with_meta<'a, R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &'a CompiledSchema,
    collators: &elmdb_projections::CollatorCache,
    type_id: TypeId,
    field: FieldId,
    locale: &str,
) -> Result<Option<&'a IndexDef>> {
    for def in &schema.indexes {
        if def.type_id != type_id {
            continue;
        }
        if let IndexKind::Order { field: f, locale: loc, .. } = &def.kind
            && *f == field
            && loc == locale
            && is_index_ready_cached(txn, dbs, meta, def.id)?
            && order_index_stamp_matches_cached(txn, schema, collators, meta, def, loc)?
        {
            return Ok(Some(def));
        }
    }
    Ok(None)
}

fn order_index_stamp_matches_cached<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    collators: &elmdb_projections::CollatorCache,
    meta: Option<&SnapshotMetaCache>,
    def: &IndexDef,
    locale: &str,
) -> Result<bool> {
    if let Some(m) = meta {
        return m.order_index_stamp_matches(txn, schema, collators, def, locale);
    }
    let Some(db) = txn.open_subdb_existing(&def.tree_name(), elmdb_storage::DbFlags::DEFAULT)? else {
        return Ok(false);
    };
    let cached = collators.get_or_build(locale)?;
    elmdb_projections::order::stamp_matches(txn, db, &cached)
}

/// Finds a ready `Trigram` index on `type_id` covering `field`.
pub fn find_ready_trigram_index<'a, R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    schema: &'a CompiledSchema,
    type_id: TypeId,
    field: FieldId,
) -> Result<Option<&'a IndexDef>> {
    find_ready_trigram_index_with_meta(txn, dbs, None, schema, type_id, field)
}

pub(crate) fn find_ready_trigram_index_with_meta<'a, R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &'a CompiledSchema,
    type_id: TypeId,
    field: FieldId,
) -> Result<Option<&'a IndexDef>> {
    for def in &schema.indexes {
        if def.type_id != type_id {
            continue;
        }
        if let IndexKind::Trigram { fields } = &def.kind
            && fields.contains(&field)
            && is_index_ready_cached(txn, dbs, meta, def.id)?
        {
            return Ok(Some(def));
        }
    }
    Ok(None)
}

/// Most alternatives that a pattern is split into for a trigram index.
const MAX_REGEX_ALTERNATIVES: usize = 16;
/// Most characters of a class that are tried one by one, before and after folding their case.
const MAX_CLASS_CHARS: (usize, usize) = (24, 8);
/// Longest text in bytes that `x{n}` is written out for.
const MAX_REPEATED_LEN: usize = 64;

/// The trigrams that a text matching `pattern` must contain, as alternatives. A match contains all trigrams of at
/// least one of them, with case folded as in the index. Empty if the index cannot narrow the search down, as for
/// `.*` or `error|ab`.
pub fn extract_regex_trigrams(pattern: &str) -> Vec<Vec<String>> {
    let Ok(hir) = regex_syntax::parse(pattern) else { return Vec::new() };
    let mut paths = follow_regex(&hir, vec![RegexPath::default()]);
    end_runs(&mut paths);
    if paths.iter().any(|path| path.trigrams.is_empty()) {
        return Vec::new();
    }
    paths.into_iter().map(|path| path.trigrams.into_iter().collect()).collect()
}

/// One way through a pattern.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
struct RegexPath {
    /// Text that certainly comes right before the next part of the pattern.
    run: String,
    /// Trigrams of the runs that have ended.
    trigrams: BTreeSet<String>,
}

/// After something that can stand for any text, the next part of the pattern starts a new run.
fn end_runs(paths: &mut Vec<RegexPath>) {
    for path in paths.iter_mut() {
        path.trigrams.extend(trigram::extract_trigrams(&std::mem::take(&mut path.run)));
    }
    paths.sort_unstable();
    paths.dedup();
}

/// Continues every path through `hir`.
fn follow_regex(hir: &Hir, mut paths: Vec<RegexPath>) -> Vec<RegexPath> {
    match hir.kind() {
        // Anchors and word boundaries match between characters, so the text goes on.
        HirKind::Empty | HirKind::Look(_) => return paths,
        HirKind::Literal(literal) => {
            if let Ok(text) = std::str::from_utf8(&literal.0) {
                paths.iter_mut().for_each(|path| path.run.push_str(text));
                return paths;
            }
        }
        HirKind::Class(class) => {
            if let Some(chars) = expand_small_class(class)
                && paths.len() * chars.len() <= MAX_REGEX_ALTERNATIVES
            {
                let with = |path: &RegexPath, char| RegexPath {
                    run: format!("{}{char}", path.run),
                    trigrams: path.trigrams.clone(),
                };
                return paths.iter().flat_map(|path| chars.iter().map(move |char| with(path, char))).collect();
            }
        }
        HirKind::Capture(capture) => return follow_regex(&capture.sub, paths),
        HirKind::Concat(parts) => return parts.iter().fold(paths, |paths, part| follow_regex(part, paths)),
        HirKind::Alternation(options) => {
            if let Some(all) = follow_any(options.iter(), &paths) {
                return all;
            }
        }
        HirKind::Repetition(repeat) if (repeat.min, repeat.max) == (0, Some(1)) => {
            if let Some(all) = follow_any([&Hir::empty(), &*repeat.sub].into_iter(), &paths) {
                return all;
            }
        }
        HirKind::Repetition(repeat) if repeat.min >= 1 => {
            let short = hir.properties().maximum_len().is_some_and(|len| len <= MAX_REPEATED_LEN);
            for _ in 0..if short { repeat.min } else { 1 } {
                paths = follow_regex(&repeat.sub, paths);
            }
            if short && repeat.max == Some(repeat.min) {
                return paths;
            }
        }
        HirKind::Repetition(_) => {}
    }
    end_runs(&mut paths);
    paths
}

/// The paths through each of `options`, unless there are too many.
fn follow_any<'h>(options: impl Iterator<Item = &'h Hir>, paths: &[RegexPath]) -> Option<Vec<RegexPath>> {
    let mut all = Vec::new();
    for option in options {
        all.extend(follow_regex(option, paths.to_vec()));
        all.sort_unstable();
        all.dedup();
        if all.len() > MAX_REGEX_ALTERNATIVES {
            return None;
        }
    }
    Some(all)
}

/// The members of a class with their case folded as in the index. With `(?i)`, every letter is such a class.
fn expand_small_class(class: &regex_syntax::hir::Class) -> Option<BTreeSet<String>> {
    let (max_chars, max_folded) = MAX_CLASS_CHARS;
    let mut chars: Vec<char> = Vec::new();
    match class {
        regex_syntax::hir::Class::Unicode(class) => {
            let members = class.ranges().iter().flat_map(|range| range.start()..=range.end());
            chars.extend(members.take(max_chars + 1));
        }
        regex_syntax::hir::Class::Bytes(class) => {
            let members = class.ranges().iter().flat_map(|range| range.start()..=range.end());
            for byte in members.take(max_chars + 1) {
                // A lone byte above 127 is no character.
                if !byte.is_ascii() {
                    return None;
                }
                chars.push(char::from(byte));
            }
        }
    }
    if chars.is_empty() || chars.len() > max_chars {
        return None;
    }
    let folded: BTreeSet<String> = chars.iter().map(|char| trigram::fold_case(char.encode_utf8(&mut [0; 4]))).collect();
    (folded.len() <= max_folded).then_some(folded)
}

/// `Spread`-adaptive multi-list Leapfrog sorted `EntityKey` intersection.
///
/// Uses exponential galloping seek when one list is much longer than the other,
/// running in `O(min_len * log(max_len / min_len))` instead of `O(sum_lens)`!
pub fn leapfrog_intersect(mut lists: Vec<Vec<EntityKey>>) -> Vec<EntityKey> {
    if lists.is_empty() {
        return Vec::new();
    }
    for l in &mut lists {
        l.sort_unstable();
        l.dedup();
        if l.is_empty() {
            return Vec::new();
        }
    }
    if lists.len() == 1 {
        return lists.pop().unwrap();
    }
    // Sort lists ascending by cardinality so the rarest list drives the leapfrog!
    lists.sort_by_key(Vec::len);

    let mut pos = vec![0usize; lists.len()];
    let mut out = Vec::with_capacity(lists[0].len());
    let mut max_key = lists[0][0];
    let mut p = 0usize;
    let k = lists.len();

    loop {
        let min_key = lists[p][pos[p]];
        if min_key == max_key {
            // Check if all lists are aligned on `max_key`!
            let mut all_eq = true;
            for i in 0..k {
                if lists[i][pos[i]] != max_key {
                    all_eq = false;
                    let target = max_key;
                    let next_idx = gallop_ge(&lists[i], pos[i], target);
                    if next_idx >= lists[i].len() {
                        return out;
                    }
                    // A seek below its target can stall the intersection indefinitely.
                    #[cfg(test)]
                    assert!(lists[i][next_idx] >= target);
                    pos[i] = next_idx;
                    if lists[i][next_idx] > max_key {
                        max_key = lists[i][next_idx];
                    }
                }
            }
            if all_eq {
                out.push(max_key);
                pos[0] += 1;
                if pos[0] >= lists[0].len() {
                    return out;
                }
                max_key = lists[0][pos[0]];
                p = 1 % k;
            }
        } else {
            let next_idx = gallop_ge(&lists[p], pos[p], max_key);
            if next_idx >= lists[p].len() {
                return out;
            }
            #[cfg(test)]
            assert!(lists[p][next_idx] >= max_key);
            pos[p] = next_idx;
            if lists[p][next_idx] > max_key {
                max_key = lists[p][next_idx];
            }
            p = (p + 1) % k;
        }
    }
}

/// Exponential galloping search for the smallest index `>= start` with `slice[idx] >= target`.
#[inline]
fn gallop_ge(slice: &[EntityKey], start: usize, target: EntityKey) -> usize {
    #[cfg(test)]
    phase2_optimizer_tests::SEEK_COUNT.set(phase2_optimizer_tests::SEEK_COUNT.get() + 1);
    if start >= slice.len() || slice[start] >= target {
        return start;
    }
    let mut step = 1usize;
    let mut lo = start;
    let mut hi = (start + step).min(slice.len());
    while hi < slice.len() && slice[hi] < target {
        lo = hi;
        step = step.saturating_mul(2);
        hi = start.saturating_add(step).min(slice.len());
    }
    lo + slice[lo..hi].partition_point(|&k| k < target)
}

/// Flattens top-level `FilterExpr::And` conjuncts into a flat list for pushdown analysis.
pub fn flatten_and(expr: &FilterExpr, out: &mut Vec<FilterExpr>) {
    match expr {
        FilterExpr::And(parts) => {
            for p in parts {
                flatten_and(p, out);
            }
        }
        other => out.push(other.clone()),
    }
}

/// Computes (or fetches from `PlanCache`) the high-level access strategy for `plan`.
pub fn optimize_plan<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    schema: &CompiledSchema,
    collators: &elmdb_projections::CollatorCache,
    plan: &LogicalPlan,
    cache: Option<&PlanCache>,
) -> Result<(CachedStrategy, bool)> {
    let (strat, hit) = optimize_plan_with_meta(
        Some(elmdb_storage::locks::LockScopeId::DEFAULT),
        txn,
        dbs,
        None,
        schema,
        collators,
        plan,
        cache,
    )?;
    Ok((Arc::unwrap_or_clone(strat), hit))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn optimize_plan_with_meta<R: KvRead>(
    scope: Option<elmdb_storage::locks::LockScopeId>,
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &CompiledSchema,
    collators: &elmdb_projections::CollatorCache,
    plan: &LogicalPlan,
    cache: Option<&PlanCache>,
) -> Result<(Arc<CachedStrategy>, bool)> {
    let maint_seq = match meta {
        Some(m) => m.maint_seq(),
        None => read_maint_seq(txn, dbs)?,
    };
    let shape_key = scope.map(|s| PlanShapeKey::from_plan(s, schema.epoch, maint_seq, plan));
    if let (Some(c), Some(key)) = (cache, shape_key.as_ref())
        && let Some(hit) = c.get(key)
    {
        // Verify any cached index is still Ready (and stamp-valid for Order indexes).
        let valid = hit.chosen_index.is_none_or(|id| is_index_ready_cached(txn, dbs, meta, id).unwrap_or(false))
            && hit.order_index_id().is_none_or(|id| {
                if !is_index_ready_cached(txn, dbs, meta, id).unwrap_or(false) {
                    return false;
                }
                if let Some(def) = schema.index_by_id(id)
                    && let IndexKind::Order { locale, .. } = &def.kind
                {
                    return order_index_stamp_matches_cached(txn, schema, collators, meta, def, locale)
                        .unwrap_or(false);
                }
                true
            })
            && hit.use_trigram_index.is_none_or(|id| is_index_ready_cached(txn, dbs, meta, id).unwrap_or(false));
        if valid {
            return Ok((hit, true));
        }
    }

    let (strategy, any_not_ready) = compute_strategy(txn, dbs, meta, schema, collators, &plan.root)?;
    if let (Some(c), Some(key)) = (cache, shape_key)
        && !any_not_ready
    {
        c.put(key, strategy.clone());
    }
    Ok((Arc::new(strategy), false))
}

fn any_index_not_ready_for_type<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &CompiledSchema,
    collators: &elmdb_projections::CollatorCache,
    type_id: TypeId,
) -> Result<bool> {
    for idx in &schema.indexes {
        if idx.type_id == type_id {
            if !is_index_ready_cached(txn, dbs, meta, idx.id)? {
                return Ok(true);
            }
            if let IndexKind::Order { locale, .. } = &idx.kind
                && !order_index_stamp_matches_cached(txn, schema, collators, meta, idx, locale)?
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Returns `true` when `after` imposes no pagination boundary (`None` or `Some(Cursor::Offset(0))`).
#[inline]
pub(crate) fn is_no_after(after: Option<&Cursor>) -> bool {
    after.is_none() || matches!(after, Some(Cursor::Offset(0)))
}

/// Whether a scan of `source` can yield its rows in entity-key order, in this direction.
pub(crate) fn source_has_key_order(source: &SourceSpec, dir: OrderDir) -> bool {
    match source {
        SourceSpec::Type { .. } | SourceSpec::Types { .. } => true,
        SourceSpec::AllEntities { .. } => dir == OrderDir::Asc,
        SourceSpec::LiteralKeys(_) => false,
    }
}

/// Whether a heap can hold the page and the rows that it skips.
pub(crate) fn fits_top_k_heap(after: Option<&Cursor>, limit: Option<u64>) -> bool {
    limit.is_some_and(|rows| rows.saturating_add(offset_of(after)) <= TOP_K_HEAP_THRESHOLD as u64)
}

/// Single authoritative ordering planner shared by `compute_strategy` (`PlanCache`) and
/// `exec::order_slice::eval_order_slice` (for nested or uncached `OrderSlice` nodes).
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_order_slice<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &CompiledSchema,
    collators: &elmdb_projections::CollatorCache,
    input: &LogicalNode,
    order: &OrderSpec,
    after: Option<&Cursor>,
    limit: Option<u64>,
) -> Result<(OrderPlan, Option<CompoundIndexMatch>)> {
    if matches!(order, OrderSpec::Input) {
        return Ok((OrderPlan::Input, None));
    }
    let is_none_or_offset = after.is_none() || matches!(after, Some(Cursor::Offset(_)));
    let has_nonzero_offset = matches!(after, Some(Cursor::Offset(o)) if *o > 0);
    let supports_entity_key_after = is_none_or_offset || matches!(after, Some(Cursor::EntityKey(_)));
    let supports_field_after = is_none_or_offset || matches!(after, Some(Cursor::Field { .. }));

    if matches!(
        input,
        LogicalNode::Source(SourceSpec::Type { .. } | SourceSpec::Types { .. } | SourceSpec::AllEntities { .. })
    ) && matches!(order, OrderSpec::ExternalId(_))
        && supports_field_after
    {
        return Ok((OrderPlan::ExternalIdOrder, None));
    }

    // 1. Direct `TAG_TYPE_LIVE` / `TAG_TYPE_TRASHED` scan for `OrderSpec::EntityKey(Asc | Desc)`.
    if let LogicalNode::Source(SourceSpec::Type { include_trashed, .. }) = input
        && matches!(order, OrderSpec::EntityKey(_))
        && supports_entity_key_after
        && !(*include_trashed && has_nonzero_offset)
    {
        return Ok((OrderPlan::TypeKeyOrder, None));
    }
    if let LogicalNode::Source(SourceSpec::Types { .. }) = input
        && matches!(order, OrderSpec::EntityKey(_))
        && (after.is_none() || matches!(after, Some(Cursor::EntityKey(_))))
    {
        return Ok((OrderPlan::TypeKeyOrder, None));
    }

    if let LogicalNode::Filter { input, .. } = input
        && let LogicalNode::Source(source) = input.as_ref()
        && let OrderSpec::EntityKey(dir) = order
        && supports_entity_key_after
        && source_has_key_order(source, *dir)
    {
        return Ok((OrderPlan::FilteredKeyOrder, None));
    }

    // 2. Direct Order/Value index scan or keyset seek on unfiltered live `Source(Type)`.
    if let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = input
        && let OrderSpec::Field { field, locale, .. } = order
    {
        if let Some(loc) = locale {
            if supports_field_after
                && let Some(idx) =
                    find_ready_order_index_with_meta(txn, dbs, meta, schema, collators, *type_id, *field, loc)?
            {
                return Ok((OrderPlan::OrderIndex(idx.id), None));
            }
        } else if supports_field_after
            && let Some(idx) = find_ready_value_index_with_meta(txn, dbs, meta, schema, *type_id, *field)?
            && matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1)
        {
            return Ok((OrderPlan::ValueIndex(idx.id), None));
        }
    }

    // 3. Compound `Value` index Filter + aligned Order pushdown (`after: None | Offset | Cursor::Field`, `locale: None`).
    if supports_field_after
        && let LogicalNode::Filter { input: src, expr } = input
        && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = src.as_ref()
        && let OrderSpec::Field { field, locale: None, .. } = order
    {
        let mut conjuncts = Vec::new();
        flatten_and(expr, &mut conjuncts);
        if let Some(m) =
            find_best_compound_value_index_with_meta(txn, dbs, meta, schema, *type_id, &conjuncts, Some(*field))?
        {
            let offset_ok = !has_nonzero_offset || m.covers_all_conjuncts_exact(conjuncts.len());
            if m.order_aligned && offset_ok {
                return Ok((OrderPlan::CompoundValueOrder(m.index_id), Some(m)));
            }
            let top_k_heap = fits_top_k_heap(after, limit);
            return Ok((if top_k_heap { OrderPlan::TopKHeap } else { OrderPlan::FullSort }, Some(m)));
        }
    }

    let top_k_heap = fits_top_k_heap(after, limit);

    // 4. Push `limit` into `LogicalNode::Score` for `OrderSpec::Score(Desc)` with no cursor.
    if is_no_after(after)
        && matches!(order, OrderSpec::Score(OrderDir::Desc))
        && matches!(input, LogicalNode::Score { .. })
    {
        return Ok((OrderPlan::ScoreLimit { top_k_heap }, None));
    }

    // 5. Bounded `TopKHeap` vs `FullSort`.
    Ok((if top_k_heap { OrderPlan::TopKHeap } else { OrderPlan::FullSort }, None))
}

fn compute_strategy<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    meta: Option<&SnapshotMetaCache>,
    schema: &CompiledSchema,
    collators: &elmdb_projections::CollatorCache,
    root: &LogicalNode,
) -> Result<(CachedStrategy, bool)> {
    // Detect `Terminal(Count)` over `Filter(Eq | IsNull)` over `Source(Type { include_trashed: false })` -> O(log N) count pushdown!
    if let LogicalNode::Terminal { input, terminal: TerminalSpec::Count } = root
        && let LogicalNode::Filter { input: src, expr } = input.as_ref()
        && let Some((field, val)) = (match expr {
            FilterExpr::Eq(f, v) => Some((*f, v)),
            FilterExpr::IsNull(f) => Some((*f, &CanonicalValue::Null)),
            _ => None,
        })
        && crate::exec::value_has_only_finite_floats(val)
        && !value::encode_compound_values(&[val]).is_cut
        && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = src.as_ref()
        && let Some(idx) = find_ready_value_index_with_meta(txn, dbs, meta, schema, *type_id, field)?
        && matches!(&idx.kind, IndexKind::Value { fields, .. } if fields.len() == 1)
    {
        let any_not_ready = any_index_not_ready_for_type(txn, dbs, meta, schema, collators, *type_id)?;
        return Ok((
            CachedStrategy {
                access_label: format!("O1CountPushdown({})", idx.name),
                chosen_index: Some(idx.id),
                use_count_pushdown: true,
                order_plan: None,
                use_trigram_index: None,
            },
            any_not_ready,
        ));
    }

    // Walk down to find base `(TypeId, include_trashed)`, any Filter, and any OrderSlice!
    let mut base_type: Option<TypeId> = None;
    let mut chosen_index: Option<IndexId> = None;
    let mut order_plan: Option<OrderPlan> = None;
    let mut use_trigram_index: Option<IndexId> = None;

    // Find source type first.
    let mut cur = root;
    loop {
        match cur {
            LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) => {
                base_type = Some(*type_id);
                break;
            }
            LogicalNode::Source(_) => break,
            LogicalNode::Filter { input, .. }
            | LogicalNode::Score { input, .. }
            | LogicalNode::Traverse { input, .. }
            | LogicalNode::GraphAnalyze { input, .. }
            | LogicalNode::Distinct { input }
            | LogicalNode::OrderSlice { input, .. }
            | LogicalNode::Terminal { input, .. } => cur = input.as_ref(),
        }
    }

    // Walk down from `root` to plan the outermost `OrderSlice` (all source/order kinds) and any
    // direct live-source `Filter` index pushdown.
    let mut walk = root;
    loop {
        match walk {
            LogicalNode::OrderSlice { input, order, after, limit } => {
                if order_plan.is_none() {
                    let (op, comp_match) =
                        plan_order_slice(txn, dbs, meta, schema, collators, input, order, after.as_ref(), *limit)?;
                    order_plan = Some(op);
                    if let Some(m) = comp_match {
                        chosen_index = Some(m.index_id);
                    }
                }
                walk = input.as_ref();
            }
            LogicalNode::Filter { input, expr } => {
                if let Some(tid) = base_type
                    && matches!(
                        input.as_ref(),
                        LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) if *type_id == tid
                    )
                {
                    let mut conjuncts = Vec::new();
                    flatten_and(expr, &mut conjuncts);
                    if chosen_index.is_none()
                        && let Some(m) =
                            find_best_compound_value_index_with_meta(txn, dbs, meta, schema, tid, &conjuncts, None)?
                    {
                        chosen_index = Some(m.index_id);
                    }
                    for c in &conjuncts {
                        match c {
                            FilterExpr::Eq(f, _)
                            | FilterExpr::IsNull(f)
                            | FilterExpr::In(f, _)
                            | FilterExpr::Range { field: f, .. }
                            | FilterExpr::StartsWith(f, _) => {
                                if chosen_index.is_none()
                                    && let Some(idx) =
                                        find_ready_value_index_with_meta(txn, dbs, meta, schema, tid, *f)?
                                {
                                    chosen_index = Some(idx.id);
                                }
                            }
                            FilterExpr::Contains(f, _) | FilterExpr::Regex(f, _) => {
                                if use_trigram_index.is_none()
                                    && let Some(idx) =
                                        find_ready_trigram_index_with_meta(txn, dbs, meta, schema, tid, *f)?
                                {
                                    use_trigram_index = Some(idx.id);
                                }
                            }
                            FilterExpr::Ne(..)
                            | FilterExpr::SameIds { .. }
                            | FilterExpr::IsPresent(..)
                            | FilterExpr::OfTypes(..)
                            | FilterExpr::HasLink { .. }
                            | FilterExpr::And(..)
                            | FilterExpr::Or(..)
                            | FilterExpr::Not(..) => {}
                        }
                    }
                }
                walk = input.as_ref();
            }
            LogicalNode::Source(_) => break,
            LogicalNode::Score { input, .. }
            | LogicalNode::Traverse { input, .. }
            | LogicalNode::GraphAnalyze { input, .. }
            | LogicalNode::Distinct { input }
            | LogicalNode::Terminal { input, .. } => walk = input.as_ref(),
        }
    }

    let any_not_ready = match base_type {
        Some(tid) => any_index_not_ready_for_type(txn, dbs, meta, schema, collators, tid)?,
        None => false,
    };
    Ok((
        CachedStrategy {
            access_label: "PrimaryScan".into(),
            chosen_index,
            use_count_pushdown: false,
            order_plan,
            use_trigram_index,
        },
        any_not_ready,
    ))
}

#[cfg(test)]
mod phase2_optimizer_tests {
    use super::*;

    std::thread_local! {
        pub(super) static SEEK_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn leapfrog_stops_at_the_first_exhausted_list() {
        // After matching 1, the second list raises the target to 5. Rotating to the
        // third list detects exhaustion before a redundant seek in the first list.
        let lists = [[1, 3, 9], [1, 5, 7], [0, 1, 4]].map(|keys| keys.map(EntityKey).to_vec());
        SEEK_COUNT.set(0);
        assert_eq!(leapfrog_intersect(Vec::from(lists)), [EntityKey(1)]);
        assert!(SEEK_COUNT.get() <= 3);
    }

    #[test]
    fn regex_trigrams_keep_captures_and_case_folded_byte_classes() {
        assert_eq!(extract_regex_trigrams("x(abc)y"), [["abc", "bcy", "xab"]]);
        assert_eq!(extract_regex_trigrams("(?-u:[Aa]bc)"), [["abc"]]);
    }

    #[test]
    fn regex_trigrams_cover_case_insensitive_patterns_and_alternatives() {
        assert_eq!(extract_regex_trigrams("(?i)Tokio"), [["kio", "oki", "tok"]]);
        // The old letter long s also matches s without regard to case.
        assert_eq!(extract_regex_trigrams("(?i)rust"), [["rus", "ust"], ["ru\u{17f}", "u\u{17f}t"]]);
        assert_eq!(extract_regex_trigrams("error|warning").len(), 2);
        // The parser turns this into t(?:ask|okio).
        assert_eq!(extract_regex_trigrams("task|tokio"), [vec!["ask", "tas"], vec!["kio", "oki", "tok"]]);
        assert_eq!(extract_regex_trigrams("colou?r"), [vec!["col", "lor", "olo"], vec!["col", "lou", "olo", "our"]]);
        assert_eq!(extract_regex_trigrams("(ab){2}c"), [["aba", "abc", "bab"]]);
        assert_eq!(extract_regex_trigrams("a+bcd"), [["bcd"]]);
        assert_eq!(extract_regex_trigrams("^foo\\b.*bar$"), [["bar", "foo"]]);
        // Nested counts multiply, but are not written out in full.
        assert_eq!(extract_regex_trigrams("((((((abcd){9}){9}){9}){9}){9}){9}")[0].len(), 4);
        for unbounded in [".*", "error|ab", "error|.*", "ab", "[a-z]{5}", "(?:abc)*", "(", ""] {
            assert!(extract_regex_trigrams(unbounded).is_empty(), "{unbounded}");
        }
    }

    #[test]
    fn a_class_of_the_most_characters_is_tried_one_by_one() {
        // Three characters for each of eight folded ones, the most that any have. One more has a folded one of its own.
        let most = "Kk\u{212a}Åå\u{212b}ǄǅǆǇǈǉǊǋǌǱǲǳΘθϴΣςσ";
        assert_eq!((most.chars().count(), 8), MAX_CLASS_CHARS);
        let alternatives = extract_regex_trigrams(&format!("[{most}]ab"));
        assert_eq!(alternatives, ["kab", "åab", "ǆab", "ǉab", "ǌab", "ǳab", "θab", "σab"].map(|one| [one]));
        assert!(extract_regex_trigrams(&format!("[{most}z]ab")).is_empty());
        assert_eq!(extract_regex_trigrams("[a&&b]cde"), [["cde"]], "one of no characters is passed over");
    }

    #[test]
    fn texts_that_match_a_regex_contain_the_trigrams_of_an_alternative() {
        let patterns = [
            "(?i)task|tokio|disk|rust",
            "foo|bar",
            "error|warning",
            "(?i)MASSE",
            "a(b|cd?)e+f",
            "x{2,3}yz",
            "[abc][abc]d",
            "(?:ab|ba){2}",
            "(a|b|c)(a|b|c)(a|b|c)(a|b|c)",
            "\\bab.?c",
            "(?i)straße|σίγμας",
            "ab|abc|bcd",
            "a?b?c?d",
        ];
        // Every pattern on every short text over a small alphabet, and on some longer words.
        let mut texts: Vec<String> = vec![String::new()];
        for length in 1..=6 {
            let shorter: Vec<String> = texts.iter().filter(|text| text.len() == length - 1).cloned().collect();
            texts.extend(shorter.iter().flat_map(|text| ["a", "b", "c", "d"].map(|char| format!("{text}{char}"))));
        }
        for text in
            ["TASK", "ta\u{17f}k", "di\u{17f}\u{212a}", "Tokio RUST", "foobar", "WARNING error", "ma\u{17f}SE", "abeef"]
        {
            texts.push(text.into());
        }
        for text in ["acdef", "xxyz", "xxxyz", "xyz", "STRAßE", "STRAẞE", "ΣΊΓΜΑΣ", "σίγμας", "acef", "a c"]
        {
            texts.push(text.into());
        }
        let mut narrowed = 0;
        for pattern in patterns {
            let regex = regex::Regex::new(pattern).unwrap();
            let alternatives = extract_regex_trigrams(pattern);
            for text in &texts {
                let held = trigram::extract_trigrams(text);
                let found = alternatives.iter().any(|all| all.iter().all(|trigram| held.contains(trigram)));
                let matches = regex.is_match(text);
                assert!(!matches || found || alternatives.is_empty(), "{pattern} matches {text}: {alternatives:?}");
                narrowed += usize::from(!matches && !found && !alternatives.is_empty());
            }
        }
        assert!(narrowed > 10_000, "{narrowed}");
    }

    #[test]
    fn gallop_finds_the_lower_bound_across_multiple_steps() {
        let keys = [1, 3, 5, 7, 9, 11].map(EntityKey);
        assert_eq!(gallop_ge(&keys, 1, EntityKey(8)), 4);
        assert_eq!(gallop_ge(&keys, 1, EntityKey(9)), 4);
        assert_eq!(gallop_ge(&keys, 1, EntityKey(12)), keys.len());
    }

    #[test]
    fn bounds_comparable_and_binds_all_columns() {
        assert!(bounds_comparable(&CanonicalValue::Int(1), &CanonicalValue::Float(2.0)));
        assert!(bounds_comparable(&CanonicalValue::Bool(false), &CanonicalValue::Bool(true)));
        assert!(!bounds_comparable(&CanonicalValue::Int(1), &CanonicalValue::String("a".into())));
        assert!(!bounds_comparable(&CanonicalValue::Null, &CanonicalValue::Null));

        let m_full = CompoundIndexMatch {
            index_id: IndexId(1),
            index_name: "idx".into(),
            index_fields: vec![FieldId(1), FieldId(2)],
            eq_conjuncts: vec![0],
            trailing_conjunct: Some(1),
            order_aligned: true,
            has_cut_bound: false,
            byte_range: None,
        };
        assert!(m_full.binds_all_columns());
        assert!(m_full.covers_all_conjuncts_exact(2));
        let mut m_part = m_full;
        m_part.trailing_conjunct = None;
        assert!(!m_part.binds_all_columns());
        m_part.has_cut_bound = true;
        assert!(!m_part.covers_all_conjuncts_exact(1));
    }

    #[test]
    fn a_snapshot_cache_serves_only_its_own_store_snapshot_and_schema() {
        let [scope, other] = [LockScopeId::fresh(), LockScopeId::fresh()];
        let cache = SnapshotMetaCache::new(scope, 7, 3, 0);
        assert!(cache.matches(scope, 7, 3));
        for (scope, txnid, schema_epoch) in [(other, 7, 3), (scope, 6, 3), (scope, 8, 3), (scope, 7, 2), (scope, 7, 4)]
        {
            assert!(!cache.matches(scope, txnid, schema_epoch));
        }
    }

    #[test]
    fn documents_without_a_value_are_counted_in_its_index() {
        use elmdb_engine::{Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
        use elmdb_projections::{BuildPolicy, ProjectionRegistry};
        use elmdb_sim::{SimClock, SimKvStore};
        use elmdb_wire::WireOp;

        let projections = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let eng = Engine::open_with_projections(SimKvStore::default(), SimClock::new(1), projections as _).unwrap();
        let kind = RawIndexKind::Value {
            fields: vec!["due".into()],
            unique: false,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        };
        let due = RawField { kind: RawFieldKind::Integer, optional: true, nullable: false };
        let task = RawType {
            fields: [("due".to_owned(), due)].into(),
            indexes: [("dues".to_owned(), RawIndex { kind })].into(),
            ..Default::default()
        };
        let types = [("Task".to_owned(), task)].into();
        let (schema, _) = eng.set_schema(&RawSchema { types, relations: Default::default() }).unwrap();
        let creates = [None, Some(1), None].map(|due| WireOp::Create {
            type_name: "Task".into(),
            external_id: None,
            fields: due.map(|due| ("due".to_owned(), CanonicalValue::Int(due))).into_iter().collect(),
        });
        eng.execute_batch(&creates).unwrap();

        let task = schema.type_by_name("Task").unwrap();
        let due = task.field_by_name("due").unwrap().id;
        let source = LogicalNode::Source(SourceSpec::Type { type_id: task.id, include_trashed: false });
        for (expr, count) in [(FilterExpr::IsNull(due), 2), (FilterExpr::Eq(due, CanonicalValue::Int(1)), 1)] {
            let filtered = LogicalNode::Filter { input: Box::new(source.clone()), expr };
            let plan =
                LogicalPlan::new(LogicalNode::Terminal { input: Box::new(filtered), terminal: TerminalSpec::Count });
            let output = crate::exec::QueryEngine::default().execute(&eng, &plan, Default::default()).unwrap();
            assert_eq!(output.result, crate::exec::QueryResult::Count(count));
            assert_eq!(output.explain.access_path, "O1CountPushdown(dues)");
            assert!(output.explain.count_pushdown);
            assert_eq!(output.explain.rows_scanned, 0);
        }
    }

    #[test]
    fn snapshot_meta_cache_order_index_and_not_ready_type_filter() {
        use elmdb_engine::catalog::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
        use elmdb_engine::{Engine, EntityKey};
        use elmdb_projections::state::{BuildState, write_build_state};
        use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
        use elmdb_storage::{DbFlags, KvMut, LockScopeId};
        use std::collections::BTreeMap;

        let store = SimKvStore::new(SimKvConfig::default());
        let eng = Engine::open(store, SimClock::new(1_000)).unwrap();

        let mut raw = RawSchema::default();
        let mut fields = BTreeMap::new();
        fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
        let mut a_indexes = BTreeMap::new();
        a_indexes.insert(
            "idx_a_order".into(),
            RawIndex {
                kind: RawIndexKind::Order { field: "title".into(), locale: "en-US".into(), store_ext_id: true },
            },
        );
        raw.types.insert("A".into(), RawType { fields: fields.clone(), indexes: a_indexes, ..Default::default() });
        let mut b_indexes = BTreeMap::new();
        b_indexes.insert(
            "idx_b_val".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["title".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
        raw.types.insert("B".into(), RawType { fields, indexes: b_indexes, ..Default::default() });
        eng.set_schema(&raw).unwrap();

        let sc_init = eng.schema();
        let idx_a = sc_init.indexes.iter().find(|i| i.name == "idx_a_order").unwrap().clone();
        let idx_b_id = sc_init.indexes.iter().find(|i| i.name == "idx_b_val").unwrap().id;
        let collators = elmdb_projections::CollatorCache::default();
        let cached_col = collators.get_or_build("en-US").unwrap();
        // Stamp `idx_a_order` Ready and mark `idx_b_val` Building.
        eng.run_maintenance_write(|txn, _schema, dbs| {
            let db = txn.open_subdb(&idx_a.tree_name(), DbFlags::DEFAULT)?;
            elmdb_projections::order::write_stamp(txn, db, &cached_col)?;
            write_build_state(txn, dbs, idx_a.id, &BuildState::Ready)?;
            write_build_state(
                txn,
                dbs,
                idx_b_id,
                &BuildState::Building { built_up_to: EntityKey(0), high_water: EntityKey(10) },
            )?;
            Ok(())
        })
        .unwrap();

        let (ro, sc) = eng.begin_read_pinned().unwrap();
        let tid_a = sc.type_by_name("A").unwrap().id;
        let tid_b = sc.type_by_name("B").unwrap().id;
        let title_a = sc.type_by_name("A").unwrap().field_by_name("title").unwrap().id;

        // 1. `SnapshotMetaCache::maint_seq` returns exact value (not constant 1).
        let meta0 = SnapshotMetaCache::new(LockScopeId::fresh(), 1, 1, 0);
        assert_eq!(meta0.maint_seq(), 0);
        let meta7 = SnapshotMetaCache::new(LockScopeId::fresh(), 1, 1, 7);
        assert_eq!(meta7.maint_seq(), 7);

        // 2. `find_ready_order_index` returns `Some(idx_a_order)`.
        let found = find_ready_order_index(&ro, &eng.dbs(), &sc, &collators, tid_a, title_a, "en-US").unwrap();
        assert_eq!(found.map(|i| i.name.as_str()), Some("idx_a_order"));

        // 3. `any_index_not_ready_for_type` is `false` for A (ready) and `true` for B (not ready).
        assert!(!any_index_not_ready_for_type(&ro, &eng.dbs(), None, &sc, &collators, tid_a).unwrap());
        assert!(any_index_not_ready_for_type(&ro, &eng.dbs(), None, &sc, &collators, tid_b).unwrap());

        // 4. `find_best_compound_value_index` returns `Some(idx_b_val)` once `idx_b_val` is Ready.
        drop(ro);
        eng.run_maintenance_write(|txn, _schema, dbs| {
            write_build_state(txn, dbs, idx_b_id, &BuildState::Ready)?;
            Ok(())
        })
        .unwrap();
        let (ro2, sc2) = eng.begin_read_pinned().unwrap();
        let title_b = sc2.type_by_name("B").unwrap().field_by_name("title").unwrap().id;
        let conjunct = crate::ir::FilterExpr::Eq(title_b, elmdb_wire::CanonicalValue::String("x".into()));
        let best = find_best_compound_value_index(&ro2, &eng.dbs(), &sc2, tid_b, &[conjunct], None).unwrap();
        assert_eq!(best.map(|m| m.index_name), Some("idx_b_val".to_owned()));
    }
}
