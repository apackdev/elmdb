//! Shape-normalized internal LRU query plan cache (256–512 entries).
//!
//! - Separates structural plan shape from bound literal values so repeated queries with different
//!   IDs/filter values hit the cache instead of thrashing the LRU.
//! - Retains plan-affecting traits in the shape key (`is_null`, `is_indexable`, `in_cardinality_bucket`,
//!   `limit` bucket, `after_present`, `after_indexable`, `order_dir`, `field_mask`, `schema_epoch`).
//! - Verifies **full structural shape equality** (`PartialEq + Eq`) on hit (never hash-only!)
//!   and clears/skips entries automatically whenever `schema_epoch` advances.

use std::cmp::Ordering as CmpOrdering;
use std::sync::Arc;

use elmdb_engine::{FieldId, IndexId, RelKindId, TypeId};
use elmdb_storage::locks::sync::{AtomicBool, AtomicU64, Ordering};
use elmdb_storage::{LockScopeId, MetaRwLock};
use elmdb_wire::CanonicalValue;
use rustc_hash::FxHashMap;

use crate::ir::{
    EdgeDir, FilterExpr, FuseMethod, GraphAnalyzeSpec, LogicalNode, LogicalPlan, OrderDir, OrderSpec, ScoreSpec,
    SourceSpec, TerminalSpec, TraverseSpec,
};

pub const DEFAULT_PLAN_CACHE_CAP: usize = 384;
/// Bounded Top-K BinaryHeap pushdown ceiling (`O(N log K)` time, `O(K)` memory).
pub const TOP_K_HEAP_THRESHOLD: usize = 16_384;

/// Single authoritative ordering strategy chosen by the optimizer, cached in [`CachedStrategy`],
/// and bound at execution time against runtime cursor bytes and collator stamps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OrderPlan {
    /// Only skip and take from the input stream, without sorting.
    Input,
    /// Direct `TAG_TYPE_LIVE` / `TAG_TYPE_TRASHED` scan for `OrderSpec::EntityKey(Asc | Desc)`.
    TypeKeyOrder,
    /// A filter over a type scan or value index that already yields rows in entity-key order, so
    /// a page starts at its cursor and stops at its limit.
    FilteredKeyOrder,
    /// Seek through the external ID map, applying type and trash visibility before the limit.
    ExternalIdOrder,
    /// Direct ICU-collated `Order` index scan (`None | Offset | Cursor::Field`).
    OrderIndex(IndexId),
    /// Direct single-field `Value` index scan or keyset seek (`None | Offset | Cursor::Field`).
    ValueIndex(IndexId),
    /// Compound `Value` index `Filter` + aligned `Order` pushdown (`None | Offset | Cursor::Field`).
    CompoundValueOrder(IndexId),
    /// Push `limit` into `LogicalNode::Score` for `OrderSpec::Score(Desc)` (`after: None`),
    /// followed by bounded `TopKHeap` (when `top_k_heap == true`) or `FullSort`.
    ScoreLimit { top_k_heap: bool },
    /// Bounded `O(N log K)` BinaryHeap Top-K (`limit <= TOP_K_HEAP_THRESHOLD`).
    TopKHeap,
    /// Full materialization and in-memory sort.
    FullSort,
}

impl OrderPlan {
    /// Returns the `IndexId` used for index-order pushdown, if any.
    pub fn order_index_id(self) -> Option<IndexId> {
        match self {
            Self::OrderIndex(id) | Self::ValueIndex(id) | Self::CompoundValueOrder(id) => Some(id),
            Self::Input
            | Self::TypeKeyOrder
            | Self::FilteredKeyOrder
            | Self::ExternalIdOrder
            | Self::ScoreLimit { .. }
            | Self::TopKHeap
            | Self::FullSort => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InBucket {
    Zero,
    One,
    Many,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LimitShape {
    None,
    BoundedTopK,
    Large,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SourceShape {
    Type { type_id: TypeId, include_trashed: bool },
    Types { type_ids: Vec<TypeId>, include_trashed: bool },
    AllEntities { include_trashed: bool },
    LiteralKeys(InBucket),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FilterShape {
    Eq {
        field: FieldId,
        is_null: bool,
        is_cut: bool,
    },
    Ne {
        field: FieldId,
        is_null: bool,
    },
    In {
        field: FieldId,
        bucket: InBucket,
    },
    SameIds(FieldId),
    Range {
        field: FieldId,
        has_low: bool,
        low_inc: bool,
        low_comparable: bool,
        low_cut: bool,
        has_high: bool,
        high_inc: bool,
        high_comparable: bool,
        high_cut: bool,
        cross_type: bool,
    },
    StartsWith {
        field: FieldId,
        is_cut: bool,
    },
    Contains(FieldId),
    Regex(FieldId),
    IsNull(FieldId),
    IsPresent(FieldId),
    OfTypes(Vec<TypeId>),
    HasLink {
        rel_kinds: Vec<RelKindId>,
        dir: EdgeDir,
        has_target: bool,
    },
    And(Vec<FilterShape>),
    Or(Vec<FilterShape>),
    Not(Box<FilterShape>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ScoreShape {
    Bm25f { index_id: IndexId, require_all: bool, prefix: bool, has_phrase: bool, has_top_k: bool },
    VectorNear { index_id: IndexId },
    VectorLike { index_id: IndexId },
    RankIndex { index_id: IndexId },
    FuzzyLabel { field: FieldId, max_distance: u8 },
    RecencyDecay { field: FieldId },
    Fuse { inputs: Vec<ScoreShape>, is_rrf: bool },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TraverseShape {
    Hops { rel_kinds: Vec<RelKindId>, dir: EdgeDir, min_hops: u32, max_hops: u32 },
    ShortestPath { rel_kinds: Vec<RelKindId>, dir: EdgeDir, max_hops: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum GraphAnalyzeShape {
    Ppr { rel_kinds: Vec<RelKindId>, weighted: bool },
    WeakComponents { rel_kinds: Vec<RelKindId> },
    Scc { rel_kinds: Vec<RelKindId> },
    TopoSort { rel_kinds: Vec<RelKindId> },
    Leiden { rel_kinds: Vec<RelKindId>, weighted: bool },
    Jaccard { rel_kinds: Vec<RelKindId>, dir: EdgeDir },
    AdamicAdar { rel_kinds: Vec<RelKindId>, dir: EdgeDir },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum OrderShape {
    Input,
    EntityKey(OrderDir),
    ExternalId(OrderDir),
    Score(OrderDir),
    Field { field: FieldId, dir: OrderDir, locale: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TerminalShape {
    Ids,
    Rows { projected_fields: Option<Vec<u16>>, preview_fields: Vec<(u16, u16)> },
    Hits { projected_fields: Option<Vec<u16>>, highlights: bool },
    Count,
    Exists,
    Sum(FieldId),
    MinMax(FieldId),
    GroupBy { field: FieldId, counts_only: bool },
    Degrees { rel_kinds: Vec<RelKindId>, dir: EdgeDir },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AfterShape {
    None,
    Offset,
    Keyset,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum NodeShape {
    Source(SourceShape),
    Filter { input: Box<NodeShape>, expr: FilterShape },
    Score { input: Box<NodeShape>, spec: ScoreShape },
    Traverse { input: Box<NodeShape>, spec: TraverseShape },
    GraphAnalyze { input: Box<NodeShape>, spec: GraphAnalyzeShape },
    Distinct { input: Box<NodeShape> },
    OrderSlice { input: Box<NodeShape>, order: OrderShape, after: AfterShape, limit: LimitShape },
    Terminal { input: Box<NodeShape>, terminal: TerminalShape },
}

/// Full structural plan-cache key including `(scope, schema_epoch, maint_seq)` (zero cross-DB or hash-only collisions!).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PlanShapeKey {
    pub scope: LockScopeId,
    pub schema_epoch: u64,
    pub maint_seq: u64,
    pub root: NodeShape,
}

impl PlanShapeKey {
    pub fn from_plan(scope: LockScopeId, schema_epoch: u64, maint_seq: u64, plan: &LogicalPlan) -> Self {
        Self { scope, schema_epoch, maint_seq, root: shape_node(&plan.root) }
    }
}

fn bucket_len(n: usize) -> InBucket {
    match n {
        0 => InBucket::Zero,
        1 => InBucket::One,
        _ => InBucket::Many,
    }
}

fn shape_filter(expr: &FilterExpr) -> FilterShape {
    match expr {
        FilterExpr::Eq(field, val) => FilterShape::Eq {
            field: *field,
            is_null: matches!(val, CanonicalValue::Null),
            is_cut: elmdb_projections::value::encode_compound_values(&[val]).is_cut,
        },
        FilterExpr::Ne(field, val) => FilterShape::Ne { field: *field, is_null: matches!(val, CanonicalValue::Null) },
        FilterExpr::In(field, vals) => FilterShape::In { field: *field, bucket: bucket_len(vals.len()) },
        FilterExpr::SameIds { field, .. } => FilterShape::SameIds(*field),
        FilterExpr::Range { field, low, high } => FilterShape::Range {
            field: *field,
            has_low: low.is_some(),
            low_inc: low.as_ref().is_some_and(|(_, i)| *i),
            low_comparable: low.as_ref().is_none_or(|(v, _)| crate::optimizer::bounds_comparable(v, v)),
            low_cut: low.as_ref().is_some_and(|(v, _)| elmdb_projections::value::encode_compound_values(&[v]).is_cut),
            has_high: high.is_some(),
            high_inc: high.as_ref().is_some_and(|(_, i)| *i),
            high_comparable: high.as_ref().is_none_or(|(v, _)| crate::optimizer::bounds_comparable(v, v)),
            high_cut: high.as_ref().is_some_and(|(v, _)| elmdb_projections::value::encode_compound_values(&[v]).is_cut),
            cross_type: matches!((low, high), (Some((lv, _)), Some((hv, _))) if !crate::optimizer::bounds_comparable(lv, hv)),
        },
        FilterExpr::StartsWith(f, prefix) => {
            FilterShape::StartsWith { field: *f, is_cut: prefix.len() > elmdb_projections::MAX_VALUE_PART_BYTES }
        }
        FilterExpr::Contains(f, _) => FilterShape::Contains(*f),
        FilterExpr::Regex(f, _) => FilterShape::Regex(*f),
        FilterExpr::IsNull(f) => FilterShape::IsNull(*f),
        FilterExpr::IsPresent(f) => FilterShape::IsPresent(*f),
        FilterExpr::OfTypes(types) => FilterShape::OfTypes(types.clone()),
        FilterExpr::HasLink { rel_kinds, dir, target } => {
            FilterShape::HasLink { rel_kinds: rel_kinds.clone(), dir: *dir, has_target: target.is_some() }
        }
        FilterExpr::And(xs) => FilterShape::And(xs.iter().map(shape_filter).collect()),
        FilterExpr::Or(xs) => FilterShape::Or(xs.iter().map(shape_filter).collect()),
        FilterExpr::Not(inner) => FilterShape::Not(Box::new(shape_filter(inner))),
    }
}

fn shape_score(spec: &ScoreSpec) -> ScoreShape {
    match spec {
        ScoreSpec::Bm25f { index_id, require_all, prefix, phrase, top_k, .. } => ScoreShape::Bm25f {
            index_id: *index_id,
            require_all: *require_all,
            prefix: *prefix,
            has_phrase: phrase.is_some(),
            has_top_k: top_k.is_some(),
        },
        ScoreSpec::VectorNear { index_id, .. } => ScoreShape::VectorNear { index_id: *index_id },
        ScoreSpec::VectorLike { index_id, .. } => ScoreShape::VectorLike { index_id: *index_id },
        ScoreSpec::RankIndex { index_id } => ScoreShape::RankIndex { index_id: *index_id },
        ScoreSpec::FuzzyLabel { field, max_distance, .. } => {
            ScoreShape::FuzzyLabel { field: *field, max_distance: *max_distance }
        }
        ScoreSpec::RecencyDecay { field, .. } => ScoreShape::RecencyDecay { field: *field },
        ScoreSpec::Fuse { inputs, method } => ScoreShape::Fuse {
            inputs: inputs.iter().map(|(s, _)| shape_score(s)).collect(),
            is_rrf: matches!(method, FuseMethod::Rrf { .. }),
        },
    }
}

fn shape_node(node: &LogicalNode) -> NodeShape {
    match node {
        LogicalNode::Source(src) => NodeShape::Source(match src {
            SourceSpec::Type { type_id, include_trashed } => {
                SourceShape::Type { type_id: *type_id, include_trashed: *include_trashed }
            }
            SourceSpec::Types { type_ids, include_trashed } => {
                SourceShape::Types { type_ids: type_ids.clone(), include_trashed: *include_trashed }
            }
            SourceSpec::AllEntities { include_trashed } => {
                SourceShape::AllEntities { include_trashed: *include_trashed }
            }
            SourceSpec::LiteralKeys(ks) => SourceShape::LiteralKeys(bucket_len(ks.len())),
        }),
        LogicalNode::Filter { input, expr } => {
            NodeShape::Filter { input: Box::new(shape_node(input)), expr: shape_filter(expr) }
        }
        LogicalNode::Score { input, spec } => {
            NodeShape::Score { input: Box::new(shape_node(input)), spec: shape_score(spec) }
        }
        LogicalNode::Traverse { input, spec } => NodeShape::Traverse {
            input: Box::new(shape_node(input)),
            spec: match spec {
                TraverseSpec::Hops { rel_kinds, dir, min_hops, max_hops } => TraverseShape::Hops {
                    rel_kinds: rel_kinds.clone(),
                    dir: *dir,
                    min_hops: *min_hops,
                    max_hops: *max_hops,
                },
                TraverseSpec::ShortestPath { rel_kinds, dir, max_hops, .. } => {
                    TraverseShape::ShortestPath { rel_kinds: rel_kinds.clone(), dir: *dir, max_hops: *max_hops }
                }
            },
        },
        LogicalNode::GraphAnalyze { input, spec } => NodeShape::GraphAnalyze {
            input: Box::new(shape_node(input)),
            spec: match spec {
                GraphAnalyzeSpec::Ppr { rel_kinds, weighted, .. } => {
                    GraphAnalyzeShape::Ppr { rel_kinds: rel_kinds.clone(), weighted: *weighted }
                }
                GraphAnalyzeSpec::WeakComponents { rel_kinds } => {
                    GraphAnalyzeShape::WeakComponents { rel_kinds: rel_kinds.clone() }
                }
                GraphAnalyzeSpec::Scc { rel_kinds } => GraphAnalyzeShape::Scc { rel_kinds: rel_kinds.clone() },
                GraphAnalyzeSpec::TopoSort { rel_kinds } => {
                    GraphAnalyzeShape::TopoSort { rel_kinds: rel_kinds.clone() }
                }
                GraphAnalyzeSpec::Leiden { rel_kinds, weighted, .. } => {
                    GraphAnalyzeShape::Leiden { rel_kinds: rel_kinds.clone(), weighted: *weighted }
                }
                GraphAnalyzeSpec::Jaccard { rel_kinds, dir, .. } => {
                    GraphAnalyzeShape::Jaccard { rel_kinds: rel_kinds.clone(), dir: *dir }
                }
                GraphAnalyzeSpec::AdamicAdar { rel_kinds, dir, .. } => {
                    GraphAnalyzeShape::AdamicAdar { rel_kinds: rel_kinds.clone(), dir: *dir }
                }
            },
        },
        LogicalNode::Distinct { input } => NodeShape::Distinct { input: Box::new(shape_node(input)) },
        LogicalNode::OrderSlice { input, order, after, limit } => NodeShape::OrderSlice {
            input: Box::new(shape_node(input)),
            order: match order {
                OrderSpec::Input => OrderShape::Input,
                OrderSpec::EntityKey(d) => OrderShape::EntityKey(*d),
                OrderSpec::ExternalId(d) => OrderShape::ExternalId(*d),
                OrderSpec::Score(d) => OrderShape::Score(*d),
                OrderSpec::Field { field, dir, locale } => {
                    OrderShape::Field { field: *field, dir: *dir, locale: locale.clone() }
                }
            },
            after: match after {
                None => AfterShape::None,
                Some(crate::Cursor::Offset(0)) => AfterShape::None,
                Some(crate::Cursor::Offset(_)) => AfterShape::Offset,
                Some(_) => AfterShape::Keyset,
            },
            limit: match limit {
                None => LimitShape::None,
                Some(_) if crate::optimizer::fits_top_k_heap(after.as_ref(), *limit) => LimitShape::BoundedTopK,
                Some(_) => LimitShape::Large,
            },
        },
        LogicalNode::Terminal { input, terminal } => NodeShape::Terminal {
            input: Box::new(shape_node(input)),
            terminal: match terminal {
                TerminalSpec::Ids => TerminalShape::Ids,
                TerminalSpec::Rows { fields, preview_fields } => {
                    let projected = fields.as_ref().map(|m| m.iter().into_iter().map(|fid| fid.0).collect());
                    let previews = preview_fields.iter().map(|(fid, max_b)| (fid.0, *max_b)).collect();
                    TerminalShape::Rows { projected_fields: projected, preview_fields: previews }
                }
                TerminalSpec::Hits { fields, highlights } => {
                    let projected = fields.as_ref().map(|m| m.iter().into_iter().map(|fid| fid.0).collect());
                    TerminalShape::Hits { projected_fields: projected, highlights: *highlights }
                }
                TerminalSpec::Count => TerminalShape::Count,
                TerminalSpec::Exists => TerminalShape::Exists,
                TerminalSpec::Sum(f) => TerminalShape::Sum(*f),
                TerminalSpec::MinMax(f) => TerminalShape::MinMax(*f),
                TerminalSpec::GroupBy { field, counts_only } => {
                    TerminalShape::GroupBy { field: *field, counts_only: *counts_only }
                }
                TerminalSpec::Degrees { rel_kinds, dir } => {
                    TerminalShape::Degrees { rel_kinds: rel_kinds.clone(), dir: *dir }
                }
            },
        },
    }
}

/// Cached optimizer decision (access strategy independent of literal values).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedStrategy {
    pub access_label: String,
    pub chosen_index: Option<IndexId>,
    pub use_count_pushdown: bool,
    pub order_plan: Option<OrderPlan>,
    pub use_trigram_index: Option<IndexId>,
}

impl CachedStrategy {
    /// Returns the index ID selected for index-order pushdown, if any.
    pub fn order_index_id(&self) -> Option<IndexId> {
        self.order_plan.and_then(OrderPlan::order_index_id)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PlanCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub entries: usize,
    pub schema_epoch: u64,
    pub maint_seq: u64,
}

struct ClockSlot {
    key: PlanShapeKey,
    strategy: Arc<CachedStrategy>,
    referenced: AtomicBool,
}

struct CacheInner {
    capacity: usize,
    epoch: u64,
    maint_seq: u64,
    scope_versions: FxHashMap<LockScopeId, (u64, u64)>,
    index: FxHashMap<PlanShapeKey, usize>,
    slots: Vec<Option<ClockSlot>>,
    free_slots: Vec<usize>,
    hand: usize,
}

/// Thread-safe bounded `O(1)` CLOCK query plan cache (`MetaRwLock` read-only hits, isolated per
/// [`LockScopeId`], automatically evicting stale entries whenever a scope's
/// `(schema_epoch, maint_seq)` advances).
pub struct PlanCache {
    inner: MetaRwLock<CacheInner>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl Default for PlanCache {
    fn default() -> Self {
        Self::new(DEFAULT_PLAN_CACHE_CAP)
    }
}

impl PlanCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: MetaRwLock::new(CacheInner {
                capacity: capacity.clamp(16, 4096),
                epoch: 0,
                maint_seq: 0,
                scope_versions: FxHashMap::default(),
                index: FxHashMap::default(),
                slots: Vec::new(),
                free_slots: Vec::new(),
                hand: 0,
            }),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    fn evict_stale_for_scope(guard: &mut CacheInner, scope: LockScopeId) {
        for (idx, slot_opt) in guard.slots.iter_mut().enumerate() {
            if let Some(slot) = slot_opt
                && slot.key.scope == scope
            {
                guard.index.remove(&slot.key);
                *slot_opt = None;
                guard.free_slots.push(idx);
            }
        }
    }

    pub fn get(&self, key: &PlanShapeKey) -> Option<Arc<CachedStrategy>> {
        let key_ver = (key.schema_epoch, key.maint_seq);
        // Fast path: shared read lock only (0 write locks, 0 VecDeque scan, 0 PlanShapeKey/strategy clones).
        {
            let guard = self.inner.read();
            let cur_ver = guard.scope_versions.get(&key.scope).copied().unwrap_or((0, 0));
            match key_ver.cmp(&cur_ver) {
                CmpOrdering::Equal => {
                    if let Some(&slot_idx) = guard.index.get(key)
                        && let Some(slot) = &guard.slots[slot_idx]
                    {
                        slot.referenced.store(true, Ordering::Relaxed);
                        self.hits.fetch_add(1, Ordering::Relaxed);
                        return Some(Arc::clone(&slot.strategy));
                    }
                    self.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                CmpOrdering::Less => {
                    self.misses.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                CmpOrdering::Greater => {}
            }
        }
        // Slow path: version advanced (`key_ver > cur_ver`) — take write lock to evict stale scope entries.
        let mut guard = self.inner.write();
        let cur_ver = guard.scope_versions.get(&key.scope).copied().unwrap_or((0, 0));
        match key_ver.cmp(&cur_ver) {
            CmpOrdering::Greater => {
                Self::evict_stale_for_scope(&mut guard, key.scope);
                guard.scope_versions.insert(key.scope, key_ver);
                guard.epoch = key.schema_epoch;
                guard.maint_seq = key.maint_seq;
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            CmpOrdering::Equal => {
                // Concurrent writer already advanced `cur_ver == key_ver` while upgrading lock.
                if let Some(&slot_idx) = guard.index.get(key)
                    && let Some(slot) = &guard.slots[slot_idx]
                {
                    slot.referenced.store(true, Ordering::Relaxed);
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    return Some(Arc::clone(&slot.strategy));
                }
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
            CmpOrdering::Less => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    pub fn put(&self, key: PlanShapeKey, strategy: CachedStrategy) {
        let mut guard = self.inner.write();
        let key_ver = (key.schema_epoch, key.maint_seq);
        let cur_ver = guard.scope_versions.get(&key.scope).copied().unwrap_or((0, 0));
        match key_ver.cmp(&cur_ver) {
            CmpOrdering::Less => return,
            CmpOrdering::Greater => {
                Self::evict_stale_for_scope(&mut guard, key.scope);
                guard.scope_versions.insert(key.scope, key_ver);
                guard.epoch = key.schema_epoch;
                guard.maint_seq = key.maint_seq;
            }
            CmpOrdering::Equal => {}
        }
        let strategy = Arc::new(strategy);
        if let Some(&slot_idx) = guard.index.get(&key)
            && let Some(slot) = &mut guard.slots[slot_idx]
        {
            slot.strategy = strategy;
            slot.referenced.store(true, Ordering::Relaxed);
            return;
        }
        let target_idx = if let Some(free_idx) = guard.free_slots.pop() {
            free_idx
        } else if guard.slots.len() < guard.capacity {
            let idx = guard.slots.len();
            guard.slots.push(None);
            idx
        } else {
            // Amortized O(1) CLOCK hand eviction (at most `len` steps clear ref bits, step `len` evicts).
            let len = guard.slots.len();
            let mut evicted_idx = None;
            for _ in 0..=len {
                let idx = guard.hand;
                guard.hand = (idx + 1) % len;
                match &guard.slots[idx] {
                    None => {
                        evicted_idx = Some(idx);
                        break;
                    }
                    Some(slot) => {
                        if slot.referenced.swap(false, Ordering::Relaxed) {
                            continue;
                        }
                        let old_key = slot.key.clone();
                        guard.index.remove(&old_key);
                        guard.slots[idx] = None;
                        evicted_idx = Some(idx);
                        break;
                    }
                }
            }
            evicted_idx.unwrap_or(0)
        };
        guard.index.insert(key.clone(), target_idx);
        guard.slots[target_idx] = Some(ClockSlot { key, strategy, referenced: AtomicBool::new(true) });
    }

    pub fn clear(&self) {
        let mut guard = self.inner.write();
        guard.index.clear();
        guard.slots.clear();
        guard.free_slots.clear();
        guard.hand = 0;
        guard.scope_versions.clear();
        guard.epoch = 0;
        guard.maint_seq = 0;
    }

    pub fn stats(&self) -> PlanCacheStats {
        let guard = self.inner.read();
        PlanCacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            entries: guard.index.len(),
            schema_epoch: guard.epoch,
            maint_seq: guard.maint_seq,
        }
    }
}

#[cfg(test)]
mod stage1c_plan_cache_tests {
    use super::*;

    fn dummy_strategy(label: &str) -> CachedStrategy {
        CachedStrategy {
            access_label: label.into(),
            chosen_index: None,
            use_count_pushdown: false,
            order_plan: None,
            use_trigram_index: None,
        }
    }

    /// Plans that differ only in how many values they look for, or in a prefix, share a strategy unless
    /// the difference matters to it: none, one and several values, and a prefix too long for an index.
    #[test]
    fn plans_share_a_key_when_the_same_strategy_serves_them() {
        let scope = LockScopeId::fresh();
        let key = |input| {
            let terminal = LogicalNode::Terminal { input: Box::new(input), terminal: TerminalSpec::Count };
            PlanShapeKey::from_plan(scope, 1, 0, &LogicalPlan::new(terminal))
        };
        let filtered = |expr| {
            let source = LogicalNode::Source(SourceSpec::Type { type_id: TypeId(1), include_trashed: false });
            key(LogicalNode::Filter { input: Box::new(source), expr })
        };
        let any_of = |len: usize| filtered(FilterExpr::In(FieldId(1), vec![CanonicalValue::Int(7); len]));
        let given =
            |len: usize| key(LogicalNode::Source(SourceSpec::LiteralKeys(vec![elmdb_engine::EntityKey(7); len])));
        for keys in [[0, 1, 2, 3].map(any_of), [0, 1, 2, 3].map(given)] {
            let [none, one, two, three] = keys;
            assert_eq!(two, three);
            assert!(none != one && one != two && two != none);
        }

        let longest = elmdb_projections::MAX_VALUE_PART_BYTES;
        let starts_with = |len: usize| filtered(FilterExpr::StartsWith(FieldId(1), "x".repeat(len)));
        assert_eq!(starts_with(1), starts_with(longest));
        assert_ne!(starts_with(longest), starts_with(longest + 1));
        assert_eq!(starts_with(longest + 1), starts_with(longest + 2));
    }

    #[test]
    fn plan_cache_isolates_scopes_evicts_per_scope_and_resets_versions_on_clear() {
        let cache = PlanCache::new(32);
        let scope_a = LockScopeId::fresh();
        let scope_b = LockScopeId::fresh();
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: TypeId(1), include_trashed: false })),
            terminal: TerminalSpec::Count,
        });

        let ka_v5 = PlanShapeKey::from_plan(scope_a, 5, 2, &plan);
        let kb_v1 = PlanShapeKey::from_plan(scope_b, 1, 0, &plan);
        cache.put(ka_v5.clone(), dummy_strategy("A-v5"));
        cache.put(kb_v1.clone(), dummy_strategy("B-v1"));
        assert_eq!(cache.stats().entries, 2);
        assert_eq!(cache.get(&ka_v5).map(|s| s.access_label.clone()), Some("A-v5".into()));
        assert_eq!(cache.get(&kb_v1).map(|s| s.access_label.clone()), Some("B-v1".into()));

        // Advancing scope A evicts ONLY scope A's entries (from both `index` and `slots`), keeps scope B intact,
        // and increments `stats().misses`.
        let misses_before = cache.stats().misses;
        let ka_v6 = PlanShapeKey::from_plan(scope_a, 6, 0, &plan);
        assert_eq!(cache.get(&ka_v6), None);
        assert_eq!(cache.stats().misses, misses_before + 1);
        assert_eq!(cache.stats().entries, 1);
        {
            let guard = cache.inner.read();
            let live_slots: Vec<_> = guard.slots.iter().flatten().collect();
            assert_eq!(live_slots.len(), 1);
            assert!(live_slots.iter().all(|s| s.key.scope == scope_b));
        }
        assert_eq!(cache.stats().schema_epoch, 6);
        assert_eq!(cache.get(&kb_v1).map(|s| s.access_label.clone()), Some("B-v1".into()));

        // Stale put/get on scope A is ignored without affecting scope B.
        cache.put(ka_v5.clone(), dummy_strategy("stale"));
        assert_eq!(cache.get(&ka_v5), None);
        assert_eq!(cache.get(&kb_v1).map(|s| s.access_label.clone()), Some("B-v1".into()));

        // Advancing scope A via `put()` evicts only scope A.
        cache.put(ka_v6.clone(), dummy_strategy("A-v6"));
        let ka_v7 = PlanShapeKey::from_plan(scope_a, 7, 1, &plan);
        cache.put(ka_v7.clone(), dummy_strategy("A-v7"));
        assert_eq!(cache.stats().entries, 2);
        assert_eq!(cache.get(&ka_v6), None);
        assert_eq!(cache.get(&ka_v7).map(|s| s.access_label.clone()), Some("A-v7".into()));
        assert_eq!(cache.get(&kb_v1).map(|s| s.access_label.clone()), Some("B-v1".into()));

        // `clear()` resets per-scope versions so a lower `(epoch, maint)` after DB replacement is accepted.
        cache.clear();
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().schema_epoch, 0);
        assert_eq!(cache.stats().maint_seq, 0);
        let ka_v1 = PlanShapeKey::from_plan(scope_a, 1, 0, &plan);
        cache.put(ka_v1.clone(), dummy_strategy("A-after-clear"));
        assert_eq!(cache.get(&ka_v1).map(|s| s.access_label.clone()), Some("A-after-clear".into()));
    }

    #[test]
    fn plan_cache_clock_second_chance_eviction_and_arc_hit_sharing() {
        // Capacity clamps to minimum 16.
        let cache = PlanCache::new(2);
        let scope = LockScopeId::fresh();
        let make_key = |tid: u16| {
            let plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: TypeId(tid), include_trashed: false })),
                terminal: TerminalSpec::Count,
            });
            PlanShapeKey::from_plan(scope, 1, 0, &plan)
        };
        let keys: Vec<_> = (0u16..20).map(make_key).collect();

        // Fill all 16 slots + overwrite an existing slot without growing entries.
        for (i, k) in keys.iter().enumerate().take(16) {
            cache.put(k.clone(), dummy_strategy(&format!("s{i}")));
        }
        cache.put(keys[1].clone(), dummy_strategy("s1-updated"));
        assert_eq!(cache.stats().entries, 16);

        // Read-lock hits return shared `Arc<CachedStrategy>` and bump hits.
        let hits_before = cache.stats().hits;
        let h1_a = cache.get(&keys[1]).expect("k1 hit");
        let h1_b = cache.get(&keys[1]).expect("k1 hit 2");
        assert!(Arc::ptr_eq(&h1_a, &h1_b));
        assert_eq!(h1_a.access_label, "s1-updated");
        assert_eq!(cache.stats().hits, hits_before + 2);

        // Insert k16: first CLOCK sweep clears all 16 ref bits and evicts slot 0 (`keys[0]`).
        // Now `hand == 1`, and slots 1..16 have `referenced == false` (except slot 0 = k16 is true).
        cache.put(keys[16].clone(), dummy_strategy("s16"));
        assert_eq!(cache.stats().entries, 16);
        assert!(cache.get(&keys[0]).is_none());
        assert!(cache.get(&keys[16]).is_some());

        // Touch `keys[1]` so its CLOCK second-chance bit becomes `true` while `keys[2]` stays `false`.
        assert!(cache.get(&keys[1]).is_some());
        cache.put(keys[17].clone(), dummy_strategy("s17"));
        assert_eq!(cache.stats().entries, 16);
        assert!(cache.get(&keys[1]).is_some(), "hot keys[1] must get CLOCK second chance over cold keys[2]");
        assert!(cache.get(&keys[2]).is_none(), "cold keys[2] must be evicted");
        assert!(cache.get(&keys[17]).is_some());
    }
}
