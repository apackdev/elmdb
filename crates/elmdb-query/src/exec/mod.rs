//! Vectorized 256-key batched pull executor (`KeyBatch`), `ExecCtx` hard resource & cancellation
//! budgets, `QueryReadRecorder` seam for Phase 3b live-query invalidation, and `QueryEngine`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrd};
use std::sync::{Arc, OnceLock};

use elmdb_engine::{
    Cardinality, CompiledSchema, DecodedFieldRef, EXTRA_BLOB_FIELD_ID, Engine, EntityKey, FieldDirProbe, FieldId,
    FieldKind, FieldMask, IndexDef, IndexId, IndexKind, PackedRow, PackedRowLayout, PackedRowRef, RelKindId, ScalarRef,
    SystemDbs, TypeId, any_adj_in_with_cursor, any_adj_out_with_cursor, count_type_keys, lookup_ext_id_in_txn,
    read_commit_seq, read_maint_seq,
    row::{blob_key, decode_row_header_ref},
    scan_all_type_keys_directed, scan_live_type_keys_by_offset, scan_live_type_keys_directed, visit_adj_in_with_cursor,
    visit_adj_out_with_cursor,
};
use elmdb_projections::{
    CollatorCache, ScanBudget, order, rank, text, trigram,
    value::{self, GuidedAction, ValueDecodeHint, ValueIndexChunkCursor},
};
use elmdb_storage::locks::sync::RwLock as SyncRwLock;
use elmdb_storage::{Clock, DbFlags, KvBytes, KvCursor, KvRead, KvStore, LockScopeId, SubDbHandle};
use elmdb_vec::{SearchNearOpts, search_like_budgeted, search_near_budgeted};
use elmdb_wire::{
    CanonicalValue, ElmdbError, ErrorCode, Result, compare_numeric, compare_values, value::compare_int_float,
};
use levenshtein_automata::{DFA, Distance, LevenshteinAutomatonBuilder, SINK_STATE};
use regex::Regex;
use rustc_hash::{FxHashMap, FxHashSet};

#[cfg(test)]
use crate::cache::PlanShapeKey;
use crate::cache::{OrderPlan, PlanCache, PlanCacheStats, TOP_K_HEAP_THRESHOLD};
use crate::graph::{
    CsrCache, CsrCacheKey, CsrGraph, CsrSourceKey, ExactSum, GraphBuildOpts, GraphReadSink, JaccardCardinalityHint,
    PprResult, SimilarityCandidates, TopoResult, adamic_adar_similar_with_sink, jaccard_similar_with_sink,
    leiden_communities, ppr_cancellable, scc_cancellable, topo_sort_cancellable, weak_components_cancellable,
};
use crate::ir::{
    Cursor, EdgeDir, FilterExpr, FuseMethod, GraphAnalyzeSpec, LogicalNode, LogicalPlan, OrderDir, OrderSpec,
    ScoreSpec, SourceSpec, TerminalSpec, TraverseSpec,
};
#[cfg(test)]
use crate::optimizer::optimize_plan;
use crate::optimizer::{
    CompoundIndexMatch, ExplainPlan, SnapshotMetaCache, extract_regex_trigrams,
    find_best_compound_value_index_with_meta, find_ready_trigram_index_with_meta, find_ready_value_index_with_meta,
    flatten_and, is_index_ready_cached, is_no_after, leapfrog_intersect, match_compound_value_index_def,
    optimize_plan_with_meta, plan_order_slice,
};

mod covering;
mod ctx;
mod filter;
mod graph_eval;
mod hydrate;
mod order_slice;
mod ref_forms;
mod score;
mod stream;
mod terminal;
mod traverse;
mod values;

pub(crate) use self::terminal::value_has_only_finite_floats;

#[cfg(test)]
#[path = "tests.rs"]
mod budget_tests;

use self::covering::*;
pub use self::ctx::value_payload_bytes;
use self::ctx::*;
use self::filter::*;
use self::graph_eval::*;
use self::hydrate::HydrationBatch;
use self::order_slice::*;
use self::ref_forms::*;
use self::score::*;
use self::stream::*;
use self::terminal::*;
use self::traverse::*;
pub use self::values::hash_canonical_value;
use self::values::*;
pub use elmdb_wire::compare_values_total;

/// L1-cache-resident working batch (`256 * 8 B = 2 KiB` keys + `256 * 8 B = 2 KiB` scores).
pub const BATCH_SIZE: usize = 256;

/// Default hard memory ceiling for sorts, hashes, materialized rows, and BFS frontiers (`64 MiB`).
pub const DEFAULT_MAX_HEAP_BYTES: usize = 64 * 1024 * 1024;
/// Default hard traversal visited-node ceiling.
pub const DEFAULT_MAX_TRAVERSAL_VISITED: usize = 1_000_000;

#[derive(Debug, Clone)]
pub struct KeyBatch {
    pub keys: [EntityKey; BATCH_SIZE],
    pub scores: [f64; BATCH_SIZE],
    pub len: u16,
}

impl Default for KeyBatch {
    fn default() -> Self {
        Self { keys: [EntityKey(0); BATCH_SIZE], scores: [0.0; BATCH_SIZE], len: 0 }
    }
}

impl KeyBatch {
    #[inline]
    pub fn clear(&mut self) {
        self.len = 0;
    }

    #[inline]
    pub fn push(&mut self, key: EntityKey, score: f64) -> bool {
        let idx = self.len as usize;
        if idx >= BATCH_SIZE {
            return false;
        }
        self.keys[idx] = key;
        self.scores[idx] = score;
        self.len += 1;
        true
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

/// Execution mode selecting between the full index/plan optimizer (`Optimized`) and a
/// brute-force primary-scan reference path (`ForceUnoptimizedScan`) used by equivalence oracles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExecMode {
    #[default]
    Optimized,
    ForceUnoptimizedScan,
}

/// Hard execution resource and cancellation budgets enforced at every 256-key batch boundary.
#[derive(Debug, Clone, Copy)]
pub struct ExecBudgets<'a> {
    pub max_heap_bytes: usize,
    pub max_traversal_visited: usize,
    pub cancel: Option<&'a AtomicBool>,
}

impl Default for ExecBudgets<'_> {
    fn default() -> Self {
        Self {
            max_heap_bytes: DEFAULT_MAX_HEAP_BYTES,
            max_traversal_visited: DEFAULT_MAX_TRAVERSAL_VISITED,
            cancel: None,
        }
    }
}

/// Read-dependency recording seam implemented by `elmdb-invalidation` in Phase 3b!
pub trait QueryReadRecorder {
    /// Returns `true` for no-op recorders so untracked one-shot queries can skip large replay loops.
    fn is_noop(&self) -> bool {
        false
    }
    fn record_point_entity(&mut self, _key: EntityKey, _fields: &FieldMask) {}
    /// Records a point-entity read covering ALL current and future fields (e.g. `Rows { fields: None }`).
    fn record_point_entity_all_fields(&mut self, _key: EntityKey) {}
    fn record_indexed_eq(&mut self, _index_id: IndexId, _value_hash: u64) {}
    fn record_edge_adj(&mut self, _entity: EntityKey, _rel_kinds: &[RelKindId], _dir: EdgeDir) {}
    /// Records a read of which entities of the type exist and are live. It covers no field or edge:
    /// every value read during the scan must be recorded on its own entity.
    fn record_type_scan(&mut self, _type_id: TypeId) {}
    /// [`record_type_scan`](Self::record_type_scan) for every type.
    fn record_all_entities(&mut self) {}
    fn record_subdb_range(&mut self, _index_id: IndexId, _low: &[u8], _high: &[u8]) {}
    /// Records an exact Top-K boundary watermark for unfiltered live `OrderSlice(Source(Type), Field { locale: None }, after: None, limit: Some(K))`
    /// when execution returned a full `K`-row window whose worst (boundary) element is `(boundary_val, boundary_key)`.
    fn record_topk_watermark(
        &mut self,
        _type_id: TypeId,
        _field_id: FieldId,
        _dir: OrderDir,
        _boundary_val: &CanonicalValue,
        _boundary_key: EntityKey,
    ) {
    }
}

/// No-op read recorder used for untracked one-shot queries.
#[derive(Debug, Default)]
pub struct NoopReadRecorder;
impl QueryReadRecorder for NoopReadRecorder {
    fn is_noop(&self) -> bool {
        true
    }
}

/// Single UTF-16 code-unit highlight span `(element_index, utf16_start, utf16_end)`.
pub type HighlightSpan = (u32, usize, usize);
/// Per-field UTF-16 search highlight spans map.
pub type SearchHighlights = BTreeMap<String, Vec<HighlightSpan>>;

/// Single scored hit returned by `TerminalSpec::Hits` (optionally carrying a projected row and lazy UTF-16 highlights).
#[derive(Debug, Clone, PartialEq)]
pub struct HitOutput {
    pub key: EntityKey,
    pub score: f64,
    pub row: Option<ProjectedRow>,
    pub highlights: Option<SearchHighlights>,
}

/// Typed result produced by executing a `LogicalPlan`.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
    Ids(Vec<EntityKey>),
    Rows(Vec<ProjectedRow>),
    Hits(Vec<HitOutput>),
    Count(u64),
    Exists(bool),
    Sum(f64),
    MinMax { min: Option<CanonicalValue>, max: Option<CanonicalValue> },
    GroupCounts(Vec<(CanonicalValue, u64)>),
    Groups(Vec<(CanonicalValue, Vec<EntityKey>)>),
    Degrees(Vec<(EntityKey, u64)>),
    GraphGroups(Vec<Vec<EntityKey>>),
    GraphTopo(TopoResult),
    GraphPpr(PprResult),
}

/// Projected row returned by `TerminalSpec::Rows`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedRow {
    pub key: EntityKey,
    pub id: String,
    pub type_id: TypeId,
    pub trashed: bool,
    pub fields: BTreeMap<FieldId, CanonicalValue>,
    pub extra: BTreeMap<String, CanonicalValue>,
}

/// Complete execution output carrying both the typed `QueryResult` and `ExplainPlan`.
#[derive(Debug, Clone)]
pub struct QueryOutput {
    pub result: QueryResult,
    pub explain: ExplainPlan,
    pub next_cursor: Option<Cursor>,
    /// Allowance left for the caller to encode the continuation (if any).
    pub remaining_heap_bytes: usize,
    /// External IDs retained from index postings or rows so materializing
    /// `Ids`, `Hits` and cursors can reuse them without another lookup.
    pub resolved_ext_ids: FxHashMap<EntityKey, String>,
}

/// Top-level query engine holding the shape-normalized internal LRU plan cache, collator cache,
/// snapshot metadata cache, and epoch-keyed immutable `CsrGraph` cache.
#[derive(Default)]
pub struct QueryEngine {
    plan_cache: PlanCache,
    collators: CollatorCache,
    csr_cache: CsrCache,
    meta_cache: SyncRwLock<Option<Arc<SnapshotMetaCache>>>,
}

impl QueryEngine {
    pub fn new(plan_cache_capacity: usize) -> Self {
        Self {
            plan_cache: PlanCache::new(plan_cache_capacity),
            collators: CollatorCache::default(),
            csr_cache: CsrCache::default(),
            meta_cache: SyncRwLock::new(None),
        }
    }

    pub fn cache_stats(&self) -> PlanCacheStats {
        self.plan_cache.stats()
    }

    pub fn clear_cache(&self) {
        self.plan_cache.clear();
        self.csr_cache.clear();
        *self.meta_cache.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn snapshot_meta_for<R: KvRead>(
        &self,
        scope: Option<LockScopeId>,
        txn: &R,
        dbs: &SystemDbs,
        schema: &CompiledSchema,
    ) -> Result<Option<Arc<SnapshotMetaCache>>> {
        let Some(scope) = scope else {
            return Ok(None);
        };
        if !txn.is_read_only() || txn.tracks_reads() {
            return Ok(None);
        }
        let txnid = txn.txnid();
        if txnid == 0 {
            return Ok(None);
        }
        {
            let guard = self.meta_cache.read().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = guard.as_ref()
                && cached.matches(scope, txnid, schema.epoch)
            {
                return Ok(Some(Arc::clone(cached)));
            }
        }
        let maint_seq = read_maint_seq(txn, dbs)?;
        let fresh = Arc::new(SnapshotMetaCache::new(scope, txnid, schema.epoch, maint_seq));
        *self.meta_cache.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&fresh));
        Ok(Some(fresh))
    }

    /// Executes `plan` on a fresh MVCC snapshot pinned to its matching `CompiledSchema`.
    pub fn execute<S: KvStore, C: Clock>(
        &self,
        engine: &Engine<S, C>,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
    ) -> Result<QueryOutput> {
        let mut noop = NoopReadRecorder;
        self.execute_tracked(engine, plan, budgets, &mut noop)
    }

    /// Executes `plan` on a fresh MVCC snapshot under an explicit [`ExecMode`].
    pub fn execute_with_mode<S: KvStore, C: Clock>(
        &self,
        engine: &Engine<S, C>,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
        mode: ExecMode,
    ) -> Result<QueryOutput> {
        let mut noop = NoopReadRecorder;
        engine.with_read_pinned(|txn, schema| {
            self.execute_in_txn_with_mode(engine, txn, schema, plan, budgets, &mut noop, mode)
        })
    }

    /// Executes `plan` while recording fine-grained read dependencies into `recorder` (Phase 3b seam!).
    pub fn execute_tracked<S: KvStore, C: Clock>(
        &self,
        engine: &Engine<S, C>,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
        recorder: &mut dyn QueryReadRecorder,
    ) -> Result<QueryOutput> {
        engine.with_read_pinned(|txn, schema| self.execute_in_txn(engine, txn, schema, plan, budgets, recorder))
    }

    /// Executes `plan` inside an already-open MVCC `RoTxn` or active write txn (RYOW).
    pub fn execute_in_txn<S: KvStore, C: Clock, R: KvRead>(
        &self,
        engine: &Engine<S, C>,
        txn: &R,
        schema: &CompiledSchema,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
        recorder: &mut dyn QueryReadRecorder,
    ) -> Result<QueryOutput> {
        self.execute_in_txn_with_mode(engine, txn, schema, plan, budgets, recorder, ExecMode::Optimized)
    }

    /// Executes `plan` inside an already-open MVCC `RoTxn` or active write txn under an explicit [`ExecMode`].
    #[allow(clippy::too_many_arguments)]
    pub fn execute_in_txn_with_mode<S: KvStore, C: Clock, R: KvRead>(
        &self,
        engine: &Engine<S, C>,
        txn: &R,
        schema: &CompiledSchema,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
        recorder: &mut dyn QueryReadRecorder,
        mode: ExecMode,
    ) -> Result<QueryOutput> {
        self.execute_with_dbs_scoped(
            Some(engine.store_lock_scope_id()),
            txn,
            engine.dbs(),
            schema,
            plan,
            budgets,
            recorder,
            mode,
        )
    }

    /// Executes `plan` directly against any [`KvRead`] transaction and [`SystemDbs`] handle set
    /// (e.g., `HardwoodSnapTxn` or `HardwoodWriteTxn`) without requiring an LMDB `Engine`.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_with_dbs<R: KvRead>(
        &self,
        txn: &R,
        dbs: SystemDbs,
        schema: &CompiledSchema,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
        recorder: &mut dyn QueryReadRecorder,
        mode: ExecMode,
    ) -> Result<QueryOutput> {
        self.execute_with_dbs_scoped(None, txn, dbs, schema, plan, budgets, recorder, mode)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn execute_with_dbs_scoped<R: KvRead>(
        &self,
        scope: Option<LockScopeId>,
        txn: &R,
        dbs: SystemDbs,
        schema: &CompiledSchema,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
        recorder: &mut dyn QueryReadRecorder,
        mode: ExecMode,
    ) -> Result<QueryOutput> {
        let mut heap_used = 0;
        charge_plan_cursors(&plan.root, &mut ScanBudget::new(&mut heap_used, budgets.max_heap_bytes, budgets.cancel))?;
        let meta_arc = self.snapshot_meta_for(scope, txn, &dbs, schema)?;
        let meta_ref = meta_arc.as_deref();
        let force_unoptimized = mode == ExecMode::ForceUnoptimizedScan;
        let bound =
            if force_unoptimized { None } else { bind_single_ref_form(txn, &dbs, meta_ref, schema, plan, recorder)? };
        let plan = bound.as_ref().unwrap_or(plan);
        let (strategy_opt, explain) = if force_unoptimized {
            (None, ExplainPlan { access_path: "ForceUnoptimizedScan".into(), ..Default::default() })
        } else {
            let plan_cache = scope.map(|_| &self.plan_cache);
            let (strategy, cache_hit) =
                optimize_plan_with_meta(scope, txn, &dbs, meta_ref, schema, &self.collators, plan, plan_cache)?;
            let mut explain = ExplainPlan {
                access_path: strategy.access_label.clone(),
                count_pushdown: strategy.use_count_pushdown,
                plan_cache_hit: cache_hit,
                ..Default::default()
            };
            if let Some(id) = strategy.chosen_index
                && let Some(def) = schema.index_by_id(id)
            {
                explain.chosen_indexes.push(def.name.clone());
            }
            if let Some(id) = strategy.use_trigram_index
                && let Some(def) = schema.index_by_id(id)
            {
                explain.chosen_indexes.push(def.name.clone());
            }
            // Note: `explain.order_pushdown` is populated from the bound runtime `BoundOrderPlan`
            // (or `try_covering_rows`) so aux-spillover / stamp fallbacks never leave a stale index name.
            (Some(strategy), explain)
        };

        let mut regex_cache = FxHashMap::default();
        precompile_plan_regexes(&plan.root, &mut regex_cache)?;

        let mut ctx = ExecCtx {
            scope,
            txn,
            schema,
            dbs,
            collators: &self.collators,
            csr_cache: scope.filter(|_| !txn.tracks_reads()).map(|_| &self.csr_cache),
            meta_cache: meta_ref,
            cached_strategy: strategy_opt.as_deref(),
            order_plan_consumed: false,
            budgets,
            recorder,
            explain,
            heap_used,
            raw_row_cache: FxHashMap::default(),
            visibility_cache: FxHashMap::default(),
            resolved_ext_ids: FxHashMap::default(),
            collect_ext_ids: plan_benefits_from_ext_ids(&plan.root),
            cache_raw_rows: plan_benefits_from_raw_cache(&plan.root),
            regex_cache,
            force_unoptimized,
            last_page_ordinal: 0,
            last_emitted_pair: None,
            last_cursor_field_value: None,
        };
        ctx.check_cancel()?;

        // Fast path: O(log N) exact Count pushdown without reading a single row!
        // Defense in depth: verify `Source(Type { include_trashed: false })`, exact index `(type_id, [field])`
        // binding, AND `!is_cut`.
        if let Some(strategy) = &strategy_opt
            && strategy.use_count_pushdown
            && let LogicalNode::Terminal { input, terminal: TerminalSpec::Count } = &plan.root
            && let LogicalNode::Filter { input: src, expr } = input.as_ref()
            && let Some((field, val)) = (match expr {
                FilterExpr::Eq(f, v) => Some((*f, v)),
                FilterExpr::IsNull(f) => Some((*f, &CanonicalValue::Null)),
                _ => None,
            })
            && let LogicalNode::Source(SourceSpec::Type { type_id, include_trashed: false }) = src.as_ref()
            && terminal::value_has_only_finite_floats(val)
            && !value::encode_compound_values(&[val]).is_cut
            && let Some(idx_id) = strategy.chosen_index
            && let Some(def) = schema.index_by_id(idx_id)
            && def.type_id == *type_id
            && matches!(&def.kind, IndexKind::Value { fields, .. } if fields.as_slice() == [field])
            && let Some(db) = ctx.open_index_ro(idx_id)?
        {
            let h = hash_canonical_value(val);
            ctx.recorder.record_indexed_eq(idx_id, h);
            let cnt = value::count_eq(ctx.txn, db, &[val])?;
            ctx.explain.rows_returned = 1;
            return Ok(QueryOutput {
                remaining_heap_bytes: ctx.remaining_heap(),
                result: QueryResult::Count(cnt),
                explain: ctx.explain,
                next_cursor: None,
                resolved_ext_ids: FxHashMap::default(),
            });
        }

        // Fast path: O(log N) exact Type count via `TAG_TYPE_LIVE` / `TAG_TYPE_TRASHED` `count_in`
        // (0 entity_gets, 0 scans, 1 count_in for live or 2 count_in for include_trashed).
        // Gated on `!ctx.force_unoptimized` so differential oracles (`ForceUnoptimizedScan`) always
        // exercise the independent streaming scan path.
        if !ctx.force_unoptimized
            && let LogicalNode::Terminal { input, terminal: TerminalSpec::Count } = &plan.root
        {
            match input.as_ref() {
                LogicalNode::Source(SourceSpec::Type { type_id, include_trashed }) => {
                    if let Some(cnt) = count_type_keys(ctx.txn, &ctx.dbs, *type_id, *include_trashed)? {
                        ctx.recorder.record_type_scan(*type_id);
                        ctx.explain.count_pushdown = true;
                        ctx.explain.rows_returned = 1;
                        return Ok(QueryOutput {
                            remaining_heap_bytes: ctx.remaining_heap(),
                            result: QueryResult::Count(cnt),
                            explain: ctx.explain,
                            next_cursor: None,
                            resolved_ext_ids: FxHashMap::default(),
                        });
                    }
                }
                LogicalNode::Source(SourceSpec::Types { type_ids, include_trashed }) => {
                    let mut uniq_types: Vec<TypeId> = type_ids.clone();
                    uniq_types.sort_unstable();
                    uniq_types.dedup();
                    if !uniq_types.is_empty() {
                        let mut total = 0u64;
                        let mut all_counted = true;
                        for &tid in &uniq_types {
                            ctx.check_cancel()?;
                            match count_type_keys(ctx.txn, &ctx.dbs, tid, *include_trashed)? {
                                Some(c) => total = total.saturating_add(c),
                                None => {
                                    all_counted = false;
                                    break;
                                }
                            }
                        }
                        if all_counted {
                            for &tid in &uniq_types {
                                ctx.recorder.record_type_scan(tid);
                            }
                            ctx.explain.count_pushdown = true;
                            ctx.explain.rows_returned = 1;
                            return Ok(QueryOutput {
                                remaining_heap_bytes: ctx.remaining_heap(),
                                result: QueryResult::Count(total),
                                explain: ctx.explain,
                                next_cursor: None,
                                resolved_ext_ids: FxHashMap::default(),
                            });
                        }
                    }
                }
                LogicalNode::Source(SourceSpec::AllEntities { .. } | SourceSpec::LiteralKeys(_))
                | LogicalNode::Filter { .. }
                | LogicalNode::Score { .. }
                | LogicalNode::Traverse { .. }
                | LogicalNode::Distinct { .. }
                | LogicalNode::OrderSlice { .. }
                | LogicalNode::GraphAnalyze { .. }
                | LogicalNode::Terminal { .. } => {}
            }
        }

        let result = eval_root(&mut ctx, &plan.root)?;
        let next_cursor = compute_next_cursor(&mut ctx, &plan.root)?;
        Ok(QueryOutput {
            remaining_heap_bytes: ctx.remaining_heap(),
            result,
            explain: ctx.explain,
            next_cursor,
            resolved_ext_ids: ctx.resolved_ext_ids,
        })
    }
}

fn compute_next_cursor<R: KvRead>(ctx: &mut ExecCtx<'_, R>, root: &LogicalNode) -> Result<Option<Cursor>> {
    let order_node = match root {
        LogicalNode::Terminal {
            input,
            terminal: TerminalSpec::Ids | TerminalSpec::Rows { .. } | TerminalSpec::Hits { .. },
        } => input.as_ref(),
        other => other,
    };
    let LogicalNode::OrderSlice { input, order, limit: Some(lim), after } = order_node else {
        return Ok(None);
    };
    if *lim == 0 {
        return Ok(None);
    }
    let Some((last_key, last_score)) = ctx.last_emitted_pair else {
        return Ok(None);
    };
    let boundary = match order {
        // Equal keys can appear at unrelated positions in a literal list.
        // Advance by the number emitted, including a short final page.
        OrderSpec::Input => {
            let skipped = match after {
                Some(Cursor::Offset(n)) => *n,
                _ => 0,
            };
            return Ok(Some(Cursor::Offset(skipped + ctx.explain.rows_returned)));
        }
        OrderSpec::EntityKey(_) => Cursor::EntityKey(last_key),
        OrderSpec::ExternalId(_) => {
            let id = ctx.read_external_id(last_key)?;
            ctx.charge_heap(id.len())?;
            Cursor::Field { value: CanonicalValue::String(id), key: last_key }
        }
        OrderSpec::Score(_) if !last_score.is_finite() => return Ok(None),
        OrderSpec::Score(_) => Cursor::Score { score: last_score, key: last_key },
        OrderSpec::Field { field, .. } => {
            let val = match ctx.last_cursor_field_value.take() {
                Some((k, f, v)) if k == last_key && f == *field => v,
                _ => {
                    let value = ctx.read_field(last_key, *field)?.flatten().unwrap_or(CanonicalValue::Null);
                    ctx.charge_heap(value_payload_bytes(&value))?;
                    value
                }
            };
            Cursor::Field { value: val, key: last_key }
        }
    };
    // Only the boundary key can straddle a page. Avoid a set of every ID in
    // the input and retain ordinary keysets when the boundary is unique.
    if ctx.last_page_ordinal > 0
        && let Some(keys) = order_slice::literal_input(input)
        && keys.iter().filter(|&&key| key == last_key).nth(1).is_some()
    {
        ctx.charge_heap(size_of::<Cursor>())?;
        return Ok(Some(Cursor::Occurrence { boundary: Box::new(boundary), ordinal: ctx.last_page_ordinal }));
    }
    Ok(Some(boundary))
}

// ---------------------------------------------------------------------------
// Recursive plan evaluator (streaming 256-key batches with demand clamping)
// ---------------------------------------------------------------------------

fn eval_root<R: KvRead>(ctx: &mut ExecCtx<'_, R>, node: &LogicalNode) -> Result<QueryResult> {
    match node {
        LogicalNode::GraphAnalyze { input, spec } => eval_graph_analyze(ctx, input, spec),
        LogicalNode::Terminal { input, terminal } => {
            // If input is GraphAnalyze directly under Terminal, let GraphAnalyze produce its structured result
            // unless terminal is Ids/Count/Exists/Hits!
            if let LogicalNode::GraphAnalyze { input: g_in, spec } = input.as_ref() {
                let gres = eval_graph_analyze(ctx, g_in, spec)?;
                return project_graph_terminal(ctx, gres, terminal);
            }
            eval_terminal(ctx, input, terminal)
        }
        other => {
            let stream = eval_stream(ctx, other, None)?;
            let pairs = collect_all_pairs(ctx, stream, BATCH_SIZE as u16)?;
            ctx.last_emitted_pair = pairs.last().copied();
            let keys: Vec<EntityKey> = pairs.into_iter().map(|(k, _)| k).collect();
            ctx.explain.rows_returned = keys.len() as u64;
            Ok(QueryResult::Ids(keys))
        }
    }
}
