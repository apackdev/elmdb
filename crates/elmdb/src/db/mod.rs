//! Unified clean-room elmdb v2 `Database` facade composing:
//! `elmdb-hardwood` + `elmdb-os` + `elmdb-engine` + `elmdb-projections` + `elmdb-vec` + `elmdb-query` + `elmdb-invalidation`.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64 as StdAtomicU64;
use std::time::Duration;

use rustc_hash::{FxHashMap, FxHashSet};

use elmdb_engine::{
    BatchOutcome, BeforeCommitHook, CompiledSchema, DB_FORMAT_MAGIC, DB_FORMAT_VERSION, Engine, EntityKey,
    HookRoundSnapshot, IndexId, IndexKind, MAX_HOOK_ROUNDS, RawSchema, RelKey, StoredEdge, StoredRow, TxnCtx, TypeMask,
    check_primary_integrity, count_type_keys, get_counter_in_txn, list_counters_in_txn, lookup_ext_id_in_txn,
    read_commit_seq, read_maint_seq, read_relations_in_filtered_in_txn, read_relations_in_in_txn,
    read_relations_out_filtered_in_txn, read_relations_out_in_txn, read_single_field, read_stored_row,
    row::decode_row_header_ref, scan_type_keys,
};
use elmdb_hardwood::{
    ChangedEntities, ChangedPosition, CursorAdvanceSpec, Durability, DurabilityCallback, ExternalChangeListener,
    FeedDeltaEntry, HardwoodActorWriteTxn, HardwoodDirectReadTxn, HardwoodError, HardwoodKvStore, Ranges, Seq,
    StoredCursorValue, TREE_META, js_safe_to_seq, seq_to_js_safe, seq_to_u64, u64_to_seq,
};
use elmdb_invalidation::{
    LiveQueryHub, MAX_BACKWARD_CLOCK_STEP_MS, NextDue, TickResult, WatchId, WatchPolicy, clamp_watch_now_ms,
};
use elmdb_projections::{BuildPolicy, IndexStatus as ProjIndexStatus, ProjectionRegistry, rank};
use elmdb_query::{EdgeDir, ExecBudgets, LogicalPlan, QueryEngine, QueryOutput};
use elmdb_storage::locks::sync::{AtomicU64, Mutex, Ordering};
use elmdb_storage::{DbFlags, KvCursor, KvRead, KvStore, KvWrite, StorageError, SystemClock};
use elmdb_vec::{
    DEFAULT_DRAIN_BATCH, PENDING_BACKPRESSURE_THRESHOLD, VectorProjection, drain_pending_batch_with_receipt,
    read_entity_embeddings, vector_health_in_txn,
};
use elmdb_wire::{CanonicalValue, ElmdbError, EntityTarget, ErrorCode, Result, WireOp, decode_batch};

use crate::lifecycle::{DbLifecycle, LifecycleGuard};
use crate::protocol::{
    BatchResult, CanonicalQueryAnswer, CanonicalQuerySpec, CanonicalRelationRow, CanonicalRow, CheckReport,
    DatabaseStats, IndexStatus, OpenReport, QueryAnswer, QuerySource, QuerySpec, RelationRow, RestoredReport, Row,
    Schema, SchemaChange, compile_query_spec_canonical, materialize_query_answer, materialize_query_answer_canonical,
};

mod maintenance;
mod open;
mod queries;
mod read_view;
mod replace;
mod txn;
mod watches;
pub use self::watches::CursorReceipt;

#[cfg(test)]
mod transaction_boundaries;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

pub use self::read_view::ReadView;
use self::read_view::*;
use self::txn::*;
pub use self::txn::{HostBeforeCommitFn, HostEdgeDelta, HostEntityDelta, HostHookDelta, ScopedTransactReceipt};

type EngineHandle = Engine<HardwoodKvStore, SystemClock>;

use elmdb_hardwood::backup::BACKUP_MARKER;

static NEXT_STAGING_NONCE: StdAtomicU64 = StdAtomicU64::new(1);
static NEXT_DB_ID: StdAtomicU64 = StdAtomicU64::new(1);
/// High bit tag distinguishing host `beforeCommit` hook IDs from engine Rust hook IDs.
/// Kept at bit 48 so every hook ID stays exact within IEEE-754 JS safe integers (`< 2^53`).
const HOST_HOOK_ID_FLAG: u64 = 1u64 << 48;

/// Options controlling `Database::transact_scoped` / `Database::transact_scoped_receipt`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactOptions {
    /// Whether `beforeCommit` hooks fire on the outermost commit (default `true`).
    /// Pass `false` for projection catch-up chunks that must bypass hooks.
    pub run_before_commit: bool,
    /// When `true`, ensures the committed transaction is synced durably before returning (default `false`).
    pub wait_durable: bool,
    /// Optional commit sequence that must still be held in database history under the writer lock
    /// before the callback executes (default `None`). If recovery lost the commit, the transaction
    /// aborts before running the callback with [`ErrorCode::DurabilityLost`].
    pub holds: Option<u64>,
}

impl Default for TransactOptions {
    fn default() -> Self {
        Self { run_before_commit: true, wait_durable: false, holds: None }
    }
}

struct ActiveTxnSlot {
    canonical_dir: PathBuf,
    ctx: Option<TxnCtx<'static, HardwoodKvStore, SystemClock>>,
    phase: elmdb_engine::UnitPhase,
    cursors_touched: bool,
    cursor_receipts: Vec<(u64, u64)>,
    cursor_reads: watches::CursorReads,
}

elmdb_storage::locks::sync::thread_local! {
    static ACTIVE_TXNS: RefCell<FxHashMap<u64, ActiveTxnSlot>> = RefCell::new(FxHashMap::default());
    static ACTIVE_READ_SCOPES: RefCell<FxHashMap<u64, usize>> = RefCell::new(FxHashMap::default());
}

#[inline]
fn try_with_active_txns<R>(f: impl FnOnce(&RefCell<FxHashMap<u64, ActiveTxnSlot>>) -> R) -> Option<R> {
    #[cfg(not(any(loom, shuttle)))]
    return ACTIVE_TXNS.try_with(f).ok();
    #[cfg(any(loom, shuttle))]
    Some(ACTIVE_TXNS.with(f))
}

const MAX_SNAPSHOT_EXPIRED_RETRIES: usize = 3;

#[inline]
fn retry_on_snapshot_expired<R>(mut f: impl FnMut() -> Result<R>) -> Result<R> {
    let mut attempt = 0usize;
    loop {
        match f() {
            Err(err) if err.code == ErrorCode::SnapshotExpired && attempt < MAX_SNAPSHOT_EXPIRED_RETRIES => {
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// Options for opening a `Database`.
#[derive(Debug, Clone)]
pub struct OpenOptions {
    pub read_only: bool,
    pub build_policy: BuildPolicy,
    pub watch_turn_slice_ms: u64,
    /// Test-only journal segment retention cap forwarded to `hardwood::Options::feed_cap_segments`
    /// (`api-decisions.md` §5, §14). Never exposed on the production admin surface.
    pub unsafe_test_feed_cap_segments: Option<u64>,
    /// Test-only no-sync mode forwarded to `hardwood::Options::test_no_sync` (`api-decisions.md` §6).
    /// Stamps a dedicated `hardtest` magic header so test-no-sync databases can never be opened
    /// without this option (nor vice versa).
    pub unsafe_test_no_sync: bool,
    /// Optional explicit owner-thread ID for zero-hop direct reads (used by `Database.openAsync`
    /// when opening on a libuv worker thread while reads run on the JS event-loop thread).
    #[doc(hidden)]
    pub owner_thread: Option<std::thread::ThreadId>,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            read_only: false,
            build_policy: BuildPolicy::DeferredWatermark,
            watch_turn_slice_ms: elmdb_invalidation::DEFAULT_TURN_SLICE_MS,
            unsafe_test_feed_cap_segments: None,
            unsafe_test_no_sync: false,
            owner_thread: None,
        }
    }
}

/// Controls what target directories `backup_into` is permitted to overwrite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupInto {
    /// Only into a non-existent or empty directory.
    New,
    /// Into a non-existent, empty, or previously created elmdb backup directory (`.elmdb-backup`).
    Backups,
}

/// Primary entity or relation record yielded sequentially by [`Database::visit_primary`].
#[derive(Debug, Clone)]
pub enum PrimaryRecord {
    Entity(StoredRow),
    Relation(StoredEdge),
}

/// Outcome of a single-crossing [`Database::drain_due_watch`] call.
#[derive(Debug)]
pub enum DrainDueWatch {
    /// Another owner also holds watches on this `Database` handle; caller must use owner-filtered drain.
    NeedsOwnerFilter,
    /// No watch is currently due; reports next wake delay and settled status.
    Idle { next_wake_delay_ms: Option<u64>, settled: bool },
    /// Claimed and executed one due watch using its stored [`CanonicalQuerySpec`].
    Ran { watch_id: WatchId, answer: CanonicalQueryAnswer, changed: bool, cost_ms: u64 },
    /// Claimed watch failed during execution; caller applies per-watch error/backoff policy.
    WatchError { watch_id: WatchId, error: ElmdbError },
}

/// Tracked read-set state for a closure-based `watch(read, heard)` subscription.
struct TrackedWatchEntry {
    observed_head: bool,
    last_seq: Seq,
    ranges: Option<Arc<Ranges>>,
}

/// Stored compiled watch spec + last measured run cost for single-crossing `drain_due_watch`.
struct StoredWatchSpec {
    spec: Arc<CanonicalQuerySpec>,
    last_cost_ms: u64,
}

/// Unified embedded elmdb v3 database handle (thread-safe, MVCC lock-free reads, serialized writes).
///
/// Holding `engine` inside `DbLifecycle<EngineHandle>` with a `SeqCst` handshake + `Condvar` drain
/// guarantees `close()` / `close_at_exit()` drops `HardwoodKvStore` deterministically once active
/// operations drain.
pub struct Database {
    id: u64,
    lifecycle: Arc<DbLifecycle<EngineHandle>>,
    store: HardwoodKvStore,
    registry: Arc<ProjectionRegistry<HardwoodKvStore>>,
    query_engine: QueryEngine,
    hub: LiveQueryHub,
    last_watch_now_ms: AtomicU64,
    host_hooks: Mutex<Vec<RegisteredHostHook>>,
    next_host_hook_id: AtomicU64,
    tracked_watches: Mutex<FxHashMap<u64, TrackedWatchEntry>>,
    watch_specs: Mutex<FxHashMap<WatchId, StoredWatchSpec>>,
    dir: PathBuf,
    canonical_dir: PathBuf,
    read_only: bool,
    open_report: OpenReport,
}

impl Drop for Database {
    fn drop(&mut self) {
        if !self.lifecycle.closed.load(Ordering::SeqCst) {
            let _ = self.close_at_exit(Duration::from_secs(1));
        }
    }
}

type OpGuard<'a> = LifecycleGuard<'a, EngineHandle>;

struct DirCleanupGuard(Option<PathBuf>);
impl DirCleanupGuard {
    fn disarm(&mut self) {
        self.0 = None;
    }
}
impl Drop for DirCleanupGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = fs::remove_dir_all(path);
        }
    }
}

impl Database {
    /// Returns `true` if the current thread is inside an active `transact()` or `beforeCommit` unit on this handle.
    pub fn in_unit(&self) -> bool {
        self.has_active_txn()
    }

    /// Returns the newest committed `hardwood::Seq` (JS-safe `u64`) in O(1).
    pub fn last_commit(&self) -> Result<u64> {
        let _eng = self.enter_op()?;
        if self.has_active_txn() {
            return ACTIVE_TXNS.with(|m| {
                let map = m.borrow();
                let slot = map
                    .get(&self.id)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "expected active transaction"))?;
                Ok(slot.phase.reads_from())
            });
        }
        self.forbid_same_path_other_handle_read("lastCommit")?;
        let seq = self.store.committed().map_err(|e| ElmdbError::from(StorageError::from(e)))?;
        seq_to_js_safe(seq).map_err(|e| ElmdbError::from(StorageError::from(e)))
    }

    /// Returns the pending monotonic commit sequence number if currently inside `transact()` or `beforeCommit`,
    /// or `None` outside an active write transaction.
    pub fn pending_commit_seq(&self) -> Option<u64> {
        try_with_active_txns(|m| {
            m.try_borrow().ok().and_then(|map| map.get(&self.id).and_then(|slot| slot.phase.pending_commit_seq()))
        })
        .flatten()
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Queries durability state of `seq` (`Durability::{Durable, NotYet, Lost}`) strictly read-only
    /// without syncing or recovering a poisoned session (`apack-state#187` §4).
    pub fn durable(&self, seq: u64) -> Result<Durability> {
        let _eng = self.enter_op()?;
        self.forbid_inside_txn("durable")?;
        let s = js_safe_to_seq(seq).map_err(|e| ElmdbError::from(StorageError::from(e)))?;
        self.store.durable(s).map_err(|e| ElmdbError::from(StorageError::from(e)))
    }

    /// Enqueues an off-thread durability wait on this database's lazy coalescing durability worker
    /// (`apack-state#187` §4). Never blocks the calling thread on a sync.
    pub fn wait_durable_async(&self, seq: u64, on_settled: DurabilityCallback) {
        if self.lifecycle.closed.load(Ordering::SeqCst) {
            on_settled(Err(HardwoodError::Closed));
            return;
        }
        let s = match js_safe_to_seq(seq) {
            Ok(s) => s,
            Err(err) => {
                on_settled(Err(err));
                return;
            }
        };
        self.store.wait_durable_async(s, on_settled);
    }

    /// Total number of sync rounds (`wait_durable` calls) issued by this database's lazy durability
    /// worker so far (lock-free, zero actor hops).
    #[must_use]
    pub fn durability_worker_sync_count(&self) -> u64 {
        self.store.durability_worker_sync_count()
    }

    pub fn open_report(&self) -> &OpenReport {
        &self.open_report
    }

    pub fn registry(&self) -> &Arc<ProjectionRegistry<HardwoodKvStore>> {
        &self.registry
    }

    pub fn hub(&self) -> &LiveQueryHub {
        &self.hub
    }

    fn fresh_schema(&self, eng: &EngineHandle) -> Result<Arc<CompiledSchema>> {
        retry_on_snapshot_expired(|| eng.with_read_pinned(|_ro, schema| Ok(Arc::clone(schema))))
    }
}

pub(crate) struct DumpSnapshot {
    pub schema: Arc<CompiledSchema>,
    pub rows: Vec<(StoredRow, BTreeMap<String, CanonicalValue>)>,
    pub edges: Vec<StoredEdge>,
    pub embeddings: Vec<(String, String, Vec<Vec<f32>>)>,
    pub counters: BTreeMap<String, u64>,
    pub cursors: Vec<(String, u32, bool)>,
    pub next_entity_key: u64,
    pub next_rel_key: u64,
    pub auto_id_hwms: BTreeMap<String, u64>,
}

fn resolve_unique_index_id(schema: &CompiledSchema, name: &str) -> Result<IndexId> {
    // Check exact unqualified matches first so dotted index names (e.g. `v1.emb`) resolve cleanly.
    let exact: Vec<_> = schema.indexes.iter().filter(|i| i.name == name).collect();
    match exact.as_slice() {
        [one] => return Ok(one.id),
        [] => {}
        _ => {
            let qualified: Vec<String> = exact
                .iter()
                .map(|i| {
                    let tn = schema.type_by_id(i.type_id).map_or("?", |t| t.name.as_str());
                    format!("{tn}.{}", i.name)
                })
                .collect();
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                format!(
                    "ambiguous index name '{name}' matches multiple types ({}); qualify as 'TypeName.{name}'",
                    qualified.join(", ")
                ),
            ));
        }
    }
    if let Some((type_name, idx_name)) = name.split_once('.') {
        let tdef = schema
            .type_by_name_any(type_name)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")))?;
        return schema
            .indexes
            .iter()
            .find(|i| i.type_id == tdef.id && i.name == idx_name)
            .map(|i| i.id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index '{name}'")));
    }
    Err(ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index '{name}'")))
}

type PreResolvedSourceIds<'s> = (FxHashMap<&'s str, Option<EntityKey>>, FxHashMap<EntityKey, String>);

/// Batch-resolves `QuerySource::Ids { ids }` (`ids.len() > 1`) in one sorted `get_many_with` pass
/// over `dbs.ext_id`, returning `(id_to_key, key_to_ext_id)` so compilation does 1 sorted batch read
/// and `Of.ids([...]).ids()` needs 0 primary-row header reads at materialization.
fn pre_resolve_source_ids_in_txn<'s, R: KvRead>(
    ro: &R,
    dbs: &elmdb_engine::SystemDbs,
    source: &'s QuerySource,
) -> Result<Option<PreResolvedSourceIds<'s>>> {
    let QuerySource::Ids { ids } = source else {
        return Ok(None);
    };
    if ids.len() <= 1 {
        return Ok(None);
    }
    let mut sorted_ids: Vec<&'s str> = ids.iter().map(String::as_str).collect();
    sorted_ids.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    sorted_ids.dedup();
    let byte_keys: Vec<&[u8]> = sorted_ids.iter().map(|s| s.as_bytes()).collect();
    let mut id_to_key: FxHashMap<&'s str, Option<EntityKey>> =
        FxHashMap::with_capacity_and_hasher(sorted_ids.len(), Default::default());
    let mut key_to_ext_id: FxHashMap<EntityKey, String> =
        FxHashMap::with_capacity_and_hasher(sorted_ids.len(), Default::default());
    ro.get_many_with(dbs.ext_id, &byte_keys, |idx, opt_raw| -> Result<()> {
        let ext = sorted_ids[idx];
        let found = match opt_raw {
            Some(bytes) => {
                let arr: [u8; 8] =
                    bytes.try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt ext_id entry"))?;
                let ek = EntityKey(u64::from_le_bytes(arr));
                key_to_ext_id.insert(ek, ext.to_owned());
                Some(ek)
            }
            None => None,
        };
        id_to_key.insert(ext, found);
        Ok(())
    })?;
    Ok(Some((id_to_key, key_to_ext_id)))
}

fn push_unresolved_key(ek: EntityKey, resolved: &FxHashMap<EntityKey, String>, out: &mut Vec<EntityKey>) {
    if !resolved.contains_key(&ek) {
        out.push(ek);
    }
}

fn collect_value_entity_refs(v: &CanonicalValue, resolved: &FxHashMap<EntityKey, String>, out: &mut Vec<EntityKey>) {
    match v {
        CanonicalValue::EntityRef(k) => push_unresolved_key(EntityKey(*k), resolved, out),
        CanonicalValue::Array(xs) => {
            for x in xs {
                collect_value_entity_refs(x, resolved, out);
            }
        }
        CanonicalValue::Object(entries) => {
            for (_, val) in entries {
                collect_value_entity_refs(val, resolved, out);
            }
        }
        CanonicalValue::Null
        | CanonicalValue::Bool(_)
        | CanonicalValue::Int(_)
        | CanonicalValue::Float(_)
        | CanonicalValue::Timestamp { .. }
        | CanonicalValue::String(_)
        | CanonicalValue::DanglingRef(_)
        | CanonicalValue::Bytes(_) => {}
    }
}

fn collect_projected_row_refs(
    row: &elmdb_query::ProjectedRow,
    resolved: &FxHashMap<EntityKey, String>,
    out: &mut Vec<EntityKey>,
) {
    for v in row.fields.values() {
        collect_value_entity_refs(v, resolved, out);
    }
    for v in row.extra.values() {
        collect_value_entity_refs(v, resolved, out);
    }
}

pub(super) struct PrefetchedExtIds {
    from_plan: FxHashMap<EntityKey, String>,
    sorted: Vec<(EntityKey, Option<String>)>,
    take_once: bool,
}

impl PrefetchedExtIds {
    pub(super) fn resolve(&mut self, ek: EntityKey) -> Option<String> {
        if self.take_once {
            if let Some(s) = self.from_plan.remove(&ek) {
                return Some(s);
            }
            if let Ok(idx) = self.sorted.binary_search_by_key(&ek, |&(k, _)| k) {
                return self.sorted[idx].1.take();
            }
            None
        } else {
            if let Some(s) = self.from_plan.get(&ek) {
                return Some(s.clone());
            }
            if let Ok(idx) = self.sorted.binary_search_by_key(&ek, |&(k, _)| k) {
                return self.sorted[idx].1.clone();
            }
            None
        }
    }
}

/// Batch-resolves every `EntityKey` referenced in `result` not yet in `from_plan` via a single
/// sorted `get_many_with(dbs.entities, ...)` header read into a compact sorted `Vec` so
/// materialization neither allocates a duplicate `FxHashMap` nor performs single-key storage calls.
fn prefetch_unresolved_ext_ids_in_txn<R: KvRead>(
    ro: &R,
    dbs: &elmdb_engine::SystemDbs,
    result: &elmdb_query::QueryResult,
    mut from_plan: FxHashMap<EntityKey, String>,
    seed_ext_ids: Option<FxHashMap<EntityKey, String>>,
) -> Result<PrefetchedExtIds> {
    if let Some(seed_map) = seed_ext_ids {
        for (k, v) in seed_map {
            from_plan.entry(k).or_insert(v);
        }
    }
    let take_once = matches!(
        result,
        elmdb_query::QueryResult::GraphPpr(_)
            | elmdb_query::QueryResult::GraphTopo(_)
            | elmdb_query::QueryResult::GraphGroups(_)
    );
    let mut missing: Vec<EntityKey> = Vec::new();
    match result {
        elmdb_query::QueryResult::Ids(keys) => {
            for &k in keys {
                push_unresolved_key(k, &from_plan, &mut missing);
            }
        }
        elmdb_query::QueryResult::Rows(rows) => {
            for r in rows {
                collect_projected_row_refs(r, &from_plan, &mut missing);
            }
        }
        elmdb_query::QueryResult::Hits(hits) => {
            for h in hits {
                push_unresolved_key(h.key, &from_plan, &mut missing);
                if let Some(r) = &h.row {
                    collect_projected_row_refs(r, &from_plan, &mut missing);
                }
            }
        }
        elmdb_query::QueryResult::Count(_) | elmdb_query::QueryResult::Exists(_) | elmdb_query::QueryResult::Sum(_) => {
        }
        elmdb_query::QueryResult::MinMax { min, max } => {
            if let Some(v) = min {
                collect_value_entity_refs(v, &from_plan, &mut missing);
            }
            if let Some(v) = max {
                collect_value_entity_refs(v, &from_plan, &mut missing);
            }
        }
        elmdb_query::QueryResult::GroupCounts(gc) => {
            for (v, _) in gc {
                collect_value_entity_refs(v, &from_plan, &mut missing);
            }
        }
        elmdb_query::QueryResult::Groups(gs) => {
            for (v, ks) in gs {
                collect_value_entity_refs(v, &from_plan, &mut missing);
                for &k in ks {
                    push_unresolved_key(k, &from_plan, &mut missing);
                }
            }
        }
        elmdb_query::QueryResult::Degrees(ds) => {
            for &(k, _) in ds {
                push_unresolved_key(k, &from_plan, &mut missing);
            }
        }
        elmdb_query::QueryResult::GraphGroups(gs) => {
            for g in gs {
                for &k in g {
                    push_unresolved_key(k, &from_plan, &mut missing);
                }
            }
        }
        elmdb_query::QueryResult::GraphTopo(t) => {
            for &k in &t.order {
                push_unresolved_key(k, &from_plan, &mut missing);
            }
        }
        elmdb_query::QueryResult::GraphPpr(p) => {
            for &(k, _) in &p.scores {
                push_unresolved_key(k, &from_plan, &mut missing);
            }
        }
    }
    let mut sorted: Vec<(EntityKey, Option<String>)> = Vec::new();
    if !missing.is_empty() {
        missing.sort_unstable();
        missing.dedup();
        sorted.reserve_exact(missing.len());
        let ne_keys: Vec<[u8; 8]> = missing.iter().map(|ek| ek.to_ne_bytes()).collect();
        ro.get_many_with(dbs.entities, &ne_keys, |idx, opt_raw| -> Result<()> {
            if let Some(raw) = opt_raw {
                let ek = missing[idx];
                let (hdr, _) = decode_row_header_ref(raw)?;
                sorted.push((ek, Some(hdr.ext_id.to_owned())));
            }
            Ok(())
        })?;
    }
    Ok(PrefetchedExtIds { from_plan, sorted, take_once })
}

fn is_stale_index_race(eng: &EngineHandle, snap_epoch: u64, err: &ElmdbError) -> bool {
    err.code == ErrorCode::UnknownIndex && eng.schema().epoch != snap_epoch
}

fn ignore_stale_index_race<T>(eng: &EngineHandle, snap_epoch: u64, res: Result<T>) -> Result<Option<T>> {
    match res {
        Ok(v) => Ok(Some(v)),
        Err(e) if is_stale_index_race(eng, snap_epoch, &e) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Computes bounded adaptive HNSW drain batch size under pending backpressure.
#[inline]
fn adaptive_vec_drain_batch(pending_count: u64, max_entities: usize) -> usize {
    if pending_count > PENDING_BACKPRESSURE_THRESHOLD {
        max_entities.clamp(DEFAULT_DRAIN_BATCH, 256)
    } else {
        DEFAULT_DRAIN_BATCH
    }
}

fn rank_drain_budget(max_entities: usize) -> usize {
    max_entities.clamp(1, rank::FLUSH_PUSH_BUDGET)
}
