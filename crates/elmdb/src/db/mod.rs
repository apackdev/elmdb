//! The `Database` facade: opens a database and joins storage, engine, indexes, queries and live watches.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64 as StdAtomicU64;
use std::time::Duration;

use rustc_hash::{FxHashMap, FxHashSet};

use elmdb_engine::{
    BatchOutcome, BeforeCommitHook, CompiledSchema, DB_FORMAT_MAGIC, DB_FORMAT_VERSION, Engine, EntityKey, FieldId,
    HookRoundSnapshot, IndexDef, IndexId, IndexKind, MAX_HOOK_ROUNDS, RawSchema, StoredEdge, StoredRow, TxnCtx,
    TypeMask, check_primary_integrity, count_type_keys, get_counter_in_txn, list_counters_in_txn, lookup_ext_id_in_txn,
    read_commit_seq, read_maint_seq, read_relations_in_filtered_in_txn, read_relations_out_filtered_in_txn,
    read_relations_out_in_txn, read_single_field, read_stored_row, row::decode_row_header_ref, scan_type_keys,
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
    vector_health_in_txn,
};
use elmdb_wire::{CanonicalValue, ElmdbError, EntityTarget, ErrorCode, Result, WireOp, decode_batch};

use crate::lifecycle::{DbLifecycle, LifecycleGuard};
use crate::protocol::{
    BatchResult, CanonicalQueryAnswer, CanonicalQuerySpec, CanonicalRelationRow, CanonicalRow, CheckReport,
    DatabaseStats, IndexStatus, OpenReport, QueryAnswer, QuerySource, QuerySpec, RelationRow, RestoredReport, Row,
    Schema, SchemaChange, materialize_query_answer, materialize_query_answer_canonical,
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
    /// When `true`, syncs the commit to disk before returning (default `false`). If that sync fails, the commit still
    /// stands and is reported with `durable: false`, not as an error.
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

/// Unified embedded elmdb database handle (thread-safe, MVCC lock-free reads, serialized writes).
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
    // None once the elected closer has retired the registry. Admitted writers
    // must abort if a timed-out shutdown took their hooks before finalization.
    host_hooks: Mutex<Option<Vec<RegisteredHostHook>>>,
    next_host_hook_id: AtomicU64,
    tracked_watches: Mutex<FxHashMap<u64, TrackedWatchEntry>>,
    watch_specs: Mutex<FxHashMap<WatchId, Arc<CanonicalQuerySpec>>>,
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

impl Database {
    /// Returns `true` if the current thread is inside an active `transact()` or `beforeCommit` unit on this handle.
    pub fn in_unit(&self) -> bool {
        self.has_active_txn()
    }

    /// Returns the newest committed `hardwood::Seq` (JS-safe `u64`). Read-only handles refresh their snapshot.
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
    /// (`apack-state#187` §4). Never blocks the calling thread on a sync, nor on a write in another process.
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

fn resolve_unique_index_id(schema: &CompiledSchema, name: &str) -> Result<IndexId> {
    // An index may itself be called `v1.emb`, so its own name goes first.
    let own: Vec<_> = schema.indexes.iter().filter(|i| i.name == name).collect();
    let qualified = own.is_empty();
    let found = if qualified { schema.indexes.iter().filter(|i| schema.qualifies(i, name)).collect() } else { own };
    match found.as_slice() {
        [one] => Ok(one.id),
        [] => Err(ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index '{name}'"))),
        _ => {
            let each = |say: fn(&str, &str) -> String, between: &str| {
                let type_of = |i: &IndexDef| schema.type_by_id(i.type_id).map_or("?", |t| t.name.as_str());
                found.iter().map(|i| say(type_of(i), &i.name)).collect::<Vec<_>>().join(between)
            };
            let message = if qualified {
                // Types `app` and `app.Doc` can both have an index that `app.Doc.emb` names in full.
                format!(
                    "ambiguous index name '{name}': it is {}; use the index name alone if no other type has it, or rename one",
                    each(|of, index| format!("index '{index}' of type '{of}'"), " and ")
                )
            } else {
                format!(
                    "ambiguous index name '{name}' matches multiple types ({}); qualify as 'TypeName.{name}'",
                    each(|of, index| format!("{of}.{index}"), ", ")
                )
            };
            Err(ElmdbError::new(ErrorCode::InvalidArgument, message))
        }
    }
}

// The Hardwood adapter stages up to 32 lookup keys on the stack.
const ID_LOOKUP_BATCH: usize = 32;

// Sort borrowed names once for lookup, then reuse the same allocation in key
// order for materialization. The two missing states are independent. A name
// can miss in storage, or be moved out by a take-once graph result.
struct SourceId<'s> {
    name: Option<&'s str>,
    key: Option<EntityKey>,
}

struct QueryIds<'s, 'a> {
    spec: &'s QuerySpec,
    source: Vec<SourceId<'s>>,
    compile_budget: ExecBudgets<'a>,
    execution_budget: ExecBudgets<'a>,
    keep_reverse: bool,
}

impl<'s, 'a> QueryIds<'s, 'a> {
    // The watch hub takes execution budgets before opening its snapshot.
    // Reserve the allocations whose capacities are known from the input here.
    fn new(spec: &'s QuerySpec, budgets: ExecBudgets<'a>, watch: bool) -> Result<Self> {
        use crate::protocol::QueryTerminal;
        let ids = match &spec.source {
            QuerySource::Ids { ids } => ids.as_slice(),
            _ => &[],
        };
        let keep_reverse =
            !matches!(spec.terminal, Some(QueryTerminal::Count | QueryTerminal::Exists | QueryTerminal::Sum { .. }));
        let mut used = 0;
        let mut budget = elmdb_wire::ScanBudget::new(&mut used, budgets.max_heap_bytes, budgets.cancel);
        let index_len = if ids.len() > 1 { ids.len() } else { 0 };
        let index_bytes = index_len.saturating_mul(size_of::<SourceId>());
        let key_bytes = ids.len().saturating_mul(size_of::<EntityKey>());
        budget.charge(index_bytes)?;
        if watch {
            budget.charge(key_bytes)?; // CompileReadNotes
        }
        let compile_budget = ExecBudgets { max_heap_bytes: budgets.max_heap_bytes - budget.used(), ..budgets };
        // Compilation charges the literal plan vector itself. It stays live during execution.
        budget.charge(key_bytes)?;
        if !keep_reverse {
            budget.release(index_bytes);
        }
        let execution_budget = ExecBudgets { max_heap_bytes: budgets.max_heap_bytes - budget.used(), ..budgets };
        let mut source = Vec::with_capacity(index_len);
        for batch in ids[..index_len].chunks(elmdb_query::BATCH_SIZE) {
            budget.check_cancel()?;
            source.extend(batch.iter().map(|id| SourceId { name: Some(id.as_str()), key: None }));
        }
        source.sort_unstable_by_key(|id| id.name);
        source.dedup_by_key(|id| id.name);
        Ok(Self { spec, source, compile_budget, execution_budget, keep_reverse })
    }

    fn resolve<R: KvRead>(&mut self, ro: &R, dbs: &elmdb_engine::SystemDbs) -> Result<()> {
        let mut used = 0;
        let budget =
            elmdb_wire::ScanBudget::new(&mut used, self.compile_budget.max_heap_bytes, self.compile_budget.cancel);
        for batch in self.source.chunks_mut(ID_LOOKUP_BATCH) {
            budget.check_cancel()?;
            let mut keys = [&[][..]; ID_LOOKUP_BATCH];
            for (key, id) in keys.iter_mut().zip(batch.iter()) {
                *key = id.name.expect("unconsumed source").as_bytes();
            }
            ro.get_many_with(dbs.ext_id, &keys[..batch.len()], |i, raw| -> Result<()> {
                budget.check_cancel()?;
                if let Some(bytes) = raw {
                    let arr =
                        bytes.try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt ext_id entry"))?;
                    batch[i].key = Some(EntityKey(u64::from_le_bytes(arr)));
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    fn compile<R: KvRead>(
        mut self,
        ro: &R,
        dbs: &elmdb_engine::SystemDbs,
        schema: &CompiledSchema,
        literals: &[CanonicalValue],
        mut notes: Option<&mut elmdb_invalidation::CompileReadNotes>,
    ) -> Result<(LogicalPlan, Vec<SourceId<'s>>)> {
        let spec = self.spec;
        self.resolve(ro, dbs)?;
        if let Some(notes) = &mut notes
            && let QuerySource::Ids { ids } = &spec.source
        {
            notes.resolved_ext_ids.reserve_exact(ids.len());
        }
        let mut read_fields = Vec::new();
        let lookup = |name: &str| {
            let found = match self.source.binary_search_by_key(&Some(name), |id| id.name) {
                Ok(i) => self.source[i].key,
                Err(_) => lookup_ext_id_in_txn(ro, dbs, name)?,
            };
            if let Some(notes) = &mut notes {
                match found {
                    Some(key) => notes.resolved_ext_ids.push(key),
                    None => notes.unresolved_ext_id = true,
                }
            }
            Ok(found)
        };
        let stored = |key: EntityKey, field: FieldId| {
            let Some(header) = elmdb_engine::read_row_header(ro, dbs, key)? else { return Ok(None) };
            let Some(slot) = schema.physical_field(header.type_id, field) else { return Ok(None) };
            read_fields.push((key, slot));
            Ok(elmdb_engine::read_packed_field(ro, dbs, key, slot)?.flatten())
        };
        let plan = crate::protocol::compile_budgeted(schema, spec, literals, lookup, stored, self.compile_budget)?;
        if let Some(notes) = notes {
            notes.read_fields = read_fields;
        }
        if !self.keep_reverse {
            return Ok((plan, Vec::new()));
        }
        self.source.retain(|id| id.key.is_some());
        self.source.sort_unstable_by_key(|id| id.key);
        Ok((plan, self.source))
    }
}

fn collect_value_entity_refs(v: &CanonicalValue, push: &mut impl FnMut(EntityKey) -> Result<()>) -> Result<()> {
    match v {
        CanonicalValue::EntityRef(k) => push(EntityKey(*k))?,
        CanonicalValue::Array(xs) => {
            for x in xs {
                collect_value_entity_refs(x, push)?;
            }
        }
        CanonicalValue::Object(entries) => {
            for (_, val) in entries {
                collect_value_entity_refs(val, push)?;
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
    Ok(())
}

fn collect_projected_row_refs(
    row: &elmdb_query::ProjectedRow,
    push: &mut impl FnMut(EntityKey) -> Result<()>,
) -> Result<()> {
    for v in row.fields.values().chain(row.extra.values()) {
        collect_value_entity_refs(v, push)?;
    }
    Ok(())
}

// Whole-graph results often cover one contiguous key interval. In that case
// the offset is the index and a single bounded scan replaces repeated seeks.
enum PrefetchedRows {
    Dense { first: EntityKey, names: Vec<Option<String>> },
    Sparse(Vec<(EntityKey, Option<String>)>),
}

impl PrefetchedRows {
    fn slot(&mut self, key: EntityKey) -> Option<&mut Option<String>> {
        match self {
            Self::Dense { first, names } => {
                let offset = usize::try_from(key.0.checked_sub(first.0)?).ok()?;
                names.get_mut(offset)
            }
            Self::Sparse(rows) => {
                let idx = rows.binary_search_by_key(&key, |&(k, _)| k).ok()?;
                Some(&mut rows[idx].1)
            }
        }
    }
}

pub(super) struct PrefetchedExtIds<'s> {
    from_plan: FxHashMap<EntityKey, String>,
    seed: Vec<SourceId<'s>>,
    sorted: PrefetchedRows,
    take_once: bool,
}

impl PrefetchedExtIds<'_> {
    pub(super) fn resolve(&mut self, ek: EntityKey) -> Option<String> {
        if let Ok(i) = self.seed.binary_search_by_key(&Some(ek), |id| id.key) {
            let name = &mut self.seed[i].name;
            return if self.take_once { name.take() } else { *name }.map(str::to_owned);
        }
        if self.take_once {
            self.from_plan.remove(&ek).or_else(|| self.sorted.slot(ek)?.take())
        } else {
            self.from_plan.get(&ek).cloned().or_else(|| self.sorted.slot(ek)?.clone())
        }
    }
}

fn prefetch_unresolved_ext_ids_in_txn<'s, R: KvRead>(
    ro: &R,
    dbs: &elmdb_engine::SystemDbs,
    result: &elmdb_query::QueryResult,
    from_plan: FxHashMap<EntityKey, String>,
    mut seed: Vec<SourceId<'s>>,
    remaining: &mut usize,
    budgets: ExecBudgets<'_>,
) -> Result<PrefetchedExtIds<'s>> {
    let mut used = 0;
    let mut budget = elmdb_wire::ScanBudget::new(&mut used, *remaining, budgets.cancel);
    budget.check_cancel()?;
    seed.retain(|id| id.key.is_some_and(|k| !from_plan.contains_key(&k)));
    let take_once = matches!(
        result,
        elmdb_query::QueryResult::GraphPpr(_)
            | elmdb_query::QueryResult::GraphTopo(_)
            | elmdb_query::QueryResult::GraphGroups(_)
    );
    let mut missing: Vec<EntityKey> = Vec::new();
    let mut push = |ek| -> Result<()> {
        budget.check_cancel()?;
        if !from_plan.contains_key(&ek) && seed.binary_search_by_key(&Some(ek), |id| id.key).is_err() {
            if missing.len() == missing.capacity() {
                let additional = missing.len().max(1);
                budget.charge(additional.saturating_mul(size_of::<EntityKey>()))?;
                missing.reserve_exact(additional);
            }
            missing.push(ek);
        }
        Ok(())
    };
    match result {
        elmdb_query::QueryResult::Ids(keys) => {
            for &k in keys {
                push(k)?;
            }
        }
        elmdb_query::QueryResult::Rows(rows) => {
            for r in rows {
                collect_projected_row_refs(r, &mut push)?;
            }
        }
        elmdb_query::QueryResult::Hits(hits) => {
            for h in hits {
                push(h.key)?;
                if let Some(r) = &h.row {
                    collect_projected_row_refs(r, &mut push)?;
                }
            }
        }
        elmdb_query::QueryResult::Count(_) | elmdb_query::QueryResult::Exists(_) | elmdb_query::QueryResult::Sum(_) => {
        }
        elmdb_query::QueryResult::MinMax { min, max } => {
            if let Some(v) = min {
                collect_value_entity_refs(v, &mut push)?;
            }
            if let Some(v) = max {
                collect_value_entity_refs(v, &mut push)?;
            }
        }
        elmdb_query::QueryResult::GroupCounts(gc) => {
            for (v, _) in gc {
                collect_value_entity_refs(v, &mut push)?;
            }
        }
        elmdb_query::QueryResult::Groups(gs) => {
            for (v, ks) in gs {
                collect_value_entity_refs(v, &mut push)?;
                for &k in ks {
                    push(k)?;
                }
            }
        }
        elmdb_query::QueryResult::Degrees(ds) => {
            for &(k, _) in ds {
                push(k)?;
            }
        }
        elmdb_query::QueryResult::GraphGroups(gs) => {
            for g in gs {
                for &k in g {
                    push(k)?;
                }
            }
        }
        elmdb_query::QueryResult::GraphTopo(t) => {
            for &k in &t.order {
                push(k)?;
            }
        }
        elmdb_query::QueryResult::GraphPpr(p) => {
            for &(k, _) in &p.scores {
                push(k)?;
            }
        }
    }
    let scratch = budget.used();
    missing.sort_unstable();
    missing.dedup();
    // Sorted unique integer keys cover this whole interval iff the endpoint
    // distance matches the number of steps. Never scan across unrelated rows.
    let sorted = if let (true, [first, .., last]) = (take_once, missing.as_slice())
        && last.0.abs_diff(first.0) == (missing.len() - 1) as u64
    {
        use std::ops::{Bound::Included, ControlFlow};
        budget.charge(missing.len().saturating_mul(size_of::<Option<String>>()))?;
        let mut rows = PrefetchedRows::Dense { first: *first, names: vec![None; missing.len()] };
        ro.scan_with(
            dbs.entities,
            Included(&first.to_ne_bytes()),
            Included(&last.to_ne_bytes()),
            false,
            |key, raw| -> Result<ControlFlow<()>> {
                let key = EntityKey::from_ne_bytes(
                    key.try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid entity key"))?,
                );
                let (hdr, _) = decode_row_header_ref(raw)?;
                budget.charge(hdr.ext_id.len())?;
                let slot = rows
                    .slot(key)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "entity key outside requested range"))?;
                *slot = Some(hdr.ext_id.to_owned());
                Ok(ControlFlow::Continue(()))
            },
        )?;
        rows
    } else {
        budget.charge(missing.len().saturating_mul(size_of::<(EntityKey, Option<String>)>()))?;
        let mut rows = Vec::with_capacity(missing.len());
        for batch in missing.chunks(ID_LOOKUP_BATCH) {
            budget.check_cancel()?;
            let mut keys = [[0; 8]; ID_LOOKUP_BATCH];
            for (key, ek) in keys.iter_mut().zip(batch) {
                *key = ek.to_ne_bytes();
            }
            ro.get_many_with(dbs.entities, &keys[..batch.len()], |idx, opt_raw| -> Result<()> {
                budget.check_cancel()?;
                if let Some(raw) = opt_raw {
                    let (hdr, _) = decode_row_header_ref(raw)?;
                    budget.charge(hdr.ext_id.len())?;
                    rows.push((batch[idx], Some(hdr.ext_id.to_owned())));
                }
                Ok(())
            })?;
        }
        PrefetchedRows::Sparse(rows)
    };
    drop(missing);
    budget.release(scratch);
    *remaining -= budget.used();
    Ok(PrefetchedExtIds { from_plan, seed, sorted, take_once })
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
