use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use elmdb_storage::locks::sync::{AtomicU64, Ordering};
use elmdb_storage::{
    Clock, CommitReceipt, DbFlags, KvCursor, KvMut, KvRead, KvStore, KvWrite, LockScopeId, MetaLock,
    OrderedArcMutexGuard, SchemaEpochLock, StorageError, SubDbHandle, WriterLock,
};
use elmdb_wire::{CanonicalValue, ElmdbError, EntityTarget, ErrorCode, Result, WireOp, decode_batch};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::catalog::{
    Cardinality, CompiledSchema, FieldDef, FieldKind, IndexKind, OnDeletePolicy, RawSchema, SchemaDiff, TypeDef,
    index_tree_name,
};
use crate::ids::{EntityKey, FieldId, FieldMask, IndexId, RelKey, RelKindId, TypeId, TypeMask};
use crate::row::{
    INLINE_BLOB_THRESHOLD, MAX_EXT_ID_BYTES, PackedEdge, PackedRow, PackedRowRef, RowHeader, blob_field_ids_of,
    blob_key, decode_row, decode_row_header, decode_row_skipping_blobs, encode_row,
    encode_row_with_reuse_preserving_blobs,
};
#[cfg(test)]
use crate::row::{encode_row_with_reuse, extra_maps_identical_repr};

mod adopt;
mod constraints;
mod integrity;
mod open;
mod ops;
mod read;
mod refs;
mod restore;
mod schema_ops;
mod txn;
mod vectors;

#[cfg(test)]
#[path = "tests.rs"]
mod projected_read_tests;

use self::adopt::adopt_undeclared_values;
use self::constraints::*;
pub use self::integrity::check_primary_integrity;
pub use self::open::SYSTEM_DB_COUNT;
use self::open::*;
use self::ops::*;
use self::read::*;
pub use self::read::{
    any_adj_in_with_cursor, any_adj_out_with_cursor, count_type_keys, get_counter_in_txn, has_incoming_edges,
    hydrate_planned_blobs_in_txn, list_counters_in_txn, lookup_ext_id_in_txn, max_type_key,
    next_counter_bounded_in_txn, next_counter_in_txn, read_commit_seq, read_maint_seq, read_packed_field,
    read_packed_row, read_packed_row_projected, read_raw_dump_row, read_raw_stored_row,
    read_relations_in_filtered_in_txn, read_relations_in_in_txn, read_relations_out_filtered_in_txn,
    read_relations_out_in_txn, read_row_header, read_schema_epoch, read_single_field, read_stored_row, scan_adj_in_raw,
    scan_adj_out_raw, scan_all_type_keys_directed, scan_edges_by_kind, scan_live_type_keys_by_offset,
    scan_live_type_keys_directed, scan_live_type_keys_in_range, scan_type_keys, scan_type_keys_in_range,
    set_counter_in_txn, visit_adj_in_with_cursor, visit_adj_out_with_cursor,
};
pub use self::refs::visit_referrers_with_cursor;
use self::refs::*;
use self::restore::*;
pub use self::restore::{LoadedEntitySpec, LoadedRelationSpec, read_auto_id_hwms_in_txn, read_sequence_hwms_in_txn};
use self::txn::*;
use self::vectors::*;
pub use self::vectors::{RetainedVectors, list_retained_vectors};

/// Maximum cascade rounds for `beforeCommit` hooks before aborting with `HookCycleLimit`.
pub const MAX_HOOK_ROUNDS: usize = 8;
/// Maximum entity keys listed individually in a `CrossProcCommitSummary` before falling back to type-level.
pub const CROSS_PROC_ENTITY_CAP: usize = 64;

// `meta` sub-DB keys
/// Magic bytes stored in `meta["format_magic"]` identifying an elmdb database.
pub const DB_FORMAT_MAGIC: &[u8; 8] = b"ELMDB\0\0\0";
/// On-disk database format version stored in `meta["format_version"]`.
///
/// It is 1 until a release has users: a change to what is stored edits the format in place, together with
/// `docs/architecture/format.md`, and a database from before the change is made again.
pub const DB_FORMAT_VERSION: u32 = 1;

const META_FORMAT_MAGIC_KEY: &[u8] = b"format_magic";
const META_FORMAT_VERSION_KEY: &[u8] = b"format_version";
const META_SCHEMA_KEY: &[u8] = b"schema";
const META_STAGING_TREES_KEY: &[u8] = b"staging_trees";
const META_COMMIT_SEQ_KEY: &[u8] = b"commit_seq";
const META_MAINT_SEQ_KEY: &[u8] = b"maint_seq";
const META_SCHEMA_EPOCH_KEY: &[u8] = b"schema_epoch";

// `sequences` sub-DB keys
const SEQ_ENTITY_KEY: &[u8] = b"\x01entity";
const SEQ_REL_KEY: &[u8] = b"\x01rel";
const SEQ_COUNTER_PREFIX: u8 = 0x02;
const SEQ_AUTO_ID_PREFIX: u8 = 0x03;
const MAX_COUNTER_NAME_BYTES: usize = 128;

// `adj` sub-DB 1-byte table tags
const TAG_ADJ_OUT: u8 = 0x01;
const TAG_ADJ_IN: u8 = 0x02;
const TAG_ADJ_BY_KIND: u8 = 0x03;
const TAG_REF_IN: u8 = 0x04;
const TAG_TYPE_LIVE: u8 = 0x05;
const TAG_TYPE_TRASHED: u8 = 0x06;

/// Fixed primary & system sub-database handles.
#[derive(Debug, Clone, Copy)]
pub struct SystemDbs {
    pub meta: SubDbHandle,
    pub ext_id: SubDbHandle,
    pub entities: SubDbHandle,
    pub blobs: SubDbHandle,
    pub relations: SubDbHandle,
    pub embeddings: SubDbHandle,
    pub sequences: SubDbHandle,
    pub adj: SubDbHandle,
}

impl SystemDbs {
    pub fn open_or_create<W: KvMut>(txn: &mut W) -> Result<Self> {
        Ok(Self {
            meta: txn.open_subdb("meta", DbFlags::DEFAULT)?,
            ext_id: txn.open_subdb("ext_id", DbFlags::DEFAULT)?,
            entities: txn.open_subdb("entities", DbFlags::INTEGER_KEY)?,
            blobs: txn.open_subdb("blobs", DbFlags::DEFAULT)?,
            relations: txn.open_subdb("relations", DbFlags::INTEGER_KEY)?,
            embeddings: txn.open_subdb("embeddings", DbFlags::DEFAULT)?,
            sequences: txn.open_subdb("sequences", DbFlags::DEFAULT)?,
            adj: txn.open_subdb("adj", DbFlags::DEFAULT)?,
        })
    }
}

/// Coalesced per-entity mutation passed to `ProjectionSink` (called at most once per entity per flush).
///
/// The rows can lack a field: a value longer than 4 KiB that the transaction did not touch and no index reads is not
/// loaded for an update, unless a [`BeforeCommitHook`] is registered by then. `changed_fields` never names such a field.
#[derive(Debug, Clone)]
pub struct EntityDelta {
    pub key: EntityKey,
    pub type_id: TypeId,
    /// Shared, as the changes of a transaction are kept for its hooks, its indexes and its watches.
    pub before: Option<Arc<PackedRow>>,
    pub after: Option<Arc<PackedRow>>,
    pub changed_fields: FieldMask,
    pub liveness_changed: bool,
}

/// Coalesced per-edge mutation passed to `ProjectionSink`.
#[derive(Debug, Clone)]
pub struct EdgeDelta {
    pub key: RelKey,
    pub kind: RelKindId,
    pub before: Option<PackedEdge>,
    pub after: Option<PackedEdge>,
}

/// Extension seam allowing `elmdb-projections` to maintain secondary, order, text, trigram,
/// vector, and PageRank projections atomically inside the active write transaction.
pub trait ProjectionSink<S: KvStore>: Send + Sync {
    fn apply_deltas(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        entity_deltas: &[EntityDelta],
        edge_deltas: &[EdgeDelta],
    ) -> Result<()>;

    fn on_schema_change(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        diff: &SchemaDiff,
    ) -> Result<()>;
}

/// No-op default projection sink (used when running `elmdb-engine` standalone before projections attach).
#[derive(Debug, Default)]
pub struct NoopProjectionSink;

impl<S: KvStore> ProjectionSink<S> for NoopProjectionSink {
    fn apply_deltas(
        &self,
        _txn: &mut S::RwTxn,
        _schema: &CompiledSchema,
        _dbs: &SystemDbs,
        _entity_deltas: &[EntityDelta],
        _edge_deltas: &[EdgeDelta],
    ) -> Result<()> {
        Ok(())
    }

    fn on_schema_change(
        &self,
        _txn: &mut S::RwTxn,
        _schema: &CompiledSchema,
        _dbs: &SystemDbs,
        _diff: &SchemaDiff,
    ) -> Result<()> {
        Ok(())
    }
}

/// Result of [`Engine::read_cross_proc_catchup_snapshot`]: `(schema, tip_maint, tip_seq, summaries)`.
pub type CrossProcCatchupSnapshot = (Arc<CompiledSchema>, u64, u64, Option<Vec<CrossProcCommitSummary>>);

/// Compact cross-process commit summary derived in memory from storage change journals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrossProcCommitSummary {
    pub seq: u64,
    /// Exact `meta["commit_seq"]` value immediately preceding this commit (supports both dense `+1`
    /// counters and non-contiguous epoch-tagged hardwood `Seq`s without false-positive gaps).
    pub prev_seq: u64,
    pub schema_epoch: u64,
    pub touched_types: Vec<TypeId>,
    pub touched_rel_kinds: Vec<RelKindId>,
    /// `Some(keys)` when <= 64 entities were touched; `None` signals type-level invalidation.
    pub touched_entities: Option<Vec<EntityKey>>,
}

/// In-process rich commit summary emitted after every commit (feeds `CommitRing` & watches).
#[derive(Debug, Clone)]
pub struct CommitDeltaSummary {
    pub seq: u64,
    /// Exact `meta["commit_seq"]` value immediately preceding this commit.
    pub prev_seq: u64,
    pub maint_seq: u64,
    pub schema_epoch: u64,
    pub touched_types: TypeMask,
    pub touched_rel_kinds: Vec<RelKindId>,
    pub entity_deltas: Vec<EntityDelta>,
    pub edge_deltas: Vec<EdgeDelta>,
}

/// Exact logical clocks atomically captured inside a committed maintenance or slot-swap write transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintReceipt {
    pub seq: u64,
    pub schema_epoch: u64,
    /// The maintenance sequence before and after the write. Numbers are left out between them.
    pub maint: (u64, u64),
    pub receipt: CommitReceipt,
}

/// Result returned from `Engine::execute_batch`.
#[derive(Debug, Clone)]
pub struct BatchOutcome {
    /// The commit that the batch made. `None` if it changed nothing or joined a transaction, which commits later.
    pub commit_seq: Option<u64>,
    /// `txnid` is 0 without a commit.
    pub receipt: CommitReceipt,
    /// External IDs created in slot order (`0..create_count`).
    pub created_ids: Vec<String>,
    pub summary: Option<CommitDeltaSummary>,
}

/// Public decoded row returned from read APIs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRow {
    pub key: EntityKey,
    pub id: String,
    pub type_name: String,
    pub type_id: TypeId,
    pub trashed: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub trashed_at_ms: i64,
    pub fields: BTreeMap<String, CanonicalValue>,
}

/// Public decoded relation returned from read APIs.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredEdge {
    pub key: RelKey,
    pub kind_name: String,
    pub kind_id: RelKindId,
    pub src: EntityKey,
    pub dst: EntityKey,
    pub weight: f64,
    pub created_at_ms: i64,
    pub info: Option<CanonicalValue>,
}

/// Synchronous `beforeCommit` hook registered with a `TypeMask` filter.
pub type BeforeCommitFn<S, C> = Arc<dyn Fn(&mut HookCtx<'_, S, C>) -> Result<()> + Send + Sync>;

pub struct BeforeCommitHook<S: KvStore, C: Clock> {
    pub wants: TypeMask,
    pub callback: BeforeCommitFn<S, C>,
}

/// A hook follows IDs within a catalog (including renames) and names across
/// replacements. A temporarily absent name must never match a reused ID.
pub struct HookFilter {
    bound: TypeMask,
    missing: Vec<String>,
}

impl HookFilter {
    pub fn new(bound: TypeMask) -> Self {
        Self { bound, missing: Vec::new() }
    }

    pub fn requires_catalog(&self) -> bool {
        !self.bound.is_all() && (!self.bound.is_empty() || !self.missing.is_empty())
    }

    pub fn rebind(&mut self, previous: &CompiledSchema, next: &CompiledSchema) {
        if self.bound.is_all() {
            return;
        }
        let prior_epoch = previous.hook_catalog.as_ref().map_or(0, |catalog| catalog.epoch);
        let next_epoch = next.hook_catalog.as_ref().map_or(0, |catalog| catalog.epoch);
        if previous.dataset_id == next.dataset_id && prior_epoch == next_epoch {
            // Clear changes the data generation but preserves the catalog. An
            // incidental read must never be needed to observe a sibling rename.
            self.resolve(next);
            return;
        }
        if let Some(catalog) = &next.hook_catalog {
            if catalog.previous_epoch != prior_epoch {
                // More than one unseen catalog. Never guess which ID or name
                // a skipped restore could have assigned to a different type.
                self.bound = TypeMask::empty();
                self.missing.clear();
                return;
            }
            for name in &mut self.missing {
                if let Some(id) = catalog.previous_owners.get(name)
                    && let Some(renamed) = catalog.previous_names.get(id)
                {
                    name.clone_from(renamed);
                }
            }
            for (&id, name) in &catalog.previous_names {
                if self.bound.contains(TypeId(id)) {
                    self.missing.push(name.clone());
                }
            }
        } else {
            // Direct engine-to-engine transfer has no physical replacement.
            for ty in &previous.types {
                if self.bound.contains(ty.id) {
                    self.missing.push(ty.name.clone());
                }
            }
        }
        self.bound = TypeMask::empty();
        self.resolve(next);
    }

    /// Resolve deferred names against the caller's pinned catalog. In the
    /// common case this is just a mask intersection with no catalog lookup.
    pub fn resolve(&mut self, schema: &CompiledSchema) -> &TypeMask {
        self.missing.retain(|name| {
            let current = || schema.type_by_name(name).map(|ty| ty.id.0);
            let owner = match &schema.hook_catalog {
                Some(catalog) => match catalog.owners.get(name) {
                    Some(owner) => owner.or_else(current),
                    None => return false, // No continuity information. Require a new subscription.
                },
                None => current(),
            };
            if let Some(id) = owner {
                self.bound.insert(TypeId(id));
                false
            } else {
                true
            }
        });
        &self.bound
    }
}

struct RegisteredHook<S: KvStore, C: Clock> {
    id: u64,
    filter: HookFilter,
    callback: BeforeCommitFn<S, C>,
}

/// Write transaction paired with `Engine`'s L2 `WriterLock` guard.
///
/// Field drop order is load-bearing: `txn` MUST be declared before `_writer_guard` so an aborted
/// or unwound write transaction closes before releasing `WriterLock`.
struct EngineWriteTxn<S: KvStore> {
    txn: S::RwTxn,
    _writer_guard: OrderedArcMutexGuard<()>,
}

impl<S: KvStore> EngineWriteTxn<S> {
    fn commit(self) -> std::result::Result<CommitReceipt, StorageError> {
        let Self { txn, _writer_guard } = self;
        let receipt = txn.commit()?;
        drop(_writer_guard);
        Ok(receipt)
    }

    fn into_parts(self) -> (S::RwTxn, OrderedArcMutexGuard<()>) {
        (self.txn, self._writer_guard)
    }
}

impl<S: KvStore> Deref for EngineWriteTxn<S> {
    type Target = S::RwTxn;

    fn deref(&self) -> &Self::Target {
        &self.txn
    }
}

impl<S: KvStore> DerefMut for EngineWriteTxn<S> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.txn
    }
}

/// Core database engine parameterized over `KvStore` and `Clock`.
pub struct Engine<S: KvStore, C: Clock> {
    store: Arc<S>,
    /// L2 lock serializing write transactions and enforcing `L1 -> L2 -> L3` debug ordering.
    writer_lock: WriterLock<()>,
    read_only: bool,
    clock: C,
    dbs: SystemDbs,
    /// L1 lock guarding live `CompiledSchema` snapshot.
    schema_state: SchemaEpochLock<SchemaState>,
    /// L3 lock guarding registered `beforeCommit` hooks.
    hooks: MetaLock<HookRegistry<S, C>>,
    projections: Arc<dyn ProjectionSink<S>>,
}

struct SchemaState {
    schema: Arc<CompiledSchema>,
    /// Exact snapshot `txnid` last verified to match `schema.epoch`.
    /// Re-allocated fresh on every `schema` transition so an old reader can never match a new epoch.
    verified_seq: Arc<AtomicU64>,
}

struct HookRegistry<S: KvStore, C: Clock> {
    next_id: u64,
    hooks: Vec<RegisteredHook<S, C>>,
}

impl<S: KvStore, C: Clock> Default for HookRegistry<S, C> {
    fn default() -> Self {
        Self { next_id: 1, hooks: Vec::new() }
    }
}

enum EngineRef<'a, S: KvStore, C: Clock> {
    Borrowed(&'a Engine<S, C>),
    Owned(Arc<Engine<S, C>>),
}

impl<S: KvStore, C: Clock> std::ops::Deref for EngineRef<'_, S, C> {
    type Target = Engine<S, C>;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(e) => e,
            Self::Owned(e) => e,
        }
    }
}

/// Panic-safe RAII guard for a nested savepoint on [`TxnCtx`].
///
/// Automatically rolls back BOTH storage mutations and in-memory delta/hook accumulators on drop
/// unless [`commit`](Self::commit) or [`commit_no_flush`](Self::commit_no_flush) succeeds.
pub struct SavepointGuard<'b, 'a, S: KvStore, C: Clock> {
    ctx: &'b mut TxnCtx<'a, S, C>,
    depth: u32,
    armed: bool,
}

impl<'a, S: KvStore, C: Clock> SavepointGuard<'_, 'a, S, C> {
    pub fn depth(&self) -> u32 {
        self.depth
    }

    /// Flushes projections and merges this savepoint into its parent. On error, the savepoint is
    /// rolled back cleanly before returning.
    pub fn commit(mut self) -> Result<()> {
        let depth = self.depth;
        let res = self.ctx.commit_savepoint(depth);
        if res.is_ok() {
            self.armed = false;
        }
        res
    }

    /// Merges this savepoint into its parent without flushing projections (for callers that batch
    /// multiple ops before one projection flush). On error, rolls back cleanly.
    pub fn commit_no_flush(mut self) -> Result<()> {
        let depth = self.depth;
        let res = self.ctx.commit_savepoint_no_flush(depth);
        if res.is_ok() {
            self.armed = false;
        }
        res
    }
}

impl<'a, S: KvStore, C: Clock> std::ops::Deref for SavepointGuard<'_, 'a, S, C> {
    type Target = TxnCtx<'a, S, C>;

    fn deref(&self) -> &Self::Target {
        self.ctx
    }
}

impl<S: KvStore, C: Clock> std::ops::DerefMut for SavepointGuard<'_, '_, S, C> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.ctx
    }
}

impl<S: KvStore, C: Clock> Drop for SavepointGuard<'_, '_, S, C> {
    fn drop(&mut self) {
        if self.armed {
            self.ctx.abort_savepoint(self.depth);
        }
    }
}

/// Snapshot of one `beforeCommit` round's deltas (used by host/JS hook runners).
#[derive(Debug, Clone)]
pub struct HookRoundSnapshot {
    pub commit_seq: u64,
    pub touched_types: TypeMask,
    pub entity_deltas: Vec<EntityDelta>,
    pub edge_deltas: Vec<EdgeDelta>,
}

/// Active write-transaction context exposed to `transact()` and `beforeCommit` hooks.
pub struct TxnCtx<'a, S: KvStore, C: Clock> {
    engine: EngineRef<'a, S, C>,
    /// Underlying store write transaction. Declared BEFORE `_writer_guard` so drop order always
    /// aborts/closes the write transaction before releasing `Engine::writer_lock`.
    txn: S::RwTxn,
    _writer_guard: OrderedArcMutexGuard<()>,
    schema: Arc<CompiledSchema>,
    prev_commit_seq: u64,
    phase: elmdb_storage::UnitPhase,
    now_ms: i64,
    /// True once any entity, edge, counter, or external mutation was applied inside this transaction.
    dirty: bool,
    /// Accumulated deltas for the whole transaction (used for in-process `CommitDeltaSummary`).
    total_deltas: DeltaBatch,
    /// Deltas produced in the current round (delivered to `beforeCommit` hooks on the next round).
    round_deltas: DeltaBatch,
    /// Snapshot of deltas visible to the currently executing `beforeCommit` hook round.
    active_hook_deltas: Option<Arc<DeltaBatch>>,
    /// Pending un-flushed deltas (flushed to `ProjectionSink` after every statement / batch).
    pending_deltas: DeltaBatch,
    /// One first-image journal per open native savepoint.
    saved_marks: Vec<SavepointMark>,
    /// True once any `beforeCommit` hook callback has actually been invoked in this attempt.
    hooks_invoked: bool,
    /// Indexes written directly by [`TxnCtx::write_index_data`]. Row deltas don't cover them, so the
    /// commit reports them separately and bumps `maint_seq`. A rolled-back savepoint truncates the list.
    written_indexes: Vec<IndexId>,
}

/// Alias exposed to `beforeCommit` callbacks (same capabilities, inside a nested savepoint).
pub type HookCtx<'a, S, C> = TxnCtx<'a, S, C>;

/// Outcome of committing a non-empty `TxnCtx` via `finish_and_commit_with_sync`.
#[derive(Debug)]
pub struct TxnCommitOutcome {
    pub commit_seq: u64,
    pub receipt: CommitReceipt,
    pub durable: bool,
    pub summary: Option<CommitDeltaSummary>,
    /// What the commit wrote outside row deltas, if anything.
    pub index_writes: Option<IndexWrites>,
}

/// Index data that one commit wrote outside row deltas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexWrites {
    /// Sorted and without duplicates.
    pub indexes: Vec<IndexId>,
    /// The maintenance sequence before and after the commit, which raised it once for all of them.
    pub maint: (u64, u64),
}
