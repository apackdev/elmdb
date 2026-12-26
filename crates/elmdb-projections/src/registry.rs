//! Unified `ProjectionRegistry` implementing `elmdb_engine::ProjectionSink<S>`.
//!
//! Dispatches coalesced per-entity & per-edge deltas by `FieldMask` / `liveness_changed`,
//! enforces watermark-bounded chunked builds (`key <= built_up_to || key > high_water`),
//! and drives unified `rebuild()`, `check()`, `index_status()`, and `stats()`.

use std::sync::Arc;

use elmdb_engine::{
    CompiledSchema, EdgeDelta, Engine, EntityDelta, EntityKey, IndexDef, IndexId, IndexKind, MaintReceipt, PackedRow,
    ProjectionSink, SchemaDiff, SystemDbs, max_type_key, read_packed_row, scan_type_keys, scan_type_keys_in_range,
};
use elmdb_storage::{Clock, DbFlags, KvCursor, KvRead, KvStore, KvWrite, LockScopeId, MetaLock, SubDbHandle};
use elmdb_wire::{ElmdbError, ErrorCode, Result};
use rustc_hash::FxHashMap;

use crate::order::{self, CollatorCache};
use crate::state::{
    BuildState, CheckReport, DEFAULT_BUILD_CHUNK, IndexMismatch, IndexStatus, KvMut, MemCheckTxn, ProjectionStats,
    delete_build_state, diff_subdb_against_expected, list_persisted_state_ids, publish_rank_cells, read_build_state,
    write_build_state,
};
use crate::{rank, text, trigram, value};

/// Consecutive non-deterministic build failures on the same cursor position before
/// an index transitions to `BuildState::Degraded` so background maintenance never wedges forever.
pub const MAX_NON_DETERMINISTIC_BUILD_RETRIES: u8 = 3;

/// Optional extension hook allowing sibling crates (`elmdb-vec`, Push PageRank) to register
/// directly into `ProjectionRegistry` under the exact same `BuildState` / `check()` / `rebuild()` lifecycle.
pub trait ExternalProjection<S: KvStore>: Send + Sync {
    fn handles(&self, kind: &IndexKind) -> bool;

    fn apply_entity_delta(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
        delta: &EntityDelta,
    ) -> Result<()>;

    fn apply_edge_delta(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
        delta: &EdgeDelta,
    ) -> Result<()>;

    fn on_index_added(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
    ) -> Result<BuildState>;

    fn rebuild_index(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
    ) -> Result<()>;

    fn check_index(
        &self,
        txn: &S::DirectRoTxn<'_>,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: Option<SubDbHandle>,
    ) -> Result<Vec<IndexMismatch>>;
}

/// Controls whether newly added indexes over existing data initialize in watermark `Building` mode
/// (default — zero `set_schema` write-lock stall!) or build synchronously inside `set_schema`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BuildPolicy {
    #[default]
    DeferredWatermark,
    EagerInSchemaChange,
}

/// Single authoritative projection registry for elmdb.
pub struct ProjectionRegistry<S: KvStore> {
    collators: Arc<CollatorCache>,
    build_policy: BuildPolicy,
    externals: Vec<Arc<dyn ExternalProjection<S>>>,
    build_failures: MetaLock<FxHashMap<(IndexId, EntityKey), u8>>,
}

impl<S: KvStore> Default for ProjectionRegistry<S> {
    fn default() -> Self {
        Self::new(BuildPolicy::DeferredWatermark)
    }
}

impl<S: KvStore> ProjectionRegistry<S> {
    pub fn new(build_policy: BuildPolicy) -> Self {
        Self {
            collators: Arc::new(CollatorCache::default()),
            build_policy,
            externals: Vec::new(),
            build_failures: MetaLock::new_in_scope(LockScopeId::fresh(), FxHashMap::default()),
        }
    }

    pub fn with_external(mut self, ext: Arc<dyn ExternalProjection<S>>) -> Self {
        self.externals.push(ext);
        self
    }

    pub fn collators(&self) -> &Arc<CollatorCache> {
        &self.collators
    }

    fn clear_build_failures(&self, index_id: IndexId) {
        self.build_failures.lock().retain(|&(id, _), _| id != index_id);
    }

    /// Clears all cached non-deterministic build retry counters (invoked across whole-database
    /// `replace_with` / `clear` / `reset` / `adopt_replacement` so recycled `IndexId`s get fresh retries).
    pub fn clear_all_build_failures(&self) {
        self.build_failures.lock().clear();
    }

    fn record_non_deterministic_failure(&self, index_id: IndexId, cursor: EntityKey) -> u8 {
        let mut map = self.build_failures.lock();
        let entry = map.entry((index_id, cursor)).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    /// Computes the effective `BuildState` for `def` in snapshot `txn`, deriving
    /// `BuildState::Rebuilding` whenever an `Order` index's persisted ICU collator stamp no longer
    /// matches the current binary's ICU/CLDR stamp (even on read-only handles!), and
    /// `BuildState::Building` for a `Rank` index whose scores have never been computed. Such an index
    /// holds every node, so both of its bounds are the last key.
    pub fn effective_build_state<C: Clock, R: KvRead>(
        &self,
        txn: &R,
        _engine: &Engine<S, C>,
        dbs: &SystemDbs,
        def: &IndexDef,
    ) -> Result<BuildState> {
        let state = read_build_state(txn, dbs, def.id)?.unwrap_or(BuildState::Ready);
        if matches!(def.kind, IndexKind::Rank { .. })
            && state.is_ready()
            && let Some(db) = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?
            && rank::is_unscored(txn, db)?
        {
            let end = max_type_key(txn, dbs, def.type_id)?.unwrap_or(EntityKey(0));
            return Ok(BuildState::Building { built_up_to: end, high_water: end });
        }
        if let IndexKind::Order { locale, .. } = &def.kind
            && matches!(state, BuildState::Ready | BuildState::Building { .. })
        {
            let cached = self.collators.get_or_build(locale)?;
            let matched = match txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? {
                Some(db) => order::stamp_matches(txn, db, &cached)?,
                None => false,
            };
            if !matched {
                let hw = max_type_key(txn, dbs, def.type_id)?.unwrap_or(EntityKey(0));
                return Ok(BuildState::Rebuilding { built_up_to: EntityKey(0), high_water: hw });
            }
        }
        Ok(state)
    }

    /// On writable open, initialize empty order indexes and schedule mismatched
    /// nonempty ones for rebuild. A matching catalog needs no write transaction.
    pub fn mark_mismatched_order_indexes_rebuilding<C: Clock>(&self, engine: &Engine<S, C>) -> Result<()> {
        // A handle can be opened while this thread owns another writer.
        // Inspect the catalog on the opening thread without acquiring a
        // second actor, and finish the read before any maintenance write.
        let any_mismatched = engine.with_read_pinned(|ro, schema| {
            let dbs = engine.dbs();
            for def in &schema.indexes {
                if let IndexKind::Order { locale, .. } = &def.kind {
                    let state = read_build_state(ro, &dbs, def.id)?.unwrap_or(BuildState::Ready);
                    if matches!(state, BuildState::Ready | BuildState::Building { .. }) {
                        let cached = self.collators.get_or_build(locale)?;
                        let matched = match ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? {
                            Some(db) => order::stamp_matches(ro, db, &cached)?,
                            None => false,
                        };
                        if !matched {
                            return Ok(true);
                        }
                    }
                }
            }
            Ok(false)
        })?;
        if !any_mismatched {
            return Ok(());
        }
        let _ = engine.run_maintenance_write_opt(|txn, schema, dbs| {
            let mut changed = false;
            for def in &schema.indexes {
                if let IndexKind::Order { locale, .. } = &def.kind {
                    let state = read_build_state(txn, dbs, def.id)?.unwrap_or(BuildState::Ready);
                    if matches!(state, BuildState::Ready | BuildState::Building { .. }) {
                        let cached = self.collators.get_or_build(locale)?;
                        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                        if !order::stamp_matches(txn, db, &cached)? {
                            let high_water = max_type_key(txn, dbs, def.type_id)?;
                            // A clear discards the stamp along with the keys. Only initialize
                            // directly when neither the type nor its index contains any data.
                            let next = if high_water.is_none() && txn.entries(db)? == 0 {
                                order::write_stamp(txn, db, &cached)?;
                                BuildState::Ready
                            } else {
                                BuildState::Rebuilding {
                                    built_up_to: EntityKey(0),
                                    high_water: high_water.unwrap_or(EntityKey(0)),
                                }
                            };
                            write_build_state(txn, dbs, def.id, &next)?;
                            changed = true;
                        }
                    }
                }
            }
            if changed { Ok(Some(())) } else { Ok(None) }
        })?;
        Ok(())
    }

    fn find_external(&self, kind: &IndexKind) -> Option<&Arc<dyn ExternalProjection<S>>> {
        self.externals.iter().find(|e| e.handles(kind))
    }

    fn live_view(row: Option<&PackedRow>) -> Option<&PackedRow> {
        row.filter(|r| !r.header.is_trashed())
    }

    /// Applies one entity's `(before, after)` live-row delta to a built-in projection.
    fn apply_builtin_delta<W: KvMut>(
        &self,
        txn: &mut W,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
        key: EntityKey,
        pair: (Option<&PackedRow>, Option<&PackedRow>),
    ) -> Result<()> {
        let live_before = Self::live_view(pair.0);
        let live_after = Self::live_view(pair.1);
        if live_before.is_none() && live_after.is_none() {
            return Ok(());
        }
        match &def.kind {
            IndexKind::Value { fields, unique, store_ext_id, include, preview_field } => value::apply_delta(
                txn,
                dbs,
                value::ValueIndexSpec {
                    db,
                    index_name: &def.name,
                    fields,
                    unique: *unique,
                    store_ext_id: *store_ext_id,
                    include,
                    preview_field: *preview_field,
                },
                key,
                live_before,
                live_after,
            ),
            IndexKind::Order { field, locale, store_ext_id } => {
                let cached = self.collators.get_or_build(locale)?;
                order::apply_delta(txn, db, &cached, *field, *store_ext_id, key, live_before, live_after)
            }
            IndexKind::Text { fields } => text::apply_delta(txn, db, fields, key, live_before, live_after),
            IndexKind::Trigram { fields } => trigram::apply_delta(txn, db, fields, key, live_before, live_after),
            IndexKind::Vector { .. } | IndexKind::Rank { .. } => Ok(()),
        }
    }

    fn rebuild_into_subdb(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
    ) -> Result<()> {
        if let Some(ext) = self.find_external(&def.kind) {
            ext.rebuild_index(txn, schema, dbs, def, db)?;
        } else if let IndexKind::Rank { relations, weighted } = &def.kind {
            rank::rebuild_in_txn(txn, dbs, db, def.type_id, relations, *weighted, true)?;
            return publish_rank_cells(txn, dbs, def.id);
        } else {
            if let IndexKind::Order { locale, .. } = &def.kind {
                let cached = self.collators.get_or_build(locale)?;
                order::write_stamp(txn, db, &cached)?;
            }
            let keys = scan_type_keys(txn, dbs, def.type_id)?;
            for ek in keys {
                if let Some(row) = read_packed_row(txn, dbs, ek)? {
                    self.apply_builtin_delta(txn, dbs, def, db, ek, (None, Some(&row)))?;
                }
            }
        }
        write_build_state(txn, dbs, def.id, &BuildState::Ready)?;
        Ok(())
    }

    fn rebuild_single_ping_pong<C: Clock>(&self, engine: &Engine<S, C>, index_id: IndexId) -> Result<MaintReceipt> {
        enum RebuildStrategy {
            TextSorted,
            Chunked(usize),
            SingleTxn,
        }
        let strategy = {
            let (_ro, schema) = engine.begin_read_pinned()?;
            match schema.index_by_id(index_id) {
                Some(def) if self.find_external(&def.kind).is_none() => match def.kind {
                    IndexKind::Text { .. } => RebuildStrategy::TextSorted,
                    IndexKind::Trigram { .. } => RebuildStrategy::Chunked(64),
                    IndexKind::Value { .. } | IndexKind::Order { .. } => RebuildStrategy::Chunked(256),
                    IndexKind::Rank { .. } | IndexKind::Vector { .. } => RebuildStrategy::SingleTxn,
                },
                _ => RebuildStrategy::SingleTxn,
            }
        };
        let mr = match strategy {
            RebuildStrategy::TextSorted => {
                let ((), mr) = engine.swap_index_tree(index_id, |txn, schema, dbs, _old_db, staging_db| {
                    let def = schema.index_by_id(index_id).ok_or_else(|| {
                        ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0))
                    })?;
                    if let IndexKind::Text { fields } = &def.kind {
                        text::rebuild_sorted(txn, dbs, def.type_id, fields, staging_db)?;
                        write_build_state(txn, dbs, def.id, &BuildState::Ready)?;
                        Ok(())
                    } else {
                        self.rebuild_into_subdb(txn, schema, dbs, def, staging_db)
                    }
                })?;
                mr
            }
            RebuildStrategy::Chunked(chunk_size) => engine.swap_index_tree_chunked(
                index_id,
                chunk_size,
                |txn, _schema, _dbs, def, staging_db| {
                    if let IndexKind::Order { locale, .. } = &def.kind {
                        let cached = self.collators.get_or_build(locale)?;
                        order::write_stamp(txn, staging_db, &cached)?;
                    }
                    Ok(())
                },
                |txn, _schema, dbs, def, staging_db, keys| {
                    for &ek in keys {
                        if let Some(row) = read_packed_row(txn, dbs, ek)? {
                            self.apply_builtin_delta(txn, dbs, def, staging_db, ek, (None, Some(&row)))?;
                        }
                    }
                    Ok(())
                },
                |txn, dbs, idx_id| write_build_state(txn, dbs, idx_id, &BuildState::Ready),
            )?,
            RebuildStrategy::SingleTxn => {
                let ((), mr) = engine.swap_index_tree(index_id, |txn, schema, dbs, _old_db, staging_db| {
                    let def = schema.index_by_id(index_id).ok_or_else(|| {
                        ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0))
                    })?;
                    self.rebuild_into_subdb(txn, schema, dbs, def, staging_db)
                })?;
                mr
            }
        };
        self.clear_build_failures(index_id);
        Ok(mr)
    }

    fn transition_index_state_if_active<C: Clock>(
        &self,
        engine: &Engine<S, C>,
        index_id: IndexId,
        new_state: &BuildState,
    ) -> Result<Option<MaintReceipt>> {
        let committed = engine.run_maintenance_write_opt(|txn, schema, dbs| {
            if schema.index_by_id(index_id).is_none() {
                return Ok(None);
            }
            write_build_state(txn, dbs, index_id, new_state)?;
            Ok(Some(()))
        })?;
        Ok(committed.map(|((), mr)| mr))
    }

    /// Advances watermark-bounded builds (or ping-pong rebuilds) by up to `chunk_size` entities across
    /// the first `Rebuilding` or `Building` index. Returns `true` if work was performed.
    pub fn drive_build_chunk<C: Clock>(&self, engine: &Engine<S, C>, chunk_size: usize) -> Result<bool> {
        Ok(self.drive_build_chunk_with_receipt(engine, chunk_size)?.is_some())
    }

    /// Like `drive_build_chunk`, returning `Some(maint_receipt)` when a chunk or ping-pong rebuild
    /// committed and `None` without bumping `maint_seq` if no `Building`/`Rebuilding` index remains.
    pub fn drive_build_chunk_with_receipt<C: Clock>(
        &self,
        engine: &Engine<S, C>,
        chunk_size: usize,
    ) -> Result<Option<MaintReceipt>> {
        // Fast lock-free RO pre-check so idle calls never acquire the write lock or fsync!
        let mut rebuilding_ids: Vec<IndexId> = Vec::new();
        let mut has_building = false;
        {
            let (ro, schema) = engine.begin_read_pinned()?;
            let dbs = engine.dbs();
            for def in &schema.indexes {
                if matches!(def.kind, IndexKind::Rank { .. }) {
                    continue; // `rank::drain_rank_chunk` finishes these.
                }
                match self.effective_build_state(&ro, engine, &dbs, def)? {
                    BuildState::Rebuilding { .. } => rebuilding_ids.push(def.id),
                    BuildState::Building { .. } => {
                        has_building = true;
                    }
                    BuildState::Ready | BuildState::Degraded { .. } | BuildState::Failed { .. } => {}
                }
            }
        }
        for idx_id in rebuilding_ids {
            match self.rebuild_single_ping_pong(engine, idx_id) {
                Ok(mr) => return Ok(Some(mr)),
                Err(err) if err.code == ErrorCode::UnknownIndex => {
                    // Index was concurrently dropped by `set_schema`; continue to the next rebuilding index!
                    continue;
                }
                Err(err) if is_deterministic_build_failure(err.code) => {
                    self.clear_build_failures(idx_id);
                    return self.transition_index_state_if_active(
                        engine,
                        idx_id,
                        &BuildState::Failed { code: err.code, message: err.message },
                    );
                }
                Err(err) => {
                    let failures = self.record_non_deterministic_failure(idx_id, EntityKey(0));
                    if failures >= MAX_NON_DETERMINISTIC_BUILD_RETRIES {
                        self.clear_build_failures(idx_id);
                        return self.transition_index_state_if_active(
                            engine,
                            idx_id,
                            &BuildState::Degraded { code: err.code, message: err.message },
                        );
                    }
                    return Err(err);
                }
            }
        }
        if !has_building {
            return Ok(None);
        }
        let chunk = chunk_size.max(1);
        let committed = engine.run_maintenance_write_opt(|txn, schema, dbs| {
            for def in &schema.indexes {
                let Some(state) = read_build_state(txn, dbs, def.id)? else {
                    continue;
                };
                let BuildState::Building { built_up_to, high_water } = state else {
                    continue;
                };
                if built_up_to >= high_water {
                    self.clear_build_failures(def.id);
                    write_build_state(txn, dbs, def.id, &BuildState::Ready)?;
                    return Ok(Some(()));
                }

                let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                let after = if built_up_to.0 == 0 { None } else { Some(built_up_to) };
                let batch_keys = scan_type_keys_in_range(txn, dbs, def.type_id, after, Some(high_water), chunk)?;
                if batch_keys.is_empty() {
                    self.clear_build_failures(def.id);
                    write_build_state(txn, dbs, def.id, &BuildState::Ready)?;
                    return Ok(Some(()));
                }

                let last_key = *batch_keys.last().expect("non-empty");
                // Run the chunk inside a savepoint so a UniqueViolation or transient failure rolls
                // back partial writes cleanly before updating `BuildState`.
                let chunk_res: Result<()> = txn.with_savepoint(|sp| {
                    for &ek in &batch_keys {
                        if let Some(row) = read_packed_row(sp, dbs, ek)? {
                            if row.header.is_trashed() {
                                continue;
                            }
                            if let Some(ext) = self.find_external(&def.kind) {
                                let delta = EntityDelta {
                                    key: ek,
                                    type_id: def.type_id,
                                    before: None,
                                    after: Some(row),
                                    changed_fields: def.field_mask(),
                                    liveness_changed: true,
                                };
                                ext.apply_entity_delta(sp, schema, dbs, def, db, &delta)?;
                            } else {
                                self.apply_builtin_delta(sp, dbs, def, db, ek, (None, Some(&row)))?;
                            }
                        }
                    }
                    Ok(())
                });

                match chunk_res {
                    Ok(()) => {
                        self.clear_build_failures(def.id);
                        let next_state = if batch_keys.len() < chunk || last_key >= high_water {
                            BuildState::Ready
                        } else {
                            BuildState::Building { built_up_to: last_key, high_water }
                        };
                        write_build_state(txn, dbs, def.id, &next_state)?;
                    }
                    Err(err) if is_deterministic_build_failure(err.code) => {
                        self.clear_build_failures(def.id);
                        write_build_state(
                            txn,
                            dbs,
                            def.id,
                            &BuildState::Failed { code: err.code, message: err.message },
                        )?;
                    }
                    Err(err) => {
                        let failures = self.record_non_deterministic_failure(def.id, built_up_to);
                        if failures >= MAX_NON_DETERMINISTIC_BUILD_RETRIES {
                            self.clear_build_failures(def.id);
                            write_build_state(
                                txn,
                                dbs,
                                def.id,
                                &BuildState::Degraded { code: err.code, message: err.message },
                            )?;
                        } else {
                            return Err(err);
                        }
                    }
                }
                return Ok(Some(()));
            }
            Ok(None)
        })?;
        Ok(committed.map(|((), mr)| mr))
    }

    /// Drives all watermark-bounded background builds to completion (chunked by `DEFAULT_BUILD_CHUNK`).
    pub fn drain_all_builds<C: Clock>(&self, engine: &Engine<S, C>) -> Result<usize> {
        let mut chunks = 0usize;
        while self.drive_build_chunk(engine, DEFAULT_BUILD_CHUNK)? {
            chunks += 1;
        }
        Ok(chunks)
    }

    /// Rebuilds one index, or all of them without `target`, from scratch into a new tree that then replaces the old
    /// one. After a failure the old tree is still in use.
    ///
    /// Value, order and trigram indexes are built in several commits. A text, rank or vector index is built in one,
    /// which holds the write lock for as long as the build takes.
    pub fn rebuild<C: Clock>(&self, engine: &Engine<S, C>, target: Option<IndexId>) -> Result<usize> {
        Ok(self.rebuild_with_receipt(engine, target)?.0)
    }

    /// Like `rebuild`, also returning the atomic `MaintReceipt` of the commit that swapped the last tree.
    pub fn rebuild_with_receipt<C: Clock>(
        &self,
        engine: &Engine<S, C>,
        target: Option<IndexId>,
    ) -> Result<(usize, MaintReceipt)> {
        if let Some(tid) = target {
            let mr = self.rebuild_single_ping_pong(engine, tid)?;
            return Ok((1, mr));
        }
        let (snap_epoch, index_ids): (u64, Vec<IndexId>) = {
            let (_ro, schema) = engine.begin_read_pinned()?;
            (schema.epoch, schema.indexes.iter().map(|d| d.id).collect())
        };
        let mut count = 0usize;
        let mut last_mr: Option<MaintReceipt> = None;
        for id in index_ids {
            match self.rebuild_single_ping_pong(engine, id) {
                Ok(mr) => {
                    count += 1;
                    last_mr = Some(mr);
                }
                Err(err) if err.code == ErrorCode::UnknownIndex && engine.schema().epoch != snap_epoch => {
                    // Index was concurrently dropped by `set_schema` during a full rebuild.
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        if let Some(mr) = last_mr {
            Ok((count, mr))
        } else {
            let ((), mr) = engine.run_maintenance_write(|_, _, _| Ok(()))?;
            Ok((0, mr))
        }
    }

    /// Differential verifier proving `derived == rebuild(primary)` byte-for-byte for every Ready index!
    ///
    /// Text, trigram, rank and vector entries depend on many rows. They are not compared with a replay of the code
    /// that maintains them, which would repeat its mistakes, but with a computation over all rows. For a text index
    /// it uses temporary files, as a rebuild does.
    pub fn check<C: Clock>(&self, engine: &Engine<S, C>, target: Option<IndexId>) -> Result<CheckReport> {
        let dbs = engine.dbs();
        engine.with_read_pinned_kept(|txn, schema| {
            let mut report = CheckReport::default();

            let mut found_target = false;
            for def in &schema.indexes {
                if let Some(tid) = target
                    && def.id != tid
                {
                    continue;
                }
                found_target = true;
                let state = self.effective_build_state(txn, engine, &dbs, def)?;
                // A rank index that still waits for its scores can be verified like any other.
                if !state.is_ready() && !matches!(def.kind, IndexKind::Rank { .. }) {
                    report.mismatches.push(IndexMismatch {
                        index_id: def.id,
                        index_name: def.name.clone(),
                        detail: format!("index not ready: {state:?}"),
                    });
                    report.checked_indexes += 1;
                    continue;
                }

                let actual_db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?;
                if let Some(ext) = self.find_external(&def.kind) {
                    let mut m = ext.check_index(txn, schema, &dbs, def, actual_db)?;
                    report.mismatches.append(&mut m);
                    report.checked_indexes += 1;
                    continue;
                }
                if let IndexKind::Rank { relations, weighted } = &def.kind {
                    let spec = rank::RankSpec { type_id: def.type_id, relations, weighted: *weighted };
                    let mut m = rank::check_rank(txn, &dbs, actual_db, def.id, &def.name, spec)?;
                    report.mismatches.append(&mut m);
                    report.checked_indexes += 1;
                    continue;
                }
                if matches!(def.kind, IndexKind::Value { .. } | IndexKind::Order { .. }) {
                    let mut m = self.check_per_entity_streaming(txn, &dbs, def, actual_db, 16)?;
                    if let IndexKind::Value { fields, unique: true, .. } = &def.kind
                        && let Some(db) = actual_db
                        && let Some(remaining) = 16usize.checked_sub(m.len())
                    {
                        let mut dup_m =
                            value::check_unique_duplicates(txn, &dbs, db, fields, def.id, &def.name, remaining)?;
                        m.append(&mut dup_m);
                    }
                    report.mismatches.append(&mut m);
                    report.checked_indexes += 1;
                    continue;
                }

                let mut m = match &def.kind {
                    IndexKind::Text { fields } => {
                        let expected = text::sorted_entries(txn, &dbs, def.type_id, fields)?;
                        diff_subdb_against_expected(txn, actual_db, expected, text::same_value, def.id, &def.name, 16)?
                    }
                    IndexKind::Trigram { fields } => {
                        let expected = trigram::expected_entries(txn, &dbs, def.type_id, fields)?.into_iter().map(Ok);
                        let same_bytes = |_: &[u8], expected: &[u8], actual: &[u8]| expected == actual;
                        diff_subdb_against_expected(txn, actual_db, expected, same_bytes, def.id, &def.name, 16)?
                    }
                    _ => vec![IndexMismatch {
                        index_id: def.id,
                        index_name: def.name.clone(),
                        detail: "vector index cannot be verified: no ExternalProjection registered for Vector".into(),
                    }],
                };
                report.mismatches.append(&mut m);
                report.checked_indexes += 1;
            }
            if let Some(tid) = target
                && !found_target
            {
                return Err(ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", tid.0)));
            }
            Ok(report)
        })
    }

    /// O(1)-RAM exact differential check for per-entity projections (`Value` — both unique and
    /// non-unique — and `Order`), proving `actual_db == rebuild(primary)` byte-for-byte without buffering all keys.
    fn check_per_entity_streaming<R: KvRead>(
        &self,
        txn: &R,
        dbs: &SystemDbs,
        def: &IndexDef,
        actual_db: Option<SubDbHandle>,
        max_mismatches: usize,
    ) -> Result<Vec<IndexMismatch>> {
        let max_mismatches = max_mismatches.max(1);
        let synth_handle = SubDbHandle::from_raw(u32::MAX);
        let mut mismatches = Vec::new();
        let mut expected_count = 0u64;
        let mut present_expected_count = 0u64;

        let mut check_expected_kv = |k: &[u8], v: &[u8]| -> Result<()> {
            expected_count += 1;
            let actual = match actual_db {
                Some(db) => txn.get(db, k)?,
                None => None,
            };
            match actual {
                None => {
                    if mismatches.len() < max_mismatches {
                        mismatches.push(IndexMismatch {
                            index_id: def.id,
                            index_name: def.name.clone(),
                            detail: format!(
                                "missing derived key (len={}, tag=0x{:02x})",
                                k.len(),
                                k.first().copied().unwrap_or(0)
                            ),
                        });
                    }
                }
                Some(av) => {
                    present_expected_count += 1;
                    if av.as_ref() != v && mismatches.len() < max_mismatches {
                        mismatches.push(IndexMismatch {
                            index_id: def.id,
                            index_name: def.name.clone(),
                            detail: format!(
                                "value mismatch on key (tag=0x{:02x}, expected {}B, actual {}B)",
                                k.first().copied().unwrap_or(0),
                                v.len(),
                                av.len()
                            ),
                        });
                    }
                }
            }
            Ok(())
        };

        let mut stamp_key: Option<Vec<u8>> = None;
        if let IndexKind::Order { locale, .. } = &def.kind {
            let cached = self.collators.get_or_build(locale)?;
            let mut overlay = MemCheckTxn::new(txn, synth_handle);
            order::write_stamp(&mut overlay, synth_handle, &cached)?;
            for (k, v) in overlay.into_map() {
                check_expected_kv(&k, &v)?;
                stamp_key = Some(k);
            }
        }

        let mut after: Option<EntityKey> = None;
        loop {
            let chunk = elmdb_engine::scan_type_keys_in_range(txn, dbs, def.type_id, after, None, 256)?;
            if chunk.is_empty() {
                break;
            }
            after = chunk.last().copied();
            for ek in chunk {
                let Some(row) = read_packed_row(txn, dbs, ek)? else {
                    continue;
                };
                let mut overlay = MemCheckTxn::new(txn, synth_handle);
                self.apply_builtin_delta(&mut overlay, dbs, def, synth_handle, ek, (None, Some(&row)))?;
                for (k, v) in overlay.into_map() {
                    if stamp_key.as_deref() == Some(k.as_slice()) {
                        continue;
                    }
                    check_expected_kv(&k, &v)?;
                }
            }
        }

        let actual_count = match actual_db {
            Some(db) => txn.entries(db)?,
            None => 0,
        };
        if actual_count != present_expected_count
            && let Some(db) = actual_db
            && mismatches.len() < max_mismatches
        {
            let mut cur = txn.cursor(db)?;
            let mut step = cur.first()?;
            while let Some((ak, _av)) = step {
                if mismatches.len() >= max_mismatches {
                    break;
                }
                let is_stamp = stamp_key.as_deref() == Some(ak.as_ref());
                if !is_stamp {
                    let is_expected_key = if ak.len() >= 9 {
                        let ek = EntityKey::from_be_bytes(ak[ak.len() - 8..].try_into().expect("8"));
                        if let Some(row) = read_packed_row(txn, dbs, ek)?
                            && row.header.type_id == def.type_id
                        {
                            let mut overlay = MemCheckTxn::new(txn, synth_handle);
                            self.apply_builtin_delta(&mut overlay, dbs, def, synth_handle, ek, (None, Some(&row)))?;
                            overlay.into_map().contains_key(ak.as_ref())
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if !is_expected_key {
                        mismatches.push(IndexMismatch {
                            index_id: def.id,
                            index_name: def.name.clone(),
                            detail: format!(
                                "unexpected extra derived key (len={}, tag=0x{:02x})",
                                ak.len(),
                                ak.first().copied().unwrap_or(0)
                            ),
                        });
                    }
                }
                step = cur.next()?;
            }
        }
        if actual_count != expected_count && mismatches.is_empty() {
            mismatches.push(IndexMismatch {
                index_id: def.id,
                index_name: def.name.clone(),
                detail: format!("derived entry count mismatch (expected {expected_count}, actual {actual_count})"),
            });
        }
        Ok(mismatches)
    }

    /// Returns the effective `BuildState` status of every declared index.
    pub fn index_status<C: Clock>(&self, engine: &Engine<S, C>) -> Result<Vec<IndexStatus>> {
        let (txn, schema) = engine.begin_read_pinned()?;
        let dbs = engine.dbs();
        let mut out = Vec::with_capacity(schema.indexes.len());
        for def in &schema.indexes {
            let state = self.effective_build_state(&txn, engine, &dbs, def)?;
            out.push(IndexStatus { index_id: def.id, name: def.name.clone(), state });
        }
        Ok(out)
    }

    /// Streaming sub-DB key/value byte statistics across every declared index (O(1) RAM!).
    pub fn stats<C: Clock>(&self, engine: &Engine<S, C>) -> Result<Vec<ProjectionStats>> {
        engine.with_read_pinned(|txn, schema| {
            let mut out = Vec::with_capacity(schema.indexes.len());
            for def in &schema.indexes {
                let mut entry_count = 0u64;
                let mut key_bytes = 0u64;
                let mut value_bytes = 0u64;
                if let Some(db) = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? {
                    let mut cur = txn.cursor(db)?;
                    let mut step = cur.first()?;
                    while let Some((k, v)) = step {
                        entry_count += 1;
                        key_bytes += k.len() as u64;
                        value_bytes += v.len() as u64;
                        step = cur.next()?;
                    }
                }
                out.push(ProjectionStats {
                    index_id: def.id,
                    name: def.name.clone(),
                    entry_count,
                    key_bytes,
                    value_bytes,
                });
            }
            Ok(out)
        })
    }
}

impl<S: KvStore> ProjectionSink<S> for ProjectionRegistry<S> {
    fn apply_deltas(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        entity_deltas: &[EntityDelta],
        edge_deltas: &[EdgeDelta],
    ) -> Result<()> {
        if entity_deltas.is_empty() && edge_deltas.is_empty() {
            return Ok(());
        }

        // Dispatch coalesced entity deltas via `TypeId` + `FieldMask` / `liveness_changed`.
        for def in &schema.indexes {
            if let IndexKind::Rank { relations, weighted } = &def.kind {
                let state = read_build_state(txn, dbs, def.id)?.unwrap_or(BuildState::Ready);
                if state.is_ready() {
                    let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                    let spec = rank::RankSpec { type_id: def.type_id, relations, weighted: *weighted };
                    rank::apply_deltas(txn, dbs, db, spec, entity_deltas, edge_deltas)?;
                }
                continue;
            }
            let mask = def.field_mask();
            let stores_ext_id = matches!(
                &def.kind,
                IndexKind::Value { store_ext_id: true, .. } | IndexKind::Order { store_ext_id: true, .. }
            );
            let is_covering = matches!(&def.kind, IndexKind::Value { include, .. } if !include.is_empty());
            let mut state_opt: Option<BuildState> = None;

            // Collect matching deltas for this index so unique Value indexes can run two-pass
            // (all removals before all insertions), making intra-batch swaps and destroy+restore order-independent!
            let mut matched: Vec<&EntityDelta> = Vec::new();
            for delta in entity_deltas {
                if delta.type_id != def.type_id {
                    continue;
                }
                let ext_id_changed = stores_ext_id
                    && match (&delta.before, &delta.after) {
                        (Some(b), Some(a)) => b.header.ext_id != a.header.ext_id,
                        _ => false,
                    };
                let extra_presence_changed = is_covering
                    && match (&delta.before, &delta.after) {
                        (Some(b), Some(a)) => b.extra.is_empty() != a.extra.is_empty(),
                        _ => false,
                    };
                if !delta.liveness_changed
                    && !mask.intersects(&delta.changed_fields)
                    && !ext_id_changed
                    && !extra_presence_changed
                {
                    continue;
                }
                let state = match &state_opt {
                    Some(s) => s,
                    None => {
                        let loaded = read_build_state(txn, dbs, def.id)?.unwrap_or(BuildState::Ready);
                        state_opt = Some(loaded);
                        state_opt.as_ref().expect("set")
                    }
                };
                if !state.should_apply_foreground(delta.key) {
                    continue;
                }
                matched.push(delta);
            }
            if matched.is_empty() {
                continue;
            }
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;

            if let IndexKind::Order { locale, .. } = &def.kind {
                let cached = self.collators.get_or_build(locale)?;
                if !order::stamp_matches(txn, db, &cached)? {
                    let hw = max_type_key(txn, dbs, def.type_id)?.unwrap_or(EntityKey(0));
                    write_build_state(
                        txn,
                        dbs,
                        def.id,
                        &BuildState::Rebuilding { built_up_to: EntityKey(0), high_water: hw },
                    )?;
                    continue;
                }
            }

            if let IndexKind::Value { fields, unique: true, store_ext_id, include, preview_field } = &def.kind {
                let spec = value::ValueIndexSpec {
                    db,
                    index_name: &def.name,
                    fields,
                    unique: true,
                    store_ext_id: *store_ext_id,
                    include,
                    preview_field: *preview_field,
                };
                for delta in &matched {
                    value::remove_row(txn, spec, delta.key, Self::live_view(delta.before.as_ref()))?;
                }
                for delta in &matched {
                    value::insert_row(txn, dbs, spec, delta.key, Self::live_view(delta.after.as_ref()))?;
                }
                continue;
            }

            for delta in matched {
                if let Some(ext) = self.find_external(&def.kind) {
                    ext.apply_entity_delta(txn, schema, dbs, def, db, delta)?;
                } else {
                    self.apply_builtin_delta(
                        txn,
                        dbs,
                        def,
                        db,
                        delta.key,
                        (delta.before.as_ref(), delta.after.as_ref()),
                    )?;
                }
            }
        }

        // Dispatch edge deltas to any external edge-driven projections (e.g. Push PageRank).
        if !edge_deltas.is_empty() {
            for def in &schema.indexes {
                if let Some(ext) = self.find_external(&def.kind) {
                    let state = read_build_state(txn, dbs, def.id)?.unwrap_or(BuildState::Ready);
                    if !state.is_ready() {
                        continue;
                    }
                    let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                    for ed in edge_deltas {
                        ext.apply_edge_delta(txn, schema, dbs, def, db, ed)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn on_schema_change(
        &self,
        txn: &mut S::RwTxn,
        schema: &CompiledSchema,
        dbs: &SystemDbs,
        diff: &SchemaDiff,
    ) -> Result<()> {
        // Remove persisted build states and in-memory retry counters for dropped indexes.
        for &removed in &diff.removed_indexes {
            self.clear_build_failures(removed);
        }
        let persisted = list_persisted_state_ids(txn, dbs)?;
        for id in persisted {
            if schema.index_by_id(id).is_none() {
                self.clear_build_failures(id);
                delete_build_state(txn, dbs, id)?;
            }
        }

        // Initialize newly added indexes.
        for &idx_id in &diff.added_indexes {
            let Some(def) = schema.index_by_id(idx_id) else {
                continue;
            };
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            if let Some(ext) = self.find_external(&def.kind) {
                let state = ext.on_index_added(txn, schema, dbs, def, db)?;
                write_build_state(txn, dbs, def.id, &state)?;
                continue;
            }
            if let IndexKind::Rank { relations, weighted } = &def.kind {
                let converge_now = self.build_policy == BuildPolicy::EagerInSchemaChange;
                rank::rebuild_in_txn(txn, dbs, db, def.type_id, relations, *weighted, converge_now)?;
                publish_rank_cells(txn, dbs, def.id)?;
                continue;
            }
            if let IndexKind::Order { locale, .. } = &def.kind {
                let cached = self.collators.get_or_build(locale)?;
                order::write_stamp(txn, db, &cached)?;
            }
            let max_key = max_type_key(txn, dbs, def.type_id)?;
            // Unique indexes enforce a write-time integrity constraint, not a read optimization:
            // always build them eagerly inside `set_schema` so duplicates fail `set_schema` atomically
            // and uniqueness is enforced immediately with zero DeferredWatermark bypass window.
            let effective_policy = if matches!(&def.kind, IndexKind::Value { unique: true, .. }) {
                BuildPolicy::EagerInSchemaChange
            } else {
                self.build_policy
            };
            match (max_key, effective_policy) {
                (None, _) => {
                    write_build_state(txn, dbs, def.id, &BuildState::Ready)?;
                }
                (Some(hw), BuildPolicy::DeferredWatermark) => {
                    write_build_state(
                        txn,
                        dbs,
                        def.id,
                        &BuildState::Building { built_up_to: EntityKey(0), high_water: hw },
                    )?;
                }
                (Some(_), BuildPolicy::EagerInSchemaChange) => {
                    let keys = scan_type_keys(txn, dbs, def.type_id)?;
                    for ek in keys {
                        if let Some(row) = read_packed_row(txn, dbs, ek)? {
                            self.apply_builtin_delta(txn, dbs, def, db, ek, (None, Some(&row)))?;
                        }
                    }
                    write_build_state(txn, dbs, def.id, &BuildState::Ready)?;
                }
            }
        }
        Ok(())
    }
}

/// Allowlist of deterministic data/schema errors that genuinely fail an index build.
/// Infrastructure and transient errors (`StorageFull`/`MapFull`, `Io`, `ResourceLimit`,
/// `DurabilityFailed`, `Cancelled`, `Poisoned`, etc.) are NOT in this allowlist and propagate
/// so `retry_on_map_full()` can auto-grow and transient failures never poison healthy indexes.
fn is_deterministic_build_failure(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::UniqueViolation
            | ErrorCode::ValidationFailed
            | ErrorCode::InvalidSchema
            | ErrorCode::InvalidArgument
            | ErrorCode::EndpointMismatch
            | ErrorCode::CardinalityViolation
            | ErrorCode::CycleDetected
            | ErrorCode::UnknownType
            | ErrorCode::UnknownField
            | ErrorCode::UnknownRelation
            | ErrorCode::UnknownIndex
    )
}

#[cfg(test)]
mod streaming_check_tests {
    use super::*;
    use elmdb_engine::catalog::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::{CanonicalValue, WireOp};
    use std::collections::BTreeMap;

    #[test]
    fn missing_stamp_requires_rebuild_unless_both_type_and_order_index_are_empty() {
        for (has_rows, has_keys) in [(false, false), (true, false), (false, true), (true, true)] {
            let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
            let eng = Engine::open_with_projections(
                SimKvStore::new(SimKvConfig::default()),
                SimClock::default(),
                Arc::clone(&reg) as _,
            )
            .unwrap();
            let mut ty = RawType::default();
            ty.fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
            ty.indexes.insert(
                "ord".into(),
                RawIndex {
                    kind: RawIndexKind::Order { field: "name".into(), locale: "en".into(), store_ext_id: false },
                },
            );
            eng.set_schema(&RawSchema { types: BTreeMap::from([("Doc".into(), ty)]), relations: BTreeMap::new() })
                .unwrap();
            if has_rows {
                eng.execute_batch(&[WireOp::Create {
                    type_name: "Doc".into(),
                    external_id: Some("a".into()),
                    fields: vec![],
                }])
                .unwrap();
            }
            eng.run_maintenance_write(|txn, schema, _| {
                let db = txn.open_subdb(&schema.indexes[0].tree_name(), DbFlags::DEFAULT)?;
                txn.truncate(db)?;
                if has_keys {
                    txn.put(db, b"old", b"key")?;
                }
                Ok(())
            })
            .unwrap();
            reg.mark_mismatched_order_indexes_rebuilding(&eng).unwrap();
            let (ro, schema) = eng.begin_read_pinned().unwrap();
            let def = &schema.indexes[0];
            let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
            let ready = !has_rows && !has_keys;
            assert_eq!(order::stamp_matches(&ro, db, &reg.collators().get_or_build("en").unwrap()).unwrap(), ready);
            assert_eq!(matches!(read_build_state(&ro, &eng.dbs(), def.id).unwrap(), Some(BuildState::Ready)), ready);
        }
    }

    #[test]
    fn streaming_check_detects_clean_missing_value_mismatch_extra_and_stamp_corruption() {
        let store = SimKvStore::new(SimKvConfig::default());
        let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let eng = Engine::open_with_options(store, SimClock::new(1_000), Arc::clone(&reg) as _, false).unwrap();

        let mut fields = BTreeMap::new();
        fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
        let mut indexes = BTreeMap::new();
        indexes.insert(
            "by_name".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["name".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
        indexes.insert(
            "ord_name".into(),
            RawIndex { kind: RawIndexKind::Order { field: "name".into(), locale: "en-US".into(), store_ext_id: true } },
        );
        let mut types = BTreeMap::new();
        types.insert("Doc".into(), RawType { fields: fields.clone(), indexes, ..Default::default() });
        types.insert("Other".into(), RawType { fields, ..Default::default() });
        eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

        eng.execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d1".into()),
                fields: vec![("name".into(), CanonicalValue::String("alpha".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d2".into()),
                fields: vec![("name".into(), CanonicalValue::String("beta".into()))],
            },
            // Optional missing-field row exercises exact 9-byte `TAG_WITHOUT` / `TAG_MISSING` keys (`ak.len() == 9`).
            WireOp::Create { type_name: "Doc".into(), external_id: Some("d3_missing".into()), fields: vec![] },
            // Trashed row must have zero derived entries.
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d4_trashed".into()),
                fields: vec![("name".into(), CanonicalValue::String("gone".into()))],
            },
            WireOp::Trash { target: elmdb_wire::EntityTarget::ExternalId("d4_trashed".into()) },
            // Second type sharing FieldId(0) exercises `row.header.type_id == def.type_id`.
            WireOp::Create {
                type_name: "Other".into(),
                external_id: Some("o1".into()),
                fields: vec![("name".into(), CanonicalValue::String("other".into()))],
            },
        ])
        .unwrap();

        // 1. Clean Value + Order check.
        let clean = reg.check(&eng, None).unwrap();
        assert!(clean.is_ok(), "expected clean report, got {clean:?}");
        assert_eq!(clean.checked_indexes, 2);

        let sc = eng.schema();
        let val_def = sc.indexes.iter().find(|i| i.name == "by_name").unwrap().clone();
        let ord_def = sc.indexes.iter().find(|i| i.name == "ord_name").unwrap().clone();
        let other_ek = eng.get_row("o1").unwrap().unwrap().key;
        let trashed_ek = eng.get_row("d4_trashed").unwrap().unwrap().key;

        // 1b. `actual_db == None` with `expected_count > 0` reports missing derived keys.
        {
            let (ro, _) = eng.begin_read_pinned().unwrap();
            let none_res = reg.check_per_entity_streaming(&ro, &eng.dbs(), &val_def, None, 16).unwrap();
            assert_eq!(none_res.len(), 3);
            assert!(none_res.iter().all(|m| m.detail.contains("missing derived key")));
        }

        // 2. Corrupt Value posting value bytes -> detects value mismatch (without false extra-key duplicate).
        let first_val_key: Vec<u8> = {
            let (ro, _) = eng.begin_read_pinned().unwrap();
            let db = ro.open_subdb_existing(&val_def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
            let mut cur = ro.cursor(db).unwrap();
            cur.first().unwrap().unwrap().0.into_owned()
        };
        eng.run_maintenance_write(|tx, _, _| {
            let db = tx.open_subdb(&val_def.tree_name(), DbFlags::DEFAULT)?;
            tx.put(db, &first_val_key, b"WRONG_EXT_ID")?;
            Ok(())
        })
        .unwrap();
        let rep_val = reg.check(&eng, Some(val_def.id)).unwrap();
        assert!(!rep_val.is_ok());
        assert_eq!(rep_val.mismatches.len(), 1);
        assert!(rep_val.mismatches[0].detail.contains("value mismatch"));

        // 3. Delete Value key -> detects missing derived key.
        eng.run_maintenance_write(|tx, _, _| {
            let db = tx.open_subdb(&val_def.tree_name(), DbFlags::DEFAULT)?;
            tx.del(db, &first_val_key)?;
            Ok(())
        })
        .unwrap();
        let rep_miss = reg.check(&eng, Some(val_def.id)).unwrap();
        assert!(!rep_miss.is_ok());
        assert_eq!(rep_miss.mismatches.len(), 1);
        assert!(rep_miss.mismatches[0].detail.contains("missing derived key"));

        // 4. Rebuild Value clean, then inject spurious short, bogus-ek, cross-type (`Other`), and
        // trashed-entity extra keys -> detects all 4 without flagging the valid 9-byte `d3_missing` key!
        reg.rebuild(&eng, Some(val_def.id)).unwrap();
        let val_def_after = eng.schema().indexes.iter().find(|i| i.name == "by_name").unwrap().clone();
        let mut other_tag_key = vec![0x02u8];
        other_tag_key.extend_from_slice(&other_ek.to_be_bytes());
        let mut trashed_tag_key = vec![0x02u8];
        trashed_tag_key.extend_from_slice(&trashed_ek.to_be_bytes());
        eng.run_maintenance_write(|tx, _, _| {
            let db = tx.open_subdb(&val_def_after.tree_name(), DbFlags::DEFAULT)?;
            tx.put(db, &[0x01, 0x99], b"short")?;
            tx.put(db, &[0x01, 0x05, 0x61, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x99, 0x99], b"bogus")?;
            tx.put(db, &other_tag_key, b"o1")?;
            tx.put(db, &trashed_tag_key, b"d4_trashed")?;
            Ok(())
        })
        .unwrap();
        let rep_extra = reg.check(&eng, Some(val_def.id)).unwrap();
        assert!(!rep_extra.is_ok());
        assert_eq!(
            rep_extra.mismatches.len(),
            4,
            "must flag exactly the 4 extra keys and keep valid 9-byte TAG_WITHOUT clean: {:?}",
            rep_extra.mismatches
        );
        assert!(rep_extra.mismatches.iter().all(|m| m.detail.contains("unexpected extra derived key")));

        // 4b. Inject 1 extra key into `ord_name` (which has `[0x00]` stamp) -> must flag ONLY the 1 extra
        // key (never `[0x00]`, killing `if !is_stamp` mutant!).
        eng.run_maintenance_write(|tx, _, _| {
            let db = tx.open_subdb(&ord_def.tree_name(), DbFlags::DEFAULT)?;
            tx.put(db, &[0x01, 0x99], b"extra-ord")?;
            Ok(())
        })
        .unwrap();
        let rep_ord_extra = reg.check(&eng, Some(ord_def.id)).unwrap();
        assert!(!rep_ord_extra.is_ok());
        assert_eq!(rep_ord_extra.mismatches.len(), 1);
        assert!(rep_ord_extra.mismatches[0].detail.contains("unexpected extra derived key"));
        eng.run_maintenance_write(|tx, _, _| {
            let db = tx.open_subdb(&ord_def.tree_name(), DbFlags::DEFAULT)?;
            tx.del(db, &[0x01, 0x99])?;
            Ok(())
        })
        .unwrap();

        // 5. Corrupt Order stamp bytes, then delete Order stamp -> `check()` detects not-ready
        // and `check_per_entity_streaming` directly detects both value mismatch and missing stamp!
        eng.run_maintenance_write(|tx, _, _| {
            let db = tx.open_subdb(&ord_def.tree_name(), DbFlags::DEFAULT)?;
            tx.put(db, &[0x00], b"bad-stamp")?;
            Ok(())
        })
        .unwrap();
        let rep_stamp_bad = reg.check(&eng, Some(ord_def.id)).unwrap();
        assert!(!rep_stamp_bad.is_ok());
        {
            let (ro, _) = eng.begin_read_pinned().unwrap();
            let actual_db = ro.open_subdb_existing(&ord_def.tree_name(), DbFlags::DEFAULT).unwrap();
            let direct_bad = reg.check_per_entity_streaming(&ro, &eng.dbs(), &ord_def, actual_db, 16).unwrap();
            assert!(direct_bad.iter().any(|m| m.detail.contains("value mismatch")));
        }

        eng.run_maintenance_write(|tx, _, _| {
            let db = tx.open_subdb(&ord_def.tree_name(), DbFlags::DEFAULT)?;
            tx.del(db, &[0x00])?;
            Ok(())
        })
        .unwrap();
        let rep_stamp_miss = reg.check(&eng, Some(ord_def.id)).unwrap();
        assert!(!rep_stamp_miss.is_ok());
        {
            let (ro, _) = eng.begin_read_pinned().unwrap();
            let actual_db = ro.open_subdb_existing(&ord_def.tree_name(), DbFlags::DEFAULT).unwrap();
            let direct_miss = reg.check_per_entity_streaming(&ro, &eng.dbs(), &ord_def, actual_db, 16).unwrap();
            assert!(direct_miss.iter().any(|m| m.detail.contains("missing derived key")));
        }
    }

    #[test]
    fn stage3b_streaming_unique_value_check_detects_main_and_hash_duplicates_without_abort() {
        let store = SimKvStore::new(SimKvConfig::default());
        let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let eng = Engine::open_with_options(store, SimClock::new(1_000), reg.clone() as _, false).unwrap();

        let schema = RawSchema {
            types: BTreeMap::from([(
                "Doc".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "code".into(),
                        RawField { kind: RawFieldKind::String, optional: true, nullable: false },
                    )]),
                    indexes: BTreeMap::from([(
                        "u_code".into(),
                        RawIndex {
                            kind: RawIndexKind::Value {
                                fields: vec!["code".into()],
                                unique: true,
                                store_ext_id: true,
                                include: vec![],
                                preview_field: None,
                            },
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        eng.set_schema(&schema).unwrap();
        let long_val = "L".repeat(600);
        eng.execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d1".into()),
                fields: vec![("code".into(), CanonicalValue::String("alpha".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d2".into()),
                fields: vec![("code".into(), CanonicalValue::String("beta".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d3".into()),
                fields: vec![("code".into(), CanonicalValue::String(long_val.clone()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d4".into()),
                fields: vec![("code".into(), CanonicalValue::String("M".repeat(600)))],
            },
        ])
        .unwrap();

        let idx_def = eng.schema().indexes[0].clone();
        let f_code = eng.schema().type_by_name("Doc").unwrap().field_by_name("code").unwrap().id;
        assert!(reg.check(&eng, Some(idx_def.id)).unwrap().is_ok());

        // Inject a duplicate short value directly into primary + index (`d2` -> "alpha"):
        // `check()` MUST NOT abort with UniqueViolation and MUST report a duplicate mismatch!
        let k2 = eng.get_row("d2").unwrap().unwrap().key;
        let k4 = eng.get_row("d4").unwrap().unwrap().key;
        eng.run_maintenance_write(|tx, _sc, dbs| {
            let db = tx.open_subdb(&idx_def.tree_name(), DbFlags::DEFAULT)?;
            let mut r2 = read_packed_row(tx, dbs, k2)?.unwrap();
            let old_r2 = r2.clone();
            r2.fields.insert(f_code, CanonicalValue::String("alpha".into()));
            let enc2 = elmdb_engine::row::encode_row(&r2)?;
            tx.put(dbs.entities, &k2.to_ne_bytes(), &enc2.row_bytes)?;
            let spec_non_unique = value::ValueIndexSpec {
                db,
                index_name: &idx_def.name,
                fields: &[f_code],
                unique: false,
                store_ext_id: true,
                include: &[],
                preview_field: None,
            };
            value::apply_delta(tx, dbs, spec_non_unique, k2, Some(&old_r2), Some(&r2))?;
            Ok(())
        })
        .unwrap();
        let rep_main = reg.check(&eng, Some(idx_def.id)).unwrap();
        assert!(!rep_main.is_ok());
        assert!(
            rep_main.mismatches.iter().any(|m| m.detail.contains("duplicate unique key in TAG_MAIN")),
            "expected TAG_MAIN duplicate mismatch, got {:?}",
            rep_main.mismatches
        );

        // Now restore `d2` and inject a duplicate long value (`d4` -> `long_val`) + TAG_UNIQUE_HASH entry:
        eng.run_maintenance_write(|tx, _sc, dbs| {
            let db = tx.open_subdb(&idx_def.tree_name(), DbFlags::DEFAULT)?;
            let mut r2 = read_packed_row(tx, dbs, k2)?.unwrap();
            let old_r2 = r2.clone();
            r2.fields.insert(f_code, CanonicalValue::String("beta".into()));
            let enc2 = elmdb_engine::row::encode_row(&r2)?;
            tx.put(dbs.entities, &k2.to_ne_bytes(), &enc2.row_bytes)?;
            let spec = value::ValueIndexSpec {
                db,
                index_name: &idx_def.name,
                fields: &[f_code],
                unique: true,
                store_ext_id: true,
                include: &[],
                preview_field: None,
            };
            value::apply_delta(tx, dbs, spec, k2, Some(&old_r2), Some(&r2))?;

            let mut r4 = read_packed_row(tx, dbs, k4)?.unwrap();
            let old_r4 = r4.clone();
            r4.fields.insert(f_code, CanonicalValue::String(long_val.clone()));
            let enc4 = elmdb_engine::row::encode_row(&r4)?;
            tx.put(dbs.entities, &k4.to_ne_bytes(), &enc4.row_bytes)?;
            value::remove_row(tx, spec, k4, Some(&old_r4))?;
            // Insert TAG_LONG + duplicate TAG_UNIQUE_HASH bypassing uniqueness enforcement.
            let mut synth = MemCheckTxn::new(tx, SubDbHandle::from_raw(u32::MAX));
            let synth_spec = value::ValueIndexSpec { db: SubDbHandle::from_raw(u32::MAX), ..spec };
            value::insert_row(&mut synth, dbs, synth_spec, k4, Some(&r4))?;
            for (k, v) in synth.into_map() {
                tx.put(db, &k, &v)?;
            }
            Ok(())
        })
        .unwrap();
        let rep_hash = reg.check(&eng, Some(idx_def.id)).unwrap();
        assert!(!rep_hash.is_ok());
        assert!(
            rep_hash.mismatches.iter().any(|m| m.detail.contains("duplicate unique value in TAG_UNIQUE_HASH")),
            "expected TAG_UNIQUE_HASH duplicate mismatch, got {:?}",
            rep_hash.mismatches
        );

        // Also inject 16 stray keys so `check_per_entity_streaming` fills the 16-mismatch cap,
        // verifying `checked_sub` leaves 0 remaining and total mismatches stays strictly capped at 16.
        eng.run_maintenance_write(|tx, _sc, _dbs| {
            let db = tx.open_subdb(&idx_def.tree_name(), DbFlags::DEFAULT)?;
            for i in 0u8..16 {
                tx.put(db, &[0xFE, i], b"stray")?;
            }
            Ok(())
        })
        .unwrap();
        let rep_capped = reg.check(&eng, Some(idx_def.id)).unwrap();
        assert_eq!(rep_capped.mismatches.len(), 16, "total mismatches must cap at 16: {:?}", rep_capped.mismatches);
    }

    #[test]
    fn check_finds_a_miscount_that_the_write_code_makes_on_every_insert() {
        use elmdb_engine::{Engine, RawSchema};
        use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
        use elmdb_wire::{CanonicalValue, WireOp};

        let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let store = SimKvStore::new(SimKvConfig::default());
        let engine = Engine::open_with_projections(store, SimClock::new(1), Arc::clone(&registry) as _).unwrap();
        let schema: RawSchema = serde_json::from_value(serde_json::json!({
            "types": {"Note": {"fields": {"text": {"type": "string"}}, "indexes": {
                "words": {"kind": "text", "fields": [["text", 100]]},
                "parts": {"kind": "trigram", "fields": ["text"]},
            }}},
            "relations": {},
        }))
        .unwrap();
        engine.set_schema(&schema).unwrap();
        let create = |name: &str| WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(name.into()),
            fields: vec![("text".into(), CanonicalValue::String("some words".into()))],
        };
        let mismatches = |index: &str| {
            let id = engine.schema().indexes.iter().find(|def| def.name == index).unwrap().id;
            registry.check(&engine, Some(id)).unwrap().mismatches
        };
        crate::state::MISCOUNT_WRITES.set(true);
        engine.execute_batch(&[create("a"), create("b")]).unwrap();
        let (words, parts) = (mismatches("words"), mismatches("parts"));
        crate::state::MISCOUNT_WRITES.set(false);
        assert!(!words.is_empty(), "the text index counts more documents than there are");
        assert!(!parts.is_empty(), "the trigram index counts more documents than there are");

        registry.rebuild(&engine, None).unwrap();
        assert_eq!((mismatches("words"), mismatches("parts")), (vec![], vec![]));
    }

    #[test]
    fn m7c_on_schema_change_clears_build_failures_for_removed_indexes() {
        use std::collections::BTreeMap;

        use elmdb_engine::{Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
        use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};

        let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::DeferredWatermark));
        let eng = Engine::open_with_projections(
            SimKvStore::new(SimKvConfig::default()),
            SimClock::new(100),
            Arc::clone(&reg) as _,
        )
        .unwrap();

        let with_idx = RawSchema {
            types: BTreeMap::from([(
                "Doc".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "code".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    indexes: BTreeMap::from([(
                        "by_code".into(),
                        RawIndex {
                            kind: RawIndexKind::Value {
                                fields: vec!["code".into()],
                                unique: false,
                                store_ext_id: true,
                                include: vec![],
                                preview_field: None,
                            },
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        eng.set_schema(&with_idx).unwrap();
        let idx_id = eng.schema().indexes[0].id;
        assert_eq!(reg.record_non_deterministic_failure(idx_id, EntityKey(0)), 1);
        assert_eq!(reg.record_non_deterministic_failure(idx_id, EntityKey(0)), 2);

        // Dropping `by_code` via `set_schema` must clear `build_failures` for `idx_id`!
        let without_idx = RawSchema {
            types: BTreeMap::from([(
                "Doc".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "code".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            )]),
            relations: BTreeMap::new(),
        };
        eng.set_schema(&without_idx).unwrap();
        assert!(
            !reg.build_failures.lock().contains_key(&(idx_id, EntityKey(0))),
            "dropping an index must purge stale non-deterministic build_failures entries"
        );

        // Also exercise `clear_all_build_failures()` directly in `--lib` unit tests.
        assert_eq!(reg.record_non_deterministic_failure(idx_id, EntityKey(99)), 1);
        reg.clear_all_build_failures();
        assert!(
            reg.build_failures.lock().is_empty(),
            "clear_all_build_failures must wipe all cached build failure entries"
        );
    }
}
