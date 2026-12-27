use super::*;

/// Per-flush accumulator that folds multiple mutations to the same entity/edge into one delta.
#[derive(Default)]
pub(super) struct DeltaBatch {
    pub(super) entities: BTreeMap<EntityKey, EntityDelta>,
    pub(super) edges: BTreeMap<RelKey, EdgeDelta>,
    edge_endpoint_types: FxHashMap<RelKey, (Option<TypeId>, Option<TypeId>)>,
}

impl DeltaBatch {
    pub(super) fn record_entity(
        &mut self,
        key: EntityKey,
        type_id: TypeId,
        before: Option<Arc<PackedRow>>,
        mut after: Option<Arc<PackedRow>>,
        changed_fields: FieldMask,
        liveness_changed: bool,
    ) {
        match self.entities.get_mut(&key) {
            Some(existing) => {
                if existing.before.is_none() && after.is_none() {
                    // Created and destroyed in the same transaction -> net no-op.
                    self.entities.remove(&key);
                } else {
                    if let (Some(eb), Some(nb)) = (&mut existing.before, before.as_ref()) {
                        for (&fid, val) in &nb.fields {
                            if !existing.changed_fields.contains(fid) && !eb.fields.contains_key(&fid) {
                                Arc::make_mut(eb).fields.insert(fid, val.clone());
                            }
                        }
                    }
                    // A partial patch leaves untouched spills in storage. Move
                    // earlier changes forward instead of decoding the blob again.
                    // A later explicit unset always wins.
                    if let Some(next) = &mut after
                        // mutant-skip: replace < with <= in DeltaBatch::record_entity
                        // A row with all its fields gains nothing: a field that the earlier change left and this
                        // row lacks was removed by this change, which then names it in `changed_fields`.
                        && next.fields.len() < usize::from(next.header.field_count)
                        && let Some(previous) = existing.after.take()
                    {
                        for (fid, value) in Arc::unwrap_or_clone(previous).fields {
                            if existing.changed_fields.contains(fid)
                                && !changed_fields.contains(fid)
                                && !next.fields.contains_key(&fid)
                            {
                                Arc::make_mut(next).fields.insert(fid, value);
                            }
                        }
                    }
                    existing.changed_fields.union_with(&changed_fields);
                    existing.liveness_changed |= liveness_changed;
                    existing.after = after;
                }
            }
            None => {
                if before.is_some() || after.is_some() {
                    self.entities
                        .insert(key, EntityDelta { key, type_id, before, after, changed_fields, liveness_changed });
                }
            }
        }
    }

    pub(super) fn record_edge(
        &mut self,
        key: RelKey,
        kind: RelKindId,
        before: Option<PackedEdge>,
        after: Option<PackedEdge>,
        endpoint_types: (Option<TypeId>, Option<TypeId>),
    ) {
        match self.edges.get_mut(&key) {
            Some(existing) => {
                if existing.before.is_none() && after.is_none() {
                    // Linked and unlinked in the same transaction -> net no-op.
                    self.edges.remove(&key);
                    self.edge_endpoint_types.remove(&key);
                } else {
                    existing.after = after;
                    let entry = self.edge_endpoint_types.entry(key).or_default();
                    entry.0 = endpoint_types.0.or(entry.0);
                    entry.1 = endpoint_types.1.or(entry.1);
                }
            }
            None => {
                if before.is_some() || after.is_some() {
                    self.edges.insert(key, EdgeDelta { key, kind, before, after });
                    self.edge_endpoint_types.insert(key, endpoint_types);
                }
            }
        }
    }

    /// Derive masks only when a hook or summary consumes the coalesced
    /// deltas. A rollback or net no-op never needs to scan unrelated rows.
    fn touched_types(&self) -> TypeMask {
        let mut types = TypeMask::empty();
        for d in self.entities.values() {
            types.insert(d.type_id);
        }
        for &(source, target) in self.edge_endpoint_types.values() {
            for ty in [source, target].into_iter().flatten() {
                types.insert(ty);
            }
        }
        types
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entities.is_empty() && self.edges.is_empty()
    }
}

// Projection sinks accept slices. Reuse the contiguous copies of the edges for one of
// the two accumulators instead of cloning every changed value again. The rows of entities are shared.
#[derive(Default)]
struct AppliedDeltas {
    entities: Vec<EntityDelta>,
    edges: Vec<EdgeDelta>,
}

/// Whether both accumulators hold the same change of an entity, as they do until a hook takes its round.
fn same_change(round: Option<&EntityDelta>, total: Option<&EntityDelta>) -> bool {
    let same_row = |a: &Option<Arc<PackedRow>>, b: &Option<Arc<PackedRow>>| match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (a, b) => a.is_none() && b.is_none(),
    };
    match (round, total) {
        (Some(a), Some(b)) => {
            same_row(&a.before, &b.before)
                && same_row(&a.after, &b.after)
                && a.changed_fields == b.changed_fields
                && a.liveness_changed == b.liveness_changed
        }
        (a, b) => a.is_none() && b.is_none(),
    }
}

type EdgeImage = (EdgeDelta, (Option<TypeId>, Option<TypeId>));

/// Only the first image of a key is observable on rollback. Store absence
/// inline so creating a large batch does not reserve a row-sized slot per key.
#[derive(Default)]
struct BatchUndo {
    entities: FxHashMap<EntityKey, Option<Box<EntityDelta>>>,
    edges: FxHashMap<RelKey, Option<Box<EdgeImage>>>,
}

impl BatchUndo {
    fn entity(&mut self, batch: &DeltaBatch, key: EntityKey) {
        self.entities.entry(key).or_insert_with(|| batch.entities.get(&key).cloned().map(Box::new));
    }

    fn edge(&mut self, batch: &DeltaBatch, key: RelKey) {
        self.edges.entry(key).or_insert_with(|| {
            batch.edges.get(&key).map(|edge| Box::new((edge.clone(), batch.edge_endpoint_types[&key])))
        });
    }

    /// A flush or hook round consumes even keys untouched in this savepoint.
    fn capture(&mut self, batch: &DeltaBatch) {
        for &key in batch.entities.keys() {
            self.entity(batch, key);
        }
        for &key in batch.edges.keys() {
            self.edge(batch, key);
        }
    }

    fn merge(&mut self, child: Self) {
        for (key, before) in child.entities {
            self.entities.entry(key).or_insert(before);
        }
        for (key, before) in child.edges {
            self.edges.entry(key).or_insert(before);
        }
    }

    fn restore(self, batch: &mut DeltaBatch) {
        if self.entities.is_empty() && self.edges.is_empty() {
            return;
        }
        for (key, before) in self.entities {
            if let Some(delta) = before {
                batch.entities.insert(key, *delta);
            } else {
                batch.entities.remove(&key);
            }
        }
        for (key, before) in self.edges {
            if let Some(image) = before {
                let (edge, endpoints) = *image;
                batch.edges.insert(key, edge);
                batch.edge_endpoint_types.insert(key, endpoints);
            } else {
                batch.edges.remove(&key);
                batch.edge_endpoint_types.remove(&key);
            }
        }
    }
}

#[derive(Default)]
pub(super) struct SavepointMark {
    depth: u32,
    dirty: bool,
    written_indexes: usize,
    // An active round is immutable. A savepoint keeps its identity, never a copy of its rows.
    active_round: Option<Arc<DeltaBatch>>,
    pending: BatchUndo,
    round: BatchUndo,
    total: BatchUndo,
}

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Executes a binary `elmdb-wire` batch frame in one atomic commit.
    pub fn execute_wire_batch(&self, frame: &[u8]) -> Result<BatchOutcome> {
        let decoded = decode_batch(frame)?;
        self.execute_batch_with_flags(&decoded.ops, decoded.return_flags)
    }

    /// Executes a slice of `WireOp`s (supporting `EntityTarget::BatchSlot` intra-batch refs)
    /// in one atomic commit through `CommitPipeline` -> `ProjectionSink` -> `beforeCommit` cascade.
    pub fn execute_batch(&self, ops: &[WireOp]) -> Result<BatchOutcome> {
        self.execute_batch_with_flags(ops, CommitReturnFlags::RESULTS.union(CommitReturnFlags::FULL_CHANGESET))
    }

    pub fn execute_batch_with_flags(&self, ops: &[WireOp], flags: CommitReturnFlags) -> Result<BatchOutcome> {
        let (txn, schema) = self.begin_write_with_fresh_schema()?;
        let (txn, _writer_guard) = txn.into_parts();
        let prev_commit_seq = read_commit_seq(&txn, &self.dbs)?;
        let commit_seq = self.next_commit_seq(&txn)?;
        let reads_from = txn.reads_from_seq().unwrap_or(prev_commit_seq);
        let now_ms = self.clock.now_ms();

        let mut ctx = TxnCtx {
            engine: EngineRef::Borrowed(self),
            txn,
            _writer_guard,
            schema,
            prev_commit_seq,
            phase: elmdb_storage::UnitPhase::Writing { reads_from, commit_seq },
            now_ms,
            dirty: false,
            total_deltas: DeltaBatch::default(),
            round_deltas: DeltaBatch::default(),
            active_hook_deltas: None,
            pending_deltas: DeltaBatch::default(),
            saved_marks: Vec::new(),
            hooks_invoked: false,
            written_indexes: Vec::new(),
        };

        let mut batch_slots: Vec<(EntityKey, String)> = Vec::new();
        for op in ops {
            ctx.apply_op(op, &mut batch_slots)?;
        }
        ctx.flush_projections()?;
        ctx.run_before_commit_cascade()?;

        let created_ids: Vec<String> = batch_slots.into_iter().map(|(_, id)| id).collect();
        match ctx.finish_and_commit(flags.contains(CommitReturnFlags::FULL_CHANGESET))? {
            Some((committed_seq, receipt, summary_out)) => {
                Ok(BatchOutcome { commit_seq: committed_seq, receipt, created_ids, summary: summary_out })
            }
            None => {
                let (current_seq, txnid) = self
                    .store
                    .with_read(|ro| -> Result<(u64, u64)> { Ok((read_commit_seq(ro, &self.dbs)?, ro.txnid())) })?;
                Ok(BatchOutcome {
                    commit_seq: current_seq,
                    receipt: CommitReceipt { txnid },
                    created_ids,
                    summary: None,
                })
            }
        }
    }

    /// Begins an owned `'static` (but `!Send`) write `TxnCtx` for callback-scoped synchronous
    /// `Database::transact(fn)` with native nested savepoints and full read-your-own-writes.
    ///
    /// It takes the writer lock at its first write. That write fails with `WriteConflict` if another writer
    /// has changed the schema or an index, or anything else that this one read, in the meantime.
    pub fn begin_owned_txn(self: &Arc<Self>) -> Result<TxnCtx<'static, S, C>>
    where
        S: 'static,
        C: 'static,
    {
        self.own_txn(true)
    }

    /// Like [`Self::begin_owned_txn`], but waits for the writer lock first and reads the schema under it. For a
    /// caller that is certain to write and has read nothing, so no other writer can make it fail.
    pub fn begin_owned_write_txn(self: &Arc<Self>) -> Result<TxnCtx<'static, S, C>>
    where
        S: 'static,
        C: 'static,
    {
        self.own_txn(false)
    }

    fn own_txn(self: &Arc<Self>, lazy: bool) -> Result<TxnCtx<'static, S, C>>
    where
        S: 'static,
        C: 'static,
    {
        let (txn, schema) = self.begin_write_with_fresh_schema_mode(lazy)?;
        let (txn, _writer_guard) = txn.into_parts();
        let (prev_commit_seq, phase) = match (txn.reads_from_seq(), txn.commit_seq_override()) {
            (Some(read_seq), None) => (0, elmdb_storage::UnitPhase::Reading { read_seq }),
            (rf_opt, _) => {
                let prev = read_commit_seq(&txn, &self.dbs)?;
                let next = self.next_commit_seq(&txn)?;
                (prev, elmdb_storage::UnitPhase::Writing { reads_from: rf_opt.unwrap_or(prev), commit_seq: next })
            }
        };
        let now_ms = self.clock.now_ms();
        Ok(TxnCtx {
            engine: EngineRef::Owned(Arc::clone(self)),
            txn,
            _writer_guard,
            schema,
            prev_commit_seq,
            phase,
            now_ms,
            dirty: false,
            total_deltas: DeltaBatch::default(),
            round_deltas: DeltaBatch::default(),
            active_hook_deltas: None,
            pending_deltas: DeltaBatch::default(),
            saved_marks: Vec::new(),
            hooks_invoked: false,
            written_indexes: Vec::new(),
        })
    }
}

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Executes a synchronous read-modify-write transaction with nested savepoints
    /// and a final bounded `beforeCommit` cascade.
    pub fn transact<T, F>(&self, f: F) -> Result<(T, CommitReceipt)>
    where
        F: FnOnce(&mut TxnCtx<'_, S, C>) -> Result<T>,
    {
        let (txn, schema) = self.begin_write_with_fresh_schema()?;
        let (txn, _writer_guard) = txn.into_parts();
        let prev_commit_seq = read_commit_seq(&txn, &self.dbs)?;
        let commit_seq = self.next_commit_seq(&txn)?;
        let reads_from = txn.reads_from_seq().unwrap_or(prev_commit_seq);
        let now_ms = self.clock.now_ms();

        let mut ctx = TxnCtx {
            engine: EngineRef::Borrowed(self),
            txn,
            _writer_guard,
            schema,
            prev_commit_seq,
            phase: elmdb_storage::UnitPhase::Writing { reads_from, commit_seq },
            now_ms,
            dirty: false,
            total_deltas: DeltaBatch::default(),
            round_deltas: DeltaBatch::default(),
            active_hook_deltas: None,
            pending_deltas: DeltaBatch::default(),
            saved_marks: Vec::new(),
            hooks_invoked: false,
            written_indexes: Vec::new(),
        };

        let value = f(&mut ctx)?;
        ctx.flush_projections()?;
        ctx.run_before_commit_cascade()?;
        match ctx.finish_and_commit(false)? {
            Some((_seq, receipt, _)) => Ok((value, receipt)),
            None => {
                let txnid = self.store.with_read(|ro| -> Result<u64> { Ok(ro.txnid()) })?;
                Ok((value, CommitReceipt { txnid }))
            }
        }
    }

    pub(super) fn next_commit_seq(&self, txn: &S::RwTxn) -> Result<u64> {
        if let Some(seq) = txn.commit_seq_override() {
            return Ok(seq);
        }
        Ok(read_commit_seq(txn, &self.dbs)?.saturating_add(1))
    }
}

impl<'a, S: KvStore, C: Clock> TxnCtx<'a, S, C> {
    pub fn schema(&self) -> &Arc<CompiledSchema> {
        &self.schema
    }

    /// Returns coalesced entity deltas for the current `beforeCommit` hook round (or the whole txn outside hooks).
    pub fn entity_deltas(&self) -> Vec<&EntityDelta> {
        self.active_hook_deltas.as_deref().unwrap_or(&self.total_deltas).entities.values().collect()
    }

    /// Returns coalesced edge deltas for the current `beforeCommit` hook round (or the whole txn outside hooks).
    pub fn edge_deltas(&self) -> Vec<&EdgeDelta> {
        self.active_hook_deltas.as_deref().unwrap_or(&self.total_deltas).edges.values().collect()
    }

    /// Resolves an internal `EntityKey` to its external string ID within this transaction.
    pub fn resolve_ext_id(&self, key: EntityKey) -> Result<Option<String>> {
        let Some(raw) = self.txn.get(self.engine.dbs.entities, &key.to_ne_bytes())? else {
            return Ok(None);
        };
        Ok(Some(decode_row_header(&raw)?.0.ext_id))
    }

    /// Current [`elmdb_storage::UnitPhase`] of this transaction (`Reading` vs `Writing`).
    pub fn phase(&self) -> elmdb_storage::UnitPhase {
        self.phase
    }

    /// Effective sequence number of this unit (`commit_seq` once upgraded, or `read_seq` while reading).
    pub fn commit_seq(&self) -> u64 {
        self.phase.effective_seq()
    }

    /// Pending monotonic commit sequence number, or `None` if this lazy unit has not yet upgraded
    /// to a writer.
    pub fn pending_commit_seq(&self) -> Option<u64> {
        self.phase.pending_commit_seq()
    }

    /// Upgrades a lazy read-to-write unit into a writer transaction on its first write, verifying
    /// tracked read ranges and capturing `(reads_from, prev_commit_seq, commit_seq)` under the
    /// writer lock. No-op once already upgraded or on eager storage backends.
    pub fn ensure_write_ready(&mut self) -> Result<()> {
        if matches!(self.phase, elmdb_storage::UnitPhase::Writing { .. }) {
            return Ok(());
        }
        // `begin_write_with_fresh_schema_mode(true)` always reads `meta["schema_epoch"]` into the
        // lazy unit's tracked MVCC read set, so any concurrent schema-epoch change causes
        // `ensure_write_upgraded()` below to fail with `WriteConflict`.
        self.txn.ensure_write_upgraded()?;
        self.prev_commit_seq = read_commit_seq(&self.txn, &self.engine.dbs)?;
        let commit_seq = self.engine.next_commit_seq(&self.txn)?;
        let reads_from = self.txn.reads_from_seq().unwrap_or(self.prev_commit_seq);
        self.phase = elmdb_storage::UnitPhase::Writing { reads_from, commit_seq };
        Ok(())
    }

    /// Returns `true` if any write (entity, edge, counter, or external mutation) occurred in this transaction.
    pub fn is_dirty(&self) -> bool {
        self.dirty || !self.pending_deltas.is_empty() || !self.total_deltas.is_empty()
    }

    /// Marks this transaction dirty (e.g. after an out-of-band embedding write on `txn_mut()`).
    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    /// Returns a read/write reference to the underlying `S::RwTxn` for RYOW queries and projections.
    pub fn txn(&self) -> &S::RwTxn {
        &self.txn
    }

    /// Returns a mutable reference to the underlying `S::RwTxn` and marks the transaction dirty
    /// so raw sub-DB writes are never silently aborted by `finish_and_commit`.
    pub fn txn_mut(&mut self) -> &mut S::RwTxn {
        self.dirty = true;
        &mut self.txn
    }

    /// Returns a mutable reference to the underlying `S::RwTxn` WITHOUT pre-marking the
    /// transaction dirty (callers MUST call [`Self::mark_dirty`] iff a mutation actually occurred).
    pub fn txn_mut_clean(&mut self) -> &mut S::RwTxn {
        &mut self.txn
    }

    pub fn dbs(&self) -> SystemDbs {
        self.engine.dbs
    }

    /// Writes data that belongs to indexes but not to a row, such as embeddings, as part of this unit.
    ///
    /// Earlier row changes reach the indexes first, so an edit of a source field retires the old
    /// embeddings before `f` stores new ones. `f` returns the indexes it wrote. An error, a panic or an
    /// enclosing rollback undoes the write.
    pub fn write_index_data<F>(&mut self, f: F) -> Result<()>
    where
        F: FnOnce(&mut S::RwTxn, &CompiledSchema, &SystemDbs) -> Result<Vec<IndexId>>,
    {
        self.ensure_write_ready()?;
        self.savepoint(|ctx| {
            ctx.flush_projections()?;
            let written = f(&mut ctx.txn, &ctx.schema, &ctx.engine.dbs)?;
            ctx.dirty |= !written.is_empty();
            ctx.written_indexes.extend(written);
            Ok(())
        })
    }

    /// Atomically increments named counter `name` inside this transaction (rolls back on savepoint/txn abort).
    pub fn next_counter(&mut self, name: &str) -> Result<u64> {
        self.next_counter_bounded(name, u64::MAX)
    }

    /// Atomically increments named counter `name` inside this transaction iff the resulting value
    /// is `<= max_value` (writing nothing and marking nothing dirty when the bound would be exceeded).
    pub fn next_counter_bounded(&mut self, name: &str, max_value: u64) -> Result<u64> {
        self.ensure_write_ready()?;
        let next = next_counter_bounded_in_txn(&mut self.txn, &self.engine.dbs, name, max_value)?;
        self.dirty = true;
        Ok(next)
    }

    /// Reads named counter `name` inside this transaction (full read-your-own-writes).
    pub fn get_counter(&self, name: &str) -> Result<u64> {
        get_counter_in_txn(&self.txn, &self.engine.dbs, name)
    }

    /// Sets named counter `name` inside this transaction (rolls back on savepoint/txn abort).
    pub fn set_counter(&mut self, name: &str, value: u64) -> Result<()> {
        self.ensure_write_ready()?;
        set_counter_in_txn(&mut self.txn, &self.engine.dbs, name, value)?;
        self.dirty = true;
        Ok(())
    }

    /// Executes a batch of wire ops inside an atomic nested savepoint, supporting intra-batch `BatchSlot` refs,
    /// and immediately flushes projections so subsequent reads/queries in the same transaction see fresh indexes.
    /// Any mid-batch or projection error (e.g. `UniqueViolation`) rolls back both the stored writes and the delta accumulators.
    pub fn exec_batch_and_flush(&mut self, ops: &[WireOp]) -> Result<Vec<String>> {
        self.savepoint(|ctx| {
            let mut slots = Vec::new();
            for op in ops {
                ctx.apply_op(op, &mut slots)?;
            }
            Ok(slots.into_iter().map(|(_, ext_id)| ext_id).collect())
        })
    }

    pub(super) fn record_pending_entity(
        &mut self,
        key: EntityKey,
        type_id: TypeId,
        before: Option<PackedRow>,
        after: Option<PackedRow>,
        changed_fields: FieldMask,
        liveness_changed: bool,
    ) {
        if let Some(mark) = self.saved_marks.last_mut() {
            mark.pending.entity(&self.pending_deltas, key);
        }
        let (before, after) = (before.map(Arc::new), after.map(Arc::new));
        self.pending_deltas.record_entity(key, type_id, before, after, changed_fields, liveness_changed);
    }

    pub(super) fn record_pending_edge(
        &mut self,
        key: RelKey,
        kind: RelKindId,
        before: Option<PackedEdge>,
        after: Option<PackedEdge>,
        endpoint_types: (Option<TypeId>, Option<TypeId>),
    ) {
        if let Some(mark) = self.saved_marks.last_mut() {
            mark.pending.edge(&self.pending_deltas, key);
        }
        self.pending_deltas.record_edge(key, kind, before, after, endpoint_types);
    }

    /// Opens a native nested savepoint with an initially empty rollback journal.
    pub fn push_savepoint(&mut self) -> Result<u32> {
        let depth = self.txn.begin_savepoint()?;
        self.saved_marks.push(SavepointMark {
            depth,
            dirty: self.dirty,
            written_indexes: self.written_indexes.len(),
            active_round: self.active_hook_deltas.clone(),
            ..Default::default()
        });
        Ok(depth)
    }

    /// Opens a panic-safe RAII [`SavepointGuard`] that automatically rolls back stored writes and delta state on drop.
    pub fn begin_savepoint_guard(&mut self) -> Result<SavepointGuard<'_, 'a, S, C>> {
        let depth = self.push_savepoint()?;
        Ok(SavepointGuard { ctx: self, depth, armed: true })
    }

    pub(super) fn commit_savepoint_no_flush(&mut self, depth: u32) -> Result<()> {
        let actual = self.txn.savepoint_depth();
        if depth == 0 || depth != actual {
            return Err(elmdb_storage::StorageError::SavepointMismatch { expected: depth, actual }.into());
        }
        if let Err(err) = self.txn.commit_savepoint(depth) {
            self.abort_savepoint(depth);
            return Err(err.into());
        }
        if self.saved_marks.last().is_some_and(|mark| mark.depth == depth)
            && let Some(child) = self.saved_marks.pop()
            && let Some(parent) = self.saved_marks.last_mut()
        {
            parent.pending.merge(child.pending);
            parent.round.merge(child.round);
            parent.total.merge(child.total);
        }
        Ok(())
    }

    /// Commits (merges into parent) the top-most explicit nested savepoint without firing `beforeCommit`.
    /// On any error (after validating `depth`), aborts the savepoint and restores delta/dirty state cleanly.
    pub fn commit_savepoint(&mut self, depth: u32) -> Result<()> {
        let actual = self.txn.savepoint_depth();
        if depth == 0 || depth != actual {
            return Err(elmdb_storage::StorageError::SavepointMismatch { expected: depth, actual }.into());
        }
        // All fallible storage operations must finish inside the child.
        // Coalesce only after release so the parent journals its first image
        // once, even when every scalar edit is a separate successful child.
        let applied = match self.apply_projections() {
            Ok(applied) => applied,
            Err(err) => {
                self.abort_savepoint(depth);
                return Err(err);
            }
        };
        self.commit_savepoint_no_flush(depth)?;
        self.coalesce(applied);
        Ok(())
    }

    /// Rolls back this savepoint and any open descendants, newest first.
    pub fn abort_savepoint(&mut self, depth: u32) {
        if depth == 0 {
            return;
        }
        while self.txn.savepoint_depth() >= depth {
            let d = self.txn.savepoint_depth();
            if self.txn.abort_savepoint(d).is_err() {
                break;
            }
        }
        while self.saved_marks.last().is_some_and(|mark| mark.depth >= depth) {
            let mark = self.saved_marks.pop().expect("checked nonempty stack");
            mark.pending.restore(&mut self.pending_deltas);
            mark.round.restore(&mut self.round_deltas);
            mark.total.restore(&mut self.total_deltas);
            self.active_hook_deltas = mark.active_round;
            self.dirty = mark.dirty;
            self.written_indexes.truncate(mark.written_indexes);
        }
    }

    fn take_round_deltas(&mut self) -> DeltaBatch {
        if let Some(mark) = self.saved_marks.last_mut() {
            mark.round.capture(&self.round_deltas);
        }
        std::mem::take(&mut self.round_deltas)
    }

    /// Takes the current round's pending deltas for a host-driven `beforeCommit` hook round.
    /// Returns `Ok(None)` when no types were touched in the latest round.
    pub fn take_hook_round(&mut self) -> Result<Option<HookRoundSnapshot>> {
        self.flush_projections()?;
        let touched_types = self.round_deltas.touched_types();
        if touched_types.is_empty() {
            return Ok(None);
        }
        let deltas = self.take_round_deltas();
        let entity_deltas: Vec<EntityDelta> = deltas.entities.values().cloned().collect();
        let edge_deltas: Vec<EdgeDelta> = deltas.edges.values().cloned().collect();
        self.active_hook_deltas = Some(Arc::new(deltas));
        Ok(Some(HookRoundSnapshot { commit_seq: self.commit_seq(), touched_types, entity_deltas, edge_deltas }))
    }

    fn matching_rust_hooks(&self, touched_types: &TypeMask) -> Vec<BeforeCommitFn<S, C>> {
        let mut reg = self.engine.hooks.lock();
        let mut callbacks = Vec::new();
        for hook in &mut reg.hooks {
            if hook.filter.resolve(&self.schema).intersects(touched_types) {
                callbacks.push(Arc::clone(&hook.callback));
            }
        }
        callbacks
    }

    /// Runs registered Rust `Engine` `beforeCommit` hooks matching `touched_types` for the current round.
    pub fn run_rust_hooks_for_round(&mut self, touched_types: &TypeMask) -> Result<()> {
        let matching = self.matching_rust_hooks(touched_types);
        for cb in matching {
            self.hooks_invoked = true;
            cb(self)?;
        }
        Ok(())
    }

    /// Returns `true` if any `beforeCommit` hook callback was actually invoked in this transaction attempt.
    pub fn hooks_invoked(&self) -> bool {
        self.hooks_invoked
    }

    /// Clears `active_hook_deltas` at the end of a host-driven hook round.
    pub fn finish_hook_round(&mut self) -> Result<()> {
        self.active_hook_deltas = None;
        self.flush_projections()
    }

    /// Finalizes `meta["commit_seq"]` and commits the root transaction, returning `(commit_seq, receipt, summary)`.
    /// If `is_dirty()` is false, aborts without bumping `commit_seq` or `txnid` and returns `Ok(None)`.
    pub fn finish_and_commit(
        self,
        want_summary: bool,
    ) -> Result<Option<(u64, CommitReceipt, Option<CommitDeltaSummary>)>> {
        Ok(self.finish_and_commit_with_sync(want_summary, false)?.map(|o| (o.commit_seq, o.receipt, o.summary)))
    }

    /// Finalizes `meta["commit_seq"]` and commits the root transaction, sealing durability under the
    /// same `WriterLock` when `force_sync` is `true`. Returns `Ok(None)` when `!is_dirty()`.
    ///
    /// A failed sync does not undo the commit: the outcome then has `durable: false`, and
    /// the caller can wait for its sequence to become durable.
    pub fn finish_and_commit_with_sync(
        mut self,
        want_summary: bool,
        force_sync: bool,
    ) -> Result<Option<TxnCommitOutcome>> {
        self.flush_projections()?;
        if !self.is_dirty() {
            if let Some(poison) = self.txn.unit_poison_error() {
                self.txn.abort();
                return Err(poison.into());
            }
            self.txn.abort();
            return Ok(None);
        }
        self.ensure_write_ready()?;
        let commit_seq = self.commit_seq();
        self.txn.put(self.engine.dbs.meta, META_COMMIT_SEQ_KEY, &commit_seq.to_le_bytes())?;
        let mut written_indexes = std::mem::take(&mut self.written_indexes);
        written_indexes.sort_unstable();
        written_indexes.dedup();
        let index_writes = if written_indexes.is_empty() {
            None
        } else {
            let maint = bump_maint_seq(&mut self.txn, &self.engine.dbs, commit_seq)?;
            Some(IndexWrites { indexes: written_indexes, maint })
        };
        let (receipt, durable, summary) = self.commit_with_summary_and_sync(want_summary, force_sync)?;
        Ok(Some(TxnCommitOutcome { commit_seq, receipt, durable, summary, index_writes }))
    }

    /// Executes a batch of wire ops inside an atomic nested savepoint (without eagerly flushing
    /// projections), supporting intra-batch `BatchSlot` refs. Any failing op rolls back the entire
    /// batch (stored writes and delta accumulators) atomically, including on panic unwind.
    pub fn exec_batch(&mut self, ops: &[WireOp]) -> Result<Vec<String>> {
        let mut guard = self.begin_savepoint_guard()?;
        let mut slots = Vec::new();
        for op in ops {
            guard.apply_op(op, &mut slots)?;
        }
        guard.commit_no_flush()?;
        Ok(slots.into_iter().map(|(_, ext_id)| ext_id).collect())
    }

    pub fn get_row(&self, ext_id: &str) -> Result<Option<StoredRow>> {
        let Some(key_bytes) = self.txn.get(self.engine.dbs.ext_id, ext_id.as_bytes())? else {
            return Ok(None);
        };
        let key = EntityKey(decode_u64_le(&key_bytes, "ext_id")?);
        read_stored_row(&self.txn, &self.schema, &self.engine.dbs, key)
    }

    pub fn get_field(&self, ext_id: &str, field_name: &str) -> Result<Option<CanonicalValue>> {
        read_single_field(&self.txn, &self.schema, &self.engine.dbs, ext_id, field_name)
    }

    pub fn relations_out(&self, ext_id: &str, rel_kind: Option<&str>) -> Result<Vec<StoredEdge>> {
        read_relations_for_ext_id(&self.txn, &self.schema, &self.engine.dbs, TAG_ADJ_OUT, ext_id, rel_kind, None)
    }

    pub fn relations_in(&self, ext_id: &str, rel_kind: Option<&str>) -> Result<Vec<StoredEdge>> {
        read_relations_for_ext_id(&self.txn, &self.schema, &self.engine.dbs, TAG_ADJ_IN, ext_id, rel_kind, None)
    }

    pub fn list_by_type(&self, type_name: &str, include_trashed: bool) -> Result<Vec<StoredRow>> {
        let tdef = self
            .schema
            .type_by_name_any(type_name)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")))?;
        let keys = if include_trashed {
            scan_type_keys(&self.txn, &self.engine.dbs, tdef.id)?
        } else {
            scan_live_type_keys_in_range(&self.txn, &self.engine.dbs, tdef.id, None, None, usize::MAX)?
        };
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(row) = read_stored_row(&self.txn, &self.schema, &self.engine.dbs, key)? {
                out.push(row);
            }
        }
        Ok(out)
    }

    /// The external IDs of all entities of a type, trashed ones included, without decoding their fields.
    pub fn external_ids_by_type(&self, type_name: &str) -> Result<Vec<String>> {
        let tdef = self
            .schema
            .type_by_name_any(type_name)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")))?;
        let dbs = &self.engine.dbs;
        let keys = scan_type_keys(&self.txn, dbs, tdef.id)?;
        let headers = keys.into_iter().map(|key| read_row_header(&self.txn, dbs, key));
        headers.filter_map(|header| header.map(|row| row.map(|row| row.ext_id)).transpose()).collect()
    }

    /// Executes a single `WireOp` atomically inside a native nested savepoint and flushes its
    /// coalesced delta to `ProjectionSink` so subsequent reads inside the same transaction see fresh indexes.
    pub fn exec(&mut self, op: &WireOp) -> Result<Option<String>> {
        self.savepoint(|ctx| {
            let mut slots = Vec::new();
            ctx.apply_op(op, &mut slots)?;
            Ok(slots.into_iter().next().map(|(_, id)| id))
        })
    }

    /// Executes `f` inside a native storage savepoint, rolling back BOTH the stored writes AND
    /// in-memory delta/hook accumulators cleanly on `Err` OR panic unwind.
    pub fn savepoint<T, F>(&mut self, f: F) -> Result<T>
    where
        F: FnOnce(&mut Self) -> Result<T>,
    {
        let mut guard = self.begin_savepoint_guard()?;
        let value = f(&mut guard)?;
        guard.commit()?;
        Ok(value)
    }

    /// Flushes all pending entity and edge deltas into derived projections for RYOW visibility.
    /// Runs `apply_deltas` inside a panic-safe nested savepoint so any projection error (e.g.
    /// `UniqueViolation`) or unwind rolls back partial index updates and preserves `pending_deltas`.
    pub fn flush_projections(&mut self) -> Result<()> {
        let applied = self.apply_projections()?;
        self.coalesce(applied);
        Ok(())
    }

    fn apply_projections(&mut self) -> Result<AppliedDeltas> {
        if self.pending_deltas.is_empty() {
            return Ok(AppliedDeltas::default());
        }
        let applied = AppliedDeltas {
            entities: self.pending_deltas.entities.values().cloned().collect(),
            edges: self.pending_deltas.edges.values().cloned().collect(),
        };
        self.txn.with_savepoint(|txn| {
            retire_stale_retained_embeddings(txn, &self.engine.dbs, &self.schema, &applied.entities)?;
            self.engine.projections.apply_deltas(txn, &self.schema, &self.engine.dbs, &applied.entities, &applied.edges)
        })?;
        Ok(applied)
    }

    fn coalesce(&mut self, applied: AppliedDeltas) {
        if self.pending_deltas.is_empty() {
            return;
        }
        self.dirty = true;
        let batch = std::mem::take(&mut self.pending_deltas);
        if let Some(mark) = self.saved_marks.last_mut() {
            mark.pending.capture(&batch);
            for &key in batch.entities.keys() {
                mark.round.entity(&self.round_deltas, key);
                mark.total.entity(&self.total_deltas, key);
            }
            for &key in batch.edges.keys() {
                mark.round.edge(&self.round_deltas, key);
                mark.total.edge(&self.total_deltas, key);
            }
        }
        // Each row that is still shared here would be copied to add an earlier change to it.
        drop(applied.entities);
        for d in batch.entities.into_values() {
            let (round, total) = (&mut self.round_deltas, &mut self.total_deltas);
            if same_change(round.entities.get(&d.key), total.entities.get(&d.key)) {
                let key = d.key;
                total.entities.remove(&key);
                round.record_entity(key, d.type_id, d.before, d.after, d.changed_fields, d.liveness_changed);
                if let Some(both) = round.entities.get(&key) {
                    total.entities.insert(key, both.clone());
                }
            } else {
                let EntityDelta { key, type_id, before, after, changed_fields, liveness_changed } = d.clone();
                round.record_entity(key, type_id, before, after, changed_fields, liveness_changed);
                total.record_entity(d.key, d.type_id, d.before, d.after, d.changed_fields, d.liveness_changed);
            }
        }
        for e in batch.edges.into_values() {
            self.round_deltas.record_edge(e.key, e.kind, e.before, e.after, batch.edge_endpoint_types[&e.key]);
        }
        for e in applied.edges {
            self.total_deltas.record_edge(e.key, e.kind, e.before, e.after, batch.edge_endpoint_types[&e.key]);
        }
    }

    pub(super) fn run_before_commit_cascade(&mut self) -> Result<()> {
        for round in 0..=MAX_HOOK_ROUNDS {
            let matching = self.matching_rust_hooks(&self.round_deltas.touched_types());
            if matching.is_empty() {
                self.active_hook_deltas = None;
                return Ok(());
            }
            if round == MAX_HOOK_ROUNDS {
                self.active_hook_deltas = None;
                return Err(ElmdbError::new(
                    ErrorCode::HookCycleLimit,
                    format!("beforeCommit hook cascade exceeded {MAX_HOOK_ROUNDS} rounds"),
                ));
            }
            let mut guard = self.begin_savepoint_guard()?;
            let deltas = guard.take_round_deltas();
            guard.active_hook_deltas = Some(Arc::new(deltas));
            for cb in matching {
                guard.hooks_invoked = true;
                if let Err(err) = cb(&mut guard) {
                    guard.active_hook_deltas = None;
                    return Err(err);
                }
            }
            guard.active_hook_deltas = None;
            guard.commit()?;
        }
        Ok(())
    }

    pub(super) fn commit_with_summary_and_sync(
        self,
        want_summary: bool,
        force_sync: bool,
    ) -> Result<(CommitReceipt, bool, Option<CommitDeltaSummary>)> {
        let maint_seq = if want_summary { read_maint_seq(&self.txn, &self.engine.dbs)? } else { 0 };
        let receipt = self.txn.commit()?;
        drop(self._writer_guard);
        // The commit stands even if this sync fails. An error would make the caller repeat it, and would keep
        // the summary from its watches.
        let durable = force_sync && self.engine.store.sync_seq(receipt.txnid).is_ok();
        self.engine.record_verified_schema_seq(self.schema.epoch, receipt.txnid);
        let commit_seq = self.phase.effective_seq();
        let summary = want_summary.then(|| CommitDeltaSummary {
            seq: commit_seq,
            prev_seq: self.prev_commit_seq,
            maint_seq,
            schema_epoch: self.schema.epoch,
            touched_types: self.total_deltas.touched_types(),
            touched_rel_kinds: self
                .total_deltas
                .edges
                .values()
                .map(|e| e.kind)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            entity_deltas: self.total_deltas.entities.into_values().collect(),
            edge_deltas: self.total_deltas.edges.into_values().collect(),
        });
        Ok((receipt, durable, summary))
    }
}
