use super::*;

/// Per-flush accumulator that folds multiple mutations to the same entity/edge into one delta.
#[derive(Clone)]
pub(super) struct DeltaBatch {
    pub(super) entities: BTreeMap<EntityKey, EntityDelta>,
    pub(super) edges: BTreeMap<RelKey, EdgeDelta>,
    edge_endpoint_types: FxHashMap<RelKey, (Option<TypeId>, Option<TypeId>)>,
    touched_types: TypeMask,
    touched_rel_kinds: BTreeSet<RelKindId>,
}

impl DeltaBatch {
    pub(super) fn new() -> Self {
        Self {
            entities: BTreeMap::new(),
            edges: BTreeMap::new(),
            edge_endpoint_types: FxHashMap::default(),
            touched_types: TypeMask::empty(),
            touched_rel_kinds: BTreeSet::new(),
        }
    }

    /// Returns `true` if a create+destroy net no-op removed an entry (so `touched_types` may need recomputation).
    pub(super) fn record_entity(
        &mut self,
        key: EntityKey,
        type_id: TypeId,
        before: Option<PackedRow>,
        after: Option<PackedRow>,
        changed_fields: FieldMask,
        liveness_changed: bool,
    ) -> bool {
        match self.entities.get_mut(&key) {
            Some(existing) => {
                if existing.before.is_none() && after.is_none() {
                    // Created and destroyed in the same transaction -> net no-op.
                    self.entities.remove(&key);
                    true
                } else {
                    if let (Some(eb), Some(nb)) = (&mut existing.before, before.as_ref()) {
                        for (&fid, val) in &nb.fields {
                            if !existing.changed_fields.contains(fid) && !eb.fields.contains_key(&fid) {
                                eb.fields.insert(fid, val.clone());
                            }
                        }
                    }
                    existing.changed_fields.union_with(&changed_fields);
                    existing.liveness_changed |= liveness_changed;
                    existing.after = after;
                    self.touched_types.insert(type_id);
                    false
                }
            }
            None => {
                if before.is_some() || after.is_some() {
                    self.entities
                        .insert(key, EntityDelta { key, type_id, before, after, changed_fields, liveness_changed });
                    self.touched_types.insert(type_id);
                }
                false
            }
        }
    }

    /// Returns `true` if a link+unlink net no-op removed an entry.
    pub(super) fn record_edge(
        &mut self,
        key: RelKey,
        kind: RelKindId,
        before: Option<PackedEdge>,
        after: Option<PackedEdge>,
        endpoint_types: (Option<TypeId>, Option<TypeId>),
    ) -> bool {
        match self.edges.get_mut(&key) {
            Some(existing) => {
                if existing.before.is_none() && after.is_none() {
                    // Linked and unlinked in the same transaction -> net no-op.
                    self.edges.remove(&key);
                    self.edge_endpoint_types.remove(&key);
                    true
                } else {
                    existing.after = after;
                    let entry = self.edge_endpoint_types.entry(key).or_insert((None, None));
                    if let Some(t) = endpoint_types.0 {
                        entry.0 = Some(t);
                        self.touched_types.insert(t);
                    }
                    if let Some(t) = endpoint_types.1 {
                        entry.1 = Some(t);
                        self.touched_types.insert(t);
                    }
                    self.touched_rel_kinds.insert(kind);
                    false
                }
            }
            None => {
                if before.is_some() || after.is_some() {
                    self.edges.insert(key, EdgeDelta { key, kind, before, after });
                    self.edge_endpoint_types.insert(key, endpoint_types);
                    self.touched_rel_kinds.insert(kind);
                    if let Some(t) = endpoint_types.0 {
                        self.touched_types.insert(t);
                    }
                    if let Some(t) = endpoint_types.1 {
                        self.touched_types.insert(t);
                    }
                }
                false
            }
        }
    }

    pub(super) fn recompute_touched(&mut self) {
        let mut types = TypeMask::empty();
        for d in self.entities.values() {
            types.insert(d.type_id);
        }
        let mut rels = BTreeSet::new();
        for (&rk, e) in &self.edges {
            rels.insert(e.kind);
            if let Some(&(src_ty, dst_ty)) = self.edge_endpoint_types.get(&rk) {
                if let Some(t) = src_ty {
                    types.insert(t);
                }
                if let Some(t) = dst_ty {
                    types.insert(t);
                }
            }
        }
        self.touched_types = types;
        self.touched_rel_kinds = rels;
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entities.is_empty() && self.edges.is_empty()
    }
}

/// Append-only undo entry enabling O(1) savepoint push and O(ops_in_savepoint) abort without
/// deep-cloning accumulated `DeltaBatch` maps across `transact()` statements.
pub(super) enum DeltaUndo {
    PendingEntity(EntityKey, Option<EntityDelta>),
    PendingEdge(RelKey, Option<EdgeDelta>, Option<(Option<TypeId>, Option<TypeId>)>),
    RoundEntity(EntityKey, Option<EntityDelta>),
    RoundEdge(RelKey, Option<EdgeDelta>, Option<(Option<TypeId>, Option<TypeId>)>),
    TotalEntity(EntityKey, Option<EntityDelta>),
    TotalEdge(RelKey, Option<EdgeDelta>, Option<(Option<TypeId>, Option<TypeId>)>),
    PendingReplaced(DeltaBatch),
    RoundReplaced(DeltaBatch),
}

pub(super) struct SavepointMark {
    // Only the first image per key can be observed on rollback. PendingReplaced
    // restores whole batches in reverse order, including across nested flushes.
    saved_entities: std::collections::BTreeSet<EntityKey>,
    depth: u32,
    undo_len: usize,
    dirty: bool,
    round_touched_types: TypeMask,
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
            total_deltas: DeltaBatch::new(),
            round_deltas: DeltaBatch::new(),
            active_hook_deltas: None,
            round_touched_types: TypeMask::empty(),
            pending_deltas: DeltaBatch::new(),
            saved_marks: Vec::new(),
            delta_undo: Vec::new(),
            hooks_invoked: false,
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
    pub fn begin_owned_txn(self: &Arc<Self>) -> Result<TxnCtx<'static, S, C>>
    where
        S: 'static,
        C: 'static,
    {
        let (txn, schema) = self.begin_write_with_fresh_schema_mode(true)?;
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
            total_deltas: DeltaBatch::new(),
            round_deltas: DeltaBatch::new(),
            active_hook_deltas: None,
            round_touched_types: TypeMask::empty(),
            pending_deltas: DeltaBatch::new(),
            saved_marks: Vec::new(),
            delta_undo: Vec::new(),
            hooks_invoked: false,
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
            total_deltas: DeltaBatch::new(),
            round_deltas: DeltaBatch::new(),
            active_hook_deltas: None,
            round_touched_types: TypeMask::empty(),
            pending_deltas: DeltaBatch::new(),
            saved_marks: Vec::new(),
            delta_undo: Vec::new(),
            hooks_invoked: false,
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
        self.active_hook_deltas.as_ref().unwrap_or(&self.total_deltas).entities.values().collect()
    }

    /// Returns coalesced edge deltas for the current `beforeCommit` hook round (or the whole txn outside hooks).
    pub fn edge_deltas(&self) -> Vec<&EdgeDelta> {
        self.active_hook_deltas.as_ref().unwrap_or(&self.total_deltas).edges.values().collect()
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

    /// Atomically increments named counter `name` inside this transaction (rolls back on savepoint/txn abort).
    pub fn next_counter(&mut self, name: &str) -> Result<u64> {
        self.next_counter_bounded(name, u64::MAX)
    }

    /// Atomically increments named counter `name` inside this transaction iff the resulting value
    /// is `<= max_value` (never mutating LMDB or marking dirty when the bound would be exceeded).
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
    /// Any mid-batch or projection error (e.g. `UniqueViolation`) rolls back both LMDB writes and delta accumulators.
    pub fn exec_batch_and_flush(&mut self, ops: &[WireOp]) -> Result<Vec<String>> {
        self.savepoint(|ctx| {
            let mut slots = Vec::new();
            for op in ops {
                ctx.apply_op(op, &mut slots)?;
            }
            ctx.flush_projections()?;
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
        if self.saved_marks.last_mut().is_some_and(|mark| mark.saved_entities.insert(key)) {
            self.delta_undo.push(DeltaUndo::PendingEntity(key, self.pending_deltas.entities.get(&key).cloned()));
        }
        let _ = self.pending_deltas.record_entity(key, type_id, before, after, changed_fields, liveness_changed);
    }

    pub(super) fn record_pending_edge(
        &mut self,
        key: RelKey,
        kind: RelKindId,
        before: Option<PackedEdge>,
        after: Option<PackedEdge>,
        endpoint_types: (Option<TypeId>, Option<TypeId>),
    ) {
        if !self.saved_marks.is_empty() {
            self.delta_undo.push(DeltaUndo::PendingEdge(
                key,
                self.pending_deltas.edges.get(&key).cloned(),
                self.pending_deltas.edge_endpoint_types.get(&key).copied(),
            ));
        }
        let _ = self.pending_deltas.record_edge(key, kind, before, after, endpoint_types);
    }

    /// Opens an explicit native LMDB nested savepoint and pushes an O(1) watermark onto the delta undo log.
    pub fn push_savepoint(&mut self) -> Result<u32> {
        let depth = self.txn.begin_savepoint()?;
        self.saved_marks.push(SavepointMark {
            saved_entities: Default::default(),
            depth,
            undo_len: self.delta_undo.len(),
            dirty: self.dirty,
            round_touched_types: self.round_touched_types.clone(),
        });
        Ok(depth)
    }

    /// Opens a panic-safe RAII [`SavepointGuard`] that automatically rolls back LMDB and delta state on drop.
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
        if let Some(pos) = self.saved_marks.iter().rposition(|m| m.depth == depth) {
            self.saved_marks.truncate(pos);
            if self.saved_marks.is_empty() {
                self.delta_undo.clear();
            }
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
        if let Err(err) = self.flush_projections() {
            self.abort_savepoint(depth);
            return Err(err);
        }
        self.commit_savepoint_no_flush(depth)
    }

    /// Aborts (rolls back) the top-most explicit nested savepoint and replays the delta undo log in O(ops).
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
        if let Some(pos) = self.saved_marks.iter().rposition(|m| m.depth == depth) {
            let mark = self.saved_marks.swap_remove(pos);
            self.saved_marks.truncate(pos);
            let mut round_touched_dirty = false;
            for entry in self.delta_undo.drain(mark.undo_len..).rev() {
                match entry {
                    DeltaUndo::PendingEntity(k, prev) => match prev {
                        Some(d) => {
                            self.pending_deltas.entities.insert(k, d);
                        }
                        None => {
                            self.pending_deltas.entities.remove(&k);
                        }
                    },
                    DeltaUndo::PendingEdge(k, prev, prev_ep) => {
                        match prev {
                            Some(e) => {
                                self.pending_deltas.edges.insert(k, e);
                            }
                            None => {
                                self.pending_deltas.edges.remove(&k);
                            }
                        }
                        match prev_ep {
                            Some(ep) => {
                                self.pending_deltas.edge_endpoint_types.insert(k, ep);
                            }
                            None => {
                                self.pending_deltas.edge_endpoint_types.remove(&k);
                            }
                        }
                    }
                    DeltaUndo::RoundEntity(k, prev) => {
                        round_touched_dirty = true;
                        match prev {
                            Some(d) => {
                                self.round_deltas.entities.insert(k, d);
                            }
                            None => {
                                self.round_deltas.entities.remove(&k);
                            }
                        }
                    }
                    DeltaUndo::RoundEdge(k, prev, prev_ep) => {
                        round_touched_dirty = true;
                        match prev {
                            Some(e) => {
                                self.round_deltas.edges.insert(k, e);
                            }
                            None => {
                                self.round_deltas.edges.remove(&k);
                            }
                        }
                        match prev_ep {
                            Some(ep) => {
                                self.round_deltas.edge_endpoint_types.insert(k, ep);
                            }
                            None => {
                                self.round_deltas.edge_endpoint_types.remove(&k);
                            }
                        }
                    }
                    DeltaUndo::TotalEntity(k, prev) => match prev {
                        Some(d) => {
                            self.total_deltas.entities.insert(k, d);
                        }
                        None => {
                            self.total_deltas.entities.remove(&k);
                        }
                    },
                    DeltaUndo::TotalEdge(k, prev, prev_ep) => {
                        match prev {
                            Some(e) => {
                                self.total_deltas.edges.insert(k, e);
                            }
                            None => {
                                self.total_deltas.edges.remove(&k);
                            }
                        }
                        match prev_ep {
                            Some(ep) => {
                                self.total_deltas.edge_endpoint_types.insert(k, ep);
                            }
                            None => {
                                self.total_deltas.edge_endpoint_types.remove(&k);
                            }
                        }
                    }
                    DeltaUndo::PendingReplaced(batch) => {
                        self.pending_deltas = batch;
                    }
                    DeltaUndo::RoundReplaced(batch) => {
                        round_touched_dirty = false;
                        self.round_deltas = batch;
                        self.active_hook_deltas = None;
                    }
                }
            }
            if round_touched_dirty {
                self.round_deltas.touched_types = mark.round_touched_types.clone();
            }
            self.round_touched_types = mark.round_touched_types;
            self.dirty = mark.dirty;
            if self.saved_marks.is_empty() {
                self.delta_undo.clear();
            }
        }
    }

    /// Takes the current round's pending deltas for a host-driven `beforeCommit` hook round.
    /// Returns `Ok(None)` when no types were touched in the latest round.
    pub fn take_hook_round(&mut self) -> Result<Option<HookRoundSnapshot>> {
        self.flush_projections()?;
        if self.round_touched_types.is_empty() {
            return Ok(None);
        }
        let touched_types = std::mem::replace(&mut self.round_touched_types, TypeMask::empty());
        let deltas = std::mem::replace(&mut self.round_deltas, DeltaBatch::new());
        if !self.saved_marks.is_empty() {
            self.delta_undo.push(DeltaUndo::RoundReplaced(deltas.clone()));
        }
        let entity_deltas: Vec<EntityDelta> = deltas.entities.values().cloned().collect();
        let edge_deltas: Vec<EdgeDelta> = deltas.edges.values().cloned().collect();
        self.active_hook_deltas = Some(deltas);
        Ok(Some(HookRoundSnapshot { commit_seq: self.commit_seq(), touched_types, entity_deltas, edge_deltas }))
    }

    /// Runs registered Rust `Engine` `beforeCommit` hooks matching `touched_types` for the current round.
    pub fn run_rust_hooks_for_round(&mut self, touched_types: &TypeMask) -> Result<()> {
        let matching: Vec<BeforeCommitFn<S, C>> = {
            let reg = self.engine.hooks.lock();
            reg.hooks
                .iter()
                .filter(|h| h.hook.wants.intersects(touched_types))
                .map(|h| Arc::clone(&h.hook.callback))
                .collect()
        };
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
        self.total_deltas.recompute_touched();
        let commit_seq = self.commit_seq();
        self.txn.put(self.engine.dbs.meta, META_COMMIT_SEQ_KEY, &commit_seq.to_le_bytes())?;
        let (receipt, durable, summary) = self.commit_with_summary_and_sync(want_summary, force_sync)?;
        Ok(Some(TxnCommitOutcome { commit_seq, receipt, durable, summary }))
    }

    /// Executes a batch of wire ops inside an atomic nested savepoint (without eagerly flushing
    /// projections), supporting intra-batch `BatchSlot` refs. Any failing op rolls back the entire
    /// batch (LMDB writes and delta accumulators) atomically, including on panic unwind.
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

    /// Executes a single `WireOp` atomically inside a native nested savepoint and flushes its
    /// coalesced delta to `ProjectionSink` so subsequent reads inside the same transaction see fresh indexes.
    pub fn exec(&mut self, op: &WireOp) -> Result<Option<String>> {
        self.savepoint(|ctx| {
            let mut slots = Vec::new();
            ctx.apply_op(op, &mut slots)?;
            ctx.flush_projections()?;
            Ok(slots.into_iter().next().map(|(_, id)| id))
        })
    }

    /// Executes `f` inside a native LMDB nested savepoint, rolling back BOTH LMDB state AND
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
        if self.pending_deltas.is_empty() {
            return Ok(());
        }
        let entity_vec: Vec<EntityDelta> = self.pending_deltas.entities.values().cloned().collect();
        let edge_vec: Vec<EdgeDelta> = self.pending_deltas.edges.values().cloned().collect();

        let projections = &self.engine.projections;
        let schema = &self.schema;
        let dbs = &self.engine.dbs;
        self.txn.with_savepoint(|txn| projections.apply_deltas(txn, schema, dbs, &entity_vec, &edge_vec))?;

        self.dirty = true;
        let track_undo = !self.saved_marks.is_empty();
        let batch = std::mem::replace(&mut self.pending_deltas, DeltaBatch::new());
        let ep_map = if track_undo {
            let map = batch.edge_endpoint_types.clone();
            self.delta_undo.push(DeltaUndo::PendingReplaced(batch));
            map
        } else {
            batch.edge_endpoint_types
        };

        let mut round_removed = false;
        for d in entity_vec {
            if track_undo {
                self.delta_undo.push(DeltaUndo::RoundEntity(d.key, self.round_deltas.entities.get(&d.key).cloned()));
                self.delta_undo.push(DeltaUndo::TotalEntity(d.key, self.total_deltas.entities.get(&d.key).cloned()));
            }
            round_removed |= self.round_deltas.record_entity(
                d.key,
                d.type_id,
                d.before.clone(),
                d.after.clone(),
                d.changed_fields.clone(),
                d.liveness_changed,
            );
            let _ = self.total_deltas.record_entity(
                d.key,
                d.type_id,
                d.before,
                d.after,
                d.changed_fields,
                d.liveness_changed,
            );
        }
        for e in edge_vec {
            let ep = ep_map.get(&e.key).copied().unwrap_or((None, None));
            if track_undo {
                self.delta_undo.push(DeltaUndo::RoundEdge(
                    e.key,
                    self.round_deltas.edges.get(&e.key).cloned(),
                    self.round_deltas.edge_endpoint_types.get(&e.key).copied(),
                ));
                self.delta_undo.push(DeltaUndo::TotalEdge(
                    e.key,
                    self.total_deltas.edges.get(&e.key).cloned(),
                    self.total_deltas.edge_endpoint_types.get(&e.key).copied(),
                ));
            }
            round_removed |= self.round_deltas.record_edge(e.key, e.kind, e.before.clone(), e.after.clone(), ep);
            let _ = self.total_deltas.record_edge(e.key, e.kind, e.before, e.after, ep);
        }
        if round_removed {
            self.round_deltas.recompute_touched();
        }
        self.round_touched_types = self.round_deltas.touched_types.clone();
        Ok(())
    }

    pub(super) fn run_before_commit_cascade(&mut self) -> Result<()> {
        for round in 0..=MAX_HOOK_ROUNDS {
            if self.round_touched_types.is_empty() {
                self.active_hook_deltas = None;
                return Ok(());
            }
            let matching: Vec<BeforeCommitFn<S, C>> = {
                let reg = self.engine.hooks.lock();
                reg.hooks
                    .iter()
                    .filter(|h| h.hook.wants.intersects(&self.round_touched_types))
                    .map(|h| Arc::clone(&h.hook.callback))
                    .collect()
            };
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
            guard.round_touched_types = TypeMask::empty();
            let deltas = std::mem::replace(&mut guard.round_deltas, DeltaBatch::new());
            guard.delta_undo.push(DeltaUndo::RoundReplaced(deltas.clone()));
            guard.active_hook_deltas = Some(deltas);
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
        if force_sync {
            self.engine.store.sync_seq(receipt.txnid)?;
        }
        let durable = force_sync;
        self.engine.record_verified_schema_seq(self.schema.epoch, receipt.txnid);
        let commit_seq = self.phase.effective_seq();
        let summary = want_summary.then(|| CommitDeltaSummary {
            seq: commit_seq,
            prev_seq: self.prev_commit_seq,
            maint_seq,
            schema_epoch: self.schema.epoch,
            touched_types: self.total_deltas.touched_types,
            touched_rel_kinds: self.total_deltas.touched_rel_kinds.into_iter().collect(),
            entity_deltas: self.total_deltas.entities.into_values().collect(),
            edge_deltas: self.total_deltas.edges.into_values().collect(),
        });
        Ok((receipt, durable, summary))
    }
}
