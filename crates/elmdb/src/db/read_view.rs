use super::*;

pub(super) enum ReadViewTxn<'a, 's> {
    Direct(&'a HardwoodDirectReadTxn<'s>),
    Active(&'a HardwoodActorWriteTxn),
}

/// Zero-hop read-only view pinned to ONE `hardwood` snapshot (or active transaction for RYOW).
///
/// Created by [`Database::read_scoped`]. Every read executed through this view shares a single
/// snapshot with zero actor-thread hops on the reading thread, and works on `read_only: true`
/// database handles.
pub struct ReadView<'a, 's> {
    pub(super) db: &'a Database,
    pub(super) eng: &'a EngineHandle,
    pub(super) txn: ReadViewTxn<'a, 's>,
    pub(super) schema: &'a Arc<CompiledSchema>,
}

impl<'a, 's> ReadView<'a, 's> {
    /// Returns the pinned compiled schema active for this snapshot.
    #[must_use]
    pub fn schema(&self) -> &Arc<CompiledSchema> {
        self.schema
    }

    /// Returns the JS-safe committed snapshot sequence of this pinned view.
    ///
    /// Inside a dirty active `transact_scoped`, returns `reads_from_seq` (the committed base
    /// snapshot sequence), never the uncommitted pending `commit_seq`.
    #[must_use]
    pub fn read_seq(&self) -> u64 {
        match self.txn {
            ReadViewTxn::Direct(ro) => ro.txnid(),
            ReadViewTxn::Active(tx) => tx.reads_from_seq().unwrap_or_else(|| tx.txnid()),
        }
    }

    /// Reads a raw `StoredRow` by external ID within this pinned snapshot.
    pub fn get_row(&self, ext_id: &str) -> Result<Option<StoredRow>> {
        let dbs = self.eng.dbs();
        match self.txn {
            ReadViewTxn::Direct(ro) => {
                let Some(key) = lookup_ext_id_in_txn(ro, &dbs, ext_id)? else {
                    return Ok(None);
                };
                read_stored_row(ro, self.schema, &dbs, key)
            }
            ReadViewTxn::Active(tx) => {
                let Some(key) = lookup_ext_id_in_txn(tx, &dbs, ext_id)? else {
                    return Ok(None);
                };
                read_stored_row(tx, self.schema, &dbs, key)
            }
        }
    }

    /// Reads one entity row and resolves all `EntityRef` fields within this pinned snapshot.
    pub fn get_row_resolved(&self, ext_id: &str) -> Result<Option<Row>> {
        self.get_canonical_row_resolved(ext_id).map(|opt| opt.map(CanonicalRow::into_json))
    }

    /// Reads one lossless canonical entity row within this pinned snapshot.
    pub fn get_canonical_row_resolved(&self, ext_id: &str) -> Result<Option<CanonicalRow>> {
        let dbs = self.eng.dbs();
        match self.txn {
            ReadViewTxn::Direct(ro) => read_canonical_row_resolved_in_txn(ro, self.schema, &dbs, ext_id),
            ReadViewTxn::Active(tx) => read_canonical_row_resolved_in_txn(tx, self.schema, &dbs, ext_id),
        }
    }

    /// Reads and resolves a single field of `ext_id` via O(log F) `FieldDir` binary search.
    pub fn get_field(&self, ext_id: &str, field_name: &str) -> Result<Option<CanonicalValue>> {
        let dbs = self.eng.dbs();
        match self.txn {
            ReadViewTxn::Direct(ro) => read_single_field(ro, self.schema, &dbs, ext_id, field_name),
            ReadViewTxn::Active(tx) => read_single_field(tx, self.schema, &dbs, ext_id, field_name),
        }
    }

    /// Reads edges for `ext_id` within this pinned snapshot.
    pub fn get_edges(&self, ext_id: &str, rel_kind: Option<&str>, dir: EdgeDir) -> Result<Vec<StoredEdge>> {
        let dbs = self.eng.dbs();
        let mut out = Vec::new();
        match self.txn {
            ReadViewTxn::Direct(ro) => {
                if matches!(dir, EdgeDir::Out | EdgeDir::Both) {
                    out.extend(read_relations_out_in_txn(ro, self.schema, &dbs, ext_id, rel_kind)?);
                }
                if matches!(dir, EdgeDir::In | EdgeDir::Both) {
                    out.extend(read_relations_in_in_txn(ro, self.schema, &dbs, ext_id, rel_kind)?);
                }
            }
            ReadViewTxn::Active(tx) => {
                if matches!(dir, EdgeDir::Out | EdgeDir::Both) {
                    out.extend(read_relations_out_in_txn(tx, self.schema, &dbs, ext_id, rel_kind)?);
                }
                if matches!(dir, EdgeDir::In | EdgeDir::Both) {
                    out.extend(read_relations_in_in_txn(tx, self.schema, &dbs, ext_id, rel_kind)?);
                }
            }
        }
        Ok(out)
    }

    /// Reads edges for `ext_id` with resolved endpoint string IDs within this pinned snapshot.
    pub fn get_edges_resolved(&self, ext_id: &str, rel_kind: Option<&str>, dir: EdgeDir) -> Result<Vec<RelationRow>> {
        self.get_canonical_edges_resolved(ext_id, rel_kind, dir)
            .map(|edges| edges.into_iter().map(CanonicalRelationRow::into_json).collect())
    }

    /// Reads edges for `ext_id` with lossless canonical `info` payloads within this pinned snapshot.
    pub fn get_canonical_edges_resolved(
        &self,
        ext_id: &str,
        rel_kind: Option<&str>,
        dir: EdgeDir,
    ) -> Result<Vec<CanonicalRelationRow>> {
        self.get_canonical_edges_resolved_filtered(ext_id, rel_kind, dir, None)
    }

    /// Reads edges for `ext_id` with optional `target_id` filter within this pinned snapshot.
    pub fn get_canonical_edges_resolved_filtered(
        &self,
        ext_id: &str,
        rel_kind: Option<&str>,
        dir: EdgeDir,
        target_id: Option<&str>,
    ) -> Result<Vec<CanonicalRelationRow>> {
        let dbs = self.eng.dbs();
        match self.txn {
            ReadViewTxn::Direct(ro) => {
                read_canonical_edges_resolved_in_txn(ro, self.schema, &dbs, ext_id, rel_kind, dir, target_id)
            }
            ReadViewTxn::Active(tx) => {
                read_canonical_edges_resolved_in_txn(tx, self.schema, &dbs, ext_id, rel_kind, dir, target_id)
            }
        }
    }

    /// Reads generic transactional counter `name` (`0` if unset) within this pinned snapshot.
    pub fn get_counter(&self, name: &str) -> Result<u64> {
        let dbs = self.eng.dbs();
        match self.txn {
            ReadViewTxn::Direct(ro) => get_counter_in_txn(ro, &dbs, name),
            ReadViewTxn::Active(tx) => get_counter_in_txn(tx, &dbs, name),
        }
    }

    /// Lists all generic transactional counters within this pinned snapshot.
    pub fn list_counters(&self) -> Result<BTreeMap<String, u64>> {
        let dbs = self.eng.dbs();
        match self.txn {
            ReadViewTxn::Direct(ro) => list_counters_in_txn(ro, &dbs),
            ReadViewTxn::Active(tx) => list_counters_in_txn(tx, &dbs),
        }
    }

    /// Reads bounded entity deltas from `TREE_FEED` pinned strictly to this snapshot's `read_seq`.
    pub fn changed_since(&self, types: &[&str], position: &ChangedPosition, limit: usize) -> Result<ChangedEntities> {
        let type_ids: Vec<u16> =
            types.iter().filter_map(|name| self.schema.type_by_name_any(name).map(|td| td.id.0)).collect();
        let upper = u64_to_seq(self.read_seq());
        match self.txn {
            ReadViewTxn::Direct(ro) => {
                ro.changed_since(&type_ids, position, upper, limit).map_err(|e| ElmdbError::from(StorageError::from(e)))
            }
            ReadViewTxn::Active(tx) => tx
                .changed_since_in_tx(&type_ids, position, upper, limit)
                .map_err(|e| ElmdbError::from(StorageError::from(e))),
        }
    }

    /// Reads projection cursor `name` within this pinned snapshot.
    pub fn read_cursor(&self, name: &str) -> Result<Option<StoredCursorValue>> {
        match self.txn {
            ReadViewTxn::Direct(ro) => ro.read_cursor(name).map_err(|e| ElmdbError::from(StorageError::from(e))),
            ReadViewTxn::Active(tx) => tx.read_cursor_in_tx(name).map_err(|e| ElmdbError::from(StorageError::from(e))),
        }
    }

    /// Executes a compiled `LogicalPlan` within this pinned snapshot.
    pub fn execute_query(&self, plan: &LogicalPlan, budgets: ExecBudgets<'_>) -> Result<QueryOutput> {
        let mut noop = elmdb_query::NoopReadRecorder;
        match self.txn {
            ReadViewTxn::Direct(ro) => {
                self.db.query_engine.execute_in_txn(self.eng, ro, self.schema, plan, budgets, &mut noop)
            }
            ReadViewTxn::Active(tx) => {
                self.db.query_engine.execute_in_txn(self.eng, tx, self.schema, plan, budgets, &mut noop)
            }
        }
    }

    /// Compiles, executes, and materializes a `QuerySpec` within this pinned snapshot.
    pub fn execute_query_spec(&self, spec: &QuerySpec, budgets: ExecBudgets<'_>) -> Result<QueryAnswer> {
        let dbs = self.eng.dbs();
        let mut noop = elmdb_query::NoopReadRecorder;
        match self.txn {
            ReadViewTxn::Direct(ro) => {
                let pre = pre_resolve_source_ids_in_txn(ro, &dbs, &spec.source)?;
                let (id_map_opt, seed_ext_ids) = match pre {
                    Some((id_map, key_map)) => (Some(id_map), Some(key_map)),
                    None => (None, None),
                };
                let mut lookup_ext = |ext_id: &str| {
                    if let Some(ref id_map) = id_map_opt
                        && let Some(&found) = id_map.get(ext_id)
                    {
                        return Ok(found);
                    }
                    lookup_ext_id_in_txn(ro, &dbs, ext_id)
                };
                let plan = compile_query_spec(self.schema, spec, &mut lookup_ext)?;
                let mut out =
                    self.db.query_engine.execute_in_txn(self.eng, ro, self.schema, &plan, budgets, &mut noop)?;
                if let Some(seed_map) = seed_ext_ids {
                    for (k, v) in seed_map {
                        out.resolved_ext_ids.entry(k).or_insert(v);
                    }
                }
                prefetch_unresolved_ext_ids_in_txn(ro, &dbs, &out.result, &mut out.resolved_ext_ids)?;
                let explain = spec.explain.then_some(&out.explain);
                let resolved_ext_ids = &out.resolved_ext_ids;
                let mut lookup_key = |ek: EntityKey| Ok(resolved_ext_ids.get(&ek).cloned());
                materialize_query_answer(
                    self.schema,
                    &plan,
                    out.result,
                    explain,
                    out.next_cursor.as_ref(),
                    &mut lookup_key,
                )
            }
            ReadViewTxn::Active(tx) => {
                let pre = pre_resolve_source_ids_in_txn(tx, &dbs, &spec.source)?;
                let (id_map_opt, seed_ext_ids) = match pre {
                    Some((id_map, key_map)) => (Some(id_map), Some(key_map)),
                    None => (None, None),
                };
                let mut lookup_ext = |ext_id: &str| {
                    if let Some(ref id_map) = id_map_opt
                        && let Some(&found) = id_map.get(ext_id)
                    {
                        return Ok(found);
                    }
                    lookup_ext_id_in_txn(tx, &dbs, ext_id)
                };
                let plan = compile_query_spec(self.schema, spec, &mut lookup_ext)?;
                let mut out =
                    self.db.query_engine.execute_in_txn(self.eng, tx, self.schema, &plan, budgets, &mut noop)?;
                if let Some(seed_map) = seed_ext_ids {
                    for (k, v) in seed_map {
                        out.resolved_ext_ids.entry(k).or_insert(v);
                    }
                }
                prefetch_unresolved_ext_ids_in_txn(tx, &dbs, &out.result, &mut out.resolved_ext_ids)?;
                let explain = spec.explain.then_some(&out.explain);
                let resolved_ext_ids = &out.resolved_ext_ids;
                let mut lookup_key = |ek: EntityKey| Ok(resolved_ext_ids.get(&ek).cloned());
                materialize_query_answer(
                    self.schema,
                    &plan,
                    out.result,
                    explain,
                    out.next_cursor.as_ref(),
                    &mut lookup_key,
                )
            }
        }
    }

    /// Compiles, executes, and materializes a lossless `CanonicalQuerySpec` within this pinned snapshot.
    pub fn execute_query_spec_canonical(
        &self,
        spec: &CanonicalQuerySpec,
        budgets: ExecBudgets<'_>,
    ) -> Result<CanonicalQueryAnswer> {
        let dbs = self.eng.dbs();
        let mut noop = elmdb_query::NoopReadRecorder;
        match self.txn {
            ReadViewTxn::Direct(ro) => {
                let pre = pre_resolve_source_ids_in_txn(ro, &dbs, &spec.spec.source)?;
                let (id_map_opt, seed_ext_ids) = match pre {
                    Some((id_map, key_map)) => (Some(id_map), Some(key_map)),
                    None => (None, None),
                };
                let mut lookup_ext = |ext_id: &str| {
                    if let Some(ref id_map) = id_map_opt
                        && let Some(&found) = id_map.get(ext_id)
                    {
                        return Ok(found);
                    }
                    lookup_ext_id_in_txn(ro, &dbs, ext_id)
                };
                let plan = compile_query_spec_canonical(self.schema, spec, &mut lookup_ext)?;
                let mut out =
                    self.db.query_engine.execute_in_txn(self.eng, ro, self.schema, &plan, budgets, &mut noop)?;
                if let Some(seed_map) = seed_ext_ids {
                    for (k, v) in seed_map {
                        out.resolved_ext_ids.entry(k).or_insert(v);
                    }
                }
                prefetch_unresolved_ext_ids_in_txn(ro, &dbs, &out.result, &mut out.resolved_ext_ids)?;
                let explain = spec.spec.explain.then_some(&out.explain);
                let resolved_ext_ids = &out.resolved_ext_ids;
                let mut lookup_key = |ek: EntityKey| Ok(resolved_ext_ids.get(&ek).cloned());
                materialize_query_answer_canonical(
                    self.schema,
                    &plan,
                    out.result,
                    explain,
                    out.next_cursor.as_ref(),
                    &mut lookup_key,
                )
            }
            ReadViewTxn::Active(tx) => {
                let pre = pre_resolve_source_ids_in_txn(tx, &dbs, &spec.spec.source)?;
                let (id_map_opt, seed_ext_ids) = match pre {
                    Some((id_map, key_map)) => (Some(id_map), Some(key_map)),
                    None => (None, None),
                };
                let mut lookup_ext = |ext_id: &str| {
                    if let Some(ref id_map) = id_map_opt
                        && let Some(&found) = id_map.get(ext_id)
                    {
                        return Ok(found);
                    }
                    lookup_ext_id_in_txn(tx, &dbs, ext_id)
                };
                let plan = compile_query_spec_canonical(self.schema, spec, &mut lookup_ext)?;
                let mut out =
                    self.db.query_engine.execute_in_txn(self.eng, tx, self.schema, &plan, budgets, &mut noop)?;
                if let Some(seed_map) = seed_ext_ids {
                    for (k, v) in seed_map {
                        out.resolved_ext_ids.entry(k).or_insert(v);
                    }
                }
                prefetch_unresolved_ext_ids_in_txn(tx, &dbs, &out.result, &mut out.resolved_ext_ids)?;
                let explain = spec.spec.explain.then_some(&out.explain);
                let resolved_ext_ids = &out.resolved_ext_ids;
                let mut lookup_key = |ek: EntityKey| Ok(resolved_ext_ids.get(&ek).cloned());
                materialize_query_answer_canonical(
                    self.schema,
                    &plan,
                    out.result,
                    explain,
                    out.next_cursor.as_ref(),
                    &mut lookup_key,
                )
            }
        }
    }
}

#[inline]
pub(super) fn try_with_active_read_scopes<R>(f: impl FnOnce(&RefCell<FxHashMap<u64, usize>>) -> R) -> Option<R> {
    #[cfg(not(any(loom, shuttle)))]
    return ACTIVE_READ_SCOPES.try_with(f).ok();
    #[cfg(any(loom, shuttle))]
    Some(ACTIVE_READ_SCOPES.with(f))
}

pub(super) struct ReadScopeGuard {
    db_id: u64,
}

impl ReadScopeGuard {
    pub(super) fn enter(db_id: u64) -> Self {
        let _ = try_with_active_read_scopes(|m| {
            let mut map = m.borrow_mut();
            *map.entry(db_id).or_insert(0) += 1;
        });
        Self { db_id }
    }
}

impl Drop for ReadScopeGuard {
    fn drop(&mut self) {
        let _ = try_with_active_read_scopes(|m| {
            if let Ok(mut map) = m.try_borrow_mut()
                && let Some(count) = map.get_mut(&self.db_id)
            {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    map.remove(&self.db_id);
                }
            }
        });
    }
}

impl Database {
    /// Enforces `docs/v3/api-decisions.md` §2 item 4: reads through a second `Database` handle
    /// opened on the *same* path in the same process are refused while an active `transact()` is
    /// open on this thread (while reads on *different* databases remain permitted).
    #[inline]
    pub(super) fn forbid_same_path_other_handle_read(&self, op_name: &str) -> Result<()> {
        let same_path_active = try_with_active_txns(|m| {
            m.try_borrow().is_ok_and(|map| {
                map.iter().any(|(&other_id, slot)| other_id != self.id && slot.canonical_dir == self.canonical_dir)
            })
        })
        .unwrap_or(false);
        if same_path_active {
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                format!(
                    "'{op_name}' cannot read through a second Database handle on the same path while an active transact() is open on this thread"
                ),
            ));
        }
        Ok(())
    }

    #[inline]
    pub fn has_active_read_scope(&self) -> bool {
        try_with_active_read_scopes(|m| m.try_borrow().is_ok_and(|map| map.get(&self.id).copied().unwrap_or(0) > 0))
            .unwrap_or(false)
    }

    #[inline]
    pub(super) fn forbid_inside_read_scope(&self, op_name: &str) -> Result<()> {
        if self.has_active_read_scope() {
            return Err(ElmdbError::new(
                ErrorCode::ReadOnly,
                format!("'{op_name}' cannot be called inside a read-only read() scope"),
            ));
        }
        Ok(())
    }

    /// Runs a strictly-synchronous read-only callback against ONE pinned MVCC snapshot on the
    /// owner thread with zero actor-thread hops (or joins an active `transact_scoped` for RYOW).
    ///
    /// Works on both writable and `read_only: true` databases. Every read performed via the
    /// supplied [`ReadView`] shares the same snapshot without re-opening `hardwood::Snap`.
    /// Mutating, maintenance, and `close()` operations invoked while a `read_scoped` is active on
    /// this handle fail immediately with `ErrorCode::ReadOnly`.
    pub fn read_scoped<R>(&self, f: impl FnOnce(&ReadView<'_, '_>) -> Result<R>) -> Result<R> {
        let eng = self.enter_op()?;
        let _read_scope = ReadScopeGuard::enter(self.id);
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                let view = ReadView { db: self, eng: &eng, txn: ReadViewTxn::Active(ctx.txn()), schema: ctx.schema() };
                f(&view)
            });
        }
        self.forbid_same_path_other_handle_read("read")?;
        eng.with_read_pinned(|ro, schema| {
            let view = ReadView { db: self, eng: &eng, txn: ReadViewTxn::Direct(ro), schema };
            f(&view)
        })
    }

    /// Evaluates durability of a read snapshot sequence `read_seq` matching `transact_scoped_receipt`
    /// zero-write semantics (`read_seq == 0` -> `true`, otherwise propagates `store.durable(...)`).
    pub fn is_read_seq_durable(&self, read_seq: u64) -> Result<bool> {
        if self.has_active_txn() {
            return Ok(false);
        }
        if read_seq == 0 {
            return Ok(true);
        }
        Ok(self.store.durable(u64_to_seq(read_seq)).map_err(|e| ElmdbError::from(StorageError::from(e)))?
            == Durability::Durable)
    }

    /// Runs a strictly-synchronous read-only callback inside [`Self::read_scoped`] and returns a
    /// [`ScopedTransactReceipt`] matching [`Self::transact_scoped_receipt`] zero-write semantics
    /// (`seq: None`, exact `read_seq`, and `durable` propagating durability query errors).
    pub fn read_scoped_receipt<R>(
        &self,
        f: impl FnOnce(&ReadView<'_, '_>) -> Result<R>,
    ) -> Result<ScopedTransactReceipt<R>> {
        let (value, read_seq) = self.read_scoped(|view| {
            let value = f(view)?;
            Ok((value, view.read_seq()))
        })?;
        let durable = self.is_read_seq_durable(read_seq)?;
        Ok(ScopedTransactReceipt { value, seq: None, read_seq, durable })
    }

    pub fn get_row(&self, ext_id: &str) -> Result<Option<StoredRow>> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| ctx.get_row(ext_id));
        }
        self.forbid_same_path_other_handle_read("get")?;
        retry_on_snapshot_expired(|| eng.get_row(ext_id))
    }

    /// Reads one entity row and resolves all `EntityRef` fields inside ONE single pinned snapshot (or active txn).
    pub fn get_row_resolved(&self, ext_id: &str) -> Result<Option<Row>> {
        self.get_canonical_row_resolved(ext_id).map(|opt| opt.map(CanonicalRow::into_json))
    }

    /// Reads one lossless canonical entity row (preserving `Timestamp`/`Bytes`/`i64`) inside ONE pinned snapshot.
    pub fn get_canonical_row_resolved(&self, ext_id: &str) -> Result<Option<CanonicalRow>> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                read_canonical_row_resolved_in_txn(ctx.txn(), ctx.schema(), &ctx.dbs(), ext_id)
            });
        }
        self.forbid_same_path_other_handle_read("get")?;
        retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| read_canonical_row_resolved_in_txn(ro, schema, &eng.dbs(), ext_id))
        })
    }

    /// Reads and resolves a single field of `ext_id` via O(log F) `FieldDir` binary search
    /// without decoding sibling fields (joining an active transaction when present).
    pub fn get_field(&self, ext_id: &str, field_name: &str) -> Result<Option<CanonicalValue>> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| ctx.get_field(ext_id, field_name));
        }
        self.forbid_same_path_other_handle_read("getField")?;
        retry_on_snapshot_expired(|| eng.get_field(ext_id, field_name))
    }

    /// Reads edges for `ext_id` inside ONE single pinned snapshot (or active txn).
    pub fn get_edges(&self, ext_id: &str, rel_kind: Option<&str>, dir: EdgeDir) -> Result<Vec<StoredEdge>> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                let dbs = ctx.dbs();
                let mut out = Vec::new();
                if matches!(dir, EdgeDir::Out | EdgeDir::Both) {
                    out.extend(read_relations_out_in_txn(ctx.txn(), ctx.schema(), &dbs, ext_id, rel_kind)?);
                }
                if matches!(dir, EdgeDir::In | EdgeDir::Both) {
                    out.extend(read_relations_in_in_txn(ctx.txn(), ctx.schema(), &dbs, ext_id, rel_kind)?);
                }
                Ok(out)
            });
        }
        self.forbid_same_path_other_handle_read("getEdges")?;
        retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| {
                let dbs = eng.dbs();
                let mut out = Vec::new();
                if matches!(dir, EdgeDir::Out | EdgeDir::Both) {
                    out.extend(read_relations_out_in_txn(ro, schema, &dbs, ext_id, rel_kind)?);
                }
                if matches!(dir, EdgeDir::In | EdgeDir::Both) {
                    out.extend(read_relations_in_in_txn(ro, schema, &dbs, ext_id, rel_kind)?);
                }
                Ok(out)
            })
        })
    }

    /// Reads edges for `ext_id` and resolves all endpoint `EntityKey -> ext_id` inside ONE single pinned snapshot (or active txn).
    pub fn get_edges_resolved(&self, ext_id: &str, rel_kind: Option<&str>, dir: EdgeDir) -> Result<Vec<RelationRow>> {
        self.get_canonical_edges_resolved(ext_id, rel_kind, dir)
            .map(|edges| edges.into_iter().map(CanonicalRelationRow::into_json).collect())
    }

    /// Reads edges for `ext_id` with lossless canonical `info` payloads inside ONE pinned snapshot (or active txn).
    pub fn get_canonical_edges_resolved(
        &self,
        ext_id: &str,
        rel_kind: Option<&str>,
        dir: EdgeDir,
    ) -> Result<Vec<CanonicalRelationRow>> {
        self.get_canonical_edges_resolved_filtered(ext_id, rel_kind, dir, None)
    }

    /// Reads edges for `ext_id` with optional `target_id` endpoint filter inside ONE single pinned snapshot (or active txn).
    pub fn get_canonical_edges_resolved_filtered(
        &self,
        ext_id: &str,
        rel_kind: Option<&str>,
        dir: EdgeDir,
        target_id: Option<&str>,
    ) -> Result<Vec<CanonicalRelationRow>> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                read_canonical_edges_resolved_in_txn(
                    ctx.txn(),
                    ctx.schema(),
                    &ctx.dbs(),
                    ext_id,
                    rel_kind,
                    dir,
                    target_id,
                )
            });
        }
        self.forbid_same_path_other_handle_read("getEdges")?;
        retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| {
                read_canonical_edges_resolved_in_txn(ro, schema, &eng.dbs(), ext_id, rel_kind, dir, target_id)
            })
        })
    }
}

pub(super) fn read_canonical_row_resolved_in_txn<R: KvRead>(
    ro: &R,
    schema: &CompiledSchema,
    dbs: &elmdb_engine::SystemDbs,
    ext_id: &str,
) -> Result<Option<CanonicalRow>> {
    let Some(ek) = lookup_ext_id_in_txn(ro, dbs, ext_id)? else {
        return Ok(None);
    };
    let Some(stored) = read_stored_row(ro, schema, dbs, ek)? else {
        return Ok(None);
    };
    // `read_stored_row` already resolves every `EntityRef` / `DanglingRef` in a single owned pass!
    Ok(Some(CanonicalRow {
        id: stored.id,
        type_name: stored.type_name,
        trashed: stored.trashed,
        fields: stored.fields,
    }))
}

pub(super) fn read_canonical_edges_resolved_in_txn<R: KvRead>(
    ro: &R,
    schema: &CompiledSchema,
    dbs: &elmdb_engine::SystemDbs,
    ext_id: &str,
    rel_kind: Option<&str>,
    dir: EdgeDir,
    target_id: Option<&str>,
) -> Result<Vec<CanonicalRelationRow>> {
    let target_key = match target_id {
        Some(tid) => match lookup_ext_id_in_txn(ro, dbs, tid)? {
            Some(k) => Some(k),
            None => return Ok(Vec::new()),
        },
        None => None,
    };
    let mut raw = Vec::new();
    if matches!(dir, EdgeDir::Out | EdgeDir::Both) {
        raw.extend(read_relations_out_filtered_in_txn(ro, schema, dbs, ext_id, rel_kind, target_key)?);
    }
    if matches!(dir, EdgeDir::In | EdgeDir::Both) {
        let in_edges = read_relations_in_filtered_in_txn(ro, schema, dbs, ext_id, rel_kind, target_key)?;
        if !raw.is_empty() {
            // `raw` is non-empty only when `dir == EdgeDir::Both`; deduplicate self-loops (`src == dst`).
            let seen: FxHashSet<RelKey> = raw.iter().map(|e| e.key).collect();
            raw.extend(in_edges.into_iter().filter(|e| !seen.contains(&e.key)));
        } else {
            raw.extend(in_edges);
        }
    }
    let empty_resolved: FxHashMap<EntityKey, String> = FxHashMap::default();
    let mut needed: Vec<EntityKey> = Vec::with_capacity(raw.len().saturating_mul(2));
    for e in &raw {
        needed.push(e.src);
        needed.push(e.dst);
        if let Some(info) = &e.info {
            collect_value_entity_refs(info, &empty_resolved, &mut needed);
        }
    }
    needed.sort_unstable();
    needed.dedup();
    let mut cache: FxHashMap<EntityKey, String> = FxHashMap::with_capacity_and_hasher(needed.len(), Default::default());
    if !needed.is_empty() {
        let ne_keys: Vec<[u8; 8]> = needed.iter().map(|ek| ek.to_ne_bytes()).collect();
        ro.get_many_with(dbs.entities, &ne_keys, |idx, opt_raw| -> Result<()> {
            let ek = needed[idx];
            let s = match opt_raw {
                Some(raw_row) => decode_row_header_ref(raw_row)?.0.ext_id.to_owned(),
                None => format!("__deleted:{}", ek.0),
            };
            cache.insert(ek, s);
            Ok(())
        })?;
    }
    let mut out = Vec::with_capacity(raw.len());
    for e in &raw {
        let src_id = cache.get(&e.src).cloned().unwrap_or_else(|| format!("__deleted:{}", e.src.0));
        let dst_id = cache.get(&e.dst).cloned().unwrap_or_else(|| format!("__deleted:{}", e.dst.0));
        let mut resolve_key = |k: EntityKey| -> Result<String> {
            Ok(cache.get(&k).cloned().unwrap_or_else(|| format!("__deleted:{}", k.0)))
        };
        out.push(CanonicalRelationRow::from_stored_resolved(e, src_id, dst_id, &mut resolve_key)?);
    }
    Ok(out)
}
