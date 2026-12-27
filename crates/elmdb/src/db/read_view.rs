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
    pub(super) observed_head: std::cell::Cell<bool>,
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
        self.observed_head.set(true);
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

    /// Reads edges for `ext_id` within this pinned snapshot. With [`EdgeDir::Both`], a link of the entity to itself
    /// is one edge.
    pub fn get_edges(&self, ext_id: &str, rel_kind: Option<&str>, dir: EdgeDir) -> Result<Vec<StoredEdge>> {
        let dbs = self.eng.dbs();
        match self.txn {
            ReadViewTxn::Direct(ro) => read_edges_in_txn(ro, self.schema, &dbs, ext_id, rel_kind, dir, None),
            ReadViewTxn::Active(tx) => read_edges_in_txn(tx, self.schema, &dbs, ext_id, rel_kind, dir, None),
        }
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

    /// Reads bounded entity deltas from `TREE_FEED` pinned strictly to this snapshot's `read_seq`. A name that is no
    /// type's is `UnknownType`.
    pub fn changed_since(&self, types: &[&str], position: &ChangedPosition, limit: usize) -> Result<ChangedEntities> {
        let type_ids = feed_type_ids(self.schema, types)?;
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
    pub fn read_cursor(&self, name: &str) -> Result<Option<CursorReceipt>> {
        match self.txn {
            ReadViewTxn::Direct(ro) => ro.read_cursor(name).map_err(|e| ElmdbError::from(StorageError::from(e))),
            ReadViewTxn::Active(tx) => tx.read_cursor_in_tx(name).map_err(|e| ElmdbError::from(StorageError::from(e))),
        }
        .map(|c| c.map(|value| self.db.cursor_receipt(value)))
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

    fn execute_spec<'q>(
        &self,
        spec: &'q QuerySpec,
        literals: &[CanonicalValue],
        budgets: ExecBudgets<'_>,
    ) -> Result<(LogicalPlan, QueryOutput, PrefetchedExtIds<'q>)> {
        match self.txn {
            ReadViewTxn::Direct(tx) => self.execute_spec_in(tx, spec, literals, budgets),
            ReadViewTxn::Active(tx) => self.execute_spec_in(tx, spec, literals, budgets),
        }
    }

    // Keep all four combinations of snapshot and input format on a single
    // compilation, allocation and external ID resolution path.
    fn execute_spec_in<'q, R: KvRead>(
        &self,
        tx: &R,
        spec: &'q QuerySpec,
        literals: &[CanonicalValue],
        budgets: ExecBudgets<'_>,
    ) -> Result<(LogicalPlan, QueryOutput, PrefetchedExtIds<'q>)> {
        let dbs = self.eng.dbs();
        let ids = QueryIds::new(spec, budgets, false)?;
        let execution_budget = ids.execution_budget;
        let (plan, seed) = ids.compile(tx, &dbs, self.schema, literals, None)?;
        let mut out = self.db.query_engine.execute_in_txn(
            self.eng,
            tx,
            self.schema,
            &plan,
            execution_budget,
            &mut elmdb_query::NoopReadRecorder,
        )?;
        let prefetched = prefetch_unresolved_ext_ids_in_txn(
            tx,
            &dbs,
            &out.result,
            std::mem::take(&mut out.resolved_ext_ids),
            seed,
            &mut out.remaining_heap_bytes,
            budgets,
        )?;
        Ok((plan, out, prefetched))
    }

    /// Compile, execute and materialize a query in this pinned snapshot.
    pub fn execute_query_spec(&self, spec: &QuerySpec, budgets: ExecBudgets<'_>) -> Result<QueryAnswer> {
        let (plan, out, mut ids) = self.execute_spec(spec, &[], budgets)?;
        materialize_query_answer(
            self.schema,
            &plan,
            out.result,
            spec.explain.then_some(&out.explain),
            crate::protocol::budgeted_cursor(out.next_cursor.as_ref(), out.remaining_heap_bytes)?,
            |key| Ok(ids.resolve(key)),
        )
    }

    /// Execute a query preserving native literals in this pinned snapshot.
    pub fn execute_query_spec_canonical(
        &self,
        spec: &CanonicalQuerySpec,
        budgets: ExecBudgets<'_>,
    ) -> Result<CanonicalQueryAnswer> {
        let (plan, out, mut ids) = self.execute_spec(&spec.spec, &spec.literals, budgets)?;
        materialize_query_answer_canonical(
            self.schema,
            &plan,
            out.result,
            spec.spec.explain.then_some(&out.explain),
            crate::protocol::budgeted_cursor(out.next_cursor.as_ref(), out.remaining_heap_bytes)?,
            |key| Ok(ids.resolve(key)),
        )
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
    pub(super) fn sibling_transaction_on_path(&self) -> bool {
        try_with_active_txns(|m| {
            m.try_borrow().is_ok_and(|map| {
                map.iter().any(|(&other_id, slot)| other_id != self.id && slot.canonical_dir == self.canonical_dir)
            })
        })
        .unwrap_or(false)
    }

    /// A second handle cannot read outside the active snapshot on this path.
    #[inline]
    pub(super) fn forbid_same_path_other_handle_read(&self, op_name: &str) -> Result<()> {
        if self.sibling_transaction_on_path() {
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
    /// Worker threads can reuse an active actor snapshot. Nesting reads that
    /// require a second actor fails with `InvalidArgument` to avoid circular waits.
    pub fn read_scoped<R>(&self, f: impl FnOnce(&ReadView<'_, '_>) -> Result<R>) -> Result<R> {
        let eng = self.enter_op()?;
        let _read_scope = ReadScopeGuard::enter(self.id);
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                let view = ReadView {
                    observed_head: Default::default(),
                    db: self,
                    eng: &eng,
                    txn: ReadViewTxn::Active(ctx.txn()),
                    schema: ctx.schema(),
                };
                f(&view)
            });
        }
        self.forbid_same_path_other_handle_read("read")?;
        eng.with_read_pinned(|ro, schema| {
            let view = ReadView {
                observed_head: Default::default(),
                db: self,
                eng: &eng,
                txn: ReadViewTxn::Direct(ro),
                schema,
            };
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

    /// Reads edges for `ext_id` inside ONE single pinned snapshot (or active txn). With [`EdgeDir::Both`], a link of
    /// the entity to itself is one edge.
    pub fn get_edges(&self, ext_id: &str, rel_kind: Option<&str>, dir: EdgeDir) -> Result<Vec<StoredEdge>> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                read_edges_in_txn(ctx.txn(), ctx.schema(), &ctx.dbs(), ext_id, rel_kind, dir, None)
            });
        }
        self.forbid_same_path_other_handle_read("getEdges")?;
        retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| read_edges_in_txn(ro, schema, &eng.dbs(), ext_id, rel_kind, dir, None))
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

/// The IDs of the types a feed read names, archived ones included since their entities were changed too
pub(super) fn feed_type_ids(schema: &CompiledSchema, types: &[&str]) -> Result<Vec<u16>> {
    types
        .iter()
        .map(|name| match schema.type_by_name_any(name) {
            Some(td) => Ok(td.id.0),
            None => Err(ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{name}'"))),
        })
        .collect()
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

fn read_edges_in_txn<R: KvRead>(
    ro: &R,
    schema: &CompiledSchema,
    dbs: &elmdb_engine::SystemDbs,
    ext_id: &str,
    rel_kind: Option<&str>,
    dir: EdgeDir,
    target: Option<EntityKey>,
) -> Result<Vec<StoredEdge>> {
    let mut edges = match dir {
        EdgeDir::In => Vec::new(),
        EdgeDir::Out | EdgeDir::Both => read_relations_out_filtered_in_txn(ro, schema, dbs, ext_id, rel_kind, target)?,
    };
    if matches!(dir, EdgeDir::In | EdgeDir::Both) {
        let incoming = read_relations_in_filtered_in_txn(ro, schema, dbs, ext_id, rel_kind, target)?;
        // Only a link of the entity to itself is among the outgoing ones already.
        edges.extend(incoming.into_iter().filter(|edge| dir == EdgeDir::In || edge.src != edge.dst));
    }
    Ok(edges)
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
    let raw = read_edges_in_txn(ro, schema, dbs, ext_id, rel_kind, dir, target_key)?;
    let mut needed: Vec<EntityKey> = Vec::with_capacity(raw.len().saturating_mul(2));
    for e in &raw {
        needed.push(e.src);
        needed.push(e.dst);
        if let Some(info) = &e.info {
            collect_value_entity_refs(info, &mut |key| {
                needed.push(key);
                Ok(())
            })?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_link_of_an_entity_to_itself_is_one_edge_in_every_scope() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), OpenOptions { unsafe_test_no_sync: true, ..Default::default() }).unwrap();
        let schema = serde_json::json!({ "types": { "Doc": { "fields": {} } }, "relations": { "sees": {} } });
        db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
        let ext = |id: &str| EntityTarget::ExternalId(id.into());
        let create =
            |id: &str| WireOp::Create { type_name: "Doc".into(), external_id: Some(id.into()), fields: Vec::new() };
        let link = |from: &str, to: &str| WireOp::Link {
            rel_kind: "sees".into(),
            source: ext(from),
            target: ext(to),
            weight: None,
            info: None,
        };
        db.execute_batch(&[create("a"), create("b"), link("a", "a"), link("a", "b"), link("b", "a")]).unwrap();
        for (dir, count) in [(EdgeDir::Out, 2), (EdgeDir::In, 2), (EdgeDir::Both, 3)] {
            let edges = || db.get_edges("a", None, dir).map(|edges| edges.len());
            assert_eq!(edges().unwrap(), count, "{dir:?}");
            assert_eq!(db.transact_scoped(TransactOptions::default(), edges).unwrap(), count, "{dir:?}");
            assert_eq!(db.read_scoped(|view| view.get_edges("a", None, dir)).unwrap().len(), count, "{dir:?}");
        }
    }

    #[test]
    fn a_feed_read_that_names_no_type_is_refused_in_every_scope() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), OpenOptions { unsafe_test_no_sync: true, ..Default::default() }).unwrap();
        let schema = serde_json::json!({ "types": { "Doc": { "fields": {} }, "Note": { "fields": {} } } });
        db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
        db.execute_batch(&[WireOp::Create { type_name: "Doc".into(), external_id: Some("d".into()), fields: vec![] }])
            .unwrap();
        db.rename_type("Doc", "Page", false).unwrap();

        let start = ChangedPosition::at(Seq::NONE);
        let everywhere = |types: &[&str]| {
            [
                db.changed_since(types, &start, 8),
                db.read_scoped(|view| view.changed_since(types, &start, 8)),
                db.transact_scoped(TransactOptions::default(), || db.changed_since(types, &start, 8)),
            ]
        };
        // The name a type had before it was renamed is no type's, beside one that is or alone.
        for (types, unknown) in [(&["Doc"][..], "Doc"), (&["Page", "Pgae"], "Pgae")] {
            for answer in everywhere(types) {
                let error = answer.unwrap_err();
                assert_eq!(error.code, ErrorCode::UnknownType);
                assert_eq!(error.message, format!("unknown type '{unknown}'"));
            }
        }
        for answer in everywhere(&["Page", "Note"]) {
            assert_eq!(answer.unwrap().ids, ["d"]);
        }
        // An archived type has no new entities, but a consumer still has its past ones to catch up on.
        db.set_schema(&serde_json::from_value(serde_json::json!({ "types": { "Note": { "fields": {} } } })).unwrap())
            .unwrap();
        for answer in everywhere(&["Page"]) {
            answer.unwrap();
        }
    }
}
