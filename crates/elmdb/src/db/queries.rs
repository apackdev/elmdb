use super::*;

impl Database {
    /// Executes a typed integer-ID `LogicalPlan` directly (with full RYOW inside an active `transact_scoped`).
    pub fn execute_query(&self, plan: &LogicalPlan, budgets: ExecBudgets<'_>) -> Result<QueryOutput> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                let mut noop = elmdb_query::NoopReadRecorder;
                self.query_engine.execute_in_txn(&eng, ctx.txn(), ctx.schema(), plan, budgets, &mut noop)
            });
        }
        self.forbid_same_path_other_handle_read("query")?;
        retry_on_snapshot_expired(|| self.query_engine.execute(&eng, plan, budgets))
    }

    /// Shared single-snapshot (or active `transact()` RYOW) execution harness for `execute_query_spec`
    /// and `execute_query_spec_canonical`.
    pub(super) fn execute_query_spec_with<A>(
        &self,
        source: &QuerySource,
        want_explain: bool,
        budgets: ExecBudgets<'_>,
        mut compile: impl FnMut(
            &elmdb_engine::CompiledSchema,
            &mut dyn FnMut(&str) -> Result<Option<EntityKey>>,
        ) -> Result<LogicalPlan>,
        mut materialize: impl FnMut(
            &elmdb_engine::CompiledSchema,
            &LogicalPlan,
            elmdb_query::QueryResult,
            Option<&elmdb_query::ExplainPlan>,
            Option<&elmdb_query::Cursor>,
            &mut dyn FnMut(EntityKey) -> Result<Option<String>>,
        ) -> Result<A>,
    ) -> Result<A> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                let dbs = ctx.dbs();
                let schema = ctx.schema();
                let txn = ctx.txn();
                let pre = pre_resolve_source_ids_in_txn(txn, &dbs, source)?;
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
                    lookup_ext_id_in_txn(txn, &dbs, ext_id)
                };
                let plan = compile(schema, &mut lookup_ext)?;
                let mut noop = elmdb_query::NoopReadRecorder;
                let mut out = self.query_engine.execute_in_txn(&eng, txn, schema, &plan, budgets, &mut noop)?;
                if let Some(seed_map) = seed_ext_ids {
                    for (k, v) in seed_map {
                        out.resolved_ext_ids.entry(k).or_insert(v);
                    }
                }
                prefetch_unresolved_ext_ids_in_txn(txn, &dbs, &out.result, &mut out.resolved_ext_ids)?;
                let explain = want_explain.then_some(&out.explain);
                let resolved_ext_ids = &out.resolved_ext_ids;
                let mut lookup_key = |ek: EntityKey| Ok(resolved_ext_ids.get(&ek).cloned());
                materialize(schema, &plan, out.result, explain, out.next_cursor.as_ref(), &mut lookup_key)
            });
        }
        self.forbid_same_path_other_handle_read("query")?;
        retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| {
                let dbs = eng.dbs();
                let pre = pre_resolve_source_ids_in_txn(ro, &dbs, source)?;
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
                let plan = compile(schema, &mut lookup_ext)?;
                let mut noop = elmdb_query::NoopReadRecorder;
                let mut out = self.query_engine.execute_in_txn(&eng, ro, schema, &plan, budgets, &mut noop)?;
                if let Some(seed_map) = seed_ext_ids {
                    for (k, v) in seed_map {
                        out.resolved_ext_ids.entry(k).or_insert(v);
                    }
                }
                prefetch_unresolved_ext_ids_in_txn(ro, &dbs, &out.result, &mut out.resolved_ext_ids)?;
                let explain = want_explain.then_some(&out.explain);
                let resolved_ext_ids = &out.resolved_ext_ids;
                let mut lookup_key = |ek: EntityKey| Ok(resolved_ext_ids.get(&ek).cloned());
                materialize(schema, &plan, out.result, explain, out.next_cursor.as_ref(), &mut lookup_key)
            })
        })
    }

    /// Parses a string-named `QuerySpec` once at the boundary, executes it inside a single pinned MVCC
    /// snapshot (or active `transact()` for full RYOW), and materializes the external string-ID `QueryAnswer`
    /// in a single pass without cloning `spec` or building an intermediate `CanonicalQueryAnswer`.
    pub fn execute_query_spec(&self, spec: &QuerySpec, budgets: ExecBudgets<'_>) -> Result<QueryAnswer> {
        self.execute_query_spec_with(
            &spec.source,
            spec.explain,
            budgets,
            |schema, lookup_ext| compile_query_spec(schema, spec, lookup_ext),
            |schema, plan, result, explain, next_cursor, lookup_key| {
                materialize_query_answer(schema, plan, result, explain, next_cursor, lookup_key)
            },
        )
    }

    /// Executes a lossless `CanonicalQuerySpec` (preserving native `Date`/`Uint8Array`/`BigInt` literals
    /// and returning lossless `CanonicalQueryAnswer` without JSON expansion).
    pub fn execute_query_spec_canonical(
        &self,
        spec: &CanonicalQuerySpec,
        budgets: ExecBudgets<'_>,
    ) -> Result<CanonicalQueryAnswer> {
        self.execute_query_spec_with(
            &spec.spec.source,
            spec.spec.explain,
            budgets,
            |schema, lookup_ext| compile_query_spec_canonical(schema, spec, lookup_ext),
            |schema, plan, result, explain, next_cursor, lookup_key| {
                materialize_query_answer_canonical(schema, plan, result, explain, next_cursor, lookup_key)
            },
        )
    }
}
