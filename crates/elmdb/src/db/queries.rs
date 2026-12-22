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

    // Only retry snapshots we own. A caller's transaction must keep its
    // original snapshot and observe any error from that snapshot.
    fn query_view<T>(&self, run: impl Fn(&ReadView<'_, '_>) -> Result<T>) -> Result<T> {
        if self.has_active_txn() { self.read_scoped(run) } else { retry_on_snapshot_expired(|| self.read_scoped(&run)) }
    }

    /// Compile and execute a query in one pinned snapshot.
    pub fn execute_query_spec(&self, spec: &QuerySpec, budgets: ExecBudgets<'_>) -> Result<QueryAnswer> {
        self.query_view(|view| view.execute_query_spec(spec, budgets))
    }

    /// Execute a query preserving Date, Uint8Array and BigInt literals.
    pub fn execute_query_spec_canonical(
        &self,
        spec: &CanonicalQuerySpec,
        budgets: ExecBudgets<'_>,
    ) -> Result<CanonicalQueryAnswer> {
        self.query_view(|view| view.execute_query_spec_canonical(spec, budgets))
    }
}
