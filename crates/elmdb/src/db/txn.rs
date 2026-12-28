use super::*;

/// Deterministic post-commit receipt returned by `Database::transact_scoped_receipt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedTransactReceipt<R> {
    pub value: R,
    pub seq: Option<u64>,
    /// Exact snapshot sequence read by this unit (for zero-write durability gating: `seq.unwrap_or(read_seq)`).
    pub read_seq: u64,
    pub durable: bool,
}

/// How a transaction starts.
#[derive(Debug, Clone, Copy)]
pub(super) enum Begin {
    /// On a snapshot, to take the writer lock at the first write. For a caller that may read first, or only read.
    Reading,
    /// Under the writer lock, for a caller that is certain to write and has read nothing.
    Writing,
}

/// Entity delta record delivered to host/JS `beforeCommit` hooks.
#[derive(Debug, Clone)]
pub struct HostEntityDelta {
    pub id: String,
    pub type_name: String,
    pub op: &'static str,
}

/// Edge delta record delivered to host/JS `beforeCommit` hooks.
#[derive(Debug, Clone)]
pub struct HostEdgeDelta {
    pub rel_kind: String,
    pub op: &'static str,
    pub source_id: String,
    pub target_id: String,
}

/// Per-round delta payload delivered to host/JS `beforeCommit` hooks (with pending `commit_seq`).
#[derive(Debug, Clone)]
pub struct HostHookDelta {
    pub commit_seq: u64,
    pub entities: Vec<HostEntityDelta>,
    pub edges: Vec<HostEdgeDelta>,
}

/// Host/JS synchronous `beforeCommit` callback invoked while the active transaction savepoint is parked
/// on the calling thread, allowing full RYOW `get`, `query`, `next_counter`, and `pending_commit_seq`.
pub type HostBeforeCommitFn = Arc<dyn Fn(&HostHookDelta) -> Result<Option<Vec<u8>>> + Send + Sync>;

pub(super) struct RegisteredHostHook {
    id: u64,
    pub(super) filter: elmdb_engine::commit::HookFilter,
    callback: HostBeforeCommitFn,
}

pub(super) type ScopedCommitMeta = (u64, elmdb_storage::CommitReceipt, bool);

impl Database {
    #[inline]
    pub(super) fn has_active_txn(&self) -> bool {
        try_with_active_txns(|m| m.try_borrow().map_or(true, |map| map.contains_key(&self.id))).unwrap_or(false)
    }

    /// Bindings must reject schema application before constructing a second writable handle.
    #[doc(hidden)]
    pub fn check_schema_open() -> Result<()> {
        Self::check_write_scope(None, "open with schema")
    }

    #[inline]
    pub(super) fn forbid_cross_db_write(&self, op_name: &str) -> Result<()> {
        Self::check_write_scope(Some(self.id), op_name)
    }

    pub(super) fn has_other_transaction(owner: Option<u64>) -> bool {
        try_with_active_txns(|m| m.try_borrow().map_or(true, |map| map.keys().any(|&id| Some(id) != owner)))
            .unwrap_or(false)
    }

    fn check_write_scope(owner: Option<u64>, op_name: &str) -> Result<()> {
        if Self::has_other_transaction(owner) {
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                format!(
                    "'{op_name}' cannot write to a different Database while an active transact() or beforeCommit hook is open on this thread"
                ),
            ));
        }
        Ok(())
    }

    /// Check scope on the calling thread, before dispatching work to another thread.
    /// A query on an unrelated database remains independent of this transaction.
    #[doc(hidden)]
    pub fn check_async_query(&self) -> Result<()> {
        self.forbid_active_scope("queryAsync")?;
        self.forbid_same_path_other_handle_read("queryAsync")
    }

    /// Maintenance jobs obey their synchronous admission rules on the originating thread.
    #[doc(hidden)]
    #[inline]
    pub fn forbid_inside_txn(&self, op_name: &str) -> Result<()> {
        self.forbid_active_scope(op_name)?;
        self.forbid_cross_db_write(op_name)
    }

    #[inline]
    fn forbid_active_scope(&self, op_name: &str) -> Result<()> {
        self.forbid_inside_read_scope(op_name)?;
        if self.has_active_txn() {
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                format!("'{op_name}' cannot be called inside an active transact() or beforeCommit hook"),
            ));
        }
        Ok(())
    }

    pub(super) fn with_active_ctx<R>(
        &self,
        f: impl FnOnce(&TxnCtx<'static, HardwoodKvStore, SystemClock>) -> Result<R>,
    ) -> Result<R> {
        ACTIVE_TXNS.with(|m| {
            let map = m.try_borrow().map_err(|_| {
                ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "cannot call Database methods re-entrantly inside a Rust beforeCommit hook; use the TxnCtx argument instead",
                )
            })?;
            let slot = map
                .get(&self.id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "expected active transaction on calling thread"))?;
            let ctx = slot.ctx.as_ref().ok_or_else(|| {
                ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "cannot call Database methods re-entrantly while a Rust beforeCommit hook owns &mut TxnCtx; use the TxnCtx argument instead",
                )
            })?;
            f(ctx)
        })
    }

    pub(super) fn with_active_ctx_mut<R>(
        &self,
        f: impl FnOnce(&mut TxnCtx<'static, HardwoodKvStore, SystemClock>) -> Result<R>,
    ) -> Result<R> {
        ACTIVE_TXNS.with(|m| {
            let mut map = m.try_borrow_mut().map_err(|_| {
                ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "cannot call Database methods re-entrantly inside a Rust beforeCommit hook; use the TxnCtx argument instead",
                )
            })?;
            let slot = map
                .get_mut(&self.id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "expected active transaction on calling thread"))?;
            let ctx = slot.ctx.as_mut().ok_or_else(|| {
                ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "cannot call Database methods re-entrantly while a Rust beforeCommit hook owns &mut TxnCtx; use the TxnCtx argument instead",
                )
            })?;
            let out = f(ctx);
            slot.phase = ctx.phase();
            out
        })
    }

    /// Runs a strictly-synchronous callback inside an atomic write transaction with native nested savepoints.
    ///
    /// - Outer `transact_scoped`: opens a write transaction, runs `f()`, runs `beforeCommit` hooks ONCE on commit
    ///   (unless `opts.run_before_commit == false`), commits atomically, and notifies `LiveQueryHub` once.
    /// - Nested `transact_scoped` (called re-entrantly on the same thread & database): opens a native
    ///   savepoint; returning `Err` rolls back ONLY the inner savepoint while outer writes stay visible via RYOW.
    ///   `beforeCommit` never fires on inner savepoint release.
    ///
    /// It returns no receipt. With `opts.wait_durable`, only [`Self::transact_scoped_receipt`] tells whether the
    /// sync succeeded.
    pub fn transact_scoped<R>(&self, opts: TransactOptions, f: impl FnOnce() -> Result<R>) -> Result<R> {
        Ok(self.transact_scoped_receipt(opts, f)?.value)
    }

    /// Executes `f` inside an atomic transaction (or nested savepoint) and returns a deterministic
    /// post-commit receipt `{ value, seq, read_seq, durable }`.
    pub fn transact_scoped_receipt<R>(
        &self,
        opts: TransactOptions,
        f: impl FnOnce() -> Result<R>,
    ) -> Result<ScopedTransactReceipt<R>> {
        let eng = self.enter_op()?;
        self.forbid_inside_read_scope("transact")?;
        self.require_writable()?;
        self.forbid_cross_db_write("transact")?;
        if self.has_active_txn() {
            if opts.wait_durable {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "waitDurable: true cannot be used inside a nested transaction",
                ));
            }
            if opts.holds.is_some() {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "holds cannot be used inside a nested transaction",
                ));
            }
            if !opts.run_before_commit {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "runBeforeCommit: false cannot be used inside a nested transaction, whose writes the outermost commits",
                ));
            }
            let (value, read_seq, _) = self.transact_scoped_with_receipt(&eng, opts, Begin::Reading, f)?;
            return Ok(ScopedTransactReceipt { value, seq: None, read_seq, durable: false });
        }
        let op = crate::diagnostics::Op::transact(opts.wait_durable);
        let res = op.in_scope(|| {
            let (value, read_seq, meta) = self.transact_scoped_with_receipt(&eng, opts, Begin::Reading, f)?;
            match meta {
                None => {
                    let durable = if read_seq == 0 {
                        true
                    } else if opts.wait_durable {
                        self.store.sync_seq(read_seq)?;
                        true
                    } else {
                        self.store.durable(u64_to_seq(read_seq)).map_err(|e| ElmdbError::from(StorageError::from(e)))?
                            == Durability::Durable
                    };
                    Ok(ScopedTransactReceipt { value, seq: None, read_seq, durable })
                }
                Some((seq, _commit_receipt, durable)) => {
                    op.record_durable(durable);
                    Ok(ScopedTransactReceipt { value, seq: Some(seq), read_seq, durable })
                }
            }
        });
        op.ended(res)
    }

    #[allow(clippy::type_complexity)]
    pub(super) fn transact_scoped_with_receipt<R>(
        &self,
        eng: &OpGuard<'_>,
        opts: TransactOptions,
        begin: Begin,
        f: impl FnOnce() -> Result<R>,
    ) -> Result<(R, u64, Option<ScopedCommitMeta>)> {
        if self.has_active_txn() {
            struct NestedGuard {
                db_id: u64,
                sp_depth: u32,
                cursors_touched: bool,
                receipt_len: usize,
                cursor_mark: (usize, usize),
                armed: bool,
            }
            impl Drop for NestedGuard {
                fn drop(&mut self) {
                    if self.armed {
                        let _ = try_with_active_txns(|m| {
                            if let Ok(mut map) = m.try_borrow_mut()
                                && let Some(slot) = map.get_mut(&self.db_id)
                            {
                                if let Some(ctx) = slot.ctx.as_mut() {
                                    ctx.abort_savepoint(self.sp_depth);
                                    slot.phase = ctx.phase();
                                }
                                slot.cursors_touched = self.cursors_touched;
                                slot.cursor_receipts.truncate(self.receipt_len);
                                slot.cursor_reads.restore(self.cursor_mark);
                            }
                        });
                    }
                }
            }

            let mut guard = ACTIVE_TXNS.with(|m| -> Result<NestedGuard> {
                let mut map = m.try_borrow_mut().map_err(|_| {
                    ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        "cannot nest transact() inside a Rust beforeCommit hook; use the TxnCtx argument instead",
                    )
                })?;
                let slot = map
                    .get_mut(&self.id)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "expected active transaction"))?;
                let ctx = slot.ctx.as_mut().ok_or_else(|| {
                    ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        "cannot nest transact() while a Rust beforeCommit hook owns &mut TxnCtx; use the TxnCtx argument instead",
                    )
                })?;
                let depth = ctx.push_savepoint()?;
                slot.phase = ctx.phase();
                Ok(NestedGuard {
                    db_id: self.id,
                    sp_depth: depth,
                    cursors_touched: slot.cursors_touched,
                    receipt_len: slot.cursor_receipts.len(),
                    cursor_mark: slot.cursor_reads.mark(),
                    armed: true,
                })
            })?;
            // One guard unwinds the engine and binding state on a callback
            // error, a failed release, or a panic. Released children remain
            // part of their parent's receipt range.
            let val = f()?;
            let read_seq = ACTIVE_TXNS.with(|m| -> Result<u64> {
                let mut map = m.borrow_mut();
                let slot = map
                    .get_mut(&self.id)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Closed, "active transaction was aborted"))?;
                let ctx = slot.ctx.as_mut().ok_or_else(|| {
                    ElmdbError::new(ErrorCode::Internal, "active txn ctx missing on savepoint commit")
                })?;
                ctx.commit_savepoint(guard.sp_depth)?;
                slot.phase = ctx.phase();
                Ok(slot.phase.reads_from())
            })?;
            guard.armed = false;
            return Ok((val, read_seq, None));
        }

        let mut ctx = match begin {
            Begin::Reading => eng.arc().begin_owned_txn()?,
            Begin::Writing => eng.arc().begin_owned_write_txn()?,
        };
        if let Some(req_seq) = opts.holds {
            let target = js_safe_to_seq(req_seq).map_err(|e| ElmdbError::from(StorageError::from(e)))?;
            if target != Seq::NONE {
                ctx.ensure_write_ready()?;
            }
            let held = ctx.txn_mut_clean().holds_in_tx(target).map_err(|e| ElmdbError::from(StorageError::from(e)))?;
            if !held {
                return Err(ElmdbError::new(
                    ErrorCode::DurabilityLost,
                    format!("commit sequence {req_seq} is no longer held in database history"),
                ));
            }
        }
        let phase = ctx.phase();
        ACTIVE_TXNS.with(|m| -> Result<()> {
            let mut map = m.try_borrow_mut().map_err(|_| {
                ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "re-entrant transaction start while active transaction map is borrowed",
                )
            })?;
            map.insert(
                self.id,
                ActiveTxnSlot {
                    canonical_dir: self.canonical_dir.clone(),
                    ctx: Some(ctx),
                    phase,
                    cursors_touched: false,
                    cursor_receipts: Vec::new(),
                    cursor_reads: Default::default(),
                },
            );
            Ok(())
        })?;

        struct OuterGuard {
            db_id: u64,
            armed: bool,
        }
        impl Drop for OuterGuard {
            fn drop(&mut self) {
                if self.armed {
                    let _ = try_with_active_txns(|m| {
                        if let Ok(mut map) = m.try_borrow_mut() {
                            // Dropping `ActiveTxnSlot` aborts the root RwTxn and releases WriterLock.
                            let _ = map.remove(&self.db_id);
                        }
                    });
                }
            }
        }

        let mut guard = OuterGuard { db_id: self.id, armed: true };
        let value = f()?;
        if opts.run_before_commit {
            self.run_combined_hook_cascade(eng)?;
        }
        guard.armed = false;
        drop(guard);
        let slot = ACTIVE_TXNS
            .with(|m| m.borrow_mut().remove(&self.id))
            .ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "active txn slot missing on commit"))?;
        let mut ctx =
            slot.ctx.ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "active txn ctx missing on commit"))?;
        let committed_schema = Arc::clone(ctx.schema());
        finalize_hardwood_feed_and_cursors(&mut ctx, slot.cursors_touched)?;
        let final_read_seq = ctx.phase().reads_from();
        let committed = ctx.finish_and_commit_with_sync(true, opts.wait_durable)?;
        let out_meta = match committed {
            Some(outcome) => {
                if let Some(ref s) = outcome.summary {
                    // Report index writes at the previous sequence first. The hub then knows the unit's
                    // `maint_seq` and doesn't take the commit for an unseen maintenance write.
                    if let Some(writes) = &outcome.index_writes {
                        self.notify_index_writes(s.prev_seq, s.schema_epoch, writes.maint, &writes.indexes);
                    }
                    self.hub.notify_commit(&committed_schema, s, self.watch_clock_ms());
                }
                Some((outcome.commit_seq, outcome.receipt, outcome.durable))
            }
            None => None,
        };
        Ok((value, final_read_seq, out_meta))
    }

    pub(super) fn run_combined_hook_cascade(&self, eng: &EngineHandle) -> Result<()> {
        for round in 0..=MAX_HOOK_ROUNDS {
            let round_snap = self.with_active_ctx_mut(|ctx| ctx.take_hook_round())?;
            let Some(snap) = round_snap else {
                return Ok(());
            };
            let (matching_host, has_rust) = self.with_active_ctx(|ctx| {
                let has_rust = eng.has_matching_hooks_in_schema(ctx.schema(), &snap.touched_types);
                let mut guard = self.host_hooks.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut matching_host = Vec::new();
                let hooks = guard.as_mut().ok_or_else(|| ElmdbError::new(ErrorCode::Closed, "database is closed"))?;
                for hook in hooks {
                    if hook.filter.resolve(ctx.schema()).intersects(&snap.touched_types) {
                        matching_host.push(Arc::clone(&hook.callback));
                    }
                }
                Ok((matching_host, has_rust))
            })?;
            if matching_host.is_empty() && !has_rust {
                self.with_active_ctx_mut(|ctx| ctx.finish_hook_round())?;
                return Ok(());
            }
            if round == MAX_HOOK_ROUNDS {
                return Err(ElmdbError::new(
                    ErrorCode::HookCycleLimit,
                    format!("beforeCommit hook cascade exceeded {MAX_HOOK_ROUNDS} rounds"),
                ));
            }
            let host_delta = if !matching_host.is_empty() {
                Some(self.with_active_ctx(|ctx| build_host_hook_delta(ctx, &snap))?)
            } else {
                None
            };
            if has_rust {
                // Temporarily take `ctx` out of `ACTIVE_TXNS` so NO `RefCell` borrow is held across the
                // Rust `beforeCommit` callback. Re-entering `&Database` from the callback sees the slot
                // present (`has_active_txn() == true`) with `ctx == None`, returning `InvalidArgument`
                // cleanly instead of panicking with `BorrowMutError` or deadlocking on `WriterLock`.
                let taken_ctx = ACTIVE_TXNS.with(|m| -> Result<TxnCtx<'static, HardwoodKvStore, SystemClock>> {
                    let mut map = m.borrow_mut();
                    map.get_mut(&self.id)
                        .and_then(|slot| slot.ctx.take())
                        .ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "active txn ctx missing for rust hook"))
                })?;
                let mut restore = RestoreCtxGuard { db_id: self.id, ctx: Some(taken_ctx) };
                let rust_res = restore
                    .ctx
                    .as_mut()
                    .expect("taken_ctx")
                    .run_rust_hooks_for_round(&snap.touched_types)
                    .and_then(|()| restore.ctx.as_mut().expect("taken_ctx").flush_projections());
                drop(restore);
                rust_res?;
            }
            if let Some(ref delta) = host_delta {
                for cb in matching_host {
                    // No RefCell borrow is held while calling `cb`, so JS hooks can freely call
                    // `get`, `query`, `nextCounter`, `executeWireBatch`, and nested `transact`!
                    match cb(delta) {
                        Ok(Some(wire_bytes)) => {
                            decode_batch(&wire_bytes).and_then(|ops| {
                                self.with_active_ctx_mut(|ctx| ctx.exec_batch_and_flush(&ops).map(|_| ()))
                            })?;
                        }
                        Ok(None) => {}
                        Err(err) => return Err(err),
                    }
                }
            }
            self.with_active_ctx_mut(|ctx| ctx.finish_hook_round())?;
        }
        Ok(())
    }

    /// Executes an atomic batch of `WireOp` mutations, automatically joining an active `transact_scoped`
    /// (with instant RYOW projection flushing) or running as its own atomic transaction.
    pub fn execute_batch(&self, ops: &[WireOp]) -> Result<BatchOutcome> {
        let eng = self.enter_op()?;
        self.forbid_inside_read_scope("executeBatch")?;
        self.require_writable()?;
        self.forbid_cross_db_write("executeBatch")?;
        if self.has_active_txn() {
            return self.with_active_ctx_mut(|ctx| {
                let created_ids = ctx.exec_batch_and_flush(ops)?;
                Ok(BatchOutcome {
                    commit_seq: None,
                    receipt: elmdb_storage::CommitReceipt { txnid: 0 },
                    created_ids,
                    summary: None,
                })
            });
        }
        let op = crate::diagnostics::Op::write(false);
        let res = op.in_scope(|| self.execute_batch_single(&eng, ops));
        op.ended(res)
    }

    pub(super) fn execute_batch_single(&self, eng: &OpGuard<'_>, ops: &[WireOp]) -> Result<BatchOutcome> {
        // Single choke point: standalone batches route through `transact_scoped_with_receipt` so host/JS
        // `beforeCommit` hooks enjoy identical RYOW `get`/`query`/`nextCounter` and we return
        // the exact committed `(commit_seq, CommitReceipt)` (never a phantom seq on empty/no-op batches!).
        // Its caller has read nothing, so there is nothing that another writer's schema change or rebuild
        // could invalidate, and no conflict to report.
        let begin = if ops.is_empty() { Begin::Reading } else { Begin::Writing };
        let (created_ids, _read_seq, committed) =
            self.transact_scoped_with_receipt(eng, TransactOptions::default(), begin, || {
                self.with_active_ctx_mut(|ctx| ctx.exec_batch_and_flush(ops))
            })?;
        let (commit_seq, receipt) = match committed {
            Some((seq, receipt, _durable)) => (Some(seq), receipt),
            None => (None, elmdb_storage::CommitReceipt { txnid: 0 }),
        };
        Ok(BatchOutcome { commit_seq, receipt, created_ids, summary: None })
    }

    /// Decodes a binary `elmdb-wire` batch buffer, executes it atomically, and returns `BatchResult`.
    pub fn execute_wire_batch(&self, payload: &[u8]) -> Result<BatchResult> {
        let outcome = self.execute_batch(&decode_batch(payload)?)?;
        Ok(BatchResult {
            commit_seq: outcome.commit_seq,
            txnid: outcome.receipt.txnid,
            created_ids: outcome.created_ids,
        })
    }

    /// Atomically increments generic transactional counter `name` (`1, 2, ...`).
    /// Joins active `transact_scoped` / `beforeCommit` savepoints and rolls back cleanly on abort.
    pub fn next_counter(&self, name: &str) -> Result<u64> {
        self.next_counter_bounded(name, u64::MAX)
    }

    /// Atomically increments generic transactional counter `name` iff the new value is `<= max_value`
    /// (changing nothing when the bound would be exceeded).
    pub fn next_counter_bounded(&self, name: &str, max_value: u64) -> Result<u64> {
        let eng = self.enter_op()?;
        self.forbid_inside_read_scope("nextCounter")?;
        self.require_writable()?;
        self.forbid_cross_db_write("nextCounter")?;
        if self.has_active_txn() {
            return self.with_active_ctx_mut(|ctx| ctx.next_counter_bounded(name, max_value));
        }
        let (next, schema, summary) = eng.next_counter_bounded_with_summary(name, max_value)?;
        self.hub.notify_commit(&schema, &summary, self.watch_clock_ms());
        Ok(next)
    }

    /// Reads generic transactional counter `name` (`0` if unset), seeing uncommitted writes inside `transact`.
    pub fn get_counter(&self, name: &str) -> Result<u64> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| ctx.get_counter(name));
        }
        self.forbid_same_path_other_handle_read("getCounter")?;
        retry_on_snapshot_expired(|| eng.get_counter(name))
    }

    /// Sets generic transactional counter `name` to `value` (rolls back on savepoint/txn abort).
    pub fn set_counter(&self, name: &str, value: u64) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_read_scope("setCounter")?;
        self.require_writable()?;
        self.forbid_cross_db_write("setCounter")?;
        if self.has_active_txn() {
            return self.with_active_ctx_mut(|ctx| ctx.set_counter(name, value));
        }
        let (schema, summary) = eng.set_counter_with_summary(name, value)?;
        self.hub.notify_commit(&schema, &summary, self.watch_clock_ms());
        Ok(())
    }

    /// Runs an atomic read-write closure inside a single write transaction (Rust `&mut TxnCtx` API).
    /// Routes through the unified `transact_scoped` hook/commit pipeline so both Rust and host/JS
    /// `beforeCommit` hooks run, live watches receive direct delta notifications, and read-only/empty
    /// closures abort cleanly without bumping `commit_seq`.
    pub fn transact<R>(&self, f: impl FnOnce(&mut TxnCtx<'_, HardwoodKvStore, SystemClock>) -> Result<R>) -> Result<R> {
        self.forbid_inside_txn("transact")?;
        self.transact_scoped(TransactOptions::default(), || {
            // Temporarily take `ctx` out of `ACTIVE_TXNS` while keeping the slot present (`ctx: None`),
            // so any re-entrant `&Database` call inside `f` returns `InvalidArgument` cleanly instead
            // of panicking with `BorrowMutError` or deadlocking on `WriterLock`.
            let taken_ctx = ACTIVE_TXNS.with(|m| -> Result<TxnCtx<'static, HardwoodKvStore, SystemClock>> {
                let mut map = m.borrow_mut();
                map.get_mut(&self.id)
                    .and_then(|slot| slot.ctx.take())
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "active txn ctx missing for transact"))
            })?;
            let mut restore = RestoreCtxGuard { db_id: self.id, ctx: Some(taken_ctx) };
            let res = f(restore.ctx.as_mut().expect("taken_ctx"));
            drop(restore);
            res
        })
    }

    pub fn register_before_commit(&self, hook: BeforeCommitHook<HardwoodKvStore, SystemClock>) -> Result<u64> {
        let eng = self.enter_op()?;
        // The transaction can have left out values that nobody asked for by then (`EntityDelta`).
        self.forbid_active_scope("registerBeforeCommit")?;
        self.require_writable()?;
        Ok(eng.register_before_commit(hook))
    }

    /// Registers a host/JS `beforeCommit` hook that runs with the active transaction parked on the thread,
    /// enabling full RYOW `get`, `query`, `next_counter`, and `pending_commit_seq` inside the callback.
    pub fn register_host_before_commit(&self, wants: TypeMask, callback: HostBeforeCommitFn) -> Result<u64> {
        let _eng = self.enter_op()?;
        self.forbid_inside_read_scope("registerBeforeCommit")?;
        self.require_writable()?;
        // mutant-skip: replace \| with \^ in Database::register_host_before_commit
        // Disjoint bits: `HOST_HOOK_ID_FLAG` (`1 << 48`) is strictly above the monotonic hook counter
        // starting at 1, so bitwise OR and XOR produce identical IDs until 2^48 hooks are registered.
        let id = HOST_HOOK_ID_FLAG | self.next_host_hook_id.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.host_hooks.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.lifecycle.closed.load(Ordering::SeqCst) {
            return Err(ElmdbError::new(ErrorCode::Closed, "database is closed"));
        }
        guard
            .as_mut()
            .ok_or_else(|| ElmdbError::new(ErrorCode::Closed, "database is closed"))?
            .push(RegisteredHostHook { id, filter: elmdb_engine::commit::HookFilter::new(wants), callback });
        Ok(id)
    }

    pub fn unregister_before_commit(&self, id: u64) -> bool {
        if (id & HOST_HOOK_ID_FLAG) != 0 {
            let removed = {
                let mut guard = self.host_hooks.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.as_mut().and_then(|hooks| hooks.iter().position(|h| h.id == id).map(|pos| hooks.remove(pos)))
            };
            let found = removed.is_some();
            // Drop hook closure strictly outside `self.host_hooks` mutex (no re-entrant drop deadlock).
            drop(removed);
            return found;
        }
        let Ok(eng) = self.enter_op() else {
            return false;
        };
        eng.unregister_before_commit(id)
    }

    /// Stores the embeddings of `ext_id` for vector index `index_name`, replacing any it already had.
    /// See [`Self::set_embeddings_batch`].
    pub fn set_embeddings(&self, index_name: &str, ext_id: &str, vectors: &[Vec<f32>]) -> Result<()> {
        self.set_embeddings_batch(&[(index_name, ext_id, vectors)])
    }

    /// Stores embeddings for a batch of `(index_name, ext_id, vectors)`, all or none.
    ///
    /// Inside `transact()` or a `beforeCommit` hook the batch joins that unit: it commits or rolls back
    /// with it, and later queries in the unit see it. Otherwise it commits on its own. Changing a source
    /// field afterwards retires the embeddings, so write the field first.
    ///
    /// Embeddings are derived from fields the change feed already reports. They therefore add no
    /// `changedSince` entry and run no `beforeCommit` hook, which also keeps a consumer that computes
    /// embeddings from the feed from triggering itself. Live queries over the index do rerun.
    pub fn set_embeddings_batch(&self, entries: &[(&str, &str, &[Vec<f32>])]) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_read_scope("setEmbeddings")?;
        self.require_writable()?;
        self.forbid_cross_db_write("setEmbeddings")?;
        if entries.is_empty() {
            return Ok(());
        }
        if self.has_active_txn() {
            return self.with_active_ctx_mut(|ctx| {
                ctx.write_index_data(|txn, schema, dbs| {
                    elmdb_vec::set_entity_embeddings_batch_by_ext_id_in_txn(txn, schema, dbs, entries)
                })
            });
        }
        let (touched, mr) = elmdb_vec::set_entity_embeddings_batch_by_ext_id(&eng, entries)?;
        self.notify_index_writes(mr.seq, mr.schema_epoch, mr.maint, &touched);
        Ok(())
    }

    /// Tells live queries over `index_ids` that one write changed index data that no row delta covers.
    fn notify_index_writes(&self, seq: u64, schema_epoch: u64, maint: (u64, u64), index_ids: &[elmdb_engine::IndexId]) {
        self.hub.notify_subdb_writes_with_maint(seq, schema_epoch, maint, index_ids, &[0x01], self.watch_clock_ms());
    }
}

pub(super) fn build_host_hook_delta(
    ctx: &TxnCtx<'static, HardwoodKvStore, SystemClock>,
    snap: &HookRoundSnapshot,
) -> Result<HostHookDelta> {
    let sc = ctx.schema();
    let entities =
        snap.entity_deltas
            .iter()
            .filter_map(|d| {
                if d.before.is_none() && d.after.is_none() {
                    return None;
                }
                let type_name = sc.type_by_id(d.type_id).map(|t| t.name.clone()).unwrap_or_default();
                let id = d.after.as_ref().or(d.before.as_ref()).map(|r| r.header.ext_id.clone()).unwrap_or_default();
                let op =
                    match (&d.before, &d.after) {
                        (None, Some(_)) => "create",
                        (Some(_), None) => "destroy",
                        (Some(b), Some(a)) if b.header.is_trashed() != a.header.is_trashed() => {
                            if a.header.is_trashed() { "trash" } else { "restore" }
                        }
                        _ => "update",
                    };
                Some(HostEntityDelta { id, type_name, op })
            })
            .collect();
    // A cascade removes the endpoint lookup before hooks run. Keep the original
    // external IDs for this round without scanning all deltas for every edge.
    let mut deleted = std::collections::HashMap::new();
    if !snap.edge_deltas.is_empty() {
        for d in &snap.entity_deltas {
            if d.after.is_none()
                && let Some(before) = &d.before
            {
                deleted.insert(d.key, &before.header.ext_id);
            }
        }
    }
    let endpoint_id = |key: EntityKey| -> Result<String> {
        if let Some(id) = deleted.get(&key) {
            return Ok((*id).clone());
        }
        Ok(ctx.resolve_ext_id(key)?.unwrap_or_else(|| format!("__deleted:{}", key.0)))
    };
    let mut edges = Vec::with_capacity(snap.edge_deltas.len());
    for e in &snap.edge_deltas {
        if e.before.is_none() && e.after.is_none() {
            continue;
        }
        let rel_kind = sc.relation_by_id(e.kind).map(|r| r.name.clone()).unwrap_or_default();
        let op = match (&e.before, &e.after) {
            (None, Some(_)) => "link",
            (Some(_), None) => "unlink",
            _ => "update",
        };
        let endpoints = e.after.as_ref().or(e.before.as_ref()).map(|pe| (pe.src, pe.dst));
        let (source_id, target_id) = match endpoints {
            Some((src_key, dst_key)) => (endpoint_id(src_key)?, endpoint_id(dst_key)?),
            None => (String::new(), String::new()),
        };
        edges.push(HostEdgeDelta { rel_kind, op, source_id, target_id });
    }
    Ok(HostHookDelta { commit_seq: snap.commit_seq, entities, edges })
}

pub(super) struct RestoreCtxGuard {
    db_id: u64,
    ctx: Option<TxnCtx<'static, HardwoodKvStore, SystemClock>>,
}

/// Resolve a sorted set of affected keys from row headers, without reading field blobs.
pub(super) fn append_feed_rows(
    txn: &impl KvRead,
    dbs: &elmdb_engine::SystemDbs,
    keys: &[EntityKey],
    entries: &mut Vec<FeedDeltaEntry>,
) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let ne_keys: Vec<_> = keys.iter().map(|key| key.to_ne_bytes()).collect();
    txn.get_many_with(dbs.entities, &ne_keys, |_, opt_raw| -> Result<()> {
        if let Some(raw) = opt_raw {
            let (hdr, _) = decode_row_header_ref(raw)?;
            entries.push(FeedDeltaEntry { entity_id: hdr.ext_id.to_owned(), type_id: hdr.type_id.0, destroyed: false });
        }
        Ok(())
    })
}

/// Writes same-commit `TREE_FEED` entries for all coalesced entity mutations and living relation
/// endpoints, and prunes `TREE_FEED` below `min(active cursors)` once at unit commit finalization
/// whenever any cursor was advanced or reset in this unit (`api-decisions.md` §14).
pub(super) fn finalize_hardwood_feed_and_cursors(
    ctx: &mut TxnCtx<'_, HardwoodKvStore, SystemClock>,
    cursors_touched: bool,
) -> Result<()> {
    if !ctx.is_dirty() {
        return Ok(());
    }
    ctx.ensure_write_ready()?;
    ctx.flush_projections()?;
    let commit_seq = u64_to_seq(ctx.commit_seq());
    let mut entries: Vec<FeedDeltaEntry> = Vec::new();
    let mut destroyed_keys: FxHashSet<EntityKey> = FxHashSet::default();

    for d in ctx.entity_deltas() {
        let Some(row) = d.after.as_ref().or(d.before.as_ref()) else {
            continue;
        };
        let destroyed = d.after.is_none();
        if destroyed {
            destroyed_keys.insert(d.key);
        }
        entries.push(FeedDeltaEntry { entity_id: row.header.ext_id.clone(), type_id: d.type_id.0, destroyed });
    }

    let mut edge_endpoints: Vec<EntityKey> = ctx
        .edge_deltas()
        .into_iter()
        .filter_map(|e| e.after.as_ref().or(e.before.as_ref()))
        .flat_map(|edge| [edge.src, edge.dst])
        .filter(|key| !destroyed_keys.contains(key))
        .collect();
    edge_endpoints.sort_unstable();
    edge_endpoints.dedup();
    append_feed_rows(ctx.txn(), &ctx.dbs(), &edge_endpoints, &mut entries)?;

    let hw_tx = ctx.txn_mut();
    if !entries.is_empty() {
        hw_tx.write_feed_entries_in_tx(commit_seq, entries).map_err(|e| ElmdbError::from(StorageError::from(e)))?;
    }
    if cursors_touched {
        hw_tx.prune_feed_to_active_cursors_in_tx().map_err(|e| ElmdbError::from(StorageError::from(e)))?;
    }
    Ok(())
}

impl Drop for RestoreCtxGuard {
    fn drop(&mut self) {
        if let Some(ctx) = self.ctx.take() {
            let phase = ctx.phase();
            let _ = try_with_active_txns(|m| {
                if let Ok(mut map) = m.try_borrow_mut()
                    && let Some(slot) = map.get_mut(&self.db_id)
                {
                    slot.phase = phase;
                    slot.ctx = Some(ctx);
                }
            });
        }
    }
}
