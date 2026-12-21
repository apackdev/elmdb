use super::*;

// A rolled-back persisted counter can be reused by another handle. Return an
// opaque, unit-local receipt for pending revisions instead. Both columns are
// monotonic, including across aborted savepoints, so either lookup is binary.
static NEXT_CURSOR_RECEIPT: StdAtomicU64 = StdAtomicU64::new(1);

/// Projection cursor and its compare-and-set identity. After advancing in a
/// transaction, read again after commit to obtain a persistent receipt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorReceipt {
    value: StoredCursorValue,
    pending: Option<u64>,
}

impl std::ops::Deref for CursorReceipt {
    type Target = StoredCursorValue;

    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl CursorReceipt {
    /// Reconstruct a binding receipt. Validated against the issuing unit on use.
    #[doc(hidden)]
    pub fn from_raw(value: StoredCursorValue, pending: Option<u64>) -> Self {
        Self { value, pending }
    }

    /// The binding transports pending IDs separately from committed revisions.
    #[doc(hidden)]
    pub fn pending_id(&self) -> Option<u64> {
        self.pending
    }
}

/// A reset cannot be detected by comparing two absent cursor values. For
/// typed reads, track the first valid read per name, including raw mutations.
#[derive(Default)]
pub(super) struct CursorReads {
    // Read callbacks borrow the active transaction immutably.
    reads: RefCell<Vec<(u64, Box<str>)>>,
    first_live: FxHashMap<Arc<str>, usize>,
    undo: Vec<(Arc<str>, Option<usize>)>,
}

impl CursorReads {
    pub(super) fn mark(&self) -> (usize, usize) {
        (self.reads.borrow().len(), self.undo.len())
    }

    pub(super) fn restore(&mut self, (reads, changes): (usize, usize)) {
        self.reads.get_mut().truncate(reads);
        for (name, previous) in self.undo.drain(changes..).rev() {
            if let Some(index) = previous {
                self.first_live.insert(name, index);
            } else {
                self.first_live.remove(&name);
            }
        }
    }

    fn invalidate(&mut self, name: &str) {
        let end = self.reads.get_mut().len();
        if self.first_live.get(name).copied().unwrap_or_default() == end {
            return;
        }
        let key: Arc<str> = name.into();
        let old = self.first_live.insert(key.clone(), end);
        self.undo.push((key, old));
    }

    fn valid(&self, name: &str, id: u64) -> bool {
        let reads = self.reads.borrow();
        reads.binary_search_by_key(&id, |(token, _)| *token).is_ok_and(|index| {
            index >= self.first_live.get(name).copied().unwrap_or_default() && reads[index].1.as_ref() == name
        })
    }
}

impl Database {
    /// Only a native transaction, including its read-only children, can issue a typed receipt.
    #[doc(hidden)]
    pub fn cursor_read_receipt(&self, name: &str) -> Option<u64> {
        ACTIVE_TXNS.with(|m| {
            let active = m.borrow();
            let slot = active.get(&self.id)?;
            let id = NEXT_CURSOR_RECEIPT.fetch_add(1, Ordering::Relaxed);
            slot.cursor_reads.reads.borrow_mut().push((id, name.into()));
            Some(id)
        })
    }

    /// Read callbacks have no writer savepoint. Drop their receipts on error.
    #[doc(hidden)]
    pub fn with_cursor_read_scope<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let start = ACTIVE_TXNS.with(|m| m.borrow().get(&self.id).map(|s| s.cursor_reads.mark().0));
        let result = f();
        if let Some(start) = start
            && result.is_err()
        {
            ACTIVE_TXNS.with(|m| {
                if let Some(slot) = m.borrow().get(&self.id) {
                    slot.cursor_reads.reads.borrow_mut().truncate(start);
                }
            });
        }
        result
    }

    /// Check after binding input conversion, which can re-enter the database.
    #[doc(hidden)]
    pub fn check_cursor_read(&self, name: &str, id: u64) -> Result<()> {
        if ACTIVE_TXNS.with(|m| m.borrow().get(&self.id).is_some_and(|s| s.cursor_reads.valid(name, id))) {
            Ok(())
        } else {
            Err(ElmdbError::new(ErrorCode::InvalidArgument, "stale cursor or inactive savepoint"))
        }
    }

    pub(super) fn cursor_receipt(&self, value: StoredCursorValue) -> CursorReceipt {
        CursorReceipt { pending: self.pending_cursor_receipt(value.rev), value }
    }

    /// Reads bounded entity deltas from `TREE_FEED` (`api-decisions.md` §14).
    ///
    /// Inside an active unit, strictly bounds the scan at `<= BE(read_seq)` and never calls
    /// `Db::changes()`. Outside a unit this queues behind feed pruning.
    /// If another database's transaction owns the thread, the actor read
    /// returns `InvalidArgument` to avoid a circular wait.
    pub fn changed_since(&self, types: &[&str], position: &ChangedPosition, limit: usize) -> Result<ChangedEntities> {
        if self.has_active_txn() {
            return self.read_scoped(|view| view.changed_since(types, position, limit));
        }
        let eng = self.enter_op()?;
        self.forbid_same_path_other_handle_read("changedSince")?;
        // Queue behind post-commit pruning on the actor. Resolve names and
        // scan through the watermark on the very same snapshot.
        retry_on_snapshot_expired(|| {
            let (ro, schema) = eng.begin_read_pinned()?;
            let type_ids: Vec<u16> =
                types.iter().filter_map(|name| schema.type_by_name_any(name).map(|td| td.id.0)).collect();
            let result = ro.changed_since(&type_ids, position, u64_to_seq(ro.txnid()), limit);
            ro.finish()?;
            result.map_err(|e| ElmdbError::from(StorageError::from(e)))
        })
    }

    /// Returns a binding-local receipt for a revision staged in this unit.
    /// Committed revisions keep their ordinary persisted representation.
    #[doc(hidden)]
    pub fn pending_cursor_receipt(&self, revision: u64) -> Option<u64> {
        ACTIVE_TXNS.with(|m| {
            let active = m.borrow();
            let receipts = &active.get(&self.id)?.cursor_receipts;
            let index = receipts.binary_search_by_key(&revision, |&(rev, _)| rev).ok()?;
            Some(receipts[index].1)
        })
    }

    /// Rejects provisional receipts outside their issuing transaction.
    #[doc(hidden)]
    pub fn resolve_pending_cursor_receipt(&self, token: u64) -> Result<u64> {
        ACTIVE_TXNS
            .with(|m| {
                let active = m.borrow();
                let receipts = &active.get(&self.id)?.cursor_receipts;
                let index = receipts.binary_search_by_key(&token, |&(_, receipt)| receipt).ok()?;
                Some(receipts[index].0)
            })
            .ok_or_else(|| ElmdbError::new(ErrorCode::CursorMoved, "pending cursor receipt belongs to another unit"))
    }

    /// Reads projection cursor `name` (RYOW inside an active unit, snapshot read outside).
    pub fn read_cursor(&self, name: &str) -> Result<Option<CursorReceipt>> {
        let _eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| {
                ctx.txn()
                    .read_cursor_in_tx(name)
                    .map(|c| c.map(|v| self.cursor_receipt(v)))
                    .map_err(|e| ElmdbError::from(StorageError::from(e)))
            });
        }
        self.forbid_same_path_other_handle_read("cursor")?;
        retry_on_snapshot_expired(|| {
            self.store
                .read_cursor(name)
                .map(|c| c.map(|v| CursorReceipt::from_raw(v, None)))
                .map_err(|e| ElmdbError::from(StorageError::from(e)))
        })
    }

    /// Advances (or creates) projection cursor `name` inside an active unit with `(native_pin, rev)` CAS.
    pub fn advance_cursor(
        &self,
        name: &str,
        expected: Option<&CursorReceipt>,
        spec: &CursorAdvanceSpec,
    ) -> Result<CursorReceipt> {
        let _eng = self.enter_op()?;
        self.forbid_inside_read_scope("advanceCursor")?;
        self.require_writable()?;
        if !self.has_active_txn() {
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                "advanceCursor() must be called inside an active transact() unit",
            ));
        }
        if let Some(receipt) = expected
            && receipt.pending != self.pending_cursor_receipt(receipt.rev)
        {
            return Err(ElmdbError::new(ErrorCode::CursorMoved, "cursor belongs to a different transaction"));
        }
        let stored = self.with_active_ctx_mut(|ctx| {
            ctx.ensure_write_ready()?;
            let stored = ctx
                .txn_mut_clean()
                .advance_cursor_in_tx(name, expected.map(|c| &c.value), spec)
                .map_err(|e| ElmdbError::from(StorageError::from(e)))?;
            ctx.mark_dirty();
            Ok(stored)
        })?;
        let token = NEXT_CURSOR_RECEIPT.fetch_add(1, Ordering::Relaxed);
        ACTIVE_TXNS.with(|m| {
            let mut active = m.borrow_mut();
            let slot = active.get_mut(&self.id).expect("active advance");
            slot.cursors_touched = true;
            slot.cursor_receipts.push((stored.rev, token));
            slot.cursor_reads.invalidate(name);
        });
        Ok(CursorReceipt::from_raw(stored, Some(token)))
    }

    /// Resets (removes) projection cursor `name` (participating in savepoints inside an active unit,
    /// or committing standalone outside a unit).
    pub fn reset_cursor(&self, name: &str) -> Result<bool> {
        let _eng = self.enter_op()?;
        self.forbid_inside_read_scope("resetCursor")?;
        self.forbid_cross_db_write("resetCursor")?;
        self.require_writable()?;
        if self.has_active_txn() {
            let existed = self.with_active_ctx_mut(|ctx| {
                ctx.ensure_write_ready()?;
                let existed = ctx
                    .txn_mut_clean()
                    .reset_cursor_in_tx(name)
                    .map_err(|e| ElmdbError::from(StorageError::from(e)))?;
                if existed {
                    ctx.mark_dirty();
                }
                Ok(existed)
            })?;
            ACTIVE_TXNS.with(|m| {
                let mut active = m.borrow_mut();
                let slot = active.get_mut(&self.id).expect("active reset");
                slot.cursors_touched |= existed;
                slot.cursor_reads.invalidate(name);
            });
            return Ok(existed);
        }
        self.store.reset_cursor_standalone(name).map_err(|e| ElmdbError::from(StorageError::from(e)))
    }

    /// Subscribes a listener invoked when another process commits to this database (even with zero
    /// live watches registered; `api-decisions.md` §15).
    pub fn on_found_elsewhere(&self, listener: ExternalChangeListener) -> Result<u64> {
        let _eng = self.enter_op()?;
        self.forbid_inside_txn("onFoundElsewhere")?;
        self.store.on_found_elsewhere(listener).map_err(|e| ElmdbError::from(StorageError::from(e)))
    }

    /// Unsubscribes a listener previously registered via [`Self::on_found_elsewhere`].
    pub fn off_found_elsewhere(&self, id: u64) -> bool {
        self.store.off_found_elsewhere(id)
    }

    /// Polls for commits authored by other processes since the previous check, refreshing active
    /// watches when external changes are observed (`api-decisions.md` §15).
    pub fn changed_elsewhere(&self) -> Result<bool> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("changedElsewhere")?;
        let found = retry_on_snapshot_expired(|| {
            self.store.changed_elsewhere().map_err(|e| ElmdbError::from(StorageError::from(e)))
        })?;
        if found {
            retry_on_snapshot_expired(|| self.hub.catch_up_cross_process(&eng, self.watch_clock_ms()))?;
        }
        Ok(found)
    }

    /// Runs a strictly-synchronous read-only callback inside ONE zero-hop tracked snapshot
    /// (`hardwood::Db::read_tracked`) on the owner thread and records its exact read ranges under
    /// `watch_id` for commit-delta filtering via [`Self::tracked_watch_changed`].
    ///
    /// Executes `f` at most once (never silently re-running an already-executed JS callback on
    /// mid-closure snapshot expiry). Returns `(value, read_seq)` where `read_seq` is the exact
    /// `hardwood::Seq` of the snapshot. Rejects invocations nested inside an active write
    /// transaction or outer `read_scoped`.
    pub fn read_tracked_watch<R>(
        &self,
        watch_id: u64,
        f: impl FnOnce(&ReadView<'_, '_>) -> Result<R>,
    ) -> Result<(R, u64)> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("readTrackedWatch")?;
        self.forbid_inside_read_scope("readTrackedWatch")?;
        let _read_scope = ReadScopeGuard::enter(self.id);
        self.forbid_same_path_other_handle_read("read")?;
        let tracked_res = self.store.with_read_tracked(|ro| {
            let (schema, needs_publish) = eng.resolve_schema_for_tracked_txn(ro)?;
            let view = ReadView {
                observed_head: Default::default(),
                db: self,
                eng: &eng,
                txn: ReadViewTxn::Direct(ro),
                schema: &schema,
            };
            let value = f(&view)?;
            let observed_head = view.observed_head.get();
            let to_publish = needs_publish.then_some(schema);
            Ok::<_, ElmdbError>((value, to_publish, observed_head))
        });
        let ((value, publish_schema, observed_head), snap_seq, ranges) = match tracked_res {
            Ok(ok) => ok,
            Err(err) => {
                if err.code == ErrorCode::SnapshotExpired {
                    let mut watches = self.tracked_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(existing) = watches.get_mut(&watch_id) {
                        existing.ranges = None;
                    }
                }
                return Err(err);
            }
        };
        if let Some(schema) = publish_schema {
            eng.publish_schema_monotonic(schema);
        }
        {
            let mut watches = self.tracked_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            // Metadata reads and bounded feed scans depend on future appends too.
            // Only opt these closures out of the key-range fast path.
            watches.insert(
                watch_id,
                TrackedWatchEntry { last_seq: snap_seq, ranges: ranges.map(Arc::new), observed_head },
            );
        }
        Ok((value, seq_to_u64(snap_seq)))
    }

    /// Returns `true` iff any key or catalog range observed during the last
    /// [`Self::read_tracked_watch`] run for `watch_id` may have changed since that snapshot.
    ///
    /// - Refuses calls inside an active `transact()` or `read_scoped()` (preventing actor
    ///   self-deadlock and duplicate TLS handles).
    /// - On `read_only` handles or watches without tracked ranges (`ranges == None`, e.g. after
    ///   replacement or foreign-thread capture), fails strictly safe with `Ok(true)`.
    /// - Hardwood skips journal traversal at the published head. Otherwise the journal or a fresh
    ///   snapshot establishes the last commit checked. A replacement watch keeps its own watermark.
    pub fn tracked_watch_changed(&self, watch_id: u64) -> Result<bool> {
        let _eng = self.enter_op()?;
        self.forbid_inside_txn("trackedWatchChanged")?;
        self.forbid_inside_read_scope("trackedWatchChanged")?;
        if self.read_only {
            return Ok(true);
        }
        let snapshot = {
            let watches = self.tracked_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            watches.get(&watch_id).map(|e| (e.last_seq, e.ranges.clone(), e.observed_head))
        };
        let Some((last_seq, Some(ranges), observed_head)) = snapshot else {
            return Ok(true);
        };
        if observed_head {
            return retry_on_snapshot_expired(|| {
                self.store.committed().map(|seq| seq != last_seq).map_err(|e| ElmdbError::from(StorageError::from(e)))
            });
        }
        let (changed, checked_through) =
            retry_on_snapshot_expired(|| self.store.ranges_changed_since(&ranges, last_seq).map_err(ElmdbError::from))?;
        if !changed {
            let mut watches = self.tracked_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = watches.get_mut(&watch_id)
                && entry.last_seq == last_seq
                // A different closure can replace this watch at the very same commit.
                && entry.ranges.as_ref().is_some_and(|current| Arc::ptr_eq(current, &ranges))
            {
                entry.last_seq = checked_through;
            }
        }
        Ok(changed)
    }

    /// Removes the tracked watch read-set entry for `watch_id`, returning `true` if it existed.
    pub fn unregister_tracked_watch(&self, watch_id: u64) -> bool {
        let mut watches = self.tracked_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        watches.remove(&watch_id).is_some()
    }

    // -----------------------------------------------------------------------
    // Sans-I/O Live Query & Watch Hub Methods (Single-Snapshot Atomic)
    // -----------------------------------------------------------------------

    pub fn register_query_watch(
        &self,
        spec: &QuerySpec,
        policy: WatchPolicy,
        now_ms: u64,
    ) -> Result<(WatchId, QueryAnswer)> {
        let canonical = CanonicalQuerySpec::from_json_spec(spec.clone());
        let (wid, ans) = self.register_query_watch_canonical(&canonical, policy, now_ms)?;
        Ok((wid, ans.into_json()))
    }

    pub fn register_query_watch_canonical(
        &self,
        spec: &CanonicalQuerySpec,
        policy: WatchPolicy,
        now_ms: u64,
    ) -> Result<(WatchId, CanonicalQueryAnswer)> {
        self.observe_watch_clock(now_ms);
        let eng = self.enter_op()?;
        self.forbid_inside_txn("registerWatch")?;
        let dbs = eng.dbs();
        let (wid, ans) = retry_on_snapshot_expired(|| {
            self.hub.register_query_watch_in_snapshot(
                &eng,
                &self.query_engine,
                ExecBudgets::default(),
                policy,
                now_ms,
                1,
                |ro, schema, exec, notes| {
                    let pre = pre_resolve_source_ids_in_txn(ro, &dbs, &spec.spec.source)?;
                    let (id_map_opt, seed_ext_ids) = match pre {
                        Some((id_map, key_map)) => (Some(id_map), Some(key_map)),
                        None => (None, None),
                    };
                    let plan = compile_query_spec_canonical(schema, spec, |ext_id| {
                        let found = if let Some(ref id_map) = id_map_opt
                            && let Some(&cached) = id_map.get(ext_id)
                        {
                            cached
                        } else {
                            lookup_ext_id_in_txn(ro, &dbs, ext_id)?
                        };
                        match found {
                            Some(key) => notes.resolved_ext_ids.push(key),
                            None => notes.unresolved_ext_id = true,
                        }
                        Ok(found)
                    })?;
                    let out = exec(&plan)?;
                    let mut prefetched =
                        prefetch_unresolved_ext_ids_in_txn(ro, &dbs, &out.result, out.resolved_ext_ids, seed_ext_ids)?;
                    let explain = spec.spec.explain.then_some(&out.explain);
                    let ans = materialize_query_answer_canonical(
                        schema,
                        &plan,
                        out.result,
                        explain,
                        crate::protocol::budgeted_cursor(out.next_cursor.as_ref(), out.remaining_heap_bytes)?,
                        |ek| Ok(prefetched.resolve(ek)),
                    )?;
                    let h = ans.watch_hash_128();
                    Ok((ans, Some(h)))
                },
            )
        })?;
        self.watch_specs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(wid, StoredWatchSpec { spec: Arc::new(spec.clone()), last_cost_ms: 1 });
        Ok((wid, ans))
    }

    pub fn rerun_query_watch(
        &self,
        watch_id: WatchId,
        spec: &QuerySpec,
        now_ms: u64,
        cost_ms: u64,
    ) -> Result<(QueryAnswer, bool)> {
        let canonical = CanonicalQuerySpec::from_json_spec(spec.clone());
        let (ans, changed) = self.rerun_query_watch_canonical(watch_id, &canonical, now_ms, cost_ms)?;
        Ok((ans.into_json(), changed))
    }

    fn registered_spec(&self, watch_id: WatchId) -> Result<Arc<CanonicalQuerySpec>> {
        self.watch_specs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&watch_id)
            .map(|entry| Arc::clone(&entry.spec))
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidArgument, format!("unknown watch id {}", watch_id.0)))
    }

    /// An explicit rerun must use the registered query. Register a new watch to change the query.
    pub fn rerun_query_watch_canonical(
        &self,
        watch_id: WatchId,
        spec: &CanonicalQuerySpec,
        now_ms: u64,
        cost_ms: u64,
    ) -> Result<(CanonicalQueryAnswer, bool)> {
        let registered = self.registered_spec(watch_id)?;
        self.rerun_with_spec(watch_id, &registered, Some(spec), now_ms, cost_ms)
    }

    fn rerun_with_spec(
        &self,
        watch_id: WatchId,
        registered: &CanonicalQuerySpec,
        requested: Option<&CanonicalQuerySpec>,
        now_ms: u64,
        cost_ms: u64,
    ) -> Result<(CanonicalQueryAnswer, bool)> {
        let spec = requested.unwrap_or(registered);
        self.observe_watch_clock(now_ms);
        let eng = self.enter_op()?;
        self.forbid_inside_txn("rerunWatch")?;
        let dbs = eng.dbs();
        retry_on_snapshot_expired(|| {
            self.hub.rerun_query_watch_in_snapshot(
                watch_id,
                &eng,
                &self.query_engine,
                ExecBudgets::default(),
                now_ms,
                cost_ms,
                |ro, schema, exec, notes| {
                    let pre = pre_resolve_source_ids_in_txn(ro, &dbs, &spec.spec.source)?;
                    let (id_map_opt, seed_ext_ids) = match pre {
                        Some((id_map, key_map)) => (Some(id_map), Some(key_map)),
                        None => (None, None),
                    };
                    let plan = compile_query_spec_canonical(schema, spec, |ext_id| {
                        let found = if let Some(ref id_map) = id_map_opt
                            && let Some(&cached) = id_map.get(ext_id)
                        {
                            cached
                        } else {
                            lookup_ext_id_in_txn(ro, &dbs, ext_id)?
                        };
                        match found {
                            Some(key) => notes.resolved_ext_ids.push(key),
                            None => notes.unresolved_ext_id = true,
                        }
                        Ok(found)
                    })?;
                    // Compile first to retain precise schema errors. Reject changes inside
                    // the hub's abort guard, before replacing the read set or result hash.
                    if requested.is_some_and(|query| query != registered) {
                        return Err(ElmdbError::new(
                            ErrorCode::InvalidArgument,
                            "rerunWatch requires the original query; register a new watch to change it",
                        ));
                    }
                    let out = exec(&plan)?;
                    let mut prefetched =
                        prefetch_unresolved_ext_ids_in_txn(ro, &dbs, &out.result, out.resolved_ext_ids, seed_ext_ids)?;
                    let explain = spec.spec.explain.then_some(&out.explain);
                    let ans = materialize_query_answer_canonical(
                        schema,
                        &plan,
                        out.result,
                        explain,
                        crate::protocol::budgeted_cursor(out.next_cursor.as_ref(), out.remaining_heap_bytes)?,
                        |ek| Ok(prefetched.resolve(ek)),
                    )?;
                    let h = ans.watch_hash_128();
                    Ok((ans, Some(h)))
                },
            )
        })
    }

    /// Reruns a registered watch using its stored [`CanonicalQuerySpec`] (zero re-parsing!).
    pub fn rerun_registered_watch(
        &self,
        watch_id: WatchId,
        now_ms: u64,
        cost_ms: u64,
    ) -> Result<(CanonicalQueryAnswer, bool)> {
        let spec = self.registered_spec(watch_id)?;
        let res = self.rerun_with_spec(watch_id, &spec, None, now_ms, cost_ms)?;
        if let Some(entry) =
            self.watch_specs.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get_mut(&watch_id)
        {
            entry.last_cost_ms = cost_ms.max(1);
        }
        Ok(res)
    }

    /// Single-crossing watch drain: claims the next due watch and executes its stored
    /// [`CanonicalQuerySpec`] in one call, returning `NeedsOwnerFilter` without claiming if
    /// `expected_watch_count` does not match the database's registered watch count (shared DB).
    pub fn drain_due_watch(
        &self,
        now_ms: u64,
        elapsed_turn_ms: u64,
        expected_watch_count: Option<usize>,
    ) -> DrainDueWatch {
        if self.lifecycle.closed.load(Ordering::SeqCst) {
            return DrainDueWatch::Idle { next_wake_delay_ms: None, settled: true };
        }
        if let Some(expected) = expected_watch_count {
            let actual = self.watch_specs.lock().unwrap_or_else(std::sync::PoisonError::into_inner).len();
            if actual != expected {
                return DrainDueWatch::NeedsOwnerFilter;
            }
        }
        let nd = self.next_due_watch(now_ms, elapsed_turn_ms);
        let Some(wid) = nd.watch_id else {
            return DrainDueWatch::Idle { next_wake_delay_ms: nd.next_wake_delay_ms, settled: nd.settled };
        };
        let stored_opt = self
            .watch_specs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&wid)
            .map(|entry| (Arc::clone(&entry.spec), entry.last_cost_ms));
        let Some((spec, prev_cost_ms)) = stored_opt else {
            let _ = self.abort_watch_run(wid, true, now_ms);
            return DrainDueWatch::NeedsOwnerFilter;
        };
        let started = std::time::Instant::now();
        match self.rerun_with_spec(wid, &spec, None, now_ms, prev_cost_ms.max(1)) {
            Ok((answer, changed)) => {
                let cost_ms = (started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64).max(1);
                if let Some(entry) =
                    self.watch_specs.lock().unwrap_or_else(std::sync::PoisonError::into_inner).get_mut(&wid)
                {
                    entry.last_cost_ms = cost_ms;
                }
                DrainDueWatch::Ran { watch_id: wid, answer, changed, cost_ms }
            }
            Err(error) => DrainDueWatch::WatchError { watch_id: wid, error },
        }
    }

    pub fn unregister_watch(&self, id: WatchId) -> bool {
        self.watch_specs.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(&id);
        self.hub.unregister_watch(id)
    }

    pub fn catch_up_cross_process(&self, now_ms: u64) -> Result<Vec<WatchId>> {
        self.observe_watch_clock(now_ms);
        let eng = self.enter_op()?;
        self.forbid_inside_txn("catchUpCrossProcess")?;
        retry_on_snapshot_expired(|| {
            if self.read_only {
                // On read-only handles this also refreshes the next pinned read.
                self.store.committed().map_err(StorageError::from)?;
            }
            self.hub.catch_up_cross_process(&eng, now_ms)
        })
    }

    pub fn tick_watches(&self, now_ms: u64) -> TickResult {
        self.observe_watch_clock(now_ms);
        self.hub.tick(now_ms)
    }

    pub fn next_due_watch(&self, now_ms: u64, elapsed_turn_ms: u64) -> NextDue {
        self.observe_watch_clock(now_ms);
        self.hub.next_due(now_ms, elapsed_turn_ms)
    }

    pub fn begin_watch_run(&self, id: WatchId) -> bool {
        self.hub.begin_run(id)
    }

    pub fn abort_watch_run(&self, id: WatchId, requeue_dirty: bool, now_ms: u64) -> bool {
        self.observe_watch_clock(now_ms);
        self.hub.abort_run(id, requeue_dirty, now_ms)
    }

    pub fn caught_up(&self, now_ms: u64, soon: bool) -> bool {
        self.observe_watch_clock(now_ms);
        self.hub.caught_up(now_ms, soon)
    }

    pub fn watches_settled(&self) -> bool {
        self.hub.watches_settled()
    }

    pub fn stop_watches(&self) {
        self.hub.stop_watches();
        let mut watches = self.tracked_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        watches.clear();
        self.watch_specs.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clear();
    }
}
