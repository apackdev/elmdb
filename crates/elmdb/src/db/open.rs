use super::*;

/// What the last steps of a close get when the calls before them took all its time. Nothing holding them up, they take
/// far less.
const LAST_STEPS: Duration = Duration::from_millis(250);

impl Database {
    /// Opens an existing database or creates a new one in `dir` backed by `HardwoodKvStore`.
    pub fn open(dir: impl AsRef<Path>, opts: OpenOptions) -> Result<Self> {
        Self::open_inner(dir, opts, false)
    }

    /// Opens an existing database in `dir`, failing closed with `ErrorCode::NoDatabase` without
    /// creating any files or directories if `dir` does not contain an initialized elmdb database.
    pub fn open_existing(dir: impl AsRef<Path>, opts: OpenOptions) -> Result<Self> {
        Self::open_inner(dir, opts, true)
    }

    fn open_inner(dir: impl AsRef<Path>, opts: OpenOptions, existing_only: bool) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        let store = if existing_only {
            HardwoodKvStore::open_existing_with_options(
                &dir,
                opts.read_only,
                opts.unsafe_test_feed_cap_segments,
                opts.unsafe_test_no_sync,
                opts.owner_thread,
            )
        } else {
            HardwoodKvStore::open_with_options(
                &dir,
                opts.read_only,
                opts.unsafe_test_feed_cap_segments,
                opts.unsafe_test_no_sync,
                opts.owner_thread,
            )
        }
        .map_err(ElmdbError::from)?;
        let hw_report = store.open_report();
        let registry = Arc::new(ProjectionRegistry::new(opts.build_policy).with_external(Arc::new(VectorProjection)));
        let engine = Engine::open_with_mode(
            store.clone(),
            SystemClock::default(),
            Arc::clone(&registry) as _,
            opts.read_only,
            existing_only,
        )?;
        if !opts.read_only {
            registry.mark_mismatched_order_indexes_rebuilding(&engine)?;
        }
        let open_report = OpenReport { restored: hw_report.restored.map(|r| RestoredReport { sequence: r.sequence }) };
        let hub = LiveQueryHub::from_engine(&engine, opts.watch_turn_slice_ms)?;
        let lifecycle = Arc::new(DbLifecycle::new(engine));

        let canonical_dir = fs::canonicalize(&dir).unwrap_or_else(|_| dir.clone());
        let db = Self {
            id: NEXT_DB_ID.fetch_add(1, Ordering::Relaxed),
            store,
            lifecycle,
            registry,
            query_engine: QueryEngine::new(elmdb_query::DEFAULT_PLAN_CACHE_CAP),
            hub,
            last_watch_now_ms: AtomicU64::new(0),
            host_hooks: Mutex::new(Some(Vec::new())),
            next_host_hook_id: AtomicU64::new(1),
            tracked_watches: Mutex::new(FxHashMap::default()),
            watch_specs: Mutex::new(FxHashMap::default()),
            dir,
            canonical_dir,
            read_only: opts.read_only,
            open_report,
        };
        if !db.read_only {
            // Only a validated elmdb may prune the feed. Never take a second
            // writer while this thread owns a transaction, even on another path.
            let defer = Self::has_other_transaction(None);
            retry_on_snapshot_expired(|| db.store.start_feed_maintenance(defer).map_err(ElmdbError::from))?;
        }
        Ok(db)
    }

    #[inline]
    pub(super) fn observe_watch_clock(&self, now_ms: u64) {
        let clamped = clamp_watch_now_ms(now_ms);
        let mut prev = self.last_watch_now_ms.load(Ordering::Relaxed);
        loop {
            let next =
                if prev.saturating_sub(clamped) <= MAX_BACKWARD_CLOCK_STEP_MS { prev.max(clamped) } else { clamped };
            if next == prev {
                break;
            }
            match self.last_watch_now_ms.compare_exchange_weak(prev, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => prev = actual,
            }
        }
    }

    #[inline]
    pub(super) fn watch_clock_ms(&self) -> u64 {
        self.last_watch_now_ms.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn enter_op(&self) -> Result<OpGuard<'_>> {
        self.lifecycle.enter_scoped_op(|| self.has_active_txn() || self.has_active_read_scope())
    }

    #[inline]
    pub(super) fn require_writable(&self) -> Result<()> {
        if self.read_only {
            return Err(ElmdbError::new(ErrorCode::ReadOnly, "database was opened read-only"));
        }
        Ok(())
    }

    pub fn schema(&self) -> Result<Arc<CompiledSchema>> {
        let eng = self.enter_op()?;
        if self.has_active_txn() {
            return self.with_active_ctx(|ctx| Ok(Arc::clone(ctx.schema())));
        }
        self.forbid_same_path_other_handle_read("schema")?;
        self.fresh_schema(&eng)
    }

    /// Sets or evolves the database schema (O(1) type/field renames, `Archived` types, deferred index builds).
    pub fn set_schema(&self, schema: &Schema) -> Result<SchemaChange> {
        let raw = RawSchema::from(schema);
        self.set_raw_schema(&raw)
    }

    /// Monotonically declares additional types, fields, indexes, or relations without archiving omitted definitions.
    pub fn declare_schema(&self, partial: &Schema) -> Result<SchemaChange> {
        let raw = RawSchema::from(partial);
        self.declare_raw_schema(&raw)
    }

    pub fn set_raw_schema(&self, raw: &RawSchema) -> Result<SchemaChange> {
        self.apply_schema_change("setSchema", |eng| eng.set_schema(raw))
    }

    pub fn declare_raw_schema(&self, partial: &RawSchema) -> Result<SchemaChange> {
        self.apply_schema_change("declareSchema", |eng| eng.declare_schema(partial))
    }

    pub(super) fn apply_schema_change(
        &self,
        op_name: &str,
        f: impl FnOnce(&EngineHandle) -> Result<(Arc<CompiledSchema>, elmdb_engine::SchemaDiff)>,
    ) -> Result<SchemaChange> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn(op_name)?;
        let prev_epoch = eng.schema().epoch;
        let (compiled, diff) = f(&eng)?;
        for hook in self.host_hooks.lock().unwrap_or_else(std::sync::PoisonError::into_inner).iter_mut().flatten() {
            hook.filter.resolve(&compiled);
        }
        if compiled.epoch != prev_epoch {
            self.schema_change_committed(&eng, &compiled);
        }
        Ok(SchemaChange::from_diff(&compiled, &diff))
    }

    /// Refreshes the plan cache and every watch after a schema change has committed.
    ///
    /// The change is durable state by now, so nothing here may turn it into an error for the caller.
    pub(super) fn schema_change_committed(&self, eng: &EngineHandle, compiled: &CompiledSchema) {
        let position = retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| {
                Ok((read_commit_seq(ro, &eng.dbs())?, read_maint_seq(ro, &eng.dbs())?, schema.epoch))
            })
        });
        self.refresh_after_schema_change(compiled.epoch, position);
    }

    /// `position` is the `(commit_seq, maint_seq, schema_epoch)` read after the commit. When that read
    /// failed, zero stands for "unknown": the hub never moves its clocks back, and still marks every
    /// watch dirty, so each one re-reads the current state.
    fn refresh_after_schema_change(&self, committed_epoch: u64, position: Result<(u64, u64, u64)>) {
        let (seq, maint_seq, epoch) = position.unwrap_or((0, 0, committed_epoch));
        self.hub.notify_schema_change_with_maint(seq, epoch, maint_seq, self.watch_clock_ms());
        self.query_engine.clear_cache();
    }

    /// Lists the embeddings kept for vector indexes that are no longer declared: indexes that were
    /// dropped, changed their dimensions, or belong to an archived type.
    ///
    /// They take up space until a matching index is declared again, their entity is destroyed, one of
    /// their source fields changes, or [`Self::purge_retained_vectors`] deletes them.
    pub fn retained_vectors(&self) -> Result<Vec<crate::protocol::RetainedVectors>> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("retainedVectors")?;
        let retained = retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| elmdb_engine::list_retained_vectors(ro, schema, &eng.dbs()))
        })?;
        Ok(retained.into_iter().map(Into::into).collect())
    }

    /// Deletes the embeddings retained for the vector index `index_name` of `type_name`, whatever
    /// their dimensions, and returns how many were deleted. This cannot be undone.
    ///
    /// A declared index keeps its embeddings, even if it has the same name. Fails with
    /// `UNKNOWN_INDEX` when nothing is retained under that name.
    pub fn purge_retained_vectors(&self, type_name: &str, index_name: &str) -> Result<u64> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("purgeRetainedVectors")?;
        self.forbid_cross_db_write("purgeRetainedVectors")?;
        let (deleted, compiled) = eng.purge_retained_vectors(type_name, index_name)?;
        self.schema_change_committed(&eng, &compiled);
        Ok(deleted)
    }

    /// Restores the embeddings of vector indexes that are no longer declared during `dump::load`.
    pub(crate) fn restore_retained_embeddings(
        &self,
        entries: &[(elmdb_engine::IndexId, &str, &[Vec<f32>])],
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("restore_retained_embeddings")?;
        eng.restore_retained_embeddings(entries)
    }

    pub fn rename_type(&self, old_type: &str, new_type: &str, rewrite_ids: bool) -> Result<u64> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("renameType")?;
        let compiled =
            eng.rename_type_with_before_commit(old_type, new_type, rewrite_ids, |hw_tx, seq, type_id, rewritten| {
                if !rewritten.is_empty() {
                    let dbs = eng.dbs();
                    let mut entries = Vec::new();
                    let mut dependents = FxHashSet::default();
                    let mut adj = hw_tx.cursor(dbs.adj)?;
                    for (old_ext, new_ext) in rewritten {
                        // The physical keys did not change, but users see the new ID in
                        // references and on both ends of a relation.
                        let target = lookup_ext_id_in_txn(hw_tx, &dbs, new_ext)?
                            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing rewritten entity"))?;
                        elmdb_engine::visit_referrers_with_cursor(&mut adj, target, |key, _| {
                            dependents.insert(key);
                        })?;
                        let mut record_peer = |peer, _, _| {
                            dependents.insert(peer);
                            Ok(())
                        };
                        elmdb_engine::visit_adj_in_with_cursor(&mut adj, target, &[], &mut record_peer)?;
                        elmdb_engine::visit_adj_out_with_cursor(&mut adj, target, &[], &mut record_peer)?;
                        entries.push(FeedDeltaEntry {
                            entity_id: old_ext.clone(),
                            type_id: type_id.0,
                            destroyed: true,
                        });
                        entries.push(FeedDeltaEntry {
                            entity_id: new_ext.clone(),
                            type_id: type_id.0,
                            destroyed: false,
                        });
                    }
                    drop(adj);
                    let mut keys: Vec<_> = dependents.into_iter().collect();
                    keys.sort_unstable();
                    append_feed_rows(hw_tx, &dbs, &keys, &mut entries)?;
                    hw_tx
                        .write_feed_entries_in_tx(u64_to_seq(seq), entries)
                        .map_err(|e| ElmdbError::from(StorageError::from(e)))?;
                }
                Ok(())
            })?;
        self.schema_change_committed(&eng, &compiled);
        Ok(compiled.epoch)
    }

    pub fn rename_field(&self, type_name: &str, old_field: &str, new_field: &str) -> Result<u64> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("renameField")?;
        let compiled = eng.rename_field(type_name, old_field, new_field)?;
        self.schema_change_committed(&eng, &compiled);
        Ok(compiled.epoch)
    }

    pub fn rename_relation(&self, old_rel: &str, new_rel: &str) -> Result<u64> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("renameRelation")?;
        let compiled = eng.rename_relation(old_rel, new_rel)?;
        self.schema_change_committed(&eng, &compiled);
        Ok(compiled.epoch)
    }

    /// Drains admitted work and waits for the database workers to finish, for five seconds at most. A durability wait
    /// that is not over by then, since a write in another process holds it up, settles as `Closed`.
    /// Calling this synchronously from an external-change listener or queued
    /// durability completion returns `InvalidArgument`. Request close on another
    /// thread and return from the callback before waiting for completion.
    pub fn close(&self) -> Result<()> {
        self.close_inner(Some(Duration::from_secs(5)), true)
    }

    pub fn close_within(&self, timeout: Option<Duration>) -> Result<()> {
        self.close_inner(timeout, true)
    }

    pub fn close_at_exit(&self, timeout: Duration) -> Result<()> {
        // A sibling's writer cannot advance until this thread returns from Drop.
        // Enqueue shutdown, leaving the actor to finish after the writer releases.
        let timeout =
            if self.sibling_transaction_on_path() || self.store.in_callback() { Duration::ZERO } else { timeout };
        self.close_inner(Some(timeout), false)
    }

    /// Marks the database closed, waits for active operations to drain (using `Condvar` + `SeqCst` handshake),
    /// syncs if drained and writable, then releases the engine.
    /// Concurrent `close()` callers wait until closing finishes instead of returning prematurely.
    pub(super) fn close_inner(&self, timeout: Option<Duration>, propagate_sync_err: bool) -> Result<()> {
        if propagate_sync_err {
            if self.store.in_callback() {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "cannot synchronously close from a database notification callback",
                ));
            }
            // Includes the active read scope and cross-database writer checks.
            self.forbid_inside_txn("close")?;
        }
        let in_self_read_scope = self.has_active_read_scope();
        let in_self_txn = self.has_active_txn();
        if in_self_txn {
            // Process exit while a transact() is still on the calling thread's stack
            // (`propagate_sync_err == true` already returned an error above):
            // abort its thread-local RwTxn immediately and skip waiting on our own OpGuard.
            let _ = try_with_active_txns(|m| {
                if let Ok(mut map) = m.try_borrow_mut() {
                    let _ = map.remove(&self.id);
                }
            });
        }
        let in_self_op = in_self_txn || in_self_read_scope;
        struct ClearHostHooksOnDrop<'a>(&'a Mutex<Option<Vec<RegisteredHostHook>>>);
        impl Drop for ClearHostHooksOnDrop<'_> {
            fn drop(&mut self) {
                let taken = {
                    let mut guard = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.take()
                };
                drop(taken);
            }
        }
        // Only the elected closer owns teardown. Keep hooks live while admitted
        // transactions drain and break reference cycles even on panic unwind.
        let mut clear_hooks = None;
        let read_only = self.read_only;
        let deadline = timeout.and_then(|d| std::time::Instant::now().checked_add(d));
        let remaining_budget = || -> Option<Duration> {
            #[cfg(not(any(loom, shuttle)))]
            {
                deadline.map(|dl| dl.saturating_duration_since(std::time::Instant::now()))
            }
            #[cfg(any(loom, shuttle))]
            {
                let _ = deadline;
                timeout
            }
        };
        let last_steps = || remaining_budget().map(|left| left.max(LAST_STEPS));
        let mut closed_store = false;
        let close_res = self.lifecycle.close(
            remaining_budget(),
            propagate_sync_err,
            read_only,
            in_self_op,
            || {
                clear_hooks = Some(ClearHostHooksOnDrop(&self.host_hooks));
                self.tracked_watches.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clear();
                self.hub.stop_watches();
            },
            |eng| {
                // Skip unbounded `eng.sync()` when `close_at_exit` skipped draining active ops so
                // `close_at_exit` remains strictly bounded by `timeout` across all close phases.
                let sync_res = if read_only || in_self_op {
                    Ok(())
                } else if !propagate_sync_err {
                    let sync_budget = remaining_budget().unwrap_or(Duration::from_secs(1));
                    if sync_budget.is_zero() {
                        Ok(())
                    } else {
                        self.store.sync_at_exit(sync_budget).map_err(ElmdbError::from)
                    }
                } else {
                    match self.store.sync_own(last_steps()) {
                        Ok(Some(())) => Ok(()),
                        Ok(None) => Err(ElmdbError::new(
                            ErrorCode::DurabilityFailed,
                            "a write in another process held up the last sync, so the newest commits may not be durable",
                        )),
                        Err(err) => Err(err.into()),
                    }
                };
                if propagate_sync_err {
                    self.store.close_within(last_steps());
                } else {
                    self.store.close_with_timeout(remaining_budget());
                }
                closed_store = true;
                drop(eng);
                sync_res
            },
        );
        // A concurrent waiter owns only its own deadline, never the store.
        if clear_hooks.is_some() && !closed_store {
            // Even when active-op drain timed out (including `close_at_exit` / `Drop`, where
            // `lifecycle.close` returns `Ok(())` without invoking `on_drained_close`), close the
            // underlying store within the remaining budget so pending `waitDurable` waiters
            // settle with `Closed` without exceeding `timeout`.
            let fallback_budget = remaining_budget().unwrap_or(Duration::from_millis(50));
            self.store.close_with_timeout(Some(fallback_budget));
        }
        close_res
    }
}

#[cfg(test)]
mod schema_commit_tests {
    use super::*;
    use crate::protocol::QuerySpec;

    #[test]
    fn a_failed_read_after_a_schema_commit_still_refreshes_watches_and_plans() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        let schema = serde_json::json!({ "types": { "Note": { "fields": {} } } });
        db.set_schema(&serde_json::from_value(schema).unwrap()).unwrap();
        let notes: QuerySpec = serde_json::from_value(serde_json::json!({
            "source": { "kind": "type", "typeName": "Note" }, "terminal": { "kind": "ids" }
        }))
        .unwrap();
        db.register_query_watch(&notes, WatchPolicy::default(), 0).unwrap();
        assert!(db.watches_settled());
        assert_ne!(db.query_engine.cache_stats().entries, 0);

        let unreadable = Err(ElmdbError::new(ErrorCode::Io, "read failed"));
        db.refresh_after_schema_change(db.schema().unwrap().epoch + 1, unreadable);

        assert!(!db.watches_settled());
        assert_eq!(db.query_engine.cache_stats().entries, 0);
    }
}
