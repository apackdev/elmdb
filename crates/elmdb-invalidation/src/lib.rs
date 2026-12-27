#![forbid(unsafe_code)]

//! Clean-room elmdb v3 two-tier live-query invalidation (`InvalidationIndex`),
//! lock-free MVCC `CommitRing` catch-up, cross-process journal-backed selective catch-up,
//! and sans-I/O `WatchScheduler` (zero OS `Instant` calls, zero background timer threads).

pub mod index;
#[cfg(all(test, shuttle))]
mod model;
pub mod read_set;
pub mod scheduler;

use elmdb_engine::{CommitDeltaSummary, CompiledSchema, Engine, read_commit_seq, read_maint_seq};
use elmdb_query::{ExecBudgets, LogicalPlan, QueryEngine, QueryOutput};
use elmdb_storage::locks::sync::{AtomicU64, Mutex, Ordering};
use elmdb_storage::{Clock, KvStore};
use elmdb_wire::Result;

pub use index::{COMMIT_RING_CAP, InvalidationIndex, InvalidationStats};
pub use read_set::{CoalescedRange, EdgeAdjWatch, PointWatch, ReadSet, TopKWatermark, WatchId};
pub use scheduler::{
    DEFAULT_ADAPTIVE_MULTIPLIER, DEFAULT_FAILURE_BACKOFF_BASE_MS, DEFAULT_FAILURE_BACKOFF_MAX_MS, DEFAULT_MIN_GAP_MS,
    DEFAULT_TURN_SLICE_MS, MAX_BACKWARD_CLOCK_STEP_MS, MAX_WATCH_NOW_MS, NextDue, TickResult, WatchMode, WatchPolicy,
    WatchScheduler, clamp_watch_now_ms, hash_result_128,
};

struct HubState {
    index: InvalidationIndex,
    scheduler: WatchScheduler,
}

/// The commit sequence, maintenance sequence and schema epoch of one moment. They only rise, except when a recovery
/// loses commits.
type Clocks = (u64, u64, u64);

fn is_behind(clocks: Clocks, others: Clocks) -> bool {
    clocks.0 < others.0 || clocks.1 < others.1 || clocks.2 < others.2
}

impl HubState {
    /// Sets the clocks, which may be earlier ones, and has every watch run again. Reruns under way are refused.
    fn go_back(&mut self, clocks: Clocks, now_ms: u64) -> Vec<WatchId> {
        let dirty = self.index.reset_clocks_for_replacement(clocks.0, clocks.1, clocks.2);
        self.scheduler.reset_for_replacement(&dirty, now_ms);
        dirty
    }

    /// Goes back to the clocks of a write that are neither before nor after what was heard of, as a recovery lost some
    /// of that. If the commit sequence of the write is not known, it is zero.
    fn hear_of_loss(&mut self, write: Clocks, now_ms: u64) -> Option<Vec<WatchId>> {
        let heard = self.index.clocks();
        let lost = write.0 > 0 && is_behind(write, heard) && is_behind(heard, write);
        lost.then(|| self.go_back(write, now_ms))
    }

    /// Goes back to the clocks of a snapshot that is behind `heard`, the clocks from before it was taken, as a recovery
    /// lost commits. If there is news since then, a later snapshot tells.
    fn see_loss(&mut self, snapshot: Clocks, heard: Clocks, now_ms: u64) -> Option<Vec<WatchId>> {
        let lost = is_behind(snapshot, heard) && self.index.clocks() == heard;
        lost.then(|| self.go_back(snapshot, now_ms))
    }
}

/// Thread-safe coordinator combining `InvalidationIndex` (Tier-1 + Tier-2 + `CommitRing` + cross-process catch-up)
/// with the sans-I/O `WatchScheduler`!
///
/// Lock discipline: MVCC query execution NEVER holds `state` mutex — queries run completely lock-free
/// at snapshot `seq = S`, drop their `RoTxn`, and only briefly lock `state` to install their coalesced
/// `ReadSet` and replay `CommitRing(S + 1 ..= now)`.
pub struct LiveQueryHub {
    next_watch_id: AtomicU64,
    state: Mutex<HubState>,
}

/// Compile-time external ID resolution dependencies observed while compiling a watched query.
#[derive(Debug, Default)]
pub struct CompileReadNotes {
    /// Set if any external ID failed to resolve (`None`), so creating an entity invalidates.
    pub unresolved_ext_id: bool,
    /// Every external ID that resolved to `Some(EntityKey)`, recorded as a Tier-1 point-entity
    /// read so destroying/recreating that entity invalidates even when the query matches 0 rows.
    pub resolved_ext_ids: Vec<elmdb_engine::EntityKey>,
}

impl Default for LiveQueryHub {
    fn default() -> Self {
        Self::new(0, 0, DEFAULT_TURN_SLICE_MS)
    }
}

impl LiveQueryHub {
    pub fn new(initial_seq: u64, initial_schema_epoch: u64, turn_slice_ms: u64) -> Self {
        Self {
            next_watch_id: AtomicU64::new(1),
            state: Mutex::new(HubState {
                index: InvalidationIndex::new(initial_seq, initial_schema_epoch),
                scheduler: WatchScheduler::new(turn_slice_ms),
            }),
        }
    }

    /// Initializes a `LiveQueryHub` pinned to `engine`'s current `(commit_seq, schema_epoch, maint_seq)`.
    pub fn from_engine<S: KvStore, C: Clock>(engine: &Engine<S, C>, turn_slice_ms: u64) -> Result<Self> {
        let (seq, maint_seq, epoch) = engine.with_read_pinned(|ro, schema| {
            let seq = read_commit_seq(ro, &engine.dbs())?;
            let maint_seq = read_maint_seq(ro, &engine.dbs())?;
            Ok((seq, maint_seq, schema.epoch))
        })?;
        Ok(Self {
            next_watch_id: AtomicU64::new(1),
            state: Mutex::new(HubState {
                index: InvalidationIndex::new_with_maint_seq(seq, epoch, maint_seq),
                scheduler: WatchScheduler::new(turn_slice_ms),
            }),
        })
    }

    pub fn alloc_watch_id(&self) -> WatchId {
        WatchId(self.next_watch_id.fetch_add(1, Ordering::Relaxed))
    }

    pub fn stats(&self) -> InvalidationStats {
        self.state.lock().expect("hub lock poisoned").index.stats()
    }

    /// Executes `plan` completely lock-free on a fresh MVCC snapshot, registers `watch_id`'s coalesced
    /// `ReadSet` with `CommitRing` catch-up, and seeds `WatchScheduler` as settled at virtual time `now_ms`.
    #[allow(clippy::too_many_arguments)]
    pub fn register_query_watch<S: KvStore, C: Clock>(
        &self,
        engine: &Engine<S, C>,
        query_engine: &QueryEngine,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
        policy: WatchPolicy,
        now_ms: u64,
        cost_ms: u64,
        result_hash: impl FnOnce(&QueryOutput) -> Option<[u8; 16]>,
    ) -> Result<(WatchId, QueryOutput)> {
        let heard = {
            let guard = self.state.lock().expect("hub lock poisoned");
            if guard.scheduler.is_stopped() {
                return Err(elmdb_wire::ElmdbError::new(elmdb_wire::ErrorCode::Closed, "watch scheduler is stopped"));
            }
            guard.index.clocks()
        };
        let watch_id = self.alloc_watch_id();
        let (read_seq, read_maint_seq, read_epoch, output, read_set) =
            run_tracked_snapshot(engine, query_engine, plan, budgets)?;
        let hash = result_hash(&output);
        let current_schema = engine.schema();

        let mut guard = self.state.lock().expect("hub lock poisoned");
        // P0-4 / P0-13: Fail closed if `stop_watches()` raced with our lock-free snapshot!
        if guard.scheduler.is_stopped() {
            return Err(elmdb_wire::ElmdbError::new(elmdb_wire::ErrorCode::Closed, "watch scheduler is stopped"));
        }
        // P0-6: Mark `already_ran = true` even when `hash == None` (e.g. Imperative watches)!
        let snapshot = (read_seq, read_maint_seq, read_epoch);
        guard.see_loss(snapshot, heard, now_ms);
        guard.scheduler.register(watch_id, policy, now_ms, cost_ms, true, hash);
        guard.scheduler.seed_snapshot(watch_id, snapshot);
        let (stale, other_dirty) = guard.index.register_after_read_with_maint(
            watch_id,
            read_seq,
            read_maint_seq,
            read_epoch,
            &read_set,
            &current_schema,
        );
        guard.scheduler.mark_dirty(&other_dirty, now_ms);
        if stale {
            guard.scheduler.mark_dirty(&[watch_id], now_ms);
        }
        Ok((watch_id, output))
    }

    /// Re-executes an existing due watch lock-free, atomically replaces its `ReadSet` with `CommitRing` catch-up,
    /// and updates `WatchScheduler`. On query error/cancellation, clears `running = false` so the scheduler never wedges!
    /// Returns `(output, should_deliver)`.
    #[allow(clippy::too_many_arguments)]
    pub fn rerun_query_watch<S: KvStore, C: Clock>(
        &self,
        watch_id: WatchId,
        engine: &Engine<S, C>,
        query_engine: &QueryEngine,
        plan: &LogicalPlan,
        budgets: ExecBudgets<'_>,
        now_ms: u64,
        cost_ms: u64,
        result_hash: impl FnOnce(&QueryOutput) -> Option<[u8; 16]>,
    ) -> Result<(QueryOutput, bool)> {
        let (run_id, heard) = {
            // Fail fast on stopped/unregistered watches before taking a lock-free snapshot, and
            // track overlapping concurrent reruns so earlier runs cannot clear `running` under newer ones.
            let mut guard = self.state.lock().expect("hub lock poisoned");
            let run_id = guard.scheduler.enter_rerun(watch_id).ok_or_else(|| {
                elmdb_wire::ElmdbError::new(elmdb_wire::ErrorCode::Closed, "watch is stopped or unregistered")
            })?;
            (run_id, guard.index.clocks())
        };
        struct RerunAbortGuard<'a> {
            state: &'a Mutex<HubState>,
            watch_id: WatchId,
            now_ms: u64,
            armed: bool,
        }
        impl Drop for RerunAbortGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let mut guard = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.scheduler.abort_rerun(self.watch_id, true, self.now_ms);
                }
            }
        }
        let mut abort_guard = RerunAbortGuard { state: &self.state, watch_id, now_ms, armed: true };
        let snap = run_tracked_snapshot(engine, query_engine, plan, budgets)?;
        let (read_seq, read_maint_seq, read_epoch, output, read_set) = snap;
        let hash = result_hash(&output);
        let current_schema = engine.schema();

        let mut guard = self.state.lock().expect("hub lock poisoned");
        abort_guard.armed = false;
        let snapshot = (read_seq, read_maint_seq, read_epoch);
        guard.see_loss(snapshot, heard, now_ms);
        // P0-4 & E3: Never resurrect an unregistered/stopped watch or overwrite a newer snapshot's ReadSet!
        if !guard.scheduler.can_accept_rerun(watch_id, run_id, snapshot) {
            guard.scheduler.abandon_rerun(watch_id);
            return Ok((output, false));
        }
        let (stale, other_dirty) = guard.index.register_after_read_with_maint(
            watch_id,
            read_seq,
            read_maint_seq,
            read_epoch,
            &read_set,
            &current_schema,
        );
        guard.scheduler.mark_dirty(&other_dirty, now_ms);
        let should_deliver = guard.scheduler.finish_rerun(watch_id, run_id, snapshot, stale, now_ms, cost_ms, hash);
        Ok((output, should_deliver))
    }

    /// Single-snapshot registration: compiles, executes with `ReadSet` tracking, and materializes
    /// the watch answer inside **ONE single pinned MVCC `RoTxn`** (zero multi-snapshot TOCTOU!).
    ///
    /// `cost_ms` is asked when the run is over, so that it can say what this run took.
    #[allow(clippy::too_many_arguments)]
    pub fn register_query_watch_in_snapshot<S: KvStore, C: Clock, A>(
        &self,
        engine: &Engine<S, C>,
        query_engine: &QueryEngine,
        budgets: ExecBudgets<'_>,
        policy: WatchPolicy,
        now_ms: u64,
        cost_ms: impl FnOnce() -> u64,
        compile_and_materialize: impl FnOnce(
            &S::DirectRoTxn<'_>,
            &CompiledSchema,
            &mut dyn FnMut(&LogicalPlan) -> Result<QueryOutput>,
            &mut CompileReadNotes,
        ) -> Result<(A, Option<[u8; 16]>)>,
    ) -> Result<(WatchId, A)> {
        let heard = {
            let guard = self.state.lock().expect("hub lock poisoned");
            if guard.scheduler.is_stopped() {
                return Err(elmdb_wire::ElmdbError::new(elmdb_wire::ErrorCode::Closed, "watch scheduler is stopped"));
            }
            guard.index.clocks()
        };
        let watch_id = self.alloc_watch_id();
        let (read_seq, read_maint_seq, read_epoch, answer, hash, read_set) =
            engine.with_read_pinned(|ro, schema| {
                let read_seq = read_commit_seq(ro, &engine.dbs())?;
                let read_maint_seq = read_maint_seq(ro, &engine.dbs())?;
                let read_epoch = schema.epoch;
                let mut read_set = ReadSet::new();
                let mut notes = CompileReadNotes::default();
                let mut exec =
                    |plan: &LogicalPlan| query_engine.execute_in_txn(engine, ro, schema, plan, budgets, &mut read_set);
                let (answer, hash) = compile_and_materialize(ro, schema, &mut exec, &mut notes)?;
                for key in notes.resolved_ext_ids {
                    elmdb_query::QueryReadRecorder::record_point_entity(
                        &mut read_set,
                        key,
                        &elmdb_engine::FieldMask::empty(),
                    );
                }
                if notes.unresolved_ext_id {
                    read_set.record_absent_id();
                }
                Ok((read_seq, read_maint_seq, read_epoch, answer, hash, read_set))
            })?;
        let current_schema = engine.schema();

        let mut guard = self.state.lock().expect("hub lock poisoned");
        if guard.scheduler.is_stopped() {
            return Err(elmdb_wire::ElmdbError::new(elmdb_wire::ErrorCode::Closed, "watch scheduler is stopped"));
        }
        let snapshot = (read_seq, read_maint_seq, read_epoch);
        guard.see_loss(snapshot, heard, now_ms);
        guard.scheduler.register(watch_id, policy, now_ms, cost_ms(), true, hash);
        guard.scheduler.seed_snapshot(watch_id, snapshot);
        let (stale, other_dirty) = guard.index.register_after_read_with_maint(
            watch_id,
            read_seq,
            read_maint_seq,
            read_epoch,
            &read_set,
            &current_schema,
        );
        guard.scheduler.mark_dirty(&other_dirty, now_ms);
        if stale {
            guard.scheduler.mark_dirty(&[watch_id], now_ms);
        }
        Ok((watch_id, answer))
    }

    /// Single-snapshot rerun: compiles, executes with `ReadSet` tracking, and materializes inside
    /// **ONE single pinned MVCC `RoTxn`**, aborting `running = false` on ANY compile/exec/materialize error!
    ///
    /// `cost_ms` is asked when the run is over, so that it can say what this run took.
    #[allow(clippy::too_many_arguments)]
    pub fn rerun_query_watch_in_snapshot<S: KvStore, C: Clock, A>(
        &self,
        watch_id: WatchId,
        engine: &Engine<S, C>,
        query_engine: &QueryEngine,
        budgets: ExecBudgets<'_>,
        now_ms: u64,
        cost_ms: impl FnOnce() -> u64,
        compile_and_materialize: impl FnOnce(
            &S::DirectRoTxn<'_>,
            &CompiledSchema,
            &mut dyn FnMut(&LogicalPlan) -> Result<QueryOutput>,
            &mut CompileReadNotes,
        ) -> Result<(A, Option<[u8; 16]>)>,
    ) -> Result<(A, bool)> {
        let (run_id, heard) = {
            let mut guard = self.state.lock().expect("hub lock poisoned");
            let run_id = guard.scheduler.enter_rerun(watch_id).ok_or_else(|| {
                elmdb_wire::ElmdbError::new(elmdb_wire::ErrorCode::Closed, "watch is stopped or unregistered")
            })?;
            (run_id, guard.index.clocks())
        };
        struct RerunAbortGuard<'a> {
            state: &'a Mutex<HubState>,
            watch_id: WatchId,
            now_ms: u64,
            armed: bool,
        }
        impl Drop for RerunAbortGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let mut guard = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.scheduler.abort_rerun(self.watch_id, true, self.now_ms);
                }
            }
        }
        let mut abort_guard = RerunAbortGuard { state: &self.state, watch_id, now_ms, armed: true };
        struct RerunSnap<A> {
            read_seq: u64,
            read_maint_seq: u64,
            read_epoch: u64,
            answer: A,
            hash: Option<[u8; 16]>,
            read_set: ReadSet,
        }
        let RerunSnap { read_seq, read_maint_seq, read_epoch, answer, hash, read_set } =
            engine.with_read_pinned(|ro, schema| {
                let read_seq = read_commit_seq(ro, &engine.dbs())?;
                let read_maint_seq = read_maint_seq(ro, &engine.dbs())?;
                let read_epoch = schema.epoch;
                let mut read_set = ReadSet::new();
                let mut notes = CompileReadNotes::default();
                let mut exec =
                    |plan: &LogicalPlan| query_engine.execute_in_txn(engine, ro, schema, plan, budgets, &mut read_set);
                let (answer, hash) = compile_and_materialize(ro, schema, &mut exec, &mut notes)?;
                for key in notes.resolved_ext_ids {
                    elmdb_query::QueryReadRecorder::record_point_entity(
                        &mut read_set,
                        key,
                        &elmdb_engine::FieldMask::empty(),
                    );
                }
                if notes.unresolved_ext_id {
                    read_set.record_absent_id();
                }
                Ok(RerunSnap { read_seq, read_maint_seq, read_epoch, answer, hash, read_set })
            })?;
        let current_schema = engine.schema();

        let mut guard = self.state.lock().expect("hub lock poisoned");
        abort_guard.armed = false;
        let snapshot = (read_seq, read_maint_seq, read_epoch);
        guard.see_loss(snapshot, heard, now_ms);
        if !guard.scheduler.can_accept_rerun(watch_id, run_id, snapshot) {
            guard.scheduler.abandon_rerun(watch_id);
            return Ok((answer, false));
        }
        let (stale, other_dirty) = guard.index.register_after_read_with_maint(
            watch_id,
            read_seq,
            read_maint_seq,
            read_epoch,
            &read_set,
            &current_schema,
        );
        guard.scheduler.mark_dirty(&other_dirty, now_ms);
        let should_deliver = guard.scheduler.finish_rerun(watch_id, run_id, snapshot, stale, now_ms, cost_ms(), hash);
        Ok((answer, should_deliver))
    }

    pub fn unregister_watch(&self, watch_id: WatchId) -> bool {
        let mut guard = self.state.lock().expect("hub lock poisoned");
        let removed_index = guard.index.unregister_watch(watch_id);
        let removed_sched = guard.scheduler.unregister(watch_id);
        debug_assert_eq!(removed_index, removed_sched);
        removed_sched
    }

    pub fn notify_commit(&self, schema: &CompiledSchema, summary: &CommitDeltaSummary, now_ms: u64) -> Vec<WatchId> {
        let mut guard = self.state.lock().expect("hub lock poisoned");
        if let Some(dirty) = guard.hear_of_loss((summary.seq, summary.maint_seq, summary.schema_epoch), now_ms) {
            return dirty;
        }
        let dirty = guard.index.notify_commit(schema, summary);
        guard.scheduler.mark_dirty(&dirty, now_ms);
        dirty
    }

    pub fn notify_subdb_write(
        &self,
        seq: u64,
        schema_epoch: u64,
        index_id: elmdb_engine::IndexId,
        key: &[u8],
        now_ms: u64,
    ) -> Vec<WatchId> {
        let mut guard = self.state.lock().expect("hub lock poisoned");
        let dirty = guard.index.notify_subdb_write(seq, schema_epoch, index_id, key);
        guard.scheduler.mark_dirty(&dirty, now_ms);
        dirty
    }

    #[allow(clippy::too_many_arguments)]
    pub fn notify_subdb_write_with_maint(
        &self,
        seq: u64,
        schema_epoch: u64,
        maint: (u64, u64),
        index_id: elmdb_engine::IndexId,
        key: &[u8],
        now_ms: u64,
    ) -> Vec<WatchId> {
        self.notify_subdb_writes_with_maint(seq, schema_epoch, maint, &[index_id], key, now_ms)
    }

    /// Notifies one maintenance write that touched several indexes. `maint` is the maintenance sequence before and
    /// after it.
    pub fn notify_subdb_writes_with_maint(
        &self,
        seq: u64,
        schema_epoch: u64,
        maint: (u64, u64),
        index_ids: &[elmdb_engine::IndexId],
        key: &[u8],
        now_ms: u64,
    ) -> Vec<WatchId> {
        let mut guard = self.state.lock().expect("hub lock poisoned");
        if let Some(dirty) = guard.hear_of_loss((seq, maint.1, schema_epoch), now_ms) {
            return dirty;
        }
        let dirty = guard.index.notify_subdb_writes_at_maint(seq, schema_epoch, maint, index_ids, key);
        guard.scheduler.mark_dirty(&dirty, now_ms);
        dirty
    }

    pub fn notify_schema_change(&self, seq: u64, new_schema_epoch: u64, now_ms: u64) -> Vec<WatchId> {
        let mut guard = self.state.lock().expect("hub lock poisoned");
        let dirty = guard.index.notify_schema_change(seq, new_schema_epoch);
        guard.scheduler.mark_dirty(&dirty, now_ms);
        dirty
    }

    pub fn notify_schema_change_with_maint(
        &self,
        seq: u64,
        new_schema_epoch: u64,
        maint_seq: u64,
        now_ms: u64,
    ) -> Vec<WatchId> {
        let mut guard = self.state.lock().expect("hub lock poisoned");
        if let Some(dirty) = guard.hear_of_loss((seq, maint_seq, new_schema_epoch), now_ms) {
            return dirty;
        }
        let dirty = guard.index.notify_schema_change_at_maint(seq, new_schema_epoch, maint_seq);
        guard.scheduler.mark_dirty(&dirty, now_ms);
        dirty
    }

    /// Resets hub clocks and every registered watch's snapshot fence directly to
    /// `(seq, maint_seq, schema_epoch)` after whole-DB replacement / `clear()` / `reset()` /
    /// `adopt_replacement()`, marking all watches dirty without churning `WatchId`s.
    pub fn reset_clocks_for_replacement(
        &self,
        seq: u64,
        maint_seq: u64,
        schema_epoch: u64,
        now_ms: u64,
    ) -> Vec<WatchId> {
        self.state.lock().expect("hub lock poisoned").go_back((seq, maint_seq, schema_epoch), now_ms)
    }

    pub fn notify_full_rebuild_with_maint(
        &self,
        seq: u64,
        schema_epoch: u64,
        maint_seq: u64,
        now_ms: u64,
    ) -> Vec<WatchId> {
        let mut guard = self.state.lock().expect("hub lock poisoned");
        if let Some(dirty) = guard.hear_of_loss((seq, maint_seq, schema_epoch), now_ms) {
            return dirty;
        }
        let dirty = guard.index.notify_full_rebuild_at_maint(seq, schema_epoch, maint_seq);
        guard.scheduler.mark_dirty(&dirty, now_ms);
        dirty
    }

    pub fn catch_up_cross_process<S: KvStore, C: Clock>(
        &self,
        engine: &Engine<S, C>,
        now_ms: u64,
    ) -> Result<Vec<WatchId>> {
        loop {
            // Read the clocks briefly under the lock, then release the hub mutex BEFORE opening
            // a read snapshot or scanning storage change journals so concurrent
            // `notify_commit` / `tick` / `next_due` callers are never blocked behind storage I/O.
            let heard = self.state.lock().expect("hub lock poisoned").index.clocks();
            let (schema, tip_maint, tip_seq, summaries_opt) = engine.read_cross_proc_catchup_snapshot(heard.0)?;

            let mut guard = self.state.lock().expect("hub lock poisoned");
            let tip = (tip_seq, tip_maint, schema.epoch);
            if let Some(dirty) = guard.see_loss(tip, heard, now_ms) {
                return Ok(dirty);
            }
            if is_behind(tip, heard) {
                continue;
            }
            let dirty = guard.index.apply_cross_process_snapshot(&schema, tip_seq, tip_maint, summaries_opt);
            guard.scheduler.mark_dirty(&dirty, now_ms);
            return Ok(dirty);
        }
    }

    pub fn tick(&self, now_ms: u64) -> TickResult {
        self.state.lock().expect("hub lock poisoned").scheduler.tick(now_ms)
    }

    pub fn next_due(&self, now_ms: u64, elapsed_turn_ms: u64) -> NextDue {
        self.state.lock().expect("hub lock poisoned").scheduler.next_due(now_ms, elapsed_turn_ms)
    }

    pub fn begin_run(&self, id: WatchId) -> bool {
        self.state.lock().expect("hub lock poisoned").scheduler.begin_run(id)
    }

    pub fn abort_run(&self, id: WatchId, requeue_dirty: bool, now_ms: u64) -> bool {
        self.state.lock().expect("hub lock poisoned").scheduler.abort_run(id, requeue_dirty, now_ms)
    }

    pub fn finish_run(&self, id: WatchId, now_ms: u64, cost_ms: u64, new_hash: Option<[u8; 16]>) -> bool {
        self.state.lock().expect("hub lock poisoned").scheduler.finish_run(id, now_ms, cost_ms, new_hash)
    }

    pub fn next_wake_delay_ms(&self, now_ms: u64) -> Option<u64> {
        self.state.lock().expect("hub lock poisoned").scheduler.next_wake_delay_ms(now_ms)
    }

    pub fn caught_up(&self, now_ms: u64, soon: bool) -> bool {
        self.state.lock().expect("hub lock poisoned").scheduler.caught_up(now_ms, soon)
    }

    pub fn watches_settled(&self) -> bool {
        self.state.lock().expect("hub lock poisoned").scheduler.watches_settled()
    }

    pub fn stop_watches(&self) {
        let mut guard = self.state.lock().expect("hub lock poisoned");
        guard.scheduler.stop_watches();
        guard.index.clear_all_watches();
    }
}

/// Helper executing `plan` lock-free inside a single MVCC `RoTxn` and returning
/// `(snapshot_commit_seq, snapshot_maint_seq, snapshot_schema_epoch, QueryOutput, ReadSet)`.
pub fn run_tracked_snapshot<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    query_engine: &QueryEngine,
    plan: &LogicalPlan,
    budgets: ExecBudgets<'_>,
) -> Result<(u64, u64, u64, QueryOutput, ReadSet)> {
    engine.with_read_pinned(|ro, schema| {
        let read_seq = read_commit_seq(ro, &engine.dbs())?;
        let read_maint_seq = read_maint_seq(ro, &engine.dbs())?;
        let read_epoch = schema.epoch;
        let mut read_set = ReadSet::new();
        let output = query_engine.execute_in_txn(engine, ro, schema, plan, budgets, &mut read_set)?;
        Ok((read_seq, read_maint_seq, read_epoch, output, read_set))
    })
}

#[cfg(test)]
mod stage1c_hub_tests {
    use std::collections::BTreeMap;

    use super::*;
    use elmdb_engine::{RawField, RawFieldKind, RawSchema, RawType};
    use elmdb_query::{LogicalNode, LogicalPlan, QueryEngine, SourceSpec, TerminalSpec};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};

    #[test]
    fn live_query_hub_reset_clocks_for_replacement_dirties_watches_and_resets_index_and_scheduler() {
        let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_700_000_000_000)).unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        let mut types = BTreeMap::new();
        types.insert("Note".into(), RawType { fields, ..Default::default() });
        engine.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
        let note_tid = engine.schema().type_by_name("Note").unwrap().id;
        let qe = QueryEngine::new(64);
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: note_tid, include_trashed: false })),
            terminal: TerminalSpec::Count,
        });
        let hub = LiveQueryHub::from_engine(&engine, 8).unwrap();
        assert_eq!(hub.stats().latest_schema_epoch, engine.schema().epoch);
        let (wid, _) = hub
            .register_query_watch(
                &engine,
                &qe,
                &plan,
                ExecBudgets::default(),
                WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 1 },
                100,
                1,
                |_| Some([9; 16]),
            )
            .unwrap();
        assert!(hub.watches_settled());

        // Reset clocks (even lowering schema_epoch / seq / maint_seq) dirties `wid` and updates hub clocks.
        let dirty = hub.reset_clocks_for_replacement(0, 0, 0, 200);
        assert_eq!(dirty, vec![wid]);
        assert!(!hub.watches_settled());
        let stats = hub.stats();
        assert_eq!(stats.latest_seq, 0);
        assert_eq!(stats.latest_maint_seq, 0);
        assert_eq!(hub.tick(200).due_ids, vec![wid]);

        // A cancelled run can settle, then a new schema change must wake the watch again.
        assert!(hub.begin_run(wid));
        assert!(hub.abort_run(wid, false, 201));
        assert!(hub.caught_up(201, false));
        assert_eq!(hub.notify_schema_change(1, 1, 202), vec![wid]);
        assert!(!hub.caught_up(202, false));
        assert!(hub.unregister_watch(wid));
        assert!(!hub.abort_run(wid, true, 203));
        assert!(hub.caught_up(203, false));
    }

    #[test]
    fn stage2a_hub_notify_subdb_write_and_with_maint_route_by_index_id() {
        use elmdb_query::QueryReadRecorder;

        let schema = CompiledSchema::empty();
        let hub = LiveQueryHub::new(1, schema.epoch, 8);
        let w1 = hub.alloc_watch_id();
        let w2 = hub.alloc_watch_id();
        let id1 = elmdb_engine::IndexId(1);
        let id2 = elmdb_engine::IndexId(2);
        {
            let mut guard = hub.state.lock().unwrap();
            let mut rs1 = ReadSet::new();
            rs1.record_subdb_range(id1, b"a", b"z");
            let mut rs2 = ReadSet::new();
            rs2.record_subdb_range(id2, b"a", b"z");
            guard.scheduler.register(
                w1,
                WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 1 },
                10,
                1,
                true,
                Some([1; 16]),
            );
            guard.scheduler.register(
                w2,
                WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 1 },
                10,
                1,
                true,
                Some([2; 16]),
            );
            let _ = guard.index.register_after_read(w1, 1, schema.epoch, &rs1, &schema);
            let _ = guard.index.register_after_read(w2, 1, schema.epoch, &rs2, &schema);
        }
        assert!(hub.watches_settled());
        // `notify_subdb_write` (maint_seq 0 -> 1 at same commit seq=1) on `id1` key `b"m"` dirties ONLY `w1`!
        assert_eq!(hub.notify_subdb_write(1, schema.epoch, id1, b"m", 20), vec![w1]);
        assert_eq!(hub.tick(20).due_ids, vec![w1]);
        // Out-of-range key `b"0"` (maint_seq 1 -> 2) dirties nothing.
        assert!(hub.notify_subdb_write(1, schema.epoch, id1, b"0", 25).is_empty());
        // `notify_subdb_write_with_maint` (maint_seq 2 -> 3) on `id2` key `b"m"` dirties ONLY `w2` and advances `latest_maint_seq`!
        assert_eq!(hub.notify_subdb_write_with_maint(1, schema.epoch, (2, 3), id2, b"m", 30), vec![w2]);
        assert_eq!(hub.stats().latest_maint_seq, 3);
        let mut due = hub.tick(30).due_ids;
        due.sort_by_key(|w| w.0);
        assert_eq!(due, vec![w1, w2]);
    }

    #[test]
    fn a_hub_waits_out_the_gap_and_delivers_only_what_changed() {
        let hub = LiveQueryHub::new(0, 0, 8);
        let id = hub.alloc_watch_id();
        let policy = WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 16, adaptive_multiplier: 1 };
        hub.state.lock().unwrap().scheduler.register(id, policy, 100, 1, true, Some([1; 16]));
        assert_eq!(hub.next_wake_delay_ms(104), None, "a settled watch needs no timer");

        // The last run was at 100, so the next may start at 116.
        hub.state.lock().unwrap().scheduler.mark_dirty(&[id], 104);
        assert_eq!(hub.next_wake_delay_ms(104), Some(12));
        assert_eq!(hub.next_wake_delay_ms(116), Some(0));
        assert!(hub.begin_run(id));
        assert_eq!(hub.next_wake_delay_ms(116), None, "a running watch needs no timer");
        assert!(!hub.finish_run(id, 117, 1, Some([1; 16])), "the same result is not delivered again");
        assert!(hub.watches_settled());

        assert!(hub.begin_run(id));
        assert!(hub.finish_run(id, 140, 1, Some([2; 16])), "a new result is");
        assert!(!hub.finish_run(WatchId(id.0 + 1), 140, 1, Some([3; 16])), "an unknown watch has no reader");
    }
}
