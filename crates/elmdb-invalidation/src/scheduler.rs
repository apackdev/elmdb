//! Sans-I/O `WatchScheduler` with zero OS `Instant` calls and zero background threads!
//!
//! Driven deterministically by the host clock (`@apackdev/clock` in Electron/Node or `SimClock` in DST):
//! - Adaptive per-watch debounce gap: `max(min_gap_ms, adaptive_multiplier * last_cost_ms)` (defaults: `16ms`, `4x`)
//! - Cooperative `8ms` turn slice (`DEFAULT_TURN_SLICE_MS`) so UI frames are never starved
//! - 128-bit binary result dedup hash (`hash_result_128`, SHA-256 truncated to 16 bytes) for declarative watches
//! - Deterministic `caught_up(soon)`, `watches_settled()`, and `stop_watches()` lifecycle

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use crate::read_set::WatchId;

/// Default minimum gap between successive runs of the same watch (`16ms` ≈ 1 frame at 60 Hz).
pub const DEFAULT_MIN_GAP_MS: u64 = 16;
/// Default adaptive multiplier: the next run may start `4 * last_cost_ms` after the last one. A drain
/// passes the time at which it claimed the watch, so the gap counts from the start of a run and
/// caps one watch at about 25% of a core.
pub const DEFAULT_ADAPTIVE_MULTIPLIER: u64 = 4;
/// Default cooperative turn slice budget (`8ms`).
pub const DEFAULT_TURN_SLICE_MS: u64 = 8;
/// Initial exponential backoff delay after an aborted/failed watch run (`50ms`).
pub const DEFAULT_FAILURE_BACKOFF_BASE_MS: u64 = 50;
/// Maximum exponential backoff delay for repeatedly failing watches (`30_000ms`).
pub const DEFAULT_FAILURE_BACKOFF_MAX_MS: u64 = 30_000;
/// Maximum valid watch clock ceiling (`2200-01-01T00:00:00Z` in epoch ms).
/// Clamping outlier timestamps (e.g. `u64::MAX` or `Number.MAX_SAFE_INTEGER`) prevents a single
/// bogus call from latching cooldowns centuries into the future.
pub const MAX_WATCH_NOW_MS: u64 = 7_258_118_400_000;
/// Maximum backward clock step (`1 hour` in ms) preserved monotonically by `last_run_ms`.
/// Larger apparent regressions indicate a previously latched far-future outlier and re-anchor cleanly.
pub const MAX_BACKWARD_CLOCK_STEP_MS: u64 = 3_600_000;

/// Clamps an untrusted watch clock timestamp to `[0, MAX_WATCH_NOW_MS]`.
#[inline]
pub fn clamp_watch_now_ms(now_ms: u64) -> u64 {
    now_ms.min(MAX_WATCH_NOW_MS)
}

/// Updates a previously latched `last_run_ms` with `now_ms`: preserves monotonic clamping across
/// normal small NTP backward steps (`<= MAX_BACKWARD_CLOCK_STEP_MS`), while recovering cleanly
/// from a previously latched far-future outlier timestamp.
#[inline]
fn update_last_run_ms(prev: Option<u64>, now_ms: u64) -> u64 {
    let clamped = clamp_watch_now_ms(now_ms);
    match prev {
        Some(p) if p.saturating_sub(clamped) <= MAX_BACKWARD_CLOCK_STEP_MS => p.max(clamped),
        _ => clamped,
    }
}

/// Watch delivery semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchMode {
    /// Declarative query watch: compares 128-bit binary result hash and skips delivery when identical!
    Declarative,
    /// Imperative callback watch: always delivers when re-executed after invalidation.
    Imperative,
}

/// Per-watch scheduling policy knobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchPolicy {
    pub mode: WatchMode,
    pub min_gap_ms: u64,
    pub adaptive_multiplier: u64,
}

impl Default for WatchPolicy {
    fn default() -> Self {
        Self {
            mode: WatchMode::Declarative,
            min_gap_ms: DEFAULT_MIN_GAP_MS,
            adaptive_multiplier: DEFAULT_ADAPTIVE_MULTIPLIER,
        }
    }
}

/// Deterministic 128-bit binary result hash (`SHA-256[0..16]`) used to deduplicate declarative watch emissions.
pub fn hash_result_128(payload: &[u8]) -> [u8; 16] {
    let digest = Sha256::digest(payload);
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

#[derive(Debug, Clone)]
struct WatchSlot {
    policy: WatchPolicy,
    dirty: bool,
    running: bool,
    active_reruns: u32,
    next_run_id: u64,
    accepted_run_id: u64,
    min_run_id: u64,
    dirty_since_ms: Option<u64>,
    last_run_ms: Option<u64>,
    last_cost_ms: u64,
    consecutive_failures: u32,
    last_snapshot: Option<(u64, u64, u64)>,
    last_result_hash: Option<[u8; 16]>,
}

impl WatchSlot {
    fn gap_ms(&self) -> u64 {
        let adaptive = self.policy.min_gap_ms.max(self.last_cost_ms.saturating_mul(self.policy.adaptive_multiplier));
        if self.consecutive_failures == 0 {
            return adaptive;
        }
        let shift = self.consecutive_failures.saturating_sub(1).min(16);
        let backoff = DEFAULT_FAILURE_BACKOFF_BASE_MS.saturating_mul(1u64 << shift).min(DEFAULT_FAILURE_BACKOFF_MAX_MS);
        adaptive.max(backoff)
    }

    fn wait_ms_at(&self, now_ms: u64) -> u64 {
        let now_ms = clamp_watch_now_ms(now_ms);
        match self.last_run_ms {
            None => 0,
            Some(last) => {
                let gap = self.gap_ms();
                let anchor = self.dirty_since_ms.map_or(now_ms, |d| d.min(now_ms));
                if last.saturating_sub(anchor) > MAX_BACKWARD_CLOCK_STEP_MS {
                    // `last` was a far-future outlier relative to this dirty cycle: anchor recovery
                    // cooldown to `dirty_since_ms` (when `dirty_since_ms` itself is not an outlier)
                    // so advancing the real clock by `gap` monotonically reaches `wait == 0`.
                    match self.dirty_since_ms {
                        Some(d) if d.saturating_sub(now_ms) <= MAX_BACKWARD_CLOCK_STEP_MS => {
                            d.saturating_add(gap).saturating_sub(now_ms)
                        }
                        _ => 0,
                    }
                } else {
                    last.saturating_add(gap).saturating_sub(now_ms)
                }
            }
        }
    }

    fn record_completion(&mut self, now_ms: u64, cost_ms: u64, new_result_hash: Option<[u8; 16]>) -> bool {
        self.consecutive_failures = 0;
        self.last_run_ms = Some(update_last_run_ms(self.last_run_ms, now_ms));
        self.last_cost_ms = cost_ms;
        match self.policy.mode {
            WatchMode::Declarative => {
                if let Some(h) = new_result_hash {
                    let changed = self.last_result_hash != Some(h);
                    self.last_result_hash = Some(h);
                    changed
                } else {
                    true
                }
            }
            WatchMode::Imperative => {
                if let Some(h) = new_result_hash {
                    self.last_result_hash = Some(h);
                }
                true
            }
        }
    }
}

/// Result returned by `WatchScheduler::tick(now_ms)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TickResult {
    /// Watches ready to execute at `now_ms`, ordered fairly by earliest `dirty_since_ms` then `WatchId`.
    pub due_ids: Vec<WatchId>,
    /// Delay in milliseconds until the next dirty (cooling-down) watch becomes ready, if any.
    pub next_wake_delay_ms: Option<u64>,
    /// `true` iff no watches are dirty or running (scheduler is completely idle).
    pub settled: bool,
}

/// Result returned by `WatchScheduler::next_due(now_ms, elapsed_turn_ms)` for cooperative turn-slicing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NextDue {
    /// Next due watch to execute in this turn, or `None` if turn slice is exhausted / no watch is due yet.
    pub watch_id: Option<WatchId>,
    /// Recommended host timer delay in milliseconds until the next turn or cooldown expiry (`Some(0)` if turn slice hit with remaining due watches!).
    pub next_wake_delay_ms: Option<u64>,
    /// `true` iff no watches are dirty or running.
    pub settled: bool,
}

/// Pure sans-I/O watch scheduler (zero OS time calls, zero background threads).
#[derive(Debug, Clone)]
pub struct WatchScheduler {
    turn_slice_ms: u64,
    watches: BTreeMap<WatchId, WatchSlot>,
    stopped: bool,
}

impl Default for WatchScheduler {
    fn default() -> Self {
        Self::new(DEFAULT_TURN_SLICE_MS)
    }
}

impl WatchScheduler {
    pub fn new(turn_slice_ms: u64) -> Self {
        Self { turn_slice_ms: turn_slice_ms.max(1), watches: BTreeMap::new(), stopped: false }
    }

    pub fn turn_slice_ms(&self) -> u64 {
        self.turn_slice_ms
    }

    pub fn active_count(&self) -> usize {
        self.watches.len()
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped
    }

    pub fn contains(&self, id: WatchId) -> bool {
        self.watches.contains_key(&id)
    }

    /// Registers a watch.
    /// - When `already_ran == true` (e.g. initial snapshot just executed): starts settled (`dirty = false`,
    ///   `last_run_ms = Some(now_ms)`, `last_cost_ms = initial_cost_ms`, `last_result_hash = initial_hash`),
    ///   even if `initial_hash` is `None` (e.g. imperative watches!).
    /// - When `already_ran == false`: starts `dirty = true` for immediate execution.
    pub fn register(
        &mut self,
        id: WatchId,
        policy: WatchPolicy,
        now_ms: u64,
        initial_cost_ms: u64,
        already_ran: bool,
        initial_hash: Option<[u8; 16]>,
    ) {
        if self.stopped {
            return;
        }
        let now_ms = clamp_watch_now_ms(now_ms);
        self.watches.insert(
            id,
            WatchSlot {
                policy,
                dirty: !already_ran,
                running: false,
                active_reruns: 0,
                next_run_id: 0,
                accepted_run_id: 0,
                min_run_id: 0,
                dirty_since_ms: if already_ran { None } else { Some(now_ms) },
                last_run_ms: if already_ran { Some(now_ms) } else { None },
                last_cost_ms: initial_cost_ms,
                consecutive_failures: 0,
                last_snapshot: None,
                last_result_hash: initial_hash,
            },
        );
    }

    /// Seeds the initial `(commit_seq, maint_seq, schema_epoch)` snapshot fence on watch registration.
    pub fn seed_snapshot(&mut self, id: WatchId, snapshot: (u64, u64, u64)) {
        if let Some(slot) = self.watches.get_mut(&id) {
            slot.last_snapshot = Some(snapshot);
        }
    }

    /// Enters a lock-free rerun for `id`, returning a monotonic `run_id` token or `None` if stopped/unregistered.
    /// Tracks overlapping concurrent reruns via `active_reruns` so an earlier run finishing cannot clear
    /// `running = false` out from under a newer in-flight run.
    pub fn enter_rerun(&mut self, id: WatchId) -> Option<u64> {
        let slot = self.watches.get_mut(&id)?;
        slot.running = true;
        slot.dirty = false;
        slot.dirty_since_ms = None;
        slot.active_reruns = slot.active_reruns.saturating_add(1);
        slot.next_run_id = slot.next_run_id.saturating_add(1);
        Some(slot.next_run_id)
    }

    /// Resets every watch's monotonic snapshot fence after whole-DB replacement / `clear()` /
    /// `reset()` / `adopt_replacement()` (where clocks may move backward) and marks `ids` dirty.
    /// Rejects any rerun that started before this replacement (`run_id <= next_run_id`).
    pub fn reset_for_replacement(&mut self, ids: &[WatchId], now_ms: u64) {
        for slot in self.watches.values_mut() {
            slot.last_snapshot = None;
            slot.accepted_run_id = 0;
            slot.min_run_id = slot.next_run_id.saturating_add(1);
        }
        self.mark_dirty(ids, now_ms);
    }

    /// Checks whether a completed rerun `(run_id, snapshot)` is still current against `id`'s monotonic
    /// `(commit_seq, maint_seq, schema_epoch)` fence and run order without mutating slot state.
    pub fn can_accept_rerun(&self, id: WatchId, run_id: u64, snapshot: (u64, u64, u64)) -> bool {
        let Some(slot) = self.watches.get(&id) else {
            return false;
        };
        if run_id < slot.min_run_id {
            return false;
        }
        if let Some((prev_seq, prev_maint, prev_epoch)) = slot.last_snapshot {
            if snapshot.0 < prev_seq || snapshot.1 < prev_maint || snapshot.2 < prev_epoch {
                return false;
            }
            if snapshot == (prev_seq, prev_maint, prev_epoch) && run_id < slot.accepted_run_id {
                return false;
            }
        }
        true
    }

    /// Releases an in-flight rerun token that was rejected by `can_accept_rerun` without touching
    /// the newer run's `ReadSet`, `dirty` state, `last_result_hash`, or failure backoff.
    pub fn abandon_rerun(&mut self, id: WatchId) {
        if let Some(slot) = self.watches.get_mut(&id) {
            slot.active_reruns = slot.active_reruns.saturating_sub(1);
            slot.running = slot.active_reruns != 0;
        }
    }

    /// Aborts a rerun started via `enter_rerun`, preserving `running = true` if another concurrent
    /// rerun is still in flight; otherwise delegates to `abort_run` backoff and requeue semantics.
    pub fn abort_rerun(&mut self, id: WatchId, requeue_dirty: bool, now_ms: u64) -> bool {
        let Some(slot) = self.watches.get_mut(&id) else {
            return false;
        };
        slot.active_reruns = slot.active_reruns.saturating_sub(1);
        if slot.active_reruns != 0 {
            if requeue_dirty && !slot.dirty {
                slot.dirty = true;
                slot.dirty_since_ms = Some(clamp_watch_now_ms(now_ms));
            }
            return true;
        }
        self.abort_run(id, requeue_dirty, now_ms)
    }

    /// Completes an accepted rerun started via `enter_rerun`: advances the monotonic snapshot fence,
    /// preserves original `dirty_since_ms` when `stale == true` (or clears `dirty` when `!stale`),
    /// updates `running`, resets failure backoff, and returns `should_deliver`.
    #[allow(clippy::too_many_arguments)]
    pub fn finish_rerun(
        &mut self,
        id: WatchId,
        run_id: u64,
        snapshot: (u64, u64, u64),
        stale: bool,
        now_ms: u64,
        cost_ms: u64,
        new_result_hash: Option<[u8; 16]>,
    ) -> bool {
        let Some(slot) = self.watches.get_mut(&id) else {
            return false;
        };
        slot.last_snapshot = Some(snapshot);
        slot.accepted_run_id = slot.accepted_run_id.max(run_id);
        slot.active_reruns = slot.active_reruns.saturating_sub(1);
        slot.running = slot.active_reruns != 0;
        let now_ms = clamp_watch_now_ms(now_ms);
        if stale {
            if !slot.dirty {
                slot.dirty = true;
                slot.dirty_since_ms = Some(now_ms);
            }
        } else {
            slot.dirty = false;
            slot.dirty_since_ms = None;
        }
        slot.record_completion(now_ms, cost_ms, new_result_hash)
    }

    /// Removes a watch from scheduling.
    pub fn unregister(&mut self, id: WatchId) -> bool {
        self.watches.remove(&id).is_some()
    }

    /// Marks watches dirty at virtual time `now_ms`. Coalesces repeated invalidations without resetting `dirty_since_ms`!
    pub fn mark_dirty(&mut self, ids: &[WatchId], now_ms: u64) {
        if self.stopped {
            return;
        }
        let now_ms = clamp_watch_now_ms(now_ms);
        for id in ids {
            if let Some(slot) = self.watches.get_mut(id)
                && !slot.dirty
            {
                slot.dirty = true;
                slot.dirty_since_ms = Some(now_ms);
            }
        }
    }

    /// Marks every registered watch dirty at `now_ms`.
    pub fn mark_all_dirty(&mut self, now_ms: u64) {
        if self.stopped {
            return;
        }
        let now_ms = clamp_watch_now_ms(now_ms);
        for slot in self.watches.values_mut() {
            if !slot.dirty {
                slot.dirty = true;
                slot.dirty_since_ms = Some(now_ms);
            }
        }
    }

    /// Returns ALL currently due watches at `now_ms` along with the next wake delay for cooling-down watches.
    pub fn tick(&self, now_ms: u64) -> TickResult {
        if self.stopped {
            return TickResult { due_ids: Vec::new(), next_wake_delay_ms: None, settled: true };
        }
        let mut due: Vec<(u64, WatchId)> = Vec::new();
        let mut min_delay: Option<u64> = None;
        let mut any_pending = false;

        for (&id, slot) in &self.watches {
            if slot.running {
                any_pending = true;
                continue;
            }
            if !slot.dirty {
                continue;
            }
            any_pending = true;
            let wait = slot.wait_ms_at(now_ms);
            if wait == 0 {
                due.push((slot.dirty_since_ms.unwrap_or(0), id));
            } else {
                min_delay = Some(min_delay.map_or(wait, |cur| cur.min(wait)));
            }
        }
        due.sort_unstable();
        TickResult {
            due_ids: due.into_iter().map(|(_, id)| id).collect(),
            next_wake_delay_ms: min_delay,
            settled: !any_pending,
        }
    }

    /// Cooperative turn-sliced pump: picks at most one due watch if `elapsed_turn_ms < turn_slice_ms`
    /// (or if `elapsed_turn_ms == 0`, always allows at least 1 watch to make forward progress!),
    /// marks it `running = true`, and clears `dirty = false` before execution so concurrent commits
    /// during execution cleanly re-dirty it!
    pub fn next_due(&mut self, now_ms: u64, elapsed_turn_ms: u64) -> NextDue {
        if self.stopped {
            return NextDue { watch_id: None, next_wake_delay_ms: None, settled: true };
        }
        let slice_exhausted = elapsed_turn_ms >= self.turn_slice_ms;
        let mut best_due: Option<(u64, WatchId)> = None;
        let mut due_count = 0usize;
        let mut min_delay: Option<u64> = None;
        let mut any_pending = false;

        for (&id, slot) in &self.watches {
            if slot.running {
                any_pending = true;
                continue;
            }
            if !slot.dirty {
                continue;
            }
            any_pending = true;
            let wait = slot.wait_ms_at(now_ms);
            if wait == 0 {
                due_count += 1;
                let key = (slot.dirty_since_ms.unwrap_or(0), id);
                best_due = Some(best_due.map_or(key, |cur| cur.min(key)));
            } else {
                min_delay = Some(min_delay.map_or(wait, |cur| cur.min(wait)));
            }
        }

        if let Some((_, id)) = best_due {
            if slice_exhausted {
                // Turn slice budget reached: yield back to host event loop and resume on next tick!
                return NextDue { watch_id: None, next_wake_delay_ms: Some(0), settled: false };
            }
            if let Some(slot) = self.watches.get_mut(&id) {
                slot.running = true;
                slot.dirty = false;
                slot.dirty_since_ms = None;
            }
            let wake = if due_count > 1 { Some(0) } else { min_delay };
            return NextDue { watch_id: Some(id), next_wake_delay_ms: wake, settled: false };
        }

        NextDue { watch_id: None, next_wake_delay_ms: min_delay, settled: !any_pending }
    }

    /// Marks a watch as started when driven via `tick()` instead of `next_due()`.
    /// Returns `false` if already running, unregistered, or stopped (preventing duplicate starts
    /// from wiping mid-run `dirty = true`).
    pub fn begin_run(&mut self, id: WatchId) -> bool {
        if self.stopped {
            return false;
        }
        if let Some(slot) = self.watches.get_mut(&id) {
            if slot.running {
                return false;
            }
            slot.running = true;
            slot.dirty = false;
            slot.dirty_since_ms = None;
            return true;
        }
        false
    }

    /// Aborts an in-flight run (e.g. after query cancellation or error), clearing `running = false`
    /// so the scheduler never wedges. Applies bounded exponential failure backoff and clamps
    /// `last_run_ms` monotonically (idempotent if called more than once after the run already cleared).
    pub fn abort_run(&mut self, id: WatchId, requeue_dirty: bool, now_ms: u64) -> bool {
        if self.stopped {
            return false;
        }
        let Some(slot) = self.watches.get_mut(&id) else {
            return false;
        };
        let now_ms = clamp_watch_now_ms(now_ms);
        let was_running = slot.running;
        slot.running = false;
        if was_running {
            slot.last_run_ms = Some(update_last_run_ms(slot.last_run_ms, now_ms));
            slot.consecutive_failures = slot.consecutive_failures.saturating_add(1);
        }
        if requeue_dirty && !slot.dirty {
            slot.dirty = true;
            slot.dirty_since_ms = Some(now_ms);
        }
        true
    }

    /// Records completion of watch `id` at `now_ms` taking `cost_ms`.
    /// Returns `should_deliver`:
    /// - For `WatchMode::Declarative`: `false` if `new_result_hash == previous_hash` (skipping redundant N-API/JS delivery!).
    /// - For `WatchMode::Imperative`: always `true` (unless watch was unregistered/stopped).
    pub fn finish_run(&mut self, id: WatchId, now_ms: u64, cost_ms: u64, new_result_hash: Option<[u8; 16]>) -> bool {
        if self.stopped {
            return false;
        }
        let Some(slot) = self.watches.get_mut(&id) else {
            return false;
        };
        slot.running = false;
        slot.record_completion(now_ms, cost_ms, new_result_hash)
    }

    /// Computes the next wake delay in milliseconds at `now_ms` (used by host to arm its single timer).
    pub fn next_wake_delay_ms(&self, now_ms: u64) -> Option<u64> {
        if self.stopped {
            return None;
        }
        let mut min_delay: Option<u64> = None;
        for slot in self.watches.values() {
            if slot.running || !slot.dirty {
                continue;
            }
            let wait = slot.wait_ms_at(now_ms);
            min_delay = Some(min_delay.map_or(wait, |cur| cur.min(wait)));
        }
        min_delay
    }

    /// `caught_up(soon: false)`: true iff NO watch is dirty or running.
    /// `caught_up(soon: true)`: true iff NO watch is running and NO watch is immediately due at `now_ms`
    /// (dirty watches may only be waiting on their adaptive cooldown gap).
    pub fn caught_up(&self, now_ms: u64, soon: bool) -> bool {
        if self.stopped {
            return true;
        }
        for slot in self.watches.values() {
            if slot.running {
                return false;
            }
            if slot.dirty && (!soon || slot.wait_ms_at(now_ms) == 0) {
                return false;
            }
        }
        true
    }

    /// Returns `true` iff all active watches have settled (zero dirty and zero running).
    pub fn watches_settled(&self) -> bool {
        if self.stopped {
            return true;
        }
        self.watches.values().all(|s| !s.dirty && !s.running)
    }

    /// Stops all watches cleanly (used during database close / test teardown).
    pub fn stop_watches(&mut self) {
        self.stopped = true;
        self.watches.clear();
    }
}

#[cfg(test)]
mod stack4_scheduler_tests {
    use super::*;

    #[test]
    fn stack4_exact_backward_boundary_and_outlier_tick_next_due_recovery() {
        let base = 10_000_000u64;
        // Exact boundary `MAX_BACKWARD_CLOCK_STEP_MS`: preserved monotonically; `+ 1`: re-anchored!
        assert_eq!(update_last_run_ms(Some(base), base - MAX_BACKWARD_CLOCK_STEP_MS), base);
        assert_eq!(
            update_last_run_ms(Some(base), base - MAX_BACKWARD_CLOCK_STEP_MS - 1),
            base - MAX_BACKWARD_CLOCK_STEP_MS - 1
        );
        assert_eq!(update_last_run_ms(Some(base), base), base);
        assert_eq!(update_last_run_ms(Some(base), base + 5), base + 5);

        // Outlier recovery strictly via `tick` and `next_due` (P0 #2 regression):
        let mut sched = WatchScheduler::new(8);
        assert_eq!(sched.turn_slice_ms(), 8);
        assert_eq!(sched.active_count(), 0);
        let wid = WatchId(1);
        let pol = WatchPolicy { mode: WatchMode::Imperative, min_gap_ms: 25, adaptive_multiplier: 1 };
        sched.register(wid, pol, u64::MAX, 1, true, None);
        assert_eq!(sched.active_count(), 1);
        let real_now = 1_700_000_000_000u64;
        sched.mark_dirty(&[wid], real_now);
        assert_eq!(sched.tick(real_now).due_ids, Vec::<WatchId>::new());
        assert_eq!(sched.tick(real_now).next_wake_delay_ms, Some(25));
        assert_eq!(sched.tick(real_now + 24).due_ids, Vec::<WatchId>::new());
        assert_eq!(sched.tick(real_now + 24).next_wake_delay_ms, Some(1));
        assert_eq!(sched.tick(real_now + 25).due_ids, vec![wid]);
        assert_eq!(sched.next_due(real_now + 25, 0).watch_id, Some(wid));
        assert!(sched.finish_run(wid, real_now + 25, 1, None));

        // Exact `MAX_BACKWARD_CLOCK_STEP_MS` step in `wait_ms_at` still enforces monotonic wait,
        // while `MAX_BACKWARD_CLOCK_STEP_MS + 1` switches to dirty_since_ms-anchored recovery.
        let mut sched2 = WatchScheduler::new(8);
        let w2 = WatchId(2);
        sched2.register(w2, pol, base, 1, true, None);
        let exact_back = base - MAX_BACKWARD_CLOCK_STEP_MS;
        sched2.mark_dirty(&[w2], exact_back);
        assert_eq!(sched2.next_wake_delay_ms(exact_back), Some(MAX_BACKWARD_CLOCK_STEP_MS + 25));
        let over_back = base - MAX_BACKWARD_CLOCK_STEP_MS - 1;
        sched2.unregister(w2);
        sched2.register(w2, pol, base, 1, true, None);
        sched2.mark_dirty(&[w2], over_back);
        assert_eq!(sched2.next_wake_delay_ms(over_back), Some(25));
        assert_eq!(sched2.tick(over_back + 25).due_ids, vec![w2]);

        // `abort_rerun` with overlapping active_reruns clamps outlier `now_ms`.
        let r1 = sched2.enter_rerun(w2).unwrap();
        let _r2 = sched2.enter_rerun(w2).unwrap();
        assert!(sched2.abort_rerun(w2, true, u64::MAX));
        assert_eq!(sched2.watches.get(&w2).unwrap().dirty_since_ms, Some(MAX_WATCH_NOW_MS));
        let _ = r1;

        // If BOTH `last_run_ms` and `dirty_since_ms` are far-future outliers, real-clock `tick`
        // recovers immediately (`wait == 0`) instead of hanging until `MAX_WATCH_NOW_MS`.
        let mut sched3 = WatchScheduler::new(8);
        let w3 = WatchId(3);
        sched3.register(w3, pol, u64::MAX, 1, true, None);
        sched3.mark_dirty(&[w3], u64::MAX);
        assert_eq!(sched3.next_wake_delay_ms(real_now), Some(0));
        assert_eq!(sched3.tick(real_now).due_ids, vec![w3]);
    }

    #[test]
    fn stage1c_reset_for_replacement_clears_fence_rejects_pre_reset_runs_and_accepts_lower_snapshots() {
        let mut sched = WatchScheduler::new(8);
        let wid = WatchId(10);
        let pol = WatchPolicy { mode: WatchMode::Declarative, min_gap_ms: 0, adaptive_multiplier: 1 };
        sched.register(wid, pol, 100, 1, true, Some([1; 16]));
        sched.seed_snapshot(wid, (50, 5, 3));

        let pre_inflight = sched.enter_rerun(wid).unwrap();
        let pre_done = sched.enter_rerun(wid).unwrap();
        assert!(sched.can_accept_rerun(wid, pre_done, (50, 5, 3)));
        assert!(!sched.finish_rerun(wid, pre_done, (50, 5, 3), false, 101, 1, Some([1; 16])));
        assert!(!sched.can_accept_rerun(wid, pre_done, (0, 0, 1)), "before reset, lower snapshot must be rejected");

        sched.reset_for_replacement(&[wid], 102);
        assert!(
            !sched.can_accept_rerun(wid, pre_inflight, (0, 0, 1)),
            "pre-reset in-flight run_id must be rejected even with cleared last_snapshot"
        );
        assert!(
            !sched.can_accept_rerun(wid, pre_done, (999, 999, 999)),
            "pre-reset run_id equal to old next_run_id must be rejected"
        );
        // Once the rejected pre-reset in-flight rerun abandons, `wid` is immediately due at `102`!
        sched.abandon_rerun(wid);
        assert_eq!(sched.tick(102).due_ids, vec![wid], "reset_for_replacement must mark watch dirty");

        let post_run_a = sched.enter_rerun(wid).unwrap();
        assert!(
            sched.can_accept_rerun(wid, post_run_a, (0, 0, 1)),
            "exact min_run_id boundary (run_id == min_run_id) must be accepted"
        );
        let post_run_b = sched.enter_rerun(wid).unwrap();
        assert!(sched.can_accept_rerun(wid, post_run_b, (0, 0, 1)));
        assert!(sched.finish_rerun(wid, post_run_b, (0, 0, 1), false, 103, 1, Some([2; 16])));
        assert!(!sched.can_accept_rerun(wid, post_run_a, (0, 0, 1)));
    }

    #[test]
    fn the_next_turn_starts_at_once_only_if_another_watch_is_due() {
        let policy = WatchPolicy { mode: WatchMode::Imperative, min_gap_ms: 10, adaptive_multiplier: 1 };
        let [a, b, c] = [1, 2, 3].map(WatchId);
        let mut sched = WatchScheduler::new(8);
        let next = |sched: &mut WatchScheduler, now| {
            let due = sched.next_due(now, 0);
            (due.watch_id, due.next_wake_delay_ms)
        };

        // One that has run at 100 cools down until 110, and one that never ran is due.
        sched.register(a, policy, 100, 0, true, None);
        sched.register(b, policy, 100, 0, false, None);
        assert_eq!(next(&mut sched, 100), (Some(b), None), "nothing else waits");
        assert!(sched.finish_run(b, 100, 0, None));
        sched.mark_dirty(&[a], 103);
        sched.register(b, policy, 103, 0, false, None);
        assert_eq!(next(&mut sched, 103), (Some(b), Some(7)), "the other one still cools down");
        assert!(sched.finish_run(b, 103, 0, None));

        // Of several that are due, the one that waited longest goes first, and the lower ID on a tie.
        sched.register(c, policy, 90, 0, false, None);
        sched.register(b, policy, 103, 0, false, None);
        assert_eq!(next(&mut sched, 110), (Some(c), Some(0)));
        assert_eq!(next(&mut sched, 110), (Some(a), Some(0)));
        assert_eq!(next(&mut sched, 110), (Some(b), None));
        assert_eq!(next(&mut sched, 110), (None, None), "all of them are running");

        // Only when the last has finished is there nothing left to wait for.
        for id in [a, b, c] {
            assert!(!sched.next_due(110, 0).settled);
            assert!(sched.finish_run(id, 110, 0, None));
        }
        assert!(sched.next_due(110, 0).settled);
    }

    #[test]
    fn a_scheduler_contains_the_watches_that_are_registered() {
        let mut sched = WatchScheduler::new(8);
        sched.register(WatchId(1), WatchPolicy::default(), 0, 0, true, None);
        assert!(sched.contains(WatchId(1)));
        assert!(!sched.contains(WatchId(2)));
        assert!(sched.unregister(WatchId(1)));
        assert!(!sched.contains(WatchId(1)));
    }
}
