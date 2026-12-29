//! Per-database lazy coalescing durability worker for `HardwoodStore` (`apack-state#187` §4).
//!
//! Guarantees:
//! 1. **Every wait settles** to `Ok(WaitDurableOutcome::Durable { durable_seq })`,
//!    `Ok(WaitDurableOutcome::Lost)`, or `Err(...)` (outcome unknown / refused / closed) — a refusal
//!    is NEVER reported as `WaitDurableOutcome::Lost`, and `durable_seq` is always in the asked
//!    `seq`'s epoch (`durable_seq >= seq`, `durable_seq.epoch() == seq.epoch()`).
//! 2. **At most two syncs per waiter** within one process (the sync already in flight when the
//!    waiter registered plus at most one more covering it), regardless of concurrent waiter count.
//! 3. **Caller thread never blocks on a sync:** waiters enqueue in O(1) under a memory-only lock
//!    and settle asynchronously on the dedicated worker thread (holding its own `HardwoodStore`
//!    handle opened on the same directory).
//! 4. **Panic isolation:** a panicking callback is caught via `catch_unwind` so it never kills
//!    the worker or wedges sibling waiters, and an unwind guard drains any remaining waiters if
//!    the worker thread ever exits unexpectedly.
//! 5. **Clean shutdown on `close()` / `Drop`:** runs one final sync pass covering any queued
//!    waiters (settling covered waiters as `Durable`/`Lost`), rejects any remaining unsettled
//!    waiters with [`HardwoodError::Closed`], and joins the worker thread so no background
//!    `hardwood::Db` handle outlives the store. A close that has a time limit rejects them when it is up. The
//!    worker, which only a write in another process can hold up that long, then ends by itself.

#[cfg(shuttle)]
use shuttle::thread::JoinHandle;
use std::cell::Cell;
use std::path::PathBuf;
#[cfg(not(shuttle))]
use std::thread::JoinHandle;

use elmdb_storage::locks::sync::{Arc, AtomicU64, Condvar, Mutex, Ordering};
use hardwood::{Durability, Seq};

use crate::error::HardwoodError;
use crate::store::HardwoodStore;

/// Storage backend seam for [`DurabilityWorker`] so Shuttle concurrency models exercise the
/// exact production worker loop against an in-memory mock without filesystem I/O.
pub(crate) trait DurabilityBackend {
    fn committed(&self) -> Result<Seq, HardwoodError>;
    fn durable(&self, seq: Seq) -> Result<Durability, HardwoodError>;
    fn wait_durable(&self, target: Seq) -> Result<Durability, HardwoodError>;
}

impl DurabilityBackend for HardwoodStore {
    fn committed(&self) -> Result<Seq, HardwoodError> {
        HardwoodStore::committed(self)
    }

    fn durable(&self, seq: Seq) -> Result<Durability, HardwoodError> {
        HardwoodStore::durable(self, seq)
    }

    fn wait_durable(&self, target: Seq) -> Result<Durability, HardwoodError> {
        HardwoodStore::wait_durable(self, target)
    }
}

/// The worker's own handle of a database that another thread commits to.
///
/// Hardwood syncs without the writer lock only what was written after the handle had opened the journal, and this one
/// is opened for a commit made before. Until it can sync alone the committing thread does it too, whose handle was open
/// before. Otherwise the first waits would last as long as a write that another process happens to be making.
struct WorkerStore<A> {
    store: HardwoodStore,
    /// The newest commit when the handle was opened. The one after it may have been written by then as well.
    opened_at: Seq,
    syncs_alone: Cell<bool>,
    ask_owner: A,
}

impl<A: Fn(Seq)> DurabilityBackend for WorkerStore<A> {
    fn committed(&self) -> Result<Seq, HardwoodError> {
        self.store.committed()
    }

    fn durable(&self, seq: Seq) -> Result<Durability, HardwoodError> {
        self.store.durable(seq)
    }

    fn wait_durable(&self, target: Seq) -> Result<Durability, HardwoodError> {
        if !self.syncs_alone.get() {
            (self.ask_owner)(target);
        }
        let answer = self.store.wait_durable(target)?;
        if target > self.opened_at && answer == Durability::Durable {
            self.syncs_alone.set(true);
        }
        Ok(answer)
    }
}

/// Settled durability outcome returned by [`HardwoodStore::wait_durable_async`] and
/// [`HardwoodStore::enqueue_wait_durable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitDurableOutcome {
    /// The requested commit `seq` is durable on disk; `durable_seq` is the highest commit sequence
    /// in `seq`'s epoch proven durable by the completed sync round (`durable_seq >= seq` and
    /// `durable_seq.epoch() == seq.epoch()`, or `Seq::NONE` when `seq == Seq::NONE`).
    Durable { durable_seq: Seq },
    /// The requested commit `seq` was lost before durability (rolled back across an epoch change).
    Lost,
}

/// Settled outcome of an async durability wait.
type WaitOutcome = Result<WaitDurableOutcome, HardwoodError>;

/// Computes the durable watermark in `asked`'s epoch given an optional proven-durable head `Seq`.
///
/// Never crosses epochs: if `proven_head` is in a newer epoch (or absent, or below `asked`),
/// returns `asked` itself.
#[inline]
pub(crate) fn durable_watermark_for(asked: Seq, proven_head: Option<Seq>) -> Seq {
    if asked == Seq::NONE {
        return Seq::NONE;
    }
    match proven_head {
        Some(h) if h.epoch() == asked.epoch() && h >= asked => h,
        _ => asked,
    }
}

/// Computes the durable watermark on a fast-path check when `asked` is already proven durable.
pub(crate) fn fast_path_watermark(store: &HardwoodStore, asked: Seq) -> Seq {
    if asked == Seq::NONE {
        return Seq::NONE;
    }
    if let Ok(head) = store.committed()
        && head.epoch() == asked.epoch()
        && head > asked
        && matches!(store.durable(head), Ok(Durability::Durable))
    {
        return head;
    }
    asked
}

/// Callback invoked once a queued durability wait settles.
pub type DurabilityCallback = Box<dyn FnOnce(WaitOutcome) + Send + 'static>;

struct WaitSlot {
    outcome: Option<WaitOutcome>,
    disconnected: bool,
}

struct WaitSender {
    shared: Arc<(Mutex<WaitSlot>, Condvar)>,
    sent: bool,
}

impl WaitSender {
    fn send(mut self, res: WaitOutcome) {
        self.sent = true;
        let mut guard = self.shared.0.lock().unwrap_or_else(|e| e.into_inner());
        guard.outcome = Some(res);
        self.shared.1.notify_one();
    }
}

impl Drop for WaitSender {
    fn drop(&mut self) {
        if !self.sent {
            let mut guard = self.shared.0.lock().unwrap_or_else(|e| e.into_inner());
            guard.disconnected = true;
            self.shared.1.notify_one();
        }
    }
}

/// Blocking Rust handle for awaiting an enqueued durability wait (useful for Rust callers/tests).
pub struct DurabilityWaitHandle {
    shared: Arc<(Mutex<WaitSlot>, Condvar)>,
}

impl DurabilityWaitHandle {
    pub(crate) fn pair() -> (Self, DurabilityCallback) {
        let shared = Arc::new((Mutex::new(WaitSlot { outcome: None, disconnected: false }), Condvar::new()));
        let sender = WaitSender { shared: Arc::clone(&shared), sent: false };
        let cb: DurabilityCallback = Box::new(move |res| sender.send(res));
        (Self { shared }, cb)
    }

    pub(crate) fn ready(res: WaitOutcome) -> Self {
        Self { shared: Arc::new((Mutex::new(WaitSlot { outcome: Some(res), disconnected: false }), Condvar::new())) }
    }

    /// Blocks the calling thread until the durability worker settles this wait (or disconnects).
    pub fn wait(self) -> WaitOutcome {
        let mut guard = self.shared.0.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(res) = guard.outcome.take() {
                return res;
            }
            if guard.disconnected {
                return Err(HardwoodError::DurabilityUnknown(
                    "durability wait disconnected before settling".to_owned(),
                ));
            }
            guard = self.shared.1.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// One wait. Whoever settles it first takes its callback: the worker, or a close that gives up on the worker.
#[derive(Clone)]
struct Waiter {
    seq: Seq,
    on_settled: Arc<Mutex<Option<DurabilityCallback>>>,
}

impl Waiter {
    fn new(seq: Seq, on_settled: DurabilityCallback) -> Self {
        Self { seq, on_settled: Arc::new(Mutex::new(Some(on_settled))) }
    }
}

struct WorkerState {
    waiters: Vec<Waiter>,
    /// What the worker took from `waiters` and may still be busy with
    in_flight: Vec<Waiter>,
    closing: bool,
    closed: bool,
    /// Non-`None` when the worker exited due to an open/fatal failure rather than clean `close()`.
    terminal_error: Option<HardwoodError>,
}

struct WorkerShared {
    state: Mutex<WorkerState>,
    cv: Condvar,
    sync_count: Arc<AtomicU64>,
}

pub(crate) struct AbortedWaiters(Vec<Waiter>);

impl AbortedWaiters {
    pub(crate) fn fail_closed(self) {
        fail_all_with(self.0, &HardwoodError::Closed);
    }
}

/// Lazily spawned per-open-database background durability worker.
pub(crate) struct DurabilityWorker {
    shared: Arc<WorkerShared>,
    thread: Option<JoinHandle<()>>,
}

impl DurabilityWorker {
    /// Starts a worker for the database in `dir`. `ask_owner` asks the thread that commits to it for a sync, and waits
    /// for nothing.
    pub(crate) fn spawn(
        dir: PathBuf,
        test_no_sync: bool,
        sync_count: Arc<AtomicU64>,
        ask_owner: impl Fn(Seq) + Send + 'static,
    ) -> Result<Self, HardwoodError> {
        let open = move || {
            let store = HardwoodStore::open_existing_with_test_no_sync(&dir, test_no_sync)?;
            Ok(WorkerStore { opened_at: store.committed()?, store, ask_owner, syncs_alone: Cell::new(false) })
        };
        Self::spawn_with_backend(open, sync_count)
    }

    pub(crate) fn spawn_with_backend<B, F>(open: F, sync_count: Arc<AtomicU64>) -> Result<Self, HardwoodError>
    where
        B: DurabilityBackend,
        F: FnOnce() -> Result<B, HardwoodError> + Send + 'static,
    {
        let shared = Arc::new(WorkerShared {
            state: Mutex::new(WorkerState {
                waiters: Vec::new(),
                in_flight: Vec::new(),
                closing: false,
                closed: false,
                terminal_error: None,
            }),
            cv: Condvar::new(),
            sync_count,
        });
        let worker_shared = Arc::clone(&shared);
        #[cfg(not(shuttle))]
        let thread = std::thread::Builder::new()
            .name("elmdb-hw-durable".to_owned())
            .spawn(move || run_worker_loop(open, worker_shared))?;
        #[cfg(shuttle)]
        let thread = shuttle::thread::spawn(move || run_worker_loop(open, worker_shared));
        Ok(Self { shared, thread: Some(thread) })
    }

    /// Enqueues a waiter with the worker in `slot`, starting one if there is none or the last one failed. A database
    /// that could not be opened once, for want of a file descriptor say, may well open for the next wait.
    ///
    /// Answers as [`Self::try_enqueue`] does, and with what kept a worker from starting.
    pub(crate) fn enqueue(
        slot: &mut Option<Self>,
        spawn: impl FnOnce() -> Result<Self, HardwoodError>,
        seq: Seq,
        on_settled: DurabilityCallback,
    ) -> Result<(), (DurabilityCallback, HardwoodError)> {
        if let Some(failed) = slot.take_if(|worker| worker.has_failed()) {
            failed.detach();
        }
        if slot.is_none() {
            match spawn() {
                Ok(worker) => *slot = Some(worker),
                Err(err) => return Err((on_settled, err)),
            }
        }
        slot.as_ref().expect("a worker was just started").try_enqueue(seq, on_settled)
    }

    fn has_failed(&self) -> bool {
        let state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        state.closed && state.terminal_error.is_some()
    }

    /// Lets go of a worker that failed. It has closed its database and may still be telling its waiters, one of which
    /// may be the caller, so nobody joins it.
    fn detach(mut self) {
        drop(self.thread.take());
    }

    /// Enqueues a waiter in O(1) without blocking on I/O and without invoking `on_settled` while
    /// the caller holds any `RefCell` borrow.
    ///
    /// Returns `Err((on_settled, err))` if the worker is already closing, closed, or terminated with
    /// an open/fatal error so the caller can invoke `on_settled(Err(err))` after releasing borrows.
    pub(crate) fn try_enqueue(
        &self,
        seq: Seq,
        on_settled: DurabilityCallback,
    ) -> Result<(), (DurabilityCallback, HardwoodError)> {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closing || state.closed {
            let err = state.terminal_error.as_ref().map_or(HardwoodError::Closed, clone_refusal);
            return Err((on_settled, err));
        }
        state.waiters.push(Waiter::new(seq, on_settled));
        self.shared.cv.notify_one();
        Ok(())
    }

    /// Immediately marks the worker closed and extracts any queued waiters so the caller can fail
    /// them with [`HardwoodError::Closed`] outside any outer mutex without blocking on an in-flight
    /// sync or `JoinHandle::join` (`H4`/`C3`).
    pub(crate) fn take_aborted_waiters(&self) -> AbortedWaiters {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        state.closing = true;
        state.closed = true;
        self.shared.cv.notify_all();
        AbortedWaiters(std::mem::take(&mut state.waiters))
    }

    /// [`Self::take_aborted_waiters`] with those the worker is busy with, when it may be waiting for a write in another
    /// process that nobody waits for any longer. What it finds out about them later goes nowhere.
    pub(crate) fn give_up(&self) -> AbortedWaiters {
        let mut waiters = self.take_aborted_waiters();
        waiters.0.append(&mut self.shared.state.lock().unwrap_or_else(|e| e.into_inner()).in_flight);
        waiters
    }

    /// Signals graceful shutdown (one final sync covering queued waiters, then rejecting any
    /// leftovers with `HardwoodError::Closed`) and joins the worker thread.
    pub(crate) fn shutdown(&mut self) {
        self.begin_end().finish();
    }

    /// The first half of [`Self::shutdown`], which waits for nothing
    pub(crate) fn begin_end(&mut self) -> EndingWorker {
        self.shared.state.lock().unwrap_or_else(|e| e.into_inner()).closing = true;
        self.shared.cv.notify_all();
        EndingWorker { shared: Arc::clone(&self.shared), thread: self.thread.take() }
    }
}

/// A worker that is making its last sync
pub(crate) struct EndingWorker {
    shared: Arc<WorkerShared>,
    thread: Option<JoinHandle<()>>,
}

impl EndingWorker {
    pub(crate) fn finish(self) {
        if let Some(handle) = self.thread {
            let _ = handle.join();
        }
        // Defense in depth: if the worker panicked before draining `state.waiters`, ensure every
        // queued waiter settles immediately on shutdown.
        let leftovers = {
            let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            std::mem::take(&mut state.waiters)
        };
        fail_all_with(leftovers, &HardwoodError::Closed);
    }
}

impl Drop for DurabilityWorker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn clone_refusal(err: &HardwoodError) -> HardwoodError {
    match err {
        HardwoodError::Poisoned(msg) => HardwoodError::Poisoned(msg.clone()),
        HardwoodError::Corrupted(msg) => HardwoodError::Corrupted(msg.clone()),
        HardwoodError::DurabilityUnknown(msg) => HardwoodError::DurabilityUnknown(msg.clone()),
        HardwoodError::Closed => HardwoodError::Closed,
        other => HardwoodError::DurabilityUnknown(other.to_string()),
    }
}

/// Invokes a waiter callback inside `catch_unwind` so a panicking callback can never terminate the
/// durability worker or wedge sibling waiters.
fn settle_waiter(waiter: Waiter, outcome: WaitOutcome) {
    let on_settled = waiter.on_settled.lock().unwrap_or_else(|e| e.into_inner()).take();
    if let Some(on_settled) = on_settled {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || on_settled(outcome)));
    }
}

fn fail_all_with(waiters: Vec<Waiter>, err: &HardwoodError) {
    for waiter in waiters {
        settle_waiter(waiter, Err(clone_refusal(err)));
    }
}

/// RAII guard guaranteeing that if `run_worker_loop` exits unexpectedly (e.g. via panic unwind),
/// `state.closed` is marked `true` and all queued waiters are settled with an unknown-outcome error.
struct WorkerExitGuard {
    shared: Arc<WorkerShared>,
    clean: bool,
}

impl Drop for WorkerExitGuard {
    fn drop(&mut self) {
        if self.clean {
            return;
        }
        let err = HardwoodError::DurabilityUnknown("durability worker exited unexpectedly".to_owned());
        let drained = {
            let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            if state.terminal_error.is_none() {
                state.terminal_error = Some(clone_refusal(&err));
            }
            let mut left = std::mem::take(&mut state.in_flight);
            left.append(&mut state.waiters);
            left
        };
        fail_all_with(drained, &err);
    }
}

fn run_worker_loop<B, F>(open: F, shared: Arc<WorkerShared>)
where
    B: DurabilityBackend,
    F: FnOnce() -> Result<B, HardwoodError>,
{
    let mut exit_guard = WorkerExitGuard { shared: Arc::clone(&shared), clean: false };

    let worker_store = match open() {
        Ok(store) => store,
        Err(err) => {
            let refusal = clone_refusal(&err);
            let drained = {
                let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                state.closed = true;
                state.terminal_error = Some(clone_refusal(&refusal));
                std::mem::take(&mut state.waiters)
            };
            fail_all_with(drained, &refusal);
            exit_guard.clean = true;
            return;
        }
    };

    loop {
        let (batch, is_closing) = {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            while state.waiters.is_empty() && !state.closing {
                state = shared.cv.wait(state).unwrap_or_else(|e| e.into_inner());
            }
            if state.waiters.is_empty() && state.closing {
                state.closed = true;
                break;
            }
            let batch = std::mem::take(&mut state.waiters);
            state.in_flight.clone_from(&batch);
            (batch, state.closing)
        };

        // 1. Fast-path check outside the mutex: settle anything already Durable or Lost.
        //    Cache one proven durable head for the batch so already-durable waiters report the
        //    latest durable sequence in their epoch without per-waiter `committed()` probes.
        let mut pre_proven_head: Option<Option<Seq>> = None;
        let mut pending: Vec<Waiter> = Vec::with_capacity(batch.len());
        for waiter in batch {
            match worker_store.durable(waiter.seq) {
                Ok(Durability::Durable) => {
                    let proven = *pre_proven_head.get_or_insert_with(|| {
                        let head = worker_store.committed().ok()?;
                        if head != Seq::NONE && matches!(worker_store.durable(head), Ok(Durability::Durable)) {
                            Some(head)
                        } else {
                            None
                        }
                    });
                    let durable_seq = durable_watermark_for(waiter.seq, proven);
                    settle_waiter(waiter, Ok(WaitDurableOutcome::Durable { durable_seq }));
                }
                Ok(Durability::Lost) => settle_waiter(waiter, Ok(WaitDurableOutcome::Lost)),
                Ok(Durability::NotYet) => pending.push(waiter),
                Err(err) => settle_waiter(waiter, Err(err)),
            }
        }

        if pending.is_empty() {
            if is_closing {
                let leftovers = {
                    let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    state.closed = true;
                    std::mem::take(&mut state.waiters)
                };
                fail_all_with(leftovers, &HardwoodError::Closed);
                break;
            }
            continue;
        }

        // 2. Choose ONE sync target bounded by the database's published `committed()` head so a
        //    bogus future/uncommitted `seq` can never force triple-fsyncs or stall valid waiters.
        //    - Within one epoch, syncing `target` covers every earlier sequence in that epoch.
        //    - Across epochs, syncing a newer-epoch `target` also syncs that epoch's epoch commit,
        //      settling every earlier-epoch waiter to `Durable` or `Lost`.
        //    - If all pending waiters are uncommitted (`seq > head`), reject them immediately with
        //      `DurabilityNotYet` (outcome unknown, zero wasted syncs).
        let head = worker_store.committed().unwrap_or(Seq::NONE);
        let target_opt = pending.iter().filter(|w| w.seq <= head).map(|w| w.seq).max();
        let (target, sync_target) = match target_opt {
            // If the highest pending waiter is from an earlier epoch than the database's published
            // `head`, syncing `head` (in the current epoch) is what commits the epoch boundary and
            // settles earlier-epoch waiters to `Durable` or `Lost`.
            Some(t) => (t, effective_sync_target(t, head)),
            None => {
                // Right after crash recovery before any write has begun the new session's pending
                // epoch, `head` is either `Seq::NONE` (all of epoch 1 wiped) or an earlier-epoch
                // commit whose epoch-start durability still reads `NotYet` until the new epoch's
                // commit is sealed and synced. Seal that recovery epoch once for `head` so wiped
                // pre-crash commits (`w.seq > head`, `w.seq.epoch() <= head.epoch() + 1`) settle
                // to `Lost`, while keeping live sessions 0-sync on uncommitted future `w.seq > head`.
                let first_pending = pending.iter().map(|w| w.seq).min().expect("pending non-empty");
                let needs_epoch_seal = head == Seq::NONE
                    || (first_pending.epoch() <= head.epoch().saturating_add(1)
                        && matches!(worker_store.durable(Seq::new(head.epoch(), 1)), Ok(Durability::NotYet)));
                if !needs_epoch_seal {
                    for waiter in pending {
                        let seq = waiter.seq;
                        settle_waiter(waiter, Err(HardwoodError::DurabilityNotYet { seq }));
                    }
                    if is_closing {
                        let leftovers = {
                            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                            state.closed = true;
                            std::mem::take(&mut state.waiters)
                        };
                        fail_all_with(leftovers, &HardwoodError::Closed);
                        break;
                    }
                    continue;
                }
                (first_pending, first_pending)
            }
        };

        shared.sync_count.fetch_add(1, Ordering::Release);
        let sync_res = worker_store.wait_durable(sync_target);

        match sync_res {
            Ok(target_outcome) => {
                let post_head = worker_store.committed().unwrap_or(head);
                // Probe `post_head` once per sync round so every settled waiter in `post_head`'s
                // epoch receives the highest proven durable sequence swept by this fsync.
                let proven_head =
                    if post_head != Seq::NONE && matches!(worker_store.durable(post_head), Ok(Durability::Durable)) {
                        Some(post_head)
                    } else if head != Seq::NONE
                        && head != post_head
                        && matches!(worker_store.durable(head), Ok(Durability::Durable))
                    {
                        Some(head)
                    } else if matches!(target_outcome, Durability::Durable) {
                        Some(sync_target)
                    } else {
                        None
                    };
                let mut requeue: Vec<Waiter> = Vec::new();
                for waiter in pending {
                    if waiter.seq == sync_target {
                        match target_outcome {
                            Durability::Durable => {
                                let durable_seq = durable_watermark_for(waiter.seq, proven_head);
                                settle_waiter(waiter, Ok(WaitDurableOutcome::Durable { durable_seq }));
                                continue;
                            }
                            Durability::Lost => {
                                settle_waiter(waiter, Ok(WaitDurableOutcome::Lost));
                                continue;
                            }
                            Durability::NotYet => {}
                        }
                    }
                    match worker_store.durable(waiter.seq) {
                        Ok(Durability::Durable) => {
                            let durable_seq = durable_watermark_for(waiter.seq, proven_head);
                            settle_waiter(waiter, Ok(WaitDurableOutcome::Durable { durable_seq }));
                        }
                        Ok(Durability::Lost) => settle_waiter(waiter, Ok(WaitDurableOutcome::Lost)),
                        Ok(Durability::NotYet) => {
                            if is_closing {
                                settle_waiter(waiter, Err(HardwoodError::Closed));
                            } else if waiter.seq == target || waiter.seq > post_head {
                                // Either `target` failed to settle or `waiter.seq` is still an
                                // uncommitted future sequence: report outcome unknown without spinning.
                                let seq = waiter.seq;
                                settle_waiter(waiter, Err(HardwoodError::DurabilityNotYet { seq }));
                            } else {
                                requeue.push(waiter);
                            }
                        }
                        Err(err) => settle_waiter(waiter, Err(err)),
                    }
                }

                // Snapshot newly arrived waiters (O(1) swap under mutex) and settle any already
                // covered by the sync we just completed without needing a second sync!
                let arrived = {
                    let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    let arrived = std::mem::take(&mut state.waiters);
                    state.in_flight.extend_from_slice(&arrived);
                    arrived
                };
                for waiter in arrived {
                    match worker_store.durable(waiter.seq) {
                        Ok(Durability::Durable) => {
                            let durable_seq = durable_watermark_for(waiter.seq, proven_head);
                            settle_waiter(waiter, Ok(WaitDurableOutcome::Durable { durable_seq }));
                        }
                        Ok(Durability::Lost) => settle_waiter(waiter, Ok(WaitDurableOutcome::Lost)),
                        Ok(Durability::NotYet) => {
                            if is_closing {
                                settle_waiter(waiter, Err(HardwoodError::Closed));
                            } else {
                                requeue.push(waiter);
                            }
                        }
                        Err(err) => settle_waiter(waiter, Err(err)),
                    }
                }

                if is_closing {
                    let tail = {
                        let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.closed = true;
                        std::mem::take(&mut state.waiters)
                    };
                    fail_all_with(tail, &HardwoodError::Closed);
                    break;
                }

                if !requeue.is_empty() {
                    let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.closed {
                        let tail = std::mem::take(&mut state.waiters);
                        drop(state);
                        fail_all_with(requeue, &HardwoodError::Closed);
                        fail_all_with(tail, &HardwoodError::Closed);
                        break;
                    }
                    requeue.extend(std::mem::take(&mut state.waiters));
                    state.waiters = requeue;
                }
            }
            Err(err) => {
                // Sync refused (e.g. `Poisoned` / device I/O failure): settle anything already
                // proven `Durable`/`Lost`, and fail everything else with the refusal error — NEVER
                // report a refusal as `WaitDurableOutcome::Lost`.
                for waiter in pending {
                    match worker_store.durable(waiter.seq) {
                        Ok(Durability::Durable) => {
                            let durable_seq = waiter.seq;
                            settle_waiter(waiter, Ok(WaitDurableOutcome::Durable { durable_seq }));
                        }
                        Ok(Durability::Lost) => settle_waiter(waiter, Ok(WaitDurableOutcome::Lost)),
                        _ => settle_waiter(waiter, Err(clone_refusal(&err))),
                    }
                }
                if is_closing {
                    let leftovers = {
                        let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                        state.closed = true;
                        std::mem::take(&mut state.waiters)
                    };
                    fail_all_with(leftovers, &HardwoodError::Closed);
                    break;
                }
            }
        }
    }

    exit_guard.clean = true;
    // `worker_store` drops cleanly here BEFORE `shutdown()` returns.
}

pub(crate) fn effective_sync_target(target: Seq, head: Seq) -> Seq {
    if target.epoch() < head.epoch() { Seq::new(head.epoch(), 1) } else { target }
}

#[cfg(all(test, not(any(loom, shuttle))))]
mod tests {
    use super::*;
    use crate::{HardwoodKvStore, HardwoodStore};

    #[test]
    fn durable_watermark_for_and_fast_path_watermark_and_sync_count() {
        let e1_s2 = Seq::new(1, 2);
        let e1_s5 = Seq::new(1, 5);
        let e2_s9 = Seq::new(2, 9);

        // `durable_watermark_for`: Seq::NONE, same epoch >= asked, same epoch < asked, cross-epoch, None.
        assert_eq!(durable_watermark_for(Seq::NONE, Some(e1_s5)), Seq::NONE);
        assert_eq!(durable_watermark_for(e1_s2, Some(e1_s5)), e1_s5);
        assert_eq!(durable_watermark_for(e1_s2, Some(e1_s2)), e1_s2);
        assert_eq!(durable_watermark_for(e1_s5, Some(e1_s2)), e1_s5);
        assert_eq!(durable_watermark_for(e1_s2, Some(e2_s9)), e1_s2);
        assert_eq!(durable_watermark_for(e1_s2, None), e1_s2);

        // `effective_sync_target`: earlier-epoch waiter syncs current-epoch epoch-begin `Seq(head.epoch(), 1)`
        // (matching `hardwood` `Hold::answered_by`, apackdev/hardwood#370); same-epoch (or newer) waiter syncs `target`.
        assert_eq!(effective_sync_target(e1_s2, e2_s9), Seq::new(2, 1));
        assert_eq!(effective_sync_target(e1_s2, e1_s5), e1_s2);
        assert_eq!(effective_sync_target(e1_s5, e1_s5), e1_s5);
        assert_eq!(effective_sync_target(e2_s9, e1_s5), e2_s9);

        // `fast_path_watermark` + `HardwoodStore::durability_worker_sync_count` + `wait_durable_async`.
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        assert_eq!(store.durability_worker_sync_count(), 0);
        assert_eq!(fast_path_watermark(&store, Seq::NONE), Seq::NONE);

        let s1 = store.write(|tx| tx.put(b"t", b"k1", b"v1").map_err(HardwoodError::from)).unwrap().1.seq;
        let s2 = store.write(|tx| tx.put(b"t", b"k2", b"v2").map_err(HardwoodError::from)).unwrap().1.seq;

        let wait = |seq: Seq| {
            let (tx, rx) = std::sync::mpsc::channel();
            store.wait_durable_async(
                seq,
                Box::new(move |res| {
                    let _ = tx.send(res);
                }),
            );
            rx.recv().unwrap().unwrap()
        };
        assert_eq!(wait(Seq::NONE), WaitDurableOutcome::Durable { durable_seq: Seq::NONE });
        assert_eq!(store.durability_worker_sync_count(), 0);

        let r1 = wait(s1);
        assert_eq!(r1, WaitDurableOutcome::Durable { durable_seq: s2 });
        assert_eq!(store.durability_worker_sync_count(), 1);
        // Fast path when head > asked and head is durable returns head (`s2`), and when asked == head returns `s2`.
        assert_eq!(fast_path_watermark(&store, s1), s2);
        assert_eq!(fast_path_watermark(&store, s2), s2);

        let s3 = store.write(|tx| tx.put(b"t", b"k3", b"v3").map_err(HardwoodError::from)).unwrap().1.seq;
        let r3 = wait(s3);
        assert_eq!(r3, WaitDurableOutcome::Durable { durable_seq: s3 });
        assert_eq!(store.durability_worker_sync_count(), 2);
        store.close();

        // `HardwoodKvStore::durability_worker_sync_count` increments 0 -> 1 -> 2.
        use elmdb_storage::{KvMut, KvStore, KvWrite};

        let dir2 = tempfile::tempdir().unwrap();
        let kv = HardwoodKvStore::open(dir2.path(), false).unwrap();
        assert_eq!(kv.durability_worker_sync_count(), 0);
        for expected in 1..=2u64 {
            let mut w = kv.begin_write().unwrap();
            let db = w.open_subdb("t", elmdb_storage::DbFlags::DEFAULT).unwrap();
            w.put(db, &expected.to_le_bytes(), b"v").unwrap();
            let rec = w.commit().unwrap();
            let seq = crate::u64_to_seq(rec.txnid);
            let (tx, rx) = std::sync::mpsc::channel();
            kv.wait_durable_async(
                seq,
                Box::new(move |res| {
                    let _ = tx.send(res);
                }),
            );
            assert!(matches!(rx.recv().unwrap().unwrap(), WaitDurableOutcome::Durable { .. }));
            assert_eq!(kv.durability_worker_sync_count(), expected);
        }
        kv.close();
    }

    #[test]
    fn isolated_earlier_epoch_waiter_syncs_current_epoch_head() {
        use std::sync::{Arc as StdArc, Mutex as StdMutex};

        struct CrossEpochMock {
            committed: StdMutex<Seq>,
            status: StdMutex<std::collections::BTreeMap<Seq, Durability>>,
            mark_lost_on_sync: StdMutex<Vec<Seq>>,
            advance_unsynced_on_sync: StdMutex<Option<Seq>>,
            keep_head_not_yet_on_sync: StdMutex<bool>,
            synced_targets: StdMutex<Vec<Seq>>,
        }

        impl DurabilityBackend for StdArc<CrossEpochMock> {
            fn committed(&self) -> Result<Seq, HardwoodError> {
                Ok(*self.committed.lock().unwrap())
            }

            fn durable(&self, seq: Seq) -> Result<Durability, HardwoodError> {
                if seq == Seq::NONE {
                    return Ok(Durability::Durable);
                }
                Ok(self.status.lock().unwrap().get(&seq).copied().unwrap_or(Durability::NotYet))
            }

            fn wait_durable(&self, target: Seq) -> Result<Durability, HardwoodError> {
                self.synced_targets.lock().unwrap().push(target);
                let head = *self.committed.lock().unwrap();
                // Reproduces hardwood#370: calling wait_durable(old_epoch) when a newer epoch has
                // begun unsynced does not sync the epoch boundary and leaves the old commit NotYet.
                if target.epoch() < head.epoch() {
                    return Ok(Durability::NotYet);
                }
                let lost_list = std::mem::take(&mut *self.mark_lost_on_sync.lock().unwrap());
                let keep_head_not_yet = *self.keep_head_not_yet_on_sync.lock().unwrap();
                let mut map = self.status.lock().unwrap();
                for s in lost_list {
                    map.insert(s, Durability::Lost);
                }
                for (&s, d) in map.iter_mut() {
                    if *d == Durability::NotYet && s <= target && (!keep_head_not_yet || s < target) {
                        *d = Durability::Durable;
                    }
                }
                if let Some(next_head) = self.advance_unsynced_on_sync.lock().unwrap().take() {
                    *self.committed.lock().unwrap() = next_head;
                    map.entry(next_head).or_insert(Durability::NotYet);
                }
                if keep_head_not_yet {
                    return Ok(Durability::Durable);
                }
                Ok(map.get(&target).copied().unwrap_or(Durability::NotYet))
            }
        }

        let e1_lost_on_sync = Seq::new(1, 1);
        let e1_kept = Seq::new(1, 2);
        let e2_head = Seq::new(2, 1);
        let e2_s2 = Seq::new(2, 2);
        let e2_s3 = Seq::new(2, 3);
        let mut status = std::collections::BTreeMap::new();
        status.insert(e1_lost_on_sync, Durability::NotYet);
        status.insert(e1_kept, Durability::NotYet);
        status.insert(e2_head, Durability::NotYet);

        let mock = StdArc::new(CrossEpochMock {
            committed: StdMutex::new(e2_head),
            status: StdMutex::new(status),
            mark_lost_on_sync: StdMutex::new(vec![e1_lost_on_sync]),
            advance_unsynced_on_sync: StdMutex::new(None),
            keep_head_not_yet_on_sync: StdMutex::new(false),
            synced_targets: StdMutex::new(Vec::new()),
        });
        let mock_for_worker = StdArc::clone(&mock);
        let sync_count = StdArc::new(elmdb_storage::locks::sync::AtomicU64::new(0));
        let mut worker =
            DurabilityWorker::spawn_with_backend(move || Ok(mock_for_worker), StdArc::clone(&sync_count)).unwrap();

        // 1a. Enqueue `e1_lost_on_sync` ALONE so the single-waiter batch deterministically syncs
        //     `e2_head` (not `e1_lost_on_sync`), gets `target_outcome == Durable`, and settles
        //     `e1_lost_on_sync` as `Lost` (kills `waiter.seq == sync_target` -> `!=` without any race!).
        let (h_lost, cb_lost) = DurabilityWaitHandle::pair();
        worker.try_enqueue(e1_lost_on_sync, cb_lost).map_err(|(_, e)| e).unwrap();
        assert_eq!(h_lost.wait().unwrap(), WaitDurableOutcome::Lost);
        assert_eq!(*mock.synced_targets.lock().unwrap(), vec![e2_head]);

        // 1b. Now `e1_kept` was covered by that sync and settles with its epoch-scoped watermark.
        let (h_kept, cb_kept) = DurabilityWaitHandle::pair();
        worker.try_enqueue(e1_kept, cb_kept).map_err(|(_, e)| e).unwrap();
        assert_eq!(h_kept.wait().unwrap(), WaitDurableOutcome::Durable { durable_seq: e1_kept });

        // 2. Same-epoch waiter `target < head` syncs `target` directly (not `head`), killing
        //    `target.epoch() < head.epoch()` -> `<=`, and exercises the fallback `proven_head`
        //    branch (`target_outcome == Durable && sync_target != Seq::NONE`) when `post_head` and
        //    `head` are still NotYet!
        {
            let mut st = mock.status.lock().unwrap();
            st.insert(e2_s2, Durability::NotYet);
            st.insert(e2_s3, Durability::NotYet);
        }
        *mock.committed.lock().unwrap() = e2_s3;
        let e2_s4 = Seq::new(2, 4);
        *mock.advance_unsynced_on_sync.lock().unwrap() = Some(e2_s4);
        *mock.keep_head_not_yet_on_sync.lock().unwrap() = true;
        mock.synced_targets.lock().unwrap().clear();

        // Queue both waits in one batch. The second sequence becomes the committed head
        // during the first sync, so it needs a second sync instead of a future-sequence error.
        let (h_same, cb_same) = DurabilityWaitHandle::pair();
        let (h_next, cb_next) = DurabilityWaitHandle::pair();
        {
            let mut state = worker.shared.state.lock().unwrap();
            state.waiters.push(Waiter::new(e2_s2, cb_same));
            state.waiters.push(Waiter::new(e2_s4, cb_next));
            worker.shared.cv.notify_one();
        }
        assert_eq!(h_same.wait().unwrap(), WaitDurableOutcome::Durable { durable_seq: e2_s2 });
        assert_eq!(h_next.wait().unwrap(), WaitDurableOutcome::Durable { durable_seq: e2_s4 });
        assert_eq!(*mock.synced_targets.lock().unwrap(), vec![e2_s2, e2_s4]);

        worker.shutdown();
    }

    #[test]
    fn a_worker_asks_for_help_until_it_has_synced_a_commit_made_after_it_opened() {
        let dir = tempfile::tempdir().unwrap();
        let owner = HardwoodStore::open(dir.path()).unwrap();
        let commit = || owner.write(|tx| tx.put(b"t", b"k", b"v").map_err(HardwoodError::from)).unwrap().1.seq;
        let before = commit();
        let store = HardwoodStore::open_existing_with_test_no_sync(dir.path(), false).unwrap();
        let asked = std::cell::RefCell::new(Vec::new());
        let ask_owner = |seq| asked.borrow_mut().push(seq);
        let worker = WorkerStore { opened_at: before, store, syncs_alone: Cell::new(false), ask_owner };
        let sync = |seq| assert_eq!(worker.wait_durable(seq).unwrap(), Durability::Durable);
        sync(before);
        let [first, second] = [commit(), commit()];
        sync(first);
        sync(second);
        assert_eq!(*asked.borrow(), [before, first]);
    }

    /// Answers with what it is given
    struct Scripted<F>(F);

    impl<F: Fn() -> Result<Durability, HardwoodError>> DurabilityBackend for Scripted<F> {
        fn committed(&self) -> Result<Seq, HardwoodError> {
            Ok(Seq::new(1, 1))
        }

        fn durable(&self, _seq: Seq) -> Result<Durability, HardwoodError> {
            (self.0)()
        }

        fn wait_durable(&self, _target: Seq) -> Result<Durability, HardwoodError> {
            (self.0)()
        }
    }

    #[test]
    fn a_dropped_worker_has_let_go_of_the_database() {
        let database = Arc::new(());
        let opened = Arc::clone(&database);
        let backend = Scripted(move || {
            let _open = &opened;
            Ok(Durability::Durable)
        });
        let worker = DurabilityWorker::spawn_with_backend(move || Ok(backend), Arc::new(AtomicU64::new(0))).unwrap();
        let (wait, on_settled) = DurabilityWaitHandle::pair();
        assert!(worker.try_enqueue(Seq::new(1, 1), on_settled).is_ok());
        wait.wait().unwrap();
        assert_eq!(Arc::strong_count(&database), 2);
        drop(worker);
        assert_eq!(Arc::strong_count(&database), 1);
    }

    #[test]
    fn a_worker_that_panics_answers_the_waits_it_has_and_takes_no_more() {
        use std::sync::mpsc::channel;

        let (begin, began) = channel();
        let (go_on, may_go_on) = channel::<()>();
        let backend = Scripted(move || {
            begin.send(()).unwrap();
            may_go_on.recv().unwrap();
            // Without the message that `panic!` prints
            std::panic::resume_unwind(Box::new("a panic of the store"))
        });
        let worker = DurabilityWorker::spawn_with_backend(move || Ok(backend), Arc::new(AtomicU64::new(0))).unwrap();
        let enqueue = || {
            let (tx, rx) = channel();
            let refused = worker.try_enqueue(Seq::new(1, 1), Box::new(move |answer| tx.send(answer).unwrap())).err();
            (rx, refused.map(|(_, error)| error))
        };
        let (in_flight, _) = enqueue();
        began.recv().unwrap();
        let (queued, _) = enqueue();
        go_on.send(()).unwrap();
        for answer in [in_flight, queued] {
            let answer = answer.recv_timeout(std::time::Duration::from_secs(20)).unwrap();
            assert!(matches!(answer, Err(HardwoodError::DurabilityUnknown(_))), "{answer:?}");
        }
        assert!(matches!(enqueue().1, Some(HardwoodError::DurabilityUnknown(_))));
    }
}

#[cfg(all(test, shuttle))]
#[path = "durability_model.rs"]
mod model;
