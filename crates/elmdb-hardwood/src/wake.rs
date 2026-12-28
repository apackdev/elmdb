//! Cross-process change awareness and cancellable wake pump (`api-decisions.md` §15).
//!
//! Powers `admin.changedElsewhere()` and `admin.onFoundElsewhere(listener)` (even when zero live
//! watches are registered):
//! - Ignores commits made by this handle itself (including advancing `last_observed` directly on
//!   uncontested local commits so long-lived handles never evict local commit IDs into false positives).
//! - Ignores purely maintenance commits (`Ranges::maintains() == true`) and hardwood's internal
//!   epoch-begin bookkeeping commits (`\0epochs`-only with empty catalog ranges).
//! - Uses a concurrency-safe `prev == last_observed` CAS and `in_flight_local` deferral so concurrent
//!   `poll()` / wake-thread scans and aborted local writes never rewind `last_observed`, duplicate
//!   notifications, or swallow concurrent external commits.
//! - Stops cleanly and immediately on `close()` / `Drop` without leaking threads or hanging on
//!   `hardwood`'s currently non-cancellable `Db::wait_for_commit` (`docs/architecture/seam.md` §4.1 Ask 2).

use std::collections::{HashSet, VecDeque};
use std::ops::Bound;
use std::path::PathBuf;
use std::thread::JoinHandle;
use std::time::Duration;

use elmdb_storage::locks::sync::{Arc, Condvar, Mutex};
use hardwood::{Ranges, Seq};

use crate::error::HardwoodError;
use crate::journal::{After, LastReading};
use crate::store::HardwoodStore;

/// Maximum local commits remembered for out-of-order self-write filtering (pruned whenever
/// `last_observed` advances, and avoided completely when uncontested local writes advance
/// `last_observed` directly).
const MAX_TRACKED_LOCAL_COMMITS: usize = 4096;

/// Bounded timeout passed to hardwood's native `Db::wait_for_commit(after, within)` so external
/// commits wake immediately while `close()` joins promptly without blocking indefinitely.
const DEFAULT_WAKE_WAIT_TIMEOUT: Duration = Duration::from_millis(25);

/// The longest the wake thread waits before it tries again after failures in a row. Each wait is twice the last.
const MAX_WAKE_RETRY: Duration = Duration::from_secs(1);

/// How long to wait before the try after one that failed `waited` after the last.
fn next_retry(waited: Duration) -> Duration {
    MAX_WAKE_RETRY.min(waited * 2)
}

/// Hardwood's internal kernel epoch-tracking tree name (`crates/kernel/src/tree.rs`, `EPOCHS`).
const HARDWOOD_EPOCHS_TREE: &[u8] = b"\0epochs";

type StartupSignal = Arc<(Mutex<Option<Result<(), HardwoodError>>>, Condvar)>;

/// Listener invoked on an external data change or a gap in retained history.
pub type ExternalChangeListener = std::sync::Arc<dyn Fn(Seq) + Send + Sync + 'static>;

/// Result of polling for external commits since the handle's last observed sequence.
#[derive(Debug)]
pub struct ExternalPollOutcome {
    /// True for a non-local data commit or when lost history leaves that possibility open.
    pub found_elsewhere: bool,
    /// Newest committed sequence observed across the database.
    pub head_seq: Seq,
    /// Journal change ranges between the previous observed sequence and `head_seq`, or `None` if
    /// the previous sequence fell behind `hardwood`'s retained journal or a recovery lost it.
    pub changes: Option<Vec<(Seq, Ranges)>>,
}

/// What a handle's background work last failed with, and has not succeeded at since. That work goes on trying, and no
/// commit is lost by it, so no call of its own answers with these.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackgroundFailures {
    /// Taking a checkpoint. Until one is taken the journal keeps every segment and grows.
    pub checkpoint: Option<String>,
    /// Pruning the change feed. Until it is pruned it keeps rows that nobody can ask for.
    pub feed_prune: Option<String>,
    /// Watching for other processes' commits. Until it works listeners hear of none, and a poll still finds them.
    pub wake: Option<String>,
}

/// Returns `true` if a catalog range touches only a single `0x00`-prefixed hardwood kernel tree
/// (e.g. `Done::Create { tree: b"\0epochs" }` on the first epoch transition).
fn is_kernel_catalog_range((lo, hi): &(Bound<Vec<u8>>, Bound<Vec<u8>>)) -> bool {
    matches!(
        (lo, hi),
        (Bound::Included(a), Bound::Included(b)) if a == b && a.first() == Some(&0)
    )
}

/// Returns `true` for commits that carry no user data changes (maintenance-only commits or
/// hardwood's internal epoch-begin `Done::Create(\0epochs)` / `Done::Ended` bookkeeping commits).
fn is_ignored_commit_ranges(ranges: &Ranges) -> bool {
    if ranges.maintains() {
        return true;
    }
    let only_kernel_catalog = ranges.of_catalog().iter().all(is_kernel_catalog_range);
    let only_epochs_trees = ranges.of_trees().all(|(tree, _)| tree == HARDWOOD_EPOCHS_TREE);
    only_kernel_catalog && only_epochs_trees
}

enum AdvanceOutcome {
    /// State was concurrently advanced by another poller; caller should retry or skip.
    StalePrev,
    /// An in-flight local write overlaps `(prev, head_seq]`; defer until it settles.
    DeferredInFlight,
    /// Advanced `last_observed` cleanly.
    Advanced { found_elsewhere: bool, listeners: Vec<ExternalChangeListener> },
}

struct WakeState {
    last_observed: Seq,
    /// The head's epoch when this handle opened. A session begins its own epoch with its first write, so what the
    /// head says then may be of the session before.
    epoch_at_open: u32,
    /// The newest epoch this session is known to have written in, or 0 before anything shows one.
    session_epoch: u32,
    /// This handle's newest commits with none of another's among them: the commit before them, and the last of them.
    /// There is none before if this handle began the epoch, since that puts all that came before on the disk.
    own_commits: Option<(Seq, Seq)>,
    /// Sequence of an in-flight local write on this handle (set inside the write closure under the
    /// writer lock right before commit, cleared BEFORE releasing the writer lock on abort, and
    /// moved into `local_set` on commit) so neither false positives nor swallowed external commits
    /// can happen.
    in_flight_local: Option<Seq>,
    local_set: HashSet<Seq>,
    local_order: VecDeque<Seq>,
    pending_changed_elsewhere: Option<Seq>,
    next_listener_id: u64,
    listeners: Vec<(u64, ExternalChangeListener)>,
    closing: bool,
    worker_dead: bool,
}

impl WakeState {
    fn new(initial_head: Seq) -> Self {
        Self {
            last_observed: initial_head,
            epoch_at_open: initial_head.epoch(),
            session_epoch: 0,
            own_commits: None,
            in_flight_local: None,
            local_set: HashSet::new(),
            local_order: VecDeque::new(),
            pending_changed_elsewhere: None,
            next_listener_id: 1,
            listeners: Vec::new(),
            closing: false,
            worker_dead: false,
        }
    }

    fn record_local(&mut self, seq: Seq) {
        if self.local_set.insert(seq) {
            self.local_order.push_back(seq);
            while self.local_order.len() > MAX_TRACKED_LOCAL_COMMITS {
                if let Some(evicted) = self.local_order.pop_front() {
                    self.local_set.remove(&evicted);
                }
            }
        }
    }

    fn prune_local_through(&mut self, cutoff: Seq) {
        while let Some(&front) = self.local_order.front() {
            if front <= cutoff {
                self.local_order.pop_front();
                self.local_set.remove(&front);
            } else {
                break;
            }
        }
    }

    fn classify_and_advance(
        &mut self,
        expected_prev: Seq,
        head_seq: Seq,
        changes: Option<&[(Seq, Ranges)]>,
    ) -> AdvanceOutcome {
        // CAS guard against concurrent `poll()` vs wake-thread scans: never rewind `last_observed`
        // or re-classify commits already processed by another poller.
        if self.last_observed != expected_prev {
            return AdvanceOutcome::StalePrev;
        }
        if head_seq == self.last_observed {
            return AdvanceOutcome::Advanced { found_elsewhere: false, listeners: Vec::new() };
        }
        // Defer advancing past ANY range overlapping an in-flight local write so we never falsely
        // report our own commit AND never advance past an aborted-slot external commit.
        if let Some(in_flight) = self.in_flight_local
            && in_flight > self.last_observed
            && in_flight <= head_seq
        {
            return AdvanceOutcome::DeferredInFlight;
        }
        let external = match changes {
            // mutant-skip: replace > with >= in WakeState::classify_and_advance
            // A head equal to the last observed one was answered above.
            Some(list) if head_seq > self.last_observed => list.iter().any(|(seq, ranges)| {
                *seq > self.last_observed && !is_ignored_commit_ranges(ranges) && !self.local_set.contains(seq)
            }),
            // A known local tip says nothing about the gap before it. Uncontested
            // local commits already advanced last_observed in LocalCommitGuard.
            _ => true,
        };
        self.last_observed = head_seq;
        self.prune_local_through(head_seq);
        if external {
            self.pending_changed_elsewhere = Some(head_seq);
            let cbs = self.listeners.iter().map(|(_, cb)| std::sync::Arc::clone(cb)).collect();
            AdvanceOutcome::Advanced { found_elsewhere: true, listeners: cbs }
        } else {
            AdvanceOutcome::Advanced { found_elsewhere: false, listeners: Vec::new() }
        }
    }
}

pub(crate) struct WakeShared {
    state: Mutex<WakeState>,
    cv: Condvar,
    /// Lives here because the owner, its actor and the wake thread all ask what the same commits changed.
    pub(crate) journal: Arc<LastReading>,
    failures: Mutex<BackgroundFailures>,
}

impl WakeShared {
    pub(crate) fn background_failures(&self) -> BackgroundFailures {
        self.failures.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn note_checkpoint(&self, failed: Option<HardwoodError>) {
        self.failures.lock().unwrap_or_else(|e| e.into_inner()).checkpoint = failed.map(|err| err.to_string());
    }

    pub(crate) fn note_feed_prune<T>(&self, pruned: &Result<T, HardwoodError>) {
        self.failures.lock().unwrap_or_else(|e| e.into_inner()).feed_prune =
            pruned.as_ref().err().map(ToString::to_string);
    }

    fn note_wake(&self, failed: Option<&HardwoodError>) {
        self.failures.lock().unwrap_or_else(|e| e.into_inner()).wake = failed.map(ToString::to_string);
    }

    /// What the commits after `prev` changed. The answer is that they are lost if a recovery took back any commit this
    /// handle has seen, which may be one of its own after `prev`.
    fn changes_since(&self, store: &HardwoodStore, prev: Seq) -> Result<After<Vec<(Seq, Ranges)>>, HardwoodError> {
        let newest_local = self.state.lock().unwrap_or_else(|e| e.into_inner()).local_order.back().copied();
        let db = store.journal_db()?;
        if let Some(local) = newest_local
            && local > prev
            && !self.journal.holds(db, local)?
        {
            return Ok(After::Lost);
        }
        self.journal.changes(db, prev)
    }

    /// Refresh outside the tracker lock. A failed refresh leaves the event available,
    /// and a later observation cannot be acknowledged by an older refresh.
    pub(crate) fn acknowledge_with<E>(&self, refresh: impl FnOnce() -> Result<(), E>) -> Result<bool, E> {
        let observed = self.state.lock().unwrap_or_else(|e| e.into_inner()).pending_changed_elsewhere;
        let Some(observed) = observed else { return Ok(false) };
        refresh()?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(current) = state.pending_changed_elsewhere else {
            // Another poll completed the refresh first.
            return Ok(false);
        };
        if current == observed {
            state.pending_changed_elsewhere = None;
        }
        Ok(true)
    }

    /// Whether `seq` is of the epoch the session now writes in, with `head` the newest commit.
    ///
    /// Hardwood answers for such a commit from shared memory. For one of an earlier epoch it takes the writer lock,
    /// which a write in any process may hold for as long as it runs. When nothing yet shows which epoch is the
    /// session's, the answer is no.
    pub(crate) fn is_of_session_epoch(&self, seq: Seq, head: Seq) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if head.epoch() > state.epoch_at_open {
            state.session_epoch = state.session_epoch.max(head.epoch());
        }
        seq.epoch() == head.epoch() && seq.epoch() == state.session_epoch
    }

    /// This handle's newest commits with none of another's among them: the commit before them, [`Seq::NONE`] if this
    /// handle began the epoch with them, and the last of them.
    pub(crate) fn own_commits(&self) -> Option<(Seq, Seq)> {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).own_commits
    }

    /// This handle made the database, up to `head`.
    pub(crate) fn note_made(&self, head: Seq) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).own_commits = Some((Seq::NONE, head));
    }

    pub(crate) fn unsubscribe(&self, id: u64) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let before = state.listeners.len();
        state.listeners.retain(|(existing, _)| *existing != id);
        state.listeners.len() != before
    }
}

/// RAII guard bracketing a local write so the wake pump never misclassifies an in-flight local
/// commit AND never swallows an external commit on abort.
pub(crate) struct LocalCommitGuard {
    shared: Arc<WakeShared>,
    head: Seq,
    committed: bool,
}

impl LocalCommitGuard {
    /// `head` is the newest commit just before the write takes the writer lock.
    pub(crate) fn new(shared: Arc<WakeShared>, head: Seq) -> Self {
        Self { shared, head, committed: false }
    }

    /// Under the writer lock: the write commits as `seq`, if it does.
    pub(crate) fn mark_in_flight(&self, seq: Seq) {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        state.in_flight_local = Some(seq);
        if self.head.epoch() < seq.epoch() && seq.place() == 2 {
            // The write has begun the epoch, with a commit that stays whatever becomes of the write.
            state.own_commits = Some((Seq::NONE, Seq::new(seq.epoch(), 1)));
        }
    }

    /// Clears `in_flight_local` immediately while `Lock::Writer` is still held on an aborted write.
    pub(crate) fn clear_in_flight(&self) {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        state.in_flight_local = None;
        self.shared.cv.notify_one();
    }

    /// Settles a committed local write: clears `in_flight_local`, advances `last_observed`
    /// directly when uncontested (`last_observed == reads_from`) to prevent `local_set` eviction on
    /// long-lived handles, and otherwise records `seq` in `local_set`.
    ///
    /// When an upgraded lazy `Unit` rolls back its savepoint (or writes 0 mutations),
    /// `Unit::commit()` publishes no commit and returns `seq == reads_from`; in that case we must
    /// clear `in_flight_local` without marking `reads_from` as local (since `reads_from` may have
    /// been authored by an external writer).
    pub(crate) fn commit(mut self, reads_from: Seq, seq: Seq) {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        state.in_flight_local = None;
        if seq > reads_from {
            state.session_epoch = state.session_epoch.max(seq.epoch());
            let before = state.own_commits.filter(|(_, last)| *last == reads_from).map_or(reads_from, |own| own.0);
            state.own_commits = Some((before, seq));
            if state.last_observed == reads_from {
                state.last_observed = seq;
                state.prune_local_through(seq);
            } else {
                state.record_local(seq);
            }
        }
        self.committed = true;
        self.shared.cv.notify_one();
    }
}

impl Drop for LocalCommitGuard {
    fn drop(&mut self) {
        if !self.committed {
            let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.in_flight_local = None;
            self.shared.cv.notify_one();
        }
    }
}

/// Per-store cross-process change tracker with an optional lazily-spawned cancellable wake thread.
pub(crate) struct ExternalChangePump {
    shared: Arc<WakeShared>,
    thread: Option<JoinHandle<()>>,
}

impl ExternalChangePump {
    pub(crate) fn new(initial_head: Seq, journal: Arc<LastReading>) -> Self {
        Self {
            shared: Arc::new(WakeShared {
                state: Mutex::new(WakeState::new(initial_head)),
                cv: Condvar::new(),
                journal,
                failures: Mutex::default(),
            }),
            thread: None,
        }
    }

    /// Clones the shared wake state handle so callers can guard commits or poll without holding a
    /// `RefCell` borrow across `Db::write` or listener callbacks.
    pub(crate) fn shared_handle(&self) -> Arc<WakeShared> {
        Arc::clone(&self.shared)
    }

    /// Subscribes an `onFoundElsewhere` listener, lazily spawning the cancellable wake thread (and
    /// verifying its `open_existing` startup handshake before registering the listener).
    pub(crate) fn subscribe(
        &mut self,
        dir: PathBuf,
        test_no_sync: bool,
        listener: ExternalChangeListener,
    ) -> Result<u64, HardwoodError> {
        {
            let state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closing {
                return Err(HardwoodError::Closed);
            }
            if state.worker_dead {
                // Clear dead handle so we can attempt a clean respawn below.
                drop(state);
                if let Some(old) = self.thread.take() {
                    let _ = old.join();
                }
                let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
                state.worker_dead = false;
            }
        }

        if self.thread.is_none() {
            let worker_shared = Arc::clone(&self.shared);
            let startup: StartupSignal = Arc::new((Mutex::new(None), Condvar::new()));
            let startup_worker = Arc::clone(&startup);
            let handle = std::thread::Builder::new().name("elmdb-hw-wake".to_owned()).spawn(move || {
                run_wake_loop(dir, test_no_sync, worker_shared, DEFAULT_WAKE_WAIT_TIMEOUT, startup_worker)
            })?;

            let (lock, cv) = &*startup;
            let mut res_slot = lock.lock().unwrap_or_else(|e| e.into_inner());
            while res_slot.is_none() {
                res_slot = cv.wait(res_slot).unwrap_or_else(|e| e.into_inner());
            }
            match res_slot.take().expect("signaled") {
                Ok(()) => {
                    self.thread = Some(handle);
                }
                Err(err) => {
                    let _ = handle.join();
                    return Err(err);
                }
            }
        }

        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closing {
            return Err(HardwoodError::Closed);
        }
        let id = state.next_listener_id;
        state.next_listener_id += 1;
        state.listeners.push((id, listener));
        self.shared.cv.notify_one();
        Ok(id)
    }

    /// Removes a previously registered `onFoundElsewhere` listener.
    pub(crate) fn unsubscribe(&self, id: u64) -> bool {
        let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let before = state.listeners.len();
        state.listeners.retain(|(existing, _)| *existing != id);
        state.listeners.len() != before
    }

    /// Stops the background wake thread cleanly and joins it before the primary store closes.
    pub(crate) fn shutdown(&mut self) {
        {
            let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closing = true;
            state.listeners.clear();
            self.shared.cv.notify_all();
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for ExternalChangePump {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// The actor returns the listener snapshot to the polling thread. User code
/// may itself need that actor for a read.
pub(crate) struct PendingPoll(pub(crate) ExternalPollOutcome, pub(crate) Vec<ExternalChangeListener>);

impl PendingPoll {
    pub(crate) fn deliver(self) -> ExternalPollOutcome {
        invoke_listeners(&self.1, self.0.head_seq);
        self.0
    }
}

pub(crate) fn poll_shared(shared: &Arc<WakeShared>, store: &HardwoodStore) -> Result<PendingPoll, HardwoodError> {
    const MAX_CAS_RETRIES: usize = 4;
    for _ in 0..MAX_CAS_RETRIES {
        let prev = {
            let state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.last_observed
        };
        let head_seq = store.committed()?;
        if head_seq == prev {
            return Ok(PendingPoll(
                ExternalPollOutcome { found_elsewhere: false, head_seq, changes: Some(Vec::new()) },
                Vec::new(),
            ));
        }
        let changes = shared.changes_since(store, prev)?;
        if matches!(changes, After::Trimmed) {
            store.record_trimmed_through(prev);
        }
        let changes = changes.known();
        let effective_head = match &changes {
            Some(list) => list.last().map_or(head_seq, |(last_seq, _)| head_seq.max(*last_seq)),
            None => store.committed()?.max(head_seq),
        };
        let outcome = {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.classify_and_advance(prev, effective_head, changes.as_deref())
        };
        match outcome {
            AdvanceOutcome::StalePrev => continue,
            AdvanceOutcome::DeferredInFlight => {
                return Ok(PendingPoll(
                    ExternalPollOutcome { found_elsewhere: false, head_seq: effective_head, changes },
                    Vec::new(),
                ));
            }
            AdvanceOutcome::Advanced { found_elsewhere, listeners } => {
                return Ok(PendingPoll(
                    ExternalPollOutcome { found_elsewhere, head_seq: effective_head, changes },
                    listeners,
                ));
            }
        }
    }
    let head_seq = store.committed()?;
    Ok(PendingPoll(ExternalPollOutcome { found_elsewhere: false, head_seq, changes: None }, Vec::new()))
}

fn invoke_listeners(listeners: &[ExternalChangeListener], head_seq: Seq) {
    for listener in listeners {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            listener(head_seq);
        }));
    }
}

struct WorkerDeathGuard(Arc<WakeShared>);

impl Drop for WorkerDeathGuard {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        state.worker_dead = true;
    }
}

struct StartupGuard {
    signal: StartupSignal,
    sent: bool,
}

impl StartupGuard {
    fn new(signal: StartupSignal) -> Self {
        Self { signal, sent: false }
    }

    fn finish(mut self, result: Result<(), HardwoodError>) {
        let (lock, cv) = &*self.signal;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = Some(result);
        cv.notify_one();
        self.sent = true;
    }
}

impl Drop for StartupGuard {
    fn drop(&mut self) {
        if !self.sent {
            let (lock, cv) = &*self.signal;
            *lock.lock().unwrap_or_else(|e| e.into_inner()) =
                Some(Err(HardwoodError::Io(std::io::Error::other("wake worker thread panicked during startup"))));
            cv.notify_one();
        }
    }
}

fn run_wake_loop(
    dir: PathBuf,
    test_no_sync: bool,
    shared: Arc<WakeShared>,
    poll_interval: Duration,
    startup: StartupSignal,
) {
    let startup_guard = StartupGuard::new(startup);
    let worker_store = match HardwoodStore::open_existing_with_test_no_sync(&dir, test_no_sync) {
        Ok(store) => {
            startup_guard.finish(Ok(()));
            store
        }
        Err(err) => {
            startup_guard.finish(Err(err));
            return;
        }
    };
    let _death_guard = WorkerDeathGuard(Arc::clone(&shared));
    let mut retry_after = poll_interval;

    loop {
        let (should_stop, has_listeners, prev) = {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closing {
                return;
            }
            if state.listeners.is_empty() {
                state = shared.cv.wait(state).unwrap_or_else(|e| e.into_inner());
                if state.closing {
                    return;
                }
            }
            (state.closing, !state.listeners.is_empty(), state.last_observed)
        };
        if should_stop {
            return;
        }
        if !has_listeners {
            continue;
        }
        // Native bounded `Db::wait_for_commit`: wakes immediately when another process commits
        // while still returning within `poll_interval` so `close()` joins promptly.
        let found = worker_store.wait_for_commit(prev, poll_interval).and_then(|head| match head {
            Some(head) if head != prev => Ok(Some((head, shared.changes_since(&worker_store, prev)?.known()))),
            _ => Ok(None),
        });
        shared.note_wake(found.as_ref().err());
        let (head_seq, changes) = match found {
            Ok(Some(found)) => {
                retry_after = poll_interval;
                found
            }
            Ok(None) => {
                retry_after = poll_interval;
                continue;
            }
            Err(_) => {
                let state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.closing {
                    return;
                }
                let _ = shared.cv.wait_timeout(state, retry_after);
                retry_after = next_retry(retry_after);
                continue;
            }
        };
        let effective_head = match &changes {
            Some(list) => list.last().map_or(head_seq, |(last_seq, _)| head_seq.max(*last_seq)),
            None => worker_store.committed().unwrap_or(head_seq).max(head_seq),
        };
        let listeners = {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closing {
                return;
            }
            match state.classify_and_advance(prev, effective_head, changes.as_deref()) {
                AdvanceOutcome::Advanced { listeners, .. } => listeners,
                AdvanceOutcome::StalePrev => continue,
                AdvanceOutcome::DeferredInFlight => {
                    let _ = shared.cv.wait_timeout(state, poll_interval);
                    continue;
                }
            }
        };
        invoke_listeners(&listeners, effective_head);
    }
}

#[cfg(all(test, not(loom)))]
mod local_commit_guard_tests {
    use super::*;

    #[test]
    fn trimmed_interval_ending_in_local_commit_is_reported_once() {
        let start = Seq::new(1, 1);
        let local = Seq::new(1, 3);
        let pump = ExternalChangePump::new(start, Arc::default());
        let shared = pump.shared_handle();
        LocalCommitGuard::new(Arc::clone(&shared), start).commit(Seq::new(1, 2), local);
        let mut state = shared.state.lock().unwrap();
        assert!(state.local_set.contains(&local));
        assert!(matches!(
            state.classify_and_advance(start, local, None),
            AdvanceOutcome::Advanced { found_elsewhere: true, .. }
        ));
        assert!(matches!(
            state.classify_and_advance(local, local, None),
            AdvanceOutcome::Advanced { found_elsewhere: false, .. }
        ));
    }

    #[test]
    fn local_commit_guard_clears_in_flight_on_clear_drop_and_commit() {
        let pump = ExternalChangePump::new(Seq::new(1, 1), Arc::default());
        let shared = pump.shared_handle();

        // 1. `clear_in_flight()` clears `in_flight_local` BEFORE the guard drops.
        let g1 = LocalCommitGuard::new(Arc::clone(&shared), Seq::new(1, 1));
        g1.mark_in_flight(Seq::new(1, 2));
        assert_eq!(shared.state.lock().unwrap().in_flight_local, Some(Seq::new(1, 2)));
        g1.clear_in_flight();
        assert_eq!(shared.state.lock().unwrap().in_flight_local, None);
        drop(g1);

        // 2. Dropping an uncommitted guard without calling `clear_in_flight()` clears `in_flight_local`.
        {
            let g2 = LocalCommitGuard::new(Arc::clone(&shared), Seq::new(1, 1));
            g2.mark_in_flight(Seq::new(1, 3));
            assert_eq!(shared.state.lock().unwrap().in_flight_local, Some(Seq::new(1, 3)));
        }
        assert_eq!(shared.state.lock().unwrap().in_flight_local, None);

        // 3. `commit()` clears `in_flight_local` and advances `last_observed`.
        let g3 = LocalCommitGuard::new(Arc::clone(&shared), Seq::new(1, 1));
        g3.mark_in_flight(Seq::new(1, 4));
        g3.commit(Seq::new(1, 1), Seq::new(1, 4));
        let st = shared.state.lock().unwrap();
        assert_eq!(st.in_flight_local, None);
        assert_eq!(st.last_observed, Seq::new(1, 4));
    }

    fn data(key: &[u8]) -> Ranges {
        let mut ranges = Ranges::new();
        ranges.key(b"entities", key);
        ranges
    }

    fn found_elsewhere(state: &mut WakeState, prev: Seq, head: Seq, changes: &[(Seq, Ranges)]) -> bool {
        match state.classify_and_advance(prev, head, Some(changes)) {
            AdvanceOutcome::Advanced { found_elsewhere, .. } => {
                assert_eq!(state.last_observed, head);
                found_elsewhere
            }
            AdvanceOutcome::StalePrev | AdvanceOutcome::DeferredInFlight => panic!("nothing is in the way"),
        }
    }

    #[test]
    fn only_a_commit_after_the_last_observed_one_was_found_elsewhere() {
        let [old, observed, local, foreign] = [1, 2, 3, 4].map(|place| Seq::new(1, place));
        let after_a_local_commit = || {
            let mut state = WakeState::new(observed);
            state.record_local(local);
            state
        };
        let seen = [(old, data(b"a")), (observed, data(b"b")), (local, data(b"c"))];
        assert!(!found_elsewhere(&mut after_a_local_commit(), observed, local, &seen));
        let more = [(local, data(b"c")), (foreign, data(b"d"))];
        assert!(found_elsewhere(&mut after_a_local_commit(), observed, foreign, &more));

        // A head that went back lost commits, which no list of changes tells of.
        assert!(found_elsewhere(&mut WakeState::new(observed), observed, old, &[]));
    }

    #[test]
    fn each_listener_is_taken_back_by_its_own_number() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let mut pump = ExternalChangePump::new(store.committed().unwrap(), Arc::default());
        let ids = [(); 4].map(|()| pump.subscribe(dir.path().to_path_buf(), false, Arc::new(|_| {})).unwrap());
        let shared = pump.shared_handle();
        let listening = || shared.state.lock().unwrap().listeners.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        assert!(pump.unsubscribe(ids[1]));
        assert_eq!(listening(), [ids[0], ids[2], ids[3]]);
        assert!(!pump.unsubscribe(ids[1]), "it is gone");
        assert!(pump.unsubscribe(ids[3]));
        assert_eq!(listening(), [ids[0], ids[2]]);
    }

    #[test]
    fn the_wake_thread_ends_with_its_pump() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let start =
            |pump: &mut ExternalChangePump| pump.subscribe(dir.path().to_path_buf(), false, Arc::new(|_| {})).map(drop);
        for shut_down_first in [true, false] {
            let mut pump = ExternalChangePump::new(store.committed().unwrap(), Arc::default());
            let shared = pump.shared_handle();
            start(&mut pump).unwrap();
            assert!(Arc::strong_count(&shared) > 2, "the thread has it besides the pump and this test");
            if shut_down_first {
                pump.shutdown();
                assert_eq!(Arc::strong_count(&shared), 2, "the thread was waited for");
                assert!(shared.state.lock().unwrap().listeners.is_empty());
                assert!(matches!(start(&mut pump), Err(HardwoodError::Closed)));
            }
            drop(pump);
            assert_eq!(Arc::strong_count(&shared), 1);
            assert!(shared.state.lock().unwrap().closing);
        }
    }

    #[test]
    fn a_wake_thread_that_died_is_replaced_for_the_next_listener() {
        let dir = tempfile::tempdir().unwrap();
        let store = HardwoodStore::open(dir.path()).unwrap();
        let mut pump = ExternalChangePump::new(store.committed().unwrap(), Arc::default());
        let guard = WorkerDeathGuard(pump.shared_handle());
        let died = std::thread::spawn(move || {
            let _guard = guard;
            std::panic::resume_unwind(Box::new("died"));
        });
        while !died.is_finished() {
            std::thread::yield_now();
        }
        pump.thread = Some(died);
        assert!(pump.shared.state.lock().unwrap().worker_dead);
        pump.subscribe(dir.path().to_path_buf(), false, Arc::new(|_| {})).unwrap();
        assert!(!pump.shared.state.lock().unwrap().worker_dead);
        assert!(!pump.thread.as_ref().unwrap().is_finished());
    }

    #[test]
    fn a_start_that_ends_without_an_answer_counts_as_failed() {
        let answer = |end: fn(StartupGuard)| {
            let signal = StartupSignal::default();
            end(StartupGuard::new(Arc::clone(&signal)));
            signal.0.lock().unwrap().take()
        };
        assert!(matches!(answer(drop), Some(Err(HardwoodError::Io(_)))));
        assert!(matches!(answer(|guard| guard.finish(Ok(()))), Some(Ok(()))));
        assert!(matches!(answer(|guard| guard.finish(Err(HardwoodError::Closed))), Some(Err(HardwoodError::Closed))));
    }

    #[test]
    fn each_wait_after_a_failure_is_twice_the_last_up_to_a_second() {
        let mut waits = vec![DEFAULT_WAKE_WAIT_TIMEOUT];
        for _ in 0..7 {
            waits.push(next_retry(waits[waits.len() - 1]));
        }
        assert_eq!(waits.iter().map(Duration::as_millis).collect::<Vec<_>>(), [25, 50, 100, 200, 400, 800, 1000, 1000]);
    }
}
