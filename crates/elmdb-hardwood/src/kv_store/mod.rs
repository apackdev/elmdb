//! `elmdb_storage::KvStore` (`Send + Sync`) adapter over [`HardwoodStore`].
//!
//! Bridges `hardwood`'s single-threaded door (`!Send` `Db`, `Db::read`, `Db::write`, `Db::begin`
//! lazy read-to-write `Unit`, `Tx::unit`) into `elmdb`'s `Engine<S, OsVfs, SystemClock>` with
//! `#![forbid(unsafe_code)]`, native nested savepoints, exact `hardwood::Seq` (`reads_from_seq`,
//! `Snap::seq`, `Tx::seq`), durability that hardwood itself reports (`Db::durable`,
//! `Db::wait_durable`), and direct access to all hardwood capabilities (durability worker,
//! replacement/clear/reset/backup, `TREE_FEED` + `changedSince`, native projection cursors, and
//! cross-process wake).

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::ops::{Bound, ControlFlow};
use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use elmdb_storage::locks::sync::{Arc, AtomicBool, AtomicU64, Condvar, Mutex, Ordering, RwLock};
use elmdb_storage::{
    CommitReceipt, DbFlags, JournalCommitChanges, KvBytes, KvEntry, KvMut, KvRead, KvStore, KvWrite, LockScopeId,
    StorageError, SubDbHandle,
};
use hardwood::{Durability, Ranges, Row, Seq, Snap, Unit};

use crate::cursors::{
    CursorAdvanceSpec, DumpCursorEntry, StoredCursorValue, advance_cursor_in_unit, list_cursors_for_dump_snap,
    prune_feed_to_active_cursors_tx, read_cursor_snap, read_cursor_tx, reset_cursor_tx,
};
use crate::durability::{AbortedWaiters, DurabilityCallback, DurabilityWorker};
use crate::error::HardwoodError;
use crate::feed::{
    ChangedEntities, ChangedPosition, FeedDeltaEntry, changed_since_snap, changed_since_tx, write_feed_entries_tx,
};
use crate::journal::{After, ChangeWindow};
use crate::kv::{
    HardwoodAccess, HardwoodCursor, HardwoodSnapTxn, HardwoodWriteTxn, SubDbRegistry, WriteSubDbOverlay, encode_key,
    encode_put_key, read_ahead,
};
use crate::layout::{seq_to_js_safe, seq_to_u64};
use crate::replace::{BackupReceipt, ReplaceReceipt};
use crate::store::{HardwoodOpenReport, HardwoodStore, OpenMode, check_tx_seq_in_js_safe_range, tx_commit_seq};
use crate::tx::{ChangeLog, CommitChange, Tx};
use crate::wake::{BackgroundFailures, ExternalChangeListener, ExternalPollOutcome, LocalCommitGuard, WakeShared};

mod actor;
mod channel;
mod lazy_unit;
mod protocol;
mod readers;
mod thread_reader;
mod txns;

#[cfg(all(test, not(loom)))]
#[path = "tests.rs"]
mod queue_unit_tests;

use self::actor::*;
use self::channel::*;
use self::lazy_unit::*;
use self::protocol::*;
use self::readers::*;
use self::thread_reader::*;
pub use self::txns::{HardwoodActorReadTxn, HardwoodActorWriteTxn, HardwoodDirectReadTxn};

/// `Send + Sync` [`KvStore`] implementation backed by [`HardwoodStore`] on a dedicated owner thread.
///
/// That thread does every write. The thread that opened the store reads for itself, and what any other
/// thread reads, a backup included, is served by up to `MAX_READER_THREADS` threads of the store's own,
/// so a long read never holds up a write.
///
/// Directly powers `elmdb_engine::Engine<HardwoodKvStore, OsVfs, SystemClock>` while exposing all
/// native `hardwood` operations without sidecar files or `unsafe` code.
#[derive(Clone)]
pub struct HardwoodKvStore {
    actor: Arc<HardwoodActorHandle>,
}

impl std::fmt::Debug for HardwoodKvStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HardwoodKvStore")
            .field("dir", &self.actor.canonical_dir)
            .field("read_only", &self.actor.read_only)
            .field("open_report", &self.actor.open_report)
            .finish()
    }
}

impl HardwoodKvStore {
    /// One stable inode per directory. Never unlink it while handles may
    /// coexist. The OS releases the lock even if a builder crashes.
    fn staging_lock_file(&self) -> Result<std::fs::File, StorageError> {
        if self.actor.read_only {
            return Err(StorageError::ReadOnly);
        }
        Ok(std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.dir().join("elmdb-staging.lock"))?)
    }

    /// Opens (or creates, when `!read_only`) a `hardwood` database at `dir`.
    pub fn open(dir: impl AsRef<Path>, read_only: bool) -> Result<Self, StorageError> {
        Self::open_with_feed_cap(dir, read_only, None)
    }

    /// Opens (or creates, when `!read_only`) a `hardwood` database at `dir` with an optional
    /// test-only journal segment retention cap (`hardwood::Options::feed_cap_segments`).
    pub fn open_with_feed_cap(
        dir: impl AsRef<Path>,
        read_only: bool,
        feed_cap_segments: Option<u64>,
    ) -> Result<Self, StorageError> {
        Self::open_with_owner_thread(dir, read_only, feed_cap_segments, None)
    }

    /// Opens a `hardwood` database at `dir`, optionally pinning `owner_thread` to an explicit
    /// thread ID (e.g. the JS event-loop thread when opening asynchronously on a libuv worker
    /// pool thread via `Database.openAsync`).
    pub fn open_with_owner_thread(
        dir: impl AsRef<Path>,
        read_only: bool,
        feed_cap_segments: Option<u64>,
        owner_thread: Option<std::thread::ThreadId>,
    ) -> Result<Self, StorageError> {
        Self::open_with_options(dir, read_only, feed_cap_segments, false, owner_thread)
    }

    /// Opens a `hardwood` database at `dir` with full test/runtime open options.
    pub fn open_with_options(
        dir: impl AsRef<Path>,
        read_only: bool,
        feed_cap_segments: Option<u64>,
        test_no_sync: bool,
        owner_thread: Option<std::thread::ThreadId>,
    ) -> Result<Self, StorageError> {
        Self::open_inner(dir, read_only, false, feed_cap_segments, test_no_sync, owner_thread)
    }

    /// Opens an existing `hardwood` database at `dir`, failing closed with `StorageError::NoDatabase`
    /// without creating any files or directories if `dir` does not contain a database.
    pub fn open_existing_with_options(
        dir: impl AsRef<Path>,
        read_only: bool,
        feed_cap_segments: Option<u64>,
        test_no_sync: bool,
        owner_thread: Option<std::thread::ThreadId>,
    ) -> Result<Self, StorageError> {
        Self::open_inner(dir, read_only, true, feed_cap_segments, test_no_sync, owner_thread)
    }

    fn open_inner(
        dir: impl AsRef<Path>,
        read_only: bool,
        existing_only: bool,
        feed_cap_segments: Option<u64>,
        test_no_sync: bool,
        owner_thread: Option<std::thread::ThreadId>,
    ) -> Result<Self, StorageError> {
        if read_only && test_no_sync {
            return Err(StorageError::InvalidArgument(
                "unsafeTestNoSync cannot be combined with readOnly: true".to_owned(),
            ));
        }
        let dir_path = dir.as_ref().to_path_buf();
        let cmd_queue = Queue::new();
        let worker_queue = Arc::clone(&cmd_queue);
        let closed = Arc::new(AtomicBool::new(false));
        let worker_closed = Arc::clone(&closed);
        let shutdown_done = Arc::new((Mutex::new(false), Condvar::new()));
        let worker_shutdown_done = Arc::clone(&shutdown_done);
        let epoch_gen = Arc::new(AtomicU64::new(0));
        let worker_epoch_gen = Arc::clone(&epoch_gen);
        let _ = thread_reader::try_current_thread_id();
        let owner_thread = owner_thread.unwrap_or_else(|| std::thread::current().id());
        let (startup_tx, startup_rx) = oneshot();

        let join = std::thread::Builder::new()
            .name("elmdb-hw-owner".to_owned())
            .spawn(move || {
                run_actor_thread(
                    dir_path,
                    read_only,
                    existing_only,
                    feed_cap_segments,
                    test_no_sync,
                    worker_queue,
                    worker_closed,
                    worker_shutdown_done,
                    worker_epoch_gen,
                    startup_tx,
                )
            })
            .map_err(StorageError::Io)?;

        match startup_rx.recv()? {
            Ok(info) => Ok(Self {
                actor: Arc::new(HardwoodActorHandle {
                    cmd_queue,
                    thread: Mutex::new(Some(join)),
                    shutdown_done,
                    wake_shared: info.wake_shared,
                    registry: info.registry,
                    known_trimmed_through: info.known_trimmed_through,
                    durability_sync_count: info.durability_sync_count,
                    durability_worker: info.durability_worker,
                    readers: info.readers,
                    questions: info.questions,
                    newest_shown: info.newest_shown,
                    canonical_dir: info.canonical_dir,
                    open_report: info.open_report,
                    was_fresh: info.was_fresh,
                    page_size: info.page_size,
                    read_only,
                    feed_cap_segments,
                    test_no_sync,
                    owner_thread,
                    lock_scope: LockScopeId::fresh(),
                    closed,
                    bounded_shutdown_attempted: AtomicBool::new(false),
                    epoch_gen,
                }),
            }),
            Err(err) => {
                cmd_queue.close();
                let _ = join.join();
                Err(err)
            }
        }
    }

    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.actor.canonical_dir
    }

    #[must_use]
    pub fn open_report(&self) -> HardwoodOpenReport {
        self.actor.open_report
    }

    #[must_use]
    pub fn was_fresh(&self) -> bool {
        self.actor.was_fresh
    }

    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.actor.read_only
    }

    /// Total number of sync rounds issued by this database's lazy durability worker (lock-free,
    /// zero actor hops).
    #[must_use]
    pub fn durability_worker_sync_count(&self) -> u64 {
        self.actor.durability_sync_count.load(Ordering::Acquire)
    }

    /// Gracefully stops the owner thread (running the durability worker's final sync pass and
    /// closing `hardwood::Db` cleanly). Idempotent.
    ///
    /// When invoked from a thread other than `owner_thread`, marks the owner thread's cached TLS
    /// reader closed immediately so it is reclaimed cooperatively on the owner thread's next TLS
    /// touch or thread exit (`M5d`).
    pub fn close(&self) {
        self.actor.shutdown(None);
    }

    /// Bounded shutdown used by `close_at_exit` so process exit hooks never block past `budget`.
    pub fn close_with_timeout(&self, budget: Option<Duration>) {
        self.actor.shutdown(budget);
    }

    /// Closes as [`Self::close`] does if that takes no longer than `budget`. After that every durability wait that is left
    /// settles as `Closed`, and the threads end by themselves once a write in another process no longer holds them up.
    pub fn close_within(&self, budget: Option<Duration>) {
        self.actor.shutdown_within(budget, false);
    }

    /// Makes the commits of this handle durable, or answers `None` if that takes longer than `budget`. It is for the last
    /// sync before a close: the close itself syncs the commits made elsewhere if it need not wait for the writer lock.
    pub fn sync_own(&self, budget: Option<Duration>) -> Result<Option<()>, StorageError> {
        self.ensure_not_in_actor_read().map_err(StorageError::from)?;
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::SyncOwn { reply: tx })?;
        match budget {
            Some(budget) => rx.recv_within(budget)?.transpose(),
            None => rx.recv()?.map(Some),
        }
    }

    /// True while this thread is delivering a callback that shutdown may need to join.
    pub fn in_callback(&self) -> bool {
        in_store_callback(self.actor.lock_scope)
    }

    fn is_in_actor_read(&self) -> bool {
        try_with_actor_reads(|map| map.try_borrow().ok().is_some_and(|m| m.contains_key(&self.actor.lock_scope)))
            .unwrap_or(false)
    }

    fn is_in_actor_write(&self) -> bool {
        try_with_actor_writes(|map| map.try_borrow().ok().is_some_and(|m| m.contains_key(&self.actor.lock_scope)))
            .unwrap_or(false)
    }

    // An open lazy or eager unit already owns a private command queue.
    // A read that needs another actor can form a cycle even on the target
    // owner's thread. Direct owner reads do not wait on that actor.
    fn holds_actor_write() -> bool {
        try_with_actor_writes(|map| map.try_borrow().map_or(true, |m| !m.is_empty())).unwrap_or(false)
    }

    fn ensure_not_in_actor_read(&self) -> Result<(), HardwoodError> {
        if try_with_actor_reads(|map| map.try_borrow().map_or(true, |m| !m.is_empty())).unwrap_or(false) {
            return Err(HardwoodError::InvalidArgument(
                "cannot issue actor command on a thread holding an active actor read snapshot".to_owned(),
            ));
        }
        if self.is_in_actor_write()
            || (thread_reader::try_current_thread_id() != Some(self.actor.owner_thread) && Self::holds_actor_write())
        {
            return Err(HardwoodError::InvalidArgument(
                "cannot issue actor command while holding a write transaction on this actor or another worker actor"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    /// A live actor may be waiting on the caller's writer. A timeout must end
    /// the wait, never start a second synchronous wait on the very same writer.
    pub fn sync_at_exit(&self, budget: Duration) -> Result<(), StorageError> {
        if self.actor.read_only {
            return Ok(());
        }
        if budget.is_zero() {
            return Err(StorageError::Closed);
        }
        let path = &self.actor.canonical_dir;
        let test_no_sync = self.actor.test_no_sync;
        let live = self.actor.is_actor_alive();
        if !live && !*self.actor.shutdown_done.0.lock().unwrap_or_else(|e| e.into_inner()) {
            // Only forced OS teardown can terminate the worker without running
            // ActorExitGuard. Starting a thread during DLL_PROCESS_DETACH is unsafe.
            return Self::sync_without_actor(path, test_no_sync);
        }
        let (tx, rx) = oneshot();
        if !live || self.is_in_actor_read() || self.is_in_actor_write() {
            // A normally stopped actor or one serving this thread cannot handle
            // another command. The fallback can still wait behind a sibling's
            // writer, so bound the caller's wait in both cases.
            let path = path.clone();
            std::thread::Builder::new().name("elmdb-exit-sync".into()).spawn(move || {
                tx.send(Self::sync_without_actor(&path, test_no_sync));
            })?;
        } else {
            self.actor.cmd_queue.send(ActorCmd::SyncCommitted { reply: tx }).map_err(|_| StorageError::Closed)?;
        }
        rx.recv_timeout(budget)?
    }

    fn sync_without_actor(path: &Path, test_no_sync: bool) -> Result<(), StorageError> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let store =
                HardwoodStore::open_existing_with_test_no_sync(path, test_no_sync).map_err(StorageError::from)?;
            let res = store.committed().and_then(|seq| store.wait_durable_strict(seq)).map_err(StorageError::from);
            store.close();
            res
        }))
        .unwrap_or(Err(StorageError::Closed))
    }

    fn refresh_stale_owner_readonly(&self, guard: &mut thread_reader::ThreadReaderGuard) -> Result<(), HardwoodError> {
        let reader = guard.reader.as_mut().expect("reader present");
        let ThreadReaderHandle::ReadOnly(ro) = &mut reader.handle else { return Ok(()) };
        if matches!(ro.read(|_| Ok::<_, hardwood::Error>(())), Err(hardwood::Error::Expired)) {
            **ro = hardwood::ReadOnly::open(&self.actor.canonical_dir)?;
            if self.ensure_not_in_actor_read().is_ok() {
                let _ = self.actor.cmd_queue.call(|reply| ActorCmd::RefreshReadOnly { reply });
            }
            reader.epoch_gen = self.actor.epoch_gen.load(Ordering::Acquire);
        }
        self.actor.newest_shown.keep_up(ro.seq(), || {
            **ro = hardwood::ReadOnly::open(&self.actor.canonical_dir)?;
            Ok(ro.seq())
        })
    }

    fn ensure_not_in_actor_write(&self) -> Result<(), HardwoodError> {
        if self.is_in_actor_write() {
            return Err(HardwoodError::InvalidArgument(
                "cannot invoke store command on a thread holding an active write transaction on the same database"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    pub fn committed(&self) -> Result<Seq, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        if !self.actor.read_only
            && thread_reader::try_current_thread_id() == Some(self.actor.owner_thread)
            && let Ok(guard) = self.acquire_owner_reader_hw()
            && let ThreadReaderHandle::ReadWrite(db) = &guard.reader.as_ref().expect("reader present").handle
        {
            return Ok(db.committed());
        }
        if Self::holds_actor_write() {
            return Err(HardwoodError::InvalidArgument(
                "cannot queue a head read inside a write transaction".to_owned(),
            ));
        }
        if self.actor.read_only {
            // A valid ReadOnly snapshot can lag indefinitely. Sample a fresh head
            // at a delivery barrier and expire cached readers through epoch_gen.
            return self
                .actor
                .cmd_queue
                .call(|reply| ActorCmd::RefreshReadOnly { reply })
                .map_err(|_| HardwoodError::Closed)?;
        }
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::Committed { reply: tx }).map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    /// Whether the commit of `seq` is durable, lost or not known to be either yet.
    ///
    /// Answered at once for a commit of this session. For one of an earlier epoch Hardwood needs the writer lock: while
    /// a write anywhere keeps it, the answer is `NotYet` until it is known. Once `Durable` or `Lost`, it stays so.
    pub fn durable(&self, seq: Seq) -> Result<Durability, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        if self.actor.closed.load(Ordering::Acquire) {
            return Err(HardwoodError::Closed);
        }
        if seq == Seq::NONE {
            return Ok(Durability::Durable);
        }
        if self.actor.read_only {
            return Ok(Durability::NotYet);
        }
        if let Some(settled) = self.actor.questions.settled(seq) {
            return Ok(settled);
        }
        if !self.actor.wake_shared.is_of_session_epoch(seq, self.committed()?) {
            return Ok(self.actor.questions.durable(seq)?.unwrap_or(Durability::NotYet));
        }
        if thread_reader::try_current_thread_id() == Some(self.actor.owner_thread)
            && let Ok(guard) = self.acquire_owner_reader_hw()
            && let ThreadReaderHandle::ReadWrite(db) = &guard.reader.as_ref().expect("reader present").handle
        {
            return Ok(db.durable(seq)?);
        }
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::Durable { seq, reply: tx }).map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    /// Enqueues an asynchronous durability wait directly on the shared `DurabilityWorker` in **0
    /// actor hops** (`H4`), never blocking on `elmdb-hw-owner`'s `cmd_queue` even while an active
    /// read or write transaction holds the actor thread.
    pub fn wait_durable_async(&self, seq: Seq, cb: DurabilityCallback) {
        if self.actor.closed.load(Ordering::Acquire) {
            cb(Err(HardwoodError::Closed));
            return;
        }
        if seq == Seq::NONE {
            cb(Ok(crate::durability::WaitDurableOutcome::Durable { durable_seq: Seq::NONE }));
            return;
        }
        if self.actor.read_only {
            cb(Err(HardwoodError::ReadOnly));
            return;
        }
        // A commit of an earlier epoch may need the writer lock. The worker is the one to wait for that.
        if self.actor.questions.settled(seq) == Some(Durability::Lost) {
            cb(Ok(crate::durability::WaitDurableOutcome::Lost));
            return;
        }
        if self.actor.questions.settled(seq) == Some(Durability::Durable) {
            cb(Ok(crate::durability::WaitDurableOutcome::Durable { durable_seq: seq }));
            return;
        }
        // Owner-thread 0-wakeup fast path when `seq` is already settled (`Durable` or `Lost`).
        if thread_reader::try_current_thread_id() == Some(self.actor.owner_thread)
            && !self.is_in_actor_read()
            && !self.is_in_actor_write()
            && let Ok(guard) = self.acquire_owner_reader_hw()
            && let ThreadReaderHandle::ReadWrite(db) = &guard.reader.as_ref().expect("reader present").handle
            && self.actor.wake_shared.is_of_session_epoch(seq, db.committed())
        {
            match db.durable(seq) {
                Ok(Durability::Durable) => {
                    let head = db.committed();
                    let proven = matches!(db.durable(head), Ok(Durability::Durable)).then_some(head);
                    let durable_seq = crate::durability::durable_watermark_for(seq, proven);
                    drop(guard);
                    cb(Ok(crate::durability::WaitDurableOutcome::Durable { durable_seq }));
                    return;
                }
                Ok(Durability::Lost) => {
                    drop(guard);
                    cb(Ok(crate::durability::WaitDurableOutcome::Lost));
                    return;
                }
                Ok(Durability::NotYet) => {}
                Err(err) => {
                    drop(guard);
                    cb(Err(HardwoodError::from(err)));
                    return;
                }
            }
        }
        let rejected = {
            let mut slot = self.actor.durability_worker.lock().unwrap_or_else(|e| e.into_inner());
            if self.actor.closed.load(Ordering::Acquire) {
                drop(slot);
                cb(Err(HardwoodError::Closed));
                return;
            }
            let scope = self.actor.lock_scope;
            let guarded: DurabilityCallback = Box::new(move |result| run_store_callback(scope, || cb(result)));
            let spawn = || {
                let queue = Arc::clone(&self.actor.cmd_queue);
                DurabilityWorker::spawn(
                    self.actor.canonical_dir.clone(),
                    self.actor.test_no_sync,
                    Arc::clone(&self.actor.durability_sync_count),
                    // A queue that is closed belongs to a database that has made its last sync.
                    move |seq| drop(queue.send(ActorCmd::SyncOwnCommits { seq })),
                )
            };
            DurabilityWorker::enqueue(&mut slot, spawn, seq, guarded).err()
        };
        if let Some((cb, err)) = rejected {
            cb(Err(err));
        }
    }

    fn invalidate_thread_readers(&self) {
        self.actor.epoch_gen.fetch_add(1, Ordering::AcqRel);
        evict_thread_reader(self.actor.lock_scope);
    }

    pub fn replace_with_dir(&self, source_dir: impl AsRef<Path>) -> Result<ReplaceReceipt, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        check_writer_not_held_here(&self.actor.canonical_dir)?;
        self.invalidate_thread_readers();
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::ReplaceWithDir { source_dir: source_dir.as_ref().to_path_buf(), validate: None, reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        let res = rx.recv().map_err(|_| HardwoodError::Closed)?;
        self.invalidate_thread_readers();
        res
    }

    pub fn replace_with_dir_validated<F>(
        &self,
        source_dir: impl AsRef<Path>,
        validate: F,
    ) -> Result<ReplaceReceipt, HardwoodError>
    where
        F: FnOnce(&mut hardwood::Snap<'_>) -> Result<(), HardwoodError> + Send + 'static,
    {
        self.ensure_not_in_actor_read()?;
        check_writer_not_held_here(&self.actor.canonical_dir)?;
        self.invalidate_thread_readers();
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::ReplaceWithDir {
                source_dir: source_dir.as_ref().to_path_buf(),
                validate: Some(Box::new(validate)),
                reply: tx,
            })
            .map_err(|_| HardwoodError::Closed)?;
        let res = rx.recv().map_err(|_| HardwoodError::Closed)?;
        self.invalidate_thread_readers();
        res
    }

    pub fn clear_with_meta(
        &self,
        preserve_trees: &[&[u8]],
        preserve_meta_keys: &[&[u8]],
    ) -> Result<ReplaceReceipt, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        check_writer_not_held_here(&self.actor.canonical_dir)?;
        self.invalidate_thread_readers();
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::ClearWithMeta {
                preserve_trees: preserve_trees.iter().map(|t| t.to_vec()).collect(),
                preserve_meta_keys: preserve_meta_keys.iter().map(|k| k.to_vec()).collect(),
                reply: tx,
            })
            .map_err(|_| HardwoodError::Closed)?;
        let res = rx.recv().map_err(|_| HardwoodError::Closed)?;
        self.invalidate_thread_readers();
        res
    }

    pub fn reset(&self) -> Result<ReplaceReceipt, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        check_writer_not_held_here(&self.actor.canonical_dir)?;
        self.invalidate_thread_readers();
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::ResetAll { reply: tx }).map_err(|_| HardwoodError::Closed)?;
        let res = rx.recv().map_err(|_| HardwoodError::Closed)?;
        self.invalidate_thread_readers();
        res
    }

    pub fn backup_to(&self, target_dir: impl AsRef<Path>) -> Result<BackupReceipt, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        if self.actor.closed.load(Ordering::Acquire) {
            return Err(HardwoodError::Closed);
        }
        let target_dir = target_dir.as_ref().to_path_buf();
        let (tx, rx) = oneshot();
        ReaderPool::submit(&self.actor.readers, ReaderCmd::Backup { target_dir, reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    /// Reusable pages at the latest commit. Only a writable attachment has access to the allocator, and only while no
    /// write anywhere holds the writer lock: a read-only caller, or one that would have to wait, gets no estimate.
    pub fn free_pages(&self) -> Result<Option<u64>, StorageError> {
        self.ensure_not_in_actor_read().map_err(StorageError::from)?;
        self.ensure_not_in_actor_write().map_err(StorageError::from)?;
        if self.actor.closed.load(Ordering::Acquire) {
            return Err(StorageError::Closed);
        }
        if self.actor.read_only {
            return Ok(None);
        }
        self.actor.questions.free_pages().map_err(StorageError::from)
    }

    pub fn replaced_elsewhere(&self) -> Result<Option<u64>, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::ReplacedElsewhere { reply: tx }).map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    pub fn adopt_replacement(&self, epoch: u64) -> Result<bool, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        self.invalidate_thread_readers();
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::AdoptReplacement { epoch, reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        let res = rx.recv().map_err(|_| HardwoodError::Closed)?;
        self.invalidate_thread_readers();
        res
    }

    pub fn changed_since(
        &self,
        type_ids: &[u16],
        position: &ChangedPosition,
        limit: usize,
    ) -> Result<ChangedEntities, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::ChangedSince { type_ids: type_ids.to_vec(), position: position.clone(), limit, reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    pub fn read_cursor(&self, name: &str) -> Result<Option<StoredCursorValue>, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        if Self::holds_actor_write() {
            return Err(HardwoodError::InvalidArgument(
                "cursor command cannot wait on another actor inside a write".into(),
            ));
        }
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::ReadCursor { name: name.to_owned(), reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    pub fn reset_cursor_standalone(&self, name: &str) -> Result<bool, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        check_writer_not_held_here(&self.actor.canonical_dir)?;
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::ResetCursorStandalone { name: name.to_owned(), reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    /// Called only after the facade verifies this is a writable elmdb. If the
    /// caller is in a transaction, defer the first pass to the next commit.
    #[doc(hidden)]
    pub fn start_feed_maintenance(&self, defer: bool) -> Result<(), StorageError> {
        self.ensure_not_in_actor_read().map_err(StorageError::from)?;
        if !defer {
            check_writer_not_held_here(&self.actor.canonical_dir).map_err(StorageError::from)?;
        }
        self.actor.cmd_queue.call(|reply| ActorCmd::StartFeedMaintenance { defer, reply })?
    }

    pub fn prune_unretained_feed_maint(&self, unpinned_max_rows: Option<u64>) -> Result<Option<Seq>, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        check_writer_not_held_here(&self.actor.canonical_dir)?;
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::PruneUnretainedFeedMaint { unpinned_max_rows, reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    /// What this handle's background work last failed with and has not succeeded at since. Asks nothing of the storage
    /// thread, so it answers at once.
    #[must_use]
    pub fn background_failures(&self) -> BackgroundFailures {
        self.actor.wake_shared.background_failures()
    }

    pub fn on_found_elsewhere(&self, listener: ExternalChangeListener) -> Result<u64, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        let scope = self.actor.lock_scope;
        let listener: ExternalChangeListener =
            std::sync::Arc::new(move |seq| run_store_callback(scope, || listener(seq)));
        let (tx, rx) = oneshot();
        self.actor
            .cmd_queue
            .send(ActorCmd::OnFoundElsewhere { listener, reply: tx })
            .map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    /// Unsubscribes a listener directly on the shared wake state (lock-free of the actor thread so
    /// unsubscribe inside a transaction or during timed-out close can never deadlock).
    pub fn off_found_elsewhere(&self, id: u64) -> bool {
        self.actor.wake_shared.unsubscribe(id)
    }

    pub fn changed_elsewhere(&self) -> Result<bool, HardwoodError> {
        self.poll_external_changes()?;
        self.acknowledge_external_change(|| Ok(()))
    }

    /// Acknowledge the observed external head only after watch catch-up succeeds.
    pub fn acknowledge_external_change<E>(&self, refresh: impl FnOnce() -> Result<(), E>) -> Result<bool, E> {
        self.actor.wake_shared.acknowledge_with(refresh)
    }

    pub fn poll_external_changes(&self) -> Result<ExternalPollOutcome, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::PollExternalChanges { reply: tx }).map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?.map(crate::wake::PendingPoll::deliver)
    }

    pub fn changes(&self, after: Seq) -> Result<Option<Vec<(Seq, Ranges)>>, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        self.ensure_not_in_actor_write()?;
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::Changes { after, reply: tx }).map_err(|_| HardwoodError::Closed)?;
        rx.recv().map_err(|_| HardwoodError::Closed)?
    }

    /// What the commits after `after` changed. The owner thread answers itself from the last reading of the journal,
    /// so any number of watches checked at one head cost one reading.
    fn change_window(&self, after: Seq) -> Result<After<Arc<ChangeWindow>>, HardwoodError> {
        self.ensure_not_in_actor_read()?;
        self.ensure_not_in_actor_write()?;
        if thread_reader::try_current_thread_id() == Some(self.actor.owner_thread)
            && let Some(known) = self.actor.wake_shared.journal.known(self.committed()?, after)
        {
            return Ok(known);
        }
        self.actor.cmd_queue.call(|reply| ActorCmd::ChangeWindow { after, reply }).map_err(|_| HardwoodError::Closed)?
    }

    #[cfg(test)]
    pub(crate) fn last_reading(&self) -> &crate::journal::LastReading {
        &self.actor.wake_shared.journal
    }

    fn begin_read_with_kept(&self, kept: bool) -> Result<HardwoodActorReadTxn, StorageError> {
        if Self::holds_actor_write() {
            return Err(StorageError::InvalidArgument(
                "cannot begin an actor read while holding a write transaction".to_owned(),
            ));
        }
        type ReusedActorRead = Option<(Arc<Queue<RoCmd>>, u64)>;
        let scope = self.actor.lock_scope;
        let reused = try_with_actor_reads(|map| -> Result<ReusedActorRead, StorageError> {
            let mut map = map.try_borrow_mut().map_err(|_| {
                StorageError::InvalidState("re-entrant foreign-thread actor read registration".to_owned())
            })?;
            if let Some(entry) = map.get_mut(&scope) {
                if kept && !entry.kept {
                    return Err(StorageError::InvalidArgument(
                        "cannot open a kept read snapshot inside an unkept foreign-thread read scope".to_owned(),
                    ));
                }
                entry.depth += 1;
                return Ok(Some((Arc::clone(&entry.ro_queue), entry.txnid)));
            }
            // Two callers could each hold the last snapshot one database serves at
            // once and wait for the other's. Never wait for one while holding another.
            if !map.is_empty() {
                return Err(StorageError::InvalidArgument(
                    "cannot nest reads on different database actors on a worker thread".to_owned(),
                ));
            }
            Ok(None)
        })
        .transpose()?
        .flatten();
        if let Some((ro_queue, txnid)) = reused {
            return Ok(HardwoodActorReadTxn {
                ro_queue,
                txnid,
                scope,
                is_nested: true,
                finished: false,
                _not_send: std::marker::PhantomData,
            });
        }

        let ro_queue = Queue::new();
        let (tx, rx) = oneshot();
        if self.actor.closed.load(Ordering::Acquire) {
            return Err(StorageError::Closed);
        }
        ReaderPool::submit(&self.actor.readers, ReaderCmd::Read { ro_queue: Arc::clone(&ro_queue), reply: tx })?;
        let txnid = rx.recv()??;
        let _ = try_with_actor_reads(|map| {
            if let Ok(mut map) = map.try_borrow_mut() {
                map.insert(scope, ActiveActorRead { ro_queue: Arc::clone(&ro_queue), txnid, kept, depth: 1 });
            }
        });
        Ok(HardwoodActorReadTxn {
            ro_queue,
            txnid,
            scope,
            is_nested: false,
            finished: false,
            _not_send: std::marker::PhantomData,
        })
    }

    fn acquire_owner_reader_hw(&self) -> Result<ThreadReaderGuard, HardwoodError> {
        if self.actor.closed.load(Ordering::Acquire) {
            return Err(HardwoodError::Closed);
        }
        if self.is_in_actor_write() {
            return Err(HardwoodError::InvalidArgument(
                "cannot begin read snapshot on a thread holding an active write transaction on the same database"
                    .to_owned(),
            ));
        }
        crate::store::check_path_not_in_write(&self.actor.canonical_dir)?;

        let scope = self.actor.lock_scope;
        let cur_epoch = self.actor.epoch_gen.load(Ordering::Acquire);
        let cached = try_with_thread_readers(|map| {
            let mut map = map.try_borrow_mut().ok()?;
            map.retain(|_, entry| !entry.closed.load(Ordering::Acquire));
            match map.remove(&scope) {
                Some(entry) if entry.epoch_gen == cur_epoch => Some(entry),
                _ => None,
            }
        })
        .flatten();
        let reader = match cached {
            Some(entry) => entry,
            None => {
                let data_path = self.actor.canonical_dir.join("data");
                match std::fs::metadata(&data_path) {
                    Ok(meta) if meta.is_file() => {}
                    Ok(_) => {
                        return Err(HardwoodError::NotADatabase(format!(
                            "'{}' exists and is not a regular file",
                            data_path.display()
                        )));
                    }
                    Err(err) => return Err(HardwoodError::Io(err)),
                }
                let backup = crate::backup::BackupLease::open(&self.actor.canonical_dir)?;
                let handle = if self.actor.read_only {
                    let ro = hardwood::ReadOnly::open(&self.actor.canonical_dir)?;
                    ThreadReaderHandle::ReadOnly(Box::new(ro))
                } else {
                    let hw_options = store_options(self.actor.feed_cap_segments, self.actor.test_no_sync);
                    let db = hardwood::Db::open_with(&self.actor.canonical_dir, hw_options)?;
                    ThreadReaderHandle::ReadWrite(db)
                };
                if self.actor.closed.load(Ordering::Acquire) {
                    drop(handle);
                    return Err(HardwoodError::Closed);
                }
                ThreadReader { handle, backup, closed: Arc::clone(&self.actor.closed), epoch_gen: cur_epoch }
            }
        };
        Ok(ThreadReaderGuard {
            scope,
            closed: Arc::clone(&self.actor.closed),
            epoch_gen: Arc::clone(&self.actor.epoch_gen),
            reader: Some(reader),
        })
    }

    /// Acquires the owner thread's cached `ThreadReaderGuard` after enforcing closed, active-write
    /// re-entrancy, and on-disk database existence invariants.
    fn acquire_owner_reader(&self) -> Result<ThreadReaderGuard, StorageError> {
        self.acquire_owner_reader_hw().map_err(|err| match err {
            HardwoodError::Io(io) if io.kind() == std::io::ErrorKind::NotFound => StorageError::NoDatabase(format!(
                "database file '{}' does not exist",
                self.actor.canonical_dir.join("data").display()
            )),
            other => StorageError::from(other),
        })
    }

    fn with_read_inner<R, E, F>(&self, kept: bool, f: F) -> Result<R, E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&HardwoodDirectReadTxn<'a>) -> Result<R, E>,
    {
        // Two-case reader policy (C2): ONLY the owner thread caches a direct `hardwood::Db`
        // handle in TLS (0 actor hops); every other thread is served by this database's bounded
        // reader threads, so threads that come and go never leak `hardwood::Db` handles, mmaps, or
        // `own-*` files, and a read never holds the actor from a write.
        if thread_reader::try_current_thread_id() != Some(self.actor.owner_thread) {
            if self.actor.closed.load(Ordering::Acquire) {
                return Err(E::from(StorageError::Closed));
            }
            let ro = self.begin_read_with_kept(kept).map_err(E::from)?;
            let txn = HardwoodDirectReadTxn::Actor(ro);
            let res = f(&txn);
            let finish_res = match txn {
                HardwoodDirectReadTxn::Actor(ro) => ro.finish(),
                HardwoodDirectReadTxn::Snap(_) => unreachable!(),
            };
            // Post-closure `Reader::check()` errors (especially `SnapshotExpired` on torn reads or
            // recycled pages) MUST override both `Ok` and inner `Err` so callers retry cleanly.
            if let Err(err) = finish_res {
                return Err(E::from(err));
            }
            return res;
        }

        let mut guard = self.acquire_owner_reader().map_err(E::from)?;
        // H6: pre-flight 0-page probe on cached `ReadOnly` handles so an already-expired snapshot, or one behind what
        // a worker was shown, refreshes transparently before invoking the caller's closure (keeping `epoch_gen` in sync).
        self.refresh_stale_owner_readonly(&mut guard).map_err(|e| E::from(StorageError::from(e)))?;
        let registry = &self.actor.registry;
        let reader = &guard.reader.as_ref().expect("reader present").handle;
        let journal = match reader {
            ThreadReaderHandle::ReadWrite(db) => Some(crate::feed::FeedJournal {
                db,
                trimmed: &self.actor.known_trimmed_through,
                last: &self.actor.wake_shared.journal,
            }),
            ThreadReaderHandle::ReadOnly(_) => None,
        };
        let run_body = |snap: &mut Snap<'_>| -> Result<R, DirectReadErrAdapter<E>> {
            crate::op_counts::record_snapshot();
            let snap_seq = snap.seq().map_err(DirectReadErrAdapter::from)?;
            let _ =
                seq_to_js_safe(snap_seq).map_err(|e| DirectReadErrAdapter::Inner(E::from(StorageError::from(e))))?;
            let out = {
                let mut read = HardwoodSnapTxn::new(snap, registry, snap_seq);
                read.feed_journal = journal;
                let txn = HardwoodDirectReadTxn::Snap(read);
                f(&txn).map_err(DirectReadErrAdapter::Inner)
            };
            crate::op_counts::record_reads(snap);
            out
        };
        let res = match reader {
            ThreadReaderHandle::ReadWrite(db) => {
                if kept {
                    db.read_kept(run_body)
                } else {
                    db.read(run_body)
                }
            }
            ThreadReaderHandle::ReadOnly(ro) => ro.read(run_body),
        };
        match res {
            Ok((out, _seq)) => Ok(out),
            Err(DirectReadErrAdapter::Expired) => {
                // Evict the expired `ReadOnly` TLS handle and refresh the actor's `ReadOnly`
                // handle too so `committed()` / foreign-thread reads stay coherent on retry.
                if self.actor.read_only {
                    guard.reader = None;
                    if self.ensure_not_in_actor_read().is_ok() {
                        let _ = self.actor.cmd_queue.call(|reply| ActorCmd::RefreshReadOnly { reply });
                    }
                }
                Err(E::from(StorageError::SnapshotExpired("hardwood snapshot expired".to_owned())))
            }
            Err(DirectReadErrAdapter::Inner(e)) => Err(e),
        }
    }

    /// Executes `f` inside ONE zero-hop tracked snapshot (`hardwood::Db::read_tracked`) on the
    /// owner thread, returning `(value, snap_seq, Some(ranges))`. On foreign threads or `ReadOnly`
    /// handles (where `Db::read_tracked` is unavailable), executes inside `with_read` and returns
    /// `(value, snap_seq, None)`.
    pub fn with_read_tracked<R, E, F>(&self, f: F) -> Result<(R, Seq, Option<Ranges>), E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&HardwoodDirectReadTxn<'a>) -> Result<R, E>,
    {
        if self.actor.read_only || thread_reader::try_current_thread_id() != Some(self.actor.owner_thread) {
            return self.with_read(|ro| {
                let seq = crate::layout::u64_to_seq(ro.txnid());
                let out = f(ro)?;
                Ok((out, seq, None))
            });
        }
        let guard = self.acquire_owner_reader().map_err(E::from)?;
        let registry = &self.actor.registry;
        let ThreadReaderHandle::ReadWrite(db) = &guard.reader.as_ref().expect("reader present").handle else {
            unreachable!("read_only checked above");
        };
        let run_body = |snap: &mut Snap<'_>| -> Result<R, DirectReadErrAdapter<E>> {
            crate::op_counts::record_snapshot();
            let snap_seq = snap.seq().map_err(DirectReadErrAdapter::from)?;
            let _ =
                seq_to_js_safe(snap_seq).map_err(|e| DirectReadErrAdapter::Inner(E::from(StorageError::from(e))))?;
            let out = {
                let mut read = HardwoodSnapTxn::new(snap, registry, snap_seq);
                read.tracked = true;
                read.feed_journal = Some(crate::feed::FeedJournal {
                    db,
                    trimmed: &self.actor.known_trimmed_through,
                    last: &self.actor.wake_shared.journal,
                });
                let txn = HardwoodDirectReadTxn::Snap(read);
                f(&txn).map_err(DirectReadErrAdapter::Inner)
            };
            crate::op_counts::record_reads(snap);
            out
        };
        match db.read_tracked(run_body) {
            Ok((out, seq, ranges)) => Ok((out, seq, Some(ranges))),
            Err(DirectReadErrAdapter::Expired) => {
                Err(E::from(StorageError::SnapshotExpired("hardwood snapshot expired".to_owned())))
            }
            Err(DirectReadErrAdapter::Inner(e)) => Err(e),
        }
    }

    /// Checks whether any key or catalog range in `ranges` may have changed since `since`,
    /// returning `(changed, checked_through)`.
    ///
    /// - On `read_only` handles (`hardwood::ReadOnly` has no commit journal and pins `seq()` until
    ///   refreshed), fails strictly safe with `(true, since)`.
    /// - The journal gives the newest commit verified clean when the tracked ranges are unchanged. One reading of it
    ///   answers every check at the same head. Of a very large backlog only the trees touched are kept, and a read of
    ///   one of those counts as changed.
    /// - Fallback when `since` fell behind the journal: checks B-tree node stamps via `with_read`.
    pub fn ranges_changed_since(&self, ranges: &Ranges, since: Seq) -> Result<(bool, Seq), StorageError> {
        if self.actor.read_only {
            return Ok((true, since));
        }
        match self.change_window(since).map_err(StorageError::from)? {
            After::Known(window) if window.meets(since, ranges) => Ok((true, since)),
            After::Known(window) => Ok((false, window.through())),
            After::Lost => Ok((true, since)),
            After::Trimmed => self.with_read(|ro| {
                let head = crate::layout::u64_to_seq(ro.txnid());
                // The stamps of the pages say what later commits wrote, not what a recovery took back.
                Ok((since.epoch() != head.epoch() || ro.ranges_changed_since(ranges, since)?, head))
            }),
        }
    }
}

enum DirectReadErrAdapter<E> {
    Inner(E),
    Expired,
}

impl<E: From<StorageError>> From<hardwood::Error> for DirectReadErrAdapter<E> {
    fn from(err: hardwood::Error) -> Self {
        if matches!(err, hardwood::Error::Expired) {
            Self::Expired
        } else {
            Self::Inner(E::from(StorageError::from(HardwoodError::from(err))))
        }
    }
}

impl HardwoodKvStore {
    /// Returns `true` if the database currently has committed writes not yet proven durable on disk.
    pub fn has_unsynced_commits(&self) -> Result<bool, StorageError> {
        if self.actor.read_only {
            return Ok(false);
        }
        let head = self.committed().map_err(StorageError::from)?;
        Ok(self.durable(head).map_err(StorageError::from)? == Durability::NotYet)
    }
}

impl KvStore for HardwoodKvStore {
    type RoTxn<'a> = HardwoodActorReadTxn;
    type DirectRoTxn<'a> = HardwoodDirectReadTxn<'a>;
    type RwTxn = HardwoodActorWriteTxn;

    fn begin_read(&self) -> Result<Self::RoTxn<'_>, StorageError> {
        self.begin_read_with_kept(false)
    }

    fn with_read<R, E, F>(&self, f: F) -> Result<R, E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> Result<R, E>,
    {
        self.with_read_inner(false, f)
    }

    fn with_read_kept<R, E, F>(&self, f: F) -> Result<R, E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> Result<R, E>,
    {
        self.with_read_inner(true, f)
    }

    fn staging_lease(&self) -> Result<impl Sized + '_, StorageError> {
        let file = self.staging_lock_file()?;
        file.lock_shared()?;
        Ok(file)
    }

    fn try_staging_reclaim(&self) -> Result<Option<impl Sized + '_>, StorageError> {
        let file = self.staging_lock_file()?;
        match file.try_lock() {
            Ok(()) => Ok(Some(file)),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(err)) => Err(err.into()),
        }
    }

    fn begin_write(&self) -> Result<Self::RwTxn, StorageError> {
        if self.actor.read_only {
            return Err(StorageError::ReadOnly);
        }
        self.ensure_not_in_actor_read().map_err(StorageError::from)?;
        check_writer_not_held_here(&self.actor.canonical_dir).map_err(StorageError::from)?;
        let unit_queue = Queue::new();
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::BeginWrite { unit_queue: Arc::clone(&unit_queue), reply: tx })?;
        let info = rx.recv()??;
        register_active_actor_write(self.actor.lock_scope, &unit_queue, &self.actor.canonical_dir, true);
        Ok(HardwoodActorWriteTxn {
            unit_queue,
            lock_scope: self.actor.lock_scope,
            phase: info.phase,
            savepoint_depth: 0,
            finished: false,
            registry: Arc::clone(&self.actor.registry),
            deferred: std::cell::RefCell::default(),
            dropped_a_tree: false,
            _not_send: std::marker::PhantomData,
        })
    }

    fn begin_lazy_write(&self) -> Result<Self::RwTxn, StorageError> {
        if self.actor.read_only {
            return Err(StorageError::ReadOnly);
        }
        self.ensure_not_in_actor_read().map_err(StorageError::from)?;
        let unit_queue = Queue::new();
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::BeginLazyUnit { unit_queue: Arc::clone(&unit_queue), reply: tx })?;
        let info = rx.recv()??;
        register_active_actor_write(self.actor.lock_scope, &unit_queue, &self.actor.canonical_dir, false);
        Ok(HardwoodActorWriteTxn {
            unit_queue,
            lock_scope: self.actor.lock_scope,
            phase: info.phase,
            savepoint_depth: 0,
            finished: false,
            registry: Arc::clone(&self.actor.registry),
            deferred: std::cell::RefCell::default(),
            dropped_a_tree: false,
            _not_send: std::marker::PhantomData,
        })
    }

    fn sync(&self) -> Result<(), StorageError> {
        self.ensure_not_in_actor_read().map_err(StorageError::from)?;
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::SyncCommitted { reply: tx })?;
        rx.recv()?
    }

    fn sync_seq(&self, seq: u64) -> Result<(), StorageError> {
        self.ensure_not_in_actor_read().map_err(StorageError::from)?;
        let (tx, rx) = oneshot();
        self.actor.cmd_queue.send(ActorCmd::SyncSeq { seq: crate::layout::u64_to_seq(seq), reply: tx })?;
        rx.recv()?
    }

    fn lock_scope_id(&self) -> LockScopeId {
        self.actor.lock_scope
    }

    fn last_txnid(&self) -> Result<u64, StorageError> {
        let seq = self.committed().map_err(StorageError::from)?;
        Ok(seq_to_u64(seq))
    }

    fn map_size(&self) -> usize {
        std::fs::metadata(self.dir().join("data")).map_or(0, |m| usize::try_from(m.len()).unwrap_or(usize::MAX))
    }

    fn page_size(&self) -> usize {
        self.actor.page_size as usize
    }

    fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> std::result::Result<bool, StorageError> {
        ro.has_catalog()
    }

    fn journal_changes_since(&self, after_txnid: u64) -> Result<Option<Vec<JournalCommitChanges>>, StorageError> {
        if self.actor.read_only {
            return Ok(None);
        }
        let after = crate::layout::u64_to_seq(after_txnid);
        let After::Known(window) = self.change_window(after).map_err(StorageError::from)? else {
            return Ok(None);
        };
        const POINT_KEY_CAP: usize = 256;
        let commits = window.kept(after);
        let mut out = Vec::with_capacity(commits.len() + 1);
        let folded = window.folded(after).map(|(seq, ranges)| (seq, ranges, false));
        let commits = commits.map(|CommitChange { seq, ranges, maintains }| (seq, ranges, *maintains));
        for (seq, ranges, maintains) in folded.into_iter().chain(commits) {
            let mut has_broad_change = false;
            let mut point_keys = Vec::new();
            for (tree, tree_ranges) in ranges.of_trees() {
                // Skip hardwood internal metadata trees (`\0epochs`, `\0cursors`, etc.) and
                // `TREE_FEED` (whose point writes and `DeleteRange` prunes never affect entity/query watches).
                if tree.first() == Some(&0) || tree == crate::layout::TREE_FEED {
                    continue;
                }
                let Ok(tree_str) = std::str::from_utf8(tree) else {
                    has_broad_change = true;
                    point_keys.clear();
                    break;
                };
                if tree_str == "embeddings" {
                    has_broad_change = true;
                    point_keys.clear();
                    break;
                }
                let track_points = matches!(tree_str, "meta" | "entities" | "adj");
                for (lo, hi) in tree_ranges {
                    match (lo, hi) {
                        (Bound::Included(a), Bound::Included(b)) if a == b => {
                            if track_points {
                                if point_keys.len() == POINT_KEY_CAP {
                                    has_broad_change = true;
                                    point_keys.clear();
                                    break;
                                }
                                point_keys.push((tree_str.to_owned(), a.clone()));
                            }
                        }
                        // Any non-point range (`Drop`, `Plant`, `Rename`, `Swap`, `DeleteRange`)
                        // on ANY user/system tree fails safe as a broad change.
                        _ => {
                            has_broad_change = true;
                            point_keys.clear();
                            break;
                        }
                    }
                }
                if has_broad_change {
                    break;
                }
            }
            // Skip pure internal hardwood bookkeeping commits (`\0epochs` only) and non-data
            // counter writes that touched none of `meta`/`entities`/`adj`/`embeddings`.
            if !has_broad_change && point_keys.is_empty() && !maintains {
                continue;
            }
            out.push(JournalCommitChanges { txnid: seq_to_u64(*seq), maintains, has_broad_change, point_keys });
        }
        Ok(Some(out))
    }

    fn copy_compacted(&self, target_dir: &Path) -> Result<CommitReceipt, StorageError> {
        let rc = self.backup_to(target_dir).map_err(StorageError::from)?;
        Ok(CommitReceipt { txnid: seq_to_u64(rc.source_seq) })
    }
}
