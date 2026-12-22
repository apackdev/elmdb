use super::*;

// ---------------------------------------------------------------------------
// Public `HardwoodKvStore` + Actor Read/Write Transactions
// ---------------------------------------------------------------------------

pub(super) enum ThreadReaderHandle {
    ReadWrite(hardwood::Db),
    ReadOnly(Box<hardwood::ReadOnly>),
}

pub(super) struct ThreadReader {
    pub(super) handle: ThreadReaderHandle,
    // The storage handle and its generation lease must drop together.
    pub(super) backup: Option<crate::backup::BackupLease>,
    pub(super) closed: Arc<AtomicBool>,
    pub(super) epoch_gen: u64,
}

pub(super) struct ActiveActorRead {
    pub(super) ro_queue: Arc<Queue<RoCmd>>,
    pub(super) txnid: u64,
    pub(super) kept: bool,
    pub(super) depth: usize,
}

elmdb_storage::locks::sync::thread_local! {
    // User callbacks can nest across handles. Keep every scope until unwind
    // so a nested callback cannot wait for an outer worker to finish.
    #[allow(clippy::missing_const_for_thread_local)]
    static CALLBACK_SCOPES: std::cell::RefCell<Vec<LockScopeId>> = std::cell::RefCell::new(Vec::new());
    /// Owner-thread long-lived `hardwood::Db` readers keyed by `HardwoodActorHandle::lock_scope`.
    ///
    /// Two-case reader policy: ONLY the owner thread (`owner_thread == current_thread`) caches a
    /// direct `hardwood::Db` here (0 actor hops); every other thread is served by the bounded
    /// `ReaderPool` (by the actor for a read-only database), so foreign worker threads never leak open
    /// `hardwood::Db` handles, mmaps, or `own-*` files.
    static THREAD_READERS: std::cell::RefCell<HashMap<LockScopeId, ThreadReader>> =
        std::cell::RefCell::new(HashMap::new());
    /// Active foreign-thread read scopes on the current thread, keyed by
    /// `HardwoodActorHandle::lock_scope`.
    ///
    /// While an entry is present, one of the DB's reader threads (the actor thread for a read-only
    /// database) is blocked inside `run_ro_loop` serving `ro_queue`. Nested reads on the same thread
    /// reuse `ro_queue` (zero deadlock, shared snapshot), and any synchronous `ActorCmd` fails fast:
    /// the actor may be waiting in a replacement for this very read to end.
    static ACTIVE_ACTOR_READS: std::cell::RefCell<HashMap<LockScopeId, ActiveActorRead>> =
        std::cell::RefCell::new(HashMap::new());
    /// Active actor-backed write transactions on the current thread, keyed by
    /// `HardwoodActorHandle::lock_scope`.
    ///
    /// While an entry is present, the DB's actor thread is blocked inside `run_write_loop` or
    /// `run_lazy_unit_loop` serving `unit_queue`, so any synchronous `ActorCmd` or owner-thread
    /// `with_read()` fails fast with `InvalidArgument` instead of deadlocking or reading stale state.
    static ACTIVE_ACTOR_WRITES: std::cell::RefCell<HashMap<LockScopeId, Vec<Arc<Queue<WriteCmd>>>>> =
        std::cell::RefCell::new(HashMap::new());
    #[allow(clippy::missing_const_for_thread_local)]
    static CACHED_THREAD_ID: std::cell::Cell<Option<std::thread::ThreadId>> = std::cell::Cell::new(None);
}

/// Returns the current thread's `ThreadId` without panicking if invoked while TLS is tearing down
/// during process/thread exit (`C3`).
#[cfg(not(any(loom, shuttle)))]
#[inline]
pub(super) fn try_current_thread_id() -> Option<std::thread::ThreadId> {
    CACHED_THREAD_ID
        .try_with(|cell| match cell.get() {
            Some(id) => id,
            None => {
                let id = std::thread::current().id();
                cell.set(Some(id));
                id
            }
        })
        .ok()
}

#[cfg(any(loom, shuttle))]
#[inline]
pub(super) fn try_current_thread_id() -> Option<std::thread::ThreadId> {
    Some(CACHED_THREAD_ID.with(|cell| match cell.get() {
        Some(id) => id,
        None => {
            let id = std::thread::current().id();
            cell.set(Some(id));
            id
        }
    }))
}

#[cfg(not(any(loom, shuttle)))]
pub(super) fn try_with_actor_writes<R>(
    f: impl FnOnce(&std::cell::RefCell<HashMap<LockScopeId, Vec<Arc<Queue<WriteCmd>>>>>) -> R,
) -> Option<R> {
    ACTIVE_ACTOR_WRITES.try_with(f).ok()
}

#[cfg(any(loom, shuttle))]
pub(super) fn try_with_actor_writes<R>(
    f: impl FnOnce(&std::cell::RefCell<HashMap<LockScopeId, Vec<Arc<Queue<WriteCmd>>>>>) -> R,
) -> Option<R> {
    Some(ACTIVE_ACTOR_WRITES.with(f))
}

pub(super) fn register_active_actor_write(scope: LockScopeId, unit_queue: &Arc<Queue<WriteCmd>>) {
    let _ = try_with_actor_writes(|map| {
        if let Ok(mut map) = map.try_borrow_mut() {
            map.entry(scope).or_default().push(Arc::clone(unit_queue));
        }
    });
}

pub(super) fn release_active_actor_write(scope: LockScopeId, unit_queue: &Arc<Queue<WriteCmd>>) {
    let _ = try_with_actor_writes(|map| {
        if let Ok(mut map) = map.try_borrow_mut()
            && let Some(queues) = map.get_mut(&scope)
        {
            if let Some(pos) = queues.iter().rposition(|q| Arc::ptr_eq(q, unit_queue)) {
                queues.remove(pos);
            }
            if queues.is_empty() {
                map.remove(&scope);
            }
        }
    });
}

pub(super) fn end_active_actor_write_for_shutdown(scope: LockScopeId) {
    let _ = try_with_actor_writes(|map| {
        if let Ok(mut map) = map.try_borrow_mut()
            && let Some(queues) = map.remove(&scope)
        {
            for q in queues {
                let _ = q.send(WriteCmd::AbortRoot);
                q.close();
            }
        }
    });
}

#[cfg(not(any(loom, shuttle)))]
pub(super) fn try_with_thread_readers<R>(
    f: impl FnOnce(&std::cell::RefCell<HashMap<LockScopeId, ThreadReader>>) -> R,
) -> Option<R> {
    THREAD_READERS.try_with(f).ok()
}

#[cfg(any(loom, shuttle))]
pub(super) fn try_with_thread_readers<R>(
    f: impl FnOnce(&std::cell::RefCell<HashMap<LockScopeId, ThreadReader>>) -> R,
) -> Option<R> {
    Some(THREAD_READERS.with(f))
}

#[cfg(not(any(loom, shuttle)))]
pub(super) fn try_with_actor_reads<R>(
    f: impl FnOnce(&std::cell::RefCell<HashMap<LockScopeId, ActiveActorRead>>) -> R,
) -> Option<R> {
    ACTIVE_ACTOR_READS.try_with(f).ok()
}

#[cfg(any(loom, shuttle))]
pub(super) fn try_with_actor_reads<R>(
    f: impl FnOnce(&std::cell::RefCell<HashMap<LockScopeId, ActiveActorRead>>) -> R,
) -> Option<R> {
    Some(ACTIVE_ACTOR_READS.with(f))
}

pub(super) fn release_active_actor_read(scope: LockScopeId) -> Option<bool> {
    try_with_actor_reads(|map| {
        let Ok(mut map) = map.try_borrow_mut() else {
            return None;
        };
        let entry = map.get_mut(&scope)?;
        entry.depth = entry.depth.saturating_sub(1);
        if entry.depth == 0 {
            map.remove(&scope);
            Some(true)
        } else {
            Some(false)
        }
    })
    .flatten()
}

pub(super) fn end_active_actor_read_for_shutdown(scope: LockScopeId) {
    let _ = try_with_actor_reads(|map| {
        if let Ok(mut map) = map.try_borrow_mut()
            && let Some(entry) = map.remove(&scope)
        {
            let _ = entry.ro_queue.send(RoCmd::EndRead { reply: None });
            entry.ro_queue.close();
        }
    });
}

pub(super) fn evict_thread_reader(scope: LockScopeId) {
    let _ = try_with_thread_readers(|map| {
        if let Ok(mut map) = map.try_borrow_mut() {
            map.remove(&scope);
            map.retain(|_, entry| !entry.closed.load(Ordering::Acquire));
        }
    });
}

pub(super) struct ThreadReaderGuard {
    pub(super) scope: LockScopeId,
    pub(super) closed: Arc<AtomicBool>,
    pub(super) epoch_gen: Arc<AtomicU64>,
    pub(super) reader: Option<ThreadReader>,
}

impl Drop for ThreadReaderGuard {
    fn drop(&mut self) {
        // A foreign close cannot evict this thread's idle reader. Keeping a
        // backup here would prevent publication until the owner thread wakes.
        if let Some(reader) = self.reader.take()
            && reader.backup.is_none()
            && !self.closed.load(Ordering::Acquire)
            && reader.epoch_gen == self.epoch_gen.load(Ordering::Acquire)
        {
            let _ = try_with_thread_readers(|map| {
                if let Ok(mut map) = map.try_borrow_mut() {
                    map.entry(self.scope).or_insert(reader);
                }
            });
        }
        // Otherwise `reader` drops here immediately, closing its `hardwood::Db` / `ReadOnly`.
    }
}

pub(super) fn in_store_callback(scope: LockScopeId) -> bool {
    let active = |scopes: &std::cell::RefCell<Vec<LockScopeId>>| scopes.borrow().contains(&scope);
    #[cfg(not(any(loom, shuttle)))]
    {
        CALLBACK_SCOPES.try_with(active).unwrap_or(false)
    }
    #[cfg(any(loom, shuttle))]
    {
        CALLBACK_SCOPES.with(active)
    }
}

pub(super) fn run_store_callback(scope: LockScopeId, f: impl FnOnce()) {
    struct Pop<'a>(&'a std::cell::RefCell<Vec<LockScopeId>>);
    impl Drop for Pop<'_> {
        fn drop(&mut self) {
            self.0.borrow_mut().pop();
        }
    }
    CALLBACK_SCOPES.with(|scopes| {
        scopes.borrow_mut().push(scope);
        let _guard = Pop(scopes);
        f();
    });
}
