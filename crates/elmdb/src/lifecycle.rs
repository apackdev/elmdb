//! Deterministic close-and-drain handle lifecycle (`DbLifecycle<T>`) for `Database`.
//!
//! Holding the inner handle inside `RwLock<Option<Arc<T>>>` with a `SeqCst` handshake + `Condvar` drain
//! guarantees `close()` / `close_at_exit()` waits for every in-flight `LifecycleGuard` to drop its `Arc<T>`
//! BEFORE running `on_drained_close` (which syncs and drops `LmdbStore` / `mdb_env_close`), while concurrent
//! `close()` callers block on `close_cv` and receive the same completion outcome.

use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use elmdb_storage::locks::sync::{AtomicBool, AtomicUsize, Condvar, Mutex, Ordering, RwLock};
use elmdb_wire::{ElmdbError, ErrorCode, Result};

#[derive(Default)]
struct CloseSync {
    done: bool,
    outcome: Option<(ErrorCode, String)>,
}

pub(crate) struct DbLifecycle<T> {
    pub(crate) handle: RwLock<Option<Arc<T>>>,
    pub(crate) closed: AtomicBool,
    replace_mu: Mutex<()>,
    replacing: AtomicBool,
    active_ops: AtomicUsize,
    drain_mu: Mutex<()>,
    drain_cv: Condvar,
    close_mu: Mutex<CloseSync>,
    close_cv: Condvar,
}

pub(crate) struct LifecycleGuard<'a, T> {
    lifecycle: &'a DbLifecycle<T>,
    handle: Option<Arc<T>>,
}

impl<T> LifecycleGuard<'_, T> {
    pub(crate) fn arc(&self) -> &Arc<T> {
        self.handle.as_ref().expect("LifecycleGuard handle live until Drop")
    }
}

impl<T> Deref for LifecycleGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        self.handle.as_ref().expect("LifecycleGuard handle live until Drop")
    }
}

impl<T> Drop for LifecycleGuard<'_, T> {
    fn drop(&mut self) {
        // Drop our local `Arc<T>` strictly BEFORE decrementing `active_ops` so that when
        // `close()` observes `active_ops == 0`, zero other threads can still hold an `Arc` and
        // `mdb_env_close()` is guaranteed to complete before `close()` returns!
        drop(self.handle.take());
        let prev = self.lifecycle.active_ops.fetch_sub(1, Ordering::SeqCst);
        let draining = self.lifecycle.closed.load(Ordering::SeqCst) || self.lifecycle.replacing.load(Ordering::SeqCst);
        // mutant-skip: replace && with \|\| in <impl Drop for LifecycleGuard
        // Fast-path lock avoidance: waking `drain_cv` spuriously when `prev != 1` or `!draining` is
        // observationally identical because `close()` / `replace()` loops re-check `active_ops == 0`.
        if prev == 1 && draining {
            let _lock = self.lifecycle.drain_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            self.lifecycle.drain_cv.notify_all();
        }
    }
}

impl<T> DbLifecycle<T> {
    pub(crate) fn new(handle: T) -> Self {
        Self {
            handle: RwLock::new(Some(Arc::new(handle))),
            closed: AtomicBool::new(false),
            replace_mu: Mutex::new(()),
            replacing: AtomicBool::new(false),
            active_ops: AtomicUsize::new(0),
            drain_mu: Mutex::new(()),
            drain_cv: Condvar::new(),
            close_mu: Mutex::new(CloseSync::default()),
            close_cv: Condvar::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn enter_op(&self) -> Result<LifecycleGuard<'_, T>> {
        self.enter_scoped_op(|| false)
    }

    #[cfg(test)]
    pub(crate) fn replacement_pending(&self) -> bool {
        self.replacing.load(Ordering::SeqCst)
    }

    /// A nested read or transaction already holds an operation guard. During
    /// replacement it must be allowed to finish against that same generation.
    #[inline]
    pub(crate) fn enter_scoped_op(&self, in_scope: impl FnOnce() -> bool) -> Result<LifecycleGuard<'_, T>> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(ElmdbError::new(ErrorCode::Closed, "database is closed"));
        }
        // Hold `handle.read()` across the `active_ops` increment and `closed` re-check so
        // `close()` (which takes `handle.write()` after setting `closed = true`) can
        // never race past an entering operation on weakly-ordered CPUs.
        let mut guard = self.handle.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.replacing.load(Ordering::SeqCst) && !in_scope() {
            // Wait without the handle lock, then reacquire it before admitting
            // the next replacement. Only a contended call needs the scope lookup.
            drop(guard);
            let _admission = self.replace_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            guard = self.handle.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        if self.closed.load(Ordering::SeqCst) {
            return Err(ElmdbError::new(ErrorCode::Closed, "database is closed"));
        }
        let Some(handle) = guard.as_ref().map(Arc::clone) else {
            return Err(ElmdbError::new(ErrorCode::Closed, "database is closed"));
        };
        self.active_ops.fetch_add(1, Ordering::SeqCst);
        drop(guard);
        Ok(LifecycleGuard { lifecycle: self, handle: Some(handle) })
    }

    /// Runs `f` exclusively after blocking new operations and draining all in-flight `LifecycleGuard`s,
    /// atomically swapping the live inner handle if `f` returns `Ok((Some(new_handle), val))`.
    ///
    /// Prevents concurrent ops from holding stale `SubDbHandle`s across `SubDbRegistry::reset_on_replacement`
    /// and prevents `close()` from racing with whole-DB replacement / clear / reset / adoption.
    pub(crate) fn with_exclusive_replace<R>(&self, f: impl FnOnce(&Arc<T>) -> Result<(Option<T>, R)>) -> Result<R> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(ElmdbError::new(ErrorCode::Closed, "database is closed"));
        }
        // Serialize replacements. Publish the admission change under the same
        // lock that readers hold across incrementing active_ops.
        let _exclusive = self.replace_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let guard = self.handle.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        struct ResetReplacing<'a>(&'a AtomicBool);
        impl Drop for ResetReplacing<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        self.replacing.store(true, Ordering::SeqCst);
        let _reset = ResetReplacing(&self.replacing);
        // Keep the gate closed to new roots while existing callbacks re-enter.
        drop(guard);
        {
            let mut lock = self.drain_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            // Join the same modification order as the final guard's fetch_sub.
            // Either we see zero, or that guard acquires the published claim
            // and notifies us. This also holds under Loom's weaker load/store
            // model. Only replacement pays for the read-modify-write.
            while self.active_ops.fetch_add(0, Ordering::AcqRel) > 0 {
                lock = self.drain_cv.wait(lock).unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
        let mut guard = self.handle.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        // A close can take the handle during the drain. Never keep another
        // reference across that wait or resurrect the handle after close.
        if self.closed.load(Ordering::SeqCst) {
            return Err(ElmdbError::new(ErrorCode::Closed, "database is closed"));
        }
        let Some(old_handle) = guard.as_ref().map(Arc::clone) else {
            return Err(ElmdbError::new(ErrorCode::Closed, "database is closed"));
        };
        let (maybe_new, out) = f(&old_handle)?;
        if let Some(new_handle) = maybe_new {
            *guard = Some(Arc::new(new_handle));
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn close(
        &self,
        timeout: Option<Duration>,
        propagate_sync_err: bool,
        read_only: bool,
        skip_drain: bool,
        before_take: impl FnOnce(),
        on_drained_close: impl FnOnce(Arc<T>) -> Result<()>,
    ) -> Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            let mut st = self.close_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            #[cfg(not(any(loom, shuttle)))]
            let deadline = timeout.and_then(|d| std::time::Instant::now().checked_add(d));
            #[cfg(any(loom, shuttle))]
            let mut budget = lifecycle_budget::ModelTimeoutBudget::new(timeout);
            while !st.done {
                #[cfg(not(any(loom, shuttle)))]
                match deadline {
                    Some(dl) => {
                        let now = std::time::Instant::now();
                        if now >= dl {
                            return if !propagate_sync_err {
                                Ok(())
                            } else if read_only {
                                Err(ElmdbError::new(
                                    ErrorCode::DatabaseLocked,
                                    "database close timed out waiting for concurrent close",
                                ))
                            } else {
                                Err(ElmdbError::new(
                                    ErrorCode::DurabilityFailed,
                                    "database close timed out waiting for concurrent close",
                                ))
                            };
                        }
                        let (next_st, _) = self
                            .close_cv
                            .wait_timeout(st, dl.saturating_duration_since(now))
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        st = next_st;
                    }
                    None => {
                        st = self.close_cv.wait(st).unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                }
                #[cfg(any(loom, shuttle))]
                match timeout {
                    Some(_) => {
                        if !budget.take_yield() {
                            return if !propagate_sync_err {
                                Ok(())
                            } else if read_only {
                                Err(ElmdbError::new(
                                    ErrorCode::DatabaseLocked,
                                    "database close timed out waiting for concurrent close",
                                ))
                            } else {
                                Err(ElmdbError::new(
                                    ErrorCode::DurabilityFailed,
                                    "database close timed out waiting for concurrent close",
                                ))
                            };
                        }
                        drop(st);
                        elmdb_storage::locks::model::thread::yield_now();
                        st = self.close_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                    None => {
                        st = self.close_cv.wait(st).unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                }
            }
            if propagate_sync_err && let Some((code, msg)) = &st.outcome {
                return Err(ElmdbError::new(*code, msg.clone()));
            }
            return Ok(());
        }

        struct MarkCloseDone<'a, T> {
            lifecycle: &'a DbLifecycle<T>,
            outcome: Option<(ErrorCode, String)>,
        }
        impl<T> Drop for MarkCloseDone<'_, T> {
            fn drop(&mut self) {
                let mut st = self.lifecycle.close_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                st.outcome = self.outcome.take();
                st.done = true;
                self.lifecycle.close_cv.notify_all();
            }
        }
        // Default to a failure outcome so unwinding on panic never reports `Ok(())` to waiters.
        let mut mark_done = MarkCloseDone {
            lifecycle: self,
            outcome: Some((ErrorCode::DurabilityFailed, "database close panicked before completing".to_owned())),
        };

        before_take();

        // Take the handle out under `handle.write()`, which acts as a full barrier against
        // any concurrent `enter_op` acquiring `handle.read()` + incrementing `active_ops`.
        let taken = self.handle.write().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        elmdb_storage::run_point!(CLOSE_INNER_BEFORE_DRAIN);

        // Wait for already-entered operations to drain cleanly via `drain_cv` (unless this very
        // thread is tearing down inside its own aborted active transaction).
        let drained = if skip_drain {
            false
        } else {
            let mut lock = self.drain_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            #[cfg(not(any(loom, shuttle)))]
            let deadline = timeout.and_then(|d| std::time::Instant::now().checked_add(d));
            #[cfg(any(loom, shuttle))]
            let mut budget = lifecycle_budget::ModelTimeoutBudget::new(timeout);
            loop {
                if self.active_ops.load(Ordering::SeqCst) == 0 {
                    break true;
                }
                #[cfg(not(any(loom, shuttle)))]
                match deadline {
                    Some(dl) => {
                        let now = std::time::Instant::now();
                        if now >= dl {
                            break false;
                        }
                        let (next_lock, _) = self
                            .drain_cv
                            .wait_timeout(lock, dl.saturating_duration_since(now))
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        lock = next_lock;
                    }
                    None => {
                        lock = self.drain_cv.wait(lock).unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                }
                #[cfg(any(loom, shuttle))]
                match timeout {
                    Some(_) => {
                        if !budget.take_yield() {
                            break false;
                        }
                        drop(lock);
                        elmdb_storage::locks::model::thread::yield_now();
                        lock = self.drain_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                    None => {
                        lock = self.drain_cv.wait(lock).unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                }
            }
        };

        let outcome = if !drained {
            if skip_drain
                && !propagate_sync_err
                && !read_only
                && let Some(handle) = taken
            {
                // `close_at_exit` while the calling thread's own write transaction was just aborted:
                // flush previously committed writes safely without blocking on our own stack OpGuard.
                let _ = on_drained_close(handle);
            } else {
                drop(taken);
            }
            if read_only {
                Err(ElmdbError::new(
                    ErrorCode::DatabaseLocked,
                    "database close timed out waiting for active operations to drain",
                ))
            } else {
                Err(ElmdbError::new(
                    ErrorCode::DurabilityFailed,
                    "database close timed out waiting for active operations to drain; durability sync skipped",
                ))
            }
        } else if let Some(handle) = taken {
            on_drained_close(handle)
        } else {
            Ok(())
        };

        mark_done.outcome = outcome.as_ref().err().map(|err| (err.code, err.message.clone()));
        drop(mark_done);
        if propagate_sync_err { outcome } else { Ok(()) }
    }
}

#[cfg(any(loom, shuttle))]
#[path = "lifecycle_budget_model.rs"]
mod lifecycle_budget;

#[cfg(all(test, any(loom, shuttle)))]
#[path = "db_lifecycle_model.rs"]
mod model;

#[cfg(test)]
mod unit_tests {
    #[cfg(not(any(loom, shuttle)))]
    #[test]
    fn close_wakes_on_last_guard_drop_and_marks_closed() {
        use super::*;

        let lifecycle = DbLifecycle::new(42usize);
        let guard = lifecycle.enter_op().expect("open lifecycle accepts enter_op");
        let drained_val = AtomicUsize::new(0);

        std::thread::scope(|s| {
            s.spawn(move || {
                std::thread::sleep(Duration::from_millis(10));
                drop(guard);
            });
            lifecycle
                .close(
                    Some(Duration::from_millis(250)),
                    true,
                    false,
                    false,
                    || {},
                    |handle| {
                        assert_eq!(Arc::strong_count(&handle), 1);
                        drained_val.store(*handle, Ordering::SeqCst);
                        Ok(())
                    },
                )
                .expect("close must wake promptly when last LifecycleGuard drops");
        });

        assert_eq!(drained_val.load(Ordering::SeqCst), 42);
        assert_eq!(lifecycle.enter_op().err().expect("expected Closed error").code, ErrorCode::Closed);

        // `Some(Duration::MAX)` must saturate safely to an unbounded wait without panicking on Instant overflow.
        let lc_max = DbLifecycle::new(7usize);
        let g = lc_max.enter_op().unwrap();
        std::thread::scope(|s| {
            s.spawn(move || {
                std::thread::sleep(Duration::from_millis(5));
                drop(g);
            });
            lc_max.close(Some(Duration::MAX), true, false, false, || {}, |_| Ok(())).unwrap();
        });
        lc_max.close(Some(Duration::MAX), true, false, false, || {}, |_| Ok(())).unwrap();

        // `skip_drain == true` invokes `on_drained_close` ONLY when `!propagate_sync_err && !read_only`.
        for (propagate_sync_err, read_only, expect_called) in
            [(false, false, true), (true, false, false), (false, true, false)]
        {
            let lc = DbLifecycle::new(99usize);
            let _active = lc.enter_op().unwrap();
            let called = Arc::new(elmdb_storage::locks::sync::AtomicBool::new(false));
            let c = Arc::clone(&called);
            let _ = lc.close(
                Some(Duration::ZERO),
                propagate_sync_err,
                read_only,
                true,
                || {},
                move |_| {
                    c.store(true, Ordering::SeqCst);
                    Ok(())
                },
            );
            assert_eq!(
                called.load(Ordering::SeqCst),
                expect_called,
                "propagate_sync_err={propagate_sync_err}, read_only={read_only}"
            );
        }

        // `with_exclusive_replace` must wait until all active `LifecycleGuard`s drop before
        // running its callback and installing the replacement handle (kills `active_ops > 0` `> -> <`).
        let lc_rep = Arc::new(DbLifecycle::new(1usize));
        let held = lc_rep.enter_op().unwrap();
        let started = Arc::new(elmdb_storage::locks::sync::AtomicBool::new(false));
        let lc_rep_bg = Arc::clone(&lc_rep);
        let started_bg = Arc::clone(&started);
        let rep_thread = std::thread::spawn(move || {
            lc_rep_bg
                .with_exclusive_replace(|old| {
                    assert_eq!(**old, 1);
                    started_bg.store(true, Ordering::SeqCst);
                    Ok((Some(2usize), ()))
                })
                .unwrap();
        });
        while !lc_rep.replacing.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        let (arrived, blocked) = std::sync::mpsc::channel();
        let reader = Arc::clone(&lc_rep);
        let pending = std::thread::spawn(move || {
            let next = reader
                .enter_scoped_op(|| {
                    arrived.send(()).unwrap();
                    false
                })
                .unwrap();
            *next
        });
        blocked.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(!started.load(Ordering::SeqCst), "with_exclusive_replace must wait for active_ops == 0");
        drop(held);
        rep_thread.join().unwrap();
        assert_eq!(pending.join().unwrap(), 2, "new operations must see the replacement");
        assert!(started.load(Ordering::SeqCst));
        assert!(
            !lc_rep.replacing.load(Ordering::SeqCst),
            "ResetReplacing::drop must clear replacing after with_exclusive_replace returns",
        );
        assert_eq!(*lc_rep.enter_op().unwrap(), 2);
    }

    #[cfg(not(any(loom, shuttle)))]
    #[test]
    fn close_during_replacement_drain_cannot_republish_a_handle() {
        use super::*;

        let lc = DbLifecycle::new(1usize);
        let held = lc.enter_op().unwrap();
        std::thread::scope(|s| {
            let replacing = s.spawn(|| lc.with_exclusive_replace(|_| Ok((Some(2), ()))));
            while !lc.replacement_pending() {
                std::thread::yield_now();
            }
            let closing = s.spawn(|| {
                lc.close(
                    None,
                    true,
                    false,
                    false,
                    || {},
                    |old| {
                        assert_eq!(Arc::strong_count(&old), 1);
                        assert_eq!(*old, 1);
                        Ok(())
                    },
                )
            });
            while !lc.closed.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
            drop(held);
            assert_eq!(replacing.join().unwrap().unwrap_err().code, ErrorCode::Closed);
            closing.join().unwrap().unwrap();
        });
        assert!(lc.handle.read().unwrap().is_none());
    }
}
