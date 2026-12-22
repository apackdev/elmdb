//! Loom & Shuttle concurrency-model backend and Model 1 (`locks::model`) for `elmdb-storage::locks`.
//!
//! Compiled **only** under `--cfg loom` or `--cfg shuttle`; default and release builds use
//! `parking_lot` directly in `locks.rs` with zero overhead.

use std::fmt;
use std::ops::{Deref, DerefMut};

use super::sync;

#[cfg(loom)]
pub use loom::sync::Arc;
#[cfg(loom)]
pub use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
#[cfg(loom)]
pub use loom::thread;

#[cfg(shuttle)]
pub use shuttle::sync::Arc;
#[cfg(shuttle)]
pub use shuttle::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
#[cfg(shuttle)]
pub use shuttle::thread;

/// Runs a concurrency model under Loom (`LOOM_MAX_PREEMPTIONS`) or Shuttle (`ELMDB_SHUTTLE_ITERATIONS`,
/// default 100,000 split evenly across uniform random, PCT depth 2, and PCT depth 3).
#[cfg(loom)]
pub fn explore(model: impl Fn() + Send + Sync + 'static) {
    loom::model(model);
}

/// Runs a concurrency model under Shuttle: 1/3 uniform random, 1/3 PCT depth 2, 1/3 PCT depth 3.
#[cfg(shuttle)]
pub fn explore(model: impl Fn() + Send + Sync + 'static) {
    let iterations = std::env::var("ELMDB_SHUTTLE_ITERATIONS").map_or(100_000, |n| n.parse().expect("a count"));
    let each = (iterations / 3).max(1);
    let model: std::sync::Arc<dyn Fn() + Send + Sync> = std::sync::Arc::new(model);
    let run = |m: &std::sync::Arc<dyn Fn() + Send + Sync>| {
        let m = std::sync::Arc::clone(m);
        move || m()
    };
    shuttle::check_random(run(&model), each);
    shuttle::check_pct(run(&model), each, 2);
    shuttle::check_pct(run(&model), each, 3);
}

std::thread_local! {
    static EXPECTED_PANICS: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// RAII guard returned by [`suppress_expected_panic_hook`].
pub struct ExpectedPanicSuppressor;

impl Drop for ExpectedPanicSuppressor {
    fn drop(&mut self) {
        EXPECTED_PANICS.with(|e| {
            let _ = e.borrow_mut().pop();
        });
    }
}

/// Suppresses the panic hook (including Shuttle's schedule dumper) on the current thread while the
/// returned guard is alive whenever a panic payload contains `expected_substr`.
///
/// Use this when production code itself (not the test) performs `catch_unwind` and the test needs
/// to unwind across that boundary without flooding `libtest`'s capture buffer across 10M schedules.
pub fn suppress_expected_panic_hook(expected_substr: &'static str) -> ExpectedPanicSuppressor {
    static HOOK_INSTALLED: std::sync::Once = std::sync::Once::new();
    HOOK_INSTALLED.call_once(|| {
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let msg = info
                .payload()
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str))
                .unwrap_or("");
            let suppressed = EXPECTED_PANICS.with(|e| e.borrow().iter().any(|s| msg.contains(s)));
            if !suppressed {
                prev(info);
            }
        }));
    });
    EXPECTED_PANICS.with(|e| e.borrow_mut().push(expected_substr));
    ExpectedPanicSuppressor
}

/// Runs `f` under `catch_unwind` while suppressing the panic hook (including Shuttle's schedule
/// dumper) when the panic payload contains `expected_substr`.
///
/// Without suppression, a model test that intentionally triggers `catch_unwind` across 10M Shuttle
/// iterations prints gigabytes of expected-panic diagnostics into `libtest`'s in-memory capture
/// buffer and OOM-kills the runner. Matching `expected_substr` ensures any unexpected panic (or
/// assertion failure in a sibling Shuttle task) still prints full schedule diagnostics.
pub fn catch_expected_panic<R>(expected_substr: &'static str, f: impl FnOnce() -> R) -> std::thread::Result<R> {
    let _guard = suppress_expected_panic_hook(expected_substr);
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
}

/// Non-poisoning mutex wrapper over Loom/Shuttle `Mutex`, matching `parking_lot::Mutex` ergonomics
/// for simulator & internal locks (`elmdb-sim`, etc.).
#[derive(Debug, Default)]
pub struct PlainMutex<T>(sync::Mutex<T>);

pub type PlainMutexGuard<'a, T> = sync::MutexGuard<'a, T>;

impl<T> PlainMutex<T> {
    pub fn new(value: T) -> Self {
        Self(sync::Mutex::new(value))
    }

    pub fn lock(&self) -> PlainMutexGuard<'_, T> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

struct ModelMutexState<T> {
    locked: bool,
    value: Option<T>,
}

/// Safe owned-guard mutex backed by Loom/Shuttle `Mutex` + `Condvar`.
/// Supports both borrowed `lock()` and `'static` `lock_arc()` with `#![forbid(unsafe_code)]`.
pub(super) struct ModelMutex<T> {
    inner: std::sync::Arc<(sync::Mutex<ModelMutexState<T>>, sync::Condvar)>,
}

impl<T: fmt::Debug> fmt::Debug for ModelMutex<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelMutex").finish_non_exhaustive()
    }
}

impl<T: Default> Default for ModelMutex<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> ModelMutex<T> {
    pub(super) fn new(value: T) -> Self {
        Self {
            inner: std::sync::Arc::new((
                sync::Mutex::new(ModelMutexState { locked: false, value: Some(value) }),
                sync::Condvar::new(),
            )),
        }
    }

    pub(super) fn lock_owned(&self) -> ModelMutexGuard<T> {
        let (mu, cv) = &*self.inner;
        let mut st = mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        while st.locked {
            st = cv.wait(st).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        st.locked = true;
        let value = st.value.take().expect("ModelMutex value present when unlocked");
        drop(st);
        ModelMutexGuard { inner: std::sync::Arc::clone(&self.inner), value: Some(value) }
    }
}

pub(super) struct ModelMutexGuard<T> {
    inner: std::sync::Arc<(sync::Mutex<ModelMutexState<T>>, sync::Condvar)>,
    value: Option<T>,
}

impl<T> Deref for ModelMutexGuard<T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        self.value.as_ref().expect("ModelMutexGuard live until Drop")
    }
}

impl<T> DerefMut for ModelMutexGuard<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.value.as_mut().expect("ModelMutexGuard live until Drop")
    }
}

impl<T> Drop for ModelMutexGuard<T> {
    fn drop(&mut self) {
        let (mu, cv) = &*self.inner;
        let mut st = mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        st.value = self.value.take();
        st.locked = false;
        cv.notify_all();
    }
}

struct ModelRwState<T> {
    readers: usize,
    waiting_writers: usize,
    writer: bool,
    value: Option<std::sync::Arc<T>>,
}

/// Safe write-preferring owned-guard reader-writer lock backed by Loom/Shuttle `Mutex` + `Condvar`,
/// mirroring `parking_lot::RwLock`'s writer-preference so models catch reader-stall deadlocks
/// (e.g. `DbiPublishGate` lane ordering). Supports concurrent `read()` / `'static` `read_arc()`
/// and exclusive `write()` with `#![forbid(unsafe_code)]`.
pub(super) struct ModelRwLock<T> {
    inner: std::sync::Arc<(sync::Mutex<ModelRwState<T>>, sync::Condvar)>,
}

impl<T: fmt::Debug> fmt::Debug for ModelRwLock<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ModelRwLock").finish_non_exhaustive()
    }
}

impl<T: Default> Default for ModelRwLock<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<T> ModelRwLock<T> {
    pub(super) fn new(value: T) -> Self {
        Self {
            inner: std::sync::Arc::new((
                sync::Mutex::new(ModelRwState {
                    readers: 0,
                    waiting_writers: 0,
                    writer: false,
                    value: Some(std::sync::Arc::new(value)),
                }),
                sync::Condvar::new(),
            )),
        }
    }

    pub(super) fn read_owned(&self) -> ModelRwReadGuard<T> {
        let (mu, cv) = &*self.inner;
        let mut st = mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // Mirror `parking_lot::RwLock`'s write-preferring semantics: new readers wait behind
        // a queued writer so models detect any lock-ordering bug that would stall readers.
        while st.writer || st.waiting_writers > 0 {
            st = cv.wait(st).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        st.readers += 1;
        let value = std::sync::Arc::clone(st.value.as_ref().expect("ModelRwLock value present for readers"));
        drop(st);
        ModelRwReadGuard { inner: std::sync::Arc::clone(&self.inner), value: Some(value) }
    }

    pub(super) fn write_owned(&self) -> ModelRwWriteGuard<T> {
        let (mu, cv) = &*self.inner;
        let mut st = mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        st.waiting_writers += 1;
        while st.writer || st.readers > 0 {
            st = cv.wait(st).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        st.waiting_writers -= 1;
        st.writer = true;
        let arc = st.value.take().expect("ModelRwLock value present for writer");
        let value = std::sync::Arc::try_unwrap(arc).ok().expect("zero readers implies unique Arc owner");
        drop(st);
        ModelRwWriteGuard { inner: std::sync::Arc::clone(&self.inner), value: Some(value) }
    }
}

pub(super) struct ModelRwReadGuard<T> {
    inner: std::sync::Arc<(sync::Mutex<ModelRwState<T>>, sync::Condvar)>,
    value: Option<std::sync::Arc<T>>,
}

impl<T> Deref for ModelRwReadGuard<T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        self.value.as_deref().expect("ModelRwReadGuard live until Drop")
    }
}

impl<T> Drop for ModelRwReadGuard<T> {
    fn drop(&mut self) {
        // Drop our Arc clone strictly BEFORE reacquiring the state mutex so a subsequent
        // writer observing `readers == 0` is guaranteed unique ownership via `Arc::try_unwrap`.
        drop(self.value.take());
        let (mu, cv) = &*self.inner;
        let mut st = mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        st.readers -= 1;
        if st.readers == 0 {
            cv.notify_all();
        }
    }
}

pub(super) struct ModelRwWriteGuard<T> {
    inner: std::sync::Arc<(sync::Mutex<ModelRwState<T>>, sync::Condvar)>,
    value: Option<T>,
}

impl<T> Deref for ModelRwWriteGuard<T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        self.value.as_ref().expect("ModelRwWriteGuard live until Drop")
    }
}

impl<T> DerefMut for ModelRwWriteGuard<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.value.as_mut().expect("ModelRwWriteGuard live until Drop")
    }
}

impl<T> Drop for ModelRwWriteGuard<T> {
    fn drop(&mut self) {
        let (mu, cv) = &*self.inner;
        let mut st = mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        st.value = Some(std::sync::Arc::new(self.value.take().expect("ModelRwWriteGuard live until Drop")));
        st.writer = false;
        cv.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::locks::{LockScopeId, MetaLock, MetaRwLock, SchemaEpochLock, WriterLock};

    /// Model 1a: L1 -> L2 -> L3 strict hierarchy under concurrent readers, schema writers,
    /// and exclusive writers never deadlocks and maintains mutual exclusion across `SchemaEpochLock::write()`.
    #[test]
    fn schema_epoch_and_writer_hierarchy_excludes_concurrent_writers() {
        explore(|| {
            let scope = LockScopeId::fresh();
            let schema = Arc::new(SchemaEpochLock::new_in_scope(scope, 0u64));
            let writer = Arc::new(WriterLock::new_in_scope(scope, 0u64));
            let meta = Arc::new(MetaLock::new_in_scope(scope, 0u64));
            let meta_rw = Arc::new(MetaRwLock::new_in_scope(scope, 0u64));
            let active_readers = Arc::new(AtomicUsize::new(0));
            let schema_writing = Arc::new(AtomicBool::new(false));

            let t_reader = {
                let schema = Arc::clone(&schema);
                let meta_rw = Arc::clone(&meta_rw);
                let active_readers = Arc::clone(&active_readers);
                let schema_writing = Arc::clone(&schema_writing);
                thread::spawn(move || {
                    let s = schema.read();
                    active_readers.fetch_add(1, Ordering::SeqCst);
                    assert!(
                        !schema_writing.load(Ordering::SeqCst),
                        "reader entered during active SchemaEpochLock::write"
                    );
                    let m = meta_rw.read();
                    assert!(*s <= 1);
                    assert!(*m <= 2);
                    active_readers.fetch_sub(1, Ordering::SeqCst);
                })
            };

            let t_writer = {
                let schema = Arc::clone(&schema);
                let writer = Arc::clone(&writer);
                let meta = Arc::clone(&meta);
                let active_readers = Arc::clone(&active_readers);
                let schema_writing = Arc::clone(&schema_writing);
                thread::spawn(move || {
                    let mut s = schema.write();
                    schema_writing.store(true, Ordering::SeqCst);
                    assert_eq!(active_readers.load(Ordering::SeqCst), 0, "SchemaEpochLock::write overlapped reader");
                    let mut w = writer.lock_arc();
                    *s += 1;
                    *w += 1;
                    let mut m = meta.lock();
                    *m += *w;
                    schema_writing.store(false, Ordering::SeqCst);
                })
            };

            let t_meta_writer = {
                let writer = Arc::clone(&writer);
                let meta_rw = Arc::clone(&meta_rw);
                thread::spawn(move || {
                    let mut w = writer.lock();
                    *w += 1;
                    *meta_rw.write() += 1;
                })
            };

            t_reader.join().unwrap();
            t_writer.join().unwrap();
            t_meta_writer.join().unwrap();

            assert_eq!(*schema.read(), 1);
            assert_eq!(*writer.lock(), 2);
            assert_eq!(*meta_rw.read(), 1);
            assert!(*meta.lock() >= 1);
        });
    }

    /// Model 1d: Cross-database nested locks with distinct `LockScopeId`s never trigger false
    /// lock-order panics even under interleaved concurrent threads sharing the same Loom/Shuttle host.
    #[test]
    fn distinct_scopes_per_simulated_thread_never_cross_contaminate() {
        explore(|| {
            let scope_a = LockScopeId::fresh();
            let scope_b = LockScopeId::fresh();
            let a_writer = Arc::new(WriterLock::new_in_scope(scope_a, 0u64));
            let b_schema = Arc::new(SchemaEpochLock::new_in_scope(scope_b, 0u64));
            let b_meta = Arc::new(MetaLock::new_in_scope(scope_b, 0u64));

            let t1 = {
                let a_writer = Arc::clone(&a_writer);
                let b_schema = Arc::clone(&b_schema);
                let b_meta = Arc::clone(&b_meta);
                thread::spawn(move || {
                    let mut wa = a_writer.lock();
                    let _sb = b_schema.read();
                    let mut mb = b_meta.lock();
                    *wa += 1;
                    *mb += 1;
                })
            };

            let t2 = {
                let b_schema = Arc::clone(&b_schema);
                let b_meta = Arc::clone(&b_meta);
                thread::spawn(move || {
                    let _sb = b_schema.read();
                    let mut mb = b_meta.lock();
                    *mb += 1;
                })
            };

            t1.join().unwrap();
            t2.join().unwrap();

            assert_eq!(*a_writer.lock(), 1);
            assert_eq!(*b_meta.lock(), 2);
        });
    }

    /// Model 1e: Holding a lock on a thread and attempting an inversion on that same simulated
    /// thread panics cleanly even when a sibling thread concurrently holds locks in the same scope.
    #[test]
    fn same_scope_inversion_panics_under_model_tracker() {
        explore(|| {
            let scope = LockScopeId::fresh();
            let l1 = Arc::new(SchemaEpochLock::new_in_scope(scope, ()));
            let l2 = Arc::new(WriterLock::new_in_scope(scope, ()));

            let sibling = {
                let l1 = Arc::clone(&l1);
                let l2 = Arc::clone(&l2);
                thread::spawn(move || {
                    let _g1 = l1.read();
                    let _g2 = l2.lock();
                })
            };

            let caught = super::catch_expected_panic("lock order violation", || {
                let _g2 = l2.lock();
                let _g1 = l1.read();
            });
            sibling.join().unwrap();

            let payload = caught.expect_err("lock inversion must panic");
            let msg = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("");
            assert!(msg.contains("lock order violation"), "unexpected panic message: {msg:?}");
        });
    }

    /// Model 1f: Verifies tracker bitmask accumulation, release cleanup, partial-release retention,
    /// multi-scope release isolation, and `WriterLock::new_in_scope` / `MetaRwLock::new_in_scope` binding.
    #[test]
    fn tracker_acquire_release_and_scope_binding_exact() {
        fn assert_violation(f: impl FnOnce()) {
            let payload =
                super::catch_expected_panic("lock order violation", f).expect_err("expected lock order violation");
            let msg = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("");
            assert!(msg.contains("lock order violation"), "unexpected panic message: {msg:?}");
        }

        explore(|| {
            let scope_a = LockScopeId::fresh();
            let scope_b = LockScopeId::fresh();
            assert_ne!(scope_a, scope_b);

            let l1_a = Arc::new(SchemaEpochLock::new_in_scope(scope_a, ()));
            let l2_a = Arc::new(WriterLock::new_in_scope(scope_a, ()));
            let l3_a = Arc::new(MetaRwLock::new_in_scope(scope_a, ()));
            let l1_b = Arc::new(SchemaEpochLock::new_in_scope(scope_b, ()));

            let sibling = {
                let l1_a = Arc::clone(&l1_a);
                let l1_b = Arc::clone(&l1_b);
                thread::spawn(move || {
                    let _ga = l1_a.read();
                    let _gb = l1_b.read();
                })
            };

            // 1. Holding L1 + L2 must retain L2 (catches `|=` -> `&=`) and dropping L2 while still
            // holding L1 must keep L1 tracked (catches `*mask == 0` -> `*mask != 0`).
            {
                let _g1 = l1_a.read();
                {
                    let _g2 = l2_a.lock();
                    assert_violation(|| {
                        let _dup2 = l2_a.lock();
                    });
                }
                assert_violation(|| {
                    let _dup1 = l1_a.read();
                });
            }

            // 2. Dropping L1 must release its bit so re-acquiring L1 succeeds (catches noop release/drop
            // and missing `!` on `*mask &= !bit`).
            {
                let _g1_again = l1_a.read();
            }

            // 3. Releasing scope_a while also holding scope_b must clear only scope_a (catches `==` -> `!=`).
            {
                let _gb = l1_b.read();
                {
                    let _ga = l1_a.read();
                }
                // scope_a was released; scope_b is still held.
                let _ga_reacquired = l1_a.read();
                assert_violation(|| {
                    let _gb_dup = l1_b.read();
                });
            }

            // 4. MetaRwLock::new_in_scope(scope_a) must bind to scope_a, not LockScopeId(0).
            {
                let _g3 = l3_a.read();
                assert_violation(|| {
                    let _inv2 = l2_a.lock();
                });
            }

            sibling.join().unwrap();
        });
    }
}
