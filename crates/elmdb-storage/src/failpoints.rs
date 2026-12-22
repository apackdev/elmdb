//! Zero-cost scoped failpoints for testing real OS, publication, and lifecycle fault seams.
//!
//! All failpoint code and symbols are compiled **only** when `feature = "failpoints"` is enabled;
//! in default, release, and npm builds, `failure_point!` and `run_point!` expand to `{}` (verified
//! by `cargo xtask check-failpoints-off`).
//!
//! Failpoints are strictly scoped so parallel tests never interfere:
//! - Thread-scoped (`fail_once_here`, `run_once_here`): fires once on the calling thread only.
//! - Path-scoped (`fail_once_at`, `fail_while_at`, `run_once_at`): fires on any thread operating
//!   on the armed database directory path.

/// Named failpoint sites shared between production injection seams and tests.
pub mod points {
    /// Before atomic file/directory publication rename in `fs_publish`.
    pub const FS_PUBLISH_RENAME: &str = "elmdb::fs_publish_rename";
    /// Inside `DbLifecycle::close` right after taking the handle and before waiting on `drain_cv`.
    pub const CLOSE_INNER_BEFORE_DRAIN: &str = "elmdb::close_inner_before_drain";
}

/// Evaluates to `return Err($error)` when failpoint `$name` is armed on the current thread (or for `$path`).
/// Compiles to `{}` when `feature = "failpoints"` is disabled.
#[macro_export]
#[cfg(feature = "failpoints")]
macro_rules! failure_point {
    ($name:ident, $error:expr) => {
        if $crate::failpoints::fails_here($crate::failpoints::points::$name) {
            return Err($error);
        }
    };
    ($name:ident at $path:expr, $error:expr) => {
        if $crate::failpoints::fails_at($crate::failpoints::points::$name, $path) {
            return Err($error);
        }
    };
}

/// Zero-cost no-op expansion when `feature = "failpoints"` is disabled.
#[macro_export]
#[cfg(not(feature = "failpoints"))]
macro_rules! failure_point {
    ($name:ident, $error:expr) => {};
    ($name:ident at $path:expr, $error:expr) => {};
}

/// Invokes an armed callback (if any) on the current thread or for `$path`, then continues execution.
/// Compiles to `{}` when `feature = "failpoints"` is disabled.
#[macro_export]
#[cfg(feature = "failpoints")]
macro_rules! run_point {
    ($name:ident) => {
        $crate::failpoints::runs_here($crate::failpoints::points::$name);
    };
    ($name:ident at $path:expr) => {
        $crate::failpoints::runs_at($crate::failpoints::points::$name, $path);
    };
}

/// Zero-cost no-op expansion when `feature = "failpoints"` is disabled.
#[macro_export]
#[cfg(not(feature = "failpoints"))]
macro_rules! run_point {
    ($name:ident) => {};
    ($name:ident at $path:expr) => {};
}

#[cfg(feature = "failpoints")]
mod imp {
    use std::cell::RefCell;
    use std::collections::{HashMap, VecDeque};
    use std::path::{Component, Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};

    type LocalCallback = Box<dyn FnOnce() + 'static>;
    type GlobalCallback = Box<dyn FnOnce() + Send + 'static>;

    static NEXT_REG_ID: AtomicU64 = AtomicU64::new(1);

    fn next_reg_id() -> u64 {
        NEXT_REG_ID.fetch_add(1, Ordering::Relaxed)
    }

    #[derive(Default)]
    struct LocalRegistry {
        fail_ids: HashMap<&'static str, VecDeque<u64>>,
        callbacks: HashMap<&'static str, VecDeque<(u64, LocalCallback)>>,
    }

    // Test-only harness TLS/mutex: must stay `std` (listed in `xtask`'s `UNMODELLED`) so combining
    // `--features failpoints` with `--cfg loom` or `--cfg shuttle` never persists a model mutex
    // inside a process-global `OnceLock` across executions.
    std::thread_local! {
        static LOCAL: RefCell<LocalRegistry> = RefCell::new(LocalRegistry::default());
    }

    #[derive(Default)]
    struct PathEntry {
        fail_once: VecDeque<u64>,
        fail_while: usize,
        callbacks: VecDeque<(u64, GlobalCallback)>,
    }

    impl PathEntry {
        fn is_empty(&self) -> bool {
            self.fail_once.is_empty() && self.fail_while == 0 && self.callbacks.is_empty()
        }
    }

    #[derive(Default)]
    struct PathRegistry {
        entries: HashMap<(&'static str, PathBuf), PathEntry>,
    }

    fn path_registry() -> &'static Mutex<PathRegistry> {
        static REGISTRY: OnceLock<Mutex<PathRegistry>> = OnceLock::new();
        REGISTRY.get_or_init(|| Mutex::new(PathRegistry::default()))
    }

    fn lexically_normalize(path: &Path) -> PathBuf {
        let abs = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir().map_or_else(|_| path.to_path_buf(), |cwd| cwd.join(path))
        };
        let mut out = PathBuf::new();
        for comp in abs.components() {
            match comp {
                Component::CurDir => {}
                Component::ParentDir => {
                    out.pop();
                }
                other => out.push(other.as_os_str()),
            }
        }
        out
    }

    fn normalize_path(path: &Path) -> PathBuf {
        let normalized = lexically_normalize(path);
        if let Ok(canon) = std::fs::canonicalize(&normalized) {
            return canon;
        }
        // Walk up to the longest existing ancestor and rejoin trailing components so arming a
        // failpoint before `Database::open` creates the directory still matches after creation
        // (e.g. macOS `/var` -> `/private/var`, Windows `\\?\`, or symlinked temp dirs).
        let mut tail = Vec::new();
        let mut cur = normalized.as_path();
        while let Some(parent) = cur.parent() {
            if let Some(name) = cur.file_name() {
                tail.push(name.to_os_string());
            }
            if let Ok(mut base) = std::fs::canonicalize(parent) {
                for part in tail.into_iter().rev() {
                    base.push(part);
                }
                return base;
            }
            cur = parent;
        }
        normalized
    }

    enum GuardScope {
        LocalFail,
        LocalCallback,
        PathFail(PathBuf),
        PathCallback(PathBuf),
    }

    /// RAII guard for a one-shot failpoint or callback registration.
    /// Dropping the guard before the failpoint fires removes only this registration so panicking
    /// tests never leak armed failpoints into subsequent tests.
    #[must_use = "dropping FailOnceGuard immediately disarms the failpoint; bind it (e.g. `let _fp = ...;`)"]
    pub struct FailOnceGuard {
        id: u64,
        name: &'static str,
        scope: GuardScope,
    }

    impl Drop for FailOnceGuard {
        fn drop(&mut self) {
            match &self.scope {
                GuardScope::LocalFail => {
                    let _ = LOCAL.try_with(|cell| {
                        let mut local = cell.borrow_mut();
                        if let Some(ids) = local.fail_ids.get_mut(self.name) {
                            ids.retain(|&id| id != self.id);
                            if ids.is_empty() {
                                local.fail_ids.remove(self.name);
                            }
                        }
                    });
                }
                GuardScope::LocalCallback => {
                    let _ = LOCAL.try_with(|cell| {
                        let mut local = cell.borrow_mut();
                        if let Some(cbs) = local.callbacks.get_mut(self.name) {
                            cbs.retain(|(id, _)| *id != self.id);
                            if cbs.is_empty() {
                                local.callbacks.remove(self.name);
                            }
                        }
                    });
                }
                GuardScope::PathFail(path) => {
                    let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    let key = (self.name, path.clone());
                    if let Some(entry) = reg.entries.get_mut(&key) {
                        entry.fail_once.retain(|&id| id != self.id);
                        if entry.is_empty() {
                            reg.entries.remove(&key);
                        }
                    }
                }
                GuardScope::PathCallback(path) => {
                    let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    let key = (self.name, path.clone());
                    if let Some(entry) = reg.entries.get_mut(&key) {
                        entry.callbacks.retain(|(id, _)| *id != self.id);
                        if entry.is_empty() {
                            reg.entries.remove(&key);
                        }
                    }
                }
            }
        }
    }

    /// RAII guard keeping a path-scoped persistent failpoint armed until dropped.
    #[must_use = "dropping FailWhileGuard immediately disarms the failpoint"]
    pub struct FailWhileGuard {
        name: &'static str,
        path: PathBuf,
    }

    impl Drop for FailWhileGuard {
        fn drop(&mut self) {
            let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let key = (self.name, self.path.clone());
            if let Some(entry) = reg.entries.get_mut(&key) {
                entry.fail_while = entry.fail_while.saturating_sub(1);
                if entry.is_empty() {
                    reg.entries.remove(&key);
                }
            }
        }
    }

    /// Arms `$name` to fail once on the calling thread until consumed or the returned guard drops.
    pub fn fail_once_here(name: &'static str) -> FailOnceGuard {
        let id = next_reg_id();
        LOCAL.with(|cell| {
            cell.borrow_mut().fail_ids.entry(name).or_default().push_back(id);
        });
        FailOnceGuard { id, name, scope: GuardScope::LocalFail }
    }

    /// Arms `$name` to invoke `callback` once on the calling thread until consumed or the guard drops.
    pub fn run_once_here(name: &'static str, callback: impl FnOnce() + 'static) -> FailOnceGuard {
        let id = next_reg_id();
        LOCAL.with(|cell| {
            cell.borrow_mut().callbacks.entry(name).or_default().push_back((id, Box::new(callback)));
        });
        FailOnceGuard { id, name, scope: GuardScope::LocalCallback }
    }

    /// Arms `$name` to fail once on any thread operating on `path` until consumed or the guard drops.
    pub fn fail_once_at(name: &'static str, path: &Path) -> FailOnceGuard {
        let id = next_reg_id();
        let norm = normalize_path(path);
        let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.entries.entry((name, norm.clone())).or_default().fail_once.push_back(id);
        FailOnceGuard { id, name, scope: GuardScope::PathFail(norm) }
    }

    /// Arms `$name` to fail repeatedly on any thread operating on `path` until the returned guard drops.
    pub fn fail_while_at(name: &'static str, path: &Path) -> FailWhileGuard {
        let norm = normalize_path(path);
        let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.entries.entry((name, norm.clone())).or_default().fail_while += 1;
        FailWhileGuard { name, path: norm }
    }

    /// Arms `$name` to invoke `callback` once on any thread operating on `path` until consumed or the guard drops.
    pub fn run_once_at(name: &'static str, path: &Path, callback: impl FnOnce() + Send + 'static) -> FailOnceGuard {
        let id = next_reg_id();
        let norm = normalize_path(path);
        let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        reg.entries.entry((name, norm.clone())).or_default().callbacks.push_back((id, Box::new(callback)));
        FailOnceGuard { id, name, scope: GuardScope::PathCallback(norm) }
    }

    /// Disarms any one-shot failure or callback armed for `(name, path)`.
    pub fn disarm_at(name: &'static str, path: &Path) {
        let key = (name, normalize_path(path));
        let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = reg.entries.get_mut(&key) {
            entry.fail_once.clear();
            entry.callbacks.clear();
            if entry.is_empty() {
                reg.entries.remove(&key);
            }
        }
    }

    /// Disarms any thread-local failure or callback armed on the calling thread for `name`.
    pub fn disarm_here(name: &'static str) {
        LOCAL.with(|cell| {
            let mut local = cell.borrow_mut();
            local.fail_ids.remove(name);
            local.callbacks.remove(name);
        });
    }

    /// Checks and consumes a thread-local failure arming for `name`.
    pub fn fails_here(name: &'static str) -> bool {
        LOCAL.with(|cell| {
            let mut local = cell.borrow_mut();
            if let Some(ids) = local.fail_ids.get_mut(name) {
                let fired = ids.pop_front().is_some();
                if ids.is_empty() {
                    local.fail_ids.remove(name);
                }
                fired
            } else {
                false
            }
        })
    }

    /// Checks and consumes a path-scoped (or thread-local) failure arming for `(name, path)`.
    pub fn fails_at(name: &'static str, path: &Path) -> bool {
        if fails_here(name) {
            return true;
        }
        let key = (name, normalize_path(path));
        let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = reg.entries.get_mut(&key) else {
            return false;
        };
        if entry.fail_while > 0 {
            return true;
        }
        if entry.fail_once.pop_front().is_some() {
            if entry.is_empty() {
                reg.entries.remove(&key);
            }
            return true;
        }
        false
    }

    /// Pops and runs one thread-local callback for `name`, if armed.
    pub fn runs_here(name: &'static str) -> bool {
        let cb = LOCAL.with(|cell| {
            let mut local = cell.borrow_mut();
            let cb = local.callbacks.get_mut(name).and_then(VecDeque::pop_front).map(|(_, f)| f);
            if local.callbacks.get(name).is_some_and(VecDeque::is_empty) {
                local.callbacks.remove(name);
            }
            cb
        });
        if let Some(f) = cb {
            f();
            true
        } else {
            false
        }
    }

    /// Pops and runs one path-scoped (or thread-local) callback for `(name, path)`, if armed.
    pub fn runs_at(name: &'static str, path: &Path) -> bool {
        if runs_here(name) {
            return true;
        }
        let key = (name, normalize_path(path));
        let cb = {
            let mut reg = path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let cb = reg.entries.get_mut(&key).and_then(|e| e.callbacks.pop_front()).map(|(_, f)| f);
            if reg.entries.get(&key).is_some_and(PathEntry::is_empty) {
                reg.entries.remove(&key);
            }
            cb
        };
        if let Some(f) = cb {
            f();
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    pub(super) fn has_path_entry(name: &'static str, path: &Path) -> bool {
        let key = (name, normalize_path(path));
        path_registry().lock().unwrap_or_else(std::sync::PoisonError::into_inner).entries.contains_key(&key)
    }

    #[cfg(test)]
    pub(super) fn normalized_path_for_test(path: &Path) -> PathBuf {
        normalize_path(path)
    }
}

#[cfg(feature = "failpoints")]
pub use imp::{
    FailOnceGuard, FailWhileGuard, disarm_at, disarm_here, fail_once_at, fail_once_here, fail_while_at, fails_at,
    fails_here, run_once_at, run_once_here, runs_at, runs_here,
};

#[cfg(all(test, feature = "failpoints"))]
mod tests {
    use std::cell::Cell;
    use std::path::Path;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn thread_scoped_failpoint_fires_only_on_arming_thread_and_once() {
        let _g1 = fail_once_here(points::FS_PUBLISH_RENAME);
        let _g2 = fail_once_here(points::FS_PUBLISH_RENAME);
        assert!(!std::thread::spawn(|| fails_here(points::FS_PUBLISH_RENAME)).join().unwrap());
        assert!(fails_here(points::FS_PUBLISH_RENAME));
        assert!(fails_at(points::FS_PUBLISH_RENAME, Path::new("/unarmed-path")));
        assert!(!fails_here(points::FS_PUBLISH_RENAME));

        let _g3 = fail_once_here(points::FS_PUBLISH_RENAME);
        disarm_here(points::FS_PUBLISH_RENAME);
        assert!(!fails_here(points::FS_PUBLISH_RENAME));

        // Dropping the sole unconsumed guard disarms it completely (kills `!= -> ==` in `Drop`).
        let sole = fail_once_here(points::FS_PUBLISH_RENAME);
        drop(sole);
        assert!(!fails_here(points::FS_PUBLISH_RENAME));

        // Dropping one of two guards leaves the sibling registration intact (catches duplicate IDs).
        let g4 = fail_once_here(points::FS_PUBLISH_RENAME);
        let _g5 = fail_once_here(points::FS_PUBLISH_RENAME);
        drop(g4);
        assert!(fails_here(points::FS_PUBLISH_RENAME));
        assert!(!fails_here(points::FS_PUBLISH_RENAME));
    }

    #[test]
    fn path_scoped_failpoint_fires_across_threads_for_matching_path_only() {
        let p1 = Path::new("/elmdb-fp-one");
        let p2 = Path::new("/elmdb-fp-two");

        let _g1 = fail_once_at(points::CLOSE_INNER_BEFORE_DRAIN, p1);
        let _g2 = fail_once_at(points::CLOSE_INNER_BEFORE_DRAIN, p1);
        assert!(!fails_at(points::CLOSE_INNER_BEFORE_DRAIN, p2));
        assert!(
            std::thread::spawn(|| fails_at(points::CLOSE_INNER_BEFORE_DRAIN, Path::new("/elmdb-fp-one")))
                .join()
                .unwrap()
        );
        assert!(fails_at(points::CLOSE_INNER_BEFORE_DRAIN, p1));
        assert!(!fails_at(points::CLOSE_INNER_BEFORE_DRAIN, p1));
        assert!(!imp::has_path_entry(points::CLOSE_INNER_BEFORE_DRAIN, p1), "exhausted fail_once entry must be pruned");

        let _g3 = fail_once_at(points::FS_PUBLISH_RENAME, p1);
        let _g4 = fail_once_at(points::FS_PUBLISH_RENAME, p2);
        disarm_at(points::FS_PUBLISH_RENAME, p1);
        assert!(!fails_at(points::FS_PUBLISH_RENAME, p1));
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, p1));
        assert!(fails_at(points::FS_PUBLISH_RENAME, p2));
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, p2));

        // Dropping the sole unconsumed path guard prunes it immediately (kills `!= -> ==` in `Drop`).
        let sole_path = fail_once_at(points::FS_PUBLISH_RENAME, p1);
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, p1));
        drop(sole_path);
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, p1));
        assert!(!fails_at(points::FS_PUBLISH_RENAME, p1));

        // Dropping an unconsumed path guard removes only its own registration and prunes when empty.
        let dropped = fail_once_at(points::FS_PUBLISH_RENAME, p1);
        let kept = fail_once_at(points::FS_PUBLISH_RENAME, p1);
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, p1));
        drop(dropped);
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, p1));
        drop(kept);
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, p1));
        assert!(!fails_at(points::FS_PUBLISH_RENAME, p1));
        // Dropping first of two leaves the second live and consumable.
        let d1 = fail_once_at(points::FS_PUBLISH_RENAME, p1);
        let _d2 = fail_once_at(points::FS_PUBLISH_RENAME, p1);
        drop(d1);
        assert!(fails_at(points::FS_PUBLISH_RENAME, p1));
        assert!(!fails_at(points::FS_PUBLISH_RENAME, p1));

        let g1 = fail_while_at(points::FS_PUBLISH_RENAME, p1);
        let g2 = fail_while_at(points::FS_PUBLISH_RENAME, p1);
        assert!(fails_at(points::FS_PUBLISH_RENAME, p1));
        assert!(!fails_at(points::FS_PUBLISH_RENAME, p2));
        drop(g1);
        assert!(fails_at(points::FS_PUBLISH_RENAME, p1), "second guard must keep fail_while active");
        disarm_at(points::FS_PUBLISH_RENAME, p1);
        assert!(fails_at(points::FS_PUBLISH_RENAME, p1), "disarm_at must not cancel live FailWhileGuard");
        drop(g2);
        assert!(!fails_at(points::FS_PUBLISH_RENAME, p1));
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, p1), "dropped FailWhileGuard must prune empty entry");

        // Arming a non-existent child path (including relative and `..` components) must normalize
        // identically before and after creation.
        let base = std::env::temp_dir().join(format!("elmdb-fp-norm-{}", std::process::id()));
        let child = base.join("pending-db-dir");
        let dotdot = base.join("nonexistent-sib").join("..").join(".").join("pending-db-dir");
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        assert_eq!(imp::normalized_path_for_test(&dotdot), imp::normalized_path_for_test(&child));
        let rel_norm = imp::normalized_path_for_test(Path::new("./elmdb-pending-rel-dir"));
        assert!(rel_norm.is_absolute(), "relative nonexistent path must resolve against cwd: {rel_norm:?}");
        assert_eq!(rel_norm, imp::normalized_path_for_test(Path::new("elmdb-pending-rel-dir")));
        let _g_norm = fail_once_at(points::CLOSE_INNER_BEFORE_DRAIN, &dotdot);
        std::fs::create_dir_all(&child).unwrap();
        assert!(fails_at(points::CLOSE_INNER_BEFORE_DRAIN, &child));
        assert!(!imp::has_path_entry(points::CLOSE_INNER_BEFORE_DRAIN, &child));
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn run_points_fire_once_on_thread_or_path_and_coexist_with_fail_entries() {
        let local_count = Rc::new(Cell::new(0usize));
        let c1 = Rc::clone(&local_count);
        let c2 = Rc::clone(&local_count);
        let _r1 = run_once_here(points::CLOSE_INNER_BEFORE_DRAIN, move || c1.set(c1.get() + 1));
        let _r2 = run_once_here(points::CLOSE_INNER_BEFORE_DRAIN, move || c2.set(c2.get() + 1));
        assert!(!std::thread::spawn(|| runs_here(points::CLOSE_INNER_BEFORE_DRAIN)).join().unwrap());
        assert_eq!(local_count.get(), 0);
        assert!(runs_here(points::CLOSE_INNER_BEFORE_DRAIN));
        assert!(runs_at(points::CLOSE_INNER_BEFORE_DRAIN, Path::new("/unarmed-path")));
        assert!(!runs_here(points::CLOSE_INNER_BEFORE_DRAIN));
        assert_eq!(local_count.get(), 2);

        // Dropping an unconsumed callback guard removes only that registration without firing it.
        let c_drop = Rc::clone(&local_count);
        let c_keep = Rc::clone(&local_count);
        let r_drop = run_once_here(points::CLOSE_INNER_BEFORE_DRAIN, move || c_drop.set(c_drop.get() + 10));
        let _r_keep = run_once_here(points::CLOSE_INNER_BEFORE_DRAIN, move || c_keep.set(c_keep.get() + 1));
        drop(r_drop);
        assert!(runs_here(points::CLOSE_INNER_BEFORE_DRAIN));
        assert!(!runs_here(points::CLOSE_INNER_BEFORE_DRAIN));
        assert_eq!(local_count.get(), 3);

        let path = Path::new("/elmdb-run-mixed");
        let path_count = Arc::new(AtomicUsize::new(0));
        let pc1 = Arc::clone(&path_count);
        let pc2 = Arc::clone(&path_count);
        let _pr1 = run_once_at(points::FS_PUBLISH_RENAME, path, move || {
            pc1.fetch_add(1, Ordering::SeqCst);
        });
        // `fails_at` on a callback-only entry (`fail_once == 0 && fail_while == 0`) must return false!
        assert!(!fails_at(points::FS_PUBLISH_RENAME, path));

        // Mix a second callback + `fail_once_at` + `fail_while_at` on the same `(name, path)`.
        let _pr2 = run_once_at(points::FS_PUBLISH_RENAME, path, move || {
            pc2.fetch_add(1, Ordering::SeqCst);
        });
        let _pf1 = fail_once_at(points::FS_PUBLISH_RENAME, path);
        let guard = fail_while_at(points::FS_PUBLISH_RENAME, path);

        assert!(!runs_at(points::FS_PUBLISH_RENAME, Path::new("/elmdb-run-other")));
        assert!(
            std::thread::spawn(|| runs_at(points::FS_PUBLISH_RENAME, Path::new("/elmdb-run-mixed"))).join().unwrap()
        );
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, path), "second callback & fails still live");
        assert!(runs_at(points::FS_PUBLISH_RENAME, path));
        assert!(!runs_at(points::FS_PUBLISH_RENAME, path));
        assert_eq!(path_count.load(Ordering::SeqCst), 2);
        assert!(
            imp::has_path_entry(points::FS_PUBLISH_RENAME, path),
            "fail_while & fail_once must survive callback drain"
        );

        // Dropping `guard` while `fail_once > 0` must keep the entry until `fail_once` is consumed.
        drop(guard);
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, path));
        assert!(fails_at(points::FS_PUBLISH_RENAME, path));
        assert!(!fails_at(points::FS_PUBLISH_RENAME, path));
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, path));

        // Dropping `guard` while a callback is still armed must keep the entry until the callback runs.
        let g3 = fail_while_at(points::FS_PUBLISH_RENAME, path);
        let pc3 = Arc::clone(&path_count);
        let _pr3 = run_once_at(points::FS_PUBLISH_RENAME, path, move || {
            pc3.fetch_add(1, Ordering::SeqCst);
        });
        drop(g3);
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, path));
        assert!(runs_at(points::FS_PUBLISH_RENAME, path));
        assert_eq!(path_count.load(Ordering::SeqCst), 3);
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, path));

        // Running the sole callback while `fail_once == 0 && fail_while == 1` must keep the entry
        // alive for the live `FailWhileGuard` (kills `&& -> ||` on `runs_at` cleanup).
        let g4 = fail_while_at(points::FS_PUBLISH_RENAME, path);
        let pc4 = Arc::clone(&path_count);
        let _pr4 = run_once_at(points::FS_PUBLISH_RENAME, path, move || {
            pc4.fetch_add(1, Ordering::SeqCst);
        });
        assert!(runs_at(points::FS_PUBLISH_RENAME, path));
        assert_eq!(path_count.load(Ordering::SeqCst), 4);
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, path));
        assert!(fails_at(points::FS_PUBLISH_RENAME, path));
        drop(g4);
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, path));

        // Dropping an unconsumed path callback guard removes only that registration and prunes when empty.
        let pc5 = Arc::clone(&path_count);
        let pc6 = Arc::clone(&path_count);
        let pr5 = run_once_at(points::FS_PUBLISH_RENAME, path, move || {
            pc5.fetch_add(10, Ordering::SeqCst);
        });
        let pr6 = run_once_at(points::FS_PUBLISH_RENAME, path, move || {
            pc6.fetch_add(1, Ordering::SeqCst);
        });
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, path));
        drop(pr5);
        assert!(imp::has_path_entry(points::FS_PUBLISH_RENAME, path));
        drop(pr6);
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, path));
        assert!(!runs_at(points::FS_PUBLISH_RENAME, path));
        assert_eq!(path_count.load(Ordering::SeqCst), 4);
        // Dropping first of two path callbacks leaves the second armed and runnable.
        let pc7 = Arc::clone(&path_count);
        let pc8 = Arc::clone(&path_count);
        let pr7 = run_once_at(points::FS_PUBLISH_RENAME, path, move || {
            pc7.fetch_add(10, Ordering::SeqCst);
        });
        let _pr8 = run_once_at(points::FS_PUBLISH_RENAME, path, move || {
            pc8.fetch_add(1, Ordering::SeqCst);
        });
        drop(pr7);
        assert!(runs_at(points::FS_PUBLISH_RENAME, path));
        assert_eq!(path_count.load(Ordering::SeqCst), 5);
        assert!(!imp::has_path_entry(points::FS_PUBLISH_RENAME, path));
    }
}
