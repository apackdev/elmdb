//! Closing what is open as Node ends. Node runs no destructor as a process exits, so a database still open then would
//! never close cleanly: an unclosed Hardwood writer leaves its session lock file and unsynced commits until the next
//! opener recovers the directory.
//!
//! - **A process exit** — a natural end or `process.exit` — runs C's `exit`, which runs the `atexit` handler this
//!   registers after every JavaScript `exit` listener, whatever a program did to those: it closes every database the
//!   process still has open.
//! - **A worker thread's end** runs its environment's cleanup hook, which closes the databases that environment opened.
//!
//! A signal that kills the process runs neither. A database a unit still holds is left as it is, since the unit's
//! transaction is the unit's to end; a later open at the same path clears what it left. When the unit's own callback
//! ended the process, it is left at once: the unit can't end any more.

use std::os::raw::c_int;
use std::sync::{Arc, Mutex, Once, Weak};
use std::time::Duration;

use napi::bindgen_prelude::*;

type Opened = Arc<Mutex<Vec<Weak<elmdb::Database>>>>;

/// How long a close waits for an operation still holding a database before leaving it as it is
const CLOSE_WAIT: Duration = Duration::from_secs(1);

/// Every database this binary opened in the process, for the exit handler
static PROCESS: Mutex<Vec<Weak<elmdb::Database>>> = Mutex::new(Vec::new());
static AT_EXIT: Once = Once::new();

/// The databases that wait for a JavaScript callback to return, by address: once for each such callback. The thread-locals
/// that know a thread's units are gone when the exit handler runs, since C's `exit` destroys them first.
static CALLING_BACK: Mutex<Vec<usize>> = Mutex::new(Vec::new());

/// Kept while a database waits for a JavaScript callback of a unit, a read or a hook to return
pub struct CallingBack(usize);

impl CallingBack {
    /// `address` is the database's, from [`address`].
    pub fn new(address: usize) -> Self {
        CALLING_BACK.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(address);
        Self(address)
    }
}

impl Drop for CallingBack {
    fn drop(&mut self) {
        let mut calling = CALLING_BACK.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(last) = calling.iter().rposition(|address| *address == self.0) {
            calling.remove(last);
        }
    }
}

/// What tells one open database from another in [`CallingBack`]
pub fn address(db: &elmdb::Database) -> usize {
    std::ptr::from_ref(db) as usize
}

unsafe extern "C" {
    fn atexit(handler: extern "C" fn()) -> c_int;
}

fn close_all(open: Vec<Weak<elmdb::Database>>) {
    for db in open.iter().filter_map(Weak::upgrade) {
        let _ = db.close_within(Some(CLOSE_WAIT));
    }
}

extern "C" fn close_at_process_exit() {
    // A panic that unwound out of here would cross into C's `exit`, which aborts: a close that panics is left, as
    // one that fails is
    let _ = crate::panics::caught("the close at the process's exit", || {
        // A lock poisoned by a panic elsewhere still holds the list
        let open = std::mem::take(&mut *PROCESS.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
        // On Windows `exit` has ended every other thread before this runs, each database's sync and index threads
        // among them, so the close waits on none of them
        let calling = CALLING_BACK.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        for db in open.iter().filter_map(Weak::upgrade) {
            // A callback that runs now is the one that ended the process: what waits for it would wait in vain
            let wait = if calling.contains(&address(&db)) { Duration::ZERO } else { CLOSE_WAIT };
            let _ = db.close_at_exit(wait);
        }
    });
}

/// The environment's list of the databases it opened, made with its cleanup hook on its first open
fn opened(env: &Env) -> Result<Opened> {
    if let Some(opened) = env.get_instance_data::<Opened>()? {
        return Ok(Arc::clone(opened));
    }
    let opened: Opened = Arc::default();
    env.set_instance_data(Arc::clone(&opened), (), |_| {})?;
    let at_teardown = Arc::clone(&opened);
    env.add_env_cleanup_hook((), move |()| {
        // As at the process's exit: a panic here would unwind into Node as it tears the environment down
        let _ = crate::panics::caught("the close at an environment's end", || {
            let open = std::mem::take(&mut *at_teardown.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
            close_all(open);
        });
    })?;
    Ok(opened)
}

/// Handle pre-registered on the JS thread when an open starts (including `openAsync`),
/// allowing the worker thread to register the newly opened `Database` immediately upon open
/// rather than waiting for Promise resolution.
pub struct ExitRegistrar {
    opened: Opened,
}

impl ExitRegistrar {
    pub fn register(&self, db: &Arc<elmdb::Database>) {
        for list in [
            &mut *self.opened.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
            &mut *PROCESS.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
        ] {
            list.retain(|held| held.strong_count() > 0);
            list.push(Arc::downgrade(db));
        }
    }
}

/// Ensures the process `atexit` handler and environment cleanup hook are registered up front
/// and returns a `Send` registrar handle for synchronous or async database opens.
pub fn prepare_close_at_exit(env: &Env) -> Result<ExitRegistrar> {
    AT_EXIT.call_once(|| {
        // SAFETY: `close_at_process_exit` is a plain function that catches what would unwind, and doesn't call back
        // into the runtime `exit` is tearing down; registering it has no other effect
        unsafe {
            atexit(close_at_process_exit);
        }
    });
    let opened = opened(env)?;
    Ok(ExitRegistrar { opened })
}

/// Keeps `db` to be closed as its environment or the process ends, if it is still open then
pub fn close_at_exit(env: &Env, db: &Arc<elmdb::Database>) -> Result<()> {
    prepare_close_at_exit(env)?.register(db);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use elmdb::OpenOptions;

    use super::{CALLING_BACK, CallingBack, ExitRegistrar, Opened, address};

    #[test]
    fn a_database_waits_for_as_many_callbacks_as_are_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let open = |name| elmdb::Database::open(tmp.path().join(name), OpenOptions::default()).unwrap();
        let (a, b) = (Box::new(open("a")), Box::new(open("b")));
        // No other test of this process keeps one for these two addresses while both databases live.
        let waits = || {
            let calling = CALLING_BACK.lock().unwrap();
            [&a, &b].map(|db| calling.iter().filter(|kept| **kept == std::ptr::from_ref(&**db).addr()).count())
        };
        assert_eq!(waits(), [0, 0]);
        let outer = CallingBack::new(address(&a));
        let other = CallingBack::new(address(&b));
        let inner = CallingBack::new(address(&a));
        assert_eq!(waits(), [2, 1]);
        drop(inner);
        assert_eq!(waits(), [1, 1], "the outer callback of the same database still runs");
        drop(outer);
        assert_eq!(waits(), [0, 1]);
        drop(other);
        assert_eq!(waits(), [0, 0]);
        a.close().unwrap();
        b.close().unwrap();
    }

    #[test]
    fn exit_registrar_tracks_live_handles_and_prunes_dropped_ones() {
        let tmp = tempfile::tempdir().unwrap();
        let opened: Opened = Arc::default();
        let registrar = ExitRegistrar { opened: Arc::clone(&opened) };

        let db1 = Arc::new(elmdb::Database::open(tmp.path().join("d1"), OpenOptions::default()).unwrap());
        registrar.register(&db1);
        assert_eq!(opened.lock().unwrap().len(), 1);

        // Drop `db1` (strong_count -> 0), keep `db2` with strong_count == 2 and `db3` with strong_count == 1.
        db1.close().unwrap();
        drop(db1);

        let db2 = Arc::new(elmdb::Database::open(tmp.path().join("d2"), OpenOptions::default()).unwrap());
        let db2_extra = Arc::clone(&db2);
        registrar.register(&db2);
        assert_eq!(opened.lock().unwrap().len(), 1, "dropped handle must be pruned");

        let db3 = Arc::new(elmdb::Database::open(tmp.path().join("d3"), OpenOptions::default()).unwrap());
        registrar.register(&db3);
        assert_eq!(opened.lock().unwrap().len(), 2, "both strong_count==2 and strong_count==1 handles must stay");

        let to_close = std::mem::take(&mut *opened.lock().unwrap());
        super::close_all(to_close);
        assert_eq!(db2.stats().unwrap_err().code, elmdb::ErrorCode::Closed);
        assert_eq!(db3.stats().unwrap_err().code, elmdb::ErrorCode::Closed);
        drop(db2_extra);
    }
}
