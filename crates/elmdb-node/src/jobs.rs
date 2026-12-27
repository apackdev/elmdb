//! Work done on another thread, answered on the event loop: a check, a rebuild or a backup, which can take as long as the
//! database is large. Each is a job of its own, holding its own hold on the database. A close waits up to five seconds
//! for one that is running, and then fails; one not yet started when the close takes the database runs against no store and
//! rejects with `CLOSED`, having done nothing. A panic in the work is the handle's, as a read's is (`panics.rs`). A failure
//! is elmdb's, and reaches JavaScript with its code.
//!
//! What only reads is a `Job` on Node's worker pool. A rebuild, a flush, a sync and an open run on threads of elmdb's own
//! (`Writers`): each can wait for the unit that the JavaScript thread holds, and Node joins its pool as the process ends. A
//! callback of that unit that calls `process.exit()` would never see the end.
//!
//! A rebuild writes, in one unit of its own, and takes the database's write lock as any write does: a write the
//! calling thread makes while it runs waits for it, and one made before it has the lock commits first. Either order
//! leaves derived data matching primary data, since a rebuild derives from what is committed when it begins. It is
//! refused when asked for inside a unit, as a write to another handle is.

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use elmdb::ErrorCode;
use napi::bindgen_prelude::*;
use napi::{Env, Task};

use crate::cancel::Cancel;
use crate::panics::{Health, Held};
use crate::{Code, to_js};

/// The work a job does on the database
type Work<T> = Box<dyn FnOnce(&elmdb::Database) -> elmdb::Result<T> + Send>;

/// Work on the database, on a thread of the pool, answering `T` as `convert` makes it of JavaScript's values `V`
pub struct Job<T, V> {
    db: Held,
    health: Health,
    export: &'static str,
    work: Option<Work<T>>,
    convert: fn(&Env, T) -> napi::Result<V>,
    failed: Option<elmdb::Error>,
    cancel: Option<Cancel>,
}

impl<T, V> Job<T, V> {
    pub fn new(
        db: Held,
        health: Health,
        export: &'static str,
        work: impl FnOnce(&elmdb::Database) -> elmdb::Result<T> + Send + 'static,
        convert: fn(&Env, T) -> napi::Result<V>,
    ) -> Self {
        Job { db, health, export, work: Some(Box::new(work)), convert, failed: None, cancel: None }
    }

    /// Stops listening to `cancel` once the job has settled, and gives a `CANCELLED` job the signal's reason
    pub fn cancelled_by(mut self, cancel: Option<Cancel>) -> Self {
        self.cancel = cancel;
        self
    }
}

impl<T: Send + 'static, V: ToNapiValue + TypeName> Task for Job<T, V> {
    type Output = T;
    type JsValue = V;

    fn compute(&mut self) -> napi::Result<T> {
        let Some(work) = self.work.take() else {
            return Err(napi::Error::from_reason("This job has already run".to_owned()));
        };
        let db = &self.db;
        let ran = self.health.caught(self.export, || work(db));
        ran.and_then(|done| done).map_err(|error| {
            let reason = error.message.clone();
            self.failed = Some(error);
            napi::Error::from_reason(reason)
        })
    }

    fn resolve(&mut self, env: Env, output: T) -> napi::Result<V> {
        (self.convert)(&env, output)
    }

    fn reject(&mut self, env: Env, error: napi::Error) -> napi::Result<V> {
        let Some(failed) = self.failed.take() else { return Err(error) };
        let cancelled = failed.code == ErrorCode::Cancelled;
        let mut error = crate::to_js(failed);
        if cancelled && let Some(reason) = self.cancel.as_ref().and_then(|cancel| cancel.reason(&env)) {
            error.set_cause(reason);
        }
        Err(crate::code_err_to_raw(&env, error))
    }

    fn finally(self, env: Env) -> napi::Result<()> {
        self.cancel.map_or(Ok(()), |cancel| cancel.stop_listening(&env))
    }
}

/// A job's answer of JSON, made JavaScript's value via the unified JSON-to-JS converter
#[allow(dead_code)]
pub fn value(env: &Env, answer: serde_json::Value) -> napi::Result<Unknown<'static>> {
    crate::json_value_to_js(env, answer)
}

/// A job's lossless canonical query answer, converted directly to native JS `Date` / `Uint8Array` / objects
pub fn canonical_answer(env: &Env, answer: elmdb::protocol::CanonicalQueryAnswer) -> napi::Result<Unknown<'static>> {
    crate::canonical_answer_to_js(env, &answer)
}

/// A job that answers nothing
pub fn nothing(_: &Env, _: ()) -> napi::Result<()> {
    Ok(())
}

/// The threads that open databases
pub static OPENINGS: LazyLock<Arc<Writers>> = LazyLock::new(Arc::default);

/// How many threads do the writes of one handle, as many as Node's pool has. A write waits for the others in any case, but
/// a sync need not wait for a rebuild.
const WRITE_THREADS: usize = 4;
/// As a thread of Node's pool has
const WRITE_STACK: usize = 8 << 20;

/// Threads for what may wait for a writer: those of one handle, or `OPENINGS`. Each ends when nothing is left to do.
#[derive(Default)]
pub struct Writers(Mutex<Waiting>);

#[derive(Default)]
struct Waiting {
    jobs: VecDeque<Box<dyn FnOnce() + Send>>,
    threads: usize,
}

impl Writers {
    fn submit(self: &Arc<Self>, job: Box<dyn FnOnce() + Send>) -> io::Result<()> {
        let mut waiting = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.jobs.push_back(job);
        if waiting.threads == WRITE_THREADS {
            return Ok(());
        }
        let writers = Arc::clone(self);
        let thread = std::thread::Builder::new().name("elmdb-write".to_owned()).stack_size(WRITE_STACK);
        match thread.spawn(move || writers.work()) {
            Ok(_) => waiting.threads += 1,
            // Without a thread there was no other job either.
            Err(error) if waiting.threads == 0 => {
                waiting.jobs.pop_back();
                return Err(error);
            }
            Err(_) => {}
        }
        Ok(())
    }

    fn work(&self) {
        loop {
            let job = {
                let mut waiting = self.0.lock().unwrap_or_else(PoisonError::into_inner);
                let Some(job) = waiting.jobs.pop_front() else {
                    waiting.threads -= 1;
                    return;
                };
                job
            };
            // The work catches its own. This is for the way back to JavaScript.
            let _ = crate::panics::caught("answering a promise", job);
        }
    }

    /// Does `work` on one of these threads, for a promise that settles with what `answer` makes of it on the event loop.
    /// `work` catches its own panics.
    pub fn promise<T: Send + 'static, V: ToNapiValue + 'static>(
        self: &Arc<Self>,
        env: &Env,
        work: impl FnOnce() -> T + Send + 'static,
        answer: impl FnOnce(&Env, T) -> napi::Result<V> + Send + 'static,
    ) -> Result<Unknown<'static>, Code> {
        let internal = |error: napi::Error| napi::Error::new(Code::from(ErrorCode::Internal), error.reason);
        let (deferred, promise) = env.create_deferred::<V, _>().map_err(internal)?;
        let raw = promise.raw();
        let job = move || {
            let done = work();
            deferred.resolve(move |env| answer(&env, done));
        };
        self.submit(Box::new(job))
            .map_err(|error| to_js(elmdb::Error::new(ErrorCode::Io, format!("cannot start a thread: {error}"))))?;
        // SAFETY: `raw` is the promise just created on `env`.
        unsafe { Unknown::from_napi_value(env.raw(), raw) }.map_err(internal)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::channel;
    use std::time::Duration;

    use super::*;

    #[test]
    fn writes_run_on_a_few_threads_that_end_when_nothing_is_left() {
        let writers = Arc::new(Writers::default());
        let (started, starts) = channel();
        let (release, held) = channel::<()>();
        let held = Arc::new(Mutex::new(held));
        for job in 0..WRITE_THREADS + 2 {
            let (started, held) = (started.clone(), Arc::clone(&held));
            let run = move || {
                started.send(job).unwrap();
                held.lock().unwrap().recv().unwrap();
                assert_ne!(job, 1, "a panic does not end the thread's work");
            };
            writers.submit(Box::new(run)).unwrap();
        }
        let soon = Duration::from_secs(20);
        let mut first: Vec<_> = (0..WRITE_THREADS).map(|_| starts.recv_timeout(soon).unwrap()).collect();
        first.sort_unstable();
        assert_eq!(first, (0..WRITE_THREADS).collect::<Vec<_>>());
        assert_eq!(writers.0.lock().unwrap().threads, WRITE_THREADS);
        assert!(starts.try_recv().is_err(), "the others wait for a thread");
        for _ in 0..WRITE_THREADS + 2 {
            release.send(()).unwrap();
        }
        assert_eq!(starts.recv_timeout(soon).unwrap(), WRITE_THREADS);
        assert_eq!(starts.recv_timeout(soon).unwrap(), WRITE_THREADS + 1);
        let end = std::time::Instant::now() + soon;
        while writers.0.lock().unwrap().threads > 0 {
            assert!(std::time::Instant::now() < end, "the threads must end");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}
