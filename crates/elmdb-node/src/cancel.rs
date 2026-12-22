//! Stops a query that runs on a thread of the pool when the caller's `AbortSignal` aborts. The engine asks the flag
//! between batches of work, so the query ends soon after, and its promise rejects with `CANCELLED` once it has. The
//! error's `cause` is the signal's `reason`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use napi::bindgen_prelude::*;
use napi_derive::napi;

use crate::Code;
use crate::hooks::read_failed;
use crate::options::Options;

/// Options for `Database.queryAsync`.
#[napi(object)]
pub struct QueryAsyncOptions<'env> {
    /// An `AbortSignal`. Stops the query when it aborts. The promise then rejects with `CANCELLED`, with the signal's `reason` as `cause`.
    #[napi(
        ts_type = "{ readonly aborted: boolean; readonly reason?: unknown; addEventListener(type: 'abort', listener: () => void): void; removeEventListener(type: 'abort', listener: () => void): void }"
    )]
    pub signal: Option<Unknown<'env>>,
}

impl Options for QueryAsyncOptions<'_> {
    const NAME: &'static str = "queryAsync options";
    const KEYS: &'static [&'static str] = &["signal"];
}

type Listener = FunctionRef<(), ()>;

/// A query's hold on the signal that can stop it, from its start until it has settled
pub struct Cancel {
    flag: Arc<AtomicBool>,
    signal: ObjectRef<false>,
    listener: Listener,
}

impl Cancel {
    /// Starts to listen. A signal that has aborted already stops the query before it reads anything.
    pub fn on(env: &Env, signal: Unknown<'_>) -> Result<Self, Code> {
        let flag = Arc::new(AtomicBool::new(false));
        let raised = flag.clone();
        let start = || -> napi::Result<Self> {
            let signal = signal.coerce_to_object()?;
            flag.store(signal.get_named_property::<bool>("aborted")?, Ordering::Relaxed);
            let listener = env.create_function_from_closure("cancelQuery", move |_| {
                raised.store(true, Ordering::Relaxed);
                Ok(())
            })?;
            listen(&signal, "addEventListener", listener)?;
            Ok(Self { flag, signal: signal.create_ref()?, listener: listener.create_ref()? })
        };
        start().map_err(|_| read_failed(env.raw(), "signal must be an AbortSignal"))
    }

    /// The flag for the query's `ExecBudgets`
    pub fn flag(&self) -> Arc<AtomicBool> {
        self.flag.clone()
    }

    /// Why the signal aborted
    pub fn reason(&self, env: &Env) -> Option<napi::Error> {
        let reason = self.signal.get_value(env).ok()?.get_named_property::<Unknown>("reason").ok()?;
        Some(napi::Error::from_unknown_without_coercion(reason))
    }

    /// Leaves the signal as it was. An application may use one signal for all it does, and would collect a listener for
    /// every query it ever made.
    pub fn stop_listening(self, env: &Env) -> napi::Result<()> {
        let signal = self.signal.get_value(env)?;
        let removed = listen(&signal, "removeEventListener", self.listener.borrow_back(env)?);
        self.signal.unref(env)?;
        removed
    }
}

/// Calls `signal[method]('abort', listener)`
fn listen(signal: &Object<'_>, method: &str, listener: Function<'_, (), ()>) -> napi::Result<()> {
    let call = signal.get_named_property::<Function<FnArgs<(&str, Function<(), ()>)>, Unknown>>(method)?;
    call.apply(*signal, FnArgs::from(("abort", listener)))?;
    Ok(())
}
