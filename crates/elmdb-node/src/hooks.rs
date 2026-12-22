use crate::*;

use crate::codec::*;

// ---------------------------------------------------------------------------
// Thread-local registry for synchronous JS `beforeCommit` hooks (zero unsafe)
// ---------------------------------------------------------------------------

pub(crate) type JsHookEntry = (napi::sys::napi_env, FunctionRef<serde_json::Value, Unknown<'static>>);

pub(crate) static NEXT_JS_HOOK_KEY: AtomicU64 = AtomicU64::new(1);

thread_local! {
    pub(crate) static JS_HOOKS: RefCell<HashMap<u64, JsHookEntry>> = RefCell::new(HashMap::new());
    /// Tracks which `napi_env` pointers already have an env cleanup hook registered to drain `JS_HOOKS`
    /// BEFORE Node destroys `napi_env` (preventing `FunctionRef::drop` UAF at worker/process teardown).
    static CLEANUP_REGISTERED: RefCell<std::collections::HashSet<usize>> = RefCell::new(std::collections::HashSet::new());
}

pub(crate) fn ensure_js_hook_env_cleanup(env: &Env) -> Result<(), Code> {
    let raw_key = env.raw() as usize;
    let already = CLEANUP_REGISTERED.with(|s| s.borrow().contains(&raw_key));
    if already {
        return Ok(());
    }
    env.add_env_cleanup_hook(raw_key, |env_addr| {
        let _ = panics::caught("draining JS beforeCommit hooks at env teardown", || {
            let _ = JS_HOOKS.try_with(|m| {
                let mut map = m.borrow_mut();
                map.retain(|_, (hook_env, _)| (*hook_env as usize) != env_addr);
            });
            let _ = HOOK_THREW.try_with(RefCell::take);
            let _ = CLEANUP_REGISTERED.try_with(|s| {
                s.borrow_mut().remove(&env_addr);
            });
        });
    })
    .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))?;
    CLEANUP_REGISTERED.with(|s| s.borrow_mut().insert(raw_key));
    Ok(())
}

pub(crate) fn js_safe_seq_f64(seq: u64) -> std::result::Result<f64, ElmdbError> {
    if seq > MAX_SAFE_JS_U64 {
        return Err(ElmdbError::new(
            ErrorCode::ResourceLimit,
            format!("commit sequence {seq} exceeds JavaScript Number.MAX_SAFE_INTEGER ({MAX_SAFE_JS_U64})"),
        ));
    }
    Ok(seq as f64)
}

pub(crate) fn take_pending_exception(raw_env: napi::sys::napi_env) -> Option<napi::sys::napi_value> {
    let mut is_pending = false;
    // SAFETY: `raw_env` is the active N-API environment on the current JS thread.
    if unsafe { napi::sys::napi_is_exception_pending(raw_env, &mut is_pending) } == napi::sys::Status::napi_ok
        && is_pending
    {
        let mut raw_exc = std::ptr::null_mut();
        // SAFETY: `raw_env` is the active N-API environment on the current JS thread, and `raw_exc` a local to write
        // to.
        if unsafe { napi::sys::napi_get_and_clear_last_exception(raw_env, &mut raw_exc) } == napi::sys::Status::napi_ok
            && !raw_exc.is_null()
        {
            return Some(raw_exc);
        }
    }
    None
}

pub(crate) fn clear_pending_exception(raw_env: napi::sys::napi_env) {
    let _ = take_pending_exception(raw_env);
}

/// What JavaScript threw, kept as it is to be the `cause` of the error elmdb throws for it
fn thrown_value(raw_env: napi::sys::napi_env, raw_exc: napi::sys::napi_value) -> napi::Error {
    // SAFETY: `raw_exc` was just taken from `raw_env` as its pending exception, on the JS thread that owns both.
    let value = unsafe { Unknown::from_raw_unchecked(raw_env, raw_exc) };
    napi::Error::from_unknown_without_coercion(value)
}

/// The refusal of an argument that could not be read. When its own code threw, as a getter or a Proxy trap can, the
/// message ends with that error's and the error itself is the `cause`.
pub(crate) fn read_failed(raw_env: napi::sys::napi_env, what: impl Into<String>) -> napi::Error<Code> {
    let what = what.into();
    let Some(cause) = take_pending_exception(raw_env).map(|raw_exc| thrown_value(raw_env, raw_exc)) else {
        return bad_arg(what);
    };
    let mut error = bad_arg(if cause.reason.is_empty() { what } else { format!("{what}: {}", cause.reason) });
    error.set_cause(cause);
    error
}

thread_local! {
    /// What the last `beforeCommit` hook to fail on this thread threw, with the message its `HOOK_ABORTED` has. The error
    /// passes through the engine, which carries no JavaScript value, so `to_js` puts the two together again.
    static HOOK_THREW: RefCell<Option<(String, napi::Error)>> = const { RefCell::new(None) };
}

/// The value a hook threw to abort with `message`, if that is what this thread's last failed hook did
pub(crate) fn take_hook_cause(message: &str) -> Option<napi::Error> {
    HOOK_THREW.with(|last| last.borrow_mut().take_if(|(threw, _)| threw == message)).map(|(_, cause)| cause)
}

pub(crate) fn extract_hook_error_value(
    raw_env: napi::sys::napi_env,
    raw_exc: Option<napi::sys::napi_value>,
    err: napi::Error,
) -> ElmdbError {
    let mut js_code: Option<String> = None;
    let mut extracted: Option<String> = None;

    if let Some(raw_exc) = raw_exc
        // SAFETY: `raw_exc` was taken from `raw_env`, the environment of this JS thread, as its pending exception.
        && let Ok(exc) = unsafe { Unknown::from_napi_value(raw_env, raw_exc) }
    {
        if let Ok(vtype) = exc.get_type()
            && matches!(vtype, ValueType::Object | ValueType::Function)
            && let Ok(obj) = exc.coerce_to_object()
        {
            if let Ok(code_val) = obj.get_named_property_unchecked::<Unknown<'_>>("code")
                && matches!(code_val.get_type(), Ok(ValueType::String))
                && let Ok(js_str) = code_val.coerce_to_string()
                && let Ok(utf8) = js_str.into_utf8()
                && let Ok(s) = utf8.as_str()
            {
                js_code = Some(s.to_owned());
            }
            // Clear any exception thrown by a hostile `.code` getter before reading `.message`.
            clear_pending_exception(raw_env);

            if let Ok(msg_val) = obj.get_named_property_unchecked::<Unknown<'_>>("message")
                && matches!(msg_val.get_type(), Ok(ValueType::String))
                && let Ok(js_str) = msg_val.coerce_to_string()
                && let Ok(utf8) = js_str.into_utf8()
                && let Ok(s) = utf8.as_str()
                && !s.is_empty()
            {
                extracted = Some(s.to_owned());
            }
            // If reading `.message` threw a hostile getter error, clear it before falling back.
            clear_pending_exception(raw_env);
        }

        if extracted.is_none() {
            if let Ok(js_str) = exc.coerce_to_string()
                && let Ok(utf8) = js_str.into_utf8()
                && let Ok(s) = utf8.as_str()
                && !s.is_empty()
            {
                extracted = Some(s.to_owned());
            }
            clear_pending_exception(raw_env);
        }
    }

    let message = extracted
        .or_else(|| (!err.reason.is_empty()).then_some(err.reason))
        .unwrap_or_else(|| "beforeCommit hook aborted".to_owned());
    let code = match js_code.as_deref() {
        Some(c) if c == ErrorCode::AsyncCallbackForbidden.as_str() => ErrorCode::AsyncCallbackForbidden,
        _ => ErrorCode::HookAborted,
    };
    let threw = raw_exc.map(|raw_exc| (message.clone(), thrown_value(raw_env, raw_exc)));
    // The value replaced is dropped after the borrow ends, since releasing it calls into N-API.
    let _before = HOOK_THREW.with(|last| last.replace(threw));
    ElmdbError::new(code, message)
}

/// Clears any pending N-API exception raised by a JS `beforeCommit` hook, extracts its `.message`
/// (or `String(err)` fallback), and returns `ElmdbError(HookAborted, message)` with a clean N-API env.
pub(crate) fn extract_and_clear_hook_error(env: &Env, err: napi::Error) -> ElmdbError {
    let raw_env = env.raw();
    let raw_exc = take_pending_exception(raw_env);
    extract_hook_error_value(raw_env, raw_exc, err)
}

/// Calls a synchronous JS `beforeCommit` callback via raw `napi_call_function` so any thrown JS value
/// (Error objects, primitive strings/numbers, or objects with throwing getters) is inspected and cleared
/// directly without collapsing primitives to `"Create Error reference failed"`.
pub(crate) fn call_js_hook_sync<'env>(
    env: &'env Env,
    func: Function<'env, serde_json::Value, Unknown<'static>>,
    payload: serde_json::Value,
) -> elmdb::Result<Unknown<'static>> {
    let raw_env = env.raw();
    let arg_val = json_value_to_js(env, payload).map_err(|e| extract_and_clear_hook_error(env, e))?;
    let raw_arg = arg_val.raw();
    let mut recv = std::ptr::null_mut();
    let mut ret = std::ptr::null_mut();
    // SAFETY: `raw_env`, `func.raw()`, and `raw_arg` are valid N-API handles on this JS thread.
    let recv_status = unsafe { napi::sys::napi_get_undefined(raw_env, &mut recv) };
    if recv_status != napi::sys::Status::napi_ok {
        return Err(extract_and_clear_hook_error(env, napi::Error::from_status(napi::Status::from(recv_status))));
    }
    // SAFETY: `recv` is `undefined`, `func` a JS function, and `raw_arg` the one argument that the count names.
    let status = unsafe { napi::sys::napi_call_function(raw_env, recv, func.raw(), 1, &raw_arg, &mut ret) };
    if status != napi::sys::Status::napi_ok {
        return Err(extract_and_clear_hook_error(env, napi::Error::from_status(napi::Status::from(status))));
    }
    // SAFETY: `ret` was initialized by a successful `napi_call_function`.
    unsafe { Unknown::from_napi_value(raw_env, ret) }.map_err(|e| extract_and_clear_hook_error(env, e))
}

/// Capture Node's function brand check once per handle. It works across realms and
/// does not inspect user-defined properties of the callback. N-API itself only
/// has a Promise brand check, which is too late to prevent an async continuation.
pub(crate) struct AsyncChecker(Option<FunctionRef<Unknown<'static>, bool>>);

impl AsyncChecker {
    pub(crate) fn new(env: &Env) -> napi::Result<Self> {
        let process: Object = env.get_global()?.get_named_property("process")?;
        // Embedded runtimes can omit getBuiltinModule. The result check still applies.
        let Some(get_builtin): Option<Function<&str, Object>> = process.get_named_property("getBuiltinModule")? else {
            return Ok(Self(None));
        };
        let util = get_builtin.call("util")?;
        let types: Object = util.get_named_property("types")?;
        let check: Function<Unknown<'static>, bool> = types.get_named_property("isAsyncFunction")?;
        Ok(Self(Some(check.create_ref()?)))
    }

    pub(crate) fn is_async(&self, env: &Env, callback: Unknown<'_>) -> napi::Result<bool> {
        let Some(check) = &self.0 else { return Ok(false) };
        check.borrow_back(env)?.call(callback)
    }

    pub(crate) fn check(&self, env: &Env, callback: Unknown<'_>) -> napi::Result<()> {
        if self.is_async(env, callback)? {
            return Err(to_js_error_raw(env, async_callback_error()));
        }
        Ok(())
    }
}

pub(crate) fn async_callback_error() -> ElmdbError {
    ElmdbError::new(ErrorCode::AsyncCallbackForbidden, "a synchronous callback cannot be an async function")
}

pub(crate) enum ThenableCheck {
    Value(Unknown<'static>),
    AsyncForbidden,
    JsThrown(Option<napi::sys::napi_value>, napi::Error),
}

/// Checks whether `raw_val` is a Promise or thenable using raw N-API calls so any exception thrown
/// by a hostile `.then` getter (including primitives) is captured and cleared cleanly without
/// leaving a pending exception active on `raw_env`.
pub(crate) fn check_not_thenable_raw(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> ThenableCheck {
    let fail = |status: napi::sys::napi_status| -> ThenableCheck {
        let raw_exc = take_pending_exception(raw_env);
        ThenableCheck::JsThrown(raw_exc, napi::Error::from_status(napi::Status::from(status)))
    };

    let mut is_promise = false;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_is_promise(raw_env, raw_val, &mut is_promise) };
    if st != napi::sys::Status::napi_ok {
        return fail(st);
    }
    if is_promise {
        // A synchronous function may still return a rejected Promise. Consume
        // that rejection while preserving the synchronous contract error.
        let promise = PromiseRaw::<Unknown<'_>>::new(raw_env, raw_val);
        if promise.catch::<Unknown<'_>, (), _>(|_| Ok(())).is_err() {
            clear_pending_exception(raw_env);
        }
        return ThenableCheck::AsyncForbidden;
    }

    let mut vtype = napi::sys::ValueType::napi_undefined;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_typeof(raw_env, raw_val, &mut vtype) };
    if st != napi::sys::Status::napi_ok {
        return fail(st);
    }
    if vtype == napi::sys::ValueType::napi_object || vtype == napi::sys::ValueType::napi_function {
        // Call `Get(v, "then")` directly (matching ECMA-262 Promise resolution) rather than
        // pre-checking `HasProperty`, so a Proxy with `has: () => false` cannot bypass detection.
        let mut then_val = std::ptr::null_mut();
        // SAFETY: `c"then"` is NUL-terminated; `raw_val` is an object/function.
        let st = unsafe { napi::sys::napi_get_named_property(raw_env, raw_val, c"then".as_ptr(), &mut then_val) };
        if st != napi::sys::Status::napi_ok {
            return fail(st);
        }
        let mut then_type = napi::sys::ValueType::napi_undefined;
        // SAFETY: `then_val` is the property N-API just returned.
        let st = unsafe { napi::sys::napi_typeof(raw_env, then_val, &mut then_type) };
        if st != napi::sys::Status::napi_ok {
            return fail(st);
        }
        if then_type == napi::sys::ValueType::napi_function {
            return ThenableCheck::AsyncForbidden;
        }
    }

    // SAFETY: `raw_val` is a valid JS value on `raw_env`.
    match unsafe { Unknown::from_napi_value(raw_env, raw_val) } {
        Ok(val) => ThenableCheck::Value(val),
        Err(e) => ThenableCheck::JsThrown(take_pending_exception(raw_env), e),
    }
}

pub(crate) fn check_not_thenable(env: &Env, val: Unknown<'static>) -> ThenableCheck {
    check_not_thenable_raw(env.raw(), val.raw())
}

pub(crate) fn counter_to_js_safe(val: u64) -> Result<f64, Code> {
    if val > MAX_SAFE_JS_INT as u64 {
        return Err(to_js(ElmdbError::new(
            ErrorCode::ResourceLimit,
            format!("counter value {val} exceeds JS safe integer range"),
        )));
    }
    Ok(val as f64)
}
