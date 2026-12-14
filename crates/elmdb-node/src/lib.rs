//! Clean-room elmdb v3 Node.js N-API binding.
//!
//! - Every engine failure surfaces as a JS `Error` with `error.code` drawn from the single `elmdb::ErrorCode` taxonomy.
//! - Every export is panic-guarded (`panics.rs`): a Rust panic never unwinds into Node C++, instead throwing `PANICKED`
//!   and poisoning that handle until closed.
//! - Kernel-enforced single-binary-per-process claim (`process.rs`) and clean env/process exit teardown (`exit.rs`).
//! - Zero MsgPack: binary write batches speak `elmdb-wire` directly via `executeWireBatch`.

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::ThreadId;

use elmdb::protocol::{
    CanonicalHit, CanonicalQueryAnswer, CanonicalQueryAnswerBody, CanonicalQuerySpec, CanonicalRelationRow,
    CanonicalRow, QuerySpec, Schema,
};
use elmdb::{
    BackupInto, BuildPolicy, ChangedPosition, CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, Durability,
    EdgeDir, ExecBudgets, StoredCursorValue, TransactOptions as EngineTransactOptions, TypeMask, WaitDurableOutcome,
    WatchId, WatchMode, WatchPolicy, js_safe_to_seq, seq_to_js_safe,
};
use elmdb_wire::{CanonicalValue, ElmdbError, ErrorCode};
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;

mod codec;
mod database;
#[cfg(feature = "diagnostics")]
pub mod diagnostics;
mod exit;
mod hooks;
mod jobs;
mod options;
mod panics;
mod process;
mod query_parse;
mod read_view;

pub(crate) use codec::{canonical_answer_to_js, json_value_to_js};
use codec::{raw_utf8_str, set_own_prop_utf8};
pub use database::{Database, OpenTask};
use hooks::clear_pending_exception;
pub use options::{NextDueWatch, OpenOptions, TransactOptions, WatchPolicyOptions, WatchRegistration, WatchRerun};

use jobs::Job;
use panics::{Health, Held, guarded};

/// An elmdb error code exposed as `error.code` in JavaScript.
pub struct Code(&'static str);

impl AsRef<str> for Code {
    fn as_ref(&self) -> &str {
        self.0
    }
}

pub(crate) fn to_js(error: elmdb::Error) -> napi::Error<Code> {
    napi::Error::new(Code(error.code.as_str()), error.message)
}

pub(crate) fn to_js_error_raw(env: &Env, error: elmdb::Error) -> napi::Error {
    let path = error.path.clone();
    let declared_by = error.declared_by.clone();
    let js_err = JsError::from(to_js(error)).into_unknown(*env);
    let raw_env = env.raw();
    let raw_val = js_err.raw();
    if let Some(p) = path
        && let Ok(v) = raw_utf8_str(raw_env, &p)
    {
        let _ = set_own_prop_utf8(raw_env, raw_val, "path", v);
    }
    if let Some(d) = declared_by
        && let Ok(v) = raw_utf8_str(raw_env, &d)
    {
        let _ = set_own_prop_utf8(raw_env, raw_val, "declaredBy", v);
    }
    napi::Error::from(js_err)
}

pub(crate) fn code_err_to_raw(env: &Env, err: napi::Error<Code>) -> napi::Error {
    napi::Error::from(JsError::from(err).into_unknown(*env))
}

pub(crate) fn bad_arg(msg: impl Into<String>) -> napi::Error<Code> {
    napi::Error::new(Code(ErrorCode::InvalidArgument.as_str()), msg.into())
}

pub(crate) fn strict_str(s: napi::JsString<'_>) -> Result<String, Code> {
    let utf16 = s.into_utf16().map_err(|e| bad_arg(format!("invalid string argument: {e}")))?;
    // `JsStringUtf16::as_slice()` includes the trailing NUL written by `napi_get_value_string_utf16`.
    let raw = utf16.as_slice();
    let units = raw.strip_suffix(&[0]).unwrap_or(raw);
    String::from_utf16(units).map_err(|_| bad_arg("string argument contains an unpaired UTF-16 surrogate"))
}

pub(crate) fn strict_opt_str(s: Option<napi::JsString<'_>>) -> Result<Option<String>, Code> {
    s.map(strict_str).transpose()
}

pub(crate) const MAX_SAFE_JS_INT: f64 = 9_007_199_254_740_991.0;
pub(crate) const MAX_SAFE_JS_I64: i64 = 9_007_199_254_740_991;
pub(crate) const MAX_SAFE_JS_U64: u64 = 9_007_199_254_740_991;
pub(crate) const MAX_JS_JSON_DEPTH: usize = 128;
pub(crate) const MAX_JS_JSON_NODES: usize = 1_000_000;
pub(crate) const HANDLE_SCOPE_CHUNK: usize = 1024;
pub(crate) const MAX_EMBEDDING_CHUNKS: usize = 4096;
pub(crate) const MAX_EMBEDDING_DIMS: usize = 16_384;
pub(crate) const MAX_BEFORE_COMMIT_TYPE_NAMES: usize = 4096;
pub(crate) const MAX_FILTER_BYTES: usize = 64 * 1024 * 1024;

/// RAII wrapper around `napi_open_handle_scope` / `napi_close_handle_scope` to keep V8 local
/// handles bounded when traversing or materializing large JS arrays/objects.
pub(crate) struct RawHandleScope {
    env: napi::sys::napi_env,
    scope: napi::sys::napi_handle_scope,
}

impl RawHandleScope {
    pub(crate) fn open(env: napi::sys::napi_env) -> std::result::Result<Self, napi::sys::napi_status> {
        let mut scope = std::ptr::null_mut();
        // SAFETY: `env` is the active JS thread's `napi_env`.
        let st = unsafe { napi::sys::napi_open_handle_scope(env, &mut scope) };
        if st != napi::sys::Status::napi_ok {
            clear_pending_exception(env);
            return Err(st);
        }
        Ok(Self { env, scope })
    }
}

impl Drop for RawHandleScope {
    fn drop(&mut self) {
        // SAFETY: `self.scope` was opened by `napi_open_handle_scope` on `self.env` and is
        // closed in strict LIFO order before returning to the enclosing scope.
        unsafe {
            let _ = napi::sys::napi_close_handle_scope(self.env, self.scope);
        }
    }
}

pub(crate) fn whole(name: &str, value: Option<f64>, least: f64) -> Result<Option<u64>, Code> {
    whole_bounded(name, value, least, MAX_SAFE_JS_INT)
}

pub(crate) fn whole_bounded(name: &str, value: Option<f64>, least: f64, most: f64) -> Result<Option<u64>, Code> {
    let most = most.min(MAX_SAFE_JS_INT);
    match value {
        None => Ok(None),
        Some(n) if n.is_finite() && n.fract() == 0.0 && n >= least && n <= most => Ok(Some(n as u64)),
        Some(n) => Err(bad_arg(format!("{name} must be a whole number in [{least}, {most}], got {n}"))),
    }
}

pub(crate) fn parse_build_policy(s: Option<&str>) -> Result<BuildPolicy, Code> {
    match s {
        None | Some("deferred") => Ok(BuildPolicy::DeferredWatermark),
        Some("eager") => Ok(BuildPolicy::EagerInSchemaChange),
        Some(other) => Err(bad_arg(format!("unknown buildPolicy '{other}' (expected deferred|eager)"))),
    }
}

pub(crate) fn parse_edge_dir(s: Option<&str>) -> Result<EdgeDir, Code> {
    match s {
        None | Some("out") => Ok(EdgeDir::Out),
        Some("in") => Ok(EdgeDir::In),
        Some("both") => Ok(EdgeDir::Both),
        Some(other) => Err(bad_arg(format!("unknown edge dir '{other}' (expected out|in|both)"))),
    }
}

pub(crate) fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
