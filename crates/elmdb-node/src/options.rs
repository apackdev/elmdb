use crate::codec::{get_own_prop_raw, is_plain_js_object, own_keys, strict_raw_str};
use crate::js_tree::extract_bounded_array;
use crate::query_parse::parse_schema_js;
use crate::*;

/// An object of named options, and the names it takes
pub trait Options {
    const NAME: &'static str;
    const KEYS: &'static [&'static str];
}

/// Options refused when they have a key that `T` does not take. napi-rs drops such a key, and `{ readonly: true }` would
/// open a database for writing.
pub struct Strict<T>(pub T);

impl<T: Options + FromNapiValue> FromNapiValue for Strict<T> {
    unsafe fn from_napi_value(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> napi::Result<Self> {
        refuse_unknown_keys(raw_env, raw_val, T::NAME, T::KEYS)
            .map_err(|err| code_err_to_raw(&Env::from_raw(raw_env), err))?;
        // SAFETY: the caller vouches for both handles, and they are passed on as they came.
        Ok(Self(unsafe { T::from_napi_value(raw_env, raw_val) }?))
    }
}

/// A callback. napi-rs takes any value for one, and the call that follows then fails without a message.
pub struct Callback<'env, Args: JsValuesTupleIntoVec, Return>(pub Function<'env, Args, Return>);

impl<Args: JsValuesTupleIntoVec, Return> FromNapiValue for Callback<'_, Args, Return> {
    unsafe fn from_napi_value(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> napi::Result<Self> {
        let mut vtype = napi::sys::ValueType::napi_undefined;
        // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
        let st = unsafe { napi::sys::napi_typeof(raw_env, raw_val, &mut vtype) };
        if st != napi::sys::Status::napi_ok || vtype != napi::sys::ValueType::napi_function {
            return Err(code_err_to_raw(&Env::from_raw(raw_env), bad_arg("the callback must be a function")));
        }
        // SAFETY: the caller vouches for both handles, and they are passed on as they came.
        Ok(Self(unsafe { Function::from_napi_value(raw_env, raw_val) }?))
    }
}

/// Refuses what is not a plain object, which napi-rs takes as one without keys, so that `true`, `'readOnly'` or
/// `new Map([['readOnly', true]])` would open a database for writing. Refuses an object with a key that is not one of
/// `known` too, unless its value is `undefined`.
fn refuse_unknown_keys(
    raw_env: napi::sys::napi_env,
    raw_val: napi::sys::napi_value,
    owner: &str,
    known: &'static [&'static str],
) -> Result<(), Code> {
    let mut vtype = napi::sys::ValueType::napi_undefined;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_typeof(raw_env, raw_val, &mut vtype) };
    let mut is_array = false;
    // SAFETY: as above.
    let array_st = unsafe { napi::sys::napi_is_array(raw_env, raw_val, &mut is_array) };
    if st != napi::sys::Status::napi_ok
        || array_st != napi::sys::Status::napi_ok
        || vtype != napi::sys::ValueType::napi_object
        || is_array
        || !is_plain_js_object(raw_env, raw_val)?
    {
        return Err(bad_arg(format!("the {owner} must be a plain object")));
    }
    let keys = own_keys(raw_env, raw_val)?;
    extract_bounded_array(raw_env, keys, MAX_JS_JSON_NODES, owner, |env, key| {
        let key = strict_raw_str(env, key)?;
        if !known.contains(&key.as_str()) && get_own_prop_raw(env, raw_val, &key)?.is_some() {
            return Err(to_js(elmdb::protocol::unknown_key(&key, owner, known.iter().copied())));
        }
        Ok(())
    })?;
    Ok(())
}

/// `refuse_unknown_keys`, for an object already read as JSON
fn refuse_unknown_json_keys(
    object: &serde_json::Map<String, serde_json::Value>,
    owner: &str,
    known: &'static [&'static str],
) -> Result<(), Code> {
    match object.keys().find(|key| !known.contains(&key.as_str())) {
        Some(key) => Err(to_js(elmdb::protocol::unknown_key(key, owner, known.iter().copied()))),
        None => Ok(()),
    }
}

/// Options for `Database.open` / `Database.openAsync`.
#[napi(object)]
pub struct OpenOptions<'env> {
    pub read_only: Option<bool>,
    #[napi(ts_type = "Schema")]
    pub schema: Option<Unknown<'env>>,
    /// `"deferred"` (default, watermarked background builds) or `"eager"` (build inline on setSchema).
    pub build_policy: Option<String>,
    pub watch_turn_slice_ms: Option<f64>,
    /// Test-only journal segment retention cap forwarded to `hardwood::Options::feed_cap_segments`
    /// (`api-decisions.md` §5, §14).
    #[napi(js_name = "unsafeTestFeedCapSegments")]
    pub unsafe_test_feed_cap_segments: Option<f64>,
    /// Test-only no-sync mode forwarded to `hardwood::Options::test_no_sync` (`api-decisions.md` §6).
    #[napi(js_name = "unsafeTestNoSync")]
    pub unsafe_test_no_sync: Option<bool>,
}

impl Options for OpenOptions<'_> {
    const NAME: &'static str = "open options";
    const KEYS: &'static [&'static str] =
        &["readOnly", "schema", "buildPolicy", "watchTurnSliceMs", "unsafeTestFeedCapSegments", "unsafeTestNoSync"];
}

/// Watch throttling & delivery mode policy for `registerWatch`.
#[napi(object)]
pub struct WatchPolicyOptions {
    /// `"declarative"` (default, 128-bit result dedup) or `"imperative"` (always deliver on invalidation).
    pub mode: Option<String>,
    pub min_gap_ms: Option<f64>,
    pub adaptive_multiplier: Option<f64>,
}

impl Options for WatchPolicyOptions {
    const NAME: &'static str = "watch policy";
    const KEYS: &'static [&'static str] = &["mode", "minGapMs", "adaptiveMultiplier"];
}

/// Return value of `registerWatch`.
#[napi(object)]
pub struct WatchRegistration {
    pub watch_id: f64,
    #[napi(ts_type = "QueryAnswer")]
    pub answer: Unknown<'static>,
}

/// Return value of `rerunWatch`.
#[napi(object)]
pub struct WatchRerun {
    #[napi(ts_type = "QueryAnswer")]
    pub answer: Unknown<'static>,
    pub changed: bool,
}

/// Return value of `trackedWatchesChanged`.
#[napi(object)]
pub struct TrackedWatchCheck {
    /// The watches that may read something else now, in the order they were asked about.
    pub changed: Vec<f64>,
    /// The other watches would read the same as before at this commit.
    pub commit: f64,
}

/// Return value of `nextDueWatch`.
#[napi(object)]
pub struct NextDueWatch {
    pub watch_id: Option<f64>,
    pub next_wake_delay_ms: Option<f64>,
    pub settled: bool,
}

/// Options for `Database.transact` and `Database.transactWithReceipt`.
///
/// Blocking `waitDurable` is intentionally omitted from the Node binding (`apack-state#187` §4):
/// JavaScript callers never block the JS thread on a sync and instead `await admin.waitDurable(...)`.
#[napi(object)]
pub struct TransactOptions {
    /// Whether registered `beforeCommit` hooks run when the outermost transaction commits (default `true`).
    /// Only the outermost can set it to `false`.
    pub run_before_commit: Option<bool>,
    /// When `true`, runs against ONE zero-hop pinned read-only snapshot (`Database::read_scoped`)
    /// without opening a write unit or hopping to the writer thread (default `false`).
    pub read_only: Option<bool>,
    /// Optional commit sequence that must still be held in database history under the writer lock
    /// before the callback executes. If recovery lost that commit, aborts before running the
    /// callback with `DURABILITY_LOST`. Cannot be combined with `readOnly: true` or nested transactions.
    pub holds: Option<f64>,
}

impl Options for TransactOptions {
    const NAME: &'static str = "transact options";
    const KEYS: &'static [&'static str] = &["runBeforeCommit", "readOnly", "holds"];
}

pub(crate) fn parse_open_options(
    env: &Env,
    opts: Option<Strict<OpenOptions<'_>>>,
) -> Result<(elmdb::OpenOptions, Option<Schema>), Code> {
    let mut out = elmdb::OpenOptions::default();
    let mut schema = None;
    if let Some(Strict(o)) = opts {
        if let Some(ro) = o.read_only {
            out.read_only = ro;
        }
        out.build_policy = parse_build_policy(o.build_policy.as_deref())?;
        if let Some(ts) = whole("watchTurnSliceMs", o.watch_turn_slice_ms, 1.0)? {
            out.watch_turn_slice_ms = ts;
        }
        if let Some(cap) = whole("unsafeTestFeedCapSegments", o.unsafe_test_feed_cap_segments, 1.0)? {
            out.unsafe_test_feed_cap_segments = Some(cap);
        }
        if let Some(no_sync) = o.unsafe_test_no_sync {
            if no_sync && out.read_only {
                return Err(bad_arg("unsafeTestNoSync cannot be combined with readOnly: true"));
            }
            out.unsafe_test_no_sync = no_sync;
        }
        if let Some(s) = o.schema {
            if out.read_only {
                return Err(to_js(ElmdbError::new(ErrorCode::ReadOnly, "cannot apply schema when opening read-only")));
            }
            let parsed = parse_schema_js(env, s)?;
            schema = Some(parsed);
        }
    }
    Ok((out, schema))
}

pub(crate) fn parse_watch_policy(opts: Option<Strict<WatchPolicyOptions>>) -> Result<WatchPolicy, Code> {
    let mut p = WatchPolicy::default();
    if let Some(Strict(o)) = opts {
        match o.mode.as_deref() {
            None | Some("declarative") => p.mode = WatchMode::Declarative,
            Some("imperative") => p.mode = WatchMode::Imperative,
            Some(other) => {
                return Err(bad_arg(format!("unknown watch mode '{other}' (expected declarative|imperative)")));
            }
        }
        if let Some(v) = whole("minGapMs", o.min_gap_ms, 0.0)? {
            p.min_gap_ms = v;
        }
        if let Some(v) = whole("adaptiveMultiplier", o.adaptive_multiplier, 0.0)? {
            p.adaptive_multiplier = v;
        }
    }
    Ok(p)
}

pub(crate) fn parse_changed_position(val: &serde_json::Value) -> Result<ChangedPosition, Code> {
    let Some(obj) = val.as_object() else {
        return Err(bad_arg("position must be an object { sequence, key? }"));
    };
    refuse_unknown_json_keys(obj, "position", &["sequence", "key"])?;
    let seq_u = obj
        .get("sequence")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| bad_arg("position.sequence must be a non-negative safe integer"))?;
    let sequence = js_safe_to_seq(seq_u).map_err(|e| to_js(elmdb::hardwood_error_to_elmdb(e)))?;
    let key = match obj.get("key") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(s)) => Some(s.clone()),
        _ => return Err(bad_arg("position.key must be a string")),
    };
    Ok(ChangedPosition { sequence, key })
}

pub(crate) fn parse_cursor_advance_spec(val: &serde_json::Value) -> Result<CursorAdvanceSpec, Code> {
    let Some(obj) = val.as_object() else {
        return Err(bad_arg("cursor advance value must be an object"));
    };
    refuse_unknown_json_keys(obj, "cursor value", &["position", "pass", "version"])?;
    let pos_val = obj.get("position").ok_or_else(|| bad_arg("cursor value requires position"))?;
    let position = match pos_val {
        serde_json::Value::String(s) if s == "thisCommit" => CursorPositionTarget::ThisCommit,
        serde_json::Value::String(s) if s == "readsFrom" => CursorPositionTarget::ReadsFrom,
        serde_json::Value::Object(_) => CursorPositionTarget::Concrete(parse_changed_position(pos_val)?),
        _ => return Err(bad_arg("cursor value.position must be { sequence, key? }, 'thisCommit', or 'readsFrom'")),
    };
    let pass = match obj.get("pass") {
        None | Some(serde_json::Value::Null) => CursorPassTarget::None,
        Some(serde_json::Value::String(s)) if s == "thisCommit" => CursorPassTarget::ThisCommit,
        Some(serde_json::Value::String(s)) if s == "readsFrom" => CursorPassTarget::ReadsFrom,
        Some(serde_json::Value::Number(n)) => {
            let u = n.as_u64().ok_or_else(|| bad_arg("cursor value.pass must be a non-negative safe integer"))?;
            let seq = js_safe_to_seq(u).map_err(|e| to_js(elmdb::hardwood_error_to_elmdb(e)))?;
            CursorPassTarget::Concrete(seq)
        }
        _ => return Err(bad_arg("cursor value.pass must be a number, 'thisCommit', or 'readsFrom'")),
    };
    let version_u64 = obj
        .get("version")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| bad_arg("cursor value.version must be a non-negative integer"))?;
    let version = u32::try_from(version_u64).map_err(|_| bad_arg("cursor value.version exceeds u32::MAX"))?;
    Ok(CursorAdvanceSpec { position, pass, version })
}
