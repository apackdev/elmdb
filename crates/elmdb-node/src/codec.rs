use crate::*;

use crate::hooks::{clear_pending_exception, js_safe_seq_f64, read_failed};

/// Converts a raw N-API string handle to Rust `String` via UTF-16, rejecting unpaired surrogates.
pub(crate) fn strict_raw_str(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> Result<String, Code> {
    let mut len = 0usize;
    // SAFETY: `raw_env` and `raw_val` are valid string handles on the active JS thread.
    let st = unsafe { napi::sys::napi_get_value_string_utf16(raw_env, raw_val, std::ptr::null_mut(), 0, &mut len) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "invalid string argument"));
    }
    let mut buf = vec![0u16; len + 1];
    let mut written = 0usize;
    // SAFETY: `buf` has capacity `len + 1` for UTF-16 units plus trailing NUL.
    let st =
        unsafe { napi::sys::napi_get_value_string_utf16(raw_env, raw_val, buf.as_mut_ptr(), buf.len(), &mut written) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "invalid string argument"));
    }
    String::from_utf16(&buf[..written]).map_err(|_| bad_arg("string argument contains an unpaired UTF-16 surrogate"))
}

thread_local! {
    /// Per-env cached `napi_ref` to `globalThis.Object.prototype` so `is_plain_js_object` avoids
    /// `napi_get_global` + 2 named property lookups on every object. Cleaned up automatically by
    /// `napi_add_env_cleanup_hook` when each N-API env exits.
    static ENV_OBJECT_PROTO_REFS: std::cell::RefCell<std::collections::HashMap<usize, napi::sys::napi_ref>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

unsafe extern "C" fn cleanup_object_proto_ref(arg: *mut std::ffi::c_void) {
    let raw_env = arg as napi::sys::napi_env;
    let key = raw_env as usize;
    let removed = ENV_OBJECT_PROTO_REFS
        .try_with(|cell| cell.try_borrow_mut().ok().and_then(|mut m| m.remove(&key)))
        .ok()
        .flatten();
    if let Some(proto_ref) = removed {
        // SAFETY: `raw_env` is still alive during env cleanup hook execution and `proto_ref` was created on `raw_env`.
        let _ = unsafe { napi::sys::napi_delete_reference(raw_env, proto_ref) };
    }
}

pub(crate) fn cached_object_prototype(raw_env: napi::sys::napi_env) -> Option<napi::sys::napi_value> {
    let key = raw_env as usize;
    let cached_ref = ENV_OBJECT_PROTO_REFS.with(|cell| cell.borrow().get(&key).copied());
    if let Some(proto_ref) = cached_ref {
        let mut obj_proto = std::ptr::null_mut();
        // SAFETY: `proto_ref` is a valid strong ref created on `raw_env` and unregistered on env teardown.
        let st = unsafe { napi::sys::napi_get_reference_value(raw_env, proto_ref, &mut obj_proto) };
        if st == napi::sys::Status::napi_ok && !obj_proto.is_null() {
            return Some(obj_proto);
        }
        clear_pending_exception(raw_env);
        return None;
    }
    let mut global = std::ptr::null_mut();
    let mut obj_ctor = std::ptr::null_mut();
    let mut obj_proto = std::ptr::null_mut();
    // SAFETY: `raw_env` is the environment of this JS thread, and `global` is a local to write to.
    if unsafe { napi::sys::napi_get_global(raw_env, &mut global) } == napi::sys::Status::napi_ok
        // SAFETY: `global` is the object just returned, and the name ends in NUL.
        && unsafe { napi::sys::napi_get_named_property(raw_env, global, c"Object".as_ptr(), &mut obj_ctor) }
            == napi::sys::Status::napi_ok
        // SAFETY: `obj_ctor` is the value just returned, and the name ends in NUL.
        && unsafe { napi::sys::napi_get_named_property(raw_env, obj_ctor, c"prototype".as_ptr(), &mut obj_proto) }
            == napi::sys::Status::napi_ok
    {
        let mut proto_ref = std::ptr::null_mut();
        // SAFETY: `obj_proto` is the object just returned.
        if unsafe { napi::sys::napi_create_reference(raw_env, obj_proto, 1, &mut proto_ref) }
            == napi::sys::Status::napi_ok
        {
            // SAFETY: the hook takes `raw_env` back as its argument, and Node runs it once, before `raw_env` goes away.
            let hook_st = unsafe {
                napi::sys::napi_add_env_cleanup_hook(raw_env, Some(cleanup_object_proto_ref), raw_env.cast())
            };
            if hook_st == napi::sys::Status::napi_ok {
                ENV_OBJECT_PROTO_REFS.with(|cell| {
                    cell.borrow_mut().insert(key, proto_ref);
                });
            } else {
                // SAFETY: `proto_ref` was just created on `raw_env`, and nothing else has it.
                let _ = unsafe { napi::sys::napi_delete_reference(raw_env, proto_ref) };
            }
        }
        return Some(obj_proto);
    }
    clear_pending_exception(raw_env);
    None
}

/// Returns `true` iff `raw_val` (already known to be a non-array `napi_object`) is a plain JS object
/// (`{}` or `Object.create(null)`, including cross-realm plain objects), rejecting built-in and exotic
/// objects (`Date`, `TypedArray`, `DataView`, `ArrayBuffer`, `Promise`, `RegExp`, `Map`, `Set`, class
/// instances, prototype-spoofed objects) without invoking any JS getters or user methods.
pub(crate) fn is_plain_js_object(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> Result<bool, Code> {
    macro_rules! reject_brand {
        ($check:path) => {{
            let mut flag = false;
            // SAFETY: `raw_env` and `raw_val` are valid on the current JS thread.
            let st = unsafe { $check(raw_env, raw_val, &mut flag) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "failed to inspect JS object brand"));
            }
            if flag {
                return Ok(false);
            }
        }};
    }
    reject_brand!(napi::sys::napi_is_date);
    reject_brand!(napi::sys::napi_is_typedarray);
    reject_brand!(napi::sys::napi_is_dataview);
    reject_brand!(napi::sys::napi_is_arraybuffer);
    reject_brand!(napi::sys::napi_is_promise);

    let mut proto = std::ptr::null_mut();
    // SAFETY: `raw_val` is a JS object.
    let st = unsafe { napi::sys::napi_get_prototype(raw_env, raw_val, &mut proto) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "failed to inspect JS object prototype"));
    }
    let mut proto_type = napi::sys::ValueType::napi_undefined;
    // SAFETY: `proto` is the handle N-API just returned.
    let st = unsafe { napi::sys::napi_typeof(raw_env, proto, &mut proto_type) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "failed to inspect JS object prototype type"));
    }
    if proto_type == napi::sys::ValueType::napi_null {
        return Ok(true);
    }

    // Fast path: `proto === globalThis.Object.prototype` (cached per-env via `napi_ref`).
    if let Some(obj_proto) = cached_object_prototype(raw_env) {
        let mut eq = false;
        // SAFETY: both handles were returned by N-API in this call, on this JS thread.
        let st4 = unsafe { napi::sys::napi_strict_equals(raw_env, proto, obj_proto, &mut eq) };
        if st4 == napi::sys::Status::napi_ok && eq {
            return Ok(true);
        }
        clear_pending_exception(raw_env);
    }

    // Cross-realm plain object: its prototype is another realm's `Object.prototype` whose own
    // `[[Prototype]]` is `null` and which has own `hasOwnProperty`.
    let mut grand_proto = std::ptr::null_mut();
    // SAFETY: `proto` is an object: a prototype is an object or null, and null has returned above.
    let st = unsafe { napi::sys::napi_get_prototype(raw_env, proto, &mut grand_proto) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Ok(false);
    }
    let mut gp_type = napi::sys::ValueType::napi_undefined;
    // SAFETY: `grand_proto` is the handle N-API just returned.
    let st = unsafe { napi::sys::napi_typeof(raw_env, grand_proto, &mut gp_type) };
    if st != napi::sys::Status::napi_ok || gp_type != napi::sys::ValueType::napi_null {
        clear_pending_exception(raw_env);
        return Ok(false);
    }
    let mut has_key_str = std::ptr::null_mut();
    // SAFETY: the literal is 14 bytes of ASCII, which N-API copies.
    let st = unsafe { napi::sys::napi_create_string_utf8(raw_env, c"hasOwnProperty".as_ptr(), 14, &mut has_key_str) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Ok(false);
    }
    let mut has_own = false;
    // SAFETY: `proto` is an object and `has_key_str` the string just made.
    let st = unsafe { napi::sys::napi_has_own_property(raw_env, proto, has_key_str, &mut has_own) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Ok(false);
    }
    Ok(has_own)
}

/// Single audited N-API array extractor: enforces `napi_is_array`, hard `max_len` BEFORE allocation,
/// `.min(1024)` pre-allocation cap (defeating `new Array(0xffffffff)` OOM / SIGABRT), `RawHandleScope`
/// chunking, and `read_failed` on any hostile getter / Proxy trap.
pub(crate) fn extract_bounded_array<T>(
    raw_env: napi::sys::napi_env,
    raw_arr: napi::sys::napi_value,
    max_len: usize,
    label: &str,
    mut parse_elem: impl FnMut(napi::sys::napi_env, napi::sys::napi_value) -> Result<T, Code>,
) -> Result<Vec<T>, Code> {
    let mut is_arr = false;
    // SAFETY: `raw_env` and `raw_arr` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_is_array(raw_env, raw_arr, &mut is_arr) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, format!("failed to inspect {label} array")));
    }
    if !is_arr {
        return Err(bad_arg(format!("{label} must be an Array")));
    }
    let mut len = 0u32;
    // SAFETY: `raw_arr` is a JS array.
    let st = unsafe { napi::sys::napi_get_array_length(raw_env, raw_arr, &mut len) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, format!("failed to read {label} length")));
    }
    if (len as usize) > max_len {
        return Err(bad_arg(format!("{label} length {len} exceeds maximum {max_len}")));
    }
    let mut out = Vec::with_capacity((len as usize).min(1024));
    let mut idx = 0u32;
    while idx < len {
        let _scope = RawHandleScope::open(raw_env).map_err(|_| bad_arg("failed to open N-API handle scope"))?;
        let end = len.min(idx.saturating_add(HANDLE_SCOPE_CHUNK as u32));
        while idx < end {
            let mut elem = std::ptr::null_mut();
            // SAFETY: `idx < len` on JS array `raw_arr`.
            let st = unsafe { napi::sys::napi_get_element(raw_env, raw_arr, idx, &mut elem) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, format!("failed to read {label} element at index {idx}")));
            }
            out.push(parse_elem(raw_env, elem)?);
            idx += 1;
        }
    }
    Ok(out)
}

/// The elements of a JS typed array, as `napi_get_typedarray_info` describes them
struct TypedArray {
    kind: napi::sys::napi_typedarray_type,
    len: usize,
    data: *const std::ffi::c_void,
}

impl TypedArray {
    /// Copies the elements out.
    ///
    /// # Safety
    /// `T` must be the element type that `self.kind` names, and no JavaScript may have run since `typed_array` made
    /// `self`: it could have detached or resized the buffer.
    unsafe fn copy<T: Copy>(&self) -> Vec<T> {
        if self.len == 0 || self.data.is_null() {
            return Vec::new();
        }
        // SAFETY: `data` points at `len` elements of `T`, which JS keeps aligned to their size. Only this thread can
        // write to them, as `typed_array` refuses shared memory, and it runs no JS during the copy.
        unsafe { std::slice::from_raw_parts(self.data.cast::<T>(), self.len) }.to_vec()
    }
}

/// Describes `raw_val` when it is a typed array. One over a `SharedArrayBuffer` is refused, since a Worker could write to
/// it while it is read.
fn typed_array(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> Result<Option<TypedArray>, Code> {
    let mut is_typed_array = false;
    // SAFETY: `raw_env` and `raw_val` are valid on the current JS thread.
    let st = unsafe { napi::sys::napi_is_typedarray(raw_env, raw_val, &mut is_typed_array) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "failed to inspect JS TypedArray"));
    }
    if !is_typed_array {
        return Ok(None);
    }
    let mut kind = napi::sys::TypedarrayType::uint8_array;
    let mut len = 0usize;
    let mut data = std::ptr::null_mut();
    let mut buffer = std::ptr::null_mut();
    let mut byte_offset = 0usize;
    // SAFETY: `raw_val` is a typed array, and every out-pointer is a local of the type N-API writes.
    let st = unsafe {
        napi::sys::napi_get_typedarray_info(
            raw_env,
            raw_val,
            &mut kind,
            &mut len,
            &mut data,
            &mut buffer,
            &mut byte_offset,
        )
    };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "failed to read JS TypedArray info"));
    }
    let mut owns_memory = false;
    // SAFETY: `buffer` is the handle N-API just returned for the array's buffer.
    let st = unsafe { napi::sys::napi_is_arraybuffer(raw_env, buffer, &mut owns_memory) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "failed to inspect the buffer of a JS TypedArray"));
    }
    if !owns_memory {
        return Err(bad_arg("a typed array over a SharedArrayBuffer is not supported: pass a copy, as with slice()"));
    }
    Ok(Some(TypedArray { kind, len, data }))
}

/// Copies a wire batch out of the `Uint8Array` that holds it
pub(crate) fn wire_bytes(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> Result<Vec<u8>, Code> {
    match typed_array(raw_env, raw_val)? {
        Some(array) if array.kind == napi::sys::TypedarrayType::uint8_array => {
            // SAFETY: the kind was just checked, and no JavaScript ran since `typed_array` read `array`.
            Ok(unsafe { array.copy::<u8>() })
        }
        _ => Err(bad_arg("a wire batch must be a Uint8Array")),
    }
}

/// Reads an embedding given as an `Array` of numbers or as a `Float32Array`
pub(crate) fn parse_embedding(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> Result<Vec<f32>, Code> {
    const EXPECTED: &str = "an embedding must be an Array of numbers or a Float32Array";
    let Some(array) = typed_array(raw_env, raw_val)? else {
        let mut is_array = false;
        // SAFETY: `raw_env` and `raw_val` are valid on the current JS thread.
        let st = unsafe { napi::sys::napi_is_array(raw_env, raw_val, &mut is_array) };
        if st != napi::sys::Status::napi_ok || !is_array {
            return Err(read_failed(raw_env, EXPECTED));
        }
        return extract_bounded_array(raw_env, raw_val, MAX_EMBEDDING_DIMS, "embedding vector", parse_finite_f32);
    };
    if array.kind != napi::sys::TypedarrayType::float32_array {
        return Err(bad_arg(EXPECTED));
    }
    if array.len > MAX_EMBEDDING_DIMS {
        return Err(bad_arg(format!("embedding vector length {} exceeds maximum {MAX_EMBEDDING_DIMS}", array.len)));
    }
    // SAFETY: the kind was just checked, and no JavaScript ran since `typed_array` read `array`.
    let vector = unsafe { array.copy::<f32>() };
    if vector.iter().any(|component| !component.is_finite()) {
        return Err(bad_arg("embedding components must be finite numbers"));
    }
    Ok(vector)
}

/// Reads a finite JS number, or refuses with `expected`. Any other value is refused, never converted.
pub(crate) fn finite_number(
    raw_env: napi::sys::napi_env,
    raw_val: napi::sys::napi_value,
    expected: &str,
) -> Result<f64, Code> {
    let mut number = 0.0f64;
    // SAFETY: `raw_env` and `raw_val` are valid on the current JS thread. N-API checks the type of `raw_val` itself.
    let st = unsafe { napi::sys::napi_get_value_double(raw_env, raw_val, &mut number) };
    if st != napi::sys::Status::napi_ok || !number.is_finite() {
        return Err(read_failed(raw_env, expected));
    }
    Ok(number)
}

pub(crate) fn parse_finite_f32(raw_env: napi::sys::napi_env, raw_val: napi::sys::napi_value) -> Result<f32, Code> {
    let out = finite_number(raw_env, raw_val, "embedding components must be finite numbers")? as f32;
    if !out.is_finite() {
        return Err(bad_arg("embedding component overflows f32 range"));
    }
    Ok(out)
}

/// Strictly converts an arbitrary JS value into `serde_json::Value` using UTF-16 surrogate
/// validation on every string value and object property key, rejecting non-plain objects
/// (`Date`, `Uint8Array`, `RegExp`, `Map`, `Set`, class instances), skipping `undefined` object
/// properties, enforcing both depth and total node budgets, and normalizing safe whole numbers / BigInts cleanly.
pub(crate) fn js_to_strict_json(
    raw_env: napi::sys::napi_env,
    raw_val: napi::sys::napi_value,
    depth: usize,
    budget: &mut usize,
) -> Result<serde_json::Value, Code> {
    if depth > MAX_JS_JSON_DEPTH {
        return Err(bad_arg(format!("JSON nesting exceeds max depth {MAX_JS_JSON_DEPTH}")));
    }
    if *budget == 0 {
        return Err(bad_arg(format!("JSON payload exceeds max node count {MAX_JS_JSON_NODES}")));
    }
    *budget -= 1;
    let mut vtype = napi::sys::ValueType::napi_undefined;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_typeof(raw_env, raw_val, &mut vtype) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "failed to inspect JS argument type"));
    }
    match vtype {
        napi::sys::ValueType::napi_null | napi::sys::ValueType::napi_undefined => Ok(serde_json::Value::Null),
        napi::sys::ValueType::napi_boolean => {
            let mut b = false;
            // SAFETY: `raw_val` is a JS boolean.
            let st = unsafe { napi::sys::napi_get_value_bool(raw_env, raw_val, &mut b) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "invalid boolean argument"));
            }
            Ok(serde_json::Value::Bool(b))
        }
        napi::sys::ValueType::napi_number => {
            let mut f = 0.0f64;
            // SAFETY: `raw_val` is a JS number.
            let st = unsafe { napi::sys::napi_get_value_double(raw_env, raw_val, &mut f) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "invalid number argument"));
            }
            if !f.is_finite() {
                return Err(bad_arg("non-finite number (NaN/Infinity) is not valid JSON"));
            }
            if f.fract() == 0.0 {
                if (0.0..=MAX_SAFE_JS_INT).contains(&f) {
                    return Ok(serde_json::Value::Number(serde_json::Number::from(f as u64)));
                }
                if (-MAX_SAFE_JS_INT..0.0).contains(&f) {
                    return Ok(serde_json::Value::Number(serde_json::Number::from(f as i64)));
                }
            }
            serde_json::Number::from_f64(f)
                .map(serde_json::Value::Number)
                .ok_or_else(|| bad_arg("invalid number argument"))
        }
        napi::sys::ValueType::napi_bigint => {
            let mut i = 0i64;
            let mut lossless = false;
            // SAFETY: `raw_val` is a JS BigInt.
            let st = unsafe { napi::sys::napi_get_value_bigint_int64(raw_env, raw_val, &mut i, &mut lossless) };
            if st == napi::sys::Status::napi_ok && lossless {
                return Ok(serde_json::Value::Number(serde_json::Number::from(i)));
            }
            let mut u = 0u64;
            // SAFETY: `raw_val` is a JS BigInt.
            let st = unsafe { napi::sys::napi_get_value_bigint_uint64(raw_env, raw_val, &mut u, &mut lossless) };
            if st == napi::sys::Status::napi_ok && lossless {
                return Ok(serde_json::Value::Number(serde_json::Number::from(u)));
            }
            clear_pending_exception(raw_env);
            Err(bad_arg("BigInt value is outside 64-bit integer range"))
        }
        napi::sys::ValueType::napi_string => Ok(serde_json::Value::String(strict_raw_str(raw_env, raw_val)?)),
        napi::sys::ValueType::napi_object => {
            let mut is_arr = false;
            // SAFETY: `raw_val` is a JS object.
            let st = unsafe { napi::sys::napi_is_array(raw_env, raw_val, &mut is_arr) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "failed to inspect JS object"));
            }
            if is_arr {
                let mut len = 0u32;
                // SAFETY: `raw_val` is a JS array.
                let st = unsafe { napi::sys::napi_get_array_length(raw_env, raw_val, &mut len) };
                if st != napi::sys::Status::napi_ok {
                    return Err(read_failed(raw_env, "failed to read JS array length"));
                }
                if (len as usize) > *budget {
                    return Err(bad_arg(format!("JSON payload exceeds max node count {MAX_JS_JSON_NODES}")));
                }
                let mut items = Vec::with_capacity((len as usize).min(1024));
                let mut idx = 0u32;
                while idx < len {
                    let _scope =
                        RawHandleScope::open(raw_env).map_err(|_| bad_arg("failed to open N-API handle scope"))?;
                    let end = len.min(idx.saturating_add(HANDLE_SCOPE_CHUNK as u32));
                    while idx < end {
                        let mut elem = std::ptr::null_mut();
                        // SAFETY: `idx < len` on JS array `raw_val`.
                        let st = unsafe { napi::sys::napi_get_element(raw_env, raw_val, idx, &mut elem) };
                        if st != napi::sys::Status::napi_ok {
                            return Err(read_failed(raw_env, "failed to read JS array element"));
                        }
                        items.push(js_to_strict_json(raw_env, elem, depth + 1, budget)?);
                        idx += 1;
                    }
                }
                return Ok(serde_json::Value::Array(items));
            }
            if !is_plain_js_object(raw_env, raw_val)? {
                return Err(bad_arg("non-plain object is not valid JSON"));
            }
            let keys_arr = own_keys(raw_env, raw_val)?;
            let mut len = 0u32;
            // SAFETY: `keys_arr` is the JS array `own_keys` made.
            let st = unsafe { napi::sys::napi_get_array_length(raw_env, keys_arr, &mut len) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "failed to read JS object property count"));
            }
            if (len as usize) > *budget {
                return Err(bad_arg(format!("JSON payload exceeds max node count {MAX_JS_JSON_NODES}")));
            }
            let mut map = serde_json::Map::with_capacity((len as usize).min(64));
            let mut idx = 0u32;
            while idx < len {
                let _scope = RawHandleScope::open(raw_env).map_err(|_| bad_arg("failed to open N-API handle scope"))?;
                let end = len.min(idx.saturating_add(HANDLE_SCOPE_CHUNK as u32));
                while idx < end {
                    let mut key_raw = std::ptr::null_mut();
                    // SAFETY: `idx < len` on `keys_arr`.
                    let st = unsafe { napi::sys::napi_get_element(raw_env, keys_arr, idx, &mut key_raw) };
                    if st != napi::sys::Status::napi_ok {
                        return Err(read_failed(raw_env, "failed to read JS object property name"));
                    }
                    let key_str = strict_raw_str(raw_env, key_raw)?;
                    let mut val_raw = std::ptr::null_mut();
                    // SAFETY: `raw_val` is a JS object and `key_raw` is a JS string key.
                    let st = unsafe { napi::sys::napi_get_property(raw_env, raw_val, key_raw, &mut val_raw) };
                    if st != napi::sys::Status::napi_ok {
                        return Err(read_failed(raw_env, format!("failed to read property '{key_str}'")));
                    }
                    let mut elem_type = napi::sys::ValueType::napi_undefined;
                    // SAFETY: `val_raw` is the property N-API just returned.
                    let st = unsafe { napi::sys::napi_typeof(raw_env, val_raw, &mut elem_type) };
                    if st != napi::sys::Status::napi_ok {
                        return Err(read_failed(raw_env, format!("failed to inspect property '{key_str}'")));
                    }
                    if elem_type != napi::sys::ValueType::napi_undefined {
                        let val_json = js_to_strict_json(raw_env, val_raw, depth + 1, budget)?;
                        map.insert(key_str, val_json);
                    } else {
                        if *budget == 0 {
                            return Err(bad_arg(format!("JSON payload exceeds max node count {MAX_JS_JSON_NODES}")));
                        }
                        *budget -= 1;
                    }
                    idx += 1;
                }
            }
            Ok(serde_json::Value::Object(map))
        }
        _ => Err(bad_arg("unsupported JS value type in JSON argument")),
    }
}

/// Depth-bounded `serde_json::Value -> napi_value` serializer without `napi-rs`'s 1M total-node cap
/// (so `>= 1 MB` `bytes` fields and large multi-row query results materialize cleanly) while
/// preserving exact JS `number` vs `BigInt` fidelity for 64-bit integers.
pub(crate) fn json_value_to_raw(
    raw_env: napi::sys::napi_env,
    val: &serde_json::Value,
    depth: usize,
) -> napi::Result<napi::sys::napi_value> {
    if depth > MAX_JS_JSON_DEPTH {
        return Err(napi::Error::from_reason(format!("JSON nesting exceeds max depth {MAX_JS_JSON_DEPTH}")));
    }
    let mut out = std::ptr::null_mut();
    let st = match val {
        serde_json::Value::Null => {
            // SAFETY: `raw_env` is active on the current JS thread.
            unsafe { napi::sys::napi_get_null(raw_env, &mut out) }
        }
        serde_json::Value::Bool(b) => {
            // SAFETY: `raw_env` is active on the current JS thread.
            unsafe { napi::sys::napi_get_boolean(raw_env, *b, &mut out) }
        }
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if (-MAX_SAFE_JS_I64..=MAX_SAFE_JS_I64).contains(&i) {
                    // SAFETY: `raw_env` is active; `i` is exactly representable as IEEE 754 `f64`.
                    unsafe { napi::sys::napi_create_double(raw_env, i as f64, &mut out) }
                } else {
                    // SAFETY: `raw_env` is active; `|i| > 2^53 - 1` crosses as lossless JS BigInt.
                    unsafe { napi::sys::napi_create_bigint_int64(raw_env, i, &mut out) }
                }
            } else if let Some(u) = n.as_u64() {
                if u <= MAX_SAFE_JS_U64 {
                    // SAFETY: `raw_env` is active; `u` is exactly representable as IEEE 754 `f64`.
                    unsafe { napi::sys::napi_create_double(raw_env, u as f64, &mut out) }
                } else {
                    // SAFETY: `raw_env` is active; `u > 2^53 - 1` crosses as lossless JS BigInt.
                    unsafe { napi::sys::napi_create_bigint_uint64(raw_env, u, &mut out) }
                }
            } else {
                // SAFETY: `raw_env` is active.
                unsafe { napi::sys::napi_create_double(raw_env, n.as_f64().unwrap_or(f64::NAN), &mut out) }
            }
        }
        serde_json::Value::String(s) => {
            // SAFETY: `s` is valid UTF-8 and `raw_env` is active.
            unsafe { napi::sys::napi_create_string_utf8(raw_env, s.as_ptr().cast(), s.len() as isize, &mut out) }
        }
        serde_json::Value::Array(items) => {
            // SAFETY: `raw_env` is active.
            let st = unsafe { napi::sys::napi_create_array_with_length(raw_env, items.len(), &mut out) };
            if st != napi::sys::Status::napi_ok {
                clear_pending_exception(raw_env);
                return Err(napi::Error::from_reason("failed to allocate JS array"));
            }
            for (chunk_idx, chunk) in items.chunks(HANDLE_SCOPE_CHUNK).enumerate() {
                let _scope = RawHandleScope::open(raw_env)
                    .map_err(|_| napi::Error::from_reason("failed to open N-API handle scope"))?;
                let base = chunk_idx * HANDLE_SCOPE_CHUNK;
                for (offset, item) in chunk.iter().enumerate() {
                    let elem = json_value_to_raw(raw_env, item, depth + 1)?;
                    let idx_u32 = u32::try_from(base + offset)
                        .map_err(|_| napi::Error::from_reason("JS array length exceeds u32::MAX"))?;
                    // SAFETY: `out` is a freshly created JS array in the outer scope and `elem` is valid.
                    let st = unsafe { napi::sys::napi_set_element(raw_env, out, idx_u32, elem) };
                    if st != napi::sys::Status::napi_ok {
                        clear_pending_exception(raw_env);
                        return Err(napi::Error::from_reason("failed to set JS array element"));
                    }
                }
            }
            napi::sys::Status::napi_ok
        }
        serde_json::Value::Object(map) => {
            // SAFETY: `raw_env` is active.
            let st = unsafe { napi::sys::napi_create_object(raw_env, &mut out) };
            if st != napi::sys::Status::napi_ok {
                clear_pending_exception(raw_env);
                return Err(napi::Error::from_reason("failed to allocate JS object"));
            }
            let mut iter = map.iter();
            loop {
                let _scope = RawHandleScope::open(raw_env)
                    .map_err(|_| napi::Error::from_reason("failed to open N-API handle scope"))?;
                let mut processed = 0usize;
                for (k, v) in iter.by_ref().take(HANDLE_SCOPE_CHUNK) {
                    processed += 1;
                    let prop_val = json_value_to_raw(raw_env, v, depth + 1)?;
                    set_own_prop_utf8(raw_env, out, k, prop_val)?;
                }
                if processed < HANDLE_SCOPE_CHUNK {
                    break;
                }
            }
            napi::sys::Status::napi_ok
        }
    };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to materialize JS value"));
    }
    Ok(out)
}

/// Unified `serde_json::Value -> napi::Unknown` converter used by every N-API surface (sync, async,
/// and `beforeCommit` hooks) so finite JSON integers `> u32::MAX` (timestamps, `mapSizeBytes`, safe
/// integers like `5e9`) consistently cross as JS `number` matching `.d.ts` and `JSON.stringify`,
/// `|i| > 2^53 - 1` crosses as lossless JS `BigInt`, and large `bytes`/row payloads never hit a
/// 1M total-node cap.
pub(crate) fn json_value_to_js(env: &Env, val: serde_json::Value) -> napi::Result<Unknown<'static>> {
    let raw = json_value_to_raw(env.raw(), &val, 0)?;
    // SAFETY: `raw` was produced on `env.raw()` by `json_value_to_raw`.
    unsafe { Unknown::from_napi_value(env.raw(), raw) }
}

pub(crate) fn to_js_json(env: &Env, v: &impl serde::Serialize) -> Result<Unknown<'static>, Code> {
    let val = serde_json::to_value(v)
        .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), format!("serialize failed: {e}")))?;
    json_value_to_js(env, val).map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))
}

/// Losslessly converts a JS query literal value into a `CanonicalValue` (matching `client.js`
/// `WireWriter.value()`): genuine `Date` -> `Timestamp`, genuine `Uint8Array` -> `Bytes` (one memcpy),
/// finite numbers -> `Int`/`Float`, signed i64 `BigInt` -> `Int`, strict UTF-16 `string` -> `String`,
/// `null`/`undefined` -> `Null`, arrays -> `Array`, plain objects -> `Object`; rejects `Invalid Date`,
/// non-Uint8Array TypedArrays, `RegExp`/`Map`/`Set`/class instances, `__proto__`, lone surrogates,
/// and depth/node limits.
pub(crate) fn js_to_canonical_value(
    raw_env: napi::sys::napi_env,
    raw_val: napi::sys::napi_value,
    depth: usize,
    budget: &mut usize,
) -> Result<CanonicalValue, Code> {
    if depth > elmdb_wire::MAX_VALUE_DEPTH {
        return Err(bad_arg(format!("query value nesting exceeds max depth {}", elmdb_wire::MAX_VALUE_DEPTH)));
    }
    if *budget == 0 {
        return Err(bad_arg(format!("query payload exceeds max node count {MAX_JS_JSON_NODES}")));
    }
    *budget -= 1;
    let mut vtype = napi::sys::ValueType::napi_undefined;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_typeof(raw_env, raw_val, &mut vtype) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "failed to inspect JS query value type"));
    }
    match vtype {
        napi::sys::ValueType::napi_null | napi::sys::ValueType::napi_undefined => Ok(CanonicalValue::Null),
        napi::sys::ValueType::napi_boolean => {
            let mut b = false;
            // SAFETY: `raw_val` is a JS boolean.
            let st = unsafe { napi::sys::napi_get_value_bool(raw_env, raw_val, &mut b) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "invalid boolean query value"));
            }
            Ok(CanonicalValue::Bool(b))
        }
        napi::sys::ValueType::napi_number => {
            let mut f = 0.0f64;
            // SAFETY: `raw_val` is a JS number.
            let st = unsafe { napi::sys::napi_get_value_double(raw_env, raw_val, &mut f) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "invalid numeric query value"));
            }
            if !f.is_finite() {
                return Err(bad_arg("non-finite number (NaN/Infinity) is not a valid query value"));
            }
            let norm = if f == 0.0 { 0.0 } else { f };
            if norm.fract() == 0.0 && (-MAX_SAFE_JS_INT..=MAX_SAFE_JS_INT).contains(&norm) {
                Ok(CanonicalValue::Int(norm as i64))
            } else {
                Ok(CanonicalValue::Float(norm))
            }
        }
        napi::sys::ValueType::napi_bigint => {
            let mut i = 0i64;
            let mut lossless = false;
            // SAFETY: `raw_val` is a JS BigInt.
            let st = unsafe { napi::sys::napi_get_value_bigint_int64(raw_env, raw_val, &mut i, &mut lossless) };
            if st == napi::sys::Status::napi_ok && lossless {
                return Ok(CanonicalValue::Int(i));
            }
            clear_pending_exception(raw_env);
            Err(bad_arg("BigInt query value is outside signed 64-bit integer range"))
        }
        napi::sys::ValueType::napi_string => Ok(CanonicalValue::String(strict_raw_str(raw_env, raw_val)?)),
        napi::sys::ValueType::napi_object => {
            // 1. Genuine JS `Date` (including cross-realm `Date`, rejecting spoofed prototypes).
            let mut is_date = false;
            // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
            let st = unsafe { napi::sys::napi_is_date(raw_env, raw_val, &mut is_date) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "failed to inspect JS Date"));
            }
            if is_date {
                let mut ms = 0.0f64;
                // SAFETY: `raw_val` is a JS Date.
                let st = unsafe { napi::sys::napi_get_date_value(raw_env, raw_val, &mut ms) };
                if st != napi::sys::Status::napi_ok {
                    return Err(read_failed(raw_env, "failed to read JS Date timestamp"));
                }
                if !ms.is_finite()
                    || !((elmdb_wire::MIN_TIMESTAMP_MS as f64)..=(elmdb_wire::MAX_TIMESTAMP_MS as f64))
                        .contains(&ms.trunc())
                {
                    return Err(bad_arg("Invalid Date passed as query value"));
                }
                return Ok(CanonicalValue::Timestamp { ms: ms.trunc() as i64, ns: 0 });
            }

            // 2. Genuine JS `Uint8Array` (including Node `Buffer` and cross-realm `Uint8Array`).
            if let Some(array) = typed_array(raw_env, raw_val)? {
                if array.kind != napi::sys::TypedarrayType::uint8_array {
                    return Err(bad_arg("only Uint8Array is supported for binary query values"));
                }
                if array.len > MAX_FILTER_BYTES {
                    return Err(bad_arg(format!("binary query value exceeds maximum {MAX_FILTER_BYTES} bytes")));
                }
                // SAFETY: the kind was just checked, and no JavaScript ran since `typed_array` read `array`.
                return Ok(CanonicalValue::Bytes(unsafe { array.copy::<u8>() }));
            }

            // 3. JS `Array`.
            let mut is_arr = false;
            // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
            let st = unsafe { napi::sys::napi_is_array(raw_env, raw_val, &mut is_arr) };
            if st != napi::sys::Status::napi_ok {
                return Err(read_failed(raw_env, "failed to inspect JS array"));
            }
            if is_arr {
                let cap = *budget;
                let items = extract_bounded_array(raw_env, raw_val, cap, "query array", |env, elem| {
                    js_to_canonical_value(env, elem, depth + 1, budget)
                })?;
                return Ok(CanonicalValue::Array(items));
            }

            // 4. Plain JS object only (rejects RegExp, Map, Set, class instances, spoofed prototypes).
            if !is_plain_js_object(raw_env, raw_val)? {
                return Err(bad_arg("non-plain object is not a supported query value"));
            }
            let keys_arr = own_keys(raw_env, raw_val)?;
            let cap = *budget;
            let mut entries: Vec<(String, CanonicalValue)> = Vec::new();
            let raw_keys = extract_bounded_array(raw_env, keys_arr, cap, "query object keys", |env, key_raw| {
                let key_str = strict_raw_str(env, key_raw)?;
                if key_str == "__proto__" {
                    return Err(bad_arg("reserved key '__proto__' is not permitted"));
                }
                let mut val_raw = std::ptr::null_mut();
                // SAFETY: `raw_val` is a JS object and `key_raw` one of its own string keys.
                let st = unsafe { napi::sys::napi_get_property(env, raw_val, key_raw, &mut val_raw) };
                if st != napi::sys::Status::napi_ok {
                    return Err(read_failed(env, format!("failed to read property '{key_str}'")));
                }
                let mut elem_type = napi::sys::ValueType::napi_undefined;
                // SAFETY: `val_raw` is the property N-API just returned.
                let st = unsafe { napi::sys::napi_typeof(env, val_raw, &mut elem_type) };
                if st != napi::sys::Status::napi_ok {
                    return Err(read_failed(env, format!("failed to inspect property '{key_str}'")));
                }
                if elem_type == napi::sys::ValueType::napi_undefined {
                    if *budget == 0 {
                        return Err(bad_arg(format!("query payload exceeds max node count {MAX_JS_JSON_NODES}")));
                    }
                    *budget -= 1;
                    Ok(None)
                } else {
                    Ok(Some((key_str, js_to_canonical_value(env, val_raw, depth + 1, budget)?)))
                }
            })?;
            for pair in raw_keys.into_iter().flatten() {
                entries.push(pair);
            }
            CanonicalValue::object(entries).map_err(to_js)
        }
        _ => Err(bad_arg("unsupported JS value type in query value")),
    }
}

/// The own enumerable string keys of a JS object, as a JS array.
pub(crate) fn own_keys(
    raw_env: napi::sys::napi_env,
    raw_obj: napi::sys::napi_value,
) -> Result<napi::sys::napi_value, Code> {
    let mut keys = std::ptr::null_mut();
    // SAFETY: `raw_env` and `raw_obj` are valid handles on the current JS thread, and `keys` is written before it is read.
    let st = unsafe {
        napi::sys::napi_get_all_property_names(
            raw_env,
            raw_obj,
            napi::sys::KeyCollectionMode::own_only,
            napi::sys::KeyFilter::enumerable | napi::sys::KeyFilter::skip_symbols,
            napi::sys::KeyConversion::numbers_to_strings,
            &mut keys,
        )
    };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, "failed to list the keys of an object"));
    }
    Ok(keys)
}

/// Helper to read an own enumerable property from a plain JS object by UTF-8 name, returning
/// `Ok(None)` if absent or `undefined` (or not an own property).
pub(crate) fn get_own_prop_raw(
    raw_env: napi::sys::napi_env,
    raw_obj: napi::sys::napi_value,
    name: &str,
) -> Result<Option<napi::sys::napi_value>, Code> {
    let mut key_val = std::ptr::null_mut();
    // SAFETY: pointer and length are those of the `str` `name`, which N-API copies.
    let st =
        unsafe { napi::sys::napi_create_string_utf8(raw_env, name.as_ptr().cast(), name.len() as isize, &mut key_val) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, format!("failed to allocate key '{name}'")));
    }
    let mut has_own = false;
    // SAFETY: `raw_obj` is a JS object and `key_val` the string just made.
    let st = unsafe { napi::sys::napi_has_own_property(raw_env, raw_obj, key_val, &mut has_own) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, format!("failed to check property '{name}'")));
    }
    if !has_own {
        return Ok(None);
    }
    let mut val_raw = std::ptr::null_mut();
    // SAFETY: `raw_obj` is a JS object and `key_val` the string just made.
    let st = unsafe { napi::sys::napi_get_property(raw_env, raw_obj, key_val, &mut val_raw) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, format!("failed to read property '{name}'")));
    }
    let mut vtype = napi::sys::ValueType::napi_undefined;
    // SAFETY: `val_raw` is the property N-API just returned.
    let st = unsafe { napi::sys::napi_typeof(raw_env, val_raw, &mut vtype) };
    if st != napi::sys::Status::napi_ok {
        return Err(read_failed(raw_env, format!("failed to inspect property '{name}'")));
    }
    if vtype == napi::sys::ValueType::napi_undefined { Ok(None) } else { Ok(Some(val_raw)) }
}

/// Lossless `CanonicalValue -> napi_value` serializer: emits genuine JS `Date` for `Timestamp`,
/// contiguous JS `Uint8Array` for `Bytes` (single allocation + memcpy, zero 16M-element JSON blowup),
/// safe `number` / lossless `BigInt` for `Int`, and `RawHandleScope`-chunked Arrays/Objects.
pub(crate) fn canonical_value_to_raw(
    raw_env: napi::sys::napi_env,
    val: &CanonicalValue,
    depth: usize,
) -> napi::Result<napi::sys::napi_value> {
    if depth > MAX_JS_JSON_DEPTH {
        return Err(napi::Error::from_reason(format!("value nesting exceeds max depth {MAX_JS_JSON_DEPTH}")));
    }
    let mut out = std::ptr::null_mut();
    let st = match val {
        // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
        CanonicalValue::Null => unsafe { napi::sys::napi_get_null(raw_env, &mut out) },
        // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
        CanonicalValue::Bool(b) => unsafe { napi::sys::napi_get_boolean(raw_env, *b, &mut out) },
        CanonicalValue::Int(i) => {
            if (-MAX_SAFE_JS_I64..=MAX_SAFE_JS_I64).contains(i) {
                // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
                unsafe { napi::sys::napi_create_double(raw_env, *i as f64, &mut out) }
            } else {
                // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
                unsafe { napi::sys::napi_create_bigint_int64(raw_env, *i, &mut out) }
            }
        }
        // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
        CanonicalValue::Float(f) => unsafe { napi::sys::napi_create_double(raw_env, *f, &mut out) },
        CanonicalValue::Timestamp { ms, .. } => {
            if !(elmdb_wire::MIN_TIMESTAMP_MS..=elmdb_wire::MAX_TIMESTAMP_MS).contains(ms) {
                return Err(napi::Error::from_reason(format!(
                    "timestamp ms {ms} outside ECMA Date range [{}..={}]",
                    elmdb_wire::MIN_TIMESTAMP_MS,
                    elmdb_wire::MAX_TIMESTAMP_MS
                )));
            }
            // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
            unsafe { napi::sys::napi_create_date(raw_env, *ms as f64, &mut out) }
        }
        // SAFETY: pointer and length are those of the string `s`, which N-API copies.
        CanonicalValue::String(s) | CanonicalValue::DanglingRef(s) => unsafe {
            napi::sys::napi_create_string_utf8(raw_env, s.as_ptr().cast(), s.len() as isize, &mut out)
        },
        CanonicalValue::EntityRef(k) => {
            let s = format!("__entity_key:{k}");
            // SAFETY: pointer and length are those of the string `s`, which N-API copies.
            unsafe { napi::sys::napi_create_string_utf8(raw_env, s.as_ptr().cast(), s.len() as isize, &mut out) }
        }
        CanonicalValue::Bytes(b) => {
            let mut data_ptr = std::ptr::null_mut();
            let mut ab = std::ptr::null_mut();
            // SAFETY: `raw_env` is the environment of this JS thread, and both out-pointers are locals of the type
            // N-API writes.
            let st = unsafe { napi::sys::napi_create_arraybuffer(raw_env, b.len(), &mut data_ptr, &mut ab) };
            if st != napi::sys::Status::napi_ok {
                clear_pending_exception(raw_env);
                return Err(napi::Error::from_reason("failed to allocate ArrayBuffer for Bytes"));
            }
            if !b.is_empty() {
                if data_ptr.is_null() {
                    return Err(napi::Error::from_reason("null ArrayBuffer backing store"));
                }
                // SAFETY: `napi_create_arraybuffer` allocated `b.len()` writable bytes at `data_ptr`.
                unsafe { std::ptr::copy_nonoverlapping(b.as_ptr(), data_ptr.cast::<u8>(), b.len()) };
            }
            // SAFETY: `ab` is the ArrayBuffer just made, of `b.len()` bytes, and the view starts at 0.
            unsafe {
                napi::sys::napi_create_typedarray(
                    raw_env,
                    napi::sys::TypedarrayType::uint8_array,
                    b.len(),
                    ab,
                    0,
                    &mut out,
                )
            }
        }
        CanonicalValue::Array(items) => {
            // SAFETY: the environment is that of this JS thread, and the out-pointer a local to write to.
            let st = unsafe { napi::sys::napi_create_array_with_length(raw_env, items.len(), &mut out) };
            if st != napi::sys::Status::napi_ok {
                clear_pending_exception(raw_env);
                return Err(napi::Error::from_reason("failed to allocate JS array"));
            }
            for (chunk_idx, chunk) in items.chunks(HANDLE_SCOPE_CHUNK).enumerate() {
                let _scope = RawHandleScope::open(raw_env)
                    .map_err(|_| napi::Error::from_reason("failed to open N-API handle scope"))?;
                let base = chunk_idx * HANDLE_SCOPE_CHUNK;
                for (offset, item) in chunk.iter().enumerate() {
                    let elem = canonical_value_to_raw(raw_env, item, depth + 1)?;
                    let idx_u32 = u32::try_from(base + offset)
                        .map_err(|_| napi::Error::from_reason("JS array length exceeds u32::MAX"))?;
                    // SAFETY: `out` is the array made above and `elem` a value made on the same `raw_env`.
                    let st = unsafe { napi::sys::napi_set_element(raw_env, out, idx_u32, elem) };
                    if st != napi::sys::Status::napi_ok {
                        clear_pending_exception(raw_env);
                        return Err(napi::Error::from_reason("failed to set JS array element"));
                    }
                }
            }
            napi::sys::Status::napi_ok
        }
        CanonicalValue::Object(entries) => {
            // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
            let st = unsafe { napi::sys::napi_create_object(raw_env, &mut out) };
            if st != napi::sys::Status::napi_ok {
                clear_pending_exception(raw_env);
                return Err(napi::Error::from_reason("failed to allocate JS object"));
            }
            for chunk in entries.chunks(HANDLE_SCOPE_CHUNK) {
                let _scope = RawHandleScope::open(raw_env)
                    .map_err(|_| napi::Error::from_reason("failed to open N-API handle scope"))?;
                for (k, v) in chunk {
                    let prop_val = canonical_value_to_raw(raw_env, v, depth + 1)?;
                    set_own_prop_utf8(raw_env, out, k, prop_val)?;
                }
            }
            napi::sys::Status::napi_ok
        }
    };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to materialize canonical JS value"));
    }
    Ok(out)
}

pub(crate) fn set_own_prop_utf8(
    raw_env: napi::sys::napi_env,
    obj: napi::sys::napi_value,
    key: &str,
    val: napi::sys::napi_value,
) -> napi::Result<()> {
    let mut key_val = std::ptr::null_mut();
    // SAFETY: pointer and length are those of the `str` `key`, which N-API copies.
    let st =
        unsafe { napi::sys::napi_create_string_utf8(raw_env, key.as_ptr().cast(), key.len() as isize, &mut key_val) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to allocate JS property key"));
    }
    // Use `napi_define_properties` when key == "__proto__" to prevent prototype mutation.
    if key == "__proto__" {
        let desc = napi::sys::napi_property_descriptor {
            utf8name: std::ptr::null(),
            name: key_val,
            method: None,
            getter: None,
            setter: None,
            value: val,
            attributes: napi::sys::PropertyAttributes::writable
                | napi::sys::PropertyAttributes::enumerable
                | napi::sys::PropertyAttributes::configurable,
            data: std::ptr::null_mut(),
        };
        // SAFETY: `desc` is the one descriptor the count names, and lives through the call; `obj`, `key_val` and `val`
        // are valid handles.
        let st = unsafe { napi::sys::napi_define_properties(raw_env, obj, 1, &desc) };
        if st != napi::sys::Status::napi_ok {
            clear_pending_exception(raw_env);
            return Err(napi::Error::from_reason("failed to define own property"));
        }
        return Ok(());
    }
    // SAFETY: `obj` is a JS object, `key_val` the string just made, and `val` a valid handle.
    let st = unsafe { napi::sys::napi_set_property(raw_env, obj, key_val, val) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to set JS object property"));
    }
    Ok(())
}

pub(crate) fn raw_utf8_str(raw_env: napi::sys::napi_env, s: &str) -> napi::Result<napi::sys::napi_value> {
    let mut out = std::ptr::null_mut();
    // SAFETY: pointer and length are those of the string `s`, which N-API copies.
    let st = unsafe { napi::sys::napi_create_string_utf8(raw_env, s.as_ptr().cast(), s.len() as isize, &mut out) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to create JS string"));
    }
    Ok(out)
}

pub(crate) fn raw_u64(raw_env: napi::sys::napi_env, n: u64) -> napi::Result<napi::sys::napi_value> {
    let mut out = std::ptr::null_mut();
    let st = if n <= MAX_SAFE_JS_U64 {
        // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
        unsafe { napi::sys::napi_create_double(raw_env, n as f64, &mut out) }
    } else {
        // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
        unsafe { napi::sys::napi_create_bigint_uint64(raw_env, n, &mut out) }
    };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to create JS integer"));
    }
    Ok(out)
}

pub(crate) fn raw_f64(raw_env: napi::sys::napi_env, f: f64) -> napi::Result<napi::sys::napi_value> {
    let mut out = std::ptr::null_mut();
    // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
    let st = unsafe { napi::sys::napi_create_double(raw_env, f, &mut out) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to create JS number"));
    }
    Ok(out)
}

pub(crate) fn raw_bool(raw_env: napi::sys::napi_env, b: bool) -> napi::Result<napi::sys::napi_value> {
    let mut out = std::ptr::null_mut();
    // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
    let st = unsafe { napi::sys::napi_get_boolean(raw_env, b, &mut out) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to create JS boolean"));
    }
    Ok(out)
}

pub(crate) fn raw_null(raw_env: napi::sys::napi_env) -> napi::Result<napi::sys::napi_value> {
    let mut out = std::ptr::null_mut();
    // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
    let st = unsafe { napi::sys::napi_get_null(raw_env, &mut out) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to get JS null"));
    }
    Ok(out)
}

pub(crate) fn raw_obj(raw_env: napi::sys::napi_env) -> napi::Result<napi::sys::napi_value> {
    let mut out = std::ptr::null_mut();
    // SAFETY: `raw_env` is the environment of this JS thread, and `out` a local to write to.
    let st = unsafe { napi::sys::napi_create_object(raw_env, &mut out) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to allocate JS object"));
    }
    Ok(out)
}

pub(crate) fn raw_arr<T>(
    raw_env: napi::sys::napi_env,
    items: &[T],
    mut encode: impl FnMut(napi::sys::napi_env, &T) -> napi::Result<napi::sys::napi_value>,
) -> napi::Result<napi::sys::napi_value> {
    let mut out = std::ptr::null_mut();
    // SAFETY: the environment is that of this JS thread, and the out-pointer a local to write to.
    let st = unsafe { napi::sys::napi_create_array_with_length(raw_env, items.len(), &mut out) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to allocate JS array"));
    }
    for (chunk_idx, chunk) in items.chunks(HANDLE_SCOPE_CHUNK).enumerate() {
        let _scope =
            RawHandleScope::open(raw_env).map_err(|_| napi::Error::from_reason("failed to open N-API handle scope"))?;
        let base = chunk_idx * HANDLE_SCOPE_CHUNK;
        for (offset, item) in chunk.iter().enumerate() {
            let elem = encode(raw_env, item)?;
            let idx_u32 = u32::try_from(base + offset)
                .map_err(|_| napi::Error::from_reason("JS array length exceeds u32::MAX"))?;
            // SAFETY: `out` is the array made above and `elem` a value made on the same `raw_env`.
            let st = unsafe { napi::sys::napi_set_element(raw_env, out, idx_u32, elem) };
            if st != napi::sys::Status::napi_ok {
                clear_pending_exception(raw_env);
                return Err(napi::Error::from_reason("failed to set JS array element"));
            }
        }
    }
    Ok(out)
}

/// Per-response interned V8 property keys allocated in the outer N-API handle scope so every row
/// in a `Rows` / `Hits` response reuses the exact same V8 key handles (zero per-row key allocations).
pub(crate) struct RowKeyInterner<'a> {
    k_id: napi::sys::napi_value,
    k_type_name: napi::sys::napi_value,
    k_trashed: napi::sys::napi_value,
    k_fields: napi::sys::napi_value,
    field_keys: std::collections::HashMap<&'a str, napi::sys::napi_value>,
}

impl<'a> RowKeyInterner<'a> {
    /// Caps outer-scope interned field-name handles so wide `additional_fields: true` datasets never
    /// bloat the outer V8 handle scope; excess dynamic keys fall back to chunk-scoped `set_own_prop_utf8`.
    const MAX_INTERNED_FIELD_KEYS: usize = 256;

    pub(crate) fn from_rows(
        raw_env: napi::sys::napi_env,
        rows: impl Iterator<Item = &'a CanonicalRow>,
    ) -> napi::Result<Self> {
        let k_id = raw_utf8_str(raw_env, "id")?;
        let k_type_name = raw_utf8_str(raw_env, "typeName")?;
        let k_trashed = raw_utf8_str(raw_env, "trashed")?;
        let k_fields = raw_utf8_str(raw_env, "fields")?;
        let mut field_keys: std::collections::HashMap<&'a str, napi::sys::napi_value> =
            std::collections::HashMap::new();
        'outer: for r in rows {
            for k in r.fields.keys() {
                let ks = k.as_str();
                if ks != "__proto__" && !field_keys.contains_key(ks) {
                    if field_keys.len() >= Self::MAX_INTERNED_FIELD_KEYS {
                        break 'outer;
                    }
                    field_keys.insert(ks, raw_utf8_str(raw_env, ks)?);
                }
            }
        }
        Ok(Self { k_id, k_type_name, k_trashed, k_fields, field_keys })
    }
}

#[inline]
pub(crate) fn set_prop_interned(
    raw_env: napi::sys::napi_env,
    obj: napi::sys::napi_value,
    key: napi::sys::napi_value,
    val: napi::sys::napi_value,
) -> napi::Result<()> {
    // SAFETY: the caller made `obj`, `key` and `val` on `raw_env`, in scopes that are still open.
    let st = unsafe { napi::sys::napi_set_property(raw_env, obj, key, val) };
    if st != napi::sys::Status::napi_ok {
        clear_pending_exception(raw_env);
        return Err(napi::Error::from_reason("failed to set JS object property"));
    }
    Ok(())
}

/// Rows with at most this many fields skip an inner `RawHandleScope` (safe inside `raw_arr`'s
/// chunked scope while keeping worst-case handles per chunk tightly bounded).
pub(crate) const INLINE_ROW_SCOPE_THRESHOLD: usize = 64;

pub(crate) fn canonical_row_to_raw_interned(
    raw_env: napi::sys::napi_env,
    row: &CanonicalRow,
    keys: &RowKeyInterner<'_>,
) -> napi::Result<napi::sys::napi_value> {
    let obj = raw_obj(raw_env)?;
    set_prop_interned(raw_env, obj, keys.k_id, raw_utf8_str(raw_env, &row.id)?)?;
    set_prop_interned(raw_env, obj, keys.k_type_name, raw_utf8_str(raw_env, &row.type_name)?)?;
    set_prop_interned(raw_env, obj, keys.k_trashed, raw_bool(raw_env, row.trashed)?)?;
    let fields_obj = raw_obj(raw_env)?;
    if row.fields.len() <= INLINE_ROW_SCOPE_THRESHOLD {
        for (k, v) in &row.fields {
            let val = canonical_value_to_raw(raw_env, v, 0)?;
            if let Some(&kv) = keys.field_keys.get(k.as_str()) {
                set_prop_interned(raw_env, fields_obj, kv, val)?;
            } else {
                set_own_prop_utf8(raw_env, fields_obj, k, val)?;
            }
        }
    } else {
        let mut iter = row.fields.iter();
        loop {
            let _scope = RawHandleScope::open(raw_env)
                .map_err(|_| napi::Error::from_reason("failed to open N-API handle scope"))?;
            let mut processed = 0usize;
            for (k, v) in iter.by_ref().take(HANDLE_SCOPE_CHUNK) {
                processed += 1;
                let val = canonical_value_to_raw(raw_env, v, 0)?;
                if let Some(&kv) = keys.field_keys.get(k.as_str()) {
                    set_prop_interned(raw_env, fields_obj, kv, val)?;
                } else {
                    set_own_prop_utf8(raw_env, fields_obj, k, val)?;
                }
            }
            if processed < HANDLE_SCOPE_CHUNK {
                break;
            }
        }
    }
    set_prop_interned(raw_env, obj, keys.k_fields, fields_obj)?;
    Ok(obj)
}

pub(crate) fn canonical_row_to_raw(
    raw_env: napi::sys::napi_env,
    row: &CanonicalRow,
) -> napi::Result<napi::sys::napi_value> {
    let obj = raw_obj(raw_env)?;
    set_own_prop_utf8(raw_env, obj, "id", raw_utf8_str(raw_env, &row.id)?)?;
    set_own_prop_utf8(raw_env, obj, "typeName", raw_utf8_str(raw_env, &row.type_name)?)?;
    set_own_prop_utf8(raw_env, obj, "trashed", raw_bool(raw_env, row.trashed)?)?;
    let fields_obj = raw_obj(raw_env)?;
    if row.fields.len() <= INLINE_ROW_SCOPE_THRESHOLD {
        for (k, v) in &row.fields {
            let val = canonical_value_to_raw(raw_env, v, 0)?;
            set_own_prop_utf8(raw_env, fields_obj, k, val)?;
        }
    } else {
        let mut iter = row.fields.iter();
        loop {
            let _scope = RawHandleScope::open(raw_env)
                .map_err(|_| napi::Error::from_reason("failed to open N-API handle scope"))?;
            let mut processed = 0usize;
            for (k, v) in iter.by_ref().take(HANDLE_SCOPE_CHUNK) {
                processed += 1;
                let val = canonical_value_to_raw(raw_env, v, 0)?;
                set_own_prop_utf8(raw_env, fields_obj, k, val)?;
            }
            if processed < HANDLE_SCOPE_CHUNK {
                break;
            }
        }
    }
    set_own_prop_utf8(raw_env, obj, "fields", fields_obj)?;
    Ok(obj)
}

pub(crate) fn canonical_value_opt_to_js(env: &Env, val: Option<&CanonicalValue>) -> Result<Unknown<'static>, Code> {
    let raw = match val {
        None => {
            let mut out = std::ptr::null_mut();
            // SAFETY: `env.raw()` is a valid N-API env on this JS thread.
            let st = unsafe { napi::sys::napi_get_undefined(env.raw(), &mut out) };
            if st != napi::sys::Status::napi_ok {
                return Err(napi::Error::new(
                    Code::from(ErrorCode::Internal),
                    "failed to construct JS undefined".to_owned(),
                ));
            }
            Ok(out)
        }
        Some(v) => canonical_value_to_raw(env.raw(), v, 0),
    }
    .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))?;
    // SAFETY: `raw` is a valid JS value handle allocated in `env.raw()`.
    unsafe { Unknown::from_napi_value(env.raw(), raw) }
        .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))
}

pub(crate) fn canonical_row_opt_to_js(env: &Env, row: Option<&CanonicalRow>) -> Result<Unknown<'static>, Code> {
    let raw = match row {
        None => raw_null(env.raw()),
        Some(r) => canonical_row_to_raw(env.raw(), r),
    }
    .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))?;
    // SAFETY: `raw` was made just above in `env`.
    unsafe { Unknown::from_napi_value(env.raw(), raw) }
        .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))
}

pub(crate) fn canonical_edges_to_js(env: &Env, edges: &[CanonicalRelationRow]) -> Result<Unknown<'static>, Code> {
    let raw = raw_arr(env.raw(), edges, |raw_env, e| {
        let obj = raw_obj(raw_env)?;
        set_own_prop_utf8(raw_env, obj, "relKind", raw_utf8_str(raw_env, &e.rel_kind)?)?;
        set_own_prop_utf8(raw_env, obj, "sourceId", raw_utf8_str(raw_env, &e.source_id)?)?;
        set_own_prop_utf8(raw_env, obj, "targetId", raw_utf8_str(raw_env, &e.target_id)?)?;
        set_own_prop_utf8(raw_env, obj, "weight", raw_f64(raw_env, e.weight)?)?;
        let info_val = match &e.info {
            None => raw_null(raw_env)?,
            Some(v) => canonical_value_to_raw(raw_env, v, 0)?,
        };
        set_own_prop_utf8(raw_env, obj, "info", info_val)?;
        Ok(obj)
    })
    .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))?;
    // SAFETY: `raw` was made just above in `env`.
    unsafe { Unknown::from_napi_value(env.raw(), raw) }
        .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))
}

pub(crate) fn canonical_hit_to_raw(
    raw_env: napi::sys::napi_env,
    hit: &CanonicalHit,
    row_keys: &RowKeyInterner<'_>,
) -> napi::Result<napi::sys::napi_value> {
    let obj = raw_obj(raw_env)?;
    set_prop_interned(raw_env, obj, row_keys.k_id, raw_utf8_str(raw_env, &hit.id)?)?;
    set_own_prop_utf8(raw_env, obj, "score", raw_f64(raw_env, hit.score)?)?;
    if let Some(ref r) = hit.row {
        set_own_prop_utf8(raw_env, obj, "row", canonical_row_to_raw_interned(raw_env, r, row_keys)?)?;
    }
    if let Some(ref hl) = hit.highlights {
        let hl_obj = raw_obj(raw_env)?;
        for (field, spans) in hl.as_ref() {
            let spans_arr = raw_arr(raw_env, spans, |env, &(el, s, e)| {
                let mut tuple = std::ptr::null_mut();
                // SAFETY: the environment is that of this JS thread, and the out-pointer a local to write to.
                let st = unsafe { napi::sys::napi_create_array_with_length(env, 3, &mut tuple) };
                if st != napi::sys::Status::napi_ok {
                    clear_pending_exception(env);
                    return Err(napi::Error::from_reason("failed to allocate highlight span"));
                }
                for (i, val) in [raw_u64(env, u64::from(el))?, raw_u64(env, s as u64)?, raw_u64(env, e as u64)?]
                    .into_iter()
                    .enumerate()
                {
                    // SAFETY: `tuple` is the array made above and `val` a number made on the same `env`.
                    let st = unsafe { napi::sys::napi_set_element(env, tuple, i as u32, val) };
                    if st != napi::sys::Status::napi_ok {
                        clear_pending_exception(env);
                        return Err(napi::Error::from_reason("failed to set highlight span element"));
                    }
                }
                Ok(tuple)
            })?;
            set_own_prop_utf8(raw_env, hl_obj, field, spans_arr)?;
        }
        set_own_prop_utf8(raw_env, obj, "highlights", hl_obj)?;
    }
    Ok(obj)
}

pub(crate) fn canonical_answer_to_js(env: &Env, ans: &CanonicalQueryAnswer) -> napi::Result<Unknown<'static>> {
    let raw_env = env.raw();
    let obj = raw_obj(raw_env)?;
    match &ans.body {
        CanonicalQueryAnswerBody::Ids { ids } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "ids")?)?;
            set_own_prop_utf8(raw_env, obj, "ids", raw_arr(raw_env, ids, |e, s| raw_utf8_str(e, s))?)?;
        }
        CanonicalQueryAnswerBody::Rows { rows } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "rows")?)?;
            let row_keys = RowKeyInterner::from_rows(raw_env, rows.iter())?;
            set_own_prop_utf8(
                raw_env,
                obj,
                "rows",
                raw_arr(raw_env, rows, |e, r| canonical_row_to_raw_interned(e, r, &row_keys))?,
            )?;
        }
        CanonicalQueryAnswerBody::Hits { hits } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "hits")?)?;
            let row_keys = RowKeyInterner::from_rows(raw_env, hits.iter().filter_map(|h| h.row.as_deref()))?;
            set_own_prop_utf8(
                raw_env,
                obj,
                "hits",
                raw_arr(raw_env, hits, |e, h| canonical_hit_to_raw(e, h, &row_keys))?,
            )?;
        }
        CanonicalQueryAnswerBody::Count { count } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "count")?)?;
            set_own_prop_utf8(raw_env, obj, "count", raw_u64(raw_env, *count)?)?;
        }
        CanonicalQueryAnswerBody::Exists { exists } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "exists")?)?;
            set_own_prop_utf8(raw_env, obj, "exists", raw_bool(raw_env, *exists)?)?;
        }
        CanonicalQueryAnswerBody::Sum { sum } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "sum")?)?;
            set_own_prop_utf8(raw_env, obj, "sum", raw_f64(raw_env, *sum)?)?;
        }
        CanonicalQueryAnswerBody::MinMax { min, max } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "minMax")?)?;
            let min_v = match min {
                None => raw_null(raw_env)?,
                Some(v) => canonical_value_to_raw(raw_env, v, 0)?,
            };
            let max_v = match max {
                None => raw_null(raw_env)?,
                Some(v) => canonical_value_to_raw(raw_env, v, 0)?,
            };
            set_own_prop_utf8(raw_env, obj, "min", min_v)?;
            set_own_prop_utf8(raw_env, obj, "max", max_v)?;
        }
        CanonicalQueryAnswerBody::GroupCounts { groups } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "groupCounts")?)?;
            let g_arr = raw_arr(raw_env, groups, |e, (k, c)| {
                let mut pair = std::ptr::null_mut();
                // SAFETY: the environment is that of this JS thread, and the out-pointer a local to write to.
                let st = unsafe { napi::sys::napi_create_array_with_length(e, 2, &mut pair) };
                if st != napi::sys::Status::napi_ok {
                    clear_pending_exception(e);
                    return Err(napi::Error::from_reason("failed to allocate groupCount pair"));
                }
                let kv = canonical_value_to_raw(e, k, 0)?;
                let cv = raw_u64(e, *c)?;
                // SAFETY: `pair` is the array made above, and both values were made on the same `e`.
                unsafe {
                    if napi::sys::napi_set_element(e, pair, 0, kv) != napi::sys::Status::napi_ok
                        || napi::sys::napi_set_element(e, pair, 1, cv) != napi::sys::Status::napi_ok
                    {
                        clear_pending_exception(e);
                        return Err(napi::Error::from_reason("failed to populate groupCount pair"));
                    }
                }
                Ok(pair)
            })?;
            set_own_prop_utf8(raw_env, obj, "groups", g_arr)?;
        }
        CanonicalQueryAnswerBody::Groups { groups } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "groups")?)?;
            let g_arr = raw_arr(raw_env, groups, |e, (k, ids)| {
                let mut pair = std::ptr::null_mut();
                // SAFETY: the environment is that of this JS thread, and the out-pointer a local to write to.
                let st = unsafe { napi::sys::napi_create_array_with_length(e, 2, &mut pair) };
                if st != napi::sys::Status::napi_ok {
                    clear_pending_exception(e);
                    return Err(napi::Error::from_reason("failed to allocate group pair"));
                }
                let kv = canonical_value_to_raw(e, k, 0)?;
                let id_arr = raw_arr(e, ids, |env2, s| raw_utf8_str(env2, s))?;
                // SAFETY: `pair` is the array made above, and both values were made on the same `e`.
                unsafe {
                    if napi::sys::napi_set_element(e, pair, 0, kv) != napi::sys::Status::napi_ok
                        || napi::sys::napi_set_element(e, pair, 1, id_arr) != napi::sys::Status::napi_ok
                    {
                        clear_pending_exception(e);
                        return Err(napi::Error::from_reason("failed to populate group pair"));
                    }
                }
                Ok(pair)
            })?;
            set_own_prop_utf8(raw_env, obj, "groups", g_arr)?;
        }
        CanonicalQueryAnswerBody::Degrees { degrees } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "degrees")?)?;
            let d_arr = raw_arr(raw_env, degrees, |e, (id, d)| {
                let mut pair = std::ptr::null_mut();
                // SAFETY: the environment is that of this JS thread, and the out-pointer a local to write to.
                let st = unsafe { napi::sys::napi_create_array_with_length(e, 2, &mut pair) };
                if st != napi::sys::Status::napi_ok {
                    clear_pending_exception(e);
                    return Err(napi::Error::from_reason("failed to allocate degree pair"));
                }
                let iv = raw_utf8_str(e, id)?;
                let dv = raw_u64(e, *d)?;
                // SAFETY: `pair` is the array made above, and both values were made on the same `e`.
                unsafe {
                    if napi::sys::napi_set_element(e, pair, 0, iv) != napi::sys::Status::napi_ok
                        || napi::sys::napi_set_element(e, pair, 1, dv) != napi::sys::Status::napi_ok
                    {
                        clear_pending_exception(e);
                        return Err(napi::Error::from_reason("failed to populate degree pair"));
                    }
                }
                Ok(pair)
            })?;
            set_own_prop_utf8(raw_env, obj, "degrees", d_arr)?;
        }
        CanonicalQueryAnswerBody::GraphGroups { groups } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "graphGroups")?)?;
            let g_arr = raw_arr(raw_env, groups, |e, grp| raw_arr(e, grp, |env2, s| raw_utf8_str(env2, s)))?;
            set_own_prop_utf8(raw_env, obj, "groups", g_arr)?;
        }
        CanonicalQueryAnswerBody::GraphTopo { order, cycles } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "graphTopo")?)?;
            set_own_prop_utf8(raw_env, obj, "order", raw_arr(raw_env, order, |e, s| raw_utf8_str(e, s))?)?;
            set_own_prop_utf8(raw_env, obj, "cycles", raw_u64(raw_env, u64::from(*cycles))?)?;
        }
        CanonicalQueryAnswerBody::GraphPpr { scores, converged, iterations } => {
            set_own_prop_utf8(raw_env, obj, "kind", raw_utf8_str(raw_env, "graphPpr")?)?;
            let row_keys = RowKeyInterner::from_rows(raw_env, scores.iter().filter_map(|h| h.row.as_deref()))?;
            set_own_prop_utf8(
                raw_env,
                obj,
                "scores",
                raw_arr(raw_env, scores, |e, h| canonical_hit_to_raw(e, h, &row_keys))?,
            )?;
            set_own_prop_utf8(raw_env, obj, "converged", raw_bool(raw_env, *converged)?)?;
            set_own_prop_utf8(raw_env, obj, "iterations", raw_u64(raw_env, u64::from(*iterations))?)?;
        }
    }
    if let Some(ref exp) = ans.explain {
        set_own_prop_utf8(raw_env, obj, "explain", json_value_to_raw(raw_env, exp, 0)?)?;
    }
    if let Some(ref cur) = ans.next_cursor {
        set_own_prop_utf8(raw_env, obj, "nextCursor", raw_utf8_str(raw_env, cur)?)?;
    }
    // SAFETY: `obj` was made just above in `raw_env`.
    unsafe { Unknown::from_napi_value(raw_env, obj) }
}

pub(crate) fn canonical_answer_to_js_code(env: &Env, ans: &CanonicalQueryAnswer) -> Result<Unknown<'static>, Code> {
    canonical_answer_to_js(env, ans).map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))
}

pub(crate) fn stored_cursor_to_raw(
    raw_env: napi::sys::napi_env,
    cur: &elmdb::CursorReceipt,
    pending_seq: Option<u64>,
) -> Result<napi::sys::napi_value, Code> {
    let pos_u = seq_to_js_safe(cur.position.sequence).map_err(|e| to_js(elmdb::hardwood_error_to_elmdb(e)))?;
    let pin_u = seq_to_js_safe(cur.native_pin).map_err(|e| to_js(elmdb::hardwood_error_to_elmdb(e)))?;
    // Pending revisions are unit-local. A concrete pass can pin committed
    // history even when the position itself points at the pending commit.
    let rev = if let Some(token) = cur.pending_id() {
        if pending_seq.is_none() {
            return Err(to_js(ElmdbError::new(ErrorCode::Internal, "pending cursor outside a write unit")));
        }
        -js_safe_seq_f64(token).map_err(to_js)?
    } else {
        js_safe_seq_f64(cur.rev).map_err(to_js)?
    };
    let pin = if Some(pin_u) == pending_seq { rev } else { js_safe_seq_f64(pin_u).map_err(to_js)? };
    let map_e = |e: napi::Error| napi::Error::new(Code::from(ErrorCode::Internal), e.reason);
    let pos = if Some(pos_u) == pending_seq {
        raw_utf8_str(raw_env, "thisCommit").map_err(map_e)?
    } else {
        let obj = raw_obj(raw_env).map_err(map_e)?;
        let seq = js_safe_seq_f64(pos_u).map_err(to_js)?;
        set_own_prop_utf8(raw_env, obj, "sequence", raw_f64(raw_env, seq).map_err(map_e)?).map_err(map_e)?;
        if let Some(ref k) = cur.position.key {
            set_own_prop_utf8(raw_env, obj, "key", raw_utf8_str(raw_env, k).map_err(map_e)?).map_err(map_e)?;
        }
        obj
    };
    let out = raw_obj(raw_env).map_err(map_e)?;
    set_own_prop_utf8(raw_env, out, "position", pos).map_err(map_e)?;
    if let Some(pass) = cur.pass {
        let pass_u = seq_to_js_safe(pass).map_err(|e| to_js(elmdb::hardwood_error_to_elmdb(e)))?;
        let value = if Some(pass_u) == pending_seq {
            raw_utf8_str(raw_env, "thisCommit").map_err(map_e)?
        } else {
            raw_f64(raw_env, js_safe_seq_f64(pass_u).map_err(to_js)?).map_err(map_e)?
        };
        set_own_prop_utf8(raw_env, out, "pass", value).map_err(map_e)?;
    }
    set_own_prop_utf8(raw_env, out, "version", raw_u64(raw_env, u64::from(cur.version)).map_err(map_e)?)
        .map_err(map_e)?;
    set_own_prop_utf8(raw_env, out, "nativePin", raw_f64(raw_env, pin).map_err(map_e)?).map_err(map_e)?;
    set_own_prop_utf8(raw_env, out, "rev", raw_f64(raw_env, rev).map_err(map_e)?).map_err(map_e)?;
    Ok(out)
}
