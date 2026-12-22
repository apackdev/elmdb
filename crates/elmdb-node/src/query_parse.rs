use crate::*;

use crate::codec::*;
use crate::hooks::read_failed;

/// Converts a JS `QueryFilter` object into structural JSON while extracting every filter literal
/// (`eq.value`, `ne.value`, `in.values[*]`, `range.low[0]` THEN `range.high[0]`, recursively through
/// `and`/`or`/`not`) in exact canonical traversal order via `js_to_canonical_value`.
pub(crate) fn js_to_query_filter_with_literals(
    raw_env: napi::sys::napi_env,
    raw_val: napi::sys::napi_value,
    literals: &mut Vec<CanonicalValue>,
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
    if st != napi::sys::Status::napi_ok || vtype != napi::sys::ValueType::napi_object {
        return Err(read_failed(raw_env, "invalid query filter: expected plain object"));
    }
    let mut is_arr = false;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_is_array(raw_env, raw_val, &mut is_arr) };
    if st != napi::sys::Status::napi_ok || is_arr || !is_plain_js_object(raw_env, raw_val)? {
        return Err(read_failed(raw_env, "invalid query filter: expected plain object"));
    }

    let op_raw =
        get_own_prop_raw(raw_env, raw_val, "op")?.ok_or_else(|| bad_arg("invalid query filter: missing 'op'"))?;
    let op = strict_raw_str(raw_env, op_raw)?;

    let mut map = serde_json::Map::new();
    map.insert("op".into(), serde_json::Value::String(op.clone()));

    match op.as_str() {
        "eq" | "ne" => {
            if let Some(f_raw) = get_own_prop_raw(raw_env, raw_val, "field")? {
                map.insert("field".into(), js_to_strict_json(raw_env, f_raw, depth + 1, budget)?);
            }
            if let Some(v_raw) = get_own_prop_raw(raw_env, raw_val, "value")? {
                let cv = js_to_canonical_value(raw_env, v_raw, 0, budget)?;
                literals.push(cv);
                map.insert("value".into(), serde_json::Value::Null);
            }
        }
        "in" => {
            if let Some(f_raw) = get_own_prop_raw(raw_env, raw_val, "field")? {
                map.insert("field".into(), js_to_strict_json(raw_env, f_raw, depth + 1, budget)?);
            }
            if let Some(vs_raw) = get_own_prop_raw(raw_env, raw_val, "values")? {
                let cap = *budget;
                let vals = extract_bounded_array(raw_env, vs_raw, cap, "in filter values", |env, elem| {
                    js_to_canonical_value(env, elem, 0, budget)
                })?;
                let placeholders = vec![serde_json::Value::Null; vals.len()];
                literals.extend(vals);
                map.insert("values".into(), serde_json::Value::Array(placeholders));
            }
        }
        "range" => {
            if let Some(f_raw) = get_own_prop_raw(raw_env, raw_val, "field")? {
                map.insert("field".into(), js_to_strict_json(raw_env, f_raw, depth + 1, budget)?);
            }
            // Extract `low` strictly BEFORE `high` to match `compile_filter` traversal order!
            for bound_key in ["low", "high"] {
                if let Some(b_raw) = get_own_prop_raw(raw_env, raw_val, bound_key)? {
                    let mut bt = napi::sys::ValueType::napi_undefined;
                    // SAFETY: `b_raw` is the property N-API just returned.
                    let st = unsafe { napi::sys::napi_typeof(raw_env, b_raw, &mut bt) };
                    if st != napi::sys::Status::napi_ok {
                        return Err(read_failed(raw_env, format!("invalid range '{bound_key}'")));
                    }
                    if bt == napi::sys::ValueType::napi_null {
                        map.insert(bound_key.into(), serde_json::Value::Null);
                    } else {
                        // Parse elements into owned Rust values *inside* `extract_bounded_array`'s
                        // `RawHandleScope` so no raw `napi_value` escapes a closed handle scope.
                        enum RangeSlot {
                            Val(CanonicalValue),
                            Inc(serde_json::Value),
                        }
                        let mut slot_idx = 0usize;
                        let parsed_pair = extract_bounded_array(raw_env, b_raw, 2, bound_key, |env, elem| {
                            let res = if slot_idx == 0 {
                                RangeSlot::Val(js_to_canonical_value(env, elem, 0, budget)?)
                            } else {
                                RangeSlot::Inc(js_to_strict_json(env, elem, depth + 1, budget)?)
                            };
                            slot_idx += 1;
                            Ok(res)
                        })?;
                        if parsed_pair.len() != 2 {
                            return Err(bad_arg(format!("range '{bound_key}' must be a [value, inclusive] tuple")));
                        }
                        let mut iter = parsed_pair.into_iter();
                        let (Some(RangeSlot::Val(cv)), Some(RangeSlot::Inc(inc))) = (iter.next(), iter.next()) else {
                            return Err(bad_arg(format!("range '{bound_key}' must be a [value, inclusive] tuple")));
                        };
                        literals.push(cv);
                        map.insert(bound_key.into(), serde_json::Value::Array(vec![serde_json::Value::Null, inc]));
                    }
                }
            }
        }
        "and" | "or" => {
            if let Some(fs_raw) = get_own_prop_raw(raw_env, raw_val, "filters")? {
                let cap = *budget;
                let sub = extract_bounded_array(raw_env, fs_raw, cap, "compound filters", |env, elem| {
                    js_to_query_filter_with_literals(env, elem, literals, depth + 1, budget)
                })?;
                map.insert("filters".into(), serde_json::Value::Array(sub));
            }
        }
        "not" => {
            if let Some(f_raw) = get_own_prop_raw(raw_env, raw_val, "filter")? {
                let sub = js_to_query_filter_with_literals(raw_env, f_raw, literals, depth + 1, budget)?;
                map.insert("filter".into(), sub);
            }
        }
        _ => {
            return js_to_strict_json(raw_env, raw_val, depth, budget);
        }
    }
    add_unread_keys(raw_env, raw_val, &mut map)?;
    Ok(serde_json::Value::Object(map))
}

/// Adds the keys of `raw_obj` that `map` does not have, without their values, for the protocol types to refuse by name.
/// The parsers above read the keys they know one by one, so any other would go unnoticed.
fn add_unread_keys(
    raw_env: napi::sys::napi_env,
    raw_obj: napi::sys::napi_value,
    map: &mut serde_json::Map<String, serde_json::Value>,
) -> Result<(), Code> {
    let keys = own_keys(raw_env, raw_obj)?;
    let mut count = 0u32;
    // SAFETY: `keys` is the array `own_keys` just made, on this JavaScript thread.
    let st = unsafe { napi::sys::napi_get_array_length(raw_env, keys, &mut count) };
    if st == napi::sys::Status::napi_ok && count as usize == map.len() {
        return Ok(());
    }
    extract_bounded_array(raw_env, keys, MAX_JS_JSON_NODES, "query keys", |env, key| {
        let key = strict_raw_str(env, key)?;
        if !map.contains_key(&key) && get_own_prop_raw(env, raw_obj, &key)?.is_some() {
            map.insert(key, serde_json::Value::Null);
        }
        Ok(())
    })?;
    Ok(())
}

pub(crate) fn js_to_query_step_with_literals(
    raw_env: napi::sys::napi_env,
    raw_val: napi::sys::napi_value,
    literals: &mut Vec<CanonicalValue>,
    depth: usize,
    budget: &mut usize,
) -> Result<serde_json::Value, Code> {
    if depth > MAX_JS_JSON_DEPTH {
        return Err(bad_arg(format!("JSON nesting exceeds max depth {MAX_JS_JSON_DEPTH}")));
    }
    let mut vtype = napi::sys::ValueType::napi_undefined;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_typeof(raw_env, raw_val, &mut vtype) };
    if st != napi::sys::Status::napi_ok || vtype != napi::sys::ValueType::napi_object {
        return Err(read_failed(raw_env, "invalid query step: expected plain object"));
    }
    let mut is_arr = false;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_is_array(raw_env, raw_val, &mut is_arr) };
    if st != napi::sys::Status::napi_ok || is_arr || !is_plain_js_object(raw_env, raw_val)? {
        return Err(read_failed(raw_env, "invalid query step: expected plain object"));
    }
    let Some(kind_raw) = get_own_prop_raw(raw_env, raw_val, "kind")? else {
        return js_to_strict_json(raw_env, raw_val, depth, budget);
    };
    let kind = strict_raw_str(raw_env, kind_raw)?;
    match kind.as_str() {
        "filter" => {
            let mut map = serde_json::Map::new();
            map.insert("kind".into(), serde_json::Value::String(kind));
            if let Some(expr_raw) = get_own_prop_raw(raw_env, raw_val, "expr")? {
                let expr_json = js_to_query_filter_with_literals(raw_env, expr_raw, literals, depth + 1, budget)?;
                map.insert("expr".into(), expr_json);
            }
            add_unread_keys(raw_env, raw_val, &mut map)?;
            Ok(serde_json::Value::Object(map))
        }
        "orderSlice" => {
            let keys_arr = own_keys(raw_env, raw_val)?;
            let cap = *budget;
            let mut map = serde_json::Map::new();
            let mut deferred_after_val: Option<CanonicalValue> = None;
            let _ = extract_bounded_array(raw_env, keys_arr, cap, "orderSlice keys", |env, key_raw| {
                let key_str = strict_raw_str(env, key_raw)?;
                let mut val_raw = std::ptr::null_mut();
                // SAFETY: `raw_val` is a JS object and `key_raw` one of its own string keys.
                let st = unsafe { napi::sys::napi_get_property(env, raw_val, key_raw, &mut val_raw) };
                if st != napi::sys::Status::napi_ok {
                    return Err(read_failed(env, format!("failed to read property '{key_str}'")));
                }
                let mut et = napi::sys::ValueType::napi_undefined;
                // SAFETY: `val_raw` is the property N-API just returned.
                let st = unsafe { napi::sys::napi_typeof(env, val_raw, &mut et) };
                if st != napi::sys::Status::napi_ok {
                    return Err(read_failed(env, format!("failed to inspect property '{key_str}'")));
                }
                if et == napi::sys::ValueType::napi_undefined {
                    if *budget == 0 {
                        return Err(bad_arg(format!("JSON payload exceeds max node count {MAX_JS_JSON_NODES}")));
                    }
                    *budget -= 1;
                    return Ok(());
                }
                if key_str == "afterValue" {
                    if et == napi::sys::ValueType::napi_null {
                        map.insert(key_str, serde_json::Value::Null);
                    } else {
                        // Parse into owned `CanonicalValue` BEFORE `extract_bounded_array`'s handle scope closes!
                        deferred_after_val = Some(js_to_canonical_value(env, val_raw, 0, budget)?);
                    }
                } else {
                    map.insert(key_str, js_to_strict_json(env, val_raw, depth + 1, budget)?);
                }
                Ok(())
            })?;
            if let Some(cv) = deferred_after_val {
                literals.push(cv);
                // Non-null placeholder ensures `serde_json::from_value` sets `after_value = Some(...)`
                // so `compile_query_spec_canonical` consumes the canonical literal cleanly.
                map.insert("afterValue".into(), serde_json::Value::Bool(true));
            }
            Ok(serde_json::Value::Object(map))
        }
        _ => js_to_strict_json(raw_env, raw_val, depth, budget),
    }
}

pub(crate) fn parse_query_spec_js(env: &Env, spec: Unknown<'_>) -> Result<CanonicalQuerySpec, Code> {
    let raw_env = env.raw();
    let raw_val = spec.raw();
    let mut budget = MAX_JS_JSON_NODES;
    let mut vtype = napi::sys::ValueType::napi_undefined;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_typeof(raw_env, raw_val, &mut vtype) };
    if st != napi::sys::Status::napi_ok || vtype != napi::sys::ValueType::napi_object {
        return Err(read_failed(raw_env, "invalid query spec: expected plain object"));
    }
    let mut is_arr = false;
    // SAFETY: `raw_env` and `raw_val` are valid handles on the current JS thread.
    let st = unsafe { napi::sys::napi_is_array(raw_env, raw_val, &mut is_arr) };
    if st != napi::sys::Status::napi_ok || is_arr || !is_plain_js_object(raw_env, raw_val)? {
        return Err(read_failed(raw_env, "invalid query spec: expected plain object"));
    }
    let keys_arr = own_keys(raw_env, raw_val)?;
    let mut literals = Vec::new();
    let mut map = serde_json::Map::new();
    let cap = budget;
    let _ = extract_bounded_array(raw_env, keys_arr, cap, "query spec keys", |env2, key_raw| {
        let key_str = strict_raw_str(env2, key_raw)?;
        let mut val_raw = std::ptr::null_mut();
        // SAFETY: `raw_val` is a JS object and `key_raw` one of its own string keys.
        let st = unsafe { napi::sys::napi_get_property(env2, raw_val, key_raw, &mut val_raw) };
        if st != napi::sys::Status::napi_ok {
            return Err(read_failed(env2, format!("failed to read property '{key_str}'")));
        }
        let mut et = napi::sys::ValueType::napi_undefined;
        // SAFETY: `val_raw` is the property N-API just returned.
        let st = unsafe { napi::sys::napi_typeof(env2, val_raw, &mut et) };
        if st != napi::sys::Status::napi_ok {
            return Err(read_failed(env2, format!("failed to inspect property '{key_str}'")));
        }
        if et == napi::sys::ValueType::napi_undefined {
            return Ok(());
        }
        if key_str == "steps" {
            let cap2 = budget;
            let steps = extract_bounded_array(env2, val_raw, cap2, "query steps", |env3, step_raw| {
                js_to_query_step_with_literals(env3, step_raw, &mut literals, 1, &mut budget)
            })?;
            map.insert(key_str, serde_json::Value::Array(steps));
        } else {
            map.insert(key_str, js_to_strict_json(env2, val_raw, 1, &mut budget)?);
        }
        Ok(())
    })?;
    let parsed = elmdb::protocol::parse_query_spec(&serde_json::Value::Object(map)).map_err(to_js)?;
    Ok(CanonicalQuerySpec { spec: parsed, literals })
}

pub(crate) fn parse_schema_js(env: &Env, schema: Unknown<'_>) -> Result<Schema, Code> {
    let mut budget = MAX_JS_JSON_NODES;
    let val = js_to_strict_json(env.raw(), schema.raw(), 0, &mut budget)?;
    elmdb::protocol::parse_schema(&val).map_err(to_js)
}
