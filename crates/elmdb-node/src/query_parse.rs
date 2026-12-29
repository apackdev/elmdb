use crate::*;

use crate::codec::*;
use crate::hooks::read_failed;
use crate::js_tree::*;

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
    read_tree(&mut FilterReader { raw_env, literals, budget }, raw_val, depth)
}

struct FilterReader<'a> {
    raw_env: napi::sys::napi_env,
    literals: &'a mut Vec<CanonicalValue>,
    budget: &'a mut usize,
}

/// A filter made of others
struct FilterBranch {
    raw: napi::sys::napi_value,
    map: serde_json::Map<String, serde_json::Value>,
    parts: FilterParts,
}

enum FilterParts {
    /// The `filters` of an `and` or `or`
    Many(Elements<'static>, Vec<serde_json::Value>),
    /// The `filter` of a `not`, until it is read
    One(Option<napi::sys::napi_value>),
}

impl TreeReader for FilterReader<'_> {
    type Value = serde_json::Value;
    type Branch = FilterBranch;

    fn read(&mut self, raw: napi::sys::napi_value, depth: usize) -> Result<Read<Self>, Code> {
        let raw_env = self.raw_env;
        if depth > MAX_JS_JSON_DEPTH {
            return Err(bad_arg(format!("JSON nesting exceeds max depth {MAX_JS_JSON_DEPTH}")));
        }
        spend_node(self.budget, JSON_PAYLOAD)?;
        let mut vtype = napi::sys::ValueType::napi_undefined;
        // SAFETY: `raw_env` and `raw` are valid handles on the current JS thread.
        let st = unsafe { napi::sys::napi_typeof(raw_env, raw, &mut vtype) };
        if st != napi::sys::Status::napi_ok || vtype != napi::sys::ValueType::napi_object {
            return Err(read_failed(raw_env, "invalid query filter: expected plain object"));
        }
        let mut is_arr = false;
        // SAFETY: `raw_env` and `raw` are valid handles on the current JS thread.
        let st = unsafe { napi::sys::napi_is_array(raw_env, raw, &mut is_arr) };
        if st != napi::sys::Status::napi_ok || is_arr || !is_plain_js_object(raw_env, raw)? {
            return Err(read_failed(raw_env, "invalid query filter: expected plain object"));
        }

        let op_raw =
            get_own_prop_raw(raw_env, raw, "op")?.ok_or_else(|| bad_arg("invalid query filter: missing 'op'"))?;
        let op = strict_raw_str(raw_env, op_raw)?;
        let mut map = serde_json::Map::new();
        match op.as_str() {
            "and" | "or" => {
                if let Some(filters) = get_own_prop_raw(raw_env, raw, "filters")? {
                    let filters = Elements::of(raw_env, filters, *self.budget, "compound filters")?;
                    let parts = FilterParts::Many(filters, Vec::new());
                    map.insert("op".into(), op.into());
                    return Ok(Read::Branch(FilterBranch { raw, map, parts }));
                }
            }
            "not" => {
                if let Some(filter) = get_own_prop_raw(raw_env, raw, "filter")? {
                    map.insert("op".into(), op.into());
                    return Ok(Read::Branch(FilterBranch { raw, map, parts: FilterParts::One(Some(filter)) }));
                }
            }
            "eq" | "ne" | "in" | "range" => self.read_comparison(raw, &op, depth, &mut map)?,
            _ => return js_to_strict_json(raw_env, raw, depth, self.budget).map(Read::Whole),
        }
        map.insert("op".into(), op.into());
        add_unread_keys(raw_env, raw, &mut map)?;
        Ok(Read::Whole(serde_json::Value::Object(map)))
    }

    fn next_part(&mut self, branch: &mut FilterBranch) -> Result<Option<napi::sys::napi_value>, Code> {
        match &mut branch.parts {
            FilterParts::Many(filters, _) => filters.next(),
            FilterParts::One(filter) => Ok(filter.take()),
        }
    }

    fn add_part(&mut self, branch: &mut FilterBranch, part: serde_json::Value) {
        match &mut branch.parts {
            FilterParts::Many(_, parts) => parts.push(part),
            FilterParts::One(_) => {
                branch.map.insert("filter".into(), part);
            }
        }
    }

    fn finish(&mut self, FilterBranch { raw, mut map, parts }: FilterBranch) -> Result<serde_json::Value, Code> {
        if let FilterParts::Many(_, parts) = parts {
            map.insert("filters".into(), serde_json::Value::Array(parts));
        }
        add_unread_keys(self.raw_env, raw, &mut map)?;
        Ok(serde_json::Value::Object(map))
    }
}

impl FilterReader<'_> {
    /// Reads the field of an `eq`, `ne`, `in` or `range` into `map`, and what it is compared with into `literals`.
    fn read_comparison(
        &mut self,
        raw: napi::sys::napi_value,
        op: &str,
        depth: usize,
        map: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), Code> {
        let raw_env = self.raw_env;
        if let Some(field) = get_own_prop_raw(raw_env, raw, "field")? {
            map.insert("field".into(), js_to_strict_json(raw_env, field, depth + 1, self.budget)?);
        }
        match op {
            "in" => {
                if let Some(values) = get_own_prop_raw(raw_env, raw, "values")? {
                    let mut values = Elements::of(raw_env, values, *self.budget, "in filter values")?;
                    let mut placeholders = Vec::with_capacity(values.capacity());
                    while let Some(value) = values.next()? {
                        self.literals.push(js_to_canonical_value(raw_env, value, 0, self.budget)?);
                        placeholders.push(serde_json::Value::Null);
                    }
                    map.insert("values".into(), serde_json::Value::Array(placeholders));
                }
            }
            // `low` comes before `high`, as in `compile_filter`, which takes the literals in this order.
            "range" => {
                for bound in ["low", "high"] {
                    if let Some(pair) = get_own_prop_raw(raw_env, raw, bound)? {
                        map.insert(bound.into(), self.read_bound(pair, bound, depth)?);
                    }
                }
            }
            _ => {
                if let Some(value) = get_own_prop_raw(raw_env, raw, "value")? {
                    self.literals.push(js_to_canonical_value(raw_env, value, 0, self.budget)?);
                    map.insert("value".into(), serde_json::Value::Null);
                }
            }
        }
        Ok(())
    }

    /// Reads one end of a range: `null`, or `[value, inclusive]`.
    fn read_bound(
        &mut self,
        pair: napi::sys::napi_value,
        bound: &str,
        depth: usize,
    ) -> Result<serde_json::Value, Code> {
        let raw_env = self.raw_env;
        let mut vtype = napi::sys::ValueType::napi_undefined;
        // SAFETY: `pair` is a property that N-API just returned.
        let st = unsafe { napi::sys::napi_typeof(raw_env, pair, &mut vtype) };
        if st != napi::sys::Status::napi_ok {
            return Err(read_failed(raw_env, format!("invalid range '{bound}'")));
        }
        if vtype == napi::sys::ValueType::napi_null {
            return Ok(serde_json::Value::Null);
        }
        let not_a_pair = || bad_arg(format!("range '{bound}' must be a [value, inclusive] tuple"));
        let mut pair = Elements::of(raw_env, pair, 2, bound)?;
        let value = pair.next()?.ok_or_else(not_a_pair)?;
        self.literals.push(js_to_canonical_value(raw_env, value, 0, self.budget)?);
        let inclusive = pair.next()?.ok_or_else(not_a_pair)?;
        let inclusive = js_to_strict_json(raw_env, inclusive, depth + 1, self.budget)?;
        Ok(serde_json::Value::Array(vec![serde_json::Value::Null, inclusive]))
    }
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
            let mut map = serde_json::Map::new();
            let mut after_value: Option<CanonicalValue> = None;
            let mut properties = Properties::of(raw_env, raw_val, *budget, "orderSlice keys")?;
            while properties.advance()? {
                match properties.value()? {
                    None => spend_node(budget, JSON_PAYLOAD)?,
                    Some(value) if properties.name == "afterValue" => {
                        after_value = Some(js_to_canonical_value(raw_env, value, 0, budget)?);
                    }
                    Some(value) => {
                        let value = js_to_strict_json(raw_env, value, depth + 1, budget)?;
                        map.insert(std::mem::take(&mut properties.name), value);
                    }
                }
            }
            if let Some(cv) = after_value {
                // The literal is what `compile_query_spec_canonical` reads. It needs to know here only whether that is null.
                let given =
                    if cv == CanonicalValue::Null { serde_json::Value::Null } else { serde_json::Value::Bool(true) };
                literals.push(cv);
                map.insert("afterValue".into(), given);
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
    let mut literals = Vec::new();
    let mut map = serde_json::Map::new();
    let mut properties = Properties::of(raw_env, raw_val, budget, "query spec keys")?;
    while properties.advance()? {
        let Some(value) = properties.value()? else { continue };
        let value = if properties.name == "steps" {
            let cap = budget;
            let steps = extract_bounded_array(raw_env, value, cap, "query steps", |raw_env, step| {
                js_to_query_step_with_literals(raw_env, step, &mut literals, 1, &mut budget)
            })?;
            serde_json::Value::Array(steps)
        } else {
            js_to_strict_json(raw_env, value, 1, &mut budget)?
        };
        map.insert(std::mem::take(&mut properties.name), value);
    }
    let parsed = elmdb::protocol::parse_query_spec(&serde_json::Value::Object(map)).map_err(to_js)?;
    Ok(CanonicalQuerySpec { spec: parsed, literals })
}

pub(crate) fn parse_schema_js(env: &Env, schema: Unknown<'_>) -> Result<Schema, Code> {
    let mut budget = MAX_JS_JSON_NODES;
    let val = js_to_strict_json(env.raw(), schema.raw(), 0, &mut budget)?;
    elmdb::protocol::parse_schema(&val).map_err(to_js)
}
