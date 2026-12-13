use super::*;

/// Converts an internal integer-ID `QueryResult` directly into an external string-ID `QueryAnswer`
/// in a single pass (moving `String`s and resolving `EntityRef`s without allocating an intermediate
/// `CanonicalQueryAnswer`), using a per-response `EntityKey -> ext_id` cache so repeated lookups
/// do 1 LMDB read instead of N.
pub fn materialize_query_answer<F>(
    schema: &CompiledSchema,
    plan: &LogicalPlan,
    result: QueryResult,
    explain: Option<&ExplainPlan>,
    next_cursor: Option<&Cursor>,
    mut resolve_key: F,
) -> Result<QueryAnswer>
where
    F: FnMut(EntityKey) -> Result<Option<String>>,
{
    let mut key_cache: rustc_hash::FxHashMap<EntityKey, String> = rustc_hash::FxHashMap::default();
    let mut lookup = |k: EntityKey| -> Result<String> {
        if let Some(s) = key_cache.get(&k) {
            return Ok(s.clone());
        }
        let ext = resolve_key(k)?.unwrap_or_else(|| format!("__deleted:{}", k.0));
        key_cache.insert(k, ext.clone());
        Ok(ext)
    };

    let body = match result {
        QueryResult::Ids(keys) => {
            let mut ids = Vec::with_capacity(keys.len());
            for k in keys {
                ids.push(lookup(k)?);
            }
            QueryAnswerBody::Ids { ids }
        }
        QueryResult::Rows(rows) => {
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(materialize_projected_json_row(schema, r, &mut lookup)?);
            }
            QueryAnswerBody::Rows { rows: out }
        }
        QueryResult::Hits(hs) => {
            let mut hits = Vec::with_capacity(hs.len());
            for h in hs {
                let row =
                    h.row.map(|r| materialize_projected_json_row(schema, r, &mut lookup).map(Box::new)).transpose()?;
                hits.push(Hit { id: lookup(h.key)?, score: h.score, row, highlights: h.highlights.map(Box::new) });
            }
            QueryAnswerBody::Hits { hits }
        }
        QueryResult::Count(count) => QueryAnswerBody::Count { count },
        QueryResult::Exists(exists) => QueryAnswerBody::Exists { exists },
        QueryResult::Sum(sum) => QueryAnswerBody::Sum { sum },
        QueryResult::MinMax { min, max } => QueryAnswerBody::MinMax {
            min: min.map(|v| canonical_into_json_resolved(v, &mut lookup)).transpose()?,
            max: max.map(|v| canonical_into_json_resolved(v, &mut lookup)).transpose()?,
        },
        QueryResult::GroupCounts(gc) => {
            let mut groups = Vec::with_capacity(gc.len());
            for (v, c) in gc {
                groups.push((canonical_into_json_resolved(v, &mut lookup)?, c));
            }
            QueryAnswerBody::GroupCounts { groups }
        }
        QueryResult::Groups(gs) => {
            let mut groups = Vec::with_capacity(gs.len());
            for (v, ks) in gs {
                let mut ids = Vec::with_capacity(ks.len());
                for k in ks {
                    ids.push(lookup(k)?);
                }
                groups.push((canonical_into_json_resolved(v, &mut lookup)?, ids));
            }
            QueryAnswerBody::Groups { groups }
        }
        QueryResult::Degrees(ds) => {
            let mut degrees = Vec::with_capacity(ds.len());
            for (k, d) in ds {
                degrees.push((lookup(k)?, d));
            }
            QueryAnswerBody::Degrees { degrees }
        }
        QueryResult::GraphGroups(gs) => {
            let mut groups = Vec::with_capacity(gs.len());
            for g in gs {
                let mut ids = Vec::with_capacity(g.len());
                for k in g {
                    ids.push(lookup(k)?);
                }
                groups.push(ids);
            }
            QueryAnswerBody::GraphGroups { groups }
        }
        QueryResult::GraphTopo(t) => {
            let mut order = Vec::with_capacity(t.order.len());
            for k in t.order {
                order.push(lookup(k)?);
            }
            QueryAnswerBody::GraphTopo { order, cycles: t.cycles }
        }
        QueryResult::GraphPpr(p) => {
            let mut scores = Vec::with_capacity(p.scores.len());
            for (k, score) in p.scores {
                scores.push(Hit { id: lookup(k)?, score, row: None, highlights: None });
            }
            QueryAnswerBody::GraphPpr { scores, converged: p.converged, iterations: p.iterations }
        }
    };

    let explain_json = explain
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;

    let next_cursor = encode_plan_next_cursor(schema, &plan.root, next_cursor);
    Ok(QueryAnswer { body, explain: explain_json, next_cursor })
}

/// Lossless canonical materializer: resolves `EntityRef`s while keeping `Timestamp`, `Bytes`,
/// and exact 64-bit integers as native `CanonicalValue`s without JSON expansion.
pub fn materialize_query_answer_canonical<F>(
    schema: &CompiledSchema,
    plan: &LogicalPlan,
    result: QueryResult,
    explain: Option<&ExplainPlan>,
    next_cursor: Option<&Cursor>,
    mut resolve_key: F,
) -> Result<CanonicalQueryAnswer>
where
    F: FnMut(EntityKey) -> Result<Option<String>>,
{
    let mut key_cache: rustc_hash::FxHashMap<EntityKey, String> = rustc_hash::FxHashMap::default();
    let mut lookup = |k: EntityKey| -> Result<String> {
        if let Some(s) = key_cache.get(&k) {
            return Ok(s.clone());
        }
        let ext = resolve_key(k)?.unwrap_or_else(|| format!("__deleted:{}", k.0));
        key_cache.insert(k, ext.clone());
        Ok(ext)
    };

    let body = match result {
        QueryResult::Ids(keys) => {
            let mut ids = Vec::with_capacity(keys.len());
            for k in keys {
                ids.push(lookup(k)?);
            }
            CanonicalQueryAnswerBody::Ids { ids }
        }
        QueryResult::Rows(rows) => {
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(materialize_projected_canonical_row(schema, r, &mut lookup)?);
            }
            CanonicalQueryAnswerBody::Rows { rows: out }
        }
        QueryResult::Hits(hs) => {
            let mut hits = Vec::with_capacity(hs.len());
            for h in hs {
                let row = h
                    .row
                    .map(|r| materialize_projected_canonical_row(schema, r, &mut lookup).map(Box::new))
                    .transpose()?;
                hits.push(CanonicalHit {
                    id: lookup(h.key)?,
                    score: h.score,
                    row,
                    highlights: h.highlights.map(Box::new),
                });
            }
            CanonicalQueryAnswerBody::Hits { hits }
        }
        QueryResult::Count(count) => CanonicalQueryAnswerBody::Count { count },
        QueryResult::Exists(exists) => CanonicalQueryAnswerBody::Exists { exists },
        QueryResult::Sum(sum) => CanonicalQueryAnswerBody::Sum { sum },
        QueryResult::MinMax { mut min, mut max } => {
            if let Some(v) = &mut min {
                resolve_canonical_refs_in_place(v, &mut lookup)?;
            }
            if let Some(v) = &mut max {
                resolve_canonical_refs_in_place(v, &mut lookup)?;
            }
            CanonicalQueryAnswerBody::MinMax { min, max }
        }
        QueryResult::GroupCounts(gc) => {
            let mut groups = Vec::with_capacity(gc.len());
            for (mut v, c) in gc {
                resolve_canonical_refs_in_place(&mut v, &mut lookup)?;
                groups.push((v, c));
            }
            CanonicalQueryAnswerBody::GroupCounts { groups }
        }
        QueryResult::Groups(gs) => {
            let mut groups = Vec::with_capacity(gs.len());
            for (mut v, ks) in gs {
                let mut ids = Vec::with_capacity(ks.len());
                for k in ks {
                    ids.push(lookup(k)?);
                }
                resolve_canonical_refs_in_place(&mut v, &mut lookup)?;
                groups.push((v, ids));
            }
            CanonicalQueryAnswerBody::Groups { groups }
        }
        QueryResult::Degrees(ds) => {
            let mut degrees = Vec::with_capacity(ds.len());
            for (k, d) in ds {
                degrees.push((lookup(k)?, d));
            }
            CanonicalQueryAnswerBody::Degrees { degrees }
        }
        QueryResult::GraphGroups(gs) => {
            let mut groups = Vec::with_capacity(gs.len());
            for g in gs {
                let mut ids = Vec::with_capacity(g.len());
                for k in g {
                    ids.push(lookup(k)?);
                }
                groups.push(ids);
            }
            CanonicalQueryAnswerBody::GraphGroups { groups }
        }
        QueryResult::GraphTopo(t) => {
            let mut order = Vec::with_capacity(t.order.len());
            for k in t.order {
                order.push(lookup(k)?);
            }
            CanonicalQueryAnswerBody::GraphTopo { order, cycles: t.cycles }
        }
        QueryResult::GraphPpr(p) => {
            let mut scores = Vec::with_capacity(p.scores.len());
            for (k, score) in p.scores {
                scores.push(CanonicalHit { id: lookup(k)?, score, row: None, highlights: None });
            }
            CanonicalQueryAnswerBody::GraphPpr { scores, converged: p.converged, iterations: p.iterations }
        }
    };

    let explain_json = explain
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;

    let next_cursor = encode_plan_next_cursor(schema, &plan.root, next_cursor);
    Ok(CanonicalQueryAnswer { body, explain: explain_json, next_cursor })
}

pub(super) fn materialize_projected_canonical_row<F>(
    schema: &CompiledSchema,
    r: elmdb_query::ProjectedRow,
    lookup: &mut F,
) -> Result<CanonicalRow>
where
    F: FnMut(EntityKey) -> Result<String>,
{
    let tdef = schema.type_by_id(r.type_id);
    let type_name = tdef.map(|t| t.name.clone()).unwrap_or_default();
    let mut fields = BTreeMap::new();
    if let Some(td) = tdef {
        elmdb_engine::visit_resolved_row_fields_owned(td, r.fields, r.extra, |fname, mut val| {
            resolve_canonical_refs_in_place(&mut val, lookup)?;
            fields.insert(fname, val);
            Ok::<(), ElmdbError>(())
        })?;
    } else {
        for (fid, mut val) in r.fields {
            resolve_canonical_refs_in_place(&mut val, lookup)?;
            fields.insert(format!("f{}", fid.0), val);
        }
        for (k, mut val) in r.extra {
            resolve_canonical_refs_in_place(&mut val, lookup)?;
            fields.insert(k, val);
        }
    }
    Ok(CanonicalRow { id: r.id, type_name, trashed: r.trashed, fields })
}

pub(super) fn materialize_projected_json_row<F>(
    schema: &CompiledSchema,
    r: elmdb_query::ProjectedRow,
    lookup: &mut F,
) -> Result<Row>
where
    F: FnMut(EntityKey) -> Result<String>,
{
    let tdef = schema.type_by_id(r.type_id);
    let type_name = tdef.map(|t| t.name.clone()).unwrap_or_default();
    let mut fields = BTreeMap::new();
    if let Some(td) = tdef {
        elmdb_engine::visit_resolved_row_fields_owned(td, r.fields, r.extra, |fname, val| {
            fields.insert(fname, canonical_into_json_resolved(val, lookup)?);
            Ok::<(), ElmdbError>(())
        })?;
    } else {
        for (fid, val) in r.fields {
            fields.insert(format!("f{}", fid.0), canonical_into_json_resolved(val, lookup)?);
        }
        for (k, val) in r.extra {
            fields.insert(k, canonical_into_json_resolved(val, lookup)?);
        }
    }
    Ok(Row { id: r.id, type_name, trashed: r.trashed, fields })
}

pub(super) fn resolve_canonical_refs_in_place<F>(v: &mut CanonicalValue, lookup: &mut F) -> Result<()>
where
    F: FnMut(EntityKey) -> Result<String>,
{
    match v {
        CanonicalValue::EntityRef(k) => {
            *v = CanonicalValue::String(lookup(EntityKey(*k))?);
        }
        CanonicalValue::DanglingRef(s) => {
            *v = CanonicalValue::String(std::mem::take(s));
        }
        CanonicalValue::Array(xs) => {
            for x in xs {
                resolve_canonical_refs_in_place(x, lookup)?;
            }
        }
        CanonicalValue::Object(entries) => {
            for (_, val) in entries {
                resolve_canonical_refs_in_place(val, lookup)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn canonical_into_json_resolved<F>(v: CanonicalValue, lookup: &mut F) -> Result<serde_json::Value>
where
    F: FnMut(EntityKey) -> Result<String>,
{
    Ok(match v {
        CanonicalValue::Null => serde_json::Value::Null,
        CanonicalValue::Bool(b) => serde_json::Value::Bool(b),
        CanonicalValue::Int(i) => serde_json::Value::Number(i.into()),
        CanonicalValue::Float(f) => {
            serde_json::Number::from_f64(f).map_or(serde_json::Value::Null, serde_json::Value::Number)
        }
        CanonicalValue::Timestamp { ms, .. } => serde_json::Value::Number(ms.into()),
        CanonicalValue::String(s) | CanonicalValue::DanglingRef(s) => serde_json::Value::String(s),
        CanonicalValue::EntityRef(k) => serde_json::Value::String(lookup(EntityKey(k))?),
        CanonicalValue::Bytes(b) => serde_json::Value::Array(b.into_iter().map(serde_json::Value::from).collect()),
        CanonicalValue::Array(xs) => {
            let mut out = Vec::with_capacity(xs.len());
            for x in xs {
                out.push(canonical_into_json_resolved(x, lookup)?);
            }
            serde_json::Value::Array(out)
        }
        CanonicalValue::Object(entries) => {
            let mut out = serde_json::Map::with_capacity(entries.len());
            for (k, val) in entries {
                out.insert(k, canonical_into_json_resolved(val, lookup)?);
            }
            serde_json::Value::Object(out)
        }
    })
}

pub(super) fn resolve_canonical_refs<F>(v: &CanonicalValue, lookup: &mut F) -> Result<CanonicalValue>
where
    F: FnMut(EntityKey) -> Result<String>,
{
    let mut owned = v.clone();
    resolve_canonical_refs_in_place(&mut owned, lookup)?;
    Ok(owned)
}

/// Builds a representative compiled schema covering every `FieldKind`, relation, and index kind
/// for protocol/coercion fuzzing and testing.
#[doc(hidden)]
pub fn fuzz_representative_schema() -> CompiledSchema {
    let proto: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Target": {
                "fields": { "label": { "type": "string" } },
                "indexes": {}
            },
            "Item": {
                "fields": {
                    "s": { "type": "string" },
                    "i": { "type": "integer" },
                    "i64": { "type": "int64" },
                    "f": { "type": "number" },
                    "b": { "type": "boolean" },
                    "ts": { "type": "timestamp" },
                    "bin": { "type": "bytes" },
                    "en": { "type": "enum", "values": ["a", "b", "c"] },
                    "rf": { "type": "ref", "to": ["Target"] },
                    "lst": { "type": "list", "of": { "type": "integer" } },
                    "obj": { "type": "object", "fields": { "k": { "type": "string" } } },
                    "any": { "type": "any" }
                },
                "indexes": {
                    "by_s": { "kind": "value", "fields": ["s"] },
                    "ord_s": { "kind": "order", "field": "s", "locale": "en" },
                    "trig_s": { "kind": "trigram", "fields": ["s"] },
                    "txt_s": { "kind": "text", "fields": [["s", 1]] },
                    "vec_s": { "kind": "vector", "fields": ["s"], "dims": 4, "quantization": "sq8" },
                    "rk": { "kind": "rank", "relations": ["links"], "weighted": true }
                }
            }
        },
        "relations": {
            "links": {
                "cardinality": "manyToMany",
                "weighted": true,
                "endpoints": [
                    { "source": "Item", "target": "Item" },
                    { "source": "Item", "target": "Target" }
                ]
            }
        }
    }))
    .expect("representative fuzz schema JSON must be valid");
    let raw: RawSchema = (&proto).into();
    CompiledSchema::compile(&raw, None).expect("representative fuzz schema must compile").0
}

/// Exercises JSON-to-canonical conversion, direct field coercion across every `FieldKind` of `schema`,
/// schema compilation (`RawSchema` and protocol `Schema`), and `compile_query_spec` against `schema`.
///
/// Returns `(coercion_attempts, compiled_query_ok)` for reachability verification in tests.
#[doc(hidden)]
pub fn fuzz_protocol_coerce_input(schema: &CompiledSchema, data: &[u8]) -> (usize, bool) {
    let mut coercions = 0usize;
    if let Ok(json_val) = serde_json::from_slice::<serde_json::Value>(data) {
        let _ = json_to_canonical(&json_val);
        let mut resolve_stub = |_ext: &str| Ok(Some(EntityKey(1)));
        for tdef in &schema.types {
            for fdef in tdef.fields() {
                let _ = coerce_json_for_field(&json_val, &fdef.kind, &mut resolve_stub);
                coercions += 1;
            }
        }
    }
    if let Ok(raw) = serde_json::from_slice::<RawSchema>(data) {
        let _ = CompiledSchema::compile(&raw, None);
    }
    if let Ok(proto_schema) = serde_json::from_slice::<Schema>(data) {
        let raw: RawSchema = (&proto_schema).into();
        let _ = CompiledSchema::compile(&raw, None);
    }
    let query_ok = serde_json::from_slice::<QuerySpec>(data)
        .ok()
        .is_some_and(|spec| compile_query_spec(schema, &spec, |_ext| Ok(Some(EntityKey(1)))).is_ok());
    (coercions, query_ok)
}

/// Exercises opaque pagination cursor decoding across all `OrderSpec` variants without panicking.
#[doc(hidden)]
pub fn fuzz_decode_opaque_cursor(data: &[u8]) -> bool {
    let Ok(token) = std::str::from_utf8(data) else {
        return false;
    };
    let hash = [0xA5u8; 16];
    let orders = [
        OrderSpec::EntityKey(OrderDir::Asc),
        OrderSpec::Score(OrderDir::Desc),
        OrderSpec::Field { field: elmdb_engine::FieldId(0), dir: OrderDir::Asc, locale: None },
    ];
    let mut any_ok = false;
    for order in &orders {
        if decode_opaque_cursor(token, &hash, order).is_ok() {
            any_ok = true;
        }
    }
    any_ok
}
