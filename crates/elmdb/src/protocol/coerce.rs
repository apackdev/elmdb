use super::*;

// ---------------------------------------------------------------------------
// Value & Plan Boundary Conversion Helpers ("Parse, don't validate")
// ---------------------------------------------------------------------------

pub fn json_to_canonical(v: &serde_json::Value) -> Result<CanonicalValue> {
    json_to_canonical_depth(v, 0)
}

pub(super) fn json_to_canonical_depth(v: &serde_json::Value, depth: usize) -> Result<CanonicalValue> {
    if depth > elmdb_wire::MAX_VALUE_DEPTH {
        return Err(ElmdbError::new(
            ErrorCode::ValidationFailed,
            format!("JSON value nesting depth exceeds maximum {}", elmdb_wire::MAX_VALUE_DEPTH),
        ));
    }
    match v {
        serde_json::Value::Null => Ok(CanonicalValue::Null),
        serde_json::Value::Bool(b) => Ok(CanonicalValue::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(CanonicalValue::Int(i))
            } else if let Some(u) = n.as_u64() {
                if let Ok(i) = i64::try_from(u) {
                    Ok(CanonicalValue::Int(i))
                } else {
                    Ok(CanonicalValue::Float(u as f64))
                }
            } else if let Some(f) = n.as_f64() {
                if !f.is_finite() {
                    return Err(ElmdbError::new(ErrorCode::InvalidArgument, "non-finite float"));
                }
                Ok(CanonicalValue::Float(if f == 0.0 { 0.0 } else { f }))
            } else {
                Err(ElmdbError::new(ErrorCode::InvalidArgument, "unsupported JSON number"))
            }
        }
        serde_json::Value::String(s) => Ok(CanonicalValue::String(s.clone())),
        serde_json::Value::Array(xs) => {
            let mut out = Vec::with_capacity(xs.len());
            for x in xs {
                out.push(json_to_canonical_depth(x, depth + 1)?);
            }
            Ok(CanonicalValue::Array(out))
        }
        serde_json::Value::Object(map) => {
            let mut out = Vec::with_capacity(map.len());
            for (k, val) in map {
                if k == "__proto__" {
                    return Err(ElmdbError::new(ErrorCode::ValidationFailed, "reserved key '__proto__'"));
                }
                out.push((k.clone(), json_to_canonical_depth(val, depth + 1)?));
            }
            CanonicalValue::object(out)
        }
    }
}

pub fn canonical_to_json(v: &CanonicalValue) -> serde_json::Value {
    match v {
        CanonicalValue::Null => serde_json::Value::Null,
        CanonicalValue::Bool(b) => serde_json::Value::Bool(*b),
        CanonicalValue::Int(i) => serde_json::Value::Number((*i).into()),
        CanonicalValue::Float(f) => {
            serde_json::Number::from_f64(*f).map_or(serde_json::Value::Null, serde_json::Value::Number)
        }
        CanonicalValue::Timestamp { ms, .. } => serde_json::Value::Number((*ms).into()),
        CanonicalValue::String(s) | CanonicalValue::DanglingRef(s) => serde_json::Value::String(s.clone()),
        CanonicalValue::EntityRef(k) => serde_json::Value::String(format!("__entity_key:{k}")),
        CanonicalValue::Bytes(b) => serde_json::Value::Array(b.iter().map(|x| serde_json::Value::from(*x)).collect()),
        CanonicalValue::Array(xs) => serde_json::Value::Array(xs.iter().map(canonical_to_json).collect()),
        CanonicalValue::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, val) in map {
                out.insert(k.clone(), canonical_to_json(val));
            }
            serde_json::Value::Object(out)
        }
    }
}

pub fn parse_edge_dir(s: &str) -> Result<EdgeDir> {
    match s {
        "out" | "Out" => Ok(EdgeDir::Out),
        "in" | "In" => Ok(EdgeDir::In),
        "both" | "Both" => Ok(EdgeDir::Both),
        other => Err(ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid edge dir '{other}'"))),
    }
}

pub(super) fn parse_order_dir(s: &str) -> Result<OrderDir> {
    match s {
        "asc" | "Asc" => Ok(OrderDir::Asc),
        "desc" | "Desc" => Ok(OrderDir::Desc),
        other => Err(ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid order dir '{other}'"))),
    }
}

pub(super) fn resolve_rel_kinds(schema: &CompiledSchema, names: &[String]) -> Result<Vec<RelKindId>> {
    let mut out = Vec::with_capacity(names.len());
    for n in names {
        let def = schema
            .relation_by_name(n)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownRelation, format!("unknown relation '{n}'")))?;
        out.push(def.id);
    }
    Ok(out)
}

/// Only traversals reset the source scope. Field IDs are local to a type,
/// so a declaration outside the source must not make a scoped name ambiguous.
#[derive(Clone, Copy)]
pub(super) enum TypeScope<'a> {
    One(elmdb_engine::TypeId),
    Selected(&'a elmdb_engine::TypeMask),
    All,
}

impl TypeScope<'_> {
    fn includes(self, id: elmdb_engine::TypeId) -> bool {
        match self {
            Self::One(t) => t == id,
            Self::Selected(types) => types.contains(id),
            Self::All => true,
        }
    }
}

/// Whether two declarations of a shared field store values that compare the same way. An enum
/// member is a string and a reference is an ID, whichever members or targets each type allows.
fn kinds_agree(a: &FieldKind, b: &FieldKind) -> bool {
    match (a, b) {
        (FieldKind::Enum(_), FieldKind::Enum(_)) | (FieldKind::Ref { .. }, FieldKind::Ref { .. }) => true,
        (FieldKind::List(a), FieldKind::List(b)) => kinds_agree(a, b),
        _ => a == b,
    }
}

fn kind_name(kind: &FieldKind) -> String {
    const MAX_NAMED_MEMBERS: usize = 12;
    match kind {
        FieldKind::String => "string".into(),
        FieldKind::Number => "number".into(),
        FieldKind::Integer => "integer".into(),
        FieldKind::Int64 => "int64".into(),
        FieldKind::Boolean => "boolean".into(),
        FieldKind::Bytes => "bytes".into(),
        FieldKind::Timestamp => "timestamp".into(),
        FieldKind::Enum(members) => match members.split_at_checked(MAX_NAMED_MEMBERS) {
            Some((named, rest)) if !rest.is_empty() => {
                format!("enum ({} and {} more)", named.join(", "), rest.len())
            }
            _ => format!("enum ({})", members.join(", ")),
        },
        FieldKind::Ref { .. } => "ref".into(),
        FieldKind::List(of) => format!("list of {}", kind_name(of)),
        FieldKind::Object => "object".into(),
        FieldKind::Any => "any".into(),
    }
}

/// Resolves a field name for every type in scope. Each type numbers its fields on its own, so a
/// shared name gets a query binding that finds the right slot per row unless all slots are equal.
pub(super) fn resolve_field_def<'a>(
    schema: &'a CompiledSchema,
    scope: TypeScope<'_>,
    field: &str,
) -> Result<(FieldId, &'a FieldKind)> {
    if let TypeScope::One(tid) = scope {
        let tdef = schema
            .type_by_id(tid)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type id {}", tid.0)))?;
        let fdef = tdef.field_by_name(field).ok_or_else(|| {
            ElmdbError::new(ErrorCode::UnknownField, format!("unknown field '{field}' on type '{}'", tdef.name))
        })?;
        return Ok((fdef.id, &fdef.kind));
    }
    let mut found: Option<(&'a elmdb_engine::TypeDef, FieldId, &'a FieldKind)> = None;
    for include_archived in [false, true] {
        for tdef in schema.types.iter().filter(|t| scope.includes(t.id) && t.archived == include_archived) {
            if let Some(fdef) = tdef.field_by_name(field) {
                match found {
                    None => found = Some((tdef, fdef.id, &fdef.kind)),
                    Some((first, _, kind)) if !kinds_agree(kind, &fdef.kind) => {
                        return Err(ElmdbError::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "field '{field}' is {} on type '{}' but {} on type '{}'; scope the query to types that agree",
                                kind_name(kind),
                                first.name,
                                kind_name(&fdef.kind),
                                tdef.name
                            ),
                        ));
                    }
                    Some(_) => {}
                }
            }
        }
        if found.is_some() && matches!(scope, TypeScope::All) {
            break;
        }
    }
    let (_, slot, kind) =
        found.ok_or_else(|| ElmdbError::new(ErrorCode::UnknownField, format!("unknown field '{field}'")))?;
    if schema
        .types
        .iter()
        .filter(|ty| scope.includes(ty.id))
        // Live declarations take precedence for literal coercion, but an
        // unscoped source can still return archived types. A shorter layout
        // may have the right name in another slot and no entry at `slot`.
        .any(|ty| match ty.field_by_id(slot) {
            Some(f) => f.archived || f.name != field,
            None => ty.field_by_name(field).is_some(),
        })
    {
        let binding = schema.query_field(field).ok_or_else(|| {
            ElmdbError::new(
                ErrorCode::InvalidArgument,
                "mixed field binding exceeds available slots; scope the query to a type",
            )
        })?;
        return Ok((binding, kind));
    }
    Ok((slot, kind))
}

/// A field that a filter compares with values, and every kind that a type in scope declares for it.
pub(super) struct FilterField<'a> {
    pub(super) id: FieldId,
    name: &'a str,
    /// The kind that values are read as.
    kind: &'a FieldKind,
    /// Kinds of other types in scope that differ from `kind`, such as an enum with other members.
    others: Vec<&'a FieldKind>,
    /// Whether a row in scope can keep the bare ID of a destroyed target.
    may_dangle: bool,
}

pub(super) fn resolve_filter_field<'a>(
    schema: &'a CompiledSchema,
    scope: TypeScope<'_>,
    name: &'a str,
) -> Result<FilterField<'a>> {
    let (id, kind) = resolve_field_def(schema, scope, name)?;
    let mut others: Vec<&FieldKind> = Vec::new();
    let mut may_dangle = false;
    for tdef in schema.types.iter().filter(|t| scope.includes(t.id)) {
        let Some(other) = tdef.field_by_name(name).map(|f| &f.kind) else { continue };
        if other != kind && !others.contains(&other) {
            others.push(other);
        }
        // Destroying a target always leaves its ID in rows of an archived type.
        may_dangle |= matches!(other, FieldKind::Ref { on_delete, .. }
            if tdef.archived || *on_delete == elmdb_engine::OnDeletePolicy::AllowDangling);
    }
    Ok(FilterField { id, name, kind, others, may_dangle })
}

impl FilterField<'_> {
    /// Reads a value that the field is compared with for equality. A value that no type in scope can
    /// store is a mistake in the query, so it fails instead of matching nothing. Null stands for an
    /// absent value of any kind.
    ///
    /// The second value is another stored form of the same ID: when a new entity takes the ID of a
    /// destroyed one, a row that referred to the old entity keeps the bare ID. Both read as that ID.
    pub(super) fn equal_to<F>(
        &self,
        json: &serde_json::Value,
        lit: &mut LiteralCursor<'_>,
        resolve_ext_id: &mut F,
    ) -> Result<(CanonicalValue, Option<CanonicalValue>)>
    where
        F: FnMut(&str) -> Result<Option<EntityKey>>,
    {
        let given = lit.next_literal(json);
        let value = self.coerce(json, lit, resolve_ext_id)?;
        if matches!(value, CanonicalValue::Null) || self.kinds().any(|kind| can_store(kind, &value)) {
            let bare = match (&value, given) {
                (CanonicalValue::EntityRef(_), Literal::Json(serde_json::Value::String(id)))
                | (CanonicalValue::EntityRef(_), Literal::Canonical(CanonicalValue::String(id)))
                    if self.may_dangle =>
                {
                    Some(CanonicalValue::DanglingRef(id.clone()))
                }
                _ => None,
            };
            return Ok((value, bare));
        }
        Err(self.unexpected(ErrorCode::InvalidArgument, given, ""))
    }

    /// Reads one end of a range. It only has to compare with stored values, so `2.5` may bound an
    /// integer and a string that is no member may bound an enum. A null bound matches nothing.
    pub(super) fn bound<F>(
        &self,
        json: &serde_json::Value,
        lit: &mut LiteralCursor<'_>,
        resolve_ext_id: &mut F,
    ) -> Result<CanonicalValue>
    where
        F: FnMut(&str) -> Result<Option<EntityKey>>,
    {
        let given = lit.next_literal(json);
        let value = self.coerce(json, lit, resolve_ext_id)?;
        if matches!(value, CanonicalValue::Null) || self.kinds().any(|kind| can_bound(kind, &value)) {
            return Ok(value);
        }
        let has_order = |v| !matches!(v, &FieldKind::Bytes | &FieldKind::List(_) | &FieldKind::Object);
        let note = if self.kinds().any(has_order) && !matches!(self.kind, FieldKind::Any) {
            ""
        } else {
            "; a range compares only strings, numbers, booleans, timestamps and refs"
        };
        Err(self.unexpected(ErrorCode::InvalidArgument, given, note))
    }

    /// Checks that `op`, a filter by a part of a text, can match what the field stores.
    pub(super) fn has_text(&self, op: &str) -> Result<FieldId> {
        let is_text = |kind: &FieldKind| matches!(kind, FieldKind::String | FieldKind::Enum(_) | FieldKind::Any);
        // Only a prefix is not looked for in the items of a list.
        let matches = |kind: &FieldKind| match kind {
            FieldKind::List(of) if op != "startsWith" => is_text(of),
            kind => is_text(kind),
        };
        if self.kinds().any(matches) {
            return Ok(self.id);
        }
        let kinds = self.kinds().map(kind_name).collect::<Vec<_>>().join(" or ");
        let message = format!("filter '{op}' on field '{}' needs text, and the field is {kinds}", self.name);
        Err(ElmdbError::new(ErrorCode::InvalidArgument, message))
    }

    fn kinds(&self) -> impl Iterator<Item = &FieldKind> {
        std::iter::once(self.kind).chain(self.others.iter().copied())
    }

    /// A malformed value, such as a timestamp out of range, keeps its own error code.
    fn coerce<F>(
        &self,
        json: &serde_json::Value,
        lit: &mut LiteralCursor<'_>,
        resolve_ext_id: &mut F,
    ) -> Result<CanonicalValue>
    where
        F: FnMut(&str) -> Result<Option<EntityKey>>,
    {
        let given = lit.next_literal(json);
        lit.coerce(json, Some(self.kind), resolve_ext_id).map_err(|e| match e.code {
            ErrorCode::ValidationFailed => self.unexpected(e.code, given, &format!("; {}", e.message)),
            _ => e,
        })
    }

    fn unexpected(&self, code: ErrorCode, given: Literal<'_>, note: &str) -> ElmdbError {
        const MAX_SHOWN: usize = 80;
        let expected = self.kinds().map(kind_name).collect::<Vec<_>>().join(" or ");
        let mut shown = match given {
            Literal::Json(v) => v.to_string(),
            Literal::Canonical(v) => canonical_to_json(v).to_string(),
        };
        if shown.len() > MAX_SHOWN {
            shown.truncate(shown.floor_char_boundary(MAX_SHOWN));
            shown.push('…');
        }
        ElmdbError::new(code, format!("filter on field '{}' expects {expected}, got {shown}{note}", self.name))
    }
}

/// Whether a field of this kind can store the value, after coercion. The engine applies the same
/// rule to writes.
fn can_store(kind: &FieldKind, value: &CanonicalValue) -> bool {
    use CanonicalValue as V;
    match (kind, value) {
        (FieldKind::Any, _)
        | (FieldKind::String, V::String(_))
        | (FieldKind::Number, V::Int(_) | V::Float(_))
        | (FieldKind::Integer | FieldKind::Int64, V::Int(_))
        | (FieldKind::Boolean, V::Bool(_))
        | (FieldKind::Bytes, V::Bytes(_))
        | (FieldKind::Timestamp, V::Timestamp { .. })
        | (FieldKind::Ref { .. }, V::EntityRef(_) | V::DanglingRef(_))
        | (FieldKind::Object, V::Object(_)) => true,
        (FieldKind::Enum(members), V::String(s)) => members.contains(s),
        (FieldKind::List(of), V::Array(items)) => items.iter().all(|item| can_store(of, item)),
        _ => false,
    }
}

/// Whether stored values of this kind have an order relative to the value, after coercion.
fn can_bound(kind: &FieldKind, value: &CanonicalValue) -> bool {
    use CanonicalValue as V;
    match value {
        V::String(_) => matches!(kind, FieldKind::String | FieldKind::Enum(_) | FieldKind::Any),
        V::Int(_) | V::Float(_) => {
            matches!(kind, FieldKind::Number | FieldKind::Integer | FieldKind::Int64 | FieldKind::Any)
        }
        V::Bool(_) => matches!(kind, FieldKind::Boolean | FieldKind::Any),
        V::Timestamp { .. } => matches!(kind, FieldKind::Timestamp | FieldKind::Any),
        V::EntityRef(_) | V::DanglingRef(_) => matches!(kind, FieldKind::Ref { .. }),
        V::Null | V::Bytes(_) | V::Array(_) | V::Object(_) => false,
    }
}

pub(super) fn resolve_field_id(schema: &CompiledSchema, scope: TypeScope<'_>, field: &str) -> Result<FieldId> {
    Ok(resolve_field_def(schema, scope, field)?.0)
}

pub(super) fn resolve_index_id(schema: &CompiledSchema, scope: TypeScope<'_>, name: &str) -> Result<IndexId> {
    let mut matches = schema.indexes.iter().filter(|i| scope.includes(i.type_id) && i.name == name);
    match (matches.next(), matches.next()) {
        (Some(index), None) => Ok(index.id),
        (None, _) => Err(ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index '{name}'"))),
        _ => Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("index '{name}' is ambiguous across types; scope the query to a single type"),
        )),
    }
}

pub(super) fn json_as_whole_i64(v: &serde_json::Value) -> Option<i64> {
    if let Some(i) = v.as_i64() {
        return Some(i);
    }
    let f = v.as_f64()?;
    if f.is_finite() && f.fract() == 0.0 && f >= (i64::MIN as f64) && f < (i64::MAX as f64) {
        Some(f as i64)
    } else {
        None
    }
}

/// Coerces a JSON filter/cursor literal according to the target field's `FieldKind`
/// so queries on `Timestamp`, `Ref`, `Bytes`, and nested `List<...>` fields match stored `CanonicalValue`s cleanly.
pub(super) fn coerce_json_for_field<F>(
    v: &serde_json::Value,
    kind: &FieldKind,
    resolve_ext_id: &mut F,
) -> Result<CanonicalValue>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    coerce_json_for_field_depth(v, kind, resolve_ext_id, 0)
}

pub(super) fn coerce_json_for_field_depth<F>(
    v: &serde_json::Value,
    kind: &FieldKind,
    resolve_ext_id: &mut F,
    depth: usize,
) -> Result<CanonicalValue>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    if depth > elmdb_wire::MAX_VALUE_DEPTH {
        return Err(ElmdbError::new(
            ErrorCode::ValidationFailed,
            format!("value nesting exceeds max depth {}", elmdb_wire::MAX_VALUE_DEPTH),
        ));
    }
    if v.is_null() {
        return Ok(CanonicalValue::Null);
    }
    match kind {
        FieldKind::Integer | FieldKind::Int64 => {
            if let Some(i) = json_as_whole_i64(v) {
                return Ok(CanonicalValue::Int(i));
            }
            json_to_canonical_depth(v, depth)
        }
        FieldKind::Timestamp => {
            if let Some(ms) = json_as_whole_i64(v) {
                validate_timestamp_ms(ms)?;
                return Ok(CanonicalValue::Timestamp { ms, ns: 0 });
            }
            if let Some(obj) = v.as_object()
                && let Some(ms) = obj.get("ms").and_then(json_as_whole_i64)
            {
                validate_timestamp_ms(ms)?;
                let ns_raw = obj.get("ns").map_or(Some(0), json_as_whole_i64).ok_or_else(|| {
                    ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ns must be a whole integer")
                })?;
                if !(0..1_000_000_000).contains(&ns_raw) {
                    return Err(ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ns must be in 0..1e9"));
                }
                return Ok(CanonicalValue::Timestamp { ms, ns: ns_raw as u32 });
            }
            json_to_canonical_depth(v, depth)
        }
        FieldKind::Ref { .. } => {
            if let Some(ext_id) = v.as_str() {
                return match resolve_ext_id(ext_id)? {
                    Some(k) => Ok(CanonicalValue::EntityRef(k.0)),
                    None => Ok(CanonicalValue::DanglingRef(ext_id.to_owned())),
                };
            }
            json_to_canonical_depth(v, depth)
        }
        FieldKind::Bytes => {
            if let Some(arr) = v.as_array() {
                let mut bytes = Vec::with_capacity(arr.len());
                for item in arr {
                    let b = json_as_whole_i64(item).and_then(|n| u8::try_from(n).ok()).ok_or_else(|| {
                        ElmdbError::new(ErrorCode::ValidationFailed, "bytes filter elements must be 0..=255")
                    })?;
                    bytes.push(b);
                }
                return Ok(CanonicalValue::Bytes(bytes));
            }
            json_to_canonical_depth(v, depth)
        }
        FieldKind::List(elem_kind) => {
            if let Some(arr) = v.as_array() {
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    out.push(coerce_json_for_field_depth(item, elem_kind, resolve_ext_id, depth + 1)?);
                }
                return Ok(CanonicalValue::Array(out));
            }
            json_to_canonical_depth(v, depth)
        }
        _ => json_to_canonical_depth(v, depth),
    }
}

/// Coerces a native `CanonicalValue` filter/cursor literal according to the target field's `FieldKind`.
/// Preserves `Timestamp`, `Bytes`, `Int`, `Float`, and nested values losslessly (including on `FieldKind::Any`),
/// while still supporting convenience coercions (`Int` -> `Timestamp` on `Timestamp` fields, `String` -> `EntityRef`
/// on `Ref` fields, `Array<u8>` -> `Bytes` on `Bytes` fields).
pub(super) fn coerce_canonical_for_field<F>(
    v: &CanonicalValue,
    kind: &FieldKind,
    resolve_ext_id: &mut F,
) -> Result<CanonicalValue>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    coerce_canonical_for_field_depth(v, kind, resolve_ext_id, 0)
}

#[inline]
fn validate_timestamp_ms(ms: i64) -> Result<()> {
    if !(elmdb_wire::MIN_TIMESTAMP_MS..=elmdb_wire::MAX_TIMESTAMP_MS).contains(&ms) {
        return Err(ElmdbError::new(
            ErrorCode::ValidationFailed,
            format!(
                "timestamp ms {ms} outside ECMA Date range [{}..={}]",
                elmdb_wire::MIN_TIMESTAMP_MS,
                elmdb_wire::MAX_TIMESTAMP_MS
            ),
        ));
    }
    Ok(())
}

#[inline]
pub(super) fn exact_f64_to_i64(f: f64) -> Option<i64> {
    (f.is_finite() && f.fract() == 0.0 && f >= (i64::MIN as f64) && f < (i64::MAX as f64)).then_some(f as i64)
}

pub(super) fn coerce_canonical_for_field_depth<F>(
    v: &CanonicalValue,
    kind: &FieldKind,
    resolve_ext_id: &mut F,
    depth: usize,
) -> Result<CanonicalValue>
where
    F: FnMut(&str) -> Result<Option<EntityKey>>,
{
    if depth > elmdb_wire::MAX_VALUE_DEPTH {
        return Err(ElmdbError::new(
            ErrorCode::ValidationFailed,
            format!("value nesting exceeds max depth {}", elmdb_wire::MAX_VALUE_DEPTH),
        ));
    }
    if matches!(v, CanonicalValue::Null) {
        return Ok(CanonicalValue::Null);
    }
    match kind {
        FieldKind::Integer | FieldKind::Int64 => match v {
            CanonicalValue::Int(i) => Ok(CanonicalValue::Int(*i)),
            CanonicalValue::Float(f) => Ok(exact_f64_to_i64(*f).map_or_else(|| v.clone(), CanonicalValue::Int)),
            other => Ok(other.clone()),
        },
        FieldKind::Timestamp => match v {
            CanonicalValue::Timestamp { ms, ns } => {
                validate_timestamp_ms(*ms)?;
                if *ns >= 1_000_000_000 {
                    return Err(ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ns must be in 0..1e9"));
                }
                Ok(CanonicalValue::Timestamp { ms: *ms, ns: *ns })
            }
            CanonicalValue::Int(ms) => {
                validate_timestamp_ms(*ms)?;
                Ok(CanonicalValue::Timestamp { ms: *ms, ns: 0 })
            }
            CanonicalValue::Float(f) => match exact_f64_to_i64(*f) {
                Some(ms) => {
                    validate_timestamp_ms(ms)?;
                    Ok(CanonicalValue::Timestamp { ms, ns: 0 })
                }
                None => Ok(v.clone()),
            },
            CanonicalValue::Object(entries) => {
                let ms_opt = match entries.iter().find_map(|(k, val)| (k == "ms").then_some(val)) {
                    Some(CanonicalValue::Int(ms)) => Some(*ms),
                    Some(CanonicalValue::Float(f)) => exact_f64_to_i64(*f),
                    _ => None,
                };
                if let Some(ms) = ms_opt {
                    validate_timestamp_ms(ms)?;
                    let ns_raw = match entries.iter().find_map(|(k, val)| (k == "ns").then_some(val)) {
                        None => 0i64,
                        Some(CanonicalValue::Int(n)) => *n,
                        Some(CanonicalValue::Float(f)) => exact_f64_to_i64(*f).ok_or_else(|| {
                            ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ns must be a whole integer")
                        })?,
                        Some(_) => {
                            return Err(ElmdbError::new(
                                ErrorCode::ValidationFailed,
                                "timestamp ns must be a whole integer",
                            ));
                        }
                    };
                    if !(0..1_000_000_000).contains(&ns_raw) {
                        return Err(ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ns must be in 0..1e9"));
                    }
                    return Ok(CanonicalValue::Timestamp { ms, ns: ns_raw as u32 });
                }
                Ok(v.clone())
            }
            other => Ok(other.clone()),
        },
        FieldKind::Ref { .. } => match v {
            CanonicalValue::String(ext_id) => match resolve_ext_id(ext_id)? {
                Some(k) => Ok(CanonicalValue::EntityRef(k.0)),
                None => Ok(CanonicalValue::DanglingRef(ext_id.clone())),
            },
            other => Ok(other.clone()),
        },
        FieldKind::Bytes => match v {
            CanonicalValue::Bytes(b) => Ok(CanonicalValue::Bytes(b.clone())),
            CanonicalValue::Array(arr) => {
                let mut bytes = Vec::with_capacity(arr.len());
                for item in arr {
                    let b = match item {
                        CanonicalValue::Int(n) => u8::try_from(*n).ok(),
                        _ => None,
                    }
                    .ok_or_else(|| {
                        ElmdbError::new(ErrorCode::ValidationFailed, "bytes filter elements must be 0..=255")
                    })?;
                    bytes.push(b);
                }
                Ok(CanonicalValue::Bytes(bytes))
            }
            other => Ok(other.clone()),
        },
        FieldKind::List(elem_kind) => match v {
            CanonicalValue::Array(arr) => {
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    out.push(coerce_canonical_for_field_depth(item, elem_kind, resolve_ext_id, depth + 1)?);
                }
                Ok(CanonicalValue::Array(out))
            }
            other => Ok(other.clone()),
        },
        _ => Ok(v.clone()),
    }
}

/// A query value as the caller gave it.
#[derive(Clone, Copy)]
pub(super) enum Literal<'a> {
    Json(&'a serde_json::Value),
    Canonical(&'a CanonicalValue),
}

pub(super) struct LiteralCursor<'a> {
    literals: &'a [CanonicalValue],
    pos: usize,
}

impl<'a> LiteralCursor<'a> {
    pub(super) fn new(literals: &'a [CanonicalValue]) -> Self {
        Self { literals, pos: 0 }
    }

    pub(super) fn consumed(&self) -> &[CanonicalValue] {
        &self.literals[..self.pos]
    }

    /// The value that the next call to `coerce` reads.
    fn next_literal<'v>(&self, json: &'v serde_json::Value) -> Literal<'v>
    where
        'a: 'v,
    {
        self.literals.get(self.pos).map_or(Literal::Json(json), Literal::Canonical)
    }

    pub(super) fn coerce<F>(
        &mut self,
        json_val: &serde_json::Value,
        kind: Option<&FieldKind>,
        resolve_ext_id: &mut F,
    ) -> Result<CanonicalValue>
    where
        F: FnMut(&str) -> Result<Option<EntityKey>>,
    {
        if !self.literals.is_empty() {
            let val = self
                .literals
                .get(self.pos)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Internal, "canonical query literal count mismatch"))?;
            self.pos += 1;
            return match kind {
                Some(k) => coerce_canonical_for_field(val, k, resolve_ext_id),
                None => Ok(val.clone()),
            };
        }
        match kind {
            Some(k) => coerce_json_for_field(json_val, k, resolve_ext_id),
            None => json_to_canonical(json_val),
        }
    }

    pub(super) fn skip_one(&mut self) -> Result<()> {
        if !self.literals.is_empty() {
            if self.pos >= self.literals.len() {
                return Err(ElmdbError::new(ErrorCode::Internal, "canonical query literal count mismatch"));
            }
            self.pos += 1;
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<()> {
        if !self.literals.is_empty() && self.pos != self.literals.len() {
            return Err(ElmdbError::new(ErrorCode::Internal, "unconsumed canonical query literals"));
        }
        Ok(())
    }
}
