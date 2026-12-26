//! Constraint checks over data that is already stored, for `check()`.
//!
//! Only active definitions constrain data: nothing guards an archived type, field or relation.

use super::*;
use crate::catalog::RelKindDef;

pub(super) fn kind_forbids_dangling_ref(kind: &FieldKind) -> bool {
    match kind {
        FieldKind::Ref { on_delete, .. } => matches!(on_delete, OnDeletePolicy::Restrict | OnDeletePolicy::SetNull),
        FieldKind::List(inner) => kind_forbids_dangling_ref(inner),
        _ => false,
    }
}

/// Whether the value of a field that holds a reference, or a list of them, names a destroyed entity.
pub(super) fn value_has_dangling_ref(val: &CanonicalValue) -> bool {
    match val {
        CanonicalValue::DanglingRef(_) => true,
        CanonicalValue::Array(items) => items.iter().any(value_has_dangling_ref),
        _ => false,
    }
}

/// Whether the value is, or lists, a dangling reference to `ext_id`.
pub(super) fn value_dangles_at(val: &CanonicalValue, ext_id: &str) -> bool {
    match val {
        CanonicalValue::DanglingRef(id) => id == ext_id,
        CanonicalValue::Array(items) => items.iter().any(|item| value_dangles_at(item, ext_id)),
        _ => false,
    }
}

/// The header of an entity that something else points to. `None` if it is missing or damaged, which the
/// check of the pointing or the damaged entry reports.
fn neighbor<R: KvRead>(ro: &R, dbs: &SystemDbs, key: EntityKey) -> Result<Option<RowHeader>> {
    match read_row_header(ro, dbs, key) {
        Err(error) if error.code == ErrorCode::Corrupted => Ok(None),
        header => header,
    }
}

/// Replaces every reference by the external ID of its target, which is the form a write takes.
/// `None` if a target cannot be read.
fn with_external_refs<R: KvRead>(ro: &R, dbs: &SystemDbs, val: &CanonicalValue) -> Result<Option<CanonicalValue>> {
    Ok(match val {
        CanonicalValue::EntityRef(key) => {
            neighbor(ro, dbs, EntityKey(*key))?.map(|target| CanonicalValue::String(target.ext_id))
        }
        CanonicalValue::Array(items) => items
            .iter()
            .map(|item| with_external_refs(ro, dbs, item))
            .collect::<Result<Option<Vec<_>>>>()?
            .map(CanonicalValue::Array),
        other => Some(other.clone()),
    })
}

/// Why `val` may not be stored in `field`, judged by the validator that writes and loads go through.
fn value_violation<R: KvRead>(
    ro: &R,
    dbs: &SystemDbs,
    field: &FieldDef,
    val: &CanonicalValue,
) -> Result<Option<String>> {
    if matches!(val, CanonicalValue::Null) {
        return Ok((!field.nullable).then(|| "null in a field that is not nullable".into()));
    }
    if kind_forbids_dangling_ref(&field.kind) && value_has_dangling_ref(val) {
        return Ok(Some("a reference to a destroyed entity, which onDelete does not allow".into()));
    }
    let external = if field.kind.contains_ref() { with_external_refs(ro, dbs, val)? } else { Some(val.clone()) };
    let Some(external) = external else { return Ok(None) };
    match validate_and_resolve_loaded_field(ro, dbs, &field.kind, &external, &field.name) {
        Ok(valid) if valid.identical_repr(val) => Ok(None),
        Ok(_) => Ok(Some("a value that is not stored in the form of its field type".into())),
        Err(error) => match error.code {
            ErrorCode::ValidationFailed | ErrorCode::InvalidArgument => Ok(Some(error.message)),
            // The `ext_id` entry of a target is damaged, which its own check reports.
            ErrorCode::EntityNotFound | ErrorCode::Corrupted => Ok(None),
            _ => Err(error),
        },
    }
}

/// Reports everything about `row` that its type does not allow.
pub(super) fn report_entity_violations<R: KvRead>(
    ro: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    row: &PackedRow,
    report: &mut impl FnMut(String),
) -> Result<()> {
    let Some(tdef) = schema.type_by_id(row.header.type_id) else { return Ok(()) };
    let id = &row.header.ext_id;
    for fid in row.fields.keys().filter(|fid| tdef.field_by_id(**fid).is_none()) {
        report(format!("entity '{id}' has a value for unknown field {} of type '{}'", fid.0, tdef.name));
    }
    if tdef.archived {
        return Ok(());
    }
    for field in tdef.fields().iter().filter(|field| !field.archived) {
        let violation = match row.fields.get(&field.id) {
            Some(val) => value_violation(ro, dbs, field, val)?,
            None => (!field.optional).then(|| "no value in a required field".into()),
        };
        if let Some(violation) = violation {
            report(format!("entity '{id}' field '{}.{}': {violation}", tdef.name, field.name));
        }
    }
    for name in row.extra.keys() {
        if tdef.field_by_name(name).is_some() {
            report(format!("entity '{id}' field '{}.{name}' hides an undeclared value of the same name", tdef.name));
        } else if !tdef.may_hold_extras {
            // Values stored before `additionalFields` was turned off stay readable and removable, so they are fine.
            report(format!(
                "entity '{id}' has undeclared field '{name}', but type '{}' never had additionalFields",
                tdef.name
            ));
        }
    }
    Ok(())
}

/// Whether `node` has an edge of the same kind and direction that is older than `edge`.
fn has_older_edge<R: KvRead>(ro: &R, dbs: &SystemDbs, tag: u8, node: EntityKey, edge: &PackedEdge) -> Result<bool> {
    let first = adj_key(tag, node, edge.kind, RelKey(0));
    let mut cur = ro.cursor(dbs.adj)?;
    Ok(cur.seek_ge(&first)?.is_some_and(|(key, _)| {
        key.len() == first.len() && key[..11] == first[..11] && key[11..] < edge.key.to_be_bytes()[..]
    }))
}

/// Reports everything about `edge` that its relation does not allow, except for cycles.
pub(super) fn report_edge_violations<R: KvRead>(
    ro: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    rdef: &RelKindDef,
    edge: &PackedEdge,
    report: &mut impl FnMut(String),
) -> Result<()> {
    let (Some(src), Some(dst)) = (neighbor(ro, dbs, edge.src)?, neighbor(ro, dbs, edge.dst)?) else {
        return Ok(());
    };
    let mut violation = |reason: &str| {
        report(format!("relation '{}' from '{}' to '{}': {reason}", rdef.name, src.ext_id, dst.ext_id));
    };
    if !rdef.endpoints.is_empty() && !rdef.endpoints.contains(&(src.type_id, dst.type_id)) {
        let name = |id| schema.type_by_id(id).map_or("?", |tdef| tdef.name.as_str());
        violation(&format!("'{}' to '{}' is not one of its endpoints", name(src.type_id), name(dst.type_id)));
    }
    if !edge.weight.is_finite() || (!rdef.weighted && edge.weight != 1.0) {
        violation(&format!("weight {} is not allowed", edge.weight));
    }
    let one_target = matches!(rdef.cardinality, Cardinality::ManyToOne | Cardinality::OneToOne);
    if one_target && has_older_edge(ro, dbs, TAG_ADJ_OUT, edge.src, edge)? {
        violation("the source already has another target");
    }
    let one_source = matches!(rdef.cardinality, Cardinality::OneToMany | Cardinality::OneToOne);
    if one_source && has_older_edge(ro, dbs, TAG_ADJ_IN, edge.dst, edge)? {
        violation("the target already has another source");
    }
    Ok(())
}

/// Whether a set of directed `(source, target)` edges contains a cycle.
pub(super) fn has_cycle(edges: impl IntoIterator<Item = (EntityKey, EntityKey)>) -> bool {
    let mut targets: FxHashMap<EntityKey, Vec<EntityKey>> = FxHashMap::default();
    let mut incoming: FxHashMap<EntityKey, usize> = FxHashMap::default();
    for (src, dst) in edges {
        targets.entry(src).or_default().push(dst);
        incoming.entry(src).or_insert(0);
        *incoming.entry(dst).or_insert(0) += 1;
    }
    // Remove nodes without incoming edges until none is left. Only a cycle can remain.
    let mut free: Vec<EntityKey> = incoming.iter().filter_map(|(&node, &count)| (count == 0).then_some(node)).collect();
    let mut removed = 0;
    while let Some(node) = free.pop() {
        removed += 1;
        for target in targets.get(&node).into_iter().flatten() {
            if let Some(count) = incoming.get_mut(target) {
                *count -= 1;
                if *count == 0 {
                    free.push(*target);
                }
            }
        }
    }
    removed != incoming.len()
}
