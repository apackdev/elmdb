use super::*;
use crate::row::decode_row_header_ref;

/// Fields that own a name which was open to undeclared values under `prev`: new fields, fields that
/// return from the archive and renamed fields.
fn newly_named_fields<'a>(prev: &TypeDef, next: &'a TypeDef) -> Vec<&'a FieldDef> {
    next.fields().iter().filter(|field| !field.archived && prev.field_by_name(&field.name).is_none()).collect()
}

/// Moves undeclared values into the declared field that takes over their name.
///
/// A declared field hides an undeclared value of the same name, so a value left behind would vanish
/// from reads and from every index. The move is no edit by the caller: timestamps stay as they are.
/// Fails without a partial result if a value does not fit its field, naming the entity and the field.
///
/// `adopted` receives each rewritten entity.
pub(super) fn adopt_undeclared_values<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    prev: &CompiledSchema,
    next: &CompiledSchema,
    mut adopted: impl FnMut(&mut W, EntityDelta) -> Result<()>,
) -> Result<()> {
    // mutant-skip: replace && with \|\| in adopt_undeclared_values
    // Nothing gives an archived type a new field, and the rows of a type that may not hold extras have none.
    for tdef in next.types.iter().filter(|t| !t.archived && t.may_hold_extras) {
        let Some(prev_tdef) = prev.type_by_id(tdef.id) else { continue };
        let fields = newly_named_fields(prev_tdef, tdef);
        if fields.is_empty() {
            continue;
        }
        for key in scan_type_keys(txn, dbs, tdef.id)? {
            // `check()` reports a list entry without an entity.
            let Some(raw) = txn.get(dbs.entities, &key.to_ne_bytes())?.map(std::borrow::Cow::into_owned) else {
                continue;
            };
            if !decode_row_header_ref(&raw)?.0.has_extra() {
                continue;
            }
            let before =
                decode_row(&raw, |fid| Ok(txn.get(dbs.blobs, &blob_key(key, fid))?.map(std::borrow::Cow::into_owned)))?;
            let mut after = before.clone();
            let mut changed_fields = FieldMask::empty();
            for field in &fields {
                let Some(value) = after.extra.remove(&field.name) else { continue };
                let refuse = |reason: &str| {
                    ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!(
                            "cannot declare '{}.{}': entity '{}' stores an undeclared value under that name, and {reason}",
                            tdef.name, field.name, before.header.ext_id
                        ),
                    )
                };
                if after.fields.contains_key(&field.id) {
                    return Err(refuse("the field already has a value of its own"));
                }
                let value = match value {
                    CanonicalValue::Null if field.nullable => CanonicalValue::Null,
                    CanonicalValue::Null => return Err(refuse("the field is not nullable")),
                    value => validate_and_resolve_loaded_field(txn, dbs, &field.kind, &value, &field.name).map_err(
                        |error| match error.code {
                            ErrorCode::ValidationFailed | ErrorCode::InvalidArgument | ErrorCode::EntityNotFound => {
                                refuse(&error.message)
                            }
                            _ => error,
                        },
                    )?,
                };
                after.fields.insert(field.id, value);
                changed_fields.insert(field.id);
                changed_fields.insert(crate::row::EXTRA_BLOB_FIELD_ID);
            }
            if changed_fields.is_empty() {
                continue;
            }
            after.header.field_count = after.fields.len() as u16;
            write_row_and_blobs(txn, dbs, key, Some((&raw, &before)), &after, &[])?;
            update_ref_in_for_row(txn, dbs, key, Some(&before), Some(&after))?;
            adopted(
                txn,
                EntityDelta {
                    key,
                    type_id: tdef.id,
                    before: Some(Arc::new(before)),
                    after: Some(Arc::new(after)),
                    changed_fields,
                    liveness_changed: false,
                },
            )?;
        }
    }
    Ok(())
}
