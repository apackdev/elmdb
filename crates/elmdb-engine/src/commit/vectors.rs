use super::*;
use crate::catalog::IndexDef;

/// `IndexId (4 B BE) || EntityKey (8 B BE) || chunk (4 B BE)`.
fn embedding_key(index: IndexId, entity: EntityKey, chunk: u32) -> [u8; 16] {
    let mut key = [0u8; 16];
    key[..12].copy_from_slice(&entity_prefix(index, entity));
    key[12..].copy_from_slice(&chunk.to_be_bytes());
    key
}

fn entity_prefix(index: IndexId, entity: EntityKey) -> [u8; 12] {
    let mut prefix = [0u8; 12];
    prefix[..4].copy_from_slice(&index.0.to_be_bytes());
    prefix[4..].copy_from_slice(&entity.to_be_bytes());
    prefix
}

/// Deletes every embedding of `entity` stored for `index`.
pub(super) fn delete_entity_embeddings<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    index: IndexId,
    entity: EntityKey,
) -> Result<()> {
    let prefix = entity_prefix(index, entity);
    let mut stored = Vec::new();
    {
        let mut cur = txn.cursor(dbs.embeddings)?;
        let mut entry = cur.seek_ge(&prefix)?;
        while let Some((key, _)) = entry {
            if !key.starts_with(&prefix) {
                break;
            }
            stored.push(key.to_vec());
            entry = cur.next()?;
        }
    }
    for key in stored {
        txn.del(dbs.embeddings, &key)?;
    }
    Ok(())
}

/// Deletes the retained embeddings that a batch of entity changes made stale.
///
/// This is the rule a declared vector index applies in its projection: an embedding describes the
/// source fields it was computed from, so a change to one of them retires it.
pub(super) fn retire_stale_retained_embeddings<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    schema: &CompiledSchema,
    deltas: &[EntityDelta],
) -> Result<()> {
    for def in &schema.retained_vectors {
        let sources = def.field_mask();
        for delta in deltas {
            if delta.type_id == def.type_id && delta.before.is_some() && sources.intersects(&delta.changed_fields) {
                delete_entity_embeddings(txn, dbs, def.id, delta.key)?;
            }
        }
    }
    Ok(())
}

/// Whether any embedding is stored for `def`.
pub(super) fn has_embeddings<R: KvRead>(txn: &R, dbs: &SystemDbs, def: &IndexDef) -> Result<bool> {
    let prefix = def.id.0.to_be_bytes();
    let mut cur = txn.cursor(dbs.embeddings)?;
    Ok(cur.seek_ge(&prefix)?.is_some_and(|(key, _)| key.starts_with(&prefix)))
}

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Stores `(index, external ID, chunks)` embeddings for retained vector indexes during `dump::load`.
    ///
    /// A retained index has no graph, so only the primary rows are written. They get generation 1;
    /// an index that takes them back continues above the highest stored generation.
    pub fn restore_retained_embeddings(&self, entries: &[(IndexId, &str, &[Vec<f32>])]) -> Result<()> {
        self.run_maintenance_write(|txn, schema, dbs| {
            for &(index, ext_id, chunks) in entries {
                let def = schema.retained_vectors.iter().find(|def| def.id == index).ok_or_else(|| {
                    ElmdbError::new(ErrorCode::UnknownIndex, format!("no retained index {}", index.0))
                })?;
                let entity = lookup_ext_id_in_txn(txn, dbs, ext_id)?.ok_or_else(|| {
                    ElmdbError::new(ErrorCode::EntityNotFound, format!("entity '{ext_id}' not found"))
                })?;
                let type_id = read_row_header(txn, dbs, entity)?.map(|header| header.type_id);
                if type_id != Some(def.type_id) {
                    return Err(ElmdbError::new(
                        ErrorCode::EndpointMismatch,
                        format!("entity '{ext_id}' does not have the type of retained vector index '{}'", def.name),
                    ));
                }
                for (chunk, vector) in (0u32..).zip(chunks) {
                    if def.kind.vector_dims() != u32::try_from(vector.len()).ok()
                        || !vector.iter().all(|component| component.is_finite())
                    {
                        return Err(ElmdbError::new(
                            ErrorCode::ValidationFailed,
                            format!("invalid embedding of '{ext_id}' for retained vector index '{}'", def.name),
                        ));
                    }
                    let mut row = Vec::with_capacity(12 + vector.len() * 4);
                    row.extend_from_slice(&1u64.to_le_bytes());
                    row.extend_from_slice(&(vector.len() as u32).to_le_bytes());
                    row.extend(vector.iter().flat_map(|component| component.to_le_bytes()));
                    txn.put(dbs.embeddings, &embedding_key(index, entity, chunk), &row)?;
                }
            }
            Ok(())
        })?;
        Ok(())
    }
}
