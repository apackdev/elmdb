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

/// Deletes every embedding whose key starts with `prefix` and returns how many there were.
fn delete_embeddings<W: KvMut>(txn: &mut W, dbs: &SystemDbs, prefix: &[u8]) -> Result<u64> {
    let mut stored = Vec::new();
    {
        let mut cur = txn.cursor(dbs.embeddings)?;
        let mut entry = cur.seek_ge(prefix)?;
        while let Some((key, _)) = entry {
            if !key.starts_with(prefix) {
                break;
            }
            stored.push(key.to_vec());
            entry = cur.next()?;
        }
    }
    for key in &stored {
        txn.remove(dbs.embeddings, key)?;
    }
    Ok(stored.len() as u64)
}

/// Deletes every embedding of `entity` stored for `index`.
pub(super) fn delete_entity_embeddings<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    index: IndexId,
    entity: EntityKey,
) -> Result<()> {
    delete_embeddings(txn, dbs, &entity_prefix(index, entity))?;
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

/// Embeddings kept for a vector index that is no longer declared (see [`CompiledSchema::retained_vectors`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedVectors {
    pub type_name: String,
    pub index_name: String,
    pub dims: u32,
    /// Stored embeddings. An entity that was embedded in chunks counts once per chunk.
    pub embeddings: u64,
}

/// Lists every retained vector index that still has embeddings.
pub fn list_retained_vectors<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
) -> Result<Vec<RetainedVectors>> {
    let mut out = Vec::new();
    for def in &schema.retained_vectors {
        let prefix = def.id.0.to_be_bytes();
        let mut embeddings = 0;
        let mut cur = txn.cursor(dbs.embeddings)?;
        let mut entry = cur.seek_ge(&prefix)?;
        while entry.is_some_and(|(key, _)| key.starts_with(&prefix)) {
            embeddings += 1;
            entry = cur.next()?;
        }
        if embeddings > 0
            && let (Some(tdef), Some(dims)) = (schema.type_by_id(def.type_id), def.kind.vector_dims())
        {
            out.push(RetainedVectors { type_name: tdef.name.clone(), index_name: def.name.clone(), dims, embeddings });
        }
    }
    Ok(out)
}

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Deletes the embeddings retained for `type_name.index_name` at every dimension, together with
    /// their definitions, and returns how many embeddings were deleted.
    ///
    /// A declared index of the same name keeps its own embeddings.
    pub fn purge_retained_vectors(&self, type_name: &str, index_name: &str) -> Result<(u64, Arc<CompiledSchema>)> {
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        let mut schema = load_schema(&*txn, &self.dbs)?;
        let type_id = schema
            .type_by_name_any(type_name)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")))?
            .id;
        let (purged, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut schema.retained_vectors)
            .into_iter()
            .partition(|def| def.type_id == type_id && def.name == index_name);
        let mut deleted = 0;
        for def in &purged {
            deleted += delete_embeddings(&mut *txn, &self.dbs, &def.id.0.to_be_bytes())?;
        }
        if deleted == 0 {
            return Err(ElmdbError::new(
                ErrorCode::UnknownIndex,
                format!("no embeddings are retained for vector index '{type_name}.{index_name}'"),
            ));
        }
        schema.retained_vectors = kept;
        schema.epoch = schema.epoch.saturating_add(1);
        let seq = self.next_commit_seq(&*txn)?;
        persist_schema(&mut *txn, &self.dbs, &mut schema, seq)?;
        txn.commit()?;
        let schema = Arc::new(schema);
        self.publish_schema_monotonic(Arc::clone(&schema));
        Ok((deleted, schema))
    }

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
