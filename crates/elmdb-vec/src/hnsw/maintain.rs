use super::*;

// ---------------------------------------------------------------------------
// O(1) Commit-Time Embedding Writes (Zero Commit-Time HNSW Graph Stall!)
// ---------------------------------------------------------------------------

/// Reads all primary exact F32 embedding chunks stored for `(index_id, entity)` inside `ro`.
pub fn read_entity_embeddings<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    index_id: IndexId,
    entity: EntityKey,
    dims: usize,
) -> Result<Vec<Vec<f32>>> {
    let mut prefix = [0u8; 12];
    prefix[0..4].copy_from_slice(&index_id.0.to_be_bytes());
    prefix[4..12].copy_from_slice(&entity.to_be_bytes());
    let mut cur = txn.cursor(dbs.embeddings)?;
    let mut item = cur.seek_ge(&prefix)?;
    let mut out = Vec::new();
    while let Some((k, v)) = item {
        if k.len() != 16 || !k.starts_with(&prefix) {
            break;
        }
        let (_, vec) = decode_primary_emb(&v, dims)?;
        out.push(vec);
        item = cur.next()?;
    }
    Ok(out)
}

/// Queues the embedding stored under `(entity, chunk)` for the graph. Searches score it exactly until a drain
/// moves it in, which is also when it joins the node of an equal vector.
///
/// The caller has stored the embedding with generation `vec_gen`, keeps `meta.next_vec_gen` above it, and
/// writes `meta` back.
pub(super) fn queue_stored_vector<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    meta: &mut HnswMeta,
    entity: EntityKey,
    chunk: u32,
    vec_gen: u64,
) -> Result<()> {
    let live_key = live_map_key(entity, chunk);
    if let Some(old) = txn.get_with(db, &live_key, LiveMapping::decode)?
        && let Some(node_id) = old.node_id
    {
        detach_vector(txn, db, meta, node_id, entity, chunk)?;
    }
    txn.put(db, &live_key, &LiveMapping { node_id: None, vec_gen }.encode())?;
    let pending = pending_key(entity, chunk);
    if txn.get(db, &pending)?.is_none() {
        meta.pending_count = meta.pending_count.saturating_add(1);
    }
    txn.put(db, &pending, &PendingUpsert(vec_gen).encode())?;
    Ok(())
}

fn upsert_entity_chunks_with_meta<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    index_id: IndexId,
    db: SubDbHandle,
    entity: EntityKey,
    chunks: &[Vec<f32>],
    meta: &mut HnswMeta,
) -> Result<()> {
    // Collect existing chunks for this entity so removed trailing chunks are cleaned up.
    let old_chunks = list_live_chunks_for_entity(txn, db, entity)?;

    for (chunk_idx, vec) in chunks.iter().enumerate() {
        let chunk = chunk_idx as u32;
        let vec_gen = meta.next_vec_gen;
        meta.next_vec_gen = meta
            .next_vec_gen
            .checked_add(1)
            .ok_or_else(|| ElmdbError::new(ErrorCode::StorageFull, "vector generation counter exhausted"))?;

        // Persist exact F32 vector in primary `dbs.embeddings`.
        txn.put(dbs.embeddings, &primary_emb_key(index_id, entity, chunk), &encode_primary_emb(vec_gen, vec))?;

        queue_stored_vector(txn, db, meta, entity, chunk, vec_gen)?;
    }

    // Remove any trailing chunks that no longer exist.
    let new_len = chunks.len() as u32;
    for (old_chunk, old_map) in old_chunks {
        if old_chunk >= new_len {
            remove_single_chunk(txn, dbs, db, (index_id, entity, old_chunk), old_map, meta, true)?;
        }
    }
    Ok(())
}

fn resolve_vector_index_for_entity<'a>(
    schema: &'a CompiledSchema,
    row_type_id: elmdb_engine::TypeId,
    ext_id: &str,
    index_name: &str,
) -> Result<(&'a IndexDef, u32)> {
    // Check exact unqualified index name on this entity's type first (supports dotted index names like `v1.emb`),
    // then fall back to `TypeName.indexName` qualification.
    let def = if let Some(exact) = schema.indexes.iter().find(|i| i.type_id == row_type_id && i.name == index_name) {
        exact
    } else if let Some((tn, short_name)) = index_name.split_once('.') {
        let td = schema
            .type_by_id(row_type_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "row references unknown TypeId"))?;
        if td.name != tn {
            return Err(ElmdbError::new(
                ErrorCode::EndpointMismatch,
                format!("entity '{ext_id}' has type '{}', not '{tn}'", td.name),
            ));
        }
        schema
            .indexes
            .iter()
            .find(|i| i.type_id == row_type_id && i.name == short_name)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index '{index_name}'")))?
    } else if schema.indexes.iter().any(|i| i.name == index_name) {
        return Err(ElmdbError::new(ErrorCode::EndpointMismatch, "entity type does not match vector index"));
    } else {
        return Err(ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index '{index_name}'")));
    };
    let IndexKind::Vector { dims, .. } = &def.kind else {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, format!("index '{index_name}' is not a vector index")));
    };
    Ok((def, *dims))
}

/// Atomically stores exact F32 embedding chunk(s) for `entity` in `dbs.embeddings`, updates
/// `TAG_LIVE_MAP`, and enqueues `TAG_PENDING` inside any caller-owned write transaction (`W: KvMut`).
pub fn set_entity_embeddings_in_txn<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    def: &IndexDef,
    db: SubDbHandle,
    entity: EntityKey,
    chunks: &[Vec<f32>],
) -> Result<BackpressureHint> {
    let IndexKind::Vector { dims, .. } = &def.kind else {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "index is not a Vector index"));
    };
    for c in chunks {
        validate_vector(c, *dims)?;
    }
    // Verify entity exists, matches index type, and is live (not trashed).
    let hdr = read_row_header(txn, dbs, entity)?
        .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity {entity:?} not found")))?;
    if hdr.type_id != def.type_id {
        return Err(ElmdbError::new(ErrorCode::EndpointMismatch, "entity type does not match vector index"));
    }
    if hdr.is_trashed() {
        return Err(ElmdbError::new(ErrorCode::EntityTrashed, "cannot embed trashed entity"));
    }

    let mut meta = load_meta_or_init(txn, db, def)?;
    upsert_entity_chunks_with_meta(txn, dbs, def.id, db, entity, chunks, &mut meta)?;
    txn.put(db, &[TAG_META], &meta.encode())?;
    Ok(BackpressureHint::from_pending(meta.pending_count))
}

/// Atomically stores exact F32 embedding chunk(s) for `entity` in `dbs.embeddings` and enqueues them
/// into `TAG_PENDING` in O(chunks) — zero HNSW graph mutation on the commit critical path!
pub fn set_entity_embeddings<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    index_id: IndexId,
    entity: EntityKey,
    chunks: &[Vec<f32>],
) -> Result<BackpressureHint> {
    let (hint, _) = engine.run_maintenance_write(|txn, schema, dbs| {
        let def = schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        set_entity_embeddings_in_txn(txn, dbs, def, db, entity, chunks)
    })?;
    Ok(hint)
}

/// Atomically resolves `ext_id` and its type-scoped vector `index_name` (supporting both
/// unqualified `"emb"` scoped to the entity's own `TypeId` and `"TypeName.emb"`) inside ONE
/// write transaction so there is zero TOCTOU race and zero cross-type index ambiguity!
pub fn set_entity_embeddings_by_ext_id<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    index_name: &str,
    ext_id: &str,
    chunks: &[Vec<f32>],
) -> Result<(IndexId, BackpressureHint, MaintReceipt)> {
    let ((index_id, hint), mr) = engine.run_maintenance_write(|txn, schema, dbs| {
        let entity = elmdb_engine::lookup_ext_id_in_txn(txn, dbs, ext_id)?
            .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity '{ext_id}' not found")))?;
        let hdr = read_row_header(txn, dbs, entity)?
            .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity '{ext_id}' not found")))?;
        if hdr.is_trashed() {
            return Err(ElmdbError::new(ErrorCode::EntityTrashed, "cannot embed trashed entity"));
        }
        let (def, dims) = resolve_vector_index_for_entity(schema, hdr.type_id, ext_id, index_name)?;
        for c in chunks {
            validate_vector(c, dims)?;
        }

        let index_id = def.id;
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        let mut meta = load_meta_or_init(txn, db, def)?;
        upsert_entity_chunks_with_meta(txn, dbs, index_id, db, entity, chunks, &mut meta)?;
        txn.put(db, &[TAG_META], &meta.encode())?;
        Ok((index_id, BackpressureHint::from_pending(meta.pending_count)))
    })?;
    Ok((index_id, hint, mr))
}

/// Atomically writes a batch of `(index_name, ext_id, chunks)` primary embeddings and `TAG_PENDING`
/// entries inside a single maintenance write transaction, rolling back the entire batch on any
/// validation error.
pub fn set_entity_embeddings_batch_by_ext_id<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    entries: &[(&str, &str, &[Vec<f32>])],
) -> Result<(Vec<IndexId>, MaintReceipt)> {
    engine.run_maintenance_write(|txn, schema, dbs| {
        set_entity_embeddings_batch_by_ext_id_in_txn(txn, schema, dbs, entries)
    })
}

/// [`set_entity_embeddings_batch_by_ext_id`] inside a caller-owned write transaction. Returns the
/// indexes it wrote. The caller rolls back on an error, because earlier entries may already be stored.
pub fn set_entity_embeddings_batch_by_ext_id_in_txn<W: KvMut>(
    txn: &mut W,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    entries: &[(&str, &str, &[Vec<f32>])],
) -> Result<Vec<IndexId>> {
    // One `HnswMeta` per touched index, written back once.
    let mut metas: BTreeMap<IndexId, (SubDbHandle, HnswMeta)> = BTreeMap::new();
    for &(index_name, ext_id, chunks) in entries {
        let entity = elmdb_engine::lookup_ext_id_in_txn(txn, dbs, ext_id)?
            .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity '{ext_id}' not found")))?;
        let hdr = read_row_header(txn, dbs, entity)?
            .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity '{ext_id}' not found")))?;
        if hdr.is_trashed() {
            return Err(ElmdbError::new(ErrorCode::EntityTrashed, "cannot embed trashed entity"));
        }
        let (def, dims) = resolve_vector_index_for_entity(schema, hdr.type_id, ext_id, index_name)?;
        for c in chunks {
            validate_vector(c, dims)?;
        }
        let (db, meta) = match metas.entry(def.id) {
            std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
            std::collections::btree_map::Entry::Vacant(v) => {
                let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                let meta = load_meta_or_init(txn, db, def)?;
                v.insert((db, meta))
            }
        };
        upsert_entity_chunks_with_meta(txn, dbs, def.id, *db, entity, chunks, meta)?;
    }
    let mut touched = Vec::with_capacity(metas.len());
    for (index_id, (db, meta)) in metas {
        txn.put(db, &[TAG_META], &meta.encode())?;
        touched.push(index_id);
    }
    Ok(touched)
}

/// Restores primary embeddings during `dump::load` for both live entities (enqueuing `TAG_LIVE_MAP`
/// and `TAG_PENDING`) and trashed entities (writing `dbs.embeddings` directly without `TAG_LIVE_MAP`
/// or `TAG_PENDING` so `Restore` can re-enqueue them later without needing a staging `WireOp::Trash`).
pub fn restore_loaded_embeddings_batch_by_ext_id<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    entries: &[(&str, &str, &[Vec<f32>])],
) -> Result<(Vec<IndexId>, MaintReceipt)> {
    engine.run_maintenance_write(|txn, schema, dbs| {
        let mut metas: BTreeMap<IndexId, (SubDbHandle, HnswMeta)> = BTreeMap::new();
        for &(index_name, ext_id, chunks) in entries {
            let entity = elmdb_engine::lookup_ext_id_in_txn(txn, dbs, ext_id)?
                .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity '{ext_id}' not found")))?;
            let hdr = read_row_header(txn, dbs, entity)?
                .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity '{ext_id}' not found")))?;
            let (def, dims) = resolve_vector_index_for_entity(schema, hdr.type_id, ext_id, index_name)?;
            for c in chunks {
                validate_vector(c, dims)?;
            }
            let (db, meta) = match metas.entry(def.id) {
                std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
                std::collections::btree_map::Entry::Vacant(v) => {
                    let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                    let meta = load_meta_or_init(txn, db, def)?;
                    v.insert((db, meta))
                }
            };
            if hdr.is_trashed() {
                purge_primary_embeddings_for_entity(txn, dbs, def.id, entity)?;
                for (chunk_idx, vec) in chunks.iter().enumerate() {
                    let chunk = chunk_idx as u32;
                    let vec_gen = meta.next_vec_gen;
                    meta.next_vec_gen = meta.next_vec_gen.checked_add(1).ok_or_else(|| {
                        ElmdbError::new(ErrorCode::StorageFull, "vector generation counter exhausted")
                    })?;
                    txn.put(
                        dbs.embeddings,
                        &primary_emb_key(def.id, entity, chunk),
                        &encode_primary_emb(vec_gen, vec),
                    )?;
                }
            } else {
                upsert_entity_chunks_with_meta(txn, dbs, def.id, *db, entity, chunks, meta)?;
            }
        }
        let mut touched = Vec::with_capacity(metas.len());
        for (index_id, (db, meta)) in metas {
            txn.put(db, &[TAG_META], &meta.encode())?;
            touched.push(index_id);
        }
        Ok(touched)
    })
}

/// Removes all embeddings for `entity` in `index_id` cleanly (both primary and derived).
pub fn delete_entity_embeddings<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    index_id: IndexId,
    entity: EntityKey,
) -> Result<()> {
    engine.run_maintenance_write(|txn, schema, dbs| {
        let def = schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        if !matches!(def.kind, IndexKind::Vector { .. }) {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "index is not a Vector index"));
        }
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        remove_all_chunks_for_entity(txn, dbs, db, def, entity, true)
    })?;
    Ok(())
}

pub(super) fn list_live_chunks_for_entity<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    entity: EntityKey,
) -> Result<Vec<(u32, LiveMapping)>> {
    let mut prefix = [0u8; 9];
    prefix[0] = TAG_LIVE_MAP;
    prefix[1..9].copy_from_slice(&entity.to_be_bytes());
    let mut cur = txn.cursor(db)?;
    let mut out = Vec::new();
    let mut step = cur.seek_ge(&prefix)?;
    while let Some((k, v)) = step {
        if k.len() != 13 || !k.starts_with(&prefix) {
            break;
        }
        let chunk = u32::from_be_bytes(k[9..13].try_into().expect("4"));
        out.push((chunk, LiveMapping::decode(&v)?));
        step = cur.next()?;
    }
    Ok(out)
}

pub(super) fn remove_single_chunk<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    db: SubDbHandle,
    target: (IndexId, EntityKey, u32),
    old_map: LiveMapping,
    meta: &mut HnswMeta,
    delete_primary: bool,
) -> Result<()> {
    let (index_id, entity, chunk) = target;
    if delete_primary {
        txn.del(dbs.embeddings, &primary_emb_key(index_id, entity, chunk))?;
    }
    txn.del(db, &live_map_key(entity, chunk))?;
    if let Some(node_id) = old_map.node_id {
        detach_vector(txn, db, meta, node_id, entity, chunk)?;
    }
    let pk = pending_key(entity, chunk);
    if txn.del(db, &pk)? {
        meta.pending_count = meta.pending_count.saturating_sub(1);
    }
    Ok(())
}

pub(super) fn remove_all_chunks_for_entity<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    db: SubDbHandle,
    def: &IndexDef,
    entity: EntityKey,
    delete_primary: bool,
) -> Result<()> {
    let chunks = list_live_chunks_for_entity(txn, db, entity)?;
    let mut meta = load_meta_or_init(txn, db, def)?;
    let mut touched = false;
    for (chunk, map) in chunks {
        remove_single_chunk(txn, dbs, db, (def.id, entity, chunk), map, &mut meta, delete_primary)?;
        touched = true;
    }
    if delete_primary {
        // Also purge any primary embeddings preserved while entity was trashed!
        purge_primary_embeddings_for_entity(txn, dbs, def.id, entity)?;
    }
    if touched {
        txn.put(db, &[TAG_META], &meta.encode())?;
    }
    Ok(())
}

fn purge_primary_embeddings_for_entity<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    index_id: IndexId,
    entity: EntityKey,
) -> Result<()> {
    let mut prefix = [0u8; 12];
    prefix[0..4].copy_from_slice(&index_id.0.to_be_bytes());
    prefix[4..12].copy_from_slice(&entity.to_be_bytes());
    let mut to_del = Vec::new();
    {
        let mut cur = txn.cursor(dbs.embeddings)?;
        let mut step = cur.seek_ge(&prefix)?;
        while let Some((k, _)) = step {
            if !k.starts_with(&prefix) {
                break;
            }
            to_del.push(k.to_vec());
            step = cur.next()?;
        }
    }
    for k in to_del {
        txn.del(dbs.embeddings, &k)?;
    }
    Ok(())
}

/// Re-enqueues preserved primary embeddings for a restored entity back into `TAG_LIVE_MAP` + `TAG_PENDING`.
pub(super) fn restore_chunks_for_entity<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    db: SubDbHandle,
    def: &IndexDef,
    entity: EntityKey,
) -> Result<()> {
    let mut meta = load_meta_or_init(txn, db, def)?;
    let dims = meta.dims as usize;
    let mut prefix = [0u8; 12];
    prefix[0..4].copy_from_slice(&def.id.0.to_be_bytes());
    prefix[4..12].copy_from_slice(&entity.to_be_bytes());
    let mut restored: Vec<(u32, Vec<f32>)> = Vec::new();
    {
        let mut cur = txn.cursor(dbs.embeddings)?;
        let mut step = cur.seek_ge(&prefix)?;
        while let Some((k, v)) = step {
            if k.len() != 16 || !k.starts_with(&prefix) {
                break;
            }
            let chunk = u32::from_be_bytes(k[12..16].try_into().expect("4"));
            let (_, vec) = decode_primary_emb(&v, dims)?;
            restored.push((chunk, vec));
            step = cur.next()?;
        }
    }
    if restored.is_empty() {
        return Ok(());
    }
    for (chunk, vec) in restored {
        let vec_gen = meta.next_vec_gen;
        meta.next_vec_gen = meta
            .next_vec_gen
            .checked_add(1)
            .ok_or_else(|| ElmdbError::new(ErrorCode::StorageFull, "vector generation counter exhausted"))?;
        txn.put(dbs.embeddings, &primary_emb_key(def.id, entity, chunk), &encode_primary_emb(vec_gen, &vec))?;
        queue_stored_vector(txn, db, &mut meta, entity, chunk, vec_gen)?;
    }
    txn.put(db, &[TAG_META], &meta.encode())?;
    Ok(())
}

/// Takes `(entity, chunk)` off its node. A node that loses its last vector stays in the graph as a bridge and
/// counts as dead until compaction, or until an equal vector brings it back.
fn detach_vector<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    meta: &mut HnswMeta,
    node_id: u32,
    entity: EntityKey,
    chunk: u32,
) -> Result<()> {
    meta.live_vectors = meta.live_vectors.saturating_sub(1);
    let count_key = member_count_key(node_id);
    if let Some(count) = txn.get_with(db, &count_key, decode_u32)? {
        txn.del(db, &member_key(node_id, entity, chunk))?;
        let left = count.saturating_sub(1);
        txn.put(db, &count_key, &left.to_le_bytes())?;
        if left > 0 {
            return Ok(());
        }
    }
    meta.live_nodes = meta.live_nodes.saturating_sub(1);
    meta.dead_nodes = meta.dead_nodes.saturating_add(1);
    Ok(())
}

/// Puts `(entity, chunk)` on `node_id`, which already stores the same quantized vector.
fn attach_vector<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    meta: &mut HnswMeta,
    node_id: u32,
    entity: EntityKey,
    chunk: u32,
    vec_gen: u64,
) -> Result<()> {
    let mut node = load_node(txn, db, node_id, meta.dims as usize)?;
    let revive = |meta: &mut HnswMeta| {
        meta.dead_nodes = meta.dead_nodes.saturating_sub(1);
        meta.live_nodes = meta.live_nodes.saturating_add(1);
    };
    meta.live_vectors = meta.live_vectors.saturating_add(1);
    if !node.shared {
        let only = LiveMapping { node_id: Some(node_id), vec_gen: node.vec_gen };
        let held = txn.get_with(db, &live_map_key(node.entity, node.chunk), LiveMapping::decode)? == Some(only);
        if !held {
            // Its only vector is gone, so the node now belongs to this one.
            (node.entity, node.chunk, node.vec_gen) = (entity, chunk, vec_gen);
            txn.put(db, &node_key(node_id), &node.encode())?;
            revive(meta);
            return Ok(());
        }
        node.shared = true;
        txn.put(db, &node_key(node_id), &node.encode())?;
        txn.put(db, &member_key(node_id, node.entity, node.chunk), &node.vec_gen.to_le_bytes())?;
        txn.put(db, &member_count_key(node_id), &1u32.to_le_bytes())?;
    }
    let count = txn.get_with(db, &member_count_key(node_id), decode_u32)?.ok_or_else(|| {
        ElmdbError::new(ErrorCode::Corrupted, format!("shared hnsw node {node_id} has no member count"))
    })?;
    if count == 0 {
        revive(meta);
    }
    let count = count
        .checked_add(1)
        .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "too many equal vectors on one hnsw node"))?;
    txn.put(db, &member_key(node_id, entity, chunk), &vec_gen.to_le_bytes())?;
    txn.put(db, &member_count_key(node_id), &count.to_le_bytes())?;
    Ok(())
}

/// Standard HNSW diversity heuristic (`SELECT-NEIGHBORS-HEURISTIC`) using zero-copy borrowed nodes
/// and pure-integer SQ8/SQ4 pairwise kernels to prevent hub collapse and accelerate graph builds.
///
/// `candidates` are sorted by distance and must include every id in `keep`. Those are always selected; the
/// others compete for the remaining `max_conn - keep.len()` places.
pub(super) fn select_neighbors_heuristic<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    dims: usize,
    candidates: &[DistNode],
    max_conn: usize,
    keep: &[u32],
) -> Result<Vec<u32>> {
    let mut selected: Vec<(u32, KvBytes<'_>)> = Vec::with_capacity(max_conn);
    let mut pruned: Vec<u32> = Vec::new();
    let mut open = max_conn.saturating_sub(keep.len());
    for cand in candidates {
        let kept = keep.contains(&cand.id);
        if !kept && open == 0 {
            continue;
        }
        let craw = load_node_raw(txn, db, cand.id)?;
        if !kept {
            let cvec = BorrowedHnswNode::decode_vec_ref(&craw, dims)?;
            let mut redundant = false;
            for (_, sraw) in &selected {
                let svec = BorrowedHnswNode::decode_vec_ref(sraw, dims)?;
                let apart = crate::quant::cosine_distance_quant_ref(cvec, svec);
                if apart < cand.dist || apart <= SAME_DIRECTION {
                    redundant = true;
                    break;
                }
            }
            if redundant {
                pruned.push(cand.id);
                continue;
            }
            open -= 1;
        }
        selected.push((cand.id, craw));
    }
    let mut out: Vec<u32> = selected.into_iter().map(|(id, _)| id).collect();
    out.extend(pruned.into_iter().take(open));
    Ok(out)
}

/// Picks the spanning-tree parent for a new node: the nearest of its `neighbors` with room for a child, or
/// else the first node with room found by walking outward from them.
fn choose_parent<R: KvRead>(txn: &R, db: SubDbHandle, dims: usize, neighbors: &[u32]) -> Result<u32> {
    let mut queue: std::collections::VecDeque<u32> = neighbors.iter().copied().collect();
    let mut seen: FxHashSet<u32> = neighbors.iter().copied().collect();
    while let Some(id) = queue.pop_front() {
        let raw = load_node_raw(txn, db, id)?;
        let node = BorrowedHnswNode::decode(&raw, dims)?;
        if node.children < MAX_TREE_CHILDREN {
            return Ok(id);
        }
        queue.extend(node.layer0_neighbors().filter(|&nid| seen.insert(nid)));
    }
    Err(ElmdbError::new(ErrorCode::Corrupted, "hnsw spanning tree has no node with room for a child"))
}

/// Adds one vector to the graph and returns the node that holds it: the node of an equal vector if there is
/// one, otherwise a new node. The caller then records that node in `TAG_LIVE_MAP`.
pub(super) fn insert_hnsw_node<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    meta: &mut HnswMeta,
    entity: EntityKey,
    chunk: u32,
    vec_gen: u64,
    f32_vec: &[f32],
) -> Result<u32> {
    let dims = meta.dims as usize;
    let quant_vec = graph_vec(f32_vec, meta.quantization);
    let vkey = vec_key(&quant_vec);
    if let Some(node_id) = txn.get_with(db, &vkey, decode_u32)? {
        attach_vector(txn, db, meta, node_id, entity, chunk, vec_gen)?;
        return Ok(node_id);
    }
    let new_id = meta.next_node_id;
    meta.next_node_id = meta
        .next_node_id
        .checked_add(1)
        .ok_or_else(|| ElmdbError::new(ErrorCode::StorageFull, "HNSW NodeId u32 space exhausted; compact required"))?;
    txn.put(db, &vkey, &new_id.to_le_bytes())?;
    meta.live_vectors = meta.live_vectors.saturating_add(1);
    meta.live_nodes = meta.live_nodes.saturating_add(1);
    let level = deterministic_level(meta.seed, entity, chunk);
    let mut new_node = PackedHnswNode {
        entity,
        chunk,
        vec_gen,
        level,
        shared: false,
        parent: None,
        children: 0,
        vec: quant_vec,
        neighbors: vec![Vec::new(); (level as usize) + 1],
    };

    let Some(ep_id) = meta.entry_point else {
        // First node in graph!
        txn.put(db, &node_key(new_id), &new_node.encode())?;
        meta.entry_point = Some(new_id);
        meta.max_level = level;
        return Ok(new_id);
    };

    let q = PreparedQuery::new(f32_vec);
    let mut curr_id = ep_id;
    let mut curr_dist = {
        let ep_raw = load_node_raw(txn, db, ep_id)?;
        let ep_node = BorrowedHnswNode::decode(&ep_raw, dims)?;
        cosine_distance_prepared_vs_quant_ref(&q, ep_node.vec)
    };

    // Phase 1: Greedy descent from `max_level` down to `level + 1`.
    // Phase 1 is an entry-point heuristic; running an extra greedy step at `l = level` still yields a valid HNSW entry point.
    let max_l = meta.max_level as usize;
    // mutant-skip: replace \+ with \* in insert_hnsw_node
    for l in ((level as usize) + 1..=max_l).rev() {
        let (nid, nd) = greedy_search_layer(txn, db, &q, curr_id, curr_dist, l)?;
        curr_id = nid;
        curr_dist = nd;
    }

    // Phase 2: Beam search from `min(level, max_level)` down to 0, choosing neighbors on each layer.
    let top_connect = (level as usize).min(max_l);
    for l in (0..=top_connect).rev() {
        let cands = search_layer_beam(txn, db, &q, curr_id, HNSW_EF_CONSTRUCTION, l)?;
        if let Some(best) = cands.first() {
            curr_id = best.id;
        }
        let max_conn = if l == 0 { HNSW_M0 } else { HNSW_M };
        new_node.neighbors[l] = select_neighbors_heuristic(txn, db, dims, &cands, max_conn, &[])?;
    }
    let parent = choose_parent(txn, db, dims, &new_node.neighbors[0])?;
    if !new_node.neighbors[0].contains(&parent) {
        new_node.neighbors[0].truncate(HNSW_M0 - 1);
        new_node.neighbors[0].push(parent);
    }
    new_node.parent = Some(parent);

    // Store new node BEFORE updating back-links so neighbor pruning can load `new_id`.
    txn.put(db, &node_key(new_id), &new_node.encode())?;

    // Wire reciprocal edges and prune any neighbor exceeding `max_conn`.
    for (l, chosen) in new_node.neighbors.iter().enumerate().rev() {
        let max_conn = if l == 0 { HNSW_M0 } else { HNSW_M };
        for &nb_id in chosen {
            let mut nb = load_node(txn, db, nb_id, dims)?;
            if nb.neighbors.len() <= l || nb.neighbors[l].contains(&new_id) {
                continue;
            }
            nb.neighbors[l].push(new_id);
            if l == 0 && nb_id == parent {
                nb.children += 1;
            }
            // Running the diversity heuristic at exact `max_conn` still produces a valid degree-capped neighbor list.
            // mutant-skip: replace > with >= in insert_hnsw_node
            if nb.neighbors[l].len() > max_conn {
                let mut scored: Vec<DistNode> = Vec::with_capacity(nb.neighbors[l].len());
                let mut tree_edges: Vec<u32> = Vec::new();
                for &cid in &nb.neighbors[l] {
                    let cn_raw = load_node_raw(txn, db, cid)?;
                    let cn = BorrowedHnswNode::decode(&cn_raw, dims)?;
                    let d = cosine_distance_owned_vs_ref(&nb.vec, cn.vec);
                    scored.push(DistNode { dist: d, id: cid });
                    if l == 0 && (nb.parent == Some(cid) || cn.parent == Some(nb_id)) {
                        tree_edges.push(cid);
                    }
                }
                scored.sort_by(|a, b| a.dist.total_cmp(&b.dist).then_with(|| a.id.cmp(&b.id)));
                nb.neighbors[l] = select_neighbors_heuristic(txn, db, dims, &scored, max_conn, &tree_edges)?;
            }
            txn.put(db, &node_key(nb_id), &nb.encode())?;
        }
    }

    if level > meta.max_level {
        meta.entry_point = Some(new_id);
        meta.max_level = level;
    }
    Ok(new_id)
}

// ---------------------------------------------------------------------------
// Bounded-Batch Drain, Flush, and Ping-Pong Compaction
// ---------------------------------------------------------------------------

/// Result of one bounded `drain_pending_batch` step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainResult {
    pub processed: usize,
    pub needs_compaction: bool,
}

/// Drains up to `batch_size` (default `DEFAULT_DRAIN_BATCH = 48`) entries from `TAG_PENDING`
/// into the HNSW graph in **one strictly bounded commit** so interactive writes are never starved.
/// Does NOT synchronously run full-index compaction inside this commit; inspect `needs_compaction`
/// or call `compact_now` / `flush` separately!
pub fn drain_pending_batch<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    index_id: IndexId,
    batch_size: usize,
) -> Result<DrainResult> {
    Ok(drain_pending_batch_with_receipt(engine, index_id, batch_size)?.0)
}

/// Like `drain_pending_batch`, also returning `Some(maint_receipt)` whenever a
/// maintenance write actually committed (returning `None` without bumping `maint_seq` on 0-work races!).
pub fn drain_pending_batch_with_receipt<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    index_id: IndexId,
    batch_size: usize,
) -> Result<(DrainResult, Option<MaintReceipt>)> {
    // Fast RO pre-check validating IndexKind::Vector and inspecting both pending queue and compaction state.
    {
        let (ro, schema) = engine.begin_read_pinned()?;
        let def = schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        if !matches!(def.kind, IndexKind::Vector { .. }) {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "index is not a Vector index"));
        }
        let Some(db) = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? else {
            return Ok((DrainResult { processed: 0, needs_compaction: false }, None));
        };
        let meta = load_meta_or_init(&ro, db, def)?;
        if batch_size == 0 {
            return Ok((DrainResult { processed: 0, needs_compaction: meta.should_compact() }, None));
        }
        let mut cur = ro.cursor(db)?;
        let has_pending = cur.seek_ge(&[TAG_PENDING])?.is_some_and(|(k, _)| k.first() == Some(&TAG_PENDING));
        if !has_pending {
            return Ok((DrainResult { processed: 0, needs_compaction: meta.should_compact() }, None));
        }
    }
    let limit = batch_size;

    let mut empty_needs_compaction = false;
    let committed = engine.run_maintenance_write_opt(|txn, schema, dbs| {
        let def = schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        let (res, did_work) = drain_pending_in_txn(txn, dbs, def, db, limit)?;
        if !did_work {
            // Concurrent drainer already emptied `TAG_PENDING`: abort cleanly without bumping `maint_seq`.
            empty_needs_compaction = res.needs_compaction;
            return Ok(None);
        }
        Ok(Some(res))
    })?;
    match committed {
        Some((result, mr)) => Ok((result, Some(mr))),
        None => Ok((DrainResult { processed: 0, needs_compaction: empty_needs_compaction }, None)),
    }
}

/// Drains up to `limit` pending vector entries into the HNSW graph inside any caller-owned write
/// transaction (`W: KvMut`). Returns `(DrainResult, did_work)`.
pub fn drain_pending_in_txn<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    def: &IndexDef,
    db: SubDbHandle,
    limit: usize,
) -> Result<(DrainResult, bool)> {
    let mut meta = load_meta_or_init(txn, db, def)?;
    if limit == 0 {
        return Ok((DrainResult { processed: 0, needs_compaction: meta.should_compact() }, false));
    }

    let mut items: Vec<(EntityKey, u32, PendingUpsert)> = Vec::with_capacity(limit.min(128));
    {
        let mut cur = txn.cursor(db)?;
        let mut step = cur.seek_ge(&[TAG_PENDING])?;
        while let Some((k, v)) = step {
            if k.first() != Some(&TAG_PENDING) {
                break;
            }
            if k.len() != 13 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt vec_pending key"));
            }
            let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
            let chunk = u32::from_be_bytes(k[9..13].try_into().expect("4"));
            items.push((ek, chunk, PendingUpsert::decode(&v)?));
            if items.len() >= limit {
                break;
            }
            step = cur.next()?;
        }
    }
    if items.is_empty() {
        return Ok((DrainResult { processed: 0, needs_compaction: meta.should_compact() }, false));
    }

    let dims = meta.dims as usize;
    for &(ek, chunk, PendingUpsert(gen_id)) in &items {
        let pk = pending_key(ek, chunk);
        if txn.del(db, &pk)? {
            meta.pending_count = meta.pending_count.saturating_sub(1);
        }
        let lmk = live_map_key(ek, chunk);
        let Some(lm_raw) = txn.get(db, &lmk)? else {
            continue;
        };
        let lm = LiveMapping::decode(&lm_raw)?;
        if lm.vec_gen != gen_id || lm.node_id.is_some() {
            continue;
        }
        let Some(emb_raw) = txn.get(dbs.embeddings, &primary_emb_key(def.id, ek, chunk))? else {
            continue;
        };
        let (emb_gen, vec) = decode_primary_emb(&emb_raw, dims)?;
        if emb_gen != gen_id {
            continue;
        }
        let node_id = insert_hnsw_node(txn, db, &mut meta, ek, chunk, gen_id, &vec)?;
        txn.put(db, &lmk, &LiveMapping { node_id: Some(node_id), vec_gen: gen_id }.encode())?;
    }

    txn.put(db, &[TAG_META], &meta.encode())?;
    Ok((DrainResult { processed: items.len(), needs_compaction: meta.should_compact() }, true))
}

/// Drains ALL pending vectors in bounded `DEFAULT_DRAIN_BATCH` commits and compacts via ping-pong
/// slot swap if the tombstone ratio exceeds 25% (> 1,024 total nodes) — including delete-only workloads!
pub fn flush<S: KvStore, C: Clock>(engine: &Engine<S, C>, index_id: IndexId) -> Result<usize> {
    let mut total = 0usize;
    let should_compact = loop {
        let res = drain_pending_batch(engine, index_id, DEFAULT_DRAIN_BATCH)?;
        total += res.processed;
        if res.processed == 0 {
            break res.needs_compaction;
        }
    };
    if should_compact {
        let _ = compact_now(engine, index_id)?;
    }
    Ok(total)
}

/// Ping-pong compacts a vector index into a fresh staging `SubDbSlot` drawn from `SubDbPool`,
/// rebuilding only live vectors (dropping all tombstoned `dead_nodes` and reclaiming `NodeId`s!),
/// atomically swapping the active slot in `meta`, and truncating the retired slot in O(1)!
pub fn compact_now<S: KvStore, C: Clock>(engine: &Engine<S, C>, index_id: IndexId) -> Result<VectorStats> {
    Ok(compact_now_with_receipt(engine, index_id)?.0)
}

/// Like `compact_now`, also returning the atomic `MaintReceipt` captured inside the slot-swap txn.
pub fn compact_now_with_receipt<S: KvStore, C: Clock>(
    engine: &Engine<S, C>,
    index_id: IndexId,
) -> Result<(VectorStats, MaintReceipt)> {
    engine.swap_index_tree(index_id, |txn, schema, dbs, old_db, staging_db| {
        let def = schema
            .index_by_id(index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        let old_meta = load_meta_or_init(txn, old_db, def)?;
        let mut new_meta = HnswMeta::new(old_meta.dims, old_meta.quantization, old_meta.seed);
        new_meta.next_vec_gen = old_meta.next_vec_gen;

        // Collect all live `(entity, chunk, vec_gen)` entries from `old_db`'s `TAG_LIVE_MAP`
        // (already sorted ascending by `(entity, chunk)` == ascending `primary_emb_key`).
        let mut live_entries: Vec<(EntityKey, u32, u64)> = Vec::new();
        txn.scan_with(
            old_db,
            std::ops::Bound::Included(&[TAG_LIVE_MAP][..]),
            std::ops::Bound::Excluded(&[TAG_LIVE_MAP + 1][..]),
            false,
            |k, v| -> Result<std::ops::ControlFlow<()>> {
                if k.len() != 13 {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt live_map key during compact"));
                }
                let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
                let chunk = u32::from_be_bytes(k[9..13].try_into().expect("4"));
                let lm = LiveMapping::decode(v)?;
                live_entries.push((ek, chunk, lm.vec_gen));
                Ok(std::ops::ControlFlow::Continue(()))
            },
        )?;

        // Build the compacted HNSW graph inside `MemHnswTxn` and bulk-plant `staging_db` once
        // via `replace_subdb_sorted` (zero per-edge Hardwood COW leaf churn!).
        let dims = new_meta.dims as usize;
        let mut mem = MemHnswTxn { map: BTreeMap::new() };
        for batch in live_entries.chunks(256) {
            let emb_keys: Vec<[u8; 16]> =
                batch.iter().map(|&(ek, chunk, _)| primary_emb_key(index_id, ek, chunk)).collect();
            txn.get_many_with(dbs.embeddings, &emb_keys, |idx, opt_raw| -> Result<()> {
                let Some(emb_raw) = opt_raw else {
                    return Ok(());
                };
                let (ek, chunk, vec_gen) = batch[idx];
                let (emb_gen, vec) = decode_primary_emb(emb_raw, dims)?;
                if emb_gen != vec_gen {
                    return Ok(());
                }
                let node_id = insert_hnsw_node(&mut mem, staging_db, &mut new_meta, ek, chunk, vec_gen, &vec)?;
                mem.put(
                    staging_db,
                    &live_map_key(ek, chunk),
                    &LiveMapping { node_id: Some(node_id), vec_gen }.encode(),
                )?;
                Ok(())
            })?;
        }
        mem.put(staging_db, &[TAG_META], &new_meta.encode())?;
        let mut iter = mem.map.into_iter().map(Ok);
        txn.replace_subdb_sorted(staging_db, &mut iter)?;

        Ok(VectorStats {
            dims: new_meta.dims,
            quantization: new_meta.quantization,
            live_nodes: new_meta.live_nodes,
            dead_nodes: new_meta.dead_nodes,
            pending_count: new_meta.pending_count,
            needs_compaction: new_meta.should_compact(),
        })
    })
}

/// O(1) health telemetry snapshot for a vector index (read directly from `TAG_META`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VectorHealth {
    pub live_nodes: u64,
    pub dead_nodes: u64,
    pub pending_count: u64,
    pub tombstone_ratio: f64,
    pub needs_compaction: bool,
}

/// Reads O(1) health metrics for a vector index inside an existing read transaction.
pub fn vector_health_in_txn<R: KvRead>(txn: &R, db: SubDbHandle, def: &IndexDef) -> Result<VectorHealth> {
    let meta = load_meta_or_init(txn, db, def)?;
    let total = meta.live_nodes.saturating_add(meta.dead_nodes);
    let tombstone_ratio = if total == 0 { 0.0 } else { (meta.dead_nodes as f64) / (total as f64) };
    Ok(VectorHealth {
        live_nodes: meta.live_nodes,
        dead_nodes: meta.dead_nodes,
        pending_count: meta.pending_count,
        tombstone_ratio,
        needs_compaction: meta.should_compact(),
    })
}

/// Returns current live/dead/pending statistics for a vector index.
pub fn stats<S: KvStore, C: Clock>(engine: &Engine<S, C>, index_id: IndexId) -> Result<VectorStats> {
    let (txn, schema) = engine.begin_read_pinned()?;
    let def = schema
        .index_by_id(index_id)
        .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
    let Some(db) = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? else {
        let IndexKind::Vector { dims, quantization, .. } = &def.kind else {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "index is not a Vector index"));
        };
        return Ok(VectorStats {
            dims: *dims,
            quantization: Quantization::parse(quantization)?,
            live_nodes: 0,
            dead_nodes: 0,
            pending_count: 0,
            needs_compaction: false,
        });
    };
    let meta = load_meta_or_init(&txn, db, def)?;
    Ok(VectorStats {
        dims: meta.dims,
        quantization: meta.quantization,
        live_nodes: meta.live_nodes,
        dead_nodes: meta.dead_nodes,
        pending_count: meta.pending_count,
        needs_compaction: meta.should_compact(),
    })
}
