use super::*;

// ---------------------------------------------------------------------------
// ExternalProjection implementation (plugs directly into `ProjectionRegistry`)
// ---------------------------------------------------------------------------

/// `ProjectionRegistry` plug-in for `IndexKind::Vector` indexes.
#[derive(Debug, Default)]
pub struct VectorProjection;

/// In-memory `BTreeMap`-backed `KvRead + KvMut` buffer used during [`VectorProjection::rebuild_index`]
/// so HNSW graph construction mutates neighbor lists directly in RAM (zero per-edge COW leaf loads
/// or journal buffering) and streams the final strictly-sorted B-tree once via `replace_subdb_sorted`.
pub(super) struct MemHnswTxn {
    pub(super) map: BTreeMap<Vec<u8>, Vec<u8>>,
}

/// Unsupported cursor stub for [`MemHnswTxn`] (HNSW insertion only performs point `get`/`put`/`del`).
pub(super) struct MemHnswCursor;

impl<'a> KvCursor<'a> for MemHnswCursor {
    fn first(&mut self) -> std::result::Result<Option<elmdb_storage::KvEntry<'a>>, StorageError> {
        Err(StorageError::InvalidState("MemHnswTxn does not support cursor".to_owned()))
    }

    fn last(&mut self) -> std::result::Result<Option<elmdb_storage::KvEntry<'a>>, StorageError> {
        Err(StorageError::InvalidState("MemHnswTxn does not support cursor".to_owned()))
    }

    fn seek_ge(&mut self, _key: &[u8]) -> std::result::Result<Option<elmdb_storage::KvEntry<'a>>, StorageError> {
        Err(StorageError::InvalidState("MemHnswTxn does not support cursor".to_owned()))
    }

    fn seek_exact(&mut self, _key: &[u8]) -> std::result::Result<Option<elmdb_storage::KvBytes<'a>>, StorageError> {
        Err(StorageError::InvalidState("MemHnswTxn does not support cursor".to_owned()))
    }

    fn next(&mut self) -> std::result::Result<Option<elmdb_storage::KvEntry<'a>>, StorageError> {
        Err(StorageError::InvalidState("MemHnswTxn does not support cursor".to_owned()))
    }

    fn prev(&mut self) -> std::result::Result<Option<elmdb_storage::KvEntry<'a>>, StorageError> {
        Err(StorageError::InvalidState("MemHnswTxn does not support cursor".to_owned()))
    }
}

impl KvRead for MemHnswTxn {
    type Cursor<'a> = MemHnswCursor;

    fn get(
        &self,
        _db: SubDbHandle,
        key: &[u8],
    ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, StorageError> {
        Ok(self.map.get(key).map(|v| std::borrow::Cow::Borrowed(v.as_slice())))
    }

    fn get_with<R, E>(
        &self,
        _db: SubDbHandle,
        key: &[u8],
        f: impl FnOnce(&[u8]) -> std::result::Result<R, E>,
    ) -> std::result::Result<Option<R>, E>
    where
        E: From<StorageError>,
    {
        match self.map.get(key) {
            Some(v) => Ok(Some(f(v.as_slice())?)),
            None => Ok(None),
        }
    }

    fn get_many_with<K, E>(
        &self,
        _db: SubDbHandle,
        keys: &[K],
        mut f: impl FnMut(usize, Option<&[u8]>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E>
    where
        K: AsRef<[u8]>,
        E: From<StorageError>,
    {
        for (i, k) in keys.iter().enumerate() {
            f(i, self.map.get(k.as_ref()).map(Vec::as_slice))?;
        }
        Ok(())
    }

    fn cursor(&self, _db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
        Err(StorageError::InvalidState("MemHnswTxn does not support cursor".to_owned()))
    }

    fn entries(&self, _db: SubDbHandle) -> std::result::Result<u64, StorageError> {
        Ok(self.map.len() as u64)
    }

    fn txnid(&self) -> u64 {
        0
    }

    fn open_subdb_existing(
        &self,
        _name: &str,
        _flags: DbFlags,
    ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
        Ok(None)
    }
}

impl KvMut for MemHnswTxn {
    fn open_subdb(&mut self, _name: &str, _flags: DbFlags) -> std::result::Result<SubDbHandle, StorageError> {
        Err(StorageError::InvalidState("MemHnswTxn does not support open_subdb".to_owned()))
    }

    fn put(&mut self, _db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<(), StorageError> {
        self.map.insert(key.to_vec(), val.to_vec());
        Ok(())
    }

    fn put_no_overwrite(
        &mut self,
        _db: SubDbHandle,
        key: &[u8],
        val: &[u8],
    ) -> std::result::Result<bool, StorageError> {
        if self.map.contains_key(key) {
            return Ok(false);
        }
        self.map.insert(key.to_vec(), val.to_vec());
        Ok(true)
    }

    fn del(&mut self, _db: SubDbHandle, key: &[u8]) -> std::result::Result<bool, StorageError> {
        Ok(self.map.remove(key).is_some())
    }

    fn truncate(&mut self, _db: SubDbHandle) -> std::result::Result<(), StorageError> {
        self.map.clear();
        Ok(())
    }
}

impl<S: KvStore> ExternalProjection<S> for VectorProjection {
    fn handles(&self, kind: &IndexKind) -> bool {
        matches!(kind, IndexKind::Vector { .. })
    }

    fn apply_entity_delta(
        &self,
        txn: &mut S::RwTxn,
        _schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
        delta: &EntityDelta,
    ) -> Result<()> {
        let was_live = delta.before.as_ref().is_some_and(|r| !r.header.is_trashed());
        let source_changed = delta.before.is_some() && def.field_mask().intersects(&delta.changed_fields);
        match &delta.after {
            None => {
                // Entity permanently destroyed -> delete both primary embeddings and derived HNSW entries.
                remove_all_chunks_for_entity(txn, dbs, db, def, delta.key, true)?;
            }
            Some(row) if row.header.is_trashed() => {
                // Entity soft-trashed -> preserve `dbs.embeddings` for Restore ONLY when declared source
                // fields did not also change in this batch (or while already trashed).
                remove_all_chunks_for_entity(txn, dbs, db, def, delta.key, source_changed)?;
            }
            Some(_) if !was_live && delta.before.is_some() => {
                if source_changed {
                    // Restored from trash AND source field edited in same batch -> retire stale embeddings!
                    remove_all_chunks_for_entity(txn, dbs, db, def, delta.key, true)?;
                } else {
                    // Entity restored from trash unchanged -> re-enqueue preserved primary embeddings!
                    restore_chunks_for_entity(txn, dbs, db, def, delta.key)?;
                }
            }
            Some(_) if was_live && source_changed => {
                // Declared vector source field changed on a live entity -> retire stale embeddings
                // and tombstone HNSW/live_map entries until the caller supplies fresh embeddings.
                remove_all_chunks_for_entity(txn, dbs, db, def, delta.key, true)?;
            }
            Some(_) => {}
        }
        Ok(())
    }

    fn apply_edge_delta(
        &self,
        _txn: &mut S::RwTxn,
        _schema: &CompiledSchema,
        _dbs: &SystemDbs,
        _def: &IndexDef,
        _db: SubDbHandle,
        _delta: &EdgeDelta,
    ) -> Result<()> {
        Ok(())
    }

    /// Starts an empty graph and queues every embedding the index already owns, which it does
    /// after a change of its fields or quantization and when a dropped index returns.
    ///
    /// Queued vectors are searched exactly until a drain moves them into the graph, so the index
    /// is complete as soon as the schema change commits. Embeddings of trashed entities stay
    /// unqueued until the entity is restored.
    fn on_index_added(
        &self,
        txn: &mut S::RwTxn,
        _schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
    ) -> Result<BuildState> {
        let mut meta = load_meta_or_init(txn, db, def)?;
        let prefix = def.id.0.to_be_bytes();
        let mut stored: Vec<(EntityKey, u32, u64)> = Vec::new();
        {
            let mut cur = txn.cursor(dbs.embeddings)?;
            let mut step = cur.seek_ge(&prefix)?;
            while let Some((k, v)) = step {
                if !k.starts_with(&prefix) {
                    break;
                }
                if k.len() == 16 {
                    let entity = EntityKey::from_be_bytes(k[4..12].try_into().expect("8"));
                    let chunk = u32::from_be_bytes(k[12..16].try_into().expect("4"));
                    let (vec_gen, _) = decode_primary_emb_ref(&v, meta.dims as usize)?;
                    meta.next_vec_gen = meta.next_vec_gen.max(vec_gen.saturating_add(1));
                    stored.push((entity, chunk, vec_gen));
                }
                step = cur.next()?;
            }
        }
        for (entity, chunk, vec_gen) in stored {
            if read_row_header(txn, dbs, entity)?.is_some_and(|h| h.type_id == def.type_id && !h.is_trashed()) {
                txn.put(db, &live_map_key(entity, chunk), &LiveMapping { node_id: None, vec_gen }.encode())?;
                txn.put(db, &pending_key(entity, chunk), &PendingUpsert(vec_gen).encode())?;
                meta.pending_count = meta.pending_count.saturating_add(1);
            }
        }
        txn.put(db, &[TAG_META], &meta.encode())?;
        Ok(BuildState::Ready)
    }

    fn rebuild_index(
        &self,
        txn: &mut S::RwTxn,
        _schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: SubDbHandle,
    ) -> Result<()> {
        let IndexKind::Vector { dims, quantization, .. } = &def.kind else {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "expected Vector index"));
        };
        let q = Quantization::parse(quantization)?;
        let mut meta = HnswMeta::new(*dims, q, 0xE1ED_B200_0000_0000u64.wrapping_add(def.id.0 as u64));

        // Stream primary embeddings directly into an in-memory sorted HNSW build buffer (avoiding
        // both double-buffering `Vec<Vec<f32>>` and per-edge journal/COW-leaf amplification on
        // hardwood), then bulk-plant the strictly-sorted B-tree once via `replace_subdb_sorted`.
        let prefix = def.id.0.to_be_bytes();
        let mut mem = MemHnswTxn { map: BTreeMap::new() };
        let mut orphans: Vec<Vec<u8>> = Vec::new();
        let mut max_gen = 0u64;
        {
            let mut cur = txn.cursor(dbs.embeddings)?;
            let mut step = cur.seek_ge(&prefix)?;
            while let Some((k, v)) = step {
                if !k.starts_with(&prefix) {
                    break;
                }
                if k.len() != 16 {
                    orphans.push(k.to_vec());
                    step = cur.next()?;
                    continue;
                }
                let ek = EntityKey::from_be_bytes(k[4..12].try_into().expect("8"));
                let chunk = u32::from_be_bytes(k[12..16].try_into().expect("4"));
                let (gen_id, vec) = decode_primary_emb(&v, *dims as usize)?;
                max_gen = max_gen.max(gen_id);
                match read_row_header(txn, dbs, ek)? {
                    Some(hdr) if hdr.type_id == def.type_id => {
                        if !hdr.is_trashed() {
                            let node_id = insert_hnsw_node(&mut mem, db, &mut meta, ek, chunk, gen_id, &vec)?;
                            mem.put(
                                db,
                                &live_map_key(ek, chunk),
                                &LiveMapping { node_id: Some(node_id), vec_gen: gen_id }.encode(),
                            )?;
                        }
                    }
                    _ => orphans.push(k.to_vec()),
                }
                step = cur.next()?;
            }
        }
        for ok in orphans {
            txn.del(dbs.embeddings, &ok)?;
        }
        meta.next_vec_gen = max_gen.saturating_add(1);
        mem.put(db, &[TAG_META], &meta.encode())?;

        let mut iter = mem.map.into_iter().map(Ok);
        txn.replace_subdb_sorted(db, &mut iter)?;
        Ok(())
    }

    fn check_index(
        &self,
        txn: &S::DirectRoTxn<'_>,
        _schema: &CompiledSchema,
        dbs: &SystemDbs,
        def: &IndexDef,
        db: Option<SubDbHandle>,
    ) -> Result<Vec<IndexMismatch>> {
        const MAX_MISMATCHES: usize = 16;
        let mut mismatches = Vec::new();
        let push_mismatch = |mismatches: &mut Vec<IndexMismatch>, detail: String| {
            if mismatches.len() < MAX_MISMATCHES {
                mismatches.push(IndexMismatch { index_id: def.id, index_name: def.name.clone(), detail });
            }
        };
        let IndexKind::Vector { dims: schema_dims, quantization: schema_quant, .. } = &def.kind else {
            push_mismatch(&mut mismatches, "index kind is not Vector".into());
            return Ok(mismatches);
        };
        let Some(db) = db else {
            let prefix = def.id.0.to_be_bytes();
            let mut reported_missing_subdb = false;
            let mut cur = txn.cursor(dbs.embeddings)?;
            let mut step = cur.seek_ge(&prefix)?;
            while let Some((k, _)) = step {
                if !k.starts_with(&prefix) {
                    break;
                }
                if mismatches.len() == MAX_MISMATCHES {
                    break;
                }
                if k.len() != 16 {
                    push_mismatch(&mut mismatches, format!("corrupt primary embedding key len {}", k.len()));
                    step = cur.next()?;
                    continue;
                }
                let ek = EntityKey::from_be_bytes(k[4..12].try_into().expect("8"));
                match read_row_header(txn, dbs, ek)? {
                    None => {
                        push_mismatch(&mut mismatches, format!("orphan primary embedding ({ek:?}): missing entity"));
                    }
                    Some(hdr) if hdr.type_id != def.type_id => {
                        push_mismatch(
                            &mut mismatches,
                            format!(
                                "orphan primary embedding ({ek:?}): wrong entity type {:?} != {:?}",
                                hdr.type_id, def.type_id
                            ),
                        );
                    }
                    Some(hdr) if !hdr.is_trashed() => {
                        if !reported_missing_subdb {
                            reported_missing_subdb = true;
                            push_mismatch(&mut mismatches, "vector sub-DB missing".into());
                        }
                    }
                    Some(_) => {}
                }
                step = cur.next()?;
            }
            return Ok(mismatches);
        };
        let expected_quant = Quantization::parse(schema_quant)?;
        let (meta, has_meta) = match txn.get(db, &[TAG_META])? {
            Some(raw) => match HnswMeta::decode(&raw) {
                Ok(m) => (m, 1u64),
                Err(e) => {
                    push_mismatch(&mut mismatches, format!("corrupt HNSW meta: {}", e.message));
                    return Ok(mismatches);
                }
            },
            None => {
                if txn.entries(db)? > 0 {
                    push_mismatch(&mut mismatches, "HNSW TAG_META missing in non-empty sub-DB".into());
                    return Ok(mismatches);
                }
                (HnswMeta::new(*schema_dims, expected_quant, 0), 0u64)
            }
        };
        if meta.dims != *schema_dims || meta.quantization != expected_quant {
            push_mismatch(
                &mut mismatches,
                format!(
                    "HNSW meta mismatch: got ({}, {:?}), schema expects ({}, {:?})",
                    meta.dims, meta.quantization, schema_dims, expected_quant
                ),
            );
            return Ok(mismatches);
        }
        let dims = meta.dims as usize;

        // 1. Collect all primary embeddings for LIVE entities of `def.type_id` under `def.id`.
        let prefix = def.id.0.to_be_bytes();
        let mut primary: FxHashMap<(EntityKey, u32), u64> = FxHashMap::default();
        {
            let mut cur = txn.cursor(dbs.embeddings)?;
            let mut step = cur.seek_ge(&prefix)?;
            while let Some((k, v)) = step {
                if !k.starts_with(&prefix) {
                    break;
                }
                if mismatches.len() == MAX_MISMATCHES {
                    break;
                }
                if k.len() != 16 {
                    push_mismatch(&mut mismatches, format!("corrupt primary embedding key len {}", k.len()));
                    step = cur.next()?;
                    continue;
                }
                let ek = EntityKey::from_be_bytes(k[4..12].try_into().expect("8"));
                let chunk = u32::from_be_bytes(k[12..16].try_into().expect("4"));
                let (gen_id, _) = match decode_primary_emb(&v, dims) {
                    Ok(decoded) => decoded,
                    Err(e) => {
                        push_mismatch(
                            &mut mismatches,
                            format!("corrupt primary embedding ({ek:?}, {chunk}): {}", e.message),
                        );
                        step = cur.next()?;
                        continue;
                    }
                };
                match read_row_header(txn, dbs, ek)? {
                    None => {
                        push_mismatch(
                            &mut mismatches,
                            format!("orphan primary embedding ({ek:?}, {chunk}): missing entity"),
                        );
                    }
                    Some(hdr) if hdr.type_id != def.type_id => {
                        push_mismatch(
                            &mut mismatches,
                            format!(
                                "orphan primary embedding ({ek:?}, {chunk}): entity type {:?} != index type {:?}",
                                hdr.type_id, def.type_id
                            ),
                        );
                    }
                    Some(hdr) if !hdr.is_trashed() => {
                        primary.insert((ek, chunk), gen_id);
                    }
                    Some(_) => {}
                }
                step = cur.next()?;
            }
        }

        // 2. Verify `TAG_LIVE_MAP` matches `primary` 1-to-1 and track drained vs pending mappings.
        let mut live_map_count = 0usize;
        let mut vectors_by_node: FxHashMap<u32, Vec<(EntityKey, u32, u64)>> = FxHashMap::default();
        let mut expected_pending: FxHashMap<(EntityKey, u32), u64> = FxHashMap::default();
        {
            let mut cur = txn.cursor(db)?;
            let mut step = cur.seek_ge(&[TAG_LIVE_MAP])?;
            while let Some((k, v)) = step {
                if k.first() != Some(&TAG_LIVE_MAP) {
                    break;
                }
                live_map_count += 1;
                if k.len() != 13 {
                    push_mismatch(&mut mismatches, "corrupt live_map key".into());
                    step = cur.next()?;
                    continue;
                }
                let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
                let chunk = u32::from_be_bytes(k[9..13].try_into().expect("4"));
                let lm = match LiveMapping::decode(&v) {
                    Ok(lm) => lm,
                    Err(e) => {
                        push_mismatch(&mut mismatches, format!("corrupt live_map value: {}", e.message));
                        step = cur.next()?;
                        continue;
                    }
                };
                if primary.get(&(ek, chunk)) != Some(&lm.vec_gen) {
                    push_mismatch(&mut mismatches, format!("live_map generation mismatch for ({ek:?}, {chunk})"));
                }
                if let Some(nid) = lm.node_id {
                    vectors_by_node.entry(nid).or_default().push((ek, chunk, lm.vec_gen));
                } else {
                    expected_pending.insert((ek, chunk), lm.vec_gen);
                }
                if mismatches.len() >= MAX_MISMATCHES {
                    return Ok(mismatches);
                }
                step = cur.next()?;
            }
        }

        if live_map_count != primary.len() {
            push_mismatch(
                &mut mismatches,
                format!("live_map count {live_map_count} != primary embeddings count {}", primary.len()),
            );
        }

        // Vectors listed on shared nodes, and the live count each of those nodes records.
        let mut member_entry_count = 0u64;
        let mut members_by_node: FxHashMap<u32, Vec<(EntityKey, u32, u64)>> = FxHashMap::default();
        let mut member_counts: FxHashMap<u32, u32> = FxHashMap::default();
        {
            let mut cur = txn.cursor(db)?;
            let mut step = cur.seek_ge(&[TAG_MEMBERS])?;
            while let Some((k, v)) = step {
                if k.first() != Some(&TAG_MEMBERS) {
                    break;
                }
                member_entry_count += 1;
                if k.len() == 5 {
                    let nid = u32::from_be_bytes(k[1..5].try_into().expect("4"));
                    match decode_u32(&v) {
                        Ok(count) => {
                            member_counts.insert(nid, count);
                        }
                        Err(e) => push_mismatch(&mut mismatches, format!("HNSW node {nid}: {}", e.message)),
                    }
                } else {
                    match (decode_member_key(&k), <[u8; 8]>::try_from(v.as_ref())) {
                        (Ok((nid, ek, chunk)), Ok(vec_gen)) => {
                            members_by_node.entry(nid).or_default().push((ek, chunk, u64::from_le_bytes(vec_gen)));
                        }
                        _ => push_mismatch(&mut mismatches, "corrupt hnsw member entry".into()),
                    }
                }
                if mismatches.len() >= MAX_MISMATCHES {
                    return Ok(mismatches);
                }
                step = cur.next()?;
            }
        }

        // 3. Scan every `TAG_NODES` entry: validate payload/quantization/level/degree/self-loops,
        //    live/dead counts, neighbor target existence & layer bounds, and entry-point reachability.
        let mut all_node_levels: FxHashMap<u32, u8> = FxHashMap::default();
        let mut all_neighbors: FxHashMap<u32, Vec<Vec<u32>>> = FxHashMap::default();
        let mut tree_links: FxHashMap<u32, (Option<u32>, u8)> = FxHashMap::default();
        let mut shared_nodes: FxHashSet<u32> = FxHashSet::default();
        let mut node_entry_count = 0u64;
        let mut actual_live_nodes = 0u64;
        let mut actual_dead_nodes = 0u64;
        let mut expected_vec_buf: Vec<u8> = Vec::new();
        let mut actual_vec_buf: Vec<u8> = Vec::new();
        {
            let mut cur = txn.cursor(db)?;
            let mut step = cur.seek_ge(&[TAG_NODES])?;
            while let Some((k, v)) = step {
                if k.first() != Some(&TAG_NODES) {
                    break;
                }
                if k.len() != 5 {
                    push_mismatch(&mut mismatches, format!("corrupt HNSW node key len {}", k.len()));
                    return Ok(mismatches);
                }
                node_entry_count += 1;
                let nid = u32::from_be_bytes(k[1..5].try_into().expect("4"));
                if nid >= meta.next_node_id {
                    push_mismatch(
                        &mut mismatches,
                        format!("HNSW node {nid} >= meta.next_node_id {}", meta.next_node_id),
                    );
                }
                let node = match PackedHnswNode::decode(&v, dims) {
                    Ok(n) => n,
                    Err(e) => {
                        push_mismatch(&mut mismatches, format!("corrupt HNSW node {nid}: {}", e.message));
                        if mismatches.len() >= MAX_MISMATCHES {
                            return Ok(mismatches);
                        }
                        step = cur.next()?;
                        continue;
                    }
                };
                if node.vec_gen >= meta.next_vec_gen {
                    push_mismatch(
                        &mut mismatches,
                        format!("HNSW node {nid} vec_gen {} >= meta.next_vec_gen {}", node.vec_gen, meta.next_vec_gen),
                    );
                }
                let quant_matches = matches!(
                    (&node.vec, meta.quantization),
                    (QuantVec::Sq8 { .. }, Quantization::Sq8)
                        | (QuantVec::Sq4 { .. }, Quantization::Sq4)
                        | (QuantVec::F16(_), Quantization::F16)
                        | (QuantVec::F32(_), Quantization::F32)
                );
                if !quant_matches {
                    push_mismatch(&mut mismatches, format!("HNSW node {nid} quantization mismatch"));
                }
                if node.level > meta.max_level {
                    push_mismatch(
                        &mut mismatches,
                        format!("HNSW node {nid} level {} > meta.max_level {}", node.level, meta.max_level),
                    );
                }
                actual_vec_buf.clear();
                node.vec.encode(&mut actual_vec_buf);
                match txn.get(db, &vec_key(&node.vec))? {
                    Some(raw) if decode_u32(&raw).ok() == Some(nid) => {}
                    _ => push_mismatch(&mut mismatches, format!("HNSW node {nid} cannot be found by its vector")),
                }
                let vectors = vectors_by_node.get(&nid).map_or(&[][..], Vec::as_slice);
                let lists_its_vectors = if node.shared {
                    shared_nodes.insert(nid);
                    let members = members_by_node.get(&nid).map_or(&[][..], Vec::as_slice);
                    members == vectors && member_counts.get(&nid).is_some_and(|&n| n as usize == vectors.len())
                } else {
                    vectors.is_empty() || *vectors == [(node.entity, node.chunk, node.vec_gen)]
                };
                if !lists_its_vectors {
                    push_mismatch(&mut mismatches, format!("HNSW node {nid} metadata mismatch for {vectors:?}"));
                }
                if vectors.is_empty() {
                    actual_dead_nodes += 1;
                } else {
                    actual_live_nodes += 1;
                }
                for &(ek, chunk, _) in vectors {
                    let Some(raw_emb) = txn.get(dbs.embeddings, &primary_emb_key(def.id, ek, chunk))? else {
                        continue;
                    };
                    match decode_primary_emb(&raw_emb, dims) {
                        Ok((_, primary_vec)) => {
                            expected_vec_buf.clear();
                            graph_vec(&primary_vec, meta.quantization).encode(&mut expected_vec_buf);
                            if actual_vec_buf != expected_vec_buf {
                                push_mismatch(
                                    &mut mismatches,
                                    format!("HNSW node {nid} stored vector mismatch for ({ek:?}, {chunk})"),
                                );
                            }
                        }
                        Err(e) => {
                            push_mismatch(
                                &mut mismatches,
                                format!("corrupt primary embedding ({ek:?}, {chunk}): {}", e.message),
                            );
                        }
                    }
                }
                for (l, layer) in node.neighbors.iter().enumerate() {
                    let max_deg = if l == 0 { HNSW_M0 } else { HNSW_M };
                    if layer.len() > max_deg {
                        push_mismatch(
                            &mut mismatches,
                            format!("HNSW node {nid} layer {l} degree {} exceeds cap {max_deg}", layer.len()),
                        );
                    }
                    let mut seen_nb = FxHashSet::default();
                    for &nb in layer {
                        if nb == nid {
                            push_mismatch(&mut mismatches, format!("HNSW node {nid} has self-loop at layer {l}"));
                        }
                        if !seen_nb.insert(nb) {
                            push_mismatch(
                                &mut mismatches,
                                format!("HNSW node {nid} has duplicate neighbor {nb} at layer {l}"),
                            );
                        }
                    }
                }
                all_node_levels.insert(nid, node.level);
                tree_links.insert(nid, (node.parent, node.children));
                all_neighbors.insert(nid, node.neighbors);
                if mismatches.len() >= MAX_MISMATCHES {
                    return Ok(mismatches);
                }
                step = cur.next()?;
            }
        }

        // Verify every live_map node_id actually existed in TAG_NODES, and that only shared nodes have members.
        for (&nid, vectors) in &vectors_by_node {
            if !all_node_levels.contains_key(&nid) {
                push_mismatch(&mut mismatches, format!("live_map {vectors:?} points to missing HNSW node {nid}"));
            }
        }
        for nid in members_by_node.keys().chain(member_counts.keys()) {
            if !shared_nodes.contains(nid) {
                push_mismatch(&mut mismatches, format!("members recorded for HNSW node {nid}, which is not shared"));
            }
        }
        let actual_live_vectors = vectors_by_node.values().map(Vec::len).sum::<usize>() as u64;
        if actual_live_vectors != meta.live_vectors {
            push_mismatch(
                &mut mismatches,
                format!("meta.live_vectors {} != actual live vectors {actual_live_vectors}", meta.live_vectors),
            );
        }
        if actual_live_nodes != meta.live_nodes {
            push_mismatch(
                &mut mismatches,
                format!("meta.live_nodes {} != actual live nodes {actual_live_nodes}", meta.live_nodes),
            );
        }
        if actual_dead_nodes != meta.dead_nodes {
            push_mismatch(
                &mut mismatches,
                format!("meta.dead_nodes {} != actual dead nodes {actual_dead_nodes}", meta.dead_nodes),
            );
        }

        // Verify all neighbor pointers resolve to existing nodes with `target_level >= layer`.
        'edges: for (&nid, layers) in &all_neighbors {
            for (l, layer) in layers.iter().enumerate() {
                for &nb in layer {
                    match all_node_levels.get(&nb) {
                        None => push_mismatch(
                            &mut mismatches,
                            format!("HNSW node {nid} layer {l} has dangling neighbor {nb}"),
                        ),
                        Some(&nb_level) if (nb_level as usize) < l => push_mismatch(
                            &mut mismatches,
                            format!("HNSW node {nid} layer {l} points to neighbor {nb} with level {nb_level}"),
                        ),
                        Some(_) => {}
                    }
                    if mismatches.len() >= MAX_MISMATCHES {
                        break 'edges;
                    }
                }
            }
        }

        // Verify the entry point and that search can reach every node from it. `insert_hnsw_node` gives every node but
        // the first a parent on layer 0, and pruning keeps that edge in both directions, so following layer-0
        // edges the way they point must reach the whole graph.
        match meta.entry_point {
            None => {
                if !all_node_levels.is_empty() {
                    push_mismatch(
                        &mut mismatches,
                        format!("meta.entry_point is None but {} HNSW nodes exist", all_node_levels.len()),
                    );
                }
            }
            Some(ep) => match all_node_levels.get(&ep) {
                None => push_mismatch(&mut mismatches, format!("meta.entry_point {ep} missing from TAG_NODES")),
                Some(&ep_level) => {
                    if ep_level != meta.max_level {
                        push_mismatch(
                            &mut mismatches,
                            format!("meta.entry_point {ep} level {ep_level} != meta.max_level {}", meta.max_level),
                        );
                    }
                    let layer0 = |nid: u32| all_neighbors.get(&nid).and_then(|layers| layers.first());
                    let linked = |from: u32, to: u32| layer0(from).is_some_and(|layer| layer.contains(&to));
                    let mut child_counts: FxHashMap<u32, usize> = FxHashMap::default();
                    let mut roots = 0usize;
                    for (&nid, &(parent, _)) in &tree_links {
                        let Some(parent) = parent else {
                            roots += 1;
                            continue;
                        };
                        *child_counts.entry(parent).or_default() += 1;
                        if !linked(nid, parent) || !linked(parent, nid) {
                            push_mismatch(
                                &mut mismatches,
                                format!("HNSW node {nid} and its parent {parent} are not linked both ways"),
                            );
                        }
                    }
                    if roots != 1 {
                        push_mismatch(&mut mismatches, format!("HNSW spanning tree has {roots} roots"));
                    }
                    for (&nid, &(_, children)) in &tree_links {
                        let actual = child_counts.get(&nid).copied().unwrap_or(0);
                        if actual != children as usize {
                            push_mismatch(
                                &mut mismatches,
                                format!("HNSW node {nid} records {children} children but has {actual}"),
                            );
                        }
                    }
                    let mut visited: FxHashSet<u32> = FxHashSet::default();
                    let mut stack = vec![ep];
                    visited.insert(ep);
                    while let Some(u) = stack.pop() {
                        for &v in layer0(u).into_iter().flatten() {
                            if all_node_levels.contains_key(&v) && visited.insert(v) {
                                stack.push(v);
                            }
                        }
                    }
                    if visited.len() < all_node_levels.len() {
                        push_mismatch(
                            &mut mismatches,
                            format!(
                                "HNSW graph has {} node(s) unreachable from entry_point {ep}",
                                all_node_levels.len() - visited.len()
                            ),
                        );
                    }
                }
            },
        }

        // 4. Scan ALL `TAG_PENDING` entries and verify exact parity with `meta.pending_count` and `TAG_LIVE_MAP`.
        let mut actual_pending_count = 0u64;
        let mut seen_pending_upserts: FxHashSet<(EntityKey, u32)> = FxHashSet::default();
        {
            let mut cur = txn.cursor(db)?;
            let mut step = cur.seek_ge(&[TAG_PENDING])?;
            while let Some((k, v)) = step {
                if k.first() != Some(&TAG_PENDING) {
                    break;
                }
                actual_pending_count += 1;
                if k.len() != 13 {
                    push_mismatch(&mut mismatches, format!("corrupt vec_pending key len {}", k.len()));
                    step = cur.next()?;
                    continue;
                }
                let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
                let chunk = u32::from_be_bytes(k[9..13].try_into().expect("4"));
                match PendingUpsert::decode(&v) {
                    Ok(PendingUpsert(gen_id)) => {
                        if expected_pending.get(&(ek, chunk)) != Some(&gen_id) {
                            push_mismatch(
                                &mut mismatches,
                                format!("vec_pending upsert ({ek:?}, {chunk}, gen={gen_id}) does not match live_map"),
                            );
                        } else {
                            seen_pending_upserts.insert((ek, chunk));
                        }
                    }
                    Err(e) => {
                        push_mismatch(&mut mismatches, format!("corrupt vec_pending value: {}", e.message));
                    }
                }
                if mismatches.len() >= MAX_MISMATCHES {
                    return Ok(mismatches);
                }
                step = cur.next()?;
            }
        }
        for &(ek, chunk) in expected_pending.keys() {
            if !seen_pending_upserts.contains(&(ek, chunk)) {
                push_mismatch(&mut mismatches, format!("un-drained vector ({ek:?}, {chunk}) missing from vec_pending"));
                if mismatches.len() >= MAX_MISMATCHES {
                    break;
                }
            }
        }
        if actual_pending_count != meta.pending_count {
            push_mismatch(
                &mut mismatches,
                format!("meta.pending_count {} != actual pending entries {actual_pending_count}", meta.pending_count),
            );
        }

        // 5. Reject any unknown table tags (> TAG_MEMBERS) and verify total sub-DB entry count matches the entries
        //    accounted for above plus one vector key per node (catching stray keys under valid tags too).
        {
            let mut cur = txn.cursor(db)?;
            if let Some((k, _)) = cur.seek_ge(&[TAG_MEMBERS + 1])? {
                push_mismatch(&mut mismatches, format!("unknown HNSW table tag 0x{:02x}", k[0]));
            }
        }
        let vec_key_count = node_entry_count;
        let expected_entries = has_meta
            + node_entry_count
            + vec_key_count
            + member_entry_count
            + actual_pending_count
            + live_map_count as u64;
        let actual_entries = txn.entries(db)?;
        if actual_entries != expected_entries {
            push_mismatch(
                &mut mismatches,
                format!("HNSW sub-DB entry count {actual_entries} != expected {expected_entries} (stray keys)"),
            );
        }

        Ok(mismatches)
    }
}
