use super::*;

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Compiles and installs a new schema and drops the trees of retired indexes.
    ///
    /// Embeddings are never deleted here: they are caller data that elmdb cannot recompute. A vector
    /// index that only changes its fields or quantization is rebuilt over them. The embeddings of an
    /// index that is dropped, or whose type is archived, stay in [`CompiledSchema::retained_vectors`]
    /// until a matching index returns, a source field changes, or the entity is destroyed.
    ///
    /// A field that takes over the name of undeclared values adopts them, or the change is refused.
    pub fn set_schema(&self, raw: &RawSchema) -> Result<(Arc<CompiledSchema>, SchemaDiff)> {
        self.apply_schema_evolution(false, |_| Ok(raw.clone()))
    }

    /// Monotonically merges `partial` into the active schema in one atomic write transaction,
    /// preserving all omitted types, fields, indexes, and relations untouched while refusing
    /// incompatible re-declarations with `INVALID_SCHEMA`. Identical re-declarations are an
    /// idempotent zero-write no-op (no epoch bump, no commit, no fsync).
    pub fn declare_schema(&self, partial: &RawSchema) -> Result<(Arc<CompiledSchema>, SchemaDiff)> {
        self.apply_schema_evolution(true, |cur| crate::catalog::merge_additive_schema(cur, partial))
    }

    // A type that returns can be renamed before the next write. Bind the ID
    // as soon as we observe the declaration, including a sibling's declaration.
    fn resolve_hook_filters(&self, schema: &CompiledSchema) {
        for hook in &mut self.hooks.lock().hooks {
            hook.filter.resolve(schema);
        }
    }

    pub(super) fn apply_schema_evolution(
        &self,
        allow_noop: bool,
        build_raw: impl Fn(&CompiledSchema) -> Result<RawSchema>,
    ) -> Result<(Arc<CompiledSchema>, SchemaDiff)> {
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        let cur_schema = load_schema(&*txn, &self.dbs)?;
        let raw = build_raw(&cur_schema)?;
        if allow_noop && raw == cur_schema.to_raw_schema() {
            drop(txn);
            self.resolve_hook_filters(&cur_schema);
            return Ok((Arc::new(cur_schema), SchemaDiff::default()));
        }
        let (mut compiled, diff) = CompiledSchema::compile(&raw, Some(&cur_schema))?;
        let retained = std::mem::take(&mut compiled.retained_vectors);
        for def in retained {
            if has_embeddings(&*txn, &self.dbs, &def)? {
                compiled.retained_vectors.push(def);
            }
        }
        // Every index on such a field is new in this change, so it is built from the adopted values.
        adopt_undeclared_values(&mut *txn, &self.dbs, &cur_schema, &compiled, |_, _| Ok(()))?;
        validate_schema_tightening(&*txn, &self.dbs, &cur_schema, &compiled)?;

        // Drop any orphaned staging trees and retired index trees cleanly.
        reclaim_staging_trees(&mut *txn, &self.dbs, &compiled)?;
        for tree in &diff.retired_trees {
            let _ = txn.drop_subdb(tree)?;
        }
        // Pre-open all active index trees at root write txn so readers see their handles immediately.
        for def in &compiled.indexes {
            let _ = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        }

        self.projections.on_schema_change(&mut *txn, &compiled, &self.dbs, &diff)?;

        let seq = self.next_commit_seq(&*txn)?;
        persist_schema(&mut *txn, &self.dbs, &compiled, seq)?;
        txn.commit()?;

        self.resolve_hook_filters(&compiled);
        let arc = Arc::new(compiled);
        self.publish_schema_monotonic(Arc::clone(&arc));
        Ok((arc, diff))
    }

    /// Renames a field in the catalog. Its values and indexes stay in place.
    ///
    /// On a type that accepts undeclared fields, entities may already store a value under `new_field`.
    /// The renamed field adopts it, or the rename is refused when the entity has a value in both.
    pub fn rename_field(&self, type_name: &str, old_field: &str, new_field: &str) -> Result<Arc<CompiledSchema>> {
        self.apply_schema_rename(|schema| schema.rename_field(type_name, old_field, new_field))
    }

    /// O(1) metadata rename of a relation kind (0 edges rewritten).
    pub fn rename_relation(&self, old_rel: &str, new_rel: &str) -> Result<Arc<CompiledSchema>> {
        self.apply_schema_rename(|schema| schema.rename_relation(old_rel, new_rel))
    }

    /// O(1) metadata rename of a type (external IDs stay immutable by default; optional `rewrite_ids`
    /// rewrites `<old>-<suffix>` prefixes in `ext_id` and `PackedRow` headers only).
    pub fn rename_type(&self, old_type: &str, new_type: &str, rewrite_ids: bool) -> Result<Arc<CompiledSchema>> {
        self.rename_type_with_before_commit(old_type, new_type, rewrite_ids, |_, _, _, _| Ok(()))
    }

    /// Like [`Self::rename_type`], invoking `before_commit(txn, commit_seq, type_id, &rewritten_pairs)`
    /// inside the same atomic write transaction (after persisting `next` and before `txn.commit()`)
    /// so `Database::rename_type` can emit `TREE_FEED` entries for rewritten `<old>-<suffix>` IDs.
    pub fn rename_type_with_before_commit<F>(
        &self,
        old_type: &str,
        new_type: &str,
        rewrite_ids: bool,
        before_commit: F,
    ) -> Result<Arc<CompiledSchema>>
    where
        F: FnOnce(&mut S::RwTxn, u64, TypeId, &[(String, String)]) -> Result<()>,
    {
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        let cur_schema = load_schema(&*txn, &self.dbs)?;
        let cur_tdef = cur_schema
            .type_by_name(old_type)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{old_type}'")))?;
        let type_id = cur_tdef.id;
        let mut next = cur_schema.rename_type(old_type, new_type)?;
        self.resolve_hook_filters(&cur_schema);
        if let Some(catalog) = next.hook_catalog.as_mut()
            && catalog.owners.get(old_type) == Some(&None)
        {
            // Record only the first owner of a name eligible for a dormant
            // subscription. A sibling may observe neither declare nor rename.
            let catalog = Arc::make_mut(catalog);
            catalog.owners.insert(old_type.to_owned(), Some(type_id.0));
            let bytes = serde_json::to_vec(catalog).map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;
            txn.put(self.dbs.meta, elmdb_storage::hook_catalog::META_HOOK_CATALOG, &bytes)?;
        }
        let seq = self.next_commit_seq(&*txn)?;
        let now_ms = self.clock.now_ms();
        let mut rewritten_pairs: Vec<(String, String)> = Vec::new();

        if rewrite_ids {
            // Only `Value { store_ext_id: true }` and `Order { store_ext_id: true }` inspect row
            // fields when `changed_fields.is_empty() && !liveness_changed`; skip untouched > 4 KiB
            // zstd blobs on all other fields so `rename_type(..., true)` does 0 unnecessary blob reads/zstd.
            let mut unskippable = FieldMask::empty();
            for idx in &next.indexes {
                if idx.type_id != type_id {
                    continue;
                }
                match &idx.kind {
                    IndexKind::Value { fields, store_ext_id: true, include, .. } => {
                        for &fid in fields {
                            unskippable.insert(fid);
                        }
                        for &fid in include {
                            unskippable.insert(fid);
                        }
                    }
                    IndexKind::Order { field, store_ext_id: true, .. } => unskippable.insert(*field),
                    _ => {}
                }
            }

            let prefix = format!("{old_type}-");
            let keys = scan_type_keys(&*txn, &self.dbs, type_id)?;
            let mut rewritten_deltas: Vec<EntityDelta> = Vec::new();
            for key in keys {
                let raw = txn
                    .get(self.dbs.entities, &key.to_ne_bytes())?
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "type_list points to missing entity"))?
                    .to_vec();
                let (hdr, _) = decode_row_header(&raw)?;
                if let Some(suffix) = hdr.ext_id.strip_prefix(&prefix) {
                    let new_ext = format!("{new_type}-{suffix}");
                    let old_ext = hdr.ext_id;
                    if new_ext.len() > MAX_EXT_ID_BYTES {
                        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "rewritten external ID > 256 B"));
                    }
                    let (before_row, preserved_blobs) = decode_row_skipping_blobs(
                        &raw,
                        |fid, orig_len| {
                            orig_len > crate::row::INLINE_BLOB_THRESHOLD
                                && !unskippable.contains(fid)
                                && cur_tdef.field_by_id(fid).is_some_and(|fd| !fd.kind.contains_ref())
                        },
                        |fid| Ok(txn.get(self.dbs.blobs, &blob_key(key, fid))?.map(std::borrow::Cow::into_owned)),
                    )?;
                    let mut row = before_row.clone();
                    txn.del(self.dbs.ext_id, old_ext.as_bytes())?;
                    if !txn.put_no_overwrite(self.dbs.ext_id, new_ext.as_bytes(), &key.0.to_le_bytes())? {
                        return Err(ElmdbError::new(
                            ErrorCode::EntityAlreadyExists,
                            format!("rewritten ID '{new_ext}' collides with an existing entity"),
                        ));
                    }
                    row.header.ext_id = new_ext.clone();
                    row.header.updated_seq = seq;
                    row.header.updated_at_ms = now_ms;
                    let enc =
                        encode_row_with_reuse_preserving_blobs(&row, Some((&raw, &before_row)), &preserved_blobs)?;
                    debug_assert!(enc.blobs.is_empty(), "header-only rename never mutates or spills blobs");
                    txn.put(self.dbs.entities, &key.to_ne_bytes(), &enc.row_bytes)?;
                    rewritten_pairs.push((old_ext, new_ext));
                    rewritten_deltas.push(EntityDelta {
                        key,
                        type_id,
                        before: Some(before_row),
                        after: Some(row),
                        changed_fields: FieldMask::empty(),
                        liveness_changed: false,
                    });
                }
            }
            if !rewritten_deltas.is_empty() {
                self.projections.apply_deltas(&mut *txn, &next, &self.dbs, &rewritten_deltas, &[])?;
            }
        }

        persist_schema(&mut *txn, &self.dbs, &next, seq)?;
        before_commit(&mut *txn, seq, type_id, &rewritten_pairs)?;
        txn.commit()?;

        let arc = Arc::new(next);
        self.publish_schema_monotonic(Arc::clone(&arc));
        Ok(arc)
    }

    pub(super) fn apply_schema_rename<F>(&self, mut f: F) -> Result<Arc<CompiledSchema>>
    where
        F: FnMut(&CompiledSchema) -> Result<CompiledSchema>,
    {
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        let cur_schema = load_schema(&*txn, &self.dbs)?;
        let next = f(&cur_schema)?;
        adopt_undeclared_values(&mut *txn, &self.dbs, &cur_schema, &next, |txn, delta| {
            let delta = std::slice::from_ref(&delta);
            self.projections.apply_deltas(txn, &next, &self.dbs, delta, &[])?;
            retire_stale_retained_embeddings(txn, &self.dbs, &next, delta)
        })?;
        let seq = self.next_commit_seq(&*txn)?;
        persist_schema(&mut *txn, &self.dbs, &next, seq)?;
        txn.commit()?;
        let arc = Arc::new(next);
        self.publish_schema_monotonic(Arc::clone(&arc));
        Ok(arc)
    }

    pub fn publish_schema_monotonic(&self, schema: Arc<CompiledSchema>) {
        let mut state = self.schema_state.write();
        if schema.epoch > state.schema.epoch {
            state.schema = schema;
            state.verified_seq = Arc::new(AtomicU64::new(0));
        }
    }

    pub(super) fn record_verified_schema_seq(&self, schema_epoch: u64, txnid: u64) {
        if txnid == 0 {
            return;
        }
        let state = self.schema_state.read();
        if state.schema.epoch == schema_epoch {
            state.verified_seq.store(txnid, Ordering::Release);
        }
    }

    /// Acquires a write transaction and its exact matching `Arc<CompiledSchema>` with zero TOCTOU
    /// race and strict `L1 -> L2 -> L3` lock ordering (never holds L1 during the write transaction body!).
    pub(super) fn begin_write_with_fresh_schema(&self) -> Result<(EngineWriteTxn<S>, Arc<CompiledSchema>)> {
        self.begin_write_with_fresh_schema_mode(false)
    }

    pub(super) fn begin_write_with_fresh_schema_mode(
        &self,
        lazy: bool,
    ) -> Result<(EngineWriteTxn<S>, Arc<CompiledSchema>)> {
        {
            let guard = self.schema_state.read();
            let txn = if lazy { self.begin_lazy_write_txn()? } else { self.begin_write_txn()? };
            let disk_epoch = read_schema_epoch(&*txn, &self.dbs)?;
            // Keep schema_epoch in the tracked range on every lazy unit.
            // A verified base snapshot already has a matching dataset generation.
            // Hardwood checks its replacement fence again on writer upgrade.
            let verified = guard.verified_seq.load(Ordering::Acquire);
            if verified == 0 || txn.reads_from_seq() != Some(verified) {
                verify_dataset(&*txn, &self.dbs, &guard.schema)?;
            }
            if guard.schema.epoch == disk_epoch {
                let schema = Arc::clone(&guard.schema);
                drop(guard);
                return Ok((txn, schema));
            }
            // Drop L2 before taking L1.write() to uphold strict L1 -> L2 -> L3 order.
        }
        let mut state = self.schema_state.write();
        let txn = if lazy { self.begin_lazy_write_txn()? } else { self.begin_write_txn()? };
        let disk_epoch = read_schema_epoch(&*txn, &self.dbs)?;
        verify_dataset(&*txn, &self.dbs, &state.schema)?;
        if disk_epoch <= state.schema.epoch {
            let schema = Arc::clone(&state.schema);
            drop(state);
            return Ok((txn, schema));
        }
        let schema = load_schema(&*txn, &self.dbs)?;
        state.schema = Arc::new(schema);
        state.verified_seq = Arc::new(AtomicU64::new(0));
        let published = Arc::clone(&state.schema);
        drop(state);
        Ok((txn, published))
    }

    /// Atomically rebuilds or compacts an index into a fresh generation tree (`idx/<id>/<gen+1>`),
    /// flips the index's active `tree_gen` in `meta`, and drops the retired tree cleanly.
    pub fn swap_index_tree<T, F>(&self, index_id: IndexId, mut f: F) -> Result<(T, MaintReceipt)>
    where
        F: FnMut(
            &mut S::RwTxn,
            &CompiledSchema,
            &SystemDbs,
            SubDbHandle, // current active sub-DB
            SubDbHandle, // clean staging sub-DB
        ) -> Result<T>,
    {
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        let mut schema = load_schema(&*txn, &self.dbs)?;
        reclaim_staging_trees(&mut *txn, &self.dbs, &schema)?;
        let idx_pos = schema
            .indexes
            .iter()
            .position(|i| i.id == index_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
        let old_name = schema.indexes[idx_pos].tree_name();
        let staging_gen = schema.indexes[idx_pos]
            .tree_gen
            .checked_add(1)
            .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "index tree generation overflow"))?;
        let staging_name = index_tree_name(index_id, staging_gen);
        let old_db = txn.open_subdb(&old_name, DbFlags::DEFAULT)?;
        let _ = txn.drop_subdb(&staging_name)?;
        let staging_db = txn.open_subdb(&staging_name, DbFlags::DEFAULT)?;

        let out = f(&mut *txn, &schema, &self.dbs, old_db, staging_db)?;

        // Flip active generation -> staging and drop the retired tree cleanly.
        schema.indexes[idx_pos].tree_gen = staging_gen;
        schema.epoch = schema.epoch.saturating_add(1);
        let _ = txn.drop_subdb(&old_name)?;

        let seq = self.next_commit_seq(&*txn)?;
        let maint_seq = bump_maint_seq(&mut *txn, &self.dbs)?;
        persist_schema(&mut *txn, &self.dbs, &schema, seq)?;
        let schema_epoch = schema.epoch;
        let receipt = txn.commit()?;
        self.publish_schema_monotonic(Arc::new(schema));
        Ok((out, MaintReceipt { seq, schema_epoch, maint_seq, receipt }))
    }

    /// Rebuilds an index into an invisible generation staging tree (`idx/<id>/<gen+1>`) in bounded
    /// `chunk_size` entity commits before atomically flipping `tree_gen` on the final commit.
    ///
    /// Records the staging tree name in `meta["staging_trees"]` inside the first commit so any
    /// crash mid-rebuild is automatically reclaimed on the next writable open, schema evolution,
    /// or rebuild (zero leaked staging trees!).
    pub fn swap_index_tree_chunked<Init, Chunk, Finish>(
        &self,
        index_id: IndexId,
        chunk_size: usize,
        mut init: Init,
        mut chunk: Chunk,
        mut finish: Finish,
    ) -> Result<MaintReceipt>
    where
        Init: FnMut(&mut S::RwTxn, &CompiledSchema, &SystemDbs, &crate::IndexDef, SubDbHandle) -> Result<()>,
        Chunk: FnMut(
            &mut S::RwTxn,
            &CompiledSchema,
            &SystemDbs,
            &crate::IndexDef,
            SubDbHandle,
            &[EntityKey],
        ) -> Result<()>,
        Finish: FnMut(&mut S::RwTxn, &SystemDbs, IndexId) -> Result<()>,
    {
        if chunk_size == 0 {
            let ((), mr) = self.swap_index_tree(index_id, |txn, schema, dbs, _old_db, staging_db| {
                let def = schema.index_by_id(index_id).ok_or_else(|| {
                    ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0))
                })?;
                init(txn, schema, dbs, def, staging_db)?;
                let keys = scan_type_keys(txn, dbs, def.type_id)?;
                chunk(txn, schema, dbs, def, staging_db, &keys)?;
                finish(txn, dbs, index_id)
            })?;
            return Ok(mr);
        }

        if self.read_only {
            return Err(StorageError::ReadOnly.into());
        }
        // Hold no writer lock between chunks. Only orphan reclamation on open
        // needs to know that this builder is still alive.
        let _lease = self.store.staging_lease()?;

        // The staging list has a single owner. Tree names can repeat after reclamation,
        // so pair the list with a monotonically increasing attempt in the same write.
        const OWNER: &[u8] = b"staging_attempt";
        let cleanup_staging = |staging_name: &str, attempt: u64| {
            if let Ok((mut txn, _)) = self.begin_write_with_fresh_schema() {
                if read_generation(&*txn, &self.dbs, OWNER).ok() != Some(attempt) {
                    return;
                }
                if txn.mark_maintains().is_err() {
                    return;
                }
                let Ok(schema) = load_schema(&*txn, &self.dbs) else {
                    return;
                };
                let Ok(mut staged) = read_staging_trees(&*txn, &self.dbs) else {
                    return;
                };
                // Only drop `staging_name` if it is STILL registered as our staging tree AND is NOT
                // a live active index tree (protects against a concurrent `swap_index_tree` that
                // reclaimed our staging tree and promoted the same generation name as live!).
                let is_tracked_staging = staged.iter().any(|t| t == staging_name);
                let is_live_index = schema.indexes.iter().any(|i| i.tree_name() == staging_name);
                if is_tracked_staging {
                    if !is_live_index && txn.drop_subdb(staging_name).is_err() {
                        // Keep the registration so a later open can retry.
                        return;
                    }
                    staged.retain(|t| t != staging_name);
                    if write_staging_trees(&mut *txn, &self.dbs, &staged).is_ok() {
                        let _ = txn.commit();
                    }
                }
            }
        };

        for _attempt in 0..3 {
            // 1. Reclaim any prior orphaned staging trees, register the new staging tree in `meta`,
            //    and run index initialization (e.g. order collator stamp).
            let (staging_gen, staging_name, type_id, base_commit_seq, base_schema_epoch, attempt) = {
                let (mut txn, _) = self.begin_write_with_fresh_schema()?;
                txn.mark_maintains()?;
                let schema = load_schema(&*txn, &self.dbs)?;
                reclaim_staging_trees(&mut *txn, &self.dbs, &schema)?;
                let idx_pos = schema.indexes.iter().position(|i| i.id == index_id).ok_or_else(|| {
                    ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0))
                })?;
                let def = &schema.indexes[idx_pos];
                let type_id = def.type_id;
                let staging_gen = def
                    .tree_gen
                    .checked_add(1)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "index tree generation overflow"))?;
                let staging_name = index_tree_name(index_id, staging_gen);
                let _ = txn.drop_subdb(&staging_name)?;
                let staging_db = txn.open_subdb(&staging_name, DbFlags::DEFAULT)?;
                init(&mut *txn, &schema, &self.dbs, def, staging_db)?;
                let base_commit_seq = read_commit_seq(&*txn, &self.dbs)?;
                let base_schema_epoch = schema.epoch;
                let attempt = read_generation(&*txn, &self.dbs, OWNER)?
                    .checked_add(1)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "staging attempt overflow"))?;
                txn.put(self.dbs.meta, OWNER, &attempt.to_be_bytes())?;
                write_staging_trees(&mut *txn, &self.dbs, std::slice::from_ref(&staging_name))?;
                txn.commit()?;
                (staging_gen, staging_name, type_id, base_commit_seq, base_schema_epoch, attempt)
            };

            // 2. Populate `staging_name` in bounded chunks, swapping atomically on the final chunk.
            let mut after: Option<EntityKey> = None;
            loop {
                let (mut txn, _) = match self.begin_write_with_fresh_schema() {
                    Ok(pair) => pair,
                    Err(err) => {
                        cleanup_staging(&staging_name, attempt);
                        return Err(err);
                    }
                };
                let cur_commit_seq = match read_commit_seq(&*txn, &self.dbs) {
                    Ok(s) => s,
                    Err(err) => {
                        drop(txn);
                        cleanup_staging(&staging_name, attempt);
                        return Err(err);
                    }
                };
                let cur_schema_epoch = match read_schema_epoch(&*txn, &self.dbs) {
                    Ok(e) => e,
                    Err(err) => {
                        drop(txn);
                        cleanup_staging(&staging_name, attempt);
                        return Err(err);
                    }
                };
                if (cur_commit_seq, cur_schema_epoch) != (base_commit_seq, base_schema_epoch) {
                    drop(txn);
                    cleanup_staging(&staging_name, attempt);
                    break;
                }
                // Verify our staging tree was NOT reclaimed mid-rebuild by a concurrent writable
                // opener or sibling chunked rebuild (which commit without bumping `commit_seq` / `schema_epoch`).
                let staged_now = match read_staging_trees(&*txn, &self.dbs) {
                    Ok(s) => s,
                    Err(err) => {
                        drop(txn);
                        cleanup_staging(&staging_name, attempt);
                        return Err(err);
                    }
                };
                if read_generation(&*txn, &self.dbs, OWNER)? != attempt
                    || !staged_now.iter().any(|t| t == &staging_name)
                {
                    drop(txn);
                    break;
                }
                let mut schema = match load_schema(&*txn, &self.dbs) {
                    Ok(s) => s,
                    Err(err) => {
                        drop(txn);
                        cleanup_staging(&staging_name, attempt);
                        return Err(err);
                    }
                };
                let Some(idx_pos) = schema.indexes.iter().position(|i| i.id == index_id) else {
                    drop(txn);
                    cleanup_staging(&staging_name, attempt);
                    return Err(ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)));
                };
                // Use `open_subdb_existing` (NEVER `open_subdb`) so a dropped staging tree is
                // detected and retried rather than silently recreated empty!
                let staging_db = match txn.open_subdb_existing(&staging_name, DbFlags::DEFAULT) {
                    Ok(Some(db)) => db,
                    Ok(None) => {
                        drop(txn);
                        break;
                    }
                    Err(err) => {
                        drop(txn);
                        cleanup_staging(&staging_name, attempt);
                        return Err(err.into());
                    }
                };
                let keys = match scan_type_keys_in_range(&*txn, &self.dbs, type_id, after, None, chunk_size + 1) {
                    Ok(k) => k,
                    Err(err) => {
                        drop(txn);
                        cleanup_staging(&staging_name, attempt);
                        return Err(err);
                    }
                };
                let has_more = keys.len() > chunk_size;
                let batch = if has_more { &keys[..chunk_size] } else { &keys[..] };
                if let Err(err) = chunk(&mut *txn, &schema, &self.dbs, &schema.indexes[idx_pos], staging_db, batch) {
                    drop(txn);
                    cleanup_staging(&staging_name, attempt);
                    return Err(err);
                }

                if has_more {
                    // Only intermediate staging chunks are invisible maintenance commits; the
                    // final swap commit (`has_more == false`) flips active `tree_gen` and bumps
                    // `schema.epoch` / `commit_seq` / `maint_seq`, so it must leave `maintains`
                    // unset to wake sibling `changed_elsewhere()` / `on_found_elsewhere`.
                    if let Err(err) = txn.mark_maintains() {
                        drop(txn);
                        cleanup_staging(&staging_name, attempt);
                        return Err(err.into());
                    }
                    after = batch.last().copied();
                    if let Err(err) = txn.commit() {
                        cleanup_staging(&staging_name, attempt);
                        return Err(err.into());
                    }
                } else {
                    // Final atomic swap commit: flip active `tree_gen`, clear staging list, drop old tree.
                    let old_name = schema.indexes[idx_pos].tree_name();
                    let finalize_res = (|| -> Result<(MaintReceipt, CompiledSchema)> {
                        schema.indexes[idx_pos].tree_gen = staging_gen;
                        schema.epoch = schema.epoch.saturating_add(1);
                        let _ = txn.drop_subdb(&old_name)?;
                        let mut staged = read_staging_trees(&*txn, &self.dbs)?;
                        staged.retain(|t| t != &staging_name);
                        write_staging_trees(&mut *txn, &self.dbs, &staged)?;
                        finish(&mut *txn, &self.dbs, index_id)?;

                        let seq = self.next_commit_seq(&*txn)?;
                        let maint_seq = bump_maint_seq(&mut *txn, &self.dbs)?;
                        persist_schema(&mut *txn, &self.dbs, &schema, seq)?;
                        let schema_epoch = schema.epoch;
                        let receipt = txn.commit()?;
                        Ok((MaintReceipt { seq, schema_epoch, maint_seq, receipt }, schema))
                    })();
                    match finalize_res {
                        Ok((mr, next_schema)) => {
                            self.publish_schema_monotonic(Arc::new(next_schema));
                            return Ok(mr);
                        }
                        Err(err) => {
                            cleanup_staging(&staging_name, attempt);
                            return Err(err);
                        }
                    }
                }
            }
        }

        // Contended fallback: single-transaction atomic ping-pong rebuild guarantees progress.
        let ((), mr) = self.swap_index_tree(index_id, |txn, schema, dbs, _old_db, staging_db| {
            let def = schema
                .index_by_id(index_id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown index id {}", index_id.0)))?;
            init(txn, schema, dbs, def, staging_db)?;
            let keys = scan_type_keys(txn, dbs, def.type_id)?;
            chunk(txn, schema, dbs, def, staging_db, &keys)?;
            finish(txn, dbs, index_id)
        })?;
        Ok(mr)
    }

    /// Runs a lock-order-safe maintenance write transaction (used by chunked index builders,
    /// `rebuild()`, vector drain, and ping-pong compaction) with zero schema-epoch TOCTOU
    /// and exact atomic `(seq, schema_epoch, maint_seq)` capture.
    pub fn run_maintenance_write<T, F>(&self, mut f: F) -> Result<(T, MaintReceipt)>
    where
        F: FnMut(&mut S::RwTxn, &Arc<CompiledSchema>, &SystemDbs) -> Result<T>,
    {
        let (mut txn, schema) = self.begin_write_with_fresh_schema()?;
        let out = f(&mut *txn, &schema, &self.dbs)?;
        let seq = read_commit_seq(&*txn, &self.dbs)?;
        let maint_seq = bump_maint_seq(&mut *txn, &self.dbs)?;
        let schema_epoch = schema.epoch;
        let receipt = txn.commit()?;
        Ok((out, MaintReceipt { seq, schema_epoch, maint_seq, receipt }))
    }

    /// Runs a conditional maintenance write transaction: if `f` returns `Ok(None)` (e.g. a concurrent
    /// drainer already finished the pending work), the transaction aborts cleanly without bumping
    /// `maint_seq` or committing.
    pub fn run_maintenance_write_opt<T, F>(&self, mut f: F) -> Result<Option<(T, MaintReceipt)>>
    where
        F: FnMut(&mut S::RwTxn, &Arc<CompiledSchema>, &SystemDbs) -> Result<Option<T>>,
    {
        let (mut txn, schema) = self.begin_write_with_fresh_schema()?;
        let Some(out) = f(&mut *txn, &schema, &self.dbs)? else {
            drop(txn);
            return Ok(None);
        };
        let seq = read_commit_seq(&*txn, &self.dbs)?;
        let maint_seq = bump_maint_seq(&mut *txn, &self.dbs)?;
        let schema_epoch = schema.epoch;
        let receipt = txn.commit()?;
        Ok(Some((out, MaintReceipt { seq, schema_epoch, maint_seq, receipt })))
    }
}

pub(super) fn kind_forbids_dangling_ref(kind: &FieldKind) -> bool {
    match kind {
        FieldKind::Ref { on_delete, .. } => matches!(on_delete, OnDeletePolicy::Restrict | OnDeletePolicy::SetNull),
        FieldKind::List(inner) => kind_forbids_dangling_ref(inner),
        _ => false,
    }
}

pub(super) fn value_has_dangling_ref(val: &CanonicalValue) -> bool {
    match val {
        CanonicalValue::DanglingRef(_) => true,
        CanonicalValue::Array(items) => items.iter().any(value_has_dangling_ref),
        CanonicalValue::Object(entries) => entries.iter().any(|(_, v)| value_has_dangling_ref(v)),
        _ => false,
    }
}

pub(super) fn cardinality_tightened(prev: Cardinality, next: Cardinality) -> bool {
    match (prev, next) {
        (a, b) if a == b => false,
        (_, Cardinality::ManyToMany) => false,
        _ => true,
    }
}

/// Validates tightened field and relation constraints against all existing primary rows and edges
/// before `Engine::set_schema` mutates or persists the new schema.
pub(super) fn validate_schema_tightening<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    prev: &CompiledSchema,
    next: &CompiledSchema,
) -> Result<()> {
    // 1. Validate tightened entity field constraints (required, non-null, Ref on_delete).
    for nt in next.types.iter().filter(|t| !t.archived) {
        let Some(pt) = prev.types.iter().find(|t| t.id == nt.id) else {
            continue;
        };
        let mut checks: Vec<(&FieldDef, bool, bool, bool)> = Vec::new();
        for nf in nt.fields().iter().filter(|f| !f.archived) {
            let pf = pt.fields().iter().find(|f| f.id == nf.id);
            let need_present = !nf.optional && (pt.archived || pf.is_none_or(|p| p.archived || p.optional));
            let need_non_null = !nf.nullable && (pt.archived || pf.is_none_or(|p| p.archived || p.nullable));
            // A stricter `onDelete` is a tightening. A type or field that returns with the policy it had
            // is not: its references only dangle because nothing guarded them while it was archived, and
            // refusing would make the pack impossible to reinstall. `check()` reports those references.
            let forbid_dangling =
                kind_forbids_dangling_ref(&nf.kind) && pf.is_some_and(|p| !kind_forbids_dangling_ref(&p.kind));
            if need_present || need_non_null || forbid_dangling {
                checks.push((nf, need_present, need_non_null, forbid_dangling));
            }
        }
        if checks.is_empty() {
            continue;
        }
        let keys = scan_type_keys(txn, dbs, nt.id)?;
        for key in keys {
            let Some(raw) = txn.get(dbs.entities, &key.to_ne_bytes())? else {
                continue;
            };
            let row =
                decode_row(&raw, |fid| Ok(txn.get(dbs.blobs, &blob_key(key, fid))?.map(std::borrow::Cow::into_owned)))?;
            for &(nf, need_present, need_non_null, forbid_dangling) in &checks {
                match row.fields.get(&nf.id) {
                    None => {
                        if need_present {
                            return Err(ElmdbError::new(
                                ErrorCode::ValidationFailed,
                                format!(
                                    "cannot tighten '{}.{}' to required: entity '{}' is missing the field",
                                    nt.name, nf.name, row.header.ext_id
                                ),
                            ));
                        }
                    }
                    Some(CanonicalValue::Null) => {
                        if need_non_null {
                            return Err(ElmdbError::new(
                                ErrorCode::ValidationFailed,
                                format!(
                                    "cannot tighten '{}.{}' to non-nullable: entity '{}' has null",
                                    nt.name, nf.name, row.header.ext_id
                                ),
                            ));
                        }
                    }
                    Some(val) => {
                        if forbid_dangling && value_has_dangling_ref(val) {
                            return Err(ElmdbError::new(
                                ErrorCode::ValidationFailed,
                                format!(
                                    "cannot tighten '{}.{}' onDelete: entity '{}' contains a dangling reference",
                                    nt.name, nf.name, row.header.ext_id
                                ),
                            ));
                        }
                    }
                }
            }
        }
    }

    // 2. Validate tightened relation constraints (cardinality, acyclic, endpoints, weighted).
    for nr in next.relations.iter().filter(|r| !r.archived) {
        let Some(pr) = prev.relations.iter().find(|r| r.id == nr.id) else {
            continue;
        };
        let check_card = cardinality_tightened(pr.cardinality, nr.cardinality);
        let check_acyclic = nr.acyclic && !pr.acyclic;
        let check_weighted = !nr.weighted && pr.weighted;
        let check_endpoints = !nr.endpoints.is_empty()
            && (pr.endpoints.is_empty() || pr.endpoints.iter().any(|ep| !nr.endpoints.contains(ep)));
        if !check_card && !check_acyclic && !check_weighted && !check_endpoints {
            continue;
        }
        let edges = scan_edges_by_kind(txn, dbs, nr.id)?;
        if edges.is_empty() {
            continue;
        }
        if check_weighted {
            for e in &edges {
                if !e.weight.is_finite() || e.weight != 1.0 {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!(
                            "cannot disable weights on relation '{}': existing edge has weight {}",
                            nr.name, e.weight
                        ),
                    ));
                }
            }
        }
        if check_endpoints {
            let mut type_cache: FxHashMap<EntityKey, TypeId> = FxHashMap::default();
            for e in &edges {
                let mut resolve_type = |k: EntityKey| -> Result<TypeId> {
                    if let Some(&tid) = type_cache.get(&k) {
                        return Ok(tid);
                    }
                    let raw = txn
                        .get(dbs.entities, &k.to_ne_bytes())?
                        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "edge references missing entity"))?;
                    let (hdr, _) = decode_row_header(&raw)?;
                    type_cache.insert(k, hdr.type_id);
                    Ok(hdr.type_id)
                };
                let src_ty = resolve_type(e.src)?;
                let dst_ty = resolve_type(e.dst)?;
                if !nr.endpoints.contains(&(src_ty, dst_ty)) {
                    return Err(ElmdbError::new(
                        ErrorCode::EndpointMismatch,
                        format!("cannot narrow endpoints of relation '{}': existing edge violates endpoints", nr.name),
                    ));
                }
            }
        }
        if check_card {
            let check_out = matches!(nr.cardinality, Cardinality::ManyToOne | Cardinality::OneToOne);
            let check_in = matches!(nr.cardinality, Cardinality::OneToMany | Cardinality::OneToOne);
            let mut seen_out: FxHashSet<EntityKey> = FxHashSet::default();
            let mut seen_in: FxHashSet<EntityKey> = FxHashSet::default();
            for e in &edges {
                if check_out && !seen_out.insert(e.src) {
                    return Err(ElmdbError::new(
                        ErrorCode::CardinalityViolation,
                        format!(
                            "cannot tighten relation '{}' cardinality: source has multiple outgoing edges",
                            nr.name
                        ),
                    ));
                }
                if check_in && !seen_in.insert(e.dst) {
                    return Err(ElmdbError::new(
                        ErrorCode::CardinalityViolation,
                        format!(
                            "cannot tighten relation '{}' cardinality: target has multiple incoming edges",
                            nr.name
                        ),
                    ));
                }
            }
        }
        if check_acyclic {
            let mut adj: FxHashMap<EntityKey, Vec<EntityKey>> = FxHashMap::default();
            let mut in_deg: FxHashMap<EntityKey, usize> = FxHashMap::default();
            for e in &edges {
                if e.src == e.dst {
                    return Err(ElmdbError::new(
                        ErrorCode::CycleDetected,
                        format!("cannot mark relation '{}' acyclic: existing self-loop found", nr.name),
                    ));
                }
                adj.entry(e.src).or_default().push(e.dst);
                in_deg.entry(e.src).or_insert(0);
                *in_deg.entry(e.dst).or_insert(0) += 1;
            }
            let mut queue: std::collections::VecDeque<EntityKey> =
                in_deg.iter().filter_map(|(&k, &deg)| (deg == 0).then_some(k)).collect();
            let mut visited = 0usize;
            while let Some(node) = queue.pop_front() {
                visited += 1;
                if let Some(nbrs) = adj.get(&node) {
                    for &nxt in nbrs {
                        if let Some(deg) = in_deg.get_mut(&nxt) {
                            *deg -= 1;
                            if *deg == 0 {
                                queue.push_back(nxt);
                            }
                        }
                    }
                }
            }
            if visited != in_deg.len() {
                return Err(ElmdbError::new(
                    ErrorCode::CycleDetected,
                    format!("cannot mark relation '{}' acyclic: existing cycle found", nr.name),
                ));
            }
        }
    }
    Ok(())
}
