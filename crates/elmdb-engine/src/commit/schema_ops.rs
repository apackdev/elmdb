use super::*;
use crate::row::DecodedFieldRef;

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Compiles and installs a new schema and drops the trees of retired indexes.
    ///
    /// Embeddings are never deleted here: they are caller data that elmdb cannot recompute. A vector
    /// index that only changes its fields or quantization is rebuilt over them. The embeddings of an
    /// index that is dropped, or whose type is archived, stay in [`CompiledSchema::retained_vectors`]
    /// until a matching index returns, a source field changes, or the entity is destroyed.
    ///
    /// A field that takes over the name of undeclared values adopts them, or the change is refused.
    ///
    /// [`CompiledSchema::compile`] says when a field may change its type. An archived type keeps its
    /// definition, and its short code reserved, until [`Self::release_archived_type`].
    ///
    /// Installing the schema that is already active writes nothing and keeps the epoch.
    pub fn set_schema(&self, raw: &RawSchema) -> Result<(Arc<CompiledSchema>, SchemaDiff)> {
        self.apply_schema_evolution(|_| {
            let mut raw = raw.clone();
            raw.drop_repeated_relations();
            Ok(raw)
        })
    }

    /// Monotonically merges `partial` into the active schema in one atomic write transaction,
    /// preserving all omitted types, fields, indexes, and relations untouched while refusing
    /// incompatible re-declarations with `INVALID_SCHEMA`. Identical re-declarations are an
    /// idempotent zero-write no-op (no epoch bump, no commit, no fsync).
    ///
    /// Archived types and fields follow the rule of [`Self::set_schema`], and like declared ones they
    /// are never made stricter here: values of an enum and targets of a ref are added to the old ones,
    /// and an optional or nullable field stays so.
    pub fn declare_schema(&self, partial: &RawSchema) -> Result<(Arc<CompiledSchema>, SchemaDiff)> {
        self.apply_schema_evolution(|cur| crate::catalog::merge_additive_schema(cur, partial))
    }

    /// Forgets the fields and the short code of an archived type that has no entities left, live or
    /// trashed, so that a later schema is free to choose them. This completes a purge of the type.
    ///
    /// Returns `None` and writes nothing when there is nothing to release: the type is active, still has
    /// entities, or was released before.
    pub fn release_archived_type(&self, type_name: &str) -> Result<Option<Arc<CompiledSchema>>> {
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        let mut schema = load_schema(&*txn, &self.dbs)?;
        let tdef = schema
            .types
            .iter_mut()
            .find(|tdef| tdef.name == type_name)
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")))?;
        let type_id = tdef.id;
        let mut released = tdef.clone();
        released.release_definition();
        if !tdef.archived
            || *tdef == released
            || !scan_type_keys_in_range(&*txn, &self.dbs, type_id, None, None, 1)?.is_empty()
        {
            return Ok(None);
        }
        tdef.release_definition();
        // Without entities there are no embeddings, and these definitions name the released fields.
        schema.retained_vectors.retain(|def| def.type_id != type_id);
        schema.epoch = schema.epoch.saturating_add(1);
        let seq = self.next_commit_seq(&*txn)?;
        persist_schema(&mut *txn, &self.dbs, &mut schema, seq)?;
        txn.commit()?;
        let schema = Arc::new(schema);
        self.publish_schema_monotonic(Arc::clone(&schema));
        Ok(Some(schema))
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
        build_raw: impl Fn(&CompiledSchema) -> Result<RawSchema>,
    ) -> Result<(Arc<CompiledSchema>, SchemaDiff)> {
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        let cur_schema = load_schema(&*txn, &self.dbs)?;
        let raw = build_raw(&cur_schema)?;
        if raw == cur_schema.to_raw_schema() {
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
        keep_archived_endpoints(&*txn, &self.dbs, &cur_schema, &mut compiled)?;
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
        persist_schema(&mut *txn, &self.dbs, &mut compiled, seq)?;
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
                    txn.remove(self.dbs.ext_id, old_ext.as_bytes())?;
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
                        before: Some(Arc::new(before_row)),
                        after: Some(Arc::new(row)),
                        changed_fields: FieldMask::empty(),
                        liveness_changed: false,
                    });
                }
            }
            if !rewritten_deltas.is_empty() {
                self.projections.apply_deltas(&mut *txn, &next, &self.dbs, &rewritten_deltas, &[])?;
            }
        }

        persist_schema(&mut *txn, &self.dbs, &mut next, seq)?;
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
        let mut next = f(&cur_schema)?;
        adopt_undeclared_values(&mut *txn, &self.dbs, &cur_schema, &next, |txn, delta| {
            let delta = std::slice::from_ref(&delta);
            self.projections.apply_deltas(txn, &next, &self.dbs, delta, &[])?;
            retire_stale_retained_embeddings(txn, &self.dbs, &next, delta)
        })?;
        let seq = self.next_commit_seq(&*txn)?;
        persist_schema(&mut *txn, &self.dbs, &mut next, seq)?;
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
        // An older one is there if a recovery lost the commit that made the one in use.
        if disk_epoch == state.schema.epoch {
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
        let maint = bump_maint_seq(&mut *txn, &self.dbs, seq)?;
        persist_schema(&mut *txn, &self.dbs, &mut schema, seq)?;
        let schema_epoch = schema.epoch;
        let receipt = txn.commit()?;
        self.publish_schema_monotonic(Arc::new(schema));
        Ok((out, MaintReceipt { seq, schema_epoch, maint, receipt }))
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
                        let maint = bump_maint_seq(&mut *txn, &self.dbs, seq)?;
                        persist_schema(&mut *txn, &self.dbs, &mut schema, seq)?;
                        let schema_epoch = schema.epoch;
                        let receipt = txn.commit()?;
                        Ok((MaintReceipt { seq, schema_epoch, maint, receipt }, schema))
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
        let written_as = self.next_commit_seq(&*txn)?;
        let maint = bump_maint_seq(&mut *txn, &self.dbs, written_as)?;
        let schema_epoch = schema.epoch;
        let receipt = txn.commit()?;
        Ok((out, MaintReceipt { seq, schema_epoch, maint, receipt }))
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
        let written_as = self.next_commit_seq(&*txn)?;
        let maint = bump_maint_seq(&mut *txn, &self.dbs, written_as)?;
        let schema_epoch = schema.epoch;
        let receipt = txn.commit()?;
        Ok(Some((out, MaintReceipt { seq, schema_epoch, maint, receipt })))
    }
}

pub(super) fn cardinality_tightened(prev: Cardinality, next: Cardinality) -> bool {
    match (prev, next) {
        (a, b) if a == b => false,
        (_, Cardinality::ManyToMany) => false,
        _ => true,
    }
}

/// Keeps the endpoints of edges to archived types when a relation stops accepting any endpoint. The new schema
/// cannot name such a type, and `compile` finds no pair to keep behind a wildcard.
fn keep_archived_endpoints<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    prev: &CompiledSchema,
    next: &mut CompiledSchema,
) -> Result<()> {
    let archived: FxHashSet<TypeId> = next.types.iter().filter(|t| t.archived).map(|t| t.id).collect();
    for rel in next.relations.iter_mut().filter(|r| !r.archived && !r.endpoints.is_empty()) {
        // mutant-skip: replace && with \|\| in keep_archived_endpoints
        // To scan the edges of a relation that named its pairs takes time and finds none that `compile` has not kept.
        if !prev.relations.iter().any(|r| r.id == rel.id && r.endpoints.is_empty()) {
            continue;
        }
        for edge in scan_edges_by_kind(txn, dbs, rel.id)? {
            let (Some(src), Some(dst)) = (read_row_header(txn, dbs, edge.src)?, read_row_header(txn, dbs, edge.dst)?)
            else {
                continue;
            };
            let ends = (src.type_id, dst.type_id);
            if (archived.contains(&ends.0) || archived.contains(&ends.1)) && !rel.endpoints.contains(&ends) {
                rel.endpoints.push(ends);
            }
        }
    }
    Ok(())
}

/// Fails if an entity still references one of the types that `new` no longer names as a target.
///
/// [`CompiledSchema::compile`] lets a field drop only the targets that were archived. They count again when their
/// type returns.
fn refuse_references_to_dropped_targets<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    schema: &CompiledSchema,
    ty: &TypeDef,
    old: &FieldDef,
    new: &FieldDef,
) -> Result<()> {
    let (Some((before, _)), Some((after, _))) = (old.kind.ref_policy(), new.kind.ref_policy()) else {
        return Ok(());
    };
    let mut cur = txn.cursor(dbs.adj)?;
    for &dropped in before.iter().filter(|id| !after.contains(id)) {
        for target in scan_type_keys(txn, dbs, dropped)? {
            let mut referrers = Vec::new();
            visit_referrers_with_cursor(&mut cur, target, |row, field| {
                if field == new.id {
                    referrers.push(row);
                }
            })?;
            for referrer in referrers {
                // Fields are numbered per type, so another type's field can have the same number.
                let Some(header) = read_row_header(txn, dbs, referrer)?.filter(|row| row.type_id == ty.id) else {
                    continue;
                };
                let name = schema.type_by_id(dropped).map_or("", |t| &t.name);
                return Err(ElmdbError::new(
                    ErrorCode::ValidationFailed,
                    format!(
                        "type '{name}' returns, but '{}.{}' no longer lists it as a target, and entity '{}' still references \
                         an entity of that type",
                        ty.name, new.name, header.ext_id
                    ),
                ));
            }
        }
    }
    Ok(())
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
            if let Some(pf) = pf {
                refuse_references_to_dropped_targets(txn, dbs, next, nt, pf, nf)?;
            }
            // Entities written before the field existed, or while it was archived, may lack it. Nothing writes
            // to an archived type, and an adopted value has been validated already.
            let need_present = !nf.optional && pf.is_none_or(|p| p.archived || p.optional);
            let need_non_null = !nf.nullable && pf.is_some_and(|p| p.nullable);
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
            let row = PackedRowRef::parse(&raw)?;
            for &(nf, need_present, need_non_null, forbid_dangling) in &checks {
                let refuse = |change: &str, reason: &str| {
                    ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!(
                            "cannot tighten '{}.{}' {change}: entity '{}' {reason}",
                            nt.name,
                            nf.name,
                            row.header().ext_id
                        ),
                    )
                };
                if row.probe_field_dir(nf.id)?.is_none() {
                    if need_present {
                        return Err(refuse("to required", "is missing the field"));
                    }
                } else if need_non_null || forbid_dangling {
                    let value =
                        row.get_field_ref(nf.id, |fid| txn.get(dbs.blobs, &blob_key(key, fid)).map_err(Into::into))?;
                    match value.map(DecodedFieldRef::into_owned) {
                        Some(CanonicalValue::Null) if need_non_null => {
                            return Err(refuse("to non-nullable", "has null"));
                        }
                        Some(value) if forbid_dangling && value_has_dangling_ref(&value) => {
                            return Err(refuse("onDelete", "contains a dangling reference"));
                        }
                        _ => {}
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
                    let name = |id| next.type_by_id(id).map_or("?", |t| t.name.as_str());
                    return Err(ElmdbError::new(
                        ErrorCode::EndpointMismatch,
                        format!(
                            "cannot narrow endpoints of relation '{}': an existing edge links '{}' to '{}'",
                            nr.name,
                            name(src_ty),
                            name(dst_ty)
                        ),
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
        if check_acyclic && has_cycle(edges.iter().map(|edge| (edge.src, edge.dst))) {
            return Err(ElmdbError::new(
                ErrorCode::CycleDetected,
                format!("cannot mark relation '{}' acyclic: existing cycle found", nr.name),
            ));
        }
    }
    Ok(())
}
