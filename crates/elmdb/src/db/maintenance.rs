use super::*;

impl Database {
    // -----------------------------------------------------------------------
    // Maintenance, Integrity, Stats & Backup
    // -----------------------------------------------------------------------

    /// Drives one cooperative bounded chunk of deferred index builds, HNSW pending drains, and PageRank pushes,
    /// notifying `LiveQueryHub` immediately per committed maintenance transaction!
    pub fn drive_background_work(&self, max_entities: usize) -> Result<bool> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("driveBackgroundWork")?;
        let mut more = false;
        let now_ms = self.watch_clock_ms();

        if let Some(mr) = self.registry.drive_build_chunk_with_receipt(&eng, max_entities.max(1))? {
            more = true;
            self.hub.notify_full_rebuild_with_maint(mr.seq, mr.schema_epoch, mr.maint_seq, now_ms);
        }
        let schema = self.fresh_schema(&eng)?;
        let snap_epoch = schema.epoch;
        for def in &schema.indexes {
            match &def.kind {
                IndexKind::Vector { .. } => {
                    // Churn-aware adaptive drain batch: read health from a pinned RO snapshot so
                    // concurrent slot swaps (`compact_now` + `set_schema`) never read a recycled slot.
                    let adaptive_batch = retry_on_snapshot_expired(|| {
                        eng.with_read_pinned(|ro, ro_schema| {
                            let Some(ro_def) = ro_schema.index_by_id(def.id) else {
                                return Ok(None);
                            };
                            let batch =
                                if let Some(db) = ro.open_subdb_existing(&ro_def.tree_name(), DbFlags::DEFAULT)? {
                                    let h = vector_health_in_txn(ro, db, ro_def)?;
                                    adaptive_vec_drain_batch(h.pending_count, max_entities)
                                } else {
                                    DEFAULT_DRAIN_BATCH
                                };
                            Ok(Some(batch))
                        })
                    })?;
                    let Some(adaptive_batch) = adaptive_batch else {
                        continue;
                    };
                    let Some((dr, receipt)) = ignore_stale_index_race(
                        &eng,
                        snap_epoch,
                        drain_pending_batch_with_receipt(&eng, def.id, adaptive_batch),
                    )?
                    else {
                        continue;
                    };
                    if let Some(mr) = receipt {
                        self.hub.notify_subdb_write_with_maint(
                            mr.seq,
                            mr.schema_epoch,
                            mr.maint_seq,
                            def.id,
                            &[0x01],
                            now_ms,
                        );
                    }
                    if dr.processed > 0 || dr.needs_compaction {
                        more = true;
                        if dr.needs_compaction {
                            let Some((_, cmr)) = ignore_stale_index_race(
                                &eng,
                                snap_epoch,
                                elmdb_vec::compact_now_with_receipt(&eng, def.id),
                            )?
                            else {
                                continue;
                            };
                            self.hub.notify_schema_change_with_maint(cmr.seq, cmr.schema_epoch, cmr.maint_seq, now_ms);
                        }
                    }
                }
                IndexKind::Rank { .. } => {
                    let push_budget = rank_drain_budget(max_entities);
                    let Some((pushes, receipt)) = ignore_stale_index_race(
                        &eng,
                        snap_epoch,
                        rank::drain_rank_chunk_with_receipt(&eng, def.id, push_budget),
                    )?
                    else {
                        continue;
                    };
                    if let Some(mr) = receipt {
                        self.hub.notify_subdb_write_with_maint(
                            mr.seq,
                            mr.schema_epoch,
                            mr.maint_seq,
                            def.id,
                            &[0x01],
                            now_ms,
                        );
                    }
                    if pushes > 0 {
                        more = true;
                    }
                }
                _ => {}
            }
        }
        Ok(more)
    }

    /// Drains up to `max_batch` pending vector index entries for `index_name` WITHOUT triggering
    /// automatic HNSW compaction. Returns the number of drained entries.
    pub fn drain_vector_pending(&self, index_name: &str, max_batch: usize) -> Result<usize> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("drain_vector_pending")?;
        self.require_writable()?;
        let schema = self.fresh_schema(&eng)?;
        let def = schema
            .indexes
            .iter()
            .find(|i| i.name == index_name && matches!(i.kind, IndexKind::Vector { .. }))
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown vector index '{index_name}'")))?;
        let (dr, receipt) = drain_pending_batch_with_receipt(&eng, def.id, max_batch.max(1))?;
        if let Some(mr) = receipt {
            self.hub.notify_subdb_write_with_maint(
                mr.seq,
                mr.schema_epoch,
                mr.maint_seq,
                def.id,
                &[0x01],
                self.watch_clock_ms(),
            );
        }
        Ok(dr.processed)
    }

    /// Explicitly compacts a vector index in-place via shadow HNSW slot swap (`compact_now`),
    /// reclaiming tombstoned nodes without rebuilding from scratch.
    pub fn compact_vector_index(&self, index_name: &str) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("compact_vector_index")?;
        self.require_writable()?;
        let schema = self.fresh_schema(&eng)?;
        let def = schema
            .indexes
            .iter()
            .find(|i| i.name == index_name && matches!(i.kind, IndexKind::Vector { .. }))
            .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown vector index '{index_name}'")))?;
        let (_, cmr) = elmdb_vec::compact_now_with_receipt(&eng, def.id)?;
        self.hub.notify_schema_change_with_maint(cmr.seq, cmr.schema_epoch, cmr.maint_seq, self.watch_clock_ms());
        Ok(())
    }

    /// Flushes LMDB pages and seals `synced.v2` durably WITHOUT draining deferred index builds,
    /// HNSW pending queues, or PageRank push queues — cheap, predictable durability sync.
    pub fn sync(&self) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("sync")?;
        self.require_writable()?;
        eng.sync()?;
        Ok(())
    }

    /// Completes all pending deferred index builds, HNSW pending queues, PageRank push queues, notifies watches
    /// immediately per committed maintenance chunk, and fsyncs cleanly.
    pub fn flush(&self) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("flush")?;
        self.require_writable()?;
        let now_ms = self.watch_clock_ms();
        while let Some(mr) = self.registry.drive_build_chunk_with_receipt(&eng, 2048)? {
            self.hub.notify_full_rebuild_with_maint(mr.seq, mr.schema_epoch, mr.maint_seq, now_ms);
        }
        let schema = self.fresh_schema(&eng)?;
        let snap_epoch = schema.epoch;
        for def in &schema.indexes {
            match &def.kind {
                IndexKind::Vector { .. } => {
                    let needs_compact = loop {
                        let Some((dr, receipt)) = ignore_stale_index_race(
                            &eng,
                            snap_epoch,
                            drain_pending_batch_with_receipt(&eng, def.id, DEFAULT_DRAIN_BATCH),
                        )?
                        else {
                            break false;
                        };
                        if let Some(mr) = receipt {
                            self.hub.notify_subdb_write_with_maint(
                                mr.seq,
                                mr.schema_epoch,
                                mr.maint_seq,
                                def.id,
                                &[0x01],
                                now_ms,
                            );
                        }
                        if dr.processed == 0 {
                            break dr.needs_compaction;
                        }
                    };
                    if needs_compact {
                        let Some((_, cmr)) = ignore_stale_index_race(
                            &eng,
                            snap_epoch,
                            elmdb_vec::compact_now_with_receipt(&eng, def.id),
                        )?
                        else {
                            continue;
                        };
                        self.hub.notify_schema_change_with_maint(cmr.seq, cmr.schema_epoch, cmr.maint_seq, now_ms);
                    }
                }
                IndexKind::Rank { .. } => {
                    while let Some((pushes, receipt)) = ignore_stale_index_race(
                        &eng,
                        snap_epoch,
                        rank::drain_rank_chunk_with_receipt(&eng, def.id, rank::FLUSH_PUSH_BUDGET),
                    )? {
                        if let Some(mr) = receipt {
                            self.hub.notify_subdb_write_with_maint(
                                mr.seq,
                                mr.schema_epoch,
                                mr.maint_seq,
                                def.id,
                                &[0x01],
                                now_ms,
                            );
                        }
                        if pushes == 0 {
                            break;
                        }
                    }
                }
                _ => {}
            }
        }
        eng.sync()?;
        Ok(())
    }

    pub fn index_status(&self) -> Result<Vec<IndexStatus>> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("indexStatus")?;
        // Read `BuildState` and live vector/rank health inside ONE pinned RO MVCC snapshot so
        // concurrent `set_schema` / `drive_background_work` commits can never produce a torn status!
        retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| {
                let dbs = eng.dbs();
                let mut out = Vec::with_capacity(schema.indexes.len());
                for def in &schema.indexes {
                    let state = self.registry.effective_build_state(ro, &eng, &dbs, def)?;
                    let st = ProjIndexStatus { index_id: def.id, name: def.name.clone(), state };
                    let mut item = IndexStatus::from_proj(schema, &st);
                    match &def.kind {
                        IndexKind::Vector { .. } => {
                            if let Some(db) = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? {
                                let h = vector_health_in_txn(ro, db, def)?;
                                item.pending_count = Some(h.pending_count);
                                item.tombstone_ratio = Some(h.tombstone_ratio);
                            } else {
                                item.pending_count = Some(0);
                                item.tombstone_ratio = Some(0.0);
                            }
                        }
                        IndexKind::Rank { .. } => {
                            if let Some(db) = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? {
                                let h = rank::rank_health_in_txn(ro, db)?;
                                item.rank_residual_l1 = Some(h.residual_l1);
                            } else {
                                item.rank_residual_l1 = Some(0.0);
                            }
                        }
                        _ => {}
                    }
                    out.push(item);
                }
                Ok(out)
            })
        })
    }

    pub fn check(&self, index_name: Option<&str>) -> Result<CheckReport> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("check")?;
        let schema = retry_on_snapshot_expired(|| self.fresh_schema(&eng))?;
        let idx_id = match index_name {
            Some(name) => Some(resolve_unique_index_id(&schema, name)?),
            None => None,
        };
        let proj_report = retry_on_snapshot_expired(|| self.registry.check(&eng, idx_id))?;
        let mut report = CheckReport::from_proj(proj_report);
        if idx_id.is_none() {
            let primary_mismatches = retry_on_snapshot_expired(|| {
                eng.with_read_pinned_kept(|ro, ro_schema| check_primary_integrity(ro, ro_schema, &eng.dbs(), 16))
            })?;
            if !primary_mismatches.is_empty() {
                report.clean = false;
                report.mismatches.extend(primary_mismatches);
            }
        }
        Ok(report)
    }

    pub fn rebuild(&self, index_name: Option<&str>) -> Result<()> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("rebuild")?;
        let op = crate::diagnostics::Op::rebuild(false);
        let res = op.in_scope(|| {
            let schema = self.fresh_schema(&eng)?;
            let idx_id = match index_name {
                Some(name) => {
                    let id = resolve_unique_index_id(&schema, name)?;
                    if let Some(def) = schema.index_by_id(id) {
                        let type_name = schema.type_by_id(def.type_id).map_or("", |t| t.name.as_str());
                        op.record_rebuild_target(type_name, &def.name);
                    }
                    Some(id)
                }
                None => None,
            };
            let (_, mr) = self.registry.rebuild_with_receipt(&eng, idx_id)?;
            self.query_engine.clear_cache();
            self.hub.notify_full_rebuild_with_maint(mr.seq, mr.schema_epoch, mr.maint_seq, self.watch_clock_ms());
            Ok(())
        });
        op.ended(res)
    }

    /// Destroys all entities belonging to an archived type in a single atomic transaction.
    /// Routes through `transact_scoped_with_receipt` so both Rust and host/JS `beforeCommit` hooks
    /// run, live watches receive direct deltas, and 0-row purges abort without bumping `commit_seq`.
    pub fn purge_archived(&self, type_name: &str) -> Result<u64> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("purgeArchived")?;
        self.forbid_cross_db_write("purgeArchived")?;
        let (count, _, _) = self.transact_scoped_with_receipt(&eng, TransactOptions::default(), || {
            self.with_active_ctx_mut(|tx| {
                let td =
                    tx.schema().types.iter().find(|t| t.name == type_name).ok_or_else(|| {
                        ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'"))
                    })?;
                if !td.archived {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        format!("type '{type_name}' is active; only archived types can be purged"),
                    ));
                }
                let rows = tx.list_by_type(type_name, true)?;
                let count = rows.len() as u64;
                for row in rows {
                    tx.exec(&WireOp::Destroy { target: EntityTarget::ExternalId(row.id) })?;
                }
                Ok(count)
            })
        })?;
        Ok(count)
    }

    pub fn stats(&self) -> Result<DatabaseStats> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("stats")?;
        let (
            schema_epoch,
            index_count,
            txnid,
            commit_seq,
            freelist_pages,
            type_counts,
            hnsw_pending_count,
            hnsw_tombstone_ratio,
            rank_residual_l1,
        ) = retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| {
                let dbs = eng.dbs();
                let txnid = ro.txnid();
                let commit_seq = txnid;
                let freelist_pages = 0u64;
                let mut type_counts = BTreeMap::new();
                for td in &schema.types {
                    let cnt = match count_type_keys(ro, &dbs, td.id, true)? {
                        Some(c) => c,
                        None => scan_type_keys(ro, &dbs, td.id)?.len() as u64,
                    };
                    type_counts.insert(td.name.clone(), cnt);
                }
                let mut hnsw_pending_count = 0u64;
                let mut hnsw_tombstone_ratio = 0.0f64;
                let mut rank_residual_l1 = 0.0f64;
                for def in &schema.indexes {
                    match &def.kind {
                        IndexKind::Vector { .. } => {
                            if let Some(db) = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? {
                                let h = vector_health_in_txn(ro, db, def)?;
                                hnsw_pending_count = hnsw_pending_count.saturating_add(h.pending_count);
                                hnsw_tombstone_ratio = hnsw_tombstone_ratio.max(h.tombstone_ratio);
                            }
                        }
                        IndexKind::Rank { .. } => {
                            if let Some(db) = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)? {
                                let h = rank::rank_health_in_txn(ro, db)?;
                                rank_residual_l1 += h.residual_l1;
                            }
                        }
                        _ => {}
                    }
                }
                Ok((
                    schema.epoch,
                    schema.indexes.len(),
                    txnid,
                    commit_seq,
                    freelist_pages,
                    type_counts,
                    hnsw_pending_count,
                    hnsw_tombstone_ratio,
                    rank_residual_l1,
                ))
            })
        })?;
        let inv = self.hub.stats();
        let pc = self.query_engine.cache_stats();
        let store = eng.store();
        Ok(DatabaseStats {
            schema_epoch,
            commit_seq,
            txnid,
            type_counts,
            index_count,
            active_watches: inv.active_watches,
            tier2_live_ranges: inv.tier2_live_ranges,
            tier2_slab_bytes: inv.tier2_slab_bytes,
            plan_cache_hits: pc.hits,
            plan_cache_misses: pc.misses,
            map_size_bytes: store.map_size() as u64,
            page_size_bytes: store.page_size() as u64,
            hnsw_pending_count,
            hnsw_tombstone_ratio,
            rank_residual_l1,
            freelist_pages,
        })
    }

    /// Creates a consistent live compacted backup into `target` with a verified `synced.v2` durability sidecar,
    /// swapping atomically when replacing an existing backup so crashes never destroy the previous backup.
    pub fn backup_into(&self, target: impl AsRef<Path>, into: BackupInto) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("backup")?;
        let target = target.as_ref();
        let (clean_target, existing) = crate::fs_publish::normalize_non_symlink_target_dir(target)?;
        let target = clean_target.as_path();
        crate::fs_publish::ensure_not_self_or_descendant(&self.dir, target)?;

        if let Some(meta) = existing {
            if !meta.is_dir() {
                return Err(ElmdbError::new(
                    ErrorCode::AlreadyExists,
                    format!("backup target '{}' is not a directory", target.display()),
                ));
            }
            let mut entries = fs::read_dir(target)
                .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot read backup target: {e}")))?;
            let is_empty = entries.next().is_none();
            if !is_empty {
                match into {
                    BackupInto::New => {
                        return Err(ElmdbError::new(
                            ErrorCode::AlreadyExists,
                            format!("backup target '{}' is not empty", target.display()),
                        ));
                    }
                    BackupInto::Backups => {
                        if !target.join(BACKUP_MARKER).exists() {
                            return Err(ElmdbError::new(
                                ErrorCode::AlreadyExists,
                                format!(
                                    "refusing to overwrite non-backup directory '{}' (missing {BACKUP_MARKER})",
                                    target.display()
                                ),
                            ));
                        }
                    }
                }
            }
        }

        let parent = crate::fs_publish::parent_dir(target);
        fs::create_dir_all(parent)
            .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot create backup parent: {e}")))?;

        let pid = std::process::id();
        let nonce = NEXT_STAGING_NONCE.fetch_add(1, Ordering::Relaxed);
        // Acquire sibling run-lock FIRST so `cleanup` drops BEFORE `_run_lock` (reverse drop order)
        // and no concurrent backup's stray sweep can ever touch our in-flight `-tmp`/`-old` dirs.
        let run_lock = crate::fs_publish::BackupRunLock::acquire(parent, pid, nonce)?;
        crate::fs_publish::cleanup_stray_backup_dirs(parent, Some(target), Some(run_lock.run_key()));

        let staging = parent.join(format!(".elmdb-backup-tmp-{pid}-{nonce}"));
        let mut cleanup = DirCleanupGuard(Some(staging.clone()));

        eng.store().copy_compacted(&staging)?;
        {
            use std::io::Write;
            let mut marker = fs::File::create(staging.join(BACKUP_MARKER))
                .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot create backup marker: {e}")))?;
            marker
                .write_all(b"elmdb-v2-backup\n")
                .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot write backup marker: {e}")))?;
            marker.sync_all().map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot sync backup marker: {e}")))?;
        }

        // Re-validate self-overwrite right before publishing so a concurrent symlink/mount race cannot bypass it.
        crate::fs_publish::ensure_not_self_or_descendant(&self.dir, target)?;
        match into {
            BackupInto::New => crate::fs_publish::atomic_publish_dir_new(&staging, target)?,
            BackupInto::Backups => {
                crate::fs_publish::atomic_publish_dir_replace(&staging, target, BACKUP_MARKER, nonce)?;
            }
        }
        cleanup.disarm();
        drop(run_lock);
        Ok(())
    }

    /// Installs an already-compiled `CompiledSchema` on a fresh staging database during `dump::load`.
    pub(crate) fn install_loaded_schema(
        &self,
        compiled: CompiledSchema,
        diff: &elmdb_engine::SchemaDiff,
    ) -> Result<()> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("install_loaded_schema")?;
        eng.install_loaded_schema(compiled, diff)?;
        let (seq, maint_seq, epoch) = retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, ro_schema| {
                let seq = read_commit_seq(ro, &eng.dbs())?;
                let maint_seq = read_maint_seq(ro, &eng.dbs())?;
                Ok((seq, maint_seq, ro_schema.epoch))
            })
        })?;
        self.hub.notify_schema_change_with_maint(seq, epoch, maint_seq, self.watch_clock_ms());
        self.query_engine.clear_cache();
        Ok(())
    }

    /// Restores primary entities with exact `EntityKey`s, `SEQ_ENTITY_KEY` HWM, and strict
    /// required-field enforcement during `dump::load`.
    pub(crate) fn restore_loaded_entities_strict(
        &self,
        entities: &[elmdb_engine::LoadedEntitySpec],
        next_entity_key_hwm: u64,
    ) -> Result<()> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("restore_loaded_entities")?;
        eng.restore_loaded_entities_with_options(entities, next_entity_key_hwm, true)
    }

    /// Restores persisted per-type `SEQ_AUTO_ID_PREFIX` high-water marks during `dump::load`.
    pub(crate) fn restore_loaded_auto_id_hwms(&self, hwms: &BTreeMap<String, u64>) -> Result<()> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("restore_loaded_auto_id_hwms")?;
        eng.restore_loaded_auto_id_hwms(hwms)
    }

    /// Restores primary embeddings for both live and trashed entities during `dump::load`.
    pub(crate) fn restore_loaded_embeddings_batch(&self, entries: &[(&str, &str, &[Vec<f32>])]) -> Result<()> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("restore_loaded_embeddings_batch")?;
        if entries.is_empty() {
            return Ok(());
        }
        let _ = elmdb_vec::restore_loaded_embeddings_batch_by_ext_id(&eng, entries)?;
        Ok(())
    }

    /// Restores primary relations with exact `RelKey`s and `SEQ_REL_KEY` HWM during `dump::load`.
    pub(crate) fn restore_loaded_relations(
        &self,
        relations: &[elmdb_engine::LoadedRelationSpec],
        next_rel_key_hwm: u64,
    ) -> Result<()> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("restore_loaded_relations")?;
        eng.restore_loaded_relations(relations, next_rel_key_hwm)
    }

    /// Restores persisted entity and relation timestamps during lossless `dump::load`.
    #[cfg(test)]
    pub(crate) fn restore_loaded_timestamps(
        &self,
        entity_timestamps: &[(String, i64, i64, i64)],
        edge_timestamps: &[(String, String, String, i64)],
    ) -> Result<()> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("restore_loaded_timestamps")?;
        eng.restore_loaded_timestamps(entity_timestamps, edge_timestamps)
    }

    /// Streams all primary entities and outgoing relations from a single pinned MVCC read snapshot
    /// with O(out_degree) working memory per entity.
    pub fn visit_primary(&self, mut on_record: impl FnMut(PrimaryRecord) -> Result<()>) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("visit_primary")?;
        eng.with_read_pinned_kept(|ro, schema| {
            let dbs = eng.dbs();
            let mut cur = ro.cursor(dbs.entities)?;
            let mut item = cur.first()?;
            while let Some((k, _)) = item {
                if k.len() == 8 {
                    let ek = EntityKey::from_ne_bytes(k.as_ref().try_into().expect("8"));
                    if let Some(row) = read_stored_row(ro, schema, &dbs, ek)? {
                        let ext_id = row.id.clone();
                        on_record(PrimaryRecord::Entity(row))?;
                        for edge in read_relations_out_in_txn(ro, schema, &dbs, &ext_id, None)? {
                            on_record(PrimaryRecord::Relation(edge))?;
                        }
                    }
                }
                item = cur.next()?;
            }
            Ok(())
        })
    }

    pub(crate) fn snapshot_for_dump(&self) -> Result<DumpSnapshot> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("dump")?;
        retry_on_snapshot_expired(|| {
            eng.with_read_pinned_kept(|ro, schema| {
                let dbs = eng.dbs();

                let mut rows = Vec::new();
                {
                    let mut cur = ro.cursor(dbs.entities)?;
                    let mut item = cur.first()?;
                    while let Some((k, _)) = item {
                        if k.len() == 8 {
                            let ek = EntityKey::from_ne_bytes(k.as_ref().try_into().expect("8"));
                            if let Some(row_and_extra) = elmdb_engine::read_raw_dump_row(ro, schema, &dbs, ek)? {
                                rows.push(row_and_extra);
                            }
                        }
                        item = cur.next()?;
                    }
                }

                let mut edges = Vec::new();
                for (r, _) in &rows {
                    edges.extend(read_relations_out_in_txn(ro, schema, &dbs, &r.id, None)?);
                }

                let mut embeddings = Vec::new();
                for def in &schema.indexes {
                    if let IndexKind::Vector { dims, .. } = &def.kind {
                        for (r, _) in &rows {
                            if r.type_id != def.type_id {
                                continue;
                            }
                            let vecs = read_entity_embeddings(ro, &dbs, def.id, r.key, *dims as usize)?;
                            if !vecs.is_empty() {
                                embeddings.push((def.name.clone(), r.id.clone(), vecs));
                            }
                        }
                    }
                }
                let counters = list_counters_in_txn(ro, &dbs)?;
                let cursors = ro
                    .list_cursors_for_dump()
                    .map_err(|e| ElmdbError::from(StorageError::from(e)))?
                    .into_iter()
                    .map(|c| (c.name, c.value.version, c.caught_up))
                    .collect();
                let (next_entity_key, next_rel_key) = elmdb_engine::read_sequence_hwms_in_txn(ro, &dbs)?;
                let auto_id_hwms = elmdb_engine::read_auto_id_hwms_in_txn(ro, schema, &dbs)?;
                Ok(DumpSnapshot {
                    schema: Arc::clone(schema),
                    rows,
                    edges,
                    embeddings,
                    counters,
                    cursors,
                    next_entity_key,
                    next_rel_key,
                    auto_id_hwms,
                })
            })
        })
    }
}
