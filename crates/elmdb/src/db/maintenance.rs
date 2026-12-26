use super::*;

fn vector_index<'a>(schema: &'a CompiledSchema, name: &str) -> Result<&'a IndexDef> {
    schema
        .index_by_id(resolve_unique_index_id(schema, name)?)
        .filter(|def| matches!(def.kind, IndexKind::Vector { .. }))
        .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownIndex, format!("unknown vector index '{name}'")))
}

impl Database {
    // -----------------------------------------------------------------------
    // Maintenance, Integrity, Stats & Backup
    // -----------------------------------------------------------------------

    /// Drives one cooperative bounded chunk of deferred index builds, HNSW pending drains, HNSW compaction, and
    /// PageRank pushes, notifying `LiveQueryHub` immediately per committed maintenance transaction!
    ///
    /// Returns `true` while there is more to do. No commit handles more than `max_entities` entities or vectors,
    /// and vector commits stop at a smaller number of their own.
    pub fn drive_background_work(&self, max_entities: usize) -> Result<bool> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("driveBackgroundWork")?;
        let mut more = false;
        let now_ms = self.watch_clock_ms();

        if let Some(mr) = self.registry.drive_build_chunk_with_receipt(&eng, max_entities.max(1))? {
            more = true;
            self.hub.notify_full_rebuild_with_maint(mr.seq, mr.schema_epoch, mr.maint.1, now_ms);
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
                            Ok(Some(batch.min(max_entities.max(1))))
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
                            mr.maint,
                            def.id,
                            &[0x01],
                            now_ms,
                        );
                    }
                    if dr.processed > 0 || dr.needs_compaction {
                        more = true;
                        if dr.needs_compaction {
                            let max_vectors = DEFAULT_DRAIN_BATCH.min(max_entities.max(1));
                            let Some((step, receipt)) = ignore_stale_index_race(
                                &eng,
                                snap_epoch,
                                elmdb_vec::compact_step_with_receipt(&eng, def.id, max_vectors),
                            )?
                            else {
                                continue;
                            };
                            self.notify_compact_step(def.id, step, receipt, now_ms);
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
                            mr.maint,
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

    pub(super) fn notify_compact_step(
        &self,
        index_id: IndexId,
        step: elmdb_vec::CompactStep,
        receipt: Option<elmdb_engine::MaintReceipt>,
        now_ms: u64,
    ) {
        let Some(mr) = receipt else { return };
        // Only a step that gives searches another graph can change what a watched query returns.
        let key = if step.switched_graph { &[0x01][..] } else { elmdb_vec::hnsw::RANGE_ALL.1 };
        self.hub.notify_subdb_write_with_maint(mr.seq, mr.schema_epoch, mr.maint, index_id, key, now_ms);
    }

    /// Drains up to `max_batch` pending vector index entries for `index_name` WITHOUT triggering
    /// automatic HNSW compaction. Returns the number of drained entries.
    ///
    /// `index_name` is a name or `Type.name`, as for [`Self::check`].
    pub fn drain_vector_pending(&self, index_name: &str, max_batch: usize) -> Result<usize> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("drain_vector_pending")?;
        self.require_writable()?;
        let schema = self.fresh_schema(&eng)?;
        let def = vector_index(&schema, index_name)?;
        let (dr, receipt) = drain_pending_batch_with_receipt(&eng, def.id, max_batch.max(1))?;
        if let Some(mr) = receipt {
            self.hub.notify_subdb_write_with_maint(
                mr.seq,
                mr.schema_epoch,
                mr.maint,
                def.id,
                &[0x01],
                self.watch_clock_ms(),
            );
        }
        Ok(dr.processed)
    }

    /// Explicitly compacts a vector index in-place via shadow HNSW slot swap (`compact_now`),
    /// reclaiming tombstoned nodes without rebuilding from scratch.
    ///
    /// `index_name` is a name or `Type.name`, as for [`Self::check`].
    pub fn compact_vector_index(&self, index_name: &str) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("compact_vector_index")?;
        self.require_writable()?;
        let schema = self.fresh_schema(&eng)?;
        let def = vector_index(&schema, index_name)?;
        let (_, cmr) = elmdb_vec::compact_now_with_receipt(&eng, def.id)?;
        self.hub.notify_schema_change_with_maint(cmr.seq, cmr.schema_epoch, cmr.maint.1, self.watch_clock_ms());
        Ok(())
    }

    /// Makes every commit so far durable. It does none of the pending index work, which [`Self::flush`] also does.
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
            self.hub.notify_full_rebuild_with_maint(mr.seq, mr.schema_epoch, mr.maint.1, now_ms);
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
                                mr.maint,
                                def.id,
                                &[0x01],
                                now_ms,
                            );
                        }
                        if dr.processed == 0 {
                            break dr.needs_compaction;
                        }
                    };
                    let mut needs_compact = needs_compact;
                    while needs_compact {
                        let Some((step, receipt)) = ignore_stale_index_race(
                            &eng,
                            snap_epoch,
                            elmdb_vec::compact_step_with_receipt(&eng, def.id, DEFAULT_DRAIN_BATCH),
                        )?
                        else {
                            break;
                        };
                        self.notify_compact_step(def.id, step, receipt, now_ms);
                        needs_compact = step.needs_compaction;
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
                                mr.maint,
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

    /// Compares every index with what the primary rows say it should hold.
    ///
    /// On a worker thread it reads through a handle of its own, so writes on the owner thread go on beside it.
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

    /// Builds one index, or every index, again from the primary rows.
    ///
    /// A rebuild writes, on whatever thread it runs, and every other write to this database waits while it holds the
    /// writer. A value, order or trigram index is built in chunks of at most 256 rows with the writer let go between
    /// them. A text, vector or rank index is built in one transaction, which holds the writer until that index is done.
    /// Reads do not wait.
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
            self.hub.notify_full_rebuild_with_maint(mr.seq, mr.schema_epoch, mr.maint.1, self.watch_clock_ms());
            Ok(())
        });
        op.ended(res)
    }

    /// Destroys all entities belonging to an archived type in a single atomic transaction.
    /// Routes through `transact_scoped_with_receipt` so both Rust and host/JS `beforeCommit` hooks
    /// run, live watches receive direct deltas, and 0-row purges abort without bumping `commit_seq`.
    ///
    /// A second commit then releases the definition of the type: a later schema may give the type other
    /// fields, and its short code to another type. If only that commit fails, purging again completes it.
    pub fn purge_archived(&self, type_name: &str) -> Result<u64> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("purgeArchived")?;
        self.forbid_cross_db_write("purgeArchived")?;
        let (count, _, _) =
            self.transact_scoped_with_receipt(&eng, TransactOptions::default(), Begin::Writing, || {
                self.with_active_ctx_mut(|tx| {
                    let td = tx.schema().types.iter().find(|t| t.name == type_name).ok_or_else(|| {
                        ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'"))
                    })?;
                    if !td.archived {
                        return Err(ElmdbError::new(
                            ErrorCode::InvalidArgument,
                            format!("type '{type_name}' is active; only archived types can be purged"),
                        ));
                    }
                    let ids = tx.external_ids_by_type(type_name)?;
                    let count = ids.len() as u64;
                    for id in ids {
                        tx.exec(&WireOp::Destroy { target: EntityTarget::ExternalId(id) })?;
                    }
                    Ok(count)
                })
            })?;
        if let Some(compiled) = eng.release_archived_type(type_name)? {
            self.schema_change_committed(&eng, &compiled);
        }
        Ok(count)
    }

    /// Samples counts and sizes of the newest commit.
    ///
    /// `freelist_pages` takes the writer lock to count. It is `None` when a write elsewhere holds that lock, rather
    /// than hold up the caller, and always on a read-only database.
    pub fn stats(&self) -> Result<DatabaseStats> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("stats")?;
        let (
            schema_epoch,
            index_count,
            txnid,
            commit_seq,
            type_counts,
            hnsw_pending_count,
            hnsw_tombstone_ratio,
            rank_residual_l1,
        ) = retry_on_snapshot_expired(|| {
            eng.with_read_pinned(|ro, schema| {
                let dbs = eng.dbs();
                let txnid = ro.txnid();
                let commit_seq = txnid;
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
            freelist_pages: store.free_pages()?,
            // What the last commit left to do may still be going on: the storage thread does it after the receipt,
            // and a caller of `stats` does not wait for a thread that may be writing.
            background_failures: store.background_failures().into(),
        })
    }

    /// Copies one commit of this database into `target` and makes the copy durable. An existing backup is replaced by
    /// exchanging the two directories, or by two renames that a crash between them leaves recoverable.
    ///
    /// The copy carries a marker that lets a later [`BackupInto::Backups`] replace it. Opening the copy for writing
    /// takes the marker away for good, so a restored backup is never overwritten. Open it read-only to inspect it.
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

        let run = crate::fs_publish::BackupRunLock::acquire(target)?;
        let staging = run.staging();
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
        run.publish(into)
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

    pub(crate) fn record_loaded_feed_boundary(&self) -> Result<()> {
        use elmdb_storage::KvMut;
        self.with_active_ctx_mut(|ctx| {
            ctx.ensure_write_ready()?;
            let boundary = elmdb_hardwood::seq_to_be_bytes(u64_to_seq(ctx.commit_seq()));
            let meta = ctx.dbs().meta;
            ctx.txn_mut().put(meta, elmdb_hardwood::META_FEED_DELETED_THROUGH, &boundary)?;
            Ok(())
        })
    }

    /// Restores primary entities with exact `EntityKey`s, `SEQ_ENTITY_KEY` HWM, and strict
    /// required-field enforcement during `dump::load`.
    pub(crate) fn restore_loaded_entities_strict(
        &self,
        next_entity_key_hwm: u64,
        replay: impl FnMut(&mut dyn FnMut(&[elmdb_engine::LoadedEntitySpec]) -> Result<()>) -> Result<()>,
    ) -> Result<()> {
        let eng = self.enter_op()?;
        self.require_writable()?;
        self.forbid_inside_txn("restore_loaded_entities")?;
        eng.restore_staged_entity_batches(next_entity_key_hwm, replay)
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

    /// Streams all primary entities and outgoing relations from a single pinned MVCC read snapshot
    /// with O(out_degree) working memory per entity. As with [`Self::read_scoped`],
    /// callbacks cannot mutate, replace or close this database.
    pub fn visit_primary(&self, mut on_record: impl FnMut(PrimaryRecord) -> Result<()>) -> Result<()> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("visit_primary")?;
        let _read_scope = ReadScopeGuard::enter(self.id);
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

    /// Each retry must produce its own unpublished output. In particular, a
    /// read-only snapshot can expire during the final post-callback check.
    pub(crate) fn with_dump_snapshot<T>(
        &self,
        mut write: impl FnMut(&HardwoodDirectReadTxn<'_>, &CompiledSchema, &elmdb_engine::SystemDbs) -> Result<T>,
    ) -> Result<T> {
        let eng = self.enter_op()?;
        self.forbid_inside_txn("dump")?;
        retry_on_snapshot_expired(|| eng.with_read_pinned_kept(|ro, schema| write(ro, schema, &eng.dbs())))
    }
}
