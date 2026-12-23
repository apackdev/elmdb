use super::*;
use crate::row::{EXTRA_BLOB_FIELD_ID, decode_row_header_ref};

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Atomically increments named transactional counter `name` by 1 and returns the new value (`1, 2, ...`).
    pub fn next_counter(&self, name: &str) -> Result<u64> {
        self.next_counter_bounded(name, u64::MAX)
    }

    /// Atomically increments named transactional counter `name` by 1 iff the resulting value is
    /// `<= max_value` (never mutating or committing storage if the bound would be exceeded).
    pub fn next_counter_bounded(&self, name: &str, max_value: u64) -> Result<u64> {
        Ok(self.next_counter_bounded_with_summary(name, max_value)?.0)
    }

    /// Like [`Self::next_counter_bounded`], also returning the pinned `(CompiledSchema, CommitDeltaSummary)`
    /// so `Database::next_counter_bounded` keeps `LiveQueryHub`'s commit sequence chain contiguous.
    pub fn next_counter_bounded_with_summary(
        &self,
        name: &str,
        max_value: u64,
    ) -> Result<(u64, Arc<CompiledSchema>, CommitDeltaSummary)> {
        let (mut txn, schema) = self.begin_write_with_fresh_schema()?;
        let prev_seq = read_commit_seq(&*txn, &self.dbs)?;
        let maint_seq = read_maint_seq(&*txn, &self.dbs)?;
        let next = next_counter_bounded_in_txn(&mut *txn, &self.dbs, name, max_value)?;
        let seq = self.next_commit_seq(&*txn)?;
        txn.put(self.dbs.meta, META_COMMIT_SEQ_KEY, &seq.to_le_bytes())?;
        txn.commit()?;
        let summary = CommitDeltaSummary {
            seq,
            prev_seq,
            maint_seq,
            schema_epoch: schema.epoch,
            touched_types: TypeMask::empty(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: Vec::new(),
            edge_deltas: Vec::new(),
        };
        Ok((next, schema, summary))
    }

    /// Reads the current value of named counter `name` (`0` if never incremented).
    pub fn get_counter(&self, name: &str) -> Result<u64> {
        self.store.with_read(|ro| get_counter_in_txn(ro, &self.dbs, name))
    }

    /// Sets named transactional counter `name` to `value`.
    pub fn set_counter(&self, name: &str, value: u64) -> Result<()> {
        let _ = self.set_counter_with_summary(name, value)?;
        Ok(())
    }

    /// Like [`Self::set_counter`], also returning `(CompiledSchema, CommitDeltaSummary)` so
    /// `Database::set_counter` keeps `LiveQueryHub`'s commit sequence chain contiguous.
    pub fn set_counter_with_summary(
        &self,
        name: &str,
        value: u64,
    ) -> Result<(Arc<CompiledSchema>, CommitDeltaSummary)> {
        let (mut txn, schema) = self.begin_write_with_fresh_schema()?;
        let prev_seq = read_commit_seq(&*txn, &self.dbs)?;
        let maint_seq = read_maint_seq(&*txn, &self.dbs)?;
        set_counter_in_txn(&mut *txn, &self.dbs, name, value)?;
        let seq = self.next_commit_seq(&*txn)?;
        txn.put(self.dbs.meta, META_COMMIT_SEQ_KEY, &seq.to_le_bytes())?;
        txn.commit()?;
        let summary = CommitDeltaSummary {
            seq,
            prev_seq,
            maint_seq,
            schema_epoch: schema.epoch,
            touched_types: TypeMask::empty(),
            touched_rel_kinds: Vec::new(),
            entity_deltas: Vec::new(),
            edge_deltas: Vec::new(),
        };
        Ok((schema, summary))
    }

    /// Lists all named counters (for lossless `dump()`).
    pub fn list_counters(&self) -> Result<BTreeMap<String, u64>> {
        self.store.with_read(|ro| list_counters_in_txn(ro, &self.dbs))
    }

    /// Reads a complete entity row by external ID using a single pinned MVCC snapshot.
    pub fn get_row(&self, ext_id: &str) -> Result<Option<StoredRow>> {
        self.with_read_pinned(|ro, schema| {
            let Some(key) = lookup_ext_id_in_txn(ro, &self.dbs, ext_id)? else {
                return Ok(None);
            };
            read_stored_row(ro, schema, &self.dbs, key)
        })
    }

    /// Reads a complete entity row by internal `EntityKey(u64)`.
    pub fn get_row_by_key(&self, key: EntityKey) -> Result<Option<StoredRow>> {
        self.with_read_pinned(|ro, schema| read_stored_row(ro, schema, &self.dbs, key))
    }

    /// Reads a single declared field via O(log F) binary search without decoding sibling fields or blobs.
    pub fn get_field(&self, ext_id: &str, field_name: &str) -> Result<Option<CanonicalValue>> {
        self.with_read_pinned(|ro, schema| read_single_field(ro, schema, &self.dbs, ext_id, field_name))
    }

    /// Resolves an internal `EntityKey(u64)` to its external string ID (zero row decompression).
    pub fn resolve_ext_id(&self, key: EntityKey) -> Result<Option<String>> {
        self.with_read_pinned(|ro, _| {
            ro.get_with(self.dbs.entities, &key.to_ne_bytes(), |raw| {
                Ok(decode_row_header_ref(raw)?.0.ext_id.to_owned())
            })
        })
    }

    /// Lists all entities of `type_name` (active or archived).
    pub fn list_by_type(&self, type_name: &str, include_trashed: bool) -> Result<Vec<StoredRow>> {
        self.with_read_pinned(|ro, schema| {
            let tdef = schema
                .type_by_name_any(type_name)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")))?;
            let keys = if include_trashed {
                scan_type_keys(ro, &self.dbs, tdef.id)?
            } else {
                scan_live_type_keys_in_range(ro, &self.dbs, tdef.id, None, None, usize::MAX)?
            };
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                if let Some(row) = read_stored_row(ro, schema, &self.dbs, key)? {
                    out.push(row);
                }
            }
            Ok(out)
        })
    }

    /// Lists outgoing relations from `ext_id`, optionally filtered by `rel_kind`.
    pub fn relations_out(&self, ext_id: &str, rel_kind: Option<&str>) -> Result<Vec<StoredEdge>> {
        self.with_read_pinned(|ro, schema| {
            read_relations_for_ext_id(ro, schema, &self.dbs, TAG_ADJ_OUT, ext_id, rel_kind, None)
        })
    }

    /// Lists incoming relations to `ext_id`, optionally filtered by `rel_kind`.
    pub fn relations_in(&self, ext_id: &str, rel_kind: Option<&str>) -> Result<Vec<StoredEdge>> {
        self.with_read_pinned(|ro, schema| {
            read_relations_for_ext_id(ro, schema, &self.dbs, TAG_ADJ_IN, ext_id, rel_kind, None)
        })
    }

    /// Captures `(schema, tip_maint, tip_seq, summaries_opt)` for cross-process watch catch-up
    /// directly from storage change journals (`KvStore::journal_changes_since`), eliminating the
    /// persisted `commit_log` sub-DB.
    ///
    /// - Reads `(schema, tip_maint, tip_seq)` atomically inside one `with_read_pinned` snapshot.
    /// - Returns `Ok((schema, tip_maint, tip_seq, Some(Vec::new())))` immediately when
    ///   `tip_seq <= since_seq` (0 journal calls).
    /// - Calls `store.journal_changes_since(since_seq)` outside any active `RoTxn` (zero actor
    ///   re-entrancy on foreign threads) and decodes per-commit `(touched_types, touched_rel_kinds,
    ///   touched_entities)` from `meta`, `adj`, and `entities` point keys.
    /// - Fails strictly safe (`None`) on journal wrap, read-only handles, schema/maint/replacement/
    ///   embeddings/broad writes, unrecognized keys, or entities destroyed before their `TypeId`
    ///   can be resolved.
    pub fn read_cross_proc_catchup_snapshot(&self, since_seq: u64) -> Result<CrossProcCatchupSnapshot> {
        let (schema, tip_maint, tip_seq, tip_rep_epoch) = self.with_read_pinned(|ro, schema| {
            let tip_maint = read_maint_seq(ro, &self.dbs)?;
            let tip_seq = read_commit_seq(ro, &self.dbs)?;
            let tip_rep_epoch = ro.get(self.dbs.meta, b"replacement_epoch")?.map(|b| b.into_owned());
            Ok((Arc::clone(schema), tip_maint, tip_seq, tip_rep_epoch))
        })?;
        if tip_seq <= since_seq {
            return Ok((schema, tip_maint, tip_seq, Some(Vec::new())));
        }
        let Some(journal_commits) = self.store.journal_changes_since(since_seq)? else {
            return Ok((schema, tip_maint, tip_seq, None));
        };

        struct PendingCommit {
            seq: u64,
            touched_types: BTreeSet<TypeId>,
            touched_rel_kinds: BTreeSet<RelKindId>,
            touched_entities: BTreeSet<EntityKey>,
            entities_needing_type: Vec<EntityKey>,
        }

        let mut pending: Vec<PendingCommit> = Vec::new();
        let mut all_entities_needing_type: BTreeSet<EntityKey> = BTreeSet::new();

        for commit in journal_commits {
            if commit.txnid > tip_seq {
                break;
            }
            if commit.maintains || commit.has_broad_change {
                return Ok((schema, tip_maint, tip_seq, None));
            }
            let mut saw_commit_seq = false;
            let mut touched_types: BTreeSet<TypeId> = BTreeSet::new();
            let mut touched_rel_kinds: BTreeSet<RelKindId> = BTreeSet::new();
            let mut touched_entities: BTreeSet<EntityKey> = BTreeSet::new();
            let mut known_type_entities: FxHashSet<EntityKey> = FxHashSet::default();
            let mut entity_keys: Vec<EntityKey> = Vec::new();

            for (tree, key) in &commit.point_keys {
                match tree.as_str() {
                    "meta" => {
                        if key.as_slice() == META_COMMIT_SEQ_KEY {
                            saw_commit_seq = true;
                        } else if key.starts_with(b"cursor_env/")
                            || key.as_slice() == b"feed_deleted_through"
                            || key.as_slice() == b"cursor_rev_hwm"
                        {
                            // Cursor/feed housekeeping metadata does not affect entity/query watches.
                        } else {
                            return Ok((schema, tip_maint, tip_seq, None));
                        }
                    }
                    "adj" => match key.first().copied() {
                        Some(TAG_TYPE_LIVE | TAG_TYPE_TRASHED) if key.len() == 11 => {
                            let tid = TypeId(u16::from_be_bytes([key[1], key[2]]));
                            let ek = EntityKey(u64::from_be_bytes(key[3..11].try_into().expect("8 bytes")));
                            touched_types.insert(tid);
                            touched_entities.insert(ek);
                            known_type_entities.insert(ek);
                        }
                        Some(TAG_ADJ_OUT | TAG_ADJ_IN | TAG_REF_IN) if key.len() == 19 => {
                            // Edge endpoint and inverse-ref keys always co-occur with `TAG_ADJ_BY_KIND`
                            // or the owning entity's `entities`/`adj` write in the same commit.
                        }
                        Some(TAG_ADJ_BY_KIND) if key.len() == 11 => {
                            let rk = RelKindId(u16::from_be_bytes([key[1], key[2]]));
                            touched_rel_kinds.insert(rk);
                        }
                        _ => return Ok((schema, tip_maint, tip_seq, None)),
                    },
                    "entities" => {
                        let Ok(arr): std::result::Result<[u8; 8], _> = key.as_slice().try_into() else {
                            return Ok((schema, tip_maint, tip_seq, None));
                        };
                        let ek = EntityKey(u64::from_be_bytes(arr));
                        touched_entities.insert(ek);
                        entity_keys.push(ek);
                    }
                    _ => return Ok((schema, tip_maint, tip_seq, None)),
                }
            }

            if !saw_commit_seq {
                if touched_entities.is_empty() && touched_rel_kinds.is_empty() {
                    continue;
                }
                return Ok((schema, tip_maint, tip_seq, None));
            }

            let mut entities_needing_type = Vec::new();
            for ek in entity_keys {
                if !known_type_entities.contains(&ek) {
                    entities_needing_type.push(ek);
                    all_entities_needing_type.insert(ek);
                }
            }
            pending.push(PendingCommit {
                seq: commit.txnid,
                touched_types,
                touched_rel_kinds,
                touched_entities,
                entities_needing_type,
            });
        }

        if pending.last().map(|p| p.seq) != Some(tip_seq) {
            return Ok((schema, tip_maint, tip_seq, None));
        }

        let mut resolved_types: FxHashMap<EntityKey, TypeId> = FxHashMap::default();
        if !all_entities_needing_type.is_empty() {
            let sorted_eks: Vec<EntityKey> = all_entities_needing_type.iter().copied().collect();
            let ne_keys: Vec<[u8; 8]> = sorted_eks.iter().map(|ek| ek.to_ne_bytes()).collect();
            let fail_safe = self.with_read_pinned(|ro, ro_schema| {
                // Guard Step 1 -> Step 3 against concurrent `replace_with`/`clear`/schema/maint
                // changes that could reuse an `EntityKey` for a different `TypeId`.
                let rep_eq = match &tip_rep_epoch {
                    Some(exp) => {
                        ro.get_with(self.dbs.meta, b"replacement_epoch", |b| Ok::<_, ElmdbError>(b == exp.as_slice()))?
                            == Some(true)
                    }
                    None => ro.get_with(self.dbs.meta, b"replacement_epoch", |_| Ok::<_, ElmdbError>(()))?.is_none(),
                };
                if (ro_schema.epoch, read_maint_seq(ro, &self.dbs)?, rep_eq) != (schema.epoch, tip_maint, true) {
                    return Ok(true);
                }
                let mut any_missing = false;
                ro.get_many_with(self.dbs.entities, &ne_keys, |idx, opt_raw| -> Result<()> {
                    match opt_raw {
                        Some(raw) => {
                            let (hdr, _) = decode_row_header_ref(raw)?;
                            resolved_types.insert(sorted_eks[idx], hdr.type_id);
                        }
                        None => {
                            any_missing = true;
                        }
                    }
                    Ok(())
                })?;
                Ok(any_missing)
            })?;
            if fail_safe {
                return Ok((schema, tip_maint, tip_seq, None));
            }
        }

        let mut expected_prev = since_seq;
        let mut out = Vec::with_capacity(pending.len());
        for mut p in pending {
            debug_assert!(p.seq > expected_prev);
            for ek in p.entities_needing_type {
                let &tid = resolved_types.get(&ek).expect("all entities resolved in Step 3");
                p.touched_types.insert(tid);
            }
            let touched_entities = if p.touched_entities.len() <= CROSS_PROC_ENTITY_CAP {
                Some(p.touched_entities.into_iter().collect())
            } else {
                None
            };
            out.push(CrossProcCommitSummary {
                seq: p.seq,
                prev_seq: expected_prev,
                schema_epoch: schema.epoch,
                touched_types: p.touched_types.into_iter().collect(),
                touched_rel_kinds: p.touched_rel_kinds.into_iter().collect(),
                touched_entities,
            });
            expected_prev = p.seq;
        }
        Ok((schema, tip_maint, tip_seq, Some(out)))
    }

    /// Reads cross-process commit summaries with `seq > since_seq` derived from storage change
    /// journals. Returns `Ok(None)` when the caller must perform full invalidation.
    pub fn read_commit_summaries_since(&self, since_seq: u64) -> Result<Option<Vec<CrossProcCommitSummary>>> {
        Ok(self.read_cross_proc_catchup_snapshot(since_seq)?.3)
    }

    /// Resolves the exact `Arc<CompiledSchema>` for an already-open tracked read snapshot `ro`,
    /// reading `meta["maint_seq"]`, `meta["replacement_epoch"]`, and `meta["schema_epoch"]` so
    /// hardwood's tracked `Ranges` automatically observe schema, maintenance, and replacement
    /// commits. Returns `(schema, needs_publish)` so callers can invoke
    /// [`Self::publish_schema_monotonic`] *outside* the snapshot without violating lock order.
    pub fn resolve_schema_for_tracked_txn<R: KvRead>(&self, ro: &R) -> Result<(Arc<CompiledSchema>, bool)> {
        let _ = read_maint_seq(ro, &self.dbs)?;
        let cached = self.schema();
        if let Some(snapshot) = schema_after_reset(ro, &self.dbs, &cached)? {
            return Ok((snapshot, false));
        }
        let disk_epoch = read_schema_epoch(ro, &self.dbs)?;
        match disk_epoch.cmp(&cached.epoch) {
            std::cmp::Ordering::Equal => Ok((cached, false)),
            std::cmp::Ordering::Greater => Ok((Arc::new(load_schema(ro, &self.dbs)?), true)),
            std::cmp::Ordering::Less => Ok((Arc::new(load_schema(ro, &self.dbs)?), false)),
        }
    }

    /// Executes `f` inside a single read-only snapshot pinned to its matching `Arc<CompiledSchema>`,
    /// directly on the calling thread with zero actor hops (`KvStore::with_read`).
    ///
    /// On native-durability stores (`HardwoodKvStore`), skips the `meta["schema_epoch"]` B-tree
    /// descent whenever the snapshot's monotonic `txnid` matches `verified_seq` for the cached schema.
    pub fn with_read_pinned<R>(
        &self,
        f: impl FnOnce(&S::DirectRoTxn<'_>, &Arc<CompiledSchema>) -> Result<R>,
    ) -> Result<R> {
        self.with_read_pinned_inner(false, f)
    }

    /// Executes `f` inside a kept read snapshot (`with_read_kept`) pinned to its exact
    /// `Arc<CompiledSchema>`, reserved for long-running maintenance scans (`dump`,
    /// `visit_primary`, `check`, `backup`).
    pub fn with_read_pinned_kept<R>(
        &self,
        f: impl FnOnce(&S::DirectRoTxn<'_>, &Arc<CompiledSchema>) -> Result<R>,
    ) -> Result<R> {
        self.with_read_pinned_inner(true, f)
    }

    pub(super) fn with_read_pinned_inner<R>(
        &self,
        kept: bool,
        f: impl FnOnce(&S::DirectRoTxn<'_>, &Arc<CompiledSchema>) -> Result<R>,
    ) -> Result<R> {
        enum Step<R> {
            Done(R),
            Reload { schema: Arc<CompiledSchema>, disk_epoch: u64 },
            LookBack,
        }
        let mut f = Some(f);
        let mut looked_back = false;
        loop {
            let (cached, verified_seq) = {
                let st = self.schema_state.read();
                (Arc::clone(&st.schema), Arc::clone(&st.verified_seq))
            };
            let run_step = |ro: &S::DirectRoTxn<'_>| -> Result<Step<R>> {
                let seq = ro.txnid();
                if seq != 0 && verified_seq.load(Ordering::Acquire) == seq {
                    let func = f.take().expect("with_read_pinned closure invoked once");
                    return Ok(Step::Done(func(ro, &cached)?));
                }
                if let Some(snapshot) = schema_after_reset(ro, &self.dbs, &cached)? {
                    let func = f.take().expect("with_read_pinned closure invoked once");
                    return Ok(Step::Done(func(ro, &snapshot)?));
                }
                let disk_epoch = read_schema_epoch(ro, &self.dbs)?;
                if cached.epoch == disk_epoch {
                    if seq != 0 {
                        verified_seq.store(seq, Ordering::Release);
                    }
                    let func = f.take().expect("with_read_pinned closure invoked once");
                    return Ok(Step::Done(func(ro, &cached)?));
                }
                if disk_epoch < cached.epoch && !looked_back {
                    return Ok(Step::LookBack);
                }
                // mutant-skip: replace < with <= in Engine<S, C>::with_read_pinned_inner
                // Equal epochs returned above, so here they differ.
                if disk_epoch < cached.epoch {
                    let historical = load_schema(ro, &self.dbs)?;
                    let func = f.take().expect("with_read_pinned closure invoked once");
                    return Ok(Step::Done(func(ro, &Arc::new(historical))?));
                }
                let schema = Arc::new(load_schema(ro, &self.dbs)?);
                Ok(Step::Reload { schema, disk_epoch })
            };
            let step = if kept { self.store.with_read_kept(run_step)? } else { self.store.with_read(run_step)? };
            match step {
                Step::Done(res) => return Ok(res),
                Step::LookBack => {
                    self.forget_lost_schema()?;
                    looked_back = true;
                }
                Step::Reload { schema, disk_epoch } => {
                    let mut state = self.schema_state.write();
                    if disk_epoch > state.schema.epoch {
                        state.schema = schema;
                        state.verified_seq = Arc::new(AtomicU64::new(0));
                    }
                }
            }
        }
    }

    /// Goes back to the stored schema if a recovery lost the commit that made the one in use.
    fn forget_lost_schema(&self) -> Result<()> {
        let mut state = self.schema_state.write();
        let stored = self.store.with_read(|ro| {
            let lost = read_schema_epoch(ro, &self.dbs)? < state.schema.epoch;
            lost.then(|| load_schema(ro, &self.dbs)).transpose()
        })?;
        // A replacement is for the caller to adopt.
        if let Some(stored) = stored.filter(|stored| stored.replacement_epoch == state.schema.replacement_epoch) {
            state.schema = Arc::new(stored);
            state.verified_seq = Arc::new(AtomicU64::new(0));
        }
        Ok(())
    }

    /// Opens a read-only transaction pinned to the exact `Arc<CompiledSchema>` for its MVCC snapshot.
    ///
    /// A snapshot newer than the shared schema brings that up to date. One that is older reads by its own, unless a
    /// recovery lost the shared one: then the shared one goes back.
    pub fn begin_read_pinned(&self) -> Result<(S::RoTxn<'_>, Arc<CompiledSchema>)> {
        let mut looked_back = false;
        loop {
            let (cached, verified_seq) = {
                let st = self.schema_state.read();
                (Arc::clone(&st.schema), Arc::clone(&st.verified_seq))
            };
            let ro = self.store.begin_read()?;
            let seq = ro.txnid();
            if seq != 0 && verified_seq.load(Ordering::Acquire) == seq {
                return Ok((ro, cached));
            }
            if let Some(snapshot) = schema_after_reset(&ro, &self.dbs, &cached)? {
                return Ok((ro, snapshot));
            }
            let disk_epoch = read_schema_epoch(&ro, &self.dbs)?;
            if cached.epoch == disk_epoch {
                if seq != 0 {
                    verified_seq.store(seq, Ordering::Release);
                }
                return Ok((ro, cached));
            }
            if disk_epoch < cached.epoch && !looked_back {
                drop(ro);
                self.forget_lost_schema()?;
                looked_back = true;
                continue;
            }
            // mutant-skip: replace < with <= in Engine<S, C>::begin_read_pinned
            // Equal epochs returned above, so here they differ.
            if disk_epoch < cached.epoch {
                let historical = load_schema(&ro, &self.dbs)?;
                return Ok((ro, Arc::new(historical)));
            }
            let schema = load_schema(&ro, &self.dbs)?;
            drop(ro);
            {
                let mut state = self.schema_state.write();
                if disk_epoch > state.schema.epoch {
                    state.schema = Arc::new(schema);
                    state.verified_seq = Arc::new(AtomicU64::new(0));
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Key builders & read helpers
// ---------------------------------------------------------------------------

pub(super) fn validate_counter_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_COUNTER_NAME_BYTES {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("counter name length {} out of 1..={MAX_COUNTER_NAME_BYTES}", name.len()),
        ));
    }
    if name.as_bytes().contains(&0) {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "counter name must not contain NUL bytes"));
    }
    Ok(())
}

pub(super) fn counter_key(name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + name.len());
    key.push(SEQ_COUNTER_PREFIX);
    key.extend_from_slice(name.as_bytes());
    key
}

/// Atomically increments named transactional counter `name` inside `txn` and returns the new value (`1, 2, ...`).
pub fn next_counter_in_txn<W: KvMut>(txn: &mut W, dbs: &SystemDbs, name: &str) -> Result<u64> {
    next_counter_bounded_in_txn(txn, dbs, name, u64::MAX)
}

/// Atomically increments named transactional counter `name` inside `txn` iff the resulting value
/// is `<= max_value` (returning `ErrorCode::ResourceLimit` without mutating `sequences` otherwise).
pub fn next_counter_bounded_in_txn<W: KvMut>(txn: &mut W, dbs: &SystemDbs, name: &str, max_value: u64) -> Result<u64> {
    validate_counter_name(name)?;
    let key = counter_key(name);
    let next = match txn.get(dbs.sequences, &key)? {
        Some(bytes) => decode_u64_le(&bytes, "counter")?
            .checked_add(1)
            .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, format!("counter '{name}' u64 exhausted")))?,
        None => 1,
    };
    if next > max_value {
        return Err(ElmdbError::new(
            ErrorCode::ResourceLimit,
            format!("counter '{name}' would exceed maximum safe value {max_value}"),
        ));
    }
    txn.put(dbs.sequences, &key, &next.to_le_bytes())?;
    Ok(next)
}

/// Reads the current value of named transactional counter `name` (`0` if unset).
pub fn get_counter_in_txn<R: KvRead>(txn: &R, dbs: &SystemDbs, name: &str) -> Result<u64> {
    validate_counter_name(name)?;
    let key = counter_key(name);
    match txn.get(dbs.sequences, &key)? {
        Some(bytes) => decode_u64_le(&bytes, "counter"),
        None => Ok(0),
    }
}

/// Sets named transactional counter `name` to `value` inside `txn`.
pub fn set_counter_in_txn<W: KvMut>(txn: &mut W, dbs: &SystemDbs, name: &str, value: u64) -> Result<()> {
    validate_counter_name(name)?;
    let key = counter_key(name);
    txn.put(dbs.sequences, &key, &value.to_le_bytes())?;
    Ok(())
}

/// Lists all persisted named transactional counters (used by lossless `dump()`).
pub fn list_counters_in_txn<R: KvRead>(txn: &R, dbs: &SystemDbs) -> Result<BTreeMap<String, u64>> {
    let mut out = BTreeMap::new();
    let mut cur = txn.cursor(dbs.sequences)?;
    let prefix = [SEQ_COUNTER_PREFIX];
    let mut entry = cur.seek_ge(&prefix)?;
    while let Some((k, v)) = entry {
        if k.first() != Some(&SEQ_COUNTER_PREFIX) {
            break;
        }
        let name = std::str::from_utf8(&k[1..])
            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "non-UTF-8 counter name in sequences"))?;
        let val = decode_u64_le(&v, "counter")?;
        out.insert(name.to_owned(), val);
        entry = cur.next()?;
    }
    Ok(out)
}

pub(super) fn decode_u64_le(bytes: &[u8], label: &str) -> Result<u64> {
    let arr: [u8; 8] = bytes
        .as_ref()
        .try_into()
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, format!("corrupt u64 LE for {label}")))?;
    Ok(u64::from_le_bytes(arr))
}

pub(super) fn decode_u64_be(bytes: &[u8], label: &str) -> Result<u64> {
    let arr: [u8; 8] = bytes
        .as_ref()
        .try_into()
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, format!("corrupt u64 BE for {label}")))?;
    Ok(u64::from_be_bytes(arr))
}

pub(super) fn require_active_type(schema: &CompiledSchema, type_id: TypeId) -> Result<&crate::catalog::TypeDef> {
    let tdef = schema
        .type_by_id(type_id)
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing TypeDef {type_id:?}")))?;
    if tdef.archived {
        return Err(ElmdbError::new(
            ErrorCode::TypeArchived,
            format!("type '{}' is archived and read-only", tdef.name),
        ));
    }
    Ok(tdef)
}

enum ArchivedFieldFallback {
    InlineField(FieldId),
    SpilledBlob { fid: FieldId, expected_len: usize },
}

enum SingleFieldPlan {
    Absent,
    Ready(CanonicalValue),
    SpilledDeclared { fid: FieldId, expected_len: usize },
    SpilledExtra { archived_fallback: Option<ArchivedFieldFallback> },
}

pub fn read_single_field<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    ext_id: &str,
    field_name: &str,
) -> Result<Option<CanonicalValue>> {
    let Some(key) = lookup_ext_id_in_txn(txn, dbs, ext_id)? else {
        return Ok(None);
    };
    let Some(plan) = txn.get_with(dbs.entities, &key.to_ne_bytes(), |raw| -> Result<SingleFieldPlan> {
        let row_ref = PackedRowRef::parse(raw)?;
        let tdef = schema
            .type_by_id(row_ref.header().type_id)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "row references unknown TypeId"))?;
        let lookup = tdef.field_lookup();
        let fields = tdef.fields();

        // Tier 1 (Active Declared): exclusively owns its name (never overridden by `extra` or archived).
        if let Some(&idx) = lookup.active_by_name.get(field_name) {
            let fid = fields[idx].id;
            return match row_ref.probe_field_dir(fid)? {
                None => Ok(SingleFieldPlan::Absent),
                Some(crate::row::FieldDirProbe::SpilledBlob { expected_len }) => {
                    Ok(SingleFieldPlan::SpilledDeclared { fid, expected_len })
                }
                Some(crate::row::FieldDirProbe::Inline { fflags, val_off }) => {
                    Ok(SingleFieldPlan::Ready(row_ref.decode_inline_dir_hit(fflags, val_off)?.into_owned()))
                }
            };
        }

        // Tier 2 (`extra`) > Tier 3 (`Archived Declared`, highest `FieldId` first in `archived_by_name`).
        if row_ref.header().has_extra() {
            if row_ref.header().extra_spilled() {
                let mut archived_fallback = None;
                if let Some(arch_idxs) = lookup.archived_by_name.get(field_name) {
                    for &idx in arch_idxs {
                        let fid = fields[idx].id;
                        if let Some(probe) = row_ref.probe_field_dir(fid)? {
                            archived_fallback = Some(match probe {
                                crate::row::FieldDirProbe::Inline { .. } => ArchivedFieldFallback::InlineField(fid),
                                crate::row::FieldDirProbe::SpilledBlob { expected_len } => {
                                    ArchivedFieldFallback::SpilledBlob { fid, expected_len }
                                }
                            });
                            break;
                        }
                    }
                }
                return Ok(SingleFieldPlan::SpilledExtra { archived_fallback });
            }
            if let Some(extra_val) = row_ref.get_inline_extra_field(field_name)? {
                return Ok(SingleFieldPlan::Ready(extra_val));
            }
        }

        if let Some(arch_idxs) = lookup.archived_by_name.get(field_name) {
            for &idx in arch_idxs {
                let fid = fields[idx].id;
                if let Some(probe) = row_ref.probe_field_dir(fid)? {
                    return match probe {
                        crate::row::FieldDirProbe::SpilledBlob { expected_len } => {
                            Ok(SingleFieldPlan::SpilledDeclared { fid, expected_len })
                        }
                        crate::row::FieldDirProbe::Inline { fflags, val_off } => {
                            Ok(SingleFieldPlan::Ready(row_ref.decode_inline_dir_hit(fflags, val_off)?.into_owned()))
                        }
                    };
                }
            }
        }
        Ok(SingleFieldPlan::Absent)
    })?
    else {
        return Ok(None);
    };

    let val_opt = match plan {
        SingleFieldPlan::Absent => None,
        SingleFieldPlan::Ready(v) => Some(v),
        SingleFieldPlan::SpilledDeclared { fid, expected_len } => {
            let v = txn
                .get_with(dbs.blobs, &blob_key(key, fid), |raw| {
                    crate::row::decode_spilled_blob_value(expected_len, raw)
                })?
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for field {fid:?}")))?;
            Some(v)
        }
        SingleFieldPlan::SpilledExtra { archived_fallback } => {
            let extra_hit = txn
                .get_with(dbs.blobs, &blob_key(key, EXTRA_BLOB_FIELD_ID), |raw| {
                    crate::row::lookup_spilled_extra_blob(raw, field_name)
                })?
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing spilled ExtraFields blob"))?;
            match extra_hit {
                Some(v) => Some(v),
                None => match archived_fallback {
                    None => None,
                    Some(ArchivedFieldFallback::InlineField(fid)) => read_packed_field(txn, dbs, key, fid)?.flatten(),
                    Some(ArchivedFieldFallback::SpilledBlob { fid, expected_len }) => {
                        let v = txn
                            .get_with(dbs.blobs, &blob_key(key, fid), |raw| {
                                crate::row::decode_spilled_blob_value(expected_len, raw)
                            })?
                            .ok_or_else(|| {
                                ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for field {fid:?}"))
                            })?;
                        Some(v)
                    }
                },
            }
        }
    };

    let Some(mut val) = val_opt else {
        return Ok(None);
    };
    let mut ref_cache = FxHashMap::default();
    resolve_value_refs_in_txn(txn, dbs, &mut val, &mut ref_cache)?;
    Ok(Some(val))
}

/// Looks up an entity's internal `EntityKey` by external ID within an active transaction.
pub fn lookup_ext_id_in_txn<R: KvRead>(txn: &R, dbs: &SystemDbs, ext_id: &str) -> Result<Option<EntityKey>> {
    txn.get_with(dbs.ext_id, ext_id.as_bytes(), |bytes| Ok(EntityKey(decode_u64_le(bytes, "ext_id")?)))
}

/// Lists outgoing relations for `ext_id` within an active read/write transaction.
pub fn read_relations_out_in_txn<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    ext_id: &str,
    rel_kind: Option<&str>,
) -> Result<Vec<StoredEdge>> {
    read_relations_for_ext_id(txn, schema, dbs, TAG_ADJ_OUT, ext_id, rel_kind, None)
}

/// Lists outgoing relations for `ext_id`. With `far_filter`, only those to that entity: the cost then
/// follows the shorter of the two edge lists, not the out-degree of `ext_id`.
pub fn read_relations_out_filtered_in_txn<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    ext_id: &str,
    rel_kind: Option<&str>,
    far_filter: Option<EntityKey>,
) -> Result<Vec<StoredEdge>> {
    read_relations_for_ext_id(txn, schema, dbs, TAG_ADJ_OUT, ext_id, rel_kind, far_filter)
}

/// Lists incoming relations for `ext_id` within an active read/write transaction.
pub fn read_relations_in_in_txn<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    ext_id: &str,
    rel_kind: Option<&str>,
) -> Result<Vec<StoredEdge>> {
    read_relations_for_ext_id(txn, schema, dbs, TAG_ADJ_IN, ext_id, rel_kind, None)
}

/// Lists incoming relations for `ext_id`. With `far_filter`, only those from that entity: the cost then
/// follows the shorter of the two edge lists, not the in-degree of `ext_id`.
pub fn read_relations_in_filtered_in_txn<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    ext_id: &str,
    rel_kind: Option<&str>,
    far_filter: Option<EntityKey>,
) -> Result<Vec<StoredEdge>> {
    read_relations_for_ext_id(txn, schema, dbs, TAG_ADJ_IN, ext_id, rel_kind, far_filter)
}

pub(super) fn read_relations_for_ext_id<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    tag: u8,
    ext_id: &str,
    rel_kind: Option<&str>,
    far_filter: Option<EntityKey>,
) -> Result<Vec<StoredEdge>> {
    let Some(node) = lookup_ext_id_in_txn(txn, dbs, ext_id)? else {
        return Ok(Vec::new());
    };
    let kind_filter = match rel_kind {
        Some(name) => Some(
            schema
                .relation_by_name_any(name)
                .ok_or_else(|| ElmdbError::new(ErrorCode::UnknownRelation, format!("unknown relation '{name}'")))?
                .id,
        ),
        None => None,
    };
    read_adj_edges(txn, schema, dbs, tag, node, kind_filter, far_filter)
}

pub fn read_commit_seq<R: KvRead>(txn: &R, dbs: &SystemDbs) -> Result<u64> {
    Ok(txn.get_with(dbs.meta, META_COMMIT_SEQ_KEY, |b| decode_u64_le(b, "commit_seq"))?.unwrap_or(0))
}

/// Reads the maintenance sequence, which rises with every write to index data that no row delta covers.
pub fn read_maint_seq<R: KvRead>(txn: &R, dbs: &SystemDbs) -> Result<u64> {
    Ok(txn.get_with(dbs.meta, META_MAINT_SEQ_KEY, |b| decode_u64_le(b, "maint_seq"))?.unwrap_or(0))
}

/// Raises the maintenance sequence in the write that commits as `commit_seq` (see [`persist_schema`]), and returns it
/// from before and after.
pub(super) fn bump_maint_seq<W: KvMut>(txn: &mut W, dbs: &SystemDbs, commit_seq: u64) -> Result<(u64, u64)> {
    let last = read_maint_seq(txn, dbs)?;
    let next = last.saturating_add(1).max(commit_seq);
    txn.put(dbs.meta, META_MAINT_SEQ_KEY, &next.to_le_bytes())?;
    Ok((last, next))
}

pub(super) fn read_generation<R: KvRead>(txn: &R, dbs: &SystemDbs, key: &[u8]) -> Result<u64> {
    Ok(read_optional_generation(txn, dbs, key)?.unwrap_or(0))
}

pub(super) fn read_optional_generation<R: KvRead>(txn: &R, dbs: &SystemDbs, key: &[u8]) -> Result<Option<u64>> {
    txn.get(dbs.meta, key)?
        .map(|bytes| {
            bytes
                .as_ref()
                .try_into()
                .map(u64::from_be_bytes)
                .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid generation counter"))
        })
        .transpose()
}

// Readers of a reset database can continue when the entire catalog is
// unchanged. The reset snapshot must stay local: publishing it would also
// advance the handle's write fence without an explicit adoption.
fn schema_after_reset<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    cached: &CompiledSchema,
) -> Result<Option<Arc<CompiledSchema>>> {
    let generation = read_generation(txn, dbs, b"replacement_epoch")?;
    if generation == cached.replacement_epoch {
        return Ok(None);
    }
    let mut snapshot = load_schema(txn, dbs)?;
    let cursor_epoch = std::mem::replace(&mut snapshot.cursor_epoch, cached.cursor_epoch);
    let epoch = std::mem::replace(&mut snapshot.epoch, cached.epoch);
    snapshot.replacement_epoch = cached.replacement_epoch;
    if &snapshot != cached {
        return Err(ElmdbError::new(ErrorCode::DataReplaced, "catalog replaced; adopt the replacement before reading"));
    }
    snapshot.replacement_epoch = generation;
    snapshot.epoch = epoch;
    snapshot.cursor_epoch = cursor_epoch;
    Ok(Some(Arc::new(snapshot)))
}

pub(super) fn verify_dataset<R: KvRead>(txn: &R, dbs: &SystemDbs, schema: &CompiledSchema) -> Result<()> {
    if read_generation(txn, dbs, b"replacement_epoch")? != schema.replacement_epoch {
        return Err(ElmdbError::new(
            ErrorCode::DataReplaced,
            "database replaced; adopt the replacement before continuing",
        ));
    }
    Ok(())
}

pub fn read_schema_epoch<R: KvRead>(txn: &R, dbs: &SystemDbs) -> Result<u64> {
    match txn.get(dbs.meta, META_SCHEMA_EPOCH_KEY)? {
        Some(bytes) => Ok(u64::from_le_bytes(
            bytes.as_ref().try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt schema_epoch"))?,
        )),
        None => Ok(0),
    }
}

/// Stores `schema` in the write that commits as `commit_seq`, and raises its epoch to that.
///
/// A recovery after a failed sync can lose the commit that raised a counter, while this process still knows its value.
/// Storage never gives out a commit's number twice, so a counter that follows it never stands for something else later.
pub(super) fn persist_schema<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    schema: &mut CompiledSchema,
    commit_seq: u64,
) -> Result<()> {
    schema.epoch = schema.epoch.max(commit_seq);
    let bytes = serde_json::to_vec(schema).map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;
    txn.put(dbs.meta, META_SCHEMA_KEY, &bytes)?;
    txn.put(dbs.meta, META_SCHEMA_EPOCH_KEY, &schema.epoch.to_le_bytes())?;
    txn.put(dbs.meta, META_COMMIT_SEQ_KEY, &commit_seq.to_le_bytes())?;
    Ok(())
}

/// Counts entities of `type_id` in O(log N) via `KvRead::count_in` on `TAG_TYPE_LIVE` (and
/// `TAG_TYPE_TRASHED` when `include_trashed` is `true`). Returns `Ok(None)` on a store without
/// counted B-trees.
pub fn count_type_keys<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    include_trashed: bool,
) -> Result<Option<u64>> {
    pub(super) fn count_for_tag<R: KvRead>(txn: &R, dbs: &SystemDbs, tag: u8, type_id: TypeId) -> Result<Option<u64>> {
        let tid_be = type_id.0.to_be_bytes();
        let lo = [tag, tid_be[0], tid_be[1]];
        let hi_buf;
        let hi: &[u8] = match type_id.0.checked_add(1) {
            Some(next_tid) => {
                let nbe = next_tid.to_be_bytes();
                hi_buf = [tag, nbe[0], nbe[1]];
                &hi_buf
            }
            None => {
                hi_buf = [tag + 1, 0, 0];
                &hi_buf[..1]
            }
        };
        Ok(txn.count_in(dbs.adj, std::ops::Bound::Included(&lo), std::ops::Bound::Excluded(hi))?)
    }

    let Some(live) = count_for_tag(txn, dbs, TAG_TYPE_LIVE, type_id)? else {
        return Ok(None);
    };
    if !include_trashed {
        return Ok(Some(live));
    }
    let Some(trashed) = count_for_tag(txn, dbs, TAG_TYPE_TRASHED, type_id)? else {
        return Ok(None);
    };
    Ok(Some(live.saturating_add(trashed)))
}

pub(super) fn scan_type_keys_for_tag_directed<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    (tag, type_id): (u8, TypeId),
    boundary_exclusive: Option<EntityKey>,
    max_inclusive: Option<EntityKey>,
    reverse: bool,
    limit: usize,
) -> Result<Vec<EntityKey>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let mut prefix = [0u8; 3];
    prefix[0] = tag;
    prefix[1..3].copy_from_slice(&type_id.0.to_be_bytes());

    let mut lo = [0u8; 11];
    lo[0..3].copy_from_slice(&prefix);
    if !reverse && let Some(after) = boundary_exclusive {
        let Some(next_k) = after.0.checked_add(1) else {
            return Ok(Vec::new());
        };
        lo[3..11].copy_from_slice(&next_k.to_be_bytes());
    }

    let hi_key_buf: [u8; 11];
    let hi_prefix_buf: [u8; 3];
    let hi_bound: std::ops::Bound<&[u8]> = if reverse && let Some(before) = boundary_exclusive {
        if before.0 == 0 {
            return Ok(Vec::new());
        }
        let mut h = [0u8; 11];
        h[0..3].copy_from_slice(&prefix);
        h[3..11].copy_from_slice(&before.to_be_bytes());
        hi_key_buf = h;
        std::ops::Bound::Excluded(&hi_key_buf)
    } else if let Some(max_k) = max_inclusive {
        let mut h = [0u8; 11];
        h[0..3].copy_from_slice(&prefix);
        h[3..11].copy_from_slice(&max_k.to_be_bytes());
        if lo > h {
            return Ok(Vec::new());
        }
        hi_key_buf = h;
        std::ops::Bound::Included(&hi_key_buf)
    } else {
        match type_id.0.checked_add(1) {
            Some(next_tid) => {
                let nbe = next_tid.to_be_bytes();
                hi_prefix_buf = [tag, nbe[0], nbe[1]];
                std::ops::Bound::Excluded(&hi_prefix_buf)
            }
            None => {
                hi_prefix_buf = [tag + 1, 0, 0];
                std::ops::Bound::Excluded(&hi_prefix_buf[..1])
            }
        }
    };

    if let Some(rows) = txn.scan_range_bounded(dbs.adj, std::ops::Bound::Included(&lo), hi_bound, reverse, limit)? {
        let mut keys = Vec::with_capacity(rows.len());
        for (k, _) in rows {
            if k.len() != 11 || k[0..3] != prefix {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt type membership key in adj"));
            }
            keys.push(EntityKey::from_be_bytes(k[3..11].try_into().expect("8")));
        }
        return Ok(keys);
    }

    let mut keys = Vec::new();
    txn.scan_with(dbs.adj, std::ops::Bound::Included(&lo), hi_bound, reverse, |k, _| -> Result<_> {
        if k.len() != 11 || k[0..3] != prefix {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt type membership key in adj"));
        }
        keys.push(EntityKey::from_be_bytes(k[3..11].try_into().expect("8")));
        if keys.len() == limit { Ok(std::ops::ControlFlow::Break(())) } else { Ok(std::ops::ControlFlow::Continue(())) }
    })?;
    Ok(keys)
}

/// Scans ONLY live (non-trashed) `EntityKey`s of `type_id` strictly greater than `after_exclusive`
/// and `<= max_inclusive` in ascending order without touching `dbs.entities`.
pub fn scan_live_type_keys_in_range<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    after_exclusive: Option<EntityKey>,
    max_inclusive: Option<EntityKey>,
    limit: usize,
) -> Result<Vec<EntityKey>> {
    scan_type_keys_for_tag_directed(txn, dbs, (TAG_TYPE_LIVE, type_id), after_exclusive, max_inclusive, false, limit)
}

/// Scans ONLY live (non-trashed) `EntityKey`s of `type_id` in ascending (`reverse = false`,
/// `ek > boundary_exclusive`) or descending (`reverse = true`, `ek < boundary_exclusive`) order.
pub fn scan_live_type_keys_directed<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    boundary_exclusive: Option<EntityKey>,
    reverse: bool,
    limit: usize,
) -> Result<Vec<EntityKey>> {
    scan_type_keys_for_tag_directed(txn, dbs, (TAG_TYPE_LIVE, type_id), boundary_exclusive, None, reverse, limit)
}

/// Scans up to `limit` live (non-trashed) `EntityKey`s of `type_id` starting at 0-based `offset`
/// in ascending (`reverse = false`) or descending (`reverse = true`) order using O(log N)
/// `KvRead::rank` + `KvRead::select` on `TAG_TYPE_LIVE`.
///
/// Returns `Ok(None)` on a store without counted B-trees.
pub fn scan_live_type_keys_by_offset<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    reverse: bool,
    offset: u64,
    limit: usize,
) -> Result<Option<Vec<EntityKey>>> {
    let tid_be = type_id.0.to_be_bytes();
    let prefix = [TAG_TYPE_LIVE, tid_be[0], tid_be[1]];
    let hi_buf;
    let hi: &[u8] = match type_id.0.checked_add(1) {
        Some(next_tid) => {
            let nbe = next_tid.to_be_bytes();
            hi_buf = [TAG_TYPE_LIVE, nbe[0], nbe[1]];
            &hi_buf
        }
        None => {
            hi_buf = [TAG_TYPE_LIVE + 1, 0, 0];
            &hi_buf[..1]
        }
    };
    let (Some(base_rank), Some(end_rank)) = (txn.rank(dbs.adj, &prefix)?, txn.rank(dbs.adj, hi)?) else {
        return Ok(None);
    };
    if limit == 0 {
        return Ok(Some(Vec::new()));
    }
    let total = end_rank.saturating_sub(base_rank);
    if offset >= total {
        return Ok(Some(Vec::new()));
    }
    let target_rank = if !reverse { base_rank + offset } else { end_rank - 1 - offset };
    let Some(sel_opt) = txn.select(dbs.adj, target_rank)? else {
        return Ok(None);
    };
    let Some((sel_k, _)) = sel_opt else {
        return Ok(Some(Vec::new()));
    };
    if sel_k.len() != 11 || sel_k[0..3] != prefix {
        return Ok(Some(Vec::new()));
    }
    let mut cur = txn.cursor(dbs.adj)?;
    let mut step = cur.seek_ge(&sel_k)?;
    let mut keys = Vec::with_capacity(limit.min(4096));
    while let Some((k, _)) = step {
        if k.len() != 11 || k[0..3] != prefix {
            break;
        }
        keys.push(EntityKey::from_be_bytes(k[3..11].try_into().expect("8")));
        if keys.len() >= limit {
            break;
        }
        step = if reverse { cur.prev()? } else { cur.next()? };
    }
    Ok(Some(keys))
}

/// Scans all (live + trashed) `EntityKey`s of `type_id` in ascending order.
pub fn scan_type_keys<R: KvRead>(txn: &R, dbs: &SystemDbs, type_id: TypeId) -> Result<Vec<EntityKey>> {
    scan_type_keys_in_range(txn, dbs, type_id, None, None, usize::MAX)
}

/// Scans all (live + trashed) `EntityKey`s of `type_id` strictly greater than `after_exclusive`
/// and `<= max_inclusive`, returning at most `limit` keys in ascending order via two-way merge of
/// `TAG_TYPE_LIVE` and `TAG_TYPE_TRASHED`.
pub fn scan_type_keys_in_range<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    after_exclusive: Option<EntityKey>,
    max_inclusive: Option<EntityKey>,
    limit: usize,
) -> Result<Vec<EntityKey>> {
    scan_all_type_keys_merged(txn, dbs, type_id, after_exclusive, max_inclusive, false, limit)
}

/// Scans all (live + trashed) `EntityKey`s of `type_id` in ascending (`reverse = false`,
/// `ek > boundary_exclusive`) or descending (`reverse = true`, `ek < boundary_exclusive`) order.
pub fn scan_all_type_keys_directed<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    boundary_exclusive: Option<EntityKey>,
    reverse: bool,
    limit: usize,
) -> Result<Vec<EntityKey>> {
    scan_all_type_keys_merged(txn, dbs, type_id, boundary_exclusive, None, reverse, limit)
}

fn scan_all_type_keys_merged<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    boundary_exclusive: Option<EntityKey>,
    max_inclusive: Option<EntityKey>,
    reverse: bool,
    limit: usize,
) -> Result<Vec<EntityKey>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let live = scan_type_keys_for_tag_directed(
        txn,
        dbs,
        (TAG_TYPE_LIVE, type_id),
        boundary_exclusive,
        max_inclusive,
        reverse,
        limit,
    )?;
    let trashed = scan_type_keys_for_tag_directed(
        txn,
        dbs,
        (TAG_TYPE_TRASHED, type_id),
        boundary_exclusive,
        max_inclusive,
        reverse,
        limit,
    )?;
    if trashed.is_empty() {
        return Ok(live);
    }
    if live.is_empty() {
        return Ok(trashed);
    }
    let out_cap = live.len().saturating_add(trashed.len()).min(limit);
    let mut merged = Vec::with_capacity(out_cap);
    let (mut i, mut j) = (0usize, 0usize);
    while merged.len() < limit {
        match (live.get(i), trashed.get(j)) {
            (Some(&a), Some(&b)) => match if reverse { b.cmp(&a) } else { a.cmp(&b) } {
                std::cmp::Ordering::Less => {
                    merged.push(a);
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    merged.push(b);
                    j += 1;
                }
                std::cmp::Ordering::Equal => {
                    merged.push(a);
                    i += 1;
                    j += 1;
                }
            },
            (Some(&a), None) => {
                merged.push(a);
                i += 1;
            }
            (None, Some(&b)) => {
                merged.push(b);
                j += 1;
            }
            (None, None) => break,
        }
    }
    Ok(merged)
}

pub(super) fn max_type_key_for_tag<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    tag: u8,
    type_id: TypeId,
) -> Result<Option<EntityKey>> {
    let mut prefix = [0u8; 3];
    prefix[0] = tag;
    prefix[1..3].copy_from_slice(&type_id.0.to_be_bytes());
    let mut upper = [0u8; 11];
    upper[0..3].copy_from_slice(&prefix);
    upper[3..11].copy_from_slice(&u64::MAX.to_be_bytes());
    let mut cur = txn.cursor(dbs.adj)?;
    let entry = match cur.seek_ge(&upper)? {
        Some((k, _)) if k.len() == 11 && k[0..3] == prefix => Some((k, ())),
        Some(_) => cur.prev()?.map(|(k, _)| (k, ())),
        None => cur.last()?.map(|(k, _)| (k, ())),
    };
    if let Some((k, ())) = entry
        && k.len() == 11
        && k[0..3] == prefix
    {
        return Ok(Some(EntityKey::from_be_bytes(k[3..11].try_into().expect("8"))));
    }
    Ok(None)
}

/// Returns the highest `EntityKey` currently present for `type_id` across live and trashed ranges, in O(log N).
pub fn max_type_key<R: KvRead>(txn: &R, dbs: &SystemDbs, type_id: TypeId) -> Result<Option<EntityKey>> {
    let max_live = max_type_key_for_tag(txn, dbs, TAG_TYPE_LIVE, type_id)?;
    let max_trashed = max_type_key_for_tag(txn, dbs, TAG_TYPE_TRASHED, type_id)?;
    Ok(match (max_live, max_trashed) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    })
}

/// Reads only the un-decompressed `RowHeader` (`type_id`, `ext_id`, `trashed` flags) directly
/// from `dbs.entities` without decompressing the row payload or decoding any fields.
pub fn read_row_header<R: KvRead>(txn: &R, dbs: &SystemDbs, key: EntityKey) -> Result<Option<RowHeader>> {
    txn.get_with(dbs.entities, &key.to_ne_bytes(), |raw| Ok(decode_row_header_ref(raw)?.0.to_owned()))
}

/// Decodes a single declared `FieldId` from primary storage via O(log F) `FieldDir` binary search,
/// skipping sibling fields, `ExtraFields`, and unrelated spilled blobs.
/// Returns `Ok(None)` if the entity does not exist, `Ok(Some(None))` if the field is absent.
pub fn read_packed_field<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    field: FieldId,
) -> Result<Option<Option<CanonicalValue>>> {
    enum FieldOutcome {
        Absent,
        Ready(CanonicalValue),
        Spilled(usize),
    }
    let Some(outcome) = txn.get_with(dbs.entities, &key.to_ne_bytes(), |raw| -> Result<FieldOutcome> {
        let row_ref = PackedRowRef::parse(raw)?;
        match row_ref.probe_field_dir(field)? {
            None => Ok(FieldOutcome::Absent),
            Some(crate::row::FieldDirProbe::SpilledBlob { expected_len }) => Ok(FieldOutcome::Spilled(expected_len)),
            Some(crate::row::FieldDirProbe::Inline { fflags, val_off }) => {
                Ok(FieldOutcome::Ready(row_ref.decode_inline_dir_hit(fflags, val_off)?.into_owned()))
            }
        }
    })?
    else {
        return Ok(None);
    };
    match outcome {
        FieldOutcome::Absent => Ok(Some(None)),
        FieldOutcome::Ready(v) => Ok(Some(Some(v))),
        FieldOutcome::Spilled(expected_len) => {
            let v = txn
                .get_with(dbs.blobs, &blob_key(key, field), |raw| {
                    crate::row::decode_spilled_blob_value(expected_len, raw)
                })?
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for field {field:?}")))?;
            Ok(Some(Some(v)))
        }
    }
}

pub fn hydrate_planned_blobs_in_txn<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    row: &mut PackedRow,
    need_spilled_extra: bool,
    planned_blobs: &[(FieldId, usize)],
) -> Result<()> {
    let total = usize::from(need_spilled_extra) + planned_blobs.len();
    if total == 0 {
        return Ok(());
    }
    if total == 1 {
        if need_spilled_extra {
            txn.get_with(dbs.blobs, &blob_key(key, EXTRA_BLOB_FIELD_ID), |raw| {
                crate::row::decode_spilled_extra_blob_into(raw, &mut row.extra)
            })?
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing spilled ExtraFields blob"))?;
        } else {
            let (fid, expected_len) = planned_blobs[0];
            let v = txn
                .get_with(dbs.blobs, &blob_key(key, fid), |raw| {
                    crate::row::decode_spilled_blob_value(expected_len, raw)
                })?
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for field {fid:?}")))?;
            row.fields.insert(fid, v);
        }
        return Ok(());
    }

    // `EXTRA_BLOB_FIELD_ID = FieldId(0)` followed by strictly ascending `FieldDir` `FieldId`s
    // forms a strictly sorted ascending sequence of 10-byte `[key_be(8B) || fid_be(2B)]` keys.
    let mut keys: Vec<[u8; 10]> = Vec::with_capacity(total);
    if need_spilled_extra {
        keys.push(blob_key(key, EXTRA_BLOB_FIELD_ID));
    }
    for &(fid, _) in planned_blobs {
        keys.push(blob_key(key, fid));
    }
    let extra_offset = usize::from(need_spilled_extra);
    txn.get_many_with(dbs.blobs, &keys, |idx, opt_raw| -> Result<()> {
        if need_spilled_extra && idx == 0 {
            let raw =
                opt_raw.ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing spilled ExtraFields blob"))?;
            crate::row::decode_spilled_extra_blob_into(raw, &mut row.extra)?;
        } else {
            let (fid, expected_len) = planned_blobs[idx - extra_offset];
            let raw = opt_raw
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for field {fid:?}")))?;
            let v = crate::row::decode_spilled_blob_value(expected_len, raw)?;
            row.fields.insert(fid, v);
        }
        Ok(())
    })
}

/// Decodes a `PackedRow` (resolving any spilled blobs) directly from primary storage.
pub fn read_packed_row<R: KvRead>(txn: &R, dbs: &SystemDbs, key: EntityKey) -> Result<Option<PackedRow>> {
    let Some((mut packed, need_extra, planned_blobs)) = txn.get_with(dbs.entities, &key.to_ne_bytes(), |raw| {
        PackedRowRef::parse(raw)?.decode_inline_and_plan_blobs(true, true, |_| true)
    })?
    else {
        return Ok(None);
    };
    hydrate_planned_blobs_in_txn(txn, dbs, key, &mut packed, need_extra, &planned_blobs)?;
    Ok(Some(packed))
}

/// Reads and decodes only the declared fields matching `include`, skipping unprojected fields,
/// blobs, and `ExtraFields`.
pub fn read_packed_row_projected<R: KvRead, P: Fn(FieldId) -> bool>(
    txn: &R,
    dbs: &SystemDbs,
    key: EntityKey,
    include: P,
) -> Result<Option<PackedRow>> {
    let Some((mut packed, need_extra, planned_blobs)) = txn.get_with(dbs.entities, &key.to_ne_bytes(), |raw| {
        PackedRowRef::parse(raw)?.decode_inline_and_plan_blobs(false, false, &include)
    })?
    else {
        return Ok(None);
    };
    hydrate_planned_blobs_in_txn(txn, dbs, key, &mut packed, need_extra, &planned_blobs)?;
    Ok(Some(packed))
}

fn any_adj_raw_with_cursor<'a, C: KvCursor<'a>, F>(
    cur: &mut C,
    tag: u8,
    node: EntityKey,
    kinds: &[RelKindId],
    mut f: F,
) -> Result<bool>
where
    F: FnMut(EntityKey, f64, RelKindId) -> Result<bool>,
{
    if kinds.is_empty() {
        let mut prefix = [0u8; 9];
        prefix[0] = tag;
        prefix[1..9].copy_from_slice(&node.to_be_bytes());
        let mut entry = cur.seek_ge(&prefix)?;
        while let Some((k, v)) = entry {
            if k.len() != 19 || k[0] != tag || EntityKey::from_be_bytes(k[1..9].try_into().expect("8")) != node {
                break;
            }
            if v.len() != 16 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt adj entry value length"));
            }
            let kind = RelKindId(u16::from_be_bytes(k[9..11].try_into().expect("2")));
            let peer = EntityKey::from_be_bytes(v[0..8].try_into().expect("8"));
            let weight = f64::from_bits(u64::from_le_bytes(v[8..16].try_into().expect("8")));
            if f(peer, weight, kind)? {
                return Ok(true);
            }
            entry = cur.next()?;
        }
    } else {
        for (i, &kind) in kinds.iter().enumerate() {
            if kinds[..i].contains(&kind) {
                continue;
            }
            let mut prefix = [0u8; 11];
            prefix[0] = tag;
            prefix[1..9].copy_from_slice(&node.to_be_bytes());
            prefix[9..11].copy_from_slice(&kind.0.to_be_bytes());
            let mut entry = cur.seek_ge(&prefix)?;
            while let Some((k, v)) = entry {
                if k.len() != 19
                    || k[0] != tag
                    || EntityKey::from_be_bytes(k[1..9].try_into().expect("8")) != node
                    || u16::from_be_bytes(k[9..11].try_into().expect("2")) != kind.0
                {
                    break;
                }
                if v.len() != 16 {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt adj entry value length"));
                }
                let peer = EntityKey::from_be_bytes(v[0..8].try_into().expect("8"));
                let weight = f64::from_bits(u64::from_le_bytes(v[8..16].try_into().expect("8")));
                if f(peer, weight, kind)? {
                    return Ok(true);
                }
                entry = cur.next()?;
            }
        }
    }
    Ok(false)
}

/// Visits outgoing edges `(target_entity, weight, kind)` from `src` using a caller-owned cursor on `dbs.adj`.
pub fn visit_adj_out_with_cursor<'a, C: KvCursor<'a>, F>(
    cur: &mut C,
    src: EntityKey,
    kinds: &[RelKindId],
    mut f: F,
) -> Result<()>
where
    F: FnMut(EntityKey, f64, RelKindId) -> Result<()>,
{
    any_adj_out_with_cursor(cur, src, kinds, |peer, weight, kind| {
        f(peer, weight, kind)?;
        Ok(false)
    })?;
    Ok(())
}

/// Tests outgoing edges in cursor order, stopping as soon as the predicate succeeds.
pub fn any_adj_out_with_cursor<'a, C: KvCursor<'a>, F>(
    cur: &mut C,
    src: EntityKey,
    kinds: &[RelKindId],
    f: F,
) -> Result<bool>
where
    F: FnMut(EntityKey, f64, RelKindId) -> Result<bool>,
{
    any_adj_raw_with_cursor(cur, TAG_ADJ_OUT, src, kinds, f)
}

/// A single lower-bound probe, independent of the degree of this vertex.
pub fn has_incoming_edges<'a, C: KvCursor<'a>>(cur: &mut C, node: EntityKey) -> Result<bool> {
    let mut prefix = [0; 9];
    prefix[0] = TAG_ADJ_IN;
    prefix[1..].copy_from_slice(&node.to_be_bytes());
    Ok(cur.seek_ge(&prefix)?.is_some_and(|(key, _)| key.starts_with(&prefix)))
}

/// Visits incoming edges `(source_entity, weight, kind)` into `dst` using a caller-owned cursor on `dbs.adj`.
pub fn visit_adj_in_with_cursor<'a, C: KvCursor<'a>, F>(
    cur: &mut C,
    dst: EntityKey,
    kinds: &[RelKindId],
    mut f: F,
) -> Result<()>
where
    F: FnMut(EntityKey, f64, RelKindId) -> Result<()>,
{
    any_adj_in_with_cursor(cur, dst, kinds, |peer, weight, kind| {
        f(peer, weight, kind)?;
        Ok(false)
    })?;
    Ok(())
}

/// Tests incoming edges in cursor order, stopping as soon as the predicate succeeds.
pub fn any_adj_in_with_cursor<'a, C: KvCursor<'a>, F>(
    cur: &mut C,
    dst: EntityKey,
    kinds: &[RelKindId],
    f: F,
) -> Result<bool>
where
    F: FnMut(EntityKey, f64, RelKindId) -> Result<bool>,
{
    any_adj_raw_with_cursor(cur, TAG_ADJ_IN, dst, kinds, f)
}

/// Visits outgoing edges `(target_entity, weight, kind)` from `src` filtered to `kinds` (empty = all kinds)
/// directly from `adj_out` values with zero `relations` lookups and zero allocations.
pub(super) fn visit_adj_out_raw<R: KvRead, F>(
    txn: &R,
    dbs: &SystemDbs,
    src: EntityKey,
    kinds: &[RelKindId],
    f: F,
) -> Result<()>
where
    F: FnMut(EntityKey, f64, RelKindId) -> Result<()>,
{
    let mut cur = txn.cursor(dbs.adj)?;
    visit_adj_out_with_cursor(&mut cur, src, kinds, f)
}

/// Visits incoming edges `(source_entity, weight, kind)` into `dst` filtered to `kinds` (empty = all kinds)
/// directly from `adj_in` values with zero `relations` lookups and zero allocations.
pub(super) fn visit_adj_in_raw<R: KvRead, F>(
    txn: &R,
    dbs: &SystemDbs,
    dst: EntityKey,
    kinds: &[RelKindId],
    f: F,
) -> Result<()>
where
    F: FnMut(EntityKey, f64, RelKindId) -> Result<()>,
{
    let mut cur = txn.cursor(dbs.adj)?;
    visit_adj_in_with_cursor(&mut cur, dst, kinds, f)
}

/// Scans outgoing edges `(target_entity, weight, kind)` from `src` filtered to `kinds` (empty = all kinds)
/// directly over `adj_out` with zero `relations` lookups and zero string allocations!
pub fn scan_adj_out_raw<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    src: EntityKey,
    kinds: &[RelKindId],
) -> Result<Vec<(EntityKey, f64, RelKindId)>> {
    let mut out = Vec::new();
    visit_adj_out_raw(txn, dbs, src, kinds, |peer, weight, kind| {
        out.push((peer, weight, kind));
        Ok(())
    })?;
    Ok(out)
}

/// Scans incoming edges `(source_entity, weight, kind)` into `dst` filtered to `kinds` (empty = all kinds)
/// directly over `adj_in` with zero `relations` lookups and zero string allocations!
pub fn scan_adj_in_raw<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    dst: EntityKey,
    kinds: &[RelKindId],
) -> Result<Vec<(EntityKey, f64, RelKindId)>> {
    let mut out = Vec::new();
    visit_adj_in_raw(txn, dbs, dst, kinds, |peer, weight, kind| {
        out.push((peer, weight, kind));
        Ok(())
    })?;
    Ok(out)
}

/// Scans all `PackedEdge`s of a given `RelKindId` from `adj_by_kind` + `relations`.
pub fn scan_edges_by_kind<R: KvRead>(txn: &R, dbs: &SystemDbs, kind: RelKindId) -> Result<Vec<PackedEdge>> {
    let mut prefix = [0u8; 3];
    prefix[0] = TAG_ADJ_BY_KIND;
    prefix[1..3].copy_from_slice(&kind.0.to_be_bytes());
    let mut cur = txn.cursor(dbs.adj)?;
    let mut out = Vec::new();
    let mut entry = cur.seek_ge(&prefix)?;
    while let Some((k, _)) = entry {
        if k.len() != 11 || k[0..3] != prefix {
            break;
        }
        let rk = RelKey::from_be_bytes(k[3..11].try_into().expect("8"));
        if let Some(raw) = txn.get(dbs.relations, &rk.to_ne_bytes())? {
            out.push(PackedEdge::decode(rk, &raw)?);
        }
        entry = cur.next()?;
    }
    Ok(out)
}

/// Merges packed declared fields and dynamic `extra` fields with canonical 3-tier precedence:
/// **Active Declared > Extra > Archived Declared**.
///
/// - Active declared fields exclusively own their names so stale `extra` entries from prior
///   schema states can never clobber or resurrect them.
/// - Live `extra` entries written after a declared field was archived override the stale archived
///   value, matching `read_single_field` / `get_field`.
pub(super) fn merge_row_fields<F>(
    tdef: &crate::TypeDef,
    packed_fields: BTreeMap<FieldId, CanonicalValue>,
    packed_extra: BTreeMap<String, CanonicalValue>,
    mut transform_declared: F,
) -> Result<BTreeMap<String, CanonicalValue>>
where
    F: FnMut(CanonicalValue) -> Result<CanonicalValue>,
{
    let mut out = BTreeMap::new();
    crate::row::visit_resolved_row_fields_owned(tdef, packed_fields, packed_extra, |k, v| {
        out.insert(k, transform_declared(v)?);
        Ok::<(), ElmdbError>(())
    })?;
    Ok(out)
}

pub fn read_raw_stored_row<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    key: EntityKey,
) -> Result<Option<StoredRow>> {
    let Some(packed) = read_packed_row(txn, dbs, key)? else {
        return Ok(None);
    };
    let tdef = schema
        .type_by_id(packed.header.type_id)
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "row references unknown TypeId"))?;

    let fields = merge_row_fields(tdef, packed.fields, packed.extra, Ok)?;

    let trashed = packed.header.is_trashed();
    Ok(Some(StoredRow {
        key,
        id: packed.header.ext_id,
        type_name: tdef.name.clone(),
        type_id: tdef.id,
        trashed,
        created_at_ms: packed.header.created_at_ms,
        updated_at_ms: packed.header.updated_at_ms,
        trashed_at_ms: packed.header.trashed_at_ms,
        fields,
    }))
}

/// Reads an entity row for lossless `dump()`, strictly separating declared fields (`packed.fields`,
/// both active and archived) from all schemaless `additionalFields`. Precedence between them belongs
/// to materialized reads.
pub fn read_raw_dump_row<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    key: EntityKey,
) -> Result<Option<(StoredRow, BTreeMap<String, CanonicalValue>)>> {
    let Some(packed) = read_packed_row(txn, dbs, key)? else {
        return Ok(None);
    };
    let tdef = schema
        .type_by_id(packed.header.type_id)
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "row references unknown TypeId"))?;

    let fields = merge_row_fields(tdef, packed.fields, BTreeMap::new(), Ok)?;
    let extra = packed.extra;

    let trashed = packed.header.is_trashed();
    let row = StoredRow {
        key,
        id: packed.header.ext_id,
        type_name: tdef.name.clone(),
        type_id: tdef.id,
        trashed,
        created_at_ms: packed.header.created_at_ms,
        updated_at_ms: packed.header.updated_at_ms,
        trashed_at_ms: packed.header.trashed_at_ms,
        fields,
    };
    Ok(Some((row, extra)))
}

pub fn read_stored_row<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    key: EntityKey,
) -> Result<Option<StoredRow>> {
    let Some(packed) = read_packed_row(txn, dbs, key)? else {
        return Ok(None);
    };
    let tdef = schema
        .type_by_id(packed.header.type_id)
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "row references unknown TypeId"))?;

    let mut fields = merge_row_fields(tdef, packed.fields, packed.extra, Ok)?;
    let mut ref_cache: FxHashMap<u64, String> = FxHashMap::default();
    let mut missing_refs: Vec<u64> = Vec::new();
    for v in fields.values() {
        collect_unresolved_refs(v, &ref_cache, &mut missing_refs);
    }
    prefetch_entity_ref_headers_in_txn(txn, dbs, &mut missing_refs, &mut ref_cache)?;
    for v in fields.values_mut() {
        apply_resolved_refs_in_place(v, &ref_cache)?;
    }

    let trashed = packed.header.is_trashed();
    Ok(Some(StoredRow {
        key,
        id: packed.header.ext_id,
        type_name: tdef.name.clone(),
        type_id: tdef.id,
        trashed,
        created_at_ms: packed.header.created_at_ms,
        updated_at_ms: packed.header.updated_at_ms,
        trashed_at_ms: packed.header.trashed_at_ms,
        fields,
    }))
}

fn collect_unresolved_refs(val: &CanonicalValue, cache: &FxHashMap<u64, String>, out: &mut Vec<u64>) {
    match val {
        CanonicalValue::EntityRef(k) => {
            if !cache.contains_key(k) {
                out.push(*k);
            }
        }
        CanonicalValue::Array(items) => {
            for item in items {
                collect_unresolved_refs(item, cache, out);
            }
        }
        CanonicalValue::Object(entries) => {
            for (_, v) in entries {
                collect_unresolved_refs(v, cache, out);
            }
        }
        _ => {}
    }
}

fn prefetch_entity_ref_headers_in_txn<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    missing: &mut Vec<u64>,
    cache: &mut FxHashMap<u64, String>,
) -> Result<()> {
    if missing.is_empty() {
        return Ok(());
    }
    missing.sort_unstable();
    missing.dedup();
    if missing.len() == 1 {
        let k = missing[0];
        let ext = txn
            .get_with(dbs.entities, &k.to_ne_bytes(), |raw| -> Result<String> {
                Ok(decode_row_header_ref(raw)?.0.ext_id.to_owned())
            })?
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("unresolvable EntityRef({k})")))?;
        cache.insert(k, ext);
        return Ok(());
    }
    let ne_keys: Vec<[u8; 8]> = missing.iter().map(|k| k.to_ne_bytes()).collect();
    txn.get_many_with(dbs.entities, &ne_keys, |idx, opt_raw| -> Result<()> {
        let k = missing[idx];
        let raw =
            opt_raw.ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("unresolvable EntityRef({k})")))?;
        let (hdr, _) = decode_row_header_ref(raw)?;
        cache.insert(k, hdr.ext_id.to_owned());
        Ok(())
    })
}

fn apply_resolved_refs_in_place(val: &mut CanonicalValue, cache: &FxHashMap<u64, String>) -> Result<()> {
    match val {
        CanonicalValue::EntityRef(k) => {
            let ext = cache
                .get(k)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, format!("unresolvable EntityRef({k})")))?;
            *val = CanonicalValue::String(ext.clone());
            Ok(())
        }
        CanonicalValue::DanglingRef(ext) => {
            let owned = std::mem::take(ext);
            *val = CanonicalValue::String(owned);
            Ok(())
        }
        CanonicalValue::Array(items) => {
            for item in items {
                apply_resolved_refs_in_place(item, cache)?;
            }
            Ok(())
        }
        CanonicalValue::Object(entries) => {
            for (_, v) in entries {
                apply_resolved_refs_in_place(v, cache)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(super) fn resolve_value_refs_in_txn<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    val: &mut CanonicalValue,
    cache: &mut FxHashMap<u64, String>,
) -> Result<()> {
    let mut missing = Vec::new();
    collect_unresolved_refs(val, cache, &mut missing);
    prefetch_entity_ref_headers_in_txn(txn, dbs, &mut missing, cache)?;
    apply_resolved_refs_in_place(val, cache)
}

pub(super) fn read_adj_edges<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    tag: u8,
    node: EntityKey,
    kind_filter: Option<RelKindId>,
    far_filter: Option<EntityKey>,
) -> Result<Vec<StoredEdge>> {
    let mut out = Vec::new();
    let mut read_edge = |rel_key: RelKey| -> Result<()> {
        if let Some(raw) = txn.get(dbs.relations, &rel_key.to_ne_bytes())? {
            let edge = PackedEdge::decode(rel_key, &raw)?;
            let kind_name =
                schema.relation_by_id(edge.kind).map_or_else(|| format!("rel#{}", edge.kind.0), |r| r.name.clone());
            out.push(StoredEdge {
                key: edge.key,
                kind_name,
                kind_id: edge.kind,
                src: edge.src,
                dst: edge.dst,
                weight: edge.weight,
                created_at_ms: edge.created_at_ms,
                info: edge.info,
            });
        }
        Ok(())
    };
    if let Some(far) = far_filter {
        visit_edge_keys_between(txn, dbs, tag, node, far, kind_filter, &mut read_edge)?;
        return Ok(out);
    }

    let mut prefix = Vec::with_capacity(11);
    prefix.push(tag);
    prefix.extend_from_slice(&node.to_be_bytes());
    if let Some(k) = kind_filter {
        prefix.extend_from_slice(&k.0.to_be_bytes());
    }
    let mut cur = txn.cursor(dbs.adj)?;
    let mut entry = cur.seek_ge(&prefix)?;
    while let Some((k, _)) = entry {
        if !k.starts_with(&prefix) || k.len() != 19 {
            break;
        }
        read_edge(RelKey::from_be_bytes(k[11..19].try_into().expect("8")))?;
        entry = cur.next()?;
    }
    Ok(out)
}

/// Visits the edges that connect `node` and `far`, in the order of `node`'s own list. `tag` says
/// which end `node` is.
///
/// An edge has the same `(kind, key)` in the outgoing list of its source and in the incoming list of
/// its target. So this intersects the two lists, seeking in turn to the position that the other list
/// has reached. It takes about as many steps as the shorter list has entries, however long the other is.
fn visit_edge_keys_between<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    tag: u8,
    node: EntityKey,
    far: EntityKey,
    kind_filter: Option<RelKindId>,
    visit: &mut impl FnMut(RelKey) -> Result<()>,
) -> Result<()> {
    let far_tag = if tag == TAG_ADJ_OUT { TAG_ADJ_IN } else { TAG_ADJ_OUT };
    let mut lists = [(tag, node, txn.cursor(dbs.adj)?), (far_tag, far, txn.cursor(dbs.adj)?)];
    let mut wanted = (kind_filter.unwrap_or(RelKindId(0)), RelKey(0));
    let mut lists_at_wanted = 0;
    for turn in [0, 1].into_iter().cycle() {
        let (list_tag, end, cur) = &mut lists[turn];
        let start = adj_key(*list_tag, *end, wanted.0, wanted.1);
        let Some((k, _)) = cur.seek_ge(&start)? else {
            break;
        };
        if k.len() != 19 || k[..9] != start[..9] {
            break;
        }
        let reached = (
            RelKindId(u16::from_be_bytes(k[9..11].try_into().expect("2"))),
            RelKey::from_be_bytes(k[11..19].try_into().expect("8")),
        );
        if kind_filter.is_some_and(|kind| kind != reached.0) {
            break;
        }
        lists_at_wanted = if reached == wanted { lists_at_wanted + 1 } else { 1 };
        wanted = reached;
        if lists_at_wanted == 2 {
            visit(reached.1)?;
            let Some(next) = reached.1.0.checked_add(1) else {
                break;
            };
            wanted.1 = RelKey(next);
            lists_at_wanted = 0;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};

    #[test]
    fn only_an_edge_in_both_lists_connects_two_entities() {
        const KIND: RelKindId = RelKindId(1);
        let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
        let dbs = engine.dbs();
        let mut txn = engine.store.begin_write().unwrap();
        let mut link = |key: u64, src: u64, dst: u64| {
            let key = RelKey(key);
            txn.put(dbs.adj, &adj_key(TAG_ADJ_OUT, EntityKey(src), KIND, key), &[0; 16]).unwrap();
            txn.put(dbs.adj, &adj_key(TAG_ADJ_IN, EntityKey(dst), KIND, key), &[0; 16]).unwrap();
        };
        for (key, src, dst) in [(1, 10, 30), (3, 40, 20), (5, 10, 30), (6, 40, 50), (7, 40, 60), (8, 40, 50)] {
            link(key, src, dst);
        }
        txn.commit().unwrap();
        let ro = engine.store.begin_read().unwrap();
        let between = |src: u64, dst: u64| {
            [(TAG_ADJ_OUT, src, dst), (TAG_ADJ_IN, dst, src)].map(|(tag, node, far)| {
                let mut seen = Vec::new();
                let mut visit = |key: RelKey| {
                    seen.push(key.0);
                    assert!(seen.len() <= 6, "an edge is visited once, not {seen:?}");
                    Ok(())
                };
                visit_edge_keys_between(&ro, &dbs, tag, EntityKey(node), EntityKey(far), Some(KIND), &mut visit)
                    .unwrap();
                seen
            })
        };
        // The keys of the two lists alternate, and the lists of others follow both.
        assert_eq!(between(10, 20), [[0u64; 0]; 2]);
        assert_eq!(between(10, 30), [[1, 5]; 2]);
        assert_eq!(between(40, 50), [[6, 8]; 2]);
        assert_eq!(between(40, 60), [[7]; 2]);
        assert_eq!(between(20, 10), [[0u64; 0]; 2]);
    }
}
