use super::*;

impl<'a, S: KvStore, C: Clock> TxnCtx<'a, S, C> {
    pub(super) fn resolve_target(&self, target: &EntityTarget, slots: &[(EntityKey, String)]) -> Result<EntityKey> {
        match target {
            EntityTarget::BatchSlot(idx) => slots
                .get(*idx as usize)
                .map(|(k, _)| *k)
                .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid BatchSlot({idx})"))),
            EntityTarget::ExternalId(ext) => {
                let bytes = self
                    .txn
                    .get(self.engine.dbs.ext_id, ext.as_bytes())?
                    .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity '{ext}' not found")))?;
                Ok(EntityKey(u64::from_le_bytes(
                    bytes
                        .as_ref()
                        .try_into()
                        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt ext_id entry"))?,
                )))
            }
        }
    }

    pub(super) fn alloc_auto_ext_id(&mut self, tdef: &crate::catalog::TypeDef, key: EntityKey) -> Result<String> {
        let mut seq_key = [0u8; 3];
        seq_key[0] = SEQ_AUTO_ID_PREFIX;
        seq_key[1..3].copy_from_slice(&tdef.id.0.to_be_bytes());
        let prev_auto = match self.txn.get(self.engine.dbs.sequences, &seq_key)? {
            Some(bytes) => decode_u64_le(&bytes, "SEQ_AUTO_ID")?,
            None => 0,
        };
        let mut cand = prev_auto
            .checked_add(1)
            .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "auto external ID u64 space exhausted"))?
            .max(key.0);
        loop {
            let candidate = format!("{}-{cand}", tdef.name);
            validate_external_id(&candidate)?;
            if self.txn.get(self.engine.dbs.ext_id, candidate.as_bytes())?.is_none() {
                self.txn.put(self.engine.dbs.sequences, &seq_key, &cand.to_le_bytes())?;
                return Ok(candidate);
            }
            cand = cand
                .checked_add(1)
                .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "auto external ID u64 space exhausted"))?;
        }
    }

    pub(super) fn alloc_entity_key(&mut self) -> Result<EntityKey> {
        let next = match self.txn.get(self.engine.dbs.sequences, SEQ_ENTITY_KEY)? {
            Some(bytes) => decode_u64_le(&bytes, "SEQ_ENTITY_KEY")?
                .checked_add(1)
                .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "EntityKey u64 exhausted"))?,
            None => 1,
        };
        self.txn.put(self.engine.dbs.sequences, SEQ_ENTITY_KEY, &next.to_le_bytes())?;
        Ok(EntityKey(next))
    }

    pub(super) fn alloc_rel_key(&mut self) -> Result<RelKey> {
        let next = match self.txn.get(self.engine.dbs.sequences, SEQ_REL_KEY)? {
            Some(bytes) => decode_u64_le(&bytes, "SEQ_REL_KEY")?
                .checked_add(1)
                .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "RelKey u64 exhausted"))?,
            None => 1,
        };
        self.txn.put(self.engine.dbs.sequences, SEQ_REL_KEY, &next.to_le_bytes())?;
        Ok(RelKey(next))
    }

    pub(super) fn apply_create(
        &mut self,
        type_name: &str,
        external_id: Option<&str>,
        fields: &[(String, CanonicalValue)],
        slots: &mut Vec<(EntityKey, String)>,
        push_slot: bool,
    ) -> Result<()> {
        let schema = Arc::clone(&self.schema);
        let tdef = match schema.type_by_name_any(type_name) {
            Some(t) if t.archived => {
                return Err(ElmdbError::new(
                    ErrorCode::TypeArchived,
                    format!("type '{type_name}' is archived and read-only"),
                ));
            }
            Some(t) => t,
            None => {
                return Err(ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")));
            }
        };

        if let Some(id) = external_id {
            validate_external_id(id)?;
            if self.txn.get(self.engine.dbs.ext_id, id.as_bytes())?.is_some() {
                return Err(ElmdbError::new(ErrorCode::EntityAlreadyExists, format!("entity '{id}' already exists")));
            }
        }

        let mut declared = BTreeMap::new();
        let mut extra = BTreeMap::new();
        let mut changed_fields = FieldMask::empty();

        for (fname, raw_val) in fields {
            if fname == "__proto__" || fname.starts_with("__archived_") {
                return Err(ElmdbError::new(
                    ErrorCode::ValidationFailed,
                    format!("reserved field name '{fname}' is not permitted"),
                ));
            }
            raw_val.validate_canonical()?;
            if let Some(fdef) = tdef.field_by_name(fname) {
                let resolved = self.validate_and_resolve_field(fdef, raw_val, slots)?;
                changed_fields.insert(fdef.id);
                declared.insert(fdef.id, resolved);
            } else if tdef.additional_fields {
                if raw_val.contains_internal_ref() {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!("extra field '{fname}' cannot contain internal EntityRef/DanglingRef"),
                    ));
                }
                extra.insert(fname.clone(), raw_val.clone());
            } else {
                return Err(ElmdbError::new(
                    ErrorCode::UnknownField,
                    format!("unknown field '{fname}' on type '{}'", tdef.name),
                ));
            }
        }

        // Check all required declared fields are present before allocating keys or mutating KV state.
        for fdef in tdef.fields() {
            if !fdef.archived && !fdef.optional && !declared.contains_key(&fdef.id) {
                return Err(ElmdbError::new(
                    ErrorCode::ValidationFailed,
                    format!("missing required field '{}.{}'", tdef.name, fdef.name),
                ));
            }
        }

        let key = self.alloc_entity_key()?;
        let ext_id = match external_id {
            Some(id) => id.to_owned(),
            None => self.alloc_auto_ext_id(tdef, key)?,
        };

        if !self.txn.put_no_overwrite(self.engine.dbs.ext_id, ext_id.as_bytes(), &key.0.to_le_bytes())? {
            return Err(ElmdbError::new(ErrorCode::EntityAlreadyExists, format!("entity '{ext_id}' already exists")));
        }

        let mut row = PackedRow {
            header: RowHeader::new(
                tdef.id,
                declared.len() as u16,
                ext_id.clone(),
                self.commit_seq(),
                self.now_ms,
                self.now_ms,
                0,
            ),
            fields: declared,
            extra,
        };

        apply_entity_trash_state(
            &mut self.txn,
            &self.engine.dbs,
            tdef.id,
            key,
            TrashTransition::Create { row: &mut row, trashed: false },
        )?;
        self.write_row_and_blobs(key, None, &row, &[])?;
        self.update_ref_in_for_row(key, None, Some(&row))?;

        self.record_pending_entity(key, tdef.id, None, Some(row), changed_fields, true);
        if push_slot {
            slots.push((key, ext_id));
        }
        Ok(())
    }

    pub(super) fn apply_patch_key(
        &mut self,
        key: EntityKey,
        old_raw: Vec<u8>,
        fields: &[(String, CanonicalValue)],
        slots: &[(EntityKey, String)],
    ) -> Result<()> {
        let schema = Arc::clone(&self.schema);
        let row_ref = PackedRowRef::parse(&old_raw)?;
        let hdr = row_ref.header();
        let tdef = require_active_type(&schema, hdr.type_id)?;
        if hdr.is_trashed() {
            return Err(ElmdbError::new(ErrorCode::EntityTrashed, format!("entity '{}' is trashed", hdr.ext_id)));
        }
        let touched_names: Vec<&str> = fields.iter().map(|(n, _)| n.as_str()).collect();
        let (old_row, preserved_blobs) = self.decode_row_for_partial_write(key, &old_raw, tdef, &touched_names)?;

        let mut next = old_row.clone();
        let mut changed_fields = FieldMask::empty();
        for (fname, raw_val) in fields {
            if fname == "__proto__" || fname.starts_with("__archived_") {
                return Err(ElmdbError::new(
                    ErrorCode::ValidationFailed,
                    format!("reserved field name '{fname}' is not permitted"),
                ));
            }
            raw_val.validate_canonical()?;
            if let Some(fdef) = tdef.field_by_name(fname) {
                let resolved = self.validate_and_resolve_field(fdef, raw_val, slots)?;
                // Scrub any stale extra entry shadowed by a schema-evolved/renamed declared field.
                next.extra.remove(fname);
                if !next.fields.get(&fdef.id).is_some_and(|cur| cur.identical_repr(&resolved)) {
                    changed_fields.insert(fdef.id);
                    next.fields.insert(fdef.id, resolved);
                }
            } else if tdef.additional_fields {
                if raw_val.contains_internal_ref() {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!("extra field '{fname}' cannot contain internal EntityRef/DanglingRef"),
                    ));
                }
                // Scrub any archived declared field with the same name so a later Unset cannot resurrect it.
                for f in tdef.fields() {
                    if f.name == *fname && next.fields.remove(&f.id).is_some() {
                        changed_fields.insert(f.id);
                    }
                }
                if !next.extra.get(fname).is_some_and(|cur| cur.identical_repr(raw_val)) {
                    changed_fields.insert(crate::row::EXTRA_BLOB_FIELD_ID);
                    next.extra.insert(fname.clone(), raw_val.clone());
                }
            } else {
                return Err(ElmdbError::new(
                    ErrorCode::UnknownField,
                    format!("unknown field '{fname}' on type '{}'", tdef.name),
                ));
            }
        }
        next.header.updated_seq = self.commit_seq();
        next.header.updated_at_ms = self.now_ms;
        next.header.field_count = (next.fields.len() + preserved_blobs.len()) as u16;

        self.write_row_and_blobs(key, Some((&old_raw, &old_row)), &next, &preserved_blobs)?;
        self.update_ref_in_for_row(key, Some(&old_row), Some(&next))?;
        self.record_pending_entity(key, tdef.id, Some(old_row), Some(next), changed_fields, false);
        Ok(())
    }

    pub(super) fn apply_op(&mut self, op: &WireOp, slots: &mut Vec<(EntityKey, String)>) -> Result<()> {
        self.ensure_write_ready()?;
        match op {
            WireOp::Create { type_name, external_id, fields } => {
                self.apply_create(type_name, external_id.as_deref(), fields, slots, true)
            }
            WireOp::Upsert { type_name, external_id, fields } => {
                validate_external_id(external_id)?;
                let schema = Arc::clone(&self.schema);
                let tdef = match schema.type_by_name_any(type_name) {
                    Some(t) if t.archived => {
                        return Err(ElmdbError::new(
                            ErrorCode::TypeArchived,
                            format!("type '{type_name}' is archived and read-only"),
                        ));
                    }
                    Some(t) => t,
                    None => {
                        return Err(ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}'")));
                    }
                };
                if let Some(raw_key) = self.txn.get(self.engine.dbs.ext_id, external_id.as_bytes())?.map(|b| b.to_vec())
                {
                    if raw_key.len() != 8 {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt ext_id key bytes"));
                    }
                    let key = EntityKey(u64::from_le_bytes(raw_key.try_into().unwrap()));
                    // Single `dbs.entities` fetch: check header first so TypeMismatch / EntityTrashed
                    // fail without decompressing fields or loading blobs, then reuse `old_raw`.
                    let old_raw = self.load_raw_row(key)?;
                    let hdr = PackedRowRef::parse(&old_raw)?.header();
                    if hdr.type_id != tdef.id {
                        let existing_type =
                            schema.type_by_id(hdr.type_id).map(|t| t.name.as_str()).unwrap_or("<unknown>");
                        return Err(ElmdbError::new(
                            ErrorCode::TypeMismatch,
                            format!(
                                "entity '{external_id}' exists with type '{existing_type}', cannot upsert as '{type_name}'"
                            ),
                        ));
                    }
                    if hdr.is_trashed() {
                        return Err(ElmdbError::new(
                            ErrorCode::EntityTrashed,
                            format!("entity '{external_id}' is trashed"),
                        ));
                    }
                    self.apply_patch_key(key, old_raw, fields, slots)
                } else {
                    self.apply_create(type_name, Some(external_id.as_str()), fields, slots, false)
                }
            }
            WireOp::Patch { target, fields } => {
                let key = self.resolve_target(target, slots)?;
                let old_raw = self.load_raw_row(key)?;
                self.apply_patch_key(key, old_raw, fields, slots)
            }
            WireOp::Unset { target, fields } => {
                let key = self.resolve_target(target, slots)?;
                let old_raw = self.load_raw_row(key)?;
                let schema = Arc::clone(&self.schema);
                let hdr = PackedRowRef::parse(&old_raw)?.header();
                let tdef = require_active_type(&schema, hdr.type_id)?;
                if hdr.is_trashed() {
                    return Err(ElmdbError::new(
                        ErrorCode::EntityTrashed,
                        format!("entity '{}' is trashed", hdr.ext_id),
                    ));
                }
                let touched_names: Vec<&str> = fields.iter().map(String::as_str).collect();
                let (old_row, preserved_blobs) =
                    self.decode_row_for_partial_write(key, &old_raw, tdef, &touched_names)?;

                let mut next = old_row.clone();
                let mut changed_fields = FieldMask::empty();
                for fname in fields {
                    if let Some(fdef) = tdef.field_by_name(fname) {
                        if !fdef.optional {
                            return Err(ElmdbError::new(
                                ErrorCode::ValidationFailed,
                                format!("cannot unset required field '{}.{}'", tdef.name, fdef.name),
                            ));
                        }
                        // Scrub any stale extra entry shadowed by a schema-evolved/renamed declared field.
                        next.extra.remove(fname);
                        if next.fields.remove(&fdef.id).is_some() {
                            changed_fields.insert(fdef.id);
                        }
                    } else {
                        let mut matched_archived = false;
                        for f in tdef.fields() {
                            if f.name == *fname {
                                matched_archived = true;
                                if next.fields.remove(&f.id).is_some() {
                                    changed_fields.insert(f.id);
                                }
                            }
                        }
                        if matched_archived || tdef.additional_fields {
                            if next.extra.remove(fname).is_some() {
                                changed_fields.insert(crate::row::EXTRA_BLOB_FIELD_ID);
                            }
                        } else {
                            return Err(ElmdbError::new(
                                ErrorCode::UnknownField,
                                format!("unknown field '{fname}' on type '{}'", tdef.name),
                            ));
                        }
                    }
                }
                next.header.updated_seq = self.commit_seq();
                next.header.updated_at_ms = self.now_ms;
                next.header.field_count = (next.fields.len() + preserved_blobs.len()) as u16;

                self.write_row_and_blobs(key, Some((&old_raw, &old_row)), &next, &preserved_blobs)?;
                self.update_ref_in_for_row(key, Some(&old_row), Some(&next))?;
                self.record_pending_entity(key, tdef.id, Some(old_row), Some(next), changed_fields, false);
                Ok(())
            }
            WireOp::Trash { target } => {
                let key = self.resolve_target(target, slots)?;
                let (old_raw, old_row) = self.load_packed_row_with_raw(key)?;
                let type_id = require_active_type(&self.schema, old_row.header.type_id)?.id;
                if old_row.header.is_trashed() {
                    return Err(ElmdbError::new(
                        ErrorCode::EntityTrashed,
                        format!("entity '{}' is already trashed", old_row.header.ext_id),
                    ));
                }
                let mut next = old_row.clone();
                next.header.trashed_at_ms = self.now_ms;
                next.header.updated_seq = self.commit_seq();
                next.header.updated_at_ms = self.now_ms;

                apply_entity_trash_state(
                    &mut self.txn,
                    &self.engine.dbs,
                    type_id,
                    key,
                    TrashTransition::Trash { row: &mut next },
                )?;
                self.write_row_and_blobs(key, Some((&old_raw, &old_row)), &next, &[])?;
                self.record_pending_entity(key, type_id, Some(old_row), Some(next), FieldMask::empty(), true);
                Ok(())
            }
            WireOp::Restore { target } => {
                let key = self.resolve_target(target, slots)?;
                let (old_raw, old_row) = self.load_packed_row_with_raw(key)?;
                let type_id = require_active_type(&self.schema, old_row.header.type_id)?.id;
                if !old_row.header.is_trashed() {
                    return Err(ElmdbError::new(
                        ErrorCode::EntityNotTrashed,
                        format!("entity '{}' is not trashed", old_row.header.ext_id),
                    ));
                }
                let mut next = old_row.clone();
                next.header.trashed_at_ms = 0;
                next.header.updated_seq = self.commit_seq();
                next.header.updated_at_ms = self.now_ms;

                apply_entity_trash_state(
                    &mut self.txn,
                    &self.engine.dbs,
                    type_id,
                    key,
                    TrashTransition::Restore { row: &mut next },
                )?;
                self.write_row_and_blobs(key, Some((&old_raw, &old_row)), &next, &[])?;
                self.record_pending_entity(key, type_id, Some(old_row), Some(next), FieldMask::empty(), true);
                Ok(())
            }
            WireOp::Destroy { target } => {
                let key = self.resolve_target(target, slots)?;
                let (old_raw, old_row) = self.load_packed_row_with_raw(key)?;
                // Archived types remain purgeable via Destroy so uninstalled pack data can be cleaned up.
                let type_id = old_row.header.type_id;

                // 1. Enforce `ref_in` `onDelete` policies (read-only Restrict check first, then SetNull / AllowDangling).
                self.enforce_ref_in_on_destroy(key, &old_row.header.ext_id)?;

                // 2. Cascade-remove all incident edges (both outgoing and incoming).
                let incident_rel_keys = self.collect_incident_rel_keys(key)?;
                for rel_key in incident_rel_keys {
                    self.delete_edge_by_key(rel_key)?;
                }

                // 3. Remove referrer entries owned by this entity, blobs, ext_id, type_list, and row.
                self.update_ref_in_for_row(key, Some(&old_row), None)?;
                let old_blobs = blob_field_ids_of(&old_raw)?;
                for fid in old_blobs {
                    self.txn.del(self.engine.dbs.blobs, &blob_key(key, fid))?;
                }
                // Purge any primary `dbs.embeddings` rows owned by `key` directly in `Destroy`
                // so primary storage never leaks orphan embeddings even if a Vector index is
                // `Failed`/`Degraded` or running under `NoopProjectionSink`.
                for idx in &self.schema.indexes {
                    if idx.type_id != type_id {
                        continue;
                    }
                    let IndexKind::Vector { .. } = idx.kind else {
                        continue;
                    };
                    let mut prefix = [0u8; 12];
                    prefix[0..4].copy_from_slice(&idx.id.0.to_be_bytes());
                    prefix[4..12].copy_from_slice(&key.to_be_bytes());
                    let mut to_del = Vec::new();
                    {
                        let mut cur = self.txn.cursor(self.engine.dbs.embeddings)?;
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
                        self.txn.del(self.engine.dbs.embeddings, &k)?;
                    }
                }
                self.txn.del(self.engine.dbs.ext_id, old_row.header.ext_id.as_bytes())?;
                apply_entity_trash_state(
                    &mut self.txn,
                    &self.engine.dbs,
                    type_id,
                    key,
                    TrashTransition::Destroy { was_trashed: old_row.header.is_trashed() },
                )?;
                self.txn.del(self.engine.dbs.entities, &key.to_ne_bytes())?;

                self.record_pending_entity(key, type_id, Some(old_row), None, FieldMask::empty(), true);
                Ok(())
            }
            WireOp::Link { source, rel_kind, target, weight, info } => {
                let src = self.resolve_target(source, slots)?;
                let dst = self.resolve_target(target, slots)?;
                let rdef = self
                    .schema
                    .relation_by_name(rel_kind)
                    .ok_or_else(|| {
                        ElmdbError::new(ErrorCode::UnknownRelation, format!("unknown relation '{rel_kind}'"))
                    })?
                    .clone();

                let src_hdr = self.load_row_header(src)?;
                let dst_hdr = self.load_row_header(dst)?;
                let _ = require_active_type(&self.schema, src_hdr.type_id)?;
                let _ = require_active_type(&self.schema, dst_hdr.type_id)?;
                if src_hdr.is_trashed() || dst_hdr.is_trashed() {
                    return Err(ElmdbError::new(ErrorCode::EntityTrashed, "cannot link a trashed entity"));
                }

                if !rdef.endpoints.is_empty() && !rdef.endpoints.contains(&(src_hdr.type_id, dst_hdr.type_id)) {
                    return Err(ElmdbError::new(
                        ErrorCode::EndpointMismatch,
                        format!("relation '{}' does not allow these endpoint types", rdef.name),
                    ));
                }

                // Enforce cardinality and reject duplicate parallel edges on single-valued cardinalities.
                self.check_cardinality(&rdef, src, dst)?;

                // Enforce acyclicity via zero-String-allocation `FxHashSet<u64>` DFS.
                if rdef.acyclic && (src == dst || self.reachable_via(rdef.id, dst, src)?) {
                    return Err(ElmdbError::new(
                        ErrorCode::CycleDetected,
                        format!("linking '{}' would introduce a cycle", rdef.name),
                    ));
                }

                let w = match weight {
                    Some(bits) => {
                        let f = f64::from_bits(*bits);
                        if !f.is_finite() {
                            return Err(ElmdbError::new(ErrorCode::ValidationFailed, "relation weight must be finite"));
                        }
                        if !rdef.weighted && f != 1.0 {
                            return Err(ElmdbError::new(
                                ErrorCode::ValidationFailed,
                                format!("relation '{}' is unweighted", rdef.name),
                            ));
                        }
                        if f == 0.0 { 0.0 } else { f }
                    }
                    None => 1.0,
                };
                if let Some(info_val) = info {
                    info_val.validate_canonical()?;
                    if info_val.contains_internal_ref() {
                        return Err(ElmdbError::new(
                            ErrorCode::ValidationFailed,
                            "relation info cannot contain internal EntityRef/DanglingRef",
                        ));
                    }
                }

                let rel_key = self.alloc_rel_key()?;
                let edge = PackedEdge {
                    key: rel_key,
                    kind: rdef.id,
                    src,
                    dst,
                    weight: w,
                    created_at_ms: self.now_ms,
                    info: info.clone(),
                };
                self.txn.put(self.engine.dbs.relations, &rel_key.to_ne_bytes(), &edge.encode())?;
                self.write_adj_entries(&edge)?;
                self.record_pending_edge(
                    rel_key,
                    rdef.id,
                    None,
                    Some(edge),
                    (Some(src_hdr.type_id), Some(dst_hdr.type_id)),
                );
                Ok(())
            }
            WireOp::Unlink { source, rel_kind, target } => {
                // Validate in the exact same order as `WireOp::Link`: resolve targets and relation
                // name first, then load headers, check active types, and reject trashed entities.
                let src = self.resolve_target(source, slots)?;
                let dst_filter = match target {
                    Some(t) => Some(self.resolve_target(t, slots)?),
                    None => None,
                };
                let kind_filter = match rel_kind {
                    Some(name) => Some(
                        self.schema
                            .relation_by_name(name)
                            .ok_or_else(|| {
                                ElmdbError::new(ErrorCode::UnknownRelation, format!("unknown relation '{name}'"))
                            })?
                            .id,
                    ),
                    None => None,
                };
                let src_hdr = self.load_row_header(src)?;
                let dst_hdr = match dst_filter {
                    Some(d) => Some(self.load_row_header(d)?),
                    None => None,
                };
                let _ = require_active_type(&self.schema, src_hdr.type_id)?;
                if let Some(ref dh) = dst_hdr {
                    let _ = require_active_type(&self.schema, dh.type_id)?;
                }
                if src_hdr.is_trashed() || dst_hdr.as_ref().is_some_and(RowHeader::is_trashed) {
                    return Err(ElmdbError::new(ErrorCode::EntityTrashed, "cannot unlink a trashed entity"));
                }
                let to_delete = self.find_outgoing_edges(src, kind_filter, dst_filter)?;
                // Wildcard `Unlink` (`rel_kind: None` or `target: None`) must enforce the same
                // active-relation, active-target-type, and non-trashed-target invariants on every
                // matched edge atomically before deleting any edge.
                if kind_filter.is_none() || dst_filter.is_none() {
                    for &rel_key in &to_delete {
                        let Some(raw) = self.txn.get(self.engine.dbs.relations, &rel_key.to_ne_bytes())? else {
                            continue;
                        };
                        let edge = PackedEdge::decode(rel_key, &raw)?;
                        if kind_filter.is_none() && self.schema.relation_by_id(edge.kind).is_none_or(|r| r.archived) {
                            return Err(ElmdbError::new(
                                ErrorCode::UnknownRelation,
                                format!("cannot unlink archived relation kind {}", edge.kind.0),
                            ));
                        }
                        if dst_filter.is_none() {
                            let dh = self.load_row_header(edge.dst)?;
                            let _ = require_active_type(&self.schema, dh.type_id)?;
                            if dh.is_trashed() {
                                return Err(ElmdbError::new(
                                    ErrorCode::EntityTrashed,
                                    "cannot unlink a trashed entity",
                                ));
                            }
                        }
                    }
                }
                for rel_key in to_delete {
                    self.delete_edge_by_key(rel_key)?;
                }
                Ok(())
            }
        }
    }

    pub(super) fn load_row_header(&self, key: EntityKey) -> Result<RowHeader> {
        let raw = self
            .txn
            .get(self.engine.dbs.entities, &key.to_ne_bytes())?
            .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity key {} not found", key.0)))?;
        Ok(decode_row_header(&raw)?.0)
    }

    pub(super) fn load_raw_row(&self, key: EntityKey) -> Result<Vec<u8>> {
        self.txn
            .get(self.engine.dbs.entities, &key.to_ne_bytes())?
            .map(std::borrow::Cow::into_owned)
            .ok_or_else(|| ElmdbError::new(ErrorCode::EntityNotFound, format!("entity key {} not found", key.0)))
    }

    pub(super) fn load_packed_row_with_raw(&self, key: EntityKey) -> Result<(Vec<u8>, PackedRow)> {
        let raw = self.load_raw_row(key)?;
        let row = decode_row(&raw, |fid| {
            Ok(self.txn.get(self.engine.dbs.blobs, &blob_key(key, fid))?.map(std::borrow::Cow::into_owned))
        })?;
        Ok((raw, row))
    }

    /// Decodes a row for `Patch` / `Unset` while skipping `dbs.blobs` fetches for untouched,
    /// unindexed, non-`Ref` spilled blobs strictly exceeding `INLINE_BLOB_THRESHOLD` (4 KiB)
    /// when there are no Rust hooks. Preserve all fields changed earlier in this unit
    /// so that folding deltas never loses part of a previously modified row.
    pub(super) fn decode_row_for_partial_write(
        &self,
        key: EntityKey,
        raw: &[u8],
        tdef: &TypeDef,
        touched_names: &[&str],
    ) -> Result<(PackedRow, Vec<(FieldId, usize)>)> {
        let hdr = PackedRowRef::parse(raw)?.header();
        if !hdr.has_blobs() || self.engine.has_any_hooks() {
            let row = decode_row(raw, |fid| {
                Ok(self.txn.get(self.engine.dbs.blobs, &blob_key(key, fid))?.map(std::borrow::Cow::into_owned))
            })?;
            return Ok((row, Vec::new()));
        }

        let mut unskippable = FieldMask::empty();
        for deltas in [&self.pending_deltas, &self.total_deltas] {
            if let Some(previous) = deltas.entities.get(&key) {
                unskippable.union_with(&previous.changed_fields);
            }
        }
        for &fname in touched_names {
            for f in tdef.fields() {
                if f.name == fname {
                    unskippable.insert(f.id);
                }
            }
        }
        for idx in &self.schema.indexes {
            if idx.type_id != tdef.id {
                continue;
            }
            match &idx.kind {
                IndexKind::Value { fields, include, preview_field, .. } => {
                    for &fid in fields {
                        unskippable.insert(fid);
                    }
                    for &fid in include {
                        unskippable.insert(fid);
                    }
                    if let Some((fid, _)) = preview_field {
                        unskippable.insert(*fid);
                    }
                }
                IndexKind::Order { field, .. } => unskippable.insert(*field),
                IndexKind::Text { fields } => {
                    for &(fid, _) in fields {
                        unskippable.insert(fid);
                    }
                }
                IndexKind::Trigram { fields } | IndexKind::Vector { fields, .. } => {
                    for &fid in fields {
                        unskippable.insert(fid);
                    }
                }
                IndexKind::Rank { .. } => {}
            }
        }

        decode_row_skipping_blobs(
            raw,
            |fid, orig_len| {
                orig_len > INLINE_BLOB_THRESHOLD
                    && !unskippable.contains(fid)
                    && tdef.field_by_id(fid).is_some_and(|fd| !fd.kind.contains_ref())
            },
            |fid| Ok(self.txn.get(self.engine.dbs.blobs, &blob_key(key, fid))?.map(std::borrow::Cow::into_owned)),
        )
    }

    pub(super) fn write_row_and_blobs(
        &mut self,
        key: EntityKey,
        old: Option<(&[u8], &PackedRow)>,
        next: &PackedRow,
        preserved_blobs: &[(FieldId, usize)],
    ) -> Result<()> {
        let prev_blobs: FxHashSet<FieldId> = match old {
            Some((old_raw, _)) => blob_field_ids_of(old_raw)?.into_iter().collect(),
            None => FxHashSet::default(),
        };
        let enc = encode_row_with_reuse_preserving_blobs(next, old, preserved_blobs)?;
        let new_blob_set: FxHashSet<FieldId> = enc.blob_field_ids.iter().copied().collect();

        // `encode_row_with_reuse_preserving_blobs` emits only newly spilled or changed blobs;
        // unchanged already-spilled blobs remain untouched in `dbs.blobs`.
        for (fid, blob_bytes) in enc.blobs {
            self.txn.put(self.engine.dbs.blobs, &blob_key(key, fid), &blob_bytes)?;
        }
        // Delete any previously spilled blobs that are no longer spilled or were unset.
        for old_fid in prev_blobs {
            if !new_blob_set.contains(&old_fid) {
                self.txn.del(self.engine.dbs.blobs, &blob_key(key, old_fid))?;
            }
        }
        self.txn.put(self.engine.dbs.entities, &key.to_ne_bytes(), &enc.row_bytes)?;
        Ok(())
    }

    pub(super) fn validate_and_resolve_field(
        &self,
        fdef: &FieldDef,
        val: &CanonicalValue,
        slots: &[(EntityKey, String)],
    ) -> Result<CanonicalValue> {
        if matches!(val, CanonicalValue::Null) {
            if fdef.nullable {
                return Ok(CanonicalValue::Null);
            }
            return Err(ElmdbError::new(ErrorCode::ValidationFailed, format!("field '{}' is not nullable", fdef.name)));
        }
        self.validate_kind(&fdef.kind, val, &fdef.name, slots)
    }

    pub(super) fn validate_kind(
        &self,
        kind: &FieldKind,
        val: &CanonicalValue,
        path: &str,
        slots: &[(EntityKey, String)],
    ) -> Result<CanonicalValue> {
        validate_field_kind_with_resolver(kind, val, path, false, &mut |to, ext_id| {
            let target_key = self.resolve_target(&EntityTarget::ExternalId(ext_id.to_owned()), slots)?;
            let hdr = self.load_row_header(target_key)?;
            if !to.contains(&hdr.type_id) {
                return Err(ElmdbError::new(
                    ErrorCode::ValidationFailed,
                    format!("field '{path}' cannot reference entity '{ext_id}' of disallowed type"),
                ));
            }
            let _ = require_active_type(&self.schema, hdr.type_id)?;
            Ok(target_key)
        })
    }
}

pub(super) fn type_membership_key(type_id: TypeId, entity: EntityKey, trashed: bool) -> [u8; 11] {
    let mut k = [0u8; 11];
    k[0] = if trashed { TAG_TYPE_TRASHED } else { TAG_TYPE_LIVE };
    k[1..3].copy_from_slice(&type_id.0.to_be_bytes());
    k[3..11].copy_from_slice(&entity.to_be_bytes());
    k
}

/// Exhaustive entity trash-state transitions routed through [`apply_entity_trash_state`].
pub(super) enum TrashTransition<'a> {
    Create { row: &'a mut PackedRow, trashed: bool },
    StampUnchanged { row: &'a mut PackedRow, trashed: bool },
    Trash { row: &'a mut PackedRow },
    Restore { row: &'a mut PackedRow },
    Destroy { was_trashed: bool },
}

/// Single authoritative choke point for entity trash state (`RowHeader.set_trashed` +
/// `TAG_TYPE_LIVE` / `TAG_TYPE_TRASHED` in `dbs.adj`).
///
/// Every transition (`Create`, `BulkLoad`, `Trash`, `Restore`, `Destroy`) routes through this
/// function so `RowHeader.is_trashed()` and `dbs.adj`'s live/trashed ranges can never diverge,
/// while preserving all non-trash storage flags (`FLAG_HAS_BLOBS`, `FLAG_HAS_EXTRA`, etc.).
pub(super) fn apply_entity_trash_state<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    type_id: TypeId,
    key: EntityKey,
    transition: TrashTransition<'_>,
) -> Result<()> {
    match transition {
        TrashTransition::Create { row, trashed } => {
            row.header.set_trashed(trashed);
            txn.put(dbs.adj, &type_membership_key(type_id, key, trashed), &[])?;
        }
        TrashTransition::StampUnchanged { row, trashed } => {
            row.header.set_trashed(trashed);
        }
        TrashTransition::Trash { row } => {
            row.header.set_trashed(true);
            txn.del(dbs.adj, &type_membership_key(type_id, key, false))?;
            txn.put(dbs.adj, &type_membership_key(type_id, key, true), &[])?;
        }
        TrashTransition::Restore { row } => {
            row.header.set_trashed(false);
            txn.del(dbs.adj, &type_membership_key(type_id, key, true))?;
            txn.put(dbs.adj, &type_membership_key(type_id, key, false), &[])?;
        }
        TrashTransition::Destroy { was_trashed } => {
            txn.del(dbs.adj, &type_membership_key(type_id, key, was_trashed))?;
        }
    }
    Ok(())
}
