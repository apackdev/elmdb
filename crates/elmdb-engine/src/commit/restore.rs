use super::*;

/// Specification for one primary entity restored internally by `dump::load`.
#[derive(Debug, Clone)]
pub struct LoadedEntitySpec {
    pub key: EntityKey,
    pub id: String,
    pub type_name: String,
    pub trashed: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub trashed_at_ms: i64,
    /// Declared field values (may include `String(ext_id)` for live `EntityRef`s or `DanglingRef(ext_id)`
    /// for explicitly dangling refs; retired `__archived_*` fields are restored in `restore_loaded_retired_fields`).
    pub fields: Vec<(String, CanonicalValue)>,
    pub extra: BTreeMap<String, CanonicalValue>,
}

/// Specification for one primary relation restored internally by `dump::load`.
#[derive(Debug, Clone)]
pub struct LoadedRelationSpec {
    pub key: RelKey,
    pub rel_kind: String,
    pub source_id: String,
    pub target_id: String,
    pub weight: f64,
    pub created_at_ms: i64,
    pub info: Option<CanonicalValue>,
}

pub(super) fn validate_external_id(id: &str) -> Result<()> {
    if id.is_empty() || id.len() > MAX_EXT_ID_BYTES {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("external ID length {} out of 1..={MAX_EXT_ID_BYTES}", id.len()),
        ));
    }
    if id.contains('\0') {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "external ID cannot contain NUL byte"));
    }
    if id.starts_with("__deleted:") {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            "external ID cannot start with reserved prefix '__deleted:'",
        ));
    }
    Ok(())
}

pub(super) fn validate_field_kind_with_resolver<F>(
    kind: &FieldKind,
    val: &CanonicalValue,
    path: &str,
    allow_dangling: bool,
    resolve_ref: &mut F,
) -> Result<CanonicalValue>
where
    F: FnMut(&[TypeId], &str) -> Result<EntityKey>,
{
    match (kind, val) {
        (FieldKind::String, CanonicalValue::String(_))
        | (FieldKind::Boolean, CanonicalValue::Bool(_))
        | (FieldKind::Bytes, CanonicalValue::Bytes(_))
        | (FieldKind::Timestamp, CanonicalValue::Timestamp { .. }) => Ok(val.clone()),
        (FieldKind::Object, CanonicalValue::Object(_)) | (FieldKind::Any, _) => {
            if val.contains_internal_ref() {
                return Err(ElmdbError::new(
                    ErrorCode::ValidationFailed,
                    format!("field '{path}' cannot contain internal EntityRef/DanglingRef"),
                ));
            }
            Ok(val.clone())
        }
        (FieldKind::Timestamp, CanonicalValue::Int(ms)) => Ok(CanonicalValue::Timestamp { ms: *ms, ns: 0 }),
        (FieldKind::Number, CanonicalValue::Int(i)) => Ok(CanonicalValue::Int(*i)),
        (FieldKind::Number, CanonicalValue::Float(f)) => CanonicalValue::float(*f),
        (FieldKind::Int64, CanonicalValue::Int(_)) => Ok(val.clone()),
        (FieldKind::Integer, CanonicalValue::Int(i))
            if (-9_007_199_254_740_991..=9_007_199_254_740_991).contains(i) =>
        {
            Ok(CanonicalValue::Int(*i))
        }
        (FieldKind::Integer, CanonicalValue::Float(f))
            if f.fract() == 0.0 && (-9_007_199_254_740_991.0..=9_007_199_254_740_991.0).contains(f) =>
        {
            Ok(CanonicalValue::Int(*f as i64))
        }
        (FieldKind::Enum(allowed), CanonicalValue::String(s)) if allowed.iter().any(|a| a == s) => {
            Ok(CanonicalValue::String(s.clone()))
        }
        (FieldKind::Ref { to, .. }, CanonicalValue::String(ext_id)) => {
            let target_key = resolve_ref(to, ext_id)?;
            Ok(CanonicalValue::EntityRef(target_key.0))
        }
        (FieldKind::Ref { .. }, CanonicalValue::DanglingRef(ext)) if allow_dangling => {
            Ok(CanonicalValue::DanglingRef(ext.clone()))
        }
        (FieldKind::Ref { .. }, CanonicalValue::EntityRef(_) | CanonicalValue::DanglingRef(_)) => Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!(
                "field '{path}' does not accept raw internal EntityRef/DanglingRef in client writes; pass an external ID string"
            ),
        )),
        (FieldKind::List(elem_kind), CanonicalValue::Array(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(validate_field_kind_with_resolver(elem_kind, item, path, allow_dangling, resolve_ref)?);
            }
            Ok(CanonicalValue::Array(out))
        }
        _ => Err(ElmdbError::new(
            ErrorCode::ValidationFailed,
            format!("value does not match declared field type for '{path}'"),
        )),
    }
}

fn kind_forbids_dangling_ref(kind: &FieldKind) -> bool {
    match kind {
        FieldKind::Ref { on_delete, .. } => *on_delete != OnDeletePolicy::AllowDangling,
        FieldKind::List(inner) => kind_forbids_dangling_ref(inner),
        _ => false,
    }
}

fn value_contains_dangling_ref(val: &CanonicalValue) -> bool {
    match val {
        CanonicalValue::DanglingRef(_) => true,
        CanonicalValue::Array(items) => items.iter().any(value_contains_dangling_ref),
        _ => false,
    }
}

pub(super) fn validate_and_resolve_loaded_field<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    kind: &FieldKind,
    val: &CanonicalValue,
    path: &str,
    allow_dangling: bool,
) -> Result<CanonicalValue> {
    if !allow_dangling && value_contains_dangling_ref(val) {
        return Err(ElmdbError::new(
            ErrorCode::ValidationFailed,
            format!("field '{path}' does not permit dangling references"),
        ));
    }
    validate_field_kind_with_resolver(kind, val, path, allow_dangling, &mut |to, ext_id| {
        let target_key = lookup_ext_id_in_txn(txn, dbs, ext_id)?.ok_or_else(|| {
            ElmdbError::new(ErrorCode::EntityNotFound, format!("loaded ref target '{ext_id}' not found"))
        })?;
        let raw = txn
            .get(dbs.entities, &target_key.to_ne_bytes())?
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing entity row for ext_id"))?;
        let (hdr, _) = decode_row_header(&raw)?;
        if !to.contains(&hdr.type_id) {
            return Err(ElmdbError::new(
                ErrorCode::ValidationFailed,
                format!("loaded ref target '{ext_id}' has disallowed type"),
            ));
        }
        Ok(target_key)
    })
}

/// Reads the persisted `(next_entity_key, next_rel_key)` sequence high-water marks in `txn`.
pub fn read_sequence_hwms_in_txn<R: KvRead>(txn: &R, dbs: &SystemDbs) -> Result<(u64, u64)> {
    let entity_hwm = match txn.get(dbs.sequences, SEQ_ENTITY_KEY)? {
        Some(bytes) => decode_u64_le(&bytes, "SEQ_ENTITY_KEY")?,
        None => 0,
    };
    let rel_hwm = match txn.get(dbs.sequences, SEQ_REL_KEY)? {
        Some(bytes) => decode_u64_le(&bytes, "SEQ_REL_KEY")?,
        None => 0,
    };
    Ok((entity_hwm, rel_hwm))
}

/// Reads all non-zero per-type `SEQ_AUTO_ID_PREFIX` high-water marks keyed by `TypeDef.name`.
pub fn read_auto_id_hwms_in_txn<R: KvRead>(
    txn: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
) -> Result<BTreeMap<String, u64>> {
    let mut out = BTreeMap::new();
    let mut cur = txn.cursor(dbs.sequences)?;
    let mut step = cur.seek_ge(&[SEQ_AUTO_ID_PREFIX])?;
    while let Some((k, v)) = step {
        if k.first() != Some(&SEQ_AUTO_ID_PREFIX) {
            break;
        }
        if k.len() == 3 {
            let tid = TypeId(u16::from_be_bytes([k[1], k[2]]));
            let hwm = decode_u64_le(&v, "SEQ_AUTO_ID")?;
            if let Some(td) = schema.type_by_id(tid) {
                out.insert(td.name.clone(), hwm);
            }
        }
        step = cur.next()?;
    }
    Ok(out)
}

impl<S: KvStore, C: Clock> Engine<S, C> {
    /// Atomically installs an already-compiled `CompiledSchema` on a fresh staging database
    /// during `dump::load`, pre-opening active index trees and initializing empty projections.
    pub fn install_loaded_schema(&self, compiled: CompiledSchema, diff: &SchemaDiff) -> Result<()> {
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        for def in &compiled.indexes {
            let _ = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        }
        self.projections.on_schema_change(&mut *txn, &compiled, &self.dbs, diff)?;
        let seq = self.next_commit_seq(&*txn)?;
        persist_schema(&mut *txn, &self.dbs, &compiled, seq)?;
        txn.commit()?;
        self.publish_schema_monotonic(Arc::new(compiled));
        Ok(())
    }

    /// Restores persisted per-type `SEQ_AUTO_ID_PREFIX` high-water marks during `dump::load`.
    pub fn restore_loaded_auto_id_hwms(&self, hwms: &BTreeMap<String, u64>) -> Result<()> {
        if hwms.is_empty() {
            return Ok(());
        }
        let (_, _) = self.run_maintenance_write(|txn, schema, dbs| {
            for (type_name, &hwm) in hwms {
                let tdef = schema.type_by_name_any(type_name).ok_or_else(|| {
                    ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}' in autoIdHwms"))
                })?;
                let mut seq_key = [0u8; 3];
                seq_key[0] = SEQ_AUTO_ID_PREFIX;
                seq_key[1..3].copy_from_slice(&tdef.id.0.to_be_bytes());
                let cur = match txn.get(dbs.sequences, &seq_key)? {
                    Some(bytes) => decode_u64_le(&bytes, "SEQ_AUTO_ID")?,
                    None => 0,
                };
                let final_hwm = cur.max(hwm);
                txn.put(dbs.sequences, &seq_key, &final_hwm.to_le_bytes())?;
            }
            Ok(())
        })?;
        Ok(())
    }

    /// Restores primary entities with their exact `EntityKey`s, `SEQ_ENTITY_KEY` high-water mark,
    /// `ext_id`, `type_list`, live `EntityRef`s, preserved `DanglingRef`s (never re-bound to reused IDs),
    /// `ref_in`, `extra`, trashed flags, and timestamps.
    ///
    /// Used exclusively by `dump::load` (which subsequently runs `db.rebuild(None)`).
    pub fn restore_loaded_entities(&self, entities: &[LoadedEntitySpec], next_entity_key_hwm: u64) -> Result<()> {
        self.restore_loaded_entities_with_options(entities, next_entity_key_hwm, false)
    }

    /// Like [`Self::restore_loaded_entities`], optionally enforcing `!fdef.archived && !fdef.optional`
    /// required-field presence across both active and archived types (`enforce_required = true` in `dump::load`).
    pub fn restore_loaded_entities_with_options(
        &self,
        entities: &[LoadedEntitySpec],
        next_entity_key_hwm: u64,
        enforce_required: bool,
    ) -> Result<()> {
        for e in entities {
            validate_external_id(&e.id)?;
            if e.key.0 == 0 {
                return Err(ElmdbError::new(ErrorCode::InvalidArgument, "loaded EntityKey must be >= 1"));
            }
            for (k, v) in &e.extra {
                if k == "__proto__" || k.starts_with("__archived_") {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!("reserved field name '{k}' is not permitted"),
                    ));
                }
                v.validate_canonical()?;
                if v.contains_internal_ref() {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!("extra field '{k}' cannot contain internal EntityRef/DanglingRef"),
                    ));
                }
            }
        }
        let (_, _) = self.run_maintenance_write(|txn, schema, dbs| {
            let seq = read_commit_seq(txn, dbs)?;
            let mut max_key = next_entity_key_hwm;
            // Pass 1: register `ext_id`, `type_list`, and stub entity headers so forward/cyclic refs
            // resolve cleanly in Pass 2.
            for e in entities {
                let tdef = schema.type_by_name_any(&e.type_name).ok_or_else(|| {
                    ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{}' in dump", e.type_name))
                })?;
                max_key = max_key.max(e.key.0);
                if !txn.put_no_overwrite(dbs.ext_id, e.id.as_bytes(), &e.key.0.to_le_bytes())? {
                    return Err(ElmdbError::new(
                        ErrorCode::EntityAlreadyExists,
                        format!("duplicate external ID '{}' in dump", e.id),
                    ));
                }
                let mut stub = PackedRow {
                    header: RowHeader::new(
                        tdef.id,
                        0,
                        e.id.clone(),
                        seq,
                        e.created_at_ms,
                        e.updated_at_ms,
                        e.trashed_at_ms,
                    ),
                    fields: BTreeMap::new(),
                    extra: BTreeMap::new(),
                };
                apply_entity_trash_state(
                    txn,
                    dbs,
                    tdef.id,
                    e.key,
                    TrashTransition::Create { row: &mut stub, trashed: e.trashed },
                )?;
                let enc_stub = encode_row(&stub)?;
                if !txn.put_no_overwrite(dbs.entities, &e.key.to_ne_bytes(), &enc_stub.row_bytes)? {
                    return Err(ElmdbError::new(
                        ErrorCode::EntityAlreadyExists,
                        format!("duplicate EntityKey {} in dump", e.key.0),
                    ));
                }
            }

            // Pass 2: validate/resolve declared fields (including live EntityRef & preserved DanglingRef),
            // write `ref_in`, blobs, and final packed rows.
            for e in entities {
                let tdef = schema.type_by_name_any(&e.type_name).expect("type validated in pass 1");
                let mut declared = BTreeMap::new();
                let mut seen_fields: FxHashSet<&str> = FxHashSet::default();
                for (fname, raw_val) in &e.fields {
                    if !seen_fields.insert(fname.as_str()) {
                        return Err(ElmdbError::new(
                            ErrorCode::ValidationFailed,
                            format!("duplicate field '{fname}' on loaded entity '{}'", e.id),
                        ));
                    }
                    raw_val.validate_canonical()?;
                    let fdef = tdef
                        .field_by_name(fname)
                        .or_else(|| tdef.fields().iter().rev().find(|f| f.name == *fname))
                        .ok_or_else(|| {
                            ElmdbError::new(
                                ErrorCode::UnknownField,
                                format!("unknown field '{fname}' on type '{}'", e.type_name),
                            )
                        })?;
                    let allow_dangling = tdef.archived || fdef.archived || !kind_forbids_dangling_ref(&fdef.kind);
                    let resolved = if matches!(raw_val, CanonicalValue::Null) {
                        if !fdef.nullable {
                            return Err(ElmdbError::new(
                                ErrorCode::ValidationFailed,
                                format!("field '{}.{fname}' is not nullable", e.type_name),
                            ));
                        }
                        CanonicalValue::Null
                    } else {
                        validate_and_resolve_loaded_field(txn, dbs, &fdef.kind, raw_val, fname, allow_dangling)?
                    };
                    let mut refs = FxHashSet::default();
                    collect_entity_refs(&resolved, fdef.id, &mut refs);
                    for (target_key, fid) in refs {
                        txn.put(dbs.adj, &ref_in_key(target_key, e.key, fid), &[])?;
                    }
                    declared.insert(fdef.id, resolved);
                }
                if enforce_required {
                    for fdef in tdef.fields() {
                        if !fdef.archived && !fdef.optional && !declared.contains_key(&fdef.id) {
                            return Err(ElmdbError::new(
                                ErrorCode::ValidationFailed,
                                format!(
                                    "missing required field '{}.{}' on loaded entity '{}'",
                                    e.type_name, fdef.name, e.id
                                ),
                            ));
                        }
                    }
                }
                let mut row = PackedRow {
                    header: RowHeader::new(
                        tdef.id,
                        declared.len() as u16,
                        e.id.clone(),
                        seq,
                        e.created_at_ms,
                        e.updated_at_ms,
                        e.trashed_at_ms,
                    ),
                    fields: declared,
                    extra: e.extra.clone(),
                };
                apply_entity_trash_state(
                    txn,
                    dbs,
                    tdef.id,
                    e.key,
                    TrashTransition::StampUnchanged { row: &mut row, trashed: e.trashed },
                )?;
                let enc = encode_row(&row)?;
                for (fid, blob_bytes) in enc.blobs {
                    txn.put(dbs.blobs, &blob_key(e.key, fid), &blob_bytes)?;
                }
                txn.put(dbs.entities, &e.key.to_ne_bytes(), &enc.row_bytes)?;
            }

            let cur_hwm = match txn.get(dbs.sequences, SEQ_ENTITY_KEY)? {
                Some(bytes) => decode_u64_le(&bytes, "SEQ_ENTITY_KEY")?,
                None => 0,
            };
            let final_hwm = cur_hwm.max(max_key);
            txn.put(dbs.sequences, SEQ_ENTITY_KEY, &final_hwm.to_le_bytes())?;
            Ok(())
        })?;
        Ok(())
    }

    /// Restores primary relations with their exact `RelKey`s, `SEQ_REL_KEY` high-water mark,
    /// `adj` out/in/by_kind entries, and timestamps inside `retry_on_map_full`.
    pub fn restore_loaded_relations(&self, relations: &[LoadedRelationSpec], next_rel_key_hwm: u64) -> Result<()> {
        for r in relations {
            if r.key.0 == 0 {
                return Err(ElmdbError::new(ErrorCode::InvalidArgument, "loaded RelKey must be >= 1"));
            }
            if !r.weight.is_finite() {
                return Err(ElmdbError::new(ErrorCode::ValidationFailed, "relation weight must be finite"));
            }
            if let Some(ref info) = r.info {
                info.validate_canonical()?;
                if info.contains_internal_ref() {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        "relation info cannot contain internal EntityRef/DanglingRef",
                    ));
                }
            }
        }
        let (_, _) = self.run_maintenance_write(|txn, schema, dbs| {
            let mut max_rel_key = next_rel_key_hwm;
            for r in relations {
                let rdef = schema.relation_by_name_any(&r.rel_kind).ok_or_else(|| {
                    ElmdbError::new(ErrorCode::UnknownRelation, format!("unknown relation '{}' in dump", r.rel_kind))
                })?;
                let norm_weight = if r.weight == 0.0 { 0.0 } else { r.weight };
                if !rdef.weighted && norm_weight != 1.0 {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!("relation '{}' is unweighted", rdef.name),
                    ));
                }
                let src = lookup_ext_id_in_txn(txn, dbs, &r.source_id)?.ok_or_else(|| {
                    ElmdbError::new(
                        ErrorCode::EntityNotFound,
                        format!("loaded relation source '{}' not found", r.source_id),
                    )
                })?;
                let dst = lookup_ext_id_in_txn(txn, dbs, &r.target_id)?.ok_or_else(|| {
                    ElmdbError::new(
                        ErrorCode::EntityNotFound,
                        format!("loaded relation target '{}' not found", r.target_id),
                    )
                })?;
                let src_raw = txn.get(dbs.entities, &src.to_ne_bytes())?.ok_or_else(|| {
                    ElmdbError::new(ErrorCode::EntityNotFound, format!("loaded source entity {src:?} not found"))
                })?;
                let dst_raw = txn.get(dbs.entities, &dst.to_ne_bytes())?.ok_or_else(|| {
                    ElmdbError::new(ErrorCode::EntityNotFound, format!("loaded target entity {dst:?} not found"))
                })?;
                let (src_hdr, _) = decode_row_header(&src_raw)?;
                let (dst_hdr, _) = decode_row_header(&dst_raw)?;
                if !rdef.endpoints.is_empty() && !rdef.endpoints.contains(&(src_hdr.type_id, dst_hdr.type_id)) {
                    return Err(ElmdbError::new(
                        ErrorCode::EndpointMismatch,
                        format!("relation '{}' does not allow these endpoint types", rdef.name),
                    ));
                }
                check_cardinality_in_txn(txn, dbs, rdef, src, dst)?;
                if rdef.acyclic && (src == dst || reachable_via_in_txn(txn, dbs, rdef.id, dst, src)?) {
                    return Err(ElmdbError::new(
                        ErrorCode::CycleDetected,
                        format!("relation '{}' would introduce a cycle", rdef.name),
                    ));
                }
                max_rel_key = max_rel_key.max(r.key.0);
                let edge = PackedEdge {
                    key: r.key,
                    kind: rdef.id,
                    src,
                    dst,
                    weight: norm_weight,
                    created_at_ms: r.created_at_ms,
                    info: r.info.clone(),
                };
                if !txn.put_no_overwrite(dbs.relations, &r.key.to_ne_bytes(), &edge.encode())? {
                    return Err(ElmdbError::new(
                        ErrorCode::RelationAlreadyExists,
                        format!("duplicate RelKey {} in dump", r.key.0),
                    ));
                }
                let mut val = [0u8; 16];
                val[0..8].copy_from_slice(&edge.dst.to_be_bytes());
                val[8..16].copy_from_slice(&edge.weight.to_bits().to_le_bytes());
                txn.put(dbs.adj, &adj_key(TAG_ADJ_OUT, edge.src, edge.kind, edge.key), &val)?;
                val[0..8].copy_from_slice(&edge.src.to_be_bytes());
                txn.put(dbs.adj, &adj_key(TAG_ADJ_IN, edge.dst, edge.kind, edge.key), &val)?;
                txn.put(dbs.adj, &adj_by_kind_key(edge.kind, edge.key), &[])?;
            }
            let cur_hwm = match txn.get(dbs.sequences, SEQ_REL_KEY)? {
                Some(bytes) => decode_u64_le(&bytes, "SEQ_REL_KEY")?,
                None => 0,
            };
            let final_hwm = cur_hwm.max(max_rel_key);
            txn.put(dbs.sequences, SEQ_REL_KEY, &final_hwm.to_le_bytes())?;
            Ok(())
        })?;
        Ok(())
    }

    /// Restores retired `__archived_*` declared field definitions, their per-entity values, and
    /// per-field `archived: true` flags on archived types during lossless `dump::load` inside
    /// `retry_on_map_full` with fresh on-disk schema reads and monotonic schema publication.
    pub fn restore_loaded_retired_fields(
        &self,
        retired_defs: &[(String, String, crate::catalog::RawField)],
        retired_values: &[(String, Vec<(String, CanonicalValue)>)],
        archived_type_fields: &[(String, String)],
    ) -> Result<()> {
        if retired_defs.is_empty() && retired_values.is_empty() && archived_type_fields.is_empty() {
            return Ok(());
        }
        for (tname, fname, _) in retired_defs {
            if !fname.starts_with("__archived_")
                || fname.len() > crate::catalog::MAX_SYNTHETIC_ARCHIVED_NAME_LEN
                || fname.contains('\0')
            {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidSchema,
                    format!("invalid retired archived field name '{tname}.{fname}'"),
                ));
            }
        }
        let (mut txn, _) = self.begin_write_with_fresh_schema()?;
        let mut next_schema = load_schema(&*txn, &self.dbs)?;
        let type_name_to_id: BTreeMap<String, TypeId> =
            next_schema.types.iter().map(|t| (t.name.clone(), t.id)).collect();
        for (type_name, retired_name, rfield) in retired_defs {
            let td = next_schema.types.iter_mut().find(|t| t.name == *type_name).ok_or_else(|| {
                ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{type_name}' for retired field"))
            })?;
            if td.fields().iter().any(|f| f.name == *retired_name) {
                continue;
            }
            let kind = crate::catalog::compile_detached_field_kind(
                &rfield.kind,
                &type_name_to_id,
                true,
                &format!("types.{type_name}.fields.{retired_name}"),
            )?;
            let fid = FieldId(td.next_field_id);
            td.next_field_id = td
                .next_field_id
                .checked_add(1)
                .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidSchema, "FieldId u16 space exhausted"))?;
            td.fields_mut().push(FieldDef {
                id: fid,
                name: retired_name.clone(),
                kind,
                optional: rfield.optional,
                nullable: rfield.nullable,
                archived: true,
            });
        }
        for (type_name, fname) in archived_type_fields {
            if let Some(td) = next_schema.types.iter_mut().find(|t| t.archived && t.name == *type_name) {
                for f in td.fields_mut() {
                    if f.name == *fname {
                        f.archived = true;
                    }
                }
            }
        }
        next_schema.epoch = next_schema.epoch.saturating_add(1);
        let seq = self.next_commit_seq(&*txn)?;
        persist_schema(&mut *txn, &self.dbs, &next_schema, seq)?;
        let next_maint = read_maint_seq(&*txn, &self.dbs)?.saturating_add(1);
        txn.put(self.dbs.meta, META_MAINT_SEQ_KEY, &next_maint.to_le_bytes())?;

        for (ext_id, field_vals) in retired_values {
            let Some(key) = lookup_ext_id_in_txn(&*txn, &self.dbs, ext_id)? else {
                continue;
            };
            let Some(raw) = txn.get(self.dbs.entities, &key.to_ne_bytes())? else {
                continue;
            };
            let prev_blobs: FxHashSet<FieldId> = blob_field_ids_of(&raw)?.into_iter().collect();
            let mut packed = decode_row(&raw, |fid| {
                Ok(txn.get(self.dbs.blobs, &blob_key(key, fid))?.map(std::borrow::Cow::into_owned))
            })?;
            let Some(td) = next_schema.type_by_id(packed.header.type_id) else {
                continue;
            };
            for (fname, raw_val) in field_vals {
                raw_val.validate_canonical()?;
                let Some(fdef) = td.fields().iter().find(|f| f.archived && f.name == *fname) else {
                    continue;
                };
                let resolved = if matches!(raw_val, CanonicalValue::Null) {
                    CanonicalValue::Null
                } else {
                    validate_and_resolve_loaded_field(&*txn, &self.dbs, &fdef.kind, raw_val, fname, true)?
                };
                let mut refs = FxHashSet::default();
                collect_entity_refs(&resolved, fdef.id, &mut refs);
                for (target_key, fid) in refs {
                    txn.put(self.dbs.adj, &ref_in_key(target_key, key, fid), &[])?;
                }
                packed.fields.insert(fdef.id, resolved);
            }
            packed.header.field_count = packed.fields.len() as u16;
            let enc = encode_row(&packed)?;
            let new_blob_set: FxHashSet<FieldId> = enc.blob_field_ids.iter().copied().collect();
            for (fid, blob_bytes) in enc.blobs {
                txn.put(self.dbs.blobs, &blob_key(key, fid), &blob_bytes)?;
            }
            for old_fid in prev_blobs {
                if !new_blob_set.contains(&old_fid) {
                    txn.del(self.dbs.blobs, &blob_key(key, old_fid))?;
                }
            }
            txn.put(self.dbs.entities, &key.to_ne_bytes(), &enc.row_bytes)?;
        }

        txn.commit()?;
        self.publish_schema_monotonic(Arc::new(next_schema));
        Ok(())
    }

    /// Restores schemaless `additionalFields` (`packed.extra`) onto loaded entities inside a single
    /// maintenance transaction (used by `dump::load` so extra fields — including those shadowing
    /// archived declared fields or residing on trashed/archived rows — round-trip with exact storage tier).
    pub fn restore_loaded_extra_fields(&self, extras: &[(String, BTreeMap<String, CanonicalValue>)]) -> Result<()> {
        if extras.is_empty() {
            return Ok(());
        }
        for (_, fields) in extras {
            for (k, v) in fields {
                if k == "__proto__" || k.starts_with("__archived_") {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!("reserved field name '{k}' is not permitted"),
                    ));
                }
                v.validate_canonical()?;
                if v.contains_internal_ref() {
                    return Err(ElmdbError::new(
                        ErrorCode::ValidationFailed,
                        format!("extra field '{k}' cannot contain internal EntityRef/DanglingRef"),
                    ));
                }
            }
        }
        let (_, _) = self.run_maintenance_write(|txn, _schema, dbs| {
            for (ext_id, extra_fields) in extras {
                let Some(key) = lookup_ext_id_in_txn(txn, dbs, ext_id)? else {
                    continue;
                };
                let Some(raw) = txn.get(dbs.entities, &key.to_ne_bytes())? else {
                    continue;
                };
                let prev_blobs: FxHashSet<FieldId> = blob_field_ids_of(&raw)?.into_iter().collect();
                let mut packed = decode_row(&raw, |fid| {
                    Ok(txn.get(dbs.blobs, &blob_key(key, fid))?.map(std::borrow::Cow::into_owned))
                })?;
                for (k, v) in extra_fields {
                    packed.extra.insert(k.clone(), v.clone());
                }
                let enc = encode_row(&packed)?;
                let new_blob_set: FxHashSet<FieldId> = enc.blob_field_ids.iter().copied().collect();
                for (fid, blob_bytes) in enc.blobs {
                    txn.put(dbs.blobs, &blob_key(key, fid), &blob_bytes)?;
                }
                for old_fid in prev_blobs {
                    if !new_blob_set.contains(&old_fid) {
                        txn.del(dbs.blobs, &blob_key(key, old_fid))?;
                    }
                }
                txn.put(dbs.entities, &key.to_ne_bytes(), &enc.row_bytes)?;
            }
            Ok(())
        })?;
        Ok(())
    }

    /// Restores persisted entity and relation timestamps during lossless `dump::load` without
    /// altering field payloads, edges, or derived projections.
    pub fn restore_loaded_timestamps(
        &self,
        entity_timestamps: &[(String, i64, i64, i64)],
        edge_timestamps: &[(String, String, String, i64)],
    ) -> Result<()> {
        use std::collections::VecDeque;

        if entity_timestamps.is_empty() && edge_timestamps.is_empty() {
            return Ok(());
        }
        let (_, _) = self.run_maintenance_write(|txn, schema, dbs| {
            for (ext_id, created_at_ms, updated_at_ms, trashed_at_ms) in entity_timestamps {
                let Some(key) = lookup_ext_id_in_txn(txn, dbs, ext_id)? else {
                    continue;
                };
                let Some(raw) = txn.get(dbs.entities, &key.to_ne_bytes())? else {
                    continue;
                };
                let mut raw_owned = raw.into_owned();
                patch_row_timestamps_in_place(&mut raw_owned, *created_at_ms, *updated_at_ms, *trashed_at_ms)?;
                txn.put(dbs.entities, &key.to_ne_bytes(), &raw_owned)?;
            }

            if !edge_timestamps.is_empty() {
                let mut queues: FxHashMap<(RelKindId, EntityKey, EntityKey), VecDeque<i64>> = FxHashMap::default();
                for (rel_kind, src_ext, dst_ext, created_at_ms) in edge_timestamps {
                    let Some(rdef) = schema.relations.iter().find(|r| r.name == *rel_kind) else {
                        continue;
                    };
                    let Some(src) = lookup_ext_id_in_txn(txn, dbs, src_ext)? else {
                        continue;
                    };
                    let Some(dst) = lookup_ext_id_in_txn(txn, dbs, dst_ext)? else {
                        continue;
                    };
                    queues.entry((rdef.id, src, dst)).or_default().push_back(*created_at_ms);
                }
                let mut updates: Vec<(RelKey, Vec<u8>)> = Vec::new();
                {
                    let mut cur = txn.cursor(dbs.relations)?;
                    let mut item = cur.first()?;
                    while let Some((k, v)) = item {
                        if k.len() == 8 {
                            let rk = RelKey::from_ne_bytes(k.as_ref().try_into().expect("8"));
                            let mut edge = PackedEdge::decode(rk, &v)?;
                            if let Some(q) = queues.get_mut(&(edge.kind, edge.src, edge.dst))
                                && let Some(ts) = q.pop_front()
                            {
                                edge.created_at_ms = ts;
                                updates.push((rk, edge.encode()));
                            }
                        }
                        item = cur.next()?;
                    }
                }
                for (rk, bytes) in updates {
                    txn.put(dbs.relations, &rk.to_ne_bytes(), &bytes)?;
                }
            }

            Ok(())
        })?;
        Ok(())
    }
}
