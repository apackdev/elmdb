use super::*;

/// Visits the (row, field) pairs whose resolved value depends on this entity's external ID.
/// Reuse the adjacency cursor across targets and both directions of incident relations.
pub fn visit_referrers_with_cursor<'a>(
    cur: &mut impl KvCursor<'a>,
    target: EntityKey,
    mut visit: impl FnMut(EntityKey, FieldId),
) -> Result<()> {
    let mut prefix = [0u8; 9];
    prefix[0] = TAG_REF_IN;
    prefix[1..].copy_from_slice(&target.to_be_bytes());
    let mut entry = cur.seek_ge(&prefix)?;
    while let Some((key, _)) = entry {
        if !key.starts_with(&prefix) {
            break;
        }
        if key.len() != 19 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid incoming reference key"));
        }
        let referrer = EntityKey::from_be_bytes(key[9..17].try_into().expect("8"));
        visit(referrer, FieldId(u16::from_be_bytes([key[17], key[18]])));
        entry = cur.next()?;
    }
    Ok(())
}

pub(super) fn update_ref_in_for_row<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    referrer: EntityKey,
    before: Option<&PackedRow>,
    after: Option<&PackedRow>,
) -> Result<()> {
    let mut old_refs: FxHashSet<(EntityKey, FieldId)> = FxHashSet::default();
    if let Some(row) = before {
        for (&fid, val) in &row.fields {
            collect_entity_refs(val, fid, &mut old_refs);
        }
    }
    let mut new_refs: FxHashSet<(EntityKey, FieldId)> = FxHashSet::default();
    if let Some(row) = after {
        for (&fid, val) in &row.fields {
            collect_entity_refs(val, fid, &mut new_refs);
        }
    }
    for &(target, fid) in old_refs.difference(&new_refs) {
        txn.remove(dbs.adj, &ref_in_key(target, referrer, fid))?;
    }
    for &(target, fid) in new_refs.difference(&old_refs) {
        txn.put(dbs.adj, &ref_in_key(target, referrer, fid), &[])?;
    }
    Ok(())
}

impl<'a, S: KvStore, C: Clock> TxnCtx<'a, S, C> {
    pub(super) fn enforce_ref_in_on_destroy(&mut self, target: EntityKey, target_ext_id: &str) -> Result<()> {
        // Release the cursor before rewriting any of the referrer rows.
        let mut refs = Vec::new();
        visit_referrers_with_cursor(&mut self.txn.cursor(self.engine.dbs.adj)?, target, |row, field| {
            refs.push((row, field));
        })?;
        if refs.is_empty() {
            return Ok(());
        }

        // Group by referrer so each referrer row is checked & rewritten at most once.
        let mut by_referrer: BTreeMap<EntityKey, Vec<FieldId>> = BTreeMap::new();
        for (r, fid) in refs {
            if r != target {
                by_referrer.entry(r).or_default().push(fid);
            }
        }

        struct RefCleanupPlan {
            referrer_key: EntityKey,
            type_id: TypeId,
            old_raw: Vec<u8>,
            old_row: PackedRow,
            field_policies: Vec<(FieldId, OnDeletePolicy, bool)>,
        }

        // Pass 1 (read-only): reject immediately if ANY active Restrict referrer exists before mutating anything!
        let mut plans: Vec<RefCleanupPlan> = Vec::with_capacity(by_referrer.len());
        for (referrer_key, fids) in by_referrer {
            let (old_raw, old_row) = self.load_packed_row_with_raw(referrer_key)?;
            let tdef = self
                .schema
                .type_by_id(old_row.header.type_id)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing TypeDef for referrer"))?;

            let mut field_policies = Vec::with_capacity(fids.len());
            for fid in fids {
                let fdef = tdef
                    .field_by_id(fid)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "missing FieldDef for ref_in"))?;
                // Archived types/fields fall back to AllowDangling so archived data never permanently locks active rows.
                let policy = if tdef.archived || fdef.archived {
                    OnDeletePolicy::AllowDangling
                } else {
                    fdef.kind.ref_policy().map_or(OnDeletePolicy::Restrict, |(_, p)| p)
                };
                if policy == OnDeletePolicy::Restrict {
                    return Err(ElmdbError::new(
                        ErrorCode::Referenced,
                        format!(
                            "cannot destroy '{}': referenced by '{}' field '{}.{}'",
                            target_ext_id, old_row.header.ext_id, tdef.name, fdef.name
                        ),
                    ));
                }
                field_policies.push((fid, policy, fdef.nullable));
            }
            plans.push(RefCleanupPlan { referrer_key, type_id: tdef.id, old_raw, old_row, field_policies });
        }

        // Pass 2: apply SetNull (recursively through nested lists) and AllowDangling rewrites.
        for RefCleanupPlan { referrer_key, type_id, old_raw, old_row, field_policies } in plans {
            let mut next = old_row.clone();
            let mut changed_fields = FieldMask::empty();

            for (fid, policy, nullable) in field_policies {
                match policy {
                    OnDeletePolicy::Restrict => unreachable!("checked in pass 1"),
                    OnDeletePolicy::SetNull => match next.fields.get_mut(&fid) {
                        Some(CanonicalValue::EntityRef(k)) if *k == target.0 => {
                            if nullable {
                                next.fields.insert(fid, CanonicalValue::Null);
                            } else {
                                next.fields.remove(&fid);
                            }
                            changed_fields.insert(fid);
                        }
                        Some(val @ CanonicalValue::Array(_)) => {
                            if remove_ref_from_value(val, target.0) {
                                changed_fields.insert(fid);
                            }
                        }
                        _ => {}
                    },
                    OnDeletePolicy::AllowDangling => {
                        if let Some(val) = next.fields.get_mut(&fid)
                            && rewrite_ref_to_dangling(val, target.0, target_ext_id)
                        {
                            changed_fields.insert(fid);
                        }
                    }
                }
            }

            if !changed_fields.is_empty() {
                next.header.updated_seq = self.commit_seq();
                next.header.updated_at_ms = self.now_ms;
                next.header.field_count = next.fields.len() as u16;
                write_row_and_blobs(
                    &mut self.txn,
                    &self.engine.dbs,
                    referrer_key,
                    Some((&old_raw, &old_row)),
                    &next,
                    &[],
                )?;
                update_ref_in_for_row(&mut self.txn, &self.engine.dbs, referrer_key, Some(&old_row), Some(&next))?;
                self.record_pending_entity(referrer_key, type_id, Some(old_row), Some(next), changed_fields, false);
            }
        }
        Ok(())
    }

    pub(super) fn write_adj_entries(&mut self, edge: &PackedEdge) -> Result<()> {
        let mut val = [0u8; 16];
        val[0..8].copy_from_slice(&edge.dst.to_be_bytes());
        val[8..16].copy_from_slice(&edge.weight.to_bits().to_le_bytes());
        self.txn.put(self.engine.dbs.adj, &adj_key(TAG_ADJ_OUT, edge.src, edge.kind, edge.key), &val)?;

        val[0..8].copy_from_slice(&edge.src.to_be_bytes());
        self.txn.put(self.engine.dbs.adj, &adj_key(TAG_ADJ_IN, edge.dst, edge.kind, edge.key), &val)?;

        self.txn.put(self.engine.dbs.adj, &adj_by_kind_key(edge.kind, edge.key), &[])?;
        Ok(())
    }

    pub(super) fn delete_edge_by_key(&mut self, rel_key: RelKey) -> Result<()> {
        let Some(raw) = self.txn.get(self.engine.dbs.relations, &rel_key.to_ne_bytes())? else {
            return Ok(());
        };
        let edge = PackedEdge::decode(rel_key, &raw)?;
        self.txn.remove(self.engine.dbs.adj, &adj_key(TAG_ADJ_OUT, edge.src, edge.kind, rel_key))?;
        self.txn.remove(self.engine.dbs.adj, &adj_key(TAG_ADJ_IN, edge.dst, edge.kind, rel_key))?;
        self.txn.remove(self.engine.dbs.adj, &adj_by_kind_key(edge.kind, rel_key))?;
        self.txn.remove(self.engine.dbs.relations, &rel_key.to_ne_bytes())?;

        // Track endpoint types so `beforeCommit` hooks watching those types see the unlink!
        let src_ty = self.load_row_header(edge.src).ok().map(|h| h.type_id);
        let dst_ty = self.load_row_header(edge.dst).ok().map(|h| h.type_id);
        self.record_pending_edge(rel_key, edge.kind, Some(edge), None, (src_ty, dst_ty));
        Ok(())
    }

    pub(super) fn check_cardinality(
        &self,
        rdef: &crate::catalog::RelKindDef,
        src: EntityKey,
        dst: EntityKey,
    ) -> Result<()> {
        check_cardinality_in_txn(&self.txn, &self.engine.dbs, rdef, src, dst)
    }

    pub(super) fn find_outgoing_edges(
        &self,
        src: EntityKey,
        kind_filter: Option<RelKindId>,
        dst_filter: Option<EntityKey>,
    ) -> Result<Vec<RelKey>> {
        let mut prefix = Vec::with_capacity(11);
        prefix.push(TAG_ADJ_OUT);
        prefix.extend_from_slice(&src.to_be_bytes());
        if let Some(k) = kind_filter {
            prefix.extend_from_slice(&k.0.to_be_bytes());
        }
        let mut out = Vec::new();
        let mut cur = self.txn.cursor(self.engine.dbs.adj)?;
        let mut entry = cur.seek_ge(&prefix)?;
        while let Some((k, v)) = entry {
            if !k.starts_with(&prefix) || k.len() != 19 {
                break;
            }
            let Some(far_bytes) = v.get(0..8) else {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated adj value"));
            };
            let far = EntityKey(decode_u64_be(far_bytes, "adj far")?);
            if dst_filter.is_none_or(|d| d == far) {
                out.push(RelKey(decode_u64_be(&k[11..19], "adj rel_key")?));
            }
            entry = cur.next()?;
        }
        Ok(out)
    }

    pub(super) fn collect_incident_rel_keys(&self, node: EntityKey) -> Result<Vec<RelKey>> {
        let mut out = BTreeSet::new();
        for tag in [TAG_ADJ_OUT, TAG_ADJ_IN] {
            let mut prefix = [0u8; 9];
            prefix[0] = tag;
            prefix[1..9].copy_from_slice(&node.to_be_bytes());
            let mut cur = self.txn.cursor(self.engine.dbs.adj)?;
            let mut entry = cur.seek_ge(&prefix)?;
            while let Some((k, _)) = entry {
                if k.len() != 19 || k[0..9] != prefix {
                    break;
                }
                out.insert(RelKey::from_be_bytes(k[11..19].try_into().expect("8")));
                entry = cur.next()?;
            }
        }
        Ok(out.into_iter().collect())
    }
}

pub(super) fn first_adj_far_in_txn<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    tag: u8,
    node: EntityKey,
    kind: RelKindId,
) -> Result<Option<EntityKey>> {
    let mut prefix = [0u8; 11];
    prefix[0] = tag;
    prefix[1..9].copy_from_slice(&node.to_be_bytes());
    prefix[9..11].copy_from_slice(&kind.0.to_be_bytes());

    let mut cur = txn.cursor(dbs.adj)?;
    if let Some((k, v)) = cur.seek_ge(&prefix)?
        && k.len() == 19
        && k[0..11] == prefix
    {
        let Some(far_bytes) = v.get(0..8) else {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated adj value"));
        };
        return Ok(Some(EntityKey(decode_u64_be(far_bytes, "adj far")?)));
    }
    Ok(None)
}

pub(super) fn check_cardinality_in_txn<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    rdef: &crate::catalog::RelKindDef,
    src: EntityKey,
    dst: EntityKey,
) -> Result<()> {
    match rdef.cardinality {
        Cardinality::ManyToMany => Ok(()),
        Cardinality::ManyToOne => {
            if let Some(existing) = first_adj_far_in_txn(txn, dbs, TAG_ADJ_OUT, src, rdef.id)? {
                if existing == dst {
                    return Err(ElmdbError::new(
                        ErrorCode::RelationAlreadyExists,
                        format!("relation '{}' already links these entities", rdef.name),
                    ));
                }
                return Err(ElmdbError::new(
                    ErrorCode::CardinalityViolation,
                    format!("relation '{}' is many-to-one (source already linked elsewhere)", rdef.name),
                ));
            }
            Ok(())
        }
        Cardinality::OneToMany => {
            if let Some(existing) = first_adj_far_in_txn(txn, dbs, TAG_ADJ_IN, dst, rdef.id)? {
                if existing == src {
                    return Err(ElmdbError::new(
                        ErrorCode::RelationAlreadyExists,
                        format!("relation '{}' already links these entities", rdef.name),
                    ));
                }
                return Err(ElmdbError::new(
                    ErrorCode::CardinalityViolation,
                    format!("relation '{}' is one-to-many (target already linked from elsewhere)", rdef.name),
                ));
            }
            Ok(())
        }
        Cardinality::OneToOne => {
            if let Some(existing) = first_adj_far_in_txn(txn, dbs, TAG_ADJ_OUT, src, rdef.id)? {
                if existing == dst {
                    return Err(ElmdbError::new(
                        ErrorCode::RelationAlreadyExists,
                        format!("relation '{}' already links these entities", rdef.name),
                    ));
                }
                return Err(ElmdbError::new(
                    ErrorCode::CardinalityViolation,
                    format!("relation '{}' is one-to-one", rdef.name),
                ));
            }
            if first_adj_far_in_txn(txn, dbs, TAG_ADJ_IN, dst, rdef.id)?.is_some() {
                return Err(ElmdbError::new(
                    ErrorCode::CardinalityViolation,
                    format!("relation '{}' is one-to-one", rdef.name),
                ));
            }
            Ok(())
        }
    }
}

/// Whether an edge from `src` to `dst` would close a cycle of `kind`.
///
/// A path from `dst` back to `src` has to arrive through an edge into `src`. A new source has none, so
/// the graph below `dst` need not be walked.
pub(super) fn closes_cycle_in_txn<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    kind: RelKindId,
    src: EntityKey,
    dst: EntityKey,
) -> Result<bool> {
    Ok(src == dst
        || (first_adj_far_in_txn(txn, dbs, TAG_ADJ_IN, src, kind)?.is_some()
            && reachable_via_in_txn(txn, dbs, kind, dst, src)?))
}

fn reachable_via_in_txn<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    kind: RelKindId,
    start: EntityKey,
    goal: EntityKey,
) -> Result<bool> {
    let mut visited: FxHashSet<u64> = FxHashSet::default();
    let mut stack = vec![start];
    visited.insert(start.0);

    while let Some(node) = stack.pop() {
        let mut prefix = [0u8; 11];
        prefix[0] = TAG_ADJ_OUT;
        prefix[1..9].copy_from_slice(&node.to_be_bytes());
        prefix[9..11].copy_from_slice(&kind.0.to_be_bytes());

        let mut cur = txn.cursor(dbs.adj)?;
        let mut entry = cur.seek_ge(&prefix)?;
        while let Some((k, v)) = entry {
            if k.len() != 19 || k[0..11] != prefix {
                break;
            }
            let Some(far_bytes) = v.get(0..8) else {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated adj value"));
            };
            let far = EntityKey(decode_u64_be(far_bytes, "adj far")?);
            if far == goal {
                return Ok(true);
            }
            if visited.insert(far.0) {
                stack.push(far);
            }
            entry = cur.next()?;
        }
    }
    Ok(false)
}

pub(super) fn ref_in_key(target: EntityKey, referrer: EntityKey, fid: FieldId) -> [u8; 19] {
    let mut k = [0u8; 19];
    k[0] = TAG_REF_IN;
    k[1..9].copy_from_slice(&target.to_be_bytes());
    k[9..17].copy_from_slice(&referrer.to_be_bytes());
    k[17..19].copy_from_slice(&fid.0.to_be_bytes());
    k
}

pub(super) fn adj_key(tag: u8, node: EntityKey, kind: RelKindId, rel_key: RelKey) -> [u8; 19] {
    let mut k = [0u8; 19];
    k[0] = tag;
    k[1..9].copy_from_slice(&node.to_be_bytes());
    k[9..11].copy_from_slice(&kind.0.to_be_bytes());
    k[11..19].copy_from_slice(&rel_key.to_be_bytes());
    k
}

pub(super) fn adj_by_kind_key(kind: RelKindId, rel_key: RelKey) -> [u8; 11] {
    let mut k = [0u8; 11];
    k[0] = TAG_ADJ_BY_KIND;
    k[1..3].copy_from_slice(&kind.0.to_be_bytes());
    k[3..11].copy_from_slice(&rel_key.to_be_bytes());
    k
}

pub(super) fn collect_entity_refs(val: &CanonicalValue, fid: FieldId, out: &mut FxHashSet<(EntityKey, FieldId)>) {
    match val {
        CanonicalValue::EntityRef(k) => {
            out.insert((EntityKey(*k), fid));
        }
        CanonicalValue::Array(items) => {
            for item in items {
                collect_entity_refs(item, fid, out);
            }
        }
        _ => {}
    }
}

pub(super) fn rewrite_ref_to_dangling(val: &mut CanonicalValue, target: u64, ext_id: &str) -> bool {
    match val {
        CanonicalValue::EntityRef(k) if *k == target => {
            *val = CanonicalValue::DanglingRef(ext_id.to_owned());
            true
        }
        CanonicalValue::Array(items) => {
            let mut changed = false;
            for item in items {
                changed |= rewrite_ref_to_dangling(item, target, ext_id);
            }
            changed
        }
        _ => false,
    }
}

pub(super) fn remove_ref_from_value(val: &mut CanonicalValue, target: u64) -> bool {
    match val {
        CanonicalValue::Array(items) => {
            let before = items.len();
            items.retain(|item| !matches!(item, CanonicalValue::EntityRef(k) if *k == target));
            let mut changed = items.len() != before;
            for item in items.iter_mut() {
                changed |= remove_ref_from_value(item, target);
            }
            changed
        }
        _ => false,
    }
}
