use super::*;

/// Streaming integrity verifier across primary and system tables:
/// verifies bidirectional consistency of `ext_id <-> entities`, `entities <-> blobs`,
/// `entities <-> adj(TAG_TYPE_LIVE, TAG_TYPE_TRASHED, TAG_REF_IN)`, and `relations <-> adj(TAG_ADJ_OUT, TAG_ADJ_IN, TAG_ADJ_BY_KIND)`.
///
/// It also reports stored data that the schema does not allow: values that no write of the field accepts,
/// missing required fields, undeclared fields of a type that never took any, references that dangle although `onDelete` forbids it, and
/// edges against the endpoints, weight, cardinality or acyclicity of their relation. Those come last, so
/// they never crowd out damage. Working memory is constant, except for the edges of acyclic relations.
pub fn check_primary_integrity<R: KvRead>(
    ro: &R,
    schema: &CompiledSchema,
    dbs: &SystemDbs,
    max_mismatches: usize,
) -> Result<Vec<String>> {
    let mut mismatches = Vec::new();
    let push = |mismatches: &mut Vec<String>, msg: String| {
        if mismatches.len() < max_mismatches {
            mismatches.push(msg);
        }
    };

    let mut violations: Vec<String> = Vec::new();
    let mut report = |violation: String| {
        // mutant-skip: replace < with <= in check_primary_integrity
        // One too many is cut off at the end.
        if violations.len() < max_mismatches {
            violations.push(format!("primary(constraints): {violation}"));
        }
    };

    // 1. `ext_id` -> `entities`
    {
        let mut cur = ro.cursor(dbs.ext_id)?;
        let mut step = cur.first()?;
        while let Some((k, v)) = step {
            if mismatches.len() == max_mismatches {
                return Ok(mismatches);
            }
            let ext_id = match std::str::from_utf8(&k) {
                Ok(s) => s,
                Err(_) => {
                    push(&mut mismatches, "primary(ext_id): non-UTF8 key".into());
                    step = cur.next()?;
                    continue;
                }
            };
            if v.len() != 8 {
                push(&mut mismatches, format!("primary(ext_id): key '{ext_id}' has invalid value len {}", v.len()));
                step = cur.next()?;
                continue;
            }
            let ek = EntityKey(u64::from_le_bytes(v.as_ref().try_into().expect("8")));
            match ro.get(dbs.entities, &ek.to_ne_bytes())? {
                None => push(&mut mismatches, format!("primary(ext_id): '{ext_id}' points to missing entity {ek:?}")),
                Some(raw) => match decode_row_header(&raw) {
                    Err(e) => push(
                        &mut mismatches,
                        format!("primary(ext_id): '{ext_id}' points to corrupt entity {ek:?}: {}", e.message),
                    ),
                    Ok((hdr, _)) if hdr.ext_id != ext_id => push(
                        &mut mismatches,
                        format!("primary(ext_id): '{ext_id}' maps to {ek:?} whose header ext_id is '{}'", hdr.ext_id),
                    ),
                    Ok(_) => {}
                },
            }
            step = cur.next()?;
        }
    }

    // 2. `entities` -> `ext_id`, `type_list`, `blobs`, `ref_in` (+ target existence & max key tracking)
    let mut max_entity_key = 0u64;
    {
        let mut cur = ro.cursor(dbs.entities)?;
        let mut step = cur.first()?;
        while let Some((k, raw)) = step {
            if mismatches.len() >= max_mismatches {
                return Ok(mismatches);
            }
            let Ok(ek_bytes): std::result::Result<[u8; 8], _> = k.as_ref().try_into() else {
                push(&mut mismatches, format!("primary(entities): invalid key len {}", k.len()));
                step = cur.next()?;
                continue;
            };
            let ek = EntityKey::from_ne_bytes(ek_bytes);
            max_entity_key = max_entity_key.max(ek.0);
            let row = match decode_row(&raw, |fid| {
                Ok(ro.get(dbs.blobs, &blob_key(ek, fid))?.map(std::borrow::Cow::into_owned))
            }) {
                Ok(r) => r,
                Err(e) => {
                    push(&mut mismatches, format!("primary(entities): corrupt row {ek:?}: {}", e.message));
                    step = cur.next()?;
                    continue;
                }
            };
            if schema.type_by_id(row.header.type_id).is_none() {
                push(
                    &mut mismatches,
                    format!("primary(entities): entity {ek:?} has unknown type_id {}", row.header.type_id.0),
                );
            }
            match ro.get(dbs.ext_id, row.header.ext_id.as_bytes())? {
                Some(v) if v.len() == 8 && EntityKey(u64::from_le_bytes(v.as_ref().try_into().expect("8"))) == ek => {}
                _ => push(
                    &mut mismatches,
                    format!("primary(entities): entity {ek:?} ('{}') missing/mismatched in ext_id", row.header.ext_id),
                ),
            }
            let is_trashed = row.header.is_trashed();
            let expected_key = type_membership_key(row.header.type_id, ek, is_trashed);
            let forbidden_key = type_membership_key(row.header.type_id, ek, !is_trashed);
            if ro.get(dbs.adj, &expected_key)?.is_none() {
                push(
                    &mut mismatches,
                    format!(
                        "primary(entities): entity {ek:?} (trashed={is_trashed}) missing from type_list for type {}",
                        row.header.type_id.0
                    ),
                );
            }
            if ro.get(dbs.adj, &forbidden_key)?.is_some() {
                push(
                    &mut mismatches,
                    format!(
                        "primary(entities): entity {ek:?} (trashed={is_trashed}) also present in opposite type_list for type {}",
                        row.header.type_id.0
                    ),
                );
            }
            report_entity_violations(ro, schema, dbs, &row, &mut report)?;
            let mut refs: FxHashSet<(EntityKey, FieldId)> = FxHashSet::default();
            for (&fid, val) in &row.fields {
                collect_entity_refs(val, fid, &mut refs);
            }
            for (target, fid) in refs {
                if ro.get(dbs.entities, &target.to_ne_bytes())?.is_none() {
                    push(
                        &mut mismatches,
                        format!(
                            "primary(entities): entity {ek:?} field {} -> dangling EntityRef target {target:?}",
                            fid.0
                        ),
                    );
                }
                if ro.get(dbs.adj, &ref_in_key(target, ek, fid))?.is_none() {
                    push(
                        &mut mismatches,
                        format!("primary(entities): entity {ek:?} field {} -> {target:?} missing from ref_in", fid.0),
                    );
                }
            }
            step = cur.next()?;
        }
    }

    // 3. `blobs` -> `entities` (detect orphan blobs)
    {
        let mut cur = ro.cursor(dbs.blobs)?;
        let mut step = cur.first()?;
        while let Some((k, _)) = step {
            if mismatches.len() >= max_mismatches {
                return Ok(mismatches);
            }
            if k.len() != 10 {
                push(&mut mismatches, format!("primary(blobs): invalid key len {}", k.len()));
                step = cur.next()?;
                continue;
            }
            let ek = EntityKey::from_be_bytes(k[0..8].try_into().expect("8"));
            let fid = FieldId(u16::from_be_bytes(k[8..10].try_into().expect("2")));
            match ro.get(dbs.entities, &ek.to_ne_bytes())? {
                None => push(&mut mismatches, format!("primary(blobs): orphan blob ({ek:?}, field {})", fid.0)),
                Some(raw) => match blob_field_ids_of(&raw) {
                    Ok(fids) if fids.contains(&fid) => {}
                    Ok(_) => {
                        push(&mut mismatches, format!("primary(blobs): unreferenced blob ({ek:?}, field {})", fid.0))
                    }
                    Err(e) => {
                        push(&mut mismatches, format!("primary(blobs): owner entity {ek:?} corrupt: {}", e.message))
                    }
                },
            }
            step = cur.next()?;
        }
    }

    // 3b. `embeddings` -> declared or retained vector index, payload layout/finiteness, & `entities`
    {
        let mut cur = ro.cursor(dbs.embeddings)?;
        let mut step = cur.first()?;
        while let Some((k, v)) = step {
            if mismatches.len() == max_mismatches {
                return Ok(mismatches);
            }
            if k.len() != 16 {
                push(&mut mismatches, format!("primary(embeddings): invalid key len {}", k.len()));
                step = cur.next()?;
                continue;
            }
            let idx_id = IndexId(u32::from_be_bytes(k[0..4].try_into().expect("4")));
            let ek = EntityKey::from_be_bytes(k[4..12].try_into().expect("8"));
            let chunk = u32::from_be_bytes(k[12..16].try_into().expect("4"));
            let Some((def, dims)) = schema.vector_owner(idx_id).and_then(|def| Some((def, def.kind.vector_dims()?)))
            else {
                push(
                    &mut mismatches,
                    format!(
                        "primary(embeddings): orphan embedding ({idx_id:?}, {ek:?}, {chunk}) for unknown/non-vector index"
                    ),
                );
                step = cur.next()?;
                continue;
            };
            let expected_len = 12usize + (dims as usize) * 4;
            let payload_ok = v.len() == expected_len
                && u32::from_le_bytes(v[8..12].try_into().expect("4")) == dims
                && v[12..].as_chunks::<4>().0.iter().all(|&b| f32::from_le_bytes(b).is_finite());
            if !payload_ok {
                push(
                    &mut mismatches,
                    format!("primary(embeddings): corrupt payload for ({idx_id:?}, {ek:?}, {chunk})"),
                );
            }
            match ro.get(dbs.entities, &ek.to_ne_bytes())? {
                None => push(
                    &mut mismatches,
                    format!("primary(embeddings): orphan embedding ({idx_id:?}, {ek:?}, {chunk}): missing entity"),
                ),
                Some(raw) => match decode_row_header(&raw) {
                    Ok((hdr, _)) if hdr.type_id == def.type_id => {}
                    Ok((hdr, _)) => push(
                        &mut mismatches,
                        format!(
                            "primary(embeddings): orphan embedding ({idx_id:?}, {ek:?}, {chunk}): wrong entity type {:?} != {:?}",
                            hdr.type_id, def.type_id
                        ),
                    ),
                    Err(e) => push(
                        &mut mismatches,
                        format!("primary(embeddings): owner entity {ek:?} corrupt: {}", e.message),
                    ),
                },
            }
            step = cur.next()?;
        }
    }

    // 4. `relations` -> `entities` & `adj` (`TAG_ADJ_OUT`, `TAG_ADJ_IN`, `TAG_ADJ_BY_KIND`)
    let mut max_rel_key = 0u64;
    let mut acyclic_edges: BTreeMap<RelKindId, Vec<(EntityKey, EntityKey)>> = BTreeMap::new();
    {
        let mut cur = ro.cursor(dbs.relations)?;
        let mut step = cur.first()?;
        while let Some((k, v)) = step {
            if mismatches.len() == max_mismatches {
                return Ok(mismatches);
            }
            let Ok(rk_bytes): std::result::Result<[u8; 8], _> = k.as_ref().try_into() else {
                push(&mut mismatches, format!("primary(relations): invalid key len {}", k.len()));
                step = cur.next()?;
                continue;
            };
            let rk = RelKey::from_ne_bytes(rk_bytes);
            max_rel_key = max_rel_key.max(rk.0);
            let edge = match PackedEdge::decode(rk, &v) {
                Ok(e) => e,
                Err(e) => {
                    push(&mut mismatches, format!("primary(relations): corrupt edge {rk:?}: {}", e.message));
                    step = cur.next()?;
                    continue;
                }
            };
            match schema.relation_by_id(edge.kind) {
                None => {
                    push(&mut mismatches, format!("primary(relations): edge {rk:?} has unknown kind {}", edge.kind.0))
                }
                Some(rdef) if !rdef.archived => {
                    report_edge_violations(ro, schema, dbs, rdef, &edge, &mut report)?;
                    if rdef.acyclic {
                        acyclic_edges.entry(rdef.id).or_default().push((edge.src, edge.dst));
                    }
                }
                Some(_) => {}
            }
            if ro.get(dbs.entities, &edge.src.to_ne_bytes())?.is_none() {
                push(&mut mismatches, format!("primary(relations): edge {rk:?} missing src {:?}", edge.src));
            }
            if ro.get(dbs.entities, &edge.dst.to_ne_bytes())?.is_none() {
                push(&mut mismatches, format!("primary(relations): edge {rk:?} missing dst {:?}", edge.dst));
            }
            let mut expected_out = [0u8; 16];
            expected_out[0..8].copy_from_slice(&edge.dst.to_be_bytes());
            expected_out[8..16].copy_from_slice(&edge.weight.to_bits().to_le_bytes());
            if ro.get(dbs.adj, &adj_key(TAG_ADJ_OUT, edge.src, edge.kind, rk))?.as_deref() != Some(&expected_out[..]) {
                push(&mut mismatches, format!("primary(relations): edge {rk:?} missing/mismatched in adj_out"));
            }
            let mut expected_in = [0u8; 16];
            expected_in[0..8].copy_from_slice(&edge.src.to_be_bytes());
            expected_in[8..16].copy_from_slice(&edge.weight.to_bits().to_le_bytes());
            if ro.get(dbs.adj, &adj_key(TAG_ADJ_IN, edge.dst, edge.kind, rk))?.as_deref() != Some(&expected_in[..]) {
                push(&mut mismatches, format!("primary(relations): edge {rk:?} missing/mismatched in adj_in"));
            }
            if ro.get(dbs.adj, &adj_by_kind_key(edge.kind, rk))?.is_none() {
                push(&mut mismatches, format!("primary(relations): edge {rk:?} missing in adj_by_kind"));
            }
            step = cur.next()?;
        }
    }

    for (kind, edges) in acyclic_edges {
        if has_cycle(edges)
            && let Some(rdef) = schema.relation_by_id(kind)
        {
            report(format!("acyclic relation '{}' contains a cycle", rdef.name));
        }
    }

    // 5. `adj` reverse check (detect orphan `adj_out`, `adj_in`, `adj_by_kind`, `ref_in`, `type_list` entries)
    {
        let mut cur = ro.cursor(dbs.adj)?;
        let mut step = cur.first()?;
        while let Some((k, v)) = step {
            if mismatches.len() == max_mismatches {
                return Ok(mismatches);
            }
            match k.first().copied() {
                Some(TAG_ADJ_OUT) | Some(TAG_ADJ_IN) => {
                    if k.len() != 19 || v.len() != 16 {
                        push(&mut mismatches, format!("primary(adj): corrupt adj_out/in entry len {}", k.len()));
                    } else {
                        let node = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
                        let kind = RelKindId(u16::from_be_bytes(k[9..11].try_into().expect("2")));
                        let rk = RelKey::from_be_bytes(k[11..19].try_into().expect("8"));
                        let peer = EntityKey::from_be_bytes(v[0..8].try_into().expect("8"));
                        let wbits = u64::from_le_bytes(v[8..16].try_into().expect("8"));
                        match ro.get(dbs.relations, &rk.to_ne_bytes())? {
                            None => push(&mut mismatches, format!("primary(adj): orphan adj entry for {rk:?}")),
                            Some(raw) => match PackedEdge::decode(rk, &raw) {
                                Err(e) => {
                                    push(&mut mismatches, format!("primary(adj): corrupt rel {rk:?}: {}", e.message))
                                }
                                Ok(edge) => {
                                    let expected_pair =
                                        if k[0] == TAG_ADJ_OUT { (edge.src, edge.dst) } else { (edge.dst, edge.src) };
                                    if edge.kind != kind
                                        || expected_pair != (node, peer)
                                        || edge.weight.to_bits() != wbits
                                    {
                                        push(&mut mismatches, format!("primary(adj): adj entry mismatches rel {rk:?}"));
                                    }
                                }
                            },
                        }
                    }
                }
                Some(TAG_ADJ_BY_KIND) => {
                    if k.len() != 11 || !v.is_empty() {
                        push(
                            &mut mismatches,
                            format!("primary(adj): corrupt adj_by_kind key len {}, val len {}", k.len(), v.len()),
                        );
                    } else {
                        let kind = RelKindId(u16::from_be_bytes(k[1..3].try_into().expect("2")));
                        let rk = RelKey::from_be_bytes(k[3..11].try_into().expect("8"));
                        match ro.get(dbs.relations, &rk.to_ne_bytes())? {
                            None => push(&mut mismatches, format!("primary(adj): orphan adj_by_kind for {rk:?}")),
                            Some(raw) => match PackedEdge::decode(rk, &raw) {
                                Ok(edge) if edge.kind == kind => {}
                                _ => push(&mut mismatches, format!("primary(adj): adj_by_kind mismatch for {rk:?}")),
                            },
                        }
                    }
                }
                Some(TAG_REF_IN) => {
                    if k.len() != 19 || !v.is_empty() {
                        push(
                            &mut mismatches,
                            format!("primary(adj): corrupt ref_in key len {}, val len {}", k.len(), v.len()),
                        );
                    } else {
                        let target = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
                        let referrer = EntityKey::from_be_bytes(k[9..17].try_into().expect("8"));
                        let fid = FieldId(u16::from_be_bytes(k[17..19].try_into().expect("2")));
                        match read_packed_field(ro, dbs, referrer, fid) {
                            Ok(Some(Some(val))) => {
                                let mut refs = FxHashSet::default();
                                collect_entity_refs(&val, fid, &mut refs);
                                if !refs.contains(&(target, fid)) {
                                    push(
                                        &mut mismatches,
                                        format!("primary(adj): stale ref_in ({referrer:?}.{} -> {target:?})", fid.0),
                                    );
                                }
                            }
                            Ok(_) => push(
                                &mut mismatches,
                                format!("primary(adj): orphan ref_in ({referrer:?}.{} -> {target:?})", fid.0),
                            ),
                            Err(e) => push(
                                &mut mismatches,
                                format!("primary(adj): corrupt referrer row {referrer:?} for ref_in: {}", e.message),
                            ),
                        }
                    }
                }
                Some(tag @ (TAG_TYPE_LIVE | TAG_TYPE_TRASHED)) => {
                    let expects_trashed = tag == TAG_TYPE_TRASHED;
                    if k.len() != 11 || !v.is_empty() {
                        push(
                            &mut mismatches,
                            format!("primary(adj): corrupt type_list key len {}, val len {}", k.len(), v.len()),
                        );
                    } else {
                        let tid = TypeId(u16::from_be_bytes(k[1..3].try_into().expect("2")));
                        let ek = EntityKey::from_be_bytes(k[3..11].try_into().expect("8"));
                        match ro.get(dbs.entities, &ek.to_ne_bytes())? {
                            None => push(&mut mismatches, format!("primary(adj): orphan type_list entry {ek:?}")),
                            Some(raw) => match decode_row_header(&raw) {
                                Ok((hdr, _)) if hdr.type_id == tid && hdr.is_trashed() == expects_trashed => {}
                                Ok((hdr, _)) => push(
                                    &mut mismatches,
                                    format!(
                                        "primary(adj): type_list mismatch for {ek:?} (row type={:?} trashed={}, tag type={tid:?} trashed={expects_trashed})",
                                        hdr.type_id,
                                        hdr.is_trashed(),
                                    ),
                                ),
                                Err(e) => push(
                                    &mut mismatches,
                                    format!("primary(adj): corrupt row {ek:?} for type_list: {}", e.message),
                                ),
                            },
                        }
                    }
                }
                other => push(&mut mismatches, format!("primary(adj): unknown tag {other:?}")),
            }
            step = cur.next()?;
        }
    }

    // 6. `sequences` high-water marks must never regress below existing entity/relation keys.
    for (seq_key, label, max_key) in
        [(SEQ_ENTITY_KEY, "SEQ_ENTITY_KEY", max_entity_key), (SEQ_REL_KEY, "SEQ_REL_KEY", max_rel_key)]
    {
        match ro.get(dbs.sequences, seq_key)? {
            Some(bytes) => match <[u8; 8]>::try_from(bytes.as_ref()) {
                Ok(arr) => {
                    let hwm = u64::from_le_bytes(arr);
                    if hwm < max_key {
                        push(
                            &mut mismatches,
                            format!("primary(sequences): {label} ({hwm}) < max existing key ({max_key})"),
                        );
                    }
                }
                Err(_) => push(&mut mismatches, format!("primary(sequences): corrupt {label} len {}", bytes.len())),
            },
            None if max_key > 0 => {
                push(&mut mismatches, format!("primary(sequences): missing {label} while max key is {max_key}"));
            }
            None => {}
        }
    }

    violations.truncate(max_mismatches.saturating_sub(mismatches.len()));
    mismatches.extend(violations);
    Ok(mismatches)
}
