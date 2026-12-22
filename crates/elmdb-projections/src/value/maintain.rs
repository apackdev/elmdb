use super::*;

pub(super) fn insert_posting<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    payload: &[u8],
    key: EntityKey,
    val_bytes: &[u8],
    check_main_unique: bool,
    index_name: &str,
) -> Result<()> {
    if check_main_unique {
        let prefix = main_key_prefix(payload);
        let expected_len = prefix.len() + 8;
        let conflict = {
            let mut cur = txn.cursor(db)?;
            let mut step = cur.seek_ge(&prefix)?;
            let mut found_other = false;
            while let Some((k, _)) = step {
                if !k.starts_with(&prefix) {
                    break;
                }
                if k.len() == expected_len {
                    let existing_ek = EntityKey::from_be_bytes(k[prefix.len()..].try_into().expect("8"));
                    if existing_ek != key {
                        found_other = true;
                        break;
                    }
                }
                step = cur.next()?;
            }
            found_other
        };
        if conflict {
            return Err(ElmdbError::new(ErrorCode::UniqueViolation, format!("unique index '{index_name}' violation")));
        }
    }
    let ek_key = main_entity_key(payload, key);
    txn.put(db, &ek_key, val_bytes)?;
    Ok(())
}

pub(super) fn remove_posting<W: KvMut>(txn: &mut W, db: SubDbHandle, payload: &[u8], key: EntityKey) -> Result<()> {
    txn.remove(db, &main_entity_key(payload, key))?;
    Ok(())
}

/// Borrowed specification for a Value/Unique (optionally covering) index delta application.
#[derive(Debug, Clone, Copy)]
pub struct ValueIndexSpec<'a> {
    pub db: SubDbHandle,
    pub index_name: &'a str,
    pub fields: &'a [FieldId],
    pub unique: bool,
    pub store_ext_id: bool,
    pub include: &'a [FieldId],
    pub preview_field: Option<(FieldId, u16)>,
}

pub(super) fn encode_main_value(spec: ValueIndexSpec<'_>, row: &PackedRow) -> Vec<u8> {
    if !spec.include.is_empty() {
        encode_covering_value(row, spec.include, spec.preview_field)
    } else if spec.store_ext_id {
        row.header.ext_id.as_bytes().to_vec()
    } else {
        Vec::new()
    }
}

/// Removes `before`'s entry from a Value/Unique index (Pass 1 of atomic batch update).
pub fn remove_row<W: KvMut>(
    txn: &mut W,
    spec: ValueIndexSpec<'_>,
    key: EntityKey,
    before: Option<&PackedRow>,
) -> Result<()> {
    let Some(row) = before else {
        return Ok(());
    };
    let old = encode_row_values(row, spec.fields);
    remove_posting(txn, spec.db, &old.payload, key)?;
    if spec.unique && !old.has_null && old.is_cut {
        remove_unique_hash(txn, spec.db, spec.fields, key, row)?;
    }
    Ok(())
}

/// Inserts `after`'s entry into a Value/Unique index (Pass 2 of atomic batch update, enforcing uniqueness).
pub fn insert_row<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    spec: ValueIndexSpec<'_>,
    key: EntityKey,
    after: Option<&PackedRow>,
) -> Result<()> {
    let Some(row) = after else {
        return Ok(());
    };
    let new = encode_row_values(row, spec.fields);
    let check_main_unique = spec.unique && !new.has_null && !new.is_cut;
    let needs_unique_hash = spec.unique && !new.has_null && new.is_cut;
    if needs_unique_hash {
        check_and_insert_unique_hash(txn, dbs, spec.db, spec.index_name, spec.fields, key, row)?;
    }
    let val_bytes = encode_main_value(spec, row);
    insert_posting(txn, spec.db, &new.payload, key, &val_bytes, check_main_unique, spec.index_name)
}

/// Applies an incremental `(before, after)` live-row delta to a Value/Unique (optionally covering) index.
pub fn apply_delta<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    spec: ValueIndexSpec<'_>,
    key: EntityKey,
    before: Option<&PackedRow>,
    after: Option<&PackedRow>,
) -> Result<()> {
    let old_enc = before.map(|r| encode_row_values(r, spec.fields));
    let new_enc = after.map(|r| encode_row_values(r, spec.fields));
    let can_update_in_place = match (&old_enc, &new_enc) {
        (None, None) => true,
        (Some(o), Some(n)) => o == n && !n.is_cut,
        _ => false,
    };
    if can_update_in_place {
        if let (Some(n), Some(b), Some(a)) = (&new_enc, before, after) {
            if !spec.include.is_empty() {
                let old_val = encode_covering_value(b, spec.include, spec.preview_field);
                let new_val = encode_covering_value(a, spec.include, spec.preview_field);
                if old_val != new_val {
                    txn.put(spec.db, &main_entity_key(&n.payload, key), &new_val)?;
                }
            } else if spec.store_ext_id && b.header.ext_id != a.header.ext_id {
                txn.put(spec.db, &main_entity_key(&n.payload, key), a.header.ext_id.as_bytes())?;
            }
        }
        return Ok(());
    }
    remove_row(txn, spec, key, before)?;
    insert_row(txn, dbs, spec, key, after)?;
    Ok(())
}

pub(super) fn unique_hash_key(hash: &[u8; 32], key: EntityKey) -> [u8; 41] {
    let mut k = [0u8; 41];
    k[0] = TAG_UNIQUE_HASH;
    k[1..33].copy_from_slice(hash);
    k[33..41].copy_from_slice(&key.to_be_bytes());
    k
}

pub(super) fn hash_canonical_value_for_unique(hasher: &mut Sha256, val: &CanonicalValue) {
    match val {
        CanonicalValue::Null => hasher.update([0x00]),
        CanonicalValue::Bool(b) => hasher.update([0x01, u8::from(*b)]),
        CanonicalValue::Int(_) | CanonicalValue::Float(_) => {
            if let Some(nk) = encode_numeric_index_key(val) {
                hasher.update([0x02]);
                hasher.update(nk);
            } else {
                hasher.update([0x03]);
            }
        }
        CanonicalValue::Timestamp { ms, ns } => {
            hasher.update([0x04]);
            hasher.update(ms.to_le_bytes());
            hasher.update(ns.to_le_bytes());
        }
        CanonicalValue::EntityRef(k) => {
            hasher.update([0x05]);
            hasher.update(k.to_le_bytes());
        }
        CanonicalValue::DanglingRef(s) => {
            hasher.update([0x06]);
            hasher.update((s.len() as u64).to_le_bytes());
            hasher.update(s.as_bytes());
        }
        CanonicalValue::String(s) => {
            hasher.update([0x07]);
            hasher.update((s.len() as u64).to_le_bytes());
            hasher.update(s.as_bytes());
        }
        CanonicalValue::Bytes(b) => {
            hasher.update([0x08]);
            hasher.update((b.len() as u64).to_le_bytes());
            hasher.update(b);
        }
        CanonicalValue::Array(items) => {
            hasher.update([0x09]);
            hasher.update((items.len() as u64).to_le_bytes());
            for item in items {
                hash_canonical_value_for_unique(hasher, item);
            }
        }
        CanonicalValue::Object(entries) => {
            hasher.update([0x0A]);
            hasher.update((entries.len() as u64).to_le_bytes());
            for (k, v) in entries {
                hasher.update((k.len() as u64).to_le_bytes());
                hasher.update(k.as_bytes());
                hash_canonical_value_for_unique(hasher, v);
            }
        }
    }
}

pub(super) fn hash_row_unique_tuple(row: &PackedRow, fields: &[FieldId]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for fid in fields {
        let val = row.fields.get(fid).unwrap_or(&CanonicalValue::Null);
        hash_canonical_value_for_unique(&mut hasher, val);
    }
    hasher.finalize().into()
}

pub(super) fn rows_equal_on_fields(a: &PackedRow, b: &PackedRow, fields: &[FieldId]) -> bool {
    fields.iter().all(|fid| {
        a.fields.get(fid).unwrap_or(&CanonicalValue::Null) == b.fields.get(fid).unwrap_or(&CanonicalValue::Null)
    })
}

pub(super) fn remove_unique_hash<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    fields: &[FieldId],
    key: EntityKey,
    row: &PackedRow,
) -> Result<()> {
    let h = hash_row_unique_tuple(row, fields);
    txn.remove(db, &unique_hash_key(&h, key))?;
    Ok(())
}

/// O(1)-amortized uniqueness check & index insertion for non-null `cut` (`> 240 B`) tuples,
/// backed by exact primary-row equality verification so hash collisions never cause false conflicts.
pub(super) fn check_and_insert_unique_hash<W: KvMut>(
    txn: &mut W,
    dbs: &SystemDbs,
    db: SubDbHandle,
    index_name: &str,
    fields: &[FieldId],
    key: EntityKey,
    row: &PackedRow,
) -> Result<()> {
    let h = hash_row_unique_tuple(row, fields);
    let mut prefix = [0u8; 33];
    prefix[0] = TAG_UNIQUE_HASH;
    prefix[1..33].copy_from_slice(&h);
    let mut candidates = Vec::new();
    {
        let mut cur = txn.cursor(db)?;
        let mut entry = cur.seek_ge(&prefix)?;
        while let Some((k, _)) = entry {
            if k.len() != 41 || !k.starts_with(&prefix) {
                break;
            }
            let other = EntityKey::from_be_bytes(k[33..41].try_into().expect("8"));
            if other != key {
                candidates.push(other);
            }
            entry = cur.next()?;
        }
    }
    for other in candidates {
        if let Some(other_row) = read_packed_row(txn, dbs, other)?
            && rows_equal_on_fields(row, &other_row, fields)
        {
            return Err(ElmdbError::new(ErrorCode::UniqueViolation, format!("unique index '{index_name}' violation")));
        }
    }
    txn.put(db, &unique_hash_key(&h, key), &[])?;
    Ok(())
}

/// O(1)-RAM streaming uniqueness verifier for a unique `Value` index sub-DB.
///
/// Scans `TAG_MAIN` for adjacent identical non-null, non-cut payload prefixes and `TAG_UNIQUE_HASH`
/// for hash groups containing colliding primary rows, reporting violations as `IndexMismatch`.
pub fn check_unique_duplicates<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    db: SubDbHandle,
    fields: &[FieldId],
    index_id: elmdb_engine::IndexId,
    index_name: &str,
    max_mismatches: usize,
) -> Result<Vec<crate::IndexMismatch>> {
    let mut mismatches = Vec::new();
    if max_mismatches == 0 {
        return Ok(mismatches);
    }

    // 1. Scan `TAG_MAIN` for adjacent identical non-null, non-cut payload prefixes.
    {
        let mut cur = txn.cursor(db)?;
        let mut prev_prefix: Option<Vec<u8>> = None;
        let mut step = cur.seek_ge(&[TAG_MAIN])?;
        while let Some((k, _)) = step {
            if k.first() != Some(&TAG_MAIN) {
                break;
            }
            if mismatches.len() == max_mismatches {
                break;
            }
            if k.len() >= 10 {
                let payload = &k[1..k.len() - 8];
                if !payload_has_null_or_cut(payload)? {
                    let prefix = &k[..k.len() - 8];
                    if prev_prefix.as_deref() == Some(prefix) {
                        mismatches.push(crate::IndexMismatch {
                            index_id,
                            index_name: index_name.to_owned(),
                            detail: "duplicate unique key in TAG_MAIN".into(),
                        });
                    } else {
                        prev_prefix = Some(prefix.to_vec());
                    }
                }
            }
            step = cur.next()?;
        }
    }

    // 2. Scan `TAG_UNIQUE_HASH` (`TAG_UNIQUE_HASH || sha256(32B) || ek(8B)`) grouping by 32-byte hash.
    if mismatches.len() != max_mismatches {
        let mut cur = txn.cursor(db)?;
        let mut cur_hash: Option<[u8; 32]> = None;
        let mut group: Vec<EntityKey> = Vec::new();
        let flush_group = |group: &mut Vec<EntityKey>, mismatches: &mut Vec<crate::IndexMismatch>| -> Result<()> {
            if group.len() < 2 {
                group.clear();
                return Ok(());
            }
            let mut rows = Vec::with_capacity(group.len());
            for &ek in group.iter() {
                if let Some(r) = read_packed_row(txn, dbs, ek)? {
                    rows.push((ek, r));
                }
            }
            'outer: for i in 0..rows.len() {
                for j in (i + 1)..rows.len() {
                    if rows_equal_on_fields(&rows[i].1, &rows[j].1, fields) {
                        mismatches.push(crate::IndexMismatch {
                            index_id,
                            index_name: index_name.to_owned(),
                            detail: format!(
                                "duplicate unique value in TAG_UNIQUE_HASH ({:?} vs {:?})",
                                rows[i].0, rows[j].0
                            ),
                        });
                        if mismatches.len() == max_mismatches {
                            break 'outer;
                        }
                    }
                }
            }
            group.clear();
            Ok(())
        };

        let mut step = cur.seek_ge(&[TAG_UNIQUE_HASH])?;
        while let Some((k, _)) = step {
            if k.first() != Some(&TAG_UNIQUE_HASH) {
                break;
            }
            if mismatches.len() == max_mismatches {
                break;
            }
            if k.len() == 41 {
                let hash: [u8; 32] = k[1..33].try_into().expect("32");
                let ek = EntityKey::from_be_bytes(k[33..41].try_into().expect("8"));
                if cur_hash != Some(hash) {
                    flush_group(&mut group, &mut mismatches)?;
                    cur_hash = Some(hash);
                }
                group.push(ek);
            }
            step = cur.next()?;
        }
        flush_group(&mut group, &mut mismatches)?;
    }

    Ok(mismatches)
}
