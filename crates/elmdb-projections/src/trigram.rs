//! Rarest-First Trigram projection (1 sub-DB per index, 1-byte table tags).
//!
//! Layout inside the index's tree:
//! - `0x01 || trigram_utf8 || 0x00 || block(u64 BE)` -> serialized `RoaringBitmap` of `u16` offsets
//!   where `block = entity_key.0 >> 16` and `offset = (entity_key.0 & 0xFFFF) as u32`
//! - `0x02 || trigram_utf8` -> `u32 LE` exact document frequency (`trig_df`, O(1) rarest-first planning!)
//! - `0x03 || EntityKey(8B BE)` -> sorted compact list of the entity's indexed trigrams
//! - `0x04 || EntityKey(8B BE)` -> empty; the entity has more than `MAX_TRIGRAMS_PER_DOC` trigrams, and only the first ones are indexed

use std::collections::BTreeSet;
use std::io::BufWriter;

use elmdb_engine::{EntityKey, FieldId, PackedRow, SystemDbs, TypeId, read_packed_row, scan_type_keys_in_range};
use elmdb_storage::{KvRead, SubDbHandle};
use elmdb_wire::{CanonicalValue, ElmdbError, ErrorCode, Result};
use roaring::RoaringBitmap;

use crate::state::{KvMut, StoredEntry};
use crate::text::{
    HitSorter, KvFileIter, REBUILD_IO_BUF_BYTES, REBUILD_SCAN_CHUNK, RebuildTermHit, finish_kv_file, io_err,
    write_kv_record,
};

pub const TAG_TRIGRAM: u8 = 0x01;
pub const TAG_TRIG_DF: u8 = 0x02;
pub const TAG_DOC_TRIGS: u8 = 0x03;
pub const TAG_OVERFLOW: u8 = 0x04;

/// Single-sourced sub-DB half-open byte range covering all Trigram index entries (`TAG_TRIGRAM..=TAG_OVERFLOW`).
pub const RANGE_ALL: (&[u8], &[u8]) = (&[TAG_TRIGRAM], &[TAG_OVERFLOW + 1]);

/// Maximum trigrams indexed per single entity to bound worst-case write amplification on huge blobs.
pub const MAX_TRIGRAMS_PER_DOC: usize = 16_384;

/// Context-free Unicode case folding for trigram indexing and case-insensitive substring/regex matching.
///
/// Uses per-char `char::to_lowercase()` and normalizes Greek final sigma (`ς` U+03C2 -> `σ` U+03C3)
/// so trigrams of any substring are always a subset of trigrams of any containing string,
/// preventing false negatives on contextual Unicode case folding (e.g. `ΑΟΣ` inside `ΑΟΣΑ`).
pub fn fold_case(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        for lc in c.to_lowercase() {
            out.push(if lc == 'ς' { 'σ' } else { lc });
        }
    }
    out
}

/// Extracts sorted, deduplicated lowercase 3-character Unicode trigrams from `text` using
/// context-free case folding (`fold_case`) so both `Contains` and `Regex` pushdown are sound.
pub fn extract_trigrams(text: &str) -> Vec<String> {
    extract_trigrams_with_overflow(text).0
}

fn extract_trigrams_with_overflow(text: &str) -> (Vec<String>, bool) {
    let lower = fold_case(text);
    let mut set = BTreeSet::new();
    let mut iter = lower.chars();
    let (Some(mut c0), Some(mut c1)) = (iter.next(), iter.next()) else {
        return (Vec::new(), false);
    };
    let mut overflowed = false;
    for c2 in iter {
        if c0 != '\0' && c1 != '\0' && c2 != '\0' {
            let mut s = String::with_capacity(c0.len_utf8() + c1.len_utf8() + c2.len_utf8());
            s.push(c0);
            s.push(c1);
            s.push(c2);
            if set.len() >= MAX_TRIGRAMS_PER_DOC && !set.contains(&s) {
                overflowed = true;
                break;
            }
            set.insert(s);
        }
        c0 = c1;
        c1 = c2;
    }
    (set.into_iter().collect(), overflowed)
}

fn extract_row_trigrams(row: &PackedRow, fields: &[FieldId]) -> (Vec<String>, bool) {
    let mut set = BTreeSet::new();
    let mut overflowed = false;
    for &fid in fields {
        let Some(val) = row.fields.get(&fid) else { continue };
        match val {
            CanonicalValue::String(s) => {
                let (trigs, ovf) = extract_trigrams_with_overflow(s);
                if ovf {
                    overflowed = true;
                }
                for t in trigs {
                    if set.len() >= MAX_TRIGRAMS_PER_DOC && !set.contains(&t) {
                        return (set.into_iter().collect(), true);
                    }
                    set.insert(t);
                }
            }
            CanonicalValue::Array(items) => {
                for item in items {
                    if let CanonicalValue::String(s) = item {
                        let (trigs, ovf) = extract_trigrams_with_overflow(s);
                        if ovf {
                            overflowed = true;
                        }
                        for t in trigs {
                            if set.len() >= MAX_TRIGRAMS_PER_DOC && !set.contains(&t) {
                                return (set.into_iter().collect(), true);
                            }
                            set.insert(t);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    (set.into_iter().collect(), overflowed)
}

fn overflow_key(key: EntityKey) -> [u8; 9] {
    let mut k = [0u8; 9];
    k[0] = TAG_OVERFLOW;
    k[1..9].copy_from_slice(&key.to_be_bytes());
    k
}

fn trigram_key(trig: &str, block: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + trig.len() + 1 + 8);
    k.push(TAG_TRIGRAM);
    k.extend_from_slice(trig.as_bytes());
    k.push(0x00);
    k.extend_from_slice(&block.to_be_bytes());
    k
}

fn df_key(trig: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + trig.len());
    k.push(TAG_TRIG_DF);
    k.extend_from_slice(trig.as_bytes());
    k
}

fn doc_trigs_key(key: EntityKey) -> [u8; 9] {
    let mut k = [0u8; 9];
    k[0] = TAG_DOC_TRIGS;
    k[1..9].copy_from_slice(&key.to_be_bytes());
    k
}

fn encode_doc_trigs(trigs: &[String]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + trigs.len() * 4);
    out.extend_from_slice(&(trigs.len() as u32).to_le_bytes());
    for t in trigs {
        out.push(t.len() as u8);
        out.extend_from_slice(t.as_bytes());
    }
    out
}

fn decode_doc_trigs(raw: &[u8]) -> Result<Vec<String>> {
    if raw.len() < 4 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated doc trigrams"));
    }
    let count = u32::from_le_bytes(raw[0..4].try_into().expect("4")) as usize;
    let mut pos = 4usize;
    let mut out = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        if pos >= raw.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated doc trigram length"));
        }
        let len = raw[pos] as usize;
        pos += 1;
        if pos + len > raw.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated doc trigram bytes"));
        }
        let s = std::str::from_utf8(&raw[pos..pos + len])
            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "non-utf8 doc trigram"))?
            .to_owned();
        pos += len;
        out.push(s);
    }
    Ok(out)
}

fn encode_bitmap(bm: &RoaringBitmap) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(bm.serialized_size());
    bm.serialize_into(&mut buf).map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;
    Ok(buf)
}

fn decode_bitmap(raw: &[u8]) -> Result<RoaringBitmap> {
    let bm = RoaringBitmap::deserialize_from(raw).map_err(|e| ElmdbError::new(ErrorCode::Corrupted, e.to_string()))?;
    if bm.max().is_some_and(|m| m > 0xFFFF) {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "trigram bitmap offset exceeds u16 block range"));
    }
    Ok(bm)
}

fn add_trigram<W: KvMut>(txn: &mut W, db: SubDbHandle, trig: &str, key: EntityKey) -> Result<()> {
    let block = key.0 >> 16;
    let offset = (key.0 & 0xFFFF) as u32;
    let tk = trigram_key(trig, block);
    let mut bm = match txn.get(db, &tk)? {
        Some(raw) => decode_bitmap(&raw)?,
        None => RoaringBitmap::new(),
    };
    if bm.insert(offset) {
        txn.put(db, &tk, &encode_bitmap(&bm)?)?;
        let dk = df_key(trig);
        let cur_df = match txn.get(db, &dk)? {
            Some(raw) if raw.len() == 4 => u32::from_le_bytes(raw.as_ref().try_into().expect("4")),
            Some(_) => return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt trig_df")),
            None => 0,
        };
        #[cfg(test)]
        let cur_df = cur_df + u32::from(crate::state::MISCOUNT_WRITES.get());
        txn.put(db, &dk, &cur_df.saturating_add(1).to_le_bytes())?;
    }
    Ok(())
}

fn remove_trigram<W: KvMut>(txn: &mut W, db: SubDbHandle, trig: &str, key: EntityKey) -> Result<()> {
    let block = key.0 >> 16;
    let offset = (key.0 & 0xFFFF) as u32;
    let tk = trigram_key(trig, block);
    let Some(raw) = txn.get(db, &tk)? else {
        return Ok(());
    };
    let mut bm = decode_bitmap(&raw)?;
    if bm.remove(offset) {
        if bm.is_empty() {
            txn.remove(db, &tk)?;
        } else {
            txn.put(db, &tk, &encode_bitmap(&bm)?)?;
        }
        let dk = df_key(trig);
        if let Some(raw_df) = txn.get(db, &dk)? {
            if raw_df.len() != 4 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt trig_df"));
            }
            let cur_df = u32::from_le_bytes(raw_df.as_ref().try_into().expect("4"));
            let next_df = cur_df.saturating_sub(1);
            if next_df == 0 {
                txn.remove(db, &dk)?;
            } else {
                txn.put(db, &dk, &next_df.to_le_bytes())?;
            }
        }
    }
    Ok(())
}

/// Applies an incremental live-row `(before, after)` delta to a Trigram index (diffing old vs new trigrams!).
pub fn apply_delta<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    fields: &[FieldId],
    key: EntityKey,
    _before: Option<&PackedRow>,
    after: Option<&PackedRow>,
) -> Result<()> {
    let dtk = doc_trigs_key(key);
    let ovk = overflow_key(key);
    let old_trigs = match txn.get(db, &dtk)?.map(std::borrow::Cow::into_owned) {
        Some(raw) => decode_doc_trigs(&raw)?,
        None => Vec::new(),
    };
    let old_overflowed = txn.get(db, &ovk)?.is_some();
    let (new_trigs, new_overflowed) = match after {
        Some(r) => extract_row_trigrams(r, fields),
        None => (Vec::new(), false),
    };
    if old_overflowed != new_overflowed {
        if new_overflowed {
            txn.put(db, &ovk, &[])?;
        } else {
            txn.remove(db, &ovk)?;
        }
    }
    if old_trigs == new_trigs {
        return Ok(());
    }

    // Two-pointer sorted diff so unchanged trigrams are untouched!
    let mut i = 0;
    let mut j = 0;
    while i < old_trigs.len() && j < new_trigs.len() {
        match old_trigs[i].cmp(&new_trigs[j]) {
            std::cmp::Ordering::Equal => {
                i += 1;
                j += 1;
            }
            std::cmp::Ordering::Less => {
                remove_trigram(txn, db, &old_trigs[i], key)?;
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                add_trigram(txn, db, &new_trigs[j], key)?;
                j += 1;
            }
        }
    }
    while i < old_trigs.len() {
        remove_trigram(txn, db, &old_trigs[i], key)?;
        i += 1;
    }
    while j < new_trigs.len() {
        add_trigram(txn, db, &new_trigs[j], key)?;
        j += 1;
    }

    if new_trigs.is_empty() {
        txn.remove(db, &dtk)?;
    } else {
        txn.put(db, &dtk, &encode_doc_trigs(&new_trigs))?;
    }
    Ok(())
}

/// All entries that an index over the live rows of `type_id` must hold, in key order. Computed from the rows as a
/// whole, not with [`apply_delta`], so that `check()` also finds mistakes that a single change makes. The memory it
/// takes is bounded, by way of temporary files.
pub(crate) fn sorted_entries<R: KvRead>(
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    fields: &[FieldId],
) -> Result<impl Iterator<Item = StoredEntry> + use<R>> {
    sorted_entries_from(HitSorter::new(), txn, dbs, type_id, fields)
}

fn sorted_entries_from<R: KvRead>(
    mut hits: HitSorter,
    txn: &R,
    dbs: &SystemDbs,
    type_id: TypeId,
    fields: &[FieldId],
) -> Result<impl Iterator<Item = StoredEntry> + use<R>> {
    let scratch =
        || tempfile::tempfile().map(|file| BufWriter::with_capacity(REBUILD_IO_BUF_BYTES, file)).map_err(io_err);
    let (mut bitmaps, mut counts, mut documents, mut overflows) = (scratch()?, scratch()?, scratch()?, scratch()?);

    let mut after = None;
    loop {
        let keys = scan_type_keys_in_range(txn, dbs, type_id, after, None, REBUILD_SCAN_CHUNK)?;
        let Some(&last) = keys.last() else { break };
        after = Some(last);
        for key in keys {
            let Some(row) = read_packed_row(txn, dbs, key)?.filter(|row| !row.header.is_trashed()) else { continue };
            let (trigrams, overflowed) = extract_row_trigrams(&row, fields);
            if overflowed {
                write_kv_record(&mut overflows, &overflow_key(key), &[])?;
            }
            if !trigrams.is_empty() {
                write_kv_record(&mut documents, &doc_trigs_key(key), &encode_doc_trigs(&trigrams))?;
            }
            for term in trigrams {
                hits.push(RebuildTermHit { term, key, wtf: 0, fpos: Vec::new() })?;
            }
        }
    }

    let mut current: Option<Posting> = None;
    let mut finish = |posting: Posting, next: Option<&str>, count: &mut u32| -> Result<()> {
        *count = count.saturating_add(posting.offsets.len() as u32);
        write_kv_record(
            &mut bitmaps,
            &trigram_key(&posting.trigram, posting.block),
            &encode_bitmap(&posting.offsets)?,
        )?;
        if next != Some(posting.trigram.as_str()) {
            write_kv_record(&mut counts, &df_key(&posting.trigram), &std::mem::take(count).to_le_bytes())?;
        }
        Ok(())
    };
    let mut count = 0u32;
    hits.consume_sorted(|hit| {
        let (block, offset) = (hit.key.0 >> 16, (hit.key.0 & 0xFFFF) as u32);
        if let Some(done) = current.take_if(|posting| posting.trigram != hit.term || posting.block != block) {
            finish(done, Some(&hit.term), &mut count)?;
        }
        let posting =
            current.get_or_insert_with(|| Posting { trigram: hit.term, block, offsets: RoaringBitmap::new() });
        posting.offsets.insert(offset);
        Ok(())
    })?;
    if let Some(last) = current {
        finish(last, None, &mut count)?;
    }

    let read = |file| finish_kv_file(file).map(|reader| KvFileIter { reader });
    Ok(read(bitmaps)?.chain(read(counts)?).chain(read(documents)?).chain(read(overflows)?))
}

/// The entities of one block that hold a trigram.
struct Posting {
    trigram: String,
    block: u64,
    offsets: RoaringBitmap,
}

// ---------------------------------------------------------------------------
// Rarest-First Trigram Intersection (consumed by `elmdb-query`)
// ---------------------------------------------------------------------------

/// O(1) document-frequency lookup for a trigram.
pub fn trigram_df<R: KvRead>(txn: &R, db: SubDbHandle, trig: &str) -> Result<u32> {
    Ok(txn
        .get_with(db, &df_key(trig), |raw| -> Result<u32> {
            let arr: [u8; 4] = raw.try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt trig_df"))?;
            Ok(u32::from_le_bytes(arr))
        })?
        .unwrap_or(0))
}

/// Scans all entities that exceeded `MAX_TRIGRAMS_PER_DOC` (`TAG_OVERFLOW`) so queries never suffer false negatives.
pub fn scan_overflow_keys<R: KvRead>(txn: &R, db: SubDbHandle) -> Result<Vec<EntityKey>> {
    scan_overflow_keys_budgeted(txn, db, &mut crate::ScanBudget::unbounded())
}

pub fn scan_overflow_keys_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<EntityKey>> {
    budget.check_cancel()?;
    let mut out = Vec::new();
    txn.scan_with(
        db,
        std::ops::Bound::Included(&[TAG_OVERFLOW][..]),
        std::ops::Bound::Excluded(&[TAG_OVERFLOW + 1][..]),
        false,
        |k, _| -> Result<std::ops::ControlFlow<()>> {
            if k.len() != 9 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated trigram overflow key"));
            }
            budget.charge(8)?;
            out.push(EntityKey::from_be_bytes(k[1..9].try_into().expect("8")));
            Ok(std::ops::ControlFlow::Continue(()))
        },
    )?;
    Ok(out)
}

/// Rarest-first intersection of required trigrams!
///
/// 1. Looks up `trig_df` for every required trigram in O(1); if any has `df == 0`, returns only `TAG_OVERFLOW` keys!
/// 2. Sorts required trigrams ascending by `df`.
/// 3. Loads blocks of the rarest trigram and intersects with remaining trigrams block-by-block, exiting early
///    as soon as the surviving candidate set becomes empty, then unions `TAG_OVERFLOW` keys for zero false negatives.
pub fn intersect_trigrams<R: KvRead>(txn: &R, db: SubDbHandle, required: &[String]) -> Result<Vec<EntityKey>> {
    intersect_trigrams_budgeted(txn, db, required, &mut crate::ScanBudget::unbounded())
}

pub fn intersect_trigrams_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    required: &[String],
    budget: &mut crate::ScanBudget<'_>,
) -> Result<Vec<EntityKey>> {
    if required.is_empty() {
        return Ok(Vec::new());
    }
    budget.check_cancel()?;
    let mut ranked: Vec<(&str, u32)> = Vec::with_capacity(required.len());
    for t in required {
        let df = trigram_df(txn, db, t)?;
        if df == 0 {
            return scan_overflow_keys_budgeted(txn, db, budget);
        }
        ranked.push((t.as_str(), df));
    }
    let overflow = scan_overflow_keys_budgeted(txn, db, budget)?;
    ranked.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(b.0)));
    ranked.dedup_by_key(|(t, _)| *t);

    // Scan blocks of the rarest trigram via zero-copy `scan_with`.
    let rarest = ranked[0].0;
    let mut prefix = Vec::with_capacity(2 + rarest.len());
    prefix.push(TAG_TRIGRAM);
    prefix.extend_from_slice(rarest.as_bytes());
    prefix.push(0x00);
    let mut max_key = Vec::with_capacity(prefix.len() + 8);
    max_key.extend_from_slice(&prefix);
    max_key.extend_from_slice(&u64::MAX.to_be_bytes());

    let mut blocks: Vec<(u64, RoaringBitmap)> = Vec::new();
    txn.scan_with(
        db,
        std::ops::Bound::Included(prefix.as_slice()),
        std::ops::Bound::Included(max_key.as_slice()),
        false,
        |k, v| -> Result<std::ops::ControlFlow<()>> {
            if k.len() != prefix.len() + 8 || !k.starts_with(&prefix) {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated trigram block key"));
            }
            let block = u64::from_be_bytes(k[prefix.len()..prefix.len() + 8].try_into().expect("8"));
            if block >= (1u64 << 48) {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "trigram block exceeds 48-bit key space"));
            }
            budget.charge(v.len().saturating_add(32))?;
            blocks.push((block, decode_bitmap(v)?));
            Ok(std::ops::ControlFlow::Continue(()))
        },
    )?;

    // Intersect remaining trigrams in ascending `df` order using sorted `get_many_with`!
    for &(trig, _) in &ranked[1..] {
        if blocks.is_empty() {
            break;
        }
        budget.check_cancel()?;
        let tkeys: Vec<Vec<u8>> = blocks.iter().map(|&(block, _)| trigram_key(trig, block)).collect();
        let mut next_blocks = Vec::with_capacity(blocks.len());
        let mut old_iter = blocks.into_iter();
        txn.get_many_with(db, &tkeys, |_idx, opt_raw| -> Result<()> {
            let (block, mut bm) = old_iter.next().expect("1-to-1 with tkeys");
            if let Some(raw) = opt_raw {
                let other = decode_bitmap(raw)?;
                bm &= other;
                if !bm.is_empty() {
                    next_blocks.push((block, bm));
                }
            }
            Ok(())
        })?;
        blocks = next_blocks;
    }

    let mut out = Vec::new();
    for (block, bm) in blocks {
        budget.charge((bm.len() as usize).saturating_mul(8))?;
        let base = block << 16;
        for off in bm.iter() {
            // mutant-skip: replace \| with \^ in intersect_trigrams_budgeted
            // `base = block << 16` occupies bits `16..=63` and `off` (`u16`) occupies bits `0..=15`; `|` and `^` are identical.
            out.push(EntityKey(base | (off as u64)));
        }
    }
    if !overflow.is_empty() {
        out.extend(overflow);
        out.sort_unstable();
        out.dedup();
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use elmdb_engine::{Engine, RawSchema};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvCursor};
    use elmdb_wire::{EntityTarget, WireOp};

    /// `check()` compares an index with these entries, so they are those that writes make, however little memory it has.
    #[test]
    fn sorted_entries_are_those_that_writes_make_with_any_memory() {
        let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1000)).unwrap();
        let schema: RawSchema =
            serde_json::from_value(serde_json::json!({"types": {"Doc": {"fields": {"body": {"type": "string"}}}}}))
                .unwrap();
        engine.set_schema(&schema).unwrap();
        let create = |id: String, body: String| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(id),
            fields: vec![("body".into(), CanonicalValue::String(body))],
        };
        let ops: Vec<WireOp> =
            (0..60).map(|i| create(format!("a{i}"), format!("Shared word{} straße", i % 7))).collect();
        engine.execute_batch(&ops).unwrap();
        // The rest are of another block of the bitmaps.
        engine.restore_staged_entity_batches((1 << 16) - 20, |apply| apply(&[])).unwrap();
        let mut ops: Vec<WireOp> = (0..60).map(|i| create(format!("b{i}"), format!("shared word{}", i % 5))).collect();
        ops.push(create("short".into(), "ab".into()));
        ops.push(create(
            "long".into(),
            (0..MAX_TRIGRAMS_PER_DOC as u32 + 9).filter_map(|i| char::from_u32(0x4E00 + i)).collect(),
        ));
        ops.push(WireOp::Trash { target: EntityTarget::ExternalId("a3".into()) });
        engine.execute_batch(&ops).unwrap();

        let compiled = engine.schema();
        let doc = compiled.type_by_name("Doc").unwrap();
        let fields = [doc.field_by_name("body").unwrap().id];
        engine
            .run_maintenance_write(|txn, _, dbs| {
                let db = txn.open_subdb("written", DbFlags::DEFAULT)?;
                for key in elmdb_engine::scan_type_keys(txn, dbs, doc.id)? {
                    let row = read_packed_row(txn, dbs, key)?.unwrap();
                    if !row.header.is_trashed() {
                        apply_delta(txn, db, &fields, key, None, Some(&row))?;
                    }
                }
                let mut written = Vec::new();
                {
                    let mut cursor = txn.cursor(db)?;
                    let mut entry = cursor.first()?;
                    while let Some((key, value)) = entry {
                        written.push((key.into_owned(), value.into_owned()));
                        entry = cursor.next()?;
                    }
                }
                let of_tag = |tag| written.iter().filter(|(key, _)| key[0] == tag).count();
                assert_eq!(of_tag(TAG_OVERFLOW), 1);
                assert!(of_tag(TAG_TRIGRAM) > of_tag(TAG_TRIG_DF), "some trigrams are in both blocks");
                for hits in [HitSorter::new(), HitSorter::with_limits(50_000, 2), HitSorter::with_limits(200_000, 3)] {
                    let entries = sorted_entries_from(hits, txn, dbs, doc.id, &fields)?;
                    let entries: Vec<_> = entries.collect::<std::result::Result<_, _>>()?;
                    assert!(entries == written, "{} entries, {} written", entries.len(), written.len());
                }
                Ok(())
            })
            .unwrap();
    }
}
