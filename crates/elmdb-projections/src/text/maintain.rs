use super::*;

pub(super) fn build_doc_from_row(row: &PackedRow, fields: &[(FieldId, u16)]) -> Result<Option<StoredDoc>> {
    if fields.len() > 256 {
        return Err(ElmdbError::new(ErrorCode::InvalidSchema, "text index supports at most 256 fields"));
    }
    let mut field_lens = vec![0u64; fields.len()];
    let mut weighted_doc_len = 0u64;
    // term -> (weighted_tf, BTreeMap<field_idx, spans>)
    let mut by_term: BTreeMap<String, (u32, BTreeMap<u8, Vec<WordSpan>>)> = BTreeMap::new();

    for (fi, &(fid, weight)) in fields.iter().enumerate() {
        let Some(val) = row.fields.get(&fid) else { continue };
        let w = weight.max(1) as u64;
        let mut texts: Vec<&str> = Vec::new();
        match val {
            CanonicalValue::String(s) => texts.push(s.as_str()),
            CanonicalValue::Array(items) => {
                for item in items {
                    if let CanonicalValue::String(s) = item {
                        texts.push(s.as_str());
                    }
                }
            }
            _ => continue,
        }
        let mut base_pos = 0u32;
        let mut word_count = 0u64;
        for text in texts {
            let tokens = analyze_text(text);
            let mut max_pos = 0u32;
            let mut had_token = false;
            for tok in tokens {
                had_token = true;
                max_pos = max_pos.max(tok.position);
                let span = WordSpan { start: base_pos.saturating_add(tok.position), width: tok.width };
                let entry = by_term.entry(tok.term).or_insert_with(|| (0, BTreeMap::new()));
                entry.0 = entry.0.saturating_add(w as u32);
                entry.1.entry(fi as u8).or_default().push(span);
            }
            if had_token {
                let words_here = (max_pos as u64) + 1;
                word_count += words_here;
                base_pos = base_pos.saturating_add(max_pos + 1 + ELEMENT_GAP);
            }
        }
        field_lens[fi] = word_count;
        weighted_doc_len = weighted_doc_len.saturating_add(word_count.saturating_mul(w));
    }

    if by_term.is_empty() {
        return Ok(None);
    }

    let terms = by_term.into_iter().map(|(term, (wtf, fmap))| (term, wtf, fmap.into_iter().collect())).collect();
    Ok(Some(StoredDoc { weighted_doc_len: weighted_doc_len.max(1), field_lens, terms }))
}

pub(super) fn recompute_dict_bounds_from_blocks<R: KvRead>(txn: &R, db: SubDbHandle, term: &str) -> Result<(u32, u64)> {
    let mut prefix = Vec::with_capacity(2 + term.len());
    prefix.push(TAG_BLOCK);
    prefix.extend_from_slice(term.as_bytes());
    prefix.push(0x00);
    let mut cur = txn.cursor(db)?;
    let mut max_tf = 0u32;
    let mut min_len = u64::MAX;
    let mut step = cur.seek_ge(&prefix)?;
    while let Some((k, v)) = step {
        if k.len() != prefix.len() + 8 || !k.starts_with(&prefix) {
            break;
        }
        let (btf, blen, _, _) = PostingBlock::decode_header(&v)?;
        max_tf = max_tf.max(btf);
        min_len = min_len.min(blen);
        step = cur.next()?;
    }
    Ok((max_tf, min_len))
}

pub(super) fn remove_term_posting<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    bucket: u64,
    term: &str,
    posting: Posting,
) -> Result<()> {
    let offset = posting.offset;
    let bk = block_key(term, bucket);
    if let Some(raw) = txn.get(db, &bk)?.map(std::borrow::Cow::into_owned) {
        let mut blk = PostingBlock::decode(&raw)?;
        if let Ok(idx) = blk.postings.binary_search_by_key(&offset, |p| p.offset) {
            blk.postings.remove(idx);
            if blk.postings.is_empty() {
                txn.del(db, &bk)?;
            } else {
                blk.recompute_bounds();
                txn.put(db, &bk, &blk.encode())?;
            }
        }
    }
    let pk = pos_key(term, bucket);
    if let Some(raw) = txn.get(db, &pk)?.map(std::borrow::Cow::into_owned) {
        let mut pblk = PosBlock::decode(&raw)?;
        if let Ok(idx) = pblk.entries.binary_search_by_key(&offset, |&(o, _)| o) {
            pblk.entries.remove(idx);
            if pblk.entries.is_empty() {
                txn.del(db, &pk)?;
            } else {
                txn.put(db, &pk, &pblk.encode())?;
            }
        }
    }
    let dk = dict_key(term);
    if let Some(raw) = txn.get(db, &dk)?.map(std::borrow::Cow::into_owned) {
        let mut entry = TermDictEntry::decode(&raw)?;
        entry.doc_freq = entry.doc_freq.saturating_sub(1);
        if entry.doc_freq == 0 {
            txn.del(db, &dk)?;
        } else {
            if posting.weighted_tf >= entry.max_weighted_tf || posting.weighted_doc_len <= entry.min_weighted_doc_len {
                let (mtf, mlen) = recompute_dict_bounds_from_blocks(txn, db, term)?;
                entry.max_weighted_tf = mtf;
                entry.min_weighted_doc_len = mlen;
            }
            txn.put(db, &dk, &entry.encode())?;
        }
    }
    Ok(())
}

pub(super) fn insert_term_posting<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    bucket: u64,
    term: &str,
    posting: Posting,
    fpos: &TermFieldPositions,
) -> Result<()> {
    let offset = posting.offset;
    let bk = block_key(term, bucket);
    let mut blk = match txn.get(db, &bk)?.map(std::borrow::Cow::into_owned) {
        Some(raw) => PostingBlock::decode(&raw)?,
        None => PostingBlock { max_weighted_tf: 0, min_weighted_doc_len: u64::MAX, postings: Vec::new() },
    };
    match blk.postings.binary_search_by_key(&offset, |p| p.offset) {
        Ok(idx) => blk.postings[idx] = posting,
        Err(idx) => blk.postings.insert(idx, posting),
    }
    blk.recompute_bounds();
    txn.put(db, &bk, &blk.encode())?;

    let pk = pos_key(term, bucket);
    let mut pblk = match txn.get(db, &pk)?.map(std::borrow::Cow::into_owned) {
        Some(raw) => PosBlock::decode(&raw)?,
        None => PosBlock { entries: Vec::new() },
    };
    match pblk.entries.binary_search_by_key(&offset, |&(o, _)| o) {
        Ok(idx) => pblk.entries[idx].1 = fpos.clone(),
        Err(idx) => pblk.entries.insert(idx, (offset, fpos.clone())),
    }
    txn.put(db, &pk, &pblk.encode())?;

    let dk = dict_key(term);
    let mut entry = match txn.get(db, &dk)?.map(std::borrow::Cow::into_owned) {
        Some(raw) => TermDictEntry::decode(&raw)?,
        None => TermDictEntry { doc_freq: 0, max_weighted_tf: 0, min_weighted_doc_len: u64::MAX },
    };
    entry.doc_freq = entry.doc_freq.saturating_add(1);
    entry.max_weighted_tf = entry.max_weighted_tf.max(posting.weighted_tf);
    entry.min_weighted_doc_len = entry.min_weighted_doc_len.min(posting.weighted_doc_len);
    txn.put(db, &dk, &entry.encode())?;
    Ok(())
}

pub(super) fn remove_stored_doc<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    key: EntityKey,
    old_doc: &StoredDoc,
    stats: &mut TextStats,
) -> Result<()> {
    let bucket = key.0 >> BLOCK_SHIFT;
    let offset = (key.0 & ((1u64 << BLOCK_SHIFT) - 1)) as u8;

    stats.doc_count = stats.doc_count.saturating_sub(1);
    stats.total_weighted_len = stats.total_weighted_len.saturating_sub(old_doc.weighted_doc_len);
    for (s, &fl) in stats.field_len_totals.iter_mut().zip(old_doc.field_lens.iter()) {
        *s = s.saturating_sub(fl);
    }

    // Remove length entry.
    let lk = length_key(bucket);
    if let Some(raw) = txn.get(db, &lk)?.map(std::borrow::Cow::into_owned) {
        let mut entries = decode_length_block(&raw)?;
        if let Ok(idx) = entries.binary_search_by_key(&offset, |&(o, _)| o) {
            entries.remove(idx);
            if entries.is_empty() {
                txn.del(db, &lk)?;
            } else {
                txn.put(db, &lk, &encode_length_block(&entries))?;
            }
        }
    }

    // Remove postings, positional skip entries & update dict.
    for (term, old_wtf, _) in &old_doc.terms {
        let posting = Posting { offset, weighted_tf: *old_wtf, weighted_doc_len: old_doc.weighted_doc_len };
        remove_term_posting(txn, db, bucket, term, posting)?;
    }

    txn.del(db, &doc_key(key))?;
    Ok(())
}

pub(super) fn insert_stored_doc<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    key: EntityKey,
    doc: &StoredDoc,
    stats: &mut TextStats,
) -> Result<()> {
    let bucket = key.0 >> BLOCK_SHIFT;
    let offset = (key.0 & ((1u64 << BLOCK_SHIFT) - 1)) as u8;

    stats.doc_count = stats.doc_count.saturating_add(1);
    stats.total_weighted_len = stats.total_weighted_len.saturating_add(doc.weighted_doc_len);
    for (s, &fl) in stats.field_len_totals.iter_mut().zip(doc.field_lens.iter()) {
        *s = s.saturating_add(fl);
    }

    // Insert length entry.
    let lk = length_key(bucket);
    let mut entries = match txn.get(db, &lk)?.map(std::borrow::Cow::into_owned) {
        Some(raw) => decode_length_block(&raw)?,
        None => Vec::new(),
    };
    match entries.binary_search_by_key(&offset, |&(o, _)| o) {
        Ok(idx) => entries[idx].1 = doc.weighted_doc_len,
        Err(idx) => entries.insert(idx, (offset, doc.weighted_doc_len)),
    }
    txn.put(db, &lk, &encode_length_block(&entries))?;

    // Insert postings, positional skip entries & update dict.
    for (term, wtf, fpos) in &doc.terms {
        let posting = Posting { offset, weighted_tf: *wtf, weighted_doc_len: doc.weighted_doc_len };
        insert_term_posting(txn, db, bucket, term, posting, fpos)?;
    }

    txn.put(db, &doc_key(key), &doc.encode()?)?;
    Ok(())
}

/// Applies an in-place two-pointer diff between two sorted `StoredDoc`s for the same `key`.
///
/// Unchanged terms (`old_wtf == new_wtf`, same `weighted_doc_len`, and identical `fpos`) perform
/// zero KV reads and zero KV writes. Kept terms whose posting changed never trigger a full
/// `recompute_dict_bounds_from_blocks` scan unless their `weighted_tf` actually fell from
/// `>= max_weighted_tf` or their `weighted_doc_len` rose from `<= min_weighted_doc_len`.
pub(super) fn update_stored_doc_diff<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    key: EntityKey,
    old_doc: &StoredDoc,
    new_doc: &StoredDoc,
    stats: &mut TextStats,
) -> Result<()> {
    let bucket = key.0 >> BLOCK_SHIFT;
    let offset = (key.0 & ((1u64 << BLOCK_SHIFT) - 1)) as u8;

    stats.total_weighted_len =
        stats.total_weighted_len.saturating_sub(old_doc.weighted_doc_len).saturating_add(new_doc.weighted_doc_len);
    for (s, &fl) in stats.field_len_totals.iter_mut().zip(old_doc.field_lens.iter()) {
        *s = s.saturating_sub(fl);
    }
    for (s, &fl) in stats.field_len_totals.iter_mut().zip(new_doc.field_lens.iter()) {
        *s = s.saturating_add(fl);
    }

    let doc_len_changed = old_doc.weighted_doc_len != new_doc.weighted_doc_len;
    if doc_len_changed {
        let lk = length_key(bucket);
        let mut entries = match txn.get(db, &lk)?.map(std::borrow::Cow::into_owned) {
            Some(raw) => decode_length_block(&raw)?,
            None => Vec::new(),
        };
        match entries.binary_search_by_key(&offset, |&(o, _)| o) {
            Ok(idx) => entries[idx].1 = new_doc.weighted_doc_len,
            Err(idx) => entries.insert(idx, (offset, new_doc.weighted_doc_len)),
        }
        txn.put(db, &lk, &encode_length_block(&entries))?;
    }

    let mut i = 0usize;
    let mut j = 0usize;
    loop {
        let cmp = match (old_doc.terms.get(i), new_doc.terms.get(j)) {
            (Some((ot, _, _)), Some((nt, _, _))) => ot.cmp(nt),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => break,
        };
        match cmp {
            Ordering::Less => {
                let (term, old_wtf, _) = &old_doc.terms[i];
                let posting = Posting { offset, weighted_tf: *old_wtf, weighted_doc_len: old_doc.weighted_doc_len };
                remove_term_posting(txn, db, bucket, term, posting)?;
                i += 1;
            }
            Ordering::Greater => {
                let (term, new_wtf, new_fpos) = &new_doc.terms[j];
                let posting = Posting { offset, weighted_tf: *new_wtf, weighted_doc_len: new_doc.weighted_doc_len };
                insert_term_posting(txn, db, bucket, term, posting, new_fpos)?;
                j += 1;
            }
            Ordering::Equal => {
                let (term, old_wtf, old_fpos) = &old_doc.terms[i];
                let (_, new_wtf, new_fpos) = &new_doc.terms[j];
                let posting_changed = *old_wtf != *new_wtf || doc_len_changed;
                let pos_changed = old_fpos != new_fpos;

                if posting_changed {
                    let bk = block_key(term, bucket);
                    let mut blk = match txn.get(db, &bk)?.map(std::borrow::Cow::into_owned) {
                        Some(raw) => PostingBlock::decode(&raw)?,
                        None => {
                            PostingBlock { max_weighted_tf: 0, min_weighted_doc_len: u64::MAX, postings: Vec::new() }
                        }
                    };
                    let posting = Posting { offset, weighted_tf: *new_wtf, weighted_doc_len: new_doc.weighted_doc_len };
                    match blk.postings.binary_search_by_key(&offset, |p| p.offset) {
                        Ok(idx) => blk.postings[idx] = posting,
                        Err(idx) => blk.postings.insert(idx, posting),
                    }
                    blk.recompute_bounds();
                    txn.put(db, &bk, &blk.encode())?;

                    let dk = dict_key(term);
                    if let Some(raw) = txn.get(db, &dk)?.map(std::borrow::Cow::into_owned) {
                        let mut entry = TermDictEntry::decode(&raw)?;
                        let needs_recompute = (*new_wtf < *old_wtf && *old_wtf >= entry.max_weighted_tf)
                            || (new_doc.weighted_doc_len > old_doc.weighted_doc_len
                                && old_doc.weighted_doc_len <= entry.min_weighted_doc_len);
                        let mut dict_dirty = false;
                        if needs_recompute {
                            let (mtf, mlen) = recompute_dict_bounds_from_blocks(txn, db, term)?;
                            if entry.max_weighted_tf != mtf || entry.min_weighted_doc_len != mlen {
                                entry.max_weighted_tf = mtf;
                                entry.min_weighted_doc_len = mlen;
                                dict_dirty = true;
                            }
                        } else {
                            if *new_wtf > entry.max_weighted_tf {
                                entry.max_weighted_tf = *new_wtf;
                                dict_dirty = true;
                            }
                            if new_doc.weighted_doc_len < entry.min_weighted_doc_len {
                                entry.min_weighted_doc_len = new_doc.weighted_doc_len;
                                dict_dirty = true;
                            }
                        }
                        if dict_dirty {
                            txn.put(db, &dk, &entry.encode())?;
                        }
                    }
                }

                if pos_changed {
                    let pk = pos_key(term, bucket);
                    let mut pblk = match txn.get(db, &pk)?.map(std::borrow::Cow::into_owned) {
                        Some(raw) => PosBlock::decode(&raw)?,
                        None => PosBlock { entries: Vec::new() },
                    };
                    match pblk.entries.binary_search_by_key(&offset, |&(o, _)| o) {
                        Ok(idx) => pblk.entries[idx].1 = new_fpos.clone(),
                        Err(idx) => pblk.entries.insert(idx, (offset, new_fpos.clone())),
                    }
                    txn.put(db, &pk, &pblk.encode())?;
                }

                i += 1;
                j += 1;
            }
        }
    }

    txn.put(db, &doc_key(key), &new_doc.encode()?)?;
    Ok(())
}

/// Applies an incremental live-row `(before, after)` delta to a BM25F text index.
pub fn apply_delta<W: KvMut>(
    txn: &mut W,
    db: SubDbHandle,
    fields: &[(FieldId, u16)],
    key: EntityKey,
    _before: Option<&PackedRow>,
    after: Option<&PackedRow>,
) -> Result<()> {
    let mut stats = match txn.get(db, &[TAG_STATS])?.map(std::borrow::Cow::into_owned) {
        Some(raw) => TextStats::decode(&raw)?,
        None => TextStats::empty(fields.len()),
    };

    let existing_doc = txn.get(db, &doc_key(key))?.map(std::borrow::Cow::into_owned);
    let new_doc = match after {
        Some(r) => build_doc_from_row(r, fields)?,
        None => None,
    };

    match (existing_doc, new_doc) {
        (Some(old_raw), Some(doc)) => {
            let old_doc = StoredDoc::decode(&old_raw)?;
            if doc == old_doc {
                return Ok(());
            }
            update_stored_doc_diff(txn, db, key, &old_doc, &doc, &mut stats)?;
        }
        (Some(old_raw), None) => {
            let old_doc = StoredDoc::decode(&old_raw)?;
            remove_stored_doc(txn, db, key, &old_doc, &mut stats)?;
        }
        (None, Some(doc)) => {
            insert_stored_doc(txn, db, key, &doc, &mut stats)?;
        }
        (None, None) => return Ok(()),
    }

    if stats.doc_count == 0 {
        txn.del(db, &[TAG_STATS])?;
    } else {
        txn.put(db, &[TAG_STATS], &stats.encode())?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// O(1)-heap streaming sorted rebuild (`hardwood::Tx::load()` + `Tx::plant()`)
// ---------------------------------------------------------------------------

pub(super) const REBUILD_SCAN_CHUNK: usize = 256;
pub(super) const REBUILD_HIT_SPILL_BYTES: usize = 4_194_304;
pub(super) const REBUILD_MAX_MERGE_FANIN: usize = 32;
pub(super) const REBUILD_IO_BUF_BYTES: usize = 8 * 1024;

#[derive(Eq, PartialEq)]
pub(super) struct RebuildTermHit {
    pub(super) term: String,
    pub(super) key: EntityKey,
    pub(super) wtf: u32,
    pub(super) weighted_doc_len: u64,
    pub(super) fpos: TermFieldPositions,
}

impl Ord for RebuildTermHit {
    fn cmp(&self, other: &Self) -> Ordering {
        self.term.cmp(&other.term).then_with(|| self.key.0.cmp(&other.key.0))
    }
}

impl PartialOrd for RebuildTermHit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub(super) fn io_err(err: std::io::Error) -> ElmdbError {
    ElmdbError::new(ErrorCode::Io, format!("text index rebuild scratch I/O failed: {err}"))
}

pub(super) fn write_kv_record(w: &mut BufWriter<File>, key: &[u8], val: &[u8]) -> Result<()> {
    let klen = u32::try_from(key.len()).map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "key too large"))?;
    let vlen = u32::try_from(val.len()).map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "value too large"))?;
    w.write_all(&klen.to_le_bytes()).map_err(io_err)?;
    w.write_all(key).map_err(io_err)?;
    w.write_all(&vlen.to_le_bytes()).map_err(io_err)?;
    w.write_all(val).map_err(io_err)?;
    Ok(())
}

pub(super) fn write_hit_record(w: &mut BufWriter<File>, hit: &RebuildTermHit) -> Result<()> {
    let tlen =
        u16::try_from(hit.term.len()).map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "term length overflow"))?;
    w.write_all(&tlen.to_le_bytes()).map_err(io_err)?;
    w.write_all(hit.term.as_bytes()).map_err(io_err)?;
    w.write_all(&hit.key.0.to_le_bytes()).map_err(io_err)?;
    w.write_all(&hit.wtf.to_le_bytes()).map_err(io_err)?;
    w.write_all(&hit.weighted_doc_len.to_le_bytes()).map_err(io_err)?;
    let fcount = u32::try_from(hit.fpos.len())
        .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "field positions overflow"))?;
    w.write_all(&fcount.to_le_bytes()).map_err(io_err)?;
    for (fi, positions) in &hit.fpos {
        w.write_all(&[*fi]).map_err(io_err)?;
        let plen = u32::try_from(positions.len())
            .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "positions overflow"))?;
        w.write_all(&plen.to_le_bytes()).map_err(io_err)?;
        for span in positions {
            w.write_all(&span.start.to_le_bytes()).map_err(io_err)?;
            w.write_all(&span.width.to_le_bytes()).map_err(io_err)?;
        }
    }
    Ok(())
}

pub(super) fn read_hit_record(r: &mut BufReader<File>) -> Result<Option<RebuildTermHit>> {
    let mut tlen_buf = [0u8; 2];
    match r.read_exact(&mut tlen_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(io_err(e)),
    }
    let tlen = u16::from_le_bytes(tlen_buf) as usize;
    let mut term_bytes = vec![0u8; tlen];
    r.read_exact(&mut term_bytes).map_err(io_err)?;
    let term = String::from_utf8(term_bytes)
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 term in rebuild run"))?;
    let mut fixed = [0u8; 24];
    r.read_exact(&mut fixed).map_err(io_err)?;
    let key = EntityKey(u64::from_le_bytes(fixed[0..8].try_into().expect("8")));
    let wtf = u32::from_le_bytes(fixed[8..12].try_into().expect("4"));
    let weighted_doc_len = u64::from_le_bytes(fixed[12..20].try_into().expect("8"));
    let fcount = u32::from_le_bytes(fixed[20..24].try_into().expect("4")) as usize;
    let mut fpos = Vec::with_capacity(fcount);
    for _ in 0..fcount {
        let mut hdr = [0u8; 5];
        r.read_exact(&mut hdr).map_err(io_err)?;
        let fi = hdr[0];
        let plen = u32::from_le_bytes(hdr[1..5].try_into().expect("4")) as usize;
        let mut positions = Vec::with_capacity(plen);
        for _ in 0..plen {
            let mut span = [0u8; 8];
            r.read_exact(&mut span).map_err(io_err)?;
            positions.push(WordSpan {
                start: u32::from_le_bytes(span[..4].try_into().expect("4")),
                width: u32::from_le_bytes(span[4..].try_into().expect("4")),
            });
        }
        fpos.push((fi, positions));
    }
    Ok(Some(RebuildTermHit { term, key, wtf, weighted_doc_len, fpos }))
}

pub(super) fn spill_hit_run(hits: &mut Vec<RebuildTermHit>) -> Result<File> {
    hits.sort_unstable();
    let file = tempfile::tempfile().map_err(io_err)?;
    let mut writer = BufWriter::with_capacity(REBUILD_IO_BUF_BYTES, file);
    for hit in hits.drain(..) {
        write_hit_record(&mut writer, &hit)?;
    }
    let mut file = writer.into_inner().map_err(|e| io_err(e.into_error()))?;
    file.seek(SeekFrom::Start(0)).map_err(io_err)?;
    Ok(file)
}

pub(super) fn finish_kv_file(writer: BufWriter<File>) -> Result<BufReader<File>> {
    let mut file = writer.into_inner().map_err(|e| io_err(e.into_error()))?;
    file.seek(SeekFrom::Start(0)).map_err(io_err)?;
    Ok(BufReader::with_capacity(REBUILD_IO_BUF_BYTES, file))
}

pub(super) struct KvFileIter<R: std::io::Read = BufReader<File>> {
    pub(super) reader: R,
}

impl<R: std::io::Read> Iterator for KvFileIter<R> {
    type Item = std::result::Result<(Vec<u8>, Vec<u8>), StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut klen_buf = [0u8; 4];
        match self.reader.read_exact(&mut klen_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return None,
            Err(e) => return Some(Err(StorageError::Io(e))),
        }
        let klen = u32::from_le_bytes(klen_buf) as usize;
        let mut key = vec![0u8; klen];
        if let Err(e) = self.reader.read_exact(&mut key) {
            return Some(Err(StorageError::Io(e)));
        }
        let mut vlen_buf = [0u8; 4];
        if let Err(e) = self.reader.read_exact(&mut vlen_buf) {
            return Some(Err(StorageError::Io(e)));
        }
        let vlen = u32::from_le_bytes(vlen_buf) as usize;
        let mut val = vec![0u8; vlen];
        if let Err(e) = self.reader.read_exact(&mut val) {
            return Some(Err(StorageError::Io(e)));
        }
        Some(Ok((key, val)))
    }
}

pub(super) fn merge_hit_runs(runs: Vec<File>) -> Result<File> {
    let mut readers: Vec<BufReader<File>> =
        runs.into_iter().map(|f| BufReader::with_capacity(REBUILD_IO_BUF_BYTES, f)).collect();
    let mut heap: BinaryHeap<Reverse<(RebuildTermHit, usize)>> = BinaryHeap::with_capacity(readers.len());
    for (idx, r) in readers.iter_mut().enumerate() {
        if let Some(hit) = read_hit_record(r)? {
            heap.push(Reverse((hit, idx)));
        }
    }
    let out_file = tempfile::tempfile().map_err(io_err)?;
    let mut writer = BufWriter::with_capacity(REBUILD_IO_BUF_BYTES, out_file);
    while let Some(Reverse((hit, idx))) = heap.pop() {
        write_hit_record(&mut writer, &hit)?;
        if let Some(next_hit) = read_hit_record(&mut readers[idx])? {
            heap.push(Reverse((next_hit, idx)));
        }
    }
    let mut file = writer.into_inner().map_err(|e| io_err(e.into_error()))?;
    file.seek(SeekFrom::Start(0)).map_err(io_err)?;
    Ok(file)
}

pub(super) fn reduce_run_fanin(run_files: &mut Vec<File>, max_fanin: usize) -> Result<()> {
    let fanin = max_fanin.max(2);
    while run_files.len() > fanin {
        let mut next_pass = Vec::with_capacity(run_files.len().div_ceil(fanin));
        let mut drain = std::mem::take(run_files).into_iter();
        loop {
            let batch: Vec<File> = drain.by_ref().take(fanin).collect();
            if batch.is_empty() {
                break;
            }
            if batch.len() == 1 {
                next_pass.extend(batch);
            } else {
                next_pass.push(merge_hit_runs(batch)?);
            }
        }
        *run_files = next_pass;
    }
    Ok(())
}

pub(super) fn compact_run_levels(levels: &mut Vec<Vec<File>>, max_fanin: usize) -> Result<()> {
    let mut lvl = 0;
    while lvl < levels.len() {
        if levels[lvl].len() >= max_fanin {
            let batch = std::mem::take(&mut levels[lvl]);
            let merged = merge_hit_runs(batch)?;
            if lvl + 1 == levels.len() {
                levels.push(Vec::new());
            }
            levels[lvl + 1].push(merged);
        }
        lvl += 1;
    }
    Ok(())
}

/// Rebuilds an entire BM25F text index in strictly ascending key order with bounded O(1) heap
/// and bounded open file descriptors using level-tiered spill runs and [`KvWrite::replace_subdb_sorted`],
/// producing byte-for-byte identical entries to incremental [`apply_delta`].
pub fn rebuild_sorted<W: KvWrite>(
    txn: &mut W,
    dbs: &SystemDbs,
    type_id: TypeId,
    fields: &[(FieldId, u16)],
    db: SubDbHandle,
) -> Result<()> {
    rebuild_sorted_with_limits(txn, dbs, type_id, fields, db, REBUILD_HIT_SPILL_BYTES, REBUILD_MAX_MERGE_FANIN)
}

pub(super) fn rebuild_sorted_with_limits<W: KvWrite>(
    txn: &mut W,
    dbs: &SystemDbs,
    type_id: TypeId,
    fields: &[(FieldId, u16)],
    db: SubDbHandle,
    spill_bytes: usize,
    max_merge_fanin: usize,
) -> Result<()> {
    let max_fanin = max_merge_fanin.max(2);
    let mut stats = TextStats::empty(fields.len());
    let mut docs_w = BufWriter::with_capacity(REBUILD_IO_BUF_BYTES, tempfile::tempfile().map_err(io_err)?);
    let mut lengths_w = BufWriter::with_capacity(REBUILD_IO_BUF_BYTES, tempfile::tempfile().map_err(io_err)?);

    let mut cur_len_bucket: Option<u64> = None;
    let mut cur_lengths: Vec<(u8, u64)> = Vec::new();
    let mut hit_buf: Vec<RebuildTermHit> = Vec::new();
    let mut hit_buf_bytes = 0usize;
    let mut run_levels: Vec<Vec<File>> = vec![Vec::new()];

    // Pass 1: stream primary rows in ascending `EntityKey` order.
    let mut after: Option<EntityKey> = None;
    loop {
        let keys = scan_type_keys_in_range(txn, dbs, type_id, after, None, REBUILD_SCAN_CHUNK)?;
        if keys.is_empty() {
            break;
        }
        after = keys.last().copied();
        for ek in keys {
            let Some(row) = read_packed_row(txn, dbs, ek)? else {
                continue;
            };
            if row.header.is_trashed() {
                continue;
            }
            let Some(doc) = build_doc_from_row(&row, fields)? else {
                continue;
            };
            let bucket = ek.0 >> BLOCK_SHIFT;
            let offset = (ek.0 & ((1u64 << BLOCK_SHIFT) - 1)) as u8;

            stats.doc_count = stats.doc_count.saturating_add(1);
            stats.total_weighted_len = stats.total_weighted_len.saturating_add(doc.weighted_doc_len);
            for (s, &fl) in stats.field_len_totals.iter_mut().zip(doc.field_lens.iter()) {
                *s = s.saturating_add(fl);
            }

            if cur_len_bucket != Some(bucket) {
                if let Some(prev_b) = cur_len_bucket {
                    write_kv_record(&mut lengths_w, &length_key(prev_b), &encode_length_block(&cur_lengths))?;
                    cur_lengths.clear();
                }
                cur_len_bucket = Some(bucket);
            }
            cur_lengths.push((offset, doc.weighted_doc_len));

            write_kv_record(&mut docs_w, &doc_key(ek), &doc.encode()?)?;

            let wdl = doc.weighted_doc_len;
            for (term, wtf, fpos) in doc.terms {
                let est =
                    64 + term.len() + fpos.iter().map(|(_, p)| 24 + p.len() * size_of::<WordSpan>()).sum::<usize>();
                hit_buf_bytes = hit_buf_bytes.saturating_add(est);
                hit_buf.push(RebuildTermHit { term, key: ek, wtf, weighted_doc_len: wdl, fpos });
            }
            if hit_buf_bytes >= spill_bytes {
                run_levels[0].push(spill_hit_run(&mut hit_buf)?);
                compact_run_levels(&mut run_levels, max_fanin)?;
                hit_buf_bytes = 0;
            }
        }
    }
    if let Some(prev_b) = cur_len_bucket {
        write_kv_record(&mut lengths_w, &length_key(prev_b), &encode_length_block(&cur_lengths))?;
        cur_lengths.clear();
    }

    // Pass 2: k-way merge sorted `(term, key)` hits into `dict`, `block`, and `pos` sorted KV files.
    let mut dict_w = BufWriter::with_capacity(REBUILD_IO_BUF_BYTES, tempfile::tempfile().map_err(io_err)?);
    let mut block_w = BufWriter::with_capacity(REBUILD_IO_BUF_BYTES, tempfile::tempfile().map_err(io_err)?);
    let mut pos_w = BufWriter::with_capacity(REBUILD_IO_BUF_BYTES, tempfile::tempfile().map_err(io_err)?);

    let mut cur_term: Option<String> = None;
    let mut cur_dict = TermDictEntry { doc_freq: 0, max_weighted_tf: 0, min_weighted_doc_len: u64::MAX };
    let mut cur_bucket: Option<u64> = None;
    let mut cur_block = PostingBlock { max_weighted_tf: 0, min_weighted_doc_len: u64::MAX, postings: Vec::new() };
    let mut cur_pos = PosBlock { entries: Vec::new() };

    let flush_bucket = |term: &str,
                        bucket: u64,
                        blk: &mut PostingBlock,
                        pblk: &mut PosBlock,
                        bw: &mut BufWriter<File>,
                        pw: &mut BufWriter<File>|
     -> Result<()> {
        if blk.postings.is_empty() {
            return Ok(());
        }
        blk.recompute_bounds();
        write_kv_record(bw, &block_key(term, bucket), &blk.encode())?;
        write_kv_record(pw, &pos_key(term, bucket), &pblk.encode())?;
        blk.postings.clear();
        blk.max_weighted_tf = 0;
        blk.min_weighted_doc_len = u64::MAX;
        pblk.entries.clear();
        Ok(())
    };

    let mut consume_hit = |hit: RebuildTermHit| -> Result<()> {
        let bucket = hit.key.0 >> BLOCK_SHIFT;
        let offset = (hit.key.0 & ((1u64 << BLOCK_SHIFT) - 1)) as u8;
        if cur_term.as_deref() != Some(hit.term.as_str()) {
            if let Some(prev_term) = cur_term.take() {
                if let Some(prev_b) = cur_bucket.take() {
                    flush_bucket(&prev_term, prev_b, &mut cur_block, &mut cur_pos, &mut block_w, &mut pos_w)?;
                }
                write_kv_record(&mut dict_w, &dict_key(&prev_term), &cur_dict.encode())?;
            }
            cur_term = Some(hit.term);
            cur_dict = TermDictEntry { doc_freq: 0, max_weighted_tf: 0, min_weighted_doc_len: u64::MAX };
            cur_bucket = Some(bucket);
        } else if cur_bucket != Some(bucket) {
            if let Some(prev_b) = cur_bucket.take() {
                let t = cur_term.as_deref().expect("term present");
                flush_bucket(t, prev_b, &mut cur_block, &mut cur_pos, &mut block_w, &mut pos_w)?;
            }
            cur_bucket = Some(bucket);
        }
        cur_dict.doc_freq = cur_dict.doc_freq.saturating_add(1);
        cur_dict.max_weighted_tf = cur_dict.max_weighted_tf.max(hit.wtf);
        cur_dict.min_weighted_doc_len = cur_dict.min_weighted_doc_len.min(hit.weighted_doc_len);
        cur_block.postings.push(Posting { offset, weighted_tf: hit.wtf, weighted_doc_len: hit.weighted_doc_len });
        cur_pos.entries.push((offset, hit.fpos));
        Ok(())
    };

    let mut run_files: Vec<File> = run_levels.into_iter().flatten().collect();
    if run_files.is_empty() {
        hit_buf.sort_unstable();
        for hit in hit_buf.drain(..) {
            consume_hit(hit)?;
        }
    } else {
        if !hit_buf.is_empty() {
            run_files.push(spill_hit_run(&mut hit_buf)?);
        }
        reduce_run_fanin(&mut run_files, max_fanin)?;
        let mut readers: Vec<BufReader<File>> =
            run_files.into_iter().map(|f| BufReader::with_capacity(REBUILD_IO_BUF_BYTES, f)).collect();
        let mut heap: BinaryHeap<Reverse<(RebuildTermHit, usize)>> = BinaryHeap::with_capacity(readers.len());
        for (idx, r) in readers.iter_mut().enumerate() {
            if let Some(hit) = read_hit_record(r)? {
                heap.push(Reverse((hit, idx)));
            }
        }
        while let Some(Reverse((hit, idx))) = heap.pop() {
            consume_hit(hit)?;
            if let Some(next_hit) = read_hit_record(&mut readers[idx])? {
                heap.push(Reverse((next_hit, idx)));
            }
        }
    }
    if let Some(prev_term) = cur_term.take() {
        if let Some(prev_b) = cur_bucket.take() {
            flush_bucket(&prev_term, prev_b, &mut cur_block, &mut cur_pos, &mut block_w, &mut pos_w)?;
        }
        write_kv_record(&mut dict_w, &dict_key(&prev_term), &cur_dict.encode())?;
    }

    // Pass 3: stream the 6 sorted prefix buckets (`0x00`..=`0x05`) directly into `replace_subdb_sorted`.
    let stats_iter = (stats.doc_count > 0).then(|| Ok((vec![TAG_STATS], stats.encode()))).into_iter();
    let dict_iter = KvFileIter { reader: finish_kv_file(dict_w)? };
    let block_iter = KvFileIter { reader: finish_kv_file(block_w)? };
    let docs_iter = KvFileIter { reader: finish_kv_file(docs_w)? };
    let lengths_iter = KvFileIter { reader: finish_kv_file(lengths_w)? };
    let pos_iter = KvFileIter { reader: finish_kv_file(pos_w)? };

    let mut all = stats_iter.chain(dict_iter).chain(block_iter).chain(docs_iter).chain(lengths_iter).chain(pos_iter);
    txn.replace_subdb_sorted(db, &mut all)?;
    Ok(())
}
