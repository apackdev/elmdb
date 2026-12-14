use super::*;

// ---------------------------------------------------------------------------
// BM25F + Block-Max WAND query primitives (consumed by `elmdb-query`)
// ---------------------------------------------------------------------------

#[inline]
pub fn bm25_idf(doc_count: u64, doc_freq: u32) -> f64 {
    let n = doc_count as f64;
    let df = doc_freq as f64;
    libm::log(((n - df + 0.5) / (df + 0.5)) + 1.0).max(0.0)
}

#[inline]
pub fn bm25_term_score(idf: f64, weighted_tf: u32, weighted_doc_len: u64, avgdl: f64) -> f64 {
    let tf = weighted_tf as f64;
    let dl = weighted_doc_len as f64;
    let norm = (1.0 - BM25_B) + BM25_B * (dl / avgdl.max(1.0));
    idf * (tf * (BM25_K1 + 1.0)) / (tf + BM25_K1 * norm)
}

/// O(matched_dict_keys) prefix expansion reading ONLY `TAG_DICT` (zero posting block reads!)
/// with strictly O(`limit`) heap memory via a bounded min-heap.
/// Returns up to `limit` terms ordered by descending `doc_freq`, breaking ties lexicographically.
pub fn prefix_terms<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    prefix: &str,
    limit: usize,
) -> Result<Vec<(String, TermDictEntry)>> {
    if prefix.is_empty() || limit == 0 {
        return Ok(Vec::new());
    }
    /// Ordering wrapper placing the WORST retained entry (lowest `doc_freq`, then lexicographically
    /// largest `term`) at the top of a max-heap (`BinaryHeap`) so eviction is O(log limit).
    struct WorstFirst(String, TermDictEntry);
    impl PartialEq for WorstFirst {
        fn eq(&self, other: &Self) -> bool {
            self.1.doc_freq == other.1.doc_freq && self.0 == other.0
        }
    }
    impl Eq for WorstFirst {}
    impl PartialOrd for WorstFirst {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }
    impl Ord for WorstFirst {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            other.1.doc_freq.cmp(&self.1.doc_freq).then_with(|| self.0.cmp(&other.0))
        }
    }

    let key_prefix = dict_key(prefix);
    let end_key = crate::value::next_prefix(&key_prefix);
    let end_b = match &end_key {
        Some(ek) => std::ops::Bound::Excluded(ek.as_slice()),
        None => std::ops::Bound::Unbounded,
    };
    let mut heap: std::collections::BinaryHeap<WorstFirst> = std::collections::BinaryHeap::with_capacity(limit + 1);
    txn.scan_with(
        db,
        std::ops::Bound::Included(key_prefix.as_slice()),
        end_b,
        false,
        |k, v| -> Result<std::ops::ControlFlow<()>> {
            let entry = TermDictEntry::decode(v)?;
            let term_str =
                std::str::from_utf8(&k[1..]).map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "non-utf8 dict key"))?;
            if heap.len() < limit {
                heap.push(WorstFirst(term_str.to_owned(), entry));
            } else if let Some(worst) = heap.peek() {
                let better = entry.doc_freq > worst.1.doc_freq
                    || (entry.doc_freq == worst.1.doc_freq && term_str < worst.0.as_str());
                if better {
                    heap.pop();
                    heap.push(WorstFirst(term_str.to_owned(), entry));
                }
            }
            Ok(std::ops::ControlFlow::Continue(()))
        },
    )?;
    let mut matches: Vec<(String, TermDictEntry)> = heap.into_iter().map(|w| (w.0, w.1)).collect();
    matches.sort_by(|a, b| b.1.doc_freq.cmp(&a.1.doc_freq).then_with(|| a.0.cmp(&b.0)));
    Ok(matches)
}

/// Analyzes a sequence of phrase elements into `(term, relative_position)` pairs, preserving
/// co-located compound code tokens (e.g. `THR-12` emits `"thr"` and `"thr-12"` at `rel_pos = 0`
/// and `"12"` at `rel_pos = 1`, followed by the next element at `rel_pos = 2`) and preserving
/// oversized (`> MAX_TERM_BYTES`) words so phrases containing or ending on an unindexed long
/// word never silently truncate and falsely match shorter prefixes.
pub fn analyze_phrase(terms: &[String]) -> Vec<(String, u32)> {
    let mut out = Vec::new();
    let mut base_pos = 0u32;
    for t in terms {
        let mut words: Vec<(String, u32, usize, usize)> = Vec::new();
        for token in t.as_str().tokenize() {
            if !token.is_word() || token.lemma().is_empty() {
                continue;
            }
            words.push((
                crate::trigram::fold_case(token.lemma()),
                words.len() as u32,
                token.byte_start,
                token.byte_end,
            ));
        }
        if words.is_empty() {
            let lower = crate::trigram::fold_case(t);
            if !lower.is_empty() {
                out.push((lower, base_pos));
                base_pos = base_pos.saturating_add(1);
            }
        } else {
            for (idx, (lemma, pos, _byte_start, byte_end)) in words.iter().enumerate() {
                out.push((lemma.clone(), base_pos.saturating_add(*pos)));
                if let Some((next_lemma, _, next_start, _)) = words.get(idx + 1)
                    && t.get(*byte_end..*next_start) == Some("-")
                    && lemma.chars().all(char::is_alphabetic)
                    && next_lemma.chars().all(|c| c.is_ascii_digit())
                {
                    let code = format!("{lemma}-{next_lemma}");
                    if code.len() <= MAX_TERM_BYTES {
                        out.push((code, base_pos.saturating_add(*pos)));
                    }
                }
            }
            base_pos = base_pos.saturating_add(words.len() as u32);
        }
    }
    out
}

/// Checks whether document `key` contains `phrase_terms` consecutively within the same field.
pub fn matches_phrase<R: KvRead>(txn: &R, db: SubDbHandle, key: EntityKey, phrase_terms: &[String]) -> Result<bool> {
    let positioned: Vec<(String, u32)> = phrase_terms.iter().enumerate().map(|(i, t)| (t.clone(), i as u32)).collect();
    matches_phrase_positions(txn, db, key, &positioned)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PhraseCheck {
    Matched,
    NotMatched,
    /// At least one phrase term has no `TAG_POS` block in this 128-doc bucket, so NO doc in this bucket can match.
    BucketEmpty,
}

pub(super) type CachedPosBucket<'a> = Option<(u64, Option<elmdb_storage::KvBytes<'a>>)>;

/// Zero-zstd positional phrase verifier backed by per-term per-bucket `TAG_POS` skip blocks
/// with a single-slot borrowed-slice cache per unique phrase term.
pub(super) struct PhraseVerifier<'a> {
    pub(super) unique_terms: Vec<String>,
    /// `(unique_term_idx, relative_position)` in phrase order.
    pub(super) slots: Vec<(usize, u32)>,
    /// Per-unique-term `(cached_bucket, borrowed TAG_POS slice)` cache.
    pub(super) cache: Vec<CachedPosBucket<'a>>,
}

impl<'a> PhraseVerifier<'a> {
    /// Returns `Ok(None)` if any phrase term is absent from `TAG_DICT` (`doc_freq == 0`), proving zero matches!
    pub(super) fn open<R: KvRead>(txn: &'a R, db: SubDbHandle, phrase_terms: &[(String, u32)]) -> Result<Option<Self>> {
        let mut unique_terms: Vec<String> = Vec::new();
        let mut index_by_term: FxHashMap<&str, usize> = FxHashMap::default();
        let mut slots: Vec<(usize, u32)> = Vec::with_capacity(phrase_terms.len());
        for (term, rel_pos) in phrase_terms {
            let idx = if let Some(&existing) = index_by_term.get(term.as_str()) {
                existing
            } else {
                let Some(entry) = txn.get_with(db, &dict_key(term), TermDictEntry::decode)? else {
                    return Ok(None);
                };
                if entry.doc_freq == 0 {
                    return Ok(None);
                }
                let idx = unique_terms.len();
                unique_terms.push(term.clone());
                index_by_term.insert(term.as_str(), idx);
                idx
            };
            slots.push((idx, *rel_pos));
        }
        let cache = vec![None; unique_terms.len()];
        Ok(Some(Self { unique_terms, slots, cache }))
    }

    pub(super) fn check_doc<R: KvRead>(&mut self, txn: &'a R, db: SubDbHandle, key: EntityKey) -> Result<PhraseCheck> {
        if self.slots.is_empty() {
            return Ok(PhraseCheck::Matched);
        }
        let bucket = key.0 >> BLOCK_SHIFT;
        let offset = (key.0 & ((1u64 << BLOCK_SHIFT) - 1)) as u8;

        // 1. Ensure every unique phrase term has a `TAG_POS` block in `bucket` (zero-copy cached!).
        for i in 0..self.unique_terms.len() {
            let has_block = match &self.cache[i] {
                Some((cached_b, cached_raw)) if *cached_b == bucket => cached_raw.is_some(),
                _ => {
                    let fetched = txn.get(db, &pos_key(&self.unique_terms[i], bucket))?;
                    let present = fetched.is_some();
                    self.cache[i] = Some((bucket, fetched));
                    present
                }
            };
            if !has_block {
                return Ok(PhraseCheck::BucketEmpty);
            }
        }

        // 2. Single-term phrase: just check presence in `PosBlock` via O(log count) binary search.
        if self.slots.len() == 1 {
            let raw0 = self.cache[self.slots[0].0].as_ref().expect("populated").1.as_deref().expect("non-empty");
            return Ok(if PosBlock::find_doc_positions(raw0, offset)?.is_some() {
                PhraseCheck::Matched
            } else {
                PhraseCheck::NotMatched
            });
        }

        // 3. Decode positions ONLY for `offset` across each unique phrase term (aborting early on miss!).
        let mut decoded_unique: Vec<TermFieldPositions> = Vec::with_capacity(self.unique_terms.len());
        for i in 0..self.unique_terms.len() {
            let raw = self.cache[i].as_ref().expect("populated").1.as_deref().expect("non-empty");
            let Some(fpos) = PosBlock::find_doc_positions(raw, offset)? else {
                return Ok(PhraseCheck::NotMatched);
            };
            decoded_unique.push(fpos);
        }

        let (first_u, first_rel) = self.slots[0];
        for (fi, first_positions) in &decoded_unique[first_u] {
            let mut field_pos_lists: Vec<(u32, &[u32])> = Vec::with_capacity(self.slots.len());
            field_pos_lists.push((first_rel, first_positions.as_slice()));
            let mut all_in_field = true;
            for &(u_idx, rel_pos) in &self.slots[1..] {
                if let Some((_, ps)) = decoded_unique[u_idx].iter().find(|(f, _)| f == fi) {
                    field_pos_lists.push((rel_pos, ps.as_slice()));
                } else {
                    all_in_field = false;
                    break;
                }
            }
            if !all_in_field {
                continue;
            }
            for &start_pos in field_pos_lists[0].1 {
                let Some(anchor) = start_pos.checked_sub(first_rel) else {
                    continue;
                };
                let mut matched = true;
                for &(rel_pos, ps) in &field_pos_lists[1..] {
                    let Some(target) = anchor.checked_add(rel_pos) else {
                        matched = false;
                        break;
                    };
                    if ps.binary_search(&target).is_err() {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    return Ok(PhraseCheck::Matched);
                }
            }
        }
        Ok(PhraseCheck::NotMatched)
    }
}

/// Checks whether document `key` contains `(term, relative_position)` phrase terms within the same field
/// using `TAG_POS` O(log count) positional skip blocks (zero `StoredDoc` zstd decompression!).
pub fn matches_phrase_positions<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    key: EntityKey,
    phrase_terms: &[(String, u32)],
) -> Result<bool> {
    if phrase_terms.is_empty() {
        return Ok(true);
    }
    let Some(mut verifier) = PhraseVerifier::open(txn, db, phrase_terms)? else {
        return Ok(false);
    };
    Ok(verifier.check_doc(txn, db, key)? == PhraseCheck::Matched)
}

/// Scored BM25F search hit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TextHit {
    pub key: EntityKey,
    pub score: f64,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct HeapHit {
    pub(super) score: f64,
    pub(super) key: EntityKey,
}

impl PartialEq for HeapHit {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.score.to_bits() == other.score.to_bits()
    }
}
impl Eq for HeapHit {}

impl PartialOrd for HeapHit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Min-heap ordering: smallest score at top; on score tie, LARGEST key at top so smaller keys win.
impl Ord for HeapHit {
    fn cmp(&self, other: &Self) -> Ordering {
        other.score.total_cmp(&self.score).then_with(|| self.key.cmp(&other.key))
    }
}

pub(super) const MAX_VALID_BUCKET: u64 = 1u64 << (64 - BLOCK_SHIFT);
/// Maximum number of dictionary terms expanded per query token when `prefix: true`.
pub const MAX_PREFIX_EXPANSIONS: usize = 64;

#[derive(Debug, Clone, Copy)]
pub(super) struct BlockMeta {
    pub(super) bucket: u64,
    pub(super) max_tf: u32,
    pub(super) min_len: u64,
    pub(super) max_off: u8,
}

/// Lazy Block-Max WAND cursor over a single term's BP128 posting blocks:
/// never scans all `TAG_BLOCK` headers upfront — seeks directly to `target_bucket` on demand
/// and accounts for skipped blocks in O(log B) via `KvRead::count_in`.
pub(super) struct BmwTermCursor {
    pub(super) prefix_len: usize,
    /// Reusable lookup key buffer `[TAG_BLOCK, term..., 0x00, bucket(8B BE)]`.
    pub(super) key_buf: Vec<u8>,
    /// Inclusive upper-bound key `[TAG_BLOCK, term..., 0x00, 0xFF; 8]`.
    pub(super) max_key: Vec<u8>,
    pub(super) idf: f64,
    pub(super) term_ub: f64,
    pub(super) cur_block: Option<BlockMeta>,
    /// Cached 2-block header lookahead `(queried_bucket, first_ge_block, second_ge_bucket)` shared
    /// across `block_ub_at` and `block_end_covering` at the same WAND pivot.
    pub(super) probe: Option<(u64, Option<BlockMeta>, Option<u64>)>,
    pub(super) decoded: Vec<Posting>,
    pub(super) post_idx: usize,
    pub(super) cur_doc: Option<EntityKey>,
    pub(super) cur_posting: Option<Posting>,
    pub(super) eof: bool,
    /// Count of posting blocks skipped by BMW upper-bound pruning (telemetry for tests/EXPLAIN).
    pub(super) blocks_pruned: usize,
}

impl BmwTermCursor {
    pub(super) fn open_from_dict<R: KvRead>(
        txn: &R,
        db: SubDbHandle,
        term: &str,
        dict: TermDictEntry,
        stats: &TextStats,
        initial_target: EntityKey,
    ) -> Result<(Option<Self>, usize)> {
        if dict.doc_freq == 0 {
            return Ok((None, 0));
        }
        let avgdl = (stats.total_weighted_len as f64 / stats.doc_count.max(1) as f64).max(1.0);
        let idf = bm25_idf(stats.doc_count, dict.doc_freq);
        let term_ub = bm25_term_score(idf, dict.max_weighted_tf, dict.min_weighted_doc_len, avgdl);

        let prefix_len = 2 + term.len();
        let mut key_buf = Vec::with_capacity(prefix_len + 8);
        key_buf.push(TAG_BLOCK);
        key_buf.extend_from_slice(term.as_bytes());
        key_buf.push(0x00);
        key_buf.extend_from_slice(&0u64.to_be_bytes());

        let mut max_key = Vec::with_capacity(prefix_len + 8);
        max_key.extend_from_slice(&key_buf[..prefix_len]);
        max_key.extend_from_slice(&u64::MAX.to_be_bytes());

        let mut c = Self {
            prefix_len,
            key_buf,
            max_key,
            idf,
            term_ub,
            cur_block: None,
            probe: None,
            decoded: Vec::with_capacity(128),
            post_idx: 0,
            cur_doc: None,
            cur_posting: None,
            eof: false,
            blocks_pruned: 0,
        };
        c.advance_to(txn, db, initial_target)?;
        if c.cur_doc.is_none() {
            return Ok((None, c.blocks_pruned));
        }
        Ok((Some(c), 0))
    }

    fn write_bucket_key(&mut self, bucket: u64) {
        let off = self.prefix_len;
        self.key_buf[off..off + 8].copy_from_slice(&bucket.to_be_bytes());
    }

    fn parse_block_entry(&self, k: &[u8], v: &[u8]) -> Result<BlockMeta> {
        if k.len() != self.prefix_len + 8 || !k.starts_with(&self.key_buf[..self.prefix_len]) {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt posting block key"));
        }
        let bucket = u64::from_be_bytes(k[self.prefix_len..self.prefix_len + 8].try_into().expect("8"));
        if bucket >= MAX_VALID_BUCKET {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "posting block bucket out of u64 key range"));
        }
        let (max_tf, min_len, max_off, _) = PostingBlock::decode_header(v)?;
        Ok(BlockMeta { bucket, max_tf, min_len, max_off })
    }

    /// Counts posting blocks in the half-open bucket interval `[lo_inc, hi_exc)`.
    fn count_blocks_half_open<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        lo_inc: u64,
        hi_exc: u64,
    ) -> Result<usize> {
        let mut lo_key = self.key_buf.clone();
        lo_key[self.prefix_len..].copy_from_slice(&lo_inc.to_be_bytes());
        let mut hi_key = self.key_buf.clone();
        hi_key[self.prefix_len..].copy_from_slice(&hi_exc.to_be_bytes());
        let start_b = std::ops::Bound::Included(lo_key.as_slice());
        let end_b = std::ops::Bound::Excluded(hi_key.as_slice());
        if let Some(n) = txn.count_in(db, start_b, end_b)? {
            return Ok(n as usize);
        }
        let mut n = 0usize;
        txn.scan_with(db, start_b, end_b, false, |k, v| -> Result<std::ops::ControlFlow<()>> {
            let _ = self.parse_block_entry(k, v)?;
            n += 1;
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(n)
    }

    fn probe_ge<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        target_bucket: u64,
    ) -> Result<(Option<BlockMeta>, Option<u64>)> {
        if let Some((qb, first, second)) = self.probe
            && qb == target_bucket
        {
            return Ok((first, second));
        }
        self.write_bucket_key(target_bucket);
        let mut first: Option<BlockMeta> = None;
        let mut second: Option<u64> = None;
        txn.scan_with(
            db,
            std::ops::Bound::Included(self.key_buf.as_slice()),
            std::ops::Bound::Included(self.max_key.as_slice()),
            false,
            |k, v| -> Result<std::ops::ControlFlow<()>> {
                let meta = self.parse_block_entry(k, v)?;
                if first.is_none() {
                    first = Some(meta);
                    Ok(std::ops::ControlFlow::Continue(()))
                } else {
                    second = Some(meta.bucket);
                    Ok(std::ops::ControlFlow::Break(()))
                }
            },
        )?;
        self.probe = Some((target_bucket, first, second));
        Ok((first, second))
    }

    pub(super) fn exhaust<R: KvRead>(&mut self, txn: &R, db: SubDbHandle) -> Result<()> {
        if !self.eof {
            if let Some(cb) = self.cur_block {
                let rem = self.count_blocks_half_open(txn, db, cb.bucket + 1, MAX_VALID_BUCKET)?;
                self.blocks_pruned += rem;
            }
            self.eof = true;
        }
        self.cur_block = None;
        self.probe = None;
        self.cur_doc = None;
        self.cur_posting = None;
        Ok(())
    }

    pub(super) fn block_ub_at<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        target: EntityKey,
        avgdl: f64,
    ) -> Result<f64> {
        if self.eof {
            return Ok(0.0);
        }
        let target_bucket = target.0 >> BLOCK_SHIFT;
        if let Some(cb) = self.cur_block {
            match cb.bucket.cmp(&target_bucket) {
                Ordering::Equal => return Ok(bm25_term_score(self.idf, cb.max_tf, cb.min_len, avgdl)),
                Ordering::Greater => return Ok(0.0),
                Ordering::Less => {}
            }
        }
        let (first, _) = self.probe_ge(txn, db, target_bucket)?;
        match first {
            Some(b) if b.bucket == target_bucket => Ok(bm25_term_score(self.idf, b.max_tf, b.min_len, avgdl)),
            _ => Ok(0.0),
        }
    }

    pub(super) fn block_end_covering<R: KvRead>(&mut self, txn: &R, db: SubDbHandle, target: EntityKey) -> Result<u64> {
        if self.eof {
            return Ok(u64::MAX);
        }
        let target_bucket = target.0 >> BLOCK_SHIFT;
        if let Some(cb) = self.cur_block {
            match cb.bucket.cmp(&target_bucket) {
                Ordering::Equal => {
                    // mutant-skip: replace \| with \^ in BmwTermCursor::block_end_covering
                    // `cb.bucket << BLOCK_SHIFT` occupies bits `7..=63` and `cb.max_off < 128` occupies bits `0..=6`; `|` and `^` are identical.
                    let end_in_block = (cb.bucket << BLOCK_SHIFT) | (cb.max_off as u64);
                    if end_in_block >= target.0 {
                        return Ok(end_in_block);
                    }
                }
                Ordering::Greater => return Ok((cb.bucket << BLOCK_SHIFT).saturating_sub(1)),
                Ordering::Less => {}
            }
        }
        let (first, second) = self.probe_ge(txn, db, target_bucket)?;
        let Some(b) = first else {
            return Ok(u64::MAX);
        };
        if b.bucket == target_bucket {
            // mutant-skip: replace \| with \^ in BmwTermCursor::block_end_covering (as above)
            let end_in_block = (b.bucket << BLOCK_SHIFT) | (b.max_off as u64);
            if end_in_block >= target.0 {
                Ok(end_in_block)
            } else if let Some(next_b) = second {
                Ok((next_b << BLOCK_SHIFT).saturating_sub(1))
            } else {
                Ok(u64::MAX)
            }
        } else {
            Ok((b.bucket << BLOCK_SHIFT).saturating_sub(1))
        }
    }

    /// Advances cursor to the smallest `EntityKey >= target`, skipping entire BP128 blocks in O(log B).
    pub(super) fn advance_to<R: KvRead>(&mut self, txn: &R, db: SubDbHandle, target: EntityKey) -> Result<()> {
        if let Some(cur) = self.cur_doc
            && cur >= target
        {
            return Ok(());
        }
        if self.eof {
            return Ok(());
        }
        let target_bucket = target.0 >> BLOCK_SHIFT;

        // Fast intra-block advance (`0` KV calls when `target` falls inside the already-decoded block).
        if let Some(cb) = self.cur_block
            && cb.bucket == target_bucket
        {
            // mutant-skip: replace \| with \^ in BmwTermCursor::advance_to
            // `bucket << BLOCK_SHIFT` occupies bits `7..=63` and `max_off` / `p.offset < 128` occupies bits `0..=6`; `|` and `^` are identical.
            let end_in_block = (cb.bucket << BLOCK_SHIFT) | (cb.max_off as u64);
            if end_in_block >= target.0 {
                let target_off = (target.0 & ((1u64 << BLOCK_SHIFT) - 1)) as u8;
                let idx = self.decoded[self.post_idx..].partition_point(|p| p.offset < target_off) + self.post_idx;
                self.post_idx = idx;
                if self.post_idx < self.decoded.len() {
                    let p = self.decoded[self.post_idx];
                    // mutant-skip: replace \| with \^ in BmwTermCursor::advance_to (as above)
                    self.cur_doc = Some(EntityKey((cb.bucket << BLOCK_SHIFT) | (p.offset as u64)));
                    self.cur_posting = Some(p);
                    return Ok(());
                }
            }
        }

        let seek_bucket = match self.cur_block {
            None => {
                if target_bucket > 0 {
                    let skipped = self.count_blocks_half_open(txn, db, 0, target_bucket)?;
                    self.blocks_pruned += skipped;
                }
                target_bucket
            }
            Some(cb) if cb.bucket < target_bucket => {
                if cb.bucket + 1 < target_bucket {
                    let skipped = self.count_blocks_half_open(txn, db, cb.bucket + 1, target_bucket)?;
                    self.blocks_pruned += skipped;
                }
                target_bucket
            }
            Some(cb) => match cb.bucket.checked_add(1) {
                Some(next_b) if next_b < MAX_VALID_BUCKET => next_b,
                _ => {
                    self.eof = true;
                    self.cur_block = None;
                    self.cur_doc = None;
                    self.cur_posting = None;
                    return Ok(());
                }
            },
        };

        self.write_bucket_key(seek_bucket);
        let mut landed = false;
        let mut extra_pruned = 0usize;
        let mut next_block: Option<BlockMeta> = None;
        let mut next_doc: Option<EntityKey> = None;
        let mut next_posting: Option<Posting> = None;
        let mut next_post_idx = 0usize;

        let prefix_len = self.prefix_len;
        let prefix_bytes = self.key_buf[..prefix_len].to_vec();
        txn.scan_with(
            db,
            std::ops::Bound::Included(self.key_buf.as_slice()),
            std::ops::Bound::Included(self.max_key.as_slice()),
            false,
            |k, v| -> Result<std::ops::ControlFlow<()>> {
                if k.len() != prefix_len + 8 || !k.starts_with(&prefix_bytes) {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt posting block key"));
                }
                let bucket = u64::from_be_bytes(k[prefix_len..prefix_len + 8].try_into().expect("8"));
                if bucket >= MAX_VALID_BUCKET {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "posting block bucket out of u64 key range"));
                }
                let (max_tf, min_len, max_off, _) = PostingBlock::decode_header(v)?;
                // mutant-skip: replace \| with \^ in BmwTermCursor::advance_to (as above)
                if bucket == target_bucket && ((bucket << BLOCK_SHIFT) | (max_off as u64)) < target.0 {
                    extra_pruned += 1;
                    return Ok(std::ops::ControlFlow::Continue(()));
                }
                PostingBlock::decode_into(v, &mut self.decoded)?;
                let pidx = if bucket == target_bucket {
                    let target_off = (target.0 & ((1u64 << BLOCK_SHIFT) - 1)) as u8;
                    self.decoded.partition_point(|p| p.offset < target_off)
                } else {
                    0
                };
                if pidx < self.decoded.len() {
                    let p = self.decoded[pidx];
                    next_block = Some(BlockMeta { bucket, max_tf, min_len, max_off });
                    // mutant-skip: replace \| with \^ in BmwTermCursor::advance_to (as above)
                    next_doc = Some(EntityKey((bucket << BLOCK_SHIFT) | (p.offset as u64)));
                    next_posting = Some(p);
                    next_post_idx = pidx;
                    landed = true;
                    return Ok(std::ops::ControlFlow::Break(()));
                }
                Ok(std::ops::ControlFlow::Continue(()))
            },
        )?;

        self.blocks_pruned += extra_pruned;
        self.probe = None;
        if landed {
            self.cur_block = next_block;
            self.post_idx = next_post_idx;
            self.cur_doc = next_doc;
            self.cur_posting = next_posting;
        } else {
            self.eof = true;
            self.cur_block = None;
            self.cur_doc = None;
            self.cur_posting = None;
        }
        Ok(())
    }
}

/// Disjunction-max BMW cursor for a single prefix-expanded query term (up to `MAX_PREFIX_EXPANSIONS` dict terms).
///
/// Preserves exact Block-Max WAND upper-bound soundness:
/// - `term_ub = max_i child_i.term_ub`
/// - `block_ub_at(target) = max_i child_i.block_ub_at(target)`
/// - `block_end_covering(target) = min_i child_i.block_end_covering(target)`
/// - `score_at(doc) = max_{child_i at doc} bm25_term_score(child_i)`
pub(super) struct PrefixGroupCursor {
    pub(super) children: Vec<BmwTermCursor>,
    pub(super) term_ub: f64,
    pub(super) cur_doc: Option<EntityKey>,
    pub(super) blocks_pruned: usize,
}

/// Expands `prefix` using the exact top-`MAX_PREFIX_EXPANSIONS` (64) dictionary terms plus
/// the exact `prefix` term itself if present — shared by both `PrefixGroupCursor` and highlights.
pub fn expanded_prefix_terms<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    prefix: &str,
) -> Result<Vec<(String, TermDictEntry)>> {
    let mut expanded = prefix_terms(txn, db, prefix, MAX_PREFIX_EXPANSIONS)?;
    // Guarantee the exact term itself is never dropped by top-N truncation.
    if !expanded.iter().any(|(t, _)| t == prefix)
        && let Some(entry) = txn.get_with(db, &dict_key(prefix), TermDictEntry::decode)?
        && entry.doc_freq > 0
    {
        expanded.push((prefix.to_owned(), entry));
    }
    Ok(expanded)
}

impl PrefixGroupCursor {
    pub(super) fn open_from_expanded<R: KvRead>(
        txn: &R,
        db: SubDbHandle,
        expanded: Vec<(String, TermDictEntry)>,
        stats: &TextStats,
        initial_target: EntityKey,
    ) -> Result<(Option<Self>, usize)> {
        if expanded.is_empty() {
            return Ok((None, 0));
        }
        let mut children = Vec::with_capacity(expanded.len());
        let mut term_ub = 0.0f64;
        let mut blocks_pruned = 0usize;
        for (term, dict) in expanded {
            let (opt_c, eof_pruned) = BmwTermCursor::open_from_dict(txn, db, &term, dict, stats, initial_target)?;
            blocks_pruned += eof_pruned;
            if let Some(c) = opt_c {
                term_ub = term_ub.max(c.term_ub);
                children.push(c);
            }
        }
        if children.is_empty() {
            return Ok((None, blocks_pruned));
        }
        let cur_doc = children.iter().filter_map(|c| c.cur_doc).min();
        Ok((Some(Self { children, term_ub, cur_doc, blocks_pruned }), 0))
    }

    pub(super) fn exhaust<R: KvRead>(&mut self, txn: &R, db: SubDbHandle) -> Result<()> {
        for c in &mut self.children {
            c.exhaust(txn, db)?;
            self.blocks_pruned += c.blocks_pruned;
            c.blocks_pruned = 0;
        }
        self.children.clear();
        self.cur_doc = None;
        Ok(())
    }

    pub(super) fn block_ub_at<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        target: EntityKey,
        avgdl: f64,
    ) -> Result<f64> {
        let mut best = 0.0f64;
        for c in &mut self.children {
            best = best.max(c.block_ub_at(txn, db, target, avgdl)?);
        }
        Ok(best)
    }

    pub(super) fn block_end_covering<R: KvRead>(&mut self, txn: &R, db: SubDbHandle, target: EntityKey) -> Result<u64> {
        let mut min_end = u64::MAX;
        for c in &mut self.children {
            min_end = min_end.min(c.block_end_covering(txn, db, target)?);
        }
        Ok(min_end)
    }

    pub(super) fn score_at(&self, doc: EntityKey, avgdl: f64) -> f64 {
        let mut best = 0.0f64;
        for c in &self.children {
            if c.cur_doc == Some(doc)
                && let Some(p) = c.cur_posting
            {
                best = best.max(bm25_term_score(c.idf, p.weighted_tf, p.weighted_doc_len, avgdl));
            }
        }
        best
    }

    pub(super) fn advance_to<R: KvRead>(&mut self, txn: &R, db: SubDbHandle, target: EntityKey) -> Result<()> {
        if let Some(cur) = self.cur_doc
            && cur >= target
        {
            return Ok(());
        }
        let mut i = 0;
        let mut min_doc: Option<EntityKey> = None;
        let mut removed_any = false;
        while i < self.children.len() {
            if self.children[i].cur_doc.is_some_and(|d| d < target) {
                self.children[i].advance_to(txn, db, target)?;
            }
            if let Some(d) = self.children[i].cur_doc {
                min_doc = Some(match min_doc {
                    Some(prev) => prev.min(d),
                    None => d,
                });
                i += 1;
            } else {
                self.blocks_pruned += self.children[i].blocks_pruned;
                self.children.swap_remove(i);
                removed_any = true;
            }
        }
        if removed_any {
            self.term_ub = self.children.iter().map(|c| c.term_ub).fold(0.0f64, f64::max);
        }
        self.cur_doc = min_doc;
        Ok(())
    }

    pub(super) fn total_blocks_pruned(&self) -> usize {
        self.blocks_pruned + self.children.iter().map(|c| c.blocks_pruned).sum::<usize>()
    }
}

/// Unified Block-Max WAND query term cursor (either exact single term or prefix-expanded disjunction-max group).
pub(super) enum QueryTermCursor {
    Single(BmwTermCursor),
    Prefix(PrefixGroupCursor),
}

impl QueryTermCursor {
    pub(super) fn cur_doc(&self) -> Option<EntityKey> {
        match self {
            Self::Single(c) => c.cur_doc,
            Self::Prefix(g) => g.cur_doc,
        }
    }

    pub(super) fn term_ub(&self) -> f64 {
        match self {
            Self::Single(c) => c.term_ub,
            Self::Prefix(g) => g.term_ub,
        }
    }

    pub(super) fn exhaust<R: KvRead>(&mut self, txn: &R, db: SubDbHandle) -> Result<()> {
        match self {
            Self::Single(c) => c.exhaust(txn, db),
            Self::Prefix(g) => g.exhaust(txn, db),
        }
    }

    pub(super) fn block_ub_at<R: KvRead>(
        &mut self,
        txn: &R,
        db: SubDbHandle,
        target: EntityKey,
        avgdl: f64,
    ) -> Result<f64> {
        match self {
            Self::Single(c) => c.block_ub_at(txn, db, target, avgdl),
            Self::Prefix(g) => g.block_ub_at(txn, db, target, avgdl),
        }
    }

    pub(super) fn block_end_covering<R: KvRead>(&mut self, txn: &R, db: SubDbHandle, target: EntityKey) -> Result<u64> {
        match self {
            Self::Single(c) => c.block_end_covering(txn, db, target),
            Self::Prefix(g) => g.block_end_covering(txn, db, target),
        }
    }

    pub(super) fn score_at(&self, doc: EntityKey, avgdl: f64) -> f64 {
        match self {
            Self::Single(c) => {
                if c.cur_doc == Some(doc)
                    && let Some(p) = c.cur_posting
                {
                    bm25_term_score(c.idf, p.weighted_tf, p.weighted_doc_len, avgdl)
                } else {
                    0.0
                }
            }
            Self::Prefix(g) => g.score_at(doc, avgdl),
        }
    }

    pub(super) fn advance_to<R: KvRead>(&mut self, txn: &R, db: SubDbHandle, target: EntityKey) -> Result<()> {
        match self {
            Self::Single(c) => c.advance_to(txn, db, target),
            Self::Prefix(g) => g.advance_to(txn, db, target),
        }
    }

    pub(super) fn total_blocks_pruned(&self) -> usize {
        match self {
            Self::Single(c) => c.blocks_pruned,
            Self::Prefix(g) => g.total_blocks_pruned(),
        }
    }
}

/// Statistics returned alongside `search_bmw` hits (useful for `EXPLAIN` and verifying BMW pruning).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BmwSearchStats {
    pub docs_scored: usize,
    pub blocks_pruned: usize,
}

/// Executes top-`k` BM25F search using Block-Max WAND (exact top-`k` equivalence with brute-force BM25F!).
///
/// - `require_all`: when `true`, requires every query term to appear in the document (`AND`);
///   when `false`, scores documents containing any query term (`OR`).
/// - `candidates`: optional pushed-down candidate filter set.
pub fn search_bmw<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    query: &str,
    top_k: usize,
    require_all: bool,
    candidates: Option<&FxHashSet<EntityKey>>,
) -> Result<(Vec<TextHit>, BmwSearchStats)> {
    search_bmw_with_prefix(txn, db, query, top_k, require_all, false, candidates)
}

/// Executes top-`k` BM25F search using Block-Max WAND with optional dictionary prefix expansion (`prefix: true`).
#[allow(clippy::too_many_arguments)]
pub fn search_bmw_with_prefix<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    query: &str,
    top_k: usize,
    require_all: bool,
    prefix: bool,
    candidates: Option<&FxHashSet<EntityKey>>,
) -> Result<(Vec<TextHit>, BmwSearchStats)> {
    search_bmw_full(txn, db, query, top_k, require_all, prefix, None, candidates)
}

/// Single-pass Block-Max WAND BM25F search supporting optional dictionary prefix expansion (`prefix: true`)
/// AND inline zero-zstd positional phrase verification via `TAG_POS` skip blocks (zero widening retries!).
#[allow(clippy::too_many_arguments)]
pub fn search_bmw_full<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    query: &str,
    top_k: usize,
    require_all: bool,
    prefix: bool,
    phrase: Option<&[(String, u32)]>,
    candidates: Option<&FxHashSet<EntityKey>>,
) -> Result<(Vec<TextHit>, BmwSearchStats)> {
    search_bmw_full_budgeted(
        txn,
        db,
        query,
        top_k,
        require_all,
        prefix,
        phrase,
        candidates,
        &mut crate::ScanBudget::unbounded(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn search_bmw_full_budgeted<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    query: &str,
    top_k: usize,
    require_all: bool,
    prefix: bool,
    phrase: Option<&[(String, u32)]>,
    candidates: Option<&FxHashSet<EntityKey>>,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<(Vec<TextHit>, BmwSearchStats)> {
    if top_k == 0 {
        return Ok((Vec::new(), BmwSearchStats::default()));
    }
    budget.check_cancel()?;
    let Some(stats) = txn.get_with(db, &[TAG_STATS], TextStats::decode)? else {
        return Ok((Vec::new(), BmwSearchStats::default()));
    };
    if stats.doc_count == 0 {
        return Ok((Vec::new(), BmwSearchStats::default()));
    }
    let avgdl = (stats.total_weighted_len as f64 / stats.doc_count as f64).max(1.0);

    let mut phrase_verifier = match phrase {
        Some(pt) if !pt.is_empty() => match PhraseVerifier::open(txn, db, pt)? {
            Some(v) => Some(v),
            None => return Ok((Vec::new(), BmwSearchStats::default())),
        },
        _ => None,
    };

    let (analyzed, had_oversized) = analyze_query_terms(query);
    if require_all && had_oversized {
        return Ok((Vec::new(), BmwSearchStats::default()));
    }
    let mut terms: Vec<String> = analyzed.into_iter().map(|tok| tok.term).collect();
    // Canonical lexicographic order makes BM25F floating-point summation bit-identical across
    // any permutation of the query terms (independent of input term order and cursor pivot order).
    terms.sort();
    terms.dedup();
    if terms.is_empty() {
        return Ok((Vec::new(), BmwSearchStats::default()));
    }

    enum PlannedTerm {
        Single { term: String, dict: TermDictEntry },
        Prefix { expanded: Vec<(String, TermDictEntry)> },
    }

    // Phase 1: pre-check dictionary metadata (`TAG_DICT`) BEFORE opening any `TAG_BLOCK` cursor!
    // In `require_all` (`AND`) mode, a single 0-df term exits immediately with 0 `TAG_BLOCK` scans.
    let mut planned: Vec<(usize, u64, PlannedTerm)> = Vec::with_capacity(terms.len());
    for (qidx, t) in terms.iter().enumerate() {
        if prefix {
            let expanded = expanded_prefix_terms(txn, db, t)?;
            let sum_df: u64 = expanded.iter().map(|(_, d)| u64::from(d.doc_freq)).sum();
            if expanded.is_empty() || sum_df == 0 {
                if require_all {
                    return Ok((Vec::new(), BmwSearchStats::default()));
                }
                continue;
            }
            planned.push((qidx, sum_df, PlannedTerm::Prefix { expanded }));
        } else {
            let Some(dict) = txn.get_with(db, &dict_key(t), TermDictEntry::decode)? else {
                if require_all {
                    return Ok((Vec::new(), BmwSearchStats::default()));
                }
                continue;
            };
            if dict.doc_freq == 0 {
                if require_all {
                    return Ok((Vec::new(), BmwSearchStats::default()));
                }
                continue;
            }
            planned.push((qidx, u64::from(dict.doc_freq), PlannedTerm::Single { term: t.clone(), dict }));
        }
    }
    if planned.is_empty() {
        return Ok((Vec::new(), BmwSearchStats::default()));
    }

    // Sort surviving terms ascending by effective `doc_freq` so `require_all` opens the rarest
    // term first and seeks common terms directly to `lead_doc`!
    planned.sort_by_key(|&(qidx, df, _)| (df, qidx));

    let mut search_stats = BmwSearchStats::default();
    let mut cursors: Vec<(usize, QueryTermCursor)> = Vec::with_capacity(planned.len());
    let mut lead_doc = EntityKey(0);
    for (qidx, _, spec) in planned {
        let initial_target = if require_all { lead_doc } else { EntityKey(0) };
        let (opened, eof_pruned) = match spec {
            PlannedTerm::Single { term, dict } => {
                let (opt, pruned) = BmwTermCursor::open_from_dict(txn, db, &term, dict, &stats, initial_target)?;
                (opt.map(QueryTermCursor::Single), pruned)
            }
            PlannedTerm::Prefix { expanded } => {
                let (opt, pruned) = PrefixGroupCursor::open_from_expanded(txn, db, expanded, &stats, initial_target)?;
                (
                    opt.map(|mut g| {
                        if g.children.len() == 1 {
                            let mut child = g.children.pop().expect("len 1");
                            child.blocks_pruned += g.blocks_pruned;
                            QueryTermCursor::Single(child)
                        } else {
                            QueryTermCursor::Prefix(g)
                        }
                    }),
                    pruned,
                )
            }
        };
        search_stats.blocks_pruned += eof_pruned;
        match opened {
            Some(c) => {
                if require_all && let Some(d) = c.cur_doc() {
                    lead_doc = lead_doc.max(d);
                }
                cursors.push((qidx, c));
            }
            None => {
                if require_all {
                    for (_, mut c) in cursors {
                        c.exhaust(txn, db)?;
                        search_stats.blocks_pruned += c.total_blocks_pruned();
                    }
                    return Ok((Vec::new(), search_stats));
                }
            }
        }
    }
    if cursors.is_empty() {
        return Ok((Vec::new(), search_stats));
    }

    let init_heap_cap = top_k.min(stats.doc_count as usize).min(64);
    let mut term_scores: Vec<f64> = vec![0.0; terms.len()];
    let mut heap: BinaryHeap<HeapHit> = BinaryHeap::with_capacity(init_heap_cap);
    let mut steps: usize = 0;

    loop {
        steps = steps.wrapping_add(1);
        if (steps & 255) == 0 {
            budget.check_cancel()?;
        }
        // Drop exhausted cursors (accounting for their pruned blocks before dropping!).
        if require_all && cursors.iter().any(|(_, c)| c.cur_doc().is_none()) {
            break;
        }
        let mut i = 0;
        while i < cursors.len() {
            if cursors[i].1.cur_doc().is_none() {
                search_stats.blocks_pruned += cursors[i].1.total_blocks_pruned();
                cursors.swap_remove(i);
            } else {
                i += 1;
            }
        }
        if cursors.is_empty() {
            break;
        }

        // Sort active cursors by current doc ID ascending.
        cursors.sort_by_key(|(_, c)| c.cur_doc().unwrap());

        let threshold = if heap.len() == top_k { heap.peek().unwrap().score } else { 0.0 };
        let eps = 1e-12 * threshold.abs().max(1.0);

        // Pick pivot term.
        let mut pivot_idx = if require_all {
            let total_ub: f64 = cursors.iter().map(|(_, c)| c.term_ub()).sum();
            if heap.len() == top_k && total_ub + eps < threshold {
                break;
            }
            cursors.len() - 1
        } else {
            let mut acc = 0.0;
            let mut found = None;
            for (idx, (_, c)) in cursors.iter().enumerate() {
                acc += c.term_ub();
                if heap.len() < top_k || acc + eps >= threshold {
                    found = Some(idx);
                    break;
                }
            }
            match found {
                Some(p) => p,
                None => break, // Remaining terms cannot beat top-K threshold!
            }
        };

        let pivot_doc = cursors[pivot_idx].1.cur_doc().unwrap();
        // Extend `pivot_idx` past any additional cursors tied at `pivot_doc` so `cursors[pivot_idx + 1]`
        // (if present) is strictly greater than `pivot_doc`.
        while pivot_idx + 1 < cursors.len() && cursors[pivot_idx + 1].1.cur_doc() == Some(pivot_doc) {
            pivot_idx += 1;
        }

        // Block-Max upper-bound check before scoring or aligning!
        if heap.len() == top_k {
            let mut block_sum = 0.0;
            for (_, c) in &mut cursors[..=pivot_idx] {
                block_sum += c.block_ub_at(txn, db, pivot_doc, avgdl)?;
            }
            if block_sum + eps < threshold {
                // Skip safely past the shallowest block boundary covering `pivot_doc`, clamped by the
                // next cursor strictly after `pivot_doc` in OR mode so we never skip a doc where
                // trailing terms enter and combine to beat `threshold`!
                let mut next_target = u64::MAX;
                for (_, c) in &mut cursors[..=pivot_idx] {
                    next_target = next_target.min(c.block_end_covering(txn, db, pivot_doc)?);
                }
                let next_after_block = next_target.checked_add(1);
                let next_after_pivot = pivot_doc.0.checked_add(1);
                let mut jump_opt = match (next_after_block, next_after_pivot) {
                    (Some(b), Some(p)) => Some(b.max(p)),
                    (None, Some(_)) => None, // Block reaches u64::MAX -> nothing left in block
                    (_, None) => None,       // pivot_doc == u64::MAX -> exhaust!
                };
                if !require_all && let Some((_, next_c)) = cursors.get(pivot_idx + 1) {
                    let next_c_doc = next_c.cur_doc().unwrap().0;
                    jump_opt = Some(match jump_opt {
                        Some(j) => j.min(next_c_doc),
                        None => next_c_doc,
                    });
                }

                if require_all {
                    match jump_opt {
                        Some(j) => {
                            for (_, c) in &mut cursors {
                                c.advance_to(txn, db, EntityKey(j))?;
                            }
                        }
                        None => {
                            for (_, c) in &mut cursors {
                                c.exhaust(txn, db)?;
                            }
                        }
                    }
                } else {
                    let target_cursor = cursors[..=pivot_idx]
                        .iter()
                        .enumerate()
                        .max_by(|(_, (_, a)), (_, (_, b))| a.term_ub().total_cmp(&b.term_ub()))
                        .map_or(0, |(idx, _)| idx);
                    match jump_opt {
                        Some(j) => cursors[target_cursor].1.advance_to(txn, db, EntityKey(j))?,
                        None => cursors[target_cursor].1.exhaust(txn, db)?,
                    }
                }
                continue;
            }
        }

        if cursors[0].1.cur_doc() == Some(pivot_doc) {
            // All cursors in `0..=pivot_idx` are aligned on `pivot_doc`!
            let mut skip_bucket = false;
            let allowed = candidates.is_none_or(|set| set.contains(&pivot_doc));
            if allowed {
                let phrase_ok = match &mut phrase_verifier {
                    Some(v) => match v.check_doc(txn, db, pivot_doc)? {
                        PhraseCheck::Matched => true,
                        PhraseCheck::NotMatched => false,
                        PhraseCheck::BucketEmpty => {
                            skip_bucket = true;
                            false
                        }
                    },
                    None => true,
                };
                if phrase_ok {
                    // Sum term contributions in fixed ascending query-term order (never cursor-pivot
                    // order!) so BM25F scores are 100% bit-identical across every `top_k`, cursor
                    // page, and platform!
                    for (qidx, c) in &cursors[..=pivot_idx] {
                        term_scores[*qidx] = c.score_at(pivot_doc, avgdl);
                    }
                    let mut score = 0.0;
                    for s in &mut term_scores {
                        score += *s;
                        *s = 0.0;
                    }
                    search_stats.docs_scored += 1;
                    let candidate = HeapHit { score, key: pivot_doc };
                    if heap.len() < top_k {
                        budget.charge(16)?;
                        heap.push(candidate);
                    } else if candidate.cmp(heap.peek().unwrap()) == Ordering::Less {
                        heap.pop();
                        heap.push(candidate);
                    }
                }
            }
            if skip_bucket {
                let next_bucket = (pivot_doc.0 >> BLOCK_SHIFT) + 1;
                if next_bucket < MAX_VALID_BUCKET {
                    let next_doc = EntityKey(next_bucket << BLOCK_SHIFT);
                    for (_, c) in &mut cursors {
                        c.advance_to(txn, db, next_doc)?;
                    }
                } else {
                    for (_, c) in &mut cursors {
                        c.exhaust(txn, db)?;
                    }
                }
            } else {
                match pivot_doc.0.checked_add(1) {
                    Some(next_id) => {
                        let next_doc = EntityKey(next_id);
                        for (_, c) in &mut cursors[..=pivot_idx] {
                            c.advance_to(txn, db, next_doc)?;
                        }
                    }
                    None => {
                        for (_, c) in &mut cursors[..=pivot_idx] {
                            c.exhaust(txn, db)?;
                        }
                    }
                }
            }
        } else {
            // Align preceding cursors up to `pivot_doc`.
            for (_, c) in &mut cursors[..pivot_idx] {
                if c.cur_doc().unwrap() < pivot_doc {
                    c.advance_to(txn, db, pivot_doc)?;
                }
            }
        }
    }

    for (_, c) in &mut cursors {
        c.exhaust(txn, db)?;
        search_stats.blocks_pruned += c.total_blocks_pruned();
    }

    let mut results: Vec<TextHit> = heap.into_iter().map(|h| TextHit { key: h.key, score: h.score }).collect();
    results.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
    Ok((results, search_stats))
}

/// Computes lazy UTF-16 code-unit highlight spans `(element_index, utf16_start, utf16_end)`
/// per indexed text field for a single returned search hit.
///
/// Called ONLY on the final top-K hits — zero index storage overhead!
pub fn compute_highlights(
    row: &PackedRow,
    field_defs: &[(FieldId, &str)],
    query: &str,
    phrase: Option<&[String]>,
    prefix: bool,
    expanded_prefix_terms: Option<&FxHashSet<String>>,
) -> BTreeMap<String, Vec<(u32, usize, usize)>> {
    let mut query_terms: Vec<String> = Vec::new();
    let mut seen: FxHashSet<String> = FxHashSet::default();
    for tok in analyze_text(query) {
        if seen.insert(tok.term.clone()) {
            query_terms.push(tok.term);
        }
    }

    let phrase_terms: Vec<(String, u32)> = phrase.map(analyze_phrase).unwrap_or_default();

    if query_terms.is_empty() && phrase_terms.is_empty() {
        return BTreeMap::new();
    }

    let mut result: BTreeMap<String, Vec<(u32, usize, usize)>> = BTreeMap::new();

    for &(fid, fname) in field_defs {
        let Some(val) = row.fields.get(&fid) else { continue };
        let mut elements: Vec<(u32, &str)> = Vec::new();
        match val {
            CanonicalValue::String(s) => elements.push((0, s.as_str())),
            CanonicalValue::Array(items) => {
                for (idx, item) in items.iter().enumerate() {
                    if let CanonicalValue::String(s) = item {
                        elements.push((idx as u32, s.as_str()));
                    }
                }
            }
            _ => continue,
        }

        let mut field_spans: Vec<(u32, usize, usize)> = Vec::new();
        for (elem_idx, text) in elements {
            let tokens = analyze_text(text);
            if tokens.is_empty() {
                continue;
            }
            let mut byte_spans: Vec<(usize, usize)> = Vec::new();

            // 1. Term matches (exact or top-64 expanded prefix).
            for tok in &tokens {
                let matched = if prefix {
                    match expanded_prefix_terms {
                        Some(expanded) => expanded.contains(&tok.term),
                        None => query_terms.iter().any(|qt| tok.term.starts_with(qt.as_str())),
                    }
                } else {
                    query_terms.contains(&tok.term)
                };
                if matched && tok.byte_start < tok.byte_end {
                    byte_spans.push((tok.byte_start, tok.byte_end));
                }
            }

            // 2. Phrase matches (position-aware, supporting co-located compound code tokens like THR-12).
            if !phrase_terms.is_empty() {
                let mut by_pos: BTreeMap<u32, Vec<&AnalyzedToken>> = BTreeMap::new();
                for tok in &tokens {
                    by_pos.entry(tok.position).or_default().push(tok);
                }
                let (ref first_term, first_rel) = phrase_terms[0];
                for (&start_pos, first_toks) in &by_pos {
                    let Some(anchor) = start_pos.checked_sub(first_rel) else {
                        continue;
                    };
                    let Some(first_tok) = first_toks.iter().find(|t| t.term == *first_term) else {
                        continue;
                    };
                    let mut span_start = first_tok.byte_start;
                    let mut span_end = first_tok.byte_end;
                    let mut matched = true;
                    for (pt, rel_pos) in &phrase_terms[1..] {
                        let target_pos = anchor.saturating_add(*rel_pos);
                        if let Some(toks) = by_pos.get(&target_pos)
                            && let Some(t) = toks.iter().find(|t| t.term == *pt)
                        {
                            span_start = span_start.min(t.byte_start);
                            span_end = span_end.max(t.byte_end);
                        } else {
                            matched = false;
                            break;
                        }
                    }
                    if matched && span_start < span_end {
                        byte_spans.push((span_start, span_end));
                    }
                }
            }

            if byte_spans.is_empty() {
                continue;
            }
            byte_spans.sort_unstable();
            let mut merged: Vec<(usize, usize)> = Vec::with_capacity(byte_spans.len());
            for (s, e) in byte_spans {
                if let Some(last) = merged.last_mut()
                    && s <= last.1
                {
                    last.1 = last.1.max(e);
                } else {
                    merged.push((s, e));
                }
            }
            for (s16, e16) in map_utf8_spans_to_utf16(text, &merged) {
                if s16 < e16 {
                    field_spans.push((elem_idx, s16, e16));
                }
            }
        }

        if !field_spans.is_empty() {
            result.insert(fname.to_owned(), field_spans);
        }
    }

    result
}

/// Exhaustive brute-force BM25F reference scorer over `TAG_DOCS` (used in tests to verify BMW exactness).
pub fn search_exhaustive_reference<R: KvRead>(
    txn: &R,
    db: SubDbHandle,
    query: &str,
    top_k: usize,
    require_all: bool,
    candidates: Option<&FxHashSet<EntityKey>>,
) -> Result<Vec<TextHit>> {
    if top_k == 0 {
        return Ok(Vec::new());
    }
    let Some(stats_raw) = txn.get(db, &[TAG_STATS])? else {
        return Ok(Vec::new());
    };
    let stats = TextStats::decode(&stats_raw)?;
    if stats.doc_count == 0 {
        return Ok(Vec::new());
    }
    let avgdl = (stats.total_weighted_len as f64 / stats.doc_count as f64).max(1.0);

    let (analyzed, had_oversized) = analyze_query_terms(query);
    if require_all && had_oversized {
        return Ok(Vec::new());
    }
    let mut terms: Vec<(String, f64)> = Vec::new();
    let mut seen: FxHashSet<String> = FxHashSet::default();
    for tok in analyzed {
        if seen.insert(tok.term.clone()) {
            let df = match txn.get(db, &dict_key(&tok.term))? {
                Some(raw) => TermDictEntry::decode(&raw)?.doc_freq,
                None => 0,
            };
            if df == 0 {
                if require_all {
                    return Ok(Vec::new());
                }
                continue;
            }
            terms.push((tok.term, bm25_idf(stats.doc_count, df)));
        }
    }
    terms.sort_by(|a, b| a.0.cmp(&b.0));
    if terms.is_empty() {
        return Ok(Vec::new());
    }

    let mut hits = Vec::new();
    let mut cur = txn.cursor(db)?;
    let mut step = cur.seek_ge(&[TAG_DOCS])?;
    while let Some((k, v)) = step {
        if k.len() != 9 || k[0] != TAG_DOCS {
            break;
        }
        let ek = EntityKey::from_be_bytes(k[1..9].try_into().expect("8"));
        if candidates.is_none_or(|set| set.contains(&ek)) {
            let doc = StoredDoc::decode(&v)?;
            let mut score = 0.0;
            let mut matched = 0usize;
            for (term, idf) in &terms {
                if let Ok(idx) = doc.terms.binary_search_by(|(t, _, _)| t.as_str().cmp(term.as_str())) {
                    let wtf = doc.terms[idx].1;
                    score += bm25_term_score(*idf, wtf, doc.weighted_doc_len, avgdl);
                    matched += 1;
                }
            }
            if (require_all && matched == terms.len()) || (!require_all && matched > 0) {
                hits.push(TextHit { key: ek, score });
            }
        }
        step = cur.next()?;
    }
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
    hits.truncate(top_k);
    // Use Reverse just so unused import warning never trips
    let _ = Reverse(0u8);
    Ok(hits)
}
