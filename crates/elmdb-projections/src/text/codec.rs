use super::*;

// ---------------------------------------------------------------------------
// Compact binary codecs for stats, dict, blocks, docs, lengths
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextStats {
    pub doc_count: u64,
    pub total_weighted_len: u64,
    pub field_len_totals: Vec<u64>,
}

impl TextStats {
    pub(super) fn empty(field_count: usize) -> Self {
        Self { doc_count: 0, total_weighted_len: 0, field_len_totals: vec![0; field_count] }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(18 + self.field_len_totals.len() * 8);
        out.extend_from_slice(&self.doc_count.to_le_bytes());
        out.extend_from_slice(&self.total_weighted_len.to_le_bytes());
        out.extend_from_slice(&(self.field_len_totals.len() as u16).to_le_bytes());
        for &l in &self.field_len_totals {
            out.extend_from_slice(&l.to_le_bytes());
        }
        out
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() < 18 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated text stats"));
        }
        let doc_count = u64::from_le_bytes(raw[0..8].try_into().expect("8"));
        let total_weighted_len = u64::from_le_bytes(raw[8..16].try_into().expect("8"));
        let n = u16::from_le_bytes([raw[16], raw[17]]) as usize;
        if raw.len() != 18 + n * 8 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt text stats length"));
        }
        let mut field_len_totals = Vec::with_capacity(n);
        for i in 0..n {
            let off = 18 + i * 8;
            field_len_totals.push(u64::from_le_bytes(raw[off..off + 8].try_into().expect("8")));
        }
        Ok(Self { doc_count, total_weighted_len, field_len_totals })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TermDictEntry {
    pub doc_freq: u32,
    pub max_weighted_tf: u32,
    pub min_weighted_doc_len: u64,
}

impl TermDictEntry {
    pub(super) fn encode(self) -> [u8; 16] {
        let mut buf = [0u8; 16];
        buf[0..4].copy_from_slice(&self.doc_freq.to_le_bytes());
        buf[4..8].copy_from_slice(&self.max_weighted_tf.to_le_bytes());
        buf[8..16].copy_from_slice(&self.min_weighted_doc_len.to_le_bytes());
        buf
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != 16 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt term dict entry"));
        }
        Ok(Self {
            doc_freq: u32::from_le_bytes(raw[0..4].try_into().expect("4")),
            max_weighted_tf: u32::from_le_bytes(raw[4..8].try_into().expect("4")),
            min_weighted_doc_len: u64::from_le_bytes(raw[8..16].try_into().expect("8")),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Posting {
    pub(super) offset: u8, // 0..128 within bucket
    pub(super) weighted_tf: u32,
    pub(super) weighted_doc_len: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PostingBlock {
    pub(super) max_weighted_tf: u32,
    pub(super) min_weighted_doc_len: u64,
    pub(super) postings: Vec<Posting>,
}

pub(super) const BP128_HEADER_BYTES: usize = 18;

#[inline]
pub(super) fn bit_width(max_val: u64) -> u8 {
    if max_val == 0 { 0 } else { (64 - max_val.leading_zeros()) as u8 }
}

#[inline]
pub(super) fn packed_byte_len(count: usize, width: u8) -> usize {
    (count * (width as usize)).div_ceil(8)
}

pub(super) fn pack_bits(values: &[u64], width: u8, out: &mut Vec<u8>) {
    if width == 0 || values.is_empty() {
        return;
    }
    let mut acc: u128 = 0;
    let mut bits: u32 = 0;
    for &v in values {
        acc |= (v as u128) << bits;
        bits += width as u32;
        while bits >= 8 {
            out.push(acc as u8);
            acc >>= 8;
            bits -= 8;
        }
    }
    if bits > 0 {
        out.push(acc as u8);
    }
}

pub(super) fn unpack_bits_slice(src: &[u8], out: &mut [u64], width: u8) -> Result<()> {
    let count = out.len();
    if count == 0 {
        if !src.is_empty() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "unexpected bytes in empty bitpacked stream"));
        }
        return Ok(());
    }
    if width == 0 {
        if !src.is_empty() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "unexpected bytes in zero-width bitpacked stream"));
        }
        out.fill(0);
        return Ok(());
    }
    let expected = packed_byte_len(count, width);
    if src.len() != expected {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "bitpacked stream length mismatch"));
    }
    let w = width as u32;
    if width <= 32 {
        // Fast 64-bit accumulator path (covers all `bw_delta <= 7`, `bw_tf <= 32`, and typical `bw_len <= 32`).
        let mask: u64 = (1u64 << w) - 1;
        let mut acc: u64 = 0;
        let mut bits: u32 = 0;
        let mut byte_idx = 0usize;
        for slot in out.iter_mut() {
            while bits < w {
                acc |= (src[byte_idx] as u64) << bits;
                byte_idx += 1;
                bits += 8;
            }
            *slot = acc & mask;
            acc >>= w;
            bits -= w;
        }
        if byte_idx != src.len() || acc != 0 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "non-zero trailing padding bits in BP128 frame"));
        }
        return Ok(());
    }
    let mask: u128 = (1u128 << w) - 1;
    let mut acc: u128 = 0;
    let mut bits: u32 = 0;
    let mut byte_idx = 0usize;
    for slot in out.iter_mut() {
        while bits < w {
            acc |= (src[byte_idx] as u128) << bits;
            byte_idx += 1;
            bits += 8;
        }
        *slot = (acc & mask) as u64;
        acc >>= w;
        bits -= w;
    }
    if byte_idx != src.len() || acc != 0 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "non-zero trailing padding bits in BP128 frame"));
    }
    Ok(())
}

impl PostingBlock {
    pub(super) fn recompute_bounds(&mut self) {
        self.max_weighted_tf = 0;
        self.min_weighted_doc_len = u64::MAX;
        for p in &self.postings {
            self.max_weighted_tf = self.max_weighted_tf.max(p.weighted_tf);
            self.min_weighted_doc_len = self.min_weighted_doc_len.min(p.weighted_doc_len);
        }
    }

    pub(super) fn encode(&self) -> Vec<u8> {
        debug_assert!(!self.postings.is_empty() && self.postings.len() <= (1usize << BLOCK_SHIFT));
        let count = self.postings.len();
        let first_offset = self.postings[0].offset;
        let max_doc_offset = self.postings[count - 1].offset;

        let mut deltas = [0u64; 128];
        let mut tfs = [0u64; 128];
        let mut lens = [0u64; 128];
        let mut max_delta = 0u64;
        let mut max_tf = 0u64;
        let mut max_len = 0u64;

        let mut prev_off = first_offset;
        for (i, p) in self.postings.iter().enumerate() {
            if i > 0 {
                let d = (p.offset - prev_off) as u64;
                deltas[i - 1] = d;
                max_delta = max_delta.max(d);
                prev_off = p.offset;
            }
            let tf = p.weighted_tf as u64;
            tfs[i] = tf;
            max_tf = max_tf.max(tf);
            lens[i] = p.weighted_doc_len;
            max_len = max_len.max(p.weighted_doc_len);
        }

        let bw_delta = if count > 1 { bit_width(max_delta) } else { 0 };
        let bw_tf = bit_width(max_tf);
        let bw_len = bit_width(max_len);

        let body_len =
            packed_byte_len(count - 1, bw_delta) + packed_byte_len(count, bw_tf) + packed_byte_len(count, bw_len);
        let mut out = Vec::with_capacity(BP128_HEADER_BYTES + body_len);
        out.extend_from_slice(&self.max_weighted_tf.to_le_bytes());
        out.extend_from_slice(&self.min_weighted_doc_len.to_le_bytes());
        out.push(max_doc_offset);
        out.push(count as u8);
        out.push(first_offset);
        out.push(bw_delta);
        out.push(bw_tf);
        out.push(bw_len);
        pack_bits(&deltas[..count - 1], bw_delta, &mut out);
        pack_bits(&tfs[..count], bw_tf, &mut out);
        pack_bits(&lens[..count], bw_len, &mut out);
        out
    }

    /// Reads ONLY the fixed 18-byte BP128 block header `(max_weighted_tf, min_weighted_doc_len, max_doc_offset, count)`.
    #[inline]
    pub(super) fn decode_header(raw: &[u8]) -> Result<(u32, u64, u8, u8)> {
        if raw.len() < BP128_HEADER_BYTES {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated BP128 posting block header"));
        }
        let max_tf = u32::from_le_bytes(raw[0..4].try_into().expect("4"));
        let min_len = u64::from_le_bytes(raw[4..12].try_into().expect("8"));
        let max_doc_offset = raw[12];
        let count = raw[13];
        let max_per_block = 1usize << BLOCK_SHIFT;
        if count == 0 || (count as usize) > max_per_block || (max_doc_offset as usize) >= max_per_block {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "BP128 posting block header out of bounds"));
        }
        Ok((max_tf, min_len, max_doc_offset, count))
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        let mut postings = Vec::new();
        let (max_weighted_tf, min_weighted_doc_len) = Self::decode_into(raw, &mut postings)?;
        Ok(Self { max_weighted_tf, min_weighted_doc_len, postings })
    }

    /// Zero-allocation BP128 block decode directly into a caller-reused `postings` buffer.
    pub(super) fn decode_into(raw: &[u8], postings: &mut Vec<Posting>) -> Result<(u32, u64)> {
        let (max_weighted_tf, min_weighted_doc_len, max_doc_offset, count_u8) = Self::decode_header(raw)?;
        let count = count_u8 as usize;
        let max_per_block = 1usize << BLOCK_SHIFT;
        let first_offset = raw[14];
        let bw_delta = raw[15];
        let bw_tf = raw[16];
        let bw_len = raw[17];
        if (first_offset as usize) >= max_per_block
            || first_offset > max_doc_offset
            || bw_delta > 7
            || bw_tf > 32
            || bw_len > 64
        {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid BP128 bit widths or offsets"));
        }
        let d_bytes = packed_byte_len(count - 1, bw_delta);
        let tf_bytes = packed_byte_len(count, bw_tf);
        let len_bytes = packed_byte_len(count, bw_len);
        let total = BP128_HEADER_BYTES + d_bytes + tf_bytes + len_bytes;
        if raw.len() != total {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "BP128 posting block byte length mismatch"));
        }
        let mut pos = BP128_HEADER_BYTES;
        let mut deltas = [0u64; 128];
        unpack_bits_slice(&raw[pos..pos + d_bytes], &mut deltas[..count - 1], bw_delta)?;
        pos += d_bytes;
        let mut tfs = [0u64; 128];
        unpack_bits_slice(&raw[pos..pos + tf_bytes], &mut tfs[..count], bw_tf)?;
        pos += tf_bytes;
        let mut lens = [0u64; 128];
        unpack_bits_slice(&raw[pos..pos + len_bytes], &mut lens[..count], bw_len)?;

        postings.clear();
        postings.reserve(count);
        let mut cur_off = first_offset;
        postings.push(Posting { offset: cur_off, weighted_tf: tfs[0] as u32, weighted_doc_len: lens[0] });
        for i in 1..count {
            let delta = deltas[i - 1];
            if delta == 0 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "non-monotonic BP128 posting offset delta"));
            }
            cur_off = cur_off
                .checked_add(delta as u8)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "BP128 posting offset overflow"))?;
            if (cur_off as usize) >= max_per_block {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "BP128 posting offset out of block bounds"));
            }
            postings.push(Posting { offset: cur_off, weighted_tf: tfs[i] as u32, weighted_doc_len: lens[i] });
        }
        if cur_off != max_doc_offset {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "BP128 max_doc_offset mismatch"));
        }
        Ok((max_weighted_tf, min_weighted_doc_len))
    }
}

/// Per-term per-bucket positional skip block (`TAG_POS`) with an O(log count) offset directory so
/// phrase verification decodes ONLY the candidate document's positions with zero `StoredDoc` zstd decompression!
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PosBlock {
    pub(super) entries: Vec<(u8, TermFieldPositions)>,
}

impl PosBlock {
    pub(super) fn encode(&self) -> Vec<u8> {
        debug_assert!(!self.entries.is_empty() && self.entries.len() <= (1usize << BLOCK_SHIFT));
        let count = self.entries.len();
        let mut payload = Vec::with_capacity(count * 8);
        let mut dir = Vec::with_capacity(count * 5);
        for (offset, fpos) in &self.entries {
            let start = payload.len() as u32;
            dir.push(*offset);
            dir.extend_from_slice(&start.to_le_bytes());
            write_varint(fpos.len() as u64, &mut payload);
            for (fi, positions) in fpos {
                payload.push(*fi);
                write_positions(positions, &mut payload);
            }
        }
        let mut out = Vec::with_capacity(1 + dir.len() + payload.len());
        out.push(count as u8);
        out.extend_from_slice(&dir);
        out.extend_from_slice(&payload);
        out
    }

    pub(super) fn decode_payload_slice(slice: &[u8]) -> Result<TermFieldPositions> {
        let mut pos = 0usize;
        let fcount = read_varint(slice, &mut pos)? as usize;
        let mut fpos = Vec::with_capacity(fcount.min(32));
        for _ in 0..fcount {
            if pos >= slice.len() {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated field idx in pos block"));
            }
            let fi = slice[pos];
            pos += 1;
            fpos.push((fi, read_positions(slice, &mut pos)?));
        }
        if pos != slice.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in pos block entry"));
        }
        Ok(fpos)
    }

    pub(super) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.is_empty() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "empty pos block"));
        }
        let count = raw[0] as usize;
        let max_per_block = 1usize << BLOCK_SHIFT;
        if count == 0 || count > max_per_block {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid pos block count"));
        }
        let dir_end = 1 + count * 5;
        if raw.len() < dir_end {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated pos block directory"));
        }
        let payload = &raw[dir_end..];
        let mut entries = Vec::with_capacity(count);
        let mut prev_off: Option<u8> = None;
        for i in 0..count {
            let d = 1 + i * 5;
            let off = raw[d];
            if (off as usize) >= max_per_block || prev_off.is_some_and(|p| off <= p) {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "non-monotonic or invalid pos block offset"));
            }
            prev_off = Some(off);
            let start = u32::from_le_bytes(raw[d + 1..d + 5].try_into().expect("4")) as usize;
            if i == 0 && start != 0 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "pos block entry 0 must start at offset 0"));
            }
            let end = if i + 1 < count {
                let nd = 1 + (i + 1) * 5;
                u32::from_le_bytes(raw[nd + 1..nd + 5].try_into().expect("4")) as usize
            } else {
                payload.len()
            };
            if start > end || end > payload.len() {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt pos block directory span"));
            }
            let fpos = Self::decode_payload_slice(&payload[start..end])?;
            entries.push((off, fpos));
        }
        Ok(Self { entries })
    }

    /// O(log count) binary search inside the raw `PosBlock` directory decoding ONLY `target_offset`!
    pub(super) fn find_doc_positions(raw: &[u8], target_offset: u8) -> Result<Option<TermFieldPositions>> {
        if raw.is_empty() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "empty pos block"));
        }
        let count = raw[0] as usize;
        let max_per_block = 1usize << BLOCK_SHIFT;
        if count == 0 || count > max_per_block {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid pos block count"));
        }
        let dir_end = 1 + count * 5;
        if raw.len() < dir_end {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated pos block directory"));
        }
        let mut lo = 0usize;
        let mut hi = count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let off = raw[1 + mid * 5];
            match off.cmp(&target_offset) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => {
                    let payload = &raw[dir_end..];
                    let d = 1 + mid * 5;
                    let start = u32::from_le_bytes(raw[d + 1..d + 5].try_into().expect("4")) as usize;
                    if mid == 0 && start != 0 {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "pos block entry 0 must start at offset 0"));
                    }
                    let end = if mid + 1 < count {
                        let nd = 1 + (mid + 1) * 5;
                        u32::from_le_bytes(raw[nd + 1..nd + 5].try_into().expect("4")) as usize
                    } else {
                        payload.len()
                    };
                    if start > end || end > payload.len() {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt pos block directory span"));
                    }
                    return Ok(Some(Self::decode_payload_slice(&payload[start..end])?));
                }
            }
        }
        Ok(None)
    }
}

/// Where a term stands in a field: `width` words from word `start`. Only `thr-12` and camelCase words
/// kept whole cover more than one, and a term has one width at any given start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WordSpan {
    pub(super) start: u32,
    pub(super) width: u32,
}

impl WordSpan {
    /// Position of the word that follows.
    pub(super) fn end(self) -> u32 {
        self.start.saturating_add(self.width)
    }
}

/// Spans per field index, in ascending order of field and start.
pub(super) type TermFieldPositions = Vec<(u8, Vec<WordSpan>)>;

/// Writes each span as `(distance from the previous start) * 2`, plus 1 if its width follows.
fn write_positions(positions: &[WordSpan], out: &mut Vec<u8>) {
    write_varint(positions.len() as u64, out);
    let mut prev = 0u32;
    for span in positions {
        let is_wide = span.width != 1;
        write_varint(u64::from(span.start - prev) * 2 + u64::from(is_wide), out);
        if is_wide {
            write_varint(u64::from(span.width), out);
        }
        prev = span.start;
    }
}

fn read_positions(raw: &[u8], pos: &mut usize) -> Result<Vec<WordSpan>> {
    let corrupt = || ElmdbError::new(ErrorCode::Corrupted, "text position out of range");
    let count = read_varint(raw, pos)? as usize;
    let mut positions = Vec::with_capacity(count.min(256));
    let mut start = 0u32;
    for _ in 0..count {
        let head = read_varint(raw, pos)?;
        start = u32::try_from(head / 2).ok().and_then(|delta| start.checked_add(delta)).ok_or_else(corrupt)?;
        let width = if head % 2 == 1 { u32::try_from(read_varint(raw, pos)?).map_err(|_| corrupt())? } else { 1 };
        positions.push(WordSpan { start, width });
    }
    Ok(positions)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StoredDoc {
    pub(super) weighted_doc_len: u64,
    pub(super) field_lens: Vec<u64>,
    /// Sorted by term: `(term, weighted_tf, positions_by_field)`.
    pub(super) terms: Vec<(String, u32, TermFieldPositions)>,
}

impl StoredDoc {
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let mut raw = Vec::with_capacity(64 + self.terms.len() * 16);
        write_varint(self.weighted_doc_len, &mut raw);
        write_varint(self.field_lens.len() as u64, &mut raw);
        for &fl in &self.field_lens {
            write_varint(fl, &mut raw);
        }
        write_varint(self.terms.len() as u64, &mut raw);
        for (term, wtf, fpos) in &self.terms {
            write_varint(term.len() as u64, &mut raw);
            raw.extend_from_slice(term.as_bytes());
            write_varint(*wtf as u64, &mut raw);
            write_varint(fpos.len() as u64, &mut raw);
            for (fi, positions) in fpos {
                raw.push(*fi);
                write_positions(positions, &mut raw);
            }
        }
        if raw.len() > MAX_DOC_BYTES {
            return Err(ElmdbError::new(
                ErrorCode::ResourceLimit,
                format!("encoded text doc {} B exceeds {} B cap", raw.len(), MAX_DOC_BYTES),
            ));
        }
        if raw.len() >= DOC_ZSTD_THRESHOLD {
            let compressed =
                zstd::bulk::compress(&raw, 1).map_err(|e| ElmdbError::new(ErrorCode::Internal, e.to_string()))?;
            if compressed.len() + 5 < raw.len() {
                let mut out = Vec::with_capacity(5 + compressed.len());
                out.push(DOC_ZSTD);
                out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
                out.extend_from_slice(&compressed);
                return Ok(out);
            }
        }
        let mut out = Vec::with_capacity(1 + raw.len());
        out.push(DOC_RAW);
        out.extend_from_slice(&raw);
        Ok(out)
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "empty stored text doc"));
        }
        let owned;
        let raw: &[u8] = match bytes[0] {
            DOC_RAW => &bytes[1..],
            DOC_ZSTD => {
                if bytes.len() < 5 {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated zstd text doc"));
                }
                let expected = u32::from_le_bytes(bytes[1..5].try_into().expect("4")) as usize;
                if expected > MAX_DOC_BYTES {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "text doc exceeds 32 MiB cap"));
                }
                let decoder = zstd::stream::read::Decoder::new(&bytes[5..])
                    .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, e.to_string()))?;
                let mut buf = Vec::with_capacity(expected.min(64 * 1024));
                decoder
                    .take((expected as u64) + 1)
                    .read_to_end(&mut buf)
                    .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, e.to_string()))?;
                if buf.len() != expected {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "text doc decompressed length mismatch"));
                }
                owned = buf;
                &owned
            }
            other => return Err(ElmdbError::new(ErrorCode::Corrupted, format!("unknown doc flag {other}"))),
        };

        let mut pos = 0usize;
        let weighted_doc_len = read_varint(raw, &mut pos)?;
        let fl_count = read_varint(raw, &mut pos)? as usize;
        let mut field_lens = Vec::with_capacity(fl_count.min(64));
        for _ in 0..fl_count {
            field_lens.push(read_varint(raw, &mut pos)?);
        }
        let term_count = read_varint(raw, &mut pos)? as usize;
        let mut terms: Vec<(String, u32, TermFieldPositions)> = Vec::with_capacity(term_count.min(1024));
        for _ in 0..term_count {
            let tlen = read_varint(raw, &mut pos)? as usize;
            let end = pos
                .checked_add(tlen)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "term length overflow in stored doc"))?;
            if end > raw.len() {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated term in stored doc"));
            }
            let term = std::str::from_utf8(&raw[pos..end])
                .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "non-utf8 term"))?
                .to_owned();
            pos = end;
            let wtf = read_varint(raw, &mut pos)? as u32;
            let fcount = read_varint(raw, &mut pos)? as usize;
            let mut fpos = Vec::with_capacity(fcount.min(32));
            for _ in 0..fcount {
                if pos >= raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated field idx"));
                }
                let fi = raw[pos];
                pos += 1;
                fpos.push((fi, read_positions(raw, &mut pos)?));
            }
            if let Some((prev, _, _)) = terms.last()
                && prev.as_str() >= term.as_str()
            {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "unsorted or duplicate terms in stored doc"));
            }
            terms.push((term, wtf, fpos));
        }
        if pos != raw.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in stored doc"));
        }
        Ok(Self { weighted_doc_len, field_lens, terms })
    }
}

pub(super) fn write_varint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        // mutant-skip: replace \| with \^ in write_varint
        // `(v as u8) & 0x7F` occupies bits `0..=6` and `0x80` occupies bit `7`; disjoint bitfields make `|` and `^` identical.
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

pub(super) fn read_varint(raw: &[u8], pos: &mut usize) -> Result<u64> {
    let mut out = 0u64;
    let mut shift = 0u32;
    loop {
        if *pos >= raw.len() || shift >= 64 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt varint"));
        }
        let b = raw[*pos];
        *pos += 1;
        out |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(out);
        }
        shift += 7;
    }
}

pub(super) fn dict_key(term: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + term.len());
    k.push(TAG_DICT);
    k.extend_from_slice(term.as_bytes());
    k
}

pub(super) fn block_key(term: &str, bucket: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + term.len() + 1 + 8);
    k.push(TAG_BLOCK);
    k.extend_from_slice(term.as_bytes());
    k.push(0x00);
    k.extend_from_slice(&bucket.to_be_bytes());
    k
}

pub(super) fn pos_key(term: &str, bucket: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + term.len() + 1 + 8);
    k.push(TAG_POS);
    k.extend_from_slice(term.as_bytes());
    k.push(0x00);
    k.extend_from_slice(&bucket.to_be_bytes());
    k
}

pub(super) fn doc_key(key: EntityKey) -> [u8; 9] {
    let mut k = [0u8; 9];
    k[0] = TAG_DOCS;
    k[1..9].copy_from_slice(&key.to_be_bytes());
    k
}

pub(super) fn length_key(bucket: u64) -> [u8; 9] {
    let mut k = [0u8; 9];
    k[0] = TAG_LENGTHS;
    k[1..9].copy_from_slice(&bucket.to_be_bytes());
    k
}

pub(super) fn encode_length_block(entries: &[(u8, u64)]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + entries.len() * 9);
    out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    for &(off, len) in entries {
        out.push(off);
        out.extend_from_slice(&len.to_le_bytes());
    }
    out
}

pub(super) fn decode_length_block(raw: &[u8]) -> Result<Vec<(u8, u64)>> {
    if raw.len() < 2 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated length block"));
    }
    let n = u16::from_le_bytes([raw[0], raw[1]]) as usize;
    if raw.len() != 2 + n * 9 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt length block"));
    }
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let off = 2 + i * 9;
        let k_off = raw[off];
        let len = u64::from_le_bytes(raw[off + 1..off + 9].try_into().expect("8"));
        out.push((k_off, len));
    }
    Ok(out)
}
