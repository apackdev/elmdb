use super::*;

/// Maximum total byte length of a `TAG_MAIN` covering value.
///
/// Hardwood stores leaf values inline up to `page_size / 4` (`1,024 B` at 4 KiB pages); capping
/// covering values at `900 B` guarantees zero overflow-page spills on both writes and scans.
pub const COVERING_INLINE_LIMIT: usize = 900;

/// Set in every covering value, so that a byte of zeros is never taken for one.
pub(super) const COVERING_FLAG_ENTRY: u8 = 0x01;
pub(super) const COVERING_FLAG_HAS_DEFERRED: u8 = 0x02;
pub(super) const COVERING_FLAG_HAS_EXTRA: u8 = 0x04;
pub(super) const COVERING_FLAG_PREVIEW_TRIMMED: u8 = 0x08;
pub(super) const COVERING_FLAGS_KNOWN: u8 =
    // mutant-skip: replace \| with \^
    // `COVERING_FLAG_*` are distinct powers of two (`0x01`, `0x02`, `0x04`, `0x08`); `|` and `^` are identical.
    COVERING_FLAG_ENTRY | COVERING_FLAG_HAS_DEFERRED | COVERING_FLAG_HAS_EXTRA | COVERING_FLAG_PREVIEW_TRIMMED;

pub(super) const COV_FIELD_ABSENT: u8 = 0x00;
pub(super) const COV_FIELD_INLINE: u8 = 0x01;
pub(super) const COV_FIELD_DEFERRED: u8 = 0x02;
pub(super) const COV_FIELD_DEFERRED_PREVIEW: u8 = 0x03;

/// Decoded per-field value stored inside a `TAG_MAIN` covering `INCLUDE` entry.
#[derive(Debug, Clone, PartialEq)]
pub enum CoveringFieldValue {
    /// Field is absent on the entity row (or skipped during projected decoding).
    Absent,
    /// Full canonical value stored inline (`<= COVERING_INLINE_LIMIT`).
    Inline(CanonicalValue),
    /// Value omitted to keep total entry `<= COVERING_INLINE_LIMIT`; fetch from primary `dbs.entities`.
    Deferred,
    /// Value deferred to primary storage, with a bounded UTF-8 prefix stored inline for previews.
    DeferredWithPreview(String),
}

/// Decoded `TAG_MAIN` covering `INCLUDE` value.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodedCoveringValue {
    pub ext_id: String,
    pub has_deferred: bool,
    pub has_extra: bool,
    /// `true` when `DeferredWithPreview` was trimmed shorter than the index's configured `max_bytes`
    /// so inline metadata fields could stay within `COVERING_INLINE_LIMIT`.
    pub preview_trimmed: bool,
    pub fields: Vec<CoveringFieldValue>,
}

/// Truncates `s` to the longest valid UTF-8 prefix whose byte length is `<= max_bytes`.
pub fn truncate_utf8_prefix(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Encodes a `TAG_MAIN` covering value for `row`, strictly bounded to `<= COVERING_INLINE_LIMIT` (`900 B`).
///
/// - Oversized fields exceeding the single-field budget are rejected in O(1) with zero allocation
///   via [`elmdb_wire::encode_value_if_at_most`].
/// - Inline metadata fields are budgeted FIRST so a `DeferredPreview` never evicts live metadata.
/// - When `preview_field` is deferred, its UTF-8 prefix is fitted into the remaining slack
///   (setting `COVERING_FLAG_PREVIEW_TRIMMED` if trimmed below `max_bytes`).
pub fn encode_covering_value(row: &PackedRow, include: &[FieldId], preview_field: Option<(FieldId, u16)>) -> Vec<u8> {
    enum Slot<'a> {
        Absent,
        Inline(Vec<u8>),
        Deferred,
        DeferredPreview(&'a str),
    }

    impl Slot<'_> {
        fn encoded_len(&self) -> usize {
            match self {
                Self::Absent | Self::Deferred => 1,
                Self::Inline(b) => 1 + b.len(),
                Self::DeferredPreview(s) => 1 + 2 + s.len(),
            }
        }
    }

    let ext_bytes = row.header.ext_id.as_bytes();
    let header_len = 1 + 2 + ext_bytes.len() + 2;
    // mutant-skip: replace \+ with - in encode_covering_value
    // `max_single_value_bytes` is a zero-alloc pre-filter backed by Step 2's exact budget loop;
    // relaxing it still defers oversized fields identically in Step 2.
    let max_single_value_bytes = COVERING_INLINE_LIMIT.saturating_sub(header_len + include.len());
    let pf_slot: Option<(usize, u16)> =
        preview_field.and_then(|(pf_id, max_bytes)| include.iter().position(|&f| f == pf_id).map(|i| (i, max_bytes)));

    let mut slots: Vec<Slot<'_>> = Vec::with_capacity(include.len());
    let mut total = header_len;
    let mut has_deferred = false;
    let mut wants_preview: Option<(usize, &str, u16)> = None;

    for (idx, &fid) in include.iter().enumerate() {
        if let Some(val) = row.fields.get(&fid) {
            if let Some(buf) = elmdb_wire::encode_value_if_at_most(val, max_single_value_bytes) {
                total += 1 + buf.len();
                slots.push(Slot::Inline(buf));
            } else {
                total += 1;
                slots.push(Slot::Deferred);
                has_deferred = true;
                if let Some((pf_idx, max_bytes)) = pf_slot
                    && idx == pf_idx
                    && let CanonicalValue::String(s) = val
                {
                    wants_preview = Some((pf_idx, s.as_str(), max_bytes));
                }
            }
        } else {
            total += 1;
            slots.push(Slot::Absent);
        }
    }

    if total > COVERING_INLINE_LIMIT {
        // 1. Defer `preview_field` first ONLY when it is a string strictly exceeding `max_bytes`,
        //    so a different overflowing field never spuriously defers a short `preview_field`.
        if let Some((pf_idx, max_bytes)) = pf_slot
            && matches!(slots[pf_idx], Slot::Inline(_))
            && let Some(CanonicalValue::String(s)) = row.fields.get(&include[pf_idx])
            && s.len() > max_bytes as usize
        {
            let old_len = slots[pf_idx].encoded_len();
            total = total - old_len + 1;
            slots[pf_idx] = Slot::Deferred;
            has_deferred = true;
            wants_preview = Some((pf_idx, s.as_str(), max_bytes));
        }

        // 2. While still over `COVERING_INLINE_LIMIT`, defer the largest remaining inline field.
        while total > COVERING_INLINE_LIMIT {
            let mut best: Option<(usize, usize)> = None; // (encoded_len, idx)
            for (idx, slot) in slots.iter().enumerate() {
                if let Slot::Inline(_) = slot {
                    let len = slot.encoded_len();
                    if best.is_none_or(|(bl, bi)| len > bl || (len == bl && idx > bi)) {
                        best = Some((len, idx));
                    }
                }
            }
            if let Some((old_len, idx)) = best {
                total = total - old_len + 1;
                slots[idx] = Slot::Deferred;
                has_deferred = true;
            } else {
                break;
            }
        }
    }

    // 3. Fit `DeferredPreview` into remaining slack so inline metadata is never evicted for a preview.
    let mut preview_trimmed = false;
    if let Some((pf_idx, s, max_bytes)) = wants_preview {
        let slack = COVERING_INLINE_LIMIT.saturating_sub(total);
        let full_prefix = truncate_utf8_prefix(s, max_bytes as usize);
        if slack >= 2 + full_prefix.len() {
            if !full_prefix.is_empty() {
                slots[pf_idx] = Slot::DeferredPreview(full_prefix);
            }
        } else if let Some(avail) = slack.checked_sub(2) {
            let trimmed = truncate_utf8_prefix(s, avail);
            if !trimmed.is_empty() {
                slots[pf_idx] = Slot::DeferredPreview(trimmed);
                preview_trimmed = true;
            }
        }
    }

    let mut out = Vec::with_capacity(COVERING_INLINE_LIMIT.min(total));
    let has_extra = !row.extra.is_empty();
    let mut flags = COVERING_FLAG_ENTRY;
    if has_deferred {
        flags += COVERING_FLAG_HAS_DEFERRED;
    }
    if has_extra {
        flags += COVERING_FLAG_HAS_EXTRA;
    }
    if preview_trimmed {
        flags += COVERING_FLAG_PREVIEW_TRIMMED;
    }
    out.push(flags);
    out.extend_from_slice(&(ext_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(ext_bytes);
    out.extend_from_slice(&(include.len() as u16).to_le_bytes());
    for slot in &slots {
        match slot {
            Slot::Absent => out.push(COV_FIELD_ABSENT),
            Slot::Inline(b) => {
                out.push(COV_FIELD_INLINE);
                out.extend_from_slice(b);
            }
            Slot::Deferred => out.push(COV_FIELD_DEFERRED),
            Slot::DeferredPreview(s) => {
                out.push(COV_FIELD_DEFERRED_PREVIEW);
                out.extend_from_slice(&(s.len() as u16).to_le_bytes());
                out.extend_from_slice(s.as_bytes());
            }
        }
    }
    debug_assert!(
        out.len() <= COVERING_INLINE_LIMIT,
        "covering value length {} exceeded COVERING_INLINE_LIMIT ({COVERING_INLINE_LIMIT})",
        out.len()
    );
    out
}

/// Fast O(1) extractor for `ext_id` from a `TAG_MAIN` covering value without decoding inline fields.
pub fn decode_covering_ext_id(v: &[u8]) -> Result<String> {
    if v.len() < 5 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated covering value header"));
    }
    let flags = v[0];
    if (flags & COVERING_FLAG_ENTRY) == 0 || (flags & !COVERING_FLAGS_KNOWN) != 0 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid covering value flags"));
    }
    let ext_len = u16::from_le_bytes([v[1], v[2]]) as usize;
    if 3 + ext_len + 2 > v.len() {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated covering value ext_id"));
    }
    let s = std::str::from_utf8(&v[3..3 + ext_len])
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in covering value ext_id"))?;
    Ok(s.to_owned())
}

/// Decodes and validates a full `TAG_MAIN` covering `INCLUDE` value.
pub fn decode_covering_value(v: &[u8], expected_include_len: usize) -> Result<DecodedCoveringValue> {
    decode_covering_value_inner(v, expected_include_len, None, &mut crate::ScanBudget::unbounded())
}

/// Decodes only the slots marked `true` in `wanted_slots` from a `TAG_MAIN` covering `INCLUDE`
/// value, skipping unrequested slots in O(1) via [`elmdb_wire::skip_value`] with zero heap
/// allocations while still validating the full entry fail-closed.
pub fn decode_covering_value_projected(
    v: &[u8],
    expected_include_len: usize,
    wanted_slots: &[bool],
) -> Result<DecodedCoveringValue> {
    if wanted_slots.len() != expected_include_len {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "wanted_slots length mismatch"));
    }
    decode_covering_value_budgeted(v, wanted_slots, &mut crate::ScanBudget::unbounded())
}

pub fn decode_covering_value_budgeted(
    v: &[u8],
    wanted_slots: &[bool],
    budget: &mut crate::ScanBudget<'_>,
) -> Result<DecodedCoveringValue> {
    decode_covering_value_inner(v, wanted_slots.len(), Some(wanted_slots), budget)
}

pub(super) fn decode_covering_value_inner(
    v: &[u8],
    expected_include_len: usize,
    wanted_slots: Option<&[bool]>,
    budget: &mut crate::ScanBudget<'_>,
) -> Result<DecodedCoveringValue> {
    if v.len() < 5 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated covering value header"));
    }
    let flags = v[0];
    if (flags & COVERING_FLAG_ENTRY) == 0 || (flags & !COVERING_FLAGS_KNOWN) != 0 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid covering value flags"));
    }
    let has_deferred = (flags & COVERING_FLAG_HAS_DEFERRED) != 0;
    let has_extra = (flags & COVERING_FLAG_HAS_EXTRA) != 0;
    let preview_trimmed = (flags & COVERING_FLAG_PREVIEW_TRIMMED) != 0;
    let ext_len = u16::from_le_bytes([v[1], v[2]]) as usize;
    let mut pos = 3 + ext_len;
    if pos + 2 > v.len() {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated covering value ext_id"));
    }
    let ext_id = std::str::from_utf8(&v[3..pos])
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in covering value ext_id"))?
        .to_owned();
    let field_count = u16::from_le_bytes([v[pos], v[pos + 1]]) as usize;
    pos += 2;
    if field_count != expected_include_len {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "covering value field count mismatch"));
    }

    let mut fields = Vec::with_capacity(field_count);
    let mut saw_deferred = false;
    let mut saw_preview = false;
    for i in 0..field_count {
        if pos >= v.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated covering value field status"));
        }
        let want = wanted_slots.is_none_or(|ws| ws[i]);
        let status = v[pos];
        pos += 1;
        match status {
            COV_FIELD_ABSENT => fields.push(CoveringFieldValue::Absent),
            COV_FIELD_INLINE => {
                if want {
                    let (val, consumed) = elmdb_wire::decode_value_budgeted(&v[pos..], budget).map_err(|err| {
                        if err.code == ErrorCode::InvalidWireFrame {
                            ElmdbError::new(ErrorCode::Corrupted, "corrupt inline covering field value")
                        } else {
                            err
                        }
                    })?;
                    pos += consumed;
                    fields.push(CoveringFieldValue::Inline(val));
                } else {
                    let consumed = elmdb_wire::skip_value(&v[pos..])
                        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "corrupt inline covering field value"))?;
                    pos += consumed;
                    fields.push(CoveringFieldValue::Absent);
                }
            }
            COV_FIELD_DEFERRED => {
                saw_deferred = true;
                fields.push(CoveringFieldValue::Deferred);
            }
            COV_FIELD_DEFERRED_PREVIEW => {
                saw_deferred = true;
                saw_preview = true;
                if pos + 2 > v.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated covering preview length"));
                }
                let plen = u16::from_le_bytes([v[pos], v[pos + 1]]) as usize;
                pos += 2;
                if pos + plen > v.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated covering preview bytes"));
                }
                let s = std::str::from_utf8(&v[pos..pos + plen])
                    .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in covering preview"))?;
                pos += plen;
                if want {
                    budget.charge(s.len())?;
                    fields.push(CoveringFieldValue::DeferredWithPreview(s.to_owned()));
                } else {
                    fields.push(CoveringFieldValue::Absent);
                }
            }
            _ => return Err(ElmdbError::new(ErrorCode::Corrupted, "unknown covering field status byte")),
        }
    }
    if pos != v.len() {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in covering value"));
    }
    if saw_deferred != has_deferred {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "covering value has_deferred flag mismatch"));
    }
    if preview_trimmed && !saw_preview {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "covering value preview_trimmed flag without preview"));
    }
    Ok(DecodedCoveringValue { ext_id, has_deferred, has_extra, preview_trimmed, fields })
}

pub(super) fn decode_optional_ext_id(v: &[u8]) -> Result<Option<String>> {
    if v.is_empty() {
        return Ok(None);
    }
    let s = std::str::from_utf8(v)
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in value index ext_id"))?;
    Ok(Some(s.to_owned()))
}

/// How many external IDs a scan may still collect, and how many bytes they may take. A scan leaves out what does not fit,
/// for the query to read once it knows its rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExtIdRoom {
    pub ids: usize,
    pub bytes: usize,
}

impl ExtIdRoom {
    /// Room for the ID of every row.
    pub const ALL: Self = Self { ids: usize::MAX, bytes: usize::MAX };
    /// What an ID takes besides its text.
    pub const OVERHEAD: usize = 48;

    pub fn is_left(self) -> bool {
        self.ids > 0
    }

    /// Whether an ID of `len` bytes fits, which then takes its room. The first that does not leaves none for others.
    pub fn take(&mut self, len: usize) -> bool {
        let bytes = len.saturating_add(Self::OVERHEAD);
        if !self.is_left() || bytes > self.bytes {
            *self = Self::default();
            return false;
        }
        self.ids -= 1;
        self.bytes -= bytes;
        true
    }

    pub(super) fn decode(&mut self, v: &[u8], is_covering: bool) -> Result<Option<String>> {
        if !self.is_left() {
            return Ok(None);
        }
        Ok(decode_ext_id_from_main_value(v, is_covering)?.filter(|id| self.take(id.len())))
    }
}

pub fn decode_ext_id_from_main_value(v: &[u8], is_covering: bool) -> Result<Option<String>> {
    if is_covering { Ok(Some(decode_covering_ext_id(v)?)) } else { decode_optional_ext_id(v) }
}
