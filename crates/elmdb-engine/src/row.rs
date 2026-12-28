#![cfg_attr(not(test), deny(clippy::indexing_slicing))]

//! Hybrid Packed-Row + 4 KiB out-of-line blob encoding (`PackedRow`) and `PackedEdge`.
//!
//! Layout guarantees:
//! - One lookup by `EntityKey` reads all row metadata + inline fields (`<= 4 KiB` each,
//!   total inline payload capped at `16 KiB` by spilling largest fields first to `blobs`).
//! - `ExtraFields` (`additionalFields: true`) also respects the 4 KiB spill ceiling, spilling
//!   to `blobs` under the reserved `EXTRA_BLOB_FIELD_ID = FieldId(0)`.
//! - `FieldDir` is stored **uncompressed** and sorted ascending by `FieldId` for O(log F)
//!   single-field access without decompressing or decoding sibling fields.
//! - Large inline fields (`>= FIELD_ZSTD_THRESHOLD`) and large inline `ExtraFields` are
//!   zstd-compressed individually (`FIELD_FLAG_ZSTD` / `FLAG_EXTRA_ZSTD`) rather than
//!   compressing the whole row, so small/projected fields read directly from the stored bytes.
//! - Bounded streaming zstd decompression prevents 4 GiB upfront-allocation OOM bombs on
//!   corrupted length headers.

use std::cell::RefCell;
use std::collections::BTreeMap;

use elmdb_wire::{
    CanonicalValue, ElmdbError, ErrorCode, Result, ScanBudget, ValueRef, ValueTag, decode_value, decode_value_budgeted,
    decode_value_ref, encode_value,
};

use crate::catalog::TypeDef;
use crate::ids::{EntityKey, FieldId, RelKey, RelKindId, TypeId};

/// Maximum UTF-8 byte length of an external entity ID (`ext_id` sub-DB ceiling).
pub const MAX_EXT_ID_BYTES: usize = 256;
/// Individual field values strictly larger than 4 KiB spill to the `blobs` sub-DB.
pub const INLINE_BLOB_THRESHOLD: usize = 4096;
/// Total inline payload ceiling per row; largest inline fields spill first if exceeded.
pub const MAX_INLINE_ROW_BYTES: usize = 16_384;
/// Per-field zstd compression threshold for inline declared fields and inline `ExtraFields`.
pub const FIELD_ZSTD_THRESHOLD: usize = 256;
/// Hard ceiling for any single decompressed field payload or out-of-line blob (64 MiB).
pub const MAX_DECOMPRESSED_BYTES: usize = 64 * 1024 * 1024;
/// Reserved `FieldId(0)` used in `blobs` when `ExtraFields` exceeds `INLINE_BLOB_THRESHOLD`.
/// Declared `FieldId`s start at `1`, so `0` can never collide.
pub const EXTRA_BLOB_FIELD_ID: FieldId = FieldId(0);

const FLAG_TRASHED: u16 = 0x0001;
const FLAG_HAS_BLOBS: u16 = 0x0004;
const FLAG_HAS_EXTRA: u16 = 0x0008;
const FLAG_EXTRA_SPILLED: u16 = 0x0010;
const FLAG_EXTRA_ZSTD: u16 = 0x0020;
const KNOWN_ROW_FLAGS: u16 = 0x003D;

const FIELD_FLAG_BLOB: u8 = 0x01;
const FIELD_FLAG_ZSTD: u8 = 0x02;

fn validate_row_flags(flags: u16) -> Result<()> {
    if (flags & !KNOWN_ROW_FLAGS) != 0 {
        return Err(ElmdbError::new(ErrorCode::Corrupted, format!("unknown PackedRow flags 0x{flags:04x}")));
    }
    if (flags & FLAG_EXTRA_ZSTD) != 0 && ((flags & FLAG_HAS_EXTRA) == 0 || (flags & FLAG_EXTRA_SPILLED) != 0) {
        return Err(ElmdbError::new(
            ErrorCode::Corrupted,
            format!("invalid PackedRow extra_zstd flag combination 0x{flags:04x}"),
        ));
    }
    if (flags & FLAG_EXTRA_SPILLED) != 0 && ((flags & FLAG_HAS_EXTRA) == 0 || (flags & FLAG_HAS_BLOBS) == 0) {
        return Err(ElmdbError::new(
            ErrorCode::Corrupted,
            format!("invalid PackedRow extra_spilled flag combination 0x{flags:04x}"),
        ));
    }
    Ok(())
}

fn validate_field_flags(fflags: u8) -> Result<()> {
    if fflags != 0 && fflags != FIELD_FLAG_BLOB && fflags != FIELD_FLAG_ZSTD {
        return Err(ElmdbError::new(ErrorCode::Corrupted, format!("invalid FieldDir flags 0x{fflags:02x}")));
    }
    Ok(())
}

fn should_store_zstd(raw_len: usize, compressed_len: usize, framing_bytes: usize) -> bool {
    compressed_len + framing_bytes < raw_len
}

/// Borrowed view of the fixed 40-byte header + `ext_id` of a `PackedRow` (zero allocation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowHeaderRef<'a> {
    pub type_id: TypeId,
    pub flags: u16,
    pub field_count: u16,
    pub ext_id: &'a str,
    pub updated_seq: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub trashed_at_ms: i64,
}

impl RowHeaderRef<'_> {
    pub fn is_trashed(&self) -> bool {
        (self.flags & FLAG_TRASHED) != 0
    }

    pub fn has_blobs(&self) -> bool {
        (self.flags & FLAG_HAS_BLOBS) != 0
    }

    pub fn has_extra(&self) -> bool {
        (self.flags & FLAG_HAS_EXTRA) != 0
    }

    pub fn extra_spilled(&self) -> bool {
        (self.flags & FLAG_EXTRA_SPILLED) != 0
    }

    pub fn extra_zstd(&self) -> bool {
        (self.flags & FLAG_EXTRA_ZSTD) != 0
    }

    pub fn to_owned(&self) -> RowHeader {
        RowHeader {
            type_id: self.type_id,
            flags: self.flags,
            field_count: self.field_count,
            ext_id: self.ext_id.to_owned(),
            updated_seq: self.updated_seq,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
            trashed_at_ms: self.trashed_at_ms,
        }
    }
}

/// Zero-copy borrowed scalar value directly over canonical binary bytes (no `ArrayRaw`/`ObjectRaw`
/// states, making [`DecodedFieldRef::into_owned`] total and panic-free).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ScalarRef<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Timestamp { ms: i64, ns: u32 },
    EntityRef(u64),
    DanglingRef(&'a str),
    String(&'a str),
    Bytes(&'a [u8]),
}

/// Zero-copy or owned decoded field value returned by `PackedRowRef::get_field_ref`.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodedFieldRef<'a> {
    /// Borrowed directly from the stored row (uncompressed inline scalar field, zero heap allocation).
    Borrowed(ScalarRef<'a>),
    /// Owned value (decompressed zstd inline field, out-of-line blob, or nested array/object).
    Owned(CanonicalValue),
}

impl DecodedFieldRef<'_> {
    /// Converts this field reference into an owned `CanonicalValue`.
    pub fn into_owned(self) -> CanonicalValue {
        match self {
            Self::Owned(v) => v,
            Self::Borrowed(sr) => match sr {
                ScalarRef::Null => CanonicalValue::Null,
                ScalarRef::Bool(b) => CanonicalValue::Bool(b),
                ScalarRef::Int(i) => CanonicalValue::Int(i),
                ScalarRef::Float(f) => CanonicalValue::Float(f),
                ScalarRef::Timestamp { ms, ns } => CanonicalValue::Timestamp { ms, ns },
                ScalarRef::EntityRef(k) => CanonicalValue::EntityRef(k),
                ScalarRef::DanglingRef(s) => CanonicalValue::DanglingRef(s.to_owned()),
                ScalarRef::String(s) => CanonicalValue::String(s.to_owned()),
                ScalarRef::Bytes(b) => CanonicalValue::Bytes(b.to_vec()),
            },
        }
    }
}

/// Zero-copy borrowed view over the encoded bytes of a `PackedRow`.
///
/// Parses the fixed 40-byte header, `ext_id`, `FieldDir` bounds, and inline `ExtraFields`
/// bounds once in O(1) with zero heap allocations, enabling repeated O(log F) field lookups
/// across multi-predicate filters without re-parsing the header or allocating `ext_id`.
#[derive(Debug, Clone, Copy)]
pub struct PackedRowRef<'a> {
    header: RowHeaderRef<'a>,
    payload: &'a [u8],
    dir: &'a [u8],
    values_base: usize,
    inline_extra: Option<&'a [u8]>,
}

/// Non-borrowing validated byte-offset layout of a [`PackedRowRef`].
///
/// Allows caching a validated row alongside `Cow<'a, [u8]>` so multi-field predicate evaluation
/// validates header, `ext_id` UTF-8, `FieldDir`, and `inline_extra` bounds **once** per row and
/// re-binds [`PackedRowRef`] in O(1) without re-parsing.
#[derive(Debug, Clone, Copy)]
pub struct PackedRowLayout {
    type_id: TypeId,
    flags: u16,
    field_count: u16,
    updated_seq: u64,
    created_at_ms: i64,
    updated_at_ms: i64,
    trashed_at_ms: i64,
    payload_offset: usize,
    dir_end: usize,
    values_base: usize,
    inline_extra_range: Option<(usize, usize)>,
}

impl PackedRowLayout {
    /// Parses and validates `bytes` once, returning its reusable O(1) offset layout.
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let (header, payload_offset) = decode_row_header_ref(bytes)?;
        let payload = bytes
            .get(payload_offset..)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated PackedRow payload"))?;
        let count = usize::from(header.field_count);
        let dir_end = count * 8;
        let _dir = payload.get(..dir_end).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated FieldDir"))?;
        let (values_base, inline_extra) = inline_extra_bounds(header.flags, payload, dir_end)?;
        let inline_extra_range = inline_extra.map(|s| (dir_end + 4, dir_end + 4 + s.len()));
        Ok(Self {
            type_id: header.type_id,
            flags: header.flags,
            field_count: header.field_count,
            updated_seq: header.updated_seq,
            created_at_ms: header.created_at_ms,
            updated_at_ms: header.updated_at_ms,
            trashed_at_ms: header.trashed_at_ms,
            payload_offset,
            dir_end,
            values_base,
            inline_extra_range,
        })
    }

    /// Re-binds a [`PackedRowRef`] over the exact same validated `bytes` slice in O(1).
    #[inline]
    pub fn bind<'a>(self, bytes: &'a [u8]) -> Result<PackedRowRef<'a>> {
        let ext_bytes = bytes
            .get(40..self.payload_offset)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated PackedRow external_id"))?;
        let ext_id = std::str::from_utf8(ext_bytes)
            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid UTF-8 external_id in PackedRow"))?;
        let payload = bytes
            .get(self.payload_offset..)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated PackedRow payload"))?;
        let dir =
            payload.get(..self.dir_end).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated FieldDir"))?;
        let inline_extra = match self.inline_extra_range {
            Some((s, e)) => Some(
                payload
                    .get(s..e)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated inline ExtraFields"))?,
            ),
            None => None,
        };
        Ok(PackedRowRef {
            header: RowHeaderRef {
                type_id: self.type_id,
                flags: self.flags,
                field_count: self.field_count,
                ext_id,
                updated_seq: self.updated_seq,
                created_at_ms: self.created_at_ms,
                updated_at_ms: self.updated_at_ms,
                trashed_at_ms: self.trashed_at_ms,
            },
            payload,
            dir,
            values_base: self.values_base,
            inline_extra,
        })
    }
}

/// Fixed 40-byte header at the front of every `PackedRow`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowHeader {
    pub type_id: TypeId,
    flags: u16,
    pub field_count: u16,
    pub ext_id: String,
    pub updated_seq: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub trashed_at_ms: i64,
}

impl RowHeader {
    /// Constructs a new `RowHeader` with zeroed flags (`flags = 0`).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        type_id: TypeId,
        field_count: u16,
        ext_id: String,
        updated_seq: u64,
        created_at_ms: i64,
        updated_at_ms: i64,
        trashed_at_ms: i64,
    ) -> Self {
        Self { type_id, flags: 0, field_count, ext_id, updated_seq, created_at_ms, updated_at_ms, trashed_at_ms }
    }

    /// Raw packed header flags (read-only accessor for diagnostics/tests).
    pub fn flags_raw(&self) -> u16 {
        self.flags
    }

    /// Toggles `FLAG_TRASHED` without disturbing non-trash storage flags
    /// (`FLAG_HAS_BLOBS`, `FLAG_HAS_EXTRA`, `FLAG_EXTRA_SPILLED`, `FLAG_EXTRA_ZSTD`).
    pub fn set_trashed(&mut self, trashed: bool) {
        if trashed {
            self.flags |= FLAG_TRASHED;
        } else {
            self.flags &= !FLAG_TRASHED;
        }
    }

    pub fn is_trashed(&self) -> bool {
        (self.flags & FLAG_TRASHED) != 0
    }

    pub fn has_blobs(&self) -> bool {
        (self.flags & FLAG_HAS_BLOBS) != 0
    }

    pub fn has_extra(&self) -> bool {
        (self.flags & FLAG_HAS_EXTRA) != 0
    }

    pub fn extra_spilled(&self) -> bool {
        (self.flags & FLAG_EXTRA_SPILLED) != 0
    }

    pub fn extra_zstd(&self) -> bool {
        (self.flags & FLAG_EXTRA_ZSTD) != 0
    }
}

/// Decoded logical representation of a stored entity row (declared + optional extra fields).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackedRow {
    pub header: RowHeader,
    pub fields: BTreeMap<FieldId, CanonicalValue>,
    pub extra: BTreeMap<String, CanonicalValue>,
}

/// Output of encoding a `PackedRow`: compact inline row bytes plus any fields spilled to `blobs`.
///
/// When produced by [`encode_row_with_reuse`], `blob_field_ids` lists **every** field stored in
/// `blobs` for the new row (including unchanged spilled blobs reused in place), while `blobs`
/// contains only newly spilled or modified blob payloads that must be written to `dbs.blobs`.
#[derive(Debug, Clone)]
pub struct EncodedRow {
    pub row_bytes: Vec<u8>,
    pub blobs: Vec<(FieldId, Vec<u8>)>,
    pub blob_field_ids: Vec<FieldId>,
}

/// Returns `true` when two `ExtraFields` maps have identical keys and exact wire representations.
pub(crate) fn extra_maps_identical_repr(
    a: &BTreeMap<String, CanonicalValue>,
    b: &BTreeMap<String, CanonicalValue>,
) -> bool {
    a.len() == b.len() && a.iter().zip(b.iter()).all(|((k1, v1), (k2, v2))| k1 == k2 && v1.identical_repr(v2))
}

fn encode_extra_map(extra: &BTreeMap<String, CanonicalValue>) -> Result<Vec<u8>> {
    let mut extra_buf = Vec::new();
    let extra_cnt = u32::try_from(extra.len())
        .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "extra field count overflow"))?;
    extra_buf.extend_from_slice(&extra_cnt.to_le_bytes());
    for (k, v) in extra {
        let klen = u32::try_from(k.len())
            .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "extra key length overflow"))?;
        extra_buf.extend_from_slice(&klen.to_le_bytes());
        extra_buf.extend_from_slice(k.as_bytes());
        encode_value(v, &mut extra_buf);
    }
    // mutant-skip: replace > with (==|>=) in encode_extra_map
    if extra_buf.len() > MAX_DECOMPRESSED_BYTES {
        return Err(ElmdbError::new(ErrorCode::ResourceLimit, "extra fields exceed 64 MiB limit"));
    }
    Ok(extra_buf)
}

fn write_inline_field_fresh(bytes: &[u8], values_buf: &mut Vec<u8>) -> Result<u8> {
    if bytes.len() >= FIELD_ZSTD_THRESHOLD
        && let Some(compressed) = compress_zstd_level1(bytes)
        && should_store_zstd(bytes.len(), compressed.len(), 8)
    {
        let orig =
            u32::try_from(bytes.len()).map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "field value > u32"))?;
        let comp = u32::try_from(compressed.len())
            .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "compressed field > u32"))?;
        values_buf.extend_from_slice(&orig.to_le_bytes());
        values_buf.extend_from_slice(&comp.to_le_bytes());
        values_buf.extend_from_slice(&compressed);
        Ok(FIELD_FLAG_ZSTD)
    } else {
        values_buf.extend_from_slice(bytes);
        Ok(0)
    }
}

struct OldFieldSpan<'a> {
    fid: FieldId,
    fflags: u8,
    raw_stored: &'a [u8],
    orig_len: usize,
}

fn parse_old_field_spans<'a>(old_ref: PackedRowRef<'a>) -> Result<Vec<OldFieldSpan<'a>>> {
    let count = old_ref.field_count();
    let mut entries: Vec<(FieldId, u8, usize, usize)> = Vec::with_capacity(count);
    let mut prev_fid: Option<FieldId> = None;
    for i in 0..count {
        let (fid, fflags, val_off) = read_dir_entry(old_ref.dir, i)?;
        if let Some(prev) = prev_fid
            && fid.0 <= prev.0
        {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "FieldDir entries not strictly ascending"));
        }
        prev_fid = Some(fid);
        entries.push((fid, fflags, val_off, 0));
    }

    // Back-propagate exact end offsets of contiguous inline fields (skipping spilled blob entries
    // whose `val_off` slot stores uncompressed byte length rather than an inline payload offset).
    let mut next_inline_off = old_ref.payload.len();
    for &mut (_, fflags, val_off, ref mut end_out) in entries.iter_mut().rev() {
        if (fflags & FIELD_FLAG_BLOB) == 0 {
            if val_off < old_ref.values_base || val_off >= next_inline_off {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "FieldDir inline offset out of bounds"));
            }
            *end_out = next_inline_off;
            next_inline_off = val_off;
        }
    }
    if next_inline_off != old_ref.values_base {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "gap or trailing bytes before inline field payload"));
    }

    let mut spans = Vec::with_capacity(count);
    for (fid, fflags, val_off, end) in entries {
        if (fflags & FIELD_FLAG_BLOB) != 0 {
            if !old_ref.header.has_blobs() {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "FIELD_FLAG_BLOB set without row FLAG_HAS_BLOBS"));
            }
            if val_off == 0 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "zero blob length in FieldDir"));
            }
            spans.push(OldFieldSpan { fid, fflags, raw_stored: &[], orig_len: val_off });
        } else {
            let raw_stored = old_ref
                .payload
                .get(val_off..end)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "FieldDir inline span out of bounds"))?;
            let orig_len = if (fflags & FIELD_FLAG_ZSTD) != 0 {
                let mut cur = ByteCursor::new(raw_stored);
                let orig = cur.read_u32("truncated compressed field header")? as usize;
                let comp = cur.read_u32("truncated compressed field header")? as usize;
                let expected_len = 8usize
                    .checked_add(comp)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "compressed field length overflow"))?;
                if orig == 0 || comp == 0 || expected_len != raw_stored.len() || orig > INLINE_BLOB_THRESHOLD {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid compressed field span in PackedRow"));
                }
                orig
            } else {
                if raw_stored.len() > INLINE_BLOB_THRESHOLD {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "inline field exceeds 4 KiB threshold"));
                }
                raw_stored.len()
            };
            spans.push(OldFieldSpan { fid, fflags, raw_stored, orig_len });
        }
    }
    Ok(spans)
}

enum FieldPayload<'a> {
    Fresh(Vec<u8>),
    ReuseInlineRaw(&'a [u8]),
    ReuseInlineZstd { stored: &'a [u8], orig_len: usize, val: &'a CanonicalValue },
    ReuseSpilledBlob { orig_len: usize, val: &'a CanonicalValue },
    PreservedSpilledBlob { orig_len: usize },
}

impl FieldPayload<'_> {
    fn orig_len(&self) -> usize {
        match self {
            Self::Fresh(b) => b.len(),
            Self::ReuseInlineRaw(s) => s.len(),
            Self::ReuseInlineZstd { orig_len, .. }
            | Self::ReuseSpilledBlob { orig_len, .. }
            | Self::PreservedSpilledBlob { orig_len } => *orig_len,
        }
    }
}

enum ExtraPlan<'a> {
    None,
    Fresh(Vec<u8>),
    ReuseInline { stored: &'a [u8], zstd: bool },
    ReuseSpilled,
}

/// Encodes `row` into hybrid packed-row bytes + spilled `blobs` payloads.
pub fn encode_row(row: &PackedRow) -> Result<EncodedRow> {
    encode_row_with_reuse_preserving_blobs(row, None, &[])
}

/// Encodes `row` into hybrid packed-row bytes + spilled `blobs` payloads, passing through
/// untouched inline fields (compressed or raw), untouched inline `ExtraFields`, and untouched
/// spilled blobs from `reuse = Some((old_raw_bytes, old_decoded_row))` without re-encoding or
/// recompressing unchanged values.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn encode_row_with_reuse(row: &PackedRow, reuse: Option<(&[u8], &PackedRow)>) -> Result<EncodedRow> {
    encode_row_with_reuse_preserving_blobs(row, reuse, &[])
}

/// Like [`encode_row_with_reuse`], while also preserving sorted `(FieldId, orig_len)` descriptors
/// for untouched `> INLINE_BLOB_THRESHOLD` spilled blobs that were never fetched from `dbs.blobs`.
///
/// The emitted `row_bytes` and `blob_field_ids` are bit-for-bit identical to [`encode_row`] on the
/// fully materialized row.
pub(crate) fn encode_row_with_reuse_preserving_blobs(
    row: &PackedRow,
    reuse: Option<(&[u8], &PackedRow)>,
    preserved_blobs: &[(FieldId, usize)],
) -> Result<EncodedRow> {
    if row.header.ext_id.is_empty() || row.header.ext_id.len() > MAX_EXT_ID_BYTES {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("external ID length {} out of 1..={MAX_EXT_ID_BYTES}", row.header.ext_id.len()),
        ));
    }

    let total_field_count = row
        .fields
        .len()
        .checked_add(preserved_blobs.len())
        .ok_or_else(|| ElmdbError::new(ErrorCode::ResourceLimit, "declared field count overflow"))?;
    let field_count_u16 = u16::try_from(total_field_count)
        .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "declared field count > 65535"))?;

    let old_ctx = match reuse {
        Some((old_raw, old_row)) => {
            let old_ref = PackedRowRef::parse(old_raw)?;
            let spans = parse_old_field_spans(old_ref)?;
            Some((old_ref, old_row, spans))
        }
        None => None,
    };

    // 1. Plan every declared field (merging `row.fields` and strictly ascending `preserved_blobs`
    //    in ascending `FieldId` order) and identify initial > 4 KiB spills.
    let mut planned_fields: Vec<(FieldId, FieldPayload<'_>, bool)> = Vec::with_capacity(total_field_count);
    let mut inline_total = 0usize;
    let mut old_span_idx = 0usize;
    let mut pres_idx = 0usize;
    let mut prev_pres_fid: Option<FieldId> = None;

    let push_preserved = |planned: &mut Vec<(FieldId, FieldPayload<'_>, bool)>,
                          prev_pf: &mut Option<FieldId>,
                          fid: FieldId,
                          orig_len: usize|
     -> Result<()> {
        if fid == EXTRA_BLOB_FIELD_ID {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "FieldId(0) is reserved for spilled ExtraFields"));
        }
        if let Some(prev) = *prev_pf
            && fid.0 <= prev.0
        {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "preserved_blobs not strictly ascending"));
        }
        *prev_pf = Some(fid);
        if orig_len <= INLINE_BLOB_THRESHOLD || orig_len > MAX_DECOMPRESSED_BYTES {
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                "preserved spilled blob length out of (> 4 KiB..=64 MiB) bounds",
            ));
        }
        planned.push((fid, FieldPayload::PreservedSpilledBlob { orig_len }, true));
        Ok(())
    };

    for (&fid, val) in &row.fields {
        if fid == EXTRA_BLOB_FIELD_ID {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "FieldId(0) is reserved for spilled ExtraFields"));
        }
        while let Some(&(pfid, plen)) = preserved_blobs.get(pres_idx) {
            if pfid.0 < fid.0 {
                push_preserved(&mut planned_fields, &mut prev_pres_fid, pfid, plen)?;
                pres_idx += 1;
            } else if pfid == fid {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    "preserved spilled blob collides with materialized field",
                ));
            } else {
                break;
            }
        }

        let mut reused: Option<FieldPayload<'_>> = None;
        if let Some((_, old_row, spans)) = &old_ctx {
            while let Some(span) = spans.get(old_span_idx) {
                if span.fid.0 < fid.0 {
                    old_span_idx += 1;
                } else {
                    break;
                }
            }
            if let Some(span) = spans.get(old_span_idx)
                && span.fid == fid
                && old_row.fields.get(&fid).is_some_and(|ov| ov.identical_repr(val))
            {
                reused = Some(match span.fflags {
                    0 => FieldPayload::ReuseInlineRaw(span.raw_stored),
                    FIELD_FLAG_ZSTD => {
                        FieldPayload::ReuseInlineZstd { stored: span.raw_stored, orig_len: span.orig_len, val }
                    }
                    FIELD_FLAG_BLOB => FieldPayload::ReuseSpilledBlob { orig_len: span.orig_len, val },
                    _ => unreachable!("parse_old_field_spans validates field flags"),
                });
            }
        }

        let payload = match reused {
            Some(p) => p,
            None => {
                let mut bytes = Vec::new();
                encode_value(val, &mut bytes);
                FieldPayload::Fresh(bytes)
            }
        };
        let orig_len = payload.orig_len();
        if orig_len > MAX_DECOMPRESSED_BYTES {
            return Err(ElmdbError::new(ErrorCode::ResourceLimit, "field value exceeds 64 MiB limit"));
        }
        let spill = orig_len > INLINE_BLOB_THRESHOLD;
        if !spill {
            inline_total = inline_total.saturating_add(orig_len);
        }
        planned_fields.push((fid, payload, spill));
    }
    while let Some(&(pfid, plen)) = preserved_blobs.get(pres_idx) {
        push_preserved(&mut planned_fields, &mut prev_pres_fid, pfid, plen)?;
        pres_idx += 1;
    }

    // 2. Plan ExtraFields and spill to `EXTRA_BLOB_FIELD_ID` if > 4 KiB.
    let mut extra_spilled = false;
    let extra_plan = if row.extra.is_empty() {
        ExtraPlan::None
    } else {
        let reused = if let Some((old_ref, old_row, _)) = &old_ctx
            && extra_maps_identical_repr(&old_row.extra, &row.extra)
        {
            if !old_ref.header.extra_spilled()
                && let Some(old_extra_slice) = old_ref.inline_extra
            {
                let zstd = old_ref.header.extra_zstd();
                let orig_len = if zstd {
                    if old_extra_slice.len() <= 4 {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "empty compressed ExtraFields payload"));
                    }
                    ByteCursor::new(old_extra_slice).read_u32("truncated compressed ExtraFields header")? as usize
                } else {
                    old_extra_slice.len()
                };
                if orig_len == 0 || orig_len > INLINE_BLOB_THRESHOLD {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid inline ExtraFields length"));
                }
                inline_total = inline_total.saturating_add(orig_len);
                Some(ExtraPlan::ReuseInline { stored: old_extra_slice, zstd })
            } else if old_ref.header.extra_spilled() {
                // Spilled `ExtraFields` always exceeds `INLINE_BLOB_THRESHOLD` (4 KiB), so when unchanged
                // it always remains spilled — zero serialization, zero allocation, zero zstd!
                extra_spilled = true;
                Some(ExtraPlan::ReuseSpilled)
            } else {
                None
            }
        } else {
            None
        };
        match reused {
            Some(plan) => plan,
            None => {
                let extra_buf = encode_extra_map(&row.extra)?;
                if extra_buf.len() > INLINE_BLOB_THRESHOLD {
                    extra_spilled = true;
                } else {
                    inline_total = inline_total.saturating_add(extra_buf.len());
                }
                ExtraPlan::Fresh(extra_buf)
            }
        }
    };

    // 3. Enforce 16 KiB total inline row cap by spilling largest inline declared fields first.
    if inline_total > MAX_INLINE_ROW_BYTES {
        let mut order: Vec<(usize, usize)> = planned_fields
            .iter()
            .enumerate()
            .filter(|(_, (_, _, spilled))| !*spilled)
            .map(|(i, (_, payload, _))| (i, payload.orig_len()))
            .collect();
        order.sort_by_key(|a| std::cmp::Reverse(a.1));
        for (idx, len) in order {
            if let Some(slot) = planned_fields.get_mut(idx) {
                inline_total = inline_total.saturating_sub(len);
                slot.2 = true;
            }
            if inline_total <= MAX_INLINE_ROW_BYTES {
                break;
            }
        }
    }

    let mut blobs = Vec::new();
    let mut blob_field_ids = Vec::new();

    let mut extra_zstd = false;
    let inline_extra_stored: std::borrow::Cow<'_, [u8]> = if extra_spilled {
        blob_field_ids.push(EXTRA_BLOB_FIELD_ID);
        match extra_plan {
            ExtraPlan::ReuseSpilled => {
                // Already present unchanged in `dbs.blobs` under `EXTRA_BLOB_FIELD_ID`.
            }
            ExtraPlan::Fresh(buf) => {
                blobs.push((EXTRA_BLOB_FIELD_ID, compress_blob(&buf)?));
            }
            ExtraPlan::None | ExtraPlan::ReuseInline { .. } => {
                debug_assert!(false, "inline extra (<= 4 KiB) never exceeds 16 KiB after spilling declared fields");
            }
        }
        std::borrow::Cow::Borrowed(&[])
    } else {
        match extra_plan {
            ExtraPlan::None | ExtraPlan::ReuseSpilled => std::borrow::Cow::Borrowed(&[]),
            ExtraPlan::ReuseInline { stored, zstd } => {
                extra_zstd = zstd;
                std::borrow::Cow::Borrowed(stored)
            }
            ExtraPlan::Fresh(extra_buf) => {
                if extra_buf.len() >= FIELD_ZSTD_THRESHOLD
                    && let Some(compressed) = compress_zstd_level1(&extra_buf)
                    && should_store_zstd(extra_buf.len(), compressed.len(), 4)
                {
                    extra_zstd = true;
                    let orig = u32::try_from(extra_buf.len())
                        .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "extra payload > u32"))?;
                    let mut framed = Vec::with_capacity(4 + compressed.len());
                    framed.extend_from_slice(&orig.to_le_bytes());
                    framed.extend_from_slice(&compressed);
                    std::borrow::Cow::Owned(framed)
                } else {
                    std::borrow::Cow::Owned(extra_buf)
                }
            }
        }
    };

    let dir_bytes = planned_fields.len() * 8;
    let inline_extra_bytes = if !inline_extra_stored.is_empty() { 4 + inline_extra_stored.len() } else { 0 };
    let values_base = dir_bytes + inline_extra_bytes;

    let inline_fields_cap: usize = planned_fields
        .iter()
        .filter_map(|(_, payload, spilled)| {
            if *spilled {
                None
            } else {
                Some(match payload {
                    FieldPayload::ReuseInlineZstd { stored, .. } => stored.len(),
                    other => other.orig_len(),
                })
            }
        })
        .sum();
    let mut values_buf = Vec::with_capacity(inline_fields_cap);
    let mut dir_buf = Vec::with_capacity(dir_bytes);

    for (fid, payload, spilled) in planned_fields {
        if spilled {
            let orig_len = payload.orig_len();
            blob_field_ids.push(fid);
            match payload {
                FieldPayload::ReuseSpilledBlob { .. } | FieldPayload::PreservedSpilledBlob { .. } => {
                    // Already present unchanged in `dbs.blobs` under `(entity_key, fid)`.
                }
                FieldPayload::Fresh(bytes) => {
                    blobs.push((fid, compress_blob(&bytes)?));
                }
                FieldPayload::ReuseInlineRaw(raw) => {
                    blobs.push((fid, compress_blob(raw)?));
                }
                FieldPayload::ReuseInlineZstd { val, .. } => {
                    let mut bytes = Vec::with_capacity(orig_len);
                    encode_value(val, &mut bytes);
                    if bytes.len() != orig_len {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "reused field length mismatch"));
                    }
                    blobs.push((fid, compress_blob(&bytes)?));
                }
            }
            dir_buf.extend_from_slice(&fid.0.to_le_bytes());
            dir_buf.push(0);
            dir_buf.push(FIELD_FLAG_BLOB);
            let blen =
                u32::try_from(orig_len).map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "blob length > u32"))?;
            dir_buf.extend_from_slice(&blen.to_le_bytes());
        } else {
            let offset = u32::try_from(values_base + values_buf.len())
                .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "inline row offset > u32"))?;
            let fflags = match payload {
                FieldPayload::ReuseInlineRaw(raw) => {
                    values_buf.extend_from_slice(raw);
                    0
                }
                FieldPayload::ReuseInlineZstd { stored, .. } => {
                    values_buf.extend_from_slice(stored);
                    FIELD_FLAG_ZSTD
                }
                FieldPayload::Fresh(bytes) => write_inline_field_fresh(&bytes, &mut values_buf)?,
                FieldPayload::ReuseSpilledBlob { orig_len, val } => {
                    let mut bytes = Vec::with_capacity(orig_len);
                    encode_value(val, &mut bytes);
                    if bytes.len() != orig_len {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "reused field length mismatch"));
                    }
                    write_inline_field_fresh(&bytes, &mut values_buf)?
                }
                FieldPayload::PreservedSpilledBlob { .. } => {
                    unreachable!("PreservedSpilledBlob always has orig_len > INLINE_BLOB_THRESHOLD")
                }
            };
            dir_buf.extend_from_slice(&fid.0.to_le_bytes());
            dir_buf.push(0);
            dir_buf.push(fflags);
            dir_buf.extend_from_slice(&offset.to_le_bytes());
        }
    }

    let mut flags = row.header.flags & FLAG_TRASHED;
    if !blob_field_ids.is_empty() {
        flags |= FLAG_HAS_BLOBS;
    }
    if !row.extra.is_empty() {
        flags |= FLAG_HAS_EXTRA;
    }
    if extra_spilled {
        flags |= FLAG_EXTRA_SPILLED;
    }
    if extra_zstd {
        flags |= FLAG_EXTRA_ZSTD;
    }

    let ext_bytes = row.header.ext_id.as_bytes();
    let mut row_bytes = Vec::with_capacity(40 + ext_bytes.len() + values_base + values_buf.len());
    row_bytes.extend_from_slice(&row.header.type_id.0.to_le_bytes());
    row_bytes.extend_from_slice(&flags.to_le_bytes());
    row_bytes.extend_from_slice(&field_count_u16.to_le_bytes());
    row_bytes.extend_from_slice(&(ext_bytes.len() as u16).to_le_bytes());
    row_bytes.extend_from_slice(&row.header.updated_seq.to_le_bytes());
    row_bytes.extend_from_slice(&row.header.created_at_ms.to_le_bytes());
    row_bytes.extend_from_slice(&row.header.updated_at_ms.to_le_bytes());
    row_bytes.extend_from_slice(&row.header.trashed_at_ms.to_le_bytes());
    row_bytes.extend_from_slice(ext_bytes);
    row_bytes.extend_from_slice(&dir_buf);
    if !inline_extra_stored.is_empty() {
        let elen = u32::try_from(inline_extra_stored.len())
            .map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "extra payload > u32"))?;
        row_bytes.extend_from_slice(&elen.to_le_bytes());
        row_bytes.extend_from_slice(&inline_extra_stored);
    }
    row_bytes.extend_from_slice(&values_buf);

    Ok(EncodedRow { row_bytes, blobs, blob_field_ids })
}

/// Checked cursor over untrusted row/edge/blob bytes (zero raw slice indexing).
struct ByteCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize, err_msg: &'static str) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, err_msg))?;
        let slice = self.buf.get(self.pos..end).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, err_msg))?;
        self.pos = end;
        Ok(slice)
    }

    fn take_array<const N: usize>(&mut self, err_msg: &'static str) -> Result<[u8; N]> {
        self.take(N, err_msg)?.try_into().map_err(|_| ElmdbError::new(ErrorCode::Corrupted, err_msg))
    }

    fn read_u8(&mut self, err_msg: &'static str) -> Result<u8> {
        let [b] = self.take_array::<1>(err_msg)?;
        Ok(b)
    }

    fn read_u16(&mut self, err_msg: &'static str) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take_array::<2>(err_msg)?))
    }

    fn read_u32(&mut self, err_msg: &'static str) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take_array::<4>(err_msg)?))
    }

    fn read_u64(&mut self, err_msg: &'static str) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take_array::<8>(err_msg)?))
    }

    fn read_i64(&mut self, err_msg: &'static str) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take_array::<8>(err_msg)?))
    }

    fn remaining(&self) -> &'a [u8] {
        self.buf.get(self.pos..).unwrap_or(&[])
    }
}

fn read_dir_entry(dir: &[u8], idx: usize) -> Result<(FieldId, u8, usize)> {
    let off = idx.checked_mul(8).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "FieldDir offset overflow"))?;
    let entry: [u8; 8] = dir
        .get(off..off.saturating_add(8))
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated FieldDir"))?;
    let fid = FieldId(u16::from_le_bytes([entry[0], entry[1]]));
    if fid == EXTRA_BLOB_FIELD_ID {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "reserved FieldId(0) in FieldDir"));
    }
    if entry[2] != 0 {
        return Err(ElmdbError::new(
            ErrorCode::Corrupted,
            format!("non-zero FieldDir reserved byte {:#04x}", entry[2]),
        ));
    }
    let fflags = entry[3];
    validate_field_flags(fflags)?;
    let val_off = u32::from_le_bytes([entry[4], entry[5], entry[6], entry[7]]) as usize;
    Ok((fid, fflags, val_off))
}

/// Decodes ONLY the fixed header + borrowed `ext_id: &str` of a `PackedRow` (zero heap allocation,
/// zero decompression, zero field decoding).
pub fn decode_row_header_ref(bytes: &[u8]) -> Result<(RowHeaderRef<'_>, usize)> {
    let mut cur = ByteCursor::new(bytes);
    let type_id = TypeId(cur.read_u16("truncated PackedRow header")?);
    let flags = cur.read_u16("truncated PackedRow header")?;
    validate_row_flags(flags)?;
    let field_count = cur.read_u16("truncated PackedRow header")?;
    let ext_len = usize::from(cur.read_u16("truncated PackedRow header")?);
    if ext_len == 0 || ext_len > MAX_EXT_ID_BYTES {
        return Err(ElmdbError::new(
            ErrorCode::Corrupted,
            format!("corrupt external_id length {ext_len} in PackedRow"),
        ));
    }
    let updated_seq = cur.read_u64("truncated PackedRow header")?;
    let created_at_ms = cur.read_i64("truncated PackedRow header")?;
    let updated_at_ms = cur.read_i64("truncated PackedRow header")?;
    let trashed_at_ms = cur.read_i64("truncated PackedRow header")?;
    let ext_bytes = cur.take(ext_len, "truncated PackedRow external_id")?;
    let ext_id = std::str::from_utf8(ext_bytes)
        .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid UTF-8 external_id in PackedRow"))?;

    Ok((
        RowHeaderRef { type_id, flags, field_count, ext_id, updated_seq, created_at_ms, updated_at_ms, trashed_at_ms },
        cur.pos,
    ))
}

/// Decodes ONLY the fixed header + `ext_id` of a `PackedRow` (zero decompression, zero field decoding!).
pub fn decode_row_header(bytes: &[u8]) -> Result<(RowHeader, usize)> {
    let (hdr, pos) = decode_row_header_ref(bytes)?;
    Ok((hdr.to_owned(), pos))
}

const ZSTD_CHUNK_CAP: usize = 65_536;

elmdb_storage::locks::sync::thread_local! {
    #[allow(clippy::missing_const_for_thread_local)]
    static ZSTD_RAW_DECODER: RefCell<Option<zstd::stream::raw::Decoder<'static>>> = RefCell::new(None);
    #[allow(clippy::missing_const_for_thread_local)]
    static ZSTD_COMPRESSOR: RefCell<Option<zstd::bulk::Compressor<'static>>> = RefCell::new(None);
}

#[cfg(test)]
std::thread_local! {
    static TEST_ZSTD_COMPRESS_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[cfg(not(loom))]
std::thread_local! {
    static TEST_ZSTD_DECOMPRESS_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
#[cfg(not(loom))]
pub(crate) fn test_reset_zstd_decompress_calls() {
    TEST_ZSTD_DECOMPRESS_CALLS.with(|c| c.set(0));
}

#[cfg(test)]
#[cfg(not(loom))]
pub(crate) fn test_zstd_decompress_calls() -> usize {
    TEST_ZSTD_DECOMPRESS_CALLS.with(|c| c.get())
}

/// Level-1 zstd compression reusing a thread-local `zstd::bulk::Compressor` (avoids per-field `ZSTD_CCtx` churn).
/// `None` if it failed, and always under Miri, which cannot run C: the value is stored as it is then.
fn compress_zstd_level1(raw: &[u8]) -> Option<Vec<u8>> {
    if cfg!(miri) {
        return None;
    }
    #[cfg(test)]
    TEST_ZSTD_COMPRESS_CALLS.with(|c| c.set(c.get() + 1));
    ZSTD_COMPRESSOR.with(|cell| {
        let mut slot = cell.borrow_mut();
        let comp = match slot.as_mut() {
            Some(c) => c,
            None => slot.insert(zstd::bulk::Compressor::new(1).ok()?),
        };
        comp.compress(raw).ok()
    })
}

/// Bounded streaming zstd decompression reusing a thread-local raw decoder: eliminates the ~256 KiB
/// per-row `BufReader` + stream buffer allocations of `zstd::stream::Decoder::new`, caps libzstd's
/// window allocation (`WindowLogMax(22)` = 4 MiB), never trusts `expected_len` for upfront allocation
/// above 64 KiB (defeating 4 GiB OOM bomb headers), and enforces `decompressed.len() == expected_len <= max_bytes`.
fn decompress_zstd_bounded(compressed: &[u8], expected_len: usize, max_bytes: usize) -> Result<Vec<u8>> {
    use zstd::stream::raw::{DParameter, Decoder, InBuffer, Operation, OutBuffer};
    #[cfg(test)]
    #[cfg(not(loom))]
    TEST_ZSTD_DECOMPRESS_CALLS.with(|c| c.set(c.get() + 1));
    if expected_len > max_bytes {
        return Err(ElmdbError::new(
            ErrorCode::Corrupted,
            format!("zstd header length {expected_len} exceeds max {max_bytes}"),
        ));
    }
    if compressed.is_empty() {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "empty zstd compressed payload"));
    }
    ZSTD_RAW_DECODER.with(|cell| {
        let mut slot = cell.borrow_mut();
        let dec = match slot.as_mut() {
            Some(dec) => {
                dec.reinit()
                    .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, format!("zstd decoder reinit failed: {e}")))?;
                dec
            }
            None => {
                let mut fresh = Decoder::new()
                    .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, format!("zstd decoder init failed: {e}")))?;
                fresh
                    .set_parameter(DParameter::WindowLogMax(22))
                    .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, format!("zstd window_log_max failed: {e}")))?;
                slot.insert(fresh)
            }
        };
        let mut out = Vec::with_capacity(expected_len.min(ZSTD_CHUNK_CAP));
        let mut in_pos = 0usize;
        loop {
            let before = (in_pos, out.len());
            // Reserve only up to `expected_len` in bounded chunks so `out.capacity()` never
            // doubles past `expected_len`/`MAX_DECOMPRESSED_BYTES`, while still letting `dec.run`
            // consume trailing frame epilogue/checksum bytes once `out.len() == expected_len`
            // (and rejecting any extra decompressed byte via the no-progress guard below).
            let step = expected_len.saturating_sub(out.len()).min(ZSTD_CHUNK_CAP);
            out.reserve_exact(step);
            let in_slice = compressed
                .get(in_pos..)
                .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "zstd input offset out of bounds"))?;
            let mut input = InBuffer::around(in_slice);
            let mut output = OutBuffer::around_pos(&mut out, before.1);
            let remaining = dec
                .run(&mut input, &mut output)
                .map_err(|e| ElmdbError::new(ErrorCode::Corrupted, format!("zstd decompress failed: {e}")))?;
            in_pos += input.pos();
            if remaining == 0 {
                break;
            }
            if (in_pos, out.len()) == before {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "zstd frame truncated or exceeds header length"));
            }
        }
        if in_pos != compressed.len() || out.len() != expected_len {
            return Err(ElmdbError::new(
                ErrorCode::Corrupted,
                format!("zstd decompressed length {} != header {expected_len}", out.len()),
            ));
        }
        Ok(out)
    })
}

/// Computes `(values_base, inline_extra_slice)` past `FieldDir` and any inline `ExtraFields`.
fn inline_extra_bounds(flags: u16, payload: &[u8], dir_end: usize) -> Result<(usize, Option<&[u8]>)> {
    if (flags & FLAG_HAS_EXTRA) != 0 && (flags & FLAG_EXTRA_SPILLED) == 0 {
        let extra_tail = payload
            .get(dir_end..)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated ExtraFields length"))?;
        let mut ecur = ByteCursor::new(extra_tail);
        let extra_len = ecur.read_u32("truncated ExtraFields length")? as usize;
        if extra_len == 0 {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "empty inline ExtraFields payload"));
        }
        let extra_slice = ecur.take(extra_len, "truncated ExtraFields payload")?;
        let values_base = dir_end
            .checked_add(ecur.pos)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "extra payload offset overflow"))?;
        Ok((values_base, Some(extra_slice)))
    } else {
        Ok((dir_end, None))
    }
}

fn preview_prefix(s: &str, preview: Option<u16>) -> &str {
    match preview {
        Some(max) => &s[..s.floor_char_boundary(usize::from(max))],
        None => s,
    }
}

fn decode_projected_value(
    data: &[u8],
    preview: Option<u16>,
    budget: &mut ScanBudget<'_>,
) -> Result<(CanonicalValue, usize)> {
    if preview.is_some()
        && data.first() == Some(&(ValueTag::String as u8))
        && let (ValueRef::String(s), consumed) = decode_value_ref(data)?
    {
        let prefix = preview_prefix(s, preview);
        budget.charge(prefix.len())?;
        return Ok((CanonicalValue::String(prefix.to_owned()), consumed));
    }
    decode_value_budgeted(data, budget)
}

fn decode_inline_field_ref<'a>(
    payload: &'a [u8],
    fflags: u8,
    val_off: usize,
    min_off: usize,
    preview: Option<u16>,
    budget: &mut ScanBudget<'_>,
) -> Result<(DecodedFieldRef<'a>, usize)> {
    if val_off < min_off {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "FieldDir offset out of bounds"));
    }
    let val_slice = payload
        .get(val_off..)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "FieldDir offset out of bounds"))?;
    if (fflags & FIELD_FLAG_ZSTD) != 0 {
        let mut cur = ByteCursor::new(val_slice);
        let orig_len = cur.read_u32("truncated compressed field header")? as usize;
        let comp_len = cur.read_u32("truncated compressed field header")? as usize;
        let comp_bytes = cur.take(comp_len, "truncated compressed field payload")?;
        // Inline declared fields never exceed `INLINE_BLOB_THRESHOLD` (4 KiB); larger values spill to `blobs`.
        budget.with_scratch(orig_len, |budget| {
            let decompressed = decompress_zstd_bounded(comp_bytes, orig_len, INLINE_BLOB_THRESHOLD)?;
            let (val, consumed) = decode_projected_value(&decompressed, preview, budget)?;
            if consumed != decompressed.len() {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in compressed field value"));
            }
            Ok((DecodedFieldRef::Owned(val), cur.pos))
        })
    } else {
        // Peek the tag byte so nested Array/Object values decode in a single pass via `decode_value`
        // rather than parsing once with `decode_value_ref` and a second time with `decode_value`.
        if matches!(val_slice.first().copied(), Some(t) if t == ValueTag::Array as u8 || t == ValueTag::Object as u8) {
            let (val, full_consumed) = decode_value_budgeted(val_slice, budget)?;
            return Ok((DecodedFieldRef::Owned(val), full_consumed));
        }
        let (vr, consumed) = decode_value_ref(val_slice)?;
        let scalar = match vr {
            ValueRef::Null => ScalarRef::Null,
            ValueRef::Bool(b) => ScalarRef::Bool(b),
            ValueRef::Int(i) => ScalarRef::Int(i),
            ValueRef::Float(f) => ScalarRef::Float(f),
            ValueRef::Timestamp { ms, ns } => ScalarRef::Timestamp { ms, ns },
            ValueRef::EntityRef(k) => ScalarRef::EntityRef(k),
            ValueRef::DanglingRef(s) => ScalarRef::DanglingRef(s),
            ValueRef::String(s) => ScalarRef::String(preview_prefix(s, preview)),
            ValueRef::Bytes(b) => ScalarRef::Bytes(b),
            ValueRef::ArrayRaw(_) | ValueRef::ObjectRaw(_) => {
                unreachable!("Array/Object tags handled above in single pass")
            }
        };
        Ok((DecodedFieldRef::Borrowed(scalar), consumed))
    }
}

fn decode_inline_field(
    payload: &[u8],
    fflags: u8,
    val_off: usize,
    min_off: usize,
    preview: Option<u16>,
    budget: &mut ScanBudget<'_>,
) -> Result<(CanonicalValue, usize)> {
    let (field_ref, consumed) = decode_inline_field_ref(payload, fflags, val_off, min_off, preview, budget)?;
    match &field_ref {
        DecodedFieldRef::Borrowed(ScalarRef::String(s) | ScalarRef::DanglingRef(s)) => budget.charge(s.len())?,
        DecodedFieldRef::Borrowed(ScalarRef::Bytes(b)) => budget.charge(b.len())?,
        _ => {}
    }
    Ok((field_ref.into_owned(), consumed))
}

/// Outcome of probing a single `FieldId` in `PackedRowRef`'s 8-byte `FieldDir` without
/// decompressing or decoding any inline payload or spilled blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldDirProbe {
    Inline { fflags: u8, val_off: usize },
    SpilledBlob { expected_len: usize },
}

enum BlobDecodeMode<'a, F> {
    Eager(F),
    PlanOnly(&'a dyn Fn(FieldId) -> Option<u16>),
}

pub type PlannedBlobList = Vec<(FieldId, usize)>;
type FilteredDecodeOut = (PackedRow, bool, PlannedBlobList, PlannedBlobList);

impl<'a> PackedRowRef<'a> {
    /// Parses the fixed header, `ext_id`, `FieldDir`, and inline `ExtraFields` bounds in O(1)
    /// with zero heap allocations.
    pub fn parse(bytes: &'a [u8]) -> Result<Self> {
        let (header, payload_offset) = decode_row_header_ref(bytes)?;
        let payload = bytes
            .get(payload_offset..)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated PackedRow payload"))?;
        let count = usize::from(header.field_count);
        let dir_end = count * 8;
        let dir = payload.get(..dir_end).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated FieldDir"))?;
        let (values_base, inline_extra) = inline_extra_bounds(header.flags, payload, dir_end)?;
        Ok(Self { header, payload, dir, values_base, inline_extra })
    }

    pub fn header(&self) -> RowHeaderRef<'a> {
        self.header
    }

    pub fn field_count(&self) -> usize {
        usize::from(self.header.field_count)
    }

    /// Pure O(log F) binary search in `FieldDir` returning the field's storage location without
    /// decompressing or decoding any inline payload or spilled blob.
    pub fn probe_field_dir(&self, target: FieldId) -> Result<Option<FieldDirProbe>> {
        let mut lo = 0usize;
        let mut hi = self.field_count();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (fid, fflags, val_off) = read_dir_entry(self.dir, mid)?;
            match fid.0.cmp(&target.0) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    if (fflags & FIELD_FLAG_BLOB) != 0 {
                        if !self.header.has_blobs() {
                            return Err(ElmdbError::new(
                                ErrorCode::Corrupted,
                                "FIELD_FLAG_BLOB set without row FLAG_HAS_BLOBS",
                            ));
                        }
                        return Ok(Some(FieldDirProbe::SpilledBlob { expected_len: val_off }));
                    }
                    return Ok(Some(FieldDirProbe::Inline { fflags, val_off }));
                }
            }
        }
        Ok(None)
    }

    /// Decodes a single inline `FieldDirProbe::Inline` hit (`0` decompression unless `FIELD_FLAG_ZSTD` is set on this field).
    pub fn decode_inline_dir_hit(&self, fflags: u8, val_off: usize) -> Result<DecodedFieldRef<'a>> {
        self.decode_inline_dir_hit_budgeted(fflags, val_off, &mut ScanBudget::unbounded())
    }

    pub fn decode_inline_dir_hit_budgeted(
        &self,
        fflags: u8,
        val_off: usize,
        budget: &mut ScanBudget<'_>,
    ) -> Result<DecodedFieldRef<'a>> {
        let (field_ref, _) = decode_inline_field_ref(self.payload, fflags, val_off, self.values_base, None, budget)?;
        Ok(field_ref)
    }

    /// Looks up a single dynamic `extra` field in inline `ExtraFields` without touching any declared
    /// field or spilled blob, skipping non-matching `extra` values in O(1) with zero heap allocations.
    pub fn get_inline_extra_field(&self, target_name: &str) -> Result<Option<CanonicalValue>> {
        let Some(extra_slice) = self.inline_extra else {
            return Ok(None);
        };
        if (self.header.flags & FLAG_EXTRA_ZSTD) != 0 {
            let mut zcur = ByteCursor::new(extra_slice);
            let orig_len = zcur.read_u32("truncated compressed ExtraFields header")? as usize;
            let decompressed = decompress_zstd_bounded(zcur.remaining(), orig_len, INLINE_BLOB_THRESHOLD)?;
            lookup_extra_field_in_slice(&decompressed, target_name)
        } else {
            lookup_extra_field_in_slice(extra_slice, target_name)
        }
    }

    /// Looks up a single declared field via O(log F) binary search in `FieldDir`, returning a
    /// zero-copy `DecodedFieldRef::Borrowed(ScalarRef)` for uncompressed inline scalar fields
    /// without re-parsing the row header or allocating `ext_id`.
    pub fn get_field_ref<'b, F>(&self, target: FieldId, load_blob: F) -> Result<Option<DecodedFieldRef<'a>>>
    where
        F: FnMut(FieldId) -> Result<Option<std::borrow::Cow<'b, [u8]>>>,
    {
        self.get_field_ref_with_bytes(target, load_blob)
    }

    fn get_field_ref_with_bytes<F, B>(&self, target: FieldId, mut load_blob: F) -> Result<Option<DecodedFieldRef<'a>>>
    where
        F: FnMut(FieldId) -> Result<Option<B>>,
        B: AsRef<[u8]>,
    {
        match self.probe_field_dir(target)? {
            None => Ok(None),
            Some(FieldDirProbe::SpilledBlob { expected_len }) => {
                let raw_blob = load_blob(target)?.ok_or_else(|| {
                    ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for field {target:?}"))
                })?;
                let val = decode_spilled_blob_value(expected_len, raw_blob.as_ref())?;
                Ok(Some(DecodedFieldRef::Owned(val)))
            }
            Some(FieldDirProbe::Inline { fflags, val_off }) => Ok(Some(self.decode_inline_dir_hit(fflags, val_off)?)),
        }
    }

    /// Non-reentrant zero-copy inline row decode safe to invoke inside a `KvRead::get_with` /
    /// `get_many_with` closure: decodes the header, inline `ExtraFields` (if `include_extra`), and
    /// matching inline declared fields directly from the borrowed B-tree leaf slice, returning
    /// `(partial_row, need_spilled_extra, ascending_spilled_field_blobs)` for follow-up batch hydration.
    pub fn decode_inline_and_plan_blobs<P>(
        &self,
        include_extra: bool,
        full_decode: bool,
        include: P,
    ) -> Result<(PackedRow, bool, PlannedBlobList)>
    where
        P: Fn(FieldId) -> bool,
    {
        self.decode_inline_and_plan_blobs_budgeted(include_extra, full_decode, include, &mut ScanBudget::unbounded())
    }

    /// Reserve owned row storage as fields are selected. Deferred values are
    /// charged when the caller reads their blobs with the same budget.
    pub fn decode_inline_and_plan_blobs_budgeted<P: Fn(FieldId) -> bool>(
        &self,
        include_extra: bool,
        full_decode: bool,
        include: P,
        budget: &mut ScanBudget<'_>,
    ) -> Result<(PackedRow, bool, PlannedBlobList)> {
        self.decode_projected_budgeted(include_extra, full_decode, include, &|_| None, budget)
    }

    /// Apply UTF-8 prefix requests before retaining inline values. The caller
    /// must pass the same request to the deferred blob decoder.
    pub fn decode_projected_budgeted<P: Fn(FieldId) -> bool>(
        &self,
        include_extra: bool,
        full_decode: bool,
        include: P,
        preview: &dyn Fn(FieldId) -> Option<u16>,
        budget: &mut ScanBudget<'_>,
    ) -> Result<(PackedRow, bool, PlannedBlobList)> {
        let (row, need_extra, planned_blobs, _) = self
            .decode_filtered_inner::<fn(FieldId) -> Result<Option<&'static [u8]>>, P, _, &'static [u8]>(
                include_extra,
                full_decode,
                include,
                |_, _| false,
                BlobDecodeMode::PlanOnly(preview),
                budget,
            )?;
        Ok((row, need_extra, planned_blobs))
    }

    /// Unified filtered row decoder shared by [`decode_row`] (`full_decode = true`),
    /// [`decode_row_skipping_blobs`] (`full_decode = true`, selective `> 4 KiB` blob skip),
    /// and [`decode_row_projected`] (`full_decode = false`).
    fn decode_filtered<F, P, S, B>(
        &self,
        include_extra: bool,
        full_decode: bool,
        include: P,
        skip_blob: S,
        load_blob: F,
    ) -> Result<(PackedRow, Vec<(FieldId, usize)>)>
    where
        F: FnMut(FieldId) -> Result<Option<B>>,
        B: AsRef<[u8]>,
        P: Fn(FieldId) -> bool,
        S: Fn(FieldId, usize) -> bool,
    {
        let (row, _, _, skipped) = self.decode_filtered_inner(
            include_extra,
            full_decode,
            include,
            skip_blob,
            BlobDecodeMode::Eager(load_blob),
            &mut ScanBudget::unbounded(),
        )?;
        Ok((row, skipped))
    }

    fn decode_filtered_inner<F, P, S, B>(
        &self,
        include_extra: bool,
        full_decode: bool,
        include: P,
        skip_blob: S,
        mut blob_mode: BlobDecodeMode<'_, F>,
        budget: &mut ScanBudget<'_>,
    ) -> Result<FilteredDecodeOut>
    where
        F: FnMut(FieldId) -> Result<Option<B>>,
        B: AsRef<[u8]>,
        P: Fn(FieldId) -> bool,
        S: Fn(FieldId, usize) -> bool,
    {
        budget.charge(64 + self.header.ext_id.len())?;
        let header = self.header.to_owned();
        let count = self.field_count();

        let mut extra = BTreeMap::new();
        let mut need_spilled_extra = false;
        if header.has_extra() {
            if header.extra_spilled() {
                if include_extra {
                    match &mut blob_mode {
                        BlobDecodeMode::Eager(load_blob) => {
                            let raw_blob = load_blob(EXTRA_BLOB_FIELD_ID)?.ok_or_else(|| {
                                ElmdbError::new(ErrorCode::Corrupted, "missing spilled ExtraFields blob")
                            })?;
                            decode_spilled_extra_blob_into(raw_blob.as_ref(), &mut extra)?;
                        }
                        BlobDecodeMode::PlanOnly(_) => {
                            need_spilled_extra = true;
                        }
                    }
                }
            } else if let Some(extra_slice) = self.inline_extra
                && include_extra
            {
                if (header.flags & FLAG_EXTRA_ZSTD) != 0 {
                    let mut zcur = ByteCursor::new(extra_slice);
                    let orig_len = zcur.read_u32("truncated compressed ExtraFields header")? as usize;
                    // Inline ExtraFields never exceed `INLINE_BLOB_THRESHOLD` (4 KiB); larger maps spill to `blobs`.
                    budget.with_scratch(orig_len, |budget| {
                        let decompressed = decompress_zstd_bounded(zcur.remaining(), orig_len, INLINE_BLOB_THRESHOLD)?;
                        decode_extra_slice(&decompressed, &mut extra, budget)
                    })?;
                } else {
                    decode_extra_slice(extra_slice, &mut extra, budget)?;
                }
            }
        }

        let mut fields = BTreeMap::new();
        let mut planned_blobs = Vec::new();
        let mut skipped_blobs = Vec::new();
        let mut prev_fid: Option<FieldId> = None;
        let mut prev_inline_off: Option<usize> = None;
        let mut prev_decoded_end = self.values_base;
        let mut saw_blob = header.extra_spilled();
        for i in 0..count {
            let (fid, fflags, val_off) = read_dir_entry(self.dir, i)?;
            if let Some(prev) = prev_fid
                && fid.0 <= prev.0
            {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "FieldDir entries not strictly ascending"));
            }
            prev_fid = Some(fid);
            let is_blob = (fflags & FIELD_FLAG_BLOB) != 0;
            if is_blob {
                if !header.has_blobs() {
                    return Err(ElmdbError::new(
                        ErrorCode::Corrupted,
                        "FIELD_FLAG_BLOB set without row FLAG_HAS_BLOBS",
                    ));
                }
                saw_blob = true;
                if !include(fid) {
                    continue;
                }
                if skip_blob(fid, val_off) {
                    if val_off <= INLINE_BLOB_THRESHOLD {
                        return Err(ElmdbError::new(
                            ErrorCode::InvalidArgument,
                            "cannot skip spilled blob <= INLINE_BLOB_THRESHOLD",
                        ));
                    }
                    skipped_blobs.push((fid, val_off));
                    continue;
                }
                match &mut blob_mode {
                    BlobDecodeMode::Eager(load_blob) => {
                        let raw_blob = load_blob(fid)?.ok_or_else(|| {
                            ElmdbError::new(ErrorCode::Corrupted, format!("missing blob for field {fid:?}"))
                        })?;
                        let v = decode_spilled_blob_value(val_off, raw_blob.as_ref())?;
                        fields.insert(fid, v);
                    }
                    BlobDecodeMode::PlanOnly(_) => {
                        budget.charge(16 + size_of::<CanonicalValue>())?;
                        planned_blobs.push((fid, val_off));
                    }
                }
            } else {
                if val_off < self.values_base || val_off >= self.payload.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "FieldDir offset out of bounds"));
                }
                if let Some(prev_off) = prev_inline_off
                    && val_off <= prev_off
                {
                    return Err(ElmdbError::new(
                        ErrorCode::Corrupted,
                        "FieldDir inline offsets not strictly increasing",
                    ));
                }
                if val_off < prev_decoded_end {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "overlapping inline field payload"));
                }
                if full_decode && val_off != prev_decoded_end {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "gap between inline field payloads"));
                }
                prev_inline_off = Some(val_off);
                if !include(fid) {
                    continue;
                }
                budget.charge(16 + size_of::<CanonicalValue>())?;
                let preview = match &blob_mode {
                    BlobDecodeMode::PlanOnly(request) => request(fid),
                    BlobDecodeMode::Eager(_) => None,
                };
                let (v, consumed) =
                    decode_inline_field(self.payload, fflags, val_off, prev_decoded_end, preview, budget)?;
                prev_decoded_end = val_off
                    .checked_add(consumed)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "inline field end offset overflow"))?;
                fields.insert(fid, v);
            }
        }
        if header.has_blobs() && !saw_blob {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "row FLAG_HAS_BLOBS set without any blob field"));
        }
        if full_decode && prev_decoded_end != self.payload.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in PackedRow payload"));
        }

        Ok((PackedRow { header, fields, extra }, need_spilled_extra, planned_blobs, skipped_blobs))
    }
}

/// Decompresses and decodes a spilled declared-field blob from its borrowed `dbs.blobs` slice.
pub fn decode_spilled_blob_value(expected_len: usize, raw_blob: &[u8]) -> Result<CanonicalValue> {
    decode_spilled_blob_budgeted(expected_len, raw_blob, None, &mut ScanBudget::unbounded())
}

/// Decode a declared field within the outstanding batch allowance. A string
/// preview owns only its UTF-8 prefix, even if the full value is compressed.
pub fn decode_spilled_blob_budgeted(
    expected_len: usize,
    raw_blob: &[u8],
    preview: Option<u16>,
    budget: &mut ScanBudget<'_>,
) -> Result<CanonicalValue> {
    let actual_len = spilled_blob_len(raw_blob)?;
    if expected_len != actual_len {
        return Err(ElmdbError::new(
            ErrorCode::Corrupted,
            format!("FieldDir blob length {expected_len} != decompressed length {actual_len}"),
        ));
    }
    with_blob(raw_blob, budget, |data, budget| {
        let (v, consumed) = decode_projected_value(data, preview, budget)?;
        if consumed != data.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in blob value"));
        }
        Ok(v)
    })
}

/// Decompresses and decodes a spilled `EXTRA_BLOB_FIELD_ID` blob into `out`.
pub fn decode_spilled_extra_blob_into(raw_blob: &[u8], out: &mut BTreeMap<String, CanonicalValue>) -> Result<()> {
    decode_spilled_extra_budgeted(raw_blob, out, &mut ScanBudget::unbounded())
}

pub fn decode_spilled_extra_budgeted(
    raw_blob: &[u8],
    out: &mut BTreeMap<String, CanonicalValue>,
    budget: &mut ScanBudget<'_>,
) -> Result<()> {
    with_blob(raw_blob, budget, |data, budget| decode_extra_slice(data, out, budget))
}

fn with_blob<T>(
    raw_blob: &[u8],
    budget: &mut ScanBudget<'_>,
    decode: impl FnOnce(&[u8], &mut ScanBudget<'_>) -> Result<T>,
) -> Result<T> {
    let scratch = if raw_blob.first() == Some(&1) { spilled_blob_len(raw_blob)? } else { 0 };
    budget.with_scratch(scratch, |budget| decode(&decompress_blob(raw_blob)?, budget))
}

/// Decompresses a spilled `EXTRA_BLOB_FIELD_ID` blob and looks up a single dynamic `extra` field
/// without allocating or decoding non-matching `extra` entries.
pub fn lookup_spilled_extra_blob(raw_blob: &[u8], target_name: &str) -> Result<Option<CanonicalValue>> {
    let extra_slice = decompress_blob(raw_blob)?;
    lookup_extra_field_in_slice(&extra_slice, target_name)
}

fn lookup_extra_field_in_slice(extra_slice: &[u8], target_name: &str) -> Result<Option<CanonicalValue>> {
    let mut cur = ByteCursor::new(extra_slice);
    let extra_count = cur.read_u32("truncated ExtraFields count")? as usize;
    let mut found = None;
    for _ in 0..extra_count {
        let klen = cur.read_u32("truncated extra key len")? as usize;
        let key_bytes = cur.take(klen, "truncated extra key")?;
        let key = std::str::from_utf8(key_bytes)
            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid UTF-8 extra key"))?;
        let consumed = if key == target_name {
            let (val, c) = decode_value(cur.remaining())?;
            found = Some(val);
            c
        } else {
            let (_, c) = decode_value_ref(cur.remaining())?;
            c
        };
        cur.pos = cur
            .pos
            .checked_add(consumed)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "extra value offset overflow"))?;
    }
    if cur.pos != extra_slice.len() {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in ExtraFields"));
    }
    Ok(found)
}

/// Decodes a single declared field via O(log F) binary search in `FieldDir` without decompressing
/// or decoding sibling fields (zero `ext_id` or row-buffer allocation for uncompressed fields).
pub fn decode_single_field<F>(bytes: &[u8], target: FieldId, load_blob: F) -> Result<Option<CanonicalValue>>
where
    F: FnMut(FieldId) -> Result<Option<Vec<u8>>>,
{
    Ok(PackedRowRef::parse(bytes)?.get_field_ref_with_bytes(target, load_blob)?.map(DecodedFieldRef::into_owned))
}

/// Decodes a complete `PackedRow`, loading any spilled blobs via `load_blob`.
pub fn decode_row<F>(bytes: &[u8], load_blob: F) -> Result<PackedRow>
where
    F: FnMut(FieldId) -> Result<Option<Vec<u8>>>,
{
    Ok(PackedRowRef::parse(bytes)?.decode_filtered(true, true, |_| true, |_, _| false, load_blob)?.0)
}

/// Decodes a `PackedRow` while skipping untouched `> INLINE_BLOB_THRESHOLD` spilled blobs
/// matched by `skip_blob(fid, orig_len)`, returning `(row, skipped_blobs)` where `skipped_blobs`
/// is sorted strictly ascending by `FieldId` for [`encode_row_with_reuse_preserving_blobs`].
pub(crate) fn decode_row_skipping_blobs<F, S>(
    bytes: &[u8],
    skip_blob: S,
    load_blob: F,
) -> Result<(PackedRow, Vec<(FieldId, usize)>)>
where
    F: FnMut(FieldId) -> Result<Option<Vec<u8>>>,
    S: Fn(FieldId, usize) -> bool,
{
    PackedRowRef::parse(bytes)?.decode_filtered(true, true, |_| true, skip_blob, load_blob)
}

/// Decodes only declared fields matching `include`, skipping unprojected fields, blobs, and `ExtraFields`.
pub fn decode_row_projected<F, P>(bytes: &[u8], include: P, load_blob: F) -> Result<PackedRow>
where
    F: FnMut(FieldId) -> Result<Option<Vec<u8>>>,
    P: Fn(FieldId) -> bool,
{
    Ok(PackedRowRef::parse(bytes)?.decode_filtered(false, false, include, |_, _| false, load_blob)?.0)
}

fn decode_extra_slice(
    extra_slice: &[u8],
    out: &mut BTreeMap<String, CanonicalValue>,
    budget: &mut ScanBudget<'_>,
) -> Result<()> {
    let mut cur = ByteCursor::new(extra_slice);
    let extra_count = cur.read_u32("truncated ExtraFields count")? as usize;
    for _ in 0..extra_count {
        let klen = cur.read_u32("truncated extra key len")? as usize;
        let key_bytes = cur.take(klen, "truncated extra key")?;
        budget.charge(size_of::<(String, CanonicalValue)>() + klen)?;
        let key = std::str::from_utf8(key_bytes)
            .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid UTF-8 extra key"))?
            .to_owned();
        let (val, consumed) = decode_value_budgeted(cur.remaining(), budget)?;
        cur.pos = cur
            .pos
            .checked_add(consumed)
            .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "extra value offset overflow"))?;
        out.insert(key, val);
    }
    if cur.pos != extra_slice.len() {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in ExtraFields"));
    }
    Ok(())
}

/// Returns the list of `FieldId`s (including `EXTRA_BLOB_FIELD_ID` if spilled) stored in `blobs`.
pub fn blob_field_ids_of(bytes: &[u8]) -> Result<Vec<FieldId>> {
    let (hdr, payload_offset) = decode_row_header_ref(bytes)?;
    if !hdr.has_blobs() {
        return Ok(Vec::new());
    }
    let payload = bytes
        .get(payload_offset..)
        .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated PackedRow payload"))?;
    let count = usize::from(hdr.field_count);
    let dir_end = count * 8;
    let dir = payload.get(..dir_end).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "truncated FieldDir"))?;
    let mut out = Vec::new();
    if hdr.extra_spilled() {
        out.push(EXTRA_BLOB_FIELD_ID);
    }
    for i in 0..count {
        let (fid, fflags, _) = read_dir_entry(dir, i)?;
        if (fflags & FIELD_FLAG_BLOB) != 0 {
            out.push(fid);
        }
    }
    Ok(out)
}

pub fn blob_key(entity: EntityKey, field: FieldId) -> [u8; 10] {
    let e = entity.to_be_bytes();
    let f = field.0.to_be_bytes();
    [e[0], e[1], e[2], e[3], e[4], e[5], e[6], e[7], f[0], f[1]]
}

fn compress_blob(raw: &[u8]) -> Result<Vec<u8>> {
    if let Some(compressed) = compress_zstd_level1(raw)
        && compressed.len() + 5 < raw.len() + 1
    {
        let orig =
            u32::try_from(raw.len()).map_err(|_| ElmdbError::new(ErrorCode::ResourceLimit, "blob exceeds u32"))?;
        let mut out = Vec::with_capacity(5 + compressed.len());
        out.push(0x01);
        out.extend_from_slice(&orig.to_le_bytes());
        out.extend_from_slice(&compressed);
        return Ok(out);
    }
    let mut out = Vec::with_capacity(1 + raw.len());
    out.push(0x00);
    out.extend_from_slice(raw);
    Ok(out)
}

/// Decoded byte count for a spill, available before allocating the decompression buffer.
pub fn spilled_blob_len(stored: &[u8]) -> Result<usize> {
    let mut cur = ByteCursor::new(stored);
    match cur.read_u8("empty blob record")? {
        0x00 => Ok(cur.remaining().len()),
        0x01 => Ok(cur.read_u32("truncated compressed blob")? as usize),
        tag => Err(ElmdbError::new(ErrorCode::Corrupted, format!("unknown blob tag {tag}"))),
    }
}

fn decompress_blob(stored: &[u8]) -> Result<std::borrow::Cow<'_, [u8]>> {
    let mut cur = ByteCursor::new(stored);
    match cur.read_u8("empty blob record")? {
        0x00 => {
            let body = cur.remaining();
            if body.len() > MAX_DECOMPRESSED_BYTES {
                return Err(ElmdbError::new(
                    ErrorCode::Corrupted,
                    format!("uncompressed blob length {} exceeds max {MAX_DECOMPRESSED_BYTES}", body.len()),
                ));
            }
            Ok(std::borrow::Cow::Borrowed(body))
        }
        0x01 => {
            let orig_len = cur.read_u32("truncated compressed blob")? as usize;
            decompress_zstd_bounded(cur.remaining(), orig_len, MAX_DECOMPRESSED_BYTES).map(std::borrow::Cow::Owned)
        }
        other => Err(ElmdbError::new(ErrorCode::Corrupted, format!("unknown blob tag {other}"))),
    }
}

/// Primary edge record stored in `relations` under its `RelKey(u64)`.
#[derive(Debug, Clone, PartialEq)]
pub struct PackedEdge {
    pub key: RelKey,
    pub kind: RelKindId,
    pub src: EntityKey,
    pub dst: EntityKey,
    pub weight: f64,
    pub created_at_ms: i64,
    pub info: Option<CanonicalValue>,
}

impl PackedEdge {
    pub fn encode(&self) -> Vec<u8> {
        let w = if self.weight == 0.0 { 0.0 } else { self.weight };
        let mut out = Vec::with_capacity(48);
        out.extend_from_slice(&self.kind.0.to_le_bytes());
        out.extend_from_slice(&self.src.0.to_le_bytes());
        out.extend_from_slice(&self.dst.0.to_le_bytes());
        out.extend_from_slice(&w.to_bits().to_le_bytes());
        out.extend_from_slice(&self.created_at_ms.to_le_bytes());
        match &self.info {
            Some(v) => {
                out.push(1);
                encode_value(v, &mut out);
            }
            None => out.push(0),
        }
        out
    }

    pub fn decode(key: RelKey, bytes: &[u8]) -> Result<Self> {
        let mut cur = ByteCursor::new(bytes);
        let kind = RelKindId(cur.read_u16("truncated PackedEdge")?);
        let src = EntityKey(cur.read_u64("truncated PackedEdge")?);
        let dst = EntityKey(cur.read_u64("truncated PackedEdge")?);
        let weight = f64::from_bits(cur.read_u64("truncated PackedEdge")?);
        if !weight.is_finite() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "non-finite weight in PackedEdge"));
        }
        let created_at_ms = cur.read_i64("truncated PackedEdge")?;
        let info = match cur.read_u8("truncated PackedEdge")? {
            0 => {
                if !cur.remaining().is_empty() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in PackedEdge"));
                }
                None
            }
            1 => {
                let tail = cur.remaining();
                let (v, consumed) = decode_value(tail)?;
                if consumed != tail.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "trailing bytes in PackedEdge info"));
                }
                Some(v)
            }
            other => {
                return Err(ElmdbError::new(ErrorCode::Corrupted, format!("bad PackedEdge info tag {other}")));
            }
        };
        Ok(Self { key, kind, src, dst, weight, created_at_ms, info })
    }
}

trait FieldMapAccess {
    type Value;
    /// Iterates present `(FieldId, Value)` entries in strictly descending `FieldId` order so the
    /// first archived field encountered in any archived-name group is automatically the winner.
    fn into_entries_rev(self) -> impl Iterator<Item = (FieldId, Self::Value)>;
}

impl FieldMapAccess for BTreeMap<FieldId, CanonicalValue> {
    type Value = CanonicalValue;
    fn into_entries_rev(self) -> impl Iterator<Item = (FieldId, CanonicalValue)> {
        self.into_iter().rev()
    }
}

impl<'a> FieldMapAccess for &'a BTreeMap<FieldId, CanonicalValue> {
    type Value = &'a CanonicalValue;
    fn into_entries_rev(self) -> impl Iterator<Item = (FieldId, &'a CanonicalValue)> {
        self.iter().rev().map(|(&fid, v)| (fid, v))
    }
}

trait ExtraMapAccess {
    type Key;
    type Value;
    fn contains_name(&self, name: &str) -> bool;
    fn key_str(k: &Self::Key) -> &str;
    fn key_into_string(k: Self::Key) -> String;
    fn into_entries(self) -> impl Iterator<Item = (Self::Key, Self::Value)>;
}

impl ExtraMapAccess for BTreeMap<String, CanonicalValue> {
    type Key = String;
    type Value = CanonicalValue;
    fn contains_name(&self, name: &str) -> bool {
        self.contains_key(name)
    }
    fn key_str(k: &String) -> &str {
        k.as_str()
    }
    fn key_into_string(k: String) -> String {
        k
    }
    fn into_entries(self) -> impl Iterator<Item = (String, CanonicalValue)> {
        self.into_iter()
    }
}

impl<'a> ExtraMapAccess for &'a BTreeMap<String, CanonicalValue> {
    type Key = &'a String;
    type Value = &'a CanonicalValue;
    fn contains_name(&self, name: &str) -> bool {
        self.contains_key(name)
    }
    fn key_str(k: &&'a String) -> &'a str {
        k.as_str()
    }
    fn key_into_string(k: &'a String) -> String {
        k.clone()
    }
    fn into_entries(self) -> impl Iterator<Item = (&'a String, &'a CanonicalValue)> {
        self.iter()
    }
}

/// Single authoritative 3-tier field resolution engine shared by `resolve_row_fields_parts`
/// and `visit_resolved_row_fields_owned`.
///
/// Precedence: **Active Declared (exclusively owns its name) > Extra > Archived Declared (highest `FieldId`)**.
/// Runs in true `O(present_fields + extra_fields)` time via dense `FieldId` array indexing and
/// descending `FieldId` iteration — independent of total schema field count.
fn visit_resolved_fields_impl<FMap, EMap, V, E>(
    tdef: &TypeDef,
    packed_fields: FMap,
    extra: EMap,
    mut emit: impl FnMut(String, V) -> std::result::Result<(), E>,
) -> std::result::Result<(), E>
where
    FMap: FieldMapAccess<Value = V>,
    EMap: ExtraMapAccess<Value = V>,
{
    let lookup = tdef.field_lookup();
    let fields = tdef.fields();
    // Inline 64-group bitmask covers <= 64 archived field names with zero heap allocation;
    // `seen_hi` is pre-sized once only when a type has > 64 distinct archived field names.
    let mut seen_lo = 0u64;
    let hi_words = lookup.archived_group_count().saturating_sub(64).div_ceil(64);
    let mut seen_hi: Vec<u64> = vec![0u64; hi_words];

    for (fid, v) in packed_fields.into_entries_rev() {
        let Some(idx) = lookup.index_by_id(fid) else {
            continue;
        };
        let Some(fdef) = fields.get(idx) else {
            continue;
        };
        if !fdef.archived {
            // Tier 1 (highest): Active declared field.
            emit(fdef.name.clone(), v)?;
        } else if let Some(gid) = lookup.archived_group_of(fid) {
            // Tier 3 (lowest): Archived declared field not shadowed by an active field.
            if extra.contains_name(&fdef.name) {
                continue;
            }
            let already_seen = if gid < 64 {
                let bit = 1u64 << gid;
                let was = (seen_lo & bit) != 0;
                seen_lo |= bit;
                was
            } else {
                let word = (gid as usize - 64) / 64;
                let bit = 1u64 << (gid & 63);
                if let Some(slot) = seen_hi.get_mut(word) {
                    let was = (*slot & bit) != 0;
                    *slot |= bit;
                    was
                } else {
                    false
                }
            };
            if !already_seen {
                emit(fdef.name.clone(), v)?;
            }
        }
    }

    // Tier 2: Extra fields (override archived fields of the same name; excluded if an active
    // declared field owns the name).
    for (k, v) in extra.into_entries() {
        if !lookup.active_by_name.contains_key(EMap::key_str(&k)) {
            emit(EMap::key_into_string(k), v)?;
        }
    }
    Ok(())
}

/// Visits only the winning `(name, value)` pairs of an owned row using the canonical 3-tier
/// precedence (`Active Declared > Extra > Archived Declared (highest FieldId)`), moving values
/// out of `packed_fields` and `extra` without cloning and without touching shadowed losers.
pub fn visit_resolved_row_fields_owned<F, E>(
    tdef: &TypeDef,
    packed_fields: BTreeMap<FieldId, CanonicalValue>,
    extra: BTreeMap<String, CanonicalValue>,
    emit: F,
) -> std::result::Result<(), E>
where
    F: FnMut(String, CanonicalValue) -> std::result::Result<(), E>,
{
    visit_resolved_fields_impl(tdef, packed_fields, extra, emit)
}

/// Single authoritative 3-tier field resolution across engine, query, and protocol layers.
///
/// Precedence: **Active Declared (exclusively owns its name) > Extra > Archived Declared (highest `FieldId`)**.
/// When a field name is actively declared on `tdef`, only its active `FieldId` value is visible
/// (so `get()`, `getField()`, `query(Rows)`, filters, and indexes always agree 100% and an unset
/// declared field never resurrects a stale shadowed `extra` or archived entry). When no active
/// declared field owns a name, `extra` beats archived declared fields, and among archived declared
/// fields the highest `FieldId` wins.
pub fn resolve_row_fields_parts(
    tdef: &TypeDef,
    packed_fields: &BTreeMap<FieldId, CanonicalValue>,
    extra: &BTreeMap<String, CanonicalValue>,
) -> BTreeMap<String, CanonicalValue> {
    let mut out = BTreeMap::new();
    let Ok(()) =
        visit_resolved_fields_impl::<_, _, _, std::convert::Infallible>(tdef, packed_fields, extra, |name, val| {
            let prev = out.insert(name, val.clone());
            debug_assert!(prev.is_none(), "visit_resolved_fields_impl must emit each winning field name at most once");
            Ok(())
        });
    out
}

/// Resolves all fields of a `PackedRow` using the canonical 3-tier precedence
/// (`Active Declared > Extra > Archived`).
pub fn resolve_row_fields(tdef: &TypeDef, packed: &PackedRow) -> BTreeMap<String, CanonicalValue> {
    resolve_row_fields_parts(tdef, &packed.fields, &packed.extra)
}

/// Resolves a single named field of a `PackedRow` using the canonical 3-tier precedence
/// (`Active Declared > Extra > Archived Declared (highest FieldId)`).
pub fn resolve_single_field(tdef: &TypeDef, packed: &PackedRow, name: &str) -> Option<CanonicalValue> {
    let lookup = tdef.field_lookup();
    let fields = tdef.fields();
    if let Some(&idx) = lookup.active_by_name.get(name) {
        return fields.get(idx).and_then(|fdef| packed.fields.get(&fdef.id).cloned());
    }
    if let Some(v) = packed.extra.get(name) {
        return Some(v.clone());
    }
    lookup
        .archived_by_name
        .get(name)?
        .iter()
        .find_map(|&idx| fields.get(idx).and_then(|fdef| packed.fields.get(&fdef.id).cloned()))
}

#[cfg(test)]
fn make_trashed_flags(trashed: bool) -> u16 {
    if trashed { FLAG_TRASHED } else { 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_and_preview_account_for_owned_fields_and_only_live_scratch() {
        let row = make_row(
            "doc",
            BTreeMap::from([
                (FieldId(1), CanonicalValue::String("abc".into())),
                (FieldId(2), CanonicalValue::Bytes(vec![4, 5])),
                (FieldId(3), CanonicalValue::String("a界".repeat(2048))),
            ]),
            BTreeMap::new(),
        );
        let encoded = encode_row(&row).unwrap();
        let view = PackedRowRef::parse(&encoded.row_bytes).unwrap();
        let retained = 64 + row.header.ext_id.len() + 3 * (16 + size_of::<CanonicalValue>()) + 3 + 2;
        let mut used = 0;
        let mut budget = ScanBudget::new(&mut used, retained, None);
        let (inline, _, spills) =
            view.decode_inline_and_plan_blobs_budgeted(false, true, |_| true, &mut budget).unwrap();
        assert_eq!(inline.fields.len(), 2);
        assert_eq!(budget.used(), retained);
        let [(field, size)] = spills.as_slice() else { panic!("expected one spill") };
        let compressed = &encoded.blobs[0].1;
        assert_eq!(compressed[0], 1);
        let mut plain = vec![0];
        encode_value(&row.fields[field], &mut plain);
        // A three-byte preview ends inside 界. Only the leading 'a' survives.
        for (bytes, scratch) in [(compressed, *size), (&plain, 0)] {
            let mut budget = ScanBudget::new(&mut used, retained + scratch, None);
            assert_eq!(
                decode_spilled_blob_budgeted(*size, bytes, Some(3), &mut budget).unwrap_err().code,
                ErrorCode::ResourceLimit
            );
            assert_eq!(budget.used(), retained);
            let mut budget = ScanBudget::new(&mut used, retained + scratch + 1, None);
            let preview = decode_spilled_blob_budgeted(*size, bytes, Some(3), &mut budget).unwrap();
            assert_eq!(preview, CanonicalValue::String("a".into()));
            assert_eq!(budget.used(), retained + 1);
            budget.release(1);
        }
    }

    #[test]
    fn inline_previews_keep_only_complete_characters_and_release_decompression_scratch() {
        let short = CanonicalValue::String("a界".into());
        let compressed = CanonicalValue::String("a界".repeat(512));
        let fields = BTreeMap::from([(FieldId(1), short.clone()), (FieldId(2), compressed), (FieldId(3), short)]);
        let row = make_row("doc", fields, BTreeMap::new());
        let encoded = encode_row(&row).unwrap();
        let view = PackedRowRef::parse(&encoded.row_bytes).unwrap();
        let mut used = 0;
        let mut budget = ScanBudget::new(&mut used, INLINE_BLOB_THRESHOLD, None);
        let preview = |fid: FieldId| (fid != FieldId(3)).then_some(3);
        let (projected, _, spills) =
            view.decode_projected_budgeted(false, true, |_| true, &preview, &mut budget).unwrap();
        assert!(spills.is_empty());
        assert_eq!(projected.fields[&FieldId(1)], CanonicalValue::String("a".into()));
        assert_eq!(projected.fields[&FieldId(2)], projected.fields[&FieldId(1)]);
        assert_eq!(projected.fields[&FieldId(3)], row.fields[&FieldId(3)]);
        assert_eq!(budget.used(), 64 + row.header.ext_id.len() + 3 * (16 + size_of::<CanonicalValue>()) + 1 + 1 + 4);
    }

    #[test]
    fn packed_row_spills_blobs_over_4kb_and_supports_single_field_lookup() {
        let big = "x".repeat(5000);
        let mut fields = BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::String("short".into()));
        fields.insert(FieldId(2), CanonicalValue::String(big.clone()));
        fields.insert(FieldId(3), CanonicalValue::Int(42));
        let mut extra = BTreeMap::new();
        extra.insert("dyn_key".into(), CanonicalValue::Bool(true));

        let row = PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: 3,
                ext_id: "Doc-1".into(),
                updated_seq: 7,
                created_at_ms: 100,
                updated_at_ms: 200,
                trashed_at_ms: 0,
            },
            fields,
            extra,
        };

        let encoded = encode_row(&row).unwrap();
        assert_eq!(encoded.blob_field_ids, vec![FieldId(2)]);
        assert_eq!(blob_field_ids_of(&encoded.row_bytes).unwrap(), vec![FieldId(2)]);
        assert!(encoded.row_bytes.len() < 256);

        let blob_map: BTreeMap<FieldId, Vec<u8>> = encoded.blobs.into_iter().collect();
        let f3 = decode_single_field(&encoded.row_bytes, FieldId(3), |_| panic!("should not read blob")).unwrap();
        assert_eq!(f3, Some(CanonicalValue::Int(42)));

        let decoded = decode_row(&encoded.row_bytes, |fid| Ok(blob_map.get(&fid).cloned())).unwrap();
        assert_eq!(decoded.fields.get(&FieldId(2)), Some(&CanonicalValue::String(big)));
        assert_eq!(decoded.extra.get("dyn_key"), Some(&CanonicalValue::Bool(true)));

        // Projected decode must skip unprojected blobs and inline extra fields completely.
        let projected =
            decode_row_projected(&encoded.row_bytes, |fid| fid == FieldId(3), |_| panic!("must not read blob"))
                .unwrap();
        assert_eq!(projected.fields.len(), 1);
        assert_eq!(projected.fields.get(&FieldId(3)), Some(&CanonicalValue::Int(42)));
        assert!(projected.extra.is_empty());
    }

    #[test]
    fn large_extra_fields_spill_and_zstd_bomb_header_is_rejected_without_oom() {
        let mut extra = BTreeMap::new();
        extra.insert("huge".into(), CanonicalValue::String("Z".repeat(6000)));
        let row = PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: 0,
                ext_id: "Doc-2".into(),
                updated_seq: 1,
                created_at_ms: 0,
                updated_at_ms: 0,
                trashed_at_ms: 0,
            },
            fields: BTreeMap::new(),
            extra,
        };
        let encoded = encode_row(&row).unwrap();
        assert!(encoded.blob_field_ids.contains(&EXTRA_BLOB_FIELD_ID));
        assert_eq!(blob_field_ids_of(&encoded.row_bytes).unwrap(), vec![EXTRA_BLOB_FIELD_ID]);
        let (ehdr, _) = decode_row_header(&encoded.row_bytes).unwrap();
        assert_eq!(ehdr.flags & FLAG_EXTRA_ZSTD, 0, "spilled extra must not also be stored inline as zstd");
        assert!(encoded.row_bytes.len() < 128, "spilled extra must not bloat inline row bytes");
        let blob_map: BTreeMap<FieldId, Vec<u8>> = encoded.blobs.into_iter().collect();
        let decoded = decode_row(&encoded.row_bytes, |fid| Ok(blob_map.get(&fid).cloned())).unwrap();
        assert_eq!(decoded.extra.get("huge"), Some(&CanonicalValue::String("Z".repeat(6000))));
        // Projected decode must skip spilled ExtraFields blob completely.
        let projected_extra =
            decode_row_projected(&encoded.row_bytes, |_| false, |_| panic!("must not read spilled extra")).unwrap();
        assert!(projected_extra.fields.is_empty());
        assert!(projected_extra.extra.is_empty());

        // Corrupt zstd length header to u32::MAX -> rejected cleanly with Corrupted (never OOMs!).
        let fake_bomb = [0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0x00];
        let err = decompress_blob(&fake_bomb).unwrap_err();
        assert_eq!(err.code, ErrorCode::Corrupted);

        // Multi-chunk (> 64 KiB) streaming decompression, exact-max boundary, zip-bomb truncation,
        // short-output mismatch, truncated frame, and empty compressed payload.
        let large_plain: Vec<u8> = (0..(96 * 1024)).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
        let large_comp = zstd::bulk::compress(&large_plain, 1).unwrap();
        let large_out = decompress_zstd_bounded(&large_comp, large_plain.len(), large_plain.len()).unwrap();
        assert_eq!(large_out, large_plain, "multi-chunk >64KiB blob must roundtrip at exact max_bytes boundary");
        assert!(
            large_out.capacity() <= large_plain.len(),
            "reserve_exact must never double capacity past expected_len: cap={} len={}",
            large_out.capacity(),
            large_plain.len()
        );
        // Header claims 1 byte smaller than actual decompressed output (zip-bomb boundary).
        assert_eq!(
            decompress_zstd_bounded(&large_comp, large_plain.len() - 1, MAX_DECOMPRESSED_BYTES).unwrap_err().code,
            ErrorCode::Corrupted
        );
        // Header claims smaller length than actual decompressed output (zip bomb).
        assert_eq!(
            decompress_zstd_bounded(&large_comp, 100, MAX_DECOMPRESSED_BYTES).unwrap_err().code,
            ErrorCode::Corrupted
        );
        // Header claims larger length than actual decompressed output.
        assert_eq!(
            decompress_zstd_bounded(&large_comp, large_plain.len() + 10, MAX_DECOMPRESSED_BYTES).unwrap_err().code,
            ErrorCode::Corrupted
        );
        // Truncated zstd frame.
        assert_eq!(
            decompress_zstd_bounded(&large_comp[..large_comp.len() / 2], large_plain.len(), MAX_DECOMPRESSED_BYTES)
                .unwrap_err()
                .code,
            ErrorCode::Corrupted
        );
        // Trailing garbage after a valid zstd frame.
        let mut with_trailing = large_comp.clone();
        with_trailing.push(0xAA);
        assert_eq!(
            decompress_zstd_bounded(&with_trailing, large_plain.len(), MAX_DECOMPRESSED_BYTES).unwrap_err().code,
            ErrorCode::Corrupted
        );
        // Highly compressible > 128 KiB payload ensures multi-chunk draining after all input is consumed.
        let repeat_plain = vec![b'A'; 160 * 1024];
        let repeat_comp = zstd::bulk::compress(&repeat_plain, 1).unwrap();
        assert_eq!(
            decompress_zstd_bounded(&repeat_comp, repeat_plain.len(), MAX_DECOMPRESSED_BYTES).unwrap(),
            repeat_plain
        );
        // Checksummed frame whose payload equals `ZSTD_CHUNK_CAP` verifies trailing epilogue
        // consumption when `out.len() == expected_len` without extra allocation.
        let mut comp_with_cksum = zstd::bulk::Compressor::new(1).unwrap();
        comp_with_cksum.include_checksum(true).unwrap();
        let cksum_plain: Vec<u8> = (0..ZSTD_CHUNK_CAP).map(|i| ((i * 17 + 3) & 0xff) as u8).collect();
        let cksum_comp = comp_with_cksum.compress(&cksum_plain).unwrap();
        let cksum_out = decompress_zstd_bounded(&cksum_comp, cksum_plain.len(), MAX_DECOMPRESSED_BYTES).unwrap();
        assert_eq!(cksum_out, cksum_plain);
        assert!(cksum_out.capacity() <= cksum_plain.len());
        // Empty compressed payload.
        assert_eq!(decompress_zstd_bounded(&[], 0, MAX_DECOMPRESSED_BYTES).unwrap_err().code, ErrorCode::Corrupted);
    }

    #[test]
    fn golden_bytes_packed_row_and_edge() {
        let mut fields = BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::Int(42));
        let row = PackedRow {
            header: RowHeader {
                type_id: TypeId(2),
                flags: 0,
                field_count: 1,
                ext_id: "e1".into(),
                updated_seq: 3,
                created_at_ms: 100,
                updated_at_ms: 200,
                trashed_at_ms: 0,
            },
            fields,
            extra: BTreeMap::new(),
        };
        let encoded = encode_row(&row).unwrap();
        let expected_row: &[u8] = &[
            2, 0, // type_id = 2
            0, 0, // flags = 0
            1, 0, // field_count = 1
            2, 0, // ext_len = 2
            3, 0, 0, 0, 0, 0, 0, 0, // updated_seq = 3
            100, 0, 0, 0, 0, 0, 0, 0, // created_at_ms = 100
            200, 0, 0, 0, 0, 0, 0, 0, // updated_at_ms = 200
            0, 0, 0, 0, 0, 0, 0, 0, // trashed_at_ms = 0
            b'e', b'1', // ext_id = "e1"
            1, 0, 0, 0, 8, 0, 0, 0, // FieldDir[0]: fid=1, res=0, fflags=0, val_off=8
            0x03, 42, 0, 0, 0, 0, 0, 0, 0, // Int(42)
        ];
        assert_eq!(encoded.row_bytes.as_slice(), expected_row);
        let decoded = decode_row(expected_row, |_| Ok(None)).unwrap();
        assert_eq!(decoded, row);

        let edge = PackedEdge {
            key: RelKey(5),
            kind: RelKindId(1),
            src: EntityKey(10),
            dst: EntityKey(20),
            weight: 1.5,
            created_at_ms: 300,
            info: Some(CanonicalValue::Bool(true)),
        };
        let edge_bytes = edge.encode();
        let expected_edge: &[u8] = &[
            1, 0, // kind = 1
            10, 0, 0, 0, 0, 0, 0, 0, // src = 10
            20, 0, 0, 0, 0, 0, 0, 0, // dst = 20
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xF8, 0x3F, // weight = 1.5
            0x2C, 0x01, 0, 0, 0, 0, 0, 0,    // created_at_ms = 300
            1,    // has_info = 1
            0x02, // Bool(true)
        ];
        assert_eq!(edge_bytes.as_slice(), expected_edge);
        assert_eq!(PackedEdge::decode(RelKey(5), expected_edge).unwrap(), edge);
    }

    #[test]
    fn inline_row_cap_spilling_blob_field_ids_and_uncompressed_blob_limit() {
        // 1. Row with total inline <= MAX_INLINE_ROW_BYTES spills nothing; > MAX_INLINE_ROW_BYTES
        //    spills only the largest inline fields (skipping already-spilled fields).
        let mut fields = BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::String("a".repeat(3500)));
        fields.insert(FieldId(2), CanonicalValue::String("b".repeat(3500)));
        fields.insert(FieldId(3), CanonicalValue::String("c".repeat(3500)));
        fields.insert(FieldId(4), CanonicalValue::String("d".repeat(3500)));
        fields.insert(FieldId(5), CanonicalValue::String("e".repeat(3500)));
        fields.insert(FieldId(6), CanonicalValue::String("f".repeat(5000))); // individually spilled > 4 KiB
        fields.insert(FieldId(7), CanonicalValue::Int(7)); // small inline
        let row = PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: fields.len() as u16,
                ext_id: "r1".into(),
                updated_seq: 1,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
            },
            fields,
            extra: BTreeMap::new(),
        };
        let enc = encode_row(&row).unwrap();
        // Field 6 was already spilled, plus at least one 3500-byte inline field spilled to stay <= 16 KiB,
        // while small inline Field 7 remained inline!
        let blob_ids = blob_field_ids_of(&enc.row_bytes).unwrap();
        assert!(blob_ids.contains(&FieldId(6)));
        assert!(blob_ids.len() >= 2 && blob_ids.len() < 7);
        assert!(!blob_ids.contains(&FieldId(7)));
        let blob_map: BTreeMap<FieldId, Vec<u8>> = enc.blobs.into_iter().collect();
        let dec = decode_row(&enc.row_bytes, |fid| Ok(blob_map.get(&fid).cloned())).unwrap();
        assert_eq!(dec.fields, row.fields);
        assert_eq!(dec.extra, row.extra);

        // Exact boundary check for `inline_total == MAX_INLINE_ROW_BYTES`: must NOT spill!
        let mut exact_fields = BTreeMap::new();
        // 4 fields * 4096 bytes each = 16384 == MAX_INLINE_ROW_BYTES (no individual field > 4096).
        // Each String has 5-byte wire header -> 4091-byte string encodes to 4096 bytes.
        for i in 1..=4u16 {
            exact_fields.insert(FieldId(i), CanonicalValue::String("x".repeat(4091)));
        }
        let exact_row = PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: 4,
                ext_id: "exact".into(),
                updated_seq: 1,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
            },
            fields: exact_fields,
            extra: BTreeMap::new(),
        };
        let exact_enc = encode_row(&exact_row).unwrap();
        assert!(exact_enc.blobs.is_empty(), "inline_total == MAX_INLINE_ROW_BYTES must not spill");

        // 2. Uncompressed blob length limit: exact MAX_DECOMPRESSED_BYTES ok, > MAX_DECOMPRESSED_BYTES rejected!
        let mut at_max = vec![0u8; 1 + MAX_DECOMPRESSED_BYTES];
        at_max[0] = 0x00;
        assert_eq!(decompress_blob(&at_max).unwrap().len(), MAX_DECOMPRESSED_BYTES);
        at_max.extend_from_slice(&[0u8; 2]);
        assert_eq!(decompress_blob(&at_max).unwrap_err().code, ErrorCode::Corrupted);
    }

    fn make_row(
        ext_id: &str,
        fields: BTreeMap<FieldId, CanonicalValue>,
        extra: BTreeMap<String, CanonicalValue>,
    ) -> PackedRow {
        PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: fields.len() as u16,
                ext_id: ext_id.into(),
                updated_seq: 9,
                created_at_ms: 10,
                updated_at_ms: 20,
                trashed_at_ms: 0,
            },
            fields,
            extra,
        }
    }

    #[test]
    fn per_field_zstd_skips_corrupted_siblings_on_single_and_projected_reads() {
        let big_body = "repeated sentence for zstd compression. ".repeat(30); // ~1200 B (< 4 KiB)
        let mut incompressible = Vec::with_capacity(300);
        let mut x: u32 = 0x1234_5678;
        for _ in 0..300 {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            incompressible.push((x & 0xff) as u8);
        }
        let mut fields = BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::String("short-title".into()));
        fields.insert(FieldId(2), CanonicalValue::String(big_body.clone()));
        fields.insert(FieldId(3), CanonicalValue::Bytes(incompressible));
        let mut extra = BTreeMap::new();
        extra.insert("notes".into(), CanonicalValue::String("extra compressible text ".repeat(25)));

        let row = make_row("Msg-1", fields, extra);
        let enc = encode_row(&row).unwrap();
        assert!(enc.blobs.is_empty());
        let (hdr, payload_off) = decode_row_header(&enc.row_bytes).unwrap();
        assert_ne!(hdr.flags & FLAG_EXTRA_ZSTD, 0, "large compressible inline extra must be zstd-compressed");

        // Field 1 uncompressed, Field 2 FIELD_FLAG_ZSTD, Field 3 uncompressed (incompressible).
        let dir = &enc.row_bytes[payload_off..payload_off + 3 * 8];
        let (f1, fl1, _) = read_dir_entry(dir, 0).unwrap();
        let (f2, fl2, off2) = read_dir_entry(dir, 1).unwrap();
        let (f3, fl3, _) = read_dir_entry(dir, 2).unwrap();
        assert_eq!((f1, fl1), (FieldId(1), 0));
        assert_eq!((f2, fl2), (FieldId(2), FIELD_FLAG_ZSTD));
        assert_eq!((f3, fl3), (FieldId(3), 0));

        let dec = decode_row(&enc.row_bytes, |_| Ok(None)).unwrap();
        assert_eq!(dec.fields, row.fields);
        assert_eq!(dec.extra, row.extra);
        assert_eq!(
            decode_single_field(&enc.row_bytes, FieldId(2), |_| Ok(None)).unwrap(),
            Some(CanonicalValue::String(big_body))
        );

        // Corrupt Field 2's compressed bytes AND compressed inline ExtraFields:
        // reading Field 1 via decode_single_field OR decode_row_projected MUST STILL SUCCEED!
        let mut corrupted = enc.row_bytes.clone();
        corrupted[payload_off + off2 + 8] ^= 0xFF;
        corrupted[payload_off + off2 + 9] ^= 0xFF;
        corrupted[payload_off + 3 * 8 + 8] ^= 0xFF;

        assert_eq!(
            decode_single_field(&corrupted, FieldId(1), |_| Ok(None)).unwrap(),
            Some(CanonicalValue::String("short-title".into()))
        );
        let proj = decode_row_projected(&corrupted, |fid| fid == FieldId(1), |_| Ok(None)).unwrap();
        assert_eq!(proj.fields.get(&FieldId(1)), Some(&CanonicalValue::String("short-title".into())));
        assert!(proj.extra.is_empty());

        // Reading corrupted sibling or full row fails closed.
        assert_eq!(decode_single_field(&corrupted, FieldId(2), |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);
        assert_eq!(decode_row(&corrupted, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);
    }

    #[test]
    fn row_and_field_flags_reject_unknown_and_impossible_combinations() {
        let mut fields = BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::String("short".into()));
        let row = make_row("F-1", fields, BTreeMap::new());
        let enc = encode_row(&row).unwrap();
        let (_, payload_off) = decode_row_header(&enc.row_bytes).unwrap();

        // Unknown row flag (bit 1) and impossible flag combinations all fail closed everywhere.
        let bad_row_flags: &[u16] = &[
            1 << 1,                                                                 // no flag
            FLAG_EXTRA_ZSTD,                                                        // extra_zstd without has_extra
            FLAG_EXTRA_ZSTD | FLAG_HAS_EXTRA | FLAG_EXTRA_SPILLED | FLAG_HAS_BLOBS, // extra_zstd + extra_spilled
            FLAG_EXTRA_SPILLED | FLAG_HAS_BLOBS,                                    // extra_spilled without has_extra
            FLAG_EXTRA_SPILLED | FLAG_HAS_EXTRA,                                    // extra_spilled without has_blobs
        ];
        for &bad_flags in bad_row_flags {
            let mut bad = enc.row_bytes.clone();
            bad[2..4].copy_from_slice(&bad_flags.to_le_bytes());
            assert_eq!(decode_row_header(&bad).unwrap_err().code, ErrorCode::Corrupted, "flags=0x{bad_flags:04x}");
            assert_eq!(
                decode_single_field(&bad, FieldId(1), |_| Ok(None)).unwrap_err().code,
                ErrorCode::Corrupted,
                "flags=0x{bad_flags:04x}"
            );
            assert_eq!(blob_field_ids_of(&bad).unwrap_err().code, ErrorCode::Corrupted, "flags=0x{bad_flags:04x}");
        }

        // FieldDir impossible combination (0x03 = BLOB | ZSTD) and unknown bit (0x10) fail closed.
        for &bad_fflags in &[FIELD_FLAG_BLOB | FIELD_FLAG_ZSTD, 1u8 << 4] {
            let mut bad = enc.row_bytes.clone();
            bad[payload_off + 3] = bad_fflags;
            assert_eq!(
                decode_single_field(&bad, FieldId(1), |_| Ok(None)).unwrap_err().code,
                ErrorCode::Corrupted,
                "fflags=0x{bad_fflags:02x}"
            );
            assert_eq!(
                decode_row(&bad, |_| Ok(None)).unwrap_err().code,
                ErrorCode::Corrupted,
                "fflags=0x{bad_fflags:02x}"
            );
            assert_eq!(
                decode_row_projected(&bad, |_| true, |_| Ok(None)).unwrap_err().code,
                ErrorCode::Corrupted,
                "fflags=0x{bad_fflags:02x}"
            );
        }

        assert_eq!(
            KNOWN_ROW_FLAGS,
            FLAG_TRASHED | FLAG_HAS_BLOBS | FLAG_HAS_EXTRA | FLAG_EXTRA_SPILLED | FLAG_EXTRA_ZSTD
        );
        assert!(!should_store_zstd(256, 248, 8));
        assert!(should_store_zstd(256, 247, 8));
        assert!(!should_store_zstd(256, 252, 8));
        assert!(should_store_zstd(256, 100, 8));
        assert!(!should_store_zstd(256, 252, 4));
        assert!(should_store_zstd(256, 251, 4));
    }

    #[test]
    fn decode_row_header_meta_enforces_ext_id_utf8_and_length_bounds() {
        let row = make_row("Meta-1", BTreeMap::from([(FieldId(1), CanonicalValue::Int(7))]), BTreeMap::new());
        let enc = encode_row(&row).unwrap();

        let mut bad_utf8 = enc.row_bytes.clone();
        bad_utf8[40] = 0xFF;
        assert_eq!(decode_single_field(&bad_utf8, FieldId(1), |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);

        let mut zero_ext = enc.row_bytes.clone();
        zero_ext[6..8].copy_from_slice(&0u16.to_le_bytes());
        assert_eq!(decode_single_field(&zero_ext, FieldId(1), |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);

        let max_row = make_row(
            &"x".repeat(MAX_EXT_ID_BYTES),
            BTreeMap::from([(FieldId(1), CanonicalValue::Int(7))]),
            BTreeMap::new(),
        );
        let max_enc = encode_row(&max_row).unwrap();
        assert_eq!(
            decode_single_field(&max_enc.row_bytes, FieldId(1), |_| Ok(None)).unwrap(),
            Some(CanonicalValue::Int(7))
        );

        for over in [MAX_EXT_ID_BYTES + 1, MAX_EXT_ID_BYTES + 2] {
            let mut over_ext = vec![0u8; 40 + over];
            over_ext[0..2].copy_from_slice(&1u16.to_le_bytes());
            over_ext[6..8].copy_from_slice(&(over as u16).to_le_bytes());
            over_ext[40..40 + over].fill(b'x');
            assert_eq!(
                decode_single_field(&over_ext, FieldId(1), |_| Ok(None)).unwrap_err().code,
                ErrorCode::Corrupted
            );
        }
    }

    #[test]
    fn roundtrip_empty_null_vs_absent_extra_only_threshold_edges_and_16k_cap() {
        let roundtrip_all = |row: &PackedRow| {
            let enc = encode_row(row).unwrap();
            let blob_map: BTreeMap<FieldId, Vec<u8>> = enc.blobs.iter().cloned().collect();
            let dec = decode_row(&enc.row_bytes, |fid| Ok(blob_map.get(&fid).cloned())).unwrap();
            assert_eq!(dec.fields, row.fields);
            assert_eq!(dec.extra, row.extra);
            for (&fid, expected) in &row.fields {
                let got = decode_single_field(&enc.row_bytes, fid, |b| Ok(blob_map.get(&b).cloned())).unwrap();
                assert_eq!(got.as_ref(), Some(expected));
                let proj =
                    decode_row_projected(&enc.row_bytes, |f| f == fid, |b| Ok(blob_map.get(&b).cloned())).unwrap();
                assert_eq!(proj.fields.get(&fid), Some(expected));
                assert!(proj.extra.is_empty());
            }
            assert_eq!(decode_single_field(&enc.row_bytes, FieldId(999), |_| Ok(None)).unwrap(), None);
            enc
        };

        // 1. Empty row (0 fields, 0 extra).
        roundtrip_all(&make_row("empty", BTreeMap::new(), BTreeMap::new()));

        // 2. Explicit Null field vs absent field.
        let mut null_fields = BTreeMap::new();
        null_fields.insert(FieldId(1), CanonicalValue::Null);
        null_fields.insert(FieldId(2), CanonicalValue::String("héllo 🚀".into()));
        let enc_null = roundtrip_all(&make_row("null-vs-absent", null_fields, BTreeMap::new()));
        assert_eq!(
            decode_single_field(&enc_null.row_bytes, FieldId(1), |_| Ok(None)).unwrap(),
            Some(CanonicalValue::Null)
        );
        assert_eq!(decode_single_field(&enc_null.row_bytes, FieldId(3), |_| Ok(None)).unwrap(), None);

        // 3. Compressed extra-only row (0 declared fields, compressible inline extra >= 256 B).
        let extra_only = make_row(
            "extra-only",
            BTreeMap::new(),
            BTreeMap::from([("payload".into(), CanonicalValue::String("compressible extra ".repeat(30)))]),
        );
        let enc_extra = roundtrip_all(&extra_only);
        let (ehdr, _) = decode_row_header(&enc_extra.row_bytes).unwrap();
        assert_ne!(ehdr.flags & FLAG_EXTRA_ZSTD, 0);

        // 4. Exact 256 B (`FIELD_ZSTD_THRESHOLD`) and 4096 B (`INLINE_BLOB_THRESHOLD`) edges.
        // String wire framing is 5 B (1 B tag + 4 B len), so 250 B -> 255 B, 251 B -> 256 B,
        // 4091 B -> 4096 B (inline), 4092 B -> 4097 B (spilled to blob).
        for len in [250usize, 251, 252, 4091, 4092] {
            let r = make_row(
                &format!("edge-{len}"),
                BTreeMap::from([(FieldId(1), CanonicalValue::String("a".repeat(len)))]),
                BTreeMap::new(),
            );
            let enc = roundtrip_all(&r);
            if len >= 4092 {
                assert_eq!(enc.blob_field_ids, vec![FieldId(1)]);
            } else {
                assert!(enc.blob_field_ids.is_empty());
            }
        }

        // 5. 8 compressible fields (3 KiB each = 24 KiB > 16 KiB cap) spill cleanly and round-trip.
        let mut many = BTreeMap::new();
        for i in 1..=8u16 {
            many.insert(FieldId(i), CanonicalValue::String(format!("field-{i}-").repeat(350)));
        }
        let enc_many = roundtrip_all(&make_row("many-16k", many, BTreeMap::new()));
        assert!(!enc_many.blob_field_ids.is_empty());
    }

    #[test]
    fn three_tier_field_resolution_owned_and_borrowed_match_and_skip_losers() {
        use crate::catalog::{FieldDef, FieldKind};

        let mk_fdef = |id: u16, name: &str, archived: bool| FieldDef {
            id: FieldId(id),
            name: name.into(),
            kind: FieldKind::String,
            optional: true,
            nullable: true,
            archived,
        };
        let tdef = TypeDef::new(
            TypeId(1),
            "Item".into(),
            false,
            true,
            None,
            false,
            None,
            13,
            vec![
                mk_fdef(1, "s", false),
                mk_fdef(2, "unset_active", false),
                mk_fdef(3, "s", true),
                mk_fdef(4, "unset_active", true),
                mk_fdef(5, "extra_wins", true),
                mk_fdef(6, "only_archived", true),
                mk_fdef(7, "dup_both", true),
                mk_fdef(8, "dup_both", true),
                mk_fdef(9, "dup_lower_only", true),
                mk_fdef(10, "dup_lower_only", true),
                mk_fdef(11, "unset_active_no_extra", false),
                mk_fdef(12, "unset_active_no_extra", true),
            ],
        );

        let mut fields = BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::String("active-s".into()));
        fields.insert(FieldId(3), CanonicalValue::String("archived-s".into()));
        fields.insert(FieldId(4), CanonicalValue::String("archived-unset".into()));
        fields.insert(FieldId(5), CanonicalValue::String("archived-extra-wins".into()));
        fields.insert(FieldId(6), CanonicalValue::String("archived-only".into()));
        fields.insert(FieldId(7), CanonicalValue::String("dup-low".into()));
        fields.insert(FieldId(8), CanonicalValue::String("dup-high".into()));
        // Only lower FieldId(9) is present while higher FieldId(10) is absent.
        fields.insert(FieldId(9), CanonicalValue::String("lower-present".into()));
        // Archived value shadowed by an unset active field with NO entry in `extra`.
        fields.insert(FieldId(12), CanonicalValue::String("archived-unset-no-extra".into()));

        let mut extra = BTreeMap::new();
        extra.insert("s".into(), CanonicalValue::String("extra-s".into()));
        extra.insert("unset_active".into(), CanonicalValue::String("extra-unset".into()));
        extra.insert("extra_wins".into(), CanonicalValue::String("extra-val".into()));
        extra.insert("only_extra".into(), CanonicalValue::String("extra-only".into()));

        let borrowed = resolve_row_fields_parts(&tdef, &fields, &extra);

        let mut owned = BTreeMap::new();
        let mut emit_count = 0usize;
        visit_resolved_row_fields_owned(&tdef, fields.clone(), extra.clone(), |k, v| {
            emit_count += 1;
            assert!(owned.insert(k, v).is_none(), "owned visitor must never emit shadowed duplicate names");
            Ok::<(), ()>(())
        })
        .unwrap();

        let expected = BTreeMap::from([
            ("s".into(), CanonicalValue::String("active-s".into())),
            ("extra_wins".into(), CanonicalValue::String("extra-val".into())),
            ("only_extra".into(), CanonicalValue::String("extra-only".into())),
            ("only_archived".into(), CanonicalValue::String("archived-only".into())),
            ("dup_both".into(), CanonicalValue::String("dup-high".into())),
            ("dup_lower_only".into(), CanonicalValue::String("lower-present".into())),
        ]);
        assert_eq!(borrowed, expected);
        assert_eq!(owned, expected);
        assert_eq!(emit_count, expected.len());
        assert_eq!(resolve_row_fields(&tdef, &make_row("item", fields, extra)), expected);
    }

    #[test]
    fn rejects_inline_zstd_exceeding_4kb_and_aliased_field_offsets() {
        // 1. Inline FIELD_FLAG_ZSTD decompressing > INLINE_BLOB_THRESHOLD (4 KiB) must be rejected.
        let mut oversized_val = Vec::new();
        encode_value(&CanonicalValue::Bytes(vec![0u8; INLINE_BLOB_THRESHOLD + 64]), &mut oversized_val);
        let compressed = compress_zstd_level1(&oversized_val).expect("zstd compress");
        let mut row_bytes = Vec::new();
        row_bytes.extend_from_slice(&TypeId(1).0.to_le_bytes());
        row_bytes.extend_from_slice(&0u16.to_le_bytes()); // flags
        row_bytes.extend_from_slice(&1u16.to_le_bytes()); // field_count = 1
        row_bytes.extend_from_slice(&1u16.to_le_bytes()); // ext_len = 1
        row_bytes.extend_from_slice(&1u64.to_le_bytes()); // updated_seq
        row_bytes.extend_from_slice(&0i64.to_le_bytes());
        row_bytes.extend_from_slice(&0i64.to_le_bytes());
        row_bytes.extend_from_slice(&0i64.to_le_bytes());
        row_bytes.extend_from_slice(b"a");
        // FieldDir: FieldId(1), reserved=0, FIELD_FLAG_ZSTD, val_off=8
        row_bytes.extend_from_slice(&1u16.to_le_bytes());
        row_bytes.push(0);
        row_bytes.push(FIELD_FLAG_ZSTD);
        row_bytes.extend_from_slice(&8u32.to_le_bytes());
        row_bytes.extend_from_slice(&(oversized_val.len() as u32).to_le_bytes());
        row_bytes.extend_from_slice(&(compressed.len() as u32).to_le_bytes());
        row_bytes.extend_from_slice(&compressed);

        let err = decode_row(&row_bytes, |_| Ok(None)).unwrap_err();
        assert_eq!(err.code, ErrorCode::Corrupted);
        let err_single = decode_single_field(&row_bytes, FieldId(1), |_| Ok(None)).unwrap_err();
        assert_eq!(err_single.code, ErrorCode::Corrupted);

        // 2. Inline FLAG_EXTRA_ZSTD decompressing a *valid* ExtraFields map > INLINE_BLOB_THRESHOLD
        // must be rejected specifically by the 4 KiB cap (not by decode_extra_slice).
        let mut valid_oversized_extra = Vec::new();
        valid_oversized_extra.extend_from_slice(&1u32.to_le_bytes()); // extra_count = 1
        valid_oversized_extra.extend_from_slice(&1u32.to_le_bytes()); // klen = 1
        valid_oversized_extra.extend_from_slice(b"k");
        encode_value(&CanonicalValue::Bytes(vec![0u8; INLINE_BLOB_THRESHOLD + 64]), &mut valid_oversized_extra);
        let compressed_extra = compress_zstd_level1(&valid_oversized_extra).expect("zstd compress extra");
        let mut extra_row = Vec::new();
        extra_row.extend_from_slice(&TypeId(1).0.to_le_bytes());
        extra_row.extend_from_slice(&(FLAG_HAS_EXTRA | FLAG_EXTRA_ZSTD).to_le_bytes());
        extra_row.extend_from_slice(&0u16.to_le_bytes());
        extra_row.extend_from_slice(&1u16.to_le_bytes());
        extra_row.extend_from_slice(&1u64.to_le_bytes());
        extra_row.extend_from_slice(&0i64.to_le_bytes());
        extra_row.extend_from_slice(&0i64.to_le_bytes());
        extra_row.extend_from_slice(&0i64.to_le_bytes());
        extra_row.extend_from_slice(b"a");
        let extra_frame_len = 4 + compressed_extra.len();
        extra_row.extend_from_slice(&(extra_frame_len as u32).to_le_bytes());
        extra_row.extend_from_slice(&(valid_oversized_extra.len() as u32).to_le_bytes());
        extra_row.extend_from_slice(&compressed_extra);
        let extra_err = decode_row(&extra_row, |_| Ok(None)).unwrap_err();
        assert_eq!(extra_err.code, ErrorCode::Corrupted);
        assert!(
            extra_err.message.contains("exceeds max 4096"),
            "expected inline 4 KiB zstd cap error, got: {}",
            extra_err.message
        );

        // 3. Aliased / identical FieldDir offsets (OOM multiplier) must be rejected in full decode,
        // projected decode including only FieldId(1), AND projected decode including only FieldId(2).
        let mut aliased = Vec::new();
        aliased.extend_from_slice(&TypeId(1).0.to_le_bytes());
        aliased.extend_from_slice(&0u16.to_le_bytes());
        aliased.extend_from_slice(&2u16.to_le_bytes());
        aliased.extend_from_slice(&1u16.to_le_bytes());
        aliased.extend_from_slice(&1u64.to_le_bytes());
        aliased.extend_from_slice(&0i64.to_le_bytes());
        aliased.extend_from_slice(&0i64.to_le_bytes());
        aliased.extend_from_slice(&0i64.to_le_bytes());
        aliased.extend_from_slice(b"a");
        for fid in [1u16, 2u16] {
            aliased.extend_from_slice(&fid.to_le_bytes());
            aliased.push(0);
            aliased.push(0);
            aliased.extend_from_slice(&16u32.to_le_bytes()); // both point to offset 16!
        }
        encode_value(&CanonicalValue::Bool(true), &mut aliased);
        assert_eq!(decode_row(&aliased, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);
        assert_eq!(
            decode_row_projected(&aliased, |fid| fid == FieldId(1), |_| Ok(None)).unwrap_err().code,
            ErrorCode::Corrupted
        );
        assert_eq!(
            decode_row_projected(&aliased, |fid| fid == FieldId(2), |_| Ok(None)).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // 4. Strictly-increasing yet *overlapping* inline offsets: FieldId(1) occupies bytes 16..25
        // (Int = 9 bytes), while FieldId(2) starts at offset 20 (20 > 16, 20 < 25).
        let mut overlapping = Vec::new();
        overlapping.extend_from_slice(&TypeId(1).0.to_le_bytes());
        overlapping.extend_from_slice(&0u16.to_le_bytes());
        overlapping.extend_from_slice(&2u16.to_le_bytes());
        overlapping.extend_from_slice(&1u16.to_le_bytes());
        overlapping.extend_from_slice(&1u64.to_le_bytes());
        overlapping.extend_from_slice(&0i64.to_le_bytes());
        overlapping.extend_from_slice(&0i64.to_le_bytes());
        overlapping.extend_from_slice(&0i64.to_le_bytes());
        overlapping.extend_from_slice(b"a");
        // FieldId(1) at offset 16, FieldId(2) at offset 20 (strictly > 16, overlaps FieldId(1)).
        overlapping.extend_from_slice(&1u16.to_le_bytes());
        overlapping.push(0);
        overlapping.push(0);
        overlapping.extend_from_slice(&16u32.to_le_bytes());
        overlapping.extend_from_slice(&2u16.to_le_bytes());
        overlapping.push(0);
        overlapping.push(0);
        overlapping.extend_from_slice(&20u32.to_le_bytes());
        encode_value(&CanonicalValue::Int(0x0102_0304_0506_0708), &mut overlapping);
        let overlap_err = decode_row_projected(&overlapping, |fid| fid == FieldId(1), |_| Ok(None)).unwrap_err();
        assert_eq!(overlap_err.code, ErrorCode::Corrupted);
        assert!(
            overlap_err.message.contains("overlapping inline field"),
            "expected overlapping inline field error, got: {}",
            overlap_err.message
        );
    }

    #[test]
    fn rejects_corrupt_field_dir_and_payload_invariants() {
        // 1. encode_row rejects reserved FieldId(0).
        let bad_row = PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: 1,
                ext_id: "x".into(),
                updated_seq: 1,
                created_at_ms: 0,
                updated_at_ms: 0,
                trashed_at_ms: 0,
            },
            fields: BTreeMap::from([(EXTRA_BLOB_FIELD_ID, CanonicalValue::Int(1))]),
            extra: BTreeMap::new(),
        };
        assert_eq!(encode_row(&bad_row).unwrap_err().code, ErrorCode::InvalidArgument);

        // Build a valid base row with inline extra + 2 inline fields to mutate per case.
        let good = PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: 2,
                ext_id: "x".into(),
                updated_seq: 1,
                created_at_ms: 0,
                updated_at_ms: 0,
                trashed_at_ms: 0,
            },
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::Bool(true)), (FieldId(2), CanonicalValue::Int(7))]),
            extra: BTreeMap::from([("k".into(), CanonicalValue::Bool(false))]),
        };
        let encoded = encode_row(&good).unwrap();
        let (_, payload_off) = decode_row_header(&encoded.row_bytes).unwrap();

        // 2. decode_single_field & projected decode (even skipping all fields) reject val_off inside
        // inline ExtraFields (val_off < values_base) AND val_off >= payload.len().
        let mut in_extra = encoded.row_bytes.clone();
        let dir_end_u32 = 16u32;
        in_extra[payload_off + 4..payload_off + 8].copy_from_slice(&(dir_end_u32 + 4).to_le_bytes());
        assert_eq!(decode_single_field(&in_extra, FieldId(1), |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);
        assert_eq!(decode_row(&in_extra, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);
        assert_eq!(decode_row_projected(&in_extra, |_| false, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);

        let mut past_end = encoded.row_bytes.clone();
        let payload_len_u32 = (past_end.len() - payload_off) as u32;
        past_end[payload_off + 12..payload_off + 16].copy_from_slice(&payload_len_u32.to_le_bytes());
        assert_eq!(decode_row_projected(&past_end, |_| false, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);

        // 3. Unsorted FieldDir (FieldId(2) before FieldId(1)) AND duplicate FieldId (both FieldId(1)) rejected.
        let mut unsorted = encoded.row_bytes.clone();
        let e0 = unsorted[payload_off..payload_off + 8].to_vec();
        let e1 = unsorted[payload_off + 8..payload_off + 16].to_vec();
        unsorted[payload_off..payload_off + 8].copy_from_slice(&e1);
        unsorted[payload_off + 8..payload_off + 16].copy_from_slice(&e0);
        assert_eq!(decode_row(&unsorted, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);

        let mut dup_fid = encoded.row_bytes.clone();
        dup_fid[payload_off + 8..payload_off + 10].copy_from_slice(&1u16.to_le_bytes());
        assert_eq!(decode_row(&dup_fid, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);

        // 4. Non-zero reserved byte entry[2] rejected.
        let mut bad_reserved = encoded.row_bytes.clone();
        bad_reserved[payload_off + 2] = 0x01;
        assert_eq!(decode_row(&bad_reserved, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);
        assert_eq!(
            decode_single_field(&bad_reserved, FieldId(1), |_| Ok(None)).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // 5. FieldId(0) in FieldDir rejected.
        let mut zero_fid = encoded.row_bytes.clone();
        zero_fid[payload_off..payload_off + 2].copy_from_slice(&0u16.to_le_bytes());
        assert_eq!(decode_row(&zero_fid, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);

        // 6. FIELD_FLAG_BLOB without row FLAG_HAS_BLOBS rejected even when `load_blob` returns a valid blob.
        let mut valid_raw_blob = vec![0x00];
        encode_value(&CanonicalValue::Int(42), &mut valid_raw_blob);
        let mut blob_no_flag = encoded.row_bytes.clone();
        blob_no_flag[payload_off + 3] = FIELD_FLAG_BLOB;
        assert_eq!(
            decode_row(&blob_no_flag, |_| Ok(Some(valid_raw_blob.clone()))).unwrap_err().code,
            ErrorCode::Corrupted
        );
        assert_eq!(
            decode_single_field(&blob_no_flag, FieldId(1), |_| Ok(Some(valid_raw_blob.clone()))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // 6b. Row FLAG_HAS_BLOBS set with zero blob fields rejected by both decode_row and decode_row_projected.
        let mut flag_no_blob = encoded.row_bytes.clone();
        let cur_flags = u16::from_le_bytes([flag_no_blob[2], flag_no_blob[3]]);
        flag_no_blob[2..4].copy_from_slice(&(cur_flags | FLAG_HAS_BLOBS).to_le_bytes());
        assert_eq!(decode_row(&flag_no_blob, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);
        assert_eq!(
            decode_row_projected(&flag_no_blob, |_| false, |_| Ok(None)).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // 7. Trailing payload garbage rejected by decode_row.
        let mut trailing = encoded.row_bytes.clone();
        trailing.push(0xff);
        assert_eq!(decode_row(&trailing, |_| Ok(None)).unwrap_err().code, ErrorCode::Corrupted);
    }

    #[test]
    fn owned_and_borrowed_resolution_agree_on_unsorted_typedef_fields() {
        use crate::{FieldDef, FieldKind};
        let mk_fdef = |id: u16, name: &str, archived: bool| FieldDef {
            id: FieldId(id),
            name: name.into(),
            kind: FieldKind::String,
            optional: true,
            nullable: false,
            archived,
        };
        // Higher archived FieldId(8) precedes lower archived FieldId(7) in `tdef.fields`,
        // plus an unrelated higher archived FieldId(9) ("other") to guard `fdef.archived && fdef.name == name`.
        let tdef = TypeDef::new(
            TypeId(1),
            "Doc".into(),
            false,
            true,
            None,
            false,
            None,
            10,
            vec![mk_fdef(9, "other", true), mk_fdef(8, "dup", true), mk_fdef(7, "dup", true)],
        );
        let fields = BTreeMap::from([
            (FieldId(7), CanonicalValue::EntityRef(777)),
            (FieldId(8), CanonicalValue::String("high".into())),
            (FieldId(9), CanonicalValue::String("other-val".into())),
        ]);
        let extra = BTreeMap::new();
        let borrowed = resolve_row_fields_parts(&tdef, &fields, &extra);
        let mut owned = BTreeMap::new();
        let mut emit_count = 0usize;
        visit_resolved_row_fields_owned(&tdef, fields.clone(), extra.clone(), |k, v| {
            emit_count += 1;
            assert!(owned.insert(k, v).is_none(), "must not emit shadowed lower archived FieldId");
            Ok::<(), ()>(())
        })
        .unwrap();
        let packed = PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: 3,
                ext_id: "d".into(),
                updated_seq: 1,
                created_at_ms: 0,
                updated_at_ms: 0,
                trashed_at_ms: 0,
            },
            fields,
            extra,
        };
        let expected = BTreeMap::from([
            ("dup".into(), CanonicalValue::String("high".into())),
            ("other".into(), CanonicalValue::String("other-val".into())),
        ]);
        assert_eq!(borrowed, expected);
        assert_eq!(owned, expected);
        assert_eq!(emit_count, 2);
        assert_eq!(resolve_single_field(&tdef, &packed, "dup"), Some(CanonicalValue::String("high".into())));
        assert_eq!(resolve_single_field(&tdef, &packed, "absent"), None);
    }

    fn reset_zstd_compress_calls() {
        TEST_ZSTD_COMPRESS_CALLS.with(|c| c.set(0));
    }

    fn zstd_compress_calls() -> usize {
        TEST_ZSTD_COMPRESS_CALLS.with(std::cell::Cell::get)
    }

    fn incompressible_bytes(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed;
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            out.push((x >> 33) as u8);
        }
        out
    }

    #[test]
    fn encode_row_with_reuse_bit_exact_and_zero_zstd_on_untouched_siblings() {
        let mk_hdr = |seq: u64| RowHeader {
            type_id: TypeId(2),
            flags: 0,
            field_count: 0,
            ext_id: "doc-reuse".into(),
            updated_seq: seq,
            created_at_ms: 100,
            updated_at_ms: 200 + seq as i64,
            trashed_at_ms: 0,
        };

        // 5 compressible 1 KiB inline zstd fields, 1 incompressible 400 B inline raw field,
        // 1 small scalar field to patch, 1 spilled 5 KiB blob, plus compressible 500 B inline ExtraFields.
        let mut fields = BTreeMap::new();
        for id in 1..=5u16 {
            fields.insert(FieldId(id), CanonicalValue::String(format!("field-{id}-").repeat(120)));
        }
        fields.insert(FieldId(6), CanonicalValue::Bytes(incompressible_bytes(400, 0xA5A5_1234)));
        fields.insert(FieldId(7), CanonicalValue::Int(10));
        fields.insert(FieldId(8), CanonicalValue::String("spilled-blob-".repeat(450)));

        let mut extra = BTreeMap::new();
        extra.insert("notes".into(), CanonicalValue::String("extra-compressible-".repeat(30)));

        let old = PackedRow { header: mk_hdr(1), fields, extra };
        reset_zstd_compress_calls();
        let old_enc = encode_row(&old).unwrap();
        assert!(zstd_compress_calls() >= 8, "initial encode must attempt zstd on inline fields, extra, and blob");
        assert_eq!(old_enc.blob_field_ids, vec![FieldId(8)]);

        // Patch ONLY FieldId(7) (`Int(10) -> Int(11)`): MUST perform 0 zstd compressions and match `encode_row` bit-for-bit!
        let mut next = old.clone();
        next.header = mk_hdr(2);
        next.fields.insert(FieldId(7), CanonicalValue::Int(11));

        reset_zstd_compress_calls();
        let reused = encode_row_with_reuse(&next, Some((&old_enc.row_bytes, &old))).unwrap();
        assert_eq!(
            zstd_compress_calls(),
            0,
            "patching one small scalar must do 0 zstd compressions on untouched siblings"
        );
        let fresh = encode_row(&next).unwrap();
        assert_eq!(reused.row_bytes, fresh.row_bytes, "reused row_bytes must be bit-for-bit identical to fresh encode");
        assert_eq!(reused.blob_field_ids, vec![FieldId(8)]);
        assert!(reused.blobs.is_empty(), "unchanged spilled blob must not be re-emitted in enc.blobs");
        assert!(decode_row_header_ref(&reused.row_bytes).unwrap().0.has_blobs());

        // Int(11) -> Float(11.0): numerically equal, different representation -> must NOT reuse old bytes!
        let mut next_flt = next.clone();
        next_flt.fields.insert(FieldId(7), CanonicalValue::float(11.0).unwrap());
        let reused_flt = encode_row_with_reuse(&next_flt, Some((&reused.row_bytes, &next))).unwrap();
        let fresh_flt = encode_row(&next_flt).unwrap();
        assert_eq!(reused_flt.row_bytes, fresh_flt.row_bytes);

        // Remove middle field (FieldId(3)) and insert a new field (FieldId(9)): exercises `old_span_idx` skip + fresh path.
        let mut next_mut = next.clone();
        next_mut.fields.remove(&FieldId(3));
        next_mut.fields.insert(FieldId(9), CanonicalValue::Bool(true));
        reset_zstd_compress_calls();
        let reused_mut = encode_row_with_reuse(&next_mut, Some((&reused.row_bytes, &next))).unwrap();
        assert_eq!(zstd_compress_calls(), 0);
        assert_eq!(reused_mut.row_bytes, encode_row(&next_mut).unwrap().row_bytes);

        // Spilled ExtraFields (> 4 KiB) staying spilled on patch: 0 zstd compressions and omitted from `enc.blobs`.
        let mut with_spilled_extra = old.clone();
        with_spilled_extra.extra.insert("huge".into(), CanonicalValue::String("e".repeat(5000)));
        let spilled_enc = encode_row(&with_spilled_extra).unwrap();
        assert_eq!(spilled_enc.blob_field_ids, vec![EXTRA_BLOB_FIELD_ID, FieldId(8)]);

        let mut patched_spilled_extra = with_spilled_extra.clone();
        patched_spilled_extra.fields.insert(FieldId(7), CanonicalValue::Int(99));
        reset_zstd_compress_calls();
        let reused_spilled_extra =
            encode_row_with_reuse(&patched_spilled_extra, Some((&spilled_enc.row_bytes, &with_spilled_extra))).unwrap();
        assert_eq!(zstd_compress_calls(), 0, "untouched spilled ExtraFields must not be recompressed");
        assert_eq!(reused_spilled_extra.blob_field_ids, vec![EXTRA_BLOB_FIELD_ID, FieldId(8)]);
        assert!(reused_spilled_extra.blobs.is_empty());
        assert_eq!(reused_spilled_extra.row_bytes, encode_row(&patched_spilled_extra).unwrap().row_bytes);

        // 16 KiB spill-boundary crossing in BOTH directions:
        // Start with 4 x 3.6 KiB inline fields (3 compressible zstd + 1 incompressible raw) + 1 KiB inline extra = ~15.4 KiB.
        let mut near_cap = PackedRow {
            header: mk_hdr(10),
            fields: BTreeMap::from([
                (FieldId(1), CanonicalValue::String("a".repeat(3600))),
                (FieldId(2), CanonicalValue::String("b".repeat(3500))),
                (FieldId(3), CanonicalValue::Bytes(incompressible_bytes(3400, 0x1111))),
                (FieldId(4), CanonicalValue::String("d".repeat(3300))),
            ]),
            extra: BTreeMap::from([("ex".into(), CanonicalValue::String("x".repeat(1200)))]),
        };
        let near_enc = encode_row(&near_cap).unwrap();
        assert!(near_enc.blob_field_ids.is_empty());

        // Add FieldId(5) = 3.8 KiB -> total ~18.8 KiB > 16 KiB -> spills FieldId(5) and FieldId(1) (untouched zstd)
        // and let's also add FieldId(6) = 3.9 KiB + FieldId(7) = 3.9 KiB so untouched raw + extra spill too!
        let mut over_cap = near_cap.clone();
        over_cap.fields.insert(FieldId(5), CanonicalValue::String("e".repeat(3900)));
        over_cap.fields.insert(FieldId(6), CanonicalValue::String("f".repeat(3900)));
        let over_reused = encode_row_with_reuse(&over_cap, Some((&near_enc.row_bytes, &near_cap))).unwrap();
        let over_fresh = encode_row(&over_cap).unwrap();
        assert_eq!(over_reused.row_bytes, over_fresh.row_bytes);
        assert_eq!(over_reused.blob_field_ids, over_fresh.blob_field_ids);
        // Every newly spilled field (including untouched FieldId(1) zstd!) must be emitted in `over_reused.blobs`.
        let emitted_ids: Vec<FieldId> = over_reused.blobs.iter().map(|(id, _)| *id).collect();
        assert_eq!(emitted_ids, over_fresh.blob_field_ids);

        // Now shrink back below 16 KiB by removing FieldId(5) & FieldId(6): untouched spilled FieldId(1) un-spills!
        near_cap.header = mk_hdr(12);
        let unspilled = encode_row_with_reuse(&near_cap, Some((&over_reused.row_bytes, &over_cap))).unwrap();
        let unspilled_fresh = encode_row(&near_cap).unwrap();
        assert_eq!(unspilled.row_bytes, unspilled_fresh.row_bytes);
        assert!(unspilled.blob_field_ids.is_empty());
        assert!(unspilled.blobs.is_empty());
        let decoded = decode_row(&unspilled.row_bytes, |_| Ok(None)).unwrap();
        assert_eq!(decoded.fields, near_cap.fields);
        assert_eq!(decoded.extra, near_cap.extra);
    }

    #[test]
    fn packed_row_ref_zero_copy_scalars_and_zero_gap_contiguity() {
        let mut fields = BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::Null);
        fields.insert(FieldId(2), CanonicalValue::Bool(true));
        fields.insert(FieldId(3), CanonicalValue::Int(-42));
        fields.insert(FieldId(4), CanonicalValue::float(3.5).unwrap());
        fields.insert(FieldId(5), CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 123_456 });
        fields.insert(FieldId(6), CanonicalValue::EntityRef(99));
        fields.insert(FieldId(7), CanonicalValue::DanglingRef("ghost".into()));
        fields.insert(FieldId(8), CanonicalValue::String("hello-zero-copy".into()));
        fields.insert(FieldId(9), CanonicalValue::Bytes(vec![1, 2, 3, 4]));
        fields.insert(FieldId(10), CanonicalValue::Array(vec![CanonicalValue::String("tag".into())]));
        fields.insert(FieldId(11), CanonicalValue::Object(vec![("k".into(), CanonicalValue::Int(7))]));
        fields.insert(FieldId(12), CanonicalValue::String("zstd-compressible-".repeat(30)));
        fields.insert(FieldId(13), CanonicalValue::String("spilled-blob-".repeat(450)));

        let row = PackedRow {
            header: RowHeader {
                type_id: TypeId(3),
                flags: 0,
                field_count: 13,
                ext_id: "zero-copy-1".into(),
                updated_seq: 5,
                created_at_ms: 10,
                updated_at_ms: 20,
                trashed_at_ms: 0,
            },
            fields: fields.clone(),
            extra: BTreeMap::new(),
        };
        let enc = encode_row(&row).unwrap();
        let blob_map: BTreeMap<FieldId, Vec<u8>> = enc.blobs.into_iter().collect();
        let row_ref = PackedRowRef::parse(&enc.row_bytes).unwrap();
        assert_eq!(row_ref.header().ext_id, "zero-copy-1");
        assert_eq!(row_ref.field_count(), 13);

        // Uncompressed inline scalars (FieldId 1..=9) MUST return `DecodedFieldRef::Borrowed`.
        for id in 1..=9u16 {
            let fref = row_ref
                .get_field_ref(FieldId(id), |fid| {
                    Ok(blob_map.get(&fid).map(|v| std::borrow::Cow::Borrowed(v.as_slice())))
                })
                .unwrap()
                .unwrap();
            assert!(matches!(fref, DecodedFieldRef::Borrowed(_)), "FieldId({id}) should borrow zero-copy");
            assert_eq!(fref.into_owned(), fields[&FieldId(id)]);
        }
        // Array, Object, inline zstd, and spilled blob (FieldId 10..=13) MUST return `DecodedFieldRef::Owned`.
        for id in 10..=13u16 {
            let fref = row_ref
                .get_field_ref(FieldId(id), |fid| {
                    Ok(blob_map.get(&fid).map(|v| std::borrow::Cow::Borrowed(v.as_slice())))
                })
                .unwrap()
                .unwrap();
            assert!(matches!(fref, DecodedFieldRef::Owned(_)), "FieldId({id}) should return Owned");
            assert_eq!(fref.into_owned(), fields[&FieldId(id)]);
        }
        assert!(row_ref.get_field_ref(FieldId(99), |_| Ok(None)).unwrap().is_none());

        // Zero-gap contiguity: inject a 1-byte dead gap between FieldId(1) and FieldId(2) -> `decode_row` rejects!
        let two_field_row = PackedRow {
            header: RowHeader {
                type_id: TypeId(1),
                flags: 0,
                field_count: 2,
                ext_id: "g".into(),
                updated_seq: 1,
                created_at_ms: 0,
                updated_at_ms: 0,
                trashed_at_ms: 0,
            },
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::Bool(true)), (FieldId(2), CanonicalValue::Int(7))]),
            extra: BTreeMap::new(),
        };
        let enc2 = encode_row(&two_field_row).unwrap();
        let (_, payload_off) = decode_row_header_ref(&enc2.row_bytes).unwrap();
        let mut gapped = enc2.row_bytes.clone();
        // FieldId(1) is at payload offset 16 (1 byte: BoolTrue), FieldId(2) is at payload offset 17.
        // Insert a dead 0x00 byte at payload_off + 17 and bump FieldId(2)'s offset from 17 to 18.
        gapped.insert(payload_off + 17, 0x00);
        gapped[payload_off + 12..payload_off + 16].copy_from_slice(&18u32.to_le_bytes());
        let gap_err = decode_row(&gapped, |_| Ok(None)).unwrap_err();
        assert_eq!(gap_err.code, ErrorCode::Corrupted);
        assert!(gap_err.message.contains("gap"), "expected gap error, got: {}", gap_err.message);

        // RowHeaderRef flag accessors across all flag bits (`is_trashed`, `has_blobs`, `has_extra`, `extra_spilled`, `extra_zstd`).
        let mk_flag_row = |trashed: bool, with_extra: bool, zstd_extra: bool, spilled_extra: bool| {
            let mut extra = BTreeMap::new();
            if spilled_extra {
                extra.insert("e".into(), CanonicalValue::String("x".repeat(5000)));
            } else if zstd_extra {
                extra.insert("e".into(), CanonicalValue::String("x".repeat(400)));
            } else if with_extra {
                extra.insert("e".into(), CanonicalValue::Bool(true));
            }
            let r = PackedRow {
                header: RowHeader {
                    type_id: TypeId(1),
                    flags: make_trashed_flags(trashed),
                    field_count: 0,
                    ext_id: "f".into(),
                    updated_seq: 1,
                    created_at_ms: 0,
                    updated_at_ms: 0,
                    trashed_at_ms: 0,
                },
                fields: BTreeMap::new(),
                extra,
            };
            encode_row(&r).unwrap().row_bytes
        };
        let b_plain = mk_flag_row(false, false, false, false);
        let h_plain = decode_row_header_ref(&b_plain).unwrap().0;
        assert!(
            !h_plain.is_trashed()
                && !h_plain.has_blobs()
                && !h_plain.has_extra()
                && !h_plain.extra_spilled()
                && !h_plain.extra_zstd()
        );

        let b_trash = mk_flag_row(true, false, false, false);
        let h_trash = decode_row_header_ref(&b_trash).unwrap().0;
        assert!(h_trash.is_trashed() && !h_trash.has_extra() && !h_trash.extra_zstd());

        let b_extra_raw = mk_flag_row(false, true, false, false);
        let h_extra_raw = decode_row_header_ref(&b_extra_raw).unwrap().0;
        assert!(
            !h_extra_raw.is_trashed()
                && h_extra_raw.has_extra()
                && !h_extra_raw.extra_zstd()
                && !h_extra_raw.extra_spilled()
        );

        let b_extra_zstd = mk_flag_row(true, true, true, false);
        let h_extra_zstd = decode_row_header_ref(&b_extra_zstd).unwrap().0;
        assert!(
            h_extra_zstd.is_trashed()
                && h_extra_zstd.has_extra()
                && h_extra_zstd.extra_zstd()
                && !h_extra_zstd.extra_spilled()
        );

        let b_extra_spill = mk_flag_row(false, true, false, true);
        let h_extra_spill = decode_row_header_ref(&b_extra_spill).unwrap().0;
        assert!(
            h_extra_spill.has_blobs()
                && h_extra_spill.has_extra()
                && h_extra_spill.extra_spilled()
                && !h_extra_spill.extra_zstd()
        );
    }

    #[test]
    fn encode_row_with_reuse_boundary_and_corrupt_old_row_guards() {
        let mk_hdr = || RowHeader {
            type_id: TypeId(1),
            flags: 0,
            field_count: 0,
            ext_id: "b".into(),
            updated_seq: 1,
            created_at_ms: 0,
            updated_at_ms: 0,
            trashed_at_ms: 0,
        };

        // 1. Exact 4096-byte (`INLINE_BLOB_THRESHOLD`) inline raw, inline zstd, and inline extra stay valid on reuse,
        //    while 4097 bytes in corrupted `old_raw` are rejected!
        // `CanonicalValue::Bytes` framing is 1 (tag) + 4 (len) = 5 bytes -> 4091 raw bytes == 4096 encoded bytes.
        let exact_4k_raw = CanonicalValue::Bytes(incompressible_bytes(INLINE_BLOB_THRESHOLD - 5, 0x7777));
        let exact_4k_zstd = CanonicalValue::String("z".repeat(INLINE_BLOB_THRESHOLD - 5));
        // ExtraFields framing: 4 (count) + 4 (klen) + 1 (key "k") + 5 (String tag+len) = 14 bytes -> 4082 chars == 4096 bytes.
        let exact_4k_extra =
            BTreeMap::from([("k".into(), CanonicalValue::String("e".repeat(INLINE_BLOB_THRESHOLD - 14)))]);

        let row_4k = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), exact_4k_raw), (FieldId(2), exact_4k_zstd)]),
            extra: exact_4k_extra.clone(),
        };
        let enc_4k = encode_row(&row_4k).unwrap();
        assert!(enc_4k.blob_field_ids.is_empty());
        let reused_4k = encode_row_with_reuse(&row_4k, Some((&enc_4k.row_bytes, &row_4k))).unwrap();
        assert_eq!(reused_4k.row_bytes, enc_4k.row_bytes);

        let (_, payload_off) = decode_row_header_ref(&enc_4k.row_bytes).unwrap();
        // Corrupt inline zstd orig_len from 4096 -> 4097 -> must return Corrupted.
        let f2_off =
            u32::from_le_bytes(enc_4k.row_bytes[payload_off + 12..payload_off + 16].try_into().unwrap()) as usize;
        let mut bad_zstd_orig = enc_4k.row_bytes.clone();
        bad_zstd_orig[payload_off + f2_off..payload_off + f2_off + 4]
            .copy_from_slice(&((INLINE_BLOB_THRESHOLD + 1) as u32).to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&row_4k, Some((&bad_zstd_orig, &row_4k))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // Corrupt inline zstd comp_len mismatch -> must return Corrupted.
        let mut bad_zstd_comp = enc_4k.row_bytes.clone();
        bad_zstd_comp[payload_off + f2_off + 4..payload_off + f2_off + 8].copy_from_slice(&1u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&row_4k, Some((&bad_zstd_comp, &row_4k))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // Corrupt inline zstd FieldDir offset < values_base AND >= payload.len() -> kills `& -> |` & `|| -> &&`.
        let mut bad_zstd_off_low = enc_4k.row_bytes.clone();
        bad_zstd_off_low[payload_off + 12..payload_off + 16].copy_from_slice(&8u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&row_4k, Some((&bad_zstd_off_low, &row_4k))).unwrap_err().code,
            ErrorCode::Corrupted
        );
        let mut bad_zstd_off_hi = enc_4k.row_bytes.clone();
        let plen = (enc_4k.row_bytes.len() - payload_off) as u32;
        bad_zstd_off_hi[payload_off + 12..payload_off + 16].copy_from_slice(&plen.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&row_4k, Some((&bad_zstd_off_hi, &row_4k))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // Corrupt inline zstd ExtraFields orig_len from 4096 -> 4097 -> must return Corrupted.
        let mut bad_extra_orig = enc_4k.row_bytes.clone();
        // dir_end = 16; inline extra starts with [stored_len:4][orig_len:4]
        bad_extra_orig[payload_off + 16 + 4..payload_off + 16 + 8]
            .copy_from_slice(&((INLINE_BLOB_THRESHOLD + 1) as u32).to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&row_4k, Some((&bad_extra_orig, &row_4k))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // Corrupt a small raw-field row so FieldId(1)'s offset points inside FieldDir (< values_base = 8):
        // kills `val_off < values_base || val_off >= next_inline_off` (`|| -> &&`) directly!
        let small_raw_row = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::Int(7))]),
            extra: BTreeMap::new(),
        };
        let mut small_low_off = encode_row(&small_raw_row).unwrap().row_bytes;
        let (_, sm_off) = decode_row_header_ref(&small_low_off).unwrap();
        small_low_off[sm_off + 4..sm_off + 8].copy_from_slice(&4u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&small_raw_row, Some((&small_low_off, &small_raw_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // Corrupt inline raw field length > 4096 by appending 1 extra byte to a single-raw-field row.
        let row_raw_only = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(
                FieldId(1),
                CanonicalValue::Bytes(incompressible_bytes(INLINE_BLOB_THRESHOLD - 5, 0x7777)),
            )]),
            extra: BTreeMap::new(),
        };
        let mut raw_4097 = encode_row(&row_raw_only).unwrap().row_bytes;
        raw_4097.push(0xFF);
        assert_eq!(
            encode_row_with_reuse(&row_raw_only, Some((&raw_4097, &row_raw_only))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // 2. Unchanged spilled extra (> 4 KiB) reuses blob with zero re-serialization (`blobs.is_empty()`),
        //    and mismatched `old_raw` lacking `FLAG_HAS_EXTRA` safely falls back to `ExtraPlan::Fresh`.
        let mut spilled_extra_row = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::Int(1))]),
            extra: BTreeMap::from([("k".into(), CanonicalValue::String("e".repeat(5000)))]),
        };
        let enc_spilled = encode_row(&spilled_extra_row).unwrap();
        assert_eq!(enc_spilled.blob_field_ids, vec![EXTRA_BLOB_FIELD_ID]);
        let mut patched_spilled = spilled_extra_row.clone();
        patched_spilled.fields.insert(FieldId(1), CanonicalValue::Int(2));
        let reused_spilled =
            encode_row_with_reuse(&patched_spilled, Some((&enc_spilled.row_bytes, &spilled_extra_row))).unwrap();
        assert_eq!(reused_spilled.blob_field_ids, vec![EXTRA_BLOB_FIELD_ID]);
        assert!(reused_spilled.blobs.is_empty(), "unchanged spilled extra must not re-compress or re-emit blob");
        assert_eq!(reused_spilled.row_bytes, encode_row(&patched_spilled).unwrap().row_bytes);

        // Mismatched `old_raw` (no FLAG_HAS_EXTRA) while `old.extra == next.extra` (non-empty) must fall back to Fresh.
        let no_extra_raw = encode_row(&PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::Int(1))]),
            extra: BTreeMap::new(),
        })
        .unwrap();
        let fallback_extra =
            encode_row_with_reuse(&spilled_extra_row, Some((&no_extra_raw.row_bytes, &spilled_extra_row))).unwrap();
        assert_eq!(fallback_extra.blob_field_ids, vec![EXTRA_BLOB_FIELD_ID]);
        assert_eq!(fallback_extra.blobs.len(), 1, "Fresh fallback must emit spilled extra blob");
        assert_eq!(fallback_extra.row_bytes, enc_spilled.row_bytes);

        // Inline `extra_len == 0` -> Corrupted (kills `extra_len == 0` guard).
        let mut zero_len_extra = enc_4k.row_bytes.clone();
        zero_len_extra[payload_off + 16..payload_off + 20].copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&row_4k, Some((&zero_len_extra, &row_4k))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // Compressed inline extra with `old_extra_slice.len() <= 4` -> Corrupted.
        let zstd_extra_row = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::new(),
            extra: BTreeMap::from([("k".into(), CanonicalValue::String("z".repeat(1000)))]),
        };
        let enc_zstd_extra = encode_row(&zstd_extra_row).unwrap();
        let (z_hdr, z_off) = decode_row_header_ref(&enc_zstd_extra.row_bytes).unwrap();
        assert!(z_hdr.extra_zstd());
        let mut trunc_zstd_extra = enc_zstd_extra.row_bytes[..z_off + 8].to_vec();
        trunc_zstd_extra[z_off..z_off + 4].copy_from_slice(&4u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&zstd_extra_row, Some((&trunc_zstd_extra, &zstd_extra_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // `parse_old_field_spans` hardened guards:
        // (a) leading gap before first inline field (`next_inline_off != values_base`) -> Corrupted
        let mut gap_row = encode_row(&small_raw_row).unwrap().row_bytes;
        gap_row[sm_off + 4..sm_off + 8].copy_from_slice(&9u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&small_raw_row, Some((&gap_row, &small_raw_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );
        // (b) inline zstd field with `comp == 0` (`stored.len() == 8`) -> Corrupted
        let zstd_field_row = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::String("q".repeat(1000)))]),
            extra: BTreeMap::new(),
        };
        let enc_zf = encode_row(&zstd_field_row).unwrap();
        let (_, zf_off) = decode_row_header_ref(&enc_zf.row_bytes).unwrap();
        let mut comp0_zf = enc_zf.row_bytes[..zf_off + 16].to_vec();
        comp0_zf[zf_off + 12..zf_off + 16].copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&zstd_field_row, Some((&comp0_zf, &zstd_field_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );
        // (c) `FIELD_FLAG_BLOB` when `!header.has_blobs()` -> Corrupted
        let mut no_blob_flag_row = encode_row(&PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::String("b".repeat(5000)))]),
            extra: BTreeMap::new(),
        })
        .unwrap()
        .row_bytes;
        let flags_cleared = u16::from_le_bytes([no_blob_flag_row[2], no_blob_flag_row[3]]) & !FLAG_HAS_BLOBS;
        no_blob_flag_row[2..4].copy_from_slice(&flags_cleared.to_le_bytes());
        let blob_row_ref = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::String("b".repeat(5000)))]),
            extra: BTreeMap::new(),
        };
        assert_eq!(
            encode_row_with_reuse(&blob_row_ref, Some((&no_blob_flag_row, &blob_row_ref))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // (d) 2-field raw row where field 1 starts at values_base and field 2 has val_off == payload.len()
        //     (kills `val_off < values_base || val_off >= next_inline_off` `|| -> &&`).
        let two_field_raw = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::Int(1)), (FieldId(2), CanonicalValue::Int(2))]),
            extra: BTreeMap::new(),
        };
        let mut bad_second_off = encode_row(&two_field_raw).unwrap().row_bytes;
        let (_, tf_off) = decode_row_header_ref(&bad_second_off).unwrap();
        let tf_plen = (bad_second_off.len() - tf_off) as u32;
        bad_second_off[tf_off + 12..tf_off + 16].copy_from_slice(&tf_plen.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&two_field_raw, Some((&bad_second_off, &two_field_raw))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // (e) `FIELD_FLAG_BLOB` with `val_off == 0`, `FIELD_FLAG_ZSTD` with `orig == 0`, and
        //     `FLAG_EXTRA_ZSTD` with `orig_len == 0` -> Corrupted.
        let blob_row = PackedRow {
            header: mk_hdr(),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::String("b".repeat(5000)))]),
            extra: BTreeMap::new(),
        };
        let blob_enc = encode_row(&blob_row).unwrap();
        let (_, b_off) = decode_row_header_ref(&blob_enc.row_bytes).unwrap();
        let mut zero_blen = blob_enc.row_bytes.clone();
        zero_blen[b_off + 4..b_off + 8].copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&blob_row, Some((&zero_blen, &blob_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        let mut zero_zf_orig = enc_zf.row_bytes.clone();
        zero_zf_orig[zf_off + 8..zf_off + 12].copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&zstd_field_row, Some((&zero_zf_orig, &zstd_field_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        let mut zero_extra_orig = enc_zstd_extra.row_bytes.clone();
        zero_extra_orig[z_off + 4..z_off + 8].copy_from_slice(&0u32.to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&zstd_extra_row, Some((&zero_extra_orig, &zstd_extra_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // (f) Corrupted `FieldDir` blob length (`val_off = 100 != 5005`) must fail closed on:
        //     - `decode_row` (`decode_filtered`),
        //     - `PackedRowRef::get_field_ref`,
        //     - `encode_row_with_reuse` (`ReuseSpilledBlob` un-spill length check),
        //     and corrupted `orig` on `ReuseInlineZstd` forced to spill via 16 KiB cap must also fail closed!
        let mut wrong_blen = blob_enc.row_bytes.clone();
        wrong_blen[b_off + 4..b_off + 8].copy_from_slice(&100u32.to_le_bytes());
        let blob_map: BTreeMap<FieldId, Vec<u8>> = blob_enc.blobs.iter().cloned().collect();
        assert_eq!(
            decode_row(&wrong_blen, |fid| Ok(blob_map.get(&fid).cloned())).unwrap_err().code,
            ErrorCode::Corrupted
        );
        let parsed_wrong = PackedRowRef::parse(&wrong_blen).unwrap();
        assert_eq!(
            parsed_wrong
                .get_field_ref(FieldId(1), |fid| Ok(blob_map
                    .get(&fid)
                    .map(|v| std::borrow::Cow::Borrowed(v.as_slice()))))
                .unwrap_err()
                .code,
            ErrorCode::Corrupted
        );
        assert_eq!(
            encode_row_with_reuse(&blob_row, Some((&wrong_blen, &blob_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );
        // Trigger `ReuseInlineZstd` -> spill via 16 KiB row cap with corrupted `orig` (3500 != actual 1005).
        let mut bad_zstd_orig_row = enc_zf.row_bytes.clone();
        bad_zstd_orig_row[zf_off + 8..zf_off + 12].copy_from_slice(&3500u32.to_le_bytes());
        let mut expanded_row = zstd_field_row.clone();
        for i in 2..=6u16 {
            expanded_row.fields.insert(FieldId(i), CanonicalValue::String("x".repeat(3400)));
        }
        assert_eq!(
            encode_row_with_reuse(&expanded_row, Some((&bad_zstd_orig_row, &zstd_field_row))).unwrap_err().code,
            ErrorCode::Corrupted
        );

        // 3. `orig_len > MAX_DECOMPRESSED_BYTES` boundary via spilled blob `blen` in `old_raw` (zero 64 MiB alloc!).
        // blen == MAX_DECOMPRESSED_BYTES -> allowed; blen == MAX_DECOMPRESSED_BYTES + 1 -> ResourceLimit!
        let mut fake_spilled = blob_enc.row_bytes.clone();
        fake_spilled[b_off + 4..b_off + 8].copy_from_slice(&(MAX_DECOMPRESSED_BYTES as u32).to_le_bytes());
        assert!(encode_row_with_reuse(&blob_row, Some((&fake_spilled, &blob_row))).is_ok());
        fake_spilled[b_off + 4..b_off + 8].copy_from_slice(&((MAX_DECOMPRESSED_BYTES + 1) as u32).to_le_bytes());
        assert_eq!(
            encode_row_with_reuse(&blob_row, Some((&fake_spilled, &blob_row))).unwrap_err().code,
            ErrorCode::ResourceLimit
        );
        spilled_extra_row.header.flags = 0;
        let _ = exact_4k_extra;
    }

    #[test]
    fn visit_resolved_fields_over_64_archived_groups_and_scalar_ref_into_owned() {
        use crate::{FieldDef, FieldKind, TypeDef};
        // 130 distinct archived groups (crossing inline `u64`, word 0 of `seen_hi`, and word 1 of `seen_hi`),
        // each with two FieldIds (low & high) to verify deduplication without duplicate emissions.
        let mut fdefs = Vec::new();
        let mut fields = BTreeMap::new();
        for g in 0u16..130 {
            let low_id = FieldId(1 + g * 2);
            let high_id = FieldId(2 + g * 2);
            let name = format!("arch_{g:03}");
            fdefs.push(FieldDef {
                id: low_id,
                name: name.clone(),
                kind: FieldKind::String,
                optional: true,
                nullable: false,
                archived: true,
            });
            fdefs.push(FieldDef {
                id: high_id,
                name,
                kind: FieldKind::String,
                optional: true,
                nullable: false,
                archived: true,
            });
            fields.insert(low_id, CanonicalValue::String(format!("low-{g}")));
            fields.insert(high_id, CanonicalValue::String(format!("high-{g}")));
        }
        let tdef = TypeDef::new(TypeId(1), "ManyArch".into(), false, false, None, false, None, 300, fdefs);
        let extra = BTreeMap::new();
        let mut emitted = Vec::new();
        visit_resolved_fields_impl(&tdef, &fields, &extra, |k, v| {
            emitted.push((k, v.clone()));
            Ok::<(), std::convert::Infallible>(())
        })
        .unwrap();
        assert_eq!(emitted.len(), 130, "each archived group must be emitted exactly once");
        let resolved: BTreeMap<String, CanonicalValue> = emitted.into_iter().collect();
        assert_eq!(resolved.len(), 130);
        for g in 0u16..130 {
            let name = format!("arch_{g:03}");
            assert_eq!(resolved.get(name.as_str()), Some(&CanonicalValue::String(format!("high-{g}"))));
        }

        // Exhaustive `ScalarRef::into_owned` check across all 9 scalar variants.
        let scalars: [(ScalarRef<'_>, CanonicalValue); 9] = [
            (ScalarRef::Null, CanonicalValue::Null),
            (ScalarRef::Bool(true), CanonicalValue::Bool(true)),
            (ScalarRef::Int(-42), CanonicalValue::Int(-42)),
            (ScalarRef::Float(3.5), CanonicalValue::Float(3.5)),
            (ScalarRef::Timestamp { ms: 123456, ns: 789 }, CanonicalValue::Timestamp { ms: 123456, ns: 789 }),
            (ScalarRef::String("abc"), CanonicalValue::String("abc".into())),
            (ScalarRef::Bytes(b"xy"), CanonicalValue::Bytes(b"xy".to_vec())),
            (ScalarRef::EntityRef(7), CanonicalValue::EntityRef(7)),
            (ScalarRef::DanglingRef("gone"), CanonicalValue::DanglingRef("gone".into())),
        ];
        for (sref, expected) in scalars {
            assert_eq!(DecodedFieldRef::Borrowed(sref).into_owned(), expected);
        }

        // Stage 1C-2a (P1.5): `RowHeader::set_trashed` toggles ONLY `FLAG_TRASHED` and preserves
        // all non-trash storage flags (`FLAG_HAS_BLOBS | FLAG_HAS_EXTRA | FLAG_EXTRA_SPILLED | FLAG_EXTRA_ZSTD`).
        let mut hdr = RowHeader::new(TypeId(1), 0, "hdr-flags".into(), 1, 1, 1, 0);
        assert_eq!(hdr.flags_raw(), 0);
        assert!(!hdr.is_trashed());
        assert!(!hdr.extra_zstd());
        let non_trash = FLAG_HAS_BLOBS | FLAG_HAS_EXTRA | FLAG_EXTRA_SPILLED | FLAG_EXTRA_ZSTD;
        hdr.flags = non_trash;
        assert_eq!(hdr.flags_raw(), non_trash);
        assert!(hdr.has_blobs());
        assert!(hdr.has_extra());
        assert!(hdr.extra_spilled());
        assert!(hdr.extra_zstd());
        hdr.set_trashed(true);
        assert!(hdr.is_trashed());
        assert_eq!(hdr.flags_raw(), non_trash | FLAG_TRASHED);
        // Repeat `set_trashed(true)` must be idempotent (kills `|=` -> `^=`).
        hdr.set_trashed(true);
        assert!(hdr.is_trashed());
        assert_eq!(hdr.flags_raw(), non_trash | FLAG_TRASHED);
        hdr.set_trashed(false);
        assert!(!hdr.is_trashed());
        assert_eq!(hdr.flags_raw(), non_trash);
    }

    #[test]
    fn stage3a_patch_timestamps_in_place_and_skip_untouched_spilled_blobs() {
        let mut fields = BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::Int(10));
        fields.insert(FieldId(2), CanonicalValue::String("x".repeat(16 * 1024)));
        fields.insert(
            FieldId(3),
            CanonicalValue::Array(vec![CanonicalValue::Int(1), CanonicalValue::String("two".into())]),
        );
        fields.insert(FieldId(4), CanonicalValue::String("y".repeat(8 * 1024)));
        let row = PackedRow {
            header: RowHeader::new(TypeId(1), fields.len() as u16, "e-stage3a".into(), 5, 100, 200, 0),
            fields,
            extra: BTreeMap::new(),
        };
        let enc = encode_row(&row).unwrap();
        let blob_map: BTreeMap<FieldId, Vec<u8>> = enc.blobs.iter().cloned().collect();
        assert!(blob_map.contains_key(&FieldId(2)));
        assert!(blob_map.contains_key(&FieldId(4)));

        // 1. Single-pass `decode_inline_field_ref` decodes Array and Object inline fields cleanly.
        let rref = PackedRowRef::parse(&enc.row_bytes).unwrap();
        let arr_val = rref.get_field_ref(FieldId(3), |_| Ok(None)).unwrap().unwrap().into_owned();
        assert_eq!(arr_val, row.fields[&FieldId(3)]);

        // 3. `decode_row_skipping_blobs` + `encode_row_with_reuse_preserving_blobs` skips untouched
        //    `> 4 KiB` blobs with ZERO `load_blob` calls and emits byte-for-byte identical row bytes!
        let mut blob_reads = 0usize;
        let (partial_old, skipped) = decode_row_skipping_blobs(
            &enc.row_bytes,
            |fid, orig_len| orig_len > INLINE_BLOB_THRESHOLD && (fid == FieldId(2) || fid == FieldId(4)),
            |fid| {
                blob_reads += 1;
                Ok(blob_map.get(&fid).cloned())
            },
        )
        .unwrap();
        assert_eq!(blob_reads, 0, "skipped > 4 KiB blobs must not call load_blob");
        assert_eq!(skipped.len(), 2);
        assert_eq!(skipped[0].0, FieldId(2));
        assert_eq!(skipped[1].0, FieldId(4));

        let mut next = partial_old.clone();
        next.fields.insert(FieldId(1), CanonicalValue::Int(99));
        next.header.updated_seq = 6;
        next.header.updated_at_ms = 999;
        let enc_preserved =
            encode_row_with_reuse_preserving_blobs(&next, Some((&enc.row_bytes, &partial_old)), &skipped).unwrap();
        assert!(enc_preserved.blobs.is_empty(), "unchanged spilled blobs must not be re-emitted");
        assert_eq!(enc_preserved.blob_field_ids, vec![FieldId(2), FieldId(4)]);

        let mut full_next = row.clone();
        full_next.fields.insert(FieldId(1), CanonicalValue::Int(99));
        full_next.header.updated_seq = 6;
        full_next.header.updated_at_ms = 999;
        let enc_full = encode_row(&full_next).unwrap();
        assert_eq!(
            enc_preserved.row_bytes, enc_full.row_bytes,
            "preserving untouched spilled blobs must emit bit-identical row_bytes"
        );

        // Guard rails: colliding fid, duplicate fid, unsorted fids, and `<= INLINE_BLOB_THRESHOLD` / `> MAX_DECOMPRESSED_BYTES`
        // preserved lengths all fail closed (kills `<= -> <`, `<= -> ==`, `> -> >=`, `> -> ==`).
        assert_eq!(
            encode_row_with_reuse_preserving_blobs(&next, None, &[(FieldId(1), 10_000)]).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            encode_row_with_reuse_preserving_blobs(&next, None, &[(FieldId(2), INLINE_BLOB_THRESHOLD)])
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            encode_row_with_reuse_preserving_blobs(&next, None, &[(FieldId(2), 100)]).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert!(encode_row_with_reuse_preserving_blobs(&next, None, &[(FieldId(2), MAX_DECOMPRESSED_BYTES)]).is_ok());
        assert_eq!(
            encode_row_with_reuse_preserving_blobs(&next, None, &[(FieldId(2), MAX_DECOMPRESSED_BYTES + 1)])
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            encode_row_with_reuse_preserving_blobs(&next, None, &[(FieldId(4), 10_000), (FieldId(2), 10_000)])
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            encode_row_with_reuse_preserving_blobs(&next, None, &[(FieldId(2), 10_000), (FieldId(2), 10_000)])
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );

        // `decode_row_skipping_blobs` must reject skipping any spilled blob whose uncompressed size is
        // `<= INLINE_BLOB_THRESHOLD` (both `< 4096` and `== 4096` forced-spill blobs under the 16 KiB cap!).
        let mut cap_fields = BTreeMap::new();
        // 5 fields totaling > 16 KiB: FieldId(1) has exact 4096 B encoded value (5 + 4091),
        // FieldId(2..=5) have 4000 B encoded values (5 + 3995) -> forces FieldId(1) (4096 B) & FieldId(2) (4000 B) to spill!
        cap_fields.insert(FieldId(1), CanonicalValue::String("a".repeat(INLINE_BLOB_THRESHOLD - 5)));
        for fid in 2u16..=6 {
            cap_fields.insert(FieldId(fid), CanonicalValue::String("b".repeat(3995)));
        }
        let cap_row = PackedRow {
            header: RowHeader::new(TypeId(1), cap_fields.len() as u16, "cap-row".into(), 1, 1, 1, 0),
            fields: cap_fields,
            extra: BTreeMap::new(),
        };
        let cap_enc = encode_row(&cap_row).unwrap();
        let cap_blobs: BTreeMap<FieldId, Vec<u8>> = cap_enc.blobs.iter().cloned().collect();
        assert!(cap_blobs.contains_key(&FieldId(1)), "exact 4096 B field must be forced-spilled under 16 KiB cap");
        assert!(cap_blobs.contains_key(&FieldId(2)), "4000 B (< 4096) field must be forced-spilled under 16 KiB cap");
        assert_eq!(
            decode_row_skipping_blobs(
                &cap_enc.row_bytes,
                |fid, _| fid == FieldId(1),
                |fid| Ok(cap_blobs.get(&fid).cloned())
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            decode_row_skipping_blobs(
                &cap_enc.row_bytes,
                |fid, _| fid == FieldId(2),
                |fid| Ok(cap_blobs.get(&fid).cloned())
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn a_value_of_megabytes_comes_back_whole() {
        let text = CanonicalValue::String("one line of a long document\n".repeat(80_000));
        let row = make_row("doc", BTreeMap::from([(FieldId(1), text)]), BTreeMap::new());
        let encoded = encode_row(&row).unwrap();
        let [(field, blob)] = encoded.blobs.as_slice() else { panic!("expected one spill") };
        assert!(spilled_blob_len(blob).unwrap() > 2 * 1024 * 1024);
        let decoded = decode_row(&encoded.row_bytes, |fid| Ok((fid == *field).then(|| blob.clone()))).unwrap();
        assert_eq!(decoded.fields, row.fields);
    }

    #[test]
    fn a_kept_layout_reads_the_row_as_a_fresh_parse_does() {
        let text = |text: &str| CanonicalValue::String(text.into());
        let fields = BTreeMap::from([(FieldId(1), text("first")), (FieldId(4), CanonicalValue::Int(-3))]);
        let plain = BTreeMap::from([("a".into(), text("short")), ("b".into(), CanonicalValue::Bool(true))]);
        // Long and repetitive enough to be stored compressed.
        let packed = BTreeMap::from([("a".into(), text(&"again ".repeat(200))), ("b".into(), CanonicalValue::Int(5))]);
        for (extra, compressed) in [(BTreeMap::new(), false), (plain, false), (packed, true)] {
            let bytes = encode_row(&make_row("doc-1", fields.clone(), extra.clone())).unwrap().row_bytes;
            let bound = PackedRowLayout::parse(&bytes).unwrap().bind(&bytes).unwrap();
            assert_eq!((bound.header().ext_id, bound.header().extra_zstd()), ("doc-1", compressed));
            for name in ["a", "b", "c"] {
                assert_eq!(bound.get_inline_extra_field(name).unwrap(), extra.get(name).cloned(), "{name}");
            }
            let load = |_| -> Result<Option<Vec<u8>>> { panic!("nothing is spilled") };
            let (row, skipped) = bound.decode_filtered(true, true, |_| true, |_, _| false, load).unwrap();
            assert_eq!((&row.fields, &row.extra), (&fields, &extra));
            assert!(skipped.is_empty());
            assert_eq!(row, decode_row(&bytes, load).unwrap());
        }
    }

    #[test]
    fn a_header_tells_whether_the_row_has_undeclared_values() {
        // The other flags are set and clear in turn, so none of them can answer for this one.
        let short = CanonicalValue::Int(1);
        let long = CanonicalValue::Bytes(incompressible_bytes(INLINE_BLOB_THRESHOLD + 1, 1));
        for (field, extra, has_extra) in [
            (&short, None, false),
            (&long, None, false),
            (&short, Some(&short), true),
            (&long, Some(&short), true),
            (&short, Some(&long), true),
        ] {
            for trashed in [false, true] {
                let extra = extra.map(|value| ("more".to_owned(), value.clone())).into_iter().collect();
                let mut row = make_row("doc", BTreeMap::from([(FieldId(1), field.clone())]), extra);
                row.header.set_trashed(trashed);
                let encoded = encode_row(&row).unwrap();
                let blobs: BTreeMap<_, _> = encoded.blobs.into_iter().collect();
                let decoded = decode_row(&encoded.row_bytes, |fid| Ok(blobs.get(&fid).cloned())).unwrap();
                assert_eq!(decoded.header.has_extra(), has_extra);
                assert_eq!(decoded.header.is_trashed(), trashed);
            }
        }
    }

    #[test]
    fn an_external_id_has_1_to_256_bytes() {
        for (len, valid) in [(0, false), (1, true), (255, true), (256, true), (257, false)] {
            let row = make_row(&"i".repeat(len), BTreeMap::new(), BTreeMap::new());
            match encode_row(&row) {
                Ok(encoded) => {
                    assert!(valid, "{len} bytes");
                    assert_eq!(PackedRowRef::parse(&encoded.row_bytes).unwrap().header().ext_id, row.header.ext_id);
                }
                Err(err) => assert!(!valid && err.code == ErrorCode::InvalidArgument, "{len} bytes: {err}"),
            }
        }
    }

    #[test]
    fn undeclared_values_are_charged_with_their_names() {
        let extra =
            BTreeMap::from([("a".into(), CanonicalValue::Int(1)), ("longer name".into(), CanonicalValue::Int(2))]);
        let bytes = encode_row(&make_row("doc", BTreeMap::new(), extra.clone())).unwrap().row_bytes;
        let slice = PackedRowRef::parse(&bytes).unwrap().inline_extra.unwrap();
        // An integer owns nothing beyond the entry it sits in.
        let needed = 2 * size_of::<(String, CanonicalValue)>() + "a".len() + "longer name".len();
        for (limit, fits) in [(needed - 1, false), (needed, true)] {
            let (mut used, mut out) = (0, BTreeMap::new());
            let mut budget = ScanBudget::new(&mut used, limit, None);
            match decode_extra_slice(slice, &mut out, &mut budget) {
                Ok(()) => assert!(fits && out == extra && budget.used() == needed),
                Err(err) => assert!(!fits && err.code == ErrorCode::ResourceLimit, "{err}"),
            }
        }
    }

    #[test]
    fn a_blob_is_stored_in_its_shorter_form_and_plain_on_a_tie() {
        // Each zero after the noise saves one more byte, so the lengths pass through the tie one at a time.
        let mut seen = std::collections::BTreeSet::new();
        for zeros in 0..64 {
            let mut raw = incompressible_bytes(300, 7);
            raw.resize(300 + zeros, 0);
            let (plain, packed) = (1 + raw.len(), 1 + 4 + compress_zstd_level1(&raw).unwrap().len());
            let stored = compress_blob(&raw).unwrap();
            assert_eq!(
                (stored[0], stored.len()),
                if packed < plain { (1, packed) } else { (0, plain) },
                "{zeros} zeros"
            );
            assert_eq!(*decompress_blob(&stored).unwrap(), raw);
            seen.insert(packed as i64 - plain as i64);
        }
        assert!([-1, 0, 1].iter().all(|difference| seen.contains(difference)), "{seen:?}");
    }
}
