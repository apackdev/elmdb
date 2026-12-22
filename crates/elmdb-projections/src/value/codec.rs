use super::*;

/// Status flags returned when encoding a single `CanonicalValue` part into `TAG_MAIN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodedValuePart {
    pub is_null: bool,
    pub is_cut: bool,
}

/// Encoded compound `TAG_MAIN` key payload (without the leading `TAG_MAIN` byte or trailing `EntityKey`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedValueTuple {
    pub payload: Vec<u8>,
    /// `true` iff any indexed column in the tuple was `Null` (or omitted optional field).
    pub has_null: bool,
    /// `true` iff any encoded column exceeded [`MAX_VALUE_PART_BYTES`] (`240` bytes) and stopped with `[0x00, 0x01]`.
    pub is_cut: bool,
}

struct SinkFull;

struct BoundedOrderSink {
    buf: Vec<u8>,
    cap: usize,
    cut: bool,
}

impl BoundedOrderSink {
    fn new(cap: usize) -> Self {
        Self { buf: Vec::with_capacity(cap.min(64)), cap, cut: false }
    }

    #[inline]
    fn push(&mut self, b: u8) -> std::result::Result<(), SinkFull> {
        if self.buf.len() == self.cap {
            self.cut = true;
            return Err(SinkFull);
        }
        self.buf.push(b);
        Ok(())
    }

    fn extend(&mut self, bytes: &[u8]) -> std::result::Result<(), SinkFull> {
        let rem = self.cap - self.buf.len();
        if bytes.len() <= rem {
            self.buf.extend_from_slice(bytes);
            Ok(())
        } else {
            self.buf.extend_from_slice(&bytes[..rem]);
            self.cut = true;
            Err(SinkFull)
        }
    }

    fn write_escaped_untruncated(&mut self, bytes: &[u8]) -> std::result::Result<(), SinkFull> {
        for &b in bytes {
            if b == 0x00 {
                self.push(0x00)?;
                self.push(0xFF)?;
            } else {
                self.push(b)?;
            }
        }
        self.push(0x00)?;
        self.push(0x00)
    }
}

/// Writes the untruncated prefix-free total-order byte stream of `val` into `sink` (`O(cap)` work).
fn write_untruncated_order_stream(
    val: &CanonicalValue,
    sink: &mut BoundedOrderSink,
) -> std::result::Result<(), SinkFull> {
    match val {
        CanonicalValue::Null => sink.push(PART_NULL),
        CanonicalValue::Bool(b) => {
            sink.push(PART_BOOL)?;
            sink.push(u8::from(*b))
        }
        CanonicalValue::Int(_) | CanonicalValue::Float(_) => {
            let num = encode_numeric_index_key_total(val).expect("numeric value");
            sink.push(PART_NUMERIC)?;
            sink.extend(&num)
        }
        CanonicalValue::Timestamp { ms, ns } => {
            sink.push(PART_TIMESTAMP)?;
            let ordered_ms = (*ms as u64) ^ (1u64 << 63);
            sink.extend(&ordered_ms.to_be_bytes())?;
            sink.extend(&ns.to_be_bytes())
        }
        CanonicalValue::EntityRef(k) => {
            sink.push(PART_ENTITY_REF)?;
            sink.extend(&k.to_be_bytes())
        }
        CanonicalValue::String(s) => {
            sink.push(PART_STRING)?;
            sink.write_escaped_untruncated(s.as_bytes())
        }
        CanonicalValue::DanglingRef(s) => {
            sink.push(PART_DANGLING_REF)?;
            sink.write_escaped_untruncated(s.as_bytes())
        }
        CanonicalValue::Bytes(b) => {
            sink.push(PART_BYTES)?;
            sink.write_escaped_untruncated(b)
        }
        CanonicalValue::Array(items) => {
            sink.push(PART_ARRAY)?;
            for item in items {
                sink.push(0x01)?;
                write_untruncated_order_stream(item, sink)?;
            }
            sink.push(0x00)
        }
        CanonicalValue::Object(entries) => {
            sink.push(PART_OBJECT)?;
            for (k, v) in entries {
                sink.push(0x01)?;
                sink.write_escaped_untruncated(k.as_bytes())?;
                write_untruncated_order_stream(v, sink)?;
            }
            sink.push(0x00)
        }
    }
}

/// Encodes `raw_prefix` (`len <= MAX_VALUE_PART_BYTES`) with zero-escaping (`0x00 -> 0x00 0xFF`)
/// followed by `[0x00, 0x00]` when `!is_cut` or `[0x00, 0x01]` when `is_cut`.
pub(crate) fn encode_capped_order_bytes(raw_prefix: &[u8], is_cut: bool, out: &mut Vec<u8>) {
    for &b in raw_prefix {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(u8::from(is_cut));
}

/// Order-preserving, self-delimiting byte encoding:
/// escapes `0x00 -> 0x00 0xFF` and terminates with `0x00 0x00`.
pub(crate) fn encode_order_preserving_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    encode_capped_order_bytes(bytes, false, out);
}

/// Decodes one zero-escaped byte sequence (`0x00 0xFF -> 0x00`, terminated by `0x00 0x00` exact or
/// `0x00 0x01` cut), returning `(decoded_bytes, is_cut, bytes_consumed)`.
pub(crate) fn decode_capped_order_bytes(bytes: &[u8]) -> Result<(Vec<u8>, bool, usize)> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == 0x00 {
            if i + 1 >= bytes.len() {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated escaped byte sequence"));
            }
            match bytes[i + 1] {
                0x00 => return Ok((out, false, i + 2)),
                0x01 => return Ok((out, true, i + 2)),
                0xFF => {
                    out.push(0x00);
                    i += 2;
                }
                other => {
                    return Err(ElmdbError::new(
                        ErrorCode::Corrupted,
                        format!("invalid escape byte 0x{other:02x} in value index key"),
                    ));
                }
            }
        } else {
            out.push(b);
            i += 1;
        }
    }
    Err(ElmdbError::new(ErrorCode::Corrupted, "unterminated escaped byte sequence"))
}

/// Encodes a single `CanonicalValue` as a self-delimiting, lexicographically total-ordered `TAG_MAIN` part.
pub fn encode_value_part(val: &CanonicalValue, out: &mut Vec<u8>) -> EncodedValuePart {
    match val {
        CanonicalValue::Null => {
            out.push(PART_NULL);
            EncodedValuePart { is_null: true, is_cut: false }
        }
        CanonicalValue::Bool(b) => {
            out.push(PART_BOOL);
            out.push(u8::from(*b));
            EncodedValuePart { is_null: false, is_cut: false }
        }
        CanonicalValue::Int(_) | CanonicalValue::Float(_) => {
            let num = encode_numeric_index_key_total(val).expect("numeric value");
            out.push(PART_NUMERIC);
            out.extend_from_slice(&num);
            EncodedValuePart { is_null: false, is_cut: false }
        }
        CanonicalValue::Timestamp { ms, ns } => {
            out.push(PART_TIMESTAMP);
            let ordered_ms = (*ms as u64) ^ (1u64 << 63);
            out.extend_from_slice(&ordered_ms.to_be_bytes());
            out.extend_from_slice(&ns.to_be_bytes());
            EncodedValuePart { is_null: false, is_cut: false }
        }
        CanonicalValue::EntityRef(k) => {
            out.push(PART_ENTITY_REF);
            out.extend_from_slice(&k.to_be_bytes());
            EncodedValuePart { is_null: false, is_cut: false }
        }
        CanonicalValue::String(s) => {
            out.push(PART_STRING);
            let raw = s.as_bytes();
            let is_cut = raw.len() > MAX_VALUE_PART_BYTES;
            encode_capped_order_bytes(&raw[..raw.len().min(MAX_VALUE_PART_BYTES)], is_cut, out);
            EncodedValuePart { is_null: false, is_cut }
        }
        CanonicalValue::DanglingRef(s) => {
            out.push(PART_DANGLING_REF);
            let raw = s.as_bytes();
            let is_cut = raw.len() > MAX_VALUE_PART_BYTES;
            encode_capped_order_bytes(&raw[..raw.len().min(MAX_VALUE_PART_BYTES)], is_cut, out);
            EncodedValuePart { is_null: false, is_cut }
        }
        CanonicalValue::Bytes(b) => {
            out.push(PART_BYTES);
            let is_cut = b.len() > MAX_VALUE_PART_BYTES;
            encode_capped_order_bytes(&b[..b.len().min(MAX_VALUE_PART_BYTES)], is_cut, out);
            EncodedValuePart { is_null: false, is_cut }
        }
        CanonicalValue::Array(items) => {
            out.push(PART_ARRAY);
            let mut sink = BoundedOrderSink::new(MAX_VALUE_PART_BYTES);
            for item in items {
                if sink.push(0x01).is_err() || write_untruncated_order_stream(item, &mut sink).is_err() {
                    break;
                }
            }
            if !sink.cut {
                let _ = sink.push(0x00);
            }
            encode_capped_order_bytes(&sink.buf, sink.cut, out);
            EncodedValuePart { is_null: false, is_cut: sink.cut }
        }
        CanonicalValue::Object(entries) => {
            out.push(PART_OBJECT);
            let mut sink = BoundedOrderSink::new(MAX_VALUE_PART_BYTES);
            for (k, v) in entries {
                if sink.push(0x01).is_err()
                    || sink.write_escaped_untruncated(k.as_bytes()).is_err()
                    || write_untruncated_order_stream(v, &mut sink).is_err()
                {
                    break;
                }
            }
            if !sink.cut {
                let _ = sink.push(0x00);
            }
            encode_capped_order_bytes(&sink.buf, sink.cut, out);
            EncodedValuePart { is_null: false, is_cut: sink.cut }
        }
    }
}

/// Encodes a compound tuple of values into canonical `TAG_MAIN` payload bytes.
///
/// Stops appending column bytes immediately after the first column that sets `is_cut == true` so
/// `cut` tie groups share a contiguous `TAG_MAIN` prefix (while still tracking `has_null` across
/// all columns for column-order-independent `NULL != NULL` uniqueness exemption).
pub fn encode_compound_values(vals: &[&CanonicalValue]) -> EncodedValueTuple {
    let mut payload = Vec::new();
    let mut has_null = false;
    let mut is_cut = false;
    for &v in vals {
        if is_cut {
            if matches!(v, CanonicalValue::Null) {
                has_null = true;
            }
            continue;
        }
        let p = encode_value_part(v, &mut payload);
        has_null |= p.is_null;
        is_cut |= p.is_cut;
    }
    EncodedValueTuple { payload, has_null, is_cut }
}

/// Encodes a live `PackedRow` on `fields` into canonical `TAG_MAIN` payload bytes (treating
/// omitted optional fields on `row.fields` as `CanonicalValue::Null`).
pub fn encode_row_values(row: &PackedRow, fields: &[FieldId]) -> EncodedValueTuple {
    let mut payload = Vec::new();
    let mut has_null = false;
    let mut is_cut = false;
    for &fid in fields {
        let v = row.fields.get(&fid).unwrap_or(&CanonicalValue::Null);
        if is_cut {
            if matches!(v, CanonicalValue::Null) {
                has_null = true;
            }
            continue;
        }
        let p = encode_value_part(v, &mut payload);
        has_null |= p.is_null;
        is_cut |= p.is_cut;
    }
    EncodedValueTuple { payload, has_null, is_cut }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PartInfo {
    pub len: usize,
    pub is_null: bool,
    pub is_cut: bool,
}

/// Inspects one self-delimiting encoded value part at `bytes[0]`, returning its byte length and
/// `(is_null, is_cut)` status without allocating.
pub(super) fn inspect_value_part(bytes: &[u8]) -> Result<PartInfo> {
    let Some(&tag) = bytes.first() else {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "empty value index part"));
    };
    match tag {
        PART_NULL => Ok(PartInfo { len: 1, is_null: true, is_cut: false }),
        PART_BOOL => {
            if bytes.len() < 2 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated bool value part"));
            }
            Ok(PartInfo { len: 2, is_null: false, is_cut: false })
        }
        PART_NUMERIC => {
            if bytes.len() < 1 + NUMERIC_INDEX_KEY_LEN {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated numeric value part"));
            }
            Ok(PartInfo { len: 1 + NUMERIC_INDEX_KEY_LEN, is_null: false, is_cut: false })
        }
        PART_TIMESTAMP => {
            if bytes.len() < 13 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated timestamp value part"));
            }
            Ok(PartInfo { len: 13, is_null: false, is_cut: false })
        }
        PART_ENTITY_REF => {
            if bytes.len() < 9 {
                return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated ref value part"));
            }
            Ok(PartInfo { len: 9, is_null: false, is_cut: false })
        }
        PART_STRING | PART_DANGLING_REF | PART_BYTES | PART_ARRAY | PART_OBJECT => {
            let mut i = 1usize;
            while i < bytes.len() {
                if bytes[i] == 0x00 {
                    if i + 1 >= bytes.len() {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated variable value part"));
                    }
                    match bytes[i + 1] {
                        0x00 => return Ok(PartInfo { len: i + 2, is_null: false, is_cut: false }),
                        0x01 => return Ok(PartInfo { len: i + 2, is_null: false, is_cut: true }),
                        0xFF => i += 2,
                        _ => return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid escape in value part")),
                    }
                } else {
                    i += 1;
                }
            }
            Err(ElmdbError::new(ErrorCode::Corrupted, "unterminated variable value part"))
        }
        other => Err(ElmdbError::new(ErrorCode::Corrupted, format!("unknown value part tag 0x{other:02x}"))),
    }
}

/// Returns `true` iff `payload` ended at a `cut` (`[0x00, 0x01]`) column.
///
/// Fast O(1) path: since compound encoding stops immediately at the first `cut` column, any `cut`
/// payload MUST end with `[0x00, 0x01]`, rejecting 99.999% of keys in 2 byte loads.
#[inline]
pub fn payload_is_cut(payload: &[u8], arity: usize) -> Result<bool> {
    if !payload.ends_with(&[0x00, 0x01]) {
        return Ok(false);
    }
    if arity == 1 {
        return Ok(payload.first().copied().unwrap_or(0) >= PART_STRING);
    }
    let mut off = 0usize;
    while off < payload.len() {
        let info = inspect_value_part(&payload[off..])?;
        if info.is_cut {
            return Ok(true);
        }
        off += info.len;
    }
    Ok(false)
}

/// Returns `true` iff any encoded part in `payload` is `PART_NULL` (`0x00`) or `is_cut` (`[0x00, 0x01]`).
pub fn payload_has_null_or_cut(payload: &[u8]) -> Result<bool> {
    let mut off = 0usize;
    while off < payload.len() {
        let info = inspect_value_part(&payload[off..])?;
        if info.is_null || info.is_cut {
            return Ok(true);
        }
        off += info.len;
    }
    Ok(false)
}

/// Static scalar type hint used for lossless covering-index key decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueDecodeHint {
    Bool,
    Int,
    Timestamp,
    Ref,
    String,
    Bytes,
}

/// Result of decoding column `col_idx` from a `TAG_MAIN` key payload.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodedKeyColumn {
    Value(CanonicalValue),
    Null,
    Cut,
    Mismatch,
}

/// Decodes column `col_idx` from `payload` with explicit `Null` vs `Cut` vs `Mismatch` states so
/// `CoveringRows` handles `PART_NULL` and `cut` (`> 240 B`) columns with zero ambiguity.
pub fn decode_compound_column_state(payload: &[u8], col_idx: usize, hint: ValueDecodeHint) -> Result<DecodedKeyColumn> {
    let mut off = 0usize;
    for _ in 0..col_idx {
        let info = inspect_value_part(&payload[off..])?;
        if info.is_cut {
            return Ok(DecodedKeyColumn::Cut);
        }
        off += info.len;
    }
    let slice = &payload[off..];
    let info = inspect_value_part(slice)?;
    if info.is_null {
        return Ok(DecodedKeyColumn::Null);
    }
    if info.is_cut {
        return Ok(DecodedKeyColumn::Cut);
    }
    match (slice[0], hint) {
        (PART_BOOL, ValueDecodeHint::Bool) => Ok(DecodedKeyColumn::Value(CanonicalValue::Bool(slice[1] != 0))),
        (PART_NUMERIC, ValueDecodeHint::Int) => {
            let arr: [u8; NUMERIC_INDEX_KEY_LEN] = slice[1..1 + NUMERIC_INDEX_KEY_LEN].try_into().expect("10");
            Ok(match decode_numeric_index_key_as_int(&arr) {
                Some(i) => DecodedKeyColumn::Value(CanonicalValue::Int(i)),
                None => DecodedKeyColumn::Mismatch,
            })
        }
        (PART_TIMESTAMP, ValueDecodeHint::Timestamp) => {
            let ordered_ms = u64::from_be_bytes(slice[1..9].try_into().expect("8"));
            let ms = (ordered_ms ^ (1u64 << 63)) as i64;
            let ns = u32::from_be_bytes(slice[9..13].try_into().expect("4"));
            Ok(DecodedKeyColumn::Value(CanonicalValue::Timestamp { ms, ns }))
        }
        (PART_ENTITY_REF, ValueDecodeHint::Ref) => {
            let k = u64::from_be_bytes(slice[1..9].try_into().expect("8"));
            Ok(DecodedKeyColumn::Value(CanonicalValue::EntityRef(k)))
        }
        (PART_DANGLING_REF, ValueDecodeHint::Ref) => {
            let (raw, _, _) = decode_capped_order_bytes(&slice[1..info.len])?;
            let s = String::from_utf8(raw)
                .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in dangling ref key"))?;
            Ok(DecodedKeyColumn::Value(CanonicalValue::DanglingRef(s)))
        }
        (PART_STRING, ValueDecodeHint::String) => {
            let (raw, _, _) = decode_capped_order_bytes(&slice[1..info.len])?;
            let s = String::from_utf8(raw)
                .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in string value key"))?;
            Ok(DecodedKeyColumn::Value(CanonicalValue::String(s)))
        }
        (PART_BYTES, ValueDecodeHint::Bytes) => {
            let (raw, _, _) = decode_capped_order_bytes(&slice[1..info.len])?;
            Ok(DecodedKeyColumn::Value(CanonicalValue::Bytes(raw)))
        }
        _ => Ok(DecodedKeyColumn::Mismatch),
    }
}

/// Decodes column `col_idx` from a `TAG_MAIN` key payload (returning `Ok(None)` on `Null`, `Cut`, or `Mismatch`).
pub fn decode_compound_column(payload: &[u8], col_idx: usize, hint: ValueDecodeHint) -> Result<Option<CanonicalValue>> {
    match decode_compound_column_state(payload, col_idx, hint)? {
        DecodedKeyColumn::Value(v) => Ok(Some(v)),
        DecodedKeyColumn::Null | DecodedKeyColumn::Cut | DecodedKeyColumn::Mismatch => Ok(None),
    }
}

/// Decodes column `col_idx` from a `TAG_MAIN` key payload for `next_cursor` / `TopKWatermark`:
/// returns `Ok(Some(CanonicalValue::Null))` on `PART_NULL` (0 `entity_gets`!) and `Ok(Some(val))`
/// on non-cut self-identifying scalars/strings/bytes, returning `Ok(None)` ONLY when `cut` (`> 240 B`)
/// or untyped numeric/array/object requiring 1 boundary primary-field read.
pub fn decode_compound_column_for_cursor(
    payload: &[u8],
    col_idx: usize,
    hint: Option<ValueDecodeHint>,
) -> Result<Option<CanonicalValue>> {
    let mut off = 0usize;
    for _ in 0..col_idx {
        let info = inspect_value_part(&payload[off..])?;
        if info.is_cut {
            return Ok(None);
        }
        off += info.len;
    }
    let slice = &payload[off..];
    let info = inspect_value_part(slice)?;
    if info.is_null {
        return Ok(Some(CanonicalValue::Null));
    }
    if info.is_cut {
        return Ok(None);
    }
    match slice[0] {
        PART_BOOL => Ok(Some(CanonicalValue::Bool(slice[1] != 0))),
        PART_NUMERIC => {
            if hint == Some(ValueDecodeHint::Int) {
                let arr: [u8; NUMERIC_INDEX_KEY_LEN] = slice[1..1 + NUMERIC_INDEX_KEY_LEN].try_into().expect("10");
                Ok(decode_numeric_index_key_as_int(&arr).map(CanonicalValue::Int))
            } else {
                Ok(None)
            }
        }
        PART_TIMESTAMP => {
            let ordered_ms = u64::from_be_bytes(slice[1..9].try_into().expect("8"));
            let ms = (ordered_ms ^ (1u64 << 63)) as i64;
            let ns = u32::from_be_bytes(slice[9..13].try_into().expect("4"));
            Ok(Some(CanonicalValue::Timestamp { ms, ns }))
        }
        PART_ENTITY_REF => {
            let k = u64::from_be_bytes(slice[1..9].try_into().expect("8"));
            Ok(Some(CanonicalValue::EntityRef(k)))
        }
        PART_DANGLING_REF => {
            let (raw, _, _) = decode_capped_order_bytes(&slice[1..info.len])?;
            let s = String::from_utf8(raw)
                .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in dangling ref key"))?;
            Ok(Some(CanonicalValue::DanglingRef(s)))
        }
        PART_STRING => {
            let (raw, _, _) = decode_capped_order_bytes(&slice[1..info.len])?;
            let s = String::from_utf8(raw)
                .map_err(|_| ElmdbError::new(ErrorCode::Corrupted, "invalid utf8 in string value key"))?;
            Ok(Some(CanonicalValue::String(s)))
        }
        PART_BYTES => {
            let (raw, _, _) = decode_capped_order_bytes(&slice[1..info.len])?;
            Ok(Some(CanonicalValue::Bytes(raw)))
        }
        _ => Ok(None),
    }
}

/// Decodes a numeric column `col_idx` from a `TAG_MAIN` key payload as `(base_f64, int_delta)`
/// for lossless `ExactSum` accumulation (even on `Number`/`Any` fields!).
pub fn decode_compound_numeric_pair(payload: &[u8], col_idx: usize) -> Result<Option<(f64, i32)>> {
    let mut off = 0usize;
    for _ in 0..col_idx {
        let info = inspect_value_part(&payload[off..])?;
        if info.is_cut {
            return Ok(None);
        }
        off += info.len;
    }
    let slice = &payload[off..];
    if slice.first() != Some(&PART_NUMERIC) {
        return Ok(None);
    }
    if slice.len() < 1 + NUMERIC_INDEX_KEY_LEN {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated numeric value part"));
    }
    let arr: [u8; NUMERIC_INDEX_KEY_LEN] = slice[1..1 + NUMERIC_INDEX_KEY_LEN].try_into().expect("10");
    Ok(Some(decode_numeric_index_key(&arr)))
}

pub fn main_key_prefix(payload: &[u8]) -> Vec<u8> {
    let mut k = Vec::new();
    k.push(TAG_MAIN);
    k.extend_from_slice(payload);
    k
}

pub fn main_entity_key(payload: &[u8], key: EntityKey) -> Vec<u8> {
    let mut k = Vec::new();
    k.push(TAG_MAIN);
    k.extend_from_slice(payload);
    k.extend_from_slice(&key.to_be_bytes());
    k
}

pub fn decode_main_entry_key(k: &[u8]) -> Result<(&[u8], EntityKey)> {
    if k.len() < 10 || k[0] != TAG_MAIN {
        return Err(ElmdbError::new(ErrorCode::Corrupted, "corrupt value index TAG_MAIN key"));
    }
    let split = k.len() - 8;
    let ek = EntityKey::from_be_bytes(k[split..].try_into().expect("8"));
    Ok((&k[1..split], ek))
}
