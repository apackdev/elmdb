use super::*;

pub(super) const OPAQUE_CURSOR_PREFIX: &str = "ec1:";
pub(super) const CURSOR_KIND_ENTITY_KEY: u8 = 1;
pub(super) const CURSOR_KIND_SCORE: u8 = 2;
pub(super) const CURSOR_KIND_FIELD: u8 = 3;
pub(super) const CURSOR_KIND_OFFSET: u8 = 4;
const WITH_ORDINAL: u8 = 0x80;

// The v1 fingerprint predates the external-ID order variant. Preserve its
// original representation even for nested order slices, without cloning the
// plan or changing how plans are displayed to developers.
struct V1Order<'a>(&'a OrderSpec);
impl std::fmt::Debug for V1Order<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            OrderSpec::ExternalId(dir) => write!(f, "Field {{ field: FieldId(65535), dir: {dir:?}, locale: None }}"),
            order => order.fmt(f),
        }
    }
}

struct V1Input<'a>(&'a LogicalNode);
impl std::fmt::Debug for V1Input<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use LogicalNode::*;
        match self.0 {
            Source(_) => self.0.fmt(f),
            Filter { input, expr } => {
                f.debug_struct("Filter").field("input", &V1Input(input)).field("expr", expr).finish()
            }
            Score { input, spec } => {
                f.debug_struct("Score").field("input", &V1Input(input)).field("spec", spec).finish()
            }
            Traverse { input, spec } => {
                f.debug_struct("Traverse").field("input", &V1Input(input)).field("spec", spec).finish()
            }
            GraphAnalyze { input, spec } => {
                f.debug_struct("GraphAnalyze").field("input", &V1Input(input)).field("spec", spec).finish()
            }
            Distinct { input } => f.debug_struct("Distinct").field("input", &V1Input(input)).finish(),
            OrderSlice { input, order, after, limit } => f
                .debug_struct("OrderSlice")
                .field("input", &V1Input(input))
                .field("order", &V1Order(order))
                .field("after", after)
                .field("limit", limit)
                .finish(),
            Terminal { input, terminal } => {
                f.debug_struct("Terminal").field("input", &V1Input(input)).field("terminal", terminal).finish()
            }
        }
    }
}

pub(super) fn plan_cursor_fingerprint(schema: &CompiledSchema, input: &LogicalNode, order: &OrderSpec) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;

    struct Sha256FmtWriter(Sha256);
    impl Write for Sha256FmtWriter {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            self.0.update(s.as_bytes());
            Ok(())
        }
    }

    let mut w = Sha256FmtWriter(Sha256::new());
    w.0.update(b"elmdb-cursor-v1");
    w.0.update(schema.dataset_id);
    w.0.update(schema.cursor_epoch.to_le_bytes());
    // Hash all logical schema definitions (`types`, `fields`, `relations`, and logical `indexes`)
    // while omitting physical `idx.tree_gen` and `schema.epoch` so ping-pong maintenance swaps
    // (`rebuild`, HNSW `compact_now`) preserve in-flight cursors while any logical schema mutation
    // (`declare_schema` / `set_schema`) invalidates stale cursors immediately.
    for t in &schema.types {
        let _ = write!(
            &mut w,
            "T({:?},{:?},{},{},{:?},{},{:?},{:?});",
            t.id,
            t.name,
            t.archived,
            t.additional_fields,
            t.short_code,
            t.change_order,
            t.declared_by,
            t.fields()
        );
    }
    let _ = write!(&mut w, "R({:?});", schema.relations);
    for idx in &schema.indexes {
        let _ = write!(&mut w, "I({:?},{:?},{:?},{:?});", idx.id, idx.name, idx.type_id, idx.kind);
    }
    w.0.update(b"\x00");
    let _ = write!(&mut w, "{:?}", V1Input(input));
    w.0.update(b"\x00");
    let _ = write!(&mut w, "{:?}", V1Order(order));
    let digest = w.0.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

fn raw_len(cursor: &Cursor) -> usize {
    // Plan fingerprint, kind, key/offset, optional score or canonical
    // sort value. An occurrence appends its ordinal to the same boundary.
    match cursor {
        Cursor::EntityKey(_) | Cursor::Offset(_) => 25,
        Cursor::Score { .. } => 33,
        Cursor::Field { value, .. } => {
            25 + elmdb_wire::encoded_value_len_capped(value, usize::MAX).expect("in-memory value fits")
        }
        Cursor::Occurrence { boundary, .. } => raw_len(boundary) + 8,
    }
}

/// The binary token and its hex string coexist during serialization.
pub(crate) fn budgeted_cursor(cursor: Option<&Cursor>, remaining: usize) -> Result<Option<&Cursor>> {
    if let Some(c) = cursor
        && raw_len(c).saturating_mul(3).saturating_add(OPAQUE_CURSOR_PREFIX.len()) > remaining
    {
        return Err(ElmdbError::new(ErrorCode::ResourceLimit, "query cursor exceeds remaining heap budget"));
    }
    Ok(cursor)
}

pub(super) fn encode_opaque_cursor(plan_hash: &[u8; 16], cursor: &Cursor) -> String {
    let mut raw = Vec::with_capacity(raw_len(cursor));
    raw.extend_from_slice(plan_hash);
    let (cursor, ordinal) = match cursor {
        Cursor::Occurrence { boundary, ordinal } => (boundary.as_ref(), Some(*ordinal)),
        _ => (cursor, None),
    };
    match cursor {
        Cursor::EntityKey(k) => {
            raw.push(CURSOR_KIND_ENTITY_KEY);
            raw.extend_from_slice(&k.0.to_le_bytes());
        }
        Cursor::Score { score, key } => {
            raw.push(CURSOR_KIND_SCORE);
            raw.extend_from_slice(&key.0.to_le_bytes());
            raw.extend_from_slice(&score.to_bits().to_le_bytes());
        }
        Cursor::Field { value, key } => {
            raw.push(CURSOR_KIND_FIELD);
            raw.extend_from_slice(&key.0.to_le_bytes());
            elmdb_wire::encode_value(value, &mut raw);
        }
        Cursor::Offset(off) => {
            raw.push(CURSOR_KIND_OFFSET);
            raw.extend_from_slice(&off.to_le_bytes());
        }
        Cursor::Occurrence { .. } => unreachable!("occurrences wrap one keyset"),
    }
    if let Some(n) = ordinal {
        raw[16] |= WITH_ORDINAL;
        raw.extend_from_slice(&n.to_le_bytes());
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(OPAQUE_CURSOR_PREFIX.len() + raw.len() * 2);
    out.push_str(OPAQUE_CURSOR_PREFIX);
    for b in raw {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

pub(super) fn decode_hex_cursor(hex: &str) -> Result<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "malformed cursor encoding"));
    }
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char)
            .to_digit(16)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidArgument, "malformed cursor hex"))?;
        let lo = (pair[1] as char)
            .to_digit(16)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidArgument, "malformed cursor hex"))?;
        out.push(((hi * 16) + lo) as u8);
    }
    Ok(out)
}

pub(super) fn decode_opaque_cursor(
    token: &str,
    expected_plan_hash: &[u8; 16],
    expected_order: &OrderSpec,
) -> Result<Cursor> {
    let Some(hex) = token.strip_prefix(OPAQUE_CURSOR_PREFIX) else {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "invalid opaque cursor prefix"));
    };
    let raw = decode_hex_cursor(hex)?;
    if raw.len() < 25 {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "truncated opaque cursor"));
    }
    if &raw[0..16] != expected_plan_hash {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            "opaque cursor does not match this query plan, order, or schema epoch",
        ));
    }
    let kind = raw[16] & !WITH_ORDINAL;
    let (raw, ordinal) = if raw[16] & WITH_ORDINAL != 0 {
        if raw.len() < 33 || kind == CURSOR_KIND_OFFSET {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "invalid occurrence cursor"));
        }
        let (body, suffix) = raw.split_at(raw.len() - 8);
        let n = u64::from_le_bytes(suffix.try_into().expect("8"));
        if n == 0 {
            return Err(ElmdbError::new(ErrorCode::InvalidArgument, "invalid occurrence ordinal"));
        }
        (body, Some(n))
    } else {
        (raw.as_slice(), None)
    };
    let key = EntityKey(u64::from_le_bytes(raw[17..25].try_into().expect("8")));
    let boundary = match (kind, expected_order) {
        (CURSOR_KIND_ENTITY_KEY, OrderSpec::EntityKey(_)) => {
            if raw.len() != 25 {
                return Err(ElmdbError::new(ErrorCode::InvalidArgument, "corrupt entityKey cursor length"));
            }
            Ok(Cursor::EntityKey(key))
        }
        (CURSOR_KIND_SCORE, OrderSpec::Score(_)) => {
            if raw.len() != 33 {
                return Err(ElmdbError::new(ErrorCode::InvalidArgument, "corrupt score cursor length"));
            }
            let score = f64::from_bits(u64::from_le_bytes(raw[25..33].try_into().expect("8")));
            if !score.is_finite() {
                return Err(ElmdbError::new(ErrorCode::InvalidArgument, "score cursor contains non-finite score"));
            }
            Ok(Cursor::Score { score, key })
        }
        (CURSOR_KIND_FIELD, OrderSpec::Field { .. } | OrderSpec::ExternalId(_)) => {
            let (value, consumed) = elmdb_wire::decode_value(&raw[25..])
                .map_err(|_| ElmdbError::new(ErrorCode::InvalidArgument, "corrupt field cursor value"))?;
            if 25 + consumed != raw.len() {
                return Err(ElmdbError::new(ErrorCode::InvalidArgument, "trailing bytes in field cursor"));
            }
            Ok(Cursor::Field { value, key })
        }
        (CURSOR_KIND_OFFSET, _) => {
            if raw.len() != 25 {
                return Err(ElmdbError::new(ErrorCode::InvalidArgument, "corrupt offset cursor length"));
            }
            Ok(Cursor::Offset(key.0))
        }
        _ => Err(ElmdbError::new(ErrorCode::InvalidArgument, "opaque cursor kind does not match OrderSlice")),
    }?;
    Ok(match ordinal {
        Some(ordinal) => Cursor::Occurrence { boundary: Box::new(boundary), ordinal },
        None => boundary,
    })
}

pub(super) fn encode_plan_next_cursor(
    schema: &CompiledSchema,
    root: &LogicalNode,
    cursor: Option<&Cursor>,
) -> Option<String> {
    let cursor = cursor?;
    let order_node = match root {
        LogicalNode::Terminal { input, .. } => input.as_ref(),
        other => other,
    };
    let LogicalNode::OrderSlice { input, order, .. } = order_node else {
        return None;
    };
    let hash = plan_cursor_fingerprint(schema, input, order);
    Some(encode_opaque_cursor(&hash, cursor))
}
