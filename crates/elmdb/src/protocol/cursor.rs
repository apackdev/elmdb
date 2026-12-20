use super::*;
use sha2::{Digest, Sha256};
use std::fmt::Write;

pub(super) const OPAQUE_CURSOR_PREFIX: &str = "ec1:";
const LOGICAL_IDS_PREFIX: &str = "ec2:";
pub(super) const CURSOR_KIND_ENTITY_KEY: u8 = 1;
pub(super) const CURSOR_KIND_SCORE: u8 = 2;
pub(super) const CURSOR_KIND_FIELD: u8 = 3;
pub(super) const CURSOR_KIND_OFFSET: u8 = 4;
const WITH_ORDINAL: u8 = 0x80;

// ec1 is a compatibility format. Stream its original node labels and
// separators directly into the digest, independently of LogicalNode's
// developer-facing Debug output. Do not change this grammar in place.
fn write_v1_order(out: &mut impl std::fmt::Write, order: &OrderSpec) -> std::fmt::Result {
    match order {
        OrderSpec::ExternalId(dir) => write!(out, "Field {{ field: FieldId(65535), dir: {dir:?}, locale: None }}"),
        OrderSpec::Input => out.write_str("Input"),
        OrderSpec::EntityKey(dir) => write!(out, "EntityKey({dir:?})"),
        OrderSpec::Score(dir) => write!(out, "Score({dir:?})"),
        OrderSpec::Field { field, dir, locale } => {
            write!(out, "Field {{ field: {field:?}, dir: {dir:?}, locale: {locale:?} }}")
        }
    }
}

fn write_v1_input(out: &mut impl std::fmt::Write, node: &LogicalNode) -> std::fmt::Result {
    use LogicalNode::*;
    let (tag, input) = match node {
        Source(SourceSpec::ResolvedIds { keys, .. }) => {
            // Existing ec1 tokens bind to the original resolved keys.
            return write!(out, "Source(LiteralKeys({keys:?}))");
        }
        Source(source) => return write!(out, "Source({source:?})"),
        Filter { input, .. } => ("Filter", input),
        Score { input, .. } => ("Score", input),
        Traverse { input, .. } => ("Traverse", input),
        GraphAnalyze { input, .. } => ("GraphAnalyze", input),
        Distinct { input } => ("Distinct", input),
        OrderSlice { input, .. } => ("OrderSlice", input),
        Terminal { input, .. } => ("Terminal", input),
    };
    write!(out, "{tag} {{ input: ")?;
    write_v1_input(out, input)?;
    match node {
        Filter { expr, .. } => write!(out, ", expr: {expr:?}")?,
        Score { spec, .. } => write!(out, ", spec: {spec:?}")?,
        Traverse { spec, .. } => write!(out, ", spec: {spec:?}")?,
        GraphAnalyze { spec, .. } => write!(out, ", spec: {spec:?}")?,
        OrderSlice { order, after, limit, .. } => {
            out.write_str(", order: ")?;
            write_v1_order(out, order)?;
            write!(out, ", after: {after:?}, limit: {limit:?}")?;
        }
        Terminal { terminal, .. } => write!(out, ", terminal: {terminal:?}")?,
        Source(_) | Distinct { .. } => {}
    }
    out.write_str(" }")
}

fn logical_identity(mut input: &LogicalNode) -> Option<&[u8; 32]> {
    loop {
        input = match input {
            LogicalNode::Source(SourceSpec::ResolvedIds { identity, .. }) => return Some(identity),
            LogicalNode::Source(_) => return None,
            LogicalNode::Filter { input, .. }
            | LogicalNode::Score { input, .. }
            | LogicalNode::Traverse { input, .. }
            | LogicalNode::GraphAnalyze { input, .. }
            | LogicalNode::OrderSlice { input, .. }
            | LogicalNode::Terminal { input, .. }
            | LogicalNode::Distinct { input } => input,
        };
    }
}

struct Sha256FmtWriter(Sha256);
impl Write for Sha256FmtWriter {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.update(s.as_bytes());
        Ok(())
    }
}

// The compiled plan loses external names (including missing targets, all
// mapped to key zero). Bind the original steps and native literal sidecar
// up to this order boundary, never the current limit or continuation.
pub(super) fn bind_logical_input(
    mut input: &mut LogicalNode,
    ids: [u8; 32],
    steps: &[QueryStep],
    literals: &[CanonicalValue],
) {
    let mut w = Sha256FmtWriter(Sha256::new());
    w.0.update(ids);
    let _ = write!(w, "{steps:?}\0{literals:?}");
    loop {
        input = match input {
            LogicalNode::Source(SourceSpec::ResolvedIds { identity, .. }) => {
                *identity = w.0.finalize().into();
                return;
            }
            LogicalNode::Source(_) => unreachable!("ordered literal IDs"),
            LogicalNode::Filter { input, .. }
            | LogicalNode::Score { input, .. }
            | LogicalNode::Traverse { input, .. }
            | LogicalNode::GraphAnalyze { input, .. }
            | LogicalNode::OrderSlice { input, .. }
            | LogicalNode::Terminal { input, .. }
            | LogicalNode::Distinct { input } => input,
        };
    }
}

pub(super) fn plan_cursor_fingerprint(schema: &CompiledSchema, input: &LogicalNode, order: &OrderSpec) -> [u8; 16] {
    fingerprint(schema, input, order, None)
}

fn fingerprint(
    schema: &CompiledSchema,
    input: &LogicalNode,
    order: &OrderSpec,
    identity: Option<&[u8; 32]>,
) -> [u8; 16] {
    let mut w = Sha256FmtWriter(Sha256::new());
    w.0.update(if identity.is_some() { b"elmdb-cursor-v2" } else { b"elmdb-cursor-v1" });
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
    if let Some(identity) = identity {
        let _ = write!(w, "Source(ResolvedIds({identity:?}))");
    } else {
        let _ = write_v1_input(&mut w, input);
    }
    w.0.update(b"\x00");
    let _ = write_v1_order(&mut w, order);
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

#[cfg(test)]
pub(super) fn encode_opaque_cursor(plan_hash: &[u8; 16], cursor: &Cursor) -> String {
    encode_cursor(OPAQUE_CURSOR_PREFIX, plan_hash, cursor)
}

fn encode_cursor(prefix: &str, plan_hash: &[u8; 16], cursor: &Cursor) -> String {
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
    let mut out = String::with_capacity(prefix.len() + raw.len() * 2);
    out.push_str(prefix);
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

pub(super) fn decode_plan_cursor(
    schema: &CompiledSchema,
    input: &LogicalNode,
    order: &OrderSpec,
    token: &str,
    budget: &mut elmdb_wire::ScanBudget<'_>,
    legacy: impl FnOnce(&mut elmdb_wire::ScanBudget<'_>) -> Result<Option<[u8; 16]>>,
) -> Result<Cursor> {
    // Legacy tokens can still resume at unchanged physical keys. Newly
    // emitted literal cursors use the external ID list across snapshots.
    let identity = logical_identity(input).filter(|_| token.starts_with(LOGICAL_IDS_PREFIX));
    let hash = fingerprint(schema, input, order, identity);
    let prefix = if identity.is_some() { LOGICAL_IDS_PREFIX } else { OPAQUE_CURSOR_PREFIX };
    decode_cursor_budgeted(token, prefix, &hash, order, budget, legacy)
}

pub(super) fn decode_opaque_cursor(
    token: &str,
    expected_plan_hash: &[u8; 16],
    expected_order: &OrderSpec,
) -> Result<Cursor> {
    decode_cursor_budgeted(
        token,
        OPAQUE_CURSOR_PREFIX,
        expected_plan_hash,
        expected_order,
        &mut elmdb_wire::ScanBudget::unbounded(),
        |_| Ok(None),
    )
}

pub(super) fn decode_cursor_budgeted(
    token: &str,
    prefix: &str,
    expected_plan_hash: &[u8; 16],
    expected_order: &OrderSpec,
    budget: &mut elmdb_wire::ScanBudget<'_>,
    legacy: impl FnOnce(&mut elmdb_wire::ScanBudget<'_>) -> Result<Option<[u8; 16]>>,
) -> Result<Cursor> {
    let Some(hex) = token.strip_prefix(prefix) else {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "invalid opaque cursor prefix"));
    };
    budget.with_scratch(hex.len() / 2, |budget| {
        let bytes = decode_hex_cursor(hex)?;
        decode_cursor_bytes(&bytes, expected_plan_hash, expected_order, budget, legacy)
    })
}

fn decode_cursor_bytes(
    raw: &[u8],
    expected_plan_hash: &[u8; 16],
    expected_order: &OrderSpec,
    budget: &mut elmdb_wire::ScanBudget<'_>,
    legacy: impl FnOnce(&mut elmdb_wire::ScanBudget<'_>) -> Result<Option<[u8; 16]>>,
) -> Result<Cursor> {
    if raw.len() < 25 {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "truncated opaque cursor"));
    }
    if &raw[0..16] != expected_plan_hash && legacy(budget)?.is_none_or(|hash| hash != raw[..16]) {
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
        (raw, None)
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
            let (value, consumed) =
                elmdb_wire::decode_value_budgeted(&raw[25..], budget).map_err(|err| match err.code {
                    ErrorCode::ResourceLimit | ErrorCode::Cancelled => err,
                    _ => ElmdbError::new(ErrorCode::InvalidArgument, "corrupt field cursor value"),
                })?;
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
        Some(ordinal) => {
            budget.charge(size_of::<Cursor>())?;
            Cursor::Occurrence { boundary: Box::new(boundary), ordinal }
        }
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
    let identity = logical_identity(input);
    let hash = fingerprint(schema, input, order, identity);
    let prefix = if identity.is_some() { LOGICAL_IDS_PREFIX } else { OPAQUE_CURSOR_PREFIX };
    Some(encode_cursor(prefix, &hash, cursor))
}
