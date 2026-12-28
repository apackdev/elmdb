//! Single-pass binary batch wire framing (`elmdb-wire`, `EWB1`).
//!
//! Write frames support intra-batch entity references (`EntityTarget::BatchSlot(u32)`),
//! allowing `create + link` flows inside one N-API crossing without dropping to `transact()`.

use crate::budget::ScanBudget;
use crate::error::{ElmdbError, ErrorCode, Result};
use crate::value::{CanonicalValue, decode_value_budgeted, encode_value};

const BATCH_MAGIC: [u8; 4] = *b"EWB1";

/// Target entity inside a wire operation: either an external string ID or a 0-based slot
/// referencing an entity created earlier in the same batch frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EntityTarget {
    ExternalId(String),
    BatchSlot(u32),
}

/// One typed write operation encoded in a batch wire frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireOp {
    Create {
        type_name: String,
        external_id: Option<String>,
        fields: Vec<(String, CanonicalValue)>,
    },
    Patch {
        target: EntityTarget,
        fields: Vec<(String, CanonicalValue)>,
    },
    Unset {
        target: EntityTarget,
        fields: Vec<String>,
    },
    Trash {
        target: EntityTarget,
    },
    Restore {
        target: EntityTarget,
    },
    Destroy {
        target: EntityTarget,
    },
    /// Adds an edge. Both ends must be live: a trashed one fails with `ENTITY_TRASHED`, although a ref
    /// field may point at a trashed entity. An edge outlives the trashing of either end.
    Link {
        source: EntityTarget,
        rel_kind: String,
        target: EntityTarget,
        weight: Option<u64>, // f64 bits
        info: Option<CanonicalValue>,
    },
    Unlink {
        source: EntityTarget,
        rel_kind: Option<String>,
        target: Option<EntityTarget>,
    },
    Upsert {
        type_name: String,
        external_id: String,
        fields: Vec<(String, CanonicalValue)>,
    },
}

/// Encodes a batch of write operations into a single contiguous binary wire frame.
pub fn encode_batch(ops: &[WireOp]) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + ops.len() * 32);
    out.extend_from_slice(&BATCH_MAGIC);
    write_u32(ops.len(), &mut out);
    for op in ops {
        match op {
            WireOp::Create { type_name, external_id, fields } => {
                out.push(1);
                write_str(type_name, &mut out);
                match external_id {
                    Some(id) => {
                        out.push(1);
                        write_str(id, &mut out);
                    }
                    None => out.push(0),
                }
                write_field_pairs(fields, &mut out);
            }
            WireOp::Patch { target, fields } => {
                out.push(2);
                write_target(target, &mut out);
                write_field_pairs(fields, &mut out);
            }
            WireOp::Unset { target, fields } => {
                out.push(3);
                write_target(target, &mut out);
                write_u32(fields.len(), &mut out);
                for f in fields {
                    write_str(f, &mut out);
                }
            }
            WireOp::Trash { target } => {
                out.push(4);
                write_target(target, &mut out);
            }
            WireOp::Restore { target } => {
                out.push(5);
                write_target(target, &mut out);
            }
            WireOp::Destroy { target } => {
                out.push(6);
                write_target(target, &mut out);
            }
            WireOp::Link { source, rel_kind, target, weight, info } => {
                out.push(7);
                write_target(source, &mut out);
                write_str(rel_kind, &mut out);
                write_target(target, &mut out);
                match weight {
                    Some(bits) => {
                        out.push(1);
                        out.extend_from_slice(&bits.to_le_bytes());
                    }
                    None => out.push(0),
                }
                match info {
                    Some(v) => {
                        out.push(1);
                        encode_value(v, &mut out);
                    }
                    None => out.push(0),
                }
            }
            WireOp::Unlink { source, rel_kind, target } => {
                out.push(8);
                write_target(source, &mut out);
                match rel_kind {
                    Some(k) => {
                        out.push(1);
                        write_str(k, &mut out);
                    }
                    None => out.push(0),
                }
                match target {
                    Some(t) => {
                        out.push(1);
                        write_target(t, &mut out);
                    }
                    None => out.push(0),
                }
            }
            WireOp::Upsert { type_name, external_id, fields } => {
                out.push(9);
                write_str(type_name, &mut out);
                write_str(external_id, &mut out);
                write_field_pairs(fields, &mut out);
            }
        }
    }
    out
}

/// Maximum allowed size of an `EWB1` binary batch wire frame (`256 MiB`).
pub const MAX_WIRE_BATCH_BYTES: usize = 256 * 1024 * 1024;

/// Maximum number of values in a batch frame, those inside lists and objects included. A value of one byte takes 32 in
/// memory, so the size of the frame alone is no limit.
pub const MAX_WIRE_BATCH_VALUES: usize = 1_000_000;

/// Decodes a binary batch frame in one single pass.
pub fn decode_batch(buf: &[u8]) -> Result<Vec<WireOp>> {
    decode_batch_within(buf, MAX_WIRE_BATCH_BYTES, MAX_WIRE_BATCH_VALUES)
}

fn decode_batch_within(buf: &[u8], max_bytes: usize, max_values: usize) -> Result<Vec<WireOp>> {
    if buf.len() > max_bytes {
        return Err(ElmdbError::new(
            ErrorCode::InvalidWireFrame,
            format!("wire batch frame size {} exceeds maximum {max_bytes} bytes", buf.len()),
        ));
    }
    let mut r = SliceReader { buf, pos: 0, budget: ScanBudget::for_values(max_values) };
    if r.take(4)? != BATCH_MAGIC {
        return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "bad batch wire magic"));
    }
    let op_count = r.read_u32()? as usize;
    if op_count > buf.len() {
        return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "corrupt batch op count"));
    }
    let mut ops = Vec::with_capacity(op_count.min(256));
    for _ in 0..op_count {
        let tag = r.read_u8()?;
        let op = match tag {
            1 => {
                let type_name = r.read_str()?.to_owned();
                let external_id = match r.read_u8()? {
                    0 => None,
                    1 => Some(r.read_str()?.to_owned()),
                    _ => return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "bad opt tag")),
                };
                let fields = read_field_pairs(&mut r)?;
                WireOp::Create { type_name, external_id, fields }
            }
            2 => {
                let target = read_target(&mut r)?;
                let fields = read_field_pairs(&mut r)?;
                WireOp::Patch { target, fields }
            }
            3 => {
                let target = read_target(&mut r)?;
                let count = r.read_u32()? as usize;
                let mut fields = Vec::with_capacity(count.min(64));
                for _ in 0..count {
                    fields.push(r.read_str()?.to_owned());
                }
                WireOp::Unset { target, fields }
            }
            4 => WireOp::Trash { target: read_target(&mut r)? },
            5 => WireOp::Restore { target: read_target(&mut r)? },
            6 => WireOp::Destroy { target: read_target(&mut r)? },
            7 => {
                let source = read_target(&mut r)?;
                let rel_kind = r.read_str()?.to_owned();
                let target = read_target(&mut r)?;
                let weight = match r.read_u8()? {
                    0 => None,
                    1 => Some(r.read_u64()?),
                    _ => return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "bad weight opt tag")),
                };
                let info = match r.read_u8()? {
                    0 => None,
                    1 => Some(r.read_value()?),
                    _ => return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "bad info opt tag")),
                };
                WireOp::Link { source, rel_kind, target, weight, info }
            }
            8 => {
                let source = read_target(&mut r)?;
                let rel_kind = match r.read_u8()? {
                    0 => None,
                    1 => Some(r.read_str()?.to_owned()),
                    _ => return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "bad rel_kind opt tag")),
                };
                let target = match r.read_u8()? {
                    0 => None,
                    1 => Some(read_target(&mut r)?),
                    _ => return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "bad target opt tag")),
                };
                WireOp::Unlink { source, rel_kind, target }
            }
            9 => {
                let type_name = r.read_str()?.to_owned();
                let external_id = r.read_str()?.to_owned();
                let fields = read_field_pairs(&mut r)?;
                WireOp::Upsert { type_name, external_id, fields }
            }
            other => {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, format!("unknown wire op tag {other}")));
            }
        };
        ops.push(op);
    }
    if r.pos != buf.len() {
        return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "trailing bytes in batch frame"));
    }
    Ok(ops)
}

fn write_u32(n: usize, out: &mut Vec<u8>) {
    let v = u32::try_from(n).expect("wire len fits u32");
    out.extend_from_slice(&v.to_le_bytes());
}

fn write_str(s: &str, out: &mut Vec<u8>) {
    write_u32(s.len(), out);
    out.extend_from_slice(s.as_bytes());
}

fn write_target(t: &EntityTarget, out: &mut Vec<u8>) {
    match t {
        EntityTarget::ExternalId(id) => {
            out.push(0);
            write_str(id, out);
        }
        EntityTarget::BatchSlot(slot) => {
            out.push(1);
            out.extend_from_slice(&slot.to_le_bytes());
        }
    }
}

fn write_field_pairs(fields: &[(String, CanonicalValue)], out: &mut Vec<u8>) {
    write_u32(fields.len(), out);
    for (k, v) in fields {
        write_str(k, out);
        encode_value(v, out);
    }
}

fn read_target(r: &mut SliceReader<'_>) -> Result<EntityTarget> {
    match r.read_u8()? {
        0 => Ok(EntityTarget::ExternalId(r.read_str()?.to_owned())),
        1 => Ok(EntityTarget::BatchSlot(r.read_u32()?)),
        other => Err(ElmdbError::new(ErrorCode::InvalidWireFrame, format!("bad EntityTarget tag {other}"))),
    }
}

fn read_field_pairs(r: &mut SliceReader<'_>) -> Result<Vec<(String, CanonicalValue)>> {
    let count = r.read_u32()? as usize;
    let mut fields = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let k = r.read_str()?.to_owned();
        let v = r.read_value()?;
        fields.push((k, v));
    }
    Ok(fields)
}

struct SliceReader<'a> {
    buf: &'a [u8],
    pos: usize,
    budget: ScanBudget<'static>,
}

impl<'a> SliceReader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidWireFrame, "wire offset overflow"))?;
        let s = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidWireFrame, "unexpected EOF in wire frame"))?;
        self.pos = end;
        Ok(s)
    }

    fn take_array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let s = self.take(N)?;
        s.try_into().map_err(|_| ElmdbError::new(ErrorCode::InvalidWireFrame, "unexpected EOF in wire frame"))
    }

    fn read_u8(&mut self) -> Result<u8> {
        let [b] = self.take_array::<1>()?;
        Ok(b)
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take_array::<4>()?))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take_array::<8>()?))
    }

    fn read_str(&mut self) -> Result<&'a str> {
        let len = self.read_u32()? as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes)
            .map_err(|_| ElmdbError::new(ErrorCode::InvalidWireFrame, "invalid UTF-8 in wire frame"))
    }

    fn read_value(&mut self) -> Result<CanonicalValue> {
        let tail = self
            .buf
            .get(self.pos..)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidWireFrame, "unexpected EOF in wire frame"))?;
        let (val, consumed) = decode_value_budgeted(tail, &mut self.budget)?;
        self.pos = self
            .pos
            .checked_add(consumed)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidWireFrame, "wire offset overflow"))?;
        Ok(val)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_roundtrips_intra_batch_slots() {
        let ops = vec![
            WireOp::Create {
                type_name: "Task".into(),
                external_id: None,
                fields: vec![("title".into(), CanonicalValue::String("Ship v2".into()))],
            },
            WireOp::Link {
                source: EntityTarget::BatchSlot(0),
                rel_kind: "IN".into(),
                target: EntityTarget::ExternalId("Folder-1".into()),
                weight: Some(1.5f64.to_bits()),
                info: None,
            },
        ];
        assert_eq!(decode_batch(&encode_batch(&ops)).unwrap(), ops);
    }

    #[test]
    fn batch_distinguishes_missing_operations_from_an_excessive_count() {
        let mut frame = encode_batch(&[]);
        let len = frame.len() as u32;
        for (count, reason) in [(len, "EOF"), (len + 1, "op count")] {
            frame[4..8].copy_from_slice(&count.to_le_bytes());
            let err = decode_batch(&frame).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidWireFrame);
            assert!(err.message.contains(reason), "{err}");
        }
    }

    #[test]
    fn golden_bytes_of_a_frame() {
        let ops = vec![WireOp::Create {
            type_name: "T".into(),
            external_id: Some("t1".into()),
            fields: vec![("n".into(), CanonicalValue::Int(7))],
        }];
        let batch_bytes = encode_batch(&ops);
        let expected_batch: &[u8] = &[
            b'E', b'W', b'B', b'1', // magic
            1, 0, 0, 0, // op count
            1, // OpTag::Create
            1, 0, 0, 0, b'T', // type_name
            1, 2, 0, 0, 0, b't', b'1', // Some("t1")
            1, 0, 0, 0, // field count
            1, 0, 0, 0, b'n', // field name
            0x03, 7, 0, 0, 0, 0, 0, 0, 0, // Int(7)
        ];
        assert_eq!(batch_bytes.as_slice(), expected_batch);
        assert_eq!(decode_batch(expected_batch).unwrap(), ops);
    }

    #[test]
    fn upsert_wire_op_roundtrips() {
        let ops = vec![
            WireOp::Upsert {
                type_name: "Thread".into(),
                external_id: "Thread-1".into(),
                fields: vec![
                    ("topic".into(), CanonicalValue::String("hello".into())),
                    ("count".into(), CanonicalValue::Int(3)),
                ],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("Note-1".into()),
                fields: vec![("title".into(), CanonicalValue::String("x".into()))],
            },
        ];
        let encoded = encode_batch(&ops);
        assert_eq!(MAX_WIRE_BATCH_BYTES, 256 * 1024 * 1024);
        assert_eq!(decode_batch_within(&encoded, encoded.len(), MAX_WIRE_BATCH_VALUES).unwrap(), ops);
        assert_eq!(
            decode_batch_within(&encoded, encoded.len() - 1, MAX_WIRE_BATCH_VALUES).unwrap_err().code,
            ErrorCode::InvalidWireFrame
        );
    }

    #[test]
    fn a_batch_counts_the_values_inside_values_and_refuses_too_many_before_it_makes_them() {
        let nulls = |n| CanonicalValue::Array(vec![CanonicalValue::Null; n]);
        let patch = |value| WireOp::Patch {
            target: EntityTarget::ExternalId("a".into()),
            fields: vec![("v".into(), value), ("w".into(), CanonicalValue::Bool(true))],
        };
        let info = Some(CanonicalValue::Object(vec![("k".into(), CanonicalValue::Int(1))]));
        let (source, target) = (EntityTarget::BatchSlot(0), EntityTarget::BatchSlot(1));
        // 1 + 3 + 1, then 2, then 1 + 1
        let ops = [
            patch(nulls(3)),
            WireOp::Link { source, rel_kind: "IN".into(), target, weight: None, info },
            WireOp::Upsert { type_name: "T".into(), external_id: "b".into(), fields: vec![("v".into(), nulls(1))] },
        ];
        let frame = encode_batch(&ops);
        assert_eq!(decode_batch_within(&frame, usize::MAX, 9).unwrap(), ops);
        assert_eq!(decode_batch_within(&frame, usize::MAX, 8).unwrap_err().code, ErrorCode::ResourceLimit);

        let most = MAX_WIRE_BATCH_VALUES - 2;
        assert_eq!(decode_batch(&encode_batch(&[patch(nulls(most))])).unwrap().len(), 1);
        let refused = decode_batch(&encode_batch(&[patch(nulls(most + 1))])).unwrap_err();
        assert_eq!((refused.code, refused.message.contains("1000000")), (ErrorCode::ResourceLimit, true));
    }

    #[test]
    fn every_operation_survives_the_frame_with_and_without_its_options() {
        let id = |id: &str| EntityTarget::ExternalId(id.into());
        let slot = EntityTarget::BatchSlot;
        let fields = || vec![("title".to_owned(), CanonicalValue::String("t".into()))];
        let info = CanonicalValue::Object(vec![("since".into(), CanonicalValue::Int(3))]);
        let mut ops = vec![
            WireOp::Patch { target: id("a"), fields: fields() },
            WireOp::Unset { target: slot(1), fields: vec!["title".into(), "body".into()] },
            WireOp::Trash { target: id("a") },
            WireOp::Restore { target: slot(u32::MAX) },
            WireOp::Destroy { target: id("") },
            WireOp::Upsert { type_name: "Task".into(), external_id: "a".into(), fields: fields() },
        ];
        for external_id in [None, Some("a".into())] {
            ops.push(WireOp::Create { type_name: "Task".into(), external_id, fields: fields() });
        }
        for weight in [None, Some(0.5f64.to_bits())] {
            for info in [None, Some(info.clone())] {
                let (source, target) = (id("a"), slot(0));
                ops.push(WireOp::Link { source, rel_kind: "IN".into(), target, weight, info });
            }
        }
        for rel_kind in [None, Some("IN".to_owned())] {
            for target in [None, Some(id("b")), Some(slot(2))] {
                ops.push(WireOp::Unlink { source: id("a"), rel_kind: rel_kind.clone(), target });
            }
        }
        // Each alone and all in one frame, where one that reads too much or too little spoils the next.
        for op in &ops {
            let frame = encode_batch(std::slice::from_ref(op));
            assert_eq!(decode_batch(&frame).unwrap(), std::slice::from_ref(op));
        }
        let frame = encode_batch(&ops);
        assert_eq!(decode_batch(&frame).unwrap(), ops);

        // An option is there or not. In these frames its tag is the last byte.
        for op in [
            WireOp::Unlink { source: slot(0), rel_kind: None, target: None },
            WireOp::Link { source: slot(0), rel_kind: "IN".into(), target: slot(1), weight: None, info: None },
        ] {
            let mut frame = encode_batch(&[op]);
            *frame.last_mut().unwrap() = 2;
            assert_eq!(decode_batch(&frame).unwrap_err().code, ErrorCode::InvalidWireFrame);
        }
    }
}
