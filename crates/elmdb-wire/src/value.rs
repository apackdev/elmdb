//! Canonical typed value representation (`CanonicalValue` / zero-copy `ValueRef<'a>`)
//! and exact unified numeric index key encoding (`Int(i64)` ∪ finite `Float(f64)`).

use std::cmp::Ordering;

use crate::error::{ElmdbError, ErrorCode, Result};

/// Fixed length of a unified numeric index key (`[sortable_f64: 8B][biased_delta_be: 2B]`).
pub const NUMERIC_INDEX_KEY_LEN: usize = 10;

/// Maximum nesting depth allowed when decoding values from untrusted wire frames.
pub const MAX_VALUE_DEPTH: usize = 64;

/// Minimum ECMA-262 `Date` millisecond timestamp (`-8,640,000,000,000,000`).
pub const MIN_TIMESTAMP_MS: i64 = -8_640_000_000_000_000;

/// Maximum ECMA-262 `Date` millisecond timestamp (`+8,640,000,000,000,000`).
pub const MAX_TIMESTAMP_MS: i64 = 8_640_000_000_000_000;

/// Discriminant tags for canonical binary value encoding (shared by wire & `PackedRow`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ValueTag {
    Null = 0,
    BoolFalse = 1,
    BoolTrue = 2,
    Int = 3,
    Float = 4,
    Timestamp = 5,
    EntityRef = 6,
    DanglingRef = 7,
    String = 8,
    Bytes = 9,
    Array = 10,
    Object = 11,
}

impl ValueTag {
    pub fn from_u8(b: u8) -> Result<Self> {
        match b {
            0 => Ok(Self::Null),
            1 => Ok(Self::BoolFalse),
            2 => Ok(Self::BoolTrue),
            3 => Ok(Self::Int),
            4 => Ok(Self::Float),
            5 => Ok(Self::Timestamp),
            6 => Ok(Self::EntityRef),
            7 => Ok(Self::DanglingRef),
            8 => Ok(Self::String),
            9 => Ok(Self::Bytes),
            10 => Ok(Self::Array),
            11 => Ok(Self::Object),
            other => {
                Err(ElmdbError::new(ErrorCode::InvalidWireFrame, format!("unknown canonical value tag {other:#04x}")))
            }
        }
    }
}

/// Owned canonical value with strictly sorted, deduplicated `Object` keys and finite-only floats.
#[derive(Debug, Clone)]
pub enum CanonicalValue {
    Null,
    Bool(bool),
    Int(i64),
    /// Always finite (NaN and ±Infinity are rejected at parse boundary); `-0.0` canonicalized to `0.0`.
    Float(f64),
    Timestamp {
        ms: i64,
        ns: u32,
    },
    EntityRef(u64),
    DanglingRef(String),
    String(String),
    Bytes(Vec<u8>),
    Array(Vec<CanonicalValue>),
    /// Keys are strictly sorted ascending and deduplicated (O(log N) lookup, O(N) deep equality).
    Object(Vec<(String, CanonicalValue)>),
}

impl CanonicalValue {
    /// Constructs a canonical finite float (normalizing `-0.0` to `+0.0`).
    pub fn float(v: f64) -> Result<Self> {
        if !v.is_finite() {
            return Err(ElmdbError::new(
                ErrorCode::ValidationFailed,
                "non-finite float (NaN or Infinity) is not permitted",
            ));
        }
        Ok(Self::Float(if v == 0.0 { 0.0 } else { v }))
    }

    /// Constructs a canonical `Object`, sorting keys and rejecting duplicates and `"__proto__"`.
    pub fn object(mut entries: Vec<(String, CanonicalValue)>) -> Result<Self> {
        for (k, _) in &entries {
            if k == "__proto__" {
                return Err(ElmdbError::new(ErrorCode::ValidationFailed, "reserved key '__proto__' is not permitted"));
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for pair in entries.windows(2) {
            if let [a, b] = pair
                && a.0 == b.0
            {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, format!("duplicate object key '{}'", a.0)));
            }
        }
        Ok(Self::Object(entries))
    }

    pub fn object_get(&self, key: &str) -> Option<&CanonicalValue> {
        match self {
            Self::Object(entries) => entries
                .binary_search_by(|(k, _)| k.as_str().cmp(key))
                .ok()
                .and_then(|idx| entries.get(idx))
                .map(|(_, v)| v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            Self::Int(i) => Some(*i as f64),
            _ => None,
        }
    }

    /// Recursively verifies that a Rust-constructed `CanonicalValue` upholds every wire invariant
    /// (finite floats, `ns < 1e9`, strictly sorted unique object keys, nesting depth <= 64).
    pub fn validate_canonical(&self) -> Result<()> {
        self.validate_canonical_inner(0)
    }

    fn validate_canonical_inner(&self, depth: usize) -> Result<()> {
        if depth > MAX_VALUE_DEPTH {
            return Err(ElmdbError::new(ErrorCode::ValidationFailed, "value nesting depth exceeded"));
        }
        match self {
            Self::Float(f) if !f.is_finite() => {
                Err(ElmdbError::new(ErrorCode::ValidationFailed, "non-finite float is not permitted"))
            }
            Self::Timestamp { ms, ns } => {
                if !(MIN_TIMESTAMP_MS..=MAX_TIMESTAMP_MS).contains(ms) {
                    return Err(ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ms outside ECMA Date range"));
                }
                if *ns >= 1_000_000_000 {
                    return Err(ElmdbError::new(ErrorCode::ValidationFailed, "timestamp ns must be < 1e9"));
                }
                Ok(())
            }
            Self::Array(items) => {
                for item in items {
                    item.validate_canonical_inner(depth + 1)?;
                }
                Ok(())
            }
            Self::Object(entries) => {
                for (k, _) in entries {
                    if k == "__proto__" {
                        return Err(ElmdbError::new(
                            ErrorCode::ValidationFailed,
                            "reserved key '__proto__' is not permitted",
                        ));
                    }
                }
                for pair in entries.windows(2) {
                    if let [a, b] = pair
                        && a.0 >= b.0
                    {
                        return Err(ElmdbError::new(
                            ErrorCode::ValidationFailed,
                            "object keys must be strictly sorted and unique",
                        ));
                    }
                }
                for (_, v) in entries {
                    v.validate_canonical_inner(depth + 1)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Returns true if this value contains an internal `EntityRef` or `DanglingRef` anywhere inside.
    pub fn contains_internal_ref(&self) -> bool {
        match self {
            Self::EntityRef(_) | Self::DanglingRef(_) => true,
            Self::Array(items) => items.iter().any(Self::contains_internal_ref),
            Self::Object(entries) => entries.iter().any(|(_, v)| v.contains_internal_ref()),
            _ => false,
        }
    }

    /// Returns true if any nested `Object` key equals `"__proto__"`.
    pub fn contains_proto_key(&self) -> bool {
        match self {
            Self::Array(items) => items.iter().any(Self::contains_proto_key),
            Self::Object(entries) => entries.iter().any(|(k, v)| k == "__proto__" || v.contains_proto_key()),
            _ => false,
        }
    }

    /// Exact structural representation equality (unlike `PartialEq`, distinguishes `Int(5)` from
    /// `Float(5.0)` and compares every nested element/entry strictly by variant and canonical bits).
    pub fn identical_repr(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => {
                if a.is_nan() && b.is_nan() {
                    return true;
                }
                let na = if *a == 0.0 { 0.0 } else { *a };
                let nb = if *b == 0.0 { 0.0 } else { *b };
                na.to_bits() == nb.to_bits()
            }
            (Self::Timestamp { ms: m1, ns: n1 }, Self::Timestamp { ms: m2, ns: n2 }) => m1 == m2 && n1 == n2,
            (Self::EntityRef(a), Self::EntityRef(b)) => a == b,
            (Self::DanglingRef(a), Self::DanglingRef(b)) => a == b,
            (Self::String(a), Self::String(b)) => a == b,
            (Self::Bytes(a), Self::Bytes(b)) => a == b,
            (Self::Array(a), Self::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| x.identical_repr(y))
            }
            (Self::Object(a), Self::Object(b)) => {
                a.len() == b.len()
                    && a.iter().zip(b.iter()).all(|((k1, v1), (k2, v2))| k1 == k2 && v1.identical_repr(v2))
            }
            _ => false,
        }
    }
}

impl PartialEq for CanonicalValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => {
                // Canonicalize `-0.0` to `+0.0`, and compare non-finite floats by canonical NaN/bits
                // so `PartialEq` strictly upholds `Eq` reflexivity even if callers construct raw `Float(NaN)`.
                if a.is_nan() && b.is_nan() {
                    return true;
                }
                let na = if *a == 0.0 { 0.0 } else { *a };
                let nb = if *b == 0.0 { 0.0 } else { *b };
                na.to_bits() == nb.to_bits()
            }
            // Unified numeric equality: Int(5) == Float(5.0), exact past 2^53; non-finite is never equal.
            (Self::Int(i), Self::Float(f)) | (Self::Float(f), Self::Int(i)) => {
                f.is_finite() && compare_int_float(*i, *f) == Ordering::Equal
            }
            (Self::Timestamp { ms: m1, ns: n1 }, Self::Timestamp { ms: m2, ns: n2 }) => m1 == m2 && n1 == n2,
            (Self::EntityRef(a), Self::EntityRef(b)) => a == b,
            (Self::DanglingRef(a), Self::DanglingRef(b)) => a == b,
            (Self::String(a), Self::String(b)) => a == b,
            (Self::Bytes(a), Self::Bytes(b)) => a == b,
            (Self::Array(a), Self::Array(b)) => a == b,
            (Self::Object(a), Self::Object(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for CanonicalValue {}

/// Zero-copy borrowed view directly over canonical binary bytes (a stored value or a slice of a wire frame).
#[derive(Debug, Clone, Copy)]
pub enum ValueRef<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Timestamp {
        ms: i64,
        ns: u32,
    },
    EntityRef(u64),
    DanglingRef(&'a str),
    String(&'a str),
    Bytes(&'a [u8]),
    /// Raw canonical bytes of an encoded array payload (elements decoded on demand).
    ArrayRaw(&'a [u8]),
    /// Raw canonical bytes of an encoded object payload (entries decoded on demand).
    ObjectRaw(&'a [u8]),
}

/// Encodes a finite `f64` into an 8-byte unsigned big-endian total order key (`-0.0` normalized to `+0.0`).
#[inline]
fn sortable_f64_bytes(f: f64) -> [u8; 8] {
    let norm = if f == 0.0 { 0.0f64 } else { f };
    let bits = norm.to_bits();
    // mutant-skip: replace \^ with \| in sortable_f64_bytes
    // The sign bit is clear in this branch, so flipping it and setting it are the same.
    let ordered = if (bits >> 63) != 0 { !bits } else { bits ^ (1u64 << 63) };
    ordered.to_be_bytes()
}

/// Exact total ordering between `i: i64` and finite `f: f64` without 2^53 precision loss.
pub fn compare_int_float(i: i64, f: f64) -> Ordering {
    debug_assert!(f.is_finite());
    // Out-of-i64-range floats settle immediately.
    if f < (i64::MIN as f64) {
        return Ordering::Greater;
    }
    // `2^63` as f64 is exact (`9223372036854775808.0`), strictly greater than `i64::MAX`.
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    if f >= TWO_POW_63 {
        return Ordering::Less;
    }
    let trunc = f.trunc();
    let f_int = trunc as i64;
    match i.cmp(&f_int) {
        Ordering::Less => Ordering::Less,
        Ordering::Greater => Ordering::Greater,
        Ordering::Equal => {
            let frac = f - trunc;
            if frac > 0.0 {
                Ordering::Less
            } else if frac < 0.0 {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
    }
}

/// Compares any two numeric `CanonicalValue`s (`Int` or `Float`) with exact total ordering.
pub fn compare_numeric(a: &CanonicalValue, b: &CanonicalValue) -> Option<Ordering> {
    match (a, b) {
        (CanonicalValue::Int(x), CanonicalValue::Int(y)) => Some(x.cmp(y)),
        (CanonicalValue::Float(x), CanonicalValue::Float(y)) if x.is_finite() && y.is_finite() => {
            let nx = if *x == 0.0 { 0.0 } else { *x };
            let ny = if *y == 0.0 { 0.0 } else { *y };
            nx.partial_cmp(&ny)
        }
        (CanonicalValue::Int(x), CanonicalValue::Float(y)) if y.is_finite() => Some(compare_int_float(*x, *y)),
        (CanonicalValue::Float(x), CanonicalValue::Int(y)) if x.is_finite() => {
            Some(compare_int_float(*y, *x).reverse())
        }
        _ => None,
    }
}

/// Encodes `Int(i64)` or finite `Float(f64)` into a unified 10-byte lexicographically sortable
/// index key where:
/// - `Int` and `Float` share one single numeric domain (`encode(Int(5)) == encode(Float(5.0))`)
/// - Order is strictly preserved for ALL `i64` values (including `|i| > 2^53`) and ALL finite `f64` values!
pub fn encode_numeric_index_key(val: &CanonicalValue) -> Option<[u8; NUMERIC_INDEX_KEY_LEN]> {
    let mut out = [0u8; NUMERIC_INDEX_KEY_LEN];
    match *val {
        CanonicalValue::Float(f) if f.is_finite() => {
            out[0..8].copy_from_slice(&sortable_f64_bytes(f));
            out[8..10].copy_from_slice(&0x8000u16.to_be_bytes());
            Some(out)
        }
        CanonicalValue::Int(i) => {
            let f = i as f64;
            out[0..8].copy_from_slice(&sortable_f64_bytes(f));
            // For |i| <= 2^53, `f as i128 == i as i128` -> delta == 0 -> biased == 0x8000 (exact match with Float!).
            // For |i| > 2^53, `f` is an exact integer in [-2^63, 2^63] and `|i - f| <= 512`, fitting in i16!
            let f_exact = f as i128;
            let delta = (i128::from(i) - f_exact) as i32;
            debug_assert!((-512..=512).contains(&delta));
            // mutant-skip: replace \+ with - in encode_numeric_index_key
            // `as u16` keeps the sum modulo 0x10000, and adding 0x8000 or subtracting it differ by exactly that.
            let biased = (delta + 0x8000) as u16;
            out[8..10].copy_from_slice(&biased.to_be_bytes());
            Some(out)
        }
        _ => None,
    }
}

/// Total-order extension of [`encode_numeric_index_key`] that also maps synthetic non-finite
/// `CanonicalValue::Float` values (`-Infinity < finite Int/Float < +Infinity < NaN`, with all `NaN`
/// bit patterns canonicalized to `+NaN`) to their exact 10-byte total-order key.
pub fn encode_numeric_index_key_total(val: &CanonicalValue) -> Option<[u8; NUMERIC_INDEX_KEY_LEN]> {
    if let Some(key) = encode_numeric_index_key(val) {
        return Some(key);
    }
    match *val {
        CanonicalValue::Float(f) => {
            let cf = if f.is_nan() { f64::from_bits(0x7ff8_0000_0000_0000) } else { f };
            let [b0, b1, b2, b3, b4, b5, b6, b7] = sortable_f64_bytes(cf);
            Some([b0, b1, b2, b3, b4, b5, b6, b7, 0x80, 0x00])
        }
        _ => None,
    }
}

/// Canonical total-order rank (`0..=9`) of a [`CanonicalValue`], matching `Value` index `PART_*` tags:
/// `Null(0) < Bool(1) < Numeric(2) < Timestamp(3) < EntityRef(4) < String(5) < DanglingRef(6) < Bytes(7) < Array(8) < Object(9)`.
#[inline]
pub fn type_rank(v: &CanonicalValue) -> u8 {
    match v {
        CanonicalValue::Null => 0,
        CanonicalValue::Bool(_) => 1,
        CanonicalValue::Int(_) | CanonicalValue::Float(_) => 2,
        CanonicalValue::Timestamp { .. } => 3,
        CanonicalValue::EntityRef(_) => 4,
        CanonicalValue::String(_) => 5,
        CanonicalValue::DanglingRef(_) => 6,
        CanonicalValue::Bytes(_) => 7,
        CanonicalValue::Array(_) => 8,
        CanonicalValue::Object(_) => 9,
    }
}

/// Partial domain-matched scalar ordering (`Int` ∪ finite `Float`, `Bool`, `Timestamp`, `EntityRef`,
/// `String`, `DanglingRef`). Returns `None` across distinct types or structured/null/non-finite values.
pub fn compare_values(a: &CanonicalValue, b: &CanonicalValue) -> Option<Ordering> {
    if let Some(ord) = compare_numeric(a, b) {
        return Some(ord);
    }
    match (a, b) {
        (CanonicalValue::Bool(x), CanonicalValue::Bool(y)) => Some(x.cmp(y)),
        (CanonicalValue::Timestamp { ms: m1, ns: n1 }, CanonicalValue::Timestamp { ms: m2, ns: n2 }) => {
            Some(m1.cmp(m2).then_with(|| n1.cmp(n2)))
        }
        (CanonicalValue::EntityRef(x), CanonicalValue::EntityRef(y)) => Some(x.cmp(y)),
        (CanonicalValue::String(x), CanonicalValue::String(y)) => Some(x.cmp(y)),
        (CanonicalValue::DanglingRef(x), CanonicalValue::DanglingRef(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// Canonical total ordering over all [`CanonicalValue`]s, strictly antisymmetric, transitive, and
/// consistent with `PartialEq` / `Eq` (including `Int(5) == Float(5.0)` and canonicalized `NaN`).
pub fn compare_values_total(a: &CanonicalValue, b: &CanonicalValue) -> Ordering {
    if let Some(ord) = compare_values(a, b) {
        return ord;
    }
    type_rank(a).cmp(&type_rank(b)).then_with(|| match (a, b) {
        (CanonicalValue::Float(x), CanonicalValue::Float(y)) => {
            let cx = if x.is_nan() { f64::from_bits(0x7ff8_0000_0000_0000) } else { *x };
            let cy = if y.is_nan() { f64::from_bits(0x7ff8_0000_0000_0000) } else { *y };
            cx.total_cmp(&cy)
        }
        (CanonicalValue::Int(_), CanonicalValue::Float(y)) => {
            if !y.is_nan() && y.is_sign_negative() {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (CanonicalValue::Float(x), CanonicalValue::Int(_)) => {
            if !x.is_nan() && x.is_sign_negative() {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (CanonicalValue::Bytes(x), CanonicalValue::Bytes(y)) => x.cmp(y),
        (CanonicalValue::Array(xs), CanonicalValue::Array(ys)) => {
            for (x, y) in xs.iter().zip(ys.iter()) {
                let ord = compare_values_total(x, y);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            xs.len().cmp(&ys.len())
        }
        (CanonicalValue::Object(xs), CanonicalValue::Object(ys)) => {
            for ((kx, vx), (ky, vy)) in xs.iter().zip(ys.iter()) {
                let ord = kx.cmp(ky).then_with(|| compare_values_total(vx, vy));
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            xs.len().cmp(&ys.len())
        }
        _ => Ordering::Equal,
    })
}

/// Exact inverse of [`encode_numeric_index_key`], returning `(base_f64, int_delta)` where the
/// exact mathematical value is `base_f64 + int_delta` (`int_delta` is in `-512..=512` and is `0`
/// for all finite floats and all integers with `|i| <= 2^53`).
pub fn decode_numeric_index_key(bytes: &[u8; NUMERIC_INDEX_KEY_LEN]) -> (f64, i32) {
    let [b0, b1, b2, b3, b4, b5, b6, b7, b8, b9] = *bytes;
    let ordered = u64::from_be_bytes([b0, b1, b2, b3, b4, b5, b6, b7]);
    let bits = if (ordered >> 63) != 0 { ordered ^ (1u64 << 63) } else { !ordered };
    let f = f64::from_bits(bits);
    let norm_f = if f == 0.0 { 0.0 } else { f };
    let biased = u16::from_be_bytes([b8, b9]);
    let delta = (biased as i32) - 0x8000;
    (norm_f, delta)
}

/// Decodes a 10-byte numeric index key into an exact `i64` when the field is typed `Integer`/`Int64`.
pub fn decode_numeric_index_key_as_int(bytes: &[u8; NUMERIC_INDEX_KEY_LEN]) -> Option<i64> {
    let (f, delta) = decode_numeric_index_key(bytes);
    if !f.is_finite() || f.fract() != 0.0 {
        return None;
    }
    let val = (f as i128).checked_add(i128::from(delta))?;
    i64::try_from(val).ok()
}

/// Computes the exact byte length of [`encode_value`] if `<= max_bytes`, returning `None`
/// immediately without allocating if `val` would exceed `max_bytes`.
pub fn encoded_value_len_capped(val: &CanonicalValue, max_bytes: usize) -> Option<usize> {
    fn len_inner(val: &CanonicalValue, budget: usize) -> Option<usize> {
        let needed = match val {
            CanonicalValue::Null | CanonicalValue::Bool(_) => 1usize,
            CanonicalValue::Int(_) | CanonicalValue::Float(_) | CanonicalValue::EntityRef(_) => 9usize,
            CanonicalValue::Timestamp { .. } => 13usize,
            CanonicalValue::DanglingRef(s) | CanonicalValue::String(s) => 5usize.checked_add(s.len())?,
            CanonicalValue::Bytes(b) => 5usize.checked_add(b.len())?,
            CanonicalValue::Array(items) => {
                // tag(1) + payload_len(4) + count(4) = 9
                if 9 > budget {
                    return None;
                }
                let mut total = 9usize;
                for item in items {
                    let rem = budget.checked_sub(total)?;
                    let item_len = len_inner(item, rem)?;
                    total = total.checked_add(item_len)?;
                }
                return Some(total);
            }
            CanonicalValue::Object(entries) => {
                // tag(1) + payload_len(4) + count(4) = 9
                if 9 > budget {
                    return None;
                }
                let mut total = 9usize;
                for (k, v) in entries {
                    let k_overhead = 4usize.checked_add(k.len())?;
                    total = total.checked_add(k_overhead)?;
                    let rem = budget.checked_sub(total)?;
                    let v_len = len_inner(v, rem)?;
                    total = total.checked_add(v_len)?;
                }
                return Some(total);
            }
        };
        if needed <= budget { Some(needed) } else { None }
    }
    len_inner(val, max_bytes)
}

/// Encodes `val` into a freshly allocated `Vec<u8>` ONLY if its exact encoded byte length is
/// `<= max_bytes`, returning `None` with zero allocation otherwise.
pub fn encode_value_if_at_most(val: &CanonicalValue, max_bytes: usize) -> Option<Vec<u8>> {
    let len = encoded_value_len_capped(val, max_bytes)?;
    let mut out = Vec::with_capacity(len);
    encode_value(val, &mut out);
    debug_assert_eq!(out.len(), len);
    Some(out)
}

/// Skips one canonical value in `buf` in O(1) without allocating, returning bytes consumed.
pub fn skip_value(buf: &[u8]) -> Result<usize> {
    decode_value_ref(buf).map(|(_, consumed)| consumed)
}

/// Appends the canonical binary encoding of `val` onto `out`.
pub fn encode_value(val: &CanonicalValue, out: &mut Vec<u8>) {
    match val {
        CanonicalValue::Null => out.push(ValueTag::Null as u8),
        CanonicalValue::Bool(false) => out.push(ValueTag::BoolFalse as u8),
        CanonicalValue::Bool(true) => out.push(ValueTag::BoolTrue as u8),
        CanonicalValue::Int(i) => {
            out.push(ValueTag::Int as u8);
            out.extend_from_slice(&i.to_le_bytes());
        }
        CanonicalValue::Float(f) => {
            let norm = if *f == 0.0 { 0.0 } else { *f };
            out.push(ValueTag::Float as u8);
            out.extend_from_slice(&norm.to_bits().to_le_bytes());
        }
        CanonicalValue::Timestamp { ms, ns } => {
            out.push(ValueTag::Timestamp as u8);
            out.extend_from_slice(&ms.to_le_bytes());
            out.extend_from_slice(&ns.to_le_bytes());
        }
        CanonicalValue::EntityRef(key) => {
            out.push(ValueTag::EntityRef as u8);
            out.extend_from_slice(&key.to_le_bytes());
        }
        CanonicalValue::DanglingRef(s) => {
            out.push(ValueTag::DanglingRef as u8);
            write_u32(s.len(), out);
            out.extend_from_slice(s.as_bytes());
        }
        CanonicalValue::String(s) => {
            out.push(ValueTag::String as u8);
            write_u32(s.len(), out);
            out.extend_from_slice(s.as_bytes());
        }
        CanonicalValue::Bytes(b) => {
            out.push(ValueTag::Bytes as u8);
            write_u32(b.len(), out);
            out.extend_from_slice(b);
        }
        CanonicalValue::Array(items) => {
            out.push(ValueTag::Array as u8);
            let len_pos = out.len();
            out.extend_from_slice(&0u32.to_le_bytes()); // total payload byte length (enables O(1) skip)
            write_u32(items.len(), out);
            let payload_start = out.len();
            for item in items {
                encode_value(item, out);
            }
            let payload_len = u32::try_from(out.len() - payload_start + 4).expect("wire array payload fits u32");
            patch_u32_le(out, len_pos, payload_len);
        }
        CanonicalValue::Object(entries) => {
            out.push(ValueTag::Object as u8);
            let len_pos = out.len();
            out.extend_from_slice(&0u32.to_le_bytes()); // total payload byte length (enables O(1) skip)
            write_u32(entries.len(), out);
            let payload_start = out.len();
            for (k, v) in entries {
                write_u32(k.len(), out);
                out.extend_from_slice(k.as_bytes());
                encode_value(v, out);
            }
            let payload_len = u32::try_from(out.len() - payload_start + 4).expect("wire object payload fits u32");
            patch_u32_le(out, len_pos, payload_len);
        }
    }
}

fn patch_u32_le(out: &mut [u8], pos: usize, val: u32) {
    if let Some(dst) = out.get_mut(pos..pos + 4) {
        dst.copy_from_slice(&val.to_le_bytes());
    }
}

fn write_u32(len: usize, out: &mut Vec<u8>) {
    let n = u32::try_from(len).expect("wire item length fits u32");
    out.extend_from_slice(&n.to_le_bytes());
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidWireFrame, "wire offset overflow"))?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| ElmdbError::new(ErrorCode::InvalidWireFrame, "unexpected EOF in canonical value"))?;
        self.pos = end;
        Ok(slice)
    }

    fn take_array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let slice = self.take(N)?;
        slice.try_into().map_err(|_| ElmdbError::new(ErrorCode::InvalidWireFrame, "unexpected EOF in canonical value"))
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.take_array::<1>()?[0])
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take_array::<4>()?))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take_array::<8>()?))
    }

    fn read_i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take_array::<8>()?))
    }

    fn read_str(&mut self) -> Result<&'a str> {
        let len = self.read_u32()? as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes)
            .map_err(|_| ElmdbError::new(ErrorCode::InvalidWireFrame, "invalid UTF-8 in canonical value"))
    }
}

/// Decodes one `CanonicalValue` from `buf`, returning `(value, bytes_consumed)`.
pub fn decode_value(buf: &[u8]) -> Result<(CanonicalValue, usize)> {
    decode_value_budgeted(buf, &mut crate::ScanBudget::unbounded())
}

fn owned_str(r: &mut Reader<'_>, budget: &mut crate::ScanBudget<'_>) -> Result<String> {
    let s = r.read_str()?;
    budget.charge(s.len())?;
    Ok(s.to_owned())
}

/// Charges owned payloads and nested collection storage before allocating them.
/// The caller accounts for the outermost value slot.
pub fn decode_value_budgeted(buf: &[u8], budget: &mut crate::ScanBudget<'_>) -> Result<(CanonicalValue, usize)> {
    let mut r = Reader::new(buf);
    let val = decode_inner(&mut r, 0, budget)?;
    Ok((val, r.pos))
}

fn decode_inner(r: &mut Reader<'_>, depth: usize, budget: &mut crate::ScanBudget<'_>) -> Result<CanonicalValue> {
    if depth > MAX_VALUE_DEPTH {
        return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "value nesting depth exceeded"));
    }
    budget.count_value()?;
    match ValueTag::from_u8(r.read_u8()?)? {
        ValueTag::Null => Ok(CanonicalValue::Null),
        ValueTag::BoolFalse => Ok(CanonicalValue::Bool(false)),
        ValueTag::BoolTrue => Ok(CanonicalValue::Bool(true)),
        ValueTag::Int => Ok(CanonicalValue::Int(r.read_i64()?)),
        ValueTag::Float => {
            let bits = r.read_u64()?;
            let f = f64::from_bits(bits);
            if !f.is_finite() || bits == (-0.0_f64).to_bits() {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "non-canonical or non-finite float"));
            }
            Ok(CanonicalValue::Float(f))
        }
        ValueTag::Timestamp => {
            let ms = r.read_i64()?;
            let ns = r.read_u32()?;
            if !(MIN_TIMESTAMP_MS..=MAX_TIMESTAMP_MS).contains(&ms) {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "timestamp ms outside ECMA Date range"));
            }
            if ns >= 1_000_000_000 {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "timestamp ns >= 1e9"));
            }
            Ok(CanonicalValue::Timestamp { ms, ns })
        }
        ValueTag::EntityRef => Ok(CanonicalValue::EntityRef(r.read_u64()?)),
        ValueTag::DanglingRef => Ok(CanonicalValue::DanglingRef(owned_str(r, budget)?)),
        ValueTag::String => Ok(CanonicalValue::String(owned_str(r, budget)?)),
        ValueTag::Bytes => {
            let len = r.read_u32()? as usize;
            let bytes = r.take(len)?;
            budget.charge(len)?;
            Ok(CanonicalValue::Bytes(bytes.to_vec()))
        }
        ValueTag::Array => {
            let byte_len = r.read_u32()? as usize;
            let payload = r.take(byte_len)?;
            let mut sub = Reader::new(payload);
            let count = sub.read_u32()? as usize;
            if count > byte_len {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "corrupt array count"));
            }
            let mut items = Vec::with_capacity(budget.collection_capacity::<CanonicalValue>(count)?);
            for _ in 0..count {
                items.push(decode_inner(&mut sub, depth + 1, budget)?);
            }
            if sub.pos != payload.len() {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "trailing bytes in array"));
            }
            Ok(CanonicalValue::Array(items))
        }
        ValueTag::Object => {
            let byte_len = r.read_u32()? as usize;
            let payload = r.take(byte_len)?;
            let mut sub = Reader::new(payload);
            let count = sub.read_u32()? as usize;
            if count > byte_len / 5 + 1 {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "corrupt object count"));
            }
            let mut entries: Vec<(String, CanonicalValue)> =
                Vec::with_capacity(budget.collection_capacity::<(String, CanonicalValue)>(count)?);
            for _ in 0..count {
                let k = owned_str(&mut sub, budget)?;
                if k == "__proto__" {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidWireFrame,
                        "reserved key '__proto__' is not permitted",
                    ));
                }
                if let Some((prev, _)) = entries.last()
                    && prev.as_str() >= k.as_str()
                {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidWireFrame,
                        "object keys not strictly sorted and unique",
                    ));
                }
                let v = decode_inner(&mut sub, depth + 1, budget)?;
                entries.push((k, v));
            }
            if sub.pos != payload.len() {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "trailing bytes in object"));
            }
            Ok(CanonicalValue::Object(entries))
        }
    }
}

/// Zero-copy decode of a single canonical value from `buf` (zero heap allocations!).
pub fn decode_value_ref(buf: &[u8]) -> Result<(ValueRef<'_>, usize)> {
    let mut r = Reader::new(buf);
    let val = match ValueTag::from_u8(r.read_u8()?)? {
        ValueTag::Null => ValueRef::Null,
        ValueTag::BoolFalse => ValueRef::Bool(false),
        ValueTag::BoolTrue => ValueRef::Bool(true),
        ValueTag::Int => ValueRef::Int(r.read_i64()?),
        ValueTag::Float => {
            let bits = r.read_u64()?;
            let f = f64::from_bits(bits);
            if !f.is_finite() || bits == (-0.0_f64).to_bits() {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "non-canonical or non-finite float"));
            }
            ValueRef::Float(f)
        }
        ValueTag::Timestamp => {
            let ms = r.read_i64()?;
            let ns = r.read_u32()?;
            if !(MIN_TIMESTAMP_MS..=MAX_TIMESTAMP_MS).contains(&ms) {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "timestamp ms outside ECMA Date range"));
            }
            if ns >= 1_000_000_000 {
                return Err(ElmdbError::new(ErrorCode::InvalidWireFrame, "timestamp ns >= 1e9"));
            }
            ValueRef::Timestamp { ms, ns }
        }
        ValueTag::EntityRef => ValueRef::EntityRef(r.read_u64()?),
        ValueTag::DanglingRef => ValueRef::DanglingRef(r.read_str()?),
        ValueTag::String => ValueRef::String(r.read_str()?),
        ValueTag::Bytes => {
            let len = r.read_u32()? as usize;
            ValueRef::Bytes(r.take(len)?)
        }
        ValueTag::Array => {
            let byte_len = r.read_u32()? as usize;
            ValueRef::ArrayRaw(r.take(byte_len)?)
        }
        ValueTag::Object => {
            let byte_len = r.read_u32()? as usize;
            ValueRef::ObjectRaw(r.take(byte_len)?)
        }
    };
    Ok((val, r.pos))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn unified_numeric_key_exact_corner_cases() {
        // Int(5) == Float(5.0), -0.0 == +0.0 == Int(0)
        assert_eq!(
            encode_numeric_index_key(&CanonicalValue::Int(5)),
            encode_numeric_index_key(&CanonicalValue::Float(5.0))
        );
        assert_eq!(
            encode_numeric_index_key(&CanonicalValue::Int(0)),
            encode_numeric_index_key(&CanonicalValue::Float(-0.0))
        );

        // Values past 2^53 preserve exact ordering even when `i as f64` collides!
        let p53 = 1i64 << 53;
        let samples = [
            CanonicalValue::Float(f64::MIN),
            CanonicalValue::Int(i64::MIN),
            CanonicalValue::Int(i64::MIN + 1),
            CanonicalValue::Int(-p53 - 2),
            CanonicalValue::Int(-p53 - 1),
            CanonicalValue::Int(-p53),
            CanonicalValue::Float(-0.5),
            CanonicalValue::Int(0),
            CanonicalValue::Float(0.5),
            CanonicalValue::Int(p53),
            CanonicalValue::Int(p53 + 1),
            CanonicalValue::Int(p53 + 2),
            CanonicalValue::Int(i64::MAX - 2),
            CanonicalValue::Int(i64::MAX - 1),
            CanonicalValue::Int(i64::MAX),
            CanonicalValue::Float(9_223_372_036_854_775_808.0), // 2^63 exact
            CanonicalValue::Float(f64::MAX),
        ];
        for pair in samples.windows(2) {
            let k0 = encode_numeric_index_key(&pair[0]).unwrap();
            let k1 = encode_numeric_index_key(&pair[1]).unwrap();
            assert!(k0 < k1, "expected {:?} < {:?}", pair[0], pair[1]);
            assert_eq!(compare_numeric(&pair[0], &pair[1]), Some(Ordering::Less));
        }
    }

    proptest! {
        #[test]
        fn unified_numeric_key_matches_exact_compare_for_all_ints_and_floats(
            a_is_int in any::<bool>(),
            a_i in any::<i64>(),
            a_f in any::<f64>().prop_filter("finite", |f| f.is_finite()),
            b_is_int in any::<bool>(),
            b_i in any::<i64>(),
            b_f in any::<f64>().prop_filter("finite", |f| f.is_finite()),
        ) {
            let a = if a_is_int { CanonicalValue::Int(a_i) } else { CanonicalValue::float(a_f).unwrap() };
            let b = if b_is_int { CanonicalValue::Int(b_i) } else { CanonicalValue::float(b_f).unwrap() };
            let ka = encode_numeric_index_key(&a).unwrap();
            let kb = encode_numeric_index_key(&b).unwrap();
            prop_assert_eq!(ka.cmp(&kb), compare_numeric(&a, &b).unwrap());
            prop_assert_eq!(ka == kb, a == b);
        }
    }

    #[test]
    fn canonical_value_roundtrips_owned_and_zero_copy() {
        let obj = CanonicalValue::object(vec![
            ("z".into(), CanonicalValue::Int(i64::MAX)),
            ("a".into(), CanonicalValue::String("hello".into())),
            ("ref".into(), CanonicalValue::EntityRef(99)),
            ("dangling".into(), CanonicalValue::DanglingRef("Task-old".into())),
            ("ts".into(), CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 123_456 }),
            ("arr".into(), CanonicalValue::Array(vec![CanonicalValue::Bool(true), CanonicalValue::Null])),
        ])
        .unwrap();

        let mut buf = Vec::new();
        encode_value(&obj, &mut buf);
        let (decoded, consumed) = decode_value(&buf).unwrap();
        assert_eq!(consumed, buf.len());
        assert_eq!(decoded, obj);

        let (vref, ref_consumed) = decode_value_ref(&buf).unwrap();
        assert_eq!(ref_consumed, buf.len());
        assert!(matches!(vref, ValueRef::ObjectRaw(_)));
    }

    #[test]
    fn numeric_comparison_and_index_key_boundaries() {
        // Negative fractional parts test both `frac < 0.0` and `frac == 0.0` branches in `compare_int_float`.
        assert_eq!(compare_int_float(-1, -1.5), Ordering::Greater);
        assert_eq!(compare_int_float(-1, -1.0), Ordering::Equal);
        assert_eq!(compare_int_float(-1, -0.5), Ordering::Less);
        assert_eq!(compare_int_float(1, 1.5), Ordering::Less);
        assert_eq!(compare_int_float(1, 1.0), Ordering::Equal);

        // Non-finite floats must return `None` in `compare_numeric` and `encode_numeric_index_key`.
        let nan = CanonicalValue::Float(f64::NAN);
        let inf = CanonicalValue::Float(f64::INFINITY);
        let one_f = CanonicalValue::Float(1.0);
        let one_i = CanonicalValue::Int(1);
        assert_eq!(compare_numeric(&nan, &one_f), None);
        assert_eq!(compare_numeric(&one_f, &nan), None);
        assert_eq!(compare_numeric(&inf, &one_f), None);
        assert_eq!(compare_numeric(&one_i, &inf), None);
        assert_eq!(compare_numeric(&inf, &one_i), None);
        assert_eq!(encode_numeric_index_key(&nan), None);
        assert_eq!(encode_numeric_index_key(&inf), None);

        // High-precision integers (> 2^53) verify `delta + 0x8000` bias encoding strictly preserves order.
        let base = 1i64 << 53;
        let k_eq = encode_numeric_index_key(&CanonicalValue::Int(base)).unwrap();
        let k_plus1 = encode_numeric_index_key(&CanonicalValue::Int(base + 1)).unwrap();
        let k_plus2 = encode_numeric_index_key(&CanonicalValue::Int(base + 2)).unwrap();
        assert_eq!(k_eq[8..10], 0x8000u16.to_be_bytes());
        assert_eq!(k_plus1[8..10], 0x8001u16.to_be_bytes());
        assert!(k_eq < k_plus1 && k_plus1 < k_plus2);

        // Exact inverse decoding for Int (including extremes & > 2^53) and Float.
        for i in [i64::MIN, i64::MIN + 1, -(1i64 << 53) - 7, -1, 0, 1, 42, (1i64 << 53) + 1, i64::MAX - 1, i64::MAX] {
            let k = encode_numeric_index_key(&CanonicalValue::Int(i)).unwrap();
            assert_eq!(decode_numeric_index_key_as_int(&k), Some(i));
        }
        for f in [-1e100, -1.5, -0.0, 0.0, f64::MIN_POSITIVE, 1.5, 1e100] {
            let k = encode_numeric_index_key(&CanonicalValue::Float(f)).unwrap();
            let (df, delta) = decode_numeric_index_key(&k);
            assert_eq!(delta, 0);
            let expected = if f == 0.0 { 0.0 } else { f };
            assert_eq!(df.to_bits(), expected.to_bits());
        }
        let k_frac = encode_numeric_index_key(&CanonicalValue::Float(1.5)).unwrap();
        assert_eq!(decode_numeric_index_key_as_int(&k_frac), None);
    }

    #[test]
    fn identical_repr_distinguishes_int_and_float_and_matches_canonical_values() {
        assert_eq!(CanonicalValue::Int(5), CanonicalValue::Float(5.0));
        assert!(!CanonicalValue::Int(5).identical_repr(&CanonicalValue::Float(5.0)));
        assert!(!CanonicalValue::Float(5.0).identical_repr(&CanonicalValue::Int(5)));
        assert!(CanonicalValue::Int(5).identical_repr(&CanonicalValue::Int(5)));
        assert!(!CanonicalValue::Int(5).identical_repr(&CanonicalValue::Int(6)));
        assert!(CanonicalValue::Float(-0.0).identical_repr(&CanonicalValue::Float(0.0)));
        assert!(CanonicalValue::Float(f64::NAN).identical_repr(&CanonicalValue::Float(f64::NAN)));
        assert!(!CanonicalValue::Float(f64::NAN).identical_repr(&CanonicalValue::Float(1.0)));
        assert!(!CanonicalValue::Float(1.0).identical_repr(&CanonicalValue::Float(f64::NAN)));
        assert!(!CanonicalValue::Float(1.5).identical_repr(&CanonicalValue::Float(2.5)));
        assert!(CanonicalValue::Null.identical_repr(&CanonicalValue::Null));
        assert!(CanonicalValue::Bool(true).identical_repr(&CanonicalValue::Bool(true)));
        assert!(!CanonicalValue::Bool(true).identical_repr(&CanonicalValue::Bool(false)));
        assert!(
            CanonicalValue::Timestamp { ms: 10, ns: 5 }.identical_repr(&CanonicalValue::Timestamp { ms: 10, ns: 5 })
        );
        assert!(
            !CanonicalValue::Timestamp { ms: 10, ns: 5 }.identical_repr(&CanonicalValue::Timestamp { ms: 10, ns: 6 })
        );
        assert!(
            !CanonicalValue::Timestamp { ms: 10, ns: 5 }.identical_repr(&CanonicalValue::Timestamp { ms: 11, ns: 5 })
        );
        assert!(CanonicalValue::EntityRef(7).identical_repr(&CanonicalValue::EntityRef(7)));
        assert!(!CanonicalValue::EntityRef(7).identical_repr(&CanonicalValue::EntityRef(8)));
        assert!(CanonicalValue::DanglingRef("x".into()).identical_repr(&CanonicalValue::DanglingRef("x".into())));
        assert!(!CanonicalValue::DanglingRef("x".into()).identical_repr(&CanonicalValue::DanglingRef("y".into())));
        assert!(CanonicalValue::String("a".into()).identical_repr(&CanonicalValue::String("a".into())));
        assert!(!CanonicalValue::String("a".into()).identical_repr(&CanonicalValue::String("b".into())));
        assert!(CanonicalValue::Bytes(vec![1, 2]).identical_repr(&CanonicalValue::Bytes(vec![1, 2])));
        assert!(!CanonicalValue::Bytes(vec![1, 2]).identical_repr(&CanonicalValue::Bytes(vec![1, 3])));

        let arr_i = CanonicalValue::Array(vec![CanonicalValue::Int(1)]);
        let arr_f = CanonicalValue::Array(vec![CanonicalValue::Float(1.0)]);
        let arr_2 = CanonicalValue::Array(vec![CanonicalValue::Int(1), CanonicalValue::Int(2)]);
        assert_eq!(arr_i, arr_f);
        assert!(!arr_i.identical_repr(&arr_f));
        assert!(!arr_i.identical_repr(&arr_2));
        assert!(arr_i.identical_repr(&arr_i));

        let obj_i = CanonicalValue::object(vec![("n".into(), CanonicalValue::Int(2))]).unwrap();
        let obj_f = CanonicalValue::object(vec![("n".into(), CanonicalValue::Float(2.0))]).unwrap();
        let obj_k = CanonicalValue::object(vec![("m".into(), CanonicalValue::Int(2))]).unwrap();
        let obj_2 =
            CanonicalValue::object(vec![("n".into(), CanonicalValue::Int(2)), ("z".into(), CanonicalValue::Int(3))])
                .unwrap();
        assert_eq!(obj_i, obj_f);
        assert!(!obj_i.identical_repr(&obj_f));
        assert!(!obj_i.identical_repr(&obj_k));
        assert!(!obj_i.identical_repr(&obj_2));
        assert!(obj_i.identical_repr(&obj_i));
        assert_eq!(obj_i.object_get("n"), Some(&CanonicalValue::Int(2)));
        assert_eq!(obj_i.object_get("missing"), None);
        let bad_nan_obj = CanonicalValue::Object(vec![("a".into(), CanonicalValue::Float(f64::NAN))]);
        assert!(bad_nan_obj.validate_canonical().is_err());
        let bad_unsorted =
            CanonicalValue::Object(vec![("b".into(), CanonicalValue::Int(1)), ("a".into(), CanonicalValue::Int(2))]);
        assert!(bad_unsorted.validate_canonical().is_err());
    }

    #[test]
    fn golden_bytes_canonical_value() {
        let cases: &[(&str, CanonicalValue, &[u8])] = &[
            ("null", CanonicalValue::Null, &[0x00]),
            ("false", CanonicalValue::Bool(false), &[0x01]),
            ("true", CanonicalValue::Bool(true), &[0x02]),
            ("int_42", CanonicalValue::Int(42), &[0x03, 42, 0, 0, 0, 0, 0, 0, 0]),
            ("float_neg_zero_norm", CanonicalValue::Float(-0.0), &[0x04, 0, 0, 0, 0, 0, 0, 0, 0]),
            ("float_1_5", CanonicalValue::Float(1.5), &[0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xF8, 0x3F]),
            (
                "timestamp",
                CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 123_456 },
                &[0x05, 0x00, 0x68, 0xE5, 0xCF, 0x8B, 0x01, 0x00, 0x00, 0x40, 0xE2, 0x01, 0x00],
            ),
            ("entity_ref", CanonicalValue::EntityRef(9), &[0x06, 9, 0, 0, 0, 0, 0, 0, 0]),
            ("dangling_ref", CanonicalValue::DanglingRef("d1".into()), &[0x07, 2, 0, 0, 0, b'd', b'1']),
            ("string", CanonicalValue::String("hi".into()), &[0x08, 2, 0, 0, 0, b'h', b'i']),
            ("bytes", CanonicalValue::Bytes(vec![0xDE, 0xAD]), &[0x09, 2, 0, 0, 0, 0xDE, 0xAD]),
            (
                "array",
                CanonicalValue::Array(vec![CanonicalValue::Bool(true), CanonicalValue::Null]),
                &[0x0A, 6, 0, 0, 0, 2, 0, 0, 0, 0x02, 0x00],
            ),
            (
                "object",
                CanonicalValue::object(vec![("a".into(), CanonicalValue::Bool(false))]).unwrap(),
                &[0x0B, 10, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, b'a', 0x01],
            ),
        ];
        for (name, val, expected) in cases {
            let mut buf = Vec::new();
            encode_value(val, &mut buf);
            assert_eq!(buf.as_slice(), *expected, "golden encode mismatch for {name}");
            let (decoded, consumed) = decode_value(expected).expect(name);
            assert_eq!(consumed, expected.len(), "consumed mismatch for {name}");
            assert!(decoded.identical_repr(val), "golden decode mismatch for {name}");
            assert_eq!(encoded_value_len_capped(val, expected.len()), Some(expected.len()), "{name} exact cap");
            assert_eq!(
                encode_value_if_at_most(val, expected.len()).as_deref(),
                Some(*expected),
                "{name} encode_if_at_most exact"
            );
            assert_eq!(encoded_value_len_capped(val, expected.len() - 1), None, "{name} cap - 1");
            assert_eq!(encode_value_if_at_most(val, expected.len() - 1), None, "{name} encode_if_at_most cap - 1");
            assert_eq!(skip_value(expected).expect(name), expected.len(), "{name} skip_value");
        }
        // Oversized string/bytes/array/object reject immediately at tight caps.
        let huge = CanonicalValue::String("x".repeat(4 * 1024 * 1024));
        assert_eq!(encode_value_if_at_most(&huge, 900), None);
        let nested = CanonicalValue::object(vec![
            ("a".into(), CanonicalValue::Array(vec![CanonicalValue::Int(1), CanonicalValue::Int(2)])),
            ("b".into(), CanonicalValue::String("hello".into())),
        ])
        .unwrap();
        let mut nested_raw = Vec::new();
        encode_value(&nested, &mut nested_raw);
        assert_eq!(encode_value_if_at_most(&nested, nested_raw.len()).as_deref(), Some(nested_raw.as_slice()));
        assert_eq!(encode_value_if_at_most(&nested, nested_raw.len() - 1), None);
        assert_eq!(encode_value_if_at_most(&nested, 8), None);
        assert_eq!(skip_value(&nested_raw).unwrap(), nested_raw.len());
        // Empty Array and Object exact header boundary (9 B header: cap=9 succeeds, cap=8 & cap=0 reject).
        for empty in [CanonicalValue::Array(vec![]), CanonicalValue::Object(vec![])] {
            assert_eq!(encoded_value_len_capped(&empty, 9), Some(9));
            assert_eq!(encoded_value_len_capped(&empty, 8), None);
            assert_eq!(encoded_value_len_capped(&empty, 0), None);
        }
    }

    #[test]
    fn compare_values_total_and_numeric_total_key_laws() {
        let pos_nan = CanonicalValue::Float(f64::from_bits(0x7ff8_0000_0000_0001));
        let neg_nan = CanonicalValue::Float(f64::from_bits(0xfff8_0000_0000_0002));
        assert_eq!(pos_nan, neg_nan);
        assert_eq!(compare_values_total(&pos_nan, &neg_nan), Ordering::Equal);
        assert_eq!(encode_numeric_index_key_total(&pos_nan), encode_numeric_index_key_total(&neg_nan));
        assert_eq!(encode_numeric_index_key_total(&CanonicalValue::Null), None);

        let ordered = vec![
            CanonicalValue::Null,
            CanonicalValue::Bool(false),
            CanonicalValue::Bool(true),
            CanonicalValue::Float(f64::NEG_INFINITY),
            CanonicalValue::Int(i64::MIN),
            CanonicalValue::Float(-0.0),
            CanonicalValue::Int(0),
            CanonicalValue::Int(5),
            CanonicalValue::Float(5.0),
            CanonicalValue::Int(i64::MAX),
            CanonicalValue::Float(f64::INFINITY),
            neg_nan,
            pos_nan,
            CanonicalValue::Timestamp { ms: -10, ns: 0 },
            CanonicalValue::Timestamp { ms: -10, ns: 5 },
            CanonicalValue::Timestamp { ms: 0, ns: 0 },
            CanonicalValue::EntityRef(1),
            CanonicalValue::EntityRef(2),
            CanonicalValue::String("a".into()),
            CanonicalValue::String("b".into()),
            CanonicalValue::DanglingRef("a".into()),
            CanonicalValue::DanglingRef("b".into()),
            CanonicalValue::Bytes(vec![0]),
            CanonicalValue::Bytes(vec![1]),
            CanonicalValue::Array(vec![]),
            CanonicalValue::Array(vec![CanonicalValue::Null]),
            CanonicalValue::Array(vec![CanonicalValue::Int(1), CanonicalValue::Int(9)]),
            CanonicalValue::Array(vec![CanonicalValue::Int(2)]),
            CanonicalValue::Object(vec![]),
            CanonicalValue::object(vec![("a".into(), CanonicalValue::Int(1))]).unwrap(),
            CanonicalValue::object(vec![("a".into(), CanonicalValue::Float(1.0)), ("b".into(), CanonicalValue::Null)])
                .unwrap(),
            CanonicalValue::object(vec![("b".into(), CanonicalValue::Int(0))]).unwrap(),
        ];

        for (i, a) in ordered.iter().enumerate() {
            assert_eq!(compare_values_total(a, a), Ordering::Equal);
            for (j, b) in ordered.iter().enumerate() {
                let ord = compare_values_total(a, b);
                assert_eq!(ord == Ordering::Equal, a == b, "Eq/Ord agreement failed at ({i}, {j}): {a:?} vs {b:?}");
                if i < j && a != b {
                    assert_eq!(ord, Ordering::Less, "expected Less at ({i}, {j}): {a:?} vs {b:?}");
                    assert_eq!(compare_values_total(b, a), Ordering::Greater);
                }
                if let (Some(ka), Some(kb)) = (encode_numeric_index_key_total(a), encode_numeric_index_key_total(b)) {
                    assert_eq!(ka.cmp(&kb), ord, "numeric key order mismatch for {a:?} vs {b:?}");
                }
            }
        }
    }

    #[test]
    fn numeric_accessors_preserve_integer_and_float_domains() {
        use CanonicalValue::{Float, Int};
        assert_eq!(Int(-7).as_i64(), Some(-7));
        assert_eq!(Int(-7).as_f64(), Some(-7.0));
        assert_eq!(Float(1.5).as_i64(), None);
        assert_eq!(Float(1.5).as_f64(), Some(1.5));
    }

    #[test]
    fn nested_values_distinguish_internal_references_from_reserved_keys() {
        use CanonicalValue::{Array, EntityRef, Null, Object};
        let refs = Array(vec![Object(vec![("owner".into(), EntityRef(7))])]);
        assert!(refs.contains_internal_ref());
        assert!(!refs.contains_proto_key());
        let reserved = Array(vec![Object(vec![("__proto__".into(), Null)])]);
        assert!(reserved.contains_proto_key());
        assert!(!reserved.contains_internal_ref());
        assert_eq!(reserved.validate_canonical().unwrap_err().code, ErrorCode::ValidationFailed);
    }

    #[test]
    fn stage_e_ecma_timestamp_bounds_and_proto_object_rejection() {
        // 1. CanonicalValue::object rejects "__proto__"
        assert_eq!(
            CanonicalValue::object(vec![("__proto__".into(), CanonicalValue::Int(1))]).unwrap_err().code,
            ErrorCode::ValidationFailed
        );

        // 2. decode_value rejects "__proto__" inside ValueTag::Object
        let mut raw_proto_obj = Vec::new();
        raw_proto_obj.push(ValueTag::Object as u8);
        raw_proto_obj.extend_from_slice(&(4u32 + 4 + 9 + 1).to_le_bytes()); // byte_len = 18
        raw_proto_obj.extend_from_slice(&1u32.to_le_bytes()); // count = 1
        raw_proto_obj.extend_from_slice(&9u32.to_le_bytes()); // "__proto__".len()
        raw_proto_obj.extend_from_slice(b"__proto__");
        raw_proto_obj.push(ValueTag::BoolTrue as u8);
        assert_eq!(decode_value(&raw_proto_obj).unwrap_err().code, ErrorCode::InvalidWireFrame);

        // 3. Exact ECMA Date bounds (±8_640_000_000_000_000 ms) pass; ±1 outside fails across validate & decode
        for ok_ms in [-8_640_000_000_000_000_i64, 8_640_000_000_000_000_i64] {
            let v = CanonicalValue::Timestamp { ms: ok_ms, ns: 999_999_999 };
            v.validate_canonical().unwrap();
            let mut b = Vec::new();
            encode_value(&v, &mut b);
            assert_eq!(decode_value(&b).unwrap().0, v);
            assert!(matches!(decode_value_ref(&b).unwrap().0, ValueRef::Timestamp { ms, .. } if ms == ok_ms));
        }
        for bad_ms in [-8_640_000_000_000_001_i64, 8_640_000_000_000_001_i64, i64::MIN, i64::MAX] {
            let bad = CanonicalValue::Timestamp { ms: bad_ms, ns: 0 };
            assert_eq!(bad.validate_canonical().unwrap_err().code, ErrorCode::ValidationFailed);
            let mut b = Vec::new();
            encode_value(&bad, &mut b);
            assert_eq!(decode_value(&b).unwrap_err().code, ErrorCode::InvalidWireFrame);
            assert_eq!(decode_value_ref(&b).unwrap_err().code, ErrorCode::InvalidWireFrame);
        }

        // 4. Negative-zero float wire bytes (`-0.0`, sign bit set) are rejected as non-canonical (matches JS `decodeWireValue`).
        let neg_zero_wire = [ValueTag::Float as u8, 0, 0, 0, 0, 0, 0, 0, 0x80];
        assert_eq!(decode_value(&neg_zero_wire).unwrap_err().code, ErrorCode::InvalidWireFrame);
        assert_eq!(decode_value_ref(&neg_zero_wire).unwrap_err().code, ErrorCode::InvalidWireFrame);
    }

    #[test]
    fn values_nest_64_levels_deep_and_no_deeper() {
        let array = |inner| CanonicalValue::Array(vec![CanonicalValue::Null, inner]);
        let object = |inner| CanonicalValue::Object(vec![("a".into(), CanonicalValue::Null), ("b".into(), inner)]);
        let wraps: [&dyn Fn(usize, CanonicalValue) -> CanonicalValue; 3] =
            [&|_, inner| array(inner), &|_, inner| object(inner), &|level, inner| {
                if level % 2 == 0 { array(inner) } else { object(inner) }
            }];
        for wrap in wraps {
            let deepest = (0..64).fold(CanonicalValue::Int(1), |inner, level| wrap(level, inner));
            let mut bytes = Vec::new();
            encode_value(&deepest, &mut bytes);
            deepest.validate_canonical().unwrap();
            assert_eq!(decode_value(&bytes).unwrap(), (deepest.clone(), bytes.len()));

            let too_deep = wrap(64, deepest);
            bytes.clear();
            encode_value(&too_deep, &mut bytes);
            assert_eq!(too_deep.validate_canonical().unwrap_err().code, ErrorCode::ValidationFailed);
            assert_eq!(decode_value(&bytes).unwrap_err().code, ErrorCode::InvalidWireFrame);
        }
    }

    #[test]
    fn every_float_has_a_total_key_with_nan_above_infinity() {
        use CanonicalValue::{Float, Int};
        let key = |v: &CanonicalValue| encode_numeric_index_key_total(v).unwrap();
        let ascending = [
            Float(f64::NEG_INFINITY),
            Float(f64::MIN),
            Int(i64::MIN),
            Int(0),
            Int(i64::MAX),
            Float(f64::MAX),
            Float(f64::INFINITY),
            Float(f64::NAN),
        ];
        assert!(ascending.windows(2).all(|pair| key(&pair[0]) < key(&pair[1])));
        // One key for every NaN, whatever its sign.
        assert_eq!(key(&Float(-f64::NAN)), key(&Float(f64::NAN)));
        assert_eq!(key(&Float(f64::NAN)), [0xFF, 0xF8, 0, 0, 0, 0, 0, 0, 0x80, 0]);
        // A finite number keeps the key it has in an index.
        assert_eq!(Some(key(&Int(7))), encode_numeric_index_key(&Int(7)));
    }

    #[test]
    fn a_collection_that_claims_more_items_than_its_bytes_could_hold_is_refused() {
        // The smallest items there are: a null, and a null under a name without letters.
        let array = CanonicalValue::Array(vec![CanonicalValue::Null; 3]);
        let object = CanonicalValue::Object(vec![(String::new(), CanonicalValue::Null)]);
        for (value, payload, most, what) in [(array, 7, 7, "array count"), (object, 9, 9 / 5 + 1, "object count")] {
            let mut bytes = Vec::new();
            encode_value(&value, &mut bytes);
            assert_eq!(bytes[1..5], u32::to_le_bytes(payload));
            assert_eq!(decode_value(&bytes).unwrap().0, value);
            // A count that is only a little too high shows when the bytes run out, any other at once.
            for (count, reason) in [(most, "EOF"), (most + 1, what), (u32::MAX, what)] {
                bytes[5..9].copy_from_slice(&count.to_le_bytes());
                let refused = decode_value(&bytes).unwrap_err();
                assert_eq!(refused.code, ErrorCode::InvalidWireFrame);
                assert!(refused.message.contains(reason), "{count}: {refused}");
            }
        }
    }
}
