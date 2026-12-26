//! Vector quantization (`SQ8` default, `SQ4`, `F16`, `F32`) and safe auto-vectorized
//! cosine similarity/distance kernels (`#![forbid(unsafe_code)]`).
//!
//! - Per-vector `SQ8` stores `(min: f32, scale: f32, data: Vec<u8>)`:
//!   1536-dim SQ8 vector is 1,549 bytes -> full HNSW node + neighbors fits in `< 2 KiB`.
//! - Per-vector `SQ4` stores `(min: f32, scale: f32, dims: u32, packed_nibbles: Vec<u8>)` (2 dims/byte):
//!   384-dim is 205 bytes and 1536-dim is 781 bytes (~50% smaller than SQ8, 4+ nodes per 4 KiB page!).
//! - `Sq4`, `Sq8`, and `F16` unit-normalize finite non-zero inputs in `f64` before quantization so
//!   cosine distance stays exact and overflow/underflow-free across the entire finite `f32` range.

use elmdb_wire::{ElmdbError, ErrorCode, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Quantization {
    #[default]
    Sq8,
    Sq4,
    F16,
    F32,
}

impl Quantization {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "sq8" | "SQ8" => Ok(Self::Sq8),
            "sq4" | "SQ4" => Ok(Self::Sq4),
            "f16" | "F16" => Ok(Self::F16),
            "f32" | "F32" => Ok(Self::F32),
            other => Err(ElmdbError::new(
                ErrorCode::InvalidSchema,
                format!("unsupported vector quantization '{other}'; expected 'sq8', 'sq4', 'f16', or 'f32'"),
            )),
        }
    }

    pub fn tag(self) -> u8 {
        match self {
            Self::Sq8 => 1,
            Self::F16 => 2,
            Self::F32 => 3,
            Self::Sq4 => 4,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            1 => Ok(Self::Sq8),
            2 => Ok(Self::F16),
            3 => Ok(Self::F32),
            4 => Ok(Self::Sq4),
            other => Err(ElmdbError::new(ErrorCode::Corrupted, format!("unknown quantization tag {other}"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum QuantVec {
    Sq8 { min: f32, scale: f32, data: Vec<u8> },
    Sq4 { min: f32, scale: f32, dims: u32, data: Vec<u8> },
    F16(Vec<u16>),
    F32(Vec<f32>),
}

/// Zero-copy borrowed view of an encoded `QuantVec` directly inside a stored value.
#[derive(Debug, Clone, Copy)]
pub enum QuantVecRef<'a> {
    Sq8 { min: f32, scale: f32, data: &'a [u8] },
    Sq4 { min: f32, scale: f32, dims: usize, data: &'a [u8] },
    F16 { dims: usize, raw_le: &'a [u8] },
    F32 { dims: usize, raw_le: &'a [u8] },
}

/// Pre-normalized query vector for zero-overflow, 8-lane auto-vectorized asymmetric scoring.
#[derive(Debug, Clone)]
pub struct PreparedQuery {
    pub unit: Vec<f32>,
    pub sum: f64,
    pub valid: bool,
}

impl PreparedQuery {
    pub fn new(vec: &[f32]) -> Self {
        let norm = l2_norm(vec);
        if norm <= 0.0 || !norm.is_finite() {
            return Self { unit: vec![0.0; vec.len()], sum: 0.0, valid: false };
        }
        let unit_f64 = normalize_f64(vec);
        let mut unit = Vec::with_capacity(vec.len());
        let mut sum = 0.0f64;
        for v in unit_f64 {
            let f = v as f32;
            unit.push(f);
            sum += f as f64;
        }
        Self { unit, sum, valid: true }
    }

    #[inline]
    pub fn dims(&self) -> usize {
        self.unit.len()
    }
}

/// Unit-normalizes a finite `f32` slice in `f64` (immune to `f32` norm overflow/underflow).
/// Gives zeros for a vector without a direction: one of length zero, or with an element that is not finite.
fn normalize_f64(vec: &[f32]) -> Vec<f64> {
    let norm = l2_norm(vec);
    if norm <= 0.0 || !norm.is_finite() {
        return vec![0.0; vec.len()];
    }
    // The shortest vector has one element of about 1.4e-45, the least `f32`, so this is finite.
    let inv = 1.0 / norm;
    vec.iter().map(|&x| (x as f64) * inv).collect()
}

impl QuantVec {
    pub fn from_f32(vec: &[f32], mode: Quantization) -> Self {
        match mode {
            Quantization::Sq8 => {
                if vec.is_empty() || vec.iter().any(|x| !x.is_finite()) {
                    return Self::Sq8 { min: 0.0, scale: 0.0, data: vec![0u8; vec.len()] };
                }
                let unit = normalize_f64(vec);
                let mut min = f64::INFINITY;
                let mut max = f64::NEG_INFINITY;
                for &v in &unit {
                    min = min.min(v);
                    max = max.max(v);
                }
                let span = max - min;
                if span <= 0.0 || !span.is_finite() {
                    return Self::Sq8 { min: min as f32, scale: 0.0, data: vec![0u8; vec.len()] };
                }
                let scale = span / 255.0;
                let inv_scale = 255.0 / span;
                let mut data = Vec::with_capacity(vec.len());
                for &v in &unit {
                    let q = ((v - min) * inv_scale).round().clamp(0.0, 255.0) as u8;
                    data.push(q);
                }
                Self::Sq8 { min: min as f32, scale: scale as f32, data }
            }
            Quantization::Sq4 => {
                let dims = vec.len() as u32;
                let packed_len = vec.len().div_ceil(2);
                if vec.is_empty() || vec.iter().any(|x| !x.is_finite()) {
                    return Self::Sq4 { min: 0.0, scale: 0.0, dims, data: vec![0u8; packed_len] };
                }
                let unit = normalize_f64(vec);
                let mut min = f64::INFINITY;
                let mut max = f64::NEG_INFINITY;
                for &v in &unit {
                    min = min.min(v);
                    max = max.max(v);
                }
                let span = max - min;
                if span <= 0.0 {
                    return Self::Sq4 { min: min as f32, scale: 0.0, dims, data: vec![0u8; packed_len] };
                }
                let scale = span / 15.0;
                let inv_scale = 15.0 / span;
                let mut data = Vec::with_capacity(packed_len);
                let mut idx = 0usize;
                while idx + 1 < unit.len() {
                    let q0 = ((unit[idx] - min) * inv_scale).round().clamp(0.0, 15.0) as u8;
                    let q1 = ((unit[idx + 1] - min) * inv_scale).round().clamp(0.0, 15.0) as u8;
                    // mutant-skip: replace \| with \^ in QuantVec::from_f32
                    // `q0 <= 15` occupies low nibble `0x0F` and `q1 << 4` occupies high nibble `0xF0`; bitwise `|` and `^` are identical.
                    data.push(q0 | (q1 << 4));
                    idx += 2;
                }
                if idx < unit.len() {
                    let q0 = ((unit[idx] - min) * inv_scale).round().clamp(0.0, 15.0) as u8;
                    data.push(q0);
                }
                Self::Sq4 { min: min as f32, scale: scale as f32, dims, data }
            }
            Quantization::F16 => {
                if vec.iter().any(|x| !x.is_finite()) {
                    return Self::F16(vec![0u16; vec.len()]);
                }
                let unit = normalize_f64(vec);
                let mut out = Vec::with_capacity(vec.len());
                for &v in &unit {
                    out.push(f32_to_f16(v as f32));
                }
                Self::F16(out)
            }
            Quantization::F32 => {
                if vec.iter().any(|x| !x.is_finite()) {
                    return Self::F32(vec![0.0; vec.len()]);
                }
                Self::F32(vec.to_vec())
            }
        }
    }

    pub fn dims(&self) -> usize {
        match self {
            Self::Sq8 { data, .. } => data.len(),
            Self::Sq4 { dims, .. } => *dims as usize,
            Self::F16(v) => v.len(),
            Self::F32(v) => v.len(),
        }
    }

    pub fn encoded_len(&self) -> usize {
        match self {
            Self::Sq8 { data, .. } => 13 + data.len(),
            Self::Sq4 { data, .. } => 13 + data.len(),
            Self::F16(v) => 5 + v.len() * 2,
            Self::F32(v) => 5 + v.len() * 4,
        }
    }

    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Sq8 { min, scale, data } => {
                out.push(Quantization::Sq8.tag());
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&scale.to_le_bytes());
                out.extend_from_slice(&(data.len() as u32).to_le_bytes());
                out.extend_from_slice(data);
            }
            Self::Sq4 { min, scale, dims, data } => {
                out.push(Quantization::Sq4.tag());
                out.extend_from_slice(&min.to_le_bytes());
                out.extend_from_slice(&scale.to_le_bytes());
                out.extend_from_slice(&dims.to_le_bytes());
                out.extend_from_slice(data);
            }
            Self::F16(vals) => {
                out.push(Quantization::F16.tag());
                out.extend_from_slice(&(vals.len() as u32).to_le_bytes());
                for &h in vals {
                    out.extend_from_slice(&h.to_le_bytes());
                }
            }
            Self::F32(vals) => {
                out.push(Quantization::F32.tag());
                out.extend_from_slice(&(vals.len() as u32).to_le_bytes());
                for &f in vals {
                    out.extend_from_slice(&f.to_le_bytes());
                }
            }
        }
    }

    pub fn decode(raw: &[u8], pos: &mut usize, expected_dims: usize) -> Result<Self> {
        let view = QuantVecRef::decode(raw, pos, expected_dims)?;
        Ok(view.to_owned_quant())
    }

    pub fn to_f32(&self) -> Vec<f32> {
        match self {
            Self::Sq8 { min, scale, data } => data.iter().map(|&q| *min + (*scale) * (q as f32)).collect(),
            Self::Sq4 { min, scale, dims, data } => {
                let d = *dims as usize;
                let mut out = Vec::with_capacity(d);
                for &byte in data {
                    out.push(*min + (*scale) * ((byte & 0x0F) as f32));
                    if out.len() < d {
                        out.push(*min + (*scale) * ((byte >> 4) as f32));
                    }
                }
                out
            }
            Self::F16(vals) => vals.iter().map(|&h| f16_to_f32(h)).collect(),
            Self::F32(vals) => vals.clone(),
        }
    }
}

impl<'a> QuantVecRef<'a> {
    /// How far quantization may put this vector's cosine distance to a query off. Each element is off by up to half a
    /// step, evenly spread, so the distance is off by about 0.3 steps: this is seven times that. An element of F16 is
    /// off by up to 1/2048 of itself, and so is the distance at most.
    pub(crate) fn rounding(&self) -> f32 {
        match self {
            Self::Sq8 { scale, .. } | Self::Sq4 { scale, .. } => 2.0 * scale,
            Self::F16 { .. } => 1.0 / 2048.0,
            Self::F32 { .. } => 0.0,
        }
    }

    #[inline]
    pub fn dims(&self) -> usize {
        match self {
            Self::Sq8 { data, .. } => data.len(),
            Self::Sq4 { dims, .. } => *dims,
            Self::F16 { dims, .. } => *dims,
            Self::F32 { dims, .. } => *dims,
        }
    }

    /// Zero-copy bounds-checked decoder returning a borrowed view into `raw` and advancing `pos`.
    pub fn decode(raw: &'a [u8], pos: &mut usize, expected_dims: usize) -> Result<Self> {
        if *pos >= raw.len() {
            return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated quant vec tag"));
        }
        let mode = Quantization::from_tag(raw[*pos])?;
        *pos += 1;
        match mode {
            Quantization::Sq8 => {
                if *pos + 12 > raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated sq8 header"));
                }
                let min = f32::from_le_bytes(raw[*pos..*pos + 4].try_into().expect("4"));
                let scale = f32::from_le_bytes(raw[*pos + 4..*pos + 8].try_into().expect("4"));
                let dims = u32::from_le_bytes(raw[*pos + 8..*pos + 12].try_into().expect("4")) as usize;
                *pos += 12;
                if dims != expected_dims || !min.is_finite() || !scale.is_finite() || scale < 0.0 {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid sq8 metadata"));
                }
                let end = pos
                    .checked_add(dims)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "sq8 length overflow"))?;
                if end > raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated sq8 payload"));
                }
                let data = &raw[*pos..end];
                *pos = end;
                Ok(Self::Sq8 { min, scale, data })
            }
            Quantization::Sq4 => {
                if *pos + 12 > raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated sq4 header"));
                }
                let min = f32::from_le_bytes(raw[*pos..*pos + 4].try_into().expect("4"));
                let scale = f32::from_le_bytes(raw[*pos + 4..*pos + 8].try_into().expect("4"));
                let dims = u32::from_le_bytes(raw[*pos + 8..*pos + 12].try_into().expect("4")) as usize;
                *pos += 12;
                if dims != expected_dims || !min.is_finite() || !scale.is_finite() || scale < 0.0 {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "invalid sq4 metadata"));
                }
                let packed_len = dims.div_ceil(2);
                let end = pos
                    .checked_add(packed_len)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "sq4 length overflow"))?;
                if end > raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated sq4 payload"));
                }
                let data = &raw[*pos..end];
                if (dims & 1) == 1 && (data[packed_len - 1] & 0xF0) != 0 {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "non-zero trailing sq4 nibble"));
                }
                *pos = end;
                Ok(Self::Sq4 { min, scale, dims, data })
            }
            Quantization::F16 => {
                if *pos + 4 > raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated f16 len"));
                }
                let dims = u32::from_le_bytes(raw[*pos..*pos + 4].try_into().expect("4")) as usize;
                *pos += 4;
                if dims != expected_dims {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "f16 dims mismatch"));
                }
                let bytes = dims
                    .checked_mul(2)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "f16 byte len overflow"))?;
                let end =
                    pos.checked_add(bytes).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "f16 pos overflow"))?;
                if end > raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated f16 payload"));
                }
                let raw_le = &raw[*pos..end];
                for &chunk in raw_le.as_chunks::<2>().0 {
                    let h = u16::from_le_bytes(chunk);
                    if (h & 0x7C00) == 0x7C00 {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "non-finite f16 in vector"));
                    }
                }
                *pos = end;
                Ok(Self::F16 { dims, raw_le })
            }
            Quantization::F32 => {
                if *pos + 4 > raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated f32 len"));
                }
                let dims = u32::from_le_bytes(raw[*pos..*pos + 4].try_into().expect("4")) as usize;
                *pos += 4;
                if dims != expected_dims {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "f32 dims mismatch"));
                }
                let bytes = dims
                    .checked_mul(4)
                    .ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "f32 byte len overflow"))?;
                let end =
                    pos.checked_add(bytes).ok_or_else(|| ElmdbError::new(ErrorCode::Corrupted, "f32 pos overflow"))?;
                if end > raw.len() {
                    return Err(ElmdbError::new(ErrorCode::Corrupted, "truncated f32 payload"));
                }
                let raw_le = &raw[*pos..end];
                for &chunk in raw_le.as_chunks::<4>().0 {
                    let f = f32::from_le_bytes(chunk);
                    if !f.is_finite() {
                        return Err(ElmdbError::new(ErrorCode::Corrupted, "non-finite f32 in vector"));
                    }
                }
                *pos = end;
                Ok(Self::F32 { dims, raw_le })
            }
        }
    }

    pub fn to_owned_quant(self) -> QuantVec {
        match self {
            Self::Sq8 { min, scale, data } => QuantVec::Sq8 { min, scale, data: data.to_vec() },
            Self::Sq4 { min, scale, dims, data } => {
                QuantVec::Sq4 { min, scale, dims: dims as u32, data: data.to_vec() }
            }
            Self::F16 { dims, raw_le } => {
                let mut vals = Vec::with_capacity(dims);
                for &chunk in raw_le.as_chunks::<2>().0 {
                    vals.push(u16::from_le_bytes(chunk));
                }
                QuantVec::F16(vals)
            }
            Self::F32 { dims, raw_le } => {
                let mut vals = Vec::with_capacity(dims);
                for &chunk in raw_le.as_chunks::<4>().0 {
                    vals.push(f32::from_le_bytes(chunk));
                }
                QuantVec::F32(vals)
            }
        }
    }

    pub fn to_f32(self) -> Vec<f32> {
        match self {
            Self::Sq8 { min, scale, data } => data.iter().map(|&q| min + scale * (q as f32)).collect(),
            Self::Sq4 { min, scale, dims, data } => {
                let mut out = Vec::with_capacity(dims);
                for &byte in data {
                    out.push(min + scale * ((byte & 0x0F) as f32));
                    if out.len() < dims {
                        out.push(min + scale * ((byte >> 4) as f32));
                    }
                }
                out
            }
            Self::F16 { dims, raw_le } => {
                let mut out = Vec::with_capacity(dims);
                for &chunk in raw_le.as_chunks::<2>().0 {
                    out.push(f16_to_f32(u16::from_le_bytes(chunk)));
                }
                out
            }
            Self::F32 { dims, raw_le } => {
                let mut out = Vec::with_capacity(dims);
                for &chunk in raw_le.as_chunks::<4>().0 {
                    out.push(f32::from_le_bytes(chunk));
                }
                out
            }
        }
    }
}

/// 8-lane unrolled safe auto-vectorized cosine similarity in `[-1.0, 1.0]`.
///
/// Uses an 8-lane `f32` fast path guarded by a Cauchy-Schwarz finite/non-underflow range check
/// (`na, nb in (1e-20, 1e20)`), falling back to exact `f64` accumulation for extreme scales
/// (`1e25`, `1e-25`, or zero/non-finite vectors).
#[inline]
pub fn cosine_similarity_f32(a: &[f32], b: &[f32]) -> f32 {
    assert_eq!(a.len(), b.len(), "cosine_similarity_f32: vector dimension mismatch");
    let n = a.len();
    let (a_chunks, a_rem) = a[..n].as_chunks::<8>();
    let (b_chunks, b_rem) = b[..n].as_chunks::<8>();

    let mut dot = [0.0f32; 8];
    let mut na = [0.0f32; 8];
    let mut nb = [0.0f32; 8];
    for (ac, bc) in a_chunks.iter().zip(b_chunks.iter()) {
        for i in 0..8 {
            let x = ac[i];
            let y = bc[i];
            dot[i] += x * y;
            na[i] += x * x;
            nb[i] += y * y;
        }
    }
    let mut dot_s = (dot[0] + dot[1]) + (dot[2] + dot[3]) + (dot[4] + dot[5]) + (dot[6] + dot[7]);
    let mut na_s = (na[0] + na[1]) + (na[2] + na[3]) + (na[4] + na[5]) + (na[6] + na[7]);
    let mut nb_s = (nb[0] + nb[1]) + (nb[2] + nb[3]) + (nb[4] + nb[5]) + (nb[6] + nb[7]);
    for (&x, &y) in a_rem.iter().zip(b_rem.iter()) {
        dot_s += x * y;
        na_s += x * x;
        nb_s += y * y;
    }

    // By Cauchy-Schwarz, `|dot| <= sqrt(na * nb)`. When both squared norms are strictly inside
    // `(1e-20, 1e20)` and finite, neither norm nor dot can have overflowed or underflowed `f32`.
    if na_s.is_finite()
        && nb_s.is_finite()
        && dot_s.is_finite()
        // mutant-skip: replace > with (==|>=) in cosine_similarity_f32
        && na_s > 1e-20
        // mutant-skip: replace > with (==|>=) in cosine_similarity_f32
        && nb_s > 1e-20
        // mutant-skip: replace < with (==|<=) in cosine_similarity_f32
        && na_s < 1e20
        // mutant-skip: replace < with (==|<=) in cosine_similarity_f32
        && nb_s < 1e20
    {
        let denom = (na_s as f64).sqrt() * (nb_s as f64).sqrt();
        return ((dot_s as f64) / denom).clamp(-1.0, 1.0) as f32;
    }

    cosine_similarity_f32_exact_f64(&a[..n], &b[..n])
}

#[cold]
fn cosine_similarity_f32_exact_f64(a: &[f32], b: &[f32]) -> f32 {
    // Every finite non-zero f32 has x^2 strictly inside [1.96e-90, 1.16e77] in f64, so direct
    // f64 accumulation never overflows or underflows for any valid f32 input vector.
    let mut dot = 0.0f64;
    let mut na = 0.0f64;
    let mut nb = 0.0f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        let xf = x as f64;
        let yf = y as f64;
        dot += xf * yf;
        na += xf * xf;
        nb += yf * yf;
    }
    if na <= 0.0 || !na.is_finite() || nb <= 0.0 || !nb.is_finite() {
        return 0.0;
    }
    let denom = na.sqrt() * nb.sqrt();
    (dot / denom).clamp(-1.0, 1.0) as f32
}

/// Cosine distance in `[0.0, 2.0]` (`1.0 - cosine_similarity`).
#[inline]
pub fn cosine_distance_f32(a: &[f32], b: &[f32]) -> f32 {
    (1.0 - cosine_similarity_f32(a, b)).clamp(0.0, 2.0)
}

/// Zero-copy 8-lane unrolled cosine similarity between a `PreparedQuery` and a raw LE `f32` byte slice
/// directly inside a stored value of `dbs.embeddings`.
#[inline]
pub fn cosine_similarity_prepared_vs_f32_le(q: &PreparedQuery, raw_le: &[u8]) -> f32 {
    assert_eq!(
        raw_le.len(),
        q.unit.len().checked_mul(4).expect("f32 byte length overflow"),
        "cosine_similarity_prepared_vs_f32_le: vector dimension mismatch"
    );
    if !q.valid {
        return 0.0;
    }
    let n = q.unit.len();
    if n == 0 {
        return 0.0;
    }
    let q_slice = &q.unit[..n];
    let r_slice = &raw_le[..n * 4];
    let (q_chunks, q_rem) = q_slice.as_chunks::<8>();
    let (r_chunks, r_rem) = r_slice.as_chunks::<32>();

    let mut dot = [0.0f32; 8];
    let mut nb = [0.0f32; 8];
    for (qc, rc) in q_chunks.iter().zip(r_chunks.iter()) {
        for i in 0..8 {
            let off = i * 4;
            let y = f32::from_le_bytes([rc[off], rc[off + 1], rc[off + 2], rc[off + 3]]);
            dot[i] += qc[i] * y;
            nb[i] += y * y;
        }
    }
    let mut dot_s = (dot[0] + dot[1]) + (dot[2] + dot[3]) + (dot[4] + dot[5]) + (dot[6] + dot[7]);
    let mut nb_s = (nb[0] + nb[1]) + (nb[2] + nb[3]) + (nb[4] + nb[5]) + (nb[6] + nb[7]);
    for (&qx, chunk) in q_rem.iter().zip(r_rem.as_chunks::<4>().0.iter()) {
        let y = f32::from_le_bytes(*chunk);
        dot_s += qx * y;
        nb_s += y * y;
    }

    // Mutating `>` to `==`/`>=` or `<` to `==`/`<=` only routes normal vectors to the exact f64 fallback.
    if nb_s.is_finite()
        && dot_s.is_finite()
        // mutant-skip: replace > with (==|>=) in cosine_similarity_prepared_vs_f32_le
        && nb_s > 1e-20
        // mutant-skip: replace < with (==|<=) in cosine_similarity_prepared_vs_f32_le
        && nb_s < 1e20
    {
        let denom = (nb_s as f64).sqrt();
        return ((dot_s as f64) / denom).clamp(-1.0, 1.0) as f32;
    }

    // Extreme scale fallback in exact f64 (direct f64 squares of any finite f32 never overflow/underflow).
    let mut dot64 = 0.0f64;
    let mut nb64 = 0.0f64;
    for (&qx, chunk) in q_slice.iter().zip(r_slice.as_chunks::<4>().0.iter()) {
        let yf = f32::from_le_bytes(*chunk) as f64;
        dot64 += (qx as f64) * yf;
        nb64 += yf * yf;
    }
    if nb64 <= 0.0 || !nb64.is_finite() {
        return 0.0;
    }
    let denom = nb64.sqrt();
    (dot64 / denom).clamp(-1.0, 1.0) as f32
}

/// 8-lane unrolled asymmetric cosine distance between a pre-normalized `PreparedQuery` and a borrowed `QuantVecRef`.
#[inline]
pub fn cosine_distance_prepared_vs_quant_ref(q: &PreparedQuery, target: QuantVecRef<'_>) -> f32 {
    assert_eq!(q.dims(), target.dims(), "cosine_distance_prepared_vs_quant_ref: vector dimension mismatch");
    if !q.valid {
        return 1.0;
    }
    match target {
        QuantVecRef::Sq8 { min, scale, data } => {
            let n = q.unit.len();
            let (q_chunks, q_rem) = q.unit[..n].as_chunks::<8>();
            let (d_chunks, d_rem) = data[..n].as_chunks::<8>();

            let mut dot_qb = [0.0f32; 8];
            let mut sum_b = [0u32; 8];
            let mut sum_b2 = [0u32; 8];
            for (qc, dc) in q_chunks.iter().zip(d_chunks.iter()) {
                for i in 0..8 {
                    let b = dc[i] as u32;
                    dot_qb[i] += qc[i] * (b as f32);
                    sum_b[i] += b;
                    sum_b2[i] += b * b;
                }
            }
            let mut dot_qb_s =
                (dot_qb[0] + dot_qb[1]) + (dot_qb[2] + dot_qb[3]) + (dot_qb[4] + dot_qb[5]) + (dot_qb[6] + dot_qb[7]);
            let mut sum_b_s = (sum_b[0] as u64)
                + (sum_b[1] as u64)
                + (sum_b[2] as u64)
                + (sum_b[3] as u64)
                + (sum_b[4] as u64)
                + (sum_b[5] as u64)
                + (sum_b[6] as u64)
                + (sum_b[7] as u64);
            let mut sum_b2_s = (sum_b2[0] as u64)
                + (sum_b2[1] as u64)
                + (sum_b2[2] as u64)
                + (sum_b2[3] as u64)
                + (sum_b2[4] as u64)
                + (sum_b2[5] as u64)
                + (sum_b2[6] as u64)
                + (sum_b2[7] as u64);
            for (&qx, &tb) in q_rem.iter().zip(d_rem.iter()) {
                let b = tb as u32;
                dot_qb_s += qx * (b as f32);
                sum_b_s += b as u64;
                sum_b2_s += (b * b) as u64;
            }
            let m = min as f64;
            let s = scale as f64;
            let dot = m * q.sum + s * (dot_qb_s as f64);
            let nt = (n as f64) * m * m + 2.0 * m * s * (sum_b_s as f64) + s * s * (sum_b2_s as f64);
            if nt <= 0.0 || !nt.is_finite() {
                1.0
            } else {
                (1.0 - (dot / nt.sqrt()).clamp(-1.0, 1.0)).clamp(0.0, 2.0) as f32
            }
        }
        QuantVecRef::Sq4 { min, scale, dims, data } => {
            let n = dims;
            let full_octets = n / 8;
            let mut dot_qb = [0.0f32; 8];
            let mut sum_b = [0u32; 8];
            let mut sum_b2 = [0u32; 8];
            let (q_chunks, _) = q.unit[..full_octets * 8].as_chunks::<8>();
            let (d_chunks, _) = data[..full_octets * 4].as_chunks::<4>();
            for (qc, dc) in q_chunks.iter().zip(d_chunks.iter()) {
                for (j, &byte) in dc.iter().enumerate() {
                    let lo = (byte & 0x0F) as u32;
                    let hi = (byte >> 4) as u32;
                    let i0 = j * 2;
                    let i1 = i0 + 1;
                    dot_qb[i0] += qc[i0] * (lo as f32);
                    sum_b[i0] += lo;
                    sum_b2[i0] += lo * lo;
                    dot_qb[i1] += qc[i1] * (hi as f32);
                    sum_b[i1] += hi;
                    sum_b2[i1] += hi * hi;
                }
            }
            let mut dot_qb_s =
                (dot_qb[0] + dot_qb[1]) + (dot_qb[2] + dot_qb[3]) + (dot_qb[4] + dot_qb[5]) + (dot_qb[6] + dot_qb[7]);
            let mut sum_b_s = (sum_b[0] as u64)
                + (sum_b[1] as u64)
                + (sum_b[2] as u64)
                + (sum_b[3] as u64)
                + (sum_b[4] as u64)
                + (sum_b[5] as u64)
                + (sum_b[6] as u64)
                + (sum_b[7] as u64);
            let mut sum_b2_s = (sum_b2[0] as u64)
                + (sum_b2[1] as u64)
                + (sum_b2[2] as u64)
                + (sum_b2[3] as u64)
                + (sum_b2[4] as u64)
                + (sum_b2[5] as u64)
                + (sum_b2[6] as u64)
                + (sum_b2[7] as u64);
            let mut idx = full_octets * 8;
            let mut byte_idx = full_octets * 4;
            while idx < n {
                let byte = data[byte_idx];
                byte_idx += 1;
                let lo = (byte & 0x0F) as u32;
                dot_qb_s += q.unit[idx] * (lo as f32);
                sum_b_s += lo as u64;
                sum_b2_s += (lo * lo) as u64;
                idx += 1;
                if idx < n {
                    let hi = (byte >> 4) as u32;
                    dot_qb_s += q.unit[idx] * (hi as f32);
                    sum_b_s += hi as u64;
                    sum_b2_s += (hi * hi) as u64;
                    idx += 1;
                }
            }
            let m = min as f64;
            let s = scale as f64;
            let dot = m * q.sum + s * (dot_qb_s as f64);
            let nt = (n as f64) * m * m + 2.0 * m * s * (sum_b_s as f64) + s * s * (sum_b2_s as f64);
            if nt <= 0.0 || !nt.is_finite() {
                1.0
            } else {
                (1.0 - (dot / nt.sqrt()).clamp(-1.0, 1.0)).clamp(0.0, 2.0) as f32
            }
        }
        QuantVecRef::F16 { dims, raw_le } => {
            let n = dims;
            let (q_chunks, q_rem) = q.unit[..n].as_chunks::<8>();
            let (r_chunks, r_rem) = raw_le[..n * 2].as_chunks::<16>();
            let mut dot = [0.0f32; 8];
            let mut nt = [0.0f32; 8];
            for (qc, rc) in q_chunks.iter().zip(r_chunks.iter()) {
                for i in 0..8 {
                    let tv = f16_to_f32(u16::from_le_bytes([rc[i * 2], rc[i * 2 + 1]]));
                    dot[i] += qc[i] * tv;
                    nt[i] += tv * tv;
                }
            }
            let mut dot_s = (dot[0] + dot[1]) + (dot[2] + dot[3]) + (dot[4] + dot[5]) + (dot[6] + dot[7]);
            let mut nt_s = (nt[0] + nt[1]) + (nt[2] + nt[3]) + (nt[4] + nt[5]) + (nt[6] + nt[7]);
            for (&qx, chunk) in q_rem.iter().zip(r_rem.as_chunks::<2>().0.iter()) {
                let tv = f16_to_f32(u16::from_le_bytes(*chunk));
                dot_s += qx * tv;
                nt_s += tv * tv;
            }
            let nt64 = nt_s as f64;
            if nt64 <= 0.0 || !nt64.is_finite() {
                1.0
            } else {
                (1.0 - ((dot_s as f64) / nt64.sqrt()).clamp(-1.0, 1.0)).clamp(0.0, 2.0) as f32
            }
        }
        QuantVecRef::F32 { raw_le, .. } => (1.0 - cosine_similarity_prepared_vs_f32_le(q, raw_le)).clamp(0.0, 2.0),
    }
}

/// Fast cosine distance between an `f32` query vector (with precomputed `f64` `q_norm`) and a `QuantVec`.
#[inline]
pub fn cosine_distance_query_vs_quant(query: &[f32], q_norm: f64, target: &QuantVec) -> f32 {
    assert_eq!(query.len(), target.dims(), "cosine_distance_query_vs_quant: vector dimension mismatch");
    if q_norm <= 0.0 || !q_norm.is_finite() {
        return 1.0;
    }
    let pq = PreparedQuery::new(query);
    match target {
        QuantVec::Sq8 { min, scale, data } => {
            cosine_distance_prepared_vs_quant_ref(&pq, QuantVecRef::Sq8 { min: *min, scale: *scale, data })
        }
        QuantVec::Sq4 { min, scale, dims, data } => cosine_distance_prepared_vs_quant_ref(
            &pq,
            QuantVecRef::Sq4 { min: *min, scale: *scale, dims: *dims as usize, data },
        ),
        QuantVec::F16(vals) => {
            let mut dot = 0.0f64;
            let mut nt = 0.0f64;
            for (&qx, &th) in pq.unit.iter().zip(vals.iter()) {
                let tv = f16_to_f32(th) as f64;
                dot += (qx as f64) * tv;
                nt += tv * tv;
            }
            if nt <= 0.0 || !nt.is_finite() {
                1.0
            } else {
                (1.0 - (dot / nt.sqrt()).clamp(-1.0, 1.0)).clamp(0.0, 2.0) as f32
            }
        }
        QuantVec::F32(vals) => cosine_distance_f32(query, vals),
    }
}

/// Zero-allocation cosine distance between two borrowed `QuantVecRef`s (used heavily during HNSW
/// neighbor diversity pruning!). Uses pure integer (`u32`/`u64`) 8-lane unrolled inner loops for
/// `Sq8`-vs-`Sq8` and `Sq4`-vs-`Sq4`.
#[inline]
pub fn cosine_distance_quant_ref(a: QuantVecRef<'_>, b: QuantVecRef<'_>) -> f32 {
    assert_eq!(a.dims(), b.dims(), "cosine_distance_quant_ref: vector dimension mismatch");
    match (a, b) {
        // mutant-skip: delete match arm \(QuantVecRef::Sq8.* in cosine_distance_quant_ref
        // Zero-alloc integer fast path; wildcard fallback computes the exact same cosine distance via `to_f32()`.
        (QuantVecRef::Sq8 { min: ma, scale: sa, data: da }, QuantVecRef::Sq8 { min: mb, scale: sb, data: db }) => {
            sq8_vs_sq8_distance(ma, sa, da, mb, sb, db)
        }
        // mutant-skip: delete match arm \(QuantVecRef::Sq4.* in cosine_distance_quant_ref
        // Zero-alloc integer fast path; wildcard fallback computes the exact same cosine distance via `to_f32()`.
        (
            QuantVecRef::Sq4 { min: ma, scale: sa, dims: dims_a, data: da },
            QuantVecRef::Sq4 { min: mb, scale: sb, dims: _, data: db },
        ) => sq4_vs_sq4_distance(ma, sa, da, mb, sb, db, dims_a),
        _ => {
            let af = a.to_f32();
            let pq = PreparedQuery::new(&af);
            cosine_distance_prepared_vs_quant_ref(&pq, b)
        }
    }
}

/// Zero-allocation cosine distance between an owned `QuantVec` and a borrowed `QuantVecRef`.
#[inline]
pub fn cosine_distance_owned_vs_ref(a: &QuantVec, b: QuantVecRef<'_>) -> f32 {
    assert_eq!(a.dims(), b.dims(), "cosine_distance_owned_vs_ref: vector dimension mismatch");
    match (a, b) {
        // mutant-skip: delete match arm \(QuantVec::Sq8.* in cosine_distance_owned_vs_ref
        // Zero-alloc integer fast path; wildcard fallback computes the exact same cosine distance via `to_f32()`.
        (QuantVec::Sq8 { min: ma, scale: sa, data: da }, QuantVecRef::Sq8 { min: mb, scale: sb, data: db }) => {
            sq8_vs_sq8_distance(*ma, *sa, da, mb, sb, db)
        }
        // mutant-skip: delete match arm \(QuantVec::Sq4.* in cosine_distance_owned_vs_ref
        // Zero-alloc integer fast path; wildcard fallback computes the exact same cosine distance via `to_f32()`.
        (
            QuantVec::Sq4 { min: ma, scale: sa, dims: dims_a, data: da },
            QuantVecRef::Sq4 { min: mb, scale: sb, dims: _, data: db },
        ) => sq4_vs_sq4_distance(*ma, *sa, da, mb, sb, db, *dims_a as usize),
        _ => {
            let af = a.to_f32();
            let pq = PreparedQuery::new(&af);
            cosine_distance_prepared_vs_quant_ref(&pq, b)
        }
    }
}

/// Cosine distance between two `QuantVec`s (zero-allocation fast path for SQ8/SQ4).
#[inline]
pub fn cosine_distance_quant(a: &QuantVec, b: &QuantVec) -> f32 {
    assert_eq!(a.dims(), b.dims(), "cosine_distance_quant: vector dimension mismatch");
    match (a, b) {
        // mutant-skip: delete match arm \(QuantVec::Sq8.* in cosine_distance_quant
        // Zero-alloc integer fast path; wildcard fallback computes the exact same cosine distance via `to_f32()`.
        (QuantVec::Sq8 { min: ma, scale: sa, data: da }, QuantVec::Sq8 { min: mb, scale: sb, data: db }) => {
            sq8_vs_sq8_distance(*ma, *sa, da, *mb, *sb, db)
        }
        // mutant-skip: delete match arm \(QuantVec::Sq4.* in cosine_distance_quant
        // Zero-alloc integer fast path; wildcard fallback computes the exact same cosine distance via `to_f32()`.
        (
            QuantVec::Sq4 { min: ma, scale: sa, dims: dims_a, data: da },
            QuantVec::Sq4 { min: mb, scale: sb, dims: _, data: db },
        ) => sq4_vs_sq4_distance(*ma, *sa, da, *mb, *sb, db, *dims_a as usize),
        _ => {
            let af = a.to_f32();
            let norm = l2_norm(&af);
            cosine_distance_query_vs_quant(&af, norm, b)
        }
    }
}

#[inline]
fn sq8_vs_sq8_distance(ma: f32, sa: f32, da: &[u8], mb: f32, sb: f32, db: &[u8]) -> f32 {
    debug_assert_eq!(da.len(), db.len(), "sq8_vs_sq8_distance: vector dimension mismatch");
    let n = da.len();
    let (ac, ar) = da[..n].as_chunks::<8>();
    let (bc, br) = db[..n].as_chunks::<8>();
    let mut sum_a = [0u32; 8];
    let mut sum_b = [0u32; 8];
    let mut sum_a2 = [0u32; 8];
    let mut sum_b2 = [0u32; 8];
    let mut sum_ab = [0u32; 8];
    for (a8, b8) in ac.iter().zip(bc.iter()) {
        for i in 0..8 {
            let av = a8[i] as u32;
            let bv = b8[i] as u32;
            sum_a[i] += av;
            sum_b[i] += bv;
            sum_a2[i] += av * av;
            sum_b2[i] += bv * bv;
            sum_ab[i] += av * bv;
        }
    }
    let mut sa_tot = sum_a.iter().map(|&v| v as u64).sum::<u64>();
    let mut sb_tot = sum_b.iter().map(|&v| v as u64).sum::<u64>();
    let mut sa2_tot = sum_a2.iter().map(|&v| v as u64).sum::<u64>();
    let mut sb2_tot = sum_b2.iter().map(|&v| v as u64).sum::<u64>();
    let mut sab_tot = sum_ab.iter().map(|&v| v as u64).sum::<u64>();
    for (&av8, &bv8) in ar.iter().zip(br.iter()) {
        let av = av8 as u64;
        let bv = bv8 as u64;
        sa_tot += av;
        sb_tot += bv;
        sa2_tot += av * av;
        sb2_tot += bv * bv;
        sab_tot += av * bv;
    }
    finish_quant_pair_distance(n, ma, sa, mb, sb, sa_tot, sb_tot, sa2_tot, sb2_tot, sab_tot)
}

#[inline]
fn sq4_vs_sq4_distance(ma: f32, sa: f32, da: &[u8], mb: f32, sb: f32, db: &[u8], dims: usize) -> f32 {
    let full_octets = dims / 8;
    let (ac, _) = da[..full_octets * 4].as_chunks::<4>();
    let (bc, _) = db[..full_octets * 4].as_chunks::<4>();
    let mut sum_a = [0u32; 8];
    let mut sum_b = [0u32; 8];
    let mut sum_a2 = [0u32; 8];
    let mut sum_b2 = [0u32; 8];
    let mut sum_ab = [0u32; 8];
    for (a4, b4) in ac.iter().zip(bc.iter()) {
        for j in 0..4 {
            let a0 = (a4[j] & 0x0F) as u32;
            let a1 = (a4[j] >> 4) as u32;
            let b0 = (b4[j] & 0x0F) as u32;
            let b1 = (b4[j] >> 4) as u32;
            // All 8 accumulator lanes are summed horizontally at lines 926-930, so lane index permutations inside 0..8 are equivalent.
            // mutant-skip: replace \* with (\+|/) in sq4_vs_sq4_distance
            let i0 = j * 2;
            // mutant-skip: replace \+ with \* in sq4_vs_sq4_distance
            let i1 = i0 + 1;
            sum_a[i0] += a0;
            sum_b[i0] += b0;
            sum_a2[i0] += a0 * a0;
            sum_b2[i0] += b0 * b0;
            sum_ab[i0] += a0 * b0;
            sum_a[i1] += a1;
            sum_b[i1] += b1;
            sum_a2[i1] += a1 * a1;
            sum_b2[i1] += b1 * b1;
            sum_ab[i1] += a1 * b1;
        }
    }
    let mut sa_tot = sum_a.iter().map(|&v| v as u64).sum::<u64>();
    let mut sb_tot = sum_b.iter().map(|&v| v as u64).sum::<u64>();
    let mut sa2_tot = sum_a2.iter().map(|&v| v as u64).sum::<u64>();
    let mut sb2_tot = sum_b2.iter().map(|&v| v as u64).sum::<u64>();
    let mut sab_tot = sum_ab.iter().map(|&v| v as u64).sum::<u64>();
    let mut idx = full_octets * 8;
    let mut byte_idx = full_octets * 4;
    while idx < dims {
        let ab = da[byte_idx];
        let bb = db[byte_idx];
        byte_idx += 1;
        let a0 = (ab & 0x0F) as u64;
        let b0 = (bb & 0x0F) as u64;
        sa_tot += a0;
        sb_tot += b0;
        sa2_tot += a0 * a0;
        sb2_tot += b0 * b0;
        sab_tot += a0 * b0;
        idx += 1;
        if idx < dims {
            let a1 = (ab >> 4) as u64;
            let b1 = (bb >> 4) as u64;
            sa_tot += a1;
            sb_tot += b1;
            sa2_tot += a1 * a1;
            sb2_tot += b1 * b1;
            sab_tot += a1 * b1;
            idx += 1;
        }
    }
    finish_quant_pair_distance(dims, ma, sa, mb, sb, sa_tot, sb_tot, sa2_tot, sb2_tot, sab_tot)
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn finish_quant_pair_distance(
    dims: usize,
    ma: f32,
    sa: f32,
    mb: f32,
    sb: f32,
    sum_a: u64,
    sum_b: u64,
    sum_a2: u64,
    sum_b2: u64,
    sum_ab: u64,
) -> f32 {
    let d = dims as f64;
    let ma = ma as f64;
    let sa = sa as f64;
    let mb = mb as f64;
    let sb = sb as f64;
    let dot = d * ma * mb + ma * sb * (sum_b as f64) + sa * mb * (sum_a as f64) + sa * sb * (sum_ab as f64);
    let na = d * ma * ma + 2.0 * ma * sa * (sum_a as f64) + sa * sa * (sum_a2 as f64);
    let nb = d * mb * mb + 2.0 * mb * sb * (sum_b as f64) + sb * sb * (sum_b2 as f64);
    if na <= 0.0 || nb <= 0.0 || !na.is_finite() || !nb.is_finite() {
        return 1.0;
    }
    let denom = na.sqrt() * nb.sqrt();
    (1.0 - (dot / denom).clamp(-1.0, 1.0)).clamp(0.0, 2.0) as f32
}

/// Overflow- and underflow-safe `f64` L2 norm of an `f32` vector.
#[inline]
pub fn l2_norm(v: &[f32]) -> f64 {
    let max_abs = v.iter().map(|&x| (x as f64).abs()).fold(0.0f64, f64::max);
    if max_abs <= 0.0 || !max_abs.is_finite() {
        return 0.0;
    }
    let sum_sq: f64 = v
        .iter()
        .map(|&x| {
            let s = (x as f64) / max_abs;
            s * s
        })
        .sum();
    max_abs * sum_sq.sqrt()
}

/// Pure-Rust IEEE-754 binary32 -> binary16 conversion (exact round-to-nearest-even).
pub fn f32_to_f16(val: f32) -> u16 {
    let bits = val.to_bits();
    let sign = ((bits >> 16) & 0x8000) as u16;
    let exp = ((bits >> 23) & 0xFF) as i32;
    let mant = bits & 0x007F_FFFF;

    if exp == 0xFF {
        if mant == 0 {
            // mutant-skip: replace \| with \^ in f32_to_f16
            // `sign` occupies bit 15 (`0x8000`) while `0x7C00` occupies bits `10..=14`; disjoint bitfields make `|` and `^` identical.
            return sign | 0x7C00;
        }
        let qnan = 0x7E00 | ((mant >> 13) as u16).max(1);
        // mutant-skip: replace \| with \^ in f32_to_f16 (as above)
        return sign | qnan;
    }

    let unbiased = exp - 127;
    if unbiased > 15 {
        // mutant-skip: replace \| with \^ in f32_to_f16 (as above)
        return sign | 0x7C00; // overflow -> +/- Inf
    }
    if unbiased < -25 {
        return sign; // strictly below half of smallest subnormal (2^-25) -> +/- 0
    }
    if unbiased <= -15 {
        // Subnormal f16 (`-25 <= unbiased <= -15` -> `1 <= shift <= 11` -> `14 <= rshift <= 24`).
        let shift = (-14 - unbiased) as u32;
        // mutant-skip: replace \| with \^ in f32_to_f16 (as above)
        let full_mant = mant | 0x0080_0000;
        let rshift = shift + 13;
        let half_mant = full_mant >> rshift;
        let round_bit = (full_mant >> (rshift - 1)) & 1;
        let sticky = (full_mant & ((1u32 << (rshift - 1)) - 1)) != 0;
        let rounded = half_mant + u32::from(round_bit != 0 && (sticky || (half_mant & 1) != 0));
        // mutant-skip: replace \| with \^ in f32_to_f16 (as above)
        return sign | (rounded as u16);
    }

    let h_exp = ((unbiased + 15) as u32) << 10;
    let half_mant = mant >> 13;
    let round_bit = (mant >> 12) & 1;
    let sticky = (mant & 0x0FFF) != 0;
    // mutant-skip: replace \| with \^ in f32_to_f16 (as above)
    let base = h_exp | half_mant;
    let rounded = base + u32::from(round_bit != 0 && (sticky || (half_mant & 1) != 0));
    // mutant-skip: replace \| with \^ in f32_to_f16 (as above)
    sign | (rounded as u16)
}

/// Pure-Rust IEEE-754 binary16 -> binary32 conversion.
#[inline]
pub fn f16_to_f32(h: u16) -> f32 {
    let sign = ((h as u32) & 0x8000) << 16;
    let exp = ((h >> 10) & 0x1F) as u32;
    let mant = (h & 0x03FF) as u32;

    if exp == 0 {
        if mant == 0 {
            return f32::from_bits(sign);
        }
        let shift = mant.leading_zeros() - 21;
        let m = (mant << shift) & 0x03FF;
        let f_exp = ((113 - (shift as i32)) as u32) << 23;
        // mutant-skip: replace \| with \^ in f16_to_f32
        // `sign` (bit 31), `f_exp` (bits `23..=30`), and `m << 13` (bits `13..=22`) are pairwise disjoint; `|` and `^` are identical.
        return f32::from_bits(sign | f_exp | (m << 13));
    }
    if exp == 0x1F {
        if mant == 0 {
            // mutant-skip: replace \| with \^ in f16_to_f32 (as above)
            return f32::from_bits(sign | 0x7F80_0000);
        }
        let qnan = 0x7FC0_0000 | (mant << 13);
        // mutant-skip: replace \| with \^ in f16_to_f32 (as above)
        return f32::from_bits(sign | qnan);
    }
    let f_exp = (exp + 112) << 23;
    // mutant-skip: replace \| with \^ in f16_to_f32 (as above)
    f32::from_bits(sign | f_exp | (mant << 13))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn l2_norm_preserves_magnitude_across_scales() {
        // Powers of two keep the 3-4-5 triangle exact even when squaring in f32 would overflow or underflow.
        for scale in [2.0f32.powi(-100), 1.0, 2.0f32.powi(100)] {
            assert_eq!(l2_norm(&[-3.0 * scale, 4.0 * scale]), 5.0 * f64::from(scale));
        }
    }

    #[test]
    fn a_vector_of_any_length_is_scaled_to_one() {
        // The least and nearly the greatest `f32`, where neither the squares nor the length fit in one.
        let least = f32::from_bits(1);
        for scale in [least, 1e-30, 1.0, 1e30, f32::MAX / 4.0] {
            let unit = normalize_f64(&[3.0 * scale, 0.0, -4.0 * scale]);
            for (x, expected) in unit.iter().zip([0.6, 0.0, -0.8]) {
                assert!((x - expected).abs() < 1e-7, "{scale:e}: {unit:?}");
            }
            assert!((unit.iter().map(|x| x * x).sum::<f64>() - 1.0).abs() < 1e-12, "{scale:e}: {unit:?}");
        }
        assert_eq!(normalize_f64(&[least]), [1.0]);
        assert!(normalize_f64(&[]).is_empty());
    }

    #[test]
    fn a_vector_without_a_direction_becomes_zeros() {
        assert_eq!(l2_norm(&[]), 0.0);
        assert_eq!(l2_norm(&[0.0, -0.0]), 0.0);
        assert_eq!(l2_norm(&[1.0, f32::NEG_INFINITY]), 0.0);
        for vec in [[0.0, -0.0], [f32::NAN, 1.0], [f32::INFINITY, 1.0], [1.0, f32::NEG_INFINITY], [f32::NAN; 2]] {
            assert_eq!(normalize_f64(&vec), [0.0, 0.0], "{vec:?}");
            assert!(!PreparedQuery::new(&vec).valid, "{vec:?}");
            for mode in [Quantization::Sq8, Quantization::Sq4, Quantization::F16, Quantization::F32] {
                assert_eq!(QuantVec::from_f32(&vec, mode).to_f32(), [0.0, 0.0], "{vec:?} {mode:?}");
            }
        }
    }

    #[test]
    fn a_stored_scale_must_be_a_finite_number_of_zero_or_more() {
        for mode in [Quantization::Sq8, Quantization::Sq4] {
            let mut bytes = Vec::new();
            QuantVec::from_f32(&[-1.0, 1.0], mode).encode(&mut bytes);
            let mut decode = |scale: f32| {
                bytes[5..9].copy_from_slice(&scale.to_le_bytes());
                QuantVecRef::decode(&bytes, &mut 0, 2).map(QuantVecRef::to_f32).map_err(|e| e.code)
            };
            for scale in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, -1.0, -f32::MIN_POSITIVE] {
                assert_eq!(decode(scale), Err(ErrorCode::Corrupted), "{mode:?} {scale}");
            }
            // All elements are the least one then, which is -1 / sqrt(2).
            assert_eq!(decode(0.0).unwrap(), [-std::f32::consts::FRAC_1_SQRT_2; 2], "{mode:?}");
        }
    }

    #[test]
    fn sq8_rejects_dimension_mismatch_and_nonfinite_minimum_independently() {
        let mut bytes = Vec::new();
        QuantVec::from_f32(&[-1.0, 1.0], Quantization::Sq8).encode(&mut bytes);
        let mut pos = 0;
        assert_eq!(QuantVecRef::decode(&bytes, &mut pos, 3).unwrap_err().code, ErrorCode::Corrupted);

        bytes[1..5].copy_from_slice(&f32::NAN.to_le_bytes());
        let mut pos = 0;
        assert_eq!(QuantVecRef::decode(&bytes, &mut pos, 2).unwrap_err().code, ErrorCode::Corrupted);
    }

    #[test]
    fn empty_vectors_end_exactly_at_the_header_boundary() {
        for (mode, header_len) in
            [(Quantization::Sq4, 13), (Quantization::Sq8, 13), (Quantization::F16, 5), (Quantization::F32, 5)]
        {
            let mut bytes = Vec::new();
            QuantVec::from_f32(&[], mode).encode(&mut bytes);
            assert_eq!(bytes.len(), header_len, "{mode:?}");

            let mut pos = 0;
            let decoded = QuantVecRef::decode(&bytes, &mut pos, 0).unwrap();
            assert_eq!(pos, bytes.len(), "{mode:?}");
            assert!(decoded.to_f32().is_empty());

            let mut pos = 0;
            let error = QuantVecRef::decode(&bytes[..header_len - 1], &mut pos, 0).unwrap_err();
            assert_eq!(error.code, ErrorCode::Corrupted, "{mode:?}");
        }
    }

    #[test]
    fn f16_roundtrip_extreme_scales_and_sq8_sq4_payloads() {
        for &v in &[0.0f32, -0.0, 1.0, -1.0, 0.5, -0.125, 3.25, 1e-4, 65504.0] {
            let h = f32_to_f16(v);
            let back = f16_to_f32(h);
            assert!((back - v).abs() <= v.abs() * 1e-3 + 1e-4, "v={v} back={back}");
        }
        assert_eq!(f32_to_f16(2.0f32.powi(-25) * 1.5), 0x0001);

        // Extreme scale vectors (1e25 and 1e-25) must NOT overflow/underflow in F16, SQ8, SQ4, or F32 cosine!
        for scale in [1e25f32, 1e-25f32] {
            let v = vec![scale, 2.0 * scale, -scale, 0.5 * scale];
            assert!((cosine_similarity_f32(&v, &v) - 1.0).abs() < 1e-5);
            for mode in [Quantization::Sq8, Quantization::Sq4, Quantization::F16, Quantization::F32] {
                let q = QuantVec::from_f32(&v, mode);
                assert!(cosine_distance_query_vs_quant(&v, l2_norm(&v), &q) < 2e-2, "scale={scale} mode={mode:?}");
            }
        }

        // Verify 1536-dim SQ8 (< 1.6 KiB) and SQ4 (< 800 B, ~50% smaller than SQ8!).
        let v: Vec<f32> = (0..1536).map(|i| ((i as f32) * 0.013).sin()).collect();
        let w: Vec<f32> = (0..1536).map(|i| ((i as f32) * 0.017 + 0.4).cos()).collect();
        let exact_dist = cosine_distance_f32(&v, &w);

        let q8 = QuantVec::from_f32(&v, Quantization::Sq8);
        let q8_w = QuantVec::from_f32(&w, Quantization::Sq8);
        let mut buf8 = Vec::new();
        q8.encode(&mut buf8);
        assert!(buf8.len() < 1600, "1536-dim SQ8 payload {} B must stay < 1600 B", buf8.len());
        let mut pos8 = 0;
        let dec8 = QuantVec::decode(&buf8, &mut pos8, 1536).unwrap();
        assert_eq!(dec8, q8);
        assert!(cosine_distance_query_vs_quant(&v, l2_norm(&v), &dec8) < 1e-3);
        assert!((cosine_distance_quant(&q8, &q8_w) - exact_dist).abs() < 2e-3);

        let q4 = QuantVec::from_f32(&v, Quantization::Sq4);
        let q4_w = QuantVec::from_f32(&w, Quantization::Sq4);
        let mut buf4 = Vec::new();
        q4.encode(&mut buf4);
        assert!(buf4.len() < 800, "1536-dim SQ4 payload {} B must stay < 800 B", buf4.len());
        assert!(buf4.len() * 2 <= buf8.len() + 32, "SQ4 must be ~50% smaller than SQ8");
        let mut pos4 = 0;
        let dec4 = QuantVec::decode(&buf4, &mut pos4, 1536).unwrap();
        assert_eq!(dec4, q4);
        assert!(cosine_distance_query_vs_quant(&v, l2_norm(&v), &dec4) < 1e-2);
        assert!((cosine_distance_quant(&q4, &q4_w) - exact_dist).abs() < 2e-2);

        // Odd-dimension SQ4 round-trip and non-zero trailing nibble rejection!
        let odd: Vec<f32> = (0..13).map(|i| (i as f32) * 0.25 - 1.5).collect();
        let q4_odd = QuantVec::from_f32(&odd, Quantization::Sq4);
        let mut buf_odd = Vec::new();
        q4_odd.encode(&mut buf_odd);
        let mut pos_odd = 0;
        assert_eq!(QuantVec::decode(&buf_odd, &mut pos_odd, 13).unwrap(), q4_odd);
        assert!(cosine_distance_query_vs_quant(&odd, l2_norm(&odd), &q4_odd) < 2e-2);
        // Corrupt high nibble of final byte -> must fail closed!
        *buf_odd.last_mut().unwrap() |= 0x10;
        let mut bad_pos = 0;
        assert_eq!(QuantVec::decode(&buf_odd, &mut bad_pos, 13).unwrap_err().code, ErrorCode::Corrupted);

        // Malformed F16 NaN/Inf bit patterns must be rejected on decode!
        let mut bad_f16 = vec![Quantization::F16.tag()];
        bad_f16.extend_from_slice(&1u32.to_le_bytes());
        bad_f16.extend_from_slice(&0x7C00u16.to_le_bytes());
        let mut p = 0;
        assert_eq!(QuantVec::decode(&bad_f16, &mut p, 1).unwrap_err().code, ErrorCode::Corrupted);
    }

    #[test]
    fn rounding_covers_what_quantization_puts_a_distance_off_by() {
        let mut rng = elmdb_sim::SimRng::seeded(5);
        let mut vector =
            |dims: usize| -> Vec<f32> { (0..dims).map(|_| (rng.next_u64() % 2001) as f32 / 1000.0 - 1.0).collect() };
        for mode in [Quantization::Sq8, Quantization::Sq4, Quantization::F16, Quantization::F32] {
            for dims in [4, 32, 256] {
                // The error as a share of what `rounding` allows
                let mut worst = 0.0f32;
                for _ in 0..500 {
                    let (query, stored) = (vector(dims), vector(dims));
                    let mut raw = Vec::new();
                    QuantVec::from_f32(&stored, mode).encode(&mut raw);
                    let stored_ref = QuantVecRef::decode(&raw, &mut 0, dims).unwrap();
                    let exact = 1.0 - cosine_similarity_f32_exact_f64(&query, &stored);
                    let off =
                        (cosine_distance_prepared_vs_quant_ref(&PreparedQuery::new(&query), stored_ref) - exact).abs();
                    match mode {
                        Quantization::F32 => assert!(stored_ref.rounding() == 0.0 && off < 1e-6, "{dims}: {off}"),
                        _ => worst = worst.max(off / stored_ref.rounding()),
                    }
                }
                if mode != Quantization::F32 {
                    assert!((0.01..=1.0).contains(&worst), "{mode:?} {dims}: {worst}");
                }
            }
        }
    }

    #[test]
    fn fast_kernels_match_reference_across_unaligned_lengths_and_quant_pairs() {
        for dims in [1usize, 3, 7, 8, 9, 15, 16, 17, 63, 64, 65, 384] {
            let a: Vec<f32> = (0..dims).map(|i| ((i as f32) * 0.37 + 0.1).sin()).collect();
            let b: Vec<f32> = (0..dims).map(|i| ((i as f32) * 0.53 - 0.2).cos()).collect();
            let ref_sim = cosine_similarity_f32_exact_f64(&a, &b);
            let fast_sim = cosine_similarity_f32(&a, &b);
            assert!((ref_sim - fast_sim).abs() < 1e-5, "dims={dims}: ref={ref_sim} fast={fast_sim}");

            let pq = PreparedQuery::new(&a);
            let mut b_le = Vec::with_capacity(dims * 4);
            for &f in &b {
                b_le.extend_from_slice(&f.to_le_bytes());
            }
            let le_sim = cosine_similarity_prepared_vs_f32_le(&pq, &b_le);
            assert!((ref_sim - le_sim).abs() < 1e-5, "dims={dims}: le_sim={le_sim}");

            for mode in [Quantization::Sq8, Quantization::Sq4, Quantization::F16, Quantization::F32] {
                let qa = QuantVec::from_f32(&a, mode);
                let qb = QuantVec::from_f32(&b, mode);
                let mut ba = Vec::new();
                let mut bb = Vec::new();
                qa.encode(&mut ba);
                qb.encode(&mut bb);
                let mut pa = 0;
                let mut pb = 0;
                let ra = QuantVecRef::decode(&ba, &mut pa, dims).unwrap();
                let rb = QuantVecRef::decode(&bb, &mut pb, dims).unwrap();
                let d_ref = cosine_distance_quant_ref(ra, rb);
                let d_owned = cosine_distance_quant(&qa, &qb);
                let d_owned_ref = cosine_distance_owned_vs_ref(&qa, rb);
                let d_f32 = cosine_distance_f32(&qa.to_f32(), &qb.to_f32());
                assert_eq!(qa.encoded_len(), ba.len(), "encoded_len mismatch for {mode:?}");
                assert_eq!(ra.to_f32(), qa.to_f32(), "QuantVecRef::to_f32 mismatch for {mode:?}");
                assert!((d_ref - d_owned).abs() < 1e-5, "dims={dims} mode={mode:?}");
                assert!((d_ref - d_owned_ref).abs() < 1e-5, "dims={dims} mode={mode:?}");
                assert!((d_ref - d_f32).abs() < 1e-4, "dims={dims} mode={mode:?}: ref={d_ref} f32={d_f32}");
            }
        }
    }

    #[test]
    fn phase3_quant_edge_cases_extreme_scales_and_corrupt_sq4_decode() {
        // 1. `cosine_similarity_prepared_vs_f32_le`: invalid query, zero target, extreme scales (`1e25`/`1e-25`),
        //    and mismatched lengths (must align from index 0, never index remainder offset!).
        let invalid_q = PreparedQuery::new(&[0.0, 0.0, 0.0, 0.0]);
        assert!(!invalid_q.valid);
        let one_le: Vec<u8> = [1.0f32; 4].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_eq!(cosine_similarity_prepared_vs_f32_le(&invalid_q, &one_le), 0.0);

        let pq = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0]);
        let zero_le: Vec<u8> = [0.0f32; 4].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert_eq!(cosine_similarity_prepared_vs_f32_le(&pq, &zero_le), 0.0);
        let huge_le: Vec<u8> = [1e25f32, 0.0, 0.0, 0.0].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert!((cosine_similarity_prepared_vs_f32_le(&pq, &huge_le) - 1.0).abs() < 1e-5);
        let tiny_le: Vec<u8> = [1e-25f32, 0.0, 0.0, 0.0].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert!((cosine_similarity_prepared_vs_f32_le(&pq, &tiny_le) - 1.0).abs() < 1e-5);

        // Mismatched dimensions MUST panic loudly across every similarity/distance kernel (never silently truncate)!
        let q10 = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]);
        let b2_le: Vec<u8> = [1.0f32, 0.0].iter().flat_map(|v| v.to_le_bytes()).collect();
        assert!(std::panic::catch_unwind(|| cosine_similarity_prepared_vs_f32_le(&q10, &b2_le)).is_err());
        assert!(std::panic::catch_unwind(|| cosine_similarity_f32(&[1.0, 0.0, 0.0], &[1.0, 0.0])).is_err());
        let qv2 = QuantVec::from_f32(&[1.0, 0.0], Quantization::Sq8);
        let qv4 = QuantVec::from_f32(&[1.0, 0.0, 0.0, 0.0], Quantization::Sq8);
        assert!(std::panic::catch_unwind(|| cosine_distance_quant(&qv2, &qv4)).is_err());
        assert!(std::panic::catch_unwind(|| cosine_distance_query_vs_quant(&[1.0, 0.0, 0.0], 1.0, &qv2)).is_err());
        let sq8_2 = QuantVecRef::Sq8 { min: 0.0, scale: 1.0, data: &[1, 0] };
        let sq8_4 = QuantVecRef::Sq8 { min: 0.0, scale: 1.0, data: &[1, 0, 0, 0] };
        assert!(std::panic::catch_unwind(|| cosine_distance_prepared_vs_quant_ref(&q10, sq8_2)).is_err());
        assert!(std::panic::catch_unwind(|| cosine_distance_quant_ref(sq8_2, sq8_4)).is_err());
        assert!(std::panic::catch_unwind(|| cosine_distance_owned_vs_ref(&qv4, sq8_2)).is_err());

        // 2. SQ4 constant non-zero vector, zero vector, and non-finite sanitization (including F32).
        let const_v = [1.0f32; 4];
        let q4_const = QuantVec::from_f32(&const_v, Quantization::Sq4);
        let mut buf_c = Vec::new();
        q4_const.encode(&mut buf_c);
        let mut pc = 0;
        let rc = QuantVecRef::decode(&buf_c, &mut pc, 4).unwrap();
        assert!((cosine_distance_prepared_vs_quant_ref(&PreparedQuery::new(&const_v), rc)).abs() < 1e-5);
        assert_eq!(cosine_distance_prepared_vs_quant_ref(&invalid_q, rc), 1.0);

        let q4_zero = QuantVec::from_f32(&[0.0; 4], Quantization::Sq4);
        let mut buf_z = Vec::new();
        q4_zero.encode(&mut buf_z);
        let mut pz = 0;
        let rz = QuantVecRef::decode(&buf_z, &mut pz, 4).unwrap();
        assert_eq!(cosine_distance_prepared_vs_quant_ref(&PreparedQuery::new(&const_v), rz), 1.0);

        let q4_nan = QuantVec::from_f32(&[f32::NAN, 1.0, 0.0, 0.0], Quantization::Sq4);
        assert_eq!(q4_nan.to_f32(), vec![0.0; 4]);
        let q32_nan = QuantVec::from_f32(&[f32::NAN, 1.0, f32::INFINITY, 2.0], Quantization::F32);
        assert_eq!(q32_nan.to_f32(), vec![0.0; 4]);

        // 3. `QuantVecRef::decode` SQ4 corruption checks: truncated, NaN min, negative scale, dims mismatch.
        let mut pos = 0;
        assert_eq!(QuantVecRef::decode(&buf_c[..5], &mut pos, 4).unwrap_err().code, ErrorCode::Corrupted);
        let mut bad_min = buf_c.clone();
        bad_min[1..5].copy_from_slice(&f32::NAN.to_le_bytes());
        pos = 0;
        assert_eq!(QuantVecRef::decode(&bad_min, &mut pos, 4).unwrap_err().code, ErrorCode::Corrupted);
        let mut bad_scale = buf_c.clone();
        bad_scale[5..9].copy_from_slice(&(-1.0f32).to_le_bytes());
        pos = 0;
        assert_eq!(QuantVecRef::decode(&bad_scale, &mut pos, 4).unwrap_err().code, ErrorCode::Corrupted);
        pos = 0;
        assert_eq!(QuantVecRef::decode(&buf_c, &mut pos, 5).unwrap_err().code, ErrorCode::Corrupted);

        // 4. Odd-dim SQ4 (11 dims = 1 full octet + 3 tail dims), `dims()`, `sq4_vs_sq4_distance`,
        //    non-unit SQ8 norm, zero F16/Sq8, and `finish_quant_pair_distance` degenerate bounds!
        //    Set `v11_a[10] = -5.0` (the minimum element, so `unit[10] - min == 0.0`), killing `* -> +` at line 186!
        let v11_a = [1.0f32, -2.0, 3.0, -4.0, 5.0, -1.0, 2.0, -3.0, 4.0, 6.0, -5.0];
        let v11_b = [6.0f32, 1.0, -2.0, 3.0, -4.0, 5.0, 1.0, 2.0, -3.0, -4.0, 5.0];
        let qa = QuantVec::from_f32(&v11_a, Quantization::Sq4);
        let qb = QuantVec::from_f32(&v11_b, Quantization::Sq4);
        assert_eq!(qa.dims(), 11);
        assert_eq!(QuantVec::from_f32(&[], Quantization::Sq4).dims(), 0);
        assert_eq!(qa.to_f32().len(), 11);
        assert!(qa.to_f32()[10] < -0.3, "odd minimum tail dim must quantize negative, got {}", qa.to_f32()[10]);

        let pq11 = PreparedQuery::new(&v11_a);
        let mut ba = Vec::new();
        qa.encode(&mut ba);
        let mut pa = 0;
        let ra = QuantVecRef::decode(&ba, &mut pa, 11).unwrap();
        let d_self_sq4 = cosine_distance_prepared_vs_quant_ref(&pq11, ra);
        assert!(d_self_sq4 < 0.05, "11-dim SQ4 self distance should be ~0, got {d_self_sq4}");
        // Compare `pq11` vs distinct `qb` (kills `* -> +` in SQ4 tail loop at line 701!).
        let mut bb = Vec::new();
        qb.encode(&mut bb);
        let mut pb = 0;
        let rb = QuantVecRef::decode(&bb, &mut pb, 11).unwrap();
        let d_ab_sq4 = cosine_distance_prepared_vs_quant_ref(&pq11, rb);
        let d_ab_exact = cosine_distance_f32(&v11_a, &qb.to_f32());
        assert!((d_ab_sq4 - d_ab_exact).abs() < 1e-4, "11-dim SQ4 cross distance mismatch: {d_ab_sq4} vs {d_ab_exact}");

        // Direct `sq4_vs_sq4_distance` on 11 dims AND odd `dims = 1` with non-zero high nibble (kills `< -> <=` at 945!).
        let d_pair_exact = cosine_distance_f32(&qa.to_f32(), &qb.to_f32());
        let (QuantVec::Sq4 { min: ma, scale: sa, data: da, .. }, QuantVec::Sq4 { min: mb, scale: sb, data: db, .. }) =
            (&qa, &qb)
        else {
            unreachable!()
        };
        let d_pair_sq4 = sq4_vs_sq4_distance(*ma, *sa, da, *mb, *sb, db, 11);
        assert!(
            (d_pair_sq4 - d_pair_exact).abs() < 1e-4,
            "sq4_vs_sq4_distance mismatch: {d_pair_sq4} vs {d_pair_exact}"
        );
        assert!(sq4_vs_sq4_distance(0.0, 1.0, &[0xF1], 0.0, 1.0, &[0x1F], 1).abs() < 1e-5);

        // Non-collinear non-unit SQ8 target (`dot = 2, nt = 8`) kills `/` -> `*`/`%` at line 652!
        let sq8_diag = QuantVecRef::Sq8 { min: 0.0, scale: 2.0, data: &[1, 1, 0, 0] };
        let d_sq8_diag = cosine_distance_prepared_vs_quant_ref(&pq, sq8_diag);
        assert!(
            (d_sq8_diag - (1.0 - std::f32::consts::FRAC_1_SQRT_2)).abs() < 1e-4,
            "non-unit diagonal SQ8 distance mismatch: {d_sq8_diag}"
        );
        let sq8_zero = QuantVecRef::Sq8 { min: 0.0, scale: 0.0, data: &[0, 0, 0, 0] };
        assert_eq!(cosine_distance_prepared_vs_quant_ref(&pq, sq8_zero), 1.0);

        // Zero F16 target (ref & owned) + non-zero query with invalid `q_norm` (`0.0` and `Inf`, kills 757 `|| -> &&`)!
        let f16_zero_bytes = [0u8; 8];
        assert_eq!(
            cosine_distance_prepared_vs_quant_ref(&pq, QuantVecRef::F16 { dims: 4, raw_le: &f16_zero_bytes }),
            1.0
        );
        let q_f16_zero = QuantVec::F16(vec![0u16; 4]);
        let q_sq8_unit = QuantVec::from_f32(&[1.0, 0.0, 0.0, 0.0], Quantization::Sq8);
        assert_eq!(cosine_distance_query_vs_quant(&[1.0, 0.0, 0.0, 0.0], 1.0, &q_f16_zero), 1.0);
        assert_eq!(cosine_distance_query_vs_quant(&[1.0, 0.0, 0.0, 0.0], 0.0, &q_sq8_unit), 1.0);
        assert_eq!(cosine_distance_query_vs_quant(&[1.0, 0.0, 0.0, 0.0], f64::INFINITY, &q_sq8_unit), 1.0);

        // Direct `finish_quant_pair_distance` zero/non-finite/underflow guards (kills lines 957 & 961)!
        assert_eq!(finish_quant_pair_distance(4, 0.0, 0.0, 1.0, 0.0, 0, 0, 0, 0, 0), 1.0);
        assert_eq!(finish_quant_pair_distance(4, 1.0, 0.0, 0.0, 0.0, 0, 0, 0, 0, 0), 1.0);
        assert_eq!(finish_quant_pair_distance(4, f32::INFINITY, 0.0, 1.0, 0.0, 0, 0, 0, 0, 0), 1.0);
        assert_eq!(finish_quant_pair_distance(4, 1.0, 0.0, f32::INFINITY, 0.0, 0, 0, 0, 0, 0), 1.0);
        assert_eq!(finish_quant_pair_distance(4, 1e-200_f64 as f32, 0.0, 1e-200_f64 as f32, 0.0, 0, 0, 0, 0, 0), 1.0);

        // 5. Cosine similarity with mixed magnitudes, zero and infinite inputs.
        let ones8 = [1.0f32; 8];
        let tiny8 = [1e-25f32; 8];
        let zeros8 = [0.0f32; 8];
        let inf8 = [f32::INFINITY; 8];
        assert!((cosine_similarity_f32(&ones8, &tiny8) - 1.0).abs() < 1e-5);
        assert!((cosine_similarity_f32(&tiny8, &ones8) - 1.0).abs() < 1e-5);
        assert_eq!(cosine_similarity_f32(&zeros8, &ones8), 0.0);
        assert_eq!(cosine_similarity_f32(&ones8, &zeros8), 0.0);
        assert_eq!(cosine_similarity_f32(&inf8, &ones8), 0.0);
        assert_eq!(cosine_similarity_f32(&ones8, &inf8), 0.0);
        assert!((cosine_similarity_f32(&[f32::MAX; 8], &[f32::MAX; 8]) - 1.0).abs() < 1e-5);
        assert!((cosine_similarity_f32(&[f32::from_bits(1); 8], &[f32::from_bits(1); 8]) - 1.0).abs() < 1e-5);

        // Prepared queries also use the f64 fallback at extreme scales.
        let pq8 = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]);
        let to_le = |xs: &[f32]| xs.iter().flat_map(|x| x.to_le_bytes()).collect::<Vec<u8>>();
        assert_eq!(cosine_similarity_prepared_vs_f32_le(&pq8, &to_le(&zeros8)), 0.0);
        assert_eq!(cosine_similarity_prepared_vs_f32_le(&pq8, &to_le(&inf8)), 0.0);
        let neg_huge = [-1e25f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        assert!((cosine_similarity_prepared_vs_f32_le(&pq8, &to_le(&neg_huge)) + 1.0).abs() < 1e-5);
        let diag_huge = [1e25f32, 1e25, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let sim_diag = cosine_similarity_prepared_vs_f32_le(&pq8, &to_le(&diag_huge));
        assert!(
            (sim_diag - std::f32::consts::FRAC_1_SQRT_2).abs() < 1e-4,
            "expected ~0.7071 for diagonal extreme vector, got {sim_diag}"
        );

        // Compare the fast paths against the reference results.
        // 9-dim remainder-dominant vectors keep `na_s`/`nb_s` positive even if chunk `+=` mutates to `-=`,
        // causing the fast path to return the wrong cosine instead of falling back to f64!
        let rem_dom = [1.0f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 2.0];
        let rem_only = [0.0f32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 2.0];
        let expected_rem = (4.0f64 / 20.0f64.sqrt()) as f32;
        assert!(
            (cosine_similarity_f32(&rem_dom, &rem_only) - expected_rem).abs() < 1e-5,
            "9-dim remainder-dominant a must not subtract chunk norm"
        );
        assert!(
            (cosine_similarity_f32(&rem_only, &rem_dom) - expected_rem).abs() < 1e-5,
            "9-dim remainder-dominant b must not subtract chunk norm"
        );
        let pq9 = PreparedQuery::new(&rem_only);
        assert!(
            (cosine_similarity_prepared_vs_f32_le(&pq9, &to_le(&rem_dom)) - expected_rem).abs() < 1e-5,
            "prepared 9-dim remainder-dominant target must not subtract chunk norm"
        );

        // Large-scale catastrophic f32 cancellation (`na_s = nb_s = 2e30 > 1e20`, ratio `1e-8 < 2^-24`):
        // fast path cancels `(1e30 + 1e22) - 1e30 == 0.0` (and `(1e15 + 1e7) - 1e15 == 0.0`) in f32,
        // whereas exact f64 yields `5e-9`!
        let cancel_a = [1e15f32, 1e11, 1e15, 0.0, 0.0, 0.0, 0.0, 0.0];
        let cancel_b = [1e15f32, 1e11, -1e15, 0.0, 0.0, 0.0, 0.0, 0.0];
        let sim_cancel = cosine_similarity_f32(&cancel_a, &cancel_b);
        assert!((sim_cancel - 5e-9).abs() < 1e-10, "large norm (> 1e20) must use exact f64 fallback, got {sim_cancel}");
        // Asymmetric large norms (`na_s > 1e20` only, and `nb_s > 1e20` only) kill both `< 1e20 -> >` sites!
        let small_b = [1.0f32, 1e-4, -1.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let sim_cancel_a_only = cosine_similarity_f32(&cancel_a, &small_b);
        assert!(
            (sim_cancel_a_only - 5e-9).abs() < 1e-10,
            "large na_s (> 1e20) alone must use exact f64 fallback, got {sim_cancel_a_only}"
        );
        let sim_cancel_b_only = cosine_similarity_f32(&small_b, &cancel_a);
        assert!(
            (sim_cancel_b_only - 5e-9).abs() < 1e-10,
            "large nb_s (> 1e20) alone must use exact f64 fallback, got {sim_cancel_b_only}"
        );
        let pq_small_b = PreparedQuery::new(&small_b);
        let sim_prep_cancel = cosine_similarity_prepared_vs_f32_le(&pq_small_b, &to_le(&cancel_a));
        assert!(
            (sim_prep_cancel - 5e-9).abs() < 1e-10,
            "prepared large nb_s (> 1e20) must use exact f64 fallback, got {sim_prep_cancel}"
        );
    }

    #[test]
    fn f16_exhaustive_all_65536_patterns_and_nonfinite_consistency() {
        // 1. Exact IEEE-754 subnormal values (`exp == 0`, `1 <= mant <= 0x03FF`, both signs):
        //    value == (-1)^sign * mant * 2^-24, and round-trip `f32_to_f16(f16_to_f32(bits)) == bits`.
        assert_eq!(f16_to_f32(0x0001).to_bits(), (2.0f32.powi(-24)).to_bits());
        assert_eq!(f16_to_f32(0x0200).to_bits(), (2.0f32.powi(-15)).to_bits());
        assert_eq!(f16_to_f32(0x03FF).to_bits(), (1023.0f32 * 2.0f32.powi(-24)).to_bits());
        assert_eq!(f16_to_f32(0x8001).to_bits(), (-2.0f32.powi(-24)).to_bits());
        assert_eq!(f16_to_f32(0x83FF).to_bits(), (-1023.0f32 * 2.0f32.powi(-24)).to_bits());

        for bits in 0u16..=u16::MAX {
            let exp = (bits >> 10) & 0x1F;
            let mant = bits & 0x03FF;
            let sign = if (bits & 0x8000) != 0 { -1.0f32 } else { 1.0f32 };
            let val = f16_to_f32(bits);
            if exp == 0x1F && mant != 0 {
                assert!(val.is_nan(), "expected NaN for 0x{bits:04X}, got {val}");
                assert_eq!(
                    val.to_bits(),
                    (((bits as u32) & 0x8000) << 16) | 0x7FC0_0000 | ((mant as u32) << 13),
                    "exact quiet-NaN payload mismatch for 0x{bits:04X}"
                );
                continue;
            }
            if exp == 0x1F {
                assert!(val.is_infinite() && val.signum() == sign, "expected signed Inf for 0x{bits:04X}");
                assert_eq!(f32_to_f16(val), bits);
                continue;
            }
            if exp == 0 && mant == 0 {
                assert_eq!(val.to_bits(), ((bits as u32) & 0x8000) << 16, "signed zero mismatch for 0x{bits:04X}");
                assert_eq!(f32_to_f16(val), bits);
                continue;
            }
            if exp == 0 {
                let expected = sign * (mant as f32) * 2.0f32.powi(-24);
                assert_eq!(val.to_bits(), expected.to_bits(), "subnormal 0x{bits:04X} mismatch: {val} vs {expected}");
            } else {
                let expected = sign * (1.0 + (mant as f32) / 1024.0) * 2.0f32.powi((exp as i32) - 15);
                assert_eq!(val.to_bits(), expected.to_bits(), "normal 0x{bits:04X} mismatch: {val} vs {expected}");
            }
            assert_eq!(f32_to_f16(val), bits, "lossless f16->f32->f16 failed for 0x{bits:04X}");
        }

        // 2. Non-finite input vectors must produce a uniform zero-vector representation across ALL 4 modes
        //    (including `Quantization::F32`, which previously zeroed only the NaN lane and left `[0.0, 1.0]`).
        for bad in [[f32::NAN, 1.0, 0.0, 0.0], [f32::INFINITY, 1.0, 0.0, 0.0], [f32::NEG_INFINITY, 1.0, 0.0, 0.0]] {
            let probe = [0.0f32, 1.0, 0.0, 0.0];
            for mode in [Quantization::Sq8, Quantization::Sq4, Quantization::F16, Quantization::F32] {
                let q = QuantVec::from_f32(&bad, mode);
                assert_eq!(
                    cosine_distance_query_vs_quant(&probe, 1.0, &q),
                    1.0,
                    "non-finite vector in {mode:?} must zero the entire vector (got non-zero similarity)"
                );
            }
        }

        // 3. Exact IEEE-754 round-to-nearest-even boundaries for `f32_to_f16` (subnormal, carry, normal, overflow, NaN):
        let half_min_sub = 2.0f32.powi(-25);
        assert_eq!(f32_to_f16(half_min_sub), 0x0000);
        assert_eq!(f32_to_f16(-half_min_sub), 0x8000);
        assert_eq!(f32_to_f16(f32::from_bits(half_min_sub.to_bits() - 1)), 0x0000);
        assert_eq!(f32_to_f16(f32::from_bits(half_min_sub.to_bits() + 1)), 0x0001);
        assert_eq!(f32_to_f16(1.5 * 2.0f32.powi(-24)), 0x0002);
        assert_eq!(f32_to_f16(-1.5 * 2.0f32.powi(-24)), 0x8002);
        assert_eq!(f32_to_f16(2.5 * 2.0f32.powi(-24)), 0x0002);
        assert_eq!(f32_to_f16(f32::from_bits((2.5 * 2.0f32.powi(-24)).to_bits() + 1)), 0x0003);
        assert_eq!(f32_to_f16(2.0f32.powi(-14) - 2.0f32.powi(-25)), 0x0400);
        assert_eq!(f32_to_f16(2.0f32.powi(-14) - 2.0f32.powi(-24)), 0x03FF);
        assert_eq!(f32_to_f16(1.0 + 2.0f32.powi(-11)), 0x3C00);
        assert_eq!(f32_to_f16(1.0 + 2.0f32.powi(-11) + 2.0f32.powi(-23)), 0x3C01);
        assert_eq!(f32_to_f16(1.0 + 3.0 * 2.0f32.powi(-11)), 0x3C02);
        assert_eq!(f32_to_f16(65504.0 + 15.992_187_5), 0x7BFF);
        assert_eq!(f32_to_f16(65504.0 + 16.0), 0x7C00);
        assert_eq!(f32_to_f16(-(65504.0 + 16.0)), 0xFC00);
        assert_eq!(f32_to_f16(65536.0), 0x7C00);
        assert_eq!(f32_to_f16(-65536.0), 0xFC00);
        assert_eq!(f32_to_f16(100_000.0), 0x7C00);
        assert_eq!(f32_to_f16(f32::NAN), 0x7E00);
        assert_eq!(f32_to_f16(f32::from_bits(0xFFC0_2000)), 0xFE01);
        assert_eq!(f32_to_f16(f32::from_bits(0x7F80_0001)), 0x7E01);
        assert_eq!(f32_to_f16(f32::from_bits(0xFF80_4000)), 0xFE02);
    }
}
