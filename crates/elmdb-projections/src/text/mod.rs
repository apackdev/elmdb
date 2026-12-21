//! Full-Text BM25F projection with Block-Max WAND (BMW) inside a single sub-DB.
//!
//! Table tags inside the index's pooled `SubDbSlot`:
//! - `0x00` -> `TextStats { doc_count: u64, total_weighted_len: u64, field_len_totals: Vec<u64> }`
//! - `0x01 || term_utf8` -> `TermDictEntry { doc_freq: u32, max_weighted_tf: u32, min_weighted_doc_len: u64 }`
//! - `0x02 || term_utf8 || 0x00 || bucket(u64 BE)` -> BP128 fixed-128-doc bitpacked frame (`BlockMaxHeader(18B)` + bitpacked deltas, weighted TFs, weighted doc lengths)
//! - `0x03 || EntityKey(8B BE)` -> bounded-zstd binary `StoredDoc` (exact incremental delta & exhaustive reference)
//! - `0x04 || bucket(u64 BE)` -> compact `(offset: u8, weighted_doc_len: u64)` table for O(1) length lookup
//! - `0x05 || term_utf8 || 0x00 || bucket(u64 BE)` -> `PosBlock` with O(log count) binary-searchable offset directory for zero-zstd phrase verification

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read as _, Seek as _, SeekFrom, Write as _};

use charabia::Tokenize;
use elmdb_engine::{EntityKey, FieldId, PackedRow, SystemDbs, TypeId, read_packed_row, scan_type_keys_in_range};
use elmdb_storage::{KvCursor, KvRead, KvWrite, StorageError, SubDbHandle};
use elmdb_wire::{CanonicalValue, ElmdbError, ErrorCode, Result};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::state::KvMut;

mod codec;
mod maintain;
mod query;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

pub use self::codec::*;
pub use self::maintain::*;
pub use self::query::*;

pub const TAG_STATS: u8 = 0x00;
pub const TAG_DICT: u8 = 0x01;
pub const TAG_BLOCK: u8 = 0x02;
pub const TAG_DOCS: u8 = 0x03;
pub const TAG_LENGTHS: u8 = 0x04;
pub const TAG_POS: u8 = 0x05;

/// Single-sourced sub-DB half-open byte range covering all Text index entries (`TAG_STATS..=TAG_POS`).
pub const RANGE_ALL: (&[u8], &[u8]) = (&[TAG_STATS], &[TAG_POS + 1]);

const DOC_RAW: u8 = 0x00;
const DOC_ZSTD: u8 = 0x01;
const DOC_ZSTD_THRESHOLD: usize = 128;
const MAX_DOC_BYTES: usize = 32 * 1024 * 1024;

/// Position gap inserted between elements of a list-of-string field so phrases never span elements.
pub const ELEMENT_GAP: u32 = 64;
/// Maximum UTF-8 byte length of an indexed term.
pub const MAX_TERM_BYTES: usize = 128;
/// Entities per posting block (`EntityKey >> 7`, 128-entity aligned buckets).
pub const BLOCK_SHIFT: u32 = 7;

const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyzedToken {
    pub term: String,
    pub position: u32,
    pub byte_start: usize,
    pub byte_end: usize,
}

/// Tokenizes text using `charabia` (with camelCase / snake_case splitting and code preservation
/// such as `THR-12` alongside its components).
/// Analyzes `text` for indexing or querying, returning `(tokens, had_oversized)` where
/// `had_oversized` is `true` if any word token exceeded `MAX_TERM_BYTES`.
pub fn analyze_query_terms(text: &str) -> (Vec<AnalyzedToken>, bool) {
    let mut words: Vec<AnalyzedToken> = Vec::new();
    for token in text.tokenize() {
        if !token.is_word() || token.lemma().is_empty() {
            continue;
        }
        words.push(AnalyzedToken {
            term: crate::trigram::fold_case(token.lemma()),
            position: words.len() as u32,
            byte_start: token.byte_start,
            byte_end: token.byte_end,
        });
    }
    let mut had_oversized = false;
    let mut out = Vec::with_capacity(words.len());
    for (idx, w) in words.iter().enumerate() {
        if w.term.len() <= MAX_TERM_BYTES {
            out.push(AnalyzedToken {
                term: w.term.clone(),
                position: w.position,
                byte_start: w.byte_start,
                byte_end: w.byte_end,
            });
        } else {
            had_oversized = true;
        }
        if let Some(next) = words.get(idx + 1)
            && text.get(w.byte_end..next.byte_start) == Some("-")
            && w.term.chars().all(char::is_alphabetic)
            && next.term.chars().all(|c| c.is_ascii_digit())
        {
            let code = format!("{}-{}", w.term, next.term);
            if code.len() <= MAX_TERM_BYTES {
                out.push(AnalyzedToken {
                    term: code,
                    position: w.position,
                    byte_start: w.byte_start,
                    byte_end: next.byte_end,
                });
            }
        }
    }
    (out, had_oversized)
}

pub fn analyze_text(text: &str) -> Vec<AnalyzedToken> {
    analyze_query_terms(text).0
}

/// Single-pass `O(L + S log S)` UTF-8 byte-span to UTF-16 code-unit span mapper for highlights.
/// Eliminates v1's `O(S * L)` quadratic UTF-16 counting loop.
pub fn map_utf8_spans_to_utf16(text: &str, byte_spans: &[(usize, usize)]) -> Vec<(usize, usize)> {
    if byte_spans.is_empty() {
        return Vec::new();
    }
    // Collect all unique boundary byte offsets we need mapped.
    let mut offsets: Vec<usize> = Vec::with_capacity(byte_spans.len() * 2);
    for &(s, e) in byte_spans {
        offsets.push(s.min(text.len()));
        offsets.push(e.min(text.len()));
    }
    offsets.sort_unstable();
    offsets.dedup();

    let mut mapped: FxHashMap<usize, usize> = FxHashMap::default();
    mapped.reserve(offsets.len());

    let mut cur_utf16 = 0usize;
    let mut off_idx = 0usize;
    for (byte_pos, ch) in text.char_indices() {
        while off_idx < offsets.len() && offsets[off_idx] <= byte_pos {
            mapped.insert(offsets[off_idx], cur_utf16);
            off_idx += 1;
        }
        cur_utf16 += ch.len_utf16();
    }

    // Offsets after the last character start use the final UTF-16 length, including clamped endpoints.
    byte_spans
        .iter()
        .map(|&(s, e)| {
            let s16 = *mapped.get(&s.min(text.len())).unwrap_or(&cur_utf16);
            let e16 = *mapped.get(&e.min(text.len())).unwrap_or(&cur_utf16);
            (s16, e16)
        })
        .collect()
}
