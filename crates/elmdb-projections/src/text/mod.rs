//! Full-Text BM25F projection with Block-Max WAND (BMW) inside a single sub-DB.
//!
//! Table tags inside the index's tree:
//! - `0x00` -> `TextStats { doc_count: u64, total_weighted_len: u64, field_len_totals: Vec<u64> }`
//! - `0x01 || term_utf8` -> `TermDictEntry { doc_freq: u32, max_weighted_tf: u32 }`
//! - `0x02 || term_utf8 || 0x00 || bucket(u64 BE)` -> BP128 fixed-128-doc bitpacked frame (`BlockMaxHeader(9B)` + bitpacked deltas and weighted TFs)
//! - `0x03 || EntityKey(8B BE)` -> bounded-zstd binary `StoredDoc` (exact incremental delta & exhaustive reference)
//! - `0x04 || bucket(u64 BE)` -> weighted length of every document in the bucket. Postings do not repeat it, so a
//!   change of one word rewrites this record instead of a block for each word of the document
//! - `0x05 || term_utf8 || 0x00 || bucket(u64 BE)` -> `PosBlock` with O(log count) binary-searchable offset directory for zero-zstd phrase verification.
//!   A position carries the number of words the term covers there, when that is more than one

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read as _, Seek as _, SeekFrom, Write as _};
use std::sync::LazyLock;

use charabia::{Language, Script, Tokenizer, TokenizerBuilder};
use elmdb_engine::{EntityKey, FieldId, PackedRow, SystemDbs, TypeId, read_packed_row, scan_type_keys_in_range};
use elmdb_storage::{KvCursor, KvRead, KvWrite, StorageError, SubDbHandle};
use elmdb_wire::{CanonicalValue, ElmdbError, ErrorCode, Result};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::state::{KvMut, StoredEntry};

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
/// Maximum UTF-8 byte length of an indexed term. A longer word is not indexed, so no search finds it.
pub const MAX_TERM_BYTES: usize = 128;
/// Entities per posting block (`EntityKey >> 7`, 128-entity aligned buckets).
pub const BLOCK_SHIFT: u32 = 7;

const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyzedToken {
    pub term: String,
    pub position: u32,
    /// Word positions the token covers: 1 for a word, more for `thr-12` and for a camelCase word kept whole.
    pub width: u32,
    pub byte_start: usize,
    pub byte_end: usize,
}

/// A word the way the text writes it. `JavaScript` is one written word of two parts.
struct WrittenWord {
    token: AnalyzedToken,
    /// The words charabia splits a camelCase word into. Empty for any other word.
    parts: Vec<AnalyzedToken>,
    /// `thr-12`, when this is the `THR` of `THR-12`.
    code: Option<AnalyzedToken>,
}

/// charabia with one language for every text. By itself it guesses one from all the Arabic letters of a text and reads
/// a word as that language does, so a search for the word alone would look for another term than the text has.
static TOKENIZER: LazyLock<Tokenizer<'static>> = LazyLock::new(|| {
    let mut builder = TokenizerBuilder::<&[u8]>::new();
    builder.allow_list(&[Language::Ara]);
    builder.into_tokenizer()
});

/// Folds what charabia folds only in Persian texts: the digits, and the two forms of yeh and of kaf, which one word can
/// have from different keyboards.
fn fold_persian(term: &str) -> String {
    let fold = |c| match c {
        'ي' => 'ی',
        'ك' => 'ک',
        '۰'..='۹' => (b'0' + (u32::from(c) - u32::from('۰')) as u8) as char,
        c => c,
    };
    term.chars().map(fold).collect()
}

/// charabia's words in `text`, which begins at `at` of a longer one
fn charabia_words(text: &str, at: usize) -> Vec<AnalyzedToken> {
    TOKENIZER
        .tokenize(text)
        // The ellipsis character comes as the word `...`, which three typed dots are not.
        .filter(|token| token.is_word() && !token.lemma().chars().all(|c| c == '.'))
        .map(move |token| AnalyzedToken {
            term: fold_persian(&crate::trigram::fold_case(token.lemma())),
            position: 0,
            width: 1,
            byte_start: at + token.byte_start,
            byte_end: at + token.byte_end,
        })
        .collect()
}

/// charabia's words in `text`, one position each. Words with nothing between them are read as they are by themselves.
///
/// charabia gives a character whose script it doesn't know the script of the one before it, or else after it, however far
/// that is. Digits are such characters, and ligatures and some letters. So it cuts the `3d` of `печать 3d`. Whole
/// alphabets are, too, and give words beside them another script, so that the `café` of `café Երևան` keeps its accent.
fn separate_words(text: &str) -> Vec<AnalyzedToken> {
    let is_unknown = |c: char| Script::from(c) == Script::Other;
    // mutant-skip: replace && with \|\| in separate_words
    // As below: more runs are read by themselves, and give the same words.
    let has_unknown_letters = text.contains(|c: char| c.is_alphabetic() && is_unknown(c));
    let found = charabia_words(text, 0);
    let count = found.len();
    // How many words come before each run that has to be read by itself, how many it is, and where it is in `text`
    let mut runs = Vec::new();
    let mut before = 0;
    for run in found.chunk_by(|prev, next| prev.byte_end == next.byte_start) {
        let bytes = run[0].byte_start..run[run.len() - 1].byte_end;
        let alone = &text[bytes.clone()];
        // mutant-skip: replace && with \|\| in separate_words
        // As below.
        let may_differ = alone.starts_with(is_unknown) || (has_unknown_letters && !alone.is_ascii());
        // A number is the same beside any script.
        // mutant-skip: replace && with \|\| in separate_words
        // mutant-skip: replace < with <= in separate_words
        // To read more runs by themselves takes time and gives the same words.
        if may_differ && alone.len() < text.len() && !alone.bytes().all(|b| b.is_ascii_digit()) {
            runs.push((before, run.len(), bytes));
        }
        before += run.len();
    }
    let mut words = Vec::with_capacity(count);
    let mut found = found.into_iter();
    for (before, len, bytes) in runs {
        let read = count - found.len();
        words.extend(found.by_ref().take(before - read));
        words.extend(charabia_words(&text[bytes.clone()], bytes.start));
        found.by_ref().take(len).for_each(drop);
    }
    words.extend(found);
    for (position, word) in (0..).zip(&mut words) {
        word.position = position;
    }
    words
}

/// Splits `text` into separate words, and joins the parts of a camelCase word again.
///
/// A joined word longer than `MAX_TERM_BYTES` cannot be indexed, so its parts are then words of their own.
/// Only single words may be longer than that in the result.
fn written_words(text: &str) -> Vec<WrittenWord> {
    let words = separate_words(text);
    let mut out = Vec::with_capacity(words.len());
    let mut start = 0;
    for run in words.chunk_by(|prev, next| is_camel_boundary(text, prev, next)) {
        start += run.len();
        let after = words.get(start);
        if run.len() > 1 && run.iter().map(|w| w.term.len()).sum::<usize>() <= MAX_TERM_BYTES {
            let token = AnalyzedToken {
                term: run.iter().map(|w| w.term.as_str()).collect(),
                position: run[0].position,
                width: run.len() as u32,
                byte_start: run[0].byte_start,
                byte_end: run[run.len() - 1].byte_end,
            };
            let code = after.and_then(|next| code_token(text, &token, next));
            out.push(WrittenWord { token, parts: run.to_vec(), code });
        } else {
            for (idx, word) in run.iter().enumerate() {
                let code = run.get(idx + 1).or(after).and_then(|next| code_token(text, word, next));
                out.push(WrittenWord { token: word.clone(), parts: Vec::new(), code });
            }
        }
    }
    out
}

/// Whether `next` continues the word `prev` belongs to, as `Script` does in `JavaScript`.
fn is_camel_boundary(text: &str, prev: &AnalyzedToken, next: &AnalyzedToken) -> bool {
    prev.byte_end == next.byte_start
        && text[next.byte_start..next.byte_end].starts_with(char::is_uppercase)
        && text[prev.byte_start..prev.byte_end]
            .contains(|c: char| c.is_lowercase() || c.is_uppercase() || c.is_numeric())
}

/// The token for a code such as `THR-12`, if `word` and `next` are its two halves.
fn code_token(text: &str, word: &AnalyzedToken, next: &AnalyzedToken) -> Option<AnalyzedToken> {
    let is_code = text.get(word.byte_end..next.byte_start) == Some("-")
        && word.term.chars().all(char::is_alphabetic)
        && next.term.chars().all(|c| c.is_ascii_digit());
    let term = format!("{}-{}", word.term, next.term);
    (is_code && term.len() <= MAX_TERM_BYTES).then_some(AnalyzedToken {
        term,
        position: word.position,
        width: word.width + 1,
        byte_start: word.byte_start,
        byte_end: next.byte_end,
    })
}

/// Lists every term a text index stores for `text`, and whether a word was longer than `MAX_TERM_BYTES`
/// and so has none.
///
/// Terms are charabia's words with case and accents folded. Two kinds of word are stored a second time:
/// - `JavaScript` is `java`, `script` and `javascript`, so it is found by its parts and in any casing.
/// - `THR-12` is `thr`, `12` and `thr-12`.
pub fn analyze_query_terms(text: &str) -> (Vec<AnalyzedToken>, bool) {
    let mut had_oversized = false;
    let mut out = Vec::new();
    let words = written_words(text);
    for (idx, WrittenWord { token, parts, code }) in words.iter().enumerate() {
        if token.term.len() > MAX_TERM_BYTES {
            had_oversized = true;
            continue;
        }
        let Some((first, others)) = parts.split_first() else {
            out.push(token.clone());
            out.extend(code.clone());
            continue;
        };
        out.push(first.clone());
        out.push(token.clone());
        out.extend(code.clone());
        out.extend(others.iter().cloned());
        // `Part-12` also finds `otherPart-12`.
        if let (Some(last), Some(next)) = (others.last(), words.get(idx + 1)) {
            out.extend(code_token(text, last, next.parts.first().unwrap_or(&next.token)));
        }
    }
    (out, had_oversized)
}

pub fn analyze_text(text: &str) -> Vec<AnalyzedToken> {
    analyze_query_terms(text).0
}

/// One word of a search. Equal words count once.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum QueryWord {
    Term(String),
    /// A camelCase word. It matches as written, in any casing, and by its parts: all of them when every word
    /// is required, any of them otherwise. Its score is the better of the two, with `whole` counted once per
    /// part, so that `JavaScript` and `javascript` in a document weigh about the same.
    Compound {
        whole: String,
        parts: Vec<String>,
    },
}

/// The words of a search in a fixed order, and whether one was too long to be indexed.
fn query_words(text: &str) -> (Vec<QueryWord>, bool) {
    let mut had_oversized = false;
    let mut out = Vec::new();
    for WrittenWord { token, parts, code } in written_words(text) {
        if token.term.len() > MAX_TERM_BYTES {
            had_oversized = true;
        } else if parts.is_empty() {
            out.push(QueryWord::Term(token.term));
        } else {
            let mut parts: Vec<String> = parts.into_iter().map(|part| part.term).collect();
            parts.sort();
            parts.dedup();
            out.push(QueryWord::Compound { whole: token.term, parts });
        }
        out.extend(code.map(|code| QueryWord::Term(code.term)));
    }
    // A fixed order makes BM25F's floating-point sum the same for every order of the query's words.
    out.sort();
    out.dedup();
    (out, had_oversized)
}

/// Single-pass `O(L + S log S)` UTF-8 byte-span to UTF-16 code-unit span mapper for highlights.
/// One pass, where counting the UTF-16 units before each span anew would take `O(S * L)`.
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
