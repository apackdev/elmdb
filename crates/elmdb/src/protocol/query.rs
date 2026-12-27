use super::*;

// ---------------------------------------------------------------------------
// Boundary Query Spec (string-named JSON -> parsed integer-ID `LogicalPlan`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum QuerySource {
    Type {
        type_name: String,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        include_trashed: bool,
    },
    Types {
        type_names: Vec<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        include_trashed: bool,
    },
    AllEntities {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        include_trashed: bool,
    },
    Ids {
        ids: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(tag = "op", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum QueryFilter {
    Eq {
        field: String,
        #[cfg_attr(feature = "codegen", ts(type = "unknown"))]
        value: serde_json::Value,
    },
    Ne {
        field: String,
        #[cfg_attr(feature = "codegen", ts(type = "unknown"))]
        value: serde_json::Value,
    },
    In {
        field: String,
        #[cfg_attr(feature = "codegen", ts(type = "Array<unknown>"))]
        values: Vec<serde_json::Value>,
    },
    Range {
        field: String,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional, type = "[unknown, boolean] | null"))]
        low: Option<(serde_json::Value, bool)>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional, type = "[unknown, boolean] | null"))]
        high: Option<(serde_json::Value, bool)>,
    },
    StartsWith {
        field: String,
        prefix: String,
    },
    Contains {
        field: String,
        needle: String,
    },
    Regex {
        field: String,
        pattern: String,
    },
    IsNull {
        field: String,
    },
    IsPresent {
        field: String,
    },
    HasLink {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
        dir: String,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        target_id: Option<String>,
    },
    And {
        filters: Vec<QueryFilter>,
    },
    Or {
        filters: Vec<QueryFilter>,
    },
    Not {
        filter: Box<QueryFilter>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum QueryScore {
    Bm25f {
        index: String,
        query: String,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        require_all: bool,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        prefix: bool,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        phrase: Option<Vec<String>>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        top_k: Option<usize>,
    },
    VectorNear {
        index: String,
        vector: Vec<f32>,
        top_k: usize,
    },
    VectorLike {
        index: String,
        seed_id: String,
        top_k: usize,
    },
    RankIndex {
        index: String,
    },
    FuzzyLabel {
        field: String,
        query: String,
        #[cfg_attr(feature = "codegen", ts(type = "0 | 1 | 2"))]
        max_distance: u8,
    },
    RecencyDecay {
        field: String,
        now_ms: i64,
        half_life_ms: f64,
    },
    Fuse {
        inputs: Vec<(QueryScore, f64)>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<String>", optional))]
        method: String,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        rrf_k: Option<f64>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum QueryStep {
    Filter {
        expr: QueryFilter,
    },
    /// Keeps the entities of these types. Up to the next traversal, a name of a field or an index is one of theirs.
    OfTypes {
        type_names: Vec<String>,
    },
    Score {
        spec: QueryScore,
    },
    Hops {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
        dir: String,
        min_hops: u32,
        max_hops: u32,
    },
    ShortestPath {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
        dir: String,
        target_id: String,
        max_hops: u32,
    },
    #[serde(deserialize_with = "no_other_keys")]
    Distinct,
    OrderSlice {
        by: String,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        field: Option<String>,
        dir: String,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        locale: Option<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        after_cursor: Option<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        after_id: Option<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        after_score: Option<f64>,
        /// `Some(Null)` if the row that the page continues after has no value.
        #[serde(default, deserialize_with = "given_value", skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "codegen", ts(optional, type = "unknown | null"))]
        after_value: Option<serde_json::Value>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        offset: Option<u64>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        limit: Option<u64>,
    },
    GraphPpr {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        weighted: bool,
        seeds: Vec<(String, f64)>,
        damping: f64,
        iterations: u32,
        tolerance: f64,
    },
    GraphWeakComponents {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
    },
    GraphScc {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
    },
    GraphTopoSort {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
    },
    GraphLeiden {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        weighted: bool,
        resolution: f64,
        seed: u64,
        iterations: u32,
    },
    GraphJaccard {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
        dir: String,
        seed_id: String,
        top_k: usize,
    },
    GraphAdamicAdar {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
        dir: String,
        seed_id: String,
        top_k: usize,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
pub enum QueryTerminal {
    #[serde(deserialize_with = "no_other_keys")]
    Ids,
    Rows {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        fields: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[cfg_attr(feature = "codegen", ts(as = "Option<BTreeMap<String, u16>>", optional))]
        preview_fields: BTreeMap<String, u16>,
    },
    // Validate the caller's projection against the executing schema, but
    // keep all row fields available until the local predicate has run.
    RowsForLocalFilter {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        fields: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        #[cfg_attr(feature = "codegen", ts(as = "Option<BTreeMap<String, u16>>", optional))]
        preview_fields: BTreeMap<String, u16>,
    },
    Hits {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(optional))]
        fields: Option<Vec<String>>,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        highlights: bool,
    },
    #[serde(deserialize_with = "no_other_keys")]
    Count,
    #[serde(deserialize_with = "no_other_keys")]
    Exists,
    Sum {
        field: String,
    },
    MinMax {
        field: String,
    },
    GroupBy {
        field: String,
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
        counts_only: bool,
    },
    Degrees {
        #[serde(default)]
        #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<String>>", optional))]
        rel_kinds: Vec<String>,
        dir: String,
    },
}

/// Complete string-named query specification sent across FFI / JSON boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QuerySpec {
    pub source: QuerySource,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<Vec<QueryStep>>", optional))]
    pub steps: Vec<QueryStep>,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub terminal: Option<QueryTerminal>,
    #[serde(default)]
    #[cfg_attr(feature = "codegen", ts(as = "Option<bool>", optional))]
    pub explain: bool,
}

/// Single UTF-16 code-unit highlight span `(element_index, utf16_start, utf16_end)`.
pub type HighlightSpan = (u32, usize, usize);
/// Per-field UTF-16 search highlight spans map.
pub type SearchHighlights = BTreeMap<String, Vec<HighlightSpan>>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(rename_all = "camelCase")]
pub struct Hit {
    pub id: String,
    pub score: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub row: Option<Box<Row>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(optional, type = "Record<string, Array<[number, number, number]>>"))]
    pub highlights: Option<Box<SearchHighlights>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[serde(tag = "kind", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum QueryAnswerBody {
    Ids {
        ids: Vec<String>,
    },
    Rows {
        rows: Vec<Row>,
    },
    Hits {
        hits: Vec<Hit>,
    },
    Count {
        count: u64,
    },
    Exists {
        exists: bool,
    },
    Sum {
        sum: f64,
    },
    MinMax {
        #[cfg_attr(feature = "codegen", ts(type = "unknown | null"))]
        min: Option<serde_json::Value>,
        #[cfg_attr(feature = "codegen", ts(type = "unknown | null"))]
        max: Option<serde_json::Value>,
    },
    GroupCounts {
        #[cfg_attr(feature = "codegen", ts(type = "Array<[unknown, number]>"))]
        groups: Vec<(serde_json::Value, u64)>,
    },
    Groups {
        #[cfg_attr(feature = "codegen", ts(type = "Array<[unknown, Array<string>]>"))]
        groups: Vec<(serde_json::Value, Vec<String>)>,
    },
    Degrees {
        degrees: Vec<(String, u64)>,
    },
    GraphGroups {
        groups: Vec<Vec<String>>,
    },
    GraphTopo {
        order: Vec<String>,
        cycles: u32,
    },
    GraphPpr {
        scores: Vec<Hit>,
        converged: bool,
        iterations: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "codegen", derive(TS))]
#[cfg_attr(feature = "codegen", ts(export))]
#[serde(rename_all = "camelCase")]
pub struct QueryAnswer {
    #[serde(flatten)]
    pub body: QueryAnswerBody,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(type = "unknown | null"))]
    pub explain: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "codegen", ts(optional))]
    pub next_cursor: Option<String>,
}

/// Keeps a null that is given apart from a key that is absent.
fn given_value<'de, D: serde::Deserializer<'de>>(value: D) -> std::result::Result<Option<serde_json::Value>, D::Error> {
    serde_json::Value::deserialize(value).map(Some)
}

/// Lossless query specification paired with positional canonical literal values
/// (populated by binary/N-API callers so `Date`/`Uint8Array`/`BigInt` never flatten through JSON).
#[derive(Debug, Clone, PartialEq)]
pub struct CanonicalQuerySpec {
    pub spec: QuerySpec,
    /// Empty, or one for each value of the filters and each `after_value` of `spec`, nulls included.
    pub literals: Vec<CanonicalValue>,
}

impl CanonicalQuerySpec {
    pub fn from_json_spec(spec: QuerySpec) -> Self {
        Self { spec, literals: Vec::new() }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CanonicalHit {
    pub id: String,
    pub score: f64,
    pub row: Option<Box<CanonicalRow>>,
    pub highlights: Option<Box<SearchHighlights>>,
}

impl CanonicalHit {
    pub fn into_json(self) -> Hit {
        Hit {
            id: self.id,
            score: self.score,
            row: self.row.map(|r| Box::new(r.into_json())),
            highlights: self.highlights,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum CanonicalQueryAnswerBody {
    Ids { ids: Vec<String> },
    Rows { rows: Vec<CanonicalRow> },
    Hits { hits: Vec<CanonicalHit> },
    Count { count: u64 },
    Exists { exists: bool },
    Sum { sum: f64 },
    MinMax { min: Option<CanonicalValue>, max: Option<CanonicalValue> },
    GroupCounts { groups: Vec<(CanonicalValue, u64)> },
    Groups { groups: Vec<(CanonicalValue, Vec<String>)> },
    Degrees { degrees: Vec<(String, u64)> },
    GraphGroups { groups: Vec<Vec<String>> },
    GraphTopo { order: Vec<String>, cycles: u32 },
    GraphPpr { scores: Vec<CanonicalHit>, converged: bool, iterations: u32 },
}

#[derive(Debug, Clone, PartialEq)]
pub struct CanonicalQueryAnswer {
    pub body: CanonicalQueryAnswerBody,
    pub explain: Option<serde_json::Value>,
    pub next_cursor: Option<String>,
}

impl CanonicalQueryAnswer {
    pub fn into_json(self) -> QueryAnswer {
        let body = match self.body {
            CanonicalQueryAnswerBody::Ids { ids } => QueryAnswerBody::Ids { ids },
            CanonicalQueryAnswerBody::Rows { rows } => {
                QueryAnswerBody::Rows { rows: rows.into_iter().map(CanonicalRow::into_json).collect() }
            }
            CanonicalQueryAnswerBody::Hits { hits } => {
                QueryAnswerBody::Hits { hits: hits.into_iter().map(CanonicalHit::into_json).collect() }
            }
            CanonicalQueryAnswerBody::Count { count } => QueryAnswerBody::Count { count },
            CanonicalQueryAnswerBody::Exists { exists } => QueryAnswerBody::Exists { exists },
            CanonicalQueryAnswerBody::Sum { sum } => QueryAnswerBody::Sum { sum },
            CanonicalQueryAnswerBody::MinMax { min, max } => QueryAnswerBody::MinMax {
                min: min.as_ref().map(canonical_to_json),
                max: max.as_ref().map(canonical_to_json),
            },
            CanonicalQueryAnswerBody::GroupCounts { groups } => QueryAnswerBody::GroupCounts {
                groups: groups.into_iter().map(|(v, c)| (canonical_to_json(&v), c)).collect(),
            },
            CanonicalQueryAnswerBody::Groups { groups } => QueryAnswerBody::Groups {
                groups: groups.into_iter().map(|(v, ids)| (canonical_to_json(&v), ids)).collect(),
            },
            CanonicalQueryAnswerBody::Degrees { degrees } => QueryAnswerBody::Degrees { degrees },
            CanonicalQueryAnswerBody::GraphGroups { groups } => QueryAnswerBody::GraphGroups { groups },
            CanonicalQueryAnswerBody::GraphTopo { order, cycles } => QueryAnswerBody::GraphTopo { order, cycles },
            CanonicalQueryAnswerBody::GraphPpr { scores, converged, iterations } => QueryAnswerBody::GraphPpr {
                scores: scores.into_iter().map(CanonicalHit::into_json).collect(),
                converged,
                iterations,
            },
        };
        QueryAnswer { body, explain: self.explain, next_cursor: self.next_cursor }
    }

    /// Computes a deterministic 128-bit watch dedup digest directly over the canonical binary
    /// representation (`elmdb_wire::encode_value`) without ever serializing `Bytes` as JSON arrays
    /// and while distinguishing `Timestamp` from `Int` and `Bytes` from `Array`.
    pub fn watch_hash_128(&self) -> [u8; 16] {
        use sha2::{Digest, Sha256};

        fn hash_str(h: &mut Sha256, s: &str) {
            h.update((s.len() as u64).to_le_bytes());
            h.update(s.as_bytes());
        }
        fn hash_val(h: &mut Sha256, v: &CanonicalValue) {
            let mut buf = Vec::new();
            elmdb_wire::encode_value(v, &mut buf);
            h.update((buf.len() as u64).to_le_bytes());
            h.update(&buf);
        }
        fn hash_row(h: &mut Sha256, r: &CanonicalRow) {
            hash_str(h, &r.id);
            hash_str(h, &r.type_name);
            h.update([u8::from(r.trashed)]);
            h.update((r.fields.len() as u64).to_le_bytes());
            for (k, v) in &r.fields {
                hash_str(h, k);
                hash_val(h, v);
            }
        }
        fn hash_hit(h: &mut Sha256, hit: &CanonicalHit) {
            hash_str(h, &hit.id);
            let norm_score = if hit.score == 0.0 { 0.0f64 } else { hit.score };
            h.update(norm_score.to_bits().to_le_bytes());
            match &hit.row {
                None => h.update([0u8]),
                Some(r) => {
                    h.update([1u8]);
                    hash_row(h, r);
                }
            }
            match &hit.highlights {
                None => h.update([0u8]),
                Some(hl) => {
                    h.update([1u8]);
                    h.update((hl.len() as u64).to_le_bytes());
                    for (k, spans) in hl.as_ref() {
                        hash_str(h, k);
                        h.update((spans.len() as u64).to_le_bytes());
                        for &(el, s, e) in spans {
                            h.update(el.to_le_bytes());
                            h.update((s as u64).to_le_bytes());
                            h.update((e as u64).to_le_bytes());
                        }
                    }
                }
            }
        }

        let mut h = Sha256::new();
        h.update(b"elmdb-watch-canonical-v1");
        match &self.body {
            CanonicalQueryAnswerBody::Ids { ids } => {
                h.update([1u8]);
                h.update((ids.len() as u64).to_le_bytes());
                for id in ids {
                    hash_str(&mut h, id);
                }
            }
            CanonicalQueryAnswerBody::Rows { rows } => {
                h.update([2u8]);
                h.update((rows.len() as u64).to_le_bytes());
                for r in rows {
                    hash_row(&mut h, r);
                }
            }
            CanonicalQueryAnswerBody::Hits { hits } => {
                h.update([3u8]);
                h.update((hits.len() as u64).to_le_bytes());
                for hit in hits {
                    hash_hit(&mut h, hit);
                }
            }
            CanonicalQueryAnswerBody::Count { count } => {
                h.update([4u8]);
                h.update(count.to_le_bytes());
            }
            CanonicalQueryAnswerBody::Exists { exists } => {
                h.update([5u8]);
                h.update([u8::from(*exists)]);
            }
            CanonicalQueryAnswerBody::Sum { sum } => {
                h.update([6u8]);
                let s = if *sum == 0.0 { 0.0f64 } else { *sum };
                h.update(s.to_bits().to_le_bytes());
            }
            CanonicalQueryAnswerBody::MinMax { min, max } => {
                h.update([7u8]);
                match min {
                    None => h.update([0u8]),
                    Some(v) => {
                        h.update([1u8]);
                        hash_val(&mut h, v);
                    }
                }
                match max {
                    None => h.update([0u8]),
                    Some(v) => {
                        h.update([1u8]);
                        hash_val(&mut h, v);
                    }
                }
            }
            CanonicalQueryAnswerBody::GroupCounts { groups } => {
                h.update([8u8]);
                h.update((groups.len() as u64).to_le_bytes());
                for (v, c) in groups {
                    hash_val(&mut h, v);
                    h.update(c.to_le_bytes());
                }
            }
            CanonicalQueryAnswerBody::Groups { groups } => {
                h.update([9u8]);
                h.update((groups.len() as u64).to_le_bytes());
                for (v, ids) in groups {
                    hash_val(&mut h, v);
                    h.update((ids.len() as u64).to_le_bytes());
                    for id in ids {
                        hash_str(&mut h, id);
                    }
                }
            }
            CanonicalQueryAnswerBody::Degrees { degrees } => {
                h.update([10u8]);
                h.update((degrees.len() as u64).to_le_bytes());
                for (id, d) in degrees {
                    hash_str(&mut h, id);
                    h.update(d.to_le_bytes());
                }
            }
            CanonicalQueryAnswerBody::GraphGroups { groups } => {
                h.update([11u8]);
                h.update((groups.len() as u64).to_le_bytes());
                for g in groups {
                    h.update((g.len() as u64).to_le_bytes());
                    for id in g {
                        hash_str(&mut h, id);
                    }
                }
            }
            CanonicalQueryAnswerBody::GraphTopo { order, cycles } => {
                h.update([12u8]);
                h.update((order.len() as u64).to_le_bytes());
                for id in order {
                    hash_str(&mut h, id);
                }
                h.update(cycles.to_le_bytes());
            }
            CanonicalQueryAnswerBody::GraphPpr { scores, converged, iterations } => {
                h.update([13u8]);
                h.update([u8::from(*converged)]);
                h.update(iterations.to_le_bytes());
                h.update((scores.len() as u64).to_le_bytes());
                for hit in scores {
                    hash_hit(&mut h, hit);
                }
            }
        }
        match &self.next_cursor {
            None => h.update([0u8]),
            Some(c) => {
                h.update([1u8]);
                hash_str(&mut h, c);
            }
        }
        let full = h.finalize();
        let mut out = [0u8; 16];
        out.copy_from_slice(&full[..16]);
        out
    }
}
