//! Unified 8-operator algebraic query IR (`LogicalPlan`) and typed expressions.

use std::collections::BTreeMap;

use elmdb_engine::{EntityKey, FieldId, FieldMask, IndexId, RelKindId, TypeId};
use elmdb_wire::CanonicalValue;
use serde::{Deserialize, Serialize};

/// Edge traversal / adjacency direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EdgeDir {
    Out,
    In,
    Both,
}

/// Sort direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OrderDir {
    Asc,
    Desc,
}

/// Source set feeding a query plan (Operator #1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceSpec {
    Type { type_id: TypeId, include_trashed: bool },
    Types { type_ids: Vec<TypeId>, include_trashed: bool },
    AllEntities { include_trashed: bool },
    LiteralKeys(Vec<EntityKey>),
}

/// Unified boolean predicate tree (Operator #2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterExpr {
    Eq(FieldId, CanonicalValue),
    Ne(FieldId, CanonicalValue),
    In(FieldId, Vec<CanonicalValue>),
    /// The field holds a list that shows the same IDs as `live`, a list of references. Each reference may be
    /// stored as the bare ID that `bare` has in its place. No index answers this, so a list of a few references
    /// is written as an `In` of every mix instead.
    SameIds {
        field: FieldId,
        live: CanonicalValue,
        bare: CanonicalValue,
    },
    Range {
        field: FieldId,
        low: Option<(CanonicalValue, bool)>,
        high: Option<(CanonicalValue, bool)>,
    },
    StartsWith(FieldId, String),
    Contains(FieldId, String),
    Regex(FieldId, String),
    IsNull(FieldId),
    IsPresent(FieldId),
    /// The entity is of one of these types, in ascending order. A type never changes, so no write affects this.
    OfTypes(Vec<TypeId>),
    HasLink {
        rel_kinds: Vec<RelKindId>,
        dir: EdgeDir,
        target: Option<EntityKey>,
    },
    And(Vec<FilterExpr>),
    Or(Vec<FilterExpr>),
    Not(Box<FilterExpr>),
}

/// Hybrid score fusion method.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FuseMethod {
    /// Default scale-invariant Reciprocal Rank Fusion: `Σ weight_i / (k + rank_i)` (default `k = 60.0`).
    Rrf { k: f64 },
    /// Min-max `[0, 1]` normalization per signal before weighted sum (guards `max == min`).
    LinearNormalized,
}

impl Default for FuseMethod {
    fn default() -> Self {
        Self::Rrf { k: 60.0 }
    }
}

/// Scoring / ranking signal (Operator #3).
#[derive(Debug, Clone, PartialEq)]
pub enum ScoreSpec {
    Bm25f {
        index_id: IndexId,
        query: String,
        require_all: bool,
        prefix: bool,
        phrase: Option<Vec<String>>,
        top_k: Option<usize>,
    },
    VectorNear {
        index_id: IndexId,
        vector: Vec<f32>,
        top_k: usize,
    },
    VectorLike {
        index_id: IndexId,
        seed: EntityKey,
        top_k: usize,
    },
    RankIndex {
        index_id: IndexId,
    },
    FuzzyLabel {
        field: FieldId,
        query: String,
        max_distance: u8,
    },
    RecencyDecay {
        field: FieldId,
        now_ms: i64,
        half_life_ms: f64,
    },
    Fuse {
        inputs: Vec<(ScoreSpec, f64)>,
        method: FuseMethod,
    },
}

/// Graph traversal step (Operator #4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TraverseSpec {
    Hops { rel_kinds: Vec<RelKindId>, dir: EdgeDir, min_hops: u32, max_hops: u32 },
    ShortestPath { rel_kinds: Vec<RelKindId>, dir: EdgeDir, target: EntityKey, max_hops: u32 },
}

/// Deterministic graph analytics step (Operator #5).
#[derive(Debug, Clone, PartialEq)]
pub enum GraphAnalyzeSpec {
    Ppr {
        rel_kinds: Vec<RelKindId>,
        weighted: bool,
        seeds: Vec<(EntityKey, f64)>,
        damping: f64,
        iterations: u32,
        tolerance: f64,
    },
    WeakComponents {
        rel_kinds: Vec<RelKindId>,
    },
    Scc {
        rel_kinds: Vec<RelKindId>,
    },
    TopoSort {
        rel_kinds: Vec<RelKindId>,
    },
    Leiden {
        rel_kinds: Vec<RelKindId>,
        weighted: bool,
        resolution: f64,
        seed: u64,
        iterations: u32,
    },
    Jaccard {
        rel_kinds: Vec<RelKindId>,
        dir: EdgeDir,
        seed: EntityKey,
        top_k: usize,
    },
    AdamicAdar {
        rel_kinds: Vec<RelKindId>,
        dir: EdgeDir,
        seed: EntityKey,
        top_k: usize,
    },
}

/// Ordering criterion for `OrderSlice` (Operator #7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderSpec {
    /// Preserve the upstream order, including repeated IDs and graph path positions.
    Input,
    EntityKey(OrderDir),
    ExternalId(OrderDir),
    Score(OrderDir),
    Field {
        field: FieldId,
        dir: OrderDir,
        locale: Option<String>,
    },
}

/// Pagination cursor for `OrderSlice`: keyset cursor or 0-based positional offset.
#[derive(Debug, Clone, PartialEq)]
pub enum Cursor {
    EntityKey(EntityKey),
    Score {
        score: f64,
        key: EntityKey,
    },
    Field {
        value: CanonicalValue,
        key: EntityKey,
    },
    /// 0-based positional offset accelerated in O(log N) via `KvRead::rank` + `KvRead::select`
    /// on counted B-trees (Value/Order/Type indexes).
    Offset(u64),
    /// A keyset boundary split across pages of a literal multiset. The ordinal
    /// counts occurrences already emitted at exactly this boundary.
    Occurrence {
        boundary: Box<Cursor>,
        ordinal: u64,
    },
}

/// Terminal output projection / aggregation (Operator #8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalSpec {
    Ids,
    Rows {
        fields: Option<FieldMask>,
        /// Optional UTF-8 byte-prefix truncation per string field (e.g. `text -> 256`).
        /// Served directly from covering `DeferredWithPreview` entries with zero primary row gets
        /// whenever the index's preview covers the requested byte cap.
        preview_fields: BTreeMap<FieldId, u16>,
    },
    Hits {
        fields: Option<FieldMask>,
        highlights: bool,
    },
    Count,
    Exists,
    Sum(FieldId),
    MinMax(FieldId),
    GroupBy {
        field: FieldId,
        counts_only: bool,
    },
    Degrees {
        rel_kinds: Vec<RelKindId>,
        dir: EdgeDir,
    },
}

/// The 8 orthogonal algebraic logical operators.
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalNode {
    /// #1 Source
    Source(SourceSpec),
    /// #2 Filter
    Filter { input: Box<LogicalNode>, expr: FilterExpr },
    /// #3 Score
    Score { input: Box<LogicalNode>, spec: ScoreSpec },
    /// #4 Traverse
    Traverse { input: Box<LogicalNode>, spec: TraverseSpec },
    /// #5 GraphAnalyze
    GraphAnalyze { input: Box<LogicalNode>, spec: GraphAnalyzeSpec },
    /// #6 Distinct
    Distinct { input: Box<LogicalNode> },
    /// #7 OrderSlice (`limit` is `u64`, never `f64`!)
    OrderSlice { input: Box<LogicalNode>, order: OrderSpec, after: Option<Cursor>, limit: Option<u64> },
    /// #8 Terminal
    Terminal { input: Box<LogicalNode>, terminal: TerminalSpec },
}

/// Top-level compiled query plan.
#[derive(Debug, Clone, PartialEq)]
pub struct LogicalPlan {
    pub root: LogicalNode,
    /// Identity of the logical input to the final slice, before external
    /// names are resolved against a snapshot. Ignored during execution.
    pub cursor_identity: Option<[u8; 32]>,
}

/// How many rows a page skips before its first.
pub(crate) fn offset_of(after: Option<&Cursor>) -> u64 {
    match after {
        Some(Cursor::Offset(rows)) => *rows,
        _ => 0,
    }
}

impl LogicalPlan {
    pub fn new(root: LogicalNode) -> Self {
        Self { root, cursor_identity: None }
    }
}
