//! elmdb's external protocol types (single source of truth for TypeScript `.d.ts` and JSON Schema).
//!
//! Every exported wire/JSON boundary type lives here with `#[derive(Serialize, Deserialize)]`.
//! Raw string-named queries (`QuerySpec`) and schemas (`Schema`) are parsed once into integer-ID
//! `LogicalPlan` / `CompiledSchema` at the boundary ("parse, don't validate").

use std::collections::BTreeMap;

use elmdb_engine::{
    Cardinality, CompiledSchema, EntityKey, FieldId, FieldKind, FieldMask, IndexId, IndexKind, OnDeletePolicy,
    RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType, RelKindId,
    SchemaDiff, StoredEdge, StoredRow,
};
use elmdb_projections::{BuildState, CheckReport as ProjCheckReport, IndexStatus as ProjIndexStatus};
use elmdb_query::{
    Cursor, EdgeDir, ExplainPlan, FilterExpr, FuseMethod, GraphAnalyzeSpec, LogicalNode, LogicalPlan, OrderDir,
    OrderSpec, QueryResult, ScoreSpec, SourceSpec, TerminalSpec, TraverseSpec,
};
use elmdb_wire::{CanonicalValue, ElmdbError, ErrorCode, Result};
#[cfg(feature = "codegen")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
#[cfg(feature = "codegen")]
use ts_rs::TS;

mod coerce;
mod compile;
mod cursor;
mod materialize;
mod query;
mod reports;
mod schema;

#[cfg(test)]
mod query_boundaries;

#[cfg(test)]
#[path = "tests.rs"]
mod stack3_protocol_tests;

use self::coerce::*;
pub use self::coerce::{canonical_to_json, json_to_canonical, parse_edge_dir};
pub(crate) use self::compile::compile_budgeted;
pub use self::compile::{compile_query_spec, compile_query_spec_canonical};
pub(crate) use self::cursor::budgeted_cursor;
use self::cursor::*;
use self::materialize::*;
pub use self::materialize::{
    fuzz_decode_opaque_cursor, fuzz_protocol_coerce_input, fuzz_representative_schema, materialize_query_answer,
    materialize_query_answer_canonical,
};
pub use self::query::*;
pub use self::reports::*;
pub use self::schema::*;

/// Canonical `$id` URL of elmdb's JSON Schema. Its number is 1 until a release has users.
pub const SCHEMA_LANGUAGE: &str = "https://elmdb.dev/schema/1.json";
