#![forbid(unsafe_code)]

//! Clean-room **elmdb v2** unified Rust facade.
//!
//! Composes the 6-layer clean-room engine (`elmdb-storage`, `elmdb-hardwood`, `elmdb-os`, `elmdb-wire`, `elmdb-engine`,
//! `elmdb-projections`, `elmdb-vec`, `elmdb-query`, `elmdb-invalidation`) behind a single ergonomic
//! `Database` handle and versioned `protocol` boundary types.

pub mod db;
pub mod diagnostics;
pub mod dump;
pub(crate) mod fs_publish;
pub(crate) mod lifecycle;
pub mod protocol;

pub use db::{
    BackupInto, CursorReceipt, Database, DrainDueWatch, HostBeforeCommitFn, HostEdgeDelta, HostEntityDelta,
    HostHookDelta, OpenOptions, PrimaryRecord, ReadView, ScopedTransactReceipt, TransactOptions,
};
pub use elmdb_engine::{
    BatchOutcome, BeforeCommitHook, Cardinality, CompiledSchema, EntityKey, FieldId, FieldMask, HookCtx, IndexId,
    IndexKind, OnDeletePolicy, RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema,
    RawType, RelKindId, SchemaDiff, StoredEdge, StoredRow, TxnCtx, TypeId, TypeMask,
};
pub use elmdb_hardwood::{
    ChangedEntities, ChangedPosition, CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, Durability,
    DurabilityCallback, ExternalChangeListener, HardwoodError, HardwoodKvStore, Seq, StoredCursorValue,
    WaitDurableOutcome, js_safe_to_seq, seq_to_js_safe, u64_to_seq,
};

/// Maps a [`HardwoodError`] to the canonical [`Error`] (`ElmdbError`) taxonomy.
pub fn hardwood_error_to_elmdb(err: HardwoodError) -> Error {
    Error::from(elmdb_storage::StorageError::from(err))
}
pub use elmdb_invalidation::{
    InvalidationStats, LiveQueryHub, NextDue, TickResult, WatchId, WatchMode, WatchPolicy, hash_result_128,
};
pub use elmdb_projections::{BuildPolicy, BuildState};
pub use elmdb_query::{
    Cursor, EdgeDir, ExecBudgets, ExplainPlan, FilterExpr, FuseMethod, GraphAnalyzeSpec, LogicalNode, LogicalPlan,
    OrderDir, OrderSpec, ProjectedRow, QueryEngine, QueryOutput, QueryResult, ScoreSpec, SourceSpec, TerminalSpec,
    TraverseSpec,
};
pub use elmdb_wire::{
    CanonicalValue, CommitReturnFlags, ElmdbError as Error, EntityTarget, ErrorCode, Result, WireOp, decode_batch,
    encode_batch,
};
pub use protocol::{
    BackgroundFailures, BatchResult, CheckReport, DatabaseStats, DumpReport, Hit, IndexStatus, OpenReport, QueryAnswer,
    QueryAnswerBody, QueryFilter, QueryScore, QuerySource, QuerySpec, QueryStep, QueryTerminal, RelationRow, Row,
    SCHEMA_LANGUAGE, Schema, SchemaChange, WatchTick,
};
