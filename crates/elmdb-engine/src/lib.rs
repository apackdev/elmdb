#![forbid(unsafe_code)]

//! elmdb engine core: integer catalog, O(1) schema evolution,
//! hybrid packed-row + 4 KiB blob storage, referential integrity (`ref_in` + `onDelete`),
//! coalesced `EntityDelta`/`EdgeDelta` commit pipeline, bounded `beforeCommit` cascade,
//! and commit summaries for other processes, derived from the change journals of the store.

pub mod catalog;
pub mod commit;
pub mod ids;
pub mod row;
#[cfg(test)]
mod tests;

pub use catalog::{
    Cardinality, CompiledSchema, FieldCapabilities, FieldDef, FieldKind, IndexDef, IndexKind,
    MAX_COVERING_INCLUDE_FIELDS, MAX_COVERING_PREVIEW_BYTES, MAX_DECLARED_NAME_LEN, MAX_SYNTHETIC_ARCHIVED_NAME_LEN,
    MAX_TYPE_NAME_LEN, OnDeletePolicy, RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation,
    RawSchema, RawType, RelKindDef, SchemaDiff, TypeDef, index_tree_name,
};
pub use commit::{
    BatchOutcome, BeforeCommitHook, CommitDeltaSummary, CrossProcCommitSummary, DB_FORMAT_MAGIC, DB_FORMAT_VERSION,
    EdgeDelta, Engine, EntityDelta, HookCtx, HookRoundSnapshot, IndexWrites, LoadedEntitySpec, LoadedRelationSpec,
    MAX_HOOK_ROUNDS, MaintReceipt, ProjectionSink, RetainedVectors, SYSTEM_DB_COUNT, SavepointGuard, StoredEdge,
    StoredRow, SystemDbs, TxnCommitOutcome, TxnCtx, any_adj_in_with_cursor, any_adj_out_with_cursor,
    check_primary_integrity, count_type_keys, get_counter_in_txn, has_incoming_edges, hydrate_planned_blobs_in_txn,
    list_counters_in_txn, list_retained_vectors, lookup_ext_id_in_txn, max_type_key, next_counter_bounded_in_txn,
    next_counter_in_txn, read_auto_id_hwms_in_txn, read_commit_seq, read_maint_seq, read_packed_field, read_packed_row,
    read_packed_row_projected, read_raw_dump_row, read_raw_stored_row, read_relations_in_filtered_in_txn,
    read_relations_in_in_txn, read_relations_out_filtered_in_txn, read_relations_out_in_txn, read_row_header,
    read_schema_epoch, read_sequence_hwms_in_txn, read_single_field, read_stored_row, scan_adj_in_raw,
    scan_adj_out_raw, scan_all_type_keys_directed, scan_edges_by_kind, scan_live_type_keys_by_offset,
    scan_live_type_keys_directed, scan_live_type_keys_in_range, scan_type_keys, scan_type_keys_in_range,
    set_counter_in_txn, visit_adj_in_with_cursor, visit_adj_out_with_cursor, visit_referrers_with_cursor,
};
pub use elmdb_storage::UnitPhase;
pub use ids::{EntityKey, FieldId, FieldMask, IndexId, RelKey, RelKindId, TypeId, TypeMask};
pub use row::{
    DecodedFieldRef, EXTRA_BLOB_FIELD_ID, FieldDirProbe, INLINE_BLOB_THRESHOLD, MAX_EXT_ID_BYTES, MAX_INLINE_ROW_BYTES,
    PackedEdge, PackedRow, PackedRowLayout, PackedRowRef, RowHeader, RowHeaderRef, ScalarRef, blob_key,
    decode_row_header_ref, decode_spilled_blob_value, decode_spilled_extra_blob_into, lookup_spilled_extra_blob,
    resolve_row_fields, resolve_row_fields_parts, resolve_single_field, visit_resolved_row_fields_owned,
};
