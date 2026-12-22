#![forbid(unsafe_code)]

//! Clean-room elmdb v2 LMDB-backed HNSW vector engine (`#![forbid(unsafe_code)]`):
//! - Per-vector SQ8 default (1536-dim `< 2 KiB`, zero LMDB overflow pages), F16/F32 opt-in
//! - Exact F32 rerank of top `max(4k, 64)` from primary `embeddings`
//! - Persisted `vec_pending` queue drained in bounded 32–64 batches (zero commit-time HNSW stall!)
//! - Pre-rerank `(entity, vec_gen)` / tombstone filtering (zero stale hits!)
//! - Exact F32 scan fallback when predicate filter `|allowed| <= 2048`
//! - Lazy 25% ping-pong compaction into pooled `SubDbSlot` via `Engine::swap_index_slot` (zero DBI leaks!)

pub mod hnsw;
pub mod quant;

pub use hnsw::{
    BackpressureHint, COMPACT_MIN_NODES, CompactStep, DEFAULT_DRAIN_BATCH, DrainResult, EXACT_SCAN_THRESHOLD,
    HNSW_EF_CONSTRUCTION, HNSW_M, HNSW_M0, HNSW_MAX_LEVEL, HnswMeta, PENDING_BACKPRESSURE_THRESHOLD, SearchNearOpts,
    VectorHealth, VectorHit, VectorProjection, VectorStats, compact_now, compact_now_with_receipt, compact_step,
    compact_step_with_receipt, delete_entity_embeddings, deterministic_level, drain_pending_batch,
    drain_pending_batch_with_receipt, drain_pending_in_txn, flush, read_entity_embeddings,
    restore_loaded_embeddings_batch_by_ext_id, search_like, search_like_budgeted, search_near, search_near_budgeted,
    set_entity_embeddings, set_entity_embeddings_batch_by_ext_id, set_entity_embeddings_batch_by_ext_id_in_txn,
    set_entity_embeddings_by_ext_id, set_entity_embeddings_in_txn, stats, vector_health_in_txn,
};
pub use quant::{
    PreparedQuery, QuantVec, QuantVecRef, Quantization, cosine_distance_f32, cosine_similarity_f32, f16_to_f32,
    f32_to_f16,
};
