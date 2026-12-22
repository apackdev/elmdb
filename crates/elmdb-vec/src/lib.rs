#![forbid(unsafe_code)]

//! Vector index: an HNSW graph in a tree of its own, over quantized vectors.
//!
//! - SQ8 by default, SQ4, F16 or F32 on request. The exact F32 vectors stay in the primary `embeddings` tree.
//! - A write only queues its vector. [`drain_pending_batch`] adds queued ones to the graph, a bounded number per
//!   commit. Searches score the rest of the queue exactly, so they find every committed vector.
//! - A search takes the best `max(4 * top_k, 64)` of the graph, or `max(8 * top_k, 96)` with SQ4, and ranks them
//!   by their exact vectors. If that is more than 512, so with `top_k` above 128, or 64 with SQ4, it compares the
//!   query with every vector instead. It does the same for a filter that leaves up to 2,048 rows.
//! - Once a quarter of more than 1,024 nodes is dead, [`compact_step`] replaces the graph, a bounded number of
//!   vectors per commit.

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
