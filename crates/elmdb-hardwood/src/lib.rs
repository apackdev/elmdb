#![forbid(unsafe_code)]

//! Hardwood storage backend for elmdb v3.
//!
//! Adapts the public door of `apackdev/hardwood` (`Db`, `Snap`, `Tx`, `TxLoading`,
//! `Ranges`, `Seq`, `Durability`) to `elmdb`'s v3 storage seam (`docs/v3/seam.md`).
//! The workspace's `Cargo.toml` pins its revision.

pub mod backup;
pub mod cursors;
pub mod durability;
pub mod error;
pub mod feed;
mod journal;
pub mod kv;
pub mod kv_store;
pub mod layout;
pub mod op_counts;
pub mod replace;
pub mod store;
mod tx;
pub mod wake;

pub use cursors::{
    CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, DumpCursorEntry, StoredCursorValue, advance_cursor_tx,
    list_cursors_for_dump_snap, min_active_cursor_pin_snap, min_active_cursor_pin_tx, prune_feed_to_active_cursors_tx,
    read_cursor_snap, read_cursor_tx, reset_cursor_tx,
};
pub use durability::{DurabilityCallback, DurabilityWaitHandle, WaitDurableOutcome};
pub use error::HardwoodError;
pub use feed::{
    ChangedEntities, ChangedPosition, FeedDeltaEntry, changed_since_snap, changed_since_tx, decode_feed_key,
    decode_feed_value, encode_feed_key, encode_feed_value, has_feed_entries_after_snap, prune_feed_below_tx,
    read_feed_deleted_through_snap, read_feed_deleted_through_tx, write_feed_entries_tx,
};
pub use hardwood::{Commit, Db, Durability, Error, Loaded, Loading, Ranges, Row, Sealed, Seq, Snap, Staged, TxLoading};
pub use kv::{HardwoodCursor, HardwoodSnapTxn, HardwoodWriteTxn, SubDbRegistry};
pub use kv_store::{HardwoodActorReadTxn, HardwoodActorWriteTxn, HardwoodDirectReadTxn, HardwoodKvStore};
pub use layout::{
    HARDWOOD_DATA_MAGIC, HARDWOOD_FORMAT_VERSION, HARDWOOD_HEADER_BYTES, HARDWOOD_JOURNAL_MAGIC, INDEX_TREE_PREFIX,
    MAX_JS_SAFE_EPOCH, MAX_JS_SAFE_SEQ_U64, MAX_TREE_NAME_BYTES, META_CURSOR_ENV_PREFIX, META_FEED_DELETED_THROUGH,
    META_FORMAT_VERSION, META_REPLACEMENT_EPOCH, META_TREE_MANIFEST, PRIMARY_TREES, TREE_ADJ_BY_KIND, TREE_ADJ_IN,
    TREE_ADJ_OUT, TREE_BLOBS, TREE_CATALOG, TREE_COUNTERS, TREE_EMBEDDINGS, TREE_ENTITIES, TREE_EXT_ID, TREE_FEED,
    TREE_META, TREE_REF_IN, TREE_RELATIONS, TREE_SEQUENCES, TREE_TYPE_LIST, decode_meta_u64, decode_tree_manifest,
    encode_meta_u64, encode_tree_manifest, index_tree_name, js_safe_to_seq, seq_from_be_bytes, seq_to_be_bytes,
    seq_to_js_safe, seq_to_u64, u64_to_seq, validate_tree_name,
};
pub use replace::{
    BackupReceipt, NamedTreeRows, ReplaceReceipt, register_dynamic_trees_tx, unregister_dynamic_trees_tx,
};
pub use store::{HardwoodOpenReport, HardwoodStore, OpenMode, RestoredInfo, tx_commit_seq};
pub use tx::Tx;
pub use wake::{BackgroundFailures, ExternalChangeListener, ExternalPollOutcome};
