use std::io;

use thiserror::Error;

/// Storage-layer error taxonomy shared across Hardwood and simulation backends.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("storage was opened read-only")]
    ReadOnly,

    #[error("key or value exceeds storage size limit (len={len})")]
    BadValSize { len: usize },

    #[error("unknown or closed sub-database handle ({handle})")]
    InvalidSubDb { handle: u32 },

    #[error("savepoint depth mismatch (expected={expected}, actual={actual})")]
    SavepointMismatch { expected: u32, actual: u32 },

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("storage space exhausted: {0}")]
    StorageFull(String),

    #[error("invalid storage state: {0}")]
    InvalidState(String),

    #[error("read snapshot expired before completing: {0}")]
    SnapshotExpired(String),

    #[error("storage corruption detected: {0}")]
    Corrupted(String),

    #[error("incompatible database storage format: {0}")]
    WrongFormat(String),

    #[error("not a valid database: {0}")]
    NotADatabase(String),

    #[error("no database found: {0}")]
    NoDatabase(String),

    #[error("database was replaced elsewhere: {0}")]
    DataReplaced(String),

    #[error("write transaction conflicted with concurrent commit: {0}")]
    WriteConflict(String),

    #[error("projection cursor moved concurrently: {0}")]
    CursorMoved(String),

    #[error("requested sequence is not in retained history: {0}")]
    NotInHistory(String),

    #[error("resource limit exceeded: {0}")]
    ResourceLimit(String),

    #[error("storage handle is closed")]
    Closed,

    #[error("storage session is poisoned after prior failure: {0}")]
    Poisoned(String),

    #[error("durability sync failed: {0}")]
    DurabilityFailed(String),

    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

impl StorageError {
    /// Returns true if this error represents an unrecoverable corruption or poison state.
    pub fn is_fatal(&self) -> bool {
        matches!(self, Self::Corrupted(_) | Self::Poisoned(_))
    }
}
