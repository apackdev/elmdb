//! Error taxonomy for `elmdb-hardwood` and conversion to `elmdb_storage::StorageError`.

use elmdb_storage::StorageError;
use hardwood::Seq;
use thiserror::Error;

/// Errors returned by `HardwoodStore` operations.
///
/// Upper v3 layers should match [`HardwoodError`] directly to preserve the full `UNREADABLE_CODES`
/// (`WrongFormat`, `NotADatabase`, `Corrupted`), `DataReplaced`, `WriteConflict`, and `CursorMoved`
/// distinctions; `From<HardwoodError> for StorageError` is a transitional adapter for v2-era crates.
#[derive(Debug, Error)]
pub enum HardwoodError {
    /// Another handle or process replaced/cleared/reset the database (`api-decisions.md` §16).
    #[error("database was replaced elsewhere (known_epoch={known_epoch}, current_epoch={current_epoch})")]
    DataReplaced { known_epoch: u64, current_epoch: u64 },

    /// A lazy read-to-write unit conflicted with a concurrent commit on first write (`api-decisions.md` §2).
    #[error("write transaction conflicted with concurrent commit: {0}")]
    WriteConflict(String),

    /// A feed consumer cursor moved concurrently or was rolled back by recovery (`api-decisions.md` §14).
    #[error("projection cursor moved concurrently")]
    CursorMoved,

    /// A cursor advance targeted a commit sequence not present in hardwood's history (`api-decisions.md` §14).
    #[error("commit {seq:?} is not in retained history")]
    NotInHistory { seq: Seq },

    /// Caller attempted to address a `0x00`-prefixed tree reserved by `hardwood`.
    #[error("tree name begins with reserved 0x00 byte")]
    ReservedTreeName,

    /// Directory contains a database in an incompatible format (such as legacy v2 LMDB `data.mdb`
    /// or an unsupported hardwood format version).
    #[error("incompatible database storage format: {0}")]
    WrongFormat(String),

    /// Target file or directory is not a valid `hardwood` database.
    #[error("not a hardwood database: {0}")]
    NotADatabase(String),

    /// Storage metadata, checksum, journal, or page integrity check failed (fatal).
    #[error("database corruption detected: {0}")]
    Corrupted(String),

    /// Session was poisoned by a failed sync or unrecoverable kernel error (fatal).
    #[error("hardwood session is poisoned: {0}")]
    Poisoned(String),

    /// Durability wait observed `Durability::Lost` for a committed sequence (fatal).
    #[error("commit {seq:?} durability was lost")]
    DurabilityLost { seq: Seq },

    /// Durability wait exhausted retries while commit was still `Durability::NotYet` (not confirmed lost).
    #[error("commit {seq:?} is not yet durable")]
    DurabilityNotYet { seq: Seq },

    /// Commit outcome is unknown after an I/O or sync failure (fatal).
    #[error("commit durability outcome is unknown: {0}")]
    DurabilityUnknown(String),

    /// Underlying filesystem reported no space left on device.
    #[error("storage full: {0}")]
    StorageFull(String),

    /// Key or value exceeded hardwood's maximum allowed size.
    #[error("value or operation exceeds hardwood size limit: {0}")]
    ValueTooLarge(String),

    /// Snapshot expired after another process recovered a session (retryable).
    #[error("hardwood snapshot expired: {0}")]
    SnapshotExpired(String),

    /// Staged value byte count disagreed with declared length.
    #[error("staged value length mismatch (staged={staged}, written={written})")]
    LengthMismatch { staged: u64, written: u64 },

    /// Caller passed an invalid argument (empty tree name, malformed subtable, re-entrant call, etc.).
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Sequence epoch reached or exceeded `2^21` (`MAX_JS_SAFE_EPOCH + 1`), where packed
    /// `(epoch << 32) | place` would exceed JavaScript `Number.MAX_SAFE_INTEGER` (`2^53 - 1`).
    #[error("sequence epoch {epoch} exceeds JavaScript safe-integer bound (max epoch 2097151)")]
    SequenceRangeExceeded { epoch: u32 },

    /// Database handle was opened read-only and cannot perform mutations or lock-taking operations.
    #[error("database is opened read-only")]
    ReadOnly,

    /// Database handle was closed before the operation or durability wait completed.
    #[error("hardwood store handle is closed")]
    Closed,

    /// Underlying OS I/O error (preserves OS errno and message when originating from `std::fs`).
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Non-corrupt operational `hardwood` door error (`NoLease`, `TreeThere`).
    #[error("hardwood door error: {0}")]
    Door(hardwood::Error),
}

impl HardwoodError {
    /// Returns `true` when this error indicates corruption, poisoned durability, or lost commits.
    #[must_use]
    pub fn is_fatal(&self) -> bool {
        matches!(
            self,
            Self::Corrupted(_) | Self::Poisoned(_) | Self::DurabilityLost { .. } | Self::DurabilityUnknown(_)
        )
    }
}

impl From<hardwood::Error> for HardwoodError {
    fn from(err: hardwood::Error) -> Self {
        match err {
            hardwood::Error::Reserved => Self::ReservedTreeName,
            hardwood::Error::CursorMoved => Self::CursorMoved,
            hardwood::Error::NotInHistory { seq } => Self::NotInHistory { seq },
            hardwood::Error::Unknown => Self::DurabilityUnknown(err.to_string()),
            hardwood::Error::NoLease | hardwood::Error::TreeThere => Self::Door(err),
            hardwood::Error::TooLarge => Self::ValueTooLarge(err.to_string()),
            hardwood::Error::OutOfOrder | hardwood::Error::WriteOpen => Self::InvalidArgument(err.to_string()),
            hardwood::Error::Expired => Self::SnapshotExpired(err.to_string()),
            hardwood::Error::Poisoned => Self::Poisoned(err.to_string()),
            hardwood::Error::NotHardwood => Self::NotADatabase(err.to_string()),
            hardwood::Error::UnknownVersion { .. } | hardwood::Error::TestNoSync { .. } => {
                Self::WrongFormat(err.to_string())
            }
            hardwood::Error::Damaged(_) => Self::Corrupted(err.to_string()),
            hardwood::Error::Full => Self::StorageFull(err.to_string()),
            hardwood::Error::Io(kind) => Self::Io(std::io::Error::from(kind)),
            hardwood::Error::Length { staged, written } => Self::LengthMismatch { staged, written },
            hardwood::Error::Changed => Self::WriteConflict(err.to_string()),
            // Fail closed for unrecognized or `Other` kernel refusals.
            other => Self::Corrupted(other.to_string()),
        }
    }
}

impl From<HardwoodError> for StorageError {
    fn from(err: HardwoodError) -> Self {
        match err {
            HardwoodError::Corrupted(msg) => StorageError::Corrupted(msg),
            HardwoodError::WrongFormat(msg) => StorageError::WrongFormat(msg),
            HardwoodError::NotADatabase(msg) => StorageError::NotADatabase(msg),
            HardwoodError::Poisoned(msg) => StorageError::Poisoned(msg),
            HardwoodError::DurabilityLost { seq } => {
                StorageError::DurabilityFailed(format!("commit {seq:?} durability was lost"))
            }
            HardwoodError::DurabilityUnknown(msg) => StorageError::DurabilityFailed(msg),
            HardwoodError::DurabilityNotYet { seq } => {
                StorageError::DurabilityFailed(format!("commit {seq:?} is not yet durable"))
            }
            HardwoodError::StorageFull(msg) => StorageError::StorageFull(msg),
            HardwoodError::ValueTooLarge(_) => StorageError::InvalidArgument(err.to_string()),
            HardwoodError::SnapshotExpired(msg) => StorageError::SnapshotExpired(msg),
            HardwoodError::Io(io_err) => StorageError::Io(io_err),
            HardwoodError::DataReplaced { known_epoch, current_epoch } => StorageError::DataReplaced(format!(
                "database was replaced elsewhere (known_epoch={known_epoch}, current_epoch={current_epoch})"
            )),
            HardwoodError::WriteConflict(msg) => StorageError::WriteConflict(msg),
            HardwoodError::CursorMoved => StorageError::CursorMoved("projection cursor moved concurrently".to_owned()),
            HardwoodError::NotInHistory { seq } => {
                StorageError::NotInHistory(format!("commit {seq:?} is not in retained history"))
            }
            HardwoodError::ReservedTreeName => StorageError::InvalidArgument("reserved 0x00 tree name".to_owned()),
            HardwoodError::LengthMismatch { staged, written } => {
                StorageError::InvalidState(format!("staged value length mismatch (staged={staged}, written={written})"))
            }
            HardwoodError::InvalidArgument(msg) => StorageError::InvalidArgument(msg),
            HardwoodError::SequenceRangeExceeded { epoch } => StorageError::ResourceLimit(format!(
                "sequence epoch {epoch} exceeds JavaScript Number.MAX_SAFE_INTEGER bound"
            )),
            HardwoodError::ReadOnly => StorageError::ReadOnly,
            HardwoodError::Closed => StorageError::Closed,
            HardwoodError::Door(door_err) => StorageError::InvalidState(door_err.to_string()),
        }
    }
}
