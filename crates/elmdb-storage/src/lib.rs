#![forbid(unsafe_code)]

//! Core storage abstractions, failpoints, directory sync helper, and strict 3-domain lock hierarchy.
//!
//! Production storage (`elmdb-hardwood`) and deterministic simulation (`elmdb-sim`) compile against
//! the exact same `KvStore` / `KvRead` / `KvWrite` / `KvMut` traits.

pub mod clock;
pub mod error;
pub mod failpoints;
pub mod hook_catalog;
pub mod kv;
pub mod locks;
pub mod vfs;

pub use clock::{Clock, SystemClock};
pub use error::StorageError;
pub use kv::{
    BoundedScanStop, CommitReceipt, DbFlags, JournalCommitChanges, KeyRange, KvBytes, KvCursor, KvEntry, KvMut, KvRead,
    KvStore, KvWrite, OwnedKvEntry, SubDbHandle, USED_IN_ITS_OWN_CALLBACK, UnitPhase, next_prefix, range_within,
    with_savepoint,
};
pub use locks::{
    LockDomain, LockScopeId, MetaLock, MetaRwLock, OrderedArcMutexGuard, OrderedMutexGuard, OrderedReadGuard,
    OrderedWriteGuard, SchemaEpochLock, WriterLock,
};
pub use vfs::sync_dir;
