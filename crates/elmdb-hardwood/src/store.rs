//! Core `HardwoodStore` handle wrapping `hardwood::Db`.
//!
//! Covers explicit open modes ([`OpenMode`]), 36-byte CRC32C header validation (`NotADatabase`,
//! `WrongFormat`, `Corrupted`, and crash-interrupted `NotYetMade`), open recovery reporting
//! (`Db::restored()`), durability & cross-process wake (`durable`, `wait_durable`, `committed`,
//! `wait_for_commit`), un-bypassable `replacement_epoch` write fencing (`DATA_REPLACED`), and
//! closure reads/writes.

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use hardwood::{Commit, Db, Durability, Loading, Ranges, ReadOnly, Seq, Snap, Staged};

use crate::backup::BackupLease;
use crate::durability::{
    DurabilityCallback, DurabilityWaitHandle, DurabilityWorker, WaitDurableOutcome, fast_path_watermark,
};
use crate::error::HardwoodError;
use crate::kv::SubDbRegistry;
use crate::layout::{
    HARDWOOD_JOURNAL_HEADER_BYTES, HARDWOOD_MIN_PAGE_SIZE, HeaderCheck, META_REPLACEMENT_EPOCH, TREE_META,
    decode_meta_u64, encode_meta_u64, is_unmade_or_partial_journal_header, seq_to_js_safe,
    validate_hardwood_data_header, validate_hardwood_journal_header,
};
use crate::tx::{ChangeLog, Tx};
use crate::wake::{
    ExternalChangeListener, ExternalChangePump, ExternalPollOutcome, LocalCommitGuard, PendingPoll, poll_shared,
};

/// Intent-explicit database open mode (pit of success: read/restore paths cannot create a DB, and
/// backup paths cannot silently merge into an existing directory).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    /// Open an existing `hardwood` database or create a fresh one in a new/empty directory.
    /// Tolerates crash-interrupted creation (`NotYetMade` 0-byte or all-zero `data` file).
    OpenOrCreate,
    /// Open an already-initialized `hardwood` database only; refuses missing, empty, or
    /// uninitialized (`NotYetMade`) directories without creating any files.
    OpenExisting,
    /// Create a brand-new `hardwood` database in a non-existent or strictly empty directory;
    /// refuses any pre-existing files or subdirectories.
    CreateEmpty,
}

/// Recovery detail populated on [`HardwoodOpenReport`] when `hardwood` rolled back an unsynced/torn tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoredInfo {
    /// Exact `hardwood::Seq` recovered to (`Seq::NONE` if recovered to an empty database).
    pub seq: Seq,
    /// Monotonic `u64` representation `(epoch << 32) | place`, or `None` when recovered to empty
    /// (`Seq::NONE`, mapping to `null` per `api-decisions.md` §4).
    pub sequence: Option<u64>,
}

/// Report returned by [`HardwoodStore::open`] (`api-decisions.md` §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HardwoodOpenReport {
    /// Present iff open recovered a torn/unsynced tail; `None` after clean close or live join.
    pub restored: Option<RestoredInfo>,
}

/// Underlying `hardwood` handle: writable `Db` or zero-write `ReadOnly` (EROFS-safe).
enum HardwoodHandle {
    ReadWrite(Db),
    ReadOnly(Box<RefCell<ReadOnly>>),
}

/// Core storage handle backed by `hardwood::Db` (or `hardwood::ReadOnly` for zero-write opens).
///
/// Note: `hardwood::Db` and `hardwood::ReadOnly` are single-threaded (`!Send`, `!Sync`) by design;
/// cross-thread callers share a database via `HardwoodKvStore` (`docs/architecture/seam.md`).
pub struct HardwoodStore {
    /// Lazily spawned per-DB background durability worker (`Send + Sync`, shared with
    /// `HardwoodActorHandle` for 0-hop `wait_durable_async`); declared BEFORE `handle` so drop
    /// order always joins the worker and drops its handle before the primary `Db` closes cleanly.
    durability_worker: elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::Mutex<Option<DurabilityWorker>>>,
    durability_sync_count: elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::AtomicU64>,
    /// Lazily spawned cancellable cross-process wake pump; declared BEFORE `handle` so drop order
    /// always stops and joins the wake thread before the primary `Db` closes cleanly.
    wake_pump: RefCell<ExternalChangePump>,
    /// Shared with the wake pump, and with every other handle that reads this database for one owner.
    last_reading: elmdb_storage::locks::sync::Arc<crate::journal::LastReading>,
    handle: HardwoodHandle,
    /// Canonicalized directory path captured at open (immune to CWD changes and symlinks).
    dir: PathBuf,
    /// True when opened with `hardwood::Options::test_no_sync()` (`hardtest` magic).
    test_no_sync: bool,
    open_report: HardwoodOpenReport,
    known_replacement_epoch: Cell<u64>,
    known_trimmed_through: elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::Mutex<Option<Seq>>>,
    registry: elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::RwLock<SubDbRegistry>>,
    closed: Cell<bool>,
    // Held by a read-only handle of a backup. Declared last so the path lease outlives the storage handle.
    _backup: Option<BackupLease>,
}

impl Drop for HardwoodStore {
    fn drop(&mut self) {
        self.shutdown_workers();
    }
}

impl std::fmt::Debug for HardwoodStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HardwoodStore")
            .field("dir", &self.dir)
            .field("open_report", &self.open_report)
            .field("known_replacement_epoch", &self.known_replacement_epoch.get())
            .finish_non_exhaustive()
    }
}

elmdb_storage::locks::sync::thread_local! {
    /// Canonical database directories currently inside an active `HardwoodStore::write*` closure
    /// on this thread. Keyed by canonical path (not per-handle) because `hardwood::Db::open`
    /// shares a single `Rc<Inner>` (`RefCell<Hold>`) across all same-thread handles for a directory.
    static ACTIVE_WRITES: RefCell<HashSet<PathBuf>> = RefCell::new(HashSet::new());
}

#[inline]
fn try_with_active_writes<R>(f: impl FnOnce(&RefCell<HashSet<PathBuf>>) -> R) -> Option<R> {
    #[cfg(not(any(loom, shuttle)))]
    return ACTIVE_WRITES.try_with(f).ok();
    #[cfg(any(loom, shuttle))]
    Some(ACTIVE_WRITES.with(f))
}

pub(crate) fn check_path_not_in_write(canonical_dir: &Path) -> Result<(), HardwoodError> {
    let active =
        try_with_active_writes(|set| set.try_borrow().map_or(true, |b| b.contains(canonical_dir))).unwrap_or(false);
    if active {
        return Err(HardwoodError::InvalidArgument(format!(
            "re-entrant operation on HardwoodStore '{}' inside an active write",
            canonical_dir.display()
        )));
    }
    Ok(())
}

/// RAII guard registering `canonical_dir` in `ACTIVE_WRITES` and removing it even on panic unwind.
struct WriteActiveGuard(PathBuf);

impl WriteActiveGuard {
    fn enter(canonical_dir: &Path) -> Result<Self, HardwoodError> {
        let dir = canonical_dir.to_path_buf();
        let inserted = try_with_active_writes(|set| set.try_borrow_mut().ok().map(|mut b| b.insert(dir.clone())))
            .flatten()
            .unwrap_or(true);
        if !inserted {
            return Err(HardwoodError::InvalidArgument(format!(
                "re-entrant write on HardwoodStore '{}' inside an active write",
                dir.display()
            )));
        }
        Ok(Self(dir))
    }
}

impl Drop for WriteActiveGuard {
    fn drop(&mut self) {
        let _ = try_with_active_writes(|set| {
            if let Ok(mut b) = set.try_borrow_mut() {
                b.remove(&self.0);
            }
        });
    }
}

/// Reads at most [`HARDWOOD_MIN_PAGE_SIZE`] (4 KiB, one OS page) from `path` — never loads the
/// full `data` file, while still inspecting the entire first page that `Store::create` requires
/// to be all-zero before classifying as `NotYetMade`.
fn read_header_prefix(path: &Path) -> Result<Vec<u8>, HardwoodError> {
    let mut file = File::open(path)?;
    let mut buf = [0u8; HARDWOOD_MIN_PAGE_SIZE as usize];
    let total = read_prefix_from_reader(&mut file, &mut buf).map_err(HardwoodError::Io)?;
    Ok(buf[..total].to_vec())
}

/// Validates every `journal-<16 hex>` segment header in `dir` before calling `hardwood::Db::open`
/// so corrupt segment headers or mismatched database IDs fail closed with `CORRUPTED` without
/// `hardwood` creating `own-*.new` session files on disk (`api-decisions.md` §4).
///
/// Mirrors `hardwood::Journal::listed`:
/// - Matches 16-char ASCII hex suffixes case-insensitively (`u64::from_str_radix(hex, 16)`).
/// - Ignores `NotFound` if a live peer trims an old segment concurrently.
/// - Maps broken symlinks on journal segments to `Corrupted` (not `NotADatabase`).
/// - Tolerates an unmade (0-byte or all-zero) highest segment when at least one earlier valid
///   segment exists (matching crash-interrupted or live concurrent `Journal::make`).
fn preflight_journal_segments(dir: &Path, expected_db_id: [u8; 16]) -> Result<(), HardwoodError> {
    let entries = std::fs::read_dir(dir)?;
    let mut segments: Vec<(u64, String, PathBuf)> = Vec::new();
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name_str) = file_name.to_str() else {
            continue;
        };
        let Some(hex_part) = name_str.strip_prefix("journal-") else {
            continue;
        };
        if hex_part.len() != 16 || !hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let Ok(expected_seg_num) = u64::from_str_radix(hex_part, 16) else {
            continue;
        };
        segments.push((expected_seg_num, name_str.to_owned(), entry.path()));
    }
    segments.sort_by_key(|(num, _, _)| *num);
    if segments.is_empty() {
        return Ok(());
    }

    // Mirror `hardwood::Journal::listed`: only validate the consecutive run ending at `highest_num`
    // (any segment on the other side of a gap is not part of the active journal).
    let mut run_start = segments.len() - 1;
    while run_start > 0 && segments[run_start - 1].0.checked_add(1) == Some(segments[run_start].0) {
        run_start -= 1;
    }
    let active_segments = &segments[run_start..];
    let highest_num = active_segments.last().map(|(num, _, _)| *num);
    let mut saw_valid_earlier = false;

    for (expected_seg_num, name_str, path) in active_segments {
        let expected_seg_num = *expected_seg_num;
        let meta = match inspect_entry(path) {
            Ok(Some(meta)) => meta,
            Ok(None) => continue,
            Err(HardwoodError::NotADatabase(msg)) => {
                return Err(HardwoodError::Corrupted(format!("journal segment {msg}")));
            }
            Err(err) => return Err(err),
        };
        if !meta.is_file() {
            return Err(HardwoodError::Corrupted(format!(
                "journal segment '{}' is not a regular file",
                path.display()
            )));
        }
        let mut file = match File::open(path) {
            Ok(f) => f,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(HardwoodError::Io(err)),
        };
        let mut buf = [0u8; HARDWOOD_JOURNAL_HEADER_BYTES];
        let total = read_prefix_from_reader(&mut file, &mut buf).map_err(HardwoodError::Io)?;
        let is_unmade_or_partial = is_unmade_or_partial_journal_header(&buf[..total], expected_db_id, expected_seg_num);
        if is_unmade_or_partial && Some(expected_seg_num) == highest_num && saw_valid_earlier {
            // Unmade or crash-interrupted partial header on the highest segment alongside a valid
            // earlier segment: let `hardwood`'s recovery/join handle it.
            continue;
        }
        validate_hardwood_journal_header(&buf[..total], expected_db_id, expected_seg_num, name_str)?;
        saw_valid_earlier = true;
    }
    Ok(())
}

/// Uses `symlink_metadata` / `metadata` so `EACCES` and broken symlinks are never swallowed by `Path::exists()`.
fn inspect_entry(path: &Path) -> Result<Option<std::fs::Metadata>, HardwoodError> {
    match std::fs::symlink_metadata(path) {
        Ok(sym_meta) => {
            if sym_meta.file_type().is_symlink() {
                match std::fs::metadata(path) {
                    Ok(target_meta) => Ok(Some(target_meta)),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        Err(HardwoodError::NotADatabase(format!("'{}' is a broken symlink", path.display())))
                    }
                    Err(err) => Err(HardwoodError::Io(err)),
                }
            } else {
                Ok(Some(sym_meta))
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(HardwoodError::Io(err)),
    }
}

/// Checks directory contents before calling `hardwood::Db::open` according to `mode`.
///
/// Returns `Ok(true)` when `OpenMode::CreateEmpty` atomically created `dir` itself (so callers can
/// remove the newly created directory if `Db::open` fails), and `Ok(false)` otherwise.
///
/// - Never reads more than 4 KiB (one OS page) from `data`.
/// - Propagates `EACCES` and broken symlinks cleanly.
/// - Only inspects `data.mdb` when `data` is absent, uninitialized, or non-hardwood so a broken or
///   unreadable `data.mdb` beside a valid hardwood `data` file never breaks opens.
/// - Distinguishes an LMDB database (`data.mdb` -> `WrongFormat`), unsupported hardwood version
///   (`WrongFormat`), corrupt/truncated/bad-page-size `data` header (`Corrupted`), foreign file
///   (`NotADatabase`), and crash-interrupted `Store::create` (`NotYetMade`, allowed in `OpenOrCreate`).
fn preflight_open_dir(
    dir: &Path,
    mode: OpenMode,
    expected_test_no_sync: Option<bool>,
) -> Result<(bool, bool), HardwoodError> {
    let fallback_no_sync = expected_test_no_sync.unwrap_or(false);
    let Some(dir_meta) = inspect_entry(dir)? else {
        return match mode {
            OpenMode::OpenOrCreate => Ok((false, fallback_no_sync)),
            OpenMode::CreateEmpty => {
                if let Some(parent) = dir.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent)?;
                }
                match std::fs::create_dir(dir) {
                    Ok(()) => Ok((true, fallback_no_sync)),
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Err(HardwoodError::InvalidArgument(
                        format!("target directory '{}' already exists", dir.display()),
                    )),
                    Err(err) => Err(HardwoodError::Io(err)),
                }
            }
            OpenMode::OpenExisting => {
                Err(HardwoodError::NotADatabase(format!("database directory '{}' does not exist", dir.display())))
            }
        };
    };

    if !dir_meta.is_dir() {
        return Err(HardwoodError::NotADatabase(format!("path '{}' is not a directory", dir.display())));
    }

    if mode == OpenMode::CreateEmpty {
        let mut entries = std::fs::read_dir(dir)?;
        if entries.next().transpose()?.is_some() {
            return Err(HardwoodError::InvalidArgument(format!("target directory '{}' is not empty", dir.display())));
        }
        return Ok((false, fallback_no_sync));
    }

    let data_path = dir.join("data");
    let lmdb_path = dir.join("data.mdb");
    let data_meta = inspect_entry(&data_path)?;

    match data_meta {
        None => {
            if inspect_entry(&lmdb_path)?.is_some() {
                return Err(HardwoodError::WrongFormat(format!(
                    "directory '{}' holds an LMDB database (data.mdb), which elmdb cannot open",
                    dir.display()
                )));
            }
            match mode {
                OpenMode::OpenOrCreate => Ok((false, fallback_no_sync)),
                OpenMode::OpenExisting => Err(HardwoodError::NotADatabase(format!(
                    "directory '{}' does not contain a hardwood database",
                    dir.display()
                ))),
                OpenMode::CreateEmpty => unreachable!(),
            }
        }
        Some(meta) => {
            if !meta.is_file() {
                return Err(HardwoodError::NotADatabase(format!(
                    "'{}' exists and is not a regular file",
                    data_path.display()
                )));
            }
            let prefix = read_header_prefix(&data_path)?;
            match validate_hardwood_data_header(&prefix) {
                HeaderCheck::Valid { db_id, test_no_sync } => {
                    if let Some(expected) = expected_test_no_sync
                        && test_no_sync != expected
                    {
                        return Err(HardwoodError::WrongFormat(if test_no_sync {
                            format!(
                                "'{}' was created with unsafeTestNoSync (hardtest) and cannot be opened without unsafeTestNoSync",
                                data_path.display()
                            )
                        } else {
                            format!(
                                "'{}' is a durable hardwood database and cannot be opened with unsafeTestNoSync",
                                data_path.display()
                            )
                        }));
                    }
                    preflight_journal_segments(dir, db_id)?;
                    Ok((false, test_no_sync))
                }
                HeaderCheck::NotYetMade => {
                    if inspect_entry(&lmdb_path)?.is_some() {
                        return Err(HardwoodError::WrongFormat(format!(
                            "directory '{}' holds an LMDB database (data.mdb) alongside an uninitialized 'data' file",
                            dir.display()
                        )));
                    }
                    match mode {
                        // Crash-interrupted `Store::create` or concurrent fresh `open_or_create`:
                        // let `hardwood`'s `Lock::Recovery` handle `NotYetMade` safely.
                        OpenMode::OpenOrCreate => Ok((false, fallback_no_sync)),
                        OpenMode::OpenExisting => Err(HardwoodError::NotADatabase(format!(
                            "'{}' is uninitialized (not yet made)",
                            data_path.display()
                        ))),
                        OpenMode::CreateEmpty => unreachable!(),
                    }
                }
                HeaderCheck::NotADatabase => {
                    if inspect_entry(&lmdb_path)?.is_some() {
                        Err(HardwoodError::WrongFormat(format!(
                            "directory '{}' holds an LMDB database (data.mdb) alongside a non-hardwood 'data' file",
                            dir.display()
                        )))
                    } else {
                        Err(HardwoodError::NotADatabase(format!(
                            "'{}' does not start with hardwood magic header",
                            data_path.display()
                        )))
                    }
                }
                HeaderCheck::WrongFormat(version) => Err(HardwoodError::WrongFormat(format!(
                    "'{}' has unsupported hardwood format version {version}",
                    data_path.display()
                ))),
                HeaderCheck::Corrupted(reason) => {
                    Err(HardwoodError::Corrupted(format!("'{}': {reason}", data_path.display())))
                }
            }
        }
    }
}

impl HardwoodStore {
    /// Opens or creates a `hardwood` database in `dir`, recording [`HardwoodOpenReport`] from
    /// `Db::restored()` and caching `meta["replacement_epoch"]` for write fencing.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, HardwoodError> {
        Self::open_with_mode(dir, OpenMode::OpenOrCreate)
    }

    /// Opens an existing `hardwood` database in `dir`; refuses missing, empty, or uninitialized
    /// directories without creating any files.
    pub fn open_existing(dir: impl AsRef<Path>) -> Result<Self, HardwoodError> {
        Self::open_with_mode(dir, OpenMode::OpenExisting)
    }

    /// Creates a brand-new `hardwood` database in a non-existent or strictly empty directory `dir`.
    pub fn create_empty(dir: impl AsRef<Path>) -> Result<Self, HardwoodError> {
        Self::open_with_mode(dir, OpenMode::CreateEmpty)
    }

    /// Opens an existing `hardwood` database in `dir` strictly read-only (`hardwood::ReadOnly`),
    /// writing zero files, creating no `own-*` session files, and succeeding on real EROFS mounts.
    pub fn open_read_only(dir: impl AsRef<Path>) -> Result<Self, HardwoodError> {
        Self::open_read_only_with_no_sync(dir, false)
    }

    /// Opens an existing `hardwood` database strictly read-only (`hardwood::ReadOnly`) while
    /// enforcing that its sync-mode header (`hardwood` vs `hardtest`) matches `expected_test_no_sync`.
    pub(crate) fn open_read_only_with_no_sync(
        dir: impl AsRef<Path>,
        expected_test_no_sync: bool,
    ) -> Result<Self, HardwoodError> {
        let dir_path = dir.as_ref();
        if let Ok(canon) = std::fs::canonicalize(dir_path) {
            check_path_not_in_write(&canon)?;
        }
        let (_, actual_test_no_sync) =
            preflight_open_dir(dir_path, OpenMode::OpenExisting, Some(expected_test_no_sync))?;

        let canonical_dir = std::fs::canonicalize(dir_path)?;
        let backup = BackupLease::open(dir_path)?;
        let (ro, initial_head, epoch) = {
            let mut opened = None;
            for _ in 0..3 {
                let ro = ReadOnly::open(dir_path).map_err(HardwoodError::from)?;
                let head = ro.seq();
                let _ = seq_to_js_safe(head)?;
                match ro.read(|snap| read_replacement_epoch_snap(snap).map_err(ReadErrAdapter::Inner)) {
                    Ok((epoch, _)) => {
                        opened = Some((ro, head, epoch));
                        break;
                    }
                    Err(ReadErrAdapter::Expired) => continue,
                    Err(ReadErrAdapter::Inner(err)) => return Err(err),
                }
            }
            opened.ok_or_else(|| HardwoodError::SnapshotExpired("read-only open expired".to_owned()))?
        };

        let last_reading = elmdb_storage::locks::sync::Arc::<crate::journal::LastReading>::default();
        Ok(Self {
            durability_worker: elmdb_storage::locks::sync::Arc::new(elmdb_storage::locks::sync::Mutex::new(None)),
            durability_sync_count: elmdb_storage::locks::sync::Arc::new(elmdb_storage::locks::sync::AtomicU64::new(0)),
            wake_pump: RefCell::new(ExternalChangePump::new(
                initial_head,
                elmdb_storage::locks::sync::Arc::clone(&last_reading),
            )),
            last_reading,
            handle: HardwoodHandle::ReadOnly(Box::new(RefCell::new(ro))),
            dir: canonical_dir,
            test_no_sync: actual_test_no_sync,
            open_report: HardwoodOpenReport { restored: None },
            known_replacement_epoch: Cell::new(epoch),
            known_trimmed_through: elmdb_storage::locks::sync::Arc::new(elmdb_storage::locks::sync::Mutex::new(None)),
            registry: elmdb_storage::locks::sync::Arc::new(elmdb_storage::locks::sync::RwLock::new(
                SubDbRegistry::new(),
            )),
            closed: Cell::new(false),
            _backup: backup,
        })
    }

    /// Page size selected by the file, including on a read-only mount.
    pub(crate) fn page_size(&self) -> u32 {
        match &self.handle {
            HardwoodHandle::ReadWrite(db) => db.page_size(),
            HardwoodHandle::ReadOnly(ro) => ro.borrow().page_size(),
        }
    }

    pub(crate) fn free_pages(&self) -> Result<Option<u64>, HardwoodError> {
        self.check_not_reentrant()?;
        match &self.handle {
            HardwoodHandle::ReadWrite(db) => Ok(Some(db.stat()?.free)),
            HardwoodHandle::ReadOnly(_) => Ok(None),
        }
    }

    /// Returns `true` when this store was opened via [`Self::open_read_only`].
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        matches!(self.handle, HardwoodHandle::ReadOnly(_))
    }

    /// Returns `true` when this store was opened in `test_no_sync` (`hardtest`) mode.
    #[must_use]
    pub(crate) fn is_test_no_sync(&self) -> bool {
        self.test_no_sync
    }

    /// Reopens the underlying `hardwood::ReadOnly` handle at the newest checkpoint/journal head.
    pub(crate) fn refresh_read_only(&self) -> Result<(), HardwoodError> {
        let HardwoodHandle::ReadOnly(cell) = &self.handle else {
            return Ok(());
        };
        let mut slot = cell
            .try_borrow_mut()
            .map_err(|_| HardwoodError::InvalidArgument("re-entrant operation on ReadOnly HardwoodStore".to_owned()))?;
        *slot = ReadOnly::open(&self.dir).map_err(HardwoodError::from)?;
        Ok(())
    }

    /// Opens a `hardwood` database in `dir` under an explicit [`OpenMode`].
    pub fn open_with_mode(dir: impl AsRef<Path>, mode: OpenMode) -> Result<Self, HardwoodError> {
        Self::open_with_mode_and_options(dir, mode, hardwood::Options::default())
    }

    /// Opens an existing `hardwood` database in `dir` matching the caller's `test_no_sync` mode.
    pub(crate) fn open_existing_with_test_no_sync(
        dir: impl AsRef<Path>,
        test_no_sync: bool,
    ) -> Result<Self, HardwoodError> {
        let mut opts = hardwood::Options::default();
        if test_no_sync {
            opts = opts.test_no_sync();
        }
        Self::open_with_mode_options_and_no_sync(dir, OpenMode::OpenExisting, opts, test_no_sync)
    }

    /// Opens a `hardwood` database in `dir` under an explicit [`OpenMode`] and [`hardwood::Options`].
    pub fn open_with_mode_and_options(
        dir: impl AsRef<Path>,
        mode: OpenMode,
        options: hardwood::Options,
    ) -> Result<Self, HardwoodError> {
        Self::open_with_mode_options_and_no_sync(dir, mode, options, false)
    }

    /// Opens a `hardwood` database in `dir` with explicit `test_no_sync` tracking so preflight
    /// header validation, `DurabilityWorker`, and `ExternalChangePump` preserve `hardtest` mode.
    ///
    /// A backup opened this way stops being one before this returns ([`BackupLease::retire`]).
    pub(crate) fn open_with_mode_options_and_no_sync(
        dir: impl AsRef<Path>,
        mode: OpenMode,
        options: hardwood::Options,
        test_no_sync: bool,
    ) -> Result<Self, HardwoodError> {
        let dir_path = dir.as_ref();
        if let Ok(canon) = std::fs::canonicalize(dir_path) {
            check_path_not_in_write(&canon)?;
        }
        let (created_dir, _) = preflight_open_dir(dir_path, mode, Some(test_no_sync))?;

        let backup = BackupLease::open(dir_path)?;
        let makes = !dir_path.join("data").exists();
        let db = match Db::open_with(dir_path, options) {
            Ok(db) => db,
            Err(err) => {
                if created_dir {
                    let _ = std::fs::remove_dir_all(dir_path);
                }
                return Err(HardwoodError::from(err));
            }
        };
        let canonical_dir = std::fs::canonicalize(dir_path)?;
        // Refuse immediately on open if the database has already reached epoch >= 2^21
        // (where packed `(epoch << 32) | place` would exceed JS `Number.MAX_SAFE_INTEGER`).
        let _ = seq_to_js_safe(db.committed())?;
        let restored = match db.restored() {
            Some(commit) => {
                let sequence = if commit.seq == Seq::NONE { None } else { Some(seq_to_js_safe(commit.seq)?) };
                Some(RestoredInfo { seq: commit.seq, sequence })
            }
            None => None,
        };
        let open_report = HardwoodOpenReport { restored };

        let (epoch, _) = db.read(read_replacement_epoch_snap)?;
        let initial_head = db.committed();
        // mutant-skip: replace && with \|\| in HardwoodStore::open_with_mode_options_and_no_sync
        // It would sync more commits, which are often durable. That only takes time, and can wait for a write elsewhere.
        if makes && initial_head == Seq::new(1, 1) {
            // This is the commit that a new database begins with, which another process may have made meanwhile. Made
            // durable now, it is out of the way of a sync for this handle's own commits. If that fails, a wait for them
            // goes to the worker, which tells why.
            let _ = db.wait_durable(initial_head);
        }
        if let Some(backup) = backup {
            backup.retire(&canonical_dir)?;
        }

        let last_reading = elmdb_storage::locks::sync::Arc::<crate::journal::LastReading>::default();
        let wake_pump = ExternalChangePump::new(initial_head, elmdb_storage::locks::sync::Arc::clone(&last_reading));
        Ok(Self {
            durability_worker: elmdb_storage::locks::sync::Arc::new(elmdb_storage::locks::sync::Mutex::new(None)),
            durability_sync_count: elmdb_storage::locks::sync::Arc::new(elmdb_storage::locks::sync::AtomicU64::new(0)),
            wake_pump: RefCell::new(wake_pump),
            last_reading,
            handle: HardwoodHandle::ReadWrite(db),
            dir: canonical_dir,
            test_no_sync,
            open_report,
            known_replacement_epoch: Cell::new(epoch),
            known_trimmed_through: elmdb_storage::locks::sync::Arc::new(elmdb_storage::locks::sync::Mutex::new(None)),
            registry: elmdb_storage::locks::sync::Arc::new(elmdb_storage::locks::sync::RwLock::new(
                SubDbRegistry::new(),
            )),
            closed: Cell::new(false),
            _backup: None,
        })
    }

    /// Makes this another handle of a database that this process already has open. It resolves sub-database handles
    /// through that handle's catalog and adds to what it knows of the retained journal.
    pub(crate) fn sharing_catalog(
        mut self,
        registry: elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::RwLock<SubDbRegistry>>,
        known_trimmed_through: elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::Mutex<Option<Seq>>>,
        last_reading: elmdb_storage::locks::sync::Arc<crate::journal::LastReading>,
    ) -> Self {
        self.registry = registry;
        self.known_trimmed_through = known_trimmed_through;
        self.last_reading = last_reading;
        self
    }

    fn require_rw(&self) -> Result<&Db, HardwoodError> {
        match &self.handle {
            HardwoodHandle::ReadWrite(db) => Ok(db),
            HardwoodHandle::ReadOnly(_) => Err(HardwoodError::ReadOnly),
        }
    }

    /// Runs `f` against a `ReadOnly` handle, pre-flight refreshing an already-expired handle via a
    /// 0-page check before invoking `f`, and also refreshing on mid-closure `Expired` so retry
    /// loops immediately observe the newest checkpoint on their next attempt.
    fn run_read_only_snap<T, E>(
        &self,
        cell: &RefCell<ReadOnly>,
        f: impl FnOnce(&mut Snap<'_>) -> Result<T, E>,
    ) -> Result<(T, Seq), E>
    where
        E: From<HardwoodError>,
    {
        let mut ro = cell.try_borrow_mut().map_err(|_| {
            E::from(HardwoodError::InvalidArgument("re-entrant read on ReadOnly HardwoodStore".to_owned()))
        })?;
        if matches!(ro.read(|_| Ok::<_, hardwood::Error>(())), Err(hardwood::Error::Expired)) {
            *ro = ReadOnly::open(&self.dir).map_err(|e| E::from(HardwoodError::from(e)))?;
        }
        let res = ro.read(|snap| f(snap).map_err(ReadErrAdapter::Inner));
        match res {
            Ok((val, seq)) => {
                let _ = seq_to_js_safe(seq).map_err(E::from)?;
                Ok((val, seq))
            }
            Err(ReadErrAdapter::Expired) => {
                if let Ok(fresh) = ReadOnly::open(&self.dir) {
                    *ro = fresh;
                }
                Err(E::from(HardwoodError::SnapshotExpired("read-only snapshot expired".to_owned())))
            }
            Err(ReadErrAdapter::Inner(e)) => Err(e),
        }
    }

    /// Sub-DB registry mapping `SubDbHandle` IDs to `hardwood` tree names and `DbFlags`.
    pub(crate) fn registry(
        &self,
    ) -> &elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::RwLock<SubDbRegistry>> {
        &self.registry
    }

    /// Canonicalized directory path of this database.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Open recovery report captured when this handle opened (`api-decisions.md` §4).
    #[must_use]
    pub fn open_report(&self) -> HardwoodOpenReport {
        self.open_report
    }

    /// Replacement epoch this handle currently trusts (`api-decisions.md` §16).
    #[must_use]
    pub fn known_replacement_epoch(&self) -> u64 {
        self.known_replacement_epoch.get()
    }

    /// Checks that no handle on this thread for the same database directory is currently inside a
    /// write closure (prevents `RefCell<Hold>` panics across same-handle and second-handle calls).
    pub(crate) fn check_not_reentrant(&self) -> Result<(), HardwoodError> {
        check_path_not_in_write(&self.dir)
    }

    /// Returns `Ok(Some(current_epoch))` if another handle/process replaced, cleared, or reset the
    /// database since this handle opened or last adopted; `Ok(None)` when current (`api-decisions.md` §16).
    pub fn replaced_elsewhere(&self) -> Result<Option<u64>, HardwoodError> {
        self.refresh_read_only()?;
        let (current, _) = self.read(read_replacement_epoch_snap)?;
        let known = self.known_replacement_epoch.get();
        if current != known { Ok(Some(current)) } else { Ok(None) }
    }

    /// Adopts replacement `epoch` if it still matches head `meta["replacement_epoch"]`.
    ///
    /// Returns `Ok(true)` if adopted (clearing this handle's `DATA_REPLACED` write fence) or
    /// `Ok(false)` if a newer replacement landed concurrently (`api-decisions.md` §16).
    pub fn adopt_replacement(&self, epoch: u64) -> Result<bool, HardwoodError> {
        self.refresh_read_only()?;
        let (current, _) = self.read(read_replacement_epoch_snap)?;
        if current != epoch {
            return Ok(false);
        }
        self.known_replacement_epoch.set(epoch);
        self.registry.write().unwrap_or_else(|e| e.into_inner()).reset_on_replacement();
        Ok(true)
    }

    /// Runs a read closure against a consistent snapshot, returning `(value, snapshot_seq)`.
    pub fn read<T, E>(&self, f: impl FnOnce(&mut Snap<'_>) -> Result<T, E>) -> Result<(T, Seq), E>
    where
        E: From<HardwoodError>,
    {
        self.check_not_reentrant().map_err(E::from)?;
        match &self.handle {
            HardwoodHandle::ReadWrite(db) => {
                let (val, seq) = db.read(|snap| f(snap).map_err(DoorErrAdapter)).map_err(|e| e.0)?;
                let _ = seq_to_js_safe(seq).map_err(E::from)?;
                Ok((val, seq))
            }
            HardwoodHandle::ReadOnly(cell) => self.run_read_only_snap(cell, f),
        }
    }

    /// Runs a read closure against a non-expiring (`read_kept`) snapshot suitable for online backup.
    pub fn read_kept<T, E>(&self, f: impl FnOnce(&mut Snap<'_>) -> Result<T, E>) -> Result<(T, Seq), E>
    where
        E: From<HardwoodError>,
    {
        self.check_not_reentrant().map_err(E::from)?;
        match &self.handle {
            HardwoodHandle::ReadWrite(db) => {
                let (val, seq) = db.read_kept(|snap| f(snap).map_err(DoorErrAdapter)).map_err(|e| e.0)?;
                let _ = seq_to_js_safe(seq).map_err(E::from)?;
                Ok((val, seq))
            }
            HardwoodHandle::ReadOnly(cell) => self.run_read_only_snap(cell, f),
        }
    }

    /// Runs a tracked read closure against a snapshot, returning `(value, snapshot_seq, Ranges)`.
    pub fn read_tracked<T, E>(&self, f: impl FnOnce(&mut Snap<'_>) -> Result<T, E>) -> Result<(T, Seq, Ranges), E>
    where
        E: From<HardwoodError>,
    {
        self.check_not_reentrant().map_err(E::from)?;
        let db = self.require_rw().map_err(E::from)?;
        let (val, seq, ranges) = db.read_tracked(|snap| f(snap).map_err(DoorErrAdapter)).map_err(|e| e.0)?;
        let _ = seq_to_js_safe(seq).map_err(E::from)?;
        Ok((val, seq, ranges))
    }

    /// Runs a write transaction while universally enforcing the `replacement_epoch` write fence
    /// (`api-decisions.md` §16) and the JS-safe sequence epoch bound (`epoch < 2^21`) under the
    /// writer lock before invoking `f`.
    pub fn write<T, E>(&self, f: impl FnOnce(&mut Tx<'_, '_>) -> Result<T, E>) -> Result<(T, Commit), E>
    where
        E: From<HardwoodError>,
    {
        let db = self.require_rw().map_err(E::from)?;
        let _guard = WriteActiveGuard::enter(&self.dir).map_err(E::from)?;
        let known = self.known_replacement_epoch.get();
        let local_guard = self.begin_local_commit_guard(db.committed());
        let mut reads_from = Seq::NONE;
        let mut log = ChangeLog::default();
        let (val, commit) = db
            .write(|tx| {
                let tx = &mut Tx::new(tx, &mut log);
                let (base, next_seq) = check_tx_seq_in_js_safe_range(tx).map_err(|e| DoorErrAdapter(E::from(e)))?;
                let current = read_replacement_epoch_tx(tx).map_err(|e| DoorErrAdapter(E::from(e)))?;
                if current != known {
                    return Err(DoorErrAdapter(E::from(HardwoodError::DataReplaced {
                        known_epoch: known,
                        current_epoch: current,
                    })));
                }
                reads_from = base;
                local_guard.mark_in_flight(next_seq);
                tx.note_changes(self.last_reading.log_after(base));
                match f(tx) {
                    Ok(out) => Ok(out),
                    Err(err) => {
                        // Clear `in_flight_local` BEFORE releasing hardwood's writer lock so a
                        // concurrent external writer claiming `next_seq` is never swallowed.
                        local_guard.clear_in_flight();
                        Err(DoorErrAdapter(err))
                    }
                }
            })
            .map_err(|e| e.0)?;
        self.last_reading.follow(reads_from, commit.seq, log);
        local_guard.commit(reads_from, commit.seq);
        Ok((val, commit))
    }

    /// Runs an atomic replacement write (`replaceWith` / `clear` / `reset`) that:
    /// 1. Enforces the `replacement_epoch` fence (`current == known`) and JS-safe epoch bound
    ///    (`epoch < 2^21`) under the writer lock (so a stale/fenced handle can NEVER bypass
    ///    `DATA_REPLACED` and a commit crossing `2^21` is refused before writing),
    /// 2. Computes `new_epoch = current + 1` and passes it to `f`,
    /// 3. Ensures `meta["replacement_epoch"] = new_epoch` is written in the same commit, and
    /// 4. Advances this handle's `known_replacement_epoch` to `new_epoch` ONLY after commit succeeds.
    pub fn write_replacement<T, E>(
        &self,
        f: impl FnOnce(&mut Tx<'_, '_>, u64) -> Result<T, E>,
    ) -> Result<(T, Commit, u64), E>
    where
        E: From<HardwoodError>,
    {
        let db = self.require_rw().map_err(E::from)?;
        let _guard = WriteActiveGuard::enter(&self.dir).map_err(E::from)?;
        let known = self.known_replacement_epoch.get();
        let local_guard = self.begin_local_commit_guard(db.committed());
        let mut committed_epoch = known;
        let mut reads_from = Seq::NONE;
        // Everything changes, so nobody keeps what they read.
        let mut log = ChangeLog::default();
        let (val, commit) = db
            .write(|tx| {
                let tx = &mut Tx::new(tx, &mut log);
                let (base, next_seq) = check_tx_seq_in_js_safe_range(tx).map_err(|e| DoorErrAdapter(E::from(e)))?;
                let current = read_replacement_epoch_tx(tx).map_err(|e| DoorErrAdapter(E::from(e)))?;
                if current != known {
                    return Err(DoorErrAdapter(E::from(HardwoodError::DataReplaced {
                        known_epoch: known,
                        current_epoch: current,
                    })));
                }
                let new_epoch = current.checked_add(1).ok_or_else(|| {
                    DoorErrAdapter(E::from(HardwoodError::Corrupted("replacement_epoch u64 overflow".to_owned())))
                })?;
                reads_from = base;
                local_guard.mark_in_flight(next_seq);
                let out = match f(tx, new_epoch) {
                    Ok(out) => out,
                    Err(err) => {
                        local_guard.clear_in_flight();
                        return Err(DoorErrAdapter(err));
                    }
                };
                // Always enforce `meta["replacement_epoch"] = new_epoch` in the committed tree
                // (idempotent if `f` already planted `TREE_META` with `new_epoch`).
                let written = match read_replacement_epoch_tx(tx) {
                    Ok(w) => w,
                    Err(err) => {
                        local_guard.clear_in_flight();
                        return Err(DoorErrAdapter(E::from(err)));
                    }
                };
                if written != new_epoch
                    && let Err(err) = tx.put(TREE_META, META_REPLACEMENT_EPOCH, &encode_meta_u64(new_epoch))
                {
                    local_guard.clear_in_flight();
                    return Err(DoorErrAdapter(E::from(HardwoodError::from(err))));
                }
                committed_epoch = new_epoch;
                Ok(out)
            })
            .map_err(|e| e.0)?;
        local_guard.commit(reads_from, commit.seq);
        self.known_replacement_epoch.set(committed_epoch);
        self.registry.write().unwrap_or_else(|e| e.into_inner()).reset_on_replacement();
        Ok((val, commit, committed_epoch))
    }

    /// Returns durability state of `seq` (`Durability::{Durable, NotYet, Lost}`) strictly read-only
    /// without syncing or recovering a poisoned session (`hardwood#233`, `apack-state#187` §4).
    ///
    /// For a commit of an earlier epoch this takes the writer lock, and so waits for a write in progress in any process.
    /// `HardwoodKvStore::durable` asks that on a thread of its own.
    pub fn durable(&self, seq: Seq) -> Result<Durability, HardwoodError> {
        self.check_not_reentrant()?;
        match &self.handle {
            HardwoodHandle::ReadWrite(db) => Ok(db.durable(seq)?),
            HardwoodHandle::ReadOnly(_) => {
                if seq == Seq::NONE {
                    Ok(Durability::Durable)
                } else {
                    Ok(Durability::NotYet)
                }
            }
        }
    }

    /// Begins a lazy read-to-write unit (`hardwood::Db::begin`) that starts at a tracked snapshot
    /// without acquiring the writer lock and upgrades atomically on its first write (`hardwood#225`,
    /// `hardwood#242`).
    pub(crate) fn begin_unit(&self) -> Result<hardwood::Unit<'_>, HardwoodError> {
        self.check_not_reentrant()?;
        Ok(self.require_rw()?.begin()?)
    }

    /// Checks this handle's `replacement_epoch` fence inside an already-upgraded write transaction.
    pub(crate) fn check_replacement_fence_tx(&self, tx: &mut Tx<'_, '_>) -> Result<(), HardwoodError> {
        let known = self.known_replacement_epoch.get();
        let current = read_replacement_epoch_tx(tx)?;
        if current != known {
            return Err(HardwoodError::DataReplaced { known_epoch: known, current_epoch: current });
        }
        Ok(())
    }

    /// Creates a [`LocalCommitGuard`] tied to this store's cross-process wake state for tracking
    /// local commits. `head` is the newest commit just before the write takes the writer lock.
    pub(crate) fn begin_local_commit_guard(&self, head: Seq) -> LocalCommitGuard {
        LocalCommitGuard::new(self.wake_pump.borrow().shared_handle(), head)
    }

    /// Enqueues an off-thread durability wait on this store's lazy coalescing durability worker
    /// (`apack-state#187` §4), invoking `on_settled` once `seq` settles to `Durable`, `Lost`, or
    /// an error (`Closed` / `Poisoned` / `DurabilityUnknown` — never reporting refusal as `Lost`).
    ///
    /// Never blocks the calling thread on a sync and never holds internal `RefCell` borrows while
    /// invoking `on_settled`. If `seq` is of the epoch this session writes in and already `Durable`, invokes
    /// `on_settled` synchronously without spawning the worker thread. For an earlier epoch the answer may need the
    /// writer lock, and only the worker waits for that.
    pub fn wait_durable_async(&self, seq: Seq, on_settled: DurabilityCallback) {
        if self.closed.get() {
            on_settled(Err(HardwoodError::Closed));
            return;
        }
        if seq == Seq::NONE {
            on_settled(Ok(WaitDurableOutcome::Durable { durable_seq: Seq::NONE }));
            return;
        }
        if matches!(self.handle, HardwoodHandle::ReadOnly(_)) {
            on_settled(Err(HardwoodError::ReadOnly));
            return;
        }
        let of_session = |head| self.wake_pump.borrow().shared_handle().is_of_session_epoch(seq, head);
        if self.committed().is_ok_and(of_session) {
            match self.durable(seq) {
                Ok(Durability::Durable) => {
                    let durable_seq = fast_path_watermark(self, seq);
                    on_settled(Ok(WaitDurableOutcome::Durable { durable_seq }));
                    return;
                }
                Ok(Durability::Lost) => {
                    on_settled(Ok(WaitDurableOutcome::Lost));
                    return;
                }
                Ok(Durability::NotYet) => {}
                Err(err) => {
                    on_settled(Err(err));
                    return;
                }
            }
        }
        let rejected = {
            let mut slot = self.durability_worker.lock().unwrap_or_else(|e| e.into_inner());
            let spawn = || {
                let sync_count = elmdb_storage::locks::sync::Arc::clone(&self.durability_sync_count);
                // This thread is the caller's, and may not come back here for a sync.
                DurabilityWorker::spawn(self.dir.clone(), self.test_no_sync, sync_count, |_| {})
            };
            DurabilityWorker::enqueue(&mut slot, spawn, seq, on_settled).err()
        };
        // Invoke synchronous rejection strictly AFTER `slot` lock is dropped.
        if let Some((cb, err)) = rejected {
            cb(Err(err));
        }
    }

    /// Syncs `seq` if this handle can without the writer lock, and else does nothing.
    ///
    /// Hardwood syncs without the lock only what was written after the handle had opened the journal. That holds if the
    /// commits that are not durable yet are all this handle's own.
    pub(crate) fn sync_own_commits(&self, seq: Seq) {
        let Some((before, last)) = self.wake_pump.borrow().shared_handle().own_commits() else { return };
        if seq.epoch() == last.epoch()
            && seq <= last
            && self.committed().is_ok_and(|head| head == last)
            && matches!(self.durable(before), Ok(Durability::Durable))
            && matches!(self.durable(seq), Ok(Durability::NotYet))
        {
            // Whoever waits for it asks again.
            let _ = self.wait_durable(seq);
        }
    }

    /// Convenience Rust wrapper over [`HardwoodStore::wait_durable_async`] returning a handle whose
    /// `.wait()` blocks until the coalescing durability worker settles `seq`.
    pub fn enqueue_wait_durable(&self, seq: Seq) -> DurabilityWaitHandle {
        if self.closed.get() {
            return DurabilityWaitHandle::ready(Err(HardwoodError::Closed));
        }
        let (handle, cb) = DurabilityWaitHandle::pair();
        self.wait_durable_async(seq, cb);
        handle
    }

    /// Waits until the newest commit of this handle is durable, and with it all of its others.
    pub(crate) fn sync_newest_own_commit(&self) -> Result<(), HardwoodError> {
        let own = self.wake_pump.borrow().shared_handle().own_commits();
        let Some((_, last)) = own else { return Ok(()) };
        // An earlier epoch was over, and what became of its commits settled, when the next began.
        let head = self.committed()?;
        // mutant-skip: replace == with != in HardwoodStore::sync_newest_own_commit
        // Within an epoch a sync for either takes in both, and needs the writer lock for both or neither: hardwood asks
        // for it only while a commit made before this handle was opened is not durable, and then `last` is not either.
        self.wait_durable_strict(if last.epoch() == head.epoch() { last } else { head })
    }

    /// Returns the total number of sync rounds issued by this store's lazy durability worker
    /// (`0` if the worker has never been spawned).
    #[must_use]
    pub fn durability_worker_sync_count(&self) -> u64 {
        self.durability_sync_count.load(elmdb_storage::locks::sync::Ordering::Acquire)
    }

    pub(crate) fn durability_sync_count_handle(
        &self,
    ) -> elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::AtomicU64> {
        elmdb_storage::locks::sync::Arc::clone(&self.durability_sync_count)
    }

    pub(crate) fn durability_worker_handle(
        &self,
    ) -> elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::Mutex<Option<DurabilityWorker>>> {
        elmdb_storage::locks::sync::Arc::clone(&self.durability_worker)
    }

    /// Shuts down the lazy durability worker (running one final sync covering queued waiters,
    /// rejecting any leftovers with [`HardwoodError::Closed`], and joining the worker thread).
    ///
    /// Idempotent; safe to call before closing or dropping the store.
    pub fn shutdown_durability_worker(&self) {
        self.closed.set(true);
        // It stays where it is, for a close that does not wait for the end of this one to give up on.
        let ending = self.durability_worker.lock().unwrap_or_else(|e| e.into_inner()).as_mut().map(|w| w.begin_end());
        if let Some(ending) = ending {
            ending.finish();
        }
    }

    /// Shuts down all background workers (durability worker + cross-process wake pump).
    ///
    /// Idempotent; safe to call before closing or dropping the store.
    pub fn shutdown_workers(&self) {
        self.shutdown_durability_worker();
        self.wake_pump.borrow_mut().shutdown();
    }

    /// Gracefully closes this store: runs the durability worker's final sync pass (settling
    /// covered waiters and rejecting leftovers with `Closed`), stops the cross-process wake pump,
    /// joins both worker threads, and drops the underlying `hardwood::Db` cleanly.
    pub fn close(self) {
        self.shutdown_workers();
        drop(self);
    }

    /// Cached highest sequence known to have fallen behind `hardwood`'s retained journal.
    #[must_use]
    pub fn known_trimmed_through(&self) -> Option<Seq> {
        *self.known_trimmed_through.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn known_trimmed_through_handle(
        &self,
    ) -> elmdb_storage::locks::sync::Arc<elmdb_storage::locks::sync::Mutex<Option<Seq>>> {
        elmdb_storage::locks::sync::Arc::clone(&self.known_trimmed_through)
    }

    pub(crate) fn last_reading(&self) -> &elmdb_storage::locks::sync::Arc<crate::journal::LastReading> {
        &self.last_reading
    }

    pub(crate) fn record_trimmed_through(&self, seq: Seq) {
        let mut guard = self.known_trimmed_through.lock().unwrap_or_else(|e| e.into_inner());
        let next = match *guard {
            Some(cur) => cur.max(seq),
            None => seq,
        };
        *guard = Some(next);
    }

    /// Subscribes a listener invoked whenever an external (non-local, non-maintenance) commit is
    /// discovered (`api-decisions.md` §15 `admin.onFoundElsewhere`). Lazily spawns the cancellable
    /// wake thread if not yet started.
    pub fn on_found_elsewhere(&self, listener: ExternalChangeListener) -> Result<u64, HardwoodError> {
        if self.closed.get() {
            return Err(HardwoodError::Closed);
        }
        let _ = self.require_rw()?;
        self.wake_pump.borrow_mut().subscribe(self.dir.clone(), self.test_no_sync, listener)
    }

    /// Unsubscribes a listener previously registered via [`Self::on_found_elsewhere`].
    pub fn off_found_elsewhere(&self, id: u64) -> bool {
        self.wake_pump.borrow().unsubscribe(id)
    }

    /// Synchronously polls for external commits since the last observation, firing registered
    /// `on_found_elsewhere` listeners outside locks and without holding any `RefCell` borrow.
    pub fn poll_external_changes(&self) -> Result<ExternalPollOutcome, HardwoodError> {
        self.poll_pending().map(PendingPoll::deliver)
    }

    pub(crate) fn poll_pending(&self) -> Result<PendingPoll, HardwoodError> {
        self.check_not_reentrant()?;
        if let HardwoodHandle::ReadOnly(cell) = &self.handle {
            let ro = cell.try_borrow().map_err(|_| {
                HardwoodError::InvalidArgument("re-entrant poll_external_changes on ReadOnly HardwoodStore".to_owned())
            })?;
            return Ok(PendingPoll(
                ExternalPollOutcome { found_elsewhere: false, head_seq: ro.seq(), changes: None },
                Vec::new(),
            ));
        }
        let shared = self.wake_pump.borrow().shared_handle();
        poll_shared(&shared, self)
    }

    /// Polls and returns `true` iff any external (non-local, non-maintenance) commit landed since
    /// the previous `changed_elsewhere()` call (`api-decisions.md` §15 `admin.changedElsewhere`).
    pub fn changed_elsewhere(&self) -> Result<bool, HardwoodError> {
        self.check_not_reentrant()?;
        if matches!(self.handle, HardwoodHandle::ReadOnly(_)) {
            return Ok(false);
        }
        let shared = self.wake_pump.borrow().shared_handle();
        self.poll_external_changes()?;
        shared.acknowledge_with(|| Ok(()))
    }

    pub(crate) fn wake_shared_handle(&self) -> elmdb_storage::locks::sync::Arc<crate::wake::WakeShared> {
        self.wake_pump.borrow().shared_handle()
    }

    /// Blocking Rust durability wait: waits until `seq` is `Durable` or `Lost` and returns the
    /// observed state. (Kept in Rust for CLI/tests/internal callers; JS callers use the async
    /// durability worker via `wait_durable_async` / `admin.waitDurable`.)
    pub fn wait_durable(&self, seq: Seq) -> Result<Durability, HardwoodError> {
        self.check_not_reentrant()?;
        if seq == Seq::NONE {
            return Ok(Durability::Durable);
        }
        // Hardwood chooses the epoch commit needed to settle an older sequence
        // under the sync lock (Hold::answered_by). Waiting on a surrogate here
        // and then calling durable(seq) leaves a recovery window between calls
        // in which even a previously durable sequence can read as NotYet.
        Ok(self.require_rw()?.wait_durable(seq)?)
    }

    /// Waits until `seq` is durable, failing with [`HardwoodError::DurabilityLost`] if lost or
    /// [`HardwoodError::DurabilityNotYet`] if durability wait returned `NotYet`.
    pub fn wait_durable_strict(&self, seq: Seq) -> Result<(), HardwoodError> {
        match self.wait_durable(seq)? {
            Durability::Durable => Ok(()),
            Durability::Lost => Err(HardwoodError::DurabilityLost { seq }),
            Durability::NotYet => Err(HardwoodError::DurabilityNotYet { seq }),
        }
    }

    /// Newest committed `Seq` published to the database (`O(1)`).
    ///
    /// Guarded against re-entrancy inside an active write closure on the same directory.
    pub fn committed(&self) -> Result<Seq, HardwoodError> {
        self.check_not_reentrant()?;
        match &self.handle {
            HardwoodHandle::ReadWrite(db) => Ok(db.committed()),
            HardwoodHandle::ReadOnly(cell) => {
                let mut ro = cell.try_borrow_mut().map_err(|_| {
                    HardwoodError::InvalidArgument("re-entrant committed() on ReadOnly HardwoodStore".to_owned())
                })?;
                if matches!(ro.read(|_| Ok::<_, hardwood::Error>(())), Err(hardwood::Error::Expired)) {
                    *ro = hardwood::ReadOnly::open(&self.dir)?;
                }
                Ok(ro.seq())
            }
        }
    }

    /// Returns every `(Seq, Ranges)` published after `after`, or `None` if `after` predates the journal.
    pub fn changes(&self, after: Seq) -> Result<Option<Vec<(Seq, Ranges)>>, HardwoodError> {
        crate::journal::read(self.journal_db()?, after)
    }

    /// The database whose journal is read, which no open write of this thread may be of.
    pub(crate) fn journal_db(&self) -> Result<&Db, HardwoodError> {
        self.check_not_reentrant()?;
        self.require_rw()
    }

    pub(crate) fn feed_journal(&self) -> Result<Option<crate::feed::FeedJournal<'_>>, HardwoodError> {
        self.check_not_reentrant()?;
        Ok(match &self.handle {
            HardwoodHandle::ReadWrite(db) => {
                Some(crate::feed::FeedJournal { db, trimmed: &self.known_trimmed_through, last: &self.last_reading })
            }
            HardwoodHandle::ReadOnly(_) => None,
        })
    }

    /// Blocks until `committed() != after` (published by any process) or `within` elapses,
    /// returning `Ok(Some(head))` when a commit arrived or `Ok(None)` on timeout.
    ///
    /// Note: if crash recovery rolled back `after`, the returned `Seq` may be `< after`; callers
    /// must update their cursor to the returned `Seq` rather than looping with the rolled-back `after`.
    pub fn wait_for_commit(&self, after: Seq, within: Duration) -> Result<Option<Seq>, HardwoodError> {
        self.check_not_reentrant()?;
        Ok(self.require_rw()?.wait_for_commit(after, within)?)
    }

    /// Returns the last background checkpoint failure, if any (`None` once a subsequent checkpoint succeeds).
    #[must_use]
    pub fn checkpoint_failed(&self) -> Option<HardwoodError> {
        match &self.handle {
            HardwoodHandle::ReadWrite(db) => db.checkpoint_failed().map(HardwoodError::from),
            HardwoodHandle::ReadOnly(_) => None,
        }
    }

    /// Begins staging a large value outside the writer lock for later atomic linking via `Tx::link`.
    pub fn stage(&self, len: u64) -> Result<Staged, HardwoodError> {
        self.check_not_reentrant()?;
        Ok(self.require_rw()?.stage(len)?)
    }

    /// Begins bulk-loading a tree outside the writer lock for later atomic planting via `Tx::plant`.
    pub fn load(&self) -> Result<Loading, HardwoodError> {
        self.check_not_reentrant()?;
        Ok(self.require_rw()?.load())
    }
}

/// Helper to bridge `E: From<HardwoodError>` into `hardwood`'s `E: From<hardwood::Error>` bound.
struct DoorErrAdapter<E>(E);

impl<E: From<HardwoodError>> From<hardwood::Error> for DoorErrAdapter<E> {
    fn from(err: hardwood::Error) -> Self {
        Self(E::from(HardwoodError::from(err)))
    }
}

/// Adapter distinguishing `hardwood::Error::Expired` on `ReadOnly` handles so the caller can
/// transparently refresh the handle before returning `HardwoodError::SnapshotExpired`.
enum ReadErrAdapter<E> {
    Inner(E),
    Expired,
}

impl<E: From<HardwoodError>> From<hardwood::Error> for ReadErrAdapter<E> {
    fn from(err: hardwood::Error) -> Self {
        if matches!(err, hardwood::Error::Expired) {
            Self::Expired
        } else {
            Self::Inner(E::from(HardwoodError::from(err)))
        }
    }
}

/// Returns the exact `Seq` that the currently open write transaction `tx` will receive on commit
/// via native `hardwood::Tx::seq()`.
pub fn tx_commit_seq(tx: &Tx<'_, '_>) -> Result<Seq, HardwoodError> {
    Ok(tx.seq()?)
}

/// Verifies that the active write transaction's `reads_from()` and commit sequence stay within
/// the JavaScript safe-integer epoch bound (`epoch < 2^21`) before any mutation is written.
pub(crate) fn check_tx_seq_in_js_safe_range(tx: &Tx<'_, '_>) -> Result<(Seq, Seq), HardwoodError> {
    let base = tx.reads_from()?;
    let _ = seq_to_js_safe(base)?;
    let next = tx.seq()?;
    let _ = seq_to_js_safe(next)?;
    Ok((base, next))
}

/// Reads `meta["replacement_epoch"]` from a `Snap` (`0` when absent).
pub(crate) fn read_replacement_epoch_snap(snap: &mut Snap<'_>) -> Result<u64, HardwoodError> {
    match snap.get(TREE_META, META_REPLACEMENT_EPOCH)? {
        Some(bytes) => decode_meta_u64(&bytes, "replacement_epoch"),
        None => Ok(0),
    }
}

/// Reads `meta["replacement_epoch"]` from an open `Tx` (`0` when absent).
pub(crate) fn read_replacement_epoch_tx(tx: &mut Tx<'_, '_>) -> Result<u64, HardwoodError> {
    match tx.get(TREE_META, META_REPLACEMENT_EPOCH)? {
        Some(bytes) => decode_meta_u64(&bytes, "replacement_epoch"),
        None => Ok(0),
    }
}

fn read_prefix_from_reader(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut total = 0usize;
    while total < buf.len() {
        match reader.read(&mut buf[total..]) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(total)
}

#[cfg(test)]
mod store_unit_tests {
    use super::*;

    struct MockReader {
        steps: Vec<std::io::Result<Vec<u8>>>,
    }

    impl Read for MockReader {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            assert!(!buf.is_empty(), "read_prefix_from_reader must stop once buffer is full");
            if self.steps.is_empty() {
                return Ok(0);
            }
            match self.steps.remove(0) {
                Ok(chunk) => {
                    let n = chunk.len().min(buf.len());
                    buf[..n].copy_from_slice(&chunk[..n]);
                    Ok(n)
                }
                Err(e) => Err(e),
            }
        }
    }

    #[test]
    fn read_prefix_from_reader_retries_interrupted_accumulates_partials_and_propagates_io_errors() {
        let mut r = MockReader {
            steps: vec![
                Ok(vec![1, 2]),
                Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "eintr")),
                Ok(vec![3, 4, 5]),
            ],
        };
        let mut buf = [0u8; 8];
        assert_eq!(read_prefix_from_reader(&mut r, &mut buf).unwrap(), 5);
        assert_eq!(&buf[..5], &[1, 2, 3, 4, 5]);

        let mut r_full = MockReader { steps: vec![Ok(vec![9; 8]), Ok(vec![7; 4])] };
        let mut buf_full = [0u8; 8];
        assert_eq!(read_prefix_from_reader(&mut r_full, &mut buf_full).unwrap(), 8);
        assert_eq!(buf_full, [9; 8]);

        let mut r_err =
            MockReader { steps: vec![Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied"))] };
        assert_eq!(
            read_prefix_from_reader(&mut r_err, &mut buf).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn read_only_handle_methods_and_error_adapters() {
        assert!(matches!(ReadErrAdapter::<HardwoodError>::from(hardwood::Error::Expired), ReadErrAdapter::Expired));
        assert!(matches!(
            ReadErrAdapter::<HardwoodError>::from(hardwood::Error::Poisoned),
            ReadErrAdapter::Inner(HardwoodError::Poisoned(_))
        ));
        assert!(matches!(
            elmdb_storage::StorageError::from(HardwoodError::ReadOnly),
            elmdb_storage::StorageError::ReadOnly
        ));

        let dir = tempfile::tempdir().expect("tempdir");
        let committed_seq = {
            let rw = HardwoodStore::open(dir.path()).expect("open rw");
            let ((), c) = rw
                .write(|tx| {
                    let next_seq = tx_commit_seq(tx)?;
                    tx.put(crate::layout::TREE_ENTITIES, b"a", b"1")?;
                    crate::feed::write_feed_entries_tx(
                        tx,
                        next_seq,
                        &[crate::feed::FeedDeltaEntry { entity_id: "e1".to_owned(), type_id: 1, destroyed: false }],
                    )?;
                    Ok::<_, HardwoodError>(())
                })
                .expect("write");
            rw.wait_durable_strict(c.seq).expect("sync");
            assert_eq!(rw.wait_for_commit(c.seq, Duration::from_millis(2)).expect("timeout"), None);
            rw.close();
            c.seq
        };

        let ro = HardwoodStore::open_read_only(dir.path()).expect("open_read_only");
        assert!(ro.is_read_only());
        assert_eq!(ro.committed().expect("committed"), committed_seq);
        let (v1, s1) = ro.read(|s| Ok::<_, HardwoodError>(s.get(crate::layout::TREE_ENTITIES, b"a")?)).expect("read");
        assert_eq!(v1.as_deref(), Some(&b"1"[..]));
        assert_eq!(s1, committed_seq);
        let (v2, s2) =
            ro.read_kept(|s| Ok::<_, HardwoodError>(s.get(crate::layout::TREE_ENTITIES, b"a")?)).expect("read_kept");
        assert_eq!(v2.as_deref(), Some(&b"1"[..]));
        assert_eq!(s2, committed_seq);

        // High #1: `changed_since` on `ReadOnly` must return complete feed entries without poisoning
        // `known_trimmed_through`.
        let page = ro
            .changed_since(&[1], &crate::feed::ChangedPosition::at(Seq::NONE), 10)
            .expect("changed_since on ReadOnly");
        assert!(page.complete, "changed_since on ReadOnly must report complete=true");
        assert_eq!(page.ids, vec!["e1".to_owned()]);
        assert_eq!(ro.known_trimmed_through(), None);

        // Low #8: re-entrant ReadOnly calls fail closed with InvalidArgument instead of panicking.
        ro.read(|_| {
            assert!(matches!(ro.committed(), Err(HardwoodError::InvalidArgument(_))));
            assert!(matches!(ro.poll_external_changes(), Err(HardwoodError::InvalidArgument(_))));
            assert!(matches!(ro.read(|_| Ok::<_, HardwoodError>(())), Err(HardwoodError::InvalidArgument(_))));
            Ok::<_, HardwoodError>(())
        })
        .expect("outer read");

        assert_eq!(ro.replaced_elsewhere().expect("replaced_elsewhere"), None);
        assert!(ro.adopt_replacement(0).expect("adopt current"));
        assert!(!ro.adopt_replacement(99).expect("adopt wrong"));
        assert_eq!(ro.durable(Seq::NONE).expect("durable none"), Durability::Durable);
        assert_eq!(ro.durable(committed_seq).expect("durable seq"), Durability::NotYet);
        assert_eq!(ro.wait_durable(Seq::NONE).expect("wait none"), Durability::Durable);
        assert!(matches!(ro.wait_durable(committed_seq), Err(HardwoodError::ReadOnly)));
        assert!(!ro.changed_elsewhere().expect("changed_elsewhere"));
        let poll = ro.poll_external_changes().expect("poll_external_changes");
        assert!(!poll.found_elsewhere);
        assert_eq!(poll.head_seq, committed_seq);
        assert!(poll.changes.is_none());
        assert!(matches!(ro.changes(Seq::NONE), Err(HardwoodError::ReadOnly)));
        assert!(ro.checkpoint_failed().is_none());

        assert!(matches!(ro.read_tracked(|_| Ok::<_, HardwoodError>(())), Err(HardwoodError::ReadOnly)));
        assert!(matches!(ro.write(|_| Ok::<_, HardwoodError>(())), Err(HardwoodError::ReadOnly)));
        assert!(matches!(ro.write_replacement(|_, _| Ok::<_, HardwoodError>(())), Err(HardwoodError::ReadOnly)));
        assert!(matches!(ro.begin_unit(), Err(HardwoodError::ReadOnly)));
        assert!(matches!(ro.on_found_elsewhere(std::sync::Arc::new(|_| {})), Err(HardwoodError::ReadOnly)));
        assert!(matches!(ro.wait_for_commit(Seq::NONE, Duration::from_millis(1)), Err(HardwoodError::ReadOnly)));
        assert!(matches!(ro.stage(8), Err(HardwoodError::ReadOnly)));
        assert!(matches!(ro.load(), Err(HardwoodError::ReadOnly)));

        // Low #7: wait_durable_async order: Seq::NONE -> Ok(Durable), non-NONE -> Err(ReadOnly), closed -> Err(Closed).
        let seen_none = std::sync::Arc::new(std::sync::Mutex::new(None));
        let seen_none_c = std::sync::Arc::clone(&seen_none);
        ro.wait_durable_async(
            Seq::NONE,
            Box::new(move |res| {
                *seen_none_c.lock().unwrap() = Some(res.is_ok());
            }),
        );
        assert_eq!(*seen_none.lock().unwrap(), Some(true));

        let seen = std::sync::Arc::new(std::sync::Mutex::new(None));
        let seen_c = std::sync::Arc::clone(&seen);
        ro.wait_durable_async(
            committed_seq,
            Box::new(move |res| {
                *seen_c.lock().unwrap() = Some(matches!(res, Err(HardwoodError::ReadOnly)));
            }),
        );
        assert_eq!(*seen.lock().unwrap(), Some(true));

        // High #2: trigger real `hardwood::Error::Expired` on `ReadOnly` by advancing 2 clean-close
        // checkpoints on separate writer opens, then verify `run_read_only_snap` refreshes cleanly.
        let mut last_seq = committed_seq;
        for step in 0u8..2 {
            let rw_adv = HardwoodStore::open(dir.path()).expect("open checkpoint writer");
            let key = format!("cp-{step}");
            let ((), c) = rw_adv
                .write(|tx| {
                    tx.put(crate::layout::TREE_ENTITIES, key.as_bytes(), b"ok")?;
                    Ok::<_, HardwoodError>(())
                })
                .expect("write checkpoint row");
            last_seq = c.seq;
            rw_adv.close();
        }
        // H6: pre-flight expired `ReadOnly` refreshes transparently in 1 call before invoking the
        // closure, while 2 checkpoints occurring *inside* the closure return `SnapshotExpired` and
        // refresh cleanly on the next call.
        let (v_after, seq_after) = ro
            .read(|s| Ok::<_, HardwoodError>(s.get(crate::layout::TREE_ENTITIES, b"cp-1")?))
            .expect("pre-flight expired ReadOnly refreshes transparently");
        assert_eq!(v_after.as_deref(), Some(&b"ok"[..]));
        assert!(seq_after >= last_seq, "refreshed ReadOnly must see latest checkpoint/commits");
        assert_eq!(ro.committed().expect("committed after expire"), seq_after);

        let mid_exp_err = ro
            .read(|s| {
                let _ = s.get(crate::layout::TREE_ENTITIES, b"a")?;
                for step in 2u8..4 {
                    let rw_adv = HardwoodStore::open(dir.path()).expect("open checkpoint writer mid-snap");
                    let key = format!("cp-{step}");
                    rw_adv
                        .write(|tx| {
                            tx.put(crate::layout::TREE_ENTITIES, key.as_bytes(), b"mid")?;
                            Ok::<_, HardwoodError>(())
                        })
                        .expect("write mid checkpoint row");
                    rw_adv.close();
                }
                Ok::<_, HardwoodError>(())
            })
            .expect_err("2 clean-close checkpoints inside closure must return SnapshotExpired");
        assert!(matches!(mid_exp_err, HardwoodError::SnapshotExpired(_)), "got {mid_exp_err:?}");
        let (v_mid, _) = ro
            .read(|s| Ok::<_, HardwoodError>(s.get(crate::layout::TREE_ENTITIES, b"cp-3")?))
            .expect("read after mid-closure expire");
        assert_eq!(v_mid.as_deref(), Some(&b"mid"[..]));

        // Low #7: closed ReadOnly wait_durable_async returns Err(Closed).
        ro.shutdown_workers();
        let seen_closed = std::sync::Arc::new(std::sync::Mutex::new(None));
        let seen_closed_c = std::sync::Arc::clone(&seen_closed);
        ro.wait_durable_async(
            committed_seq,
            Box::new(move |res| {
                *seen_closed_c.lock().unwrap() = Some(matches!(res, Err(HardwoodError::Closed)));
            }),
        );
        assert_eq!(*seen_closed.lock().unwrap(), Some(true));
        ro.close();
    }

    #[test]
    fn stage1a_preflight_journal_segments_handles_partial_header_and_gaps() {
        let dir = tempfile::tempdir().expect("tempdir");
        let rw = HardwoodStore::open(dir.path()).expect("open rw");
        let ((), c) = rw
            .write(|tx| {
                tx.put(crate::layout::TREE_ENTITIES, b"k", b"v")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write");
        rw.wait_durable_strict(c.seq).expect("sync");
        rw.close();

        // Extract DB ID from the 36-byte data header.
        let data_bytes = std::fs::read(dir.path().join("data")).expect("read data");
        let mut db_id = [0u8; 16];
        db_id.copy_from_slice(&data_bytes[16..32]);

        // 1. Valid partial prefix on highest segment (seg 1) alongside valid seg 0 -> Ok.
        let seg1 = dir.path().join("journal-0000000000000001");
        let mut partial_hdr = Vec::from(&crate::layout::HARDWOOD_JOURNAL_MAGIC[..]);
        partial_hdr.extend_from_slice(&crate::layout::HARDWOOD_FORMAT_VERSION.to_le_bytes());
        std::fs::write(&seg1, &partial_hdr).expect("write partial seg1");
        preflight_journal_segments(dir.path(), db_id).expect("partial prefix on highest segment allowed");

        // 2. Corrupt garbage on highest segment -> Corrupted.
        std::fs::write(&seg1, b"corrupt-garbage-header").expect("write corrupt seg1");
        let err = preflight_journal_segments(dir.path(), db_id).expect_err("corrupt highest segment rejected");
        assert!(matches!(err, HardwoodError::Corrupted(_)), "got {err:?}");

        // 3. Consecutive-run slicing: a gap isolates stale pre-gap segments (corrupt seg 0 + valid seg 2 & 3).
        let _ = std::fs::remove_file(&seg1);
        let seg0 = dir.path().join("journal-0000000000000000");
        std::fs::write(&seg0, b"stale-pre-gap-corrupt").expect("corrupt pre-gap seg0");
        let make_header = |seg_num: u64| {
            let mut h = [0u8; crate::layout::HARDWOOD_JOURNAL_HEADER_BYTES];
            h[..8].copy_from_slice(crate::layout::HARDWOOD_JOURNAL_MAGIC);
            h[8..12].copy_from_slice(&crate::layout::HARDWOOD_FORMAT_VERSION.to_le_bytes());
            h[16..32].copy_from_slice(&db_id);
            h[32..40].copy_from_slice(&seg_num.to_le_bytes());
            let crc = crate::layout::crc32c_castagnoli(&h[..40]);
            h[40..44].copy_from_slice(&crc.to_le_bytes());
            h
        };
        std::fs::write(dir.path().join("journal-0000000000000002"), make_header(2)).expect("seg2");
        std::fs::write(dir.path().join("journal-0000000000000003"), make_header(3)).expect("seg3");
        preflight_journal_segments(dir.path(), db_id).expect("pre-gap segment ignored; valid run [2, 3] accepted");

        // Corrupting seg 2 inside the active consecutive run [2, 3] MUST fail!
        std::fs::write(dir.path().join("journal-0000000000000002"), b"bad-seg-2").expect("corrupt seg2");
        let err2 = preflight_journal_segments(dir.path(), db_id).expect_err("corrupt segment in active run rejected");
        assert!(matches!(err2, HardwoodError::Corrupted(_)), "got {err2:?}");
    }

    /// Two processes can both find no database and then open the one that either of them made.
    #[test]
    fn a_sync_of_its_own_commits_waits_for_no_write_whoever_made_the_database() {
        use std::sync::mpsc::channel;
        for _ in 0..30 {
            let dir = tempfile::tempdir().expect("tempdir");
            let together = std::sync::Barrier::new(2);
            let open = || {
                together.wait();
                HardwoodStore::open(dir.path()).expect("open")
            };
            let (commits, committed) = channel();
            let (writes, writing) = channel();
            let (syncs, synced) = channel();
            std::thread::scope(|threads| {
                threads.spawn(move || {
                    let store = open();
                    committed.recv().expect("a commit elsewhere");
                    let in_time = store.write(|_| {
                        writes.send(()).expect("send");
                        Ok::<_, HardwoodError>(synced.recv_timeout(Duration::from_secs(10)).is_ok())
                    });
                    assert!(in_time.expect("write").0, "the sync waited for the write");
                });
                threads.spawn(move || {
                    let store = open();
                    let put = store.write(|tx| tx.put(b"t", b"k", b"v").map_err(HardwoodError::from));
                    commits.send(()).expect("send");
                    writing.recv().expect("a write elsewhere");
                    store.sync_own_commits(put.expect("commit").1.seq);
                    let _ = syncs.send(());
                });
            });
        }
    }

    #[test]
    fn a_new_database_begins_with_a_commit_that_is_durable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = HardwoodStore::open(dir.path()).expect("open");
        assert_eq!(store.committed().expect("head"), Seq::new(1, 1));
        assert_eq!(store.durable(Seq::new(1, 1)).expect("durable"), Durability::Durable);
        assert_eq!(store.wake_shared_handle().own_commits(), None);
    }
}
