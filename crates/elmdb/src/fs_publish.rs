use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};

use elmdb_hardwood::backup::BACKUP_MARKER;
use elmdb_storage::sync_dir;
use elmdb_wire::{ElmdbError, ErrorCode, Result};

use crate::BackupInto;

/// Returns the parent directory of `path`, defaulting to `.` when `path` is a bare filename.
pub(crate) fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

/// Resolves `path` to a canonicalized path even if trailing path components do not exist yet,
/// walking components left-to-right and canonicalizing every existing prefix *before* applying `..`
/// so symlinks cannot be folded away lexically before resolution.
///
/// Rejects `..` after a nonexistent path segment and rejects dangling symlinks (fail-closed).
fn resolve_path_preserving_missing(path: &Path) -> Result<PathBuf> {
    if let Ok(canon) = fs::canonicalize(path) {
        return Ok(canon);
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot resolve current directory: {e}")))?
            .join(path)
    };
    let mut resolved = PathBuf::new();
    let mut missing_started = false;
    for comp in abs.components() {
        match comp {
            Component::Prefix(p) => resolved.push(p.as_os_str()),
            Component::RootDir => resolved.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if missing_started {
                    return Err(ElmdbError::new(
                        ErrorCode::InvalidArgument,
                        format!("path '{}' cannot traverse '..' after a nonexistent segment", path.display()),
                    ));
                }
                resolved = fs::canonicalize(&resolved).map_err(|e| {
                    ElmdbError::new(ErrorCode::Io, format!("cannot canonicalize '{}': {e}", resolved.display()))
                })?;
                resolved.pop();
            }
            Component::Normal(seg) => {
                resolved.push(seg);
                if !missing_started {
                    match fs::canonicalize(&resolved) {
                        Ok(canon) => resolved = canon,
                        Err(e) if e.kind() == ErrorKind::NotFound => {
                            if let Ok(meta) = fs::symlink_metadata(&resolved)
                                && meta.file_type().is_symlink()
                            {
                                return Err(ElmdbError::new(
                                    ErrorCode::InvalidArgument,
                                    format!("cannot publish through dangling symlink '{}'", resolved.display()),
                                ));
                            }
                            missing_started = true;
                        }
                        Err(e) => {
                            return Err(ElmdbError::new(
                                ErrorCode::Io,
                                format!("cannot canonicalize '{}': {e}", resolved.display()),
                            ));
                        }
                    }
                }
            }
        }
    }
    Ok(resolved)
}

/// Rejects publishing into `source_dir` itself, any descendant inside `source_dir`,
/// or any ancestor containing `source_dir`.
pub(crate) fn ensure_not_self_or_descendant(source_dir: &Path, target: &Path) -> Result<()> {
    #[cfg(unix)]
    if let (Ok(sm), Ok(tm)) = (fs::metadata(source_dir), fs::metadata(target)) {
        use std::os::unix::fs::MetadataExt;
        if (sm.dev(), sm.ino()) == (tm.dev(), tm.ino()) {
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                format!("cannot publish into live database directory '{}'", target.display()),
            ));
        }
    }

    let src_canon = fs::canonicalize(source_dir)
        .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot canonicalize database directory: {e}")))?;
    let target_resolved = resolve_path_preserving_missing(target)?;
    if target_resolved.starts_with(&src_canon) || src_canon.starts_with(&target_resolved) {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("cannot publish into live database directory, ancestor, or subdirectory '{}'", target.display()),
        ));
    }
    Ok(())
}

/// Rejects `path_b` when it equals, contains, or lies inside `path_a` (even when `path_b` does not exist yet).
pub(crate) fn ensure_paths_disjoint(path_a: &Path, path_b: &Path) -> Result<()> {
    let a_resolved = resolve_path_preserving_missing(path_a)?;
    let b_resolved = resolve_path_preserving_missing(path_b)?;
    if b_resolved.starts_with(&a_resolved) || a_resolved.starts_with(&b_resolved) {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("paths '{}' and '{}' must not overlap", path_a.display(), path_b.display()),
        ));
    }
    Ok(())
}

/// Publish the fully synced sibling via an atomic no-replace move or hard link.
/// Filesystems without either operation must refuse publication. A copy to the
/// final name would expose a partial dump to readers or leave one after a crash.
pub(crate) fn atomic_publish_file_no_overwrite(tmp: tempfile::TempPath, target: &Path) -> Result<()> {
    elmdb_storage::failure_point!(
        FS_PUBLISH_RENAME at parent_dir(target),
        ElmdbError::new(ErrorCode::Io, format!("injected fs_publish failure for '{}'", target.display()))
    );
    tmp.persist_noclobber(target).map_err(|e| {
        let code = if e.error.kind() == ErrorKind::AlreadyExists { ErrorCode::AlreadyExists } else { ErrorCode::Io };
        ElmdbError::new(code, format!("cannot publish file '{}': {}", target.display(), e.error))
    })?;
    sync_dir(parent_dir(target))?;
    Ok(())
}

/// Strips trailing path separators and rejects targets ending in `.`, `..`, root, or a symlink.
///
/// Checking `symlink_metadata` on the trailing-separator-stripped path ensures `lstat(2)` / Win32
/// inspects the symlink itself instead of following `link/` to its target directory.
pub(crate) fn normalize_non_symlink_target_dir(target_dir: &Path) -> Result<(PathBuf, Option<fs::Metadata>)> {
    // Reject trailing `/.` / `\.` explicitly because `Path::components()` silently drops non-leading `CurDir`
    // (empty paths, bare `.`, `..`, and root are caught by `components().next_back()` below).
    let raw = target_dir.to_string_lossy();
    let trimmed = raw.trim_end_matches(['/', '\\']);
    if trimmed.ends_with("/.") || trimmed.ends_with("\\.") {
        return Err(ElmdbError::new(
            ErrorCode::InvalidArgument,
            format!("invalid publish target directory '{}'", target_dir.display()),
        ));
    }
    match target_dir.components().next_back() {
        Some(Component::Normal(_)) => {}
        _ => {
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                format!("invalid publish target directory '{}'", target_dir.display()),
            ));
        }
    }
    let clean: PathBuf = target_dir.components().collect();
    match fs::symlink_metadata(&clean) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(ElmdbError::new(
                    ErrorCode::InvalidArgument,
                    format!("refusing to publish into symlink target '{}'", target_dir.display()),
                ));
            }
            Ok((clean, Some(meta)))
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok((clean, None)),
        Err(e) => Err(ElmdbError::new(
            ErrorCode::Io,
            format!("cannot inspect target directory '{}': {e}", target_dir.display()),
        )),
    }
}

/// Atomically publishes a pre-synced sibling staging directory `staging` to `target_dir`,
/// accepting only a non-existent or empty `target_dir`, and fsyncs both `staging` and `parent`.
pub(crate) fn atomic_publish_dir_new(staging: &Path, target_dir: &Path) -> Result<()> {
    let (clean_target, _existing) = normalize_non_symlink_target_dir(target_dir)?;
    let target_dir = clean_target.as_path();

    sync_dir(staging)?;

    elmdb_storage::failure_point!(
        FS_PUBLISH_RENAME at parent_dir(target_dir),
        ElmdbError::new(ErrorCode::Io, format!("injected fs_publish dir failure for '{}'", target_dir.display()))
    );

    #[cfg(unix)]
    {
        // POSIX `rename(2)` atomically replaces an existing empty directory in a single syscall
        // and rejects a non-empty directory or non-directory with `ENOTEMPTY` / `EEXIST` / `ENOTDIR`.
        match fs::rename(staging, target_dir) {
            Ok(()) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::DirectoryNotEmpty | ErrorKind::AlreadyExists | ErrorKind::NotADirectory
                ) =>
            {
                return Err(ElmdbError::new(
                    ErrorCode::AlreadyExists,
                    format!("target directory '{}' is not empty", target_dir.display()),
                ));
            }
            Err(e) => {
                return Err(ElmdbError::new(
                    ErrorCode::Io,
                    format!("cannot move directory into place '{}': {e}", target_dir.display()),
                ));
            }
        }
    }

    #[cfg(not(unix))]
    {
        let removed_empty = if target_dir.exists() {
            match fs::remove_dir(target_dir) {
                Ok(()) => true,
                Err(e) if e.kind() == ErrorKind::DirectoryNotEmpty => {
                    return Err(ElmdbError::new(
                        ErrorCode::AlreadyExists,
                        format!("target directory '{}' is not empty", target_dir.display()),
                    ));
                }
                Err(e) => {
                    return Err(ElmdbError::new(
                        ErrorCode::Io,
                        format!("cannot prepare empty target directory '{}': {e}", target_dir.display()),
                    ));
                }
            }
        } else {
            false
        };
        if let Err(e) = fs::rename(staging, target_dir) {
            if removed_empty {
                let _ = fs::create_dir(target_dir);
            }
            let code = if matches!(e.kind(), ErrorKind::DirectoryNotEmpty | ErrorKind::AlreadyExists) {
                ErrorCode::AlreadyExists
            } else {
                ErrorCode::Io
            };
            return Err(ElmdbError::new(
                code,
                format!("cannot move directory into place '{}': {e}", target_dir.display()),
            ));
        }
    }

    sync_dir(parent_dir(target_dir))?;
    Ok(())
}

/// Use atomic directory exchange where available. Otherwise keep the displaced
/// generation in the private run directory until the new target is durable.
fn atomic_publish_dir_replace<F>(
    run: &mut tempfile::TempDir,
    staging: &Path,
    target_dir: &Path,
    swap_fn: F,
) -> Result<()>
where
    F: FnOnce(&Path, &Path) -> std::io::Result<()>,
{
    let (clean_target, existing) = normalize_non_symlink_target_dir(target_dir)?;
    let target_dir = clean_target.as_path();
    if existing.is_none() {
        return atomic_publish_dir_new(staging, target_dir);
    }

    // Drop `ReadDir` immediately before renaming/removing so Windows never hits `ERROR_ACCESS_DENIED`
    // / `ERROR_SHARING_VIOLATION` from an open directory search handle.
    let is_empty = fs::read_dir(target_dir)
        .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot read backup target: {e}")))?
        .next()
        .is_none();
    if is_empty {
        return atomic_publish_dir_new(staging, target_dir);
    }

    let _lease = elmdb_hardwood::backup::BackupLease::for_publication(&target_dir.join(BACKUP_MARKER)).map_err(
        |err| match err.kind() {
            ErrorKind::NotFound => ElmdbError::new(
                ErrorCode::AlreadyExists,
                format!(
                    "refusing to overwrite non-backup directory '{}' (missing {BACKUP_MARKER})",
                    target_dir.display()
                ),
            ),
            ErrorKind::WouldBlock => ElmdbError::new(
                ErrorCode::AlreadyExists,
                format!("backup target '{}' is busy, close open handles and retry", target_dir.display()),
            ),
            _ => ElmdbError::new(ErrorCode::Io, format!("cannot lock backup target: {err}")),
        },
    )?;

    sync_dir(staging)?;

    let parent = parent_dir(target_dir);
    let run_dir = parent_dir(staging);
    sync_dir(run_dir)?;
    match swap_fn(staging, target_dir) {
        Ok(()) => {
            // The run owns the displaced generation at `staging` until both
            // directories have been synchronized.
            run.disable_cleanup(true);
            sync_dir(parent)?;
            sync_dir(run_dir)?;
            run.disable_cleanup(false);
            return Ok(());
        }
        Err(e) if elmdb_os::is_swap_unsupported(&e) => {}
        Err(e) => {
            return Err(ElmdbError::new(ErrorCode::Io, format!("cannot atomically swap backup into place: {e}")));
        }
    }

    let displaced = run_dir.join("old");
    // Windows requires closing our own marker before moving the directory.
    // Open readers still deny deletion through their directory handles.
    #[cfg(windows)]
    drop(_lease);
    fs::rename(target_dir, &displaced)
        .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot stage old backup for swap: {e}")))?;
    run.disable_cleanup(true);
    // Make recovery possible before attempting the second rename.
    sync_dir(run_dir)?;
    sync_dir(parent)?;
    if let Err(e) = fs::rename(staging, target_dir) {
        // A failed rollback must leave the old copy and its ownership record
        // available to the next retry, even when a new target already exists.
        if atomic_publish_dir_new(&displaced, target_dir).is_ok() {
            run.disable_cleanup(false);
        }
        return Err(ElmdbError::new(ErrorCode::Io, format!("cannot move backup into place: {e}")));
    }
    sync_dir(parent)?;
    sync_dir(run_dir)?;
    run.disable_cleanup(false);
    Ok(())
}

const RUN_PREFIX: &str = ".elmdb-run-";

/// A directory prefix is never proof of ownership. The lock file binds an
/// exclusively created run to its exact sibling destination. Compare native
/// names as bytes so recovery never trims, decodes or guesses a pathname.
fn owner_record(run_key: &str, target: &Path) -> Vec<u8> {
    let name = target.file_name().expect("a target with a name");
    [b"elmdb-run\0".as_slice(), run_key.as_bytes(), b"\0", name.as_encoded_bytes(), b"\0"].concat()
}

/// Whether a run that ended early left the backup it displaced in `old`, of which the file system says `found`. `None`
/// if that is not clear, as after an I/O error. Such a run is left as it is, since it may hold the only copy.
fn holds_displaced(old: &Path, found: std::io::Result<fs::Metadata>) -> Option<bool> {
    match found {
        Ok(m) if m.is_dir() => fs::symlink_metadata(old.join(BACKUP_MARKER)).is_ok_and(|m| m.is_file()).then_some(true),
        Err(err) if err.kind() == ErrorKind::NotFound => Some(false),
        _ => None,
    }
}

/// A private directory beside the target in which a backup, dump or load prepares its output. It goes when the run
/// ends. One that a killed process left goes with the next run for the same target that succeeds.
pub(crate) struct PublishRun {
    // Drop the lock before TempDir cleanup, including on Windows.
    owner: fs::File,
    dir: tempfile::TempDir,
    target: PathBuf,
    abandoned: Vec<(fs::File, PathBuf)>,
}

impl PublishRun {
    /// For a database, which needs the locks of its filesystem as this does.
    pub(crate) fn acquire(target: &Path) -> Result<Self> {
        Self::acquire_with(target, false, fs::File::lock)
    }

    /// For a file, which a filesystem without locks can hold as well. If the run is killed there, its directory stays.
    pub(crate) fn acquire_for_file(target: &Path) -> Result<Self> {
        Self::acquire_with(target, true, fs::File::lock)
    }

    fn acquire_with(target: &Path, for_file: bool, lock: impl Fn(&fs::File) -> std::io::Result<()>) -> Result<Self> {
        let parent = parent_dir(target);
        let name = target.file_name().map(std::ffi::OsStr::as_encoded_bytes);
        if name.is_none_or(|name| name.starts_with(RUN_PREFIX.as_bytes())) {
            return Err(ElmdbError::new(
                ErrorCode::InvalidArgument,
                format!(
                    "cannot publish to '{}': it needs a name that does not begin with {RUN_PREFIX}",
                    target.display()
                ),
            ));
        }
        let dir = tempfile::Builder::new().prefix(RUN_PREFIX).tempdir_in(parent).map_err(|e| {
            ElmdbError::new(ErrorCode::Io, format!("cannot create a run directory beside '{}': {e}", target.display()))
        })?;
        let owner = fs::File::create_new(dir.path().join("owner"))
            .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot create the run's record: {e}")))?;
        let locked = match lock(&owner) {
            Ok(()) => true,
            Err(e) if for_file && elmdb_os::is_lock_unsupported(&e) => false,
            Err(e) => return Err(ElmdbError::new(ErrorCode::Io, format!("cannot lock the run: {e}"))),
        };
        let mut run = Self { owner, dir, target: target.to_owned(), abandoned: Vec::new() };
        // Without a lock nothing shows that the run goes on. Without a record no other run takes its directory.
        if locked {
            let record = owner_record(run.run_key(), target);
            run.owner
                .write_all(&record)
                .and_then(|()| run.owner.sync_all())
                .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot write the run's record: {e}")))?;
        }
        sync_dir(run.dir.path())?;
        sync_dir(parent)?;
        run.recover()?;
        Ok(run)
    }

    fn run_key(&self) -> &str {
        self.dir.path().file_name().and_then(|n| n.to_str()).expect("generated ASCII run name")
    }

    pub(crate) fn path(&self) -> &Path {
        self.dir.path()
    }

    pub(crate) fn staging(&self) -> PathBuf {
        self.path().join("new")
    }

    fn recover(&mut self) -> Result<()> {
        let target = self.target.as_path();
        let entries = fs::read_dir(parent_dir(target))
            .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot read the directory of the target: {e}")))?;
        for entry in entries.flatten() {
            let Ok(key) = entry.file_name().into_string() else { continue };
            if !key.starts_with(RUN_PREFIX) || key == self.run_key() || !entry.file_type().is_ok_and(|t| t.is_dir()) {
                continue;
            }
            let path = entry.path();
            let owner = path.join("owner");
            if !fs::symlink_metadata(&owner).is_ok_and(|m| m.is_file()) {
                continue;
            }
            let Ok(mut file) = fs::File::options().read(true).write(true).open(&owner) else { continue };
            if file.try_lock().is_err() {
                continue;
            }
            let expected = owner_record(&key, target);
            let mut actual = Vec::new();
            if (&mut file).take(expected.len() as u64 + 1).read_to_end(&mut actual).is_err() || actual != expected {
                continue;
            }

            let old = path.join("old");
            let Some(displaced) = holds_displaced(&old, fs::symlink_metadata(&old)) else { continue };
            if displaced {
                // Publication accepts a caller-recreated empty directory. Restore
                // before copying, so a failed retry still leaves the backup usable.
                let (_, existing) = normalize_non_symlink_target_dir(target)?;
                // A file in its place has no entries to read, and stays.
                if existing.is_none() || fs::read_dir(target).is_ok_and(|mut entries| entries.next().is_none()) {
                    atomic_publish_dir_new(&old, target)?;
                }
            }
            // A target already existing does not establish a successful swap.
            // Hold the prior run until this operation publishes a complete copy.
            self.abandoned.push((file, path));
        }
        Ok(())
    }

    pub(crate) fn publish(self, into: BackupInto) -> Result<()> {
        self.publish_with(into, elmdb_os::swap_dirs_atomic)
    }

    fn publish_with<F>(mut self, into: BackupInto, swap_fn: F) -> Result<()>
    where
        F: FnOnce(&Path, &Path) -> std::io::Result<()>,
    {
        let staging = self.staging();
        match into {
            BackupInto::New => atomic_publish_dir_new(&staging, &self.target)?,
            BackupInto::Backups => atomic_publish_dir_replace(&mut self.dir, &staging, &self.target, swap_fn)?,
        }
        self.finish();
        Ok(())
    }

    /// Removes what earlier runs left, once the target is in place.
    pub(crate) fn finish(mut self) {
        for (owner, path) in self.abandoned.drain(..) {
            drop(owner);
            let _ = fs::remove_dir_all(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generation(path: &Path, data: &[u8]) {
        fs::create_dir(path).unwrap();
        fs::write(path.join(BACKUP_MARKER), b"elmdb-backup\n").unwrap();
        fs::write(path.join("data"), data).unwrap();
    }

    // Preserve the exact disk state after the first fallback rename, including
    // the ownership record, while releasing the OS lock as on process exit.
    fn interrupt(target: &Path) -> PathBuf {
        let mut run = PublishRun::acquire(target).unwrap();
        assert_eq!(run.dir.path().file_name().unwrap(), run.run_key());
        generation(&run.staging(), b"incoming");
        let path = run.dir.path().to_owned();
        fs::rename(target, path.join("old")).unwrap();
        run.dir.disable_cleanup(true);
        path
    }

    #[test]
    fn recover_missing_or_empty_target_before_copy_even_on_failed_retry() {
        use crate::{Database, OpenOptions};

        for recreate in [false, true] {
            let parent = tempfile::tempdir().unwrap();
            let db = Database::open(parent.path().join("live"), OpenOptions::default()).unwrap();
            let target = parent.path().join("latest");
            db.set_counter("generation", 1).unwrap();
            db.backup_into(&target, BackupInto::New).unwrap();
            let abandoned = interrupt(&target);
            if recreate {
                fs::create_dir(&target).unwrap();
            }
            db.set_counter("generation", 2).unwrap();
            let retry = PublishRun::acquire(&target).unwrap();
            // No new copy was produced. Publication must fail without losing the old one.
            assert_eq!(retry.publish(BackupInto::Backups).unwrap_err().code, ErrorCode::Io);
            let read_generation = || {
                let copy =
                    Database::open_existing(&target, OpenOptions { read_only: true, ..Default::default() }).unwrap();
                let value = copy.get_counter("generation").unwrap();
                copy.close().unwrap();
                value
            };
            assert_eq!(read_generation(), 1);
            db.backup_into(&target, BackupInto::Backups).unwrap();
            assert_eq!(read_generation(), 2);
            assert!(!abandoned.exists());
        }
    }

    #[test]
    fn preserve_displaced_copy_until_a_successful_publication() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("backup");
        generation(&target, b"previous");
        let abandoned = interrupt(&target);
        generation(&target, b"concurrent");
        let retry = PublishRun::acquire(&target).unwrap();
        generation(&retry.staging(), b"incoming");
        let err = retry.publish_with(BackupInto::Backups, |_, _| Err(ErrorKind::PermissionDenied.into())).unwrap_err();
        assert_eq!(err.code, ErrorCode::Io);
        assert_eq!(fs::read(target.join("data")).unwrap(), b"concurrent");
        assert_eq!(fs::read(abandoned.join("old/data")).unwrap(), b"previous");

        let retry = PublishRun::acquire(&target).unwrap();
        generation(&retry.staging(), b"final");
        let run_path = retry.dir.path().to_owned();
        retry.publish_with(BackupInto::Backups, |_, _| Err(ErrorKind::Unsupported.into())).unwrap();
        assert_eq!(fs::read(target.join("data")).unwrap(), b"final");
        assert!(!abandoned.exists());
        assert!(!run_path.exists());
    }

    #[test]
    fn failed_second_rename_restores_the_previous_backup() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("backup");
        generation(&target, b"previous");
        let run = PublishRun::acquire(&target).unwrap();
        generation(&run.staging(), b"incoming");
        let err = run
            .publish_with(BackupInto::Backups, |staging, _| {
                fs::remove_dir_all(staging)?;
                Err(ErrorKind::Unsupported.into())
            })
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Io);
        assert_eq!(fs::read(target.join("data")).unwrap(), b"previous");
        assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 1);
    }

    #[test]
    fn a_dump_and_a_load_remove_what_a_killed_run_left() {
        use crate::{Database, OpenOptions};

        let parent = tempfile::tempdir().unwrap();
        let path = |name: &str| parent.path().join(name);
        // A kill releases the lock and leaves the directory.
        let killed = |target: &str| {
            let mut run = PublishRun::acquire(&path(target)).unwrap();
            fs::create_dir(run.staging()).unwrap();
            run.dir.disable_cleanup(true);
            run.path().to_owned()
        };
        let runs = || {
            let names = fs::read_dir(parent.path()).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap());
            names.filter(|name| name.starts_with(RUN_PREFIX)).count()
        };
        let db = Database::open(path("live"), OpenOptions::default()).unwrap();
        db.set_counter("generation", 1).unwrap();

        let other = killed("other.json");
        let running = PublishRun::acquire(&path("dump.json")).unwrap();
        for _ in 0..2 {
            killed("dump.json");
        }
        assert_eq!(runs(), 4);
        crate::dump::dump(&db, path("dump.json")).unwrap();
        assert!(other.exists() && running.path().exists());
        assert_eq!(runs(), 2);

        for _ in 0..2 {
            killed("loaded");
        }
        fs::write(path("broken.json"), b"{").unwrap();
        crate::dump::load(path("broken.json"), path("loaded")).unwrap_err();
        assert_eq!(runs(), 4);
        crate::dump::load(path("dump.json"), path("loaded")).unwrap();
        assert_eq!(runs(), 2);
        let loaded = Database::open_existing(path("loaded"), OpenOptions::default()).unwrap();
        assert_eq!(loaded.get_counter("generation").unwrap(), 1);
        assert_eq!(crate::dump::dump(&db, path(".elmdb-run-mine")).unwrap_err().code, ErrorCode::InvalidArgument);
    }

    #[test]
    fn only_a_file_is_published_where_the_filesystem_has_no_locks() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("dump.json");
        let no_locks = |_: &fs::File| Err(ErrorKind::Unsupported.into());
        for (for_file, lock) in
            [(false, &no_locks as &dyn Fn(&fs::File) -> _), (true, &|_| Err(ErrorKind::PermissionDenied.into()))]
        {
            let refused = PublishRun::acquire_with(&target, for_file, lock).err().unwrap();
            assert_eq!(refused.code, ErrorCode::Io);
            assert!(refused.message.contains("cannot lock the run"), "{}", refused.message);
        }
        assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 0);

        let run = PublishRun::acquire_with(&target, true, no_locks).unwrap();
        let path = run.path().to_owned();
        let mut file = tempfile::NamedTempFile::new_in(run.path()).unwrap();
        file.write_all(b"complete").unwrap();
        // It looks abandoned to a run that can lock, for the same target.
        PublishRun::acquire_for_file(&target).unwrap().finish();
        assert!(path.exists());
        atomic_publish_file_no_overwrite(file.into_temp_path(), &target).unwrap();
        run.finish();
        assert_eq!(fs::read(&target).unwrap(), b"complete");
        assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 1);
    }

    #[test]
    fn recovery_requires_exact_owner_and_released_lock() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join(" backup");
        generation(&target, b"previous");
        let abandoned = interrupt(&target);
        // The name is significant, including whitespace.
        let sibling = parent.path().join("backup");
        let run = PublishRun::acquire(&sibling).unwrap();
        generation(&run.staging(), b"sibling");
        run.publish(BackupInto::New).unwrap();
        assert_eq!(fs::read(abandoned.join("old/data")).unwrap(), b"previous");

        let owner = abandoned.join("owner");
        let record = fs::read(&owner).unwrap();
        fs::remove_file(&owner).unwrap();
        let keep = PublishRun::acquire(&target).unwrap();
        generation(&keep.staging(), b"active");
        fs::write(&owner, &record[..record.len() - 1]).unwrap();
        let run = PublishRun::acquire(&target).unwrap();
        generation(&run.staging(), b"final");
        run.publish(BackupInto::New).unwrap();
        assert_eq!(fs::read(abandoned.join("old/data")).unwrap(), b"previous");
        assert_eq!(fs::read(keep.staging().join("data")).unwrap(), b"active");
        assert_eq!(fs::read(target.join("data")).unwrap(), b"final");
    }

    #[test]
    fn recovery_requires_both_a_run_name_and_a_complete_record() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("latest");
        // A private record alone does not permit reclaiming a directory
        // renamed by the user. A longer record is not an exact match.
        let unrelated = parent.path().join("saved");
        fs::create_dir(&unrelated).unwrap();
        fs::write(unrelated.join("owner"), owner_record("saved", &target)).unwrap();
        let key = ".elmdb-run-trailing";
        let trailing = parent.path().join(key);
        fs::create_dir(&trailing).unwrap();
        let mut record = owner_record(key, &target);
        record.push(1);
        fs::write(trailing.join("owner"), record).unwrap();
        let run = PublishRun::acquire(&target).unwrap();
        generation(&run.staging(), b"new");
        run.publish(BackupInto::New).unwrap();
        assert!(unrelated.join("owner").is_file());
        assert!(trailing.join("owner").is_file());
    }

    #[cfg(unix)]
    #[test]
    fn recovery_skips_a_link_even_with_an_exact_record() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("latest");
        let external = tempfile::tempdir().unwrap();
        let key = ".elmdb-run-linked";
        fs::write(external.path().join("owner"), owner_record(key, &target)).unwrap();
        generation(&external.path().join("old"), b"other");
        std::os::unix::fs::symlink(external.path(), parent.path().join(key)).unwrap();
        let _run = PublishRun::acquire(&target).unwrap();
        assert!(!target.exists());
        assert_eq!(fs::read(external.path().join("old/data")).unwrap(), b"other");
    }

    #[test]
    fn a_run_is_reclaimed_only_if_what_it_displaced_is_known() {
        let parent = tempfile::tempdir().unwrap();
        let path = |name: &str| parent.path().join(name);
        generation(&path("backup"), b"previous");
        fs::create_dir(path("unmarked")).unwrap();
        fs::write(path("file"), b"").unwrap();
        let holds = |name: &str| holds_displaced(&path(name), fs::symlink_metadata(path(name)));
        assert_eq!(holds("backup"), Some(true));
        assert_eq!(holds("missing"), Some(false));
        assert_eq!(holds("unmarked"), None);
        assert_eq!(holds("file"), None);
        for kind in [ErrorKind::PermissionDenied, ErrorKind::Other] {
            assert_eq!(holds_displaced(&path("backup"), Err(kind.into())), None, "{kind}");
        }
        // Only the link would be moved, and what it leads to is not this run's.
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(path("backup"), path("link")).unwrap();
            assert_eq!(holds("link"), None);
        }
    }

    #[test]
    fn recovery_leaves_a_file_in_place_of_the_backup() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("backup");
        generation(&target, b"previous");
        let abandoned = interrupt(&target);
        fs::write(&target, b"a file").unwrap();
        let run = PublishRun::acquire(&target).unwrap();
        drop(run);
        assert_eq!(fs::read(&target).unwrap(), b"a file");
        assert_eq!(fs::read(abandoned.join("old/data")).unwrap(), b"previous");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn recovery_preserves_non_utf8_names() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join(OsStr::from_bytes(b"latest-\xff"));
        generation(&target, b"previous");
        interrupt(&target);
        let _retry = PublishRun::acquire(&target).unwrap();
        assert_eq!(fs::read(target.join("data")).unwrap(), b"previous");
    }

    #[test]
    fn dump_publication_exposes_only_a_complete_file() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("export.json");
        let mut tmp = tempfile::NamedTempFile::new_in(parent.path()).unwrap();
        tmp.write_all(b"partial").unwrap();
        drop(tmp);
        assert!(!target.exists());
        assert_eq!(fs::read_dir(parent.path()).unwrap().count(), 0);

        let mut tmp = tempfile::NamedTempFile::new_in(parent.path()).unwrap();
        tmp.write_all(b"complete").unwrap();
        tmp.as_file().sync_all().unwrap();
        #[cfg(unix)]
        let staged = tmp.as_file().metadata().unwrap();
        atomic_publish_file_no_overwrite(tmp.into_temp_path(), &target).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"complete");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(staged.ino(), fs::metadata(&target).unwrap().ino());
        }
    }
}
