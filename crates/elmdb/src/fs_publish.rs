use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};

use elmdb_storage::sync_dir;
use elmdb_wire::{ElmdbError, ErrorCode, Result};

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

/// Atomically publishes a pre-fsynced sibling temporary file `tmp_path` to `target` without
/// overwriting an existing file, and fsyncs the parent directory.
///
/// Uses `hard_link` on supporting filesystems and falls back to atomic `create_new` copy + fsync
/// when the filesystem rejects hard links (`Unsupported`, `CrossesDevices`, `PermissionDenied`).
pub(crate) fn atomic_publish_file_no_overwrite(tmp_path: &Path, target: &Path) -> Result<()> {
    atomic_publish_file_no_overwrite_with(tmp_path, target, |src, dst| fs::hard_link(src, dst))
}

pub(crate) fn atomic_publish_file_no_overwrite_with<F>(tmp_path: &Path, target: &Path, link_fn: F) -> Result<()>
where
    F: FnOnce(&Path, &Path) -> std::io::Result<()>,
{
    elmdb_storage::failure_point!(
        FS_PUBLISH_RENAME at parent_dir(target),
        ElmdbError::new(ErrorCode::Io, format!("injected fs_publish failure for '{}'", target.display()))
    );
    match link_fn(tmp_path, target) {
        Ok(()) => {
            let _ = fs::remove_file(tmp_path);
            sync_dir(parent_dir(target))?;
            Ok(())
        }
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            Err(ElmdbError::new(ErrorCode::AlreadyExists, format!("target '{}' already exists", target.display())))
        }
        Err(e)
            if matches!(e.kind(), ErrorKind::Unsupported | ErrorKind::CrossesDevices | ErrorKind::PermissionDenied) =>
        {
            publish_file_create_new_fallback(tmp_path, target)
        }
        Err(e) => Err(ElmdbError::new(ErrorCode::Io, format!("cannot publish file '{}': {e}", target.display()))),
    }
}

pub(crate) fn publish_file_create_new_fallback(tmp_path: &Path, target: &Path) -> Result<()> {
    let mut dst = fs::OpenOptions::new().write(true).create_new(true).open(target).map_err(|e| {
        if e.kind() == ErrorKind::AlreadyExists {
            ElmdbError::new(ErrorCode::AlreadyExists, format!("target '{}' already exists", target.display()))
        } else {
            ElmdbError::new(ErrorCode::Io, format!("cannot create target file '{}': {e}", target.display()))
        }
    })?;
    let copy_res = (|| -> std::io::Result<()> {
        let mut src = fs::File::open(tmp_path)?;
        std::io::copy(&mut src, &mut dst)?;
        dst.sync_all()
    })();
    drop(dst);
    if let Err(e) = copy_res {
        let _ = fs::remove_file(target);
        return Err(ElmdbError::new(ErrorCode::Io, format!("cannot publish file '{}': {e}", target.display())));
    }
    let _ = fs::remove_file(tmp_path);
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

fn rollback_displaced_backup(old_aside: &Path, target_dir: &Path) {
    if fs::rename(old_aside, target_dir).is_err() && target_dir.exists() {
        // A concurrent `BackupInto::Backups` published a fresh `target_dir` while we rolled back;
        // clean up our displaced `old_aside` so it is not left stranded.
        let _ = fs::remove_dir_all(old_aside);
    }
}

/// Atomically publishes a pre-synced sibling staging directory `staging` onto `target_dir`,
/// replacing an existing non-empty directory ONLY if it contains `backup_marker`.
///
/// Uses a single atomic directory-exchange syscall on macOS (`renamex_np(RENAME_SWAP)`) and
/// Linux (`renameat2(RENAME_EXCHANGE)`), falling back on Windows and FUSE/LazyFS to a
/// crash-recoverable two-rename swap that records the target name in a sibling `.target` file
/// so `cleanup_stray_backup_dirs` promotes an orphaned `old_aside` back to `target_dir` if the
/// process crashed between renames.
pub(crate) fn atomic_publish_dir_replace(
    staging: &Path,
    target_dir: &Path,
    backup_marker: &str,
    nonce: u64,
) -> Result<()> {
    atomic_publish_dir_replace_with(staging, target_dir, backup_marker, nonce, elmdb_os::swap_dirs_atomic)
}

pub(crate) fn atomic_publish_dir_replace_with<F>(
    staging: &Path,
    target_dir: &Path,
    backup_marker: &str,
    nonce: u64,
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

    let _lease = elmdb_hardwood::backup::BackupLease::for_publication(&target_dir.join(backup_marker)).map_err(
        |err| match err.kind() {
            ErrorKind::NotFound => ElmdbError::new(
                ErrorCode::AlreadyExists,
                format!(
                    "refusing to overwrite non-backup directory '{}' (missing {backup_marker})",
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
    match swap_fn(staging, target_dir) {
        Ok(()) => {
            // `staging` now holds the displaced previous backup; `target_dir` was never absent.
            let _ = fs::remove_dir_all(staging);
            sync_dir(parent)?;
            return Ok(());
        }
        Err(e) if elmdb_os::is_swap_unsupported(&e) => {}
        Err(e) => {
            return Err(ElmdbError::new(ErrorCode::Io, format!("cannot atomically swap backup into place: {e}")));
        }
    }

    let run_key = format!("{}-{nonce}", std::process::id());
    let old_aside = parent.join(format!("{BACKUP_OLD_PREFIX}{run_key}"));
    let target_meta = parent.join(format!("{BACKUP_OLD_PREFIX}{run_key}{BACKUP_OLD_TARGET_SUFFIX}"));
    if let Some(target_name) = target_dir.file_name().and_then(|n| n.to_str()) {
        let mut f = fs::File::create(&target_meta)
            .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot record backup swap target: {e}")))?;
        use std::io::Write as _;
        f.write_all(target_name.as_bytes())
            .map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot write backup swap target: {e}")))?;
        f.sync_all().map_err(|e| ElmdbError::new(ErrorCode::Io, format!("cannot sync backup swap target: {e}")))?;
        sync_dir(parent)?;
    }

    // Windows refuses to rename a directory containing an open file,
    // including our own marker. Readers hold a separate deny-delete directory
    // handle, so a concurrent open still prevents this rename at the OS level.
    #[cfg(windows)]
    drop(_lease);
    if let Err(e) = fs::rename(target_dir, &old_aside) {
        let _ = fs::remove_file(&target_meta);
        return Err(ElmdbError::new(ErrorCode::Io, format!("cannot stage old backup for swap: {e}")));
    }
    if let Err(e) = fs::rename(staging, target_dir) {
        rollback_displaced_backup(&old_aside, target_dir);
        let _ = fs::remove_file(&target_meta);
        return Err(ElmdbError::new(ErrorCode::Io, format!("cannot move backup into place: {e}")));
    }
    struct OldAsideCleanup {
        old_dir: PathBuf,
        target_meta: PathBuf,
    }
    impl Drop for OldAsideCleanup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.old_dir);
            let _ = fs::remove_file(&self.target_meta);
        }
    }
    let _old_cleanup = OldAsideCleanup { old_dir: old_aside, target_meta };
    sync_dir(parent)?;
    Ok(())
}

const BACKUP_TMP_PREFIX: &str = ".elmdb-backup-tmp-";
const BACKUP_OLD_PREFIX: &str = ".elmdb-backup-old-";
const BACKUP_OLD_TARGET_SUFFIX: &str = ".target";
const BACKUP_RUN_LOCK_PREFIX: &str = ".elmdb-backup-run-";
const BACKUP_RUN_LOCK_SUFFIX: &str = ".lock";

/// Exclusive OS-level sibling lock guarding one in-flight backup's `-tmp-{key}` and `-old-{key}`
/// directories without holding handles inside those directories (so Windows `fs::rename` never hits
/// `ERROR_ACCESS_DENIED`). If a process crashes mid-backup, the OS releases this lock and a future
/// `cleanup_stray_backup_dirs` sweep reclaims the orphaned staging/old directories safely.
pub(crate) struct BackupRunLock {
    file: Option<fs::File>,
    path: PathBuf,
    run_key: String,
}

#[cfg(unix)]
fn same_file_inode(file: &fs::File, path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (file.metadata(), fs::metadata(path)) {
        (Ok(fm), Ok(pm)) => fm.dev() == pm.dev() && fm.ino() == pm.ino(),
        _ => false,
    }
}

impl BackupRunLock {
    pub(crate) fn acquire(parent: &Path, pid: u32, nonce: u64) -> Result<Self> {
        let run_key = format!("{pid}-{nonce}");
        let path = parent.join(format!("{BACKUP_RUN_LOCK_PREFIX}{run_key}{BACKUP_RUN_LOCK_SUFFIX}"));
        for _ in 0..16 {
            let file = fs::OpenOptions::new().create(true).read(true).write(true).truncate(false).open(&path).map_err(
                |e| ElmdbError::new(ErrorCode::Io, format!("cannot open backup run lock '{}': {e}", path.display())),
            )?;
            file.lock().map_err(|e| {
                ElmdbError::new(ErrorCode::Io, format!("cannot lock backup run lock '{}': {e}", path.display()))
            })?;
            #[cfg(unix)]
            if !same_file_inode(&file, &path) {
                let _ = file.unlock();
                drop(file);
                continue;
            }
            return Ok(Self { file: Some(file), path, run_key });
        }
        Err(ElmdbError::new(
            ErrorCode::Io,
            format!("cannot stabilize backup run lock '{}' after concurrent unlinks", path.display()),
        ))
    }

    pub(crate) fn run_key(&self) -> &str {
        &self.run_key
    }
}

impl Drop for BackupRunLock {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            #[cfg(unix)]
            {
                if same_file_inode(&file, &self.path) {
                    let _ = fs::remove_file(&self.path);
                }
                let _ = file.unlock();
                drop(file);
            }
            #[cfg(not(unix))]
            {
                let _ = file.unlock();
                drop(file);
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}

fn read_safe_single_component_name(meta_path: &Path) -> Option<String> {
    let raw = fs::read_to_string(meta_path).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains(['/', '\\', '\0']) || trimmed == "." || trimmed == ".." {
        return None;
    }
    Some(trimmed.to_owned())
}

/// Removes orphaned `.elmdb-backup-tmp-*`, `.elmdb-backup-old-*`, and stale `.elmdb-backup-run-*.lock`
/// entries in `parent` left behind by a crashed backup, skipping any run whose OS lock is still held.
///
/// Crash-safety invariant: if an unlocked `.elmdb-backup-old-{run_key}` directory was displaced
/// during a fallback two-rename swap and its target directory is currently missing, it is
/// **promoted back** to `target_dir` instead of deleted so a crash between renames never destroys
/// the sole surviving backup.
pub(crate) fn cleanup_stray_backup_dirs(parent: &Path, target_hint: Option<&Path>, skip_run_key: Option<&str>) {
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    let names: Vec<String> = entries.flatten().filter_map(|e| e.file_name().into_string().ok()).collect();
    for name in names {
        let (run_key, kind) = if let Some(k) = name.strip_prefix(BACKUP_TMP_PREFIX) {
            (k, 0u8) // tmp dir
        } else if let Some(k) =
            name.strip_prefix(BACKUP_OLD_PREFIX).and_then(|s| s.strip_suffix(BACKUP_OLD_TARGET_SUFFIX))
        {
            (k, 3u8) // old target sidecar
        } else if let Some(k) = name.strip_prefix(BACKUP_OLD_PREFIX) {
            (k, 1u8) // old dir
        } else if let Some(k) =
            name.strip_prefix(BACKUP_RUN_LOCK_PREFIX).and_then(|s| s.strip_suffix(BACKUP_RUN_LOCK_SUFFIX))
        {
            (k, 2u8) // run lock
        } else {
            continue;
        };
        if run_key.is_empty() || skip_run_key == Some(run_key) {
            continue;
        }
        let lock_path = parent.join(format!("{BACKUP_RUN_LOCK_PREFIX}{run_key}{BACKUP_RUN_LOCK_SUFFIX}"));
        let held_lock = match fs::OpenOptions::new().read(true).write(true).open(&lock_path) {
            Ok(f) => match f.try_lock() {
                Ok(()) => {
                    #[cfg(unix)]
                    if !same_file_inode(&f, &lock_path) {
                        let _ = f.unlock();
                        continue;
                    }
                    Some(f)
                }
                Err(_) => continue,
            },
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(_) => continue,
        };
        let target_meta_path = parent.join(format!("{BACKUP_OLD_PREFIX}{run_key}{BACKUP_OLD_TARGET_SUFFIX}"));
        match kind {
            0 => {
                let dir_path = parent.join(&name);
                if fs::symlink_metadata(&dir_path).is_ok_and(|m| m.is_dir()) {
                    let _ = fs::remove_dir_all(&dir_path);
                }
            }
            1 => {
                let dir_path = parent.join(&name);
                if fs::symlink_metadata(&dir_path).is_ok_and(|m| m.is_dir()) {
                    let restore_target = read_safe_single_component_name(&target_meta_path)
                        .map(|n| parent.join(n))
                        .or_else(|| target_hint.map(Path::to_path_buf));
                    match restore_target {
                        Some(ref dst) if !dst.exists() => {
                            // Target disappeared because a fallback swap crashed between renames:
                            // promote `old_aside` back to `dst` instead of deleting the only copy!
                            if fs::rename(&dir_path, dst).is_ok() {
                                let _ = fs::remove_file(&target_meta_path);
                                let _ = sync_dir(parent);
                            }
                        }
                        Some(_) => {
                            let _ = fs::remove_dir_all(&dir_path);
                            let _ = fs::remove_file(&target_meta_path);
                        }
                        None => {
                            // No target hint and no `.target` file: only delete if it does not look like
                            // a live backup directory (fail-safe against destroying an unlinked backup).
                            if !dir_path.join(".elmdb-backup").exists() {
                                let _ = fs::remove_dir_all(&dir_path);
                            }
                        }
                    }
                }
            }
            3 => {
                let old_dir = parent.join(format!("{BACKUP_OLD_PREFIX}{run_key}"));
                if !old_dir.exists() {
                    let _ = fs::remove_file(&target_meta_path);
                }
            }
            _ => {}
        }
        let tmp_still = parent.join(format!("{BACKUP_TMP_PREFIX}{run_key}")).exists();
        let old_still = parent.join(format!("{BACKUP_OLD_PREFIX}{run_key}")).exists();
        if let Some(f) = held_lock {
            #[cfg(unix)]
            {
                if !tmp_still && !old_still && same_file_inode(&f, &lock_path) {
                    let _ = fs::remove_file(&lock_path);
                }
                let _ = f.unlock();
                drop(f);
            }
            #[cfg(not(unix))]
            {
                let _ = f.unlock();
                drop(f);
                if !tmp_still && !old_still {
                    let _ = fs::remove_file(&lock_path);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_stray_backup_dirs_retains_lock_while_tmp_or_old_still_exists() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path();

        // Regular files (not dirs) are left untouched by `remove_dir_all`, keeping `tmp_still` / `old_still` true.
        let tmp_marker = parent.join(format!("{BACKUP_TMP_PREFIX}k1"));
        let lock1 = parent.join(format!("{BACKUP_RUN_LOCK_PREFIX}k1{BACKUP_RUN_LOCK_SUFFIX}"));
        fs::write(&tmp_marker, b"keep").unwrap();
        fs::write(&lock1, b"").unwrap();

        let old_marker = parent.join(format!("{BACKUP_OLD_PREFIX}k2"));
        let lock2 = parent.join(format!("{BACKUP_RUN_LOCK_PREFIX}k2{BACKUP_RUN_LOCK_SUFFIX}"));
        fs::write(&old_marker, b"keep").unwrap();
        fs::write(&lock2, b"").unwrap();

        let lock3 = parent.join(format!("{BACKUP_RUN_LOCK_PREFIX}k3{BACKUP_RUN_LOCK_SUFFIX}"));
        fs::write(&lock3, b"").unwrap();

        cleanup_stray_backup_dirs(parent, None, None);

        assert!(lock1.exists(), "lock must remain while tmp entry still exists");
        assert!(lock2.exists(), "lock must remain while old entry still exists");
        assert!(!lock3.exists(), "orphan lock with neither tmp nor old must be removed");
    }

    #[test]
    fn cleanup_stray_backup_dirs_promotes_old_aside_when_target_is_missing_and_deletes_when_present() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path();
        let target = parent.join("backup-latest");
        let old_dir = parent.join(format!("{BACKUP_OLD_PREFIX}999-1"));
        let target_meta = parent.join(format!("{BACKUP_OLD_PREFIX}999-1{BACKUP_OLD_TARGET_SUFFIX}"));

        // Simulate crash between first rename (target -> old_aside) and second rename (staging -> target).
        fs::create_dir(&old_dir).unwrap();
        fs::write(old_dir.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        fs::write(old_dir.join("data.mdb"), b"precious-backup").unwrap();
        fs::write(&target_meta, b"backup-latest").unwrap();

        cleanup_stray_backup_dirs(parent, Some(&target), None);

        assert!(target.is_dir(), "unlocked old_aside must be promoted back to missing target_dir");
        assert_eq!(fs::read(target.join("data.mdb")).unwrap(), b"precious-backup");
        assert!(!old_dir.exists());
        assert!(!target_meta.exists());

        // When target_dir ALREADY exists, an unlocked old_aside is stale and removed cleanly.
        let old_dir2 = parent.join(format!("{BACKUP_OLD_PREFIX}999-2"));
        let target_meta2 = parent.join(format!("{BACKUP_OLD_PREFIX}999-2{BACKUP_OLD_TARGET_SUFFIX}"));
        fs::create_dir(&old_dir2).unwrap();
        fs::write(old_dir2.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        fs::write(&target_meta2, b"backup-latest").unwrap();

        cleanup_stray_backup_dirs(parent, Some(&target), None);

        assert!(target.is_dir());
        assert_eq!(fs::read(target.join("data.mdb")).unwrap(), b"precious-backup");
        assert!(!old_dir2.exists());
        assert!(!target_meta2.exists());
    }

    #[test]
    fn atomic_publish_dir_replace_uses_swap_and_falls_back_cleanly_on_unsupported() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path();
        let target = parent.join("bak");
        fs::create_dir(&target).unwrap();
        fs::write(target.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        fs::write(target.join("gen.txt"), b"v1").unwrap();

        // 1. Real atomic swap path (macOS/Linux; falls back on Windows).
        let staging1 = parent.join(".elmdb-backup-tmp-test-1");
        fs::create_dir(&staging1).unwrap();
        fs::write(staging1.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        fs::write(staging1.join("gen.txt"), b"v2").unwrap();
        atomic_publish_dir_replace(&staging1, &target, ".elmdb-backup", 1).unwrap();
        assert_eq!(fs::read(target.join("gen.txt")).unwrap(), b"v2");
        assert!(!staging1.exists());

        // 2. Forced Unsupported fallback path (Windows/FUSE simulation).
        let staging2 = parent.join(".elmdb-backup-tmp-test-2");
        fs::create_dir(&staging2).unwrap();
        fs::write(staging2.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        fs::write(staging2.join("gen.txt"), b"v3").unwrap();
        atomic_publish_dir_replace_with(&staging2, &target, ".elmdb-backup", 2, |_, _| {
            Err(std::io::Error::new(ErrorKind::Unsupported, "simulated FUSE"))
        })
        .unwrap();
        assert_eq!(fs::read(target.join("gen.txt")).unwrap(), b"v3");
        assert!(!staging2.exists());
        assert!(!parent.join(format!("{BACKUP_OLD_PREFIX}{}-2", std::process::id())).exists());
        assert!(
            !parent.join(format!("{BACKUP_OLD_PREFIX}{}-2{BACKUP_OLD_TARGET_SUFFIX}", std::process::id())).exists()
        );

        // 3. Non-unsupported error from `swap_fn` MUST propagate as Io error without falling back!
        let staging3 = parent.join(".elmdb-backup-tmp-test-3");
        fs::create_dir(&staging3).unwrap();
        fs::write(staging3.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        fs::write(staging3.join("gen.txt"), b"v4").unwrap();
        assert!(!elmdb_os::is_swap_unsupported(&std::io::Error::new(ErrorKind::PermissionDenied, "denied")));
        let err = atomic_publish_dir_replace_with(&staging3, &target, ".elmdb-backup", 3, |_, _| {
            Err(std::io::Error::new(ErrorKind::PermissionDenied, "denied"))
        })
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Io);
        assert_eq!(fs::read(target.join("gen.txt")).unwrap(), b"v3", "target untouched on swap error");
        let _ = fs::remove_dir_all(&staging3);

        // 4. Fallback rename failure when `target` is concurrently recreated cleans up `old_aside`!
        let staging4 = parent.join(".elmdb-backup-tmp-test-4");
        fs::create_dir(&staging4).unwrap();
        fs::write(staging4.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        let target_for_race = target.clone();
        let staging_for_race = staging4.clone();
        let err = atomic_publish_dir_replace_with(&staging4, &target, ".elmdb-backup", 4, |_, _| {
            // Remove `staging4` so fallback `fs::rename(staging4, target)` fails, while recreating
            // `target` won't happen until after `old_aside` move; test rollback-restore directly too:
            let _ = fs::remove_dir_all(&staging_for_race);
            Err(std::io::Error::new(ErrorKind::Unsupported, "simulated FUSE"))
        })
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Io);
        assert_eq!(fs::read(target_for_race.join("gen.txt")).unwrap(), b"v3", "rollback must restore target");

        // 5. `read_safe_single_component_name` rejects empty, separators, NUL, `.`, `..` and accepts valid names.
        let meta = parent.join("test-meta.target");
        for bad in ["", "   ", ".", "..", "a/b", "a\\b", "a\0b"] {
            fs::write(&meta, bad).unwrap();
            assert_eq!(read_safe_single_component_name(&meta), None, "must reject {bad:?}");
        }
        fs::write(&meta, "  good-backup \n").unwrap();
        assert_eq!(read_safe_single_component_name(&meta).as_deref(), Some("good-backup"));
        let _ = fs::remove_file(&meta);

        // 6. `cleanup_stray_backup_dirs` with `target_hint = None` preserves `.elmdb-backup`-marked old dir,
        //    deletes unmarked old dir, preserves `.target` when old dir exists, and deletes orphaned `.target`.
        let cleanup_root = tempfile::tempdir().unwrap();
        let old_marked = cleanup_root.path().join(format!("{BACKUP_OLD_PREFIX}marked"));
        fs::create_dir(&old_marked).unwrap();
        fs::write(old_marked.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        let old_unmarked = cleanup_root.path().join(format!("{BACKUP_OLD_PREFIX}unmarked"));
        fs::create_dir(&old_unmarked).unwrap();
        let orphan_target = cleanup_root.path().join(format!("{BACKUP_OLD_PREFIX}orphan{BACKUP_OLD_TARGET_SUFFIX}"));
        fs::write(&orphan_target, b"gone").unwrap();
        let live_old = cleanup_root.path().join(format!("{BACKUP_OLD_PREFIX}live"));
        fs::create_dir(&live_old).unwrap();
        fs::write(live_old.join(".elmdb-backup"), b"elmdb-v2-backup\n").unwrap();
        let live_target = cleanup_root.path().join(format!("{BACKUP_OLD_PREFIX}live{BACKUP_OLD_TARGET_SUFFIX}"));
        fs::write(&live_target, b"..").unwrap(); // invalid component -> falls into `None` arm so `live_old` stays!

        cleanup_stray_backup_dirs(cleanup_root.path(), None, None);
        assert!(old_marked.exists(), "marked backup dir with no target hint must be preserved");
        assert!(!old_unmarked.exists(), "unmarked old dir with no target hint must be deleted");
        assert!(!orphan_target.exists(), "orphaned .target sidecar must be deleted");
        assert!(live_target.exists(), ".target sidecar for surviving old dir must be preserved");

        // 7. `rollback_displaced_backup`: when target already exists (non-empty), old_aside is deleted;
        //    when target does not exist, old_aside is restored to target (NOT deleted!).
        let rb_root = tempfile::tempdir().unwrap();
        let rb_old = rb_root.path().join("old1");
        let rb_dst = rb_root.path().join("dst1");
        fs::create_dir(&rb_old).unwrap();
        fs::write(rb_old.join("f.txt"), b"old").unwrap();
        fs::create_dir(&rb_dst).unwrap();
        fs::write(rb_dst.join("f.txt"), b"concurrent").unwrap();
        rollback_displaced_backup(&rb_old, &rb_dst);
        assert!(!rb_old.exists(), "displaced old_aside must be deleted when concurrent target exists");
        assert_eq!(fs::read(rb_dst.join("f.txt")).unwrap(), b"concurrent");

        let rb_old2 = rb_root.path().join("old2");
        let rb_dst2 = rb_root.path().join("dst2");
        fs::create_dir(&rb_old2).unwrap();
        fs::write(rb_old2.join("f.txt"), b"restored").unwrap();
        rollback_displaced_backup(&rb_old2, &rb_dst2);
        assert!(!rb_old2.exists());
        assert_eq!(fs::read(rb_dst2.join("f.txt")).unwrap(), b"restored");

        // When rename fails AND target_dir does NOT exist (missing parent), old_aside MUST be preserved!
        let rb_old3 = rb_root.path().join("old3");
        let rb_missing_parent_dst = rb_root.path().join("no-such-parent").join("dst3");
        fs::create_dir(&rb_old3).unwrap();
        fs::write(rb_old3.join("f.txt"), b"keep").unwrap();
        rollback_displaced_backup(&rb_old3, &rb_missing_parent_dst);
        assert!(rb_old3.exists(), "failed rename without an existing target_dir must NOT delete old_aside");
    }
}
