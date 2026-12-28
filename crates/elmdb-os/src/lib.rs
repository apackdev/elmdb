#![deny(unsafe_op_in_unsafe_fn)]
//! Platform-specific OS syscalls isolated in a tiny leaf crate so all higher `elmdb`
//! crates remain `#![forbid(unsafe_code)]`.

use std::io;
use std::path::Path;

/// Returns `true` when an atomic directory-exchange error indicates the OS or filesystem
/// (e.g. Windows, FUSE/LazyFS, or older filesystems) does not support atomic directory swap
/// and callers should fall back to crash-recoverable two-step rename.
pub fn is_swap_unsupported(err: &io::Error) -> bool {
    if err.kind() == io::ErrorKind::Unsupported {
        return true;
    }
    #[cfg(unix)]
    if let Some(code) = err.raw_os_error() {
        // FUSE / LazyFS / older filesystems return EINVAL, ENOSYS, or ENOTSUP/EOPNOTSUPP for
        // RENAME_EXCHANGE / RENAME_SWAP. On Linux ENOTSUP == EOPNOTSUPP; on macOS they differ.
        #[allow(unreachable_patterns)]
        if matches!(code, libc::EINVAL | libc::ENOSYS | libc::ENOTSUP | libc::EOPNOTSUPP) {
            return true;
        }
    }
    false
}

/// Whether an error from locking a file says that its filesystem has no locks, as some network shares do not.
pub fn is_lock_unsupported(err: &io::Error) -> bool {
    #[cfg(unix)]
    // On Linux ENOTSUP == EOPNOTSUPP; on macOS they differ. NFS without a lock service answers ENOLCK.
    #[allow(unreachable_patterns)]
    if matches!(err.raw_os_error(), Some(libc::ENOLCK | libc::ENOSYS | libc::ENOTSUP | libc::EOPNOTSUPP)) {
        return true;
    }
    #[cfg(windows)]
    // ERROR_INVALID_FUNCTION and ERROR_NOT_SUPPORTED
    if matches!(err.raw_os_error(), Some(1 | 50)) {
        return true;
    }
    err.kind() == io::ErrorKind::Unsupported
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn path_to_cstring(path: &Path) -> io::Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt;
    std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains interior NUL"))
}

/// Atomically exchanges two existing directory entries `a` and `b` in a single kernel syscall.
///
/// - macOS: `renamex_np(a, b, RENAME_SWAP)`
/// - Linux: `renameat2(AT_FDCWD, a, AT_FDCWD, b, RENAME_EXCHANGE)`
/// - Other OSes (including Windows, where `ReplaceFileW` does not support directories):
///   returns `io::ErrorKind::Unsupported`.
pub fn swap_dirs_atomic(a: &Path, b: &Path) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        let ca = path_to_cstring(a)?;
        let cb = path_to_cstring(b)?;
        // SAFETY: `ca` and `cb` are valid NUL-terminated C strings alive for the syscall duration.
        let rc = unsafe { libc::renamex_np(ca.as_ptr(), cb.as_ptr(), libc::RENAME_SWAP) };
        if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
    }

    #[cfg(target_os = "linux")]
    {
        const RENAME_EXCHANGE: libc::c_long = 2;
        let ca = path_to_cstring(a)?;
        let cb = path_to_cstring(b)?;
        // SAFETY: `ca` and `cb` are valid NUL-terminated C strings; `SYS_renameat2` takes 5 arguments.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                libc::AT_FDCWD as libc::c_long,
                ca.as_ptr(),
                libc::AT_FDCWD as libc::c_long,
                cb.as_ptr(),
                RENAME_EXCHANGE,
            )
        };
        if rc == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (a, b);
        Err(io::Error::new(io::ErrorKind::Unsupported, "atomic directory swap is not supported on this platform"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn swap_dirs_atomic_exchanges_and_validates_paths() {
        use std::ffi::OsStr;
        use std::fs;
        use std::os::unix::ffi::OsStrExt;
        use std::path::PathBuf;

        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        fs::create_dir(&a).unwrap();
        fs::create_dir(&b).unwrap();
        fs::write(a.join("tag.txt"), b"from-a").unwrap();
        fs::write(b.join("tag.txt"), b"from-b").unwrap();

        swap_dirs_atomic(&a, &b).unwrap();

        assert_eq!(fs::read(a.join("tag.txt")).unwrap(), b"from-b");
        assert_eq!(fs::read(b.join("tag.txt")).unwrap(), b"from-a");

        // Non-UTF8 Unix paths must pass through OsStrExt without error.
        let raw_path = PathBuf::from(OsStr::from_bytes(b"/tmp/elmdb-\xff-dir"));
        assert!(path_to_cstring(&raw_path).is_ok());

        // Interior NUL bytes in either argument are rejected with InvalidInput.
        let nul_path = PathBuf::from(OsStr::from_bytes(b"bad\0path"));
        assert_eq!(swap_dirs_atomic(&nul_path, &b).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(swap_dirs_atomic(&a, &nul_path).unwrap_err().kind(), io::ErrorKind::InvalidInput);

        // Missing directory surfaces OS NotFound error.
        let missing = dir.path().join("does-not-exist");
        assert_eq!(swap_dirs_atomic(&a, &missing).unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    #[test]
    fn swap_dirs_atomic_returns_unsupported_on_other_platforms() {
        let dir = tempfile::tempdir().unwrap();
        let err = swap_dirs_atomic(&dir.path().join("a"), &dir.path().join("b")).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Unsupported);
    }

    #[test]
    fn is_swap_unsupported_classifies_error_kinds_and_unix_errnos() {
        assert!(is_swap_unsupported(&io::Error::new(io::ErrorKind::Unsupported, "no swap")));
        assert!(!is_swap_unsupported(&io::Error::new(io::ErrorKind::PermissionDenied, "denied")));
        assert!(!is_swap_unsupported(&io::Error::new(io::ErrorKind::NotFound, "missing")));

        #[cfg(unix)]
        {
            for code in [libc::EINVAL, libc::ENOSYS, libc::ENOTSUP, libc::EOPNOTSUPP] {
                assert!(
                    is_swap_unsupported(&io::Error::from_raw_os_error(code)),
                    "expected errno {code} to be classified as swap-unsupported"
                );
            }
            for code in [libc::EACCES, libc::ENOENT, libc::EEXIST, libc::EIO] {
                assert!(
                    !is_swap_unsupported(&io::Error::from_raw_os_error(code)),
                    "expected errno {code} NOT to be classified as swap-unsupported"
                );
            }
        }
    }

    #[test]
    fn only_a_filesystem_without_locks_is_said_to_have_none() {
        assert!(is_lock_unsupported(&io::ErrorKind::Unsupported.into()));
        for held in [io::ErrorKind::WouldBlock, io::ErrorKind::PermissionDenied] {
            assert!(!is_lock_unsupported(&held.into()), "{held}");
        }
        #[cfg(unix)]
        {
            for code in [libc::ENOLCK, libc::ENOSYS, libc::ENOTSUP, libc::EOPNOTSUPP] {
                assert!(is_lock_unsupported(&io::Error::from_raw_os_error(code)), "{code}");
            }
            for code in [libc::EWOULDBLOCK, libc::EACCES, libc::EIO, libc::EINTR, libc::EINVAL] {
                assert!(!is_lock_unsupported(&io::Error::from_raw_os_error(code)), "{code}");
            }
        }
        // ERROR_LOCK_VIOLATION is what a file answers that another has locked.
        #[cfg(windows)]
        assert_eq!(
            [1, 50, 33].map(|code| is_lock_unsupported(&io::Error::from_raw_os_error(code))),
            [true, true, false]
        );
    }
}
