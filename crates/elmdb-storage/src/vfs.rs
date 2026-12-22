use std::path::Path;

use crate::error::StorageError;

/// Synchronizes directory metadata to stable storage after atomic file/directory publication.
pub fn sync_dir(dir: &Path) -> Result<(), StorageError> {
    #[cfg(unix)]
    {
        let handle = std::fs::File::open(dir)?;
        handle.sync_all()?;
    }
    #[cfg(windows)]
    {
        use std::fs::OpenOptions;
        use std::os::windows::fs::OpenOptionsExt;
        // `FILE_FLAG_BACKUP_SEMANTICS` (0x0200_0000) opens a directory handle on Windows so we
        // can invoke `FlushFileBuffers` (`File::sync_all`). NTFS rejects directory
        // `FlushFileBuffers` with `ERROR_ACCESS_DENIED` / `ERROR_INVALID_FUNCTION` /
        // `ERROR_NOT_SUPPORTED` on non-elevated handles or non-supporting filesystems; tolerate
        // those specific OS error codes while still propagating genuine I/O errors.
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        let opened = OpenOptions::new().read(true).write(true).custom_flags(FILE_FLAG_BACKUP_SEMANTICS).open(dir);
        sync_windows_directory(opened, |handle| handle.sync_all())?;
    }
    #[cfg(not(any(unix, windows)))]
    let _ = dir;
    Ok(())
}

// A filesystem may support opening a directory but reject flushing it.
// Keep those error policies distinct and independent of the test volume.
#[cfg(windows)]
fn sync_windows_directory<T>(
    opened: std::io::Result<T>,
    flush: impl FnOnce(T) -> std::io::Result<()>,
) -> std::io::Result<()> {
    const ERROR_INVALID_FUNCTION: i32 = 1;
    const ERROR_ACCESS_DENIED: i32 = 5;
    const ERROR_NOT_SUPPORTED: i32 = 50;
    match opened {
        Ok(handle) => match flush(handle) {
            Err(e)
                if matches!(
                    e.raw_os_error(),
                    Some(ERROR_INVALID_FUNCTION | ERROR_ACCESS_DENIED | ERROR_NOT_SUPPORTED)
                ) =>
            {
                Ok(())
            }
            result => result,
        },
        Err(e) if matches!(e.raw_os_error(), Some(ERROR_ACCESS_DENIED)) => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn directory_sync_distinguishes_open_errors_from_flush_errors() {
        use std::io::Error;

        // 1 and 50 apply only to flush. 5 is tolerated at either step. 2 is a missing path.
        for (code, on_open, on_flush) in
            [(1, Err(1), Ok(())), (2, Err(2), Err(2)), (5, Ok(()), Ok(())), (50, Err(50), Ok(()))]
        {
            let fail = || Err(Error::from_raw_os_error(code));
            let open = sync_windows_directory(fail(), |()| panic!("flushing after a failed open"));
            assert_eq!(open.map_err(|e| e.raw_os_error().unwrap()), on_open);
            let flush = sync_windows_directory(Ok(()), |()| fail());
            assert_eq!(flush.map_err(|e| e.raw_os_error().unwrap()), on_flush);
        }
        sync_windows_directory(Ok(()), |()| Ok(())).unwrap();
    }

    #[cfg(not(miri))]
    #[test]
    fn sync_dir_succeeds_on_existing_directory_and_errors_on_missing() {
        let dir = tempfile::tempdir().unwrap();
        sync_dir(dir.path()).unwrap();
        let missing = dir.path().join("does-not-exist");
        assert!(sync_dir(&missing).is_err());
    }
}
