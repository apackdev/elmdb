//! Coordinate backup publication with path-based storage handle reuse.
//! The marker is part of the backup, so read-only opens need no sidecar.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::Path;

use same_file::Handle;

pub const BACKUP_MARKER: &str = ".elmdb-backup";

/// A shared lock lives at least as long as the underlying storage handle.
/// Publication holds an exclusive lock on the displaced generation.
#[derive(Debug)]
#[must_use]
pub struct BackupLease {
    _marker: Handle,
    #[cfg(windows)]
    _directory: Option<File>,
}

impl BackupLease {
    pub(crate) fn open(dir: &Path) -> io::Result<Option<Self>> {
        let path = dir.join(BACKUP_MARKER);
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        };
        file.try_lock_shared()?;
        let lease = Self::validate(file, &path)?;
        #[cfg(windows)]
        let lease = {
            use std::os::windows::fs::OpenOptionsExt;
            // Deny renaming the directory itself for the reader's lifetime,
            // including the interval after a publisher closes its marker.
            const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
            const SHARE_READ_WRITE: u32 = 3;
            let pin = File::options()
                .read(true)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
                .share_mode(SHARE_READ_WRITE)
                .open(dir)?;
            Self { _directory: Some(pin), ..lease }
        };
        Ok(Some(lease))
    }

    pub fn for_publication(path: &Path) -> io::Result<Self> {
        // Publication never writes to the marker. Local Unix filesystems
        // accept an exclusive flock on a read-only file descriptor.
        #[cfg(unix)]
        let file = File::open(path)?;
        #[cfg(not(unix))]
        let file = File::options().read(true).write(true).open(path)?;
        file.try_lock()?;
        Self::validate(file, path)
    }

    fn validate(file: File, path: &Path) -> io::Result<Self> {
        // Another publisher may have swapped directories between open and
        // lock acquisition. A lock on the displaced marker protects nothing.
        let marker = Handle::from_file(file)?;
        if marker != Handle::from_path(path)? {
            return Err(io::Error::new(ErrorKind::WouldBlock, "backup generation changed"));
        }
        Ok(Self {
            _marker: marker,
            #[cfg(windows)]
            _directory: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn readers_pin_the_directory_even_between_publication_checks_and_rename() {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("backup");
        let displaced = parent.path().join("old");
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join(BACKUP_MARKER), b"one").unwrap();
        let lease = BackupLease::open(&path).unwrap().unwrap();
        // The open marker can also prevent a rename. Check the directory handle independently.
        assert!(lease._directory.is_some());
        assert!(std::fs::rename(&path, &displaced).is_err());
        drop(lease);
        std::fs::rename(&path, &displaced).unwrap();
    }

    #[test]
    fn publication_excludes_new_openers_and_rejects_a_displaced_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(BACKUP_MARKER);
        assert!(BackupLease::open(dir.path()).unwrap().is_none());
        std::fs::write(&path, b"one").unwrap();
        let publisher = BackupLease::for_publication(&path).unwrap();
        assert_eq!(BackupLease::open(dir.path()).unwrap_err().kind(), ErrorKind::WouldBlock);
        drop(publisher);
        let stale = File::open(&path).unwrap();
        std::fs::rename(&path, dir.path().join("old")).unwrap();
        std::fs::write(&path, b"two").unwrap();
        stale.try_lock_shared().unwrap();
        assert_eq!(BackupLease::validate(stale, &path).unwrap_err().kind(), ErrorKind::WouldBlock);
        assert!(BackupLease::open(dir.path()).unwrap().is_some());
    }
}
