//! Has the disk lose commits, for the tests here and in `crates/elmdb`.

use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

/// Words of the lock file, which Hardwood lays out as an array of 64-bit integers.
const LOCK_LAYOUT_WORD: u64 = 0;
const LOCK_LAYOUT_V5: u64 = u64::from_le_bytes(*b"hwlock\x05\x00");
const LOCK_GENERATION_WORD: u64 = 3;
const LOCK_POISONED: u64 = 1 << 63;

fn journal_files(dir: &Path) -> Vec<PathBuf> {
    let entries = std::fs::read_dir(dir).expect("list the database");
    let mut files: Vec<_> = entries.map(|entry| entry.expect("entry").path()).collect();
    files.retain(|path| path.file_name().is_some_and(|name| name.to_string_lossy().starts_with("journal-")));
    files.sort();
    files
}

/// Runs `commits`, then has the disk lose them and the session fail, as a sync that fails does. The next operation of
/// any handle recovers the database.
pub fn lose<T>(dir: &Path, commits: impl FnOnce() -> T) -> T {
    let before: Vec<_> =
        journal_files(dir).into_iter().map(|path| (std::fs::read(&path).expect("read"), path)).collect();
    let made = commits();
    assert_eq!(journal_files(dir).len(), before.len(), "the commits are in the segments there were");
    for (was, path) in before {
        let now = std::fs::read(&path).expect("read");
        if let Some(from) = was.iter().zip(&now).position(|(was, now)| was != now) {
            let file = OpenOptions::new().write(true).open(&path).expect("open segment");
            file.write_all_at(&was[from..], from as u64).expect("take the commits back");
        }
    }
    let lock = OpenOptions::new().read(true).write(true).open(dir.join("lock")).expect("open lock file");
    let word = |at: u64| {
        let mut bytes = [0; 8];
        lock.read_exact_at(&mut bytes, at * 8).expect("read lock word");
        u64::from_ne_bytes(bytes)
    };
    assert_eq!(word(LOCK_LAYOUT_WORD), LOCK_LAYOUT_V5, "the lock file is laid out as this test knows it");
    let poisoned = word(LOCK_GENERATION_WORD) | LOCK_POISONED;
    lock.write_all_at(&poisoned.to_ne_bytes(), LOCK_GENERATION_WORD * 8).expect("fail the session");
    made
}
