use std::path::Path;

/// How many handles of this process have the database open. Each keeps an `own-*` file open and locked, which stays
/// behind when the handle is closed.
#[cfg(not(target_os = "linux"))]
pub fn open_handles(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .expect("read dir")
        .map(|entry| entry.expect("entry"))
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("own-"))
        .filter(|entry| std::fs::File::open(entry.path()).expect("own file").try_lock().is_err())
        .count()
}

/// As above. Hardwood's locks on Linux belong to an open file description, and `File::try_lock` takes one of another
/// kind, which never meets them. So this counts the files that the process has open. A handle that was opened later
/// keeps those of the earlier ones open too, so one that was closed before it still counts.
#[cfg(target_os = "linux")]
pub fn open_handles(dir: &Path) -> usize {
    let own = dir.canonicalize().expect("directory").join("own-").into_os_string().into_encoded_bytes();
    let open: std::collections::BTreeSet<_> = std::fs::read_dir("/proc/self/fd")
        .expect("open files")
        // One that was closed since it was listed has no name any more.
        .filter_map(|entry| std::fs::read_link(entry.expect("entry").path()).ok())
        .filter(|path| path.as_os_str().as_encoded_bytes().starts_with(&own))
        .collect();
    open.len()
}
