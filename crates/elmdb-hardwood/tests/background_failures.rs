//! Work that no caller waits for tells what it failed with, and goes on once it can.

use std::ops::Bound;
#[cfg(unix)]
use std::path::Path;
use std::time::{Duration, Instant};

use elmdb_hardwood::{HardwoodError, HardwoodKvStore, HardwoodStore};
use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite};

fn write(kv: &HardwoodKvStore, key: &[u8]) {
    let mut write = kv.begin_write().expect("begin");
    let t = write.open_subdb("t", DbFlags::DEFAULT).expect("tree");
    write.put(t, key, b"v").expect("put");
    write.commit().expect("commit");
}

fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "never saw {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn a_feed_that_cannot_be_pruned_is_told_until_it_can() {
    let dir = tempfile::tempdir().expect("tempdir");
    let kv = HardwoodKvStore::open(dir.path(), false).expect("open");
    write(&kv, b"first");
    let other = HardwoodStore::open(dir.path()).expect("open");
    // One row more than an unpinned feed keeps, and the row that goes first is none that elmdb wrote.
    other
        .write(|tx| -> Result<(), HardwoodError> {
            tx.put(b"feed", b"\x00", b"")?;
            for n in 0u32..65_536 {
                let mut key = [&[0xff; 10][..], b"note:"].concat();
                key.extend_from_slice(&n.to_be_bytes());
                tx.put(b"feed", &key, b"")?;
            }
            Ok(())
        })
        .expect("fill the feed");
    kv.start_feed_maintenance(true).expect("prune after the next commit");
    assert_eq!(kv.background_failures().feed_prune, None);
    write(&kv, b"second");
    until("the failure", || kv.background_failures().feed_prune.is_some());
    write(&kv, b"commits go on");

    other
        .write(|tx| Ok::<_, HardwoodError>(tx.delete_range(b"feed", &(Bound::Unbounded, Bound::Unbounded))?))
        .expect("mend");
    kv.start_feed_maintenance(false).expect("prune");
    assert_eq!(kv.background_failures().feed_prune, None);
}

/// Fails the session and keeps any handle from recovering it, for as long as `during` runs.
#[cfg(unix)]
fn unrecoverable(dir: &Path, during: impl FnOnce()) {
    use std::os::unix::fs::FileExt;
    const GENERATION_WORD: u64 = 3;
    const POISONED: u64 = 1 << 63;
    let hidden = dir.join("data-hidden");
    std::fs::rename(dir.join("data"), &hidden).expect("hide the data");
    let lock = std::fs::OpenOptions::new().read(true).write(true).open(dir.join("lock")).expect("open lock file");
    let mut word = [0; 8];
    lock.read_exact_at(&mut word, GENERATION_WORD * 8).expect("read");
    let poisoned = u64::from_ne_bytes(word) | POISONED;
    lock.write_all_at(&poisoned.to_ne_bytes(), GENERATION_WORD * 8).expect("fail the session");
    during();
    std::fs::rename(&hidden, dir.join("data")).expect("show the data");
}

#[test]
#[cfg(unix)]
fn a_wake_thread_that_fails_says_so_and_wakes_listeners_once_it_can() {
    use elmdb_storage::locks::sync::{Arc, AtomicU64, Ordering};
    let dir = tempfile::tempdir().expect("tempdir");
    let kv = HardwoodKvStore::open(dir.path(), false).expect("open");
    write(&kv, b"first");
    let heard = Arc::new(AtomicU64::new(0));
    let told = Arc::clone(&heard);
    kv.on_found_elsewhere(std::sync::Arc::new(move |_| {
        told.fetch_add(1, Ordering::SeqCst);
    }))
    .expect("listen");
    assert_eq!(kv.background_failures(), elmdb_hardwood::BackgroundFailures::default());

    unrecoverable(dir.path(), || {
        until("the failure", || kv.background_failures().wake.is_some());
    });
    until("the recovery", || kv.background_failures().wake.is_none());
    let before = heard.load(Ordering::SeqCst);
    let other = HardwoodKvStore::open(dir.path(), false).expect("open");
    write(&other, b"elsewhere");
    until("the commit elsewhere", || heard.load(Ordering::SeqCst) > before);
}
