//! A recovery after a failed sync loses the commits the disk never got, with processes and handles attached that have
//! read them. What they read was taken back, and they must be told so.
//!
//! `cfg(unix)` because the tests write the lock file and the journal while they are open.

#![cfg(unix)]

use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc::channel;
use std::time::Duration;

use elmdb_hardwood::{
    ChangedPosition, Durability, FeedDeltaEntry, HardwoodError, HardwoodKvStore, HardwoodStore, Seq,
    write_feed_entries_tx,
};
use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite, StorageError};
use hardwood::Ranges;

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
fn lose<T>(dir: &Path, commits: impl FnOnce() -> T) -> T {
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

fn put(store: &HardwoodStore, key: &str) -> Seq {
    let entry = FeedDeltaEntry { entity_id: key.to_owned(), type_id: 1, destroyed: false };
    let (_, commit) = store
        .write(|tx| {
            let seq = tx.seq()?;
            write_feed_entries_tx(tx, seq, &[entry])?;
            tx.put(b"t", key.as_bytes(), b"v").map_err(HardwoodError::from)
        })
        .expect("write");
    commit.seq
}

fn key(key: &str) -> Ranges {
    let mut ranges = Ranges::new();
    ranges.key(b"t", key.as_bytes());
    ranges
}

/// A database that has a session behind it, open for reads and writes, and its newest commit.
fn reopened(dir: &Path) -> (HardwoodKvStore, HardwoodStore, Seq) {
    let store = HardwoodStore::open(dir).expect("create");
    put(&store, "first");
    let old = put(&store, "old");
    store.close();
    let kv = HardwoodKvStore::open(dir, false).expect("open kv");
    (kv, HardwoodStore::open(dir).expect("open direct"), old)
}

#[test]
fn what_was_read_of_a_lost_commit_counts_as_changed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (kv, writer, old) = reopened(dir.path());
    let changed = |ranges: &Ranges, since| kv.ranges_changed_since(ranges, since).expect("check").0;
    assert!(!changed(&key("x"), old), "nothing was written since");
    put(&writer, "a");
    assert!(!changed(&key("x"), old), "a session's first write is no loss");
    assert!(changed(&key("a"), old));

    let kept = put(&writer, "kept");
    assert_eq!(writer.wait_durable(kept).expect("sync"), Durability::Durable);
    let lost = lose(dir.path(), || {
        put(&writer, "lost");
        put(&writer, "lost too")
    });
    // Someone recovers the database and writes on, but nothing that the reads below cover.
    let next = put(&writer, "next");
    assert!(next.epoch() > lost.epoch() && next > lost);
    assert_eq!(writer.durable(lost).expect("durable"), Durability::Lost);
    for since in [lost, Seq::new(lost.epoch(), lost.place() - 1)] {
        assert!(changed(&key("lost"), since), "the row is gone again");
        assert!(changed(&key("x"), since), "no commit says what was lost");
    }
    for since in [kept, old] {
        assert!(!changed(&key("lost"), since), "{since:?} never had the row, and is still there");
        assert!(changed(&key("next"), since));
    }
    assert!(kv.journal_changes_since(elmdb_hardwood::seq_to_u64(lost)).expect("journal").is_none());
    assert!(kv.journal_changes_since(elmdb_hardwood::seq_to_u64(kept)).expect("journal").is_some());
    writer.close();
    kv.close();
}

#[test]
fn a_loss_is_found_elsewhere_and_a_first_write_is_not() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (kv, writer, _) = reopened(dir.path());
    let other = HardwoodStore::open(dir.path()).expect("open other");
    assert!(!writer.poll_external_changes().expect("poll").found_elsewhere);
    put(&writer, "a");
    assert!(!writer.poll_external_changes().expect("poll").found_elsewhere, "its own first write");
    let kept = put(&writer, "kept");
    writer.wait_durable(kept).expect("sync");
    assert!(other.poll_external_changes().expect("poll").found_elsewhere);

    let (found, heard) = channel();
    kv.poll_external_changes().expect("poll");
    kv.on_found_elsewhere(std::sync::Arc::new(move |head| found.send(head).expect("the test listens")))
        .expect("listen");
    lose(dir.path(), || {
        put(&writer, "lost");
        assert!(heard.recv_timeout(Duration::from_secs(20)).is_ok(), "the listener has seen the commit");
    });
    // The recovery itself makes a commit, one that holds no data.
    writer.wait_durable(kept).expect("recover");
    let head = heard.recv_timeout(Duration::from_secs(20)).expect("what the listener saw was taken back");
    assert!(head > kept);
    let poll = writer.poll_external_changes().expect("poll");
    assert!(poll.found_elsewhere, "this handle's own commit was taken back");
    assert!(poll.changes.is_none());
    assert!(!other.poll_external_changes().expect("poll").found_elsewhere, "this one never saw it");
    assert!(!writer.poll_external_changes().expect("poll").found_elsewhere, "it is told once");
    for store in [writer, other] {
        store.close();
    }
    kv.close();
}

#[test]
fn a_feed_position_at_a_lost_commit_cannot_be_read_on_from() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (kv, writer, old) = reopened(dir.path());
    let kept = put(&writer, "kept");
    writer.wait_durable(kept).expect("sync");
    let lost = lose(dir.path(), || put(&writer, "lost"));
    let next = put(&writer, "next");

    let page_of = |since: Seq| ChangedPosition::at(since);
    let outside = |since| writer.changed_since(&[1], &page_of(since), 10).expect("page");
    let direct = |since| {
        kv.with_read(|ro| Ok::<_, StorageError>(ro.changed_since(&[1], &page_of(since), next, 10)?)).expect("page")
    };
    let on_a_reader = |since| {
        std::thread::scope(|threads| {
            let read = || kv.begin_read().expect("read").changed_since(&[1], &page_of(since), next, 10).expect("page");
            threads.spawn(read).join().expect("join")
        })
    };
    let in_a_unit = |since, writes: bool| {
        let mut unit = kv.begin_lazy_write().expect("begin");
        if writes {
            let tree = unit.open_subdb("t", DbFlags::DEFAULT).expect("tree");
            unit.put(tree, b"k", b"v").expect("put");
        }
        unit.changed_since_in_tx(&[1], &page_of(since), next, 10).expect("page")
    };
    let in_a_write = |since| {
        let write = kv.begin_write().expect("begin");
        let page = write.changed_since_in_tx(&[1], &page_of(since), next, 10).expect("page");
        write.abort();
        page
    };
    type Read<'a> = (&'a str, &'a dyn Fn(Seq) -> elmdb_hardwood::ChangedEntities);
    let reads: [Read<'_>; 6] = [
        ("outside", &outside),
        ("direct", &direct),
        ("on a reader thread", &on_a_reader),
        ("in a unit", &|since| in_a_unit(since, false)),
        ("in a unit that writes", &|since| in_a_unit(since, true)),
        ("in a write", &in_a_write),
    ];
    for (how, read) in reads {
        let page = read(lost);
        assert!(!page.complete, "{how}: the reader has a row that is gone");
        assert_eq!(page.next, page_of(lost), "{how}");
        for (since, ids) in [(old, &["kept", "next"][..]), (kept, &["next"]), (next, &[])] {
            let page = read(since);
            assert!(page.complete, "{how}: {since:?} is still there");
            assert_eq!(page.ids, ids, "{how}");
        }
        assert!(read(Seq::NONE).complete, "{how}: the beginning is always there");
    }
    writer.close();
    kv.close();
}
