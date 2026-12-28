//! A recovery after a failed sync loses the commits the disk never got, with processes and handles attached that have
//! read them. What they read was taken back, and they must be told so.
//!
//! `cfg(unix)` because the tests write the lock file and the journal while they are open.

#![cfg(unix)]

use std::path::Path;
use std::sync::mpsc::channel;
use std::time::Duration;

use elmdb_hardwood::{
    ChangedEntities, ChangedPosition, Durability, FeedDeltaEntry, HardwoodError, HardwoodKvStore, HardwoodStore, Seq,
    write_feed_entries_tx,
};
use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite, StorageError};
use hardwood::Ranges;

#[path = "support/lose.rs"]
mod lose;
use lose::lose;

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
    let first_page = || {
        let page = writer.changed_since(&[1], &ChangedPosition::at(Seq::NONE), 1).expect("page");
        assert_eq!((page.ids.as_slice(), page.done), (&["first".to_owned()][..], false));
        page.next
    };
    let kept_page = first_page();
    let (lost, lost_page) = lose(dir.path(), || (put(&writer, "lost"), first_page()));
    let next = put(&writer, "next");

    let outside = |since: &ChangedPosition| writer.changed_since(&[1], since, 10).expect("page");
    let direct = |since: &ChangedPosition| {
        kv.with_read(|ro| Ok::<_, StorageError>(ro.changed_since(&[1], since, next, 10)?)).expect("page")
    };
    let on_a_reader = |since: &ChangedPosition| {
        std::thread::scope(|threads| {
            let read = || kv.begin_read().expect("read").changed_since(&[1], since, next, 10).expect("page");
            threads.spawn(read).join().expect("join")
        })
    };
    let in_a_unit = |since: &ChangedPosition, writes: bool| {
        let mut unit = kv.begin_lazy_write().expect("begin");
        if writes {
            let tree = unit.open_subdb("t", DbFlags::DEFAULT).expect("tree");
            unit.put(tree, b"k", b"v").expect("put");
        }
        unit.changed_since_in_tx(&[1], since, next, 10).expect("page")
    };
    let in_a_write = |since: &ChangedPosition| {
        let write = kv.begin_write().expect("begin");
        let page = write.changed_since_in_tx(&[1], since, next, 10).expect("page");
        write.abort();
        page
    };
    type Read<'a> = (&'a str, &'a dyn Fn(&ChangedPosition) -> ChangedEntities);
    let reads: [Read<'_>; 6] = [
        ("outside", &outside),
        ("direct", &direct),
        ("on a reader thread", &on_a_reader),
        ("in a unit", &|since| in_a_unit(since, false)),
        ("in a unit that writes", &|since| in_a_unit(since, true)),
        ("in a write", &in_a_write),
    ];
    for (how, read) in reads {
        for gone in [&ChangedPosition::at(lost), &lost_page] {
            let page = read(gone);
            assert!(!page.complete, "{how}: the reader may have a row that is gone since {gone:?}");
            assert_eq!(&page.next, gone, "{how}");
        }
        let at = ChangedPosition::at;
        for (since, ids) in [
            (at(old), &["kept", "next"][..]),
            (at(kept), &["next"]),
            (at(next), &[]),
            (kept_page.clone(), &["old", "kept", "next"]),
        ] {
            let page = read(&since);
            assert!(page.complete, "{how}: {since:?} is still there");
            assert_eq!(page.ids, ids, "{how}");
        }
        assert!(read(&at(Seq::NONE)).complete, "{how}: the beginning is always there");
    }
    writer.close();
    kv.close();
}

/// The commits of an epoch are on the disk, or known to be lost, when the next epoch begins.
#[test]
fn a_last_sync_does_not_wait_for_commits_of_a_later_epoch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (kv, writer, _) = reopened(dir.path());
    let mut own = kv.begin_write().expect("begin");
    let tree = own.open_subdb("t", DbFlags::DEFAULT).expect("tree");
    own.put(tree, b"own", b"v").expect("put");
    let own = own.commit().expect("commit").txnid;
    writer.wait_durable(elmdb_hardwood::u64_to_seq(own)).expect("sync");
    lose(dir.path(), || put(&writer, "lost"));
    // Another process recovers the database, commits without a sync, and begins a long write.
    let other = HardwoodKvStore::open(dir.path(), false).expect("open other");
    assert!(put(&writer, "next").epoch() > elmdb_hardwood::u64_to_seq(own).epoch());
    let write = other.begin_write().expect("begin elsewhere");
    let synced = kv.sync_own(Some(Duration::from_secs(5)));
    write.abort();
    assert!(matches!(synced, Ok(Some(()))), "{synced:?}");
    writer.close();
    other.close();
    kv.close();
}
