//! Public Database lifecycle coverage. No test invokes the maintenance helper.

use elmdb::{
    CanonicalValue, ChangedPosition, CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, Database, ErrorCode,
    OpenOptions, Schema, Seq, TransactOptions, WireOp, u64_to_seq,
};
use elmdb_hardwood::{
    Db, HardwoodError, HardwoodStore, TREE_FEED, decode_feed_key, encode_feed_key, encode_feed_value,
    read_feed_deleted_through_snap, seq_to_u64, tx_commit_seq,
};
use serde_json::json;

fn create(dir: &std::path::Path) {
    let db = Database::open(dir, OpenOptions::default()).unwrap();
    let schema = serde_json::from_value::<Schema>(json!({
        "types": {"Doc": {"fields": {"body": {"type": "bytes"}}}}, "relations": {}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    db.close().unwrap();
}

fn insert(db: &Database, i: usize) -> Seq {
    let result = db
        .execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("doc-{i}")),
            fields: vec![("body".into(), CanonicalValue::Bytes(Vec::new()))],
        }])
        .unwrap();
    u64_to_seq(result.commit_seq.unwrap())
}

fn pin(db: &Database) -> ChangedPosition {
    let spec =
        CursorAdvanceSpec { position: CursorPositionTarget::ReadsFrom, pass: CursorPassTarget::None, version: 1 };
    db.transact_scoped(TransactOptions::default(), || db.advance_cursor("projection", None, &spec))
        .unwrap()
        .position
        .clone()
}

// Plant one commit of historical deletes at the production cap without first
// creating and destroying 65k entities. Real facade commits then cross the cap.
fn fill_to_cap(db: &Database) -> Seq {
    let tid = db.schema().unwrap().type_by_name("Doc").unwrap().id.0;
    let raw = HardwoodStore::open_existing(db.dir()).unwrap();
    let (_, commit) = raw
        .write(|tx| {
            let seq = tx_commit_seq(tx)?;
            let mut load = tx.load();
            for i in 0..65_536 {
                load.put(&encode_feed_key(seq, tid, &format!("old-{i:05}")), &encode_feed_value(true))?;
            }
            let loaded = load.seal()?;
            tx.plant(TREE_FEED, &loaded)?;
            Ok::<_, HardwoodError>(())
        })
        .unwrap();
    raw.close();
    commit.seq
}

#[test]
fn no_cursors_prunes_whole_commits_after_the_write_interval() {
    let dir = tempfile::tempdir().unwrap();
    create(dir.path());
    let db = Database::open_existing(dir.path(), OpenOptions::default()).unwrap();
    let start = ChangedPosition::at(u64_to_seq(db.last_commit().unwrap()));
    let filled = fill_to_cap(&db);
    // Mix eager commits and lazy inserts. Neither opens the writer for pruning.
    for _ in 0..128 {
        db.next_counter("advance").unwrap();
    }
    for i in 129..256 {
        insert(&db, i);
    }
    let first = db.changed_since(&["Doc"], &start, 1).unwrap();
    assert_eq!(first.destroyed, ["old-00000"]);
    assert_eq!(first.next.sequence, filled);
    let last = insert(&db, 256);
    // A sync queues behind maintenance on the actor, so what follows reads after it with no polling.
    db.sync().unwrap();
    assert!(!db.changed_since(&["Doc"], &start, 1).unwrap().complete);
    assert!(!db.changed_since(&["Doc"], &first.next, 1).unwrap().complete);
    let retained = db.changed_since(&["Doc"], &ChangedPosition::at(filled), 256).unwrap();
    assert!(retained.complete && retained.done);
    assert_eq!(retained.ids.len(), 128);
    assert_eq!(retained.sequences.last(), Some(&last));
    db.close().unwrap();
}

#[test]
fn open_respects_pins_and_read_only_then_conflicts_with_a_tracked_feed_reader() {
    let dir = tempfile::tempdir().unwrap();
    create(dir.path());
    let open =
        |read_only| Database::open_existing(dir.path(), OpenOptions { read_only, ..Default::default() }).unwrap();
    let db = open(false);
    let start = pin(&db);
    fill_to_cap(&db);
    let head = insert(&db, 1);
    open(false).close().unwrap();
    assert_eq!(u64_to_seq(db.last_commit().unwrap()), head, "a retained cursor defeats the cap");
    assert!(db.reset_cursor("projection").unwrap());
    db.sync().unwrap();
    let before = db.last_commit().unwrap();
    let ro = open(true);
    assert!(ro.changed_since(&["Doc"], &start, 1).unwrap().complete);
    ro.close().unwrap();
    assert_eq!(db.last_commit().unwrap(), before);
    let _ = db.changed_elsewhere().unwrap();

    let result = db.transact_scoped(TransactOptions::default(), || {
        assert_eq!(db.changed_since(&["Doc"], &start, 1)?.destroyed, ["old-00000"]);
        std::thread::scope(|scope| scope.spawn(|| open(false).close().unwrap()).join().unwrap());
        db.next_counter("upgrade")
    });
    assert_eq!(result.unwrap_err().code, ErrorCode::WriteConflict);
    assert_eq!(db.get_counter("upgrade").unwrap(), 0);
    assert!(!db.changed_elsewhere().unwrap(), "maintenance must not report an external user write");
    assert!(!db.changed_since(&["Doc"], &start, 1).unwrap().complete);
    let after = db.last_commit().unwrap();
    assert!(after > before);
    open(false).close().unwrap();
    assert_eq!(db.last_commit().unwrap(), after, "a second pass has no work");
    db.close().unwrap();
}

#[test]
fn opening_inside_any_transaction_defers_maintenance_until_the_first_write() {
    let dir = tempfile::tempdir().unwrap();
    create(dir.path());
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let start = ChangedPosition::at(u64_to_seq(db.last_commit().unwrap()));
    fill_to_cap(&db);
    insert(&db, 1);
    let open_while_writing = |owner: &Database| {
        owner
            .transact_scoped(TransactOptions::default(), || {
                owner.next_counter("holding-writer")?;
                Database::open(dir.path(), OpenOptions::default())
            })
            .unwrap()
    };
    let sibling = open_while_writing(&db);
    assert!(sibling.changed_since(&["Doc"], &start, 1).unwrap().complete);
    sibling.close().unwrap();

    let other_dir = tempfile::tempdir().unwrap();
    let other = Database::open(other_dir.path(), OpenOptions::default()).unwrap();
    let deferred = open_while_writing(&other);
    assert!(deferred.changed_since(&["Doc"], &start, 1).unwrap().complete);
    deferred.next_counter("first-write").unwrap();
    // The maintenance runs behind that write on the actor, and the sync behind both.
    deferred.sync().unwrap();
    assert!(!deferred.changed_since(&["Doc"], &start, 1).unwrap().complete);
    deferred.close().unwrap();
    other.close().unwrap();
    db.close().unwrap();
}

#[test]
fn abandoned_cursor_keeps_the_exact_floor_and_its_continuations() {
    let dir = tempfile::tempdir().unwrap();
    create(dir.path());
    let opts = OpenOptions { unsafe_test_feed_cap_segments: Some(1), ..Default::default() };
    let open = || Database::open_existing(dir.path(), opts.clone()).unwrap();
    // Each route needs its own pre-trim cache, so an earlier probe cannot
    // mask a missing retention check on a different route.
    let [db, direct, worker, tracked] = std::array::from_fn(|_| open());
    let start = pin(&db);
    let expired = insert(&db, 0);
    // Two batches just over 16 MiB force two checkpoints. After segment zero
    // is trimmed, the retained journal starts partway through the first batch.
    // Incompressible data ensures the blobs actually fill the segments.
    let mut x = 0x92da_8845_ade3_7521_u64;
    let body: Vec<u8> = (0..864 * 1024)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect();
    let batch = |batch_no| {
        let ops: Vec<_> = (0..20)
            .map(|i| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("batch-{batch_no}-{i:02}")),
                fields: vec![("body".into(), CanonicalValue::Bytes(body.clone()))],
            })
            .collect();
        u64_to_seq(db.execute_batch(&ops).unwrap().commit_seq.unwrap())
    };
    let first = batch(1);
    batch(2);
    assert_eq!(db.read_cursor("projection").unwrap().unwrap().position, start);
    let raw = Db::open(dir.path()).unwrap();
    assert_eq!(raw.changes_floor().unwrap(), first);
    // No scheduled pass yet. All feed rows are still physically present.
    assert_eq!(raw.read(|snap| snap.count(TREE_FEED)).unwrap().0, 41);
    let expired_pos = ChangedPosition::at(expired);
    db.transact_scoped(TransactOptions::default(), || {
        assert!(!db.changed_since(&["Doc"], &expired_pos, 1)?.complete);
        db.next_counter("upgrade")?;
        assert!(!db.changed_since(&["Doc"], &expired_pos, 1)?.complete);
        Ok(())
    })
    .unwrap();
    assert!(!db.changed_since(&["Doc"], &start, 1).unwrap().complete);
    let probe = |db: &Database| db.read_scoped(|view| view.changed_since(&["Doc"], &expired_pos, 1)).unwrap();
    assert!(!probe(&direct).complete);
    assert!(!std::thread::scope(|scope| scope.spawn(|| probe(&worker)).join().unwrap()).complete);
    let (page, _) = tracked.read_tracked_watch(1, |v| v.changed_since(&["Doc"], &expired_pos, 1)).unwrap();
    assert!(!page.complete);
    // Opening a writable handle removes the stale prefix without disturbing
    // continuations in the first commit whose suffix is still retained.
    open().close().unwrap();
    raw.read(|snap| {
        assert_eq!(read_feed_deleted_through_snap(snap)?, expired);
        assert_eq!(snap.count(TREE_FEED)?, 40);
        let (key, _) = snap.select(TREE_FEED, 0)?.unwrap();
        assert_eq!(decode_feed_key(&key)?.0, first);
        Ok::<_, HardwoodError>(())
    })
    .unwrap();
    let tid = db.schema().unwrap().type_by_name("Doc").unwrap().id.0;
    let resume =
        ChangedPosition { sequence: first, key: Some(format!("{tid:04x}@{:016x}:batch-1-00", seq_to_u64(first))) };
    assert_eq!(db.changed_since(&["Doc"], &resume, 1).unwrap().ids, ["batch-1-01"]);
    db.close().unwrap();
}

#[test]
fn stats_tell_what_keeps_the_feed_from_being_pruned() {
    let dir = tempfile::tempdir().unwrap();
    create(dir.path());
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    assert_eq!(db.stats().unwrap().background_failures, Default::default());
    // A feed at its cap, of rows that are none of elmdb's.
    let raw = HardwoodStore::open_existing(db.dir()).unwrap();
    raw.write(|tx| {
        let mut load = tx.load();
        for n in 0_u32..65_536 {
            load.put(&[&[0], &n.to_be_bytes()[..]].concat(), b"")?;
        }
        let loaded = load.seal()?;
        tx.plant(TREE_FEED, &loaded)?;
        Ok::<_, HardwoodError>(())
    })
    .unwrap();

    // The storage thread prunes once in 256 commits, and those succeed whatever becomes of it. It does so after the
    // last of them has returned, and before it answers anything else.
    let failures_after = |commits: std::ops::Range<_>| {
        for i in commits {
            insert(&db, i);
        }
        db.replaced_elsewhere().unwrap();
        db.stats().unwrap().background_failures
    };
    let failures = failures_after(0..256);
    assert!(failures.feed_prune.as_ref().is_some_and(|why| why.contains("feed key too short")), "{failures:?}");
    assert_eq!((failures.checkpoint, failures.wake), (None, None));

    let foreign = (std::ops::Bound::Unbounded, std::ops::Bound::Excluded(vec![1]));
    raw.write(|tx| Ok::<_, HardwoodError>(tx.delete_range(TREE_FEED, &foreign)?)).unwrap();
    raw.close();
    assert_eq!(failures_after(256..512), Default::default());
}
