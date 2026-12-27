//! Slice 4 integration tests: same-commit `TREE_FEED` deltas & bounded `changedSince`,
//! native `hardwood` projection cursors + symbolic targets + CAS/soft-reset/replacement tombstones,
//! two-part pruning, and cross-thread `onFoundElsewhere` / `changedElsewhere` wake pump.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use elmdb_hardwood::{
    ChangedPosition, CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, FeedDeltaEntry, HardwoodError,
    HardwoodStore, Seq, TREE_ENTITIES, advance_cursor_tx, changed_since_snap, changed_since_tx,
    prune_feed_to_active_cursors_tx, read_cursor_snap, read_cursor_tx, read_feed_deleted_through_snap, reset_cursor_tx,
    seq_to_u64, tx_commit_seq, write_feed_entries_tx,
};

/// The key a page of the feed ends with, for one of type 1 read at `read_at` whose last row was `entity_id`.
fn continuation(read_at: Seq, entity_id: &str) -> String {
    format!("0001@{:016x}:{entity_id}", seq_to_u64(read_at))
}

#[test]
fn tx_commit_seq_matches_actual_commit_across_fresh_db_same_epoch_and_reopen_epochs() {
    let dir = tempfile::tempdir().expect("tempdir");

    // Epoch 1: fresh DB first commit + same-epoch follow-up commits.
    {
        let store = HardwoodStore::open(dir.path()).expect("open fresh");
        let (predicted1, c1) = store
            .write(|tx| {
                let s = tx_commit_seq(tx)?;
                tx.put(TREE_ENTITIES, b"k1", b"v1")?;
                Ok::<_, HardwoodError>(s)
            })
            .expect("commit 1");
        assert_eq!(predicted1, c1.seq);
        assert!(c1.seq.epoch() >= 1 && c1.seq.place() >= 1);

        let (predicted2, c2) = store
            .write(|tx| {
                let s = tx_commit_seq(tx)?;
                tx.put(TREE_ENTITIES, b"k2", b"v2")?;
                Ok::<_, HardwoodError>(s)
            })
            .expect("commit 2");
        assert_eq!(predicted2, c2.seq);
        assert_eq!(c2.seq, c1.seq.next().expect("same-epoch next"));

        store.wait_durable_strict(c2.seq).expect("sync");
        store.close();
    }

    // Multiple empty open/close cycles before writing in a later epoch.
    for _ in 0..3 {
        let store = HardwoodStore::open_existing(dir.path()).expect("empty reopen");
        store.close();
    }

    // Reopened DB: first write starts a new epoch.
    {
        let store = HardwoodStore::open_existing(dir.path()).expect("reopen for write");
        let (predicted, c_reopen) = store
            .write(|tx| {
                let s = tx_commit_seq(tx)?;
                tx.put(TREE_ENTITIES, b"k3", b"v3")?;
                Ok::<_, HardwoodError>(s)
            })
            .expect("reopen commit");
        assert_eq!(predicted, c_reopen.seq);
        assert!(c_reopen.seq.epoch() >= 2, "expected epoch >= 2 after reopen, got {:?}", c_reopen.seq);
        assert!(c_reopen.seq.place() >= 1);
        store.close();
    }
}

#[test]
fn feed_same_commit_dedup_type_filter_pagination_and_bounded_scan() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open");

    const TYPE_NOTE: u16 = 1;
    const TYPE_TASK: u16 = 2;
    const TYPE_COLLECTION: u16 = 3;

    // Commit 1: two Notes (n2 updated then destroyed -> destroyed), plus n_recreate destroyed then
    // recreated in the same commit -> last-write-wins (changed, not destroyed), one Task, one Collection.
    let (_, c1) = store
        .write(|tx| {
            let seq = tx_commit_seq(tx)?;
            write_feed_entries_tx(
                tx,
                seq,
                &[
                    FeedDeltaEntry { entity_id: "n1".into(), type_id: TYPE_NOTE, destroyed: false },
                    FeedDeltaEntry { entity_id: "n2".into(), type_id: TYPE_NOTE, destroyed: false },
                    FeedDeltaEntry { entity_id: "n2".into(), type_id: TYPE_NOTE, destroyed: true },
                    FeedDeltaEntry { entity_id: "n_re".into(), type_id: TYPE_NOTE, destroyed: true },
                    FeedDeltaEntry { entity_id: "n_re".into(), type_id: TYPE_NOTE, destroyed: false },
                    FeedDeltaEntry { entity_id: "t1".into(), type_id: TYPE_TASK, destroyed: false },
                    FeedDeltaEntry { entity_id: "c1".into(), type_id: TYPE_COLLECTION, destroyed: false },
                ],
            )?;
            Ok::<_, HardwoodError>(())
        })
        .expect("c1");

    // Commit 2: two more Notes.
    let (_, c2) = store
        .write(|tx| {
            let seq = tx_commit_seq(tx)?;
            write_feed_entries_tx(
                tx,
                seq,
                &[
                    FeedDeltaEntry { entity_id: "n3".into(), type_id: TYPE_NOTE, destroyed: false },
                    FeedDeltaEntry { entity_id: "n4".into(), type_id: TYPE_NOTE, destroyed: false },
                ],
            )?;
            Ok::<_, HardwoodError>(())
        })
        .expect("c2");

    // Paginate with limit = 2 across Note + Task (6 matching entries: n1, n2[destroyed], n_re, t1, n3, n4).
    let mut pos = ChangedPosition::at(Seq::NONE);
    let mut all_ids = Vec::new();
    let mut all_seqs = Vec::new();
    let mut all_destroyed = Vec::new();
    let mut pages = 0usize;

    loop {
        let page = store.changed_since(&[TYPE_NOTE, TYPE_TASK], &pos, 2).expect("changed_since");
        assert!(page.complete);
        assert_eq!(page.ids.len(), page.sequences.len());
        all_ids.extend(page.ids);
        all_seqs.extend(page.sequences);
        all_destroyed.extend(page.destroyed);
        pages += 1;
        pos = page.next;
        if page.done {
            assert_eq!(pos, ChangedPosition::at(c2.seq));
            break;
        }
        assert!(pos.key.is_some(), "incomplete page must return continuation key");
    }

    assert_eq!(pages, 3, "6 matching entries at limit=2 must span 3 pages");
    assert_eq!(all_ids, vec!["n1", "n_re", "t1", "n3", "n4"]);
    assert_eq!(all_seqs, vec![c1.seq, c1.seq, c1.seq, c2.seq, c2.seq]);
    assert_eq!(all_destroyed, vec!["n2"]);

    // Future / post-recovery `position.sequence > snap_seq` must return `complete: false` without rewinding `next`.
    let future_pos = ChangedPosition::at(Seq::new(99, 1));
    let future_page = store.changed_since(&[TYPE_NOTE], &future_pos, 10).expect("future changed_since");
    assert!(!future_page.complete);
    assert_eq!(future_page.next, future_pos);

    // Bounded scan on Snap capped at `c1.seq` must strictly exclude `c2.seq`.
    let (bounded_snap, _) = store
        .read(|snap| changed_since_snap(snap, &[TYPE_NOTE], &ChangedPosition::at(Seq::NONE), c1.seq, 10, None))
        .expect("bounded snap");
    assert!(bounded_snap.complete && bounded_snap.done);
    assert_eq!(bounded_snap.ids, vec!["n1", "n_re"]);
    assert_eq!(bounded_snap.destroyed, vec!["n2"]);
    assert_eq!(bounded_snap.next, ChangedPosition::at(c1.seq));

    // A reader that has more than the bound shows keeps its place, and is told that the page can't be relied on.
    let ahead = ChangedPosition::at(c2.seq);
    let (page, _) = store
        .read(|snap| changed_since_snap(snap, &[TYPE_NOTE], &ahead, c1.seq, 10, None))
        .expect("snap behind the reader");
    assert!(!page.complete && page.done && page.ids.is_empty() && page.destroyed.is_empty());
    assert_eq!(page.next, ahead);

    // Bounded scan inside `Db::write` (`changed_since_tx`) works with zero re-entrancy panic and
    // respects `upper_seq = c1.seq` even while c3 is being written in the same tx.
    let (bounded_tx, _) = store
        .write(|tx| {
            let seq = tx_commit_seq(tx)?;
            write_feed_entries_tx(
                tx,
                seq,
                &[FeedDeltaEntry { entity_id: "n5".into(), type_id: TYPE_NOTE, destroyed: false }],
            )?;
            changed_since_tx(tx, &[TYPE_NOTE], &ChangedPosition::at(Seq::NONE), c1.seq, 10, None)
        })
        .expect("bounded tx");
    assert!(bounded_tx.complete && bounded_tx.done);
    assert_eq!(bounded_tx.ids, vec!["n1", "n_re"]);
    assert_eq!(bounded_tx.destroyed, vec!["n2"]);
}

#[test]
fn cursors_native_pin_symbolic_targets_pass_rev_cas_and_soft_reset() {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. Fresh DB: advance with symbolic `'thisCommit'` works on very first user commit.
    let c1_seq = {
        let store = HardwoodStore::open(dir.path()).expect("open");
        let (none_cur, _) = store.read(|snap| read_cursor_snap(snap, "search")).expect("read empty");
        assert!(none_cur.is_none());

        let (stored, c1) = store
            .write(|tx| {
                advance_cursor_tx(
                    tx,
                    "search",
                    None,
                    &CursorAdvanceSpec {
                        position: CursorPositionTarget::ThisCommit,
                        pass: CursorPassTarget::None,
                        version: 1,
                    },
                )
            })
            .expect("advance thisCommit on fresh db");
        assert_eq!(stored.position, ChangedPosition::at(c1.seq));
        assert_eq!(stored.native_pin, c1.seq);
        assert_eq!(stored.pass, None);
        assert_eq!(stored.rev, 1);

        let ((read_back, native_pin), _) = store
            .read(|snap| Ok::<_, HardwoodError>((read_cursor_snap(snap, "search")?, snap.cursor(b"search")?)))
            .expect("read back");
        assert_eq!(read_back, Some(stored.clone()));
        assert_eq!(native_pin, Some(c1.seq));

        // 2. Active full-pass cursor: `pass: ReadsFrom` pins native `\0cursors["search"]` at
        //    `reads_from` (c1) even as `position` walks to `ThisCommit` (c2).
        let (pass_stored, c2) = store
            .write(|tx| {
                let cur = read_cursor_tx(tx, "search")?.expect("exists");
                advance_cursor_tx(
                    tx,
                    "search",
                    Some(&cur),
                    &CursorAdvanceSpec {
                        position: CursorPositionTarget::ThisCommit,
                        pass: CursorPassTarget::ReadsFrom,
                        version: 2,
                    },
                )
            })
            .expect("advance with pass");
        assert_eq!(pass_stored.position, ChangedPosition::at(c2.seq));
        assert_eq!(pass_stored.pass, Some(c1.seq));
        assert_eq!(pass_stored.native_pin, c1.seq, "native pin must stay at pass while pass is active");
        assert_eq!(pass_stored.rev, 2);

        let (native_during_pass, _) = store.read(|snap| Ok::<_, HardwoodError>(snap.cursor(b"search")?)).expect("pin");
        assert_eq!(native_during_pass, Some(c1.seq));

        // 3. Same-pin concurrent CAS protection via `rev`: advance chunk 1 (keeping `pin == c1.seq`),
        //    then verify a second writer holding stale `pass_stored` (`rev == 2`, same `pin == c1.seq`)
        //    is rejected with `CursorMoved` rather than silently clobbering chunk 1!
        let (pass_chunk2, _) = store
            .write(|tx| {
                advance_cursor_tx(
                    tx,
                    "search",
                    Some(&pass_stored),
                    &CursorAdvanceSpec {
                        position: CursorPositionTarget::Concrete(ChangedPosition {
                            sequence: c2.seq,
                            key: Some(continuation(c2.seq, "chunk-1")),
                        }),
                        pass: CursorPassTarget::Concrete(c1.seq),
                        version: 2,
                    },
                )
            })
            .expect("chunk 1 advance");
        assert_eq!(pass_chunk2.native_pin, c1.seq);
        assert_eq!(pass_chunk2.rev, 3);

        let stale_same_pin = store.write(|tx| {
            advance_cursor_tx(
                tx,
                "search",
                Some(&pass_stored), // stale rev=2 even though native_pin==c1.seq matches!
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::Concrete(ChangedPosition {
                        sequence: c2.seq,
                        key: Some(continuation(c2.seq, "clobber")),
                    }),
                    pass: CursorPassTarget::Concrete(c1.seq),
                    version: 2,
                },
            )
        });
        assert!(matches!(stale_same_pin, Err(HardwoodError::CursorMoved)));

        // 4. Bogus future `position.sequence` even with valid `pass` must fail with `NotInHistory`.
        let bogus_pos_with_valid_pass = store.write(|tx| {
            advance_cursor_tx(
                tx,
                "search",
                Some(&pass_chunk2),
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::Concrete(ChangedPosition::at(Seq::new(99, 1))),
                    pass: CursorPassTarget::Concrete(c1.seq),
                    version: 2,
                },
            )
        });
        assert!(matches!(bogus_pos_with_valid_pass, Err(HardwoodError::NotInHistory { .. })));

        // 5. Creating an already-active cursor with `expected = None` fails with `CursorMoved`.
        let cas_create_existing = store.write(|tx| {
            advance_cursor_tx(
                tx,
                "search",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ReadsFrom,
                    pass: CursorPassTarget::None,
                    version: 2,
                },
            )
        });
        assert!(matches!(cas_create_existing, Err(HardwoodError::CursorMoved)));

        // 6. Reset cursor: deactivates envelope, advances native pin to reset commit (unpinning c1),
        //    causes stale pre-reset `expected` to fail with `CursorMoved`, and allows clean re-create.
        let (was_active, c_reset) = store.write(|tx| reset_cursor_tx(tx, "search")).expect("reset");
        assert!(was_active);
        let (after_reset, _) = store.read(|snap| read_cursor_snap(snap, "search")).expect("read after reset");
        assert!(after_reset.is_none());
        let (pin_after_reset, _) = store.read(|snap| Ok::<_, HardwoodError>(snap.cursor(b"search")?)).expect("pin");
        assert_eq!(pin_after_reset, None, "reset must physically end native cursor to unpin old journal segments");

        let stale_after_reset = store.write(|tx| {
            advance_cursor_tx(
                tx,
                "search",
                Some(&pass_chunk2),
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 3,
                },
            )
        });
        assert!(matches!(stale_after_reset, Err(HardwoodError::CursorMoved)));

        store.wait_durable_strict(c_reset.seq).expect("sync");
        store.close();
        c1.seq
    };

    // 7. Reopen in epoch >= 2 and re-create the reset cursor with `expected = None` and `'thisCommit'`.
    let store = HardwoodStore::open_existing(dir.path()).expect("reopen");
    let (recreated, c_recreate) = store
        .write(|tx| {
            advance_cursor_tx(
                tx,
                "search",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 4,
                },
            )
        })
        .expect("recreate after soft reset across reopen");
    assert!(c_recreate.seq.epoch() >= 2);
    assert!(c_recreate.seq > c1_seq);
    assert_eq!(recreated.position, ChangedPosition::at(c_recreate.seq));
    assert_eq!(recreated.native_pin, c_recreate.seq);
    store.close();
}

#[test]
fn cursors_survive_clear_reset_replace_with_dir_and_backup_without_desync() {
    let live_dir = tempfile::tempdir().expect("live dir");
    let backup_dir = tempfile::tempdir().expect("backup dir");
    let backup_path = backup_dir.path().join("snap");

    let live = HardwoodStore::open(live_dir.path()).expect("open live");

    // Register an active cursor on live DB.
    let (cur1, _) = live
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"e1", b"v1")?;
            advance_cursor_tx(
                tx,
                "proj/fts",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 1,
                },
            )
        })
        .expect("create cursor on live");

    // 1. Backup must strip `cursor_env/*` so opening the backup has no phantom/desynced cursors
    //    and can create `proj/fts` cleanly.
    live.backup_to(&backup_path, &[]).expect("backup");
    {
        let backup = HardwoodStore::open_existing(&backup_path).expect("open backup");
        let (bk_cur, _) = backup.read(|snap| read_cursor_snap(snap, "proj/fts")).expect("read backup cursor");
        assert!(bk_cur.is_none(), "backup must strip source cursor_env/* envelopes");
        let (created_in_bk, _) = backup
            .write(|tx| {
                advance_cursor_tx(
                    tx,
                    "proj/fts",
                    None,
                    &CursorAdvanceSpec {
                        position: CursorPositionTarget::ThisCommit,
                        pass: CursorPassTarget::None,
                        version: 1,
                    },
                )
            })
            .expect("create cursor in backup");
        assert_eq!(created_in_bk.version, 1);
        backup.close();
    }

    // 2. `clear()` physically ends active cursors so `read_cursor_snap` returns `None`, old pin is
    //    unpinned, and re-creating `proj/fts` with `expected = None` succeeds with monotonic `rev`!
    let _clear_rc = live.clear(&[], &[]).expect("clear");
    let (after_clear, _) = live.read(|snap| read_cursor_snap(snap, "proj/fts")).expect("read after clear");
    assert!(after_clear.is_none());
    let (pin_after_clear, _) = live.read(|snap| Ok::<_, HardwoodError>(snap.cursor(b"proj/fts")?)).expect("pin");
    assert_eq!(pin_after_clear, None, "clear must physically end native cursor to unpin old segments");

    let (recreated_after_clear, _) = live
        .write(|tx| {
            advance_cursor_tx(
                tx,
                "proj/fts",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 2,
                },
            )
        })
        .expect("recreate cursor after clear");
    assert!(recreated_after_clear.rev > cur1.rev);

    // 3. `replace_with_dir(&backup_path)` (where `backup_path` ALSO has an active `proj/fts` cursor!)
    //    must strip incoming `cursor_env/*` and end target's existing `proj/fts` so target
    //    starts clean and can re-create `proj/fts` with `expected = None`.
    let _replace_rc = live.replace_with_dir(&backup_path, &[]).expect("replace_with_dir");
    let (after_replace, _) = live.read(|snap| read_cursor_snap(snap, "proj/fts")).expect("read after replace");
    assert!(after_replace.is_none(), "replace_with_dir must not import foreign cursor envelopes");
    let (pin_after_replace, _) = live.read(|snap| Ok::<_, HardwoodError>(snap.cursor(b"proj/fts")?)).expect("pin");
    assert_eq!(pin_after_replace, None);

    let (recreated_after_replace, _) = live
        .write(|tx| {
            advance_cursor_tx(
                tx,
                "proj/fts",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::ThisCommit,
                    pass: CursorPassTarget::None,
                    version: 3,
                },
            )
        })
        .expect("recreate cursor after replace_with_dir");
    assert_eq!(recreated_after_replace.version, 3);

    // 4. `reset()` also preserves cursor re-creatability.
    live.reset(&[]).expect("reset");
    let (after_reset, _) = live.read(|snap| read_cursor_snap(snap, "proj/fts")).expect("read after reset");
    assert!(after_reset.is_none());
    live.write(|tx| {
        advance_cursor_tx(
            tx,
            "proj/fts",
            None,
            &CursorAdvanceSpec { position: CursorPositionTarget::ThisCommit, pass: CursorPassTarget::None, version: 4 },
        )
    })
    .expect("recreate cursor after reset");

    // 5. `clear_with_meta` rejects `cursor_env/*` in `preserve_meta_keys`.
    let forbidden = live.clear_with_meta(&[], &[b"cursor_env/proj/fts"], &[]);
    assert!(matches!(forbidden, Err(HardwoodError::InvalidArgument(_))));

    live.close();
}

#[test]
fn two_part_feed_pruning_exact_watermarks_and_maintains_flag() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open");

    const TYPE_NOTE: u16 = 1;

    // Write 4 commits with feed entries.
    let mut commits = Vec::new();
    for i in 1..=4 {
        let (_, c) = store
            .write(|tx| {
                let seq = tx_commit_seq(tx)?;
                write_feed_entries_tx(
                    tx,
                    seq,
                    &[FeedDeltaEntry { entity_id: format!("e{i}"), type_id: TYPE_NOTE, destroyed: false }],
                )?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write feed commit");
        commits.push(c.seq);
    }

    // Part 1: register two cursors at commits[1] and commits[3], and prune to min active cursor.
    let (pruned_high, _) = store
        .write(|tx| {
            advance_cursor_tx(
                tx,
                "slow",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::Concrete(ChangedPosition::at(commits[1])),
                    pass: CursorPassTarget::None,
                    version: 1,
                },
            )?;
            advance_cursor_tx(
                tx,
                "fast",
                None,
                &CursorAdvanceSpec {
                    position: CursorPositionTarget::Concrete(ChangedPosition::at(commits[3])),
                    pass: CursorPassTarget::None,
                    version: 1,
                },
            )?;
            prune_feed_to_active_cursors_tx(tx)
        })
        .expect("part 1 prune");
    assert_eq!(pruned_high, Some(commits[0]), "only commits strictly below commits[1] should be deleted");

    let (watermark, _) = store.read(read_feed_deleted_through_snap).expect("watermark");
    assert_eq!(watermark, commits[0]);

    // Exact `<` vs `<=` boundary check:
    let from_zero = store.changed_since(&[TYPE_NOTE], &ChangedPosition::at(Seq::NONE), 10).expect("from zero");
    assert!(!from_zero.complete);

    let mid_deleted = store
        .changed_since(
            &[TYPE_NOTE],
            &ChangedPosition { sequence: commits[0], key: Some(continuation(commits[0], "e1")) },
            10,
        )
        .expect("mid deleted");
    assert!(!mid_deleted.complete);

    let after_deleted = store.changed_since(&[TYPE_NOTE], &ChangedPosition::at(commits[0]), 10).expect("after deleted");
    assert!(after_deleted.complete);
    assert_eq!(after_deleted.ids, vec!["e2", "e3", "e4"]);

    // Part 2: reset both cursors (0 active cursors), open an observer handle on another thread to
    // verify `prune_unretained_feed_maint` commits with `Tx::maintains()` and never triggers
    // `changed_elsewhere()`.
    let (_, c_reset) = store
        .write(|tx| {
            reset_cursor_tx(tx, "slow")?;
            reset_cursor_tx(tx, "fast")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("reset both cursors");

    let dir_path = dir.path().to_path_buf();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel();
    let observer = std::thread::spawn(move || {
        let obs = HardwoodStore::open_existing(&dir_path).expect("observer open");
        assert!(!obs.changed_elsewhere().expect("initial false"));
        ready_tx.send(()).unwrap();
        go_rx.recv().unwrap();
        let saw_external = obs.changed_elsewhere().expect("after maint");
        let changes = obs.changes(c_reset.seq).expect("changes").expect("retained");
        obs.close();
        (saw_external, changes.iter().all(|(_, r)| r.maintains()), changes.len())
    });

    ready_rx.recv().unwrap();
    // 3 feed rows remain (e2, e3, e4); cap at 1 row -> prunes e2 & e3 in a `Tx::maintains()` commit.
    let maint_pruned = store.prune_unretained_feed_maint(Some(1)).expect("maint prune");
    assert_eq!(maint_pruned, Some(commits[2]));
    // Re-running with cap 1 is a true no-op (zero extra commits).
    assert_eq!(store.prune_unretained_feed_maint(Some(1)).expect("noop maint"), None);
    go_tx.send(()).unwrap();

    let (saw_external, all_maintains, change_count) = observer.join().expect("observer join");
    assert_eq!(change_count, 1, "maintenance prune should emit exactly 1 commit (no-op writes nothing)");
    assert!(all_maintains, "maintenance prune commit must set Ranges::maintains()");
    assert!(!saw_external, "maintenance prune must NEVER trigger changed_elsewhere()");

    // Cap = 0 prunes the last remaining feed row (`e4`).
    assert_eq!(store.prune_unretained_feed_maint(Some(0)).expect("cap 0 prune"), Some(commits[3]));

    // Verify replacement sets `feed_deleted_through` so pre-replacement positions return `complete: false`.
    let receipt = store.clear(&[], &[]).expect("clear");
    let pre_replace = store.changed_since(&[TYPE_NOTE], &ChangedPosition::at(commits[3]), 10).expect("pre-replace");
    assert!(!pre_replace.complete);
    let post_replace = store.changed_since(&[TYPE_NOTE], &ChangedPosition::at(receipt.seq), 10).expect("post-replace");
    assert!(post_replace.complete && post_replace.ids.is_empty());

    store.close();
}

#[test]
fn cross_thread_wake_on_found_elsewhere_filters_local_reopen_epochs_and_maintains_and_shuts_down_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir");

    // Seed an initial commit and close cleanly so the reopened handle starts in epoch >= 2
    // (causing hardwood to emit an internal `\0epochs` commit on the first reopened local write!).
    {
        let setup = HardwoodStore::open(dir.path()).expect("open setup");
        let (_, c) = setup
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"seed", b"1")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("seed write");
        setup.wait_durable_strict(c.seq).expect("sync");
        setup.close();
    }

    let store = HardwoodStore::open_existing(dir.path()).expect("reopen");

    let seen: Arc<Mutex<Vec<Seq>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_cb = Arc::clone(&hits);

    let sub_id = store
        .on_found_elsewhere(Arc::new(move |seq| {
            seen_cb.lock().unwrap().push(seq);
            hits_cb.fetch_add(1, Ordering::SeqCst);
        }))
        .expect("subscribe");

    // 1. Local writes on a reopened handle (including epoch-transition `\0epochs` commit) must
    //    NEVER trigger `onFoundElsewhere` or `changed_elsewhere`.
    for i in 0..5u32 {
        store
            .write(|tx| {
                tx.put(TREE_ENTITIES, format!("local-{i}").as_bytes(), b"v")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("local write");
    }
    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "local commits (incl. epoch transition) must never fire onFoundElsewhere"
    );
    assert!(!store.changed_elsewhere().expect("changed_elsewhere after local"));

    // 2. External thread writes a `Tx::maintains()` commit -> must be ignored too.
    let dir_path = dir.path().to_path_buf();
    std::thread::spawn(move || {
        let ext = HardwoodStore::open_existing(&dir_path).expect("ext open");
        ext.write(|tx| {
            tx.maintains()?;
            tx.put(TREE_ENTITIES, b"maint-key", b"m")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("ext maint write");
        ext.close();
    })
    .join()
    .expect("maint thread join");

    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(hits.load(Ordering::SeqCst), 0, "external maintenance commit must never fire onFoundElsewhere");
    assert!(!store.changed_elsewhere().expect("changed_elsewhere after external maint"));

    // 3. External thread performs a real data write -> must wake `onFoundElsewhere` with 0 watches!
    let dir_path = dir.path().to_path_buf();
    let ext_seq = std::thread::spawn(move || {
        let ext = HardwoodStore::open_existing(&dir_path).expect("ext open 2");
        let (_, c) = ext
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"ext-key", b"hello")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("ext data write");
        ext.close();
        c.seq
    })
    .join()
    .expect("ext thread join");

    let deadline = Instant::now() + Duration::from_secs(2);
    while hits.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(hits.load(Ordering::SeqCst) >= 1, "expected onFoundElsewhere to fire for external commit");
    assert!(seen.lock().unwrap().contains(&ext_seq), "listener should observe external commit seq");
    assert!(store.changed_elsewhere().expect("changed_elsewhere latches true"));
    assert!(!store.changed_elsewhere().expect("changed_elsewhere clears after read"));

    // 4. Unsubscribe stops further callbacks.
    assert!(store.off_found_elsewhere(sub_id));
    let before_unsub_hits = hits.load(Ordering::SeqCst);
    let dir_path = dir.path().to_path_buf();
    std::thread::spawn(move || {
        let ext = HardwoodStore::open_existing(&dir_path).expect("ext open 3");
        ext.write(|tx| {
            tx.put(TREE_ENTITIES, b"ext-key-2", b"world")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("ext data write 2");
        ext.close();
    })
    .join()
    .expect("ext thread 3 join");

    std::thread::sleep(Duration::from_millis(80));
    assert_eq!(hits.load(Ordering::SeqCst), before_unsub_hits, "unsubscribed listener must not fire");
    assert!(store.changed_elsewhere().expect("changed_elsewhere still tracks external commits"));

    // 5. `close()` shuts down the wake thread promptly without hanging.
    let close_start = Instant::now();
    store.close();
    assert!(
        close_start.elapsed() < Duration::from_millis(500),
        "close() must stop the wake thread promptly (took {:?})",
        close_start.elapsed()
    );
}
