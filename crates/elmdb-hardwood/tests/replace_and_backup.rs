//! Integration & stress tests for atomic `replace_with`, `clear`, `reset`, online `backup_to`,
//! `DATA_REPLACED` write fencing, and 100-tree `apack`-shaped restores (`#219`).

use elmdb_hardwood::{
    HardwoodError, HardwoodStore, META_FEED_DELETED_THROUGH, META_FORMAT_VERSION, META_REPLACEMENT_EPOCH,
    META_TREE_MANIFEST, PRIMARY_TREES, TREE_BLOBS, TREE_CATALOG, TREE_ENTITIES, TREE_FEED, TREE_META, decode_meta_u64,
    decode_tree_manifest, index_tree_name, register_dynamic_trees_tx, seq_from_be_bytes, unregister_dynamic_trees_tx,
};
use tempfile::tempdir;

#[test]
fn replace_with_dir_100_trees_apack_shape_in_one_atomic_commit_without_leases() {
    // Directly validates hardwood #219 beyond LEASES=64: 16 primary trees + 84 dynamic index trees
    // = 100 trees planted in a single atomic commit, including multi-MB values, while dropping
    // stale trees and clearing `TREE_FEED`.
    let src_dir = tempdir().expect("src tempdir");
    let dst_dir = tempdir().expect("dst tempdir");

    // Seed target with existing rows, a feed entry, and a stale dynamic index tree that must vanish.
    let stale_tree = index_tree_name(999, "stale").expect("stale name");
    let dst = HardwoodStore::open(dst_dir.path()).expect("open dst");
    dst.write(|tx| {
        tx.put(TREE_ENTITIES, b"old-entity", b"old-val")?;
        tx.put(TREE_FEED, b"\x00\x00\x00\x00\x00\x00\x00\x01", b"old-feed-delta")?;
        tx.put(&stale_tree, b"stale-key", b"stale-val")?;
        register_dynamic_trees_tx(tx, &[stale_tree.as_slice()])?;
        Ok::<_, HardwoodError>(())
    })
    .expect("seed dst");

    // Build 100-tree source database (15 non-feed primary trees + 85 dynamic index trees = 100 trees).
    let dynamic_names: Vec<Vec<u8>> = (0..85u32).map(|i| index_tree_name(i, "main").expect("index name")).collect();
    let big_blob: Vec<u8> = (0..(2 * 1024 * 1024)).map(|i| ((i * 29 + 11) & 0xff) as u8).collect();
    {
        let src = HardwoodStore::open(src_dir.path()).expect("open src");
        let ((), c) = src
            .write(|tx| {
                for (i, &primary) in PRIMARY_TREES.iter().enumerate() {
                    if primary == TREE_FEED {
                        // Source feed must NOT be carried over on replace.
                        tx.put(TREE_FEED, b"\x00\x00\x00\x00\x00\x00\x00\x09", b"src-feed-ignored")?;
                        continue;
                    }
                    if primary == TREE_META {
                        tx.put(TREE_META, b"app_name", b"apack-restore-100")?;
                        continue;
                    }
                    for r in 0..8u32 {
                        let k = format!("p{i:02}-row-{r:04}").into_bytes();
                        let v = format!("val-{i}-{r}").into_bytes();
                        tx.put(primary, &k, &v)?;
                    }
                }
                tx.put(TREE_BLOBS, b"large-blob-2m", &big_blob)?;
                for (idx, name) in dynamic_names.iter().enumerate() {
                    for r in 0..16u32 {
                        let k = format!("k-{idx:03}-{r:04}").into_bytes();
                        let v = format!("v-{idx:03}-{r:04}").into_bytes();
                        tx.put(name, &k, &v)?;
                    }
                }
                let refs: Vec<&[u8]> = dynamic_names.iter().map(Vec::as_slice).collect();
                register_dynamic_trees_tx(tx, &refs)?;
                Ok::<_, HardwoodError>(())
            })
            .expect("populate 100-tree src");
        src.wait_durable_strict(c.seq).expect("sync src");
    }

    // Perform atomic 100-tree replacement in ONE commit! Explicitly pass `TREE_FEED` in
    // `extra_trees` to confirm feed is still filtered out.
    let receipt = dst.replace_with_dir(src_dir.path(), &[TREE_FEED]).expect("100-tree replace_with_dir");
    assert_eq!(receipt.replacement_epoch, 1);
    assert_eq!(receipt.planted_trees, PRIMARY_TREES.len() - 1 + 85, "all non-feed primary trees + 85 index trees");
    assert_eq!(dst.known_replacement_epoch(), 1);
    assert!(dst.replaced_elsewhere().expect("replaced_elsewhere").is_none());
    dst.wait_durable_strict(receipt.seq).expect("sync dst");
    drop(dst);

    // Reopen and verify every tree, blob, metadata, and dropped stale tree.
    let reopened = HardwoodStore::open(dst_dir.path()).expect("reopen dst");
    assert!(reopened.open_report().restored.is_none());
    assert_eq!(reopened.known_replacement_epoch(), 1);
    reopened
        .read(|snap| {
            assert_eq!(snap.get(TREE_ENTITIES, b"old-entity")?, None, "old data must be dropped");
            assert_eq!(snap.count(&stale_tree)?, 0, "stale index tree must be dropped");
            assert_eq!(snap.count(TREE_FEED)?, 0, "feed must be empty after replace");
            assert_eq!(snap.get(TREE_META, b"app_name")?.as_deref(), Some(&b"apack-restore-100"[..]));
            let epoch_bytes = snap.get(TREE_META, META_REPLACEMENT_EPOCH)?.expect("epoch");
            assert_eq!(decode_meta_u64(&epoch_bytes, "replacement_epoch")?, 1);
            let fdt_bytes: [u8; 8] = snap
                .get(TREE_META, META_FEED_DELETED_THROUGH)?
                .expect("feed_deleted_through")
                .try_into()
                .expect("8 bytes");
            assert_eq!(seq_from_be_bytes(fdt_bytes), receipt.seq);
            assert_eq!(snap.get(TREE_BLOBS, b"large-blob-2m")?.as_deref(), Some(big_blob.as_slice()));
            for (idx, name) in dynamic_names.iter().enumerate() {
                assert_eq!(snap.count(name)?, 16, "dynamic tree {idx} count");
                let sample_k = format!("k-{idx:03}-0007").into_bytes();
                let sample_v = format!("v-{idx:03}-0007").into_bytes();
                assert_eq!(snap.get(name, &sample_k)?.as_deref(), Some(sample_v.as_slice()));
            }
            Ok::<_, HardwoodError>(())
        })
        .expect("verify 100-tree restore");
}

#[test]
fn replacement_epoch_fences_other_handle_until_adopted_and_rejects_stale_epoch() {
    let dir = tempdir().expect("dir");
    let cand1 = tempdir().expect("cand1");
    let cand2 = tempdir().expect("cand2");

    // Prepare candidate 1 and candidate 2.
    {
        let c1 = HardwoodStore::open(cand1.path()).expect("c1");
        c1.write(|tx| {
            tx.put(TREE_ENTITIES, b"row", b"from-cand-1")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed c1");
    }
    {
        let c2 = HardwoodStore::open(cand2.path()).expect("c2");
        c2.write(|tx| {
            tx.put(TREE_ENTITIES, b"row", b"from-cand-2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed c2");
    }

    let handle_a = HardwoodStore::open(dir.path()).expect("handle_a");
    handle_a
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"row", b"original")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed original");

    // Open handle B on another thread before replacement (simulating a second process/worker).
    let (tx_ready, rx_ready) = std::sync::mpsc::channel::<()>();
    let (tx_go1, rx_go1) = std::sync::mpsc::channel::<()>();
    let (tx_checked1, rx_checked1) = std::sync::mpsc::channel::<u64>();
    let (tx_go2, rx_go2) = std::sync::mpsc::channel::<()>();

    let dir_b = dir.path().to_path_buf();
    let cand1_for_b = cand1.path().to_path_buf();
    let thread_b = std::thread::spawn(move || {
        let handle_b = HardwoodStore::open(&dir_b).expect("handle_b");
        assert_eq!(handle_b.known_replacement_epoch(), 0);
        tx_ready.send(()).unwrap();

        // Wait for replacement #1.
        rx_go1.recv().unwrap();
        let observed_epoch = handle_b.replaced_elsewhere().expect("check 1").expect("epoch 1");
        assert_eq!(observed_epoch, 1);

        // Any write OR clear/reset/replace on handle_b must fail closed with DataReplaced!
        let err = handle_b
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"fenced", b"nope")?;
                Ok::<_, HardwoodError>(())
            })
            .expect_err("must be fenced");
        assert!(matches!(err, HardwoodError::DataReplaced { known_epoch: 0, current_epoch: 1 }), "got: {err:?}");
        assert!(matches!(
            handle_b.clear(&[TREE_CATALOG], &[]),
            Err(HardwoodError::DataReplaced { known_epoch: 0, current_epoch: 1 })
        ));
        assert!(matches!(handle_b.reset(&[]), Err(HardwoodError::DataReplaced { known_epoch: 0, current_epoch: 1 })));
        assert!(matches!(
            handle_b.replace_with_trees(vec![], &[]),
            Err(HardwoodError::DataReplaced { known_epoch: 0, current_epoch: 1 })
        ));
        assert!(matches!(
            handle_b.replace_with_dir(&cand1_for_b, &[]),
            Err(HardwoodError::DataReplaced { known_epoch: 0, current_epoch: 1 })
        ));
        tx_checked1.send(observed_epoch).unwrap();

        // Wait for replacement #2 before attempting adoption of stale epoch 1.
        rx_go2.recv().unwrap();
        assert!(
            !handle_b.adopt_replacement(1).expect("adopt stale 1"),
            "adopt_replacement(1) must return false once epoch 2 landed"
        );
        // Still fenced after failed stale adoption!
        let err2 = handle_b
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"still-fenced", b"nope")?;
                Ok::<_, HardwoodError>(())
            })
            .expect_err("must stay fenced");
        assert!(matches!(err2, HardwoodError::DataReplaced { known_epoch: 0, current_epoch: 2 }), "got: {err2:?}");

        // Adopt current epoch 2 -> succeeds and lifts write fence!
        assert_eq!(handle_b.replaced_elsewhere().expect("check 2"), Some(2));
        assert!(handle_b.adopt_replacement(2).expect("adopt 2"));
        assert!(handle_b.replaced_elsewhere().expect("check 3").is_none());

        let (val, _) =
            handle_b.read(|snap| Ok::<_, HardwoodError>(snap.get(TREE_ENTITIES, b"row")?)).expect("read after adopt");
        assert_eq!(val.as_deref(), Some(&b"from-cand-2"[..]));

        handle_b
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"post-adopt", b"ok")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write after adopt");
    });

    rx_ready.recv().unwrap();
    let r1 = handle_a.replace_with_dir(cand1.path(), &[]).expect("replace 1");
    assert_eq!(r1.replacement_epoch, 1);
    tx_go1.send(()).unwrap();

    let seen_by_b = rx_checked1.recv().unwrap();
    assert_eq!(seen_by_b, 1);

    let r2 = handle_a.replace_with_dir(cand2.path(), &[]).expect("replace 2");
    assert_eq!(r2.replacement_epoch, 2);
    tx_go2.send(()).unwrap();

    thread_b.join().expect("thread_b");

    handle_a
        .read(|snap| {
            assert_eq!(snap.get(TREE_ENTITIES, b"fenced")?, None);
            assert_eq!(snap.get(TREE_ENTITIES, b"still-fenced")?, None);
            assert_eq!(snap.get(TREE_ENTITIES, b"post-adopt")?.as_deref(), Some(&b"ok"[..]));
            Ok::<_, HardwoodError>(())
        })
        .expect("verify final state");
}

#[test]
fn clear_preserves_catalog_while_reset_empties_everything_and_backup_roundtrips() {
    let dir = tempdir().expect("dir");
    let backup_dir = tempdir().expect("backup");
    let idx_tree = index_tree_name(3, "value").expect("idx name");
    let extra_tree = index_tree_name(9, "extra").expect("extra name");
    let empty_tree = index_tree_name(10, "empty").expect("empty name");

    let store = HardwoodStore::open(dir.path()).expect("open");
    store
        .write(|tx| {
            tx.put(TREE_META, META_FORMAT_VERSION, b"v3")?;
            tx.put(TREE_META, b"schema_json", b"{\"v\":1}")?;
            tx.put(TREE_CATALOG, b"schema", b"v3-schema-bytes")?;
            tx.put(TREE_ENTITIES, b"n1", b"hello")?;
            tx.put(TREE_FEED, b"\x00\x00\x00\x00\x00\x00\x00\x01", b"delta")?;
            tx.put(&idx_tree, b"idx-k", b"idx-v")?;
            tx.put(&extra_tree, b"ex-k", b"ex-v")?;
            // Materialize an empty created tree (`made().is_some()`, `count() == 0`).
            let empty_loaded = tx.load().seal()?;
            tx.plant(&empty_tree, &empty_loaded)?;
            register_dynamic_trees_tx(tx, &[idx_tree.as_slice(), empty_tree.as_slice()])?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed");

    // 1. Online backup via read_kept streams every tree into an empty target, omits TREE_FEED,
    //    rewrites clean backup timeline, and includes `extra_trees` in backup's META_TREE_MANIFEST.
    let b = store.backup_to(backup_dir.path(), &[extra_tree.as_slice()]).expect("backup_to");
    assert_eq!(b.row_count, 6);
    assert_eq!(b.tree_count, 6); // catalog, entities, idx_tree, extra_tree, empty_tree, meta

    // Verify the backup can be opened directly with clean timeline & preserved empty/extra trees.
    {
        let opened_bak = HardwoodStore::open_existing(backup_dir.path()).expect("open backup");
        assert_eq!(opened_bak.known_replacement_epoch(), 0);
        let bak_head = opened_bak.committed().expect("committed");
        opened_bak
            .read(|snap| {
                assert_eq!(snap.count(TREE_FEED)?, 0, "backup must omit source TREE_FEED");
                let fdt: [u8; 8] =
                    snap.get(TREE_META, META_FEED_DELETED_THROUGH)?.expect("backup fdt").try_into().expect("8 bytes");
                assert_eq!(seq_from_be_bytes(fdt), bak_head, "backup fdt must match backup timeline");
                assert!(snap.made(&empty_tree)?.is_some(), "empty created tree must survive backup");
                let manifest = decode_tree_manifest(&snap.get(TREE_META, META_TREE_MANIFEST)?.expect("manifest"))?;
                assert!(manifest.contains(&extra_tree), "extra_trees must be recorded in backup manifest");
                Ok::<_, HardwoodError>(())
            })
            .expect("verify backup");
    }

    // 2. clear_with_meta preserves catalog + META_FORMAT_VERSION + requested meta keys, bumps epoch.
    let c_receipt = store.clear_with_meta(&[TREE_CATALOG], &[b"schema_json"], &[]).expect("clear_with_meta");
    assert_eq!(c_receipt.replacement_epoch, 1);
    store
        .read(|snap| {
            assert_eq!(snap.get(TREE_CATALOG, b"schema")?.as_deref(), Some(&b"v3-schema-bytes"[..]));
            assert_eq!(snap.get(TREE_META, META_FORMAT_VERSION)?.as_deref(), Some(&b"v3"[..]));
            assert_eq!(snap.get(TREE_META, b"schema_json")?.as_deref(), Some(&b"{\"v\":1}"[..]));
            assert_eq!(snap.count(TREE_ENTITIES)?, 0);
            assert_eq!(snap.count(TREE_FEED)?, 0);
            assert_eq!(snap.count(&idx_tree)?, 0);
            Ok::<_, HardwoodError>(())
        })
        .expect("verify clear");

    // 3. reset() drops catalog and user meta keys while keeping META_FORMAT_VERSION, bumps epoch to 2.
    let r_receipt = store.reset(&[extra_tree.as_slice()]).expect("reset");
    assert_eq!(r_receipt.replacement_epoch, 2);
    store
        .read(|snap| {
            assert_eq!(snap.count(TREE_CATALOG)?, 0);
            assert_eq!(snap.count(TREE_ENTITIES)?, 0);
            assert_eq!(snap.get(TREE_META, META_FORMAT_VERSION)?.as_deref(), Some(&b"v3"[..]));
            assert_eq!(snap.get(TREE_META, b"schema_json")?, None);
            Ok::<_, HardwoodError>(())
        })
        .expect("verify reset");

    // 4. Restore from online backup WITHOUT passing extra_trees recovers catalog, entities, idx_tree,
    //    extra_tree (via backup's rebuilt manifest!), and empty_tree at epoch 3.
    let restore_receipt = store.replace_with_dir(backup_dir.path(), &[]).expect("restore backup");
    assert_eq!(restore_receipt.replacement_epoch, 3);
    store
        .read(|snap| {
            assert_eq!(snap.get(TREE_CATALOG, b"schema")?.as_deref(), Some(&b"v3-schema-bytes"[..]));
            assert_eq!(snap.get(TREE_ENTITIES, b"n1")?.as_deref(), Some(&b"hello"[..]));
            assert_eq!(snap.get(&idx_tree, b"idx-k")?.as_deref(), Some(&b"idx-v"[..]));
            assert_eq!(snap.get(&extra_tree, b"ex-k")?.as_deref(), Some(&b"ex-v"[..]));
            assert!(snap.made(&empty_tree)?.is_some(), "empty created tree must survive restore");
            assert_eq!(snap.count(TREE_FEED)?, 0, "feed is never restored on replace");
            Ok::<_, HardwoodError>(())
        })
        .expect("verify restore from backup");
}

#[test]
fn replace_and_backup_errors_leave_original_database_untouched() {
    let dir = tempdir().expect("dir");
    let store = HardwoodStore::open(dir.path()).expect("open");
    store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"keep", b"intact")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed");

    // Self-replace and self-backup are refused.
    assert!(matches!(store.replace_with_dir(dir.path(), &[]), Err(HardwoodError::InvalidArgument(_))));
    assert!(matches!(store.backup_to(dir.path(), &[]), Err(HardwoodError::InvalidArgument(_))));

    // C1 regression: replace_with_dir on nonexistent, empty, or legacy v2 dir MUST fail without
    // creating any files at the typo path or wiping the live target database!
    let parent = tempdir().expect("parent");
    let typo_dir = parent.path().join("nonexistent-backup-path");
    assert!(matches!(store.replace_with_dir(&typo_dir, &[]), Err(HardwoodError::NotADatabase(_))));
    assert!(!typo_dir.exists(), "replace_with_dir must never create a nonexistent source_dir");

    let empty_dir = parent.path().join("empty-dir");
    std::fs::create_dir(&empty_dir).expect("mkdir empty");
    assert!(matches!(store.replace_with_dir(&empty_dir, &[]), Err(HardwoodError::NotADatabase(_))));
    assert!(std::fs::read_dir(&empty_dir).expect("read_dir").next().is_none());

    let lmdb_dir = parent.path().join("legacy-lmdb");
    std::fs::create_dir(&lmdb_dir).expect("mkdir lmdb");
    std::fs::write(lmdb_dir.join("data.mdb"), b"lmdb-v2").expect("write data.mdb");
    assert!(matches!(store.replace_with_dir(&lmdb_dir, &[]), Err(HardwoodError::WrongFormat(_))));

    // C2 regression: backup_to into an existing non-empty directory MUST fail without merging!
    let existing_bak = parent.path().join("existing-backup");
    std::fs::create_dir(&existing_bak).expect("mkdir existing");
    std::fs::write(existing_bak.join("stale.txt"), b"do-not-merge").expect("write stale");
    assert!(matches!(store.backup_to(&existing_bak, &[]), Err(HardwoodError::InvalidArgument(_))));
    assert_eq!(std::fs::read(existing_bak.join("stale.txt")).expect("read"), b"do-not-merge");

    // Duplicate keys, duplicate tree names, and invalid clear_with_meta keys are refused.
    assert!(matches!(
        store.replace_with_trees(
            vec![(TREE_ENTITIES.to_vec(), vec![(b"a".to_vec(), b"1".to_vec()), (b"a".to_vec(), b"2".to_vec())])],
            &[]
        ),
        Err(HardwoodError::InvalidArgument(_))
    ));
    assert!(matches!(
        store.replace_with_trees(
            vec![
                (TREE_ENTITIES.to_vec(), vec![(b"a".to_vec(), b"1".to_vec())]),
                (TREE_ENTITIES.to_vec(), vec![(b"b".to_vec(), b"2".to_vec())]),
            ],
            &[]
        ),
        Err(HardwoodError::InvalidArgument(_))
    ));
    assert!(matches!(
        store.clear_with_meta(&[], &[META_REPLACEMENT_EPOCH], &[]),
        Err(HardwoodError::InvalidArgument(_))
    ));

    // Reserved 0x00 tree name is refused without mutating epoch or rows.
    assert!(matches!(
        store.replace_with_trees(vec![(b"\0bad".to_vec(), vec![(b"k".to_vec(), b"v".to_vec())])], &[]),
        Err(HardwoodError::ReservedTreeName)
    ));

    // Unsorted keys are refused before taking writer lock.
    assert!(matches!(
        store.replace_with_trees(
            vec![(TREE_ENTITIES.to_vec(), vec![(b"b".to_vec(), b"1".to_vec()), (b"a".to_vec(), b"2".to_vec())])],
            &[]
        ),
        Err(HardwoodError::InvalidArgument(_))
    ));

    // unregister_dynamic_trees_tx deletes META_TREE_MANIFEST cleanly when last dynamic tree is removed.
    let dyn_name = index_tree_name(77, "temp").expect("name");
    store
        .write(|tx| {
            register_dynamic_trees_tx(tx, &[dyn_name.as_slice()])?;
            assert!(tx.get(TREE_META, META_TREE_MANIFEST)?.is_some());
            unregister_dynamic_trees_tx(tx, &[dyn_name.as_slice()])?;
            assert_eq!(tx.get(TREE_META, META_TREE_MANIFEST)?, None);
            Ok::<_, HardwoodError>(())
        })
        .expect("manifest unregister deletes empty key");

    assert_eq!(store.known_replacement_epoch(), 0);
    let (got, _) = store.read(|snap| Ok::<_, HardwoodError>(snap.get(TREE_ENTITIES, b"keep")?)).expect("read intact");
    assert_eq!(got.as_deref(), Some(&b"intact"[..]));

    // Re-entrant backup_to inside store.write must fail BEFORE creating target_dir.
    let reentrant_bak = parent.path().join("reentrant-backup");
    store
        .write(|_tx| {
            assert!(matches!(store.backup_to(&reentrant_bak, &[]), Err(HardwoodError::InvalidArgument(_))));
            Ok::<_, HardwoodError>(())
        })
        .expect("outer write succeeds");
    assert!(!reentrant_bak.exists(), "re-entrant backup_to must not create target_dir");

    // Replacing from a valid 0-commit freshly initialized HardwoodStore empties target cleanly.
    let zero_commit_src = parent.path().join("zero-commit-src");
    {
        let fresh = HardwoodStore::create_empty(&zero_commit_src).expect("create_empty 0-commit");
        drop(fresh);
    }
    let empty_receipt = store.replace_with_dir(&zero_commit_src, &[]).expect("replace from 0-commit store");
    assert_eq!(empty_receipt.replacement_epoch, 1);
    assert_eq!(empty_receipt.planted_trees, 1, "only TREE_META planted from 0-commit store");
    let (after_empty, _) =
        store.read(|snap| Ok::<_, HardwoodError>(snap.get(TREE_ENTITIES, b"keep")?)).expect("read after 0-commit");
    assert_eq!(after_empty, None);
}

#[test]
fn the_owner_thread_keeps_its_reader_of_a_restored_backup_open_between_reads() {
    use elmdb_hardwood::HardwoodKvStore;
    use elmdb_hardwood::backup::BACKUP_MARKER;
    use elmdb_storage::{DbFlags, KvRead, KvStore};

    // A handle that is open holds the lock of its `own-*` file. One that was closed leaves the file behind.
    let open_handles = |dir: &std::path::Path| {
        std::fs::read_dir(dir)
            .expect("read dir")
            .map(|entry| entry.expect("entry"))
            .filter(|entry| entry.file_name().to_string_lossy().starts_with("own-"))
            .filter(|entry| std::fs::File::open(entry.path()).expect("own file").try_lock().is_err())
            .count()
    };
    let temp = tempdir().expect("tempdir");
    let copy = temp.path().join("copy");
    let source = HardwoodKvStore::open(temp.path().join("source"), false).expect("open source");
    source.backup_to(&copy).expect("backup");
    std::fs::write(copy.join(BACKUP_MARKER), b"elmdb-v2-backup\n").expect("mark");

    let restored = HardwoodKvStore::open(&copy, false).expect("open the copy for writing");
    assert_eq!(open_handles(&copy), 1, "the actor's");
    for _ in 0..2 {
        restored.with_read(|snap| snap.open_subdb_existing("meta", DbFlags::DEFAULT).map(|_| ())).expect("read");
        assert_eq!(open_handles(&copy), 2, "the actor's and the owner thread's");
    }
    assert!(!copy.join(BACKUP_MARKER).exists());
    restored.close();
    source.close();
}
