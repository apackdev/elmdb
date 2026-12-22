//! Integration tests for `HardwoodStore` core: open/recovery (`#217`, `#218`), unreadable/format
//! guards, durability, cross-handle wake, large in-write values (`#220`), `Seq` encoding, and
//! tracked reads / `changes`.

use std::io::{Seek, SeekFrom, Write};
use std::ops::Bound;
use std::path::{Path, PathBuf};

use elmdb_hardwood::{
    Durability, HARDWOOD_DATA_MAGIC, HARDWOOD_HEADER_BYTES, HardwoodError, HardwoodStore, MAX_TREE_NAME_BYTES, Seq,
    TREE_BLOBS, TREE_ENTITIES, TREE_META, decode_meta_u64, encode_meta_u64, index_tree_name, seq_from_be_bytes,
    seq_to_be_bytes, seq_to_u64, u64_to_seq, validate_tree_name,
};
use elmdb_storage::StorageError;
use tempfile::tempdir;

fn newest_journal_segment(dir: &Path) -> PathBuf {
    let mut segments: Vec<PathBuf> = std::fs::read_dir(dir)
        .expect("read_dir")
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("journal-")))
        .collect();
    segments.sort();
    segments.pop().expect("at least one hardwood journal-* segment")
}

#[test]
fn open_report_torn_tail_recovery_then_shorter_write_and_clean_reopen() {
    let dir = tempdir().expect("tempdir");

    // 1. Fresh open reports no restore.
    let store = HardwoodStore::open(dir.path()).expect("open fresh");
    assert!(store.open_report().restored.is_none());

    let ((), commit1) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"Note-durable", b"durable-payload")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("commit durable row");
    store.wait_durable_strict(commit1.seq).expect("wait durable");
    drop(store);

    // 2. Clean close + reopen reports no restore.
    let store = HardwoodStore::open(dir.path()).expect("clean reopen");
    assert!(store.open_report().restored.is_none());
    drop(store);

    // 3. Inject non-zero torn bytes past the committed tail in the newest journal segment.
    let seg = newest_journal_segment(dir.path());
    const BLOCK: u64 = 4096;
    let torn_offset = 4 * BLOCK;
    let torn_len = (2 * BLOCK) as usize;
    {
        let mut f = std::fs::OpenOptions::new().write(true).open(&seg).expect("open segment");
        f.seek(SeekFrom::Start(torn_offset)).expect("seek");
        f.write_all(&vec![0xAA; torn_len]).expect("write torn tail");
        f.sync_all().expect("sync torn segment");
    }

    // 4. Reopen must recover cleanly to `commit1` and populate `open_report.restored`.
    let recovered = HardwoodStore::open(dir.path()).expect("recover torn tail");
    let info = recovered.open_report().restored.expect("torn tail must populate open_report.restored");
    assert_eq!(info.seq, commit1.seq);
    assert_eq!(info.sequence, Some(seq_to_u64(commit1.seq)));

    let (val, _) = recovered
        .read(|snap| Ok::<_, HardwoodError>(snap.get(TREE_ENTITIES, b"Note-durable")?))
        .expect("read durable row");
    assert_eq!(val.as_deref(), Some(&b"durable-payload"[..]));

    // 5. Write a MUCH SHORTER record than the 8 KiB torn tail, close cleanly, and reopen:
    //    `#217` + `#218` guarantee `restored` is None (dead tail remnants never re-trigger restore).
    let ((), commit2) = recovered
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"Note-after", b"ok")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write shorter commit after recovery");
    recovered.wait_durable_strict(commit2.seq).expect("wait durable 2");
    drop(recovered);

    let clean = HardwoodStore::open(dir.path()).expect("reopen after shorter write");
    assert!(
        clean.open_report().restored.is_none(),
        "clean close after shorter post-recovery write must report restored == None"
    );
    let ((v1, v2), _) = clean
        .read(|snap| {
            Ok::<_, HardwoodError>((snap.get(TREE_ENTITIES, b"Note-durable")?, snap.get(TREE_ENTITIES, b"Note-after")?))
        })
        .expect("read after clean reopen");
    assert_eq!(v1.as_deref(), Some(&b"durable-payload"[..]));
    assert_eq!(v2.as_deref(), Some(&b"ok"[..]));
}

#[test]
fn refuses_legacy_v2_lmdb_directory_with_wrong_format_without_creating_hardwood_data() {
    let dir = tempdir().expect("tempdir");
    let lmdb_file = dir.path().join("data.mdb");
    std::fs::write(&lmdb_file, b"simulated-lmdb-v2-bytes").expect("write data.mdb");

    let err = HardwoodStore::open(dir.path()).expect_err("must refuse v2 data.mdb");
    assert!(matches!(err, HardwoodError::WrongFormat(_)), "got: {err:?}");
    assert!(!dir.path().join("data").exists(), "refusing v2 data.mdb must not create a hardwood data file beside it");
    assert_eq!(
        std::fs::read(&lmdb_file).expect("read data.mdb"),
        b"simulated-lmdb-v2-bytes",
        "must not mutate existing data.mdb"
    );
}

#[test]
fn refuses_non_hardwood_data_file_with_not_a_database_without_clobbering() {
    let dir = tempdir().expect("tempdir");
    let data_file = dir.path().join("data");
    std::fs::write(&data_file, b"SQLite format 3\0not hardwood").expect("write foreign data");

    let err = HardwoodStore::open(dir.path()).expect_err("must refuse foreign data file");
    assert!(matches!(err, HardwoodError::NotADatabase(_)), "got: {err:?}");
    assert_eq!(
        std::fs::read(&data_file).expect("read foreign data"),
        b"SQLite format 3\0not hardwood",
        "must not overwrite foreign data file"
    );
}

#[test]
fn large_values_over_1mib_inside_write_put_and_append_roundtrip_durably() {
    // Exercises hardwood #220: arbitrary-length Tx::put and Tx::append inside a write, leasing nothing.
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open");

    let payload_2m: Vec<u8> = (0..(2 * 1024 * 1024)).map(|i| ((i * 31) & 0xff) as u8).collect();
    let payload_5m: Vec<u8> = (0..(5 * 1024 * 1024)).map(|i| ((i * 17 + 7) & 0xff) as u8).collect();
    let append_chunk: Vec<u8> = (0..(1536 * 1024)).map(|i| ((i * 13 + 3) & 0xff) as u8).collect();

    let ((), commit) = store
        .write(|tx| {
            tx.put(TREE_BLOBS, b"blob-2m", &payload_2m)?;
            tx.put(TREE_BLOBS, b"blob-5m", &payload_5m)?;
            tx.put(TREE_BLOBS, b"blob-append", b"prefix:")?;
            tx.append(TREE_BLOBS, b"blob-append", &append_chunk)?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write large values inside one tx");

    assert_eq!(store.wait_durable(commit.seq).expect("wait_durable"), Durability::Durable);
    drop(store);

    let reopened = HardwoodStore::open(dir.path()).expect("reopen");
    assert!(reopened.open_report().restored.is_none());
    let ((g2, g5, gapp), _) = reopened
        .read(|snap| {
            Ok::<_, HardwoodError>((
                snap.get(TREE_BLOBS, b"blob-2m")?,
                snap.get(TREE_BLOBS, b"blob-5m")?,
                snap.get(TREE_BLOBS, b"blob-append")?,
            ))
        })
        .expect("read large values");

    assert_eq!(g2.as_deref(), Some(payload_2m.as_slice()));
    assert_eq!(g5.as_deref(), Some(payload_5m.as_slice()));
    let mut expected_app = b"prefix:".to_vec();
    expected_app.extend_from_slice(&append_chunk);
    assert_eq!(gapp.as_deref(), Some(expected_app.as_slice()));
}

#[test]
fn cross_thread_wait_for_commit_wakes_on_external_commit() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open primary");
    let ((), seed) = store
        .write(|tx| {
            tx.put(TREE_META, b"seed", b"1")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed");
    assert_eq!(store.committed().expect("committed"), seed.seq);

    // Timeout with no new commit returns `Ok(None)`.
    let timed_out =
        store.wait_for_commit(seed.seq, std::time::Duration::from_millis(5)).expect("wait_for_commit timeout");
    assert_eq!(timed_out, None, "wait_for_commit must return None when timeout elapses without commit");

    let path = dir.path().to_path_buf();
    let writer = std::thread::spawn(move || {
        // Second thread opens its own hardwood handle on the same directory.
        let other = HardwoodStore::open(&path).expect("open on writer thread");
        assert!(
            other.open_report().restored.is_none(),
            "joining an already-open database must report restored == None"
        );
        std::thread::sleep(std::time::Duration::from_millis(30));
        let ((), c2) = other
            .write(|tx| {
                tx.put(TREE_META, b"from_other", b"2")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write from second thread");
        c2.seq
    });

    let woken = store
        .wait_for_commit(seed.seq, std::time::Duration::from_secs(5))
        .expect("wait_for_commit")
        .expect("expected wake before 5s deadline");
    let written = writer.join().expect("join writer");
    assert!(woken >= written, "woken={woken:?} written={written:?}");
    let (got, _) =
        store.read(|snap| Ok::<_, HardwoodError>(snap.get(TREE_META, b"from_other")?)).expect("read external commit");
    assert_eq!(got.as_deref(), Some(&b"2"[..]));
}

#[test]
fn open_read_only_writes_zero_files_reads_committed_data_and_refuses_writes() {
    let dir = tempdir().expect("tempdir");
    {
        let store = HardwoodStore::open(dir.path()).expect("open rw");
        let ((), c) = store
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"k1", b"v1")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write k1");
        store.wait_durable_strict(c.seq).expect("sync k1");
        store.close();
    }

    let entries_before: std::collections::BTreeSet<String> = std::fs::read_dir(dir.path())
        .expect("read_dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert!(entries_before.contains("data"), "hardwood data file must exist: {entries_before:?}");

    let ro = HardwoodStore::open_read_only(dir.path()).expect("open_read_only");
    let entries_during: std::collections::BTreeSet<String> = std::fs::read_dir(dir.path())
        .expect("read_dir")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries_during, entries_before, "open_read_only must not create any files or new own-* entries");

    let (val, seq) =
        ro.read(|snap| Ok::<_, HardwoodError>(snap.get(TREE_ENTITIES, b"k1")?)).expect("read k1 on read_only");
    assert_eq!(val.as_deref(), Some(&b"v1"[..]));
    assert!(seq > Seq::NONE);
    assert_eq!(ro.committed().expect("committed"), seq);
    assert_eq!(ro.durable(Seq::NONE).expect("durable none"), Durability::Durable);
    assert_eq!(ro.durable(seq).expect("durable seq"), Durability::NotYet);

    let write_err = ro
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"k2", b"v2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect_err("write must fail on read_only");
    assert!(matches!(write_err, HardwoodError::ReadOnly), "expected ReadOnly, got {write_err:?}");
    ro.close();
}

#[test]
fn tracked_reads_and_changes_detect_exact_mutations_and_mark_maintains() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open");

    let ((), c0) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"a", b"1")?;
            tx.put(TREE_ENTITIES, b"z", b"9")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("seed");

    // Track a point read of key "a" and absent key "m".
    let ((va, vm), read_seq, ranges) = store
        .read_tracked(|snap| Ok::<_, HardwoodError>((snap.get(TREE_ENTITIES, b"a")?, snap.get(TREE_ENTITIES, b"m")?)))
        .expect("read_tracked");
    assert_eq!(read_seq, c0.seq);
    assert_eq!(va.as_deref(), Some(&b"1"[..]));
    assert_eq!(vm, None);

    // Commit touching unrelated key "z": ranges must NOT intersect.
    let ((), c1) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"z", b"10")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("unrelated write");
    let changes_1 = store.changes(read_seq).expect("changes 1").expect("in journal");
    assert_eq!(changes_1.len(), 1);
    assert_eq!(changes_1[0].0, c1.seq);
    assert!(!changes_1[0].1.meets(&ranges), "unrelated key 'z' must not invalidate ('a', 'm')");
    assert!(!changes_1[0].1.maintains());

    // Maintenance commit touching "a": marked `maintains()`.
    let ((), c2) = store
        .write(|tx| {
            tx.maintains()?;
            tx.put(TREE_ENTITIES, b"a", b"1-repacked")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("maintains write");
    let changes_2 = store.changes(c1.seq).expect("changes 2").expect("in journal");
    assert_eq!(changes_2.len(), 1);
    assert_eq!(changes_2[0].0, c2.seq);
    assert!(changes_2[0].1.maintains());

    // Commit inserting previously absent key "m": MUST intersect tracked read!
    let ((), c3) = store
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"m", b"inserted")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("insert absent key");
    let changes_3 = store.changes(c2.seq).expect("changes 3").expect("in journal");
    assert_eq!(changes_3.len(), 1);
    assert_eq!(changes_3[0].0, c3.seq);
    assert!(changes_3[0].1.meets(&ranges), "inserting previously-absent 'm' must invalidate");

    // Verify Snap::changed_since stamp check agrees.
    let (changed, _) = store
        .read(|snap| {
            let r = (Bound::Included(b"m".to_vec()), Bound::Included(b"m".to_vec()));
            Ok::<_, HardwoodError>(snap.changed_since(TREE_ENTITIES, &r, read_seq)?)
        })
        .expect("changed_since");
    assert!(changed);
}

#[test]
fn seq_encoding_and_tree_naming_invariants() {
    let seqs = [
        Seq::new(0, 0),
        Seq::new(0, 1),
        Seq::new(0, u32::MAX),
        Seq::new(1, 0),
        Seq::new(1, 1),
        Seq::new(2, 42),
        Seq::new(u32::MAX, u32::MAX),
    ];
    for pair in seqs.windows(2) {
        let a = pair[0];
        let b = pair[1];
        assert!(a < b);
        assert!(seq_to_u64(a) < seq_to_u64(b));
        assert!(seq_to_be_bytes(a) < seq_to_be_bytes(b));
        assert_eq!(seq_from_be_bytes(seq_to_be_bytes(a)), a);
        assert_eq!(u64_to_seq(seq_to_u64(a)), a);
    }
    assert_eq!(seq_from_be_bytes(seq_to_be_bytes(*seqs.last().unwrap())), *seqs.last().unwrap());

    assert_eq!(index_tree_name(7, "main").unwrap(), b"idx/7/main");
    assert!(index_tree_name(7, "").is_err());
    assert!(index_tree_name(7, "a/b").is_err());
    assert!(index_tree_name(7, "a\0b").is_err());

    assert!(validate_tree_name(b"entities").is_ok());
    assert!(matches!(validate_tree_name(b"\0cursors"), Err(HardwoodError::ReservedTreeName)));
    assert!(matches!(validate_tree_name(b""), Err(HardwoodError::InvalidArgument(_))));
    assert!(matches!(validate_tree_name(&vec![b'a'; MAX_TREE_NAME_BYTES + 1]), Err(HardwoodError::InvalidArgument(_))));

    assert_eq!(decode_meta_u64(&encode_meta_u64(0x0102_0304_0506_0708), "test").unwrap(), 0x0102_0304_0506_0708);
    assert!(matches!(decode_meta_u64(&[1, 2, 3], "short"), Err(HardwoodError::Corrupted(_))));
}

fn crc32c_test(bytes: &[u8]) -> u32 {
    const POLY: u32 = 0x82F6_3B78;
    let mut crc = !0u32;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (POLY & mask);
        }
    }
    !crc
}

fn make_raw_header(version: u32, page_size: u32) -> [u8; HARDWOOD_HEADER_BYTES] {
    let mut buf = [0u8; HARDWOOD_HEADER_BYTES];
    buf[..8].copy_from_slice(HARDWOOD_DATA_MAGIC);
    buf[8..12].copy_from_slice(&version.to_le_bytes());
    buf[12..16].copy_from_slice(&page_size.to_le_bytes());
    buf[16..32].copy_from_slice(&[0x5A; 16]);
    let crc = crc32c_test(&buf[..32]);
    buf[32..36].copy_from_slice(&crc.to_le_bytes());
    buf
}

#[test]
fn header_validation_handles_not_yet_made_wrong_version_corruption_and_open_modes() {
    // 1. Crash-interrupted Store::create (0-byte or all-zero 256 KiB `data`) must recover cleanly on open_or_create.
    let zero_dir = tempdir().expect("tempdir");
    std::fs::write(zero_dir.path().join("data"), vec![0u8; 256 * 1024]).expect("write zeros");
    assert!(matches!(HardwoodStore::open_existing(zero_dir.path()), Err(HardwoodError::NotADatabase(_))));
    let recovered = HardwoodStore::open(zero_dir.path()).expect("open_or_create recovers NotYetMade zeros");
    let ((), c) = recovered
        .write(|tx| {
            tx.put(TREE_META, b"ok", b"1")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write after NotYetMade recovery");
    recovered.wait_durable_strict(c.seq).expect("durable");
    drop(recovered);

    // 2. Empty `data` (0 bytes) also recovers cleanly on open_or_create.
    let empty_data_dir = tempdir().expect("tempdir");
    std::fs::write(empty_data_dir.path().join("data"), b"").expect("write 0-byte data");
    assert!(HardwoodStore::open(empty_data_dir.path()).is_ok());

    // 3. Unknown hardwood format version (valid CRC32C, unsupported version) -> WrongFormat.
    let future_ver = elmdb_hardwood::HARDWOOD_FORMAT_VERSION + 1;
    let v_future_dir = tempdir().expect("tempdir");
    std::fs::write(v_future_dir.path().join("data"), make_raw_header(future_ver, 4096)).expect("write future ver");
    assert!(matches!(HardwoodStore::open(v_future_dir.path()), Err(HardwoodError::WrongFormat(_))));

    // 4. Bit-flipped CRC32C in header -> Corrupted.
    let cur_ver = elmdb_hardwood::HARDWOOD_FORMAT_VERSION;
    let bad_crc_dir = tempdir().expect("tempdir");
    let mut bad = make_raw_header(cur_ver, 4096);
    bad[20] ^= 0x01;
    std::fs::write(bad_crc_dir.path().join("data"), bad).expect("write bad crc");
    assert!(matches!(HardwoodStore::open(bad_crc_dir.path()), Err(HardwoodError::Corrupted(_))));

    // 5. Truncated header starting with magic -> Corrupted.
    let trunc_dir = tempdir().expect("tempdir");
    std::fs::write(trunc_dir.path().join("data"), &make_raw_header(cur_ver, 4096)[..16]).expect("write trunc");
    assert!(matches!(HardwoodStore::open(trunc_dir.path()), Err(HardwoodError::Corrupted(_))));

    // 6. Invalid page size (valid CRC32C, current version, page_size 3000) -> Corrupted.
    let bad_pg_dir = tempdir().expect("tempdir");
    std::fs::write(bad_pg_dir.path().join("data"), make_raw_header(cur_ver, 3000)).expect("write bad pg");
    assert!(matches!(HardwoodStore::open(bad_pg_dir.path()), Err(HardwoodError::Corrupted(_))));

    // 7. Non-directory path & directory named `data` -> NotADatabase.
    let file_path_dir = tempdir().expect("tempdir");
    let not_a_dir = file_path_dir.path().join("plain.txt");
    std::fs::write(&not_a_dir, b"hello").expect("write file");
    assert!(matches!(HardwoodStore::open(&not_a_dir), Err(HardwoodError::NotADatabase(_))));

    let data_is_dir = tempdir().expect("tempdir");
    std::fs::create_dir(data_is_dir.path().join("data")).expect("mkdir data");
    assert!(matches!(HardwoodStore::open(data_is_dir.path()), Err(HardwoodError::NotADatabase(_))));

    // 8. `open_existing` refuses nonexistent or empty dir WITHOUT creating files.
    let parent = tempdir().expect("tempdir");
    let missing = parent.path().join("does-not-exist");
    assert!(matches!(HardwoodStore::open_existing(&missing), Err(HardwoodError::NotADatabase(_))));
    assert!(!missing.exists(), "open_existing must never create missing directory");
    let empty_dir = parent.path().join("empty");
    std::fs::create_dir(&empty_dir).expect("mkdir");
    assert!(matches!(HardwoodStore::open_existing(&empty_dir), Err(HardwoodError::NotADatabase(_))));
    assert!(std::fs::read_dir(&empty_dir).expect("read_dir").next().is_none());

    // 9. `create_empty` refuses non-empty dir and succeeds on fresh dir.
    let non_empty = parent.path().join("non_empty");
    std::fs::create_dir(&non_empty).expect("mkdir");
    std::fs::write(non_empty.join("marker.txt"), b"x").expect("write");
    assert!(matches!(HardwoodStore::create_empty(&non_empty), Err(HardwoodError::InvalidArgument(_))));
    let brand_new = parent.path().join("brand_new");
    let created = HardwoodStore::create_empty(&brand_new).expect("create_empty");
    assert_eq!(created.dir(), std::fs::canonicalize(&brand_new).expect("canonicalize"));
    drop(created);

    // 10. `data` with 36 zero bytes followed by non-zero at offset 64 must be rejected as
    //     NotADatabase BEFORE Db::open creates any `journal-*` segment.
    let hidden_nonzero = tempdir().expect("tempdir");
    let mut page = vec![0u8; 4096];
    page[64] = 0x42;
    std::fs::write(hidden_nonzero.path().join("data"), &page).expect("write page");
    assert!(matches!(HardwoodStore::open(hidden_nonzero.path()), Err(HardwoodError::NotADatabase(_))));
    let has_journal = std::fs::read_dir(hidden_nonzero.path())
        .expect("read_dir")
        .filter_map(Result::ok)
        .any(|e| e.file_name().to_str().is_some_and(|n| n.starts_with("journal-")));
    assert!(!has_journal, "preflight rejection must not leave journal-* files behind");

    // 11. `data.mdb` beside 0-byte `data` -> WrongFormat (must not treat as NotYetMade).
    let lmdb_plus_zero = tempdir().expect("tempdir");
    std::fs::write(lmdb_plus_zero.path().join("data.mdb"), b"v2").expect("write data.mdb");
    std::fs::write(lmdb_plus_zero.path().join("data"), b"").expect("write 0-byte data");
    assert!(matches!(HardwoodStore::open(lmdb_plus_zero.path()), Err(HardwoodError::WrongFormat(_))));

    // 12. Broken symlink handling (Unix): broken `dir` or `data` symlink -> NotADatabase;
    //     broken `data.mdb` symlink beside a VALID hardwood `data` file must NOT break open.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let broken_dir = parent.path().join("broken_link");
        symlink(parent.path().join("nonexistent_target"), &broken_dir).expect("symlink");
        assert!(matches!(HardwoodStore::open(&broken_dir), Err(HardwoodError::NotADatabase(_))));

        let valid_with_broken_lmdb = tempdir().expect("tempdir");
        let s = HardwoodStore::open(valid_with_broken_lmdb.path()).expect("init valid");
        drop(s);
        symlink(valid_with_broken_lmdb.path().join("no_such_target"), valid_with_broken_lmdb.path().join("data.mdb"))
            .expect("symlink broken data.mdb");
        assert!(
            HardwoodStore::open_existing(valid_with_broken_lmdb.path()).is_ok(),
            "unrelated broken data.mdb symlink beside valid hardwood data must not break open"
        );
    }
}

#[test]
fn replacement_epoch_fences_stale_writes_and_write_replacement_updates_performer() {
    let dir = tempdir().expect("tempdir");
    let primary = HardwoodStore::open(dir.path()).expect("open primary");
    assert_eq!(primary.known_replacement_epoch(), 0);
    assert_eq!(primary.replaced_elsewhere().expect("check"), None);

    // Perform a replacement from a separate OS thread (independent hardwood handle).
    let path = dir.path().to_path_buf();
    let new_epoch = std::thread::spawn(move || {
        let replacer = HardwoodStore::open_existing(&path).expect("open replacer");
        let ((), _commit, epoch) = replacer
            .write_replacement(|tx, next_epoch| {
                tx.put(TREE_ENTITIES, b"fresh", b"v1")?;
                assert_eq!(next_epoch, 1);
                Ok::<_, HardwoodError>(())
            })
            .expect("write_replacement");
        assert_eq!(replacer.known_replacement_epoch(), 1);
        assert_eq!(replacer.replaced_elsewhere().expect("check"), None);
        // Performing handle is NOT self-fenced and can immediately write again.
        replacer
            .write(|tx| {
                tx.put(TREE_ENTITIES, b"after", b"v2")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("post-replacement write on performer must succeed");
        epoch
    })
    .join()
    .expect("join");
    assert_eq!(new_epoch, 1);

    // Primary handle (still at epoch 0) sees replaced_elsewhere and is fenced on BOTH write and write_replacement.
    assert_eq!(primary.replaced_elsewhere().expect("check"), Some(1));
    let w_err = primary
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"stale", b"nope")?;
            Ok::<_, HardwoodError>(())
        })
        .expect_err("stale write must fail");
    assert!(matches!(w_err, HardwoodError::DataReplaced { known_epoch: 0, current_epoch: 1 }));

    let r_err = primary
        .write_replacement(|_tx, _ep| Ok::<_, HardwoodError>(()))
        .expect_err("stale write_replacement must also fail with DataReplaced");
    assert!(matches!(r_err, HardwoodError::DataReplaced { known_epoch: 0, current_epoch: 1 }));

    // Adopting wrong epoch returns false; adopting current epoch returns true and lifts fence.
    assert!(!primary.adopt_replacement(0).expect("adopt stale"));
    assert!(!primary.adopt_replacement(2).expect("adopt future"));
    assert!(primary.adopt_replacement(1).expect("adopt current"));
    assert_eq!(primary.known_replacement_epoch(), 1);
    assert_eq!(primary.replaced_elsewhere().expect("check"), None);

    primary
        .write(|tx| {
            tx.put(TREE_ENTITIES, b"resumed", b"ok")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write succeeds after adopt_replacement");
}

#[test]
fn durability_seq_none_error_classification_and_reentrancy_guard() {
    let dir = tempdir().expect("tempdir");
    let store = HardwoodStore::open(dir.path()).expect("open fresh");

    // Seq::NONE on a brand-new healthy DB must report Durable (not NotYet/DurabilityLost).
    assert_eq!(store.durable(Seq::NONE).expect("durable NONE"), Durability::Durable);
    assert_eq!(store.wait_durable(Seq::NONE).expect("wait_durable NONE"), Durability::Durable);
    store.wait_durable_strict(Seq::NONE).expect("wait_durable_strict NONE");

    // Re-entrant read/committed/second-handle/reopen inside an active write must return InvalidArgument instead of panicking.
    let second_handle = HardwoodStore::open_existing(dir.path()).expect("second same-thread handle");
    let reentrant = store.write(|_tx| {
        assert!(matches!(store.read(|_snap| Ok::<_, HardwoodError>(())), Err(HardwoodError::InvalidArgument(_))));
        assert!(matches!(store.committed(), Err(HardwoodError::InvalidArgument(_))));
        assert!(matches!(
            second_handle.read(|_snap| Ok::<_, HardwoodError>(())),
            Err(HardwoodError::InvalidArgument(_))
        ));
        assert!(matches!(second_handle.committed(), Err(HardwoodError::InvalidArgument(_))));
        assert!(matches!(HardwoodStore::open_existing(dir.path()), Err(HardwoodError::InvalidArgument(_))));
        Ok::<_, HardwoodError>(())
    });
    assert!(reentrant.is_ok());
    drop(second_handle);

    // Panic unwind inside write must still clear the thread-local ACTIVE_WRITES guard.
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = store.write::<(), HardwoodError>(|_tx| panic!("simulated closure panic"));
    }));
    assert!(panicked.is_err());
    assert!(store.committed().is_ok());

    // Aborted write_replacement must NOT advance known_replacement_epoch.
    let epoch_before = store.known_replacement_epoch();
    let aborted = store.write_replacement::<(), HardwoodError>(|_tx, _next| {
        Err(HardwoodError::InvalidArgument("abort replacement".to_owned()))
    });
    assert!(matches!(aborted, Err(HardwoodError::InvalidArgument(_))));
    assert_eq!(store.known_replacement_epoch(), epoch_before);

    // After reopen + epoch-2 commit, Seq::NONE still reports Durable.
    let ((), c1) = store
        .write(|tx| {
            tx.put(TREE_META, b"k", b"v")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write");
    store.wait_durable_strict(c1.seq).expect("durable");
    drop(store);

    let reopened = HardwoodStore::open_existing(dir.path()).expect("reopen");
    let ((), c2) = reopened
        .write(|tx| {
            tx.put(TREE_META, b"k2", b"v2")?;
            Ok::<_, HardwoodError>(())
        })
        .expect("write epoch 2");
    reopened.wait_durable_strict(c2.seq).expect("durable 2");
    assert_eq!(reopened.durable(Seq::NONE).expect("durable NONE epoch 2"), Durability::Durable);
    reopened.wait_durable_strict(Seq::NONE).expect("wait_durable_strict NONE epoch 2");

    // Fatal HardwoodError variants must map to fatal/durability StorageError variants (never non-fatal InvalidState).
    assert!(HardwoodError::Corrupted("bad page".into()).is_fatal());
    assert!(HardwoodError::Poisoned("sync failed".into()).is_fatal());
    assert!(HardwoodError::DurabilityLost { seq: c2.seq }.is_fatal());
    assert!(HardwoodError::DurabilityUnknown("unknown".into()).is_fatal());
    assert!(!HardwoodError::DurabilityNotYet { seq: c2.seq }.is_fatal());

    assert!(StorageError::from(HardwoodError::Corrupted("bad page".into())).is_fatal());
    assert!(StorageError::from(HardwoodError::Poisoned("sync failed".into())).is_fatal());
    assert!(matches!(
        StorageError::from(HardwoodError::DurabilityLost { seq: c2.seq }),
        StorageError::DurabilityFailed(_)
    ));
    assert!(matches!(
        StorageError::from(HardwoodError::DurabilityUnknown("unknown".into())),
        StorageError::DurabilityFailed(_)
    ));
    assert!(!StorageError::from(HardwoodError::DurabilityNotYet { seq: c2.seq }).is_fatal());
    assert!(matches!(
        StorageError::from(HardwoodError::ValueTooLarge("no record holds it".into())),
        StorageError::InvalidArgument(told) if told.contains("no record holds it")
    ));
}

#[test]
fn wait_durable_and_worker_settle_committed_after_reopen_before_new_epoch_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let c1_seq = {
        let store = HardwoodStore::open(dir.path()).expect("open 1");
        let ((), c1) = store
            .write(|tx| {
                tx.put(TREE_META, b"k", b"v")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write 1");
        store.close();
        c1.seq
    };

    // Reopen into a new epoch WITHOUT performing any write yet (hardwood pending_epoch state):
    // async `enqueue_wait_durable` must settle `committed()` to Durable BEFORE any sync write,
    // and `wait_durable_strict` must likewise settle cleanly.
    let reopened = HardwoodStore::open(dir.path()).expect("reopen");
    assert_eq!(reopened.committed().expect("committed"), c1_seq);
    assert_eq!(
        reopened.enqueue_wait_durable(c1_seq).wait().expect("worker wait_durable on reopened committed()"),
        elmdb_hardwood::WaitDurableOutcome::Durable { durable_seq: c1_seq }
    );
    reopened.wait_durable_strict(c1_seq).expect("wait_durable_strict on reopened committed()");
    reopened.close();
}

#[test]
fn preflight_allows_unmade_highest_journal_segment_and_rejects_unmade_middle_segment() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let store = HardwoodStore::open(dir.path()).expect("open");
        let ((), c1) = store
            .write(|tx| {
                tx.put(TREE_META, b"k", b"v")?;
                Ok::<_, HardwoodError>(())
            })
            .expect("write");
        store.wait_durable_strict(c1.seq).expect("sync");
        store.close();
    }

    // 1. A 0-byte highest journal segment alongside a valid earlier segment must be tolerated.
    let seg1 = dir.path().join("journal-0000000000000001");
    std::fs::write(&seg1, b"").expect("create unmade highest segment");
    let store_ok = HardwoodStore::open_existing(dir.path()).expect("unmade highest segment allowed");
    store_ok.close();

    // 2. A 0-byte non-highest segment (followed by a higher segment number) must fail closed with Corrupted.
    let seg2 = dir.path().join("journal-0000000000000002");
    std::fs::write(&seg1, b"").expect("recreate unmade middle segment");
    std::fs::write(&seg2, b"").expect("create higher segment");
    let err = match HardwoodStore::open_existing(dir.path()) {
        Ok(_) => panic!("unmade non-highest segment must fail with Corrupted"),
        Err(e) => e,
    };
    assert!(matches!(err, HardwoodError::Corrupted(_)), "expected Corrupted, got {err:?}");

    // 3. A corrupt non-zero highest segment alongside a valid earlier segment must fail closed
    //    with Corrupted (kills `&& saw_valid_earlier` `&& -> ||`).
    std::fs::remove_file(&seg2).expect("remove seg2");
    std::fs::write(&seg1, b"not-a-valid-hardwood-journal-header").expect("corrupt highest segment");
    let err_corrupt = match HardwoodStore::open_existing(dir.path()) {
        Ok(_) => panic!("corrupt highest segment must fail with Corrupted"),
        Err(e) => e,
    };
    assert!(matches!(err_corrupt, HardwoodError::Corrupted(_)), "expected Corrupted, got {err_corrupt:?}");
}
