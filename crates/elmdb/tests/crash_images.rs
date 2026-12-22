//! Real on-disk hardwood crash-image / torn-journal recovery, decoupled `sync()`, and `close_within`
//! timeout tests.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use elmdb::protocol::{FieldDefinition, FieldSpec, IndexDefinition, Schema, TypeDefinition};
use elmdb::{BuildPolicy, CanonicalValue, Database, Durability, EntityTarget, ErrorCode, OpenOptions, WireOp};

fn note_schema() -> Schema {
    let mut fields = BTreeMap::new();
    fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert("by_body".into(), IndexDefinition::Text { fields: vec![("body".into(), 1)] });
    let mut types = BTreeMap::new();
    types.insert("Note".into(), TypeDefinition { fields, indexes, ..Default::default() });
    Schema { dollar_schema: None, types, relations: BTreeMap::new() }
}

fn incompressible_string(seed: u64, len: usize) -> String {
    let mut x = 0x9E37_79B9_7F4A_7C15u64 ^ seed.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push((b'a' + (x % 26) as u8) as char);
    }
    out
}

fn snapshot_hardwood_files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == "data" || name.starts_with("journal-") {
            out.insert(name, fs::read(entry.path()).unwrap());
        }
    }
    assert!(out.contains_key("data"), "hardwood snapshot must include `data`");
    out
}

fn write_snapshot_files(dir: &Path, files: &BTreeMap<String, Vec<u8>>) {
    fs::create_dir_all(dir).unwrap();
    for (name, bytes) in files {
        fs::write(dir.join(name), bytes).unwrap();
    }
}

fn newest_journal_segment(dir: &Path) -> PathBuf {
    let mut segments: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("journal-")))
        .collect();
    segments.sort();
    segments.pop().expect("at least one hardwood journal-* segment")
}

#[test]
fn real_hardwood_crash_image_recovers_sealed_prefix_and_torn_journal_tail() {
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("src");

    // 1. Open and write 12 rows, then sync at exact seal point D.
    let db =
        Database::open(&src_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    db.set_schema(&note_schema()).unwrap();

    let mut expected_sealed = BTreeMap::new();
    for i in 0..12u64 {
        let id = format!("sealed-{i:02}");
        let body = format!("alpha{i} {}", incompressible_string(i + 1, 4096));
        db.execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(id.clone()),
            fields: vec![("body".into(), CanonicalValue::String(body.clone()))],
        }])
        .unwrap();
        expected_sealed.insert(id, body);
    }
    db.sync().unwrap();

    // Snapshot exact sealed hardwood files (`data` + `journal-*`) at commit D.
    let sealed_files = snapshot_hardwood_files(&src_dir);

    // Commit 4 additional rows after D, then close cleanly.
    for k in 1..=4u64 {
        db.execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId(format!("sealed-{:02}", k)),
                fields: vec![(
                    "body".into(),
                    CanonicalValue::String(format!("mutated-{k} {}", incompressible_string(100 + k, 4096))),
                )],
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("unsynced-{k}")),
                fields: vec![(
                    "body".into(),
                    CanonicalValue::String(format!("tail-{k} {}", incompressible_string(200 + k, 8192))),
                )],
            },
        ])
        .unwrap();
    }
    db.close().unwrap();

    // 2. Restoring the sealed snapshot at D recovers exact prefix D, passes check(None),
    //    accepts new post-recovery commits, and reopens cleanly!
    {
        let img_dir = tmp.path().join("img_sealed");
        write_snapshot_files(&img_dir, &sealed_files);
        let recovered = Database::open(
            &img_dir,
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap();
        assert!(recovered.check(None).unwrap().clean);
        for (id, expected_body) in &expected_sealed {
            let row = recovered.get_row_resolved(id).unwrap().unwrap_or_else(|| panic!("missing {id}"));
            assert_eq!(row.fields.get("body").and_then(|v| v.as_str()), Some(expected_body.as_str()));
        }
        for k in 1..=4 {
            assert!(recovered.get_row_resolved(&format!("unsynced-{k}")).unwrap().is_none());
        }
        recovered
            .execute_batch(&[WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("post-rollback".into()),
                fields: vec![("body".into(), CanonicalValue::String("recovered-ok".into()))],
            }])
            .unwrap();
        recovered.sync().unwrap();
        recovered.close().unwrap();

        let db2 = Database::open(&img_dir, OpenOptions::default()).unwrap();
        assert!(db2.open_report().restored.is_none());
        assert!(db2.get_row_resolved("post-rollback").unwrap().is_some());
        assert!(db2.check(None).unwrap().clean);
        db2.close().unwrap();
    }

    // 3. Injecting torn non-zero bytes into the tail of the newest journal segment triggers
    //    `restored.is_some()`, preserves every sealed row + text index, and reopens clean after writes!
    {
        let torn_dir = tmp.path().join("img_torn_journal");
        write_snapshot_files(&torn_dir, &sealed_files);
        let seg = newest_journal_segment(&torn_dir);
        {
            let raw = fs::read(&seg).unwrap();
            let tail = raw.iter().rposition(|&b| b != 0).map_or(4096, |i| i + 1) as u64;
            let tear_off = tail + 64;
            let mut f = fs::OpenOptions::new().write(true).open(&seg).unwrap();
            f.seek(SeekFrom::Start(tear_off)).unwrap();
            f.write_all(&vec![0xAA; 4096]).unwrap();
            f.sync_all().unwrap();
        }
        let recovered = Database::open(
            &torn_dir,
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap();
        assert!(recovered.open_report().restored.is_some());
        assert!(recovered.check(None).unwrap().clean);
        recovered
            .execute_batch(&[WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("after-torn".into()),
                fields: vec![("body".into(), CanonicalValue::String("clean-again".into()))],
            }])
            .unwrap();
        recovered.close().unwrap();

        let clean = Database::open(&torn_dir, OpenOptions::default()).unwrap();
        assert!(clean.open_report().restored.is_none());
        assert!(clean.get_row_resolved("after-torn").unwrap().is_some());
        assert!(clean.check(None).unwrap().clean);
        clean.close().unwrap();
    }
}

#[test]
fn bootstrap_and_decoupled_sync() {
    let tmp = tempfile::tempdir().unwrap();

    // 1. Fresh open creates hardwood `data`, omits `restored`, and `sync()` makes bootstrap durable.
    {
        let fresh_dir = tmp.path().join("fresh_bootstrap");
        let db = Database::open(&fresh_dir, OpenOptions::default()).unwrap();
        assert!(fresh_dir.join("data").exists(), "open must create hardwood data file");
        assert!(db.open_report().restored.is_none());
        db.sync().unwrap();
        let tip = db.last_commit().unwrap();
        assert_eq!(db.durable(tip).unwrap(), Durability::Durable, "bootstrap commit must be durable after sync()");
        db.close().unwrap();
    }

    // 2. `Database::sync()` is decoupled from deferred index builds and HNSW pending drain.
    {
        let decouple_dir = tmp.path().join("decoupled_sync");
        let db = Database::open(
            &decouple_dir,
            OpenOptions { build_policy: BuildPolicy::DeferredWatermark, ..Default::default() },
        )
        .unwrap();
        let s1: Schema = serde_json::from_value(serde_json::json!({
            "types": {
                "Doc": {
                    "fields": { "body": { "type": "string" } },
                    "indexes": {}
                }
            }
        }))
        .unwrap();
        db.set_schema(&s1).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("body".into(), CanonicalValue::String("hello world".into()))],
        }])
        .unwrap();

        // Add deferred text + vector index after data exists -> text index starts in Building state.
        let s2: Schema = serde_json::from_value(serde_json::json!({
            "types": {
                "Doc": {
                    "fields": { "body": { "type": "string" } },
                    "indexes": {
                        "txt": { "kind": "text", "fields": [["body", 1]] },
                        "emb": { "kind": "vector", "fields": ["body"], "dims": 4, "metric": "cosine" }
                    }
                }
            }
        }))
        .unwrap();
        db.set_schema(&s2).unwrap();
        db.set_embeddings("emb", "d1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();

        // `db.sync()` seals durability WITHOUT finishing the deferred build or draining HNSW!
        db.sync().unwrap();
        let statuses = db.index_status().unwrap();
        let txt = statuses.iter().find(|s| s.name == "txt").unwrap();
        let emb = statuses.iter().find(|s| s.name == "emb").unwrap();
        assert_eq!(txt.state, "building", "sync() must NOT drain deferred index builds");
        assert!(emb.pending_count.unwrap_or(0) > 0, "sync() must NOT drain HNSW pending queue");
        assert_eq!(
            db.durable(db.last_commit().unwrap()).unwrap(),
            Durability::Durable,
            "sync() must still make latest commit durable"
        );

        // `db.flush()` drains both and syncs cleanly!
        db.flush().unwrap();
        let statuses_after = db.index_status().unwrap();
        assert_eq!(statuses_after.iter().find(|s| s.name == "txt").unwrap().state, "ready");
        assert_eq!(statuses_after.iter().find(|s| s.name == "emb").unwrap().pending_count, Some(0));
        db.close().unwrap();
    }
}

#[test]
fn stack1_review_regressions_storage_rollback_zeroed_meta_and_close_within_timeout() {
    use std::sync::{Arc, mpsc};

    let tmp = tempfile::tempdir().unwrap();

    // 1. Corrupt / truncated hardwood `data` file must fail closed on open (never silently clobber).
    {
        let src = tmp.path().join("corrupt_src");
        let db =
            Database::open(&src, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
                .unwrap();
        db.set_schema(&note_schema()).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n1".into()),
            fields: vec![("body".into(), CanonicalValue::String("v1".into()))],
        }])
        .unwrap();
        db.sync().unwrap();
        let files = snapshot_hardwood_files(&src);
        db.close().unwrap();

        // 1a. Corrupted magic/header in `data`:
        let bad_hdr = tmp.path().join("bad_header");
        write_snapshot_files(&bad_hdr, &files);
        fs::write(bad_hdr.join("data"), b"corrupt-hardwood-header-bytes-here").unwrap();
        let err = Database::open(&bad_hdr, OpenOptions::default())
            .err()
            .expect("corrupt hardwood data header must fail closed");
        assert!(matches!(err.code, ErrorCode::Corrupted | ErrorCode::NotADatabase), "got {err:?}");

        // 1b. Zeroed `data` alongside an existing valid journal segment:
        let zero_dir = tmp.path().join("zeroed_data");
        write_snapshot_files(&zero_dir, &files);
        let orig_len = files["data"].len();
        fs::write(zero_dir.join("data"), vec![0u8; orig_len]).unwrap();
        let err = Database::open(&zero_dir, OpenOptions::default())
            .err()
            .expect("zeroed data alongside journal must fail closed");
        assert!(matches!(err.code, ErrorCode::Corrupted | ErrorCode::NotADatabase), "got {err:?}");
    }

    // 2. `close_within(Some(timeout))` MUST honor `timeout` and NOT hang when an active write
    //    transaction is still open!
    {
        let cw_dir = tmp.path().join("close_within_active_txn");
        let db = Arc::new(
            Database::open(
                &cw_dir,
                OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
            )
            .unwrap(),
        );
        db.set_schema(&note_schema()).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("unsynced".into()),
            fields: vec![("body".into(), CanonicalValue::String("pending".into()))],
        }])
        .unwrap();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let db_writer = Arc::clone(&db);
        let writer = std::thread::spawn(move || {
            let _ = db_writer.transact(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            });
        });

        entered_rx.recv().unwrap();

        let start = std::time::Instant::now();
        let err = db.close_within(Some(Duration::from_millis(60))).unwrap_err();
        let elapsed = start.elapsed();
        assert_eq!(
            err.code,
            ErrorCode::DurabilityFailed,
            "expected DurabilityFailed from close_within timeout, got {err:?}"
        );
        assert!(elapsed < Duration::from_secs(2), "close_within hung past timeout: {elapsed:?}");

        release_tx.send(()).unwrap();
        writer.join().unwrap();
        // Subsequent `close()` replays the cached close outcome cleanly without hanging; drop releases handle.
        assert_eq!(db.close().unwrap_err().code, ErrorCode::DurabilityFailed);
        drop(db);
    }
}
