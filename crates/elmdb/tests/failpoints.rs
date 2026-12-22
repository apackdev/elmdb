//! Real OS/lifecycle failpoint seam tests (compiled only with `--features failpoints`).
//!
//! Exercises every injected production seam on `Database` (hardwood):
//! - `FS_PUBLISH_RENAME` (`dump` and `backup_into` on `Database` clean up staging artifacts without publishing partial target)
//! - `CLOSE_INNER_BEFORE_DRAIN` (deterministic coordination between `Database::close` after `handle.take()` and in-flight `enter_op`)

#![cfg(feature = "failpoints")]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use elmdb::protocol::Schema;
use elmdb::{BackupInto, CanonicalValue, Database, ErrorCode, OpenOptions, WireOp};
use elmdb_storage::failpoints::{self, points};

fn simple_schema() -> Schema {
    serde_json::from_value(serde_json::json!({
        "types": {
            "Note": {
                "fields": { "body": { "type": "string", "optional": true } }
            }
        }
    }))
    .unwrap()
}

fn create_note(db: &Database, id: &str, body: &str) -> elmdb::Result<elmdb::BatchOutcome> {
    db.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some(id.into()),
        fields: vec![("body".into(), CanonicalValue::String(body.into()))],
    }])
}

#[test]
fn fs_publish_failpoint_aborts_dump_and_backup_without_publishing_partial_target() {
    let dir = tempfile::tempdir().unwrap();
    let out_dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&simple_schema()).unwrap();
    create_note(&db, "n1", "hello").unwrap();

    // 1. Streaming dump file publication failure leaves no target file or staging artifact behind.
    let dump_path = out_dir.path().join("snapshot.elmdb");
    let _fp1 = failpoints::fail_once_at(points::FS_PUBLISH_RENAME, out_dir.path());
    let err = elmdb::dump::dump(&db, &dump_path).unwrap_err();
    assert_eq!(err.code, ErrorCode::Io);
    assert!(!dump_path.exists(), "failed dump publish must not leave target file");
    assert!(
        std::fs::read_dir(out_dir.path()).unwrap().next().is_none(),
        "failed dump publish must remove staging artifacts"
    );

    // 2. Backup directory publication failure leaves no target directory or staging artifact behind.
    let bak_path = out_dir.path().join("backup-dir");
    let _fp2 = failpoints::fail_once_at(points::FS_PUBLISH_RENAME, out_dir.path());
    let err = db.backup_into(&bak_path, BackupInto::New).unwrap_err();
    assert_eq!(err.code, ErrorCode::Io);
    assert!(!bak_path.exists(), "failed backup publish must not leave target directory");
    assert!(
        std::fs::read_dir(out_dir.path()).unwrap().next().is_none(),
        "failed backup publish must remove staging artifacts"
    );

    db.close().unwrap();
}

#[test]
fn close_inner_before_drain_run_point_coordinates_deterministic_close_race() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path(), OpenOptions::default()).unwrap());
    db.set_schema(&simple_schema()).unwrap();

    let hit_seam = Arc::new(AtomicBool::new(false));
    let db_check = Arc::clone(&db);
    let hit_flag = Arc::clone(&hit_seam);
    let _rp = failpoints::run_once_here(points::CLOSE_INNER_BEFORE_DRAIN, move || {
        hit_flag.store(true, Ordering::SeqCst);
        // Once `close_inner` has taken `handle`, any new operation MUST immediately see `Closed`!
        let err = db_check.get_row("any").unwrap_err();
        assert_eq!(err.code, ErrorCode::Closed);
    });

    db.close_within(Some(Duration::from_secs(5))).unwrap();
    assert!(hit_seam.load(Ordering::SeqCst), "CLOSE_INNER_BEFORE_DRAIN run_point must have fired");
}
