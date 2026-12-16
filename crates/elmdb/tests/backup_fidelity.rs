//! A path is replaced only after its previous generation has no readers.
//! A logical export preserves the values that future schema changes can expose.

use elmdb::{BackupInto, CanonicalValue, Database, ErrorCode, OpenOptions, Schema, WireOp};
use serde_json::json;

#[test]
fn open_backup_refuses_publication_across_processes_then_reopens_fresh() {
    const ROOT: &str = "ELMDB_TEST_PUBLISH_ROOT";
    if let Some(root) = std::env::var_os(ROOT).map(std::path::PathBuf::from) {
        let db = Database::open_existing(root.join("source"), OpenOptions::default()).unwrap();
        let err = db.backup_into(root.join("copy"), BackupInto::Backups).unwrap_err();
        assert_eq!(err.code, ErrorCode::AlreadyExists);
        assert!(err.message.contains("busy"));
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("copy");
    let db = Database::open(temp.path().join("source"), OpenOptions::default()).unwrap();
    db.next_counter("revision").unwrap();
    db.backup_into(&path, BackupInto::New).unwrap();
    let first = Database::open(&path, OpenOptions::default()).unwrap();
    let reader = Database::open_existing(&path, OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert_eq!(first.get_counter("revision").unwrap(), 1);
    assert_eq!(reader.get_counter("revision").unwrap(), 1);
    db.next_counter("revision").unwrap();
    let err = db.backup_into(&path, BackupInto::Backups).unwrap_err();
    assert_eq!(err.code, ErrorCode::AlreadyExists);
    assert!(err.message.contains("busy"));
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "open_backup_refuses_publication_across_processes_then_reopens_fresh"])
        .env(ROOT, temp.path())
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(first.next_counter("writable").unwrap(), 1);
    first.close().unwrap();
    assert_eq!(db.backup_into(&path, BackupInto::Backups).unwrap_err().code, ErrorCode::AlreadyExists);
    reader.close().unwrap();
    db.backup_into(&path, BackupInto::Backups).unwrap();
    let next = Database::open_existing(&path, OpenOptions::default()).unwrap();
    assert_eq!(next.get_counter("revision").unwrap(), 2);
    assert_eq!(next.get_counter("writable").unwrap(), 0);
}

#[test]
fn dump_retains_inline_and_spilled_extras_shadowed_by_a_rename() {
    let temp = tempfile::tempdir().unwrap();
    let source = Database::open(temp.path().join("db"), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types":{"Doc":{"additionalFields":true, "fields":{"name":{"type":"string"}}}}, "relations":{}
    }))
    .unwrap();
    source.set_schema(&schema).unwrap();
    let cases = [("inline", "extra".to_string()), ("spilled", "z".repeat(8192))];
    for (id, extra) in &cases {
        source
            .execute_batch(&[WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some((*id).into()),
                fields: vec![
                    ("name".into(), CanonicalValue::String("declared".into())),
                    ("title".into(), CanonicalValue::String(extra.clone())),
                ],
            }])
            .unwrap();
    }
    source.rename_field("Doc", "name", "title").unwrap();
    let file = temp.path().join("dump.json");
    let loaded = temp.path().join("loaded");
    elmdb::dump::dump(&source, &file).unwrap();
    elmdb::dump::load(&file, &loaded).unwrap();
    let restored = Database::open_existing(&loaded, OpenOptions::default()).unwrap();
    for db in [&source, &restored] {
        assert_eq!(db.get_row("inline").unwrap().unwrap().fields["title"], CanonicalValue::String("declared".into()));
        db.rename_field("Doc", "title", "name").unwrap();
        for (id, extra) in &cases {
            let row = db.get_row(id).unwrap().unwrap();
            assert_eq!(row.fields["name"], CanonicalValue::String("declared".into()));
            assert_eq!(row.fields["title"], CanonicalValue::String(extra.clone()));
        }
    }
}
