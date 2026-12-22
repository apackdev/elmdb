//! A path is replaced only after its previous generation has no readers.
//! A logical export preserves undeclared values.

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
    let open = || Database::open_existing(&path, OpenOptions { read_only: true, ..Default::default() }).unwrap();
    let (first, reader) = (open(), open());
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
    first.close().unwrap();
    assert_eq!(db.backup_into(&path, BackupInto::Backups).unwrap_err().code, ErrorCode::AlreadyExists);
    reader.close().unwrap();
    db.backup_into(&path, BackupInto::Backups).unwrap();
    assert_eq!(open().get_counter("revision").unwrap(), 2);
}

#[test]
fn a_backup_opened_for_writing_is_never_replaced_by_a_later_backup() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("copy");
    let source = Database::open(temp.path().join("source"), OpenOptions::default()).unwrap();
    source.next_counter("revision").unwrap();
    source.backup_into(&path, BackupInto::New).unwrap();
    let refused = || {
        for into in [BackupInto::New, BackupInto::Backups] {
            assert_eq!(source.backup_into(&path, into).unwrap_err().code, ErrorCode::AlreadyExists);
        }
    };

    let restored = Database::open_existing(&path, OpenOptions::default()).unwrap();
    // From the open on, before anything is written, and with the handle open or closed.
    refused();
    assert_eq!(restored.next_counter("written-after-restoring").unwrap(), 1);
    refused();
    restored.close().unwrap();
    refused();

    let again = Database::open_existing(&path, OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert_eq!(again.get_counter("written-after-restoring").unwrap(), 1);
    // A copy of it is a backup again.
    let next = temp.path().join("next");
    again.backup_into(&next, BackupInto::New).unwrap();
    again.backup_into(&next, BackupInto::Backups).unwrap();
}

#[test]
fn a_rename_never_shadows_inline_or_spilled_extras_and_a_dump_retains_them() {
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
    assert_eq!(source.rename_field("Doc", "name", "title").unwrap_err().code, ErrorCode::ValidationFailed);
    let file = temp.path().join("dump.json");
    let loaded = temp.path().join("loaded");
    elmdb::dump::dump(&source, &file).unwrap();
    elmdb::dump::load(&file, &loaded).unwrap();
    let restored = Database::open_existing(&loaded, OpenOptions::default()).unwrap();
    for db in [&source, &restored] {
        for (id, extra) in &cases {
            let row = db.get_row(id).unwrap().unwrap();
            assert_eq!(row.fields["name"], CanonicalValue::String("declared".into()));
            assert_eq!(row.fields["title"], CanonicalValue::String(extra.clone()));
        }
    }
}

#[test]
fn a_foreign_close_allows_publication_while_the_reader_thread_is_idle() {
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(temp.path().join("live"), OpenOptions::default()).unwrap();
    let path = temp.path().join("copy");
    let revision = db.next_counter("revision").unwrap();
    db.backup_into(&path, BackupInto::New).unwrap();
    std::thread::scope(|scope| {
        let (send, recv) = std::sync::mpsc::channel();
        let (resume, idle) = std::sync::mpsc::channel::<()>();
        let target = &path;
        scope.spawn(move || {
            let copy = Database::open_existing(target, OpenOptions { read_only: true, ..Default::default() }).unwrap();
            assert_eq!(copy.get_counter("revision").unwrap(), revision);
            send.send(copy).unwrap();
            let _ = idle.recv();
        });
        let copy = recv.recv().unwrap();
        copy.close().unwrap();
        drop(copy);
        db.next_counter("revision").unwrap();
        db.backup_into(&path, BackupInto::Backups).unwrap();
        let fresh = Database::open_existing(&path, OpenOptions::default()).unwrap();
        assert_eq!(fresh.get_counter("revision").unwrap(), revision + 1);
        drop(resume);
    });
}

#[cfg(unix)]
#[test]
fn publishing_a_backup_only_needs_read_access_to_the_marker() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let db = Database::open(temp.path().join("live"), OpenOptions::default()).unwrap();
    let target = temp.path().join("copy");
    db.backup_into(&target, BackupInto::New).unwrap();
    let marker = target.join(elmdb_hardwood::backup::BACKUP_MARKER);
    std::fs::set_permissions(marker, std::fs::Permissions::from_mode(0o444)).unwrap();
    db.backup_into(&target, BackupInto::Backups).unwrap();
}
