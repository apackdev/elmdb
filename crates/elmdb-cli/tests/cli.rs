use std::collections::BTreeMap;
use std::process::Command;

use elmdb::protocol::{FieldDefinition, FieldSpec, IndexDefinition, Schema, TypeDefinition};
use elmdb::{BuildPolicy, CanonicalValue, Database, OpenOptions, WireOp};
use tempfile::tempdir;

fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_elmdb"))
}

fn seed_db(dir: &std::path::Path) {
    let db = Database::open(dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
        .unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("title".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_title".into(),
        IndexDefinition::Value {
            fields: vec!["title".into()],
            unique: false,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    let mut types = BTreeMap::new();
    types.insert("doc".into(), TypeDefinition { fields, indexes, ..Default::default() });
    db.set_schema(&Schema { dollar_schema: None, types, relations: BTreeMap::new() }).unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "doc".into(),
        external_id: Some("d1".into()),
        fields: vec![("title".into(), CanonicalValue::String("Hello CLI".into()))],
    }])
    .unwrap();
    db.flush().unwrap();
    db.close().unwrap();
}

#[test]
fn cli_inspect_check_rebuild_backup_dump_load_and_missing_db() {
    let tmp = tempdir().unwrap();
    let db_dir = tmp.path().join("db");
    seed_db(&db_dir);

    // inspect
    let out = cli().args(["inspect"]).arg(&db_dir).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let stats: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(stats["typeCounts"]["doc"], 1);

    // check
    let out = cli().args(["check"]).arg(&db_dir).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let chk: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(chk["clean"], true);

    // rebuild
    let out = cli().args(["rebuild"]).arg(&db_dir).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));

    // backup
    let backup_dir = tmp.path().join("backup");
    let out = cli().args(["backup"]).arg(&db_dir).arg(&backup_dir).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));

    // dump + load
    let dump_file = tmp.path().join("dump.json");
    let out = cli().args(["dump"]).arg(&db_dir).arg(&dump_file).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));

    let loaded_dir = tmp.path().join("loaded");
    let out = cli().args(["load"]).arg(&dump_file).arg(&loaded_dir).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));

    let out = cli().args(["check"]).arg(&loaded_dir).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));

    // Usage error (bad CLI arg) exits with code 2 (distinct from runtime error code 3).
    let out = cli().args(["--unknown-flag"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));

    // Missing dir (runtime/DB error) refuses with exit code 3 across read-only AND read-write subcommands without creating files.
    let missing = tmp.path().join("does-not-exist");
    let out = cli().args(["inspect"]).arg(&missing).output().unwrap();
    assert_eq!(out.status.code(), Some(3));
    assert!(!missing.exists());
    let out = cli().args(["rebuild"]).arg(&missing).output().unwrap();
    assert_eq!(out.status.code(), Some(3));
    assert!(!missing.exists());
    let out = cli().args(["purge"]).arg(&missing).arg("doc").arg("--yes").output().unwrap();
    assert_eq!(out.status.code(), Some(3));
    assert!(!missing.exists());

    // Destructive `purge` requires `--yes`: without it, exits 2 and preserves archived entities;
    // with `--yes`, exits 0 and destroys them.
    {
        let db = Database::open(&db_dir, OpenOptions::default()).unwrap();
        // Remove `doc` from schema to archive it.
        db.set_schema(&Schema { dollar_schema: None, types: BTreeMap::new(), relations: BTreeMap::new() }).unwrap();
        db.close().unwrap();
    }
    let out = cli().args(["purge"]).arg(&db_dir).arg("doc").output().unwrap();
    assert_eq!(out.status.code(), Some(2), "purge without --yes must exit with usage error 2");
    assert!(String::from_utf8_lossy(&out.stderr).contains("--yes"));

    let out = cli().args(["purge"]).arg(&db_dir).arg("doc").arg("--yes").output().unwrap();
    assert!(out.status.success(), "purge --yes must succeed: {}", String::from_utf8_lossy(&out.stderr));
    assert!(String::from_utf8_lossy(&out.stdout).contains("Purged 1 archived 'doc' entities"));
}

#[test]
fn cli_lists_and_purges_retained_embeddings() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path().join("db");
    seed_db(&dir);
    {
        let db = Database::open(&dir, OpenOptions::default()).unwrap();
        let without = elmdb::protocol::compiled_to_protocol_schema(&db.schema().unwrap(), false);
        let mut with = without.clone();
        let vector = serde_json::json!({ "kind": "vector", "fields": ["title"], "dims": 2 });
        with.types.get_mut("doc").unwrap().indexes.insert("v".into(), serde_json::from_value(vector).unwrap());
        db.set_schema(&with).unwrap();
        db.set_embeddings("v", "d1", &[vec![1.0, 0.0], vec![0.0, 1.0]]).unwrap();
        db.set_schema(&without).unwrap();
        db.close().unwrap();
    }
    let retained = || {
        let out = cli().arg("retained").arg(&dir).output().unwrap();
        assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()
    };
    let purge = |index: &str, yes: bool| {
        let mut command = cli();
        command.arg("purge-retained").arg(&dir).args(["doc", index]);
        if yes {
            command.arg("--yes");
        }
        command.output().unwrap()
    };
    let listed = serde_json::json!([{ "typeName": "doc", "indexName": "v", "dims": 2, "embeddings": 2 }]);
    assert_eq!(retained(), listed);

    let refused = purge("v", false);
    assert_eq!(refused.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("--yes"));
    assert_eq!(purge("other", true).status.code(), Some(3));
    assert_eq!(retained(), listed, "neither attempt deleted anything");

    let purged = purge("v", true);
    assert_eq!(purged.status.code(), Some(0), "{}", String::from_utf8_lossy(&purged.stderr));
    assert!(String::from_utf8_lossy(&purged.stdout).contains("Deleted 2 embeddings"));
    assert_eq!(retained(), serde_json::json!([]));
}

#[test]
fn a_reader_that_has_gone_does_not_change_the_exit_code() {
    let gone = || std::io::pipe().unwrap().1;
    let tmp = tempdir().unwrap();
    let db_dir = tmp.path().join("db");
    seed_db(&db_dir);
    let run = |args: &[&std::ffi::OsStr]| {
        let out = cli().args(args).stdout(gone()).output().unwrap();
        (out.status.code(), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    let ok = (Some(0), String::new());
    for command in ["inspect", "check", "rebuild", "retained"] {
        assert_eq!(run(&[command.as_ref(), db_dir.as_ref()]), ok, "{command}");
    }
    let (backup, dump) = (tmp.path().join("backup"), tmp.path().join("dump.json"));
    assert_eq!(run(&["backup".as_ref(), db_dir.as_ref(), backup.as_ref()]), ok);
    assert_eq!(run(&["dump".as_ref(), db_dir.as_ref(), dump.as_ref()]), ok);
    assert_eq!(run(&["load".as_ref(), dump.as_ref(), tmp.path().join("loaded").as_ref()]), ok);

    // Nor does an error that nobody reads.
    let missing = tmp.path().join("missing");
    let status = cli().arg("inspect").arg(&missing).stdout(gone()).stderr(gone()).status().unwrap();
    assert_eq!(status.code(), Some(3));
    let status = cli().args(["purge", "db", "doc"]).stderr(gone()).status().unwrap();
    assert_eq!(status.code(), Some(2));
}
