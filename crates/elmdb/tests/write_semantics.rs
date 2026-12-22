//! What a single write changes, and what it leaves alone.

use elmdb::protocol::Schema;
use elmdb::{CanonicalValue, Database, EntityTarget, ErrorCode, OpenOptions, WatchPolicy, WireOp};
use serde_json::json;
use tempfile::TempDir;

/// `Note` accepts undeclared fields, `Strict` does not.
fn open_notes() -> (TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions { unsafe_test_no_sync: true, ..Default::default() }).unwrap();
    db.set_schema(&notes(true)).unwrap();
    (dir, db)
}

fn notes(additional_fields: bool) -> Schema {
    let fields = json!({ "body": { "type": "string", "optional": true }, "score": { "type": "number" } });
    serde_json::from_value(json!({ "types": {
        "Note": { "additionalFields": additional_fields, "fields": fields },
        "Strict": { "fields": fields }
    } }))
    .unwrap()
}

fn text(value: &str) -> CanonicalValue {
    CanonicalValue::String(value.into())
}

fn target(id: &str) -> EntityTarget {
    EntityTarget::ExternalId(id.into())
}

fn named(fields: &[(&str, CanonicalValue)]) -> Vec<(String, CanonicalValue)> {
    fields.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect()
}

fn create(type_name: &str, id: &str, fields: &[(&str, CanonicalValue)]) -> WireOp {
    WireOp::Create { type_name: type_name.into(), external_id: Some(id.into()), fields: named(fields) }
}

fn patch(id: &str, fields: &[(&str, CanonicalValue)]) -> WireOp {
    WireOp::Patch { target: target(id), fields: named(fields) }
}

fn unset(id: &str, field: &str) -> WireOp {
    WireOp::Unset { target: target(id), fields: vec![field.into()] }
}

#[test]
fn a_write_that_changes_nothing_records_nothing() {
    let (_dir, db) = open_notes();
    let long = "x".repeat(20_000);
    let one = [("body", text(&long)), ("score", CanonicalValue::Int(1)), ("mood", text("calm"))];
    db.execute_batch(&[create("Note", "one", &one)]).unwrap();
    let notes = serde_json::from_value(
        json!({ "source": { "kind": "type", "typeName": "Note" }, "terminal": { "kind": "rows" } }),
    )
    .unwrap();
    db.register_query_watch(&notes, WatchPolicy::default(), 0).unwrap();
    let before = db.get_row("one").unwrap().unwrap();
    let head = db.execute_batch(&[]).unwrap().commit_seq;
    std::thread::sleep(std::time::Duration::from_millis(5));

    let upsert = WireOp::Upsert { type_name: "Note".into(), external_id: "one".into(), fields: named(&one) };
    for op in [patch("one", &one), patch("one", &[]), upsert, unset("one", "absent")] {
        assert_eq!(db.execute_batch(&[op]).unwrap().commit_seq, head);
    }
    let after = db.get_row("one").unwrap().unwrap();
    assert_eq!((after.updated_at_ms, &after.fields), (before.updated_at_ms, &before.fields));
    assert!(db.watches_settled());

    // An invalid value is still refused, and one real change still counts.
    let invalid = db.execute_batch(&[patch("one", &[("score", text("high"))])]).unwrap_err();
    assert_eq!(invalid.code, ErrorCode::ValidationFailed);
    let mixed = [("body", text(&long)), ("mood", text("tense"))];
    assert_eq!(db.execute_batch(&[patch("one", &mixed)]).unwrap().commit_seq, head + 1);
    assert!(db.get_row("one").unwrap().unwrap().updated_at_ms > before.updated_at_ms);
    assert!(!db.watches_settled());
}

#[test]
fn unset_removes_an_undeclared_value_after_the_type_stops_accepting_them() {
    let (_dir, db) = open_notes();
    db.execute_batch(&[create("Note", "one", &[("score", CanonicalValue::Int(1)), ("mood", text("calm"))])]).unwrap();
    db.set_schema(&notes(false)).unwrap();
    db.execute_batch(&[unset("one", "mood")]).unwrap();
    assert!(!db.get_row("one").unwrap().unwrap().fields.contains_key("mood"));

    // With nothing left to remove, the name is as unknown as on any other type.
    assert_eq!(db.execute_batch(&[unset("one", "mood")]).unwrap_err().code, ErrorCode::UnknownField);
}

/// The rule that `OnDeletePolicy` and `WireOp::Link` document.
#[test]
fn a_ref_accepts_a_trashed_entity_and_protects_it_while_a_link_refuses_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions { unsafe_test_no_sync: true, ..Default::default() }).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Person": { "fields": {} },
            "Post": { "fields": { "author": { "type": "ref", "to": ["Person"], "onDelete": "restrict" } } }
        },
        "relations": { "likes": { "cardinality": "manyToMany" } }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let code = |op: WireOp| db.execute_batch(&[op]).unwrap_err().code;
    let link = || WireOp::Link {
        source: target("post"),
        rel_kind: "likes".into(),
        target: target("ann"),
        weight: None,
        info: None,
    };

    db.execute_batch(&[create("Person", "ann", &[]), WireOp::Trash { target: target("ann") }]).unwrap();
    db.execute_batch(&[create("Post", "post", &[("author", text("ann"))])]).unwrap();
    assert_eq!(code(link()), ErrorCode::EntityTrashed);

    db.execute_batch(&[WireOp::Trash { target: target("post") }]).unwrap();
    assert_eq!(code(WireOp::Destroy { target: target("ann") }), ErrorCode::Referenced);
}
