//! What a single write changes, and what it leaves alone.

use std::sync::Arc;

use elmdb::protocol::Schema;
use elmdb::{
    BeforeCommitHook, CanonicalValue, Database, EntityTarget, ErrorCode, OpenOptions, TransactOptions, TypeMask,
    WatchPolicy, WireOp, encode_batch,
};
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
    let head = db.last_commit().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));

    let upsert = WireOp::Upsert { type_name: "Note".into(), external_id: "one".into(), fields: named(&one) };
    for op in [patch("one", &one), patch("one", &[]), upsert, unset("one", "absent")] {
        assert_eq!(db.execute_batch(&[op]).unwrap().commit_seq, None);
        assert_eq!(db.last_commit().unwrap(), head);
    }
    let after = db.get_row("one").unwrap().unwrap();
    assert_eq!((after.updated_at_ms, &after.fields), (before.updated_at_ms, &before.fields));
    assert!(db.watches_settled());

    // An invalid value is still refused, and one real change still counts.
    let invalid = db.execute_batch(&[patch("one", &[("score", text("high"))])]).unwrap_err();
    assert_eq!(invalid.code, ErrorCode::ValidationFailed);
    let mixed = [("body", text(&long)), ("mood", text("tense"))];
    assert_eq!(db.execute_batch(&[patch("one", &mixed)]).unwrap().commit_seq, Some(head + 1));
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

/// `one` references "a" and `kept` lists "a" and "b". Then "a" is destroyed, which leaves both dangling.
fn open_dangling() -> (TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let of = json!({ "type": "ref", "to": ["A"], "onDelete": "allowDangling" });
    let mut one = of.clone();
    one["optional"] = true.into();
    db.set_schema(
        &serde_json::from_value(json!({ "types": {
            "A": { "fields": {} },
            "Other": { "fields": {} },
            "L": { "fields": { "one": one, "kept": { "type": "list", "of": of, "optional": true } } },
        } }))
        .unwrap(),
    )
    .unwrap();
    let kept = CanonicalValue::Array(vec![text("a"), text("b")]);
    db.execute_batch(&[
        create("A", "a", &[]),
        create("A", "b", &[]),
        create("A", "c", &[]),
        create("L", "l", &[("one", text("a")), ("kept", kept)]),
    ])
    .unwrap();
    db.execute_batch(&[WireOp::Destroy { target: target("a") }]).unwrap();
    (dir, db)
}

fn list(ids: &[&str]) -> CanonicalValue {
    CanonicalValue::Array(ids.iter().map(|id| text(id)).collect())
}

#[test]
fn a_list_that_holds_a_dangling_reference_can_be_written_back() {
    // Another type can take the ID of the destroyed entity, one that the field cannot reference.
    for reused in [false, true] {
        let (_dir, db) = open_dangling();
        if reused {
            db.execute_batch(&[create("Other", "a", &[])]).unwrap();
        }
        let shown = || serde_json::to_value(db.get_row_resolved("l").unwrap().unwrap()).unwrap()["fields"].clone();
        let seq = db.stats().unwrap().commit_seq;
        db.execute_batch(&[patch("l", &[("one", text("a")), ("kept", list(&["a", "b"]))])]).unwrap();
        assert_eq!(db.stats().unwrap().commit_seq, seq, "the same values are no change");

        db.execute_batch(&[patch("l", &[("kept", list(&["c", "a", "b"]))])]).unwrap();
        assert_eq!(shown(), json!({ "one": "a", "kept": ["c", "a", "b"] }));
        assert!(db.check(None).unwrap().clean);

        // Only the field that holds the reference may keep it, and a new entity has none.
        let refused = |op: WireOp| db.execute_batch(&[op]).unwrap_err().code;
        assert_eq!(refused(patch("l", &[("kept", list(&["gone"]))])), ErrorCode::EntityNotFound);
        let expected = if reused { ErrorCode::ValidationFailed } else { ErrorCode::EntityNotFound };
        assert_eq!(refused(create("L", "new", &[("one", text("a"))])), expected);
        db.execute_batch(&[patch("l", &[("kept", list(&["b"]))])]).unwrap();
        assert!(db.execute_batch(&[patch("l", &[("kept", list(&["a", "b"]))])]).is_err());
    }
}

#[test]
fn a_dangling_reference_that_is_written_back_points_to_a_new_entity_with_its_id() {
    let (_dir, db) = open_dangling();
    db.execute_batch(&[create("A", "a", &[])]).unwrap();
    let write_back = || {
        db.execute_batch(&[patch("l", &[("one", text("a"))])]).unwrap();
        db.stats().unwrap().commit_seq
    };
    let dangling = db.stats().unwrap().commit_seq;
    let written = write_back();
    assert!(written > dangling, "the field now references the new entity");
    assert_eq!(write_back(), written, "the same reference again is no change");
    assert!(db.check(None).unwrap().clean);
}

/// A caller of one plain write has read nothing, so no change elsewhere can make it out of date.
#[test]
fn a_plain_write_waits_for_a_schema_change_of_another_handle() {
    let dir = tempfile::tempdir().unwrap();
    let open = || Database::open(dir.path(), OpenOptions::default()).unwrap();
    let (declares, writes) = (open(), open());
    declares.set_schema(&notes(false)).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..25 {
                let more = json!({ "types": { format!("P{i}"): { "fields": {} } } });
                declares.declare_schema(&serde_json::from_value(more).unwrap()).unwrap();
            }
            done.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let mut i = 0;
        while !done.load(std::sync::atomic::Ordering::SeqCst) {
            i += 1;
            writes.execute_batch(&[create("Note", &format!("n{i}"), &[("score", CanonicalValue::Int(1))])]).unwrap();
        }
    });
    assert!(writes.check(None).unwrap().clean);
}

#[test]
fn a_batch_reports_no_commit_unless_it_made_one() {
    let (dir, db) = open_notes();
    let score = |n| [("score", CanonicalValue::Int(n))];
    let made = db.execute_batch(&[create("Note", "a", &score(1))]).unwrap();
    assert_eq!((made.commit_seq, made.receipt.txnid > 0), (Some(db.last_commit().unwrap()), true));

    // The newest commit is another writer's, so it says nothing about this batch.
    let other = Database::open(dir.path(), OpenOptions { unsafe_test_no_sync: true, ..Default::default() }).unwrap();
    other.execute_batch(&[create("Note", "b", &score(1))]).unwrap();
    let same = [patch("a", &score(1))];
    let nothing = db.execute_batch(&same).unwrap();
    assert_eq!((nothing.commit_seq, nothing.receipt.txnid), (None, 0));
    let nothing = db.execute_wire_batch(&encode_batch(&same)).unwrap();
    assert_eq!((nothing.commit_seq, nothing.txnid), (None, 0));

    let joined = db.transact_scoped_receipt(TransactOptions::default(), || db.execute_batch(&[patch("a", &score(2))]));
    let joined = joined.unwrap();
    assert_eq!((joined.value.commit_seq, joined.seq), (None, Some(db.last_commit().unwrap())));
}

#[test]
fn a_nested_transaction_cannot_turn_the_hooks_off() {
    let (_dir, db) = open_notes();
    let off = || TransactOptions { run_before_commit: false, ..Default::default() };
    let nested = db.transact_scoped(TransactOptions::default(), || db.transact_scoped(off(), || Ok(())));
    assert_eq!(nested.unwrap_err().code, ErrorCode::InvalidArgument);
    db.transact_scoped(off(), || db.transact_scoped(TransactOptions::default(), || Ok(()))).unwrap();
}

/// A hook gets whole rows, which an update only loads if a hook is there to read them.
#[test]
fn a_hook_is_registered_outside_a_transaction_and_sees_the_values_it_left_alone() {
    let (_dir, db) = open_notes();
    let long = "x".repeat(20_000);
    db.execute_batch(&[create("Note", "a", &[("body", text(&long)), ("score", CanonicalValue::Int(1))])]).unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let hook = || {
        let seen = Arc::clone(&seen);
        BeforeCommitHook {
            wants: TypeMask::all(),
            callback: Arc::new(move |ctx| {
                for delta in ctx.entity_deltas() {
                    seen.lock().unwrap().push(delta.after.as_ref().unwrap().fields.len());
                }
                Ok(())
            }),
        }
    };
    let update = |n| [patch("a", &[("score", CanonicalValue::Int(n))])];
    let within = db.transact_scoped(TransactOptions::default(), || {
        db.execute_batch(&update(2))?;
        db.register_before_commit(hook())
    });
    assert_eq!(within.unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(db.get_row("a").unwrap().unwrap().fields["score"], CanonicalValue::Int(1));

    db.register_before_commit(hook()).unwrap();
    db.execute_batch(&update(3)).unwrap();
    assert_eq!(*seen.lock().unwrap(), [2]);
}
