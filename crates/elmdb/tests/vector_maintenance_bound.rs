//! `drive_background_work(n)` handles at most `n` vectors per commit, also while it compacts the index.
use std::collections::BTreeMap;

use elmdb::protocol::*;
use elmdb::{CanonicalValue, Database, EntityTarget, ErrorCode, ExecBudgets, OpenOptions, WatchPolicy, WireOp};

const NOTES: usize = 1_100;

fn schema() -> Schema {
    let mut note = TypeDefinition::default();
    note.fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    let emb = serde_json::json!({"kind": "vector", "fields": ["body"], "dims": 4});
    note.indexes.insert("emb".into(), serde_json::from_value(emb).unwrap());
    Schema { types: BTreeMap::from([("Note".into(), note)]), relations: BTreeMap::new(), dollar_schema: None }
}

fn vector(i: usize) -> Vec<f32> {
    let angle = i as f32 * 0.37;
    vec![angle.sin(), angle.cos(), (angle * 1.7).sin(), (angle * 0.3).cos()]
}

fn add_notes(db: &Database, notes: std::ops::Range<usize>) {
    let ids: Vec<String> = notes.clone().map(|i| format!("n{i}")).collect();
    let ops: Vec<WireOp> = ids
        .iter()
        .map(|id| WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(id.clone()),
            fields: vec![("body".into(), CanonicalValue::String(id.clone()))],
        })
        .collect();
    db.execute_batch(&ops).unwrap();
    let vectors: Vec<[Vec<f32>; 1]> = notes.map(|i| [vector(i)]).collect();
    let entries: Vec<(&str, &str, &[Vec<f32>])> =
        ids.iter().zip(&vectors).map(|(id, v)| ("emb", id.as_str(), &v[..])).collect();
    db.set_embeddings_batch(&entries).unwrap();
}

/// Pending vectors, and the share of dead nodes in the graph that searches use.
fn health(db: &Database) -> (u64, f64) {
    let status = db.index_status().unwrap().remove(0);
    (status.pending_count.unwrap(), status.tombstone_ratio.unwrap())
}

fn near(i: usize) -> QuerySpec {
    let near = QueryScore::VectorNear { index: "emb".into(), vector: vector(i), top_k: 1 };
    QuerySpec {
        source: QuerySource::Type { type_name: "Note".into(), include_trashed: false },
        steps: vec![QueryStep::Score { spec: near }],
        terminal: Some(QueryTerminal::Hits { fields: None, highlights: false }),
        explain: false,
    }
}

fn nearest(db: &Database, i: usize) -> String {
    match db.execute_query_spec(&near(i), ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Hits { hits } => hits[0].id.clone(),
        other => panic!("expected hits, got {other:?}"),
    }
}

fn now_ms() -> u64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64
}

fn is_due(db: &Database) -> bool {
    // Long after the least time between two runs of a watch.
    db.next_due_watch(now_ms() + 60_000, 0).watch_id.is_some()
}

#[test]
fn background_work_drains_and_compacts_vectors_within_its_bound() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&schema()).unwrap();
    add_notes(&db, 0..NOTES);
    for max in [1, 7] {
        let before = health(&db).0;
        assert!(db.drive_background_work(max).unwrap());
        assert_eq!(health(&db).0, before - max as u64);
    }
    db.flush().unwrap();

    let removed: Vec<WireOp> = (0..NOTES)
        .filter(|i| i % 3 == 0)
        .map(|i| WireOp::Destroy { target: EntityTarget::ExternalId(format!("n{i}")) })
        .collect();
    let live = NOTES - removed.len();
    db.execute_batch(&removed).unwrap();
    assert!(health(&db).1 > 0.25);

    // 20 vectors per call. The dead nodes stay until all live vectors are in the new graph.
    let mut calls = 0;
    let watch = |db: &Database| db.register_query_watch(&near(500), WatchPolicy::default(), now_ms()).unwrap();
    let _ = watch(&db);
    while health(&db).1 > 0.0 {
        assert!(!is_due(&db), "searches still use the old graph after {calls} calls");
        assert!(db.drive_background_work(20).unwrap());
        calls += 1;
        if calls == 10 {
            assert_eq!(nearest(&db, 500), "n500");
            assert!(!is_due(&db));
            db.close().unwrap();
            db = Database::open(dir.path(), OpenOptions::default()).unwrap();
            let _ = watch(&db);
        }
    }
    assert!(is_due(&db), "searches use the new graph");
    assert_eq!(calls, live / 20 + 1, "a restart keeps the progress");
    assert_eq!(nearest(&db, 500), "n500");
    while db.drive_background_work(20).unwrap() {}
    let report = db.check(None).unwrap();
    assert!(report.clean, "{:?}", report.mismatches);
    assert_eq!(nearest(&db, 500), "n500");
}

#[test]
fn an_index_is_named_by_its_type_even_if_either_name_has_a_dot() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let mut shared = schema();
    let mut note = shared.types.remove("Note").unwrap();
    let emb = note.indexes["emb"].clone();
    note.indexes.insert("v1.emb".into(), emb);
    for name in ["Note", "app.Doc", "app"] {
        shared.types.insert(name.into(), note.clone());
    }
    db.set_schema(&shared).unwrap();
    let create = |ty: &str| WireOp::Create {
        type_name: ty.into(),
        external_id: Some(ty.to_lowercase()),
        fields: vec![("body".into(), CanonicalValue::String("text".into()))],
    };
    db.execute_batch(&[create("Note"), create("app.Doc"), create("app")]).unwrap();
    for (ty, id) in [("Note", "note"), ("app.Doc", "app.doc"), ("app", "app")] {
        for index in ["emb", "v1.emb"] {
            let name = format!("{ty}.{index}");
            db.set_embeddings(&name, id, &[vector(1)]).unwrap();
            assert_eq!(db.drain_vector_pending(&name, 8).unwrap(), 1, "{name}");
            db.compact_vector_index(&name).unwrap();
            db.rebuild(Some(&name)).unwrap();
            assert!(db.check(Some(&name)).unwrap().clean, "{name}");
        }
    }
    for unknown in ["app.Do.emb", "app.Doc", "Doc.emb", "app.Doc.", "Nope.emb", "app.Doc.emb.x"] {
        assert_eq!(db.rebuild(Some(unknown)).unwrap_err().code, ErrorCode::UnknownIndex, "{unknown}");
        let refused = db.set_embeddings(unknown, "note", &[vector(1)]).unwrap_err();
        assert_eq!(refused.code, ErrorCode::UnknownIndex, "{unknown}");
    }
    let refused = db.set_embeddings("app.Doc.emb", "note", &[vector(1)]).unwrap_err();
    assert_eq!(refused.code, ErrorCode::EndpointMismatch);
    assert!(refused.message.contains("'Note'") && refused.message.contains("'app.Doc'"), "{}", refused.message);
    assert!(db.check(None).unwrap().clean);
}

/// The type may end before or after a dot of the name.
#[test]
fn an_index_name_that_names_two_in_full_is_refused_with_advice_that_works() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let mut shared = schema();
    let mut note = shared.types.remove("Note").unwrap();
    shared.types.insert("app.Doc".into(), note.clone());
    let emb = note.indexes.remove("emb").unwrap();
    note.indexes.insert("Doc.emb".into(), emb);
    shared.types.insert("app".into(), note);
    db.set_schema(&shared).unwrap();
    let refused = db.compact_vector_index("app.Doc.emb").unwrap_err();
    assert_eq!(refused.code, ErrorCode::InvalidArgument);
    for part in ["index 'Doc.emb' of type 'app'", "index 'emb' of type 'app.Doc'", "use the index name alone"] {
        assert!(refused.message.contains(part), "{part}: {}", refused.message);
    }
    for alone in ["Doc.emb", "emb"] {
        db.compact_vector_index(alone).unwrap();
    }
}

#[test]
fn vector_maintenance_asks_for_the_type_when_two_types_share_an_index_name() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let mut shared = schema();
    shared.types.insert("Memo".into(), shared.types["Note"].clone());
    db.set_schema(&shared).unwrap();
    let create = |ty: &str, id: &str| WireOp::Create {
        type_name: ty.into(),
        external_id: Some(id.into()),
        fields: vec![("body".into(), CanonicalValue::String(id.into()))],
    };
    db.execute_batch(&[create("Note", "n"), create("Memo", "m")]).unwrap();
    db.set_embeddings_batch(&[("Note.emb", "n", &[vector(1)][..]), ("Memo.emb", "m", &[vector(2)][..])]).unwrap();

    for refused in [db.drain_vector_pending("emb", 8).map(|_| ()), db.compact_vector_index("emb")] {
        let error = refused.unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        assert!(error.message.contains("Memo.emb") && error.message.contains("Note.emb"), "{}", error.message);
    }
    for name in ["Memo.emb", "Note.emb"] {
        assert_eq!(db.drain_vector_pending(name, 8).unwrap(), 1, "{name}");
        db.compact_vector_index(name).unwrap();
    }
    assert!(db.index_status().unwrap().iter().all(|index| index.pending_count == Some(0)));
}
