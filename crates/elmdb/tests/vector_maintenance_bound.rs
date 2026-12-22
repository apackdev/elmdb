//! `drive_background_work(n)` handles at most `n` vectors per commit, also while it compacts the index.
use std::collections::BTreeMap;

use elmdb::protocol::*;
use elmdb::{CanonicalValue, Database, EntityTarget, ExecBudgets, OpenOptions, WireOp};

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

fn nearest(db: &Database, i: usize) -> String {
    let near = QueryScore::VectorNear { index: "emb".into(), vector: vector(i), top_k: 1 };
    let query = QuerySpec {
        source: QuerySource::Type { type_name: "Note".into(), include_trashed: false },
        steps: vec![QueryStep::Score { spec: near }],
        terminal: Some(QueryTerminal::Hits { fields: None, highlights: false }),
        explain: false,
    };
    match db.execute_query_spec(&query, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Hits { hits } => hits[0].id.clone(),
        other => panic!("expected hits, got {other:?}"),
    }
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
    while health(&db).1 > 0.0 {
        assert!(db.drive_background_work(20).unwrap());
        calls += 1;
        if calls == 10 {
            assert_eq!(nearest(&db, 500), "n500");
            db.close().unwrap();
            db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        }
    }
    assert_eq!(calls, live / 20 + 1, "a restart keeps the progress");
    assert_eq!(nearest(&db, 500), "n500");
    while db.drive_background_work(20).unwrap() {}
    let report = db.check(None).unwrap();
    assert!(report.clean, "{:?}", report.mismatches);
    assert_eq!(nearest(&db, 500), "n500");
}
