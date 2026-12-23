//! A page token stays valid while the answer it continues keeps its meaning: across writes and index
//! maintenance, but not across a change to the schema or a replacement of the data.
//!
//! Every token here comes from a page, so the schema's digest is already cached when the change
//! arrives. A digest that outlived its schema would accept the old token.

use elmdb::{
    CanonicalValue, Database, ErrorCode, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec, Schema, WireOp,
};
use serde_json::json;

fn schema() -> serde_json::Value {
    json!({
        "types": {"Doc": {
            "fields": {"title": {"type":"string"}, "body": {"type":"string","optional":true}},
            "indexes": {
                "by_title": {"kind":"value","fields":["title"]},
                "emb": {"kind":"vector","fields":["title"],"dims":4,"quantization":"f32"}
            }
        }},
        "relations": {"links": {"endpoints": [{"source":"Doc","target":"Doc"}]}}
    })
}

fn open(dir: &std::path::Path, schema: &serde_json::Value) -> Database {
    let db = Database::open(dir, OpenOptions::default()).unwrap();
    db.set_schema(&serde_json::from_value::<Schema>(schema.clone()).unwrap()).unwrap();
    for id in ["a", "b", "c"] {
        db.execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(id.into()),
            fields: vec![("title".into(), CanonicalValue::String(id.into()))],
        }])
        .unwrap();
    }
    db
}

/// One page of one ID, for a source that gives `ec1` tokens and one that gives `ec2` tokens.
fn page(db: &Database, by_ids: bool, token: Option<&str>) -> Result<(Vec<String>, String), ErrorCode> {
    let source = if by_ids { json!({"kind":"ids","ids":["a","b","c"]}) } else { json!({"kind":"allEntities"}) };
    let spec: QuerySpec = serde_json::from_value(json!({
        "source": source,
        "steps": [{"kind":"orderSlice","by":"externalId","dir":"asc","limit":1,"afterCursor":token}],
        "terminal": {"kind":"ids"}
    }))
    .unwrap();
    let answer = db.execute_query_spec(&spec, ExecBudgets::default()).map_err(|e| e.code)?;
    let QueryAnswerBody::Ids { ids } = answer.body else { panic!("ids") };
    Ok((ids, answer.next_cursor.unwrap()))
}

fn first_tokens(db: &Database) -> [String; 2] {
    [false, true].map(|by_ids| page(db, by_ids, None).unwrap().1)
}

fn assert_continues(db: &Database, tokens: &[String; 2], after: &str) {
    for (by_ids, token) in [false, true].into_iter().zip(tokens) {
        assert_eq!(page(db, by_ids, Some(token)).unwrap().0, ["b"], "after {after}");
    }
}

fn assert_refused(db: &Database, tokens: &[String; 2], after: &str) {
    for (by_ids, token) in [false, true].into_iter().zip(tokens) {
        assert_eq!(page(db, by_ids, Some(token)), Err(ErrorCode::InvalidArgument), "after {after}");
    }
}

#[test]
fn page_tokens_survive_writes_and_index_maintenance() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &schema());
    db.set_embeddings("emb", "a", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    db.drain_vector_pending("emb", 8).unwrap();
    let tokens = first_tokens(&db);
    db.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("z".into()),
        fields: vec![("title".into(), CanonicalValue::String("z".into()))],
    }])
    .unwrap();
    assert_continues(&db, &tokens, "a write");
    db.rebuild(None).unwrap();
    assert_continues(&db, &tokens, "a rebuild");
    db.compact_vector_index("emb").unwrap();
    assert_continues(&db, &tokens, "a vector compaction");
    drop(db);
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    assert_continues(&db, &tokens, "a reopen");
}

#[test]
fn page_tokens_end_when_the_schema_or_the_data_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir.path().join("live"), &schema());
    let mut tokens = first_tokens(&db);
    let mut ends = |db: &Database, change: &str| {
        assert_refused(db, &tokens, change);
        tokens = first_tokens(db);
        assert_continues(db, &tokens, change);
    };
    db.rename_field("Doc", "body", "text").unwrap();
    ends(&db, "a field rename");
    db.rename_type("Doc", "Page", false).unwrap();
    ends(&db, "a type rename");
    db.rename_relation("links", "refs").unwrap();
    ends(&db, "a relation rename");
    let declared = json!({"types":{"Page":{"fields":{"extra":{"type":"string","optional":true}}}}});
    db.declare_schema(&serde_json::from_value(declared).unwrap()).unwrap();
    ends(&db, "a declared field");
    db.set_schema(&serde_json::from_value(schema()).unwrap()).unwrap();
    ends(&db, "a new schema");

    let source = dir.path().join("source");
    drop(open(&source, &schema()));
    db.replace_with(&source).unwrap();
    ends(&db, "a replacement");
}
