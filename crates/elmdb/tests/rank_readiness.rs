//! A rank index answers with settled scores or with INDEX_NOT_READY, never with scores nobody computed.
use std::collections::BTreeMap;

use elmdb::protocol::*;
use elmdb::{
    CanonicalValue, Database, DrainDueWatch, EntityTarget, ErrorCode, ExecBudgets, OpenOptions, WatchPolicy, WireOp,
};

fn schema(ranked: bool) -> Schema {
    let mut doc = TypeDefinition::default();
    doc.fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    if ranked {
        doc.indexes.insert("docRank".into(), IndexDefinition::Rank { relations: vec!["refs".into()], weighted: false });
    }
    Schema {
        types: BTreeMap::from([("Doc".into(), doc)]),
        relations: BTreeMap::from([(
            "refs".into(),
            RelationDefinition { cardinality: ProtocolCardinality::ManyToMany, ..Default::default() },
        )]),
        dollar_schema: None,
    }
}

fn create(id: &str) -> WireOp {
    WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some(id.into()),
        fields: vec![("body".into(), CanonicalValue::String("text".into()))],
    }
}

/// Adds leaves that each link to the document `hub`, which therefore ranks first.
fn add_leaves(db: &Database, leaves: std::ops::Range<usize>) {
    let mut ops: Vec<WireOp> = leaves.clone().map(|i| create(&format!("leaf{i}"))).collect();
    ops.extend(leaves.map(|i| WireOp::Link {
        source: EntityTarget::ExternalId(format!("leaf{i}")),
        rel_kind: "refs".into(),
        target: EntityTarget::ExternalId("hub".into()),
        weight: None,
        info: None,
    }));
    db.execute_batch(&ops).unwrap();
}

fn write_star(db: &Database, leaves: usize) {
    db.execute_batch(&[create("hub")]).unwrap();
    add_leaves(db, 0..leaves);
}

fn ranking() -> QuerySpec {
    QuerySpec {
        source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
        steps: vec![QueryStep::Score { spec: QueryScore::RankIndex { index: "docRank".into() } }],
        terminal: Some(QueryTerminal::Hits { fields: None, highlights: false }),
        explain: false,
    }
}

/// The ranking, or `None` when the index says that it is not ready.
fn scores(db: &Database) -> Option<Vec<(String, f64)>> {
    scores_of(db, &ranking())
}

fn scores_of(db: &Database, query: &QuerySpec) -> Option<Vec<(String, f64)>> {
    match db.execute_query_spec(query, ExecBudgets::default()) {
        Ok(QueryAnswer { body: QueryAnswerBody::Hits { hits }, .. }) => {
            Some(hits.into_iter().map(|h| (h.id, h.score)).collect())
        }
        Ok(other) => panic!("expected hits, got {other:?}"),
        Err(err) => {
            assert_eq!(err.code, ErrorCode::IndexNotReady, "{err:?}");
            None
        }
    }
}

fn assert_star_ranking(db: &Database, leaves: usize) {
    let got = scores(db).expect("a settled index answers");
    assert_eq!(got.len(), leaves + 1);
    let hub = 0.15 + 0.85 * 0.15 * leaves as f64;
    for (id, score) in &got {
        let expected = if id == "hub" { hub } else { 0.15 };
        assert!((score - expected).abs() < 1e-3, "{id} scores {score}, not {expected}");
    }
    assert_eq!(got[0].0, "hub");
}

fn state(db: &Database) -> String {
    db.index_status().unwrap().into_iter().find(|s| s.name == "docRank").unwrap().state
}

#[test]
fn a_rank_index_answers_only_after_a_drain_has_settled_it() {
    for index_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        db.set_schema(&schema(index_first)).unwrap();
        if index_first {
            assert_eq!(scores(&db), Some(vec![]), "nothing to rank is a correct answer");
        }
        write_star(&db, 40);
        db.set_schema(&schema(true)).unwrap();
        // Without maintenance the answer stays an error, also after more writes and a restart.
        assert_eq!(scores(&db), None);
        assert_eq!(state(&db), "building");
        add_leaves(&db, 40..60);
        assert_eq!(scores(&db), None);
        assert!(db.drive_background_work(1).unwrap());
        assert_eq!(scores(&db), None, "one push cannot settle 61 documents");
        db.close().unwrap();
        db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        assert_eq!(scores(&db), None);

        let mut steps = 0;
        while db.drive_background_work(16).unwrap() {
            steps += 1;
            assert!(steps < 1_000, "never settles");
        }
        assert_eq!(state(&db), "ready");
        assert_star_ranking(&db, 60);
        assert!(db.check(None).unwrap().is_clean());

        // Once ready it stays ready, and later writes show up after the next drain.
        add_leaves(&db, 60..80);
        assert!(scores(&db).is_some());
        db.flush().unwrap();
        assert_star_ranking(&db, 80);
    }
}

#[test]
fn a_filtered_ranking_waits_for_the_first_drain_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&schema(true)).unwrap();
    write_star(&db, 20);
    let mut query = ranking();
    let every = QueryFilter::Eq { field: "body".into(), value: serde_json::json!("text") };
    query.steps.insert(0, QueryStep::Filter { expr: every });
    assert_eq!(scores_of(&db, &query), None);
    db.flush().unwrap();
    assert_eq!(scores_of(&db, &query).unwrap().len(), 21);
}

#[test]
fn flush_and_rebuild_settle_a_new_rank_index() {
    for rebuild in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        db.set_schema(&schema(true)).unwrap();
        write_star(&db, 20);
        if rebuild {
            db.rebuild(Some("docRank")).unwrap();
        } else {
            db.flush().unwrap();
        }
        assert_star_ranking(&db, 20);
    }
}

#[test]
fn an_index_emptied_before_its_first_drain_becomes_ready() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&schema(true)).unwrap();
    write_star(&db, 1);
    let gone: Vec<WireOp> =
        ["hub", "leaf0"].map(|id| WireOp::Destroy { target: EntityTarget::ExternalId(id.into()) }).into();
    db.execute_batch(&gone).unwrap();
    db.drive_background_work(10).unwrap();
    assert_eq!(state(&db), "ready");
    assert_eq!(scores(&db), Some(vec![]));
}

#[test]
fn an_index_that_was_ready_stays_so_when_all_its_documents_are_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&schema(true)).unwrap();
    write_star(&db, 1);
    db.flush().unwrap();
    let gone: Vec<WireOp> =
        ["hub", "leaf0"].map(|id| WireOp::Destroy { target: EntityTarget::ExternalId(id.into()) }).into();
    db.execute_batch(&gone).unwrap();
    assert_eq!(scores(&db), Some(vec![]));
    db.flush().unwrap();
    db.close().unwrap();
    db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    write_star(&db, 3);
    assert_eq!(state(&db), "ready");
    assert!(scores(&db).unwrap().iter().all(|(_, score)| *score == 0.0), "new documents score zero until a drain");
    assert!(db.check(None).unwrap().is_clean());
    db.flush().unwrap();
    assert_star_ranking(&db, 3);
}

#[test]
fn a_watch_on_a_rank_index_recovers_when_the_index_settles() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&schema(true)).unwrap();
    let now = 1_000;
    let (watch, _) = db.register_query_watch(&ranking(), WatchPolicy::default(), now).unwrap();
    write_star(&db, 10);
    let mut errors = 0;
    let mut last = None;
    for tick in 1..200 {
        match db.drain_due_watch(now + tick * 1_000, 0, None) {
            DrainDueWatch::Ran { watch_id, answer, .. } => {
                assert_eq!(watch_id, watch);
                last = Some(answer);
            }
            DrainDueWatch::WatchError { error, .. } => {
                assert_eq!(error.code, ErrorCode::IndexNotReady);
                errors += 1;
            }
            _ if tick > 5 => drop(db.drive_background_work(1_000).unwrap()),
            _ => {}
        }
    }
    let Some(CanonicalQueryAnswer { body: CanonicalQueryAnswerBody::Hits { hits }, .. }) = last else {
        panic!("the watch never delivered a ranking after {errors} errors")
    };
    assert_eq!((hits.len(), hits[0].id.as_str()), (11, "hub"));
    assert!(errors > 0, "the first run after the writes had no scores to deliver");
}
