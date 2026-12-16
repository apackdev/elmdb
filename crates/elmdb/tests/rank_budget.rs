//! Check stored PageRank against a fresh graph calculation after incremental
//! work, closing/reopening the database and rebuilding the index.
mod support;

use elmdb::protocol::{QueryAnswerBody, QueryStep};
use elmdb::{Database, EntityTarget, ExecBudgets, OpenOptions, WireOp};
use elmdb_projections::rank::DEFAULT_TOLERANCE;
use std::collections::BTreeMap;
use support::Fixture;

fn verify(fixture: &Fixture) {
    let db = &fixture.db;
    assert!(db.check(Some("docRank")).unwrap().is_clean());
    assert_eq!(db.stats().unwrap().rank_residual_l1, 0.0);
    assert!(!db.drive_background_work(1).unwrap());

    let mut indexed = fixture.graph_read("ranked");
    indexed.steps.truncate(1);
    let QueryAnswerBody::Hits { hits } = db.execute_query_spec(&indexed, ExecBudgets::default()).unwrap().body else {
        panic!("expected ranked hits")
    };
    let total: f64 = hits.iter().map(|h| h.score).sum();
    let scores: BTreeMap<_, _> = hits.into_iter().map(|h| (h.id, h.score / total)).collect();
    assert_eq!(scores.len(), fixture.rows);

    let mut reference = fixture.graph_read("rank");
    let QueryStep::GraphPpr { iterations, tolerance, .. } = &mut reference.steps[0] else { unreachable!() };
    *iterations = 250;
    *tolerance = 1e-13;
    let QueryAnswerBody::GraphPpr { scores: exact, converged, .. } =
        db.execute_query_spec(&reference, ExecBudgets::default()).unwrap().body
    else {
        panic!("expected graph scores")
    };
    assert!(converged);
    assert_eq!(exact.len(), fixture.rows);
    let l1: f64 = exact.iter().map(|h| (h.score - scores[&h.id]).abs()).sum();
    assert!(l1 <= DEFAULT_TOLERANCE, "normalized L1 error {l1}");
}

#[test]
fn rank_budget_survives_background_progress_restart_and_rebuild() {
    let n = 256;
    for graph in [Fixture::ranked_graph, Fixture::ranked_hub_graph, Fixture::ranked_clustered_graph] {
        let mut f = graph(n, 5);
        let source = EntityTarget::ExternalId("Doc-00000000".into());
        let target = EntityTarget::ExternalId(format!("Doc-{:08}", n / 2));
        let unlink =
            WireOp::Unlink { source: source.clone(), rel_kind: Some("refs".into()), target: Some(target.clone()) };
        f.db.execute_batch(std::slice::from_ref(&unlink)).unwrap();
        f.db.flush().unwrap();
        f.db.execute_batch(&[WireOp::Link { source, rel_kind: "refs".into(), target, weight: None, info: None }])
            .unwrap();
        assert!(f.db.drive_background_work(1).unwrap());
        assert!(f.db.check(Some("docRank")).unwrap().is_clean());
        f.db.close().unwrap();
        f.db = Database::open(f.directory.path(), OpenOptions::default()).unwrap();
        let mut chunks = 0;
        while f.db.drive_background_work(256).unwrap() {
            chunks += 1;
            assert!(chunks < 100, "rank work failed to converge");
        }
        eprintln!("bounded background work completed in {chunks} chunks");
        verify(&f);
        f.db.execute_batch(&[unlink]).unwrap();
        f.db.flush().unwrap();
        verify(&f);
        f.db.rebuild(Some("docRank")).unwrap();
        f.db.flush().unwrap();
        verify(&f);
    }
}
