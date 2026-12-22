//! A rank index through changes of links: what one costs, and whether scores stay right.

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use elmdb_engine::{EdgeDelta, Engine, EntityKey, PackedEdge, RawSchema, RelKey, lookup_ext_id_in_txn};
use elmdb_projections::rank::{self, RankSpec};
use elmdb_projections::{BuildPolicy, ProjectionRegistry};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{DbFlags, KvMut, KvRead};
use elmdb_wire::{EntityTarget, WireOp};
use support::Counted;

fn schema(ranked: bool, weighted: bool) -> RawSchema {
    let indexes = if ranked {
        serde_json::json!({"rank": {"kind": "rank", "relations": ["refs", "cites"], "weighted": weighted}})
    } else {
        serde_json::json!({})
    };
    serde_json::from_value(serde_json::json!({
        "types": {"Doc": {"fields": {}, "indexes": indexes}},
        "relations": {
            "refs": {"cardinality": "manyToMany", "weighted": true},
            "cites": {"cardinality": "manyToMany", "weighted": true},
        },
    }))
    .unwrap()
}

fn id(name: &str) -> EntityTarget {
    EntityTarget::ExternalId(name.into())
}

fn create(name: &str) -> WireOp {
    WireOp::Create { type_name: "Doc".into(), external_id: Some(name.into()), fields: vec![] }
}

fn link(source: &str, rel_kind: &str, target: &str, weight: f64) -> WireOp {
    WireOp::Link {
        source: id(source),
        rel_kind: rel_kind.into(),
        target: id(target),
        weight: Some(weight.to_bits()),
        info: None,
    }
}

#[test]
fn a_link_costs_the_same_however_many_links_its_source_has() {
    let mut costs = Vec::new();
    for degree in [32, 1_000, 5_000] {
        // The engine keeps the links. The rank index is a tree of its own, so that its operations can be counted.
        let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
        engine.set_schema(&schema(false, true)).unwrap();
        let mut ops = vec![create("hub"), create("new")];
        ops.extend((0..degree).map(|i| create(&format!("d{i}"))));
        ops.extend((0..degree).map(|i| link("hub", "refs", &format!("d{i}"), 1.0 + (i % 5) as f64)));
        engine.execute_batch(&ops).unwrap();
        let type_id = engine.schema().type_by_name("Doc").unwrap().id;
        let kind = engine.schema().relation_by_name("refs").unwrap().id;
        let relations = [kind];
        for weighted in [false, true] {
            let spec = RankSpec { type_id, relations: &relations, weighted };
            engine
                .run_maintenance_write(|txn, _, dbs| {
                    let db = txn.open_subdb(&format!("rank {weighted}"), DbFlags::DEFAULT)?;
                    rank::rebuild_in_txn(txn, dbs, db, type_id, &relations, weighted, true)
                })
                .unwrap();
            engine.execute_batch(&[link("hub", "refs", "new", 2.0)]).unwrap();
            engine
                .run_maintenance_write(|txn, _, dbs| {
                    let db = txn.open_subdb(&format!("rank {weighted}"), DbFlags::DEFAULT)?;
                    let key = |txn: &_, name| lookup_ext_id_in_txn(txn, dbs, name).map(Option::unwrap);
                    let (src, dst) = (key(txn, "hub")?, key(txn, "new")?);
                    let edge =
                        |weight| PackedEdge { key: RelKey(1), kind, src, dst, weight, created_at_ms: 0, info: None };
                    let added = EdgeDelta { key: RelKey(1), kind, before: None, after: Some(edge(2.0)) };
                    let before = rank::rank_of(txn, db, src)?.unwrap();
                    let mut counted = Counted::new(txn);
                    rank::apply_deltas(&mut counted, dbs, db, spec, &[], &[added])?;
                    let counts = counted.counts;
                    let writes = counts.puts.get() + counts.dels.get();
                    println!("degree {degree}, weighted {weighted}: {counts:?}");
                    costs.push((counts.gets.get(), counts.scans.get(), writes));
                    let after = rank::rank_of(txn, db, src)?.unwrap();
                    assert!((after / before - 1.0).abs() <= 1.0 / 16.0, "the score may change only a little");
                    let index = elmdb_engine::IndexId(1);
                    let found = rank::check_rank(txn, dbs, Some(db), index, "rank", spec)?;
                    assert!(found.is_empty(), "{found:?}");
                    Ok(())
                })
                .unwrap();
            engine
                .execute_batch(&[WireOp::Unlink {
                    source: id("hub"),
                    rel_kind: Some("refs".into()),
                    target: Some(id("new")),
                }])
                .unwrap();
        }
    }
    for (gets, scans, writes) in costs {
        assert!(gets <= 10 && scans <= 2 && writes <= 10, "{gets} gets, {scans} cursor steps, {writes} writes");
    }
}

struct Ranked {
    engine: Engine<SimKvStore, SimClock>,
    registry: Arc<ProjectionRegistry<SimKvStore>>,
}

impl Ranked {
    fn new(weighted: bool) -> Self {
        let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let store = SimKvStore::new(SimKvConfig::default());
        let engine = Engine::open_with_projections(store, SimClock::new(1), Arc::clone(&registry) as _).unwrap();
        engine.set_schema(&schema(true, weighted)).unwrap();
        Self { engine, registry }
    }

    fn assert_clean(&self, context: &str) {
        let report = self.registry.check(&self.engine, None).unwrap();
        assert!(report.mismatches.is_empty(), "{context}: {:?}", report.mismatches);
    }

    fn scores(&self) -> BTreeMap<EntityKey, f64> {
        let index = self.engine.schema().indexes[0].id;
        rank::flush_rank(&self.engine, index).unwrap();
        let ranked = self.engine.with_read_pinned(|txn, schema| {
            let db = txn.open_subdb_existing(&schema.indexes[0].tree_name(), DbFlags::DEFAULT)?.unwrap();
            rank::scan_ranked(txn, db, false, None)
        });
        ranked.unwrap().into_iter().collect()
    }
}

#[test]
fn links_added_without_maintenance_do_not_inflate_the_score_of_their_source() {
    let index = Ranked::new(false);
    let mut ops: Vec<WireOp> = (0..700).map(|i| create(&format!("d{i}"))).collect();
    ops.extend((1..100).map(|i| link("d0", "refs", &format!("d{i}"), 1.0)));
    index.engine.execute_batch(&ops).unwrap();
    index.scores();
    // Nothing links to d0, so that its score stays at what every document starts from.
    let score = || {
        let found = index.engine.with_read_pinned(|txn, schema| {
            let db = txn.open_subdb_existing(&schema.indexes[0].tree_name(), DbFlags::DEFAULT)?.unwrap();
            let dbs = &index.engine.dbs();
            rank::rank_of(txn, db, lookup_ext_id_in_txn(txn, dbs, "d0")?.unwrap())
        });
        found.unwrap().unwrap()
    };
    assert!((score() - 0.15).abs() < 1e-4);
    for i in 100..700 {
        index.engine.execute_batch(&[link("d0", "refs", &format!("d{i}"), 1.0)]).unwrap();
        assert!((score() / 0.15 - 1.0).abs() <= 0.07, "score {} after link {i}", score());
    }
    index.assert_clean("600 links later");
    for i in 100..690 {
        let op = WireOp::Unlink { source: id("d0"), rel_kind: Some("refs".into()), target: Some(id(&format!("d{i}"))) };
        index.engine.execute_batch(&[op]).unwrap();
        assert!((score() / 0.15 - 1.0).abs() <= 0.07, "score {} after removing link {i}", score());
    }
    index.assert_clean("590 links fewer");
}

#[test]
fn an_out_weight_stays_right_after_most_of_it_is_gone() {
    // Each link weighs about half of the one before it, so that taking them away halves the sum again and again.
    let weight = |i: i32| 2f64.powi(40 - i) / 3.0 + 0.1;
    let unlink =
        |i| WireOp::Unlink { source: id("hub"), rel_kind: Some("refs".into()), target: Some(id(&format!("d{i}"))) };
    for scored in [false, true] {
        let index = Ranked::new(true);
        let mut ops = vec![create("hub"), create("huge")];
        ops.extend((0..40).map(|i| create(&format!("d{i}"))));
        ops.extend((0..40).map(|i| link("hub", "refs", &format!("d{i}"), weight(i))));
        index.engine.execute_batch(&ops).unwrap();
        if scored {
            index.scores();
        }
        for i in 0..40 {
            index.engine.execute_batch(&[unlink(i)]).unwrap();
            index.assert_clean(&format!("scored {scored}, without link {i}"));
            if scored && i % 3 == 0 {
                index.scores();
                index.assert_clean(&format!("scored {scored}, drained without link {i}"));
            }
        }
        // One link so large that nothing is left of the others in the sum, and a sum too large for a number.
        for huge in [1e300, f64::MAX] {
            index.engine.execute_batch(&[link("hub", "refs", "d1", 0.3), link("hub", "refs", "d2", huge)]).unwrap();
            index.assert_clean(&format!("scored {scored}, with {huge}"));
            index.engine.execute_batch(&[link("hub", "refs", "huge", huge / 4.0)]).unwrap();
            index.assert_clean(&format!("scored {scored}, with {huge} and a quarter"));
            for gone in ["huge", "d2"] {
                let op = WireOp::Unlink { source: id("hub"), rel_kind: Some("refs".into()), target: Some(id(gone)) };
                index.engine.execute_batch(&[op]).unwrap();
                index.assert_clean(&format!("scored {scored}, with {huge} and without {gone}"));
            }
            index.engine.execute_batch(&[unlink(1)]).unwrap();
            index.assert_clean(&format!("scored {scored}, without any link"));
        }
    }
}

#[test]
fn scores_stay_right_through_random_changes_around_a_hub() {
    for weighted in [false, true] {
        let mut rng = SimRng::seeded(31);
        let index = Ranked::new(weighted);
        let doc = |i: usize| format!("d{i}");
        let mut ops: Vec<WireOp> = (0..150).map(|i| create(&doc(i))).collect();
        // d0 and d1 link to most others, so a single change is small for them. The rest have few links.
        for i in 0..120 {
            ops.push(link("d0", "refs", &doc(i), 1.0 + (i % 7) as f64));
            ops.push(link("d1", if i % 2 == 0 { "refs" } else { "cites" }, &doc(149 - i), 1.0));
            ops.push(link(&doc(i), "cites", &doc((i * 7 + 1) % 150), 0.5));
        }
        index.engine.execute_batch(&ops).unwrap();
        index.scores();
        let mut trashed = Vec::new();
        let mut applied = 0;
        for round in 0..250 {
            let mut ops = Vec::new();
            for _ in 0..1 + rng.gen_range(3) {
                let source = doc(if rng.gen_range(3) == 0 { rng.gen_range(150) } else { rng.gen_range(2) });
                let target = doc(rng.gen_range(150));
                let kind = if rng.gen_range(2) == 0 { "refs" } else { "cites" };
                let weight = [0.0, 1e-3, 1.0, 2.5, 60.0, 1e6][rng.gen_range(6)];
                if trashed.contains(&source) || trashed.contains(&target) {
                    continue;
                }
                match rng.gen_range(10) {
                    0..=5 => ops.push(link(&source, kind, &target, weight)),
                    6 | 7 => ops.push(WireOp::Unlink {
                        source: id(&source),
                        rel_kind: Some(kind.into()),
                        target: Some(id(&target)),
                    }),
                    8 => {
                        ops.push(WireOp::Trash { target: id(&target) });
                        trashed.push(target);
                    }
                    _ => {
                        if let Some(back) = trashed.pop() {
                            ops.push(WireOp::Restore { target: id(&back) });
                            // The link counts once, although both it and its target are new to the index.
                            ops.push(link("d0", "refs", &back, 3.0));
                        }
                    }
                }
            }
            // An op may not apply, such as removing a link that is not there.
            applied += usize::from(index.engine.execute_batch(&ops).is_ok());
            index.assert_clean(&format!("weighted {weighted}, round {round}"));
            if round % 25 == 24 {
                let kept = index.scores();
                index.assert_clean(&format!("weighted {weighted}, drained in round {round}"));
                index.registry.rebuild(&index.engine, None).unwrap();
                let fresh = index.scores();
                assert_eq!(kept.len(), fresh.len());
                let total: f64 = fresh.values().sum();
                let apart: f64 = kept.iter().map(|(key, score)| (score - fresh[key]).abs()).sum();
                assert!(apart / total < 2e-5, "weighted {weighted}, round {round}: {apart} of {total}");
            }
        }
        assert!(applied > 150, "only {applied} batches applied");
    }
}
