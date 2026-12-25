use std::collections::BTreeMap;
use std::sync::Arc;

use elmdb_engine::{
    Cardinality, Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType,
};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{KvRead, StorageError};
use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};

use super::*;
use crate::{BuildPolicy, ProjectionRegistry};

fn save_legacy<W: KvMut>(txn: &mut W, db: SubDbHandle, key: EntityKey, node: RankNode, epsilon: f64) -> Result<()> {
    let old = load_node(txn, db, key)?;
    let mut budget = RankBudget::new(RankMeta::default());
    budget.layout = RankLayout::Legacy;
    save_node(txn, db, key, old, node, epsilon, &mut budget)
}

fn dirty_key(key: EntityKey) -> [u8; 9] {
    let mut bytes = [TAG_DIRTY; 9];
    bytes[1..].copy_from_slice(&key.to_be_bytes());
    bytes
}

fn bucketed(key: EntityKey, r: f64) -> DirtyKey {
    DirtyKey::new(RankLayout::Bucketed, key, r)
}

#[test]
fn converge_in_memory_enforces_budget_eps_and_requeue() {
    // 2-cycle with self-loop on node 0: 0 -> 0 (0.5), 0 -> 1 (0.5); 1 -> 0 (1.0).
    let offsets = [0, 2, 3];
    let targets = [0, 1, 0];
    let probs = [0.5, 0.5, 1.0];

    // Exact push budget cutoff: max_pushes = 2 stops after exactly 2 pushes (kills += -> -=/*=, >= -> >/<).
    let (x2, r2, pushes2) = converge_in_memory(&offsets, &targets, &probs, 0.85, 1e-6, 2).unwrap();
    assert_eq!(pushes2, 2);
    assert!(x2[0] > 0.0 && x2[1] > 0.0);
    assert!(r2[0] > 1e-6);

    // Zero budget: 0 pushes, x stays 0.0, r stays 1 - alpha.
    let (x0, r0, pushes0) = converge_in_memory(&offsets, &targets, &probs, 0.85, 1e-6, 0).unwrap();
    assert_eq!(pushes0, 0);
    assert_eq!(x0, vec![0.0, 0.0]);
    assert!((r0[0] - 0.15).abs() < 1e-12);

    // Exact eps cutoff: when eps == (1.0 - alpha), delta.abs() <= eps skips all pushes (kills <= -> <).
    let exact_teleport = 1.0 - 0.85_f64;
    let (xe, _, pushese) = converge_in_memory(&offsets, &targets, &probs, 0.85, exact_teleport, 100).unwrap();
    assert_eq!(pushese, 0);
    assert_eq!(xe, vec![0.0, 0.0]);

    // Global convergence: normalized error is bounded, and the residual invariant holds:
    // x0 = 0.15 + 0.85*(0.5*x0 + x1), x1 = 0.15 + 0.85*(0.5*x0) => x0 > x1 > 0.
    let (xf, rf, pushes_full) = converge_in_memory(&offsets, &targets, &probs, 0.85, DEFAULT_EPSILON, 10_000).unwrap();
    assert!(pushes_full > 10);
    assert!(2.0 * rf.iter().sum::<f64>() <= DEFAULT_TOLERANCE * 0.15 * xf.iter().sum::<f64>());
    assert!(xf[0] > xf[1] && xf[1] > 0.0);
    let expected_x0 = 0.15 + 0.85 * (0.5 * xf[0] + xf[1]);
    let expected_x1 = 0.15 + 0.85 * (0.5 * xf[0]);
    assert!((xf[0] - expected_x0).abs() < 1e-5);
    assert!((xf[1] - expected_x1).abs() < 1e-5);

    // Exact power-of-two IEEE-754 boundary (`alpha = 0.5, eps = 0.375`) on a 2-cycle:
    // push 0 -> r[1] = 0.75; push 1 -> r[0] = 0.5 * 0.75 = 0.375 == eps must NOT requeue node 0
    // (kills `r[v].abs() > eps` -> `>=`).
    let (x_eq, r_eq, pushes_eq) = converge_in_memory(&[0, 1, 2], &[1, 0], &[1.0, 1.0], 0.5, 0.375, 100).unwrap();
    assert_eq!(pushes_eq, 2);
    assert_eq!(x_eq, vec![0.5, 0.75]);
    assert_eq!(r_eq, vec![0.375, 0.0]);

    // Empty graph: 0 pushes, empty outputs.
    let (x_empty, r_empty, p_empty) = converge_in_memory(&[0], &[], &[], 0.85, 1e-6, 100).unwrap();
    assert_eq!((x_empty.len(), r_empty.len(), p_empty), (0, 0, 0));
}

#[test]
fn eager_queue_orders_vertices_by_first_strict_threshold_crossing() {
    // Nodes 0 and 1 have already absorbed their teleport. Node 2 sends
    // exactly epsilon to 0, then three times epsilon to 1. Only node 3's
    // contribution puts 0 over the threshold, so 1 gets the last push.
    let (x, r, pushes) = converge_in_memory(&[0, 0, 0, 2, 3], &[0, 1, 0], &[0.25, 0.75, 1.0], 0.5, 0.0625, 5).unwrap();
    assert_eq!(pushes, 5);
    assert_eq!(x, [0.5, 0.6875, 0.5, 0.5]);
    assert_eq!(r, [0.3125, 0.0, 0.0, 0.0]);
}

#[test]
fn eager_build_stops_at_the_first_certified_residual_bound() {
    // Two vertices form a cycle and the third is an isolated sink. After p
    // cycle pushes the remaining mass is (1 - alpha²) * alpha^(p - 1).
    for alpha in [0.5_f64, 0.75, DEFAULT_DAMPING] {
        let teleport = 1.0 - alpha;
        let (x, r, pushes) =
            converge_in_memory(&[0, 1, 2, 2], &[1, 0], &[1.0, 1.0], alpha, DEFAULT_EPSILON, 256).unwrap();
        let residual = |p: i32| (1.0 - alpha * alpha) * alpha.powi(p - 1);
        let first = (2..256)
            .find(|&p| {
                let mass = residual(p);
                let estimates = 2.0 - mass / teleport + teleport;
                2.0 * mass <= DEFAULT_TOLERANCE * teleport * estimates
            })
            .unwrap();
        assert_eq!(pushes, first as usize + 1, "two-cycle and sink at damping {alpha}");
        assert_eq!(x[2], teleport);
        assert!((r.iter().sum::<f64>() - residual(first)).abs() < 1e-14);
    }

    // A self-loop absorbs its own teleport and then a later arrival from
    // node 1. Both geometric sums must accumulate into the same score.
    let (x, r, pushes) = converge_in_memory(&[0, 1, 2], &[0, 0], &[1.0, 1.0], 0.5, DEFAULT_EPSILON, 3).unwrap();
    assert_eq!((x, r, pushes), (vec![1.5, 0.5], vec![0.0, 0.0], 3));

    // Send a fraction of node 1's mass back to 0 and the rest to sink 2.
    // After three pushes R = 0.375 * fraction and S = 2.125 - R. At 1e-15
    // below the floating cutoff, fixed-point rounding still requires a
    // fourth push.
    let rate = DEFAULT_TOLERANCE * 0.25;
    let fraction = (2.125 * rate / (1.0 + rate) - 1e-15) / 0.375;
    let (_, _, pushes) =
        converge_in_memory(&[0, 1, 3, 3], &[1, 0, 2], &[1.0, fraction, 1.0 - fraction], 0.5, DEFAULT_EPSILON, 4)
            .unwrap();
    assert_eq!(pushes, 4);
}

#[test]
fn eager_rank_build_obeys_hard_cap() {
    // This many independent self-loops used to exhaust the eager cap.
    let n = 13_500;
    let offsets = (0..=n).collect::<Vec<_>>();
    let targets = (0..n).collect::<Vec<_>>();
    let probs = vec![1.0; n];
    let (x, r, pushes) =
        converge_in_memory(&offsets, &targets, &probs, DEFAULT_DAMPING, DEFAULT_EPSILON, EAGER_PUSH_CAP).unwrap();
    assert_eq!(pushes, n);
    assert!(x.iter().all(|&x| x == 1.0));
    assert!(r.iter().all(|&r| r == 0.0));

    // A backwards ring moves one hop per pass, exhausting the real cap.
    let ring = (0..n).map(|u| (u + n - 1) % n).collect::<Vec<_>>();
    let (x, r, pushes) =
        converge_in_memory(&offsets, &ring, &probs, DEFAULT_DAMPING, DEFAULT_EPSILON, EAGER_PUSH_CAP).unwrap();
    assert_eq!(pushes, 1_000_000);
    assert!(2.0 * r.iter().sum::<f64>() > DEFAULT_TOLERANCE * 0.15 * x.iter().sum::<f64>());
    assert!(r.iter().any(|&v| v > DEFAULT_EPSILON));
}

#[test]
fn rebuild_in_txn_ignores_zero_weight_only_out_edges_without_nan() {
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg, false).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes
        .insert("r".into(), RawIndex { kind: RawIndexKind::Rank { relations: vec!["refs".into()], weighted: true } });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "refs".into(),
        RawRelation { cardinality: Cardinality::ManyToMany, acyclic: false, weighted: true, ..Default::default() },
    );
    engine.set_schema(&RawSchema { types, relations }).unwrap();

    // Node `d` has ONLY a 0.0-weight outgoing edge; `ew > 0.0` must exclude it so `max_w` is
    // never 0.0 (which would divide 0.0 / 0.0 -> NaN under `ew >= 0.0`).
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d".into()),
                fields: vec![("name".into(), CanonicalValue::String("d".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("e".into()),
                fields: vec![("name".into(), CanonicalValue::String("e".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("d".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("e".into()),
                weight: Some(0.0_f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();

    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations: rel_ids, weighted } = &def.kind else { panic!("expected Rank") };
    let spec = RankSpec { type_id: def.type_id, relations: rel_ids, weighted: *weighted };

    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            rebuild_in_txn(txn, dbs, db, def.type_id, rel_ids, *weighted, true)?;
            let raw = txn.get(dbs.ext_id, b"d")?.expect("d");
            let ek_d = EntityKey(u64::from_le_bytes(raw.as_ref().try_into().expect("8")));
            let node_d = load_node(txn, db, ek_d)?.expect("rank node d");
            assert_eq!(node_d.out_weight, 0.0);
            assert!(check_rank(txn, dbs, Some(db), def.id, &def.name, spec)?.is_empty());
            Ok(())
        })
        .unwrap();
}

#[test]
fn rebuild_in_txn_converges_weighted_graph_and_supports_deferred_mode() {
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg, false).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes
        .insert("r".into(), RawIndex { kind: RawIndexKind::Rank { relations: vec!["refs".into()], weighted: true } });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "refs".into(),
        RawRelation { cardinality: Cardinality::ManyToMany, acyclic: false, weighted: true, ..Default::default() },
    );
    engine.set_schema(&RawSchema { types, relations }).unwrap();

    // Graph with cycle, self-loop, extreme positive weights, zero-weight edge, and trashed node.
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("a".into()),
                fields: vec![("name".into(), CanonicalValue::String("a".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("b".into()),
                fields: vec![("name".into(), CanonicalValue::String("b".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("c".into()),
                fields: vec![("name".into(), CanonicalValue::String("c".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("trashed".into()),
                fields: vec![("name".into(), CanonicalValue::String("t".into()))],
            },
            // a -> b (weight 3.0), a -> a (self-loop, weight 1.0), a -> c (weight 0.0, ignored!)
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("b".into()),
                weight: Some(3.0_f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("a".into()),
                weight: Some(1.0_f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("c".into()),
                weight: Some(0.0_f64.to_bits()),
                info: None,
            },
            // b -> a (weight 1e308, tests overflow-proof normalization) and b -> trashed (ignored after trash!)
            WireOp::Link {
                source: EntityTarget::ExternalId("b".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("a".into()),
                weight: Some(1e308_f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("b".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("trashed".into()),
                weight: Some(5.0_f64.to_bits()),
                info: None,
            },
            WireOp::Trash { target: EntityTarget::ExternalId("trashed".into()) },
        ])
        .unwrap();

    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations: rel_ids, weighted } = &def.kind else { panic!("expected Rank") };

    let spec = RankSpec { type_id: def.type_id, relations: rel_ids, weighted: *weighted };

    // 1. Test `converge_now = true` WITHOUT any follow-up drain!
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            rebuild_in_txn(txn, dbs, db, def.type_id, rel_ids, *weighted, true)?;

            // Must ALREADY be converged with 0 dirty nodes needing pushes!
            let remaining = drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 100)?;
            assert_eq!(remaining, 0, "converge_now=true must converge inside rebuild_in_txn");

            let bound = l1_error_bound(txn, db)?;
            assert!(bound < 1e-4, "expected tight L1 error bound, got {bound}");

            let mismatches = check_rank(txn, dbs, Some(db), def.id, &def.name, spec)?;
            assert!(mismatches.is_empty(), "check_rank failed: {mismatches:?}");

            // Because a -> c has weight 0.0 (ignored), c receives only teleport (0.15) while a & b get cycle mass.
            let top = scan_ranked(txn, db, false, None)?;
            assert_eq!(top.len(), 3);
            assert!(top[0].1 > 0.5 && top[1].1 > 0.5 && (top[2].1 - 0.15).abs() < 1e-5, "scores={top:?}");
            Ok(())
        })
        .unwrap();

    // 2. Test `converge_now = false`: leaves x == 0.0, r == 0.15, TAG_DIRTY populated, and valid out_weight.
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            rebuild_in_txn(txn, dbs, db, def.type_id, rel_ids, *weighted, false)?;

            let mismatches = check_rank(txn, dbs, Some(db), def.id, &def.name, spec)?;
            assert!(mismatches.is_empty(), "deferred check_rank failed: {mismatches:?}");

            // No score has been computed, so every way to read one refuses.
            let live = scan_live_type_keys_in_range(txn, dbs, def.type_id, None, None, usize::MAX)?;
            assert_eq!(live.len(), 3);
            assert_eq!(load_node(txn, db, live[0])?.unwrap().x, 0.0);
            assert_eq!(scan_ranked(txn, db, false, None).unwrap_err().code, ErrorCode::IndexNotReady);
            assert_eq!(require_scores(txn, db).unwrap_err().code, ErrorCode::IndexNotReady);
            assert_eq!(ordinal_rank_of(txn, db, live[0]).unwrap_err().code, ErrorCode::IndexNotReady);

            // Every live node must be dirty so background drain converges them.
            let mut cur = txn.cursor(db)?;
            let mut dirty_cnt = 0usize;
            let mut step = cur.seek_ge(&[TAG_DIRTY])?;
            while let Some((k, _)) = step {
                if k.first() != Some(&TAG_DIRTY) {
                    break;
                }
                dirty_cnt += 1;
                step = cur.next()?;
            }
            assert_eq!(dirty_cnt, 3);

            // Exercise drain_pushes_in_txn: 0-budget no-op, dangling key cleanup, partial budget, full drain.
            let stray = EntityKey(999_999);
            txn.put(db, bucketed(stray, 1.0).bytes(), &[])?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 0)?, 0);
            let partial = drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 2)?;
            assert_eq!(partial, 2);
            let rest = drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 10_000)?;
            assert!(rest > 0);
            assert!(txn.get(db, bucketed(stray, 1.0).bytes())?.is_none(), "stray dirty key must be cleaned up");
            assert!(check_rank(txn, dbs, Some(db), def.id, &def.name, spec)?.is_empty());
            let top_after = scan_ranked(txn, db, false, None)?;
            assert!(top_after[0].1 > 0.5 && top_after[1].1 > 0.5 && (top_after[2].1 - 0.15).abs() < 1e-5);
            Ok(())
        })
        .unwrap();
}

#[test]
fn drain_pushes_epsilon_boundaries_and_bounded_refill() {
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg, false).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes
        .insert("r".into(), RawIndex { kind: RawIndexKind::Rank { relations: vec!["refs".into()], weighted: true } });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "refs".into(),
        RawRelation { cardinality: Cardinality::ManyToMany, acyclic: false, weighted: true, ..Default::default() },
    );
    engine.set_schema(&RawSchema { types, relations }).unwrap();

    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("a".into()),
                fields: vec![("name".into(), CanonicalValue::String("a".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("b".into()),
                fields: vec![("name".into(), CanonicalValue::String("b".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("c".into()),
                fields: vec![("name".into(), CanonicalValue::String("c".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("b".into()),
                weight: Some(1.0_f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();

    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations: rel_ids, weighted } = &def.kind else { panic!("expected Rank") };

    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let lookup_ek = |ext: &str| -> Result<EntityKey> {
                let raw = txn.get(dbs.ext_id, ext.as_bytes())?.expect("ext_id");
                Ok(EntityKey(u64::from_le_bytes(raw.as_ref().try_into().expect("8"))))
            };
            let ek_a = lookup_ek("a")?;
            let ek_b = lookup_ek("b")?;
            let ek_c = lookup_ek("c")?;

            // Exact power-of-two IEEE-754 parameters: damping = 0.5, epsilon = 0.25.
            txn.truncate(db)?;
            let meta = RankMeta { damping: 0.5, epsilon: 0.25, node_count: 3 };
            txn.put(db, &[TAG_META], &meta.encode())?;

            // 1. Sub-epsilon (|r| < eps) and exact-epsilon (|r| == eps) stale TAG_DIRTY entries
            // must execute 0 pushes and be cleaned up from TAG_DIRTY.
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: 0.0, out_weight: 1.0, weight_error: 0.0 }, 0.25)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: 0.125, out_weight: 0.0, weight_error: 0.0 }, 0.25)?;
            save_legacy(txn, db, ek_c, RankNode { x: 0.0, r: 0.25, out_weight: 0.0, weight_error: 0.0 }, 0.25)?;
            txn.put(db, &dirty_key(ek_b), &[])?;
            txn.put(db, &dirty_key(ek_c), &[])?;

            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 100)?, 0);
            assert!(txn.get(db, &dirty_key(ek_b))?.is_none());
            assert!(txn.get(db, &dirty_key(ek_c))?.is_none());
            assert_eq!(load_node(txn, db, ek_b)?.unwrap().x, 0.0);
            assert_eq!(load_node(txn, db, ek_c)?.unwrap().x, 0.0);

            // 2. Pushing `a` (r = 0.5) sends mass = 0.5 * 0.5 = 0.25 == eps to `b` (r = 0.0):
            // `b` must NOT be enqueued (strictly > eps), so total pushes == 1.
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: 0.5, out_weight: 1.0, weight_error: 0.0 }, 0.25)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.25)?;
            txn.put(db, &dirty_key(ek_c), &[])?;

            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 100)?, 1);
            let node_a = load_node(txn, db, ek_a)?.unwrap();
            let node_b = load_node(txn, db, ek_b)?.unwrap();
            assert_eq!(node_a.x, 0.5);
            assert_eq!(node_a.r, 0.0);
            assert_eq!(node_b.x, 0.0);
            assert_eq!(node_b.r, 0.25);
            assert!(txn.get(db, &dirty_key(ek_b))?.is_none());

            // 3. Bounded `max_pushes = 1` refill across a stale dirty key (`ek_a`) into a live
            // dirty key (`ek_c` with r = 0.5) ensures the refill cursor advances cleanly.
            txn.put(db, &dirty_key(ek_a), &[])?;
            save_legacy(txn, db, ek_c, RankNode { x: 0.0, r: 0.5, out_weight: 0.0, weight_error: 0.0 }, 0.25)?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 1)?, 1);
            assert_eq!(load_node(txn, db, ek_c)?.unwrap().x, 0.5);
            assert!(txn.get(db, &dirty_key(ek_a))?.is_none());
            Ok(())
        })
        .unwrap();

    // `drain_rank_chunk_with_receipt` with `max_pushes == 0` must return `(0, None)` without
    // committing an empty maintenance txn or bumping `maint_seq`, even when `TAG_DIRTY` is non-empty.
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            rebuild_in_txn(txn, dbs, db, def.type_id, rel_ids, *weighted, false)
        })
        .unwrap();
    let (ro, _) = engine.begin_read_pinned().unwrap();
    let maint_before = elmdb_engine::read_maint_seq(&ro, &engine.dbs()).unwrap();
    drop(ro);
    assert_eq!(drain_rank_chunk_with_receipt(&engine, def.id, 0).unwrap(), (0, None));
    let (ro, _) = engine.begin_read_pinned().unwrap();
    assert_eq!(elmdb_engine::read_maint_seq(&ro, &engine.dbs()).unwrap(), maint_before);
    let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
    let health_dirty = rank_health_in_txn(&ro, db).unwrap();
    assert_eq!(health_dirty.node_count, 3);
    assert!(health_dirty.dirty_count > 0);
    assert!(health_dirty.residual_l1 > 0.0);
    drop(ro);

    // After draining to convergence, `dirty_count == 0` and `residual_l1 == 0.0`.
    flush_rank(&engine, def.id).unwrap();
    let (ro2, _) = engine.begin_read_pinned().unwrap();
    let db2 = ro2.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
    let health_clean = rank_health_in_txn(&ro2, db2).unwrap();
    assert_eq!(health_clean.node_count, 3);
    assert_eq!(health_clean.dirty_count, 0);
    assert_eq!(health_clean.residual_l1, 0.0);
}

#[test]
fn gauss_southwell_heap_ordering_and_residual_cancellation_clears_dirty_table() {
    assert_eq!(std::mem::size_of::<NodeIdx>(), 4);
    assert_eq!(std::mem::size_of::<HeapSlot>(), 4);

    // 1. 4-ary IndexedMaxHeap: ordering, tie-breaking, Floyd O(k) heapify, 4th-child sift_down,
    //    interior remove needing sift_up, and a 2,000-op seeded differential oracle.
    let mut h = IndexedMaxHeap::default();
    assert!(h.pop().is_none());
    h.finish_heapify(); // empty heapify no-op
    const V: usize = 32;
    for _ in 0..V {
        h.register_node();
    }
    h.remove(NodeIdx(0)); // removing absent node is a no-op
    h.upsert(NodeIdx(0), EntityKey(2), 0.5);
    h.upsert(NodeIdx(1), EntityKey(1), 0.5);
    h.upsert(NodeIdx(2), EntityKey(3), 0.9);
    assert_eq!(h.len(), 3);
    assert_eq!(h.pop().unwrap().key, EntityKey(3));
    assert_eq!(h.pop().unwrap().key, EntityKey(1));
    assert_eq!(h.pop().unwrap().key, EntityKey(2));
    assert!(h.pop().is_none());

    let assert_4ary_invariants = |heap: &IndexedMaxHeap, ctx: &str| {
        let mut present_slots = 0usize;
        for (slot, entry) in heap.entries.iter().enumerate() {
            assert_eq!(heap.pos[entry.idx.as_usize()], HeapSlot(slot as u32), "{ctx}: pos mismatch at {slot}");
            if slot > 0 {
                let parent = (slot - 1) >> 2;
                assert!(
                    !entry.higher_than(heap.entries[parent]),
                    "{ctx}: 4-ary heap order violated at slot {slot} (parent {parent})"
                );
            }
        }
        for &pos_slot in &heap.pos {
            if pos_slot.is_present() {
                present_slots += 1;
            }
        }
        assert_eq!(present_slots, heap.len(), "{ctx}: pos present count != entries.len()");
    };

    // Floyd heapify across boundary sizes (1, 5, 6, 8, 21) asserting 4-ary invariants *immediately*
    // after `finish_heapify()` (so `len / 4 -> len % 4` at `len = 8`, missing `.rev()`, and
    // `first_child + 4 -> first_child * 4` at `slot = 4` are all killed directly).
    for vals in [
        vec![4.0],
        vec![1.0, 2.0, 3.0, 4.0, 9.0],
        vec![1.0, 2.0, 3.0, 4.0, 5.0, 9.0],
        vec![1.0, 2.0, 3.0, 4.0, 5.0, 9.0, 8.0, 7.0],
        (1..=21).map(|v| v as f64).collect::<Vec<_>>(),
    ] {
        for (i, &val) in vals.iter().enumerate() {
            h.push_unheapified(DirtyQueueItem { priority: val, key: EntityKey(i as u64 + 1), idx: NodeIdx(i as u32) });
        }
        h.finish_heapify();
        assert_4ary_invariants(&h, "after finish_heapify");
        let mut expected = vals;
        expected.sort_by(|a, b| b.total_cmp(a));
        let mut heapified = Vec::new();
        while let Some(it) = h.pop() {
            heapified.push(it.priority);
        }
        assert_eq!(heapified, expected);
    }

    // Targeted 4-ary remove where `last` MUST sift UP past `parent(s) = (s - 1) >> 2`.
    // Slots: 0=10, 1=9, 2=2, 3=8, 4=7, 5..=8=5..=2 (under 1), 9=1 (under 2), 10..=12=0 (under 2),
    // 13=6 (under 3). Removing idx 9 (slot 9, val 1) moves last (val 6) into slot 9 whose parent
    // is slot 2 (val 2 < 6), requiring sift_up past slot 2.
    let init_4ary = [10.0, 9.0, 2.0, 8.0, 7.0, 5.0, 4.0, 3.0, 2.5, 1.0, 0.5, 0.25, 0.0, 6.0];
    for (i, val) in init_4ary.into_iter().enumerate() {
        h.upsert(NodeIdx(i as u32), EntityKey(i as u64 + 1), val);
    }
    h.remove(NodeIdx(9));
    assert_4ary_invariants(&h, "immediately after remove needing sift_up");
    h.remove(NodeIdx(9)); // removing absent entry is a no-op
    let mut drained = Vec::new();
    while let Some(it) = h.pop() {
        drained.push(it.priority);
    }
    assert_eq!(drained, vec![10.0, 9.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0, 2.5, 2.0, 0.5, 0.25, 0.0]);

    // Differential oracle over 2,000 seeded ops (upsert increase/decrease/tie, remove, pop)
    // asserting strict 4-ary heap order + exact `pos` bijection + `len <= V` at every step.
    let mut oracle: BTreeMap<NodeIdx, (EntityKey, f64)> = BTreeMap::new();
    let mut rng = 0x51a7_c0de_u64;
    let mut next_u64 = || -> u64 {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        rng
    };
    for _ in 0..2_000 {
        let op = next_u64() % 10;
        let idx = NodeIdx(((next_u64() as usize) % V) as u32);
        let key = EntityKey((idx.0 as u64) + 1);
        match op {
            0..=5 => {
                // Use quantized priorities so ties on `abs_r` occur frequently.
                let abs_r = ((next_u64() % 16) as f64 + 1.0) * 0.25;
                h.upsert(idx, key, abs_r);
                oracle.insert(idx, (key, abs_r));
            }
            6..=7 => {
                h.remove(idx);
                oracle.remove(&idx);
            }
            _ => {
                let got = h.pop();
                let expected = oracle
                    .iter()
                    .max_by(|(_, (ka, ra)), (_, (kb, rb))| ra.total_cmp(rb).then_with(|| kb.cmp(ka)))
                    .map(|(&i, &(k, r))| (i, k, r));
                match (got, expected) {
                    (None, None) => {}
                    (Some(g), Some((ei, ek, er))) => {
                        assert_eq!((g.idx, g.key, g.priority.to_bits()), (ei, ek, er.to_bits()));
                        oracle.remove(&ei);
                    }
                    (g, e) => panic!("heap pop mismatch: got {g:?}, expected {e:?}"),
                }
            }
        }
        assert_eq!(h.len(), oracle.len());
        assert!(h.len() <= V);
        for (slot, entry) in h.entries.iter().enumerate() {
            assert_eq!(h.pos[entry.idx.as_usize()], HeapSlot(slot as u32));
            if slot > 0 {
                let parent = (slot - 1) >> 2;
                assert!(!entry.higher_than(h.entries[parent]), "4-ary heap order violated at slot {slot}");
            }
        }
        for (idx_check, pos_slot) in h.pos.iter().enumerate() {
            assert_eq!(pos_slot.is_present(), oracle.contains_key(&NodeIdx(idx_check as u32)));
        }
    }

    // 2. Pushing `a` (r = +0.5) cancels `b`'s pre-existing dirty residual (r = -0.25) to 0.0:
    //    `b` was loaded via `load_node` (not from TAG_DIRTY), yet the initial residual must still
    //    delete `dirty_key(b)`! Also test non-finite overflow fail-closed in drain writeback.
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg, false).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes
        .insert("r".into(), RawIndex { kind: RawIndexKind::Rank { relations: vec!["refs".into()], weighted: true } });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "refs".into(),
        RawRelation { cardinality: Cardinality::ManyToMany, acyclic: false, weighted: true, ..Default::default() },
    );
    engine.set_schema(&RawSchema { types, relations }).unwrap();
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("a".into()),
                fields: vec![("name".into(), CanonicalValue::String("a".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("b".into()),
                fields: vec![("name".into(), CanonicalValue::String("b".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("b".into()),
                weight: Some(1.0_f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();

    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations: rel_ids, weighted } = &def.kind else { panic!("expected Rank") };

    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let lookup_ek = |ext: &str| -> Result<EntityKey> {
                let raw = txn.get(dbs.ext_id, ext.as_bytes())?.expect("ext_id");
                Ok(EntityKey(u64::from_le_bytes(raw.as_ref().try_into().expect("8"))))
            };
            let ek_a = lookup_ek("a")?;
            let ek_b = lookup_ek("b")?;

            txn.truncate(db)?;
            let meta = RankMeta { damping: 0.5, epsilon: 0.1, node_count: 2 };
            txn.put(db, &[TAG_META], &meta.encode())?;
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: 0.5, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: -0.25, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;

            // `max_pushes = 1` seeds only `ek_a`, pushes `ek_a` (+0.25 to `ek_b`), cancelling `ek_b.r` to 0.0!
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 1)?, 1);
            assert_eq!(load_node(txn, db, ek_b)?.unwrap().r, 0.0);
            assert!(
                txn.get(db, &dirty_key(ek_b))?.is_none(),
                "cancelled dirty neighbor must be removed from TAG_DIRTY"
            );

            // Active-heap cancellation: `max_pushes = 2` seeds BOTH `ek_a` and `ek_b` into `heap`;
            // pushing `ek_a` cancels already-queued `ek_b` to 0.0, so `heap.remove(v_idx)` removes
            // `ek_b` before it can ever be popped (`pushes == 1`, `ek_b.x == 0.0`).
            txn.truncate(db)?;
            txn.put(db, &[TAG_META], &meta.encode())?;
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: 0.5, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: -0.25, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 2)?, 1);
            let b_after = load_node(txn, db, ek_b)?.unwrap();
            assert_eq!(b_after.x, 0.0);
            assert_eq!(b_after.r, 0.0);
            assert!(txn.get(db, &dirty_key(ek_b))?.is_none());

            // Neighbor loaded at exactly `|r| == eps` (clean, not in TAG_DIRTY) pushed past `eps`
            // must have no initial dirty key and write `dirty_key(ek_b)` into TAG_DIRTY.
            txn.truncate(db)?;
            txn.put(db, &[TAG_META], &meta.encode())?;
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: 0.5, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: 0.1, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;
            assert!(txn.get(db, &dirty_key(ek_b))?.is_none());
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 1)?, 1);
            assert!(
                txn.get(db, &dirty_key(ek_b))?.is_some(),
                "clean neighbor at |r| == eps pushed past eps must be inserted into TAG_DIRTY"
            );

            // Overflowing `x + r` to infinity fails closed with Internal.
            save_legacy(txn, db, ek_a, RankNode { x: f64::MAX, r: f64::MAX, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 1).unwrap_err().code, ErrorCode::Internal);
            Ok(())
        })
        .unwrap();

    // Self-loop re-queue inside `drain_pushes_in_txn`: `b -> b` with damping=0.5, eps=0.1, r=0.5
    // re-enqueues `b` twice (0.25 -> 0.125 -> 0.0625 <= 0.1) in 3 pushes using cached `adj_cache`.
    engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("b".into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId("b".into()),
            weight: Some(1.0_f64.to_bits()),
            info: None,
        }])
        .unwrap();
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let raw = txn.get(dbs.ext_id, b"b")?.expect("ext_id b");
            let ek_b = EntityKey(u64::from_le_bytes(raw.as_ref().try_into().expect("8")));
            txn.truncate(db)?;
            let meta = RankMeta { damping: 0.5, epsilon: 0.1, node_count: 1 };
            txn.put(db, &[TAG_META], &meta.encode())?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: 0.5, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 10)?, 3);
            let b_final = load_node(txn, db, ek_b)?.unwrap();
            assert!((b_final.x - 0.875).abs() < 1e-12);
            assert!((b_final.r - 0.0625).abs() < 1e-12);
            assert!(txn.get(db, &dirty_key(ek_b))?.is_none());
            Ok(())
        })
        .unwrap();
}

struct CountingKvMut<'a, W: KvMut> {
    inner: &'a mut W,
    gets: std::cell::RefCell<Vec<Vec<u8>>>,
    puts: Vec<Vec<u8>>,
    dels: Vec<Vec<u8>>,
}
impl<W: KvMut> KvRead for CountingKvMut<'_, W> {
    type Cursor<'c>
        = W::Cursor<'c>
    where
        Self: 'c;
    fn get(
        &self,
        db: SubDbHandle,
        key: &[u8],
    ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, StorageError> {
        self.gets.borrow_mut().push(key.to_vec());
        self.inner.get(db, key)
    }
    fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
        self.inner.cursor(db)
    }
    fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
        self.inner.entries(db)
    }
    fn txnid(&self) -> u64 {
        self.inner.txnid()
    }
    fn open_subdb_existing(
        &self,
        name: &str,
        flags: DbFlags,
    ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
        self.inner.open_subdb_existing(name, flags)
    }
    fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
        self.inner.is_integer_key(db)
    }
}
impl<W: KvMut> KvMut for CountingKvMut<'_, W> {
    fn open_subdb(&mut self, name: &str, flags: DbFlags) -> std::result::Result<SubDbHandle, StorageError> {
        self.inner.open_subdb(name, flags)
    }
    fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<(), StorageError> {
        self.puts.push(key.to_vec());
        self.inner.put(db, key, val)
    }
    fn put_no_overwrite(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<bool, StorageError> {
        self.puts.push(key.to_vec());
        self.inner.put_no_overwrite(db, key, val)
    }
    fn del(&mut self, db: SubDbHandle, key: &[u8]) -> std::result::Result<bool, StorageError> {
        self.dels.push(key.to_vec());
        self.inner.del(db, key)
    }
    fn truncate(&mut self, db: SubDbHandle) -> std::result::Result<(), StorageError> {
        self.inner.truncate(db)
    }
}

#[test]
fn drain_pushes_true_max_abs_r_order_partial_check_rank_eps_edges_and_writeback_skip() {
    use elmdb_engine::{Cardinality, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};
    use std::collections::BTreeMap;

    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg, false).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "r".into(),
        RawIndex { kind: RawIndexKind::Rank { relations: vec!["refs".into(), "refs2".into()], weighted: true } },
    );
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields: fields.clone(), indexes, ..Default::default() });
    types.insert("Other".into(), RawType { fields, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "refs".into(),
        RawRelation { cardinality: Cardinality::ManyToMany, acyclic: false, weighted: true, ..Default::default() },
    );
    relations.insert(
        "refs2".into(),
        RawRelation { cardinality: Cardinality::ManyToMany, acyclic: false, weighted: true, ..Default::default() },
    );
    engine.set_schema(&RawSchema { types, relations }).unwrap();

    // Graph: a -> b (parallel via refs w=1 + refs2 w=3), a -> z (zero-weight edge, must not load z),
    // a -> unindexed Other node (must be filtered out), b -> d, c -> d.
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("a".into()),
                fields: vec![("name".into(), CanonicalValue::String("a".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("b".into()),
                fields: vec![("name".into(), CanonicalValue::String("b".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("c".into()),
                fields: vec![("name".into(), CanonicalValue::String("c".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d".into()),
                fields: vec![("name".into(), CanonicalValue::String("d".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("z".into()),
                fields: vec![("name".into(), CanonicalValue::String("z".into()))],
            },
            WireOp::Create {
                type_name: "Other".into(),
                external_id: Some("o".into()),
                fields: vec![("name".into(), CanonicalValue::String("o".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("b".into()),
                weight: Some(1.0_f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs2".into(),
                target: EntityTarget::ExternalId("b".into()),
                weight: Some(3.0_f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("z".into()),
                weight: Some(0.0_f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("o".into()),
                weight: Some(1.0_f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("b".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("d".into()),
                weight: Some(1.0_f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("c".into()),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId("d".into()),
                weight: Some(1.0_f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();

    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations: rel_ids, weighted } = &def.kind else { panic!("expected Rank") };
    let rank_id = def.id;

    // 0. Run `check_rank` right after a partial-budget drain on the real committed graph
    assert_eq!(drain_rank_chunk(&engine, rank_id, 1).unwrap(), 1);
    {
        let (ro, sc) = engine.begin_read_pinned().unwrap();
        let rdef = sc.index_by_id(rank_id).unwrap();
        let rdb = ro.open_subdb_existing(&rdef.tree_name(), DbFlags::DEFAULT).unwrap();
        let issues = check_rank(
            &ro,
            &engine.dbs(),
            rdb,
            rank_id,
            &rdef.name,
            RankSpec { type_id: rdef.type_id, relations: rel_ids, weighted: *weighted },
        )
        .unwrap();
        assert!(issues.is_empty(), "partial drain must leave check_rank clean: {issues:?}");
    }

    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let lookup_ek = |ext: &str| -> Result<EntityKey> {
                let raw = txn.get(dbs.ext_id, ext.as_bytes())?.expect("ext_id");
                Ok(EntityKey(u64::from_le_bytes(raw.as_ref().try_into().expect("8"))))
            };
            let ek_a = lookup_ek("a")?;
            let ek_b = lookup_ek("b")?;
            let ek_c = lookup_ek("c")?;
            let ek_d = lookup_ek("d")?;
            let ek_z = lookup_ek("z")?;

            // 1. True Gauss-Southwell increase-key + writeback skip + single-read neighbor +
            //    zero-weight edge exclusion + NodeIdx parallel-edge coalescing inside `drain_pushes_in_txn`:
            // Seed a=4.0, b=0.2, c=1.0 (3 dirty nodes, all loaded in one `max_pushes=3` seed slice),
            // d=0.0 clean, z=0.0 clean (connected to a via zero-weight edge -> must never be fetched).
            // Push 1 pops a (4.0) -> parallel edges a->b (w=1, w=3) coalesce to prob=1.0, raising b to 2.2 > 1.0
            // (while filtering out unindexed a->o and zero-weight a->z!).
            // Push 2 MUST pop b (2.2) before c (1.0) -> discovers d with a SINGLE node_key(ek_d) get, raising d to 1.1 > 1.0.
            // Push 3 MUST pop d (1.1) before c (1.0) -> c stays untouched -> 0 puts/dels for c!
            txn.truncate(db)?;
            let meta = RankMeta { damping: 0.5, epsilon: 0.1, node_count: 5 };
            txn.put(db, &[TAG_META], &meta.encode())?;
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: 4.0, out_weight: 4.0 / 3.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: 0.2, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_c, RankNode { x: 0.0, r: 1.0, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_d, RankNode { x: 0.0, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_z, RankNode { x: 0.0, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;

            {
                let mut counted = CountingKvMut {
                    inner: txn,
                    gets: std::cell::RefCell::new(Vec::new()),
                    puts: Vec::new(),
                    dels: Vec::new(),
                };
                assert_eq!(drain_pushes_in_txn(&mut counted, dbs, db, rel_ids, *weighted, 3)?, 3);
                let d_gets = counted.gets.borrow().iter().filter(|k| k.as_slice() == node_key(ek_d)).count();
                assert_eq!(d_gets, 1, "newly discovered neighbor d must be read from KV exactly once");
                let z_gets = counted.gets.borrow().iter().filter(|k| k.as_slice() == node_key(ek_z)).count();
                assert_eq!(z_gets, 0, "zero-weight edge target z must never be loaded from KV");
                assert!(!counted.puts.contains(&node_key(ek_c).to_vec()), "unchanged node c must skip TAG_NODE put");
                assert!(
                    !counted.puts.contains(&order_key(0.0, ek_c).to_vec()),
                    "unchanged node c must skip TAG_ORDER put"
                );
                assert!(
                    !counted.puts.contains(&dirty_key(ek_c).to_vec()),
                    "already-dirty node c must skip TAG_DIRTY put"
                );
                assert!(
                    !counted.dels.contains(&dirty_key(ek_c).to_vec()),
                    "still-dirty node c must skip TAG_DIRTY del"
                );
            }
            assert_eq!(load_node(txn, db, ek_a)?.unwrap().x, 4.0);
            assert!((load_node(txn, db, ek_b)?.unwrap().x - 2.2).abs() < 1e-12, "b (2.2) must pop before c (1.0)");
            assert!((load_node(txn, db, ek_d)?.unwrap().x - 1.1).abs() < 1e-12, "d (1.1) must pop before c (1.0)");
            assert_eq!(load_node(txn, db, ek_c)?.unwrap().x, 0.0, "c (1.0) must wait behind b (2.2) and d (1.1)");

            // 2. Partial frontier: a=-4.0, b=2.5, c=2.0 are seeded, d is clean,
            // and z is beyond the three-key limit. Use magnitude priority.
            // Push 1 pops a (-4.0) -> lowers b from 2.5 to 0.5 < c (2.0).
            // Push 2 MUST pop c (2.0) before stale b (2.5->0.5) -> raises d to 1.0 > 0.5.
            // Push 3 MUST pop d (1.0) before b (0.5) -> b.x remains 0.0!
            txn.truncate(db)?;
            txn.put(db, &[TAG_META], &meta.encode())?;
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: -4.0, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: 2.5, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_c, RankNode { x: 0.0, r: 2.0, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_d, RankNode { x: 0.0, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_z, RankNode { x: 0.0, r: 0.125, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 3)?, 3);
            assert_eq!(load_node(txn, db, ek_c)?.unwrap().x, 2.0, "c (2.0) must pop before lowered b (0.5)");
            assert_eq!(load_node(txn, db, ek_d)?.unwrap().x, 1.0, "d (1.0) must pop before lowered b (0.5)");
            assert_eq!(load_node(txn, db, ek_b)?.unwrap().x, 0.0, "lowered b (0.5) must not pop at stale 2.5");

            // 3. Exact `ar == eps` boundary on both seed Vacant and neighbor push!
            txn.truncate(db)?;
            txn.put(db, &[TAG_META], &meta.encode())?;
            // a pushes 0.5 * 0.2 = 0.1 == eps to b (clean -> stays clean, NOT dirty!).
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: 0.2, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: 0.0, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            // c has exact r == eps with a stale TAG_DIRTY entry -> must NOT be pushed and must be cleaned!
            save_legacy(txn, db, ek_c, RankNode { x: 0.0, r: 0.1, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            txn.put(db, &dirty_key(ek_c), &[])?;
            save_legacy(txn, db, ek_d, RankNode { x: 0.0, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 10)?, 1);
            assert!(txn.get(db, &dirty_key(ek_b))?.is_none(), "neighbor at exact ar == eps must not become dirty");
            assert!(txn.get(db, &dirty_key(ek_c))?.is_none(), "stale TAG_DIRTY at exact ar == eps must be removed");

            // 4. Partial-budget drain making clean neighbor newly dirty -> persisted in TAG_DIRTY
            txn.truncate(db)?;
            txn.put(db, &[TAG_META], &meta.encode())?;
            save_legacy(txn, db, ek_a, RankNode { x: 0.0, r: 1.0, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_b, RankNode { x: 0.0, r: 0.0, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_c, RankNode { x: 0.0, r: 0.0, out_weight: 1.0, weight_error: 0.0 }, 0.1)?;
            save_legacy(txn, db, ek_d, RankNode { x: 0.0, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1)?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, rel_ids, *weighted, 1)?, 1);
            assert!(txn.get(db, &dirty_key(ek_b))?.is_some(), "newly dirty neighbor must be persisted to TAG_DIRTY");

            // A sign flip within a bucket only writes the node. Moving across
            // a bucket boundary replaces exactly one secondary entry.
            txn.truncate(db)?;
            let initial = RankNode { x: 1.0, r: 1.0, out_weight: 0.0, weight_error: 0.0 };
            let flipped = RankNode { r: -1.01, ..initial };
            let moved = RankNode { r: 1.03125, ..initial };
            let mut budget = RankBudget::new(RankMeta::default());
            budget.layout = RankLayout::Bucketed;
            save_node(txn, db, ek_a, None, initial, 0.1, &mut budget)?;
            let mut counted = CountingKvMut {
                inner: txn,
                gets: std::cell::RefCell::new(Vec::new()),
                puts: Vec::new(),
                dels: Vec::new(),
            };
            save_node(
                &mut counted,
                db,
                ek_a,
                Some(StoredNode { node: initial, indexed_x: initial.x }),
                flipped,
                0.1,
                &mut budget,
            )?;
            assert_eq!(counted.puts, [node_key(ek_a).to_vec()]);
            assert!(counted.dels.is_empty());
            counted.puts.clear();
            save_node(
                &mut counted,
                db,
                ek_a,
                Some(StoredNode { node: flipped, indexed_x: flipped.x }),
                moved,
                0.1,
                &mut budget,
            )?;
            assert_eq!(counted.dels, [bucketed(ek_a, 1.0).bytes()]);
            assert_eq!(counted.puts, [node_key(ek_a).to_vec(), bucketed(ek_a, moved.r).bytes().to_vec()]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn signed_sweep_defers_self_and_back_edges_and_updates_budget_across_removal() {
    let engine = open_rank_test_sim("/sim-rank-sweep");
    let mut ops = Vec::new();
    for id in ["a", "b", "c"] {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(id.into()),
            fields: vec![("name".into(), CanonicalValue::String(id.into()))],
        });
    }
    for id in ["a", "b", "c"] {
        ops.push(WireOp::Link {
            source: EntityTarget::ExternalId("b".into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId(id.into()),
            weight: None,
            info: None,
        });
    }
    engine.execute_batch(&ops).unwrap();
    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
    let spec = RankSpec { type_id: def.type_id, relations, weighted: *weighted };
    flush_rank(&engine, def.id).unwrap();
    for op in [
        WireOp::Trash { target: EntityTarget::ExternalId("b".into()) },
        WireOp::Restore { target: EntityTarget::ExternalId("b".into()) },
    ] {
        engine.execute_batch(&[op]).unwrap();
        let (ro, _) = engine.begin_read_pinned().unwrap();
        let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        assert!(check_rank(&ro, &engine.dbs(), Some(db), def.id, &def.name, spec).unwrap().is_empty());
    }

    let [a, b, c] = ["a", "b", "c"].map(|id| engine.get_row(id).unwrap().unwrap().key);
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let meta = RankMeta { damping: 0.5, epsilon: 0.1, node_count: 3 };
            let mut budget = RankBudget::new(meta);
            // B sends one unit to A, B and C. If all of them pass mass on, C (0.5) is ahead in this
            // sweep, and A and B (1.0 each) must wait until the next pass. If A and C are sinks,
            // they come after B, the larger one first.
            for (others, order) in [(1.0, [c, a, b]), (0.0, [b, a, c])] {
                txn.truncate(db)?;
                budget = RankBudget::new(meta);
                for (ek, r, out_weight) in [(a, 0.0, others), (b, 6.0, 3.0), (c, -0.5, others)] {
                    budget.replace(0.0, 0.0, 0.0, r)?;
                    save_node(
                        txn,
                        db,
                        ek,
                        None,
                        RankNode { x: 0.0, r, out_weight, weight_error: 0.0 },
                        meta.epsilon,
                        &mut budget,
                    )?;
                }
                budget.save(txn, db, meta)?;
                let mut ws = RankWorkingSet::new(meta.epsilon, budget, relations, *weighted);
                assert_eq!(ws.seed_from_dirty(txn, db, &[TAG_DIRTY], 2, &mut Vec::new())?, (2, None));
                let (source, delta, _) = ws.pop_max()?.unwrap();
                ws.push_to_neighbors(txn, dbs, db, source, delta * meta.damping)?;
                for expected in order {
                    let (idx, _, _) = ws.pop_max()?.unwrap();
                    assert_eq!(ws.nodes[idx.as_usize()].key, expected);
                }
            }
            // The same complete frontier with one sign uses maximum residual first.
            let old = load_node(txn, db, c)?.unwrap();
            let mut node = old.node;
            budget.add_residual(&mut node, 8.5)?;
            save_node(txn, db, c, Some(old), node, meta.epsilon, &mut budget)?;
            budget.save(txn, db, meta)?;
            let mut ws = RankWorkingSet::new(meta.epsilon, budget, relations, *weighted);
            ws.seed_from_dirty(txn, db, &[TAG_DIRTY], 3, &mut Vec::new())?;
            let (idx, _, _) = ws.pop_max()?.unwrap();
            assert_eq!(ws.nodes[idx.as_usize()].key, c);
            Ok(())
        })
        .unwrap();
}

#[test]
fn l1_budget_is_conservative_and_independent_of_update_order() {
    let meta = RankMeta::default();
    let rate = DEFAULT_TOLERANCE * (1.0 - meta.damping) / 2.0;
    let mut budget = RankBudget::new(meta);
    let empty = budget;
    // One and a half units of credit round down to one. Exactly one unit of
    // residual is covered, but the next representable magnitude costs two.
    let unit = 2f64.powi(-48);
    let x = 1.5 * unit / rate;
    for sign in [-1.0, 1.0] {
        let mut boundary = empty;
        boundary.replace(0.0, 0.0, x, sign * unit).unwrap();
        assert!(boundary.matches(empty));
        assert!(boundary.settled());
        boundary.replace(x, sign * unit, x, sign * unit.next_up()).unwrap();
        assert!(!boundary.settled());
    }

    let mut a = RankNode { x: 2.0, r: rate, out_weight: 1.0, weight_error: 0.0 };
    budget.replace(0.0, 0.0, a.x, a.r).unwrap();
    assert!(budget.settled());
    budget.add_residual(&mut a, -4.0 * rate).unwrap();
    assert!(!budget.settled());
    let before = budget;
    // Distinct magnitude residuals and opposite signs cause cancellation.
    // The fixed-point balance is computed from the current values alone.
    for i in 0..1_000 {
        let x = i as f64 + 1.0;
        budget.replace(0.0, 0.0, x, -x).unwrap();
        budget.replace(x, -x, 0.0, 0.0).unwrap();
    }
    assert!(budget.matches(before));
    budget.replace(a.x, a.r, 0.0, 0.0).unwrap();
    assert!(budget.matches(empty));
    budget.replace(0.0, 0.0, 1.0, rate.next_up()).unwrap();
    assert!(!budget.settled());
}

#[test]
fn publish_cell_layout_gates_old_readers_on_create_and_rebuild() {
    use crate::state::{BuildState, idx_state_key, read_build_state, write_build_state};
    let engine = open_rank_test_sim("/sim-rank-version");
    let id = engine.schema().indexes[0].id;
    let check = || {
        let (ro, _) = engine.begin_read_pinned().unwrap();
        let dbs = engine.dbs();
        let raw = ro.get(dbs.meta, &idx_state_key(id)).unwrap().unwrap();
        // Model the old read_build_state decoder used before touching order keys.
        assert!(serde_json::from_slice::<BuildState>(&raw).is_err());
        assert_eq!(read_build_state(&ro, &dbs, id).unwrap(), Some(BuildState::Ready));
    };
    check();
    // Start the rebuild with a legacy state to prove the swap publishes the gate.
    engine.run_maintenance_write(|txn, _, dbs| write_build_state(txn, dbs, id, &BuildState::Ready)).unwrap();
    ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).rebuild(&engine, Some(id)).unwrap();
    check();
}

#[test]
fn legacy_rank_meta_remains_readable_until_rebuild_and_checks_validate_the_extension() {
    for width in [24, 40, 41] {
        check_legacy_rebuild(width);
    }
}

fn check_legacy_rebuild(width: usize) {
    let engine = open_rank_test_sim("/sim-rank-legacy");
    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
    let spec = RankSpec { type_id: def.type_id, relations, weighted: *weighted };
    engine
        .run_maintenance_write(|txn, _, _| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let legacy = RankMeta { epsilon: 1e-6, ..RankMeta::default() };
            let mut raw = legacy.encode().to_vec();
            raw.resize(width, 0);
            if width == 41 {
                raw[40] = 1;
            }
            txn.put(db, &[TAG_META], &raw)?;
            Ok(())
        })
        .unwrap();
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("a".into()),
            fields: vec![("name".into(), CanonicalValue::String("a".into()))],
        }])
        .unwrap();
    let key = engine.get_row("a").unwrap().unwrap().key;
    {
        let (txn, _) = engine.begin_read_pinned().unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let n = load_node(&txn, db, key).unwrap().unwrap();
        let queued = if width == 41 { bucketed(key, n.r) } else { DirtyKey::Legacy(dirty_key(key)) };
        assert!(txn.get(db, queued.bytes()).unwrap().is_some());
        assert_eq!(scan_ranked(&txn, db, false, None).unwrap(), [(key, n.x)]);
        assert_eq!(rank_health_in_txn(&txn, db).unwrap().dirty_count, 1);
        assert!(check_rank(&txn, &engine.dbs(), Some(db), def.id, &def.name, spec).unwrap().is_empty());
    }
    assert_eq!(flush_rank(&engine, def.id).unwrap(), 1);
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let check = |txn: &_| check_rank(txn, dbs, Some(db), def.id, &def.name, spec);
            let old = txn.get(db, &[TAG_META])?.unwrap();
            assert_eq!(old.len(), width);
            assert!(txn.get(db, &dirty_key(key))?.is_none());
            assert_eq!(RankMeta::decode(&old)?.0.epsilon, 1e-6);
            assert!(check(txn)?.is_empty());
            rebuild_in_txn(txn, dbs, db, def.type_id, relations, *weighted, false)?;
            let node = load_node(txn, db, key)?.unwrap();
            assert!(txn.get(db, bucketed(key, node.r).bytes())?.is_some());
            assert!(txn.get(db, &dirty_key(key))?.is_none());
            let mut raw = txn.get(db, &[TAG_META])?.unwrap().to_vec();
            assert_eq!(raw.len(), 49);
            assert_eq!(raw[40], 4, "a deferred rebuild has computed no score yet");
            let mut preview = raw.clone();
            preview[40] = 2;
            assert!(RankMeta::decode(&preview).unwrap_err().message.contains("rebuild"));
            let mut unknown = raw.clone();
            unknown[40] = 255;
            assert_eq!(RankMeta::decode(&unknown).unwrap_err().code, ErrorCode::Corrupted);
            assert!(check(txn)?.is_empty());
            raw[24] ^= 1;
            txn.put(db, &[TAG_META], &raw)?;
            assert!(check(txn)?.iter().any(|m| m.detail.contains("L1 budget")));
            assert_eq!(RankMeta::decode(&raw[..39]).unwrap_err().code, ErrorCode::Corrupted);
            Ok(())
        })
        .unwrap();
}

#[test]
fn dirty_bucket_encoding_orders_magnitudes_then_keys_and_validates_layout() {
    let key = EntityKey(u64::MAX);
    let first = bucketed(key, 1.0);
    let layout = RankLayout::Bucketed;
    assert_eq!(first.bytes(), &[TAG_DIRTY, 0x80, 0x1f, 255, 255, 255, 255, 255, 255, 255, 255]);
    assert_eq!(DirtyKey::parse(layout, first.bytes()).unwrap(), key);
    assert_eq!(first, bucketed(key, -1.03125_f64.next_down()));
    assert!(bucketed(key, 1.03125).bytes() < bucketed(EntityKey(0), 1.0).bytes());
    assert!(bucketed(EntityKey(0), 1.0).bytes() < first.bytes());
    assert_eq!(inv_dirty_bucket(1.0) - inv_dirty_bucket(-2.0), 32);
    assert_eq!(DirtyKey::queued(layout, key, -1.0, 1.0), None);
    assert_eq!(DirtyKey::queued(layout, key, 1.0_f64.next_up(), 1.0), Some(first));
    for (layout, bad) in [
        (RankLayout::Legacy, first.bytes()),
        (layout, &dirty_key(key)),
        (layout, &[TAG_NODES; 11]),
        (layout, &[TAG_DIRTY; 12]),
    ] {
        assert_eq!(DirtyKey::parse(layout, bad).unwrap_err().code, ErrorCode::Corrupted);
    }
}

#[test]
fn partial_drain_prioritizes_high_keys_with_large_residuals_and_reports_wrong_buckets() {
    let engine = open_rank_test_sim("/sim-rank-priority");
    let ops: Vec<_> = (0..100)
        .map(|i| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d{i}")),
            fields: vec![("name".into(), CanonicalValue::String(format!("d{i}")))],
        })
        .collect();
    engine.execute_batch(&ops).unwrap();
    let mut keys: Vec<_> = (0..100).map(|i| engine.get_row(&format!("d{i}")).unwrap().unwrap().key).collect();
    keys.sort_unstable();
    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
    let spec = RankSpec { type_id: def.type_id, relations, weighted: *weighted };
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let (meta, mut budget) = load_rank_state(txn, db)?;
            let small = 2.0 * meta.epsilon;
            for &ek in &keys[..90] {
                let old = load_node(txn, db, ek)?.unwrap();
                let node = RankNode { x: 1.0 - meta.damping - small, r: small, ..old.node };
                budget.replace(old.x, old.r, node.x, node.r)?;
                save_node(txn, db, ek, Some(old), node, meta.epsilon, &mut budget)?;
            }
            budget.save(txn, db, meta)?;
            let check = |txn: &_| check_rank(txn, dbs, Some(db), def.id, &def.name, spec);
            assert_eq!(rank_health_in_txn(txn, db)?.dirty_count, 100);
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, relations, *weighted, 10)?, 10);
            assert_eq!(LAST_DRAIN_REFILLS.with(|v| v.borrow().clone()), [(0, 10)]);
            assert_eq!(rank_health_in_txn(txn, db)?.dirty_count, 90);
            for (i, &ek) in keys.iter().enumerate() {
                assert_eq!(load_node(txn, db, ek)?.unwrap().r, if i < 90 { small } else { 0.0 });
            }
            assert!(check(txn)?.is_empty());
            for &ek in &keys[..18] {
                txn.put(db, bucketed(ek, 1.0).bytes(), &[])?;
            }
            let mismatches = check(txn)?;
            assert_eq!(mismatches.len(), 16);
            assert!(mismatches.iter().all(|m| m.detail.contains("wrong TAG_DIRTY bucket")));
            Ok(())
        })
        .unwrap();
}

#[test]
fn refill_after_max_key_preserves_redirty_and_repairs_stale_buckets() {
    let engine = open_rank_test_sim("/sim-rank-bucket-refill");
    let mut ops = Vec::new();
    for id in ["a", "b", "c"] {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(id.into()),
            fields: vec![("name".into(), CanonicalValue::String(id.into()))],
        });
    }
    for id in ["a", "c"] {
        ops.push(WireOp::Link {
            source: EntityTarget::ExternalId(id.into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId("b".into()),
            weight: None,
            info: None,
        });
    }
    engine.execute_batch(&ops).unwrap();
    let [a, b, c] = ["a", "b", "c"].map(|id| engine.get_row(id).unwrap().unwrap().key);
    assert!(a < b && b < c);
    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let meta = RankMeta { damping: 0.995, epsilon: 0.1, node_count: 3 };
            let seed = |txn: &mut _, br, cr| -> Result<()> {
                let mut budget = RankBudget::new(meta);
                for (ek, r, out_weight) in [(a, 1.0, 1.0), (b, br, 0.0), (c, cr, 1.0)] {
                    budget.replace(0.0, 0.0, 0.0, r)?;
                    save_node(
                        txn,
                        db,
                        ek,
                        None,
                        RankNode { x: 0.0, r, out_weight, weight_error: 0.0 },
                        meta.epsilon,
                        &mut budget,
                    )?;
                }
                budget.save(txn, db, meta)
            };

            // First slice ends at the last possible entity in A's bucket.
            // A cancels B before its entry is scanned. A later refill finds C,
            // which makes B dirty in its original bucket with the opposite sign.
            txn.truncate(db)?;
            seed(txn, -meta.damping, meta.damping)?;
            let dangling = bucketed(EntityKey(u64::MAX), 1.0);
            txn.put(db, dangling.bytes(), &[])?;
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, relations, *weighted, 2)?, 2);
            assert_eq!(LAST_DRAIN_REFILLS.with(|v| v.borrow().clone()), [(0, 2), (1, 1)]);
            assert!(txn.get(db, dangling.bytes())?.is_none());
            let residual = load_node(txn, db, b)?.unwrap().r;
            assert_eq!(residual, meta.damping * meta.damping);
            assert_eq!(bucketed(b, residual), bucketed(b, -meta.damping));
            assert!(txn.get(db, bucketed(b, residual).bytes())?.is_some());
            assert_eq!(rank_health_in_txn(txn, db)?.dirty_count, 1);

            // C has only a stale entry. A's push makes B outrank C, which
            // stays untouched. The drain must restore C's canonical key.
            txn.truncate(db)?;
            seed(txn, 0.0, 0.2)?;
            txn.del(db, bucketed(c, 0.2).bytes())?;
            txn.put(db, bucketed(c, 0.5).bytes(), &[])?;
            assert_eq!(rank_health_in_txn(txn, db).unwrap_err().code, ErrorCode::Corrupted);
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, relations, *weighted, 2)?, 2);
            assert!(txn.get(db, bucketed(c, 0.5).bytes())?.is_none());
            assert!(txn.get(db, bucketed(c, 0.2).bytes())?.is_some());
            assert_eq!(rank_health_in_txn(txn, db)?.dirty_count, 1);

            // A second, stale entry must not count or enqueue the same node twice.
            txn.put(db, bucketed(c, 0.5).bytes(), &[])?;
            let health = rank_health_in_txn(txn, db)?;
            assert_eq!((health.dirty_count, health.residual_l1), (1, 0.2));
            assert_eq!(drain_pushes_in_txn(txn, dbs, db, relations, *weighted, 3)?, 2);
            assert!(txn.get(db, bucketed(c, 0.5).bytes())?.is_none());
            assert!(txn.get(db, bucketed(c, 0.2).bytes())?.is_none());
            Ok(())
        })
        .unwrap();
}

#[test]
fn canceled_neighbors_share_one_refill() {
    let engine = open_rank_test_sim("/sim-rank-cancel-refill");
    let create = |i: usize| WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some(i.to_string()),
        fields: vec![("name".into(), CanonicalValue::String(i.to_string()))],
    };
    let id = |i: usize| EntityTarget::ExternalId(i.to_string());
    let link =
        |src, dst| WireOp::Link { source: id(src), rel_kind: "refs".into(), target: id(dst), weight: None, info: None };
    let n = 64;
    let larger = 3..3 + n;
    let smaller = larger.end..larger.end + 2 * n;
    let mut ops: Vec<_> = (1..smaller.end).map(create).collect();
    ops.extend(larger.clone().map(|i| link(1, i)));
    ops.extend(smaller.map(|i| link(2, i)));
    engine.execute_batch(&ops).unwrap();
    let schema = engine.schema();
    let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
    flush_rank(&engine, def.id).unwrap();

    // The new source cancels all n larger residuals in its first push.
    // Only one seed slot remains to reach the smaller residuals behind them.
    let mut changes = vec![create(0)];
    changes.extend([1, 2].map(|i| WireOp::Unlink { source: id(i), rel_kind: Some("refs".into()), target: None }));
    changes.extend(larger.map(|i| link(0, i)));
    engine.execute_batch(&changes).unwrap();
    assert_eq!(drain_rank_chunk(&engine, def.id, 2).unwrap(), 2);
    assert_eq!(LAST_DRAIN_REFILLS.with(|v| v.borrow().clone()), [(0, 2), (1, 1)]);

    let (ro, _) = engine.begin_read_pinned().unwrap();
    let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
    assert_eq!(rank_health_in_txn(&ro, db).unwrap().dirty_count, (2 * n - 1) as u64);
}

#[test]
fn sink_only_frontier_absorbs_the_dominant_change_in_either_key_order() {
    // Adding one edge moves ~1.18e-4 to the new target and takes ~1.39e-4 from the source.
    // Only these two need a push to meet the bound, not the other targets of the source.
    let n = 1_080;
    for new_target in [1, n + 1] {
        let engine = open_rank_test_sim("/sim-rank-sinks");
        let mut ops = Vec::new();
        for i in 0..=n + 1 {
            ops.push(WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(i.to_string()),
                fields: vec![("name".into(), CanonicalValue::String(i.to_string()))],
            });
        }
        let link = |i: usize| WireOp::Link {
            source: EntityTarget::ExternalId("0".into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId(i.to_string()),
            weight: None,
            info: None,
        };
        ops.extend((1..=n + 1).filter(|&i| i != new_target).map(link));
        engine.execute_batch(&ops).unwrap();
        let schema = engine.schema();
        let def = schema.indexes.iter().find(|i| i.name == "r").unwrap();
        flush_rank(&engine, def.id).unwrap();
        engine.execute_batch(&[link(new_target)]).unwrap();
        assert_eq!(flush_rank(&engine, def.id).unwrap(), 2);

        let key = engine.get_row(&new_target.to_string()).unwrap().unwrap().key;
        let (ro, _) = engine.begin_read_pinned().unwrap();
        let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let expected = 0.15 + 0.1275 / (n + 1) as f64;
        assert!((rank_of(&ro, db, key).unwrap().unwrap() - expected).abs() < 1e-12);
    }
}

#[test]
fn spread_graph_drain_respects_global_l1_budget_and_quantized_order_writes() {
    measure_spread(500);
    measure_spread(5000);
}

fn measure_spread(n: usize) {
    let engine = open_rank_test_sim("/sim-rank-spread");
    let mut ops = Vec::with_capacity(n * 4);
    for i in 0..n {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d{i}")),
            fields: vec![("name".into(), CanonicalValue::String(format!("d{i}")))],
        });
    }
    for i in 0..n {
        for step in [1usize, 7, 29] {
            ops.push(WireOp::Link {
                source: EntityTarget::ExternalId(format!("d{i}")),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId(format!("d{}", (i + step) % n)),
                weight: None,
                info: None,
            });
        }
    }
    engine.execute_batch(&ops).unwrap();
    let rank_id = engine.schema().indexes.iter().find(|i| i.name == "r").unwrap().id;
    flush_rank(&engine, rank_id).unwrap();

    engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("d0".into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId(format!("d{}", n / 2)),
            weight: None,
            info: None,
        }])
        .unwrap();
    let schema = engine.schema();
    let def = schema.index_by_id(rank_id).unwrap();
    let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
    let (pushes, _) = engine
        .run_maintenance_write(|txn, _, dbs| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let before: BTreeMap<_, _> = scan_ranked(txn, db, false, None)?.into_iter().collect();
            let mut counted = CountingKvMut { inner: txn, gets: Default::default(), puts: vec![], dels: vec![] };
            let pushes = drain_pushes_in_txn(&mut counted, dbs, db, relations, *weighted, FLUSH_PUSH_BUDGET)?;
            let puts = counted.puts.iter().filter(|k| k[0] == TAG_ORDER).count();
            let deletes = counted.dels.iter().filter(|k| k[0] == TAG_ORDER).count();
            assert_eq!(puts, deletes);
            let after = scan_ranked(txn, db, false, None)?;
            let moved = after.iter().filter(|(key, x)| before[key] != *x).count();
            eprintln!("order rewrites: {puts} of {moved} changed scores");
            assert!(puts > 0 && puts < moved);
            if n == 5000 {
                assert!(puts * 2 < moved, "over half the changed scores should stay in-cell");
            }
            for (key, score) in after {
                assert_eq!(rank_of(txn, db, key)?, Some(score));
            }
            Ok(pushes)
        })
        .unwrap();
    assert!(pushes <= 2_500, "expected global L1 budget stop to finish in <= 2500 pushes, took {pushes}");
    assert!(pushes > 0);
    assert_eq!(drain_rank_chunk_with_receipt(&engine, rank_id, 1).unwrap(), (0, None));

    let (ro, schema) = engine.begin_read_pinned().unwrap();
    let def = schema.index_by_id(rank_id).unwrap();
    let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
    assert_eq!(rank_health_in_txn(&ro, db).unwrap().dirty_count, 0);
    let mut dirty = ro.cursor(db).unwrap();
    assert!(dirty.seek_ge(&[TAG_DIRTY]).unwrap().is_some(), "a global stop leaves per-node work queued");
    let scores = scan_ranked(&ro, db, false, None).unwrap();
    let total = scores.iter().map(|(_, score)| score).sum::<f64>();
    let bound = 2.0 * l1_error_bound(&ro, db).unwrap() / total;
    eprintln!("spread graph: {pushes} pushes, normalized L1 error bound {bound}");
    assert!(bound <= DEFAULT_TOLERANCE);

    // Independent power iteration on the final graph, including the new link.
    let mut reference = vec![1.0; n];
    for _ in 0..200 {
        let mut next = vec![1.0 - DEFAULT_DAMPING; n];
        for (i, score) in reference.iter().enumerate() {
            let mass = DEFAULT_DAMPING * score / if i == 0 { 4.0 } else { 3.0 };
            for step in [1, 7, 29] {
                next[(i + step) % n] += mass;
            }
            if i == 0 {
                next[n / 2] += mass;
            }
        }
        reference = next;
    }
    let by_key: BTreeMap<_, _> = scores.into_iter().collect();
    let error: f64 = reference
        .iter()
        .enumerate()
        .map(|(i, exact)| {
            let raw = ro.get(engine.dbs().ext_id, format!("d{i}").as_bytes()).unwrap().unwrap();
            let key = EntityKey(u64::from_le_bytes(raw.as_ref().try_into().unwrap()));
            (by_key[&key] / total - exact / n as f64).abs()
        })
        .sum();
    assert!(error <= bound + 1e-12, "normalized error {error} exceeds bound {bound}");

    // Remove a node whose secondary key is still at the original score.
    // A deletion using the current score would orphan that key.
    let (id, key) = (0..n)
        .find_map(|i| {
            let id = format!("d{i}");
            let raw = ro.get(engine.dbs().ext_id, id.as_bytes()).unwrap().unwrap();
            let key = EntityKey(u64::from_le_bytes(raw.as_ref().try_into().unwrap()));
            let stored = load_node(&ro, db, key).unwrap().unwrap();
            (stored.indexed_x != stored.x).then_some((id, key))
        })
        .unwrap();
    let indexed_x = load_node(&ro, db, key).unwrap().unwrap().indexed_x;
    let spec = RankSpec { type_id: def.type_id, relations, weighted: *weighted };
    assert!(check_rank(&ro, &engine.dbs(), Some(db), def.id, &def.name, spec).unwrap().is_empty());
    drop(ro);
    if n == 500 {
        engine
            .run_maintenance_write(|txn, _, dbs| {
                let (meta, budget) = load_rank_state(txn, db)?;
                let mut unmarked = budget;
                unmarked.layout = RankLayout::Cells(0);
                unmarked.save(txn, db, meta)?;
                let issues = check_rank(txn, dbs, Some(db), def.id, &def.name, spec)?;
                assert!(issues.iter().any(|m| m.detail.contains("rank order score key mismatch")));
                budget.save(txn, db, meta)
            })
            .unwrap();
    }
    engine.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId(id) }]).unwrap();
    let (ro, _) = engine.begin_read_pinned().unwrap();
    assert!(ro.get(db, &order_key(indexed_x, key)).unwrap().is_none());
    assert!(load_node(&ro, db, key).unwrap().is_none());
    assert!(check_rank(&ro, &engine.dbs(), Some(db), def.id, &def.name, spec).unwrap().is_empty());
}

fn open_rank_test_sim(_dir: &str) -> Engine<SimKvStore, SimClock> {
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, clock, reg, false).unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes
        .insert("r".into(), RawIndex { kind: RawIndexKind::Rank { relations: vec!["refs".into()], weighted: false } });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "refs".into(),
        RawRelation { cardinality: Cardinality::ManyToMany, acyclic: false, weighted: false, ..Default::default() },
    );
    engine.set_schema(&RawSchema { types, relations }).unwrap();
    engine
}

#[test]
fn check_rank_detects_spurious_dangling_and_corrupt_tag_dirty_entries() {
    let engine = open_rank_test_sim("/sim-rank-dirty-check");
    let mut ops = Vec::new();
    for i in 0..20 {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d{i}")),
            fields: vec![("name".into(), CanonicalValue::String(format!("d{i}")))],
        });
    }
    ops.push(WireOp::Link {
        source: EntityTarget::ExternalId("d0".into()),
        rel_kind: "refs".into(),
        target: EntityTarget::ExternalId("d1".into()),
        weight: None,
        info: None,
    });
    engine.execute_batch(&ops).unwrap();
    let rank_id = engine.schema().indexes.iter().find(|i| i.name == "r").unwrap().id;
    flush_rank(&engine, rank_id).unwrap();

    let keys: Vec<EntityKey> = (0..20).map(|i| engine.get_row(&format!("d{i}")).unwrap().unwrap().key).collect();
    let d0 = keys[0];
    let run_check = || -> Vec<IndexMismatch> {
        engine
            .run_maintenance_write(|txn, schema, dbs| {
                let def = schema.index_by_id(rank_id).unwrap();
                let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
                check_rank(
                    txn,
                    dbs,
                    Some(db),
                    rank_id,
                    &def.name,
                    RankSpec { type_id: def.type_id, relations, weighted: *weighted },
                )
            })
            .unwrap()
            .0
    };
    assert!(run_check().is_empty());

    // 1. Spurious clean node at *exactly* `meta.epsilon` left in TAG_DIRTY must be caught (`<= eps`),
    // and 18 spurious clean entries must stop at the 16-mismatch cap (`mismatches.len() >= 16`).
    let mut orig_d0 = None;
    engine
        .run_maintenance_write(|txn, schema, _dbs| {
            let def = schema.index_by_id(rank_id).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let meta = load_meta(txn, db)?;
            let mut n0 = load_node(txn, db, d0)?.expect("d0 node").node;
            orig_d0 = Some(n0);
            n0.r = meta.epsilon;
            txn.put(db, &node_key(d0), &n0.encode())?;
            txn.put(db, bucketed(d0, 0.5).bytes(), &[])?;
            Ok(())
        })
        .unwrap();
    let m_eps = run_check();
    assert!(
        m_eps.iter().any(|m| m.detail.contains("spurious clean node")),
        "expected spurious clean node mismatch at |r| == eps, got: {m_eps:?}"
    );
    engine
        .run_maintenance_write(|txn, schema, _dbs| {
            let def = schema.index_by_id(rank_id).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            txn.put(db, &node_key(d0), &orig_d0.unwrap().encode())?;
            for &ek in &keys[..18] {
                txn.put(db, bucketed(ek, 0.5).bytes(), &[])?;
            }
            Ok(())
        })
        .unwrap();
    let m_cap_spurious = run_check();
    assert_eq!(m_cap_spurious.len(), 16, "spurious clean TAG_DIRTY cap must be 16: {m_cap_spurious:?}");

    // 2. 18 dangling EntityKeys in TAG_DIRTY must be caught and capped at 16.
    engine
        .run_maintenance_write(|txn, schema, _dbs| {
            let def = schema.index_by_id(rank_id).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            for &ek in &keys[..18] {
                txn.del(db, bucketed(ek, 0.5).bytes())?;
            }
            for i in 0..18u64 {
                txn.put(db, bucketed(EntityKey(999_000 + i), 0.5).bytes(), &[])?;
            }
            Ok(())
        })
        .unwrap();
    let m2 = run_check();
    assert_eq!(m2.len(), 16, "dangling TAG_DIRTY cap must be 16: {m2:?}");
    assert!(m2.iter().all(|m| m.detail.contains("dangling dirty rank entry")));

    // 3. Dirty node (`|r| > eps`) missing from TAG_DIRTY must be caught by forward coverage check.
    engine
        .run_maintenance_write(|txn, schema, _dbs| {
            let def = schema.index_by_id(rank_id).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            for i in 0..18u64 {
                txn.del(db, bucketed(EntityKey(999_000 + i), 0.5).bytes())?;
            }
            let meta = load_meta(txn, db)?;
            let mut n0 = load_node(txn, db, d0)?.expect("d0 node").node;
            n0.r = meta.epsilon * 2.0;
            txn.put(db, &node_key(d0), &n0.encode())?;
            Ok(())
        })
        .unwrap();
    let m_missing = run_check();
    assert!(
        m_missing.iter().any(|m| m.detail.contains("missing from TAG_DIRTY")),
        "expected missing from TAG_DIRTY mismatch, got: {m_missing:?}"
    );

    // 4. Corrupt-length key in TAG_DIRTY must be caught by check_rank.
    engine
        .run_maintenance_write(|txn, schema, _dbs| {
            let def = schema.index_by_id(rank_id).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            txn.put(db, &node_key(d0), &orig_d0.unwrap().encode())?;
            txn.put(db, &[TAG_DIRTY, 1, 2, 3], &[])?;
            Ok(())
        })
        .unwrap();
    let m3 = run_check();
    assert!(
        m3.iter().any(|m| m.detail.contains("corrupt dirty rank key")),
        "expected corrupt dirty rank key mismatch, got: {m3:?}"
    );
}

#[test]
fn check_rank_names_each_node_with_a_wrong_residual_up_to_sixteen_findings() {
    let engine = open_rank_test_sim("/sim-rank-residuals");
    let create = |i| WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some(format!("d{i}")),
        fields: vec![("name".into(), CanonicalValue::String("d".into()))],
    };
    engine.execute_batch(&(0..20).map(create).collect::<Vec<_>>()).unwrap();
    let rank_id = engine.schema().indexes.iter().find(|i| i.name == "r").unwrap().id;
    flush_rank(&engine, rank_id).unwrap();
    let keys: Vec<EntityKey> = (0..20).map(|i| engine.get_row(&format!("d{i}")).unwrap().unwrap().key).collect();

    for (wrong, found) in [(0, 0), (3, 3), (20, 15)] {
        let (findings, _) = engine
            .run_maintenance_write(|txn, schema, dbs| {
                let def = schema.index_by_id(rank_id).unwrap();
                let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                // Small enough for the node to need no drain, and more than rounding explains.
                let off_by = load_meta(txn, db)?.epsilon / 2.0;
                for &key in &keys[..wrong] {
                    let mut node = load_node(txn, db, key)?.expect("a node").node;
                    node.r = off_by;
                    txn.put(db, &node_key(key), &node.encode())?;
                }
                let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
                let spec = RankSpec { type_id: def.type_id, relations, weighted: *weighted };
                check_rank(txn, dbs, Some(db), rank_id, &def.name, spec)
            })
            .unwrap();
        let residuals: Vec<&str> =
            findings.iter().map(|m| m.detail.as_str()).filter(|d| d.contains("ZLG residual")).collect();
        assert_eq!(residuals.len(), found, "{findings:?}");
        for key in keys[..wrong].iter().take_while(|_| wrong == found) {
            assert_eq!(residuals.iter().filter(|d| d.contains(&format!("on {key:?}:"))).count(), 1, "{residuals:?}");
        }
        // The sum of all residuals no longer adds up either, which is a finding of its own.
        assert_eq!(findings.len(), if wrong == 0 { 0 } else { found + 1 }, "{findings:?}");
    }
}

#[test]
fn parallel_edges_coalesce_and_dense_drain_bounds_indexed_heap_and_refill() {
    // Verify normalized_transitions coalesces parallel edges to the same destination.
    let probs = normalized_transitions(&[(EntityKey(3), 1.0), (EntityKey(1), 2.0), (EntityKey(3), 3.0)]);
    for none in [&[][..], &[(EntityKey(1), 0.0)], &[(EntityKey(1), 1.0), (EntityKey(2), f64::INFINITY)]] {
        assert_eq!(normalized_transitions(none), []);
    }
    assert_eq!(probs.len(), 2);
    assert_eq!(probs[0].0, EntityKey(1));
    assert!((probs[0].1 - (2.0 / 6.0)).abs() < 1e-12);
    assert_eq!(probs[1].0, EntityKey(3));
    assert!((probs[1].1 - (4.0 / 6.0)).abs() < 1e-12);

    // 1. Dense 260-node graph with out-degree 64 per node: with the 4-ary indexed heap,
    // each vertex occupies at most one slot so peak heap size is strictly `<= n` (zero stale entries).
    let engine = open_rank_test_sim("/sim-rank-dense-compact");
    let n = 260usize;
    let deg = 64usize;
    let mut ops = Vec::with_capacity(n + n * deg);
    for i in 0..n {
        ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("c{i}")),
            fields: vec![("name".into(), CanonicalValue::String(format!("c{i}")))],
        });
    }
    for i in 0..n {
        for step in 1..=deg {
            ops.push(WireOp::Link {
                source: EntityTarget::ExternalId(format!("c{i}")),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId(format!("c{}", (i + step) % n)),
                weight: None,
                info: None,
            });
        }
    }
    engine.execute_batch(&ops).unwrap();
    let rank_id = engine.schema().indexes.iter().find(|i| i.name == "r").unwrap().id;
    let pushes = drain_rank_chunk(&engine, rank_id, 600).unwrap();
    assert_eq!(pushes, 600);
    let peak_heap = LAST_DRAIN_PEAK_HEAP.with(|c| c.get());
    assert!(peak_heap > 0 && peak_heap <= n, "indexed heap peak {peak_heap} must stay strictly within 1..={n}");

    let mismatches = engine
        .run_maintenance_write(|txn, schema, dbs| {
            let def = schema.index_by_id(rank_id).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
            check_rank(
                txn,
                dbs,
                Some(db),
                rank_id,
                &def.name,
                RankSpec { type_id: def.type_id, relations, weighted: *weighted },
            )
        })
        .unwrap()
        .0;
    assert!(mismatches.is_empty(), "dense partial drain check_rank mismatches: {mismatches:?}");

    // 2. Make 22 of 30 isolated nodes dirty and place 4 clean and 4 dangling
    // keys ahead of them in TAG_DIRTY. With `max_pushes = 10`, refill #1 scans 10 keys
    // (8 stale + 2 dirty -> 2 pushes), and refill #2 MUST scan only `max_pushes - pushes = 8` keys!
    let eng_refill = open_rank_test_sim("/sim-rank-refill-bound");
    let r_ops: Vec<WireOp> = (0..30)
        .map(|i| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("r{i}")),
            fields: vec![("name".into(), CanonicalValue::String(format!("r{i}")))],
        })
        .collect();
    eng_refill.execute_batch(&r_ops).unwrap();
    let rid = eng_refill.schema().indexes.iter().find(|i| i.name == "r").unwrap().id;
    flush_rank(&eng_refill, rid).unwrap();
    let mut rkeys: Vec<EntityKey> =
        (0..30).map(|i| eng_refill.get_row(&format!("r{i}")).unwrap().unwrap().key).collect();
    rkeys.sort_unstable();
    eng_refill
        .run_maintenance_write(|txn, schema, _dbs| {
            let def = schema.index_by_id(rid).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            for &ek in &rkeys[..4] {
                txn.put(db, bucketed(ek, 1.0).bytes(), &[])?;
            }
            for i in 0..4 {
                txn.put(db, bucketed(EntityKey(1_000 + i), 1.0).bytes(), &[])?;
            }
            let (meta, mut budget) = load_rank_state(txn, db)?;
            for &ek in &rkeys[8..] {
                let mut node = load_node(txn, db, ek)?.expect("node").node;
                budget.replace(node.x, node.r, node.x, 0.5)?;
                node.r = 0.5;
                txn.put(db, &node_key(ek), &node.encode())?;
                txn.put(db, bucketed(ek, 0.5).bytes(), &[])?;
            }
            budget.save(txn, db, meta)
        })
        .unwrap();
    let done = drain_rank_chunk(&eng_refill, rid, 10).unwrap();
    assert_eq!(done, 10);
    let refills = LAST_DRAIN_REFILLS.with(|v| v.borrow().clone());
    assert_eq!(refills, vec![(0, 10), (2, 8)], "second refill must scan only max_pushes - pushes (8), got {refills:?}");
}

#[test]
fn stage1c2b_check_rank_reports_corrupt_meta_corrupt_node_and_stray_keys() {
    let eng = open_rank_test_sim("/sim-rank-h6");
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d1".into()),
        fields: vec![("name".into(), CanonicalValue::String("d1".into()))],
    }])
    .unwrap();
    let rid = eng.schema().indexes.iter().find(|i| i.name == "r").unwrap().id;
    let ek = eng.get_row("d1").unwrap().unwrap().key;
    flush_rank(&eng, rid).unwrap();

    let run_check = || {
        eng.run_maintenance_write(|txn, schema, dbs| {
            let def = schema.index_by_id(rid).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
            check_rank(
                txn,
                dbs,
                Some(db),
                rid,
                &def.name,
                RankSpec { type_id: def.type_id, relations, weighted: *weighted },
            )
        })
        .unwrap()
        .0
    };
    assert!(run_check().is_empty());

    // 1. Stray key under unknown tag (0xFF) is caught by `txn.entries(db)` total check.
    eng.run_maintenance_write(|txn, schema, _dbs| {
        let def = schema.index_by_id(rid).unwrap();
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        txn.put(db, &[0xFF, 0x01], b"stray")?;
        Ok(())
    })
    .unwrap();
    let m_stray = run_check();
    assert!(m_stray.iter().any(|m| m.detail.contains("stray")), "got {m_stray:?}");
    eng.run_maintenance_write(|txn, schema, _dbs| {
        let def = schema.index_by_id(rid).unwrap();
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        txn.del(db, &[0xFF, 0x01])?;
        Ok(())
    })
    .unwrap();
    assert!(run_check().is_empty());

    // 2. Corrupt `RankNode` value reports `IndexMismatch` instead of returning `Err(Corrupted)`.
    let saved_node = eng
        .run_maintenance_write(|txn, schema, _dbs| {
            let def = schema.index_by_id(rid).unwrap();
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let prev = txn.get(db, &node_key(ek))?.unwrap().into_owned();
            txn.put(db, &node_key(ek), &[0xAA, 0xBB])?;
            Ok(prev)
        })
        .unwrap()
        .0;
    let m_node = run_check();
    assert!(m_node.iter().any(|m| m.detail.contains("corrupt rank node value")), "got {m_node:?}");
    eng.run_maintenance_write(|txn, schema, _dbs| {
        let def = schema.index_by_id(rid).unwrap();
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        txn.put(db, &node_key(ek), &saved_node)?;
        Ok(())
    })
    .unwrap();

    // 3. Corrupt `RankMeta` value reports `IndexMismatch` instead of returning `Err(Corrupted)`.
    eng.run_maintenance_write(|txn, schema, _dbs| {
        let def = schema.index_by_id(rid).unwrap();
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        txn.put(db, &[TAG_META], &[0x01, 0x02])?;
        Ok(())
    })
    .unwrap();
    let m_meta = run_check();
    assert!(m_meta.iter().any(|m| m.detail.contains("corrupt rank meta")), "got {m_meta:?}");
}

#[test]
fn stage3b_check_rank_flags_non_empty_order_and_dirty_values_without_hiding_stray_keys() {
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_000);
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let eng = Engine::open_with_options(store, clock, reg, false).unwrap();

    let raw = RawSchema {
        types: BTreeMap::from([(
            "Node".into(),
            RawType {
                fields: BTreeMap::from([(
                    "name".into(),
                    RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                )]),
                indexes: BTreeMap::from([(
                    "r".into(),
                    RawIndex { kind: RawIndexKind::Rank { relations: vec!["refs".into()], weighted: false } },
                )]),
                ..Default::default()
            },
        )]),
        relations: BTreeMap::from([(
            "refs".into(),
            RawRelation { cardinality: Cardinality::ManyToMany, acyclic: false, weighted: false, ..Default::default() },
        )]),
    };
    eng.set_schema(&raw).unwrap();
    eng.execute_batch(&[WireOp::Create {
        type_name: "Node".into(),
        external_id: Some("n1".into()),
        fields: vec![("name".into(), CanonicalValue::String("one".into()))],
    }])
    .unwrap();
    let ek = eng.get_row("n1").unwrap().unwrap().key;
    let rid = eng.schema().indexes[0].id;
    flush_rank(&eng, rid).unwrap();

    eng.run_maintenance_write(|txn, schema, _dbs| {
        let def = schema.index_by_id(rid).unwrap();
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        let node = RankNode::decode(&txn.get(db, &node_key(ek))?.unwrap())?;
        txn.put(db, &order_key(node.x, ek), b"non-empty-order")?;
        txn.put(db, bucketed(ek, 0.5).bytes(), b"non-empty-dirty")?;
        txn.put(db, &[0xFF, 0x01], b"stray-tag")?;
        Ok(())
    })
    .unwrap();

    let mismatches = eng
        .with_read_pinned(|ro, schema| {
            let def = schema.index_by_id(rid).unwrap();
            let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?;
            let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
            check_rank(
                ro,
                &eng.dbs(),
                db,
                rid,
                &def.name,
                RankSpec { type_id: def.type_id, relations, weighted: *weighted },
            )
        })
        .unwrap();
    assert!(mismatches.iter().any(|m| m.detail.contains("non-empty")), "got {mismatches:?}");
    assert!(mismatches.iter().any(|m| m.detail.contains("stray")), "got {mismatches:?}");

    // Inject 17 corrupt `TAG_ORDER` keys (short keys) and 17 corrupt `TAG_DIRTY` keys to verify
    // the `mismatches.len() >= 16` cap never exceeds 16.
    eng.run_maintenance_write(|txn, schema, _dbs| {
        let def = schema.index_by_id(rid).unwrap();
        let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
        for i in 0u8..17 {
            txn.put(db, &[TAG_ORDER, i], b"x")?;
            txn.put(db, &[TAG_DIRTY, i], b"y")?;
        }
        Ok(())
    })
    .unwrap();
    let capped = eng
        .with_read_pinned(|ro, schema| {
            let def = schema.index_by_id(rid).unwrap();
            let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?;
            let IndexKind::Rank { relations, weighted } = &def.kind else { unreachable!() };
            check_rank(
                ro,
                &eng.dbs(),
                db,
                rid,
                &def.name,
                RankSpec { type_id: def.type_id, relations, weighted: *weighted },
            )
        })
        .unwrap();
    assert_eq!(capped.len(), 16, "check_rank must cap mismatches at 16: {capped:?}");
}

#[test]
fn decode_inv_sortable_f64_round_trips_and_scan_ranked_does_zero_node_gets() {
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{KvStore, KvWrite};

    let samples =
        [f64::MIN, -1e100, -1.0, -f64::MIN_POSITIVE, -0.0, 0.0, f64::MIN_POSITIVE, 0.15, 1.0, 42.5, 1e100, f64::MAX];
    for v in samples {
        let encoded = inv_sortable_f64(v);
        let decoded = decode_inv_sortable_f64(encoded).unwrap();
        let expected = if v == 0.0 { 0.0 } else { v };
        assert_eq!(decoded.to_bits(), expected.to_bits(), "round-trip failed for {v}");
    }
    // Non-finite encoded scores (NaN, +/-Inf) must fail closed as Corrupted.
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let bits = bad.to_bits();
        let ordered = if (bits >> 63) != 0 { !bits } else { bits ^ (1u64 << 63) };
        let raw = (!ordered).to_be_bytes();
        assert_eq!(decode_inv_sortable_f64(raw).unwrap_err().code, ErrorCode::Corrupted);
    }

    // Write ONLY `TAG_ORDER` keys (no `TAG_NODES` entries at all!): `scan_ranked` must still
    // return exact scores in descending and ascending order without performing any `TAG_NODES` get.
    let store = SimKvStore::new(SimKvConfig::default());
    let mut rw = store.begin_write().unwrap();
    let db = rw.open_subdb("rank_zero_get", DbFlags::DEFAULT).unwrap();
    rw.put(db, &order_key(2.5, EntityKey(1)), &[]).unwrap();
    rw.put(db, &order_key(0.15, EntityKey(2)), &[]).unwrap();
    rw.put(db, &order_key(-1.25, EntityKey(3)), &[]).unwrap();
    rw.commit().unwrap();

    let ro = store.begin_read().unwrap();
    assert_eq!(
        scan_ranked(&ro, db, false, None).unwrap(),
        vec![(EntityKey(1), 2.5), (EntityKey(2), 0.15), (EntityKey(3), -1.25)]
    );
    assert_eq!(scan_ranked(&ro, db, true, Some(2)).unwrap(), vec![(EntityKey(3), -1.25), (EntityKey(2), 0.15)]);
    drop(ro);

    // `ordinal_rank_of`: O(log N) 0-based descending rank via `KvRead::count_in` on `TAG_ORDER`.
    let mut rw2 = store.begin_write().unwrap();
    save_legacy(&mut rw2, db, EntityKey(1), RankNode { x: 2.5, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1)
        .unwrap();
    save_legacy(&mut rw2, db, EntityKey(2), RankNode { x: 0.15, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1)
        .unwrap();
    save_legacy(&mut rw2, db, EntityKey(3), RankNode { x: -1.25, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1)
        .unwrap();
    rw2.commit().unwrap();

    struct UncountedRankRead<'a, R: KvRead>(&'a R);
    impl<R: KvRead> KvRead for UncountedRankRead<'_, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;
        fn get(
            &self,
            db: SubDbHandle,
            key: &[u8],
        ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, elmdb_storage::StorageError> {
            self.0.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, elmdb_storage::StorageError> {
            self.0.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, elmdb_storage::StorageError> {
            self.0.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.0.txnid()
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, elmdb_storage::StorageError> {
            self.0.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, elmdb_storage::StorageError> {
            self.0.is_integer_key(db)
        }
        fn count_in(
            &self,
            _db: SubDbHandle,
            _start: std::ops::Bound<&[u8]>,
            _end: std::ops::Bound<&[u8]>,
        ) -> std::result::Result<Option<u64>, elmdb_storage::StorageError> {
            Ok(None)
        }
    }

    let ro2 = store.begin_read().unwrap();
    assert_eq!(ordinal_rank_of(&ro2, db, EntityKey(1)).unwrap(), Some(Some(0)));
    assert_eq!(ordinal_rank_of(&ro2, db, EntityKey(2)).unwrap(), Some(Some(1)));
    assert_eq!(ordinal_rank_of(&ro2, db, EntityKey(3)).unwrap(), Some(Some(2)));
    assert_eq!(ordinal_rank_of(&ro2, db, EntityKey(999)).unwrap(), None);
    let unc = UncountedRankRead(&ro2);
    assert_eq!(ordinal_rank_of(&unc, db, EntityKey(2)).unwrap(), Some(None));
}

#[test]
fn order_cells_match_full_sort_for_both_directions_ordinals_and_page_limits() {
    use elmdb_storage::KvWrite;
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let db = txn.open_subdb("exact-order", DbFlags::DEFAULT).unwrap();
    let mut budget = RankBudget::new(RankMeta::default());
    let mut expected = vec![];
    // Multiple lookup batches per cell, ties, raw keys out of score order,
    // clean cells before and after, and a late winner for the smallest page.
    for i in 0..157u64 {
        let key = EntityKey(if i == 156 { u64::MAX } else { i });
        let base = match i {
            0 => 3.125,
            1 => -3.125,
            2 => 0.0,
            3..=79 => -1.0,
            _ => 1.0,
        };
        let initial = RankNode { x: base, r: 0.0, out_weight: 0.0, weight_error: 0.0 };
        save_node(&mut txn, db, key, None, initial, 0.1, &mut budget).unwrap();
        let score = if i < 3 { base } else { base + ((37 * i % 41) as f64 - 20.0) * 1e-5 };
        for x in [(base + score) / 2.0, score] {
            let old = load_node(&txn, db, key).unwrap().unwrap();
            save_node(&mut txn, db, key, Some(old), RankNode { x, ..initial }, 0.1, &mut budget).unwrap();
        }
        assert!(txn.get(db, &order_key(base, key)).unwrap().is_some());
        expected.push((key, score));
    }
    budget.save(&mut txn, db, RankMeta::default()).unwrap();
    txn.commit().unwrap();
    let ro = store.begin_read().unwrap();
    expected.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    for (rank, &(key, _)) in expected.iter().enumerate() {
        assert_eq!(ordinal_rank_of(&ro, db, key).unwrap(), Some(Some(rank as u64)));
    }
    // Multiple groups per batch, repeated keys and an absent node. A batch
    // can end within a score cell, even in the middle of an exact tie.
    let mut keys: Vec<_> = (0..=156).map(|i| EntityKey((i * 71) % 157)).collect();
    keys.extend([EntityKey(u64::MAX), EntityKey(5), EntityKey(5)]);
    let mut actual = Vec::new();
    ordinal_ranks_budgeted(&ro, db, &keys, &crate::ScanBudget::unbounded(), |key, rank| {
        actual.push((key, rank));
    })
    .unwrap();
    keys.sort_unstable();
    actual.sort_unstable();
    assert_eq!(keys.len(), actual.len());
    for (key, result) in keys.into_iter().zip(actual) {
        let rank = expected.iter().position(|&(k, _)| k == key).map(|r| r as u64);
        assert_eq!(result, (key, rank));
    }
    for reverse in [false, true] {
        if reverse {
            expected.reverse();
        }
        assert_eq!(scan_ranked(&ro, db, reverse, None).unwrap(), expected);
        for k in 0..=expected.len() {
            let mut used = 0;
            let mut scan = crate::ScanBudget::new(&mut used, k * 16, None);
            let got = scan_ranked_budgeted(&ro, db, reverse, Some(k), &mut scan).unwrap();
            assert_eq!(got, expected[..k], "reverse={reverse}, limit={k}");
            assert_eq!(used, k * 16);
        }
    }
    let mut used = 0;
    let mut scan = crate::ScanBudget::new(&mut used, 31, None);
    assert_eq!(scan_ranked_budgeted(&ro, db, false, Some(2), &mut scan).unwrap_err().code, ErrorCode::ResourceLimit);
    let cancel = std::sync::atomic::AtomicBool::new(true);
    let mut scan = crate::ScanBudget::new(&mut used, 4096, Some(&cancel));
    assert_eq!(scan_ranked_budgeted(&ro, db, false, Some(2), &mut scan).unwrap_err().code, ErrorCode::Cancelled);
}

#[test]
fn same_cell_moves_only_touch_nodes_and_crossings_remove_the_original_key() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let db = txn.open_subdb("rank-write-counts", DbFlags::DEFAULT).unwrap();
    let mut budget = RankBudget::new(RankMeta::default());
    let key = EntityKey(9);
    let node = RankNode { x: 1.0, r: 0.0, out_weight: 0.0, weight_error: 0.0 };
    save_node(&mut txn, db, key, None, node, 0.1, &mut budget).unwrap();
    let mut counted = CountingKvMut { inner: &mut txn, gets: Default::default(), puts: vec![], dels: vec![] };
    for i in 1..=100 {
        let old = load_node(&counted, db, key).unwrap().unwrap();
        let updated = RankNode { x: node.x - i as f64 * 1e-6, ..node };
        save_node(&mut counted, db, key, Some(old), updated, 0.1, &mut budget).unwrap();
    }
    assert_eq!(counted.puts, vec![node_key(key).to_vec(); 100]);
    assert!(counted.dels.is_empty());
    assert!(cells::marked(budget.layout, 1.0));
    assert!(!cells::marked(budget.layout, 1.0625));
    budget.save(&mut counted, db, RankMeta::default()).unwrap();
    assert_eq!(ordinal_rank_of(&counted, db, key).unwrap(), Some(None));
    assert_eq!(scan_ranked(&counted, db, false, None).unwrap(), [(key, 0.9999)]);
    let old = load_node(&counted, db, key).unwrap().unwrap();
    let original = counted.get(db, &node_key(key)).unwrap().unwrap().into_owned();
    counted.put(db, &node_key(key), &RankNode { x: 2.0, ..node }.encode()).unwrap();
    assert_eq!(scan_ranked(&counted, db, false, None).unwrap_err().code, ErrorCode::Corrupted);
    counted.put(db, &node_key(key), &original).unwrap();
    let moved = RankNode { x: 1.0625, ..node };
    counted.puts.clear();
    save_node(&mut counted, db, key, Some(old), moved, 0.1, &mut budget).unwrap();
    assert_eq!(counted.dels, [order_key(1.0, key).to_vec()]);
    assert_eq!(counted.puts, [order_key(moved.x, key).to_vec(), node_key(key).to_vec()]);
    assert_eq!(counted.get(db, &node_key(key)).unwrap().unwrap().len(), 24);
    assert_eq!(budget.layout, RankLayout::Cells(0));
    budget.save(&mut counted, db, RankMeta::default()).unwrap();
    assert_eq!(scan_ranked(&counted, db, true, None).unwrap(), [(key, moved.x)]);
}

#[test]
fn colliding_cells_release_their_shared_slot_only_after_the_last_correction() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let db = txn.open_subdb("rank-collisions", DbFlags::DEFAULT).unwrap();
    let mut budget = RankBudget::new(RankMeta::default());
    let set = |txn: &mut _, budget: &mut RankBudget, key, x| {
        let old = load_node(txn, db, key).unwrap();
        save_node(txn, db, key, old, RankNode { x, r: 0.0, out_weight: 0.0, weight_error: 0.0 }, 0.1, budget).unwrap();
    };
    // Powers of two are in distinct cells sharing a mask slot.
    for (key, base) in [(EntityKey(1), 1.0), (EntityKey(2), 2.0)] {
        set(&mut txn, &mut budget, key, base);
        set(&mut txn, &mut budget, key, base + 0.0001);
        set(&mut txn, &mut budget, key, base + 0.0002);
    }
    budget.save(&mut txn, db, RankMeta::default()).unwrap();
    let mut raw = txn.get(db, &[TAG_META]).unwrap().unwrap().to_vec();
    assert_eq!(raw.len(), 57);
    assert_eq!(RankMeta::decode(&raw).unwrap().1, budget);
    assert_eq!(RankMeta::decode(&raw[..49]).unwrap_err().code, ErrorCode::Corrupted);
    raw[49..].fill(0);
    assert_eq!(RankMeta::decode(&raw).unwrap_err().code, ErrorCode::Corrupted);
    set(&mut txn, &mut budget, EntityKey(1), 1.0);
    budget.save(&mut txn, db, RankMeta::default()).unwrap();
    assert_eq!(scan_ranked(&txn, db, false, Some(1)).unwrap(), [(EntityKey(2), 2.0002)]);
    set(&mut txn, &mut budget, EntityKey(2), 2.0);
    assert_eq!(budget.layout, RankLayout::Cells(0));
}

#[test]
fn order_cell_boundaries_and_invalid_extensions() {
    let x = 1.0f64;
    assert!(cells::same(x.next_down(), x.next_up()));
    assert!(cells::same(-x.next_up(), -x.next_down()));
    assert!(cells::same(-0.0, 0.0));
    assert!(cells::same(x, x + 0.00095));
    assert!(!cells::same(x, x + 0.001));
    assert!(!cells::same(x, x + 1.0 / 512.0));
    assert!(!cells::same(x - 1.0 / 1024.0, x));
    assert!(!cells::same(f64::MIN, f64::MAX));
    let node = RankNode { x, r: 0.0, out_weight: 1.0, weight_error: 0.0 };
    for invalid in [x, 2.0, f64::INFINITY, f64::NAN] {
        let mut bytes = node.encode().to_vec();
        bytes.extend_from_slice(&invalid.to_le_bytes());
        assert_eq!(StoredNode::decode(&bytes).unwrap_err().code, ErrorCode::Corrupted);
    }
    assert_eq!(cells::parse(&[TAG_ORDER; 16]).unwrap_err().code, ErrorCode::Corrupted);
}

/// The bytes after the tag byte and key of a node value: its original score and the error of its out weight.
fn extended(node: RankNode, tail: &[f64]) -> Vec<u8> {
    node.encode().into_iter().chain(tail.iter().flat_map(|v| v.to_le_bytes())).collect()
}

#[test]
fn a_node_takes_more_bytes_only_for_what_differs() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
    let key = EntityKey(7);
    engine
        .run_maintenance_write(|txn, _, _| {
            let db = txn.open_subdb("rank", elmdb_storage::DbFlags::DEFAULT)?;
            let near = 1.0f64.next_up();
            for (weight_error, indexed_x, len) in
                [(0.0, 1.0, 24), (0.0, near, 32), (1e-17, 1.0, 40), (1e-17, near, 40), (f64::MAX, 1.0, 40)]
            {
                let node = RankNode { x: 1.0, r: -0.25, out_weight: 3.5, weight_error };
                StoredNode { node, indexed_x }.save(txn, db, key)?;
                assert_eq!(txn.get(db, &node_key(key))?.unwrap().len(), len);
                let read = load_node(txn, db, key)?.unwrap();
                assert_eq!((read.node, read.indexed_x), (node, indexed_x));
            }
            Ok(())
        })
        .unwrap();

    let node = RankNode { x: 1.0, r: 0.0, out_weight: 1.0, weight_error: 0.0 };
    for tail in [
        &[1.0, 0.0][..],
        &[1.0, -0.0],
        &[1.0, -1e-17],
        &[1.0, f64::INFINITY],
        &[1.0, f64::NAN],
        &[2.0, 1e-17],
        &[f64::NAN, 1e-17],
        &[1.0, 1e-17, 1e-17],
    ] {
        assert_eq!(StoredNode::decode(&extended(node, tail)).unwrap_err().code, ErrorCode::Corrupted, "{tail:?}");
    }
}

/// `x` in units of 2^-72, of which it must be a multiple below 2^50.
fn fixed(x: f64) -> i128 {
    if x == 0.0 {
        return 0;
    }
    let bits = x.abs().to_bits();
    let (exponent, digits) = ((bits >> 52) as i32 - 1075 + 72, i128::from(bits & ((1 << 52) - 1) | 1 << 52));
    let scaled = if exponent < 0 { digits >> -exponent } else { digits << exponent };
    assert!(exponent >= 0 || scaled << -exponent == digits, "{x} is no multiple");
    if x < 0.0 { -scaled } else { scaled }
}

#[test]
fn a_weight_sum_is_never_further_off_than_it_says() {
    let unit = 2f64.powi(72);
    let mut rng = SimRng::seeded(3);
    let mut inexact = 0;
    for round in 0..400 {
        let mut weights: Vec<f64> = Vec::new();
        let mut node = RankNode { x: 0.0, r: 0.0, out_weight: 0.0, weight_error: 0.0 };
        for _ in 0..60 {
            let mut sum = WeightSum::after(&node);
            for _ in 0..1 + rng.gen_range(3) {
                if rng.gen_bool(2, 5) && !weights.is_empty() {
                    sum.add(-weights.swap_remove(rng.gen_range(weights.len())));
                } else {
                    let digits = 1.0 + (rng.next_u64() >> 12) as f64 * f64::EPSILON;
                    weights.push(digits * 2f64.powi(rng.gen_range(60) as i32 - 20));
                    sum.add(weights[weights.len() - 1]);
                }
            }
            (node.out_weight, node.weight_error) = sum.total();
            let exact: i128 = weights.iter().map(|&w| fixed(w)).sum();
            let off = (exact - fixed(node.out_weight)).unsigned_abs() as f64 / unit;
            assert!(off <= node.weight_error, "round {round}: off by {off}, not {}", node.weight_error);
            inexact += usize::from(off > 0.0);

            // Read from the start, it is as close as a number of its size can be.
            let (total, error) = WeightSum::of(weights.iter().copied());
            let off = (exact - fixed(total)).unsigned_abs() as f64 / unit;
            assert!(off <= error && error <= total * f64::EPSILON, "round {round}: off by {off}, not {error}");
        }
    }
    assert!(inexact > 10_000, "only {inexact} sums had to be rounded");
}

#[test]
fn whole_weights_add_up_exactly_and_a_sum_that_overflows_says_nothing() {
    let weights = || (0..5_000u32).map(|i| f64::from(i * 7 % 1_000) * 1e6);
    let (total, error) = WeightSum::of(weights());
    assert_eq!((total, error), (weights().map(|w| w as u64).sum::<u64>() as f64, 0.0));
    let mut sum = WeightSum::after(&RankNode { x: 0.0, r: 0.0, out_weight: total, weight_error: error });
    weights().for_each(|w| sum.add(-w));
    assert_eq!(sum.total(), (0.0, 0.0));

    assert_eq!(WeightSum::of([]), (0.0, 0.0));
    assert_eq!(WeightSum::of([f64::MAX]), (f64::MAX, 0.0));
    assert_eq!(WeightSum::of([f64::MAX, f64::MAX]), (f64::MAX, f64::MAX));
    assert_eq!(WeightSum::of([f64::MAX, f64::MAX, 1.0]), (f64::MAX, f64::MAX));
    let unknown = RankNode { x: 0.0, r: 0.0, out_weight: f64::MAX, weight_error: f64::MAX };
    assert!(Rescale::new(unknown, vec![(EntityKey(1), -f64::MAX / 4.0)]).is_none());
}

#[test]
fn an_out_weight_is_kept_only_while_it_and_the_score_are_close_enough() {
    let node = |x, r, out_weight, weight_error| RankNode { x, r, out_weight, weight_error };
    let changed = |node, by: &[f64]| {
        let changes = by.iter().map(|&w| (EntityKey(1), w)).collect();
        Rescale::new(node, changes).map(|new| (new.changes.len(), new.x, new.out_weight, new.weight_error))
    };
    // Without a score only the sum counts, however much of it goes.
    assert_eq!(changed(node(0.0, 0.15, 8.0, 0.0), &[-7.0]), Some((1, 0.0, 1.0, 0.0)));
    assert_eq!(changed(node(0.0, 0.15, 8.0, 0.0), &[-8.0]), Some((1, 0.0, 0.0, 0.0)));
    assert_eq!(changed(node(0.0, 0.15, 8.0, 0.0), &[-9.0]), None);
    assert_eq!(changed(node(0.0, 0.15, 8.0, 0.0), &[f64::MAX, f64::MAX]), None);
    let error = 8.0 * MAX_WEIGHT_ERROR;
    assert_eq!(changed(node(0.0, 0.15, 10.0, error), &[-2.0]), Some((1, 0.0, 8.0, error)));
    assert_eq!(changed(node(0.0, 0.15, 10.0, error), &[-3.0]), None);
    assert_eq!(changed(node(0.0, 0.15, 10.0, error), &[-10.0]), None);
    // The score of a node may move by a sixteenth.
    assert_eq!(changed(node(16.0, 0.0, 16.0, 0.0), &[1.0]), Some((1, 17.0, 17.0, 0.0)));
    assert_eq!(changed(node(18.0, 0.0, 18.0, 0.0), &[-1.0]), Some((1, 17.0, 17.0, 0.0)));
    assert_eq!(changed(node(16.0, 0.0, 16.0, 0.0), &[2.0]), None);
    assert_eq!(changed(node(16.0, 0.0, 16.0, 0.0), &[-16.0]), None);
    assert_eq!(changed(node(16.0, 0.0, 0.0, 0.0), &[1.0]), None);
    // Nothing that counts has changed.
    let far = node(1.0, 9.0, 2.0, 1.0);
    assert_eq!(changed(far, &[]), Some((0, 1.0, 2.0, 1.0)));
    assert_eq!(changed(far, &[0.0]), Some((0, 1.0, 2.0, 1.0)));
}

#[test]
fn reading_all_links_again_leaves_only_the_error_of_adding_them_up() {
    let schema: RawSchema = serde_json::from_value(serde_json::json!({
        "types": {"Doc": {
            "fields": {},
            "indexes": {"r": {"kind": "rank", "relations": ["refs"], "weighted": true}},
        }},
        "relations": {"refs": {"cardinality": "manyToMany", "weighted": true}},
    }))
    .unwrap();
    let projections = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let store = SimKvStore::new(SimKvConfig::default());
    let engine = Engine::open_with_options(store, SimClock::new(1), projections, false).unwrap();
    engine.set_schema(&schema).unwrap();

    let id = |name: &str| EntityTarget::ExternalId(name.into());
    let weights = [("a", 0.1), ("b", 0.2), ("huge", 2f64.powi(60))];
    let mut ops: Vec<WireOp> = ["hub", "a", "b", "huge"]
        .map(|name| WireOp::Create { type_name: "Doc".into(), external_id: Some(name.into()), fields: vec![] })
        .into();
    ops.extend(weights.map(|(name, weight)| WireOp::Link {
        source: id("hub"),
        rel_kind: "refs".into(),
        target: id(name),
        weight: Some(weight.to_bits()),
        info: None,
    }));
    let hub = || {
        engine
            .run_maintenance_write(|txn, schema, dbs| {
                let db = txn.open_subdb(&schema.indexes[0].tree_name(), DbFlags::DEFAULT)?;
                let key = txn.get(dbs.ext_id, b"hub")?.unwrap();
                let key = EntityKey(u64::from_le_bytes(key.as_ref().try_into().unwrap()));
                let node = load_node(txn, db, key)?.unwrap();
                Ok((node.out_weight, node.weight_error))
            })
            .unwrap()
            .0
    };
    engine.execute_batch(&ops).unwrap();
    let (sum, error) = hub();
    assert_eq!(sum, 2f64.powi(60));
    assert!((0.3..0.31).contains(&error), "the small links are lost in the sum: {error}");

    let unlink = WireOp::Unlink { source: id("hub"), rel_kind: Some("refs".into()), target: Some(id("huge")) };
    engine.execute_batch(&[unlink]).unwrap();
    assert_eq!(hub(), WeightSum::of([0.1, 0.2]));
    assert!(hub().1 < 1e-16);
}
