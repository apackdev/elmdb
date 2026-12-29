use std::collections::BTreeMap;
use std::sync::Arc;

use elmdb_engine::{
    Cardinality, Engine, EntityKey, RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind, RawRelation,
    RawSchema, RawType,
};
use elmdb_hardwood::HardwoodKvStore;
use elmdb_projections::{BuildPolicy, ProjectionRegistry, rank};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{DbFlags, KvMut, KvRead, SystemClock};
use elmdb_vec::{
    DEFAULT_DRAIN_BATCH, SearchNearOpts, VectorProjection, compact_now, cosine_similarity_f32, drain_pending_batch,
    flush, search_like, search_near, set_entity_embeddings, stats,
};
use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};
use rustc_hash::FxHashSet;

fn vec_and_rank_schema(quant: &str, dims: u32) -> RawSchema {
    let mut fields = BTreeMap::new();
    fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });

    let mut indexes = BTreeMap::new();
    indexes.insert(
        "emb".into(),
        RawIndex { kind: RawIndexKind::Vector { fields: vec!["title".into()], dims, quantization: quant.into() } },
    );
    indexes.insert(
        "pagerank".into(),
        RawIndex { kind: RawIndexKind::Rank { relations: vec!["CITES".into()], weighted: true } },
    );

    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });

    let mut relations = BTreeMap::new();
    relations.insert(
        "CITES".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: true,
            endpoints: vec![RawEndpoint { source: "Doc".into(), target: "Doc".into() }],
            declared_by: None,
        },
    );

    RawSchema { types, relations }
}

fn open_sim(policy: BuildPolicy) -> (Engine<SimKvStore, SimClock>, Arc<ProjectionRegistry<SimKvStore>>) {
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_700_000_000_000);
    let reg = Arc::new(ProjectionRegistry::new(policy).with_external(Arc::new(VectorProjection)));
    let engine = Engine::open_with_projections(store, clock, Arc::clone(&reg) as _).unwrap();
    (engine, reg)
}

fn rand_unit_vec(rng: &mut SimRng, dims: usize) -> Vec<f32> {
    let mut v = Vec::with_capacity(dims);
    let mut norm_sq = 0.0f32;
    for _ in 0..dims {
        // Uniform in [-1, 1]
        let u = ((rng.next_u64() >> 40) as f32 / ((1u32 << 24) as f32)) * 2.0 - 1.0;
        norm_sq += u * u;
        v.push(u);
    }
    let norm = norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x /= norm;
    }
    v
}

#[test]
fn hnsw_sq8_f16_f32_read_your_writes_bounded_drain_and_recall() {
    for quant in ["sq8", "f16", "f32"] {
        let dims = 32u32;
        let (engine, reg) = open_sim(BuildPolicy::EagerInSchemaChange);
        engine.set_schema(&vec_and_rank_schema(quant, dims)).unwrap();
        let idx_id = engine.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;

        let mut rng = SimRng::seeded(0xCAFE_BABE_0000_0001);
        let n = 220usize;
        let mut ops = Vec::with_capacity(n);
        for i in 0..n {
            ops.push(WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("doc-{i}")),
                fields: vec![("title".into(), CanonicalValue::String(format!("Doc {i}")))],
            });
        }
        engine.execute_batch(&ops).unwrap();

        let mut corpus: Vec<(EntityKey, Vec<f32>)> = Vec::with_capacity(n);
        for i in 0..n {
            let key = engine.get_row(&format!("doc-{i}")).unwrap().unwrap().key;
            let vec = rand_unit_vec(&mut rng, dims as usize);
            set_entity_embeddings(&engine, idx_id, key, std::slice::from_ref(&vec)).unwrap();
            corpus.push((key, vec));
        }

        // Before draining: all 220 live in `vec_pending` -> exact read-your-writes!
        let st_before = stats(&engine, idx_id).unwrap();
        assert_eq!(st_before.pending_count, n as u64);
        assert_eq!(st_before.live_nodes, 0);

        let query = rand_unit_vec(&mut rng, dims as usize);
        let mut exact: Vec<(EntityKey, f32)> =
            corpus.iter().map(|(k, v)| (*k, cosine_similarity_f32(&query, v))).collect();
        exact.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let exact_top10: Vec<EntityKey> = exact.iter().take(10).map(|(k, _)| *k).collect();

        {
            let (txn, schema) = engine.begin_read_pinned().unwrap();
            let def = schema.index_by_id(idx_id).unwrap();
            let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
            let pre_drain = search_near(&txn, &engine.dbs(), def, db, &query, SearchNearOpts::new(10)).unwrap();
            let pre_keys: Vec<EntityKey> = pre_drain.iter().map(|h| h.key).collect();
            assert_eq!(pre_keys, exact_top10, "pre-drain read-your-writes must be 100% exact ({quant})");
        }

        // Drain in bounded batches of 48 (never starving interactive writes!).
        let first_batch = drain_pending_batch(&engine, idx_id, DEFAULT_DRAIN_BATCH).unwrap();
        assert_eq!(first_batch.processed, DEFAULT_DRAIN_BATCH);
        assert!(reg.check(&engine, Some(idx_id)).unwrap().is_ok());

        // Drain remainder via `flush()`.
        let rest = flush(&engine, idx_id).unwrap();
        assert_eq!(first_batch.processed + rest, n);
        let st_after = stats(&engine, idx_id).unwrap();
        assert_eq!(st_after.pending_count, 0);
        assert_eq!(st_after.live_nodes, n as u64);
        assert!(reg.check(&engine, Some(idx_id)).unwrap().is_ok());

        // Check recall@10 >= 0.90 against brute-force F32!
        {
            let (txn, schema) = engine.begin_read_pinned().unwrap();
            let def = schema.index_by_id(idx_id).unwrap();
            let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
            let hits = search_near(&txn, &engine.dbs(), def, db, &query, SearchNearOpts::new(10)).unwrap();
            assert_eq!(hits.len(), 10);
            let hit_set: FxHashSet<EntityKey> = hits.iter().map(|h| h.key).collect();
            let overlap = exact_top10.iter().filter(|k| hit_set.contains(k)).count();
            assert!(overlap >= 9, "quant={quant} recall@10 too low: {overlap}/10");

            // Tight predicate filter (<= 2048) uses exact F32 scan!
            let allowed: FxHashSet<EntityKey> = corpus.iter().step_by(5).map(|(k, _)| *k).collect();
            let filt_hits = search_near(
                &txn,
                &engine.dbs(),
                def,
                db,
                &query,
                SearchNearOpts { top_k: 5, candidates: Some(&allowed), best_chunk_per_entity: true },
            )
            .unwrap();
            let mut filt_exact: Vec<(EntityKey, f32)> = corpus
                .iter()
                .filter(|(k, _)| allowed.contains(k))
                .map(|(k, v)| (*k, cosine_similarity_f32(&query, v)))
                .collect();
            filt_exact.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            let filt_expected: Vec<EntityKey> = filt_exact.into_iter().take(5).map(|(k, _)| k).collect();
            assert_eq!(filt_hits.iter().map(|h| h.key).collect::<Vec<_>>(), filt_expected);

            // search_like excludes self!
            let like = search_like(&txn, &engine.dbs(), def, db, corpus[0].0, 5, None).unwrap();
            assert!(!like.iter().any(|h| h.key == corpus[0].0));
            assert_eq!(like.len(), 5);
        }
    }
}

#[test]
fn hnsw_generation_filter_prevents_stale_hits_on_update_trash_destroy() {
    let (engine, reg) = open_sim(BuildPolicy::EagerInSchemaChange);
    engine.set_schema(&vec_and_rank_schema("sq8", 8)).unwrap();
    let idx_id = engine.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;

    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Doc".into(), external_id: Some("e1".into()), fields: vec![] },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("e2".into()), fields: vec![] },
        ])
        .unwrap();
    let k1 = engine.get_row("e1").unwrap().unwrap().key;
    let k2 = engine.get_row("e2").unwrap().unwrap().key;

    let v_x = vec![1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let v_y = vec![0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let v_z = vec![0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0];

    set_entity_embeddings(&engine, idx_id, k1, std::slice::from_ref(&v_x)).unwrap();
    set_entity_embeddings(&engine, idx_id, k2, std::slice::from_ref(&v_z)).unwrap();
    flush(&engine, idx_id).unwrap();

    // Update k1 from v_x to v_y WITHOUT flushing yet!
    // Old HNSW node for k1 still sits in TAG_NODES with v_x, but pre-rerank generation filter MUST hide it!
    set_entity_embeddings(&engine, idx_id, k1, std::slice::from_ref(&v_y)).unwrap();
    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(idx_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let near_x = search_near(&txn, &engine.dbs(), def, db, &v_x, SearchNearOpts::new(5)).unwrap();
        // Neither k1 (now v_y) nor k2 (v_z) should have similarity ~1.0 to v_x!
        for h in &near_x {
            assert!(h.score < 0.1, "stale vector leaked on update! hit={h:?}");
        }
        let near_y = search_near(&txn, &engine.dbs(), def, db, &v_y, SearchNearOpts::new(1)).unwrap();
        assert_eq!(near_y[0].key, k1);
        assert!((near_y[0].score - 1.0).abs() < 1e-5);
    }

    // Flush, then trash k1 -> k1's embedding must be tombstoned and invisible immediately!
    flush(&engine, idx_id).unwrap();
    engine.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("e1".into()) }]).unwrap();
    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(idx_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let hits = search_near(&txn, &engine.dbs(), def, db, &v_y, SearchNearOpts::new(5)).unwrap();
        assert!(!hits.iter().any(|h| h.key == k1), "trashed entity leaked into vector hits!");
    }
    assert!(reg.check(&engine, Some(idx_id)).unwrap().is_ok());
}

#[test]
fn live_lmdb_vec_pending_survives_reopen_and_ping_pong_compaction_reclaims_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let idx_id;
    // Distinct directions, because equal vectors would share one graph node.
    let vector = |i: usize, sign: f32| {
        let mut v = vec![0.0f32; 8];
        v[i % 8] = sign;
        v[(i + 1) % 8] = sign * 0.25 * (i / 8) as f32;
        v
    };
    let query = vector(16, 1.0);

    // Open #1: create entities and write embeddings WITHOUT flushing!
    {
        let store = HardwoodKvStore::open(dir.path(), false).unwrap();
        let reg = Arc::new(
            ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)),
        );
        let engine = Engine::open_with_projections(store, SystemClock::new(), Arc::clone(&reg) as _).unwrap();
        engine.set_schema(&vec_and_rank_schema("sq8", 8)).unwrap();
        idx_id = engine.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;

        for i in 0..20 {
            engine
                .execute_batch(&[WireOp::Create {
                    type_name: "Doc".into(),
                    external_id: Some(format!("p-{i}")),
                    fields: vec![],
                }])
                .unwrap();
            let k = engine.get_row(&format!("p-{i}")).unwrap().unwrap().key;
            set_entity_embeddings(&engine, idx_id, k, &[vector(i, 1.0)]).unwrap();
        }
        assert_eq!(stats(&engine, idx_id).unwrap().pending_count, 20);
    }

    // Open #2: reopen from disk, verify `vec_pending` persisted, flush, overwrite to create tombstones,
    // and run ping-pong compaction!
    {
        let store = HardwoodKvStore::open(dir.path(), false).unwrap();
        let reg = Arc::new(
            ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)),
        );
        let engine = Engine::open_with_projections(store, SystemClock::new(), Arc::clone(&reg) as _).unwrap();
        assert_eq!(stats(&engine, idx_id).unwrap().pending_count, 20);
        flush(&engine, idx_id).unwrap();
        let st1 = stats(&engine, idx_id).unwrap();
        assert_eq!(st1.pending_count, 0);
        assert_eq!(st1.live_nodes, 20);
        assert_eq!(st1.dead_nodes, 0);

        let gen_before = engine.schema().index_by_id(idx_id).unwrap().tree_gen;

        // Overwrite 10 entities to generate 10 dead HNSW nodes.
        for i in 0..10 {
            let k = engine.get_row(&format!("p-{i}")).unwrap().unwrap().key;
            set_entity_embeddings(&engine, idx_id, k, &[vector(i, -1.0)]).unwrap();
        }
        flush(&engine, idx_id).unwrap();
        assert_eq!(stats(&engine, idx_id).unwrap().dead_nodes, 10);

        // Compact into a fresh tree generation and verify dead_nodes == 0 and generation advanced!
        let compacted = compact_now(&engine, idx_id).unwrap();
        assert_eq!(compacted.dead_nodes, 0);
        assert_eq!(compacted.live_nodes, 20);
        let gen_after = engine.schema().index_by_id(idx_id).unwrap().tree_gen;
        assert_eq!(gen_after, gen_before + 1, "compaction must advance active tree generation!");

        // Compact a second time -> advances generation monotonically and drops prior generation tree!
        let compacted2 = compact_now(&engine, idx_id).unwrap();
        assert_eq!(compacted2.dead_nodes, 0);
        assert_eq!(engine.schema().index_by_id(idx_id).unwrap().tree_gen, gen_before + 2);

        assert!(reg.check(&engine, None).unwrap().is_ok());

        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(idx_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let hits = search_near(&txn, &engine.dbs(), def, db, &query, SearchNearOpts::new(3)).unwrap();
        assert!(!hits.is_empty());
        assert!((hits[0].score - 1.0).abs() < 1e-5);
    }
}

#[test]
fn push_pagerank_preserves_zlg_invariant_across_dynamic_mutations_and_matches_rebuild() {
    let (engine, reg) = open_sim(BuildPolicy::EagerInSchemaChange);
    engine.set_schema(&vec_and_rank_schema("sq8", 4)).unwrap();
    let rank_id = engine.schema().indexes.iter().find(|i| i.name == "pagerank").unwrap().id;

    // Create 5 docs: hub receives links from a, b, c, d; d also links to a (cycle); isolated stays dangling.
    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Doc".into(), external_id: Some("hub".into()), fields: vec![] },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("a".into()), fields: vec![] },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("b".into()), fields: vec![] },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("c".into()), fields: vec![] },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("iso".into()), fields: vec![] },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("hub".into()),
                weight: Some(2.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("b".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("hub".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("c".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("hub".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("hub".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("a".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();

    // Even BEFORE draining pushes, exact ZLG residual invariant MUST hold!
    let rep0 = reg.check(&engine, Some(rank_id)).unwrap();
    assert!(rep0.is_ok(), "ZLG invariant failed before drain: {:?}", rep0.mismatches);

    // Flush pushes to convergence!
    rank::flush_rank(&engine, rank_id).unwrap();
    let rep1 = reg.check(&engine, Some(rank_id)).unwrap();
    assert!(rep1.is_ok(), "ZLG invariant failed after flush: {:?}", rep1.mismatches);

    let hub_key = engine.get_row("hub").unwrap().unwrap().key;
    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(rank_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let err_bound = rank::l1_error_bound(&txn, db).unwrap();
        assert!(err_bound < 1e-4, "L1 error bound too high after flush: {err_bound}");
        let top = rank::scan_ranked(&txn, db, false, Some(5)).unwrap();
        assert_eq!(top.len(), 5);
        assert_eq!(top[0].0, hub_key, "hub must rank #1! got {top:?}");
    }

    // Dynamic mutations: unlink b->hub, add c->b, trash iso, create d -> hub in one batch!
    engine
        .execute_batch(&[
            WireOp::Unlink {
                source: EntityTarget::ExternalId("b".into()),
                rel_kind: Some("CITES".into()),
                target: Some(EntityTarget::ExternalId("hub".into())),
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("c".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("b".into()),
                weight: Some(3.0f64.to_bits()),
                info: None,
            },
            WireOp::Trash { target: EntityTarget::ExternalId("iso".into()) },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("d".into()), fields: vec![] },
            WireOp::Link {
                source: EntityTarget::ExternalId("d".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("hub".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();

    // ZLG invariant holds immediately after dynamic mutations (even before flush)!
    let rep2 = reg.check(&engine, Some(rank_id)).unwrap();
    assert!(rep2.is_ok(), "ZLG invariant failed after dynamic mutations: {:?}", rep2.mismatches);

    rank::flush_rank(&engine, rank_id).unwrap();
    let inc_scores: Vec<(EntityKey, f64)> = {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(rank_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        rank::scan_ranked(&txn, db, false, None).unwrap()
    };

    // Rebuild from scratch and assert L1 distance ||x_inc - x_rebuild||_1 < 1e-4!
    reg.rebuild(&engine, Some(rank_id)).unwrap();
    let reb_scores: Vec<(EntityKey, f64)> = {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(rank_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        rank::scan_ranked(&txn, db, false, None).unwrap()
    };
    assert_eq!(inc_scores.len(), reb_scores.len());
    let inc_map: BTreeMap<EntityKey, f64> = inc_scores.into_iter().collect();
    let reb_map: BTreeMap<EntityKey, f64> = reb_scores.into_iter().collect();
    let l1_diff: f64 = inc_map.iter().map(|(k, v)| (v - reb_map[k]).abs()).sum();
    assert!(l1_diff < 1e-4, "incremental vs rebuild PageRank L1 diff too large: {l1_diff}");
}

#[test]
fn review_regression_rank_duplicate_rel_and_extreme_weights_and_wrong_index_kind() {
    let (engine, reg) = open_sim(BuildPolicy::DeferredWatermark);
    let mut schema = vec_and_rank_schema("sq8", 4);
    // P0 #1: Duplicate relation name in Rank index must be deduplicated cleanly!
    schema.types.get_mut("Doc").unwrap().indexes.insert(
        "pagerank".into(),
        RawIndex { kind: RawIndexKind::Rank { relations: vec!["CITES".into(), "CITES".into()], weighted: true } },
    );
    engine.set_schema(&schema).unwrap();
    let rank_id = engine.schema().indexes.iter().find(|i| i.name == "pagerank").unwrap().id;
    let vec_id = engine.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;

    // P1 #7: Passing wrong index kind rejects cleanly with InvalidArgument!
    assert_eq!(
        elmdb_vec::delete_entity_embeddings(&engine, rank_id, EntityKey(1)).unwrap_err().code,
        elmdb_wire::ErrorCode::InvalidArgument
    );
    assert_eq!(drain_pending_batch(&engine, rank_id, 10).unwrap_err().code, elmdb_wire::ErrorCode::InvalidArgument);
    assert_eq!(rank::drain_rank_chunk(&engine, vec_id, 10).unwrap_err().code, elmdb_wire::ErrorCode::InvalidArgument);

    // P0 #2: Subnormal (1e-315) AND huge (1e308) parallel weights must never overflow/underflow to Inf/NaN!
    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Doc".into(), external_id: Some("a".into()), fields: vec![] },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("b".into()), fields: vec![] },
            WireOp::Create { type_name: "Doc".into(), external_id: Some("c".into()), fields: vec![] },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("b".into()),
                weight: Some(1e-315f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("b".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("c".into()),
                weight: Some(1e308f64.to_bits()),
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("b".into()),
                rel_kind: "CITES".into(),
                target: EntityTarget::ExternalId("a".into()),
                weight: Some(1e308f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();
    rank::flush_rank(&engine, rank_id).unwrap();
    assert!(reg.check(&engine, Some(rank_id)).unwrap().is_ok());

    // Add another edge after flush to verify duplicate relation dedup holds on incremental edge delta!
    engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("a".into()),
            rel_kind: "CITES".into(),
            target: EntityTarget::ExternalId("c".into()),
            weight: Some(1e-315f64.to_bits()),
            info: None,
        }])
        .unwrap();
    assert!(reg.check(&engine, Some(rank_id)).unwrap().is_ok());
    rank::flush_rank(&engine, rank_id).unwrap();
    assert!(reg.check(&engine, Some(rank_id)).unwrap().is_ok());
}

#[test]
fn review_regression_vec_tombstone_dominance_trash_restore_and_drop_retention() {
    use elmdb_storage::KvRead;

    let (engine, reg) = open_sim(BuildPolicy::EagerInSchemaChange);
    engine.set_schema(&vec_and_rank_schema("sq8", 8)).unwrap();
    let idx_id = engine.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;

    // Create 180 docs with vectors clustered near [1,0,...]; flush into HNSW; then destroy 160 of them
    // (leaving 160 tombstones > default ef=64!). Inline filtered beam MUST still find the 20 survivors!
    let mut ops = Vec::with_capacity(180);
    for i in 0..180 {
        ops.push(WireOp::Create { type_name: "Doc".into(), external_id: Some(format!("v-{i}")), fields: vec![] });
    }
    engine.execute_batch(&ops).unwrap();
    for i in 0..180 {
        let k = engine.get_row(&format!("v-{i}")).unwrap().unwrap().key;
        let v = vec![1.0, (i as f32) * 0.001, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        set_entity_embeddings(&engine, idx_id, k, std::slice::from_ref(&v)).unwrap();
    }
    flush(&engine, idx_id).unwrap();

    // Destroy the closest 160 vectors (v-0..v-160), leaving only v-160..v-180 live!
    let dels: Vec<WireOp> =
        (0..160).map(|i| WireOp::Destroy { target: EntityTarget::ExternalId(format!("v-{i}")) }).collect();
    engine.execute_batch(&dels).unwrap();
    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(idx_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let hits = search_near(
            &txn,
            &engine.dbs(),
            def,
            db,
            &[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            SearchNearOpts::new(5),
        )
        .unwrap();
        assert_eq!(hits.len(), 5, "tombstone dominance must not starve filtered HNSW beam!");
    }

    // P1 #8: Trash preserves primary embeddings and hides entity; Restore recovers embeddings cleanly!
    let k160 = engine.get_row("v-160").unwrap().unwrap().key;
    engine.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("v-160".into()) }]).unwrap();
    assert!(reg.check(&engine, Some(idx_id)).unwrap().is_ok());
    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(idx_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        // Also verify exact_scan_allowed skips trashed entity!
        let mut only_160 = FxHashSet::default();
        only_160.insert(k160);
        let hits = search_near(
            &txn,
            &engine.dbs(),
            def,
            db,
            &[1.0, 0.16, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            SearchNearOpts { top_k: 1, candidates: Some(&only_160), best_chunk_per_entity: true },
        )
        .unwrap();
        assert!(hits.is_empty(), "exact_scan_allowed must not return trashed entity!");
    }
    engine.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("v-160".into()) }]).unwrap();
    flush(&engine, idx_id).unwrap();
    assert!(reg.check(&engine, Some(idx_id)).unwrap().is_ok());
    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let def = schema.index_by_id(idx_id).unwrap();
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let mut only_160 = FxHashSet::default();
        only_160.insert(k160);
        let hits = search_near(
            &txn,
            &engine.dbs(),
            def,
            db,
            &[1.0, 0.16, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            SearchNearOpts { top_k: 1, candidates: Some(&only_160), best_chunk_per_entity: true },
        )
        .unwrap();
        assert_eq!(hits.len(), 1, "restored entity must recover its primary embeddings!");
    }

    // Dropping the vector index keeps the 20 embeddings that callers supplied, and destroying their
    // entities releases them.
    let mut dropped = vec_and_rank_schema("sq8", 8);
    dropped.types.get_mut("Doc").unwrap().indexes.remove("emb");
    engine.set_schema(&dropped).unwrap();
    let stored = || {
        let (txn, _) = engine.begin_read_pinned().unwrap();
        txn.entries(engine.dbs().embeddings).unwrap()
    };
    assert_eq!(stored(), 20, "dropping a vector index must not delete caller data");
    let dels: Vec<WireOp> =
        (160..180).map(|i| WireOp::Destroy { target: EntityTarget::ExternalId(format!("v-{i}")) }).collect();
    engine.execute_batch(&dels).unwrap();
    assert_eq!(stored(), 0, "destroyed entities leaked retained embeddings");
}

#[test]
#[ignore = "child process helper invoked by review_regression_lmdb_cross_process_sees_newly_allocated_compaction_slot"]
fn child_compact_vec_index_helper() {
    let dir = std::path::PathBuf::from(std::env::var("ELMDB_TEST_VEC_DIR").expect("ELMDB_TEST_VEC_DIR"));
    let store = HardwoodKvStore::open(&dir, false).unwrap();
    let reg =
        Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)));
    let writer = Engine::open_with_projections(store, SystemClock::new(), Arc::clone(&reg) as _).unwrap();
    let idx_id = writer.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;
    compact_now(&writer, idx_id).unwrap();
}

#[test]
fn review_regression_lmdb_cross_handle_sees_newly_allocated_compaction_slot() {
    // P0-4 / P0-5: Real cross-process test! Reader stays open BEFORE child process compacts `emb` into a brand-new
    // `SubDbSlot` (`p_002`), then reader refreshes schema, pre-opens the new slot safely, and searches it!
    let dir = tempfile::tempdir().unwrap();
    let (idx_id, k1) = {
        let store_writer = HardwoodKvStore::open(dir.path(), false).unwrap();
        let reg_w = Arc::new(
            ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)),
        );
        let writer = Engine::open_with_projections(store_writer, SystemClock::new(), Arc::clone(&reg_w) as _).unwrap();
        writer.set_schema(&vec_and_rank_schema("sq8", 4)).unwrap();
        let idx_id = writer.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;
        writer
            .execute_batch(&[WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("x1".into()),
                fields: vec![],
            }])
            .unwrap();
        let k1 = writer.get_row("x1").unwrap().unwrap().key;
        set_entity_embeddings(&writer, idx_id, k1, &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
        flush(&writer, idx_id).unwrap();
        (idx_id, k1)
    };

    // Open reader in THIS process BEFORE the child process allocates a brand-new compaction slot!
    let store_reader = HardwoodKvStore::open(dir.path(), false).unwrap();
    let reader = Engine::open(store_reader, SystemClock::new()).unwrap();

    // Real child process compacts -> allocates a brand-new `SubDbSlot` never seen by `reader`'s initial registry!
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_compact_vec_index_helper", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_VEC_DIR", dir.path())
        .status()
        .unwrap();
    assert!(status.success(), "child compaction process failed: {status}");

    // Reader MUST observe the new slot cleanly via `begin_read_pinned()` -> `ensure_subdbs_open()`!
    let (ro, schema) = reader.begin_read_pinned().unwrap();
    let def = schema.index_by_id(idx_id).unwrap();
    let db = ro
        .open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)
        .unwrap()
        .expect("cross-process reader must resolve newly allocated compaction tree!");
    let hits = search_near(&ro, &reader.dbs(), def, db, &[1.0, 0.0, 0.0, 0.0], SearchNearOpts::new(1)).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, k1);
}

#[test]
fn batch3_multichunk_hnsw_beam_dedup_prevents_entity_starvation() {
    // P1-10: Entity A has 80 chunks clustered closest to query; Entities B..E have 1 chunk slightly further.
    // With `top_k = 5` (`ef = 64`) and `best_chunk_per_entity = true`, all 5 distinct entities MUST be returned!
    let (engine, _reg) = open_sim(BuildPolicy::EagerInSchemaChange);
    engine.set_schema(&vec_and_rank_schema("sq8", 4)).unwrap();
    let idx_id = engine.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;

    let mut ops = Vec::new();
    for name in ["A", "B", "C", "D", "E"] {
        ops.push(WireOp::Create { type_name: "Doc".into(), external_id: Some(name.into()), fields: vec![] });
    }
    engine.execute_batch(&ops).unwrap();

    let ka = engine.get_row("A").unwrap().unwrap().key;
    let kb = engine.get_row("B").unwrap().unwrap().key;
    let kc = engine.get_row("C").unwrap().unwrap().key;
    let kd = engine.get_row("D").unwrap().unwrap().key;
    let ke = engine.get_row("E").unwrap().unwrap().key;

    // 80 chunks on Entity A all very close to `[1, 0, 0, 0]` (> ef = 64!)
    let mut a_chunks = Vec::with_capacity(80);
    for i in 0..80u32 {
        let eps = 0.001 * (i as f32);
        a_chunks.push(vec![1.0, eps, 0.0, 0.0]);
    }
    set_entity_embeddings(&engine, idx_id, ka, &a_chunks).unwrap();
    set_entity_embeddings(&engine, idx_id, kb, &[vec![0.92, 0.39, 0.0, 0.0]]).unwrap();
    set_entity_embeddings(&engine, idx_id, kc, &[vec![0.90, 0.43, 0.0, 0.0]]).unwrap();
    set_entity_embeddings(&engine, idx_id, kd, &[vec![0.88, 0.47, 0.0, 0.0]]).unwrap();
    set_entity_embeddings(&engine, idx_id, ke, &[vec![0.86, 0.51, 0.0, 0.0]]).unwrap();

    // Drain ALL chunks into HNSW (zero remaining pending) so query exercises `search_layer_beam_filtered`!
    flush(&engine, idx_id).unwrap();

    let (ro, schema) = engine.begin_read_pinned().unwrap();
    let def = schema.index_by_id(idx_id).unwrap();
    let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
    let hits = search_near(
        &ro,
        &engine.dbs(),
        def,
        db,
        &[1.0, 0.0, 0.0, 0.0],
        SearchNearOpts { top_k: 5, candidates: None, best_chunk_per_entity: true },
    )
    .unwrap();
    let hit_keys: FxHashSet<_> = hits.iter().map(|h| h.key).collect();
    assert_eq!(hits.len(), 5, "expected all 5 distinct entities without multi-chunk beam starvation, got {hits:?}");
    for expected in [ka, kb, kc, kd, ke] {
        assert!(hit_keys.contains(&expected), "missing entity {expected:?} in HNSW hits {hits:?}");
    }
    drop(ro);

    // P2-10: `drain_pending_batch_with_receipt(..., 0)` must be a pure no-op without bumping `maint_seq`!
    set_entity_embeddings(&engine, idx_id, ke, &[vec![0.1, 0.9, 0.0, 0.0]]).unwrap();
    let (ro_before, _) = engine.begin_read_pinned().unwrap();
    let maint_before = elmdb_engine::read_maint_seq(&ro_before, &engine.dbs()).unwrap();
    drop(ro_before);
    let (res0, rec0) = elmdb_vec::drain_pending_batch_with_receipt(&engine, idx_id, 0).unwrap();
    assert_eq!(res0.processed, 0);
    assert!(rec0.is_none(), "batch_size == 0 must not commit a maintenance write");
    let (ro_after, _) = engine.begin_read_pinned().unwrap();
    assert_eq!(elmdb_engine::read_maint_seq(&ro_after, &engine.dbs()).unwrap(), maint_before);
}

#[test]
fn phase3_sq4_vs_sq8_size_and_acorn_filtered_recall_pre_and_post_50pct_churn() {
    // Clustered embeddings across 16 clusters (dims = 32, N = 2,400) so:
    // - SQ4 sub-DB bytes are significantly smaller than SQ8
    // - Exact-scan crossover triggers at low selectivity (0.5%, 5%, 10%, 50%)
    // - The graph is searched with a filter when more pass it than that search would visit nodes (96%)
    // - 50% churn (1,200 tombstones without compaction) keeps recall@10 >= 92%!
    let dims = 32usize;
    let n = 2_400usize;
    let n_clusters = 15usize; // odd/coprime to 2 so 50% churn removes half of every cluster rather than whole clusters!

    let mut rng = 0x5EED_C0DE_1234_5678u64;
    let mut next_f32 = || -> f32 {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let u = ((rng >> 40) as f32) / ((1u32 << 24) as f32);
        u * 2.0 - 1.0
    };
    let centroids: Vec<Vec<f32>> = (0..n_clusters).map(|_| (0..dims).map(|_| next_f32()).collect()).collect();
    let vectors: Vec<Vec<f32>> = (0..n)
        .map(|i| {
            let c = &centroids[i % n_clusters];
            c.iter().map(|&v| v + 0.12 * next_f32()).collect()
        })
        .collect();
    let queries: Vec<Vec<f32>> = (0..12)
        .map(|qi| {
            let c = &centroids[qi % n_clusters];
            c.iter().map(|&v| v + 0.15 * next_f32()).collect()
        })
        .collect();

    let mut subdb_bytes = [0u64; 2];
    for (qi_mode, quant) in ["sq8", "sq4"].into_iter().enumerate() {
        let store = SimKvStore::new(SimKvConfig { map_size: 64 * 1024 * 1024, ..SimKvConfig::default() });
        let reg = Arc::new(
            ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)),
        );
        let engine = Engine::open_with_projections(
            store,
            SimClock::new(1_700_000_000_000),
            Arc::clone(&reg) as Arc<dyn elmdb_engine::ProjectionSink<_>>,
        )
        .unwrap();
        engine.set_schema(&vec_and_rank_schema(quant, dims as u32)).unwrap();
        let idx_id = engine.schema().indexes.iter().find(|i| i.name == "emb").unwrap().id;

        let ops: Vec<WireOp> = (0..n)
            .map(|i| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("d{i}")),
                fields: vec![("title".into(), CanonicalValue::String(format!("doc {i}")))],
            })
            .collect();
        let out = engine.execute_batch(&ops).unwrap();
        assert_eq!(out.created_ids.len(), n);
        let keys: Vec<EntityKey> = {
            let (ro, _) = engine.begin_read_pinned().unwrap();
            (0..n)
                .map(|i| elmdb_engine::lookup_ext_id_in_txn(&ro, &engine.dbs(), &format!("d{i}")).unwrap().unwrap())
                .collect()
        };

        engine
            .run_maintenance_write(|txn, schema, dbs| {
                let def = schema.index_by_id(idx_id).unwrap();
                let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                for (i, &ek) in keys.iter().enumerate() {
                    elmdb_vec::set_entity_embeddings_in_txn(txn, dbs, def, db, ek, std::slice::from_ref(&vectors[i]))?;
                }
                Ok(())
            })
            .unwrap();
        elmdb_vec::flush(&engine, idx_id).unwrap();

        assert!(reg.check(&engine, Some(idx_id)).unwrap().is_ok(), "{quant} check() must be clean after build");
        let pstats = reg.stats(&engine).unwrap();
        let vec_pstat = pstats.iter().find(|s| s.index_id == idx_id).unwrap();
        subdb_bytes[qi_mode] = vec_pstat.value_bytes;

        let measure_recall = |allowed_opt: Option<&FxHashSet<EntityKey>>, live_mask: &[bool]| -> f64 {
            let (ro, schema) = engine.begin_read_pinned().unwrap();
            let def = schema.index_by_id(idx_id).unwrap();
            let db = ro.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
            let mut hit_sum = 0usize;
            let k = 10usize;
            for q in &queries {
                let mut exact: Vec<(EntityKey, f32)> = keys
                    .iter()
                    .enumerate()
                    .filter(|&(i, ek)| live_mask[i] && allowed_opt.is_none_or(|s| s.contains(ek)))
                    .map(|(i, &ek)| (ek, elmdb_vec::cosine_similarity_f32(q, &vectors[i])))
                    .collect();
                exact.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                let truth: FxHashSet<EntityKey> = exact.iter().take(k).map(|(ek, _)| *ek).collect();

                let ann = search_near(
                    &ro,
                    &engine.dbs(),
                    def,
                    db,
                    q,
                    SearchNearOpts { top_k: k, candidates: allowed_opt, best_chunk_per_entity: true },
                )
                .unwrap();
                let found = ann.iter().filter(|h| truth.contains(&h.key)).count();
                hit_sum += found;
            }
            (hit_sum as f64) / ((queries.len() * k) as f64)
        };

        let all_live = vec![true; n];
        // Unfiltered + 0.5%, 5%, 10%, 50%, 96% (of 2,304 that pass, a search visits at most 2,200 nodes)
        let r_unfiltered = measure_recall(None, &all_live);
        assert!(r_unfiltered >= 0.92, "{quant} unfiltered recall@10 {r_unfiltered:.3} < 0.92");

        for (label, stride, keep_mod) in
            [("0.5%", 200usize, 1usize), ("5%", 20, 1), ("10%", 10, 1), ("50%", 2, 1), ("96%_acorn", 25, 24)]
        {
            let allowed: FxHashSet<EntityKey> =
                keys.iter().enumerate().filter(|&(i, _)| (i % stride) < keep_mod).map(|(_, &ek)| ek).collect();
            let r = measure_recall(Some(&allowed), &all_live);
            assert!(r >= 0.92, "{quant} pre-churn selectivity {label} recall@10 {r:.3} < 0.92");
        }

        // Apply 50% churn (destroy odd entities WITHOUT compacting!) and verify ACORN + tombstone bridging!
        let destroy_ops: Vec<WireOp> = (0..n)
            .filter(|i| i % 2 == 1)
            .map(|i| WireOp::Destroy { target: EntityTarget::ExternalId(format!("d{i}")) })
            .collect();
        engine.execute_batch(&destroy_ops).unwrap();
        let half_live: Vec<bool> = (0..n).map(|i| i % 2 == 0).collect();

        let (ro_h, schema_h) = engine.begin_read_pinned().unwrap();
        let def_h = schema_h.index_by_id(idx_id).unwrap();
        let db_h = ro_h.open_subdb_existing(&def_h.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let health = elmdb_vec::vector_health_in_txn(&ro_h, db_h, def_h).unwrap();
        assert_eq!(health.live_nodes, (n / 2) as u64);
        assert_eq!(health.dead_nodes, (n / 2) as u64);
        assert!((health.tombstone_ratio - 0.5).abs() < 1e-6);
        assert!(health.needs_compaction);
        drop(ro_h);

        let r_post_unfiltered = measure_recall(None, &half_live);
        assert!(r_post_unfiltered >= 0.92, "{quant} post-50%-churn unfiltered recall@10 {r_post_unfiltered:.3} < 0.92");

        // Also test filtered recall with 50% tombstones!
        let allowed_post: FxHashSet<EntityKey> =
            keys.iter().enumerate().filter(|&(i, _)| i % 4 == 0).map(|(_, &ek)| ek).collect();
        let r_post_filt = measure_recall(Some(&allowed_post), &half_live);
        assert!(r_post_filt >= 0.92, "{quant} post-50%-churn filtered recall@10 {r_post_filt:.3} < 0.92");

        assert!(reg.check(&engine, Some(idx_id)).unwrap().is_ok(), "{quant} check() clean after 50% churn");
        let after_compact = compact_now(&engine, idx_id).unwrap();
        assert_eq!(after_compact.live_nodes, (n / 2) as u64);
        assert_eq!(after_compact.dead_nodes, 0);
        assert!(reg.check(&engine, Some(idx_id)).unwrap().is_ok(), "{quant} check() clean after compact");
    }

    assert!(
        subdb_bytes[1] < subdb_bytes[0],
        "SQ4 sub-DB value bytes ({}) must be strictly smaller than SQ8 ({})",
        subdb_bytes[1],
        subdb_bytes[0]
    );
}
