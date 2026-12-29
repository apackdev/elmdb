use super::*;
use elmdb_sim::{SimKvConfig, SimKvStore};
use elmdb_wire::ScanBudget;
use std::{cell::Cell, sync::atomic::AtomicBool};

#[test]
fn peek_node_entity_and_should_exact_scan_boundaries() {
    assert_eq!(RANGE_ALL, (&[0x00u8][..], &[0x06u8][..]));
    assert_eq!(peek_node_entity(&[0u8; NODE_HEADER_LEN - 1]).unwrap_err().code, ErrorCode::Corrupted);
    let mut raw = vec![0u8; NODE_HEADER_LEN];
    raw[0..8].copy_from_slice(&0x1234_5678u64.to_le_bytes());
    assert_eq!(peek_node_entity(&raw).unwrap(), Some(EntityKey(0x1234_5678)));
    raw[21] = 1;
    assert_eq!(peek_node_entity(&raw).unwrap(), None, "a shared node has no single entity");

    assert!(should_exact_scan(EXACT_SCAN_THRESHOLD, 100_000));
    assert!(should_exact_scan(4096, 100_000)); // 4.096% < 5%
    assert!(should_exact_scan(3000, 60_001)); // 4.9999% < 5% -> true
    assert!(!should_exact_scan(3000, 60_000)); // exact 5.0% (> 2048) -> false (kills `<` vs `<=`!)
    assert!(!should_exact_scan(4096, 80_000)); // 5.12% >= 5%
    assert!(!should_exact_scan(4097, 1_000_000)); // > 4096

    // Live and dead nodes, those that pass a filter, and the hits to compare exactly; then the beam width, the visits
    // it needs, and whether it looks two hops far.
    for (live, dead, matching, rerank, expected) in [
        (10_000, 0, None, 64, (64, 2_048, false)),
        (10_000, 0, Some(10_000), 64, (64, 2_048, false)),
        (10_000, 0, Some(2_500), 64, (128, 16_384, true)),
        (10_000, 0, Some(3_500), 64, (109, 9_966, false)),
        (10_000, 0, Some(3_499), 64, (109, 9_969, true)),
        // The deleted count as those do that the filter rejects.
        (3_500, 6_500, None, 64, (109, 9_966, false)),
        (3_499, 6_501, None, 64, (109, 9_969, true)),
        (5_000, 5_000, Some(2_500), 64, (128, 16_384, true)),
        (8_000, 2_000, None, 64, (72, 2_880, false)),
        // Neither the width nor the share has no end.
        (10_000, 0, Some(200), 64, (256, 409_600, true)),
        (10_000, 0, Some(2_500), 400, (512, 65_536, true)),
        (0, 0, Some(0), 64, (256, 8_192_000, true)),
        (1, 1_000_000, None, 64, (256, 819_200, true)),
    ] {
        let params = compute_filtered_ann_params(live, dead, matching, rerank);
        assert_eq!(params, expected, "{live} live, {dead} dead, {matching:?} match, {rerank}");
    }
    // No less than a search needs, or than costs a quarter of the comparison, if the heap has room for that.
    assert_eq!(visit_limit(5_824, 8_000, usize::MAX), 5_824);
    assert_eq!(visit_limit(5_824, 1_000_000, usize::MAX), 250_000);
    assert_eq!(visit_limit(5_824, 1_000_000, 64 << 20), 149_796);
    assert_eq!(visit_limit(5_824, 1_000_000, 0), 32_768);
    assert_eq!(visit_limit(409_600, 409_600, 0), 32_768);
}

#[test]
fn short_vectors_round_trip_inside_a_packed_node() {
    // The vector begins after the node header. A full decode must also
    // leave the cursor at the neighbor list, even for an odd dimension.
    let values = [0.5, -1.0, 2.0];
    for mode in [Quantization::F16, Quantization::F32, Quantization::Sq4, Quantization::Sq8] {
        let node = PackedHnswNode {
            entity: EntityKey(42),
            chunk: 3,
            vec_gen: 7,
            level: 0,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::from_f32(&values, mode),
            neighbors: vec![vec![4, 9]],
        };
        let raw = node.encode();
        assert_eq!(PackedHnswNode::decode(&raw, values.len()).unwrap(), node);
        let vector = BorrowedHnswNode::decode_vec_ref(&raw, values.len()).unwrap();
        assert_eq!(vector.to_owned_quant(), node.vec);
    }
}

#[test]
fn borrowed_node_layers_multi_chunk_ties_and_insert_degree_caps() {
    let budget = &mut ScanBudget::unbounded();
    // 1. `BorrowedHnswNode::layer_bytes` across levels 0, 1, 2 (kills `==` -> `!=` at lines 260, 271)!
    let packed = PackedHnswNode {
        entity: EntityKey(42),
        chunk: 0,
        vec_gen: 1,
        level: 2,
        shared: false,
        parent: None,
        children: 0,
        vec: QuantVec::from_f32(&[1.0, 0.0, 0.0, 0.0], Quantization::Sq8),
        neighbors: vec![vec![1, 2, 3], vec![4, 5], vec![6]],
    };
    let raw = packed.encode();
    let borrowed = BorrowedHnswNode::decode(&raw, 4).unwrap();
    assert_eq!(borrowed.layer_neighbors(0).collect::<Vec<_>>(), vec![1, 2, 3]);
    assert_eq!(borrowed.layer_neighbors(1).collect::<Vec<_>>(), vec![4, 5]);
    assert_eq!(borrowed.layer_neighbors(2).collect::<Vec<_>>(), vec![6]);
    assert!(borrowed.layer_bytes(3).is_none());

    // 2. Multi-chunk entity tie-breaking (`best_chunk_per_entity = true`) AND `best_chunk_per_entity = false`
    //    with `results.len() > ef` (kills lines 1103 & 1125)!
    let store = SimKvStore::new(SimKvConfig::default());
    let mut rw = store.begin_write().unwrap();
    let db = rw.open_subdb("vec_mc", DbFlags::DEFAULT).unwrap();

    // Entity 10 has 3 chunks: chunk 2 (dist ~ 0.0, entry), chunk 1 (dist ~ 0.0, better tie!), chunk 0 (dist = 0.2, worse).
    // Entity 20 has chunk 0 (dist = 0.1).
    let mc_nodes = [
        (0u32, EntityKey(10), 2u32, [1.0f32, 0.0, 0.0, 0.0], vec![vec![1, 2, 3]]),
        (1u32, EntityKey(10), 1u32, [1.0f32, 0.0, 0.0, 0.0], vec![vec![0]]),
        (2u32, EntityKey(10), 0u32, [0.8f32, 0.6, 0.0, 0.0], vec![vec![0]]),
        (3u32, EntityKey(20), 0u32, [0.9f32, 0.43589, 0.0, 0.0], vec![vec![0]]),
    ];
    for (nid, ek, ch, v, nbrs) in mc_nodes {
        let n = PackedHnswNode {
            entity: ek,
            chunk: ch,
            vec_gen: 1,
            level: 0,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::from_f32(&v, Quantization::F32),
            neighbors: nbrs,
        };
        rw.put(db, &node_key(nid), &n.encode()).unwrap();
        rw.put(db, &live_map_key(ek, ch), &LiveMapping::new(1, Some(nid)).encode()).unwrap();
    }
    rw.commit().unwrap();

    let ro = store.begin_read().unwrap();
    let q = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0]);
    // `best_chunk_per_entity = true`:
    // - Starting from node 0 (chunk 2, dist 0.0) visits node 1 (chunk 1, dist 0.0) -> picks smaller chunk 1!
    let res_best = search_layer_beam_filtered(&ro, db, &q, 0, 2, 4096, None, true, false, budget).unwrap().hits;
    let e10 = res_best.iter().find(|(ek, _, _)| *ek == EntityKey(10)).unwrap();
    assert_eq!(e10.1, 1, "equal-distance multi-chunk tie must pick smaller chunk id (1 < 2)");
    // - Starting from node 1 (chunk 1, dist 0.0) visits node 0 (chunk 2, dist 0.0): MUST keep chunk 1 (kills `< -> <=` on `d < prev_dist`)!
    let res_keep_smaller = search_layer_beam_filtered(&ro, db, &q, 1, 2, 4096, None, true, false, budget).unwrap().hits;
    let e10_k = res_keep_smaller.iter().find(|(ek, _, _)| *ek == EntityKey(10)).unwrap();
    assert_eq!(e10_k.1, 1, "higher equal-distance chunk must NOT replace smaller chunk");
    // - Starting from node 2 (chunk 0, dist 0.2) visits node 0 (chunk 2, dist 0.0 < 0.2): MUST replace worse chunk 0 (kills `< -> ==` on `d < prev_dist`)!
    let res_upgrade = search_layer_beam_filtered(&ro, db, &q, 2, 2, 4096, None, true, false, budget).unwrap().hits;
    let e10_u = res_upgrade.iter().find(|(ek, _, _)| *ek == EntityKey(10)).unwrap();
    assert_eq!(e10_u.1, 1, "strictly closer chunk must replace worse chunk 0");
    // `best_chunk_per_entity = false`, `ef = 2`: MUST cap at exactly 2 chunks (evicting worse chunks when `results.len() > ef`)!
    let res_all = search_layer_beam_filtered(&ro, db, &q, 0, 2, 4096, None, false, false, budget).unwrap().hits;
    assert_eq!(res_all.len(), 2, "best_chunk_per_entity=false must enforce exact ef cap");
    drop(ro);

    // 3. 45-node HNSW insert verifies layer-0 degree cap `<= HNSW_M0 (32)` (and `> HNSW_M`, killing `l == 0 -> !=`),
    //    upper-layer degree cap `<= HNSW_M (16)`, and greedy upper-layer descent (`greedy_search_layer` `<` vs `>`)!
    let mut rw2 = store.begin_write().unwrap();
    let db2 = rw2.open_subdb("vec_deg", DbFlags::DEFAULT).unwrap();
    let mut meta = HnswMeta::new(4, Quantization::Sq8, 12345);
    for i in 1..=45u64 {
        let angle = (i as f32) * 0.13;
        let v = [angle.cos(), angle.sin(), (angle * 0.5).cos(), (angle * 0.5).sin()];
        let nid = insert_hnsw_node(&mut rw2, db2, &mut meta, EntityKey(i), 0, 1, &v).unwrap();
        rw2.put(db2, &live_map_key(EntityKey(i), 0), &LiveMapping::new(1, Some(nid)).encode()).unwrap();
    }
    rw2.commit().unwrap();
    assert!(meta.graph.max_level >= 1, "45 nodes must create at least one upper HNSW layer");
    let ro2 = store.begin_read().unwrap();
    let mut max_l0_deg = 0usize;
    for nid in 0..meta.graph.next_node_id {
        let n = load_node(&ro2, db2, nid, 4).unwrap();
        max_l0_deg = max_l0_deg.max(n.neighbors[0].len());
        assert!(n.neighbors[0].len() <= HNSW_M0, "layer 0 degree {} exceeded HNSW_M0={HNSW_M0}", n.neighbors[0].len());
        for (l, nbrs) in n.neighbors.iter().enumerate().skip(1) {
            assert!(nbrs.len() <= HNSW_M, "layer {l} degree {} exceeded HNSW_M={HNSW_M}", nbrs.len());
        }
    }
    assert!(
        max_l0_deg > HNSW_M,
        "layer 0 must allow > HNSW_M ({HNSW_M}) neighbors up to HNSW_M0 ({HNSW_M0}), max was {max_l0_deg}"
    );
    // The very last inserted node receives ZERO reciprocal back-links, so its outgoing layer-0 degree
    // directly proves Phase 2 uses `HNSW_M0` (32) rather than `HNSW_M` (16) (kills `l == 0 -> !=` at line 1357!).
    let last_node = load_node(&ro2, db2, meta.graph.next_node_id - 1, 4).unwrap();
    assert!(
        last_node.neighbors[0].len() > HNSW_M,
        "last inserted node's own layer-0 outgoing degree ({}) must exceed HNSW_M={HNSW_M}",
        last_node.neighbors[0].len()
    );
    // Greedy descent on upper layer must move to a strictly closer node!
    let ep = meta.graph.entry_point.unwrap();
    let target_v = [0.13f32.cos(), 0.13f32.sin(), 0.065f32.cos(), 0.065f32.sin()];
    let qt = PreparedQuery::new(&target_v);
    let ep_raw = load_node_raw(&ro2, db2, ep).unwrap();
    let ep_d = cosine_distance_prepared_vs_quant_ref(&qt, BorrowedHnswNode::decode(&ep_raw, 4).unwrap().vec);
    let (_, gd) = greedy_search_layer(&ro2, db2, &qt, ep, ep_d, 0).unwrap();
    assert!(gd < 0.05, "greedy_search_layer must descend toward closer node, got dist {gd}");
}

#[test]
fn acorn_two_hop_bridges_through_filtered_neighbor_when_beam_is_full() {
    let budget = &mut ScanBudget::unbounded();
    let store = SimKvStore::new(SimKvConfig::default());
    let mut rw = store.begin_write().unwrap();
    let db = rw.open_subdb("vec_acorn", DbFlags::DEFAULT).unwrap();

    // Graph: entry (id=0, entity=10, dist=0.4, allowed) -> bridge (id=1, entity=20, dist=1.0, NOT allowed)
    //        -> target (id=2, entity=30, dist=0.0, allowed).
    // With `ef = 1`, `entry` fills `ef` with `worst = 0.4`. `bridge` has `dist = 1.0 > 0.4` (`in_beam = false`),
    // so plain 1-hop (`enable_two_hop = false`) prunes `bridge` and misses `target`, while ACORN 2-hop
    // (`enable_two_hop = true`) peeks past `bridge` and discovers `target`!
    let nodes = [
        (0u32, EntityKey(10), [0.6f32, 0.8, 0.0, 0.0], vec![vec![1u32]]),
        (1u32, EntityKey(20), [0.0f32, 1.0, 0.0, 0.0], vec![vec![0u32, 2u32]]),
        (2u32, EntityKey(30), [1.0f32, 0.0, 0.0, 0.0], vec![vec![1u32]]),
    ];
    for (nid, ek, v, nbrs) in nodes {
        let n = PackedHnswNode {
            entity: ek,
            chunk: 0,
            vec_gen: 1,
            level: 0,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::from_f32(&v, Quantization::Sq4),
            neighbors: nbrs,
        };
        rw.put(db, &node_key(nid), &n.encode()).unwrap();
        rw.put(db, &live_map_key(ek, 0), &LiveMapping::new(1, Some(nid)).encode()).unwrap();
    }
    rw.commit().unwrap();

    let ro = store.begin_read().unwrap();
    let q = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0]);
    let allowed: FxHashSet<EntityKey> = [EntityKey(10), EntityKey(30)].into_iter().collect();
    let res_1hop =
        search_layer_beam_filtered(&ro, db, &q, 0, 1, 4096, Some(&allowed), true, false, budget).unwrap().hits;
    assert_eq!(res_1hop[0].0, EntityKey(10), "1-hop alone must be trapped behind high-dist filtered bridge");
    let res_2hop =
        search_layer_beam_filtered(&ro, db, &q, 0, 1, 4096, Some(&allowed), true, true, budget).unwrap().hits;
    assert_eq!(res_2hop[0].0, EntityKey(30), "ACORN 2-hop must bridge past filtered node to exact target");
}

#[test]
fn stack3_apply_delta_source_edit_trash_restore_and_check_index_corruptions() {
    use elmdb_engine::{Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_projections::{BuildPolicy, ProjectionRegistry};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvRead};
    use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};
    use std::collections::BTreeMap;
    use std::sync::Arc;

    let make_vec_engine = || {
        let reg = Arc::new(
            ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange).with_external(Arc::new(VectorProjection)),
        );
        let eng = Engine::open_with_projections(
            SimKvStore::new(SimKvConfig::default()),
            SimClock::new(1_700_000_000_000),
            Arc::clone(&reg) as _,
        )
        .unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        fields.insert("note".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
        let mut indexes = BTreeMap::new();
        indexes.insert(
            "emb".into(),
            RawIndex {
                kind: RawIndexKind::Vector { fields: vec!["title".into()], dims: 4, quantization: "sq8".into() },
            },
        );
        let mut types = BTreeMap::new();
        types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });
        eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
        eng.execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d1".into()),
                fields: vec![("title".into(), CanonicalValue::String("one".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d2".into()),
                fields: vec![("title".into(), CanonicalValue::String("two".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d3".into()),
                fields: vec![("title".into(), CanonicalValue::String("three".into()))],
            },
        ])
        .unwrap();
        let idx_id = eng.schema().indexes[0].id;
        let k1 = eng.get_row("d1").unwrap().unwrap().key;
        let k2 = eng.get_row("d2").unwrap().unwrap().key;
        let k3 = eng.get_row("d3").unwrap().unwrap().key;
        set_entity_embeddings(&eng, idx_id, k1, &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
        set_entity_embeddings(&eng, idx_id, k2, &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
        set_entity_embeddings(&eng, idx_id, k3, &[vec![0.0, 0.0, 1.0, 0.0]]).unwrap();
        crate::flush(&eng, idx_id).unwrap();
        (eng, reg, idx_id, k1, k2, k3)
    };

    // 1. P1 #2: `[Patch(source), Trash]` + later `Restore`, and `[Restore, Patch(source)]` retire stale embeddings,
    //    whereas plain `Trash` -> `Restore` WITHOUT source edit preserves and restores them!
    {
        let (eng, reg, idx_id, k1, k2, k3) = make_vec_engine();
        // d1: directly invoke `VectorProjection::apply_entity_delta` for a live entity with a non-source
        // field edit (`changed_fields` = `"note"`, NOT `"title"`) so `ProjectionRegistry`'s field-mask filter
        // cannot short-circuit the call — MUST preserve primary embedding AND keep `pending_count == 0`
        // (kills `!was_live && before.is_some()` and `was_live && source_changed` mutants at lines 1949 & 1958)!
        {
            let (ro, sc) = eng.begin_read_pinned().unwrap();
            let before_row = elmdb_engine::read_packed_row(&ro, &eng.dbs(), k1).unwrap().unwrap();
            let note_fid = sc.type_by_name("Doc").unwrap().field_by_name("note").unwrap().id;
            drop(ro);
            let mut non_source_mask = elmdb_engine::FieldMask::empty();
            non_source_mask.insert(note_fid);
            let delta = elmdb_engine::EntityDelta {
                key: k1,
                type_id: before_row.header.type_id,
                before: Some(Arc::new(before_row.clone())),
                after: Some(Arc::new(before_row)),
                changed_fields: non_source_mask,
                liveness_changed: false,
            };
            eng.run_maintenance_write(|txn, sc, dbs| {
                let def = &sc.indexes[0];
                let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                <VectorProjection as ExternalProjection<SimKvStore>>::apply_entity_delta(
                    &VectorProjection,
                    txn,
                    sc,
                    dbs,
                    def,
                    db,
                    &delta,
                )
            })
            .unwrap();
            let (ro, sc) = eng.begin_read_pinned().unwrap();
            let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
            let h = vector_health_in_txn(&ro, db, &sc.indexes[0]).unwrap();
            assert_eq!(h.pending_count, 0, "non-source edit must not re-enqueue drained embedding");
            assert!(!crate::read_entity_embeddings(&ro, &eng.dbs(), idx_id, k1, 4).unwrap().is_empty());
        }

        // d1: plain Trash -> Restore preserves primary embedding!
        eng.execute_batch(&[WireOp::Trash { target: elmdb_wire::EntityTarget::ExternalId("d1".into()) }]).unwrap();
        eng.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("d1".into()) }]).unwrap();
        crate::flush(&eng, idx_id).unwrap();
        let (ro, _) = eng.begin_read_pinned().unwrap();
        assert!(!crate::read_entity_embeddings(&ro, &eng.dbs(), idx_id, k1, 4).unwrap().is_empty());
        drop(ro);

        // d2: `[Patch(title), Trash]` in one batch -> deletes stale primary embedding so Restore does NOT bring it back!
        eng.execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("d2".into()),
                fields: vec![("title".into(), CanonicalValue::String("two-edited".into()))],
            },
            WireOp::Trash { target: EntityTarget::ExternalId("d2".into()) },
        ])
        .unwrap();
        eng.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("d2".into()) }]).unwrap();
        crate::flush(&eng, idx_id).unwrap();
        let (ro, _) = eng.begin_read_pinned().unwrap();
        assert!(crate::read_entity_embeddings(&ro, &eng.dbs(), idx_id, k2, 4).unwrap().is_empty());
        drop(ro);

        // d3: `Trash`, then `[Restore, Patch(title)]` in one batch -> retires stale pre-trash embedding!
        eng.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("d3".into()) }]).unwrap();
        eng.execute_batch(&[
            WireOp::Restore { target: EntityTarget::ExternalId("d3".into()) },
            WireOp::Patch {
                target: EntityTarget::ExternalId("d3".into()),
                fields: vec![("title".into(), CanonicalValue::String("three-edited".into()))],
            },
        ])
        .unwrap();
        crate::flush(&eng, idx_id).unwrap();
        let (ro, _) = eng.begin_read_pinned().unwrap();
        assert!(crate::read_entity_embeddings(&ro, &eng.dbs(), idx_id, k3, 4).unwrap().is_empty());
        drop(ro);
        assert!(reg.check(&eng, None).unwrap().is_ok());
    }

    // 2. Comprehensive `VectorProjection::check_index` corruption sensitivity!
    type HnswMutateFn<'a> =
        &'a dyn Fn(&mut <SimKvStore as KvStore>::RwTxn, SubDbHandle, &elmdb_engine::IndexDef, EntityKey, EntityKey);
    let check_corrupt = |mutate: HnswMutateFn<'_>| -> Vec<elmdb_projections::IndexMismatch> {
        let (eng, reg, _, k1, k2, _) = make_vec_engine();
        assert!(reg.check(&eng, None).unwrap().is_ok());
        eng.run_maintenance_write(|txn, sc, _dbs| {
            let def = &sc.indexes[0];
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            mutate(txn, db, def, k1, k2);
            Ok(())
        })
        .unwrap();
        reg.check(&eng, None).unwrap().mismatches
    };

    // db == None and non-Vector kind directly on VectorProjection::check_index
    {
        let (eng, _, _, _, _, _) = make_vec_engine();
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        let mut bad_def = sc.indexes[0].clone();
        assert!(
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &VectorProjection,
                &ro,
                &sc,
                &eng.dbs(),
                &bad_def,
                None
            )
            .unwrap()[0]
                .detail
                .contains("missing")
        );
        bad_def.kind = elmdb_engine::IndexKind::Value {
            fields: vec![elmdb_engine::FieldId(1)],
            unique: false,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        };
        let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT).unwrap();
        assert!(
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &VectorProjection,
                &ro,
                &sc,
                &eng.dbs(),
                &bad_def,
                db
            )
            .unwrap()[0]
                .detail
                .contains("not Vector")
        );
    }

    // Corrupt meta, missing meta in non-empty sub-DB, meta dims mismatch
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            t.put(db, &[TAG_META], b"short").unwrap();
        })[0]
            .detail
            .contains("corrupt HNSW meta")
    );
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            t.del(db, &[TAG_META]).unwrap();
        })[0]
            .detail
            .contains("TAG_META missing")
    );
    assert!(
        check_corrupt(&|t, db, def, _, _| {
            let mut m = load_meta_or_init(t, db, def).unwrap();
            m.dims = 8;
            t.put(db, &[TAG_META], &m.encode()).unwrap();
        })[0]
            .detail
            .contains("HNSW meta mismatch")
    );

    // Corrupt live_map key/value, duplicate node_id reference, missing target node
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            t.put(db, &[TAG_LIVE_MAP, 1, 2], b"x").unwrap();
        })[0]
            .detail
            .contains("corrupt live_map key")
    );
    assert!(
        check_corrupt(&|t, db, _, k1, _| {
            t.put(db, &live_map_key(k1, 0), b"x").unwrap();
        })[0]
            .detail
            .contains("corrupt live_map value")
    );
    assert!(
        check_corrupt(&|t, db, _, k1, k2| {
            let lm1 = LiveMapping::decode(&t.get(db, &live_map_key(k1, 0)).unwrap().unwrap()).unwrap();
            let mut lm2 = LiveMapping::decode(&t.get(db, &live_map_key(k2, 0)).unwrap().unwrap()).unwrap();
            lm2.nodes[0] = lm1.nodes[0];
            t.put(db, &live_map_key(k2, 0), &lm2.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("metadata mismatch"))
    );
    assert!(
        check_corrupt(&|t, db, _, k1, _| {
            let mut lm1 = LiveMapping::decode(&t.get(db, &live_map_key(k1, 0)).unwrap().unwrap()).unwrap();
            lm1.nodes[0] = Some(999);
            t.put(db, &live_map_key(k1, 0), &lm1.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("missing HNSW node"))
    );

    // Corrupt TAG_NODES key/value, nid >= next_node_id, quantization mismatch, level > max_level, metadata mismatch
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            t.put(db, &[TAG_NODES, 1], b"x").unwrap();
        })[0]
            .detail
            .contains("corrupt HNSW node key")
    );
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            t.put(db, &node_key(0), b"bad").unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("corrupt HNSW node 0"))
    );
    assert!(
        check_corrupt(&|t, db, def, _, _| {
            let mut m = load_meta_or_init(t, db, def).unwrap();
            m.graph.next_node_id = 1;
            t.put(db, &[TAG_META], &m.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("next_node_id"))
    );
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            let mut n = load_node(t, db, 0, 4).unwrap();
            n.vec = QuantVec::from_f32(&[1.0, 0.0, 0.0, 0.0], Quantization::Sq4);
            t.put(db, &node_key(0), &n.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("quantization mismatch"))
    );
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            let mut n = load_node(t, db, 0, 4).unwrap();
            n.level = 5;
            n.neighbors = vec![vec![1], vec![], vec![], vec![], vec![], vec![]];
            t.put(db, &node_key(0), &n.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("meta.max_level"))
    );
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            let mut n = load_node(t, db, 0, 4).unwrap();
            n.chunk = 77;
            t.put(db, &node_key(0), &n.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("metadata mismatch"))
    );

    // Degree cap exceeded, self-loop, duplicate neighbor, dangling neighbor, node without edges, entry_point corruptions
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            let mut n = load_node(t, db, 0, 4).unwrap();
            n.neighbors[0] = (0..=(HNSW_M0 as u32)).collect();
            t.put(db, &node_key(0), &n.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("exceeds cap"))
    );
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            let mut n = load_node(t, db, 0, 4).unwrap();
            n.neighbors[0] = vec![0, 1, 1, 777];
            t.put(db, &node_key(0), &n.encode()).unwrap();
        })
        .len()
            >= 3
    );
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            let mut n = load_node(t, db, 0, 4).unwrap();
            n.neighbors[0].clear();
            t.put(db, &node_key(0), &n.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("not linked both ways"))
    );
    assert!(
        check_corrupt(&|t, db, def, _, _| {
            let mut m = load_meta_or_init(t, db, def).unwrap();
            m.graph.entry_point = None;
            t.put(db, &[TAG_META], &m.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("entry_point is None"))
    );
    assert!(
        check_corrupt(&|t, db, def, _, _| {
            let mut m = load_meta_or_init(t, db, def).unwrap();
            m.graph.entry_point = Some(999);
            t.put(db, &[TAG_META], &m.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("entry_point 999 missing"))
    );
    assert!(
        check_corrupt(&|t, db, def, _, _| {
            let mut m = load_meta_or_init(t, db, def).unwrap();
            m.graph.max_level = 7;
            t.put(db, &[TAG_META], &m.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("!= meta.max_level"))
    );

    // TAG_PENDING corruptions: bad key, bad value, missing pending for undrained live_map, Delete conflict, count mismatch
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            t.put(db, &[TAG_PENDING, 1], b"x").unwrap();
        })[0]
            .detail
            .contains("corrupt vec_pending key")
    );
    assert!(
        check_corrupt(&|t, db, _, k1, _| {
            t.put(db, &pending_key(k1, 0), &[0xFF]).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("corrupt vec_pending value"))
    );
    assert!(
        check_corrupt(&|t, db, _, k1, _| {
            let mut lm = LiveMapping::decode(&t.get(db, &live_map_key(k1, 0)).unwrap().unwrap()).unwrap();
            lm.nodes[0] = None;
            t.put(db, &live_map_key(k1, 0), &lm.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("missing from vec_pending"))
    );
    assert!(
        check_corrupt(&|t, db, _, k1, _| {
            let mut bad_op = [0u8; 9];
            bad_op[0] = 0x02;
            t.put(db, &pending_key(k1, 0), &bad_op).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("corrupt vec_pending value"))
    );
    // Duplicate `TAG_PENDING` for an already-drained `(ek, chunk)` with matching `vec_gen`
    // must be skipped by `drain_pending_in_txn` without allocating a duplicate HNSW node
    // (kills `lm.vec_gen != gen_id || lm.nodes[0].is_some()` `|| -> &&`).
    {
        let (eng_dup, _, _, k1, _, _) = make_vec_engine();
        eng_dup
            .run_maintenance_write(|txn, sc, dbs| {
                let def = &sc.indexes[0];
                let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
                let lm = LiveMapping::decode(&txn.get(db, &live_map_key(k1, 0))?.unwrap())?;
                assert!(lm.nodes[0].is_some());
                let meta_before = HnswMeta::decode(&txn.get(db, &[TAG_META])?.unwrap())?;
                txn.put(db, &pending_key(k1, 0), &PendingUpsert(lm.vec_gen).encode())?;
                let mut m_inc = meta_before;
                m_inc.pending_count += 1;
                txn.put(db, &[TAG_META], &m_inc.encode())?;
                let (dr, did_work) = drain_pending_in_txn(txn, dbs, def, db, 16)?;
                assert!(did_work);
                assert_eq!(dr.processed, 1);
                let meta_after = HnswMeta::decode(&txn.get(db, &[TAG_META])?.unwrap())?;
                assert_eq!(
                    meta_after.graph.next_node_id, meta_before.graph.next_node_id,
                    "already-drained node with matching gen must not allocate a duplicate HNSW node"
                );
                Ok(())
            })
            .unwrap();
    }

    // Additional mutant-killing checks for `check_index` caps, empty sub-DB, and layer-level invariant:
    // a) Empty vector sub-DB (0 entries, no TAG_META) is valid (kills `txn.entries(db)? > 0 -> >=`).
    {
        let (eng, _, _, _, _, _) = make_vec_engine();
        eng.run_maintenance_write(|txn, sc, _dbs| {
            let db = txn.open_subdb(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
            for target in [db, eng.dbs().embeddings] {
                let mut keys = Vec::new();
                {
                    let mut cur = txn.cursor(target)?;
                    let mut step = cur.first()?;
                    while let Some((k, _)) = step {
                        keys.push(k.to_vec());
                        step = cur.next()?;
                    }
                }
                for k in keys {
                    txn.del(target, &k)?;
                }
            }
            Ok(())
        })
        .unwrap();
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT).unwrap();
        assert!(
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &VectorProjection,
                &ro,
                &sc,
                &eng.dbs(),
                &sc.indexes[0],
                db,
            )
            .unwrap()
            .is_empty()
        );
    }
    // b) >16 corruptions cap strictly at MAX_MISMATCHES = 16 even when a single node triggers
    //    multiple `push_mismatch` calls right across the 14 -> 15 -> 16 -> 17 boundary (kills `< -> <=` at line 2059).
    assert_eq!(
        check_corrupt(&|t, db, _, _, _| {
            // 7 corrupt nodes >= next_node_id -> 2 mismatches each = 14 mismatches; then node 107 triggers
            // `nid >= next_node_id` (15th), `quantization mismatch` (16th), AND `level > max_level`
            // (would be 17th if `<` mutated to `<=`) in the SAME loop iteration!
            for i in 100u32..107u32 {
                t.put(db, &node_key(i), b"bad").unwrap();
            }
            let mut multi_bad = load_node(t, db, 0, 4).unwrap();
            multi_bad.vec = QuantVec::from_f32(&[1.0, 0.0, 0.0, 0.0], Quantization::Sq4);
            multi_bad.level = 9;
            multi_bad.neighbors = vec![vec![]; 10];
            t.put(db, &node_key(107), &multi_bad.encode()).unwrap();
        })
        .len(),
        16
    );
    // c) 2 corrupt TAG_NODES records return >= 2 mismatches (kills `>= -> <` at line 2203).
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            t.put(db, &node_key(0), b"bad0").unwrap();
            t.put(db, &node_key(1), b"bad1").unwrap();
        })
        .len()
            >= 2
    );
    // d) Layer-1 edge pointing to a level-0 neighbor (kills `(nb_level as usize) < l -> false` at line 2296).
    assert!(
        check_corrupt(&|t, db, def, _, _| {
            let mut m = load_meta_or_init(t, db, def).unwrap();
            m.graph.max_level = 1;
            m.graph.entry_point = Some(0);
            t.put(db, &[TAG_META], &m.encode()).unwrap();
            let mut n0 = load_node(t, db, 0, 4).unwrap();
            n0.level = 1;
            n0.neighbors = vec![vec![1], vec![1]];
            t.put(db, &node_key(0), &n0.encode()).unwrap();
            let mut n1 = load_node(t, db, 1, 4).unwrap();
            n1.level = 0;
            n1.neighbors = vec![vec![0]];
            t.put(db, &node_key(1), &n1.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("with level 0"))
    );
    // e) Emptying the layer-0 lists of 2 nodes breaks each node's own tree edge: >= 2 mismatches.
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            for nid in [0u32, 1u32] {
                let mut n = load_node(t, db, nid, 4).unwrap();
                n.neighbors[0].clear();
                t.put(db, &node_key(nid), &n.encode()).unwrap();
            }
        })
        .iter()
        .filter(|m| m.detail.contains("not linked both ways"))
        .count()
            >= 2
    );
    // f) 2 corrupt TAG_PENDING values return >= 2 mismatches (kills `>= -> <` at line 2388).
    assert!(
        check_corrupt(&|t, db, _, k1, k2| {
            t.put(db, &pending_key(k1, 0), &[0xFF]).unwrap();
            t.put(db, &pending_key(k2, 0), &[0xFF]).unwrap();
        })
        .iter()
        .filter(|m| m.detail.contains("corrupt vec_pending value"))
        .count()
            >= 2
    );
    // g) 2 undrained live_map entries missing from TAG_PENDING return >= 2 mismatches (kills `>= -> <` at line 2397).
    assert!(
        check_corrupt(&|t, db, _, k1, k2| {
            for k in [k1, k2] {
                let mut lm = LiveMapping::decode(&t.get(db, &live_map_key(k, 0)).unwrap().unwrap()).unwrap();
                lm.nodes[0] = None;
                t.put(db, &live_map_key(k, 0), &lm.encode()).unwrap();
            }
        })
        .iter()
        .filter(|m| m.detail.contains("missing from vec_pending"))
        .count()
            >= 2
    );
    // h) Stored quantized vector mismatch (valid SQ8 framing & matching quantization tag, but swapped/corrupted
    //    vector data vs primary `dbs.embeddings`) MUST be caught by `check_index`.
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            let mut n0 = load_node(t, db, 0, 4).unwrap();
            n0.vec = QuantVec::from_f32(&[0.0, 0.0, 1.0, 0.0], Quantization::Sq8);
            t.put(db, &node_key(0), &n0.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("stored vector mismatch"))
    );
    // i) `node.vec_gen >= meta.next_vec_gen` MUST be caught.
    assert!(
        check_corrupt(&|t, db, def, _, _| {
            let m = load_meta_or_init(t, db, def).unwrap();
            let mut n0 = load_node(t, db, 0, 4).unwrap();
            n0.vec_gen = m.next_vec_gen;
            t.put(db, &node_key(0), &n0.encode()).unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("meta.next_vec_gen"))
    );
    // j) Unknown table tag (> TAG_MEMBERS) MUST be caught.
    assert!(
        check_corrupt(&|t, db, _, _, _| {
            t.put(db, &[TAG_MEMBERS + 1, 0xAA], b"stray").unwrap();
        })
        .iter()
        .any(|m| m.detail.contains("unknown HNSW table tag 0x06"))
    );
    // k) Reachability follows edges the way search walks them: a node that only points into the graph is as lost to
    //    a search as a disconnected one, and both MUST be caught with the exact unreachable count.
    {
        let (eng, _, idx_id, _, _, _) = make_vec_engine();
        // Add one more entity (node 3) and drain so we have a 4-node graph.
        eng.execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d4".into()),
            fields: vec![("title".into(), CanonicalValue::String("four".into()))],
        }])
        .unwrap();
        let k4 = eng.get_row("d4").unwrap().unwrap().key;
        set_entity_embeddings(&eng, idx_id, k4, &[vec![0.0, 0.0, 0.0, 1.0]]).unwrap();
        crate::flush(&eng, idx_id).unwrap();

        let mismatches_with = |edges: [&[u32]; 4]| -> Vec<String> {
            eng.run_maintenance_write(|txn, sc, _dbs| {
                let db = txn.open_subdb(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
                let mut m = load_meta_or_init(txn, db, &sc.indexes[0])?;
                m.graph.entry_point = Some(0);
                m.graph.max_level = 0;
                txn.put(db, &[TAG_META], &m.encode())?;
                // Spanning tree 0 - 1 - 2 - 3.
                for (nid, nbs) in (0u32..).zip(edges) {
                    let mut n = load_node(txn, db, nid, 4)?;
                    n.level = 0;
                    n.parent = nid.checked_sub(1);
                    n.children = u8::from(nid < 3);
                    n.neighbors = vec![nbs.to_vec()];
                    txn.put(db, &node_key(nid), &n.encode())?;
                }
                Ok(())
            })
            .unwrap();
            let (ro, sc) = eng.begin_read_pinned().unwrap();
            let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT).unwrap();
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &VectorProjection,
                &ro,
                &sc,
                &eng.dbs(),
                &sc.indexes[0],
                db,
            )
            .unwrap()
            .into_iter()
            .map(|m| m.detail)
            .collect()
        };
        assert_eq!(mismatches_with([&[1], &[0, 2], &[1, 3], &[2]]), Vec::<String>::new());
        for (edges, unreachable, unlinked) in [
            ([&[1][..], &[0], &[1, 3], &[2]], 2, 2), // 2 points at 1, nothing points at 2
            ([&[1][..], &[0], &[3], &[2]], 2, 2),    // {0, 1} and {2, 3} apart
            ([&[1][..], &[0, 2], &[1], &[2]], 1, 3), // 3 points at 2, nothing points at 3
        ] {
            let details = mismatches_with(edges);
            assert!(
                details.iter().any(|d| d.contains(&format!("{unreachable} node(s) unreachable from entry_point 0"))),
                "{edges:?}: {details:?}"
            );
            assert!(
                details.iter().any(|d| d.contains(&format!("node {unlinked} and its parent"))),
                "{edges:?}: {details:?}"
            );
        }
    }
}

#[test]
fn stack5_acorn_two_hop_caps_enforce_expansion_probe_and_visit_bounds() {
    let budget = &mut ScanBudget::unbounded();
    // 1. Verify default `acorn_two_hop_caps` arithmetic (kills `/ -> *` and `saturating_mul(2)`).
    assert_eq!(acorn_two_hop_caps(1, 0), (4096, 2048, 8192));
    assert_eq!(acorn_two_hop_caps(200, 100), (6400, 3200, 12800));
    assert_eq!(acorn_two_hop_caps(1, 10_000), (10_000, 5000, 20_000));

    // 2. Build a small deterministic Layer-0 graph where `ef = 1` and
    //    entry node 0 (allowed, `d = 0.4`) fills the beam so neither filtered bridge (`d = 1.0 > 0.4`)
    //    enters `candidates` — targets 2 (`d = 0.05`) and 4 (`d = 0.0`) are ONLY reachable via ACORN 2-hop!
    let store = SimKvStore::new(SimKvConfig::default());
    let mut w = store.begin_write().unwrap();
    let db = w.open_subdb("acorn_caps", DbFlags::DEFAULT).unwrap();
    let put_node = |w: &mut <SimKvStore as KvStore>::RwTxn,
                    db: SubDbHandle,
                    nid: u32,
                    ek: u64,
                    v: [f32; 4],
                    neighbors: Vec<u32>| {
        let node = PackedHnswNode {
            entity: EntityKey(ek),
            chunk: 0,
            vec_gen: 1,
            level: 0,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::F32(v.to_vec()),
            neighbors: vec![neighbors],
        };
        w.put(db, &node_key(nid), &node.encode()).unwrap();
        let lm = LiveMapping::new(1, Some(nid));
        w.put(db, &live_map_key(EntityKey(ek), 0), &lm.encode()).unwrap();
    };
    put_node(&mut w, db, 0, 100, [0.6, 0.8, 0.0, 0.0], vec![1, 3]);
    put_node(&mut w, db, 1, 101, [0.0, 1.0, 0.0, 0.0], vec![10, 11, 2]);
    put_node(&mut w, db, 10, 110, [0.0, 0.0, 1.0, 0.0], vec![]);
    put_node(&mut w, db, 11, 111, [0.0, 0.0, 0.0, 1.0], vec![]);
    put_node(&mut w, db, 2, 2, [0.95, 0.31, 0.0, 0.0], vec![]);
    put_node(&mut w, db, 3, 103, [0.0, 1.0, 0.0, 0.0], vec![4]);
    put_node(&mut w, db, 4, 4, [1.0, 0.0, 0.0, 0.0], vec![]);
    w.commit().unwrap();

    let ro = store.begin_read().unwrap();
    let q = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0]);
    let mut allowed = FxHashSet::default();
    allowed.insert(EntityKey(100));
    allowed.insert(EntityKey(2));
    allowed.insert(EntityKey(4));

    // Generous caps: both bridges expand and the strictly best 2-hop target `EntityKey(4)` wins.
    let all = search_layer_beam_filtered_with_caps(&ro, db, &q, 0, 1, 100, 10, 100, Some(&allowed), true, true, budget)
        .unwrap()
        .hits;
    assert_eq!(all[0].0, EntityKey(4), "generous caps must find best 2-hop target EntityKey(4): {all:?}");

    // (a) `max_two_hop = 1`: ONLY bridge 1 expands (winner is EntityKey(2), NOT EntityKey(4)).
    //     Kills `two_hop_expansions < max_two_hop` (`< -> <=`) AND `two_hop_expansions += 1` (`+= -> *=`)!
    let cap_exp =
        search_layer_beam_filtered_with_caps(&ro, db, &q, 0, 1, 100, 1, 100, Some(&allowed), true, true, budget)
            .unwrap()
            .hits;
    assert_eq!(cap_exp[0].0, EntityKey(2), "max_two_hop=1 must stop after bridge 1: {cap_exp:?}");

    // (b) `max_two_hop_probes = 2` (with generous `max_visits = 100`): bridge 1 probes 10 & 11 and stops
    //     BEFORE probing neighbor index 2 (EntityKey(2)), and bridge 3 cannot start either -> entry EntityKey(100) wins!
    //     Kills `two_hop_probes < max_two_hop_probes` (`< -> <=`), `|| -> &&` (probe side), and `two_hop_probes += 1` (`+= -> *=`)!
    let cap_probes =
        search_layer_beam_filtered_with_caps(&ro, db, &q, 0, 1, 100, 10, 2, Some(&allowed), true, true, budget)
            .unwrap()
            .hits;
    assert_eq!(cap_probes[0].0, EntityKey(100), "max_two_hop_probes=2 must stop before 3rd neighbor: {cap_probes:?}");
    // At `max_two_hop_probes = 3`, bridge 1 reaches EntityKey(2) on probe #3, then bridge 3 cannot expand (`3 < 3` false)!
    let cap_probes3 =
        search_layer_beam_filtered_with_caps(&ro, db, &q, 0, 1, 100, 10, 3, Some(&allowed), true, true, budget)
            .unwrap()
            .hits;
    assert_eq!(cap_probes3[0].0, EntityKey(2), "max_two_hop_probes=3 must stop after EntityKey(2): {cap_probes3:?}");

    // (c) `max_visits = 2`: visited = {0, 1} (len 2 == max_visits) -> bridge 1 cannot start 2-hop!
    //     Kills `visited.len() < max_visits` (`< -> <=`)!
    let cap_vis2 =
        search_layer_beam_filtered_with_caps(&ro, db, &q, 0, 1, 2, 10, 100, Some(&allowed), true, true, budget)
            .unwrap()
            .hits;
    assert_eq!(cap_vis2[0].0, EntityKey(100), "max_visits=2 must stop 2-hop when visited.len()==2: {cap_vis2:?}");
    drop(ro);

    // For inner `visited.len() >= max_visits` break: bridge 1 has 2 allowed neighbors [2, 4] and `max_visits = 3`.
    let mut w2 = store.begin_write().unwrap();
    let db2 = w2.open_subdb("acorn_caps2", DbFlags::DEFAULT).unwrap();
    put_node(&mut w2, db2, 0, 100, [0.6, 0.8, 0.0, 0.0], vec![1]);
    put_node(&mut w2, db2, 1, 101, [0.0, 1.0, 0.0, 0.0], vec![2, 4]);
    put_node(&mut w2, db2, 2, 2, [0.95, 0.31, 0.0, 0.0], vec![]);
    put_node(&mut w2, db2, 4, 4, [1.0, 0.0, 0.0, 0.0], vec![]);
    w2.commit().unwrap();
    let ro2 = store.begin_read().unwrap();
    // visited = {0} -> 1-hop adds 1 (len=2 < 3) -> inner 2-hop adds 2 (len=3 >= 3) -> inner break stops before 4!
    let cap_vis3 =
        search_layer_beam_filtered_with_caps(&ro2, db2, &q, 0, 1, 3, 10, 100, Some(&allowed), true, true, budget)
            .unwrap()
            .hits;
    assert_eq!(cap_vis3[0].0, EntityKey(2), "inner visited.len() >= max_visits must break before 4: {cap_vis3:?}");
}

#[test]
fn mem_hnsw_txn_kv_mut_contract() {
    let mut txn = MemHnswTxn::default();
    let db = SubDbHandle::from_raw(0);
    assert!(txn.open_subdb("x", DbFlags::DEFAULT).is_err());
    assert!(txn.cursor(db).is_err());
    assert_eq!(txn.open_subdb_existing("x", DbFlags::DEFAULT).unwrap(), None);
    assert_eq!(txn.txnid(), 0);
    assert_eq!(txn.entries(db).unwrap(), 0);
    assert_eq!(txn.get(db, b"a").unwrap(), None);
    assert!(txn.put_no_overwrite(db, b"a", b"1").unwrap());
    assert!(!txn.put_no_overwrite(db, b"a", b"2").unwrap());
    assert_eq!(txn.entries(db).unwrap(), 1);
    assert_eq!(txn.get(db, b"a").unwrap().as_deref(), Some(&b"1"[..]));
    txn.put(db, b"a", b"3").unwrap();
    assert_eq!(txn.get(db, b"a").unwrap().as_deref(), Some(&b"3"[..]));
    assert!(txn.del(db, b"a").unwrap());
    assert!(!txn.del(db, b"a").unwrap());
    assert_eq!(txn.get(db, b"a").unwrap(), None);
    txn.put(db, b"b", b"4").unwrap();
    txn.truncate(db).unwrap();
    assert!(txn.map.is_empty());
    let mut cur = MemHnswCursor;
    assert!(cur.first().is_err());
    assert!(cur.last().is_err());
    assert!(cur.seek_ge(b"a").is_err());
    assert!(cur.seek_within(b"a", b"a").is_err());
    assert!(cur.seek_exact(b"a").is_err());
    assert!(cur.next().is_err());
    assert!(cur.prev().is_err());
}

#[test]
fn stage1c2b_check_index_reports_corrupt_primary_embedding_and_stray_keys() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_wire::{CanonicalValue, WireOp};
    use std::collections::BTreeMap;

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, elmdb_sim::SimClock::new(1_000)).unwrap();
    let raw = RawSchema {
        types: BTreeMap::from([(
            "Doc".into(),
            RawType {
                fields: BTreeMap::from([(
                    "title".into(),
                    RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                )]),
                indexes: BTreeMap::from([(
                    "emb".into(),
                    RawIndex {
                        kind: RawIndexKind::Vector {
                            fields: vec!["title".into()],
                            dims: 4,
                            quantization: "sq8".into(),
                        },
                    },
                )]),
                ..Default::default()
            },
        )]),
        relations: BTreeMap::new(),
    };
    eng.set_schema(&raw).unwrap();
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d1".into()),
        fields: vec![("title".into(), CanonicalValue::String("hello".into()))],
    }])
    .unwrap();
    let ek = eng.get_row("d1").unwrap().unwrap().key;
    let def = eng.schema().indexes.iter().find(|i| i.name == "emb").unwrap().clone();
    let vproj = VectorProjection;
    set_entity_embeddings(&eng, def.id, ek, &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();

    let run_check = || {
        eng.with_read_pinned(|ro, schema| {
            let d = schema.index_by_id(def.id).unwrap();
            let db = ro.open_subdb_existing(&d.tree_name(), DbFlags::DEFAULT)?;
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(&vproj, ro, schema, &eng.dbs(), d, db)
        })
        .unwrap()
    };
    // Pre-drain check (`actual_pending_count == 1`): kills `+ actual_pending_count` -> `-`.
    assert!(run_check().is_empty());
    drain_pending_batch(&eng, def.id, 16).unwrap();
    assert!(run_check().is_empty());

    // 1. Stray key under `TAG_META` prefix (`[TAG_META, 0x01]`) is caught by `txn.entries(db)` total check!
    eng.run_maintenance_write(|txn, schema, _dbs| {
        let d = schema.index_by_id(def.id).unwrap();
        let db = txn.open_subdb(&d.tree_name(), DbFlags::DEFAULT)?;
        txn.put(db, &[TAG_META, 0x01], b"stray")?;
        Ok(())
    })
    .unwrap();
    let m_stray = run_check();
    assert!(m_stray.iter().any(|m| m.detail.contains("stray")), "got {m_stray:?}");
    eng.run_maintenance_write(|txn, schema, _dbs| {
        let d = schema.index_by_id(def.id).unwrap();
        let db = txn.open_subdb(&d.tree_name(), DbFlags::DEFAULT)?;
        txn.del(db, &[TAG_META, 0x01])?;
        Ok(())
    })
    .unwrap();
    assert!(run_check().is_empty());

    // 2. Corrupt primary embedding in `dbs.embeddings` reports `IndexMismatch` instead of `Err(Corrupted)`.
    eng.run_maintenance_write(|txn, _schema, dbs| {
        txn.put(dbs.embeddings, &primary_emb_key(def.id, ek, 0), &[0x01])?;
        Ok(())
    })
    .unwrap();
    let m_emb = run_check();
    assert!(m_emb.iter().any(|m| m.detail.contains("corrupt primary embedding")), "got {m_emb:?}");
    assert!(
        m_emb.iter().any(|m| m.detail.contains("live_map")),
        "check_index must continue past first corrupt primary embedding: {m_emb:?}"
    );

    // 3. Corrupt `TAG_LIVE_MAP` & `TAG_PENDING` records do NOT early-return before unknown-tag/stray checks.
    set_entity_embeddings(&eng, def.id, ek, &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    drain_pending_batch(&eng, def.id, 16).unwrap();
    eng.run_maintenance_write(|txn, sc, _dbs| {
        let db = txn.open_subdb(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
        txn.put(db, &[TAG_LIVE_MAP, 0x01], b"bad-live")?;
        txn.put(db, &[TAG_PENDING, 0x02], b"bad-pending")?;
        txn.put(db, &[0xFE, 0x01], b"stray-tag")?;
        Ok(())
    })
    .unwrap();
    let m_multi = run_check();
    assert!(m_multi.iter().any(|m| m.detail.contains("corrupt live_map")), "got {m_multi:?}");
    assert!(m_multi.iter().any(|m| m.detail.contains("corrupt vec_pending")), "got {m_multi:?}");
    assert!(m_multi.iter().any(|m| m.detail.contains("unknown") || m.detail.contains("stray")), "got {m_multi:?}");

    // 3b. >16 corrupt `TAG_LIVE_MAP` / `TAG_PENDING` keys cap strictly at MAX_MISMATCHES = 16.
    eng.run_maintenance_write(|txn, sc, _dbs| {
        let db = txn.open_subdb(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
        for i in 0u8..17 {
            txn.put(db, &[TAG_LIVE_MAP, i], b"bad-live")?;
            txn.put(db, &[TAG_PENDING, i], b"bad-pending")?;
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(run_check().len(), 16, "corrupt live_map/pending must cap strictly at 16");

    // 4. `db == None`: reports missing sub-DB when >= 1 live embedding exists, clean when only
    //    other-index embeddings or trashed-entity embeddings exist, and clean when 0 embeddings exist.
    let m_none_with_emb = eng
        .with_read_pinned(|ro, schema| {
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                schema,
                &eng.dbs(),
                &schema.indexes[0],
                None,
            )
        })
        .unwrap();
    assert!(
        m_none_with_emb.iter().any(|m| m.detail.contains("vector sub-DB missing")),
        "live embeddings with db==None must report missing sub-DB: {m_none_with_emb:?}"
    );
    // Replace `def.id`'s embedding with an embedding for a DIFFERENT index (`IndexId(99)`) on the LIVE entity `d1`:
    // `db == None` MUST be clean (kills `k.len() != 16 || k[0..4] != prefix` -> `&&`)!
    eng.run_maintenance_write(|txn, _sc, dbs| {
        txn.del(dbs.embeddings, &primary_emb_key(def.id, ek, 0))?;
        txn.put(dbs.embeddings, &primary_emb_key(IndexId(99), ek, 0), b"other-idx")?;
        Ok(())
    })
    .unwrap();
    let m_none_other_idx = eng
        .with_read_pinned(|ro, schema| {
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                schema,
                &eng.dbs(),
                &schema.indexes[0],
                None,
            )
        })
        .unwrap();
    assert!(
        m_none_other_idx.is_empty(),
        "other-index embedding on live entity with db==None must be clean: {m_none_other_idx:?}"
    );
    // Restore `def.id`'s embedding on `d1`, then trash `d1`: `db == None` MUST be clean (kills `!is_trashed && ... -> ||`)!
    set_entity_embeddings(&eng, def.id, ek, &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    eng.execute_batch(&[WireOp::Trash { target: elmdb_wire::EntityTarget::ExternalId("d1".into()) }]).unwrap();
    let m_none_trashed = eng
        .with_read_pinned(|ro, schema| {
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                schema,
                &eng.dbs(),
                &schema.indexes[0],
                None,
            )
        })
        .unwrap();
    assert!(m_none_trashed.is_empty(), "trashed entity embedding with db==None must be clean: {m_none_trashed:?}");
    eng.run_maintenance_write(|txn, _sc, dbs| {
        let mut keys = Vec::new();
        {
            let mut cur = txn.cursor(dbs.embeddings)?;
            let mut step = cur.first()?;
            while let Some((k, _)) = step {
                keys.push(k.to_vec());
                step = cur.next()?;
            }
        }
        for k in keys {
            txn.del(dbs.embeddings, &k)?;
        }
        Ok(())
    })
    .unwrap();
    let m_none_clean = eng
        .with_read_pinned(|ro, schema| {
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                schema,
                &eng.dbs(),
                &schema.indexes[0],
                None,
            )
        })
        .unwrap();
    assert!(m_none_clean.is_empty(), "empty embeddings with db==None must be clean: {m_none_clean:?}");
}

#[test]
fn hnsw_boundary_mutants_killed() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_wire::{CanonicalValue, WireOp};
    use std::collections::BTreeMap;

    // 1. `HnswMeta::should_compact` & `HnswMeta::decode` exact boundaries (codec.rs:35, 79).
    let mut meta = HnswMeta::new(16_384, Quantization::Sq8, 0x1234);
    meta.graph.max_level = HNSW_MAX_LEVEL;
    let decoded_meta = HnswMeta::decode(&meta.encode()).expect("dims=16384, max_level=HNSW_MAX_LEVEL valid");
    assert_eq!(decoded_meta.dims, 16_384);
    assert_eq!(decoded_meta.graph.max_level, HNSW_MAX_LEVEL);
    let mut bad_meta = meta;
    bad_meta.dims = 16_385;
    assert!(HnswMeta::decode(&bad_meta.encode()).is_err());
    let mut bad_level_meta = meta;
    bad_level_meta.graph.max_level = HNSW_MAX_LEVEL + 1;
    assert!(HnswMeta::decode(&bad_level_meta.encode()).is_err());

    let mut cmp_meta = HnswMeta::new(4, Quantization::Sq8, 1);
    cmp_meta.graph.live_nodes = 0;
    cmp_meta.graph.dead_nodes = COMPACT_MIN_NODES; // total == COMPACT_MIN_NODES -> false
    assert!(!cmp_meta.should_compact());
    cmp_meta.graph.live_nodes = 3 * COMPACT_MIN_NODES + 1;
    cmp_meta.graph.dead_nodes = COMPACT_MIN_NODES; // total = 4*MIN + 1, dead*4 = 4*MIN < total -> false
    assert!(!cmp_meta.should_compact());
    cmp_meta.graph.live_nodes = 3 * COMPACT_MIN_NODES;
    cmp_meta.graph.dead_nodes = COMPACT_MIN_NODES + 1; // total = 4*MIN + 1, dead*4 > total -> true
    assert!(cmp_meta.should_compact());

    // 2. `BorrowedHnswNode::decode` at exact `level == HNSW_MAX_LEVEL` (codec.rs:170, 225).
    let mut max_neighbors = vec![Vec::new(); (HNSW_MAX_LEVEL as usize) + 1];
    max_neighbors[HNSW_MAX_LEVEL as usize].push(77);
    let max_node = PackedHnswNode {
        entity: EntityKey(9),
        chunk: 0,
        vec_gen: 1,
        level: HNSW_MAX_LEVEL,
        shared: false,
        parent: None,
        children: 0,
        vec: QuantVec::from_f32(&[1.0, 0.0, 0.0, 0.0], Quantization::Sq8),
        neighbors: max_neighbors,
    };
    let max_raw = max_node.encode();
    let borrowed = BorrowedHnswNode::decode(&max_raw, 4).expect("level == HNSW_MAX_LEVEL must decode");
    assert_eq!(borrowed.level, HNSW_MAX_LEVEL);
    assert_eq!(borrowed.layer_neighbors(HNSW_MAX_LEVEL as usize).collect::<Vec<_>>(), vec![77]);
    assert!(borrowed.layer_neighbors((HNSW_MAX_LEVEL as usize) + 1).next().is_none());
    let mut over_raw = max_raw.clone();
    over_raw[20] = HNSW_MAX_LEVEL + 1;
    assert!(BorrowedHnswNode::decode(&over_raw, 4).is_err());

    // 3. `insert_hnsw_node` equal-level tie keeps existing entry_point (maintain.rs:531 `>` vs `>=`),
    //    AND `search_layer_beam` exact distance equality `d == worst_now` does NOT expand (query.rs:126 `<` vs `<=`).
    let kv = SimKvStore::new(SimKvConfig::default());
    let mut txn = kv.begin_write().unwrap();
    let db = txn.open_subdb("hnsw_boundary", DbFlags::DEFAULT).unwrap();
    let mut m = HnswMeta::new(4, Quantization::Sq8, 0xCAFE);
    let mut lvl0_keys = Vec::new();
    for k in 1u64..100 {
        if deterministic_level(m.seed, EntityKey(k), 0) == 0 {
            lvl0_keys.push(EntityKey(k));
            if lvl0_keys.len() == 2 {
                break;
            }
        }
    }
    assert_eq!(lvl0_keys.len(), 2);
    let id1 = insert_hnsw_node(&mut txn, db, &mut m, lvl0_keys[0], 0, 1, &[1.0, 0.0, 0.0, 0.0]).unwrap();
    let id2 = insert_hnsw_node(&mut txn, db, &mut m, lvl0_keys[1], 0, 2, &[0.0, 1.0, 0.0, 0.0]).unwrap();
    assert_ne!(id1, id2);
    assert_eq!(m.graph.max_level, 0);
    assert_eq!(m.graph.entry_point, Some(id1), "equal-level insert must not overwrite entry_point");

    // Explicit 3-node layer-0 graph: 0 -> [1], 1 -> [2], 2 -> [].
    // Query = [1, 0, 0, 0]. Nodes 0 and 1 have identical vector [0, 1, 0, 0] (d == worst_now),
    // while node 2 has exact match [1, 0, 0, 0] (d == 0.0). With ef == 1:
    //   - `<`: node 1 has d == worst_now and results.len() == 1 (not < ef), so node 1 is skipped -> returns [0].
    //   - `<=` mutant: node 1 is expanded and reaches node 2 -> returns [2]!
    let db_beam = txn.open_subdb("hnsw_beam_eq", DbFlags::DEFAULT).unwrap();
    let n0 = PackedHnswNode {
        entity: EntityKey(10),
        chunk: 0,
        vec_gen: 1,
        level: 0,
        shared: false,
        parent: None,
        children: 0,
        vec: QuantVec::from_f32(&[0.0, 1.0, 0.0, 0.0], Quantization::Sq8),
        neighbors: vec![vec![1]],
    };
    let n1 = PackedHnswNode {
        entity: EntityKey(11),
        chunk: 0,
        vec_gen: 2,
        level: 0,
        shared: false,
        parent: None,
        children: 0,
        vec: QuantVec::from_f32(&[0.0, 1.0, 0.0, 0.0], Quantization::Sq8),
        neighbors: vec![vec![2]],
    };
    let n2 = PackedHnswNode {
        entity: EntityKey(12),
        chunk: 0,
        vec_gen: 3,
        level: 0,
        shared: false,
        parent: None,
        children: 0,
        vec: QuantVec::from_f32(&[1.0, 0.0, 0.0, 0.0], Quantization::Sq8),
        neighbors: vec![vec![]],
    };
    txn.put(db_beam, &node_key(0), &n0.encode()).unwrap();
    txn.put(db_beam, &node_key(1), &n1.encode()).unwrap();
    txn.put(db_beam, &node_key(2), &n2.encode()).unwrap();
    let q = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0]);
    let beam = search_layer_beam(&txn, db_beam, &q, 0, 1, 0, &mut ScanBudget::unbounded()).unwrap();
    assert_eq!(beam.len(), 1);
    assert_eq!(beam[0].id, 0, "d == worst_now at full ef must not expand equal-distance neighbor");
    drop(txn);

    // 4. `search_near` best_chunk_per_entity tie-break prefers lowest chunk index (query.rs:540).
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, elmdb_sim::SimClock::new(1_000)).unwrap();
    let raw = RawSchema {
        types: BTreeMap::from([(
            "Doc".into(),
            RawType {
                fields: BTreeMap::from([(
                    "title".into(),
                    RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                )]),
                indexes: BTreeMap::from([(
                    "emb".into(),
                    RawIndex {
                        kind: RawIndexKind::Vector {
                            fields: vec!["title".into()],
                            dims: 4,
                            quantization: "sq8".into(),
                        },
                    },
                )]),
                ..Default::default()
            },
        )]),
        relations: BTreeMap::new(),
    };
    eng.set_schema(&raw).unwrap();
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d1".into()),
        fields: vec![("title".into(), CanonicalValue::String("hello".into()))],
    }])
    .unwrap();
    let ek = eng.get_row("d1").unwrap().unwrap().key;
    let def = eng.schema().indexes.iter().find(|i| i.name == "emb").unwrap().clone();
    // Insert two identical-vector chunks (chunk 0 and chunk 1) and drain BOTH into HNSW so they hit `pool`!
    let same = vec![1.0f32, 0.0, 0.0, 0.0];
    set_entity_embeddings(&eng, def.id, ek, &[same.clone(), same]).unwrap();
    drain_pending_batch(&eng, def.id, 16).unwrap();
    let hits = eng
        .with_read_pinned(|ro, sc| {
            let d = sc.index_by_id(def.id).unwrap();
            let db = ro.open_subdb_existing(&d.tree_name(), DbFlags::DEFAULT)?.unwrap();
            search_near(
                ro,
                &eng.dbs(),
                d,
                db,
                &[1.0, 0.0, 0.0, 0.0],
                SearchNearOpts { top_k: 4, candidates: None, best_chunk_per_entity: true },
            )
        })
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, ek);
    assert_eq!(hits[0].chunk, 0, "equal-distance chunks in HNSW pool must tie-break to lowest chunk");

    // 5. Pin golden `deterministic_level` outputs across diverse seeds/entities/chunks so any bit-mixing
    //    mutation in SplitMix64 (`codec.rs:321-331`) is immediately caught.
    let golden_lvls: Vec<u8> =
        (0u64..64).map(|k| deterministic_level(0x9E37_79B9_7F4A_7C15, EntityKey(k), (k % 5) as u32)).collect();
    assert_eq!(
        golden_lvls,
        vec![
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0, 0,
        ]
    );

    // 6. `set_entity_embeddings_by_ext_id` disambiguates same index name across two entity types (maintain.rs:149).
    let two_type_store = SimKvStore::new(SimKvConfig::default());
    let eng2 = Engine::open(two_type_store, elmdb_sim::SimClock::new(2_000)).unwrap();
    let mk_type = || RawType {
        fields: BTreeMap::from([(
            "title".into(),
            RawField { kind: RawFieldKind::String, optional: false, nullable: false },
        )]),
        indexes: BTreeMap::from([(
            "emb".into(),
            RawIndex {
                kind: RawIndexKind::Vector { fields: vec!["title".into()], dims: 4, quantization: "sq8".into() },
            },
        )]),
        ..Default::default()
    };
    eng2.set_schema(&RawSchema {
        types: BTreeMap::from([("DocA".into(), mk_type()), ("DocB".into(), mk_type())]),
        relations: BTreeMap::new(),
    })
    .unwrap();
    eng2.execute_batch(&[
        WireOp::Create {
            type_name: "DocA".into(),
            external_id: Some("a1".into()),
            fields: vec![("title".into(), CanonicalValue::String("a".into()))],
        },
        WireOp::Create {
            type_name: "DocB".into(),
            external_id: Some("b1".into()),
            fields: vec![("title".into(), CanonicalValue::String("b".into()))],
        },
    ])
    .unwrap();
    let doc_b_tid = eng2.schema().type_by_name("DocB").unwrap().id;
    let doc_b_idx = eng2.schema().indexes.iter().find(|i| i.type_id == doc_b_tid && i.name == "emb").unwrap().id;
    let (resolved_idx, _, _) =
        set_entity_embeddings_by_ext_id(&eng2, "emb", "b1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    assert_eq!(resolved_idx, doc_b_idx, "unqualified index name must resolve to the entity's own type");
    let (qual_idx, _, _) =
        set_entity_embeddings_by_ext_id(&eng2, "DocB.emb", "b1", &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
    assert_eq!(qual_idx, doc_b_idx);
    assert_eq!(
        set_entity_embeddings_by_ext_id(&eng2, "DocA.emb", "b1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap_err().code,
        ErrorCode::EndpointMismatch
    );

    // 7. `restore_chunks_for_entity` increments `meta.pending_count` when pending key did not exist (maintain.rs:389).
    let b1_key = eng2.get_row("b1").unwrap().unwrap().key;
    drain_pending_batch(&eng2, doc_b_idx, 16).unwrap();
    let vproj = VectorProjection;
    eng2.run_maintenance_write(|txn, sc, dbs| {
        let d = sc.index_by_id(doc_b_idx).unwrap();
        let db = txn.open_subdb(&d.tree_name(), DbFlags::DEFAULT)?;
        remove_all_chunks_for_entity(txn, dbs, db, d, b1_key, false)?;
        restore_chunks_for_entity(txn, dbs, db, d, b1_key)?;
        let m_after = load_meta_or_init(txn, db, d)?;
        assert_eq!(m_after.pending_count, 1, "restoring drained chunk must increment meta.pending_count to 1");
        // Calling restore again when pending key ALREADY exists must NOT double-increment pending_count!
        restore_chunks_for_entity(txn, dbs, db, d, b1_key)?;
        let m_after2 = load_meta_or_init(txn, db, d)?;
        assert_eq!(m_after2.pending_count, 1, "re-restoring pending chunk must not double-increment pending_count");
        Ok(())
    })
    .unwrap();
    let mismatches = eng2
        .with_read_pinned(|ro, sc| {
            let d = sc.index_by_id(doc_b_idx).unwrap();
            let db = ro.open_subdb_existing(&d.tree_name(), DbFlags::DEFAULT)?;
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(&vproj, ro, sc, &eng2.dbs(), d, db)
        })
        .unwrap();
    assert!(mismatches.is_empty(), "check_index after restore_chunks_for_entity must be clean: {mismatches:?}");
}

#[test]
fn hnsw_comprehensive_mutant_killers() {
    let budget = &mut ScanBudget::unbounded();
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_wire::{CanonicalValue, WireOp};
    use std::collections::BTreeMap;

    // --- A. codec.rs boundaries (163, 186, 213, 326, 328, 377, 386, 408, 427) ---
    assert!(
        BorrowedHnswNode::decode(&[0u8; NODE_HEADER_LEN - 1], 4).unwrap_err().message.contains("truncated hnsw node")
    );
    assert!(!BorrowedHnswNode::decode(&[0u8; NODE_HEADER_LEN], 4).unwrap_err().message.contains("truncated hnsw node"));
    assert!(
        BorrowedHnswNode::decode_vec_ref(&[0u8; NODE_HEADER_LEN - 1], 4)
            .unwrap_err()
            .message
            .contains("truncated hnsw node")
    );
    assert!(
        !BorrowedHnswNode::decode_vec_ref(&[0u8; NODE_HEADER_LEN], 4)
            .unwrap_err()
            .message
            .contains("truncated hnsw node")
    );
    let base_node = PackedHnswNode {
        entity: EntityKey(1),
        chunk: 0,
        vec_gen: 1,
        level: 0,
        shared: false,
        parent: None,
        children: 0,
        vec: QuantVec::from_f32(&[1.0, 0.0, 0.0, 0.0], Quantization::Sq8),
        neighbors: vec![vec![]],
    };
    let mut trunc_nb_cnt = base_node.encode();
    trunc_nb_cnt.pop(); // 1 byte left for u16 neighbor count -> pos + 2 > raw.len()
    assert!(BorrowedHnswNode::decode(&trunc_nb_cnt, 4).unwrap_err().message.contains("neighbor count"));

    // SplitMix64 zero fixed-point kills `codec.rs:328` `+ -> -` (gives 0) and `+ -> *` (gives 16)!
    assert_eq!(deterministic_level(0, EntityKey(0), 0), 13);
    // How often a node of a larger sample rises, and how high.
    let sum512: u32 = (0u64..512).map(|k| deterministic_level(0xDEAD_BEEF, EntityKey(k), 0) as u32).sum();
    assert_eq!(sum512, 29);

    // `decode_primary_emb_ref` exact length checks (codec.rs:377, 386) + `validate_vector` (408).
    assert!(decode_primary_emb_ref(&[0u8; 11], 0).is_err());
    assert!(decode_primary_emb_ref(&[0u8; 12], 0).is_ok());
    assert!(decode_primary_emb_ref(&[0u8; 12], 1).is_err());
    assert!(decode_primary_emb_ref(&[0u8; 16], 2).is_err());
    assert!(validate_vector(&[f32::NAN, 0.0, 0.0, 0.0], 4).is_err());
    assert!(validate_vector(&[1.0, 0.0], 4).is_err());

    // --- B. query.rs: DistNode::eq, MinDistNode::partial_cmp, greedy_search_layer, search_layer_beam ---
    let da = DistNode { dist: 0.25, id: 1 };
    let db_same = DistNode { dist: 0.25, id: 1 };
    let dc_diff_d = DistNode { dist: 0.5, id: 1 };
    let dd_diff_id = DistNode { dist: 0.25, id: 2 };
    assert_eq!(da, db_same);
    assert_ne!(da, dc_diff_d);
    assert_ne!(da, dd_diff_id);
    assert_eq!(MinDistNode(da).partial_cmp(&MinDistNode(dc_diff_d)), Some(std::cmp::Ordering::Greater));

    let kv = SimKvStore::new(SimKvConfig::default());
    let mut w = kv.begin_write().unwrap();
    let db = w.open_subdb("q_tests", DbFlags::DEFAULT).unwrap();
    let mk_node = |_id: u32, ek: u64, v: [f32; 4], nb0: Vec<u32>, nb1: Option<Vec<u32>>| {
        let level = if nb1.is_some() { 1 } else { 0 };
        let neighbors = match nb1 {
            Some(l1) => vec![nb0, l1],
            None => vec![nb0],
        };
        PackedHnswNode {
            entity: EntityKey(ek),
            chunk: 0,
            vec_gen: 1,
            level,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::from_f32(&v, Quantization::Sq8),
            neighbors,
        }
        .encode()
    };
    // Graph for `greedy_search_layer` (layer 1):
    // 0 ([0,1,0,0], d=1.0) -> [1 ([0,1,0,0], d=1.0), 2 ([0.6,0.8,0,0], d=0.4)]
    // 1 -> [3 ([1,0,0,0], d=0.0)]  (must NOT be visited because 1 is equal dist, not strictly `<`!)
    // 2 -> []
    w.put(db, &node_key(0), &mk_node(0, 10, [0.0, 1.0, 0.0, 0.0], vec![1, 2], Some(vec![1, 2]))).unwrap();
    w.put(db, &node_key(1), &mk_node(1, 11, [0.0, 1.0, 0.0, 0.0], vec![3], Some(vec![3]))).unwrap();
    w.put(db, &node_key(2), &mk_node(2, 12, [0.6, 0.8, 0.0, 0.0], vec![], Some(vec![]))).unwrap();
    w.put(db, &node_key(3), &mk_node(3, 13, [1.0, 0.0, 0.0, 0.0], vec![], Some(vec![]))).unwrap();

    // Graph for `search_layer_beam` early-stop & eviction (layer 0):
    // 10 (d=1.0) -> [11 (d=0.6), 12 (d=0.2)]
    // 11 (d=0.6) -> [13 (d=0.0)]
    // 12 (d=0.2) -> []
    // With ef=1: 10 pushes 11(0.6), then 12(0.2) evicts 11 -> results=[12(0.2)].
    // Pop 12(0.2), then pop 11(0.6): 0.6 > 0.2 && len(1) >= 1 -> BREAK! Must return [12], NOT [13]!
    // With ef=2: 11 IS expanded, finding 13(0.0) -> returns [13, 12] (len == 2, kills `>` vs `>=` eviction)!
    w.put(db, &node_key(10), &mk_node(10, 20, [0.0, 1.0, 0.0, 0.0], vec![11, 12], None)).unwrap();
    w.put(db, &node_key(11), &mk_node(11, 21, [0.4, 0.9165, 0.0, 0.0], vec![13], None)).unwrap();
    w.put(db, &node_key(12), &mk_node(12, 22, [0.8, 0.6, 0.0, 0.0], vec![], None)).unwrap();
    w.put(db, &node_key(13), &mk_node(13, 23, [1.0, 0.0, 0.0, 0.0], vec![], None)).unwrap();
    // Live mappings for filtered beam on 10..=13 (10 is TOMBSTONED by omitting live_map!)
    for (nid, ek) in [(11u32, 21u64), (12, 22), (13, 23)] {
        w.put(db, &live_map_key(EntityKey(ek), 0), &LiveMapping::new(1, Some(nid)).encode()).unwrap();
    }
    w.commit().unwrap();

    let ro = kv.begin_read().unwrap();
    let q = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0]);
    let (g_id, g_dist) = greedy_search_layer(&ro, db, &q, 0, 1.0, 1).unwrap();
    assert_eq!(g_id, 2, "greedy_search_layer must take strictly closer node 2, not equal-dist node 1");
    assert!(g_dist < 0.5 && g_dist > 0.3);

    let b1 = search_layer_beam(&ro, db, &q, 10, 1, 0, budget).unwrap();
    assert_eq!(b1.iter().map(|r| r.id).collect::<Vec<_>>(), vec![12], "ef=1 must early-stop before expanding 11");
    let b2 = search_layer_beam(&ro, db, &q, 10, 2, 0, budget).unwrap();
    assert_eq!(b2.iter().map(|r| r.id).collect::<Vec<_>>(), vec![13, 12], "ef=2 must keep exact 2 closest");

    // Filtered beam: entry 10 is tombstoned (kills query.rs:289 `&& -> ||`), ef=1 early-stops before 11 (kills 308)!
    let fb1 =
        search_layer_beam_filtered_with_caps(&ro, db, &q, 10, 1, 64, 0, 0, None, false, false, budget).unwrap().hits;
    assert_eq!(fb1.len(), 1);
    assert_eq!(fb1[0].0, EntityKey(22), "tombstoned entry 10 excluded and ef=1 early-stops at 12");

    // `select_neighbors_heuristic` (maintain.rs:417, 422):
    // Query=[1,0,0,0]; cand 13 (d=0.0, [1,0,0,0]), cand 12 (d=0.2, [0.8,0.6,0,0], dist(12,13)=0.2 == cand.dist -> NOT <!),
    // cand 11 (d=0.6, [0.4,0.9165,0,0], dist(11,12)<0.6 -> pruned!), cand 0 (d=1.0, [0,1,0,0]).
    // Build dedicated 3-candidate heuristic check: A=[1,0,0,0] (d=0.1), B=[0.99,0.14,0,0] (d=0.3, dist(B,A)~0.01 < 0.3 -> pruned),
    // C=[0,1,0,0] (d=0.5, dist(C,A)=1.0 > 0.5 -> selected!).
    let mut w_h = kv.begin_write().unwrap();
    let db_h = w_h.open_subdb("heur", DbFlags::DEFAULT).unwrap();
    w_h.put(db_h, &node_key(1), &mk_node(1, 1, [1.0, 0.0, 0.0, 0.0], vec![], None)).unwrap();
    w_h.put(db_h, &node_key(2), &mk_node(2, 2, [0.99, 0.141, 0.0, 0.0], vec![], None)).unwrap();
    w_h.put(db_h, &node_key(3), &mk_node(3, 3, [0.0, 1.0, 0.0, 0.0], vec![], None)).unwrap();
    w_h.commit().unwrap();
    let ro_h = kv.begin_read().unwrap();
    let sel = select_neighbors_heuristic(
        &ro_h,
        db_h,
        4,
        &[DistNode { dist: 0.1, id: 1 }, DistNode { dist: 0.3, id: 2 }, DistNode { dist: 0.5, id: 3 }],
        2,
        &[],
    )
    .unwrap();
    assert_eq!(sel, vec![1, 3], "diversity heuristic must prune clustered node 2 in favor of orthogonal node 3");
    // Exact equality: dist(2, 1) == cand.dist -> `<` is false so node 2 IS selected (kills `< -> <=` at 417)!
    let d12 = {
        let r1 = load_node_raw(&ro_h, db_h, 1).unwrap();
        let r2 = load_node_raw(&ro_h, db_h, 2).unwrap();
        crate::quant::cosine_distance_quant_ref(
            BorrowedHnswNode::decode_vec_ref(&r1, 4).unwrap(),
            BorrowedHnswNode::decode_vec_ref(&r2, 4).unwrap(),
        )
    };
    let sel_eq = select_neighbors_heuristic(
        &ro_h,
        db_h,
        4,
        &[DistNode { dist: 0.0, id: 1 }, DistNode { dist: d12, id: 2 }, DistNode { dist: 0.5, id: 3 }],
        2,
        &[],
    )
    .unwrap();
    assert_eq!(sel_eq, vec![1, 2], "exact dist(c,s) == cand.dist must NOT prune (strict <)");
    drop(ro);
    drop(ro_h);

    // --- C. Full engine tests: backpressure, set_by_ext_id errors, delete_entity_embeddings,
    //        drain limit, flush, compact, vector_health, rebuild_index, check_index, search_like, exact_scan ---
    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), elmdb_sim::SimClock::new(3_000)).unwrap();
    let raw = RawSchema {
        types: BTreeMap::from([
            (
                "Doc".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "title".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    indexes: BTreeMap::from([
                        (
                            "emb".into(),
                            RawIndex {
                                kind: RawIndexKind::Vector {
                                    fields: vec!["title".into()],
                                    dims: 4,
                                    quantization: "sq8".into(),
                                },
                            },
                        ),
                        (
                            "by_title".into(),
                            RawIndex {
                                kind: RawIndexKind::Value {
                                    fields: vec!["title".into()],
                                    unique: false,
                                    include: vec![],
                                    preview_field: None,
                                    store_ext_id: false,
                                },
                            },
                        ),
                    ]),
                    ..Default::default()
                },
            ),
            (
                "Other".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "name".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    indexes: BTreeMap::from([(
                        "other_vec".into(),
                        RawIndex {
                            kind: RawIndexKind::Vector {
                                fields: vec!["name".into()],
                                dims: 4,
                                quantization: "sq8".into(),
                            },
                        },
                    )]),
                    ..Default::default()
                },
            ),
        ]),
        relations: BTreeMap::new(),
    };
    eng.set_schema(&raw).unwrap();
    let vproj = VectorProjection;
    let doc_idx = eng.schema().indexes.iter().find(|i| i.name == "emb").unwrap().clone();
    let val_idx = eng.schema().indexes.iter().find(|i| i.name == "by_title").unwrap().clone();
    let other_idx = eng.schema().indexes.iter().find(|i| i.name == "other_vec").unwrap().clone();
    assert!(<VectorProjection as ExternalProjection<SimKvStore>>::handles(&vproj, &doc_idx.kind));
    assert!(!<VectorProjection as ExternalProjection<SimKvStore>>::handles(&vproj, &val_idx.kind));

    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("title".into(), CanonicalValue::String("one".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d2".into()),
            fields: vec![("title".into(), CanonicalValue::String("two".into()))],
        },
        WireOp::Create {
            type_name: "Other".into(),
            external_id: Some("o1".into()),
            fields: vec![("name".into(), CanonicalValue::String("o".into()))],
        },
    ])
    .unwrap();
    let ek1 = eng.get_row("d1").unwrap().unwrap().key;
    let ek2 = eng.get_row("d2").unwrap().unwrap().key;
    let eko = eng.get_row("o1").unwrap().unwrap().key;

    // `set_entity_embeddings_by_ext_id` error paths (`maintain.rs:170`, `216`):
    assert_eq!(
        set_entity_embeddings_by_ext_id(&eng, "no_such_index", "d1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap_err().code,
        ErrorCode::UnknownIndex
    );
    assert_eq!(
        set_entity_embeddings_by_ext_id(&eng, "other_vec", "d1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap_err().code,
        ErrorCode::EndpointMismatch
    );
    let (_, h1, _) = set_entity_embeddings_by_ext_id(&eng, "emb", "d1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    assert_eq!(h1.pending_count, 1);
    // Re-updating already-pending d1 must NOT increment pending_count (kills `216 delete !`).
    let (_, h1b, _) = set_entity_embeddings_by_ext_id(&eng, "emb", "d1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    assert_eq!(h1b.pending_count, 1);
    set_entity_embeddings(&eng, doc_idx.id, ek2, &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
    set_entity_embeddings(&eng, other_idx.id, eko, &[vec![0.0, 0.0, 1.0, 0.0]]).unwrap();

    // `drain_pending_batch` limit == 1 processes exactly 1 (kills `641 >= -> <`), then `flush` drains remaining 1 (kills `686 += -> *=`).
    assert_eq!(drain_pending_batch(&eng, doc_idx.id, 1).unwrap().processed, 1);
    assert_eq!(flush(&eng, doc_idx.id).unwrap(), 1);

    // `vector_health_in_txn` (776): empty -> 0.0, live=2/dead=0 -> 0.0, then overwrite d1 -> live=1/dead=1 -> 0.5!
    let vh_empty = eng
        .with_read_pinned(|ro, sc| {
            let d = sc.index_by_id(other_idx.id).unwrap();
            let db = ro.open_subdb_existing(&d.tree_name(), DbFlags::DEFAULT)?.unwrap();
            vector_health_in_txn(ro, db, d)
        })
        .unwrap();
    assert_eq!(vh_empty.tombstone_ratio, 0.0);
    set_entity_embeddings(&eng, doc_idx.id, ek1, &[vec![0.9, 0.1, 0.0, 0.0]]).unwrap();
    let vh_half = eng
        .with_read_pinned(|ro, sc| {
            let d = sc.index_by_id(doc_idx.id).unwrap();
            let db = ro.open_subdb_existing(&d.tree_name(), DbFlags::DEFAULT)?.unwrap();
            vector_health_in_txn(ro, db, d)
        })
        .unwrap();
    assert!((vh_half.tombstone_ratio - 0.5).abs() < 1e-6, "got {}", vh_half.tombstone_ratio);

    // `compact_now_with_receipt` (723, 726, 743): compacts live nodes & drops tombstones!
    let (stats, _) = compact_now_with_receipt(&eng, doc_idx.id).unwrap();
    assert_eq!(stats.live_nodes, 2);
    assert_eq!(stats.dead_nodes, 0);

    // `search_like` and the tight-filter exact scan:
    let like_hits = eng
        .with_read_pinned(|ro, sc| {
            let d = sc.index_by_id(doc_idx.id).unwrap();
            let db = ro.open_subdb_existing(&d.tree_name(), DbFlags::DEFAULT)?.unwrap();
            search_like(ro, &eng.dbs(), d, db, ek1, 4, None)
        })
        .unwrap();
    assert_eq!(like_hits.len(), 1);
    assert_eq!(like_hits[0].key, ek2);
    let exact_hits = eng
        .with_read_pinned(|ro, sc| {
            let d = sc.index_by_id(doc_idx.id).unwrap();
            let db = ro.open_subdb_existing(&d.tree_name(), DbFlags::DEFAULT)?.unwrap();
            let mut allow = FxHashSet::default();
            allow.insert(ek1);
            allow.insert(ek2);
            search_near(
                ro,
                &eng.dbs(),
                d,
                db,
                &[1.0, 0.0, 0.0, 0.0],
                SearchNearOpts { top_k: 2, candidates: Some(&allow), best_chunk_per_entity: true },
            )
        })
        .unwrap();
    assert_eq!(exact_hits.len(), 2);
    assert_eq!(exact_hits[0].key, ek1);

    // `delete_entity_embeddings` (246, 250, 331): rejects Value index, deletes ek1 without touching ek2 or other_idx!
    assert_eq!(delete_entity_embeddings(&eng, val_idx.id, ek1).unwrap_err().code, ErrorCode::InvalidArgument);
    delete_entity_embeddings(&eng, doc_idx.id, ek1).unwrap();
    eng.with_read_pinned(|ro, _| {
        assert!(ro.get(eng.dbs().embeddings, &primary_emb_key(doc_idx.id, ek1, 0))?.is_none());
        assert!(ro.get(eng.dbs().embeddings, &primary_emb_key(doc_idx.id, ek2, 0))?.is_some());
        assert!(ro.get(eng.dbs().embeddings, &primary_emb_key(other_idx.id, eko, 0))?.is_some());
        Ok(())
    })
    .unwrap();

    // `rebuild_index` (190, 207, 215, 216): keeps live Doc (ek2), skips trashed Doc (ek1), deletes wrong-type orphan (eko under doc_idx), preserves other_idx!
    set_entity_embeddings(&eng, doc_idx.id, ek1, &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    eng.execute_batch(&[WireOp::Trash { target: elmdb_wire::EntityTarget::ExternalId("d1".into()) }]).unwrap();
    eng.run_maintenance_write(|txn, sc, dbs| {
        // Plant an orphan primary embedding under `doc_idx` for wrong-type entity `eko`.
        txn.put(dbs.embeddings, &primary_emb_key(doc_idx.id, eko, 0), &encode_primary_emb(99, &[1.0, 0.0, 0.0, 0.0]))?;
        let d = sc.index_by_id(doc_idx.id).unwrap();
        let db = txn.open_subdb(&d.tree_name(), DbFlags::DEFAULT)?;
        <VectorProjection as ExternalProjection<SimKvStore>>::rebuild_index(&vproj, txn, sc, dbs, d, db)?;
        let m = load_meta_or_init(txn, db, d)?;
        assert_eq!(m.graph.live_nodes, 1, "only live Doc ek2 rebuilt; trashed d1 skipped, wrong-type o1 deleted");
        assert!(txn.get(dbs.embeddings, &primary_emb_key(doc_idx.id, eko, 0))?.is_none());
        assert!(txn.get(dbs.embeddings, &primary_emb_key(other_idx.id, eko, 0))?.is_some());
        Ok(())
    })
    .unwrap();

    // Backpressure threshold exact boundaries (`<`, `==`, `>`) across `BackpressureHint::from_pending`,
    // `set_entity_embeddings_in_txn`, and `set_entity_embeddings_by_ext_id`:
    assert!(!BackpressureHint::from_pending(PENDING_BACKPRESSURE_THRESHOLD - 1).backpressure);
    assert!(!BackpressureHint::from_pending(PENDING_BACKPRESSURE_THRESHOLD).backpressure);
    assert!(BackpressureHint::from_pending(PENDING_BACKPRESSURE_THRESHOLD + 1).backpressure);

    eng.run_maintenance_write(|txn, sc, dbs| {
        let d = sc.index_by_id(doc_idx.id).unwrap();
        let db = txn.open_subdb(&d.tree_name(), DbFlags::DEFAULT)?;
        let mut m = load_meta_or_init(txn, db, d)?;
        m.pending_count = PENDING_BACKPRESSURE_THRESHOLD - 2;
        txn.put(db, &[TAG_META], &m.encode())?;
        let h_lt = set_entity_embeddings_in_txn(txn, dbs, d, db, ek2, &[vec![0.0, 1.0, 0.0, 0.0]])?;
        assert_eq!(h_lt.pending_count, PENDING_BACKPRESSURE_THRESHOLD - 1);
        assert!(!h_lt.backpressure, "pending_count < THRESHOLD must NOT set backpressure");

        // Re-embedding `ek2` with 2 chunks increments `pending_count` by 1 (`THRESHOLD - 1 -> THRESHOLD`).
        let h_eq =
            set_entity_embeddings_in_txn(txn, dbs, d, db, ek2, &[vec![0.0, 1.0, 0.0, 0.0], vec![1.0, 0.0, 0.0, 0.0]])?;
        assert_eq!(h_eq.pending_count, PENDING_BACKPRESSURE_THRESHOLD);
        assert!(!h_eq.backpressure, "pending_count == THRESHOLD must NOT set backpressure");

        // Re-embedding `ek2` with 3 chunks increments `pending_count` to `THRESHOLD + 1`.
        let h_gt = set_entity_embeddings_in_txn(
            txn,
            dbs,
            d,
            db,
            ek2,
            &[vec![0.0, 1.0, 0.0, 0.0], vec![1.0, 0.0, 0.0, 0.0], vec![0.0, 0.0, 1.0, 0.0]],
        )?;
        assert_eq!(h_gt.pending_count, PENDING_BACKPRESSURE_THRESHOLD + 1);
        assert!(h_gt.backpressure, "pending_count > THRESHOLD must set backpressure");
        Ok(())
    })
    .unwrap();
    eng.execute_batch(&[WireOp::Restore { target: elmdb_wire::EntityTarget::ExternalId("d1".into()) }]).unwrap();
    let (_, h_over, _) = set_entity_embeddings_by_ext_id(&eng, "emb", "d1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    assert!(h_over.pending_count > PENDING_BACKPRESSURE_THRESHOLD);
    assert!(h_over.backpressure, "pending_count > THRESHOLD must set backpressure");

    // `load_meta_or_init` quantization mismatch (codec.rs:427 `|| -> &&`):
    eng.run_maintenance_write(|txn, sc, _dbs| {
        let d = sc.index_by_id(doc_idx.id).unwrap();
        let db = txn.open_subdb(&d.tree_name(), DbFlags::DEFAULT)?;
        let bad_q = HnswMeta::new(4, Quantization::Sq4, 1);
        txn.put(db, &[TAG_META], &bad_q.encode())?;
        assert!(load_meta_or_init(txn, db, d).is_err(), "quantization mismatch must error");
        Ok(())
    })
    .unwrap();
}

#[test]
fn set_entity_embeddings_batch_by_ext_id_commits_atomically_and_rolls_back_on_error() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_wire::{CanonicalValue, WireOp};

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, elmdb_sim::SimClock::new(1_000)).unwrap();
    eng.set_schema(&RawSchema {
        types: BTreeMap::from([(
            "Doc".into(),
            RawType {
                fields: BTreeMap::from([(
                    "title".into(),
                    RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                )]),
                indexes: BTreeMap::from([(
                    "emb".into(),
                    RawIndex {
                        kind: RawIndexKind::Vector {
                            fields: vec!["title".into()],
                            dims: 4,
                            quantization: "sq8".into(),
                        },
                    },
                )]),
                ..Default::default()
            },
        )]),
        relations: BTreeMap::new(),
    })
    .unwrap();
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("title".into(), CanonicalValue::String("a".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d2".into()),
            fields: vec![("title".into(), CanonicalValue::String("b".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d_trashed".into()),
            fields: vec![("title".into(), CanonicalValue::String("c".into()))],
        },
        WireOp::Trash { target: elmdb_wire::EntityTarget::ExternalId("d_trashed".into()) },
    ])
    .unwrap();

    let v1 = [vec![1.0f32, 0.0, 0.0, 0.0]];
    let v2 = [vec![0.0f32, 1.0, 0.0, 0.0]];
    // Mid-batch failure (missing entity / trashed entity / unknown own-type dotted index) rolls back earlier items in the same batch!
    assert_eq!(
        set_entity_embeddings_batch_by_ext_id(&eng, &[("Doc.nope", "d1", &v1)]).unwrap_err().code,
        ErrorCode::UnknownIndex
    );
    assert_eq!(
        set_entity_embeddings_batch_by_ext_id(&eng, &[("emb", "d1", &v1), ("emb", "missing", &v2)]).unwrap_err().code,
        ErrorCode::EntityNotFound
    );
    assert_eq!(
        set_entity_embeddings_batch_by_ext_id(&eng, &[("emb", "d1", &v1), ("emb", "d_trashed", &v2)]).unwrap_err().code,
        ErrorCode::EntityTrashed
    );
    let schema = eng.schema();
    let idx = schema.indexes[0].id;
    let ek1 = eng.get_row("d1").unwrap().unwrap().key;
    assert!(
        eng.with_read_pinned(|ro, _sc| read_entity_embeddings(ro, &eng.dbs(), idx, ek1, 4)).unwrap().is_empty(),
        "failed batch must not leave partial d1 embedding committed"
    );

    // Valid batch commits all entities in one maintenance transaction and persists accumulated HnswMeta.
    let (touched, mr) =
        set_entity_embeddings_batch_by_ext_id(&eng, &[("emb", "d1", &v1), ("Doc.emb", "d2", &v2)]).unwrap();
    assert_eq!(touched, vec![idx]);
    assert!(mr.maint.1 > mr.maint.0);
    assert_eq!(flush(&eng, idx).unwrap(), 2);
    let vproj = VectorProjection;
    let mismatches = eng
        .with_read_pinned(|ro, sc| {
            let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                sc,
                &eng.dbs(),
                &sc.indexes[0],
                db,
            )
        })
        .unwrap();
    assert!(mismatches.is_empty(), "check_index must be clean after batch embeddings: {mismatches:?}");
}

#[test]
fn m1_vector_check_index_reports_corrupt_key_len_without_early_break_and_flags_orphan_rows() {
    use elmdb_engine::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_wire::{CanonicalValue, WireOp};

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, elmdb_sim::SimClock::new(1_000)).unwrap();
    eng.set_schema(&RawSchema {
        types: BTreeMap::from([
            (
                "Doc".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "title".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    indexes: BTreeMap::from([(
                        "emb".into(),
                        RawIndex {
                            kind: RawIndexKind::Vector {
                                fields: vec!["title".into()],
                                dims: 4,
                                quantization: "f32".into(),
                            },
                        },
                    )]),
                    ..Default::default()
                },
            ),
            (
                "Other".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "v".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            ),
        ]),
        relations: BTreeMap::new(),
    })
    .unwrap();
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("title".into(), CanonicalValue::String("one".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d_trashed".into()),
            fields: vec![("title".into(), CanonicalValue::String("trashed-doc".into()))],
        },
        WireOp::Create {
            type_name: "Other".into(),
            external_id: Some("o1".into()),
            fields: vec![("v".into(), CanonicalValue::String("wrong-type".into()))],
        },
    ])
    .unwrap();
    // Trash `d_trashed` and restore its retained primary embeddings via
    // `restore_loaded_embeddings_batch_by_ext_id` (exercising empty + 2-chunk live + 2-chunk trashed
    // + shrinking trashed chunk overwrite + `touched` + `pending_nodes` in `--lib`):
    assert_eq!(restore_loaded_embeddings_batch_by_ext_id(&eng, &[]).unwrap().0, Vec::<IndexId>::new());
    eng.execute_batch(&[WireOp::Trash { target: elmdb_wire::EntityTarget::ExternalId("d_trashed".into()) }]).unwrap();
    let idx_id = eng.schema().indexes[0].id;
    let d1_ek = eng.get_row("d1").unwrap().unwrap().key;
    let trashed_ek = eng.get_row("d_trashed").unwrap().unwrap().key;

    let (touched, _) = restore_loaded_embeddings_batch_by_ext_id(
        &eng,
        &[
            ("emb", "d1", &[vec![0.0, 1.0, 0.0, 0.0], vec![0.0, 0.0, 1.0, 0.0]]),
            ("emb", "d_trashed", &[vec![1.0, 0.0, 0.0, 0.0], vec![0.0, 0.0, 0.0, 1.0]]),
        ],
    )
    .unwrap();
    assert_eq!(touched, vec![idx_id]);
    assert_eq!(stats(&eng, idx_id).unwrap().pending_count, 2, "only live d1's 2 chunks may enter TAG_PENDING");
    let embs_2 = eng.with_read_pinned(|ro, _| read_entity_embeddings(ro, &eng.dbs(), idx_id, trashed_ek, 4)).unwrap();
    assert_eq!(embs_2, vec![vec![1.0, 0.0, 0.0, 0.0], vec![0.0, 0.0, 0.0, 1.0]]);

    // Overwriting trashed `d_trashed` with 1 chunk must purge trailing chunk 1!
    let (touched2, _) =
        restore_loaded_embeddings_batch_by_ext_id(&eng, &[("emb", "d_trashed", &[vec![1.0, 0.0, 0.0, 0.0]])]).unwrap();
    assert_eq!(touched2, vec![idx_id]);
    let (d1_embs, trashed_embs) = eng
        .with_read_pinned(|ro, _| {
            Ok((
                read_entity_embeddings(ro, &eng.dbs(), idx_id, d1_ek, 4)?,
                read_entity_embeddings(ro, &eng.dbs(), idx_id, trashed_ek, 4)?,
            ))
        })
        .unwrap();
    assert_eq!(d1_embs, vec![vec![0.0, 1.0, 0.0, 0.0], vec![0.0, 0.0, 1.0, 0.0]]);
    assert_eq!(trashed_embs, vec![vec![1.0, 0.0, 0.0, 0.0]]);

    // Also verify `HnswMeta::next_vec_gen` overflow (`u64::MAX`) returns `StorageFull` on trashed restore:
    eng.run_maintenance_write(|txn, sc, _| {
        let db = txn.open_subdb(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
        let mut meta = load_meta_or_init(txn, db, &sc.indexes[0])?;
        let saved = meta.next_vec_gen;
        meta.next_vec_gen = u64::MAX;
        txn.put(db, &[TAG_META], &meta.encode())?;
        Ok(saved)
    })
    .unwrap();
    assert_eq!(
        restore_loaded_embeddings_batch_by_ext_id(&eng, &[("emb", "d_trashed", &[vec![1.0, 0.0, 0.0, 0.0]])])
            .unwrap_err()
            .code,
        ErrorCode::StorageFull
    );
    eng.run_maintenance_write(|txn, sc, _| {
        let db = txn.open_subdb(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
        let mut meta = load_meta_or_init(txn, db, &sc.indexes[0])?;
        meta.next_vec_gen = 10;
        txn.put(db, &[TAG_META], &meta.encode())?;
        Ok(())
    })
    .unwrap();

    let vproj = VectorProjection;
    let clean_with_trashed = eng
        .with_read_pinned(|ro, sc| {
            let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                sc,
                &eng.dbs(),
                &sc.indexes[0],
                db,
            )
        })
        .unwrap();
    assert!(
        clean_with_trashed.is_empty(),
        "trashed entity with retained primary embedding must not produce false orphan mismatches: {clean_with_trashed:?}"
    );

    let other_ek = eng.get_row("o1").unwrap().unwrap().key;
    let prefix = idx_id.0.to_be_bytes();

    // Inject into `dbs.embeddings` under `idx_id`:
    // 1. A short 8-byte corrupt key (`[prefix, 0, 0, 0, 0]`) sorting strictly BEFORE all 16-byte keys!
    // 2. An orphan 16-byte key pointing to wrong-type entity `other_ek`.
    // 3. An orphan 16-byte key pointing to non-existent `EntityKey(99_999)`.
    let valid_payload = encode_primary_emb(1, &[1.0, 0.0, 0.0, 0.0]);
    eng.run_maintenance_write(|txn, _sc, dbs| {
        let mut short_key = Vec::from(prefix);
        short_key.extend_from_slice(&[0, 0, 0, 0]);
        txn.put(dbs.embeddings, &short_key, &valid_payload)?;
        txn.put(dbs.embeddings, &primary_emb_key(idx_id, other_ek, 0), &valid_payload)?;
        txn.put(dbs.embeddings, &primary_emb_key(idx_id, EntityKey(99_999), 0), &valid_payload)?;
        Ok(())
    })
    .unwrap();

    let mismatches = eng
        .with_read_pinned(|ro, sc| {
            let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                sc,
                &eng.dbs(),
                &sc.indexes[0],
                db,
            )
        })
        .unwrap();
    assert!(
        mismatches.iter().any(|m| m.detail.contains("corrupt primary embedding key len")),
        "must report corrupt key len: {mismatches:?}"
    );
    assert!(
        mismatches.iter().any(|m| m.detail.contains("missing entity")),
        "must continue past short key and report missing-entity orphan: {mismatches:?}"
    );
    assert!(
        mismatches.iter().any(|m| m.detail.contains("entity type")),
        "must report wrong-type entity orphan: {mismatches:?}"
    );

    // Also verify `db == None` branch reports corrupt key length and orphan embeddings without breaking early.
    let mismatches_no_db = eng
        .with_read_pinned(|ro, sc| {
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                sc,
                &eng.dbs(),
                &sc.indexes[0],
                None,
            )
        })
        .unwrap();
    assert_eq!(
        mismatches_no_db.iter().filter(|m| m.detail.contains("vector sub-DB missing")).count(),
        1,
        "db == None must emit 'vector sub-DB missing' exactly once even with 2 live chunks: {mismatches_no_db:?}"
    );
    assert!(mismatches_no_db.iter().any(|m| m.detail.contains("corrupt primary embedding key len")));
    assert!(mismatches_no_db.iter().any(|m| m.detail.contains("missing entity")));
    assert!(mismatches_no_db.iter().any(|m| m.detail.contains("wrong entity type")));

    // Verify `rebuild_index` cleans up short corrupt keys and orphan embeddings without breaking early!
    eng.run_maintenance_write(|txn, sc, dbs| {
        let db = txn.open_subdb(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
        <VectorProjection as ExternalProjection<SimKvStore>>::rebuild_index(&vproj, txn, sc, dbs, &sc.indexes[0], db)
    })
    .unwrap();
    let clean_after_rebuild = eng
        .with_read_pinned(|ro, sc| {
            let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                sc,
                &eng.dbs(),
                &sc.indexes[0],
                db,
            )
        })
        .unwrap();
    assert!(
        clean_after_rebuild.is_empty(),
        "rebuild_index must purge short corrupt & orphan keys: {clean_after_rebuild:?}"
    );
    assert_eq!(stats(&eng, idx_id).unwrap().live_nodes, 2, "rebuild_index must index d1's 2 chunks past short key");

    // Inject 18 corrupt short keys so both `Some(db)` and `None` branches hit `MAX_MISMATCHES` (`16`)
    // and stop at exactly 16 mismatches (killing `mismatches.len() == MAX_MISMATCHES` `== -> !=`!).
    eng.run_maintenance_write(|txn, _sc, dbs| {
        for b in 1u8..=18 {
            let mut sk = Vec::from(prefix);
            sk.extend_from_slice(&[0, 0, 0, 0, b]);
            txn.put(dbs.embeddings, &sk, &valid_payload)?;
        }
        Ok(())
    })
    .unwrap();
    let capped_some = eng
        .with_read_pinned(|ro, sc| {
            let db = ro.open_subdb_existing(&sc.indexes[0].tree_name(), DbFlags::DEFAULT)?;
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                sc,
                &eng.dbs(),
                &sc.indexes[0],
                db,
            )
        })
        .unwrap();
    assert_eq!(capped_some.len(), 16);
    let capped_none = eng
        .with_read_pinned(|ro, sc| {
            <VectorProjection as ExternalProjection<SimKvStore>>::check_index(
                &vproj,
                ro,
                sc,
                &eng.dbs(),
                &sc.indexes[0],
                None,
            )
        })
        .unwrap();
    assert_eq!(capped_none.len(), 16);
}

struct ScanSpy<'a, R: KvRead> {
    inner: &'a R,
    pending_scans: Cell<usize>,
    vec_db: SubDbHandle,
    max_batch: Cell<usize>,
    /// Vectors read from `embeddings`
    exact: Cell<usize>,
    cancel_after_batch: Option<&'a AtomicBool>,
}

impl<'a, R: KvRead> ScanSpy<'a, R> {
    fn new(inner: &'a R, vec_db: SubDbHandle) -> Self {
        let [pending_scans, max_batch, exact] = [0; 3].map(Cell::new);
        Self { inner, vec_db, pending_scans, max_batch, exact, cancel_after_batch: None }
    }
}
impl<R: KvRead> KvRead for ScanSpy<'_, R> {
    type Cursor<'c>
        = R::Cursor<'c>
    where
        Self: 'c;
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
    fn get(
        &self,
        db: SubDbHandle,
        key: &[u8],
    ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, StorageError> {
        self.inner.get(db, key)
    }
    fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
        self.inner.cursor(db)
    }
    fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
        self.inner.entries(db)
    }
    fn get_many_with<K, E>(
        &self,
        db: SubDbHandle,
        keys: &[K],
        each: impl FnMut(usize, Option<&[u8]>) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E>
    where
        K: AsRef<[u8]>,
        E: From<StorageError>,
    {
        self.max_batch.set(self.max_batch.get().max(keys.len()));
        if db != self.vec_db {
            self.exact.set(self.exact.get() + keys.len());
        }
        self.inner.get_many_with(db, keys, each)?;
        if let Some(cancel) = self.cancel_after_batch {
            cancel.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }
    fn scan_with<B, E>(
        &self,
        db: SubDbHandle,
        start: std::ops::Bound<&[u8]>,
        end: std::ops::Bound<&[u8]>,
        reverse: bool,
        f: impl FnMut(&[u8], &[u8]) -> std::result::Result<std::ops::ControlFlow<B>, E>,
    ) -> std::result::Result<Option<B>, E>
    where
        E: From<StorageError>,
    {
        if db == self.vec_db
            && match start {
                std::ops::Bound::Included(s) | std::ops::Bound::Excluded(s) => s.first() == Some(&TAG_PENDING),
                std::ops::Bound::Unbounded => false,
            }
        {
            self.pending_scans.set(self.pending_scans.get() + 1);
        }
        self.inner.scan_with(db, start, end, reverse, f)
    }
}

#[test]
fn stage_d2_pending_exact_scan_crossover_and_dynamic_acorn_two_hop_dedup() {
    let budget = &mut ScanBudget::unbounded();
    // 1. `H11.5`: `live_nodes = 0, pending_count = 100_000` with `allowed.len() = 3_000` (`3% < 5%`
    //    of `live_nodes + pending_count`, > `EXACT_SCAN_THRESHOLD = 2048`): `search_near` MUST
    //    route through the tight-filter exact scan (0 `TAG_PENDING` scans) instead of scanning all pending entries!
    let store = SimKvStore::new(SimKvConfig::default());
    let mut w = store.begin_write().unwrap();
    let dbs = SystemDbs::open_or_create(&mut w).unwrap();
    let idx_id = elmdb_engine::IndexId(7);
    let def = IndexDef {
        id: idx_id,
        name: "emb".into(),
        type_id: elmdb_engine::TypeId(1),
        tree_gen: 0,
        kind: elmdb_engine::IndexKind::Vector { fields: Vec::new(), dims: 4, quantization: "sq8".into() },
    };
    let vec_db = w.open_subdb(&def.tree_name(), DbFlags::DEFAULT).unwrap();
    let mut meta = HnswMeta::new(4, Quantization::Sq8, 42);
    meta.graph.live_nodes = 0;
    meta.pending_count = 100_000;
    w.put(vec_db, &[TAG_META], &meta.encode()).unwrap();
    // Of the 3,000 candidates only `EntityKey(77)` has an embedding, and there is an unmatched pending entry.
    for candidate in 1..=3_000 {
        w.put(vec_db, &live_map_key(EntityKey(candidate), 0), &LiveMapping::new(1, None).encode()).unwrap();
    }
    w.put(vec_db, &pending_key(EntityKey(77), 0), &PendingUpsert(1).encode()).unwrap();
    w.put(vec_db, &pending_key(EntityKey(999_999), 0), &PendingUpsert(1).encode()).unwrap();
    let emb_payload = encode_primary_emb(1, &[1.0f32, 0.0, 0.0, 0.0]);
    w.put(dbs.embeddings, &primary_emb_key(idx_id, EntityKey(77), 0), &emb_payload).unwrap();
    w.commit().unwrap();

    let mut allowed_3k: FxHashSet<EntityKey> = (1u64..=3_000).map(EntityKey).collect();
    assert!(allowed_3k.len() > EXACT_SCAN_THRESHOLD);
    assert!(!should_exact_scan(allowed_3k.len(), 0), "without pending_count, live_nodes=0 missed exact scan");
    assert!(should_exact_scan(allowed_3k.len(), 100_000));
    allowed_3k.insert(EntityKey(77));

    let ro = store.begin_read().unwrap();
    let spy = ScanSpy::new(&ro, vec_db);
    let hits = search_near(
        &spy,
        &dbs,
        &def,
        vec_db,
        &[1.0, 0.0, 0.0, 0.0],
        SearchNearOpts { top_k: 5, candidates: Some(&allowed_3k), best_chunk_per_entity: true },
    )
    .unwrap();
    assert_eq!(spy.pending_scans.get(), 0, "search_near must skip TAG_PENDING scan");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, EntityKey(77));
    drop(ro);

    // Additional `search_near` exact-scan crossover & 256-entry `TAG_PENDING` batch boundaries (`U2`):
    // - `entry_point = None, live_nodes = 0, pending_count = 5_000, |allowed| = 3_001` (`60% >= 5%`,
    //   `should_exact_scan == false`, `entry_point.is_none() && 3_001 < 5_000 == true`) -> `pending_scans == 0`!
    // - `entry_point = None, live_nodes = 0, pending_count = 3_001, |allowed| = 3_001` (`3_001 < 3_001 == false`) -> `pending_scans == 1`!
    // - `entry_point = Some(0), live_nodes = 100_000, pending_count = 0, |allowed| = 3_001` (`3% < 5%`) -> `pending_scans == 0`!
    // - `entry_point = Some(0), live_nodes = 1, pending_count = 5_000, |allowed| = 3_001` (`60% >= 5%`, `entry_point.is_some()`) -> `pending_scans == 1`!
    // - `260` pending entries with `candidates = None` -> `pending_scans == 2` (256-entry batch + 4-entry tail via `Bound::Excluded`)!
    {
        let mut wm = store.begin_write().unwrap();
        wm.put(
            vec_db,
            &node_key(0),
            &PackedHnswNode {
                entity: EntityKey(77),
                chunk: 0,
                vec_gen: 1,
                level: 0,
                shared: false,
                parent: None,
                children: 0,
                vec: QuantVec::Sq8 { min: 0.0, scale: 1.0, data: vec![255, 0, 0, 0] },
                neighbors: vec![vec![]],
            }
            .encode(),
        )
        .unwrap();
        for p in 1000u64..1260 {
            wm.put(vec_db, &pending_key(EntityKey(p), 0), &PendingUpsert(1).encode()).unwrap();
        }
        wm.commit().unwrap();
    }
    let check_pending_scans = |ep: Option<u32>, live: u64, pend: u64, cands: Option<&FxHashSet<EntityKey>>| -> usize {
        let mut wm = store.begin_write().unwrap();
        let mut m = HnswMeta::new(4, Quantization::Sq8, 42);
        m.graph.entry_point = ep;
        m.graph.live_nodes = live;
        m.graph.live_vectors = live;
        m.pending_count = pend;
        wm.put(vec_db, &[TAG_META], &m.encode()).unwrap();
        wm.commit().unwrap();
        let r = store.begin_read().unwrap();
        let s = ScanSpy::new(&r, vec_db);
        let _ = search_near(
            &s,
            &dbs,
            &def,
            vec_db,
            &[1.0, 0.0, 0.0, 0.0],
            SearchNearOpts { top_k: 5, candidates: cands, best_chunk_per_entity: true },
        )
        .unwrap();
        s.pending_scans.get()
    };
    assert_eq!(check_pending_scans(None, 0, 5_000, Some(&allowed_3k)), 0);
    assert_eq!(check_pending_scans(None, 0, 3_000, Some(&allowed_3k)), 2);
    assert_eq!(check_pending_scans(Some(0), 100_000, 0, Some(&allowed_3k)), 0);
    assert_eq!(check_pending_scans(Some(0), 1, 5_000, Some(&allowed_3k)), 2);
    assert_eq!(
        check_pending_scans(Some(0), 1, 260, None),
        2,
        "260 pending entries must split into 256 + 4 batch scans"
    );
    let empty_set: FxHashSet<EntityKey> = FxHashSet::default();
    assert!(
        search_near(
            &store.begin_read().unwrap(),
            &dbs,
            &def,
            vec_db,
            &[1.0, 0.0, 0.0, 0.0],
            SearchNearOpts { top_k: 5, candidates: Some(&empty_set), best_chunk_per_entity: true },
        )
        .unwrap()
        .is_empty()
    );

    // 2. `M8`: Dynamic ACORN 2-hop activation when `enable_two_hop == false` (global selectivity >= 35%)
    //    yet local neighborhood has `< 35%` acceptance across >= 16 evaluated 1-hop neighbors, PLUS
    //    `two_hop_seen` hub dedup across multiple bridges under tight `max_two_hop_probes`!
    let mut w2 = store.begin_write().unwrap();
    let db2 = w2.open_subdb("acorn_dyn_dedup", DbFlags::DEFAULT).unwrap();
    let put_n =
        |w: &mut <SimKvStore as elmdb_storage::KvStore>::RwTxn, nid: u32, ek: u64, v: [f32; 4], nbrs: Vec<u32>| {
            let node = PackedHnswNode {
                entity: EntityKey(ek),
                chunk: 0,
                vec_gen: 1,
                level: 0,
                shared: false,
                parent: None,
                children: 0,
                vec: QuantVec::F32(v.to_vec()),
                neighbors: vec![nbrs],
            };
            w.put(db2, &node_key(nid), &node.encode()).unwrap();
            w.put(db2, &live_map_key(EntityKey(ek), 0), &LiveMapping::new(1, Some(nid)).encode()).unwrap();
        };
    // Entry `0` (dist 0.4, allowed, fills `ef = 1`) has 16 unmatched high-dist 1-hop neighbors `1..=16`.
    // Neighbors `1..=15` have no 2-hop children; neighbor `16` (evaluated 16th -> `0 / 16 < 35%`!) bridges
    // to target `99` (`EntityKey(99)`, dist `0.0`, allowed)! Even with `enable_two_hop = false`, dynamic
    // selectivity triggers on the 16th evaluated 1-hop neighbor and recovers `EntityKey(99)`!
    let entry_nbrs: Vec<u32> = (1u32..=16).collect();
    put_n(&mut w2, 0, 1000, [0.6, 0.8, 0.0, 0.0], entry_nbrs);
    for nid in 1u32..=15 {
        put_n(&mut w2, nid, 2000 + nid as u64, [0.0, 1.0, 0.0, 0.0], vec![]);
    }
    put_n(&mut w2, 16, 2016, [0.0, 1.0, 0.0, 0.0], vec![99]);
    put_n(&mut w2, 99, 99, [1.0, 0.0, 0.0, 0.0], vec![]);
    w2.commit().unwrap();

    let ro2 = store.begin_read().unwrap();
    let q = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0]);
    let allowed_dyn: FxHashSet<EntityKey> = [EntityKey(1000), EntityKey(99)].into_iter().collect();
    let dyn_res =
        search_layer_beam_filtered(&ro2, db2, &q, 0, 1, 4096, Some(&allowed_dyn), true, false, budget).unwrap().hits;
    assert_eq!(
        dyn_res[0].0,
        EntityKey(99),
        "dynamic <35% runtime selectivity after 16 1-hop evaluations must activate ACORN 2-hop: {dyn_res:?}"
    );
    drop(ro2);

    // `two_hop_seen` dedup: Bridge 1 has unmatched hubs `[10, 11]`; Bridge 2 ALSO shares `[10, 11]` before
    // allowed target `4`. Under `max_two_hop_probes = 3`, without `two_hop_seen` Bridge 2 would re-probe `10`
    // as probe #3 and miss `4`; WITH `two_hop_seen`, Bridge 2 skips `[10, 11]` and probes `4` as probe #3!
    let mut w3 = store.begin_write().unwrap();
    let db3 = w3.open_subdb("acorn_hub_dedup", DbFlags::DEFAULT).unwrap();
    let put_n3 =
        |w: &mut <SimKvStore as elmdb_storage::KvStore>::RwTxn, nid: u32, ek: u64, v: [f32; 4], nbrs: Vec<u32>| {
            let node = PackedHnswNode {
                entity: EntityKey(ek),
                chunk: 0,
                vec_gen: 1,
                level: 0,
                shared: false,
                parent: None,
                children: 0,
                vec: QuantVec::F32(v.to_vec()),
                neighbors: vec![nbrs],
            };
            w.put(db3, &node_key(nid), &node.encode()).unwrap();
            w.put(db3, &live_map_key(EntityKey(ek), 0), &LiveMapping::new(1, Some(nid)).encode()).unwrap();
        };
    put_n3(&mut w3, 0, 100, [0.6, 0.8, 0.0, 0.0], vec![1, 2]);
    put_n3(&mut w3, 1, 101, [0.0, 1.0, 0.0, 0.0], vec![10, 11]);
    put_n3(&mut w3, 2, 102, [0.0, 1.0, 0.0, 0.0], vec![10, 11, 4]);
    put_n3(&mut w3, 10, 110, [0.0, 0.0, 1.0, 0.0], vec![]);
    put_n3(&mut w3, 11, 111, [0.0, 0.0, 0.0, 1.0], vec![]);
    put_n3(&mut w3, 4, 4, [1.0, 0.0, 0.0, 0.0], vec![]);
    w3.commit().unwrap();

    let ro3 = store.begin_read().unwrap();
    let allowed_dedup: FxHashSet<EntityKey> = [EntityKey(100), EntityKey(4)].into_iter().collect();
    let dedup_res =
        search_layer_beam_filtered_with_caps(&ro3, db3, &q, 0, 1, 100, 10, 3, Some(&allowed_dedup), true, true, budget)
            .unwrap()
            .hits;
    assert_eq!(
        dedup_res[0].0,
        EntityKey(4),
        "two_hop_seen must deduplicate shared unmatched 2-hop hubs [10, 11] within max_two_hop_probes=3: {dedup_res:?}"
    );

    // `M1` (Round-1 adversarial review): unprobed 2-hop neighbors after `visited.len() >= effective_max_visits`
    // break must NOT be poisoned in `two_hop_seen` when subsequent 1-hop evaluations dynamically raise
    // `effective_max_visits`!
    let mut w4 = store.begin_write().unwrap();
    let db4 = w4.open_subdb("acorn_unprobed_not_poisoned", DbFlags::DEFAULT).unwrap();
    let put_n4 =
        |w: &mut <SimKvStore as elmdb_storage::KvStore>::RwTxn, nid: u32, ek: u64, v: [f32; 4], nbrs: Vec<u32>| {
            let node = PackedHnswNode {
                entity: EntityKey(ek),
                chunk: 0,
                vec_gen: 1,
                level: 0,
                shared: false,
                parent: None,
                children: 0,
                vec: QuantVec::F32(v.to_vec()),
                neighbors: vec![nbrs],
            };
            w.put(db4, &node_key(nid), &node.encode()).unwrap();
            w.put(db4, &live_map_key(EntityKey(ek), 0), &LiveMapping::new(1, Some(nid)).encode()).unwrap();
        };
    let mut allowed_m1: FxHashSet<EntityKey> = FxHashSet::default();
    allowed_m1.insert(EntityKey(1_000_000)); // entry 0
    // Chain 160 hubs (each degree <= 30) visiting 4,798 1-hop nodes before hub `9000`:
    // 1,599 matched + 3,199 unmatched -> at hub `9000`, `visited.len() = 1 (entry) + 4798 = 4799`.
    //Wait: keep hub `9000` at the closest distance (`[0.99, 0.141, 0.0, 0.0]`) so `9000` is popped right after
    // visiting 4,798 1-hop nodes!
    // Even simpler: 160 matched spine hubs `1..=160` (dist decreasing toward query), each with 29 leaf children
    // (`160 * 30 = 4,800` nodes!). Specifically: 159 spine hubs `1..=159`, each linking to next spine hub + 29 leaves
    // (`159 * 30 = 4,770` 1-hop nodes), and spine hub `159` links to hub `160` + 27 leaves (`+28` -> `4,798` 1-hop
    // nodes total, `visited.len() == 4,799`, with `1,599` matched out of `4,798` evaluated!).
    // Then hub `160` (matched, popped next with `visited.len() == 4,799`) has 2 unmatched bridges `[8001, 8002]`
    // (`visited.len()` becomes `4,801`):
    // - Evaluating `8001` (`evaluated_1hop = 4,799, live_matched = 1,599`) sets `scaled = ceil(1600 * 4799 / 1599) = 4802`!
    //   `8001` has 2-hop `[9001, 9999]` (both allowed): `9001` is probed & inserted into `visited` (`len = 4802 == 4802`),
    //   so inner loop breaks BEFORE probing `9999`!
    // - Evaluating `8002` (`evaluated_1hop = 4,800, live_matched = 1,599`) raises `scaled = ceil(1600 * 4800 / 1599) = 4803`!
    //   `8002` has 2-hop `[9999]` (exact match `[1.0, 0.0, 0.0, 0.0]`): `9999` MUST NOT have been poisoned in `two_hop_seen`!
    // 137 spine hubs `1..=137` (`1..=136` each have 1 next-spine + 29 leaves = 4,080 nodes; `137` has
    // 1 next-spine `138` + 12 leaves = 13 nodes -> 4,093 1-hop nodes total, `visited.len() == 4,094`,
    // with `1,400` matched (`138` spine hubs + `1,262` leaves)).
    // With `ef = 1,401, max_visits = 4,096`:
    // - At `evaluated_1hop = 4,093`: `scaled = ceil(1401 * 4093 / 1400) = 4,096` (`effective_max_visits == 4,096`).
    // - Hub `138` pops (`visited.len() == 4,094`) and admits `[8001, 8002]` (`visited.len() == 4,096`):
    //   1. `8001` (`evaluated_1hop = 4,094`) raises `effective_max_visits` to `ceil(1401 * 4094 / 1400) = 4,097`,
    //      probes `9001` (`visited.len() = 4,097`), and breaks BEFORE probing `9999`!
    //   2. `8002` (`evaluated_1hop = 4,095`) raises `effective_max_visits` to `ceil(1401 * 4095 / 1400) = 4,098`,
    //      and probes `9999` (`[1.0, 0.0, 0.0, 0.0]`) because `9999` was NOT poisoned in `two_hop_seen`!
    let mut matched_leaves = 0usize;
    let mut next_leaf_id = 200u32;
    put_n4(&mut w4, 0, 1_000_000, [0.5, 0.866, 0.0, 0.0], vec![1]);
    for s in 1u32..=137 {
        let ek_s = 1_000_000 + u64::from(s);
        allowed_m1.insert(EntityKey(ek_s));
        let leaf_cnt = if s < 137 { 29 } else { 12 };
        let mut nbrs = vec![s + 1];
        for _ in 0..leaf_cnt {
            let lid = next_leaf_id;
            next_leaf_id += 1;
            let lek = 2_000_000 + u64::from(lid);
            if matched_leaves < 1_262 {
                allowed_m1.insert(EntityKey(lek));
                matched_leaves += 1;
            }
            put_n4(&mut w4, lid, lek, [0.0, 1.0, 0.0, 0.0], vec![]);
            nbrs.push(lid);
        }
        put_n4(&mut w4, s, ek_s, [0.8, 0.6, 0.0, 0.0], nbrs);
    }
    let ek_138 = 1_000_138u64;
    allowed_m1.insert(EntityKey(ek_138));
    put_n4(&mut w4, 138, ek_138, [0.95, 0.312, 0.0, 0.0], vec![8001, 8002]);
    put_n4(&mut w4, 8001, 8_000_001, [0.0, 1.0, 0.0, 0.0], vec![9001, 9999]);
    put_n4(&mut w4, 8002, 8_000_002, [0.0, 1.0, 0.0, 0.0], vec![9999]);
    allowed_m1.insert(EntityKey(9001));
    allowed_m1.insert(EntityKey(9999));
    put_n4(&mut w4, 9001, 9001, [0.7, 0.714, 0.0, 0.0], vec![]);
    put_n4(&mut w4, 9999, 9999, [1.0, 0.0, 0.0, 0.0], vec![]);
    w4.commit().unwrap();

    let ro4 = store.begin_read().unwrap();
    let m1_res = query::search_layer_beam_filtered_with_caps(
        &ro4,
        db4,
        &q,
        0,
        1401,
        4096,
        2048,
        8192,
        Some(&allowed_m1),
        true,
        false,
        budget,
    )
    .unwrap()
    .hits;
    assert_eq!(
        m1_res[0].0,
        EntityKey(9999),
        "unprobed 2-hop node 9999 after max_visits break must not be poisoned in two_hop_seen"
    );
    // `max_visits = 0`: breaks immediately before expanding entry point (`visited.len() = 1 >= 0`).
    let zero_vis = query::search_layer_beam_filtered_with_caps(
        &ro4,
        db4,
        &q,
        0,
        1,
        0,
        0,
        0,
        Some(&allowed_m1),
        true,
        false,
        budget,
    )
    .unwrap()
    .hits;
    assert_eq!(zero_vis.len(), 1);
    assert_eq!(zero_vis[0].0, EntityKey(1_000_000));

    // `B6` + `U2`:
    // (a) `search_layer_beam_filtered_with_caps` with `max_two_hop = 0, max_two_hop_probes = 0`:
    //     - `max_visits = 4096, enable_two_hop = false` -> finds `EntityKey(99)` via dynamic scaling
    //     - `max_visits = 4097, enable_two_hop = false` -> ALSO finds `EntityKey(99)` (kills `>= -> ==`)
    //     - `max_visits = 4095, enable_two_hop = false` -> disabled (`< 4096`), does NOT find `EntityKey(99)`
    //     - `max_visits = 4096, enable_two_hop = true`  -> static caps respected (`!enable_two_hop` false), does NOT find `EntityKey(99)`!
    let ro2_b = store.begin_read().unwrap();
    let cap_scaled = query::search_layer_beam_filtered_with_caps(
        &ro2_b,
        db2,
        &q,
        0,
        1,
        4096,
        0,
        0,
        Some(&allowed_dyn),
        true,
        false,
        budget,
    )
    .unwrap()
    .hits;
    assert!(cap_scaled.iter().any(|&(ek, _, _)| ek == EntityKey(99)));
    let cap_4097 = query::search_layer_beam_filtered_with_caps(
        &ro2_b,
        db2,
        &q,
        0,
        1,
        4097,
        0,
        0,
        Some(&allowed_dyn),
        true,
        false,
        budget,
    )
    .unwrap()
    .hits;
    assert!(cap_4097.iter().any(|&(ek, _, _)| ek == EntityKey(99)));
    let cap_unscaled = query::search_layer_beam_filtered_with_caps(
        &ro2_b,
        db2,
        &q,
        0,
        1,
        4095,
        0,
        0,
        Some(&allowed_dyn),
        true,
        false,
        budget,
    )
    .unwrap()
    .hits;
    assert!(!cap_unscaled.iter().any(|&(ek, _, _)| ek == EntityKey(99)));
    let cap_static_zero = query::search_layer_beam_filtered_with_caps(
        &ro2_b,
        db2,
        &q,
        0,
        1,
        4096,
        0,
        0,
        Some(&allowed_dyn),
        true,
        true,
        budget,
    )
    .unwrap()
    .hits;
    assert!(!cap_static_zero.iter().any(|&(ek, _, _)| ek == EntityKey(99)));

    // Exact `effective_max_visits / 2 = 2048` dynamic `effective_max_two_hop` cap:
    // Entry `0` (allowed) has 15 unmatched warm-up 1-hop neighbors `1..=15` (`evaluated_1hop < 16` -> 0 2-hop expansions)
    // followed by `2,049` unmatched bridges `16..=2064`: bridge #2048 (`nid = 2063`) links to `8888`, while bridge #2049
    // (`nid = 2064`) links to `9999`. Under `ef = 1, max_visits = 4096, max_two_hop = 0, enable_two_hop = false`,
    // `effective_max_two_hop` scales to `4096 / 2 = 2048`, so `8888` IS reached and `9999` is NOT!
    {
        let mut wh = store.begin_write().unwrap();
        let db_half = wh.open_subdb("acorn_half_cap", DbFlags::DEFAULT).unwrap();
        let mut allowed_half: FxHashSet<EntityKey> =
            [EntityKey(10), EntityKey(8888), EntityKey(9999)].into_iter().collect();
        let mut root_nbrs = Vec::with_capacity(2064);
        for nid in 1u32..=2064 {
            let ek = 50_000 + u64::from(nid);
            let n2 = if nid == 2063 {
                vec![8888]
            } else if nid == 2064 {
                vec![9999]
            } else {
                vec![]
            };
            wh.put(
                db_half,
                &node_key(nid),
                &PackedHnswNode {
                    entity: EntityKey(ek),
                    chunk: 0,
                    vec_gen: 1,
                    level: 0,
                    shared: false,
                    parent: None,
                    children: 0,
                    vec: QuantVec::F32(vec![0.0, 1.0, 0.0, 0.0]),
                    neighbors: vec![n2],
                }
                .encode(),
            )
            .unwrap();
            root_nbrs.push(nid);
        }
        wh.put(
            db_half,
            &node_key(0),
            &PackedHnswNode {
                entity: EntityKey(10),
                chunk: 0,
                vec_gen: 1,
                level: 0,
                shared: false,
                parent: None,
                children: 0,
                vec: QuantVec::F32(vec![0.6, 0.8, 0.0, 0.0]),
                neighbors: vec![root_nbrs],
            }
            .encode(),
        )
        .unwrap();
        wh.put(db_half, &live_map_key(EntityKey(10), 0), &LiveMapping::new(1, Some(0)).encode()).unwrap();
        for &(nid, ek, v) in &[(8888u32, 8888u64, [0.95f32, 0.312, 0.0, 0.0]), (9999, 9999, [1.0, 0.0, 0.0, 0.0])] {
            allowed_half.insert(EntityKey(ek));
            wh.put(
                db_half,
                &node_key(nid),
                &PackedHnswNode {
                    entity: EntityKey(ek),
                    chunk: 0,
                    vec_gen: 1,
                    level: 0,
                    shared: false,
                    parent: None,
                    children: 0,
                    vec: QuantVec::F32(v.to_vec()),
                    neighbors: vec![vec![]],
                }
                .encode(),
            )
            .unwrap();
            wh.put(db_half, &live_map_key(EntityKey(ek), 0), &LiveMapping::new(1, Some(nid)).encode()).unwrap();
        }
        wh.commit().unwrap();
        let roh = store.begin_read().unwrap();
        let res_half = query::search_layer_beam_filtered_with_caps(
            &roh,
            db_half,
            &q,
            0,
            1,
            4096,
            0,
            0,
            Some(&allowed_half),
            true,
            false,
            budget,
        )
        .unwrap()
        .hits;
        assert!(res_half.iter().any(|&(ek, _, _)| ek == EntityKey(8888)), "2048th 2-hop expansion must succeed");
        assert!(
            !res_half.iter().any(|&(ek, _, _)| ek == EntityKey(9999)),
            "2049th 2-hop expansion must stop at 4096/2"
        );
    }

    // Exact `35%` boundary (`7 / 20 == 35%` -> `7 * 100 < 20 * 35` is FALSE -> 2-hop must NOT activate!).
    let mut w35 = store.begin_write().unwrap();
    let db35 = w35.open_subdb("acorn_35_pct_exact", DbFlags::DEFAULT).unwrap();
    let mut allowed35: FxHashSet<EntityKey> = FxHashSet::default();
    allowed35.insert(EntityKey(500));
    allowed35.insert(EntityKey(7777));
    let mut nbrs35 = Vec::new();
    for i in 1u32..=20 {
        let ek = 500 + u64::from(i);
        if i <= 7 {
            allowed35.insert(EntityKey(ek));
        }
        let n2 = if i == 20 { vec![7777] } else { vec![] };
        let node = PackedHnswNode {
            entity: EntityKey(ek),
            chunk: 0,
            vec_gen: 1,
            level: 0,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::F32(vec![0.0, 1.0, 0.0, 0.0]),
            neighbors: vec![n2],
        };
        w35.put(db35, &node_key(i), &node.encode()).unwrap();
        w35.put(db35, &live_map_key(EntityKey(ek), 0), &LiveMapping::new(1, Some(i)).encode()).unwrap();
        nbrs35.push(i);
    }
    w35.put(
        db35,
        &node_key(0),
        &PackedHnswNode {
            entity: EntityKey(500),
            chunk: 0,
            vec_gen: 1,
            level: 0,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::F32(vec![0.0, 1.0, 0.0, 0.0]),
            neighbors: vec![nbrs35],
        }
        .encode(),
    )
    .unwrap();
    w35.put(db35, &live_map_key(EntityKey(500), 0), &LiveMapping::new(1, Some(0)).encode()).unwrap();
    w35.put(
        db35,
        &node_key(7777),
        &PackedHnswNode {
            entity: EntityKey(7777),
            chunk: 0,
            vec_gen: 1,
            level: 0,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::F32(vec![1.0, 0.0, 0.0, 0.0]),
            neighbors: vec![vec![]],
        }
        .encode(),
    )
    .unwrap();
    w35.put(db35, &live_map_key(EntityKey(7777), 0), &LiveMapping::new(1, Some(7777)).encode()).unwrap();
    w35.commit().unwrap();
    let ro35 = store.begin_read().unwrap();
    let res35 =
        search_layer_beam_filtered(&ro35, db35, &q, 0, 1, 4096, Some(&allowed35), true, false, budget).unwrap().hits;
    assert!(!res35.iter().any(|&(ek, _, _)| ek == EntityKey(7777)), "exact 7/20 (35%) must NOT trigger < 35% 2-hop");

    // (b) `WorstFirstHit::eq` and best-chunk selection across consecutive hits.
    let h_a = query::WorstFirstHit(VectorHit { key: EntityKey(1), chunk: 0, score: 0.5 });
    let h_b = query::WorstFirstHit(VectorHit { key: EntityKey(1), chunk: 0, score: 0.5 });
    let h_c = query::WorstFirstHit(VectorHit { key: EntityKey(1), chunk: 1, score: 0.5 });
    assert_eq!(h_a, h_b);
    assert_ne!(h_a, h_c);
    assert!(!h_a.outranks(h_b));
    assert!(h_a.outranks(h_c));
    assert!(!h_c.outranks(h_a));

    let mut col = query::BoundedHitCollector::new(2, true);
    // One entity may improve on ties or by score before the next key arrives.
    col.push(VectorHit { key: EntityKey(1), chunk: 2, score: 0.1 }, budget).unwrap();
    col.push(VectorHit { key: EntityKey(1), chunk: 1, score: 0.1 }, budget).unwrap();
    col.push(VectorHit { key: EntityKey(1), chunk: 1, score: 0.9 }, budget).unwrap();
    col.push(VectorHit { key: EntityKey(2), chunk: 0, score: 0.3 }, budget).unwrap();
    col.push(VectorHit { key: EntityKey(3), chunk: 0, score: 0.5 }, budget).unwrap();
    let mut kept = col.into_vec(budget).unwrap();
    kept.sort_by_key(|h| h.key);
    assert_eq!(
        kept,
        vec![
            VectorHit { key: EntityKey(1), chunk: 1, score: 0.9 },
            VectorHit { key: EntityKey(3), chunk: 0, score: 0.5 },
        ]
    );

    // `BoundedHitCollector` with `best_chunk_per_entity = false` keeps top-K individual chunks across entities!
    let mut col_multi = query::BoundedHitCollector::new(2, false);
    col_multi.push(VectorHit { key: EntityKey(1), chunk: 0, score: 0.2 }, budget).unwrap();
    col_multi.push(VectorHit { key: EntityKey(2), chunk: 0, score: 0.5 }, budget).unwrap();
    col_multi.push(VectorHit { key: EntityKey(3), chunk: 0, score: 0.1 }, budget).unwrap();
    col_multi.push(VectorHit { key: EntityKey(1), chunk: 1, score: 0.8 }, budget).unwrap();
    let mut kept_multi = col_multi.into_vec(budget).unwrap();
    kept_multi.sort_by(|a, b| b.score.total_cmp(&a.score));
    assert_eq!(
        kept_multi,
        vec![
            VectorHit { key: EntityKey(1), chunk: 1, score: 0.8 },
            VectorHit { key: EntityKey(2), chunk: 0, score: 0.5 },
        ]
    );

    // (c) `MemHnswTxn::get_many_with` returns overlays and missing keys in exact index order.
    let mut mem_tx = projection::MemHnswTxn::default();
    let sub_h = elmdb_storage::SubDbHandle::from_raw(1);
    elmdb_storage::KvMut::put(&mut mem_tx, sub_h, b"a", b"va").unwrap();
    elmdb_storage::KvMut::put(&mut mem_tx, sub_h, b"c", b"vc").unwrap();
    let mut mem_got = Vec::new();
    elmdb_storage::KvRead::get_many_with::<_, elmdb_storage::StorageError>(
        &mem_tx,
        sub_h,
        &[&b"a"[..], &b"b"[..], &b"c"[..]],
        |idx, v| {
            mem_got.push((idx, v.map(<[u8]>::to_vec)));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(mem_got, vec![(0, Some(b"va".to_vec())), (1, None), (2, Some(b"vc".to_vec()))]);
}

fn search_test_def(quantization: &str) -> IndexDef {
    IndexDef {
        id: IndexId(7),
        name: "emb".into(),
        type_id: elmdb_engine::TypeId(1),
        tree_gen: 0,
        kind: IndexKind::Vector { fields: Vec::new(), dims: 4, quantization: quantization.into() },
    }
}

#[test]
fn near_and_like_keep_requested_k_across_the_beam_limit() {
    let q = [1.0, 0.0, 0.0, 0.0];
    for (mode, limit) in [("sq4", 64), ("sq8", 128), ("f16", 128), ("f32", 128)] {
        let store = SimKvStore::new(SimKvConfig::default());
        let mut w = store.begin_write().unwrap();
        let dbs = SystemDbs::open_or_create(&mut w).unwrap();
        let def = search_test_def(mode);
        let db = w.open_subdb(&def.tree_name(), DbFlags::DEFAULT).unwrap();
        let quant = Quantization::parse(mode).unwrap();
        let mut meta = HnswMeta::new(4, quant, 42);
        meta.graph.live_nodes = 540;
        meta.graph.live_vectors = 540;
        meta.graph.next_node_id = 540;
        meta.pending_count = 1;
        meta.graph.entry_point = Some(0);
        w.put(db, &[TAG_META], &meta.encode()).unwrap();

        // A connected chain, one pending entity and one stale primary. All
        // vectors tie so the expected order is exactly the entity order.
        for id in 0..542u32 {
            let entity = EntityKey(u64::from(id) + 1);
            let node_id = (id < 540).then_some(id);
            if node_id.is_some() {
                let node = PackedHnswNode {
                    entity,
                    chunk: 0,
                    vec_gen: 1,
                    level: 0,
                    shared: false,
                    parent: None,
                    children: 0,
                    vec: QuantVec::from_f32(&q, quant),
                    neighbors: vec![if id < 539 { vec![id + 1] } else { vec![] }],
                };
                w.put(db, &node_key(id), &node.encode()).unwrap();
            } else if id == 540 {
                w.put(db, &pending_key(entity, 0), &PendingUpsert(1).encode()).unwrap();
            }
            w.put(db, &live_map_key(entity, 0), &LiveMapping::new(1, node_id).encode()).unwrap();
            let generation = if id == 541 { 2 } else { 1 };
            w.put(dbs.embeddings, &primary_emb_key(def.id, entity, 0), &encode_primary_emb(generation, &q)).unwrap();
        }
        w.commit().unwrap();
        let ro = store.begin_read().unwrap();
        let mut allowed: FxHashSet<_> = (1..=3000).map(EntityKey).collect();
        allowed.remove(&EntityKey(2));
        for candidates in [None, Some(&allowed)] {
            let expected: Vec<_> =
                (1..=541).map(EntityKey).filter(|k| candidates.is_none_or(|set| set.contains(k))).collect();
            for k in [limit, limit + 1, 514, usize::MAX] {
                let spy = ScanSpy::new(&ro, db);
                let opts = SearchNearOpts { top_k: k, candidates, best_chunk_per_entity: true };
                let near = search_near(&spy, &dbs, &def, db, &q, opts).unwrap();
                assert_eq!(near.iter().map(|h| h.key).collect::<Vec<_>>(), expected[..k.min(expected.len())]);
                // With a filter, so few vectors are compared directly.
                let pending = usize::from(k == limit && candidates.is_none());
                assert_eq!(spy.pending_scans.get(), pending);
                let like_k = k - 1;
                let like = search_like(&spy, &dbs, &def, db, EntityKey(1), like_k, candidates).unwrap();
                assert_eq!(like.iter().map(|h| h.key).collect::<Vec<_>>(), expected[1..k.min(expected.len())]);
                assert_eq!(spy.pending_scans.get(), 2 * pending);
            }
        }
        let again = search_near(&ro, &dbs, &def, db, &q, SearchNearOpts::new(1)).unwrap();
        assert_eq!(again[0].key, EntityKey(1));
    }
}

#[test]
fn improving_chunks_use_bounded_batches_and_honor_cancel_before_and_after_drain() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut w = store.begin_write().unwrap();
    let dbs = SystemDbs::open_or_create(&mut w).unwrap();
    let def = search_test_def("f32");
    let db = w.open_subdb(&def.tree_name(), DbFlags::DEFAULT).unwrap();
    let mut meta = HnswMeta::new(4, Quantization::F32, 42);
    meta.pending_count = 513;
    w.put(db, &[TAG_META], &meta.encode()).unwrap();
    let entity = EntityKey(77);
    for chunk in 0..=512u32 {
        w.put(db, &live_map_key(entity, chunk), &LiveMapping::new(1, None).encode()).unwrap();
        w.put(db, &pending_key(entity, chunk), &PendingUpsert(1).encode()).unwrap();
        let v = [1.0, (512 - chunk) as f32 / 512.0, 0.0, 0.0];
        w.put(dbs.embeddings, &primary_emb_key(def.id, entity, chunk), &encode_primary_emb(1, &v)).unwrap();
    }
    w.commit().unwrap();

    let filter = [entity].into_iter().collect::<FxHashSet<_>>();
    let q = [1.0, 0.0, 0.0, 0.0];
    for drained in [false, true] {
        if drained {
            let mut w = store.begin_write().unwrap();
            let (result, _) = drain_pending_in_txn(&mut w, &dbs, &def, db, 513).unwrap();
            assert_eq!(result.processed, 513);
            w.commit().unwrap();
        }
        let ro = store.begin_read().unwrap();
        for candidates in [None, Some(&filter)] {
            let opts = SearchNearOpts { top_k: 1, candidates, best_chunk_per_entity: true };
            let ann = drained && candidates.is_none();
            let mut spy = ScanSpy::new(&ro, db);
            let mut used = 7;
            // Exact scans retain one running best until all batches are
            // released. Each batch holds 256 chunk records and primary keys.
            let max_heap = if ann {
                160 * 1024
            } else {
                let chunks = 256 * size_of::<(EntityKey, u32, u64)>();
                let primary_keys = 256 * 16;
                let lookup = if candidates.is_some() { size_of::<EntityKey>() } else { 256 * 13 };
                let peak = used + size_of_val(&q) + chunks + primary_keys + lookup;
                let mut short = ScanBudget::new(&mut used, peak - 1, None);
                let err = search_near_budgeted(&spy, &dbs, &def, db, &q, opts, &mut short).unwrap_err();
                assert_eq!(err.code, ErrorCode::ResourceLimit);
                assert_eq!(short.used(), 7);
                peak
            };
            let mut budget = ScanBudget::new(&mut used, max_heap, None);
            let hits = search_near_budgeted(&spy, &dbs, &def, db, &q, opts, &mut budget).unwrap();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].key, entity);
            if !ann {
                assert_eq!(hits[0].chunk, 512);
                assert_eq!(spy.max_batch.get(), 256);
            }
            let retained = hits.capacity() * size_of::<VectorHit>();
            assert_eq!(budget.used(), 7 + retained);
            drop(hits);
            budget.release(retained);

            let mut tiny = ScanBudget::new(&mut used, 1024, None);
            let before = tiny.used();
            let err = search_near_budgeted(&spy, &dbs, &def, db, &q, opts, &mut tiny).unwrap_err();
            assert_eq!(err.code, ErrorCode::ResourceLimit);
            assert_eq!(tiny.used(), before);

            let cancel = AtomicBool::new(false);
            spy.cancel_after_batch = Some(&cancel);
            let mut budget = ScanBudget::new(&mut used, max_heap, Some(&cancel));
            let err = search_near_budgeted(&spy, &dbs, &def, db, &q, opts, &mut budget).unwrap_err();
            assert_eq!(err.code, ErrorCode::Cancelled);
            assert_eq!(budget.used(), before);
        }
    }
}

#[test]
fn mixed_search_charges_beam_peak_then_only_the_combined_result_capacity() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut w = store.begin_write().unwrap();
    let dbs = SystemDbs::open_or_create(&mut w).unwrap();
    let def = search_test_def("f32");
    let db = w.open_subdb(&def.tree_name(), DbFlags::DEFAULT).unwrap();
    let q = [1.0, 0.0, 0.0, 0.0];
    let mut meta = HnswMeta::new(4, Quantization::F32, 42);
    meta.graph.live_nodes = 3;
    meta.graph.next_node_id = 3;
    meta.pending_count = 2;
    meta.graph.entry_point = Some(0);
    meta.graph.max_level = 1;
    w.put(db, &[TAG_META], &meta.encode()).unwrap();

    // One upper-layer descent, three distinct beam visits and two pending
    // matches. A duplicate edge back to the entry must cost no extra visit.
    for id in 0..5u32 {
        let entity = EntityKey(u64::from(id) + 1);
        let node_id = (id < 3).then_some(id);
        if node_id.is_some() {
            let node = PackedHnswNode {
                entity,
                chunk: 0,
                vec_gen: 1,
                level: u8::from(id == 0),
                shared: false,
                parent: None,
                children: 0,
                vec: QuantVec::from_f32(&q, Quantization::F32),
                neighbors: if id == 0 { vec![vec![1, 2], vec![]] } else { vec![vec![0]] },
            };
            w.put(db, &node_key(id), &node.encode()).unwrap();
        } else {
            w.put(db, &pending_key(entity, 0), &PendingUpsert(1).encode()).unwrap();
        }
        w.put(db, &live_map_key(entity, 0), &LiveMapping::new(1, node_id).encode()).unwrap();
        w.put(dbs.embeddings, &primary_emb_key(def.id, entity, 0), &encode_primary_emb(1, &q)).unwrap();
    }
    w.commit().unwrap();
    let ro = store.begin_read().unwrap();

    // Per neighbor, the upper layer reserves a 4-byte ID and a 5-byte key.
    // Layer zero budgets 512 bytes per neighbor and 192 per distinct visit.
    let initial = 37;
    let beam_peak = HNSW_M0 * 9 + HNSW_M0 * 512 + 3 * 192;
    for like in [false, true] {
        let run = |budget: &mut ScanBudget<'_>| {
            if like {
                search_like_budgeted(&ro, &dbs, &def, db, EntityKey(1), 3, None, budget)
            } else {
                search_near_budgeted(&ro, &dbs, &def, db, &q, SearchNearOpts::new(3), budget)
            }
        };
        let seed_bytes = if like { size_of_val(&q) } else { 0 };
        let peak = initial + seed_bytes + size_of_val(&q) + beam_peak;
        let mut used = initial;
        let error = run(&mut ScanBudget::new(&mut used, peak - 1, None)).unwrap_err();
        assert_eq!(error.code, ErrorCode::ResourceLimit);
        assert_eq!(used, initial);

        let hits = run(&mut ScanBudget::new(&mut used, peak, None)).unwrap();
        let first = if like { 2 } else { 1 };
        assert_eq!(
            hits.iter().map(|h| h.key).collect::<Vec<_>>(),
            (first..first + 3).map(EntityKey).collect::<Vec<_>>()
        );
        // Truncating to three results leaves all five rerank slots allocated.
        assert_eq!(hits.capacity(), 5);
        assert_eq!(used, initial + 5 * size_of::<VectorHit>());
    }
}

#[test]
fn collector_growth_stops_at_a_non_power_of_two_limit() {
    let mut used = 0;
    let slot = size_of::<VectorHit>();
    let mut budget = ScanBudget::new(&mut used, 3 * slot, None);
    let mut collector = query::BoundedHitCollector::new(3, false);
    for chunk in 0..10 {
        let hit = VectorHit { key: EntityKey(1), chunk, score: chunk as f32 / 10.0 };
        collector.push(hit, &mut budget).unwrap();
        assert_eq!(budget.used(), (chunk as usize + 1).min(3) * slot);
    }
    // Materializing the sorted output requires a second three-slot allocation.
    assert_eq!(collector.into_vec(&mut budget).unwrap_err().code, ErrorCode::ResourceLimit);
    assert_eq!(budget.used(), 3 * slot);
}

#[test]
fn a_full_heap_breaks_score_ties_by_entity_then_chunk() {
    let mut used = 0;
    let slot = size_of::<VectorHit>();
    let mut budget = ScanBudget::new(&mut used, 4 * slot, None);
    let hit = |key, chunk| VectorHit { key: EntityKey(key), chunk, score: 0.5 };
    let mut collector = query::BoundedHitCollector::new(2, false);
    for candidate in [hit(3, 0), hit(2, 7), hit(3, 0), hit(4, 0), hit(1, 1), hit(2, 6), hit(2, 6)] {
        collector.push(candidate, &mut budget).unwrap();
    }
    assert_eq!(budget.used(), 2 * slot);
    assert_eq!(collector.into_vec(&mut budget).unwrap(), [hit(1, 1), hit(2, 6)]);
}

/// `count` documents with one vector each, all of them in the graph.
fn indexed_docs(count: u32) -> (Engine<SimKvStore, elmdb_sim::SimClock>, IndexDef, Vec<EntityKey>) {
    use elmdb_engine::{RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_wire::WireOp;

    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), elmdb_sim::SimClock::new(1_000)).unwrap();
    let title = elmdb_engine::RawField { kind: elmdb_engine::RawFieldKind::String, optional: true, nullable: false };
    let kind = RawIndexKind::Vector { fields: vec!["title".into()], dims: 4, quantization: "sq8".into() };
    let doc = RawType {
        fields: BTreeMap::from([("title".into(), title)]),
        indexes: BTreeMap::from([("emb".into(), RawIndex { kind })]),
        ..Default::default()
    };
    let types = BTreeMap::from([("Doc".into(), doc)]);
    engine.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();
    let def = engine.schema().indexes[0].clone();
    let mut keys = Vec::new();
    for i in 0..count {
        let id = format!("d{i}");
        let create = WireOp::Create { type_name: "Doc".into(), external_id: Some(id.clone()), fields: vec![] };
        engine.execute_batch(&[create]).unwrap();
        let key = engine.get_row(&id).unwrap().unwrap().key;
        let angle = f64::from(i) / f64::from(count) * std::f64::consts::TAU;
        let vector = vec![angle.cos() as f32, angle.sin() as f32, 0.0, 0.0];
        set_entity_embeddings(&engine, def.id, key, &[vector]).unwrap();
        keys.push(key);
    }
    while drain_pending_batch(&engine, def.id, 64).unwrap().processed > 0 {}
    (engine, def, keys)
}

fn edit_index<T>(
    engine: &Engine<SimKvStore, elmdb_sim::SimClock>,
    def: &IndexDef,
    edit: impl Fn(&mut <SimKvStore as KvStore>::RwTxn, SubDbHandle, &mut HnswMeta) -> Result<T>,
) -> T {
    let (edited, _) = engine
        .run_maintenance_write(|txn, _, _| {
            let db = txn.open_subdb(&def.tree_name(), DbFlags::DEFAULT)?;
            let mut meta = load_meta_or_init(txn, db, def)?;
            let edited = edit(txn, db, &mut meta)?;
            txn.put(db, &[TAG_META], &meta.encode())?;
            Ok(edited)
        })
        .unwrap();
    edited
}

fn mismatches_in(engine: &Engine<SimKvStore, elmdb_sim::SimClock>, def: &IndexDef) -> Vec<String> {
    let found = engine.with_read_pinned(|txn, schema| {
        let db = txn.open_subdb_existing(&def.tree_name(), DbFlags::DEFAULT)?;
        let vectors = VectorProjection;
        <VectorProjection as ExternalProjection<SimKvStore>>::check_index(&vectors, txn, schema, &engine.dbs(), def, db)
    });
    found.unwrap().into_iter().map(|mismatch| mismatch.detail).collect()
}

#[test]
fn an_index_is_clean_after_every_step_of_a_compaction() {
    let (engine, def, keys) = indexed_docs(60);
    let none: [String; 0] = [];
    assert_eq!(mismatches_in(&engine, &def), none);
    for round in 0..2 {
        let end = (*keys.last().unwrap(), 0);
        let before = edit_index(&engine, &def, |_, _, meta| {
            let before = meta.graph;
            meta.compaction = Compaction::Copying { graph: Graph::new(1 - before.half()), copied_to: None, end };
            Ok(before)
        });
        assert!(before.max_level > 0, "some node must be on two levels");
        let mut clearing = 0;
        while compact_step(&engine, def.id, 1).unwrap().needs_compaction {
            assert_eq!(mismatches_in(&engine, &def), none, "round {round}, clearing for {clearing} steps");
            clearing += u32::from(edit_index(&engine, &def, |_, _, meta| Ok(meta.compaction == Compaction::Clearing)));
        }
        // 60 nodes and 60 vector keys, 16 at a time, so one check sees vector keys whose nodes are gone.
        assert_eq!(clearing, 8);
        assert_eq!(mismatches_in(&engine, &def), none);
        let after = edit_index(&engine, &def, |_, _, meta| Ok(meta.graph));
        assert_eq!((before.half(), after.half()), (round, 1 - round));
        assert_eq!((after.live_nodes, after.live_vectors, after.dead_nodes), (60, 60, 0));
    }
}

#[test]
fn a_node_that_belongs_to_no_graph_is_a_mismatch() {
    let (engine, def, _) = indexed_docs(3);
    edit_index(&engine, &def, |txn, db, _| {
        let node = txn.get(db, &node_key(0))?.unwrap().into_owned();
        txn.put(db, &node_key(Graph::new(1).next_node_id), &node)?;
        Ok(())
    });
    let found = mismatches_in(&engine, &def);
    assert!(found.iter().any(|m| m == "HNSW node 2147483648 belongs to no graph"), "{found:?}");
}

#[test]
fn a_node_above_the_top_level_is_a_mismatch() {
    let (engine, def, _) = indexed_docs(60);
    let top = edit_index(&engine, &def, |_, _, meta| {
        meta.graph.max_level -= 1;
        Ok(meta.graph.max_level)
    });
    let found = mismatches_in(&engine, &def);
    let expected = format!("level {} > meta.max_level {top}", top + 1);
    assert!(found.iter().any(|m| m.ends_with(&expected)), "{found:?}");
}

#[test]
fn draining_a_vector_again_adds_no_second_node() {
    let (engine, def, keys) = indexed_docs(3);
    let before = edit_index(&engine, &def, |txn, db, meta| {
        let stored = txn.get_with(db, &live_map_key(keys[1], 0), LiveMapping::decode)?.unwrap();
        txn.put(db, &pending_key(keys[1], 0), &PendingUpsert(stored.vec_gen).encode())?;
        meta.pending_count += 1;
        Ok(meta.graph)
    });
    assert_eq!(drain_pending_batch(&engine, def.id, 16).unwrap().processed, 1);
    assert_eq!(edit_index(&engine, &def, |_, _, meta| Ok((meta.graph, meta.pending_count))), (before, 0));
    assert!(mismatches_in(&engine, &def).is_empty());
}

#[test]
fn a_filter_is_measured_in_nodes_of_which_equal_vectors_share_one() {
    let graph = |live_vectors, live_nodes| Graph { live_vectors, live_nodes, ..Graph::new(0) };
    assert_eq!(nodes_holding(30, &graph(300, 100)), 10);
    assert_eq!(nodes_holding(31, &graph(300, 100)), 11);
    assert_eq!(nodes_holding(30, &graph(100, 100)), 30);
    assert_eq!(nodes_holding(30, &graph(0, 0)), 30);
}

#[test]
fn a_level_follows_from_the_mixed_bits_next_to_its_edge() {
    // Level 3 begins at 16^-3. The last step of the mixing takes this key just below that, by one part in 2^31. Bits
    // that are set instead of flipped there would put it on the edge, which rounding counts to level 2.
    assert_eq!(deterministic_level(0, EntityKey(0x8F1F_E9AF_41BF_0C86), 0), 3);
}

/// Writes a graph in which every node is linked to those next to it in `vectors`, and a search enters at the first.
/// A vector that is not live has only its node left.
fn write_chain(store: &SimKvStore, vectors: &[(EntityKey, u32, [f32; 4], bool)]) -> (SystemDbs, IndexDef, SubDbHandle) {
    let mut w = store.begin_write().unwrap();
    let dbs = SystemDbs::open_or_create(&mut w).unwrap();
    let def = search_test_def("f32");
    let db = w.open_subdb(&def.tree_name(), DbFlags::DEFAULT).unwrap();
    let count = vectors.len() as u32;
    let mut meta = HnswMeta::new(4, Quantization::F32, 42);
    meta.graph.next_node_id = count;
    meta.graph.entry_point = Some(0);
    for (id, &(entity, chunk, vector, live)) in (0u32..).zip(vectors) {
        let node = PackedHnswNode {
            entity,
            chunk,
            vec_gen: 1,
            level: 0,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::from_f32(&vector, Quantization::F32),
            neighbors: vec![(id.saturating_sub(8)..(id + 9).min(count)).filter(|&other| other != id).collect()],
        };
        w.put(db, &node_key(id), &node.encode()).unwrap();
        if live {
            meta.graph.live_nodes += 1;
            meta.graph.live_vectors += 1;
            w.put(db, &live_map_key(entity, chunk), &LiveMapping::new(1, Some(id)).encode()).unwrap();
            let primary = primary_emb_key(def.id, entity, chunk);
            w.put(dbs.embeddings, &primary, &encode_primary_emb(1, &vector)).unwrap();
        } else {
            meta.graph.dead_nodes += 1;
        }
    }
    w.put(db, &[TAG_META], &meta.encode()).unwrap();
    w.commit().unwrap();
    (dbs, def, db)
}

/// The nearest node on an upper layer can be a dead end, with the way to a nearer one through its neighbor.
#[test]
fn the_descent_goes_on_from_more_than_the_nearest_node() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut w = store.begin_write().unwrap();
    let db = w.open_subdb("graph", DbFlags::DEFAULT).unwrap();
    // The first part of each vector is its similarity to the query. The links are those of layers 2 and 1.
    let nodes: [(f32, [&[u32]; 2]); 6] = [
        (0.0, [&[1], &[]]),
        (0.1, [&[], &[2, 3]]),
        (0.5, [&[], &[]]),
        (0.4, [&[], &[4]]),
        (0.8, [&[], &[]]),
        (0.9, [&[], &[]]),
    ];
    for (id, (similarity, [layer_2, layer_1])) in (0u32..).zip(nodes) {
        let node = PackedHnswNode {
            entity: EntityKey(u64::from(id) + 1),
            chunk: 0,
            vec_gen: 1,
            level: 2,
            shared: false,
            parent: None,
            children: 0,
            vec: QuantVec::from_f32(&[similarity, (1.0 - similarity * similarity).sqrt()], Quantization::F32),
            // The lowest layer leads to a nearer one yet, which is not for the descent.
            neighbors: vec![vec![5], layer_1.to_vec(), layer_2.to_vec()],
        };
        w.put(db, &node_key(id), &node.encode()).unwrap();
    }
    w.commit().unwrap();
    let ro = store.begin_read().unwrap();
    let q = PreparedQuery::new(&[1.0, 0.0]);
    let mut used = 0;
    let budget = &mut ScanBudget::new(&mut used, usize::MAX, None);
    assert_eq!(descend(&ro, db, &q, 0, 2, budget).unwrap(), 4);
    assert_eq!(descend(&ro, db, &q, 0, 1, budget).unwrap(), 0, "node 0 has no link on layer 1");
    assert_eq!(descend(&ro, db, &q, 1, 0, budget).unwrap(), 1);
    assert_eq!(budget.used(), 4 * 48, "one charge for each node that it met");
    let no_room = &mut ScanBudget::new(&mut used, 47, None);
    assert_eq!(descend(&ro, db, &q, 0, 2, no_room).unwrap_err().code, ErrorCode::ResourceLimit);
    let stop = std::sync::atomic::AtomicBool::new(true);
    let cancelled = &mut ScanBudget::new(&mut used, usize::MAX, Some(&stop));
    assert_eq!(descend(&ro, db, &q, 0, 2, cancelled).unwrap_err().code, ErrorCode::Cancelled);
}

/// The limit counts entities, and only those that the filter lets through.
#[test]
fn a_shared_node_lists_the_entities_that_a_filter_allows() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut w = store.begin_write().unwrap();
    let db = w.open_subdb("graph", DbFlags::DEFAULT).unwrap();
    for (node, entity, chunk) in [(7, 1, 0), (7, 2, 0), (7, 2, 1), (7, 3, 4), (7, 4, 0), (7, 4, 2), (8, 2, 9)] {
        w.put(db, &member_key(node, EntityKey(entity), chunk), &[]).unwrap();
    }
    let list = |allowed: Option<[u64; 2]>, limit, best_chunk_per_entity| {
        let allowed = allowed.map(|keys| keys.into_iter().map(EntityKey).collect());
        let budget = &mut ScanBudget::unbounded();
        let found = list_members(&w, db, 7, limit, allowed.as_ref(), best_chunk_per_entity, budget).unwrap();
        found.into_iter().map(|(entity, chunk)| (entity.0, chunk)).collect::<Vec<_>>()
    };
    assert_eq!(list(Some([2, 4]), 9, true), [(2, 0), (2, 1), (4, 0), (4, 2)]);
    assert_eq!(list(Some([3, 4]), 1, true), [(3, 4)]);
    assert_eq!(list(Some([2, 4]), 3, false), [(2, 0), (2, 1), (4, 0)]);
    assert_eq!(list(None, 2, true), [(1, 0), (2, 0), (2, 1)]);

    let most = MAX_CLOSE_CHUNKS as u32;
    for (entity, chunk) in (0..most + 9).map(|chunk| (1, chunk)).chain([(2, 0)]) {
        w.put(db, &member_key(9, EntityKey(entity), chunk), &[]).unwrap();
    }
    let found = list_members(&w, db, 9, 2, None, true, &mut ScanBudget::unbounded()).unwrap();
    let first = (0..=most).map(|chunk| (EntityKey(1), chunk));
    assert_eq!(found, first.chain([(EntityKey(2), 0)]).collect::<Vec<_>>());
}

/// Dead nodes make a search look at more vectors, but no more than 128 of those it finds are compared exactly.
#[test]
fn a_search_compares_a_bounded_number_of_vectors_exactly() {
    let vectors: Vec<_> =
        (0..1000u32).map(|i| (EntityKey(u64::from(i) + 1), 0, [1.0, i as f32 * 1e-3, 0.0, 0.0], i % 5 == 0)).collect();
    let store = SimKvStore::new(SimKvConfig::default());
    let (dbs, def, db) = write_chain(&store, &vectors);
    let ro = store.begin_read().unwrap();
    assert_eq!(compute_filtered_ann_params(200, 800, None, 64).0, 144, "the vectors that the search looks for");
    for best_chunk_per_entity in [true, false] {
        let spy = ScanSpy::new(&ro, db);
        let opts = SearchNearOpts { top_k: 5, candidates: None, best_chunk_per_entity };
        let hits = search_near(&spy, &dbs, &def, db, &[1.0, 0.0, 0.0, 0.0], opts).unwrap();
        assert_eq!(hits.iter().map(|hit| hit.key.0).collect::<Vec<_>>(), [1, 6, 11, 16, 21]);
        assert_eq!(spy.exact.get(), 128, "{best_chunk_per_entity}");
    }
}

/// Between the query and what it asks for lie more nodes than a search visits: entities that the filter rejects,
/// destroyed ones, or the chunks of one entity.
#[test]
fn a_search_finds_what_lies_beyond_a_crowd_it_can_not_return() {
    let near = |i: u32| [1.0, i as f32 * 1e-5, 0.0, 0.0];
    let far = |i: u32| [0.2, 1.0, i as f32 * 1e-4, 0.0];
    let entity = |i: u32| EntityKey(u64::from(i) + 1);
    let filter: FxHashSet<EntityKey> = (6000..12_000).map(entity).collect();
    let cases = [
        ("rejected", 6000, 6000, Some(&filter), true, false),
        ("destroyed", 9000, 900, None, false, false),
        ("one entity", 4500, 500, None, true, true),
    ];
    for (crowd, size, others, candidates, live, one_entity) in cases {
        let mut vectors: Vec<_> = (0..size)
            .map(|i| if one_entity { (entity(0), i, near(i), live) } else { (entity(i), 0, near(i), live) })
            .collect();
        vectors.extend((size..size + others).map(|i| (entity(i), 0, far(i - size), true)));
        let store = SimKvStore::new(SimKvConfig::default());
        let (dbs, def, db) = write_chain(&store, &vectors);
        let ro = store.begin_read().unwrap();
        let opts = SearchNearOpts { top_k: 10, candidates, best_chunk_per_entity: true };
        let hits = search_near(&ro, &dbs, &def, db, &[1.0, 0.0, 0.0, 0.0], opts).unwrap();
        let found: Vec<EntityKey> = hits.iter().map(|hit| hit.key).collect();
        let nearest: Vec<EntityKey> =
            one_entity.then(|| entity(0)).into_iter().chain((size..).map(entity)).take(10).collect();
        assert_eq!(found, nearest, "{crowd}");
    }
}

/// A search that takes the graph's word for what is near does not find a vector that no node links to. One that compares
/// every vector does.
#[test]
fn a_search_compares_every_vector_only_if_that_is_faster() {
    const HIDDEN: EntityKey = EntityKey(1 << 40);
    let entity = |i: u32| EntityKey(u64::from(i) + 1);
    // Each case has nodes, chunks for each entity, every how manieth entity is deleted or passes the filter, how many
    // pass that have no vector, and whether the search compares all.
    let cases = [
        ("no filter", 6_000, 1, None, None, 0, false),
        ("a fifth deleted", 6_000, 1, Some(5), None, 0, false),
        ("half pass", 12_000, 1, None, Some(2), 0, false),
        ("half pass, with few of them", 10_000, 1, None, Some(2), 0, true),
        ("a third pass", 12_000, 1, None, Some(3), 0, true),
        ("half of the entities pass, with three chunks each", 12_600, 3, None, Some(2), 0, false),
        ("half pass, among many without a vector", 4_000, 1, None, Some(2), 50_000, true),
    ];
    for (case, nodes, chunks, deleted, passes, without, compares) in cases {
        let every = |nth: Option<u32>, i: u32| nth.is_some_and(|nth| (i / chunks).is_multiple_of(nth));
        let vectors: Vec<_> = (0..nodes)
            .map(|i| (entity(i / chunks), i % chunks, [1.0, 1.0 + i as f32 * 1e-3, 0.0, 0.0], !every(deleted, i)))
            .collect();
        let store = SimKvStore::new(SimKvConfig::default());
        let (dbs, def, db) = write_chain(&store, &vectors);
        let mut w = store.begin_write().unwrap();
        let query = [1.0, 0.0, 0.0, 0.0];
        w.put(db, &live_map_key(HIDDEN, 0), &LiveMapping::new(1, None).encode()).unwrap();
        w.put(dbs.embeddings, &primary_emb_key(def.id, HIDDEN, 0), &encode_primary_emb(1, &query)).unwrap();
        w.commit().unwrap();
        let passing = (0..nodes).filter(|&i| every(passes, i)).map(|i| entity(i / chunks));
        let allowed: Option<FxHashSet<EntityKey>> =
            passes.map(|_| passing.chain([HIDDEN]).chain((nodes..nodes + without).map(entity)).collect());
        let ro = store.begin_read().unwrap();
        let opts = SearchNearOpts { top_k: 10, candidates: allowed.as_ref(), best_chunk_per_entity: true };
        let hits = search_near(&ro, &dbs, &def, db, &query, opts).unwrap();
        let wanted = (0..nodes)
            .step_by(chunks as usize)
            .filter(|&i| !every(deleted, i) && (passes.is_none() || every(passes, i)));
        let nearest: Vec<_> =
            compares.then_some(HIDDEN).into_iter().chain(wanted.map(|i| entity(i / chunks))).take(10).collect();
        assert_eq!(hits.iter().map(|hit| hit.key).collect::<Vec<_>>(), nearest, "{case}");
    }
}

#[test]
fn the_vectors_of_a_filter_are_counted_from_a_few_of_its_entities() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut w = store.begin_write().unwrap();
    let db = w.open_subdb("graph", DbFlags::DEFAULT).unwrap();
    let mut chunks = |entity: u64, count: u32| {
        for chunk in 0..count {
            w.put(db, &live_map_key(EntityKey(entity), chunk), &LiveMapping::new(1, None).encode()).unwrap();
        }
    };
    (1..=100).for_each(|entity| chunks(entity, 3));
    (201..=300).for_each(|entity| chunks(entity, 1));
    chunks(1000, 5000);
    chunks(1001, 5000);
    // The first that is looked at has far more than the others.
    let uneven: FxHashSet<_> = (20_001..=20_100).map(EntityKey).collect();
    chunks(uneven.iter().next().unwrap().0, 64);
    let count = |allowed: &mut dyn Iterator<Item = u64>| vectors_of(&w, db, &allowed.map(EntityKey).collect()).unwrap();
    assert_eq!(count(&mut (1..=100)), 300);
    assert_eq!(count(&mut (1..=10)), 30);
    assert_eq!(count(&mut (101..=300)).cmp(&200), std::cmp::Ordering::Less, "half of them have none");
    assert_eq!(count(&mut (101..=200)), 0);
    assert_eq!(count(&mut std::iter::empty()), 0);
    assert_eq!(count(&mut std::iter::once(1000)), 1024, "and reads no more than that");
    assert_eq!(count(&mut (1000..=1001)), 2048, "nor of a second entity");
    assert_eq!(vectors_of(&w, db, &uneven).unwrap(), 200, "judged by 32 entities at least");
    let rare = count(&mut (2000..12_000).chain(1..=100));
    assert!((100..900).contains(&rare), "one entity in a hundred has three vectors, 300 in all: {rare}");
}

/// A search that leaves a node out has not seen what is behind it, however many hits it has.
#[test]
fn a_search_gives_up_only_if_its_limit_leaves_a_node_out() {
    let store = SimKvStore::new(SimKvConfig::default());
    // Every node is nearer than the one before, so a search would go on to the last one.
    let vectors: Vec<_> = (0..400).map(|i| (EntityKey(i + 1), 0, [i as f32, 400.0, 0.0, 0.0], true)).collect();
    let (_, _, db) = write_chain(&store, &vectors);
    let ro = store.begin_read().unwrap();
    let q = PreparedQuery::new(&[1.0, 0.0, 0.0, 0.0]);
    let mut budget = ScanBudget::unbounded();
    let mut search = |ef, max_visits| {
        search_layer_beam_filtered_with_caps(&ro, db, &q, 0, ef, max_visits, 0, 0, None, true, false, &mut budget)
            .unwrap()
    };
    for (ef, max_visits, hits, gave_up) in
        [(4, 60, 4, true), (100, 60, 60, true), (4, 399, 4, true), (4, 400, 4, false), (500, 500, 400, false)]
    {
        let beam = search(ef, max_visits);
        assert_eq!((beam.hits.len(), beam.gave_up), (hits, gave_up), "{ef} of {max_visits}");
    }
}

/// Of the chunks of an entity, those that quantization can't tell from its hit are compared exactly too.
#[test]
fn close_chunks_are_kept_next_to_the_hit_of_their_entity() {
    let mut hits = BeamHits::new(2, true);
    let mut budget = ScanBudget::unbounded();
    let mut admit = |entity, chunk, dist, error| {
        hits.admit(BeamHit { dist, entity: EntityKey(entity), chunk, error }, &mut budget).unwrap();
    };
    admit(1, 0, 0.50, 0.01);
    admit(1, 1, 0.10, 0.01); // the hit; chunk 0 is far behind it
    admit(1, 2, 0.12, 0.01); // may be as near
    admit(1, 3, 0.13, 0.01); // may not
    admit(2, 0, 0.30, 0.01);
    admit(2, 1, 0.29, 0.01); // the hit, and chunk 0 may be as near
    admit(3, 0, 0.60, 0.50); // no room for a third entity
    admit(3, 1, 0.61, 0.50);
    let close: Vec<_> = hits.close_chunks().into_iter().map(|(ek, chunk, _)| (ek.0, chunk)).collect();
    assert_eq!(close, [(1, 2), (2, 0)]);
    assert_eq!(hits.into_sorted().iter().map(|h| (h.0.0, h.1)).collect::<Vec<_>>(), [(1, 1), (2, 1)]);

    let mut hits = BeamHits::new(1, true);
    let mut used = 0;
    let mut budget = ScanBudget::new(&mut used, usize::MAX, None);
    for chunk in 0..100 {
        hits.admit(BeamHit { dist: 0.1, entity: EntityKey(1), chunk, error: 0.0 }, &mut budget).unwrap();
    }
    assert_eq!(budget.used(), 99 * 2 * size_of::<BeamHit>(), "a list that doubles has room for twice what it holds");
    let close: Vec<u32> = hits.close_chunks().into_iter().map(|c| c.1).collect();
    assert_eq!(close, (1..=MAX_CLOSE_CHUNKS as u32).collect::<Vec<_>>(), "the nearest ones, up to the limit");
}
