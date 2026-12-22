//! Phase 1.1: Randomized Watch Read-Set Soundness Oracle (`LiveQueryHub` vs `ForceUnoptimizedScan`).
//!
//! For every randomized seed and mutation step (Create, Patch, Delete, Trash, Restore, Link, Unlink,
//! Null/missing transitions, `Int`/`Float` ties, and `> 448 B` `TAG_LONG` strings), asserts:
//! **ZERO FALSE NEGATIVES** — if the ground-truth `ForceUnoptimizedScan` result changed across a commit,
//! `LiveQueryHub` MUST have marked the watch dirty and rerunning MUST converge to the exact new result!

use std::collections::BTreeMap;
use std::sync::Arc;

use elmdb_engine::{
    Cardinality, Engine, EntityKey, FieldMask, RawEndpoint, RawField, RawFieldKind, RawIndex, RawIndexKind,
    RawRelation, RawSchema, RawType, lookup_ext_id_in_txn,
};
use elmdb_invalidation::{LiveQueryHub, WatchId, WatchPolicy, hash_result_128};
use elmdb_projections::{BuildPolicy, ProjectionRegistry};
use elmdb_query::{
    EdgeDir, ExecBudgets, ExecMode, FilterExpr, LogicalNode, LogicalPlan, OrderDir, OrderSpec, QueryEngine,
    QueryOutput, QueryResult, SourceSpec, TerminalSpec,
};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore, SimRng};
use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};

fn hash_query_output(out: &QueryOutput) -> Option<[u8; 16]> {
    let repr = format!("{:?}", out.result);
    Some(hash_result_128(repr.as_bytes()))
}

fn oracle_schema() -> RawSchema {
    let mut fields = BTreeMap::new();
    fields.insert("cat".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("score".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true });
    fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });

    let mut indexes = BTreeMap::new();
    indexes.insert(
        "idx_cat".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["cat".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_score".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["score".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "idx_cat_score".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["cat".into(), "score".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["title".into()],
                preview_field: Some(("title".into(), 64)),
            },
        },
    );
    indexes.insert(
        "ord_title".into(),
        RawIndex { kind: RawIndexKind::Order { field: "title".into(), locale: "en".into(), store_ext_id: true } },
    );
    indexes.insert("trig_title".into(), RawIndex { kind: RawIndexKind::Trigram { fields: vec!["title".into()] } });

    let mut types = BTreeMap::new();
    types.insert("Doc".into(), RawType { fields, indexes, ..Default::default() });

    let mut relations = BTreeMap::new();
    relations.insert(
        "cites".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "Doc".into(), target: "Doc".into() }],
            declared_by: None,
        },
    );
    RawSchema { types, relations }
}

fn long_str(idx: usize) -> String {
    format!("long_watch_{idx:02}_{}", "w".repeat(480))
}

fn rand_cat(rng: &mut SimRng) -> CanonicalValue {
    match rng.gen_range(6) {
        0 => CanonicalValue::String("a".into()),
        1 => CanonicalValue::String("b".into()),
        2 => CanonicalValue::String("c".into()),
        3 => CanonicalValue::String(long_str(0)),
        4 => CanonicalValue::Null,
        _ => CanonicalValue::String("d".into()),
    }
}

fn rand_score(rng: &mut SimRng) -> CanonicalValue {
    match rng.gen_range(8) {
        0 => CanonicalValue::Int(0),
        1 => CanonicalValue::Float(-0.0),
        2 => CanonicalValue::Int(10),
        3 => CanonicalValue::Float(10.0),
        4 => CanonicalValue::Int(25),
        5 => CanonicalValue::Int(50),
        6 => CanonicalValue::Null,
        _ => CanonicalValue::Int(rng.gen_range(60) as i64),
    }
}

fn rand_title(rng: &mut SimRng) -> CanonicalValue {
    match rng.gen_range(6) {
        0 => CanonicalValue::String("alpha rust watch".into()),
        1 => CanonicalValue::String("Beta LMDB query".into()),
        2 => CanonicalValue::String("gamma prefix item".into()),
        3 => CanonicalValue::String(long_str(1)),
        4 => CanonicalValue::Null,
        _ => CanonicalValue::String("delta notes".into()),
    }
}

fn results_equal(a: &QueryResult, b: &QueryResult) -> bool {
    match (a, b) {
        (QueryResult::Sum(x), QueryResult::Sum(y)) => (x - y).abs() <= 1e-9 || (x.is_nan() && y.is_nan()),
        _ => a == b,
    }
}

#[test]
fn randomized_watch_soundness_oracle_zero_false_negatives() {
    let seeds: u64 = std::env::var("ELMDB_WATCH_ORACLE_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(100);

    for seed in 0..seeds {
        let mut rng = SimRng::seeded(0x0ACE_0000_0000_0001u64.wrapping_add(seed.wrapping_mul(0x517C_C1B7_2722_0A95)));
        let store = SimKvStore::new(SimKvConfig::default());
        let clock = SimClock::default();
        let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
        let engine = Engine::open_with_options(store, clock, registry as _, false).expect("open engine");
        engine.set_schema(&oracle_schema()).expect("set schema");

        // Seed initial entities so HasLink target keys and updates have real targets.
        let mut live_ids: Vec<(String, EntityKey)> = Vec::new();
        let mut init_ops = Vec::new();
        for i in 0..12 {
            let eid = format!("d-{i:03}");
            init_ops.push(WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(eid),
                fields: vec![
                    ("cat".into(), rand_cat(&mut rng)),
                    ("score".into(), rand_score(&mut rng)),
                    ("title".into(), rand_title(&mut rng)),
                ],
            });
        }
        let outcome = engine.execute_batch(&init_ops).expect("init docs");
        engine
            .with_read_pinned(|ro, _| {
                let dbs = engine.dbs();
                for eid in &outcome.created_ids {
                    let ek = lookup_ext_id_in_txn(ro, &dbs, eid)?.expect("created");
                    live_ids.push((eid.clone(), ek));
                }
                Ok(())
            })
            .expect("read pinned");

        let schema = engine.schema();
        let td = schema.type_by_name("Doc").unwrap();
        let tid = td.id;
        let f_cat = td.field_by_name("cat").unwrap().id;
        let f_score = td.field_by_name("score").unwrap().id;
        let f_title = td.field_by_name("title").unwrap().id;
        let r_cites = schema.relation_by_name("cites").unwrap().id;

        let target_key = live_ids[0].1;
        let mut score_mask = FieldMask::empty();
        score_mask.insert(f_score);

        // Register 6 diverse plans exercising every tier of invalidation (IndexedEq, SubDbRange,
        // Order index, Trigram index, EdgeAdj, PointEntity, Count pushdown, Top-K Limit).
        let plans = vec![
            // 1. Single-field IndexedEq + Count pushdown
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    expr: FilterExpr::Eq(f_cat, CanonicalValue::String("a".into())),
                }),
                terminal: TerminalSpec::Count,
            }),
            // 2. Compound Eq + Range + Rows(projected)
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    expr: FilterExpr::And(vec![
                        FilterExpr::Eq(f_cat, CanonicalValue::String("b".into())),
                        FilterExpr::Range {
                            field: f_score,
                            low: Some((CanonicalValue::Int(10), true)),
                            high: Some((CanonicalValue::Int(50), true)),
                        },
                    ]),
                }),
                terminal: TerminalSpec::Rows { fields: Some(score_mask.clone()), preview_fields: Default::default() },
            }),
            // 3. ICU Order index + Limit(4)
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    order: OrderSpec::Field { field: f_title, dir: OrderDir::Asc, locale: Some("en".into()) },
                    after: None,
                    limit: Some(4),
                }),
                terminal: TerminalSpec::Ids,
            }),
            // 4. Trigram Contains + Exists
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    expr: FilterExpr::Contains(f_title, "lmdb".into()),
                }),
                terminal: TerminalSpec::Exists,
            }),
            // 5. HasLink driven from target + GroupBy counts
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    expr: FilterExpr::HasLink { rel_kinds: vec![r_cites], dir: EdgeDir::Out, target: Some(target_key) },
                }),
                terminal: TerminalSpec::GroupBy { field: f_cat, counts_only: true },
            }),
            // 6. Value index Order + Limit(3) + TAG_LONG / Null sensitivity
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    order: OrderSpec::Field { field: f_score, dir: OrderDir::Desc, locale: None },
                    after: None,
                    limit: Some(3),
                }),
                terminal: TerminalSpec::Ids,
            }),
            // 7. Value index Order Asc + Limit(3) + Covering projected Rows (Top-K watermark on covering path)
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    order: OrderSpec::Field { field: f_score, dir: OrderDir::Asc, locale: None },
                    after: None,
                    limit: Some(3),
                }),
                terminal: TerminalSpec::Rows { fields: Some(score_mask.clone()), preview_fields: Default::default() },
            }),
            // 8. Value index Order Desc on string `cat` + Limit(4) + unprojected Rows (TAG_LONG + Null + non-order fields)
            LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                    order: OrderSpec::Field { field: f_cat, dir: OrderDir::Desc, locale: None },
                    after: None,
                    limit: Some(4),
                }),
                terminal: TerminalSpec::Rows { fields: None, preview_fields: Default::default() },
            }),
        ];

        let qe = QueryEngine::new(32);
        let hub = LiveQueryHub::from_engine(&engine, 64).expect("hub");
        let mut watches: Vec<(WatchId, LogicalPlan, QueryResult)> = Vec::new();
        let mut now_ms = 100u64;

        for plan in plans {
            let (wid, init_out) = hub
                .register_query_watch(
                    &engine,
                    &qe,
                    &plan,
                    ExecBudgets::default(),
                    WatchPolicy::default(),
                    now_ms,
                    1,
                    hash_query_output,
                )
                .expect("register watch");
            let ground = qe
                .execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                .expect("ground truth");
            assert!(
                results_equal(&init_out.result, &ground.result),
                "seed={seed} initial watch result disagreed with ForceUnoptimizedScan"
            );
            watches.push((wid, plan, ground.result));
        }

        let mut next_id = live_ids.len();
        let mut trashed: Vec<String> = Vec::new();

        for step in 0..14 {
            now_ms += 100;
            let ops: Vec<WireOp> = match rng.gen_range(7) {
                0 => {
                    let eid = format!("d-{next_id:03}");
                    next_id += 1;
                    vec![WireOp::Create {
                        type_name: "Doc".into(),
                        external_id: Some(eid),
                        fields: vec![
                            ("cat".into(), rand_cat(&mut rng)),
                            ("score".into(), rand_score(&mut rng)),
                            ("title".into(), rand_title(&mut rng)),
                        ],
                    }]
                }
                1 if !live_ids.is_empty() => {
                    let eid = live_ids[rng.gen_range(live_ids.len())].0.clone();
                    let mut set = Vec::new();
                    let mut unset = Vec::new();
                    if rng.gen_bool(1, 2) {
                        set.push(("cat".into(), rand_cat(&mut rng)));
                    } else if rng.gen_bool(1, 3) {
                        unset.push("cat".into());
                    }
                    if rng.gen_bool(1, 2) {
                        set.push(("score".into(), rand_score(&mut rng)));
                    }
                    if rng.gen_bool(1, 2) {
                        set.push(("title".into(), rand_title(&mut rng)));
                    }
                    let mut batch = Vec::new();
                    if !set.is_empty() {
                        batch.push(WireOp::Patch { target: EntityTarget::ExternalId(eid.clone()), fields: set });
                    }
                    if !unset.is_empty() {
                        batch.push(WireOp::Unset { target: EntityTarget::ExternalId(eid), fields: unset });
                    }
                    if batch.is_empty() {
                        continue;
                    }
                    batch
                }
                2 if live_ids.len() > 2 => {
                    let idx = 1 + rng.gen_range(live_ids.len() - 1);
                    let (eid, _) = live_ids.remove(idx);
                    trashed.push(eid.clone());
                    vec![WireOp::Trash { target: EntityTarget::ExternalId(eid) }]
                }
                3 if !trashed.is_empty() => {
                    let eid = trashed.pop().unwrap();
                    vec![WireOp::Restore { target: EntityTarget::ExternalId(eid) }]
                }
                4 if live_ids.len() > 3 => {
                    let idx = 1 + rng.gen_range(live_ids.len() - 1);
                    let (eid, _) = live_ids.remove(idx);
                    vec![WireOp::Destroy { target: EntityTarget::ExternalId(eid) }]
                }
                5 if !live_ids.is_empty() => {
                    let s = live_ids[rng.gen_range(live_ids.len())].0.clone();
                    let t = live_ids[0].0.clone();
                    vec![WireOp::Link {
                        source: EntityTarget::ExternalId(s),
                        rel_kind: "cites".into(),
                        target: EntityTarget::ExternalId(t),
                        weight: None,
                        info: None,
                    }]
                }
                _ if !live_ids.is_empty() => {
                    let s = live_ids[rng.gen_range(live_ids.len())].0.clone();
                    let t = live_ids[0].0.clone();
                    vec![WireOp::Unlink {
                        source: EntityTarget::ExternalId(s),
                        rel_kind: Some("cites".into()),
                        target: Some(EntityTarget::ExternalId(t)),
                    }]
                }
                _ => continue,
            };

            let outcome = match engine.execute_batch(&ops) {
                Ok(o) => o,
                Err(_) => continue,
            };
            if !outcome.created_ids.is_empty() {
                engine
                    .with_read_pinned(|ro, _| {
                        let dbs = engine.dbs();
                        for eid in &outcome.created_ids {
                            if let Some(ek) = lookup_ext_id_in_txn(ro, &dbs, eid)? {
                                live_ids.push((eid.clone(), ek));
                            }
                        }
                        Ok(())
                    })
                    .expect("read pinned");
            }
            if let Some(summary) = outcome.summary.as_ref() {
                let cur_schema = engine.schema();
                hub.notify_commit(&cur_schema, summary, now_ms);
            }

            let tick = hub.tick(now_ms + 10_000);
            for (wid, plan, prev_ground) in &mut watches {
                let new_ground = qe
                    .execute_with_mode(&engine, plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan)
                    .expect("new ground truth");
                let changed = !results_equal(prev_ground, &new_ground.result);
                if changed {
                    assert!(
                        tick.due_ids.contains(wid),
                        "FALSE NEGATIVE! seed={seed} step={step} watch={wid:?} result changed from {prev_ground:?} to {:?} without invalidation!\nplan={plan:#?}",
                        new_ground.result
                    );
                }
                if tick.due_ids.contains(wid) {
                    let (rerun_out, _) = hub
                        .rerun_query_watch(
                            *wid,
                            &engine,
                            &qe,
                            plan,
                            ExecBudgets::default(),
                            now_ms + 10_000,
                            1,
                            hash_query_output,
                        )
                        .expect("rerun");
                    assert!(
                        results_equal(&rerun_out.result, &new_ground.result),
                        "seed={seed} step={step} watch rerun diverged from ForceUnoptimizedScan"
                    );
                }
                *prev_ground = new_ground.result;
            }
        }
    }
}

#[test]
fn stage3c_hardwood_watch_soundness_covering_and_preview() {
    use elmdb_hardwood::HardwoodKvStore;
    use elmdb_storage::SystemClock;

    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open_with_options(dir.path(), false, None, true, None).expect("open hardwood");
    let registry = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_options(store, SystemClock::new(), registry as _, false).expect("open engine");
    engine.set_schema(&oracle_schema()).expect("set schema");

    let mut rng = SimRng::seeded(0x3C_0000_0000_7777);
    let mut init_ops = Vec::new();
    for i in 0..10 {
        init_ops.push(WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("hd-{i:02}")),
            fields: vec![
                ("cat".into(), rand_cat(&mut rng)),
                ("score".into(), rand_score(&mut rng)),
                ("title".into(), rand_title(&mut rng)),
            ],
        });
    }
    engine.execute_batch(&init_ops).expect("seed");

    let schema = engine.schema();
    let td = schema.type_by_name("Doc").unwrap();
    let f_cat = td.field_by_name("cat").unwrap().id;
    let f_score = td.field_by_name("score").unwrap().id;
    let f_title = td.field_by_name("title").unwrap().id;
    let mut fm = FieldMask::empty();
    fm.insert(f_cat);
    fm.insert(f_score);
    fm.insert(f_title);
    let mut previews = BTreeMap::new();
    previews.insert(f_title, 48u16);

    let plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: td.id, include_trashed: false })),
                expr: FilterExpr::Eq(f_cat, CanonicalValue::String("a".into())),
            }),
            order: OrderSpec::Field { field: f_score, dir: OrderDir::Asc, locale: None },
            after: None,
            limit: Some(5),
        }),
        terminal: TerminalSpec::Rows { fields: Some(fm), preview_fields: previews },
    });

    let qe = QueryEngine::new(8);
    let hub = LiveQueryHub::from_engine(&engine, 64).expect("hub");
    let policy = WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..WatchPolicy::default() };
    let (wid, init_out) = hub
        .register_query_watch(&engine, &qe, &plan, ExecBudgets::default(), policy, 1000, 1, hash_query_output)
        .unwrap();
    let mut prev_ground =
        qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap().result;
    assert!(results_equal(&init_out.result, &prev_ground));

    for step in 0..30u64 {
        let now_ms = 2000 + step * 100;
        let eid = format!("hd-{:02}", rng.gen_range(10));
        let ops = match rng.gen_range(3) {
            0 => vec![WireOp::Patch {
                target: EntityTarget::ExternalId(eid),
                fields: vec![("title".into(), rand_title(&mut rng))],
            }],
            1 => vec![WireOp::Patch {
                target: EntityTarget::ExternalId(eid),
                fields: vec![("cat".into(), rand_cat(&mut rng)), ("score".into(), rand_score(&mut rng))],
            }],
            _ => vec![WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("hd-new-{step}")),
                fields: vec![
                    ("cat".into(), rand_cat(&mut rng)),
                    ("score".into(), rand_score(&mut rng)),
                    ("title".into(), rand_title(&mut rng)),
                ],
            }],
        };
        let outcome = match engine.execute_batch(&ops) {
            Ok(o) => o,
            Err(_) => continue,
        };
        if let Some(summary) = outcome.summary.as_ref() {
            let cur_schema = engine.schema();
            hub.notify_commit(&cur_schema, summary, now_ms);
        }
        let tick = hub.tick(now_ms + 10_000);
        let new_ground =
            qe.execute_with_mode(&engine, &plan, ExecBudgets::default(), ExecMode::ForceUnoptimizedScan).unwrap();
        if !results_equal(&prev_ground, &new_ground.result) {
            assert!(tick.due_ids.contains(&wid), "Hardwood covering watch false negative at step {step}");
        }
        if tick.due_ids.contains(&wid) {
            let (rerun_out, _) = hub
                .rerun_query_watch(
                    wid,
                    &engine,
                    &qe,
                    &plan,
                    ExecBudgets::default(),
                    now_ms + 10_000,
                    1,
                    hash_query_output,
                )
                .unwrap();
            assert!(results_equal(&rerun_out.result, &new_ground.result));
        }
        prev_ground = new_ground.result;
    }
}
