use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use elmdb_engine::{
    BeforeCommitHook, Cardinality, Engine, OnDeletePolicy, RawEndpoint, RawField, RawFieldKind, RawRelation, RawSchema,
    RawType, TypeMask,
};
use elmdb_hardwood::HardwoodKvStore;
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{KvMut, KvStore, KvWrite};
use elmdb_wire::{CanonicalValue, CommitReturnFlags, ElmdbError, EntityTarget, ErrorCode, WireOp, encode_batch};
use tempfile::TempDir;

fn sample_schema() -> RawSchema {
    let mut types = BTreeMap::new();

    let mut project_fields = BTreeMap::new();
    project_fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    types.insert("Project".into(), RawType { fields: project_fields, additional_fields: false, ..RawType::default() });

    let mut task_fields = BTreeMap::new();
    task_fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    task_fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    task_fields.insert("priority".into(), RawField { kind: RawFieldKind::Number, optional: true, nullable: true });
    task_fields.insert(
        "projectRestrict".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Project".into()], on_delete: OnDeletePolicy::Restrict },
            optional: true,
            nullable: true,
        },
    );
    task_fields.insert(
        "projectSetNull".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Project".into()], on_delete: OnDeletePolicy::SetNull },
            optional: true,
            nullable: true,
        },
    );
    task_fields.insert(
        "projectDangling".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Project".into()], on_delete: OnDeletePolicy::AllowDangling },
            optional: true,
            nullable: true,
        },
    );
    types.insert("Task".into(), RawType { fields: task_fields, additional_fields: true, ..RawType::default() });

    let mut audit_fields = BTreeMap::new();
    audit_fields.insert("msg".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    types.insert("Audit".into(), RawType { fields: audit_fields, ..RawType::default() });

    let mut relations = BTreeMap::new();
    relations.insert(
        "DEPENDS_ON".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: true,
            weighted: true,
            endpoints: vec![RawEndpoint { source: "Task".into(), target: "Task".into() }],
            declared_by: Some("core".into()),
        },
    );
    relations.insert(
        "IN_PROJECT".into(),
        RawRelation {
            cardinality: Cardinality::ManyToOne,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "Task".into(), target: "Project".into() }],
            declared_by: Some("core".into()),
        },
    );

    RawSchema { types, relations }
}

/// Minimal pure-Rust reference oracle verifying primary entity + field + blob + trash state.
#[derive(Debug, Default, Clone)]
struct ReferenceOracle {
    rows: BTreeMap<String, (String, bool, BTreeMap<String, CanonicalValue>)>,
}

#[test]
fn dst_engine_matches_reference_oracle_across_crud_blobs_and_reboots() {
    for seed in 0..40 {
        engine_matches_reference_oracle(0xC0FF_EE42 + seed);
    }
}

fn engine_matches_reference_oracle(seed: u64) {
    let mut rng = SimRng::seeded(seed);
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_700_000_000_000);

    let mut engine = Engine::open(store.clone(), clock).unwrap();
    engine.set_schema(&sample_schema()).unwrap();
    engine.sync().unwrap();

    let mut oracle = ReferenceOracle::default();
    let mut ids: Vec<String> = Vec::new();
    // What there was after each commit that a crash may go back to.
    let mut history = vec![(store.last_txnid().unwrap(), oracle.clone(), ids.clone())];

    for step in 0..80usize {
        engine.clock().advance_ms(10);
        let choice = rng.gen_range(5);
        if ids.is_empty() || choice == 0 {
            // Create a Task (alternating inline vs >4 KiB spilled blob body).
            let body = if step % 3 == 0 { "B".repeat(5200 + (step % 500)) } else { format!("short body {step}") };
            let priority = if step % 2 == 0 {
                CanonicalValue::Int(step as i64)
            } else {
                CanonicalValue::float(step as f64 + 0.5).unwrap()
            };
            let out = engine
                .execute_batch(&[WireOp::Create {
                    type_name: "Task".into(),
                    external_id: None,
                    fields: vec![
                        ("title".into(), CanonicalValue::String(format!("T{step}"))),
                        ("body".into(), CanonicalValue::String(body.clone())),
                        ("priority".into(), priority.clone()),
                        ("extraTag".into(), CanonicalValue::Bool(step % 2 == 0)),
                    ],
                }])
                .unwrap();
            let id = out.created_ids[0].clone();
            let mut map = BTreeMap::new();
            map.insert("title".into(), CanonicalValue::String(format!("T{step}")));
            map.insert("body".into(), CanonicalValue::String(body));
            map.insert("priority".into(), priority);
            map.insert("extraTag".into(), CanonicalValue::Bool(step % 2 == 0));
            oracle.rows.insert(id.clone(), ("Task".into(), false, map));
            ids.push(id);
        } else if choice == 1 {
            // Patch a live Task (including shrinking a >4 KiB blob back inline or growing inline -> blob).
            let id = ids[rng.gen_range(ids.len())].clone();
            if let Some((_, trashed, map)) = oracle.rows.get_mut(&id)
                && !*trashed
            {
                let new_body = if step % 2 == 0 { "tiny".into() } else { "L".repeat(6000) };
                engine
                    .execute_batch(&[WireOp::Patch {
                        target: EntityTarget::ExternalId(id.clone()),
                        fields: vec![("body".into(), CanonicalValue::String(new_body.clone()))],
                    }])
                    .unwrap();
                map.insert("body".into(), CanonicalValue::String(new_body));
            }
        } else if choice == 2 {
            // Unset optional field.
            let id = ids[rng.gen_range(ids.len())].clone();
            if let Some((_, trashed, map)) = oracle.rows.get_mut(&id)
                && !*trashed
            {
                engine
                    .execute_batch(&[WireOp::Unset {
                        target: EntityTarget::ExternalId(id.clone()),
                        fields: vec!["body".into()],
                    }])
                    .unwrap();
                map.remove("body");
            }
        } else if choice == 3 {
            // Trash or Restore toggle.
            let id = ids[rng.gen_range(ids.len())].clone();
            if let Some((_, trashed, _)) = oracle.rows.get_mut(&id) {
                if *trashed {
                    engine.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId(id.clone()) }]).unwrap();
                    *trashed = false;
                } else {
                    engine.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId(id.clone()) }]).unwrap();
                    *trashed = true;
                }
            }
        } else {
            // Destroy.
            let idx = rng.gen_range(ids.len());
            let id = ids.remove(idx);
            engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId(id.clone()) }]).unwrap();
            oracle.rows.remove(&id);
        }

        history.push((store.last_txnid().unwrap(), oracle.clone(), ids.clone()));
        if rng.gen_range(6) == 0 {
            engine.sync().unwrap();
        }
        // Crash back to a commit since the last sync, reboot, and verify that the state is that of the commit.
        if rng.gen_range(8) == 0 {
            let kept = store.crash_power_loss_at_random(&mut rng);
            history.retain(|(seq, ..)| *seq <= kept);
            (_, oracle, ids) = history.last().unwrap().clone();
            engine = Engine::open(store.clone(), SimClock::new(1_700_000_000_000 + step as i64 * 10)).unwrap();
            let rows = engine.list_by_type("Task", true).unwrap();
            assert_eq!(rows.len(), oracle.rows.len(), "seed {seed} step {step}");
            for row in rows {
                let (ty, trashed, expected_fields) = oracle.rows.get(&row.id).unwrap();
                assert_eq!(&row.type_name, ty);
                assert_eq!(row.trashed, *trashed);
                assert_eq!(&row.fields, expected_fields);
            }
        }
    }
}

#[test]
fn referential_integrity_restrict_set_null_and_allow_dangling() {
    let tmp = TempDir::new().unwrap();
    let store = HardwoodKvStore::open(tmp.path(), false).unwrap();
    let engine = Engine::open(store, SimClock::default()).unwrap();
    engine.set_schema(&sample_schema()).unwrap();

    // Create 3 projects + 1 task referencing all 3 under different onDelete policies.
    let p_out = engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Project".into(),
                external_id: Some("Project-restrict".into()),
                fields: vec![("name".into(), CanonicalValue::String("R".into()))],
            },
            WireOp::Create {
                type_name: "Project".into(),
                external_id: Some("Project-setnull".into()),
                fields: vec![("name".into(), CanonicalValue::String("N".into()))],
            },
            WireOp::Create {
                type_name: "Project".into(),
                external_id: Some("Project-dangling".into()),
                fields: vec![("name".into(), CanonicalValue::String("D".into()))],
            },
        ])
        .unwrap();
    assert_eq!(p_out.created_ids.len(), 3);

    let t_out = engine
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-1".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("Check refs".into())),
                ("projectRestrict".into(), CanonicalValue::String("Project-restrict".into())),
                ("projectSetNull".into(), CanonicalValue::String("Project-setnull".into())),
                ("projectDangling".into(), CanonicalValue::String("Project-dangling".into())),
            ],
        }])
        .unwrap();
    assert_eq!(t_out.created_ids, vec!["Task-1"]);

    // 1. Destroying `Project-restrict` MUST fail with ErrorCode::Referenced!
    let err = engine
        .execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("Project-restrict".into()) }])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Referenced);
    assert!(engine.get_row("Project-restrict").unwrap().is_some());

    // 2. Destroying `Project-setnull` atomically nulls `Task-1.projectSetNull`!
    engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("Project-setnull".into()) }]).unwrap();
    let row = engine.get_row("Task-1").unwrap().unwrap();
    assert_eq!(row.fields.get("projectSetNull"), Some(&CanonicalValue::Null));

    // 3. Destroying `Project-dangling` atomically rewrites EntityRef -> DanglingRef("Project-dangling")
    //    so the external ID string is NEVER lost even after destroy!
    engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("Project-dangling".into()) }]).unwrap();
    let row = engine.get_row("Task-1").unwrap().unwrap();
    assert_eq!(row.fields.get("projectDangling"), Some(&CanonicalValue::String("Project-dangling".into())));
}

#[test]
fn intra_batch_slot_create_plus_link_and_graph_constraints() {
    let store = SimKvStore::default();
    let engine = Engine::open(store, SimClock::default()).unwrap();
    engine.set_schema(&sample_schema()).unwrap();

    // Single binary wire frame: create Project (slot 0), Task A (slot 1), Task B (slot 2),
    // link Task A -> Project (IN_PROJECT), link Task A -> Task B (DEPENDS_ON)!
    let frame = encode_batch(
        CommitReturnFlags::RESULTS,
        &[
            WireOp::Create {
                type_name: "Project".into(),
                external_id: Some("Project-alpha".into()),
                fields: vec![("name".into(), CanonicalValue::String("Alpha".into()))],
            },
            WireOp::Create {
                type_name: "Task".into(),
                external_id: Some("Task-a".into()),
                fields: vec![("title".into(), CanonicalValue::String("A".into()))],
            },
            WireOp::Create {
                type_name: "Task".into(),
                external_id: Some("Task-b".into()),
                fields: vec![("title".into(), CanonicalValue::String("B".into()))],
            },
            WireOp::Link {
                source: EntityTarget::BatchSlot(1),
                rel_kind: "IN_PROJECT".into(),
                target: EntityTarget::BatchSlot(0),
                weight: None,
                info: None,
            },
            WireOp::Link {
                source: EntityTarget::BatchSlot(1),
                rel_kind: "DEPENDS_ON".into(),
                target: EntityTarget::BatchSlot(2),
                weight: Some(2.5f64.to_bits()),
                info: None,
            },
        ],
    );
    let outcome = engine.execute_wire_batch(&frame).unwrap();
    assert_eq!(outcome.created_ids, vec!["Project-alpha", "Task-a", "Task-b"]);
    assert_eq!(engine.relations_out("Task-a", Some("IN_PROJECT")).unwrap().len(), 1);
    assert_eq!(engine.relations_out("Task-a", Some("DEPENDS_ON")).unwrap().len(), 1);

    // Acyclic enforcement: Task-b -> Task-a MUST fail with CycleDetected!
    let err = engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("Task-b".into()),
            rel_kind: "DEPENDS_ON".into(),
            target: EntityTarget::ExternalId("Task-a".into()),
            weight: None,
            info: None,
        }])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::CycleDetected);

    // ManyToOne enforcement: linking Task-a to a second Project MUST fail with CardinalityViolation!
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Project".into(),
            external_id: Some("Project-beta".into()),
            fields: vec![("name".into(), CanonicalValue::String("Beta".into()))],
        }])
        .unwrap();
    let err = engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("Task-a".into()),
            rel_kind: "IN_PROJECT".into(),
            target: EntityTarget::ExternalId("Project-beta".into()),
            weight: None,
            info: None,
        }])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::CardinalityViolation);
}

#[test]
fn schema_o1_renames_archived_types_and_commit_log() {
    let store = SimKvStore::default();
    let engine = Engine::open(store, SimClock::default()).unwrap();
    engine.set_schema(&sample_schema()).unwrap();

    let after_schema = engine.with_read_pinned(|ro, _| elmdb_engine::read_commit_seq(ro, &engine.dbs())).unwrap();
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-orig".into()),
            fields: vec![("title".into(), CanonicalValue::String("Hello".into()))],
        }])
        .unwrap();
    let data_summaries = engine.read_commit_summaries_since(after_schema).unwrap().expect("data summary available");
    assert_eq!(data_summaries.len(), 1);
    assert_eq!(data_summaries[0].touched_entities.as_ref().map(Vec::len), Some(1));

    // O(1) renameField: row immediately reads back under new name without rewriting rows!
    engine.rename_field("Task", "title", "headline").unwrap();
    let row = engine.get_row("Task-orig").unwrap().unwrap();
    assert_eq!(row.fields.get("headline"), Some(&CanonicalValue::String("Hello".into())));

    // O(1) renameType with default rewrite_ids = false keeps external ID "Task-orig" immutable!
    engine.rename_type("Task", "Todo", false).unwrap();
    let row = engine.get_row("Task-orig").unwrap().unwrap();
    assert_eq!(row.id, "Task-orig");
    assert_eq!(row.type_name, "Todo");

    // Removing "Todo" from schema archives it: rows stay readable, writes fail with TypeArchived!
    let mut reduced = sample_schema();
    reduced.types.remove("Task");
    reduced.relations.clear();
    engine.set_schema(&reduced).unwrap();
    assert_eq!(engine.list_by_type("Todo", true).unwrap().len(), 1);
    let err = engine
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("Task-orig".into()),
            fields: vec![("headline".into(), CanonicalValue::String("Denied".into()))],
        }])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeArchived);

    // Schema changes across the window fail strictly safe (`None`) so cross-process watchers perform full invalidation.
    assert!(engine.read_commit_summaries_since(0).unwrap().is_none());
}

#[test]
fn before_commit_hooks_see_writes_abort_atomically_and_enforce_cycle_limit() {
    let store = SimKvStore::default();
    let engine = Engine::open(store, SimClock::default()).unwrap();
    let schema = engine.set_schema(&sample_schema()).unwrap().0;
    let task_tid = schema.type_by_name("Task").unwrap().id;
    let audit_tid = schema.type_by_name("Audit").unwrap().id;

    // Hook 1: whenever Task changes, read the Task inside the write txn and create an Audit row.
    let mut wants_task = TypeMask::empty();
    wants_task.insert(task_tid);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&calls);
    let hook1 = engine.register_before_commit(BeforeCommitHook {
        wants: wants_task.clone(),
        callback: Arc::new(move |ctx| {
            calls_ref.fetch_add(1, Ordering::SeqCst);
            let tasks = ctx.list_by_type("Task", false)?;
            if tasks.iter().any(|t| t.fields.get("title") == Some(&CanonicalValue::String("FORBIDDEN".into()))) {
                return Err(ElmdbError::new(ErrorCode::HookAborted, "forbidden title"));
            }
            ctx.exec(&WireOp::Create {
                type_name: "Audit".into(),
                external_id: None,
                fields: vec![("msg".into(), CanonicalValue::String(format!("saw {} tasks", tasks.len())))],
            })?;
            Ok(())
        }),
    });

    // Creating a Task triggers hook1 once and commits both Task and Audit atomically.
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-ok".into()),
            fields: vec![("title".into(), CanonicalValue::String("Good".into()))],
        }])
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(engine.list_by_type("Audit", false).unwrap().len(), 1);

    // Creating a forbidden Task aborts atomically via native savepoint!
    let err = engine
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-bad".into()),
            fields: vec![("title".into(), CanonicalValue::String("FORBIDDEN".into()))],
        }])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::HookAborted);
    assert!(engine.get_row("Task-bad").unwrap().is_none());
    assert_eq!(engine.list_by_type("Audit", false).unwrap().len(), 1);

    // Register a second hook watching Audit that writes back to Task -> cycle MUST hit HookCycleLimit!
    let mut wants_audit = TypeMask::empty();
    wants_audit.insert(audit_tid);
    let _hook2 = engine.register_before_commit(BeforeCommitHook {
        wants: wants_audit,
        callback: Arc::new(move |ctx| {
            ctx.exec(&WireOp::Create {
                type_name: "Task".into(),
                external_id: None,
                fields: vec![("title".into(), CanonicalValue::String("Loop".into()))],
            })?;
            Ok(())
        }),
    });

    let err = engine
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-cycle".into()),
            fields: vec![("title".into(), CanonicalValue::String("Start".into()))],
        }])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::HookCycleLimit);
    assert!(engine.get_row("Task-cycle").unwrap().is_none());

    assert!(engine.unregister_before_commit(hook1));
}

#[test]
fn review_hardening_savepoint_delta_rollback_nested_proto_and_archived_purge() {
    // 1. Nested `__proto__` is rejected at `CanonicalValue::object` construction AND detected on raw `Object` by `contains_proto_key()`.
    assert_eq!(
        CanonicalValue::object(vec![("__proto__".into(), CanonicalValue::Int(1))]).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
    let nested = CanonicalValue::Object(vec![("__proto__".into(), CanonicalValue::Int(1))]);
    assert!(nested.contains_proto_key());

    // 2. Savepoint rollback inside `transact` must roll back BOTH the storage writes and the delta/hook accumulators!
    let store = SimKvStore::default();
    let engine = Engine::open(store, SimClock::default()).unwrap();
    let schema = engine.set_schema(&sample_schema()).unwrap().0;
    let task_tid = schema.type_by_name("Task").unwrap().id;

    let hook_fires = Arc::new(AtomicUsize::new(0));
    let fires_ref = Arc::clone(&hook_fires);
    let mut wants = TypeMask::empty();
    wants.insert(task_tid);
    engine.register_before_commit(BeforeCommitHook {
        wants,
        callback: Arc::new(move |_| {
            fires_ref.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    });

    engine
        .transact(|tx| {
            // Create a Project, then inside a failing savepoint create a Task -> Task rolls back!
            tx.exec(&WireOp::Create {
                type_name: "Project".into(),
                external_id: Some("Project-keep".into()),
                fields: vec![("name".into(), CanonicalValue::String("Keep".into()))],
            })?;
            let _: Result<(), _> = tx.savepoint(|sp| {
                sp.exec(&WireOp::Create {
                    type_name: "Task".into(),
                    external_id: Some("Task-rolledback".into()),
                    fields: vec![("title".into(), CanonicalValue::String("Gone".into()))],
                })?;
                Err(ElmdbError::new(ErrorCode::HookAborted, "rollback"))
            });
            Ok(())
        })
        .unwrap();

    // Hook watching Task MUST NOT have fired because Task creation was rolled back!
    assert_eq!(hook_fires.load(Ordering::SeqCst), 0);
    assert!(engine.get_row("Project-keep").unwrap().is_some());
    assert!(engine.get_row("Task-rolledback").unwrap().is_none());

    // 3. `get_field` resolves EntityRef to external ID string cleanly.
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-ref".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("Ref".into())),
                ("projectRestrict".into(), CanonicalValue::String("Project-keep".into())),
            ],
        }])
        .unwrap();
    assert_eq!(
        engine.get_field("Task-ref", "projectRestrict").unwrap(),
        Some(CanonicalValue::String("Project-keep".into()))
    );

    // 4. Duplicate parallel link on ManyToOne fails with RelationAlreadyExists.
    engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("Task-ref".into()),
            rel_kind: "IN_PROJECT".into(),
            target: EntityTarget::ExternalId("Project-keep".into()),
            weight: None,
            info: None,
        }])
        .unwrap();
    let dup = engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("Task-ref".into()),
            rel_kind: "IN_PROJECT".into(),
            target: EntityTarget::ExternalId("Project-keep".into()),
            weight: None,
            info: None,
        }])
        .unwrap_err();
    assert_eq!(dup.code, ErrorCode::RelationAlreadyExists);

    // 5. Archiving Task still lets us Destroy/purge archived Task-ref AND prevents renaming Audit -> Task!
    let mut reduced = sample_schema();
    reduced.types.remove("Task");
    reduced.relations.clear();
    engine.set_schema(&reduced).unwrap();
    assert_eq!(engine.rename_type("Audit", "Task", false).unwrap_err().code, ErrorCode::InvalidSchema);
    engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("Task-ref".into()) }]).unwrap();
    assert!(engine.get_row("Task-ref").unwrap().is_none());
}

#[test]
fn batch1_spilled_extra_patch_live_kind_change_refusal_and_ephemeral_delta_folding() {
    let store = SimKvStore::default();
    let engine = Engine::open(store, SimClock::default()).unwrap();
    let mut schema = sample_schema();
    schema.types.get_mut("Task").unwrap().additional_fields = true;
    engine.set_schema(&schema).unwrap();

    // P0-1: Updating an entity whose `extra` is already spilled (>4 KiB) MUST rewrite EXTRA_BLOB_FIELD_ID!
    let big_v1 = "a".repeat(5_000);
    let big_v2 = "b".repeat(5_200);
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-extra".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("Extra Test".into())),
                ("dyn_big".into(), CanonicalValue::String(big_v1)),
                ("dyn_flag".into(), CanonicalValue::Int(1)),
            ],
        }])
        .unwrap();

    engine
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("Task-extra".into()),
            fields: vec![
                ("dyn_big".into(), CanonicalValue::String(big_v2.clone())),
                ("dyn_flag".into(), CanonicalValue::Int(2)),
            ],
        }])
        .unwrap();
    let row = engine.get_row("Task-extra").unwrap().expect("row exists");
    assert_eq!(row.fields.get("dyn_big"), Some(&CanonicalValue::String(big_v2.clone())));
    assert_eq!(row.fields.get("dyn_flag"), Some(&CanonicalValue::Int(2)));

    // Unsetting one extra key while remaining spilled (>4 KiB) must also rewrite the extra blob.
    engine
        .execute_batch(&[WireOp::Unset {
            target: EntityTarget::ExternalId("Task-extra".into()),
            fields: vec!["dyn_flag".into()],
        }])
        .unwrap();
    let row2 = engine.get_row("Task-extra").unwrap().expect("row exists");
    assert_eq!(row2.fields.get("dyn_big"), Some(&CanonicalValue::String(big_v2)));
    assert_eq!(row2.fields.get("dyn_flag"), None);

    // P0-2: Incompatible kind change on an ACTIVE field MUST fail with InvalidSchema (not silently archive!).
    let mut bad_schema = schema.clone();
    bad_schema.types.get_mut("Task").unwrap().fields.get_mut("title").unwrap().kind = RawFieldKind::Integer;
    let err = engine.set_schema(&bad_schema).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSchema);

    // P0-2: Changing Ref.on_delete on an active Ref field preserves FieldId and loaded data!
    let mut relaxed = schema.clone();
    relaxed.types.get_mut("Task").unwrap().fields.get_mut("projectRestrict").unwrap().kind =
        RawFieldKind::Ref { to: vec!["Project".into()], on_delete: OnDeletePolicy::AllowDangling };
    engine.set_schema(&relaxed).unwrap();
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Project".into(),
                external_id: Some("Proj-1".into()),
                fields: vec![("name".into(), CanonicalValue::String("P1".into()))],
            },
            WireOp::Patch {
                target: EntityTarget::ExternalId("Task-extra".into()),
                fields: vec![("projectRestrict".into(), CanonicalValue::String("Proj-1".into()))],
            },
        ])
        .unwrap();
    // Tighten AllowDangling -> Restrict: field stays intact on same FieldId and Restrict enforces!
    engine.set_schema(&schema).unwrap();
    assert_eq!(
        engine.get_field("Task-extra", "projectRestrict").unwrap(),
        Some(CanonicalValue::String("Proj-1".into()))
    );
    let ref_err =
        engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("Proj-1".into()) }]).unwrap_err();
    assert_eq!(ref_err.code, ErrorCode::Referenced);

    // P1-6: Create-then-destroy and link-then-unlink in the same transaction fold into net no-op
    // (no phantom `(None, None)` delta in beforeCommit hooks and no tombstone!).
    let saw_hook = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let saw_hook_c = std::sync::Arc::clone(&saw_hook);
    let task_tid = engine.schema().type_by_name("Task").unwrap().id;
    let mut wants = elmdb_engine::TypeMask::empty();
    wants.insert(task_tid);
    engine.register_before_commit(BeforeCommitHook {
        wants,
        callback: Arc::new(move |ctx| {
            saw_hook_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            for d in ctx.entity_deltas() {
                assert!(d.before.is_some() || d.after.is_some(), "must never emit (None, None) entity delta");
            }
            for e in ctx.edge_deltas() {
                assert!(e.before.is_some() || e.after.is_some(), "must never emit (None, None) edge delta");
            }
            Ok(())
        }),
    });

    engine
        .transact(|ctx| {
            ctx.exec_batch_and_flush(&[
                WireOp::Create {
                    type_name: "Task".into(),
                    external_id: Some("Task-ephemeral".into()),
                    fields: vec![("title".into(), CanonicalValue::String("Temp".into()))],
                },
                WireOp::Link {
                    source: EntityTarget::BatchSlot(0),
                    rel_kind: "IN_PROJECT".into(),
                    target: EntityTarget::ExternalId("Proj-1".into()),
                    weight: None,
                    info: None,
                },
                WireOp::Unlink {
                    source: EntityTarget::BatchSlot(0),
                    rel_kind: Some("IN_PROJECT".into()),
                    target: Some(EntityTarget::ExternalId("Proj-1".into())),
                },
                WireOp::Destroy { target: EntityTarget::BatchSlot(0) },
            ])?;
            Ok(())
        })
        .unwrap();
    // Also verify mixed batch: ephemeral Task create+destroy + real Audit create MUST NOT spuriously fire Task hook!
    engine
        .transact(|ctx| {
            ctx.exec_batch_and_flush(&[
                WireOp::Create {
                    type_name: "Task".into(),
                    external_id: Some("Task-ephemeral-mixed".into()),
                    fields: vec![("title".into(), CanonicalValue::String("TempMixed".into()))],
                },
                WireOp::Destroy { target: EntityTarget::BatchSlot(0) },
                WireOp::Create {
                    type_name: "Audit".into(),
                    external_id: Some("Audit-real".into()),
                    fields: vec![("msg".into(), CanonicalValue::String("real audit".into()))],
                },
            ])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(saw_hook.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(engine.get_row("Task-ephemeral").unwrap().is_none());
    assert!(engine.get_row("Task-ephemeral-mixed").unwrap().is_none());
    assert!(engine.get_row("Audit-real").unwrap().is_some());
}

#[test]
fn batch_c_declared_over_extra_precedence_and_no_phantom_commit_seq() {
    use elmdb_engine::{read_commit_seq, read_raw_stored_row, read_stored_row};
    use elmdb_storage::KvRead;

    let store = SimKvStore::default();
    let engine = Engine::open(store, SimClock::default()).unwrap();
    let mut schema = sample_schema();
    schema.types.get_mut("Task").unwrap().additional_fields = true;
    engine.set_schema(&schema).unwrap();

    // 1. Create entities with dynamic `extra` entries matching future declared / renamed field names.
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Task".into(),
                external_id: Some("e-patch-only".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("T1".into())),
                    ("tag".into(), CanonicalValue::String("zombie_patch".into())),
                    ("keep_extra".into(), CanonicalValue::String("legit_extra".into())),
                ],
            },
            WireOp::Create {
                type_name: "Task".into(),
                external_id: Some("e-unset-only".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("T2".into())),
                    ("tag".into(), CanonicalValue::String("zombie_unset".into())),
                ],
            },
            WireOp::Create {
                type_name: "Task".into(),
                external_id: Some("e-rename".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("RealTitle".into())),
                    ("headline".into(), CanonicalValue::String("zombie_headline".into())),
                ],
            },
        ])
        .unwrap();

    // 2. Evolve schema: add optional declared field `tag` AND rename declared `title` -> `headline`.
    let mut evolved = schema.clone();
    evolved
        .types
        .get_mut("Task")
        .unwrap()
        .fields
        .insert("tag".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    engine.set_schema(&evolved).unwrap();
    // `e-rename` has a value of its own in both, so neither may hide the other.
    assert_eq!(engine.rename_field("Task", "title", "headline").unwrap_err().code, ErrorCode::ValidationFailed);
    engine
        .execute_batch(&[WireOp::Unset {
            target: EntityTarget::ExternalId("e-rename".into()),
            fields: vec!["headline".into()],
        }])
        .unwrap();
    engine.rename_field("Task", "title", "headline").unwrap();

    // C1: The new field `tag` adopted the values already stored under its name, on every read path.
    {
        let (ro, cur_schema) = engine.begin_read_pinned().unwrap();
        let dbs = engine.dbs();
        let k_ev = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "e-patch-only").unwrap().unwrap();
        for row in [
            read_stored_row(&ro, &cur_schema, &dbs, k_ev).unwrap().unwrap(),
            read_raw_stored_row(&ro, &cur_schema, &dbs, k_ev).unwrap().unwrap(),
        ] {
            assert_eq!(row.fields.get("tag"), Some(&CanonicalValue::String("zombie_patch".into())));
            assert_eq!(row.fields.get("headline"), Some(&CanonicalValue::String("T1".into())));
            assert_eq!(row.fields.get("keep_extra"), Some(&CanonicalValue::String("legit_extra".into())));
        }
    }
    assert_eq!(engine.get_field("e-patch-only", "tag").unwrap(), Some(CanonicalValue::String("zombie_patch".into())));
    assert_eq!(engine.get_field("e-rename", "headline").unwrap(), Some(CanonicalValue::String("RealTitle".into())));

    // C1: `Patch` on `e-patch-only` and `Unset` on `e-unset-only` leave no copy of the adopted value behind.
    engine
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("e-patch-only".into()),
                fields: vec![("tag".into(), CanonicalValue::String("declared_v1".into()))],
            },
            WireOp::Unset { target: EntityTarget::ExternalId("e-unset-only".into()), fields: vec!["tag".into()] },
        ])
        .unwrap();
    assert_eq!(
        engine.get_row("e-patch-only").unwrap().unwrap().fields.get("tag"),
        Some(&CanonicalValue::String("declared_v1".into()))
    );
    assert_eq!(engine.get_row("e-unset-only").unwrap().unwrap().fields.get("tag"), None);

    // Archive `tag` (removing it from active schema):
    // - `e-unset-only` has neither declared `tag` nor `extra["tag"]` -> `None` (the adopted value was moved, not copied)
    // - `e-patch-only` retains archived declared `tag = "declared_v1"`
    // - Patching `e-patch-only` with live `extra["tag"] = "extra_v2"` MUST beat archived declared `"declared_v1"`
    //   across `get_field`, `read_stored_row`, and `read_raw_stored_row` (`Active Declared > Extra > Archived Declared`)!
    let mut post_archive = schema.clone();
    let task_fields = &mut post_archive.types.get_mut("Task").unwrap().fields;
    let title_def = task_fields.remove("title").unwrap();
    task_fields.insert("headline".into(), title_def);
    engine.set_schema(&post_archive).unwrap();
    assert_eq!(
        engine.get_row("e-unset-only").unwrap().unwrap().fields.get("tag"),
        None,
        "Unset must leave no copy of the adopted value"
    );
    assert_eq!(
        engine.get_row("e-patch-only").unwrap().unwrap().fields.get("tag"),
        Some(&CanonicalValue::String("declared_v1".into())),
        "no copy of the adopted value may hide the archived declared one"
    );
    engine
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("e-patch-only".into()),
            fields: vec![("tag".into(), CanonicalValue::String("extra_v2".into()))],
        }])
        .unwrap();
    assert_eq!(engine.get_field("e-patch-only", "tag").unwrap(), Some(CanonicalValue::String("extra_v2".into())));
    {
        let (ro, cur_schema) = engine.begin_read_pinned().unwrap();
        let dbs = engine.dbs();
        let k_p = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "e-patch-only").unwrap().unwrap();
        for row in [
            read_stored_row(&ro, &cur_schema, &dbs, k_p).unwrap().unwrap(),
            read_raw_stored_row(&ro, &cur_schema, &dbs, k_p).unwrap().unwrap(),
        ] {
            assert_eq!(
                row.fields.get("tag"),
                Some(&CanonicalValue::String("extra_v2".into())),
                "live extra patched after archiving must beat stale archived declared field"
            );
        }
    }

    // C4: Empty `execute_batch(&[])` and read-only `Engine::transact` MUST NOT bump `commit_seq` or `txnid`!
    let (seq_before, txnid_before) = {
        let (ro, _) = engine.begin_read_pinned().unwrap();
        (read_commit_seq(&ro, &engine.dbs()).unwrap(), ro.txnid())
    };
    let empty_batch = engine.execute_batch(&[]).unwrap();
    assert_eq!(empty_batch.commit_seq, seq_before);
    assert_eq!(empty_batch.receipt.txnid, txnid_before);
    assert!(empty_batch.summary.is_none());

    let (val, tx_receipt) = engine.transact(|tx| Ok(tx.get_row("e-patch-only")?.is_some())).unwrap();
    assert!(val);
    assert_eq!(tx_receipt.txnid, txnid_before);

    let (seq_after, txnid_after) = {
        let (ro, _) = engine.begin_read_pinned().unwrap();
        (read_commit_seq(&ro, &engine.dbs()).unwrap(), ro.txnid())
    };
    assert_eq!(seq_after, seq_before, "empty batch and read-only transact must not bump commit_seq");
    assert_eq!(txnid_after, txnid_before, "empty batch and read-only transact must not commit a transaction");

    // P2-4: Raw write via `tx.txn_mut()` marks the transaction dirty automatically so it commits cleanly.
    let (_, raw_receipt) = engine
        .transact(|tx| {
            let dbs = tx.dbs();
            tx.txn_mut().put(dbs.sequences, b"raw_test_marker", b"ok")?;
            Ok(())
        })
        .unwrap();
    assert!(raw_receipt.txnid > txnid_after);
    let (ro, _) = engine.begin_read_pinned().unwrap();
    assert_eq!(ro.get(engine.dbs().sequences, b"raw_test_marker").unwrap().as_deref(), Some(b"ok".as_slice()));
}

#[test]
fn pr268_batch2_atomic_exec_batch_archived_fields_restore_extras_and_abort_savepoint_zero() {
    use elmdb_storage::{KvCursor, KvRead};
    let store = SimKvStore::default();
    let clock = SimClock::new(10_000);
    let engine = Engine::open(store, clock).unwrap();

    // Schema v1: Target + Item(title required, legacy_blob optional String, legacy_ref optional Ref(Target)).
    let mut s1 = RawSchema::default();
    let mut target_fields = BTreeMap::new();
    target_fields.insert("label".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    s1.types.insert(
        "Target".into(),
        RawType {
            fields: target_fields,
            indexes: BTreeMap::new(),
            additional_fields: false,
            short_code: None,
            change_order: false,
            declared_by: None,
        },
    );
    let mut item_fields = BTreeMap::new();
    item_fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    item_fields.insert("legacy_blob".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    item_fields.insert(
        "legacy_ref".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Target".into()], on_delete: OnDeletePolicy::Restrict },
            optional: true,
            nullable: true,
        },
    );
    s1.types.insert(
        "Item".into(),
        RawType {
            fields: item_fields,
            indexes: BTreeMap::new(),
            additional_fields: false,
            short_code: None,
            change_order: false,
            declared_by: None,
        },
    );
    engine.set_schema(&s1).unwrap();

    // Item 2.2: `TxnCtx::exec_batch` is atomic AND `WireOp::Create` validates before writing `ext_id`.
    engine
        .transact(|tx| {
            // 2.6: `abort_savepoint(0)` returns immediately at depth 0 and does not abort active depth 1!
            tx.abort_savepoint(0);
            let d1 = tx.push_savepoint()?;
            assert_eq!(d1, 1);
            tx.abort_savepoint(0);
            tx.exec(&WireOp::Create {
                type_name: "Target".into(),
                external_id: Some("t-keep".into()),
                fields: vec![("label".into(), CanonicalValue::String("kept".into()))],
            })?;
            tx.commit_savepoint(d1)?;
            assert!(tx.get_row("t-keep")?.is_some());

            // `exec_batch` with op 1 valid and op 2 missing required `title` rolls back BOTH ops cleanly!
            let err = tx
                .exec_batch(&[
                    WireOp::Create {
                        type_name: "Item".into(),
                        external_id: Some("ok-1".into()),
                        fields: vec![("title".into(), CanonicalValue::String("ok".into()))],
                    },
                    WireOp::Create { type_name: "Item".into(), external_id: Some("bad-2".into()), fields: vec![] },
                ])
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::ValidationFailed);
            assert!(tx.get_row("ok-1")?.is_none());
            assert!(tx.get_row("bad-2")?.is_none());
            let dbs = tx.dbs();
            assert!(
                elmdb_engine::lookup_ext_id_in_txn(tx.txn_mut(), &dbs, "ok-1")?.is_none(),
                "failed exec_batch must not leave op 1 ext_id"
            );
            assert!(
                elmdb_engine::lookup_ext_id_in_txn(tx.txn_mut(), &dbs, "bad-2")?.is_none(),
                "failed Create must not leave orphan ext_id"
            );

            // Direct `tx.exec(Create)` failing validation also leaves zero orphan `ext_id`!
            let single_err = tx
                .exec(&WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("bad-single".into()),
                    fields: vec![],
                })
                .unwrap_err();
            assert_eq!(single_err.code, ErrorCode::ValidationFailed);
            assert!(elmdb_engine::lookup_ext_id_in_txn(tx.txn_mut(), &dbs, "bad-single")?.is_none());

            // Re-creating `"ok-1"`, `"bad-2"`, and `"bad-single"` cleanly in the SAME txn succeeds!
            tx.exec_batch(&[
                WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("ok-1".into()),
                    fields: vec![("title".into(), CanonicalValue::String("one".into()))],
                },
                WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("bad-2".into()),
                    fields: vec![("title".into(), CanonicalValue::String("two".into()))],
                },
                WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("bad-single".into()),
                    fields: vec![("title".into(), CanonicalValue::String("single".into()))],
                },
            ])?;

            // Explicit `external_id` length boundaries (`0` rejected before field validation, `MAX_EXT_ID_BYTES` accepted, `+1` rejected before field validation).
            let empty_id_err = tx
                .exec(&WireOp::Create { type_name: "Item".into(), external_id: Some(String::new()), fields: vec![] })
                .unwrap_err();
            assert_eq!(empty_id_err.code, ErrorCode::InvalidArgument);
            let over_id_err = tx
                .exec(&WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("x".repeat(elmdb_engine::MAX_EXT_ID_BYTES + 1)),
                    fields: vec![],
                })
                .unwrap_err();
            assert_eq!(over_id_err.code, ErrorCode::InvalidArgument);
            let exact_max_id = "m".repeat(elmdb_engine::MAX_EXT_ID_BYTES);
            tx.exec(&WireOp::Create {
                type_name: "Item".into(),
                external_id: Some(exact_max_id.clone()),
                fields: vec![("title".into(), CanonicalValue::String("max-id".into()))],
            })?;
            assert!(tx.get_row(&exact_max_id)?.is_some());

            // Explicit `external_id` collision still reports `EntityAlreadyExists` even with invalid fields.
            let dup_err = tx
                .exec(&WireOp::Create { type_name: "Item".into(), external_id: Some("ok-1".into()), fields: vec![] })
                .unwrap_err();
            assert_eq!(dup_err.code, ErrorCode::EntityAlreadyExists);
            Ok(())
        })
        .unwrap();

    // Auto-generated `Item-{next_key}` collision against a pre-existing explicit `ext_id` fails closed.
    let next_auto_key = {
        let (ro, _) = engine.begin_read_pinned().unwrap();
        let dbs = engine.dbs();
        let raw = ro.get(dbs.sequences, b"\x01entity").unwrap().unwrap();
        u64::from_le_bytes(raw.as_ref().try_into().unwrap()) + 1
    };
    let colliding_ext = format!("Item-{}", next_auto_key + 1);
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(colliding_ext),
            fields: vec![("title".into(), CanonicalValue::String("pre-occupy".into()))],
        }])
        .unwrap();
    // Blocker 4 fix: auto-ID create skips pre-occupied `colliding_ext` cleanly instead of permanently bricking!
    let auto_ok = engine
        .execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: None,
            fields: vec![("title".into(), CanonicalValue::String("auto-skip".into()))],
        }])
        .unwrap();
    assert_eq!(auto_ok.created_ids, vec![format!("Item-{}", next_auto_key + 2)]);

    // Item 2.3: Unified 3-tier archived field semantics (`read_single_field`, `Unset`, `Patch`+`Unset`, blob + ref_in).
    let big_legacy = "L".repeat(6 * 1024);
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("arch-strict".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("strict".into())),
                    ("legacy_blob".into(), CanonicalValue::String(big_legacy.clone())),
                    ("legacy_ref".into(), CanonicalValue::String("t-keep".into())),
                ],
            },
            WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("arch-extra".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("extra".into())),
                    ("legacy_blob".into(), CanonicalValue::String("original-archived".into())),
                ],
            },
        ])
        .unwrap();

    // Archive `legacy_blob` and `legacy_ref` while `additional_fields == false`.
    let mut s2 = s1.clone();
    s2.types.get_mut("Item").unwrap().fields.remove("legacy_blob");
    s2.types.get_mut("Item").unwrap().fields.remove("legacy_ref");
    engine.set_schema(&s2).unwrap();

    // `get_field` (`read_single_field`) MUST agree with `get_row` on archived declared fields (including Ref & Blob).
    assert_eq!(engine.get_field("arch-strict", "legacy_blob").unwrap(), Some(CanonicalValue::String(big_legacy)));
    assert_eq!(engine.get_field("arch-strict", "legacy_ref").unwrap(), Some(CanonicalValue::String("t-keep".into())));
    assert_eq!(engine.get_field("arch-strict", "nonexistent").unwrap(), None);

    // Unset on truly unknown field when `additional_fields == false` still rejects with `UnknownField`.
    let unk_err = engine
        .execute_batch(&[WireOp::Unset {
            target: EntityTarget::ExternalId("arch-strict".into()),
            fields: vec!["never_existed".into()],
        }])
        .unwrap_err();
    assert_eq!(unk_err.code, ErrorCode::UnknownField);

    // Unset on archived declared fields MUST succeed even when `additional_fields == false`,
    // cleaning up spilled blobs and `ref_in` and recording the archived FieldIds in `changed_fields`!
    let archived_legacy_id =
        engine.schema().type_by_name("Item").unwrap().fields().iter().find(|f| f.name == "legacy_blob").unwrap().id;
    let strict_unset_sum = engine
        .execute_batch(&[WireOp::Unset {
            target: EntityTarget::ExternalId("arch-strict".into()),
            fields: vec!["legacy_blob".into(), "legacy_ref".into()],
        }])
        .unwrap()
        .summary
        .unwrap();
    assert!(strict_unset_sum.entity_deltas[0].changed_fields.contains(archived_legacy_id));
    assert_eq!(engine.get_field("arch-strict", "legacy_blob").unwrap(), None);
    assert_eq!(engine.get_field("arch-strict", "legacy_ref").unwrap(), None);
    let strict_row = engine.get_row("arch-strict").unwrap().unwrap();
    assert!(!strict_row.fields.contains_key("legacy_blob"));
    assert!(!strict_row.fields.contains_key("legacy_ref"));
    {
        let (ro, _) = engine.begin_read_pinned().unwrap();
        let dbs = engine.dbs();
        let mut cur = ro.cursor(dbs.blobs).unwrap();
        assert!(cur.first().unwrap().is_none(), "unset of spilled archived blob must remove blob entry");
    }

    // Enable `additional_fields == true`: verify Tier 2 vs Tier 3 fallback AND `Patch` + `Unset` never resurrects!
    let mut s3 = s2.clone();
    s3.types.get_mut("Item").unwrap().additional_fields = true;
    engine.set_schema(&s3).unwrap();

    // Add unrelated extra field on `arch-extra` so `hdr.has_extra() == true`, then read archived `legacy_blob`!
    engine
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("arch-extra".into()),
            fields: vec![("other_extra".into(), CanonicalValue::Int(7))],
        }])
        .unwrap();
    assert_eq!(
        engine.get_field("arch-extra", "legacy_blob").unwrap(),
        Some(CanonicalValue::String("original-archived".into())),
        "Tier 3 archived fallback must still apply when row has unrelated extra fields"
    );

    // Patch `legacy_blob` (writes to extra AND scrubs archived FieldId), then Unset -> MUST NOT resurrect!
    // Also verify `changed_fields` records both the scrubbed archived FieldId and `EXTRA_BLOB_FIELD_ID`!
    let archived_legacy_id =
        engine.schema().type_by_name("Item").unwrap().fields().iter().find(|f| f.name == "legacy_blob").unwrap().id;
    let patch_sum = engine
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("arch-extra".into()),
            fields: vec![("legacy_blob".into(), CanonicalValue::String("patched-extra".into()))],
        }])
        .unwrap()
        .summary
        .unwrap();
    assert!(patch_sum.entity_deltas[0].changed_fields.contains(archived_legacy_id));
    assert!(patch_sum.entity_deltas[0].changed_fields.contains(elmdb_engine::row::EXTRA_BLOB_FIELD_ID));
    assert_eq!(
        engine.get_field("arch-extra", "legacy_blob").unwrap(),
        Some(CanonicalValue::String("patched-extra".into()))
    );
    let unset_sum = engine
        .execute_batch(&[WireOp::Unset {
            target: EntityTarget::ExternalId("arch-extra".into()),
            fields: vec!["legacy_blob".into()],
        }])
        .unwrap()
        .summary
        .unwrap();
    assert!(unset_sum.entity_deltas[0].changed_fields.contains(elmdb_engine::row::EXTRA_BLOB_FIELD_ID));
    assert_eq!(engine.get_field("arch-extra", "legacy_blob").unwrap(), None);
    assert!(!engine.get_row("arch-extra").unwrap().unwrap().fields.contains_key("legacy_blob"));
}

#[test]
fn phase0a_savepoint_panic_guard_and_archived_tiebreak() {
    use elmdb_engine::{BeforeCommitHook, CompiledSchema, FieldDef, FieldId, FieldKind, TypeDef, TypeId, TypeMask};

    let store = SimKvStore::new(SimKvConfig::default());
    let engine3 = Engine::open(store, SimClock::new(1000)).unwrap();
    let mut schema = RawSchema::default();
    let mut blob_fields = BTreeMap::new();
    blob_fields.insert("body".into(), RawField { kind: RawFieldKind::Bytes, optional: false, nullable: false });
    schema.types.insert("Blob".into(), RawType { fields: blob_fields, ..RawType::default() });
    engine3.set_schema(&schema).unwrap();

    // 1. Direct `TxnCtx::hooks_invoked()` transitions from `false` -> `true` ONLY when a hook runs.
    let eng_arc = Arc::new(engine3);
    let h_flag =
        eng_arc.register_before_commit(BeforeCommitHook { wants: TypeMask::all(), callback: Arc::new(|_ctx| Ok(())) });
    let mut owned = eng_arc.begin_owned_txn().unwrap();
    assert!(!owned.hooks_invoked(), "fresh TxnCtx must report hooks_invoked == false");
    owned
        .exec_batch_and_flush(&[WireOp::Create {
            type_name: "Blob".into(),
            external_id: Some("outer-ok".into()),
            fields: vec![("body".into(), CanonicalValue::Bytes(vec![1]))],
        }])
        .unwrap();
    owned.run_rust_hooks_for_round(&TypeMask::all()).unwrap();
    assert!(owned.hooks_invoked(), "TxnCtx must report hooks_invoked == true after hook ran");
    assert!(eng_arc.unregister_before_commit(h_flag));

    // 2. `TxnCtx::savepoint` panic-safety RAII guard rolls back panicked savepoint & leaves outer txn intact!
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = owned.savepoint(|ctx| -> elmdb_wire::Result<()> {
            ctx.exec_batch_and_flush(&[WireOp::Create {
                type_name: "Blob".into(),
                external_id: Some("inner-panicked".into()),
                fields: vec![("body".into(), CanonicalValue::Bytes(vec![2]))],
            }])?;
            panic!("simulated panic inside savepoint");
        });
    }));
    assert!(caught.is_err());
    assert_eq!(owned.txn().savepoint_depth(), 0, "panicked savepoint must be aborted on unwind");
    assert!(owned.get_row("outer-ok").unwrap().is_some());
    assert!(owned.get_row("inner-panicked").unwrap().is_none());
    owned.finish_and_commit(false).unwrap();

    // 3. Duplicate archived field tie-break: `read_single_field` and `merge_row_fields` MUST agree
    //    (highest FieldId wins if two archived fields ever share a name in a CompiledSchema).
    let store2 = SimKvStore::new(SimKvConfig::default());
    let eng_tie = Engine::open(store2, SimClock::new(1000)).unwrap();
    let mut s_dup = RawSchema::default();
    let mut item_fields = BTreeMap::new();
    item_fields.insert("a".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    item_fields.insert("b".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    s_dup.types.insert("Item".into(), RawType { fields: item_fields, ..RawType::default() });
    eng_tie.set_schema(&s_dup).unwrap();
    eng_tie
        .execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("dup-1".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("older-fid".into())),
                ("b".into(), CanonicalValue::String("newer-fid".into())),
            ],
        }])
        .unwrap();
    let (ro, base_sc) = eng_tie.begin_read_pinned().unwrap();
    let t0 = base_sc.type_by_name("Item").unwrap();
    let fa = t0.field_by_name("a").unwrap().id;
    let fb = t0.field_by_name("b").unwrap().id;
    assert!(fa.0 < fb.0);
    let synth = CompiledSchema::from_parts(
        base_sc.epoch + 1,
        base_sc.next_type_id,
        base_sc.next_rel_kind_id,
        base_sc.next_index_id,
        vec![TypeDef::new(
            TypeId(t0.id.0),
            t0.name.clone(),
            false,
            false,
            t0.short_code.clone(),
            false,
            None,
            t0.next_field_id,
            vec![
                FieldDef {
                    id: FieldId(fa.0),
                    name: "shared".into(),
                    kind: FieldKind::String,
                    optional: true,
                    nullable: false,
                    archived: true,
                },
                FieldDef {
                    id: FieldId(fb.0),
                    name: "shared".into(),
                    kind: FieldKind::String,
                    optional: true,
                    nullable: false,
                    archived: true,
                },
            ],
        )],
        vec![],
        vec![],
    );
    let dbs = eng_tie.dbs();
    let ek = elmdb_engine::lookup_ext_id_in_txn(&ro, &dbs, "dup-1").unwrap().unwrap();
    let row = elmdb_engine::read_stored_row(&ro, &synth, &dbs, ek).unwrap().unwrap();
    let single = elmdb_engine::read_single_field(&ro, &synth, &dbs, "dup-1", "shared").unwrap();
    assert_eq!(row.fields.get("shared"), Some(&CanonicalValue::String("newer-fid".into())));
    assert_eq!(single, row.fields.get("shared").cloned());
}

#[test]
fn pr273_review_tightening_reserved_names_savepoint_and_flush() {
    let store = SimKvStore::new(SimKvConfig::default());
    let engine = Engine::open(store, SimClock::new(1_000)).unwrap();

    // 1. Reserved field names `__proto__` and `__archived_*` are rejected in set_schema and rename_field.
    for bad_name in ["__proto__", "__archived_foo"] {
        let mut bad = RawSchema::default();
        let mut fields = BTreeMap::new();
        fields.insert(bad_name.into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
        bad.types.insert("Item".into(), RawType { fields, ..RawType::default() });
        let err = engine.set_schema(&bad).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema, "expected InvalidSchema for {bad_name}, got {err:?}");
    }

    let mut base = RawSchema::default();
    let mut fields = BTreeMap::new();
    fields.insert("req".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert(
        "target".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Item".into()], on_delete: elmdb_engine::OnDeletePolicy::AllowDangling },
            optional: true,
            nullable: true,
        },
    );
    base.types.insert("Item".into(), RawType { fields, ..RawType::default() });
    engine.set_schema(&base).unwrap();

    for bad_name in ["__proto__", "__archived_bar"] {
        let err = engine.rename_field("Item", "req", bad_name).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument, "rename to {bad_name} must fail");
    }

    // 2. Schema tightening validation: optional->required, nullable->non-null, Ref AllowDangling->Restrict/SetNull.
    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Item".into(), external_id: Some("missing-req".into()), fields: vec![] },
            WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("null-req".into()),
                fields: vec![("req".into(), CanonicalValue::Null)],
            },
            WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("holder".into()),
                fields: vec![("req".into(), CanonicalValue::String("ok".into()))],
            },
            WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("victim".into()),
                fields: vec![("req".into(), CanonicalValue::String("bye".into()))],
            },
        ])
        .unwrap();
    engine
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("holder".into()),
                fields: vec![("target".into(), CanonicalValue::String("victim".into()))],
            },
            WireOp::Destroy { target: EntityTarget::ExternalId("victim".into()) },
        ])
        .unwrap();

    // Tightening `req` to required fails while `missing-req` omits it.
    let mut tight_req = base.clone();
    tight_req.types.get_mut("Item").unwrap().fields.get_mut("req").unwrap().optional = false;
    assert_eq!(engine.set_schema(&tight_req).unwrap_err().code, ErrorCode::ValidationFailed);

    // Tightening `req` to non-null fails while `null-req` holds Null.
    let mut tight_nn = base.clone();
    tight_nn.types.get_mut("Item").unwrap().fields.get_mut("req").unwrap().nullable = false;
    assert_eq!(engine.set_schema(&tight_nn).unwrap_err().code, ErrorCode::ValidationFailed);

    // Tightening `target` from AllowDangling to Restrict fails while `holder.target` is dangling.
    let mut tight_ref = base.clone();
    tight_ref.types.get_mut("Item").unwrap().fields.get_mut("target").unwrap().kind =
        RawFieldKind::Ref { to: vec!["Item".into()], on_delete: elmdb_engine::OnDeletePolicy::Restrict };
    assert_eq!(engine.set_schema(&tight_ref).unwrap_err().code, ErrorCode::ValidationFailed);

    // Fix all 3 violations -> tightened schema succeeds!
    engine
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("missing-req".into()),
                fields: vec![("req".into(), CanonicalValue::String("filled".into()))],
            },
            WireOp::Patch {
                target: EntityTarget::ExternalId("null-req".into()),
                fields: vec![("req".into(), CanonicalValue::String("nonnull".into()))],
            },
            WireOp::Unset { target: EntityTarget::ExternalId("holder".into()), fields: vec!["target".into()] },
        ])
        .unwrap();
    let mut tight_all = base.clone();
    let tf = &mut tight_all.types.get_mut("Item").unwrap().fields;
    tf.get_mut("req").unwrap().optional = false;
    tf.get_mut("req").unwrap().nullable = false;
    tf.get_mut("target").unwrap().kind =
        RawFieldKind::Ref { to: vec!["Item".into()], on_delete: elmdb_engine::OnDeletePolicy::Restrict };
    engine.set_schema(&tight_all).unwrap();

    // 3. `commit_savepoint(wrong_depth)` MUST return InvalidArgument without aborting active inner savepoints.
    let eng_arc = Arc::new(engine);
    let mut owned = eng_arc.begin_owned_txn().unwrap();
    let d1 = owned.push_savepoint().unwrap();
    let d2 = owned.push_savepoint().unwrap();
    assert_eq!(d1, 1);
    assert_eq!(d2, 2);
    owned
        .exec_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("sp-keep".into()),
            fields: vec![("req".into(), CanonicalValue::String("kept".into()))],
        }])
        .unwrap();
    assert_eq!(owned.commit_savepoint(d1).unwrap_err().code, ErrorCode::Internal);
    assert_eq!(owned.txn().savepoint_depth(), 2, "mismatched commit_savepoint must not abort d2");
    owned.commit_savepoint(d2).unwrap();
    owned.commit_savepoint(d1).unwrap();
    owned.finish_and_commit(false).unwrap();
    assert!(eng_arc.get_row("sp-keep").unwrap().is_some());
}

#[test]
fn pr273_adversarial_surface2_regressions() {
    let store = SimKvStore::new(SimKvConfig::default());
    let engine = Engine::open(store, SimClock::new(1_000)).unwrap();

    // 1. P2-5: Reject `__proto__` as type, relation, and index names, and reject `__archived_*` extra fields.
    let mut bad_type = RawSchema::default();
    bad_type.types.insert("__proto__".into(), RawType::default());
    assert_eq!(engine.set_schema(&bad_type).unwrap_err().code, ErrorCode::InvalidSchema);

    let mut base = RawSchema::default();
    let mut item_ty = RawType { additional_fields: true, ..Default::default() };
    item_ty.fields.insert(
        "target".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Target".into()], on_delete: elmdb_engine::OnDeletePolicy::Restrict },
            optional: true,
            nullable: true,
        },
    );
    base.types.insert("Item".into(), item_ty);
    base.types.insert("Target".into(), RawType::default());
    base.relations.insert(
        "LINKS".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: true,
            endpoints: vec![],
            declared_by: None,
        },
    );
    engine.set_schema(&base).unwrap();

    let mut bad_rel = base.clone();
    bad_rel.relations.insert(
        "__proto__".into(),
        RawRelation {
            cardinality: Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![],
            declared_by: None,
        },
    );
    assert_eq!(engine.set_schema(&bad_rel).unwrap_err().code, ErrorCode::InvalidSchema);

    let mut bad_idx = base.clone();
    bad_idx.types.get_mut("Target").unwrap().indexes.insert(
        "__proto__".into(),
        elmdb_engine::RawIndex {
            kind: elmdb_engine::RawIndexKind::Value {
                fields: vec![],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    assert_eq!(engine.set_schema(&bad_idx).unwrap_err().code, ErrorCode::InvalidSchema);

    assert_eq!(engine.rename_type("Target", "__proto__", false).unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(engine.rename_relation("LINKS", "__proto__").unwrap_err().code, ErrorCode::InvalidArgument);

    // Reject `__archived_*` extra fields in Create and Patch.
    assert_eq!(
        engine
            .execute_batch(&[WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("bad-create".into()),
                fields: vec![("__archived_1_x".into(), CanonicalValue::Int(1))],
            }])
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );
    engine
        .execute_batch(&[
            WireOp::Create { type_name: "Target".into(), external_id: Some("t1".into()), fields: vec![] },
            WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("i1".into()),
                fields: vec![("target".into(), CanonicalValue::String("t1".into()))],
            },
        ])
        .unwrap();
    assert_eq!(
        engine
            .execute_batch(&[WireOp::Patch {
                target: EntityTarget::ExternalId("i1".into()),
                fields: vec![("__archived_1_x".into(), CanonicalValue::Int(1))],
            }])
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );

    // 2. P2-6: Disabling `weighted` on a relation with `weight = 1.0 - f64::EPSILON / 2.0 != 1.0` must fail!
    let near_one = 1.0f64 - (f64::EPSILON / 2.0);
    assert_ne!(near_one, 1.0);
    assert!((near_one - 1.0).abs() <= f64::EPSILON);
    engine
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("i1".into()),
            rel_kind: "LINKS".into(),
            target: EntityTarget::ExternalId("t1".into()),
            weight: Some(near_one.to_bits()),
            info: None,
        }])
        .unwrap();
    let mut unweighted = base.clone();
    unweighted.relations.get_mut("LINKS").unwrap().weighted = false;
    assert_eq!(engine.set_schema(&unweighted).unwrap_err().code, ErrorCode::ValidationFailed);

    // 3. P1-4: Archive `Item`, destroy `t1` while `Item` is archived (creating `DanglingRef` on `i1.target`),
    //    then revive `Item` with the same `Restrict` policy: that tightens nothing, so it succeeds and keeps the value.
    let mut archived_item = base.clone();
    archived_item.types.remove("Item");
    engine.set_schema(&archived_item).unwrap();
    engine.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("t1".into()) }]).unwrap();
    engine.set_schema(&base).unwrap();
    assert_eq!(engine.get_row("i1").unwrap().unwrap().fields.get("target"), Some(&CanonicalValue::String("t1".into())));
}

#[test]
fn stack2_format_version_foreign_lmdb_auto_id_refs_patch_tag_and_linear_savepoints() {
    use elmdb_storage::DbFlags;

    struct TestNoopSink;
    impl elmdb_engine::ProjectionSink<SimKvStore> for TestNoopSink {
        fn apply_deltas(
            &self,
            _: &mut <SimKvStore as KvStore>::RwTxn,
            _: &elmdb_engine::CompiledSchema,
            _: &elmdb_engine::SystemDbs,
            _: &[elmdb_engine::EntityDelta],
            _: &[elmdb_engine::EdgeDelta],
        ) -> elmdb_wire::Result<()> {
            Ok(())
        }
        fn on_schema_change(
            &self,
            _: &mut <SimKvStore as KvStore>::RwTxn,
            _: &elmdb_engine::CompiledSchema,
            _: &elmdb_engine::SystemDbs,
            _: &elmdb_engine::SchemaDiff,
        ) -> elmdb_wire::Result<()> {
            Ok(())
        }
    }

    // 1. Non-empty foreign DB (`txnid > 0` without elmdb `meta`) MUST be refused with Corrupted
    //    in both RW and read-only modes!
    let foreign_store = SimKvStore::default();
    {
        let mut w = foreign_store.begin_write().unwrap();
        let other = w.open_subdb("not_elmdb", DbFlags::DEFAULT).unwrap();
        w.put(other, b"k", b"v").unwrap();
        w.commit().unwrap();
    }
    for ro in [false, true] {
        let err = Engine::open_with_options(foreign_store.clone(), SimClock::default(), Arc::new(TestNoopSink), ro)
            .err()
            .expect("foreign non-empty DB must be refused");
        assert_eq!(err.code, ErrorCode::Corrupted, "ro={ro}");
    }

    // 2. Database magic & format_version refusal on unknown future version or corrupt/missing magic.
    let store = SimKvStore::default();
    let engine = Engine::open(store.clone(), SimClock::default()).unwrap();
    let dbs = engine.dbs();
    // Bump format_version to 999 directly in `meta`.
    {
        let mut w = engine.store().begin_write().unwrap();
        w.put(dbs.meta, b"format_version", &999u32.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    drop(engine);
    for ro in [false, true] {
        let err = Engine::open_with_options(store.clone(), SimClock::default(), Arc::new(TestNoopSink), ro)
            .err()
            .expect("unknown format_version must be refused");
        assert_eq!(err.code, ErrorCode::WrongFormat);
    }
    // Restore version and corrupt magic.
    {
        let mut w = store.begin_write().unwrap();
        w.put(dbs.meta, b"format_version", &elmdb_engine::DB_FORMAT_VERSION.to_le_bytes()).unwrap();
        w.put(dbs.meta, b"format_magic", b"WRONGMAG").unwrap();
        w.commit().unwrap();
    }
    let err = Engine::open(store.clone(), SimClock::default()).err().expect("wrong format_magic must be refused");
    assert_eq!(err.code, ErrorCode::Corrupted);

    // 3. Auto-ID collision prevention (including u64::MAX explicit ID no-DoS), explicit ID validation,
    //    client EntityRef/DanglingRef rejection, Patch Int(5)<->Float(5.0) tag change (inline + blob),
    //    `next_counter_bounded`, and O(1) delta-log savepoints!
    let store2 = SimKvStore::default();
    let eng = Engine::open(store2, SimClock::default()).unwrap();
    let mut schema = sample_schema();
    let task = schema.types.get_mut("Task").unwrap();
    task.additional_fields = true;
    task.fields.insert("num".into(), RawField { kind: RawFieldKind::Number, optional: true, nullable: false });
    task.fields.insert("any_f".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: false });
    task.fields.insert(
        "peer".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Task".into()], on_delete: OnDeletePolicy::AllowDangling },
            optional: true,
            nullable: true,
        },
    );
    eng.set_schema(&schema).unwrap();

    // Explicit NUL and `__deleted:` IDs must be rejected.
    for bad_id in ["bad\0id", "__deleted:42"] {
        let err = eng
            .execute_batch(&[WireOp::Create {
                type_name: "Task".into(),
                external_id: Some(bad_id.into()),
                fields: vec![("title".into(), CanonicalValue::String("x".into()))],
            }])
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument, "must reject {bad_id:?}");
    }

    // Pre-occupy Task-1, Task-2, Task-3 AND Task-u64::MAX -> auto-ID skips cleanly to Task-4, Task-5, never DoS!
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-1".into()),
            fields: vec![("title".into(), CanonicalValue::String("e1".into()))],
        },
        WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-2".into()),
            fields: vec![("title".into(), CanonicalValue::String("e2".into()))],
        },
        WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("Task-3".into()),
            fields: vec![("title".into(), CanonicalValue::String("e3".into()))],
        },
        WireOp::Create {
            type_name: "Task".into(),
            external_id: Some(format!("Task-{}", u64::MAX)),
            fields: vec![("title".into(), CanonicalValue::String("emax".into()))],
        },
    ])
    .unwrap();
    let auto1 = eng
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: None,
            fields: vec![("title".into(), CanonicalValue::String("a1".into()))],
        }])
        .unwrap();
    let auto2 = eng
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: None,
            fields: vec![("title".into(), CanonicalValue::String("a2".into()))],
        }])
        .unwrap();
    assert_ne!(auto1.created_ids[0], auto2.created_ids[0]);
    assert!(eng.get_row(&auto1.created_ids[0]).unwrap().is_some());
    assert!(eng.get_row(&auto2.created_ids[0]).unwrap().is_some());

    // Client raw EntityRef and DanglingRef MUST be rejected on Create and Patch!
    for bad_ref in [CanonicalValue::EntityRef(1), CanonicalValue::DanglingRef("spoof".into())] {
        let e_create = eng
            .execute_batch(&[WireOp::Create {
                type_name: "Task".into(),
                external_id: Some("bad-ref-create".into()),
                fields: vec![("title".into(), CanonicalValue::String("x".into())), ("peer".into(), bad_ref.clone())],
            }])
            .unwrap_err();
        assert_eq!(e_create.code, ErrorCode::InvalidArgument);
        let e_patch = eng
            .execute_batch(&[WireOp::Patch {
                target: EntityTarget::ExternalId("Task-1".into()),
                fields: vec![("peer".into(), bad_ref)],
            }])
            .unwrap_err();
        assert_eq!(e_patch.code, ErrorCode::InvalidArgument);
    }

    // Patch Int(5) <-> Float(5.0) must persist exact tag change for inline fields AND >4 KiB spilled blobs!
    let big_pad = "Z".repeat(5000);
    let blob_int = CanonicalValue::object(vec![
        ("n".into(), CanonicalValue::Int(5)),
        ("pad".into(), CanonicalValue::String(big_pad.clone())),
    ])
    .unwrap();
    let blob_flt = CanonicalValue::object(vec![
        ("n".into(), CanonicalValue::Float(5.0)),
        ("pad".into(), CanonicalValue::String(big_pad)),
    ])
    .unwrap();
    eng.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("Task-1".into()),
        fields: vec![
            ("num".into(), CanonicalValue::Int(5)),
            ("any_f".into(), blob_int.clone()),
            ("ext_blob".into(), blob_int),
        ],
    }])
    .unwrap();
    eng.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("Task-1".into()),
        fields: vec![
            ("num".into(), CanonicalValue::Float(5.0)),
            ("any_f".into(), blob_flt.clone()),
            ("ext_blob".into(), blob_flt.clone()),
        ],
    }])
    .unwrap();
    let r = eng.get_row("Task-1").unwrap().unwrap();
    assert!(r.fields.get("num").unwrap().identical_repr(&CanonicalValue::Float(5.0)));
    assert!(r.fields.get("any_f").unwrap().identical_repr(&blob_flt));
    assert!(r.fields.get("ext_blob").unwrap().identical_repr(&blob_flt));

    // `next_counter_bounded` must NOT write when hitting bound!
    eng.set_counter("bounded", 10).unwrap();
    assert_eq!(eng.next_counter_bounded("bounded", 10).unwrap_err().code, ErrorCode::ResourceLimit);
    assert_eq!(eng.get_counter("bounded").unwrap(), 10);
    assert_eq!(eng.next_counter_bounded("bounded", 11).unwrap(), 11);
    assert_eq!(eng.get_counter("bounded").unwrap(), 11);

    // O(1) savepoints + RAII SavepointGuard nested commit/abort + linear scaling across 500 ops in one txn!
    let eng_arc = Arc::new(eng);
    let mut ctx = eng_arc.begin_owned_txn().unwrap();
    for i in 0..400u32 {
        ctx.exec(&WireOp::Create {
            type_name: "Task".into(),
            external_id: Some(format!("lin-{i}")),
            fields: vec![("title".into(), CanonicalValue::String(format!("t-{i}")))],
        })
        .unwrap();
    }
    // Nested RAII guard abort rolls back ONLY inner op while preserving all 400 committed ops.
    {
        let mut g = ctx.begin_savepoint_guard().unwrap();
        g.exec(&WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("rolled-back".into()),
            fields: vec![("title".into(), CanonicalValue::String("nope".into()))],
        })
        .unwrap();
        assert!(g.get_row("rolled-back").unwrap().is_some());
        // drop `g` without commit -> auto-abort!
    }
    assert!(ctx.get_row("rolled-back").unwrap().is_none());
    assert!(ctx.get_row("lin-399").unwrap().is_some());
    ctx.finish_and_commit(false).unwrap();
    assert!(eng_arc.get_row("lin-399").unwrap().is_some());
    assert!(eng_arc.get_row("rolled-back").unwrap().is_none());
}

#[test]
fn stack2_review_hardening_format_catalog_loaded_validation_and_all_delta_undo_arms() {
    use elmdb_engine::{
        BeforeCommitHook, EntityKey, LoadedEntitySpec, LoadedRelationSpec, RawEndpoint, RawRelation, RelKey, TypeMask,
    };
    use elmdb_storage::{DbFlags, KvCursor, KvRead};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // 1. Format validation edge cases & incompatible system sub-DB -> ErrorCode::Corrupted.
    let run_bad_meta = |code: ErrorCode, label: &str, setup: &dyn Fn(&mut <SimKvStore as KvStore>::RwTxn)| {
        let store = SimKvStore::default();
        {
            let mut w = store.begin_write().unwrap();
            setup(&mut w);
            w.commit().unwrap();
        }
        let err = Engine::open(store, SimClock::default()).err().expect("must fail closed");
        assert_eq!(err.code, code, "case {label}: {err:?}");
        err
    };
    let run_corrupt_meta = |label: &str, setup: &dyn Fn(&mut <SimKvStore as KvStore>::RwTxn)| {
        run_bad_meta(ErrorCode::Corrupted, label, setup)
    };
    let cur_fmt_ver = elmdb_engine::DB_FORMAT_VERSION.to_le_bytes();
    run_corrupt_meta("missing_magic", &|w| {
        let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(meta, b"format_version", &cur_fmt_ver).unwrap();
    });
    run_corrupt_meta("wrong_magic", &|w| {
        let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(meta, b"format_magic", b"NOTELMDB").unwrap();
        w.put(meta, b"format_version", &cur_fmt_ver).unwrap();
    });
    run_corrupt_meta("missing_version", &|w| {
        let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(meta, b"format_magic", b"ELMDB\0\0\0").unwrap();
    });
    run_corrupt_meta("short_version", &|w| {
        let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(meta, b"format_magic", b"ELMDB\0\0\0").unwrap();
        w.put(meta, b"format_version", &[2u8, 0u8]).unwrap();
    });
    let other_err = run_bad_meta(ErrorCode::WrongFormat, "another_version_refused", &|w| {
        let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(meta, b"format_magic", b"ELMDB\0\0\0").unwrap();
        w.put(meta, b"format_version", &2u32.to_le_bytes()).unwrap();
    });
    assert!(
        other_err.message.contains("format_version 2"),
        "expected version-mismatch message, got: {}",
        other_err.message
    );
    let missing_subdbs_err = run_corrupt_meta("missing_system_subdbs", &|w| {
        let meta = w.open_subdb("meta", DbFlags::DEFAULT).unwrap();
        w.put(meta, b"format_magic", b"ELMDB\0\0\0").unwrap();
        w.put(meta, b"format_version", &cur_fmt_ver).unwrap();
    });
    assert!(
        !missing_subdbs_err.message.contains("format_version"),
        "missing_system_subdbs must reach subdb check, not fail format_version: {}",
        missing_subdbs_err.message
    );
    run_corrupt_meta("incompatible_meta_flags", &|w| {
        let meta = w.open_subdb("meta", DbFlags::INTEGER_KEY).unwrap();
        w.put(meta, &1u64.to_ne_bytes(), b"foreign").unwrap();
    });

    // 2. Catalog reserved/NUL name validation across compile and rename_*.
    let eng_raw = Engine::open(SimKvStore::default(), SimClock::default()).unwrap();
    for bad_ty in ["__deleted:foo", "foo\0bar"] {
        let mut s = RawSchema::default();
        s.types.insert(bad_ty.into(), RawType::default());
        assert_eq!(eng_raw.set_schema(&s).unwrap_err().code, ErrorCode::InvalidSchema);
    }
    {
        let mut s = sample_schema();
        s.types
            .get_mut("Task")
            .unwrap()
            .fields
            .insert("bad\0field".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
        assert_eq!(eng_raw.set_schema(&s).unwrap_err().code, ErrorCode::InvalidSchema);
    }
    {
        let mut s = sample_schema();
        s.relations.insert(
            "bad\0rel".into(),
            RawRelation {
                endpoints: vec![RawEndpoint { source: "Task".into(), target: "Task".into() }],
                cardinality: elmdb_engine::Cardinality::ManyToMany,
                acyclic: false,
                weighted: false,
                declared_by: None,
            },
        );
        assert_eq!(eng_raw.set_schema(&s).unwrap_err().code, ErrorCode::InvalidSchema);
    }
    {
        let mut s = sample_schema();
        s.types.get_mut("Task").unwrap().indexes.insert(
            "bad\0idx".into(),
            elmdb_engine::RawIndex {
                kind: elmdb_engine::RawIndexKind::Value {
                    fields: vec!["title".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
        assert_eq!(eng_raw.set_schema(&s).unwrap_err().code, ErrorCode::InvalidSchema);
    }

    // Build a rich schema with two types (`Task`, `User`), a weighted relation, and typed fields.
    let mut schema = sample_schema();
    {
        let task = schema.types.get_mut("Task").unwrap();
        task.additional_fields = true;
        task.fields.insert("i64_f".into(), RawField { kind: RawFieldKind::Int64, optional: true, nullable: false });
        task.fields.insert("any_f".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: false });
        task.fields.insert(
            "refs".into(),
            RawField {
                kind: RawFieldKind::List {
                    of: Box::new(RawFieldKind::Ref {
                        to: vec!["Task".into()],
                        on_delete: OnDeletePolicy::AllowDangling,
                    }),
                },
                optional: true,
                nullable: false,
            },
        );
        task.fields.insert(
            "peer".into(),
            RawField {
                kind: RawFieldKind::Ref { to: vec!["Task".into()], on_delete: OnDeletePolicy::AllowDangling },
                optional: true,
                nullable: true,
            },
        );
    }
    let mut user_fields = BTreeMap::new();
    user_fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    schema.types.insert("User".into(), RawType { fields: user_fields, ..RawType::default() });
    schema.relations.insert(
        "dep".into(),
        RawRelation {
            endpoints: vec![RawEndpoint { source: "Task".into(), target: "Task".into() }],
            cardinality: elmdb_engine::Cardinality::ManyToMany,
            acyclic: false,
            weighted: true,
            declared_by: None,
        },
    );
    eng_raw.set_schema(&schema).unwrap();

    // Verify `rename_type`, `rename_field`, `rename_relation` reject reserved / NUL names.
    assert_eq!(eng_raw.schema().rename_type("Task", "__deleted:bad").unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(eng_raw.schema().rename_type("Task", "bad\0ty").unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(eng_raw.schema().rename_field("Task", "title", "bad\0f").unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(eng_raw.schema().rename_relation("dep", "bad\0r").unwrap_err().code, ErrorCode::InvalidArgument);

    // 3. `restore_loaded_entities` / `restore_loaded_relations` strict field-kind & key validation.
    let bad_loaded_cases: Vec<(&str, Vec<(String, CanonicalValue)>)> = vec![
        ("int_in_string", vec![("title".into(), CanonicalValue::Int(42))]),
        (
            "str_in_i64",
            vec![
                ("title".into(), CanonicalValue::String("ok".into())),
                ("i64_f".into(), CanonicalValue::String("bad".into())),
            ],
        ),
        (
            "int_in_ref",
            vec![("title".into(), CanonicalValue::String("ok".into())), ("peer".into(), CanonicalValue::Int(1))],
        ),
        (
            "dangling_in_any",
            vec![
                ("title".into(), CanonicalValue::String("ok".into())),
                ("any_f".into(), CanonicalValue::DanglingRef("x".into())),
            ],
        ),
        (
            "null_in_list_ref",
            vec![
                ("title".into(), CanonicalValue::String("ok".into())),
                ("refs".into(), CanonicalValue::Array(vec![CanonicalValue::Null])),
            ],
        ),
    ];
    for (label, fields) in bad_loaded_cases {
        let err = eng_raw
            .restore_loaded_entities(
                &[LoadedEntitySpec {
                    key: EntityKey(500),
                    id: "bad-loaded".into(),
                    type_name: "Task".into(),
                    trashed: false,
                    created_at_ms: 1,
                    updated_at_ms: 1,
                    trashed_at_ms: 0,
                    fields,
                    extra: BTreeMap::new(),
                }],
                500,
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ValidationFailed, "case {label}");
    }
    assert_eq!(
        eng_raw
            .restore_loaded_entities(
                &[LoadedEntitySpec {
                    key: EntityKey(0),
                    id: "zero-key".into(),
                    type_name: "Task".into(),
                    trashed: false,
                    created_at_ms: 1,
                    updated_at_ms: 1,
                    trashed_at_ms: 0,
                    fields: vec![("title".into(), CanonicalValue::String("z".into()))],
                    extra: BTreeMap::new(),
                }],
                0,
            )
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        eng_raw
            .restore_loaded_relations(
                &[LoadedRelationSpec {
                    key: RelKey(0),
                    rel_kind: "dep".into(),
                    source_id: "a".into(),
                    target_id: "b".into(),
                    weight: 1.0,
                    created_at_ms: 1,
                    info: None,
                }],
                0,
            )
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        eng_raw
            .restore_loaded_relations(
                &[LoadedRelationSpec {
                    key: RelKey(1),
                    rel_kind: "dep".into(),
                    source_id: "a".into(),
                    target_id: "b".into(),
                    weight: f64::NAN,
                    created_at_ms: 1,
                    info: None,
                }],
                1,
            )
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );

    // 4. Spilled >4 KiB `extra` blob unset-one-of-two keys (kills `o.extra.len() == next.extra.len()`).
    let big_str = "X".repeat(5000);
    eng_raw
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("extra-unset".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("t".into())),
                ("big_a".into(), CanonicalValue::String(big_str.clone())),
                ("big_b".into(), CanonicalValue::String("keep".into())),
            ],
        }])
        .unwrap();
    eng_raw
        .execute_batch(&[WireOp::Unset {
            target: EntityTarget::ExternalId("extra-unset".into()),
            fields: vec!["big_a".into()],
        }])
        .unwrap();
    assert_eq!(eng_raw.get_field("extra-unset", "big_a").unwrap(), None);
    assert_eq!(eng_raw.get_field("extra-unset", "big_b").unwrap(), Some(CanonicalValue::String("keep".into())));

    // 5. `WireOp::Link` with `-0.0` weight normalizes to `+0.0` in both relations and EdgeDelta!
    eng_raw
        .execute_batch(&[WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("edge-dst".into()),
            fields: vec![("title".into(), CanonicalValue::String("d".into()))],
        }])
        .unwrap();
    let link_res = eng_raw
        .execute_batch(&[WireOp::Link {
            rel_kind: "dep".into(),
            source: EntityTarget::ExternalId("extra-unset".into()),
            target: EntityTarget::ExternalId("edge-dst".into()),
            weight: Some((-0.0f64).to_bits()),
            info: None,
        }])
        .unwrap();
    let edge_w = link_res.summary.unwrap().edge_deltas[0].after.as_ref().unwrap().weight;
    assert_eq!(edge_w.to_bits(), 0.0f64.to_bits(), "Link must normalize -0.0 weight to +0.0");

    // 6. Exhaustive `DeltaUndo` rollback tests (`round_touched_dirty`, `PendingEntity/RoundEntity/TotalEntity(Some)`,
    //    `PendingEdge/RoundEdge/TotalEdge(Some/None)`, `RoundReplaced`, `round_removed`, `SavepointGuard::depth/abort`).
    let user_tid = eng_raw.schema().type_by_name("User").unwrap().id;
    let user_hook_calls = Arc::new(AtomicUsize::new(0));
    let user_hook_calls_c = Arc::clone(&user_hook_calls);
    let mut user_mask = TypeMask::empty();
    user_mask.insert(user_tid);
    let _uhid = eng_raw.register_before_commit(BeforeCommitHook {
        wants: user_mask,
        callback: Arc::new(move |_ctx| {
            user_hook_calls_c.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    });

    let eng = Arc::new(eng_raw);

    // 5b. Exercise `Engine::next_counter`, `TxnCtx::next_counter`, `next_counter_in_txn`,
    //     `restore_loaded_entities` reserved extra names (`__proto__`, `__archived_*`), and
    //     `restore_loaded_retired_fields` validation/guards/blob-cleanup!
    assert_eq!(elmdb_engine::MAX_SYNTHETIC_ARCHIVED_NAME_LEN, 156);
    assert_eq!(eng.next_counter("m_cnt").unwrap(), 1);
    assert_eq!(eng.next_counter("m_cnt").unwrap(), 2);
    {
        let mut ctx = eng.begin_owned_txn().unwrap();
        assert_eq!(ctx.next_counter("m_cnt").unwrap(), 3);
        let dbs = ctx.dbs();
        assert_eq!(elmdb_engine::next_counter_in_txn(ctx.txn_mut(), &dbs, "m_cnt").unwrap(), 4);
        ctx.finish_and_commit(false).unwrap();
    }
    assert_eq!(eng.get_counter("m_cnt").unwrap(), 4);
    for bad_extra in ["__proto__", "__archived_1_x"] {
        let err = eng
            .restore_loaded_entities(
                &[LoadedEntitySpec {
                    key: EntityKey(501),
                    id: "bad-ex".into(),
                    type_name: "Task".into(),
                    trashed: false,
                    created_at_ms: 1,
                    updated_at_ms: 1,
                    trashed_at_ms: 0,
                    fields: vec![("title".into(), CanonicalValue::String("ok".into()))],
                    extra: BTreeMap::from([(bad_extra.into(), CanonicalValue::Int(1))]),
                }],
                501,
            )
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::ValidationFailed);
    }
    // `restore_loaded_retired_fields`: reject missing prefix, > 156 bytes, NUL byte; accept exact 156 bytes;
    // do not archive active type's field; do not overwrite active field; delete orphaned retired blob when shrunk!
    let rf_str = RawField { kind: RawFieldKind::String, optional: true, nullable: false };
    assert_eq!(
        eng.restore_loaded_retired_fields(&[("Task".into(), "not_archived".into(), rf_str.clone())], &[], &[])
            .unwrap_err()
            .code,
        ErrorCode::InvalidSchema
    );
    let len_158 = format!("__archived_{}", "a".repeat(147));
    assert_eq!(len_158.len(), 158);
    assert_eq!(
        eng.restore_loaded_retired_fields(&[("Task".into(), len_158, rf_str.clone())], &[], &[]).unwrap_err().code,
        ErrorCode::InvalidSchema
    );
    assert_eq!(
        eng.restore_loaded_retired_fields(&[("Task".into(), "__archived_\0x".into(), rf_str.clone())], &[], &[])
            .unwrap_err()
            .code,
        ErrorCode::InvalidSchema
    );
    let len_156 = format!("__archived_{}", "a".repeat(145));
    assert_eq!(len_156.len(), 156);
    eng.restore_loaded_retired_fields(
        &[("Task".into(), len_156.clone(), rf_str)],
        &[(
            "extra-unset".into(),
            vec![
                ("title".into(), CanonicalValue::String("must-not-clobber".into())),
                (len_156.clone(), CanonicalValue::String("B".repeat(5000))),
            ],
        )],
        &[("Task".into(), "title".into())],
    )
    .unwrap();
    assert!(!eng.schema().type_by_name("Task").unwrap().field_by_name("title").unwrap().archived);
    assert_eq!(eng.get_field("extra-unset", "title").unwrap(), Some(CanonicalValue::String("t".into())));
    // Shrink spilled 5 KiB retired blob to tiny inline value -> must delete old blob!
    eng.restore_loaded_retired_fields(
        &[],
        &[("extra-unset".into(), vec![(len_156.clone(), CanonicalValue::String("tiny".into()))])],
        &[],
    )
    .unwrap();
    assert_eq!(eng.get_field("extra-unset", &len_156).unwrap(), Some(CanonicalValue::String("tiny".into())));
    {
        let (ro, _) = eng.begin_read_pinned().unwrap();
        let dbs = eng.dbs();
        let mut cur = ro.cursor(dbs.blobs).unwrap();
        assert!(cur.first().unwrap().is_none(), "shrinking spilled retired field must delete orphaned blob");
    }

    // 6a. `round_removed`: create + flush, then destroy + flush in same txn -> `take_hook_round()` MUST be None
    //     for BOTH an entity AND an edge!
    {
        let mut ctx = eng.begin_owned_txn().unwrap();
        ctx.exec_batch_and_flush(&[WireOp::Create {
            type_name: "User".into(),
            external_id: Some("u-cancel".into()),
            fields: vec![("name".into(), CanonicalValue::String("tmp".into()))],
        }])
        .unwrap();
        ctx.exec_batch_and_flush(&[WireOp::Destroy { target: EntityTarget::ExternalId("u-cancel".into()) }]).unwrap();
        assert!(ctx.take_hook_round().unwrap().is_none(), "create+destroy entity must clear round_touched_types");
        ctx.exec_batch_and_flush(&[WireOp::Link {
            rel_kind: "dep".into(),
            source: EntityTarget::ExternalId("edge-dst".into()),
            target: EntityTarget::ExternalId("extra-unset".into()),
            weight: Some(1.0f64.to_bits()),
            info: None,
        }])
        .unwrap();
        ctx.exec_batch_and_flush(&[WireOp::Unlink {
            rel_kind: Some("dep".into()),
            source: EntityTarget::ExternalId("edge-dst".into()),
            target: Some(EntityTarget::ExternalId("extra-unset".into())),
        }])
        .unwrap();
        assert!(ctx.take_hook_round().unwrap().is_none(), "link+unlink edge must clear round_touched_types");
        ctx.finish_and_commit(false).unwrap();
        assert_eq!(user_hook_calls.load(Ordering::SeqCst), 0, "create+destroy in same txn must not trigger hook");
    }

    // 6b. `round_touched_dirty` + `Pending/Round/Total Entity & Edge Some/None` + `SavepointGuard::depth()` (1 & 2)
    //     + unflushed `PendingEdge` rollback:
    {
        let mut ctx = eng.begin_owned_txn().unwrap();
        // Outer flushed entity + edge:
        ctx.exec_batch_and_flush(&[
            WireOp::Create {
                type_name: "Task".into(),
                external_id: Some("sp-a".into()),
                fields: vec![("title".into(), CanonicalValue::String("outer-a".into()))],
            },
            WireOp::Create {
                type_name: "Task".into(),
                external_id: Some("sp-b".into()),
                fields: vec![("title".into(), CanonicalValue::String("outer-b".into()))],
            },
            WireOp::Link {
                rel_kind: "dep".into(),
                source: EntityTarget::ExternalId("sp-a".into()),
                target: EntityTarget::ExternalId("sp-b".into()),
                weight: Some(1.0f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();
        // Outer unflushed pending entity patch + edge:
        ctx.exec(&WireOp::Patch {
            target: EntityTarget::ExternalId("sp-a".into()),
            fields: vec![("title".into(), CanonicalValue::String("outer-a-pending".into()))],
        })
        .unwrap();
        ctx.exec(&WireOp::Link {
            rel_kind: "dep".into(),
            source: EntityTarget::ExternalId("sp-b".into()),
            target: EntityTarget::ExternalId("sp-a".into()),
            weight: Some(2.0f64.to_bits()),
            info: None,
        })
        .unwrap();

        // Unflushed `PendingEdge` inside savepoint dropped WITHOUT flushing (kills `record_pending_edge` `!`):
        {
            let mut g_unflushed = ctx.begin_savepoint_guard().unwrap();
            assert_eq!(g_unflushed.depth(), 1);
            g_unflushed
                .exec(&WireOp::Link {
                    rel_kind: "dep".into(),
                    source: EntityTarget::ExternalId("sp-b".into()),
                    target: EntityTarget::ExternalId("edge-dst".into()),
                    weight: Some(4.0f64.to_bits()),
                    info: None,
                })
                .unwrap();
            {
                let g2 = g_unflushed.begin_savepoint_guard().unwrap();
                assert_eq!(g2.depth(), 2);
                drop(g2);
            }
            drop(g_unflushed);
        }

        // Nested savepoint mutates PendingEntity(Some), PendingEdge(None), then flushes RoundEntity/TotalEntity(Some),
        // RoundEdge/TotalEdge(Some/None), touches `User` (sets round_touched_dirty), and drops to roll back!
        {
            let mut g = ctx.begin_savepoint_guard().unwrap();
            assert_eq!(g.depth(), 1);
            g.exec(&WireOp::Patch {
                target: EntityTarget::ExternalId("sp-a".into()),
                fields: vec![("title".into(), CanonicalValue::String("inner-aborted".into()))],
            })
            .unwrap();
            g.exec(&WireOp::Create {
                type_name: "User".into(),
                external_id: Some("u-aborted".into()),
                fields: vec![("name".into(), CanonicalValue::String("rolled".into()))],
            })
            .unwrap();
            g.exec(&WireOp::Unlink {
                rel_kind: Some("dep".into()),
                source: EntityTarget::ExternalId("sp-a".into()),
                target: Some(EntityTarget::ExternalId("sp-b".into())),
            })
            .unwrap();
            g.exec(&WireOp::Link {
                rel_kind: "dep".into(),
                source: EntityTarget::ExternalId("sp-a".into()),
                target: EntityTarget::ExternalId("extra-unset".into()),
                weight: Some(3.0f64.to_bits()),
                info: None,
            })
            .unwrap();
            g.flush_projections().unwrap();
            drop(g);
        }

        // Also test `RoundReplaced` undo when a savepoint aborts after `take_hook_round`:
        {
            let mut g = ctx.begin_savepoint_guard().unwrap();
            let round = g.take_hook_round().unwrap();
            assert!(round.is_some());
            assert_eq!(g.entity_deltas().len(), 2);
            drop(g);
        }
        // `RoundReplaced` undo restored `round_deltas` AND cleared `active_hook_deltas`!
        let restored_round = ctx.take_hook_round().unwrap().expect("RoundReplaced undo must restore round_deltas");
        assert_eq!(restored_round.entity_deltas.len(), 2);

        // Outer commits cleanly; verify `User` hook did NOT fire and outer deltas reflect exact pre-savepoint state!
        let (_, _, summary) = ctx.finish_and_commit(true).unwrap().expect("dirty commit");
        let sum = summary.unwrap();
        assert_eq!(user_hook_calls.load(Ordering::SeqCst), 0, "aborted savepoint User must NOT trigger User hook");
        assert!(!sum.touched_types.contains(user_tid));
        assert!(eng.get_row("u-aborted").unwrap().is_none());
        let sp_a = eng.get_row("sp-a").unwrap().unwrap();
        assert_eq!(sp_a.fields.get("title"), Some(&CanonicalValue::String("outer-a-pending".into())));
        assert_eq!(sum.edge_deltas.len(), 2, "both outer edges preserved and inner edges aborted");
    }
}

/// The sample schema and `extra` types that have a name.
fn with_types(extra: impl IntoIterator<Item = String>) -> RawSchema {
    let mut schema = sample_schema();
    for ty in extra {
        let name = RawField { kind: RawFieldKind::String, optional: false, nullable: false };
        let fields = BTreeMap::from([("name".into(), name)]);
        schema.types.insert(ty, RawType { fields, ..RawType::default() });
    }
    schema
}

fn create_with(type_name: String, field: &str, value: String) -> WireOp {
    WireOp::Create { type_name, external_id: None, fields: vec![(field.into(), CanonicalValue::String(value))] }
}

/// An engine that goes on after the store lost some of its commits answers as one that was opened then, whether the
/// commits changed rows or the schema, and also if it does not know what became of a commit.
#[test]
fn an_engine_that_lived_through_a_loss_answers_as_a_new_one() {
    let mut losses = 0;
    for seed in 0..60 {
        let mut rng = SimRng::seeded(seed);
        let store = SimKvStore::new(SimKvConfig::default());
        let engine = Engine::open(store.clone(), SimClock::new(1_700_000_000_000)).unwrap();
        engine.set_schema(&sample_schema()).unwrap();
        engine.sync().unwrap();
        let mut unknown = false;
        for step in 0..40 {
            engine.clock().advance_ms(10);
            if rng.gen_range(6) == 0 {
                store.inject_unknown_commit(rng.gen_bool(1, 2));
                unknown = true;
            }
            let done = match rng.gen_range(5) {
                0 | 1 => engine.execute_batch(&[create_with("Task".into(), "title", format!("T{step}"))]).map(drop),
                2 => {
                    let extra = rng.gen_range(4);
                    engine.set_schema(&with_types((0..extra).map(|n| format!("Extra{n}")))).map(drop)
                }
                3 => {
                    let ty = format!("Extra{}", rng.gen_range(4));
                    engine.execute_batch(&[create_with(ty, "name", format!("E{step}"))]).map(drop)
                }
                _ => match engine.list_by_type("Task", true).unwrap() {
                    rows if rows.is_empty() => Ok(()),
                    rows => {
                        let target = EntityTarget::ExternalId(rows[rng.gen_range(rows.len())].id.clone());
                        engine.execute_batch(&[WireOp::Destroy { target }]).map(drop)
                    }
                },
            };
            match done.map_err(|err| err.code) {
                Ok(()) | Err(ErrorCode::UnknownType | ErrorCode::TypeArchived) => {}
                Err(ErrorCode::DurabilityFailed) if unknown => unknown = false,
                Err(code) => panic!("seed {seed} step {step}: {code:?}"),
            }
            if rng.gen_range(5) == 0 {
                engine.sync().unwrap();
            }
            if rng.gen_range(6) == 0 {
                let newest = store.last_txnid().unwrap();
                losses += usize::from(store.crash_power_loss_at_random(&mut rng) < newest);
            }
            let new = Engine::open(store.clone(), SimClock::new(1_700_000_000_000)).unwrap();
            for ty in ["Task", "Extra0", "Extra1", "Extra2", "Extra3"] {
                let rows = |engine: &Engine<SimKvStore, SimClock>| match engine.list_by_type(ty, true) {
                    Ok(rows) => Ok(rows.into_iter().map(|row| (row.id, row.type_name, row.fields)).collect::<Vec<_>>()),
                    Err(err) => Err(err.code),
                };
                assert_eq!(rows(&engine), rows(&new), "seed {seed} step {step}: {ty}");
            }
        }
    }
    assert!(losses > 100, "{losses}");
}
