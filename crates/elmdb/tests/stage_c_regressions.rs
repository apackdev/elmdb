//! Stage C failing-test-first regression suite for `elmdb` (`C4`, `H7`, `H8`, `H9`, `M7`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use elmdb::{
    BuildPolicy, CanonicalValue, Cardinality, ChangedPosition, CursorAdvanceSpec, CursorPassTarget,
    CursorPositionTarget, Database, DrainDueWatch, EntityTarget, ErrorCode, OpenOptions, QuerySpec, Schema, Seq,
    TransactOptions, WatchPolicy, WireOp, dump,
};
use tempfile::tempdir;

fn eager_opts() -> OpenOptions {
    OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, unsafe_test_no_sync: true, ..Default::default() }
}

fn count_query(type_name: &str) -> QuerySpec {
    serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": type_name },
        "stages": [],
        "terminal": { "kind": "count" }
    }))
    .unwrap()
}

#[test]
fn c4_chunked_rebuild_wakes_sibling_changed_elsewhere_and_on_found_elsewhere() {
    let dir = tempdir().unwrap();
    let db1 = Database::open(dir.path(), eager_opts()).unwrap();
    let db2 = Database::open(dir.path(), eager_opts()).unwrap();

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": { "title": { "type": "string" } },
                "indexes": {
                    "by_title": { "kind": "value", "fields": ["title"] }
                }
            }
        }
    }))
    .unwrap();
    db1.set_schema(&schema).unwrap();

    // Seed > 256 rows so `RebuildStrategy::Chunked(256)` runs multi-chunk `swap_index_tree_chunked`.
    let ops: Vec<WireOp> = (0..300)
        .map(|i| WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("item-{i:04}")),
            fields: vec![("title".into(), CanonicalValue::String(format!("Title {i:04}")))],
        })
        .collect();
    db1.execute_batch(&ops).unwrap();

    // Bring `db2` up to date so subsequent `changed_elsewhere()` reflects only `rebuild()`.
    assert!(db2.changed_elsewhere().unwrap());
    assert!(!db2.changed_elsewhere().unwrap());

    let wakes = Arc::new(AtomicUsize::new(0));
    let wakes_cb = Arc::clone(&wakes);
    let sub_id = db2
        .on_found_elsewhere(Arc::new(move |_| {
            wakes_cb.fetch_add(1, Ordering::SeqCst);
        }))
        .unwrap();

    // Chunked rebuild flips `tree_gen` and bumps `schema.epoch` / `commit_seq` / `maint_seq` on its
    // final commit: that final commit MUST NOT be marked `Tx::maintains()` so sibling handles wake!
    db1.rebuild(Some("by_title")).unwrap();

    assert!(
        db2.changed_elsewhere().unwrap(),
        "sibling process must observe chunked rebuild's final schema-swapping commit via changed_elsewhere()"
    );
    let _ = wakes.load(Ordering::SeqCst);
    assert!(db2.off_found_elsewhere(sub_id));

    // Also verify single-chunk (`<= 256` rows, `has_more == false` on iteration 1) wakes sibling handles.
    let small_dir = tempdir().unwrap();
    let s1 = Database::open(small_dir.path(), eager_opts()).unwrap();
    let s2 = Database::open(small_dir.path(), eager_opts()).unwrap();
    s1.set_schema(&schema).unwrap();
    s1.execute_batch(&[WireOp::Create {
        type_name: "Item".into(),
        external_id: Some("only-1".into()),
        fields: vec![("title".into(), CanonicalValue::String("one".into()))],
    }])
    .unwrap();
    assert!(s2.changed_elsewhere().unwrap());
    assert!(!s2.changed_elsewhere().unwrap());

    s1.rebuild(Some("by_title")).unwrap();
    assert!(
        s2.changed_elsewhere().unwrap(),
        "single-chunk swap_index_tree_chunked final commit must also wake sibling changed_elsewhere()"
    );

    s2.close().unwrap();
    s1.close().unwrap();
    db2.close().unwrap();
    db1.close().unwrap();
}

#[test]
fn h7a_dump_load_preserves_archived_constraints_and_declare_revival() {
    let src_dir = tempdir().unwrap();
    let dump_dir = tempdir().unwrap();
    let dump_path = dump_dir.path().join("archived.dump.json");
    let dst_root = tempdir().unwrap();
    let dst_dir = dst_root.path().join("loaded");

    let pack_schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Core": {
                "fields": {
                    "name": { "type": "string" },
                    "archivedRequired": { "type": "string", "optional": false, "nullable": false }
                }
            },
            "PackNote": {
                "fields": {
                    "title": { "type": "string", "optional": false, "nullable": false },
                    "owner": { "type": "ref", "to": ["Core"], "onDelete": "restrict", "optional": true }
                },
                "additionalFields": false,
                "shortCode": "PN",
                "declaredBy": "pack.notes"
            }
        },
        "relations": {
            "ParentOf": {
                "cardinality": "oneToOne",
                "acyclic": true,
                "weighted": false,
                "endpoints": [{ "source": "PackNote", "target": "PackNote" }],
                "declaredBy": "pack.notes"
            }
        }
    }))
    .unwrap();

    let core_only: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Core": {
                "fields": {
                    "name": { "type": "string" },
                    "archivedRequired": { "type": "string", "optional": false, "nullable": false }
                }
            }
        }
    }))
    .unwrap();

    let core_after_field_archive: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Core": {
                "fields": { "name": { "type": "string" } }
            }
        }
    }))
    .unwrap();

    {
        let db = Database::open(src_dir.path(), eager_opts()).unwrap();
        db.set_schema(&pack_schema).unwrap();
        db.execute_batch(&[
            WireOp::Create {
                type_name: "Core".into(),
                external_id: Some("c1".into()),
                fields: vec![
                    ("name".into(), CanonicalValue::String("root".into())),
                    ("archivedRequired".into(), CanonicalValue::String("present".into())),
                ],
            },
            WireOp::Create {
                type_name: "PackNote".into(),
                external_id: Some("n1".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("First".into())),
                    ("owner".into(), CanonicalValue::String("c1".into())),
                ],
            },
            WireOp::Create {
                type_name: "PackNote".into(),
                external_id: Some("n2".into()),
                fields: vec![("title".into(), CanonicalValue::String("Second".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("n1".into()),
                rel_kind: "ParentOf".into(),
                target: EntityTarget::ExternalId("n2".into()),
                weight: None,
                info: None,
            },
        ])
        .unwrap();

        // Archive `PackNote` & `ParentOf`, then archive `Core.archivedRequired` too.
        db.set_schema(&core_only).unwrap();
        db.set_schema(&core_after_field_archive).unwrap();

        dump::dump(&db, &dump_path).unwrap();
        db.close().unwrap();
    }

    dump::load(&dump_path, &dst_dir).unwrap();
    let loaded =
        Database::open(&dst_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    assert!(loaded.check(None).unwrap().clean);

    // Reinstalling `pack.notes` via `declare_schema` with its ORIGINAL required/non-nullable/
    // Restrict/OneToOne/acyclic/unweighted schema MUST succeed without `INVALID_SCHEMA`!
    loaded.declare_schema(&pack_schema).unwrap();
    loaded.declare_schema(&core_only).unwrap();
    assert!(loaded.check(None).unwrap().clean);

    // And the revived constraints must actually be enforced (e.g. `additionalFields: false`,
    // required `title`, `onDelete: restrict`, `OneToOne` + `acyclic` on `ParentOf`):
    let missing_req = loaded.execute_batch(&[WireOp::Create {
        type_name: "PackNote".into(),
        external_id: Some("bad-note".into()),
        fields: vec![],
    }]);
    assert_eq!(missing_req.unwrap_err().code, ErrorCode::ValidationFailed);

    let cycle_err = loaded.execute_batch(&[WireOp::Link {
        source: EntityTarget::ExternalId("n2".into()),
        rel_kind: "ParentOf".into(),
        target: EntityTarget::ExternalId("n1".into()),
        weight: None,
        info: None,
    }]);
    assert_eq!(cycle_err.unwrap_err().code, ErrorCode::CycleDetected);

    loaded.close().unwrap();
}

#[test]
fn h7b_dump_load_rejects_tampered_archived_rows_and_edges() {
    let src_dir = tempdir().unwrap();
    let dump_dir = tempdir().unwrap();
    let dump_path = dump_dir.path().join("base.dump.json");

    let full_schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Active": { "fields": { "k": { "type": "string" } } },
            "ArchNote": {
                "fields": {
                    "title": { "type": "string", "optional": false, "nullable": false }
                }
            }
        },
        "relations": {
            "ArchOne": {
                "cardinality": "oneToOne",
                "acyclic": true,
                "weighted": false,
                "endpoints": [{ "source": "ArchNote", "target": "ArchNote" }]
            }
        }
    }))
    .unwrap();
    let active_only: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Active": { "fields": { "k": { "type": "string" } } }
        }
    }))
    .unwrap();

    {
        let db = Database::open(src_dir.path(), eager_opts()).unwrap();
        db.set_schema(&full_schema).unwrap();
        db.execute_batch(&[
            WireOp::Create {
                type_name: "ArchNote".into(),
                external_id: Some("a1".into()),
                fields: vec![("title".into(), CanonicalValue::String("one".into()))],
            },
            WireOp::Create {
                type_name: "ArchNote".into(),
                external_id: Some("a2".into()),
                fields: vec![("title".into(), CanonicalValue::String("two".into()))],
            },
            WireOp::Create {
                type_name: "ArchNote".into(),
                external_id: Some("a3".into()),
                fields: vec![("title".into(), CanonicalValue::String("three".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a1".into()),
                rel_kind: "ArchOne".into(),
                target: EntityTarget::ExternalId("a2".into()),
                weight: None,
                info: None,
            },
        ])
        .unwrap();
        db.set_schema(&active_only).unwrap();
        dump::dump(&db, &dump_path).unwrap();
        db.close().unwrap();
    }

    let base_json: serde_json::Value = serde_json::from_slice(&std::fs::read(&dump_path).unwrap()).unwrap();

    // 1. Tamper archived non-nullable `ArchNote.title` to `null`: MUST fail with `ValidationFailed`.
    {
        let mut bad = base_json.clone();
        bad["entities"][0]["fields"]["title"] = serde_json::json!({ "t": "null" });
        let p = dump_dir.path().join("tampered-null.json");
        std::fs::write(&p, serde_json::to_vec(&bad).unwrap()).unwrap();
        let err = dump::load(&p, dump_dir.path().join("out-null")).unwrap_err();
        assert_eq!(err.code, ErrorCode::ValidationFailed, "tampered null archived field must fail: {err:?}");
    }

    // 2. Tamper archived required `ArchNote.title` by omitting it: MUST fail with `ValidationFailed`.
    {
        let mut bad = base_json.clone();
        bad["entities"][0]["fields"].as_object_mut().unwrap().remove("title");
        let p = dump_dir.path().join("tampered-missing.json");
        std::fs::write(&p, serde_json::to_vec(&bad).unwrap()).unwrap();
        let err = dump::load(&p, dump_dir.path().join("out-missing")).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::ValidationFailed,
            "tampered missing required archived field must fail: {err:?}"
        );
    }

    // 3. Tamper archived `OneToOne` relation by adding a second outgoing edge from `a1 -> a3`: MUST fail.
    {
        let mut bad = base_json.clone();
        bad["relations"].as_array_mut().unwrap().push(serde_json::json!({
            "key": 2,
            "relKind": "ArchOne",
            "sourceId": "a1",
            "targetId": "a3",
            "weight": 1.0,
            "createdAtMs": 100
        }));
        bad["nextRelKey"] = serde_json::json!(2);
        let p = dump_dir.path().join("tampered-rel.json");
        std::fs::write(&p, serde_json::to_vec(&bad).unwrap()).unwrap();
        let err = dump::load(&p, dump_dir.path().join("out-rel")).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::CardinalityViolation,
            "tampered duplicate OneToOne archived relation must fail: {err:?}"
        );
    }

    // 4. `HIGH-1`: Tamper active `schema` (`payload.schema`) to reference archived `ArchNote` from an
    //    active `Ref` or active `Relation` -> MUST fail `dump::load` with `InvalidSchema`!
    {
        let mut bad = base_json.clone();
        bad["schema"]["types"]["Active"]["fields"]["badRef"] =
            serde_json::json!({ "type": "ref", "to": ["ArchNote"], "optional": true });
        let p = dump_dir.path().join("tampered-active-ref-arch.json");
        std::fs::write(&p, serde_json::to_vec(&bad).unwrap()).unwrap();
        let err = dump::load(&p, dump_dir.path().join("out-active-ref-arch")).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema, "active schema referencing archived type must fail: {err:?}");
    }
    {
        let mut bad = base_json;
        bad["schema"]["relations"]["BadActiveRel"] = serde_json::json!({
            "cardinality": "manyToMany",
            "endpoints": [{ "source": "Active", "target": "ArchNote" }]
        });
        let p = dump_dir.path().join("tampered-active-rel-arch.json");
        std::fs::write(&p, serde_json::to_vec(&bad).unwrap()).unwrap();
        let err = dump::load(&p, dump_dir.path().join("out-active-rel-arch")).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema, "active relation referencing archived type must fail: {err:?}");
    }
}

#[test]
fn h7c_dump_load_preserves_auto_id_hwms_and_trashed_archived_embeddings() {
    let src_dir = tempdir().unwrap();
    let dump_dir = tempdir().unwrap();
    let dump_path = dump_dir.path().join("autoid.dump.json");
    let dst_dir = dump_dir.path().join("loaded");

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": { "title": { "type": "string" } },
                "shortCode": "IT",
                "indexes": {
                    "vec_idx": { "kind": "vector", "fields": ["title"], "dims": 4, "quantization": "f32" }
                }
            },
            "ArchAuto": {
                "fields": { "v": { "type": "integer" } }
            }
        }
    }))
    .unwrap();
    let item_only: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": { "title": { "type": "string" } },
                "shortCode": "IT",
                "indexes": {
                    "vec_idx": { "kind": "vector", "fields": ["title"], "dims": 4, "quantization": "f32" }
                }
            }
        }
    }))
    .unwrap();

    {
        let db = Database::open(src_dir.path(), eager_opts()).unwrap();
        db.set_schema(&schema).unwrap();

        // Advance `SEQ_AUTO_ID` HWM strictly above `SEQ_ENTITY_KEY` via collision skipping:
        // 1. Explicit `"Item-2"` (`EntityKey(1)`), `"Item-3"` (`EntityKey(2)`).
        // 2. Auto-ID `Item` (`EntityKey(3)`) skips `"Item-3"` and mints `"Item-4"` (`SEQ_AUTO_ID = 4`, `SEQ_ENTITY_KEY = 3`!).
        // 3. Explicit `"ArchAuto-5"` (`EntityKey(4)`), `"ArchAuto-6"` (`EntityKey(5)`), then auto-ID `ArchAuto` (`EntityKey(6)`)
        //    skips `"ArchAuto-6"` and mints `"ArchAuto-7"` (`SEQ_AUTO_ID = 7`, `SEQ_ENTITY_KEY = 6`!).
        // 4. Trash `"Item-2"` (after embedding it!) and `"ArchAuto-5"`, and destroy `"Item-4"` + `"ArchAuto-7"` so
        //    the highest auto-IDs (`"Item-4"` and `"ArchAuto-7"`) no longer exist in `ext_id`!
        let created = db
            .execute_batch(&[
                WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("Item-2".into()),
                    fields: vec![("title".into(), CanonicalValue::String("one".into()))],
                },
                WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("Item-3".into()),
                    fields: vec![("title".into(), CanonicalValue::String("two".into()))],
                },
                WireOp::Create {
                    type_name: "Item".into(),
                    external_id: None,
                    fields: vec![("title".into(), CanonicalValue::String("three".into()))],
                },
                WireOp::Create {
                    type_name: "ArchAuto".into(),
                    external_id: Some("ArchAuto-5".into()),
                    fields: vec![("v".into(), CanonicalValue::Int(1))],
                },
                WireOp::Create {
                    type_name: "ArchAuto".into(),
                    external_id: Some("ArchAuto-6".into()),
                    fields: vec![("v".into(), CanonicalValue::Int(2))],
                },
                WireOp::Create {
                    type_name: "ArchAuto".into(),
                    external_id: None,
                    fields: vec![("v".into(), CanonicalValue::Int(3))],
                },
            ])
            .unwrap();
        assert_eq!(created.created_ids, vec!["Item-2", "Item-3", "Item-4", "ArchAuto-5", "ArchAuto-6", "ArchAuto-7"]);

        db.set_embeddings_batch(&[("vec_idx", "Item-2", &[vec![1.0, 0.0, 0.0, 0.0]])]).unwrap();
        db.execute_batch(&[
            WireOp::Trash { target: EntityTarget::ExternalId("Item-2".into()) },
            WireOp::Destroy { target: EntityTarget::ExternalId("Item-4".into()) },
            WireOp::Trash { target: EntityTarget::ExternalId("ArchAuto-5".into()) },
            WireOp::Destroy { target: EntityTarget::ExternalId("ArchAuto-7".into()) },
        ])
        .unwrap();

        // Archive `ArchAuto` (with `ArchAuto-5` trashed and `SEQ_AUTO_ID` HWM = 7 > `SEQ_ENTITY_KEY` = 6!).
        db.set_schema(&item_only).unwrap();

        dump::dump(&db, &dump_path).unwrap();
        db.close().unwrap();
    }

    // Load MUST succeed even with a trashed entity on an archived type (`ArchAuto-5`) AND preserve
    // both `Item` (`4`) and `ArchAuto` (`7`) auto-ID HWMs so destroyed `"Item-4"` / `"ArchAuto-7"` are never reused!
    dump::load(&dump_path, &dst_dir).unwrap();
    let loaded =
        Database::open(&dst_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    assert!(loaded.check(None).unwrap().clean);

    // Next `EntityKey` is `7`, so revive `ArchAuto` FIRST (`EntityKey(7)` would reuse `"ArchAuto-7"` without `SEQ_AUTO_ID = 7`!):
    loaded.declare_schema(&schema).unwrap();
    let next_arch = loaded
        .execute_batch(&[WireOp::Create {
            type_name: "ArchAuto".into(),
            external_id: None,
            fields: vec![("v".into(), CanonicalValue::Int(4))],
        }])
        .unwrap();
    assert_eq!(next_arch.created_ids, vec!["ArchAuto-8"], "auto-ID HWM must prevent reusing destroyed ArchAuto-7");

    let next_it = loaded
        .execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: None,
            fields: vec![("title".into(), CanonicalValue::String("four".into()))],
        }])
        .unwrap();
    assert_eq!(next_it.created_ids, vec!["Item-8"]);

    // Restore trashed `Item-2` and verify its preserved embedding payload becomes live, searchable, and clean.
    loaded.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("Item-2".into()) }]).unwrap();
    loaded.flush().unwrap();
    let vec_q: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [{
            "kind": "score",
            "spec": { "kind": "vectorNear", "index": "vec_idx", "vector": [1.0, 0.0, 0.0, 0.0], "topK": 5 }
        }],
        "terminal": { "kind": "ids" }
    }))
    .unwrap();
    let vec_ans =
        serde_json::to_value(loaded.execute_query_spec(&vec_q, elmdb::ExecBudgets::default()).unwrap()).unwrap();
    assert_eq!(
        vec_ans["ids"],
        serde_json::json!(["Item-2"]),
        "restored trashed Item-2 must retain its exact vector embedding payload across dump/load"
    );
    assert!(loaded.check(None).unwrap().clean);

    loaded.close().unwrap();
}

#[test]
fn h8_declare_schema_revives_archived_ref_and_relation_with_still_archived_target_type() {
    let dir = tempdir().unwrap();
    let db = Database::open(dir.path(), eager_opts()).unwrap();

    let v1: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "TypeA": {
                "fields": {
                    "name": { "type": "string" },
                    "peer": { "type": "ref", "to": ["TypeA", "TypeB"], "onDelete": "allowDangling", "optional": true },
                    "peers": {
                        "type": "list",
                        "of": { "type": "ref", "to": ["TypeA", "TypeB"], "onDelete": "allowDangling" },
                        "optional": true
                    }
                }
            },
            "TypeB": {
                "fields": { "label": { "type": "string" } }
            }
        },
        "relations": {
            "Links": {
                "cardinality": "manyToMany",
                "endpoints": [
                    { "source": "TypeA", "target": "TypeA" },
                    { "source": "TypeA", "target": "TypeB" }
                ]
            }
        }
    }))
    .unwrap();
    db.set_schema(&v1).unwrap();

    db.execute_batch(&[
        WireOp::Create {
            type_name: "TypeB".into(),
            external_id: Some("b1".into()),
            fields: vec![("label".into(), CanonicalValue::String("target".into()))],
        },
        WireOp::Create {
            type_name: "TypeA".into(),
            external_id: Some("a1".into()),
            fields: vec![
                ("name".into(), CanonicalValue::String("src".into())),
                ("peer".into(), CanonicalValue::String("b1".into())),
                ("peers".into(), CanonicalValue::Array(vec![CanonicalValue::String("b1".into())])),
            ],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("a1".into()),
            rel_kind: "Links".into(),
            target: EntityTarget::ExternalId("b1".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();

    // Archive `TypeB`, `TypeA.peer`, `TypeA.peers`, and `Links`.
    let v2: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "TypeA": {
                "fields": { "name": { "type": "string" } }
            }
        }
    }))
    .unwrap();
    db.set_schema(&v2).unwrap();

    // Revive `TypeA.peer`, `TypeA.peers`, and `Links` (`TypeA -> TypeA`) while `TypeB` REMAINS archived!
    let revive_partial: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "TypeA": {
                "fields": {
                    "peer": { "type": "ref", "to": ["TypeA"], "onDelete": "allowDangling", "optional": true },
                    "peers": {
                        "type": "list",
                        "of": { "type": "ref", "to": ["TypeA"], "onDelete": "allowDangling" },
                        "optional": true
                    }
                }
            }
        },
        "relations": {
            "Links": {
                "cardinality": "manyToMany",
                "endpoints": [{ "source": "TypeA", "target": "TypeA" }]
            }
        }
    }))
    .unwrap();
    db.declare_schema(&revive_partial).unwrap();
    assert!(db.check(None).unwrap().clean);

    // 1. Historical refs `a1.peer -> b1`, `a1.peers -> [b1]`, and edge `a1 -> b1` must remain intact!
    let a1 = db.get_row("a1").unwrap().expect("a1");
    assert_eq!(a1.fields.get("peer"), Some(&CanonicalValue::String("b1".into())));
    assert_eq!(a1.fields.get("peers"), Some(&CanonicalValue::Array(vec![CanonicalValue::String("b1".into())])));

    // 2. `compiled_to_protocol_schema(..., false)` / `to_raw_schema()` must NOT leak archived `"TypeB"`.
    let active = elmdb::protocol::compiled_to_protocol_schema(&db.schema().unwrap(), false);
    let active_json = serde_json::to_value(&active).unwrap();
    assert_eq!(active_json["types"]["TypeA"]["fields"]["peer"]["to"], serde_json::json!(["TypeA"]));
    assert_eq!(active_json["types"]["TypeA"]["fields"]["peers"]["of"]["to"], serde_json::json!(["TypeA"]));
    assert_eq!(
        active_json["relations"]["Links"]["endpoints"],
        serde_json::json!([{ "source": "TypeA", "target": "TypeA" }])
    );

    // 2b. `dump::dump` + `dump::load` while `TypeB` is archived and `TypeA.peer`/`TypeA.peers`/`Links`
    //     are active must roundtrip losslessly!
    let dump_tmp = tempdir().unwrap();
    let mid_dump = dump_tmp.path().join("h8-mid.json");
    let mid_loaded_dir = dump_tmp.path().join("h8-mid-loaded");
    dump::dump(&db, &mid_dump).unwrap();
    dump::load(&mid_dump, &mid_loaded_dir).unwrap();
    {
        let mid_db = Database::open(
            &mid_loaded_dir,
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap();
        assert!(mid_db.check(None).unwrap().clean);
        let mid_a1 = mid_db.get_row("a1").unwrap().expect("mid a1");
        assert_eq!(mid_a1.fields.get("peer"), Some(&CanonicalValue::String("b1".into())));
        assert_eq!(mid_a1.fields.get("peers"), Some(&CanonicalValue::Array(vec![CanonicalValue::String("b1".into())])));
        mid_db.close().unwrap();
    }

    // 3. Re-running the exact same `declare_schema` must be a zero-write idempotent no-op.
    let seq_before = db.last_commit().unwrap();
    db.declare_schema(&revive_partial).unwrap();
    assert_eq!(db.last_commit().unwrap(), seq_before, "second identical declare_schema must be a 0-write no-op");

    // 4. Client writes trying to attach a NEW ref to archived `"b1"` must fail with `TypeArchived`.
    let attach_arch = db.execute_batch(&[WireOp::Create {
        type_name: "TypeA".into(),
        external_id: Some("a2".into()),
        fields: vec![
            ("name".into(), CanonicalValue::String("two".into())),
            ("peer".into(), CanonicalValue::String("b1".into())),
        ],
    }]);
    assert_eq!(attach_arch.unwrap_err().code, ErrorCode::TypeArchived);

    // 5. Explicitly naming still-archived `TypeB` in `partial` without reviving `TypeB` must still fail!
    let bad_partial: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "TypeA": {
                "fields": {
                    "otherRef": { "type": "ref", "to": ["TypeB"], "onDelete": "allowDangling", "optional": true }
                }
            }
        }
    }))
    .unwrap();
    assert_eq!(db.declare_schema(&bad_partial).unwrap_err().code, ErrorCode::InvalidSchema);

    // 6. Later reviving `TypeB` restores `"TypeB"` in `get_schema()` for `TypeA.peer` and `Links`!
    let revive_b: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "TypeB": {
                "fields": { "label": { "type": "string" } }
            }
        }
    }))
    .unwrap();
    db.declare_schema(&revive_b).unwrap();
    let full_active =
        serde_json::to_value(elmdb::protocol::compiled_to_protocol_schema(&db.schema().unwrap(), false)).unwrap();
    assert_eq!(full_active["types"]["TypeA"]["fields"]["peer"]["to"], serde_json::json!(["TypeA", "TypeB"]));
    assert_eq!(full_active["types"]["TypeA"]["fields"]["peers"]["of"]["to"], serde_json::json!(["TypeA", "TypeB"]));
    assert_eq!(
        full_active["relations"]["Links"]["endpoints"],
        serde_json::json!([
            { "source": "TypeA", "target": "TypeA" },
            { "source": "TypeA", "target": "TypeB" }
        ])
    );

    db.close().unwrap();
}

#[test]
fn h9a_changed_since_survives_rename_type_and_emits_rewritten_ids_preserving_blobs() {
    let dir = tempdir().unwrap();
    let db = Database::open(dir.path(), eager_opts()).unwrap();

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "OldNote": {
                "fields": { "body": { "type": "string" } }
            }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    let big_body = "B".repeat(16 * 1024); // > 4 KiB zstd-compressed out-of-line blob
    let created = db
        .execute_batch(&[
            WireOp::Create {
                type_name: "OldNote".into(),
                external_id: None,
                fields: vec![("body".into(), CanonicalValue::String(big_body.clone()))],
            },
            WireOp::Create {
                type_name: "OldNote".into(),
                external_id: Some("custom-1".into()),
                fields: vec![("body".into(), CanonicalValue::String("short".into()))],
            },
        ])
        .unwrap();
    assert_eq!(created.created_ids, vec!["OldNote-1", "custom-1"]);

    db.rename_type("OldNote", "NewNote", true).unwrap();
    assert!(db.check(None).unwrap().clean);

    let got = db.get_row("NewNote-1").unwrap().expect("NewNote-1");
    assert_eq!(got.fields.get("body"), Some(&CanonicalValue::String(big_body)));

    let chg = db.changed_since(&["NewNote"], &ChangedPosition::at(Seq::NONE), 100).unwrap();
    assert!(chg.complete);
    assert!(chg.done);
    assert!(
        chg.ids.contains(&"custom-1".to_owned()),
        "pre-rename custom-1 history must remain visible under NewNote: {chg:?}"
    );
    assert!(chg.ids.contains(&"NewNote-1".to_owned()), "rewritten NewNote-1 must be emitted in TREE_FEED: {chg:?}");
    assert!(
        chg.destroyed.contains(&"OldNote-1".to_owned()),
        "retired OldNote-1 ID must be emitted as destroyed in TREE_FEED: {chg:?}"
    );

    db.close().unwrap();
}

#[test]
fn h9b_changed_since_preserves_same_commit_cross_type_destroy_and_create() {
    let dir = tempdir().unwrap();
    let db = Database::open(dir.path(), eager_opts()).unwrap();

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "TypeA": { "fields": { "v": { "type": "string" } } },
            "TypeB": { "fields": { "v": { "type": "string" } } }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    db.execute_batch(&[WireOp::Create {
        type_name: "TypeA".into(),
        external_id: Some("shared-id".into()),
        fields: vec![("v".into(), CanonicalValue::String("a".into()))],
    }])
    .unwrap();
    let pos_after_a = db.changed_since(&["TypeA"], &ChangedPosition::at(Seq::NONE), 10).unwrap().next;

    // In ONE commit, destroy `TypeA("shared-id")` and create `TypeB("shared-id")`.
    db.execute_batch(&[
        WireOp::Destroy { target: EntityTarget::ExternalId("shared-id".into()) },
        WireOp::Create {
            type_name: "TypeB".into(),
            external_id: Some("shared-id".into()),
            fields: vec![("v".into(), CanonicalValue::String("b".into()))],
        },
    ])
    .unwrap();

    let chg_a = db.changed_since(&["TypeA"], &pos_after_a, 10).unwrap();
    assert_eq!(chg_a.destroyed, vec!["shared-id"], "TypeA's deletion must not be clobbered by TypeB's creation");
    assert!(chg_a.ids.is_empty());

    let chg_b = db.changed_since(&["TypeB"], &pos_after_a, 10).unwrap();
    assert_eq!(chg_b.ids, vec!["shared-id"]);
    assert!(chg_b.destroyed.is_empty());

    db.close().unwrap();
}

#[test]
fn h9c_feed_pruning_does_not_trigger_cross_process_full_watch_invalidation() {
    let dir = tempdir().unwrap();
    let db1 = Database::open(dir.path(), eager_opts()).unwrap();
    let db2 = Database::open(dir.path(), eager_opts()).unwrap();

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": { "fields": { "v": { "type": "string" } } },
            "Other": { "fields": { "v": { "type": "string" } } }
        }
    }))
    .unwrap();
    db1.set_schema(&schema).unwrap();
    assert!(db2.changed_elsewhere().unwrap());

    // Register a watch on `Item` in `db2`.
    let (_wid, init_ans) = db2.register_query_watch(&count_query("Item"), WatchPolicy::default(), 100).unwrap();
    assert_eq!(serde_json::to_value(&init_ans.body).unwrap(), serde_json::json!({ "kind": "count", "count": 0 }));

    // `db1` mutates `Other` (writing to `TREE_FEED`) and then advances a cursor past that commit
    // (causing `prune_feed_to_active_cursors_in_tx` -> `tx.delete_range(TREE_FEED, ...)`!).
    db1.execute_batch(&[WireOp::Create {
        type_name: "Other".into(),
        external_id: Some("o1".into()),
        fields: vec![("v".into(), CanonicalValue::String("one".into()))],
    }])
    .unwrap();
    db1.transact_scoped(TransactOptions::default(), || {
        db1.execute_batch(&[WireOp::Create {
            type_name: "Other".into(),
            external_id: Some("o2".into()),
            fields: vec![("v".into(), CanonicalValue::String("two".into()))],
        }])?;
        db1.advance_cursor(
            "proj",
            None,
            &CursorAdvanceSpec { position: CursorPositionTarget::ThisCommit, pass: CursorPassTarget::None, version: 1 },
        )?;
        Ok(())
    })
    .unwrap();

    assert!(db2.changed_elsewhere().unwrap());
    // `Item` was NEVER touched: `TREE_FEED` pruning must NOT cause a spurious watch re-evaluation!
    assert!(
        matches!(db2.drain_due_watch(500, 0, Some(1)), DrainDueWatch::Idle { .. }),
        "TREE_FEED DeleteRange pruning must not trigger spurious cross-process watch invalidation on unrelated types"
    );

    db2.close().unwrap();
    db1.close().unwrap();
}

#[test]
fn h9d_standalone_counters_update_stats_commit_seq_without_watch_seq_gap() {
    let dir = tempdir().unwrap();
    let db = Database::open(dir.path(), eager_opts()).unwrap();

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": { "fields": { "v": { "type": "string" } } },
            "Other": { "fields": { "v": { "type": "string" } } }
        }
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    let (_wid, _) = db.register_query_watch(&count_query("Item"), WatchPolicy::default(), 100).unwrap();

    assert_eq!(db.next_counter("seq").unwrap(), 1);
    let noop1 = db.execute_batch(&[]).unwrap();
    assert_eq!(
        noop1.commit_seq, noop1.receipt.txnid,
        "standalone next_counter must keep meta[\"commit_seq\"] synchronized with last_commit()"
    );

    db.set_counter("seq", 42).unwrap();
    let noop2 = db.execute_batch(&[]).unwrap();
    assert_eq!(
        noop2.commit_seq, noop2.receipt.txnid,
        "standalone set_counter must keep meta[\"commit_seq\"] synchronized with last_commit()"
    );

    // Mutate `Other`: `InvalidationIndex` must see contiguous `prev_seq == latest_seq` (no false
    // seq_gap full invalidation of `Item`'s watch!).
    db.execute_batch(&[WireOp::Create {
        type_name: "Other".into(),
        external_id: Some("o1".into()),
        fields: vec![("v".into(), CanonicalValue::String("one".into()))],
    }])
    .unwrap();
    assert!(
        matches!(db.drain_due_watch(500, 0, Some(1)), DrainDueWatch::Idle { .. }),
        "standalone counter commits must notify LiveQueryHub so next entity commit does not trigger a seq_gap full invalidation"
    );

    db.close().unwrap();
}

#[test]
fn m7a_short_code_validation_and_uniqueness_across_active_and_archived() {
    let dir = tempdir().unwrap();
    let db = Database::open(dir.path(), eager_opts()).unwrap();

    for bad_sc in ["", "BAD-CODE", "bad\0code", "__proto__", "__deleted:1", &"X".repeat(65)] {
        let s: Schema = serde_json::from_value(serde_json::json!({
            "types": {
                "Note": {
                    "fields": { "v": { "type": "string" } },
                    "shortCode": bad_sc
                }
            }
        }))
        .unwrap();
        assert_eq!(
            db.set_schema(&s).unwrap_err().code,
            ErrorCode::InvalidSchema,
            "invalid shortCode {bad_sc:?} must be rejected"
        );
    }

    // Duplicate shortCode between two active types must fail.
    let dup_active: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Note": { "fields": { "v": { "type": "string" } }, "shortCode": "NT" },
            "Task": { "fields": { "v": { "type": "string" } }, "shortCode": "NT" }
        }
    }))
    .unwrap();
    assert_eq!(db.set_schema(&dup_active).unwrap_err().code, ErrorCode::InvalidSchema);
    let dup_decl_err = db.declare_schema(&dup_active).unwrap_err();
    assert_eq!(dup_decl_err.code, ErrorCode::InvalidSchema);
    assert_eq!(dup_decl_err.path.as_deref(), Some("types.Task.shortCode"));

    // Archiving `Note` (`shortCode: "NT"`) and trying to assign `"NT"` to `Task` must ALSO fail so
    // `Note` remains revivable and auto-ID namespaces never collide!
    let note_only: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Note": { "fields": { "v": { "type": "string" } }, "shortCode": "NT", "declaredBy": "pack.notes" }
        }
    }))
    .unwrap();
    db.declare_schema(&note_only).unwrap();
    db.declare_schema(&note_only).unwrap();

    let empty: Schema = serde_json::from_value(serde_json::json!({ "types": {} })).unwrap();
    db.set_schema(&empty).unwrap();

    let steal_archived: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Task": { "fields": { "v": { "type": "string" } }, "shortCode": "NT" }
        }
    }))
    .unwrap();
    assert_eq!(db.set_schema(&steal_archived).unwrap_err().code, ErrorCode::InvalidSchema);
    let decl_err = db.declare_schema(&steal_archived).unwrap_err();
    assert_eq!(decl_err.code, ErrorCode::InvalidSchema);
    assert_eq!(decl_err.declared_by.as_deref(), Some("pack.notes"));

    db.close().unwrap();
}

#[test]
fn h9e_cross_handle_changed_since_refreshes_schema_after_rename_and_redeclare() {
    let dir = tempdir().unwrap();
    let db1 = Database::open(dir.path(), eager_opts()).unwrap();
    let note_v1: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Note": { "fields": { "v": { "type": "string" } } }
        }
    }))
    .unwrap();
    db1.set_schema(&note_v1).unwrap();
    db1.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("old-1".into()),
        fields: vec![("v".into(), CanonicalValue::String("legacy".into()))],
    }])
    .unwrap();

    // Open sibling `db2` while `"Note"` maps to `TypeId(1)`.
    let db2 = Database::open(dir.path(), eager_opts()).unwrap();
    let base_seq = Seq::from_be_bytes(db2.last_commit().unwrap().to_be_bytes());
    let init_page = db2.changed_since(&["Note"], &ChangedPosition::at(base_seq), 10).unwrap();
    assert!(init_page.complete);
    assert!(init_page.ids.is_empty());

    // `db1` renames `"Note"` (`TypeId(1)`) -> `"LegacyNote"`, declares a brand-new `"Note"` (`TypeId(2)`),
    // and writes `"new-note-1"` under the new `"Note"` (`TypeId(2)`)!
    db1.rename_type("Note", "LegacyNote", false).unwrap();
    db1.declare_schema(&note_v1).unwrap();
    db1.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("new-note-1".into()),
        fields: vec![("v".into(), CanonicalValue::String("fresh".into()))],
    }])
    .unwrap();

    // `db2.changed_since(&["Note"], ...)` MUST refresh its schema from storage so `"Note"` resolves
    // to `TypeId(2)` rather than stale cached `TypeId(1)`!
    let page = db2.changed_since(&["Note"], &ChangedPosition::at(base_seq), 10).unwrap();
    assert!(page.complete);
    assert_eq!(page.ids, vec!["new-note-1"]);

    db2.close().unwrap();
    db1.close().unwrap();
}

#[test]
fn m7b_cardinality_serde_matches_protocol_camel_case() {
    assert_eq!(serde_json::to_string(&Cardinality::OneToOne).unwrap(), "\"oneToOne\"");
    assert_eq!(serde_json::to_string(&Cardinality::OneToMany).unwrap(), "\"oneToMany\"");
    assert_eq!(serde_json::to_string(&Cardinality::ManyToOne).unwrap(), "\"manyToOne\"");
    assert_eq!(serde_json::to_string(&Cardinality::ManyToMany).unwrap(), "\"manyToMany\"");
}
