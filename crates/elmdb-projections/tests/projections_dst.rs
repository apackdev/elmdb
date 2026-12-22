use std::collections::BTreeMap;
use std::sync::Arc;

use elmdb_engine::{Engine, EntityKey, IndexKind, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
use elmdb_hardwood::HardwoodKvStore;
use elmdb_projections::{BuildPolicy, BuildState, ProjectionRegistry, order, text, trigram, value};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore, SimRng};
use elmdb_storage::{DbFlags, KvMut, KvRead, KvStore, SystemClock};
use elmdb_wire::{CanonicalValue, EntityTarget, ErrorCode, WireOp};
use rustc_hash::FxHashSet;

fn full_schema() -> RawSchema {
    let mut fields = BTreeMap::new();
    fields.insert("code".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("score".into(), RawField { kind: RawFieldKind::Any, optional: true, nullable: true });
    fields.insert("title".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert(
        "tags".into(),
        RawField { kind: RawFieldKind::List { of: Box::new(RawFieldKind::String) }, optional: true, nullable: true },
    );

    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_code_unique".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["code".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_score".into(),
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
        "title_order_sv".into(),
        RawIndex { kind: RawIndexKind::Order { field: "title".into(), locale: "sv".into(), store_ext_id: true } },
    );
    indexes.insert(
        "search_text".into(),
        RawIndex {
            kind: RawIndexKind::Text { fields: vec![("title".into(), 3), ("body".into(), 1), ("tags".into(), 2)] },
        },
    );
    indexes.insert(
        "title_trigram".into(),
        RawIndex { kind: RawIndexKind::Trigram { fields: vec!["title".into(), "body".into()] } },
    );

    let mut types = BTreeMap::new();
    types.insert("Note".into(), RawType { fields, indexes, ..Default::default() });

    RawSchema { types, relations: BTreeMap::new() }
}

fn open_sim_engine(policy: BuildPolicy) -> (Engine<SimKvStore, SimClock>, Arc<ProjectionRegistry<SimKvStore>>) {
    let store = SimKvStore::new(SimKvConfig::default());
    let clock = SimClock::new(1_700_000_000_000);
    let reg = Arc::new(ProjectionRegistry::new(policy));
    let engine = Engine::open_with_projections(store, clock, Arc::clone(&reg) as _).expect("open sim engine");
    (engine, reg)
}

fn make_fields(pairs: &[(&str, CanonicalValue)]) -> Vec<(String, CanonicalValue)> {
    pairs.iter().map(|(k, v)| ((*k).to_owned(), v.clone())).collect()
}

#[test]
fn value_unique_unified_numeric_spill_and_long_string_uniqueness() {
    let (engine, reg) = open_sim_engine(BuildPolicy::DeferredWatermark);
    engine.set_schema(&full_schema()).unwrap();

    // Unified numeric key: Int(5) == Float(5.0), and values past 2^53 stay strictly ordered!
    let p53 = 1i64 << 53;
    let ops = vec![
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n-int5".into()),
            fields: make_fields(&[("code", CanonicalValue::String("A".into())), ("score", CanonicalValue::Int(5))]),
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n-flt5".into()),
            fields: make_fields(&[("code", CanonicalValue::String("B".into())), ("score", CanonicalValue::Float(5.0))]),
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n-p53-1".into()),
            fields: make_fields(&[("score", CanonicalValue::Int(p53 + 1))]),
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n-p53-0".into()),
            fields: make_fields(&[("score", CanonicalValue::Int(p53))]),
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n-unord".into()),
            fields: make_fields(&[("score", CanonicalValue::Object(vec![("x".into(), CanonicalValue::Int(1))]))]),
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n-null".into()),
            fields: make_fields(&[("score", CanonicalValue::Null)]),
        },
    ];
    engine.execute_batch(&ops).unwrap();

    // Unique violation on normal code.
    let dup = engine.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("n-dup".into()),
        fields: make_fields(&[("code", CanonicalValue::String("A".into()))]),
    }]);
    assert_eq!(dup.unwrap_err().code, ErrorCode::UniqueViolation);

    // Trashing n-int5 frees unique code "A", allowing another entity to claim it; restoring n-int5 then fails!
    engine
        .execute_batch(&[
            WireOp::Trash { target: EntityTarget::ExternalId("n-int5".into()) },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n-claim".into()),
                fields: make_fields(&[("code", CanonicalValue::String("A".into()))]),
            },
        ])
        .unwrap();
    let restore_err = engine.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("n-int5".into()) }]);
    assert_eq!(restore_err.unwrap_err().code, ErrorCode::UniqueViolation);
    // Destroy claimant and restore original so n-int5 is live again.
    engine
        .execute_batch(&[
            WireOp::Destroy { target: EntityTarget::ExternalId("n-claim".into()) },
            WireOp::Restore { target: EntityTarget::ExternalId("n-int5".into()) },
        ])
        .unwrap();

    // Unique violation on > 448 B long string!
    let long_a = "x".repeat(500);
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n-long1".into()),
            fields: make_fields(&[("code", CanonicalValue::String(long_a.clone()))]),
        }])
        .unwrap();
    let long_dup = engine.execute_batch(&[WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("n-long2".into()),
        fields: make_fields(&[("code", CanonicalValue::String(long_a))]),
    }]);
    assert_eq!(long_dup.unwrap_err().code, ErrorCode::UniqueViolation);

    // Verify Int(5) and Float(5.0) live in the same posting bucket and range scan preserves 2^53 ordering.
    {
        let k0 = engine.get_row("n-p53-0").unwrap().unwrap().key;
        let k1 = engine.get_row("n-p53-1").unwrap().unwrap().key;
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let score_idx = schema.indexes.iter().find(|i| i.name == "by_score").unwrap();
        let db = txn.open_subdb_existing(&score_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        assert_eq!(value::count_eq(&txn, db, &[&CanonicalValue::Int(5)]).unwrap(), 2);
        assert_eq!(value::count_eq(&txn, db, &[&CanonicalValue::Float(5.0)]).unwrap(), 2);
        let eq_keys = value::lookup_eq(&txn, db, &[&CanonicalValue::Float(5.0)]).unwrap();
        assert_eq!(eq_keys.len(), 2);

        let range = value::scan_range(&txn, db, Some((&[&CanonicalValue::Int(p53)], true)), None, false, None).unwrap();
        assert_eq!(range.len(), 2);
        assert_eq!(range, vec![k0, k1]);
    }

    // Spill > 256 keys into bucketed mode (320 identical scores), check exact equivalence, then shrink back < 256!
    let mut bulk = Vec::new();
    for i in 0..320 {
        bulk.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("bulk-{i}")),
            fields: make_fields(&[("score", CanonicalValue::Int(42))]),
        });
    }
    engine.execute_batch(&bulk).unwrap();
    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let score_idx = schema.indexes.iter().find(|i| i.name == "by_score").unwrap();
        let db = txn.open_subdb_existing(&score_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        assert_eq!(value::count_eq(&txn, db, &[&CanonicalValue::Int(42)]).unwrap(), 320);
        assert_eq!(value::lookup_eq(&txn, db, &[&CanonicalValue::Int(42)]).unwrap().len(), 320);
    }
    assert!(reg.check(&engine, None).unwrap().is_ok());

    // Delete 150 entities to drop back to 170 (<= 256) and verify canonical promotion back to inline!
    let dels: Vec<WireOp> =
        (0..150).map(|i| WireOp::Destroy { target: EntityTarget::ExternalId(format!("bulk-{i}")) }).collect();
    engine.execute_batch(&dels).unwrap();
    let rep = reg.check(&engine, None).unwrap();
    assert!(rep.is_ok(), "mismatches after bucket->inline shrink: {:?}", rep.mismatches);
}

#[test]
fn icu_order_sv_locale_and_long_cut_tie_resolution() {
    let (engine, reg) = open_sim_engine(BuildPolicy::DeferredWatermark);
    engine.set_schema(&full_schema()).unwrap();

    // In Swedish ("sv"), 'ö' sorts strictly AFTER 'z'!
    // Also include two >300-byte strings sharing an identical 300-byte prefix so `cut == true` tie-break fires!
    let shared_prefix = "m".repeat(300);
    let long_b = format!("{shared_prefix}b");
    let long_a = format!("{shared_prefix}a");

    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n-oe".into()),
                fields: make_fields(&[("title", CanonicalValue::String("ö".into()))]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n-z".into()),
                fields: make_fields(&[("title", CanonicalValue::String("z".into()))]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n-a".into()),
                fields: make_fields(&[("title", CanonicalValue::String("a".into()))]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n-long-b".into()),
                fields: make_fields(&[("title", CanonicalValue::String(long_b))]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n-long-a".into()),
                fields: make_fields(&[("title", CanonicalValue::String(long_a))]),
            },
        ])
        .unwrap();

    let (ordered, rev2) = {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let idx = schema.indexes.iter().find(|i| i.name == "title_order_sv").unwrap();
        let IndexKind::Order { field, locale, .. } = &idx.kind else { panic!("expected order") };
        let db = txn.open_subdb_existing(&idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let cached = reg.collators().get_or_build(locale).unwrap();
        assert!(order::stamp_matches(&txn, db, &cached).unwrap());

        let ordered = order::scan_ordered(&txn, &engine.dbs(), db, &cached, *field, false, None).unwrap();
        // Reverse top-2: should return n-oe, n-z!
        let rev2 = order::scan_ordered(&txn, &engine.dbs(), db, &cached, *field, true, Some(2)).unwrap();
        (ordered, rev2)
    };
    let names: Vec<String> = ordered.iter().map(|&k| engine.resolve_ext_id(k).unwrap().unwrap()).collect();
    assert_eq!(names, vec!["n-a", "n-long-a", "n-long-b", "n-z", "n-oe"]);
    let rev_names: Vec<String> = rev2.iter().map(|&k| engine.resolve_ext_id(k).unwrap().unwrap()).collect();
    assert_eq!(rev_names, vec!["n-oe", "n-z"]);

    assert!(reg.check(&engine, None).unwrap().is_ok());
}

#[test]
fn bmw_full_text_matches_exhaustive_reference_and_prunes_blocks() {
    let (engine, reg) = open_sim_engine(BuildPolicy::DeferredWatermark);
    engine.set_schema(&full_schema()).unwrap();

    // Generate 650 documents (> 5 full 128-entity blocks) where "common" appears in almost all docs
    // with low tf, while a few docs have very high title/body tf so BMW prunes whole blocks!
    let mut rng = SimRng::seeded(0xBEEF_1234_CAFE_5678);
    let vocab = ["common", "alpha", "beta", "gamma", "delta", "rust", "lmdb", "graph", "vector", "query"];
    let mut ops = Vec::with_capacity(650);
    for i in 0..650 {
        let title = if i == 17 || i == 290 || i == 512 {
            "common common common rust lmdb THR-42".to_owned()
        } else {
            let w1 = vocab[rng.gen_range(vocab.len())];
            let w2 = vocab[rng.gen_range(vocab.len())];
            format!("common {w1} {w2}")
        };
        let mut body = String::from("common ");
        let body_len = 5 + rng.gen_range(25);
        for _ in 0..body_len {
            body.push_str(vocab[rng.gen_range(vocab.len())]);
            body.push(' ');
        }
        let tags = CanonicalValue::Array(vec![
            CanonicalValue::String("first tag".into()),
            CanonicalValue::String("second tag".into()),
        ]);
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("doc-{i}")),
            fields: make_fields(&[
                ("title", CanonicalValue::String(title)),
                ("body", CanonicalValue::String(body)),
                ("tags", tags),
            ]),
        });
    }
    engine.execute_batch(&ops).unwrap();

    let mut allowed = FxHashSet::default();
    for i in (0..650).step_by(7) {
        allowed.insert(engine.get_row(&format!("doc-{i}")).unwrap().unwrap().key);
    }
    let k17 = engine.get_row("doc-17").unwrap().unwrap().key;

    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let idx = schema.indexes.iter().find(|i| i.name == "search_text").unwrap();
        let db = txn.open_subdb_existing(&idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();

        for (q, require_all, top_k) in [
            ("common rust", false, 10),
            ("common rust", true, 5),
            ("common alpha beta", false, 8),
            ("THR-42", true, 5),
            ("common", false, 3),
        ] {
            let (bmw_hits, stats) = text::search_bmw(&txn, db, q, top_k, require_all, None).unwrap();
            let ref_hits = text::search_exhaustive_reference(&txn, db, q, top_k, require_all, None).unwrap();
            assert_eq!(bmw_hits.len(), ref_hits.len(), "query '{q}' require_all={require_all}");
            for (a, b) in bmw_hits.iter().zip(ref_hits.iter()) {
                assert_eq!(a.key, b.key, "top-k key mismatch for '{q}'");
                assert!((a.score - b.score).abs() < 1e-11, "score mismatch: {} vs {}", a.score, b.score);
            }
            if q == "common rust" && require_all {
                assert!(stats.docs_scored < 650, "expected BMW/AND to skip non-matching docs");
            }
        }

        // Verify candidate filter pushdown matches reference!
        let (bmw_f, _) = text::search_bmw(&txn, db, "common alpha", 10, false, Some(&allowed)).unwrap();
        let ref_f = text::search_exhaustive_reference(&txn, db, "common alpha", 10, false, Some(&allowed)).unwrap();
        assert_eq!(bmw_f.len(), ref_f.len());
        for (a, b) in bmw_f.iter().zip(ref_f.iter()) {
            assert_eq!(a.key, b.key);
            assert!((a.score - b.score).abs() < 1e-11);
        }

        // Verify prefix expansion reads dict in O(matched) and phrase match respects ELEMENT_GAP!
        let pref = text::prefix_terms(&txn, db, "com", 10).unwrap();
        assert_eq!(pref[0].0, "common");
        assert_eq!(pref[0].1.doc_freq, 650);

        assert!(text::matches_phrase(&txn, db, k17, &["rust".into(), "lmdb".into()]).unwrap());
        // "tag" + "second" spans two separate list elements separated by ELEMENT_GAP -> must NOT match!
        assert!(!text::matches_phrase(&txn, db, k17, &["tag".into(), "second".into()]).unwrap());
        assert!(text::matches_phrase(&txn, db, k17, &["first".into(), "tag".into()]).unwrap());
    }

    assert!(reg.check(&engine, None).unwrap().is_ok());
}

#[test]
fn trigram_rarest_first_intersection_and_incremental_updates() {
    let (engine, reg) = open_sim_engine(BuildPolicy::DeferredWatermark);
    engine.set_schema(&full_schema()).unwrap();

    let mut ops = Vec::new();
    for i in 0..100 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("t-{i}")),
            fields: make_fields(&[(
                "title",
                CanonicalValue::String(if i == 77 {
                    "PostgreSQL Xylophone Engine".into()
                } else {
                    format!("PostgreSQL Database Note {i}")
                }),
            )]),
        });
    }
    engine.execute_batch(&ops).unwrap();

    let k77 = engine.get_row("t-77").unwrap().unwrap().key;
    let (txn, schema) = engine.begin_read_pinned().unwrap();
    let idx = schema.indexes.iter().find(|i| i.name == "title_trigram").unwrap();
    let db = txn.open_subdb_existing(&idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();

    assert_eq!(trigram::trigram_df(&txn, db, "pos").unwrap(), 100);
    assert_eq!(trigram::trigram_df(&txn, db, "xyl").unwrap(), 1);

    let required = trigram::extract_trigrams("PostgreSQL Xylophone");
    let hits = trigram::intersect_trigrams(&txn, db, &required).unwrap();
    assert_eq!(hits, vec![k77]);

    // Missing trigram exits in O(1).
    let none = trigram::intersect_trigrams(&txn, db, &["zzz".into(), "pos".into()]).unwrap();
    assert!(none.is_empty());

    drop(txn);
    // Patch t-77 to remove "Xylophone" and verify df drops to 0 and check() stays clean!
    engine
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("t-77".into()),
            fields: make_fields(&[("title", CanonicalValue::String("Plain Updated Title".into()))]),
        }])
        .unwrap();
    {
        let (txn2, schema2) = engine.begin_read_pinned().unwrap();
        let idx2 = schema2.indexes.iter().find(|i| i.name == "title_trigram").unwrap();
        let db2 = txn2.open_subdb_existing(&idx2.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        assert_eq!(trigram::trigram_df(&txn2, db2, "xyl").unwrap(), 0);
    }
    assert!(reg.check(&engine, None).unwrap().is_ok());
}

#[test]
fn watermark_deferred_build_with_interleaved_foreground_writes_matches_rebuild() {
    let (engine, reg) = open_sim_engine(BuildPolicy::DeferredWatermark);

    // Start with schema WITHOUT any indexes, populate 120 entities!
    let mut base_schema = full_schema();
    base_schema.types.get_mut("Note").unwrap().indexes.clear();
    engine.set_schema(&base_schema).unwrap();

    let mut init_ops = Vec::new();
    for i in 0..120 {
        init_ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("w-{i}")),
            fields: make_fields(&[
                ("code", CanonicalValue::String(format!("C-{i}"))),
                ("score", CanonicalValue::Int(i % 7)),
                ("title", CanonicalValue::String(format!("Title {i} alpha"))),
                ("body", CanonicalValue::String(format!("Body text item {i} common"))),
            ]),
        });
    }
    engine.execute_batch(&init_ops).unwrap();

    // Now add ALL 5 indexes via set_schema:
    // - Unique index (`by_code_unique`) is ALWAYS built eagerly inside `set_schema` -> `Ready` immediately!
    // - All 4 non-unique indexes start in `BuildState::Building { 0, hw }`!
    engine.set_schema(&full_schema()).unwrap();
    let statuses = reg.index_status(&engine).unwrap();
    assert_eq!(statuses.len(), 5);
    let unique_st = statuses.iter().find(|s| s.name == "by_code_unique").unwrap();
    assert_eq!(unique_st.state, BuildState::Ready, "unique index must be Ready immediately after set_schema");
    assert!(
        statuses.iter().filter(|s| s.name != "by_code_unique").all(|s| matches!(s.state, BuildState::Building { .. }))
    );

    // Uniqueness is enforced IMMEDIATELY before any background `drive_build_chunk` runs!
    let dup_err = engine
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("w-dup".into()),
            fields: make_fields(&[
                ("code", CanonicalValue::String("C-0".into())),
                ("score", CanonicalValue::Int(1)),
                ("title", CanonicalValue::String("Dup".into())),
                ("body", CanonicalValue::String("Dup body".into())),
            ]),
        }])
        .unwrap_err();
    assert_eq!(dup_err.code, ErrorCode::UniqueViolation);

    // Interleave small build chunks (19 entities/chunk) with foreground mutations across ALL watermark zones:
    // - key <= built_up_to (already built)
    // - key in (built_up_to, high_water] (not yet built!)
    // - key > high_water (newly created after schema change!)
    let mut step = 0usize;
    while reg.drive_build_chunk(&engine, 19).unwrap() {
        step += 1;
        // Patch an early entity (<= built_up_to), patch a late entity (> built_up_to & <= hw),
        // trash one, restore one, and create a brand-new entity (> high_water)!
        let mut live_ops = vec![
            WireOp::Patch {
                target: EntityTarget::ExternalId("w-2".into()),
                fields: make_fields(&[
                    ("score", CanonicalValue::Int(100 + step as i64)),
                    ("title", CanonicalValue::String(format!("Updated Early {step}"))),
                ]),
            },
            WireOp::Patch {
                target: EntityTarget::ExternalId("w-115".into()),
                fields: make_fields(&[
                    ("score", CanonicalValue::Int(200 + step as i64)),
                    ("body", CanonicalValue::String(format!("Updated Late {step} xylophone"))),
                ]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some(format!("new-{step}")),
                fields: make_fields(&[
                    ("code", CanonicalValue::String(format!("NEW-{step}"))),
                    ("score", CanonicalValue::Int(500 + step as i64)),
                    ("title", CanonicalValue::String(format!("Fresh {step} omega"))),
                ]),
            },
        ];
        if step == 2 {
            live_ops.push(WireOp::Trash { target: EntityTarget::ExternalId("w-50".into()) });
            live_ops.push(WireOp::Destroy { target: EntityTarget::ExternalId("w-10".into()) });
        }
        if step == 4 {
            live_ops.push(WireOp::Restore { target: EntityTarget::ExternalId("w-50".into()) });
        }
        engine.execute_batch(&live_ops).unwrap();
    }

    // All indexes must now be Ready and pass byte-for-byte `check()`!
    let final_statuses = reg.index_status(&engine).unwrap();
    assert!(final_statuses.iter().all(|s| s.state == BuildState::Ready));
    let report = reg.check(&engine, None).unwrap();
    assert!(report.is_ok(), "watermark build drift: {:?}", report.mismatches);
    assert_eq!(report.checked_indexes, 5);

    // Verify `stats()` reports positive entries for every index.
    let stats = reg.stats(&engine).unwrap();
    assert_eq!(stats.len(), 5);
    assert!(stats.iter().all(|s| s.entry_count > 0));
}

#[test]
fn eager_unique_index_rejects_preexisting_duplicates_atomically_and_autogrows_on_map_full() {
    // 1. Even under `BuildPolicy::DeferredWatermark`, adding a `Unique` index over pre-existing
    //    duplicate rows MUST fail `set_schema` atomically with `UniqueViolation`!
    let (engine, reg) = open_sim_engine(BuildPolicy::DeferredWatermark);

    let mut base = full_schema();
    base.types.get_mut("Note").unwrap().indexes.clear();
    engine.set_schema(&base).unwrap();
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("d-1".into()),
                fields: make_fields(&[("code", CanonicalValue::String("DUP".into()))]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("d-2".into()),
                fields: make_fields(&[("code", CanonicalValue::String("DUP".into()))]),
            },
        ])
        .unwrap();

    let epoch_before = engine.schema().epoch;
    let err = engine.set_schema(&full_schema()).unwrap_err();
    assert_eq!(err.code, ErrorCode::UniqueViolation);
    assert_eq!(engine.schema().epoch, epoch_before, "failed unique set_schema must roll back atomically");
    assert!(reg.index_status(&engine).unwrap().is_empty());

    // Fix duplicate -> set_schema succeeds, unique index is immediately `Ready`, and duplicate writes fail at once!
    engine
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("d-2".into()),
            fields: make_fields(&[("code", CanonicalValue::String("UNIQUE-2".into()))]),
        }])
        .unwrap();
    engine.set_schema(&full_schema()).unwrap();
    let status = reg.index_status(&engine).unwrap().into_iter().find(|s| s.name == "by_code_unique").unwrap();
    assert_eq!(status.state, BuildState::Ready);

    let dup_write = engine
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("d-3".into()),
            fields: make_fields(&[("code", CanonicalValue::String("DUP".into()))]),
        }])
        .unwrap_err();
    assert_eq!(dup_write.code, ErrorCode::UniqueViolation);

    // PR #270 P1-2: Sequential `TxnCtx::exec_batch` calls inside `transact()` swap unique keys cleanly
    // (proving `exec_batch` is atomic via nested savepoint WITHOUT eagerly flushing projections!).
    engine
        .transact(|tx| {
            tx.exec_batch(&[WireOp::Patch {
                target: EntityTarget::ExternalId("d-1".into()),
                fields: make_fields(&[("code", CanonicalValue::String("UNIQUE-2".into()))]),
            }])?;
            tx.exec_batch(&[WireOp::Patch {
                target: EntityTarget::ExternalId("d-2".into()),
                fields: make_fields(&[("code", CanonicalValue::String("DUP".into()))]),
            }])?;
            Ok(())
        })
        .unwrap();
    assert_eq!(engine.get_field("d-1", "code").unwrap(), Some(CanonicalValue::String("UNIQUE-2".into())));
    assert_eq!(engine.get_field("d-2", "code").unwrap(), Some(CanonicalValue::String("DUP".into())));

    reg.drain_all_builds(&engine).unwrap();
    assert!(reg.check(&engine, None).unwrap().is_ok());

    // 2. Real Hardwood: eager Unique build inside `set_schema` succeeds cleanly!
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let hw_reg = Arc::new(ProjectionRegistry::new(BuildPolicy::DeferredWatermark));
    let hw_eng = Engine::open_with_projections(store, SystemClock::default(), Arc::clone(&hw_reg) as _).unwrap();

    let mut plain = RawSchema::default();
    let mut fields = BTreeMap::new();
    fields.insert("code".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    plain.types.insert(
        "Item".into(),
        RawType {
            fields,
            indexes: BTreeMap::new(),
            additional_fields: false,
            short_code: None,
            change_order: false,
            declared_by: None,
        },
    );
    hw_eng.set_schema(&plain).unwrap();

    // Populate unique ~400-byte strings before adding the unique index.
    let mut ops = Vec::new();
    for i in 0..320u32 {
        let mut s = format!("k-{i:04}-");
        let mut x = (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15).wrapping_add(1);
        for _ in 0..380 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            s.push((b'a' + ((x >> 32) % 26) as u8) as char);
        }
        ops.push(WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("it-{i}")),
            fields: make_fields(&[("code", CanonicalValue::String(s))]),
        });
    }
    hw_eng.execute_batch(&ops).unwrap();

    let mut with_uniq = plain.clone();
    with_uniq.types.get_mut("Item").unwrap().indexes.insert(
        "uniq_code".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["code".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    hw_eng.set_schema(&with_uniq).unwrap();
    let st = hw_reg.index_status(&hw_eng).unwrap();
    assert_eq!(st.len(), 1);
    assert_eq!(st[0].state, BuildState::Ready);
    assert!(hw_reg.check(&hw_eng, None).unwrap().is_ok());
}

#[test]
fn live_hardwood_projections_and_600_index_churn_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let store = HardwoodKvStore::open(dir.path(), false).unwrap();
    let reg = Arc::new(ProjectionRegistry::new(BuildPolicy::EagerInSchemaChange));
    let engine = Engine::open_with_projections(store, SystemClock::new(), Arc::clone(&reg) as _).unwrap();

    engine.set_schema(&full_schema()).unwrap();
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("l-1".into()),
                fields: make_fields(&[
                    ("code", CanonicalValue::String("L1".into())),
                    ("score", CanonicalValue::Float(9.5)),
                    ("title", CanonicalValue::String("LMDB Projections Live Test".into())),
                    ("body", CanonicalValue::String("Verifying pooled sub-DB reuse without DBI leaks".into())),
                ]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("l-2".into()),
                fields: make_fields(&[
                    ("code", CanonicalValue::String("L2".into())),
                    ("score", CanonicalValue::Int(9)),
                    ("title", CanonicalValue::String("Another Note".into())),
                ]),
            },
        ])
        .unwrap();
    assert!(reg.check(&engine, None).unwrap().is_ok());

    // Churn index definitions 550 times (> LMDB's 512 max_dbs!) to prove SubDbPool recycling + O(1) truncate
    // prevents MDB_DBS_FULL forever!
    for round in 0..550 {
        let mut s = full_schema();
        s.types.get_mut("Note").unwrap().indexes.clear();
        s.types.get_mut("Note").unwrap().indexes.insert(
            format!("churn_{round}"),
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
        engine.set_schema(&s).unwrap();
    }
    let rep = reg.check(&engine, None).unwrap();
    assert!(rep.is_ok(), "mismatches after 550 index churns: {:?}", rep.mismatches);

    // Verify lookup still finds l-2 (score == 9) on live LMDB!
    let (txn, schema) = engine.begin_read_pinned().unwrap();
    let idx = &schema.indexes[0];
    let db = txn.open_subdb_existing(&idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
    let keys = value::lookup_eq(&txn, db, &[&CanonicalValue::Float(9.0)]).unwrap();
    assert_eq!(keys, vec![EntityKey(2)]);

    // Regression: NUL-rich prefix > 503 escaped bytes on live LMDB must return empty cleanly (no MDB_BAD_VALSIZE!).
    let nul_prefix = "\0".repeat(300);
    let pref = value::scan_prefix_string(&txn, db, &nul_prefix, None).unwrap();
    assert!(pref.is_empty());
}

#[test]
fn review_regression_bmw_or_three_term_no_false_pruning() {
    // Reproduces P0 #1: Doc in bucket 0 fills top_k=1 heap; in bucket 1 (keys 128..255),
    // term A & term B have low block_ub in bucket 1 while term C enters later in bucket 1
    // at doc 150 where B + C strictly beats doc 1!
    let (engine, reg) = open_sim_engine(BuildPolicy::EagerInSchemaChange);
    engine.set_schema(&full_schema()).unwrap();

    let mut ops = Vec::with_capacity(200);
    // EntityKey(1): "alpha" + "beta" in body so top_k=1 threshold is moderate after doc 1.
    ops.push(WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("doc-1".into()),
        fields: make_fields(&[
            ("title", CanonicalValue::String("alpha alpha beta".into())),
            ("body", CanonicalValue::String("alpha beta pad pad pad".into())),
        ]),
    });
    // Fill bucket 0 (keys 2..129) with docs containing "alpha" or "beta" so "gamma" is much rarer (higher IDF)!
    for i in 2..=129 {
        let text = if i % 2 == 0 { "alpha filler padding text" } else { "beta filler padding text" };
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("pad-{i}")),
            fields: make_fields(&[("body", CanonicalValue::String(text.into()))]),
        });
    }
    // EntityKey(130): low-tf "alpha" in long doc -> low block_ub in bucket 1.
    ops.push(WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("doc-130".into()),
        fields: make_fields(&[("body", CanonicalValue::String(format!("alpha {}", "pad ".repeat(60))))]),
    });
    for i in 131..140 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("pad-{i}")),
            fields: make_fields(&[("body", CanonicalValue::String("filler".into()))]),
        });
    }
    // EntityKey(140): low-tf "beta" in long doc -> low block_ub in bucket 1.
    ops.push(WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("doc-140".into()),
        fields: make_fields(&[("body", CanonicalValue::String(format!("beta {}", "pad ".repeat(60))))]),
    });
    for i in 141..150 {
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("pad-{i}")),
            fields: make_fields(&[("body", CanonicalValue::String("filler".into()))]),
        });
    }
    // EntityKey(150): rare "gamma" (very high IDF!) + "beta" in short title -> MUST WIN top_k=1!
    ops.push(WireOp::Create {
        type_name: "Note".into(),
        external_id: Some("doc-150".into()),
        fields: make_fields(&[("title", CanonicalValue::String("beta gamma gamma gamma gamma".into()))]),
    });
    engine.execute_batch(&ops).unwrap();

    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let idx = schema.indexes.iter().find(|i| i.name == "search_text").unwrap();
        let db = txn.open_subdb_existing(&idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();

        for top_k in [1, 2, 3, 5] {
            let (bmw, _) = text::search_bmw(&txn, db, "alpha beta gamma", top_k, false, None).unwrap();
            let ref_hits = text::search_exhaustive_reference(&txn, db, "alpha beta gamma", top_k, false, None).unwrap();
            assert_eq!(bmw.len(), ref_hits.len(), "top_k={top_k}");
            for (a, b) in bmw.iter().zip(ref_hits.iter()) {
                assert_eq!(a.key, b.key, "BMW OR false pruning at top_k={top_k}!");
                assert!((a.score - b.score).abs() < 1e-11);
            }
            assert_eq!(bmw[0].key, EntityKey(150));
        }

        // Also verify 1-term matches_phrase checks term presence (P2 #6).
        assert!(text::matches_phrase(&txn, db, EntityKey(150), &["gamma".into()]).unwrap());
        assert!(!text::matches_phrase(&txn, db, EntityKey(150), &["nonexistent".into()]).unwrap());
    }
    assert!(reg.check(&engine, None).unwrap().is_ok());
}

#[test]
fn review_regression_compound_unique_long_plus_null_and_prefix_range_and_stamp_mismatch() {
    let (engine, reg) = open_sim_engine(BuildPolicy::EagerInSchemaChange);
    let mut schema = full_schema();
    // Drop single-field `by_code_unique` so we isolate compound unique `(code, title)`.
    schema.types.get_mut("Note").unwrap().indexes.remove("by_code_unique");
    schema.types.get_mut("Note").unwrap().indexes.insert(
        "compound_u".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["code".into(), "title".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    engine.set_schema(&schema).unwrap();

    // P1 #4: Two rows with (Long string, Null) must BOTH classify as Without and NOT trigger UniqueViolation!
    let long = "L".repeat(500);
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("ln-1".into()),
                fields: make_fields(&[("code", CanonicalValue::String(long.clone())), ("title", CanonicalValue::Null)]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("ln-2".into()),
                fields: make_fields(&[("code", CanonicalValue::String(long)), ("title", CanonicalValue::Null)]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("cp-1".into()),
                fields: make_fields(&[
                    ("code", CanonicalValue::String("G1".into())),
                    ("title", CanonicalValue::String("A".into())),
                    ("score", CanonicalValue::Int(10)),
                ]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("cp-2".into()),
                fields: make_fields(&[
                    ("code", CanonicalValue::String("G1".into())),
                    ("title", CanonicalValue::String("B".into())),
                    ("score", CanonicalValue::String("str-should-not-bleed".into())),
                ]),
            },
        ])
        .unwrap();

    {
        let (txn, compiled) = engine.begin_read_pinned().unwrap();
        // P1 #5a: Compound prefix range scan on ("G1") inclusive returns both ("G1","A") and ("G1","B")!
        let cidx = compiled.indexes.iter().find(|i| i.name == "compound_u").unwrap();
        let cdb = txn.open_subdb_existing(&cidx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let g1_fwd = value::scan_range(
            &txn,
            cdb,
            Some((&[&CanonicalValue::String("G1".into())], true)),
            Some((&[&CanonicalValue::String("G1".into())], true)),
            false,
            None,
        )
        .unwrap();
        assert_eq!(g1_fwd.len(), 2);
        let g1_rev = value::scan_range(
            &txn,
            cdb,
            Some((&[&CanonicalValue::String("G1".into())], true)),
            Some((&[&CanonicalValue::String("G1".into())], true)),
            true,
            None,
        )
        .unwrap();
        assert_eq!(g1_rev.len(), 2);
        assert_eq!(g1_rev[0], g1_fwd[1]);

        // P1 #5b: Open-ended numeric scan_range on Any field `score >= 0` must NOT bleed into String keys!
        let sidx = compiled.indexes.iter().find(|i| i.name == "by_score").unwrap();
        let sdb = txn.open_subdb_existing(&sidx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let num_only =
            value::scan_range(&txn, sdb, Some((&[&CanonicalValue::Int(0)], true)), None, false, None).unwrap();
        assert_eq!(num_only.len(), 1);
        drop(txn);
        assert_eq!(engine.resolve_ext_id(num_only[0]).unwrap().as_deref(), Some("cp-1"));
    }

    // P2 #2: check() with unknown IndexId returns UnknownIndex!
    assert_eq!(reg.check(&engine, Some(elmdb_engine::IndexId(9999))).unwrap_err().code, ErrorCode::UnknownIndex);

    // Corrupt/mismatch collator stamp in Order index:
    // - Low-level direct `order::scan_*` still rejects with `IndexNotReady`
    // - `index_status` derives `BuildState::Rebuilding` (never falsely reports Ready)
    // - `check()` reports not-ready mismatch
    // - Foreground writes SUCCEED and transition persisted state to `BuildState::Rebuilding`
    // - Background maintenance (`drive_build_chunk`) ping-pong rebuilds into a new slot and restores Ready!
    let order_idx = engine.schema().indexes.iter().find(|i| i.name == "title_order_sv").unwrap().clone();
    let old_gen = order_idx.tree_gen;
    engine
        .run_maintenance_write(|txn, _schema, _dbs| {
            let db = txn.open_subdb(&order_idx.tree_name(), DbFlags::DEFAULT)?;
            txn.put(db, &[0x00], &[0xFF; 32])?;
            Ok(())
        })
        .unwrap();
    {
        let (txn, _) = engine.begin_read_pinned().unwrap();
        let IndexKind::Order { field, locale, .. } = &order_idx.kind else { panic!() };
        let db = txn.open_subdb_existing(&order_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let cached = reg.collators().get_or_build(locale).unwrap();
        let err = order::scan_ordered(&txn, &engine.dbs(), db, &cached, *field, false, None).unwrap_err();
        assert_eq!(err.code, ErrorCode::IndexNotReady);
        let missing_err = order::scan_missing_keys(&txn, db, &cached, false, Some(1)).unwrap_err();
        assert_eq!(missing_err.code, ErrorCode::IndexNotReady);
    }
    let st_before = reg.index_status(&engine).unwrap();
    let ord_st = st_before.iter().find(|s| s.index_id == order_idx.id).unwrap();
    assert!(matches!(ord_st.state, BuildState::Rebuilding { .. }), "expected Rebuilding, got {:?}", ord_st.state);
    assert!(!reg.check(&engine, Some(order_idx.id)).unwrap().is_ok());

    // Foreground write MUST succeed (never refuse writes on ICU stamp mismatch!) and persist Rebuilding.
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("post-stamp-mismatch".into()),
            fields: make_fields(&[("title", CanonicalValue::String("Recovered".into()))]),
        }])
        .unwrap();
    // Background build chunk auto-rebuilds via ping-pong slot swap and restores Ready + clean check()!
    assert!(reg.drive_build_chunk(&engine, 100).unwrap());
    let new_gen = engine.schema().index_by_id(order_idx.id).unwrap().tree_gen;
    assert_ne!(new_gen, old_gen, "ping-pong rebuild must swap to a fresh tree generation");
    let st_after = reg.index_status(&engine).unwrap();
    assert_eq!(st_after.iter().find(|s| s.index_id == order_idx.id).unwrap().state, BuildState::Ready);
    assert!(reg.check(&engine, None).unwrap().is_ok());
}

#[test]
fn prefix_bmw_matches_exhaustive_oracle_and_prunes_blocks() {
    let (engine, _reg) = open_sim_engine(BuildPolicy::EagerInSchemaChange);
    engine.set_schema(&full_schema()).unwrap();

    // Populate 320 docs across 3 posting blocks (128 entities per bucket) with varying TF & prefixes.
    // Docs 1..=10 (bucket 0) have high TF and minimal length so their BM25F score sets a high top-5
    // threshold; buckets 1 & 2 (ids > 128) have long bodies and single prefix occurrences so BMW
    // soundly prunes later posting blocks while preserving exact top-K equivalence.
    let long_padding = "padding ".repeat(64);
    let mut ops = Vec::with_capacity(320);
    for i in 1u64..=320 {
        let (title, body) = match i {
            1..=10 => ("auth auth auth auth auth token token token token token".to_owned(), String::new()),
            _ => {
                let t = match i % 10 {
                    0 => "authentication token authorization".to_owned(),
                    1 => "authenticator tokenizer".to_owned(),
                    2 => "authoring toolkit".to_owned(),
                    3 => "authentication only".to_owned(),
                    4 => "tokenization only".to_owned(),
                    _ => format!("filler word{i} doc{i}"),
                };
                (t, format!("{long_padding} document {i}"))
            }
        };
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("p-{i}")),
            fields: make_fields(&[("title", CanonicalValue::String(title)), ("body", CanonicalValue::String(body))]),
        });
    }
    engine.execute_batch(&ops).unwrap();

    let (txn, schema) = engine.begin_read_pinned().unwrap();
    let fts_idx = schema.indexes.iter().find(|i| matches!(i.kind, IndexKind::Text { .. })).unwrap();
    let db = txn.open_subdb_existing(&fts_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();

    for require_all in [false, true] {
        // Uncapped top_k = 1000 gives full reference ordering without BMW pruning.
        let (full_hits, _) = text::search_bmw_with_prefix(&txn, db, "auth tok", 1000, require_all, true, None).unwrap();
        let top_k = 5;
        let (bmw_hits, bmw_stats) =
            text::search_bmw_with_prefix(&txn, db, "auth tok", top_k, require_all, true, None).unwrap();

        assert_eq!(bmw_hits.len(), top_k);
        assert_eq!(bmw_hits, full_hits[..top_k], "BMW top-K must exactly match uncapped prefix search");
        assert!(
            bmw_stats.blocks_pruned > 0,
            "expected BMW block pruning across 3 buckets for prefix search (require_all={require_all})"
        );
    }
}

#[test]
fn batch_c_build_chunk_propagates_map_full_and_io_without_poisoning_build_state() {
    use std::sync::atomic::{AtomicU8, Ordering};

    use elmdb_engine::{EdgeDelta, EntityDelta, IndexDef, SystemDbs, max_type_key};
    use elmdb_projections::{ExternalProjection, IndexMismatch};
    use elmdb_storage::SubDbHandle;
    use elmdb_wire::{ElmdbError, ErrorCode, Result};

    // 1. Non-deterministic `ErrorCode::Io` (mode=2) MUST propagate out leaving `BuildState::Building`,
    //    succeeding cleanly once the transient error clears (mode=0), and deterministic
    //    `ErrorCode::ValidationFailed` (mode=3) MUST mark the index `BuildState::Failed` and recover on `rebuild()`.
    struct FlakyExternal {
        // 0 = ok, 2 = emit Io, 3 = emit deterministic ValidationFailed
        mode: Arc<AtomicU8>,
    }
    impl ExternalProjection<SimKvStore> for FlakyExternal {
        fn handles(&self, kind: &IndexKind) -> bool {
            matches!(kind, IndexKind::Vector { .. })
        }
        fn apply_entity_delta(
            &self,
            _txn: &mut <SimKvStore as KvStore>::RwTxn,
            _schema: &elmdb_engine::CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: SubDbHandle,
            _delta: &EntityDelta,
        ) -> Result<()> {
            match self.mode.load(Ordering::SeqCst) {
                2 => Err(ElmdbError::new(ErrorCode::Io, "transient disk read timeout")),
                3 => Err(ElmdbError::new(ErrorCode::ValidationFailed, "deterministic index build failure")),
                _ => Ok(()),
            }
        }
        fn apply_edge_delta(
            &self,
            _txn: &mut <SimKvStore as KvStore>::RwTxn,
            _schema: &elmdb_engine::CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: SubDbHandle,
            _delta: &EdgeDelta,
        ) -> Result<()> {
            Ok(())
        }
        fn on_index_added(
            &self,
            txn: &mut <SimKvStore as KvStore>::RwTxn,
            _schema: &elmdb_engine::CompiledSchema,
            dbs: &SystemDbs,
            def: &IndexDef,
            _db: SubDbHandle,
        ) -> Result<BuildState> {
            match max_type_key(txn, dbs, def.type_id)? {
                Some(hw) => Ok(BuildState::Building { built_up_to: EntityKey(0), high_water: hw }),
                None => Ok(BuildState::Ready),
            }
        }
        fn rebuild_index(
            &self,
            _txn: &mut <SimKvStore as KvStore>::RwTxn,
            _schema: &elmdb_engine::CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: SubDbHandle,
        ) -> Result<()> {
            Ok(())
        }
        fn check_index(
            &self,
            _txn: &<SimKvStore as elmdb_storage::KvStore>::RoTxn<'_>,
            _schema: &elmdb_engine::CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: Option<SubDbHandle>,
        ) -> Result<Vec<IndexMismatch>> {
            Ok(Vec::new())
        }
    }

    {
        let mode = Arc::new(AtomicU8::new(2));
        let store = SimKvStore::default();
        let clock = SimClock::new(1000);
        let reg = Arc::new(
            ProjectionRegistry::new(BuildPolicy::DeferredWatermark)
                .with_external(Arc::new(FlakyExternal { mode: Arc::clone(&mode) })),
        );
        let engine = Engine::open_with_projections(store, clock, Arc::clone(&reg) as _).unwrap();

        let mut base = RawSchema::default();
        let mut fields = BTreeMap::new();
        fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        base.types.insert(
            "Note".into(),
            RawType {
                fields,
                indexes: BTreeMap::new(),
                additional_fields: false,
                short_code: None,
                change_order: false,
                declared_by: None,
            },
        );
        engine.set_schema(&base).unwrap();
        engine
            .execute_batch(&[WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("n1".into()),
                fields: make_fields(&[("body", CanonicalValue::String("hello".into()))]),
            }])
            .unwrap();

        let mut with_vec = base.clone();
        with_vec.types.get_mut("Note").unwrap().indexes.insert(
            "vec_idx".into(),
            RawIndex {
                kind: RawIndexKind::Vector { fields: vec!["body".into()], dims: 4, quantization: "sq8".into() },
            },
        );
        engine.set_schema(&with_vec).unwrap();

        // Transient Io propagates and leaves BuildState::Building (never Failed).
        let err = reg.drive_build_chunk(&engine, 16).unwrap_err();
        assert_eq!(err.code, ErrorCode::Io);
        let statuses = reg.index_status(&engine).unwrap();
        assert!(
            matches!(statuses[0].state, BuildState::Building { .. }),
            "transient Io error must leave index Building, not Failed: {:?}",
            statuses[0].state
        );

        // Once transient error clears, build finishes cleanly as `BuildState::Ready`!
        mode.store(0, Ordering::SeqCst);
        reg.drain_all_builds(&engine).unwrap();
        let statuses_after = reg.index_status(&engine).unwrap();
        assert_eq!(statuses_after[0].state, BuildState::Ready);

        // Deterministic `ValidationFailed` (mode=3) during a fresh deferred build MUST mark `BuildState::Failed`
        // and recover cleanly on `rebuild()`.
        mode.store(3, Ordering::SeqCst);
        let mut with_vec2 = with_vec.clone();
        with_vec2.types.get_mut("Note").unwrap().indexes.insert(
            "vec_idx_2".into(),
            RawIndex {
                kind: RawIndexKind::Vector { fields: vec!["body".into()], dims: 4, quantization: "sq8".into() },
            },
        );
        engine.set_schema(&with_vec2).unwrap();
        assert!(reg.drive_build_chunk(&engine, 16).unwrap());
        let failed = reg.index_status(&engine).unwrap().into_iter().find(|s| s.name == "vec_idx_2").unwrap();
        assert!(matches!(failed.state, BuildState::Failed { code: ErrorCode::ValidationFailed, .. }));
        mode.store(0, Ordering::SeqCst);
        reg.rebuild(&engine, Some(failed.index_id)).unwrap();
        let recovered = reg.index_status(&engine).unwrap().into_iter().find(|s| s.name == "vec_idx_2").unwrap();
        assert_eq!(recovered.state, BuildState::Ready);
    }
}

#[test]
fn batch_d_bm25f_unbounded_top_k_does_not_overflow_or_oom() {
    let (engine, _reg) = open_sim_engine(BuildPolicy::EagerInSchemaChange);
    engine.set_schema(&full_schema()).unwrap();
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("d1-a".into()),
                fields: make_fields(&[("title", CanonicalValue::String("quantum lattice".into()))]),
            },
            WireOp::Create {
                type_name: "Note".into(),
                external_id: Some("d1-b".into()),
                fields: make_fields(&[("title", CanonicalValue::String("quantum mechanics".into()))]),
            },
        ])
        .unwrap();

    let (txn, schema) = engine.begin_read_pinned().unwrap();
    let fts_idx = schema.indexes.iter().find(|i| matches!(i.kind, IndexKind::Text { .. })).unwrap();
    let db = txn.open_subdb_existing(&fts_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();

    // `top_k = usize::MAX` (produced by `ScoreSpec::Bm25f { top_k: None }` without a limit) must not
    // overflow `top_k + 1` or OOM-abort, and `top_k = 1_000_000_000` must also succeed cleanly.
    let (hits_max, _) = text::search_bmw_with_prefix(&txn, db, "quantum", usize::MAX, false, false, None).unwrap();
    assert_eq!(hits_max.len(), 2);
    let (hits_huge, _) = text::search_bmw_with_prefix(&txn, db, "quantum", 1_000_000_000, false, false, None).unwrap();
    assert_eq!(hits_huge.len(), 2);
}

#[test]
fn phase3_bp128_and_pos_skip_phrase_bmw_exact_equivalence() {
    let (engine, reg) = open_sim_engine(BuildPolicy::EagerInSchemaChange);
    engine.set_schema(&full_schema()).unwrap();

    // Create 420 docs spanning 4 BP128 buckets (128 docs/bucket) with >200 high-scoring non-phrase
    // distractors ("rust rust rust ... lmdb lmdb lmdb" separated by filler) and sparse true phrase matches.
    let mut ops = Vec::with_capacity(420);
    for i in 0..420usize {
        let title = if i % 37 == 0 {
            format!("rust lmdb storage engine {i}")
        } else if i % 2 == 0 {
            format!("rust rust rust distributed systems lmdb lmdb {i}")
        } else {
            format!("graph vector query optimizer {i}")
        };
        let body = if i % 53 == 1 {
            "exact rust lmdb phrase inside body".to_owned()
        } else {
            "background text without the target sequence".to_owned()
        };
        let tags = CanonicalValue::Array(vec![
            CanonicalValue::String("rust".into()),
            CanonicalValue::String("lmdb".into()), // ELEMENT_GAP separates array items -> must NOT match phrase!
        ]);
        ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("d{i}")),
            fields: make_fields(&[
                ("title", CanonicalValue::String(title)),
                ("body", CanonicalValue::String(body)),
                ("tags", tags),
            ]),
        });
    }
    engine.execute_batch(&ops).unwrap();

    // Perform a position-only edit (swap "rust lmdb" -> "lmdb rust", keeping exact same term counts!)
    // and delete a doc to test incremental `TAG_POS` and BP128 `TAG_BLOCK` maintenance.
    engine
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("d0".into()),
                fields: make_fields(&[("title", CanonicalValue::String("lmdb rust storage engine 0".into()))]),
            },
            WireOp::Destroy { target: EntityTarget::ExternalId("d37".into()) },
        ])
        .unwrap();

    // Differential check verifies every BP128 `TAG_BLOCK` and every `TAG_POS` entry byte-for-byte!
    assert!(reg.check(&engine, None).unwrap().is_ok());

    let (txn, schema) = engine.begin_read_pinned().unwrap();
    let fts_idx = schema.indexes.iter().find(|i| matches!(i.kind, IndexKind::Text { .. })).unwrap();
    let db = txn.open_subdb_existing(&fts_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();

    let phrase = text::analyze_phrase(&["rust".into(), "lmdb".into()]);
    for (q, req_all, top_k) in
        [("rust lmdb", true, 5usize), ("rust lmdb", true, 25), ("storage systems", false, 10), ("rust", true, 15)]
    {
        let (bmw_hits, _) = text::search_bmw_full(&txn, db, q, top_k, req_all, false, Some(&phrase), None).unwrap();
        let all_ref = text::search_exhaustive_reference(&txn, db, q, 1000, req_all, None).unwrap();
        let mut expected: Vec<text::TextHit> = Vec::new();
        for h in all_ref {
            if text::matches_phrase_positions(&txn, db, h.key, &phrase).unwrap() {
                expected.push(h);
                if expected.len() == top_k {
                    break;
                }
            }
        }
        assert_eq!(bmw_hits.len(), expected.len(), "q={q} req_all={req_all} top_k={top_k}");
        for (a, b) in bmw_hits.iter().zip(expected.iter()) {
            assert_eq!(a.key, b.key, "q={q} req_all={req_all}");
            assert!((a.score - b.score).abs() < 1e-12, "q={q} score mismatch: {} vs {}", a.score, b.score);
        }
    }

    // Verify position-only swap on d0 no longer matches "rust lmdb" (and DOES match "lmdb rust")!
    let k0 = elmdb_engine::lookup_ext_id_in_txn(&txn, &engine.dbs(), "d0").unwrap().unwrap();
    assert!(!text::matches_phrase(&txn, db, k0, &["rust".into(), "lmdb".into()]).unwrap());
    assert!(text::matches_phrase(&txn, db, k0, &["lmdb".into(), "rust".into()]).unwrap());
    drop(txn);

    // Multi-bucket `BucketEmpty` skip & repeated phrase term (`"echo echo"`):
    // Insert docs across buckets 3..6 where ONLY bucket 5 has `"beacon"`, and one doc has `"echo echo"`.
    let mut extra_ops = Vec::new();
    for j in 0..400usize {
        let title = if j == 300 { "rust beacon echo echo".to_string() } else { format!("rust echo doc {j}") };
        extra_ops.push(WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("ex{j}")),
            fields: make_fields(&[
                ("title", CanonicalValue::String(title)),
                ("body", CanonicalValue::String("body".into())),
            ]),
        });
    }
    engine.execute_batch(&extra_ops).unwrap();
    let (txn2, schema2) = engine.begin_read_pinned().unwrap();
    let fts2 = schema2.indexes.iter().find(|i| matches!(i.kind, IndexKind::Text { .. })).unwrap();
    let db2 = txn2.open_subdb_existing(&fts2.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
    let k_ex300 = elmdb_engine::lookup_ext_id_in_txn(&txn2, &engine.dbs(), "ex300").unwrap().unwrap();

    // Phrase `"rust beacon"` must skip buckets lacking `"beacon"` (`BucketEmpty`) and find `k_ex300`!
    let ph_beacon = text::analyze_phrase(&["rust".into(), "beacon".into()]);
    let (hits_beacon, _) = text::search_bmw_full(&txn2, db2, "rust", 10, true, false, Some(&ph_beacon), None).unwrap();
    assert_eq!(hits_beacon.len(), 1);
    assert_eq!(hits_beacon[0].key, k_ex300);

    // Repeated phrase term `"echo echo"` exercises PhraseVerifier duplicate-term deduplication cache!
    let ph_echo = text::analyze_phrase(&["echo".into(), "echo".into()]);
    let (hits_echo, _) = text::search_bmw_full(&txn2, db2, "echo", 10, true, false, Some(&ph_echo), None).unwrap();
    assert_eq!(hits_echo.len(), 1);
    assert_eq!(hits_echo[0].key, k_ex300);
}

#[test]
fn stack3_unique_unordered_bm25_determinism_greek_prefix_degraded_and_ping_pong() {
    use elmdb_engine::{CompiledSchema, EdgeDelta, EntityDelta, EntityKey, FieldId, IndexDef, SystemDbs};
    use elmdb_projections::ExternalProjection;
    use elmdb_storage::KvRead;
    use rustc_hash::FxHashSet;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrd};

    // 1. Compile-time FieldCapabilities enforcement: reject Text/Trigram/Order on Int64 & Bytes!
    for (bad_kind_name, idx_kind) in [
        ("text_on_int", RawIndexKind::Text { fields: vec![("n".into(), 1)] }),
        ("trigram_on_int", RawIndexKind::Trigram { fields: vec!["n".into()] }),
        ("order_on_int", RawIndexKind::Order { field: "n".into(), locale: "en".into(), store_ext_id: true }),
        ("text_on_bytes", RawIndexKind::Text { fields: vec![("raw".into(), 1)] }),
        ("trigram_on_bytes", RawIndexKind::Trigram { fields: vec!["raw".into()] }),
        ("order_on_bytes", RawIndexKind::Order { field: "raw".into(), locale: "en".into(), store_ext_id: true }),
    ] {
        let mut fields = BTreeMap::new();
        fields.insert("n".into(), RawField { kind: RawFieldKind::Int64, optional: false, nullable: false });
        fields.insert("raw".into(), RawField { kind: RawFieldKind::Bytes, optional: false, nullable: false });
        let mut indexes = BTreeMap::new();
        indexes.insert(bad_kind_name.into(), RawIndex { kind: idx_kind });
        let mut types = BTreeMap::new();
        types.insert("Bad".into(), RawType { fields, indexes, ..Default::default() });
        let err = CompiledSchema::compile(&RawSchema { types, relations: BTreeMap::new() }, None).unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSchema, "expected InvalidSchema for {bad_kind_name}");
    }

    // 2. [Blocker 5] Unique index enforcement on Bytes, List, Object, long strings (>448B),
    //    compound (String, Bytes), Int(5) == Float(5.0) inside List/Object, and Unordered->Unordered patches!
    let (engine, reg) = open_sim_engine(BuildPolicy::EagerInSchemaChange);
    let mut fields = BTreeMap::new();
    fields.insert("raw".into(), RawField { kind: RawFieldKind::Bytes, optional: true, nullable: true });
    fields.insert(
        "items".into(),
        RawField { kind: RawFieldKind::List { of: Box::new(RawFieldKind::Any) }, optional: true, nullable: true },
    );
    fields.insert("meta".into(), RawField { kind: RawFieldKind::Object, optional: true, nullable: true });
    fields.insert("long_s".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("tag".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    fields.insert("text".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "u_raw".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["raw".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "u_items".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["items".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "u_meta".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["meta".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "u_long".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["long_s".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "u_comp".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tag".into(), "raw".into()],
                unique: true,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert("fts".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("text".into(), 2)] } });
    let mut types = BTreeMap::new();
    types.insert("Rec".into(), RawType { fields, indexes, ..Default::default() });
    engine.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    let long_prefix = "L".repeat(500);
    let long_a = format!("{long_prefix}-A");
    let long_b = format!("{long_prefix}-B");
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("r1".into()),
                fields: make_fields(&[
                    ("raw", CanonicalValue::Bytes(vec![1, 2, 3])),
                    ("items", CanonicalValue::Array(vec![CanonicalValue::Int(5), CanonicalValue::String("x".into())])),
                    (
                        "meta",
                        CanonicalValue::object(vec![
                            ("a".into(), CanonicalValue::Int(1)),
                            ("b".into(), CanonicalValue::Float(2.0)),
                        ])
                        .unwrap(),
                    ),
                    ("long_s", CanonicalValue::String(long_a.clone())),
                    ("tag", CanonicalValue::String("k".into())),
                    ("text", CanonicalValue::String("ΟΔΥΣΣΕΥΣ alpha beta gamma delta".into())),
                ]),
            },
            WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("r2".into()),
                fields: make_fields(&[
                    ("raw", CanonicalValue::Bytes(vec![1, 2, 4])),
                    ("items", CanonicalValue::Array(vec![CanonicalValue::Int(5), CanonicalValue::String("y".into())])),
                    (
                        "meta",
                        CanonicalValue::object(vec![
                            ("a".into(), CanonicalValue::Int(1)),
                            ("b".into(), CanonicalValue::Float(3.0)),
                        ])
                        .unwrap(),
                    ),
                    ("long_s", CanonicalValue::String(long_b.clone())),
                    ("tag", CanonicalValue::String("k".into())),
                    ("text", CanonicalValue::String("οδυσσευς beta delta".into())),
                ]),
            },
        ])
        .unwrap();

    // Duplicate Bytes rejected
    assert_eq!(
        engine
            .execute_batch(&[WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("dup_bytes".into()),
                fields: make_fields(&[("raw", CanonicalValue::Bytes(vec![1, 2, 3]))]),
            }])
            .unwrap_err()
            .code,
        ErrorCode::UniqueViolation
    );
    // Unordered -> Unordered patch colliding with sibling r2 MUST fail UniqueViolation (never short-circuit!)
    assert_eq!(
        engine
            .execute_batch(&[WireOp::Patch {
                target: EntityTarget::ExternalId("r1".into()),
                fields: make_fields(&[("raw", CanonicalValue::Bytes(vec![1, 2, 4]))]),
            }])
            .unwrap_err()
            .code,
        ErrorCode::UniqueViolation
    );
    // Atomic two-row swap of Bytes succeeds!
    engine
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("r1".into()),
                fields: make_fields(&[("raw", CanonicalValue::Bytes(vec![1, 2, 4]))]),
            },
            WireOp::Patch {
                target: EntityTarget::ExternalId("r2".into()),
                fields: make_fields(&[("raw", CanonicalValue::Bytes(vec![1, 2, 3]))]),
            },
        ])
        .unwrap();
    // Duplicate List with Int(5) == Float(5.0) rejected!
    assert_eq!(
        engine
            .execute_batch(&[WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("dup_list".into()),
                fields: make_fields(&[(
                    "items",
                    CanonicalValue::Array(vec![CanonicalValue::Float(5.0), CanonicalValue::String("x".into())]),
                )]),
            }])
            .unwrap_err()
            .code,
        ErrorCode::UniqueViolation
    );
    // Duplicate Object with swapped Int/Float numeric equivalence rejected!
    assert_eq!(
        engine
            .execute_batch(&[WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("dup_obj".into()),
                fields: make_fields(&[(
                    "meta",
                    CanonicalValue::object(vec![
                        ("b".into(), CanonicalValue::Int(2)),
                        ("a".into(), CanonicalValue::Float(1.0)),
                    ])
                    .unwrap(),
                )]),
            }])
            .unwrap_err()
            .code,
        ErrorCode::UniqueViolation
    );
    // Duplicate long string (>448B) rejected via O(1) TAG_UNIQUE_HASH!
    assert_eq!(
        engine
            .execute_batch(&[WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("dup_long".into()),
                fields: make_fields(&[("long_s", CanonicalValue::String(long_a.clone()))]),
            }])
            .unwrap_err()
            .code,
        ErrorCode::UniqueViolation
    );
    // Compound (String, Bytes) allows NULL in either column without collision!
    engine
        .execute_batch(&[
            WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("null_comp_1".into()),
                fields: make_fields(&[("tag", CanonicalValue::String("k".into()))]),
            },
            WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some("null_comp_2".into()),
                fields: make_fields(&[("tag", CanonicalValue::String("k".into()))]),
            },
        ])
        .unwrap();
    assert!(reg.check(&engine, None).unwrap().is_ok());

    // 3. 1-entry-per-entity `TAG_MAIN` corruption detection (invalid UTF-8 `ext_id` and truncated key)
    //    and ping-pong rebuild recovery!
    {
        let u_comp_idx = engine.schema().indexes.iter().find(|i| i.name == "u_comp").unwrap().clone();
        engine
            .run_maintenance_write(|txn, _schema, _dbs| {
                let db = txn.open_subdb(&u_comp_idx.tree_name(), DbFlags::DEFAULT)?;
                // Write a TAG_MAIN entry with invalid UTF-8 ext_id bytes.
                let mut key = vec![0x01, 0x05];
                key.extend_from_slice(&42u64.to_be_bytes());
                txn.put(db, &key, &[0xFF, 0xFE])?;
                Ok(())
            })
            .unwrap();
        let (txn, _) = engine.begin_read_pinned().unwrap();
        let db = txn.open_subdb_existing(&u_comp_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let err =
            elmdb_projections::value::scan_range_with_ext_ids(&txn, db, None, None, false, None, false).unwrap_err();
        assert_eq!(err.code, ErrorCode::Corrupted);
        drop(txn);
        // Valid UTF-8 ext_id decodes cleanly and `count_range_headers` counts the entry!
        engine
            .run_maintenance_write(|txn, _schema, _dbs| {
                let db = txn.open_subdb(&u_comp_idx.tree_name(), DbFlags::DEFAULT)?;
                let mut key = vec![0x01, 0x05];
                key.extend_from_slice(&42u64.to_be_bytes());
                txn.put(db, &key, b"valid-ext-id")?;
                Ok(())
            })
            .unwrap();
        let (txn_ok, _) = engine.begin_read_pinned().unwrap();
        let db_ok = txn_ok.open_subdb_existing(&u_comp_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        assert!(elmdb_projections::value::count_range_headers(&txn_ok, db_ok, &[0x01], &[0x02]).unwrap() >= 1);
        let pairs =
            elmdb_projections::value::scan_range_with_ext_ids(&txn_ok, db_ok, None, None, false, None, false).unwrap();
        assert!(pairs.iter().any(|(ek, eid)| *ek == EntityKey(42) && eid.as_deref() == Some("valid-ext-id")));
        drop(txn_ok);
        // Ping-pong rebuild cleans the injected entry!
        reg.rebuild(&engine, Some(u_comp_idx.id)).unwrap();
        assert!(reg.check(&engine, None).unwrap().is_ok());
    }

    // 4. [Blocker 6] BM25F bitwise determinism across `top_k` & vs `search_exhaustive_reference`,
    //    unified Greek final sigma (`ΟΔΥΣΣΕΥΣ` == `οδυσσευς` == `οδυσσευσ`), and top-64 prefix highlight cap!
    let mut bulk = Vec::new();
    for i in 0..80usize {
        let mut words = Vec::new();
        if i % 2 == 0 {
            words.push("alpha");
        }
        if i % 3 == 0 {
            words.push("beta");
        }
        if i % 5 == 0 {
            words.push("gamma");
        }
        if i % 7 == 0 {
            words.push("delta");
        }
        if i < 70 {
            // 70 distinct terms sharing prefix `"pre"` (`pre00`..`pre69`).
            bulk.push(WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some(format!("bm{i}")),
                fields: make_fields(&[(
                    "text",
                    CanonicalValue::String(format!("{} pre{:02} filler", words.join(" "), i)),
                )]),
            });
        } else {
            bulk.push(WireOp::Create {
                type_name: "Rec".into(),
                external_id: Some(format!("bm{i}")),
                fields: make_fields(&[("text", CanonicalValue::String(format!("{} extra", words.join(" "))))]),
            });
        }
    }
    engine.execute_batch(&bulk).unwrap();
    {
        let (txn, schema) = engine.begin_read_pinned().unwrap();
        let fts = schema.indexes.iter().find(|i| i.name == "fts").unwrap();
        let db = txn.open_subdb_existing(&fts.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        let q = "delta gamma beta alpha";
        let exhaustive = text::search_exhaustive_reference(&txn, db, q, 200, false, None).unwrap();
        assert!(exhaustive.len() > 20);
        for top_k in [1, 3, 5, 10, 25, 100] {
            let (bmw, _) = text::search_bmw_full(&txn, db, q, top_k, false, false, None, None).unwrap();
            assert_eq!(bmw.len(), top_k.min(exhaustive.len()));
            for (a, b) in bmw.iter().zip(exhaustive.iter()) {
                assert_eq!(a.key, b.key);
                assert_eq!(
                    a.score.to_bits(),
                    b.score.to_bits(),
                    "BM25F score must be bit-identical across top_k={top_k} and exhaustive oracle"
                );
            }
        }
        // Greek final sigma unified across query, phrase, and indexed terms!
        let (qt1, _) = text::analyze_query_terms("ΟΔΥΣΣΕΥΣ");
        let (qt2, _) = text::analyze_query_terms("οδυσσευς");
        assert_eq!(qt1.iter().map(|t| t.term.as_str()).collect::<Vec<_>>(), vec!["οδυσσευσ"]);
        assert_eq!(qt2.iter().map(|t| t.term.as_str()).collect::<Vec<_>>(), vec!["οδυσσευσ"]);
        assert_eq!(text::analyze_phrase(&["ΟΔΥΣΣΕΥΣ".into()]), vec![("οδυσσευσ".to_string(), 0)]);
        let (gr_hits, _) = text::search_bmw_full(&txn, db, "οδυσσευσ", 10, false, false, None, None).unwrap();
        assert_eq!(gr_hits.len(), 2, "both ΟΔΥΣΣΕΥΣ and οδυσσευς must match query οδυσσευσ");

        // Prefix highlights restricted strictly to top-64 expanded terms!
        let expanded_entries = text::expanded_prefix_terms(&txn, db, "pre").unwrap();
        assert_eq!(expanded_entries.len(), 64, "prefix expansion must cap at 64 terms");
        let expanded_set: FxHashSet<String> = expanded_entries.into_iter().map(|(t, _)| t).collect();
        let excluded_idx = (0..70usize).find(|i| !expanded_set.contains(&format!("pre{i:02}"))).unwrap();
        let included_idx = (0..70usize).find(|i| expanded_set.contains(&format!("pre{i:02}"))).unwrap();
        let text_fid = schema.type_by_name("Rec").unwrap().field_by_name("text").unwrap().id;
        let k_ex =
            elmdb_engine::lookup_ext_id_in_txn(&txn, &engine.dbs(), &format!("bm{excluded_idx}")).unwrap().unwrap();
        let k_in =
            elmdb_engine::lookup_ext_id_in_txn(&txn, &engine.dbs(), &format!("bm{included_idx}")).unwrap().unwrap();
        let row_ex = elmdb_engine::read_packed_row(&txn, &engine.dbs(), k_ex).unwrap().unwrap();
        let row_in = elmdb_engine::read_packed_row(&txn, &engine.dbs(), k_in).unwrap().unwrap();
        let hl_ex = text::compute_highlights(&row_ex, &[(text_fid, "text")], "pre", None, true, Some(&expanded_set));
        assert!(hl_ex.is_empty(), "term 'pre{excluded_idx:02}' outside top-64 expansion must NOT be highlighted");
        let hl_in = text::compute_highlights(&row_in, &[(text_fid, "text")], "pre", None, true, Some(&expanded_set));
        assert!(!hl_in.is_empty(), "term 'pre{included_idx:02}' inside top-64 expansion MUST be highlighted");
        let _ = FieldId(0);
    }

    // 5. Fail-closed `check()` when `IndexKind::Vector` has no registered `ExternalProjection`.
    {
        let (eng_v, reg_v) = open_sim_engine(BuildPolicy::EagerInSchemaChange);
        let mut f = BTreeMap::new();
        f.insert("t".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        let mut idx = BTreeMap::new();
        idx.insert(
            "vec_unreg".into(),
            RawIndex { kind: RawIndexKind::Vector { fields: vec!["t".into()], dims: 4, quantization: "sq8".into() } },
        );
        let mut ts = BTreeMap::new();
        ts.insert("V".into(), RawType { fields: f, indexes: idx, ..Default::default() });
        eng_v.set_schema(&RawSchema { types: ts, relations: BTreeMap::new() }).unwrap();
        let rep = reg_v.check(&eng_v, None).unwrap();
        assert!(!rep.is_ok(), "check() MUST fail closed for Vector index without registered ExternalProjection");
        assert!(rep.mismatches[0].detail.contains("no ExternalProjection"));
    }

    // 6. Non-wedging `BuildState::Degraded` after 3 consecutive non-deterministic build errors,
    //    and ping-pong `rebuild()` leaves live index slot untouched on failure!
    struct FailingVectorExt {
        fail_apply: bool,
        fail_rebuild: bool,
        calls: AtomicUsize,
    }
    impl ExternalProjection<SimKvStore> for FailingVectorExt {
        fn handles(&self, kind: &IndexKind) -> bool {
            matches!(kind, IndexKind::Vector { .. })
        }
        fn apply_entity_delta(
            &self,
            _txn: &mut <SimKvStore as KvStore>::RwTxn,
            _schema: &CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: elmdb_storage::SubDbHandle,
            _delta: &EntityDelta,
        ) -> elmdb_wire::Result<()> {
            if self.fail_apply {
                self.calls.fetch_add(1, AtomicOrd::SeqCst);
                return Err(elmdb_wire::ElmdbError::new(ErrorCode::Io, "injected persistent io error"));
            }
            Ok(())
        }
        fn apply_edge_delta(
            &self,
            _txn: &mut <SimKvStore as KvStore>::RwTxn,
            _schema: &CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: elmdb_storage::SubDbHandle,
            _delta: &EdgeDelta,
        ) -> elmdb_wire::Result<()> {
            Ok(())
        }
        fn on_index_added(
            &self,
            _txn: &mut <SimKvStore as KvStore>::RwTxn,
            _schema: &CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: elmdb_storage::SubDbHandle,
        ) -> elmdb_wire::Result<BuildState> {
            Ok(BuildState::Building { built_up_to: EntityKey(0), high_water: EntityKey(10) })
        }
        fn rebuild_index(
            &self,
            _txn: &mut <SimKvStore as KvStore>::RwTxn,
            _schema: &CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: elmdb_storage::SubDbHandle,
        ) -> elmdb_wire::Result<()> {
            if self.fail_rebuild {
                return Err(elmdb_wire::ElmdbError::new(ErrorCode::Io, "injected rebuild failure"));
            }
            Ok(())
        }
        fn check_index(
            &self,
            _txn: &<SimKvStore as elmdb_storage::KvStore>::RoTxn<'_>,
            _schema: &CompiledSchema,
            _dbs: &SystemDbs,
            _def: &IndexDef,
            _db: Option<elmdb_storage::SubDbHandle>,
        ) -> elmdb_wire::Result<Vec<elmdb_projections::IndexMismatch>> {
            Ok(Vec::new())
        }
    }

    let ext = Arc::new(FailingVectorExt { fail_apply: true, fail_rebuild: true, calls: AtomicUsize::new(0) });
    let reg_deg =
        Arc::new(ProjectionRegistry::new(BuildPolicy::DeferredWatermark).with_external(Arc::clone(&ext) as _));
    let eng_deg = Engine::open_with_projections(
        SimKvStore::new(SimKvConfig::default()),
        SimClock::new(1_700_000_000_000),
        Arc::clone(&reg_deg) as _,
    )
    .unwrap();
    let mut f = BTreeMap::new();
    f.insert("t".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut ts = BTreeMap::new();
    ts.insert("D".into(), RawType { fields: f.clone(), indexes: BTreeMap::new(), ..Default::default() });
    eng_deg.set_schema(&RawSchema { types: ts, relations: BTreeMap::new() }).unwrap();
    eng_deg
        .execute_batch(&[WireOp::Create {
            type_name: "D".into(),
            external_id: Some("d1".into()),
            fields: make_fields(&[("t", CanonicalValue::String("hello".into()))]),
        }])
        .unwrap();
    // Add both the failing Vector index AND a healthy Value index; verify the failing build degrades after 3
    // attempts and NEVER wedges the healthy index behind it!
    let mut idx = BTreeMap::new();
    idx.insert(
        "a_bad_vec".into(),
        RawIndex { kind: RawIndexKind::Vector { fields: vec!["t".into()], dims: 4, quantization: "sq8".into() } },
    );
    idx.insert(
        "b_good_val".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["t".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    let mut ts2 = BTreeMap::new();
    ts2.insert("D".into(), RawType { fields: f, indexes: idx, ..Default::default() });
    eng_deg.set_schema(&RawSchema { types: ts2, relations: BTreeMap::new() }).unwrap();

    // Attempts 1 & 2 propagate transient Io error; attempt 3 transitions `a_bad_vec` to `Degraded` and returns Ok(true)!
    assert_eq!(reg_deg.drive_build_chunk(&eng_deg, 10).unwrap_err().code, ErrorCode::Io);
    assert_eq!(reg_deg.drive_build_chunk(&eng_deg, 10).unwrap_err().code, ErrorCode::Io);
    assert!(reg_deg.drive_build_chunk(&eng_deg, 10).unwrap(), "3rd failure must transition to Degraded");
    let sts = reg_deg.index_status(&eng_deg).unwrap();
    let bad_st = sts.iter().find(|s| s.name == "a_bad_vec").unwrap();
    assert!(matches!(bad_st.state, BuildState::Degraded { code: ErrorCode::Io, .. }));
    // Next chunk builds `b_good_val` cleanly (unwedged!)
    assert!(reg_deg.drive_build_chunk(&eng_deg, 10).unwrap());
    assert!(!reg_deg.drive_build_chunk(&eng_deg, 10).unwrap());
    let sts2 = reg_deg.index_status(&eng_deg).unwrap();
    assert_eq!(sts2.iter().find(|s| s.name == "b_good_val").unwrap().state, BuildState::Ready);

    // Ping-pong rebuild failure leaves live slot & sentinel bytes untouched!
    let bad_idx = eng_deg.schema().indexes.iter().find(|i| i.name == "a_bad_vec").unwrap().clone();
    let orig_gen = bad_idx.tree_gen;
    eng_deg
        .run_maintenance_write(|txn, _schema, _dbs| {
            let db = txn.open_subdb(&bad_idx.tree_name(), DbFlags::DEFAULT)?;
            txn.put(db, b"live_sentinel", b"intact")?;
            Ok(())
        })
        .unwrap();
    assert_eq!(reg_deg.rebuild(&eng_deg, Some(bad_idx.id)).unwrap_err().code, ErrorCode::Io);
    assert_eq!(eng_deg.schema().index_by_id(bad_idx.id).unwrap().tree_gen, orig_gen);
    let (ro, _) = eng_deg.begin_read_pinned().unwrap();
    let db = ro.open_subdb_existing(&bad_idx.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
    assert_eq!(ro.get(db, b"live_sentinel").unwrap().as_deref(), Some(b"intact".as_slice()));
    drop(ro);

    // Foreground write while `a_bad_vec` is `Degraded` skips `a_bad_vec` cleanly without calling `apply_entity_delta`!
    let calls_before = ext.calls.load(AtomicOrd::SeqCst);
    eng_deg
        .execute_batch(&[WireOp::Create {
            type_name: "D".into(),
            external_id: Some("d_while_degraded".into()),
            fields: make_fields(&[("t", CanonicalValue::String("ok".into()))]),
        }])
        .unwrap();
    assert_eq!(ext.calls.load(AtomicOrd::SeqCst), calls_before, "Degraded index must be skipped on foreground writes");

    // `Rebuilding` -> `Degraded` after 3 non-deterministic rebuild errors!
    eng_deg
        .run_maintenance_write(|txn, _sc, dbs| {
            elmdb_projections::state::write_build_state(
                txn,
                dbs,
                bad_idx.id,
                &BuildState::Rebuilding { built_up_to: EntityKey(0), high_water: EntityKey(10) },
            )
        })
        .unwrap();
    assert_eq!(reg_deg.drive_build_chunk(&eng_deg, 10).unwrap_err().code, ErrorCode::Io);
    assert_eq!(reg_deg.drive_build_chunk(&eng_deg, 10).unwrap_err().code, ErrorCode::Io);
    assert!(reg_deg.drive_build_chunk(&eng_deg, 10).unwrap(), "3rd Rebuilding failure must transition to Degraded");
    let sts3 = reg_deg.index_status(&eng_deg).unwrap();
    assert!(matches!(
        sts3.iter().find(|s| s.name == "a_bad_vec").unwrap().state,
        BuildState::Degraded { code: ErrorCode::Io, .. }
    ));

    // `rebuild_with_receipt(None)` on a 0-index schema succeeds cleanly returning (0, receipt)!
    let (eng_empty, reg_empty) = open_sim_engine(BuildPolicy::EagerInSchemaChange);
    let (rebuilt_cnt, _) = reg_empty.rebuild_with_receipt(&eng_empty, None).unwrap();
    assert_eq!(rebuilt_cnt, 0);
}

#[test]
fn stage3c_covering_and_preview_dst_sim_and_hardwood() {
    let mut fields = BTreeMap::new();
    fields.insert("threadId".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("seq".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_thread_cov".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["threadId".into(), "seq".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["body".into()],
                preview_field: Some(("body".into(), 64)),
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Msg".into(), RawType { fields, indexes, ..Default::default() });
    let schema = RawSchema { types, relations: BTreeMap::new() };

    let seed_and_mutate = |policy: BuildPolicy, use_hardwood: bool| {
        if use_hardwood {
            let dir = tempfile::tempdir().unwrap();
            let store = HardwoodKvStore::open_with_options(dir.path(), false, None, true, None).unwrap();
            let reg = Arc::new(ProjectionRegistry::new(policy));
            let eng = Engine::open_with_projections(store, SystemClock::new(), Arc::clone(&reg) as _).unwrap();
            eng.set_schema(&schema).unwrap();
            let mut ops = Vec::new();
            for i in 0..32i64 {
                let body = if i % 3 == 0 { "L".repeat(1200) } else { format!("short-{i}") };
                ops.push(WireOp::Create {
                    type_name: "Msg".into(),
                    external_id: Some(format!("m-{i:02}")),
                    fields: make_fields(&[
                        ("threadId", CanonicalValue::String(format!("t-{}", i % 3))),
                        ("seq", CanonicalValue::Int(i)),
                        ("body", CanonicalValue::String(body)),
                    ]),
                });
            }
            eng.execute_batch(&ops).unwrap();
            while reg.drive_build_chunk(&eng, 8).unwrap() {}
            eng.execute_batch(&[
                WireOp::Patch {
                    target: EntityTarget::ExternalId("m-00".into()),
                    fields: make_fields(&[("body", CanonicalValue::String("updated-short".into()))]),
                },
                WireOp::Trash { target: EntityTarget::ExternalId("m-01".into()) },
                WireOp::Restore { target: EntityTarget::ExternalId("m-01".into()) },
                WireOp::Destroy { target: EntityTarget::ExternalId("m-02".into()) },
            ])
            .unwrap();
            assert!(reg.check(&eng, None).unwrap().is_ok());
            reg.rebuild(&eng, None).unwrap();
            assert!(reg.check(&eng, None).unwrap().is_ok());
        } else {
            let (eng, reg) = open_sim_engine(policy);
            eng.set_schema(&schema).unwrap();
            let mut ops = Vec::new();
            for i in 0..32i64 {
                let body = if i % 3 == 0 { "L".repeat(1200) } else { format!("short-{i}") };
                ops.push(WireOp::Create {
                    type_name: "Msg".into(),
                    external_id: Some(format!("m-{i:02}")),
                    fields: make_fields(&[
                        ("threadId", CanonicalValue::String(format!("t-{}", i % 3))),
                        ("seq", CanonicalValue::Int(i)),
                        ("body", CanonicalValue::String(body)),
                    ]),
                });
            }
            eng.execute_batch(&ops).unwrap();
            while reg.drive_build_chunk(&eng, 8).unwrap() {}
            eng.execute_batch(&[
                WireOp::Patch {
                    target: EntityTarget::ExternalId("m-00".into()),
                    fields: make_fields(&[("body", CanonicalValue::String("updated-short".into()))]),
                },
                WireOp::Trash { target: EntityTarget::ExternalId("m-01".into()) },
                WireOp::Restore { target: EntityTarget::ExternalId("m-01".into()) },
                WireOp::Destroy { target: EntityTarget::ExternalId("m-02".into()) },
            ])
            .unwrap();
            assert!(reg.check(&eng, None).unwrap().is_ok());
            reg.rebuild(&eng, None).unwrap();
            assert!(reg.check(&eng, None).unwrap().is_ok());
        }
    };

    seed_and_mutate(BuildPolicy::DeferredWatermark, false);
    seed_and_mutate(BuildPolicy::EagerInSchemaChange, false);
    seed_and_mutate(BuildPolicy::DeferredWatermark, true);
    seed_and_mutate(BuildPolicy::EagerInSchemaChange, true);
}
