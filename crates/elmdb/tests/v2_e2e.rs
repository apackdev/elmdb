use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use elmdb::protocol::{
    FieldDefinition, FieldSpec, IndexDefinition, QueryAnswerBody, QueryFilter, QueryScore, QuerySource, QuerySpec,
    QueryStep, QueryTerminal, RelationDefinition, RelationEndpoint, Schema, TypeDefinition,
};
use elmdb::{
    BackupInto, BuildPolicy, CanonicalValue, CommitReturnFlags, Database, EntityTarget, ErrorCode, ExecBudgets,
    OpenOptions, WatchPolicy, WireOp, encode_batch,
};
use tempfile::tempdir;

fn make_schema() -> Schema {
    let mut note_fields = BTreeMap::new();
    note_fields.insert("title".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    note_fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: false });
    note_fields
        .insert("priority".into(), FieldDefinition { kind: FieldSpec::Integer, optional: true, nullable: false });

    let mut note_indexes = BTreeMap::new();
    note_indexes.insert(
        "by_priority".into(),
        IndexDefinition::Value {
            fields: vec!["priority".into()],
            unique: false,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    note_indexes.insert(
        "by_title".into(),
        IndexDefinition::Order { field: "title".into(), locale: "en".into(), store_ext_id: true },
    );
    note_indexes
        .insert("search".into(), IndexDefinition::Text { fields: vec![("title".into(), 3), ("body".into(), 1)] });
    note_indexes.insert("fuzzy".into(), IndexDefinition::Trigram { fields: vec!["title".into()] });
    note_indexes.insert(
        "vec".into(),
        IndexDefinition::Vector { fields: vec!["body".into()], dims: 4, quantization: "sq8".into() },
    );
    note_indexes.insert("rank".into(), IndexDefinition::Rank { relations: vec!["links".into()], weighted: false });

    let mut types = BTreeMap::new();
    types.insert(
        "note".into(),
        TypeDefinition {
            fields: note_fields,
            indexes: note_indexes,
            additional_fields: false,
            short_code: Some("n".into()),
            change_order: false,
            declared_by: None,
        },
    );

    let mut relations = BTreeMap::new();
    relations.insert(
        "links".into(),
        RelationDefinition {
            endpoints: vec![RelationEndpoint { source: "note".into(), target: "note".into() }],
            ..Default::default()
        },
    );

    Schema { dollar_schema: None, types, relations }
}

#[test]
fn full_v2_e2e_lifecycle_queries_watches_hooks_backup_dump_load() {
    let dir = tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();

    // 1. Schema + beforeCommit hook
    let ch = db.set_schema(&make_schema()).unwrap();
    assert_eq!(ch.added_indexes.len(), 6);

    let mut wants = elmdb::TypeMask::empty();
    let note_tid = db.schema().unwrap().type_by_name("note").unwrap().id;
    wants.insert(note_tid);
    let hook_hits = Arc::new(AtomicUsize::new(0));
    let hook_hits_c = Arc::clone(&hook_hits);
    let hook_id = db
        .register_before_commit(elmdb::BeforeCommitHook {
            wants,
            callback: Arc::new(move |_ctx| {
                hook_hits_c.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }),
        })
        .unwrap();

    // 2. Binary elmdb-wire batch with intra-batch BatchSlot linking!
    let ops = vec![
        WireOp::Create {
            type_name: "note".into(),
            external_id: Some("n-rust".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("Rust Architecture".into())),
                ("body".into(), CanonicalValue::String("Zero copy LMDB engine design".into())),
                ("priority".into(), CanonicalValue::Int(1)),
            ],
        },
        WireOp::Create {
            type_name: "note".into(),
            external_id: Some("n-graph".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("Graph Algorithms".into())),
                ("body".into(), CanonicalValue::String("PageRank Leiden and shortest paths".into())),
                ("priority".into(), CanonicalValue::Int(2)),
            ],
        },
        WireOp::Link {
            rel_kind: "links".into(),
            source: EntityTarget::BatchSlot(0),
            target: EntityTarget::BatchSlot(1),
            weight: None,
            info: None,
        },
    ];
    let frame = encode_batch(CommitReturnFlags::default(), &ops);
    let res = db.execute_wire_batch(&frame).unwrap();
    assert_eq!(res.created_ids, vec!["n-rust".to_owned(), "n-graph".to_owned()]);
    assert_eq!(hook_hits.load(Ordering::Relaxed), 1);
    assert!(db.unregister_before_commit(hook_id));

    // 3. Embeddings + flush (drains HNSW + PageRank!)
    db.set_embeddings("vec", "n-rust", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    db.set_embeddings("vec", "n-graph", &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
    db.flush().unwrap();

    // 4. Structured + ICU Order + BM25F + Vector + GraphAnalyze queries!
    let q_all = QuerySpec {
        source: QuerySource::Type { type_name: "note".into(), include_trashed: false },
        steps: vec![
            QueryStep::Filter {
                expr: QueryFilter::Range {
                    field: "priority".into(),
                    low: Some((serde_json::json!(1), true)),
                    high: None,
                },
            },
            QueryStep::OrderSlice {
                by: "field".into(),
                field: Some("title".into()),
                dir: "asc".into(),
                locale: Some("en".into()),
                after_id: None,
                after_score: None,
                after_value: None,
                after_cursor: None,
                offset: None,
                limit: None,
            },
        ],
        terminal: Some(QueryTerminal::Rows { fields: None, preview_fields: Default::default() }),
        explain: true,
    };
    let ans = db.execute_query_spec(&q_all, ExecBudgets::default()).unwrap();
    assert!(ans.explain.is_some());
    match ans.body {
        QueryAnswerBody::Rows { rows } => {
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].id, "n-graph"); // "Graph Algorithms" < "Rust Architecture"
            assert_eq!(rows[1].id, "n-rust");
        }
        other => panic!("expected Rows, got {other:?}"),
    }

    // BM25F search
    let q_bm25 = QuerySpec {
        source: QuerySource::Type { type_name: "note".into(), include_trashed: false },
        steps: vec![QueryStep::Score {
            spec: QueryScore::Bm25f {
                index: "search".into(),
                query: "LMDB engine".into(),
                require_all: false,
                prefix: false,
                phrase: None,
                top_k: Some(5),
            },
        }],
        terminal: Some(QueryTerminal::Hits { fields: None, highlights: false }),
        explain: false,
    };
    match db.execute_query_spec(&q_bm25, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Hits { hits } => {
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].id, "n-rust");
        }
        other => panic!("expected Hits, got {other:?}"),
    }

    // Vector nearest neighbor
    let q_vec = QuerySpec {
        source: QuerySource::Type { type_name: "note".into(), include_trashed: false },
        steps: vec![QueryStep::Score {
            spec: QueryScore::VectorNear { index: "vec".into(), vector: vec![0.95, 0.05, 0.0, 0.0], top_k: 2 },
        }],
        terminal: Some(QueryTerminal::Hits { fields: None, highlights: false }),
        explain: false,
    };
    match db.execute_query_spec(&q_vec, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Hits { hits } => {
            assert_eq!(hits[0].id, "n-rust");
        }
        other => panic!("expected Hits, got {other:?}"),
    }

    // Graph analyze (PPR from n-rust reaches n-graph!)
    let q_ppr = QuerySpec {
        source: QuerySource::Type { type_name: "note".into(), include_trashed: false },
        steps: vec![QueryStep::GraphPpr {
            rel_kinds: vec!["links".into()],
            weighted: false,
            seeds: vec![("n-rust".into(), 1.0)],
            damping: 0.85,
            iterations: 20,
            tolerance: 1e-6,
        }],
        terminal: Some(QueryTerminal::Hits { fields: None, highlights: false }),
        explain: false,
    };
    match db.execute_query_spec(&q_ppr, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Hits { hits } => {
            assert!(hits.iter().any(|h| h.id == "n-graph"));
        }
        other => panic!("expected Hits, got {other:?}"),
    }

    // 5. Live query watch registration + mutation invalidation + tick!
    let (wid, init_ans) = db.register_query_watch(&q_all, WatchPolicy::default(), 1000).unwrap();
    assert!(matches!(init_ans.body, QueryAnswerBody::Rows { ref rows } if rows.len() == 2));
    assert!(db.watches_settled());

    db.execute_batch(&[WireOp::Create {
        type_name: "note".into(),
        external_id: Some("n-third".into()),
        fields: vec![
            ("title".into(), CanonicalValue::String("Alpha".into())),
            ("priority".into(), CanonicalValue::Int(3)),
        ],
    }])
    .unwrap();
    assert!(!db.watches_settled());

    let tick = db.tick_watches(u64::MAX / 2);
    assert_eq!(tick.due_ids, vec![wid]);
    let (rerun_ans, changed) = db.rerun_query_watch(wid, &q_all, u64::MAX / 2, 1).unwrap();
    assert!(changed); // changed from 2 rows to 3 rows!
    assert!(matches!(rerun_ans.body, QueryAnswerBody::Rows { ref rows } if rows.len() == 3));
    assert!(db.watches_settled());
    db.unregister_watch(wid);

    // 6. Check + rebuild + stats
    db.flush().unwrap();
    let chk = db.check(None).unwrap();
    assert!(chk.is_clean(), "expected clean check, got {:?}", chk.mismatches);
    db.rebuild(None).unwrap();
    let chk2 = db.check(None).unwrap();
    assert!(chk2.is_clean());

    let stats = db.stats().unwrap();
    assert_eq!(stats.type_counts.get("note"), Some(&3));
    assert_eq!(stats.index_count, 6);

    // 7. Backup (New + Backups overwrite guard)
    let backup_dir = tempdir().unwrap();
    let b_target = backup_dir.path().join("snap1");
    db.backup_into(&b_target, BackupInto::New).unwrap();
    assert_eq!(db.backup_into(&b_target, BackupInto::New).unwrap_err().code, ErrorCode::AlreadyExists);
    db.backup_into(&b_target, BackupInto::Backups).unwrap();

    let b_db = Database::open(&b_target, OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert!(b_db.get_row("n-rust").unwrap().is_some());
    b_db.close().unwrap();

    // 8. Dump + Load into brand-new DB
    let dump_dir = tempdir().unwrap();
    let dump_file = dump_dir.path().join("export.json");
    let d_rep = elmdb::dump::dump(&db, &dump_file).unwrap();
    assert_eq!(d_rep.entities, 3);
    assert_eq!(d_rep.relations, 1);
    assert_eq!(d_rep.embeddings, 2);

    let loaded_dir = dump_dir.path().join("reloaded");
    let l_rep = elmdb::dump::load(&dump_file, &loaded_dir).unwrap();
    assert_eq!(l_rep.entities, 3);
    let reloaded = Database::open(&loaded_dir, OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert!(reloaded.check(None).unwrap().is_clean());
    assert_eq!(reloaded.get_edges("n-rust", Some("links"), elmdb::EdgeDir::Out).unwrap().len(), 1);
    reloaded.close().unwrap();

    // 9. Archive type + purge_archived
    db.set_schema(&Schema::default()).unwrap();
    let purged = db.purge_archived("note").unwrap();
    assert_eq!(purged, 3);
    assert!(db.get_row("n-rust").unwrap().is_none());

    db.close().unwrap();
    assert_eq!(db.stats().unwrap_err().code, ErrorCode::Closed);
}

#[test]
fn review_regressions_lossless_dump_load_backup_sidecar_readonly_and_typed_queries() {
    let tmp = tempdir().unwrap();
    let db_dir = tmp.path().join("main");
    let db =
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("slug".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    fields.insert("raw".into(), FieldDefinition { kind: FieldSpec::Bytes, optional: true, nullable: false });
    fields.insert("ts".into(), FieldDefinition { kind: FieldSpec::Timestamp, optional: true, nullable: false });
    fields.insert("big".into(), FieldDefinition { kind: FieldSpec::Int64, optional: true, nullable: false });
    fields.insert(
        "peer".into(),
        FieldDefinition {
            kind: FieldSpec::Ref {
                to: vec!["Item".into()],
                on_delete: elmdb::protocol::ProtocolOnDelete::AllowDangling,
            },
            optional: true,
            nullable: false,
        },
    );

    let mut indexes = BTreeMap::new();
    indexes.insert(
        "uniq_slug".into(),
        IndexDefinition::Value {
            fields: vec!["slug".into()],
            unique: true,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    indexes.insert(
        "by_ts".into(),
        IndexDefinition::Value {
            fields: vec!["ts".into()],
            unique: false,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    indexes.insert(
        "by_peer".into(),
        IndexDefinition::Value {
            fields: vec!["peer".into()],
            unique: false,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    indexes.insert(
        "vec".into(),
        IndexDefinition::Vector { fields: vec!["slug".into()], dims: 2, quantization: "sq8".into() },
    );

    let mut types = BTreeMap::new();
    types.insert("Item".into(), TypeDefinition { fields, indexes, ..Default::default() });
    let mut legacy_fields = BTreeMap::new();
    legacy_fields.insert("k".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    types.insert("Legacy".into(), TypeDefinition { fields: legacy_fields, ..Default::default() });

    let mut relations = BTreeMap::new();
    relations.insert(
        "rel".into(),
        RelationDefinition {
            cardinality: elmdb::protocol::ProtocolCardinality::ManyToOne,
            endpoints: vec![RelationEndpoint { source: "Item".into(), target: "Item".into() }],
            ..Default::default()
        },
    );

    let full_schema = Schema { dollar_schema: None, types: types.clone(), relations: relations.clone() };
    db.set_schema(&full_schema).unwrap();

    // P0-1: compiled_to_protocol_schema roundtrips relations & Ref onDelete cleanly!
    let roundtrip = elmdb::protocol::compiled_to_protocol_schema(&db.schema().unwrap(), false);
    db.set_schema(&roundtrip).unwrap();

    // Create cyclic refs + Bytes + Timestamp(ns) + Int64(>2^53) + DanglingRef + trashed unique collision w/ embeddings!
    let big_i64: i64 = (1i64 << 58) + 12345;
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i-trashed".into()),
            fields: vec![("slug".into(), CanonicalValue::String("shared-slug".into()))],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i-a".into()),
            fields: vec![
                ("slug".into(), CanonicalValue::String("a".into())),
                ("raw".into(), CanonicalValue::Bytes(vec![0, 1, 2, 255])),
                ("ts".into(), CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 987_654 }),
                ("big".into(), CanonicalValue::Int(big_i64)),
            ],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i-b".into()),
            fields: vec![
                ("slug".into(), CanonicalValue::String("b".into())),
                ("peer".into(), CanonicalValue::String("i-a".into())),
            ],
        },
        WireOp::Create {
            type_name: "Legacy".into(),
            external_id: Some("leg-1".into()),
            fields: vec![("k".into(), CanonicalValue::String("archived-row".into()))],
        },
    ])
    .unwrap();
    db.set_embeddings("vec", "i-trashed", &[vec![1.0, 0.0]]).unwrap();
    db.set_embeddings("vec", "i-a", &[vec![0.0, 1.0]]).unwrap();
    db.execute_batch(&[
        // Trash i-trashed so i-live can reuse unique slug "shared-slug"!
        WireOp::Trash { target: EntityTarget::ExternalId("i-trashed".into()) },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i-live".into()),
            fields: vec![("slug".into(), CanonicalValue::String("shared-slug".into()))],
        },
        // Cyclic ref i-a -> i-b & legitimate AllowDangling ref on i-live via create+destroy
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("gone-entity".into()),
            fields: vec![("slug".into(), CanonicalValue::String("gone-slug".into()))],
        },
        WireOp::Patch {
            target: EntityTarget::ExternalId("i-a".into()),
            fields: vec![("peer".into(), CanonicalValue::String("i-b".into()))],
        },
        WireOp::Patch {
            target: EntityTarget::ExternalId("i-live".into()),
            fields: vec![("peer".into(), CanonicalValue::String("gone-entity".into()))],
        },
        WireOp::Destroy { target: EntityTarget::ExternalId("gone-entity".into()) },
    ])
    .unwrap();

    // Archive `Legacy` type (leaving `leg-1` archived in DB)
    types.remove("Legacy");
    db.set_schema(&Schema { dollar_schema: None, types, relations }).unwrap();
    db.flush().unwrap();

    // P0-9: Query filtering on Timestamp & Ref fields!
    let q_ts = QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::Range {
                field: "ts".into(),
                low: Some((serde_json::json!(1_700_000_000_000i64), true)),
                high: None,
            },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    match db.execute_query_spec(&q_ts, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Ids { ids } => assert_eq!(ids, vec!["i-a".to_owned()]),
        other => panic!("expected Ids, got {other:?}"),
    }

    let q_ref = QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::Eq { field: "peer".into(), value: serde_json::json!("i-b") },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    match db.execute_query_spec(&q_ref, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Ids { ids } => assert_eq!(ids, vec!["i-a".to_owned()]),
        other => panic!("expected Ids, got {other:?}"),
    }

    // P1-4: Deleted/missing cursor afterId returns EntityNotFound instead of restarting at EntityKey(0)
    let q_bad_cursor = QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![QueryStep::OrderSlice {
            by: "id".into(),
            field: None,
            dir: "asc".into(),
            locale: None,
            after_id: Some("does-not-exist".into()),
            after_score: None,
            after_value: None,
            after_cursor: None,
            offset: None,
            limit: Some(10),
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    assert_eq!(
        db.execute_query_spec(&q_bad_cursor, ExecBudgets::default()).unwrap_err().code,
        ErrorCode::EntityNotFound
    );

    // P1-5: get_row_resolved resolves EntityRef to external ID (not "__entity_key:N")
    let resolved_a = db.get_row_resolved("i-a").unwrap().unwrap();
    assert_eq!(resolved_a.fields.get("peer"), Some(&serde_json::json!("i-b")));

    // P0-2: Lossless dump & load preserving Bytes, Timestamp(ns), Int64(>2^53), cyclic Refs, DanglingRef, trashed+unique+emb, archived type!
    let dump_file = tmp.path().join("full.json");
    let d_rep = elmdb::dump::dump(&db, &dump_file).unwrap();
    assert_eq!(d_rep.entities, 5);
    assert_eq!(d_rep.embeddings, 2);

    let loaded_dir = tmp.path().join("loaded");
    let l_rep = elmdb::dump::load(&dump_file, &loaded_dir).unwrap();
    assert_eq!(l_rep.entities, 5);

    let loaded = Database::open(&loaded_dir, OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert!(loaded.open_report().restored.is_none());
    assert!(loaded.check(None).unwrap().is_clean());
    let row_a = loaded.get_row("i-a").unwrap().unwrap();
    assert_eq!(row_a.fields.get("raw"), Some(&CanonicalValue::Bytes(vec![0, 1, 2, 255])));
    assert_eq!(row_a.fields.get("ts"), Some(&CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 987_654 }));
    assert_eq!(row_a.fields.get("big"), Some(&CanonicalValue::Int(big_i64)));
    assert_eq!(loaded.get_row_resolved("i-a").unwrap().unwrap().fields.get("peer"), Some(&serde_json::json!("i-b")));
    assert_eq!(
        loaded.get_row("i-live").unwrap().unwrap().fields.get("peer"),
        Some(&CanonicalValue::String("gone-entity".into()))
    );
    assert!(loaded.get_row("i-trashed").unwrap().unwrap().trashed);
    assert!(loaded.get_row("leg-1").unwrap().is_some());
    loaded.close().unwrap();

    // P0-5: Compacted backup includes verified synced.v2 -> opens with status == "clean" (never unsyncedAfterReboot!)
    let bak_dir = tmp.path().join("bak");
    db.backup_into(&bak_dir, BackupInto::New).unwrap();
    let bak = Database::open(&bak_dir, OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert!(bak.open_report().restored.is_none());
    bak.close().unwrap();

    // P0-6: Read-only handle reads backup cleanly and refuses writes with ErrorCode::ReadOnly!
    // (Note: hardwood 82f2845's `Db::open` opens `data` O_RDWR for recovery, so OS `chmod 0444` is not
    // yet supported on hardwood until a read-only open mode is added.)
    {
        let ro_db = Database::open(&bak_dir, OpenOptions { read_only: true, ..Default::default() }).unwrap();
        assert!(ro_db.get_row("i-a").unwrap().is_some());
        assert_eq!(
            ro_db
                .execute_batch(&[WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some("ro-deny".into()),
                    fields: vec![],
                }])
                .unwrap_err()
                .code,
            ErrorCode::ReadOnly
        );
        ro_db.close().unwrap();
    }

    db.close().unwrap();
}

#[test]
fn transact_nested_savepoints_ryow_counters_hooks_and_dump_load() {
    let tmp = tempdir().unwrap();
    let db_dir = tmp.path().join("txn_db");
    let db = Arc::new(
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap(),
    );
    db.set_schema(&make_schema()).unwrap();

    assert_eq!(db.pending_commit_seq(), None);
    assert_eq!(db.get_counter("DOC").unwrap(), 0);

    // 3-level nested transact with RYOW, partial inner rollback, and counters.
    let hook_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen_seq = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen_ryow_in_hook = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_calls_c = Arc::clone(&hook_calls);
    let seen_seq_c = Arc::clone(&seen_seq);
    let seen_ryow_c = Arc::clone(&seen_ryow_in_hook);
    let db_for_hook = Arc::clone(&db);
    let hook_id = db
        .register_host_before_commit(
            elmdb::TypeMask::all(),
            Arc::new(move |delta| {
                hook_calls_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                seen_seq_c.store(delta.commit_seq, std::sync::atomic::Ordering::SeqCst);
                assert_eq!(db_for_hook.pending_commit_seq(), Some(delta.commit_seq));
                // Hook can read uncommitted writes via RYOW and increment counters!
                let n1 = db_for_hook.get_row_resolved("n-outer").unwrap();
                let n2 = db_for_hook.get_row_resolved("n-inner-ok").unwrap();
                let n3 = db_for_hook.get_row_resolved("n-inner-abort").unwrap();
                if n1.is_some() && n2.is_some() && n3.is_none() {
                    seen_ryow_c.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                let _ = db_for_hook.next_counter("HOOK_SEQ")?;
                Ok(None)
            }),
        )
        .unwrap();

    let committed_seq = db
        .transact_scoped(elmdb::TransactOptions::default(), || {
            assert_eq!(db.pending_commit_seq(), None, "lazy unit assigns commit seq on first write");
            assert_eq!(db.next_counter("DOC")?, 1);
            let pseq = db.pending_commit_seq().expect("pending seq after first write inside transact");
            db.execute_batch(&[WireOp::Create {
                type_name: "note".into(),
                external_id: Some("n-outer".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Outer".into())),
                    ("body".into(), CanonicalValue::String("outer body".into())),
                    ("priority".into(), CanonicalValue::Int(1)),
                ],
            }])?;

            // Level 2 commits into Level 1 (must NOT fire beforeCommit yet!)
            db.transact_scoped(elmdb::TransactOptions::default(), || {
                assert_eq!(db.pending_commit_seq(), Some(pseq));
                assert_eq!(db.next_counter("DOC")?, 2);
                db.execute_batch(&[WireOp::Create {
                    type_name: "note".into(),
                    external_id: Some("n-inner-ok".into()),
                    fields: vec![
                        ("title".into(), CanonicalValue::String("Inner OK".into())),
                        ("body".into(), CanonicalValue::String("inner body".into())),
                        ("priority".into(), CanonicalValue::Int(2)),
                    ],
                }])?;

                // Level 3 writes + bumps counter then aborts -> rolled back via native LMDB savepoint!
                let l3: elmdb::Result<()> = db.transact_scoped(elmdb::TransactOptions::default(), || {
                    assert_eq!(db.next_counter("DOC")?, 3);
                    db.execute_batch(&[WireOp::Create {
                        type_name: "note".into(),
                        external_id: Some("n-inner-abort".into()),
                        fields: vec![
                            ("title".into(), CanonicalValue::String("Rolled back".into())),
                            ("body".into(), CanonicalValue::String("gone".into())),
                            ("priority".into(), CanonicalValue::Int(3)),
                        ],
                    }])?;
                    // RYOW sees level 3 write inside level 3!
                    assert!(db.get_row_resolved("n-inner-abort")?.is_some());
                    Err(elmdb_wire::ElmdbError::new(ErrorCode::Cancelled, "rollback L3"))
                });
                assert!(l3.is_err());

                // After L3 rollback: L3 entity & counter gone, L1 + L2 still visible via RYOW & queries!
                assert!(db.get_row_resolved("n-inner-abort")?.is_none());
                assert_eq!(db.get_counter("DOC")?, 2);
                let q_cnt = QuerySpec {
                    source: QuerySource::Type { type_name: "note".into(), include_trashed: false },
                    steps: vec![],
                    terminal: Some(QueryTerminal::Count),
                    explain: false,
                };
                assert!(matches!(
                    db.execute_query_spec(&q_cnt, ExecBudgets::default())?.body,
                    QueryAnswerBody::Count { count: 2 }
                ));
                Ok(())
            })?;

            // beforeCommit MUST NOT have fired yet on inner savepoint release!
            assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            Ok(pseq)
        })
        .unwrap();

    assert_eq!(db.pending_commit_seq(), None);
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 1, "beforeCommit fires ONCE on outermost commit");
    assert_eq!(seen_seq.load(std::sync::atomic::Ordering::SeqCst), committed_seq);
    assert!(seen_ryow_in_hook.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(db.get_counter("DOC").unwrap(), 2);
    assert_eq!(db.get_counter("HOOK_SEQ").unwrap(), 1);
    assert!(db.get_row_resolved("n-outer").unwrap().is_some());
    assert!(db.get_row_resolved("n-inner-ok").unwrap().is_some());
    assert!(db.get_row_resolved("n-inner-abort").unwrap().is_none());

    // Outer rollback reverts ALL nested writes & counters!
    let outer_abort: elmdb::Result<()> = db.transact_scoped(elmdb::TransactOptions::default(), || {
        assert_eq!(db.next_counter("DOC")?, 3);
        db.transact_scoped(elmdb::TransactOptions::default(), || {
            db.execute_batch(&[WireOp::Create {
                type_name: "note".into(),
                external_id: Some("n-outer-abort".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Nope".into())),
                    ("body".into(), CanonicalValue::String("nope".into())),
                    ("priority".into(), CanonicalValue::Int(9)),
                ],
            }])?;
            Ok(())
        })?;
        Err(elmdb_wire::ElmdbError::new(ErrorCode::Cancelled, "abort outer"))
    });
    assert!(outer_abort.is_err());
    assert_eq!(db.get_counter("DOC").unwrap(), 2);
    assert!(db.get_row_resolved("n-outer-abort").unwrap().is_none());
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    // run_before_commit: false bypasses hooks cleanly (used by projection catch-up chunks!)
    db.transact_scoped(elmdb::TransactOptions { run_before_commit: false, ..Default::default() }, || {
        db.set_counter("IMPORT", 42)?;
        db.execute_batch(&[WireOp::Create {
            type_name: "note".into(),
            external_id: Some("n-no-hook".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("Catchup".into())),
                ("body".into(), CanonicalValue::String("no hook".into())),
                ("priority".into(), CanonicalValue::Int(4)),
            ],
        }])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(hook_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(db.get_counter("IMPORT").unwrap(), 42);
    assert!(db.unregister_before_commit(hook_id));

    // Counters survive dump & load losslessly!
    let dump_file = tmp.path().join("counters_dump.json");
    elmdb::dump::dump(&db, &dump_file).unwrap();
    let loaded_dir = tmp.path().join("counters_loaded");
    elmdb::dump::load(&dump_file, &loaded_dir).unwrap();
    let loaded = Database::open(&loaded_dir, OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert_eq!(loaded.get_counter("DOC").unwrap(), 2);
    assert_eq!(loaded.get_counter("HOOK_SEQ").unwrap(), 1);
    assert_eq!(loaded.get_counter("IMPORT").unwrap(), 42);
    assert!(loaded.check(None).unwrap().is_clean());
    loaded.close().unwrap();
    db.close().unwrap();
}

#[test]
fn search_highlights_prefix_bm25f_unicode_lists_and_fusion() {
    let tmp = tempdir().unwrap();
    let db_dir = tmp.path().join("hl_db");
    let db =
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("text".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    fields.insert(
        "tags".into(),
        FieldDefinition { kind: FieldSpec::List { of: Box::new(FieldSpec::String) }, optional: true, nullable: false },
    );
    fields.insert("ts".into(), FieldDefinition { kind: FieldSpec::Integer, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert("fts".into(), IndexDefinition::Text { fields: vec![("text".into(), 3), ("tags".into(), 1)] });
    let mut types = BTreeMap::new();
    types.insert("msg".into(), TypeDefinition { fields, indexes, ..Default::default() });
    db.set_schema(&Schema { dollar_schema: None, types, relations: BTreeMap::new() }).unwrap();

    // Surrogate-pair emoji (2 UTF-16 code units each!) + BMP accent + list field
    let emoji_text = "Hi 👋 café authentication 🚀 tokenized!";
    db.execute_batch(&[
        WireOp::Create {
            type_name: "msg".into(),
            external_id: Some("m1".into()),
            fields: vec![
                ("text".into(), CanonicalValue::String(emoji_text.into())),
                (
                    "tags".into(),
                    CanonicalValue::Array(vec![
                        CanonicalValue::String("unrelated".into()),
                        CanonicalValue::String("auth-flow".into()),
                    ]),
                ),
                ("ts".into(), CanonicalValue::Int(1_700_000_000_000)),
            ],
        },
        WireOp::Create {
            type_name: "msg".into(),
            external_id: Some("m2".into()),
            fields: vec![
                ("text".into(), CanonicalValue::String("Authentication without the second word".into())),
                ("ts".into(), CanonicalValue::Int(1_700_000_001_000)),
            ],
        },
    ])
    .unwrap();

    // Prefix BM25F with require_all: true matches only m1 ("auth*" AND "tok*")!
    // Fused with RecencyDecay + lazy highlights + projected row in one snapshot!
    let q = QuerySpec {
        source: QuerySource::Type { type_name: "msg".into(), include_trashed: false },
        steps: vec![QueryStep::Score {
            spec: QueryScore::Fuse {
                inputs: vec![
                    (
                        QueryScore::Bm25f {
                            index: "fts".into(),
                            query: "auth tok".into(),
                            require_all: true,
                            prefix: true,
                            phrase: None,
                            top_k: Some(10),
                        },
                        2.0,
                    ),
                    (
                        QueryScore::RecencyDecay {
                            field: "ts".into(),
                            now_ms: 1_700_000_002_000,
                            half_life_ms: 10_000.0,
                        },
                        0.5,
                    ),
                ],
                method: "rrf".into(),
                rrf_k: Some(60.0),
            },
        }],
        terminal: Some(QueryTerminal::Hits { fields: Some(vec!["text".into(), "ts".into()]), highlights: true }),
        explain: false,
    };

    let ans = db.execute_query_spec(&q, ExecBudgets::default()).unwrap();
    let QueryAnswerBody::Hits { hits } = ans.body else {
        panic!("expected Hits");
    };
    let h1 = hits.iter().find(|h| h.id == "m1").expect("m1 in fused hits");
    let row = h1.row.as_ref().expect("projected row");
    assert_eq!(row.fields.get("text"), Some(&serde_json::json!(emoji_text)));
    assert_eq!(row.fields.get("ts"), Some(&serde_json::json!(1_700_000_000_000i64)));
    assert!(!row.fields.contains_key("tags"), "unprojected field must not be in Hit.row");

    let hl = h1.highlights.as_ref().expect("highlights map");
    let text_spans = hl.get("text").expect("text highlights");
    // Verify exact UTF-16 code-unit slicing matches "authentication" and "tokenized"!
    let utf16: Vec<u16> = emoji_text.encode_utf16().collect();
    let sliced: Vec<String> = text_spans
        .iter()
        .map(|&(el, s, e)| {
            assert_eq!(el, 0);
            String::from_utf16(&utf16[s..e]).unwrap()
        })
        .collect();
    assert_eq!(sliced, vec!["authentication", "tokenized"]);

    // List field elementIndex == 1 ("auth-flow" -> "auth")
    let tag_spans = hl.get("tags").expect("tags highlights");
    assert_eq!(tag_spans.len(), 1);
    assert_eq!(tag_spans[0].0, 1, "highlight must carry list elementIndex = 1");
    let tag1_u16: Vec<u16> = "auth-flow".encode_utf16().collect();
    assert_eq!(String::from_utf16(&tag1_u16[tag_spans[0].1..tag_spans[0].2]).unwrap(), "auth");

    // Prefix require_all: true WITHOUT fusion returns strictly m1 (excludes m2!)
    let q_strict = QuerySpec {
        source: QuerySource::Type { type_name: "msg".into(), include_trashed: false },
        steps: vec![QueryStep::Score {
            spec: QueryScore::Bm25f {
                index: "fts".into(),
                query: "auth tok".into(),
                require_all: true,
                prefix: true,
                phrase: None,
                top_k: Some(10),
            },
        }],
        terminal: Some(QueryTerminal::Hits { fields: None, highlights: false }),
        explain: false,
    };
    let QueryAnswerBody::Hits { hits: strict_hits } =
        db.execute_query_spec(&q_strict, ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Hits");
    };
    assert_eq!(strict_hits.len(), 1);
    assert_eq!(strict_hits[0].id, "m1");
    assert!(strict_hits[0].row.is_none());
    assert!(strict_hits[0].highlights.is_none());

    db.close().unwrap();
}

#[test]
fn review_regressions_atomic_batch_in_transact_lock_guards_noop_seq_cross_proc_and_code_phrase() {
    let tmp = tempdir().unwrap();
    let db_dir = tmp.path().join("rev_db");

    let mut fields = BTreeMap::new();
    fields.insert("code".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "uniq_code".into(),
        IndexDefinition::Value {
            fields: vec!["code".into()],
            unique: true,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    indexes.insert("fts".into(), IndexDefinition::Text { fields: vec![("body".into(), 1)] });
    let mut types = BTreeMap::new();
    types.insert("Ticket".into(), TypeDefinition { fields, indexes, ..Default::default() });
    let schema = Schema { dollar_schema: None, types, relations: BTreeMap::new() };

    let db =
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    db.set_schema(&schema).unwrap();

    // P1 #7: Empty no-op batch must NOT return a phantom incremented commit_seq!
    let seq_before = db.stats().unwrap().commit_seq;
    let noop_out = db.execute_batch(&[]).unwrap();
    assert_eq!(noop_out.commit_seq, seq_before, "empty batch must not return phantom commit_seq");

    db.execute_batch(&[WireOp::Create {
        type_name: "Ticket".into(),
        external_id: Some("t1".into()),
        fields: vec![
            ("code".into(), CanonicalValue::String("C-1".into())),
            ("body".into(), CanonicalValue::String("Fix THR-12 error immediately".into())),
        ],
    }])
    .unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Ticket".into(),
        external_id: Some("t2".into()),
        fields: vec![
            ("code".into(), CanonicalValue::String("C-2".into())),
            ("body".into(), CanonicalValue::String("Mentioned THR 12 error with space".into())),
        ],
    }])
    .unwrap();

    // P1 #5: Compound code phrase ["THR-12", "error"] matches "THR-12 error" (not "THR 12 error") and highlights it!
    let q_phrase = QuerySpec {
        source: QuerySource::Type { type_name: "Ticket".into(), include_trashed: false },
        steps: vec![QueryStep::Score {
            spec: QueryScore::Bm25f {
                index: "fts".into(),
                query: "THR-12 error".into(),
                require_all: true,
                prefix: false,
                phrase: Some(vec!["THR-12".into(), "error".into()]),
                top_k: Some(5),
            },
        }],
        terminal: Some(QueryTerminal::Hits { fields: Some(vec!["body".into()]), highlights: true }),
        explain: false,
    };
    let QueryAnswerBody::Hits { hits } = db.execute_query_spec(&q_phrase, ExecBudgets::default()).unwrap().body else {
        panic!("expected Hits");
    };
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "t1");
    let body_text = "Fix THR-12 error immediately";
    let body_hl = hits[0].highlights.as_ref().unwrap().get("body").unwrap();
    assert!(
        body_hl.iter().any(|&(el, s, e)| el == 0 && &body_text[s..e] == "THR-12 error"),
        "expected full compound code phrase highlight, got {body_hl:?}"
    );

    // P0 #1 + P0 #2: Failing UniqueViolation execute_batch caught inside transact_scoped must NOT corrupt
    // primary vs derived indexes, and forbidden lock-order methods return InvalidArgument cleanly!
    let dump_tmp = tmp.path().join("nope.json");
    db.transact_scoped(elmdb::TransactOptions::default(), || {
        // Forbidden methods inside transact must fail with InvalidArgument (zero deadlock / lock-order panic!)
        assert_eq!(db.sync().unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db.stats().unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db.check(None).unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db.index_status().unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(
            db.register_query_watch(&q_phrase, WatchPolicy::default(), 0).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(elmdb::dump::dump(&db, &dump_tmp).unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db.close().unwrap_err().code, ErrorCode::InvalidArgument);

        // Execute a batch whose 2nd op violates unique index `uniq_code` ("C-1") -> catches error cleanly!
        let err = db
            .execute_batch(&[
                WireOp::Create {
                    type_name: "Ticket".into(),
                    external_id: Some("t-partial".into()),
                    fields: vec![
                        ("code".into(), CanonicalValue::String("C-PARTIAL".into())),
                        ("body".into(), CanonicalValue::String("partial".into())),
                    ],
                },
                WireOp::Create {
                    type_name: "Ticket".into(),
                    external_id: Some("t-dup".into()),
                    fields: vec![
                        ("code".into(), CanonicalValue::String("C-1".into())),
                        ("body".into(), CanonicalValue::String("dup".into())),
                    ],
                },
            ])
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::UniqueViolation);
        assert!(db.get_row_resolved("t-partial")?.is_none(), "op[0] must be rolled back on UniqueViolation");
        assert!(db.get_row_resolved("t-dup")?.is_none());

        // Subsequent valid write in the same outer transaction commits cleanly!
        db.execute_batch(&[WireOp::Create {
            type_name: "Ticket".into(),
            external_id: Some("t-ok".into()),
            fields: vec![
                ("code".into(), CanonicalValue::String("C-OK".into())),
                ("body".into(), CanonicalValue::String("ok".into())),
            ],
        }])?;
        Ok(())
    })
    .unwrap();

    assert!(db.get_row_resolved("t-partial").unwrap().is_none());
    assert!(db.get_row_resolved("t-ok").unwrap().is_some());
    assert!(db.check(None).unwrap().is_clean(), "derived indexes must be 100% consistent after caught UniqueViolation");

    // v3/hardwood: A second in-process handle on the same directory shares the hardwood environment
    // and reads committed data, while reads through it inside an active `transact` on `db` are refused.
    let second_handle = Database::open(
        &db_dir,
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, read_only: true, ..Default::default() },
    )
    .expect("second in-process handle opens cleanly on hardwood");
    assert!(second_handle.get_row_resolved("t-ok").unwrap().is_some());
    db.transact_scoped(elmdb::TransactOptions::default(), || {
        let err = second_handle
            .get_row_resolved("t-ok")
            .expect_err("second-handle read inside active transact on same DB must fail closed");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        Ok(())
    })
    .unwrap();
    second_handle.close().unwrap();

    // P0-4 / P1 #10: Real child process adds a new index while THIS process holds `db` open,
    // and THIS already-open handle sees the new index and writes inside a nested savepoint cleanly!
    let mut schema2 = schema.clone();
    schema2.types.get_mut("Ticket").unwrap().indexes.insert(
        "by_body_val".into(),
        IndexDefinition::Value {
            fields: vec!["body".into()],
            unique: false,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_add_ticket_body_index_helper", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_E2E_DIR", &db_dir)
        .env("ELMDB_TEST_E2E_SCHEMA", serde_json::to_string(&schema2).unwrap())
        .status()
        .unwrap();
    assert!(status.success(), "child schema evolution failed: {status}");

    db.transact_scoped(elmdb::TransactOptions::default(), || {
        db.transact_scoped(elmdb::TransactOptions::default(), || {
            db.execute_batch(&[WireOp::Create {
                type_name: "Ticket".into(),
                external_id: Some("t-xproc".into()),
                fields: vec![
                    ("code".into(), CanonicalValue::String("C-XPROC".into())),
                    ("body".into(), CanonicalValue::String("cross process nested".into())),
                ],
            }])?;
            Ok(())
        })?;
        Ok(())
    })
    .unwrap();
    assert!(db.get_row_resolved("t-xproc").unwrap().is_some());
    assert!(db.check(None).unwrap().is_clean());

    db.close().unwrap();
}

#[test]
#[ignore = "child process helper invoked by review_regressions_atomic_batch_in_transact_lock_guards_noop_seq_cross_proc_and_code_phrase"]
fn child_add_ticket_body_index_helper() {
    let db_dir = std::path::PathBuf::from(std::env::var("ELMDB_TEST_E2E_DIR").expect("ELMDB_TEST_E2E_DIR"));
    let schema2: elmdb::protocol::Schema =
        serde_json::from_str(&std::env::var("ELMDB_TEST_E2E_SCHEMA").expect("ELMDB_TEST_E2E_SCHEMA")).unwrap();
    let db =
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    db.set_schema(&schema2).unwrap();
    db.close().unwrap();
}

#[test]
fn batch1_dump_load_refs_list_refs_archived_fields_timestamps_and_protocol_guards() {
    use elmdb::protocol::{
        FieldDefinition, FieldSpec, ProtocolOnDelete, QueryFilter, QuerySource, QuerySpec, QueryStep, QueryTerminal,
        RelationDefinition, RelationEndpoint, Schema, TypeDefinition, compiled_to_raw_schema, json_to_canonical,
    };

    let tmp = tempfile::tempdir().unwrap();
    let db_dir = tmp.path().join("src_db");
    let dump_path = tmp.path().join("full.dump.json");
    let loaded_dir = tmp.path().join("loaded_db");

    let mut schema = Schema::default();
    let mut project = TypeDefinition::default();
    project.fields.insert("name".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    schema.types.insert("Project".into(), project);

    let mut other = TypeDefinition::default();
    other.fields.insert("label".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    schema.types.insert("Other".into(), other);

    let mut task = TypeDefinition::default();
    task.fields.insert("title".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    task.fields.insert("legacy".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    task.fields.insert(
        "parent".into(),
        FieldDefinition {
            kind: FieldSpec::Ref { to: vec!["Project".into()], on_delete: ProtocolOnDelete::Restrict },
            optional: false,
            nullable: false,
        },
    );
    task.fields.insert(
        "optParent".into(),
        FieldDefinition {
            kind: FieldSpec::Ref { to: vec!["Project".into()], on_delete: ProtocolOnDelete::SetNull },
            optional: true,
            nullable: true,
        },
    );
    task.fields.insert(
        "danglingRef".into(),
        FieldDefinition {
            kind: FieldSpec::Ref { to: vec!["Project".into()], on_delete: ProtocolOnDelete::AllowDangling },
            optional: true,
            nullable: true,
        },
    );
    // Required List<Ref> field (P0-3)
    task.fields.insert(
        "deps".into(),
        FieldDefinition {
            kind: FieldSpec::List {
                of: Box::new(FieldSpec::Ref { to: vec!["Task".into()], on_delete: ProtocolOnDelete::Restrict }),
            },
            optional: false,
            nullable: false,
        },
    );
    schema.types.insert("Task".into(), task);
    schema.relations.insert(
        "REL_ACTIVE".into(),
        RelationDefinition {
            endpoints: vec![RelationEndpoint { source: "Task".into(), target: "Project".into() }],
            ..Default::default()
        },
    );
    schema.relations.insert(
        "REL_ARCHIVED".into(),
        RelationDefinition {
            endpoints: vec![RelationEndpoint { source: "Task".into(), target: "Project".into() }],
            ..Default::default()
        },
    );

    let db =
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    db.set_schema(&schema).unwrap();

    // Create entities including forward/cyclic required List<Ref>, Restrict/SetNull refs, and a DanglingRef
    // whose external ID "reused-id" is later reused by an entity of a DIFFERENT type (`Other`).
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Project".into(),
            external_id: Some("p-1".into()),
            fields: vec![("name".into(), CanonicalValue::String("Core".into()))],
        },
        WireOp::Create {
            type_name: "Project".into(),
            external_id: Some("reused-id".into()),
            fields: vec![("name".into(), CanonicalValue::String("Soon Deleted".into()))],
        },
        WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("t-1".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("First".into())),
                ("legacy".into(), CanonicalValue::String("old-val".into())),
                ("parent".into(), CanonicalValue::String("p-1".into())),
                ("optParent".into(), CanonicalValue::String("p-1".into())),
                ("danglingRef".into(), CanonicalValue::String("reused-id".into())),
                ("deps".into(), CanonicalValue::Array(vec![])),
            ],
        },
        WireOp::Create {
            type_name: "Task".into(),
            external_id: Some("t-2".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("Second".into())),
                ("legacy".into(), CanonicalValue::String("old-2".into())),
                ("parent".into(), CanonicalValue::String("p-1".into())),
                ("deps".into(), CanonicalValue::Array(vec![CanonicalValue::String("t-1".into())])),
            ],
        },
        // Cyclic required List<Ref>: t-1 -> [t-2], t-2 -> [t-1]
        WireOp::Patch {
            target: EntityTarget::ExternalId("t-1".into()),
            fields: vec![("deps".into(), CanonicalValue::Array(vec![CanonicalValue::String("t-2".into())]))],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("t-1".into()),
            rel_kind: "REL_ACTIVE".into(),
            target: EntityTarget::ExternalId("p-1".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();

    // Destroy Project "reused-id" (turning t-1.danglingRef into DanglingRef("reused-id")),
    // then create an Other entity with the exact same external ID "reused-id"!
    db.execute_batch(&[
        WireOp::Destroy { target: EntityTarget::ExternalId("reused-id".into()) },
        WireOp::Create {
            type_name: "Other".into(),
            external_id: Some("reused-id".into()),
            fields: vec![("label".into(), CanonicalValue::String("Different Type".into()))],
        },
    ])
    .unwrap();

    // Archive REQUIRED field `legacy` and relation `REL_ARCHIVED` (with ZERO archived types!),
    // then create `t-3` WITHOUT `legacy` to verify dump::load staging relaxes archived required fields!
    let mut evolved = schema.clone();
    evolved.types.get_mut("Task").unwrap().fields.remove("legacy");
    evolved.relations.remove("REL_ARCHIVED");
    db.set_schema(&evolved).unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Task".into(),
        external_id: Some("t-3".into()),
        fields: vec![
            ("title".into(), CanonicalValue::String("AfterArchive".into())),
            ("parent".into(), CanonicalValue::String("p-1".into())),
            ("deps".into(), CanonicalValue::Array(vec![])),
        ],
    }])
    .unwrap();

    // P1-5: `compiled_to_raw_schema` must omit archived fields & relations cleanly.
    let raw_roundtrip = compiled_to_raw_schema(&db.schema().unwrap());
    assert!(!raw_roundtrip.types["Task"].fields.contains_key("legacy"));
    assert!(!raw_roundtrip.relations.contains_key("REL_ARCHIVED"));

    let orig_t1 = db.get_row("t-1").unwrap().unwrap();
    let orig_edges = db.get_edges("t-1", Some("REL_ACTIVE"), elmdb::EdgeDir::Out).unwrap();
    assert_eq!(orig_edges.len(), 1);

    // Sleep slightly so any non-preserved timestamp during load would differ!
    std::thread::sleep(std::time::Duration::from_millis(15));

    elmdb::dump::dump(&db, &dump_path).unwrap();
    db.close().unwrap();

    elmdb::dump::load(&dump_path, &loaded_dir).unwrap();
    let loaded = Database::open(&loaded_dir, OpenOptions::default()).unwrap();

    // P0-2: Restrict & SetNull Ref fields MUST still be present with their exact values!
    let loaded_t1 = loaded.get_row("t-1").unwrap().unwrap();
    let loaded_t1_resolved = loaded.get_row_resolved("t-1").unwrap().unwrap();
    assert_eq!(loaded_t1_resolved.fields.get("parent"), Some(&serde_json::json!("p-1")));
    assert_eq!(loaded_t1_resolved.fields.get("optParent"), Some(&serde_json::json!("p-1")));
    assert_eq!(loaded_t1_resolved.fields.get("danglingRef"), Some(&serde_json::json!("reused-id")));
    assert_eq!(loaded_t1_resolved.fields.get("deps"), Some(&serde_json::json!(["t-2"])));
    // P2-5: Timestamps preserved losslessly across dump/load!
    assert_eq!(loaded_t1.created_at_ms, orig_t1.created_at_ms);
    assert_eq!(loaded_t1.updated_at_ms, orig_t1.updated_at_ms);
    assert_eq!(loaded_t1.trashed_at_ms, orig_t1.trashed_at_ms);
    let loaded_edges = loaded.get_edges("t-1", Some("REL_ACTIVE"), elmdb::EdgeDir::Out).unwrap();
    assert_eq!(loaded_edges.len(), 1);
    assert_eq!(loaded_edges[0].created_at_ms, orig_edges[0].created_at_ms);

    // P0-2: Restrict enforcement still active after load!
    let restrict_err =
        loaded.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("p-1".into()) }]).unwrap_err();
    assert_eq!(restrict_err.code, ErrorCode::Referenced);

    // P0-3: Archived field & relation stay archived (not active!) in loaded schema!
    let loaded_schema = elmdb::protocol::compiled_to_protocol_schema(&loaded.schema().unwrap(), false);
    assert!(!loaded_schema.types["Task"].fields.contains_key("legacy"));
    assert!(!loaded_schema.relations.contains_key("REL_ARCHIVED"));

    // P1-5: Archiving `Other` still allows querying `Other` via QuerySource::Type AND QuerySource::Types + filter!
    let mut no_other = evolved.clone();
    no_other.types.remove("Other");
    loaded.set_schema(&no_other).unwrap();
    let ans = loaded
        .execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Other".into(), include_trashed: false },
                steps: vec![],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            elmdb::ExecBudgets::default(),
        )
        .unwrap();
    match ans.body {
        elmdb::protocol::QueryAnswerBody::Ids { ids } => assert_eq!(ids, vec!["reused-id".to_owned()]),
        other => panic!("expected Ids, got {other:?}"),
    }
    let ans_multi = loaded
        .execute_query_spec(
            &QuerySpec {
                source: QuerySource::Types { type_names: vec!["Task".into(), "Other".into()], include_trashed: false },
                steps: vec![QueryStep::Filter {
                    expr: QueryFilter::Eq { field: "label".into(), value: serde_json::json!("Different Type") },
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            elmdb::ExecBudgets::default(),
        )
        .unwrap();
    match ans_multi.body {
        elmdb::protocol::QueryAnswerBody::Ids { ids } => assert_eq!(ids, vec!["reused-id".to_owned()]),
        other => panic!("expected Ids, got {other:?}"),
    }

    // P2-2: Deeply nested JSON (> MAX_VALUE_DEPTH) fails with ValidationFailed without stack overflow.
    let mut deep = serde_json::json!(1);
    for _ in 0..80 {
        deep = serde_json::json!([deep]);
    }
    let depth_err = json_to_canonical(&deep).unwrap_err();
    assert_eq!(depth_err.code, ErrorCode::ValidationFailed);
    let filter_err = loaded
        .execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Task".into(), include_trashed: false },
                steps: vec![QueryStep::Filter { expr: QueryFilter::Eq { field: "title".into(), value: deep } }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            elmdb::ExecBudgets::default(),
        )
        .unwrap_err();
    assert_eq!(filter_err.code, ErrorCode::ValidationFailed);

    assert!(loaded.check(None).unwrap().is_clean());
    loaded.close().unwrap();
}

#[test]
#[ignore = "child process helper invoked by batch2_map_growth_cross_proc_resize_sidecar_race_opguard_hooks_and_index_disambiguation"]
fn child_batch2_worker() {
    use elmdb::protocol::{FieldDefinition, FieldSpec, IndexDefinition, TypeDefinition, compiled_to_raw_schema};

    let db_dir = std::path::PathBuf::from(std::env::var("ELMDB_TEST_B2_DIR").expect("ELMDB_TEST_B2_DIR"));
    let action = std::env::var("ELMDB_TEST_B2_ACTION").expect("ELMDB_TEST_B2_ACTION");
    match action.as_str() {
        "grow_map" => {
            let db = Database::open(
                &db_dir,
                OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
            )
            .unwrap();
            // Deterministic incompressible LCG hex payload so zstd cannot shrink it below 256 KiB on 4 KiB Windows pages.
            let ops: Vec<WireOp> = (0..40u64)
                .map(|i| {
                    let mut state = 0xD1B5_4A32_D192_ED03u64.wrapping_mul(i + 1);
                    let mut body = String::with_capacity(16 * 1024);
                    for _ in 0..(16 * 1024 / 16) {
                        state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                        use std::fmt::Write;
                        let _ = write!(&mut body, "{state:016x}");
                    }
                    WireOp::Create {
                        type_name: "Doc".into(),
                        external_id: Some(format!("child-big-{i}")),
                        fields: vec![
                            ("tag".into(), CanonicalValue::String(format!("t-{i}"))),
                            ("body".into(), CanonicalValue::String(body)),
                        ],
                    }
                })
                .collect();
            db.execute_batch(&ops).unwrap();
            db.close().unwrap();
        }
        "strict_race" => {
            let worker_id = std::env::var("ELMDB_TEST_B2_WORKER").expect("ELMDB_TEST_B2_WORKER");
            let db = Database::open(
                &db_dir,
                OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
            )
            .unwrap();
            for i in 0..15 {
                db.execute_batch(&[WireOp::Create {
                    type_name: "Doc".into(),
                    external_id: Some(format!("race-{worker_id}-{i}")),
                    fields: vec![
                        ("tag".into(), CanonicalValue::String(format!("w{worker_id}"))),
                        ("body".into(), CanonicalValue::String(format!("payload-{i}"))),
                    ],
                }])
                .unwrap();
            }
            db.close().unwrap();
        }
        "schema_bump" => {
            let db = Database::open(
                &db_dir,
                OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
            )
            .unwrap();
            let raw = compiled_to_raw_schema(&db.schema().unwrap());
            let mut schema = elmdb::protocol::Schema::default();
            for (tname, tdef) in raw.types {
                let mut td = TypeDefinition::default();
                for (fname, fdef) in tdef.fields {
                    let kind = match fdef.kind {
                        elmdb_engine::RawFieldKind::String => FieldSpec::String,
                        _ => continue,
                    };
                    td.fields.insert(fname, FieldDefinition { kind, optional: fdef.optional, nullable: fdef.nullable });
                }
                for (iname, idef) in tdef.indexes {
                    let def = match idef.kind {
                        elmdb_engine::RawIndexKind::Value { fields, unique, store_ext_id, include, preview_field } => {
                            IndexDefinition::Value { fields, unique, store_ext_id, include, preview_field }
                        }
                        elmdb_engine::RawIndexKind::Vector { dims, quantization, fields } => {
                            IndexDefinition::Vector { dims, quantization, fields }
                        }
                        _ => continue,
                    };
                    td.indexes.insert(iname, def);
                }
                schema.types.insert(tname, td);
            }
            let mut extra = TypeDefinition::default();
            extra
                .fields
                .insert("label".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
            extra.indexes.insert(
                "by_label".into(),
                IndexDefinition::Value {
                    fields: vec!["label".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            );
            schema.types.insert("Extra".into(), extra);
            db.set_schema(&schema).unwrap();
            db.close().unwrap();
        }
        other => panic!("unknown child_batch2_worker action: {other}"),
    }
}

#[test]
fn batch2_map_growth_cross_proc_resize_sidecar_race_opguard_hooks_and_index_disambiguation() {
    use elmdb::protocol::{FieldDefinition, FieldSpec, IndexDefinition, Schema, TypeDefinition};
    use elmdb_engine::{BeforeCommitHook, TypeMask};
    use std::sync::{Arc, Barrier};

    let tmp = tempfile::tempdir().unwrap();

    // Build schema with two types (`Doc` and `Note`) sharing identical index names (`emb` and `by_tag`)
    // to exercise P1-3 cross-type disambiguation and TOCTOU-free `set_embeddings`.
    let mut schema = Schema::default();
    for tname in ["Doc", "Note"] {
        let mut td = TypeDefinition::default();
        td.fields.insert("tag".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        td.fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: false });
        td.indexes.insert(
            "by_tag".into(),
            IndexDefinition::Value {
                fields: vec!["tag".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        );
        td.indexes.insert(
            "emb".into(),
            IndexDefinition::Vector { dims: 4, quantization: "f32".into(), fields: vec!["body".into()] },
        );
        schema.types.insert(tname.into(), td);
    }

    // -------------------------------------------------------------------------
    // 1. P0-8: Tiny 256 KiB map auto-grows cleanly on single huge batch AND
    //    parent adopts cross-process `MDB_MAP_RESIZED` on both reads & writes!
    // -------------------------------------------------------------------------
    let growth_dir = tmp.path().join("growth_db");
    let db = Database::open(
        &growth_dir,
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_schema(&schema).unwrap();

    // Spawn real child process that writes a large incompressible batch while parent stays open!
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_batch2_worker", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_B2_DIR", &growth_dir)
        .env("ELMDB_TEST_B2_ACTION", "grow_map")
        .status()
        .unwrap();
    assert!(status.success(), "child_batch2_worker grow_map failed: {status}");

    // Parent immediately runs `backup_into` BEFORE any other read!
    let resized_backup = tmp.path().join("resized_backup");
    db.backup_into(&resized_backup, BackupInto::New).unwrap();
    // Parent also reads AND writes seamlessly!
    assert!(db.get_row_resolved("child-big-39").unwrap().is_some(), "parent read must see child large batch");

    let parent_big_ops: Vec<WireOp> = (0..64u64)
        .map(|i| {
            // Deterministic LCG hex payload so zstd cannot compress it down to a few bytes.
            let mut state = 0x9E37_79B9_7F4A_7C15u64.wrapping_mul(i + 1);
            let mut body = String::with_capacity(32 * 1024);
            for _ in 0..(32 * 1024 / 16) {
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                use std::fmt::Write;
                let _ = write!(&mut body, "{state:016x}");
            }
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("parent-big-{i}")),
                fields: vec![
                    ("tag".into(), CanonicalValue::String("parent".into())),
                    ("body".into(), CanonicalValue::String(body)),
                ],
            }
        })
        .collect();
    db.execute_batch(&parent_big_ops).unwrap();
    assert!(db.get_row_resolved("parent-big-63").unwrap().is_some());

    // -------------------------------------------------------------------------
    // 2. P1-3: Cross-type `set_embeddings` disambiguation, `check`/`rebuild`
    //    ambiguity rejection, and cross-process `schema()` / `index_status()` refresh!
    // -------------------------------------------------------------------------
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("doc-1".into()),
            fields: vec![("tag".into(), CanonicalValue::String("alpha".into()))],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("note-1".into()),
            fields: vec![("tag".into(), CanonicalValue::String("beta".into()))],
        },
    ])
    .unwrap();
    // Unqualified `emb` resolves against each entity's own type atomically inside the write txn!
    db.set_embeddings("emb", "doc-1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    db.set_embeddings("emb", "note-1", &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
    // Type-qualified wrong type fails cleanly instead of corrupting the wrong index!
    let mismatch = db.set_embeddings("Doc.emb", "note-1", &[vec![0.0, 0.0, 1.0, 0.0]]).unwrap_err();
    assert_eq!(mismatch.code, ErrorCode::EndpointMismatch);
    // Ambiguous unqualified `check`/`rebuild` is rejected; type-qualified succeeds!
    assert_eq!(db.check(Some("by_tag")).unwrap_err().code, ErrorCode::InvalidArgument);
    assert_eq!(db.rebuild(Some("by_tag")).unwrap_err().code, ErrorCode::InvalidArgument);
    assert!(db.check(Some("Doc.by_tag")).unwrap().is_clean());
    db.rebuild(Some("Note.by_tag")).unwrap();

    // Child bumps schema to add `Extra` type + `by_label` index; parent immediately sees it via `schema()` & `index_status()`!
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_batch2_worker", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_B2_DIR", &growth_dir)
        .env("ELMDB_TEST_B2_ACTION", "schema_bump")
        .status()
        .unwrap();
    assert!(status.success(), "child_batch2_worker schema_bump failed: {status}");
    assert!(db.schema().unwrap().type_by_name("Extra").is_some(), "db.schema() must refresh cross-process epoch");
    assert!(
        db.index_status().unwrap().iter().any(|s| s.name == "by_label"),
        "db.index_status() must refresh cross-process epoch"
    );

    // -------------------------------------------------------------------------
    // 3. P1-2: Rust `beforeCommit` hook touching `&Database` returns clean
    //    `InvalidArgument` (zero BorrowMutError panic, zero WriterLock deadlock)!
    // -------------------------------------------------------------------------
    let db = Arc::new(db);
    let db_hook = Arc::clone(&db);
    let hook_checked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_checked_cl = Arc::clone(&hook_checked);
    let mut wants = TypeMask::empty();
    wants.insert(db.schema().unwrap().type_by_name("Doc").unwrap().id);
    let hook_id = db
        .register_before_commit(BeforeCommitHook {
            wants,
            callback: Arc::new(move |ctx| {
                // Re-entering `&Database` must return InvalidArgument, never panic or deadlock!
                assert_eq!(db_hook.get_row("doc-1").unwrap_err().code, ErrorCode::InvalidArgument);
                assert_eq!(
                    db_hook
                        .execute_batch(&[WireOp::Create {
                            type_name: "Doc".into(),
                            external_id: Some("reenter-fail".into()),
                            fields: vec![("tag".into(), CanonicalValue::String("x".into()))],
                        }])
                        .unwrap_err()
                        .code,
                    ErrorCode::InvalidArgument
                );
                assert_eq!(
                    db_hook.transact_scoped(elmdb::TransactOptions::default(), || Ok(())).unwrap_err().code,
                    ErrorCode::InvalidArgument
                );
                assert_eq!(db_hook.close().unwrap_err().code, ErrorCode::InvalidArgument);
                // `pending_commit_seq()` remains safely readable and matches `ctx.commit_seq()`!
                assert_eq!(db_hook.pending_commit_seq(), Some(ctx.commit_seq()));
                hook_checked_cl.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }),
        })
        .unwrap();
    db.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("hook-trigger".into()),
        fields: vec![("tag".into(), CanonicalValue::String("hooked".into()))],
    }])
    .unwrap();
    assert!(hook_checked.load(std::sync::atomic::Ordering::SeqCst));
    assert!(db.unregister_before_commit(hook_id));

    // P1-7: Re-entering `&Database` inside `Database::transact(|tx| ...)` returns InvalidArgument (zero deadlock/panic).
    let db_reenter = Arc::clone(&db);
    db.transact(|tx| {
        assert_eq!(db_reenter.get_row("doc-1").unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db_reenter.close().unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db_reenter.pending_commit_seq(), tx.pending_commit_seq());
        Ok(())
    })
    .unwrap();

    // P2-4: Backup writes & fsyncs `.elmdb-backup` marker and allows BackupInto::Backups overwrite.
    let backup_dir = tmp.path().join("b2_backup");
    db.backup_into(&backup_dir, BackupInto::New).unwrap();
    assert_eq!(std::fs::read_to_string(backup_dir.join(".elmdb-backup")).unwrap(), "elmdb-v2-backup\n");
    db.backup_into(&backup_dir, BackupInto::Backups).unwrap();

    db.close().unwrap();

    // -------------------------------------------------------------------------
    // 4. P0-6: Concurrent multi-process Strict writers racing on `synced.v2`
    //    sidecar never corrupt slots or regress `txnid`!
    // -------------------------------------------------------------------------
    let race_dir = tmp.path().join("sidecar_race_db");
    let race_db =
        Database::open(&race_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    race_db.set_schema(&schema).unwrap();

    let mut child1 = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_batch2_worker", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_B2_DIR", &race_dir)
        .env("ELMDB_TEST_B2_ACTION", "strict_race")
        .env("ELMDB_TEST_B2_WORKER", "1")
        .spawn()
        .unwrap();
    let mut child2 = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_batch2_worker", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_B2_DIR", &race_dir)
        .env("ELMDB_TEST_B2_ACTION", "strict_race")
        .env("ELMDB_TEST_B2_WORKER", "2")
        .spawn()
        .unwrap();
    for i in 0..15 {
        race_db
            .execute_batch(&[WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("race-parent-{i}")),
                fields: vec![("tag".into(), CanonicalValue::String("parent".into()))],
            }])
            .unwrap();
    }
    assert!(child1.wait().unwrap().success());
    assert!(child2.wait().unwrap().success());
    race_db.close().unwrap();

    // Reopen MUST recover `Clean` with all 45 entities intact!
    let verified = Database::open(&race_dir, OpenOptions::default()).unwrap();
    assert!(verified.open_report().restored.is_none());
    for prefix in ["race-parent", "race-1", "race-2"] {
        for i in 0..15 {
            assert!(verified.get_row_resolved(&format!("{prefix}-{i}")).unwrap().is_some());
        }
    }
    verified.close().unwrap();

    // -------------------------------------------------------------------------
    // 5. P0-7: `OpGuard::drop` drops `Arc<EngineHandle>` BEFORE `active_ops -= 1`,
    //    so immediate reopen after `close()` NEVER races with `DatabaseLocked`!
    // -------------------------------------------------------------------------
    let close_dir = tmp.path().join("opguard_close_db");
    for iter in 0..20 {
        let handle = Arc::new(
            Database::open(&close_dir, OpenOptions::default())
                .unwrap_or_else(|e| panic!("reopen failed on iter {iter}: {e:?}")),
        );
        if iter == 0 {
            handle.set_schema(&schema).unwrap();
        }
        let barrier = Arc::new(Barrier::new(2));
        let h_read = Arc::clone(&handle);
        let b_read = Arc::clone(&barrier);
        let reader = std::thread::spawn(move || {
            b_read.wait();
            for _ in 0..5 {
                let _ = h_read.stats();
            }
        });
        barrier.wait();
        handle.close().unwrap();
        // Immediately reopen on the VERY NEXT LINE — `mdb_env_close()` MUST already have finished!
        let reopened = Database::open(&close_dir, OpenOptions::default())
            .unwrap_or_else(|e| panic!("immediate post-close reopen raced on iter {iter}: {e:?}"));
        reader.join().unwrap();
        reopened.close().unwrap();
    }
}

#[test]
#[ignore = "child process helper invoked by batch3_watch_settlement_xproc_maint_future_ids_trashed_graph_trigram_phrase_and_order_schema"]
fn child_batch3_worker() {
    let dir = std::path::PathBuf::from(std::env::var("ELMDB_TEST_B3_DIR").expect("ELMDB_TEST_B3_DIR"));
    let mode = std::env::var("ELMDB_TEST_B3_MODE").unwrap_or_else(|_| "combined".into());
    let db = Database::open(&dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
        .unwrap();
    if mode == "maint_only" {
        // P0-1 review regression: maintenance-only write in child, followed by unrelated local commit in parent!
        db.set_embeddings("emb", "n2", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    } else {
        // P0-11: Combine a normal data commit (bumps commit_seq += 1) AND a maintenance
        // write (`set_embeddings`, bumps maint_seq += 1 without bumping commit_seq) in one polling window!
        db.execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("a1".into()),
            fields: vec![("name".into(), CanonicalValue::String("Updated By Child".into()))],
        }])
        .unwrap();
        db.set_embeddings("emb", "n1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    }
    db.close().unwrap();
}

#[test]
fn batch3_watch_settlement_xproc_maint_future_ids_trashed_graph_trigram_phrase_and_order_schema() {
    let tmp = tempdir().unwrap();
    let db_dir = tmp.path().join("batch3_db");
    let db =
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();

    // P2-7: Order index on non-String field (Any / Integer) MUST be rejected with InvalidSchema!
    let mut bad_any_types = BTreeMap::new();
    let mut bad_any_fields = BTreeMap::new();
    bad_any_fields.insert("payload".into(), FieldDefinition { kind: FieldSpec::Any, optional: true, nullable: true });
    let mut bad_any_indexes = BTreeMap::new();
    bad_any_indexes.insert(
        "ord_payload".into(),
        IndexDefinition::Order { field: "payload".into(), locale: "en-US".into(), store_ext_id: true },
    );
    bad_any_types.insert(
        "Bad".into(),
        TypeDefinition { fields: bad_any_fields, indexes: bad_any_indexes, ..Default::default() },
    );
    let bad_order_any = Schema { dollar_schema: None, types: bad_any_types, relations: BTreeMap::new() };
    assert_eq!(db.set_schema(&bad_order_any).unwrap_err().code, ErrorCode::InvalidSchema);

    let mut bad_int_types = BTreeMap::new();
    let mut bad_int_fields = BTreeMap::new();
    bad_int_fields.insert("score".into(), FieldDefinition { kind: FieldSpec::Integer, optional: true, nullable: true });
    let mut bad_int_indexes = BTreeMap::new();
    bad_int_indexes.insert(
        "ord_score".into(),
        IndexDefinition::Order { field: "score".into(), locale: "en-US".into(), store_ext_id: true },
    );
    bad_int_types.insert(
        "Bad".into(),
        TypeDefinition { fields: bad_int_fields, indexes: bad_int_indexes, ..Default::default() },
    );
    let bad_order_int = Schema { dollar_schema: None, types: bad_int_types, relations: BTreeMap::new() };
    assert_eq!(db.set_schema(&bad_order_int).unwrap_err().code, ErrorCode::InvalidSchema);

    // Build rich schema covering Author, Note (Text + Trigram + Vector + Ref), and Node (graph links).
    let mut types = BTreeMap::new();
    let mut author_fields = BTreeMap::new();
    author_fields.insert("name".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    types.insert("Author".into(), TypeDefinition { fields: author_fields, ..Default::default() });

    let mut note_fields = BTreeMap::new();
    note_fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    note_fields.insert(
        "author".into(),
        FieldDefinition {
            kind: FieldSpec::Ref { to: vec!["Author".into()], on_delete: elmdb::protocol::ProtocolOnDelete::SetNull },
            optional: true,
            nullable: true,
        },
    );
    let mut note_indexes = BTreeMap::new();
    note_indexes.insert("txt".into(), IndexDefinition::Text { fields: vec![("body".into(), 1)] });
    note_indexes.insert("tri".into(), IndexDefinition::Trigram { fields: vec!["body".into()] });
    note_indexes.insert(
        "emb".into(),
        IndexDefinition::Vector { fields: vec!["body".into()], dims: 4, quantization: "sq8".into() },
    );
    types.insert("Note".into(), TypeDefinition { fields: note_fields, indexes: note_indexes, ..Default::default() });

    let mut node_fields = BTreeMap::new();
    node_fields.insert("label".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    types.insert("Node".into(), TypeDefinition { fields: node_fields, ..Default::default() });

    let mut relations = BTreeMap::new();
    relations.insert(
        "link".into(),
        RelationDefinition {
            endpoints: vec![RelationEndpoint { source: "Node".into(), target: "Node".into() }],
            ..Default::default()
        },
    );
    let schema = Schema { dollar_schema: None, types, relations };
    db.set_schema(&schema).unwrap();

    db.execute_batch(&[
        WireOp::Create {
            type_name: "Author".into(),
            external_id: Some("a1".into()),
            fields: vec![("name".into(), CanonicalValue::String("Alice".into()))],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n1".into()),
            fields: vec![("body".into(), CanonicalValue::String("the quick brown fox jumps".into()))],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n2".into()),
            fields: vec![("body".into(), CanonicalValue::String("quick unrelated brown ... fox".into()))],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n_greek_mid".into()),
            fields: vec![("body".into(), CanonicalValue::String("ΑΟΣΑ".into()))],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n_greek_end".into()),
            fields: vec![("body".into(), CanonicalValue::String("ΑΟΣ".into()))],
        },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("A".into()),
            fields: vec![("label".into(), CanonicalValue::String("A".into()))],
        },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("B".into()),
            fields: vec![("label".into(), CanonicalValue::String("B".into()))],
        },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("C".into()),
            fields: vec![("label".into(), CanonicalValue::String("C".into()))],
        },
        WireOp::Link {
            rel_kind: "link".into(),
            source: EntityTarget::ExternalId("A".into()),
            target: EntityTarget::ExternalId("B".into()),
            weight: None,
            info: None,
        },
        WireOp::Link {
            rel_kind: "link".into(),
            source: EntityTarget::ExternalId("B".into()),
            target: EntityTarget::ExternalId("C".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();

    // -------------------------------------------------------------------------
    // 1. P1-8: Trigram Regex + Contains on Greek contextual final sigma (`ΑΟΣ` vs `ΑΟΣΑ`)
    // -------------------------------------------------------------------------
    for expr in [
        QueryFilter::Regex { field: "body".into(), pattern: "ΑΟΣ".into() },
        QueryFilter::Regex { field: "body".into(), pattern: "(?i)ΑΟΣ".into() },
        QueryFilter::Contains { field: "body".into(), needle: "ΑΟΣ".into() },
    ] {
        let q = QuerySpec {
            source: QuerySource::Type { type_name: "Note".into(), include_trashed: false },
            steps: vec![QueryStep::Filter { expr }],
            terminal: Some(QueryTerminal::Ids),
            explain: true,
        };
        let ans = db.execute_query_spec(&q, ExecBudgets::default()).unwrap();
        let QueryAnswerBody::Ids { mut ids } = ans.body else { panic!("expected Ids") };
        ids.sort();
        assert_eq!(ids, vec!["n_greek_end", "n_greek_mid"], "Greek trigram query must match both ΑΟΣ and ΑΟΣΑ");
    }

    // -------------------------------------------------------------------------
    // 2. P1-9: Phrase-only BM25F search (`query: ""` + `phrase: [...]`) returns matching docs
    // -------------------------------------------------------------------------
    for empty_q in ["", "   "] {
        let q = QuerySpec {
            source: QuerySource::Type { type_name: "Note".into(), include_trashed: false },
            steps: vec![QueryStep::Score {
                spec: QueryScore::Bm25f {
                    index: "txt".into(),
                    query: empty_q.into(),
                    require_all: false,
                    prefix: false,
                    phrase: Some(vec!["quick".into(), "brown".into()]),
                    top_k: Some(10),
                },
            }],
            terminal: Some(QueryTerminal::Ids),
            explain: false,
        };
        let QueryAnswerBody::Ids { ids } = db.execute_query_spec(&q, ExecBudgets::default()).unwrap().body else {
            panic!("expected Ids");
        };
        assert_eq!(ids, vec!["n1"], "phrase-only BM25F search must return exact phrase match");
    }

    // -------------------------------------------------------------------------
    // 3. P0-10: Maintenance writes (`setEmbeddings`, `driveBackgroundWork`, `flush`, `rebuild`)
    //    invalidate affected watches ONCE and settle cleanly (`watches_settled() == true`)!
    // -------------------------------------------------------------------------
    let vec_spec = QuerySpec {
        source: QuerySource::Type { type_name: "Note".into(), include_trashed: false },
        steps: vec![QueryStep::Score {
            spec: QueryScore::VectorNear { index: "emb".into(), vector: vec![1.0, 0.0, 0.0, 0.0], top_k: 5 },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let fast_policy = WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..Default::default() };
    let (w_vec, init_vec) = db.register_query_watch(&vec_spec, fast_policy, 1000).unwrap();
    let QueryAnswerBody::Ids { ids } = init_vec.body else { panic!("expected Ids") };
    assert!(ids.is_empty());
    assert!(db.watches_settled());

    let mut now = 2000u64;
    // (a) set_embeddings
    db.set_embeddings("emb", "n2", &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
    assert!(!db.watches_settled());
    assert!(db.begin_watch_run(w_vec));
    let _ = db.rerun_query_watch(w_vec, &vec_spec, now, 1).unwrap();
    assert!(db.watches_settled(), "watch MUST settle after single rerun following setEmbeddings (no livelock!)");
    assert!(db.tick_watches(now + 100).due_ids.is_empty());

    // (b) drive_background_work
    now += 1000;
    let _ = db.drive_background_work(64).unwrap();
    if !db.watches_settled() {
        assert!(db.begin_watch_run(w_vec));
        let _ = db.rerun_query_watch(w_vec, &vec_spec, now, 1).unwrap();
    }
    assert!(db.watches_settled(), "watch MUST settle after driveBackgroundWork");

    // (c) flush
    now += 1000;
    db.flush().unwrap();
    if !db.watches_settled() {
        assert!(db.begin_watch_run(w_vec));
        let _ = db.rerun_query_watch(w_vec, &vec_spec, now, 1).unwrap();
    }
    assert!(db.watches_settled(), "watch MUST settle after flush");

    // (d) rebuild
    now += 1000;
    db.rebuild(None).unwrap();
    assert!(!db.watches_settled());
    assert!(db.begin_watch_run(w_vec));
    let _ = db.rerun_query_watch(w_vec, &vec_spec, now, 1).unwrap();
    assert!(db.watches_settled(), "watch MUST settle after single rerun following rebuild (no livelock!)");

    // -------------------------------------------------------------------------
    // 4. P0-11: Cross-process normal commit + maintenance write in same poll window!
    // -------------------------------------------------------------------------
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_batch3_worker", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_B3_DIR", &db_dir)
        .status()
        .unwrap();
    assert!(status.success(), "child_batch3_worker failed: {status}");

    now += 1000;
    let dirtied = db.catch_up_cross_process(now).unwrap();
    assert!(dirtied.contains(&w_vec), "cross-process normal commit + setEmbeddings MUST dirty Note vector watch!");
    assert!(db.begin_watch_run(w_vec));
    let (ans_after_child, delivered) = db.rerun_query_watch(w_vec, &vec_spec, now + 10, 1).unwrap();
    assert!(delivered);
    let QueryAnswerBody::Ids { ids } = ans_after_child.body else { panic!("expected Ids") };
    assert!(ids.contains(&"n1".to_string()), "reran vector watch must see child's embedding for n1");
    assert!(db.watches_settled(), "watch MUST settle cleanly after cross-process maintenance rerun");

    // Review P0-1 regression: child performs maintenance-only `set_embeddings("emb", "n2", [1,0,0,0])`,
    // then parent performs an UNRELATED local write (`Patch Author("a1")`) BEFORE `catch_up_cross_process()`.
    // `notify_commit` MUST detect the maint_seq gap and dirty `w_vec` instead of swallowing it!
    let status2 = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_batch3_worker", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_B3_DIR", &db_dir)
        .env("ELMDB_TEST_B3_MODE", "maint_only")
        .status()
        .unwrap();
    assert!(status2.success(), "child_batch3_worker(maint_only) failed: {status2}");

    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("a1".into()),
        fields: vec![("name".into(), CanonicalValue::String("Local Unrelated After Child Maint".into()))],
    }])
    .unwrap();
    now += 1000;
    let due_after_local = db.tick_watches(now).due_ids;
    assert!(
        due_after_local.contains(&w_vec),
        "unrelated local commit after cross-process maintenance write MUST detect maint_seq gap and dirty Note vector watch!"
    );
    assert!(db.begin_watch_run(w_vec));
    let _ = db.rerun_query_watch(w_vec, &vec_spec, now + 10, 1).unwrap();
    assert!(db.watches_settled(), "watch MUST settle cleanly after maint_seq-gap rerun");
    db.unregister_watch(w_vec);

    // -------------------------------------------------------------------------
    // 5. P0-12: Watches referencing not-yet-created external IDs (`ids`, `where(ref)`, `hasLink(target)`)
    // -------------------------------------------------------------------------
    let spec_future_ids = QuerySpec {
        source: QuerySource::Ids { ids: vec!["future_author".into()] },
        steps: vec![],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let spec_future_ref = QuerySpec {
        source: QuerySource::Type { type_name: "Note".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::Eq { field: "author".into(), value: serde_json::json!("future_author") },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let spec_future_link = QuerySpec {
        source: QuerySource::Type { type_name: "Node".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::HasLink {
                rel_kinds: vec!["link".into()],
                dir: "out".into(),
                target_id: Some("future_node".into()),
            },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };

    now += 1000;
    let (w_f_ids, _) = db.register_query_watch(&spec_future_ids, fast_policy, now).unwrap();
    let (w_f_ref, _) = db.register_query_watch(&spec_future_ref, fast_policy, now).unwrap();
    let (w_f_link, _) = db.register_query_watch(&spec_future_link, fast_policy, now).unwrap();
    assert!(db.watches_settled());

    db.execute_batch(&[
        WireOp::Create {
            type_name: "Author".into(),
            external_id: Some("future_author".into()),
            fields: vec![("name".into(), CanonicalValue::String("Future".into()))],
        },
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n_future_ref".into()),
            fields: vec![
                ("body".into(), CanonicalValue::String("note for future author".into())),
                ("author".into(), CanonicalValue::String("future_author".into())),
            ],
        },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("future_node".into()),
            fields: vec![("label".into(), CanonicalValue::String("FutureNode".into()))],
        },
        WireOp::Link {
            rel_kind: "link".into(),
            source: EntityTarget::ExternalId("C".into()),
            target: EntityTarget::ExternalId("future_node".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();

    now += 1000;
    let due = db.tick_watches(now).due_ids;
    assert!(due.contains(&w_f_ids), "ids(['future_author']) watch must fire on creation");
    assert!(due.contains(&w_f_ref), "where(author == 'future_author') watch must fire on creation");
    assert!(due.contains(&w_f_link), "hasLink(target: 'future_node') watch must fire on creation");

    assert!(db.begin_watch_run(w_f_ids));
    let (ans_f_ids, _) = db.rerun_query_watch(w_f_ids, &spec_future_ids, now, 1).unwrap();
    let QueryAnswerBody::Ids { ids: got_ids } = ans_f_ids.body else { panic!("expected Ids") };
    assert_eq!(got_ids, vec!["future_author"]);

    assert!(db.begin_watch_run(w_f_ref));
    let (ans_f_ref, _) = db.rerun_query_watch(w_f_ref, &spec_future_ref, now, 1).unwrap();
    let QueryAnswerBody::Ids { ids: got_ref } = ans_f_ref.body else { panic!("expected Ids") };
    assert_eq!(got_ref, vec!["n_future_ref"]);

    assert!(db.begin_watch_run(w_f_link));
    let (ans_f_link, _) = db.rerun_query_watch(w_f_link, &spec_future_link, now, 1).unwrap();
    let QueryAnswerBody::Ids { ids: got_link } = ans_f_link.body else { panic!("expected Ids") };
    assert_eq!(got_link, vec!["C"]);

    db.unregister_watch(w_f_ids);
    db.unregister_watch(w_f_ref);
    db.unregister_watch(w_f_link);

    // -------------------------------------------------------------------------
    // 6. P0-14: Soft-trashed entities excluded from `hops`, `shortestPath`, `hasLink`, `degrees`
    //    when `includeTrashed: false` AND live watches fire when neighbor `B` is trashed!
    // -------------------------------------------------------------------------
    let make_hops = |inc_trashed: bool| QuerySpec {
        source: QuerySource::Type { type_name: "Node".into(), include_trashed: inc_trashed },
        steps: vec![
            QueryStep::Filter { expr: QueryFilter::Eq { field: "label".into(), value: serde_json::json!("A") } },
            QueryStep::Hops { rel_kinds: vec!["link".into()], dir: "out".into(), min_hops: 1, max_hops: 2 },
        ],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let make_sp = |inc_trashed: bool, target: &str| QuerySpec {
        source: QuerySource::Type { type_name: "Node".into(), include_trashed: inc_trashed },
        steps: vec![
            QueryStep::Filter { expr: QueryFilter::Eq { field: "label".into(), value: serde_json::json!("A") } },
            QueryStep::ShortestPath {
                rel_kinds: vec!["link".into()],
                dir: "out".into(),
                target_id: target.into(),
                max_hops: 3,
            },
        ],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let make_has_link_pushdown = |inc_trashed: bool| QuerySpec {
        source: QuerySource::Type { type_name: "Node".into(), include_trashed: inc_trashed },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::HasLink {
                rel_kinds: vec!["link".into()],
                dir: "out".into(),
                target_id: Some("B".into()),
            },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let make_has_link_any = |inc_trashed: bool| QuerySpec {
        source: QuerySource::Type { type_name: "Node".into(), include_trashed: inc_trashed },
        steps: vec![
            QueryStep::Filter { expr: QueryFilter::Eq { field: "label".into(), value: serde_json::json!("A") } },
            QueryStep::Filter {
                expr: QueryFilter::HasLink { rel_kinds: vec!["link".into()], dir: "out".into(), target_id: None },
            },
        ],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let make_degrees = |inc_trashed: bool| QuerySpec {
        source: QuerySource::Type { type_name: "Node".into(), include_trashed: inc_trashed },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::Eq { field: "label".into(), value: serde_json::json!("A") },
        }],
        terminal: Some(QueryTerminal::Degrees { rel_kinds: vec!["link".into()], dir: "out".into() }),
        explain: false,
    };

    now += 1000;
    let (w_hops, _) = db.register_query_watch(&make_hops(false), fast_policy, now).unwrap();
    let (w_sp, _) = db.register_query_watch(&make_sp(false, "C"), fast_policy, now).unwrap();
    let (w_hl, _) = db.register_query_watch(&make_has_link_pushdown(false), fast_policy, now).unwrap();
    let (w_deg, _) = db.register_query_watch(&make_degrees(false), fast_policy, now).unwrap();

    // Trash intermediate node B (`A -> B -> C`)!
    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("B".into()) }]).unwrap();

    now += 1000;
    let due_graph = db.tick_watches(now).due_ids;
    assert!(due_graph.contains(&w_hops), "trashing neighbor B must invalidate hops watch");
    assert!(due_graph.contains(&w_sp), "trashing neighbor B must invalidate shortestPath watch");
    assert!(due_graph.contains(&w_hl), "trashing target B must invalidate hasLink watch");
    assert!(due_graph.contains(&w_deg), "trashing neighbor B must invalidate degrees watch");
    db.unregister_watch(w_hops);
    db.unregister_watch(w_sp);
    db.unregister_watch(w_hl);
    db.unregister_watch(w_deg);

    // With includeTrashed: false -> B is excluded AND not traversed through to C!
    let QueryAnswerBody::Ids { ids: h_live } =
        db.execute_query_spec(&make_hops(false), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert!(h_live.is_empty(), "hops(includeTrashed=false) must exclude trashed B and not traverse to C: {h_live:?}");

    let QueryAnswerBody::Ids { ids: sp_c_live } =
        db.execute_query_spec(&make_sp(false, "C"), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert!(sp_c_live.is_empty(), "shortestPath(A->C) must not traverse through trashed B");

    let QueryAnswerBody::Ids { ids: sp_b_live } =
        db.execute_query_spec(&make_sp(false, "B"), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert!(sp_b_live.is_empty(), "shortestPath(A->B) must exclude trashed target B");

    let QueryAnswerBody::Ids { ids: hl_push_live } =
        db.execute_query_spec(&make_has_link_pushdown(false), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert!(hl_push_live.is_empty(), "hasLink(target: B) pushdown must exclude trashed B");

    let QueryAnswerBody::Ids { ids: hl_any_live } =
        db.execute_query_spec(&make_has_link_any(false), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert!(hl_any_live.is_empty(), "hasLink(dir: out) must ignore edges to trashed B");

    let QueryAnswerBody::Degrees { degrees: deg_live } =
        db.execute_query_spec(&make_degrees(false), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Degrees");
    };
    assert_eq!(deg_live, vec![("A".to_string(), 0)], "degrees(A) must not count trashed neighbor B");

    // With includeTrashed: true -> B IS visible and traversed to C!
    let QueryAnswerBody::Ids { ids: mut h_all } =
        db.execute_query_spec(&make_hops(true), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    h_all.sort();
    assert_eq!(h_all, vec!["B", "C"]);

    let QueryAnswerBody::Ids { ids: sp_all } =
        db.execute_query_spec(&make_sp(true, "C"), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert_eq!(sp_all, vec!["A", "B", "C"]);

    let QueryAnswerBody::Ids { ids: hl_all } =
        db.execute_query_spec(&make_has_link_pushdown(true), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert_eq!(hl_all, vec!["A"]);

    let QueryAnswerBody::Degrees { degrees: deg_all } =
        db.execute_query_spec(&make_degrees(true), ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Degrees");
    };
    assert_eq!(deg_all, vec![("A".to_string(), 1)]);

    // Review P1-2 regression: `LiteralKeys` (`ids(["B"])`) where seed `B` is trashed must neither emit
    // `B` nor traverse out of `B` to `C` in `hops` or `shortestPath`!
    let trashed_seed_hops = QuerySpec {
        source: QuerySource::Ids { ids: vec!["B".into()] },
        steps: vec![QueryStep::Hops { rel_kinds: vec!["link".into()], dir: "out".into(), min_hops: 0, max_hops: 2 }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let QueryAnswerBody::Ids { ids: ts_hops } =
        db.execute_query_spec(&trashed_seed_hops, ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert!(ts_hops.is_empty(), "hops from trashed LiteralKeys seed must be empty, got {ts_hops:?}");

    let trashed_seed_sp = QuerySpec {
        source: QuerySource::Ids { ids: vec!["B".into()] },
        steps: vec![QueryStep::ShortestPath {
            rel_kinds: vec!["link".into()],
            dir: "out".into(),
            target_id: "C".into(),
            max_hops: 2,
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let QueryAnswerBody::Ids { ids: ts_sp } =
        db.execute_query_spec(&trashed_seed_sp, ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert!(ts_sp.is_empty(), "shortestPath from trashed LiteralKeys seed must be empty, got {ts_sp:?}");

    // -------------------------------------------------------------------------
    // 7. P1-11: Dropping and re-adding a Vector index produces clean empty recall
    //    (physical `dbs.embeddings` purge is directly asserted in `vector_and_rank_dst.rs`!)
    // -------------------------------------------------------------------------
    let mut dropped_vec_schema = schema.clone();
    dropped_vec_schema.types.get_mut("Note").unwrap().indexes.remove("emb");
    db.set_schema(&dropped_vec_schema).unwrap();
    db.set_schema(&schema).unwrap();
    let QueryAnswerBody::Ids { ids: after_readd } =
        db.execute_query_spec(&vec_spec, ExecBudgets::default()).unwrap().body
    else {
        panic!("expected Ids");
    };
    assert!(after_readd.is_empty(), "dropped vector index must have purged primary embeddings: {after_readd:?}");

    // 8. P2-3: `db.flush()` dirties a Vector watch ONLY when pending vector work actually flushed,
    //    and leaves settled watches untouched when idle!
    db.set_embeddings("emb", "n1", &[vec![1.0, 0.0, 0.0, 0.0]]).unwrap();
    let (idle_wid, _) = db
        .register_query_watch(
            &vec_spec,
            WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..Default::default() },
            5000,
        )
        .unwrap();
    assert!(db.watches_settled());
    db.flush().unwrap();
    assert!(!db.watches_settled(), "flush() that drains pending vector work must dirty Vector watch");
    let _ = db.rerun_query_watch(idle_wid, &vec_spec, 5100, 1).unwrap();
    assert!(db.watches_settled());
    db.flush().unwrap();
    assert!(db.watches_settled(), "idle flush() with no vector work must not dirty settled watches");
    db.unregister_watch(idle_wid);

    // 9. Standalone counter writes (non-query LMDB txns) must NOT spuriously dirty settled watches
    //    either via catch_up_cross_process or on the next unrelated commit!
    let note_ids_spec = QuerySpec {
        source: QuerySource::Type { type_name: "Note".into(), include_trashed: false },
        steps: vec![],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let (note_wid, _) = db
        .register_query_watch(
            &note_ids_spec,
            WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..Default::default() },
            5200,
        )
        .unwrap();
    assert!(db.watches_settled());
    assert_eq!(db.next_counter("STANDALONE").unwrap(), 1);
    db.set_counter("STANDALONE", 42).unwrap();
    assert!(db.catch_up_cross_process(5250).unwrap().is_empty());
    assert!(db.watches_settled());
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("a1".into()),
        fields: vec![("name".into(), CanonicalValue::String("Alice-updated".into()))],
    }])
    .unwrap();
    assert!(
        db.watches_settled(),
        "unrelated Author write after standalone counter writes must not trigger false-positive Note watch invalidation"
    );
    db.unregister_watch(note_wid);

    // 10. PR #261 coverage: `drive_background_work` (idle, Vector, Rank), `flush` (Rank), and
    //     `rename_type` / `rename_field` / `rename_relation` epoch advancement & watch invalidation.
    let mut rank_schema = schema.clone();
    rank_schema
        .types
        .get_mut("Node")
        .unwrap()
        .indexes
        .insert("pr".into(), IndexDefinition::Rank { relations: vec!["link".into()], weighted: false });
    db.set_schema(&rank_schema).unwrap();
    db.flush().unwrap();
    assert!(!db.drive_background_work(64).unwrap(), "idle drive_background_work must return false");

    // Vector pending -> drive_background_work drains it and returns true, then false when idle.
    db.set_embeddings("emb", "n1", &[vec![0.0, 1.0, 0.0, 0.0]]).unwrap();
    assert!(db.drive_background_work(64).unwrap(), "pending vector embedding must be drained by drive_background_work");
    assert!(!db.drive_background_work(64).unwrap(), "second drive_background_work after vector drain must be idle");

    // Rank dirty -> drive_background_work drains it and returns true, then false when converged.
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("rk1".into()),
            fields: vec![("label".into(), CanonicalValue::String("RK1".into()))],
        },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("rk2".into()),
            fields: vec![("label".into(), CanonicalValue::String("RK2".into()))],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("rk1".into()),
            rel_kind: "link".into(),
            target: EntityTarget::ExternalId("rk2".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();
    assert!(db.drive_background_work(64).unwrap(), "dirty Rank index must be drained by drive_background_work");
    assert!(!db.drive_background_work(64).unwrap(), "converged Rank index must return false");

    // Rank dirty + settled Rank watch -> `db.flush()` drains Rank and dirties the Rank watch!
    let rank_spec = QuerySpec {
        source: QuerySource::Type { type_name: "Node".into(), include_trashed: false },
        steps: vec![QueryStep::Score { spec: QueryScore::RankIndex { index: "pr".into() } }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let (rk_wid, _) = db
        .register_query_watch(
            &rank_spec,
            WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..Default::default() },
            5300,
        )
        .unwrap();
    assert!(db.watches_settled());
    db.execute_batch(&[WireOp::Link {
        source: EntityTarget::ExternalId("rk2".into()),
        rel_kind: "link".into(),
        target: EntityTarget::ExternalId("A".into()),
        weight: None,
        info: None,
    }])
    .unwrap();
    // Settle the watch before flush() so only Rank push drain in flush() can re-dirty it!
    let _ = db.rerun_query_watch(rk_wid, &rank_spec, 5350, 1).unwrap();
    assert!(db.watches_settled());
    db.flush().unwrap();
    assert!(!db.watches_settled(), "flush() draining Rank pushes must dirty Rank watch");
    let _ = db.rerun_query_watch(rk_wid, &rank_spec, 5400, 1).unwrap();
    assert!(db.watches_settled());

    // O(1) rename_type / rename_field / rename_relation advance schema epoch & invalidate active watches!
    let e0 = db.schema().unwrap().epoch;
    let e1 = db.rename_type("Author", "Writer", false).unwrap();
    assert!(e1 > e0, "rename_type must advance schema epoch");
    assert!(!db.watches_settled(), "rename_type must invalidate active watches");
    let _ = db.rerun_query_watch(rk_wid, &rank_spec, 5450, 1).unwrap();
    assert!(db.watches_settled());

    let e2 = db.rename_field("Writer", "name", "fullName").unwrap();
    assert!(e2 > e1, "rename_field must advance schema epoch");
    assert!(!db.watches_settled(), "rename_field must invalidate active watches");
    let _ = db.rerun_query_watch(rk_wid, &rank_spec, 5500, 1).unwrap();
    assert!(db.watches_settled());

    let e3 = db.rename_relation("link", "linksTo").unwrap();
    assert!(e3 > e2, "rename_relation must advance schema epoch");
    assert!(!db.watches_settled(), "rename_relation must invalidate active watches");
    assert!(db.schema().unwrap().types.iter().any(|t| t.name == "Writer"));
    assert!(db.schema().unwrap().relations.iter().any(|r| r.name == "linksTo"));
    db.unregister_watch(rk_wid);

    db.close().unwrap();
}

#[test]
fn batch_b_durability_close_readonly_and_atomic_publish() {
    let tmp = tempfile::tempdir().unwrap();
    let db_dir = tmp.path().join("db");

    // 1. Create a DB with data in Grouped mode, sync, and verify hardwood stores `data` with no
    //    LMDB `synced.v2` sidecars, while a corrupted `data` header fails closed and restoring it recovers clean.
    {
        let db = Database::open(&db_dir, OpenOptions::default()).unwrap();
        db.set_schema(&make_schema()).unwrap();
        db.execute_batch(&[WireOp::Create {
            type_name: "note".into(),
            external_id: Some("n1".into()),
            fields: vec![("title".into(), CanonicalValue::String("hello".into()))],
        }])
        .unwrap();
        db.sync().unwrap();
        db.close().unwrap();
    }
    assert!(db_dir.join("data").exists(), "hardwood DB must store primary file `data`");
    assert!(!db_dir.join("synced.v2").exists(), "hardwood DB must not create LMDB synced.v2 sidecars");
    assert!(!db_dir.join("synced.v2.lock").exists(), "hardwood DB must not create synced.v2.lock");

    let saved_data = std::fs::read(db_dir.join("data")).unwrap();
    std::fs::write(db_dir.join("data"), b"not-a-hardwood-database-header!!").unwrap();
    {
        let err = Database::open(&db_dir, OpenOptions::default())
            .err()
            .expect("corrupted hardwood data header must fail closed");
        assert!(matches!(err.code, ErrorCode::Corrupted | ErrorCode::NotADatabase), "got {err:?}");
    }
    std::fs::write(db_dir.join("data"), &saved_data).unwrap();
    {
        let db = Database::open(&db_dir, OpenOptions::default()).unwrap();
        assert!(db.open_report().restored.is_none());
        db.close().unwrap();
    }

    // B3: Read-only open works cleanly without creating sidecar or lock files.
    let unsafe_dir = tmp.path().join("unsafe_db");
    {
        let udb = Database::open(&unsafe_dir, OpenOptions::default()).unwrap();
        assert!(!unsafe_dir.join("synced.v2.lock").exists());
        udb.close().unwrap();
    }
    {
        let ro = Database::open(&db_dir, OpenOptions { read_only: true, ..Default::default() }).unwrap();
        assert!(ro.open_report().restored.is_none());
        assert!(!db_dir.join("synced.v2.lock").exists());
        ro.close().unwrap();
    }

    // B4 + B5: Backup into empty dir (`New`), replace backup (`Backups`), reject non-backup overwrite,
    // and reject self-overwrite / descendant overwrite of a live-opened backup directory!
    let backup_dir = tmp.path().join("backup_target");
    std::fs::create_dir_all(&backup_dir).unwrap();
    let non_backup_dir = tmp.path().join("non_backup");
    std::fs::create_dir_all(&non_backup_dir).unwrap();
    std::fs::write(non_backup_dir.join("keep.txt"), b"precious").unwrap();

    {
        let db = Database::open(&db_dir, OpenOptions::default()).unwrap();
        // Backup into existing empty directory succeeds under `BackupInto::New`.
        db.backup_into(&backup_dir, BackupInto::New).unwrap();
        // Second `BackupInto::New` into now non-empty dir fails with AlreadyExists.
        assert_eq!(db.backup_into(&backup_dir, BackupInto::New).unwrap_err().code, ErrorCode::AlreadyExists);
        // `BackupInto::Backups` into non-backup directory fails with AlreadyExists.
        assert_eq!(db.backup_into(&non_backup_dir, BackupInto::Backups).unwrap_err().code, ErrorCode::AlreadyExists);
        // `BackupInto::Backups` into previous backup replaces atomically.
        db.backup_into(&backup_dir, BackupInto::Backups).unwrap();
        // Self-overwrite and descendant target rejected with InvalidArgument.
        assert_eq!(db.backup_into(&db_dir, BackupInto::Backups).unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db.backup_into(db_dir.join("sub"), BackupInto::New).unwrap_err().code, ErrorCode::InvalidArgument);
        db.close().unwrap();
    }

    // Open the backup directory itself (which contains `.elmdb-backup`!) and verify self-overwrite is blocked!
    {
        let live_backup = Database::open(&backup_dir, OpenOptions::default()).unwrap();
        assert_eq!(
            live_backup.backup_into(&backup_dir, BackupInto::Backups).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            live_backup.backup_into(backup_dir.join("child"), BackupInto::New).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert!(live_backup.get_row_resolved("n1").unwrap().is_some());
        live_backup.close().unwrap();
    }

    // B5: `dump::dump` refuses to overwrite existing file; `dump::load` atomically replaces existing empty dir
    // and rejects non-empty dir.
    let dump_file = tmp.path().join("snapshot.json");
    {
        let db = Database::open(&db_dir, OpenOptions::default()).unwrap();
        let report = elmdb::dump::dump(&db, &dump_file).unwrap();
        assert_eq!(report.entities, 1);
        assert_eq!(elmdb::dump::dump(&db, &dump_file).unwrap_err().code, ErrorCode::AlreadyExists);
        db.close().unwrap();
    }

    let load_empty = tmp.path().join("load_into_empty");
    std::fs::create_dir_all(&load_empty).unwrap();
    let loaded = elmdb::dump::load(&dump_file, &load_empty).unwrap();
    assert_eq!(loaded.entities, 1);
    {
        let db = Database::open(&load_empty, OpenOptions::default()).unwrap();
        assert!(db.open_report().restored.is_none());
        assert!(db.get_row_resolved("n1").unwrap().is_some());
        db.close().unwrap();
    }
    assert_eq!(elmdb::dump::load(&dump_file, &non_backup_dir).unwrap_err().code, ErrorCode::AlreadyExists);
    assert_eq!(std::fs::read(non_backup_dir.join("keep.txt")).unwrap(), b"precious");
}

#[test]
fn batch_c_dump_load_tightened_relations_unified_transact_purge_and_hook_flush() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use elmdb::protocol::{ProtocolCardinality, RelationDefinition, RelationEndpoint};

    let tmp = tempfile::tempdir().unwrap();
    let db_dir = tmp.path().join("src_db");
    let db = Database::open(&db_dir, OpenOptions::default()).unwrap();

    // C3: Create edges under relaxed relation constraints, then tighten cardinality/acyclic/weighted/endpoints!
    let mut relaxed = make_schema();
    relaxed.relations.insert(
        "links".into(),
        RelationDefinition {
            cardinality: ProtocolCardinality::ManyToMany,
            acyclic: false,
            weighted: true,
            endpoints: vec![],
            declared_by: None,
        },
    );
    db.set_schema(&relaxed).unwrap();
    db.execute_batch(&[
        WireOp::Create {
            type_name: "note".into(),
            external_id: Some("a".into()),
            fields: vec![("title".into(), CanonicalValue::String("A".into()))],
        },
        WireOp::Create {
            type_name: "note".into(),
            external_id: Some("b".into()),
            fields: vec![("title".into(), CanonicalValue::String("B".into()))],
        },
        WireOp::Create {
            type_name: "note".into(),
            external_id: Some("c".into()),
            fields: vec![("title".into(), CanonicalValue::String("C".into()))],
        },
        // Cycle (a -> b -> a), multi-out (a -> c), and weighted edges!
        WireOp::Link {
            source: EntityTarget::ExternalId("a".into()),
            rel_kind: "links".into(),
            target: EntityTarget::ExternalId("b".into()),
            weight: Some(2.5f64.to_bits()),
            info: None,
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("b".into()),
            rel_kind: "links".into(),
            target: EntityTarget::ExternalId("a".into()),
            weight: Some(1.5f64.to_bits()),
            info: None,
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("a".into()),
            rel_kind: "links".into(),
            target: EntityTarget::ExternalId("c".into()),
            weight: Some(3.0f64.to_bits()),
            info: None,
        },
    ])
    .unwrap();

    // Tightening relation constraints while violating edges exist MUST be rejected for each rule:
    // weighted=false, narrowed endpoints, OneToOne cardinality, and acyclic=true.
    let mut tightened = relaxed.clone();
    tightened.types.insert(
        "other".into(),
        TypeDefinition {
            fields: BTreeMap::new(),
            indexes: BTreeMap::new(),
            additional_fields: false,
            short_code: None,
            change_order: false,
            declared_by: None,
        },
    );
    tightened.relations.insert(
        "links".into(),
        RelationDefinition {
            cardinality: ProtocolCardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![],
            declared_by: None,
        },
    );
    assert_eq!(db.set_schema(&tightened).unwrap_err().code, ErrorCode::ValidationFailed);

    tightened.relations.insert(
        "links".into(),
        RelationDefinition {
            cardinality: ProtocolCardinality::ManyToMany,
            acyclic: false,
            weighted: true,
            endpoints: vec![RelationEndpoint { source: "other".into(), target: "other".into() }],
            declared_by: None,
        },
    );
    assert_eq!(db.set_schema(&tightened).unwrap_err().code, ErrorCode::EndpointMismatch);

    tightened.relations.insert(
        "links".into(),
        RelationDefinition {
            cardinality: ProtocolCardinality::OneToOne,
            acyclic: false,
            weighted: true,
            endpoints: vec![],
            declared_by: None,
        },
    );
    assert_eq!(db.set_schema(&tightened).unwrap_err().code, ErrorCode::CardinalityViolation);

    tightened.relations.insert(
        "links".into(),
        RelationDefinition {
            cardinality: ProtocolCardinality::ManyToMany,
            acyclic: true,
            weighted: true,
            endpoints: vec![],
            declared_by: None,
        },
    );
    assert_eq!(db.set_schema(&tightened).unwrap_err().code, ErrorCode::CycleDetected);

    // Clean up violating edges leaving a single unweighted acyclic edge (a -> b), then tighten cleanly!
    db.execute_batch(&[
        WireOp::Unlink { source: EntityTarget::ExternalId("a".into()), rel_kind: Some("links".into()), target: None },
        WireOp::Unlink { source: EntityTarget::ExternalId("b".into()), rel_kind: Some("links".into()), target: None },
        WireOp::Link {
            source: EntityTarget::ExternalId("a".into()),
            rel_kind: "links".into(),
            target: EntityTarget::ExternalId("b".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();
    tightened.relations.insert(
        "links".into(),
        RelationDefinition {
            cardinality: ProtocolCardinality::OneToOne,
            acyclic: true,
            weighted: false,
            endpoints: vec![RelationEndpoint { source: "note".into(), target: "note".into() }],
            declared_by: None,
        },
    );
    db.set_schema(&tightened).unwrap();

    // Dump and load MUST preserve tightened relation constraints cleanly!
    let dump_file = tmp.path().join("tightened_rel.json");
    let dumped = elmdb::dump::dump(&db, &dump_file).unwrap();
    assert_eq!(dumped.relations, 1);
    let loaded_dir = tmp.path().join("loaded_db");
    let loaded = elmdb::dump::load(&dump_file, &loaded_dir).unwrap();
    assert_eq!(loaded.relations, 1);

    {
        let ldb = Database::open(&loaded_dir, OpenOptions::default()).unwrap();
        let out_a = ldb.get_edges("a", Some("links"), elmdb::EdgeDir::Out).unwrap();
        assert_eq!(out_a.len(), 1);
        // Tightened constraint is restored on the loaded DB (new cyclic/cardinality-violating link is rejected).
        let err = ldb
            .execute_batch(&[WireOp::Link {
                source: EntityTarget::ExternalId("b".into()),
                rel_kind: "links".into(),
                target: EntityTarget::ExternalId("a".into()),
                weight: None,
                info: None,
            }])
            .unwrap_err();
        assert!(matches!(err.code, ErrorCode::CardinalityViolation | ErrorCode::CycleDetected));
        ldb.close().unwrap();
    }

    // C4 + C5: Unified `Database::transact`, `Database::purge_archived`, host hooks, no phantom commit_seq,
    // and `flush_projections()` between Rust hooks and host/JS hooks in the same cascade round!
    let stats0 = db.stats().unwrap();
    let noop_val = db.transact(|tx| Ok(tx.get_row("a")?.is_some())).unwrap();
    assert!(noop_val);
    let stats1 = db.stats().unwrap();
    assert_eq!(stats1.commit_seq, stats0.commit_seq, "read-only Database::transact must not bump commit_seq");
    assert_eq!(stats1.txnid, stats0.txnid, "read-only Database::transact must not bump txnid");

    // Archive `other` (currently 0 rows) and verify 0-row `purge_archived` does NOT bump commit_seq or txnid!
    db.set_schema(&relaxed).unwrap();
    let stats_pre_purge0 = db.stats().unwrap();
    assert_eq!(db.purge_archived("other").unwrap(), 0);
    let stats_post_purge0 = db.stats().unwrap();
    assert_eq!(stats_post_purge0.commit_seq, stats_pre_purge0.commit_seq);
    assert_eq!(stats_post_purge0.txnid, stats_pre_purge0.txnid);

    // Also verify non-empty `purge_archived` destroys 2 rows and invokes registered host `beforeCommit` hooks!
    db.set_schema(&tightened).unwrap();
    db.execute_batch(&[
        WireOp::Create { type_name: "other".into(), external_id: Some("o1".into()), fields: vec![] },
        WireOp::Create { type_name: "other".into(), external_id: Some("o2".into()), fields: vec![] },
    ])
    .unwrap();
    let other_tid = db.schema().unwrap().type_by_name("other").unwrap().id;
    let mut other_wants = elmdb::TypeMask::empty();
    other_wants.insert(other_tid);
    let purge_host_fired = Arc::new(AtomicUsize::new(0));
    let purge_host_c = Arc::clone(&purge_host_fired);
    let purge_hook_id = db
        .register_host_before_commit(
            other_wants,
            Arc::new(move |delta| {
                purge_host_c.fetch_add(delta.entities.len(), Ordering::SeqCst);
                Ok(None)
            }),
        )
        .unwrap();
    db.set_schema(&relaxed).unwrap();
    assert_eq!(db.purge_archived("other").unwrap(), 2);
    assert_eq!(purge_host_fired.load(Ordering::SeqCst), 2, "purge_archived must invoke host beforeCommit hooks");
    db.unregister_before_commit(purge_hook_id);

    // Register BOTH a Rust `beforeCommit` hook AND a host/JS `beforeCommit` hook on `note`.
    // The Rust hook sets `priority = 777` on the newly created note; in the SAME round, the host hook
    // queries via the `by_priority` Value index for `priority == 777` and MUST see it immediately (C5)!
    let note_tid = db.schema().unwrap().type_by_name("note").unwrap().id;
    let mut wants = elmdb::TypeMask::empty();
    wants.insert(note_tid);
    let rust_fired = Arc::new(AtomicUsize::new(0));
    let rust_fired_c = Arc::clone(&rust_fired);
    let rust_hook_id = db
        .register_before_commit(elmdb::BeforeCommitHook {
            wants: wants.clone(),
            callback: Arc::new(move |hctx| {
                let has_trigger = hctx
                    .entity_deltas()
                    .iter()
                    .any(|d| d.after.as_ref().is_some_and(|after| after.header.ext_id == "hook-trigger"));
                if has_trigger && rust_fired_c.fetch_add(1, Ordering::SeqCst) == 0 {
                    // Use `exec_batch` (which does NOT flush projections internally) so this test genuinely
                    // proves `run_combined_hook_cascade` flushes projections between Rust hooks and host hooks!
                    hctx.exec_batch(&[WireOp::Patch {
                        target: EntityTarget::ExternalId("hook-trigger".into()),
                        fields: vec![("priority".into(), CanonicalValue::Int(777))],
                    }])?;
                }
                Ok(())
            }),
        })
        .unwrap();

    let host_saw_indexed_priority = Arc::new(AtomicUsize::new(0));
    let host_saw_c = Arc::clone(&host_saw_indexed_priority);
    let db_arc = Arc::new(db);
    let db_for_hook = Arc::clone(&db_arc);
    let host_hook_id = db_arc
        .register_host_before_commit(
            wants,
            Arc::new(move |delta| {
                // Only check on Round 0 (the initial `create` round) so we genuinely verify
                // `flush_projections()` ran between Rust hooks and host hooks in the SAME round!
                if delta.entities.iter().any(|e| e.op == "create" && e.id == "hook-trigger") {
                    let q = QuerySpec {
                        source: QuerySource::Type { type_name: "note".into(), include_trashed: false },
                        steps: vec![QueryStep::Filter {
                            expr: QueryFilter::Eq { field: "priority".into(), value: serde_json::json!(777) },
                        }],
                        terminal: Some(QueryTerminal::Count),
                        explain: false,
                    };
                    let ans = db_for_hook.execute_query_spec(&q, ExecBudgets::default())?;
                    if let QueryAnswerBody::Count { count } = ans.body
                        && count >= 1
                    {
                        host_saw_c.fetch_add(1, Ordering::SeqCst);
                    }
                }
                Ok(None)
            }),
        )
        .unwrap();

    // Run mutation via `Database::transact` (C4) -> MUST invoke BOTH Rust AND host hooks AND flush
    // projections between them (C5), and reject re-entrant `db.transact` inside `f`!
    let db_reenter = Arc::clone(&db_arc);
    db_arc
        .transact(|tx| {
            assert_eq!(db_reenter.transact(|_| Ok(())).unwrap_err().code, ErrorCode::InvalidArgument);
            tx.exec(&WireOp::Create {
                type_name: "note".into(),
                external_id: Some("hook-trigger".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("Hooked".into())),
                    ("priority".into(), CanonicalValue::Int(1)),
                ],
            })?;
            Ok(())
        })
        .unwrap();

    assert!(rust_fired.load(Ordering::SeqCst) >= 1, "Rust beforeCommit hook must fire inside Database::transact");
    assert!(
        host_saw_indexed_priority.load(Ordering::SeqCst) >= 1,
        "host beforeCommit hook must fire inside Database::transact AND observe Rust hook's indexed write (C5)"
    );

    db_arc.unregister_before_commit(rust_hook_id);
    db_arc.unregister_before_commit(host_hook_id);
    db_arc.close().unwrap();
}

#[test]
#[ignore = "child process helper invoked by pr268_batch2_dump_load_three_tier_extra_f64_roundtrip_and_xproc_watch_settle"]
fn child_pr268_batch2_schema_bumper() {
    let dir = std::env::var("ELMDB_TEST_PR268_B2_DIR").expect("ELMDB_TEST_PR268_B2_DIR");
    let bumps: usize = std::env::var("ELMDB_TEST_PR268_B2_BUMPS").expect("ELMDB_TEST_PR268_B2_BUMPS").parse().unwrap();
    let db = Database::open(&dir, OpenOptions::default()).unwrap();
    let mut proto = elmdb::protocol::compiled_to_protocol_schema(&db.schema().unwrap(), false);
    for i in 0..bumps {
        let field_name = format!("xproc_tag_{}_{i}", std::process::id());
        proto
            .types
            .get_mut("Node")
            .unwrap()
            .fields
            .insert(field_name, FieldDefinition { kind: FieldSpec::String, optional: true, nullable: true });
        db.set_schema(&proto).unwrap();
    }
    db.close().unwrap();
}

#[test]
fn pr268_batch2_dump_load_three_tier_extra_f64_roundtrip_and_xproc_watch_settle() {
    let tmp = tempdir().unwrap();

    // 1. Items 2.3 & 2.5: Lossless dump/load of active + archived + shadowing extra + large spilled extra
    //    + bit-exact f64 round-trip across entity fields and relation weights.
    let db_dir = tmp.path().join("src_db");
    let db =
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::DeferredWatermark, ..Default::default() })
            .unwrap();

    let mut types = BTreeMap::new();
    let mut node_fields = BTreeMap::new();
    node_fields.insert("name".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    node_fields.insert("legacy".into(), FieldDefinition { kind: FieldSpec::Integer, optional: true, nullable: false });
    node_fields.insert("val".into(), FieldDefinition { kind: FieldSpec::Number, optional: true, nullable: false });
    types.insert("Node".into(), TypeDefinition { fields: node_fields, additional_fields: true, ..Default::default() });
    let mut rels = BTreeMap::new();
    rels.insert(
        "link".into(),
        RelationDefinition {
            weighted: true,
            endpoints: vec![RelationEndpoint { source: "Node".into(), target: "Node".into() }],
            ..Default::default()
        },
    );
    let schema_v1 = Schema { dollar_schema: None, types, relations: rels };
    db.set_schema(&schema_v1).unwrap();

    let edge_floats: &[f64] = &[
        f64::MIN_POSITIVE,
        f64::from_bits(1),
        f64::MAX,
        0.1_f64 + 0.2_f64,
        1.0_f64 / 3.0_f64,
        f64::from_bits(0x3fe0_0000_0000_0001),
        2.225_073_858_507_201e-308_f64,
        -1.234_567_890_123_456_7e-200_f64,
    ];
    let mut create_ops = Vec::new();
    for (i, &fv) in edge_floats.iter().enumerate() {
        create_ops.push(WireOp::Create {
            type_name: "Node".into(),
            external_id: Some(format!("f-{i}")),
            fields: vec![
                ("name".into(), CanonicalValue::String(format!("node-{i}"))),
                ("legacy".into(), CanonicalValue::Int(100 + i as i64)),
                ("val".into(), CanonicalValue::float(fv).unwrap()),
            ],
        });
    }
    db.execute_batch(&create_ops).unwrap();

    // Link edges with bit-exact float weights too.
    let mut link_ops = Vec::new();
    for (i, &w) in edge_floats.iter().enumerate() {
        let next = (i + 1) % edge_floats.len();
        link_ops.push(WireOp::Link {
            source: EntityTarget::ExternalId(format!("f-{i}")),
            rel_kind: "link".into(),
            target: EntityTarget::ExternalId(format!("f-{next}")),
            weight: Some(w.to_bits()),
            info: None,
        });
    }
    db.execute_batch(&link_ops).unwrap();

    // Archive `legacy` while keeping `additional_fields: true`.
    let mut schema_v2 = schema_v1.clone();
    schema_v2.types.get_mut("Node").unwrap().fields.remove("legacy");
    db.set_schema(&schema_v2).unwrap();

    // Add large spilled extra field on f-0 while leaving archived declared `legacy = 100` intact!
    let big_extra = "X".repeat(6 * 1024);
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("f-0".into()),
        fields: vec![("big_extra".into(), CanonicalValue::String(big_extra.clone()))],
    }])
    .unwrap();

    // Dump -> inspect JSON separates `fields` and `extra`, AND inject a simultaneous shadowing `extra.legacy`
    // alongside archived declared `fields.legacy = Int(100)` to prove both tiers round-trip cleanly!
    let dump_path = tmp.path().join("batch2.json");
    elmdb::dump::dump(&db, &dump_path).unwrap();
    let mut dump_json: serde_json::Value = serde_json::from_slice(&std::fs::read(&dump_path).unwrap()).unwrap();
    let entities = dump_json["entities"].as_array_mut().unwrap();
    let f0 = entities.iter_mut().find(|e| e["id"] == "f-0").unwrap();
    assert_eq!(f0["fields"]["legacy"]["v"], "100");
    assert_eq!(f0["extra"]["big_extra"]["v"], big_extra);
    f0["extra"]["legacy"] = serde_json::json!({ "t": "string", "v": "shadowing-extra" });
    let dump_shadow_path = tmp.path().join("batch2_shadow.json");
    std::fs::write(&dump_shadow_path, serde_json::to_vec_pretty(&dump_json).unwrap()).unwrap();

    let loaded_dir = tmp.path().join("loaded_db");
    elmdb::dump::load(&dump_shadow_path, &loaded_dir).unwrap();
    let loaded = Database::open(&loaded_dir, OpenOptions::default()).unwrap();

    // Verify shadowing extra beats archived declared on f-0, AND f-1 still reads archived declared 101!
    let r0 = loaded.get_row("f-0").unwrap().unwrap();
    assert_eq!(r0.fields.get("legacy"), Some(&CanonicalValue::String("shadowing-extra".into())));
    assert_eq!(r0.fields.get("big_extra"), Some(&CanonicalValue::String(big_extra)));
    let r1 = loaded.get_row("f-1").unwrap().unwrap();
    assert_eq!(r1.fields.get("legacy"), Some(&CanonicalValue::Int(101)));

    // Re-dump loaded DB -> verify BOTH archived declared `fields.legacy = 100` AND `extra.legacy = "shadowing-extra"`
    // survived the round-trip intact!
    let redump_path = tmp.path().join("batch2_redump.json");
    elmdb::dump::dump(&loaded, &redump_path).unwrap();
    let redump_json: serde_json::Value = serde_json::from_slice(&std::fs::read(&redump_path).unwrap()).unwrap();
    let rf0 = redump_json["entities"].as_array().unwrap().iter().find(|e| e["id"] == "f-0").unwrap();
    assert_eq!(rf0["fields"]["legacy"]["v"], "100");
    assert_eq!(rf0["extra"]["legacy"]["v"], "shadowing-extra");

    // Verify bit-exact f64 round-trip on every entity field and relation weight!
    for (i, &expected) in edge_floats.iter().enumerate() {
        let row = loaded.get_row(&format!("f-{i}")).unwrap().unwrap();
        let Some(CanonicalValue::Float(got)) = row.fields.get("val") else {
            panic!("expected Float for f-{i}, got {:?}", row.fields.get("val"));
        };
        assert_eq!(
            got.to_bits(),
            expected.to_bits(),
            "entity f-{i} float bit mismatch: got {got:?} ({:#x}), expected {expected:?} ({:#x})",
            got.to_bits(),
            expected.to_bits()
        );
        let edges = loaded.get_edges(&format!("f-{i}"), Some("link"), elmdb::EdgeDir::Out).unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(
            edges[0].weight.to_bits(),
            expected.to_bits(),
            "edge f-{i} weight bit mismatch: got {:?} ({:#x}), expected {expected:?} ({:#x})",
            edges[0].weight,
            edges[0].weight.to_bits(),
            expected.to_bits()
        );
    }

    // 2. Item 2.4: Real cross-process `set_schema` (single & back-to-back double bump) settles watches cleanly!
    let xproc_dir = tmp.path().join("xproc_watch_db");
    let db_a = Database::open(&xproc_dir, OpenOptions::default()).unwrap();
    db_a.set_schema(&schema_v2).unwrap();

    let count_q = QuerySpec {
        source: QuerySource::Type { type_name: "Node".into(), include_trashed: false },
        steps: vec![],
        terminal: Some(QueryTerminal::Count),
        explain: false,
    };
    let fast_policy = WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..Default::default() };
    let (w1, _) = db_a.register_query_watch(&count_q, fast_policy, 100).unwrap();
    let (w2, _) = db_a.register_query_watch(&count_q, fast_policy, 100).unwrap();
    assert!(db_a.watches_settled());

    // Child process bumps schema ONCE (without parent calling catch_up_cross_process first).
    let st1 = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_pr268_batch2_schema_bumper", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_PR268_B2_DIR", &xproc_dir)
        .env("ELMDB_TEST_PR268_B2_BUMPS", "1")
        .status()
        .unwrap();
    assert!(st1.success());

    // Registering w3 on parent triggers read at new epoch -> settles w3 AND dirties w1 + w2!
    let (w3, _) = db_a.register_query_watch(&count_q, fast_policy, 200).unwrap();
    assert!(!db_a.watches_settled(), "existing watches w1/w2 must be dirtied after cross-proc set_schema");

    // Rerun w1 and w2 -> MUST settle cleanly in 1 pass (zero infinite rerun loop)!
    assert!(db_a.begin_watch_run(w1));
    db_a.rerun_query_watch(w1, &count_q, 210, 1).unwrap();
    assert!(db_a.begin_watch_run(w2));
    db_a.rerun_query_watch(w2, &count_q, 210, 1).unwrap();
    assert!(db_a.watches_settled(), "watches must settle cleanly after single cross-process set_schema");

    // Child process bumps schema TWICE back-to-back!
    let st2 = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_pr268_batch2_schema_bumper", "--ignored", "--nocapture"])
        .env("ELMDB_TEST_PR268_B2_DIR", &xproc_dir)
        .env("ELMDB_TEST_PR268_B2_BUMPS", "2")
        .status()
        .unwrap();
    assert!(st2.success());

    // Parent reruns w1 (even without calling catch_up_cross_process) -> advances directly to newest epoch & dirties w2/w3!
    let _ = db_a.rerun_query_watch(w1, &count_q, 300, 1).unwrap();
    assert!(!db_a.watches_settled(), "w2 and w3 must be dirtied after double cross-process set_schema");
    assert!(db_a.begin_watch_run(w2));
    let _ = db_a.rerun_query_watch(w2, &count_q, 300, 1).unwrap();
    assert!(db_a.begin_watch_run(w3));
    let _ = db_a.rerun_query_watch(w3, &count_q, 300, 1).unwrap();
    assert!(db_a.watches_settled(), "watches must settle cleanly after back-to-back cross-process set_schema bumps");

    db_a.close().unwrap();
    loaded.close().unwrap();
    db.close().unwrap();
}

#[test]
fn pr268_cross_batch_transact_scoped_and_host_hook_map_full_autogrow() {
    use elmdb::{Result, TransactOptions, TypeMask};
    use elmdb_wire::ElmdbError;

    let tmp = tempdir().unwrap();
    // Use 512 KiB initial map so `size_initial + 8 KiB` (520 KiB) is strictly larger than `map_size`
    // on EVERY page size (4 KiB Linux/Windows/x64-macOS AND 16 KiB arm64-macOS) while fitting easily
    // inside `1024 KiB` after a single 2x grow.
    let db = Database::open(tmp.path().join("db"), OpenOptions::default()).unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("body".into(), FieldDefinition { kind: FieldSpec::Bytes, optional: false, nullable: false });
    let mut types = BTreeMap::new();
    types.insert(
        "Blob".into(),
        TypeDefinition {
            fields,
            indexes: BTreeMap::new(),
            additional_fields: false,
            short_code: None,
            change_order: false,
            declared_by: None,
        },
    );
    let s = Schema { dollar_schema: None, types, relations: BTreeMap::new() };
    db.set_schema(&s).unwrap();

    // 1. Non-MapFull error inside `transact_scoped` mapped to `Cancelled` must NOT grow the map.
    let size_initial = db.stats().unwrap().map_size_bytes;
    let non_full_err = db
        .transact_scoped(TransactOptions::default(), || -> Result<()> {
            let inner = db.execute_batch(&[WireOp::Create {
                type_name: "Blob".into(),
                external_id: Some("bad-missing-req".into()),
                fields: vec![],
            }]);
            assert_eq!(inner.unwrap_err().code, ErrorCode::ValidationFailed);
            Err(ElmdbError::new(ErrorCode::Cancelled, "host callback rethrew validation failure"))
        })
        .unwrap_err();
    assert_eq!(non_full_err.code, ErrorCode::Cancelled);
    assert_eq!(db.stats().unwrap().map_size_bytes, size_initial);

    // 2. Host hook returning `StorageFull` aborts commit and surfaces verbatim without retry.
    let h_spoof = db
        .register_host_before_commit(
            TypeMask::all(),
            Arc::new(|_| Err(ElmdbError::new(ErrorCode::StorageFull, "disk full in hook"))),
        )
        .unwrap();
    let spoof_err = db
        .execute_batch(&[WireOp::Create {
            type_name: "Blob".into(),
            external_id: Some("spoof-trigger".into()),
            fields: vec![("body".into(), CanonicalValue::Bytes(b"small".to_vec()))],
        }])
        .unwrap_err();
    assert_eq!(spoof_err.code, ErrorCode::StorageFull);
    assert!(db.unregister_before_commit(h_spoof));

    // 3. Non-MapFull error code from host hook (e.g. AsyncCallbackForbidden) is preserved verbatim.
    let h_async = db
        .register_host_before_commit(
            TypeMask::all(),
            Arc::new(|_| Err(ElmdbError::new(ErrorCode::AsyncCallbackForbidden, "sync only"))),
        )
        .unwrap();
    let async_err = db
        .execute_batch(&[WireOp::Create {
            type_name: "Blob".into(),
            external_id: Some("async-trigger".into()),
            fields: vec![("body".into(), CanonicalValue::Bytes(b"small".to_vec()))],
        }])
        .unwrap_err();
    assert_eq!(async_err.code, ErrorCode::AsyncCallbackForbidden);
    assert!(db.unregister_before_commit(h_async));

    // 4. On hardwood (v3), there is no fixed mmap `map_size` or `MDB_MAP_FULL`: large incompressible
    //    payloads (> 512 KiB) succeed directly inside `transact_scoped`, inside host `beforeCommit`
    //    hooks (invoked exactly once), and in standalone `execute_batch` without retry loops!
    let incompressible = |len: usize, seed: u64| -> Vec<u8> {
        let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            out.push((x >> 24) as u8);
        }
        out
    };
    let big_len = 600 * 1024;
    let big_ops = vec![WireOp::Create {
        type_name: "Blob".into(),
        external_id: Some("big-tx".into()),
        fields: vec![("body".into(), CanonicalValue::Bytes(incompressible(big_len, 1)))],
    }];
    db.transact_scoped(TransactOptions::default(), || {
        db.execute_batch(&big_ops)?;
        Ok(())
    })
    .unwrap();
    assert!(db.get_row("big-tx").unwrap().is_some());

    // 5. Large payload written inside a host `beforeCommit` hook succeeds in a single invocation
    //    (hook runs once, no MapFull retry), and a sibling hook returning HookAborted rolls back cleanly.
    let db_arc = Arc::new(db);
    let hook_payload = incompressible(600 * 1024, 2);
    let db_for_hook = Arc::clone(&db_arc);
    let hook_runs = Arc::new(AtomicUsize::new(0));
    let hook_runs_c = Arc::clone(&hook_runs);
    let h_real = db_arc
        .register_host_before_commit(
            TypeMask::all(),
            Arc::new(move |delta| {
                if delta.entities.iter().any(|e| e.id == "hook-big-trigger") {
                    hook_runs_c.fetch_add(1, Ordering::SeqCst);
                    db_for_hook.execute_batch(&[WireOp::Create {
                        type_name: "Blob".into(),
                        external_id: Some("hook-big-written".into()),
                        fields: vec![("body".into(), CanonicalValue::Bytes(hook_payload.clone()))],
                    }])?;
                }
                Ok(None)
            }),
        )
        .unwrap();
    db_arc
        .execute_batch(&[WireOp::Create {
            type_name: "Blob".into(),
            external_id: Some("hook-big-trigger".into()),
            fields: vec![("body".into(), CanonicalValue::Bytes(b"small".to_vec()))],
        }])
        .unwrap();
    assert_eq!(hook_runs.load(Ordering::SeqCst), 1, "beforeCommit hook must run once on large write");
    assert!(db_arc.get_row("hook-big-written").unwrap().is_some());
    assert!(db_arc.unregister_before_commit(h_real));

    // 6. Plain `execute_batch` with a non-matching hook registered succeeds on a large payload
    //    without invoking the unrelated hook.
    let mut s2 = s.clone();
    let mut other_fields = BTreeMap::new();
    other_fields.insert("label".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    s2.types.insert(
        "Other".into(),
        TypeDefinition {
            fields: other_fields,
            indexes: BTreeMap::new(),
            additional_fields: false,
            short_code: None,
            change_order: false,
            declared_by: None,
        },
    );
    db_arc.set_schema(&s2).unwrap();
    let other_tid = db_arc.schema().unwrap().type_by_name("Other").unwrap().id;
    let mut non_matching_mask = TypeMask::empty();
    non_matching_mask.insert(other_tid);
    let non_matching_runs = Arc::new(AtomicUsize::new(0));
    let non_matching_runs_c = Arc::clone(&non_matching_runs);
    let h_other = db_arc
        .register_host_before_commit(
            non_matching_mask,
            Arc::new(move |_| {
                non_matching_runs_c.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            }),
        )
        .unwrap();
    let plain_big = incompressible(600 * 1024, 4);
    db_arc
        .execute_batch(&[WireOp::Create {
            type_name: "Blob".into(),
            external_id: Some("plain-autogrow".into()),
            fields: vec![("body".into(), CanonicalValue::Bytes(plain_big))],
        }])
        .unwrap();
    assert_eq!(non_matching_runs.load(Ordering::SeqCst), 0);
    assert!(db_arc.get_row("plain-autogrow").unwrap().is_some());
    assert!(db_arc.unregister_before_commit(h_other));
    db_arc.close().unwrap();

    // 7. Fresh Grouped DB opens as `fresh`, persists data across reopen, and supports `backup_into` cleanly.
    let grp_tmp = tempdir().unwrap();
    let grp_dir = grp_tmp.path().join("grouped_bootstrap");
    {
        let g1 = Database::open(&grp_dir, OpenOptions::default()).unwrap();
        assert!(g1.open_report().restored.is_none());
        g1.set_schema(&s).unwrap();
        g1.execute_batch(&[WireOp::Create {
            type_name: "Blob".into(),
            external_id: Some("grp-1".into()),
            fields: vec![("body".into(), CanonicalValue::Bytes(b"hello".to_vec()))],
        }])
        .unwrap();
        g1.close().unwrap();
    }
    let g2 = Database::open(&grp_dir, OpenOptions::default()).unwrap();
    assert!(g2.open_report().restored.is_none());
    let bak = grp_tmp.path().join("bak");
    g2.backup_into(&bak, BackupInto::New).unwrap();
    g2.close().unwrap();
}

#[test]
fn pr273_review_list_coercion_close_duration_max_and_purge_grow() {
    let tmp = tempdir().unwrap();
    let dir = tmp.path().join("db");
    let db = Database::open(&dir, OpenOptions::default()).unwrap();

    let schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": {
                    "refs": { "type": "list", "of": { "type": "ref", "to": ["Item"], "onDelete": "setNull" }, "optional": true },
                    "times": { "type": "list", "of": { "type": "timestamp" }, "optional": true }
                },
                "indexes": {}
            }
        },
        "relations": {}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();

    db.execute_batch(&[
        WireOp::Create { type_name: "Item".into(), external_id: Some("t1".into()), fields: vec![] },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("holder".into()),
            fields: vec![
                ("refs".into(), CanonicalValue::Array(vec![CanonicalValue::String("t1".into())])),
                (
                    "times".into(),
                    CanonicalValue::Array(vec![CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 0 }]),
                ),
            ],
        },
    ])
    .unwrap();

    // 1. Query filter coercion on `List<Ref>` and `List<Timestamp>` must match stored canonical values!
    let q_refs = QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::Eq { field: "refs".into(), value: serde_json::json!(["t1"]) },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    match db.execute_query_spec(&q_refs, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Ids { ids } => assert_eq!(ids, vec!["holder"]),
        other => panic!("expected Ids([holder]), got {other:?}"),
    }

    let q_times = QuerySpec {
        source: QuerySource::Type { type_name: "Item".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::Eq { field: "times".into(), value: serde_json::json!([1_700_000_000_000i64]) },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    match db.execute_query_spec(&q_times, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Ids { ids } => assert_eq!(ids, vec!["holder"]),
        other => panic!("expected Ids([holder]), got {other:?}"),
    }

    // 2. `close_within(Some(Duration::MAX))` MUST NOT panic on `Instant::now() + Duration::MAX` overflow!
    db.close_within(Some(std::time::Duration::MAX)).unwrap();
}

#[test]
fn pr273_adversarial_surface4_regressions() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();

    // Schema with User + Post(author: Ref<User>, age: String -> archived -> revived as Integer).
    let mut schema = Schema::default();
    schema.types.insert("User".into(), TypeDefinition::default());
    let mut post_fields = BTreeMap::new();
    post_fields.insert(
        "author".into(),
        FieldDefinition {
            kind: FieldSpec::Ref {
                to: vec!["User".into()],
                on_delete: elmdb::protocol::ProtocolOnDelete::AllowDangling,
            },
            optional: true,
            nullable: true,
        },
    );
    post_fields.insert("age".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: true });
    post_fields.insert("count".into(), FieldDefinition { kind: FieldSpec::Integer, optional: true, nullable: true });
    schema.types.insert("Post".into(), TypeDefinition { fields: post_fields, ..Default::default() });
    db.set_schema(&schema).unwrap();

    // P0-2: Watch filtering on `author == "alice"` when 0 posts match -> destroy "alice" and recreate "alice"
    // with a new EntityKey, then create a Post referencing the new "alice" -> watch MUST be invalidated!
    db.execute_batch(&[WireOp::Create { type_name: "User".into(), external_id: Some("alice".into()), fields: vec![] }])
        .unwrap();
    let spec = QuerySpec {
        source: QuerySource::Type { type_name: "Post".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::Eq { field: "author".into(), value: serde_json::json!("alice") },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    let (wid, init) = db.register_query_watch(&spec, elmdb_invalidation::WatchPolicy::default(), 100).unwrap();
    assert!(matches!(init.body, QueryAnswerBody::Ids { ref ids } if ids.is_empty()));

    // Destroy "alice" -> Tier-1 point-entity watch recorded during compile_query_spec MUST dirty `wid`!
    db.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("alice".into()) }]).unwrap();
    let tick1 = db.tick_watches(200);
    assert!(tick1.due_ids.contains(&wid), "destroying resolved ext_id target must dirty watch");

    // Recreate "alice" with a new EntityKey and create a Post pointing to the new "alice".
    db.execute_batch(&[
        WireOp::Create { type_name: "User".into(), external_id: Some("alice".into()), fields: vec![] },
        WireOp::Create {
            type_name: "Post".into(),
            external_id: Some("p1".into()),
            fields: vec![
                ("author".into(), CanonicalValue::String("alice".into())),
                ("age".into(), CanonicalValue::String("legacy-text".into())),
                ("count".into(), CanonicalValue::Int(5)),
            ],
        },
    ])
    .unwrap();
    let (rerun_ans, changed) = db.rerun_query_watch(wid, &spec, 300, 1).unwrap();
    assert!(changed);
    assert!(matches!(rerun_ans.body, QueryAnswerBody::Ids { ref ids } if ids == &vec!["p1".to_string()]));

    // P2-13: Coercing whole float `5.0` on `Integer` field matches `Int(5)`, and >128 nesting returns ValidationFailed.
    let q_int = QuerySpec {
        source: QuerySource::Type { type_name: "Post".into(), include_trashed: false },
        steps: vec![QueryStep::Filter {
            expr: QueryFilter::Eq { field: "count".into(), value: serde_json::json!(5.0) },
        }],
        terminal: Some(QueryTerminal::Ids),
        explain: false,
    };
    assert!(matches!(
        db.execute_query_spec(&q_int, ExecBudgets::default()).unwrap().body,
        QueryAnswerBody::Ids { ref ids } if ids == &vec!["p1".to_string()]
    ));

    // P1-6: Archive `age: String`, then revive `age: Integer` (retiring `__archived_*_age`), then dump + load!
    let mut s_no_age = schema.clone();
    s_no_age.types.get_mut("Post").unwrap().fields.remove("age");
    db.set_schema(&s_no_age).unwrap();
    let mut s_int_age = s_no_age.clone();
    s_int_age
        .types
        .get_mut("Post")
        .unwrap()
        .fields
        .insert("age".into(), FieldDefinition { kind: FieldSpec::Integer, optional: true, nullable: true });
    db.set_schema(&s_int_age).unwrap();
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("p1".into()),
        fields: vec![("age".into(), CanonicalValue::Int(42))],
    }])
    .unwrap();

    let dump_dir = tempfile::tempdir().unwrap();
    let dump_file = dump_dir.path().join("retired.json");
    let loaded_dir = dump_dir.path().join("loaded");
    elmdb::dump::dump(&db, &dump_file).unwrap();
    elmdb::dump::load(&dump_file, &loaded_dir).unwrap();
    let loaded = Database::open(&loaded_dir, OpenOptions::default()).unwrap();
    let p1 = loaded.get_row("p1").unwrap().unwrap();
    assert_eq!(p1.fields.get("age"), Some(&CanonicalValue::Int(42)));
    assert!(
        p1.fields
            .iter()
            .any(|(k, v)| k.starts_with("__archived_") && v == &CanonicalValue::String("legacy-text".into())),
        "retired __archived_* field must round-trip losslessly across dump/load: {:?}",
        p1.fields
    );
    loaded.close().unwrap();

    // P2-11: `purge_archived` on a read-only handle MUST fail with ErrorCode::ReadOnly.
    db.close().unwrap();
    let ro = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert_eq!(ro.purge_archived("User").unwrap_err().code, ErrorCode::ReadOnly);
    ro.close().unwrap();
}

#[test]
fn phase3_health_telemetry_sq4_and_freelist_pages() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("title".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    fields.insert("note".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "emb".into(),
        IndexDefinition::Vector { fields: vec!["title".into()], dims: 8, quantization: "sq4".into() },
    );
    indexes.insert("pagerank".into(), IndexDefinition::Rank { relations: vec!["cites".into()], weighted: false });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), TypeDefinition { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "cites".into(),
        RelationDefinition {
            cardinality: elmdb::protocol::ProtocolCardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RelationEndpoint { source: "Doc".into(), target: "Doc".into() }],
            declared_by: None,
        },
    );
    db.set_schema(&Schema { dollar_schema: None, types, relations }).unwrap();

    db.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("a".into()),
            fields: vec![("title".into(), CanonicalValue::String("alpha".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("b".into()),
            fields: vec![("title".into(), CanonicalValue::String("beta".into()))],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("a".into()),
            rel_kind: "cites".into(),
            target: EntityTarget::ExternalId("b".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();

    db.set_embeddings("emb", "a", &[vec![1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]]).unwrap();
    db.set_embeddings("emb", "b", &[vec![0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]]).unwrap();

    let st_before = db.stats().unwrap();
    assert_eq!(st_before.hnsw_pending_count, 2);
    assert_eq!(st_before.hnsw_tombstone_ratio, 0.0);
    assert!(st_before.rank_residual_l1 > 0.0, "unconverged rank index must report positive residual L1");

    let idx_before = db.index_status().unwrap();
    let vec_st = idx_before.iter().find(|s| s.name == "emb").unwrap();
    assert_eq!(vec_st.pending_count, Some(2));
    assert_eq!(vec_st.tombstone_ratio, Some(0.0));
    let rank_st = idx_before.iter().find(|s| s.name == "pagerank").unwrap();
    assert!(rank_st.rank_residual_l1.unwrap() > 0.0);

    // Flush drains HNSW pending queue and converges PageRank cleanly.
    db.flush().unwrap();
    let st_after = db.stats().unwrap();
    assert_eq!(st_after.hnsw_pending_count, 0);
    assert_eq!(st_after.rank_residual_l1, 0.0);

    // Destroy a and churn b's unrelated note. Its embedding stays live and freed pages may be reused.
    db.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("a".into()) }]).unwrap();
    for i in 0..8 {
        db.execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("b".into()),
            fields: vec![("note".into(), CanonicalValue::String(format!("beta-rev-{i}")))],
        }])
        .unwrap();
    }
    let st_churn = db.stats().unwrap();
    assert!((st_churn.hnsw_tombstone_ratio - 0.5).abs() < 1e-6);
    let free = st_churn.freelist_pages.expect("writable database reports reusable pages");
    assert!(free <= st_churn.map_size_bytes / st_churn.page_size_bytes);
    // Editing the declared vector source field (`title`) MUST retire `b`'s stale embedding!
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("b".into()),
        fields: vec![("title".into(), CanonicalValue::String("beta-edited-title".into()))],
    }])
    .unwrap();
    let st_retired = db.stats().unwrap();
    assert!((st_retired.hnsw_tombstone_ratio - 1.0).abs() < 1e-6);
    assert!(db.check(None).unwrap().is_clean());
    db.close().unwrap();
}

#[test]
fn strict_group_commit_coalesces_concurrent_writers_with_savepoint_and_hook_isolation() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};

    let tmp = tempdir().unwrap();
    let db_dir = tmp.path().join("strict_gc_db");

    let mut fields = BTreeMap::new();
    fields.insert("code".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    fields.insert("payload".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "uniq_code".into(),
        IndexDefinition::Value {
            fields: vec!["code".into()],
            unique: true,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    let mut types = BTreeMap::new();
    types.insert("Item".into(), TypeDefinition { fields, indexes, ..Default::default() });
    let mut bulk_fields = BTreeMap::new();
    bulk_fields.insert("payload".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    types.insert("Bulk".into(), TypeDefinition { fields: bulk_fields, indexes: BTreeMap::new(), ..Default::default() });
    let schema = Schema { dollar_schema: None, types, relations: BTreeMap::new() };

    let db = Arc::new(
        Database::open(
            &db_dir,
            OpenOptions {
                build_policy: BuildPolicy::EagerInSchemaChange,
                // Small initial map forces at least one MapFull auto-grow during concurrent coalesced commits!
                ..Default::default()
            },
        )
        .unwrap(),
    );
    db.set_schema(&schema).unwrap();

    // Seed one conflicting code so failing batches deterministically hit UniqueViolation on their 2nd op!
    db.execute_batch(&[WireOp::Create {
        type_name: "Item".into(),
        external_id: Some("seed-conflict".into()),
        fields: vec![("code".into(), CanonicalValue::String("taken-code".into()))],
    }])
    .unwrap();

    // Register a Rust beforeCommit hook:
    // - Rejects any batch creating `code == "hook-reject"`
    // - Cascades a companion entity `cascaded-<suffix>` for `code` starting with `"cascade-"`
    // - Counts exact invocations (verifies no silent re-run on MapFull!)
    let hook_runs_for_cascade = Arc::new(AtomicUsize::new(0));
    let hook_runs_clone = Arc::clone(&hook_runs_for_cascade);
    let compiled = db.schema().unwrap();
    let item_td = compiled.type_by_name("Item").unwrap();
    let item_tid = item_td.id;
    let code_fid = item_td.field_by_name("code").unwrap().id;
    let mut wants = elmdb::TypeMask::empty();
    wants.insert(item_tid);
    db.register_before_commit(elmdb::BeforeCommitHook {
        wants,
        callback: Arc::new(move |ctx| {
            let mut extra = Vec::new();
            for d in ctx.entity_deltas() {
                if let Some(after) = d.after.as_ref()
                    && let Some(CanonicalValue::String(code)) = after.fields.get(&code_fid)
                {
                    if code == "hook-reject" {
                        return Err(elmdb_wire::ElmdbError::new(ErrorCode::InvalidArgument, "hook rejected item"));
                    }
                    if let Some(suffix) = code.strip_prefix("cascade-") {
                        hook_runs_clone.fetch_add(1, Ordering::SeqCst);
                        extra.push(WireOp::Create {
                            type_name: "Item".into(),
                            external_id: Some(format!("cascaded-{suffix}")),
                            fields: vec![("code".into(), CanonicalValue::String(format!("cascaded-code-{suffix}")))],
                        });
                    }
                }
            }
            if !extra.is_empty() {
                ctx.exec_batch(&extra)?;
            }
            Ok(())
        }),
    })
    .unwrap();

    // Single-threaded Strict hook batch clears `ACTIVE_TXNS` immediately on exit (`CoalescedHookSlotGuard::drop`).
    db.execute_batch(&[WireOp::Create {
        type_name: "Item".into(),
        external_id: Some("hook-slot-check".into()),
        fields: vec![("code".into(), CanonicalValue::String("slot-check-code".into()))],
    }])
    .unwrap();
    assert_eq!(db.pending_commit_seq(), None, "CoalescedHookSlotGuard must clear ACTIVE_TXNS on drop");
    db.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("hook-slot-check".into()) }]).unwrap();

    let initial_map_size = db.stats().unwrap().map_size_bytes;
    let make_incompressible = |seed: u64, len: usize| -> String {
        let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
        let mut s = String::with_capacity(len);
        for _ in 0..len {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            // Printable ASCII range `0x21..=0x7E` (94 symbols -> ~6.55 bits/byte entropy, incompressible by zstd!)
            s.push((0x21u8 + ((x as u8) % 94)) as char);
        }
        s
    };

    // Phase A (hookless `Bulk` type): 8 concurrent Strict writers push >600 KiB of incompressible
    // payloads into a 512 KiB map with ZERO caller retry loops! `execute_coalesced_strict_batches`
    // MUST catch `MDB_MAP_FULL` on `batch_res`, grow the map, and retry all non-hook batches internally
    // (kills `replace match guard err.is_map_full() with false` at db.rs:1017!).
    {
        let bulk_threads = 8usize;
        let bulk_barrier = Arc::new(Barrier::new(bulk_threads));
        let mut bulk_handles = Vec::with_capacity(bulk_threads);
        for t in 0..bulk_threads {
            let db = Arc::clone(&db);
            let b = Arc::clone(&bulk_barrier);
            let p1 = make_incompressible(0xB01C_0000 ^ (t as u64), 48 * 1024);
            let p2 = make_incompressible(0xB01C_1000 ^ (t as u64), 48 * 1024);
            bulk_handles.push(std::thread::spawn(move || {
                b.wait();
                db.execute_batch(&[
                    WireOp::Create {
                        type_name: "Bulk".into(),
                        external_id: Some(format!("bulk-{t}-a")),
                        fields: vec![("payload".into(), CanonicalValue::String(p1))],
                    },
                    WireOp::Create {
                        type_name: "Bulk".into(),
                        external_id: Some(format!("bulk-{t}-b")),
                        fields: vec![("payload".into(), CanonicalValue::String(p2))],
                    },
                ])
                .expect("hookless coalesced strict batch must auto-grow internally without surfacing StorageFull");
            }));
        }
        for h in bulk_handles {
            h.join().unwrap();
        }
        assert!(
            db.stats().unwrap().map_size_bytes > initial_map_size,
            "hookless coalesced strict payloads must trigger real MapFull auto-grow"
        );
    }

    let threads = 16usize;
    let rounds = 4usize;
    let barrier = Arc::new(Barrier::new(threads));
    let storage_full_retries = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::with_capacity(threads);

    for t in 0..threads {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        let retries = Arc::clone(&storage_full_retries);
        handles.push(std::thread::spawn(move || {
            let mut committed = 0usize;
            for r in 0..rounds {
                let payload = make_incompressible(((t as u64 + 1) << 16) ^ (r as u64 + 1), 32 * 1024);
                barrier.wait();
                if t % 4 == 1 && r == 1 {
                    // Two-op batch whose 2nd op violates unique index: its 1st op MUST roll back cleanly
                    // via nested savepoint without affecting sibling threads in the same coalesced commit!
                    loop {
                        let res = db.execute_batch(&[
                            WireOp::Create {
                                type_name: "Item".into(),
                                external_id: Some(format!("rolled-back-{t}-{r}")),
                                fields: vec![("code".into(), CanonicalValue::String(format!("rb-{t}-{r}")))],
                            },
                            WireOp::Create {
                                type_name: "Item".into(),
                                external_id: Some(format!("dup-{t}-{r}")),
                                fields: vec![("code".into(), CanonicalValue::String("taken-code".into()))],
                            },
                        ]);
                        match res {
                            Err(e) if e.code == ErrorCode::StorageFull => continue,
                            Err(e) => {
                                assert_eq!(e.code, ErrorCode::UniqueViolation);
                                break;
                            }
                            Ok(_) => panic!("duplicate code batch unexpectedly succeeded"),
                        }
                    }
                } else if t % 4 == 2 && r == 2 {
                    // Batch rejected by beforeCommit hook: MUST roll back cleanly without affecting siblings!
                    loop {
                        let res = db.execute_batch(&[WireOp::Create {
                            type_name: "Item".into(),
                            external_id: Some(format!("hook-aborted-{t}-{r}")),
                            fields: vec![("code".into(), CanonicalValue::String("hook-reject".into()))],
                        }]);
                        match res {
                            Err(e) if e.code == ErrorCode::StorageFull => continue,
                            Err(e) => {
                                assert_eq!(e.code, ErrorCode::InvalidArgument);
                                break;
                            }
                            Ok(_) => panic!("hook-rejected batch unexpectedly succeeded"),
                        }
                    }
                } else if t % 4 == 3 && r == 0 {
                    // Batch triggering a beforeCommit hook cascade!
                    loop {
                        let res = db.execute_batch(&[WireOp::Create {
                            type_name: "Item".into(),
                            external_id: Some(format!("ok-{t}-{r}")),
                            fields: vec![
                                ("code".into(), CanonicalValue::String(format!("cascade-{t}-{r}"))),
                                ("payload".into(), CanonicalValue::String(payload.clone())),
                            ],
                        }]);
                        match res {
                            Ok(o) => {
                                assert_eq!(o.created_ids.len(), 1);
                                committed += 2; // primary + cascaded entity
                                break;
                            }
                            Err(e) if e.code == ErrorCode::StorageFull => {
                                retries.fetch_add(1, Ordering::SeqCst);
                            }
                            Err(e) => panic!("unexpected error on cascade batch: {e:?}"),
                        }
                    }
                } else {
                    loop {
                        let res = db.execute_batch(&[WireOp::Create {
                            type_name: "Item".into(),
                            external_id: Some(format!("ok-{t}-{r}")),
                            fields: vec![
                                ("code".into(), CanonicalValue::String(format!("ok-code-{t}-{r}"))),
                                ("payload".into(), CanonicalValue::String(payload.clone())),
                            ],
                        }]);
                        match res {
                            Ok(o) => {
                                assert_eq!(o.created_ids.len(), 1);
                                committed += 1;
                                break;
                            }
                            Err(e) if e.code == ErrorCode::StorageFull => continue,
                            Err(e) => panic!("unexpected error on normal batch: {e:?}"),
                        }
                    }
                }
            }
            committed
        }));
    }

    let mut expected_created = 1usize; // seed-conflict
    for h in handles {
        expected_created += h.join().unwrap();
    }

    assert!(
        db.stats().unwrap().map_size_bytes > initial_map_size,
        "incompressible coalesced strict payloads must trigger real MapFull auto-grow"
    );

    // 4 threads (t = 3, 7, 11, 15) triggered cascade once on r = 0.
    // Hook must run at most once per explicit call (never silently re-run inside execute_batch on MapFull!).
    assert_eq!(hook_runs_for_cascade.load(Ordering::SeqCst), 4 + storage_full_retries.load(Ordering::SeqCst));
    for t in [3usize, 7, 11, 15] {
        assert!(db.get_row(&format!("cascaded-{t}-0")).unwrap().is_some(), "cascaded entity must exist");
    }
    assert!(db.check(None).unwrap().is_clean());

    let count_spec: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item" },
        "terminal": { "kind": "count" }
    }))
    .unwrap();
    let total = match db.execute_query_spec(&count_spec, ExecBudgets::default()).unwrap().body {
        elmdb::protocol::QueryAnswerBody::Count { count } => count as usize,
        other => panic!("expected Count, got {other:?}"),
    };
    assert_eq!(total, expected_created);

    // Rolled-back and hook-aborted entities must NOT exist!
    for t in [1usize, 5, 9, 13] {
        assert!(db.get_row(&format!("rolled-back-{t}-1")).unwrap().is_none());
    }
    for t in [2usize, 6, 10, 14] {
        assert!(db.get_row(&format!("hook-aborted-{t}-2")).unwrap().is_none());
    }

    // Close and reopen to verify every single coalesced commit survived durably!
    db.close().unwrap();
    drop(db);
    let reopened =
        Database::open(&db_dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
            .unwrap();
    let total_after_reopen = match reopened.execute_query_spec(&count_spec, ExecBudgets::default()).unwrap().body {
        elmdb::protocol::QueryAnswerBody::Count { count } => count as usize,
        other => panic!("expected Count, got {other:?}"),
    };
    assert_eq!(total_after_reopen, expected_created);
    assert!(reopened.check(None).unwrap().is_clean());
    reopened.close().unwrap();

    // P1-1 & HookCycleLimit regression on coalesced strict path:
    // Re-entering `&Database` inside a Rust beforeCommit hook during a coalesced strict commit
    // MUST return InvalidArgument (zero self-deadlock) and expose `pending_commit_seq() == Some(_)`,
    // and an infinite cascade MUST fail closed with `HookCycleLimit` without harming sibling batches!
    let tmp2 = tempdir().unwrap();
    let db2 = Arc::new(
        Database::open(
            tmp2.path(),
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap(),
    );
    db2.set_schema(&schema).unwrap();
    let db2_hook = Arc::clone(&db2);
    let c2 = db2.schema().unwrap();
    let td2 = c2.type_by_name("Item").unwrap();
    let code_fid2 = td2.field_by_name("code").unwrap().id;
    let mut wants2 = elmdb::TypeMask::empty();
    wants2.insert(td2.id);
    let reenter_checked = Arc::new(AtomicUsize::new(0));
    let reenter_checked_c = Arc::clone(&reenter_checked);
    db2.register_before_commit(elmdb::BeforeCommitHook {
        wants: wants2,
        callback: Arc::new(move |ctx| {
            // Re-entering `&Database` must fail cleanly with InvalidArgument (never deadlock!),
            // and `pending_commit_seq()` must match the active transaction!
            assert_eq!(db2_hook.get_row("any").unwrap_err().code, ErrorCode::InvalidArgument);
            assert_eq!(
                db2_hook
                    .execute_batch(&[WireOp::Create {
                        type_name: "Item".into(),
                        external_id: Some("nested".into()),
                        fields: vec![("code".into(), CanonicalValue::String("nested".into()))],
                    }])
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument
            );
            assert!(db2_hook.pending_commit_seq().is_some());
            reenter_checked_c.fetch_add(1, Ordering::SeqCst);

            let mut cycle_ops = Vec::new();
            for d in ctx.entity_deltas() {
                if let Some(after) = d.after.as_ref()
                    && let Some(CanonicalValue::String(code)) = after.fields.get(&code_fid2)
                    && code.starts_with("cycle-")
                {
                    cycle_ops.push(WireOp::Create {
                        type_name: "Item".into(),
                        external_id: None,
                        fields: vec![("code".into(), CanonicalValue::String(format!("{code}-next")))],
                    });
                }
            }
            if !cycle_ops.is_empty() {
                ctx.exec_batch(&cycle_ops)?;
            }
            Ok(())
        }),
    })
    .unwrap();

    let b2 = Arc::new(Barrier::new(8));
    let mut h2 = Vec::new();
    for t in 0..8usize {
        let db2 = Arc::clone(&db2);
        let b2 = Arc::clone(&b2);
        h2.push(std::thread::spawn(move || {
            b2.wait();
            if t == 3 {
                let err = db2
                    .execute_batch(&[WireOp::Create {
                        type_name: "Item".into(),
                        external_id: Some("cycle-root".into()),
                        fields: vec![("code".into(), CanonicalValue::String("cycle-0".into()))],
                    }])
                    .unwrap_err();
                assert_eq!(err.code, ErrorCode::HookCycleLimit);
            } else {
                db2.execute_batch(&[WireOp::Create {
                    type_name: "Item".into(),
                    external_id: Some(format!("safe-{t}")),
                    fields: vec![("code".into(), CanonicalValue::String(format!("safe-code-{t}")))],
                }])
                .unwrap();
            }
        }));
    }
    for h in h2 {
        h.join().unwrap();
    }
    assert!(reenter_checked.load(Ordering::SeqCst) >= 7);
    assert!(db2.get_row("cycle-root").unwrap().is_none());
    for t in [0usize, 1, 2, 4, 5, 6, 7] {
        assert!(db2.get_row(&format!("safe-{t}")).unwrap().is_some());
    }
    assert!(db2.check(None).unwrap().is_clean());
    db2.close().unwrap();
}

#[test]
fn stack2_unified_resolve_field_oracle_and_lossless_dump_load_entity_keys_hwm_archived_and_neg_zero() {
    use elmdb::protocol::{ProtocolOnDelete, QueryAnswerBody, json_to_canonical};

    // 1. `-0.0` in `json_to_canonical` normalizes to `+0.0`.
    let neg_zero_json: serde_json::Value = serde_json::from_str("-0.0").unwrap();
    let cv_zero = json_to_canonical(&neg_zero_json).unwrap();
    match cv_zero {
        CanonicalValue::Float(f) => assert_eq!(f.to_bits(), 0.0f64.to_bits(), "-0.0 must normalize to +0.0"),
        other => panic!("expected Float(0.0), got {other:?}"),
    }

    // 2. Legacy v2 LMDB directory is refused with WrongFormat in both read-write and read-only modes!
    let foreign_dir = tempfile::tempdir().unwrap();
    std::fs::write(foreign_dir.path().join("data.mdb"), b"legacy-lmdb-data").unwrap();
    for read_only in [false, true] {
        let err = Database::open(foreign_dir.path(), OpenOptions { read_only, ..Default::default() })
            .err()
            .expect("legacy v2 LMDB env must be refused");
        assert_eq!(err.code, ErrorCode::WrongFormat);
    }

    // 3. Three-tier field resolution + 128-byte retired field + archived type per-field `archived: true`
    //    preservation + exact `EntityKey` gap & `SEQ_ENTITY_KEY` HWM preservation in `dump -> load`!
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();

    let long_fname = "f".repeat(elmdb_engine::MAX_DECLARED_NAME_LEN); // 128 bytes -> retired name > 128 bytes!
    let mk_schema = |declare_x: bool, x_is_int: bool, include_arch_type: bool, arch_type_has_b: bool| {
        let mut types = BTreeMap::new();
        let mut f = BTreeMap::new();
        f.insert("title".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        f.insert(
            "peer".into(),
            FieldDefinition {
                kind: FieldSpec::Ref { to: vec!["Doc".into()], on_delete: ProtocolOnDelete::AllowDangling },
                optional: true,
                nullable: true,
            },
        );
        if declare_x {
            f.insert(
                long_fname.clone(),
                FieldDefinition {
                    kind: if x_is_int { FieldSpec::Integer } else { FieldSpec::String },
                    optional: true,
                    nullable: false,
                },
            );
        }
        types.insert(
            "Doc".into(),
            TypeDefinition {
                additional_fields: true,
                short_code: None,
                change_order: false,
                declared_by: None,
                fields: f,
                indexes: BTreeMap::new(),
            },
        );
        if include_arch_type {
            let mut af = BTreeMap::new();
            af.insert("a".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: false });
            if arch_type_has_b {
                af.insert("b".into(), FieldDefinition { kind: FieldSpec::Integer, optional: true, nullable: false });
            }
            types.insert(
                "OldType".into(),
                TypeDefinition {
                    additional_fields: false,
                    short_code: None,
                    change_order: false,
                    declared_by: None,
                    fields: af,
                    indexes: BTreeMap::new(),
                },
            );
        }
        Schema { dollar_schema: None, types, relations: BTreeMap::new() }
    };

    // Start with OldType(a, b) active, then archive `OldType.b`, then archive `OldType` itself!
    db.set_schema(&mk_schema(false, false, true, true)).unwrap();
    db.execute_batch(&[
        WireOp::Create {
            type_name: "OldType".into(),
            external_id: Some("old-1".into()),
            fields: vec![
                ("a".into(), CanonicalValue::String("alive-before-archive".into())),
                ("b".into(), CanonicalValue::Int(77)),
            ],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d-gap-1".into()),
            fields: vec![("title".into(), CanonicalValue::String("will-delete".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d-target".into()),
            fields: vec![("title".into(), CanonicalValue::String("target".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d-main".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("main".into())),
                ("peer".into(), CanonicalValue::String("d-target".into())),
                ("extra_only".into(), CanonicalValue::String("keep-me".into())),
                (long_fname.clone(), CanonicalValue::String("from-extra".into())),
            ],
        },
    ])
    .unwrap();
    // Create a gap in EntityKeys AND a genuine DanglingRef whose ext_id ("d-target") is later reused!
    db.execute_batch(&[
        WireOp::Destroy { target: EntityTarget::ExternalId("d-gap-1".into()) },
        WireOp::Destroy { target: EntityTarget::ExternalId("d-target".into()) },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d-target".into()),
            fields: vec![("title".into(), CanonicalValue::String("reused-live".into()))],
        },
    ])
    .unwrap();

    // Archive OldType.b first, then archive OldType!
    db.set_schema(&mk_schema(true, false, true, false)).unwrap();
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("d-main".into()),
        fields: vec![(long_fname.clone(), CanonicalValue::String("declared-str".into()))],
    }])
    .unwrap();
    // Archive long_fname (String), then revive long_fname as Integer -> retires 128-byte field to >128-byte `__archived_*`!
    db.set_schema(&mk_schema(false, false, false, false)).unwrap();
    db.set_schema(&mk_schema(true, true, false, false)).unwrap();
    db.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("d-main".into()),
        fields: vec![(long_fname.clone(), CanonicalValue::Int(999))],
    }])
    .unwrap();

    let verify_three_surfaces = |d: &Database| {
        let got = d.get_row("d-main").unwrap().expect("d-main");
        let q = d
            .execute_query_spec(
                &QuerySpec {
                    source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                    steps: vec![],
                    terminal: Some(QueryTerminal::Rows { fields: None, preview_fields: Default::default() }),
                    explain: false,
                },
                ExecBudgets::default(),
            )
            .unwrap();
        let QueryAnswerBody::Rows { rows } = q.body else { panic!("expected Rows") };
        let q_main = rows.iter().find(|r| r.id == "d-main").expect("d-main in query rows");
        assert_eq!(q_main.fields.get("extra_only"), Some(&serde_json::json!("keep-me")));
        assert_eq!(q_main.fields.get(&long_fname), Some(&serde_json::json!(999)));
        // Projected `Rows { fields: Some(...) }` MUST exclude undeclared `extra` fields!
        let q_proj = d
            .execute_query_spec(
                &QuerySpec {
                    source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                    steps: vec![],
                    terminal: Some(QueryTerminal::Rows {
                        fields: Some(vec!["title".into()]),
                        preview_fields: Default::default(),
                    }),
                    explain: false,
                },
                ExecBudgets::default(),
            )
            .unwrap();
        let QueryAnswerBody::Rows { rows: proj_rows } = q_proj.body else { panic!("expected Rows") };
        let qp_main = proj_rows.iter().find(|r| r.id == "d-main").expect("d-main in projected rows");
        assert_eq!(qp_main.fields.get("title"), Some(&serde_json::json!("main")));
        assert!(!qp_main.fields.contains_key("extra_only"), "projected Rows must exclude extra fields");
        assert_eq!(d.get_field("d-main", "extra_only").unwrap(), Some(CanonicalValue::String("keep-me".into())));
        assert_eq!(d.get_field("d-main", &long_fname).unwrap(), Some(CanonicalValue::Int(999)));
        assert_eq!(got.fields.get("extra_only"), Some(&CanonicalValue::String("keep-me".into())));
        assert_eq!(got.fields.get(&long_fname), Some(&CanonicalValue::Int(999)));
        assert_eq!(got.fields.get("peer"), Some(&CanonicalValue::String("d-target".into())));
        // Tightening `peer` to Restrict MUST fail with ValidationFailed, proving `d-main.peer` is STILL a
        // `DanglingRef("d-target")` and did NOT falsely re-bind to the newly created live `"d-target"`!
        let mut strict_peer = mk_schema(true, true, false, false);
        strict_peer.types.get_mut("Doc").unwrap().fields.get_mut("peer").unwrap().kind =
            FieldSpec::Ref { to: vec!["Doc".into()], on_delete: ProtocolOnDelete::Restrict };
        assert_eq!(d.set_schema(&strict_peer).unwrap_err().code, ErrorCode::ValidationFailed);
    };
    verify_three_surfaces(&db);

    let main_key_before = db.get_row("d-main").unwrap().unwrap().key;
    let target_key_before = db.get_row("d-target").unwrap().unwrap().key;

    // Dump -> Load!
    let dump_path = dir.path().parent().unwrap().join(format!("stack2-dump-{}.json", std::process::id()));
    let loaded_dir = tempfile::tempdir().unwrap();
    let loaded_target = loaded_dir.path().join("loaded-db");
    elmdb::dump::dump(&db, &dump_path).unwrap();
    elmdb::dump::load(&dump_path, &loaded_target).unwrap();
    let _ = std::fs::remove_file(&dump_path);

    let loaded = Database::open(&loaded_target, OpenOptions::default()).unwrap();
    verify_three_surfaces(&loaded);
    assert_eq!(loaded.get_row("d-main").unwrap().unwrap().key, main_key_before);
    assert_eq!(loaded.get_row("d-target").unwrap().unwrap().key, target_key_before);
    let loaded_schema = loaded.schema().unwrap();
    let old_td = loaded_schema.type_by_name_any("OldType").expect("OldType archived preserved");
    assert!(old_td.archived);
    assert!(!old_td.fields().iter().find(|f| f.name == "a").unwrap().archived);
    assert!(old_td.fields().iter().find(|f| f.name == "b").unwrap().archived);
    let doc_td = loaded_schema.type_by_name("Doc").unwrap();
    assert!(doc_td.fields().iter().any(|f| f.archived && f.name.starts_with("__archived_") && f.name.len() > 128));
    let post_auto = loaded
        .execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: None,
            fields: vec![("title".into(), CanonicalValue::String("after-load".into()))],
        }])
        .unwrap();
    let post_row = loaded.get_row(&post_auto.created_ids[0]).unwrap().unwrap();
    assert!(post_row.key.0 > target_key_before.0);

    // 4. Randomized map-of-maps differential oracle across 60 steps of schema evolution + extra/declared/archived writes:
    //    `db.get_row()`, `db.get_field()`, and `db.query(Rows)` MUST agree 100% on every row and field at every step!
    let oracle_dir = tempfile::tempdir().unwrap();
    let odb = Database::open(oracle_dir.path(), OpenOptions::default()).unwrap();
    let fnames = ["alpha", "beta", "gamma"];
    let mut active_set = [false, false, false];
    let apply_oracle_schema = |db: &Database, active: &[bool; 3]| {
        let mut fields = BTreeMap::new();
        fields.insert("k".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        for (i, &is_act) in active.iter().enumerate() {
            if is_act {
                fields.insert(
                    fnames[i].into(),
                    FieldDefinition { kind: FieldSpec::String, optional: true, nullable: false },
                );
            }
        }
        let mut types = BTreeMap::new();
        types.insert(
            "Rec".into(),
            TypeDefinition {
                additional_fields: true,
                short_code: None,
                change_order: false,
                declared_by: None,
                fields,
                indexes: BTreeMap::new(),
            },
        );
        db.set_schema(&Schema { dollar_schema: None, types, relations: BTreeMap::new() }).unwrap();
    };
    apply_oracle_schema(&odb, &active_set);
    for r in 0..4 {
        odb.execute_batch(&[WireOp::Create {
            type_name: "Rec".into(),
            external_id: Some(format!("r{r}")),
            fields: vec![("k".into(), CanonicalValue::String(format!("k{r}")))],
        }])
        .unwrap();
    }
    let mut rng = 0x5A17_9E37_79B9_7F4Au64;
    let mut next_u64 = || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    for step in 0..60u64 {
        let action = next_u64() % 4;
        let row_id = format!("r{}", next_u64() % 4);
        let fi = (next_u64() % 3) as usize;
        let fname = fnames[fi];
        match action {
            0 => {
                // Toggle schema declaration of `fname` (declare <-> archive)
                active_set[fi] = !active_set[fi];
                apply_oracle_schema(&odb, &active_set);
            }
            1 | 2 => {
                // Patch `fname`
                odb.execute_batch(&[WireOp::Patch {
                    target: EntityTarget::ExternalId(row_id),
                    fields: vec![(fname.into(), CanonicalValue::String(format!("v{step}")))],
                }])
                .unwrap();
            }
            _ => {
                // Unset `fname`
                odb.execute_batch(&[WireOp::Unset {
                    target: EntityTarget::ExternalId(row_id),
                    fields: vec![fname.into()],
                }])
                .unwrap();
            }
        }
        // Assert all 3 read surfaces (`get_row`, `get_field`, `query(Rows)`) agree 100% on every row & field!
        let q = odb
            .execute_query_spec(
                &QuerySpec {
                    source: QuerySource::Type { type_name: "Rec".into(), include_trashed: false },
                    steps: vec![],
                    terminal: Some(QueryTerminal::Rows { fields: None, preview_fields: Default::default() }),
                    explain: false,
                },
                ExecBudgets::default(),
            )
            .unwrap();
        let QueryAnswerBody::Rows { rows } = q.body else { panic!("Rows") };
        assert_eq!(rows.len(), 4);
        for r in 0..4 {
            let id = format!("r{r}");
            let got = odb.get_row(&id).unwrap().unwrap();
            let qrow = rows.iter().find(|qr| qr.id == id).unwrap();
            for &fnm in &fnames {
                let gf = odb.get_field(&id, fnm).unwrap();
                let gr = got.fields.get(fnm).cloned();
                let qr = qrow.fields.get(fnm).and_then(|v| v.as_str()).map(|s| CanonicalValue::String(s.to_owned()));
                assert_eq!(gf, gr, "step={step} id={id} field={fnm}: get_field vs get_row");
                assert_eq!(qr, gr, "step={step} id={id} field={fnm}: query(Rows) vs get_row");
            }
        }
    }

    // 5. `RelKey` gap + `next_rel_key` HWM preservation + `archived_type_fields`-only dump/load
    //    (no active-type retired fields, ONLY an archived type with an archived field!).
    let rel_dir = tempfile::tempdir().unwrap();
    let rdb = Database::open(rel_dir.path(), OpenOptions::default()).unwrap();
    let mk_rel_schema = |include_ghost: bool, include_ghost_b: bool| {
        let mut types = BTreeMap::new();
        types.insert(
            "Node".into(),
            TypeDefinition {
                additional_fields: false,
                short_code: None,
                change_order: false,
                declared_by: None,
                fields: BTreeMap::from([(
                    "name".into(),
                    FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false },
                )]),
                indexes: BTreeMap::new(),
            },
        );
        if include_ghost {
            let mut gfields = BTreeMap::new();
            gfields.insert("a".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
            if include_ghost_b {
                gfields
                    .insert("b".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: false });
            }
            types.insert(
                "Ghost".into(),
                TypeDefinition {
                    additional_fields: false,
                    short_code: None,
                    change_order: false,
                    declared_by: None,
                    fields: gfields,
                    indexes: BTreeMap::new(),
                },
            );
        }
        let mut relations = BTreeMap::new();
        relations.insert(
            "edge".into(),
            RelationDefinition {
                endpoints: vec![RelationEndpoint { source: "Node".into(), target: "Node".into() }],
                ..Default::default()
            },
        );
        Schema { dollar_schema: None, types, relations }
    };
    rdb.set_schema(&mk_rel_schema(true, true)).unwrap();
    // Archive Ghost.b first, then archive Ghost itself (Node has zero retired fields!).
    rdb.set_schema(&mk_rel_schema(true, false)).unwrap();
    rdb.set_schema(&mk_rel_schema(false, false)).unwrap();

    rdb.execute_batch(&[
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("n1".into()),
            fields: vec![("name".into(), CanonicalValue::String("one".into()))],
        },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("n2".into()),
            fields: vec![("name".into(), CanonicalValue::String("two".into()))],
        },
        WireOp::Link {
            rel_kind: "edge".into(),
            source: EntityTarget::ExternalId("n1".into()),
            target: EntityTarget::ExternalId("n2".into()),
            weight: None,
            info: None,
        },
        WireOp::Link {
            rel_kind: "edge".into(),
            source: EntityTarget::ExternalId("n2".into()),
            target: EntityTarget::ExternalId("n1".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();
    // Delete edge #2 to create a gap below `next_rel_key == 2`!
    rdb.execute_batch(&[WireOp::Unlink {
        rel_kind: Some("edge".into()),
        source: EntityTarget::ExternalId("n2".into()),
        target: Some(EntityTarget::ExternalId("n1".into())),
    }])
    .unwrap();

    let rel_dump = rel_dir.path().parent().unwrap().join(format!("stack2-rel-dump-{}.json", std::process::id()));
    let rel_loaded_dir = tempfile::tempdir().unwrap();
    let rel_loaded_target = rel_loaded_dir.path().join("loaded");
    elmdb::dump::dump(&rdb, &rel_dump).unwrap();
    elmdb::dump::load(&rel_dump, &rel_loaded_target).unwrap();
    let _ = std::fs::remove_file(&rel_dump);

    let rloaded = Database::open(&rel_loaded_target, OpenOptions::default()).unwrap();
    let rs = rloaded.schema().unwrap();
    let ghost_td = rs.type_by_name_any("Ghost").expect("Ghost preserved");
    assert!(ghost_td.archived);
    assert!(!ghost_td.fields().iter().find(|f| f.name == "a").unwrap().archived);
    assert!(ghost_td.fields().iter().find(|f| f.name == "b").unwrap().archived);
    // Next Link after load MUST allocate RelKey >= 3 (strictly above preserved HWM 2)!
    rloaded
        .execute_batch(&[WireOp::Link {
            rel_kind: "edge".into(),
            source: EntityTarget::ExternalId("n2".into()),
            target: EntityTarget::ExternalId("n1".into()),
            weight: None,
            info: None,
        }])
        .unwrap();
    let rel_dump2 = rel_dir.path().parent().unwrap().join(format!("stack2-rel-dump2-{}.json", std::process::id()));
    elmdb::dump::dump(&rloaded, &rel_dump2).unwrap();
    let dump_json: serde_json::Value = serde_json::from_slice(&std::fs::read(&rel_dump2).unwrap()).unwrap();
    let _ = std::fs::remove_file(&rel_dump2);
    assert!(dump_json["nextRelKey"].as_u64().unwrap() >= 3);
    let new_edge = dump_json["relations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["sourceId"] == "n2" && r["targetId"] == "n1")
        .expect("new edge present");
    let new_rel_key = new_edge["key"].as_u64().unwrap();
    assert!(new_rel_key >= 3, "loaded next_rel_key HWM must advance past deleted RelKey 2, got {new_rel_key}");
}

#[test]
fn stack3_opaque_cursor_pagination_oracle_icu_open_hnsw_and_primary_check_corruption() {
    use elmdb::protocol::{
        IndexDefinition, ProtocolCardinality, ProtocolOnDelete, QueryAnswerBody, QueryScore, QuerySource, QuerySpec,
        QueryStep, QueryTerminal, RelationDefinition, RelationEndpoint,
    };
    use elmdb_storage::{DbFlags, KvMut, KvStore, KvWrite};

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("title".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
    fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: true });
    fields.insert("ts".into(), FieldDefinition { kind: FieldSpec::Int64, optional: true, nullable: true });
    fields.insert(
        "parent".into(),
        FieldDefinition {
            kind: FieldSpec::Ref { to: vec!["Doc".into()], on_delete: ProtocolOnDelete::AllowDangling },
            optional: true,
            nullable: true,
        },
    );
    let mut indexes = BTreeMap::new();
    indexes.insert("fts".into(), IndexDefinition::Text { fields: vec![("title".into(), 2), ("body".into(), 1)] });
    indexes.insert(
        "ord_title".into(),
        IndexDefinition::Order { field: "title".into(), locale: "en".into(), store_ext_id: true },
    );
    indexes.insert(
        "by_title".into(),
        IndexDefinition::Value {
            fields: vec!["title".into()],
            unique: false,
            store_ext_id: true,
            include: vec![],
            preview_field: None,
        },
    );
    indexes.insert(
        "emb".into(),
        IndexDefinition::Vector { fields: vec!["title".into()], dims: 4, quantization: "sq8".into() },
    );
    indexes.insert("pr".into(), IndexDefinition::Rank { relations: vec!["links".into()], weighted: false });
    let mut types = BTreeMap::new();
    types.insert("Doc".into(), TypeDefinition { fields, indexes, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "links".into(),
        RelationDefinition {
            cardinality: ProtocolCardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RelationEndpoint { source: "Doc".into(), target: "Doc".into() }],
            declared_by: None,
        },
    );
    db.set_schema(&Schema { dollar_schema: None, types, relations }).unwrap();

    // Seed 24 docs with varied BM25F terms, prefixes, phrases, timestamps, links, and embeddings.
    let mut ops = Vec::new();
    for i in 0..24usize {
        let title = match i % 4 {
            0 => format!("rust engine query alpha {:02}", i),
            1 => format!("rust query beta {:02}", i),
            2 => format!("engine alpha gamma {:02}", i),
            _ => format!("rust engine alpha beta gamma {:02}", i),
        };
        let body = format!("search prefix{:02} rust engine doc {}", i, i % 5);
        let mut f = vec![
            ("title".into(), CanonicalValue::String(title)),
            ("body".into(), CanonicalValue::String(body)),
            ("ts".into(), CanonicalValue::Int(1_700_000_000_000 + (i as i64) * 3_600_000)),
        ];
        if i > 0 {
            f.push(("parent".into(), CanonicalValue::String(format!("d{:02}", i - 1))));
        }
        ops.push(WireOp::Create { type_name: "Doc".into(), external_id: Some(format!("d{i:02}")), fields: f });
    }
    for i in 0..23usize {
        ops.push(WireOp::Link {
            source: EntityTarget::ExternalId(format!("d{i:02}")),
            rel_kind: "links".into(),
            target: EntityTarget::ExternalId(format!("d{:02}", i + 1)),
            weight: None,
            info: None,
        });
    }
    db.execute_batch(&ops).unwrap();
    for i in 0..24usize {
        let angle = (i as f32) * 0.13;
        db.set_embeddings("emb", &format!("d{i:02}"), &[vec![angle.cos(), angle.sin(), 0.25, 0.1]]).unwrap();
    }
    db.flush().unwrap();

    // Helper: exhaustively page via `after_cursor` at `page_size` and prove ZERO duplicates & ZERO skips!
    let assert_cursor_paging_exact =
        |name: &str, base_steps: Vec<QueryStep>, by: &str, field: Option<&str>, dir_s: &str, locale: Option<&str>| {
            let mut full_steps = base_steps.clone();
            full_steps.push(QueryStep::OrderSlice {
                by: by.into(),
                field: field.map(str::to_owned),
                dir: dir_s.into(),
                locale: locale.map(str::to_owned),
                after_id: None,
                after_score: None,
                after_value: None,
                after_cursor: None,
                offset: None,
                limit: Some(100),
            });
            let full_ans = db
                .execute_query_spec(
                    &QuerySpec {
                        source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                        steps: full_steps,
                        terminal: Some(QueryTerminal::Ids),
                        explain: false,
                    },
                    ExecBudgets::default(),
                )
                .unwrap();
            let QueryAnswerBody::Ids { ids: expected_ids } = full_ans.body else { panic!("expected Ids") };
            assert!(expected_ids.len() >= 10, "{name}: expected >= 10 hits, got {}", expected_ids.len());

            for page_size in [1u64, 3, 7] {
                let mut collected = Vec::new();
                let mut cursor: Option<String> = None;
                loop {
                    let mut steps = base_steps.clone();
                    steps.push(QueryStep::OrderSlice {
                        by: by.into(),
                        field: field.map(str::to_owned),
                        dir: dir_s.into(),
                        locale: locale.map(str::to_owned),
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: cursor.clone(),
                        offset: None,
                        limit: Some(page_size),
                    });
                    let ans = db
                        .execute_query_spec(
                            &QuerySpec {
                                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                                steps,
                                terminal: Some(QueryTerminal::Ids),
                                explain: false,
                            },
                            ExecBudgets::default(),
                        )
                        .unwrap();
                    let QueryAnswerBody::Ids { ids } = ans.body else { panic!("expected Ids") };
                    if ids.is_empty() {
                        break;
                    }
                    collected.extend(ids);
                    assert!(
                        collected.len() <= expected_ids.len() + 1,
                        "{name} page_size={page_size}: infinite loop / duplicate rows detected"
                    );
                    cursor = ans.next_cursor;
                    if cursor.is_none() {
                        break;
                    }
                }
                assert_eq!(
                    collected, expected_ids,
                    "{name} page_size={page_size}: paged output diverged from full query"
                );
            }
        };

    // 1. [Blocker 6] Differential pagination oracle across ALL scoring & ordering modes!
    assert_cursor_paging_exact(
        "bm25f",
        vec![QueryStep::Score {
            spec: QueryScore::Bm25f {
                index: "fts".into(),
                query: "rust engine alpha beta gamma".into(),
                require_all: false,
                prefix: false,
                top_k: None,
                phrase: None,
            },
        }],
        "score",
        None,
        "desc",
        None,
    );
    assert_cursor_paging_exact(
        "bm25f_phrase",
        vec![QueryStep::Score {
            spec: QueryScore::Bm25f {
                index: "fts".into(),
                query: "rust engine".into(),
                require_all: true,
                prefix: false,
                top_k: None,
                phrase: Some(vec!["rust".into(), "engine".into()]),
            },
        }],
        "score",
        None,
        "desc",
        None,
    );
    assert_cursor_paging_exact(
        "bm25f_prefix",
        vec![QueryStep::Score {
            spec: QueryScore::Bm25f {
                index: "fts".into(),
                query: "prefix".into(),
                require_all: false,
                prefix: true,
                top_k: None,
                phrase: None,
            },
        }],
        "score",
        None,
        "desc",
        None,
    );
    assert_cursor_paging_exact(
        "vector_near",
        vec![QueryStep::Score {
            spec: QueryScore::VectorNear { index: "emb".into(), vector: vec![1.0, 0.0, 0.25, 0.1], top_k: 24 },
        }],
        "score",
        None,
        "desc",
        None,
    );
    assert_cursor_paging_exact(
        "rank",
        vec![QueryStep::Score { spec: QueryScore::RankIndex { index: "pr".into() } }],
        "score",
        None,
        "desc",
        None,
    );
    assert_cursor_paging_exact(
        "recency",
        vec![QueryStep::Score {
            spec: QueryScore::RecencyDecay {
                field: "ts".into(),
                now_ms: 1_700_100_000_000,
                half_life_ms: 86_400_000.0,
            },
        }],
        "score",
        None,
        "desc",
        None,
    );
    assert_cursor_paging_exact(
        "rrf_fusion",
        vec![QueryStep::Score {
            spec: QueryScore::Fuse {
                method: "rrf".into(),
                rrf_k: Some(60.0),
                inputs: vec![
                    (
                        QueryScore::Bm25f {
                            index: "fts".into(),
                            query: "rust engine".into(),
                            require_all: false,
                            prefix: false,
                            top_k: None,
                            phrase: None,
                        },
                        1.0,
                    ),
                    (QueryScore::RankIndex { index: "pr".into() }, 0.5),
                ],
            },
        }],
        "score",
        None,
        "desc",
        None,
    );
    assert_cursor_paging_exact(
        "linear_normalized_fusion",
        vec![QueryStep::Score {
            spec: QueryScore::Fuse {
                method: "linearNormalized".into(),
                rrf_k: None,
                inputs: vec![
                    (
                        QueryScore::Bm25f {
                            index: "fts".into(),
                            query: "rust engine".into(),
                            require_all: false,
                            prefix: false,
                            top_k: None,
                            phrase: None,
                        },
                        0.7,
                    ),
                    (QueryScore::VectorNear { index: "emb".into(), vector: vec![1.0, 0.0, 0.25, 0.1], top_k: 24 }, 0.3),
                ],
            },
        }],
        "score",
        None,
        "desc",
        None,
    );
    assert_cursor_paging_exact("icu_order_en", vec![], "field", Some("title"), "asc", Some("en"));

    // 2. Opaque cursor survives deletion of the cursor entity AND rejects plan mismatch & malformed strings!
    let bm25_step = QueryStep::Score {
        spec: QueryScore::Bm25f {
            index: "fts".into(),
            query: "rust engine alpha".into(),
            require_all: false,
            prefix: false,
            top_k: None,
            phrase: None,
        },
    };
    let page1 = db
        .execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                steps: vec![
                    bm25_step.clone(),
                    QueryStep::OrderSlice {
                        by: "score".into(),
                        field: None,
                        dir: "desc".into(),
                        locale: None,
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: None,
                        offset: None,
                        limit: Some(3),
                    },
                ],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            ExecBudgets::default(),
        )
        .unwrap();
    let QueryAnswerBody::Ids { ids: p1_ids } = page1.body else { panic!("expected page 1 Ids") };
    let p1_cursor = page1.next_cursor.expect("expected page 1 next_cursor");
    // Plan mismatch (different sort direction) MUST reject cursor with InvalidArgument!
    assert_eq!(
        db.execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                steps: vec![
                    bm25_step.clone(),
                    QueryStep::OrderSlice {
                        by: "score".into(),
                        field: None,
                        dir: "asc".into(),
                        locale: None,
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: Some(p1_cursor.clone()),
                        offset: None,
                        limit: Some(3),
                    },
                ],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            ExecBudgets::default(),
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidArgument
    );
    // Malformed cursor string MUST reject with InvalidArgument!
    assert_eq!(
        db.execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                steps: vec![QueryStep::OrderSlice {
                    by: "id".into(),
                    field: None,
                    dir: "asc".into(),
                    locale: None,
                    after_id: None,
                    after_score: None,
                    after_value: None,
                    after_cursor: Some("ec1:corrupted!".into()),
                    offset: None,
                    limit: Some(3),
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            ExecBudgets::default(),
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidArgument
    );
    // Trash the last entity of page 1 -> page 2 with `p1_cursor` STILL works cleanly!
    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId(p1_ids[2].clone()) }]).unwrap();
    let page2 = db
        .execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                steps: vec![
                    bm25_step,
                    QueryStep::OrderSlice {
                        by: "score".into(),
                        field: None,
                        dir: "desc".into(),
                        locale: None,
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: Some(p1_cursor),
                        offset: None,
                        limit: Some(3),
                    },
                ],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            ExecBudgets::default(),
        )
        .unwrap();
    let QueryAnswerBody::Ids { ids: p2_ids } = page2.body else { panic!("expected page 2 Ids") };
    assert!(!p2_ids.is_empty());
    assert!(!p2_ids.contains(&p1_ids[2]));

    // 3. Protocol boundary guards: FuzzyLabel maxDistance > 2, GraphPpr/Leiden iterations > 10_000, non-finite afterScore!
    assert_eq!(
        db.execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                steps: vec![QueryStep::Score {
                    spec: QueryScore::FuzzyLabel { field: "title".into(), query: "rust".into(), max_distance: 3 },
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            ExecBudgets::default(),
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        db.execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                steps: vec![QueryStep::GraphPpr {
                    rel_kinds: vec!["links".into()],
                    weighted: false,
                    seeds: vec![("d00".into(), 1.0)],
                    damping: 0.85,
                    iterations: 10_001,
                    tolerance: 1e-6,
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            ExecBudgets::default(),
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        db.execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                steps: vec![QueryStep::GraphLeiden {
                    rel_kinds: vec!["links".into()],
                    weighted: false,
                    resolution: 1.0,
                    seed: 1,
                    iterations: 10_001,
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            ExecBudgets::default(),
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        db.execute_query_spec(
            &QuerySpec {
                source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                steps: vec![QueryStep::OrderSlice {
                    by: "score".into(),
                    field: None,
                    dir: "desc".into(),
                    locale: None,
                    after_id: Some("d00".into()),
                    after_score: Some(f64::NAN),
                    after_value: None,
                    after_cursor: None,
                    offset: None,
                    limit: Some(5),
                }],
                terminal: Some(QueryTerminal::Ids),
                explain: false,
            },
            ExecBudgets::default(),
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidArgument
    );

    // 4. ICU collator stamp mismatch across `Database::open` (read-only & writable):
    //    Corrupt the Order index stamp directly in LMDB, reopen RO (must report "rebuilding", NOT "ready",
    //    and ICU order query succeeds via fallback), then reopen RW (auto-marks Rebuilding, writes succeed,
    //    flush() ping-pong rebuilds back to "ready" & check() clean!).
    let ord_slot = db.schema().unwrap().indexes.iter().find(|i| i.name == "ord_title").unwrap().tree_name();
    let emb_slot = db.schema().unwrap().indexes.iter().find(|i| i.name == "emb").unwrap().tree_name();
    db.close().unwrap();
    {
        let raw_store = elmdb_hardwood::HardwoodKvStore::open(dir.path(), false).unwrap();
        let mut wtxn = raw_store.begin_write().unwrap();
        let ord_db = wtxn.open_subdb(&ord_slot, DbFlags::DEFAULT).unwrap();
        wtxn.put(ord_db, &[0x00], &[0xCC; 32]).unwrap();
        wtxn.commit().unwrap();
        drop(raw_store);
    }
    // Reopen read-only: status MUST be "rebuilding", check() MUST report not clean, ICU query MUST succeed!
    {
        let ro_db = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
        let statuses = ro_db.index_status().unwrap();
        let ord_st = statuses.iter().find(|s| s.name == "ord_title").unwrap();
        assert_eq!(ord_st.state, "rebuilding", "RO handle must report 'rebuilding' on ICU stamp mismatch");
        assert!(!ro_db.check(Some("ord_title")).unwrap().is_clean());
        let q_ro = ro_db
            .execute_query_spec(
                &QuerySpec {
                    source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                    steps: vec![QueryStep::OrderSlice {
                        by: "field".into(),
                        field: Some("title".into()),
                        dir: "asc".into(),
                        locale: Some("en".into()),
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: None,
                        offset: None,
                        limit: Some(5),
                    }],
                    terminal: Some(QueryTerminal::Ids),
                    explain: false,
                },
                ExecBudgets::default(),
            )
            .unwrap();
        assert!(matches!(q_ro.body, QueryAnswerBody::Ids { ref ids } if ids.len() == 5));
        ro_db.close().unwrap();
    }
    // Reopen writable: open() MUST persist `BuildState::Rebuilding` into `dbs.meta` (not just derive in memory),
    // foreground writes SUCCEED, flush() rebuilds back to Ready!
    {
        let rw_db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        let ord_id = rw_db.schema().unwrap().indexes.iter().find(|i| i.name == "ord_title").unwrap().id;
        assert_eq!(rw_db.index_status().unwrap().iter().find(|s| s.name == "ord_title").unwrap().state, "rebuilding");
        rw_db.close().unwrap();
        // Inspect raw `meta` table to prove `Database::open` actually persisted `BuildState::Rebuilding`!
        {
            let raw_store = elmdb_hardwood::HardwoodKvStore::open(dir.path(), true).unwrap();
            let ro = raw_store.begin_read().unwrap();
            let meta_db = elmdb_storage::KvRead::open_subdb_existing(&ro, "meta", DbFlags::DEFAULT).unwrap().unwrap();
            let raw_state = elmdb_storage::KvRead::get(&ro, meta_db, &elmdb_projections::state::idx_state_key(ord_id))
                .unwrap()
                .expect("Database::open must persist BuildState::Rebuilding in meta");
            let persisted: elmdb_projections::BuildState = serde_json::from_slice(&raw_state).unwrap();
            assert!(matches!(persisted, elmdb_projections::BuildState::Rebuilding { .. }));
        }
        let rw_db = Database::open(dir.path(), OpenOptions::default()).unwrap();
        rw_db
            .execute_batch(&[WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("post_icu_write".into()),
                fields: vec![("title".into(), CanonicalValue::String("after icu upgrade".into()))],
            }])
            .unwrap();
        rw_db.flush().unwrap();
        assert_eq!(rw_db.index_status().unwrap().iter().find(|s| s.name == "ord_title").unwrap().state, "ready");
        assert!(rw_db.check(None).unwrap().is_clean());

        // Verify an `"ec1:"` cursor survives an unrelated ping-pong `rebuild()` (schema_epoch bump)!
        let c_p1 = rw_db
            .execute_query_spec(
                &QuerySpec {
                    source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                    steps: vec![QueryStep::OrderSlice {
                        by: "id".into(),
                        field: None,
                        dir: "asc".into(),
                        locale: None,
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: None,
                        offset: None,
                        limit: Some(2),
                    }],
                    terminal: Some(QueryTerminal::Ids),
                    explain: false,
                },
                ExecBudgets::default(),
            )
            .unwrap();
        rw_db.rebuild(Some("by_title")).unwrap();
        let c_p2 = rw_db
            .execute_query_spec(
                &QuerySpec {
                    source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
                    steps: vec![QueryStep::OrderSlice {
                        by: "id".into(),
                        field: None,
                        dir: "asc".into(),
                        locale: None,
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: c_p1.next_cursor,
                        offset: None,
                        limit: Some(2),
                    }],
                    terminal: Some(QueryTerminal::Ids),
                    explain: false,
                },
                ExecBudgets::default(),
            )
            .unwrap();
        assert!(matches!(c_p2.body, QueryAnswerBody::Ids { ref ids } if ids.len() == 2));
        rw_db.close().unwrap();
    }

    // 5. HNSW `check()` corruption sensitivity (orphan TAG_PENDING) &
    //    Primary/system table `check(None)` corruption sensitivity (`ext_id`, `blobs`)!
    {
        let raw_store = elmdb_hardwood::HardwoodKvStore::open(dir.path(), false).unwrap();
        let mut wtxn = raw_store.begin_write().unwrap();
        // Inject an orphan TAG_PENDING entry in HNSW sub-DB!
        let emb_db = wtxn.open_subdb(&emb_slot, DbFlags::DEFAULT).unwrap();
        let mut fake_pk = [0u8; 13];
        fake_pk[0] = 0x02;
        fake_pk[1..9].copy_from_slice(&99999u64.to_be_bytes());
        let mut fake_pv = [0u8; 9];
        fake_pv[0] = 0x01;
        fake_pv[1..9].copy_from_slice(&1u64.to_le_bytes());
        wtxn.put(emb_db, &fake_pk, &fake_pv).unwrap();
        // Inject a dangling `ext_id` entry AND an orphan `blobs` entry in primary system tables!
        let ext_db = wtxn.open_subdb("ext_id", DbFlags::DEFAULT).unwrap();
        wtxn.put(ext_db, b"ghost-ext-id", &999_999u64.to_le_bytes()).unwrap();
        let blobs_db = wtxn.open_subdb("blobs", DbFlags::DEFAULT).unwrap();
        wtxn.put(blobs_db, &[0xFF; 10], b"orphan").unwrap();
        wtxn.commit().unwrap();
        drop(raw_store);
    }
    let corrupt_db = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    let vec_rep = corrupt_db.check(Some("emb")).unwrap();
    assert!(!vec_rep.is_clean(), "HNSW check must catch orphan TAG_PENDING / meta.pending_count mismatch");
    let full_rep = corrupt_db.check(None).unwrap();
    assert!(!full_rep.is_clean());
    assert!(
        full_rep.mismatches.iter().any(|m| m.contains("primary(ext_id)")),
        "check(None) must catch dangling ext_id: {:?}",
        full_rep.mismatches
    );
    assert!(
        full_rep.mismatches.iter().any(|m| m.contains("primary(blobs)")),
        "check(None) must catch orphan blob: {:?}",
        full_rep.mismatches
    );
    corrupt_db.close().unwrap();
}

#[test]
fn stack4_group_commit_hook_isolation_proactive_growth_cross_db_write_and_canonical_queries() {
    use elmdb::protocol::{CanonicalQueryAnswerBody, CanonicalQuerySpec};
    use elmdb::{BeforeCommitHook, EdgeDir, TransactOptions, TypeMask};
    use serde_json::json;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // 1. Cross-DB nested-write rejection (prevents AB-BA deadlock across two Databases) while cross-DB reads stay allowed.
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let schema_ab: Schema = serde_json::from_value(json!({
        "types": {
            "Item": { "fields": { "v": { "type": "string" } }, "indexes": {} }
        },
        "relations": {}
    }))
    .unwrap();
    let db_a = Database::open(dir_a.path(), OpenOptions::default()).unwrap();
    db_a.set_schema(&schema_ab).unwrap();
    let db_b = Database::open(dir_b.path(), OpenOptions::default()).unwrap();
    db_b.set_schema(&schema_ab).unwrap();
    db_b.execute_batch(&[WireOp::Create {
        type_name: "Item".into(),
        external_id: Some("b-1".into()),
        fields: vec![("v".into(), CanonicalValue::String("seed".into()))],
    }])
    .unwrap();

    db_a.transact_scoped(TransactOptions::default(), || {
        // Cross-DB read inside db_a's write txn MUST succeed (lock-free MVCC).
        let got_b = db_b.get_canonical_row_resolved("b-1")?.expect("b-1 visible");
        assert_eq!(got_b.fields.get("v"), Some(&CanonicalValue::String("seed".into())));
        // Every cross-DB write entrypoint on db_b MUST fail cleanly with InvalidArgument!
        assert_eq!(
            db_b.transact_scoped(TransactOptions::default(), || Ok(())).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            db_b.execute_batch(&[WireOp::Create {
                type_name: "Item".into(),
                external_id: Some("b-bad".into()),
                fields: vec![("v".into(), CanonicalValue::String("x".into()))],
            }])
            .unwrap_err()
            .code,
            ErrorCode::InvalidArgument
        );
        assert_eq!(db_b.next_counter("c").unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db_b.set_counter("c", 1).unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db_b.sync().unwrap_err().code, ErrorCode::InvalidArgument);
        Ok(())
    })
    .unwrap();
    db_a.close().unwrap();
    db_b.close().unwrap();

    // 2. Group-commit caller isolation:
    //    (a) Panicking Rust `beforeCommit` hook on `Hooked` MUST NOT fail concurrent `Plain` callers!
    //    (b) Sibling `MDB_MAP_FULL` on `Blob` MUST NOT turn an innocent `Hooked` caller into `STORAGE_FULL`!
    let dir_gc = tempfile::tempdir().unwrap();
    let gc_schema: Schema = serde_json::from_value(json!({
        "types": {
            "Hooked": { "fields": { "tag": { "type": "string" } }, "indexes": {} },
            "Plain": { "fields": { "tag": { "type": "string" } }, "indexes": {} },
            "Blob": { "fields": { "body": { "type": "bytes" } }, "indexes": {} }
        },
        "relations": {}
    }))
    .unwrap();
    let db_gc = Arc::new(Database::open(dir_gc.path(), OpenOptions::default()).unwrap());
    db_gc.set_schema(&gc_schema).unwrap();
    let hooked_tid = db_gc.schema().unwrap().type_by_name("Hooked").unwrap().id;
    let mut hooked_mask = TypeMask::empty();
    hooked_mask.insert(hooked_tid);

    // (a) Panicking Rust hook on `Hooked` isolated from concurrent `Plain` writers:
    let panic_hid = db_gc
        .register_before_commit(BeforeCommitHook {
            wants: hooked_mask.clone(),
            callback: Arc::new(|_ctx| panic!("intentional hook panic")),
        })
        .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(5));
    let mut handles = Vec::new();
    for i in 0..4usize {
        let db = Arc::clone(&db_gc);
        let bar = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            bar.wait();
            db.execute_batch(&[WireOp::Create {
                type_name: "Plain".into(),
                external_id: Some(format!("plain-{i}")),
                fields: vec![("tag".into(), CanonicalValue::String("ok".into()))],
            }])
        }));
    }
    let db_p = Arc::clone(&db_gc);
    let bar_p = Arc::clone(&barrier);
    let panic_handle = std::thread::spawn(move || {
        bar_p.wait();
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db_p.execute_batch(&[WireOp::Create {
                type_name: "Hooked".into(),
                external_id: Some("hooked-panic".into()),
                fields: vec![("tag".into(), CanonicalValue::String("boom".into()))],
            }])
        }))
    });
    for h in handles {
        let res = h.join().unwrap();
        assert!(res.is_ok(), "Plain sibling batch must succeed despite concurrent Hooked panic: {res:?}");
    }
    match panic_handle.join().unwrap() {
        Ok(Err(e)) => assert_eq!(e.code, ErrorCode::HookAborted),
        Err(_) => {} // solo non-coalesced leader path may unwind directly
        Ok(Ok(_)) => panic!("panicking hook must not commit"),
    }
    assert!(db_gc.get_canonical_row_resolved("hooked-panic").unwrap().is_none());
    assert!(db_gc.unregister_before_commit(panic_hid));

    // (b) Healthy Rust hook on `Hooked` isolated from concurrent huge `Blob` sibling hitting `MDB_MAP_FULL`:
    let hook_runs = Arc::new(AtomicUsize::new(0));
    let hook_runs_c = Arc::clone(&hook_runs);
    let ok_hid = db_gc
        .register_before_commit(BeforeCommitHook {
            wants: hooked_mask,
            callback: Arc::new(move |_ctx| {
                hook_runs_c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        })
        .unwrap();
    // Pseudo-random incompressible bytes exceeding initial 512 KiB map
    let mut x = 0x1234_5678u32;
    let big_blob: Vec<u8> = (0..(600 * 1024))
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            (x >> 16) as u8
        })
        .collect();
    let bar2 = Arc::new(std::sync::Barrier::new(3));
    let db_h = Arc::clone(&db_gc);
    let b_h = Arc::clone(&bar2);
    let t_hook = std::thread::spawn(move || {
        b_h.wait();
        db_h.execute_batch(&[WireOp::Create {
            type_name: "Hooked".into(),
            external_id: Some("hooked-innocent".into()),
            fields: vec![("tag".into(), CanonicalValue::String("clean".into()))],
        }])
    });
    let db_big = Arc::clone(&db_gc);
    let b_big = Arc::clone(&bar2);
    let blob_c = big_blob.clone();
    let t_big = std::thread::spawn(move || {
        b_big.wait();
        db_big.execute_batch(&[WireOp::Create {
            type_name: "Blob".into(),
            external_id: Some("big-sibling".into()),
            fields: vec![("body".into(), CanonicalValue::Bytes(blob_c))],
        }])
    });
    let db_p2 = Arc::clone(&db_gc);
    let b_p2 = Arc::clone(&bar2);
    let t_plain2 = std::thread::spawn(move || {
        b_p2.wait();
        db_p2.execute_batch(&[WireOp::Create {
            type_name: "Plain".into(),
            external_id: Some("plain-sibling".into()),
            fields: vec![("tag".into(), CanonicalValue::String("clean".into()))],
        }])
    });
    assert!(t_hook.join().unwrap().is_ok(), "innocent Hooked batch must NOT get StorageFull from sibling Blob!");
    assert!(t_big.join().unwrap().is_ok(), "big Blob batch must auto-grow and succeed");
    assert!(t_plain2.join().unwrap().is_ok(), "Plain sibling batch must succeed");
    assert_eq!(hook_runs.load(Ordering::SeqCst), 1, "Hooked beforeCommit must run exactly once");
    assert!(db_gc.unregister_before_commit(ok_hid));

    // 3. Proactive map-size watermark growth between transactions:
    //    Fill a fresh small DB past 75% in txn 1, then run a hook-bearing txn 2 writing ~20% more ->
    //    proactive growth doubles the map BEFORE txn 2 opens, so txn 2 succeeds on attempt 1!
    let dir_pro = tempfile::tempdir().unwrap();
    let pro_schema: Schema = serde_json::from_value(json!({
        "types": { "Chunk": { "fields": { "data": { "type": "bytes" } }, "indexes": {} } },
        "relations": {}
    }))
    .unwrap();
    let db_pro = Database::open(dir_pro.path(), OpenOptions::default()).unwrap();
    db_pro.set_schema(&pro_schema).unwrap();
    let fill_bytes: Vec<u8> = big_blob[..(384 * 1024)].to_vec();
    db_pro
        .execute_batch(&[WireOp::Create {
            type_name: "Chunk".into(),
            external_id: Some("c-1".into()),
            fields: vec![("data".into(), CanonicalValue::Bytes(fill_bytes))],
        }])
        .unwrap();
    let pro_hooks = Arc::new(AtomicUsize::new(0));
    let pro_hooks_c = Arc::clone(&pro_hooks);
    db_pro
        .register_before_commit(BeforeCommitHook {
            wants: TypeMask::all(),
            callback: Arc::new(move |_ctx| {
                pro_hooks_c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        })
        .unwrap();
    let next_bytes: Vec<u8> = big_blob[..(170 * 1024)].to_vec();
    db_pro
        .execute_batch(&[WireOp::Create {
            type_name: "Chunk".into(),
            external_id: Some("c-2".into()),
            fields: vec![("data".into(), CanonicalValue::Bytes(next_bytes))],
        }])
        .unwrap();
    assert_eq!(pro_hooks.load(Ordering::SeqCst), 1, "large write with hook runs hook once");
    db_pro.close().unwrap();

    // 4. ClearHostHooksOnDrop drops closures OUTSIDE `host_hooks` lock (no self-deadlock on close!).
    let dir_drop = tempfile::tempdir().unwrap();
    let db_drop = Arc::new(Database::open(dir_drop.path(), OpenOptions::default()).unwrap());
    struct ReentrantDropGuard {
        db: Arc<Database>,
        dropped: Arc<AtomicUsize>,
    }
    impl Drop for ReentrantDropGuard {
        fn drop(&mut self) {
            // Re-acquires `host_hooks` lock during close() teardown — would deadlock if cleared under lock!
            let _ = self.db.unregister_before_commit((1u64 << 48) + 999);
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
    let dropped_flag = Arc::new(AtomicUsize::new(0));
    let guard_obj = ReentrantDropGuard { db: Arc::clone(&db_drop), dropped: Arc::clone(&dropped_flag) };
    let _host_id = db_drop
        .register_host_before_commit(
            TypeMask::all(),
            Arc::new(move |_delta| {
                let _keep = &guard_obj;
                Ok(None)
            }),
        )
        .unwrap();
    db_drop.close().unwrap();
    assert_eq!(dropped_flag.load(Ordering::SeqCst), 1);

    // 5. Canonical reads, edges, queries (`Timestamp`/`Bytes` on typed & `Any` fields), watch_hash_128,
    //    and outlier watch clock clamping on `Database`.
    let dir_can = tempfile::tempdir().unwrap();
    let can_schema: Schema = serde_json::from_value(json!({
        "types": {
            "Doc": {
                "fields": {
                    "ts": { "type": "timestamp" },
                    "raw": { "type": "bytes" },
                    "dyn": { "type": "any" }
                },
                "indexes": {
                    "byTs": { "kind": "value", "fields": ["ts"] }
                }
            }
        },
        "relations": {
            "ref": { "cardinality": "manyToMany", "endpoints": [{ "source": "Doc", "target": "Doc" }] }
        }
    }))
    .unwrap();
    let db_can = Database::open(
        dir_can.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db_can.set_schema(&can_schema).unwrap();
    let ts_val = CanonicalValue::Timestamp { ms: 1_700_000_000_123, ns: 0 };
    let bytes_val = CanonicalValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]);
    db_can
        .execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-ts".into()),
                fields: vec![
                    ("ts".into(), ts_val.clone()),
                    ("raw".into(), bytes_val.clone()),
                    ("dyn".into(), ts_val.clone()),
                ],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("d-int".into()),
                fields: vec![
                    ("ts".into(), CanonicalValue::Timestamp { ms: 1_700_000_000_999, ns: 0 }),
                    ("raw".into(), CanonicalValue::Bytes(vec![1, 2])),
                    ("dyn".into(), CanonicalValue::Int(1_700_000_000_123)),
                ],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("d-ts".into()),
                rel_kind: "ref".into(),
                target: EntityTarget::ExternalId("d-int".into()),
                weight: Some(1.0f64.to_bits()),
                info: Some(bytes_val.clone()),
            },
        ])
        .unwrap();
    let row = db_can.get_canonical_row_resolved("d-ts").unwrap().unwrap();
    assert_eq!(row.fields.get("ts"), Some(&ts_val));
    assert_eq!(row.fields.get("raw"), Some(&bytes_val));
    let edges = db_can.get_canonical_edges_resolved("d-ts", Some("ref"), EdgeDir::Out).unwrap();
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].info.as_ref(), Some(&bytes_val));

    // Canonical query on `Any` field distinguishes `Timestamp(ms)` from `Int(ms)`!
    let spec_dyn_ts = CanonicalQuerySpec {
        spec: QuerySpec {
            source: QuerySource::Type { type_name: "Doc".into(), include_trashed: false },
            steps: vec![QueryStep::Filter {
                expr: QueryFilter::Eq { field: "dyn".into(), value: serde_json::Value::Null },
            }],
            terminal: Some(QueryTerminal::Rows { fields: None, preview_fields: Default::default() }),
            explain: false,
        },
        literals: vec![ts_val.clone()],
    };
    let ans = db_can.execute_query_spec_canonical(&spec_dyn_ts, ExecBudgets::default()).unwrap();
    let CanonicalQueryAnswerBody::Rows { rows } = &ans.body else { panic!("expected rows") };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, "d-ts");
    assert_eq!(rows[0].fields.get("ts"), Some(&ts_val));
    assert_eq!(rows[0].fields.get("raw"), Some(&bytes_val));

    // Watch clock outlier clamping on Database: u64::MAX does not stall subsequent real timestamps!
    let (wid, init_ans) = db_can
        .register_query_watch_canonical(
            &spec_dyn_ts,
            WatchPolicy { mode: elmdb::WatchMode::Declarative, min_gap_ms: 20, adaptive_multiplier: 1 },
            u64::MAX,
        )
        .unwrap();
    assert_eq!(init_ans.watch_hash_128(), ans.watch_hash_128());
    let real_t = 1_700_000_000_000u64;
    let _ = db_can.tick_watches(real_t);
    db_can
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("d-ts".into()),
            fields: vec![("raw".into(), CanonicalValue::Bytes(vec![9, 9]))],
        }])
        .unwrap();
    let tick = db_can.tick_watches(real_t);
    assert!(tick.next_wake_delay_ms.unwrap_or(0) <= 20, "outlier clock must not stall watch: {tick:?}");
    let (_rerun_ans, changed) = db_can.rerun_query_watch_canonical(wid, &spec_dyn_ts, real_t + 25, 1).unwrap();
    assert!(changed, "canonical watch hash must detect Bytes field mutation");

    db_can.close().unwrap();
    db_gc.close().unwrap();
}

#[test]
fn v3_option_a_upsert_declare_receipt_last_commit_get_field_and_target_edges() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("db");
    let schema_json = serde_json::json!({
        "types": {
            "Note": {
                "fields": {
                    "title": { "type": "string" },
                    "body": { "type": "string", "optional": true, "nullable": true }
                }
            },
            "Thread": {
                "fields": {
                    "topic": { "type": "string" },
                    "summary": { "type": "string", "optional": true }
                }
            }
        },
        "relations": {
            "refs": { "endpoints": [{ "source": "Note", "target": "Note" }], "cardinality": "manyToMany" }
        }
    });
    let db = Database::open(&dir, OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() })
        .unwrap();
    let initial_schema: elmdb::protocol::Schema = serde_json::from_value(schema_json).unwrap();
    db.set_schema(&initial_schema).unwrap();

    // Clean open has restored == None.
    assert!(db.open_report().restored.is_none());

    // Zero-write transact_scoped_receipt returns seq = None, read_seq = seq0, and honest durable
    // status for `read_seq` (false while set_schema is unsynced in Grouped mode, true after sync).
    let seq0 = db.last_commit().unwrap();
    let ro_unsynced = db.transact_scoped_receipt(elmdb::TransactOptions::default(), || Ok(42u32)).unwrap();
    assert_eq!(ro_unsynced.value, 42);
    assert_eq!(ro_unsynced.seq, None);
    assert_eq!(ro_unsynced.read_seq, seq0);
    assert!(!ro_unsynced.durable);
    db.sync().unwrap();
    let ro = db.transact_scoped_receipt(elmdb::TransactOptions::default(), || Ok(42u32)).unwrap();
    assert_eq!(ro.value, 42);
    assert_eq!(ro.seq, None);
    assert_eq!(ro.read_seq, seq0);
    assert!(ro.durable);
    assert_eq!(db.last_commit().unwrap(), seq0);
    assert!(!db.in_unit());

    // Writing transact_scoped_receipt with wait_durable: true returns exact seq & durable: true.
    let rw = db
        .transact_scoped_receipt(
            elmdb::TransactOptions { run_before_commit: true, wait_durable: true, holds: None },
            || {
                assert!(db.in_unit());
                db.execute_batch(&[
                    WireOp::Upsert {
                        type_name: "Thread".into(),
                        external_id: "t-1".into(),
                        fields: vec![
                            ("topic".into(), CanonicalValue::String("v1".into())),
                            ("summary".into(), CanonicalValue::String("keep".into())),
                        ],
                    },
                    // Create after Upsert must stay BatchSlot(0)!
                    WireOp::Create {
                        type_name: "Note".into(),
                        external_id: Some("n-1".into()),
                        fields: vec![
                            ("title".into(), CanonicalValue::String("hello".into())),
                            ("body".into(), CanonicalValue::Null),
                        ],
                    },
                    WireOp::Create {
                        type_name: "Note".into(),
                        external_id: Some("n-2".into()),
                        fields: vec![("title".into(), CanonicalValue::String("other".into()))],
                    },
                    WireOp::Link {
                        source: EntityTarget::BatchSlot(0),
                        rel_kind: "refs".into(),
                        target: EntityTarget::BatchSlot(1),
                        weight: None,
                        info: None,
                    },
                ])?;
                // Merge upsert preserves omitted `summary`.
                db.execute_batch(&[WireOp::Upsert {
                    type_name: "Thread".into(),
                    external_id: "t-1".into(),
                    fields: vec![("topic".into(), CanonicalValue::String("v2".into()))],
                }])?;
                Ok("ok")
            },
        )
        .unwrap();
    assert_eq!(rw.value, "ok");
    assert_eq!(rw.seq, Some(db.last_commit().unwrap()));
    assert!(rw.seq.unwrap() > seq0);
    assert!(rw.durable);
    assert!(!db.in_unit());

    // Verify merge upsert & single-field get_field (including Null vs None).
    assert_eq!(db.get_field("t-1", "topic").unwrap(), Some(CanonicalValue::String("v2".into())));
    assert_eq!(db.get_field("t-1", "summary").unwrap(), Some(CanonicalValue::String("keep".into())));
    assert_eq!(db.get_field("n-1", "body").unwrap(), Some(CanonicalValue::Null));
    assert_eq!(db.get_field("n-2", "body").unwrap(), None);
    assert_eq!(db.get_field("missing", "title").unwrap(), None);

    // Cross-type upsert collision returns ErrorCode::TypeMismatch.
    let err = db
        .execute_batch(&[WireOp::Upsert {
            type_name: "Note".into(),
            external_id: "t-1".into(),
            fields: vec![("title".into(), CanonicalValue::String("wrong".into()))],
        }])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch);

    // Upsert on trashed entity returns ErrorCode::EntityTrashed.
    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("t-1".into()) }]).unwrap();
    let err = db
        .execute_batch(&[WireOp::Upsert {
            type_name: "Thread".into(),
            external_id: "t-1".into(),
            fields: vec![("topic".into(), CanonicalValue::String("still trashed".into()))],
        }])
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::EntityTrashed);

    // Edge target_id filtering across Out, In, Both, and self-loop deduplication.
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("n-3".into()),
            fields: vec![("title".into(), CanonicalValue::String("third".into()))],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("n-1".into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId("n-3".into()),
            weight: None,
            info: None,
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("n-1".into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId("n-1".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();
    let only_n2 =
        db.get_canonical_edges_resolved_filtered("n-1", Some("refs"), elmdb::EdgeDir::Out, Some("n-2")).unwrap();
    assert_eq!(only_n2.len(), 1);
    assert_eq!(only_n2[0].target_id, "n-2");
    let none_missing =
        db.get_canonical_edges_resolved_filtered("n-1", Some("refs"), elmdb::EdgeDir::Out, Some("n-nope")).unwrap();
    assert!(none_missing.is_empty());

    // EdgeDir::In with target_id matches source_id (far endpoint), never blindly e.dst!
    let in_from_n1 =
        db.get_canonical_edges_resolved_filtered("n-2", Some("refs"), elmdb::EdgeDir::In, Some("n-1")).unwrap();
    assert_eq!(in_from_n1.len(), 1);
    assert_eq!(in_from_n1[0].source_id, "n-1");
    assert_eq!(in_from_n1[0].target_id, "n-2");
    let in_self_n2 =
        db.get_canonical_edges_resolved_filtered("n-2", Some("refs"), elmdb::EdgeDir::In, Some("n-2")).unwrap();
    assert!(in_self_n2.is_empty(), "n-2 has no self-loop");

    // EdgeDir::Both deduplicates self-loop `n-1 -> n-1` to 1 edge.
    let self_both =
        db.get_canonical_edges_resolved_filtered("n-1", Some("refs"), elmdb::EdgeDir::Both, Some("n-1")).unwrap();
    assert_eq!(self_both.len(), 1);
    assert_eq!(self_both[0].source_id, "n-1");
    assert_eq!(self_both[0].target_id, "n-1");

    // Grouped durability without wait_durable reports durable == false; nested reports durable == false and rejects wait_durable.
    let unsynced = db
        .transact_scoped_receipt(elmdb::TransactOptions::default(), || {
            let nested = db.transact_scoped_receipt(elmdb::TransactOptions::default(), || {
                db.execute_batch(&[WireOp::Upsert {
                    type_name: "Note".into(),
                    external_id: "n-nested".into(),
                    fields: vec![("title".into(), CanonicalValue::String("nested".into()))],
                }])?;
                Ok(1u32)
            })?;
            assert_eq!(nested.seq, None);
            assert!(!nested.durable);
            let nested_wait_err = db
                .transact_scoped_receipt(
                    elmdb::TransactOptions { run_before_commit: true, wait_durable: true, holds: None },
                    || Ok(()),
                )
                .unwrap_err();
            assert_eq!(nested_wait_err.code, ErrorCode::InvalidArgument);
            Ok(2u32)
        })
        .unwrap();
    assert!(unsynced.seq.is_some());
    assert!(!unsynced.durable);

    // Additive declare_schema preserves Note/Thread, is idempotent zero-write on identical re-declare, and rejects conflicts.
    let partial: elmdb::protocol::Schema = serde_json::from_value(serde_json::json!({
        "types": { "Widget": { "fields": { "label": { "type": "string" } } } },
        "relations": {}
    }))
    .unwrap();
    let ch1 = db.declare_schema(&partial).unwrap();
    let seq_after_ch1 = db.last_commit().unwrap();
    let ch2 = db.declare_schema(&partial).unwrap();
    assert_eq!(ch2.epoch, ch1.epoch, "idempotent declare must not bump schema epoch");
    assert_eq!(db.last_commit().unwrap(), seq_after_ch1, "idempotent declare must not bump commit_seq");
    let current = db.schema().unwrap();
    assert!(current.type_by_name("Note").is_some());
    assert!(current.type_by_name("Thread").is_some());
    assert!(current.type_by_name("Widget").is_some());

    let bad_partial: elmdb::protocol::Schema = serde_json::from_value(serde_json::json!({
        "types": { "Widget": { "fields": { "label": { "type": "integer" } } } },
        "relations": {}
    }))
    .unwrap();
    assert_eq!(db.declare_schema(&bad_partial).unwrap_err().code, ErrorCode::InvalidSchema);

    db.close().unwrap();
}
