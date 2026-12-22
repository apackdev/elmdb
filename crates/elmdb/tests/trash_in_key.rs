//! Integration tests for trash-in-key (`TAG_TYPE_LIVE = 0x05` / `TAG_TYPE_TRASHED = 0x06`),
//! format version cutover (H3), and watch invalidation for live + with-trashed count watches (Condition 2).

use std::collections::BTreeMap;

use elmdb::{
    BuildPolicy, CanonicalValue, Database, EntityTarget, ErrorCode, OpenOptions, QueryAnswerBody, QuerySpec, Schema,
    WatchPolicy, WireOp,
};
use elmdb_engine::DB_FORMAT_VERSION;
use elmdb_hardwood::{HardwoodError, HardwoodStore, TREE_META};

fn item_schema() -> Schema {
    serde_json::from_value(serde_json::json!({
        "types": {
            "Item": {
                "fields": {
                    "title": { "type": "string" }
                }
            }
        }
    }))
    .unwrap()
}

/// H3: Repurposing `TAG_TYPE_LIVE = 0x05` from "all entities" to "live only" is an incompatible
/// on-disk key layout change. `DB_FORMAT_VERSION` must be bumped to `4` so pre-cutover format-3
/// databases fail closed on open instead of silently surfacing trashed rows as live.
#[test]
fn format_version_is_4_and_rejects_pre_trash_in_key_format_3_database() {
    const { assert!(DB_FORMAT_VERSION >= 4, "trash-in-key cutover requires DB_FORMAT_VERSION >= 4") };

    let dir = tempfile::tempdir().unwrap();
    {
        let db = Database::open(
            dir.path(),
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap();
        db.set_schema(&item_schema()).unwrap();
        db.close().unwrap();
    }

    // Rewrite `meta::format_version` to 3 directly in hardwood to simulate a pre-cutover database.
    {
        let store = HardwoodStore::open_existing(dir.path()).unwrap();
        store
            .write(|tx| {
                tx.put(TREE_META, b"format_version", &3u32.to_le_bytes())?;
                Ok::<_, HardwoodError>(())
            })
            .unwrap();
        store.close();
    }

    let err = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .err()
    .expect("format_version == 3 database must fail closed after trash-in-key cutover");
    assert_eq!(err.code, ErrorCode::WrongFormat, "unexpected error: {err:?}");
    assert!(
        err.message.contains(&format!("format_version 3 (expected {DB_FORMAT_VERSION})")),
        "unexpected message: {}",
        err.message
    );
}

/// Condition 2: `Trash` and `Restore` must invalidate watches on BOTH the live count and the
/// with-trashed count of that type; `Destroy` of a trashed item must update the with-trashed count.
#[test]
fn trash_and_restore_invalidate_both_live_and_with_trashed_count_watches() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_schema(&item_schema()).unwrap();

    let ops: Vec<WireOp> = (0..10usize)
        .map(|i| WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("item-{i:02}")),
            fields: vec![("title".into(), CanonicalValue::String(format!("t-{i}")))],
        })
        .collect();
    db.execute_batch(&ops).unwrap();

    let q_live: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [],
        "terminal": { "kind": "count" }
    }))
    .unwrap();
    let q_all: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item", "includeTrashed": true },
        "steps": [],
        "terminal": { "kind": "count" }
    }))
    .unwrap();

    let policy = WatchPolicy { min_gap_ms: 0, ..Default::default() };
    let (w_live, r_live) = db.register_query_watch(&q_live, policy, 1000).unwrap();
    let (w_all, r_all) = db.register_query_watch(&q_all, policy, 1000).unwrap();
    assert_eq!(r_live.body, QueryAnswerBody::Count { count: 10 });
    assert_eq!(r_all.body, QueryAnswerBody::Count { count: 10 });

    // 1. Trash one item -> BOTH live and with-trashed count watches must become dirty.
    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("item-00".into()) }]).unwrap();
    let tick1 = db.tick_watches(2000);
    assert!(tick1.due_ids.contains(&w_live), "live count watch must be invalidated on Trash");
    assert!(tick1.due_ids.contains(&w_all), "with-trashed count watch must be invalidated on Trash");

    let (ans_live_1, changed_live_1) = db.rerun_query_watch(w_live, &q_live, 2000, 0).unwrap();
    let (ans_all_1, changed_all_1) = db.rerun_query_watch(w_all, &q_all, 2000, 0).unwrap();
    assert!(changed_live_1);
    assert_eq!(ans_live_1.body, QueryAnswerBody::Count { count: 9 });
    assert!(!changed_all_1, "with-trashed count stays 10 across Trash");
    assert_eq!(ans_all_1.body, QueryAnswerBody::Count { count: 10 });

    // 2. Restore that item -> BOTH live and with-trashed count watches must become dirty again.
    db.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("item-00".into()) }]).unwrap();
    let tick2 = db.tick_watches(3000);
    assert!(tick2.due_ids.contains(&w_live), "live count watch must be invalidated on Restore");
    assert!(tick2.due_ids.contains(&w_all), "with-trashed count watch must be invalidated on Restore");

    let (ans_live_2, changed_live_2) = db.rerun_query_watch(w_live, &q_live, 3000, 0).unwrap();
    let (ans_all_2, changed_all_2) = db.rerun_query_watch(w_all, &q_all, 3000, 0).unwrap();
    assert!(changed_live_2);
    assert_eq!(ans_live_2.body, QueryAnswerBody::Count { count: 10 });
    assert!(!changed_all_2, "with-trashed count stays 10 across Restore");
    assert_eq!(ans_all_2.body, QueryAnswerBody::Count { count: 10 });

    // 3. Trash then Destroy -> with-trashed count watch transitions 10 -> 9 (`changed == true`).
    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("item-00".into()) }]).unwrap();
    let _ = db.tick_watches(4000);
    let _ = db.rerun_query_watch(w_live, &q_live, 4000, 0).unwrap();
    let _ = db.rerun_query_watch(w_all, &q_all, 4000, 0).unwrap();

    db.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("item-00".into()) }]).unwrap();
    let tick3 = db.tick_watches(5000);
    assert!(tick3.due_ids.contains(&w_all), "with-trashed count watch must be invalidated on Destroy");
    let (ans_all_3, changed_all_3) = db.rerun_query_watch(w_all, &q_all, 5000, 0).unwrap();
    assert!(changed_all_3);
    assert_eq!(ans_all_3.body, QueryAnswerBody::Count { count: 9 });

    // Verify stats() matches live + trashed total (9).
    let stats = db.stats().unwrap();
    assert_eq!(stats.type_counts, BTreeMap::from([("Item".to_owned(), 9)]));
    db.check(None).unwrap();
}

/// Finding #1 regression: `Database::replace_with` must validate the source database's
/// `format_magic` and `format_version` BEFORE touching the destination database, so a format-3
/// source fails closed with `ErrorCode::Corrupted` and leaves the live v4 database intact.
#[test]
fn replace_with_rejects_format_3_source_without_overwriting_live_v4_database() {
    let dst_dir = tempfile::tempdir().unwrap();
    let src_dir = tempfile::tempdir().unwrap();

    // 1. Build a healthy v4 destination database with 1 live + 1 trashed entity.
    let dst = Database::open(
        dst_dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    dst.set_schema(&item_schema()).unwrap();
    dst.execute_batch(&[
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("dst-live".into()),
            fields: vec![("title".into(), CanonicalValue::String("alive".into()))],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("dst-trashed".into()),
            fields: vec![("title".into(), CanonicalValue::String("binned".into()))],
        },
        WireOp::Trash { target: EntityTarget::ExternalId("dst-trashed".into()) },
    ])
    .unwrap();

    // 2. Build a pre-cutover format-3 source database.
    {
        let src = Database::open(
            src_dir.path(),
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap();
        src.set_schema(&item_schema()).unwrap();
        src.execute_batch(&[WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("src-v3".into()),
            fields: vec![("title".into(), CanonicalValue::String("stale-v3".into()))],
        }])
        .unwrap();
        src.close().unwrap();

        let store = HardwoodStore::open_existing(src_dir.path()).unwrap();
        store
            .write(|tx| {
                tx.put(TREE_META, b"format_version", &3u32.to_le_bytes())?;
                Ok::<_, HardwoodError>(())
            })
            .unwrap();
        store.close();
    }

    // 3. `replace_with(src_dir)` must fail closed with `WrongFormat`.
    let err = dst.replace_with(src_dir.path()).expect_err("replace_with must reject format_version 3");
    assert_eq!(err.code, ErrorCode::WrongFormat, "unexpected error: {err:?}");
    assert!(
        err.message.contains(&format!("format_version 3 (expected {DB_FORMAT_VERSION})")),
        "unexpected message: {}",
        err.message
    );

    // 4. Destination database must be completely untouched, both in the live handle and after reopen.
    let q_live: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [],
        "terminal": { "kind": "count" }
    }))
    .unwrap();
    let q_all: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Item", "includeTrashed": true },
        "steps": [],
        "terminal": { "kind": "count" }
    }))
    .unwrap();
    assert_eq!(dst.execute_query_spec(&q_live, Default::default()).unwrap().body, QueryAnswerBody::Count { count: 1 });
    assert_eq!(dst.execute_query_spec(&q_all, Default::default()).unwrap().body, QueryAnswerBody::Count { count: 2 });
    assert!(dst.get_row_resolved("dst-live").unwrap().is_some());
    assert!(dst.get_row_resolved("src-v3").unwrap().is_none());
    assert!(dst.check(None).unwrap().clean);
    dst.close().unwrap();

    // Reopen must also succeed cleanly at format version 4.
    let reopened = Database::open(
        dst_dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    assert!(reopened.check(None).unwrap().clean);
    assert_eq!(
        reopened.execute_query_spec(&q_live, Default::default()).unwrap().body,
        QueryAnswerBody::Count { count: 1 }
    );
    assert_eq!(
        reopened.execute_query_spec(&q_all, Default::default()).unwrap().body,
        QueryAnswerBody::Count { count: 2 }
    );
    reopened.close().unwrap();
}

/// Finding #4 regression: end-to-end Hardwood `explain.count_pushdown == true` / `entity_gets == 0`
/// / `batches_pulled == 0` across empty, trashed-only, live+trashed, and multi-type `Types` queries,
/// plus `SourceSpec::Types` watch invalidation on `Trash` and `Restore`.
#[test]
fn count_type_keys_hardwood_explain_pushdown_and_types_watch_invalidation() {
    let multi_schema: Schema = serde_json::from_value(serde_json::json!({
        "types": {
            "Item": { "fields": { "title": { "type": "string" } } },
            "Tag": { "fields": { "name": { "type": "string" } } },
            "Empty": { "fields": { "v": { "type": "string" } } }
        }
    }))
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_schema(&multi_schema).unwrap();

    // Empty type: count_pushdown == true, 0 entity gets, 0 batches pulled, count == 0.
    let q_empty: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Empty" },
        "steps": [],
        "terminal": { "kind": "count" },
        "explain": true
    }))
    .unwrap();
    let ans_empty = db.execute_query_spec(&q_empty, Default::default()).unwrap();
    assert_eq!(ans_empty.body, QueryAnswerBody::Count { count: 0 });
    let exp_empty = ans_empty.explain.as_ref().expect("explain requested");
    assert_eq!(exp_empty["count_pushdown"], serde_json::json!(true));
    assert_eq!(exp_empty["rows_scanned"], serde_json::json!(0));
    assert_eq!(exp_empty["batches_pulled"], serde_json::json!(0));

    // Seed Item (2 live + 1 trashed) and Tag (1 trashed-only).
    db.execute_batch(&[
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i1".into()),
            fields: vec![("title".into(), CanonicalValue::String("a".into()))],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i2".into()),
            fields: vec![("title".into(), CanonicalValue::String("b".into()))],
        },
        WireOp::Create {
            type_name: "Item".into(),
            external_id: Some("i3".into()),
            fields: vec![("title".into(), CanonicalValue::String("c".into()))],
        },
        WireOp::Trash { target: EntityTarget::ExternalId("i3".into()) },
        WireOp::Create {
            type_name: "Tag".into(),
            external_id: Some("t1".into()),
            fields: vec![("name".into(), CanonicalValue::String("x".into()))],
        },
        WireOp::Trash { target: EntityTarget::ExternalId("t1".into()) },
    ])
    .unwrap();

    // Trashed-only type (`Tag`): live == 0, with-trashed == 1, both O(log n) count_pushdown.
    let q_tag_live: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Tag" },
        "steps": [],
        "terminal": { "kind": "count" },
        "explain": true
    }))
    .unwrap();
    let q_tag_all: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Tag", "includeTrashed": true },
        "steps": [],
        "terminal": { "kind": "count" },
        "explain": true
    }))
    .unwrap();
    let a_tl = db.execute_query_spec(&q_tag_live, Default::default()).unwrap();
    assert_eq!(a_tl.body, QueryAnswerBody::Count { count: 0 });
    assert_eq!(a_tl.explain.as_ref().unwrap()["count_pushdown"], serde_json::json!(true));
    assert_eq!(a_tl.explain.as_ref().unwrap()["rows_scanned"], serde_json::json!(0));
    let a_ta = db.execute_query_spec(&q_tag_all, Default::default()).unwrap();
    assert_eq!(a_ta.body, QueryAnswerBody::Count { count: 1 });
    assert_eq!(a_ta.explain.as_ref().unwrap()["count_pushdown"], serde_json::json!(true));
    assert_eq!(a_ta.explain.as_ref().unwrap()["rows_scanned"], serde_json::json!(0));

    // Multi-type `Types` count + watch invalidation on Trash and Restore.
    let q_types_live: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "types", "typeNames": ["Item", "Tag"] },
        "steps": [],
        "terminal": { "kind": "count" },
        "explain": true
    }))
    .unwrap();
    let q_types_all: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "types", "typeNames": ["Item", "Tag"], "includeTrashed": true },
        "steps": [],
        "terminal": { "kind": "count" },
        "explain": true
    }))
    .unwrap();
    let a_ml = db.execute_query_spec(&q_types_live, Default::default()).unwrap();
    assert_eq!(a_ml.body, QueryAnswerBody::Count { count: 2 });
    assert_eq!(a_ml.explain.as_ref().unwrap()["count_pushdown"], serde_json::json!(true));
    assert_eq!(a_ml.explain.as_ref().unwrap()["rows_scanned"], serde_json::json!(0));
    assert_eq!(a_ml.explain.as_ref().unwrap()["batches_pulled"], serde_json::json!(0));

    let policy = WatchPolicy { min_gap_ms: 0, ..Default::default() };
    let (w_ml, r_ml) = db.register_query_watch(&q_types_live, policy, 1000).unwrap();
    let (w_ma, r_ma) = db.register_query_watch(&q_types_all, policy, 1000).unwrap();
    assert_eq!(r_ml.body, QueryAnswerBody::Count { count: 2 });
    assert_eq!(r_ma.body, QueryAnswerBody::Count { count: 4 });

    db.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("t1".into()) }]).unwrap();
    let tick = db.tick_watches(2000);
    assert!(tick.due_ids.contains(&w_ml), "multi-type live count watch must invalidate on Restore");
    assert!(tick.due_ids.contains(&w_ma), "multi-type with-trashed count watch must invalidate on Restore");
    let (ans_ml2, ch_ml2) = db.rerun_query_watch(w_ml, &q_types_live, 2000, 0).unwrap();
    assert!(ch_ml2);
    assert_eq!(ans_ml2.body, QueryAnswerBody::Count { count: 3 });

    db.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("i1".into()) }]).unwrap();
    let tick2 = db.tick_watches(3000);
    assert!(tick2.due_ids.contains(&w_ml), "multi-type live count watch must invalidate on Trash");
    assert!(tick2.due_ids.contains(&w_ma), "multi-type with-trashed count watch must invalidate on Trash");
    let (ans_ml3, ch_ml3) = db.rerun_query_watch(w_ml, &q_types_live, 3000, 0).unwrap();
    assert!(ch_ml3);
    assert_eq!(ans_ml3.body, QueryAnswerBody::Count { count: 2 });
}
