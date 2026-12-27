//! Deterministic CI operation-count assertions for `elmdb` v3 on `hardwood`.
//!
//! Holds the efficiency invariants by exact storage/crossing counts rather than wall-clock
//! timings:
//! - One snapshot and zero actor-thread hops per read operation on the reading thread.
//! - Zero redundant `meta["schema_epoch"]` descents when the snapshot sequence has not changed.
//! - `get(id)` / `get_field(id, field)` = 2 storage gets (`ext_id` + `entities`).
//! - Early stop on `exists` and `limit`, O(log n + page) keyset pagination near the end of a list.
//! - At most 1 primary-row fetch per returned row on index queries (zero duplicate/triple fetches).
//! - Indexed `Eq` count uses 0 row reads and 0 scans; untouched commits re-evaluate 0 watches.
//! - Multi-query thread-open inside one read-only `transact()` uses 1 snapshot.
//!
//! Run with: `cargo test -p elmdb --features op-counts --test read_counts`
#![cfg(feature = "op-counts")]

use std::sync::Mutex;

use elmdb::{
    CanonicalValue, Database, DrainDueWatch, EntityTarget, ExecBudgets, OpenOptions, QueryAnswerBody, QuerySpec,
    Schema, TransactOptions, WatchPolicy, WireOp,
};
use elmdb_hardwood::op_counts::{OpCounts, measure};
use serde_json::json;

/// Process-wide serialization lock so global `op_counts` counters never interleave across tests
/// when `cargo test` runs multiple test functions in parallel.
static COUNT_TEST_LOCK: Mutex<()> = Mutex::new(());

fn seed_fixture() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path(), OpenOptions::default()).expect("open");
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Item": {
                "fields": {
                    "tag": { "type": "string" },
                    "score": { "type": "integer" },
                    "body": { "type": "string" }
                },
                "indexes": {
                    "by_tag": { "kind": "value", "fields": ["tag"] },
                    "by_score": { "kind": "value", "fields": ["score"] }
                }
            },
            "Thread": {
                "fields": {
                    "topic": { "type": "string" }
                }
            },
            "Message": {
                "fields": {
                    "threadId": { "type": "string" },
                    "seq": { "type": "integer" },
                    "text": { "type": "string" }
                },
                "indexes": {
                    "by_thread_seq": { "kind": "value", "fields": ["threadId", "seq"] }
                }
            },
            "Other": {
                "fields": {
                    "note": { "type": "string" }
                }
            }
        },
        "relations": {
            "CONTAINS": {}
        }
    }))
    .expect("schema");
    db.set_schema(&schema).expect("set_schema");

    let mut ops = Vec::with_capacity(1150);
    for i in 0..1000i64 {
        let tag = if i % 20 == 0 { "hot" } else { "cold" };
        ops.push(WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("item-{i:04}")),
            fields: vec![
                ("tag".into(), CanonicalValue::String(tag.into())),
                ("score".into(), CanonicalValue::Int(i)),
                ("body".into(), CanonicalValue::String(format!("payload-{i:04}"))),
            ],
        });
    }
    ops.push(WireOp::Create {
        type_name: "Thread".into(),
        external_id: Some("thread-1".into()),
        fields: vec![("topic".into(), CanonicalValue::String("Architecture".into()))],
    });
    for i in 0..100i64 {
        ops.push(WireOp::Create {
            type_name: "Message".into(),
            external_id: Some(format!("msg-{i:03}")),
            fields: vec![
                ("threadId".into(), CanonicalValue::String("thread-1".into())),
                ("seq".into(), CanonicalValue::Int(i)),
                ("text".into(), CanonicalValue::String(format!("message body {i}"))),
            ],
        });
        ops.push(WireOp::Link {
            source: elmdb::EntityTarget::ExternalId("thread-1".into()),
            rel_kind: "CONTAINS".into(),
            target: elmdb::EntityTarget::ExternalId(format!("msg-{i:03}")),
            weight: None,
            info: None,
        });
    }
    db.execute_batch(&ops).expect("seed batch");

    // Warm one read so the thread-local reader handle (and schema cache) are initialized.
    let _ = db.get_row("item-0000").expect("warmup get");
    (dir, db)
}

fn spec(v: serde_json::Value) -> QuerySpec {
    serde_json::from_value(v).expect("valid QuerySpec")
}

fn log_counts(label: &str, c: OpCounts) {
    eprintln!(
        "[op-counts] {label}: snapshots={} actor_hops={} pages_read={} page_bytes={} partial_bytes={} \
         overflow_reads={} overflow_bytes={} hw_gets={} (meta={} ext_id={} entities={}) hw_scans={} scan_rows={} hw_counts={}",
        c.snapshots,
        c.actor_hops,
        c.pages_read,
        c.page_bytes,
        c.partial_bytes,
        c.overflow_reads,
        c.overflow_bytes,
        c.hw_gets,
        c.meta_gets,
        c.ext_id_gets,
        c.entity_gets,
        c.hw_scans,
        c.hw_scan_rows,
        c.hw_counts,
    );
}

#[test]
fn v3_read_and_watch_operation_counts_hold_invariants() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_dir, db) = seed_fixture();

    // 1. Point get (`get_row`, `get_canonical_row_resolved`, `get_field`):
    //    Use disjoint cold keys so `Snap::pages_read()` measures real page visits (not warm hits),
    //    verifying 1 snapshot, 0 actor hops on the owner thread, 0 meta descents, 2 storage gets.
    let (row, c_get) = measure(|| db.get_row("item-0500").expect("get_row"));
    assert!(row.is_some());
    log_counts("get_row", c_get);

    let (resolved, c_resolved) =
        measure(|| db.get_canonical_row_resolved("item-0750").expect("get_canonical_row_resolved"));
    assert!(resolved.is_some());
    log_counts("get_canonical_row_resolved", c_resolved);

    let (field, c_field) = measure(|| db.get_field("item-0250", "score").expect("get_field"));
    assert_eq!(field, Some(CanonicalValue::Int(250)));
    log_counts("get_field", c_field);

    // 2. Index `exists` early stop on 1,000 rows (cold snapshot meta cache + warm snapshot).
    let q_exists = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "tag", "value": "hot" } }
        ],
        "terminal": { "kind": "exists" }
    }));
    let (ans_exists_cold, c_exists_cold) =
        measure(|| db.execute_query_spec(&q_exists, ExecBudgets::default()).expect("exists cold"));
    assert!(matches!(ans_exists_cold.body, QueryAnswerBody::Exists { exists: true }));
    log_counts("index_exists(1000) [cold meta]", c_exists_cold);

    let (ans_exists, c_exists) =
        measure(|| db.execute_query_spec(&q_exists, ExecBudgets::default()).expect("exists warm"));
    assert!(matches!(ans_exists.body, QueryAnswerBody::Exists { exists: true }));
    log_counts("index_exists(1000)", c_exists);

    // The first of 100 outgoing peers is visible. Only the initial cursor
    // prefetch is needed, with or without a relation-kind prefix.
    for kinds in [vec![], vec!["CONTAINS"]] {
        let linked = spec(json!({
            "source": { "kind": "ids", "ids": ["thread-1"] },
            "steps": [{ "kind": "filter", "expr": { "op": "hasLink", "dir": "out", "relKinds": kinds } }],
            "terminal": { "kind": "exists" }
        }));
        let (ans, reads) = measure(|| db.execute_query_spec(&linked, ExecBudgets::default()).unwrap());
        assert!(matches!(ans.body, QueryAnswerBody::Exists { exists: true }));
        assert_eq!(reads.hw_scans, 1, "one adjacency seek: {reads:?}");
        assert!(reads.hw_scan_rows <= 2, "unexpected adjacency scan: {reads:?}");
    }

    // 3. Index `limit(5)` returning rows (non-covering: 1 entity_get per returned row).
    let q_limit_rows = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            { "kind": "orderSlice", "by": "field", "field": "score", "dir": "asc", "limit": 5 }
        ],
        "terminal": { "kind": "rows", "fields": ["score", "body"] }
    }));
    let (ans_lim, c_lim) =
        measure(|| db.execute_query_spec(&q_limit_rows, ExecBudgets::default()).expect("limit rows"));
    assert!(matches!(&ans_lim.body, QueryAnswerBody::Rows { rows } if rows.len() == 5));
    log_counts("index_limit_rows(5)", c_lim);

    // 3b. Index query returning IDs only (50 hits; baseline before per-index `store_ext_id` in postings).
    let q_index_ids = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "tag", "value": "hot" } }
        ],
        "terminal": { "kind": "ids" }
    }));
    let (ans_ids, c_ids) = measure(|| db.execute_query_spec(&q_index_ids, ExecBudgets::default()).expect("index ids"));
    assert!(matches!(&ans_ids.body, QueryAnswerBody::Ids { ids } if ids.len() == 50));
    log_counts("index_query_ids(hot=50)", c_ids);

    // 4. Non-covering filter + rows (must fetch each matching row at most once, never 2-3x).
    let q_filter_rows = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "tag", "value": "hot" } },
            { "kind": "filter", "expr": { "op": "range", "field": "score", "low": [800, true] } }
        ],
        "terminal": { "kind": "rows", "fields": ["tag", "score", "body"] }
    }));
    let (ans_flt, c_flt) =
        measure(|| db.execute_query_spec(&q_filter_rows, ExecBudgets::default()).expect("filter rows"));
    let hot_count = 50u64; // 1000 / 20 = 50 hot items
    assert!(matches!(&ans_flt.body, QueryAnswerBody::Rows { rows } if rows.len() == 10)); // 800, 820, ..., 980
    log_counts("filter_and_rows(50->10)", c_flt);

    // 5. Pagination near the end of a 1,000-row list via keyset `after` cursor (O(log n + page), 0 entity_gets).
    let q_page_end = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            {
                "kind": "orderSlice",
                "by": "field",
                "field": "score",
                "dir": "asc",
                "afterValue": 979,
                "afterId": "item-0979",
                "limit": 10
            }
        ],
        "terminal": { "kind": "rows", "fields": ["score"] }
    }));
    let (ans_page, c_page) =
        measure(|| db.execute_query_spec(&q_page_end, ExecBudgets::default()).expect("page near end"));
    assert!(matches!(&ans_page.body, QueryAnswerBody::Rows { rows } if rows.len() == 10));
    log_counts("page_near_end_keyset(980..990/1000)", c_page);

    // 5b. Pagination near the end via rank/select `offset: 980, limit: 10` on Value index (rows & ids).
    let q_page_offset_rows = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            {
                "kind": "orderSlice",
                "by": "field",
                "field": "score",
                "dir": "asc",
                "offset": 980,
                "limit": 10
            }
        ],
        "terminal": { "kind": "rows", "fields": ["score"] }
    }));
    let (ans_page_off_rows, c_page_off_rows) =
        measure(|| db.execute_query_spec(&q_page_offset_rows, ExecBudgets::default()).expect("page offset rows"));
    assert_eq!(ans_page_off_rows.body, ans_page.body, "offset 980 rows must match keyset after 979 identically");
    log_counts("page_near_end_offset_rows(980..990/1000)", c_page_off_rows);

    let q_page_offset_ids = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            {
                "kind": "orderSlice",
                "by": "field",
                "field": "score",
                "dir": "asc",
                "offset": 980,
                "limit": 10
            }
        ],
        "terminal": { "kind": "ids" }
    }));
    let (ans_page_off_ids, c_page_off_ids) =
        measure(|| db.execute_query_spec(&q_page_offset_ids, ExecBudgets::default()).expect("page offset ids"));
    let expected_ids: Vec<String> = (980..990).map(|i| format!("item-{i:04}")).collect();
    assert_eq!(ans_page_off_ids.body, QueryAnswerBody::Ids { ids: expected_ids });
    log_counts("page_near_end_offset_ids(980..990/1000)", c_page_off_ids);

    // 5c. Pagination near the end via rank/select `offset: 980, limit: 10` on TAG_TYPE_LIVE EntityKey(Desc).
    let q_page_type_desc = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            {
                "kind": "orderSlice",
                "by": "entityKey",
                "dir": "desc",
                "offset": 980,
                "limit": 10
            }
        ],
        "terminal": { "kind": "ids" }
    }));
    let (ans_page_type_desc, c_page_type_desc) =
        measure(|| db.execute_query_spec(&q_page_type_desc, ExecBudgets::default()).expect("page type desc"));
    assert!(matches!(&ans_page_type_desc.body, QueryAnswerBody::Ids { ids } if ids.len() == 10));
    log_counts("page_near_end_offset_type_desc(980..990/1000)", c_page_type_desc);

    // 6. Indexed `Eq` count (0 row reads, 0 scans).
    let q_count_eq = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "tag", "value": "hot" } }
        ],
        "terminal": { "kind": "count" }
    }));
    let (ans_cnt_eq, c_cnt_eq) =
        measure(|| db.execute_query_spec(&q_count_eq, ExecBudgets::default()).expect("count eq"));
    assert!(matches!(ans_cnt_eq.body, QueryAnswerBody::Count { count } if count == hot_count));
    log_counts("indexed_count_eq(hot=50)", c_cnt_eq);

    // 7. Type count via Trash-in-key (`TAG_TYPE_LIVE` / `TAG_TYPE_TRASHED` `count_in` — O(log n), 0 row reads).
    let q_type_cnt = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [],
        "terminal": { "kind": "count" }
    }));
    let (ans_type_cnt, c_type_cnt) =
        measure(|| db.execute_query_spec(&q_type_cnt, ExecBudgets::default()).expect("type count"));
    assert!(matches!(ans_type_cnt.body, QueryAnswerBody::Count { count: 1000 }));
    log_counts("type_count(1000)", c_type_cnt);

    let q_type_cnt_trashed = spec(json!({
        "source": { "kind": "type", "typeName": "Item", "includeTrashed": true },
        "steps": [],
        "terminal": { "kind": "count" }
    }));
    let (ans_type_cnt_trashed, c_type_cnt_trashed) = measure(|| {
        db.execute_query_spec(&q_type_cnt_trashed, ExecBudgets::default()).expect("type count with trashed")
    });
    assert!(matches!(ans_type_cnt_trashed.body, QueryAnswerBody::Count { count: 1000 }));
    log_counts("type_count_with_trashed(1000)", c_type_cnt_trashed);

    // 8a. Thread-open multi-query read inside ONE zero-hop `read_scoped()` (1 snapshot, 0 actor hops).
    let q_thread_msgs = spec(json!({
        "source": { "kind": "ids", "ids": ["thread-1"] },
        "steps": [
            { "kind": "hops", "relKinds": ["CONTAINS"], "dir": "out", "minHops": 1, "maxHops": 1 }
        ],
        "terminal": { "kind": "rows", "fields": ["threadId", "seq", "text"] }
    }));
    let ((thread_row_ro, msgs_ans_ro), c_thread_ro) = measure(|| {
        db.read_scoped(|ro| {
            let t = ro.get_row("thread-1")?;
            let m = ro.execute_query_spec(&q_thread_msgs, ExecBudgets::default())?;
            Ok((t, m))
        })
        .expect("read_scoped thread open")
    });
    assert!(thread_row_ro.is_some());
    assert!(matches!(&msgs_ans_ro.body, QueryAnswerBody::Rows { rows } if rows.len() == 100));
    log_counts("thread_open_in_read_scoped(100 msgs)", c_thread_ro);

    // 8b. Thread-open inside read-only `transact_scoped()` (1 snapshot; lazy unit stays on actor thread).
    let ((thread_row, msgs_ans), c_thread) = measure(|| {
        db.transact_scoped(TransactOptions::default(), || {
            let t = db.get_row("thread-1")?;
            let m = db.execute_query_spec(&q_thread_msgs, ExecBudgets::default())?;
            Ok((t, m))
        })
        .expect("read-only transact thread open")
    });
    assert!(thread_row.is_some());
    assert!(matches!(&msgs_ans.body, QueryAnswerBody::Rows { rows } if rows.len() == 100));
    log_counts("thread_open_in_ro_transact(100 msgs)", c_thread);

    // 9. Watch untouched-commit invariant: a commit outside the watched range re-evaluates 0 watches.
    let (_wid, _init_ans) = db.register_query_watch(&q_count_eq, WatchPolicy::default(), 1000).expect("register watch");
    db.execute_batch(&[WireOp::Create {
        type_name: "Other".into(),
        external_id: Some("other-1".into()),
        fields: vec![("note".into(), CanonicalValue::String("unrelated".into()))],
    }])
    .expect("unrelated commit");
    let (next_due, c_watch) = measure(|| db.next_due_watch(2000, 0));
    assert!(
        next_due.watch_id.is_none() && next_due.settled,
        "unrelated commit must re-evaluate 0 watches, got {next_due:?}"
    );
    log_counts("watch_poll_after_unrelated_commit", c_watch);

    // 9b. Closure watch (`read_tracked` + `Db::changes`): unrelated commit does 0 snapshots & 0 page reads.
    let (cw_val, _cw_seq) =
        db.read_tracked_watch(1, |ro| ro.get_row("item-0000")).expect("register tracked closure watch");
    assert!(cw_val.is_some());
    db.execute_batch(&[WireOp::Create {
        type_name: "Other".into(),
        external_id: Some("other-2".into()),
        fields: vec![("note".into(), CanonicalValue::String("still-unrelated".into()))],
    }])
    .expect("unrelated commit 2");
    let (cw_changed, c_closure_watch) = measure(|| db.tracked_watch_changed(1).expect("tracked_watch_changed"));
    assert!(!cw_changed, "unrelated commit must not dirty tracked closure watch");
    log_counts("closure_watch_check_after_unrelated_commit", c_closure_watch);
    assert!(db.unregister_tracked_watch(1));

    // 10. `stats()` single snapshot + 0 actor hops.
    let (_st, c_stats) = measure(|| db.stats().expect("stats"));
    log_counts("stats", c_stats);

    // --- Target assertions (operation counts AND `hardwood::Snap::pages_read()` bounds) ---
    assert_eq!(c_get.snapshots, 1, "get_row must open 1 snapshot: {c_get:?}");
    assert_eq!(c_get.actor_hops, 0, "get_row on reading thread must do 0 actor hops: {c_get:?}");
    assert_eq!(c_get.meta_gets, 0, "get_row must skip meta schema_epoch descent: {c_get:?}");
    assert_eq!(c_get.hw_gets, 2, "get_row must do exactly 2 gets (ext_id + entities): {c_get:?}");
    assert!(c_get.pages_read > 0 && c_get.pages_read <= 6, "get_row must read O(log n) cold pages: {c_get:?}");

    assert_eq!(c_resolved.snapshots, 1, "get_canonical_row_resolved snapshots: {c_resolved:?}");
    assert_eq!(c_resolved.actor_hops, 0, "get_canonical_row_resolved actor_hops: {c_resolved:?}");
    assert_eq!(c_resolved.meta_gets, 0, "get_canonical_row_resolved meta_gets: {c_resolved:?}");
    assert_eq!(c_resolved.hw_gets, 2, "get_canonical_row_resolved hw_gets: {c_resolved:?}");
    assert!(
        c_resolved.pages_read > 0 && c_resolved.pages_read <= 6,
        "get_canonical_row_resolved cold pages_read: {c_resolved:?}"
    );

    assert_eq!(c_field.snapshots, 1, "get_field snapshots: {c_field:?}");
    assert_eq!(c_field.actor_hops, 0, "get_field actor_hops: {c_field:?}");
    assert_eq!(c_field.meta_gets, 0, "get_field meta_gets: {c_field:?}");
    assert_eq!(c_field.hw_gets, 2, "get_field hw_gets: {c_field:?}");
    assert!(c_field.pages_read > 0 && c_field.pages_read <= 6, "get_field cold pages_read: {c_field:?}");

    assert_eq!(c_exists_cold.snapshots, 1, "index_exists(cold) snapshots: {c_exists_cold:?}");
    assert_eq!(c_exists_cold.actor_hops, 0, "index_exists(cold) actor_hops: {c_exists_cold:?}");
    assert!(c_exists_cold.meta_gets <= 3, "index_exists(cold) meta_gets: {c_exists_cold:?}");
    assert_eq!(c_exists_cold.entity_gets, 0, "index_exists(cold) must read 0 entity rows: {c_exists_cold:?}");
    assert!(c_exists_cold.pages_read <= 6, "index_exists(cold) pages_read: {c_exists_cold:?}");

    assert_eq!(c_exists.snapshots, 1, "index_exists snapshots: {c_exists:?}");
    assert_eq!(c_exists.actor_hops, 0, "index_exists actor_hops: {c_exists:?}");
    assert_eq!(c_exists.meta_gets, 0, "index_exists meta_gets: {c_exists:?}");
    assert_eq!(c_exists.entity_gets, 0, "index_exists must read 0 entity rows: {c_exists:?}");
    assert!(c_exists.hw_scan_rows <= 4, "index_exists must stop early: {c_exists:?}");
    assert!(c_exists.pages_read <= 4, "index_exists pages_read: {c_exists:?}");

    assert_eq!(c_lim.snapshots, 1, "index_limit_rows snapshots: {c_lim:?}");
    assert_eq!(c_lim.actor_hops, 0, "index_limit_rows actor_hops: {c_lim:?}");
    assert_eq!(c_lim.meta_gets, 0, "index_limit_rows meta_gets: {c_lim:?}");
    assert_eq!(c_lim.entity_gets, 5, "index_limit_rows(5) must read at most 1 entity per row: {c_lim:?}");
    assert!(c_lim.hw_scan_rows <= 16, "index_limit_rows(5) must stop early: {c_lim:?}");
    assert!(c_lim.pages_read <= 12, "index_limit_rows(5) pages_read: {c_lim:?}");

    assert_eq!(c_flt.snapshots, 1, "filter_and_rows snapshots: {c_flt:?}");
    assert_eq!(c_flt.actor_hops, 0, "filter_and_rows actor_hops: {c_flt:?}");
    assert_eq!(c_flt.meta_gets, 0, "filter_and_rows meta_gets: {c_flt:?}");
    assert!(
        c_flt.entity_gets <= hot_count,
        "filter_and_rows must never fetch the same candidate row twice (got {} for {} candidates): {c_flt:?}",
        c_flt.entity_gets,
        hot_count,
    );
    assert!(c_flt.pages_read <= 40, "filter_and_rows pages_read: {c_flt:?}");

    assert_eq!(c_page.snapshots, 1, "page_near_end_keyset snapshots: {c_page:?}");
    assert_eq!(c_page.actor_hops, 0, "page_near_end_keyset actor_hops: {c_page:?}");
    assert_eq!(c_page.meta_gets, 0, "page_near_end_keyset meta_gets: {c_page:?}");
    assert_eq!(
        c_page.entity_gets, 0,
        "covering keyset page_near_end(10 rows) with store_ext_id must read 0 entity rows: {c_page:?}"
    );
    assert!(c_page.hw_scan_rows <= 32, "page_near_end must seek O(log n + page), not walk 980 rows: {c_page:?}");
    assert!(c_page.pages_read <= 10, "page_near_end_keyset pages_read: {c_page:?}");

    assert_eq!(c_page_off_rows.snapshots, 1, "page_near_end_offset_rows snapshots: {c_page_off_rows:?}");
    assert_eq!(c_page_off_rows.actor_hops, 0, "page_near_end_offset_rows actor_hops: {c_page_off_rows:?}");
    assert_eq!(c_page_off_rows.meta_gets, 0, "page_near_end_offset_rows meta_gets: {c_page_off_rows:?}");
    assert_eq!(
        c_page_off_rows.entity_gets, 0,
        "page_near_end_offset_rows must read 0 entity rows: {c_page_off_rows:?}"
    );
    assert_eq!(c_page_off_rows.ext_id_gets, 0, "page_near_end_offset_rows must do 0 ext_id gets: {c_page_off_rows:?}");
    assert!(
        c_page_off_rows.hw_scan_rows <= 16,
        "page_near_end_offset_rows must jump via rank/select O(log n + page), not walk 980 rows: {c_page_off_rows:?}"
    );
    assert!(c_page_off_rows.pages_read <= 10, "page_near_end_offset_rows pages_read: {c_page_off_rows:?}");

    assert_eq!(c_page_off_ids.snapshots, 1, "page_near_end_offset_ids snapshots: {c_page_off_ids:?}");
    assert_eq!(c_page_off_ids.actor_hops, 0, "page_near_end_offset_ids actor_hops: {c_page_off_ids:?}");
    assert_eq!(c_page_off_ids.meta_gets, 0, "page_near_end_offset_ids meta_gets: {c_page_off_ids:?}");
    assert_eq!(c_page_off_ids.entity_gets, 0, "page_near_end_offset_ids must read 0 entity rows: {c_page_off_ids:?}");
    assert_eq!(c_page_off_ids.ext_id_gets, 0, "page_near_end_offset_ids must do 0 ext_id gets: {c_page_off_ids:?}");
    assert!(
        c_page_off_ids.hw_scan_rows <= 16,
        "page_near_end_offset_ids must jump via rank/select O(log n + page): {c_page_off_ids:?}"
    );
    assert!(c_page_off_ids.pages_read <= 10, "page_near_end_offset_ids pages_read: {c_page_off_ids:?}");

    assert_eq!(c_page_type_desc.snapshots, 1, "page_near_end_offset_type_desc snapshots: {c_page_type_desc:?}");
    assert_eq!(c_page_type_desc.actor_hops, 0, "page_near_end_offset_type_desc actor_hops: {c_page_type_desc:?}");
    assert!(
        c_page_type_desc.hw_scan_rows <= 16,
        "page_near_end_offset_type_desc must jump via rank/select O(log n + page): {c_page_type_desc:?}"
    );
    assert!(c_page_type_desc.pages_read <= 14, "page_near_end_offset_type_desc pages_read: {c_page_type_desc:?}");

    assert_eq!(c_cnt_eq.snapshots, 1, "indexed_count_eq snapshots: {c_cnt_eq:?}");
    assert_eq!(c_cnt_eq.actor_hops, 0, "indexed_count_eq actor_hops: {c_cnt_eq:?}");
    assert_eq!(c_cnt_eq.meta_gets, 0, "indexed_count_eq meta_gets: {c_cnt_eq:?}");
    assert_eq!(c_cnt_eq.entity_gets, 0, "indexed_count_eq must read 0 entity rows: {c_cnt_eq:?}");
    assert_eq!(c_cnt_eq.hw_scan_rows, 0, "indexed_count_eq must scan 0 rows: {c_cnt_eq:?}");
    assert!(c_cnt_eq.pages_read <= 4, "indexed_count_eq pages_read: {c_cnt_eq:?}");

    assert_eq!(c_type_cnt.snapshots, 1, "type_count snapshots: {c_type_cnt:?}");
    assert_eq!(c_type_cnt.actor_hops, 0, "type_count actor_hops: {c_type_cnt:?}");
    assert_eq!(c_type_cnt.meta_gets, 0, "type_count meta_gets: {c_type_cnt:?}");
    assert_eq!(c_type_cnt.hw_gets, 0, "type_count must read 0 rows (trash-in-key): {c_type_cnt:?}");
    assert_eq!(c_type_cnt.hw_scans, 0, "type_count must do 0 scans (O(log n) count_in): {c_type_cnt:?}");
    assert_eq!(c_type_cnt.hw_counts, 1, "type_count must issue 1 count_in on TAG_TYPE_LIVE: {c_type_cnt:?}");
    assert!(c_type_cnt.pages_read <= 4, "type_count must visit O(log n) pages: {c_type_cnt:?}");

    assert_eq!(c_type_cnt_trashed.snapshots, 1, "type_count_with_trashed snapshots: {c_type_cnt_trashed:?}");
    assert_eq!(c_type_cnt_trashed.actor_hops, 0, "type_count_with_trashed actor_hops: {c_type_cnt_trashed:?}");
    assert_eq!(c_type_cnt_trashed.hw_gets, 0, "type_count_with_trashed hw_gets: {c_type_cnt_trashed:?}");
    assert_eq!(c_type_cnt_trashed.hw_scans, 0, "type_count_with_trashed hw_scans: {c_type_cnt_trashed:?}");
    assert_eq!(
        c_type_cnt_trashed.hw_counts, 2,
        "type_count_with_trashed must issue 2 count_in (live + trashed): {c_type_cnt_trashed:?}"
    );
    assert!(c_type_cnt_trashed.pages_read <= 6, "type_count_with_trashed pages_read: {c_type_cnt_trashed:?}");

    assert_eq!(c_ids.snapshots, 1, "index_query_ids snapshots: {c_ids:?}");
    assert_eq!(c_ids.actor_hops, 0, "index_query_ids actor_hops: {c_ids:?}");
    assert_eq!(c_ids.meta_gets, 0, "index_query_ids meta_gets: {c_ids:?}");
    assert_eq!(c_ids.entity_gets, 0, "index_query_ids with store_ext_id must read 0 entity rows: {c_ids:?}");
    assert_eq!(c_ids.ext_id_gets, 0, "index_query_ids with store_ext_id must do 0 ext_id gets: {c_ids:?}");
    assert!(c_ids.pages_read <= 6, "index_query_ids pages_read must be O(log n + hits): {c_ids:?}");

    assert_eq!(c_thread_ro.snapshots, 1, "thread_open in read_scoped must open 1 snapshot: {c_thread_ro:?}");
    assert_eq!(c_thread_ro.actor_hops, 0, "thread_open in read_scoped must do 0 actor hops: {c_thread_ro:?}");
    assert!(c_thread_ro.pages_read <= 20, "thread_open_in_read_scoped(100 short msgs) pages_read: {c_thread_ro:?}");
    assert!(
        c_thread_ro.entity_gets <= 102,
        "thread_open_in_read_scoped(100 msgs) must not double-fetch messages (got {}): {c_thread_ro:?}",
        c_thread_ro.entity_gets
    );

    assert_eq!(c_thread.snapshots, 1, "thread_open in read-only transact must open 1 snapshot: {c_thread:?}");
    assert!(
        c_thread.entity_gets <= 102,
        "thread_open(100 msgs) must not double-fetch messages (got {}): {c_thread:?}",
        c_thread.entity_gets
    );
    assert_eq!(c_watch.snapshots, 0, "untouched commit must open 0 snapshots on watch poll: {c_watch:?}");
    assert_eq!(c_watch.actor_hops, 0, "untouched commit must do 0 actor hops on watch poll: {c_watch:?}");
    assert_eq!(c_watch.entity_gets, 0, "untouched commit must re-evaluate 0 watches (0 entity gets): {c_watch:?}");
    assert_eq!(c_watch.pages_read, 0, "untouched commit must read 0 pages on watch poll: {c_watch:?}");

    assert_eq!(
        c_closure_watch.snapshots, 0,
        "unrelated commit must open 0 snapshots on tracked closure watch check: {c_closure_watch:?}"
    );
    assert_eq!(
        c_closure_watch.entity_gets, 0,
        "unrelated commit must do 0 entity gets on tracked closure watch check: {c_closure_watch:?}"
    );
    assert_eq!(
        c_closure_watch.pages_read, 0,
        "unrelated commit must read 0 pages on tracked closure watch check: {c_closure_watch:?}"
    );

    assert_eq!(c_stats.snapshots, 1, "stats snapshots: {c_stats:?}");
    // The free page count needs the writer lock, so one hop asks for it off the calling thread.
    assert_eq!(c_stats.actor_hops, 1, "stats actor_hops: {c_stats:?}");
    assert_eq!(c_stats.meta_gets, 0, "stats meta_gets: {c_stats:?}");
    assert_eq!(c_stats.hw_scans, 0, "stats must count types via O(log n) count_in, not full scans: {c_stats:?}");
    assert_eq!(
        c_stats.hw_counts, 8,
        "stats must issue 2 count_in (live + trashed) per declared type (4*2=8): {c_stats:?}"
    );
    assert!(c_stats.pages_read <= 8, "stats pages_read: {c_stats:?}");

    db.close().expect("close");
}

#[test]
fn any_number_of_closure_watches_read_the_journal_once_for_commits_from_elsewhere() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (dir, db) = seed_fixture();
    let items = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [],
        "terminal": { "kind": "count" }
    }));
    let watch = |id| db.read_tracked_watch(id, |ro| ro.execute_query_spec(&items, ExecBudgets::default())).unwrap();
    let write = |type_name: &str, ext_id: &str, fields: Vec<(String, CanonicalValue)>| {
        db.execute_batch(&[WireOp::Create { type_name: type_name.into(), external_id: Some(ext_id.into()), fields }])
            .unwrap();
    };
    let text = || CanonicalValue::String("x".into());
    for id in 0..8 {
        watch(id);
    }
    // One more is a commit behind the others.
    write("Other", "o-late", vec![("note".into(), text())]);
    watch(8);
    write("Other", "o-later", vec![("note".into(), text())]);

    let (changed, counts) = measure(|| (0..9).map(|id| db.tracked_watch_changed(id).unwrap()).collect::<Vec<_>>());
    assert_eq!(changed, [false; 9], "no item changed");
    assert_eq!(counts.journal_reads, 1, "{counts:?}");
    let (_, counts) = measure(|| (0..9).for_each(|id| assert!(!db.tracked_watch_changed(id).unwrap())));
    assert_eq!(counts.journal_reads, 0, "nothing was committed since: {counts:?}");

    write(
        "Item",
        "i-new",
        vec![("tag".into(), text()), ("score".into(), CanonicalValue::Int(1)), ("body".into(), text())],
    );
    let (changed, counts) = measure(|| (0..9).map(|id| db.tracked_watch_changed(id).unwrap()).collect::<Vec<_>>());
    assert_eq!(changed, [true; 9]);
    assert_eq!(counts.journal_reads, 0, "this process knows what it changed itself: {counts:?}");

    for id in 0..9 {
        watch(id);
    }
    let elsewhere = elmdb_hardwood::HardwoodStore::open_existing(dir.path()).unwrap();
    elsewhere.write(|tx| tx.put(b"elsewhere", b"k", b"v").map_err(elmdb_hardwood::HardwoodError::from)).unwrap();
    let (changed, counts) = measure(|| (0..9).map(|id| db.tracked_watch_changed(id).unwrap()).collect::<Vec<_>>());
    assert_eq!(changed, [false; 9]);
    assert_eq!(counts.journal_reads, 1, "only the journal tells of a commit from elsewhere: {counts:?}");
    db.close().unwrap();
}

#[test]
fn a_closure_watch_reads_no_journal_for_the_commits_of_its_own_process() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_dir, db) = seed_fixture();
    db.read_tracked_watch(1, |ro| ro.get_row("item-0007")).unwrap();
    let patch = |id: &str, score| {
        let fields = vec![("score".into(), CanonicalValue::Int(score))];
        db.execute_batch(&[WireOp::Patch { target: EntityTarget::ExternalId(id.into()), fields }]).unwrap();
    };
    patch("item-0100", 1);
    assert!(!db.tracked_watch_changed(1).unwrap());
    let ((), counts) = measure(|| {
        for n in 0..100 {
            patch(&format!("item-{:04}", 200 + n), n);
            assert!(!db.tracked_watch_changed(1).unwrap(), "commit {n}");
        }
    });
    assert_eq!(counts.journal_reads, 0, "{counts:?}");
    let (changed, counts) = measure(|| {
        patch("item-0007", -1);
        db.tracked_watch_changed(1).unwrap()
    });
    assert!(changed);
    assert_eq!(counts.journal_reads, 0, "{counts:?}");
    db.close().unwrap();
}

#[test]
fn writes_that_need_no_answer_cross_to_the_storage_thread_in_batches() {
    use elmdb_storage::{DbFlags, KvMut, KvRead, KvStore, KvWrite};
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let store = elmdb_hardwood::HardwoodKvStore::open(dir.path(), false).unwrap();
    let mut tx = store.begin_write().unwrap();
    let items = tx.open_subdb("items", DbFlags::DEFAULT).unwrap();
    let ((), counts) = measure(|| {
        for n in 0..2000u32 {
            tx.put(items, &n.to_be_bytes(), b"v").unwrap();
            tx.remove(items, &n.wrapping_sub(7).to_be_bytes()).unwrap();
        }
        assert_eq!(tx.entries(items).unwrap(), 7);
    });
    assert!(counts.actor_hops <= 10, "4000 writes and a read: {counts:?}");
    tx.commit().unwrap();
    store.close();
}

#[test]
fn trash_and_restore_invalidate_both_live_and_with_trashed_count_watches() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_dir, db) = seed_fixture();

    let q_live = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [],
        "terminal": { "kind": "count" }
    }));
    let q_with_trashed = spec(json!({
        "source": { "kind": "type", "typeName": "Item", "includeTrashed": true },
        "steps": [],
        "terminal": { "kind": "count" }
    }));

    let (w_live, init_live) = db.register_query_watch(&q_live, WatchPolicy::default(), 1000).expect("reg live");
    let (w_all, init_all) =
        db.register_query_watch(&q_with_trashed, WatchPolicy::default(), 1000).expect("reg with_trashed");
    assert!(matches!(init_live.body, QueryAnswerBody::Count { count: 1000 }));
    assert!(matches!(init_all.body, QueryAnswerBody::Count { count: 1000 }));

    // 1. Trash one Item: BOTH watches (live AND with-trashed) MUST be marked dirty/invalidated!
    db.execute_batch(&[WireOp::Trash { target: elmdb::EntityTarget::ExternalId("item-0001".into()) }]).expect("trash");
    assert!(db.check(None).expect("check after trash").clean, "bijection check must be clean after Trash");

    let mut dirty_after_trash = Vec::new();
    for _ in 0..4 {
        let due = db.next_due_watch(2000, 0);
        let Some(wid) = due.watch_id else { break };
        dirty_after_trash.push(wid);
        let q = if wid == w_live { &q_live } else { &q_with_trashed };
        let (ans, changed) = db.rerun_query_watch(wid, q, 2000, 0).expect("rerun after trash");
        if wid == w_live {
            assert!(changed, "live count watch must report changed=true after Trash");
            assert!(
                matches!(ans.body, QueryAnswerBody::Count { count: 999 }),
                "live count watch must emit 999 after Trash, got {ans:?}"
            );
        } else {
            assert!(
                matches!(ans.body, QueryAnswerBody::Count { count: 1000 }),
                "with-trashed count watch must still see 1000 after Trash, got {ans:?}"
            );
        }
    }
    assert!(
        dirty_after_trash.contains(&w_live) && dirty_after_trash.contains(&w_all),
        "Trash MUST invalidate BOTH live ({w_live:?}) and with-trashed ({w_all:?}) count watches; got {dirty_after_trash:?}"
    );
    assert!(matches!(
        db.execute_query_spec(&q_live, ExecBudgets::default()).expect("live count").body,
        QueryAnswerBody::Count { count: 999 }
    ));
    assert!(matches!(
        db.execute_query_spec(&q_with_trashed, ExecBudgets::default()).expect("all count").body,
        QueryAnswerBody::Count { count: 1000 }
    ));

    // 2. Restore that Item: BOTH watches MUST be marked dirty/invalidated again!
    db.execute_batch(&[WireOp::Restore { target: elmdb::EntityTarget::ExternalId("item-0001".into()) }])
        .expect("restore");
    assert!(db.check(None).expect("check after restore").clean, "bijection check must be clean after Restore");

    let mut dirty_after_restore = Vec::new();
    for _ in 0..4 {
        let due = db.next_due_watch(3000, 0);
        let Some(wid) = due.watch_id else { break };
        dirty_after_restore.push(wid);
        let q = if wid == w_live { &q_live } else { &q_with_trashed };
        let (ans, changed) = db.rerun_query_watch(wid, q, 3000, 0).expect("rerun after restore");
        if wid == w_live {
            assert!(changed, "live count watch must report changed=true after Restore");
            assert!(
                matches!(ans.body, QueryAnswerBody::Count { count: 1000 }),
                "live count watch must emit 1000 after Restore, got {ans:?}"
            );
        } else {
            assert!(
                matches!(ans.body, QueryAnswerBody::Count { count: 1000 }),
                "with-trashed count watch must still see 1000 after Restore, got {ans:?}"
            );
        }
    }
    assert!(
        dirty_after_restore.contains(&w_live) && dirty_after_restore.contains(&w_all),
        "Restore MUST invalidate BOTH live ({w_live:?}) and with-trashed ({w_all:?}) count watches; got {dirty_after_restore:?}"
    );

    // 3. Non-empty trashed count: verify O(log n) `count_in` with both live and trashed partitions non-empty.
    db.execute_batch(&[
        WireOp::Trash { target: elmdb::EntityTarget::ExternalId("item-0000".into()) },
        WireOp::Trash { target: elmdb::EntityTarget::ExternalId("item-0002".into()) },
        WireOp::Trash { target: elmdb::EntityTarget::ExternalId("item-0003".into()) },
    ])
    .expect("trash 3 items");
    let (ans_live_after, c_live_after) =
        measure(|| db.execute_query_spec(&q_live, ExecBudgets::default()).expect("live count with trashed present"));
    assert!(matches!(ans_live_after.body, QueryAnswerBody::Count { count: 997 }));
    assert_eq!(c_live_after.entity_gets, 0);
    assert!(c_live_after.meta_gets <= 1);
    assert_eq!(c_live_after.hw_scans, 0);
    assert_eq!(c_live_after.hw_counts, 1);
    assert!(c_live_after.pages_read <= 5);

    let (ans_all_after, c_all_after) = measure(|| {
        db.execute_query_spec(&q_with_trashed, ExecBudgets::default()).expect("all count with trashed present")
    });
    assert!(matches!(ans_all_after.body, QueryAnswerBody::Count { count: 1000 }));
    assert_eq!(c_all_after.hw_gets, 0);
    assert_eq!(c_all_after.hw_scans, 0);
    assert_eq!(c_all_after.hw_counts, 2);
    assert!(c_all_after.pages_read <= 6);

    // 4. Live `TypeScan` with trashed items skips row headers (`exists()` does 0 `entity_gets`).
    let q_live_type_exists = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [],
        "terminal": { "kind": "exists" }
    }));
    let (ans_ex, c_ex) =
        measure(|| db.execute_query_spec(&q_live_type_exists, ExecBudgets::default()).expect("live type exists"));
    assert!(matches!(ans_ex.body, QueryAnswerBody::Exists { exists: true }));
    assert_eq!(c_ex.entity_gets, 0, "live TypeScan exists must read 0 entity headers: {c_ex:?}");
    assert_eq!(c_ex.snapshots, 1);
    assert_eq!(c_ex.actor_hops, 0);

    db.close().expect("close");
}

#[test]
fn rank_select_and_second_thread_readers_are_zero_hop_o_log_n() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    use elmdb_hardwood::HardwoodKvStore;
    use elmdb_storage::{DbFlags, KvMut, KvRead, KvStore, KvWrite};

    let dir = tempfile::tempdir().expect("tempdir");
    let store = HardwoodKvStore::open(dir.path(), false).expect("open store");
    let tree = {
        let mut tx = store.begin_write().expect("begin_write");
        let h = tx.open_subdb("ranked", DbFlags::DEFAULT).expect("open_subdb");
        for i in 0u32..1000 {
            tx.put(h, &i.to_be_bytes(), &i.to_le_bytes()).expect("put");
        }
        let _ = tx.commit().expect("commit");
        h
    };

    // Warm main thread reader, then verify O(log n) rank/select takes 1 snapshot, 0 hops, 0 scans, 2 counts.
    store.with_read(|ro| ro.entries(tree)).expect("warm");
    let ((rank_980, sel_980), c_rs) = measure(|| {
        store
            .with_read(|ro| -> Result<_, elmdb_storage::StorageError> {
                let r = ro.rank(tree, &980u32.to_be_bytes())?;
                let s = ro.select(tree, 980)?.map(|opt| opt.map(|(k, v)| (k.into_owned(), v.into_owned())));
                Ok((r, s))
            })
            .expect("rank/select")
    });
    log_counts("rank_and_select(980/1000)", c_rs);
    assert_eq!(rank_980, Some(980));
    assert_eq!(sel_980, Some(Some((980u32.to_be_bytes().to_vec(), 980u32.to_le_bytes().to_vec()))));
    assert_eq!(c_rs.snapshots, 1);
    assert_eq!(c_rs.actor_hops, 0);
    assert_eq!(c_rs.hw_gets, 0);
    assert_eq!(c_rs.hw_scans, 0);
    assert_eq!(c_rs.hw_counts, 2);
    assert!(c_rs.pages_read <= 6, "rank+select must visit O(log n) pages: {c_rs:?}");

    // Two-case reader policy (C2): a non-owner worker thread routes through the actor instead of
    // caching a TLS `hardwood::Db` handle (1 snapshot, 0 leaked `own-*` session files).
    let store_worker = store.clone();
    let worker_counts = std::thread::spawn(move || {
        let (val, c) = measure(|| {
            store_worker
                .with_read(|ro| {
                    Ok::<_, elmdb_storage::StorageError>(ro.get(tree, &999u32.to_be_bytes())?.map(|v| v.into_owned()))
                })
                .expect("worker read")
        });
        assert_eq!(val, Some(999u32.to_le_bytes().to_vec()));
        c
    })
    .join()
    .expect("join worker");
    log_counts("worker_thread_get", worker_counts);
    assert_eq!(worker_counts.snapshots, 1);
    assert!(worker_counts.actor_hops >= 1, "foreign thread must route through a reader thread: {worker_counts:?}");
    assert_eq!(worker_counts.hw_gets, 1);
    assert!(worker_counts.pages_read <= 4);

    // Hold the verified leaf in one reader. A second reader shares those
    // checks but needs to copy the requested part into its own empty cache.
    store
        .with_read(|outer| {
            let key = 999u32.to_be_bytes();
            assert!(outer.get(tree, &key)?.is_some());
            let ((value, _, _), counts) = measure(|| {
                store
                    .with_read_tracked(|inner| {
                        Ok::<_, elmdb_storage::StorageError>(inner.get(tree, &key)?.map(|v| v.into_owned()))
                    })
                    .expect("tracked read")
            });
            assert_eq!(value, Some(999u32.to_le_bytes().to_vec()));
            assert!(counts.partial_bytes > 0, "{counts:?}");
            Ok::<_, elmdb_storage::StorageError>(())
        })
        .unwrap();

    let own_files = std::fs::read_dir(dir.path())
        .expect("read_dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_str().is_some_and(|n| n.starts_with("own-")))
        .count();
    // The actor, the owner thread and the one reader thread that served the worker.
    assert!(own_files <= 3, "foreign worker must not leak own-* session files (found {own_files})");

    store.close();
}

#[test]
fn whole_thread_open_three_queries_single_snapshot_zero_hops_baseline() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path(), OpenOptions::default()).expect("open");
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Thread": { "fields": { "topic": { "type": "string" } } },
            "Message": {
                "fields": {
                    "threadId": { "type": "string" },
                    "timestamp": { "type": "integer" },
                    "text": { "type": "string" }
                }
            },
            "Block": {
                "fields": {
                    "threadId": { "type": "string" },
                    "messageId": { "type": "string" },
                    "idx": { "type": "integer" },
                    "type": { "type": "string" },
                    "props": { "type": "string" }
                }
            },
            "MessageText": {
                "fields": {
                    "threadId": { "type": "string" },
                    "messageId": { "type": "string" },
                    "at": { "type": "integer" },
                    "text": { "type": "string" }
                }
            }
        },
        "relations": {
            "CONTAINS": {},
            "has_block": {},
            "has_message_text": {}
        }
    }))
    .expect("schema");
    db.set_schema(&schema).expect("set_schema");

    // Seed 5 interleaved threads × 100 median 2 KiB messages + 100 blocks (~320 B each).
    let n_threads = 5usize;
    let msgs_per_thread = 100usize;
    let body_2k: String = "assistant median reply content with varied tokens ".repeat(40); // ~2,000 B
    let block_props: String = "folded tool activity summary payload ".repeat(8); // ~296 B
    {
        let mut ops = Vec::with_capacity(n_threads);
        for t in 0..n_threads {
            ops.push(WireOp::Create {
                type_name: "Thread".into(),
                external_id: Some(format!("thr-{t:02}")),
                fields: vec![("topic".into(), CanonicalValue::String(format!("Thread {t}")))],
            });
        }
        db.execute_batch(&ops).expect("seed threads");
    }
    for m in 0..msgs_per_thread {
        let mut ops = Vec::with_capacity(n_threads * 4);
        for t in 0..n_threads {
            let thr_id = format!("thr-{t:02}");
            let msg_id = format!("msg-{t:02}-{m:03}");
            let blk_id = format!("blk-{t:02}-{m:03}");
            ops.push(WireOp::Create {
                type_name: "Message".into(),
                external_id: Some(msg_id.clone()),
                fields: vec![
                    ("threadId".into(), CanonicalValue::String(thr_id.clone())),
                    ("timestamp".into(), CanonicalValue::Int((m as i64) * 1000)),
                    ("text".into(), CanonicalValue::String(format!("{msg_id} {body_2k}"))),
                ],
            });
            ops.push(WireOp::Link {
                source: elmdb::EntityTarget::ExternalId(thr_id.clone()),
                rel_kind: "CONTAINS".into(),
                target: elmdb::EntityTarget::ExternalId(msg_id.clone()),
                weight: None,
                info: None,
            });
            ops.push(WireOp::Create {
                type_name: "Block".into(),
                external_id: Some(blk_id.clone()),
                fields: vec![
                    ("threadId".into(), CanonicalValue::String(thr_id)),
                    ("messageId".into(), CanonicalValue::String(msg_id.clone())),
                    ("idx".into(), CanonicalValue::Int(0)),
                    ("type".into(), CanonicalValue::String("tool_activity".into())),
                    ("props".into(), CanonicalValue::String(format!("{blk_id} {block_props}"))),
                ],
            });
            ops.push(WireOp::Link {
                source: elmdb::EntityTarget::ExternalId(msg_id),
                rel_kind: "has_block".into(),
                target: elmdb::EntityTarget::ExternalId(blk_id),
                weight: None,
                info: None,
            });
        }
        db.execute_batch(&ops).expect("seed interleaved round");
    }
    // Warm reader handle & schema cache without touching target thread `thr-00`.
    let _ = db.get_row("thr-01").expect("warm");

    let q_msgs = spec(json!({
        "source": { "kind": "ids", "ids": ["thr-00"] },
        "steps": [{ "kind": "hops", "relKinds": ["CONTAINS"], "dir": "out", "minHops": 1, "maxHops": 1 }],
        "terminal": { "kind": "rows" }
    }));
    let ((n_msgs, n_blks, n_mt), c_whole) = measure(|| {
        db.read_scoped(|ro| {
            let ans_msgs = ro.execute_query_spec(&q_msgs, ExecBudgets::default())?;
            let msg_ids: Vec<String> = match &ans_msgs.body {
                QueryAnswerBody::Rows { rows } => rows.iter().map(|r| r.id.clone()).collect(),
                _ => unreachable!(),
            };
            let q_blks = spec(json!({
                "source": { "kind": "ids", "ids": msg_ids },
                "steps": [{ "kind": "hops", "relKinds": ["has_block"], "dir": "out", "minHops": 1, "maxHops": 1 }],
                "terminal": { "kind": "rows" }
            }));
            let ans_blks = ro.execute_query_spec(&q_blks, ExecBudgets::default())?;
            let n_blks = match &ans_blks.body {
                QueryAnswerBody::Rows { rows } => rows.len(),
                _ => unreachable!(),
            };
            let q_mt = spec(json!({
                "source": { "kind": "ids", "ids": msg_ids },
                "steps": [{ "kind": "hops", "relKinds": ["has_message_text"], "dir": "out", "minHops": 1, "maxHops": 1 }],
                "terminal": { "kind": "rows" }
            }));
            let ans_mt = ro.execute_query_spec(&q_mt, ExecBudgets::default())?;
            let n_mt = match &ans_mt.body {
                QueryAnswerBody::Rows { rows } => rows.len(),
                _ => unreachable!(),
            };
            Ok((msg_ids.len(), n_blks, n_mt))
        })
        .expect("whole thread open")
    });
    assert_eq!((n_msgs, n_blks, n_mt), (100, 100, 0));
    log_counts("whole_thread_open(100x2KiB msgs + 100 blocks + textOf)", c_whole);

    // Whole-open baseline assertions (tightened to 5 scans / 0 ext_id / 0-to-M_long entity_gets once covering lands):
    assert_eq!(c_whole.snapshots, 1, "whole thread open must share 1 snapshot: {c_whole:?}");
    assert_eq!(c_whole.actor_hops, 0, "whole thread open via read_scoped must do 0 actor hops: {c_whole:?}");
    assert!(c_whole.pages_read <= 180, "whole thread open baseline tree pages_read regression guard: {c_whole:?}");
    assert!(c_whole.entity_gets <= 420, "whole thread open baseline entity_gets regression guard: {c_whole:?}");

    db.close().expect("close");
}

#[test]
fn posting_ext_id_opt_out_rename_type_rewrite_ids_and_order_offset_counts() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path(), OpenOptions::default()).expect("open");
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Item": {
                "fields": {
                    "tag": { "type": "string" },
                    "label": { "type": "string" },
                    "code": { "type": "string" }
                },
                "indexes": {
                    "by_tag_no_ext": { "kind": "value", "fields": ["tag"], "storeExtId": false },
                    "by_code_uniq": { "kind": "value", "fields": ["code"], "unique": true },
                    "by_label_ord": { "kind": "order", "field": "label", "locale": "en" }
                }
            }
        }
    }))
    .expect("schema");
    db.set_schema(&schema).expect("set_schema");

    // Include a 3-way >240 B cut-key tie group right around offset 185 to test Hardwood's
    // rank/select cut-tie backup loop!
    let long_prefix = "z".repeat(260);
    let mut ops = Vec::with_capacity(200);
    for i in 0..200usize {
        let label = if (184..=186).contains(&i) { format!("{long_prefix}-{}", 186 - i) } else { format!("lbl-{i:04}") };
        ops.push(WireOp::Create {
            type_name: "Item".into(),
            external_id: Some(format!("Item-{i:04}")),
            fields: vec![
                ("tag".into(), CanonicalValue::String(if i % 10 == 0 { "hot".into() } else { "cold".into() })),
                ("label".into(), CanonicalValue::String(label)),
                ("code".into(), CanonicalValue::String(format!("code-{i:04}"))),
            ],
        });
    }
    db.execute_batch(&ops).expect("seed");
    let _ = db.stats().expect("warm");

    // 1. `storeExtId: false` opt-out: `ids()` falls back cleanly to primary headers (`entity_gets == 20`),
    //    and `db.check(None)` verifies exact on-disk parity.
    let q_opt_out = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "tag", "value": "hot" } }],
        "terminal": { "kind": "ids" }
    }));
    let (ans_opt_out, c_opt_out) =
        measure(|| db.execute_query_spec(&q_opt_out, ExecBudgets::default()).expect("opt-out ids"));
    let hot_ids = match ans_opt_out.body {
        QueryAnswerBody::Ids { ids } => ids,
        other => panic!("expected Ids, got {other:?}"),
    };
    assert_eq!(hot_ids.len(), 20);
    assert!(hot_ids.iter().all(|id| id.starts_with("Item-")));
    assert_eq!(c_opt_out.entity_gets, 20, "storeExtId:false must fall back to primary headers: {c_opt_out:?}");

    // 2. Order index offset pagination near the end (`offset: 185, limit: 10`): O(log n + page) & 0 ext_id gets.
    let q_ord_off = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [{ "kind": "orderSlice", "by": "field", "field": "label", "dir": "asc", "locale": "en", "offset": 185, "limit": 10 }],
        "terminal": { "kind": "ids" }
    }));
    let (ans_ord_off, c_ord_off) =
        measure(|| db.execute_query_spec(&q_ord_off, ExecBudgets::default()).expect("order offset"));
    let ord_ids = match ans_ord_off.body {
        QueryAnswerBody::Ids { ids } => ids,
        other => panic!("expected Ids, got {other:?}"),
    };
    assert_eq!(ord_ids.len(), 10);
    assert_eq!(c_ord_off.snapshots, 1, "order offset snapshots: {c_ord_off:?}");
    assert_eq!(c_ord_off.actor_hops, 0, "order offset actor_hops: {c_ord_off:?}");
    assert_eq!(c_ord_off.ext_id_gets, 0, "order offset must do 0 ext_id gets: {c_ord_off:?}");
    // `compute_next_cursor` reads 1 boundary field for the lossy ICU sort key (`entity_gets <= 1`).
    assert!(c_ord_off.entity_gets <= 1, "order offset must read at most 1 cursor boundary row: {c_ord_off:?}");
    assert!(c_ord_off.hw_scan_rows <= 16, "order offset must jump O(log n + page), not walk 185 rows: {c_ord_off:?}");

    // 2b. Cut-key tie group (>240 B) straddling `offset: 198, limit: 2` (the 3 `z*260-{0,1,2}` rows sit at 197, 198, 199!):
    let q_ord_cut = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [{ "kind": "orderSlice", "by": "field", "field": "label", "dir": "asc", "locale": "en", "offset": 198, "limit": 2 }],
        "terminal": { "kind": "ids" }
    }));
    let ans_cut = db.execute_query_spec(&q_ord_cut, ExecBudgets::default()).expect("order cut-tie offset");
    assert_eq!(
        ans_cut.body,
        QueryAnswerBody::Ids { ids: vec!["Item-0185".into(), "Item-0184".into()] },
        "rank/select cut-tie backup must resolve full ICU order across >240 B ties"
    );

    // 3. Combining `offset` with keyset `afterId` is rejected cleanly with InvalidArgument.
    let q_bad_combo = spec(json!({
        "source": { "kind": "type", "typeName": "Item" },
        "steps": [{ "kind": "orderSlice", "by": "field", "field": "code", "dir": "asc", "offset": 5, "afterId": hot_ids[0], "limit": 5 }],
        "terminal": { "kind": "ids" }
    }));
    let err = db.execute_query_spec(&q_bad_combo, ExecBudgets::default()).unwrap_err();
    assert_eq!(err.code, elmdb::ErrorCode::InvalidArgument);

    // 4. `rename_type("Item", "Thing", rewrite_ids: true)` updates stored `ext_id`s in BOTH Value (unique)
    //    and Order indexes atomically, so `ids()` returns new `Thing-` IDs with 0 entity_gets AND `check()` is clean!
    db.rename_type("Item", "Thing", true).expect("rename_type with rewrite_ids");
    let chk = db.check(None).expect("check after rename_type");
    assert!(chk.is_clean(), "check after rename_type(rewrite_ids=true) must be clean: {chk:?}");

    let q_after_rename_val = spec(json!({
        "source": { "kind": "type", "typeName": "Thing" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "code", "value": "code-0042" } }],
        "terminal": { "kind": "ids" }
    }));
    let (ans_val, c_val) =
        measure(|| db.execute_query_spec(&q_after_rename_val, ExecBudgets::default()).expect("post-rename val ids"));
    let val_ids = match ans_val.body {
        QueryAnswerBody::Ids { ids } => ids,
        other => panic!("expected Ids, got {other:?}"),
    };
    assert_eq!(val_ids, vec!["Thing-0042"]);
    assert_eq!(c_val.entity_gets, 0, "post-rename Value ids() must read 0 entity rows: {c_val:?}");

    let q_after_rename_ord = spec(json!({
        "source": { "kind": "type", "typeName": "Thing" },
        "steps": [{ "kind": "orderSlice", "by": "field", "field": "label", "dir": "asc", "locale": "en", "offset": 190, "limit": 5 }],
        "terminal": { "kind": "ids" }
    }));
    let (ans_ord, c_ord2) =
        measure(|| db.execute_query_spec(&q_after_rename_ord, ExecBudgets::default()).expect("post-rename ord ids"));
    let ord_ids_after = match ans_ord.body {
        QueryAnswerBody::Ids { ids } => ids,
        other => panic!("expected Ids, got {other:?}"),
    };
    assert_eq!(ord_ids_after.len(), 5);
    assert!(ord_ids_after.iter().all(|id| id.starts_with("Thing-")));
    assert!(c_ord2.entity_gets <= 1, "post-rename Order ids() must read at most 1 boundary row: {c_ord2:?}");

    // 5. Regression M1: reverse `skip_offset` on a maximal 511-byte `TAG_MAIN` key (1B tag + 502B payload + 8B ek)
    //    must keep all seek keys <= 511 B and return exact results on Hardwood's counted B-tree!
    {
        let dir2 = tempfile::tempdir().expect("tempdir");
        let db2 = Database::open(dir2.path(), OpenOptions::default()).expect("open");
        let s2: Schema = serde_json::from_value(json!({
            "types": {
                "Big": {
                    "fields": { "s1": { "type": "string" }, "s2": { "type": "string" } },
                    "indexes": { "by_s1_s2": { "kind": "value", "fields": ["s1", "s2"] } }
                }
            }
        }))
        .expect("schema");
        db2.set_schema(&s2).expect("set_schema");
        // 2 string columns: each takes `1B tag + len + 2B terminator`. 248 + 248 + 6 = 502B payload -> exact 511B key!
        let p1 = "a".repeat(248);
        let mut ops2 = Vec::new();
        for i in 0..5u8 {
            let p2 = format!("{}{}", "b".repeat(247), (b'a' + i) as char);
            ops2.push(WireOp::Create {
                type_name: "Big".into(),
                external_id: Some(format!("big-{i}")),
                fields: vec![
                    ("s1".into(), CanonicalValue::String(p1.clone())),
                    ("s2".into(), CanonicalValue::String(p2)),
                ],
            });
        }
        db2.execute_batch(&ops2).expect("seed 511B keys");
        let q_rev_511 = spec(json!({
            "source": { "kind": "type", "typeName": "Big" },
            "steps": [
                { "kind": "filter", "expr": { "op": "eq", "field": "s1", "value": p1 } },
                { "kind": "orderSlice", "by": "field", "field": "s2", "dir": "desc", "offset": 1, "limit": 2 }
            ],
            "terminal": { "kind": "ids" }
        }));
        let ans_511 = db2.execute_query_spec(&q_rev_511, ExecBudgets::default()).expect("reverse 511B offset");
        assert_eq!(ans_511.body, QueryAnswerBody::Ids { ids: vec!["big-3".into(), "big-2".into()] });
        db2.close().expect("close db2");
    }

    db.close().expect("close");
}

/// Step 5 target assertions (`docs/architecture/clustering-and-covering.md` §1.6):
/// Whole thread open across all 3 query groups (`Message`, `Block`, plus 3 empty streaming-child probes:
/// `BlockText`, `ToolEntry`, `MessageText`) over 20 interleaved threads (2,000 messages + 2,000 blocks)
/// inside ONE `read_scoped()` snapshot with inline-capped (`<= 900 B`) covering `INCLUDE` indexes.
#[test]
fn whole_thread_open_covering_indexes_meet_v3_page_and_op_count_targets() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. Validate schema rejection rules for invalid covering declarations.
    {
        let db = Database::open(dir.path(), OpenOptions::default()).expect("open");
        let bad_no_ext: Schema = serde_json::from_value(json!({
            "types": {
                "M": {
                    "fields": { "k": { "type": "string" }, "v": { "type": "string" } },
                    "indexes": { "cov": { "kind": "value", "fields": ["k"], "storeExtId": false, "include": ["v"] } }
                }
            }
        }))
        .unwrap();
        assert_eq!(db.set_schema(&bad_no_ext).unwrap_err().code, elmdb::ErrorCode::InvalidSchema);

        let bad_overlap: Schema = serde_json::from_value(json!({
            "types": {
                "M": {
                    "fields": { "k": { "type": "string" } },
                    "indexes": { "cov": { "kind": "value", "fields": ["k"], "include": ["k"] } }
                }
            }
        }))
        .unwrap();
        assert_eq!(db.set_schema(&bad_overlap).unwrap_err().code, elmdb::ErrorCode::InvalidSchema);

        let bad_preview: Schema = serde_json::from_value(json!({
            "types": {
                "M": {
                    "fields": { "k": { "type": "string" }, "v": { "type": "string" } },
                    "indexes": { "cov": { "kind": "value", "fields": ["k"], "include": ["v"], "previewField": ["v", 600] } }
                }
            }
        }))
        .unwrap();
        assert_eq!(db.set_schema(&bad_preview).unwrap_err().code, elmdb::ErrorCode::InvalidSchema);
        db.close().expect("close");
    }

    check_covering_thread_open(false);
    check_covering_thread_open(true);
}

fn check_covering_thread_open(varied: bool) {
    let shape = if varied { "varied" } else { "repeated" };
    let message_text = |thread: usize, seq: usize| {
        let mut text = format!("msg-{thread:02}-{seq:03} ");
        if thread != 1 && seq.is_multiple_of(2) {
            text.push_str(&"s".repeat(380));
        } else if varied {
            // Deterministic, high-entropy printable ASCII keeps the encoded primary above 1 KiB.
            let mut state = 732_901_859_133_711u64 ^ ((seq * 20 + thread + 1) as u64 * 139_771);
            for _ in 0..2000 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                text.push(char::from(b'!' + (state % 94) as u8));
            }
        } else {
            text.push_str(&"L".repeat(2000));
        }
        text
    };
    let log_open = |mode: &str, counts: OpCounts, rows: usize| {
        let bytes = counts.page_bytes + counts.partial_bytes + counts.overflow_bytes;
        let per_row = bytes as f64 / rows as f64;
        log_counts(&format!("whole_thread_open_covering_{mode}({shape}, {per_row:.1} B/row)"), counts);
        assert_eq!(counts.page_bytes, counts.pages_read * 4096);
    };

    // Seed 20 interleaved threads × 100 messages (50 short 400 B + 50 median 2 KiB) + 100 Blocks (300 B props)
    //    using inline-capped (<= 900 B) covering INCLUDE indexes across all 5 thread-open types.
    let dir_cov = tempfile::tempdir().expect("tempdir cov");
    {
        let db = Database::open(dir_cov.path(), OpenOptions::default()).expect("open cov");
        let schema: Schema = serde_json::from_value(json!({
            "types": {
                "Message": {
                    "fields": {
                        "threadId": { "type": "string" },
                        "seq": { "type": "integer" },
                        "sender": { "type": "string" },
                        "status": { "type": "string" },
                        "timestamp": { "type": "integer" },
                        "text": { "type": "string" }
                    },
                    "indexes": {
                        "by_thread_seq": {
                            "kind": "value",
                            "fields": ["threadId", "seq"],
                            "include": ["sender", "status", "timestamp", "text"],
                            "previewField": ["text", 256]
                        }
                    }
                },
                "Block": {
                    "fields": {
                        "threadId": { "type": "string" },
                        "messageId": { "type": "string" },
                        "idx": { "type": "integer" },
                        "type": { "type": "string" },
                        "props": { "type": "string" }
                    },
                    "indexes": {
                        "by_thread_msg_idx": {
                            "kind": "value",
                            "fields": ["threadId", "messageId", "idx"],
                            "include": ["type", "props"]
                        }
                    }
                },
                "BlockText": {
                    "fields": {
                        "threadId": { "type": "string" },
                        "blockId": { "type": "string" },
                        "at": { "type": "integer" },
                        "text": { "type": "string" }
                    },
                    "indexes": {
                        "by_thread": {
                            "kind": "value",
                            "fields": ["threadId", "blockId", "at"],
                            "include": ["text"]
                        }
                    }
                },
                "ToolEntry": {
                    "fields": {
                        "threadId": { "type": "string" },
                        "blockId": { "type": "string" },
                        "entryId": { "type": "string" },
                        "entry": { "type": "string" }
                    },
                    "indexes": {
                        "by_thread": {
                            "kind": "value",
                            "fields": ["threadId", "blockId", "entryId"],
                            "include": ["entry"]
                        }
                    }
                },
                "MessageText": {
                    "fields": {
                        "threadId": { "type": "string" },
                        "messageId": { "type": "string" },
                        "at": { "type": "integer" },
                        "text": { "type": "string" }
                    },
                    "indexes": {
                        "by_thread": {
                            "kind": "value",
                            "fields": ["threadId", "messageId", "at"],
                            "include": ["text"]
                        }
                    }
                }
            }
        }))
        .expect("covering schema");
        db.set_schema(&schema).expect("set_schema");

        let block_props = "p".repeat(280);
        for chunk_start in (0..100i64).step_by(5) {
            let mut ops = Vec::with_capacity(200);
            for seq in chunk_start..(chunk_start + 5) {
                for t in 0..20usize {
                    let thr_id = format!("thr-{t:02}");
                    let msg_id = format!("msg-{t:02}-{seq:03}");
                    let blk_id = format!("blk-{t:02}-{seq:03}");
                    // `thr-01` = 100 median 2 KiB messages (Scenario A preview/viewport);
                    // `thr-00` = 50 short 400 B + 50 median 2 KiB messages (Scenario B mixed eager full-text).
                    let body = message_text(t, seq as usize);
                    ops.push(WireOp::Create {
                        type_name: "Message".into(),
                        external_id: Some(msg_id.clone()),
                        fields: vec![
                            ("threadId".into(), CanonicalValue::String(thr_id.clone())),
                            ("seq".into(), CanonicalValue::Int(seq)),
                            (
                                "sender".into(),
                                CanonicalValue::String(if seq % 2 == 0 { "user".into() } else { "assistant".into() }),
                            ),
                            ("status".into(), CanonicalValue::String("done".into())),
                            ("timestamp".into(), CanonicalValue::Int(1_700_000_000 + seq)),
                            ("text".into(), CanonicalValue::String(body)),
                        ],
                    });
                    ops.push(WireOp::Create {
                        type_name: "Block".into(),
                        external_id: Some(blk_id.clone()),
                        fields: vec![
                            ("threadId".into(), CanonicalValue::String(thr_id)),
                            ("messageId".into(), CanonicalValue::String(msg_id)),
                            ("idx".into(), CanonicalValue::Int(0)),
                            ("type".into(), CanonicalValue::String("tool_activity".into())),
                            ("props".into(), CanonicalValue::String(format!("{blk_id} {block_props}"))),
                        ],
                    });
                }
            }
            db.execute_batch(&ops).expect("seed interleaved round");
        }
        assert!(db.check(None).expect("check after seed").is_clean());
        db.close().expect("close after seed");
    }

    let q_msgs_preview = spec(json!({
        "source": { "kind": "type", "typeName": "Message" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-01" } },
            { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc" }
        ],
        "terminal": { "kind": "rows", "fields": ["threadId", "seq", "sender", "status", "timestamp"] }
    }));
    let q_blocks_t1 = spec(json!({
        "source": { "kind": "type", "typeName": "Block" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-01" } }
        ],
        "terminal": { "kind": "rows", "fields": ["threadId", "messageId", "idx", "type", "props"] }
    }));
    let q_msgs_full = spec(json!({
        "source": { "kind": "type", "typeName": "Message" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-00" } },
            { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc" }
        ],
        "terminal": { "kind": "rows", "fields": ["threadId", "seq", "sender", "status", "timestamp", "text"] }
    }));
    let q_blocks = spec(json!({
        "source": { "kind": "type", "typeName": "Block" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-00" } }
        ],
        "terminal": { "kind": "rows", "fields": ["threadId", "messageId", "idx", "type", "props"] }
    }));
    let q_bt = spec(json!({
        "source": { "kind": "type", "typeName": "BlockText" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-00" } }],
        "terminal": { "kind": "rows", "fields": ["threadId", "blockId", "at", "text"] }
    }));
    let q_te = spec(json!({
        "source": { "kind": "type", "typeName": "ToolEntry" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-00" } }],
        "terminal": { "kind": "rows", "fields": ["threadId", "blockId", "entryId", "entry"] }
    }));
    let q_mt = spec(json!({
        "source": { "kind": "type", "typeName": "MessageText" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-00" } }],
        "terminal": { "kind": "rows", "fields": ["threadId", "messageId", "at", "text"] }
    }));

    let q_warm_other_thread = spec(json!({
        "source": { "kind": "type", "typeName": "BlockText" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-19" } }],
        "terminal": { "kind": "exists" }
    }));

    // Scenario A: Cold reopen -> preview/viewport whole thread open (0 entity_gets, 0 ext_id_gets, pages_read <= 40).
    {
        let db = Database::open(dir_cov.path(), OpenOptions::default()).expect("reopen cold A");
        // Warm `QueryEngine` snapshot meta cache on an unrelated empty probe (`thr-19`) without touching `thr-00` pages.
        let _ = db.execute_query_spec(&q_warm_other_thread, ExecBudgets::default()).expect("warm meta A");
        let (counts_tuple, c_preview) = measure(|| {
            db.read_scoped(|ro| {
                let m = ro.execute_query_spec(&q_msgs_preview, ExecBudgets::default())?;
                let b = ro.execute_query_spec(&q_blocks_t1, ExecBudgets::default())?;
                let bt = ro.execute_query_spec(&q_bt, ExecBudgets::default())?;
                let te = ro.execute_query_spec(&q_te, ExecBudgets::default())?;
                let mt = ro.execute_query_spec(&q_mt, ExecBudgets::default())?;
                let n_m = match &m.body {
                    QueryAnswerBody::Rows { rows } => rows.len(),
                    _ => unreachable!(),
                };
                let n_b = match &b.body {
                    QueryAnswerBody::Rows { rows } => rows.len(),
                    _ => unreachable!(),
                };
                let n_bt = match &bt.body {
                    QueryAnswerBody::Rows { rows } => rows.len(),
                    _ => unreachable!(),
                };
                let n_te = match &te.body {
                    QueryAnswerBody::Rows { rows } => rows.len(),
                    _ => unreachable!(),
                };
                let n_mt = match &mt.body {
                    QueryAnswerBody::Rows { rows } => rows.len(),
                    _ => unreachable!(),
                };
                Ok((n_m, n_b, n_bt, n_te, n_mt))
            })
            .expect("preview whole open")
        });
        assert_eq!(counts_tuple, (100, 100, 0, 0, 0));
        log_open("preview", c_preview, counts_tuple.0 + counts_tuple.1);
        assert_eq!((c_preview.overflow_reads, c_preview.overflow_bytes), (0, 0));
        assert_eq!(c_preview.snapshots, 1, "preview whole open snapshots: {c_preview:?}");
        assert_eq!(c_preview.actor_hops, 0, "preview whole open actor_hops: {c_preview:?}");
        assert_eq!(c_preview.ext_id_gets, 0, "preview whole open ext_id_gets: {c_preview:?}");
        assert_eq!(c_preview.entity_gets, 0, "preview whole open must read 0 primary entity rows: {c_preview:?}");
        assert_eq!(
            c_preview.hw_scans, 5,
            "preview whole open must execute 5 bounded range scans (0 aux probes): {c_preview:?}"
        );
        assert_eq!(
            c_preview.hw_scan_rows, 200,
            "preview whole open must scan exact 200 rows (0 prefetch overshoot): {c_preview:?}"
        );
        assert!(c_preview.pages_read <= 40, "preview whole open pages_read <= 40: {c_preview:?}");
        db.close().expect("close A");
    }

    // Scenario B: Cold reopen -> eager full text. The 50 deferred messages need primary reads in both fixtures.
    {
        let db = Database::open(dir_cov.path(), OpenOptions::default()).expect("reopen cold B");
        let _ = db.execute_query_spec(&q_warm_other_thread, ExecBudgets::default()).expect("warm meta B");
        let ((n_m, n_b, text_ok), c_full) = measure(|| {
            db.read_scoped(|ro| {
                let m = ro.execute_query_spec(&q_msgs_full, ExecBudgets::default())?;
                let b = ro.execute_query_spec(&q_blocks, ExecBudgets::default())?;
                let _bt = ro.execute_query_spec(&q_bt, ExecBudgets::default())?;
                let _te = ro.execute_query_spec(&q_te, ExecBudgets::default())?;
                let _mt = ro.execute_query_spec(&q_mt, ExecBudgets::default())?;
                let (n_m, ok) = match &m.body {
                    QueryAnswerBody::Rows { rows } => {
                        let ok = rows.iter().enumerate().all(|(i, r)| {
                            r.fields.get("text").and_then(|v| v.as_str()).is_some_and(|s| s == message_text(0, i))
                        });
                        (rows.len(), ok)
                    }
                    _ => unreachable!(),
                };
                let n_b = match &b.body {
                    QueryAnswerBody::Rows { rows } => rows.len(),
                    _ => unreachable!(),
                };
                Ok((n_m, n_b, ok))
            })
            .expect("full-text whole open")
        });
        assert_eq!((n_m, n_b, text_ok), (100, 100, true));
        log_open("eager_full", c_full, n_m + n_b);
        assert_eq!(c_full.snapshots, 1, "full whole open snapshots: {c_full:?}");
        assert_eq!(c_full.actor_hops, 0, "full whole open actor_hops: {c_full:?}");
        assert_eq!(c_full.ext_id_gets, 0, "full whole open ext_id_gets: {c_full:?}");
        assert_eq!(
            c_full.entity_gets, 50,
            "full whole open must read ONLY the 50 >900 B messages (0 for 50 short msgs, 0 for 100 blocks): {c_full:?}"
        );
        assert_eq!(c_full.hw_scans, 5, "full whole open must execute 5 bounded range scans (0 aux probes): {c_full:?}");
        assert_eq!(
            c_full.hw_scan_rows, 200,
            "full whole open must scan exact 200 rows (0 prefetch overshoot): {c_full:?}"
        );
        // The cover defers text above 900 B. Hardwood spills only when the encoded primary exceeds 1 KiB
        // at the default 4 KiB page size. Neither partial reads nor overflow count as whole tree pages.
        assert!(c_full.pages_read <= 115, "eager whole tree pages <= 115: {c_full:?}");
        if varied {
            assert_eq!(c_full.overflow_reads, 50, "one overflow read per deferred message: {c_full:?}");
            assert!((50 * 1024..50 * 4096).contains(&c_full.overflow_bytes), "{c_full:?}");
        } else {
            assert_eq!((c_full.overflow_reads, c_full.overflow_bytes), (0, 0));
        }

        // Streaming fold append on a 2 KiB message + `ids()` query on covering index (0 entity_gets) + `check()` clean!
        db.execute_batch(&[WireOp::Patch {
            target: elmdb::EntityTarget::ExternalId("msg-00-001".into()),
            fields: vec![("text".into(), CanonicalValue::String(message_text(0, 1) + &"L".repeat(500)))],
        }])
        .expect("streaming fold patch");
        assert!(db.check(None).expect("check after fold").is_clean());

        let q_cov_ids = spec(json!({
            "source": { "kind": "type", "typeName": "Message" },
            "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-00" } }],
            "terminal": { "kind": "ids" }
        }));
        let (ans_ids, c_cov_ids) =
            measure(|| db.execute_query_spec(&q_cov_ids, ExecBudgets::default()).expect("covering ids"));
        match ans_ids.body {
            QueryAnswerBody::Ids { ids } => {
                assert_eq!(ids.len(), 100);
                assert!(ids.iter().all(|id| id.starts_with("msg-00-")));
            }
            other => panic!("expected Ids, got {other:?}"),
        }
        assert_eq!(c_cov_ids.entity_gets, 0, "ids() on covering index must read 0 entity rows: {c_cov_ids:?}");
        assert_eq!(c_cov_ids.ext_id_gets, 0, "ids() on covering index must do 0 ext_id gets: {c_cov_ids:?}");
        db.close().expect("close B");
    }
}

/// Regression M1 + M2:
/// 1. Real live `Database::watch` invalidation on covering `Rows` queries (both filtered compound
///    covering AND TopK watermark covering) when patching inline/deferred `include` fields on
///    matched vs unmatched rows.
/// 2. Multi-batch (`> 256` rows) `ValueIndexChunkCursor` Asc/Desc + `skip_offset` pagination over
///    Hardwood's `scan_range_bounded` across owner `read_scoped`, actor `transact_scoped`, AND
///    worker-thread `HardwoodActorReadTxn` (verifying M1 actor parity + exact 1-scan batching).
#[test]
fn covering_watch_invalidation_and_multibatch_actor_bounded_scans() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let db = std::sync::Arc::new(Database::open(dir.path(), OpenOptions::default()).expect("open"));
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Msg": {
                "fields": {
                    "threadId": { "type": "string" },
                    "seq": { "type": "integer" },
                    "sender": { "type": "string" },
                    "text": { "type": "string" }
                },
                "indexes": {
                    "by_thread_seq": {
                        "kind": "value",
                        "fields": ["threadId", "seq"],
                        "include": ["sender", "text"],
                        "previewField": ["text", 128]
                    },
                    "by_seq_cov": {
                        "kind": "value",
                        "fields": ["seq"],
                        "include": ["sender", "text"],
                        "previewField": ["text", 128]
                    }
                }
            }
        }
    }))
    .expect("schema");
    db.set_schema(&schema).expect("set_schema");

    // Seed 320 messages (> 256 BATCH_SIZE!) in `t1` + 2 messages in `t2`.
    let mut ops = Vec::with_capacity(322);
    for seq in 0..320i64 {
        let text = if seq % 2 == 0 { format!("short-{seq:03}") } else { format!("long-{seq:03}-{}", "X".repeat(1500)) };
        ops.push(WireOp::Create {
            type_name: "Msg".into(),
            external_id: Some(format!("m-{seq:03}")),
            fields: vec![
                ("threadId".into(), CanonicalValue::String("t1".into())),
                ("seq".into(), CanonicalValue::Int(seq)),
                ("sender".into(), CanonicalValue::String("user".into())),
                ("text".into(), CanonicalValue::String(text)),
            ],
        });
    }
    for seq in 1000..1002i64 {
        ops.push(WireOp::Create {
            type_name: "Msg".into(),
            external_id: Some(format!("other-{seq}")),
            fields: vec![
                ("threadId".into(), CanonicalValue::String("t2".into())),
                ("seq".into(), CanonicalValue::Int(seq)),
                ("sender".into(), CanonicalValue::String("user".into())),
                ("text".into(), CanonicalValue::String("other thread".into())),
            ],
        });
    }
    db.execute_batch(&ops).expect("seed 322 msgs");

    // 1. Live covering watch invalidation (filtered compound + TopK watermark):
    let q_t1_cov = spec(json!({
        "source": { "kind": "type", "typeName": "Msg" },
        "steps": [
            { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "t1" } },
            { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc", "limit": 5 }
        ],
        "terminal": { "kind": "rows", "fields": ["threadId", "seq", "sender", "text"] }
    }));
    let q_topk_cov = spec(json!({
        "source": { "kind": "type", "typeName": "Msg" },
        "steps": [
            { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc", "limit": 5 }
        ],
        "terminal": { "kind": "rows", "fields": ["seq", "sender", "text"] }
    }));
    let (wid_t1, _) = db.register_query_watch(&q_t1_cov, WatchPolicy::default(), 100).expect("watch t1");
    let (wid_topk, _) = db.register_query_watch(&q_topk_cov, WatchPolicy::default(), 100).expect("watch topk");

    // 1a. Patch an `include` field (`sender`) on an UNMATCHED row (`other-1000` in `t2`, `seq = 1000`):
    //     neither watch may fire!
    db.execute_batch(&[WireOp::Patch {
        target: elmdb::EntityTarget::ExternalId("other-1000".into()),
        fields: vec![("sender".into(), CanonicalValue::String("system".into()))],
    }])
    .expect("patch unmatched");
    let due_none = db.next_due_watch(200, 0);
    assert!(
        due_none.watch_id.is_none() && due_none.settled,
        "unmatched include patch must fire 0 watches: {due_none:?}"
    );

    // 1b. Patch an INLINE `include` field (`sender`) on matched row `m-000`: BOTH watches MUST fire!
    db.execute_batch(&[WireOp::Patch {
        target: elmdb::EntityTarget::ExternalId("m-000".into()),
        fields: vec![("sender".into(), CanonicalValue::String("assistant".into()))],
    }])
    .expect("patch matched inline");
    let mut fired = std::collections::BTreeSet::new();
    while let Some(wid) = db.next_due_watch(300, 0).watch_id {
        let q = if wid == wid_t1 { &q_t1_cov } else { &q_topk_cov };
        let (_, changed) = db.rerun_query_watch(wid, q, 300, 0).expect("rerun inline");
        assert!(changed, "inline include patch must report changed=true");
        fired.insert(wid);
    }
    assert!(
        fired.contains(&wid_t1) && fired.contains(&wid_topk),
        "inline include patch must fire both watches: {fired:?}"
    );

    // 1c. Patch a DEFERRED `include` field (`text` > 1500 B, keeping same 128 B preview!) on matched
    //     row `m-001`: BOTH watches MUST still fire even though the covering entry bytes did NOT change!
    db.execute_batch(&[WireOp::Patch {
        target: elmdb::EntityTarget::ExternalId("m-001".into()),
        fields: vec![("text".into(), CanonicalValue::String(format!("long-001-{}", "X".repeat(1700))))],
    }])
    .expect("patch matched deferred");
    let mut fired2 = std::collections::BTreeSet::new();
    while let Some(wid) = db.next_due_watch(400, 0).watch_id {
        let q = if wid == wid_t1 { &q_t1_cov } else { &q_topk_cov };
        let (_, changed) = db.rerun_query_watch(wid, q, 400, 0).expect("rerun deferred");
        assert!(changed, "deferred include patch must report changed=true");
        fired2.insert(wid);
    }
    assert!(
        fired2.contains(&wid_t1) && fired2.contains(&wid_topk),
        "deferred include patch (with unchanged covering bytes!) must still fire both watches: {fired2:?}"
    );
    db.unregister_watch(wid_t1);
    db.unregister_watch(wid_topk);

    // 2. Multi-batch (> 256 rows) Asc/Desc + `skip_offset` over Hardwood `scan_range_bounded` across:
    //    (a) owner `read_scoped` (`HardwoodDirectReadTxn::Snap`),
    //    (b) `transact_scoped` (`HardwoodActorWriteTxn` / `GatedWriteTxn`), and
    //    (c) worker thread (`HardwoodActorReadTxn`).
    for (dir, offset, expected_len, first_seq, last_seq) in [
        ("asc", 0u64, 320usize, 0i64, 319i64),
        ("desc", 0u64, 320usize, 319i64, 0i64),
        ("asc", 35u64, 285usize, 35i64, 319i64),
        ("desc", 35u64, 285usize, 284i64, 0i64),
    ] {
        let q = spec(json!({
            "source": { "kind": "type", "typeName": "Msg" },
            "steps": [
                { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "t1" } },
                { "kind": "orderSlice", "by": "field", "field": "seq", "dir": dir, "offset": offset }
            ],
            "terminal": { "kind": "rows", "fields": ["threadId", "seq", "sender"] }
        }));
        let check_ans = |ans: &elmdb::QueryAnswer, label: &str| {
            let QueryAnswerBody::Rows { rows } = &ans.body else { panic!("expected Rows on {label}") };
            assert_eq!(rows.len(), expected_len, "row count mismatch on {label}");
            assert_eq!(rows.first().unwrap().fields.get("seq"), Some(&json!(first_seq)), "first seq {label}");
            assert_eq!(rows.last().unwrap().fields.get("seq"), Some(&json!(last_seq)), "last seq {label}");
        };

        let (ans_owner, c_owner) = measure(|| {
            db.read_scoped(|ro| ro.execute_query_spec(&q, ExecBudgets::default())).expect("owner multi-batch")
        });
        check_ans(&ans_owner, &format!("owner {dir} off={offset}"));
        assert_eq!(c_owner.entity_gets, 0, "owner covering multi-batch must do 0 entity_gets");
        // 0 aux probes + 2 bounded batches (256 + remainder) = 2 hw_scans total!
        assert_eq!(c_owner.hw_scans, 2, "owner 320-row multi-batch must take 2 bounded scans (0 aux): {c_owner:?}");
        assert_eq!(c_owner.hw_scan_rows, expected_len as u64, "exact rows scanned (0 overshoot): {c_owner:?}");

        let (ans_tx, c_tx) = measure(|| {
            db.transact_scoped(TransactOptions::default(), || db.execute_query_spec(&q, ExecBudgets::default()))
                .expect("actor write-txn multi-batch")
        });
        check_ans(&ans_tx, &format!("transact {dir} off={offset}"));
        assert_eq!(c_tx.hw_scans, 2, "actor write-txn must use ScanRangeBounded (2 scans, 0 aux): {c_tx:?}");
        assert_eq!(c_tx.hw_scan_rows, expected_len as u64, "actor write-txn exact rows scanned: {c_tx:?}");

        let db_bg = std::sync::Arc::clone(&db);
        let q_bg = q.clone();
        let (ans_worker, c_worker) = std::thread::spawn(move || {
            measure(|| db_bg.execute_query_spec(&q_bg, ExecBudgets::default()).expect("worker multi-batch"))
        })
        .join()
        .expect("join worker");
        check_ans(&ans_worker, &format!("worker {dir} off={offset}"));
        assert_eq!(c_worker.hw_scans, 2, "worker actor-RO must use ScanRangeBounded (2 scans, 0 aux): {c_worker:?}");
        assert_eq!(c_worker.hw_scan_rows, expected_len as u64, "worker actor-RO exact rows scanned: {c_worker:?}");
    }

    db.close().expect("close");
}

#[test]
fn stage3a_read_write_floor_count_assertions() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path(), OpenOptions::default()).expect("open");
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Msg": {
                "fields": {
                    "threadId": { "type": "string" },
                    "seq": { "type": "integer" },
                    "sender": { "type": "string" },
                    "text": { "type": "string" }
                },
                "indexes": {
                    "by_thread_seq": {
                        "kind": "value",
                        "fields": ["threadId", "seq"],
                        "include": ["sender", "text"],
                        "previewField": ["text", 200]
                    }
                }
            },
            "Doc": {
                "fields": {
                    "title": { "type": "string" },
                    "body": { "type": "string" }
                },
                "indexes": {
                    "fts": { "kind": "text", "fields": [["title", 2], ["body", 1]] }
                }
            },
            "BlobRec": {
                "fields": {
                    "counter": { "type": "integer" },
                    "payload": { "type": "string", "optional": true }
                }
            },
            "Node": {
                "fields": {
                    "label": { "type": "string" }
                },
                "indexes": {
                    "pr": { "kind": "rank", "relations": ["CITES"] }
                }
            }
        },
        "relations": {
            "CITES": {}
        }
    }))
    .expect("schema");
    db.set_schema(&schema).expect("set_schema");

    // 1. (A1) Covering preview projection: 100 median 2 KiB messages served from `DeferredWithPreview`
    //    with 0 primary `entity_gets` and 0 `ext_id_gets`!
    {
        let body_2k = "assistant median reply content ".repeat(70); // ~2,170 B
        let ops: Vec<WireOp> = (0..100i64)
            .map(|seq| WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some(format!("m-{seq:03}")),
                fields: vec![
                    ("threadId".into(), CanonicalValue::String("thr-1".into())),
                    ("seq".into(), CanonicalValue::Int(seq)),
                    ("sender".into(), CanonicalValue::String("assistant".into())),
                    ("text".into(), CanonicalValue::String(format!("msg-{seq:03}: {body_2k}"))),
                ],
            })
            .collect();
        db.execute_batch(&ops).expect("seed 100 messages");
        let _ = db.get_row("m-000").expect("warm reader");

        let q_preview = spec(json!({
            "source": { "kind": "type", "typeName": "Msg" },
            "steps": [
                { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "thr-1" } },
                { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc" }
            ],
            "terminal": {
                "kind": "rows",
                "fields": ["threadId", "seq", "sender", "text"],
                "previewFields": { "text": 200 }
            }
        }));
        let (ans, c_prev) =
            measure(|| db.execute_query_spec(&q_preview, ExecBudgets::default()).expect("preview query"));
        log_counts("stage3a_covering_preview_100_2k_msgs", c_prev);
        let QueryAnswerBody::Rows { rows } = &ans.body else { panic!("expected Rows") };
        assert_eq!(rows.len(), 100);
        for row in rows {
            let txt = row.fields.get("text").and_then(|v| v.as_str()).expect("text preview string");
            assert!(txt.len() <= 200 && txt.len() >= 197, "expected ~200 B preview, got {}", txt.len());
        }
        assert_eq!(c_prev.snapshots, 1, "preview query must take 1 snapshot: {c_prev:?}");
        assert_eq!(c_prev.actor_hops, 0, "preview query must take 0 actor hops: {c_prev:?}");
        assert_eq!(c_prev.entity_gets, 0, "preview query must do 0 primary entity_gets: {c_prev:?}");
        assert_eq!(c_prev.ext_id_gets, 0, "preview query must do 0 ext_id_gets: {c_prev:?}");
        assert_eq!(c_prev.blob_gets, 0, "preview query must do 0 blob_gets: {c_prev:?}");
    }

    // 2. (A4) Single `entities` fetch & 0 `blob_gets` on scalar `Patch`/`Upsert` with a 16 KiB
    //    unindexed spilled blob, and single `entities` fetch on `Trash`/`Restore`/`Destroy`!
    {
        let blob_16k = "B".repeat(16 * 1024);
        db.execute_batch(&[WireOp::Create {
            type_name: "BlobRec".into(),
            external_id: Some("blob-1".into()),
            fields: vec![
                ("counter".into(), CanonicalValue::Int(1)),
                ("payload".into(), CanonicalValue::String(blob_16k.clone())),
            ],
        }])
        .expect("create BlobRec");

        let (_, c_patch) = measure(|| {
            db.execute_batch(&[WireOp::Patch {
                target: elmdb::EntityTarget::ExternalId("blob-1".into()),
                fields: vec![("counter".into(), CanonicalValue::Int(2))],
            }])
            .expect("scalar patch")
        });
        log_counts("stage3a_scalar_patch_with_16k_blob", c_patch);
        assert_eq!(c_patch.entity_gets, 1, "Patch must do exactly 1 entities get: {c_patch:?}");
        assert_eq!(c_patch.blob_gets, 0, "Patch touching scalar must do 0 blob gets: {c_patch:?}");

        let (_, c_upsert) = measure(|| {
            db.execute_batch(&[WireOp::Upsert {
                type_name: "BlobRec".into(),
                external_id: "blob-1".into(),
                fields: vec![("counter".into(), CanonicalValue::Int(3))],
            }])
            .expect("scalar upsert")
        });
        log_counts("stage3a_scalar_upsert_with_16k_blob", c_upsert);
        assert_eq!(c_upsert.entity_gets, 1, "Upsert must do exactly 1 entities get (was 3): {c_upsert:?}");
        assert_eq!(c_upsert.blob_gets, 0, "Upsert touching scalar must do 0 blob gets: {c_upsert:?}");

        // Verify the untouched 16 KiB blob is still intact!
        let got = db.get_row("blob-1").expect("get_row").expect("exists");
        assert_eq!(got.fields.get("counter"), Some(&CanonicalValue::Int(3)));
        assert_eq!(got.fields.get("payload"), Some(&CanonicalValue::String(blob_16k)));

        let (_, c_trash) = measure(|| {
            db.execute_batch(&[WireOp::Trash { target: elmdb::EntityTarget::ExternalId("blob-1".into()) }])
                .expect("trash")
        });
        assert_eq!(c_trash.entity_gets, 1, "Trash must do 1 entities get (was 2): {c_trash:?}");
        let (_, c_restore) = measure(|| {
            db.execute_batch(&[WireOp::Restore { target: elmdb::EntityTarget::ExternalId("blob-1".into()) }])
                .expect("restore")
        });
        assert_eq!(c_restore.entity_gets, 1, "Restore must do 1 entities get (was 2): {c_restore:?}");
        let (_, c_destroy) = measure(|| {
            db.execute_batch(&[WireOp::Destroy { target: elmdb::EntityTarget::ExternalId("blob-1".into()) }])
                .expect("destroy")
        });
        assert_eq!(c_destroy.entity_gets, 1, "Destroy must do 1 entities get (was 2): {c_destroy:?}");
    }

    // 3. (A7-text) Incremental two-pointer diff in `text::apply_delta`: 1-word same-length edit on
    //    a doc sharing 30 common terms across 300 docs (3 BP128 buckets) must do 0 block scans
    //    and O(changed terms) KV gets (not O(total terms))!
    {
        let shared = (0..30).map(|i| format!("shared{i:02}")).collect::<Vec<_>>().join(" ");
        let ops: Vec<WireOp> = (0..300)
            .map(|i| WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some(format!("doc-{i:03}")),
                fields: vec![
                    ("title".into(), CanonicalValue::String(format!("title{i:03}"))),
                    ("body".into(), CanonicalValue::String(format!("{shared} unique{i:03}"))),
                ],
            })
            .collect();
        db.execute_batch(&ops).expect("seed 300 docs");

        let (_, c_edit) = measure(|| {
            db.execute_batch(&[WireOp::Patch {
                target: elmdb::EntityTarget::ExternalId("doc-150".into()),
                fields: vec![("body".into(), CanonicalValue::String(format!("{shared} replaced150")))],
            }])
            .expect("1-word text edit")
        });
        log_counts("stage3a_text_1word_edit_30_shared_terms", c_edit);
        assert_eq!(c_edit.hw_scans, 0, "1-word edit must trigger 0 dict-bound block scans: {c_edit:?}");
        // 1 ext_id + 1 entities + 1 TAG_STATS + 1 TAG_DOCS + 3 gets for removed term + 3 gets for added term = ~10 gets
        // (Previously: 30 * 6 + 90 bucket scans > 200 gets + 30 scans!)
        assert!(c_edit.hw_gets <= 16, "1-word edit must touch only changed terms (<= 16 gets): {c_edit:?}");
    }

    // 4. (A7-rank) `rank::scan_ranked` decodes scores directly from `TAG_ORDER` keys: 0 `TAG_NODES` point gets!
    {
        let mut ops = Vec::new();
        for i in 0..50 {
            ops.push(WireOp::Create {
                type_name: "Node".into(),
                external_id: Some(format!("n-{i:02}")),
                fields: vec![("label".into(), CanonicalValue::String(format!("node {i}")))],
            });
        }
        for i in 0..49 {
            ops.push(WireOp::Link {
                source: elmdb::EntityTarget::ExternalId(format!("n-{i:02}")),
                rel_kind: "CITES".into(),
                target: elmdb::EntityTarget::ExternalId(format!("n-{:02}", i + 1)),
                weight: None,
                info: None,
            });
        }
        db.execute_batch(&ops).expect("seed 50-node rank graph");
        db.flush().expect("flush rank");
        let _ = db.get_row("n-00").expect("warm");

        let q_rank = spec(json!({
            "source": { "kind": "type", "typeName": "Node" },
            "steps": [
                { "kind": "score", "spec": { "kind": "rankIndex", "index": "pr" } },
                { "kind": "orderSlice", "by": "score", "dir": "desc", "limit": 25 }
            ],
            "terminal": { "kind": "ids" }
        }));
        let (ans_rank, c_rank) =
            measure(|| db.execute_query_spec(&q_rank, ExecBudgets::default()).expect("rank query"));
        log_counts("stage3a_rank_scan_top25", c_rank);
        let QueryAnswerBody::Ids { ids } = &ans_rank.body else { panic!("expected Ids") };
        assert_eq!(ids.len(), 25);
        assert_eq!(c_rank.snapshots, 1);
        assert_eq!(c_rank.actor_hops, 0);
        // Only `build_state` get (+ 25 ext_id/entity resolves for Ids terminal); 0 `TAG_NODES` gets!
        // Specifically `hw_gets` inside rank scan itself is 0 (25 entity_gets for ext_id resolution + <= 2 meta/build gets).
        assert!(
            c_rank.hw_gets <= c_rank.entity_gets + c_rank.meta_gets + 2,
            "rank scan must do 0 TAG_NODES point gets (got {c_rank:?})"
        );
    }

    db.close().expect("close");
}

/// Stage 3B deterministic operation-count assertions:
/// - 2-seek O(log N) covering `MinMax` on homogeneous typed `Value` index (0 entity_gets, <= 8 scan_rows).
/// - `TAG_WITHOUT` `IsNull` / `Eq(Null)` pushdown (`count()` does 0 entity_gets; `ids()` reads only null rows).
/// - Streaming `TypesMerge` `Exists` & `LIMIT 2` early stop across 2 large types.
/// - Exact Tier-2 watch interval: mutations outside a `Range` invalidate 0 watches.
/// - Short single-col `Eq` skips `TAG_LONG` completely even when long (>448 B) strings exist.
/// - Projected `Rows` and `materialize_hits` (`Hits`) fetches skip untouched 12 KiB blobs (`blob_gets == 0`).
/// - Single-crossing `Database::drain_due_watch` (`Idle`, `Ran`, `NeedsOwnerFilter`, `WatchError`).
#[test]
fn stage3b_query_check_cache_napi_count_assertions() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path(), OpenOptions::default()).expect("open");
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Metric": {
                "fields": {
                    "score": { "type": "integer", "optional": true, "nullable": true },
                    "tag": { "type": "string", "optional": true, "nullable": true },
                    "blob": { "type": "string", "optional": true }
                },
                "indexes": {
                    "by_score": { "kind": "value", "fields": ["score"] },
                    "by_tag": { "kind": "value", "fields": ["tag"] },
                    "by_tag_score": { "kind": "value", "fields": ["tag", "score"] }
                }
            },
            "Alpha": {
                "fields": { "name": { "type": "string" } }
            },
            "Beta": {
                "fields": { "name": { "type": "string" } }
            }
        }
    }))
    .expect("schema");
    db.set_schema(&schema).expect("set_schema");

    // Seed 200 Metrics (5 with null score, 195 with score 10..204, 1 with >448 B tag forcing TAG_LONG, plus 12 KiB blobs),
    // and 150 Alpha + 150 Beta rows.
    let big_blob = "X".repeat(12 * 1024);
    let long_tag = format!("long-{}", "z".repeat(460));
    let mut ops = Vec::with_capacity(500);
    for i in 0..200i64 {
        let mut fields = vec![("blob".into(), CanonicalValue::String(big_blob.clone()))];
        if i < 5 {
            fields.push(("score".into(), CanonicalValue::Null));
            fields.push(("tag".into(), CanonicalValue::String("null-bucket".into())));
        } else {
            fields.push(("score".into(), CanonicalValue::Int(i + 5)));
            let tag = if i == 199 {
                long_tag.clone()
            } else if i % 20 == 0 {
                "alpha-hit".into()
            } else {
                format!("group-{:03}", i % 50)
            };
            fields.push(("tag".into(), CanonicalValue::String(tag)));
        }
        ops.push(WireOp::Create { type_name: "Metric".into(), external_id: Some(format!("m-{i:03}")), fields });
    }
    for i in 0..150 {
        ops.push(WireOp::Create {
            type_name: "Alpha".into(),
            external_id: Some(format!("a-{i:03}")),
            fields: vec![("name".into(), CanonicalValue::String(format!("alpha-{i:03}")))],
        });
        ops.push(WireOp::Create {
            type_name: "Beta".into(),
            external_id: Some(format!("b-{i:03}")),
            fields: vec![("name".into(), CanonicalValue::String(format!("beta-{i:03}")))],
        });
    }
    db.execute_batch(&ops).expect("seed");
    let _ = db.get_row("m-000").expect("warm reader");

    // 1. 2-seek O(log N) covering `MinMax` on homogeneous integer `Value` index.
    let q_minmax = spec(json!({
        "source": { "kind": "type", "typeName": "Metric" },
        "steps": [],
        "terminal": { "kind": "minMax", "field": "score" },
        "explain": true
    }));
    let (ans_mm, c_mm) = measure(|| db.execute_query_spec(&q_minmax, ExecBudgets::default()).expect("minMax"));
    log_counts("stage3b_covering_minmax_200_rows", c_mm);
    assert_eq!(
        ans_mm.body,
        QueryAnswerBody::MinMax { min: Some(json!(10)), max: Some(json!(204)) },
        "covering minMax must return exact min/max skipping nulls"
    );
    assert!(
        ans_mm
            .explain
            .as_ref()
            .and_then(|e| e.get("pushed_filters"))
            .and_then(|v| v.as_array())
            .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some("CoveringMinMax"))),
        "expected CoveringMinMax in explain: {:?}",
        ans_mm.explain
    );
    assert_eq!(c_mm.snapshots, 1);
    assert_eq!(c_mm.actor_hops, 0);
    assert_eq!(c_mm.entity_gets, 0, "covering minMax must do 0 entity_gets: {c_mm:?}");
    assert_eq!(c_mm.blob_gets, 0, "covering minMax must do 0 blob_gets: {c_mm:?}");
    assert!(c_mm.hw_scan_rows <= 8, "covering minMax must do O(log N) boundary seeks (<= 8 rows): {c_mm:?}");

    // 2. `TAG_WITHOUT` `IsNull` and `Eq(Null)` pushdown: scans only 5 null rows (not 200),
    //    `count()` does 0 entity_gets, and `ids()` reads only the 5 matching rows (not 200)!
    for (label, expr) in [
        ("isNull", json!({ "op": "isNull", "field": "score" })),
        ("eqNull", json!({ "op": "eq", "field": "score", "value": null })),
    ] {
        let q_null = spec(json!({
            "source": { "kind": "type", "typeName": "Metric" },
            "steps": [{ "kind": "filter", "expr": expr.clone() }],
            "terminal": { "kind": "ids" }
        }));
        let (ans_null, c_null) =
            measure(|| db.execute_query_spec(&q_null, ExecBudgets::default()).expect("null pushdown"));
        log_counts(&format!("stage3b_tag_without_{label}_ids"), c_null);
        let QueryAnswerBody::Ids { ids } = ans_null.body else { panic!("expected Ids") };
        assert_eq!(ids.len(), 5, "{label} must return exactly 5 null rows");
        assert_eq!(
            c_null.entity_gets, 0,
            "{label} ids() must do 0 entity_gets via TAG_MAIN PART_NULL ext_id: {c_null:?}"
        );
        assert_eq!(
            c_null.ext_id_gets, 0,
            "{label} ids() must do 0 ext_id_gets via TAG_MAIN PART_NULL ext_id: {c_null:?}"
        );
        assert!(c_null.hw_scan_rows <= 6, "{label} must scan only null rows, not all 200: {c_null:?}");

        let q_null_cnt = spec(json!({
            "source": { "kind": "type", "typeName": "Metric" },
            "steps": [{ "kind": "filter", "expr": expr }],
            "terminal": { "kind": "count" }
        }));
        let (ans_cnt, c_cnt) =
            measure(|| db.execute_query_spec(&q_null_cnt, ExecBudgets::default()).expect("null count"));
        log_counts(&format!("stage3b_tag_without_{label}_count"), c_cnt);
        assert_eq!(ans_cnt.body, QueryAnswerBody::Count { count: 5 });
        assert_eq!(c_cnt.entity_gets, 0, "{label} count() must do 0 entity_gets: {c_cnt:?}");
        assert_eq!(c_cnt.hw_scan_rows, 0, "{label} count() must use O(log N) count_in (0 scanned rows): {c_cnt:?}");
        assert_eq!(c_cnt.hw_scans, 0, "{label} count() must do 0 hw_scans: {c_cnt:?}");
        assert!(c_cnt.hw_counts >= 1, "{label} count() must call count_in: {c_cnt:?}");
    }

    // 3. Streaming `TypesMerge`: `Exists` & `LIMIT 2` across 300 rows (150 Alpha + 150 Beta) stop early!
    let q_types_exists = spec(json!({
        "source": { "kind": "types", "typeNames": ["Alpha", "Beta"] },
        "steps": [],
        "terminal": { "kind": "exists" }
    }));
    let (ans_ex, c_ex) =
        measure(|| db.execute_query_spec(&q_types_exists, ExecBudgets::default()).expect("types exists"));
    log_counts("stage3b_types_merge_exists", c_ex);
    assert_eq!(ans_ex.body, QueryAnswerBody::Exists { exists: true });
    assert_eq!(c_ex.entity_gets, 0, "TypesMerge exists must do 0 entity_gets: {c_ex:?}");
    assert!(c_ex.hw_scan_rows <= 16, "TypesMerge exists must early-stop: {c_ex:?}");

    let q_types_limit = spec(json!({
        "source": { "kind": "types", "typeNames": ["Alpha", "Beta"] },
        "steps": [{ "kind": "orderSlice", "by": "entityKey", "dir": "asc", "limit": 2 }],
        "terminal": { "kind": "ids" }
    }));
    let (ans_lim, c_lim) =
        measure(|| db.execute_query_spec(&q_types_limit, ExecBudgets::default()).expect("types limit 2"));
    log_counts("stage3b_types_merge_limit2", c_lim);
    let QueryAnswerBody::Ids { ids: lim_ids } = ans_lim.body else { panic!("expected Ids") };
    assert_eq!(lim_ids.len(), 2);
    assert!(c_lim.hw_scan_rows <= 20, "TypesMerge limit 2 must not scan 300 rows: {c_lim:?}");

    // 4. Short single-col `Eq` skips `TAG_LONG` completely even when long (>448 B) strings exist in `by_tag`.
    let q_short_eq = spec(json!({
        "source": { "kind": "type", "typeName": "Metric" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "tag", "value": "alpha-hit" } }],
        "terminal": { "kind": "ids" }
    }));
    let (ans_eq, c_eq) = measure(|| db.execute_query_spec(&q_short_eq, ExecBudgets::default()).expect("short eq"));
    log_counts("stage3b_short_eq_skips_tag_long", c_eq);
    let QueryAnswerBody::Ids { ids: eq_ids } = ans_eq.body else { panic!("expected Ids") };
    assert_eq!(eq_ids.len(), 9);
    assert_eq!(c_eq.entity_gets, 0, "short Eq ids() must do 0 entity_gets (never touches TAG_LONG row): {c_eq:?}");
    assert!(c_eq.hw_scans <= 2, "short Eq must do 0 TAG_LONG scans (<= 2 TAG_MAIN chunk calls): {c_eq:?}");
    assert_eq!(c_eq.hw_scan_rows, 9, "short Eq must visit only the 9 matching TAG_MAIN rows (0 TAG_LONG): {c_eq:?}");

    // 5. Projected `Rows` and `materialize_hits` (`Hits`) fetches (`fields: ["score"]`) skip untouched
    //    12 KiB spilled `blob` (`blob_gets == 0`).
    let q_proj = spec(json!({
        "source": { "kind": "type", "typeName": "Metric" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "tag", "value": "alpha-hit" } }],
        "terminal": { "kind": "rows", "fields": ["score"] }
    }));
    let (ans_proj, c_proj) = measure(|| db.execute_query_spec(&q_proj, ExecBudgets::default()).expect("proj rows"));
    log_counts("stage3b_projected_rows_skip_12k_blobs", c_proj);
    let QueryAnswerBody::Rows { rows: proj_rows } = ans_proj.body else { panic!("expected Rows") };
    assert_eq!(proj_rows.len(), 9);
    assert_eq!(c_proj.blob_gets, 0, "projected rows omitting blob field must do 0 blob_gets: {c_proj:?}");

    let q_hits_proj = spec(json!({
        "source": { "kind": "type", "typeName": "Metric" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "tag", "value": "alpha-hit" } }],
        "terminal": { "kind": "hits", "fields": ["score"], "highlights": false }
    }));
    let (ans_hits_proj, c_hits_proj) =
        measure(|| db.execute_query_spec(&q_hits_proj, ExecBudgets::default()).expect("proj hits"));
    log_counts("stage3b_materialize_hits_skip_12k_blobs", c_hits_proj);
    let QueryAnswerBody::Hits { hits: proj_hits } = ans_hits_proj.body else { panic!("expected Hits") };
    assert_eq!(proj_hits.len(), 9);
    assert_eq!(c_hits_proj.blob_gets, 0, "projected hits omitting blob field must do 0 blob_gets: {c_hits_proj:?}");

    // 6. Exact Tier-2 watch interval + single-crossing `Database::drain_due_watch`:
    let q_range_watch = spec(json!({
        "source": { "kind": "type", "typeName": "Metric" },
        "steps": [{
            "kind": "filter",
            "expr": { "op": "range", "field": "score", "low": [50, true], "high": [60, true] }
        }],
        "terminal": { "kind": "count" }
    }));
    let policy = WatchPolicy { min_gap_ms: 0, adaptive_multiplier: 0, ..WatchPolicy::default() };
    let (wid, init_ans) = db.register_query_watch(&q_range_watch, policy, 1000).expect("register range watch");
    assert_eq!(init_ans.body, QueryAnswerBody::Count { count: 11 });

    // Mutation outside [50, 60] (score = 500): 0 invalidations!
    db.execute_batch(&[WireOp::Create {
        type_name: "Metric".into(),
        external_id: Some("m-out".into()),
        fields: vec![
            ("score".into(), CanonicalValue::Int(500)),
            ("tag".into(), CanonicalValue::String("outside".into())),
        ],
    }])
    .expect("outside mutation");
    assert!(
        matches!(db.drain_due_watch(1010, 0, Some(1)), DrainDueWatch::Idle { settled: true, .. }),
        "mutation outside exact Range interval must leave watch idle & settled"
    );

    // Mutation inside [50, 60] (score = 55): dirties watch!
    db.execute_batch(&[WireOp::Create {
        type_name: "Metric".into(),
        external_id: Some("m-in".into()),
        fields: vec![
            ("score".into(), CanonicalValue::Int(55)),
            ("tag".into(), CanonicalValue::String("inside".into())),
        ],
    }])
    .expect("inside mutation");
    assert!(matches!(db.drain_due_watch(1020, 0, Some(2)), DrainDueWatch::NeedsOwnerFilter));
    match db.drain_due_watch(1020, 0, Some(1)) {
        DrainDueWatch::Ran { watch_id, answer, changed, cost_ms } => {
            assert_eq!(watch_id, wid);
            assert!(changed);
            assert!(cost_ms >= 1);
            assert_eq!(answer.into_json().body, QueryAnswerBody::Count { count: 12 });
        }
        other => panic!("expected Ran, got {other:?}"),
    }
    assert!(matches!(db.drain_due_watch(1030, 0, Some(1)), DrainDueWatch::Idle { settled: true, .. }));

    // Calling `drain_due_watch` inside an active transaction reports `WatchError(InvalidArgument)`.
    db.execute_batch(&[WireOp::Create {
        type_name: "Metric".into(),
        external_id: Some("m-in-2".into()),
        fields: vec![
            ("score".into(), CanonicalValue::Int(56)),
            ("tag".into(), CanonicalValue::String("inside2".into())),
        ],
    }])
    .expect("inside mutation 2");
    db.transact_scoped(TransactOptions::default(), || {
        match db.drain_due_watch(1040, 0, Some(1)) {
            DrainDueWatch::WatchError { watch_id, error } => {
                assert_eq!(watch_id, wid);
                assert_eq!(error.code, elmdb::ErrorCode::InvalidArgument);
            }
            other => panic!("expected WatchError(InvalidArgument), got {other:?}"),
        }
        Ok(())
    })
    .expect("transact");
    // Closed DB reports `Idle { settled: true }` without spurious `NeedsOwnerFilter`.
    db.close().expect("close");
    assert!(matches!(db.drain_due_watch(1050, 0, Some(1)), DrainDueWatch::Idle { settled: true, .. }));
}

/// Stage 3C CI count assertions covering:
/// 1. Graph ops (`hops`, `shortestPath`, `ppr`, `leiden`, `jaccard`, `adamicAdar`, `degrees`) — 1 snapshot, 0 hops.
/// 2. `ids()` batched lookup + `afterCursor` keyset pagination (page 2 scans O(page_size), not O(offset + page_size)).
/// 3. Write op counts (`Create`, `Link`, `Unlink`) + `advanceCursor` / `changedSince`.
/// 4. Closure watch (`read_tracked_watch` / `tracked_watch_changed`) 0-read skip on untouched commit.
#[test]
fn stage3c_graph_pagination_writes_and_closure_watch_counts() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path(), OpenOptions { unsafe_test_no_sync: true, ..OpenOptions::default() })
        .expect("open db");
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Node": {
                "fields": {
                    "group": { "type": "string" },
                    "seq": { "type": "integer" },
                    "tag": { "type": "string", "optional": true }
                },
                "indexes": {
                    "by_group_seq": {
                        "kind": "value",
                        "fields": ["group", "seq"],
                        "include": ["tag"]
                    },
                    "by_seq": {
                        "kind": "value",
                        "fields": ["seq"]
                    }
                }
            },
            "Noise": {
                "fields": { "note": { "type": "string" } }
            }
        },
        "relations": {
            "LINKS": {
                "cardinality": "manyToMany"
            }
        }
    }))
    .expect("schema");
    db.set_schema(&schema).expect("set_schema");

    // Seed 120 Nodes in `g1` linked in a chain + cross-links.
    let mut seed_ops = Vec::with_capacity(240);
    for i in 0..120i64 {
        seed_ops.push(WireOp::Create {
            type_name: "Node".into(),
            external_id: Some(format!("n-{i:03}")),
            fields: vec![("group".into(), CanonicalValue::String("g1".into())), ("seq".into(), CanonicalValue::Int(i))],
        });
    }
    for i in 0..40i64 {
        seed_ops.push(WireOp::Link {
            source: elmdb::EntityTarget::ExternalId(format!("n-{i:03}")),
            rel_kind: "LINKS".into(),
            target: elmdb::EntityTarget::ExternalId(format!("n-{:03}", i + 1)),
            weight: None,
            info: None,
        });
    }
    for i in 0..10i64 {
        seed_ops.push(WireOp::Link {
            source: elmdb::EntityTarget::ExternalId("n-000".into()),
            rel_kind: "LINKS".into(),
            target: elmdb::EntityTarget::ExternalId(format!("n-{:03}", i + 2)),
            weight: None,
            info: None,
        });
    }
    db.execute_batch(&seed_ops).expect("seed graph");
    let _ = db.get_row("n-000").expect("warm reader");

    // 1. Graph ops: 1 snapshot, 0 actor hops, bounded reads.
    let graph_queries: Vec<(&str, QuerySpec)> = vec![
        (
            "graph_hops",
            spec(json!({
                "source": { "kind": "ids", "ids": ["n-000"] },
                "steps": [{ "kind": "hops", "relKinds": ["LINKS"], "dir": "out", "minHops": 1, "maxHops": 2 }],
                "terminal": { "kind": "ids" }
            })),
        ),
        (
            "graph_shortest_path",
            spec(json!({
                "source": { "kind": "ids", "ids": ["n-000"] },
                "steps": [{ "kind": "shortestPath", "targetId": "n-005", "relKinds": ["LINKS"], "dir": "out", "maxHops": 8 }],
                "terminal": { "kind": "ids" }
            })),
        ),
        (
            "graph_ppr",
            spec(json!({
                "source": { "kind": "type", "typeName": "Node" },
                "steps": [{ "kind": "graphPpr", "seeds": [["n-000", 1.0]], "relKinds": ["LINKS"], "damping": 0.85, "iterations": 15, "tolerance": 1e-6 }]
            })),
        ),
        (
            "graph_leiden",
            spec(json!({
                "source": { "kind": "type", "typeName": "Node" },
                "steps": [{ "kind": "graphLeiden", "relKinds": ["LINKS"], "resolution": 1.0, "seed": 42, "iterations": 5 }]
            })),
        ),
        (
            "graph_jaccard",
            spec(json!({
                "source": { "kind": "type", "typeName": "Node" },
                "steps": [{ "kind": "graphJaccard", "seedId": "n-000", "relKinds": ["LINKS"], "dir": "out", "topK": 5 }],
                "terminal": { "kind": "hits", "fields": [], "highlights": false }
            })),
        ),
        (
            "graph_adamic_adar",
            spec(json!({
                "source": { "kind": "type", "typeName": "Node" },
                "steps": [{ "kind": "graphAdamicAdar", "seedId": "n-000", "relKinds": ["LINKS"], "dir": "out", "topK": 5 }],
                "terminal": { "kind": "hits", "fields": [], "highlights": false }
            })),
        ),
        (
            "graph_degrees",
            spec(json!({
                "source": { "kind": "ids", "ids": ["n-000", "n-001", "n-002"] },
                "steps": [],
                "terminal": { "kind": "degrees", "relKinds": ["LINKS"], "dir": "both" }
            })),
        ),
    ];
    for (name, q) in graph_queries {
        let (_ans, c) = measure(|| db.execute_query_spec(&q, ExecBudgets::default()).expect(name));
        log_counts(name, c);
        assert_eq!(c.snapshots, 1, "{name} snapshots: {c:?}");
        assert_eq!(c.actor_hops, 0, "{name} actor_hops: {c:?}");
        assert!(c.pages_read <= 20, "{name} pages_read <= 20: {c:?}");
    }

    // 2. `ids()` batched lookup + `afterCursor` keyset pagination (page 2 near end scans O(page_size), not O(N)!).
    let q_batch_ids = spec(json!({
        "source": { "kind": "ids", "ids": ["n-000", "n-010", "n-020", "n-030", "n-040"] },
        "steps": [],
        "terminal": { "kind": "rows", "fields": ["seq"] }
    }));
    let (ans_batch, c_batch) = measure(|| db.execute_query_spec(&q_batch_ids, ExecBudgets::default()).expect("ids"));
    log_counts("stage3c_ids_batch_5", c_batch);
    assert_eq!(c_batch.snapshots, 1);
    assert_eq!(c_batch.actor_hops, 0);
    assert_eq!(c_batch.entity_gets, 5, "ids(5) must read exactly 5 entity rows: {c_batch:?}");
    assert!(matches!(ans_batch.body, QueryAnswerBody::Rows { rows } if rows.len() == 5));

    // Seek near end (`offset: 95`, `limit: 5`), then page 2 via `afterCursor` (`by_seq` direct keyset seek)!
    let q_p1 = spec(json!({
        "source": { "kind": "type", "typeName": "Node" },
        "steps": [
            { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc", "offset": 95, "limit": 5 }
        ],
        "terminal": { "kind": "ids" }
    }));
    let ans_p1 = db.execute_query_spec(&q_p1, ExecBudgets::default()).expect("p1");
    let tok = ans_p1.next_cursor.clone().expect("p1 must return opaque next_cursor");
    let q_p2 = spec(json!({
        "source": { "kind": "type", "typeName": "Node" },
        "steps": [
            { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc", "afterCursor": tok, "limit": 5 }
        ],
        "terminal": { "kind": "ids" }
    }));
    let (ans_p2, c_p2) = measure(|| db.execute_query_spec(&q_p2, ExecBudgets::default()).expect("p2"));
    log_counts("stage3c_after_cursor_page2", c_p2);
    let QueryAnswerBody::Ids { ids: p2_ids } = ans_p2.body else { panic!("expected Ids") };
    assert_eq!(p2_ids, vec!["n-100", "n-101", "n-102", "n-103", "n-104"]);
    assert_eq!(c_p2.snapshots, 1);
    assert_eq!(c_p2.actor_hops, 0);
    assert_eq!(c_p2.entity_gets, 0, "afterCursor page 2 on covering index must do 0 entity_gets: {c_p2:?}");
    assert!(c_p2.hw_scan_rows <= 10, "afterCursor page 2 must seek directly (<= 10 scanned rows): {c_p2:?}");

    // 3. Write op counts (`Create` + `Link` + `Unlink`) + `advanceCursor` / `changedSince`.
    let before_writes = db.last_commit().expect("last_commit");
    let (_, c_write) = measure(|| {
        db.execute_batch(&[
            WireOp::Create {
                type_name: "Node".into(),
                external_id: Some("n-new".into()),
                fields: vec![
                    ("group".into(), CanonicalValue::String("g1".into())),
                    ("seq".into(), CanonicalValue::Int(500)),
                ],
            },
            WireOp::Link {
                source: elmdb::EntityTarget::ExternalId("n-new".into()),
                rel_kind: "LINKS".into(),
                target: elmdb::EntityTarget::ExternalId("n-000".into()),
                weight: None,
                info: None,
            },
            WireOp::Unlink {
                source: elmdb::EntityTarget::ExternalId("n-new".into()),
                rel_kind: Some("LINKS".into()),
                target: Some(elmdb::EntityTarget::ExternalId("n-000".into())),
            },
        ])
        .expect("write batch")
    });
    log_counts("stage3c_write_create_link_unlink", c_write);
    let after_writes = db.last_commit().expect("last_commit");
    assert!(after_writes > before_writes);
    let (chg, c_chg) = measure(|| {
        db.changed_since(
            &["Node"],
            &elmdb::ChangedPosition::at(elmdb::Seq::from_be_bytes(before_writes.to_be_bytes())),
            64,
        )
        .expect("changed_since")
    });
    log_counts("stage3c_changed_since", c_chg);
    assert!(chg.complete);
    assert!(chg.ids.contains(&"n-new".to_owned()));
    let (cur_adv, c_cur) = measure(|| {
        db.transact_scoped(TransactOptions::default(), || {
            db.advance_cursor(
                "node_proj",
                None,
                &elmdb::CursorAdvanceSpec {
                    position: elmdb::CursorPositionTarget::Concrete(chg.next.clone()),
                    pass: elmdb::CursorPassTarget::None,
                    version: 1,
                },
            )
        })
        .expect("advance_cursor")
    });
    log_counts("stage3c_advance_cursor", c_cur);
    assert_eq!(cur_adv.version, 1);
    assert!(c_write.pages_read <= 16, "write batch pages_read <= 16: {c_write:?}");
    assert!(c_chg.pages_read <= 4, "changed_since pages_read <= 4: {c_chg:?}");
    assert!(c_cur.pages_read <= 8, "advance_cursor pages_read <= 8: {c_cur:?}");

    // 4. Closure watch (`read_tracked_watch` / `tracked_watch_changed`): untouched commit -> 0 entity/scan reads!
    let cw_id = 77u64;
    let (cnt, _read_seq) = db
        .read_tracked_watch(cw_id, |ro| {
            let q_cnt = spec(json!({
                "source": { "kind": "type", "typeName": "Node" },
                "steps": [],
                "terminal": { "kind": "count" }
            }));
            let ans = ro.execute_query_spec(&q_cnt, ExecBudgets::default())?;
            let QueryAnswerBody::Count { count } = ans.body else { unreachable!() };
            Ok(count)
        })
        .expect("read_tracked_watch");
    assert_eq!(cnt, 121);

    // Mutate unrelated `Noise` type -> `tracked_watch_changed` must report `false` with 0 entity_gets & 0 hw_scans!
    db.execute_batch(&[WireOp::Create {
        type_name: "Noise".into(),
        external_id: Some("noise-1".into()),
        fields: vec![("note".into(), CanonicalValue::String("unrelated".into()))],
    }])
    .expect("create noise");
    let (changed_noise, c_untouched) =
        measure(|| db.tracked_watch_changed(cw_id).expect("tracked_watch_changed noise"));
    log_counts("stage3c_closure_watch_untouched_commit", c_untouched);
    assert!(!changed_noise, "unrelated Noise write must NOT dirty Node closure watch");
    assert_eq!(c_untouched.entity_gets, 0, "untouched closure watch check must do 0 entity_gets: {c_untouched:?}");
    assert_eq!(c_untouched.hw_scans, 0, "untouched closure watch check must do 0 hw_scans: {c_untouched:?}");

    // Mutate `Node` -> `tracked_watch_changed` reports `true`!
    db.execute_batch(&[WireOp::Create {
        type_name: "Node".into(),
        external_id: Some("n-dirty".into()),
        fields: vec![("group".into(), CanonicalValue::String("g1".into())), ("seq".into(), CanonicalValue::Int(501))],
    }])
    .expect("create node");
    let changed_node = db.tracked_watch_changed(cw_id).expect("tracked_watch_changed node");
    assert!(changed_node, "Node write must dirty Node closure watch");

    // 5. Stage B 0-hop owner-thread durability & receipt checks (`H4`):
    //    `last_commit()`, `durable(seq)`, and `read_scoped_receipt(...)` must each take 0 actor hops.
    let (head_seq, c_last_commit) = measure(|| db.last_commit().expect("last_commit"));
    log_counts("stage_b_last_commit", c_last_commit);
    assert_eq!(c_last_commit.actor_hops, 0, "owner-thread last_commit() must take 0 actor hops: {c_last_commit:?}");

    let (_dur_state, c_durable) = measure(|| db.durable(head_seq).expect("durable"));
    log_counts("stage_b_durable", c_durable);
    assert_eq!(c_durable.actor_hops, 0, "owner-thread durable(seq) must take 0 actor hops: {c_durable:?}");

    let (ro_receipt, c_ro_receipt) =
        measure(|| db.read_scoped_receipt(|ro| Ok(ro.get_row("n-dirty")?.is_some())).expect("read_scoped_receipt"));
    log_counts("stage_b_read_scoped_receipt", c_ro_receipt);
    assert!(ro_receipt.value);
    assert_eq!(ro_receipt.read_seq, head_seq);
    assert_eq!(c_ro_receipt.snapshots, 1);
    assert_eq!(
        c_ro_receipt.actor_hops, 0,
        "owner-thread read_scoped_receipt() must take 0 actor hops (both read and durable probe): {c_ro_receipt:?}"
    );

    db.close().expect("close");
}

#[test]
fn stage_d1_single_partition_value_and_keyset_bounds_counts() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path(), OpenOptions::default()).expect("open");
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Entry": {
                "fields": {
                    "threadId": { "type": "string" },
                    "seq": { "type": "integer", "optional": true, "nullable": false },
                    "tag": { "type": "string", "optional": true, "nullable": true },
                    "title": { "type": "string", "optional": true, "nullable": false },
                    "payload": { "type": "any", "optional": true, "nullable": true },
                    "text": { "type": "string" }
                },
                "indexes": {
                    "by_seq": {
                        "kind": "value",
                        "fields": ["seq"],
                        "include": ["threadId", "text"],
                        "previewField": ["text", 200]
                    },
                    "by_tag": {
                        "kind": "value",
                        "fields": ["tag"]
                    },
                    "by_payload": {
                        "kind": "value",
                        "fields": ["payload"]
                    },
                    "by_thread_seq": {
                        "kind": "value",
                        "fields": ["threadId", "seq"],
                        "include": ["text"],
                        "previewField": ["text", 200]
                    },
                    "by_title_en": {
                        "kind": "order",
                        "field": "title",
                        "locale": "en"
                    }
                }
            },
            "Peer": {
                "fields": {
                    "label": { "type": "string" }
                }
            }
        }
    }))
    .expect("parse schema");
    db.declare_schema(&schema).expect("declare schema");

    // Seed 600 Entry rows across 2 threads (`t1`: 500 rows, `t2`: 100 rows) + 120 Peer rows:
    // - Null / omitted optional fields (`seq` omitted on 10 t2 rows, `tag` omitted or explicit Null)
    // - Duplicate sort keys (`seq` has duplicates, `tag` has exact 240 B and >240 B cut ties)
    // - Array / Object structured values in `payload`
    // - Long `text` (> 600 B) exercising covering `previewField`
    let cut_prefix = "P".repeat(240);
    let exact_240 = cut_prefix.clone();
    let mut ops = Vec::with_capacity(720);
    for i in 0..600usize {
        let thread_id = if i < 500 { "t1" } else { "t2" };
        let mut fields = vec![
            ("threadId".into(), CanonicalValue::String(thread_id.into())),
            ("text".into(), CanonicalValue::String(format!("entry-{i:04}-{}", "x".repeat(600)))),
        ];
        // Leave `seq` omitted on 10 t2 rows (590..600) to test Null/missing in single-partition TAG_MAIN
        if i < 590 {
            // Include duplicate seqs on t2 while keeping t1 seqs 0..500 paired cleanly (with duplicates every 25)
            let seq_val = if i < 500 { (i / 2) as i64 } else { (i as i64) * 10 };
            fields.push(("seq".into(), CanonicalValue::Int(seq_val)));
        }
        // `tag`: mix omitted, explicit Null, short strings, exact 240 B, and a 6-row >240 B cut tie group!
        match i {
            0..=3 => {} // omitted optional+nullable
            4..=7 => fields.push(("tag".into(), CanonicalValue::Null)),
            8 => fields.push(("tag".into(), CanonicalValue::String(exact_240.clone()))),
            9..=14 => {
                // 6 rows sharing identical 240-byte prefix in reverse suffix order so raw EntityKey order != value order!
                let suffix = (b'z' - (i - 9) as u8) as char;
                fields.push(("tag".into(), CanonicalValue::String(format!("{cut_prefix}{suffix}-{i:04}"))));
            }
            _ => fields.push(("tag".into(), CanonicalValue::String(format!("tag-{:04}", i % 150)))),
        }
        // `title` for ICU OrderIndex ("en"): 10 missing (0..10), 6 >260 B collation-cut ties (10..16), rest normal strings
        if (10..16).contains(&i) {
            let long_col = "alpha ".repeat(80);
            let suffix = (b'z' - (i - 10) as u8) as char;
            fields.push(("title".into(), CanonicalValue::String(format!("{long_col}{suffix}{i:04}"))));
        } else if i >= 16 {
            fields.push(("title".into(), CanonicalValue::String(format!("Title {:04}", (i * 37) % 500))));
        }
        // `payload`: structured Null / Bool / Int / String / Array / Object values
        let payload_val = match i % 6 {
            0 => CanonicalValue::Null,
            1 => CanonicalValue::Bool(i % 12 == 1),
            2 => CanonicalValue::Int((i as i64) - 200),
            3 => CanonicalValue::String(format!("s-{i:04}")),
            4 => CanonicalValue::Array(vec![CanonicalValue::Int((i % 7) as i64), CanonicalValue::Int(i as i64)]),
            _ => CanonicalValue::Object(
                [
                    ("k".to_string(), CanonicalValue::Int((i % 11) as i64)),
                    ("n".to_string(), CanonicalValue::Int(i as i64)),
                ]
                .into_iter()
                .collect(),
            ),
        };
        fields.push(("payload".into(), payload_val));
        ops.push(WireOp::Create { type_name: "Entry".into(), external_id: Some(format!("e-{i:04}")), fields });
    }
    for j in 0..120usize {
        ops.push(WireOp::Create {
            type_name: "Peer".into(),
            external_id: Some(format!("p-{j:04}")),
            fields: vec![("label".into(), CanonicalValue::String(format!("peer-{j:04}")))],
        });
    }
    db.execute_batch(&ops).expect("seed stage d1");

    // Warm snapshot/schema cache once before measuring page counts.
    let _ = db
        .execute_query_spec(
            &spec(json!({
                "source": { "kind": "type", "typeName": "Peer" },
                "steps": [],
                "terminal": { "kind": "count" }
            })),
            ExecBudgets::default(),
        )
        .expect("warm");

    // Helper: paginate an `ids` query to exhaustion via `afterCursor` and compare with unpaginated answer!
    let paginate_all_ids = |make_page_query: &dyn Fn(Option<&str>) -> QuerySpec| -> (Vec<String>, Vec<OpCounts>) {
        let mut all_ids = Vec::new();
        let mut page_counts = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let q = make_page_query(cursor.as_deref());
            let (ans, c) = measure(|| db.execute_query_spec(&q, ExecBudgets::default()).expect("page ids"));
            let QueryAnswerBody::Ids { ids } = ans.body else { panic!("expected Ids") };
            page_counts.push(c);
            if ids.is_empty() {
                break;
            }
            all_ids.extend(ids);
            match ans.next_cursor {
                Some(nc) => cursor = Some(nc),
                None => break,
            }
        }
        (all_ids, page_counts)
    };

    for dir_str in ["asc", "desc"] {
        // -----------------------------------------------------------------------
        // Path 1: Single-column `Value` index (`by_seq` with Nulls + duplicates,
        //         `by_payload` with Array/Object, and `by_tag` with 240 B / >240 B cut ties)
        // -----------------------------------------------------------------------
        let full_seq = db
            .execute_query_spec(
                &spec(json!({
                    "source": { "kind": "type", "typeName": "Entry" },
                    "steps": [{ "kind": "orderSlice", "by": "field", "field": "seq", "dir": dir_str }],
                    "terminal": { "kind": "ids" }
                })),
                ExecBudgets::default(),
            )
            .expect("full seq");
        let QueryAnswerBody::Ids { ids: expected_seq_ids } = full_seq.body else { unreachable!() };
        assert_eq!(expected_seq_ids.len(), 600);

        let (paged_seq_ids, seq_counts) = paginate_all_ids(&|after| {
            let mut step = json!({ "kind": "orderSlice", "by": "field", "field": "seq", "dir": dir_str, "limit": 20 });
            if let Some(tok) = after {
                step["afterCursor"] = json!(tok);
            }
            spec(json!({
                "source": { "kind": "type", "typeName": "Entry" },
                "steps": [step],
                "terminal": { "kind": "ids" }
            }))
        });
        assert_eq!(paged_seq_ids, expected_seq_ids, "Path 1 by_seq {dir_str} pagination mismatch");
        let p1 = seq_counts[0];
        for (idx, c_k) in seq_counts.iter().take(30).enumerate().skip(1) {
            assert_eq!(c_k.entity_gets, 0, "Path 1 by_seq {dir_str} page {idx} must do 0 entity_gets: {c_k:?}");
            assert_eq!(c_k.ext_id_gets, 0, "Path 1 by_seq {dir_str} page {idx} must do 0 ext_id_gets: {c_k:?}");
            assert_eq!(c_k.hw_scans, 1, "Path 1 by_seq {dir_str} page {idx} must do 1 hw_scan: {c_k:?}");
            assert_eq!(c_k.hw_scan_rows, 20, "Path 1 by_seq {dir_str} page {idx} must scan exact 20 rows: {c_k:?}");
            assert!(
                c_k.pages_read <= p1.pages_read + 2,
                "Path 1 by_seq {dir_str} page {idx} O(log N + page) pages_read={} vs p1={}: {c_k:?}",
                c_k.pages_read,
                p1.pages_read
            );
        }

        // Structured Array/Object total-order pagination (`by_payload`, limit 25)
        let full_payload = db
            .execute_query_spec(
                &spec(json!({
                    "source": { "kind": "type", "typeName": "Entry" },
                    "steps": [{ "kind": "orderSlice", "by": "field", "field": "payload", "dir": dir_str }],
                    "terminal": { "kind": "ids" }
                })),
                ExecBudgets::default(),
            )
            .expect("full payload");
        let QueryAnswerBody::Ids { ids: expected_payload_ids } = full_payload.body else { unreachable!() };
        let (paged_payload_ids, payload_counts) = paginate_all_ids(&|after| {
            let mut step =
                json!({ "kind": "orderSlice", "by": "field", "field": "payload", "dir": dir_str, "limit": 25 });
            if let Some(tok) = after {
                step["afterCursor"] = json!(tok);
            }
            spec(json!({
                "source": { "kind": "type", "typeName": "Entry" },
                "steps": [step],
                "terminal": { "kind": "ids" }
            }))
        });
        assert_eq!(paged_payload_ids, expected_payload_ids, "Path 1 by_payload {dir_str} pagination mismatch");
        assert!(
            payload_counts[1].entity_gets <= 1,
            "Path 1 by_payload {dir_str} page 2 entity_gets <= 1 (boundary cursor only): {:?}",
            payload_counts[1]
        );

        // Cut-tie pagination (`by_tag`, limit 4 so pagination cuts directly through BOTH the 8-row Null
        // tie group and the 6-row >240 B `cut` tie group in both `asc` and `desc`!)
        let full_tag = db
            .execute_query_spec(
                &spec(json!({
                    "source": { "kind": "type", "typeName": "Entry" },
                    "steps": [{ "kind": "orderSlice", "by": "field", "field": "tag", "dir": dir_str }],
                    "terminal": { "kind": "ids" }
                })),
                ExecBudgets::default(),
            )
            .expect("full tag");
        let QueryAnswerBody::Ids { ids: expected_tag_ids } = full_tag.body else { unreachable!() };
        let (paged_tag_ids, tag_counts) = paginate_all_ids(&|after| {
            let mut step = json!({ "kind": "orderSlice", "by": "field", "field": "tag", "dir": dir_str, "limit": 4 });
            if let Some(tok) = after {
                step["afterCursor"] = json!(tok);
            }
            spec(json!({
                "source": { "kind": "type", "typeName": "Entry" },
                "steps": [step],
                "terminal": { "kind": "ids" }
            }))
        });
        assert_eq!(paged_tag_ids, expected_tag_ids, "Path 1 by_tag (with >240B cut ties) {dir_str} mismatch");
        // The full query above warmed this snapshot's six-row collision group.
        // Resuming inside it should only need to resolve the last emitted cursor.
        for (idx, c_t) in tag_counts.iter().enumerate() {
            assert!(c_t.entity_gets <= 1, "Path 1 by_tag {dir_str} page {idx} reread a warm tie group: {c_t:?}");
        }

        // -----------------------------------------------------------------------
        // Path 2: `CompoundValueOrder` (`WHERE threadId = 't1' ORDER BY seq Asc/Desc LIMIT 20` -> `ids()`)
        // -----------------------------------------------------------------------
        let full_comp_ids = db
            .execute_query_spec(
                &spec(json!({
                    "source": { "kind": "type", "typeName": "Entry" },
                    "steps": [
                        { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "t1" } },
                        { "kind": "orderSlice", "by": "field", "field": "seq", "dir": dir_str }
                    ],
                    "terminal": { "kind": "ids" }
                })),
                ExecBudgets::default(),
            )
            .expect("full compound ids");
        let QueryAnswerBody::Ids { ids: expected_comp_ids } = full_comp_ids.body else { unreachable!() };
        assert_eq!(expected_comp_ids.len(), 500);

        let (paged_comp_ids, comp_counts) = paginate_all_ids(&|after| {
            let mut step = json!({ "kind": "orderSlice", "by": "field", "field": "seq", "dir": dir_str, "limit": 20 });
            if let Some(tok) = after {
                step["afterCursor"] = json!(tok);
            }
            spec(json!({
                "source": { "kind": "type", "typeName": "Entry" },
                "steps": [
                    { "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "t1" } },
                    step
                ],
                "terminal": { "kind": "ids" }
            }))
        });
        assert_eq!(paged_comp_ids, expected_comp_ids, "Path 2 CompoundValueOrder {dir_str} mismatch");
        let cp1 = comp_counts[0];
        for (idx, c_k) in comp_counts.iter().take(25).enumerate().skip(1) {
            assert_eq!(c_k.entity_gets, 0, "Path 2 CompoundValueOrder {dir_str} page {idx} entity_gets: {c_k:?}");
            assert_eq!(c_k.ext_id_gets, 0, "Path 2 CompoundValueOrder {dir_str} page {idx} ext_id_gets: {c_k:?}");
            assert_eq!(c_k.hw_scans, 1, "Path 2 CompoundValueOrder {dir_str} page {idx} hw_scans: {c_k:?}");
            assert_eq!(c_k.hw_scan_rows, 20, "Path 2 CompoundValueOrder {dir_str} page {idx} hw_scan_rows: {c_k:?}");
            assert!(
                c_k.pages_read <= cp1.pages_read + 2,
                "Path 2 CompoundValueOrder {dir_str} page {idx} pages_read={} vs p1={}",
                c_k.pages_read,
                cp1.pages_read
            );
        }

        // -----------------------------------------------------------------------
        // Path 3: `CoveringRows` (`WHERE threadId = 't1' ORDER BY seq` & unfiltered `ORDER BY seq`, previewFields)
        // -----------------------------------------------------------------------
        for filtered in [true, false] {
            let mut all_cov_ids = Vec::new();
            let mut cov_counts = Vec::new();
            let mut cursor: Option<String> = None;
            loop {
                let mut steps = Vec::new();
                if filtered {
                    steps.push(json!({ "kind": "filter", "expr": { "op": "eq", "field": "threadId", "value": "t1" } }));
                }
                let mut ostep =
                    json!({ "kind": "orderSlice", "by": "field", "field": "seq", "dir": dir_str, "limit": 20 });
                if let Some(tok) = cursor.as_deref() {
                    ostep["afterCursor"] = json!(tok);
                }
                steps.push(ostep);
                let q_cov = spec(json!({
                    "source": { "kind": "type", "typeName": "Entry" },
                    "steps": steps,
                    "terminal": {
                        "kind": "rows",
                        "fields": ["threadId", "seq", "text"],
                        "previewFields": { "text": 200 }
                    }
                }));
                let (ans, c) = measure(|| db.execute_query_spec(&q_cov, ExecBudgets::default()).expect("cov rows"));
                let QueryAnswerBody::Rows { rows } = ans.body else { panic!("expected Rows") };
                cov_counts.push(c);
                if rows.is_empty() {
                    break;
                }
                for r in &rows {
                    let txt = r.fields.get("text").and_then(|v| v.as_str()).expect("preview text");
                    assert!(txt.len() <= 200, "preview text must stay <= 200 bytes");
                    all_cov_ids.push(r.id.clone());
                }
                match ans.next_cursor {
                    Some(nc) => cursor = Some(nc),
                    None => break,
                }
            }
            let expected = if filtered { &expected_comp_ids } else { &expected_seq_ids };
            assert_eq!(&all_cov_ids, expected, "Path 3 CoveringRows filtered={filtered} {dir_str} mismatch");
            let cov_p1 = cov_counts[0];
            let full_pages = expected.len() / 20;
            for (idx, c_k) in cov_counts.iter().take(full_pages).enumerate().skip(1) {
                assert_eq!(
                    c_k.entity_gets, 0,
                    "Path 3 CoveringRows filtered={filtered} {dir_str} page {idx} must do 0 entity_gets: {c_k:?}"
                );
                assert_eq!(
                    c_k.ext_id_gets, 0,
                    "Path 3 CoveringRows filtered={filtered} {dir_str} page {idx} must do 0 ext_id_gets: {c_k:?}"
                );
                assert_eq!(
                    c_k.hw_scans, 1,
                    "Path 3 CoveringRows filtered={filtered} {dir_str} page {idx} must do 1 hw_scan: {c_k:?}"
                );
                assert_eq!(
                    c_k.hw_scan_rows, 20,
                    "Path 3 CoveringRows filtered={filtered} {dir_str} page {idx} must scan 20 rows: {c_k:?}"
                );
                assert!(
                    c_k.pages_read <= cov_p1.pages_read + 2,
                    "Path 3 CoveringRows filtered={filtered} {dir_str} page {idx} pages_read={} vs p1={}",
                    c_k.pages_read,
                    cov_p1.pages_read
                );
            }
        }

        // -----------------------------------------------------------------------
        // Path 4: `TypeKeyOrder` & `TypesKeyOrder` (`by: "entityKey"`, `Asc` & `Desc`)
        // -----------------------------------------------------------------------
        let full_tk = db
            .execute_query_spec(
                &spec(json!({
                    "source": { "kind": "type", "typeName": "Entry" },
                    "steps": [{ "kind": "orderSlice", "by": "entityKey", "dir": dir_str }],
                    "terminal": { "kind": "ids" }
                })),
                ExecBudgets::default(),
            )
            .expect("full TypeKeyOrder");
        let QueryAnswerBody::Ids { ids: expected_tk_ids } = full_tk.body else { unreachable!() };
        assert_eq!(expected_tk_ids.len(), 600);

        let (paged_tk_ids, tk_counts) = paginate_all_ids(&|after| {
            let mut step = json!({ "kind": "orderSlice", "by": "entityKey", "dir": dir_str, "limit": 20 });
            if let Some(tok) = after {
                step["afterCursor"] = json!(tok);
            }
            spec(json!({
                "source": { "kind": "type", "typeName": "Entry" },
                "steps": [step],
                "terminal": { "kind": "ids" }
            }))
        });
        assert_eq!(paged_tk_ids, expected_tk_ids, "Path 4 TypeKeyOrder {dir_str} mismatch");
        let tk_p1 = tk_counts[0];
        for (idx, c_k) in tk_counts.iter().take(30).enumerate().skip(1) {
            assert_eq!(
                c_k.entity_gets, 20,
                "Path 4 TypeKeyOrder {dir_str} page {idx} must resolve only the 20 returned ids (not 600): {c_k:?}"
            );
            assert_eq!(c_k.hw_scans, 1, "Path 4 TypeKeyOrder {dir_str} page {idx} must do 1 hw_scan: {c_k:?}");
            assert_eq!(c_k.hw_scan_rows, 20, "Path 4 TypeKeyOrder {dir_str} page {idx} must scan 20 rows: {c_k:?}");
            assert!(
                c_k.pages_read <= tk_p1.pages_read + 2,
                "Path 4 TypeKeyOrder {dir_str} page {idx} pages_read={} vs p1={}",
                c_k.pages_read,
                tk_p1.pages_read
            );
        }

        // `TypesKeyOrder` (`["Entry", "Peer"]`, `Asc` & `Desc`)
        let full_tks = db
            .execute_query_spec(
                &spec(json!({
                    "source": { "kind": "types", "typeNames": ["Entry", "Peer"] },
                    "steps": [{ "kind": "orderSlice", "by": "entityKey", "dir": dir_str }],
                    "terminal": { "kind": "ids" }
                })),
                ExecBudgets::default(),
            )
            .expect("full TypesKeyOrder");
        let QueryAnswerBody::Ids { ids: expected_tks_ids } = full_tks.body else { unreachable!() };
        assert_eq!(expected_tks_ids.len(), 720);

        let (paged_tks_ids, tks_counts) = paginate_all_ids(&|after| {
            let mut step = json!({ "kind": "orderSlice", "by": "entityKey", "dir": dir_str, "limit": 20 });
            if let Some(tok) = after {
                step["afterCursor"] = json!(tok);
            }
            spec(json!({
                "source": { "kind": "types", "typeNames": ["Entry", "Peer"] },
                "steps": [step],
                "terminal": { "kind": "ids" }
            }))
        });
        assert_eq!(paged_tks_ids, expected_tks_ids, "Path 4 TypesKeyOrder {dir_str} mismatch");
        for (idx, c_k) in tks_counts.iter().take(36).enumerate().skip(1) {
            assert_eq!(
                c_k.entity_gets, 20,
                "Path 4 TypesKeyOrder {dir_str} page {idx} must resolve only the 20 returned ids (not 720): {c_k:?}"
            );
            assert!(c_k.hw_scans <= 2, "Path 4 TypesKeyOrder {dir_str} page {idx} must do <= 2 hw_scans: {c_k:?}");
            assert!(
                c_k.hw_scan_rows <= 40,
                "Path 4 TypesKeyOrder {dir_str} page {idx} must scan <= 40 rows across 2 types: {c_k:?}"
            );
        }

        // -----------------------------------------------------------------------
        // Path 5: `OrderIndex` (ICU locale "en", `Asc` & `Desc` across TAG_MISSING, strings, and cut ties)
        // -----------------------------------------------------------------------
        let full_ord = db
            .execute_query_spec(
                &spec(json!({
                    "source": { "kind": "type", "typeName": "Entry" },
                    "steps": [{ "kind": "orderSlice", "by": "field", "field": "title", "locale": "en", "dir": dir_str }],
                    "terminal": { "kind": "ids" }
                })),
                ExecBudgets::default(),
            )
            .expect("full OrderIndex");
        let QueryAnswerBody::Ids { ids: expected_ord_ids } = full_ord.body else { unreachable!() };
        assert_eq!(expected_ord_ids.len(), 600);

        let (paged_ord_ids, ord_counts) = paginate_all_ids(&|after| {
            let mut step = json!({
                "kind": "orderSlice",
                "by": "field",
                "field": "title",
                "locale": "en",
                "dir": dir_str,
                "limit": 20
            });
            if let Some(tok) = after {
                step["afterCursor"] = json!(tok);
            }
            spec(json!({
                "source": { "kind": "type", "typeName": "Entry" },
                "steps": [step],
                "terminal": { "kind": "ids" }
            }))
        });
        assert_eq!(paged_ord_ids, expected_ord_ids, "Path 5 OrderIndex {dir_str} mismatch");
        let ord_p1 = ord_counts[0];
        // Non-cut interior pages (pages 5..25) must do <= 1 entity_get (at most the 1 boundary row for next_cursor)
        // and scan <= 20 rows!
        for (idx, c_k) in ord_counts.iter().take(25).enumerate().skip(5) {
            assert!(
                c_k.entity_gets <= 1,
                "Path 5 OrderIndex {dir_str} interior page {idx} must do <= 1 entity_get: {c_k:?}"
            );
            assert!(
                c_k.hw_scan_rows <= 20,
                "Path 5 OrderIndex {dir_str} interior page {idx} must scan <= 20 rows: {c_k:?}"
            );
            assert!(
                c_k.pages_read <= ord_p1.pages_read + 4,
                "Path 5 OrderIndex {dir_str} interior page {idx} pages_read={} vs p1={}",
                c_k.pages_read,
                ord_p1.pages_read
            );
        }

        // Also run a limit=4 pagination pass on `by_title_en` so keyset `afterCursor` cuts directly
        // through BOTH the 10-row `TAG_MISSING` group and the 6-row >256 B `cut` tie group in `asc` & `desc`!
        let (paged_ord_4, ord_4_counts) = paginate_all_ids(&|after| {
            let mut step = json!({
                "kind": "orderSlice",
                "by": "field",
                "field": "title",
                "locale": "en",
                "dir": dir_str,
                "limit": 4
            });
            if let Some(tok) = after {
                step["afterCursor"] = json!(tok);
            }
            spec(json!({
                "source": { "kind": "type", "typeName": "Entry" },
                "steps": [step],
                "terminal": { "kind": "ids" }
            }))
        });
        assert_eq!(paged_ord_4, expected_ord_ids, "Path 5 OrderIndex limit=4 {dir_str} mismatch");
        assert!(
            ord_4_counts.iter().any(|c| c.entity_gets > 1),
            "Path 5 OrderIndex limit=4 {dir_str} must exercise cut_cursor_filter across the 6-row cut tie group"
        );
    }

    let report = db.check(None).expect("db.check(None) must succeed");
    assert!(report.clean, "db.check(None) report must be clean: {report:?}");
    db.close().expect("close");
}

#[test]
fn stage_d2_zerocopy_counts_bmw_and_budgets() {
    let _serial = COUNT_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path(), OpenOptions::default()).expect("open");

    let schema_v1: Schema = serde_json::from_value(json!({
        "types": {
            "Doc": {
                "additionalFields": true,
                "fields": {
                    "label": { "type": "string" },
                    "group": { "type": "string" },
                    "score": { "type": "integer" },
                    "optNum": { "type": "integer", "optional": true, "nullable": true },
                    "bigBlob": { "type": "string", "optional": true },
                    "archivedSmall": { "type": "string", "optional": true },
                    "body": { "type": "string" }
                },
                "indexes": {
                    "by_label": { "kind": "value", "fields": ["label"] },
                    "by_score": { "kind": "value", "fields": ["score"] },
                    "by_opt": { "kind": "value", "fields": ["optNum"] },
                    "by_group_score": { "kind": "value", "fields": ["group", "score"] },
                    "fts": { "kind": "text", "fields": [["body", 1]] },
                    "pr": { "kind": "rank", "relations": ["LINKS"] }
                }
            },
            "Bulk": {
                "fields": {
                    "k": { "type": "integer" }
                },
                "indexes": {
                    "by_k": { "kind": "value", "fields": ["k"] }
                }
            },
            "RankNode": {
                "fields": {
                    "blob": { "type": "string" }
                }
            }
        },
        "relations": {
            "LINKS": {},
            "EDGES": {}
        }
    }))
    .expect("schema_v1");
    db.set_schema(&schema_v1).expect("set_schema");

    // Seed 320 `Doc` rows (spanning 3 BP128 blocks of 128 postings in `fts`), including:
    // - `doc-0000` with a 12 KiB spilled `bigBlob`, `archivedSmall = "arch-val"`, and `extraSmall = "extra-val"`
    // - 6 `> 240 B` `cut`-collision rows (`doc-0314..0319`) sharing a 250 B prefix on `label`
    let big_blob = "B".repeat(12_000);
    let cut_prefix = "P".repeat(250);
    let mut ops = Vec::with_capacity(700);
    for i in 0..320usize {
        let label = if i < 314 {
            format!("pre-{i:04}")
        } else if i < 317 {
            format!("{cut_prefix}-hit")
        } else {
            format!("{cut_prefix}-miss-{}", i - 317)
        };
        let group = if i % 2 == 0 { "g0" } else { "g1" };
        let body = if i == 295 { format!("common needle295 docbody {i}") } else { format!("common docbody {i}") };
        let mut fields = vec![
            ("label".into(), CanonicalValue::String(label)),
            ("group".into(), CanonicalValue::String(group.into())),
            ("score".into(), CanonicalValue::Int(i as i64)),
            ("body".into(), CanonicalValue::String(body)),
        ];
        if i < 10 {
            fields.push(("optNum".into(), CanonicalValue::Null));
        } else if i >= 20 {
            fields.push(("optNum".into(), CanonicalValue::Int(i as i64)));
        }
        if i == 0 {
            fields.push(("bigBlob".into(), CanonicalValue::String(big_blob.clone())));
            fields.push(("archivedSmall".into(), CanonicalValue::String("arch-val".into())));
            fields.push(("extraSmall".into(), CanonicalValue::String("extra-val".into())));
        }
        ops.push(WireOp::Create { type_name: "Doc".into(), external_id: Some(format!("doc-{i:04}")), fields });
    }
    for i in 0..50usize {
        ops.push(WireOp::Link {
            source: elmdb::EntityTarget::ExternalId(format!("doc-{i:04}")),
            rel_kind: "LINKS".into(),
            target: elmdb::EntityTarget::ExternalId(format!("doc-{:04}", (i + 1) % 50)),
            weight: None,
            info: None,
        });
    }
    // Seed 30 `RankNode` rows each holding a 10 KiB spilled blob so adding a Rank index later
    // proves `rank::rebuild_in_txn` touches 0 entity rows and 0 spilled blobs (`M8`).
    let rank_blob = "R".repeat(10_000);
    for i in 0..30usize {
        ops.push(WireOp::Create {
            type_name: "RankNode".into(),
            external_id: Some(format!("rn-{i:02}")),
            fields: vec![("blob".into(), CanonicalValue::String(rank_blob.clone()))],
        });
    }
    db.execute_batch(&ops).expect("seed docs & rank nodes");

    // Archive `archivedSmall` via `set_schema` (omitting `archivedSmall`) so `doc-0000` retains it as an archived field!
    let mut schema_arch = schema_v1.clone();
    schema_arch.types.get_mut("Doc").unwrap().fields.remove("archivedSmall");
    db.set_schema(&schema_arch).expect("archive archivedSmall");

    // Warm reader handle & schema cache.
    let _ = db.get_row("doc-0001").expect("warm reader");

    // -----------------------------------------------------------------------
    // 1. `H11.1`: `getField` on `extra`, archived, and missing fields must do 0 `blob_gets`
    //    even when the row owns a 12 KiB spilled declared `bigBlob`!
    // -----------------------------------------------------------------------
    let (v_extra, c_gf_extra) = measure(|| db.get_field("doc-0000", "extraSmall").expect("get_field extra"));
    log_counts("stage_d2_get_field_extra_with_spilled_sibling", c_gf_extra);
    assert_eq!(v_extra, Some(CanonicalValue::String("extra-val".into())));
    assert_eq!(c_gf_extra.blob_gets, 0, "get_field(extra) must read 0 sibling blobs: {c_gf_extra:?}");
    assert_eq!(c_gf_extra.entity_gets, 1, "get_field(extra) must read 1 entity row: {c_gf_extra:?}");

    let (v_arch, c_gf_arch) = measure(|| db.get_field("doc-0000", "archivedSmall").expect("get_field archived"));
    log_counts("stage_d2_get_field_archived_with_spilled_sibling", c_gf_arch);
    assert_eq!(v_arch, Some(CanonicalValue::String("arch-val".into())));
    assert_eq!(c_gf_arch.blob_gets, 0, "get_field(archived) must read 0 sibling blobs: {c_gf_arch:?}");

    let (v_miss, c_gf_miss) = measure(|| db.get_field("doc-0000", "noSuchField").expect("get_field missing"));
    log_counts("stage_d2_get_field_missing_with_spilled_sibling", c_gf_miss);
    assert_eq!(v_miss, None);
    assert_eq!(c_gf_miss.blob_gets, 0, "get_field(missing) must read 0 sibling blobs: {c_gf_miss:?}");

    // -----------------------------------------------------------------------
    // 2. `H11.2a`: `terminal: None` vs `Some(QueryTerminal::Ids)` parity (0 `entity_gets`)
    // -----------------------------------------------------------------------
    let q_term_none = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [
            { "kind": "filter", "expr": { "op": "range", "field": "score", "low": [10, true], "high": [30, false] } }
        ]
    }));
    let (ans_none, c_term_none) =
        measure(|| db.execute_query_spec(&q_term_none, ExecBudgets::default()).expect("terminal None"));
    log_counts("stage_d2_terminal_none_ids", c_term_none);
    let QueryAnswerBody::Ids { ids: ids_none } = ans_none.body else { panic!("expected Ids") };
    assert_eq!(ids_none.len(), 20);
    assert_eq!(c_term_none.entity_gets, 0, "terminal: None over Value index must do 0 entity_gets: {c_term_none:?}");

    // -----------------------------------------------------------------------
    // 3. `H11.2d`: `FuzzyLabel` `.ids()` and `.hits()` (no fields) do 0 `entity_gets` on non-cut hits
    // -----------------------------------------------------------------------
    let q_fuzzy_ids = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [
            { "kind": "score", "spec": { "kind": "fuzzyLabel", "field": "label", "query": "pre-0042", "maxDistance": 1 } },
            { "kind": "orderSlice", "by": "score", "dir": "desc", "limit": 5 }
        ],
        "terminal": { "kind": "ids" }
    }));
    let (ans_fz_ids, c_fz_ids) =
        measure(|| db.execute_query_spec(&q_fuzzy_ids, ExecBudgets::default()).expect("fuzzy ids"));
    log_counts("stage_d2_fuzzy_label_ids", c_fz_ids);
    let QueryAnswerBody::Ids { ids: fz_ids } = ans_fz_ids.body else { panic!("expected Ids") };
    assert!(!fz_ids.is_empty() && fz_ids[0] == "doc-0042");
    assert_eq!(c_fz_ids.entity_gets, 0, "FuzzyLabel ids() must do 0 entity_gets via TAG_MAIN ext_id: {c_fz_ids:?}");

    let q_fuzzy_hits = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [
            { "kind": "score", "spec": { "kind": "fuzzyLabel", "field": "label", "query": "pre-0042", "maxDistance": 1 } },
            { "kind": "orderSlice", "by": "score", "dir": "desc", "limit": 5 }
        ],
        "terminal": { "kind": "hits" }
    }));
    let (ans_fz_hits, c_fz_hits) =
        measure(|| db.execute_query_spec(&q_fuzzy_hits, ExecBudgets::default()).expect("fuzzy hits"));
    log_counts("stage_d2_fuzzy_label_hits_no_fields", c_fz_hits);
    assert!(matches!(ans_fz_hits.body, QueryAnswerBody::Hits { ref hits } if !hits.is_empty()));
    assert_eq!(c_fz_hits.entity_gets, 0, "FuzzyLabel hits() with no fields must do 0 entity_gets: {c_fz_hits:?}");

    // -----------------------------------------------------------------------
    // 4. `H11.4`: Pure single-index `Of(T).where(...).count()` in O(log N) (`0` `hw_scan_rows`, `0` `entity_gets`)
    // -----------------------------------------------------------------------
    let count_cases: Vec<(&str, serde_json::Value, u64)> = vec![
        ("range", json!({ "op": "range", "field": "score", "low": [100, true], "high": [250, false] }), 150),
        ("starts_with", json!({ "op": "startsWith", "field": "label", "prefix": "pre-01" }), 100),
        ("is_null", json!({ "op": "isNull", "field": "optNum" }), 20),
        ("in", json!({ "op": "in", "field": "label", "values": ["pre-0001", "pre-0050", "pre-0099", "pre-0050"] }), 3),
        ("is_present", json!({ "op": "isPresent", "field": "optNum" }), 300),
        ("ne", json!({ "op": "ne", "field": "label", "value": "pre-0001" }), 319),
        (
            "compound_eq_range",
            json!({
                "op": "and",
                "filters": [
                    { "op": "eq", "field": "group", "value": "g1" },
                    { "op": "range", "field": "score", "low": [100, true], "high": [200, false] }
                ]
            }),
            50,
        ),
    ];
    for (name, expr, expected_cnt) in count_cases {
        let q_cnt = spec(json!({
            "source": { "kind": "type", "typeName": "Doc" },
            "steps": [{ "kind": "filter", "expr": expr }],
            "terminal": { "kind": "count" }
        }));
        let (ans_c, c_cnt) = measure(|| db.execute_query_spec(&q_cnt, ExecBudgets::default()).expect("indexed count"));
        log_counts(&format!("stage_d2_count_{name}"), c_cnt);
        assert_eq!(ans_c.body, QueryAnswerBody::Count { count: expected_cnt }, "count mismatch on {name}");
        assert_eq!(c_cnt.entity_gets, 0, "count({name}) must do 0 entity_gets: {c_cnt:?}");
        assert_eq!(c_cnt.hw_scan_rows, 0, "count({name}) must do 0 hw_scan_rows via count_in: {c_cnt:?}");
        assert_eq!(c_cnt.hw_scans, 0, "count({name}) must do 0 hw_scans via count_in: {c_cnt:?}");
        assert!(c_cnt.hw_counts >= 1, "count({name}) must use >= 1 hw_counts: {c_cnt:?}");
    }

    // Soundness guard on `> 240 B` `cut` bound: `Eq(label, "{cut_prefix}-hit")` must verify primary rows
    // and return exact count `3` (excluding the 3 `{cut_prefix}-miss-*` siblings sharing the 240 B prefix)!
    let q_cut_cnt = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": "label", "value": format!("{cut_prefix}-hit") } }],
        "terminal": { "kind": "count" }
    }));
    let ans_cut_cnt = db.execute_query_spec(&q_cut_cnt, ExecBudgets::default()).expect("cut count");
    assert_eq!(ans_cut_cnt.body, QueryAnswerBody::Count { count: 3 }, "cut-bound count must exclude >240B collisions");

    // -----------------------------------------------------------------------
    // 5. `H11.5`: Lazy `BmwTermCursor` (0 block scans on 0-df AND term; lazy block seek on rare AND term)
    // -----------------------------------------------------------------------
    let q_bmw_zero_df = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [
            { "kind": "score", "spec": { "kind": "bm25f", "index": "fts", "query": "common nonexistentxyz", "requireAll": true } },
            { "kind": "orderSlice", "by": "score", "dir": "desc", "limit": 10 }
        ],
        "terminal": { "kind": "ids" }
    }));
    let (ans_bmw0, c_bmw0) =
        measure(|| db.execute_query_spec(&q_bmw_zero_df, ExecBudgets::default()).expect("bmw 0-df"));
    log_counts("stage_d2_bmw_require_all_zero_df", c_bmw0);
    assert_eq!(ans_bmw0.body, QueryAnswerBody::Ids { ids: vec![] });
    assert_eq!(c_bmw0.hw_scans, 0, "BM25 requireAll with 0-df term must open 0 TAG_BLOCK scans: {c_bmw0:?}");
    assert_eq!(c_bmw0.hw_scan_rows, 0, "BM25 requireAll with 0-df term must scan 0 rows: {c_bmw0:?}");

    let q_bmw_rare = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [
            { "kind": "score", "spec": { "kind": "bm25f", "index": "fts", "query": "common needle295", "requireAll": true } },
            { "kind": "orderSlice", "by": "score", "dir": "desc", "limit": 10 }
        ],
        "terminal": { "kind": "ids" }
    }));
    let (ans_bmwr, c_bmwr) = measure(|| db.execute_query_spec(&q_bmw_rare, ExecBudgets::default()).expect("bmw rare"));
    log_counts("stage_d2_bmw_require_all_rare_block_seek", c_bmwr);
    assert_eq!(ans_bmwr.body, QueryAnswerBody::Ids { ids: vec!["doc-0295".into()] });
    assert!(
        c_bmwr.hw_scan_rows <= 4,
        "lazy BmwTermCursor must seek directly to target bucket instead of scanning all blocks: {c_bmwr:?}"
    );

    // -----------------------------------------------------------------------
    // 6. `H11.5`: Bounded `ScoreSpec::Fuse` (`cand_set = None` for index-ID legs + bounded Fagin TA window)
    // -----------------------------------------------------------------------
    let q_fuse = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [
            {
                "kind": "score",
                "spec": {
                    "kind": "fuse",
                    "method": "rrf",
                    "inputs": [
                        [{ "kind": "bm25f", "index": "fts", "query": "common" }, 1.0],
                        [{ "kind": "rankIndex", "index": "pr" }, 1.0]
                    ]
                }
            },
            { "kind": "orderSlice", "by": "score", "dir": "desc", "limit": 5 }
        ],
        "terminal": { "kind": "ids" }
    }));
    // The rank index refuses to answer until its scores have been computed.
    db.flush().unwrap();
    let (ans_fuse, c_fuse) = measure(|| db.execute_query_spec(&q_fuse, ExecBudgets::default()).expect("fuse rrf"));
    log_counts("stage_d2_fuse_rrf_limit5", c_fuse);
    let QueryAnswerBody::Ids { ids: fuse_ids } = ans_fuse.body else { panic!("expected Ids") };
    assert_eq!(fuse_ids.len(), 5);
    assert!(c_fuse.entity_gets <= 5, "Fuse(Bm25f, RankIndex) limit 5 must resolve <= 5 entity headers: {c_fuse:?}");
    // The first 256 ranks do not settle the top 5, so the rank index is read once more, to its end at 320. Reading the
    // type's 320 live IDs as well would come to about 900 rows.
    assert!(
        c_fuse.hw_scan_rows < 600,
        "Fuse over index-ID-backed legs must skip 320-row TAG_TYPE_LIVE cand_set scan: {c_fuse:?}"
    );

    // -----------------------------------------------------------------------
    // 7. `M8`: Adding a `Rank` index via `declare_schema` uses `scan_live_type_keys_in_range`
    //    (`0` `entity_gets` and `0` `blob_gets` across 30 `RankNode` rows with 10 KiB spilled blobs!)
    // -----------------------------------------------------------------------
    let add_rank_frag: Schema = serde_json::from_value(json!({
        "types": {
            "RankNode": {
                "fields": { "blob": { "type": "string" } },
                "indexes": {
                    "rn_pr": { "kind": "rank", "relations": ["EDGES"] }
                }
            }
        }
    }))
    .expect("add_rank_frag");
    let (_, c_add_rank) = measure(|| db.declare_schema(&add_rank_frag).expect("declare_schema add rank"));
    log_counts("stage_d2_declare_schema_add_rank_index", c_add_rank);
    assert_eq!(c_add_rank.blob_gets, 0, "rank::rebuild_in_txn must read 0 spilled blobs: {c_add_rank:?}");
    assert_eq!(c_add_rank.entity_gets, 0, "rank::rebuild_in_txn must read 0 primary entity rows: {c_add_rank:?}");

    // -----------------------------------------------------------------------
    // 8. `M2`: `plan_cursor_fingerprint` includes `schema.epoch` (rejects cursor across schema mutation)
    // -----------------------------------------------------------------------
    let q_p1 = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [{ "kind": "orderSlice", "by": "field", "field": "score", "dir": "asc", "limit": 5 }],
        "terminal": { "kind": "ids" }
    }));
    let ans_p1 = db.execute_query_spec(&q_p1, ExecBudgets::default()).expect("page 1");
    let stale_tok = ans_p1.next_cursor.expect("next_cursor");
    let bump_epoch_frag: Schema = serde_json::from_value(json!({
        "types": {
            "Doc": {
                "additionalFields": true,
                "fields": {
                    "addedAfterPage1": { "type": "string", "optional": true }
                }
            }
        }
    }))
    .expect("bump_epoch_frag");
    db.declare_schema(&bump_epoch_frag).expect("declare_schema bump epoch");
    let q_p2_stale = spec(json!({
        "source": { "kind": "type", "typeName": "Doc" },
        "steps": [{
            "kind": "orderSlice",
            "by": "field",
            "field": "score",
            "dir": "asc",
            "afterCursor": stale_tok,
            "limit": 5
        }],
        "terminal": { "kind": "ids" }
    }));
    let err_stale = db
        .execute_query_spec(&q_p2_stale, ExecBudgets::default())
        .expect_err("stale cursor across schema.epoch bump must be rejected");
    assert_eq!(err_stale.code, elmdb::ErrorCode::InvalidArgument);

    // -----------------------------------------------------------------------
    // 9. `H11.2b`: `> 16,384` `ids()` uses real `64 MiB` `ExecCtx::charge_heap` (`0` `entity_gets`!)
    // -----------------------------------------------------------------------
    let mut bulk_ops = Vec::with_capacity(4_250);
    for chunk_start in (0..17_000i64).step_by(4_250) {
        bulk_ops.clear();
        for k in chunk_start..(chunk_start + 4_250) {
            bulk_ops.push(WireOp::Create {
                type_name: "Bulk".into(),
                external_id: Some(format!("bulk-{k:05}")),
                fields: vec![("k".into(), CanonicalValue::Int(k))],
            });
        }
        db.execute_batch(&bulk_ops).expect("seed bulk chunk");
    }
    let _ = db.get_row("bulk-00000").expect("warm reader after bulk");
    let q_bulk_ids = spec(json!({
        "source": { "kind": "type", "typeName": "Bulk" },
        "steps": [
            { "kind": "filter", "expr": { "op": "range", "field": "k", "low": [0, true], "high": [17000, false] } }
        ],
        "terminal": { "kind": "ids" }
    }));
    let (ans_bulk, c_bulk) = measure(|| db.execute_query_spec(&q_bulk_ids, ExecBudgets::default()).expect("17k ids"));
    log_counts("stage_d2_17000_ids_no_256kib_cap", c_bulk);
    let QueryAnswerBody::Ids { ids: bulk_ids } = ans_bulk.body else { panic!("expected Ids") };
    assert_eq!(bulk_ids.len(), 17_000);
    assert_eq!(
        c_bulk.entity_gets, 0,
        "17,000 ids() must do 0 entity_gets under 64 MiB ExecCtx heap budget (no 16,384/256 KiB cap): {c_bulk:?}"
    );

    let report = db.check(None).expect("db.check(None)");
    assert!(report.clean, "db.check(None) report must be clean: {report:?}");
    db.close().expect("close");
}

#[test]
fn feed_names_and_continuation_share_one_snapshot() {
    use elmdb_hardwood::{ChangedPosition, Seq};
    let _guard = COUNT_TEST_LOCK.lock().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), Default::default()).unwrap();
    let declare =
        |db: &Database, types| db.set_schema(&serde_json::from_value(json!({ "types": types })).unwrap()).unwrap();
    declare(&db, json!({ "Page": {} }));
    let (page, counts) = measure(|| db.changed_since(&["Page"], &ChangedPosition::at(Seq::NONE), 10).unwrap());
    assert!(page.ids.is_empty());
    assert_eq!(counts.snapshots, 1);
    assert!(counts.actor_hops > 0, "standalone reads must follow queued feed maintenance");
    let sibling = Database::open(dir.path(), Default::default()).unwrap();
    declare(&sibling, json!({ "Page": {}, "Note": {} }));
    sibling
        .execute_batch(&[WireOp::Create {
            type_name: "Note".into(),
            external_id: Some("first".into()),
            fields: vec![],
        }])
        .unwrap();
    // `db` has not read the new schema yet: the name has to come from the same snapshot as the changes.
    assert_eq!(db.changed_since(&["Note"], &page.next, 10).unwrap().ids, ["first"]);
}
