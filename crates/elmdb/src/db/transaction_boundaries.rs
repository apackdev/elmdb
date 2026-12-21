use crate::{
    ChangedPosition, CursorAdvanceSpec, CursorPassTarget, CursorPositionTarget, Database, Error, ErrorCode,
    ExecBudgets, OpenOptions, QuerySpec, Schema, TransactOptions, TypeMask, WireOp, u64_to_seq,
};
use elmdb_storage::locks::sync::{AtomicUsize, Ordering};
use serde_json::json;
use std::sync::Arc;

fn open(path: &std::path::Path, types: &[&str]) -> Database {
    let db = Database::open(path, OpenOptions::default()).unwrap();
    let mut schema = json!({"types":{}, "relations":{}});
    for name in types {
        schema["types"][name] = json!({"fields":{}});
    }
    db.set_schema(&serde_json::from_value::<Schema>(schema).unwrap()).unwrap();
    db
}

fn insert(db: &Database, ty: &str, id: &str) {
    db.execute_batch(&[WireOp::Create { type_name: ty.into(), external_id: Some(id.into()), fields: vec![] }]).unwrap();
}

#[test]
fn equal_epochs_never_alias_catalogs_or_retarget_hooks() {
    let live = tempfile::tempdir().unwrap();
    let src = tempfile::tempdir().unwrap();
    let db = open(live.path(), &["Z"]);
    let sibling = Database::open(live.path(), OpenOptions::default()).unwrap();
    let source = open(src.path(), &["A", "Z"]);
    insert(&source, "A", "a");
    source.sync().unwrap();
    assert_eq!(db.schema().unwrap().epoch, source.schema().unwrap().epoch);
    let mut wants = TypeMask::empty();
    wants.insert(sibling.schema().unwrap().type_by_name("Z").unwrap().id);
    let calls = Arc::new(AtomicUsize::new(0));
    let marker = Arc::clone(&calls);
    sibling
        .register_host_before_commit(
            wants,
            Arc::new(move |_| {
                marker.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            }),
        )
        .unwrap();
    db.replace_with(src.path()).unwrap();
    assert_eq!(sibling.get_row_resolved("a").unwrap_err().code, ErrorCode::DataReplaced);
    assert_eq!(sibling.read_scoped(|v| v.get_row("a")).unwrap_err().code, ErrorCode::DataReplaced);
    assert_eq!(sibling.read_tracked_watch(1, |v| v.get_row("a")).unwrap_err().code, ErrorCode::DataReplaced);
    let epoch = sibling.replaced_elsewhere().unwrap().unwrap();
    assert!(sibling.adopt_replacement(epoch).unwrap());
    insert(&sibling, "A", "a2");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    insert(&sibling, "Z", "z");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn page_tokens_bind_the_dataset_and_generation_but_a_reset_keeps_the_schema_readable() {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    let sibling = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let other = open(other.path(), &["A"]);
    for d in [&db, &other] {
        insert(d, "A", "one");
        insert(d, "A", "two");
    }
    let mut wire = json!({"source":{"kind":"type","typeName":"A"},
        "steps":[{"kind":"orderSlice","by":"entityKey","dir":"asc","limit":1}],"terminal":{"kind":"ids"}});
    let query = |d: &Database, wire: &serde_json::Value| {
        let spec: QuerySpec = serde_json::from_value(wire.clone()).unwrap();
        d.execute_query_spec(&spec, ExecBudgets::default())
    };
    wire["steps"][0]["afterCursor"] = json!(query(&db, &wire).unwrap().next_cursor.unwrap());
    assert!(query(&sibling, &wire).is_ok());
    assert_eq!(query(&other, &wire).unwrap_err().code, ErrorCode::InvalidArgument);
    db.clear().unwrap();
    insert(&db, "A", "new");
    assert!(sibling.get_row_resolved("new").unwrap().is_some());
    for d in [&db, &sibling] {
        assert_eq!(query(d, &wire).unwrap_err().code, ErrorCode::InvalidArgument);
    }
}

fn external_id_page(dir: &str, limit: usize, after: Option<&str>) -> QuerySpec {
    serde_json::from_value(json!({
        "source":{"kind":"type","typeName":"Doc"},
        "steps":[{"kind":"orderSlice","by":"externalId","dir":dir,"limit":limit,"afterCursor":after}],
        "terminal":{"kind":"ids"},"explain":true
    }))
    .unwrap()
}

fn ids(answer: crate::QueryAnswer) -> Vec<String> {
    let crate::QueryAnswerBody::Ids { ids } = answer.body else { panic!("expected ID page") };
    ids
}

#[test]
fn external_id_continuations_keep_the_physical_key_tiebreaker_across_plans() {
    for (dir, first, rest) in [("asc", "a", ["b", "c"]), ("desc", "c", ["b", "a"])] {
        let dir_path = tempfile::tempdir().unwrap();
        let db = open(dir_path.path(), &["Doc", "Other"]);
        for id in ["c", "a", "b"] {
            insert(&db, "Doc", id);
        }
        for id in ["d", "e", "f", "g"] {
            insert(&db, "Other", id);
        }
        let page = db.execute_query_spec(&external_id_page(dir, 1, None), ExecBudgets::default()).unwrap();
        let token = page.next_cursor.unwrap();
        let resume = |limit| external_id_page(dir, limit, Some(&token));
        assert_eq!(ids(db.execute_query_spec(&resume(2), ExecBudgets::default()).unwrap()), rest);
        db.execute_batch(&[WireOp::Destroy { target: crate::EntityTarget::ExternalId(first.into()) }]).unwrap();
        assert_eq!(ids(db.execute_query_spec(&resume(2), ExecBudgets::default()).unwrap()), rest);

        // A missing boundary is itself a dependency, outside the exclusive scan range.
        db.read_tracked_watch(2, |view| view.execute_query_spec(&resume(1), ExecBudgets::default())).unwrap();
        insert(&db, "Doc", first);
        assert!(db.tracked_watch_changed(2).unwrap());
        // A new incarnation sorts after the original (ID, key) only in ascending order.
        let expected = if dir == "asc" { vec![first, rest[0], rest[1]] } else { rest.to_vec() };
        db.read_scoped(|view| {
            let threshold = elmdb_query::TOP_K_HEAP_THRESHOLD;
            for limit in [1, 2, 3, threshold, threshold + 1] {
                let page = view.execute_query_spec(&resume(limit), ExecBudgets::default())?;
                assert_eq!(page.explain.as_ref().unwrap()["order_pushdown"] == "ext_id", limit < 3);
                assert_eq!(ids(page), expected[..limit.min(expected.len())], "{dir}, limit {limit}");
            }
            Ok(())
        })
        .unwrap();
        db.transact_scoped(TransactOptions::default(), || {
            assert_eq!(ids(db.execute_query_spec(&resume(1), ExecBudgets::default())?), &expected[..1]);
            db.next_counter("upgrade")?;
            assert_eq!(ids(db.execute_query_spec(&resume(3), ExecBudgets::default())?), expected);
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn external_id_planner_estimates_do_not_expand_watch_or_lazy_unit_reads() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["Doc", "Other"]);
    let sibling = Database::open(dir.path(), OpenOptions::default()).unwrap();
    for id in ["d", "e", "f", "g"] {
        insert(&db, "Doc", id);
    }
    let first = external_id_page("asc", 1, None);
    let watch = || db.read_tracked_watch(1, |view| view.execute_query_spec(&first, ExecBudgets::default())).unwrap();
    let concurrent_insert = |ty: &str, id: &str| {
        db.transact_scoped(TransactOptions::default(), || {
            assert_eq!(ids(db.execute_query_spec(&first, ExecBudgets::default())?), ["d"]);
            std::thread::scope(|scope| scope.spawn(|| insert(&sibling, ty, id)).join().unwrap());
            db.next_counter("upgrade")
        })
    };

    assert_eq!(ids(watch().0), ["d"]);
    assert_eq!(concurrent_insert("Other", "z").unwrap(), 1);
    assert!(!db.tracked_watch_changed(1).unwrap());
    // An earlier ID lies in the physical scan range, but its type excludes it.
    insert(&db, "Other", "b");
    assert_eq!(ids(watch().0), ["d"]);
    assert_eq!(concurrent_insert("Doc", "a").unwrap_err().code, ErrorCode::WriteConflict);
    assert!(db.tracked_watch_changed(1).unwrap());
    assert_eq!(ids(watch().0), ["a"]);
}

#[test]
fn typed_cursor_reads_follow_nested_read_and_write_savepoints() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["Doc"]);
    let read = |name| db.cursor_read_receipt(name).unwrap();
    let expired = |name, id| assert_eq!(db.check_cursor_read(name, id).unwrap_err().code, ErrorCode::InvalidArgument);
    let abort = || Err::<(), _>(Error::new(ErrorCode::InvalidArgument, "rollback"));
    assert!(db.cursor_read_receipt("p").is_none());
    let retained = db
        .transact_scoped(TransactOptions::default(), || {
            let initial = read("p");
            let peer = read("other");
            expired("p", peer);
            db.check_cursor_read("p", initial)?;
            // Even a reset of an absent slot invalidates its prior read, without affecting other names.
            assert!(!db.reset_cursor("p")?);
            expired("p", initial);
            let parent = db.with_cursor_read_scope(|| Ok(read("p")))?;
            db.check_cursor_read("p", parent)?;
            let mut failed = None;
            let result = db.with_cursor_read_scope(|| {
                failed = Some(read("p"));
                abort()
            });
            assert!(result.is_err());
            expired("p", failed.unwrap());
            db.check_cursor_read("p", parent)?;

            let mut released = None;
            let result = db.transact_scoped(TransactOptions::default(), || {
                db.reset_cursor("p")?;
                expired("p", parent);
                db.transact_scoped(TransactOptions::default(), || {
                    db.reset_cursor("other")?;
                    released = Some(read("p"));
                    Ok(())
                })?;
                db.check_cursor_read("p", released.unwrap())?;
                expired("other", peer);
                abort()
            });
            assert!(result.is_err());
            expired("p", released.unwrap());
            expired("p", initial);
            db.check_cursor_read("other", peer)?;
            db.check_cursor_read("p", parent)?;
            let spec = CursorAdvanceSpec {
                position: CursorPositionTarget::ReadsFrom,
                pass: CursorPassTarget::None,
                version: 1,
            };
            let staged = db.advance_cursor("p", None, &spec)?;
            expired("p", parent);
            let current = db.read_scoped(|view| view.read_cursor("p"))?.unwrap();
            assert_eq!(current, staged);
            let advanced = db.advance_cursor("p", Some(&current), &spec)?;
            assert!(advanced.rev > staged.rev);
            Ok(peer)
        })
        .unwrap();
    expired("other", retained);
}

#[test]
fn resetting_the_oldest_cursor_releases_the_feed_up_to_the_remaining_pin() {
    for standalone in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path(), &["Doc"]);
        let start = ChangedPosition::at(u64_to_seq(db.last_commit().unwrap()));
        let pin = |name| {
            let spec = CursorAdvanceSpec {
                position: CursorPositionTarget::ReadsFrom,
                pass: CursorPassTarget::None,
                version: 1,
            };
            db.transact_scoped(TransactOptions::default(), || db.advance_cursor(name, None, &spec)).unwrap()
        };
        pin("slow");
        insert(&db, "Doc", "one");
        insert(&db, "Doc", "two");
        let fast = pin("fast");
        assert_eq!(db.changed_since(&["Doc"], &start, 8).unwrap().ids, ["one", "two"]);
        if standalone {
            assert!(db.reset_cursor("slow").unwrap());
        } else {
            db.transact_scoped(TransactOptions::default(), || {
                assert!(db.reset_cursor("slow")?);
                Ok(())
            })
            .unwrap();
        }
        assert!(!db.changed_since(&["Doc"], &start, 8).unwrap().complete);
        assert!(db.changed_since(&["Doc"], &fast.position, 8).unwrap().complete);
    }
}

#[test]
fn renaming_a_type_emits_both_sides_of_an_id_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["Doc"]);
    insert(&db, "Doc", "Doc-1");
    let start = ChangedPosition::at(u64_to_seq(db.last_commit().unwrap()));
    db.rename_type("Doc", "Page", true).unwrap();
    let delta = db.changed_since(&["Page"], &start, 8).unwrap();
    assert_eq!(delta.destroyed, ["Doc-1"]);
    assert_eq!(delta.ids, ["Page-1"]);
}

#[test]
fn rollback_does_not_recycle_revisions_and_invalid_keys_leave_the_pin_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    insert(&db, "A", "one");
    let spec =
        CursorAdvanceSpec { position: CursorPositionTarget::ReadsFrom, pass: CursorPassTarget::None, version: 1 };
    db.transact_scoped(TransactOptions::default(), || {
        let mut escaped = None;
        let abort: crate::Result<()> = db.transact_scoped(TransactOptions::default(), || {
            escaped = Some(db.advance_cursor("name", None, &spec)?);
            Err(Error::new(ErrorCode::InvalidArgument, "rollback"))
        });
        assert!(abort.is_err());
        let current = db.advance_cursor("name", None, &spec)?;
        assert!(current.rev > escaped.as_ref().unwrap().rev);
        assert!(db.advance_cursor("name", escaped.as_ref(), &spec).is_err());
        Ok(())
    })
    .unwrap();
    let original = db.read_cursor("name").unwrap().unwrap();
    let mut malformed = original.position.clone();
    malformed.key = Some("invalid".into());
    let invalid = CursorAdvanceSpec { position: CursorPositionTarget::Concrete(malformed), ..spec };
    assert!(
        db.transact_scoped(TransactOptions::default(), || db.advance_cursor("name", Some(&original), &invalid))
            .is_err()
    );
    assert_eq!(db.read_cursor("name").unwrap(), Some(original));
}

#[test]
fn future_feed_bounds_and_commit_dependencies_survive_scope_changes() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    let head = db.last_commit().unwrap();
    let future = ChangedPosition::at(u64_to_seq(head + 100));
    let start = ChangedPosition::at(u64_to_seq(head));
    db.read_tracked_watch(1, |v| Ok(v.read_seq())).unwrap();
    db.read_tracked_watch(2, |v| v.changed_since(&["A"], &start, 1)).unwrap();
    for id in [1, 2] {
        assert!(!db.tracked_watch_changed(id).unwrap());
    }
    let expected = db.changed_since(&["A"], &future, 1).unwrap();
    assert!(!expected.complete);
    assert_eq!(expected.next, future);
    assert_eq!(db.read_scoped(|v| v.changed_since(&["A"], &future, 1)).unwrap(), expected);
    db.transact_scoped(TransactOptions::default(), || {
        assert_eq!(db.changed_since(&["A"], &future, 1)?, expected);
        insert(&db, "A", "one");
        assert_eq!(db.changed_since(&["A"], &future, 1)?, expected);
        Ok(())
    })
    .unwrap();
    for id in [1, 2] {
        assert!(db.tracked_watch_changed(id).unwrap());
    }
}

#[test]
fn unlink_hook_resolves_both_endpoints_before_removing_the_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types":{"A":{"fields":{}}},
        "relations":{"connects":{"endpoints":[{"source":"A","target":"A"}]}}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let endpoint = |id: &str| crate::EntityTarget::ExternalId(id.into());
    insert(&db, "A", "left");
    insert(&db, "A", "right");
    db.execute_batch(&[WireOp::Link {
        source: endpoint("left"),
        target: endpoint("right"),
        rel_kind: "connects".into(),
        weight: None,
        info: None,
    }])
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let marker = Arc::clone(&calls);
    db.register_host_before_commit(
        TypeMask::all(),
        Arc::new(move |delta| {
            for edge in &delta.edges {
                assert_eq!(edge.op, "unlink");
                assert_eq!(edge.source_id, "left");
                assert_eq!(edge.target_id, "right");
                marker.fetch_add(1, Ordering::SeqCst);
            }
            Ok(None)
        }),
    )
    .unwrap();
    db.execute_batch(&[WireOp::Destroy { target: endpoint("left") }, WireOp::Destroy { target: endpoint("right") }])
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn cursor_reset_and_schema_opens_respect_the_transaction_owner() {
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    let sibling = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let exiting = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let different = open(other.path(), &["A"]);
    let spec =
        CursorAdvanceSpec { position: CursorPositionTarget::ReadsFrom, pass: CursorPassTarget::None, version: 7 };
    db.transact_scoped(TransactOptions::default(), || db.advance_cursor("p", None, &spec)).unwrap();
    let check = || {
        assert_eq!(Database::check_schema_open().unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(db.check_async_query().unwrap_err().code, ErrorCode::InvalidArgument);
        assert_eq!(sibling.check_async_query().unwrap_err().code, ErrorCode::InvalidArgument);
        different.check_async_query().unwrap();
        assert_eq!(sibling.read_cursor("p").unwrap_err().code, ErrorCode::InvalidArgument);
        assert!(different.read_cursor("p").unwrap().is_none());
        assert_eq!(sibling.close().unwrap_err().code, ErrorCode::InvalidArgument);
        for handle in [&sibling, &different] {
            assert_eq!(handle.reset_cursor("p").unwrap_err().code, ErrorCode::InvalidArgument);
        }
    };
    let result: crate::Result<()> = db.transact_scoped(TransactOptions::default(), || {
        check();
        db.next_counter("writer")?;
        check();
        exiting.close_at_exit(std::time::Duration::from_secs(1))?;
        drop(Database::open(dir.path(), OpenOptions::default())?);
        assert!(db.reset_cursor("p")?);
        assert!(db.read_cursor("p")?.is_none());
        Err(Error::new(ErrorCode::InvalidArgument, "abort"))
    });
    assert_eq!(result.unwrap_err().message, "abort");
    // An attempted sync behind our own writer would have recorded a timeout,
    // which close() would replay here even though close_at_exit() returned Ok.
    exiting.close().unwrap();
    assert_eq!(sibling.read_cursor("p").unwrap().unwrap().version, 7);
    assert_eq!(db.get_counter("writer").unwrap(), 0);
    Database::check_schema_open().unwrap();
}

#[test]
fn rewrite_ids_reports_resolved_references_and_both_edge_directions_once() {
    use crate::{CanonicalValue, EntityTarget};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types": {
            "Author":{"fields":{}},
            "Post":{"fields":{"writer":{"type":"ref","to":["Author"],"onDelete":"restrict","optional":true}}}
        },
        "relations":{"by":{"cardinality":"manyToMany","endpoints":[
            {"source":"Post","target":"Author"},{"source":"Author","target":"Post"}
        ]}}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    insert(&db, "Author", "Author-1");
    insert(&db, "Author", "stable");
    for id in ["ref", "both"] {
        db.execute_batch(&[WireOp::Create {
            type_name: "Post".into(),
            external_id: Some(id.into()),
            fields: vec![("writer".into(), CanonicalValue::String("Author-1".into()))],
        }])
        .unwrap();
    }
    for id in ["from", "to", "unaffected"] {
        insert(&db, "Post", id);
    }
    for (src, dst) in [("both", "Author-1"), ("from", "Author-1"), ("Author-1", "to"), ("stable", "unaffected")] {
        db.execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId(src.into()),
            target: EntityTarget::ExternalId(dst.into()),
            rel_kind: "by".into(),
            weight: None,
            info: None,
        }])
        .unwrap();
    }
    let start = ChangedPosition::at(u64_to_seq(db.last_commit().unwrap()));
    db.rename_type("Author", "Person", true).unwrap();
    let seq = u64_to_seq(db.last_commit().unwrap());
    assert_eq!(db.get_field("ref", "writer").unwrap(), Some(CanonicalValue::String("Person-1".into())));
    let delta = db.changed_since(&["Post"], &start, 8).unwrap();
    assert!(delta.complete && delta.done);
    assert_eq!(delta.ids, ["both", "from", "ref", "to"]);
    assert_eq!(delta.sequences, [seq; 4]);
    assert!(delta.destroyed.is_empty());
    db.rename_type("Person", "Member", false).unwrap();
    assert!(db.changed_since(&["Post"], &delta.next, 8).unwrap().ids.is_empty());
}

#[test]
fn clear_leaves_locale_order_ready_before_the_next_insert() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "types":{"Doc":{
            "fields":{"title":{"type":"string"}},
            "indexes":{"by_title":{"kind":"order","field":"title","locale":"en"}}
        }},
        "relations":{}
    }))
    .unwrap();
    db.set_schema(&schema).unwrap();
    let create = || {
        db.execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d".into()),
            fields: vec![("title".into(), crate::CanonicalValue::String("apple".into()))],
        }])
        .unwrap()
    };
    create();
    db.clear().unwrap();
    assert_eq!(db.index_status().unwrap()[0].state, "ready");
    assert!(db.check(None).unwrap().is_clean());
    create();
    assert!(db.check(None).unwrap().is_clean());
}

#[test]
fn reset_drains_callbacks_without_blocking_their_nested_calls() {
    use elmdb_storage::locks::sync::AtomicBool;
    use std::thread;
    use std::time::{Duration, Instant};

    fn wait_until(ready: impl Fn() -> bool, failure: &str) {
        let start = Instant::now();
        while !ready() {
            assert!(start.elapsed() < Duration::from_secs(5), "{failure}");
            thread::yield_now();
        }
    }

    for read_only in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(open(dir.path(), &["Doc"]));
        db.next_counter("k").unwrap();
        let active = Arc::new(AtomicBool::new(false));
        let entered = Arc::clone(&active);
        let callback = Arc::clone(&db);
        let operation = thread::spawn(move || {
            let run = || {
                assert_eq!(callback.get_counter("k")?, 1);
                entered.store(true, Ordering::Release);
                // The outer guard guarantees that replacement cannot finish yet.
                wait_until(|| callback.lifecycle.replacement_pending(), "reset never started");
                assert_eq!(callback.get_counter("k")?, 1);
                if !read_only {
                    assert_eq!(callback.next_counter("k")?, 2);
                }
                Ok(())
            };
            if read_only {
                callback.read_scoped(|_| run())
            } else {
                callback.transact_scoped(TransactOptions::default(), run)
            }
        });
        wait_until(|| active.load(Ordering::Acquire), "callback never entered");
        let reset = Arc::clone(&db);
        let replacement = thread::spawn(move || reset.reset());
        wait_until(|| operation.is_finished(), "nested call blocked by reset");
        operation.join().unwrap().unwrap();
        replacement.join().unwrap().unwrap();
        assert_eq!(db.get_counter("k").unwrap(), 0);
    }
}

#[test]
fn primary_visitors_reject_close_and_writes_without_retiring_the_handle() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["Doc"]);
    insert(&db, "Doc", "d");
    let mut visited = false;
    db.visit_primary(|_| {
        visited = true;
        assert_eq!(db.close_within(Some(std::time::Duration::ZERO)).unwrap_err().code, ErrorCode::ReadOnly);
        assert_eq!(db.next_counter("k").unwrap_err().code, ErrorCode::ReadOnly);
        assert_eq!(db.clear().unwrap_err().code, ErrorCode::ReadOnly);
        Ok(())
    })
    .unwrap();
    assert!(visited);
    assert_eq!(db.next_counter("k").unwrap(), 1);
    db.close().unwrap();
}

#[test]
fn close_waiter_cannot_retire_an_admitted_writers_hooks() {
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path(), &["A"]);
    db.register_host_before_commit(
        TypeMask::all(),
        Arc::new(|_| Err(Error::new(ErrorCode::HookAborted, "reject staged row"))),
    )
    .unwrap();
    std::thread::scope(|scope| {
        let (staged, ready) = std::sync::mpsc::channel();
        let (resume, release) = std::sync::mpsc::channel();
        let writer = &db;
        let writing = scope.spawn(move || {
            writer.transact_scoped(TransactOptions::default(), || {
                insert(writer, "A", "staged");
                staged.send(()).unwrap();
                release.recv_timeout(Duration::from_secs(10)).unwrap();
                Ok(())
            })
        });
        ready.recv_timeout(Duration::from_secs(10)).unwrap();
        let closer = scope.spawn(|| db.close_within(None));
        while !db.lifecycle.closed.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        assert_eq!(db.close_within(Some(Duration::ZERO)).unwrap_err().code, ErrorCode::DurabilityFailed);
        resume.send(()).unwrap();
        assert_eq!(writing.join().unwrap().unwrap_err().code, ErrorCode::HookAborted);
        closer.join().unwrap().unwrap();
    });
    let reopened = Database::open(dir.path(), OpenOptions::default()).unwrap();
    assert!(reopened.get_row_resolved("staged").unwrap().is_none());
}

#[test]
fn crossed_writers_read_their_own_cursor_snapshots_without_actor_round_trips() {
    use std::sync::{Barrier, mpsc};
    use std::time::Duration;
    let (send_a, recv_a) = mpsc::channel();
    let (send_b, recv_b) = mpsc::channel();
    let barrier = Arc::new(Barrier::new(2));
    let (finished, completions) = mpsc::channel();
    for (send, receive) in [(send_a, recv_b), (send_b, recv_a)] {
        let barrier = Arc::clone(&barrier);
        let finished = finished.clone();
        std::thread::spawn(move || {
            let dir = tempfile::tempdir().unwrap();
            let own = Arc::new(open(dir.path(), &["A"]));
            send.send(Arc::clone(&own)).unwrap();
            let other: Arc<Database> = receive.recv().unwrap();
            other
                .transact_scoped(TransactOptions::default(), || {
                    insert(&other, "A", "other");
                    barrier.wait();
                    assert!(own.read_cursor("p")?.is_none());
                    Ok(())
                })
                .unwrap();
            barrier.wait();
            drop(other);
            own.close().unwrap();
            finished.send(()).unwrap();
        });
    }
    for _ in 0..2 {
        completions.recv_timeout(Duration::from_secs(10)).unwrap();
    }
}

#[test]
fn read_only_replacement_probes_refresh_without_an_intervening_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let writer = open(dir.path(), &["A"]);
    insert(&writer, "A", "old");
    writer.sync().unwrap();
    let reader = Database::open(dir.path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
    assert!(reader.get_row_resolved("old").unwrap().is_some());
    writer.clear().unwrap();
    let first = reader.replaced_elsewhere().unwrap().unwrap();
    writer.clear().unwrap();
    insert(&writer, "A", "current");
    assert!(!reader.adopt_replacement(first).unwrap());
    let current = reader.replaced_elsewhere().unwrap().unwrap();
    assert!(current > first);
    assert!(reader.adopt_replacement(current).unwrap());
    assert_eq!(reader.replaced_elsewhere().unwrap(), None);
    assert!(reader.get_row_resolved("old").unwrap().is_none());
    assert!(reader.get_row_resolved("current").unwrap().is_some());
}

#[test]
fn external_change_is_acknowledged_only_after_a_successful_refresh_of_that_head() {
    let dir = tempfile::tempdir().unwrap();
    let writer = open(dir.path(), &["A"]);
    let reader = Database::open(dir.path(), OpenOptions::default()).unwrap();
    insert(&writer, "A", "one");
    assert!(reader.store.poll_external_changes().unwrap().found_elsewhere);
    assert_eq!(reader.store.acknowledge_external_change(|| Err(ErrorCode::Io)), Err(ErrorCode::Io));
    assert!(reader.changed_elsewhere().unwrap());
    assert!(!reader.changed_elsewhere().unwrap());

    insert(&writer, "A", "two");
    assert!(reader.store.poll_external_changes().unwrap().found_elsewhere);
    assert!(
        reader
            .store
            .acknowledge_external_change(|| {
                insert(&writer, "A", "three");
                assert!(reader.store.poll_external_changes()?.found_elsewhere);
                Ok::<(), elmdb_hardwood::HardwoodError>(())
            })
            .unwrap()
    );
    assert!(reader.changed_elsewhere().unwrap());
    assert!(!reader.changed_elsewhere().unwrap());
}

#[test]
fn synchronous_poll_can_deliver_a_listener_that_reads_from_the_same_actor() {
    use std::sync::mpsc;
    use std::time::Duration;
    let timeout = Duration::from_secs(10);
    let dir = tempfile::tempdir().unwrap();
    let writer = open(dir.path(), &["A"]);
    let reader = Arc::new(Database::open(dir.path(), OpenOptions::default()).unwrap());
    let weak = Arc::downgrade(&reader);
    let (entered, started) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = std::sync::Mutex::new(resume);
    let (read, result) = mpsc::channel();
    let visits = AtomicUsize::new(0);
    let id = reader
        .on_found_elsewhere(Arc::new(move |_| {
            let db = weak.upgrade().unwrap();
            if visits.fetch_add(1, Ordering::SeqCst) == 0 {
                // Hold the background pump so the caller must discover the second write.
                entered.send(db.close().unwrap_err().code).unwrap();
                resume.lock().unwrap().recv_timeout(timeout).unwrap();
            } else {
                read.send(db.get_row_resolved("second").unwrap().is_some()).unwrap();
            }
        }))
        .unwrap();
    insert(&writer, "A", "first");
    assert_eq!(started.recv_timeout(timeout).unwrap(), ErrorCode::InvalidArgument);
    insert(&writer, "A", "second");
    let polling = Arc::clone(&reader);
    let poll = std::thread::spawn(move || polling.changed_elsewhere());
    assert!(result.recv_timeout(timeout).unwrap());
    release.send(()).unwrap();
    assert!(poll.join().unwrap().unwrap());
    assert!(reader.off_found_elsewhere(id));
    reader.close().unwrap();
}

#[test]
fn durability_worker_cannot_close_the_handle_that_joins_it() {
    use std::time::Duration;
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(open(dir.path(), &["A"]));
    insert(&db, "A", "ready");
    let seq = db.last_commit().unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    let caller = Arc::clone(&db);
    // A foreign caller bypasses the synchronous owner fast path.
    std::thread::spawn(move || {
        let handle = Arc::clone(&caller);
        caller.wait_durable_async(
            seq,
            Box::new(move |outcome| {
                outcome.unwrap();
                send.send(handle.close().unwrap_err().code).unwrap();
            }),
        );
    })
    .join()
    .unwrap();
    assert_eq!(receive.recv_timeout(Duration::from_secs(10)).unwrap(), ErrorCode::InvalidArgument);
    assert!(db.get_row_resolved("ready").unwrap().is_some());
    db.close().unwrap();
}
