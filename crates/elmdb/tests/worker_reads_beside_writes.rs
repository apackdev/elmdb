//! Reads do not wait for writes, nor writes for reads: a query, a check and a backup on worker threads run beside the
//! owner thread's writes and each sees one commit whole, and `stats` answers beside a write in another process.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use elmdb::{
    BackupInto, BuildPolicy, CanonicalValue, Database, EntityTarget, ExecBudgets, OpenOptions, QueryAnswerBody,
    QuerySpec, Schema, WireOp,
};

const PAIRS: i64 = 40;

fn schema(indexed: bool) -> Schema {
    let indexes = if indexed {
        serde_json::json!({ "by_n": { "kind": "value", "fields": ["n"] } })
    } else {
        "{}".parse().unwrap()
    };
    serde_json::from_value(serde_json::json!({
        "types": { "Half": { "fields": { "n": { "type": "integer" } }, "indexes": indexes } }
    }))
    .unwrap()
}

/// Both halves of a pair hold the same number in every commit, `PAIRS` apart from the pairs beside it.
fn half(pair: i64, side: &str, n: i64) -> WireOp {
    WireOp::Patch {
        target: EntityTarget::ExternalId(format!("{pair}-{side}")),
        fields: vec![("n".into(), CanonicalValue::Int(n))],
    }
}

fn count(db: &Database, spec: &QuerySpec) -> u64 {
    match db.execute_query_spec(spec, ExecBudgets::default()).unwrap().body {
        QueryAnswerBody::Count { count } => count,
        _ => unreachable!("a count was asked for"),
    }
}

#[test]
fn worker_queries_checks_and_backups_each_see_one_commit_while_the_owner_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(
        dir.path().join("db"),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_schema(&schema(true)).unwrap();
    let mut ops = Vec::new();
    for pair in 0..PAIRS {
        for side in ["a", "b"] {
            ops.push(WireOp::Create {
                type_name: "Half".into(),
                external_id: Some(format!("{pair}-{side}")),
                fields: vec![("n".into(), CanonicalValue::Int(pair))],
            });
        }
    }
    db.execute_batch(&ops).unwrap();

    // Every commit moves one pair from below the line to above it or back, so what is above is always whole pairs.
    let above: QuerySpec = serde_json::from_value(serde_json::json!({
        "source": { "kind": "type", "typeName": "Half" },
        "steps": [{ "kind": "filter", "expr": { "op": "range", "field": "n", "low": [1000, true] } }],
        "terminal": { "kind": "count" }
    }))
    .unwrap();

    let stop = AtomicBool::new(false);
    let (queries, checks, backups) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicUsize::new(0));
    let copies = dir.path().join("copies");
    std::fs::create_dir(&copies).unwrap();
    let mut commits = 0;
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                while !stop.load(Ordering::Acquire) {
                    let n = count(&db, &above);
                    assert_eq!(n % 2, 0, "a query saw half of a pair");
                    queries.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        scope.spawn(|| {
            while !stop.load(Ordering::Acquire) {
                let report = db.check(None).unwrap();
                assert!(report.clean, "{:?}", report.mismatches);
                checks.fetch_add(1, Ordering::Relaxed);
            }
        });
        scope.spawn(|| {
            while !stop.load(Ordering::Acquire) {
                let copy = copies.join(backups.load(Ordering::Relaxed).to_string());
                db.backup_into(&copy, BackupInto::New).unwrap();
                backups.fetch_add(1, Ordering::Relaxed);
            }
        });

        let _stop = StopOnExit(&stop);
        let until = Instant::now() + Duration::from_secs(4);
        let enough = |counter: &AtomicUsize| counter.load(Ordering::Relaxed) >= 3;
        while Instant::now() < until || !(enough(&queries) && enough(&checks) && enough(&backups)) {
            assert!(Instant::now() < until + Duration::from_secs(60), "the workers are starved");
            let pair = commits % PAIRS;
            let n = if (commits / PAIRS) % 2 == 0 { 1000 + pair } else { pair };
            db.execute_batch(&[half(pair, "a", n), half(pair, "b", n)]).unwrap();
            commits += 1;
            if commits % 50 == 0 {
                db.set_schema(&schema(commits % 100 != 50)).unwrap();
            }
        }
    });

    eprintln!("{commits} commits beside {queries:?} queries, {checks:?} checks and {backups:?} backups");
    for copy in std::fs::read_dir(&copies).unwrap() {
        let copy = Database::open(copy.unwrap().path(), OpenOptions { read_only: true, ..Default::default() }).unwrap();
        assert!(copy.check(None).unwrap().clean);
        assert_eq!(count(&copy, &above) % 2, 0, "a backup holds half of a pair");
        copy.close().unwrap();
    }
    db.close().unwrap();
}

#[test]
fn stats_answers_while_a_write_elsewhere_runs() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&schema(false)).unwrap();
    assert!(db.stats().unwrap().freelist_pages.is_some());
    let (say_began, began) = std::sync::mpsc::channel();
    let (end, ended) = std::sync::mpsc::channel::<()>();
    std::thread::scope(|scope| {
        let path = dir.path();
        scope.spawn(move || {
            let other = elmdb_hardwood::HardwoodStore::open_existing(path).unwrap();
            let written = other.write(|tx| {
                tx.maintains()?;
                say_began.send(()).unwrap();
                let _ = ended.recv_timeout(Duration::from_secs(6));
                Ok::<_, elmdb_hardwood::HardwoodError>(())
            });
            written.unwrap();
        });
        began.recv().unwrap();
        let started = Instant::now();
        let stats = db.stats().unwrap();
        assert!(started.elapsed() < Duration::from_secs(3), "stats waited {:?}", started.elapsed());
        assert_eq!(stats.freelist_pages, None);
        assert_eq!(stats.type_counts["Half"], 0);
        end.send(()).unwrap();
    });
    db.close().unwrap();
}

/// Lets the workers end when the owner is done, by a failed assertion as well.
struct StopOnExit<'a>(&'a AtomicBool);

impl Drop for StopOnExit<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}
