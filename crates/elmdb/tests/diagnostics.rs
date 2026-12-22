//! Engine diagnostics integration test (`crates/elmdb/src/diagnostics.rs`): verifies that the engine
//! never installs a collector itself, that an embedding program's collector hears every instrumented
//! operation with its outcome, error code, elapsed time, and map-growth count, and that no span leaks
//! entity values, IDs, or filesystem paths.
//!
//! Compiled and run with `--features diagnostics`.
#![cfg(feature = "diagnostics")]

#[allow(dead_code)]
mod support;

use std::sync::Arc;

use elmdb::diagnostics::{Collector, names};
use elmdb::{CanonicalValue, Database, EntityTarget, OpenOptions, Schema, TransactOptions, WireOp};
use serde_json::{Value, json};

struct Heard(Value);

impl Heard {
    fn name(&self) -> &str {
        self.0["span"].as_str().unwrap()
    }
    fn field(&self, field: &str) -> String {
        match &self.0[field] {
            Value::Null => String::new(),
            Value::String(text) => text.clone(),
            other => other.to_string(),
        }
    }
    fn has(&self, field: &str) -> bool {
        self.0.get(field).is_some()
    }
}

fn operations(fixture: &support::Fixture) -> Vec<String> {
    let ops = [WireOp::Patch {
        target: EntityTarget::ExternalId("Doc-00000000".into()),
        fields: vec![("body".into(), CanonicalValue::String("secret words".into()))],
    }];
    let db = &fixture.db;
    let tx_res = db.transact_scoped(TransactOptions::default(), || {
        // Nested savepoint must NOT emit a spurious inner `transact` span.
        db.transact_scoped(TransactOptions::default(), || db.execute_batch(&ops).map(|o| o.created_ids.len()))
    });
    vec![
        format!("{tx_res:?}"),
        format!("{:?}", db.execute_batch(&ops).map(|o| o.created_ids.len())),
        format!("{:?}", db.rebuild(Some("Doc.tags"))),
        format!("{:?}", db.rebuild(Some("Doc.missing")).map_err(|e| e.code)),
        format!("{:?}", db.rebuild(None)),
    ]
}

#[test]
fn engine_never_installs_collector_and_installed_collector_hears_every_operation() {
    let fixture = support::Fixture::new(200, true, false);

    let uncollected = operations(&fixture);
    assert!(!tracing::dispatcher::has_been_set(), "no engine operation may install a global collector");

    let collector = Arc::new(Collector::new(1000));
    let collected = tracing::subscriber::with_default(Arc::clone(&collector), || operations(&fixture));
    assert_eq!(collected, uncollected, "collecting diagnostics must not change answers");

    let taken = collector.take();
    assert_eq!(taken.dropped, 0);
    let dir_str = fixture.directory.path().to_string_lossy();
    let dir_json_escaped = serde_json::to_string(dir_str.as_ref()).unwrap();
    let dir_json_inner = dir_json_escaped.trim_matches('"');
    let dir_basename = fixture.directory.path().file_name().unwrap().to_string_lossy();
    for raw in &taken.spans {
        assert!(!raw.contains("secret words"), "span leaked entity field value: {raw}");
        assert!(!raw.contains("Doc-00000000"), "span leaked entity external ID: {raw}");
        assert!(!raw.contains(dir_str.as_ref()), "span leaked database filesystem path: {raw}");
        assert!(!raw.contains(dir_json_inner), "span leaked JSON-escaped database path: {raw}");
        assert!(!raw.contains(dir_basename.as_ref()), "span leaked database directory basename: {raw}");
    }

    let heard: Vec<Heard> = taken.spans.iter().map(|s| Heard(serde_json::from_str(s).unwrap())).collect();
    let named = |name: &str| heard.iter().filter(|h| h.name() == name).collect::<Vec<_>>();

    let txns = named(names::TRANSACT);
    assert_eq!(txns.len(), 1, "nested savepoint must not emit a duplicate transact span");
    assert_eq!(txns[0].field("durable"), "false");
    assert_eq!(txns[0].field(names::OUTCOME), "committed");
    assert!(!txns[0].has(names::GROWTHS));
    assert!(txns[0].has(names::ELAPSED_US));

    let writes = named(names::WRITE);
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].field("durable"), "false");
    assert_eq!(writes[0].field(names::OUTCOME), "committed");
    assert!(!writes[0].has(names::GROWTHS));
    assert!(writes[0].has(names::ELAPSED_US));

    let rebuilds = named(names::REBUILD);
    assert_eq!(rebuilds.len(), 3);
    assert_eq!((rebuilds[0].field("entity_type"), rebuilds[0].field("index")), ("Doc".into(), "tags".into()));
    assert_eq!(rebuilds[0].field(names::OUTCOME), "committed");
    assert_eq!(
        (rebuilds[1].field("entity_type"), rebuilds[1].field("index")),
        (String::new(), String::new()),
        "unresolved index name must not leak unvalidated caller string into rebuild span"
    );
    assert_eq!(rebuilds[1].field(names::OUTCOME), "failed");
    assert_eq!(rebuilds[1].field(names::ERROR), "UNKNOWN_INDEX");
    assert_eq!((rebuilds[2].field("entity_type"), rebuilds[2].field("index")), (String::new(), String::new()));
    assert_eq!(rebuilds[2].field(names::OUTCOME), "committed");
    let elapsed = rebuilds[2].field(names::ELAPSED_US).parse::<u64>().unwrap();
    assert!(elapsed > 0, "full rebuild elapsed_us should be recorded: {}", rebuilds[2].0);

    // Phase 2: `wait_durable: true` records `durable` outcome and hardwood auto-expands with zero growths.
    let dir = tempfile::tempdir().unwrap();
    let schema: Schema = serde_json::from_value(json!({
        "$schema": "https://elmdb.dev/schema/2.json",
        "types": {
            "Blob": {
                "fields": { "payload": { "type": "bytes" } }
            }
        }
    }))
    .unwrap();
    let db = Database::open(dir.path(), OpenOptions::default()).unwrap();
    db.set_schema(&schema).unwrap();

    // Deterministic incompressible bytes (600 KiB).
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut incompressible = Vec::with_capacity(600 * 1024);
    for _ in 0..(600 * 1024) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        incompressible.push((state & 0xFF) as u8);
    }

    let strict_collector = Arc::new(Collector::new(100));
    tracing::subscriber::with_default(Arc::clone(&strict_collector), || {
        let ops = [WireOp::Create {
            type_name: "Blob".into(),
            external_id: Some("Blob-0000".into()),
            fields: vec![("payload".into(), CanonicalValue::Bytes(incompressible))],
        }];
        db.transact_scoped(TransactOptions { wait_durable: true, ..Default::default() }, || {
            db.execute_batch(&ops).map(|_| ())
        })
        .unwrap();
    });

    let taken = strict_collector.take();
    assert_eq!(taken.dropped, 0);
    let heard: Vec<Heard> = taken.spans.iter().map(|s| Heard(serde_json::from_str(s).unwrap())).collect();
    let txns: Vec<_> = heard.iter().filter(|h| h.name() == names::TRANSACT).collect();
    assert_eq!(txns.len(), 1);
    assert_eq!(txns[0].field("durable"), "true");
    assert_eq!(txns[0].field(names::OUTCOME), "durable");
    // Hardwood auto-expands without fixed-mmap MapFull retries, so `growths` is omitted (0).
    assert!(txns[0].0.get(names::GROWTHS).is_none(), "hardwood should not record LMDB map growths: {}", txns[0].0);
    db.close().unwrap();
}
