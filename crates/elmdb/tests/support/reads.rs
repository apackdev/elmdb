//! Deterministic 10,000-row message store and the four canonical read workloads shared by
//! `benches/reads.rs`, `tests/read_measurements.rs`, `examples/read-allocations.rs`,
//! `crates/elmdb-node/bench/reads.mjs`, and `scripts/check-read-profile.py`.
//!
//! Workloads:
//! - `field`: one string field of one entity (`Message-00000742`)
//! - `page`: first 50 rows of `channel-0007` (all 10 typed fields)
//! - `page_projected`: same 50 rows projected to `["title", "sender"]`
//! - `all_rows`: all `rows` messages in order

use std::collections::BTreeMap;

use elmdb::protocol::{
    FieldDefinition, FieldSpec, IndexDefinition, QueryAnswerBody, QueryFilter, QuerySource, QuerySpec, QueryStep,
    QueryTerminal, Row, Schema, TypeDefinition,
};
use elmdb::{BuildPolicy, CanonicalValue, Database, ExecBudgets, OpenOptions, WireOp};
use serde_json::{Value as JsonValue, json};

/// How many messages a channel holds: a page is the first 50 of one.
pub const PER_CHANNEL: usize = 100;
/// Version 2 stores integral scores as integers, matching the JavaScript fixture's Number encoding.
#[allow(dead_code)]
pub const FIXTURE_VERSION: u32 = 2;

pub struct Messages {
    // Close the database before removing its files, also on Windows.
    pub db: Database,
    pub directory: tempfile::TempDir,
    pub rows: usize,
}

/// Which read operation a workload executes.
pub enum ReadOp {
    Field { id: String, field: String },
    Query(QuerySpec),
}

/// One read the benchmark times: its name, its operation, and its exact answer assertion.
pub struct Workload {
    pub name: &'static str,
    pub op: ReadOp,
    check: fn(&JsonValue, usize),
}

impl Workload {
    /// Executes the workload once and returns its canonical JSON value matching `elmdb-node`'s
    /// N-API object layout identically.
    pub fn execute_json(&self, db: &Database) -> JsonValue {
        match &self.op {
            ReadOp::Field { id, field } => match db.get_field(id, field).unwrap() {
                Some(v) => json!({ "kind": "field", "present": true, "value": elmdb::protocol::canonical_to_json(&v) }),
                None => json!({ "kind": "field", "present": false, "value": null }),
            },
            ReadOp::Query(spec) => {
                let answer = db.execute_query_spec(spec, ExecBudgets::default()).unwrap();
                serde_json::to_value(&answer).unwrap()
            }
        }
    }

    /// Executes the raw Rust engine read (without JSON conversion) for timing and allocation benchmarks.
    #[allow(dead_code)]
    pub fn execute_raw(&self, db: &Database) -> RawReadOutput {
        match &self.op {
            ReadOp::Field { id, field } => RawReadOutput::Field(db.get_field(id, field).unwrap()),
            ReadOp::Query(spec) => RawReadOutput::Query(db.execute_query_spec(spec, ExecBudgets::default()).unwrap()),
        }
    }

    /// Executes, checks every row/field value against the deterministic oracle, and returns the
    /// canonical JSON bytes (byte-identical to `JSON.stringify` on `elmdb-node`).
    pub fn assert_answer(&self, db: &Database, rows: usize) -> Vec<u8> {
        let mut value = self.execute_json(db);
        (self.check)(&value, rows);
        if let ReadOp::Query(spec) = &self.op
            && let Some(QueryStep::OrderSlice { limit: Some(50), .. }) = spec.steps.last()
        {
            // Independently seeded fixtures have different dataset IDs. Prove
            // the actual continuation first, then normalize only the 16-byte
            // scope fingerprint for the cross-language digest (reads.mjs).
            let token = value["nextCursor"].as_str().expect("page cursor");
            let hex = token.strip_prefix("ec1:").unwrap();
            assert_eq!(hex.len(), 50);
            assert!(hex.bytes().all(|c| c.is_ascii_hexdigit()));
            let mut next = spec.clone();
            let Some(QueryStep::OrderSlice { after_cursor, .. }) = next.steps.last_mut() else { unreachable!() };
            *after_cursor = Some(token.to_owned());
            let answer = db.execute_query_spec(&next, ExecBudgets::default()).unwrap();
            let QueryAnswerBody::Rows { rows } = answer.body else { panic!("expected next page") };
            assert_eq!(rows.len(), 50);
            for (offset, row) in rows.iter().enumerate() {
                assert_eq!(row.id, id(7 * PER_CHANNEL + 50 + offset));
            }
            value["nextCursor"] = json!(format!("ec1:{}{}", "0".repeat(32), &hex[32..]));
        }
        serde_json::to_vec(&value).unwrap()
    }
}

#[allow(dead_code, clippy::large_enum_variant)]
pub enum RawReadOutput {
    Field(Option<CanonicalValue>),
    Query(elmdb::QueryAnswer),
}

impl Messages {
    /// `rows` messages over `rows / 100` channels, each with short strings, a ~1 KiB compressible
    /// body, a nested object, a list of strings, 64 raw bytes, a number, a boolean, and an optional
    /// nullable string. Seeding and initial indexing finish before any measurement begins.
    pub fn new(rows: usize) -> Self {
        assert!(
            rows >= 8 * PER_CHANNEL && rows.is_multiple_of(PER_CHANNEL),
            "fixture v{FIXTURE_VERSION} requires at least eight whole channels of {PER_CHANNEL}"
        );
        let mut fields = BTreeMap::new();
        fields.insert("channel".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        fields.insert("title".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        fields.insert("sender".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        fields.insert("body".into(), FieldDefinition { kind: FieldSpec::String, optional: false, nullable: false });
        fields.insert("meta".into(), FieldDefinition { kind: FieldSpec::Object, optional: false, nullable: false });
        fields.insert(
            "tags".into(),
            FieldDefinition {
                kind: FieldSpec::List { of: Box::new(FieldSpec::String) },
                optional: false,
                nullable: false,
            },
        );
        fields
            .insert("attachment".into(), FieldDefinition { kind: FieldSpec::Bytes, optional: false, nullable: false });
        fields.insert("score".into(), FieldDefinition { kind: FieldSpec::Number, optional: false, nullable: false });
        fields.insert("read".into(), FieldDefinition { kind: FieldSpec::Boolean, optional: false, nullable: false });
        fields.insert("note".into(), FieldDefinition { kind: FieldSpec::String, optional: true, nullable: true });

        let mut indexes = BTreeMap::new();
        indexes.insert(
            "channel".into(),
            IndexDefinition::Value {
                fields: vec!["channel".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        );

        let mut types = BTreeMap::new();
        types.insert("Message".into(), TypeDefinition { fields, indexes, ..Default::default() });
        let schema = Schema { dollar_schema: None, types, relations: BTreeMap::new() };

        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(
            directory.path(),
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap();
        db.set_schema(&schema).unwrap();

        let ops: Vec<WireOp> = (0..rows)
            .map(|i| WireOp::Create { type_name: "Message".into(), external_id: Some(id(i)), fields: message_ops(i) })
            .collect();
        for chunk in ops.chunks(500) {
            db.execute_batch(chunk).unwrap();
        }
        Self { db, directory, rows }
    }

    /// The four reads, each with its exact answer oracle.
    pub fn workloads(&self) -> [Workload; 4] {
        let page = |fields: Option<Vec<String>>| -> QuerySpec {
            QuerySpec {
                source: QuerySource::Type { type_name: "Message".into(), include_trashed: false },
                steps: vec![
                    QueryStep::Filter {
                        expr: QueryFilter::Eq { field: "channel".into(), value: json!("channel-0007") },
                    },
                    QueryStep::OrderSlice {
                        by: "id".into(),
                        field: None,
                        dir: "asc".into(),
                        locale: None,
                        after_id: None,
                        after_score: None,
                        after_value: None,
                        after_cursor: None,
                        offset: None,
                        limit: Some(50),
                    },
                ],
                terminal: Some(QueryTerminal::Rows { fields, preview_fields: Default::default() }),
                explain: false,
            }
        };
        [
            Workload {
                name: "field",
                op: ReadOp::Field { id: id(742), field: "title".into() },
                check: |answer, _| {
                    assert_eq!(answer, &json!({ "kind": "field", "present": true, "value": "message 742" }));
                },
            },
            Workload {
                name: "page",
                op: ReadOp::Query(page(None)),
                check: |answer, _| {
                    assert_eq!(answer["kind"], json!("rows"));
                    let rows = answer["rows"].as_array().unwrap();
                    assert_eq!(rows.len(), 50);
                    for (offset, row) in rows.iter().enumerate() {
                        assert_eq!(*row, expected_row(7 * PER_CHANNEL + offset));
                    }
                },
            },
            Workload {
                name: "page_projected",
                op: ReadOp::Query(page(Some(vec!["title".into(), "sender".into()]))),
                check: |answer, _| {
                    assert_eq!(answer["kind"], json!("rows"));
                    let rows = answer["rows"].as_array().unwrap();
                    assert_eq!(rows.len(), 50);
                    for (offset, row) in rows.iter().enumerate() {
                        let i = 7 * PER_CHANNEL + offset;
                        assert_eq!(*row, expected_projected_row(i));
                    }
                },
            },
            Workload {
                name: "all_rows",
                op: ReadOp::Query(QuerySpec {
                    source: QuerySource::Type { type_name: "Message".into(), include_trashed: false },
                    steps: vec![],
                    terminal: Some(QueryTerminal::Rows { fields: None, preview_fields: Default::default() }),
                    explain: false,
                }),
                check: |answer, rows| {
                    assert_eq!(answer["kind"], json!("rows"));
                    let found = answer["rows"].as_array().unwrap();
                    assert_eq!(found.len(), rows);
                    for (i, row) in found.iter().enumerate() {
                        assert_eq!(*row, expected_row(i));
                    }
                },
            },
        ]
    }
}

pub fn id(i: usize) -> String {
    format!("Message-{i:08}")
}

/// About a kilobyte of words from a small vocabulary, so row compression exercises real work.
fn body(i: usize) -> String {
    const WORDS: [&str; 8] = ["status", "update", "deploy", "review", "merge", "branch", "build", "release"];
    (0..150).map(|j| WORDS[(i + j * 7) % WORDS.len()]).collect::<Vec<_>>().join(" ")
}

fn message_ops(i: usize) -> Vec<(String, CanonicalValue)> {
    let score = if i.is_multiple_of(7) {
        CanonicalValue::Int((i / 7) as i64)
    } else {
        CanonicalValue::float(i as f64 / 7.0).unwrap()
    };
    let mut fields = vec![
        ("channel".into(), CanonicalValue::String(format!("channel-{:04}", i / PER_CHANNEL))),
        ("title".into(), CanonicalValue::String(format!("message {i}"))),
        ("sender".into(), CanonicalValue::String(format!("sender-{}", i % 13))),
        ("body".into(), CanonicalValue::String(body(i))),
        // Alphabetical keys inside nested object guarantee byte-identical JSON with JS.
        (
            "meta".into(),
            CanonicalValue::Object(vec![
                ("depth".into(), CanonicalValue::Int((i % 4) as i64)),
                (
                    "labels".into(),
                    CanonicalValue::Array(vec![
                        CanonicalValue::String("inbox".into()),
                        CanonicalValue::String(format!("l{}", i % 5)),
                    ]),
                ),
                ("thread".into(), CanonicalValue::String(format!("thread-{}", i / 10))),
            ]),
        ),
        (
            "tags".into(),
            CanonicalValue::Array((0..3).map(|j| CanonicalValue::String(format!("tag-{}", (i + j) % 17))).collect()),
        ),
        ("attachment".into(), CanonicalValue::Bytes((0..64).map(|j| ((i * 31 + j) % 251) as u8).collect())),
        ("score".into(), score),
        ("read".into(), CanonicalValue::Bool(i.is_multiple_of(2))),
    ];
    if !i.is_multiple_of(5) {
        fields.push((
            "note".into(),
            if i.is_multiple_of(3) { CanonicalValue::Null } else { CanonicalValue::String(format!("note {i}")) },
        ));
    }
    fields
}

fn expected_fields(i: usize) -> BTreeMap<String, JsonValue> {
    let attachment: Vec<JsonValue> = (0..64).map(|j| json!(((i * 31 + j) % 251) as u8)).collect();
    let score: JsonValue = if i.is_multiple_of(7) { json!(i / 7) } else { json!(i as f64 / 7.0) };
    let mut fields = BTreeMap::new();
    fields.insert("attachment".into(), JsonValue::Array(attachment));
    fields.insert("body".into(), json!(body(i)));
    fields.insert("channel".into(), json!(format!("channel-{:04}", i / PER_CHANNEL)));
    fields.insert(
        "meta".into(),
        json!({ "depth": i % 4, "labels": ["inbox", format!("l{}", i % 5)], "thread": format!("thread-{}", i / 10) }),
    );
    if !i.is_multiple_of(5) {
        fields.insert("note".into(), if i.is_multiple_of(3) { JsonValue::Null } else { json!(format!("note {i}")) });
    }
    fields.insert("read".into(), json!(i.is_multiple_of(2)));
    fields.insert("score".into(), score);
    fields.insert("sender".into(), json!(format!("sender-{}", i % 13)));
    fields.insert("tags".into(), json!((0..3).map(|j| format!("tag-{}", (i + j) % 17)).collect::<Vec<_>>()));
    fields.insert("title".into(), json!(format!("message {i}")));
    fields
}

fn expected_row(i: usize) -> JsonValue {
    let row = Row { id: id(i), type_name: "Message".into(), trashed: false, fields: expected_fields(i) };
    serde_json::to_value(row).unwrap()
}

fn expected_projected_row(i: usize) -> JsonValue {
    let mut fields = BTreeMap::new();
    fields.insert("sender".into(), json!(format!("sender-{}", i % 13)));
    fields.insert("title".into(), json!(format!("message {i}")));
    let row = Row { id: id(i), type_name: "Message".into(), trashed: false, fields };
    serde_json::to_value(row).unwrap()
}

#[allow(dead_code)]
fn _assert_body_variant_used(_b: &QueryAnswerBody) {}
