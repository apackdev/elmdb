//! What a schema change does to data that is already stored.

use elmdb::{
    BackupInto, BuildPolicy, CanonicalValue, Database, EntityTarget, Error, ErrorCode, ExecBudgets, OpenOptions,
    QuerySpec, Schema, TransactOptions, WireOp, dump,
};
use serde_json::{Value, json};
use tempfile::tempdir;

fn open(dir: &std::path::Path) -> Database {
    let opts = OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() };
    Database::open(dir, opts).unwrap()
}

fn schema(value: Value) -> Schema {
    serde_json::from_value(value).unwrap()
}

fn text(value: &str) -> CanonicalValue {
    CanonicalValue::String(value.into())
}

fn entity(id: &str) -> EntityTarget {
    EntityTarget::ExternalId(id.into())
}

fn named(fields: &[(&str, CanonicalValue)]) -> Vec<(String, CanonicalValue)> {
    fields.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).collect()
}

fn create(type_name: &str, id: &str, fields: &[(&str, CanonicalValue)]) -> WireOp {
    WireOp::Create { type_name: type_name.into(), external_id: Some(id.into()), fields: named(fields) }
}

fn patch(id: &str, fields: &[(&str, CanonicalValue)]) -> WireOp {
    WireOp::Patch { target: entity(id), fields: named(fields) }
}

fn destroy(id: &str) -> WireOp {
    WireOp::Destroy { target: entity(id) }
}

fn assert_clean(db: &Database) {
    let report = db.check(None).unwrap();
    assert!(report.clean, "{:?}", report.mismatches);
}

/// `Note` with a vector index `v`, or with `index` in its place, beside an unrelated type.
fn notes(index: Option<Value>) -> Schema {
    let indexes = index.map_or(json!({}), |index| json!({ "v": index }));
    schema(json!({ "types": {
        "Other": { "fields": {} },
        "Note": {
            "fields": {
                "body": { "type": "string", "optional": true },
                "title": { "type": "string", "optional": true }
            },
            "indexes": indexes
        }
    } }))
}

fn vector(fields: &[&str], dims: u32, quantization: &str) -> Option<Value> {
    Some(json!({ "kind": "vector", "fields": fields, "dims": dims, "quantization": quantization }))
}

fn without_notes() -> Schema {
    schema(json!({ "types": { "Other": { "fields": {} } } }))
}

/// Three notes at different angles from the x axis: `near`, `mid`, `far`.
fn seed_notes(db: &Database) {
    db.set_schema(&notes(vector(&["body"], 2, "sq8"))).unwrap();
    for (id, vector) in [("near", [1.0, 0.0]), ("mid", [1.0, 1.0]), ("far", [0.0, 1.0])] {
        db.execute_batch(&[create("Note", id, &[("body", text(id))])]).unwrap();
        db.set_embeddings("v", id, &[vector.to_vec()]).unwrap();
    }
}

fn ids(db: &Database, spec: Value) -> Vec<String> {
    let spec: QuerySpec = serde_json::from_value(spec).unwrap();
    let answer = serde_json::to_value(db.execute_query_spec(&spec, ExecBudgets::default()).unwrap()).unwrap();
    serde_json::from_value(answer["ids"].clone()).unwrap()
}

/// Every note the index `v` finds, closest to the x axis first.
fn nearest(db: &Database) -> Vec<String> {
    ids(
        db,
        json!({
            "source": { "kind": "type", "typeName": "Note" },
            "steps": [{
                "kind": "score",
                "spec": { "kind": "vectorNear", "index": "v", "vector": [1.0, 0.0], "topK": 5 }
            }],
            "terminal": { "kind": "ids" }
        }),
    )
}

#[test]
fn changing_quantization_or_source_fields_keeps_embeddings_searchable() {
    for index in [vector(&["body"], 2, "f32"), vector(&["body", "title"], 2, "sq8"), vector(&["title"], 2, "f16")] {
        let dir = tempdir().unwrap();
        let db = open(dir.path());
        seed_notes(&db);
        db.set_schema(&notes(index)).unwrap();
        assert_eq!(nearest(&db), ["near", "mid", "far"]);
        assert_clean(&db);
        db.drain_vector_pending("v", 100).unwrap();
        assert_eq!(nearest(&db), ["near", "mid", "far"]);
        assert_clean(&db);
    }
}

#[test]
fn a_vector_index_that_returns_gets_its_embeddings_back() {
    for without in [without_notes(), notes(None), notes(vector(&["body"], 3, "sq8"))] {
        let dir = tempdir().unwrap();
        let db = open(dir.path());
        seed_notes(&db);
        db.execute_batch(&[WireOp::Trash { target: entity("mid") }]).unwrap();
        db.set_schema(&without).unwrap();
        assert_clean(&db);
        db.set_schema(&notes(vector(&["body"], 2, "f32"))).unwrap();
        assert_eq!(nearest(&db), ["near", "far"]);
        db.execute_batch(&[WireOp::Restore { target: entity("mid") }]).unwrap();
        assert_eq!(nearest(&db), ["near", "mid", "far"]);
        assert_clean(&db);
    }
}

#[test]
fn a_retained_embedding_ends_with_its_entity_or_its_source_text() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    seed_notes(&db);
    db.set_schema(&notes(None)).unwrap();
    db.execute_batch(&[
        patch("near", &[("title", text("not a source field"))]),
        patch("mid", &[("body", text("new text"))]),
        destroy("far"),
    ])
    .unwrap();
    assert_clean(&db);
    db.set_schema(&notes(vector(&["body"], 2, "sq8"))).unwrap();
    assert_eq!(nearest(&db), ["near"]);
    assert_clean(&db);
}

#[test]
fn purging_an_archived_type_deletes_its_retained_embeddings() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    seed_notes(&db);
    db.set_schema(&without_notes()).unwrap();
    assert_eq!(db.purge_archived("Note").unwrap(), 3);
    assert_clean(&db);
    let stored = db.transact(|tx| {
        use elmdb_storage::KvRead;
        let tree = tx.dbs().embeddings;
        Ok(tx.txn_mut().entries(tree)?)
    });
    assert_eq!(stored.unwrap(), 0);
}

/// `(index, dims, embeddings)` of everything retained for `Note`.
fn retained(db: &Database) -> Vec<(String, u32, u64)> {
    let all = db.retained_vectors().unwrap();
    assert!(all.iter().all(|r| r.type_name == "Note"));
    all.into_iter().map(|r| (r.index_name, r.dims, r.embeddings)).collect()
}

#[test]
fn retained_embeddings_can_be_purged_without_touching_the_declared_index() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    seed_notes(&db);
    assert_eq!(retained(&db), []);
    db.set_schema(&notes(vector(&["body"], 3, "sq8"))).unwrap();
    db.set_embeddings("v", "near", &[vec![1.0, 0.0, 0.0], vec![0.0, 1.0, 0.0]]).unwrap();
    db.set_schema(&notes(vector(&["body"], 4, "sq8"))).unwrap();
    db.set_embeddings("v", "far", &[vec![0.0, 0.0, 0.0, 1.0]]).unwrap();
    let mut listed = retained(&db);
    listed.sort();
    assert_eq!(listed, [("v".into(), 2, 3), ("v".into(), 3, 2)]);

    let unknown = |name: &str| db.purge_retained_vectors("Note", name).unwrap_err();
    assert_eq!(unknown("w").code, ErrorCode::UnknownIndex);
    assert_eq!(db.purge_retained_vectors("Note", "v").unwrap(), 5);
    let again = unknown("v");
    assert_eq!(again.code, ErrorCode::UnknownIndex);
    assert!(again.message.contains("no embeddings are retained for vector index 'Note.v'"), "{again}");
    assert_clean(&db);
    db.close().unwrap();

    let db = open(dir.path());
    assert_eq!(retained(&db), []);
    assert_clean(&db);
    // The declared 4-dimensional index still has its embedding: dropping it retains exactly that one.
    db.set_schema(&notes(None)).unwrap();
    assert_eq!(retained(&db), [("v".into(), 4, 1)]);
    db.set_schema(&notes(vector(&["body"], 2, "sq8"))).unwrap();
    assert!(nearest(&db).is_empty());
    assert_clean(&db);
}

#[test]
fn purging_retained_embeddings_needs_a_writable_database_outside_a_transaction() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    seed_notes(&db);
    db.set_schema(&notes(None)).unwrap();
    let inside = db.transact_scoped(TransactOptions::default(), || db.purge_retained_vectors("Note", "v"));
    assert_eq!(inside.unwrap_err().code, ErrorCode::InvalidArgument);
    db.close().unwrap();
    let opts = OpenOptions { read_only: true, ..Default::default() };
    let reader = Database::open_existing(dir.path(), opts).unwrap();
    assert_eq!(reader.purge_retained_vectors("Note", "v").unwrap_err().code, ErrorCode::ReadOnly);
    assert_eq!(retained(&reader), [("v".into(), 2, 3)]);
}

#[test]
fn copies_of_a_database_carry_its_retained_embeddings() {
    let dir = tempdir().unwrap();
    let db = open(&dir.path().join("source"));
    seed_notes(&db);
    // Two generations of `v` are retained at once, and the declared one has the same name.
    db.set_schema(&notes(vector(&["title"], 3, "sq8"))).unwrap();
    db.set_embeddings("v", "near", &[vec![1.0, 0.0, 0.0]]).unwrap();
    db.set_schema(&notes(vector(&["body"], 4, "sq8"))).unwrap();
    db.set_embeddings("v", "far", &[vec![0.0, 0.0, 0.0, 1.0]]).unwrap();

    let file = dir.path().join("dump.json");
    let written = dump::dump(&db, &file).unwrap();
    assert_eq!(written.embeddings, 5);
    let loaded = dir.path().join("loaded");
    assert_eq!(dump::load(&file, &loaded).unwrap().embeddings, 5);
    let backup = dir.path().join("backup");
    db.backup_into(&backup, BackupInto::New).unwrap();
    let replaced = open(&dir.path().join("replaced"));
    replaced.replace_with(&backup).unwrap();

    for copy in [open(&loaded), open(&backup), replaced] {
        assert_clean(&copy);
        copy.set_schema(&notes(vector(&["title"], 3, "sq8"))).unwrap();
        copy.set_schema(&notes(vector(&["body"], 2, "sq8"))).unwrap();
        assert_eq!(nearest(&copy), ["near", "mid", "far"]);
        assert_clean(&copy);
    }
    db.clear().unwrap();
    assert_clean(&db);
}

#[test]
fn a_dump_cannot_attach_an_embedding_to_an_unknown_retained_index() -> Result<(), Error> {
    let dir = tempdir().unwrap();
    let db = open(&dir.path().join("source"));
    seed_notes(&db);
    db.set_schema(&notes(None))?;
    let file = dir.path().join("dump.json");
    dump::dump(&db, &file)?;
    let mut payload: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    payload["embeddings"][0]["retained"] = json!(7);
    std::fs::write(&file, payload.to_string()).unwrap();
    let target = dir.path().join("loaded");
    let error = dump::load(&file, &target).unwrap_err();
    assert!(error.message.contains("retained vector index 7"), "{error}");
    assert!(!target.exists());
    Ok(())
}

/// `Post.author` references `Author` under `on_delete`; `with_post` and `with_author` leave parts out.
fn blog(on_delete: &str, with_post: bool, with_author: bool) -> Schema {
    let mut post = json!({ "fields": { "title": { "type": "string", "optional": true } } });
    if with_author {
        post["fields"]["author"] =
            json!({ "type": "ref", "to": ["Author"], "onDelete": on_delete, "optional": on_delete == "setNull" });
    }
    let mut types = json!({ "Author": { "fields": {} } });
    if with_post {
        types["Post"] = post;
    }
    schema(json!({ "types": types }))
}

#[test]
fn a_type_or_field_returns_unchanged_after_its_reference_target_was_destroyed() {
    for on_delete in ["restrict", "setNull"] {
        for uninstalled in [blog(on_delete, false, false), blog(on_delete, true, false)] {
            let dir = tempdir().unwrap();
            let db = open(&dir.path().join("source"));
            db.set_schema(&blog(on_delete, true, true)).unwrap();
            db.execute_batch(&[create("Author", "ann", &[]), create("Post", "hello", &[("author", text("ann"))])])
                .unwrap();
            db.set_schema(&uninstalled).unwrap();
            db.execute_batch(&[destroy("ann")]).unwrap();

            db.declare_schema(&blog(on_delete, true, true)).unwrap();
            assert!(db.get_row("hello").unwrap().unwrap().fields.contains_key("author"));
            let report = db.check(None).unwrap();
            assert!(!report.clean);
            assert_eq!(report.mismatches.len(), 1);
            assert!(report.mismatches[0].contains("entity 'hello' field 'Post.author'"), "{:?}", report.mismatches);

            // The reinstalled database can still be exported and imported.
            let file = dir.path().join("dump.json");
            dump::dump(&db, &file).unwrap();
            dump::load(&file, dir.path().join("loaded")).unwrap();
        }
    }
}

#[test]
fn a_stricter_delete_policy_still_refuses_dangling_references() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    db.set_schema(&blog("allowDangling", true, true)).unwrap();
    db.execute_batch(&[create("Author", "ann", &[]), create("Post", "hello", &[("author", text("ann"))])]).unwrap();
    db.execute_batch(&[destroy("ann")]).unwrap();
    let error = db.set_schema(&blog("restrict", true, true)).unwrap_err();
    assert_eq!(error.code, ErrorCode::ValidationFailed);
    assert!(error.message.contains("hello"), "{error}");
}

/// `Item` accepts undeclared fields; `fields` and `indexes` are its declared ones.
fn items(fields: Value, indexes: Value) -> Schema {
    schema(json!({ "types": {
        "Person": { "fields": {} },
        "Item": { "additionalFields": true, "fields": fields, "indexes": indexes }
    } }))
}

fn field(db: &Database, id: &str, name: &str) -> Option<CanonicalValue> {
    db.get_row(id).unwrap().unwrap().fields.get(name).cloned()
}

fn items_where(db: &Database, name: &str, value: &str) -> Vec<String> {
    ids(
        db,
        json!({
            "source": { "kind": "type", "typeName": "Item" },
            "steps": [{ "kind": "filter", "expr": { "op": "eq", "field": name, "value": value } }],
            "terminal": { "kind": "ids" }
        }),
    )
}

#[test]
fn declaring_a_field_adopts_the_values_already_stored_under_its_name() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    db.set_schema(&items(json!({}), json!({}))).unwrap();
    let long = "x".repeat(20_000);
    db.execute_batch(&[
        create("Person", "ann", &[]),
        create("Item", "one", &[("mood", text("happy")), ("owner", text("ann")), ("kept", text("extra"))]),
        create("Item", "two", &[("mood", text(&long))]),
        create("Item", "three", &[]),
        WireOp::Trash { target: entity("two") },
    ])
    .unwrap();
    let before = db.get_row("one").unwrap().unwrap();

    let declared = items(
        json!({
            "mood": { "type": "string", "optional": true },
            "owner": { "type": "ref", "to": ["Person"], "optional": true }
        }),
        json!({ "by_mood": { "kind": "value", "fields": ["mood"] } }),
    );
    db.set_schema(&declared).unwrap();

    let after = db.get_row("one").unwrap().unwrap();
    assert_eq!(after.fields, before.fields);
    assert_eq!(after.updated_at_ms, before.updated_at_ms);
    assert_eq!(field(&db, "two", "mood"), Some(text(&long)));
    assert_eq!(field(&db, "three", "mood"), None);
    assert_eq!(items_where(&db, "mood", "happy"), ["one"]);
    assert_eq!(db.execute_batch(&[destroy("ann")]).unwrap_err().code, ErrorCode::Referenced);
    assert_clean(&db);
}

#[test]
fn a_required_field_can_be_declared_when_every_entity_already_stores_it() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    db.set_schema(&items(json!({}), json!({}))).unwrap();
    db.execute_batch(&[create("Item", "one", &[("mood", text("happy"))])]).unwrap();
    let required = items(json!({ "mood": { "type": "string" } }), json!({}));
    db.declare_schema(&required).unwrap();
    assert_eq!(field(&db, "one", "mood"), Some(text("happy")));

    db.set_schema(&items(json!({}), json!({}))).unwrap();
    db.execute_batch(&[create("Item", "two", &[])]).unwrap();
    let error = db.set_schema(&required).unwrap_err();
    assert!(error.message.contains("'two'"), "{error}");
}

#[test]
fn declaring_a_field_is_refused_when_a_stored_value_does_not_fit() {
    for (kind, stored) in [
        (json!({ "type": "integer", "optional": true }), text("happy")),
        (json!({ "type": "enum", "values": ["sad"], "optional": true }), text("happy")),
        (json!({ "type": "ref", "to": ["Person"], "optional": true }), text("nobody")),
        (json!({ "type": "string", "optional": true }), CanonicalValue::Null),
    ] {
        let dir = tempdir().unwrap();
        let db = open(dir.path());
        db.set_schema(&items(json!({}), json!({}))).unwrap();
        db.execute_batch(&[create("Item", "one", &[("mood", stored.clone())])]).unwrap();
        for result in [
            db.set_schema(&items(json!({ "mood": kind }), json!({}))),
            db.declare_schema(&items(json!({ "mood": kind }), json!({}))),
        ] {
            let error = result.unwrap_err();
            assert_eq!(error.code, ErrorCode::ValidationFailed, "{error}");
            assert!(error.message.contains("'Item.mood'") && error.message.contains("'one'"), "{error}");
        }
        assert_eq!(field(&db, "one", "mood"), Some(stored));
    }
}

#[test]
fn renaming_a_field_adopts_or_refuses_values_already_stored_under_the_new_name() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    let fields = json!({ "title": { "type": "string", "optional": true } });
    db.set_schema(&items(fields, json!({ "by_title": { "kind": "value", "fields": ["title"] } }))).unwrap();
    db.execute_batch(&[
        create("Item", "one", &[("title", text("declared"))]),
        create("Item", "two", &[("headline", text("undeclared"))]),
        create("Item", "both", &[("title", text("declared")), ("headline", text("undeclared"))]),
    ])
    .unwrap();
    let error = db.rename_field("Item", "title", "headline").unwrap_err();
    assert!(error.message.contains("'Item.headline'") && error.message.contains("'both'"), "{error}");
    assert_eq!(field(&db, "both", "title"), Some(text("declared")));

    db.execute_batch(&[destroy("both")]).unwrap();
    db.rename_field("Item", "title", "headline").unwrap();
    assert_eq!(items_where(&db, "headline", "declared"), ["one"]);
    assert_eq!(items_where(&db, "headline", "undeclared"), ["two"]);
    assert_clean(&db);
}

#[test]
fn an_undeclared_value_retires_the_embedding_retained_for_the_field_that_will_adopt_it() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    let with_index = items(
        json!({ "body": { "type": "string", "optional": true } }),
        json!({ "v": { "kind": "vector", "fields": ["body"], "dims": 2, "quantization": "sq8" } }),
    );
    db.set_schema(&with_index).unwrap();
    db.execute_batch(&[create("Item", "one", &[]), create("Item", "two", &[])]).unwrap();
    for id in ["one", "two"] {
        db.set_embeddings("v", id, &[vec![1.0, 0.0]]).unwrap();
    }
    db.set_schema(&items(json!({}), json!({}))).unwrap();
    db.execute_batch(&[patch("one", &[("body", text("new"))])]).unwrap();
    assert_eq!(db.retained_vectors().unwrap()[0].embeddings, 1);

    db.set_schema(&with_index).unwrap();
    assert_eq!(field(&db, "one", "body"), Some(text("new")));
    assert_clean(&db);
}

/// A `Task` with one optional field `size`, or without it, beside another type.
fn tasks(size: Option<&str>, short_code: &str) -> Schema {
    let fields = size.map_or(json!({}), |kind| json!({ "size": { "type": kind, "optional": true } }));
    schema(json!({ "types": {
        "Other": { "fields": {} },
        "Task": { "shortCode": short_code, "fields": fields }
    } }))
}

type Install = fn(&Database, &Schema) -> elmdb::Result<elmdb::SchemaChange>;
const BOTH_CALLS: [Install; 2] = [Database::set_schema, Database::declare_schema];

#[test]
fn both_schema_calls_apply_the_same_rule_to_a_field_that_returns_with_another_type() {
    for install in BOTH_CALLS {
        let dir = tempdir().unwrap();
        let db = open(dir.path());
        db.set_schema(&tasks(Some("string"), "TSK")).unwrap();
        db.execute_batch(&[create("Task", "one", &[("size", text("large"))])]).unwrap();

        // Neither changes the type of a field that is declared, or that was archived with its whole type.
        assert_eq!(install(&db, &tasks(Some("integer"), "TSK")).unwrap_err().code, ErrorCode::InvalidSchema);
        db.set_schema(&schema(json!({ "types": { "Other": { "fields": {} } } }))).unwrap();
        assert_eq!(install(&db, &tasks(Some("integer"), "TSK")).unwrap_err().code, ErrorCode::InvalidSchema);
        install(&db, &tasks(Some("string"), "TSK")).unwrap();
        assert_eq!(field(&db, "one", "size"), Some(text("large")));

        // A field dropped from its type gives up the name and keeps its values under another one.
        db.set_schema(&tasks(None, "TSK")).unwrap();
        install(&db, &tasks(Some("integer"), "TSK")).unwrap();
        assert_eq!(field(&db, "one", "size"), None);
        assert_eq!(field(&db, "one", "__archived_1_size"), Some(text("large")));
        db.execute_batch(&[patch("one", &[("size", CanonicalValue::Int(3))])]).unwrap();
        assert_clean(&db);
    }
}

#[test]
fn purging_an_archived_type_releases_its_definition() {
    for install in BOTH_CALLS {
        let dir = tempdir().unwrap();
        let db = open(dir.path());
        db.set_schema(&tasks(Some("string"), "TSK")).unwrap();
        db.execute_batch(&[create("Task", "one", &[("size", text("large"))])]).unwrap();
        let without =
            |other_code: &str| schema(json!({ "types": { "Other": { "shortCode": other_code, "fields": {} } } }));
        db.set_schema(&without("OTH")).unwrap();
        assert_eq!(install(&db, &without("TSK")).unwrap_err().code, ErrorCode::InvalidSchema);

        assert_eq!(db.purge_archived("Task").unwrap(), 1);
        db.set_schema(&without("TSK")).unwrap();
        install(&db, &tasks_beside_other_code()).unwrap();
        db.execute_batch(&[create("Task", "one", &[("size", CanonicalValue::Int(3))])]).unwrap();
        assert_eq!(field(&db, "one", "size"), Some(CanonicalValue::Int(3)));
        assert_clean(&db);
    }
}

#[test]
fn purging_a_type_without_fields_releases_its_definition_too() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    let other = json!({ "fields": {} });
    db.set_schema(&schema(json!({ "types": {
        "Other": other,
        "Pack": { "fields": {}, "additionalFields": true, "declaredBy": "old" }
    } })))
    .unwrap();
    db.set_schema(&schema(json!({ "types": { "Other": other } }))).unwrap();
    assert_eq!(db.purge_archived("Pack").unwrap(), 0);

    let pack = json!({ "fields": { "title": { "type": "string", "optional": true } }, "declaredBy": "new" });
    db.declare_schema(&schema(json!({ "types": { "Pack": pack } }))).unwrap();
    assert_eq!(db.schema().unwrap().type_by_name("Pack").unwrap().declared_by.as_deref(), Some("new"));
    let misspelled = db.execute_batch(&[create("Pack", "one", &[("titel", text("a"))])]).unwrap_err();
    assert_eq!(misspelled.code, ErrorCode::UnknownField);
    assert_clean(&db);
}

/// `works` between the given types, or between any if there are none.
fn relation(types: &[&str], endpoints: &[(&str, &str)]) -> Schema {
    let types: serde_json::Map<_, _> = types.iter().map(|t| ((*t).to_owned(), json!({ "fields": {} }))).collect();
    let endpoints: Vec<_> = endpoints.iter().map(|(s, t)| json!({ "source": s, "target": t })).collect();
    schema(json!({ "types": types, "relations": { "works": { "endpoints": endpoints } } }))
}

#[test]
fn a_relation_can_be_narrowed_again_after_a_type_it_links_was_archived() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    let link = |a: &str, b: &str| {
        let (source, target) = (entity(a), entity(b));
        WireOp::Link { source, rel_kind: "works".into(), target, weight: None, info: None }
    };
    db.set_schema(&relation(&["Person", "Firm", "Club"], &[])).unwrap();
    let rows = [("Person", "ann"), ("Person", "bob"), ("Firm", "acme"), ("Club", "chess")];
    db.execute_batch(&rows.map(|(ty, id)| create(ty, id, &[]))).unwrap();
    db.execute_batch(&[link("ann", "bob"), link("ann", "acme"), link("chess", "ann")]).unwrap();

    // Between types that are still declared an edge outside the endpoints is refused, and the error says which.
    let refused = db.set_schema(&relation(&["Person", "Firm", "Club"], &[("Person", "Person")])).unwrap_err();
    assert_eq!(refused.code, ErrorCode::EndpointMismatch);
    let names = |name: &str| refused.message.contains(&format!("'{name}'"));
    assert!(names("Person") && (names("Firm") || names("Club")), "{}", refused.message);

    db.set_schema(&relation(&["Person"], &[])).unwrap();
    db.set_schema(&relation(&["Person"], &[("Person", "Person")])).unwrap();
    assert_clean(&db);
    // The two types return with their edges, and no other pair is let in.
    db.declare_schema(&relation(&["Person", "Firm", "Club"], &[("Person", "Person")])).unwrap();
    assert_eq!(db.execute_batch(&[link("acme", "ann")]).unwrap_err().code, ErrorCode::EndpointMismatch);
    assert_clean(&db);
}

fn tasks_beside_other_code() -> Schema {
    schema(json!({ "types": {
        "Other": { "shortCode": "TSK", "fields": {} },
        "Task": { "shortCode": "NEW", "fields": { "size": { "type": "integer", "optional": true } } }
    } }))
}

#[test]
fn installing_the_current_schema_again_writes_nothing() {
    let dir = tempdir().unwrap();
    let db = open(dir.path());
    let full = schema(json!({
        "types": {
            "Person": { "fields": { "name": { "type": "string" } } },
            "Post": {
                "shortCode": "PST", "additionalFields": true, "changeOrder": true,
                "fields": {
                    "title": { "type": "string" },
                    "state": { "type": "enum", "values": ["open", "done"], "optional": true },
                    "author": { "type": "ref", "to": ["Person"], "onDelete": "setNull", "optional": true, "nullable": true },
                    "tags": { "type": "list", "of": { "type": "string" }, "optional": true }
                },
                "indexes": {
                    "by_state": { "kind": "value", "fields": ["state"] },
                    "by_title": { "kind": "order", "field": "title", "locale": "en" },
                    "words": { "kind": "text", "fields": [["title", 2]] },
                    "meaning": { "kind": "vector", "fields": ["title"], "dims": 4 },
                    "weight": { "kind": "rank", "relations": ["cites"] }
                }
            }
        },
        "relations": { "cites": { "cardinality": "manyToMany", "endpoints": [{ "source": "Post", "target": "Post" }] } }
    }));
    db.set_schema(&full).unwrap();
    let before = (db.schema().unwrap().epoch, db.stats().unwrap().commit_seq);

    let change = db.set_schema(&full).unwrap();
    assert!(change.added_indexes.is_empty() && change.removed_index_ids.is_empty(), "{change:?}");
    assert_eq!((db.schema().unwrap().epoch, db.stats().unwrap().commit_seq), before);

    let mut other = full.clone();
    other.types.get_mut("Post").unwrap().change_order = false;
    db.set_schema(&other).unwrap();
    assert!(db.schema().unwrap().epoch > before.0, "another schema is still installed");
}

#[test]
fn values_from_before_additional_fields_was_turned_off_stay_usable_and_clean() {
    let dir = tempdir().unwrap();
    let db = open(&dir.path().join("source"));
    db.set_schema(&items(json!({}), json!({}))).unwrap();
    db.execute_batch(&[create("Item", "one", &[("mood", text("happy")), ("color", text("blue"))])]).unwrap();
    let closed = schema(json!({ "types": { "Person": { "fields": {} }, "Item": { "fields": {} } } }));
    db.set_schema(&closed).unwrap();
    assert_clean(&db);

    let file = dir.path().join("dump.json");
    dump::dump(&db, &file).unwrap();
    dump::load(&file, dir.path().join("loaded")).unwrap();
    for db in [db, open(&dir.path().join("loaded"))] {
        assert_eq!(field(&db, "one", "mood"), Some(text("happy")));
        assert_eq!(
            db.execute_batch(&[patch("one", &[("mood", text("sad"))])]).unwrap_err().code,
            ErrorCode::UnknownField
        );
        db.execute_batch(&[WireOp::Unset { target: entity("one"), fields: vec!["mood".into()] }]).unwrap();
        assert_eq!(field(&db, "one", "mood"), None);
        assert_eq!(field(&db, "one", "color"), Some(text("blue")));
        assert_clean(&db);
    }
}

/// Note refers to A and B. B leaves the schema and Note's targets together, and returns alone.
fn note_schema(with_b: bool, to: &[&str]) -> Schema {
    let link = json!({ "type": "ref", "to": to, "optional": true });
    let links =
        json!({ "type": "list", "of": { "type": "ref", "to": to, "onDelete": "allowDangling" }, "optional": true });
    let mut types = json!({ "A": { "fields": {} }, "Note": { "fields": { "about": link, "seen": links } } });
    if with_b {
        types["B"] = json!({ "fields": {} });
    }
    schema(json!({ "types": types }))
}

#[test]
fn a_type_returns_to_a_schema_whose_references_no_longer_name_it() {
    for purge in [false, true] {
        let dir = tempdir().unwrap();
        let db = open(dir.path());
        db.set_schema(&note_schema(true, &["A", "B"])).unwrap();
        db.execute_batch(&[
            create("A", "a", &[]),
            create("B", "b", &[]),
            create("Note", "n", &[("about", text("a")), ("seen", CanonicalValue::Array(vec![text("a")]))]),
        ])
        .unwrap();
        db.set_schema(&note_schema(false, &["A"])).unwrap();
        if purge {
            assert_eq!(db.purge_archived("B").unwrap(), 1);
        }
        let back = note_schema(true, &["A"]);
        db.set_schema(&back).unwrap();

        let epoch = db.schema().unwrap().epoch;
        db.set_schema(&back).unwrap();
        assert_eq!(db.schema().unwrap().epoch, epoch, "the schema is the active one");
        db.execute_batch(&[create("B", "b2", &[])]).unwrap();
        let refused = db.execute_batch(&[patch("n", &[("about", text("b2"))])]).unwrap_err();
        assert_eq!(refused.code, ErrorCode::ValidationFailed);
        assert!(db.check(None).unwrap().clean);
    }
}

#[test]
fn a_returning_type_that_is_still_referenced_has_to_be_named_as_a_target() {
    for (field, value) in [("about", text("b")), ("seen", CanonicalValue::Array(vec![text("a"), text("b")]))] {
        let dir = tempdir().unwrap();
        let db = open(dir.path());
        db.set_schema(&note_schema(true, &["A", "B"])).unwrap();
        db.execute_batch(&[create("A", "a", &[]), create("B", "b", &[]), create("Note", "n", &[(field, value)])])
            .unwrap();
        db.set_schema(&note_schema(false, &["A"])).unwrap();

        let refused = db.set_schema(&note_schema(true, &["A"])).unwrap_err();
        assert_eq!(refused.code, ErrorCode::ValidationFailed);
        for part in ["'B'", &format!("'Note.{field}'"), "'n'"] {
            assert!(refused.message.contains(part), "{part} in {}", refused.message);
        }
        db.set_schema(&note_schema(true, &["A", "B"])).unwrap();
        // While B is declared, its targets are not dropped, referenced or not.
        assert_eq!(db.set_schema(&note_schema(true, &["A"])).unwrap_err().code, ErrorCode::InvalidSchema);
    }
}

#[test]
fn applying_a_schema_again_writes_nothing_even_if_it_repeats_a_name() {
    let base = |ty: Value, rel: Value| {
        schema(json!({ "types": { "A": ty, "B": { "fields": {} } }, "relations": { "r": rel, "s": {} } }))
    };
    let field = |f: Value| json!({ "fields": { "f": f } });
    let rank = |names: &[&str]| json!({ "fields": {}, "indexes": { "i": { "kind": "rank", "relations": names } } });
    let ends = |of: &[&str]| json!({ "endpoints": of.iter().map(|s| json!({ "source": s, "target": "B" })).collect::<Vec<_>>() });
    let cases = [
        base(rank(&["r", "r"]), json!({})),
        base(rank(&["s", "r", "s"]), json!({})),
        base(json!({ "fields": {} }), ends(&["A", "A"])),
        base(json!({ "fields": {} }), ends(&["B", "A"])),
        base(field(json!({ "type": "ref", "to": ["B", "A", "B"], "optional": true })), json!({})),
        base(field(json!({ "type": "enum", "values": ["y", "x", "y"], "optional": true })), json!({})),
    ];
    for schema in cases {
        let dir = tempdir().unwrap();
        let db = open(dir.path());
        if db.set_schema(&schema).is_err() {
            continue;
        }
        let seq = db.stats().unwrap().commit_seq;
        db.set_schema(&schema).unwrap();
        db.declare_schema(&schema).unwrap();
        assert_eq!(db.stats().unwrap().commit_seq, seq, "{schema:?}");
    }
}
