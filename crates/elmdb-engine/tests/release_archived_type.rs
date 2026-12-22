//! An archived type keeps its definition until it is purged, and then gives it back.

use std::collections::BTreeMap;

use elmdb_engine::{Engine, RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
use elmdb_wire::{CanonicalValue, EntityTarget, ErrorCode, WireOp};

fn ty(short_code: &str, size: Option<RawFieldKind>) -> RawType {
    let field = |kind| ("size".into(), RawField { kind, optional: true, nullable: false });
    RawType { short_code: Some(short_code.into()), fields: size.into_iter().map(field).collect(), ..Default::default() }
}

fn schema<const N: usize>(types: [(&str, RawType); N]) -> RawSchema {
    RawSchema { types: types.map(|(name, ty)| (name.into(), ty)).into(), relations: BTreeMap::new() }
}

#[test]
fn an_archived_type_releases_its_fields_and_short_code_once_it_has_no_entities() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::default()).unwrap();
    let mut task = ty("TSK", Some(RawFieldKind::String));
    let meaning = RawIndexKind::Vector { fields: vec!["size".into()], dims: 4, quantization: "sq8".into() };
    task.indexes.insert("meaning".into(), RawIndex { kind: meaning });
    engine.set_schema(&schema([("Other", ty("OTH", None)), ("Task", task)])).unwrap();
    let type_id = engine.schema().type_by_name("Task").unwrap().id;
    let target = || EntityTarget::ExternalId("one".into());
    let size = |value| vec![("size".to_owned(), value)];
    let create =
        |value| WireOp::Create { type_name: "Task".into(), external_id: Some("one".into()), fields: size(value) };
    let one = create(CanonicalValue::String("large".into()));
    engine.execute_batch(&[one, WireOp::Trash { target: target() }]).unwrap();

    // Nothing to release while the type is declared, or while it has an entity, even in the trash.
    assert_eq!(engine.release_archived_type("Task").unwrap(), None);
    engine.set_schema(&schema([("Other", ty("OTH", None))])).unwrap();
    assert_eq!(engine.release_archived_type("Task").unwrap(), None);

    // Without a release, an archived type without entities can still come back as it was.
    engine.execute_batch(&[WireOp::Destroy { target: target() }]).unwrap();
    let other = schema([("Other", ty("TSK", None)), ("Task", ty("NEW", Some(RawFieldKind::Integer)))]);
    for refused in
        [engine.set_schema(&other), engine.declare_schema(&schema([("Task", ty("TSK", Some(RawFieldKind::Integer)))]))]
    {
        assert_eq!(refused.unwrap_err().code, ErrorCode::InvalidSchema);
    }

    let released = engine.release_archived_type("Task").unwrap().unwrap();
    assert_eq!(released.retained_vectors, vec![]);
    assert_eq!(engine.release_archived_type("Task").unwrap(), None, "a second release writes nothing");
    assert_eq!(engine.release_archived_type("Nope").unwrap_err().code, ErrorCode::UnknownType);

    engine.set_schema(&other).unwrap();
    let task = engine.schema().type_by_name("Task").unwrap().clone();
    assert_eq!(task.id, type_id);
    assert!(task.fields()[0].id.0 > 1, "a released field ID is never used again");
    engine.execute_batch(&[create(CanonicalValue::Int(3))]).unwrap();
    assert_eq!(engine.get_row("one").unwrap().unwrap().fields["size"], CanonicalValue::Int(3));
}
