//! A lookup of the edges between two entities reads neither end's whole edge list.

use std::cell::Cell;
use std::collections::BTreeMap;

use elmdb_engine::{
    CompiledSchema, Engine, RawRelation, RawSchema, RawType, RelKey, StoredEdge, SystemDbs, lookup_ext_id_in_txn,
    read_relations_in_filtered_in_txn, read_relations_in_in_txn, read_relations_out_filtered_in_txn,
    read_relations_out_in_txn,
};
use elmdb_hardwood::HardwoodKvStore;
use elmdb_sim::SimClock;
use elmdb_storage::{DbFlags, KvBytes, KvCursor, KvEntry, KvRead, StorageError, SubDbHandle};
use elmdb_wire::{EntityTarget, WireOp};

type Read<T> = Result<T, StorageError>;

/// Counts the positions that a read moves its cursors to.
struct Counted<'a, R> {
    inner: &'a R,
    steps: Cell<usize>,
}

struct CountedCursor<'a, C> {
    inner: C,
    steps: &'a Cell<usize>,
}

impl<C> CountedCursor<'_, C> {
    fn step(&mut self) -> &mut C {
        self.steps.set(self.steps.get() + 1);
        &mut self.inner
    }
}

impl<'a, C: KvCursor<'a>> KvCursor<'a> for CountedCursor<'a, C> {
    fn first(&mut self) -> Read<Option<KvEntry<'a>>> {
        self.step().first()
    }
    fn last(&mut self) -> Read<Option<KvEntry<'a>>> {
        self.step().last()
    }
    fn seek_ge(&mut self, key: &[u8]) -> Read<Option<KvEntry<'a>>> {
        self.step().seek_ge(key)
    }
    fn seek_within(&mut self, prefix: &[u8], from: &[u8]) -> Read<Option<KvEntry<'a>>> {
        self.step().seek_within(prefix, from)
    }
    fn seek_exact(&mut self, key: &[u8]) -> Read<Option<KvBytes<'a>>> {
        self.step().seek_exact(key)
    }
    fn next(&mut self) -> Read<Option<KvEntry<'a>>> {
        self.step().next()
    }
    fn prev(&mut self) -> Read<Option<KvEntry<'a>>> {
        self.step().prev()
    }
}

impl<R: KvRead> KvRead for Counted<'_, R> {
    type Cursor<'c>
        = CountedCursor<'c, R::Cursor<'c>>
    where
        Self: 'c;

    fn get(&self, db: SubDbHandle, key: &[u8]) -> Read<Option<KvBytes<'_>>> {
        self.inner.get(db, key)
    }
    fn cursor(&self, db: SubDbHandle) -> Read<Self::Cursor<'_>> {
        Ok(CountedCursor { inner: self.inner.cursor(db)?, steps: &self.steps })
    }
    fn entries(&self, db: SubDbHandle) -> Read<u64> {
        self.inner.entries(db)
    }
    fn txnid(&self) -> u64 {
        self.inner.txnid()
    }
    fn open_subdb_existing(&self, name: &str, flags: DbFlags) -> Read<Option<SubDbHandle>> {
        self.inner.open_subdb_existing(name, flags)
    }
    fn is_integer_key(&self, db: SubDbHandle) -> Read<bool> {
        self.inner.is_integer_key(db)
    }
}

fn open(dir: &std::path::Path) -> Engine<HardwoodKvStore, SimClock> {
    let engine = Engine::open(HardwoodKvStore::open(dir, false).unwrap(), SimClock::default()).unwrap();
    engine
        .set_schema(&RawSchema {
            types: BTreeMap::from([("Node".into(), RawType::default())]),
            relations: ["likes", "cites", "knows"].map(|name| (name.into(), RawRelation::default())).into(),
        })
        .unwrap();
    engine
}

fn node(id: &str) -> WireOp {
    WireOp::Create { type_name: "Node".into(), external_id: Some(id.into()), fields: vec![] }
}

fn link(source: &str, rel_kind: &str, target: &str) -> WireOp {
    WireOp::Link {
        source: EntityTarget::ExternalId(source.into()),
        rel_kind: rel_kind.into(),
        target: EntityTarget::ExternalId(target.into()),
        weight: None,
        info: None,
    }
}

/// Compares every pair of `ids` in both directions with a filter over the whole edge list.
fn assert_lookups_match_a_full_scan<R: KvRead>(txn: &R, schema: &CompiledSchema, dbs: &SystemDbs, ids: &[&str]) {
    let keys = |edges: Vec<StoredEdge>| edges.iter().map(|edge| edge.key).collect::<Vec<RelKey>>();
    let mut found = 0;
    for a in ids {
        for b in ids {
            let far = lookup_ext_id_in_txn(txn, dbs, b).unwrap().unwrap();
            for kind in [None, Some("likes"), Some("cites"), Some("knows")] {
                let mut all = read_relations_out_in_txn(txn, schema, dbs, a, kind).unwrap();
                all.retain(|edge| edge.dst == far);
                let some = read_relations_out_filtered_in_txn(txn, schema, dbs, a, kind, Some(far)).unwrap();
                found += some.len();
                assert_eq!(keys(some), keys(all), "from {a} to {b} over {kind:?}");

                let mut all = read_relations_in_in_txn(txn, schema, dbs, a, kind).unwrap();
                all.retain(|edge| edge.src == far);
                let some = read_relations_in_filtered_in_txn(txn, schema, dbs, a, kind, Some(far)).unwrap();
                assert_eq!(keys(some), keys(all), "to {a} from {b} over {kind:?}");
            }
        }
    }
    assert!(found > 0);
}

#[test]
fn edges_between_two_entities_match_a_filter_over_the_whole_list() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let ids = ["a", "b", "c", "d"];
    let mut ops: Vec<WireOp> = ids.map(node).into();
    // Parallel edges, edges in both directions, self-loops, and two kinds that take turns.
    for round in 0..3 {
        ops.push(link("a", "likes", "b"));
        ops.push(link("a", "cites", if round == 1 { "b" } else { "c" }));
        ops.push(link("b", "likes", "a"));
        ops.push(link("c", "cites", "c"));
        ops.push(link("d", "likes", "b"));
    }
    engine.execute_batch(&ops).unwrap();
    engine
        .with_read_pinned(|ro, schema| {
            assert_lookups_match_a_full_scan(ro, schema, &engine.dbs(), &ids);
            Ok(())
        })
        .unwrap();
    engine
        .transact(|ctx| {
            ctx.exec_batch(&[link("a", "likes", "d"), link("a", "likes", "b")])?;
            assert_lookups_match_a_full_scan(ctx.txn(), ctx.schema(), &engine.dbs(), &ids);
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_lookup_between_two_entities_does_not_walk_the_longer_list() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path());
    let leaves: Vec<String> = (0..300).map(|i| format!("leaf{i}")).collect();
    let mut ops = vec![node("hub")];
    ops.extend(leaves.iter().map(|id| node(id)));
    ops.extend(leaves.iter().map(|id| link("hub", "likes", id)));
    engine.execute_batch(&ops).unwrap();

    engine
        .with_read_pinned(|ro, schema| {
            let dbs = engine.dbs();
            let key = |id: &str| lookup_ext_id_in_txn(ro, &dbs, id).unwrap();
            for kind in [None, Some("likes")] {
                let counted = Counted { inner: ro, steps: Cell::new(0) };
                let out = read_relations_out_filtered_in_txn(&counted, schema, &dbs, "hub", kind, key("leaf299"))?;
                assert_eq!(out.len(), 1);
                assert!(counted.steps.get() <= 6, "{} steps from the hub", counted.steps.get());

                let counted = Counted { inner: ro, steps: Cell::new(0) };
                let into = read_relations_in_filtered_in_txn(&counted, schema, &dbs, "leaf299", kind, key("hub"))?;
                assert_eq!(into, out);
                assert!(counted.steps.get() <= 6, "{} steps from the leaf", counted.steps.get());
            }
            Ok(())
        })
        .unwrap();
}
