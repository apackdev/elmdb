#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::ops::Bound;

use elmdb_engine::catalog::{Cardinality, FieldDef, FieldKind, IndexDef, IndexKind, RelKindDef, TypeDef};
use elmdb_engine::row::{PackedEdge, PackedRow, RowHeader, encode_row};
use elmdb_engine::{CompiledSchema, EntityKey, FieldId, IndexId, RelKey, RelKindId, SystemDbs, TypeId};
use elmdb_hardwood::HardwoodStore;
use elmdb_projections::state::{BuildState, write_build_state};
use elmdb_projections::value::ValueIndexSpec;
use elmdb_projections::{CollatorCache, order, rank, text, trigram, value};
use elmdb_query::{
    EdgeDir, ExecBudgets, ExecMode, FilterExpr, LogicalNode, LogicalPlan, NoopReadRecorder, OrderDir, OrderSpec,
    QueryEngine, QueryOutput, QueryResult, ScoreSpec, SourceSpec, TerminalSpec, TraverseSpec,
};
use elmdb_sim::{SimKvConfig, SimKvStore};
use elmdb_storage::{DbFlags, KvCursor, KvEntry, KvMut, KvRead, KvStore, KvWrite, StorageError};
use elmdb_vec::{SearchNearOpts, drain_pending_in_txn, search_near, set_entity_embeddings_in_txn};
use elmdb_wire::CanonicalValue;
use tempfile::tempdir;

// ---------------------------------------------------------------------------
// 1. Differential cursor parity + count_in + integer keys + nested savepoints
// ---------------------------------------------------------------------------

#[test]
fn hardwood_cursor_matches_sim_across_chunk_boundaries_and_integer_keys() {
    let dir = tempdir().unwrap();
    let hw = HardwoodStore::open(dir.path()).unwrap();
    let sim = SimKvStore::new(SimKvConfig::default());

    let int_edges: [u64; 12] = [0, 1, 2, 10, 255, 256, 257, 65_535, 65_536, 1u64 << 32, u64::MAX - 1, u64::MAX];

    // Populate 210 default-tree entries (3+ chunks beyond CHUNK_SIZE=64) and 212 integer-key entries.
    let mut hw_default_db = None;
    let mut hw_int_db = None;
    hw.write_kv(|tx| {
        let d = tx.open_subdb("idx_parity", DbFlags::DEFAULT)?;
        let i = tx.open_subdb("entities", DbFlags::INTEGER_KEY)?;
        hw_default_db = Some(d);
        hw_int_db = Some(i);
        for n in 0u32..210 {
            let k = format!("k-{n:04}");
            let v = format!("v-{n:04}");
            tx.put(d, k.as_bytes(), v.as_bytes())?;
        }
        // Verify put_no_overwrite returns false on existing key and true on fresh key.
        assert!(!tx.put_no_overwrite(d, b"k-0005", b"clobber")?);
        assert!(tx.put_no_overwrite(d, b"k-9999", b"fresh")?);
        assert!(tx.del(d, b"k-9999")?);
        assert!(!tx.del(d, b"k-9999")?);

        for &edge in &int_edges {
            tx.put(i, &edge.to_ne_bytes(), format!("edge-{edge}").as_bytes())?;
        }
        for n in 1_000u64..1_200 {
            tx.put(i, &n.to_ne_bytes(), format!("seq-{n}").as_bytes())?;
        }
        Ok::<(), StorageError>(())
    })
    .unwrap();
    let hw_default_db = hw_default_db.unwrap();
    let hw_int_db = hw_int_db.unwrap();

    let (sim_default_db, sim_int_db) = {
        let mut w = sim.begin_write().unwrap();
        let d = w.open_subdb("idx_parity", DbFlags::DEFAULT).unwrap();
        let i = w.open_subdb("entities", DbFlags::INTEGER_KEY).unwrap();
        for n in 0u32..210 {
            let k = format!("k-{n:04}");
            let v = format!("v-{n:04}");
            w.put(d, k.as_bytes(), v.as_bytes()).unwrap();
        }
        for &edge in &int_edges {
            w.put(i, &edge.to_ne_bytes(), format!("edge-{edge}").as_bytes()).unwrap();
        }
        for n in 1_000u64..1_200 {
            w.put(i, &n.to_ne_bytes(), format!("seq-{n}").as_bytes()).unwrap();
        }
        w.commit().unwrap();
        (d, i)
    };

    // Compare full forward, full reverse, seek_ge, seek_exact, and cross-chunk direction reversals.
    let sim_ro = sim.begin_read().unwrap();
    hw.read_kv(|hw_ro| {
        for (hw_db, sim_db, is_int) in [(hw_default_db, sim_default_db, false), (hw_int_db, sim_int_db, true)] {
            // Forward scan parity.
            let mut hw_fwd = Vec::new();
            let mut c = hw_ro.cursor(hw_db)?;
            let mut cur = c.first()?;
            while let Some((k, v)) = cur {
                hw_fwd.push((k.into_owned(), v.into_owned()));
                cur = c.next()?;
            }

            let mut sim_fwd = Vec::new();
            let mut sc = sim_ro.cursor(sim_db)?;
            let mut scur = sc.first()?;
            while let Some((k, v)) = scur {
                sim_fwd.push((k.into_owned(), v.into_owned()));
                scur = sc.next()?;
            }
            assert_eq!(hw_fwd, sim_fwd, "forward scan mismatch (is_int={is_int})");

            // Reverse scan parity.
            let mut hw_rev = Vec::new();
            let mut c = hw_ro.cursor(hw_db)?;
            let mut cur = c.last()?;
            while let Some((k, v)) = cur {
                hw_rev.push((k.into_owned(), v.into_owned()));
                cur = c.prev()?;
            }
            hw_rev.reverse();
            assert_eq!(hw_rev, sim_fwd, "reverse scan mismatch (is_int={is_int})");

            // Interleaved dual cursors + point get inside the same snapshot (no RefCell panic!).
            let mut c1 = hw_ro.cursor(hw_db)?;
            let mut c2 = hw_ro.cursor(hw_db)?;
            let first1 = c1.first()?.unwrap();
            let last2 = c2.last()?.unwrap();
            assert_eq!(hw_ro.get(hw_db, &first1.0)?.as_deref(), Some(first1.1.as_ref()));
            assert_eq!(hw_ro.get(hw_db, &last2.0)?.as_deref(), Some(last2.1.as_ref()));
            let _ = c1.next()?;
            let _ = c2.prev()?;

            // Direction reversal across 64-row chunk boundaries (index 63 <-> 64 <-> 65, 127 <-> 128).
            let probe_indices = [0usize, 1, 63, 64, 65, 127, 128, hw_fwd.len() - 1];
            for idx in probe_indices {
                let target_k = &hw_fwd[idx].0;
                let mut hc = hw_ro.cursor(hw_db)?;
                let mut simc = sim_ro.cursor(sim_db)?;
                assert_eq!(
                    hc.seek_ge(target_k)?.map(|(k, v)| (k.into_owned(), v.into_owned())),
                    simc.seek_ge(target_k)?.map(|(k, v)| (k.into_owned(), v.into_owned())),
                    "seek_ge mismatch at idx={idx} (is_int={is_int})"
                );
                for _ in 0..2 {
                    assert_eq!(
                        hc.next()?.map(|(k, v)| (k.into_owned(), v.into_owned())),
                        simc.next()?.map(|(k, v)| (k.into_owned(), v.into_owned())),
                    );
                }
                for _ in 0..4 {
                    assert_eq!(
                        hc.prev()?.map(|(k, v)| (k.into_owned(), v.into_owned())),
                        simc.prev()?.map(|(k, v)| (k.into_owned(), v.into_owned())),
                    );
                }
                assert_eq!(
                    hc.next()?.map(|(k, v)| (k.into_owned(), v.into_owned())),
                    simc.next()?.map(|(k, v)| (k.into_owned(), v.into_owned())),
                );
                assert_eq!(
                    hc.seek_exact(target_k)?.as_deref(),
                    simc.seek_exact(target_k)?.as_deref(),
                    "seek_exact hit mismatch"
                );
            }
        }

        // Seeks that stay under a prefix: both ends of the tree, an empty prefix, one nothing starts with, and starts
        // inside the prefix and past its last key.
        let mut all = Vec::new();
        let mut hc = hw_ro.cursor(hw_default_db)?;
        let mut entry = hc.first()?;
        while let Some((k, _)) = entry {
            all.push(k.into_owned());
            entry = hc.next()?;
        }
        let (first, last) = (all[0].clone(), all.last().unwrap().clone());
        let seeks: [(&[u8], &[u8]); 10] = [
            (b"k-00", b"k-00"),
            (b"k-00", b"k-0050x"),
            (b"k-00", b"k-00\xff"),
            (b"k-0050", b"k-0050"),
            (b"k-0050x", b"k-0050x"),
            (b"k-", b"k-0199"),
            (b"\xff", b"\xff"),
            (b"", b"k-0100"),
            (&first, &first),
            (&last, &last),
        ];
        for (prefix, from) in seeks {
            let under: Vec<_> = all.iter().filter(|k| k.starts_with(prefix)).cloned().collect();
            let rest: Vec<_> = under.iter().filter(|k| k.as_slice() >= from).cloned().collect();
            let what = format!("under {prefix:?} from {from:?}");
            let mut hc = hw_ro.cursor(hw_default_db)?;
            let mut simc = sim_ro.cursor(sim_default_db)?;
            for (name, cur) in [("hardwood", &mut hc as &mut dyn KvCursor<'_>), ("sim", &mut simc)] {
                let key = |entry: Option<KvEntry<'_>>| entry.map(|(k, _)| k.into_owned());
                assert_eq!(key(cur.seek_within(prefix, from)?), rest.first().cloned(), "{name}: first {what}");
                for expected in rest.iter().skip(1).cloned().map(Some).chain([None, None]) {
                    assert_eq!(key(cur.next()?), expected, "{name}: next {what}");
                }
                for expected in under.iter().rev().cloned().map(Some).chain([None, None]) {
                    assert_eq!(key(cur.prev()?), expected, "{name}: prev {what}");
                }
                assert_eq!(key(cur.next()?), under.first().cloned(), "{name}: forth again {what}");
                // Sent elsewhere, it has the whole tree again.
                assert_eq!(key(cur.seek_ge(b"k-0199")?), Some(b"k-0199".to_vec()));
                assert_eq!(key(cur.next()?), Some(b"k-0200".to_vec()), "{name}: {what}");
                assert_eq!(key(cur.seek_within(prefix, from)?), rest.first().cloned(), "{name}: again {what}");
                assert_eq!(key(cur.last()?), Some(last.clone()), "{name}: {what}");
                assert_eq!(key(cur.seek_within(prefix, from)?), rest.first().cloned(), "{name}: again {what}");
                assert_eq!(key(cur.first()?), Some(first.clone()), "{name}: {what}");
                assert!(matches!(cur.seek_within(b"k-", b"j"), Err(StorageError::InvalidArgument(_))), "{name}");
            }
        }
        for int in [&mut hw_ro.cursor(hw_int_db)? as &mut dyn KvCursor<'_>, &mut sim_ro.cursor(sim_int_db)?] {
            let zero = 0u64.to_ne_bytes();
            assert!(matches!(int.seek_within(&zero, &zero), Err(StorageError::InvalidArgument(_))));
        }

        // Default tree gap seeks & out-of-range seeks.
        let mut hc = hw_ro.cursor(hw_default_db)?;
        assert_eq!(hc.seek_exact(b"k-0050x")?, None);
        assert_eq!(hc.seek_ge(b"k-0050x")?.map(|(k, _)| k.into_owned()), Some(b"k-0051".to_vec()));
        assert_eq!(hc.prev()?.map(|(k, _)| k.into_owned()), Some(b"k-0050".to_vec()));
        assert_eq!(hc.seek_ge(b"zzzz")?, None);

        // Snap::count_in exact O(log N) range counts on both default and INTEGER_KEY trees.
        assert_eq!(hw_ro.count_in(hw_default_db, Bound::Unbounded, Bound::Unbounded)?, Some(210));
        assert_eq!(hw_ro.count_in(hw_default_db, Bound::Included(b"k-0010"), Bound::Excluded(b"k-0020"))?, Some(10));
        assert_eq!(hw_ro.count_in(hw_default_db, Bound::Included(b"k-0010"), Bound::Included(b"k-0020"))?, Some(11));
        assert_eq!(hw_ro.count_in(hw_default_db, Bound::Excluded(b"k-0010"), Bound::Excluded(b"k-0020"))?, Some(9));
        // INTEGER_KEY count_in uses native-endian u64 bounds transparently converted to BE.
        assert_eq!(hw_ro.count_in(hw_int_db, Bound::Unbounded, Bound::Unbounded)?, Some(212));
        assert_eq!(
            hw_ro.count_in(
                hw_int_db,
                Bound::Included(&1_000u64.to_ne_bytes()),
                Bound::Excluded(&1_050u64.to_ne_bytes()),
            )?,
            Some(50)
        );
        assert_eq!(
            hw_ro.count_in(
                hw_int_db,
                Bound::Included(&255u64.to_ne_bytes()),
                Bound::Included(&257u64.to_ne_bytes()),
            )?,
            Some(3)
        );
        Ok::<(), StorageError>(())
    })
    .unwrap();

    // Verify nested `with_unit` savepoint rollback & commit, `delete_range`, and `truncate`.
    hw.write_kv(|tx| {
        let rolled: Result<(), StorageError> = tx.with_unit(|inner| {
            inner.put(hw_default_db, b"savepoint-aborted", b"nope")?;
            inner.del(hw_default_db, b"k-0000")?;
            Err(StorageError::Corrupted("intentional rollback".into()))
        });
        assert!(rolled.is_err());
        assert_eq!(tx.get(hw_default_db, b"savepoint-aborted")?, None);
        assert_eq!(tx.get(hw_default_db, b"k-0000")?.as_deref(), Some(b"v-0000".as_slice()));

        tx.with_unit(|inner| {
            inner.put(hw_default_db, b"savepoint-kept", b"yes")?;
            Ok::<(), StorageError>(())
        })?;
        assert_eq!(tx.get(hw_default_db, b"savepoint-kept")?.as_deref(), Some(b"yes".as_slice()));

        // `delete_range` removes `[k-0100, k-0150)`.
        tx.delete_range(hw_default_db, Bound::Included(b"k-0100".as_slice()), Bound::Excluded(b"k-0150".as_slice()))?;
        assert_eq!(tx.get(hw_default_db, b"k-0099")?.as_deref(), Some(b"v-0099".as_slice()));
        assert_eq!(tx.get(hw_default_db, b"k-0100")?, None);
        assert_eq!(tx.get(hw_default_db, b"k-0149")?, None);
        assert_eq!(tx.get(hw_default_db, b"k-0150")?.as_deref(), Some(b"v-0150".as_slice()));

        // `truncate` clears all entries in `hw_int_db`.
        tx.truncate(hw_int_db)?;
        assert_eq!(tx.cursor(hw_int_db)?.first()?, None);
        Ok::<(), StorageError>(())
    })
    .unwrap();

    hw.read_kv(|ro| {
        assert_eq!(ro.count_in(hw_default_db, Bound::Unbounded, Bound::Unbounded)?, Some(210 - 50 + 1));
        assert_eq!(ro.count_in(hw_int_db, Bound::Unbounded, Bound::Unbounded)?, Some(0));
        Ok::<(), StorageError>(())
    })
    .unwrap();
}

// ---------------------------------------------------------------------------
// Shared schema & row-insertion helpers for E2E Hardwood + Engine + Projections + Query
// ---------------------------------------------------------------------------

const TYPE_TASK: TypeId = TypeId(1);
const F_TITLE: FieldId = FieldId(1);
const F_BODY: FieldId = FieldId(2);
const F_STATUS: FieldId = FieldId(3);
const F_PRIORITY: FieldId = FieldId(4);
const REL_BLOCKS: RelKindId = RelKindId(1);

const IDX_STATUS: IndexId = IndexId(1);
const IDX_PRIORITY: IndexId = IndexId(2);
const IDX_TITLE_ORDER: IndexId = IndexId(3);
const IDX_FTS: IndexId = IndexId(4);
const IDX_TRIGRAM: IndexId = IndexId(5);
const IDX_RANK: IndexId = IndexId(6);
const IDX_VEC: IndexId = IndexId(7);

fn build_e2e_schema() -> CompiledSchema {
    let task = TypeDef::new(
        TYPE_TASK,
        "Task".into(),
        false,
        false,
        None,
        false,
        None,
        5,
        vec![
            FieldDef {
                id: F_TITLE,
                name: "title".into(),
                kind: FieldKind::String,
                optional: false,
                nullable: false,
                archived: false,
            },
            FieldDef {
                id: F_BODY,
                name: "body".into(),
                kind: FieldKind::String,
                optional: false,
                nullable: false,
                archived: false,
            },
            FieldDef {
                id: F_STATUS,
                name: "status".into(),
                kind: FieldKind::String,
                optional: false,
                nullable: false,
                archived: false,
            },
            FieldDef {
                id: F_PRIORITY,
                name: "priority".into(),
                kind: FieldKind::Integer,
                optional: false,
                nullable: false,
                archived: false,
            },
        ],
    );
    let blocks = RelKindDef {
        id: REL_BLOCKS,
        name: "blocks".into(),
        archived: false,
        cardinality: Cardinality::ManyToMany,
        acyclic: false,
        weighted: false,
        endpoints: vec![(TYPE_TASK, TYPE_TASK)],
        declared_by: None,
    };
    CompiledSchema::from_parts(
        1,
        2,
        2,
        8,
        vec![task],
        vec![blocks],
        vec![
            IndexDef {
                id: IDX_STATUS,
                name: "idx_status".into(),
                type_id: TYPE_TASK,
                kind: IndexKind::Value {
                    fields: vec![F_STATUS],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
                tree_gen: 0,
            },
            IndexDef {
                id: IDX_PRIORITY,
                name: "idx_priority".into(),
                type_id: TYPE_TASK,
                kind: IndexKind::Value {
                    fields: vec![F_PRIORITY],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
                tree_gen: 0,
            },
            IndexDef {
                id: IDX_TITLE_ORDER,
                name: "idx_title_order".into(),
                type_id: TYPE_TASK,
                kind: IndexKind::Order { field: F_TITLE, locale: "en-US".into(), store_ext_id: true },
                tree_gen: 0,
            },
            IndexDef {
                id: IDX_FTS,
                name: "idx_fts".into(),
                type_id: TYPE_TASK,
                kind: IndexKind::Text { fields: vec![(F_TITLE, 2), (F_BODY, 1)] },
                tree_gen: 0,
            },
            IndexDef {
                id: IDX_TRIGRAM,
                name: "idx_trigram".into(),
                type_id: TYPE_TASK,
                kind: IndexKind::Trigram { fields: vec![F_TITLE] },
                tree_gen: 0,
            },
            IndexDef {
                id: IDX_RANK,
                name: "idx_rank".into(),
                type_id: TYPE_TASK,
                kind: IndexKind::Rank { relations: vec![REL_BLOCKS], weighted: false },
                tree_gen: 0,
            },
            IndexDef {
                id: IDX_VEC,
                name: "idx_vec".into(),
                type_id: TYPE_TASK,
                kind: IndexKind::Vector { dims: 4, quantization: "sq8".into(), fields: vec![F_TITLE] },
                tree_gen: 0,
            },
        ],
    )
}

struct TaskInput<'a> {
    ek: EntityKey,
    ext_id: &'a str,
    title: &'a str,
    body: &'a str,
    status: &'a str,
    priority: i64,
}

fn insert_task_row<W: KvMut>(tx: &mut W, dbs: &SystemDbs, task: &TaskInput<'_>) -> PackedRow {
    let ek = task.ek;
    let ext_id = task.ext_id;
    let mut fields = BTreeMap::new();
    fields.insert(F_TITLE, CanonicalValue::String(task.title.into()));
    fields.insert(F_BODY, CanonicalValue::String(task.body.into()));
    fields.insert(F_STATUS, CanonicalValue::String(task.status.into()));
    fields.insert(F_PRIORITY, CanonicalValue::Int(task.priority));
    let row = PackedRow {
        header: RowHeader::new(TYPE_TASK, fields.len() as u16, ext_id.into(), 1, 1_000, 1_000, 0),
        fields,
        extra: BTreeMap::new(),
    };
    let encoded = encode_row(&row).unwrap();
    tx.put(dbs.entities, &ek.to_ne_bytes(), &encoded.row_bytes).unwrap();
    for (fid, bytes) in encoded.blobs {
        let mut bk = [0u8; 10];
        bk[0..8].copy_from_slice(&ek.to_be_bytes());
        bk[8..10].copy_from_slice(&fid.0.to_be_bytes());
        tx.put(dbs.blobs, &bk, &bytes).unwrap();
    }
    tx.put(dbs.ext_id, ext_id.as_bytes(), &ek.0.to_le_bytes()).unwrap();
    // TAG_TYPE_LIST = 0x05 || TypeId(2B BE) || EntityKey(8B BE)
    let mut tl = [0u8; 11];
    tl[0] = 0x05;
    tl[1..3].copy_from_slice(&TYPE_TASK.0.to_be_bytes());
    tl[3..11].copy_from_slice(&ek.to_be_bytes());
    tx.put(dbs.adj, &tl, &[]).unwrap();
    row
}

fn insert_blocks_edge<W: KvMut>(tx: &mut W, dbs: &SystemDbs, rk: RelKey, src: EntityKey, dst: EntityKey) {
    let edge = PackedEdge { key: rk, kind: REL_BLOCKS, src, dst, weight: 1.0, created_at_ms: 1_000, info: None };
    let raw = edge.encode();
    tx.put(dbs.relations, &rk.to_ne_bytes(), &raw).unwrap();
    // TAG_ADJ_OUT = 0x01 || src(8B BE) || rel_kind(2B BE) || rk(8B BE) -> dst(8B BE) || weight(8B LE)
    let mut out_k = [0u8; 19];
    out_k[0] = 0x01;
    out_k[1..9].copy_from_slice(&src.to_be_bytes());
    out_k[9..11].copy_from_slice(&REL_BLOCKS.0.to_be_bytes());
    out_k[11..19].copy_from_slice(&rk.to_be_bytes());
    let mut out_v = [0u8; 16];
    out_v[0..8].copy_from_slice(&dst.to_be_bytes());
    out_v[8..16].copy_from_slice(&1.0f64.to_bits().to_le_bytes());
    tx.put(dbs.adj, &out_k, &out_v).unwrap();
    // TAG_ADJ_IN = 0x02 || dst(8B BE) || rel_kind(2B BE) || rk(8B BE) -> src(8B BE) || weight(8B LE)
    let mut in_k = [0u8; 19];
    in_k[0] = 0x02;
    in_k[1..9].copy_from_slice(&dst.to_be_bytes());
    in_k[9..11].copy_from_slice(&REL_BLOCKS.0.to_be_bytes());
    in_k[11..19].copy_from_slice(&rk.to_be_bytes());
    let mut in_v = [0u8; 16];
    in_v[0..8].copy_from_slice(&src.to_be_bytes());
    in_v[8..16].copy_from_slice(&1.0f64.to_bits().to_le_bytes());
    tx.put(dbs.adj, &in_k, &in_v).unwrap();
    // TAG_ADJ_BY_KIND = 0x03 || rel_kind(2B BE) || rk(8B BE)
    let mut kind_k = [0u8; 11];
    kind_k[0] = 0x03;
    kind_k[1..3].copy_from_slice(&REL_BLOCKS.0.to_be_bytes());
    kind_k[3..11].copy_from_slice(&rk.to_be_bytes());
    tx.put(dbs.adj, &kind_k, &[]).unwrap();
}

fn mark_all_indexes_ready<W: KvMut>(tx: &mut W, dbs: &SystemDbs, schema: &CompiledSchema) {
    for idx in &schema.indexes {
        write_build_state(tx, dbs, idx.id, &BuildState::Ready).unwrap();
    }
}

// ---------------------------------------------------------------------------
// 2. Full E2E: Engine + All 5 Projections + HNSW Vector + QueryEngine on Hardwood
// ---------------------------------------------------------------------------

#[test]
fn hardwood_runs_engine_all_five_projections_vec_and_query_e2e() {
    let dir = tempdir().unwrap();
    let store = HardwoodStore::open(dir.path()).unwrap();
    let schema = build_e2e_schema();
    let collators = CollatorCache::default();
    let mut dbs_opt = None;

    struct SeedTask<'a> {
        id: u64,
        ext_id: &'a str,
        title: &'a str,
        body: &'a str,
        status: &'a str,
        prio: i64,
        emb: [f32; 4],
    }

    let tasks = [
        SeedTask {
            id: 1,
            ext_id: "t1",
            title: "Alpha parser",
            body: "rust storage engine btree",
            status: "open",
            prio: 30,
            emb: [1.0, 0.0, 0.0, 0.0],
        },
        SeedTask {
            id: 2,
            ext_id: "t2",
            title: "école cache",
            body: "hardwood counted tree index",
            status: "open",
            prio: 10,
            emb: [0.9, 0.1, 0.0, 0.0],
        },
        SeedTask {
            id: 3,
            ext_id: "t3",
            title: "Bravo vacuum",
            body: "compact dead extents journal",
            status: "closed",
            prio: 20,
            emb: [0.0, 1.0, 0.0, 0.0],
        },
        SeedTask {
            id: 4,
            ext_id: "t4",
            title: "Delta query",
            body: "rust optimizer selectivity pushdown",
            status: "open",
            prio: 5,
            emb: [0.0, 0.0, 1.0, 0.0],
        },
        SeedTask {
            id: 5,
            ext_id: "t5",
            title: "Charlie graph",
            body: "pagerank shortest path traversal",
            status: "open",
            prio: 40,
            emb: [0.0, 0.0, 0.0, 1.0],
        },
    ];

    let mut vec_db_opt = None;
    store
        .write_kv(|tx| {
            let dbs = SystemDbs::open_or_create(tx).unwrap();
            dbs_opt = Some(dbs);

            let status_def = schema.index_by_id(IDX_STATUS).unwrap();
            let prio_def = schema.index_by_id(IDX_PRIORITY).unwrap();
            let ord_def = schema.index_by_id(IDX_TITLE_ORDER).unwrap();
            let fts_def = schema.index_by_id(IDX_FTS).unwrap();
            let tri_def = schema.index_by_id(IDX_TRIGRAM).unwrap();
            let rank_def = schema.index_by_id(IDX_RANK).unwrap();
            let vec_def = schema.index_by_id(IDX_VEC).unwrap();

            let status_db = tx.open_subdb(&status_def.tree_name(), DbFlags::DEFAULT)?;
            let prio_db = tx.open_subdb(&prio_def.tree_name(), DbFlags::DEFAULT)?;
            let ord_db = tx.open_subdb(&ord_def.tree_name(), DbFlags::DEFAULT)?;
            let fts_db = tx.open_subdb(&fts_def.tree_name(), DbFlags::DEFAULT)?;
            let tri_db = tx.open_subdb(&tri_def.tree_name(), DbFlags::DEFAULT)?;
            let rank_db = tx.open_subdb(&rank_def.tree_name(), DbFlags::DEFAULT)?;
            let vec_db = tx.open_subdb(&vec_def.tree_name(), DbFlags::DEFAULT)?;
            vec_db_opt = Some(vec_db);

            let coll = collators.get_or_build("en-US").unwrap();
            order::write_stamp(tx, ord_db, &coll).unwrap();

            let status_spec = ValueIndexSpec {
                db: status_db,
                index_name: &status_def.name,
                fields: &[F_STATUS],
                unique: false,
                store_ext_id: true,
                include: &[],
                preview_field: None,
            };
            let prio_spec = ValueIndexSpec {
                db: prio_db,
                index_name: &prio_def.name,
                fields: &[F_PRIORITY],
                unique: false,
                store_ext_id: true,
                include: &[],
                preview_field: None,
            };

            for t in &tasks {
                let ek = EntityKey(t.id);
                let row = insert_task_row(
                    tx,
                    &dbs,
                    &TaskInput {
                        ek,
                        ext_id: t.ext_id,
                        title: t.title,
                        body: t.body,
                        status: t.status,
                        priority: t.prio,
                    },
                );
                value::apply_delta(tx, &dbs, status_spec, ek, None, Some(&row)).unwrap();
                value::apply_delta(tx, &dbs, prio_spec, ek, None, Some(&row)).unwrap();
                order::apply_delta(tx, ord_db, &coll, F_TITLE, true, ek, None, Some(&row)).unwrap();
                text::apply_delta(tx, fts_db, &[(F_TITLE, 2), (F_BODY, 1)], ek, None, Some(&row)).unwrap();
                trigram::apply_delta(tx, tri_db, &[F_TITLE], ek, None, Some(&row)).unwrap();
                set_entity_embeddings_in_txn(tx, &dbs, vec_def, vec_db, ek, &[t.emb.to_vec()]).unwrap();
            }

            // Drain all 5 vectors into the SQ8 HNSW graph inside the same Hardwood write.
            let (drained, did_work) = drain_pending_in_txn(tx, &dbs, vec_def, vec_db, 32).unwrap();
            assert!(did_work);
            assert_eq!(drained.processed, 5);

            // Build directed graph: t1 -> t2 -> t4 and t3 -> t4 and t5 -> t4 (t4 is the PageRank hub!).
            for (rk, src, dst) in [
                (1u64, EntityKey(1), EntityKey(2)),
                (2, EntityKey(2), EntityKey(4)),
                (3, EntityKey(3), EntityKey(4)),
                (4, EntityKey(5), EntityKey(4)),
            ] {
                insert_blocks_edge(tx, &dbs, RelKey(rk), src, dst);
            }
            rank::rebuild_in_txn(tx, &dbs, rank_db, TYPE_TASK, &[REL_BLOCKS], false, true).unwrap();
            mark_all_indexes_ready(tx, &dbs, &schema);
            Ok::<(), StorageError>(())
        })
        .unwrap();

    let dbs = dbs_opt.unwrap();
    let vec_db = vec_db_opt.unwrap();
    let qe = QueryEngine::new(64);
    let budgets = ExecBudgets::default();

    store
        .read_kv(|ro| {
            // A. Value filter + Order + Optimized vs ForceUnoptimizedScan parity.
            let open_by_prio = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Filter {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type {
                            type_id: TYPE_TASK,
                            include_trashed: false,
                        })),
                        expr: FilterExpr::Eq(F_STATUS, CanonicalValue::String("open".into())),
                    }),
                    order: OrderSpec::Field { field: F_PRIORITY, dir: OrderDir::Asc, locale: None },
                    after: None,
                    limit: Some(10),
                }),
                terminal: TerminalSpec::Ids,
            });
            let opt = qe
                .execute_with_dbs(ro, dbs, &schema, &open_by_prio, budgets, &mut NoopReadRecorder, ExecMode::Optimized)
                .unwrap();
            let raw = qe
                .execute_with_dbs(
                    ro,
                    dbs,
                    &schema,
                    &open_by_prio,
                    budgets,
                    &mut NoopReadRecorder,
                    ExecMode::ForceUnoptimizedScan,
                )
                .unwrap();
            let expected_open = vec![EntityKey(4), EntityKey(2), EntityKey(1), EntityKey(5)];
            assert_eq!(extract_ids(&opt), expected_open);
            assert_eq!(extract_ids(&raw), expected_open);

            // B. ICU `Order` index (`en-US`): "Alpha", "Bravo", "Charlie", "Delta", "école" (accent sorts near 'e').
            let icu_plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type {
                        type_id: TYPE_TASK,
                        include_trashed: false,
                    })),
                    order: OrderSpec::Field { field: F_TITLE, dir: OrderDir::Asc, locale: Some("en-US".into()) },
                    after: None,
                    limit: Some(10),
                }),
                terminal: TerminalSpec::Ids,
            });
            let icu_out = qe
                .execute_with_dbs(ro, dbs, &schema, &icu_plan, budgets, &mut NoopReadRecorder, ExecMode::Optimized)
                .unwrap();
            assert_eq!(icu_out.explain.order_pushdown.as_deref(), Some("idx_title_order"));
            assert_eq!(
                extract_ids(&icu_out),
                vec![EntityKey(1), EntityKey(3), EntityKey(5), EntityKey(4), EntityKey(2)]
            );

            // C. BM25 Full-Text Search ("rust").
            let fts_plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Score {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type {
                            type_id: TYPE_TASK,
                            include_trashed: false,
                        })),
                        spec: ScoreSpec::Bm25f {
                            index_id: IDX_FTS,
                            query: "rust".into(),
                            require_all: true,
                            prefix: false,
                            phrase: None,
                            top_k: None,
                        },
                    }),
                    order: OrderSpec::Score(OrderDir::Desc),
                    after: None,
                    limit: Some(10),
                }),
                terminal: TerminalSpec::Ids,
            });
            let mut fts_keys = extract_ids(
                &qe.execute_with_dbs(ro, dbs, &schema, &fts_plan, budgets, &mut NoopReadRecorder, ExecMode::Optimized)
                    .unwrap(),
            );
            fts_keys.sort();
            assert_eq!(fts_keys, vec![EntityKey(1), EntityKey(4)]);

            // D. Trigram Regex (`"vacuum"` -> t3).
            let tri_plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type {
                        type_id: TYPE_TASK,
                        include_trashed: false,
                    })),
                    expr: FilterExpr::Regex(F_TITLE, "vacu[a-z]+".into()),
                }),
                terminal: TerminalSpec::Ids,
            });
            let tri_out = qe
                .execute_with_dbs(ro, dbs, &schema, &tri_plan, budgets, &mut NoopReadRecorder, ExecMode::Optimized)
                .unwrap();
            assert_eq!(extract_ids(&tri_out), vec![EntityKey(3)]);

            // E. Graph shortest path (t1 -> t2 -> t4) + 2-hop Traverse + Rank score ordering (t4 highest).
            let sp_plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Traverse {
                    input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![EntityKey(1)]))),
                    spec: TraverseSpec::ShortestPath {
                        rel_kinds: vec![REL_BLOCKS],
                        dir: EdgeDir::Out,
                        target: EntityKey(4),
                        max_hops: 5,
                    },
                }),
                terminal: TerminalSpec::Ids,
            });
            let sp_out = qe
                .execute_with_dbs(ro, dbs, &schema, &sp_plan, budgets, &mut NoopReadRecorder, ExecMode::Optimized)
                .unwrap();
            assert_eq!(extract_ids(&sp_out), vec![EntityKey(1), EntityKey(2), EntityKey(4)]);

            let trav_plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Traverse {
                    input: Box::new(LogicalNode::Source(SourceSpec::LiteralKeys(vec![EntityKey(1)]))),
                    spec: TraverseSpec::Hops {
                        rel_kinds: vec![REL_BLOCKS],
                        dir: EdgeDir::Out,
                        min_hops: 1,
                        max_hops: 2,
                    },
                }),
                terminal: TerminalSpec::Ids,
            });
            let mut trav_keys = extract_ids(
                &qe.execute_with_dbs(ro, dbs, &schema, &trav_plan, budgets, &mut NoopReadRecorder, ExecMode::Optimized)
                    .unwrap(),
            );
            trav_keys.sort();
            assert_eq!(trav_keys, vec![EntityKey(2), EntityKey(4)]);

            let rank_plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Score {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type {
                            type_id: TYPE_TASK,
                            include_trashed: false,
                        })),
                        spec: ScoreSpec::RankIndex { index_id: IDX_RANK },
                    }),
                    order: OrderSpec::Score(OrderDir::Desc),
                    after: None,
                    limit: Some(5),
                }),
                terminal: TerminalSpec::Ids,
            });
            let rank_keys = extract_ids(
                &qe.execute_with_dbs(ro, dbs, &schema, &rank_plan, budgets, &mut NoopReadRecorder, ExecMode::Optimized)
                    .unwrap(),
            );
            assert_eq!(rank_keys[0], EntityKey(4), "t4 has 3 incoming links and must rank #1");

            // F. HNSW Vector kNN search directly on HardwoodSnapTxn (and via QueryEngine ScoreSpec::VectorNear!).
            let vec_def = schema.index_by_id(IDX_VEC).unwrap();
            let hits = search_near(ro, &dbs, vec_def, vec_db, &[0.98, 0.05, 0.0, 0.0], SearchNearOpts::new(2)).unwrap();
            assert_eq!(hits.len(), 2);
            assert_eq!(hits[0].key, EntityKey(1));
            assert_eq!(hits[1].key, EntityKey(2));

            let vec_plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::OrderSlice {
                    input: Box::new(LogicalNode::Score {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type {
                            type_id: TYPE_TASK,
                            include_trashed: false,
                        })),
                        spec: ScoreSpec::VectorNear { index_id: IDX_VEC, vector: vec![0.98, 0.05, 0.0, 0.0], top_k: 2 },
                    }),
                    order: OrderSpec::Score(OrderDir::Desc),
                    after: None,
                    limit: Some(2),
                }),
                terminal: TerminalSpec::Ids,
            });
            let vec_out = qe
                .execute_with_dbs(ro, dbs, &schema, &vec_plan, budgets, &mut NoopReadRecorder, ExecMode::Optimized)
                .unwrap();
            assert_eq!(extract_ids(&vec_out), vec![EntityKey(1), EntityKey(2)]);
            Ok::<(), StorageError>(())
        })
        .unwrap();
}

// ---------------------------------------------------------------------------
// 3. #303 `openLowestTen`: Snap::count_in selectivity pushdown on warm PlanCache
// ---------------------------------------------------------------------------

#[test]
fn open_lowest_ten_count_in_selectivity_switches_between_order_and_filter_on_warm_cache() {
    let dir = tempdir().unwrap();
    let store = HardwoodStore::open(dir.path()).unwrap();
    let schema = build_e2e_schema();
    let collators = CollatorCache::default();
    let mut dbs_opt = None;

    // 600 tasks: 300 "open" (50%), 295 "closed", 5 "urgent" (0.83%).
    // Separate Value indexes on `status` and `priority` (no compound `(status, priority)` index).
    store
        .write_kv(|tx| {
            let dbs = SystemDbs::open_or_create(tx).unwrap();
            dbs_opt = Some(dbs);
            let status_def = schema.index_by_id(IDX_STATUS).unwrap();
            let prio_def = schema.index_by_id(IDX_PRIORITY).unwrap();
            let ord_def = schema.index_by_id(IDX_TITLE_ORDER).unwrap();
            let status_db = tx.open_subdb(&status_def.tree_name(), DbFlags::DEFAULT)?;
            let prio_db = tx.open_subdb(&prio_def.tree_name(), DbFlags::DEFAULT)?;
            let ord_db = tx.open_subdb(&ord_def.tree_name(), DbFlags::DEFAULT)?;
            let coll = collators.get_or_build("en-US").unwrap();
            order::write_stamp(tx, ord_db, &coll).unwrap();
            let status_spec = ValueIndexSpec {
                db: status_db,
                index_name: &status_def.name,
                fields: &[F_STATUS],
                unique: false,
                store_ext_id: true,
                include: &[],
                preview_field: None,
            };
            let prio_spec = ValueIndexSpec {
                db: prio_db,
                index_name: &prio_def.name,
                fields: &[F_PRIORITY],
                unique: false,
                store_ext_id: true,
                include: &[],
                preview_field: None,
            };

            for i in 1u64..=600 {
                let status = if i % 120 == 0 {
                    "urgent" // 5 rows: 120, 240, 360, 480, 600
                } else if i % 2 == 0 {
                    "closed"
                } else {
                    "open"
                };
                let ek = EntityKey(i);
                let ext_id = format!("task-{i}");
                let title = format!("T{i}");
                let row = insert_task_row(
                    tx,
                    &dbs,
                    &TaskInput { ek, ext_id: &ext_id, title: &title, body: "", status, priority: (i * 7) as i64 },
                );
                value::apply_delta(tx, &dbs, status_spec, ek, None, Some(&row)).unwrap();
                value::apply_delta(tx, &dbs, prio_spec, ek, None, Some(&row)).unwrap();
            }
            mark_all_indexes_ready(tx, &dbs, &schema);
            Ok::<(), StorageError>(())
        })
        .unwrap();

    let dbs = dbs_opt.unwrap();
    let qe = QueryEngine::new(64);
    let budgets = ExecBudgets::default();

    let make_plan = |status: &str, dir: OrderDir, limit: u64| {
        LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::OrderSlice {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type {
                        type_id: TYPE_TASK,
                        include_trashed: false,
                    })),
                    expr: FilterExpr::Eq(F_STATUS, CanonicalValue::String(status.into())),
                }),
                order: OrderSpec::Field { field: F_PRIORITY, dir, locale: None },
                after: None,
                limit: Some(limit),
            }),
            terminal: TerminalSpec::Ids,
        })
    };

    let scope = Some(elmdb_storage::LockScopeId::fresh());
    store
        .read_kv(|ro| {
            // With alternating matches, a single pull of 20 postings fills the page.
            let open_asc = make_plan("open", OrderDir::Asc, 10);
            let opt_open = qe
                .execute_with_dbs_scoped(
                    scope,
                    ro,
                    dbs,
                    &schema,
                    &open_asc,
                    budgets,
                    &mut NoopReadRecorder,
                    ExecMode::Optimized,
                )
                .unwrap();
            let raw_open = qe
                .execute_with_dbs_scoped(
                    scope,
                    ro,
                    dbs,
                    &schema,
                    &open_asc,
                    budgets,
                    &mut NoopReadRecorder,
                    ExecMode::ForceUnoptimizedScan,
                )
                .unwrap();
            assert_eq!(extract_ids(&opt_open), extract_ids(&raw_open));
            assert_eq!(extract_ids(&opt_open).len(), 10);
            assert!(
                opt_open.explain.pushed_filters.iter().any(|p| p == "FilteredValueOrder(idx_priority)"),
                "expected FilteredValueOrder(idx_priority), got explain={:?}",
                opt_open.explain
            );
            assert_eq!(opt_open.explain.order_pushdown.as_deref(), Some("idx_priority"));
            assert_eq!(opt_open.explain.batches_pulled, 2);
            assert_eq!(opt_open.explain.rows_scanned, 20); // 19 predicates + cursor
            assert_eq!(opt_open.resolved_ext_ids.len(), 10);

            // Reusing the cached plan with a rare literal should stay on the filter index.
            let urgent_asc = make_plan("urgent", OrderDir::Asc, 10);
            let opt_urgent = qe
                .execute_with_dbs_scoped(
                    scope,
                    ro,
                    dbs,
                    &schema,
                    &urgent_asc,
                    budgets,
                    &mut NoopReadRecorder,
                    ExecMode::Optimized,
                )
                .unwrap();
            let raw_urgent = qe
                .execute_with_dbs_scoped(
                    scope,
                    ro,
                    dbs,
                    &schema,
                    &urgent_asc,
                    budgets,
                    &mut NoopReadRecorder,
                    ExecMode::ForceUnoptimizedScan,
                )
                .unwrap();
            assert_eq!(extract_ids(&opt_urgent), extract_ids(&raw_urgent));
            assert_eq!(
                extract_ids(&opt_urgent),
                vec![EntityKey(120), EntityKey(240), EntityKey(360), EntityKey(480), EntityKey(600),]
            );
            assert!(opt_urgent.explain.plan_cache_hit, "must hit warm PlanCache");
            assert!(
                !opt_urgent.explain.pushed_filters.iter().any(|p| p.starts_with("FilteredValueOrder")),
                "rare literal must NOT use FilteredValueOrder, got explain={:?}",
                opt_urgent.explain
            );
            assert!(
                opt_urgent.explain.rows_scanned <= 10,
                "rare literal must scan only matching 5 rows, got rows_scanned={}",
                opt_urgent.explain.rows_scanned
            );

            // The descending page starts with a miss and uses all 20 postings.
            let open_desc = make_plan("open", OrderDir::Desc, 10);
            let opt_desc = qe
                .execute_with_dbs_scoped(
                    scope,
                    ro,
                    dbs,
                    &schema,
                    &open_desc,
                    budgets,
                    &mut NoopReadRecorder,
                    ExecMode::Optimized,
                )
                .unwrap();
            let raw_desc = qe
                .execute_with_dbs_scoped(
                    scope,
                    ro,
                    dbs,
                    &schema,
                    &open_desc,
                    budgets,
                    &mut NoopReadRecorder,
                    ExecMode::ForceUnoptimizedScan,
                )
                .unwrap();
            assert_eq!(extract_ids(&opt_desc), extract_ids(&raw_desc));
            assert_eq!(opt_desc.explain.batches_pulled, 2);
            assert_eq!(opt_desc.explain.rows_scanned, 21); // 20 predicates + cursor
            assert_eq!(opt_desc.resolved_ext_ids.len(), 10);
            assert!(
                opt_desc.explain.pushed_filters.iter().any(|p| p == "FilteredValueOrder(idx_priority)"),
                "descending query should also use FilteredValueOrder, got explain={:?}",
                opt_desc.explain
            );
            Ok::<(), StorageError>(())
        })
        .unwrap();
}

fn extract_ids(out: &QueryOutput) -> Vec<EntityKey> {
    match &out.result {
        QueryResult::Ids(ids) => ids.clone(),
        other => panic!("expected Ids output, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// 4. Adversarial regressions: SubDbRegistry rollback, empty/truncated trees,
//    post-replacement reconciliation, and INTEGER_KEY default delete_range
// ---------------------------------------------------------------------------

#[test]
fn subdb_registry_rollback_empty_truncate_persistence_and_post_replacement_reconcile() {
    let dir = tempdir().unwrap();
    let store = HardwoodStore::open(dir.path()).unwrap();

    // 1. Aborted write_kv creating a sub-DB with INTEGER_KEY must NOT poison SubDbRegistry.
    let aborted = store.write_kv(|tx| {
        let _h = tx.open_subdb("idx_aborted", DbFlags::INTEGER_KEY)?;
        Err::<(), StorageError>(StorageError::Corrupted("abort write".into()))
    });
    assert!(aborted.is_err());

    // After abort, `open_subdb_existing` must return None and reopening with DEFAULT flags must succeed!
    store
        .read_kv(|ro| {
            assert_eq!(ro.open_subdb_existing("idx_aborted", DbFlags::INTEGER_KEY)?, None);
            assert_eq!(ro.open_subdb_existing("idx_aborted", DbFlags::DEFAULT)?, None);
            Ok::<(), StorageError>(())
        })
        .unwrap();

    // 2. Rolled-back `with_unit` must roll back BOTH SubDbRegistry and META_TREE_MANIFEST,
    //    while committed empty sub-DB and truncated sub-DB must survive reopen!
    store
        .write_kv(|tx| {
            let unit_err: Result<(), StorageError> = tx.with_unit(|inner| {
                let _ = inner.open_subdb("idx_unit_rolled", DbFlags::INTEGER_KEY)?;
                Err(StorageError::Corrupted("rollback unit".into()))
            });
            assert!(unit_err.is_err());
            assert_eq!(tx.open_subdb_existing("idx_unit_rolled", DbFlags::INTEGER_KEY)?, None);
            // Re-creating the rolled-back name with DEFAULT flags must succeed and be tracked cleanly.
            let _ = tx.open_subdb("idx_unit_rolled", DbFlags::DEFAULT)?;

            // Empty sub-DB with 0 writes must materialize in hardwood's catalog.
            let _ = tx.open_subdb("idx_empty_ready", DbFlags::DEFAULT)?;

            // Truncated sub-DB must stay materialized (`made().is_some()`) across reopen.
            let th = tx.open_subdb("idx_truncated", DbFlags::DEFAULT)?;
            tx.put(th, b"k", b"v")?;
            tx.truncate(th)?;
            assert_eq!(tx.entries(th)?, 0);

            // Invalid INTEGER_KEY length in seek_ge / seek_exact must error cleanly without corrupting cursor.
            let int_db = tx.open_subdb("entities", DbFlags::INTEGER_KEY)?;
            tx.put(int_db, &42u64.to_ne_bytes(), b"answer")?;
            let mut cur = tx.cursor(int_db)?;
            assert_eq!(cur.first()?.map(|(_, v)| v.into_owned()), Some(b"answer".to_vec()));
            assert!(matches!(cur.seek_ge(b"short"), Err(StorageError::BadValSize { len: 5 })));
            assert!(matches!(cur.seek_exact(b"bad"), Err(StorageError::BadValSize { len: 3 })));
            // Cursor remained positioned at key 42, so `next()` returns None cleanly.
            assert_eq!(cur.next()?, None);
            Ok::<(), StorageError>(())
        })
        .unwrap();
    drop(store);

    // 3. Reopen: empty and truncated sub-DBs MUST still be found by `open_subdb_existing`!
    let reopened = HardwoodStore::open_existing(dir.path()).unwrap();
    let (pre_reset_handle, _) = reopened
        .read_kv(|ro| {
            let h = ro.open_subdb_existing("idx_empty_ready", DbFlags::DEFAULT)?.expect("empty ready exists");
            assert!(ro.open_subdb_existing("idx_truncated", DbFlags::DEFAULT)?.is_some());
            assert!(ro.open_subdb_existing("idx_unit_rolled", DbFlags::DEFAULT)?.is_some());
            assert_eq!(ro.open_subdb_existing("idx_aborted", DbFlags::DEFAULT)?, None);
            Ok::<_, StorageError>(h)
        })
        .unwrap();

    // 4. After `reset()`, dropped dynamic trees MUST return `None` from `open_subdb_existing`,
    //    pre-reset `SubDbHandle`s MUST fail closed with `InvalidSubDb`, and trees can be
    //    recreated with different `DbFlags` in the new epoch!
    reopened.reset(&[]).unwrap();
    reopened
        .read_kv(|ro| {
            assert!(matches!(ro.get(pre_reset_handle, b"any"), Err(StorageError::InvalidSubDb { .. })));
            assert!(matches!(ro.cursor(pre_reset_handle), Err(StorageError::InvalidSubDb { .. })));
            assert_eq!(ro.open_subdb_existing("idx_empty_ready", DbFlags::DEFAULT)?, None);
            assert_eq!(ro.open_subdb_existing("idx_truncated", DbFlags::DEFAULT)?, None);
            Ok::<(), StorageError>(())
        })
        .unwrap();
    reopened
        .write_kv(|tx| {
            assert!(matches!(tx.put(pre_reset_handle, b"stale", b"nope"), Err(StorageError::InvalidSubDb { .. })));
            let h = tx.open_subdb("idx_empty_ready", DbFlags::INTEGER_KEY)?;
            assert_ne!(h, pre_reset_handle, "new handle must get a fresh monotonic slot");
            tx.put(h, &7u64.to_ne_bytes(), b"seven")?;
            assert_eq!(tx.get(h, &7u64.to_ne_bytes())?.as_deref(), Some(b"seven".as_slice()));
            Ok::<(), StorageError>(())
        })
        .unwrap();
}

#[test]
fn default_kv_mut_delete_range_respects_integer_key_numeric_order_on_sim() {
    // Regression test for Slice 3 H2: default `KvMut::delete_range` on little-endian CPUs must
    // compare `u64::from_ne_bytes` numerically (never lexicographically) on `INTEGER_KEY` sub-DBs!
    let sim = SimKvStore::new(SimKvConfig::default());
    let mut tx = sim.begin_write().unwrap();
    let db = tx.open_subdb("entities", DbFlags::INTEGER_KEY).unwrap();
    for k in [1u64, 2, 100, 255, 256, 299, 300, 512, 768, 1024] {
        tx.put(db, &k.to_ne_bytes(), format!("v{k}").as_bytes()).unwrap();
    }
    // Delete [1, 256] numerically -> must delete 5 keys (1, 2, 100, 255, 256), NOT 0!
    let d1 =
        KvMut::delete_range(&mut tx, db, Bound::Included(&1u64.to_ne_bytes()), Bound::Included(&256u64.to_ne_bytes()))
            .unwrap();
    assert_eq!(d1, 5);

    // Delete [256, 300] numerically -> must delete 2 keys (299, 300) and MUST NOT touch 512 or 768!
    let d2 = KvMut::delete_range(
        &mut tx,
        db,
        Bound::Included(&256u64.to_ne_bytes()),
        Bound::Included(&300u64.to_ne_bytes()),
    )
    .unwrap();
    assert_eq!(d2, 2);

    // Invalid bound length on INTEGER_KEY returns BadValSize.
    assert!(matches!(
        KvMut::delete_range(&mut tx, db, Bound::Unbounded, Bound::Included(b"bad")),
        Err(StorageError::BadValSize { len: 3 })
    ));

    tx.commit().unwrap();
    let ro = sim.begin_read().unwrap();
    let mut remaining = Vec::new();
    let mut cur = ro.cursor(db).unwrap();
    let mut entry = cur.first().unwrap();
    while let Some((k, _)) = entry {
        remaining.push(u64::from_ne_bytes(k.as_ref().try_into().unwrap()));
        entry = cur.next().unwrap();
    }
    assert_eq!(remaining, vec![512, 768, 1024]);
}
