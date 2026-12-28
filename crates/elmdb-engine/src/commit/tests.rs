use super::*;
use crate::catalog::{RawField, RawFieldKind, RawSchema, RawType};
use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};

#[test]
fn initialization_rechecks_the_store_after_another_consumer_commits() {
    let store = SimKvStore::new(SimKvConfig::default());
    let writer_lock = WriterLock::new_in_scope(store.lock_scope_id(), ());
    assert!(open_existing_db_ro(&store).unwrap().is_none());

    let mut other = store.begin_write().unwrap();
    let db = other.open_subdb("foreign", DbFlags::DEFAULT).unwrap();
    other.put(db, b"k", b"v").unwrap();
    other.commit().unwrap();

    let before = store.last_txnid().unwrap();
    let Err(err) = finish_open_under_write_lock(&store, &writer_lock) else {
        panic!("foreign store was initialized");
    };
    assert_eq!(err.code, ErrorCode::Corrupted);
    assert_eq!(store.last_txnid().unwrap(), before);
    let ro = store.begin_read().unwrap();
    assert!(ro.open_subdb_existing("meta", DbFlags::DEFAULT).unwrap().is_none());
    assert_eq!(ro.get(db, b"k").unwrap().as_deref(), Some(&b"v"[..]));
}

#[test]
fn read_packed_row_projected_loads_selected_spilled_blob_and_returns_none_for_missing() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();

    let mut fields = BTreeMap::new();
    fields.insert("keep".into(), RawField { kind: RawFieldKind::Bytes, optional: false, nullable: false });
    fields.insert("skip".into(), RawField { kind: RawFieldKind::Bytes, optional: false, nullable: false });
    let mut types = BTreeMap::new();
    types.insert("BlobDoc".into(), RawType { fields, ..Default::default() });
    engine.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    let big_keep = vec![0xABu8; 70 * 1024];
    let big_skip = vec![0xCDu8; 70 * 1024];
    engine
        .execute_batch(&[WireOp::Create {
            type_name: "BlobDoc".into(),
            external_id: Some("b1".into()),
            fields: vec![
                ("keep".into(), CanonicalValue::Bytes(big_keep.clone())),
                ("skip".into(), CanonicalValue::Bytes(big_skip)),
            ],
        }])
        .unwrap();

    let (ro, compiled) = engine.begin_read_pinned().unwrap();
    let dbs = engine.dbs();
    let td = compiled.type_by_name("BlobDoc").unwrap();
    let keep_id = td.field_by_name("keep").unwrap().id;
    let ek = lookup_ext_id_in_txn(&ro, &dbs, "b1").unwrap().unwrap();

    assert!(read_packed_row_projected(&ro, &dbs, EntityKey(999_999), |_| true).unwrap().is_none());
    let row = read_packed_row_projected(&ro, &dbs, ek, |fid| fid == keep_id).unwrap().unwrap();
    assert_eq!(row.fields.len(), 1);
    assert_eq!(row.fields.get(&keep_id), Some(&CanonicalValue::Bytes(big_keep)));
    assert!(row.extra.is_empty());
}

#[test]
fn commit_internal_helpers_blob_unchanged_log_pruning_and_concurrent_open_write_lock() {
    // 1. `extra_maps_identical_repr` & `encode_row_with_reuse`: extra key-rename & identical_repr checks.
    let mk_row = |f1: CanonicalValue, ek: &str, ev: CanonicalValue| PackedRow {
        header: RowHeader::new(TypeId(1), 1, "r".into(), 1, 1, 1, 0),
        fields: BTreeMap::from([(FieldId(1), f1)]),
        extra: BTreeMap::from([(ek.into(), ev)]),
    };
    let r_int = mk_row(CanonicalValue::Int(5), "a", CanonicalValue::Int(5));
    let r_same = mk_row(CanonicalValue::Int(5), "a", CanonicalValue::Int(5));
    let r_flt = mk_row(CanonicalValue::Float(5.0), "a", CanonicalValue::Float(5.0));
    let r_key = mk_row(CanonicalValue::Int(5), "b", CanonicalValue::Int(5));
    assert!(extra_maps_identical_repr(&r_int.extra, &r_same.extra));
    assert!(!extra_maps_identical_repr(&r_int.extra, &r_flt.extra));
    assert!(!extra_maps_identical_repr(&r_int.extra, &r_key.extra));
    let enc_int = encode_row(&r_int).unwrap();
    let reuse_same = encode_row_with_reuse(&r_same, Some((&enc_int.row_bytes, &r_int))).unwrap();
    assert_eq!(reuse_same.row_bytes, enc_int.row_bytes);
    let reuse_flt = encode_row_with_reuse(&r_flt, Some((&enc_int.row_bytes, &r_int))).unwrap();
    assert_eq!(reuse_flt.row_bytes, encode_row(&r_flt).unwrap().row_bytes);
    assert_ne!(reuse_flt.row_bytes, enc_int.row_bytes);
    let reuse_key = encode_row_with_reuse(&r_key, Some((&enc_int.row_bytes, &r_int))).unwrap();
    assert_eq!(reuse_key.row_bytes, encode_row(&r_key).unwrap().row_bytes);
    assert_ne!(reuse_key.row_bytes, enc_int.row_bytes);

    // 2. `finish_open_under_write_lock` when `meta` already exists (concurrent opener already initialized):
    //    succeeds without committing a redundant write txn (`last_txnid` unchanged)!
    let store = SimKvStore::new(SimKvConfig::default());
    let writer_lock = WriterLock::new_in_scope(store.lock_scope_id(), ());
    let (_dbs, _, _) = finish_open_under_write_lock(&store, &writer_lock).unwrap();
    let txnid_before = store.last_txnid().unwrap();
    let (_dbs2, _schema2, _) = finish_open_under_write_lock(&store, &writer_lock).unwrap();
    assert_eq!(store.last_txnid().unwrap(), txnid_before, "concurrent open must not commit a redundant write txn");

    // 4. `validate_field_kind_with_resolver`: Timestamp-from-Int, Integer safe-range Int & Float guards, Enum membership!
    let mut no_ref = |_targets: &[TypeId], _ext: &str| -> Result<Option<EntityKey>> {
        Err(ElmdbError::new(ErrorCode::EntityNotFound, "unused"))
    };
    assert_eq!(
        validate_field_kind_with_resolver(
            &FieldKind::Timestamp,
            &CanonicalValue::Int(12_345),
            "ts",
            false,
            &mut no_ref
        )
        .unwrap(),
        CanonicalValue::Timestamp { ms: 12_345, ns: 0 }
    );
    for ok_ms in [elmdb_wire::MIN_TIMESTAMP_MS, elmdb_wire::MAX_TIMESTAMP_MS] {
        assert_eq!(
            validate_field_kind_with_resolver(
                &FieldKind::Timestamp,
                &CanonicalValue::Timestamp { ms: ok_ms, ns: 999_999_999 },
                "ts",
                false,
                &mut no_ref,
            )
            .unwrap(),
            CanonicalValue::Timestamp { ms: ok_ms, ns: 999_999_999 }
        );
        assert_eq!(
            validate_field_kind_with_resolver(
                &FieldKind::Timestamp,
                &CanonicalValue::Int(ok_ms),
                "ts",
                false,
                &mut no_ref,
            )
            .unwrap(),
            CanonicalValue::Timestamp { ms: ok_ms, ns: 0 }
        );
    }
    for bad_ts in [
        CanonicalValue::Timestamp { ms: elmdb_wire::MIN_TIMESTAMP_MS - 1, ns: 0 },
        CanonicalValue::Timestamp { ms: elmdb_wire::MAX_TIMESTAMP_MS + 1, ns: 0 },
        CanonicalValue::Timestamp { ms: 0, ns: 1_000_000_000 },
        CanonicalValue::Int(elmdb_wire::MIN_TIMESTAMP_MS - 1),
        CanonicalValue::Int(elmdb_wire::MAX_TIMESTAMP_MS + 1),
    ] {
        assert_eq!(
            validate_field_kind_with_resolver(&FieldKind::Timestamp, &bad_ts, "ts", false, &mut no_ref)
                .unwrap_err()
                .code,
            ErrorCode::ValidationFailed
        );
    }
    assert_eq!(
        validate_field_kind_with_resolver(
            &FieldKind::Integer,
            &CanonicalValue::Int(9_007_199_254_740_992),
            "i",
            false,
            &mut no_ref
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        validate_field_kind_with_resolver(
            &FieldKind::Integer,
            &CanonicalValue::Int(-9_007_199_254_740_992),
            "i",
            false,
            &mut no_ref
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        validate_field_kind_with_resolver(&FieldKind::Integer, &CanonicalValue::Float(-42.0), "i", false, &mut no_ref)
            .unwrap(),
        CanonicalValue::Int(-42)
    );
    assert_eq!(
        validate_field_kind_with_resolver(&FieldKind::Integer, &CanonicalValue::Float(1.5), "i", false, &mut no_ref)
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        validate_field_kind_with_resolver(
            &FieldKind::Integer,
            &CanonicalValue::Float(9_007_199_254_740_992.0),
            "i",
            false,
            &mut no_ref
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    assert_eq!(
        validate_field_kind_with_resolver(
            &FieldKind::Integer,
            &CanonicalValue::Float(-9_007_199_254_740_992.0),
            "i",
            false,
            &mut no_ref
        )
        .unwrap_err()
        .code,
        ErrorCode::ValidationFailed
    );
    let en = FieldKind::Enum(vec!["open".into(), "closed".into()]);
    assert_eq!(
        validate_field_kind_with_resolver(&en, &CanonicalValue::String("open".into()), "st", false, &mut no_ref)
            .unwrap(),
        CanonicalValue::String("open".into())
    );
    assert_eq!(
        validate_field_kind_with_resolver(&en, &CanonicalValue::String("other".into()), "st", false, &mut no_ref)
            .unwrap_err()
            .code,
        ErrorCode::ValidationFailed
    );
}

#[test]
fn open_existing_db_ro_maps_incompatible_subdb_flags_to_corrupted() {
    struct FlagMismatchRo<'a>(<SimKvStore as KvStore>::RoTxn<'a>);
    impl<'a> KvRead for FlagMismatchRo<'a> {
        type Cursor<'c>
            = <<SimKvStore as KvStore>::RoTxn<'a> as KvRead>::Cursor<'c>
        where
            Self: 'c;
        fn get(
            &self,
            db: SubDbHandle,
            key: &[u8],
        ) -> std::result::Result<Option<std::borrow::Cow<'_, [u8]>>, StorageError> {
            self.0.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.0.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.0.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.0.txnid()
        }
        fn open_subdb_existing(
            &self,
            _name: &str,
            _flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            Err(StorageError::InvalidState("flag mismatch".into()))
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.0.is_integer_key(db)
        }
    }
    struct FlagMismatchStore(SimKvStore);
    impl KvStore for FlagMismatchStore {
        type RoTxn<'a> = FlagMismatchRo<'a>;
        type DirectRoTxn<'a> = FlagMismatchRo<'a>;
        type RwTxn = <SimKvStore as KvStore>::RwTxn;
        fn begin_read(&self) -> std::result::Result<Self::RoTxn<'_>, StorageError> {
            Ok(FlagMismatchRo(self.0.begin_read()?))
        }
        fn with_read<R, E, F>(&self, f: F) -> std::result::Result<R, E>
        where
            E: From<StorageError>,
            F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> std::result::Result<R, E>,
        {
            let ro = self.begin_read()?;
            f(&ro)
        }
        fn staging_lease(&self) -> std::result::Result<impl Sized + '_, StorageError> {
            self.0.staging_lease()
        }
        fn try_staging_reclaim(&self) -> std::result::Result<Option<impl Sized + '_>, StorageError> {
            self.0.try_staging_reclaim()
        }
        fn begin_write(&self) -> std::result::Result<Self::RwTxn, StorageError> {
            self.0.begin_write()
        }
        fn sync(&self) -> std::result::Result<(), StorageError> {
            self.0.sync()
        }
        fn lock_scope_id(&self) -> LockScopeId {
            self.0.lock_scope_id()
        }
        fn last_txnid(&self) -> std::result::Result<u64, StorageError> {
            self.0.last_txnid()
        }
        fn page_size(&self) -> usize {
            self.0.page_size()
        }
        fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> std::result::Result<bool, StorageError> {
            self.0.has_user_trees(&ro.0)
        }
    }

    let seed_store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(seed_store.clone(), SimClock::new(1_000)).unwrap();
    drop(eng);

    let err = match Engine::open_with_options(
        FlagMismatchStore(seed_store),
        SimClock::new(1_000),
        Arc::new(NoopProjectionSink),
        true,
    ) {
        Ok(_) => panic!("expected Corrupted for mismatched system sub-DB flags"),
        Err(e) => e,
    };
    assert_eq!(err.code, ErrorCode::Corrupted);
}

#[test]
fn check_primary_integrity_detects_all_table_corruptions() {
    use crate::catalog::{Cardinality, OnDeletePolicy, RawEndpoint, RawRelation};
    use elmdb_wire::{EntityTarget, WireOp};

    let make_clean_engine = || {
        let store = SimKvStore::new(SimKvConfig::default());
        let eng = Engine::open(store, SimClock::new(1_700_000_000_000)).unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("big".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
        fields.insert(
            "parent".into(),
            RawField {
                kind: RawFieldKind::Ref { to: vec!["Doc".into()], on_delete: OnDeletePolicy::AllowDangling },
                optional: true,
                nullable: true,
            },
        );
        let mut types = BTreeMap::new();
        types.insert("Doc".into(), RawType { fields, indexes: BTreeMap::new(), ..Default::default() });
        let mut relations = BTreeMap::new();
        relations.insert(
            "links".into(),
            RawRelation {
                cardinality: Cardinality::ManyToMany,
                acyclic: false,
                weighted: true,
                endpoints: vec![RawEndpoint { source: "Doc".into(), target: "Doc".into() }],
                declared_by: None,
            },
        );
        eng.set_schema(&RawSchema { types, relations }).unwrap();
        eng.execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("a".into()),
                fields: vec![("big".into(), CanonicalValue::String("Z".repeat(5000)))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("b".into()),
                fields: vec![("parent".into(), CanonicalValue::String("a".into()))],
            },
            WireOp::Link {
                source: EntityTarget::ExternalId("a".into()),
                rel_kind: "links".into(),
                target: EntityTarget::ExternalId("b".into()),
                weight: Some(2.5f64.to_bits()),
                info: None,
            },
        ])
        .unwrap();
        eng
    };

    type MutateFn<'a> = &'a dyn Fn(&mut <SimKvStore as KvStore>::RwTxn, &CompiledSchema, &SystemDbs);
    let check_with = |mutate: MutateFn<'_>, max_m: usize| -> Vec<String> {
        let eng = make_clean_engine();
        {
            let (ro, sc) = eng.begin_read_pinned().unwrap();
            assert!(check_primary_integrity(&ro, &sc, &eng.dbs(), 16).unwrap().is_empty());
        }
        eng.run_maintenance_write(|txn, sc, dbs| {
            mutate(txn, sc, dbs);
            Ok(())
        })
        .unwrap();
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        check_primary_integrity(&ro, &sc, &eng.dbs(), max_m).unwrap()
    };

    // Step 1: `ext_id` corruptions
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.ext_id, &[0xFF, 0xFE], &1u64.to_le_bytes()).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("non-UTF8"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.ext_id, b"badlen", &[1, 2, 3]).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("invalid value len"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.ext_id, b"ghost", &999u64.to_le_bytes()).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("missing entity"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.ext_id, b"alias_a", &1u64.to_le_bytes()).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("header ext_id"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.entities, &EntityKey(1).to_ne_bytes(), b"bad").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("corrupt entity"))
    );

    // Step 2: `entities` corruptions
    assert!(
        check_with(
            &|t, _, d| {
                let mut row = read_packed_row(t, d, EntityKey(2)).unwrap().unwrap();
                row.header.type_id = TypeId(99);
                let enc = encode_row(&row).unwrap();
                t.put(d.entities, &EntityKey(2).to_ne_bytes(), &enc.row_bytes).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("unknown type_id"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.del(d.ext_id, b"a").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("missing/mismatched in ext_id"))
    );
    // ext_id value with len == 8 pointing to a DIFFERENT EntityKey (kills `&& -> ||` and `-> true` at line 4750),
    // and ext_id value with len != 8 (verifies length check prevents panic).
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.ext_id, b"a", &2u64.to_le_bytes()).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("missing/mismatched in ext_id"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.ext_id, b"a", b"bad").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("missing/mismatched in ext_id"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.del(d.adj, &type_membership_key(TypeId(1), EntityKey(1), false)).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("missing from type_list"))
    );
    assert!(
        check_with(
            &|t, sc, d| {
                let p_fid = sc.type_by_name("Doc").unwrap().field_by_name("parent").unwrap().id;
                t.del(d.adj, &ref_in_key(EntityKey(1), EntityKey(2), p_fid)).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("missing from ref_in"))
    );

    // Step 3: `blobs` corruptions
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.blobs, &[1, 2], b"x").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("primary(blobs): invalid key len"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.blobs, &blob_key(EntityKey(99), FieldId(1)), b"x").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("orphan blob"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.blobs, &blob_key(EntityKey(2), FieldId(99)), b"x").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("unreferenced blob"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.entities, &EntityKey(1).to_ne_bytes(), b"bad").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("owner entity"))
    );

    // Step 4: `relations` corruptions
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.relations, &RelKey(1).to_ne_bytes(), b"bad").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("corrupt edge"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                let mut e =
                    PackedEdge::decode(RelKey(1), &t.get(d.relations, &RelKey(1).to_ne_bytes()).unwrap().unwrap())
                        .unwrap();
                e.kind = RelKindId(99);
                e.src = EntityKey(88);
                e.dst = EntityKey(89);
                t.put(d.relations, &RelKey(1).to_ne_bytes(), &e.encode()).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("unknown kind") || m.contains("missing src"))
    );
    // Of the three mismatches that this makes at once, no more are returned than were asked for.
    let move_edge: MutateFn<'_> = &|t, _, d| {
        let key = RelKey(1).to_ne_bytes();
        let mut e = PackedEdge::decode(RelKey(1), &t.get(d.relations, &key).unwrap().unwrap()).unwrap();
        (e.src, e.dst) = (EntityKey(88), EntityKey(89));
        t.put(d.relations, &key, &e.encode()).unwrap();
    };
    assert!(check_with(move_edge, 16).len() > 2);
    for most in 1..=2 {
        assert_eq!(check_with(move_edge, most).len(), most);
    }
    assert!(
        check_with(
            &|t, _, d| {
                t.del(d.adj, &adj_key(TAG_ADJ_OUT, EntityKey(1), RelKindId(1), RelKey(1))).unwrap();
                t.del(d.adj, &adj_key(TAG_ADJ_IN, EntityKey(2), RelKindId(1), RelKey(1))).unwrap();
                t.del(d.adj, &adj_by_kind_key(RelKindId(1), RelKey(1))).unwrap();
            },
            16
        )
        .len()
            >= 3
    );

    // Step 5: `adj` reverse orphan / corrupt / mismatch / unknown-tag checks
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &[TAG_ADJ_OUT, 1, 2], b"x").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("corrupt adj_out/in"))
    );
    // Valid 19-byte key with short value (kills `k.len() != 19 || v.len() != 16 -> &&` at line 4867).
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &adj_key(TAG_ADJ_IN, EntityKey(2), RelKindId(1), RelKey(1)), b"x").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("corrupt adj_out/in"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &adj_key(TAG_ADJ_OUT, EntityKey(1), RelKindId(1), RelKey(99)), &[0u8; 16]).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("orphan adj entry"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &adj_key(TAG_ADJ_IN, EntityKey(2), RelKindId(1), RelKey(1)), &[0xFFu8; 16]).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("adj entry mismatches rel"))
    );
    // Same kind and same `(node, peer)` pair, differing ONLY in weight (kills outer `|| -> &&`).
    assert!(
        check_with(
            &|t, _, d| {
                let mut val = [0u8; 16];
                val[0..8].copy_from_slice(&EntityKey(1).to_be_bytes());
                val[8..16].copy_from_slice(&9.5f64.to_bits().to_le_bytes());
                t.put(d.adj, &adj_key(TAG_ADJ_IN, EntityKey(2), RelKindId(1), RelKey(1)), &val).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("adj entry mismatches rel"))
    );
    // Same kind and same weight, differing ONLY in `peer` (kills `edge.kind != kind || expected_pair != ... -> &&` at 4885).
    assert!(
        check_with(
            &|t, _, d| {
                let orig = t
                    .get(d.adj, &adj_key(TAG_ADJ_IN, EntityKey(2), RelKindId(1), RelKey(1)))
                    .unwrap()
                    .unwrap()
                    .to_vec();
                let mut val = orig;
                val[0..8].copy_from_slice(&EntityKey(99).to_be_bytes());
                t.put(d.adj, &adj_key(TAG_ADJ_IN, EntityKey(2), RelKindId(1), RelKey(1)), &val).unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("adj entry mismatches rel"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &[TAG_ADJ_BY_KIND, 1], b"").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("corrupt adj_by_kind"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &adj_by_kind_key(RelKindId(1), RelKey(99)), b"").unwrap();
                t.put(d.adj, &adj_by_kind_key(RelKindId(2), RelKey(1)), b"").unwrap();
            },
            16
        )
        .len()
            >= 2
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &[TAG_REF_IN, 1], b"").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("corrupt ref_in"))
    );
    assert!(
        check_with(
            &|t, sc, d| {
                let p_fid = sc.type_by_name("Doc").unwrap().field_by_name("parent").unwrap().id;
                t.put(d.adj, &ref_in_key(EntityKey(2), EntityKey(2), p_fid), b"").unwrap(); // stale
                t.put(d.adj, &ref_in_key(EntityKey(1), EntityKey(99), p_fid), b"").unwrap(); // orphan
            },
            16
        )
        .len()
            >= 2
    );
    assert!(
        check_with(
            &|t, _, d| {
                // Corrupt entity 2 so `TAG_REF_IN` referrer lookup fails with Err(Corrupted) and records mismatch!
                t.put(d.entities, &EntityKey(2).to_ne_bytes(), b"bad").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("corrupt referrer row"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &[TAG_TYPE_LIVE, 1], b"").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("corrupt type_list"))
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &type_membership_key(TypeId(1), EntityKey(99), false), b"").unwrap();
                t.put(d.adj, &type_membership_key(TypeId(2), EntityKey(1), false), b"").unwrap();
            },
            16
        )
        .len()
            >= 2
    );
    // Bijection: live entity also placed in `TAG_TYPE_TRASHED` must be flagged by both forward and reverse checks.
    let dup_mismatches = check_with(
        &|t, _, d| {
            t.put(d.adj, &type_membership_key(TypeId(1), EntityKey(1), true), b"").unwrap();
        },
        16,
    );
    assert!(
        dup_mismatches.iter().any(|m| m.contains("opposite type_list")),
        "expected forward opposite-type_list mismatch, got {dup_mismatches:?}"
    );
    assert!(
        dup_mismatches.iter().any(|m| m.contains("primary(adj): type_list mismatch")),
        "expected reverse type_list mismatch, got {dup_mismatches:?}"
    );
    assert!(
        check_with(
            &|t, _, d| {
                t.put(d.adj, &[0xFE, 1, 2], b"").unwrap();
            },
            16
        )
        .iter()
        .any(|m| m.contains("unknown tag"))
    );

    // `max_mismatches` cap honored cleanly even when ONE entity triggers TWO `push` calls in the
    // same loop iteration before the loop's `>= max_mismatches` check (kills `< -> <=` at line 4681)!
    let capped = check_with(
        &|t, _, d| {
            t.del(d.ext_id, b"a").unwrap();
            t.del(d.adj, &type_membership_key(TypeId(1), EntityKey(1), false)).unwrap();
        },
        1,
    );
    assert_eq!(capped.len(), 1);
}

#[test]
fn stack4_hook_type_mask_unions_and_tracks_unregistration() {
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open_with_options(store, SimClock::default(), Arc::new(NoopProjectionSink), false).unwrap();
    assert!(eng.hook_type_mask().is_empty());
    let mut m1 = TypeMask::empty();
    m1.insert(TypeId(1));
    let mut m2 = TypeMask::empty();
    m2.insert(TypeId(2));
    let h1 = eng.register_before_commit(BeforeCommitHook { wants: m1, callback: Arc::new(|_| Ok(())) });
    let h2 = eng.register_before_commit(BeforeCommitHook { wants: m2, callback: Arc::new(|_| Ok(())) });
    let combined = eng.hook_type_mask();
    assert!(combined.contains(TypeId(1)));
    assert!(combined.contains(TypeId(2)));
    assert!(!combined.contains(TypeId(3)));
    assert!(eng.unregister_before_commit(h1));
    let after = eng.hook_type_mask();
    assert!(!after.contains(TypeId(1)));
    assert!(after.contains(TypeId(2)));
    assert!(eng.unregister_before_commit(h2));
    assert!(eng.hook_type_mask().is_empty());
}

// A physical restore publishes its catalog with the generation in a single write.
fn publish_replacement(
    engine: &Engine<SimKvStore, SimClock>,
    generation: u64,
    dataset: [u8; 16],
    catalog: Option<&elmdb_storage::hook_catalog::HookCatalog>,
) {
    let mut txn = engine.store().begin_write().unwrap();
    let meta = engine.dbs().meta;
    txn.put(meta, b"replacement_epoch", &generation.to_be_bytes()).unwrap();
    txn.put(meta, b"dataset_id", &dataset).unwrap();
    let key = elmdb_storage::hook_catalog::META_HOOK_CATALOG;
    if let Some(catalog) = catalog {
        txn.put(meta, key, &serde_json::to_vec(catalog).unwrap()).unwrap();
    } else {
        txn.del(meta, key).unwrap();
    }
    txn.commit().unwrap();
}

#[test]
fn only_typed_hooks_need_an_unbroken_catalog_history() {
    let engine = Engine::open(SimKvStore::default(), SimClock::default()).unwrap();
    let dataset = engine.schema().dataset_id;
    let register = |wants| engine.register_before_commit(BeforeCommitHook { wants, callback: Arc::new(|_| Ok(())) });
    register(TypeMask::all());
    register(TypeMask::empty());
    let first = elmdb_storage::hook_catalog::HookCatalog::default().replace(1, BTreeMap::new());
    publish_replacement(&engine, 1, dataset, Some(&first));
    engine.validate_hook_adoption(1, true).unwrap();
    let current = Engine::open(engine.store().clone(), SimClock::default()).unwrap();
    // Clear advances the physical generation without replacing the catalog.
    publish_replacement(&engine, 2, dataset, Some(&first));
    current.validate_hook_adoption(2, true).unwrap();

    let second = first.replace(3, BTreeMap::new());
    publish_replacement(&engine, 3, dataset, Some(&second));
    current.validate_hook_adoption(3, true).unwrap();
    engine.validate_hook_adoption(2, true).unwrap(); // stale target
    engine.validate_hook_adoption(3, false).unwrap(); // wildcard and empty filters
    assert_eq!(engine.validate_hook_adoption(3, true).unwrap_err().code, ErrorCode::DataReplaced);
    let mut wants = TypeMask::empty();
    wants.insert(TypeId(1));
    register(wants);
    assert_eq!(engine.validate_hook_adoption(3, false).unwrap_err().code, ErrorCode::DataReplaced);

    // A clear without a catalog is recognizable only with the same dataset and no previous catalog.
    publish_replacement(&engine, 4, dataset, None);
    engine.validate_hook_adoption(4, false).unwrap();
    assert_eq!(current.validate_hook_adoption(4, true).unwrap_err().code, ErrorCode::DataReplaced);
    publish_replacement(&engine, 5, dataset.map(|b| !b), None);
    assert_eq!(engine.validate_hook_adoption(5, false).unwrap_err().code, ErrorCode::DataReplaced);
}

#[test]
fn dormant_filter_follows_the_first_owner_after_sibling_renames() {
    let schema = |name: &str| RawSchema {
        types: BTreeMap::from([(name.to_owned(), RawType::default())]),
        relations: BTreeMap::new(),
    };
    let engine = Engine::open(SimKvStore::default(), SimClock::default()).unwrap();
    let (before, _) = engine.set_schema(&schema("Doc")).unwrap();
    let old = before.type_by_name("Doc").unwrap().id;
    let mut wants = TypeMask::empty();
    wants.insert(old);
    let mut dormant = HookFilter::new(wants.clone());
    // Restore a different catalog with the same dataset ID and a reused physical type ID.
    engine.rename_type("Doc", "Other", false).unwrap();
    let catalog =
        elmdb_storage::hook_catalog::HookCatalog::default().replace(1, BTreeMap::from([(old.0, "Doc".into())]));
    publish_replacement(&engine, 1, before.dataset_id, Some(&catalog));
    let sibling = Engine::open(engine.store().clone(), SimClock::default()).unwrap();
    let gap = sibling.schema();
    dormant.rebind(&before, &gap);
    assert!(dormant.resolve(&gap).is_empty());
    assert!(dormant.requires_catalog());

    let (returning, _) = sibling.declare_schema(&schema("Doc")).unwrap();
    let first = returning.type_by_name("Doc").unwrap().id;
    sibling.rename_type("Doc", "First", false).unwrap();
    sibling.declare_schema(&schema("Doc")).unwrap();
    sibling.rename_type("Doc", "Second", false).unwrap();
    let latest = Engine::open(engine.store().clone(), SimClock::default()).unwrap().schema();
    let mut expected = TypeMask::empty();
    expected.insert(first);
    // Neither owner was observed until after both renames had committed.
    let mut direct = HookFilter::new(wants);
    direct.rebind(&before, &latest);
    assert_eq!(direct.resolve(&latest), &expected);
    let names = latest.types.iter().map(|ty| (ty.id.0, ty.name.clone())).collect();
    let second = latest.hook_catalog.as_deref().unwrap().clone().replace(2, names);
    publish_replacement(&engine, 2, before.dataset_id, Some(&second));
    let after = Engine::open(engine.store().clone(), SimClock::default()).unwrap().schema();
    dormant.rebind(&gap, &after);
    assert_eq!(dormant.resolve(&after), &expected);
}

#[test]
fn engine_history_hook_rebinds_after_a_gap_and_tracks_a_rename() {
    let open = || Engine::open(SimKvStore::default(), SimClock::default()).unwrap();
    let schema = |name: &str| RawSchema {
        types: BTreeMap::from([(name.to_owned(), RawType::default())]),
        relations: BTreeMap::new(),
    };
    for local_declaration in [true, false] {
        let old = open();
        let (original, _) = old.set_schema(&schema("Doc")).unwrap();
        let mut wants = TypeMask::empty();
        wants.insert(original.type_by_name("Doc").unwrap().id);
        let id = old.register_before_commit(BeforeCommitHook {
            wants: wants.clone(),
            callback: Arc::new(|ctx| ctx.next_counter("calls").map(|_| ())),
        });

        let next = Arc::new(open());
        let (replacement, _) = next.set_schema(&schema("Other")).unwrap();
        assert!(wants.contains(replacement.type_by_name("Other").unwrap().id));
        next.take_hooks_from(&old);
        assert!(!old.has_any_hooks());
        assert!(!next.has_matching_hooks(&wants));
        // Neither handle dispatches any hooks between declaration and rename.
        let sibling = Arc::new(Engine::open(next.store().clone(), SimClock::default()).unwrap());
        let (declarer, renamer) = if local_declaration { (&next, &sibling) } else { (&sibling, &next) };
        let (declared, _) = declarer.declare_schema(&schema("Doc")).unwrap();
        let mut restored = TypeMask::empty();
        restored.insert(declared.type_by_name("Doc").unwrap().id);
        renamer.rename_type("Doc", "Renamed", false).unwrap();

        let mut ctx = next.begin_owned_txn().unwrap();
        ctx.exec(&WireOp::Create { type_name: "Renamed".into(), external_id: Some("d".into()), fields: vec![] })
            .unwrap();
        let round = ctx.take_hook_round().unwrap().unwrap();
        ctx.run_rust_hooks_for_round(&round.touched_types).unwrap();
        ctx.finish_hook_round().unwrap();
        ctx.finish_and_commit(false).unwrap();
        assert_eq!(next.get_counter("calls").unwrap(), 1);
        assert!(next.has_matching_hooks(&restored));
        assert_eq!(next.hook_type_mask(), restored);
        assert!(next.unregister_before_commit(id));
    }
}

#[test]
fn engine_history_nested_flush_and_unset_restore_the_first_spilled_value() {
    let eng = Arc::new(Engine::open(SimKvStore::default(), SimClock::default()).unwrap());
    let raw = serde_json::from_value(serde_json::json!({"types":{"Doc":{"fields":{
        "body":{"type":"string","optional":true},"other":{"type":"string"},"n":{"type":"integer"}
    }}}}))
    .unwrap();
    let (schema, _) = eng.set_schema(&raw).unwrap();
    let body = schema.type_by_name("Doc").unwrap().field_by_name("body").unwrap().id;
    let spill = |s: &str| CanonicalValue::String(s.repeat(INLINE_BLOB_THRESHOLD + 1));
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d".into()),
        fields: vec![("body".into(), spill("a")), ("other".into(), spill("x")), ("n".into(), CanonicalValue::Int(0))],
    }])
    .unwrap();
    let target = EntityTarget::ExternalId("d".into());
    let patch = |name: &str, value| WireOp::Patch { target: target.clone(), fields: vec![(name.into(), value)] };
    let mut ctx = eng.begin_owned_txn().unwrap();
    ctx.exec_batch(&[patch("body", spill("b"))]).unwrap();

    // A released child consumed the outer pending batch and started a hook round.
    let parent = ctx.push_savepoint().unwrap();
    let child = ctx.push_savepoint().unwrap();
    assert!(ctx.take_hook_round().unwrap().is_some());
    ctx.commit_savepoint(child).unwrap();
    ctx.abort_savepoint(parent);
    assert!(ctx.entity_deltas().is_empty());
    ctx.flush_projections().unwrap();
    assert_eq!(ctx.entity_deltas()[0].after.as_ref().unwrap().fields[&body], spill("b"));

    ctx.exec(&patch("n", CanonicalValue::Int(1))).unwrap();
    let parent = ctx.push_savepoint().unwrap();
    ctx.exec(&WireOp::Unset { target: target.clone(), fields: vec!["body".into()] }).unwrap();
    assert!(!ctx.entity_deltas()[0].after.as_ref().unwrap().fields.contains_key(&body));
    ctx.exec(&patch("body", spill("c"))).unwrap();
    ctx.abort_savepoint(parent);
    let round = ctx.take_hook_round().unwrap().unwrap();
    assert_eq!(round.entity_deltas[0].after.as_ref().unwrap().fields[&body], spill("b"));
    ctx.finish_hook_round().unwrap();
    let (_, _, summary) = ctx.finish_and_commit(true).unwrap().unwrap();
    let delta = &summary.unwrap().entity_deltas[0];
    assert_eq!(delta.before.as_ref().unwrap().fields[&body], spill("a"));
    assert_eq!(delta.after.as_ref().unwrap().fields[&body], spill("b"));
    assert_eq!(eng.get_field("d", "body").unwrap(), Some(spill("b")));
}

#[test]
fn visit_adj_raw_reads_inline_payload_dedups_kinds_and_rejects_corrupt_value() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let dbs = SystemDbs::open_or_create(&mut txn).unwrap();
    let mut val = [0u8; 16];
    val[0..8].copy_from_slice(&EntityKey(20).to_be_bytes());
    val[8..16].copy_from_slice(&2.5f64.to_bits().to_le_bytes());
    txn.put(dbs.adj, &adj_key(TAG_ADJ_OUT, EntityKey(10), RelKindId(3), RelKey(1)), &val).unwrap();
    val[0..8].copy_from_slice(&EntityKey(10).to_be_bytes());
    txn.put(dbs.adj, &adj_key(TAG_ADJ_IN, EntityKey(20), RelKindId(3), RelKey(1)), &val).unwrap();
    txn.commit().unwrap();

    // Intentional behaviour change from the previous relations-lookup scan:
    // `scan_adj_*_raw` reads peer and weight directly from the 16-byte `adj` payload without
    // looking up `dbs.relations`, so an `adj` entry with no relation row is still yielded
    // (integrity `check()` forbids dangling `adj` entries in any valid database).
    let ro = store.begin_read().unwrap();
    assert_eq!(scan_adj_out_raw(&ro, &dbs, EntityKey(10), &[]).unwrap(), vec![(EntityKey(20), 2.5, RelKindId(3))]);
    assert_eq!(
        scan_adj_out_raw(&ro, &dbs, EntityKey(10), &[RelKindId(3), RelKindId(3)]).unwrap(),
        vec![(EntityKey(20), 2.5, RelKindId(3))]
    );
    assert_eq!(scan_adj_in_raw(&ro, &dbs, EntityKey(20), &[]).unwrap(), vec![(EntityKey(10), 2.5, RelKindId(3))]);
    assert_eq!(
        scan_adj_in_raw(&ro, &dbs, EntityKey(20), &[RelKindId(3), RelKindId(3)]).unwrap(),
        vec![(EntityKey(10), 2.5, RelKindId(3))]
    );
    drop(ro);

    // Corrupt adj value length -> fail closed with Corrupted on both empty-kinds and filtered scans.
    let mut txn = store.begin_write().unwrap();
    txn.put(dbs.adj, &adj_key(TAG_ADJ_OUT, EntityKey(10), RelKindId(3), RelKey(1)), &[1, 2, 3]).unwrap();
    txn.commit().unwrap();
    let ro = store.begin_read().unwrap();
    assert_eq!(scan_adj_out_raw(&ro, &dbs, EntityKey(10), &[]).unwrap_err().code, ErrorCode::Corrupted);
    assert_eq!(scan_adj_out_raw(&ro, &dbs, EntityKey(10), &[RelKindId(3)]).unwrap_err().code, ErrorCode::Corrupted);
}

#[test]
fn restore_archived_type_fields_set_null_sibling_ref_and_multi_field_tightening() {
    use crate::catalog::{RawField, RawFieldKind, RawType};
    use elmdb_sim::SimClock;
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();

    let mk_str = |optional: bool| RawField { kind: RawFieldKind::String, optional, nullable: false };
    let mut s1 = RawSchema::default();
    s1.types.insert(
        "Target".into(),
        RawType { fields: BTreeMap::from([("name".into(), mk_str(false))]), ..Default::default() },
    );
    s1.types.insert(
        "Holder".into(),
        RawType {
            fields: BTreeMap::from([
                (
                    "r1".into(),
                    RawField {
                        kind: RawFieldKind::Ref { to: vec!["Target".into()], on_delete: OnDeletePolicy::SetNull },
                        optional: true,
                        nullable: true,
                    },
                ),
                (
                    "r2".into(),
                    RawField {
                        kind: RawFieldKind::Ref { to: vec!["Target".into()], on_delete: OnDeletePolicy::SetNull },
                        optional: true,
                        nullable: true,
                    },
                ),
                ("opt_a".into(), mk_str(true)),
                ("opt_b".into(), mk_str(true)),
            ]),
            ..Default::default()
        },
    );
    s1.types
        .insert("ArchA".into(), RawType { fields: BTreeMap::from([("f".into(), mk_str(true))]), ..Default::default() });
    s1.types
        .insert("ArchB".into(), RawType { fields: BTreeMap::from([("f".into(), mk_str(true))]), ..Default::default() });
    eng.set_schema(&s1).unwrap();

    // Create two Targets and a Holder referencing both (`r1 -> t1`, `r2 -> t2`).
    // Destroying `t1` with SetNull must clear ONLY `r1` and preserve `r2 -> t2`.
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Target".into(),
            external_id: Some("t1".into()),
            fields: vec![("name".into(), CanonicalValue::String("one".into()))],
        },
        WireOp::Create {
            type_name: "Target".into(),
            external_id: Some("t2".into()),
            fields: vec![("name".into(), CanonicalValue::String("two".into()))],
        },
        WireOp::Create {
            type_name: "Holder".into(),
            external_id: Some("h1".into()),
            fields: vec![
                ("r1".into(), CanonicalValue::String("t1".into())),
                ("r2".into(), CanonicalValue::String("t2".into())),
                ("opt_a".into(), CanonicalValue::String("present".into())),
            ],
        },
    ])
    .unwrap();
    // Insert a defensive stale `ref_in(t1, h1, r2)` entry so Pass 2 visits `r2` (which actually
    // references `t2`, not `t1`) and must preserve `r2` via the `*k == target.0` guard.
    {
        let t1_key = eng.get_row("t1").unwrap().unwrap().key;
        let h1_key = eng.get_row("h1").unwrap().unwrap().key;
        let r2_fid = eng.schema().type_by_name("Holder").unwrap().field_by_name("r2").unwrap().id;
        let mut w = eng.store.begin_write().unwrap();
        w.put(eng.dbs.adj, &ref_in_key(t1_key, h1_key, r2_fid), &[]).unwrap();
        w.commit().unwrap();
    }
    eng.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("t1".into()) }]).unwrap();
    let h1 = eng.get_row("h1").unwrap().unwrap();
    assert_eq!(h1.fields.get("r1"), Some(&CanonicalValue::Null));
    assert_eq!(h1.fields.get("r2"), Some(&CanonicalValue::String("t2".into())), "sibling ref must stay intact");

    // Archive both ArchA and ArchB, then restore archived flag ONLY on ArchB.f (kills `== -> !=` on archived type name).
    let mut s2 = s1.clone();
    s2.types.remove("ArchA");
    s2.types.remove("ArchB");
    eng.set_schema(&s2).unwrap();
    eng.restore_loaded_retired_fields(&[], &[], &[("ArchB".into(), "f".into())]).unwrap();
    let sc = eng.schema();
    assert!(!sc.type_by_name_any("ArchA").unwrap().fields()[0].archived);
    assert!(sc.type_by_name_any("ArchB").unwrap().fields()[0].archived);

    // Tighten `opt_a` to required while leaving `opt_b` optional: `h1` has `opt_a` so tightening succeeds,
    // whereas tightening `opt_b` (missing on `h1`) fails validation (kills `f.id == nf.id` `== -> !=`).
    let mut s3 = s2.clone();
    s3.types.get_mut("Holder").unwrap().fields.get_mut("opt_a").unwrap().optional = false;
    eng.set_schema(&s3).unwrap();
    let mut s4 = s3.clone();
    s4.types.get_mut("Holder").unwrap().fields.get_mut("opt_b").unwrap().optional = false;
    assert_eq!(eng.set_schema(&s4).unwrap_err().code, ErrorCode::ValidationFailed);
}

#[test]
fn visit_adj_raw_prefix_bounds() {
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_700_000_000_000)).unwrap();
    let dbs = eng.dbs();

    // `visit_adj_raw_with_cursor` boundaries across tags, nodes, and rel kinds (both empty and filtered).
    {
        let mut w = eng.store.begin_write().unwrap();
        let put_adj = |w: &mut <SimKvStore as KvStore>::RwTxn, tag: u8, node: u64, kind: u16, rel: u64, peer: u64| {
            let mut k = [0u8; 19];
            k[0] = tag;
            k[1..9].copy_from_slice(&node.to_be_bytes());
            k[9..11].copy_from_slice(&kind.to_be_bytes());
            k[11..19].copy_from_slice(&rel.to_be_bytes());
            let mut v = [0u8; 16];
            v[0..8].copy_from_slice(&peer.to_be_bytes());
            v[8..16].copy_from_slice(&1.5f64.to_le_bytes());
            w.put(dbs.adj, &k, &v).unwrap();
        };
        put_adj(&mut w, TAG_ADJ_OUT, 1, 1, 10, 100);
        put_adj(&mut w, TAG_ADJ_OUT, 1, 2, 11, 101);
        put_adj(&mut w, TAG_ADJ_OUT, 2, 1, 12, 102);
        put_adj(&mut w, TAG_ADJ_OUT, 3, 1, 14, 104);
        put_adj(&mut w, TAG_ADJ_IN, 3, 1, 15, 105);
        put_adj(&mut w, TAG_ADJ_IN, 4, 1, 16, 106);
        // Short key immediately after (TAG_ADJ_OUT, 1, 2) with matching tag/node/kind so ONLY `k.len() != 19` triggers.
        let mut short_k = [0u8; 12];
        short_k[0] = TAG_ADJ_OUT;
        short_k[1..9].copy_from_slice(&1u64.to_be_bytes());
        short_k[9..11].copy_from_slice(&2u16.to_be_bytes());
        short_k[11] = 0xFF;
        w.put(dbs.adj, &short_k, &[0u8; 16]).unwrap();
        w.commit().unwrap();
    }
    let ro = eng.store.begin_read().unwrap();
    let all_n1 = scan_adj_out_raw(&ro, &dbs, EntityKey(1), &[]).unwrap();
    assert_eq!(all_n1.len(), 2);
    assert_eq!(all_n1[0].0, EntityKey(100));
    assert_eq!(all_n1[1].0, EntityKey(101));
    let k1_n1 = scan_adj_out_raw(&ro, &dbs, EntityKey(1), &[RelKindId(1)]).unwrap();
    assert_eq!(k1_n1.len(), 1);
    assert_eq!(k1_n1[0].0, EntityKey(100));
    let k2_n1 = scan_adj_out_raw(&ro, &dbs, EntityKey(1), &[RelKindId(2)]).unwrap();
    assert_eq!(k2_n1.len(), 1);
    assert_eq!(k2_n1[0].0, EntityKey(101));
    let in_n3 = scan_adj_in_raw(&ro, &dbs, EntityKey(3), &[RelKindId(1)]).unwrap();
    assert_eq!(in_n3.len(), 1);
    assert_eq!(in_n3[0].0, EntityKey(105));
    // Node 2 -> Node 3 (only `node !=` differs) and Node 3 -> TAG_ADJ_IN Node 3 (only `k[0] != tag` differs).
    let all_n2 = scan_adj_out_raw(&ro, &dbs, EntityKey(2), &[]).unwrap();
    assert_eq!(all_n2.len(), 1);
    assert_eq!(all_n2[0].0, EntityKey(102));
    let k1_n2 = scan_adj_out_raw(&ro, &dbs, EntityKey(2), &[RelKindId(1)]).unwrap();
    assert_eq!(k1_n2.len(), 1);
    assert_eq!(k1_n2[0].0, EntityKey(102));
    let all_n3 = scan_adj_out_raw(&ro, &dbs, EntityKey(3), &[]).unwrap();
    assert_eq!(all_n3.len(), 1);
    assert_eq!(all_n3[0].0, EntityKey(104));
    let k1_n3 = scan_adj_out_raw(&ro, &dbs, EntityKey(3), &[RelKindId(1)]).unwrap();
    assert_eq!(k1_n3.len(), 1);
    assert_eq!(k1_n3[0].0, EntityKey(104));
    drop(ro);

    // 3. `swap_index_tree_chunked` with `chunk_size == 0` must take the single-txn
    //    `swap_index_tree` path (1 commit, not multiple chunk commits).
    let raw_schema: RawSchema = serde_json::from_value(serde_json::json!({
        "types": {
            "Doc": {
                "fields": { "t": { "type": "string" } },
                "indexes": { "by_t": { "kind": "value", "fields": ["t"] } }
            }
        }
    }))
    .unwrap();
    let (compiled, _) = eng.set_schema(&raw_schema).unwrap();
    let ops: Vec<WireOp> = (0..5)
        .map(|i| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("d{i}")),
            fields: vec![("t".into(), CanonicalValue::String(format!("v{i}")))],
        })
        .collect();
    eng.execute_batch(&ops).unwrap();
    let idx_id = compiled.indexes[0].id;
    let txnid_before = eng.store.last_txnid().unwrap();
    eng.swap_index_tree_chunked(
        idx_id,
        0,
        |_tx, _sc, _dbs, _def, _db| Ok(()),
        |_tx, _sc, _dbs, _def, _db, _keys| Ok(()),
        |_tx, _dbs, _id| Ok(()),
    )
    .unwrap();
    let txnid_after = eng.store.last_txnid().unwrap();
    assert_eq!(
        txnid_after - txnid_before,
        1,
        "chunk_size == 0 must execute swap_index_tree_chunked in a single transaction",
    );
}

#[test]
fn scan_type_keys_in_range_merges_and_deduplicates_live_and_trashed() {
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();
    let dbs = eng.dbs();
    let tid = TypeId(7);

    // Write interleaved live and trashed entries, including an overlapping key (`20`)
    // present in both partitions followed by higher keys so deduplication and both cursor
    // advances (`i += 1`, `j += 1`) are exercised directly.
    {
        let mut w = eng.store.begin_write().unwrap();
        for ek in [10u64, 20, 40] {
            w.put(dbs.adj, &type_membership_key(tid, EntityKey(ek), false), &[]).unwrap();
        }
        for ek in [5u64, 20, 30, 50] {
            w.put(dbs.adj, &type_membership_key(tid, EntityKey(ek), true), &[]).unwrap();
        }
        w.commit().unwrap();
    }

    let ro = eng.store.begin_read().unwrap();
    let merged = scan_type_keys_in_range(&ro, &dbs, tid, None, None, 10).unwrap();
    assert_eq!(merged, vec![EntityKey(5), EntityKey(10), EntityKey(20), EntityKey(30), EntityKey(40), EntityKey(50)]);

    // Also exercise bounded limit and `after_exclusive` / `max_inclusive`.
    let sliced = scan_type_keys_in_range(&ro, &dbs, tid, Some(EntityKey(10)), Some(EntityKey(40)), 3).unwrap();
    assert_eq!(sliced, vec![EntityKey(20), EntityKey(30), EntityKey(40)]);
}

#[test]
fn count_type_keys_handles_boundary_type_ids_and_adjacent_tags() {
    /// Thin `KvRead` wrapper that implements `count_in` via exact range scan.
    struct CountedRead<R>(R);

    impl<R: KvRead> KvRead for CountedRead<R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;

        fn get(
            &self,
            db: SubDbHandle,
            key: &[u8],
        ) -> std::result::Result<Option<std::borrow::Cow<'_, [u8]>>, StorageError> {
            self.0.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.0.cursor(db)
        }
        fn txnid(&self) -> u64 {
            self.0.txnid()
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.0.entries(db)
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.0.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.0.is_integer_key(db)
        }
        fn count_in(
            &self,
            db: SubDbHandle,
            lower: std::ops::Bound<&[u8]>,
            upper: std::ops::Bound<&[u8]>,
        ) -> std::result::Result<Option<u64>, StorageError> {
            let mut cur = self.0.cursor(db)?;
            let mut entry = match lower {
                std::ops::Bound::Unbounded => cur.first()?,
                std::ops::Bound::Included(k) => cur.seek_ge(k)?,
                std::ops::Bound::Excluded(k) => {
                    let e = cur.seek_ge(k)?;
                    if e.as_ref().is_some_and(|(ek, _)| ek.as_ref() == k) { cur.next()? } else { e }
                }
            };
            let mut n = 0u64;
            while let Some((k, _)) = entry {
                let in_hi = match upper {
                    std::ops::Bound::Unbounded => true,
                    std::ops::Bound::Included(hi) => k.as_ref() <= hi,
                    std::ops::Bound::Excluded(hi) => k.as_ref() < hi,
                };
                if !in_hi {
                    break;
                }
                n += 1;
                entry = cur.next()?;
            }
            Ok(Some(n))
        }
    }

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();
    let dbs = eng.dbs();
    let tid_min = TypeId(0);
    let tid_max = TypeId(u16::MAX);
    let tid_empty = TypeId(42);
    let tid_trashed_only = TypeId(99);

    {
        let mut w = eng.store.begin_write().unwrap();
        // TypeId(0): 2 live, 1 trashed.
        w.put(dbs.adj, &type_membership_key(tid_min, EntityKey(1), false), &[]).unwrap();
        w.put(dbs.adj, &type_membership_key(tid_min, EntityKey(2), false), &[]).unwrap();
        w.put(dbs.adj, &type_membership_key(tid_min, EntityKey(3), true), &[]).unwrap();
        // TypeId(u16::MAX): 3 live, 2 trashed (tests `checked_add(1) == None` upper bound `[tag + 1]`).
        for ek in [10u64, 11, 12] {
            w.put(dbs.adj, &type_membership_key(tid_max, EntityKey(ek), false), &[]).unwrap();
        }
        for ek in [20u64, 21] {
            w.put(dbs.adj, &type_membership_key(tid_max, EntityKey(ek), true), &[]).unwrap();
        }
        // Trashed-only type: 0 live, 2 trashed.
        w.put(dbs.adj, &type_membership_key(tid_trashed_only, EntityKey(30), true), &[]).unwrap();
        w.put(dbs.adj, &type_membership_key(tid_trashed_only, EntityKey(31), true), &[]).unwrap();
        // Sentinel key at tag `TAG_TYPE_TRASHED + 1` to ensure TypeId(u16::MAX) trashed bound stops cleanly.
        w.put(dbs.adj, &[TAG_TYPE_TRASHED + 1, 0, 0], &[]).unwrap();
        w.commit().unwrap();
    }

    let ro = CountedRead(eng.store.begin_read().unwrap());
    assert_eq!(count_type_keys(&ro, &dbs, tid_min, false).unwrap(), Some(2));
    assert_eq!(count_type_keys(&ro, &dbs, tid_min, true).unwrap(), Some(3));
    assert_eq!(count_type_keys(&ro, &dbs, tid_max, false).unwrap(), Some(3));
    assert_eq!(count_type_keys(&ro, &dbs, tid_max, true).unwrap(), Some(5));
    assert_eq!(count_type_keys(&ro, &dbs, tid_empty, false).unwrap(), Some(0));
    assert_eq!(count_type_keys(&ro, &dbs, tid_empty, true).unwrap(), Some(0));
    assert_eq!(count_type_keys(&ro, &dbs, tid_trashed_only, false).unwrap(), Some(0));
    assert_eq!(count_type_keys(&ro, &dbs, tid_trashed_only, true).unwrap(), Some(2));

    // Kill mutant `merged.len() < limit` -> `<=` in `scan_type_keys_in_range`.
    assert_eq!(scan_type_keys_in_range(&ro, &dbs, tid_min, None, None, 2).unwrap(), vec![EntityKey(1), EntityKey(2)]);
    assert_eq!(
        scan_type_keys_in_range(&ro, &dbs, tid_max, None, None, 4).unwrap(),
        vec![EntityKey(10), EntityKey(11), EntityKey(12), EntityKey(20)]
    );
    drop(ro);

    // Kill mutants on `was_trashed != is_trashed` (`true` and `false`) in `apply_entity_trash_state`.
    struct WriteCountTxn<'a, W> {
        inner: &'a mut W,
        puts: usize,
        dels: usize,
    }
    impl<W: KvRead> KvRead for WriteCountTxn<'_, W> {
        type Cursor<'a>
            = W::Cursor<'a>
        where
            Self: 'a;
        fn get(
            &self,
            db: SubDbHandle,
            key: &[u8],
        ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, StorageError> {
            self.inner.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
    }
    impl<W: KvMut> KvMut for WriteCountTxn<'_, W> {
        fn open_subdb(&mut self, name: &str, flags: DbFlags) -> std::result::Result<SubDbHandle, StorageError> {
            self.inner.open_subdb(name, flags)
        }
        fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<(), StorageError> {
            self.puts += 1;
            self.inner.put(db, key, val)
        }
        fn put_no_overwrite(
            &mut self,
            db: SubDbHandle,
            key: &[u8],
            val: &[u8],
        ) -> std::result::Result<bool, StorageError> {
            self.puts += 1;
            self.inner.put_no_overwrite(db, key, val)
        }
        fn del(&mut self, db: SubDbHandle, key: &[u8]) -> std::result::Result<bool, StorageError> {
            self.dels += 1;
            self.inner.del(db, key)
        }
        fn truncate(&mut self, db: SubDbHandle) -> std::result::Result<(), StorageError> {
            self.inner.truncate(db)
        }
    }

    let mut w = eng.store.begin_write().unwrap();
    let mut cw = WriteCountTxn { inner: &mut w, puts: 0, dels: 0 };
    let mut row = PackedRow {
        header: RowHeader::new(TypeId(7), 0, "e100".into(), 1, 1, 1, 0),
        fields: BTreeMap::new(),
        extra: BTreeMap::new(),
    };
    apply_entity_trash_state(
        &mut cw,
        &dbs,
        TypeId(7),
        EntityKey(100),
        TrashTransition::Create { row: &mut row, trashed: false },
    )
    .unwrap();
    assert_eq!((cw.puts, cw.dels), (1, 0), "create live writes 1 key");
    assert!(!row.header.is_trashed());

    cw.puts = 0;
    cw.dels = 0;
    apply_entity_trash_state(
        &mut cw,
        &dbs,
        TypeId(7),
        EntityKey(100),
        TrashTransition::StampUnchanged { row: &mut row, trashed: false },
    )
    .unwrap();
    assert_eq!((cw.puts, cw.dels), (0, 0), "unchanged trash state must not rewrite membership key");

    cw.puts = 0;
    cw.dels = 0;
    apply_entity_trash_state(&mut cw, &dbs, TypeId(7), EntityKey(100), TrashTransition::Trash { row: &mut row })
        .unwrap();
    assert_eq!((cw.puts, cw.dels), (1, 1), "live -> trashed must delete old key and insert new key");
    assert!(row.header.is_trashed());
    assert!(cw.get(dbs.adj, &type_membership_key(TypeId(7), EntityKey(100), false)).unwrap().is_none());
    assert!(cw.get(dbs.adj, &type_membership_key(TypeId(7), EntityKey(100), true)).unwrap().is_some());

    cw.puts = 0;
    cw.dels = 0;
    apply_entity_trash_state(&mut cw, &dbs, TypeId(7), EntityKey(100), TrashTransition::Restore { row: &mut row })
        .unwrap();
    assert_eq!((cw.puts, cw.dels), (1, 1), "trashed -> live must delete old key and insert new key");
    assert!(!row.header.is_trashed());
    assert!(cw.get(dbs.adj, &type_membership_key(TypeId(7), EntityKey(100), false)).unwrap().is_some());
    assert!(cw.get(dbs.adj, &type_membership_key(TypeId(7), EntityKey(100), true)).unwrap().is_none());

    cw.puts = 0;
    cw.dels = 0;
    apply_entity_trash_state(&mut cw, &dbs, TypeId(7), EntityKey(100), TrashTransition::Destroy { was_trashed: false })
        .unwrap();
    assert_eq!((cw.puts, cw.dels), (0, 1), "destroy live must delete membership key");
    w.commit().unwrap();
}

#[test]
fn resolve_ext_id_returns_exact_id_and_none_when_missing() {
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();
    let mut raw = RawSchema::default();
    raw.types.insert("Doc".into(), RawType::default());
    eng.set_schema(&raw).unwrap();
    let outcome = eng
        .execute_batch(&[WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("doc-exact-42".into()),
            fields: vec![],
        }])
        .unwrap();
    let ek = eng.get_row(&outcome.created_ids[0]).unwrap().expect("created row").key;
    assert_eq!(eng.resolve_ext_id(ek).unwrap().as_deref(), Some("doc-exact-42"));
    assert_eq!(eng.resolve_ext_id(EntityKey(u64::MAX - 1)).unwrap(), None);
}

type BeforeRead = Box<dyn FnOnce() + Send>;

/// A `SimKvStore` that counts the point reads of one watched table in every transaction, and that can run something
/// just before its next read transaction begins.
struct MetaSpyStore {
    inner: SimKvStore,
    before_read: Arc<elmdb_storage::locks::sync::Mutex<Option<BeforeRead>>>,
    meta_gets: Arc<std::sync::atomic::AtomicUsize>,
    watched_db: Arc<std::sync::Mutex<Option<SubDbHandle>>>,
}

impl MetaSpyStore {
    fn new() -> Self {
        Self {
            inner: SimKvStore::default(),
            before_read: Default::default(),
            meta_gets: Default::default(),
            watched_db: Default::default(),
        }
    }

    fn spy<T>(&self, inner: T) -> Spy<T> {
        Spy { inner, meta_gets: Arc::clone(&self.meta_gets), watched_db: *self.watched_db.lock().unwrap() }
    }

    /// How many point reads `f` makes.
    fn gets_of<R>(&self, f: impl FnOnce() -> R) -> (R, usize) {
        self.meta_gets.store(0, std::sync::atomic::Ordering::Relaxed);
        let out = f();
        (out, self.meta_gets.load(std::sync::atomic::Ordering::Relaxed))
    }
}

struct Spy<T> {
    inner: T,
    meta_gets: Arc<std::sync::atomic::AtomicUsize>,
    watched_db: Option<SubDbHandle>,
}

impl<T: KvRead> KvRead for Spy<T> {
    type Cursor<'c>
        = T::Cursor<'c>
    where
        Self: 'c;
    fn get(
        &self,
        db: SubDbHandle,
        key: &[u8],
    ) -> std::result::Result<Option<std::borrow::Cow<'_, [u8]>>, StorageError> {
        if self.watched_db == Some(db) {
            self.meta_gets.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.inner.get(db, key)
    }
    fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
        self.inner.cursor(db)
    }
    fn txnid(&self) -> u64 {
        self.inner.txnid()
    }
    fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
        self.inner.entries(db)
    }
    fn open_subdb_existing(
        &self,
        name: &str,
        flags: DbFlags,
    ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
        self.inner.open_subdb_existing(name, flags)
    }
    fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
        self.inner.is_integer_key(db)
    }
}

impl<T: KvMut> KvMut for Spy<T> {
    fn open_subdb(&mut self, name: &str, flags: DbFlags) -> std::result::Result<SubDbHandle, StorageError> {
        self.inner.open_subdb(name, flags)
    }
    fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<(), StorageError> {
        self.inner.put(db, key, val)
    }
    fn put_no_overwrite(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<bool, StorageError> {
        self.inner.put_no_overwrite(db, key, val)
    }
    fn del(&mut self, db: SubDbHandle, key: &[u8]) -> std::result::Result<bool, StorageError> {
        self.inner.del(db, key)
    }
    fn truncate(&mut self, db: SubDbHandle) -> std::result::Result<(), StorageError> {
        self.inner.truncate(db)
    }
}

impl<T: KvWrite> KvWrite for Spy<T> {
    fn started_non_empty(&mut self) -> std::result::Result<bool, StorageError> {
        self.inner.started_non_empty()
    }
    fn begin_savepoint(&mut self) -> std::result::Result<u32, StorageError> {
        self.inner.begin_savepoint()
    }
    fn commit_savepoint(&mut self, depth: u32) -> std::result::Result<(), StorageError> {
        self.inner.commit_savepoint(depth)
    }
    fn abort_savepoint(&mut self, depth: u32) -> std::result::Result<(), StorageError> {
        self.inner.abort_savepoint(depth)
    }
    fn savepoint_depth(&self) -> u32 {
        self.inner.savepoint_depth()
    }
    fn reads_from_seq(&self) -> Option<u64> {
        self.inner.reads_from_seq()
    }
    fn commit_seq_override(&self) -> Option<u64> {
        self.inner.commit_seq_override()
    }
    fn commit(self) -> std::result::Result<CommitReceipt, StorageError> {
        self.inner.commit()
    }
    fn abort(self) {
        self.inner.abort();
    }
}

impl KvStore for MetaSpyStore {
    type RoTxn<'a> = Spy<<SimKvStore as KvStore>::RoTxn<'a>>;
    type DirectRoTxn<'a> = Spy<<SimKvStore as KvStore>::RoTxn<'a>>;
    type RwTxn = Spy<<SimKvStore as KvStore>::RwTxn>;

    fn begin_read(&self) -> std::result::Result<Self::RoTxn<'_>, StorageError> {
        let before_read = self.before_read.lock().unwrap().take();
        if let Some(publish) = before_read {
            publish();
        }
        Ok(self.spy(self.inner.begin_read()?))
    }
    fn with_read<R, E, F>(&self, f: F) -> std::result::Result<R, E>
    where
        E: From<StorageError>,
        F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> std::result::Result<R, E>,
    {
        let ro = self.begin_read()?;
        f(&ro)
    }
    fn staging_lease(&self) -> std::result::Result<impl Sized + '_, StorageError> {
        self.inner.staging_lease()
    }
    fn try_staging_reclaim(&self) -> std::result::Result<Option<impl Sized + '_>, StorageError> {
        self.inner.try_staging_reclaim()
    }
    fn begin_write(&self) -> std::result::Result<Self::RwTxn, StorageError> {
        Ok(self.spy(self.inner.begin_write()?))
    }
    fn sync(&self) -> std::result::Result<(), StorageError> {
        self.inner.sync()
    }
    fn lock_scope_id(&self) -> LockScopeId {
        self.inner.lock_scope_id()
    }
    fn last_txnid(&self) -> std::result::Result<u64, StorageError> {
        self.inner.last_txnid()
    }
    fn page_size(&self) -> usize {
        self.inner.page_size()
    }
    fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> std::result::Result<bool, StorageError> {
        self.inner.has_user_trees(&ro.inner)
    }
}

#[test]
fn with_read_pinned_caches_verified_seq_for_nonzero_txnid() {
    use std::sync::atomic::Ordering as AtomicOrdering;

    let store = MetaSpyStore::new();
    let (meta_gets, watched_db) = (Arc::clone(&store.meta_gets), Arc::clone(&store.watched_db));
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();
    let mut raw = RawSchema::default();
    raw.types.insert("Doc".into(), RawType::default());
    eng.set_schema(&raw).unwrap();
    // Now txnid > 0; start watching `dbs.meta`.
    *watched_db.lock().unwrap() = Some(eng.dbs().meta);
    meta_gets.store(0, AtomicOrdering::Relaxed);

    // First read at this txnid verifies schema and replacement epochs (two meta gets) and caches `verified_seq`.
    let txnid1 = eng.with_read_pinned(|ro, _| Ok(ro.txnid())).unwrap();
    assert!(txnid1 > 0);
    assert_eq!(meta_gets.load(AtomicOrdering::Relaxed), 2, "verify each epoch once");

    // Second read at the SAME txnid must hit `verified_seq` fast path with ZERO meta gets!
    let txnid2 = eng.with_read_pinned(|ro, _| Ok(ro.txnid())).unwrap();
    assert_eq!(txnid2, txnid1);
    assert_eq!(
        meta_gets.load(AtomicOrdering::Relaxed),
        2,
        "second read at same txnid must hit verified_seq cache with 0 additional meta gets"
    );

    // Publish the newer catalog between reading the cached schema and opening the snapshot.
    // An equal-epoch reload must preserve the winner's Arc and its verification cache.
    let sibling = Engine::open(eng.store.inner.clone(), SimClock::new(1_001)).unwrap();
    let newer = sibling.rename_type("Doc", "Note", false).unwrap();
    let eng = Arc::new(eng);
    let reader = Arc::downgrade(&eng);
    let winner = Arc::clone(&newer);
    *eng.store.before_read.lock().unwrap() = Some(Box::new(move || {
        let reader = reader.upgrade().unwrap();
        reader.publish_schema_monotonic(winner);
        reader.with_read_pinned(|_, _| Ok(())).unwrap();

        // Count only the retry, after the stale reader has finished reloading the catalog.
        let gets = Arc::clone(&reader.store.meta_gets);
        *reader.store.before_read.lock().unwrap() = Some(Box::new(move || gets.store(0, AtomicOrdering::Relaxed)));
    }));
    let (_ro, pinned) = eng.begin_read_pinned().unwrap();
    assert!(Arc::ptr_eq(&pinned, &newer));
    assert_eq!(meta_gets.load(AtomicOrdering::Relaxed), 0, "retry must reuse the winner's verified sequence");
}

#[test]
fn engine_counters_and_relation_readers() {
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();
    let mut raw = RawSchema::default();
    raw.types.insert("Node".into(), RawType::default());
    raw.relations.insert(
        "LINKS".into(),
        crate::catalog::RawRelation {
            endpoints: vec![crate::catalog::RawEndpoint { source: "Node".into(), target: "Node".into() }],
            ..Default::default()
        },
    );
    eng.set_schema(&raw).unwrap();

    assert_eq!(eng.next_counter("seq").unwrap(), 1);
    assert_eq!(eng.next_counter("seq").unwrap(), 2);
    assert_eq!(eng.get_counter("seq").unwrap(), 2);
    let listed = eng.list_counters().unwrap();
    assert_eq!(listed.get("seq"), Some(&2));

    eng.execute_batch(&[
        WireOp::Create { type_name: "Node".into(), external_id: Some("a".into()), fields: vec![] },
        WireOp::Create { type_name: "Node".into(), external_id: Some("b".into()), fields: vec![] },
        WireOp::Link {
            rel_kind: "LINKS".into(),
            source: EntityTarget::ExternalId("a".into()),
            target: EntityTarget::ExternalId("b".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();
    assert_eq!(eng.rename_relation("MISSING", "NEW").unwrap_err().code, ErrorCode::UnknownRelation);
    let out = eng.relations_out("a", Some("LINKS")).unwrap();
    assert_eq!(out.len(), 1);
    let inc = eng.relations_in("b", Some("LINKS")).unwrap();
    assert_eq!(inc.len(), 1);
}

#[test]
fn stage1c2_commit_log_prev_seq_chain_trash_flags_preservation_and_unlink_archived_rel() {
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();
    let mut raw = RawSchema::default();
    raw.types.insert(
        "Doc".into(),
        RawType {
            fields: BTreeMap::from([(
                "blob".into(),
                RawField { kind: RawFieldKind::Bytes, optional: true, nullable: false },
            )]),
            additional_fields: true,
            ..Default::default()
        },
    );
    raw.types.insert(
        "Other".into(),
        RawType {
            fields: BTreeMap::from([(
                "name".into(),
                RawField { kind: RawFieldKind::String, optional: true, nullable: false },
            )]),
            ..Default::default()
        },
    );
    raw.relations.insert("REL".into(), crate::RawRelation::default());
    eng.set_schema(&raw).unwrap();

    // 1. P1.5: Trash & Restore preserve `FLAG_HAS_BLOBS` and `FLAG_HAS_EXTRA` in `EntityDelta.after`!
    let big = vec![0x42u8; 8 * 1024];
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![
                ("blob".into(), CanonicalValue::Bytes(big)),
                ("extra_k".into(), CanonicalValue::String("extra_v".into())),
            ],
        },
        WireOp::Create { type_name: "Doc".into(), external_id: Some("d2".into()), fields: vec![] },
        WireOp::Create { type_name: "Other".into(), external_id: Some("o1".into()), fields: vec![] },
        WireOp::Link {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: "REL".into(),
            target: EntityTarget::ExternalId("d2".into()),
            weight: None,
            info: None,
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: "REL".into(),
            target: EntityTarget::ExternalId("o1".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();

    let trash_out = eng.execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("d1".into()) }]).unwrap();
    let after_trash = trash_out.summary.as_ref().unwrap().entity_deltas[0].after.as_ref().unwrap();
    assert!(after_trash.header.is_trashed());
    assert!(after_trash.header.has_blobs(), "Trash delta must preserve FLAG_HAS_BLOBS");
    assert!(after_trash.header.has_extra(), "Trash delta must preserve FLAG_HAS_EXTRA");

    // 2. H10: Unlink resolves both ends first: a missing target returns `EntityNotFound` even when `src` is
    // trashed (matching `oracle_state_machine.rs`). A trashed source returns `EntityTrashed`.
    let unlink_missing_dst_err = eng
        .execute_batch(&[WireOp::Unlink {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: Some("REL".into()),
            target: Some(EntityTarget::ExternalId("no-such-entity".into())),
        }])
        .unwrap_err();
    assert_eq!(unlink_missing_dst_err.code, ErrorCode::EntityNotFound);

    let unlink_src_err = eng
        .execute_batch(&[WireOp::Unlink {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: Some("REL".into()),
            target: Some(EntityTarget::ExternalId("d2".into())),
        }])
        .unwrap_err();
    assert_eq!(unlink_src_err.code, ErrorCode::EntityTrashed);

    // Restore d1 (also verifying non-trash flags survive Restore), and trash d2 to test a trashed target.
    let restore_out = eng.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("d1".into()) }]).unwrap();
    let after_restore = restore_out.summary.as_ref().unwrap().entity_deltas[0].after.as_ref().unwrap();
    assert!(!after_restore.header.is_trashed());
    assert!(after_restore.header.has_blobs(), "Restore delta must preserve FLAG_HAS_BLOBS");
    assert!(after_restore.header.has_extra(), "Restore delta must preserve FLAG_HAS_EXTRA");

    eng.execute_batch(&[
        WireOp::Create { type_name: "Doc".into(), external_id: Some("d3".into()), fields: vec![] },
        WireOp::Create { type_name: "Doc".into(), external_id: Some("d4".into()), fields: vec![] },
        WireOp::Link {
            source: EntityTarget::ExternalId("d3".into()),
            rel_kind: "REL".into(),
            target: EntityTarget::ExternalId("d4".into()),
            weight: None,
            info: None,
        },
        WireOp::Trash { target: EntityTarget::ExternalId("d2".into()) },
    ])
    .unwrap();
    // Wildcard Unlink on live edge d3 -> d4 succeeds.
    eng.execute_batch(&[WireOp::Unlink {
        source: EntityTarget::ExternalId("d3".into()),
        rel_kind: None,
        target: None,
    }])
    .unwrap();
    assert!(eng.relations_out("d3", None).unwrap().is_empty());

    // Only the source must be writable: an edge to a trashed target, to a target of an archived type, or of an
    // archived relation can be removed, by name and by wildcard.
    let unlink = |rel_kind: Option<&str>, target: Option<&str>| {
        eng.execute_batch(&[WireOp::Unlink {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: rel_kind.map(Into::into),
            target: target.map(|id| EntityTarget::ExternalId(id.into())),
        }])
        .unwrap();
        eng.relations_out("d1", None).unwrap().len()
    };
    let link = |target: &str| {
        eng.execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: "REL".into(),
            target: EntityTarget::ExternalId(target.into()),
            weight: None,
            info: None,
        }])
        .unwrap();
    };
    assert_eq!(unlink(Some("REL"), Some("d2")), 1);
    eng.execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("d2".into()) }]).unwrap();
    link("d2");
    link("d3");

    let mut raw_arch_other = raw.clone();
    raw_arch_other.types.remove("Other");
    eng.set_schema(&raw_arch_other).unwrap();
    assert_eq!(unlink(Some("REL"), Some("o1")), 2);

    // `relations_out` agrees with and without the name of an archived relation, and so does Unlink.
    let mut raw_arch_rel = raw_arch_other.clone();
    raw_arch_rel.relations.remove("REL");
    eng.set_schema(&raw_arch_rel).unwrap();
    assert_eq!(eng.relations_out("d1", None).unwrap().len(), 2);
    assert_eq!(eng.relations_out("d1", Some("REL")).unwrap().len(), 2);
    assert_eq!(unlink(Some("REL"), Some("d2")), 1);
    assert_eq!(unlink(None, None), 0);

    // 3. Journal-derived `read_cross_proc_catchup_snapshot` & `read_commit_summaries_since`:
    //    - Schema change in window fails strictly safe (`None`)
    //    - `since_seq == tip` AND `since_seq > tip` both return `Some([])`
    //    - Pure data commits (create, patch, trash, restore, ref, link, counter skip, destroy)
    //      decode exact types/rel_kinds/entities; `cursor_env/` & `feed_deleted_through` allowed
    //    - `maintains`, `has_broad_change`, non-`commit_seq` entity write, `tip != pending.last()`,
    //      and patched-then-destroyed entity all fail strictly safe (`None`)
    //    - Exact `CROSS_PROC_ENTITY_CAP` boundary (64 -> Some, 65 -> None)
    //    - `resolve_schema_for_tracked_txn` returns exact `needs_publish` across epochs
    let (_, _, tip_after_schema, across_schema) = eng.read_cross_proc_catchup_snapshot(0).unwrap();
    assert!(across_schema.is_none(), "schema change in window must fail safe to None");
    let (_, _, tip_noop, empty_tail) = eng.read_cross_proc_catchup_snapshot(tip_after_schema).unwrap();
    assert_eq!(tip_noop, tip_after_schema);
    assert_eq!(empty_tail.unwrap().len(), 0);
    assert_eq!(eng.read_commit_summaries_since(tip_after_schema + 10).unwrap().unwrap().len(), 0);

    let store_j = SimKvStore::new(SimKvConfig::default());
    let eng_j = Engine::open(store_j.clone(), SimClock::new(1_500)).unwrap();
    let mut raw_ref = raw.clone();
    raw_ref.types.get_mut("Doc").unwrap().fields.insert(
        "parent".into(),
        RawField {
            kind: RawFieldKind::Ref { to: vec!["Doc".into()], on_delete: OnDeletePolicy::Restrict },
            optional: true,
            nullable: true,
        },
    );
    let sc_j = eng_j.set_schema(&raw_ref).unwrap().0;
    let doc_tid = sc_j.type_by_name("Doc").unwrap().id;
    let rel_kid = sc_j.relation_by_name("REL").unwrap().id;
    let base_seq = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();

    let c1 = eng_j
        .execute_batch(&[
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("j1".into()),
                fields: vec![("title".into(), CanonicalValue::String("one".into()))],
            },
            WireOp::Create {
                type_name: "Doc".into(),
                external_id: Some("j2".into()),
                fields: vec![
                    ("title".into(), CanonicalValue::String("two".into())),
                    ("parent".into(), CanonicalValue::String("j1".into())),
                ],
            },
        ])
        .unwrap()
        .commit_seq
        .unwrap();
    // Standalone counter commit bumps `meta["commit_seq"]` (emitting an empty delta summary),
    // and a raw non-`commit_seq` non-entity/non-adj commit (`"blobs"`) is skipped cleanly without breaking chain!
    eng_j.next_counter("seq_counter").unwrap();
    let c_counter = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    assert!(c_counter > c1);
    {
        let mut w = store_j.begin_write().unwrap();
        let blobs_db = w.open_subdb("blobs", DbFlags::DEFAULT).unwrap();
        w.put(blobs_db, b"housekeeping", b"noop").unwrap();
        w.del(blobs_db, b"housekeeping").unwrap();
        w.commit().unwrap();
    }
    let c2 = eng_j
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("j1".into()),
            fields: vec![("title".into(), CanonicalValue::String("one-v2".into()))],
        }])
        .unwrap()
        .commit_seq
        .unwrap();
    let c3 = eng_j
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("j1".into()),
            rel_kind: "REL".into(),
            target: EntityTarget::ExternalId("j2".into()),
            weight: Some(1.0f64.to_bits()),
            info: None,
        }])
        .unwrap()
        .commit_seq
        .unwrap();
    let c_trash = eng_j
        .execute_batch(&[WireOp::Trash { target: EntityTarget::ExternalId("j2".into()) }])
        .unwrap()
        .commit_seq
        .unwrap();
    let c_restore = eng_j
        .execute_batch(&[WireOp::Restore { target: EntityTarget::ExternalId("j2".into()) }])
        .unwrap()
        .commit_seq
        .unwrap();

    let (_, _, got_tip, summaries_opt) = eng_j.read_cross_proc_catchup_snapshot(base_seq).unwrap();
    assert_eq!(got_tip, c_restore);
    let summaries = summaries_opt.expect("journal-derived summaries must succeed");
    assert_eq!(summaries.len(), 6);
    assert_eq!(summaries[0].seq, c1);
    assert_eq!(summaries[0].prev_seq, base_seq);
    assert_eq!(summaries[0].touched_types, vec![doc_tid]);
    assert_eq!(summaries[0].touched_entities.as_ref().map(Vec::len), Some(2));
    assert_eq!(summaries[1].seq, c_counter);
    assert_eq!(summaries[1].prev_seq, c1);
    assert!(summaries[1].touched_types.is_empty());
    assert_eq!(summaries[2].seq, c2);
    assert_eq!(summaries[2].prev_seq, c_counter);
    assert_eq!(summaries[2].touched_types, vec![doc_tid], "Patch must resolve TypeId via entity header");
    assert_eq!(summaries[2].touched_entities.as_ref().map(Vec::len), Some(1));
    assert_eq!(summaries[3].seq, c3);
    assert_eq!(summaries[3].prev_seq, c2);
    assert_eq!(summaries[3].touched_rel_kinds, vec![rel_kid]);
    assert_eq!(summaries[4].seq, c_trash);
    assert_eq!(summaries[4].touched_types, vec![doc_tid]);
    assert_eq!(summaries[5].seq, c_restore);
    assert_eq!(summaries[5].touched_types, vec![doc_tid]);
    // `read_commit_summaries_since` returns the exact same summaries.
    assert_eq!(eng_j.read_commit_summaries_since(base_seq).unwrap(), Some(summaries));

    // Cursor/feed housekeeping metadata keys (`cursor_env/` & `feed_deleted_through`) do NOT fail safe.
    let before_meta_hk = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    {
        let mut w = store_j.begin_write().unwrap();
        let next_s = w.commit_seq_override().unwrap();
        w.put(eng_j.dbs().meta, b"cursor_env/proj1", b"v").unwrap();
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &next_s.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    {
        let mut w = store_j.begin_write().unwrap();
        let next_s = w.commit_seq_override().unwrap();
        w.put(eng_j.dbs().meta, b"feed_deleted_through", &next_s.to_be_bytes()).unwrap();
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &next_s.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    assert_eq!(eng_j.read_commit_summaries_since(before_meta_hk).unwrap().unwrap().len(), 2);

    // Non-None `meta["replacement_epoch"]` present during Patch catch-up (`all_entities_needing_type` non-empty):
    // matching `replacement_epoch` succeeds (`Some`), then cleaning up `replacement_epoch` keeps state tidy.
    {
        let mut w = store_j.begin_write().unwrap();
        let next_s = w.commit_seq_override().unwrap();
        w.put(eng_j.dbs().meta, b"replacement_epoch", &7u64.to_be_bytes()).unwrap();
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &next_s.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    assert_eq!(eng_j.with_read_pinned(|_, sc| Ok(sc.replacement_epoch)).unwrap(), 7);
    assert_eq!(eng_j.begin_read_pinned().unwrap().1.replacement_epoch, 7);
    assert_eq!(eng_j.schema().replacement_epoch, 0);
    assert_eq!(eng_j.next_counter("stale").unwrap_err().code, ErrorCode::DataReplaced);
    let eng_j = Engine::open(store_j.clone(), SimClock::new(1_500)).unwrap();
    let before_rep_patch = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    eng_j
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("j1".into()),
            fields: vec![("title".into(), CanonicalValue::String("rep-ok".into()))],
        }])
        .unwrap();
    let rep_sums =
        eng_j.read_commit_summaries_since(before_rep_patch).unwrap().expect("matching replacement_epoch must succeed");
    assert_eq!(rep_sums.len(), 1);
    assert_eq!(rep_sums[0].touched_types, vec![doc_tid]);
    {
        let mut w = store_j.begin_write().unwrap();
        let next_s = w.commit_seq_override().unwrap();
        assert!(w.del(eng_j.dbs().meta, b"replacement_epoch").unwrap());
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &next_s.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }

    let eng_j = Engine::open(store_j.clone(), SimClock::new(1_500)).unwrap();
    // Exact `CROSS_PROC_ENTITY_CAP` boundary: 64 entities -> `Some(64)`, 65 entities -> `None`.
    let before_64 = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    let ops_64: Vec<WireOp> = (0..CROSS_PROC_ENTITY_CAP)
        .map(|i| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("cap64-{i}")),
            fields: vec![("title".into(), CanonicalValue::String("x".into()))],
        })
        .collect();
    eng_j.execute_batch(&ops_64).unwrap();
    let s64 = eng_j.read_commit_summaries_since(before_64).unwrap().unwrap();
    assert_eq!(s64[0].touched_entities.as_ref().map(Vec::len), Some(CROSS_PROC_ENTITY_CAP));

    let before_65 = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    let ops_65: Vec<WireOp> = (0..=CROSS_PROC_ENTITY_CAP)
        .map(|i| WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some(format!("cap65-{i}")),
            fields: vec![("title".into(), CanonicalValue::String("x".into()))],
        })
        .collect();
    eng_j.execute_batch(&ops_65).unwrap();
    let s65 = eng_j.read_commit_summaries_since(before_65).unwrap().unwrap();
    assert!(s65[0].touched_entities.is_none());

    // Destroying `j1` AFTER `c2` patched it: catching up from `c1` cannot resolve `c2`'s
    // destroyed entity header -> MUST fail strictly safe (`None`)!
    eng_j
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("j2".into()),
            fields: vec![("parent".into(), CanonicalValue::Null)],
        }])
        .unwrap();
    let _c4 = eng_j
        .execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("j1".into()) }])
        .unwrap()
        .commit_seq
        .unwrap();
    let (_, _, _, after_destroy) = eng_j.read_cross_proc_catchup_snapshot(c1).unwrap();
    assert!(after_destroy.is_none(), "patched-then-destroyed entity must fail safe to None");

    // Destroying `j2` directly (without an intervening Patch) learns `TypeId` from `adj[TAG_TYPE_LIVE]`!
    let before_d2 = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    let c5 = eng_j
        .execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("j2".into()) }])
        .unwrap()
        .commit_seq
        .unwrap();
    let (_, _, _, d2_sums) = eng_j.read_cross_proc_catchup_snapshot(before_d2).unwrap();
    let d2_sums = d2_sums.expect("direct Destroy resolves TypeId from deleted adj key");
    assert_eq!(d2_sums.len(), 1);
    assert_eq!(d2_sums[0].seq, c5);
    assert_eq!(d2_sums[0].touched_types, vec![doc_tid]);

    // Pure `maintains` commit, pure `has_broad_change` commit, raw `entities` write without
    // `meta["commit_seq"]`, and `tip_seq != pending.last()` MUST each fail safe (`None`).
    let before_maint_only = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    {
        let mut w = store_j.begin_write().unwrap();
        let next_s = w.commit_seq_override().unwrap();
        w.mark_maintains().unwrap();
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &next_s.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    assert!(eng_j.read_commit_summaries_since(before_maint_only).unwrap().is_none());

    let before_broad_only = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    {
        let mut w = store_j.begin_write().unwrap();
        let next_s = w.commit_seq_override().unwrap();
        w.put(eng_j.dbs().embeddings, b"e1", b"v").unwrap();
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &next_s.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    assert!(eng_j.read_commit_summaries_since(before_broad_only).unwrap().is_none());

    let before_no_cseq = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    {
        let mut w = store_j.begin_write().unwrap();
        w.put(eng_j.dbs().adj, &type_membership_key(doc_tid, EntityKey(999), false), b"").unwrap();
        w.commit().unwrap();
    }
    {
        let mut w = store_j.begin_write().unwrap();
        let next_s = w.commit_seq_override().unwrap();
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &next_s.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    assert!(eng_j.read_commit_summaries_since(before_no_cseq).unwrap().is_none());

    let before_no_cseq_rel = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    {
        let mut w = store_j.begin_write().unwrap();
        w.put(eng_j.dbs().adj, &adj_by_kind_key(rel_kid, RelKey(999)), b"").unwrap();
        w.commit().unwrap();
    }
    {
        let mut w = store_j.begin_write().unwrap();
        let next_s = w.commit_seq_override().unwrap();
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &next_s.to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    assert!(eng_j.read_commit_summaries_since(before_no_cseq_rel).unwrap().is_none());

    let before_bad_tip = eng_j.with_read_pinned(|ro, _| read_commit_seq(ro, &eng_j.dbs())).unwrap();
    {
        let mut w = store_j.begin_write().unwrap();
        w.put(eng_j.dbs().meta, META_COMMIT_SEQ_KEY, &(before_bad_tip + 999).to_le_bytes()).unwrap();
        w.commit().unwrap();
    }
    assert!(eng_j.read_commit_summaries_since(before_bad_tip).unwrap().is_none());

    // `resolve_schema_for_tracked_txn` across equal, newer (needs_publish = true), and older disk epochs!
    let ro_eq = store_j.begin_read().unwrap();
    let (sc_eq, pub_eq) = eng_j.resolve_schema_for_tracked_txn(&ro_eq).unwrap();
    assert_eq!(sc_eq.epoch, sc_j.epoch);
    assert!(!pub_eq);
    drop(ro_eq);

    let eng_j2 = Engine::open(store_j.clone(), SimClock::new(1_600)).unwrap();
    let sc_newer = eng_j2.rename_field("Doc", "parent", "owner").unwrap();
    let ro_newer = store_j.begin_read().unwrap();
    let (sc_seen_new, pub_new) = eng_j.resolve_schema_for_tracked_txn(&ro_newer).unwrap();
    assert_eq!(sc_seen_new.epoch, sc_newer.epoch);
    assert!(pub_new, "newer disk epoch must report needs_publish = true");
    eng_j.publish_schema_monotonic(sc_seen_new);
    drop(ro_newer);

    let ro_old_snap = store_j.begin_read().unwrap();
    let _sc_newest = eng_j.rename_field("Doc", "owner", "leader").unwrap();
    let (sc_seen_old, pub_old) = eng_j.resolve_schema_for_tracked_txn(&ro_old_snap).unwrap();
    assert_eq!(sc_seen_old.epoch, sc_newer.epoch);
    assert!(!pub_old, "historical disk epoch must report needs_publish = false");
    drop(ro_old_snap);

    // 4. Verify `restore_loaded_entities` (`TrashTransition::Create` / `StampUnchanged`) in `--lib` tests.
    let store2 = SimKvStore::new(SimKvConfig::default());
    let eng2 = Engine::open(store2, SimClock::new(2_000)).unwrap();
    eng2.set_schema(&raw).unwrap();
    eng2.restore_loaded_entities(
        &[
            LoadedEntitySpec {
                key: EntityKey(1),
                id: "live-1".into(),
                type_name: "Doc".into(),
                trashed: false,
                created_at_ms: 100,
                updated_at_ms: 100,
                trashed_at_ms: 0,
                fields: vec![],
                extra: BTreeMap::new(),
            },
            LoadedEntitySpec {
                key: EntityKey(2),
                id: "trashed-1".into(),
                type_name: "Doc".into(),
                trashed: true,
                created_at_ms: 100,
                updated_at_ms: 100,
                trashed_at_ms: 150,
                fields: vec![],
                extra: BTreeMap::new(),
            },
        ],
        2,
    )
    .unwrap();
    let live_row = eng2.get_row("live-1").unwrap().expect("live-1 must be restored");
    assert!(!live_row.trashed);
    let trashed_row = eng2.get_row("trashed-1").unwrap().expect("trashed-1 must be restored");
    assert!(trashed_row.trashed);
    let (ro2, sc2) = eng2.begin_read_pinned().unwrap();
    assert!(check_primary_integrity(&ro2, &sc2, &eng2.dbs(), 16).unwrap().is_empty());
}

#[test]
fn stage1c2b_primary_integrity_bounds_and_restore_loaded_constraints() {
    let open_sim = |_path: &str| {
        let store = SimKvStore::new(SimKvConfig::default());
        Engine::open(store, SimClock::new(1_000)).unwrap()
    };

    // 1. H6: `check_primary_integrity` detects dangling `EntityRef`, bad key lens, and HWM regressions,
    //    and `reachable_via_in_txn` / `find_outgoing_edges` return `Corrupted` on truncated adj values.
    let eng = open_sim("/sim-stage1c2b-h6");
    let schema = RawSchema {
        types: BTreeMap::from([
            (
                "Node".into(),
                RawType {
                    fields: BTreeMap::from([
                        (
                            "ref_node".into(),
                            RawField {
                                kind: RawFieldKind::Ref {
                                    to: vec!["Node".into()],
                                    on_delete: crate::catalog::OnDeletePolicy::AllowDangling,
                                },
                                optional: true,
                                nullable: true,
                            },
                        ),
                        ("req_str".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                    ]),
                    ..Default::default()
                },
            ),
            (
                "Tag".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "label".into(),
                        RawField { kind: RawFieldKind::String, optional: true, nullable: false },
                    )]),
                    ..Default::default()
                },
            ),
        ]),
        relations: BTreeMap::from([
            (
                "DAG".into(),
                crate::RawRelation {
                    cardinality: Cardinality::ManyToMany,
                    acyclic: true,
                    weighted: false,
                    endpoints: vec![crate::RawEndpoint { source: "Node".into(), target: "Node".into() }],
                    ..Default::default()
                },
            ),
            (
                "M2O".into(),
                crate::RawRelation { cardinality: Cardinality::ManyToOne, weighted: true, ..Default::default() },
            ),
            ("O2M".into(), crate::RawRelation { cardinality: Cardinality::OneToMany, ..Default::default() }),
            ("O2O".into(), crate::RawRelation { cardinality: Cardinality::OneToOne, ..Default::default() }),
        ]),
    };
    eng.set_schema(&schema).unwrap();
    eng.execute_batch(&[
        WireOp::Create { type_name: "Node".into(), external_id: Some("n1".into()), fields: vec![] },
        WireOp::Create {
            type_name: "Node".into(),
            external_id: Some("n2".into()),
            fields: vec![("ref_node".into(), CanonicalValue::String("n1".into()))],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("n1".into()),
            rel_kind: "DAG".into(),
            target: EntityTarget::ExternalId("n2".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();
    let n1_key = eng.get_row("n1").unwrap().unwrap().key;
    let n2_key = eng.get_row("n2").unwrap().unwrap().key;
    let dag_id = eng.schema().relation_by_name("DAG").unwrap().id;
    let ref_fid = eng.schema().type_by_name("Node").unwrap().field_by_name("ref_node").unwrap().id;

    // Baseline: exact HWM (`SEQ_ENTITY_KEY == max_entity_key`, `SEQ_REL_KEY == max_rel_key`) is clean.
    {
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        assert!(check_primary_integrity(&ro, &sc, &eng.dbs(), 32).unwrap().is_empty());
    }

    // Dangling `EntityRef` target (even when `ref_in` entry exists):
    eng.run_maintenance_write(|txn, _sc, dbs| {
        let mut row = read_packed_row(txn, dbs, n2_key)?.unwrap();
        row.fields.insert(ref_fid, CanonicalValue::EntityRef(999));
        let enc = encode_row(&row)?;
        txn.put(dbs.entities, &n2_key.to_ne_bytes(), &enc.row_bytes)?;
        txn.put(dbs.adj, &ref_in_key(EntityKey(999), n2_key, ref_fid), &[])?;
        Ok(())
    })
    .unwrap();
    {
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        let mm = check_primary_integrity(&ro, &sc, &eng.dbs(), 32).unwrap();
        assert!(mm.iter().any(|m| m.contains("dangling EntityRef target")), "got {mm:?}");
    }
    // Restore n2 ref back to n1 and remove fake ref_in.
    eng.run_maintenance_write(|txn, _sc, dbs| {
        let mut row = read_packed_row(txn, dbs, n2_key)?.unwrap();
        row.fields.insert(ref_fid, CanonicalValue::EntityRef(n1_key.0));
        let enc = encode_row(&row)?;
        txn.put(dbs.entities, &n2_key.to_ne_bytes(), &enc.row_bytes)?;
        txn.del(dbs.adj, &ref_in_key(EntityKey(999), n2_key, ref_fid))?;
        Ok(())
    })
    .unwrap();

    // Sequence HWM regressions (regressed, corrupt len, and missing):
    eng.run_maintenance_write(|txn, _sc, dbs| {
        txn.put(dbs.sequences, SEQ_ENTITY_KEY, &0u64.to_le_bytes())?;
        txn.put(dbs.sequences, SEQ_REL_KEY, &[1, 2, 3])?;
        Ok(())
    })
    .unwrap();
    {
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        let mm = check_primary_integrity(&ro, &sc, &eng.dbs(), 32).unwrap();
        assert!(mm.iter().any(|m| m.contains("SEQ_ENTITY_KEY (0) < max existing key")), "got {mm:?}");
        assert!(mm.iter().any(|m| m.contains("corrupt SEQ_REL_KEY len")), "got {mm:?}");
    }
    // Corrupt non-8-byte keys in `entities` / `relations` (reachable on corrupt byte-key trees) must
    // report mismatches cleanly instead of panicking on `.try_into().expect("INTEGER_KEY 8B")`:
    let (bad_ent_db, bad_rel_db) = eng
        .run_maintenance_write(|txn, _sc, _dbs| {
            let be = txn.open_subdb("stage1c2b_bad_ent", DbFlags::DEFAULT)?;
            let br = txn.open_subdb("stage1c2b_bad_rel", DbFlags::DEFAULT)?;
            txn.put(be, &[0xAA, 0xBB], b"bad")?;
            txn.put(br, &[0xCC, 0xDD], b"bad")?;
            Ok((be, br))
        })
        .unwrap()
        .0;
    {
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        let mut bad_dbs = eng.dbs();
        bad_dbs.entities = bad_ent_db;
        bad_dbs.relations = bad_rel_db;
        let mm = check_primary_integrity(&ro, &sc, &bad_dbs, 32).unwrap();
        assert!(mm.iter().any(|m| m.contains("primary(entities): invalid key len")), "got {mm:?}");
        assert!(mm.iter().any(|m| m.contains("primary(relations): invalid key len")), "got {mm:?}");
    }
    // Missing `SEQ_ENTITY_KEY` when max_entity_key > 0:
    eng.run_maintenance_write(|txn, _sc, dbs| {
        txn.del(dbs.sequences, SEQ_ENTITY_KEY)?;
        txn.put(dbs.sequences, SEQ_REL_KEY, &0u64.to_le_bytes())?;
        Ok(())
    })
    .unwrap();
    {
        let (ro, sc) = eng.begin_read_pinned().unwrap();
        let mm = check_primary_integrity(&ro, &sc, &eng.dbs(), 32).unwrap();
        assert!(mm.iter().any(|m| m.contains("missing SEQ_ENTITY_KEY")), "got {mm:?}");
        assert!(mm.iter().any(|m| m.contains("SEQ_REL_KEY (0) < max existing key")), "got {mm:?}");
    }

    // Truncated `TAG_ADJ_OUT` value returns `Corrupted` in both `reachable_via` (Link) and `find_outgoing_edges` (Unlink)!
    eng.run_maintenance_write(|txn, _sc, dbs| {
        txn.put(dbs.sequences, SEQ_ENTITY_KEY, &n2_key.0.to_le_bytes())?;
        txn.put(dbs.sequences, SEQ_REL_KEY, &10u64.to_le_bytes())?;
        let key = adj_key(TAG_ADJ_OUT, n1_key, dag_id, RelKey(1));
        txn.put(dbs.adj, &key, &[0x01, 0x02])?;
        Ok(())
    })
    .unwrap();
    let err_reach = eng
        .execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("n2".into()),
            rel_kind: "DAG".into(),
            target: EntityTarget::ExternalId("n1".into()),
            weight: None,
            info: None,
        }])
        .unwrap_err();
    assert_eq!(err_reach.code, ErrorCode::Corrupted);
    let err_unlink = eng
        .execute_batch(&[WireOp::Unlink {
            source: EntityTarget::ExternalId("n1".into()),
            rel_kind: Some("DAG".into()),
            target: None,
        }])
        .unwrap_err();
    assert_eq!(err_unlink.code, ErrorCode::Corrupted);

    // 2. H7: `restore_loaded_entities` & `restore_loaded_relations` constraints.
    let eng2 = open_sim("/sim-stage1c2b-h7");
    eng2.set_schema(&schema).unwrap();

    // Reject duplicate fields in `e.fields`:
    let dup_err = eng2
        .restore_loaded_entities(
            &[LoadedEntitySpec {
                key: EntityKey(1),
                id: "dup-1".into(),
                type_name: "Node".into(),
                trashed: false,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
                fields: vec![
                    ("req_str".into(), CanonicalValue::String("a".into())),
                    ("req_str".into(), CanonicalValue::String("b".into())),
                ],
                extra: BTreeMap::new(),
            }],
            1,
        )
        .unwrap_err();
    assert_eq!(dup_err.code, ErrorCode::ValidationFailed);

    // Reject `Null` on non-nullable field `req_str`:
    let null_err = eng2
        .restore_loaded_entities(
            &[LoadedEntitySpec {
                key: EntityKey(1),
                id: "null-1".into(),
                type_name: "Node".into(),
                trashed: false,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
                fields: vec![("req_str".into(), CanonicalValue::Null)],
                extra: BTreeMap::new(),
            }],
            1,
        )
        .unwrap_err();
    assert_eq!(null_err.code, ErrorCode::ValidationFailed);

    // Restore valid entities (including `Null` on nullable `ref_node`):
    eng2.restore_loaded_entities(
        &[
            LoadedEntitySpec {
                key: EntityKey(1),
                id: "a".into(),
                type_name: "Node".into(),
                trashed: false,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
                fields: vec![("ref_node".into(), CanonicalValue::Null)],
                extra: BTreeMap::new(),
            },
            LoadedEntitySpec {
                key: EntityKey(2),
                id: "b".into(),
                type_name: "Node".into(),
                trashed: false,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
                fields: vec![],
                extra: BTreeMap::new(),
            },
            LoadedEntitySpec {
                key: EntityKey(3),
                id: "c".into(),
                type_name: "Node".into(),
                trashed: false,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
                fields: vec![],
                extra: BTreeMap::new(),
            },
            LoadedEntitySpec {
                key: EntityKey(4),
                id: "t1".into(),
                type_name: "Tag".into(),
                trashed: false,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
                fields: vec![],
                extra: BTreeMap::new(),
            },
        ],
        4,
    )
    .unwrap();

    let mk_rel = |key: u64, kind: &str, src: &str, dst: &str, weight: f64| LoadedRelationSpec {
        key: RelKey(key),
        rel_kind: kind.into(),
        source_id: src.into(),
        target_id: dst.into(),
        weight,
        created_at_ms: 1,
        info: None,
    };
    // Reject non-1.0 weight on unweighted `DAG`:
    assert_eq!(
        eng2.restore_loaded_relations(&[mk_rel(1, "DAG", "a", "b", 2.0)], 1).unwrap_err().code,
        ErrorCode::ValidationFailed
    );
    // Reject endpoint mismatch (`Node -> Tag` on `DAG` which allows only `Node -> Node`):
    assert_eq!(
        eng2.restore_loaded_relations(&[mk_rel(1, "DAG", "a", "t1", 1.0)], 1).unwrap_err().code,
        ErrorCode::EndpointMismatch
    );
    // Reject self-loop cycle and 2-hop cycle on `acyclic: true` `DAG`:
    assert_eq!(
        eng2.restore_loaded_relations(&[mk_rel(1, "DAG", "a", "a", 1.0)], 1).unwrap_err().code,
        ErrorCode::CycleDetected
    );
    assert_eq!(
        eng2.restore_loaded_relations(&[mk_rel(1, "DAG", "a", "b", 1.0), mk_rel(2, "DAG", "b", "a", 1.0)], 2)
            .unwrap_err()
            .code,
        ErrorCode::CycleDetected
    );
    // Reject cardinality violations (`ManyToOne`, `OneToMany`, `OneToOne`) & duplicate edge:
    assert_eq!(
        eng2.restore_loaded_relations(&[mk_rel(1, "M2O", "a", "b", 0.5), mk_rel(2, "M2O", "a", "c", 0.5)], 2)
            .unwrap_err()
            .code,
        ErrorCode::CardinalityViolation
    );
    assert_eq!(
        eng2.restore_loaded_relations(&[mk_rel(1, "O2M", "a", "b", 1.0), mk_rel(2, "O2M", "c", "b", 1.0)], 2)
            .unwrap_err()
            .code,
        ErrorCode::CardinalityViolation
    );
    assert_eq!(
        eng2.restore_loaded_relations(&[mk_rel(1, "O2O", "a", "b", 1.0), mk_rel(2, "O2O", "a", "b", 1.0)], 2)
            .unwrap_err()
            .code,
        ErrorCode::RelationAlreadyExists
    );
    assert_eq!(
        eng2.restore_loaded_relations(&[mk_rel(1, "O2O", "a", "b", 1.0), mk_rel(2, "O2O", "c", "b", 1.0)], 2)
            .unwrap_err()
            .code,
        ErrorCode::CardinalityViolation
    );
    // Valid relations restore cleanly (including weighted `-0.0` normalization and `DAG` `a -> b`):
    eng2.restore_loaded_relations(&[mk_rel(1, "DAG", "a", "b", 1.0), mk_rel(2, "M2O", "a", "c", -0.0)], 2).unwrap();
    let m2o_edges = eng2.relations_out("a", Some("M2O")).unwrap();
    assert_eq!(m2o_edges.len(), 1);
    assert_eq!(m2o_edges[0].weight.to_bits(), 0.0f64.to_bits(), "-0.0 weight must normalize to +0.0");
    let (ro3, sc3) = eng2.begin_read_pinned().unwrap();
    assert!(check_primary_integrity(&ro3, &sc3, &eng2.dbs(), 32).unwrap().is_empty());
    drop(ro3);

    // Also test `WireOp::Link` cardinality violation (kills `TxnCtx::check_cardinality -> Ok(())`)
    // AND truncated `TAG_ADJ_OUT` value on `M2O` `Link` (covers `first_adj_far_in_txn` Corrupted path):
    assert_eq!(
        eng2.execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("a".into()),
            rel_kind: "M2O".into(),
            target: EntityTarget::ExternalId("b".into()),
            weight: Some(1.0f64.to_bits()),
            info: None,
        }])
        .unwrap_err()
        .code,
        ErrorCode::CardinalityViolation
    );
    let a_key = eng2.get_row("a").unwrap().unwrap().key;
    let m2o_id = eng2.schema().relation_by_name("M2O").unwrap().id;
    eng2.run_maintenance_write(|txn, _sc, dbs| {
        txn.put(dbs.adj, &adj_key(TAG_ADJ_OUT, a_key, m2o_id, RelKey(2)), &[0x01])?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        eng2.execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId("a".into()),
            rel_kind: "M2O".into(),
            target: EntityTarget::ExternalId("b".into()),
            weight: Some(1.0f64.to_bits()),
            info: None,
        }])
        .unwrap_err()
        .code,
        ErrorCode::Corrupted
    );

    // Also test `restore_loaded_entities` archived-field fallback (`or_else`) and `UnknownField`
    // (kills `.rev().find(|f| f.name == *fname)` `== -> !=`):
    let mut schema_arch_field = schema.clone();
    schema_arch_field.types.get_mut("Node").unwrap().fields.remove("req_str");
    eng2.set_schema(&schema_arch_field).unwrap();
    eng2.restore_loaded_entities(
        &[LoadedEntitySpec {
            key: EntityKey(10),
            id: "arch-f".into(),
            type_name: "Node".into(),
            trashed: false,
            created_at_ms: 1,
            updated_at_ms: 1,
            trashed_at_ms: 0,
            fields: vec![("req_str".into(), CanonicalValue::String("preserved".into()))],
            extra: BTreeMap::new(),
        }],
        10,
    )
    .unwrap();
    assert_eq!(
        eng2.get_row("arch-f").unwrap().unwrap().fields.get("req_str"),
        Some(&CanonicalValue::String("preserved".into()))
    );
    assert_eq!(
        eng2.restore_loaded_entities(
            &[LoadedEntitySpec {
                key: EntityKey(11),
                id: "bad-f".into(),
                type_name: "Node".into(),
                trashed: false,
                created_at_ms: 1,
                updated_at_ms: 1,
                trashed_at_ms: 0,
                fields: vec![("nonexistent".into(), CanonicalValue::String("x".into()))],
                extra: BTreeMap::new(),
            }],
            11,
        )
        .unwrap_err()
        .code,
        ErrorCode::UnknownField
    );
}

#[test]
fn stage2a_named_index_trees_and_orphaned_staging_tree_reclaim_on_reopen() {
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store.clone(), SimClock::new(1_000)).unwrap();

    let schema: RawSchema = serde_json::from_value(serde_json::json!({
        "types": {
            "Note": {
                "fields": { "title": { "type": "string" } },
                "indexes": { "by_title": { "kind": "value", "fields": ["title"] } }
            }
        }
    }))
    .unwrap();
    let (compiled, _) = eng.set_schema(&schema).unwrap();
    let idx = compiled.indexes[0].clone();
    assert_eq!(idx.tree_gen, 0);
    assert_eq!(idx.tree_name(), format!("idx/{}/0", idx.id.0));

    // 1. Seed active tree and swap_index_tree -> advances tree_gen to 1 and drops old `idx/<id>/0`.
    eng.run_maintenance_write(|txn, _, _| {
        let db = txn.open_subdb(&idx.tree_name(), DbFlags::DEFAULT)?;
        txn.put(db, b"old_k", b"old_v")?;
        Ok(())
    })
    .unwrap();
    eng.swap_index_tree(idx.id, |txn, _, _, _old_db, staging_db| {
        txn.put(staging_db, b"new_k", b"new_v")?;
        Ok(())
    })
    .unwrap();
    let swapped = eng.schema().index_by_id(idx.id).unwrap().clone();
    assert_eq!(swapped.tree_gen, 1);
    assert_eq!(swapped.tree_name(), format!("idx/{}/1", idx.id.0));
    {
        let (ro, _) = eng.begin_read_pinned().unwrap();
        assert!(ro.open_subdb_existing(&idx.tree_name(), DbFlags::DEFAULT).unwrap().is_none());
        let live_db = ro.open_subdb_existing(&swapped.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        assert_eq!(ro.get(live_db, b"new_k").unwrap().as_deref(), Some(b"new_v".as_slice()));
    }

    // 2. Simulate a crash mid-`swap_index_tree_chunked`: orphaned staging tree `idx/<id>/2`
    //    is populated and registered in `META_STAGING_TREES_KEY`, then the engine closes.
    let orphan_name = index_tree_name(idx.id, 2);
    {
        let mut txn = eng.store().begin_write().unwrap();
        let orphan_db = txn.open_subdb(&orphan_name, DbFlags::DEFAULT).unwrap();
        txn.put(orphan_db, b"partial", b"garbage").unwrap();
        write_staging_trees(&mut txn, &eng.dbs(), std::slice::from_ref(&orphan_name)).unwrap();
        txn.commit().unwrap();
    }
    drop(eng);

    // 3. Read-only reopen must succeed WITHOUT mutating or failing when orphaned staging trees exist.
    {
        let eng_ro =
            Engine::open_with_options(store.clone(), SimClock::new(2_000), Arc::new(NoopProjectionSink), true).unwrap();
        let (ro, _) = eng_ro.begin_read_pinned().unwrap();
        assert!(ro.open_subdb_existing(&orphan_name, DbFlags::DEFAULT).unwrap().is_some());
        assert_eq!(read_staging_trees(&ro, &eng_ro.dbs()).unwrap(), vec![orphan_name.clone()]);
    }

    // 4. Writable reopen MUST automatically drop the orphaned staging tree and clear `META_STAGING_TREES_KEY`,
    //    leaving the active generation (`idx/<id>/1`) intact!
    let eng_rw = Engine::open(store.clone(), SimClock::new(3_000)).unwrap();
    {
        let (ro, _) = eng_rw.begin_read_pinned().unwrap();
        assert!(
            ro.open_subdb_existing(&orphan_name, DbFlags::DEFAULT).unwrap().is_none(),
            "writable reopen must reclaim orphaned staging tree"
        );
        assert!(
            read_staging_trees(&ro, &eng_rw.dbs()).unwrap().is_empty(),
            "META_STAGING_TREES_KEY must be cleared after reclamation"
        );
        let live_db = ro.open_subdb_existing(&swapped.tree_name(), DbFlags::DEFAULT).unwrap().unwrap();
        assert_eq!(ro.get(live_db, b"new_k").unwrap().as_deref(), Some(b"new_v".as_slice()));
    }

    // 5. Removing the index via `set_schema` drops its active tree completely (`open_subdb_existing == None`).
    let empty_idx_schema: RawSchema = serde_json::from_value(serde_json::json!({
        "types": { "Note": { "fields": { "title": { "type": "string" } } } }
    }))
    .unwrap();
    eng_rw.set_schema(&empty_idx_schema).unwrap();
    {
        let (ro, _) = eng_rw.begin_read_pinned().unwrap();
        assert!(
            ro.open_subdb_existing(&swapped.tree_name(), DbFlags::DEFAULT).unwrap().is_none(),
            "set_schema removing an index must drop its tree"
        );
    }
}

#[test]
fn stage2a_chunked_swap_cleanup_and_concurrent_reclaim_regression() {
    let store = SimKvStore::default();
    let eng = Engine::open(store.clone(), SimClock::new(1_000)).unwrap();
    let raw: RawSchema = serde_json::from_value(serde_json::json!({
        "types": {
            "Note": {
                "fields": { "title": { "type": "string" } },
                "indexes": { "note_title": { "kind": "value", "fields": ["title"] } }
            }
        }
    }))
    .unwrap();
    let (compiled, _) = eng.set_schema(&raw).unwrap();
    let idx_id = compiled.indexes[0].id;
    // Insert 3 entities so `chunk_size = 1` runs 3 separate chunk commits + final atomic swap.
    let ops: Vec<WireOp> = (1..=3)
        .map(|i| WireOp::Create {
            type_name: "Note".into(),
            external_id: Some(format!("n{i}")),
            fields: vec![("title".into(), CanonicalValue::String(format!("t{i}")))],
        })
        .collect();
    eng.execute_batch(&ops).unwrap();

    // (a) Multi-chunk success: injects an unrelated sibling `"idx/99/0"` into `META_STAGING_TREES_KEY`
    //     during chunk 1, then verifies final swap promotes `idx/<id>/1`, drops `idx/<id>/0`, removes ONLY
    //     `idx/<id>/1` from `META_STAGING_TREES_KEY`, and preserves `"idx/99/0"` (kills `!= -> ==` at final swap!).
    let mut chunk_idx = 0usize;
    let mr = eng
        .swap_index_tree_chunked(
            idx_id,
            1,
            |txn, _, _, _, staging_db| {
                txn.put(staging_db, b"init", b"1")?;
                Ok(())
            },
            |txn, _, dbs, _, staging_db, keys| {
                chunk_idx += 1;
                if chunk_idx == 1 {
                    let mut staged = read_staging_trees(txn, dbs)?;
                    staged.push("idx/99/0".to_string());
                    write_staging_trees(txn, dbs, &staged)?;
                }
                for k in keys {
                    txn.put(staging_db, &k.to_be_bytes(), b"ok")?;
                }
                Ok(())
            },
            |_txn, _dbs, _id| Ok(()),
        )
        .unwrap();
    assert!(mr.seq > 0);
    assert!(chunk_idx >= 3);
    let gen1 = eng.schema().index_by_id(idx_id).unwrap().tree_gen;
    assert_eq!(gen1, 1);
    {
        let (ro, _) = eng.begin_read_pinned().unwrap();
        assert_eq!(read_staging_trees(&ro, &eng.dbs()).unwrap(), vec!["idx/99/0".to_string()]);
        assert!(ro.open_subdb_existing(&index_tree_name(idx_id, 0), DbFlags::DEFAULT).unwrap().is_none());
        let live = ro.open_subdb_existing(&index_tree_name(idx_id, 1), DbFlags::DEFAULT).unwrap().unwrap();
        assert_eq!(ro.get(live, b"init").unwrap().as_deref(), Some(b"1".as_slice()));
        assert_eq!(ro.entries(live).unwrap(), 4); // init + 3 keys
    }

    // (b) Chunk error with sibling: `cleanup_staging` drops our staging tree `idx/<id>/2` and preserves `"idx/88/0"`
    //     in `META_STAGING_TREES_KEY` (kills `!= -> ==` in `cleanup_staging`).
    let mut err_chunks = 0usize;
    let err = eng
        .swap_index_tree_chunked(
            idx_id,
            1,
            |txn, _, _, _, staging_db| {
                txn.put(staging_db, b"staging_marker", b"x")?;
                Ok(())
            },
            |txn, _, dbs, _, _staging_db, _keys| {
                err_chunks += 1;
                if err_chunks == 1 {
                    let mut staged = read_staging_trees(txn, dbs)?;
                    staged.push("idx/88/0".to_string());
                    write_staging_trees(txn, dbs, &staged)?;
                    Ok(())
                } else {
                    Err(ElmdbError::new(ErrorCode::Internal, "injected chunk failure"))
                }
            },
            |_txn, _dbs, _id| Ok(()),
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal);
    {
        let (ro, _) = eng.begin_read_pinned().unwrap();
        assert!(ro.open_subdb_existing(&index_tree_name(idx_id, 2), DbFlags::DEFAULT).unwrap().is_none());
        assert_eq!(read_staging_trees(&ro, &eng.dbs()).unwrap(), vec!["idx/88/0".to_string()]);
    }

    // (b2) Single-entry chunk error (NO sibling in `META_STAGING_TREES_KEY`): `cleanup_staging`
    //      MUST still recognize `is_tracked_staging == true`, drop `idx/<id>/2`, and clear
    //      `META_STAGING_TREES_KEY` (kills `== -> !=` on `is_tracked_staging`!).
    let err_single = eng
        .swap_index_tree_chunked(
            idx_id,
            1,
            |txn, _, _, _, staging_db| {
                txn.put(staging_db, b"single_marker", b"y")?;
                Ok(())
            },
            |_txn, _, _dbs, _, _staging_db, _keys| Err(ElmdbError::new(ErrorCode::Internal, "immediate failure")),
            |_txn, _dbs, _id| Ok(()),
        )
        .unwrap_err();
    assert_eq!(err_single.code, ErrorCode::Internal);
    {
        let (ro, _) = eng.begin_read_pinned().unwrap();
        assert!(
            ro.open_subdb_existing(&index_tree_name(idx_id, 2), DbFlags::DEFAULT).unwrap().is_none(),
            "single-entry cleanup_staging must drop staging tree"
        );
        assert!(
            read_staging_trees(&ro, &eng.dbs()).unwrap().is_empty(),
            "single-entry cleanup_staging must clear META_STAGING_TREES_KEY"
        );
    }

    // (c) Critical #1 regression: a concurrent `swap_index_tree` promotes `idx/<id>/2` as live while
    //     chunked rebuild is between chunks (even if `idx/<id>/2` appears in `META_STAGING_TREES_KEY`);
    //     `cleanup_staging` AND `reclaim_staging_trees` MUST NOT drop live `idx/<id>/2`!
    let mut promoted_mid_chunk = false;
    let mut init_calls_c = 0usize;
    let mut saw_live_gen2_after_cleanup = false;
    let res_c = eng.swap_index_tree_chunked(
        idx_id,
        1,
        |txn, _, dbs, _, _staging_db| {
            init_calls_c += 1;
            if init_calls_c == 2 {
                // Attempt 1's `cleanup_staging("idx/<id>/2")` has JUST run before Attempt 2 began!
                // Directly verify it spared live `idx/<id>/2` (and its data) while clearing `staging_trees`.
                let live2 = txn
                    .open_subdb_existing(&index_tree_name(idx_id, 2), DbFlags::DEFAULT)?
                    .expect("cleanup_staging must NOT drop concurrently promoted live tree idx/<id>/2");
                assert_eq!(txn.get(live2, b"live_data")?.as_deref(), Some(b"precious".as_slice()));
                assert!(read_staging_trees(txn, dbs)?.is_empty());
                saw_live_gen2_after_cleanup = true;
            }
            Ok(())
        },
        |txn, _, dbs, _, staging_db, keys| {
            if !promoted_mid_chunk {
                promoted_mid_chunk = true;
                // Simulate another writer promoting `idx/<id>/2` to live AND leaving it in `staging_trees`.
                let mut live_schema = load_schema(txn, dbs)?;
                let pos = live_schema.indexes.iter().position(|i| i.id == idx_id).unwrap();
                live_schema.indexes[pos].tree_gen = 2;
                live_schema.epoch += 1;
                let bytes = serde_json::to_vec(&live_schema).unwrap();
                txn.put(dbs.meta, META_SCHEMA_KEY, &bytes)?;
                txn.put(dbs.meta, META_SCHEMA_EPOCH_KEY, &live_schema.epoch.to_le_bytes())?;
                txn.put(staging_db, b"live_data", b"precious")?;
                for k in keys {
                    txn.put(staging_db, &k.to_be_bytes(), b"v")?;
                }
                Ok(())
            } else {
                Ok(())
            }
        },
        |_txn, _dbs, _id| Ok(()),
    );
    assert!(res_c.is_ok(), "retry after concurrent promotion should succeed: {res_c:?}");
    assert!(saw_live_gen2_after_cleanup, "must have verified live gen 2 survived cleanup_staging");
    assert_eq!(eng.schema().index_by_id(idx_id).unwrap().tree_gen, 3);
    {
        // Directly test `reclaim_staging_trees` spares live gen 3 while dropping an orphan!
        let live_name = index_tree_name(idx_id, 3);
        let orphan_name = "idx/777/0".to_string();
        let mut txn = eng.store().begin_write().unwrap();
        let o = txn.open_subdb(&orphan_name, DbFlags::DEFAULT).unwrap();
        txn.put(o, b"o", b"1").unwrap();
        write_staging_trees(&mut txn, &eng.dbs(), &[live_name.clone(), orphan_name.clone()]).unwrap();
        let schema = load_schema(&txn, &eng.dbs()).unwrap();
        reclaim_staging_trees(&mut txn, &eng.dbs(), &schema).unwrap();
        txn.commit().unwrap();

        let (ro, _) = eng.begin_read_pinned().unwrap();
        assert!(ro.open_subdb_existing(&live_name, DbFlags::DEFAULT).unwrap().is_some(), "live tree must be spared");
        assert!(ro.open_subdb_existing(&orphan_name, DbFlags::DEFAULT).unwrap().is_none(), "orphan must be dropped");
        assert!(read_staging_trees(&ro, &eng.dbs()).unwrap().is_empty());
    }

    // (d) Critical #2 regression: mid-chunked rebuild, a concurrent opener reclaims `idx/<id>/4`
    //     via `commit_staging_chunk` (without bumping `commit_seq` or `schema_epoch`). Next chunk must
    //     detect missing staging entry / dropped tree and retry from scratch so ALL 3 entities end up in gen 4!
    let mut reclaimed_once = false;
    let mut attempt_chunks = 0usize;
    eng.swap_index_tree_chunked(
        idx_id,
        1,
        |txn, _, _, _, staging_db| {
            txn.put(staging_db, b"header", b"complete")?;
            Ok(())
        },
        |txn, _, dbs, _, staging_db, keys| {
            attempt_chunks += 1;
            for k in keys {
                txn.put(staging_db, &k.to_be_bytes(), b"row")?;
            }
            if !reclaimed_once {
                reclaimed_once = true;
                // Simulate concurrent `reclaim_staging_trees` dropping `idx/<id>/4` and clearing
                // `META_STAGING_TREES_KEY` without changing `commit_seq` or `schema_epoch`!
                let staging_name = index_tree_name(idx_id, 4);
                let _ = txn.drop_subdb(&staging_name)?;
                let _ = txn.del(dbs.meta, META_STAGING_TREES_KEY)?;
            }
            Ok(())
        },
        |_txn, _dbs, _id| Ok(()),
    )
    .unwrap();
    assert!(attempt_chunks >= 4, "chunked rebuild must have retried from scratch after silent reclaim");
    let gen4 = eng.schema().index_by_id(idx_id).unwrap().tree_gen;
    assert_eq!(gen4, 4);
    {
        let (ro, _) = eng.begin_read_pinned().unwrap();
        let live = ro.open_subdb_existing(&index_tree_name(idx_id, 4), DbFlags::DEFAULT).unwrap().unwrap();
        assert_eq!(
            ro.get(live, b"header").unwrap().as_deref(),
            Some(b"complete".as_slice()),
            "retried rebuild must re-run init and populate all rows (never promote a truncated tree)"
        );
        assert_eq!(ro.entries(live).unwrap(), 4); // header + all 3 entities
    }
}

#[test]
fn stage3a_partial_write_blob_skip_multi_op_deltas_hooks_and_index_guards() {
    use crate::catalog::{RawField, RawFieldKind, RawIndex, RawIndexKind, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::{KvBytes, KvRead, KvStore, KvWrite, LockScopeId, StorageError, SubDbHandle};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    // Counting wrapper over `SimKvStore` that counts `dbs.blobs` point gets without `op-counts`.
    #[derive(Clone)]
    struct BlobCountingStore {
        inner: SimKvStore,
        blobs_db: Arc<Mutex<Option<SubDbHandle>>>,
        blob_gets: Arc<AtomicU64>,
    }
    struct BlobCountingRo<'a> {
        inner: <SimKvStore as KvStore>::RoTxn<'a>,
    }
    struct BlobCountingRw {
        inner: <SimKvStore as KvStore>::RwTxn,
        blobs_db: Arc<Mutex<Option<SubDbHandle>>>,
        blob_gets: Arc<AtomicU64>,
    }
    impl KvRead for BlobCountingRo<'_> {
        type Cursor<'b>
            = <<SimKvStore as KvStore>::RoTxn<'static> as KvRead>::Cursor<'b>
        where
            Self: 'b;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            self.inner.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }
    }
    impl KvRead for BlobCountingRw {
        type Cursor<'b>
            = <<SimKvStore as KvStore>::RwTxn as KvRead>::Cursor<'b>
        where
            Self: 'b;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
            if *self.blobs_db.lock().unwrap() == Some(db) {
                self.blob_gets.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: DbFlags,
        ) -> std::result::Result<Option<SubDbHandle>, StorageError> {
            self.inner.open_subdb_existing(name, flags)
        }
        fn is_integer_key(&self, db: SubDbHandle) -> std::result::Result<bool, StorageError> {
            self.inner.is_integer_key(db)
        }
        fn txnid(&self) -> u64 {
            self.inner.txnid()
        }
    }
    impl KvMut for BlobCountingRw {
        fn open_subdb(&mut self, name: &str, flags: DbFlags) -> std::result::Result<SubDbHandle, StorageError> {
            let h = self.inner.open_subdb(name, flags)?;
            if name == "blobs" {
                *self.blobs_db.lock().unwrap() = Some(h);
            }
            Ok(h)
        }
        fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<(), StorageError> {
            self.inner.put(db, key, val)
        }
        fn put_no_overwrite(
            &mut self,
            db: SubDbHandle,
            key: &[u8],
            val: &[u8],
        ) -> std::result::Result<bool, StorageError> {
            self.inner.put_no_overwrite(db, key, val)
        }
        fn del(&mut self, db: SubDbHandle, key: &[u8]) -> std::result::Result<bool, StorageError> {
            self.inner.del(db, key)
        }
        fn truncate(&mut self, db: SubDbHandle) -> std::result::Result<(), StorageError> {
            self.inner.truncate(db)
        }
    }
    impl KvWrite for BlobCountingRw {
        fn started_non_empty(&mut self) -> std::result::Result<bool, StorageError> {
            self.inner.started_non_empty()
        }
        fn begin_savepoint(&mut self) -> std::result::Result<u32, StorageError> {
            self.inner.begin_savepoint()
        }
        fn commit_savepoint(&mut self, depth: u32) -> std::result::Result<(), StorageError> {
            self.inner.commit_savepoint(depth)
        }
        fn abort_savepoint(&mut self, depth: u32) -> std::result::Result<(), StorageError> {
            self.inner.abort_savepoint(depth)
        }
        fn savepoint_depth(&self) -> u32 {
            self.inner.savepoint_depth()
        }
        fn commit(self) -> std::result::Result<CommitReceipt, StorageError> {
            self.inner.commit()
        }
        fn abort(self) {
            self.inner.abort()
        }
    }
    impl KvStore for BlobCountingStore {
        type RoTxn<'a> = BlobCountingRo<'a>;
        type DirectRoTxn<'a> = BlobCountingRo<'a>;
        type RwTxn = BlobCountingRw;
        fn begin_read(&self) -> std::result::Result<Self::RoTxn<'_>, StorageError> {
            Ok(BlobCountingRo { inner: self.inner.begin_read()? })
        }
        fn with_read<R, E, F>(&self, f: F) -> std::result::Result<R, E>
        where
            E: From<StorageError>,
            F: for<'a> FnOnce(&Self::DirectRoTxn<'a>) -> std::result::Result<R, E>,
        {
            let ro = self.begin_read().map_err(E::from)?;
            f(&ro)
        }
        fn staging_lease(&self) -> std::result::Result<impl Sized + '_, StorageError> {
            self.inner.staging_lease()
        }
        fn try_staging_reclaim(&self) -> std::result::Result<Option<impl Sized + '_>, StorageError> {
            self.inner.try_staging_reclaim()
        }
        fn begin_write(&self) -> std::result::Result<Self::RwTxn, StorageError> {
            Ok(BlobCountingRw {
                inner: self.inner.begin_write()?,
                blobs_db: Arc::clone(&self.blobs_db),
                blob_gets: Arc::clone(&self.blob_gets),
            })
        }
        fn sync(&self) -> std::result::Result<(), StorageError> {
            self.inner.sync()
        }
        fn lock_scope_id(&self) -> LockScopeId {
            self.inner.lock_scope_id()
        }
        fn last_txnid(&self) -> std::result::Result<u64, StorageError> {
            self.inner.last_txnid()
        }
        fn page_size(&self) -> usize {
            self.inner.page_size()
        }
        fn has_user_trees(&self, ro: &Self::DirectRoTxn<'_>) -> std::result::Result<bool, StorageError> {
            self.inner.has_user_trees(&ro.inner)
        }
    }

    let blobs_db = Arc::new(Mutex::new(None));
    let blob_gets = Arc::new(AtomicU64::new(0));
    let store = BlobCountingStore {
        inner: SimKvStore::new(SimKvConfig::default()),
        blobs_db: Arc::clone(&blobs_db),
        blob_gets: Arc::clone(&blob_gets),
    };
    let eng = Engine::open(store, SimClock::new(1000)).unwrap();

    let schema = RawSchema {
        types: BTreeMap::from([
            (
                "Rec".into(),
                RawType {
                    fields: BTreeMap::from([
                        ("counter".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false }),
                        ("opt".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("blob".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("idx_val".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("idx_ord".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("idx_txt".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("idx_tri".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("idx_vec".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("p1".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("p2".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("p3".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("p4".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        (
                            "refs".into(),
                            RawField {
                                kind: RawFieldKind::List {
                                    of: Box::new(RawFieldKind::Ref {
                                        to: vec!["Other".into()],
                                        on_delete: OnDeletePolicy::AllowDangling,
                                    }),
                                },
                                optional: true,
                                nullable: false,
                            },
                        ),
                    ]),
                    indexes: BTreeMap::from([
                        (
                            "iv".into(),
                            RawIndex {
                                kind: RawIndexKind::Value {
                                    fields: vec!["idx_val".into()],
                                    unique: false,
                                    store_ext_id: true,
                                    include: vec![],
                                    preview_field: None,
                                },
                            },
                        ),
                        (
                            "io".into(),
                            RawIndex {
                                kind: RawIndexKind::Order {
                                    field: "idx_ord".into(),
                                    locale: "en".into(),
                                    store_ext_id: true,
                                },
                            },
                        ),
                        ("it".into(), RawIndex { kind: RawIndexKind::Text { fields: vec![("idx_txt".into(), 1)] } }),
                        ("ig".into(), RawIndex { kind: RawIndexKind::Trigram { fields: vec!["idx_tri".into()] } }),
                        (
                            "ie".into(),
                            RawIndex {
                                kind: RawIndexKind::Vector {
                                    fields: vec!["idx_vec".into()],
                                    dims: 4,
                                    quantization: "sq8".into(),
                                },
                            },
                        ),
                    ]),
                    ..Default::default()
                },
            ),
            (
                "Other".into(),
                RawType {
                    fields: BTreeMap::from([
                        ("blob".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false }),
                        ("n".into(), RawField { kind: RawFieldKind::Integer, optional: true, nullable: false }),
                    ]),
                    indexes: BTreeMap::from([
                        // Sibling type indexes `blob` (same field name/id risk if `idx.type_id != tdef.id` mutated!)
                        (
                            "other_val".into(),
                            RawIndex {
                                kind: RawIndexKind::Value {
                                    fields: vec!["blob".into()],
                                    unique: false,
                                    store_ext_id: true,
                                    include: vec![],
                                    preview_field: None,
                                },
                            },
                        ),
                    ]),
                    ..Default::default()
                },
            ),
        ]),
        relations: BTreeMap::new(),
    };
    eng.set_schema(&schema).unwrap();

    let big_a = "A".repeat(16 * 1024);
    let big_b = "B".repeat(16 * 1024);
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Rec".into(),
            external_id: Some("r1".into()),
            fields: vec![
                ("counter".into(), CanonicalValue::Int(1)),
                ("opt".into(), CanonicalValue::String("hi".into())),
                ("blob".into(), CanonicalValue::String(big_a.clone())),
            ],
        },
        WireOp::Create {
            type_name: "Other".into(),
            external_id: Some("o1".into()),
            fields: vec![("n".into(), CanonicalValue::Int(1))],
        },
    ])
    .unwrap();

    let f_blob = eng.schema().type_by_name("Rec").unwrap().field_by_name("blob").unwrap().id;

    // 1. Scalar Patch & Unset on `r1` skip the untouched 16 KiB unindexed `blob` (0 blob_gets!)
    //    AND preserve exact `after.header.field_count` (kills `+ -> -` and `+ -> *` in Patch & Unset!).
    blob_gets.store(0, Ordering::Relaxed);
    let out_patch = eng
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("r1".into()),
            fields: vec![("counter".into(), CanonicalValue::Int(2))],
        }])
        .unwrap();
    assert_eq!(blob_gets.load(Ordering::Relaxed), 0, "untouched unindexed >4KiB blob must do 0 blob_gets");
    assert_eq!(out_patch.summary.as_ref().unwrap().entity_deltas[0].after.as_ref().unwrap().header.field_count, 3);

    blob_gets.store(0, Ordering::Relaxed);
    let out_unset = eng
        .execute_batch(&[WireOp::Unset { target: EntityTarget::ExternalId("r1".into()), fields: vec!["opt".into()] }])
        .unwrap();
    assert_eq!(blob_gets.load(Ordering::Relaxed), 0, "Unset of scalar must do 0 blob_gets");
    assert_eq!(out_unset.summary.as_ref().unwrap().entity_deltas[0].after.as_ref().unwrap().header.field_count, 2);

    // 2. H1 regression: multi-op batches `[Patch(counter), Patch(blob)]` and `[Patch(blob), Patch(counter)]`
    //    MUST preserve complete `EntityDelta.before` AND `EntityDelta.after`!
    let out_m1 = eng
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("r1".into()),
                fields: vec![("counter".into(), CanonicalValue::Int(3))],
            },
            WireOp::Patch {
                target: EntityTarget::ExternalId("r1".into()),
                fields: vec![("blob".into(), CanonicalValue::String(big_b.clone()))],
            },
        ])
        .unwrap();
    let d_m1 = &out_m1.summary.as_ref().unwrap().entity_deltas[0];
    assert_eq!(d_m1.before.as_ref().unwrap().fields.get(&f_blob), Some(&CanonicalValue::String(big_a.clone())));
    assert_eq!(d_m1.after.as_ref().unwrap().fields.get(&f_blob), Some(&CanonicalValue::String(big_b.clone())));

    blob_gets.store(0, Ordering::Relaxed);
    let out_m2 = eng
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("r1".into()),
                fields: vec![("blob".into(), CanonicalValue::String(big_a.clone()))],
            },
            WireOp::Patch {
                target: EntityTarget::ExternalId("r1".into()),
                fields: vec![("counter".into(), CanonicalValue::Int(4))],
            },
        ])
        .unwrap();
    assert_eq!(blob_gets.load(Ordering::Relaxed), 1, "the scalar patch must reuse the preceding blob change");
    let d_m2 = &out_m2.summary.as_ref().unwrap().entity_deltas[0];
    assert_eq!(d_m2.before.as_ref().unwrap().fields.get(&f_blob), Some(&CanonicalValue::String(big_b)));
    assert_eq!(d_m2.after.as_ref().unwrap().fields.get(&f_blob), Some(&CanonicalValue::String(big_a.clone())));

    // 2b. Multi-op batch adding a previously-absent optional field `opt` in op 1 then patching `counter` in op 2:
    //     `d.before` MUST NOT gain `opt` (kills `&& -> ||` in `DeltaBatch::record_entity` backfill!).
    let f_opt = eng.schema().type_by_name("Rec").unwrap().field_by_name("opt").unwrap().id;
    let out_m3 = eng
        .execute_batch(&[
            WireOp::Patch {
                target: EntityTarget::ExternalId("r1".into()),
                fields: vec![("opt".into(), CanonicalValue::String("re-added".into()))],
            },
            WireOp::Patch {
                target: EntityTarget::ExternalId("r1".into()),
                fields: vec![("counter".into(), CanonicalValue::Int(6))],
            },
        ])
        .unwrap();
    let d_m3 = &out_m3.summary.as_ref().unwrap().entity_deltas[0];
    assert!(!d_m3.before.as_ref().unwrap().fields.contains_key(&f_opt), "absent field must not be backfilled");
    assert_eq!(d_m3.after.as_ref().unwrap().fields.get(&f_opt), Some(&CanonicalValue::String("re-added".into())));

    // 3. H2 regression: a `beforeCommit` hook registered ONLY on `Other` must still force full
    //    blob decoding for `Rec` in the same transaction so the hook sees complete `entity_deltas`!
    let other_tid = eng.schema().type_by_name("Other").unwrap().id;
    let mut other_mask = TypeMask::empty();
    other_mask.insert(other_tid);
    let saw_rec_blob = Arc::new(AtomicU64::new(0));
    let saw_clone = Arc::clone(&saw_rec_blob);
    let hook_id = eng.register_before_commit(BeforeCommitHook {
        wants: other_mask,
        callback: Arc::new(move |ctx| {
            for d in ctx.entity_deltas() {
                if let Some(a) = &d.after
                    && a.header.ext_id == "r1"
                    && a.fields.contains_key(&f_blob)
                {
                    saw_clone.fetch_add(1, Ordering::Relaxed);
                }
            }
            Ok(())
        }),
    });
    blob_gets.store(0, Ordering::Relaxed);
    eng.execute_batch(&[
        WireOp::Patch {
            target: EntityTarget::ExternalId("r1".into()),
            fields: vec![("counter".into(), CanonicalValue::Int(5))],
        },
        WireOp::Patch {
            target: EntityTarget::ExternalId("o1".into()),
            fields: vec![("n".into(), CanonicalValue::Int(2))],
        },
    ])
    .unwrap();
    assert_eq!(saw_rec_blob.load(Ordering::Relaxed), 1, "cross-type hook must see full Rec blob");
    assert!(blob_gets.load(Ordering::Relaxed) >= 1, "active hook must disable blob skipping");
    assert!(eng.unregister_before_commit(hook_id));

    // 4. Every indexed field (`Value`, `Order`, `Text`, `Trigram`, `Vector`) and `List<Ref>`
    //    must NEVER be skipped (kills `delete match arm` and `!fd.kind.contains_ref()` mutants!).
    for (idx_field_name, id_suffix) in
        [("idx_val", "iv"), ("idx_ord", "io"), ("idx_txt", "it"), ("idx_tri", "ig"), ("idx_vec", "ie")]
    {
        let eid = format!("r-{id_suffix}");
        eng.execute_batch(&[WireOp::Create {
            type_name: "Rec".into(),
            external_id: Some(eid.clone()),
            fields: vec![
                ("counter".into(), CanonicalValue::Int(1)),
                (idx_field_name.into(), CanonicalValue::String("Z".repeat(8192))),
            ],
        }])
        .unwrap();
        blob_gets.store(0, Ordering::Relaxed);
        eng.execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId(eid),
            fields: vec![("counter".into(), CanonicalValue::Int(2))],
        }])
        .unwrap();
        assert!(blob_gets.load(Ordering::Relaxed) >= 1, "indexed blob field '{idx_field_name}' must NOT be skipped");
    }

    // `List<Ref>` > 4 KiB blob must NOT be skipped!
    let many_refs: Vec<CanonicalValue> = (0..600).map(|_| CanonicalValue::String("o1".into())).collect();
    eng.execute_batch(&[WireOp::Create {
        type_name: "Rec".into(),
        external_id: Some("r-refs".into()),
        fields: vec![("counter".into(), CanonicalValue::Int(1)), ("refs".into(), CanonicalValue::Array(many_refs))],
    }])
    .unwrap();
    blob_gets.store(0, Ordering::Relaxed);
    eng.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("r-refs".into()),
        fields: vec![("counter".into(), CanonicalValue::Int(2))],
    }])
    .unwrap();
    assert!(blob_gets.load(Ordering::Relaxed) >= 1, "List<Ref> >4KiB blob must NOT be skipped");

    // Touching the blob field directly must load it (`!unskippable.contains(fid)` / `f.name == fname`).
    blob_gets.store(0, Ordering::Relaxed);
    eng.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("r1".into()),
        fields: vec![("blob".into(), CanonicalValue::String("small".into()))],
    }])
    .unwrap();
    assert!(blob_gets.load(Ordering::Relaxed) >= 1, "touched blob field must be loaded");

    // 5. Forced-spilled unindexed field at exact `orig_len == INLINE_BLOB_THRESHOLD` (4096 B = 5 B wire hdr + 4091 B string):
    //    must NOT be skipped (kills `orig_len > INLINE_BLOB_THRESHOLD` `> -> >=` in `decode_row_for_partial_write`!).
    eng.execute_batch(&[WireOp::Create {
        type_name: "Rec".into(),
        external_id: Some("r-exact-4096".into()),
        fields: vec![
            ("counter".into(), CanonicalValue::Int(1)),
            ("blob".into(), CanonicalValue::String("S".repeat(4091))),
            ("p1".into(), CanonicalValue::String("P".repeat(3800))),
            ("p2".into(), CanonicalValue::String("P".repeat(3800))),
            ("p3".into(), CanonicalValue::String("P".repeat(3800))),
            ("p4".into(), CanonicalValue::String("P".repeat(3800))),
        ],
    }])
    .unwrap();
    blob_gets.store(0, Ordering::Relaxed);
    eng.execute_batch(&[WireOp::Patch {
        target: EntityTarget::ExternalId("r-exact-4096".into()),
        fields: vec![("counter".into(), CanonicalValue::Int(2))],
    }])
    .unwrap();
    assert!(blob_gets.load(Ordering::Relaxed) >= 1, "exact 4096 B forced-spill blob must be loaded, not skipped");

    // 6. `rename_type(..., true)` skips untouched > 4 KiB blobs on non-`store_ext_id`/non-ref fields
    //    while loading blobs when required by `Value { store_ext_id: true, fields, include, preview_field }`,
    //    `Order { store_ext_id: true }`, `List<Ref>`, or forced-spilled `<= 4096 B` blobs!
    let created_auto = eng
        .execute_batch(&[WireOp::Create {
            type_name: "Rec".into(),
            external_id: None,
            fields: vec![
                ("counter".into(), CanonicalValue::Int(9)),
                ("blob".into(), CanonicalValue::String("B".repeat(12_000))),
            ],
        }])
        .unwrap()
        .created_ids;
    assert_eq!(created_auto.len(), 1);
    let old_auto_id = &created_auto[0];
    let suffix = old_auto_id.strip_prefix("Rec-").expect("Rec- prefix");
    blob_gets.store(0, Ordering::Relaxed);
    eng.rename_type("Rec", "RecRenamed", true).unwrap();
    assert_eq!(
        blob_gets.load(Ordering::Relaxed),
        0,
        "rename_type(..., true) must skip untouched >4 KiB blobs on non-store_ext_id fields even when sibling Other.blob shares FieldId"
    );
    let renamed_row = eng.get_row(&format!("RecRenamed-{suffix}")).unwrap().expect("renamed row");
    assert_eq!(renamed_row.fields.get("blob"), Some(&CanonicalValue::String("B".repeat(12_000))));

    // Expand `RecRenamed`'s `iv` index to include `inc_blob` (`preview_field: ("inc_blob", 32)`) so
    // every `unskippable` arm (`fields`, `include`, `Order`, `List<Ref>`, and `== 4096 B`) is verified
    // on auto-ID rows!
    let mut schema = schema;
    let mut rec_ty = schema.types.remove("Rec").unwrap();
    rec_ty.fields.insert("inc_blob".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    rec_ty.indexes.insert(
        "iv".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["idx_val".into()],
                unique: false,
                store_ext_id: true,
                include: vec!["inc_blob".into()],
                preview_field: Some(("inc_blob".into(), 32)),
            },
        },
    );
    schema.types.insert("RecRenamed".into(), rec_ty);
    eng.set_schema(&schema).unwrap();

    // Helper: create one auto-ID row on `cur_name`, run `rename_type(cur_name, next_name, true)`,
    // assert `blob_gets >= 1` for that row, and destroy it so each subsequent sub-case isolates its own field!
    let mut cur_type = "RecRenamed".to_owned();
    let many_refs = CanonicalValue::Array((0..900).map(|_| CanonicalValue::String("o1".into())).collect());
    let cases: [(&str, Vec<(&str, CanonicalValue)>); 5] = [
        ("RecVal", vec![("counter", CanonicalValue::Int(1)), ("idx_val", CanonicalValue::String("V".repeat(10_000)))]),
        (
            "RecInc",
            vec![
                ("counter", CanonicalValue::Int(1)),
                ("idx_val", CanonicalValue::String("k".into())),
                ("inc_blob", CanonicalValue::String("I".repeat(10_000))),
            ],
        ),
        ("RecOrd", vec![("counter", CanonicalValue::Int(1)), ("idx_ord", CanonicalValue::String("O".repeat(10_000)))]),
        ("RecRefs", vec![("counter", CanonicalValue::Int(1)), ("refs", many_refs)]),
        (
            "Rec4096",
            vec![
                ("counter", CanonicalValue::Int(1)),
                ("blob", CanonicalValue::String("S".repeat(4091))),
                ("p1", CanonicalValue::String("P".repeat(3800))),
                ("p2", CanonicalValue::String("P".repeat(3800))),
                ("p3", CanonicalValue::String("P".repeat(3800))),
                ("p4", CanonicalValue::String("P".repeat(3800))),
            ],
        ),
    ];
    // Destroy the earlier `RecRenamed-<suffix>` row first so each case measures purely its own auto-ID row.
    eng.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId(format!("RecRenamed-{suffix}")) }]).unwrap();
    for (next_type, fields) in cases {
        let created = eng
            .execute_batch(&[WireOp::Create {
                type_name: cur_type.clone(),
                external_id: None,
                fields: fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            }])
            .unwrap()
            .created_ids;
        let auto_suffix = created[0].strip_prefix(&format!("{cur_type}-")).unwrap().to_owned();
        blob_gets.store(0, Ordering::Relaxed);
        eng.rename_type(&cur_type, next_type, true).unwrap();
        assert!(
            blob_gets.load(Ordering::Relaxed) >= 1,
            "rename_type({cur_type} -> {next_type}, true) must load unskippable/ref/<=4096B blob"
        );
        eng.execute_batch(&[WireOp::Destroy {
            target: EntityTarget::ExternalId(format!("{next_type}-{auto_suffix}")),
        }])
        .unwrap();
        cur_type = next_type.to_owned();
    }
}

#[test]
fn m1_primary_integrity_checks_adj_empty_values_and_embeddings_and_destroy_purges_embeddings() {
    use crate::{RawIndex, RawIndexKind, RawRelation};

    let store = SimKvStore::new(SimKvConfig::default());
    // Open WITHOUT VectorProjection (`NoopProjectionSink`) to prove `WireOp::Destroy` directly
    // cleans `dbs.embeddings` even if a vector projection is degraded/failed/unregistered!
    let eng = Engine::open(store.clone(), SimClock::new(1_000)).unwrap();
    eng.set_schema(&RawSchema {
        types: BTreeMap::from([
            (
                "Doc".into(),
                RawType {
                    fields: BTreeMap::from([
                        ("title".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false }),
                        (
                            "peer".into(),
                            RawField {
                                kind: RawFieldKind::Ref {
                                    to: vec!["Doc".into()],
                                    on_delete: OnDeletePolicy::AllowDangling,
                                },
                                optional: true,
                                nullable: false,
                            },
                        ),
                    ]),
                    indexes: BTreeMap::from([(
                        "vec_idx".into(),
                        RawIndex {
                            kind: RawIndexKind::Vector {
                                fields: vec!["title".into()],
                                dims: 2,
                                quantization: "f32".into(),
                            },
                        },
                    )]),
                    ..Default::default()
                },
            ),
            (
                "Other".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "v".into(),
                        RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                    )]),
                    ..Default::default()
                },
            ),
        ]),
        relations: BTreeMap::from([(
            "Rel".into(),
            RawRelation {
                cardinality: Cardinality::ManyToMany,
                acyclic: false,
                weighted: false,
                endpoints: vec![],
                declared_by: None,
            },
        )]),
    })
    .unwrap();

    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("title".into(), CanonicalValue::String("one".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d2".into()),
            fields: vec![
                ("title".into(), CanonicalValue::String("two".into())),
                ("peer".into(), CanonicalValue::String("d1".into())),
            ],
        },
        WireOp::Create {
            type_name: "Other".into(),
            external_id: Some("o1".into()),
            fields: vec![("v".into(), CanonicalValue::String("other".into()))],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: "Rel".into(),
            target: EntityTarget::ExternalId("d2".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();

    let d1_ek = eng.get_row("d1").unwrap().unwrap().key;
    let d2_ek = eng.get_row("d2").unwrap().unwrap().key;
    let o1_ek = eng.get_row("o1").unwrap().unwrap().key;
    let sc = eng.schema();
    let idx_id = sc.indexes[0].id;
    let doc_tid = sc.type_by_name("Doc").unwrap().id;
    let peer_fid = sc.type_by_name("Doc").unwrap().field_by_name("peer").unwrap().id;
    let rel_id = sc.relation_by_name("Rel").unwrap().id;

    let make_emb_payload = |gen_id: u64, dims: u32, vals: &[f32]| -> Vec<u8> {
        let mut out = Vec::with_capacity(12 + vals.len() * 4);
        out.extend_from_slice(&gen_id.to_le_bytes());
        out.extend_from_slice(&dims.to_le_bytes());
        for &f in vals {
            out.extend_from_slice(&f.to_le_bytes());
        }
        out
    };
    let make_emb_key = |iid: u32, ek: EntityKey, chunk: u32| -> [u8; 16] {
        let mut k = [0u8; 16];
        k[0..4].copy_from_slice(&iid.to_be_bytes());
        k[4..12].copy_from_slice(&ek.to_be_bytes());
        k[12..16].copy_from_slice(&chunk.to_be_bytes());
        k
    };

    // Seed valid primary embeddings on `d1` AND `d2`, then `Destroy("d1")` and verify `d1`'s
    // embeddings are purged while `d2`'s valid embedding passes `check_primary_integrity` cleanly!
    eng.run_maintenance_write(|txn, _sc, dbs| {
        txn.put(dbs.embeddings, &make_emb_key(idx_id.0, d1_ek, 0), &make_emb_payload(1, 2, &[1.0, 0.0]))?;
        txn.put(dbs.embeddings, &make_emb_key(idx_id.0, d1_ek, 1), &make_emb_payload(2, 2, &[0.0, 1.0]))?;
        txn.put(dbs.embeddings, &make_emb_key(idx_id.0, d2_ek, 0), &make_emb_payload(1, 2, &[0.6, 0.8]))?;
        Ok(())
    })
    .unwrap();
    eng.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("d1".into()) }]).unwrap();
    let clean_after_destroy = eng.with_read_pinned(|ro, sc| check_primary_integrity(ro, sc, &eng.dbs(), 32)).unwrap();
    assert!(
        clean_after_destroy.is_empty(),
        "Destroy must purge d1 dbs.embeddings while valid d2 embedding passes cleanly: {clean_after_destroy:?}"
    );

    // Re-create `d1` + link + ref so we can corrupt non-empty values on `TAG_ADJ_BY_KIND`, `TAG_REF_IN`,
    // and `TAG_TYPE_LIVE` plus corrupt/orphan `dbs.embeddings` rows!
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d1".into()),
            fields: vec![("title".into(), CanonicalValue::String("one-again".into()))],
        },
        WireOp::Patch {
            target: EntityTarget::ExternalId("d2".into()),
            fields: vec![("peer".into(), CanonicalValue::String("d1".into()))],
        },
        WireOp::Link {
            source: EntityTarget::ExternalId("d1".into()),
            rel_kind: "Rel".into(),
            target: EntityTarget::ExternalId("d2".into()),
            weight: None,
            info: None,
        },
    ])
    .unwrap();
    let d1_new_ek = eng.get_row("d1").unwrap().unwrap().key;
    let rel_rk = eng.relations_out("d1", None).unwrap()[0].key;

    // 1. Test `payload_ok` sub-conditions individually on `d2` before adding other corruptions:
    //    - wrong byte length (16 B instead of 20 B)
    //    - wrong `dims` header (20 B with `dims = 99 != 2`, finite floats)
    //    - non-finite float (`dims = 2`, 20 B, `NAN`)
    for bad_payload in
        [make_emb_payload(1, 2, &[1.0]), make_emb_payload(1, 99, &[1.0, 0.0]), make_emb_payload(1, 2, &[f32::NAN, 0.0])]
    {
        eng.run_maintenance_write(|txn, _sc, dbs| {
            txn.put(dbs.embeddings, &make_emb_key(idx_id.0, d2_ek, 0), &bad_payload)?;
            Ok(())
        })
        .unwrap();
        let bad_rep = eng.with_read_pinned(|ro, sc| check_primary_integrity(ro, sc, &eng.dbs(), 32)).unwrap();
        assert_eq!(bad_rep.len(), 1, "each corrupt payload shape must report 1 mismatch: {bad_rep:?}");
        assert!(bad_rep[0].contains("corrupt payload"), "got {bad_rep:?}");
    }

    eng.run_maintenance_write(|txn, _sc, dbs| {
        // Non-empty values on empty-valued `dbs.adj` entries:
        txn.put(dbs.adj, &adj_by_kind_key(rel_id, rel_rk), b"bad")?;
        txn.put(dbs.adj, &ref_in_key(d1_new_ek, d2_ek, peer_fid), b"bad")?;
        txn.put(dbs.adj, &ops::type_membership_key(doc_tid, d2_ek, false), b"bad")?;
        // Corrupt & orphan `dbs.embeddings` rows:
        txn.put(dbs.embeddings, &[0xAA, 0xBB], b"x")?;
        txn.put(dbs.embeddings, &make_emb_key(999, d2_ek, 0), &make_emb_payload(1, 2, &[1.0, 0.0]))?;
        txn.put(dbs.embeddings, &make_emb_key(idx_id.0, EntityKey(88_888), 0), &make_emb_payload(1, 2, &[1.0, 0.0]))?;
        txn.put(dbs.embeddings, &make_emb_key(idx_id.0, o1_ek, 0), &make_emb_payload(1, 2, &[1.0, 0.0]))?;
        txn.put(dbs.embeddings, &make_emb_key(idx_id.0, d2_ek, 0), &make_emb_payload(1, 2, &[f32::NAN, 0.0]))?;
        Ok(())
    })
    .unwrap();

    let mismatches = eng.with_read_pinned(|ro, sc| check_primary_integrity(ro, sc, &eng.dbs(), 32)).unwrap();
    assert!(mismatches.iter().any(|m| m.contains("corrupt adj_by_kind")), "got {mismatches:?}");
    assert!(mismatches.iter().any(|m| m.contains("corrupt ref_in")), "got {mismatches:?}");
    assert!(mismatches.iter().any(|m| m.contains("corrupt type_list")), "got {mismatches:?}");
    assert!(mismatches.iter().any(|m| m.contains("primary(embeddings): invalid key len")), "got {mismatches:?}");
    assert!(mismatches.iter().any(|m| m.contains("unknown/non-vector index")), "got {mismatches:?}");
    assert!(mismatches.iter().any(|m| m.contains("missing entity")), "got {mismatches:?}");
    assert!(mismatches.iter().any(|m| m.contains("wrong entity type")), "got {mismatches:?}");
    assert!(mismatches.iter().any(|m| m.contains("corrupt payload")), "got {mismatches:?}");

    // Also exercise `max_mismatches` exact cap inside the `dbs.embeddings` scan (`mismatches.len() == max_mismatches`).
    let capped = eng.with_read_pinned(|ro, sc| check_primary_integrity(ro, sc, &eng.dbs(), 5)).unwrap();
    assert_eq!(capped.len(), 5);
}

#[test]
fn stage_c_restore_loaded_dangling_ref_and_auto_id_hwm_unit_tests() {
    use crate::LoadedEntitySpec;

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();

    let full_raw = RawSchema {
        types: BTreeMap::from([
            (
                "Active".into(),
                RawType {
                    fields: BTreeMap::from([
                        (
                            "restrict_ref".into(),
                            RawField {
                                kind: RawFieldKind::Ref {
                                    to: vec!["Active".into()],
                                    on_delete: OnDeletePolicy::Restrict,
                                },
                                optional: true,
                                nullable: false,
                            },
                        ),
                        (
                            "restrict_list".into(),
                            RawField {
                                kind: RawFieldKind::List {
                                    of: Box::new(RawFieldKind::Ref {
                                        to: vec!["Active".into()],
                                        on_delete: OnDeletePolicy::Restrict,
                                    }),
                                },
                                optional: true,
                                nullable: false,
                            },
                        ),
                        (
                            "allow_list".into(),
                            RawField {
                                kind: RawFieldKind::List {
                                    of: Box::new(RawFieldKind::Ref {
                                        to: vec!["Active".into()],
                                        on_delete: OnDeletePolicy::AllowDangling,
                                    }),
                                },
                                optional: true,
                                nullable: false,
                            },
                        ),
                        (
                            "arch_restrict_ref".into(),
                            RawField {
                                kind: RawFieldKind::Ref {
                                    to: vec!["Active".into()],
                                    on_delete: OnDeletePolicy::Restrict,
                                },
                                optional: true,
                                nullable: false,
                            },
                        ),
                    ]),
                    ..Default::default()
                },
            ),
            (
                "ArchType".into(),
                RawType {
                    fields: BTreeMap::from([(
                        "restrict_ref".into(),
                        RawField {
                            kind: RawFieldKind::Ref { to: vec!["Active".into()], on_delete: OnDeletePolicy::Restrict },
                            optional: true,
                            nullable: false,
                        },
                    )]),
                    ..Default::default()
                },
            ),
        ]),
        relations: BTreeMap::new(),
    };
    let mut active_raw = full_raw.clone();
    active_raw.types.remove("ArchType");
    active_raw.types.get_mut("Active").unwrap().fields.remove("arch_restrict_ref");

    let (compiled, diff) =
        CompiledSchema::compile_loaded_dump(&active_raw, &full_raw, &["ArchType".into()], &BTreeMap::new(), &[])
            .unwrap();
    eng.install_loaded_schema(compiled, &diff).unwrap();

    // A loaded database may hold dangling references under every policy: a type or field can return from
    // the archive with one.
    let valid_entities = [
        LoadedEntitySpec {
            key: EntityKey(1),
            id: "a1".into(),
            type_name: "Active".into(),
            fields: vec![
                ("restrict_ref".into(), CanonicalValue::DanglingRef("gone-4".into())),
                ("restrict_list".into(), CanonicalValue::Array(vec![CanonicalValue::DanglingRef("gone-5".into())])),
                ("allow_list".into(), CanonicalValue::Array(vec![CanonicalValue::DanglingRef("gone-1".into())])),
                ("arch_restrict_ref".into(), CanonicalValue::DanglingRef("gone-2".into())),
            ],
            extra: BTreeMap::new(),
            trashed: false,
            created_at_ms: 10,
            updated_at_ms: 10,
            trashed_at_ms: 0,
        },
        LoadedEntitySpec {
            key: EntityKey(2),
            id: "arch-1".into(),
            type_name: "ArchType".into(),
            fields: vec![("restrict_ref".into(), CanonicalValue::DanglingRef("gone-3".into()))],
            extra: BTreeMap::new(),
            trashed: true,
            created_at_ms: 10,
            updated_at_ms: 20,
            trashed_at_ms: 30,
        },
    ];
    eng.restore_loaded_entities_with_options(&valid_entities, 2, true).unwrap();

    // 3. `restore_loaded_auto_id_hwms` & `read_auto_id_hwms_in_txn` (`empty`, `UnknownType`, `cur.max(hwm)`):
    eng.restore_loaded_auto_id_hwms(&BTreeMap::new()).unwrap();
    assert_eq!(
        eng.restore_loaded_auto_id_hwms(&BTreeMap::from([("NoSuch".into(), 5)])).unwrap_err().code,
        ErrorCode::UnknownType
    );
    eng.restore_loaded_auto_id_hwms(&BTreeMap::from([("Active".into(), 10), ("ArchType".into(), 7)])).unwrap();
    // Lower HWM (`Active: 3`) must NOT regress existing `10`:
    eng.restore_loaded_auto_id_hwms(&BTreeMap::from([("Active".into(), 3)])).unwrap();
    let hwms = eng.with_read_pinned(|ro, sc| read_auto_id_hwms_in_txn(ro, sc, &eng.dbs())).unwrap();
    assert_eq!(hwms.get("Active"), Some(&10));
    assert_eq!(hwms.get("ArchType"), Some(&7));
}

#[test]
fn directed_type_key_scans_cover_asc_desc_boundaries_merge_and_corruption() {
    use elmdb_wire::{EntityTarget, WireOp};

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_700_000_000_000)).unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("n".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    let mut types = BTreeMap::new();
    types.insert("A".into(), RawType { fields: fields.clone(), indexes: BTreeMap::new(), ..Default::default() });
    types.insert("B".into(), RawType { fields, indexes: BTreeMap::new(), ..Default::default() });
    eng.set_schema(&RawSchema { types, relations: BTreeMap::new() }).unwrap();

    for i in 1..=6 {
        eng.execute_batch(&[WireOp::Create {
            type_name: "A".into(),
            external_id: Some(format!("a-{i}")),
            fields: vec![("n".into(), CanonicalValue::Int(i))],
        }])
        .unwrap();
    }
    eng.execute_batch(&[
        WireOp::Trash { target: EntityTarget::ExternalId("a-2".into()) },
        WireOp::Trash { target: EntityTarget::ExternalId("a-5".into()) },
        WireOp::Create {
            type_name: "B".into(),
            external_id: Some("b-1".into()),
            fields: vec![("n".into(), CanonicalValue::Int(99))],
        },
    ])
    .unwrap();

    let (ro, sc) = eng.begin_read_pinned().unwrap();
    let tid = sc.type_by_name("A").unwrap().id;
    let dbs = eng.dbs();

    // Live keys are [1, 3, 4, 6]; all keys are [1, 2, 3, 4, 5, 6].
    assert_eq!(scan_live_type_keys_directed(&ro, &dbs, tid, None, false, 0).unwrap(), vec![]);
    assert_eq!(
        scan_live_type_keys_directed(&ro, &dbs, tid, None, false, 10).unwrap(),
        vec![EntityKey(1), EntityKey(3), EntityKey(4), EntityKey(6)]
    );
    assert_eq!(
        scan_live_type_keys_directed(&ro, &dbs, tid, None, true, 10).unwrap(),
        vec![EntityKey(6), EntityKey(4), EntityKey(3), EntityKey(1)]
    );
    assert_eq!(
        scan_live_type_keys_directed(&ro, &dbs, tid, Some(EntityKey(3)), false, 2).unwrap(),
        vec![EntityKey(4), EntityKey(6)]
    );
    assert_eq!(
        scan_live_type_keys_directed(&ro, &dbs, tid, Some(EntityKey(4)), true, 2).unwrap(),
        vec![EntityKey(3), EntityKey(1)]
    );
    assert_eq!(scan_live_type_keys_directed(&ro, &dbs, tid, Some(EntityKey(0)), true, 5).unwrap(), vec![]);
    assert_eq!(scan_live_type_keys_directed(&ro, &dbs, tid, Some(EntityKey(u64::MAX)), false, 5).unwrap(), vec![]);
    assert_eq!(
        scan_live_type_keys_in_range(&ro, &dbs, tid, Some(EntityKey(4)), Some(EntityKey(3)), 5).unwrap(),
        vec![]
    );
    assert_eq!(
        scan_live_type_keys_in_range(&ro, &dbs, tid, Some(EntityKey(1)), Some(EntityKey(4)), 5).unwrap(),
        vec![EntityKey(3), EntityKey(4)]
    );

    struct NoBoundedScanTxn<'a, R: KvRead>(&'a R);
    impl<R: KvRead> KvRead for NoBoundedScanTxn<'_, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;
        fn get(
            &self,
            db: elmdb_storage::SubDbHandle,
            key: &[u8],
        ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, elmdb_storage::StorageError> {
            self.0.get(db, key)
        }
        fn cursor(
            &self,
            db: elmdb_storage::SubDbHandle,
        ) -> std::result::Result<Self::Cursor<'_>, elmdb_storage::StorageError> {
            self.0.cursor(db)
        }
        fn entries(&self, db: elmdb_storage::SubDbHandle) -> std::result::Result<u64, elmdb_storage::StorageError> {
            self.0.entries(db)
        }
        fn txnid(&self) -> u64 {
            self.0.txnid()
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: elmdb_storage::DbFlags,
        ) -> std::result::Result<Option<elmdb_storage::SubDbHandle>, elmdb_storage::StorageError> {
            self.0.open_subdb_existing(name, flags)
        }
        fn is_integer_key(
            &self,
            db: elmdb_storage::SubDbHandle,
        ) -> std::result::Result<bool, elmdb_storage::StorageError> {
            self.0.is_integer_key(db)
        }
    }

    // Exact single-key `lo == h` boundary (`after = Some(3), max_inclusive = Some(4)` -> `[EntityKey(4)]`):
    assert_eq!(
        scan_live_type_keys_in_range(&ro, &dbs, tid, Some(EntityKey(3)), Some(EntityKey(4)), 5).unwrap(),
        vec![EntityKey(4)]
    );
    // `scan_with` fallback (when `scan_range_bounded` returns `Ok(None)`) matches bounded path & honors `limit`:
    let no_bounded = NoBoundedScanTxn(&ro);
    assert_eq!(
        scan_live_type_keys_directed(&no_bounded, &dbs, tid, None, false, 2).unwrap(),
        vec![EntityKey(1), EntityKey(3)]
    );
    assert_eq!(
        scan_live_type_keys_directed(&no_bounded, &dbs, tid, None, true, 2).unwrap(),
        vec![EntityKey(6), EntityKey(4)]
    );

    // Merged live + trashed (`Asc` & `Desc`, limit == 0, and bounded keyset):
    assert_eq!(scan_all_type_keys_directed(&ro, &dbs, tid, None, true, 0).unwrap(), vec![]);
    assert_eq!(
        scan_all_type_keys_directed(&ro, &dbs, tid, None, true, 10).unwrap(),
        vec![EntityKey(6), EntityKey(5), EntityKey(4), EntityKey(3), EntityKey(2), EntityKey(1)]
    );
    assert_eq!(
        scan_all_type_keys_directed(&ro, &dbs, tid, Some(EntityKey(5)), true, 3).unwrap(),
        vec![EntityKey(4), EntityKey(3), EntityKey(2)]
    );
    assert_eq!(
        scan_all_type_keys_directed(&ro, &dbs, tid, Some(EntityKey(2)), false, 3).unwrap(),
        vec![EntityKey(3), EntityKey(4), EntityKey(5)]
    );
    drop(ro);

    // Populate `TypeId(u16::MAX)` + `[TAG_TYPE_LIVE + 1, 0, 0, ...]` sentinel + synthetic dual-tag key:
    eng.run_maintenance_write(|txn, _, dbs| {
        let mut max_tid_k = [0u8; 11];
        max_tid_k[0] = TAG_TYPE_LIVE;
        max_tid_k[1..3].copy_from_slice(&u16::MAX.to_be_bytes());
        max_tid_k[3..11].copy_from_slice(&EntityKey(77).to_be_bytes());
        txn.put(dbs.adj, &max_tid_k, &[])?;

        let mut next_tag_k = [0u8; 11];
        next_tag_k[0] = TAG_TYPE_LIVE + 1;
        next_tag_k[3..11].copy_from_slice(&EntityKey(999).to_be_bytes());
        txn.put(dbs.adj, &next_tag_k, &[])?;

        // Synthetic dual-tag entry (`EntityKey(3)` also in `TAG_TYPE_TRASHED`) exercises `Ordering::Equal` dedup:
        let mut dual_k = [0u8; 11];
        dual_k[0] = TAG_TYPE_TRASHED;
        dual_k[1..3].copy_from_slice(&tid.0.to_be_bytes());
        dual_k[3..11].copy_from_slice(&EntityKey(3).to_be_bytes());
        txn.put(dbs.adj, &dual_k, &[])?;
        Ok(())
    })
    .unwrap();
    let (ro_max, _) = eng.begin_read_pinned().unwrap();
    assert_eq!(
        scan_live_type_keys_directed(&ro_max, &dbs, TypeId(u16::MAX), None, false, 5).unwrap(),
        vec![EntityKey(77)]
    );
    assert_eq!(
        scan_live_type_keys_directed(&ro_max, &dbs, TypeId(u16::MAX), None, true, 5).unwrap(),
        vec![EntityKey(77)]
    );
    assert_eq!(
        scan_all_type_keys_directed(&ro_max, &dbs, tid, None, false, 10).unwrap(),
        vec![EntityKey(1), EntityKey(2), EntityKey(3), EntityKey(4), EntityKey(5), EntityKey(6)]
    );
    drop(ro_max);

    // Corrupt key length inside `TAG_TYPE_LIVE` prefix fails closed with `Corrupted` on both paths:
    eng.run_maintenance_write(|txn, _, dbs| {
        let mut bad = vec![TAG_TYPE_LIVE];
        bad.extend_from_slice(&tid.0.to_be_bytes());
        bad.extend_from_slice(&[1, 2, 3]);
        txn.put(dbs.adj, &bad, &[])?;
        Ok(())
    })
    .unwrap();
    let (ro2, _) = eng.begin_read_pinned().unwrap();
    assert_eq!(scan_live_type_keys_directed(&ro2, &dbs, tid, None, false, 10).unwrap_err().code, ErrorCode::Corrupted);
    assert_eq!(
        scan_live_type_keys_directed(&NoBoundedScanTxn(&ro2), &dbs, tid, None, false, 10).unwrap_err().code,
        ErrorCode::Corrupted
    );
}

#[test]
#[cfg(not(loom))]
fn stage_d2_get_field_zero_unreturned_zstd_decompressions_and_object_refs() {
    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(100)).unwrap();

    let mut t = RawType { additional_fields: true, ..Default::default() };
    t.fields.insert("smallActive".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    t.fields.insert("zstdActive".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    t.fields.insert("spilledActive".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    t.fields.insert("smallArch".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    t.fields.insert("zstdArch".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    t.fields.insert("spilledArch".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: false });
    t.fields.insert("jsonField".into(), RawField { kind: RawFieldKind::Object, optional: true, nullable: false });

    let mut target_t = RawType::default();
    target_t.fields.insert("name".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });

    let mut s1 = RawSchema::default();
    s1.types.insert("Doc".into(), t);
    s1.types.insert("Target".into(), target_t);
    eng.set_schema(&s1).unwrap();

    let inline_zstd = "Z".repeat(1_200); // > 256 B & <= 4 KiB -> inline FIELD_FLAG_ZSTD
    let spilled_blob = "S".repeat(10_000); // > 4 KiB -> spilled zstd blob
    eng.execute_batch(&[
        WireOp::Create {
            type_name: "Target".into(),
            external_id: Some("tgt-1".into()),
            fields: vec![("name".into(), CanonicalValue::String("Target One".into()))],
        },
        WireOp::Create {
            type_name: "Target".into(),
            external_id: Some("tgt-2".into()),
            fields: vec![("name".into(), CanonicalValue::String("Target Two".into()))],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d-inline-extra".into()),
            fields: vec![
                ("smallActive".into(), CanonicalValue::String("hi".into())),
                ("zstdActive".into(), CanonicalValue::String(inline_zstd.clone())),
                ("spilledActive".into(), CanonicalValue::String(spilled_blob.clone())),
                ("smallArch".into(), CanonicalValue::String("arch-hi".into())),
                ("zstdArch".into(), CanonicalValue::String("A".repeat(1_200))),
                ("spilledArch".into(), CanonicalValue::String("B".repeat(9_000))),
                ("extraTiny".into(), CanonicalValue::String("ex-tiny".into())),
                ("extraPad".into(), CanonicalValue::String("E".repeat(900))),
            ],
        },
        WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("d-spilled-extra".into()),
            fields: vec![
                ("smallActive".into(), CanonicalValue::String("hi2".into())),
                ("zstdActive".into(), CanonicalValue::String(inline_zstd.clone())),
                ("spilledActive".into(), CanonicalValue::String(spilled_blob.clone())),
                ("smallArch".into(), CanonicalValue::String("arch-fallback".into())),
                ("zstdArch".into(), CanonicalValue::String("C".repeat(1_200))),
                ("spilledArch".into(), CanonicalValue::String("D".repeat(9_000))),
                // Shadow `zstdArch` inside spilled `extra` (> 4 KiB)!
                ("bigExtra".into(), CanonicalValue::String("X".repeat(6_000))),
            ],
        },
    ])
    .unwrap();

    // Archive `smallArch`, `zstdArch`, and `spilledArch`:
    let mut s2 = s1.clone();
    let doc_t = s2.types.get_mut("Doc").unwrap();
    doc_t.fields.remove("smallArch");
    doc_t.fields.remove("zstdArch");
    doc_t.fields.remove("spilledArch");
    eng.set_schema(&s2).unwrap();

    // Now write `zstdArch` as a dynamic `extra` override on `d-spilled-extra`:
    eng.execute_batch(&[WireOp::Patch {
        target: elmdb_wire::EntityTarget::ExternalId("d-spilled-extra".into()),
        fields: vec![("zstdArch".into(), CanonicalValue::String("override-from-spilled-extra".into()))],
    }])
    .unwrap();

    // 1. Uncompressed active declared field -> 0 zstd decompressions!
    crate::row::test_reset_zstd_decompress_calls();
    assert_eq!(eng.get_field("d-inline-extra", "smallActive").unwrap(), Some(CanonicalValue::String("hi".into())));
    assert_eq!(crate::row::test_zstd_decompress_calls(), 0, "smallActive must trigger 0 zstd decompressions");

    // 2. Inline zstd-compressed `extra` field -> 1 zstd decompression (only `inline_extra`, 0 sibling fields/blobs)!
    crate::row::test_reset_zstd_decompress_calls();
    assert_eq!(eng.get_field("d-inline-extra", "extraTiny").unwrap(), Some(CanonicalValue::String("ex-tiny".into())));
    assert_eq!(crate::row::test_zstd_decompress_calls(), 1, "compressed inline_extra must decompress only extra");

    // 3. Uncompressed archived field when inline_extra is zstd-compressed -> 1 zstd decompression (extra check only, 0 sibling zstdActive/zstdArch/blobs)!
    crate::row::test_reset_zstd_decompress_calls();
    assert_eq!(eng.get_field("d-inline-extra", "smallArch").unwrap(), Some(CanonicalValue::String("arch-hi".into())));
    assert_eq!(
        crate::row::test_zstd_decompress_calls(),
        1,
        "archived lookup must not decompress zstdActive/zstdArch/blobs"
    );

    // 4. Non-existent field on row with spilled `extra` -> 1 zstd decompression (spilled extra check only, 0 declared fields/blobs)!
    crate::row::test_reset_zstd_decompress_calls();
    assert_eq!(eng.get_field("d-spilled-extra", "missingField").unwrap(), None);
    assert_eq!(
        crate::row::test_zstd_decompress_calls(),
        1,
        "missing field must not decompress declared zstd fields/blobs"
    );

    // 5. Spilled `extra` shadowing an inline zstd archived field (`zstdArch`) -> 1 zstd decompression (never decompresses shadowed `zstdArch`!)
    crate::row::test_reset_zstd_decompress_calls();
    assert_eq!(
        eng.get_field("d-spilled-extra", "zstdArch").unwrap(),
        Some(CanonicalValue::String("override-from-spilled-extra".into()))
    );
    assert_eq!(
        crate::row::test_zstd_decompress_calls(),
        1,
        "spilled extra shadowing inline zstdArch must not decompress shadowed zstdArch"
    );

    // 6. Spilled `extra` falling back to uncompressed archived field (`smallArch`) & spilled archived field (`spilledArch`):
    crate::row::test_reset_zstd_decompress_calls();
    assert_eq!(
        eng.get_field("d-spilled-extra", "smallArch").unwrap(),
        Some(CanonicalValue::String("arch-fallback".into()))
    );
    assert_eq!(crate::row::test_zstd_decompress_calls(), 1);
    crate::row::test_reset_zstd_decompress_calls();
    assert_eq!(
        eng.get_field("d-spilled-extra", "spilledArch").unwrap(),
        Some(CanonicalValue::String("D".repeat(9_000)))
    );
    assert_eq!(crate::row::test_zstd_decompress_calls(), 2, "spilled extra + winning spilledArch only");
    let full_spilled_row = eng.get_row("d-spilled-extra").unwrap().unwrap();
    assert_eq!(full_spilled_row.fields.get("spilledActive"), Some(&CanonicalValue::String(spilled_blob)));
    assert_eq!(
        full_spilled_row.fields.get("zstdArch"),
        Some(&CanonicalValue::String("override-from-spilled-extra".into()))
    );
    assert_eq!(full_spilled_row.fields.get("spilledArch"), Some(&CanonicalValue::String("D".repeat(9_000))));

    // 7. `CanonicalValue::Object` containing `EntityRef` / `DanglingRef` resolves in both `get_row` and `get_field`!
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d-obj-ref".into()),
        fields: vec![
            ("smallActive".into(), CanonicalValue::String("obj".into())),
            ("zstdActive".into(), CanonicalValue::String("z".into())),
            ("spilledActive".into(), CanonicalValue::String("s".into())),
        ],
    }])
    .unwrap();
    eng.run_maintenance_write(|txn, schema, dbs| {
        let tgt1_ek = lookup_ext_id_in_txn(txn, dbs, "tgt-1")?.unwrap();
        let tgt2_ek = lookup_ext_id_in_txn(txn, dbs, "tgt-2")?.unwrap();
        let doc_ek = lookup_ext_id_in_txn(txn, dbs, "d-obj-ref")?.unwrap();
        let json_fid = schema.type_by_name("Doc").unwrap().field_by_name("jsonField").unwrap().id;
        let mut packed = read_packed_row(txn, dbs, doc_ek)?.unwrap();
        packed.fields.insert(
            json_fid,
            CanonicalValue::Object(vec![
                ("a".into(), CanonicalValue::EntityRef(tgt1_ek.0)),
                (
                    "b".into(),
                    CanonicalValue::Array(vec![
                        CanonicalValue::EntityRef(tgt2_ek.0),
                        CanonicalValue::DanglingRef("ghost-9".into()),
                    ]),
                ),
            ]),
        );
        let enc = encode_row(&packed)?;
        assert!(enc.blobs.is_empty());
        txn.put(dbs.entities, &doc_ek.to_ne_bytes(), &enc.row_bytes)?;
        Ok(())
    })
    .unwrap();
    let expected_json = CanonicalValue::Object(vec![
        ("a".into(), CanonicalValue::String("tgt-1".into())),
        (
            "b".into(),
            CanonicalValue::Array(vec![
                CanonicalValue::String("tgt-2".into()),
                CanonicalValue::String("ghost-9".into()),
            ]),
        ),
    ]);
    assert_eq!(eng.get_field("d-obj-ref", "jsonField").unwrap(), Some(expected_json.clone()));
    assert_eq!(eng.get_row("d-obj-ref").unwrap().unwrap().fields.get("jsonField"), Some(&expected_json));
}

#[test]
fn open_with_mode_existing_only_rejects_uninitialized_store_and_opens_initialized() {
    let empty_store = SimKvStore::new(SimKvConfig::default());
    let err = match Engine::open_with_mode(
        empty_store.clone(),
        SimClock::new(1),
        Arc::new(NoopProjectionSink),
        false,
        true,
    ) {
        Ok(_) => panic!("expected NoDatabase on uninitialized store"),
        Err(e) => e,
    };
    assert_eq!(err.code, ErrorCode::NoDatabase);

    // Initialize store via normal `Engine::open`, then verify `existing_only = true` succeeds and is writable.
    let init_eng = Engine::open(empty_store.clone(), SimClock::new(2)).unwrap();
    init_eng.set_schema(&RawSchema::default()).unwrap();
    drop(init_eng);

    let reopened =
        Engine::open_with_mode(empty_store, SimClock::new(3), Arc::new(NoopProjectionSink), false, true).unwrap();
    reopened
        .set_schema(&RawSchema {
            types: BTreeMap::from([("Note".into(), RawType::default())]),
            relations: BTreeMap::new(),
        })
        .unwrap();
}

#[test]
fn aborting_a_savepoint_preserves_a_counter_only_write() {
    let engine = Arc::new(Engine::open(SimKvStore::default(), SimClock::default()).unwrap());
    let mut ctx = engine.begin_owned_txn().unwrap();
    ctx.set_counter("seq", 7).unwrap();
    let child = ctx.push_savepoint().unwrap();
    ctx.next_counter("seq").unwrap();
    ctx.abort_savepoint(child);
    assert!(ctx.finish_and_commit(false).unwrap().is_some());
    assert_eq!(engine.get_counter("seq").unwrap(), 7);
}

#[test]
fn an_aborted_savepoint_forgets_the_indexes_written_in_it_alone() {
    let engine = Arc::new(Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap());
    let mut ctx = engine.begin_owned_txn().unwrap();
    ctx.write_index_data(|_, _, _| Ok(vec![IndexId(1)])).unwrap();
    let child = ctx.push_savepoint().unwrap();
    ctx.write_index_data(|_, _, _| Ok(vec![IndexId(2)])).unwrap();
    ctx.abort_savepoint(child);
    let outcome = ctx.finish_and_commit_with_sync(false, false).unwrap().unwrap();
    assert_eq!(outcome.index_writes.unwrap().indexes, [IndexId(1)]);
}

#[test]
fn aborting_parent_restores_active_hook_round_and_queued_changes() {
    let engine = Arc::new(Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap());
    let types = BTreeMap::from([("Doc".into(), RawType::default())]);
    let relations = BTreeMap::from([("LINK".into(), crate::RawRelation::default())]);
    engine.set_schema(&RawSchema { types, relations }).unwrap();
    let create = |id: &str| WireOp::Create { type_name: "Doc".into(), external_id: Some(id.into()), fields: vec![] };
    let mut ctx = engine.begin_owned_txn().unwrap();
    ctx.exec(&create("a")).unwrap();
    let first = ctx.take_hook_round().unwrap().unwrap().entity_deltas[0].key;
    let link = WireOp::Link {
        rel_kind: "LINK".into(),
        source: EntityTarget::ExternalId("a".into()),
        target: EntityTarget::ExternalId("b".into()),
        weight: None,
        info: None,
    };
    assert_eq!(ctx.exec_batch_and_flush(&[create("b"), link]).unwrap(), ["b"]);
    assert!(ctx.edge_deltas().is_empty());
    let parent = ctx.push_savepoint().unwrap();
    let child = ctx.push_savepoint().unwrap();
    ctx.finish_hook_round().unwrap();
    let second = ctx.take_hook_round().unwrap().unwrap().entity_deltas[0].key;
    let edge = ctx.edge_deltas()[0].key;
    assert_ne!(first, second);
    ctx.commit_savepoint(child).unwrap();
    ctx.abort_savepoint(parent);
    assert_eq!(ctx.entity_deltas().iter().map(|d| d.key).collect::<Vec<_>>(), [first]);
    assert!(ctx.edge_deltas().is_empty());
    ctx.finish_hook_round().unwrap();
    assert_eq!(ctx.take_hook_round().unwrap().unwrap().entity_deltas[0].key, second);
    assert_eq!(ctx.edge_deltas()[0].key, edge);
}

#[test]
fn relation_tightening_checks_the_edges_that_survive_a_destroy() {
    let eng = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    let mut raw = RawSchema::default();
    raw.types.insert("Node".into(), RawType::default());
    raw.relations.insert("LINK".into(), crate::RawRelation { weighted: true, ..Default::default() });
    eng.set_schema(&raw).unwrap();

    let node = |id: &str| WireOp::Create { type_name: "Node".into(), external_id: Some(id.into()), fields: vec![] };
    let link = |src: &str, dst: &str, weight: f64| WireOp::Link {
        source: EntityTarget::ExternalId(src.into()),
        rel_kind: "LINK".into(),
        target: EntityTarget::ExternalId(dst.into()),
        weight: Some(weight.to_bits()),
        info: None,
    };
    eng.execute_batch(&[
        node("a"),
        node("b"),
        node("c"),
        link("a", "b", 2.0),
        link("b", "c", 1.0),
        link("c", "b", 1.0),
    ])
    .unwrap();

    raw.relations.get_mut("LINK").unwrap().weighted = false;
    assert_eq!(eng.set_schema(&raw).unwrap_err().code, ErrorCode::ValidationFailed);

    // The adjacency scan for a must stop before b's outgoing edge, leaving the two-node cycle intact.
    eng.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("a".into()) }]).unwrap();
    assert_eq!(eng.relations_out("b", Some("LINK")).unwrap().len(), 1);
    eng.set_schema(&raw).unwrap();
    raw.relations.get_mut("LINK").unwrap().acyclic = true;
    assert_eq!(eng.set_schema(&raw).unwrap_err().code, ErrorCode::CycleDetected);
    eng.execute_batch(&[WireOp::Unlink {
        source: EntityTarget::ExternalId("c".into()),
        rel_kind: Some("LINK".into()),
        target: Some(EntityTarget::ExternalId("b".into())),
    }])
    .unwrap();
    eng.set_schema(&raw).unwrap();
}

#[test]
fn staged_entity_replay_requires_matching_id_type_and_trash_state() {
    // Either type can accept the same field, so only the header check can reject a type change.
    let mut schema = RawSchema::default();
    for name in ["Note", "Task"] {
        schema
            .types
            .entry(name.into())
            .or_default()
            .fields
            .insert("text".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    }
    let header = LoadedEntitySpec {
        key: EntityKey(1),
        id: "first".into(),
        type_name: "Note".into(),
        trashed: false,
        created_at_ms: 1,
        updated_at_ms: 1,
        trashed_at_ms: 0,
        fields: vec![("text".into(), CanonicalValue::String("restored".into()))],
        extra: BTreeMap::new(),
    };
    let replay = |fields: &LoadedEntitySpec| {
        let engine = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
        engine.set_schema(&schema).unwrap();
        let mut passes = [&header, fields].into_iter();
        let result = engine.restore_staged_entity_batches(1, |emit| emit(std::slice::from_ref(passes.next().unwrap())));
        assert!(passes.next().is_none());
        result?;
        engine.get_row("first")
    };

    let restored = replay(&header).unwrap().unwrap();
    assert_eq!(restored.fields["text"], CanonicalValue::String("restored".into()));
    for changed in [
        LoadedEntitySpec { id: "second".into(), ..header.clone() },
        LoadedEntitySpec { type_name: "Task".into(), ..header.clone() },
        LoadedEntitySpec { trashed: true, ..header.clone() },
    ] {
        let err = replay(&changed).unwrap_err();
        assert_eq!(err.code, ErrorCode::ValidationFailed, "{changed:?}");
        assert_eq!(err.message, "entity header changed during replay");
    }
}

#[test]
fn restored_list_refs_enforce_target_type_and_later_policy_changes() {
    let eng = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    let schema = |on_delete| {
        let mut raw = RawSchema::default();
        raw.types.insert("Other".into(), RawType::default());
        raw.types.entry("Node".into()).or_default().fields.insert(
            "peers".into(),
            RawField {
                kind: RawFieldKind::List { of: Box::new(RawFieldKind::Ref { to: vec!["Node".into()], on_delete }) },
                optional: true,
                nullable: false,
            },
        );
        raw
    };
    let (compiled, _) = eng.set_schema(&schema(OnDeletePolicy::AllowDangling)).unwrap();
    let peers = compiled.type_by_name("Node").unwrap().field_by_name("peers").unwrap().id;
    let entity = |key, id: &str, ty: &str| LoadedEntitySpec {
        key: EntityKey(key),
        id: id.into(),
        type_name: ty.into(),
        fields: vec![],
        extra: BTreeMap::new(),
        trashed: false,
        created_at_ms: 1,
        updated_at_ms: 1,
        trashed_at_ms: 0,
    };
    let mut entities = [entity(1, "source", "Node"), entity(2, "target", "Other")];
    entities[0].fields.push(("peers".into(), CanonicalValue::Array(vec![CanonicalValue::String("target".into())])));
    assert_eq!(eng.restore_loaded_entities(&entities, 2).unwrap_err().code, ErrorCode::ValidationFailed);
    entities[1].type_name = "Node".into();
    eng.restore_loaded_entities(&entities, 2).unwrap();

    // Destroy uses the reverse reference index populated by restore to mark the list element dangling.
    eng.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("target".into()) }]).unwrap();
    let row = eng.with_read_pinned(|txn, _| read_packed_row(txn, &eng.dbs(), EntityKey(1))).unwrap().unwrap();
    assert_eq!(row.fields[&peers], CanonicalValue::Array(vec![CanonicalValue::DanglingRef("target".into())]));
    assert_eq!(eng.set_schema(&schema(OnDeletePolicy::Restrict)).unwrap_err().code, ErrorCode::ValidationFailed);
}

#[test]
fn incoming_references_stop_at_the_next_target_and_keep_each_field() {
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let dbs = SystemDbs::open_or_create(&mut txn).unwrap();
    for (target, source, field) in [(5, 6, 1), (5, 6, 257), (6, 7, 2)] {
        txn.put(dbs.adj, &ref_in_key(EntityKey(target), EntityKey(source), FieldId(field)), &[]).unwrap();
    }
    let truncated = ref_in_key(EntityKey(8), EntityKey(6), FieldId(1));
    txn.put(dbs.adj, &truncated[..18], &[]).unwrap();
    let mut cursor = txn.cursor(dbs.adj).unwrap();
    let mut refs = Vec::new();
    visit_referrers_with_cursor(&mut cursor, EntityKey(5), |src, field| refs.push((src, field))).unwrap();
    assert_eq!(refs, [(EntityKey(6), FieldId(1)), (EntityKey(6), FieldId(257))]);
    let err = visit_referrers_with_cursor(&mut cursor, EntityKey(8), |_, _| unreachable!()).unwrap_err();
    assert_eq!(err.code, ErrorCode::Corrupted);
}

#[test]
fn detached_refs_reject_partially_resolved_targets() {
    let types = BTreeMap::from([("Doc".into(), TypeId(1))]);
    let kind = RawFieldKind::Ref { to: vec!["Doc".into(), "Missing".into()], on_delete: OnDeletePolicy::Restrict };
    let err = crate::catalog::compile_detached_field_kind(&kind, &types, true, "Doc.peer").unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSchema);
}

#[test]
fn field_mask_union_crosses_the_inline_boundary() {
    let mut fields = FieldMask::empty();
    assert!(fields.is_empty());
    fields.insert(FieldId(1));
    let mut more = FieldMask::empty();
    more.insert(FieldId(128));
    assert!(!more.is_empty());
    more.insert(FieldId(127));
    fields.union_with(&more);
    assert_eq!(fields.iter(), [FieldId(1), FieldId(127), FieldId(128)]);
}

#[test]
fn dangling_rewrite_keeps_unrelated_refs_and_rewrites_every_occurrence() {
    use CanonicalValue::{Array, DanglingRef, EntityRef};

    let mut refs = Array(vec![EntityRef(7), EntityRef(8), Array(vec![EntityRef(7)])]);
    assert!(rewrite_ref_to_dangling(&mut refs, 7, "gone"));
    let dangling = DanglingRef("gone".into());
    assert_eq!(refs, Array(vec![dangling.clone(), EntityRef(8), Array(vec![dangling])]));
    assert!(!rewrite_ref_to_dangling(&mut refs, 7, "gone"));
}

#[test]
fn dropping_a_vector_index_keeps_its_embeddings_until_the_entity_is_destroyed() {
    use crate::{RawIndex, RawIndexKind};

    let eng = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    let mut raw = RawSchema::default();
    let doc = raw.types.entry("Doc".into()).or_default();
    doc.fields.insert("text".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    for name in ["first", "second"] {
        let kind = RawIndexKind::Vector { fields: vec!["text".into()], dims: 1, quantization: "f32".into() };
        doc.indexes.insert(name.into(), RawIndex { kind });
    }
    let (schema, _) = eng.set_schema(&raw).unwrap();
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d".into()),
        fields: vec![("text".into(), CanonicalValue::String("hello".into()))],
    }])
    .unwrap();
    let entity = eng.get_row("d").unwrap().unwrap().key;
    let key = |name: &str| {
        let id = schema.indexes.iter().find(|idx| idx.name == name).unwrap().id;
        let mut key = [0; 16];
        key[..4].copy_from_slice(&id.0.to_be_bytes());
        key[4..12].copy_from_slice(&entity.to_be_bytes());
        key
    };
    let payload = [&1u64.to_le_bytes()[..], &1u32.to_le_bytes(), &1f32.to_le_bytes()].concat();
    eng.run_maintenance_write(|txn, _, dbs| {
        txn.put(dbs.embeddings, &key("first"), &payload)?;
        txn.put(dbs.embeddings, &key("second"), &payload)?;
        Ok(())
    })
    .unwrap();

    raw.types.get_mut("Doc").unwrap().indexes.remove("first");
    eng.set_schema(&raw).unwrap();
    let (ro, _) = eng.begin_read_pinned().unwrap();
    let db = eng.dbs().embeddings;
    for name in ["first", "second"] {
        assert_eq!(ro.get(db, &key(name)).unwrap().as_deref(), Some(payload.as_slice()));
    }
    assert!(check_primary_integrity(&ro, &eng.schema(), &eng.dbs(), 16).unwrap().is_empty());
    drop(ro);
    eng.execute_batch(&[WireOp::Destroy { target: EntityTarget::ExternalId("d".into()) }]).unwrap();
    let (ro, _) = eng.begin_read_pinned().unwrap();
    assert_eq!(ro.entries(db).unwrap(), 0);
}

#[test]
fn a_schema_change_reads_only_the_values_it_tightens() {
    use elmdb_wire::WireOp;

    let schema = |with_doc: bool, title_nullable: bool, ts_optional: bool| {
        let field = |kind, optional, nullable| RawField { kind, optional, nullable };
        let fields = BTreeMap::from([
            ("title".into(), field(RawFieldKind::String, false, title_nullable)),
            ("ts".into(), field(RawFieldKind::Integer, ts_optional, false)),
            ("body".into(), field(RawFieldKind::String, false, false)),
        ]);
        let mut types = BTreeMap::from([("Other".into(), RawType::default())]);
        if with_doc {
            types.insert("Doc".into(), RawType { fields, ..Default::default() });
        }
        RawSchema { types, relations: BTreeMap::new() }
    };
    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_000)).unwrap();
    eng.set_schema(&schema(true, true, true)).unwrap();
    eng.execute_batch(&[WireOp::Create {
        type_name: "Doc".into(),
        external_id: Some("d1".into()),
        fields: vec![
            ("title".into(), CanonicalValue::String("t".into())),
            ("ts".into(), CanonicalValue::Int(1)),
            ("body".into(), CanonicalValue::String("long ".repeat(4_000))),
        ],
    }])
    .unwrap();
    let store = |edit: &dyn Fn(&mut <SimKvStore as KvStore>::RwTxn)| {
        let mut txn = eng.store.begin_write().unwrap();
        edit(&mut txn);
        txn.commit().unwrap();
    };

    // Without its blob the row cannot be decoded as a whole, but `body` is not being tightened.
    store(&|txn| txn.truncate(eng.dbs.blobs).unwrap());
    eng.set_schema(&schema(true, false, false)).unwrap();

    // A type that returns unchanged tightens nothing, so its rows are not read at all.
    eng.set_schema(&schema(false, false, false)).unwrap();
    store(&|txn| txn.put(eng.dbs.entities, &1u64.to_ne_bytes(), b"unreadable").unwrap());
    eng.set_schema(&schema(true, false, false)).unwrap();
}

#[test]
fn linking_from_a_source_without_incoming_edges_walks_no_graph() {
    use elmdb_wire::WireOp;

    let relation = crate::RawRelation {
        cardinality: Cardinality::ManyToMany,
        acyclic: true,
        weighted: false,
        endpoints: vec![],
        declared_by: None,
    };
    let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_000)).unwrap();
    eng.set_schema(&RawSchema {
        types: BTreeMap::from([("Node".into(), RawType::default())]),
        relations: BTreeMap::from([("NEXT".into(), relation)]),
    })
    .unwrap();
    let link = |source: &str, target: &str| {
        eng.execute_batch(&[WireOp::Link {
            source: EntityTarget::ExternalId(source.into()),
            rel_kind: "NEXT".into(),
            target: EntityTarget::ExternalId(target.into()),
            weight: None,
            info: None,
        }])
    };
    let nodes = ["a", "b", "c"].map(|id| WireOp::Create {
        type_name: "Node".into(),
        external_id: Some(id.into()),
        fields: vec![],
    });
    eng.execute_batch(&nodes).unwrap();
    link("b", "c").unwrap();
    assert_eq!(link("c", "b").unwrap_err().code, ErrorCode::CycleDetected);
    assert_eq!(link("a", "a").unwrap_err().code, ErrorCode::CycleDetected);

    // Make the edge below `b` unreadable: only a walk through `b` would notice.
    let kind = eng.schema().relation_by_name("NEXT").unwrap().id;
    let mut txn = eng.store.begin_write().unwrap();
    txn.put(eng.dbs.adj, &adj_key(TAG_ADJ_OUT, EntityKey(2), kind, RelKey(1)), &[1, 2, 3]).unwrap();
    txn.commit().unwrap();
    link("a", "b").unwrap();
}

#[test]
fn another_format_version_is_reported_as_wrong_format_not_as_corruption() {
    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store.clone(), SimClock::new(1_000)).unwrap();
    let mut txn = store.begin_write().unwrap();
    txn.put(eng.dbs.meta, META_FORMAT_VERSION_KEY, &(DB_FORMAT_VERSION + 1).to_le_bytes()).unwrap();
    txn.commit().unwrap();
    drop(eng);

    let error = Engine::open(store, SimClock::new(1_000)).err().unwrap();
    assert_eq!(error.code, ErrorCode::WrongFormat);
    assert!(error.message.contains(&format!("format_version {}", DB_FORMAT_VERSION + 1)), "{error}");
}

#[test]
fn a_failed_sync_after_the_commit_returns_the_receipt_as_not_durable() {
    use elmdb_wire::WireOp;

    let eng = Arc::new(Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_000)).unwrap());
    eng.set_schema(&RawSchema {
        types: BTreeMap::from([("Node".into(), RawType::default())]),
        relations: BTreeMap::new(),
    })
    .unwrap();
    let mut txn = eng.begin_owned_txn().unwrap();
    txn.exec(&WireOp::Create { type_name: "Node".into(), external_id: Some("n".into()), fields: vec![] }).unwrap();
    eng.store.inject_sync_io_failures(1);

    let outcome = txn.finish_and_commit_with_sync(true, true).unwrap().unwrap();
    assert!(!outcome.durable);
    assert_eq!(outcome.summary.unwrap().entity_deltas.len(), 1);
    assert!(eng.get_row("n").unwrap().is_some());
}

/// Stored data that no write would accept is written behind the engine's back, one violation at a time.
#[test]
fn check_reports_stored_data_that_the_schema_does_not_allow() {
    use elmdb_wire::WireOp;

    let field = |kind, optional| RawField { kind, optional, nullable: false };
    let owner = |on_delete| RawFieldKind::Ref { to: vec!["Node".into()], on_delete };
    let fields = BTreeMap::from([
        ("count".into(), field(RawFieldKind::Integer, false)),
        ("state".into(), field(RawFieldKind::Enum { values: vec!["on".into(), "off".into()] }, true)),
        ("owner".into(), field(owner(OnDeletePolicy::Restrict), true)),
        ("tags".into(), field(RawFieldKind::List { of: Box::new(RawFieldKind::String) }, true)),
    ]);
    let relation = |cardinality, acyclic, endpoints: &[(&str, &str)]| crate::RawRelation {
        cardinality,
        acyclic,
        weighted: false,
        endpoints: endpoints
            .iter()
            .map(|(source, target)| crate::RawEndpoint { source: (*source).into(), target: (*target).into() })
            .collect(),
        declared_by: None,
    };
    let schema = RawSchema {
        types: BTreeMap::from([
            ("Node".into(), RawType { fields, ..Default::default() }),
            ("Other".into(), RawType::default()),
        ]),
        relations: BTreeMap::from([
            ("PARENT".into(), relation(Cardinality::ManyToOne, true, &[])),
            ("CHILD".into(), relation(Cardinality::OneToMany, false, &[("Node", "Node")])),
        ]),
    };

    type Rows<'a> = &'a dyn Fn(&TypeDef, &mut PackedRow);
    // Applies `edit` to the row of `a` and stores `edges` (kind, source, target, weight) beside it.
    let report = |edit: Rows, edges: &[(&str, u64, u64, f64)]| {
        let eng = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1_000)).unwrap();
        eng.set_schema(&schema).unwrap();
        let count = || vec![("count".into(), CanonicalValue::Int(1))];
        let node =
            |id: &str| WireOp::Create { type_name: "Node".into(), external_id: Some(id.into()), fields: count() };
        let other = WireOp::Create { type_name: "Other".into(), external_id: Some("o".into()), fields: vec![] };
        eng.execute_batch(&[node("a"), node("b"), node("c"), other]).unwrap();
        let schema = eng.schema();
        let mut txn = eng.store.begin_write().unwrap();
        let before = read_packed_row(&txn, &eng.dbs, EntityKey(1)).unwrap().unwrap();
        let mut after = before.clone();
        edit(schema.type_by_name("Node").unwrap(), &mut after);
        after.header.field_count = after.fields.len() as u16;
        let raw = encode_row(&before).unwrap().row_bytes;
        write_row_and_blobs(&mut txn, &eng.dbs, EntityKey(1), Some((&raw, &before)), &after, &[]).unwrap();
        update_ref_in_for_row(&mut txn, &eng.dbs, EntityKey(1), Some(&before), Some(&after)).unwrap();
        for (key, &(kind, src, dst, weight)) in (1u64..).zip(edges) {
            let kind = schema.relation_by_name(kind).unwrap().id;
            let (key, src, dst) = (RelKey(key), EntityKey(src), EntityKey(dst));
            let edge = PackedEdge { key, kind, src, dst, weight, created_at_ms: 0, info: None };
            txn.put(eng.dbs.relations, &key.to_ne_bytes(), &edge.encode()).unwrap();
            let far = |node: EntityKey| [node.to_be_bytes(), weight.to_bits().to_le_bytes()].concat();
            txn.put(eng.dbs.adj, &adj_key(TAG_ADJ_OUT, src, kind, key), &far(dst)).unwrap();
            txn.put(eng.dbs.adj, &adj_key(TAG_ADJ_IN, dst, kind, key), &far(src)).unwrap();
            txn.put(eng.dbs.adj, &adj_by_kind_key(kind, key), &[]).unwrap();
        }
        txn.put(eng.dbs.sequences, SEQ_REL_KEY, &100u64.to_le_bytes()).unwrap();
        txn.commit().unwrap();
        eng.with_read_pinned(|ro, schema| check_primary_integrity(ro, schema, &eng.dbs, 16)).unwrap()
    };
    let set = |name: &'static str, value: CanonicalValue| {
        move |tdef: &TypeDef, row: &mut PackedRow| {
            row.fields.insert(tdef.field_by_name(name).unwrap().id, value.clone());
        }
    };
    let text = |value: &str| CanonicalValue::String(value.into());
    let clean: Rows = &|_, _| {};
    let entity = |edit: Rows, expected: &str| {
        assert_eq!(report(edit, &[]), [format!("primary(constraints): entity 'a' {expected}")]);
    };
    let relation = |edges: &[(&str, u64, u64, f64)], expected: &str| {
        assert_eq!(report(clean, edges), [format!("primary(constraints): {expected}")]);
    };

    assert_eq!(report(clean, &[("PARENT", 1, 2, 1.0), ("PARENT", 2, 3, 1.0), ("CHILD", 1, 2, 1.0)]), [""; 0]);
    assert_eq!(report(&set("owner", CanonicalValue::EntityRef(2)), &[]), [""; 0]);

    let mismatch =
        |field: &str| format!("field 'Node.{field}': value does not match declared field type for '{field}'");
    entity(&|_, row| row.fields.clear(), "field 'Node.count': no value in a required field");
    entity(&set("count", text("one")), &mismatch("count"));
    entity(&set("count", CanonicalValue::Null), "field 'Node.count': null in a field that is not nullable");
    entity(
        &set("count", CanonicalValue::Float(2.0)),
        "field 'Node.count': a value that is not stored in the form of its field type",
    );
    entity(&set("state", text("broken")), &mismatch("state"));
    entity(&set("tags", CanonicalValue::Array(vec![text("x"), CanonicalValue::Int(1)])), &mismatch("tags"));
    entity(
        &set("owner", CanonicalValue::EntityRef(4)),
        "field 'Node.owner': reference target 'o' has a type that is not allowed",
    );
    entity(
        &set("owner", CanonicalValue::DanglingRef("gone".into())),
        "field 'Node.owner': a reference to a destroyed entity, which onDelete does not allow",
    );
    entity(
        &|_, row| {
            row.fields.insert(FieldId(99), CanonicalValue::Int(1));
        },
        "has a value for unknown field 99 of type 'Node'",
    );
    entity(
        &|_, row| {
            row.extra.insert("mood".into(), CanonicalValue::Int(1));
        },
        "has undeclared field 'mood', but type 'Node' never had additionalFields",
    );
    entity(
        &|_, row| {
            row.extra.insert("state".into(), CanonicalValue::Int(1));
        },
        "field 'Node.state' hides an undeclared value of the same name",
    );

    relation(
        &[("PARENT", 1, 2, 1.0), ("PARENT", 1, 3, 1.0)],
        "relation 'PARENT' from 'a' to 'c': the source already has another target",
    );
    relation(
        &[("CHILD", 1, 3, 1.0), ("CHILD", 2, 3, 1.0)],
        "relation 'CHILD' from 'b' to 'c': the target already has another source",
    );
    relation(
        &[("CHILD", 1, 4, 1.0)],
        "relation 'CHILD' from 'a' to 'o': 'Node' to 'Other' is not one of its endpoints",
    );
    relation(&[("CHILD", 1, 2, 0.5)], "relation 'CHILD' from 'a' to 'b': weight 0.5 is not allowed");
    relation(&[("PARENT", 1, 2, 1.0), ("PARENT", 2, 1, 1.0)], "acyclic relation 'PARENT' contains a cycle");
    relation(&[("PARENT", 1, 1, 1.0)], "acyclic relation 'PARENT' contains a cycle");
}

/// `Item` accepts undeclared fields; `fields` are its declared ones, all of them optional.
fn items_with(fields: &[(&str, RawFieldKind)], indexes: BTreeMap<String, crate::catalog::RawIndex>) -> RawSchema {
    let fields = fields
        .iter()
        .map(|(name, kind)| ((*name).into(), RawField { kind: kind.clone(), optional: true, nullable: false }))
        .collect();
    let item = RawType { fields, indexes, additional_fields: true, ..Default::default() };
    RawSchema { types: BTreeMap::from([("Item".into(), item)]), relations: BTreeMap::new() }
}

fn create_item(id: &str, fields: &[(&str, &str)]) -> WireOp {
    let fields = fields.iter().map(|(name, text)| ((*name).into(), CanonicalValue::String((*text).into()))).collect();
    WireOp::Create { type_name: "Item".into(), external_id: Some(id.into()), fields }
}

#[test]
fn a_field_that_returns_adopts_what_was_stored_under_its_name_meanwhile() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
    let titled = items_with(&[("title", RawFieldKind::String)], BTreeMap::new());
    engine.set_schema(&titled).unwrap();
    engine.set_schema(&items_with(&[], BTreeMap::new())).unwrap();
    engine.execute_batch(&[create_item("one", &[("title", "undeclared"), ("other", "kept")])]).unwrap();

    engine.set_schema(&titled).unwrap();
    let schema = engine.schema();
    let title = schema.type_by_name("Item").unwrap().field_by_name("title").unwrap().id;
    let key = engine.get_row("one").unwrap().unwrap().key;
    let row = read_packed_row(&engine.store.begin_read().unwrap(), &engine.dbs, key).unwrap().unwrap();
    assert_eq!(row.fields, BTreeMap::from([(title, CanonicalValue::String("undeclared".into()))]));
    assert_eq!(row.extra, BTreeMap::from([("other".into(), CanonicalValue::String("kept".into()))]));
}

#[test]
fn an_archived_field_leaves_what_is_stored_under_its_name_meanwhile() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
    engine.set_schema(&items_with(&[("title", RawFieldKind::String)], BTreeMap::new())).unwrap();
    engine.set_schema(&items_with(&[], BTreeMap::new())).unwrap();
    engine.execute_batch(&[create_item("one", &[("title", "undeclared")])]).unwrap();

    engine.set_schema(&items_with(&[("mood", RawFieldKind::String)], BTreeMap::new())).unwrap();
    let key = engine.get_row("one").unwrap().unwrap().key;
    let row = read_packed_row(&engine.store.begin_read().unwrap(), &engine.dbs, key).unwrap().unwrap();
    assert_eq!(row.fields, BTreeMap::new());
    assert_eq!(row.extra, BTreeMap::from([("title".into(), CanonicalValue::String("undeclared".into()))]));
}

#[test]
fn a_stored_null_is_adopted_by_a_nullable_field_only() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
    engine.set_schema(&items_with(&[], BTreeMap::new())).unwrap();
    let null = vec![("mood".into(), CanonicalValue::Null)];
    let create = WireOp::Create { type_name: "Item".into(), external_id: Some("one".into()), fields: null };
    engine.execute_batch(&[create]).unwrap();

    let mut with_mood = items_with(&[("mood", RawFieldKind::String)], BTreeMap::new());
    let error = engine.set_schema(&with_mood).unwrap_err();
    assert!(error.message.ends_with("the field is not nullable"), "{error}");
    with_mood.types.get_mut("Item").unwrap().fields.get_mut("mood").unwrap().nullable = true;
    engine.set_schema(&with_mood).unwrap();
    let mood = engine.schema().type_by_name("Item").unwrap().field_by_name("mood").unwrap().id;
    let key = engine.get_row("one").unwrap().unwrap().key;
    let row = read_packed_row(&engine.store.begin_read().unwrap(), &engine.dbs, key).unwrap().unwrap();
    assert_eq!(row.fields, BTreeMap::from([(mood, CanonicalValue::Null)]));
    assert_eq!(row.extra, BTreeMap::new());
}

#[test]
fn a_stored_value_that_does_not_fit_a_new_field_is_named_in_the_refusal() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
    engine.set_schema(&items_with(&[], BTreeMap::new())).unwrap();
    engine.execute_batch(&[create_item("one", &[("mood", "happy")])]).unwrap();
    let to_item = RawFieldKind::Ref { to: vec!["Item".into()], on_delete: Default::default() };
    for kind in [RawFieldKind::Integer, RawFieldKind::Enum { values: vec!["sad".into()] }, to_item] {
        let error = engine.set_schema(&items_with(&[("mood", kind)], BTreeMap::new())).unwrap_err();
        assert_eq!(error.code, ErrorCode::ValidationFailed, "{error}");
        let refusal = "cannot declare 'Item.mood': entity 'one' stores an undeclared value under that name, and ";
        assert!(error.message.starts_with(refusal), "{error}");
    }
}

#[test]
fn a_new_source_text_retires_the_embedding_kept_for_it() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
    let kind =
        crate::catalog::RawIndexKind::Vector { fields: vec!["body".into()], dims: 2, quantization: "sq8".into() };
    let texts = [("body", RawFieldKind::String), ("title", RawFieldKind::String)];
    let index = BTreeMap::from([("v".into(), crate::catalog::RawIndex { kind })]);
    engine.set_schema(&items_with(&texts, index)).unwrap();
    engine.execute_batch(&["one", "two", "three"].map(|id| create_item(id, &[("body", "old")]))).unwrap();
    let index = engine.schema().indexes[0].id;
    let key_of = |id: &str| engine.get_row(id).unwrap().unwrap().key;
    let mut txn = engine.store.begin_write().unwrap();
    for id in ["one", "two", "three"] {
        let key = [&index.0.to_be_bytes()[..], &key_of(id).to_be_bytes(), &[0; 4]].concat();
        txn.put(engine.dbs.embeddings, &key, b"embedding").unwrap();
    }
    txn.commit().unwrap();
    engine.set_schema(&items_with(&texts, BTreeMap::new())).unwrap();

    let patch = |id: &str, field: &str| WireOp::Patch {
        target: EntityTarget::ExternalId(id.into()),
        fields: vec![(field.into(), CanonicalValue::String("new".into()))],
    };
    engine.execute_batch(&[patch("one", "body"), patch("two", "title")]).unwrap();
    let ro = engine.store.begin_read().unwrap();
    let retained = list_retained_vectors(&ro, &engine.schema(), &engine.dbs).unwrap();
    let [of_body] = &retained[..] else { panic!("one index is retained, not {retained:?}") };
    assert_eq!((of_body.index_name.as_str(), of_body.embeddings), ("v", 2));
}

#[test]
fn an_index_that_is_dropped_is_retained_only_where_it_has_embeddings() {
    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
    let texts = [("body", RawFieldKind::String), ("title", RawFieldKind::String)];
    let over = |field: &str| crate::catalog::RawIndex {
        kind: crate::catalog::RawIndexKind::Vector { fields: vec![field.into()], dims: 2, quantization: "sq8".into() },
    };
    let both = BTreeMap::from([("embedded".into(), over("body")), ("empty".into(), over("title"))]);
    engine.set_schema(&items_with(&texts, both)).unwrap();
    engine.execute_batch(&[create_item("one", &[("body", "text"), ("title", "text")])]).unwrap();
    let index = engine.schema().indexes.iter().find(|def| def.name == "embedded").unwrap().id;
    let entity = engine.get_row("one").unwrap().unwrap().key;
    let mut txn = engine.store.begin_write().unwrap();
    let key = [&index.0.to_be_bytes()[..], &entity.to_be_bytes(), &[0; 4]].concat();
    txn.put(engine.dbs.embeddings, &key, b"embedding").unwrap();
    txn.commit().unwrap();

    engine.set_schema(&items_with(&texts, BTreeMap::new())).unwrap();
    assert_eq!(engine.schema().retained_vectors.iter().map(|def| def.id).collect::<Vec<_>>(), [index]);
}

fn raw_schema(json: serde_json::Value) -> RawSchema {
    serde_json::from_value(json).unwrap()
}

fn engine_with(schema: serde_json::Value) -> Engine<SimKvStore, SimClock> {
    let engine = Engine::open(SimKvStore::default(), SimClock::new(1_000)).unwrap();
    engine.set_schema(&raw_schema(schema)).unwrap();
    engine
}

fn ext(id: &str) -> EntityTarget {
    EntityTarget::ExternalId(id.into())
}

fn create(type_name: &str, id: &str, fields: &[(&str, CanonicalValue)]) -> WireOp {
    let fields = fields.iter().map(|(name, value)| ((*name).into(), value.clone())).collect();
    WireOp::Create { type_name: type_name.into(), external_id: Some(id.into()), fields }
}

fn link(source: &str, rel_kind: &str, target: &str) -> WireOp {
    WireOp::Link { source: ext(source), rel_kind: rel_kind.into(), target: ext(target), weight: None, info: None }
}

/// Changes stored data behind the engine's back.
fn write_raw(engine: &Engine<SimKvStore, SimClock>, edit: impl FnOnce(&mut <SimKvStore as KvStore>::RwTxn)) {
    let mut txn = engine.store.begin_write().unwrap();
    edit(&mut txn);
    txn.commit().unwrap();
}

/// The external ID of every changed entity, before and after.
type ChangedIds = Vec<(Option<String>, Option<String>)>;

/// Keeps what the indexes are told, call by call.
#[derive(Default)]
struct RecordingSink(std::sync::Mutex<Vec<ChangedIds>>);

impl RecordingSink {
    fn take(&self) -> Vec<ChangedIds> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

impl<S: KvStore> ProjectionSink<S> for RecordingSink {
    fn apply_deltas(
        &self,
        _txn: &mut S::RwTxn,
        _schema: &CompiledSchema,
        _dbs: &SystemDbs,
        entity_deltas: &[EntityDelta],
        _edge_deltas: &[EdgeDelta],
    ) -> Result<()> {
        let id = |row: &Option<Arc<PackedRow>>| row.as_ref().map(|row| row.header.ext_id.clone());
        self.0.lock().unwrap().push(entity_deltas.iter().map(|d| (id(&d.before), id(&d.after))).collect());
        Ok(())
    }

    fn on_schema_change(
        &self,
        _txn: &mut S::RwTxn,
        _schema: &CompiledSchema,
        _dbs: &SystemDbs,
        _diff: &SchemaDiff,
    ) -> Result<()> {
        Ok(())
    }
}

fn recording_engine(schema: serde_json::Value) -> (Arc<Engine<SimKvStore, SimClock>>, Arc<RecordingSink>) {
    let sink = Arc::new(RecordingSink::default());
    let engine =
        Engine::open_with_options(SimKvStore::default(), SimClock::new(1_000), Arc::clone(&sink) as _, false).unwrap();
    engine.set_schema(&raw_schema(schema)).unwrap();
    (Arc::new(engine), sink)
}

#[test]
fn an_engine_shares_the_lock_scope_of_its_store() {
    let store = SimKvStore::default();
    let engine = Engine::open(store.clone(), SimClock::new(1)).unwrap();
    assert_eq!(engine.store_lock_scope_id(), store.lock_scope_id());
    assert_ne!(
        engine.store_lock_scope_id(),
        Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap().store_lock_scope_id()
    );
}

#[test]
fn nothing_is_written_to_an_archived_type() {
    let engine = engine_with(serde_json::json!({ "types": { "Old": {}, "New": {} } }));
    engine.execute_batch(&[create("Old", "old", &[]), create("New", "new", &[])]).unwrap();
    engine.set_schema(&raw_schema(serde_json::json!({ "types": { "New": {} } }))).unwrap();

    let upsert = |id: &str| WireOp::Upsert { type_name: "Old".into(), external_id: id.into(), fields: vec![] };
    // The type is refused before the entity is looked at: `new` has another type, `missing` does not exist.
    for op in [create("Old", "missing", &[]), upsert("missing"), upsert("old"), upsert("new")] {
        let err = engine.execute_batch(std::slice::from_ref(&op)).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeArchived, "{op:?}: {err}");
    }
    assert!(engine.get_row("missing").unwrap().is_none());
}

#[test]
fn an_edge_needs_two_ends_that_are_not_trashed() {
    let engine = engine_with(serde_json::json!({ "types": { "Node": {} }, "relations": { "TO": {} } }));
    let nodes = ["live", "other", "trash", "bin"].map(|id| create("Node", id, &[]));
    engine.execute_batch(&nodes).unwrap();
    engine.execute_batch(&["trash", "bin"].map(|id| WireOp::Trash { target: ext(id) })).unwrap();
    for (source, target) in [("live", "trash"), ("trash", "live"), ("trash", "bin")] {
        let err = engine.execute_batch(&[link(source, "TO", target)]).unwrap_err();
        assert_eq!(err.code, ErrorCode::EntityTrashed, "{source} -> {target}");
    }
    engine.execute_batch(&[link("live", "TO", "other")]).unwrap();
}

#[test]
fn a_page_of_live_keys_is_that_slice_of_the_whole_list() {
    let engine = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    let dbs = engine.dbs();
    let live = BTreeMap::from([
        (6u16, vec![4u64, 9]),
        (7, vec![1, 2, 3, 5, 8, 13]),
        (8, vec![6]),
        (9, vec![]),
        // Nothing sorts after the last type but the tables with a higher tag.
        (u16::MAX, vec![7, 10, u64::MAX]),
    ]);
    write_raw(&engine, |txn| {
        for (&ty, keys) in &live {
            for &key in keys {
                txn.put(dbs.adj, &type_membership_key(TypeId(ty), EntityKey(key), false), &[]).unwrap();
            }
            txn.put(dbs.adj, &type_membership_key(TypeId(ty), EntityKey(11), true), &[]).unwrap();
        }
        txn.put(dbs.adj, &ref_in_key(EntityKey(1), EntityKey(2), FieldId(1)), &[]).unwrap();
    });
    let ro = engine.store.begin_read().unwrap();
    for (&ty, keys) in &live {
        for reverse in [false, true] {
            let mut all: Vec<EntityKey> = keys.iter().copied().map(EntityKey).collect();
            if reverse {
                all.reverse();
            }
            for offset in 0..=all.len() + 1 {
                for limit in [0, 1, 2, all.len(), usize::MAX] {
                    let page = scan_live_type_keys_by_offset(&ro, &dbs, TypeId(ty), reverse, offset as u64, limit);
                    let expected: Vec<EntityKey> = all.iter().copied().skip(offset).take(limit).collect();
                    let case = format!("type {ty}, reverse {reverse}, offset {offset}, limit {limit}");
                    assert_eq!(page.unwrap(), Some(expected), "{case}");
                }
            }
        }
    }
}

#[test]
fn the_highest_key_of_a_type_counts_live_and_trashed_entities() {
    let engine = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    let dbs = engine.dbs();
    let highest = |ty: u16| {
        let ro = engine.store.begin_read().unwrap();
        let of_tag = |tag| max_type_key_for_tag(&ro, &dbs, tag, TypeId(ty)).unwrap().map(|key| key.0);
        let both = max_type_key(&ro, &dbs, TypeId(ty)).unwrap().map(|key| key.0);
        (of_tag(TAG_TYPE_LIVE), of_tag(TAG_TYPE_TRASHED), both)
    };
    assert_eq!(highest(7), (None, None, None));

    let members: [(u16, bool, &[u64]); 6] = [
        (6, false, &[40, 50]),
        (7, false, &[1, 20]),
        (7, true, &[30]),
        (8, true, &[3, 9]),
        (9, false, &[5, u64::MAX]),
        (10, false, &[2]),
    ];
    write_raw(&engine, |txn| {
        for (ty, trashed, keys) in members {
            for &key in keys {
                txn.put(dbs.adj, &type_membership_key(TypeId(ty), EntityKey(key), trashed), &[]).unwrap();
            }
        }
    });
    assert_eq!(highest(6), (Some(50), None, Some(50)));
    assert_eq!(highest(7), (Some(20), Some(30), Some(30)));
    assert_eq!(highest(8), (None, Some(9), Some(9)));
    assert_eq!(highest(9), (Some(u64::MAX), None, Some(u64::MAX)));
    assert_eq!(highest(10), (Some(2), None, Some(2)));
    // Neither the entries of the types before it nor those of the types after it are its own.
    assert_eq!(highest(5), (None, None, None));
    assert_eq!(highest(11), (None, None, None));
}

#[test]
fn edges_are_found_by_their_target_and_by_their_kind_alone() {
    let relations = serde_json::json!({ "A": {}, "B": {}, "C": {} });
    let engine = engine_with(serde_json::json!({ "types": { "Node": {} }, "relations": relations }));
    engine.execute_batch(&["n1", "n2", "n3", "n4"].map(|id| create("Node", id, &[]))).unwrap();
    engine.execute_batch(&[link("n1", "A", "n2"), link("n3", "B", "n2"), link("n2", "A", "n4")]).unwrap();

    let dbs = engine.dbs();
    let (ro, schema) = engine.begin_read_pinned().unwrap();
    let mut cursor = ro.cursor(dbs.adj).unwrap();
    let incoming = [1, 2, 3, 4, 5].map(|node| has_incoming_edges(&mut cursor, EntityKey(node)).unwrap());
    assert_eq!(incoming, [false, true, false, true, false]);

    let of_kind = |name: &str| -> Vec<(u64, u64)> {
        let kind = schema.relation_by_name(name).unwrap().id;
        scan_edges_by_kind(&ro, &dbs, kind).unwrap().iter().map(|edge| (edge.src.0, edge.dst.0)).collect()
    };
    assert_eq!(["A", "B", "C"].map(of_kind), [vec![(1, 2), (2, 4)], vec![(3, 2)], vec![]]);
}

#[test]
fn a_row_is_the_same_by_its_key_and_by_its_id() {
    let engine = engine_with(serde_json::json!({ "types": { "Doc": { "fields": { "n": { "type": "integer" } } } } }));
    engine.execute_batch(&[create("Doc", "one", &[("n", CanonicalValue::Int(1))])]).unwrap();
    let row = engine.get_row("one").unwrap().unwrap();
    assert_eq!(row.fields, BTreeMap::from([("n".into(), CanonicalValue::Int(1))]));
    assert_eq!(engine.get_row_by_key(row.key).unwrap(), Some(row.clone()));
    assert_eq!(engine.get_row_by_key(EntityKey(row.key.0 + 1)).unwrap(), None);
}

#[test]
fn a_counter_name_has_1_to_128_bytes_and_no_nul() {
    let engine = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    for (name, valid) in [
        (String::new(), false),
        ("c".into(), true),
        ("c".repeat(127), true),
        ("c".repeat(128), true),
        ("c".repeat(129), false),
        ("a\0b".into(), false),
    ] {
        for (what, outcome) in [("set", engine.set_counter(&name, 7)), ("next", engine.next_counter(&name).map(|_| ()))]
        {
            match outcome {
                Ok(()) => assert!(valid, "{what} {name:?}"),
                Err(err) => assert!(!valid && err.code == ErrorCode::InvalidArgument, "{what} {name:?}: {err}"),
            }
        }
    }
    assert_eq!(engine.list_counters().unwrap().into_values().collect::<Vec<_>>(), [8, 8, 8]);
}

#[test]
fn a_journal_key_of_unknown_shape_asks_for_a_full_refresh() {
    let engine = Engine::open(SimKvStore::default(), SimClock::new(1)).unwrap();
    let dbs = engine.dbs();
    let shapes = [
        (TAG_TYPE_LIVE, 11),
        (TAG_TYPE_TRASHED, 11),
        (TAG_ADJ_BY_KIND, 11),
        (TAG_ADJ_OUT, 19),
        (TAG_ADJ_IN, 19),
        (TAG_REF_IN, 19),
    ];
    for (tag, right) in shapes {
        for len in right - 1..=right + 1 {
            let since = engine.store.last_txnid().unwrap();
            write_raw(&engine, |txn| {
                let seq = txn.commit_seq_override().unwrap();
                txn.put(dbs.meta, META_COMMIT_SEQ_KEY, &seq.to_le_bytes()).unwrap();
                let mut key = vec![0; len];
                (key[0], key[2]) = (tag, 7);
                txn.put(dbs.adj, &key, &[]).unwrap();
            });
            let summaries = engine.read_commit_summaries_since(since).unwrap();
            assert_eq!(summaries.is_some(), len == right, "tag {tag}, {len} bytes: {summaries:?}");
        }
    }
}

#[test]
fn a_read_after_a_recovery_puts_the_stored_schema_back_in_use() {
    type Read = fn(&Engine<SimKvStore, SimClock>) -> u64;
    let with_read: Read = |engine| engine.with_read_pinned(|_, schema| Ok(schema.epoch)).unwrap();
    let begin_read: Read = |engine| engine.begin_read_pinned().unwrap().1.epoch;
    for read in [with_read, begin_read] {
        let engine = engine_with(serde_json::json!({ "types": { "Doc": {} } }));
        engine.sync().unwrap();
        let stored = engine.schema();
        engine.set_schema(&raw_schema(serde_json::json!({ "types": { "Doc": {}, "Lost": {} } }))).unwrap();
        assert!(engine.schema().epoch > stored.epoch);
        engine.store.crash_power_loss();

        assert_eq!(read(&engine), stored.epoch);
        assert_eq!(engine.schema(), stored);
    }
}

fn meta_spy_engine() -> Engine<MetaSpyStore, SimClock> {
    let engine = Engine::open(MetaSpyStore::new(), SimClock::new(1_000)).unwrap();
    engine.set_schema(&raw_schema(serde_json::json!({ "types": { "Doc": {} } }))).unwrap();
    *engine.store.watched_db.lock().unwrap() = Some(engine.dbs().meta);
    engine
}

#[test]
fn a_snapshot_older_than_the_shared_schema_is_read_by_its_own() {
    type Read = fn(&Engine<MetaSpyStore, SimClock>) -> Arc<CompiledSchema>;
    let with_read: Read = |engine| engine.with_read_pinned(|_, schema| Ok(Arc::clone(schema))).unwrap();
    let begin_read: Read = |engine| engine.begin_read_pinned().unwrap().1;
    for read in [with_read, begin_read] {
        let engine = meta_spy_engine();
        let store = engine.store.inner.clone();
        store.sync().unwrap();
        let old = engine.schema();
        let more = raw_schema(serde_json::json!({ "types": { "Doc": {}, "More": {} } }));
        engine.set_schema(&more).unwrap();
        let shared = engine.schema();
        store.crash_power_loss();

        // The reader sees the loss, and while it looks into it another thread stores the schema again. So the shared
        // one stays, although the reader's next snapshot is an old one once more.
        let before_read = Arc::clone(&engine.store.before_read);
        let then = {
            let before_read = Arc::clone(&before_read);
            move |hook: BeforeRead| *before_read.lock().unwrap() = Some(hook)
        };
        let lose_again = {
            let (store, then) = (store.clone(), then.clone());
            move || {
                store.crash_power_loss();
                then(Box::new(|| panic!("the snapshot at hand can be read")));
            }
        };
        let store_again = {
            let then = then.clone();
            move || {
                let commit = || Engine::open(store, SimClock::new(1_001)).unwrap().set_schema(&more).unwrap();
                std::thread::scope(|scope| scope.spawn(commit).join()).unwrap();
                then(Box::new(lose_again));
            }
        };
        then.clone()(Box::new(move || then(Box::new(store_again))));
        assert_eq!(read(&engine), old);
        assert!(Arc::ptr_eq(&engine.schema(), &shared));
        *before_read.lock().unwrap() = None;
    }
}

#[test]
fn a_snapshot_is_checked_against_the_schema_once() {
    let engine = Arc::new(meta_spy_engine());
    let read = || engine.store.gets_of(|| drop(engine.begin_read_pinned().unwrap())).1;
    // The schema epoch and the replacement epoch.
    assert_eq!((read(), read()), (2, 0));

    // A commit knows the schema that it was made under.
    let mut txn = engine.begin_owned_txn().unwrap();
    txn.set_counter("n", 1).unwrap();
    txn.finish_and_commit(false).unwrap().unwrap();
    assert_eq!(read(), 0);

    // So does its successor, which reads the schema epoch only to depend on it.
    let write = || engine.store.gets_of(|| drop(engine.begin_write_with_fresh_schema().unwrap())).1;
    assert_eq!(write(), 1);

    // Someone else's commit can have changed both.
    let sibling = Engine::open(engine.store.inner.clone(), SimClock::new(1_001)).unwrap();
    sibling.set_counter("n", 2).unwrap();
    assert_eq!(write(), 2);
    engine.record_verified_schema_seq(engine.schema().epoch + 1, engine.store.last_txnid().unwrap());
    assert_eq!((read(), read()), (2, 0));
}

#[test]
fn a_reader_keeps_the_schema_that_another_thread_loaded_first() {
    let engine = Arc::new(meta_spy_engine());
    let sibling = Engine::open(engine.store.inner.clone(), SimClock::new(1_001)).unwrap();
    let newer = sibling.rename_type("Doc", "Note", false).unwrap();
    let (reader, winner) = (Arc::downgrade(&engine), Arc::clone(&newer));
    *engine.store.before_read.lock().unwrap() =
        Some(Box::new(move || reader.upgrade().unwrap().publish_schema_monotonic(winner)));
    let used = engine.with_read_pinned(|_, schema| Ok(Arc::clone(schema))).unwrap();
    assert!(Arc::ptr_eq(&used, &newer));
}

#[test]
fn only_a_later_schema_replaces_the_one_in_use() {
    let engine = engine_with(serde_json::json!({ "types": { "Doc": {} } }));
    let current = engine.schema();
    for (epoch, replaces) in [(current.epoch - 1, false), (current.epoch, false), (current.epoch + 1, true)] {
        let mut other = CompiledSchema::clone(&current);
        other.epoch = epoch;
        let other = Arc::new(other);
        engine.publish_schema_monotonic(Arc::clone(&other));
        let used = engine.schema();
        assert!(Arc::ptr_eq(&used, if replaces { &other } else { &current }), "epoch {epoch}");
    }
}

#[test]
fn removing_a_reference_from_a_list_reports_whether_it_was_there() {
    use CanonicalValue::{Array, EntityRef, Null};

    for (before, after, removed) in [
        (Array(vec![EntityRef(7), EntityRef(8), EntityRef(7)]), Array(vec![EntityRef(8)]), true),
        (Array(vec![EntityRef(7), Array(vec![EntityRef(8)])]), Array(vec![Array(vec![EntityRef(8)])]), true),
        (Array(vec![Array(vec![EntityRef(7), Null]), Null]), Array(vec![Array(vec![Null]), Null]), true),
        (Array(vec![EntityRef(8), Array(vec![]), Null]), Array(vec![EntityRef(8), Array(vec![]), Null]), false),
        // The caller decides what becomes of a field that is one reference.
        (EntityRef(7), EntityRef(7), false),
        (Null, Null, false),
    ] {
        let mut value = before.clone();
        assert_eq!(remove_ref_from_value(&mut value, 7), removed, "{before:?}");
        assert_eq!(value, after, "{before:?}");
    }
}

#[test]
fn destroying_a_target_takes_it_out_of_set_null_lists() {
    let to_doc = serde_json::json!({ "type": "ref", "to": ["Doc"], "on_delete": "setNull" });
    let engine = engine_with(serde_json::json!({ "types": { "Doc": { "fields": {
        "peers": { "type": "list", "of": to_doc, "optional": true },
        "groups": { "type": "list", "of": { "type": "list", "of": to_doc }, "optional": true },
    } } } }));
    let list =
        |ids: &[&str]| CanonicalValue::Array(ids.iter().map(|id| CanonicalValue::String((*id).into())).collect());
    let groups = CanonicalValue::Array(vec![list(&["gone"]), list(&["kept", "gone"])]);
    engine
        .execute_batch(&[
            create("Doc", "gone", &[]),
            create("Doc", "kept", &[]),
            create("Doc", "both", &[("peers", list(&["gone", "kept", "gone"])), ("groups", groups)]),
        ])
        .unwrap();

    let gone = engine.get_row("gone").unwrap().unwrap().key;
    let outcome = engine.execute_batch(&[WireOp::Destroy { target: ext("gone") }]).unwrap();
    let both = engine.get_row("both").unwrap().unwrap();
    let groups = CanonicalValue::Array(vec![list(&[]), list(&["kept"])]);
    assert_eq!(both.fields, BTreeMap::from([("peers".into(), list(&["kept"])), ("groups".into(), groups)]));
    // Watches and indexes hear about the entity that lost the reference too.
    let deltas = outcome.summary.unwrap().entity_deltas;
    let changed = deltas.iter().find(|delta| delta.key == both.key).unwrap();
    assert_eq!(changed.changed_fields.iter().len(), 2);
    let ro = engine.store.begin_read().unwrap();
    let mut refs = Vec::new();
    visit_referrers_with_cursor(&mut ro.cursor(engine.dbs.adj).unwrap(), gone, |r, f| refs.push((r, f))).unwrap();
    assert_eq!(refs, []);
}

#[test]
fn a_rewritten_id_may_have_256_bytes() {
    let engine = engine_with(serde_json::json!({ "types": { "T": {} } }));
    // `T-` becomes `Type-`, so an ID grows by three bytes.
    let id = |len: usize| format!("T-{}", "x".repeat(len - 2));
    engine.execute_batch(&[create("T", &id(254), &[])]).unwrap();
    let err = engine.rename_type("T", "Type", true).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    assert!(engine.schema().type_by_name("T").is_some());
    assert!(engine.get_row(&id(254)).unwrap().is_some());

    engine.execute_batch(&[WireOp::Destroy { target: ext(&id(254)) }, create("T", &id(253), &[])]).unwrap();
    engine.rename_type("T", "Type", true).unwrap();
    let renamed = format!("Type-{}", "x".repeat(251));
    assert_eq!(renamed.len(), 256);
    assert_eq!(engine.get_row(&renamed).unwrap().unwrap().id, renamed);
}

#[test]
fn indexes_hear_of_exactly_the_ids_that_a_rename_rewrites() {
    let (engine, sink) = recording_engine(serde_json::json!({ "types": { "Doc": {} } }));
    engine.execute_batch(&[create("Doc", "own", &[]), create("Doc", "Doc-7", &[])]).unwrap();
    sink.take();
    engine.rename_type("Doc", "Note", true).unwrap();
    assert_eq!(sink.take(), [[(Some("Doc-7".into()), Some("Note-7".into()))]]);
    engine.execute_batch(&[WireOp::Destroy { target: ext("Note-7") }]).unwrap();
    sink.take();
    engine.rename_type("Note", "Memo", true).unwrap();
    assert!(sink.take().is_empty());
}

#[test]
fn a_relation_that_gets_no_new_limit_is_not_read() {
    let schema = |cardinality: &str, more: bool| {
        let mut types = serde_json::json!({ "Node": {} });
        if more {
            types["More"] = serde_json::json!({});
        }
        serde_json::json!({ "types": types, "relations": { "TO": { "cardinality": cardinality } } })
    };
    for cardinality in ["oneToOne", "oneToMany", "manyToOne", "manyToMany"] {
        let engine = engine_with(schema(cardinality, false));
        engine.execute_batch(&[create("Node", "a", &[]), create("Node", "b", &[]), link("a", "TO", "b")]).unwrap();
        write_raw(&engine, |txn| txn.put(engine.dbs.relations, &1u64.to_ne_bytes(), b"unreadable").unwrap());
        // The same limits, and then none.
        engine.set_schema(&raw_schema(schema(cardinality, true))).unwrap();
        engine.set_schema(&raw_schema(schema("manyToMany", true))).unwrap();
        // Every limit is new to a relation without one.
        for limited in ["oneToOne", "oneToMany", "manyToOne"] {
            let err = engine.set_schema(&raw_schema(schema(limited, true))).unwrap_err();
            assert_eq!(err.code, ErrorCode::Corrupted, "{limited}");
        }
    }
}

#[test]
fn other_endpoints_are_refused_while_an_edge_has_the_old_ones() {
    let schema = |endpoints: serde_json::Value| {
        let types = serde_json::json!({ "A": {}, "B": {} });
        serde_json::json!({ "types": types, "relations": { "TO": { "endpoints": endpoints } } })
    };
    let pair = |source: &str, target: &str| serde_json::json!({ "source": source, "target": target });
    let any = serde_json::json!([]);
    let a_to_b = serde_json::json!([pair("A", "B")]);
    let b_to_a = serde_json::json!([pair("B", "A")]);
    let both = serde_json::json!([pair("A", "B"), pair("B", "A")]);
    for (before, after, fits) in [
        (&a_to_b, &a_to_b, true),
        (&a_to_b, &both, true),
        (&a_to_b, &any, true),
        (&a_to_b, &b_to_a, false),
        (&both, &a_to_b, true),
        (&both, &b_to_a, false),
        (&any, &a_to_b, true),
        (&any, &b_to_a, false),
    ] {
        let engine = engine_with(schema(before.clone()));
        engine.execute_batch(&[create("A", "a", &[]), create("B", "b", &[]), link("a", "TO", "b")]).unwrap();
        match engine.set_schema(&raw_schema(schema(after.clone()))) {
            Ok(_) => assert!(fits, "{before} -> {after}"),
            Err(err) => assert!(!fits && err.code == ErrorCode::EndpointMismatch, "{before} -> {after}: {err}"),
        }
    }
}

#[test]
fn a_transaction_reads_the_ids_and_edges_it_wrote() {
    let engine = engine_with(serde_json::json!({ "types": { "Node": {} }, "relations": { "TO": {}, "BY": {} } }));
    engine
        .transact(|txn| {
            for op in [create("Node", "a", &[]), create("Node", "b", &[]), link("a", "TO", "b"), link("a", "BY", "b")] {
                txn.exec(&op)?;
            }
            let [a, b] = ["a", "b"].map(|id| txn.get_row(id).unwrap().unwrap().key);
            assert_eq!(txn.resolve_ext_id(a)?.as_deref(), Some("a"));
            assert_eq!(txn.resolve_ext_id(b)?.as_deref(), Some("b"));
            assert_eq!(txn.resolve_ext_id(EntityKey(b.0 + 1))?, None);

            let names = |edges: Vec<StoredEdge>| -> Vec<String> {
                assert!(edges.iter().all(|edge| (edge.src, edge.dst) == (a, b)));
                edges.into_iter().map(|edge| edge.kind_name).collect()
            };
            let mut all = [names(txn.relations_out("a", None)?), names(txn.relations_in("b", None)?)];
            all.iter_mut().for_each(|names| names.sort());
            assert_eq!(all, [["BY", "TO"], ["BY", "TO"]]);
            assert_eq!(names(txn.relations_out("a", Some("TO"))?), ["TO"]);
            assert_eq!(names(txn.relations_in("b", Some("BY"))?), ["BY"]);
            assert!(txn.relations_in("a", None)?.is_empty() && txn.relations_out("b", None)?.is_empty());
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_transaction_knows_its_sequence_number_from_its_first_write() {
    let engine = Arc::new(engine_with(serde_json::json!({ "types": { "Node": {} } })));
    let mut txn = engine.begin_owned_txn().unwrap();
    assert_eq!(txn.pending_commit_seq(), None);
    assert!(!txn.is_dirty());
    txn.exec_batch(&[create("Node", "a", &[])]).unwrap();
    let pending = txn.pending_commit_seq();
    assert_eq!(pending, Some(txn.commit_seq()));
    // A change counts although no index has heard of it yet.
    assert!(txn.is_dirty());
    let (seq, ..) = txn.finish_and_commit(false).unwrap().unwrap();
    assert_eq!(pending, Some(seq));
}

#[test]
fn one_delta_remembers_whether_an_entity_came_or_went() {
    let engine = engine_with(serde_json::json!({ "types": { "Doc": { "fields": { "n": { "type": "integer" } } } } }));
    let set = |n| WireOp::Patch { target: ext("one"), fields: vec![("n".into(), CanonicalValue::Int(n))] };
    for (ops, came_or_went) in [
        (vec![create("Doc", "one", &[("n", CanonicalValue::Int(1))]), set(2)], true),
        (vec![set(3), set(4)], false),
        (vec![set(5), WireOp::Trash { target: ext("one") }], true),
        (vec![WireOp::Restore { target: ext("one") }, set(6)], true),
    ] {
        let deltas = engine.execute_batch(&ops).unwrap().summary.unwrap().entity_deltas;
        let [delta] = &deltas[..] else { panic!("one entity changed, not {deltas:?}") };
        assert_eq!(delta.liveness_changed, came_or_went, "{ops:?}");
    }
}

#[test]
fn an_edge_leaves_a_batch_only_if_the_batch_made_it() {
    let edge = |weight| PackedEdge {
        key: RelKey(1),
        kind: RelKindId(1),
        src: EntityKey(1),
        dst: EntityKey(2),
        weight,
        created_at_ms: 0,
        info: None,
    };
    let record = |changes: Vec<(Option<PackedEdge>, Option<PackedEdge>)>| {
        let mut batch = DeltaBatch::default();
        for (before, after) in changes {
            batch.record_edge(RelKey(1), RelKindId(1), before, after, (None, None));
        }
        batch.edges.into_values().map(|delta| (delta.before, delta.after)).collect::<Vec<_>>()
    };
    let (old, new) = (Some(edge(1.0)), Some(edge(2.0)));
    assert_eq!(record(vec![(None, new.clone()), (new.clone(), None)]), []);
    assert_eq!(record(vec![(None, old.clone()), (old.clone(), new.clone())]), [(None, new.clone())]);
    assert_eq!(record(vec![(old.clone(), new.clone()), (new, None)]), [(old, None)]);
}

#[test]
fn committing_any_but_the_innermost_savepoint_changes_nothing() {
    let (engine, sink) = recording_engine(serde_json::json!({ "types": { "Node": {} } }));
    let mut txn = engine.begin_owned_txn().unwrap();
    let outer = txn.push_savepoint().unwrap();
    txn.exec_batch(&[create("Node", "a", &[])]).unwrap();
    let inner = txn.push_savepoint().unwrap();
    txn.exec_batch(&[create("Node", "b", &[])]).unwrap();
    for wrong in [0, outer, inner + 1] {
        assert_eq!(txn.commit_savepoint(wrong).unwrap_err().code, ErrorCode::Internal, "{wrong}");
        assert_eq!(txn.commit_savepoint_no_flush(wrong).unwrap_err().code, ErrorCode::Internal, "{wrong}");
        assert_eq!(txn.txn().savepoint_depth(), inner);
        assert!(sink.take().is_empty(), "{wrong}");
    }
    txn.commit_savepoint(inner).unwrap();
    assert_eq!(sink.take(), [[(None, Some("a".into())), (None, Some("b".into()))]]);
    txn.commit_savepoint(outer).unwrap();
    assert_eq!(txn.commit_savepoint(0).unwrap_err().code, ErrorCode::Internal);
    txn.finish_and_commit(false).unwrap().unwrap();
    assert!(sink.take().is_empty());
    assert!(["a", "b"].iter().all(|id| engine.get_row(id).unwrap().is_some()));
}

#[test]
fn after_a_hook_round_the_whole_transaction_is_in_view_again() {
    let (engine, sink) = recording_engine(serde_json::json!({ "types": { "Node": {} } }));
    let mut txn = engine.begin_owned_txn().unwrap();
    txn.exec(&create("Node", "first", &[])).unwrap();
    assert!(txn.take_hook_round().unwrap().is_some());
    txn.exec_batch(&[create("Node", "by-hook", &[])]).unwrap();
    let ids = |txn: &TxnCtx<'_, SimKvStore, SimClock>| -> Vec<String> {
        txn.entity_deltas().iter().map(|delta| delta.after.as_ref().unwrap().header.ext_id.clone()).collect()
    };
    assert_eq!(ids(&txn), ["first"]);
    sink.take();
    txn.finish_hook_round().unwrap();
    assert_eq!(sink.take(), [[(None, Some("by-hook".into()))]]);
    assert_eq!(ids(&txn), ["first", "by-hook"]);
}

#[test]
fn the_rows_of_a_change_are_shared_and_not_copied() {
    let (engine, _) = recording_engine(serde_json::json!({
        "types": { "Doc": { "fields": { "body": { "type": "string" }, "other": { "type": "string" } } } }
    }));
    let long = |text: &str| CanonicalValue::String(text.repeat(10_000));
    engine
        .execute_batch(&["gone", "kept"].map(|id| create("Doc", id, &[("body", long("a")), ("other", long("b"))])))
        .unwrap();
    let schema = engine.schema();
    let doc = schema.type_by_name("Doc").unwrap();
    let [body, other] = ["body", "other"].map(|name| doc.field_by_name(name).unwrap().id);
    let kept = || EntityTarget::ExternalId("kept".into());
    let patch = |name: &str, text: &str| WireOp::Patch { target: kept(), fields: vec![(name.into(), long(text))] };

    let mut txn = engine.begin_owned_txn().unwrap();
    txn.exec(&WireOp::Destroy { target: EntityTarget::ExternalId("gone".into()) }).unwrap();
    txn.exec(&patch("body", "c")).unwrap();
    txn.exec(&patch("other", "d")).unwrap();
    let first = txn.take_hook_round().unwrap().unwrap();
    txn.finish_hook_round().unwrap();
    // This one belongs to the next round alone, and to the change of the whole transaction.
    txn.exec(&patch("other", "e")).unwrap();
    let second = txn.take_hook_round().unwrap().unwrap();
    txn.finish_hook_round().unwrap();
    let (_, _, summary) = txn.finish_and_commit(true).unwrap().unwrap();
    let whole = summary.unwrap().entity_deltas;

    let same =
        |a: &Option<Arc<PackedRow>>, b: &Option<Arc<PackedRow>>| Arc::ptr_eq(a.as_ref().unwrap(), b.as_ref().unwrap());
    let [gone, patched] = &first.entity_deltas[..] else { panic!() };
    assert!(same(&gone.before, &whole[0].before) && gone.after.is_none() && whole[0].after.is_none());
    assert!(same(&patched.before, &whole[1].before));
    let fields = |row: &Option<Arc<PackedRow>>| row.as_ref().unwrap().fields.clone();
    assert_eq!(fields(&patched.before), BTreeMap::from([(body, long("a")), (other, long("b"))]));
    assert_eq!(fields(&patched.after), BTreeMap::from([(body, long("c")), (other, long("d"))]));
    let [again] = &second.entity_deltas[..] else { panic!() };
    assert_eq!(fields(&again.before)[&other], long("d"));
    assert!(again.changed_fields.contains(other) && !again.changed_fields.contains(body));
    assert_eq!(fields(&whole[1].after), BTreeMap::from([(body, long("c")), (other, long("e"))]));
    assert!(whole[1].changed_fields.contains(other) && whole[1].changed_fields.contains(body));
}

#[test]
fn a_hook_round_and_the_whole_transaction_each_keep_what_a_row_was_before() {
    let (engine, _) = recording_engine(serde_json::json!({
        "types": { "Doc": { "fields": { "body": { "type": "string" } } }, "Mark": {} }
    }));
    let text = |text: &str| CanonicalValue::String(text.into());
    let target = |id: &str| EntityTarget::ExternalId(id.into());
    let patch = |body: &str| WireOp::Patch { target: target("doc"), fields: vec![("body".into(), text(body))] };
    engine.execute_batch(&[create("Doc", "doc", &[("body", text("a"))])]).unwrap();
    let body = engine.schema().type_by_name("Doc").unwrap().field_by_name("body").unwrap().id;
    let state = |row: &Option<Arc<PackedRow>>| {
        row.as_ref().map(|row| (row.fields.get(&body).cloned(), row.header.is_trashed()))
    };
    let live = |body: &str| Some((Some(text(body)), false));
    let mark = |trashed| Some((None, trashed));

    let mut txn = engine.begin_owned_txn().unwrap();
    txn.exec(&patch("b")).unwrap();
    txn.exec(&create("Mark", "mark", &[])).unwrap();
    txn.take_hook_round().unwrap().unwrap();
    txn.finish_hook_round().unwrap();
    // Both changes touch the same field again, or none, and only what each row was before tells the two accounts apart.
    for op in [
        patch("c"),
        patch("d"),
        WireOp::Trash { target: target("mark") },
        WireOp::Restore { target: target("mark") },
        WireOp::Trash { target: target("mark") },
    ] {
        txn.exec(&op).unwrap();
    }
    let round = txn.take_hook_round().unwrap().unwrap().entity_deltas;
    txn.finish_hook_round().unwrap();
    let (_, _, summary) = txn.finish_and_commit(true).unwrap().unwrap();
    let whole = summary.unwrap().entity_deltas;
    let told = |deltas: &[EntityDelta]| deltas.iter().map(|d| (state(&d.before), state(&d.after))).collect::<Vec<_>>();
    assert_eq!(told(&round), [(live("b"), live("d")), (mark(false), mark(true))]);
    assert_eq!(told(&whole), [(live("a"), live("d")), (None, mark(true))]);
}

#[test]
fn a_check_judges_relations_by_what_is_declared_and_does_not_hide_a_failed_read() {
    use crate::catalog::{Cardinality, RawEndpoint, RawRelation};

    let engine = Engine::open(SimKvStore::new(SimKvConfig::default()), SimClock::new(1)).unwrap();
    let mut raw = items_with(&[], BTreeMap::new());
    let link = RawRelation {
        cardinality: Cardinality::ManyToMany,
        acyclic: false,
        weighted: false,
        endpoints: vec![RawEndpoint { source: "Item".into(), target: "Item".into() }],
        declared_by: None,
    };
    raw.relations.insert("next".into(), link);
    engine.set_schema(&raw).unwrap();
    let target = |id: &str| EntityTarget::ExternalId(id.into());
    let link = WireOp::Link {
        source: target("one"),
        rel_kind: "next".into(),
        target: target("two"),
        weight: None,
        info: None,
    };
    engine.execute_batch(&[create_item("one", &[]), create_item("two", &[]), link]).unwrap();

    // A weight that the relation does not have, the same in all three places that hold it.
    let kind = engine.schema().relations[0].id;
    engine
        .run_maintenance_write(|txn, _, dbs| {
            let mut edge = PackedEdge::decode(RelKey(1), &txn.get(dbs.relations, &RelKey(1).to_ne_bytes())?.unwrap())?;
            edge.weight = 2.0;
            txn.put(dbs.relations, &RelKey(1).to_ne_bytes(), &edge.encode())?;
            for (tag, from, to) in [(TAG_ADJ_OUT, edge.src, edge.dst), (TAG_ADJ_IN, edge.dst, edge.src)] {
                let value = [to.to_be_bytes(), edge.weight.to_bits().to_le_bytes()].concat();
                txn.put(dbs.adj, &adj_key(tag, from, kind, RelKey(1)), &value)?;
            }
            Ok(())
        })
        .unwrap();
    let found = || engine.with_read_pinned(|ro, schema| check_primary_integrity(ro, schema, &engine.dbs, 8)).unwrap();
    assert_eq!(found(), ["primary(constraints): relation 'next' from 'one' to 'two': weight 2 is not allowed"]);

    let (ro, schema) = engine.begin_read_pinned().unwrap();
    let edge = ro.get(engine.dbs.relations, &RelKey(1).to_ne_bytes()).unwrap().unwrap().into_owned();
    let edge = PackedEdge::decode(RelKey(1), &edge).unwrap();
    engine.store.inject_snapshot_expired_failures(1);
    let judge = |report: &mut dyn FnMut(String)| {
        let mut report = |violation| report(violation);
        super::constraints::report_edge_violations(&ro, &schema, &engine.dbs, &schema.relations[0], &edge, &mut report)
    };
    let error = judge(&mut |violation| panic!("reported {violation}")).unwrap_err();
    assert_eq!(error.code, ErrorCode::SnapshotExpired);
    let mut reported = 0;
    judge(&mut |_| reported += 1).unwrap();
    assert_eq!(reported, 1);

    // Nothing holds for the relation once it is no longer declared.
    raw.relations.clear();
    engine.set_schema(&raw).unwrap();
    assert_eq!(found(), [""; 0]);
}
