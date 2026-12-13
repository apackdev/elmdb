use super::*;

#[test]
fn decode_compound_columns_roundtrips_all_scalar_hints() {
    let vals = [
        CanonicalValue::Bool(true),
        CanonicalValue::Int(i64::MIN + 3),
        CanonicalValue::Timestamp { ms: -123_456, ns: 987_654_321 },
        CanonicalValue::EntityRef(0x0102_0304_0506_0708),
        CanonicalValue::String("a\0b\0c".into()),
        CanonicalValue::DanglingRef("ext-99".into()),
    ];
    let refs: Vec<&CanonicalValue> = vals.iter().collect();
    let ValueKeyClass::Indexed(payload) = encode_compound_values(&refs) else {
        panic!("expected Indexed");
    };

    assert_eq!(decode_compound_column(&payload, 0, ValueDecodeHint::Bool).unwrap(), Some(vals[0].clone()));
    assert_eq!(decode_compound_column(&payload, 1, ValueDecodeHint::Int).unwrap(), Some(vals[1].clone()));
    assert_eq!(decode_compound_column(&payload, 2, ValueDecodeHint::Timestamp).unwrap(), Some(vals[2].clone()));
    assert_eq!(decode_compound_column(&payload, 3, ValueDecodeHint::Ref).unwrap(), Some(vals[3].clone()));
    assert_eq!(decode_compound_column(&payload, 4, ValueDecodeHint::String).unwrap(), Some(vals[4].clone()));
    assert_eq!(decode_compound_column(&payload, 5, ValueDecodeHint::Ref).unwrap(), Some(vals[5].clone()));
    // Hint mismatch returns Ok(None) cleanly without error.
    assert_eq!(decode_compound_column(&payload, 0, ValueDecodeHint::Int).unwrap(), None);
    // Numeric pair decoder round-trips exact i64 > 2^53.
    let (hi, delta) = decode_compound_numeric_pair(&payload, 1).unwrap().unwrap();
    assert_eq!((hi as i128) + i128::from(delta), i128::from(i64::MIN + 3));
    assert_eq!(decode_compound_numeric_pair(&payload, 0).unwrap(), None);
}

#[test]
fn compute_compound_bounds_handles_ranges_prefixes_and_empty_cases() {
    let p0 = CanonicalValue::String("t01".into());
    let lo = CanonicalValue::Int(10);
    let hi = CanonicalValue::Int(20);

    let CompoundBounds::Range(s1, e1) =
        compute_compound_bounds(&[&p0], TrailingBound::Range { low: Some((&lo, true)), high: Some((&hi, false)) })
    else {
        panic!("expected Range");
    };
    assert!(s1 < e1);

    // Inverted range is Empty.
    assert_eq!(
        compute_compound_bounds(&[&p0], TrailingBound::Range { low: Some((&hi, true)), high: Some((&lo, true)) }),
        CompoundBounds::Empty
    );
    // Exclusive equal bounds are Empty.
    assert_eq!(
        compute_compound_bounds(&[&p0], TrailingBound::Range { low: Some((&lo, false)), high: Some((&lo, true)) }),
        CompoundBounds::Empty
    );
    // Cross-type bounds (Int vs String -> distinct PART_* tags) are Empty.
    let s_hi = CanonicalValue::String("z".into());
    assert_eq!(
        compute_compound_bounds(&[&p0], TrailingBound::Range { low: Some((&lo, true)), high: Some((&s_hi, true)) }),
        CompoundBounds::Empty
    );
    // Null prefix is Unindexable.
    assert_eq!(compute_compound_bounds(&[&CanonicalValue::Null], TrailingBound::None), CompoundBounds::Unindexable);
    // StartsWith with NUL byte produces valid non-empty range with exact 0x00 0xFF escaping.
    let CompoundBounds::Range(sp_s, sp_e) = compute_compound_bounds(&[], TrailingBound::StartsWith("a\0b")) else {
        panic!("expected StartsWith Range");
    };
    assert_eq!(sp_s, vec![TAG_MAIN, PART_STRING, b'a', 0x00, 0xFF, b'b']);
    assert!(sp_s < sp_e);

    // Exact boundary: `prefix.len() + high_buf.len() == 503` must remain Range (not Unindexable).
    let p400 = CanonicalValue::String("p".repeat(400)); // prefix len = 1 + (1 + 400 + 2) = 404
    let h96 = CanonicalValue::String("h".repeat(96)); // buf len = 1 + 96 + 2 = 99 -> 404 + 99 = 503
    assert!(matches!(
        compute_compound_bounds(&[&p400], TrailingBound::Range { low: None, high: Some((&h96, true)) }),
        CompoundBounds::Range(_, _)
    ));

    // Exact boundary: `StartsWith` of length `MAX_INDEXED_STRING` must remain Range (not Empty).
    let max_prefix = "x".repeat(MAX_INDEXED_STRING);
    assert!(matches!(
        compute_compound_bounds(&[], TrailingBound::StartsWith(&max_prefix)),
        CompoundBounds::Range(_, _)
    ));
}

#[test]
fn value_part_decoders_and_skip_exact_boundaries() {
    // `i = 1`: `i + 2 = 3 != i * 2 = 2`.
    assert_eq!(decode_order_preserving_bytes(b"a\0\0").unwrap(), (b"a".to_vec(), 3));

    // Exact-length and truncated checks for `skip_value_part`.
    let num_exact = [PART_NUMERIC; 1 + NUMERIC_INDEX_KEY_LEN];
    assert_eq!(skip_value_part(&num_exact).unwrap(), 1 + NUMERIC_INDEX_KEY_LEN);
    assert!(skip_value_part(&num_exact[..NUMERIC_INDEX_KEY_LEN]).is_err());

    let ts_exact = [PART_TIMESTAMP; 13];
    assert_eq!(skip_value_part(&ts_exact).unwrap(), 13);
    assert!(skip_value_part(&ts_exact[..12]).is_err());

    let ref_exact = [PART_ENTITY_REF; 9];
    assert_eq!(skip_value_part(&ref_exact).unwrap(), 9);
    assert!(skip_value_part(&ref_exact[..7]).is_err());

    // Exact-length and truncated checks for `decode_value_part_with_hint`.
    assert_eq!(
        decode_value_part_with_hint(&[PART_BOOL, 1], ValueDecodeHint::Bool).unwrap(),
        (Some(CanonicalValue::Bool(true)), 2)
    );
    let mut num_buf = Vec::new();
    assert_eq!(encode_value_part(&CanonicalValue::Int(42), &mut num_buf), ValuePartStatus::Ok);
    assert_eq!(
        decode_value_part_with_hint(&num_buf, ValueDecodeHint::Int).unwrap(),
        (Some(CanonicalValue::Int(42)), 1 + NUMERIC_INDEX_KEY_LEN)
    );
    assert!(decode_value_part_with_hint(&[PART_TIMESTAMP, 0, 0, 0, 0], ValueDecodeHint::Timestamp).is_err());
    // Exact 13-byte positive timestamp roundtrip (kills `<` -> `<=` at line 239 and `^` -> `|` at line 243).
    let mut ts_buf = Vec::new();
    let ts_val = CanonicalValue::Timestamp { ms: 1_700_000_000_000, ns: 42 };
    assert_eq!(encode_value_part(&ts_val, &mut ts_buf), ValuePartStatus::Ok);
    assert_eq!(ts_buf.len(), 13);
    assert_eq!(decode_value_part_with_hint(&ts_buf, ValueDecodeHint::Timestamp).unwrap(), (Some(ts_val), 13));

    // Exact-length, truncated, and consumed-length checks (kills lines 132, 163, 188, 190, 232, 248, 258, 264, 294).
    assert!(decode_order_preserving_bytes(&[b'a', 0x00]).is_err());
    assert!(skip_value_part(&[PART_BOOL]).is_err());
    assert_eq!(skip_value_part(&[PART_BOOL, 1]).unwrap(), 2);
    assert!(skip_value_part(&[PART_STRING, b'a']).is_err());
    assert!(skip_value_part(&[PART_STRING, b'a', 0x00]).is_err());
    assert!(decode_value_part_with_hint(&[PART_NUMERIC; 10], ValueDecodeHint::Int).is_err());
    assert!(decode_compound_numeric_pair(&[PART_NUMERIC; 10], 0).is_err());
    assert!(decode_value_part_with_hint(&[PART_ENTITY_REF; 8], ValueDecodeHint::Ref).is_err());
    let ref_9 = [PART_ENTITY_REF, 0, 0, 0, 0, 0, 0, 0, 7];
    assert_eq!(
        decode_value_part_with_hint(&ref_9, ValueDecodeHint::Ref).unwrap(),
        (Some(CanonicalValue::EntityRef(7)), 9)
    );
    let mut s_buf = Vec::new();
    assert_eq!(encode_value_part(&CanonicalValue::String("abc".into()), &mut s_buf), ValuePartStatus::Ok);
    assert_eq!(
        decode_value_part_with_hint(&s_buf, ValueDecodeHint::String).unwrap(),
        (Some(CanonicalValue::String("abc".into())), 6)
    );
    let mut dr_buf = Vec::new();
    assert_eq!(encode_value_part(&CanonicalValue::DanglingRef("abc".into()), &mut dr_buf), ValuePartStatus::Ok);
    assert_eq!(
        decode_value_part_with_hint(&dr_buf, ValueDecodeHint::Ref).unwrap(),
        (Some(CanonicalValue::DanglingRef("abc".into())), 6)
    );

    // `compute_compound_bounds` exact 503-byte boundaries (kills lines 1087, 1105, 1115, 1184).
    let s246 = CanonicalValue::String("a".repeat(246));
    let s250 = CanonicalValue::String("b".repeat(250));
    let s260 = CanonicalValue::String("c".repeat(260));
    let s300 = CanonicalValue::String("d".repeat(300));
    // `prefix.len() = 1 + (1+250+2) + (1+246+2) = 503` exact -> Range; `> 503` -> Unindexable.
    assert!(matches!(compute_compound_bounds(&[&s250, &s246], TrailingBound::None), CompoundBounds::Range(_, _)));
    assert_eq!(compute_compound_bounds(&[&s300, &s300], TrailingBound::None), CompoundBounds::Unindexable);
    // Trailing Range `low`/`high`: `254 + 249 = 503` exact -> Range; `> 503` -> Unindexable.
    assert!(matches!(
        compute_compound_bounds(&[&s250], TrailingBound::Range { low: Some((&s246, true)), high: Some((&s246, true)) }),
        CompoundBounds::Range(_, _)
    ));
    assert_eq!(
        compute_compound_bounds(&[&s260], TrailingBound::Range { low: Some((&s260, true)), high: None }),
        CompoundBounds::Unindexable
    );
    assert_eq!(
        compute_compound_bounds(&[&s260], TrailingBound::Range { low: None, high: Some((&s260, true)) }),
        CompoundBounds::Unindexable
    );
    // Trailing StartsWith: `254 + 1 + 248 = 503` exact -> Range; `> 503` -> Empty.
    let p248 = "e".repeat(248);
    let p260 = "f".repeat(260);
    assert!(matches!(compute_compound_bounds(&[&s250], TrailingBound::StartsWith(&p248)), CompoundBounds::Range(_, _)));
    assert_eq!(compute_compound_bounds(&[&s260], TrailingBound::StartsWith(&p260)), CompoundBounds::Empty);
}

#[test]
fn probe_range_cardinality_and_scan_string_keys_guided_boundaries() {
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvRead, KvStore, KvWrite};

    struct UncountedReadTxn<'a, R: KvRead>(&'a R);
    impl<R: KvRead> KvRead for UncountedReadTxn<'_, R> {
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
            flags: DbFlags,
        ) -> std::result::Result<Option<elmdb_storage::SubDbHandle>, elmdb_storage::StorageError> {
            self.0.open_subdb_existing(name, flags)
        }
    }

    let store = SimKvStore::new(SimKvConfig::default());
    let mut rw = store.begin_write().unwrap();
    let db = rw.open_subdb("vidx_probe_test", DbFlags::DEFAULT).unwrap();
    for i in 0u64..5 {
        let ValueKeyClass::Indexed(p) = encode_compound_values(&[&CanonicalValue::String(format!("s{i}"))]) else {
            panic!("indexed");
        };
        insert_posting(&mut rw, db, &p, EntityKey(i + 1), format!("e{i}").as_bytes(), false, "vidx_probe_test")
            .unwrap();
    }
    // Add a `PART_DANGLING_REF` entry (`[TAG_MAIN, 0x06, ...]`) directly after `PART_STRING` (`0x05`)
    // to test `k[0] == TAG_MAIN && k[1] != PART_STRING` (kills second `|| -> &&` in `scan_string_keys_guided`).
    let ValueKeyClass::Indexed(dr) = encode_compound_values(&[&CanonicalValue::DanglingRef("dangling".into())]) else {
        panic!("indexed");
    };
    insert_posting(&mut rw, db, &dr, EntityKey(99), b"e99", false, "vidx_probe_test").unwrap();
    rw.commit().unwrap();

    let ro = store.begin_read().unwrap();
    // Empty range (`start_inc >= end_exc`) with `max_probe_keys > 0` returns `(0, true)`,
    // while valid range with `max_probe_keys == 0` returns `(0, false)` (kills 1486 `|| -> &&` & 1487 `>= -> <`).
    assert_eq!(
        probe_range_cardinality(&ro, db, &[TAG_MAIN, PART_STRING], &[TAG_MAIN, PART_STRING], 4).unwrap(),
        (0, true)
    );
    assert_eq!(
        probe_range_cardinality(&ro, db, &[TAG_MAIN, PART_STRING], &[TAG_MAIN, PART_STRING + 1], 0).unwrap(),
        (0, false)
    );
    // Counted backend (`SimKvStore::count_in`) returns exact `(5, true)` in O(log N) regardless of `max_probe_keys`.
    assert_eq!(
        probe_range_cardinality(&ro, db, &[TAG_MAIN, PART_STRING], &[TAG_MAIN, PART_STRING + 1], 2).unwrap(),
        (5, true)
    );
    // Uncounted backend (`max_probe_keys = 2` on 5 distinct keys) must stop early (`exact == false`, kills `+=` -> `*=`).
    let uncounted = UncountedReadTxn(&ro);
    let (count, exact) =
        probe_range_cardinality(&uncounted, db, &[TAG_MAIN, PART_STRING], &[TAG_MAIN, PART_STRING + 1], 2).unwrap();
    assert!(!exact, "uncounted probe must stop after max_probe_keys=2");
    assert_eq!(count, 2);
    assert_eq!(
        probe_range_cardinality(&uncounted, db, &[TAG_MAIN, PART_STRING], &[TAG_MAIN, PART_STRING + 1], 10).unwrap(),
        (5, true)
    );

    let hits = scan_string_keys_guided(&ro, db, |_s| Ok(GuidedAction::Accept(1.0))).unwrap();
    assert_eq!(hits.len(), 5, "DanglingRef partition must not be scanned as PART_STRING");
    drop(ro);

    // Second sub-DB with ONLY a string key + raw `[0x05, PART_STRING, 0xFF]` (invalid UTF-8)
    // so `k[0] != TAG_MAIN && k[1] == PART_STRING` kills first `|| -> &&` in `scan_string_keys_guided`!
    let mut rw2 = store.begin_write().unwrap();
    let db2 = rw2.open_subdb("vidx_probe_test2", DbFlags::DEFAULT).unwrap();
    let ValueKeyClass::Indexed(p0) = encode_compound_values(&[&CanonicalValue::String("only".into())]) else {
        panic!("indexed");
    };
    insert_posting(&mut rw2, db2, &p0, EntityKey(1), b"only-1", false, "vidx_probe_test2").unwrap();
    rw2.put(db2, &[0x05, PART_STRING, 0xFF, 0x00, 0x00], &[0u8; 4]).unwrap();
    rw2.commit().unwrap();

    let ro2 = store.begin_read().unwrap();
    let hits2 = scan_string_keys_guided(&ro2, db2, |_s| Ok(GuidedAction::Accept(1.0))).unwrap();
    assert_eq!(hits2, vec![(EntityKey(1), 1.0)]);
    assert_eq!(count_without_keys(&ro2, db2).unwrap(), 0);
    drop(ro2);

    // `count_without_keys` with 2 TAG_WITHOUT keys + 1 TAG_MAIN key (kills lines 835, 842, 845).
    let mut rw2b = store.begin_write().unwrap();
    let mut wk1 = vec![TAG_WITHOUT];
    wk1.extend_from_slice(&EntityKey(10).to_be_bytes());
    let mut wk2 = vec![TAG_WITHOUT];
    wk2.extend_from_slice(&EntityKey(20).to_be_bytes());
    rw2b.put(db2, &wk1, &[]).unwrap();
    rw2b.put(db2, &wk2, &[]).unwrap();
    rw2b.commit().unwrap();
    let ro2b = store.begin_read().unwrap();
    assert_eq!(count_without_keys(&ro2b, db2).unwrap(), 2);
    assert_eq!(count_without_keys(&UncountedReadTxn(&ro2b), db2).unwrap(), 2);
    drop(ro2b);

    // Third sub-DB: corrupt 2-byte `[TAG_MAIN, PART_STRING]` key kills `< -> ==` and `< -> <=` at line 1534!
    let mut rw3 = store.begin_write().unwrap();
    let db3 = rw3.open_subdb("vidx_probe_test3", DbFlags::DEFAULT).unwrap();
    rw3.put(db3, &[TAG_MAIN, PART_STRING], &[0u8; 4]).unwrap();
    rw3.commit().unwrap();
    let ro3 = store.begin_read().unwrap();
    assert_eq!(
        scan_string_keys_guided(&ro3, db3, |_| Ok(GuidedAction::Accept(1.0))).unwrap_err().code,
        ErrorCode::Corrupted
    );
    drop(ro3);

    // Fourth sub-DB: `GuidedAction::SeekTo` forward jump (skipping `"ab"`), embedded NUL (`"b\0c"`),
    // backward seek (`"a"` -> `cur.next()`), and >503-byte target truncation (kills 1553, 1559, 1565)!
    let mut rw4 = store.begin_write().unwrap();
    let db4 = rw4.open_subdb("vidx_probe_test4", DbFlags::DEFAULT).unwrap();
    for (i, s) in ["aa", "ab", "az", "b\0c", "zz"].into_iter().enumerate() {
        let ValueKeyClass::Indexed(p) = encode_compound_values(&[&CanonicalValue::String(s.into())]) else {
            panic!("indexed");
        };
        insert_posting(&mut rw4, db4, &p, EntityKey((i + 1) as u64), b"", false, "vidx_probe_test4").unwrap();
    }
    rw4.commit().unwrap();
    let ro4 = store.begin_read().unwrap();
    let mut visited = Vec::new();
    let hits4 = scan_string_keys_guided(&ro4, db4, |s| {
        visited.push(s.to_string());
        match s {
            "aa" => Ok(GuidedAction::SeekTo(b"az".to_vec())),
            "az" => Ok(GuidedAction::SeekTo(b"b\0c".to_vec())),
            "b\0c" => Ok(GuidedAction::SeekTo(b"a".to_vec())), // backward -> must use cur.next() to "zz"
            "zz" => Ok(GuidedAction::SeekTo(vec![b'z'; 600])), // >503 bytes -> breaks cleanly at cap
            _ => Ok(GuidedAction::Accept(1.0)),
        }
    })
    .unwrap();
    assert!(hits4.is_empty());
    assert_eq!(visited, vec!["aa", "az", "b\0c", "zz"], "SeekTo must skip \"ab\", handle NUL, and advance cleanly");
}

#[test]
fn value_index_chunk_cursor_next_covered_tracks_buf_pos_and_is_done() {
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvStore, KvWrite};

    let store = SimKvStore::new(SimKvConfig::default());
    let mut rw = store.begin_write().unwrap();
    let db = rw.open_subdb("vidx_cov_test", DbFlags::DEFAULT).unwrap();
    let ValueKeyClass::Indexed(payload) = encode_compound_values(&[&CanonicalValue::Int(7)]) else {
        panic!("indexed");
    };
    for k in 1u64..=3 {
        insert_posting(&mut rw, db, &payload, EntityKey(k), format!("ext-{k}").as_bytes(), false, "vidx_cov_test")
            .unwrap();
    }
    rw.commit().unwrap();

    let ro = store.begin_read().unwrap();
    let mut cur = ValueIndexChunkCursor::new(vec![TAG_MAIN], vec![TAG_MAIN + 1], false);
    assert!(!cur.is_done());

    // Pre-populate `out` with 1 sentinel entry so `start_len > 0` tests `out.len() - start_len`.
    let mut out = vec![(EntityKey(999), Vec::new())];
    let n1 = cur.next_covered(&ro, db, 1, &mut out).unwrap();
    assert_eq!(n1, 1);
    assert_eq!(out.len(), 2);
    assert_eq!(out[1].0, EntityKey(1));
    assert!(!cur.is_done());

    // Pull remaining 2 entries with `demand = 5 > buf.len() - buf_pos` (kills `-` -> `+` at line 1279!).
    let n2 = cur.next_covered(&ro, db, 5, &mut out).unwrap();
    assert_eq!(n2, 2);
    assert_eq!(out.len(), 4);
    assert_eq!(out[2].0, EntityKey(2));
    assert_eq!(out[3].0, EntityKey(3));

    // Exhausting cursor flips `is_done()` to true.
    assert_eq!(cur.next_covered(&ro, db, 4, &mut out).unwrap(), 0);
    assert!(cur.is_done());

    // Same boundary checks for `next_keys` with pre-populated `out` (`start_len == 2`, kills lines 1253-1265!).
    let mut kcur = ValueIndexChunkCursor::new(vec![TAG_MAIN], vec![TAG_MAIN + 1], false);
    assert_eq!(kcur.last_entry(), None);
    let mut kout = vec![EntityKey(998), EntityKey(999)];
    assert_eq!(kcur.next_keys(&ro, db, 1, &mut kout).unwrap(), 1);
    assert_eq!(kout.len(), 3);
    assert_eq!(kcur.next_keys(&ro, db, 5, &mut kout).unwrap(), 2);
    assert_eq!(kout, vec![EntityKey(998), EntityKey(999), EntityKey(1), EntityKey(2), EntityKey(3)]);
    assert_eq!(kcur.next_keys(&ro, db, 4, &mut kout).unwrap(), 0);
    assert!(kcur.is_done());

    // Regression M2: fallback `skip_offset` must leave `last_entry() == None` until a post-offset
    // entry is actually yielded (matching the `rank`/`select` fast path identically).
    let mut scur = ValueIndexChunkCursor::new(vec![TAG_MAIN], vec![TAG_MAIN + 1], false);
    scur.skip_offset(&ro, db, 3).unwrap();
    assert_eq!(scur.last_entry(), None, "skipped entries must not appear as last_entry()");
    let mut sout = Vec::new();
    assert_eq!(scur.next_keys(&ro, db, 4, &mut sout).unwrap(), 0);
    assert_eq!(scur.last_entry(), None);

    let mut scur2 = ValueIndexChunkCursor::new(vec![TAG_MAIN], vec![TAG_MAIN + 1], true);
    scur2.skip_offset(&ro, db, 1).unwrap();
    assert_eq!(scur2.last_entry(), None);
    let mut sout2 = Vec::new();
    assert_eq!(scur2.next_keys(&ro, db, 1, &mut sout2).unwrap(), 1);
    assert_eq!(sout2, vec![EntityKey(2)]);
    assert_eq!(scur2.last_entry().map(|(ek, _)| ek), Some(EntityKey(2)));
}

#[test]
fn stack3_unique_hash_apply_delta_collision_and_all_value_variants() {
    use elmdb_engine::{RowHeader, SystemDbs, TypeId};
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvStore};
    use std::collections::BTreeMap;

    // 1. `hash_canonical_value_for_unique` exercises every `CanonicalValue` variant & Int/Float parity!
    let h_of = |v: &CanonicalValue| {
        let mut h = Sha256::new();
        hash_canonical_value_for_unique(&mut h, v);
        let out: [u8; 32] = h.finalize().into();
        out
    };
    assert_eq!(h_of(&CanonicalValue::Int(5)), h_of(&CanonicalValue::Float(5.0)));
    assert_ne!(h_of(&CanonicalValue::Null), h_of(&CanonicalValue::Bool(false)));
    assert_ne!(h_of(&CanonicalValue::Bool(false)), h_of(&CanonicalValue::Bool(true)));
    assert_ne!(h_of(&CanonicalValue::Float(f64::NAN)), h_of(&CanonicalValue::Float(1.0)));
    assert_ne!(
        h_of(&CanonicalValue::Timestamp { ms: 100, ns: 1 }),
        h_of(&CanonicalValue::Timestamp { ms: 100, ns: 2 })
    );
    assert_ne!(h_of(&CanonicalValue::EntityRef(7)), h_of(&CanonicalValue::Int(7)));
    assert_ne!(h_of(&CanonicalValue::DanglingRef("a".into())), h_of(&CanonicalValue::String("a".into())));
    assert_ne!(h_of(&CanonicalValue::Bytes(vec![1, 2])), h_of(&CanonicalValue::String("\x01\x02".into())));
    assert_ne!(
        h_of(&CanonicalValue::Array(vec![CanonicalValue::String("ab".into()), CanonicalValue::String("c".into())])),
        h_of(&CanonicalValue::Array(vec![CanonicalValue::String("a".into()), CanonicalValue::String("bc".into())]))
    );

    // 2. Direct `apply_delta` on unique `Long -> Long` & `Unordered -> Unordered` (non-short-circuit!)
    //    + `remove_row` freeing a unique `Long` string + synthetic `TAG_UNIQUE_HASH` collision proving
    //    `rows_equal_on_fields` rejects false hash-prefix collisions!
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let dbs = SystemDbs::open_or_create(&mut txn).unwrap();
    let db = txn.open_subdb("idx_uniq_test", DbFlags::DEFAULT).unwrap();
    let fid = FieldId(1);
    let spec = ValueIndexSpec {
        db,
        index_name: "u_test",
        fields: &[fid],
        unique: true,
        store_ext_id: true,
        include: &[],
        preview_field: None,
    };

    let mk_row = |ext: &str, v: CanonicalValue| PackedRow {
        header: RowHeader::new(TypeId(1), 1, ext.into(), 1, 1, 1, 0),
        fields: BTreeMap::from([(fid, v)]),
        extra: BTreeMap::new(),
    };
    let store_row = |txn: &mut <SimKvStore as KvStore>::RwTxn, ek: EntityKey, row: &PackedRow| {
        let enc = elmdb_engine::row::encode_row(row).unwrap();
        for (bfid, b) in enc.blobs {
            txn.put(dbs.blobs, &elmdb_engine::row::blob_key(ek, bfid), &b).unwrap();
        }
        txn.put(dbs.entities, &ek.to_ne_bytes(), &enc.row_bytes).unwrap();
    };

    let long_a = "A".repeat(500);
    let long_b = "B".repeat(500);
    let r1_a = mk_row("r1", CanonicalValue::String(long_a.clone()));
    let r2_b = mk_row("r2", CanonicalValue::String(long_b.clone()));
    store_row(&mut txn, EntityKey(1), &r1_a);
    store_row(&mut txn, EntityKey(2), &r2_b);
    apply_delta(&mut txn, &dbs, spec, EntityKey(1), None, Some(&r1_a)).unwrap();
    apply_delta(&mut txn, &dbs, spec, EntityKey(2), None, Some(&r2_b)).unwrap();

    // Direct `apply_delta` Long -> Long colliding with r2 fails UniqueViolation!
    let r1_b = mk_row("r1", CanonicalValue::String(long_b.clone()));
    assert_eq!(
        apply_delta(&mut txn, &dbs, spec, EntityKey(1), Some(&r1_a), Some(&r1_b)).unwrap_err().code,
        ErrorCode::UniqueViolation
    );
    // Updating r1 to `long_c` removes old `long_a` hash so r3 can now take `long_a`!
    let r1_c = mk_row("r1", CanonicalValue::String("C".repeat(500)));
    store_row(&mut txn, EntityKey(1), &r1_c);
    apply_delta(&mut txn, &dbs, spec, EntityKey(1), Some(&r1_a), Some(&r1_c)).unwrap();
    let r3_a = mk_row("r3", CanonicalValue::String(long_a));
    store_row(&mut txn, EntityKey(3), &r3_a);
    apply_delta(&mut txn, &dbs, spec, EntityKey(3), None, Some(&r3_a)).unwrap();

    // Direct `apply_delta` Unordered -> Unordered colliding fails, non-colliding succeeds!
    let u1 = mk_row("u1", CanonicalValue::Bytes(vec![1, 2]));
    let u2 = mk_row("u2", CanonicalValue::Bytes(vec![3, 4]));
    store_row(&mut txn, EntityKey(4), &u1);
    store_row(&mut txn, EntityKey(5), &u2);
    apply_delta(&mut txn, &dbs, spec, EntityKey(4), None, Some(&u1)).unwrap();
    apply_delta(&mut txn, &dbs, spec, EntityKey(5), None, Some(&u2)).unwrap();
    assert_eq!(
        apply_delta(&mut txn, &dbs, spec, EntityKey(4), Some(&u1), Some(&u2)).unwrap_err().code,
        ErrorCode::UniqueViolation
    );

    // Synthetic hash-collision test: inject a fake `TAG_UNIQUE_HASH` pointing to `EntityKey(5)` (`[3,4]`)
    // under the exact hash of `[9, 9]` -> inserting `EntityKey(6)` with `[9, 9]` MUST succeed because
    // `rows_equal_on_fields` compares actual primary rows!
    let u6 = mk_row("u6", CanonicalValue::Bytes(vec![9, 9]));
    let fake_hash = hash_row_unique_tuple(&u6, &[fid]);
    txn.put(db, &unique_hash_key(&fake_hash, EntityKey(5)), &[]).unwrap();
    store_row(&mut txn, EntityKey(6), &u6);
    insert_row(&mut txn, &dbs, spec, EntityKey(6), Some(&u6)).unwrap();
}

#[test]
fn value_index_chunk_cursor_keyset_seek_inline_and_bucketed_asc_desc() {
    use elmdb_engine::{RowHeader, SystemDbs, TypeId};
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvStore, KvWrite};
    use std::collections::BTreeMap;

    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let dbs = SystemDbs::open_or_create(&mut txn).unwrap();
    let db = txn.open_subdb("idx_keyset", DbFlags::DEFAULT).unwrap();
    let fid = FieldId(1);
    let spec = ValueIndexSpec {
        db,
        index_name: "idx_keyset",
        fields: &[fid],
        unique: false,
        store_ext_id: true,
        include: &[],
        preview_field: None,
    };

    let mk_row = |id: &str, v: i64| PackedRow {
        header: RowHeader::new(TypeId(1), 1, id.into(), 1, 1, 1, 0),
        fields: BTreeMap::from([(fid, CanonicalValue::Int(v))]),
        extra: BTreeMap::new(),
    };

    // Value 10: inline duplicates (3 keys: 1, 5, 9).
    // Value 20: bucketed duplicates (300 keys > INLINE_POSTING_LIMIT = 256) spanning
    //           bucket 0 (keys 10..110), bucket 2 (keys 520..620), and bucket 3 (keys 780..880),
    //           with bucket 1 intentionally absent to test gap-bucket seeks!
    // Value 30: inline duplicates (2 keys: 1000, 1005).
    let mut expected_asc: Vec<(i64, EntityKey)> = Vec::new();
    for &ek_u64 in &[1u64, 5, 9] {
        let ek = EntityKey(ek_u64);
        let r = mk_row(&format!("a{ek_u64}"), 10);
        insert_row(&mut txn, &dbs, spec, ek, Some(&r)).unwrap();
        expected_asc.push((10, ek));
    }
    for ek_u64 in (10u64..110).chain(520u64..620).chain(780u64..880) {
        let ek = EntityKey(ek_u64);
        let r = mk_row(&format!("b{ek_u64}"), 20);
        insert_row(&mut txn, &dbs, spec, ek, Some(&r)).unwrap();
        expected_asc.push((20, ek));
    }
    for &ek_u64 in &[1000u64, 1005] {
        let ek = EntityKey(ek_u64);
        let r = mk_row(&format!("c{ek_u64}"), 30);
        insert_row(&mut txn, &dbs, spec, ek, Some(&r)).unwrap();
        expected_asc.push((30, ek));
    }
    txn.commit().unwrap();

    let rtxn = store.begin_read().unwrap();
    let ValueKeyClass::Indexed(enc20) = encode_compound_values(&[&CanonicalValue::Int(20)]) else {
        panic!("expected indexed");
    };
    assert_eq!(
        rtxn.get(db, &main_entity_key(&enc20, EntityKey(10))).unwrap().as_deref(),
        Some(b"b10".as_slice()),
        "value 20 entry must carry ext_id when store_ext_id=true"
    );

    let drain_after = |val: i64, after_ek: EntityKey, reverse: bool| -> Vec<EntityKey> {
        let ValueKeyClass::Indexed(enc) = encode_compound_values(&[&CanonicalValue::Int(val)]) else {
            panic!("expected indexed");
        };
        let mut cur = ValueIndexChunkCursor::new_after_value(&enc, after_ek, reverse);
        let mut out = Vec::new();
        let mut tmp = Vec::new();
        while cur.next_keys(&rtxn, db, 17, &mut tmp).unwrap() > 0 {
            out.extend_from_slice(&tmp);
            tmp.clear();
        }
        out
    };

    let ref_after = |val: i64, after_ek: EntityKey, reverse: bool| -> Vec<EntityKey> {
        let mut v = expected_asc.clone();
        if reverse {
            v.reverse();
        }
        v.into_iter()
            .filter(|&(x, ek)| if !reverse { (x, ek) > (val, after_ek) } else { (x, ek) < (val, after_ek) })
            .map(|(_, ek)| ek)
            .collect()
    };

    let probes: &[(i64, u64)] = &[
        (5, 0),         // before all values
        (10, 0),        // inline exact value, before first key
        (10, 1),        // inline exact key (first)
        (10, 5),        // inline exact key (middle)
        (10, 9),        // inline exact key (last -> advances to next value)
        (10, 50),       // inline past last key
        (15, 100),      // nonexistent value between 10 and 20
        (20, 0),        // bucketed exact value, key 0 (tests checked_sub(1) None in Desc!)
        (20, 10),       // bucketed first key of bucket 0
        (20, 55),       // bucketed middle of bucket 0
        (20, 109),      // bucketed last key of bucket 0 (tests empty-bucket loop in Asc!)
        (20, 255),      // bucketed offset 255 -> skips directly to bucket 1+
        (20, 300),      // bucketed gap bucket 1 (nonexistent -> tests k != seek in Desc!)
        (20, 520),      // bucketed first key of bucket 2 (tests empty-bucket loop in Desc!)
        (20, 570),      // bucketed middle of bucket 2
        (20, 619),      // bucketed last key of bucket 2 (tests crossing to bucket 3 in Asc!)
        (20, 780),      // bucketed first key of bucket 3
        (20, 830),      // bucketed middle of bucket 3
        (20, 879),      // bucketed last key of bucket 3
        (20, 900),      // bucketed past all buckets (tests seek_ge == None / last in Desc!)
        (20, u64::MAX), // bucketed u64::MAX (tests checked_add(1) None in Asc!)
        (30, 1000),     // last value inline exact
        (30, 1005),     // very last entry
        (40, 9999),     // past all values
    ];

    for &(val, ek_u64) in probes {
        let ek = EntityKey(ek_u64);
        assert_eq!(drain_after(val, ek, false), ref_after(val, ek, false), "Asc keyset mismatch at ({val}, {ek_u64})");
        assert_eq!(drain_after(val, ek, true), ref_after(val, ek, true), "Desc keyset mismatch at ({val}, {ek_u64})");
    }
}

#[test]
fn is_single_value_indexable_matches_encode_compound_values_exactly() {
    let mut s_448_51_nuls = "a".repeat(448 - 51);
    s_448_51_nuls.push_str(&"\0".repeat(51)); // 448 + 51 + 3 = 502 (exact fit!)
    let mut s_448_52_nuls = "a".repeat(448 - 52);
    s_448_52_nuls.push_str(&"\0".repeat(52)); // 448 + 52 + 3 = 503 (overflow!)
    let samples: Vec<CanonicalValue> = vec![
        CanonicalValue::Null,
        CanonicalValue::Bool(false),
        CanonicalValue::Bool(true),
        CanonicalValue::Int(-1),
        CanonicalValue::Int(i64::MAX),
        CanonicalValue::Float(0.0),
        CanonicalValue::Float(f64::NAN),
        CanonicalValue::Float(f64::INFINITY),
        CanonicalValue::Float(f64::NEG_INFINITY),
        CanonicalValue::Timestamp { ms: 1_000, ns: 99 },
        CanonicalValue::EntityRef(42),
        CanonicalValue::Bytes(vec![1, 2, 3]),
        CanonicalValue::Array(vec![]),
        CanonicalValue::Object(Default::default()),
        CanonicalValue::String("".into()),
        CanonicalValue::String("x".repeat(MAX_INDEXED_STRING)),
        CanonicalValue::String("x".repeat(MAX_INDEXED_STRING + 1)),
        CanonicalValue::String("\0".repeat(249)), // 249 + 249 + 3 = 501 <= 502
        CanonicalValue::String("\0".repeat(250)), // 250 + 250 + 3 = 503 > 502
        CanonicalValue::String(s_448_51_nuls.clone()),
        CanonicalValue::String(s_448_52_nuls.clone()),
        CanonicalValue::DanglingRef("x".repeat(MAX_INDEXED_STRING)),
        CanonicalValue::DanglingRef("x".repeat(MAX_INDEXED_STRING + 1)),
        CanonicalValue::DanglingRef(s_448_51_nuls),
        CanonicalValue::DanglingRef(s_448_52_nuls),
    ];
    for v in &samples {
        let expected = matches!(encode_compound_values(&[v]), ValueKeyClass::Indexed(_));
        assert_eq!(is_single_value_indexable(v), expected, "mismatch for {v:?}");
    }

    // Exact `classify_row` boundary at `MAX_VALUE_INDEX_PAYLOAD_BYTES` (502 ok, 503 & 504 Long):
    // kills `buf.len() > MAX_VALUE_INDEX_PAYLOAD_BYTES` (`>` -> `>=` and `>` -> `==`).
    let mk_pair_row = |a_len: usize, b_len: usize| {
        let mut fields = std::collections::BTreeMap::new();
        fields.insert(FieldId(1), CanonicalValue::String("a".repeat(a_len)));
        fields.insert(FieldId(2), CanonicalValue::String("b".repeat(b_len)));
        PackedRow {
            header: elmdb_engine::RowHeader::new(elmdb_engine::TypeId(1), 2, "r".into(), 1, 1, 1, 0),
            fields,
            extra: Default::default(),
        }
    };
    let fids = [FieldId(1), FieldId(2)];
    // Each ASCII string encodes as `1 + len + 2 = len + 3`, so 2 fields = a_len + b_len + 6.
    assert!(matches!(classify_row(&mk_pair_row(248, 248), &fids), ValueKeyClass::Indexed(b) if b.len() == 502));
    assert_eq!(classify_row(&mk_pair_row(248, 249), &fids), ValueKeyClass::Long);
    assert_eq!(classify_row(&mk_pair_row(249, 249), &fids), ValueKeyClass::Long);
}

#[test]
fn covering_value_inline_cap_preview_and_corruption_checks() {
    let mk_row = |ext_id: &str, entries: Vec<(FieldId, CanonicalValue)>| {
        let mut fields = std::collections::BTreeMap::new();
        for (fid, v) in entries {
            fields.insert(fid, v);
        }
        PackedRow {
            header: elmdb_engine::RowHeader::new(
                elmdb_engine::TypeId(1),
                fields.len() as u16,
                ext_id.into(),
                1,
                1,
                1,
                0,
            ),
            fields,
            extra: Default::default(),
        }
    };

    let inc = [FieldId(1), FieldId(2), FieldId(3), FieldId(4)];

    // 1. Short row: all present fields fit inline (`has_deferred == false`), absent field preserved.
    let short_row = mk_row(
        "msg-01HZYX1234567890ABCDEFGH",
        vec![
            (FieldId(1), CanonicalValue::String("assistant".into())),
            (FieldId(2), CanonicalValue::Float(-0.0)),
            (FieldId(4), CanonicalValue::String("short reply".into())),
        ],
    );
    let enc_short = encode_covering_value(&short_row, &inc, Some((FieldId(4), 256)));
    assert!(enc_short.len() <= COVERING_INLINE_LIMIT);
    assert_eq!(decode_covering_ext_id(&enc_short).unwrap(), "msg-01HZYX1234567890ABCDEFGH");
    let dec_short = decode_covering_value(&enc_short, inc.len()).unwrap();
    assert!(!dec_short.has_deferred);
    assert_eq!(dec_short.ext_id, "msg-01HZYX1234567890ABCDEFGH");
    assert_eq!(dec_short.fields[0], CoveringFieldValue::Inline(CanonicalValue::String("assistant".into())));
    assert_eq!(dec_short.fields[1], CoveringFieldValue::Inline(CanonicalValue::Float(-0.0)));
    assert_eq!(dec_short.fields[2], CoveringFieldValue::Absent);
    assert_eq!(dec_short.fields[3], CoveringFieldValue::Inline(CanonicalValue::String("short reply".into())));

    // 2. Median 2 KiB message with multi-byte UTF-8 right on the 256-byte preview boundary:
    //    metadata stays inline, `text` becomes `DeferredWithPreview` <= 256 B on valid char boundary,
    //    total encoded bytes <= COVERING_INLINE_LIMIT (900 B).
    let emoji_boundary = format!("{}🦀{}", "x".repeat(254), "y".repeat(2000));
    let long_row = mk_row(
        "msg-01HZYX1234567890ABCDEFGH",
        vec![
            (FieldId(1), CanonicalValue::String("assistant".into())),
            (FieldId(2), CanonicalValue::Int(42)),
            (FieldId(3), CanonicalValue::Bool(true)),
            (FieldId(4), CanonicalValue::String(emoji_boundary)),
        ],
    );
    let enc_long = encode_covering_value(&long_row, &inc, Some((FieldId(4), 256)));
    assert!(enc_long.len() <= COVERING_INLINE_LIMIT);
    let dec_long = decode_covering_value(&enc_long, inc.len()).unwrap();
    assert!(dec_long.has_deferred);
    assert_eq!(dec_long.fields[0], CoveringFieldValue::Inline(CanonicalValue::String("assistant".into())));
    assert_eq!(dec_long.fields[1], CoveringFieldValue::Inline(CanonicalValue::Int(42)));
    assert_eq!(dec_long.fields[2], CoveringFieldValue::Inline(CanonicalValue::Bool(true)));
    match &dec_long.fields[3] {
        CoveringFieldValue::DeferredWithPreview(p) => {
            assert_eq!(p.len(), 254, "4-byte emoji at byte 254 must not be split");
            assert!(p.chars().all(|c| c == 'x'));
        }
        other => panic!("expected DeferredWithPreview, got {other:?}"),
    }

    // 3. Extreme row: max 256 B ext_id + 64 large fields + 512 B preview -> MUST still stay <= 900 B!
    let extreme_inc: Vec<FieldId> = (1u16..=64).map(FieldId).collect();
    let extreme_entries: Vec<(FieldId, CanonicalValue)> =
        extreme_inc.iter().map(|&fid| (fid, CanonicalValue::String("v".repeat(200)))).collect();
    let extreme_row = mk_row(&"e".repeat(256), extreme_entries);
    let enc_extreme = encode_covering_value(&extreme_row, &extreme_inc, Some((FieldId(1), 512)));
    assert!(
        enc_extreme.len() <= COVERING_INLINE_LIMIT,
        "extreme covering value len {} exceeded {COVERING_INLINE_LIMIT}",
        enc_extreme.len()
    );
    let dec_extreme = decode_covering_value(&enc_extreme, extreme_inc.len()).unwrap();
    assert!(dec_extreme.has_deferred);
    assert_eq!(dec_extreme.ext_id.len(), 256);

    // 4. Corruption detection: bad flags, bad field count, trailing bytes, flag mismatch, invalid UTF-8.
    let mut bad_flags = enc_short.clone();
    bad_flags[0] = 0x80;
    assert_eq!(decode_covering_value(&bad_flags, inc.len()).unwrap_err().code, ErrorCode::Corrupted);
    assert_eq!(decode_covering_ext_id(&bad_flags).unwrap_err().code, ErrorCode::Corrupted);

    assert_eq!(decode_covering_value(&enc_short, inc.len() + 1).unwrap_err().code, ErrorCode::Corrupted);

    let mut trailing = enc_short.clone();
    trailing.push(0x00);
    assert_eq!(decode_covering_value(&trailing, inc.len()).unwrap_err().code, ErrorCode::Corrupted);

    let mut bad_deferred_flag = enc_short.clone();
    bad_deferred_flag[0] |= COVERING_FLAG_HAS_DEFERRED;
    assert_eq!(decode_covering_value(&bad_deferred_flag, inc.len()).unwrap_err().code, ErrorCode::Corrupted);

    // 5. Regression L2: when ANOTHER included field causes > 900 B overflow while `preview_field`
    //    is already short (`<= max_bytes`), `preview_field` stays `Inline` (no spurious deferral!).
    let other_overflow_row = mk_row(
        "msg-l2",
        vec![(FieldId(1), CanonicalValue::String("Z".repeat(1500))), (FieldId(4), CanonicalValue::String("hi".into()))],
    );
    let enc_l2 = encode_covering_value(&other_overflow_row, &inc, Some((FieldId(4), 256)));
    assert!(enc_l2.len() <= COVERING_INLINE_LIMIT);
    let dec_l2 = decode_covering_value(&enc_l2, inc.len()).unwrap();
    assert!(dec_l2.has_deferred);
    assert!(!dec_l2.has_extra);
    assert_eq!(dec_l2.fields[0], CoveringFieldValue::Deferred);
    assert_eq!(dec_l2.fields[3], CoveringFieldValue::Inline(CanonicalValue::String("hi".into())));

    // 6. Regression H1: `COVERING_FLAG_HAS_EXTRA` round-trips `row.extra.is_empty()`.
    let mut with_extra = short_row.clone();
    with_extra.extra.insert("note".into(), CanonicalValue::String("persisted".into()));
    let enc_extra = encode_covering_value(&with_extra, &inc, Some((FieldId(4), 256)));
    let dec_extra = decode_covering_value(&enc_extra, inc.len()).unwrap();
    assert!(dec_extra.has_extra);
    assert!(!dec_extra.has_deferred);
    assert!(!dec_extra.preview_trimmed);
    assert_eq!(decode_covering_ext_id(&enc_extra).unwrap(), "msg-01HZYX1234567890ABCDEFGH");

    // 7. Metadata-first budgeting + slack-trimmed preview + projected decode:
    //    Metadata fills ~760 B, preview_field is 4 KiB with 256 B max preview.
    //    All 3 metadata fields MUST stay inline (never evicted for preview!), and preview
    //    fits into remaining slack with `preview_trimmed == true`.
    let meta_heavy = mk_row(
        "msg-heavy",
        vec![
            (FieldId(1), CanonicalValue::String("a".repeat(250))),
            (FieldId(2), CanonicalValue::String("b".repeat(250))),
            (FieldId(3), CanonicalValue::String("c".repeat(250))),
            (FieldId(4), CanonicalValue::String("p".repeat(4096))),
        ],
    );
    let enc_heavy = encode_covering_value(&meta_heavy, &inc, Some((FieldId(4), 256)));
    assert!(enc_heavy.len() <= COVERING_INLINE_LIMIT);
    let dec_heavy = decode_covering_value(&enc_heavy, inc.len()).unwrap();
    assert!(dec_heavy.has_deferred);
    assert!(dec_heavy.preview_trimmed);
    assert_eq!(dec_heavy.fields[0], CoveringFieldValue::Inline(CanonicalValue::String("a".repeat(250))));
    assert_eq!(dec_heavy.fields[1], CoveringFieldValue::Inline(CanonicalValue::String("b".repeat(250))));
    assert_eq!(dec_heavy.fields[2], CoveringFieldValue::Inline(CanonicalValue::String("c".repeat(250))));
    match &dec_heavy.fields[3] {
        CoveringFieldValue::DeferredWithPreview(p) => {
            // Header = 1+2+9+2 = 14 B; 3 inline fields = 3*(1+1+4+250) = 768 B; slot 3 tag = 1 B -> total = 783 B
            // slack = 900 - 783 = 117 B -> avail = slack - 2 = 115 B (exact, kills `- -> /`!).
            assert_eq!(p.len(), 115, "expected exact slack-2 trimmed preview (115 B), got {}", p.len());
        }
        other => panic!("expected trimmed DeferredWithPreview, got {other:?}"),
    }
    assert_eq!(enc_heavy.len(), COVERING_INLINE_LIMIT);

    // 8. Exact boundary cases killing every arithmetic/comparison mutant in `encode_covering_value`:
    //    8a. Single inline field right at `max_single_value_bytes` stays `Inline` (kills `header_len + include.len()` `+ -> *`).
    //        ext_id = "e1" (2 B) -> header_len = 7 B, include.len() = 4 -> max_single = 900 - 11 = 889 B -> string len = 884 B (5 + 884 = 889).
    let exact_single = mk_row("e1", vec![(FieldId(1), CanonicalValue::String("s".repeat(884)))]);
    let enc_exact_single = encode_covering_value(&exact_single, &inc, None);
    assert_eq!(enc_exact_single.len(), COVERING_INLINE_LIMIT);
    let dec_exact_single = decode_covering_value(&enc_exact_single, inc.len()).unwrap();
    assert!(!dec_exact_single.has_deferred);
    assert_eq!(dec_exact_single.fields[0], CoveringFieldValue::Inline(CanonicalValue::String("s".repeat(884))));

    //    8b. Step 1 entry: `preview_field` starts `Slot::Inline` (<= max_single) with `total > 900`:
    //        - `s.len() == max_bytes` (200 B) stays `Inline` while sibling overflows (kills `s.len() > max_bytes` `> -> >=`).
    let step1_eq = mk_row(
        "e1",
        vec![
            (FieldId(1), CanonicalValue::String("a".repeat(720))),
            (FieldId(4), CanonicalValue::String("p".repeat(200))),
        ],
    );
    let enc_step1_eq = encode_covering_value(&step1_eq, &inc, Some((FieldId(4), 200)));
    let dec_step1_eq = decode_covering_value(&enc_step1_eq, inc.len()).unwrap();
    assert_eq!(dec_step1_eq.fields[0], CoveringFieldValue::Deferred);
    assert_eq!(dec_step1_eq.fields[3], CoveringFieldValue::Inline(CanonicalValue::String("p".repeat(200))));

    //        - `s.len() > max_bytes` (600 B > 100 B, still <= max_single) enters Step 1, frees full 606 B
    //          and leaves exact `slack == 2 + 100` (kills `total = total - old_len + 1` AND `slack >= 2 + full_prefix.len()` `>= -> >` and `+ -> *`!).
    //          ext_id = "e1" -> header_len = 7 B; f1 = 783 B string (1+5+783 = 789 B); f2 absent (1 B); f3 absent (1 B);
    //          f4 deferred tag (1 B) -> total after Step 1 = 7 + 789 + 1 + 1 + 1 = 799 B? Wait: want slack == 102 -> total = 798 B -> f1 string len = 782 B (1+5+782=788 B).
    let step1_gt = mk_row(
        "e1",
        vec![
            (FieldId(1), CanonicalValue::String("a".repeat(782))),
            (FieldId(4), CanonicalValue::String("p".repeat(600))),
        ],
    );
    let enc_step1_gt = encode_covering_value(&step1_gt, &inc, Some((FieldId(4), 100)));
    assert_eq!(enc_step1_gt.len(), COVERING_INLINE_LIMIT);
    let dec_step1_gt = decode_covering_value(&enc_step1_gt, inc.len()).unwrap();
    assert!(dec_step1_gt.has_deferred);
    assert!(!dec_step1_gt.preview_trimmed, "exact slack == 2 + full_prefix.len() must NOT set preview_trimmed");
    assert_eq!(dec_step1_gt.fields[0], CoveringFieldValue::Inline(CanonicalValue::String("a".repeat(782))));
    assert_eq!(dec_step1_gt.fields[3], CoveringFieldValue::DeferredWithPreview("p".repeat(100)));

    //        - 1 B larger (`f1 = 783 B`): real `total = 799`, `slack = 101 < 102` -> `preview_trimmed == true`, `p.len() == 99`
    //          (kills `total = total - old_len + 1` `+ -> -` and `+ -> *`, which would leave `slack >= 102` and overflow 900 B!).
    let step1_gt_trimmed = mk_row(
        "e1",
        vec![
            (FieldId(1), CanonicalValue::String("a".repeat(783))),
            (FieldId(4), CanonicalValue::String("p".repeat(600))),
        ],
    );
    let enc_step1_gt_trim = encode_covering_value(&step1_gt_trimmed, &inc, Some((FieldId(4), 100)));
    assert_eq!(enc_step1_gt_trim.len(), COVERING_INLINE_LIMIT);
    let dec_step1_gt_trim = decode_covering_value(&enc_step1_gt_trim, inc.len()).unwrap();
    assert!(dec_step1_gt_trim.has_deferred);
    assert!(dec_step1_gt_trim.preview_trimmed, "slack=101 < 102 must trim preview by 1 B");
    assert_eq!(dec_step1_gt_trim.fields[3], CoveringFieldValue::DeferredWithPreview("p".repeat(99)));

    // Projected decode skips unrequested inline & preview slots while preserving wanted ones.
    let proj = decode_covering_value_projected(&enc_heavy, inc.len(), &[false, true, false, false]).unwrap();
    assert_eq!(proj.fields[0], CoveringFieldValue::Absent);
    assert_eq!(proj.fields[1], CoveringFieldValue::Inline(CanonicalValue::String("b".repeat(250))));
    assert_eq!(proj.fields[2], CoveringFieldValue::Absent);
    assert_eq!(proj.fields[3], CoveringFieldValue::Absent);
    assert_eq!(
        decode_covering_value_projected(&enc_heavy, inc.len(), &[true]).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    // `COVERING_FLAG_PREVIEW_TRIMMED` without any preview slot fails closed as Corrupted.
    let mut bad_trim = enc_short.clone();
    bad_trim[0] |= COVERING_FLAG_PREVIEW_TRIMMED;
    assert_eq!(decode_covering_value(&bad_trim, inc.len()).unwrap_err().code, ErrorCode::Corrupted);
}

#[test]
fn stage3b_check_unique_duplicates_caps_and_non_duplicate_hash_group() {
    use std::collections::BTreeMap;

    use elmdb_engine::{Engine, IndexId, RowHeader, TypeId};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::DbFlags;

    let store = SimKvStore::new(SimKvConfig::default());
    let eng = Engine::open(store, SimClock::new(1_000)).unwrap();
    let dbs = eng.dbs();
    let db = eng
        .run_maintenance_write(|rw, _sc, dbs| {
            let db = rw.open_subdb("idx_uniq_test", DbFlags::DEFAULT)?;
            let mut mk_entity = |ek: EntityKey, ext: &str, val: &str| {
                let mut fields = BTreeMap::new();
                fields.insert(FieldId(1), CanonicalValue::String(val.to_owned()));
                let row = PackedRow {
                    header: RowHeader::new(TypeId(1), 0, ext.to_owned(), 1, 1, 0, 0),
                    fields,
                    extra: BTreeMap::new(),
                };
                let enc = elmdb_engine::row::encode_row(&row).unwrap();
                rw.put(dbs.entities, &ek.to_ne_bytes(), &enc.row_bytes).unwrap();
            };
            mk_entity(EntityKey(1), "e1", "dup");
            mk_entity(EntityKey(2), "e2", "dup");
            mk_entity(EntityKey(3), "e3", "dup");
            mk_entity(EntityKey(4), "e4", "distinct-a");
            mk_entity(EntityKey(5), "e5", "distinct-b");
            mk_entity(EntityKey(6), "e6", "hash-dup");
            mk_entity(EntityKey(7), "e7", "hash-dup");
            mk_entity(EntityKey(8), "e8", "hash-dup");

            // Two corrupt 8-byte `TAG_MAIN` keys (no payload, len == 8): must be skipped by `k.len() > 8`!
            rw.put(db, &[TAG_MAIN, 0, 0, 0, 0, 0, 0, 1], &[])?;
            rw.put(db, &[TAG_MAIN, 0, 0, 0, 0, 0, 0, 2], &[])?;
            // 3 identical `TAG_MAIN` prefixes (2 duplicate pairs).
            let ValueKeyClass::Indexed(payload) = encode_compound_values(&[&CanonicalValue::String("dup".into())])
            else {
                panic!("expected Indexed");
            };
            for ek in [EntityKey(1), EntityKey(2), EntityKey(3)] {
                let mut k = Vec::with_capacity(1 + payload.len() + 8);
                k.push(TAG_MAIN);
                k.extend_from_slice(&payload);
                k.extend_from_slice(&ek.to_be_bytes());
                rw.put(db, &k, &[])?;
            }
            // Synthetic hash collision group (different values, same hash): MUST produce 0 mismatches!
            let fake_hash_a = [0x11u8; 32];
            for ek in [EntityKey(4), EntityKey(5)] {
                let mut k = Vec::with_capacity(41);
                k.push(TAG_UNIQUE_HASH);
                k.extend_from_slice(&fake_hash_a);
                k.extend_from_slice(&ek.to_be_bytes());
                rw.put(db, &k, &[])?;
            }
            // True duplicate hash group (3 equal rows -> 3 pairs), followed by a 3rd hash group
            // and a trailing tag 0x07 key so mid-loop flush & `k.first() != Some(&TAG_UNIQUE_HASH)` both run!
            let fake_hash_b = [0x22u8; 32];
            for ek in [EntityKey(6), EntityKey(7), EntityKey(8)] {
                let mut k = Vec::with_capacity(41);
                k.push(TAG_UNIQUE_HASH);
                k.extend_from_slice(&fake_hash_b);
                k.extend_from_slice(&ek.to_be_bytes());
                rw.put(db, &k, &[])?;
            }
            let fake_hash_c = [0x33u8; 32];
            for ek in [EntityKey(1), EntityKey(2)] {
                let mut k = Vec::with_capacity(41);
                k.push(TAG_UNIQUE_HASH);
                k.extend_from_slice(&fake_hash_c);
                k.extend_from_slice(&ek.to_be_bytes());
                rw.put(db, &k, &[])?;
            }
            // Singleton 4th hash group with the same field value ("dup") as `fake_hash_c`:
            // stays 0 mismatches on its own, whereas mutating `cur_hash != Some(hash)` to `==`
            // merges it with `fake_hash_c` and inflates total mismatches from 6 to 8!
            let fake_hash_d = [0x44u8; 32];
            {
                let mut k = Vec::with_capacity(41);
                k.push(TAG_UNIQUE_HASH);
                k.extend_from_slice(&fake_hash_d);
                k.extend_from_slice(&EntityKey(3).to_be_bytes());
                rw.put(db, &k, &[])?;
            }
            rw.put(db, &[0x07, 0x01], &[])?;
            Ok(db)
        })
        .unwrap()
        .0;

    eng.with_read_pinned(|ro, _sc| {
        // Cap = 0 -> 0 mismatches.
        assert_eq!(check_unique_duplicates(ro, &dbs, db, &[FieldId(1)], IndexId(1), "u", 0)?.len(), 0);
        // Cap = 1 -> stops after 1 TAG_MAIN mismatch (never enters TAG_UNIQUE_HASH).
        let m1 = check_unique_duplicates(ro, &dbs, db, &[FieldId(1)], IndexId(1), "u", 1)?;
        assert_eq!(m1.len(), 1);
        assert!(m1[0].detail.contains("TAG_MAIN"));
        // Cap = 2 -> stops after 2 TAG_MAIN mismatches (exact boundary before TAG_UNIQUE_HASH).
        let m2 = check_unique_duplicates(ro, &dbs, db, &[FieldId(1)], IndexId(1), "u", 2)?;
        assert_eq!(m2.len(), 2);
        // Cap = 3 -> 2 TAG_MAIN + 1 TAG_UNIQUE_HASH (stops inside `fake_hash_b` mid-loop flush!).
        let m3 = check_unique_duplicates(ro, &dbs, db, &[FieldId(1)], IndexId(1), "u", 3)?;
        assert_eq!(m3.len(), 3);
        assert!(m3[2].detail.contains("EntityKey(6) vs EntityKey(7)"), "got {:?}", m3[2]);
        // Cap = 5 -> 2 TAG_MAIN + 3 TAG_UNIQUE_HASH from `fake_hash_b`, stopping BEFORE `fake_hash_c`!
        let m5 = check_unique_duplicates(ro, &dbs, db, &[FieldId(1)], IndexId(1), "u", 5)?;
        assert_eq!(m5.len(), 5);
        // Cap = 16 -> 2 TAG_MAIN + 3 (`fake_hash_b`) + 1 (`fake_hash_c`) = 6 total.
        let m_all = check_unique_duplicates(ro, &dbs, db, &[FieldId(1)], IndexId(1), "u", 16)?;
        assert_eq!(m_all.len(), 6, "expected 2 TAG_MAIN + 4 TAG_UNIQUE_HASH, got {m_all:?}");
        Ok(())
    })
    .unwrap();
}
