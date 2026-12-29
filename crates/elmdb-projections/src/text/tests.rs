use super::*;

/// Spans of plain words.
fn words_at(starts: &[u32]) -> Vec<WordSpan> {
    starts.iter().map(|&start| WordSpan { start, width: 1 }).collect()
}

#[test]
fn utf16_highlight_mapper_handles_ascii_bmp_and_surrogate_pairs_in_one_pass() {
    let text = "Hi 👋 café 🚀!";
    // "Hi " = 3B / 3 UTF-16
    // "👋" = 4B / 2 UTF-16
    // " " = 1B / 1 UTF-16
    // "café" = 5B / 4 UTF-16 ('é' is 2B / 1 UTF-16)
    // " " = 1B / 1 UTF-16
    // "🚀" = 4B / 2 UTF-16
    // "!" = 1B / 1 UTF-16
    let cafe_start = text.find("café").unwrap();
    let cafe_end = cafe_start + "café".len();
    let rocket_start = text.find("🚀").unwrap();
    let rocket_end = rocket_start + "🚀".len();

    let spans = map_utf8_spans_to_utf16(
        text,
        &[(rocket_start, rocket_end), (cafe_start, cafe_end), (rocket_start, text.len()), (text.len(), usize::MAX)],
    );
    assert_eq!(spans, vec![(11, 13), (6, 10), (11, 14), (14, 14)]);
}

#[test]
fn a_posting_block_holds_up_to_128_texts_and_the_largest_frequency() {
    let mut block = PostingBlock {
        max_weighted_tf: 0,
        postings: vec![Posting { offset: 0, weighted_tf: 1 }, Posting { offset: 127, weighted_tf: u32::MAX }],
    };
    block.recompute_bounds();
    let mut raw = block.encode();
    assert_eq!(PostingBlock::decode(&raw).unwrap(), block);

    // The header is the first nine bytes.
    assert!(PostingBlock::decode_header(&raw[..9]).is_ok());
    assert_eq!(PostingBlock::decode_header(&raw[..8]).unwrap_err().code, ErrorCode::Corrupted);
    for (last, count, fits) in [(127, 128, true), (127, 129, false), (128, 128, false), (127, 1, true), (127, 0, false)]
    {
        (raw[4], raw[5]) = (last, count);
        assert_eq!(PostingBlock::decode_header(&raw).is_ok(), fits, "{count} postings up to {last}");
    }
}

#[test]
fn malformed_stored_doc_and_posting_block_fail_closed_without_panic() {
    // 1. StoredDoc with tlen = u64::MAX must not overflow `pos + tlen`!
    let mut bad_doc = vec![DOC_RAW];
    write_varint(1, &mut bad_doc); // weighted_doc_len
    write_varint(0, &mut bad_doc); // fl_count
    write_varint(1, &mut bad_doc); // term_count
    write_varint(u64::MAX, &mut bad_doc); // malicious tlen
    let err = StoredDoc::decode(&bad_doc).unwrap_err();
    assert_eq!(err.code, ErrorCode::Corrupted);

    // 2. BP128 PostingBlock with max_doc_offset >= 128 must fail closed!
    let mut bad_blk = Vec::new();
    bad_blk.extend_from_slice(&1u32.to_le_bytes()); // max_tf
    bad_blk.push(128u8); // out-of-bounds max_doc_offset (>= 1 << BLOCK_SHIFT)
    bad_blk.push(1u8); // count = 1
    bad_blk.push(0u8); // first_offset
    bad_blk.push(0u8); // bw_delta
    bad_blk.push(1u8); // bw_tf
    bad_blk.push(1u8); // tf = 1
    assert_eq!(PostingBlock::decode(&bad_blk).unwrap_err().code, ErrorCode::Corrupted);

    // 3. BP128 PostingBlock with duplicate offset (delta == 0 on i > 0) must fail closed!
    let mut dup_blk = Vec::new();
    dup_blk.extend_from_slice(&1u32.to_le_bytes());
    dup_blk.push(5u8); // max_doc_offset
    dup_blk.push(2u8); // count = 2
    dup_blk.push(5u8); // first_offset = 5
    dup_blk.push(0u8); // bw_delta = 0 => delta[0] == 0 (duplicate!)
    dup_blk.push(1u8); // bw_tf = 1
    dup_blk.push(0b11u8); // tfs = [1, 1]
    assert_eq!(PostingBlock::decode(&dup_blk).unwrap_err().code, ErrorCode::Corrupted);

    // 4. BP128 round-trip, compression density, and trailing padding rejection!
    let mut dense = PostingBlock {
        max_weighted_tf: 0,
        postings: (0u8..128).map(|i| Posting { offset: i, weighted_tf: (i as u32 % 15) + 1 }).collect(),
    };
    dense.recompute_bounds();
    let encoded = dense.encode();
    assert!(encoded.len() <= 90, "BP128 128-doc block should be <= 90 B, got {}", encoded.len());
    assert_eq!(PostingBlock::decode(&encoded).unwrap(), dense);
    // Flip unused high padding bit in a non-byte-aligned block -> must fail closed!
    // `tfs = [3, 2]` uses `bw_tf = 2` -> 4 bits in 1 byte (4 unused trailing padding bits).
    let mut padded = PostingBlock {
        max_weighted_tf: 3,
        postings: vec![Posting { offset: 2, weighted_tf: 3 }, Posting { offset: 5, weighted_tf: 2 }],
    };
    padded.recompute_bounds();
    let mut bad_pad = padded.encode();
    *bad_pad.last_mut().unwrap() |= 0x80;
    assert_eq!(PostingBlock::decode(&bad_pad).unwrap_err().code, ErrorCode::Corrupted);

    // 5. PosBlock binary-search lookup & corruption rejection!
    let pblk = PosBlock {
        entries: vec![
            (3, vec![(0, words_at(&[1, 5, 12])), (1, words_at(&[0]))]),
            (47, vec![(0, vec![WordSpan { start: 2, width: 1 }, WordSpan { start: 9, width: 3 }])]),
            (127, vec![(2, words_at(&[100, 101]))]),
        ],
    };
    let praw = pblk.encode();
    assert_eq!(PosBlock::decode(&praw).unwrap(), pblk);
    assert_eq!(PosBlock::find_doc_positions(&praw, 47).unwrap(), Some(pblk.entries[1].1.clone()));
    assert_eq!(PosBlock::find_doc_positions(&praw, 48).unwrap(), None);
    assert_eq!(PosBlock::find_doc_positions(&praw, 127).unwrap(), Some(pblk.entries[2].1.clone()));
    // Empty, truncated, non-zero-start, or non-monotonic PosBlock must fail closed.
    assert_eq!(PosBlock::decode(&[]).unwrap_err().code, ErrorCode::Corrupted);
    assert_eq!(PosBlock::find_doc_positions(&praw[..3], 3).unwrap_err().code, ErrorCode::Corrupted);
    let mut bad_start = praw.clone();
    bad_start[2..6].copy_from_slice(&1u32.to_le_bytes());
    assert_eq!(PosBlock::decode(&bad_start).unwrap_err().code, ErrorCode::Corrupted);
    let mut bad_mono = praw.clone();
    bad_mono[6] = 3; // duplicate offset == entry 0's offset 3
    assert_eq!(PosBlock::decode(&bad_mono).unwrap_err().code, ErrorCode::Corrupted);
    let mut bad_span = praw.clone();
    bad_span[7..11].copy_from_slice(&999u32.to_le_bytes());
    assert_eq!(PosBlock::decode(&bad_span).unwrap_err().code, ErrorCode::Corrupted);

    // 6. `unpack_bits_slice` edge widths (`0, 7, 32, 33, 64`) & corruption checks + BP128 header bounds.
    let mut out = [0u64; 4];
    unpack_bits_slice(&[], &mut out[..0], 7).unwrap();
    assert_eq!(unpack_bits_slice(&[1], &mut out[..0], 7).unwrap_err().code, ErrorCode::Corrupted);
    unpack_bits_slice(&[], &mut out[..2], 0).unwrap();
    assert_eq!(&out[..2], &[0, 0]);
    assert_eq!(unpack_bits_slice(&[0], &mut out[..2], 0).unwrap_err().code, ErrorCode::Corrupted);
    assert_eq!(unpack_bits_slice(&[0], &mut out[..2], 8).unwrap_err().code, ErrorCode::Corrupted);

    for (w, vals) in [
        (7u8, [0u64, 1, 63, 127]),
        (32u8, [0u64, 1, 0x1234_5678, u32::MAX as u64]),
        (33u8, [0u64, 1, 1u64 << 32, (1u64 << 33) - 1]),
        (64u8, [0u64, 1, 0x0123_4567_89AB_CDEF, u64::MAX]),
    ] {
        let mut packed = Vec::new();
        pack_bits(&vals, w, &mut packed);
        let mut dec = [0u64; 4];
        unpack_bits_slice(&packed, &mut dec, w).unwrap();
        assert_eq!(dec, vals, "width={w}");
    }
    // Invalid BP128 headers: count=0, bw_delta>7, bw_tf>32, max_doc_offset mismatch.
    let mut h_bad = padded.encode();
    h_bad[5] = 0;
    assert_eq!(PostingBlock::decode(&h_bad).unwrap_err().code, ErrorCode::Corrupted);
    let mut h_bwd = padded.encode();
    h_bwd[7] = 8;
    assert_eq!(PostingBlock::decode(&h_bwd).unwrap_err().code, ErrorCode::Corrupted);
    let mut h_bwt = padded.encode();
    h_bwt[8] = 33;
    assert_eq!(PostingBlock::decode(&h_bwt).unwrap_err().code, ErrorCode::Corrupted);
    let mut h_max = padded.encode();
    h_max[4] = 6; // actual last offset is 5
    assert_eq!(PostingBlock::decode(&h_max).unwrap_err().code, ErrorCode::Corrupted);

    // 7. Length tables: round trip up to a full bucket and the widest length, then every way to be malformed.
    let full: Vec<(u8, u64)> = (0u8..128).map(|i| (i, u64::from(i) * 3 + 1)).collect();
    for lens in [vec![(0u8, 1u64)], vec![(7, 0), (9, 0)], vec![(3, 5), (127, u64::MAX)], full] {
        assert_eq!(decode_length_block(&encode_length_block(&lens)).unwrap(), lens);
    }
    let good = encode_length_block(&[(3, 5), (9, 6)]);
    assert_eq!(good, [2, 3, 3, 9, 0b11_0101]);
    for bad in [
        vec![],
        vec![2],
        vec![0, 0],                    // no documents
        good[..3].to_vec(),            // offsets cut off
        good[..4].to_vec(),            // lengths missing
        [&good[..], &[0]].concat(),    // trailing byte
        vec![2, 65, 3, 9, 0b11_0101],  // impossible width
        vec![2, 3, 9, 3, 0b11_0101],   // offsets out of order
        vec![2, 3, 3, 3, 0b11_0101],   // the same offset twice
        vec![2, 3, 3, 128, 0b11_0101], // offset outside the bucket
    ] {
        assert_eq!(decode_length_block(&bad).unwrap_err().code, ErrorCode::Corrupted, "{bad:?}");
    }
}

#[test]
fn analyze_phrase_preserves_words_longer_than_128_bytes() {
    let long_word = "a".repeat(MAX_TERM_BYTES + 10);
    let single_str = vec![format!("hello {long_word}")];
    let terms = analyze_phrase(&single_str);
    assert_eq!(terms, vec![("hello".to_owned(), 0), (long_word.clone(), 1)]);

    let split_str = vec!["hello".to_owned(), long_word.clone()];
    assert_eq!(analyze_phrase(&split_str), vec![("hello".to_owned(), 0), (long_word.clone(), 1)]);

    let code_and_long = vec![format!("THR-12 {long_word}")];
    assert_eq!(
        analyze_phrase(&code_and_long),
        vec![("thr".to_owned(), 0), ("thr-12".to_owned(), 0), ("12".to_owned(), 1), (long_word, 2)]
    );
}

#[test]
fn phrase_search_reloads_positions_at_the_last_bucket() {
    use elmdb_engine::RowHeader;
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvStore};

    let store = SimKvStore::new(SimKvConfig::default());
    let mut rw = store.begin_write().unwrap();
    let db = rw.open_subdb("txt", DbFlags::DEFAULT).unwrap();
    // Both documents occupy offset 127, but only the last bucket has the requested word order.
    for (key, text) in [(127, "beta alpha"), (u64::MAX, "alpha beta")] {
        let row = PackedRow {
            header: RowHeader::new(TypeId(1), 1, key.to_string(), 1, 0, 0, 0),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::String(text.into()))]),
            extra: BTreeMap::new(),
        };
        apply_delta(&mut rw, db, &[(FieldId(1), 1)], EntityKey(key), None, Some(&row)).unwrap();
    }
    rw.commit().unwrap();

    let ro = store.begin_read().unwrap();
    let phrase = [("alpha".into(), 0), ("beta".into(), 1)];
    let (hits, _) = search_bmw_full(&ro, db, "alpha beta", 2, true, false, Some(&phrase), None).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, EntityKey(u64::MAX));
}

#[test]
fn bm25f_scores_are_bit_identical_across_query_term_permutations() {
    use elmdb_engine::{FieldId, PackedRow, RowHeader, TypeId};
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvStore, KvWrite};
    use elmdb_wire::CanonicalValue;
    use std::collections::BTreeMap;

    let store = SimKvStore::new(SimKvConfig::default());
    let mut rw = store.begin_write().unwrap();
    let db = rw.open_subdb("txt", DbFlags::DEFAULT).unwrap();
    // Index 20 docs where "alpha" appears in 1 doc, "beta" in 4 docs, "gamma" in 17 docs
    // so the 3 term scores have distinct exponents and `(a + b) + c != (c + b) + a` in IEEE-754 f64.
    let fields = [(FieldId(1), 1u16)];
    for i in 1u64..=20 {
        let mut text = String::from("filler");
        if i == 1 {
            text.push_str(" alpha beta gamma");
        } else if i <= 4 {
            text.push_str(" beta gamma");
        } else if i <= 17 {
            text.push_str(" gamma");
        }
        let row = PackedRow {
            header: RowHeader::new(TypeId(1), 1, format!("d{i}"), 1, 0, 0, 0),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::String(text))]),
            extra: BTreeMap::new(),
        };
        apply_delta(&mut rw, db, &fields, EntityKey(i), None, Some(&row)).unwrap();
    }
    rw.commit().unwrap();

    let ro = store.begin_read().unwrap();
    let (hits_abc, _) = search_bmw_full(&ro, db, "alpha beta gamma", 20, false, false, None, None).unwrap();
    let (hits_cba, _) = search_bmw_full(&ro, db, "gamma beta alpha", 20, false, false, None, None).unwrap();
    let (hits_bca, _) = search_bmw_full(&ro, db, "beta gamma alpha", 20, false, false, None, None).unwrap();
    assert!(!hits_abc.is_empty());
    let to_bits = |v: &[TextHit]| v.iter().map(|h| (h.key, h.score.to_bits())).collect::<Vec<_>>();
    assert_eq!(to_bits(&hits_abc), to_bits(&hits_cba), "permuted query terms must produce bit-identical scores");
    assert_eq!(to_bits(&hits_abc), to_bits(&hits_bca), "permuted query terms must produce bit-identical scores");
}

#[test]
fn rebuild_sorted_matches_apply_delta_across_buckets_and_spill_runs() {
    use elmdb_engine::{Engine, RawField, RawFieldKind, RawSchema, RawType};
    use elmdb_sim::{SimClock, SimKvConfig, SimKvStore};
    use elmdb_storage::DbFlags;
    use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};

    let store = SimKvStore::new(SimKvConfig::default());
    let engine = Engine::open(store, SimClock::new(1000)).expect("open engine");
    let schema = RawSchema {
        types: BTreeMap::from([(
            "Doc".to_owned(),
            RawType {
                additional_fields: false,
                fields: BTreeMap::from([(
                    "body".to_owned(),
                    RawField { kind: RawFieldKind::String, optional: false, nullable: false },
                )]),
                indexes: BTreeMap::new(),
                ..Default::default()
            },
        )]),
        relations: BTreeMap::new(),
    };
    engine.set_schema(&schema).expect("set schema");

    // Create 135 docs spanning 2 posting buckets (`EntityKey >> 7` = 0 and 1), including one
    // trashed doc (skipped) and one empty-text doc (skipped).
    let mut ops = Vec::new();
    for i in 0..135usize {
        let body = if i == 5 { String::new() } else { format!("alpha shared term{} bucket{}", i % 11, i / 128) };
        ops.push(WireOp::Create {
            type_name: "Doc".to_owned(),
            external_id: Some(format!("doc-{i:04}")),
            fields: vec![("body".to_owned(), CanonicalValue::String(body))],
        });
    }
    ops.push(WireOp::Trash { target: EntityTarget::ExternalId("doc-0003".to_owned()) });
    engine.execute_batch(&ops).expect("seed docs");

    let compiled = engine.schema();
    let td = compiled.type_by_name("Doc").expect("Doc type");
    let body_fid = td.field_by_name("body").expect("body field").id;
    let idx_fields = [(body_fid, 100u16)];
    let dbs = engine.dbs();

    let (expected_kv, inmem_kv, spilled_kv) = engine
        .run_maintenance_write(|txn, _schema, _dbs| {
            let db_ref = txn.open_subdb("ref_txt", DbFlags::DEFAULT)?;
            let db_inmem = txn.open_subdb("inmem_txt", DbFlags::DEFAULT)?;
            let db_spill = txn.open_subdb("spill_txt", DbFlags::DEFAULT)?;

            let keys = scan_type_keys_in_range(txn, &dbs, td.id, None, None, usize::MAX)?;
            for ek in keys {
                if let Some(row) = read_packed_row(txn, &dbs, ek)?
                    && !row.header.is_trashed()
                {
                    apply_delta(txn, db_ref, &idx_fields, ek, None, Some(&row))?;
                }
            }

            rebuild_sorted(txn, &dbs, td.id, &idx_fields, db_inmem)?;
            // Tiny spill threshold + fan-in=2 exercises both level-tiered Pass 1 compaction
            // and multi-pass Pass 2 merging (H8 bounded-FD guarantee).
            rebuild_sorted_with_limits(txn, &dbs, td.id, &idx_fields, db_spill, 256, 2)?;

            let dump = |sub: SubDbHandle| -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
                let mut out = Vec::new();
                let mut cur = txn.cursor(sub)?;
                let mut step = cur.first()?;
                while let Some((k, v)) = step {
                    out.push((k.into_owned(), v.into_owned()));
                    step = cur.next()?;
                }
                Ok(out)
            };
            Ok((dump(db_ref)?, dump(db_inmem)?, dump(db_spill)?))
        })
        .expect("rebuild comparison")
        .0;

    assert!(!expected_kv.is_empty());
    assert_eq!(inmem_kv, expected_kv, "in-memory rebuild_sorted must match apply_delta byte-for-byte");
    assert_eq!(spilled_kv, expected_kv, "multi-run spilled rebuild_sorted must match apply_delta byte-for-byte");

    // `KvFileIter::next` must surface non-UnexpectedEof IO errors as `Some(Err(StorageError::Io))`
    // rather than silently terminating the iterator as EOF.
    struct BrokenReader;
    impl std::io::Read for BrokenReader {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "synthetic read failure"))
        }
    }
    let mut bad_iter = KvFileIter { reader: BrokenReader };
    assert!(matches!(bad_iter.next(), Some(Err(StorageError::Io(_)))));
}

#[test]
fn update_stored_doc_diff_matches_remove_plus_insert_and_skips_unchanged_terms() {
    use elmdb_engine::{FieldId, PackedRow, RowHeader, TypeId};
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvStore, KvWrite};
    use elmdb_wire::CanonicalValue;

    // 1. Unsorted or duplicate terms in a corrupted `StoredDoc` must fail closed on decode.
    let bad_unsorted = StoredDoc {
        weighted_doc_len: 2,
        field_lens: vec![2],
        terms: vec![("zeta".into(), 1, vec![(0, words_at(&[0]))]), ("alpha".into(), 1, vec![(0, words_at(&[1]))])],
    };
    let raw_bad = bad_unsorted.encode().unwrap();
    assert_eq!(StoredDoc::decode(&raw_bad).unwrap_err().code, ErrorCode::Corrupted);

    let bad_dup = StoredDoc {
        weighted_doc_len: 2,
        field_lens: vec![2],
        terms: vec![("alpha".into(), 1, vec![(0, words_at(&[0]))]), ("alpha".into(), 1, vec![(0, words_at(&[1]))])],
    };
    let raw_dup = bad_dup.encode().unwrap();
    assert_eq!(StoredDoc::decode(&raw_dup).unwrap_err().code, ErrorCode::Corrupted);

    // 2. Compare `apply_delta` (using `update_stored_doc_diff`) against naive
    // `remove_stored_doc` + `insert_stored_doc` across every dict-bound & position transition.
    let fields = [(FieldId(1), 1u16)];
    let make_row = |id: &str, text: &str| PackedRow {
        header: RowHeader::new(TypeId(1), 1, id.to_owned(), 1, 0, 0, 0),
        fields: BTreeMap::from([(FieldId(1), CanonicalValue::String(text.to_owned()))]),
        extra: BTreeMap::new(),
    };
    fn dump<R: KvRead>(txn: &R, sub: SubDbHandle) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        let mut cur = txn.cursor(sub).unwrap();
        let mut step = cur.first().unwrap();
        while let Some((k, v)) = step {
            out.push((k.into_owned(), v.into_owned()));
            step = cur.next().unwrap();
        }
        out
    }

    let store = SimKvStore::new(SimKvConfig::default());
    let mut rw = store.begin_write().unwrap();
    let db_diff = rw.open_subdb("diff", DbFlags::DEFAULT).unwrap();
    let db_naive = rw.open_subdb("naive", DbFlags::DEFAULT).unwrap();

    let apply_both = |txn: &mut <SimKvStore as KvStore>::RwTxn, ek: EntityKey, row: Option<&PackedRow>| {
        // Diff path:
        apply_delta(txn, db_diff, &fields, ek, None, row).unwrap();
        // Naive path (explicit remove + insert):
        let mut stats = match txn.get(db_naive, &[TAG_STATS]).unwrap() {
            Some(raw) => TextStats::decode(&raw).unwrap(),
            None => TextStats::empty(fields.len()),
        };
        if let Some(old_raw) = txn.get(db_naive, &doc_key(ek)).unwrap().map(std::borrow::Cow::into_owned) {
            let old_doc = StoredDoc::decode(&old_raw).unwrap();
            remove_stored_doc(txn, db_naive, ek, &old_doc, &mut stats).unwrap();
        }
        if let Some(r) = row
            && let Some(new_doc) = build_doc_from_row(r, &fields).unwrap()
        {
            insert_stored_doc(txn, db_naive, ek, &new_doc, &mut stats).unwrap();
        }
        if stats.doc_count == 0 {
            txn.del(db_naive, &[TAG_STATS]).unwrap();
        } else {
            txn.put(db_naive, &[TAG_STATS], &stats.encode()).unwrap();
        }
        assert_eq!(dump(txn, db_diff), dump(txn, db_naive), "diff diverged from naive on {ek:?}");
    };

    // Seed docs across 2 buckets (`ek = 1`, `ek = 2`, `ek = 130`).
    apply_both(&mut rw, EntityKey(1), Some(&make_row("d1", "common common alpha beta gamma")));
    apply_both(&mut rw, EntityKey(2), Some(&make_row("d2", "common beta delta")));
    apply_both(&mut rw, EntityKey(130), Some(&make_row("d130", "common alpha alpha zeta")));

    // Same-length 1-word swap (unchanged terms `common`, `beta`, `gamma` skipped completely).
    apply_both(&mut rw, EntityKey(1), Some(&make_row("d1", "common common epsilon beta gamma")));
    // Position-only swap (same length, same wtf, changed positions).
    apply_both(&mut rw, EntityKey(1), Some(&make_row("d1", "common beta common epsilon gamma")));
    // `wtf` increase on kept term (`common` 2 -> 3, new global max).
    apply_both(&mut rw, EntityKey(1), Some(&make_row("d1", "common common common beta gamma")));
    // `wtf` decrease from global max (`common` 3 -> 1) -> must recompute dict max_tf accurately.
    apply_both(&mut rw, EntityKey(1), Some(&make_row("d1", "common beta gamma delta omega")));
    // Shortest doc (`d2`, len=3) grows to len=6 -> must recompute dict min_len accurately.
    apply_both(&mut rw, EntityKey(2), Some(&make_row("d2", "common beta delta one two three")));
    // Non-shortest doc shrinks to become new shortest doc (`len=2`).
    apply_both(&mut rw, EntityKey(1), Some(&make_row("d1", "common beta")));
    // Delete back to empty text (falls through to remove).
    apply_both(&mut rw, EntityKey(1), Some(&make_row("d1", "")));
    // Re-insert from empty and then remove completely.
    apply_both(&mut rw, EntityKey(1), Some(&make_row("d1", "common alpha")));
    apply_both(&mut rw, EntityKey(1), None);
    rw.commit().unwrap();

    // 3. Exact `MAX_TERM_BYTES` boundary in `analyze_query_terms` (kills `<= -> <`).
    let exact_max = "a".repeat(MAX_TERM_BYTES);
    let (toks_ok, over_ok) = analyze_query_terms(&exact_max);
    assert_eq!(toks_ok.len(), 1);
    assert!(!over_ok);
    let over_max = "a".repeat(MAX_TERM_BYTES + 1);
    let (toks_over, over_flag) = analyze_query_terms(&over_max);
    assert!(toks_over.is_empty());
    assert!(over_flag);

    // 4. Counting `KvMut` assertions killing every `needs_recompute`, `else` bound update,
    //    and `remove_term_posting` recompute mutant without `--features op-counts`!
    struct CountingTxn<'a, T> {
        inner: &'a mut T,
        gets: std::cell::Cell<usize>,
        puts: std::cell::Cell<usize>,
        dict_puts: std::cell::Cell<usize>,
        cursors: std::cell::Cell<usize>,
    }
    impl<T: KvRead> KvRead for CountingTxn<'_, T> {
        type Cursor<'a>
            = T::Cursor<'a>
        where
            Self: 'a;
        fn get(
            &self,
            db: SubDbHandle,
            key: &[u8],
        ) -> std::result::Result<Option<elmdb_storage::KvBytes<'_>>, StorageError> {
            self.gets.set(self.gets.get() + 1);
            self.inner.get(db, key)
        }
        fn cursor(&self, db: SubDbHandle) -> std::result::Result<Self::Cursor<'_>, StorageError> {
            self.cursors.set(self.cursors.get() + 1);
            self.inner.cursor(db)
        }
        fn entries(&self, db: SubDbHandle) -> std::result::Result<u64, StorageError> {
            self.inner.entries(db)
        }
        fn open_subdb_existing(
            &self,
            name: &str,
            flags: elmdb_storage::DbFlags,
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
    impl<T: KvMut> KvMut for CountingTxn<'_, T> {
        fn open_subdb(
            &mut self,
            name: &str,
            flags: elmdb_storage::DbFlags,
        ) -> std::result::Result<SubDbHandle, StorageError> {
            self.inner.open_subdb(name, flags)
        }
        fn put(&mut self, db: SubDbHandle, key: &[u8], val: &[u8]) -> std::result::Result<(), StorageError> {
            self.puts.set(self.puts.get() + 1);
            if key.first() == Some(&TAG_DICT) {
                self.dict_puts.set(self.dict_puts.get() + 1);
            }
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

    let store_c = SimKvStore::new(SimKvConfig::default());
    let mut rw_c = store_c.begin_write().unwrap();
    let db_c = rw_c.open_subdb("count_txt", DbFlags::DEFAULT).unwrap();
    // Seed d1 (len=4, min_len=4 for common/x1/y1, u1 unique to d1, common tf=1),
    // d2 (len=7, common tf=5 = max_tf, x1/y1 tf=1),
    // d3 (len=5, common tf=2, x1 tf=2, y1 tf=1).
    apply_delta(&mut rw_c, db_c, &fields, EntityKey(1), None, Some(&make_row("d1", "common x1 y1 u1"))).unwrap();
    apply_delta(
        &mut rw_c,
        db_c,
        &fields,
        EntityKey(2),
        None,
        Some(&make_row("d2", "common common common common common x1 y1")),
    )
    .unwrap();
    apply_delta(&mut rw_c, db_c, &fields, EntityKey(3), None, Some(&make_row("d3", "common common x1 x1 y1"))).unwrap();

    let run_counted = |rw: &mut <SimKvStore as KvStore>::RwTxn, ek: EntityKey, row: Option<&PackedRow>| {
        let mut c = CountingTxn {
            inner: rw,
            gets: std::cell::Cell::new(0),
            puts: std::cell::Cell::new(0),
            dict_puts: std::cell::Cell::new(0),
            cursors: std::cell::Cell::new(0),
        };
        apply_delta(&mut c, db_c, &fields, ek, None, row).unwrap();
        (c.gets.get(), c.puts.get(), c.dict_puts.get(), c.cursors.get())
    };

    // 4a. Non-max tf decrease (`d3` common tf 2->1, max is 5; len 5 stays 5 > min 4): 0 cursors, 0 dict_puts on common!
    let (_, _, dp, cur) = run_counted(&mut rw_c, EntityKey(3), Some(&make_row("d3", "common b1 x1 x1 y1")));
    assert_eq!(cur, 0, "non-max tf decrease must not rescan blocks");
    assert_eq!(dp, 1, "only added term b1 writes dict; kept common must not write dict");

    // 4b. A doc grows (`d3` len 5->6; remove b1 -> add y1 & a4): 0 cursors!
    let (_, _, dp, cur) = run_counted(&mut rw_c, EntityKey(3), Some(&make_row("d3", "common x1 x1 y1 y1 a4")));
    assert_eq!(cur, 0, "a length change must not rescan blocks");
    assert_eq!(dp, 2, "only new term a4 and new-max y1 write dict; common & x1 must not rewrite dict");

    // 4c. Equal-max kept update (`d2` has max tf=5, grows len 7->8 keeping common tf=5): 0 cursors!
    let (_, _, dp, cur) =
        run_counted(&mut rw_c, EntityKey(2), Some(&make_row("d2", "common common common common common x1 y1 z3")));
    assert_eq!(cur, 0, "kept max_tf without tf drop must not rescan blocks");
    assert_eq!(dp, 1, "only new term z3 writes dict");

    // 4d. Kept update below the max (`d1` raises common tf 1->2 < max 5 and drops unique u1): 0 cursors, 0 dict_puts!
    let (_, _, dp, cur) = run_counted(&mut rw_c, EntityKey(1), Some(&make_row("d1", "common common x1 y1")));
    assert_eq!(cur, 0, "a raised tf must not rescan blocks");
    assert_eq!(dp, 0, "kept common below max_tf must not write dict");

    // 4e. Removing a non-max doc (`d3` has common=1 < max 5, plus unique p1..p4): 0 cursors!
    apply_delta(&mut rw_c, db_c, &fields, EntityKey(3), None, Some(&make_row("d3", "common p1 p2 p3 p4"))).unwrap();
    let (_, _, _, cur) = run_counted(&mut rw_c, EntityKey(3), None);
    assert_eq!(cur, 0, "removing non-extreme doc must not rescan blocks");

    // 4f. Defensive `>=` healing when a dict entry has a stale under-estimated max_tf
    //     (kills `>= -> ==` in both `update_stored_doc_diff` and `remove_term_posting`).
    let dk = dict_key("common");
    let mut stale = TermDictEntry::decode(&rw_c.get(db_c, &dk).unwrap().unwrap()).unwrap();
    stale.max_weighted_tf = 4; // lower than d2's actual tf=5!
    rw_c.put(db_c, &dk, &stale.encode()).unwrap();
    // Drop d2 common tf 5->4 (old_wtf=5 > stale 4): `old_wtf >= entry.max_weighted_tf` triggers recompute and heals to 4.
    let (_, _, _, cur) =
        run_counted(&mut rw_c, EntityKey(2), Some(&make_row("d2", "common common common common x1 y1 z3 z4")));
    assert!(cur >= 1, "stale max_tf < old_wtf must trigger recompute");

    // Also exercise `remove_term_posting` exact-equality (`>= -> >`) and defensive stale (`>= -> ==`).
    // Exact `weighted_tf == max_weighted_tf` (kills `>= -> >`):
    apply_delta(
        &mut rw_c,
        db_c,
        &fields,
        EntityKey(5),
        None,
        Some(&make_row("d5", "common common common common w1 w2 w3 w4")),
    )
    .unwrap();
    let (_, _, _, cur) = run_counted(&mut rw_c, EntityKey(5), None);
    assert!(cur >= 1, "remove_term_posting exact max_tf match must trigger recompute");

    // Stale `max_weighted_tf < posting.weighted_tf` (kills `>= -> ==`):
    let mut stale3 = TermDictEntry::decode(&rw_c.get(db_c, &dk).unwrap().unwrap()).unwrap();
    stale3.max_weighted_tf = 1; // lower than d2's tf=4!
    rw_c.put(db_c, &dk, &stale3.encode()).unwrap();
    let (_, _, _, cur) = run_counted(&mut rw_c, EntityKey(2), None);
    assert!(cur >= 1, "remove_term_posting stale max_tf < old_wtf must trigger recompute");
    assert_eq!(TermDictEntry::decode(&rw_c.get(db_c, &dk).unwrap().unwrap()).unwrap().max_weighted_tf, 2);
    rw_c.commit().unwrap();
}

#[test]
fn hits_leave_memory_once_they_take_as_much_as_a_rebuild_may_hold() {
    let hit = |term: &str, key, words_by_field: &[usize]| RebuildTermHit {
        term: term.to_owned(),
        key: EntityKey(key),
        wtf: 1,
        fpos: (0u8..)
            .zip(words_by_field)
            .map(|(field, n)| (field, vec![WordSpan { start: 0, width: 1 }; *n]))
            .collect(),
    };
    let mut buffer = HitBuffer::default();
    assert!(buffer.spill_at(1).unwrap().is_none(), "nothing to write");
    // 64 bytes for a hit, 24 for a field, and 8 for the place of a word.
    buffer.push(hit("term", 2, &[3, 1]));
    let first = 64 + 4 + (24 + 3 * 8) + (24 + 8);
    buffer.push(hit("be", 1, &[2]));
    let both = first + 64 + 2 + (24 + 2 * 8);
    assert!(buffer.spill_at(both + 1).unwrap().is_none());
    assert_eq!(buffer.hits.len(), 2);

    let mut run = BufReader::new(buffer.spill_at(both).unwrap().expect("as much as may be held"));
    let terms: Vec<_> = std::iter::from_fn(|| read_hit_record(&mut run).unwrap()).map(|hit| hit.term).collect();
    assert_eq!(terms, ["be", "term"]);
    assert!(buffer.hits.is_empty());
    assert!(buffer.spill_at(1).unwrap().is_none(), "what was written no longer counts");
}

#[test]
fn stage3b_compact_run_levels_and_reduce_run_fanin_bound_open_files() {
    let mk_run = |term: &str, ek: u64| {
        let mut buf = vec![RebuildTermHit {
            term: term.to_owned(),
            key: EntityKey(ek),
            wtf: 1,
            fpos: TermFieldPositions::default(),
        }];
        spill_hit_run(&mut buf).unwrap()
    };

    // `compact_run_levels` with max_fanin=2 compacts 4 runs across levels 0 -> 1 -> 2,
    // keeping every level strictly `< max_fanin`.
    let mut levels: Vec<Vec<File>> = vec![Vec::new()];
    for i in 0..4u64 {
        levels[0].push(mk_run(&format!("t{i}"), i + 1));
        compact_run_levels(&mut levels, 2).unwrap();
        assert!(
            levels.iter().all(|lvl| lvl.len() < 2),
            "level exceeded fanin: {:?}",
            levels.iter().map(Vec::len).collect::<Vec<_>>()
        );
    }
    assert_eq!(levels.len(), 3);
    assert_eq!(levels[0].len(), 0);
    assert_eq!(levels[1].len(), 0);
    assert_eq!(levels[2].len(), 1);

    // Starting with strictly `> max_fanin` runs at level 0 also compacts (kills `>= -> ==`).
    let mut over: Vec<Vec<File>> = vec![vec![mk_run("o0", 10), mk_run("o1", 11), mk_run("o2", 12)]];
    compact_run_levels(&mut over, 2).unwrap();
    assert_eq!(over[0].len(), 0);
    assert_eq!(over[1].len(), 1);

    // `reduce_run_fanin` reduces 5 runs down to <= 2 (and clamps max_fanin < 2 to 2) preserving all hits sorted.
    let mut runs: Vec<File> = (0..5u64).rev().map(|i| mk_run(&format!("k{i}"), i + 1)).collect();
    reduce_run_fanin(&mut runs, 1).unwrap();
    assert_eq!(runs.len(), 2);
    let mut merged_terms = Vec::new();
    for f in runs {
        let mut r = BufReader::new(f);
        while let Some(hit) = read_hit_record(&mut r).unwrap() {
            merged_terms.push(hit.term);
        }
    }
    merged_terms.sort();
    assert_eq!(merged_terms, vec!["k0", "k1", "k2", "k3", "k4"]);
}

#[test]
fn bmw_uncounted_read_and_prefix_group_initial_target_pruning_account_exact_blocks() {
    use elmdb_engine::EntityKey;
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvBytes, KvMut, KvRead, KvStore, KvWrite, StorageError, SubDbHandle};

    struct UncountedRead<'a, R: KvRead>(&'a R);
    impl<R: KvRead> KvRead for UncountedRead<'_, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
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
            _db: SubDbHandle,
            _start: std::ops::Bound<&[u8]>,
            _end: std::ops::Bound<&[u8]>,
        ) -> std::result::Result<Option<u64>, StorageError> {
            Ok(None)
        }
    }

    let store = SimKvStore::new(SimKvConfig::default());
    let mut w = store.begin_write().unwrap();
    let db = w.open_subdb("idx/1/0", DbFlags::DEFAULT).unwrap();
    let mut stats = TextStats::empty(1);
    // Bucket 0 (`EntityKey(1)`), Bucket 2 (`EntityKey(300)`), Bucket 4 (`EntityKey(600)`).
    for (ek, doc_terms) in [
        (EntityKey(1), &["common", "preearly"][..]),
        (EntityKey(300), &["common"][..]),
        (EntityKey(600), &["common", "prelate", "rare"][..]),
    ] {
        let len = doc_terms.len() as u64;
        let doc = StoredDoc {
            weighted_doc_len: len,
            field_lens: vec![len],
            terms: doc_terms
                .iter()
                .enumerate()
                .map(|(p, t)| ((*t).to_string(), 1, vec![(0u8, words_at(&[p as u32]))]))
                .collect(),
        };
        insert_stored_doc(&mut w, db, ek, &doc, &mut stats).unwrap();
    }
    w.put(db, &[TAG_STATS], &stats.encode()).unwrap();
    w.commit().unwrap();

    let ro = store.begin_read().unwrap();
    let uncounted = UncountedRead(&ro);

    // 1. `require_all = true, prefix = false` on `"rare common"` seeks `"common"` directly to bucket 4,
    //    skipping buckets 0 and 2 (`blocks_pruned == 2`) identically on both counted and uncounted readers!
    let (hits_c, stats_c) = search_bmw_full(&ro, db, "rare common", 5, true, false, None, None).unwrap();
    let (hits_u, stats_u) = search_bmw_full(&uncounted, db, "rare common", 5, true, false, None, None).unwrap();
    assert_eq!(hits_c.len(), 1);
    assert_eq!(hits_c[0].key, EntityKey(600));
    assert_eq!(hits_u, hits_c);
    assert_eq!(stats_c.blocks_pruned, 2);
    assert_eq!(stats_u.blocks_pruned, 2, "UncountedRead fallback must count skipped blocks accurately");

    // 2. `require_all = true, prefix = true` on `"rare pre"` seeks `"pre*"` (`preearly` in bucket 0,
    //    `prelate` in bucket 4) to `lead_doc = EntityKey(600)`: `preearly`'s 1 block precedes `lead_doc`
    //    and is folded into `blocks_pruned == 1` while unwrapping the surviving 1-child cursor!
    let (phits_c, pstats_c) = search_bmw_full(&ro, db, "rare pre", 5, true, true, None, None).unwrap();
    let (phits_u, pstats_u) = search_bmw_full(&uncounted, db, "rare pre", 5, true, true, None, None).unwrap();
    assert_eq!(phits_c.len(), 1);
    assert_eq!(phits_c[0].key, EntityKey(600));
    assert_eq!(phits_u, phits_c);
    assert_eq!(pstats_c.blocks_pruned, 1);
    assert_eq!(pstats_u.blocks_pruned, 1);

    // 3. Exact KV call count checks on `target_bucket == 0`, adjacent `cb.bucket + 1 == target_bucket`,
    //    and `probe_ge` / `cur_block` fast-path hits (`0` redundant `count_in` or `scan_with` calls!).
    struct CountingTextRead<'a, R: KvRead> {
        inner: &'a R,
        count_ins: std::cell::Cell<usize>,
        scans: std::cell::Cell<usize>,
    }
    impl<R: KvRead> KvRead for CountingTextRead<'_, R> {
        type Cursor<'c>
            = R::Cursor<'c>
        where
            Self: 'c;
        fn get(&self, db: SubDbHandle, key: &[u8]) -> std::result::Result<Option<KvBytes<'_>>, StorageError> {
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
        fn count_in(
            &self,
            db: SubDbHandle,
            start: std::ops::Bound<&[u8]>,
            end: std::ops::Bound<&[u8]>,
        ) -> std::result::Result<Option<u64>, StorageError> {
            self.count_ins.set(self.count_ins.get() + 1);
            self.inner.count_in(db, start, end)
        }
        fn scan_with<B, E>(
            &self,
            db: SubDbHandle,
            start: std::ops::Bound<&[u8]>,
            end: std::ops::Bound<&[u8]>,
            reverse: bool,
            f: impl FnMut(&[u8], &[u8]) -> std::result::Result<std::ops::ControlFlow<B>, E>,
        ) -> std::result::Result<Option<B>, E>
        where
            E: From<StorageError>,
        {
            self.scans.set(self.scans.get() + 1);
            self.inner.scan_with(db, start, end, reverse, f)
        }
    }

    // Add bucket 1 (`EntityKey(130)`) so advancing from bucket 0 to bucket 1 has `cb.bucket + 1 == target_bucket`
    // (`0` intermediate blocks -> `0` `count_in` calls!).
    drop(ro);
    let mut w2 = store.begin_write().unwrap();
    let db_adj = w2.open_subdb("idx/2/0", DbFlags::DEFAULT).unwrap();
    let mut stats2 = TextStats::empty(1);
    for (ek, doc_terms) in [
        (EntityKey(1), &["adj", "w1", "w2"][..]),
        (EntityKey(130), &["adj", "nextonly", "w1"][..]),
        (EntityKey(400), &["w2", "far"][..]),
    ] {
        let len = doc_terms.len() as u64;
        let doc = StoredDoc {
            weighted_doc_len: len,
            field_lens: vec![len],
            terms: doc_terms
                .iter()
                .enumerate()
                .map(|(p, t)| ((*t).to_string(), 1, vec![(0u8, words_at(&[p as u32]))]))
                .collect(),
        };
        insert_stored_doc(&mut w2, db_adj, ek, &doc, &mut stats2).unwrap();
    }
    w2.put(db_adj, &[TAG_STATS], &stats2.encode()).unwrap();
    w2.commit().unwrap();

    let ro2 = store.begin_read().unwrap();
    let spy = CountingTextRead { inner: &ro2, count_ins: std::cell::Cell::new(0), scans: std::cell::Cell::new(0) };
    // Opening `"adj"` at `initial_target = EntityKey(0)` (`target_bucket == 0`) then advancing from bucket 0
    // directly to adjacent bucket 1 (`EntityKey(130)`) must issue 0 `count_in` calls!
    let dict_adj = ro2.get_with(db_adj, &dict_key("adj"), TermDictEntry::decode).unwrap().unwrap();
    let (Some(mut cur_adj), _) =
        query::BmwTermCursor::open_from_dict(&spy, db_adj, "adj", dict_adj, &stats2, EntityKey(0)).unwrap()
    else {
        panic!("expected adj cursor");
    };
    assert_eq!(spy.count_ins.get(), 0, "target_bucket==0 must issue 0 count_in calls");
    cur_adj.advance_to(&spy, db_adj, EntityKey(130)).unwrap();
    assert_eq!(cur_adj.cur_doc, Some(EntityKey(130)));
    assert_eq!(spy.count_ins.get(), 0, "adjacent cb.bucket+1==target_bucket must issue 0 count_in calls");

    // Directly exercise `BmwTermCursor::{probe_ge, block_ub_at, block_end_covering}` cache hits!
    let dict_w2 = ro2.get_with(db_adj, &dict_key("w2"), TermDictEntry::decode).unwrap().unwrap();
    spy.scans.set(0);
    let (Some(mut cur_w2), _) =
        query::BmwTermCursor::open_from_dict(&spy, db_adj, "w2", dict_w2, &stats2, EntityKey(0)).unwrap()
    else {
        panic!("expected cursor");
    };
    assert_eq!(spy.scans.get(), 1, "open_from_dict does 1 scan");
    // `cb.bucket == 0 == target_bucket`: `block_ub_at` and `block_end_covering` hit `cur_block` with 0 scans!
    assert!(cur_w2.block_ub_at(&spy, db_adj, EntityKey(1), 1, 2.0).unwrap() > 0.0);
    assert_eq!(cur_w2.block_end_covering(&spy, db_adj, EntityKey(1)).unwrap(), 1);
    assert_eq!(cur_w2.block_end_covering(&spy, db_adj, EntityKey(0)).unwrap(), 1);
    assert_eq!(spy.scans.get(), 1, "cb.bucket == target_bucket must do 0 extra scans");
    // `target_bucket == 2 > cb.bucket == 0`: first `block_ub_at` calls `probe_ge` (1 scan), second `block_end_covering`
    // at the same `target_bucket == 2` hits `self.probe` (`qb == target_bucket`) with 0 extra scans!
    assert_eq!(cur_w2.block_ub_at(&spy, db_adj, EntityKey(260), 1, 2.0).unwrap(), 0.0);
    assert_eq!(spy.scans.get(), 2);
    assert_eq!(cur_w2.block_end_covering(&spy, db_adj, EntityKey(260)).unwrap(), (3u64 << BLOCK_SHIFT) - 1);
    assert_eq!(spy.scans.get(), 2, "probe_ge cache hit must do 0 extra scans");
}

/// A store with one text index over notes at the given entity keys.
fn index_notes(notes: &[(u64, String)]) -> (elmdb_sim::SimKvStore, SubDbHandle) {
    use elmdb_engine::RowHeader;
    use elmdb_storage::{DbFlags, KvStore};

    let store = elmdb_sim::SimKvStore::new(elmdb_sim::SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let db = txn.open_subdb("notes", DbFlags::DEFAULT).unwrap();
    for (key, text) in notes {
        let row = PackedRow {
            header: RowHeader::new(TypeId(1), 1, key.to_string(), 1, 0, 0, 0),
            fields: BTreeMap::from([(FieldId(1), CanonicalValue::String(text.clone()))]),
            extra: BTreeMap::new(),
        };
        apply_delta(&mut txn, db, &[(FieldId(1), 1)], EntityKey(*key), None, Some(&row)).unwrap();
    }
    txn.commit().unwrap();
    (store, db)
}

fn found_keys(hits: &[TextHit]) -> Vec<u64> {
    let mut keys: Vec<u64> = hits.iter().map(|hit| hit.key.0).collect();
    keys.sort_unstable();
    keys
}

#[test]
fn a_prefix_of_many_words_scores_each_note_by_the_best_of_them() {
    use elmdb_storage::KvStore;

    // More words than there are cursors for, in the first and the third bucket of 128 keys.
    let words: Vec<String> = ('a'..='z').flat_map(|a| ['k', 'm', 'q'].map(|b| format!("wo{a}{b}"))).collect();
    let mut notes: Vec<(u64, String)> = Vec::new();
    for (n, word) in words.iter().enumerate() {
        let key = if n < 40 { 3 * n as u64 } else { 256 + n as u64 };
        let other = &words[(n * 7) % words.len()];
        notes.push((key, format!("{word} {other} {other}{}", " filler".repeat(n % 5))));
    }
    notes.push((130, "neither of them".into()));
    notes.extend([200, 380].map(|key| (key, format!("rare {}", words[0]))));
    let (store, db) = index_notes(&notes);
    let ro = store.begin_read().unwrap();

    // What one word scores in each note is known from the exhaustive search.
    let mut best: BTreeMap<EntityKey, f64> = BTreeMap::new();
    for word in &words {
        for hit in search_exhaustive_reference(&ro, db, word, notes.len(), false, None).unwrap() {
            let score = best.entry(hit.key).or_insert(hit.score);
            *score = score.max(hit.score);
        }
    }
    let mut expected: Vec<TextHit> = best.iter().map(|(&key, &score)| TextHit { key, score }).collect();
    expected.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
    assert_eq!(expected.len(), notes.len() - 1);

    // The rare word moves the prefix from the first bucket to the second, and from there to the third.
    let both = search_bmw_full(&ro, db, "rare wo", 5, true, true, None, None).unwrap().0;
    assert_eq!(found_keys(&both), [200, 380]);
    let rare = search_exhaustive_reference(&ro, db, "rare", 5, true, None).unwrap();
    let sum = |hit: &TextHit| TextHit { key: hit.key, score: hit.score + best[&hit.key] };
    assert_eq!(both, rare.iter().map(sum).collect::<Vec<_>>());

    for top_k in [1, 10, notes.len()] {
        let hits = search_bmw_full(&ro, db, "wo", top_k, false, true, None, None).unwrap().0;
        assert_eq!(hits, expected[..top_k.min(expected.len())], "the best {top_k}");
    }
}

#[test]
fn a_camel_case_word_is_scored_as_the_exhaustive_search_does() {
    use elmdb_storage::KvStore;

    let mut notes: Vec<(u64, String)> = [
        (1, "fooBar here"),
        (2, "foobar in one word and more words after it"),
        (3, "foo and bar apart"),
        (4, "only foo"),
        (5, "only bar bar"),
        (6, "nothing of it"),
        (300, "fooBar foobar foo"),
    ]
    .map(|(key, text)| (key, text.to_owned()))
    .to_vec();
    // The word "foo" goes on through three more buckets, which hold no "bar".
    notes.extend([400, 520, 650].map(|key| (key, "foo again".to_owned())));
    let (store, db) = index_notes(&notes);
    let ro = store.begin_read().unwrap();
    let search = |query: &str, require_all: bool| {
        let (hits, stats) = search_bmw_full(&ro, db, query, 20, require_all, false, None, None).unwrap();
        assert_eq!(hits, search_exhaustive_reference(&ro, db, query, 20, require_all, None).unwrap(), "{query}");
        (found_keys(&hits), stats)
    };

    let (every_part, stats) = search("fooBar", true);
    assert_eq!(every_part, [1, 2, 3, 300]);
    // Past the last "bar" no note can have both, so the blocks of "foo" at 400, 520 and 650 are not read.
    // Finding that out reads the first of them.
    assert_eq!(stats.blocks_pruned, 2, "{stats:?}");
    assert_eq!(search("fooBar", false).0, [1, 2, 3, 4, 5, 300, 400, 520, 650]);
    // A part that no note has leaves only those with the whole word, of which there are none.
    assert_eq!(search("fooZed", true).0, [0u64; 0]);
    assert_eq!(search("fooZed", false).0, [1, 3, 4, 300, 400, 520, 650]);
    assert_eq!(search("zedYak", false).0, [0u64; 0]);
    assert_eq!(search("only bar", true).0, [5]);
    assert_eq!(search("only bar", false).0, [1, 3, 4, 5, 300]);
}

#[test]
fn bm25_gives_the_scores_of_its_formula() {
    let close = |score: f64, expected: f64| assert!((score - expected).abs() < 1e-12, "{score} is not {expected}");

    // ln((docs - found + 0.5) / (found + 0.5) + 1): the rarer a word, the more it says.
    close(bm25_idf(10, 2), 4.4f64.ln());
    close(bm25_idf(10, 10), (0.5 / 10.5 + 1.0f64).ln());
    close(bm25_idf(1, 0), 4.0f64.ln());

    // idf * tf * 2.2 / (tf + 1.2 * (0.25 + 0.75 * length / average length))
    close(bm25_term_score(2.0, 3, 10, 10.0), 13.2 / 4.2);
    close(bm25_term_score(2.0, 3, 20, 10.0), 13.2 / 5.1);
    close(bm25_term_score(2.0, 3, 0, 10.0), 13.2 / 3.3);
    close(bm25_term_score(1.0, 1, 1, 1.0), 1.0);
    // An average below one word counts as one.
    close(bm25_term_score(2.0, 3, 2, 0.5), 13.2 / 5.1);
}

#[test]
fn the_average_length_counts_each_text_and_is_at_least_one_word() {
    let average = |doc_count, total_weighted_len| {
        TextStats { doc_count, total_weighted_len, field_len_totals: vec![total_weighted_len] }.average_len()
    };
    assert_eq!(average(4, 10), 2.5);
    assert_eq!(average(1, 7), 7.0);
    assert_eq!(average(4, 3), 1.0);
    assert_eq!(average(0, 0), 1.0);
}

#[test]
fn two_hits_are_equal_only_if_neither_ranks_before_the_other() {
    let hit = |score, key| HeapHit { score, key: EntityKey(key) };
    let first = hit(2.0, 1);
    for (other, order) in [
        (hit(2.0, 1), Ordering::Equal),
        (hit(2.0, 2), Ordering::Less),
        (hit(1.0, 1), Ordering::Less),
        (hit(3.0, 1), Ordering::Greater),
        (hit(1.0, 2), Ordering::Less),
    ] {
        assert_eq!(first.cmp(&other), order, "{other:?}");
        assert_eq!(first == other, order == Ordering::Equal, "{other:?}");
    }
    // Zeros of either sign are apart in both, and a score that is no number equals itself.
    assert!(hit(0.0, 1) != hit(-0.0, 1) && hit(0.0, 1).cmp(&hit(-0.0, 1)) != Ordering::Equal);
    assert!(hit(f64::NAN, 1) == hit(f64::NAN, 1));
}

#[test]
fn the_range_that_a_search_reads_holds_every_entry_of_the_index() {
    use elmdb_storage::KvStore;

    let (store, db) = index_notes(&[(1, "alpha beta".into()), (300, "beta gamma".into())]);
    let ro = store.begin_read().unwrap();
    let mut tags = std::collections::BTreeSet::new();
    let mut cursor = ro.cursor(db).unwrap();
    let mut entry = cursor.first().unwrap();
    while let Some((key, _)) = entry {
        assert!(&key[..] >= RANGE_ALL.0 && &key[..] < RANGE_ALL.1, "{key:?}");
        tags.insert(key[0]);
        entry = cursor.next().unwrap();
    }
    assert_eq!(tags, [TAG_STATS, TAG_DICT, TAG_BLOCK, TAG_DOCS, TAG_LENGTHS, TAG_POS].into(), "one of each kind");
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot run zstd, which is C")]
fn a_stored_text_may_take_32_mib_and_no_more() {
    let doc = |bytes: usize| StoredDoc {
        weighted_doc_len: 1,
        field_lens: vec![],
        terms: vec![("a".repeat(bytes), 1, TermFieldPositions::default())],
    };
    // Around the one long word: two lengths, a count, the length of the word in four bytes, and two numbers.
    let longest = 32 * 1024 * 1024 - 9;
    let stored = doc(longest).encode().unwrap();
    assert_eq!(stored[1..5], (32u32 * 1024 * 1024).to_le_bytes(), "the size before compression");
    assert!(StoredDoc::decode(&stored).unwrap() == doc(longest));
    assert_eq!(doc(longest + 1).encode().unwrap_err().code, ErrorCode::ResourceLimit);

    // One that claims more is refused before anything is unpacked.
    let mut claims_more = stored;
    claims_more[1..5].copy_from_slice(&(32u32 * 1024 * 1024 + 1).to_le_bytes());
    let refused = StoredDoc::decode(&claims_more).unwrap_err();
    assert_eq!(refused.code, ErrorCode::Corrupted);
    assert!(refused.message.contains("cap"), "{refused:?}");
}

#[test]
fn a_rebuild_reads_its_files_by_the_page_and_fails_if_it_cannot() {
    let page = 4096;
    let mut writer = BufWriter::new(tempfile::tempfile().unwrap());
    writer.write_all(&vec![7; 4 * page]).unwrap();
    let mut reader = finish_kv_file(writer).unwrap();
    reader.read_exact(&mut [0]).unwrap();
    assert!(reader.get_mut().stream_position().unwrap() >= page as u64, "the first byte brings its page along");

    // The end of a run ends it. An error is not an end, as the words after it would be missing from the index.
    let run = tempfile::NamedTempFile::new().unwrap();
    assert!(read_hit_record(&mut BufReader::new(run.reopen().unwrap())).unwrap().is_none());
    let unreadable = File::options().write(true).open(run.path()).unwrap();
    let Err(failed) = read_hit_record(&mut BufReader::new(unreadable)) else { panic!("read a file open for writing") };
    assert_eq!(failed.code, ErrorCode::Io);
}

#[test]
fn a_word_tells_how_far_the_bound_of_its_block_reaches() {
    use elmdb_storage::KvStore;

    // Blocks 1, 3 and 6 of 128 keys, the last documents of which are 135, 390 and 770.
    let notes = [130, 135, 388, 390, 770].map(|key| (key, "word".to_owned()));
    let (store, db) = index_notes(&notes);
    let ro = store.begin_read().unwrap();
    let dict = ro.get_with(db, &dict_key("word"), TermDictEntry::decode).unwrap().unwrap();
    let stats = ro.get_with(db, &[TAG_STATS], TextStats::decode).unwrap().unwrap();
    let open = || query::BmwTermCursor::open_from_dict(&ro, db, "word", dict, &stats, EntityKey(0)).unwrap().0.unwrap();

    for (target, end) in [
        // Up to the block that the cursor stands on, there is nothing to score.
        (5, 127),
        (128, 135),
        (135, 135),
        (136, 3 * 128 - 1),
        (300, 3 * 128 - 1),
        (384, 390),
        (390, 390),
        (391, 6 * 128 - 1),
        (770, 770),
        (771, u64::MAX),
        (2000, u64::MAX),
    ] {
        let mut cursor = open();
        assert_eq!(cursor.cur_doc, Some(EntityKey(130)));
        assert_eq!(cursor.block_end_covering(&ro, db, EntityKey(target)).unwrap(), end, "from {target}");
        assert_eq!(cursor.probe.is_none(), target <= 135, "the block at hand answers for {target} without a lookup");
    }
}

#[test]
fn a_posting_key_with_bytes_to_spare_is_corrupt() {
    use elmdb_storage::KvStore;

    let (store, db) = index_notes(&[(1, "word".into())]);
    let mut txn = store.begin_write().unwrap();
    let head = [&[TAG_BLOCK][..], b"word\0"].concat();
    let block = txn.get(db, &[&head[..], &0u64.to_be_bytes()].concat()).unwrap().unwrap().into_owned();
    txn.put(db, &[&head[..], &2u64.to_be_bytes(), &[0]].concat(), &block).unwrap();
    txn.commit().unwrap();

    let ro = store.begin_read().unwrap();
    let dict = ro.get_with(db, &dict_key("word"), TermDictEntry::decode).unwrap().unwrap();
    let mut cursor = query::BmwTermCursor::open_from_dict(&ro, db, "word", dict, &TextStats::empty(1), EntityKey(0))
        .unwrap()
        .0
        .unwrap();
    let refused = cursor.block_end_covering(&ro, db, EntityKey(2 * 128)).unwrap_err();
    assert_eq!(refused.code, ErrorCode::Corrupted);
}

/// The words of `text`, as an index stores them.
fn words(text: &str) -> Vec<String> {
    analyze_text(text).into_iter().map(|token| token.term).collect()
}

/// charabia gives characters whose script it doesn't know the script next to them, such as digits, the ligature `ﬁ`, the
/// `ʻ` of `ʻokina` and Greek letters with a breathing. The words are the same ones beside any other word.
#[test]
fn words_read_the_same_beside_any_script() {
    let one_word =
        ["3d", "4k", "12ab", "3печать", "2x4", "2024年", "100万円", "5번방", "ﬁnal", "ʻokina", "ἀρχή", "ᾠδή", "ὁ"];
    let several = ["٣d", "3ab漢字", "東京3x東京", "3.5倍", "3D-модель", "x3 y4", "🙂hello 7", "ﬁnalCut", "2024 год"];
    for before in ["print", "печать", "프린트", "אבג", "年", "42"] {
        for text in one_word.iter().chain(&several) {
            for (first, second) in [(before, *text), (*text, before)] {
                let mut expected = analyze_text(first);
                let (words, bytes) = (expected.iter().map(|token| token.position + token.width).max(), first.len() + 1);
                expected.extend(analyze_text(second).into_iter().map(|token| AnalyzedToken {
                    position: token.position + words.unwrap(),
                    byte_start: token.byte_start + bytes,
                    byte_end: token.byte_end + bytes,
                    ..token
                }));
                assert_eq!(analyze_text(&format!("{first} {second}")), expected, "{first} {second}");
            }
        }
    }
    for text in one_word {
        assert_eq!(words(text).len(), 1, "{text}");
    }
    assert_eq!(words("печать ﬁnal"), ["печать", "final"]);
    assert_eq!(words("печать 3d на 4k или 5g, 60 fps"), ["печать", "3d", "на", "4k", "или", "5g", "60", "fps"]);
    assert_eq!(words("печать ٣d"), ["печать", "٣", "d"], "by itself, too, charabia cuts it");
    assert_eq!(words("печать 3 d"), ["печать", "3", "d"]);
    // A word too long to be stored is none in either place.
    let long = format!("3{}", "d".repeat(MAX_TERM_BYTES));
    assert_eq!(words(&long), words(&format!("печать {long}"))[1..]);
}

/// By itself charabia reads Arabic letters as the language that it guesses, and one word is another guess than a
/// sentence. A word has to give the terms that it has in a text, or a search for it misses the text.
#[test]
fn a_word_in_arabic_letters_reads_the_same_alone_and_in_a_sentence() {
    let sentences = [
        // Arabic
        "قرأت الكتاب الجديد أمس وكان رائعا",
        "الشركة تعلن عن منتج جديد في السوق العربية",
        "يعمل المهندس في شركة كبيرة لتطوير البرامج",
        "سافرت إلى مدينة دبي في الصيف الماضي مع عائلتي",
        // Persian
        "علي و كتاب در ايران",
        "من دیروز به کتابخانه رفتم و یک کتاب خریدم که خیلی خوب بود",
        "قیمت آن ۱۲۵۰ تومان است و او نمی‌داند",
        // Urdu
        "البتہ یہ بات درست ہے کہ الگ الگ لوگ مختلف سوچتے ہیں",
        "پاکستان کی معیشت اور عوام کے مسائل",
    ];
    for sentence in sentences {
        let beside_others = format!("print {sentence} печать");
        for word in sentence.split(' ') {
            let alone = words(word);
            assert!(!alone.is_empty(), "{word}");
            for text in [sentence, &beside_others] {
                let all = words(text);
                assert!(all.windows(alone.len()).any(|terms| terms == alone), "{word} of {text}: {alone:?} in {all:?}");
            }
        }
    }
    assert_eq!(words("الكتاب"), ["ال", "کتاب"]);
    // One word from an Arabic and from a Persian keyboard.
    assert_eq!(words("علي كتاب"), words("علی کتاب"));
    assert_eq!(words("۰ ۹ ۱۲۳"), ["0", "9", "123"]);
}

/// charabia knows no Armenian or Georgian letter, and takes the words beside them for another script.
#[test]
fn an_accented_word_reads_the_same_beside_an_unknown_alphabet() {
    for unknown in ["Հայաստանի", "საქართველო", "ⴰⵎⴰⵣⵉⵖ"] {
        for word in ["café", "ÉCOLE", "naïve", "ἀρχή", "книги", "الشركة", "שלום", "東京"] {
            let expected = [words(unknown), words(word), words(unknown)].concat();
            assert_eq!(words(&format!("{unknown} {word} {unknown}")), expected, "{word} beside {unknown}");
        }
        assert_eq!(words(&format!("café {unknown}"))[0], "cafe");
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot run zstd, which is C")]
fn a_short_text_is_stored_as_it_is() {
    for (letters, tag) in [(DOC_ZSTD_THRESHOLD / 2, DOC_RAW), (DOC_ZSTD_THRESHOLD, DOC_ZSTD)] {
        let terms = vec![("a".repeat(letters), 1, vec![(0, words_at(&[0]))])];
        let stored = StoredDoc { weighted_doc_len: 1, field_lens: vec![1], terms }.encode().unwrap();
        assert_eq!(stored[0], tag, "{letters} letters");
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot run zstd, which is C")]
fn a_stored_text_that_another_zstd_compressed_is_the_same() {
    let words = (0..4000).map(|i| (format!("word{i:05}"), 1, vec![(0, words_at(&[i]))])).collect();
    let doc = StoredDoc { weighted_doc_len: 4000, field_lens: vec![4000], terms: words };
    let stored = doc.encode().unwrap();
    assert_eq!(stored[0], DOC_ZSTD);
    let raw = zstd::bulk::decompress(&stored[5..], MAX_DOC_BYTES).unwrap();
    let mut other = stored[..5].to_vec();
    other.extend(zstd::bulk::compress(&raw, 19).unwrap());
    assert_ne!(stored, other);
    let key = doc_key(EntityKey(1));
    assert!(same_value(&key, &stored, &other));
    let uncompressed: Vec<u8> = std::iter::once(DOC_RAW).chain(raw).collect();
    assert!(same_value(&key, &stored, &uncompressed));

    let mut changed = doc.clone();
    changed.terms[7].1 = 2;
    assert!(!same_value(&key, &stored, &changed.encode().unwrap()));
    assert!(!same_value(&key, &stored, &stored[..stored.len() - 1]), "damage is not the same");
    assert!(!same_value(&block_key("word", 0), &stored, &other), "other entries hold no compressed text");
    assert!(same_value(&block_key("word", 0), &stored, &stored));
}

#[test]
fn a_scan_for_the_largest_frequency_ends_at_one_that_none_exceeds() {
    use elmdb_sim::{SimKvConfig, SimKvStore};
    use elmdb_storage::{DbFlags, KvStore as _};
    let store = SimKvStore::new(SimKvConfig::default());
    let mut txn = store.begin_write().unwrap();
    let db = txn.open_subdb("words", DbFlags::DEFAULT).unwrap();
    for (bucket, weighted_tf) in [(0, 2), (1, 5), (2, 9)] {
        let block = PostingBlock { max_weighted_tf: weighted_tf, postings: vec![Posting { offset: 0, weighted_tf }] };
        txn.put(db, &block_key("word", bucket), &block.encode()).unwrap();
    }
    for (most, found) in [(1, 2), (2, 2), (3, 5), (5, 5), (6, 9), (9, 9), (20, 9)] {
        assert_eq!(max_tf_from_blocks(&txn, db, "word", most).unwrap(), found, "at most {most}");
    }
    assert_eq!(max_tf_from_blocks(&txn, db, "wor", 9).unwrap(), 0);
}
