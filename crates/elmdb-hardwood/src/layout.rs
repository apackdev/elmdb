//! v3 named tree layout, well-known `meta` keys, header validation, and order-preserving `Seq` encoding.

use hardwood::Seq;

use crate::error::HardwoodError;

/// Primary named trees owned by `elmdb` v3 (`docs/v3/seam.md` §2.1).
///
/// None start with `0x00`, which `hardwood` reserves for kernel metadata (`\0cursors`, etc.).
pub const TREE_META: &[u8] = b"meta";
pub const TREE_CATALOG: &[u8] = b"catalog";
pub const TREE_SEQUENCES: &[u8] = b"sequences";
pub const TREE_ENTITIES: &[u8] = b"entities";
pub const TREE_EXT_ID: &[u8] = b"ext_id";
pub const TREE_RELATIONS: &[u8] = b"relations";
pub const TREE_EMBEDDINGS: &[u8] = b"embeddings";
pub const TREE_ADJ_OUT: &[u8] = b"adj_out";
pub const TREE_ADJ_IN: &[u8] = b"adj_in";
pub const TREE_ADJ_BY_KIND: &[u8] = b"adj_by_kind";
pub const TREE_REF_IN: &[u8] = b"ref_in";
pub const TREE_TYPE_LIST: &[u8] = b"type_list";
pub const TREE_COUNTERS: &[u8] = b"counters";
pub const TREE_FEED: &[u8] = b"feed";
pub const TREE_BLOBS: &[u8] = b"blobs";
pub const TREE_ADJ: &[u8] = b"adj";

/// All primary trees owned by `elmdb` v3.
pub const PRIMARY_TREES: &[&[u8]] = &[
    TREE_META,
    TREE_CATALOG,
    TREE_SEQUENCES,
    TREE_ENTITIES,
    TREE_EXT_ID,
    TREE_RELATIONS,
    TREE_EMBEDDINGS,
    TREE_ADJ_OUT,
    TREE_ADJ_IN,
    TREE_ADJ_BY_KIND,
    TREE_REF_IN,
    TREE_TYPE_LIST,
    TREE_COUNTERS,
    TREE_FEED,
    TREE_BLOBS,
    TREE_ADJ,
];

/// Monotonic `u64` (big-endian) incremented atomically on `replaceWith`, `clear`, and `reset` (`api-decisions.md` §16).
pub const META_REPLACEMENT_EPOCH: &[u8] = b"replacement_epoch";

/// Highest `Seq` (8-byte big-endian) actually deleted from `TREE_FEED` (`api-decisions.md` §14, §16).
pub const META_FEED_DELETED_THROUGH: &[u8] = b"feed_deleted_through";

/// Current v3 storage layout marker stored in `TREE_META`.
pub const META_FORMAT_VERSION: &[u8] = b"v3_format_version";

/// Length-prefixed binary manifest of non-primary dynamic trees stored in `TREE_META` so
/// `replace_with`, `clear`, `reset`, and `backup_to` never miss or orphan index trees before
/// `hardwood`'s stage-5 `Tx::trees()` lands.
pub const META_TREE_MANIFEST: &[u8] = b"tree_manifest";

/// Prefix in `TREE_META` for structured projection cursor envelopes (`cursor_env/<name>`).
pub const META_CURSOR_ENV_PREFIX: &[u8] = b"cursor_env/";

/// Lazily initialized 8-byte big-endian `u64` high-water mark for projection cursor `rev` IDs so
/// `reset_cursor_tx` and whole-DB replacement can physically delete both `\0cursors[name]` and
/// `cursor_env/<name>` while preserving global ABA CAS monotonicity across cursor re-creation.
pub const META_CURSOR_REV_HWM: &[u8] = b"cursor_rev_hwm";

/// Prefix for per-index named trees (`idx/<index_id>/<subtable>`).
pub const INDEX_TREE_PREFIX: &[u8] = b"idx/";

/// Maximum validated tree name length in bytes (well below `hardwood`'s `Record::OPS` framing limit).
pub const MAX_TREE_NAME_BYTES: usize = 1024;

/// Magic prefix of a valid `hardwood` `data` file header (`hardwood-format/src/file.rs`).
pub const HARDWOOD_DATA_MAGIC: &[u8; 8] = b"hardwood";

/// Magic prefix of a test-only no-sync `hardwood` `data` file header (`Options::test_no_sync`).
pub const HARDWOOD_TEST_NO_SYNC_MAGIC: &[u8; 8] = b"hardtest";

/// Length in bytes of a `hardwood` `data` file header (`magic[8] | version[4] | page_size[4] | db_id[16] | crc32c[4]`).
pub const HARDWOOD_HEADER_BYTES: usize = 36;

/// Magic prefix of a valid `hardwood` journal segment header (`hardwood-format/src/journal.rs`).
pub const HARDWOOD_JOURNAL_MAGIC: &[u8; 8] = b"hwjournl";

/// Length in bytes of a `hardwood` journal segment header (`magic[8] | version[4] | reserved[4] | db_id[16] | seg_num[8] | crc32c[4]`).
pub const HARDWOOD_JOURNAL_HEADER_BYTES: usize = 44;

/// On-disk `hardwood` data and journal format version expected by the pinned engine.
pub const HARDWOOD_FORMAT_VERSION: u32 = 8;

/// Minimum `hardwood` page size (4 KiB); `Store::create` checks the first page for zeros.
pub(crate) const HARDWOOD_MIN_PAGE_SIZE: u32 = 4096;
const HARDWOOD_MAX_PAGE_SIZE: u32 = 65_536;

/// Classification of the first `<= 36` bytes of a `hardwood` `data` file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderCheck {
    /// Complete valid 36-byte `hardwood` data header carrying its 16-byte database ID and sync mode.
    Valid { db_id: [u8; 16], test_no_sync: bool },
    /// 0-byte or all-zero prefix left by a crash-interrupted `Store::create` (`NotYetMade`).
    NotYetMade,
    /// Foreign non-hardwood file.
    NotADatabase,
    /// Valid CRC32C header carrying an unsupported hardwood format version.
    WrongFormat(u32),
    /// Truncated hardwood header, CRC32C mismatch, or invalid page size.
    Corrupted(&'static str),
}

/// RFC 3720 Castagnoli CRC32C (reflected polynomial `0x82F6_3B78`, matching `hardwood-format/src/hash.rs`).
pub(crate) fn crc32c_castagnoli(bytes: &[u8]) -> u32 {
    const POLY: u32 = 0x82F6_3B78;
    let mut crc = !0u32;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (POLY & mask);
        }
    }
    !crc
}

/// Validates the first `<= 36` bytes of a `data` file matching `hardwood-format::file::Header::from_bytes`.
pub(crate) fn validate_hardwood_data_header(buf: &[u8]) -> HeaderCheck {
    if buf.is_empty() || buf.iter().all(|&b| b == 0) {
        return HeaderCheck::NotYetMade;
    }
    let test_no_sync = if buf.starts_with(HARDWOOD_DATA_MAGIC) {
        false
    } else if buf.starts_with(HARDWOOD_TEST_NO_SYNC_MAGIC) {
        true
    } else {
        return HeaderCheck::NotADatabase;
    };
    if buf.len() < HARDWOOD_HEADER_BYTES {
        return HeaderCheck::Corrupted("truncated hardwood data header");
    }
    let carried = u32::from_le_bytes([buf[32], buf[33], buf[34], buf[35]]);
    let computed = crc32c_castagnoli(&buf[..32]);
    if carried != computed {
        return HeaderCheck::Corrupted("corrupted hardwood data header checksum");
    }
    let version = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
    if version != HARDWOOD_FORMAT_VERSION {
        return HeaderCheck::WrongFormat(version);
    }
    let page_size = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]);
    if !(HARDWOOD_MIN_PAGE_SIZE..=HARDWOOD_MAX_PAGE_SIZE).contains(&page_size) || !page_size.is_power_of_two() {
        return HeaderCheck::Corrupted("invalid hardwood data header page size");
    }
    let mut db_id = [0u8; 16];
    db_id.copy_from_slice(&buf[16..32]);
    HeaderCheck::Valid { db_id, test_no_sync }
}

/// Validates a `hardwood` journal segment's 44-byte header before `Db::open` touches disk
/// (`hardwood-format::journal::Segment::from_bytes`).
pub(crate) fn validate_hardwood_journal_header(
    buf: &[u8],
    expected_db_id: [u8; 16],
    expected_seg_num: u64,
    seg_name: &str,
) -> Result<(), HardwoodError> {
    if buf.len() < HARDWOOD_JOURNAL_HEADER_BYTES {
        return Err(HardwoodError::Corrupted(format!("truncated hardwood journal segment header in '{seg_name}'")));
    }
    if &buf[..HARDWOOD_JOURNAL_MAGIC.len()] != HARDWOOD_JOURNAL_MAGIC {
        return Err(HardwoodError::Corrupted(format!("invalid hardwood journal segment magic in '{seg_name}'")));
    }
    let carried = u32::from_le_bytes([buf[40], buf[41], buf[42], buf[43]]);
    let computed = crc32c_castagnoli(&buf[..40]);
    if carried != computed {
        return Err(HardwoodError::Corrupted(format!(
            "corrupted hardwood journal segment header checksum in '{seg_name}'"
        )));
    }
    let version = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
    if version != HARDWOOD_FORMAT_VERSION {
        return Err(HardwoodError::WrongFormat(format!(
            "journal segment '{seg_name}' has unsupported hardwood format version {version}"
        )));
    }
    let reserved = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]);
    if reserved != 0 {
        return Err(HardwoodError::Corrupted(format!(
            "non-zero reserved field in journal segment header '{seg_name}'"
        )));
    }
    if buf[16..32] != expected_db_id {
        return Err(HardwoodError::Corrupted(format!(
            "journal segment '{seg_name}' belongs to a different hardwood database (DB ID mismatch)"
        )));
    }
    let seg_num = u64::from_le_bytes([buf[32], buf[33], buf[34], buf[35], buf[36], buf[37], buf[38], buf[39]]);
    if seg_num != expected_seg_num {
        return Err(HardwoodError::Corrupted(format!(
            "journal segment '{seg_name}' header number {seg_num} does not match filename segment {expected_seg_num}"
        )));
    }
    Ok(())
}

/// Returns `true` iff `buf` (`buf.len() < HARDWOOD_JOURNAL_HEADER_BYTES`) is a valid partial
/// prefix of the deterministic 44-byte hardwood journal header for `(expected_db_id, expected_seg_num)`
/// (or all-zero), matching a crash mid-`Journal::make` before any record was written.
pub(crate) fn is_unmade_or_partial_journal_header(buf: &[u8], expected_db_id: [u8; 16], expected_seg_num: u64) -> bool {
    if buf.iter().all(|&b| b == 0) {
        return true;
    }
    if buf.len() >= HARDWOOD_JOURNAL_HEADER_BYTES {
        return false;
    }
    let mut expected = [0u8; HARDWOOD_JOURNAL_HEADER_BYTES];
    expected[..8].copy_from_slice(HARDWOOD_JOURNAL_MAGIC);
    expected[8..12].copy_from_slice(&HARDWOOD_FORMAT_VERSION.to_le_bytes());
    // bytes 12..16 are reserved = 0
    expected[16..32].copy_from_slice(&expected_db_id);
    expected[32..40].copy_from_slice(&expected_seg_num.to_le_bytes());
    let crc = crc32c_castagnoli(&expected[..40]);
    expected[40..44].copy_from_slice(&crc.to_le_bytes());
    buf == &expected[..buf.len()]
}

/// Builds a validated per-index tree name `idx/<index_id>/<subtable>`.
pub fn index_tree_name(index_id: u32, subtable: &str) -> Result<Vec<u8>, HardwoodError> {
    if subtable.is_empty() || subtable.contains('\0') || subtable.contains('/') {
        return Err(HardwoodError::InvalidArgument(format!(
            "invalid index subtable name '{subtable}': must be non-empty and contain no '/' or NUL"
        )));
    }
    let name = format!("idx/{index_id}/{subtable}").into_bytes();
    validate_tree_name(&name)?;
    Ok(name)
}

/// Validates that a caller-supplied tree name is non-empty, within [`MAX_TREE_NAME_BYTES`], and not
/// in `hardwood`'s reserved `0x00` namespace.
pub fn validate_tree_name(tree: &[u8]) -> Result<(), HardwoodError> {
    if tree.is_empty() {
        return Err(HardwoodError::InvalidArgument("tree name must not be empty".to_owned()));
    }
    if tree[0] == 0 {
        return Err(HardwoodError::ReservedTreeName);
    }
    if tree.len() > MAX_TREE_NAME_BYTES {
        return Err(HardwoodError::InvalidArgument(format!(
            "tree name length {} exceeds maximum {} bytes",
            tree.len(),
            MAX_TREE_NAME_BYTES
        )));
    }
    Ok(())
}

/// Maximum `hardwood::Seq` epoch representable without rounding in an IEEE-754 JavaScript `number`
/// (`(epoch << 32) | u32::MAX <= Number.MAX_SAFE_INTEGER = 2^53 - 1`, i.e. `epoch < 2^21`).
pub const MAX_JS_SAFE_EPOCH: u32 = (1u32 << 21) - 1;

/// Maximum packed `u64` sequence exact in an IEEE-754 JavaScript `number` (`2^53 - 1`).
pub const MAX_JS_SAFE_SEQ_U64: u64 = (1u64 << 53) - 1;

/// Converts a `hardwood::Seq` to its monotonic `u64` representation `(epoch << 32) | place`.
#[inline]
#[must_use]
pub const fn seq_to_u64(seq: Seq) -> u64 {
    // mutant-skip: replace \| with \^ in seq_to_u64
    // `epoch << 32` occupies bits `32..=63` and `place` (`u32`) occupies bits `0..=31`; disjoint halves make `|` and `^` identical.
    ((seq.epoch() as u64) << 32) | (seq.place() as u64)
}

/// Converts a `hardwood::Seq` to a JavaScript-safe integer (`<= 2^53 - 1`, `epoch < 2^21`).
///
/// Fails closed with [`HardwoodError::SequenceRangeExceeded`] instead of handing JavaScript a
/// rounded `f64` sequence number.
#[inline]
pub fn seq_to_js_safe(seq: Seq) -> Result<u64, HardwoodError> {
    if seq.epoch() > MAX_JS_SAFE_EPOCH {
        return Err(HardwoodError::SequenceRangeExceeded { epoch: seq.epoch() });
    }
    Ok(seq_to_u64(seq))
}

/// Validates a JavaScript-safe integer (`<= 2^53 - 1`) and reconstructs a `hardwood::Seq`.
#[inline]
pub fn js_safe_to_seq(raw: u64) -> Result<Seq, HardwoodError> {
    if raw > MAX_JS_SAFE_SEQ_U64 {
        return Err(HardwoodError::InvalidArgument(format!(
            "sequence {raw} exceeds JavaScript safe-integer bound ({MAX_JS_SAFE_SEQ_U64})"
        )));
    }
    Ok(u64_to_seq(raw))
}

/// Reconstructs a `hardwood::Seq` from `(epoch << 32) | place`.
#[inline]
#[must_use]
pub const fn u64_to_seq(raw: u64) -> Seq {
    Seq::new((raw >> 32) as u32, raw as u32)
}

/// Encodes `Seq` in order-preserving big-endian bytes (`a < b <=> seq_to_be_bytes(a) < seq_to_be_bytes(b)`).
///
/// Suitable for keying `TREE_FEED` entries and storing `META_FEED_DELETED_THROUGH`.
#[inline]
#[must_use]
pub const fn seq_to_be_bytes(seq: Seq) -> [u8; 8] {
    seq_to_u64(seq).to_be_bytes()
}

/// Decodes an order-preserving big-endian `Seq`.
#[inline]
#[must_use]
pub const fn seq_from_be_bytes(bytes: [u8; 8]) -> Seq {
    u64_to_seq(u64::from_be_bytes(bytes))
}

/// Encodes a `u64` metadata counter (such as `replacement_epoch`) in big-endian bytes.
#[inline]
#[must_use]
pub const fn encode_meta_u64(v: u64) -> [u8; 8] {
    v.to_be_bytes()
}

/// Decodes a `u64` metadata counter from 8 big-endian bytes.
pub fn decode_meta_u64(bytes: &[u8], key_label: &str) -> Result<u64, HardwoodError> {
    let arr: [u8; 8] = bytes.try_into().map_err(|_| {
        HardwoodError::Corrupted(format!(
            "meta key '{key_label}' has invalid length {} (expected 8 bytes)",
            bytes.len()
        ))
    })?;
    Ok(u64::from_be_bytes(arr))
}

/// Encodes a deduplicated, sorted list of tree names into a compact length-prefixed binary manifest.
pub fn encode_tree_manifest(trees: &[Vec<u8>]) -> Result<Vec<u8>, HardwoodError> {
    let mut sorted: Vec<&[u8]> = Vec::with_capacity(trees.len());
    for name in trees {
        validate_tree_name(name)?;
        sorted.push(name.as_slice());
    }
    sorted.sort_unstable();
    sorted.dedup();

    let count = u32::try_from(sorted.len())
        .map_err(|_| HardwoodError::InvalidArgument("tree manifest exceeds u32::MAX entries".to_owned()))?;
    let total_bytes: usize = 4 + sorted.iter().map(|n| 4 + n.len()).sum::<usize>();
    let mut out = Vec::with_capacity(total_bytes);
    out.extend_from_slice(&count.to_be_bytes());
    for name in sorted {
        let len = u32::try_from(name.len())
            .map_err(|_| HardwoodError::InvalidArgument("tree name exceeds u32::MAX bytes".to_owned()))?;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(name);
    }
    debug_assert_eq!(out.len(), total_bytes, "the manifest size estimate must be exact");
    Ok(out)
}

/// Decodes a binary tree manifest stored under [`META_TREE_MANIFEST`].
pub fn decode_tree_manifest(bytes: &[u8]) -> Result<Vec<Vec<u8>>, HardwoodError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if bytes.len() < 4 {
        return Err(HardwoodError::Corrupted("tree_manifest shorter than 4-byte count".to_owned()));
    }
    let count = u32::from_be_bytes(bytes[0..4].try_into().expect("4 bytes")) as usize;
    let mut pos = 4usize;
    let mut out = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        if bytes.len() - pos < 4 {
            return Err(HardwoodError::Corrupted("tree_manifest truncated at entry length".to_owned()));
        }
        let len = u32::from_be_bytes(bytes[pos..pos + 4].try_into().expect("4 bytes")) as usize;
        pos += 4;
        if len > bytes.len() - pos {
            return Err(HardwoodError::Corrupted("tree_manifest truncated at entry payload".to_owned()));
        }
        let name = bytes[pos..pos + len].to_vec();
        validate_tree_name(&name).map_err(|e| HardwoodError::Corrupted(format!("invalid tree in manifest: {e}")))?;
        out.push(name);
        pos += len;
    }
    if pos != bytes.len() {
        return Err(HardwoodError::Corrupted(format!("tree_manifest has {} trailing bytes", bytes.len() - pos)));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tree_manifest_sizes_only_the_distinct_sorted_names() {
        assert_eq!(encode_tree_manifest(&[]).unwrap(), 0u32.to_be_bytes());

        let trees = [b"notes".to_vec(), b"ab".to_vec(), b"notes".to_vec()];
        let manifest = encode_tree_manifest(&trees).unwrap();
        assert_eq!(manifest, b"\0\0\0\x02\0\0\0\x02ab\0\0\0\x05notes");
        assert_eq!(decode_tree_manifest(&manifest).unwrap(), [b"ab".to_vec(), b"notes".to_vec()]);
    }

    #[test]
    fn preflight_matches_the_pinned_engines_data_and_journal_headers() {
        use std::io::Read;

        let dir = tempfile::tempdir().unwrap();
        let db = hardwood::Db::open(dir.path()).unwrap();
        let (_, commit) = db.write(|tx| tx.put(b"items", b"key", b"value")).unwrap();
        db.wait_durable(commit.seq).unwrap();
        drop(db);

        let mut data = [0; HARDWOOD_HEADER_BYTES];
        std::fs::File::open(dir.path().join("data")).unwrap().read_exact(&mut data).unwrap();
        let HeaderCheck::Valid { db_id, test_no_sync: false } = validate_hardwood_data_header(&data) else {
            panic!("the pinned engine must emit the expected data header");
        };
        let segment = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|f| f.unwrap())
            .find(|f| f.file_name().to_string_lossy().starts_with("journal-"))
            .unwrap();
        let name = segment.file_name().into_string().unwrap();
        let number = u64::from_str_radix(name.strip_prefix("journal-").unwrap(), 16).unwrap();
        let mut journal = [0; HARDWOOD_JOURNAL_HEADER_BYTES];
        std::fs::File::open(segment.path()).unwrap().read_exact(&mut journal).unwrap();
        validate_hardwood_journal_header(&journal, db_id, number, &name).unwrap();

        for version in [HARDWOOD_FORMAT_VERSION - 1, HARDWOOD_FORMAT_VERSION + 1] {
            for header in [&mut data[..], &mut journal[..]] {
                header[8..12].copy_from_slice(&version.to_le_bytes());
                let (bytes, checksum) = header.split_at_mut(header.len() - 4);
                checksum.copy_from_slice(&crc32c_castagnoli(bytes).to_le_bytes());
            }
            assert_eq!(validate_hardwood_data_header(&data), HeaderCheck::WrongFormat(version));
            assert!(matches!(
                validate_hardwood_journal_header(&journal, db_id, number, &name),
                Err(HardwoodError::WrongFormat(_))
            ));
        }
    }

    #[test]
    fn partial_journal_header_matches_zeros_and_exact_prefix_only() {
        let db_id = [0xABu8; 16];
        let seg_num = 7u64;

        // Empty and all-zero prefixes are unmade.
        assert!(is_unmade_or_partial_journal_header(&[], db_id, seg_num));
        assert!(is_unmade_or_partial_journal_header(&[0u8; 12], db_id, seg_num));
        assert!(is_unmade_or_partial_journal_header(&[0u8; HARDWOOD_JOURNAL_HEADER_BYTES], db_id, seg_num));

        // Construct the exact deterministic 44-byte header.
        let mut full = [0u8; HARDWOOD_JOURNAL_HEADER_BYTES];
        full[..8].copy_from_slice(HARDWOOD_JOURNAL_MAGIC);
        full[8..12].copy_from_slice(&HARDWOOD_FORMAT_VERSION.to_le_bytes());
        full[16..32].copy_from_slice(&db_id);
        full[32..40].copy_from_slice(&seg_num.to_le_bytes());
        let crc = crc32c_castagnoli(&full[..40]);
        full[40..44].copy_from_slice(&crc.to_le_bytes());

        // Every strict prefix 1..44 matches; full 44B and >44B do NOT count as partial.
        for len in 1..HARDWOOD_JOURNAL_HEADER_BYTES {
            assert!(is_unmade_or_partial_journal_header(&full[..len], db_id, seg_num), "len={len}");
        }
        assert!(!is_unmade_or_partial_journal_header(&full, db_id, seg_num));
        let mut longer = [0u8; HARDWOOD_JOURNAL_HEADER_BYTES + 1];
        longer[..HARDWOOD_JOURNAL_HEADER_BYTES].copy_from_slice(&full);
        assert!(!is_unmade_or_partial_journal_header(&longer, db_id, seg_num));

        // Corrupt prefix (wrong magic, wrong version, wrong db_id, wrong seg_num) is rejected.
        assert!(!is_unmade_or_partial_journal_header(b"not-a-valid-hardwood-journal", db_id, seg_num));
        let mut bad_ver = full[..12].to_vec();
        bad_ver[8] ^= 1;
        assert!(!is_unmade_or_partial_journal_header(&bad_ver, db_id, seg_num));
        assert!(!is_unmade_or_partial_journal_header(&full[..32], [0xCDu8; 16], seg_num));
        assert!(!is_unmade_or_partial_journal_header(&full[..40], db_id, seg_num + 1));
    }

    #[test]
    fn validate_data_header_classifies_magic_sync_mode_and_truncation() {
        assert_eq!(validate_hardwood_data_header(&[]), HeaderCheck::NotYetMade);
        assert_eq!(validate_hardwood_data_header(&[0u8; HARDWOOD_HEADER_BYTES]), HeaderCheck::NotYetMade);
        assert_eq!(validate_hardwood_data_header(b"bad"), HeaderCheck::NotADatabase);
        assert_eq!(validate_hardwood_data_header(b"not-a-db-header"), HeaderCheck::NotADatabase);
        assert!(matches!(validate_hardwood_data_header(HARDWOOD_DATA_MAGIC), HeaderCheck::Corrupted(_)));
        assert!(matches!(validate_hardwood_data_header(HARDWOOD_TEST_NO_SYNC_MAGIC), HeaderCheck::Corrupted(_)));

        let make_header = |magic: &[u8; 8], version: u32, page_size: u32, db_id: [u8; 16]| {
            let mut buf = [0u8; HARDWOOD_HEADER_BYTES];
            buf[..8].copy_from_slice(magic);
            buf[8..12].copy_from_slice(&version.to_le_bytes());
            buf[12..16].copy_from_slice(&page_size.to_le_bytes());
            buf[16..32].copy_from_slice(&db_id);
            let crc = crc32c_castagnoli(&buf[..32]);
            buf[32..36].copy_from_slice(&crc.to_le_bytes());
            buf
        };

        let id = [0x42u8; 16];
        let normal = make_header(HARDWOOD_DATA_MAGIC, HARDWOOD_FORMAT_VERSION, 4096, id);
        assert_eq!(validate_hardwood_data_header(&normal), HeaderCheck::Valid { db_id: id, test_no_sync: false });

        let nosync = make_header(HARDWOOD_TEST_NO_SYNC_MAGIC, HARDWOOD_FORMAT_VERSION, 4096, id);
        assert_eq!(validate_hardwood_data_header(&nosync), HeaderCheck::Valid { db_id: id, test_no_sync: true });

        let wrong_ver = make_header(HARDWOOD_DATA_MAGIC, HARDWOOD_FORMAT_VERSION + 1, 4096, id);
        assert_eq!(validate_hardwood_data_header(&wrong_ver), HeaderCheck::WrongFormat(HARDWOOD_FORMAT_VERSION + 1));

        let bad_page = make_header(HARDWOOD_DATA_MAGIC, HARDWOOD_FORMAT_VERSION, 1024, id);
        assert!(matches!(validate_hardwood_data_header(&bad_page), HeaderCheck::Corrupted(_)));

        let mut bad_crc = normal;
        bad_crc[35] ^= 0xFF;
        assert!(matches!(validate_hardwood_data_header(&bad_crc), HeaderCheck::Corrupted(_)));
    }
}
