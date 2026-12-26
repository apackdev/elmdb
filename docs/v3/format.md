# The format of an elmdb v3 database

What elmdb writes to disk, at database format **10** on Hardwood format **8**. [Hardwood's own format][hw-format]
describes pages, the journal, checkpoints and recovery. This document describes what elmdb stores in Hardwood's trees and
the few files elmdb adds.

Each section names the function or constant that defines the layout. Where this document and the code differ, the code is
right and this document has a mistake.

1. [Notation](#1-notation)
2. [The directory](#2-the-directory)
3. [Versions and mismatches](#3-versions-and-mismatches)
4. [Trees](#4-trees)
5. [`meta`](#5-meta)
6. [Primary state](#6-primary-state)
7. [Values](#7-values)
8. [Indexes](#8-indexes)
9. [The change feed and cursors](#9-the-change-feed-and-cursors)
10. [What a copy carries](#10-what-a-copy-carries)

[hw-format]: https://github.com/apackdev/hardwood/blob/09977a8ce4cc904d90e2844c8da438832fa29daf/docs/format.md

## 1. Notation

- Sizes are in bytes. **8 BE** is an integer of eight bytes, most significant first. **8 LE** is one with the least
  significant first. Keys use BE so that their order is numeric. Values use LE unless a table says otherwise.
- **f64** and **f32** are IEEE 754 bits, LE.
- Integers are unsigned. **i64** and **i128** are signed, in two's complement.
- **Tag** is the first byte of a key in a tree that holds several kinds of records. Tags are in hexadecimal.
- **zstd** is one zstd frame, compressed at level 1. The uncompressed length is stored before it, and a reader refuses a
  frame that doesn't have that length.
- **Seq** is Hardwood's commit sequence: `(epoch << 32) + place`, in 8 bytes. Elmdb writes only while the epoch is below
  2^21, so that a Seq is exact as a JavaScript number (`MAX_JS_SAFE_EPOCH` in [layout.rs][layout]).

| ID | Size | Holds |
| --- | --- | --- |
| `EntityKey` | 8 | One entity. Counted up from 1 |
| `RelKey` | 8 | One relation edge. Counted up from 1 |
| `TypeId`, `FieldId`, `RelKindId` | 2 | A declared type, a field within its type, a relation |
| `IndexId` | 4 | An index |

The IDs are defined in [ids.rs](../../crates/elmdb-engine/src/ids.rs). The ID of something deleted is not given to anything
else. Only a replacement of the whole content changes the counts: `clear` and `reset` start those of entities and edges anew,
and `replaceWith` takes the source's.

## 2. The directory

| File | What it is |
| --- | --- |
| `data` | Hardwood's pages |
| `journal-<n>` | Hardwood's journal, one file for each segment. `n` is sixteen hexadecimal digits |
| `lock`, `writer`, `sync`, `recovery`, `own-<n>`, `own-<n>.new`, `own-<n>.gone` | Hardwood's coordination between processes. No part of either format |
| `elmdb-staging.lock` | Locked while an index is being rebuilt in chunks, so that no other process drops its unfinished tree. Always empty (`staging_lock_file` in [kv_store/mod.rs](../../crates/elmdb-hardwood/src/kv_store/mod.rs)) |
| `.elmdb-backup` | Marks a finished backup, which a later backup may replace. Opening the directory for writing removes it (`BACKUP_MARKER` in [backup.rs](../../crates/elmdb-hardwood/src/backup.rs)) |

The content of `.elmdb-backup` is the text `elmdb-v2-backup` and a newline. Only the presence of the file counts.

While a backup, a dump or a load runs, its unfinished output is in a sibling of the target: `.elmdb-backup-run-<random>`,
`.elmdb-dump-tmp-<random>` or `.elmdb-load-tmp-<random>`
([fs_publish.rs](../../crates/elmdb/src/fs_publish.rs), [dump.rs](../../crates/elmdb/src/dump.rs)).

Elmdb reads two of Hardwood's headers itself before it opens a directory, to give an exact error
(`validate_hardwood_data_header` and `validate_hardwood_journal_header` in [layout.rs][layout]). Hardwood defines both.

| Header of `data`, 36 bytes | |
| --- | --- |
| 0..8 | `hardwood`, or `hardtest` for a test database that is never synced |
| 8..12 | Format version, LE |
| 12..16 | Page size, LE: a power of two from 4096 to 65536 |
| 16..32 | Database ID, random |
| 32..36 | CRC32C of bytes 0..32, LE |

| Header of `journal-<n>`, 44 bytes | |
| --- | --- |
| 0..8 | `hwjournl` |
| 8..12 | Format version, LE |
| 12..16 | Zero |
| 16..32 | Database ID, the same as in `data` |
| 32..40 | Segment number, LE, the same as in the file's name |
| 40..44 | CRC32C of bytes 0..40, LE |

## 3. Versions and mismatches

There are two versions in a database directory, and a third in a dump file.

| Version | Value | Where it is |
| --- | --- | --- |
| Hardwood format | 8 | The headers of `data` and of each journal segment (`HARDWOOD_FORMAT_VERSION`) |
| Database format | 10 | `format_version` in [`meta`](#5-meta) (`DB_FORMAT_VERSION` in [commit/mod.rs][commit]) |
| Dump format | 4 | The dump file (`DUMP_FORMAT_VERSION` in [dump.rs](../../crates/elmdb/src/dump.rs)) |

Elmdb opens a database only if both versions are the ones it was built with. It has no code that converts another version.
[Moving data to v3](api-decisions.md#moving-data-to-v3) describes the way over a dump or an export.

| What is found | Error |
| --- | --- |
| No `data` and no `data.mdb`, opened read-only or as an existing database | `NO_DATABASE` |
| `data.mdb`, and `data` is absent, empty or not Hardwood's: a v2 database | `WRONG_FORMAT` |
| `data` starts with other bytes than Hardwood's | `NOT_A_DATABASE` |
| `data` or a journal segment has another Hardwood version | `WRONG_FORMAT` |
| A header is cut short, or its checksum, page size, database ID or segment number is wrong | `CORRUPTED` |
| No trees, opened read-only or as an existing database | `NO_DATABASE` |
| Trees, but no `meta` tree: another program's Hardwood database | `CORRUPTED` |
| `format_magic` or `format_version` is missing, or the magic is another | `CORRUPTED` |
| `format_version` is not 10 | `WRONG_FORMAT` |
| One of the eight trees that every database has is missing | `CORRUPTED` |

An empty or all-zero `data` is a creation that was cut short. Opening for writing finishes it, and opening read-only gives
`NOT_A_DATABASE`. The newest journal segment may be unfinished in the same way. The checks are `preflight_open_dir` in
[store.rs](../../crates/elmdb-hardwood/src/store.rs), then `open_existing_db_ro` and `validate_meta_format` in
[open.rs][open]. A directory given to `replaceWith` must have the same magic and version
([db/replace.rs](../../crates/elmdb/src/db/replace.rs)).

Two kinds of index have a stamp of their own, because their layout can go stale while the database format stays the same:
[order indexes](#84-order) and [rank indexes](#87-rank).

## 4. Trees

A tree is an ordered map from byte strings to byte strings.

| Tree | Holds | Key |
| --- | --- | --- |
| `meta` | Versions, the schema, counters, cursors | Text |
| `ext_id` | External ID to entity | Text |
| `entities` | Rows | 8 BE |
| `blobs` | Large fields | 10 bytes |
| `relations` | Relation edges | 8 BE |
| `embeddings` | Exact vectors | 16 bytes |
| `sequences` | ID counters and named counters | Tagged |
| `adj` | Adjacency, reverse references, type membership | Tagged |
| `feed` | Changes, for projections that catch up | 10 bytes and text |
| `idx/<index id>/<generation>` | One index. Both numbers are decimal | Tagged |

The first eight are created with the database (`SYSTEM_SUBDB_SPECS` in [open.rs][open]). The storage adapter creates `feed`
with the first change that it records. `index_tree_name` in [catalog.rs][catalog] names an index's tree.

`entities` and `relations` have integer keys. The storage traits take such a key in the byte order of the machine, and the
adapter stores it as 8 BE (`encode_int_key_be` in [kv.rs](../../crates/elmdb-hardwood/src/kv.rs)).

A tree's name has at most 1024 bytes, and a key at most 960 KiB (`MAX_TREE_NAME_BYTES`, `MAX_KEY_BYTES`). Names that begin
with a zero byte are Hardwood's, such as `\0cursors`. Elmdb can't create one (`validate_tree_name` in [layout.rs][layout]).

`PRIMARY_TREES` in [layout.rs][layout] also has the names `catalog`, `adj_out`, `adj_in`, `adj_by_kind`, `ref_in`,
`type_list` and `counters`. They are reserved, and nothing writes them.

**Rebuilding an index.** A rebuild fills a tree with the next generation while searches use the old one. One commit then
changes `tree_gen` in the schema and drops the old tree (`swap_index_tree` and `swap_index_tree_chunked` in
[schema_ops.rs](../../crates/elmdb-engine/src/commit/schema_ops.rs)). A rebuild in several commits lists its tree in
`staging_trees`. If it is cut short, the next open for writing drops that tree (`reclaim_staging_trees`).

## 5. `meta`

| Key | Value | Written |
| --- | --- | --- |
| `format_magic` | `ELMDBV2` and a zero byte | At creation |
| `format_version` | 4 LE: 10 | At creation |
| `dataset_id` | 16 random bytes. Absent means all zero | At creation |
| `schema` | [JSON](#51-the-schema) | With each schema change and each rebuild of an index |
| `schema_epoch` | 8 LE. It replaces `epoch` of the JSON when the schema is read | With `schema` |
| `commit_seq` | 8 LE: the Seq of the last commit that wrote this key | With each commit of a transaction, a counter or `schema`. Other index maintenance leaves it alone, and so do embeddings written outside a transaction |
| `maint_seq` | 8 LE: rises with each commit that writes an index. Absent means 0 | With each such commit (`bump_maint_seq`) |
| `idx_state:` and the `IndexId`, 4 BE | [State of an index](#81-the-state-of-an-index) | By a build or a drain |
| `staging_trees` | JSON list of the names of unfinished trees. Absent when there are none | By a rebuild in chunks |
| `staging_attempt` | 8 BE: the number of the last rebuild in chunks. An older one that finds another number stops | By a rebuild in chunks |
| `tree_manifest` | The names of the index trees | When such a tree is created or dropped |
| `replacement_epoch` | 8 BE: how often the content was replaced as a whole. Absent means 0 | By a replacement, `clear` or `reset` |
| `cursor_epoch` | 8 BE, random: the generation that page cursors belong to. Absent means `replacement_epoch` | By a replacement, `clear` or `reset` |
| `hook_catalog` | JSON of `HookCatalog`: which type each name stood for before the replacement, for hooks that were bound to it. Read only if `replacement_epoch` is not 0 | By a replacement |
| `feed_deleted_through` | Seq, 8 BE: the newest commit whose feed entries were deleted | When the feed is pruned, and by a replacement, `clear`, `reset`, a backup or a load |
| `cursor_env/` and a name | [A projection's cursor](#92-cursors) | With each move of the cursor |
| `cursor_rev_hwm` | 8 BE: the highest revision that any cursor has had | With each move of a cursor |

The keys are constants in [commit/mod.rs][commit], [layout.rs][layout], [cursors.rs](../../crates/elmdb-hardwood/src/cursors.rs)
and [hook_catalog.rs](../../crates/elmdb-storage/src/hook_catalog.rs). `finish_open_under_write_lock` in [open.rs][open]
writes those of a new database.

`tree_manifest` has a count of 4 BE, then for each name in sorted order a length of 4 BE and the name's bytes
(`encode_tree_manifest` in [layout.rs][layout]). The key is absent when the list would be empty.

`layout.rs` has one more key, `v3_format_version`. A copy keeps it, and nothing writes it.

### 5.1 The schema

`schema` is the JSON of `CompiledSchema` in [catalog.rs][catalog].

| Field | Holds |
| --- | --- |
| `epoch` | Rises with each change of the schema |
| `next_type_id`, `next_rel_kind_id`, `next_index_id` | The next ID to give |
| `types` | `TypeDef`: `id`, `name`, `archived`, `additional_fields`, `may_hold_extras`, `short_code`, `change_order`, `declared_by`, `next_field_id`, `fields` |
| `types[].fields` | `FieldDef`: `id`, `name`, `kind`, `optional`, `nullable`, `archived` |
| `relations` | `RelKindDef`: `id`, `name`, `archived`, `cardinality`, `acyclic`, `weighted`, `endpoints`, `declared_by` |
| `indexes` | `IndexDef`: `id`, `name`, `type_id`, `tree_gen`, `kind` |
| `retained_vectors` | `IndexDef` of dropped vector indexes whose embeddings are kept. Absent when there are none |

Rows, edges and indexes name types, fields and relations by ID alone. So a rename changes this JSON and no row, unless a type
is renamed with `rewriteIds`, which also changes external IDs. An archived type, field or relation keeps its ID.

The kinds of an index (`IndexKind`):

| Kind | Settings |
| --- | --- |
| `Value` | `fields`, `unique`, `store_ext_id`, `include`, `preview_field` |
| `Order` | `field`, `locale`, `store_ext_id` |
| `Text` | `fields`, each with a weight |
| `Trigram` | `fields` |
| `Vector` | `fields`, `dims`, `quantization` |
| `Rank` | `relations`, `weighted` |

## 6. Primary state

Every index can be rebuilt from what this section describes.

### 6.1 `ext_id`

The key is the external ID, 1 to 256 bytes of UTF-8. The value is the `EntityKey`, 8 LE.

### 6.2 `entities`

The value is a `PackedRow`, written by `encode_row` in [row.rs][row]. It has a header, the external ID and a payload.

| Header, 40 bytes | |
| --- | --- |
| 0..2 | `TypeId`, LE |
| 2..4 | Flags, LE |
| 4..6 | Number of declared fields, LE. Fields in `blobs` count too |
| 6..8 | Length of the external ID, LE |
| 8..16 | Seq of the commit that last changed the row, LE |
| 16..24 | When the entity was created, i64 LE, milliseconds since 1970 |
| 24..32 | When it was last changed, i64 LE |
| 32..40 | When it was trashed, i64 LE. 0 if it isn't in the trash |

| Flag | Meaning |
| --- | --- |
| `0x01` | The entity is in the trash |
| `0x04` | At least one field, or the undeclared fields, are in `blobs` |
| `0x08` | The row has undeclared fields |
| `0x10` | They are in `blobs`. Needs `0x04` and `0x08` |
| `0x20` | They are in the row and compressed. Needs `0x08`, and excludes `0x10` |

A row with any other flag, or with an impossible combination, is `CORRUPTED`.

The payload follows the external ID:

1. **The directory**: 8 bytes for each declared field, in ascending order of `FieldId`.

   | | |
   | --- | --- |
   | 0..2 | `FieldId`, LE |
   | 2..3 | Zero |
   | 3..4 | Flags: `0` in the row, `0x01` in `blobs`, `0x02` in the row and compressed |
   | 4..8 | LE. In the row: where the value starts, counted from the start of the payload. In `blobs`: the uncompressed length |

2. **The undeclared fields**, if there are any and they are in the row: their stored length, 4 LE, then the bytes. If they
   are compressed the bytes are the uncompressed length, 4 LE, and a zstd frame.
3. **The values** of the fields in the row, in the order of the directory. A value is a [canonical value](#7-values). A
   compressed one is the uncompressed length, 4 LE, the compressed length, 4 LE, and a zstd frame.

The undeclared fields are a count, 4 LE, then for each field in the order of its name: the length of the name, 4 LE, the
name and a canonical value (`encode_extra_map`).

Which form a field gets:

| Constant | Value | Rule |
| --- | --- | --- |
| `INLINE_BLOB_THRESHOLD` | 4096 | A longer value goes to `blobs`. The undeclared fields count as one value |
| `MAX_INLINE_ROW_BYTES` | 16384 | If the values in the row are longer in total, before compression, the largest declared fields go to `blobs` until they fit |
| `FIELD_ZSTD_THRESHOLD` | 256 | From this length a value in the row is compressed, if that makes it smaller |
| `MAX_DECOMPRESSED_BYTES` | 64 MiB | The longest value |

### 6.3 `blobs`

The key is the `EntityKey`, 8 BE, and the `FieldId`, 2 BE (`blob_key` in [row.rs][row]). Field 0 holds the undeclared fields,
since declared fields start at 1.

The value is `00` and the bytes, or `01`, the uncompressed length, 4 LE, and a zstd frame (`compress_blob`). The compressed
form is used when it is shorter. A read of a row leaves these records alone until it needs the field.

### 6.4 `relations`

The key is the `RelKey`. The value is `PackedEdge` in [row.rs][row]:

| | |
| --- | --- |
| 0..2 | `RelKindId`, LE |
| 2..10 | `EntityKey` of the source, LE |
| 10..18 | `EntityKey` of the target, LE |
| 18..26 | Weight, f64. Finite, and never negative zero |
| 26..34 | When the edge was created, i64 LE, milliseconds since 1970 |
| 34..35 | `0`: the record ends here. `1`: the edge's `info` follows |
| 35.. | `info`, a canonical value |

### 6.5 `adj`

These records follow from `entities` and `relations`, and are written in the same commit.

| Tag | Key after the tag | Value |
| --- | --- | --- |
| `01` outgoing | Source 8 BE, `RelKindId` 2 BE, `RelKey` 8 BE | Target 8 BE, weight f64 LE |
| `02` incoming | Target 8 BE, `RelKindId` 2 BE, `RelKey` 8 BE | Source 8 BE, weight f64 LE |
| `03` by relation | `RelKindId` 2 BE, `RelKey` 8 BE | Empty |
| `04` referrers | Referenced entity 8 BE, referring entity 8 BE, `FieldId` 2 BE | Empty |
| `05` live entities of a type | `TypeId` 2 BE, `EntityKey` 8 BE | Empty |
| `06` trashed entities of a type | `TypeId` 2 BE, `EntityKey` 8 BE | Empty |

The tags are in [commit/mod.rs][commit]. The keys come from `adj_key`, `adj_by_kind_key` and `ref_in_key` in
[refs.rs](../../crates/elmdb-engine/src/commit/refs.rs) and from `type_membership_key` in
[ops.rs](../../crates/elmdb-engine/src/commit/ops.rs).

A reference in a list has a referrer record too, one for each referring field and referenced entity. Trash and restore move
an entity between `05` and `06`. [Trash and relation storage](trash-in-key.md) gives the reasons.

### 6.6 `embeddings`

The key is the `IndexId`, 4 BE, the `EntityKey`, 8 BE, and the number of the chunk, 4 BE. The value is the vector's
generation, 8 LE, the number of dimensions, 4 LE, and each component as f32 (`primary_emb_key` and `encode_primary_emb` in
[hnsw/codec.rs][hnsw]).

An entity in the trash keeps its embeddings if its source fields don't change. So do the vectors of a dropped index, under
its old `IndexId`, as long as `retained_vectors` lists it.

### 6.7 `sequences`

| Key | Value, 8 LE |
| --- | --- |
| `01` and `entity` | The last `EntityKey` given |
| `01` and `rel` | The last `RelKey` given |
| `02` and a name of at most 128 bytes, without a zero byte | A named counter |
| `03` and a `TypeId`, 2 BE | The last number used in a generated external ID, `<type name>-<number>` |

The prefixes are in [commit/mod.rs][commit].

## 7. Values

`encode_value` in [value.rs](../../crates/elmdb-wire/src/value.rs) writes a canonical value: a tag, then its content.

| Tag | Type | Content |
| --- | --- | --- |
| 0 | Null | None |
| 1, 2 | False, true | None |
| 3 | Integer | i64 LE |
| 4 | Float | f64. Finite, and never negative zero |
| 5 | Timestamp | Milliseconds since 1970, i64 LE, and nanoseconds within the millisecond, 4 LE |
| 6 | Reference | `EntityKey`, 8 LE |
| 7 | Dangling reference | Length 4 LE, external ID |
| 8 | String | Length 4 LE, UTF-8 |
| 9 | Bytes | Length 4 LE, bytes |
| 10 | Array | Length 4 LE of all that follows, count 4 LE, values |
| 11 | Object | Length 4 LE of all that follows, count 4 LE, then for each entry the key's length 4 LE, the key and a value |

The keys of an object are sorted and distinct. Values nest to a depth of at most 64.

**Numeric keys.** An index orders integers and floats together, by a key of 10 bytes (`encode_numeric_index_key`). The first 8
are the nearest f64, BE, with its sign bit flipped, or with all bits flipped if it is negative. The last 2 are what
an integer differs from that f64, BE, plus `0x8000`. So 5 and 5.0 have the same key, and integers beyond 2^53 stay distinct.

## 8. Indexes

Each index has one tree. An index holds only live entities: an entity that goes to the trash leaves all of them.

### 8.1 The state of an index

The value of `idx_state:` in `meta` is the JSON of `BuildState` in [state.rs](../../crates/elmdb-projections/src/state.rs):

| JSON | Meaning |
| --- | --- |
| Absent, or `"Ready"` | The index can be read |
| `{"Building":{"built_up_to":…,"high_water":…}}` | A build has reached the first `EntityKey` and ends at the second. Commits keep the entities outside this range current |
| `{"Rebuilding":{"built_up_to":…,"high_water":…}}` | The index has to be rebuilt. Commits leave it alone |
| `{"Degraded":{"code":…,"message":…}}` | The build failed repeatedly and is paused |
| `{"Failed":{"code":…,"message":…}}` | The data doesn't allow the index, such as duplicates in a unique one |
| `"RankCellsV3Ready"` | Ready. Only for a rank index, which has [score cells](#87-rank) |

### 8.2 Value and unique

`value/codec.rs` and `value/maintain.rs` in [`elmdb-projections`](../../crates/elmdb-projections/src/value/mod.rs).

| Tag | Key after the tag | Value |
| --- | --- | --- |
| `01` | One part for each field, `EntityKey` 8 BE | Empty, the external ID if `store_ext_id` is set, or a [covering value](#83-covering) |
| `06` | SHA-256 of all fields, 32 bytes, `EntityKey` 8 BE | Empty |

There is one `01` record for each live entity. A missing field counts as null. A list is one value, so an index has no record
for each element.

A part starts with a byte that says its type, and orders by type first:

| Byte | Type | Content |
| --- | --- | --- |
| `00` | Null | None |
| `01` | Boolean | `00` or `01` |
| `02` | Number | [Numeric key](#7-values), 10 bytes |
| `03` | Timestamp | Milliseconds with the sign bit flipped, 8 BE, and nanoseconds, 4 BE |
| `04` | Reference | `EntityKey`, 8 BE |
| `05`, `06`, `07` | String, dangling reference, bytes | Text form |
| `08` | Array | Text form of its elements. Each is `01` and the element. `00` ends the list |
| `09` | Object | Text form of its entries. Each is `01`, the key and the value. `00` ends the list |

**Text form** is at most the first 240 bytes (`MAX_VALUE_PART_BYTES`). In them `00` becomes `00 FF`. `00 00` ends a whole
value, and `00 01` one that was cut. No further fields follow a part that was cut, so records with the same start are ordered
by `EntityKey`. Where a part was cut, a reader compares the rows.

**Uniqueness.** Two entities conflict if they have the same parts and nothing was cut. If something was cut, the `06` record
decides: it has the hash of the whole values, and only an entity of a unique index whose parts were cut has one. A match of
the hashes is confirmed on the rows. A null in any field exempts the entity (`check_and_insert_unique_hash`).

### 8.3 Covering

An index with `include` stores fields with each `01` record, so that a list can be shown without reading rows. It always has
`store_ext_id` set. The value has at most 900 bytes (`encode_covering_value` and `COVERING_INLINE_LIMIT` in
[covering.rs](../../crates/elmdb-projections/src/value/covering.rs)):

| Size | |
| --- | --- |
| 1 | Flags |
| 2 LE | Length of the external ID |
| | The external ID |
| 2 LE | Number of included fields |
| | For each field, in the order of `include`, its state |

| Flag | Meaning |
| --- | --- |
| `0x01` | Always set: the first version of this value |
| `0x02` | At least one field is not here, and has to be read from the row |
| `0x04` | The row has undeclared fields |
| `0x08` | The preview is shorter than `preview_field` allows |

| State | Then |
| --- | --- |
| `00` | Nothing: the row doesn't have the field |
| `01` | The canonical value |
| `02` | Nothing: the field has to be read from the row |
| `03` | Length 2 LE and the start of the string, as UTF-8. The whole has to be read from the row |

A field that can't fit by itself is left out at once. If the rest is still too long, the preview field goes first, provided
that it is longer than its preview. Then the largest fields go.

### 8.4 Order

[order.rs](../../crates/elmdb-projections/src/order.rs) orders strings as a locale does.

| Tag | Key after the tag | Value |
| --- | --- | --- |
| `00` | None | The stamp, 32 bytes |
| `01` | Text form of the sort key, `00` or `01` for whole or cut, `EntityKey` 8 BE | Empty, or the external ID if `store_ext_id` is set |
| `02` | `EntityKey` 8 BE: the field is missing, null or no string | The same |

The sort key is what ICU's collator gives, at most 240 bytes. In it `00` becomes `00 FF`, and `00 00` ends it.

The stamp is a SHA-256 over the name of the collator's version, the locale, the version of this layout, the limit of 240 and
the sort keys of 24 test strings (`compute_stamp`). So it changes when the collator would order differently. An index whose
stamp differs is not read. Opening for writing marks it `Rebuilding`, and index maintenance rebuilds it. An index with no
records, of a type with no entities, only gets the new stamp (`mark_mismatched_order_indexes_rebuilding` in
[registry.rs](../../crates/elmdb-projections/src/registry.rs)).

### 8.5 Text

[text/codec.rs](../../crates/elmdb-projections/src/text/codec.rs). A bucket is 128 entities: `EntityKey >> 7`. The offset in it
is the low 7 bits. A varint has 7 bits in each byte, the lowest first, and the high bit set in all but the last.

| Tag | Key after the tag | Value |
| --- | --- | --- |
| `00` | None | Number of documents 8 LE, total weighted length 8 LE, number of fields 2 LE, and the total length of each field 8 LE. Absent when there are no documents |
| `01` | Term | Number of documents 4 LE, highest weighted frequency 4 LE |
| `02` | Term, `00`, bucket 8 BE | Postings |
| `03` | `EntityKey` 8 BE | The document's terms |
| `04` | Bucket 8 BE | The documents' weighted lengths |
| `05` | Term, `00`, bucket 8 BE | Positions |

**Postings** (`PostingBlock`): highest weighted frequency 4 LE, highest offset, number of postings, first offset, bits for each
delta, bits for each frequency, one byte each. Then the differences between offsets, without the first, and then the weighted
frequencies. Both lists are packed in as many bits as the header says, lowest bit first, and each fills whole bytes.

**The document's terms** (`StoredDoc`): `00` and the content, or `01`, the uncompressed length, 4 LE, and a zstd frame. The
second form is for a content of 128 bytes or more that gets smaller. In the content each number is a varint: weighted length,
number of fields, length of each field, number of terms. Then for each term in sorted order: its length, its bytes, its
weighted frequency, the number of fields it is in, and for each of these fields one byte for its place in the index's list of
fields, and the positions.

**Weighted lengths** (`encode_length_block`): number of documents, bits for each length, one byte each. Then each offset, one
byte, and the packed lengths.

**Positions** (`PosBlock`): number of documents, 1 byte. For each document its offset, 1 byte, and where its content starts after
this list, 4 LE. The content is the number of fields as a varint, and for each field one byte for its place and the positions.

A list of positions is a count, then for each position a varint: twice the distance from the one before, plus 1 if the term
covers more than one word there. In that case a varint with the number of words follows.

Words come from charabia. A term longer than 128 bytes is not indexed. Elements of a list are 64 positions apart. The crates
whose output is stored are required at exact versions, which `cargo xtask check-exact` holds.

### 8.6 Trigram

[trigram.rs](../../crates/elmdb-projections/src/trigram.rs). A trigram is three characters after case folding, as UTF-8.

| Tag | Key after the tag | Value |
| --- | --- | --- |
| `01` | Trigram, `00`, `EntityKey >> 16` 8 BE | The low 16 bits of the entities, as a serialized Roaring bitmap |
| `02` | Trigram | Number of entities, 4 LE |
| `03` | `EntityKey` 8 BE | The entity's trigrams: count 4 LE, then for each in sorted order its length, 1 byte, and its bytes |
| `04` | `EntityKey` 8 BE | Empty. The entity has more than 16384 trigrams, and only the first 16384 are here |

The entities with a `04` record are candidates of every search, which then checks their rows.

### 8.7 Rank

[rank/codec.rs](../../crates/elmdb-projections/src/rank/codec.rs) stores PageRank scores and what is left to settle.

| Tag | Key after the tag | Value |
| --- | --- | --- |
| `00` | None | Settings and totals |
| `01` | `EntityKey` 8 BE | Score f64, residual f64, sum of outgoing weights f64 |
| `02` | Indexed score, 8 bytes, `EntityKey` 8 BE | Empty |
| `03` | Bucket of the residual, 2 bytes, `EntityKey` 8 BE | Empty. Only if the residual's size is above epsilon |

Settings and totals:

| | |
| --- | --- |
| 0..8 | Damping, f64 |
| 8..16 | Epsilon, f64 |
| 16..24 | Number of entities, LE |
| 24..40 | Error balance, i128 LE, in units of 2^-48 |
| 40..41 | Layout: `3`, or `4` if no drain has settled any score yet |
| 41..49 | 64 bits, LE. A bit is set if a cell that maps to it has a score that differs from its indexed one |
| 49.. | For each set bit, from the lowest: how many such scores there are, 8 LE |

**Cells.** A score that changes a little keeps its `02` key: the key holds the score that the entity had when it entered its
cell. A cell is the range of scores that are the same when rounded to 9 bits after the leading one
([cells.rs](../../crates/elmdb-projections/src/rank/cells.rs)). Of the f64 so rounded, bits 43 to 48, all flipped, are the number of
the cell's bit in the settings. A node whose score differs from its indexed one has 32 bytes, and ends with the indexed score,
f64. A node whose sum of weights is not exact has 40 bytes: the indexed score and a bound of the error, both f64.

The score in a key is an f64 made sortable as in a [numeric key](#7-values), then with all bits flipped, BE. So the highest score
comes first. The bucket is the 16 bits after the sign of the residual, all flipped, BE. So the largest comes first
(`inv_sortable_f64`, `inv_dirty_bucket`).

**Older layouts** have settings of 24, 40 or 41 bytes, the last with layout byte `1`. They have no cells, and those of 24 and
40 bytes have no bucket in the `03` key. They are read and kept as they are until the index is rebuilt. Layout byte `2` is refused
with `CORRUPTED`. [Rank index compatibility](seam.md#51-pagerank-convergence-and-compatibility) has the details.

### 8.8 Vector

[hnsw/codec.rs][hnsw] stores an HNSW graph over the vectors in [`embeddings`](#66-embeddings). A tree has room for two graphs,
so that a compaction can fill one while searches use the other. The top bit of a node's ID says which graph it is in.
`FFFFFFFF` is no node.

Of the two nodes in an `03` record, only the one in a graph that has the vector counts. The other can be left over from a graph
that a compaction deleted. A vector with an `02` record is in no graph and has `FFFFFFFF` twice.

| Tag | Key after the tag | Value |
| --- | --- | --- |
| `00` | None | Settings, 120 bytes |
| `01` | Node 4 BE | A node |
| `02` | `EntityKey` 8 BE, chunk 4 BE | `01` and the vector's generation, 8 LE. The vector is not in the graph yet |
| `03` | `EntityKey` 8 BE, chunk 4 BE | Its node in graph 0, 4 LE, in graph 1, 4 LE, and the generation, 8 LE |
| `04` | Graph, 1 byte, and the first 16 bytes of the SHA-256 of a stored vector | The node with that vector, 4 LE |
| `05` | Node 4 BE | Number of live vectors that share the node, 4 LE |
| `05` | Node 4 BE, `EntityKey` 8 BE, chunk 4 BE | The generation of one of them, 8 LE |

Settings (`HnswMeta`):

| | |
| --- | --- |
| 0..4 | Dimensions, LE |
| 4..5 | Quantization: `1` SQ8, `2` F16, `3` F32, `4` SQ4 |
| 5..13 | Seed of the levels, LE |
| 13..21 | The next generation, LE |
| 21..29 | Number of `02` records, LE |
| 29..62 | The graph in use |
| 62..63 | Compaction: `0` none, `1` nothing copied yet, `2` copying, `3` deleting the old graph |
| 63..96 | The graph being filled. This and what follows is zero unless compaction is `1` or `2` |
| 96..108 | The last vector copied: `EntityKey` 8 LE, chunk 4 LE |
| 108..120 | The last vector to copy, in the same form |

A graph is 33 bytes: next node 4 LE, entry point 4 LE, highest level 1, live nodes 8 LE, dead nodes 8 LE and live vectors 8 LE.

A node (`PackedHnswNode`) is `EntityKey` 8 LE, chunk 4 LE, generation 8 LE, level 1, shared 1 (`0` or `1`), parent 4 LE,
number of children 1, the stored vector, and the number of layers 1. Then for each layer the number of neighbors, 2 LE, and
each neighbor, 4 LE.

Distances are cosine, so a stored vector is scaled to length 1 (`QuantVec::encode` in
[quant.rs](../../crates/elmdb-vec/src/quant.rs)):

| Quantization | Bytes |
| --- | --- |
| SQ8 | `1`, minimum f32, step f32, dimensions 4 LE, one byte for each component |
| SQ4 | `4`, the same three, half a byte for each component. The first of two is in the low half |
| F16 | `2`, dimensions 4 LE, 2 LE for each component |
| F32 | `3`, dimensions 4 LE, f32 for each component |

## 9. The change feed and cursors

### 9.1 `feed`

[feed.rs](../../crates/elmdb-hardwood/src/feed.rs) has one record for each entity that a commit changed, written in that commit.

| Key | Value |
| --- | --- |
| Seq 8 BE, `TypeId` 2 BE, external ID | `01` if the entity was destroyed, else `02` |

A new, changed or removed edge records the entities at both of its ends, unless they were destroyed. Records are deleted
once every cursor is past them, and once Hardwood's journal no longer reaches back to their commit, cursor or not. While there
is no cursor, about the newest 65,536 are kept (`prune_feed_below_tx`, `prune_unretained_feed_maint`). `feed_deleted_through` in
`meta` says how far this has come. A reader that is behind that point has to start over.

### 9.2 Cursors

`cursor_env/<name>` in `meta` has the state of a named projection. The name has 1 to 256 bytes, without a zero byte
(`encode_envelope` in [cursors.rs](../../crates/elmdb-hardwood/src/cursors.rs)):

| Size | |
| --- | --- |
| 1 | Version of this record: `1` |
| 1 | Flags: `0x01` a key follows, `0x02` a pass, `0x04` a pin |
| 8 LE | Revision. Rises with each move |
| 4 LE | Version that the projection gave |
| 8 BE | Position: the Seq up to which it has processed changes |
| 4 LE and text | If `0x01`: where it stopped within a commit, as `<TypeId, 4 hexadecimal digits>@<Seq, 16 hexadecimal digits>:<external ID>`. The Seq is that of the snapshot in which it read. Older versions wrote no `@` and Seq |
| 8 BE | If `0x02`: Seq at which its full pass started |
| 8 BE | If `0x04`: the Seq that Hardwood's own cursor of this name has |

Hardwood keeps the journal back to its cursors, in its tree `\0cursors`. That cursor is at the pass while there is one,
and otherwise at the position. `cursor_rev_hwm` keeps revisions rising after a cursor is deleted.

## 10. What a copy carries

A backup copies the trees of a database into a new one. `replaceWith` copies them over the content of an open one, and `clear`
or `reset` empties an open one. None keeps `feed` or an unfinished index tree. The rest differs
([replace.rs](../../crates/elmdb-hardwood/src/replace.rs), [db/replace.rs](../../crates/elmdb/src/db/replace.rs)):

| | Backup | `replaceWith` | `clear`, `reset` |
| --- | --- | --- | --- |
| Entities, relations, indexes | Copied | From the source | None |
| `format_magic`, `format_version`, `dataset_id` | Copied | From the source | Kept |
| `schema` | Copied | From the source | Kept |
| `replacement_epoch` | 0 | One more than before | One more than before |
| `cursor_epoch` | Kept | New | New |
| `commit_seq`, `feed_deleted_through` | The backup's own commit | The replacing commit | The replacing commit |
| `schema_epoch` | The same | The same | Kept |
| `maint_seq` | The same | The same | Absent |
| Cursors | None | None | None |

`clear` drops the state of each index too. Absent counts as ready, and order indexes get their stamp again.

A dump is JSON and has none of these layouts. A load keeps each `EntityKey` and `RelKey`, compiles the schema anew and builds
each index. It restores a cursor only if that cursor had caught up when the dump was made.

[catalog]: ../../crates/elmdb-engine/src/catalog.rs
[commit]: ../../crates/elmdb-engine/src/commit/mod.rs
[hnsw]: ../../crates/elmdb-vec/src/hnsw/codec.rs
[layout]: ../../crates/elmdb-hardwood/src/layout.rs
[open]: ../../crates/elmdb-engine/src/commit/open.rs
[row]: ../../crates/elmdb-engine/src/row.rs
