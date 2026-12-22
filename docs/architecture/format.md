# Format

> [!WARNING]
> **Historical v1 reference — superseded by [`v2-design.md`](v2-design.md).**
> Retained at this path to preserve historical cross-links from `docs/archive/` and `docs/roadmap/`. Consult [`v2-design.md`](v2-design.md) for the current elmdb v2 storage format and wire encoding.

How a database lays out its data, and how a layout changes. Built: `crates/elmdb/src/format/`, `crates/elmdb/src/store/`.

## Keys

One LMDB database per environment holds every key, in an order-preserving binary encoding of tuples of
null, booleans, numbers (each as a float64), strings and bytes, defined in `format/key.rs`. Every prefix is declared in
one table there (`format/mod.rs`), marked primary, derived or meta; the table below starts from apack's format 4
layout, with the prefixes split by kind.

| Prefix | Holds | Kind |
|---|---|---|
| `p/v` id field | an attribute's value | primary |
| `p/i` id | that the entity exists: its place, whether it is trashed, and the sequence of the commit that last wrote it (its type is in its id) | primary |
| `p/r` relation | a relation's row: its kind, ends, info, sequence, and its weight when it isn't 1 | primary |
| `p/s` key | a numbering sequence | primary |
| `p/q` type index id chunk | an embedding: its model, its chunk's hash, its f32 values | primary |
| `m/` name | the format (`format`), the kind (`kind`), the schema and its hash (`schema`, `schemaHash`), the last commit's sequence (`sequence`), how many times every row has been replaced (`epoch`), the sequence a type's change order starts from (`changeOrder:<type>`), and how far tombstones are trimmed and each type's newest destroy (`destroyedFloor`, `destroyed:<type>`) | meta |
| `d/e`, `d/t` type seq | a type's live and trashed entities, in creation order | derived |
| `d/c` type | a type's count | derived |
| `d/h` type changed place | a type's entities in the order of the commits that last wrote them, for a type whose schema sets `changeOrder` | derived |
| `d/rc` kind | a relation kind's count | derived |
| `d/f` type field | that a type's entities have held the field: put by its first write, kept when its last value goes, pruned only by a rebuild | derived |
| `d/xb` type index | that a type's index (value, text, trigram or vector) is built; a plan reads only a built one | derived |
| `d/xbr` type index | the place a build of the index has reached, as a msgpack number, while the index is unbuilt: written by each chunk of the build but the last, and read by the next. It is deleted by whatever says whether the index is built or replaces its entries: the build's last chunk, a rebuild, a rename, a replacement of every row, and the index's removal. A build that finds none begins at the type's first entity. `check()` doesn't compare it | derived |
| `d/x` type index values | a value index: the places of the entities holding the values, each as its distance from the one before, when they are no more than 256; that they are in blocks, when more. A place is an entity's through `d/e` or `d/t` | derived |
| `d/xp` type index values start | a block of the places of the entities holding values more than 256 hold: those of a range of places that starts at `start`, the largest range of a power of two places starting at a multiple of its size that holds no more than 256, as a text index's `d/fb` has them, with no counts | derived |
| `d/xw` type index values | the places, held as `d/x` holds them, of the entities of the type without a value in a value index's last field, which is missing or null, under what its fields before that one hold: none for an index on one field, and for one on several each a value an equality can ask for, once for each tuple of them when lists are among them | derived |
| `d/xwp` type index values start | a block of those places, as `d/xp` is of a value's | derived |
| `d/xu` type index values | the places, held as `d/x` holds them, of the entities of the type the index doesn't order, under what its fields before the last hold as `d/xw` has them: its last field holds a list or a value the index can't file but a long string, or the index is unique and a field before the last holds a list | derived |
| `d/xup` type index values start | a block of those places, as `d/xp` is of a value's | derived |
| `d/xl` type index values | the places, held as `d/x` holds them, of the entities of the type whose last field in the index is a long string, one of more than 256 bytes, which the index has no entry for, under what its fields before the last hold as `d/xw` has them | derived |
| `d/xlp` type index values start | a block of those places, as `d/xp` is of a value's | derived |
| `d/xo` type index build values sortkey cut string | nothing: that the value index has an entry for the string under these values, filed where the schema's collation orders it (`../archive/roadmap/string-order.md`). `build` is the sequence of the commit that began the keys' build; `sortkey` is the collator's sort key of the string, its first bytes when the key hasn't room for them all, and `cut` says which. The room is what a key's 511 bytes leave after what comes before the sort key, its tag and end, `cut`, and the 258 bytes the longest string an entry holds takes with no zero byte in it: one room for every string under the values, and no order is kept under names and values that leave a key no room at all. What is under a build is its stamp's to lay out, and this is layout 1 (`LAYOUT`, `engine/order.rs`), one of the things a stamp is a hash of, with the collation, the collator's crates at their versions and the sort keys it gives some probe strings. The key is there while the string's `d/x` entry holds a place: a write puts it with the entry's first place and deletes it with its last (`engine.md`, An order of strings) | derived |
| `d/xo` type index build values sortkey cut place | nothing: that the entity at the place holds, under these values, a string with no key of the kind above: a long one, or one of fewer bytes whose zero bytes, two bytes each in a key, make it take more than those 258 | derived |
| `d/xob` type index | the marker of an index's `d/xo` keys: the stamp of the collator that made them, their build, and whether the build is whole, as msgpack `[stamp, build, whole]`. `check()` holds the keys under it to the index's entries when the stamp is its own and the build whole, and compares nothing under any other | derived |
| `d/o`, `d/n` entity kind seq | an entity's outgoing and incoming edges: `[relation, far end]`, and the row's weight third when it holds one | derived |
| `d/b` source kind target seq | the edges between two entities, among which a link finds the one with its identity | derived |
| `d/ft` type index term | a text index's term: the places of the entities holding it, each with the term's count in each field, when they are no more than 256; that they are in blocks, when more | derived |
| `d/fb` type index term start | a block of the places of the entities holding a term more than 256 hold, each with the term's count in each field: those of a range of places that starts at `start`, the largest range of a power of two places starting at a multiple of its size that holds no more than 256 | derived |
| `d/fd` type index seq | the entity's document: its terms, each with its positions in each field, and its words as written | derived |
| `d/fl` type index block | each field's length in the entities of one block of 512 places: every place's, or those of the places a bit each names | derived |
| `d/fs` type index | a text index's statistics: its documents, each field's total length | derived |
| `d/fw` type index word | a stemming text index's word as written: how many entities hold it | derived |
| `d/g` type index trigram block | a trigram index: the places of the entities holding the three characters, case folded, in one block of 2^16 places, as a roaring bitmap | derived |
| `d/qc`, `d/qp` type index id chunk | a vector index's chunk: its hash and text; and that it waits for an embedding | derived |
| `d/qi` type index item, `d/qm` type index id chunk | a chunk's item in the index's hannoy graph, both ways | derived |
| `d/qj` type index item | a unit's graph changes, applied as it commits | derived |
| `d/qn` type index | the index's graph number and next item | derived |
| `d/ra` index entity | a rank index's node: its estimate, residual and out-weight, three f64, and its place | derived |
| `d/rk` index score type seq | a rank index's nodes in score order, highest first, the estimate kept to as many significant bits as a cell of 256 times the tolerance takes, 4 to 52 | derived |
| `d/rq` index type seq | a rank index's nodes whose residual is over its threshold, waiting to be pushed | derived |
| `d/rs` index | a rank index's totals: its nodes, their estimates and residuals summed, the changes to a node since those were counted, the store's sequence as the last commit to write the index read it, how far it is built, where its sweep is | derived |
| `l/d` sequence type id | an entity a commit destroyed, which leaves no `p/i`; those of the last 4096 commits (`TOMBSTONE_COMMITS`) | meta |
| `l/k` name | a reader's checkpoint, the bytes it gave, written in the unit whose work it records (`Unit::set_checkpoint`) | meta |

A tombstone or a checkpoint is meta, neither primary nor derived: a dump leaves it out, `rebuild()` leaves it alone, and
`check()` doesn't read it. A backup keeps it with the rows it describes, and `reset` and `replace_with` drop it with
them.

`rebuild()` deletes everything under `d/` and builds it from `p/`, the hannoy graphs (LMDB databases
`elmdb.graphs.cosine` and `elmdb.graphs.euclidean`) with it. `check()` derives the same from a read snapshot into scratch files and
compares. A rank index's stored bits depend on the order of the commits and pushes that made it, so `check()` holds
it to what it promises instead: its scores within the bound it reports of PageRank over the same graph, each residual
and out-weight what the estimates and the edges make them, and its score order, queue and totals what its nodes make
them.

## Values

A value is msgpack bytes, written by the caller and stored as given:

- maps keep their keys as written, including repeated keys, and a key named `__proto__` is a key. Deep equality
  ignores entry order but preserves each entry's multiplicity;
- `nil`, booleans, integers, floats, strings, binary, arrays and maps whose keys are strings, and of the extension
  types only msgpack's timestamp (type −1, how a JavaScript `Date` encodes); a write holding any other extension is
  refused (`VALUE_INVALID`), naming msgpackr's `useRecords: false` for the extension its records are written as, and so
  are a float that isn't finite, a string that isn't UTF-8 and a value that nests deeper than 256 (`format/value.rs`).
  A string that isn't UTF-8 is what a short JavaScript string holding a lone surrogate encodes to in msgpackr before
  2.1.4; a write refuses it, as it would otherwise decode as binary where a string was written. apack's stored values hold no extension at all (`docs/evidence/phase-1.md`);
- the engine decodes a value only where it must: to index it, to check a required field, to filter by it, to extract
  text.

A field's value is at most 64 MiB of msgpack (`MAX_VALUE_BYTES`, `crates/elmdb/src/engine/values.rs`): a write of one
past it is refused (`VALUE_TOO_LARGE`, naming the field and the entity), and nothing of its batch is kept. A read
refuses a stored frame that expands past it as `CORRUPTED`, whatever size the frame records, and one that asks for a
wider window than a write compresses with, so a read decompresses no more than 64 MiB and every value written reads
back. Decoding what it decompressed builds the value as a write of it would have: a list or map of many small members
is many times its bytes. A value past the cap that a build before it stored uncompressed still reads, and refuses the
loads `primary_loads` makes (`VALUE_TOO_LARGE`), a dump among them, until it is written smaller or removed.

A field's value of `COMPRESS_FROM` bytes of msgpack or more (`crates/elmdb/src/engine/values.rs`) is stored compressed
when that is smaller: the byte `0xc1`, which no msgpack value starts with and which a write's value therefore never
does (a write holding it is no msgpack, and refused), followed by a zstd frame (level 3) of the value's msgpack. Every
other value is its msgpack as given. A read decompresses where it reads a field — a row, a field, a filter, an index's
or a text index's derivation, `check()`, a dump — so nothing past the store sees the stored form, and a dump holds the
value. Keys are never compressed, their bytes being their order; relation info and other primary records are stored
as they are. Per-type dictionaries for small values are designed and not built: G8's values under 256 bytes average
14 bytes, which no dictionary makes smaller than they are stored (`docs/roadmap/value-dictionaries.md`).

## Versions

`m/format` records the format as an integer, and an open refuses a database in another format (`WRONG_FORMAT`),
naming both: a newer one says to update elmdb, an older one that it is from before the format was fixed and is made
again. Files whose `m/kind` isn't elmdb's are refused as no database of its (`NOT_A_DATABASE`), and one that records
no format as damaged (`CORRUPTED`).

**The format is 1 until a release has users** (apack's `docs/archive/plans/storage-format-one.md`). Until then a change to the
stored layout edits format 1 in place: the number doesn't move, and no upgrade step is written. A change to derived data
needs nothing, `rebuild()` building it from primary data (`elmdb rebuild <dir>` for a database on disk, which
refuses a directory that holds none rather than making one). A derived tag a layout stops writing under is retired
(`Prefix::RETIRED`, `d/fp` so far): no prefix takes it again, and a `rebuild()` of everything clears what a database
still holds under it. The databases that exist are their developers', reset or
converted once on a copy (Dumps, below). The accepted cost is that a build may misread a database from before an
in-place change rather than refuse it; the answer is the same reset, or a dump made before the change.

**From the first release with users** (its tag is the condition), format 1 is locked: every later change to the stored
layout bumps the format and ships an upgrade, a Rust function from one format to the next, run on a copy and never on
open. This section then names the tag. What the lock is to hold, and how each index's recorded layout keeps the index's derived
data out of it, is designed in `../roadmap/format-freeze.md`.

## Dumps

`elmdb dump <dir> <file>` writes one moment of a database to a new file, and `elmdb load <file> <dir>` makes a new
database of it (`crates/elmdb/src/dump.rs`). The file names no key or stored value: it holds the schema and the primary
data as loads (`Load`), so a database crosses a change to format 1's layout by a dump from the build before the change
and a load by the build after it. That is how our databases are converted once, on a copy, while the format is 1.

- The file: the 8 bytes `ELMDBDMP`, a u32 dump version (1), a u32 length and the schema's canonical JSON (length 0:
  none), then each load as a u32 length and its msgpack with named fields, then a u32 `0xFFFFFFFF`, a u64 load
  count and a u64 sequence, the dumped database's last commit's, all little-endian. A load's last commit is numbered
  past that sequence, and tells a reader from before it to start over (`engine.md`, changedSince), so no
  position read from the dumped database at or before the dump is answered from the new numbering. One read from it
  after the dump, were it written to since, could be. A file that ends after the count, as a build before the
  sequence makes it, loads with none to number past; a dump with the sequence doesn't load into such a build, which
  reads no bytes after the count.
- The loads, in the order a load applies them: each entity in the order it was made, with every field it holds, the
  engine's own (`shortCode`, `trashedAt`, ...) among them; each relation in the order it was made, under its id; each
  embedding (`p/q`); each sequence (`p/s`), last, so a numbering goes on where it was.
- Export spill-sorts only entity/relation identifiers, then emits one complete load at a time from the same snapshot.
  Embeddings and sequences are visited directly. Scratch has a per-sorter 8 MiB spill threshold plus row/buffer
  overhead; one load's decoded fields or embedding still needs its own memory. Original u64 creation order, field
  order and dump bytes are preserved. Export scratch needs writable temporary storage and follows the cleanup
  limitations in `engine.md`, Recovery resources.
- A load applies unchecked batches in a private database in the destination directory, using at most 1,000 loads
  or 8 MiB of encoded frames per batch plus the largest frame. Decoded values and rebuild state have separate
  workload-dependent costs. It validates the footer/count and refuses trailing bytes, rebuilds derived data, then
  closes and publishes the complete database without replacing any existing file. The destination is reserved
  against this process's opens and publishers; coordinate its ownership across processes. Before publication,
  failure removes only private staging files, leaving unrelated destination files intact and permitting retry.
  A publication-sync error reports that the complete database is visible; never delete or overwrite it blindly.
  Unix syncs affected directories; Windows requests write-through publication. A dump that fails removes its file.
  The data's violations of schema rules remain `check()`'s to report, as after any unchecked load; a value outside the
  value spec (`VALUE_INVALID`) or past `MAX_VALUE_BYTES` of msgpack (`VALUE_TOO_LARGE`) is no such violation, and
  refuses the load.
  An abruptly killed process can leave an unpublished `.elmdb-load-*` directory. A retry starts new private staging
  and never adopts the partial database. Remove abandoned staging only after confirming its owner has stopped and
  coordinating exclusive destination ownership; preserve unrelated files.
- A load of a dump, dumped again, is byte-identical to it but for the last commit's sequence, which is the loaded
  database's and comes after the dumped one's.

The dump version is the file's, not the stored format's: it moves only when `Load` does.

## Beside the data file

A database's directory holds LMDB's two files, `data.mdb` and `lock.mdb`, and elmdb's own (`store/record.rs`):

| File | What it holds |
|---|---|
| `synced` | the record of the last commit the grouped mode knows to be on disk (`engine.md`, Durability): two slots of 4096 bytes, written in turn in place, each the 8 bytes `elmdbsyn`, a u32 version (1), then little-endian the count of records written, the mode (1 grouped, 2 synced each commit, 3 unsynced), the state (1 kept, 2 failed), the LMDB transaction of the commit, that commit's 136-byte meta page body as LMDB writes it, a SHA-256 of its root pages and of each named database's root, a SHA-256 of the boot it was written in or zeros for none, the notice of a restore no caller has said it read: a byte saying what the u64 after it is, 0 nothing, 1 the LMDB transaction a restore took the database to, until the open that made it reads that commit's sequence, 2 that sequence (an elmdb that knows 0 and 1 alone reads 2 as no notice), and a SHA-256 of all of it. The slot of the higher count that reads is the record |
| `synced.restored` | the two meta pages the first restore wrote over, as they were |
| `open.lock` | nothing: locked shared by every open for as long as it is open |
| `synced.lock` | nothing: locked by the one reading or writing the record, and by an open as it decides what to open at |
| `writer.lock` | nothing: on macOS, locked by the writer inside a write transaction (`store/writers.rs`) |
| `grouped.lock`, `ordered.lock`, `unsynced.lock` | nothing: locked shared by each writable open of the grouped mode, `syncEachCommit` and `syncs: false`, for as long as it is open; a writable open of another mode is refused while one is held (`MODE_MISMATCH`) |

A handle that listens for other processes' commits files a mailbox in the directory `wake/` (`store/wake.rs`): a
FIFO on Unix, and on Windows a file naming an event. A backup stages its copy in its target as `.elmdb-backup-*`,
holds the target's `synced.lock`, making it where it isn't, and once the copy is published removes the target's
`synced` and `synced.restored`, which describe the file it replaced (`store/backup.rs`). Every open makes
`synced.lock` and `open.lock` as it decides, before it reads the data file, and leaves them where it is refused, so
neither says the data file beside it is elmdb's: a backup reads that from the file itself, whose main tree names
elmdb's database.

A record of another version reads as no record. The record names an LMDB transaction and a meta page, so a file put
in place of the data file that the record's commit and root pages don't match is opened as it is, a record that
says `failed` excepted, which is refused. The record is written to two slots in turn, each whole, so one always
reads: a file holding two written slots of which neither reads is refused as damaged (`CORRUPTED`), naming the file
to move aside (`store/record.rs`).

## LMDB

elmdb runs on heed's LMDB: upstream `mdb.master` plus one patch. Its files record LMDB's data version 1, and LMDB
1.0's record 3; neither opens the other's. Format 1 is on this LMDB; a move to 1.0 would be crossed by a dump
from the last build on 0.9 and a load into the first on 1.0 (`../roadmap/format-freeze.md`).

| Patch | What | Upstream |
|---|---|---|
| ITS#10395 | several nested read transactions inside a write transaction | reported, not merged |

Its base trails upstream: on 2026-10-24 heed 0.23.0's LMDB sat on upstream's 2026-04-27 commit, without ten later
fixes, among them ITS#10642 (`mdb_subdb_adjust` alignment) and ITS#10643 (page counts when deleting DUPSORT records).
Neither reaches elmdb: `mdb_subdb_adjust` isn't in heed's LMDB at all, and both concern DUPSORT sub-databases, which
elmdb doesn't use (`docs/evidence/phase-1.md`). The `lmdb upstream` workflow fails each week upstream has a commit nobody here has read (`scripts/lmdb-upstream.py`), and a fix elmdb needs goes to
Meilisearch's fork as a rebase request or a pull request.
