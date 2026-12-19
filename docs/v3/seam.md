# elmdb v3 storage seam

Architectural map of `elmdb`'s storage seam on `hardwood` (`feat/elmdb-v3`), what replaced each legacy LMDB subsystem, what was deleted, and how `elmdb` maps onto `hardwood`'s public door to satisfy [api-decisions.md](api-decisions.md).

- [Hardwood integration revision](https://github.com/spankyed/hardwood/commit/09977a8ce4cc904d90e2844c8da438832fa29daf) on Hardwood master after [#482](https://github.com/spankyed/hardwood/pull/482), including [#483](https://github.com/spankyed/hardwood/pull/483). The Git revision in [Cargo.toml](../../Cargo.toml) and both lockfiles must agree. See §4.2 for the current contract. Earlier revisions in §4.1 describe the original requests.
- **Scope boundary:** This document specifies the seam on `elmdb`'s side and records `elmdb`'s asks of `hardwood`'s door. It does **not** design `hardwood`'s internals or prescribe `hardwood`'s implementation.

---

## 1. Current `elmdb` Storage Surface Audit

Today's storage seam is split across seven workspace crates:

| Layer / Crate | Current Storage Touchpoints | Why It Exists on LMDB Today | Fate in v3 on `hardwood` |
| --- | --- | --- | --- |
| `crates/elmdb-storage` | `KvStore`, `KvRead`, `KvWrite`, `KvCursor`, `with_savepoint`, `DurabilityGate`, `GatedWriteTxn`, `DurabilityMode`, `synced.v2` sidecar, `SubDbPool` (128 fixed slots), 5-domain lock hierarchy (`MapGate`, `WriterLock`, `DbiPublishGate`, `SchemaEpochLock`, `MetaLock`), `Vfs`, `BootId` | Works around LMDB's fixed `max_dbs`, `MDB_MAP_FULL` remap lock, lack of group-commit durability status, and crash-recovery sealing | **Replaced.** `hardwood`'s door owns durability, recovery, space growth, named trees, and savepoints (`Tx::unit`). Only a thin `elmdb` adapter + test clock/simulation hook remains above the door |
| `elmdb-lmdb` (deleted) | `LmdbStore`, `LmdbRoTxn`, `LmdbRwTxn`, `LmdbCursor`, `MDB_NOTLS` / `MDB_NOSYNC`, `mdb_env_copy2`, freelist page counting | LMDB FFI wrapper and map-resize machinery | **Deleted** in Stage 2A-1 |
| `crates/elmdb-sim` | `SimKvStore`, `SimVfs`, `SimClock`, fault/failpoint injection | In-memory KV simulator for DST tests | Keep `SimClock`; evaluate whether `elmdb`'s upper-layer DST runs over `hardwood` directly or a thin seam trait mirroring `hardwood`'s door |
| `crates/elmdb-engine` (`commit.rs`) | `SystemDbs` (10 fixed sub-DBs: `meta`, `ext_id`, `entities`, `blobs`, `relations`, `rel_blobs`, `embeddings`, `sequences`, `commit_log`, `adj`; schema catalog and counters live inside `meta`), `Engine::execute_batch`, `SavepointGuard`, `GroupCommitQueue`, `write_commit_summary` (4,096-entry JSON `commit_log`), `run_maintenance_write_opt`, `check_primary_integrity` | Serializes writers, batches `fdatasync`, publishes cross-process delta summaries for watches, tracks `commit_seq` / `maint_seq` / `schema_epoch` | **Simplified.** Named `hardwood` trees replace fixed sub-DBs; `Db::write` + `Tx::unit` replace `WriterLock` + `SavepointGuard`; `Db::durable` / `Db::wait_durable` replace `GroupCommitQueue` + `DurabilityMode`; `Db::changes` replaces `commit_log` for watch invalidation; `Tx::maintains()` replaces `maint_seq` filtering |
| `crates/elmdb-engine` (`row.rs`) | `PackedRow` with uncompressed `RowHeader` + `FieldDir` + per-field zstd (`FIELD_FLAG_ZSTD`), manual 4 KiB spill into `dbs.blobs` (`INLINE_BLOB_THRESHOLD = 4096`, `MAX_INLINE_ROW_BYTES = 16384`) | Keeps LMDB leaf pages from fragmenting on large fields and lets single-field reads skip sibling decompression | **Keep field-addressable `PackedRow` layout** above storage; evaluate replacing manual `dbs.blobs` spill with `hardwood` automatic overflow / `Db::stage` + `Tx::link` for values above inline threshold |
| `crates/elmdb-projections` (`value.rs`, `order.rs`, `text.rs`, `trigram.rs`, `rank.rs`, `registry.rs`) | Allocates `SubDbSlot` from `SubDbPool`; stores 1-byte table-tag prefixes inside each slot; `ValueIndexChunkCursor` + 256-entity `TAG_BUCKET` postings; `rank.rs` ZLG Push PageRank (`TAG_NODES`, `TAG_ORDER`, `TAG_DIRTY`); `registry.rs` watermark background builds + `BuildState` | Packs multiple logical tables per index into 1 pooled LMDB sub-DB to avoid `MDB_DBS_FULL` | **Simplified.** Each index owns named `hardwood` trees directly (no 128-slot pool, no `SubDbSlot` ping-pong recycling); `Db::load()` + `Tx::plant()` replaces chunked rebuild writes with atomic tree swap; `Tx::drop_tree()` replaces synchronous `truncate` + slot recycling |
| `crates/elmdb-vec` | HNSW graph + SQ8/SQ4/F16/F32 vectors + pending queue in 1 pooled `SubDbSlot`; ping-pong slot compaction (`compact_now`) | Works around LMDB sub-DB limits and lack of atomic tree replacement | **Simplified.** Compaction builds a fresh tree with `Db::load()` + `Tx::plant()` and retires the old tree via `Tx::drop_tree()` with `Tx::maintains()` |
| `crates/elmdb-query` | `QueryEngine`, `ExecCtx`, `StreamOp`, `QueryReadRecorder` (operator-level point/range/type/edge/topk dependency callbacks), `CsrCache` | Must manually record every read range inside every physical operator so watches stay sound | **Simplified.** `Db::read_tracked` replaces manual `QueryReadRecorder` instrumentation for soundness (including absent keys and gap scans); `Snap::count` / `Snap::count_in` / `Snap::rank` / `Snap::select` enable O(1) counts, offset seeks, and selectivity-based planning (#303) |
| `crates/elmdb-invalidation` | `InvalidationIndex` (3-tier point/range/type tables), `CommitRing` (lock-free catch-up), cross-process `commit_log` replay, `WatchScheduler` (sans-I/O debounce, turn-slice, backoff, `caughtUp`) | Rebuilds change-range invalidation above LMDB because LMDB provides no tracked reads or change ranges | **Split.** `InvalidationIndex` + `CommitRing` + `commit_log` replay are **deleted** and replaced by `Db::read_tracked` + `Db::changes(after)` + `Snap::changed_since` + `Ranges::maintains`. Sans-I/O `WatchScheduler` (debounce, adaptive delay, turn-slice, backoff, `caughtUp`) **stays** above the seam |
| `crates/elmdb` & `crates/elmdb-node` & `packages/ears` | `Database` facade, imperative `begin_txn` / `transact`, `queryAsync` / `checkAsync` worker pool, `backup` / `dump` / `load` / `compact_vector_index`, N-API bindings, `@elmdb/ears` TypeScript facade | Exposes `Database` & `EarsEngine` contracts | **Updated for v3 API** per [api-decisions.md](api-decisions.md): lazy read-to-write `transact()`, `transactWithReceipt` `{ value, seq, durable }`, `admin.cursor` / `admin.advanceCursor` / `admin.resetCursor` / `admin.changedSince`, `admin.onFoundElsewhere` / `admin.changedElsewhere`, `replaceWith` / `replacedElsewhere` / `adoptReplacement(epoch)` (`DATA_REPLACED`), closure `engine.watch(read, heard)` |

---

## 2. Mapping `elmdb` Subsystems onto `hardwood` (`82f2845`)

The storage primitives below are present on `hardwood` `master` at `82f2845` (including `#202`, `#212`, `#217`, `#218`, `#219`, and `#220`); stage-5 door additions (lazy-writer `Db::begin` upgrade, `Tx::seq()`, cursor delete) are called out explicitly in §2.4, §2.6, and §4.1:

### 2.1 Named Trees & Catalog
- `hardwood` addresses trees by arbitrary `&[u8]` names (excluding a leading `0x00` byte, which is reserved for kernel metadata).
- `elmdb` drops `SubDbPool` (`MAX_POOLED_SLOTS = 128`) and maps primary tables and indexes directly to named trees:
  - Primary trees: `meta`, `catalog`, `sequences`, `entities`, `ext_id`, `relations`, `embeddings`, `adj_out`, `adj_in`, `adj_by_kind`, `ref_in`, `type_list`, `counters`, `feed` (for `admin.changedSince` delta payloads written in the same commit as the mutations, pruned against `min(cursors())` and a maintenance `Db::changes` / size safety cap tracked via `meta["feed_deleted_through"]`), plus `blobs` until overflow/staging migration completes.
  - Per-index trees: `idx/<index_id>/<subtable>` (e.g., `main`, `buckets`, `order`, `postings`, `nodes`, `dirty`), identified by `Tx::made(tree)` / `Snap::made(tree)` so stale index handles or concurrent rebuilds are detected cleanly without a synthetic `schema_epoch` / slot-generation table.
  - Dropping or replacing an index uses `Tx::drop_tree` (incremental background reclamation) and `Db::load()` + `Tx::plant()` (atomic root swap).

### 2.2 Transactions, Savepoints, and Durability
- **Write transactions:** `Db::write(|tx| ...)` returns `Result<(T, Commit), E>` (with `Commit { seq }`).
- **Nested savepoints:** `Tx::unit(|tx| ...)` replaces `SavepointGuard` / `with_savepoint` (nested `transact()` and `beforeCommit` hook rollback).
- **Durability outside the writer lock (`spankyed/apack-state#187` §4):** `Db::durable(seq) -> Result<Durability, Error>` (`Durable` / `NotYet` / `Lost`) and `Db::wait_durable(seq) -> Result<Durability, Error>` replace `DurabilityMode::{Strict, Grouped, Unsafe}`, `GroupCommitQueue`, and the `synced.v2` sidecar.
  - `Database` surfaces `{ value, seq, readSeq, durable }` on `transactWithReceipt` (with `readSeq` = exact snapshot root sequence per `hardwood/docs/design.md:116`, JS safe-integer guard `epoch < 2^21`, blocking `waitDurable` kept in Rust only and removed from JS `TransactOptions`), exposes read-only `admin.durable(seq): 'durable' | 'not_yet' | 'lost'` (re-attaches on `Expired` only; returns `'not_yet'` on `Poisoned` without syncing), and exposes async `admin.waitDurable(seq): Promise<{ state: 'durable'; durableSeq: number } | { state: 'lost' }>` backed by a lazy per-database coalescing `DurabilityWorker` in `crates/elmdb-hardwood` (≤ 2 syncs per waiter, `durableSeq` in `seq`'s epoch, rejects on unknown/refusal, clean-close final sync then `CLOSED` for leftovers) ([api-decisions.md](api-decisions.md) §2).
  - `Db::checkpoint_failed()` surfaces background checkpoint errors to health/diagnostics.

### 2.3 Tracked Reads, Live Watches, and Cross-Process Wake
- **Tracked reads:** `Db::read_tracked(|snap| ...)` returns `Result<(T, Seq, Ranges), E>`, recording every key read (including absent keys) and every range scanned (including gaps).
  - Powers **both** v2's `query.watch*` AND v1's restored synchronous closure `engine.watch(read, heard)` ([api-decisions.md](api-decisions.md) §13) with zero manual `QueryReadRecorder` maintenance burden.
- **Invalidation:**
  - A closure watch uses `Db::changes(after)` to check every commit since its last snapshot. At the published head Hardwood validates the session and skips journal traversal. For a changed head the journal can require file reads. Any intersecting change, including maintenance, can invalidate the read.
  - When the journal no longer covers the interval, pass the captured ranges intact to `Snap::ranges_changed_since`. Hardwood checks native cursor pins and user ranges together. A clean check advances the watermark only through the snapshot that performed it.
- **Cross-process wake:** `Db::committed() -> Seq` provides O(1) `engine.lastCommit()`, and `Db::wait_for_commit(after) -> Result<Seq, Error>` powers `admin.onFoundElsewhere` and cross-process watch wakeups ([api-decisions.md](api-decisions.md) §11, §15).

### 2.4 Projection Cursors & Feed Catch-Up (§14)
- Per [api-decisions.md](api-decisions.md) §14, `elmdb` implements **no cursor lease**.
- `Snap::cursor(name) -> Result<Option<Seq>, Error>` backs `admin.cursor(name): CursorToken` (renamed from `checkpoint(name)` to avoid colliding with `hardwood`'s journal checkpoint).
- `Tx::advance(name, after, seq) -> Result<(), Error>` backs `admin.advanceCursor(token, value)`, returning `Error::NotInHistory` (mapped to `EarsError('NOT_IN_HISTORY')`: the target commit was lost by recovery or has not been made yet) or defense-in-depth `Error::CursorMoved` (mapped to retryable `EarsError('CURSOR_MOVED')`; a concurrent cursor move between a pre-upgrade `admin.cursor(name)` read and the unit's first write is caught earlier by lazy-writer OCC on `\0cursors[name]` as `EarsError('WRITE_CONFLICT')`; see [api-decisions.md](api-decisions.md) §14).
- `elmdb` enforces read-before-advance at both TypeScript compile time (exported opaque branded class `CursorToken` returned by `admin.cursor(name)`, even when `token.value === undefined` for initial create) and runtime (deep-frozen token + private `WeakMap` storing `(engineHandleId, unitId, name, stateId, after)` where `unitId` spans `transact()` and `beforeCommit` hooks on the outermost unit, paired with a never-rolled-back monotonic `nextCursorStateId` and savepoint-restored per-cursor slot map so savepoint rollback is ABA-free, sibling tokens invalidate together, and `resetCursor(name)` invalidates live tokens and clears pending `'thisCommit'` state). Symbolic `'thisCommit'` targets (on `position` and/or `pass`) resolve at commit finalization from stage-5 `Tx::seq()` and read back inside the same uncommitted unit as the symbolic sentinel `'thisCommit'` (never an integer `Seq`, keeping multi-round `beforeCommit` cascades crash-free and savepoint-coherent); `'readsFrom'` resolves from `Tx::reads_from() -> Result<Seq, Error>`, pinning `Tx::advance` to `pass` while active; `admin.resetCursor(name)` uses hardwood's stage-5 cursor delete.

### 2.5 Query Acceleration Enabled by `hardwood` Primitives
- `Snap::count(tree) -> Result<u64, Error>` and `Snap::count_in(tree, range) -> Result<u64, Error>` give O(1) / O(log N) counts (sub-tree aggregate counts) without scanning keys or maintaining separate posting-header count totals.
  - For filtered Top-K (`openLowestTen`, #303), an untracked snapshot can count type rows N and filter candidates F. When 2KN < F² the first pull requests ceil(KN/F) ordered candidates, capped at 256. The probe uses only the ordered prefix before the first truncated key. If a truncated key or the F/2 probe bound interrupts the page, a bounded heap streams the exact filter range at the original cursor, retaining only K candidates. Tracked reads and writes skip speculation. For a nonempty page limit without a cursor, `Exists` needs only the first filter match.
- `Snap::rank(tree, key) -> Result<u64, Error>` and `Snap::select(tree, n) -> Result<Option<Row>, Error>` give O(log N) rank/offset queries on ordered value/rank trees.
- `Db::stage(len)` + `Staged::{fill, seal}` + `Tx::link` allow large blobs/embeddings to be written outside the writer lock and linked atomically at commit; inside an open write (`#220`), `Tx::put` spills operations whose framed size exceeds `Record::OPS` (~1 MiB) directly into write-owned pages (synced and read back immediately, leasing nothing), while `Tx::append` chunks payloads exceeding `Record::OPS` into record-sized append operations inside a savepoint.
- `Db::load()` + `Loading::{put, seal}` + `Tx::plant` enable bulk index builds and compactions outside the writer lock; inside a write, `Tx::load()` + `TxLoading::{put, seal}` + `Tx::drop_tree` + `Tx::plant` (`#219`) enable atomic multi-tree whole-database `replaceWith` / `load` (30–100+ trees) without hitting `LEASES = 64` (note: `Tx::load(&mut self)` borrows `&mut Tx` sequentially and `TxLoading::seal()` currently syncs once per sealed tree).
- `Db::restored() -> Option<Commit>` (`#218`, designed in `#217`'s journal model) backs `database.openReport.restored` while keeping `open` sync-free (`open.syncs-nothing`): detection is evidence-based (non-zero bytes within `Record::MOST` past where journal replay stopped), cut-short recovery writes zeros past the tail without syncing (deferred to first write / clean close), and re-opening the same path on the same thread while a handle is alive reuses that handle's `restored` value.

### 2.6 Live Replacement & `DATA_REPLACED` Fence (§16)
- Instead of v1's directory-rename swap, `replaceWith` / `clear` / `reset` builds replacement trees and commits them in one atomic `Db::write` that drops old trees (`Tx::drop_tree`, including `feed`), plants the new trees (`Tx::plant`), sets `meta["feed_deleted_through"] = replace_commit_seq` (so pre-replacement `changedSince` positions always receive `complete: false`), and increments `meta["replacement_epoch"]`.
- Every open handle caches the `replacement_epoch` it opened (or last adopted) on; any handle observing a newer `replacement_epoch` returns that new `epoch` token from `admin.replacedElsewhere()` (or `undefined` when current), refuses writes with `DATA_REPLACED` (distinct from `WRITE_CONFLICT`) universally at `elmdb`'s write-transaction open boundary, and resumes after `admin.adoptReplacement(epoch)` verifies `meta["replacement_epoch"] === epoch` (returning `false` if another replacement landed during shutdown hooks; [api-decisions.md](api-decisions.md) §16).
- **Ordering against read-to-write upgrade refusal:** Because a replacement commit's `drop_tree` + `plant` meets every range read by an in-flight unit, a unit that has read anything hits `hardwood`'s upgrade refusal *before* reaching `elmdb`'s write body. Whenever the door refuses an upgrade as stale, `elmdb` reads `meta["replacement_epoch"]` at head before surfacing the error — if it moved past `handle.known_replacement_epoch`, `elmdb` throws `EarsError('DATA_REPLACED')` instead of `WRITE_CONFLICT`, ensuring `apack-host` detects and adopts the replacement cleanly.

---

## 3. What Gets Deleted in v3

Once `elmdb` cuts over to `hardwood`, the following v2 LMDB-specific subsystems are removed cleanly (per `hardwood/docs/elmdb.md`, *"What gets deleted"*):

1. `elmdb-lmdb` (deleted in Stage 2A-1: all LMDB FFI, `MDB_NOTLS`, `MDB_MAP_FULL` auto-grow, freelist pressure caps).
2. `elmdb-storage`'s `durability.rs` (deleted in Stage 2A-2b: `DurabilityGate`, `synced.v2` dual-slot sidecar, `FSYNC_FAILED_MARKER`, `BootId` / crash-marker recovery).
3. `elmdb-storage`'s `slot.rs` (deleted in Stage 2A-2a: `SubDbPool`, `MAX_POOLED_SLOTS`, slot recycling/quarantine).
4. `crates/elmdb-storage/src/locks.rs` (`MapGate`, `DbiPublishGate`, `GroupCommitQueue` fsync batching, and the 5-domain LMDB lock hierarchy — deleted in Stage 2A-2b).
5. `crates/elmdb-engine`'s `commit_log` sub-DB and `write_commit_summary` JSON serialization on every commit (deleted in Stage 2B; replaced by backend change journals `KvStore::journal_changes_since` / `Db::changes`).
6. Closure-based `engine.watch(read, heard)` uses `hardwood`'s `Db::read_tracked`, `Db::changes`, and `Snap::ranges_changed_since` directly, while declarative `query.watch*` retains `InvalidationIndex`'s field-level + `TopKWatermark` pruning with zero persisted `commit_log` overhead.
7. `crates/elmdb-engine`'s manual `dbs.blobs` 4 KiB spill table (once `hardwood`'s overflow/staging path is wired and benchmarked).

---

## 4. Asks of `hardwood`'s Door

This is the single canonical inventory of what `elmdb` needs at `hardwood`'s public door (referenced from [api-decisions.md](api-decisions.md)), split into what is decided in [spankyed/hardwood#202](https://github.com/spankyed/hardwood/pull/202) (alongside [spankyed/hardwood#212](https://github.com/spankyed/hardwood/pull/212), `#217`–`#220`, all on `hardwood` `master` `82f2845`) (§4.1) and what has landed since, with what v3 does without (§4.2).

### 4.1 Decided in `spankyed/hardwood#202` (in `hardwood/docs/plan.md` on `master` `82f2845`)

Each item below records the `hardwood` session's decision in [spankyed/hardwood#202](https://github.com/spankyed/hardwood/pull/202) (merged; *"What v3 asks of the door"* and *"What v3's write path asks besides"* in `hardwood/docs/plan.md`, Owed; all stage 5 unless noted).

#### Ask 1 — Lazy Read-to-Write Unit Upgrade with Range-Precise Conflict Check (`api-decisions.md` §2)
- **What `82f2845` provides:** `Db::read_tracked(|snap| ...)` returns `Result<(T, Seq, Ranges), E>` inside a closure, `Db::changes(after)` returns `Result<Option<Vec<(Seq, Ranges)>>, Error>` per commit since `after`, `Snap::changed_since` checks stamps when behind the journal, and `Db::write(|tx| ...)` takes the writer lock.
- **What `elmdb` needs:**
  1. A way for a scoped imperative unit (`transact(fn)`) — whose body re-enters across the Rust/N-API/JS boundary — to hold one tracked snapshot `S` across multiple reads (including reads of absent keys and range scans) **without** taking the writer lock, so a read-only unit never blocks on or acquires the writer.
  2. When that unit issues its first write, an atomic upgrade to the writer lock at head `W` that checks **only** whether any commit in `(S, W]` modified a range intersecting the unit's tracked read `Ranges` (including absent keys and scanned gaps, and falling back to stamps once `(S, W]` is past what the journal holds). If no tracked range changed, the write proceeds under the writer lock; if any tracked range changed, the upgrade refuses with a distinct conflict error so `elmdb` throws `WRITE_CONFLICT` and poisons the unit.
- **Same-process second handle (already answered by `hardwood`, enforced by `elmdb`):** `hardwood/docs/design.md` (`Db::open`, and *"One environment per file per process"*) already specifies that a second open of the same directory in the same process is handed the same database. Because a second `openDatabase()` handle reaches the same `Db`, keeping reads inside `transact()` bound to the active unit's snapshot — or refusing reads through a second handle — is `elmdb`'s own responsibility under [api-decisions.md](api-decisions.md) §2 item 4 (not a `hardwood` ask).
- **Decided in `spankyed/hardwood#202` (merged, stage 5):** The read that upgrades to a write is built in the door via an owned `Db::begin` unit (with imperative savepoint/release/rollback, commit, abort, empty-write skip, `Ranges::maintains` skip for index-answer readers, and catalog-based stamp fallback for absent/empty trees and `Ranges::of_catalog()`), refusing stale upgrades with a distinct error variant.

#### Ask 2 — Multi-Thread Concurrency & Bounded `wait_for_commit` (`api-decisions.md` §2, §13, §15)
- **What `82f2845` provides:** `Db` is currently single-threaded (`!Send`, `Rc<RefCell<...>>`), and `Db::wait_for_commit(after)` blocks until `committed() != after` with no deadline.
- **What `elmdb` needs:**
  1. **Multi-thread access (already owed in `hardwood`):** `hardwood/docs/plan.md`'s decision row *"A door database is one thread's"* already names the code index's worker thread at stage 5 as what changes this. `elmdb`'s worker threads (`queryAsync`, `checkAsync`, background HNSW/Rank/build maintenance, and cross-process watch wake) are a second consumer of that same stage 5 change.
  2. **Bounded `wait_for_commit`:** A deadline on `wait_for_commit` so `Database::close()` can stop its cross-process wake thread promptly without leaking a permanently blocked OS thread.
- **Decided in `spankyed/hardwood#202` (merged, stage 5):** `elmdb` v3 is recorded as a second consumer of *"A door database is one thread's"*. `wait_for_commit` gets a deadline; an immediate interrupt is declined because it would require a second wake mechanism.

#### Ask 3 — Closure/Visitor Reads Without Per-Row `Vec<u8>` Cloning (Step 4 & Step 5 Performance)
- **What `82f2845` provides:** `Snap::get` and `Tx::get` allocate and return `Result<Option<Vec<u8>>, Error>`; `Snap::scan` and `Tx::scan` allocate and return `Result<Vec<Row>, Error>`.
- **What `elmdb` needs:**
  1. A closure/visitor read path on `Snap` and `Tx` that hands `&[u8]` (borrowed from `hardwood`'s page copy for the duration of the call, never outliving the call — fitting `hardwood/docs/plan.md`, Decisions, *"A read is answered from a page's bytes"*, and [spankyed/hardwood#192](https://github.com/spankyed/hardwood/pull/192)) for point lookups and forward/reverse range scans with early stop and a seek.
  2. Preserves the pre-cutover allocation & latency wins (`field`: 2,700 B / 100 reads; `page_projected`: 9.81 MB / 100 reads; `graph/similar` & `similarAdamicAdar`: 0 B/entity heap, 86 / 59 µs under load; `pageByNumberNearEnd`: ~0.05 ms; `openLowestTen`: 1.69 ms; see PRs `#301`, `#302`, `#304`, `#305`, `#312`, `#314`, `#315`, `#316` and [v1-vs-v2-remeasurement.md](v1-vs-v2-remeasurement.md) §8).
- **Decided in `spankyed/hardwood#202` (merged, stage 5):** Closure reads are in — the page copy is borrowed for the length of the call, with early stop and a seek. A borrow that outlives the call is declined (`spankyed/hardwood#192`).

#### Ask 4 — Cursor Lifecycle & Change-Feed Retention Semantics (`api-decisions.md` §14)
- **What `eb8bb89` provides:** `Snap::cursor(name) -> Result<Option<Seq>, Error>` (reads one cursor name), `Tx::advance(name, after: Option<Seq>, seq: Seq) -> Result<(), Error>` (returning `Error::CursorMoved` or `Error::NotInHistory`), `Tx::reads_from() -> Result<Seq, Error>`, `Tx::holds(seq) -> Result<bool, Error>`, and `Db::changes(after) -> Result<Option<Vec<(Seq, Ranges)>>, Error>`.
- **What `elmdb` needs:**
  1. Explicit cursor deletion/reset support for `admin.resetCursor(name)` alongside normal CAS advance (`after = Some(read_seq)`).
  2. Clarity on journal payload scope so `elmdb` knows whether to store compact entity/relation delta records in its own `feed` tree.
- **Decided in `spankyed/hardwood#202` (merged, stage 5):** Cursor delete is in, `Tx::cursor(name)` and `cursors()` / `trees()` listing (excluding `0x00` kernel trees) are in, and `Tx::seq()` + `Seq::to_be_bytes` / `Seq::from_be_bytes` are in. The journal keeps `(Seq, Ranges)` only, and a payload hook is declined; `elmdb` keeps its own `feed` tree written in the same commit as the change it records (pruned on `elmdb`'s side against `min(cursors())` and a background maintenance cap; see `api-decisions.md` §14).

#### Ask 5 — Read-Only Open, Storage Telemetry, Vacuum, and Hot Backup (`api-decisions.md` §5, §10, §16)
- **What `eb8bb89` provides:** `Db::open(path)`, `Db::restored() -> Option<Commit>`, `Db::read_kept` (non-expiring snapshot suitable for backup reads), `Db::load()` + `Tx::load()` + `Tx::plant()` (atomic tree replacement, exercised in `#212` and `#219`), `ReadOnly::open` (`#263`), and `Db::checkpoint_failed()`.
- **What `elmdb` needs:**
  1. **Read-only open mode** (`open({ readOnly: true })`) that refuses writes cleanly, refuses when no database exists (`NO_DATABASE`), and works on both writable and unwritable/read-only mounts (`read_only_mount.rs`).
  2. **Physical storage telemetry** for `admin.stats()`.
  3. **On-demand space reclamation / vacuum trigger** (for future `Db::vacuum` wiring) and a documented **hot-backup contract**.
- **Decided in `spankyed/hardwood#202` (merged, stage 5 unless noted):**
  - Read-only open: refused where there is no database (`NO_DATABASE`); on a writable directory it attaches, refuses writes, and writes only reader slots; on an unwritable directory it recovers into memory with no slot.
  - `stat` provides the numbers for `admin.stats()`: **file length, pages kept, free and waiting, journal length, and readers**.
  - `Db::vacuum` comes once [spankyed/hardwood#194](https://github.com/spankyed/hardwood/pull/194) lands.
  - Hot backup is `Db::read_kept` + export.

#### Ask 6 — Write-Path Spike Additions (`spankyed/hardwood#204`, all 10 points decided in `#202`)
- **Decided in `spankyed/hardwood#202` (stage 5; `hardwood/docs/plan.md`, *"What v3's write path asks besides"*):**
  - Owned `Db::begin` unit (read snapshot -> first-write upgrade, imperative savepoints, commit/abort, empty-write skip, double-write refusal).
  - Concurrent read snapshot beside an open write, `Tx::cursor(name)` + `cursors()` / `trees()` (filtering `0x00` kernel trees).
  - `Tx::seq()` and order-preserving `Seq::to_be_bytes` / `Seq::from_be_bytes`.
  - Matchable `#[non_exhaustive]` `hardwood::Error` variants (without re-exporting kernel error types).
  - `Ranges::maintains` skip at upgrade for index-answer units and catalog-based stamp fallback for absent/empty trees and `Ranges::of_catalog()`.

---

### 4.2 Accepted contract for v3

Elmdb v3 accepts **Hardwood format 8 and the 4 KiB creation default**. [Elmdb #382](https://github.com/spankyed/elmdb/pull/382) recorded the design decision. The integration revision above adds the exact catalog check needed to implement it. Elmdb needs no further API or file-format change for this scope. Hardwood's owner decides stage 5 separately. The format freezes when v3 ships.

**Opening a database.** Read the elmdb metadata. If it is missing, `Snap::has_user_trees` distinguishes a fresh store from a foreign catalog. Before creating anything, reread the metadata under the writer. If another opener initialized the store, use the existing metadata checks. Otherwise require `Tx::started_with_user_trees` to return false. Only the kernel's epoch history is exempt. Empty named trees and cursor state count. A conservative change query cannot establish emptiness. Read-only opens include journal replay and never initialize.

**Page size.** Existing databases keep the size in the header. Elmdb exposes no creation knob and keeps the [900-byte covering limit](clustering-and-covering.md). The [Hardwood comparison](https://github.com/spankyed/hardwood/blob/7a893f7d/docs/track.md#L4541-L4569) found that 16 KiB saved one level at two million short keys but increased a cold point read from 20 to 64 KiB and a single-key commit from 24 to 80 KiB. Test 8 KiB first if a representative workload larger than memory demonstrates a branch-read bottleneck. A separate branch-page size would need new allocator and recovery support.

**Read and write behavior**

- Hardwood validates a lazy upgrade after acquiring the writer and checking the original reader. An unchanged head skips the history scan while preserving savepoints. A tracked native cursor lookup depends on the requested pin and its elmdb envelope. The adapter never opens a reserved tree.
- Read-only verification distinguishes the checkpoint walked (`Verified.seq`) from the replayed snapshot (`Verified.visible`). A report's page count belongs to the checkpoint. The creation default and file format are unchanged.

- Sorted `get_many_with` batches share descents (#273). Direct `get_with` and `scan_with` callbacks can borrow inline bytes (#274). Overflow assembly and actor transfers can still allocate. The opening thread has a reader. Worker threads queue on a single actor.
- A tracked read overlapping a maintenance change can receive `WRITE_CONFLICT` on upgrade. A maintenance marker does not remove a dependency. Retry only where the entire operation is safe to replay. The [apack-state commit path](https://github.com/spankyed/apack-state/blob/634de9ed/host/index.ts#L1476-L1498) can stop on a failed commit.
- Elmdb owns the tree manifest and cursor envelopes, checks native cursors with `Snap::cursor` and uses `Db::changes_floor` for feed maintenance. [API decisions §14](api-decisions.md) describes the deletion watermark and retention policy.
- `Db::restored` reports recovery. `Tx::load`, `drop_tree` and `plant` support atomic replacement. Durability receipts use `Db::durable` and `Db::wait_durable`.

**Maintenance and observability**

- `admin.stats()` reports the header page size. A writable handle samples reusable pages separately via `Db::stat`. A read-only handle reports `null` for this unavailable count. `Snap::read_counts` separates whole-page, partial and overflow copies. These counters cannot establish physical I/O.
- Writable sources use `Db::read_kept` for backup. Read-only sources use `ReadOnly::read` and can expire during checkpoint turnover. Elmdb exports into a new database. There is no on-demand Hardwood vacuum.
- Hardwood provides physical `verify`. Elmdb's `check()` continues to check logical rows and indexes. It gives no assurance about all pages of the file.
- Hardwood format 8, elmdb database version 9 and dump version 3 are independent. `load` accepts version 3 dumps. An earlier dump requires conversion before import.

**Upgrade check.** Keep `maintenance_heap_bounds` at 256 bytes per additional entity. Between Hardwood #460 and the fix in #475 the engine retained up to 8 MiB of page buffers after a write. The full rebuild at `ee89f428` grew by 296 bytes per entity. Recheck the release fixture on each pin.

---

## 5. Summary of Cross-Repo Decisions Referenced

- **§2 (`WRITE_CONFLICT` census & caller contract):** Closed in [spankyed/apack-state#165](https://github.com/spankyed/apack-state/pull/165) (historical caller census).
- **§14 (projection cursor ownership):** Closed in [api-decisions.md](api-decisions.md) §14 (no lease in `elmdb`; `Tx::advance` CAS + same-unit read requirement + direct `Tx::reads_from()` + rename to `cursor(name)`; single-consumer enforcement and bounded silent retry in `apack-host`/`apack-sdk`).
- **Step 5 / pre-cutover performance items:**
  - `#303` (cost-based filter-vs-order pushdown for `openLowestTen`): extends #316 with snapshot counts and bounded fallback under skew (§2.5).
  - `#306` (Push PageRank drain) builds on the indexed heap in `#312`. New and rebuilt indexes stop on a global normalized L1 error budget. A correction inside the same score cell updates the node and keeps its original order key. Cells round the sortable score to nine mantissa bits. Each of 64 mask bits tracks a group of cells with at least one live correction. Unmarked groups keep direct Top-K and ordinal seeks. Marked groups fetch exact scores in batches of 32 and retain only the best remaining rows at the page boundary. Up to 64 reciprocal rank fusion contenders share one prefix count and scan per marked cell.
  - `#313` prioritizes large residuals during partial PageRank drains. Bucketed dirty keys sort by decreasing magnitude (32 buckets per octave), then by entity key. See [rank formats and rollback](#51-pagerank-convergence-and-compatibility).

### 5.1 PageRank convergence and compatibility

With damping `α = 0.85`, residual mass `R = Σ|r(v)|` and estimate sum `S = Σx(v)`, the normalized L1 error is at most `2R / ((1 − α) S)` for a nonempty graph with positive `S`. The incremental drain stops at `R ≤ 1e-5 (1 − α) S / 2` or when it has exhausted the caller's push limit. Queued nodes retain their residuals so later mutations can resume work. A settled index reports zero **pending** residual mass and needs no maintenance write. The exact unnormalized error bound remains available through `l1_error_bound`.

The queue holds nodes above a local threshold of `1e-7`. This is below `tolerance (1 − α)² / (2 + tolerance)`, which ensures that an empty queue meets the global budget even when every node is dangling. For a complete queue with residuals of both signs and at least one outgoing transition, the indexed heap uses cyclic entity-key order so contributions can cancel before the next push. Other queues use the largest absolute residual first. A queue of sinks has no mass to propagate, so the largest change can settle the index in a single push regardless of insertion order.

An eager rebuild performs at most `min(500 × node_count, 1,000,000)` pushes. It sums a single outgoing self-loop as a geometric series and checks the same fixed-point budget before stopping early. `Ready` means the index is queryable. A rebuild that reaches the cap can still have pending residuals. Background maintenance resumes from the stored queue, and `flush()` drives it to convergence.

The 24-byte `TAG_META` prefix holds damping, local threshold and node count. Indexes with a global budget append a signed 128-bit little-endian fixed-point balance with 48 fractional bits. Each node contributes its absolute residual rounded up minus its share of the allowed budget rounded down. Changes to nodes and the balance commit together. Integer differences prevent drift across drains and updates. The index checker independently recomputes the balance.

Reads, updates and drains preserve the stored layout. A rebuild replaces the whole index. Every layout uses 17-byte order keys containing the indexed score and entity key. The three earlier supported layouts store an exact score and a 24-byte node.

| Rank metadata | Dirty key (including tag) | When written | Reader compatibility |
| --- | --- | --- | --- |
| 24 bytes, per-node threshold | 9 bytes, entity key | Existing threshold indexes | All supported readers |
| 40 bytes, global budget | 9 bytes, entity key | Existing unversioned budget indexes | Requires a reader with global budget support |
| 41 bytes, global budget and v1 tag | 11 bytes, inverted residual bucket then entity key | Existing bucketed indexes | Requires v1 for metadata and queue access |
| 49 bytes, v2 preview | 11 bytes, bucketed | Unmerged #380 preview only | Rebuild the index before use with v3 |
| 49 bytes plus 8 per occupied slot, v3 | 11 bytes, bucketed | New or rebuilt indexes | Requires a reader that understands `RankCellsV3Ready` |

In v3, a node stores the original physical score in eight extra bytes only while its current score differs. The metadata stores one little-endian u64 live count per set mask bit in increasing bit order. Cells that share a slot may add reads. Returning to the indexed score, crossing into a different cell or deleting a corrected node releases its count. The last release restores direct reads for that slot. The index checker recomputes the counts.

Creation and rebuild publish the cell index and the `RankCellsV3Ready` marker in the same transaction. The public index state is still `Ready`. Earlier query engines reject that marker before treating the physical keys as current scores. The unmerged v2 preview lacked both the marker and the counts, even on a freshly built index.

A reader that only understands 24- and 40-byte metadata can still scan v1 order keys directly, but fails when decoding v1 metadata. A successful ranking query alone cannot establish downgrade compatibility. Keep a backup from before creating or rebuilding a rank index if rollback is required.
