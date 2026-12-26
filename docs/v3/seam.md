# elmdb v3 storage seam

For the current API and file format, start with the [accepted storage contract](#42-accepted-contract-for-v3). For upgrades from LMDB, see [Moving data to v3](api-decisions.md#moving-data-to-v3).

Elmdb pins [Hardwood `09977a8c`](https://github.com/apackdev/hardwood/commit/09977a8ce4cc904d90e2844c8da438832fa29daf) with [#482](https://github.com/apackdev/hardwood/pull/482) and [#483](https://github.com/apackdev/hardwood/pull/483). Keep [Cargo.toml](../../Cargo.toml) and both lockfiles in sync.

## 1. From LMDB to Hardwood

| Area | LMDB baseline | V3 implementation |
| --- | --- | --- |
| Storage | Fixed sub-database pool, map growth and durability sidecar | [Storage traits](../../crates/elmdb-storage/src/lib.rs) with a [Hardwood adapter](../../crates/elmdb-hardwood/src/lib.rs) and a [deterministic simulator](../../crates/elmdb-sim/src/lib.rs) |
| Transactions | Application-managed savepoints and sync batching | Lazy writer upgrade, nested `Tx::unit` savepoints and sequence-based durability receipts |
| Rows | Field-addressable `PackedRow` with separately stored large fields | [Packed rows](../../crates/elmdb-engine/src/row.rs) still use a dedicated `blobs` tree so a field read can skip large siblings |
| Projections and vectors | Pool slots shared across index tables | Named trees with atomic replacement on rebuild or compaction |
| Query execution | Separate counts and manual read dependencies | Snapshot counts inform filtered Top-K. Structured watches keep operator-level dependency recording |
| Watch delivery | Persisted JSON `commit_log` for catch-up | The Hardwood journal supplies changes. The [two watch paths](#23-tracked-reads-live-watches-and-cross-process-wake) use different kinds of dependencies |
| Public API | LMDB-specific settings and recovery state | [V3 API decisions](api-decisions.md) cover receipts, cursors, replacement and cross-process notification |

## 2. How elmdb uses Hardwood

### 2.1 Named Trees & Catalog

[The format](format.md) gives each tree's keys and values byte by byte. Hardwood reserves tree names beginning with `0x00`. Elmdb owns its [named tree layout](../../crates/elmdb-hardwood/src/layout.rs) and records dynamic trees in a manifest for replacement and backup.

- [Primary state](../../crates/elmdb-engine/src/commit/mod.rs) includes entities, external IDs, large fields in `blobs`, relations, adjacency, embeddings, sequences and metadata. The `feed` tree records projection changes in the same commit as the affected rows.
- The [catalog](../../crates/elmdb-engine/src/catalog.rs) maps each logical index to a physical tree named `idx/<id>/<tree_gen>`. Tags distinguish records within the tree.
- A [rebuild](../../crates/elmdb-engine/src/commit/schema_ops.rs) populates a new generation while the old one remains active. The final commit changes the catalog generation and drops the retired tree. Chunked builds register their staging tree so interrupted work can be reclaimed.

### 2.2 Transactions, Savepoints, and Durability
- **Write transactions:** `Db::write(|tx| ...)` returns `Result<(T, Commit), E>` (with `Commit { seq }`).
- **Nested savepoints:** `Tx::unit(|tx| ...)` replaces `SavepointGuard` / `with_savepoint` (nested `transact()` and `beforeCommit` hook rollback).
- **Durability outside the writer lock (`apackdev/apack-state#187` §4):** `Db::durable(seq) -> Result<Durability, Error>` (`Durable` / `NotYet` / `Lost`) and `Db::wait_durable(seq) -> Result<Durability, Error>` replace `DurabilityMode::{Strict, Grouped, Unsafe}`, `GroupCommitQueue`, and the `synced.v2` sidecar.
  - `Database` surfaces `{ value, seq, readSeq, durable }` on `transactWithReceipt` (with `readSeq` = exact snapshot root sequence per `hardwood/docs/design.md:116`, JS safe-integer guard `epoch < 2^21`, blocking `waitDurable` kept in Rust only and removed from JS `TransactOptions`), exposes read-only `admin.durable(seq): 'durable' | 'not_yet' | 'lost'` (re-attaches on `Expired` only; returns `'not_yet'` on `Poisoned` without syncing), and exposes async `admin.waitDurable(seq): Promise<{ state: 'durable'; durableSeq: number } | { state: 'lost' }>` backed by a lazy per-database coalescing `DurabilityWorker` in `crates/elmdb-hardwood` (≤ 2 syncs per waiter, `durableSeq` in `seq`'s epoch, rejects on unknown/refusal, clean-close final sync then `CLOSED` for leftovers) ([api-decisions.md](api-decisions.md) §2).
  - `Db::checkpoint_failed()` surfaces background checkpoint errors to health/diagnostics.

### 2.3 Tracked Reads, Live Watches, and Cross-Process Wake
- **Structured queries.** `query.watch*` records operator dependencies through [`QueryReadRecorder`](../../crates/elmdb-invalidation/src/read_set.rs). The [invalidation index](../../crates/elmdb-invalidation/src/lib.rs) prunes by field, range and Top-K watermark. `CommitRing` covers local commits that arrive while a query runs.
- **Closure watches.** [`engine.watch(read, heard)`](../../crates/elmdb/src/db/watches.rs) uses `Db::read_tracked` to capture keys and ranges from the whole synchronous read, including absent keys and gaps.
  - A closure watch uses `Db::changes(after)` to check every commit since its last snapshot. At the published head Hardwood validates the session and skips journal traversal. For a changed head the journal can require file reads. Any intersecting change, including maintenance, can invalidate the read.
  - When the journal no longer covers the interval, pass the captured ranges intact to `Snap::ranges_changed_since`. Hardwood checks native cursor pins and user ranges together. A clean check advances the watermark only through the snapshot that performed it.
- **Cross-process wake:** `Db::committed() -> Seq` provides O(1) `engine.lastCommit()` on writable handles. Read-only handles refresh their snapshot to see new commits. On writable handles, `Db::wait_for_commit(after) -> Result<Seq, Error>` powers `admin.onFoundElsewhere` and cross-process watch wakeups ([api-decisions.md](api-decisions.md) §11, §15).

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
- For whole-database replacement, `Tx::load` and `Tx::plant` let elmdb prepare multiple trees and publish them in one transaction. Logical dump import instead stages a new directory and rebuilds derived indexes before [publishing the directory](api-decisions.md#moving-data-to-v3).
- `Db::restored() -> Option<Commit>` (`#218`, designed in `#217`'s journal model) backs `database.openReport.restored` while keeping `open` sync-free (`open.syncs-nothing`): detection is evidence-based (non-zero bytes within `Record::MOST` past where journal replay stopped), cut-short recovery writes zeros past the tail without syncing (deferred to first write / clean close), and re-opening the same path on the same thread while a handle is alive reuses that handle's `restored` value.

### 2.6 Live Replacement & `DATA_REPLACED` Fence (§16)
- Instead of v1's directory-rename swap, `replaceWith` / `clear` / `reset` builds replacement trees and commits them in one atomic `Db::write` that drops old trees (`Tx::drop_tree`, including `feed`), plants the new trees (`Tx::plant`), sets `meta["feed_deleted_through"] = replace_commit_seq` (so pre-replacement `changedSince` positions always receive `complete: false`), and increments `meta["replacement_epoch"]`.
- Every open handle caches the `replacement_epoch` it opened (or last adopted) on; any handle observing a newer `replacement_epoch` returns that new `epoch` token from `admin.replacedElsewhere()` (or `undefined` when current), refuses writes with `DATA_REPLACED` (distinct from `WRITE_CONFLICT`) universally at `elmdb`'s write-transaction open boundary, and resumes after `admin.adoptReplacement(epoch)` verifies `meta["replacement_epoch"] === epoch` (returning `false` if another replacement landed during shutdown hooks; [api-decisions.md](api-decisions.md) §16).
- **Ordering against read-to-write upgrade refusal:** Because a replacement commit's `drop_tree` + `plant` meets every range read by an in-flight unit, a unit that has read anything hits `hardwood`'s upgrade refusal *before* reaching `elmdb`'s write body. Whenever the door refuses an upgrade as stale, `elmdb` reads `meta["replacement_epoch"]` at head before surfacing the error — if it moved past `handle.known_replacement_epoch`, `elmdb` throws `EarsError('DATA_REPLACED')` instead of `WRITE_CONFLICT`, ensuring `apack-host` detects and adopts the replacement cleanly.

---

## 3. Removed LMDB components

- The LMDB adapter, map resizing, fixed `SubDbPool` and slot recycling are gone. Hardwood handles growth and named trees.
- Hardwood owns recovery and durability. Elmdb no longer writes the `synced.v2` sidecar or maintains a separate group commit queue.
- The five-domain LMDB lock hierarchy and `UnitSlot` are gone. Elmdb keeps [three lock domains](../../crates/elmdb-storage/src/locks.rs) for schema, writer and metadata access. The [concurrency models](../architecture/testing.md) exercise writer exclusion and replacement claim and drain.
- The persisted JSON `commit_log` is gone. The in-memory `CommitRing` and the projection change feed serve separate purposes described in sections 2.3 and 2.4.

## 4. Hardwood integration

Section 4.1 preserves the original requests and the decisions made at the time. [Section 4.2](#42-accepted-contract-for-v3) records what v3 uses today.

### 4.1 Decided in `apackdev/hardwood#202` (in `hardwood/docs/plan.md` on `master` `82f2845`)

Each item below records the `hardwood` session's decision in [apackdev/hardwood#202](https://github.com/apackdev/hardwood/pull/202) (merged; *"What v3 asks of the door"* and *"What v3's write path asks besides"* in `hardwood/docs/plan.md`, Owed; all stage 5 unless noted).

#### Ask 1 — Lazy Read-to-Write Unit Upgrade with Range-Precise Conflict Check (`api-decisions.md` §2)
- **What `82f2845` provides:** `Db::read_tracked(|snap| ...)` returns `Result<(T, Seq, Ranges), E>` inside a closure, `Db::changes(after)` returns `Result<Option<Vec<(Seq, Ranges)>>, Error>` per commit since `after`, `Snap::changed_since` checks stamps when behind the journal, and `Db::write(|tx| ...)` takes the writer lock.
- **What `elmdb` needs:**
  1. A way for a scoped imperative unit (`transact(fn)`) — whose body re-enters across the Rust/N-API/JS boundary — to hold one tracked snapshot `S` across multiple reads (including reads of absent keys and range scans) **without** taking the writer lock, so a read-only unit never blocks on or acquires the writer.
  2. When that unit issues its first write, an atomic upgrade to the writer lock at head `W` that checks **only** whether any commit in `(S, W]` modified a range intersecting the unit's tracked read `Ranges` (including absent keys and scanned gaps, and falling back to stamps once `(S, W]` is past what the journal holds). If no tracked range changed, the write proceeds under the writer lock; if any tracked range changed, the upgrade refuses with a distinct conflict error so `elmdb` throws `WRITE_CONFLICT` and poisons the unit.
- **Same-process second handle (already answered by `hardwood`, enforced by `elmdb`):** `hardwood/docs/design.md` (`Db::open`, and *"One environment per file per process"*) already specifies that a second open of the same directory in the same process is handed the same database. Because a second `openDatabase()` handle reaches the same `Db`, keeping reads inside `transact()` bound to the active unit's snapshot — or refusing reads through a second handle — is `elmdb`'s own responsibility under [api-decisions.md](api-decisions.md) §2 item 4 (not a `hardwood` ask).
- **Decided in `apackdev/hardwood#202` (merged, stage 5):** The read that upgrades to a write is built in the door via an owned `Db::begin` unit (with imperative savepoint/release/rollback, commit, abort, empty-write skip, `Ranges::maintains` skip for index-answer readers, and catalog-based stamp fallback for absent/empty trees and `Ranges::of_catalog()`), refusing stale upgrades with a distinct error variant.

#### Ask 2 — Multi-Thread Concurrency & Bounded `wait_for_commit` (`api-decisions.md` §2, §13, §15)
- **What `82f2845` provides:** `Db` is currently single-threaded (`!Send`, `Rc<RefCell<...>>`), and `Db::wait_for_commit(after)` blocks until `committed() != after` with no deadline.
- **What `elmdb` needs:**
  1. **Multi-thread access (already owed in `hardwood`):** `hardwood/docs/plan.md`'s decision row *"A door database is one thread's"* already names the code index's worker thread at stage 5 as what changes this. `elmdb`'s worker threads (`queryAsync`, `checkAsync`, background HNSW/Rank/build maintenance, and cross-process watch wake) are a second consumer of that same stage 5 change.
  2. **Bounded `wait_for_commit`:** A deadline on `wait_for_commit` so `Database::close()` can stop its cross-process wake thread promptly without leaking a permanently blocked OS thread.
- **Decided in `apackdev/hardwood#202` (merged, stage 5):** `elmdb` v3 is recorded as a second consumer of *"A door database is one thread's"*. `wait_for_commit` gets a deadline; an immediate interrupt is declined because it would require a second wake mechanism.

#### Ask 3 — Closure/Visitor Reads Without Per-Row `Vec<u8>` Cloning (Step 4 & Step 5 Performance)
- **What `82f2845` provides:** `Snap::get` and `Tx::get` allocate and return `Result<Option<Vec<u8>>, Error>`; `Snap::scan` and `Tx::scan` allocate and return `Result<Vec<Row>, Error>`.
- **What `elmdb` needs:**
  1. A closure/visitor read path on `Snap` and `Tx` that hands `&[u8]` (borrowed from `hardwood`'s page copy for the duration of the call, never outliving the call — fitting `hardwood/docs/plan.md`, Decisions, *"A read is answered from a page's bytes"*, and [apackdev/hardwood#192](https://github.com/apackdev/hardwood/pull/192)) for point lookups and forward/reverse range scans with early stop and a seek.
  2. Preserves the pre-cutover allocation & latency wins (`field`: 2,700 B / 100 reads; `page_projected`: 9.81 MB / 100 reads; `graph/similar` & `similarAdamicAdar`: 0 B/entity heap, 86 / 59 µs under load; `pageByNumberNearEnd`: ~0.05 ms; `openLowestTen`: 1.69 ms; see PRs `#301`, `#302`, `#304`, `#305`, `#312`, `#314`, `#315`, `#316` and [v1-vs-v2-remeasurement.md](v1-vs-v2-remeasurement.md) §8).
- **Decided in `apackdev/hardwood#202` (merged, stage 5):** Closure reads are in — the page copy is borrowed for the length of the call, with early stop and a seek. A borrow that outlives the call is declined (`apackdev/hardwood#192`).

#### Ask 4 — Cursor Lifecycle & Change-Feed Retention Semantics (`api-decisions.md` §14)
- **What `eb8bb89` provides:** `Snap::cursor(name) -> Result<Option<Seq>, Error>` (reads one cursor name), `Tx::advance(name, after: Option<Seq>, seq: Seq) -> Result<(), Error>` (returning `Error::CursorMoved` or `Error::NotInHistory`), `Tx::reads_from() -> Result<Seq, Error>`, `Tx::holds(seq) -> Result<bool, Error>`, and `Db::changes(after) -> Result<Option<Vec<(Seq, Ranges)>>, Error>`.
- **What `elmdb` needs:**
  1. Explicit cursor deletion/reset support for `admin.resetCursor(name)` alongside normal CAS advance (`after = Some(read_seq)`).
  2. Clarity on journal payload scope so `elmdb` knows whether to store compact entity/relation delta records in its own `feed` tree.
- **Decided in `apackdev/hardwood#202` (merged, stage 5):** Cursor delete is in, `Tx::cursor(name)` and `cursors()` / `trees()` listing (excluding `0x00` kernel trees) are in, and `Tx::seq()` + `Seq::to_be_bytes` / `Seq::from_be_bytes` are in. The journal keeps `(Seq, Ranges)` only, and a payload hook is declined; `elmdb` keeps its own `feed` tree written in the same commit as the change it records (pruned on `elmdb`'s side against `min(cursors())` and a background maintenance cap; see `api-decisions.md` §14).

#### Ask 5 — Read-Only Open, Storage Telemetry, Vacuum, and Hot Backup (`api-decisions.md` §5, §10, §16)
- **What `eb8bb89` provides:** `Db::open(path)`, `Db::restored() -> Option<Commit>`, `Db::read_kept` (non-expiring snapshot suitable for backup reads), `Db::load()` + `Tx::load()` + `Tx::plant()` (atomic tree replacement, exercised in `#212` and `#219`), `ReadOnly::open` (`#263`), and `Db::checkpoint_failed()`.
- **What `elmdb` needs:**
  1. **Read-only open mode** (`open({ readOnly: true })`) that refuses writes cleanly, refuses when no database exists (`NO_DATABASE`), and works on both writable and unwritable/read-only mounts (`read_only_mount.rs`).
  2. **Physical storage telemetry** for `admin.stats()`.
  3. **On-demand space reclamation / vacuum trigger** (for future `Db::vacuum` wiring) and a documented **hot-backup contract**.
- **Decided in `apackdev/hardwood#202` (merged, stage 5 unless noted):**
  - Read-only open: refused where there is no database (`NO_DATABASE`); on a writable directory it attaches, refuses writes, and writes only reader slots; on an unwritable directory it recovers into memory with no slot.
  - `stat` provides the numbers for `admin.stats()`: **file length, pages kept, free and waiting, journal length, and readers**.
  - The proposed `Db::vacuum` was left out of the [accepted contract](#42-accepted-contract-for-v3).
  - Hot backup is `Db::read_kept` + export.

#### Ask 6 — Write-Path Spike Additions (`apackdev/hardwood#204`, all 10 points decided in `#202`)
- **Decided in `apackdev/hardwood#202` (stage 5; `hardwood/docs/plan.md`, *"What v3's write path asks besides"*):**
  - Owned `Db::begin` unit (read snapshot -> first-write upgrade, imperative savepoints, commit/abort, empty-write skip, double-write refusal).
  - Concurrent read snapshot beside an open write, `Tx::cursor(name)` + `cursors()` / `trees()` (filtering `0x00` kernel trees).
  - `Tx::seq()` and order-preserving `Seq::to_be_bytes` / `Seq::from_be_bytes`.
  - Matchable `#[non_exhaustive]` `hardwood::Error` variants (without re-exporting kernel error types).
  - `Ranges::maintains` skip at upgrade for index-answer units and catalog-based stamp fallback for absent/empty trees and `Ranges::of_catalog()`.

---

### 4.2 Accepted contract for v3

Elmdb v3 accepts **Hardwood format 8 and the 4 KiB creation default**. [Elmdb #382](https://github.com/apackdev/elmdb/pull/382) recorded the design decision. The integration revision above adds the exact catalog check needed to implement it. Elmdb needs no further API or file-format change for this scope. Hardwood's owner decides stage 5 separately. The format freezes when v3 ships.

**Opening a database.** Read the elmdb metadata. If it is missing, `Snap::has_user_trees` distinguishes a fresh store from a foreign catalog. Before creating anything, reread the metadata under the writer. If another opener initialized the store, use the existing metadata checks. Otherwise require `Tx::started_with_user_trees` to return false. Only the kernel's epoch history is exempt. Empty named trees and cursor state count. A conservative change query cannot establish emptiness. Read-only opens include journal replay and never initialize.

**Page size.** Existing databases keep the size in the header. Elmdb exposes no creation knob and keeps the [900-byte covering limit](clustering-and-covering.md). The [Hardwood comparison](https://github.com/apackdev/hardwood/blob/7a893f7d/docs/track.md#L4541-L4569) found that 16 KiB saved one level at two million short keys but increased a cold point read from 20 to 64 KiB and a single-key commit from 24 to 80 KiB. Test 8 KiB first if a representative workload larger than memory demonstrates a branch-read bottleneck. A separate branch-page size would need new allocator and recovery support.

**Read and write behavior**

- Hardwood validates a lazy upgrade after acquiring the writer and checking the original reader. An unchanged head skips the history scan while preserving savepoints. A tracked native cursor lookup depends on the requested pin and its elmdb envelope. The adapter never opens a reserved tree.
- Read-only verification distinguishes the checkpoint walked (`Verified.seq`) from the replayed snapshot (`Verified.visible`). A report's page count belongs to the checkpoint.
- Sorted `get_many_with` batches share descents (#273). Direct `get_with` and `scan_with` callbacks can borrow inline bytes (#274). Overflow assembly and actor transfers can still allocate. One actor thread does every write. The thread that opened the database reads for itself. What any other thread reads, a backup included, is served by up to four reader threads (`MAX_READER_THREADS`), each with its own `Db`. A read-only handle has no such threads: its actor serves those reads.
- A tracked read overlapping a maintenance change can receive `WRITE_CONFLICT` on upgrade. A maintenance marker does not remove a dependency. Retry only where the entire operation is safe to replay. The [apack-state commit path](https://github.com/apackdev/apack-state/blob/634de9ed/host/index.ts#L1476-L1498) can stop on a failed commit.
- Elmdb owns the tree manifest and cursor envelopes, checks native cursors with `Snap::cursor` and uses `Db::changes_floor` for feed maintenance. [API decisions §14](api-decisions.md) describes the deletion watermark and retention policy.
- `Db::restored` reports recovery. `Tx::load`, `drop_tree` and `plant` support atomic replacement. Durability receipts use `Db::durable` and `Db::wait_durable`.

**Maintenance and observability**

- `admin.stats()` reports the header page size. A writable handle samples reusable pages separately via `Db::stat`. A read-only handle reports `null` for this unavailable count. `Snap::read_counts` separates whole-page, partial and overflow copies. These counters cannot establish physical I/O.
- Writable sources use `Db::read_kept` for backup. Read-only sources use `ReadOnly::read` and can expire during checkpoint turnover. Elmdb exports into a new database. There is no on-demand Hardwood vacuum.
- Hardwood provides physical `verify`. Elmdb's `check()` continues to check logical rows and indexes. It gives no assurance about all pages of the file.
- Hardwood format 8, elmdb database version 10 and dump version 4 are independent. See [Moving data to v3](api-decisions.md#moving-data-to-v3) for import and rollback.

**Upgrade check.** Keep `maintenance_heap_bounds` at 256 bytes per additional entity. Between Hardwood #460 and the fix in #475 the engine retained up to 8 MiB of page buffers after a write. The full rebuild at `ee89f428` grew by 296 bytes per entity. Recheck the release fixture on each pin.

---

## 5. Summary of Cross-Repo Decisions Referenced

- **§2 (`WRITE_CONFLICT` census & caller contract):** Closed in [apackdev/apack-state#165](https://github.com/apackdev/apack-state/pull/165) (historical caller census).
- **§14 (projection cursor ownership):** Closed in [api-decisions.md](api-decisions.md) §14 (no lease in `elmdb`; `Tx::advance` CAS + same-unit read requirement + direct `Tx::reads_from()` + rename to `cursor(name)`; single-consumer enforcement and bounded silent retry in `apack-host`/`apack-sdk`).
- [Filtered Top-K #303](https://github.com/apackdev/elmdb/issues/303). [#378](https://github.com/apackdev/elmdb/pull/378) added snapshot counts and a bounded fallback for skew to the planner introduced in #316. See section 2.5.
- [PageRank convergence and order writes #306](https://github.com/apackdev/elmdb/issues/306). [#375](https://github.com/apackdev/elmdb/pull/375) added the global L1 budget. [#380](https://github.com/apackdev/elmdb/pull/380) added score cells for `TAG_ORDER`. Both apply to new and rebuilt indexes.
- [PageRank queue ordering #313](https://github.com/apackdev/elmdb/issues/313). [#379](https://github.com/apackdev/elmdb/pull/379) prioritizes large residuals during partial drains. `TAG_DIRTY` sorts by decreasing magnitude (32 buckets per octave), then entity key. These buckets affect work order only.

### 5.1 PageRank convergence and compatibility

With damping `α = 0.85`, residual mass `R = Σ|r(v)|` and estimate sum `S = Σx(v)`, the normalized L1 error is at most `2R / ((1 − α) S)` for a nonempty graph with positive `S`. The incremental drain stops at `R ≤ 1e-5 (1 − α) S / 2` or when it has exhausted the caller's push limit. Queued nodes retain their residuals so later mutations can resume work. A settled index reports zero **pending** residual mass and needs no maintenance write. The exact unnormalized error bound remains available through `l1_error_bound`.

The queue holds nodes above a local threshold of `1e-7`. This is below `tolerance (1 − α)² / (2 + tolerance)`, which ensures that an empty queue meets the global budget even when every node is dangling. For a complete queue with residuals of both signs and at least one outgoing transition, the indexed heap uses cyclic entity-key order so contributions can cancel before the next push. Other queues use the largest absolute residual first. A queue of sinks has no mass to propagate, so the largest change can settle the index in a single push regardless of insertion order.

An eager rebuild performs at most `min(500 × node_count, 1,000,000)` pushes. It sums a single outgoing self-loop as a geometric series and checks the same fixed-point budget before stopping early. `Ready` means the index is queryable. A rebuild that reaches the cap can still have pending residuals. Background maintenance resumes from the stored queue, and `flush()` drives it to convergence.

The 24-byte `TAG_META` prefix holds damping, local threshold and node count. Indexes with a global budget append a signed 128-bit little-endian fixed-point balance with 48 fractional bits. Each node contributes its absolute residual rounded up minus its share of the allowed budget rounded down. Changes to nodes and the balance commit together. Integer differences prevent drift across drains and updates. The index checker independently recomputes the balance.

Reads, updates and drains preserve the stored layout. A rebuild replaces the whole index. Every layout uses 17-byte order keys containing the indexed score and entity key. The three earlier supported layouts store an exact score and a 24-byte node.

The out weight of a node is kept by adding and subtracting, so that a changed link does not cost a read of all the others. Sums of whole weights are exact. Where a sum had to be rounded, in any layout, the node takes 40 bytes and ends with its indexed score and a bound on that error. Once the bound passes `1e-10` of the out weight, the next change of a link reads all of them again.

| Rank metadata | Dirty key (including tag) | When written | Reader compatibility |
| --- | --- | --- | --- |
| 24 bytes, per-node threshold | 9 bytes, entity key | Existing threshold indexes | All supported readers |
| 40 bytes, global budget | 9 bytes, entity key | Existing unversioned budget indexes | Requires a reader with global budget support |
| 41 bytes, global budget and v1 tag | 11 bytes, inverted residual bucket then entity key | Existing bucketed indexes | Requires v1 for metadata and queue access |
| 49 bytes, v2 preview | 11 bytes, bucketed | Unmerged #380 preview only | Rebuild the index before use with v3 |
| 49 bytes plus 8 per occupied slot, v3. The tag is 3, or 4 until a drain has settled scores | 11 bytes, bucketed | New or rebuilt indexes | Requires a reader that understands `RankCellsV3Ready` |

[Score cells](../../crates/elmdb-projections/src/rank/cells.rs) round the sortable score to nine mantissa bits, a precision fixed by the format from the default tolerance. A correction inside a cell updates the node and preserves its original physical order key. An unmarked group supports direct Top-K and ordinal seeks. For marked groups, reads fetch exact scores in batches of 32 and keep the best remaining rows at the page boundary. Up to 64 reciprocal rank fusion contenders can share a prefix count and scan per marked cell.

In v3, a node stores the original physical score in eight extra bytes only while its current score differs. The metadata stores one little-endian u64 live count per set mask bit in increasing bit order. Cells that share a slot may add reads. Returning to the indexed score, crossing into a different cell or deleting a corrected node releases its count. The last release restores direct reads for that slot. The index checker recomputes the counts.

Creation and rebuild publish the cell index and the `RankCellsV3Ready` marker in the same transaction. The public index state is still `Ready`. Earlier query engines reject that marker before treating the physical keys as current scores. The unmerged v2 preview lacked both the marker and the counts, even on a freshly built index.

A reader that only understands 24- and 40-byte metadata can still scan v1 order keys directly, but fails when decoding v1 metadata. A successful ranking query alone cannot establish downgrade compatibility. Keep a backup from before creating or rebuilding a rank index if rollback is required.
