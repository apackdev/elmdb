# Design Note: Covering Indexes for Clustering, Selective `ext_id` in Postings, and Watch Strategy (`v3`)

- **Status:** Implemented & verified on `feat/elmdb-v3` (inline-capped `INCLUDE` + `previewField` + `storeExtId` + `QueryBuilder.preview()`, count-asserted in `crates/elmdb/tests/read_counts.rs`; original measurements taken on `hardwood` `34e1336`)
- **Tracking:** `spankyed/elmdb#299`
- **Aligned Decisions:**
  - Keep `EntityKey(u64)` as the primary key in `dbs.entities`; achieve thread/parent clustering via **inline-capped covering (`INCLUDE`) indexes** across all thread-open entity types (`Message`, `Block`, `BlockText`, `ToolEntry`, `MessageText`).
  - Keep every covering entry strictly under `hardwood`'s inline leaf-cell limit (`page_size / 4 = 1,024 B` at 4 KiB pages; cap = **`900 B`**), so covering scans never spill into overflow pages.
  - Put `ext_id` in postings **per index** (`Value`/`Order` default `true` with per-index opt-out; always `false` for `Text`, `Trigram`, `Vector`, `Rank`), acknowledging the ~2× posting-size / half-entries-per-leaf tradeoff on short-key `Value` indexes.
  - Keep `InvalidationIndex` for structured watches, use `hardwood::Db::{read_tracked, changes}` for closure watches, and defer incremental Top-K until after re-measuring (Section 3 approved).
- **Related Upstream Asks:**
  - `spankyed/hardwood#273` — Batched / resumed sorted descent (`k` sorted keys in one pass): built, wired as `KvRead::get_many_with`
  - `spankyed/hardwood#274` — Zero-copy closure-based point reads and scans: built, wired as `KvRead::{get_with, scan_with}`
  - `spankyed/hardwood#275` — Larger branch page fanout: decided 2026-12-17, the page stays 4 KiB (**not** assumed in any figure below)
  - `spankyed/hardwood#263` — Read-only open with in-memory journal replay (crash/SIGKILL durability requirement posted)

---

## 1. Clustering via Inline-Capped Covering (`INCLUDE`) Indexes

### 1.1 Fork Semantics (Settled) & Why We Keep `EntityKey(u64)`

**Settled question — can a `Message` be `CONTAINS`-ed by more than one `Thread` (forks)?**
**No.** Verified in `apack`'s `default-setup` thread fork path (`threads/be/system.ts` -> `repository/index.ts::copyMessagesUpTo` -> `chatCommands.addMessage({ threadId: targetThreadId, ... })`): forking a thread **copies** messages (and their `Block` children) into brand-new entities owned exclusively by `targetThreadId`. A `Message` belongs to exactly one `Thread`, and every `Block`, `BlockText`, `ToolEntry`, and `MessageText` belongs to exactly one `Message` (and therefore one `Thread`).

Materializing `threadId` directly on `Message` and its child entities cleanly clusters the entire thread without putting covering payloads on graph edges, while keeping `EntityKey(u64)` stable in `dbs.entities` (avoiding cascading key rewrites on reparent/move and preserving 2-lookup `get(id)`).

### 1.2 Hardwood Inline Leaf Limit (`page_size / 4 = 1,024 B`) & Covering Value Layout

In `hardwood` (`hardwood_format::leaf::Limits::of(page)`), a leaf cell holds at most **`page_size / 4` = `1,024 B`** of value bytes inline at 4 KiB pages; any value `> 1,024 B` spills in its entirety into dedicated 4 KiB overflow pages (`Store::write_spilled` / `Store::read_spilled`). (`elmdb`'s `INLINE_BLOB_THRESHOLD = 4 KiB` is `elmdb`'s primary-row blob threshold, **not** `hardwood`'s leaf-cell inline limit.)

Because a median `apack` assistant reply is **1.5–2.5 KiB**, storing full `text` unconditionally inside a covering entry would spill **every median message** out of the leaf into overflow pages — turning a 100-message range scan into 100 separate overflow page reads AND duplicating/rewriting overflow pages on every streaming fold.

#### Concrete Covering Entry Rule: `COVERING_INLINE_LIMIT = 900 B`

Extend `IndexKind::Value` in `elmdb-engine::catalog`:

```rust
IndexKind::Value {
    fields: Vec<FieldId>,
    unique: bool,
    /// Non-key fields projected into the `TAG_MAIN` covering value (subject to `COVERING_INLINE_LIMIT`).
    include: Vec<FieldId>,
    /// Optional large text field stored inline only when total covering value <= COVERING_INLINE_LIMIT (900 B);
    /// otherwise replaced by a 1-byte `ReadFromPrimary` marker (and optional bounded UTF-8 preview <= 256 B).
    preview_field: Option<(FieldId, u16)>,
    /// When true, the posting value stores `ext_id` (always true when `!include.is_empty()`).
    store_ext_id: bool,
}
```

#### On-Disk `TAG_MAIN` Entry Layout (`crates/elmdb-projections/src/value/covering.rs`)
- **Key (unchanged):**
  ```text
  TAG_MAIN (0x01) || encode_compound(key_fields) || EntityKey(8B BE)
  ```
- **Value (strictly `<= 900 B`, zero hardwood spills!):**
  - `!store_ext_id && include.is_empty()`: empty `""` (0 B).
  - `store_ext_id && include.is_empty()`: `ext_id_bytes` (~26 B for ULID).
  - `!include.is_empty()` (covering index):
    ```text
    flags(1B: bit0 = covering_v1, bit1 = has_deferred_fields)
      || ext_id_len(u16 LE) || ext_id_bytes
      || packed_inline_fields (compact FieldDir + values)
    ```
    - **Short messages (user prompts, placeholders, short replies where total entry `<= 900 B`, i.e. `text <= ~700 B`):** every `include` field (including full `text`) is stored inline (`has_deferred_fields = 0`). Served **100% from the covering scan, 0 primary lookups, 0 spills**.
    - **Median/long messages (where full covering entry would exceed `900 B`):** all non-text metadata fields (`sender`, `timestamp`, `status`, `responseTimestamp`, `forkable`, `isCommand`, `command`, `autoHide`, `asUser`, `compacted`, etc. — ~155 B) + `ext_id` (26 B) + optional 256 B UTF-8 preview (~440 B total, well under `900 B`!) are stored inline, and `text` carries a 1-byte `ReadFromPrimary` marker (`has_deferred_fields = 1`).
      - **Metadata / thread-preview / virtualized-list reads:** **0 primary lookups, 0 spills**.
      - **Full-text reads of a `has_deferred_fields = 1` row:** reads `text` from primary `dbs.entities` (or `dbs.blobs` if `> 4 KiB`) on demand, sorted and batched through `get_many_with`.
      - **Zero spill duplication & zero spill rewrites on streaming folds!**

### 1.3 Whole Thread Open Across All 3 Queries (`messages` + `childrenOfMessages` + `textOf`)

Opening a thread in `apack` (`default-setup` `threads/be/repository/index.ts::messagesOfThread`) runs **three** query groups:
1. **`messages`:** `Thread -[CONTAINS]-> Message` (`messagePickFields`)
2. **`childrenOfMessages`:** `Message -[has_block]-> Block` (`type`, `props`; note `BLOCK_DETAILS` / `entryDetails` is already stored separately on `Block` and omitted from thread open), plus `Block -[has_text]-> BlockText` and `Block -[has_entry]-> ToolEntry` (only present during active streaming turns before `compactMessageBlock`)
3. **`textOf`:** `Message -[has_message_text]-> MessageText` (only present during active streaming turns before `finalize`)

Clustering only `Message` would still leave `childrenOfMessages` and `textOf` doing hundreds of per-message `ext_id` lookups + `adj_out` scans + scattered `Block` row gets (measured below: **410 `entity_gets` + 207 `ext_id_gets` + 210 `hw_scans`** for 100 messages + 100 blocks!).

#### Clustering Plan for All Thread-Open Types

All 5 types carry `threadId` and declare inline-capped (`<= 900 B`) covering `Value` indexes:

| Type | Covering Index Key | `include` Fields | Typical Entry Size | Finished Thread Scan Cost |
| :--- | :--- | :--- | :---: | :--- |
| `Message` | `["threadId", "timestamp"]` *(or `["threadId", "orderKey"]`)* | metadata pick fields (+ full `text` if `<= 900 B`, else 256 B preview + `ReadFromPrimary`) | ~181–580 B (inline) | 1 range scan (`8–15` pages, 0 spills) |
| `Block` | `["threadId", "messageId", "idx"]` | `["type", "props"]` (omits `BLOCK_DETAILS`, capped `<= 900 B`) | ~380 B (100% inline) | 1 range scan (`13` pages, 0 spills, 0 primary gets) |
| `BlockText` | `["threadId", "blockId", "at"]` | `["text"]` (capped `<= 900 B`) | 0 rows when finished | 1 O(log n) empty range probe (`1` page) |
| `ToolEntry` | `["threadId", "blockId", "entryId"]` | `["entry"]` (omits `details.output`, capped `<= 900 B`) | 0 rows when finished | 1 O(log n) empty range probe (`1` page) |
| `MessageText` | `["threadId", "messageId", "at"]` | `["text"]` (capped `<= 900 B`) | 0 rows when finished | 1 O(log n) empty range probe (`1` page) |

> **Ordering note (`CONTAINS` edge `rel_key` & `relinkQueuedToEnd`):** `apack` currently relies on `CONTAINS` edge insertion order (`rel_key`) when queued messages are relinked to the end of a thread (`relinkQueuedToEnd`). Switching the thread-open query from `CONTAINS` traversal to a covering index scan on `Message` requires updating the message's sort key (`timestamp` or monotonic per-thread `orderKey`) in the same relink transaction so index order matches edge order.

#### Historical page estimates (`34e1336`, 4 KiB pages, cold reader cache)

Measured on a database with **20 interleaved threads × 100 messages + 100 blocks** (2,000 messages + 2,000 blocks total, round-robin interleaved so the target thread's rows are genuinely scattered in `dbs.entities`), reopening a fresh `hardwood::Db` before every measurement so the reader page cache (`kept`) is 100% cold.

> The table combines measured whole-page copies (`Snap::pages_read`) with estimated spill pages assuming incompressible values and one overflow extent per long message. Partial copies and compression can change the actual byte count. Device reads depend on filesystem caching.

| Scenario (100 messages + 100 `Block`s + 3 child checks, ONE `read_scoped` snapshot) | `snapshots` | `actor_hops` | `hw_scans` | `ext_id_gets` | `entity_gets` | `tree_pages` (`Snap::pages_read`) | `spill_pages` (`>1 KiB`) | **Estimated 4 KiB pages** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Today (unclustered baseline):** 100 × 2 KiB median msgs + 100 blocks (3 queries in `read_scoped`) | 1 | 0 | 210 | 207 | 410 | 138 | 100 | **238** |
| **Rejected (uncapped full-text covering, msgs only):** 100 × 2 KiB msgs | 1 | 0 | 1 | 0 | 0 | 3 | **100** | **103** *(+100 dup spill pages on disk)* |
| **Proposed (capped `<= 900 B`, preview/viewport whole open):** 100 × 2 KiB msgs + 100 blocks + 3 empty child probes | 1 | 0 | **5** | **0** | **0** | 29 | **0** | **29** *(8.2× fewer pages)* |
| **Proposed (capped `<= 900 B`, preview/viewport whole open):** 50 × 400 B + 50 × 2 KiB msgs + 100 blocks + 3 child probes | 1 | 0 | **5** | **0** | **0** | 31 | **0** | **31** |
| **Proposed (capped `<= 900 B`, eager full-text whole open):** 100 × 2 KiB msgs + 100 blocks + 3 child probes | 1 | 0 | **5** | **0** | **100** *(long msgs only)* | 49 | 100 | **149** *(all 100 blocks inline; 0 `ext_id` gets)* |
| **Proposed (capped `<= 900 B`, eager full-text whole open):** 50 × 400 B + 50 × 2 KiB msgs + 100 blocks + 3 child probes | 1 | 0 | **5** | **0** | **50** *(long msgs only)* | 54 | 50 | **104** *(short msgs + all blocks inline)* |

**Check the encoded bytes.** A deferred text field needs a primary lookup. Hardwood tests the encoded value against a quarter page, so compressible text can fit inline. In the [current regression](../../crates/elmdb/tests/read_counts.rs) repeated and varied text each required 86 whole pages on one local run. Only the varied case needed overflow copies (50 calls, 94,422 bytes). The preview avoided both primary lookups and overflow copies in both cases.

A separate local comparison at elmdb `f5e388c1` used the same thread layout with varied 2,000-byte bodies, 50 long and 50 short in the eager read. The counters below measure copies from the data file on a reopened handle, and writes to that file averaged over 20 one-character patches on different threads. They exclude the journal, synchronization and device caching. Each configuration ran once. Treat the figures as workload evidence, not thresholds.

| Page size | Preview, KiB copied | Eager, whole pages | Eager, overflow calls | Eager, KiB copied | KiB written per patch |
|---|---:|---:|---:|---:|---:|
| 4 KiB | 124 | 86 | 50 | 436.2 | 36.8 |
| 8 KiB | 160 | 74 | 0 | 592 | 66.4 |
| 16 KiB | 176 | 62 | 0 | 992 | 114.4 |

Larger pages eliminated these overflow calls while increasing bytes copied and written. Keep the preview covered and fetch visible bodies in sorted batches.

### 1.4 Historical Write Amplification on `hardwood` (`34e1336`, 4 KiB pages)

All counts below are **exact measured 4 KiB pages modified/appended in `hardwood`'s `data` file per commit** (diffing `data` before vs. after each synced commit on current `hardwood` with 4 KiB pages — **no assumed fanout and no `#275` 16 KiB branch-page projection**).

#### A. Baseline `elmdb` Commits WITHOUT Covering Index (1,000–2,000 existing messages)

| Operation | `Value`-only Schema (`by_status`) | Full `apack` `Message` Schema (`by_status` + BM25F `Text` + `Trigram`) |
| :--- | :---: | :---: |
| `Create(Message, 400 B)` + `Link(CONTAINS)` | **25 pages** (100 KiB) | **238 pages** (952 KiB) |
| `Create(Message, 2,000 B median)` + `Link(CONTAINS)` | **27 pages** (108 KiB) | **329 pages** (1,316 KiB) |
| `Create(Message, 6,000 B blob)` + `Link(CONTAINS)` | **27 pages** (108 KiB) | **406 pages** (1,624 KiB) |
| Streaming fold `Patch(text -> 500 B)` | **11 pages** (44 KiB) | **246 pages** (984 KiB) |
| Streaming fold `Patch(text -> 1,500 B)` | **11 pages** (44 KiB) | **243 pages** (972 KiB) |
| Streaming fold `Patch(text -> 2,500 B)` | **12 pages** (48 KiB) | **248 pages** (992 KiB) |

*(Note: in full `apack` schema, >90% of written pages come from `Message.text`'s BM25F `Text` and `Trigram` inverted indexes.)*

#### B. Marginal Pages Added by the Covering Index in the Same Commit (Measured on `hardwood` `34e1336`, 2,000-row trees)

| Covering Design | Marginal Pages on Insert (`+delta`) | Marginal Pages on Streaming Fold (`+delta`) | Spill Pages Duplicated on Disk | Notes |
| :--- | :---: | :---: | :---: | :--- |
| **Inline-capped (`<= 900 B`), metadata-only when `> 900 B`** | **+5 pages** (+20 KiB) | **+0 pages** once `text > 700 B` *(+5 pages while `<= 700 B`)* | **0** | **Recommended:** once a streaming reply crosses ~700 B, subsequent folds rewrite primary `entities` only and do **not** touch the covering entry at all (+0 pages/fold!). |
| **Inline-capped (`<= 900 B`), 256 B preview when `> 900 B`** | **+5 pages** (+20 KiB) | **+0 pages** once first 256 B stabilizes *(+5 pages if preview changes)* | **0** | Also **+0 pages/fold** after the first 256 B of streaming text is written (append-only turns never change the first 256 B!). |
| **Uncapped full-text covering (2,180–2,680 B, rejected)** | **+3 pages** (+12 KiB, incl. 1 spill page) | **+3 pages** (+12 KiB, rewrites spill page every fold!) | **1 page / msg** | Looks cheap in B-tree pages only because leaf holds a 30 B `Spill` pointer — actually rewrites overflow page every fold AND forces 100 overflow page reads on scan. |
| **Uncapped full-text covering (4,500 B, rejected)** | **+5 pages** (+20 KiB, incl. 2 spill pages) | **+5 pages** (+20 KiB, rewrites 2 spill pages every fold!) | **2 pages / msg** | Unbounded spill write amplification as text grows. |

Relative to a full `apack` `Message` insert (`329 pages`), the inline-capped covering index adds **+5 pages (+1.5%)** on insert, **+0 pages (+0.0%)** on intermediate streaming folds once the first 256 B / 700 B is written, and **+5 pages once** on the finalization commit that transitions `status` / `responseTimestamp` to finished.

### 1.5 Single-Writer Invariant & `check` Parity

Because a covering entry stores a second copy of selected primary fields:
1. **Single authoritative writer:** One projection update path (`elmdb-projections::value::apply_entity_delta`) writes or updates the covering entry atomically inside the **same** write transaction as `dbs.entities`, directly from the committed `EntityDelta` (`before`/`after` `PackedRow`). No other code path writes to `TAG_MAIN` covering entries.
2. **Full parity verification in `Database::check`:** `elmdb-projections::value::check` is extended to decode every `TAG_MAIN` covering entry and compare its `ext_id`, `has_deferred_fields` bit, and every included/preview field value **byte-for-byte** against the live primary row in `dbs.entities` (flagging missing, orphan, or drifted covering values).

### 1.6 Required Whole-Open Count Assertions (`crates/elmdb/tests/read_counts.rs`)

- **Baseline (added now in `read_counts.rs`):** 100 median 2 KiB messages + 100 `Block`s + `MessageText` check across interleaved threads in ONE `db.read_scoped(...)` asserts `snapshots == 1`, `actor_hops == 0`, and records baseline `pages_read`, `hw_scans`, `ext_id_gets`, and `entity_gets`.
- **Target (enforced once covering indexes land):**
  - Whole thread open (preview/viewport mode, 100 median 2 KiB msgs + 100 blocks + 3 child probes):
    - `snapshots == 1`, `actor_hops == 0`
    - `hw_scans == 10` (5 single-probe aux spillover checks + 5 bounded range scans: `Message`, `Block`, and 3 empty child probes), `hw_scan_rows == 200` (exact, 0 overshoot)
    - `ext_id_gets == 0`, `entity_gets == 0`
    - `pages_read <= 40` (measured `36` tree pages, `0` spill pages)
  - Whole thread open (eager full text, 50 short 400 B + 50 median 2 KiB msgs + 100 blocks + 3 child probes):
    - `snapshots == 1`, `actor_hops == 0`
    - `hw_scans == 10`, `hw_scan_rows == 200`, `ext_id_gets == 0`, `entity_gets == 50` (0 for short msgs, 0 for blocks, 1 per >900 B msg)
    - `pages_read <= 115` (measured `91`; `Snap::pages_read()` counts tree pages alone, so the `50` pages the long messages' text lies in are not among them)

---

## 2. Selective `ext_id` in Postings — Per-Index Audit of `apack` (Condition D)

Storing `ext_id` (~26 B ULID) in an index posting eliminates the `EntityKey -> ext_id` lookup in `dbs.entities` for `ids()` queries and covering `rows()` queries (today `index_query_ids(hot=50)` pays `50 entity_gets` and `page_near_end(10)` pays `10 entity_gets` solely to read `RowHeader.ext_id`).

### 2.1 Honest Leaf-Density Tradeoff (Measured on `hardwood` `34e1336`)

Today a `Value` index posting is a key with an **empty (0 B) value**. Adding a 26 B ULID `ext_id` to the value roughly **doubles the entry size and halves the entries per leaf** for short-key `Value` indexes:

- **Measured on 2,000 short-key `Value` postings** (17 B key = `1 B tag + 8 B i64 + 8 B EntityKey`):
  - `0 B` value: **10 pages** (~200 postings / 4 KiB leaf)
  - `26 B` ULID value: **22 pages** (~91 postings / 4 KiB leaf) -> **2.20× leaf pages** (halves entries per leaf).
- **Measured on 2,000 long-key `Value` postings** (43 B key = `1 B tag + 26 B ULID + 8 B seq + 8 B EntityKey`):
  - `0 B` value: **21 pages**
  - `26 B` ULID value: **28 pages** -> **1.33× leaf pages**.

For `Value` and `Order` indexes (1 posting per entity, small compared to `entities`/`Text`/`Trigram`), doubling the index leaf count is an overwhelmingly positive trade against eliminating `K` random primary-row lookups on every `.ids()` or covering query — **and** any high-fanout or space-sensitive `Value` index can opt out via `store_ext_id: false`. For `Text`, `Trigram`, `Vector`, and `Rank` (dozens to hundreds of postings per document), `store_ext_id` is **always `false`**.

### 2.2 Complete Audit of `apack`'s Real Indexes

Extracted from `apack` `default-setup`'s `apack.json`, `@apackdev/sdk`'s `sdk-entities.ts`, and all `.ids()` call sites across `default-setup`:

| Type | Index Name / Field | Kind | Real `.ids()` / Covering Callers in `apack` | Decision (`store_ext_id`) | Rationale |
| :--- | :--- | :---: | :--- | :---: | :--- |
| *(all types)* | `contentKey` (SDK built-in) | `Value` | Content applier lookups by `contentKey` -> id/row | **YES** | Sparse 1 posting/row; eliminates primary lookup on `ids()`. |
| `Thread` | `pinned` | `Value` | Pinned threads list / filter | **YES** | Tiny cardinality; 0-row-read pinned `ids()`. |
| `Message` | `status` | `Value` | `threads/be/repository/index.ts:1064`: `query(Message).where('status', 'queued').linkedTo(CONTAINS, threadId).ids()` | **YES** | Directly serves hot `.ids()` query on queued-message relink. |
| `Message` | `search` (`text`) | `Text` | BM25F search (`searchMessages` -> `hits()`) | **NO** | Inverted postings; storing 26 B per term posting bloats index 4–6×. |
| `Message` | `substrings` (`text`) | `Trigram` | Substring / regex filter (`containing` / `matching`) | **NO** | Hundreds of trigram postings/msg; must stay compact `EntityKey(8B)` only. |
| `Block` | `type` | `Value` | Block filtering by type | **YES** | 1 posting/block; 0-row-read `ids()`. |
| `Note` | `title` | `Value` | Note lookup / ordering by title | **YES** | 1 posting/note; 0-row-read `ids()` and covering `rows(['title'])`. |
| `Note` | `linkTargets` | `Value` (multi-value) | Backlink resolution | **YES** *(opt-out available)* | Few links/note; 0-row-read backlink `.ids()`. |
| `Note` | `search` (`title: 3`, `content: 1`) | `Text` | Full-text search | **NO** | Inverted postings; keep compact. |
| `SearchIndex` | `folderId` | `Value` | Library folder -> search index lookup | **YES** | Tiny cardinality; 0-row-read `.ids()`. |
| `IndexedDoc` | `indexId` | `Value` | `library/be/search-index/repository.ts:66,109`: `indexedDocs(indexId).ids()` | **YES** | Directly serves `.ids()` bulk delete/reconcile queries. |
| `IndexedDoc` | `chunkKey` | `Value` | Chunk dedup / lookup | **YES** | 1 posting/chunk; 0-row-read lookup. |
| `IndexedDoc` | `documentId` | `Value` | `library/be/search-index/repository.ts:66`: `indexedDocs(indexId).where('documentId', docId).ids()` | **YES** | Directly serves `.ids()` on every document re-index/delete. |
| `IndexedDoc` | `embedding` | `Vector` | HNSW `near()` / `like()` | **NO** | Vector graph + top-K hits; K is tiny (10–50) and returns rows/scores. |
| `Action` / `Prompt` / `Document` / `Collection` | `label`, `category`, `name` | `Value` | SDK lookups | **YES** | Small catalog; 0-row-read `.ids()`. |
| `Document` | `search` (`name`, `tags`) | `Text` | Full-text search | **NO** | Inverted postings; keep compact. |
| *(any `Order` index)* | Locale collation indexes | `Order` | Paginated `orderBy(locale).ids()` | **YES** | 1 posting/entity; eliminates `N` row lookups on `ids()` pagination. |
| *(any `Rank` index)* | PageRank / graph rank | `Rank` | `ranked().ids()` | **NO** | Recomputed in batch; `K` is bounded. |

### 2.3 Summary Rule & Impact on `read_counts.rs`
- **Default `store_ext_id = true`** for `IndexKind::Value` and `IndexKind::Order`, with explicit **per-index opt-out** (`store_ext_id: false`) for high-fanout multi-value fields.
- **Always `store_ext_id = false`** for `IndexKind::Text`, `IndexKind::Trigram`, `IndexKind::Vector`, and `IndexKind::Rank`.
- Once implemented: `index_query_ids(hot=50)` drops from `entity_gets = 50` -> **`0`**, and `page_near_end(980..990/1000)` drops from `entity_gets = 10` -> **`0`**.

---

## 3. Watch Strategy (Approved)

- **Structured watches (`QuerySpec`):** Keep `elmdb-invalidation`'s `InvalidationIndex` (Tier 1 type/entity masks + Tier 2 stabbing range tree + Top-K watermarks).
  - **Enforced in CI today (`crates/elmdb/tests/read_counts.rs`):** A commit touching no watched range re-evaluates **0 watches** (`snapshots == 0, actor_hops == 0, pages_read == 0, entity_gets == 0`).
- **Closure / arbitrary read watches:** Use `hardwood::Db::read_tracked` at registration/re-evaluation time to record exact touched `(tree, key_range)` sets and match them against `hardwood::Db::changes(after)` on commit — zero bespoke shadow-tracking code needed in `elmdb`.
- **Incremental Top-K / membership delta patching:** **Deferred** until after re-measuring watch re-evaluation cost on hardwood's post-R1..R9 read path + zero-hop thread-local readers + covering indexes.

---

## 4. Integration with Upstream `hardwood` Asks

1. **Batched / resumed sorted descent (`spankyed/hardwood#273`):** `TerminalSpec::Rows` (`crates/elmdb-query/src/exec/terminal.rs`) already sorts and deduplicates uncached `EntityKey`s per 256-key batch in ascending order. Built: `TerminalSpec::Rows` reads each batch with one `KvRead::get_many_with` call.
2. **Closure reads and scans (#274).** `KvRead::{get_with, scan_with}` can borrow inline bytes on the direct path. Assembling overflow values and transferring rows through the actor may require allocations.
3. **Larger branch pages (`spankyed/hardwood#275`):** Decided 2026-12-17: the default page stays 4 KiB and the format does not change ([seam.md](seam.md) §4.2). No measurement above assumed otherwise.
4. **Read-only open with in-memory journal replay (`spankyed/hardwood#263`):** Unblocks read-only mounts (`EROFS`) without losing durable commits after a crash/SIGKILL prior to `close()`.
5. **Read accounting.** `Snap::pages_read()` counts whole-page copies. Use `Snap::read_counts()` to distinguish those bytes from partial and overflow copies. Elmdb's `op-counts` feature reports all three in `read_counts.rs`.
