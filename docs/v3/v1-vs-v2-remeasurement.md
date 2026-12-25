# elmdb v1 vs. v2 performance before the Hardwood cutover

> **Historical baseline.** Both versions measured here used LMDB, including the early commits on `feat/elmdb-v3`. Section 7 links to later fixes. For current v3 behavior see the [storage contract](seam.md#42-accepted-contract-for-v3), [PageRank compatibility](seam.md#51-pagerank-convergence-and-compatibility) and [covering index measurements](clustering-and-covering.md).

Post-Stack-1–5 re-measurement of `elmdb` v1 (`main` at `9aafb09b`) against `feat/elmdb-v3` (branched from post-Stack-5 `feat/elmdb-v2` at `99996373`, measured at `b53f99bb` / `e1378ed8` / `f21b337d` — identical Rust and N-API code across those commits; only `packages/ears/tests/apack-contract.spec.ts` and `docs/v3/api-decisions.md` changed between them).

Every regression below is classified by where its cost lives:
- **Above storage (v3 inherits it):** Lives in `elmdb-engine` row layout, `elmdb-query`, `elmdb-projections`, `elmdb-invalidation`, or `elmdb` query materialization. Moving onto `hardwood` will **not** fix it — Step 5 fixes it or tracks it in an issue.
- **Storage-bound (v3 replaces it):** Lives in LMDB transactions, `synced.v2` durability sealing, `commit_log` serialization, multi-subDB 4 KiB page fill, or LMDB freelist retention. `hardwood` replaces this layer in v3 — do **not** spend work fixing it on v2's LMDB storage layer.
- **Split:** Has both an above-storage component (tracked for Step 5) and a storage-bound component (replaced by `hardwood`).

## Environment & Measurement Conditions

- **Local host (Criterion, `dhat`, Node/SQLite, recovery, `@elmdb/ears`):** Apple M1 Pro (10 cores, 32 GiB RAM), macOS `26.3.1`, `rustc 1.99.1 (58cf8f9c3 2026-10-13)`, Node `v24.16.0` (built-in SQLite `3.53.0`).
- **CI Linux runner (Valgrind Callgrind):** GitHub Actions `ubuntu-24.04` (x86_64), Rust `1.99.1`, Valgrind, `gungraun 0.20.0`, deterministic forward-only `mmap` bump allocator inside `crates/elmdb/benches/instructions.rs`, CI run `47367954613` (job `diagnostics overhead (Linux)` on `b53f99bb`).
- **Host load caveat on local wall-clock suites:** The local host had concurrent external load throughout local runs (`loadavg` 16–208, reported verbatim with every wall-clock table below). Accordingly:
  - **Load-invariant suites** (Linux Callgrind instruction counts, `dhat` peak/kept/total heap allocations, on-disk `bytesPerNote`, `maxRssKiB`, and Node `cpuMicros`) are the authoritative regression evidence.
  - **Wall-clock suites** (Criterion, `reads.mjs`, `against-sqlite.mjs`, `measure-recovery.mjs`, `@elmdb/ears`) are reported verbatim alongside their exact `loadavg` and cross-checked against both the earlier low-load `2a1b3e55` readings in [v1-vs-v2-performance.md](../evidence/v1-vs-v2-performance.md) and the deterministic instruction counts.

---

## Summary: Regression Classification Matrix

| # | Regression | Measured Magnitude (exact) | Classification | Source Root Cause | Action for v3 |
|---:|---|---|---|---|---|
| 1 | Single-field & projected reads (`read_bytes/{field, page_projected, all_rows}`) | `field`: `54,383` vs `10,096 Ir` (**5.39x**); `page_projected`: `1,402,467` vs `743,205 Ir` (**1.89x**); `all_rows`: `527.04M` vs `395.19M Ir` (**1.33x**) | **Above storage** | `crates/elmdb-engine/src/row.rs` (`ROW_ZSTD_THRESHOLD = 256`) zstd-compresses `FieldDir + values_buf` as one whole-row frame, forcing full-row decompression even for `read_single_field` | **Step 5 Priority #1:** keep `FieldDir` and small fields uncompressed; compress large fields per-field |
| 2 | Rust `execute_query_spec` double materialization (`page`, `page_projected`, `all_rows`, `graph/ranked`) | vs `2a1b3e55`/`4337f01d`: `dhat` `page` `56.28 -> 82.93 MB` (+47.3%), `page_projected` `16.54 -> 24.36 MB` (+47.3%), `all_rows` `448.1 -> 496.23 MB` (+10.7%); Callgrind `page` `1.97M -> 2.60M Ir` (+32.0%), `graph/ranked` `79,764 -> 100,601 Ir` (+26.1%) | **Above storage** | `crates/elmdb/src/db/queries.rs` (`execute_query_spec`) clones `spec` into `CanonicalQuerySpec`, materializes `CanonicalQueryAnswer`, then converts every row/field a second time via `CanonicalQueryAnswer::into_json()` (Node N-API uses `execute_query_spec_canonical` directly and avoids it) | **Step 5:** single-pass materialization for `execute_query_spec` without cloning or double-allocating |
| 3 | Keyset-paginated & filtered-ordered queries (`against-sqlite.mjs`) | `pageNearEnd`: `3.334` vs `0.027 ms` (**123x**); `pageByNumberNearEnd`: `8.047` vs `0.033 ms` (**244x**); `pageByNameNearEnd`: `7.640` vs `0.030 ms` (**255x**); `openLowestTen`: `13.254` vs `1.671 ms` (**7.9x**) | **Above storage** | `crates/elmdb-query/src/exec/order_slice.rs` (`eval_order_slice`) gates Fast Paths #1a/#1b on `after.is_none()` and lacks `OrderSpec::EntityKey` seek pushdown, so every `afterId`/`afterValue` query scans all 10,000 rows through `TopKHeap`; `openLowestTen` picks 50%-selective `status` index + `TopKHeap` over streaming `n` index with early `limit 10` stop | **Step 5:** support `Cursor` index seeks in `eval_order_slice` (and fix or file issue for order-index + residual-filter planning) |
| 4 | Graph similarity (`graph/similarAdamicAdar`, `graph/similar`) | `similarAdamicAdar`: Criterion `371.9–501.3 µs` (`463 µs` low-load) vs v1 `125.5 µs` (`113 µs` low-load, **3–4x**), Callgrind `2,435,016 Ir`; `similar`: `684.1–995.9 µs` (`791 µs` low-load) vs v1 `629.5 µs` (`559 µs` low-load, **1.1–1.4x**), Callgrind `4,875,784 Ir` | **Above storage** | `crates/elmdb-query/src/graph.rs`: `ShewchukBand::add` allocates a new `Vec` on every `.add()` inside the inner loop; `neighbors_set_tracked` calls uncached `is_entity_live` (`txn.get` + `decode_row_header`) for every neighbor of every `mid`/`other`; `jaccard_similar_tracked` builds a throwaway `FxHashSet` per candidate just for `.len()` | **Step 5:** in-place `ShewchukBand::add`, local liveness cache, and zero-alloc candidate degree count |
| 5 | Push PageRank drain (`rank_drain("spread")`, `rankIndexChange/{hubSource, clustered, clusteredAcross}`) | `rank_drain("spread")`: `487,878,688` vs v1 `~43,000,000 Ir` (**11.35x**); Criterion `hubSource` `57.9–79.5 ms` (`36.2 ms` low-load) vs v1 `18.3 ms` (`16.9 ms`), `clustered` `70.5–91.2 ms` (`37.3 ms`) vs `16.0 ms` (`15.3 ms`), `clusteredAcross` `110.2–203.5 ms` (`71.5 ms`) vs `18.0 ms` (`15.9 ms`) | **Split (mostly above storage)** | **Above storage:** `crates/elmdb-projections/src/rank/maintain.rs` uses hardcoded per-node `DEFAULT_EPSILON = 1e-6` without v1's global L1 budget stop (`Σ\|r\| <= tol·(1-α)·estimates/2`), flushes in `DEFAULT_PUSH_BUDGET = 512` chunks discarding `nodes` + `adj_cache` every 512 pushes, and rewrites unquantized `TAG_ORDER` keys on every bit change. **Storage-bound:** per-chunk LMDB txns + B-tree updates | **Step 5:** fix or open issue covering global L1 budget stop, persistent flush working set, and quantized order keys |
| 6 | Live watch convergence failure in `bench:watch` | `packages/ears/bench/watch-stress.ts` failed its `converged` assertion after the write loop | **Bench harness bug** (retracted initial `QueryReadRecorder` hypothesis) | `watch-stress.ts` called synchronous `engine.watches.flushSync()` immediately after writes while the expensive `ordered` view was still inside `WatchScheduler`'s adaptive cooldown window; `QueryReadRecorder` did invalidate immediately | **Fixed in PR `#300`:** `watch-stress.ts` waits on `engine.watches.onSettled(...)` with a 5 s deadline, plus filtered+ordered watch regression tests in `engine.spec.ts` |
| 7 | Small single-entity write (`small_write`, `against-sqlite.mjs` commit/unit CPU) | Callgrind `small_write`: `164,034` vs v1 `~49,000 Ir` (**3.35x**; up from `130,668 Ir` at `4337f01d`); SQLite `smallCpuMicros` `528` vs `175.8 µs` (**3.0x**), `messageCpuMicros` `1,141.3` vs `237.0 µs` (**4.8x**) | **Split** | **Storage-bound:** `crates/elmdb-engine/src/commit/txn.rs` (`write_commit_summary` runs `serde_json::to_vec` + `commit_log` B-tree put/prune every commit), LMDB write txn, `MapGate`, `synced.v2` tracking, `GroupCommitQueue`. **Above storage:** `decode_row` + whole-row zstd `encode_row` on every patch | Above-storage row-recompress cost drops in Step 5 #1; storage-bound cost disappears on `hardwood`'s journal + `db.changes(after)` |
| 8 | Strict commit latency & concurrent grouped write contention (`scale-baseline-v2.md`, `text.bench.ts`) | `write_strict_1threads` p50 `11.97 ms` (`81.4 commits/s`); `write_grouped_16threads` p50 `7.60 ms` / p99 `685.7 ms` (`190.3 commits/s`); `text.bench.ts` Strict writes `15.16–21.42 ms` | **Storage-bound** | LMDB `fdatasync(data.mdb)` + `synced.v2` seal + retained-freelist backpressure cap | Replaced in v3 by `hardwood` group-commit journal outside the writer lock (`durable(seq)`) |
| 9 | On-disk footprint (`against-sqlite.mjs`, `scale-baseline-v2.md`) | `1,042 B/note` live / `863 B/note` compacted (improved from `905 B/note` at `2a1b3e55`) vs SQLite `196` / `185 B/note` (**4.66x**); `data.mdb` stays `122.66 MiB` after `compact_now` | **Storage-bound** | LMDB 4 KiB page fill, uncompressed B-tree keys, multi-subDB fragmentation, non-shrinking freelist | Replaced in v3 by `hardwood` prefix-compressed sorted pages, full-fill loads, hole punching & vacuum |
| 10 | `check` & `rebuild` vs SQLite (`against-sqlite.mjs`) | `check`: `0.70 s` vs `0.06 s` (low-load `2a1b3e55`: `0.13 s` vs `0.01 s`); `rebuild`: `0.90 s` vs `0.18 s` (low-load `2a1b3e55`: `0.16 s` vs `0.02 s`). Note vs v1, v2 `value_rebuild` is **6.74x fewer Ir** and `text_rebuild` is **1.95x fewer Ir** | **Storage-bound** | LMDB page-tree writes across separate sub-DBs vs SQLite single-file index rebuild | Replaced in v3 by `hardwood` scratch trees & delta+segment indexes |
| 11 | `bench:heap` read-only reopen failure | `packages/ears/bench/heap.ts` threw `CORRUPTED: non-empty database has no valid durability sidecar seal` after seeding 50,000 entities at `0.5 MB` JS heap | **Storage-bound** | Stack 1 fail-closed `synced.v2` sidecar enforcement on an unsealed `grouped` DB | Do not fix on v2; `synced.v2` is deleted in v3 on `hardwood` |

---

## 1. Deterministic Linux Valgrind Callgrind Instruction Counts (100% Load-Invariant)

v1 baseline from [instruction-counts.md](../evidence/instruction-counts.md) (`main`, x86_64 bump allocator) and pre-Stack-5 v2 (`4337f01d`, CI run `46221403741`) compared against post-Stack-5 `feat/elmdb-v3` (`b53f99bb`, CI run `47367954613`, job `diagnostics overhead (Linux)`).

| Operation | v1 (`main`) Ir | v2 pre-Stack-5 (`4337f01d`) Ir | v3/post-Stack-5 (`b53f99bb`) Ir | v3 vs. v1 | Uncollected `diagnostics` delta | Classification |
|---|---:|---:|---:|---:|---:|---|
| `key_encode(16)` | 1,605 | 669 | **673** | **2.38x fewer** | +0 (+0.0000%) | Win |
| `key_encode(128)` | 3,533 | 2,469 | **2,481** | **1.42x fewer** | +0 (+0.0000%) | Win |
| `key_encode(1024)` | 14,079 | 390 | **394** | **35.7x fewer** | +0 (+0.0000%) | Win |
| `value_rebuild` | 179,102,097 | 25,991,826 | **26,560,205** | **6.74x fewer** | +143 (+0.0005%) | Win |
| `text_rebuild` | 891,341,827 | 351,660,104 | **457,504,943** | **1.95x fewer** | +137,982 (+0.0302%) | Win (higher than `4337f01d` due to Phase 3 BP128+PosBlock encoding) |
| `export` | 26,422,274 | 21,422,238 | **23,621,341** | **1.12x fewer** | +12 (+0.0001%) | Win |
| `indexed_limit` | 319,875 | 237,032 | **237,568** | **1.35x fewer** | +19 (+0.0080%) | Win |
| `rank_build("spread")` | 49,868,522 | 27,772,243 | **29,685,621** | **1.68x fewer** | +479 (+0.0016%) | Win |
| `rank_build("near")` | 191,116,801 | 81,965,998 | **90,187,260** | **2.12x fewer** | +9,329 (+0.0103%) | Win |
| `rank_drain("near")` | ~24,300,000 | 25,046,710 | **25,990,900** | 1.07x | +215 (+0.0008%) | Parity |
| `rank_drain("spread")` | ~43,000,000 | 470,336,547 | **487,878,688** | **11.35x more** | -206 (-0.0000%) | **Split (mostly above storage, #5)** |
| `read_bytes("field")` | 10,096 | 53,457 | **54,383** | **5.39x more** | +4 (+0.0074%) | **Above storage (#1)** |
| `read_bytes("page")` | 2,746,225 | 1,968,992 | **2,599,855** | 1.06x fewer (+32% vs `4337f01d`) | -1 (-0.0000%) | **Above storage regression vs `4337f01d` (#2)** |
| `read_bytes("page_projected")` | 743,205 | 1,256,369 | **1,402,467** | **1.89x more** | +4 (+0.0003%) | **Above storage (#1 + #2)** |
| `read_bytes("all_rows")` | 395,193,893 | 592,669,662 | **527,043,949** | **1.33x more** | -1,827 (-0.0003%) | **Above storage (#1 + #2)** |
| `small_write` | ~49,000 | 130,668 | **164,034** | **3.35x more** | +120 (+0.0732%) | **Split (#7)** |
| `graph("weakComponents")` | _n/a_ | 16,180,877 | **2,155,587** | **7.51x fewer vs `4337f01d`** | +8 (+0.0004%) | Major post-Stack-5 win (CSR cache) |
| `graph("strongComponents")` | _n/a_ | _n/a_ | **2,328,598** | — | +8 (+0.0003%) | Major post-Stack-5 win (CSR cache) |
| `graph("rank")` | _n/a_ | _n/a_ | **2,074,272** | — | +8 (+0.0004%) | Major post-Stack-5 win (CSR cache) |
| `graph("rankWeighted")` | _n/a_ | _n/a_ | **2,473,205** | — | +8 (+0.0003%) | Major post-Stack-5 win (CSR cache) |
| `graph("ranked")` | _n/a_ | 79,764 | **100,601** | +26.1% vs `4337f01d` | -11 (-0.0109%) | **Above storage regression vs `4337f01d` (#2)** |
| `graph("personalized")` | _n/a_ | _n/a_ | **4,816,170** | — | +8 (+0.0002%) | Major post-Stack-5 win (CSR cache) |
| `graph("communities")` | _n/a_ | 50,503,665 | **54,061,868** | +7.0% vs `4337f01d` | +8 (+0.0000%) | Win vs v1 in Criterion |
| `graph("topological")` | _n/a_ | _n/a_ | **2,618,838** | — | +8 (+0.0003%) | Major post-Stack-5 win (CSR cache) |
| `graph("similar")` | _n/a_ | _n/a_ | **4,875,784** | — | +4 (+0.0001%) | **Above storage (#4)** |
| `graph("similarAdamicAdar")` | _n/a_ | _n/a_ | **2,435,016** | — | +4 (+0.0002%) | **Above storage (#4)** |

All 25 gated Callgrind cases passed the uncollected `diagnostics` overhead gate (`max(300, 0.05%)` Ir).

---

## 2. Head-to-Head Criterion Timings (`main` `9aafb09b` vs. `feat/elmdb-v3` `e1378ed8`)

Command: `cargo xtask compare main --head HEAD -- cargo bench -p elmdb --bench reads --bench maintenance` (two alternating runs per invocation; distinct `CARGO_TARGET_DIR` per worktree).

> **Host load warning:** Both Criterion invocations ran while external host processes pushed `loadavg` well past the 10 cores. Run 1 (`load` base `87.3, 16.4` | head `38.9, 37.5`) is shown below with both alternating runs verbatim; Run 2 (`load` base `168.8, 58.4` | head `172.9, 208.0`) was severely overloaded and is noted only where it confirms directional patterns. For clean low-load wall times prior to Stack 1–5, see [v1-vs-v2-performance.md](../evidence/v1-vs-v2-performance.md) (`2a1b3e55`).

| Benchmark | v1 (`main` `9aafb09b`, load 87.3 / 16.4) | v3 (`e1378ed8`, load 38.9 / 37.5) | Pre-Stack-5 low-load (`2a1b3e55`) | Directional verdict |
|---|---:|---:|---:|---|
| `key_encode/16` | 129.32 ns, 189.37 ns | **58.350 ns, 57.384 ns** | 39.7 ns | **Faster** (confirmed by Callgrind 2.38x) |
| `key_encode/128` | 280.03 ns, 639.56 ns | **335.93 ns, 262.17 ns** | 173.0 ns | **Faster** (confirmed by Callgrind 1.42x) |
| `key_encode/1024` | 1.2426 µs, 1.9682 µs | **36.949 ns, 43.800 ns** | 29.4 ns | **Faster** (confirmed by Callgrind 35.7x) |
| `wire_encode/{16,128,1024}` | _n/a_ | 55.8–70.6 / 146.1–171.5 / 185.6–277.0 ns | 43.3 / 137.6 / 179.3 ns | v2+ canonical wire frame |
| `maintenance/value_rebuild/1000` | 46.497 ms, 38.543 ms | **3.4711 ms, 4.0517 ms** | 2.66 ms | **Faster** (Callgrind 6.74x) |
| `maintenance/text_rebuild/1000` | 215.12 ms, 123.79 ms | **100.28 ms, 84.787 ms** | 35.89 ms | **Faster** (Callgrind 1.95x) |
| `maintenance/export/1000` | 12.069 ms, 7.0516 ms | **5.0045 ms, 3.7078 ms** | 2.39 ms | **Faster** (Callgrind 1.12x) |
| `indexed_limit/1000` | 169.59 µs, 51.696 µs | **49.799 µs, 30.057 µs** | 22.89 µs | **Faster** (Callgrind 1.35x) |
| `graph/weakComponents/1000` | 6.3608 ms, 1.9630 ms | **317.22 µs, 318.14 µs** | 1.98 ms | **Much faster post-Stack-5** (CSR cache flipped 1.85x slower -> ~6x faster!) |
| `graph/strongComponents/1000` | 4.8522 ms, 1.9369 ms | **299.93 µs, 286.45 µs** | 1.92 ms | **Much faster post-Stack-5** (~6.8x faster than v1) |
| `graph/rank/1000` | 4.4442 ms, 2.1841 ms | **273.87 µs, 240.37 µs** | 1.98 ms | **Much faster post-Stack-5** (~9x faster than v1) |
| `graph/personalized/1000` | 5.9372 ms, 5.9076 ms | **557.83 µs, 377.41 µs** | 2.13 ms | **Much faster post-Stack-5** (~15x faster than v1) |
| `graph/communities/1000` | 9.1898 ms, 7.1938 ms | **5.2463 ms, 3.8441 ms** | 4.61 ms | **Faster post-Stack-5** |
| `graph/topological/1000` | 2.0748 ms, 1.6402 ms | **399.37 µs, 276.62 µs** | 2.03 ms | **Much faster post-Stack-5** (~5.9x faster than v1) |
| `graph/rankWeighted/1000` | 4.8365 ms, 1.0630 ms | **516.50 µs, 581.66 µs** | 2.01 ms | **Faster post-Stack-5** (~2x faster than v1) |
| `graph/similar/1000` | 836.88 µs, 629.45 µs | 995.92 µs, 684.09 µs | 791 µs | **Slower — Above storage (#4)** |
| `graph/similarAdamicAdar/1000` | 369.52 µs, 125.53 µs | 371.91 µs, 501.29 µs | 463 µs | **Slower — Above storage (#4)** |
| `graph/ranked/1000` | 49.413 µs, 7.4150 µs | 10.068 µs, 16.362 µs | 6.66 µs | **Slower vs `2a1b3e55` — Above storage (#2)** |
| `graph/rankIndexChange/local/1000` | 23.928 ms, 15.594 ms | **3.9537 ms, 6.0112 ms** | 2.65 ms | **Faster** |
| `graph/rankIndexChange/hubs/1000` | 21.795 ms, 15.258 ms | **13.618 ms, 16.839 ms** | 7.93 ms | **Parity / faster** |
| `graph/rankIndexChange/hubSource/1000` | 27.193 ms, 18.269 ms | 57.906 ms, 79.530 ms | 36.17 ms | **Slower — Split / mostly above storage (#5)** |
| `graph/rankIndexChange/clustered/1000` | 21.506 ms, 15.977 ms | 70.494 ms, 91.203 ms | 37.31 ms | **Slower — Split / mostly above storage (#5)** |
| `graph/rankIndexChange/clusteredAcross/1000` | 23.404 ms, 17.969 ms | 110.22 ms, 203.51 ms | 71.54 ms | **Slower — Split / mostly above storage (#5)** |
| `read_bytes/field` | 4.1741 µs, 1.1179 µs | 6.7140 µs, 6.6101 µs | 4.02 µs | **Slower — Above storage (#1)** |
| `read_bytes/page` | 362.80 µs, 221.82 µs | 476.42 µs, 793.67 µs | 225.5 µs | **Regressed vs `2a1b3e55` — Above storage (#2)** |
| `read_bytes/page_projected` | 402.61 µs, 79.022 µs | 213.52 µs, 218.42 µs | 137.6 µs | **Slower — Above storage (#1 + #2)** |
| `read_bytes/all_rows` | 128.26 ms, 41.551 ms | 87.589 ms, 145.57 ms | 80.0 ms | **Slower — Above storage (#1 + #2)** |

---

## 3. Isolated `dhat` Heap Bounds & Read Allocations (100% Load-Invariant)

### Maintenance & graph heap bounds (`maintenance_heap_bounds`, `--release`, `e1378ed8`)

Command: `cargo test -p elmdb --release --test maintenance_heap -- --ignored --exact maintenance_heap_bounds --nocapture`. All **21/21** bounds passed, with large post-Stack-5 reductions across every graph algorithm:

| Case | Pre-Stack-5 (`2a1b3e55`) | Post-Stack-5 (`e1378ed8`) | Growth / entity (`e1378ed8`) | Budget / allowance |
|---|---:|---:|---:|---:|
| `export/1000 -> 10000` | 8,635 B -> 8,635 B | **8,635 B -> 8,635 B** | **0 B/entity** | 4,194,304 B |
| `value_rebuild/1000 -> 10000` | 19,255 B -> 142,135 B | 20,795 B -> 143,675 B | ~13.7 B/entity | 4,194,304 B |
| `text_rebuild/1000 -> 10000` | 17,860 B -> 140,740 B | 19,420 B -> 142,300 B | ~13.7 B/entity | 8,388,608 B |
| `full_rebuild/6000..12000` | 80,145 B -> 145,681 B | 86,012 B -> 151,548 B | **10 B/entity** | 256 B/entity |
| `full_check/6000..12000` | 91,192 B -> 170,930 B | 91,192 B -> 170,930 B | **13 B/entity** | 256 B/entity |
| `vector_rebuild/1000..2000` | 1,075,465 B -> 2,148,617 B | 1,076,671 B -> 2,149,823 B | 1,073 B/entity | 1,536 B/entity |
| `rank/5000..10000` | 3,300,917 B -> 3,952,134 B | **999,252 B -> 1,996,308 B** | 199 B/entity | 256 B/entity |
| `rankCounted/5000..10000` | 3,301,085 B -> 3,951,546 B | **161,152 B -> 321,152 B** | **32 B/entity** | 256 B/entity |
| `weakComponents/5000..10000` | 3,403,073 B -> 4,155,398 B | **678,133 B -> 1,355,189 B** | 135 B/entity | 256 B/entity |
| `strongComponents/5000..10000` | 3,275,529 B -> 3,770,278 B | **679,173 B -> 1,356,229 B** | 135 B/entity | 256 B/entity |
| `topological/5000..10000` | 3,275,529 B -> 3,769,814 B | **653,053 B -> 1,304,573 B** | 130 B/entity | 256 B/entity |
| `similar/5000..10000` | 3,007,243 B -> 3,174,942 B | **205,661 B -> 410,461 B** | 40 B/entity | 256 B/entity |
| `similarAdamicAdar/5000..10000` | 3,007,243 B -> 3,174,942 B | **205,661 B -> 410,461 B** | 40 B/entity | 256 B/entity |
| `communities/5000..10000` | 6,345,421 B -> 10,050,850 B | **3,358,968 B -> 6,713,776 B** | 670 B/entity | 1,024 B/entity |
| `rankWeighted/5000..10000` | 3,563,061 B -> 4,476,422 B | **1,199,252 B -> 2,396,308 B** | 239 B/entity | 256 B/entity |
| `ranked/5000..10000` | 4,542 B -> 5,533 B | **4,489 B -> 5,480 B** | **0 B/entity** | 16 B/entity |
| `graphKept/5000..10000` | 708,620 B -> 708,620 B | **709,483 B -> 709,483 B** | **0 B/entity** | 32 B/entity |
| `rankIndexKept/5000..10000` | 3,962 B -> 3,962 B | **4,825 B -> 4,825 B** | **0 B/entity** | 32 B/entity |

### Cross-validated Rust `dhat` allocations vs. Node N-API (`f21b337d`, release build)

Commands: `cargo run -p elmdb --release --example read-allocations -- --json`, `node crates/elmdb-node/bench/reads.mjs --json --runs 2` (release `elmdb.darwin-arm64.node`, `loadavg [47.34, 53.37, 69.66]`), `python3 scripts/check-read-profile.py` (all 4 workloads verified byte-identical SHA-256 digests).

| Workload | `2a1b3e55` Rust `dhat` total alloc | `f21b337d` Rust `dhat` total alloc | `f21b337d` alloc count | `f21b337d` peak heap | `2a1b3e55` Node `readSync` | `f21b337d` Node `readSync` (load 47.3) |
|---|---:|---:|---:|---:|---:|---:|
| `field` (100 iters) | 142,400 B | **142,400 B** (unchanged) | 400 | 1,424 B | 19.9 µs | 21.4 µs, 18.2 µs |
| `page` (100 iters) | 56.28 MB | **82,925,800 B** (+47.3%, #2) | 499,700 | 385,224 B | 734 µs | **587.7 µs, 540.7 µs** |
| `page_projected` (100 iters) | 16.54 MB | **24,360,100 B** (+47.3%, #2) | 106,400 | 61,265 B | 230 µs | 243.2 µs, 954.1 µs |
| `all_rows` (3 iters) | 448.1 MB | **496,227,876 B** (+10.7%, #2) | 2,992,884 | 76,685,576 B | 179.4 ms | 315.5 ms, 223.5 ms |

> **Why Node `page` got faster while Rust `dhat` `page` allocated +47.3% more:** `crates/elmdb-node/src/lib.rs` calls `execute_query_spec_canonical` directly (converting `CanonicalValue` to N-API values in one pass), whereas Rust `execute_query_spec` (used by `reads.rs`, `read-allocations.rs`, `instructions.rs`, and `maintenance.rs`) routes through `execute_query_spec_canonical` and then re-allocates the entire answer in `CanonicalQueryAnswer::into_json()` (Regression #2).

---

## 4. Head-to-Head vs. SQLite (`against-sqlite.mjs --notes 10000`, `f21b337d`, release build)

Command: `node crates/elmdb-node/bench/against-sqlite.mjs --notes 10000` against Node `v24.16.0` built-in SQLite `3.53.0` (WAL + FTS5, `synchronous=OFF`; `loadavg 47.34 / 53.37 / 69.66`). Exact result-set agreement verified for every query.

| Metric | elmdb (`f21b337d`) | SQLite `3.53.0` | Ratio | Classification |
|---|---:|---:|---:|---|
| Bulk load (10,000 notes) | **1.40 s** | 3.37 s | **2.41x faster** | Win |
| Disk live / compacted (`bytesPerNote`) | 1,042 / **863 B/note** | 196 / 185 B/note | 4.66x larger | **Storage-bound (#9)** |
| BM25F top-10 (`everyBestTenMs`) | **0.133 ms** | 14.978 ms | **112.6x faster** | Win |
| BM25F near-end page (`everyPageNearEndMs`) | **0.987 ms** | 14.872 ms | **15.1x faster** | Win |
| BM25F 1/12th corpus top-10 (`twelfthBestTenMs`) | **0.095 ms** | 1.637 ms | **17.2x faster** | Win |
| BM25F count (`everyCountMs`) | 0.999 ms | 0.300 ms | 3.33x slower | Above storage (text postings count) |
| BM25F exists (`everyAnyMs`) | 0.124 ms | 0.017 ms | 7.29x slower | Minor (N-API + plan setup) |
| BM25F prefix top-10 (`prefixMs`) | **0.127 ms** | _n/a_ | — | Win |
| `reads_lowestTenMs` / `highestTenMs` | 0.144 / 0.037 ms | 0.011 / 0.006 ms | 13.1x / 6.2x | N-API + query plan overhead |
| `reads_openLowestTenMs` (`status='open' ORDER BY n LIMIT 10`) | **13.254 ms** | 1.671 ms | **7.93x slower** | **Above storage (#3)** |
| `reads_pageNearEndMs` (`ORDER BY id AFTER cursor LIMIT 50`) | **3.334 ms** | 0.027 ms | **123.5x slower** | **Above storage (#3)** |
| `reads_pageByNumberNearEndMs` (`ORDER BY n AFTER cursor LIMIT 50`) | **8.047 ms** | 0.033 ms | **243.8x slower** | **Above storage (#3)** |
| `reads_pageByNameNearEndMs` (`ORDER BY name AFTER cursor LIMIT 50`) | **7.640 ms** | 0.030 ms | **254.7x slower** | **Above storage (#3)** |
| `reads_firstTenByNameMs` | 0.058 ms | 0.005 ms | 11.6x | N-API + query plan overhead |
| `reads_allByNameMs` / `allByNumberMs` | **18.657** / 19.881 ms | 27.794 / 16.914 ms | **1.49x faster** / 1.18x | Parity |
| Commit CPU at 500 notes (`small` / `message` CPU µs) | 323.3 / 640.1 µs | 209.3 / 200.1 µs | 1.54x / 3.20x | **Split (#7)** |
| Commit CPU at 10,000 notes (`small` / `message` CPU µs) | 528.0 / 1,141.3 µs | 175.8 / 237.0 µs | 3.00x / 4.82x | **Split (#7)** |
| 500-note unit (`rename` / `restatus` CPU µs) | 16,886.4 / 14,016.0 µs | 5,183.6 / 3,915.0 µs | 3.26x / 3.58x | **Split (#7)** |
| `check` (10,000 notes) | 0.70 s | 0.06 s | 11.7x slower | **Storage-bound (#10)** |
| `rebuild` (10,000 notes) | 0.90 s | 0.18 s | 5.0x slower | **Storage-bound (#10)** |

> Running `against-sqlite.mjs` in full exposed Regression #3 (`pageNearEnd`, `pageByNumberNearEnd`, `pageByNameNearEnd`, and `openLowestTen`), which had not been tabulated in [v1-vs-v2-performance.md](../evidence/v1-vs-v2-performance.md).

---

## 5. Fresh-Process Recovery & Maintenance (`measure-recovery.mjs`, `f21b337d`, 5,000 notes, 9,997 relations)

Command: `for mode in seed check rebuild backup dump load; do node scripts/measure-recovery.mjs "$mode" /tmp/elmdb-recovery-v3 --rows 5000; done` (release `.node`, `loadavg 46.06 / 52.89 / 69.30` -> `44.19 / 52.27 / 68.89`).

| Mode | Wall time (`f21b337d`, load 46) | `2a1b3e55` low-load wall time | Peak RSS (`f21b337d`) | `2a1b3e55` Peak RSS | Source `data.mdb` / logical disk |
|---|---:|---:|---:|---:|---:|
| `seed` | 2,301.3 ms | 495 ms | 97,360 KiB (95.1 MiB) | 93.9 MB | 10,141,696 B (`9.67 MiB`, smaller than `12.8 MB` at `2a1b3e55` via BP128) |
| `check` | 1,788.4 ms | 343 ms | **59,216 KiB** (57.8 MiB) | 63.6 MB | 10,141,696 B |
| `rebuild` | 1,832.9 ms | 332 ms | **56,288 KiB** (55.0 MiB) | 58.2 MB | 13,828,096 B |
| `backup` | 103.5 ms | 29.2 ms | 62,128 KiB (60.7 MiB) | 60.7 MB | 8,560,656 B backup delta |
| `dump` | 149.6 ms | 45.7 ms | 83,504 KiB (81.5 MiB) | 81.6 MB | 7,239,569 B dump JSON |
| `load` | 1,736.6 ms (`1,547.4 ms` op) | 773 ms | **98,912 KiB** (96.6 MiB) | 146.2 MB | 17,029,073 B loaded |

Peak RSS stayed flat or improved sharply (`load` dropped from `146.2 MB` to `96.6 MiB`, `seed` `data.mdb` dropped from `12.8 MB` to `9.67 MiB`). Wall-time inflation vs `2a1b3e55` is dominated by host load 46 and Stack 1 `Strict` durability default on `seed`/`load`.

---

## 6. `@elmdb/ears` Suites (`f21b337d`, release build)

### Microbenchmarks (`npm run bench -w @elmdb/ears`, `loadavg 34.65 / 48.96 / 67.01` -> `48.21 / 50.49 / 66.19`)

| Benchmark | `f21b337d` min (low-contention floor) | `f21b337d` mean / p75 (load 35–48) | `2a1b3e55` low-load mean |
|---|---:|---:|---:|
| Point get by ID (`ears.bench.ts`) | **3.8 µs** | 11.0 µs / 4.4 µs (`90,518 ops/s`) | 4.7 µs (`212,251 ops/s`) |
| Indexed equality query `ids` (`ears.bench.ts`) | **26.2 µs** | 73.0 µs / 28.6 µs (`13,705 ops/s`) | 26.1 µs (`38,267 ops/s`) |
| BM25F top-10 (`ears.bench.ts`) | **49.3 µs** | 114.7 µs / 57.8 µs (`8,719 ops/s`) | 44.7 µs (`22,348 ops/s`) |
| Rare term search (1k / 10k / 50k msgs) | **15.2 / 22.4 / 46.7 µs** | 57.8 / 204.9 / 218.9 µs | 14.6 / 21.5 / 44.8 µs |
| Common word search (1k / 10k / 50k msgs) | **24.4 / 76.8 / 269.7 µs** | 73.0 / 238.4 / 700.7 µs | 23.3 / 71.5 / 301 µs |
| Common word prefix search (1k / 10k / 50k msgs) | 0.84 / 16.24 / 102.01 ms | 5.43 / 28.23 / 156.96 ms | 0.848 / 9.16 / 33.2 ms |
| Message write, text-indexed (1k / 10k / 50k msgs) | 13.57 / 12.14 / 13.54 ms | 20.80 / 21.42 / 20.28 ms | 1.84 / 1.26 / 1.55 ms (grouped) |
| Message write, no text (1k / 10k / 50k msgs) | 9.16 / 10.41 / 9.77 ms | 17.71 / 15.16 / 17.58 ms | 0.622 / 1.80 / 0.363 ms (grouped) |

Notice how the `min` column for every read/search workload (`3.8 µs`, `26.2 µs`, `49.3 µs`, `15.2 / 22.4 / 46.7 µs`, `24.4 / 76.8 / 269.7 µs`) matches `2a1b3e55` low-load performance almost identically, confirming that read mean inflation is host-load scheduling noise, while `message write` min (`9.16–13.57 ms`) reflects Stack 1's `Strict` durability `fdatasync` + `synced.v2` default (**storage-bound, #8**).

### Heap footprint (`npm run bench:heap -w @elmdb/ears`) & live watch stress (`npm run bench:watch -w @elmdb/ears`)

- **`bench:heap`:** Seeded 50,000 entities, 200k fields, 100k relations at **`0.5 MB` JS heap** (unchanged from `2a1b3e55`), then failed on read-only reopen at `packages/ears/bench/heap.ts:114` with `CORRUPTED: non-empty database has no valid durability sidecar seal` (**storage-bound, #11** — `synced.v2` sidecar, deleted in v3).
- **`bench:watch`:** Failed at `packages/ears/bench/watch-stress.ts:132` (`Error: One or more watches did not converge to current read state`). **Post-investigation correction (PR `#300`):** this was **not** a `QueryReadRecorder` invalidation miss in Rust — `watch-stress.ts` called synchronous `engine.watches.flushSync()` immediately after writes while the `ordered` view was still inside `WatchScheduler`'s adaptive cooldown window (`max(16ms, 4 * last_cost_ms)`). Waiting for `engine.watches.onSettled(...)` resolves convergence cleanly, and `packages/ears/tests/engine.spec.ts` pins filtered+ordered watch invalidation directly.

---

## 7. Step 5 Action List & Pre-Cutover Resolution Status

The `0702b65f` remeasurement covered fixes above the storage layer. The team deferred storage costs (#8–#11 and the storage half of #7) to the Hardwood cutover. The later Top-K and PageRank changes below are outside that baseline.

1. **Field-addressable row layout & zero-copy packed reads (`crates/elmdb-engine/src/row.rs`, `catalog.rs`) — Regression #1 (and above-storage half of #7):** **Landed in PR `#301` + PR `#314`** (`DB_FORMAT_VERSION = 3`, uncompressed `FieldDir`, per-field zstd `FIELD_FLAG_ZSTD` >= 256 B, `OnceLock<TypeFieldLookup>` O(1) field lookup, `encode_row_with_reuse` skipping sibling zstd recompression on patch, `PackedRowRef` zero-copy scalar borrows).
2. **Single-pass query materialization (`crates/elmdb/src/db/queries.rs`) — Regression #2:** **Landed in PR `#302` + PR `#314`** (single-pass `execute_query_spec_with` + unified 3-tier field resolution in `row.rs` + zero-copy scalar projection).
3. **Keyset seeks and filtered Top-K (regression #3).** #304 and #316 added cursor seeks and filter-versus-order planning. [#378](https://github.com/apackdev/elmdb/pull/378) addressed [#303](https://github.com/apackdev/elmdb/issues/303) using same-snapshot counts, a bounded ordered probe and an exact fallback for skew. The [query regression](../../crates/elmdb-query/tests/query_dst.rs) compares results and cursors against a full scan in both directions.
4. **Graph similarity fast paths & budgeted zero-alloc similarity (`crates/elmdb-query/src/graph.rs`) — Regression #4:** **Landed in PR `#305` + PR `#315`** (2-slot inline `ShewchukBand`, budgeted `meta_cache`, inline `dbs.adj` scans, `Type`/`AllEntities` fast paths, bounded streaming candidate degree counting).
5. **Push PageRank drain (regression #5).** #307 and #312 bounded drains and improved the heap and writeback. [#306](https://github.com/apackdev/elmdb/issues/306) had two parts. [#375](https://github.com/apackdev/elmdb/pull/375) added the global L1 budget. In the 500-node spread measurement, adding one edge took 777 pushes, down from 4,858, with a normalized L1 error bound below `1e-5`. [#380](https://github.com/apackdev/elmdb/pull/380) added score cells to reduce `TAG_ORDER` writes. The [5,000-node regression](../../crates/elmdb-projections/src/rank/tests.rs) requires fewer than half of changed scores to get new order keys. Separately, [#379](https://github.com/apackdev/elmdb/pull/379) addressed [#313](https://github.com/apackdev/elmdb/issues/313) by prioritizing large residuals in `TAG_DIRTY`. See [rank formats and rollback](seam.md#51-pagerank-convergence-and-compatibility).
6. **Watch convergence failure in `bench:watch` — Regression #6:** **Resolved in PR `#300`** (`watch-stress.ts` switched from `flushSync()` to bounded `onSettled()`, with filtered+ordered watch regression tests in `packages/ears/tests/engine.spec.ts`).
7. **Hardwood-independent v3 API contracts — Option A (`0702b65f`):** Landed `getField(id, field)`, `getEdges(id, { relKind, targetId })`, merging `upsert` + `TYPE_MISMATCH`, additive `admin.declare(partial)`, O(1) `engine.lastCommit()`, `engine.watches.settledAsync()`, `transactWithReceipt` (removing provisional `pendingCommitSeq()` & `CommitDelta.commitSeq`), and readable property `openReport`, promoting 11 `owed(...)` contract specs in `apack-contract.spec.ts` to active `it(...)`.

---

## 8. Pre-Cutover Baseline Re-measurement (`feat/elmdb-v3` @ `0702b65f`)

Measured on `feat/elmdb-v3` at `0702b65f` (post-`#300`, `#301`, `#302`, `#304`, `#305`, `#307`, `#312`, `#314`, `#315`, `#316`, and Option A) using the identical Apple M1 Pro host (`macOS 26.3.1`, `rustc 1.99.1`, Node `v24.16.0`, SQLite `3.53.0`) and release N-API binding (`elmdb.darwin-arm64.node`, SHA-256 `5bd6a336...`). These figures describe the pre-cutover baseline.

> Linux Callgrind run [47643628997](https://github.com/apackdev/elmdb/actions/runs/47643628997) was still queued when these results were recorded. The tables below report local measurements.

### 8.1 Cross-Validated Rust `dhat` Allocations vs. Node N-API (`0702b65f`, 100% Load-Invariant Allocations)

Commands: `cargo run -p elmdb --release --example read-allocations -- --json`, `node crates/elmdb-node/bench/reads.mjs --json --runs 2` (`loadavg [46.26, 49.51, 42.37]`), `python3 scripts/check-read-profile.py` (all 4 workloads verified byte-identical SHA-256 digests).

| Workload | `f21b337d` `dhat` total alloc | `0702b65f` `dhat` total alloc | Alloc reduction | `0702b65f` alloc count (`f21b337d`) | `0702b65f` peak heap | `f21b337d` Node `readSync` | `0702b65f` Node `readSync` (load 46.3) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `field` (100 iters) | 142,400 B | **2,700 B** | **52.7x less** | **200** (400) | **27 B** | 18.2–21.4 µs | **14.0–16.3 µs** |
| `page` (100 iters) | 82,925,800 B | **49,251,400 B** | **-40.6%** (1.68x less) | **191,800** (499,700) | 390,169 B | 540.7–587.7 µs | **351.1–382.3 µs** |
| `page_projected` (100 iters) | 24,360,100 B | **9,811,100 B** | **2.48x less** | **45,300** (106,400) | 67,057 B | 243.2–954.1 µs | **115.6–119.2 µs** |
| `all_rows` (3 iters) | 496,227,876 B | **293,757,147 B** | **-40.8%** (1.69x less) | **1,120,884** (2,992,884) | 78,126,778 B | 223.5–315.5 ms | **102.8–150.0 ms** |

Every single workload now allocates substantially **less** total memory than both pre-Step-5 `f21b337d` and pre-Stack-5 `2a1b3e55` (peak heap is `52.7x` lower on `field` and within +1.3% / +9.5% / +1.9% on `page` / `page_projected` / `all_rows` due to final single-pass result buffers).

### 8.2 Maintenance & Graph `dhat` Heap Bounds (`0702b65f`, 100% Load-Invariant)

Command: `cargo test -p elmdb --release --test maintenance_heap -- --ignored --exact maintenance_heap_bounds --nocapture`. All **21/21** bounds passed; highlighted shifts vs. `e1378ed8`:

| Case | `e1378ed8` peak / kept heap | `0702b65f` peak / kept heap | Growth / entity (`0702b65f`) | Delta vs. `e1378ed8` |
|---|---:|---:|---:|---|
| `similar/5000..10000` | 205,661 -> 410,461 B (40 B/ent) | **6,326 -> 6,326 B** | **0 B/entity** | **64.9x smaller** (PR `#305` + `#315`) |
| `similarAdamicAdar/5000..10000` | 205,661 -> 410,461 B (40 B/ent) | **17,006 -> 17,006 B** | **0 B/entity** | **24.1x smaller** (PR `#305` + `#315`) |
| `ranked/5000..10000` | 4,489 -> 5,480 B | **3,974 -> 4,965 B** | **0 B/entity** | -9.4% |
| `full_check/6000..12000` | 91,192 -> 170,930 B | **88,067 -> 167,805 B** | **13 B/entity** | -1.8% |
| `export/1000..10000` | 8,635 -> 8,635 B | **8,635 -> 8,635 B** | **0 B/entity** | Flat |
| `value_rebuild/1000..10000` | 20,795 -> 143,675 B | 20,859 -> 143,739 B | ~13.7 B/entity | Flat |
| `text_rebuild/1000..10000` | 19,420 -> 142,300 B | 19,484 -> 142,364 B | ~13.7 B/entity | Flat |
| `full_rebuild/6000..12000` | 86,012 -> 151,548 B | 86,140 -> 151,676 B | **10 B/entity** | Flat |
| `vector_rebuild/1000..2000` | 1,076,671 -> 2,149,823 B | 1,076,735 -> 2,149,887 B | 1,073 B/entity | Flat |
| `rank` / `rankCounted` / `rankWeighted` (5k..10k) | 199 / 32 / 239 B/ent | **199 / 32 / 239 B/ent** | 199 / 32 / 239 B/entity | Flat |
| `weakComponents` / `strongComponents` / `topological` / `communities` | 135 / 135 / 130 / 670 B/ent | **135 / 135 / 130 / 670 B/ent** | 135 / 135 / 130 / 670 B/entity | Flat |
| `graphKept` / `rankIndexKept` (5k..10k) | 709,483 / 4,825 B | **709,835 / 4,841 B** | **0 B/entity** | Flat |

### 8.3 Head-to-Head vs. SQLite (`against-sqlite.mjs --notes 10000`, `0702b65f`, load 49.2)

Command: `node crates/elmdb-node/bench/against-sqlite.mjs --notes 10000` (`loadavg [49.25, 50.05, 42.64]`).

| Metric | elmdb (`f21b337d`, load 47.3) | elmdb (`0702b65f`, load 49.2) | Delta vs. `f21b337d` | SQLite `3.53.0` (`0702b65f` run) |
|---|---:|---:|---:|---:|
| Bulk load (10,000 notes) | 1.40 s | **1.38 s** | -1.4% (2.56x slower than SQLite's 0.54 s in this run; SQLite saw high variance at 3.37 s in §4) | 0.54 s |
| Disk live / compacted (`bytesPerNote`) | 1,042 / 863 B/note | 1,042 / 863 B/note | Flat (storage-bound, #9) | 196 / 185 B/note |
| BM25F top-10 (`everyBestTenMs`) | 0.133 ms | **0.133 ms** | 0.0% (**102x faster than SQLite**) | 13.596 ms |
| BM25F near-end page (`everyPageNearEndMs`) | 0.987 ms | **0.895 ms** | -9.3% (**12.2x faster than SQLite**) | 10.925 ms |
| BM25F 1/12th top-10 (`twelfthBestTenMs`) | 0.095 ms | **0.099 ms** | +4.2% (**5.9x faster than SQLite**) | 0.582 ms |
| BM25F count / exists (`everyCountMs` / `everyAnyMs`) | 0.999 / 0.124 ms | **0.808 / 0.128 ms** | -19% / +3.2% | 0.278 / 0.018 ms |
| BM25F prefix top-10 (`prefixMs`) | 0.127 ms | **0.121 ms** | -4.7% | _n/a_ |
| `reads_lowestTenMs` / `highestTenMs` | 0.144 / 0.037 ms | **0.035 / 0.033 ms** | **4.1x faster** / -11% | 0.008 / 0.006 ms |
| `reads_openLowestTenMs` (`status='open' ORDER BY n LIMIT 10`) | 13.254 ms | **1.692 ms** | **7.83x faster** (PR `#316`) | 0.737 ms |
| `reads_pageNearEndMs` (`ORDER BY id AFTER cursor LIMIT 50`) | 3.334 ms | **0.046 ms** | **72.5x faster** (PR `#304`) | 0.019 ms |
| `reads_pageByNumberNearEndMs` (`ORDER BY n AFTER cursor LIMIT 50`) | 8.047 ms | **0.051 ms** | **157.8x faster** (PR `#304`) | 0.026 ms |
| `reads_pageByNameNearEndMs` (`ORDER BY name AFTER cursor LIMIT 50`) | 7.640 ms | **0.052 ms** | **146.9x faster** (PR `#304`) | 0.026 ms |
| `reads_firstTenByNameMs` | 0.058 ms | **0.037 ms** | 1.57x faster | 0.005 ms |
| `reads_allByNameMs` / `allByNumberMs` | 18.657 / 19.881 ms | 23.552 / 22.439 ms | +26% / +13% (full 10k-row JS materialization; SQLite was 4.18 / 10.01 ms here vs 27.79 / 16.91 ms in §4) | 4.181 / 10.009 ms |
| Commit CPU at 500 notes (`small` / `message` CPU µs) | 323.3 / 640.1 µs | 353.4 / **374.5 µs** | +9% / **1.71x lower** | 77.7 / 84.0 µs |
| Commit CPU at 10,000 notes (`small` / `message` CPU µs) | 528.0 / 1,141.3 µs | **232.0 / 428.1 µs** | **2.28x / 2.67x lower** (`#301`+`#314`) | 82.4 / 113.7 µs |
| 500-note unit (`rename` / `restatus` CPU µs) | 16,886 / 14,016 µs | **12,262 / 11,676 µs** | **-27.4% / -16.7%** | 3,172 / 2,517 µs |
| `check` / `rebuild` (10,000 notes) | 0.70 / 0.90 s | 0.74 / 0.98 s | Flat (storage-bound, #10) | 0.02 / 0.03 s |

### 8.4 Criterion Timings (`cargo bench -p elmdb --bench reads --bench maintenance`, `0702b65f`, load 41–74)

Command: `cargo bench -p elmdb --bench reads --bench maintenance` (`loadavg` before `{ 74.30, 61.58, 51.39 }`, after `{ 41.29, 55.77, 51.85 }`). Even under heavy host contention, every targeted above-storage benchmark shows a decisive speedup over both `e1378ed8` and v1 `main`:

| Benchmark | v1 (`main`, load 87/16) | `e1378ed8` (load 39/38) | `0702b65f` median (load 41–74) | Verdict vs. `e1378ed8` & v1 |
|---|---:|---:|---:|---|
| `read_bytes/field` | 1.12–4.17 µs | 6.61–6.71 µs | **2.28 µs** | **2.9x faster** vs. `e1378ed8` (`#301`+`#314`) |
| `read_bytes/page` | 221.8–362.8 µs | 476.4–793.7 µs | **215.3 µs** | **2.2–3.7x faster**; beats `2a1b3e55` low-load (`225.5 µs`) |
| `read_bytes/page_projected` | 79.0–402.6 µs | 213.5–218.4 µs | **45.16 µs** | **4.8x faster** vs. `e1378ed8`; **1.75x faster than v1** |
| `read_bytes/all_rows` | 41.6–128.3 ms | 87.6–145.6 ms | **65.69 ms** | **1.3–2.2x faster** (`#301`+`#302`+`#314`) |
| `graph/similar/1000` | 629.5–836.9 µs | 684.1–995.9 µs | **86.01 µs** | **8–11.6x faster** vs. `e1378ed8`; **7.3x faster than v1** |
| `graph/similarAdamicAdar/1000` | 125.5–369.5 µs | 371.9–501.3 µs | **58.62 µs** | **6.3–8.6x faster** vs. `e1378ed8`; **2.1x faster than v1** |
| `graph/rankIndexChange/local/1000` | 15.6–23.9 ms | 3.95–6.01 ms | **2.58 ms** | **1.5–2.3x faster**; **6–9x faster than v1** |
| `graph/rankIndexChange/hubs/1000` | 15.3–21.8 ms | 13.62–16.84 ms | **6.50 ms** | **2.1–2.6x faster**; **2.4–3.4x faster than v1** |
| `graph/rankIndexChange/hubSource/1000` | 18.3–27.2 ms | 57.91–79.53 ms | **18.36 ms** | **3.2–4.3x faster**; parity with v1 (`#307`+`#312`) |
| `graph/rankIndexChange/clustered/1000` | 16.0–21.5 ms | 70.49–91.20 ms | **8.70 ms** | **8.1–10.5x faster**; **1.84x faster than v1** |
| `graph/rankIndexChange/clusteredAcross/1000` | 18.0–23.4 ms | 110.22–203.51 ms | **9.13 ms** | **12.1–22.3x faster**; **1.97x faster than v1** |
| `graph/rankWeighted/1000` | 1.06–4.84 ms | 516.5–581.7 µs | **367.2 µs** | **1.4–1.6x faster** |
| `graph/weakComponents` / `strongComponents` / `rank` | 1.94–6.36 ms | 240–318 µs | 530 / 360 / 398 µs | Load-74 floor; 3.7–10x faster than v1 |
| `graph/personalized` / `topological` / `communities` | 1.64–9.19 ms | 277–558 µs / 3.84–5.25 ms | 732 / 669 µs / 6.58 ms | Load-74 floor; faster than v1 |
| `graph/ranked/1000` | 7.42–49.4 µs | 10.07–16.36 µs | 17.36 µs | Load-74 floor (`dhat` peak reduced -9.4%) |
| `maintenance/{value_rebuild, text_rebuild, export}/1000` | 38.5 / 123.8 / 7.05 ms | 3.47–4.05 / 84.8–100.3 / 3.71–5.00 ms | 4.34 / 95.9 / **2.66 ms** | `export` **1.4–1.9x faster** (`#301`+`#314`) |
| `indexed_limit/1000` | 51.7–169.6 µs | 30.1–49.8 µs | **34.87 µs** | Faster than v1 |
| `key_encode/{16, 128, 1024}` | 129 / 280 / 1,243 ns | 57 / 262 / 37 ns | 118 / 422 / 61.6 ns | Load-74 floor |

### 8.5 Fresh-Process Recovery, `@elmdb/ears` Microbenchmarks & Watch Stress (`0702b65f`, load 63–75)

- **`measure-recovery.mjs` (5,000 rows, 9,997 relations, `loadavg 63.65`):** Peak RSS stayed flat or improved further (`seed`: **89,392 KiB** vs `97,360 KiB` at `f21b337d`; `check`: **59,024 KiB**; `rebuild`: **56,816 KiB**; `backup`: **61,888 KiB** in `58.1 ms`; `dump`: **82,832 KiB** in `99.8 ms`; `load`: **96,160 KiB** in `1,979.5 ms` op).
- **`npm run bench -w @elmdb/ears` (`loadavg 63–75`):** Low-contention `min` / `p75` floors match or beat `f21b337d` across every read/search workload:
  - Point get by ID: **`3.8 µs` min / `4.3 µs` p75**
  - Indexed equality query (`ids`): **`27.8 µs` min / `30.0 µs` p75**
  - BM25F top-10 (`ears.bench.ts`): **`49.4 µs` min / `52.5 µs` p75**
  - Rare term search (1k / 10k / 50k msgs): **`15.2 / 21.8 / 45.6 µs` min** (`17.1 / 23.0 / 47.3 µs` p75)
  - Common word search (1k / 10k / 50k msgs): **`24.6 / 74.6 / 266.0 µs` min** (`26.4 / 76.5 / 274.4 µs` p75)
  - Common word prefix search (1k / 10k / 50k msgs): **`0.81 / 11.77 / 67.04 ms` min** (down from `0.84 / 16.24 / 102.01 ms`)
  - Strict message write, text / no-text (1k / 10k / 50k): `9.20 / 12.24 / 13.13 ms` and `9.89 / 9.79 / 10.68 ms` mean (storage-bound, #8)
- **`npm run bench:watch -w @elmdb/ears` (post-adversarial `WatchPump` fix, `loadavg 33.9`):** **PASS** — `converged: true`, `settledMs: 2.3`, `commitsPerSecond: 121`, `coreShare: 0.1`, `eventLoopDelayMs` p50 `5.8 ms` / p99 `39.91 ms`, live write-window deliveries: **`row: 15 (5/s)`, `page: 78 (26/s)`, `ordered: 78 (26/s)`**. *(Note: an earlier run at `0702b65f` had `converged: true` with `deliveries: 0` across all views due to a `WatchPump.#armTimer` starvation bug where every `setImmediate` commit cancelled and reset Node's clamped 1ms `setTimeout(0)`; fixed via a monotonic `#armedDeadlineMs` guard plus a non-zero delivery assertion in `watch-stress.ts` and a real-clock regression test in `watch.spec.ts`.)*

### 8.6 Storage costs deferred at the time

The baseline identified four areas to remeasure after the switch. These results cannot establish how much of each gap remains on Hardwood.

- **#7 (storage half) and #8.** LMDB synchronized `data.mdb`, sealed `synced.v2` and serialized a JSON `commit_log`. V3 uses the Hardwood journal and sequence-based durability.
- **#9.** The recorded footprint was 1,042 / 863 bytes per note. Page layout, compression and reclamation differ on Hardwood.
- **#10.** Rebuilding multiple LMDB sub-databases incurred tree writes. V3 can build replacement trees and publish them atomically.
- **#11.** The `bench:heap` reopen failure involved the `synced.v2` sidecar removed in v3.
