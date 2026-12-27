# elmdb v1 vs. v2: performance, instruction counts & heap evidence

Reproducible head-to-head measurements comparing elmdb v1 (`main` at `9aafb09b`) against elmdb v2 (`feat/elmdb-v2-verification` / PR 5 at `2a1b3e55`–`4337f01d`, with Linux Valgrind Callgrind measurements from CI run `46221403741`).

Every benchmark below verifies its result against a deterministic oracle before measuring.

## Environment & reproduction

- **Local host (Criterion, `dhat`, Node/SQLite, `@elmdb/ears`):** Apple M1 Pro (10-core arm64, macOS), Rust `1.99.1`, Node `v24.16.0` (built-in SQLite `3.53.0`).
- **CI Linux runners (Valgrind Callgrind):** GitHub Actions `ubuntu-24.04` (x86_64), Rust `1.99.1`, Valgrind, `gungraun 0.20.0`, forward-only `mmap` bump allocator strictly inside `crates/elmdb/benches/instructions.rs`.

Commands to reproduce every table below:

```sh
# 1. Head-to-head Criterion comparison (isolated CARGO_TARGET_DIR per worktree)
cargo xtask compare main --head HEAD -- \
  cargo bench -p elmdb --bench reads --bench maintenance

# 2. Isolated dhat peak-heap & kept-heap bounds (release)
cargo test -p elmdb --release --test maintenance_heap -- --ignored --exact maintenance_heap_bounds --nocapture

# 3. Cross-validated Rust dhat allocations vs. Node N-API read latency (SHA-256 verified)
cargo run -p elmdb --example read-allocations -- --json > /tmp/read-allocations.json
node crates/elmdb-node/bench/reads.mjs --json --runs 2 > /tmp/read-codecs.json
python3 scripts/check-read-profile.py --allocations /tmp/read-allocations.json --codecs /tmp/read-codecs.json

# 4. Head-to-head vs. Node built-in SQLite (WAL + FTS5, 10,000 notes)
node crates/elmdb-node/bench/against-sqlite.mjs --notes 10000

# 5. Fresh-process recovery, check, rebuild, backup, dump & load (5,000 notes)
for mode in seed check rebuild backup dump load; do
  node scripts/measure-recovery.mjs "$mode" /tmp/elmdb-recovery --rows 5000
done

# 6. @elmdb/ears microbenchmarks, text scaling, heap footprint & watch stress
npm run bench -w @elmdb/ears
npm run bench:heap -w @elmdb/ears
npm run bench:watch -w @elmdb/ears

# 7. Linux Valgrind Callgrind instruction counts & diagnostics overhead gate
python3 scripts/instruction-counts.py HEAD^1
python3 scripts/diagnostics-overhead.py
```

## 1. Head-to-head Criterion timings (v1 `main` vs. v2 `2a1b3e55`)

Collected with `cargo xtask compare main --head 2a1b3e55` using distinct `CARGO_TARGET_DIR` per worktree (`target/compare/{base,head}`).

### Key encoding, maintenance & indexed reads (`maintenance.rs`)

| Benchmark | v1 (`main`) | v2 (`2a1b3e55`) | Ratio (v2 vs. v1) | Notes |
|---|---:|---:|---:|---|
| `key_encode/16` | 105.4 ns | **39.7 ns** | **2.66x faster** | Zero-copy wire/key encoding |
| `key_encode/128` | 261.8 ns | **173.0 ns** | **1.51x faster** | |
| `key_encode/1024` | 959.8 ns | **29.4 ns** | **32.6x faster** | `ValueKeyClass::Long` fast-reject over 448 B `MAX_INDEXED_STRING` cap |
| `wire_encode/{16,128,1024}` | _n/a (v2 new)_ | 43.3 / 137.6 / 179.3 ns | — | Canonical v2 wire frame encoding |
| `maintenance/value_rebuild/1000` | 21.91 ms | **2.66 ms** | **8.24x faster** | Streaming row scan + flat DBI cache |
| `maintenance/text_rebuild/1000` | 72.18 ms | **35.89 ms** | **2.01x faster** | Streaming BM25F postings build |
| `maintenance/export/1000` | 3.20 ms | **2.39 ms** | **1.34x faster** | Streaming `visit_primary` (8.4 KiB constant heap) |
| `indexed_limit/1000` | 27.02 µs | **22.89 µs** | **1.18x faster** | Value index + limit stop-early |

### Graph algorithms & incremental PageRank drains (`maintenance.rs`)

| Benchmark | v1 (`main`) | v2 pre-fix (`8806c2ff`) | v2 (`2a1b3e55`) | Ratio (v2 vs. v1) |
|---|---:|---:|---:|---:|
| `graph/ranked/1000` | 7.34 µs | 7.50 µs | **6.66 µs** | **1.10x faster** |
| `graph/personalized/1000` | 2.13 ms | 2.14 ms | **2.13 ms** | **1.00x (parity)** |
| `graph/rankIndexChange/local/1000` | 15.57 ms | 4.56 ms | **2.65 ms** | **5.88x faster** |
| `graph/rankIndexChange/hubs/1000` | 14.67 ms | 32.2 ms | **7.93 ms** | **1.85x faster** |
| `graph/rankIndexChange/hubSource/1000` | 16.92 ms | 4,285 ms | **36.17 ms** | 2.14x slower (**118.5x** faster than pre-fix) |
| `graph/rankIndexChange/clustered/1000` | 15.26 ms | 156.0 ms | **37.31 ms** | 2.44x slower (**4.18x** faster than pre-fix) |
| `graph/rankIndexChange/clusteredAcross/1000` | 15.90 ms | 998.9 ms | **71.54 ms** | 4.50x slower (**14.0x** faster than pre-fix) |
| `graph/weakComponents/1000` | 1.07 ms | 2.02 ms | 1.98 ms | 1.85x slower |
| `graph/strongComponents/1000` | 1.05 ms | 1.95 ms | 1.92 ms | 1.83x slower |
| `graph/rank/1000` | 1.05 ms | 2.04 ms | 1.98 ms | 1.89x slower |
| `graph/topological/1000` | 1.09 ms | 2.04 ms | 2.03 ms | 1.86x slower |
| `graph/rankWeighted/1000` | 1.12 ms | 2.06 ms | 2.01 ms | 1.79x slower |
| `graph/communities/1000` | 3.42 ms | 4.66 ms | 4.61 ms | 1.35x slower |
| `graph/similar/1000` | 559 µs | 796 µs | 791 µs | 1.42x slower |
| `graph/similarAdamicAdar/1000` | 113 µs | 466 µs | 463 µs | 4.10x slower |

**Why `rankIndexChange` sped up by 4x–118x in PR 5:** `crates/elmdb-projections/src/rank/maintain.rs::drain_pushes_in_txn` previously performed LMDB point reads and writes on every push step of a Gauss-Southwell PageRank drain. PR 5 replaced the inner loop with a read-through/write-back in-memory working set (`nodes`, `adj_cache`, and deduplicated BFS queue), writing back only dirty nodes once per drain batch.

### Read workloads (`reads.rs`, 10,000 × ~1 KiB messages)

| Workload | v1 (`main`) | v2 pre-fix (`8806c2ff`) | v2 (`2a1b3e55`) | Ratio (v2 vs. v1) |
|---|---:|---:|---:|---|
| `read_bytes/field` | 1.11 µs | 6.74 µs | **4.02 µs** | 3.62x slower (1.68x faster than pre-fix) |
| `read_bytes/page` (50 rows) | 221.7 µs | 278.9 µs | **225.5 µs** | **1.02x (parity)** |
| `read_bytes/page_projected` (50 rows, 2/10 fields) | 76.6 µs | 203.9 µs | **137.6 µs** | 1.80x slower (1.48x faster than pre-fix) |
| `read_bytes/all_rows` (10,000 rows) | 41.1 ms | 85.5 ms | **80.0 ms** | 1.95x slower |

**Why reads improved sharply in PR 4 + PR 5 (and the remaining zstd tradeoff):**
1. **PR 4 (`decompress_zstd_bounded` in `crates/elmdb-engine/src/row.rs`):** Replaced per-row `zstd::stream::Decoder::new(...)` (~262 KiB Rust heap churn per decompressed row) with a thread-local `zstd::stream::raw::Decoder` + `OutBuffer::around_pos` — cutting total allocation by **13.0x–101x** (Section 3).
2. **PR 5 (`decode_row_projected`, zero-clone `TerminalSpec::Rows`, `Database::get_field`):** Skips decoding unselected fields during projected reads, moves `row.fields` without cloning or polluting `row_cache` during `Rows` scans, and gives single-field lookups an O(log F) direct path (`read_single_field`).
3. **Remaining deliberate tradeoff:** v2 compresses whole entity rows `>= 256 B` with zstd (whereas v1 stored rows uncompressed). On the 10,000 × ~1 KiB synthetic message fixture, every row crosses the 256 B threshold and pays ~4 µs of zstd decompression on read in exchange for smaller on-disk/mmap footprint and fewer dirty pages under write-heavy workloads.

## 2. Deterministic Linux Valgrind Callgrind instruction counts

v1 baseline from `docs/evidence/instruction-counts.md` (`main`), compared against v2 (`4337f01d`, CI run `46221403741`, `diagnostics overhead (Linux)`).

| Operation | v1 (`main`) Ir | v2 (`4337f01d`) Ir | v2 vs. v1 | Uncollected `diagnostics` delta | Gate bound |
|---|---:|---:|---:|---:|---:|
| `key_encode(16)` | 1,605 | **669** | **2.40x fewer** | +0 (+0.0000%) | +300 |
| `key_encode(128)` | 3,533 | **2,469** | **1.43x fewer** | +0 (+0.0000%) | +300 |
| `key_encode(1024)` | 14,079 | **390** | **36.1x fewer** | +0 (+0.0000%) | +300 |
| `value_rebuild` | 179,102,097 | **25,991,826** | **6.89x fewer** | +141 (+0.0005%) | +12,995 |
| `text_rebuild` | 891,341,827 | **351,660,104** | **2.53x fewer** | +267,772 (+0.0761%) | reported only |
| `export` | 26,422,274 | **21,422,238** | **1.23x fewer** | +1 (+0.0000%) | +10,711 |
| `indexed_limit` | 319,875 | **237,032** | **1.35x fewer** | -15 (-0.0063%) | +300 |
| `rank_build("spread")` | 49,868,522 | **27,772,243** | **1.80x fewer** | +1,349 (+0.0049%) | +13,886 |
| `rank_build("near")` | 191,116,801 | **81,965,998** | **2.33x fewer** | +8,633 (+0.0105%) | +40,982 |
| `rank_drain("spread")` | ~43,000,000 (drain) | 470,336,547 (**9.91x** vs pre-fix `4.66B`) | — | -84 (-0.0000%) | +235,168 |
| `rank_drain("near")` | ~24,300,000 (drain) | **25,046,710** (**1.97x** vs pre-fix `49.3M`) | **1.03x (parity)** | +9 (+0.0000%) | +12,523 |
| `read_bytes("page")` | 2,746,225 | **1,968,992** | **1.39x fewer** | +183 (+0.0093%) | +984 |
| `read_bytes("field")` | 10,096 | 53,457 (**-31.6%** vs pre-fix `78.2K`) | 5.29x (zstd) | +1 (+0.0019%) | +300 |
| `read_bytes("page_projected")` | 743,205 | 1,256,369 (**-29.9%** vs pre-fix `1.79M`) | 1.69x (zstd) | -15 (-0.0012%) | +628 |
| `read_bytes("all_rows")` | 395,193,893 | 592,669,662 (**-6.6%** vs pre-fix `634.2M`) | 1.50x (zstd) | +42,729 (+0.0072%) | +296,334 |
| `small_write` | _~49,000_ | 130,668 | 2.67x | +148 (+0.1133%) | +300 |
| `graph("ranked")` | _n/a_ | 79,764 | — | -7 (-0.0088%) | +300 |
| `graph("weakComponents")` | _n/a_ | 16,180,877 | — | -8 (-0.0000%) | +8,090 |
| `graph("communities")` | _n/a_ | 50,503,665 | — | -8 (-0.0000%) | +25,251 |

All 25 gated Callgrind cases passed the uncollected `diagnostics` overhead gate (`max(300, 0.05%)` Ir and **0 extra `bump_allocation` instructions**). Removing SipHash jitter in the historical v2 elmdb-lmdb `env.rs` (`DbiCache::by_id`: `HashMap` → flat `Vec<Option<DbFlags>>`) also cut **~7.5%** instructions across every graph and LMDB read benchmark. PR 5 also fixed a shared-`CARGO_TARGET_DIR` mtime-fingerprint bug in `scripts/instruction-counts.py` so base and head worktrees always compile independently.

## 3. Isolated `dhat` heap bounds & read allocations (`2a1b3e55`)

### Maintenance & graph heap bounds (`maintenance_heap_bounds`, `--release`)

All 21 bounds pass with wide headroom:

| Case | Measured peak / kept heap | Growth / entity | Budget / allowance |
|---|---:|---:|---:|
| `export/1000` → `10000` | **8,635 B → 8,635 B** | **0 B/entity** | 4,194,304 B |
| `value_rebuild/1000` → `10000` | 19,255 B → 142,135 B | ~13.7 B/entity | 4,194,304 B |
| `text_rebuild/1000` → `10000` | 17,860 B → 140,740 B | ~13.7 B/entity | 8,388,608 B |
| `full_rebuild/6000..12000` | 80,145 B → 145,681 B | **10 B/entity** | 256 B/entity |
| `full_check/6000..12000` | 91,192 B → 170,930 B | **13 B/entity** | 256 B/entity |
| `vector_rebuild/1000..2000` | 1,075,465 B → 2,148,617 B | 1,073 B/entity | 1,536 B/entity |
| `rank/5000..10000` | 3,300,917 B → 3,952,134 B | 130 B/entity | 256 B/entity |
| `rankCounted/5000..10000` | 3,301,085 B → 3,951,546 B | 130 B/entity | 256 B/entity |
| `weakComponents/5000..10000` | 3,403,073 B → 4,155,398 B | 150 B/entity | 256 B/entity |
| `strongComponents/5000..10000` | 3,275,529 B → 3,770,278 B | 98 B/entity | 256 B/entity |
| `topological/5000..10000` | 3,275,529 B → 3,769,814 B | 98 B/entity | 256 B/entity |
| `similar/5000..10000` | 3,007,243 B → 3,174,942 B | 33 B/entity | 256 B/entity |
| `similarAdamicAdar/5000..10000` | 3,007,243 B → 3,174,942 B | 33 B/entity | 256 B/entity |
| `communities/5000..10000` | 6,345,421 B → 10,050,850 B | 741 B/entity | 1,024 B/entity |
| `rankWeighted/5000..10000` | 3,563,061 B → 4,476,422 B | 182 B/entity | 256 B/entity |
| `ranked/5000..10000` | **4,542 B → 5,533 B** | **0 B/entity** | 16 B/entity |
| `graphKept/5000..10000` | **708,620 B → 708,620 B** | **0 B/entity** | 32 B/entity |
| `rankIndexKept/5000..10000` | **3,962 B → 3,962 B** | **0 B/entity** | 32 B/entity |

### Cross-validated Rust `dhat` allocations vs. Node N-API (`check-read-profile.py`)

All 4 workloads verified byte-identical SHA-256 canonical answer digests between Rust (`read-allocations`) and Node (`reads.mjs`):

| Workload | Pre-PR4 total alloc | `2a1b3e55` total alloc | Reduction | Peak heap (`2a1b3e55`) | Node `readSync` median |
|---|---:|---:|---:|---:|---:|
| `field` (100 iters) | 14.43 MB | **142.4 KB** (4 allocs/read) | **101x less** | 1.4 KB | 19.9 µs |
| `page` (100 iters) | 732.2 MB | **56.28 MB** | **13.0x less** | 390 KB | 734 µs |
| `page_projected` (100 iters) | 692.5 MB | **16.54 MB** | **41.9x less** | 65.5 KB | 230 µs |
| `all_rows` (3 iters) | 6,759 MB | **448.1 MB** | **15.1x less** | 77.7 MB | 179.4 ms |

## 4. Head-to-head vs. SQLite (`against-sqlite.mjs`, 10,000 notes)

Exact result-set agreement verified against Node's built-in `node:sqlite` (SQLite `3.53.0`, WAL mode + FTS5):

| Metric | elmdb v2 | SQLite 3.53.0 (WAL + FTS5) | Ratio |
|---|---:|---:|---:|
| Bulk load (10,000 notes) | **0.22 s** | 0.33 s | **1.50x faster** |
| BM25F top-10 (`everyBestTenMs`) | **0.089 ms** | 5.616 ms | **63.1x faster** |
| BM25F near-end page (`everyPageNearEndMs`) | **0.633 ms** | 6.649 ms | **10.5x faster** |
| BM25F 1/12th corpus top-10 | **0.081 ms** | 0.591 ms | **7.30x faster** |
| Prefix top-10 | **0.125 ms** | _n/a_ | — |
| `check` (10,000 notes) | 0.13 s | 0.01 s (`PRAGMA integrity_check`) | 13.0x slower |
| `rebuild` (10,000 notes) | 0.16 s | 0.02 s (`FTS5 rebuild + REINDEX`) | 8.0x slower |
| Disk footprint / note (after compact) | 905 B/note (text + value + order indexes) | 185 B/note | 4.89x larger |

## 5. Fresh-process recovery & maintenance (`measure-recovery.mjs`, 5,000 notes, 9,997 relations)

| Operation | Wall time | Peak RSS | Disk usage |
|---|---:|---:|---:|
| `seed` | 495 ms | 93.9 MB | 12.8 MB |
| `check` | 343 ms | 63.6 MB | 12.8 MB |
| `rebuild` | 332 ms | 58.2 MB | 12.8 MB |
| `backup` | 29.2 ms | 60.7 MB | 12.8 MB |
| `dump` | 45.7 ms | 81.6 MB | — |
| `load` | 773 ms | 146.2 MB | 12.8 MB |

## 6. `@elmdb/ears` benchmarks (`bench`, `bench:heap`, `bench:watch`)

### Microbenchmarks (`bench/ears.bench.ts`, 500 entities)

| Benchmark | Throughput | Mean | p99 |
|---|---:|---:|---:|
| Point get by ID | **212,251 ops/s** | 4.7 µs | 6.3 µs |
| Indexed equality query (`ids`) | **38,267 ops/s** | 26.1 µs | 49.9 µs |
| BM25F full-text search (top 10, `hits`) | **22,348 ops/s** | 44.7 µs | 77.1 µs |

### Full-text scaling (`bench/text.bench.ts`, 1,000 / 10,000 / 50,000 messages)

| Workload | 1,000 messages | 10,000 messages | 50,000 messages |
|---|---:|---:|---:|
| Rare term search (top 20) | 14.6 µs (68.4k ops/s) | 21.5 µs (46.4k ops/s) | **44.8 µs** (22.3k ops/s) |
| Common word search (top 20) | 23.3 µs (42.8k ops/s) | 71.5 µs (14.0k ops/s) | **301 µs** (3.3k ops/s) |
| Common word prefix search (top 20) | 848 µs (1.18k ops/s) | 9.16 ms (109 ops/s) | 33.2 ms (30.1 ops/s) |
| Message write (text-indexed, grouped) | 1.84 ms mean (263 µs p75) | 1.26 ms mean (341 µs p75) | 1.55 ms mean (355 µs p75) |
| Message write (no text, grouped) | 622 µs mean (92 µs p75) | 1.80 ms mean (103 µs p75) | 363 µs mean (85 µs p75) |

### Heap footprint (`bench:heap`) & live watch stress (`bench:watch`)

- **`bench:heap` (50,000 entities, 200,000 fields, 100,000 relations):** **0.5 MB JS heap** live after seeding, **41.6 MB** on disk, cold-boot open + `count()` in **1.3 ms** (`0.0 MB` JS heap growth).
- **`bench:watch` (concurrent writes + live subscriptions):** **3,391 commits/s**, `settledMs: 1.6 ms`, `converged: true`, Node event-loop delay `p50: 1.0 ms` / `p99: 2.95 ms`.

## 7. Honest tradeoffs & `#273` mutant burn-down

- **Whole-row zstd compression (`>= 256 B`):** Trades ~4 µs decompression CPU per large row on unindexed full scans (`all_rows` 80 ms vs. 41 ms in v1) for smaller database pages and lower write amplification, while keeping `page` reads at parity (`225.5 µs` vs. `221.7 µs`) and cutting read allocation churn by 13x–101x.
- **Graph CSR construction (`weakComponents`, `strongComponents`, `rank`, `topological`, `communities`, `similar`):** v2 builds deterministic integer-indexed CSR graphs from primary relation tables in ~1.9–2.0 ms at 1,000 nodes vs. ~1.1 ms in v1, while `ranked` (indexed read) is 1.10x faster and `personalized` is at parity.
- **`#273` mutant-gap burn-down:** PR 5 closed the Windows-only `LmdbConfig.read_only` and `windows_boot_id` timeout mutant gaps (`crates/elmdb/src/db/open.rs`, historical v2 elmdb-lmdb `env.rs`) and `elmdb-wire` numeric/index-key boundary mutants (`crates/elmdb-wire/src/value.rs`), plus regression tests covering `decode_row_projected`, `TerminalSpec::Rows` scan accounting, and `drain_pushes_in_txn`.
