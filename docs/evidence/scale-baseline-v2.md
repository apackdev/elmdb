# elmdb v2 Real-Scale & Churn Benchmark Evidence

Measured on macOS arm64 (`--release`) via `cargo xtask bench-scale --scale full` (`crates/elmdb/examples/bench_scale.rs`), post Stack 1–5 hardening. All comparisons are strictly apples-to-apples within a single benchmark run on the hardened v2 engine.

## 1. Relational / Filter Scale (100,000 rows)

Loaded 100,000 rows in `663.5 ms` | `data.mdb = 44.48 MiB` | `RSS = 75.0 MiB`.

| Workload | p50 | p95 | p99 | Notes |
|---|---:|---:|---:|---|
| `eq_selectivity_0.01pct_ids` | 3.4 µs | 7.7 µs | 8.2 µs | rows=8 |
| `eq_selectivity_1pct_ids` | 108.5 µs | 118.9 µs | 119.8 µs | rows=986 |
| `eq_selectivity_10pct_ids` | 156.6 µs | 176.5 µs | 184.2 µs | rows=10024 |
| `eq_selectivity_50pct_ids` | 328.5 µs | 355.9 µs | 369.2 µs | rows=49708 |
| `compound_eq2_range_order_desc_limit20` | 11.5 µs | 12.9 µs | 14.2 µs | rows=20 |
| `covering_compound_3fields_limit20_rows` | 20.1 µs | 22.5 µs | 26.2 µs | rows=20, path=`CoveringRows` |
| `non_covering_compound_full_limit20_rows` | 21.8 µs | 22.8 µs | 24.2 µs | rows=20, path=`PrimaryDecode` |
| `projected_1field_1pct_rows` | 496.8 µs | 615.8 µs | 634.1 µs | rows=986 |
| `exists_50pct_early_stop` | 3.8 µs | 4.0 µs | 4.6 µs | exists=true |

## 2. Vector Scale & Churn (20,000 × 384d Clustered)

Maintains **20,000 live vectors** across all three states (fresh → 25% delete + 25% replacement insert + 75% update producing an exact **50.0% tombstone ratio** with 20,000 live + 20,000 dead HNSW nodes → explicit `compact_vector_index` / `compact_now` back to `0.0%` tombstones).

- **SQ8 Fresh:** loaded & indexed 20,000 × 384d in `62,789.6 ms` | `data.mdb = 81.84 MiB` | `RSS = 100.9 MiB`.
- **Uncompacted 50% Tombstones:** `live = 20,000` | `tombstone_ratio = 50.0%` | `data.mdb = 122.66 MiB`.
- **Post `compact_now`:** compacted in `64,789.5 ms` | `live = 20,000` | `tombstone_ratio = 0.0%` | `data.mdb = 122.66 MiB` (freelist pages retained for reuse).
- **SQ4 Fresh:** loaded & indexed 20,000 × 384d in `42,942.0 ms` | `data.mdb = 63.92 MiB` | `RSS = 264.7 MiB`.

| Workload | p50 | p95 | p99 | Recall@10 |
|---|---:|---:|---:|---|
| `vec_fresh_sel_0.5pct` | 106.3 µs | 110.0 µs | 117.1 µs | 100.0% |
| `vec_fresh_sel_2pct` | 350.4 µs | 361.5 µs | 364.1 µs | 100.0% |
| `vec_fresh_sel_5pct` | 889.0 µs | 1,037.5 µs | 1,174.0 µs | 100.0% |
| `vec_fresh_sel_10pct` | 2,028.9 µs | 2,627.0 µs | 9,531.5 µs | 100.0% |
| `vec_fresh_sel_50pct` | 1,190.8 µs | 1,474.0 µs | 1,587.8 µs | 100.0% |
| `vec_uncompacted_50pct_tombstones_sel_0.5pct` | 130.6 µs | 888.5 µs | 1,070.7 µs | 100.0% |
| `vec_uncompacted_50pct_tombstones_sel_2pct` | 589.9 µs | 1,419.2 µs | 1,839.5 µs | 100.0% |
| `vec_uncompacted_50pct_tombstones_sel_5pct` | 989.2 µs | 1,080.5 µs | 1,151.5 µs | 100.0% |
| `vec_uncompacted_50pct_tombstones_sel_10pct` | 2,071.2 µs | 2,210.0 µs | 2,300.2 µs | 100.0% |
| `vec_uncompacted_50pct_tombstones_sel_50pct` | 5,357.7 µs | 6,545.8 µs | 15,612.2 µs | 10.0% |
| `vec_post_compact_now_sel_0.5pct` | 105.2 µs | 114.1 µs | 114.3 µs | 100.0% |
| `vec_post_compact_now_sel_2pct` | 361.4 µs | 385.2 µs | 450.9 µs | 100.0% |
| `vec_post_compact_now_sel_5pct` | 869.0 µs | 970.1 µs | 1,118.0 µs | 100.0% |
| `vec_post_compact_now_sel_10pct` | 1,839.3 µs | 2,028.2 µs | 2,396.2 µs | 100.0% |
| `vec_post_compact_now_sel_50pct` | 972.9 µs | 1,504.1 µs | 1,900.4 µs | 100.0% |
| `vec_sq4_fresh_sel_10pct` | 2,054.3 µs | 3,256.1 µs | 3,340.1 µs | 100.0% |
| `vec_sq4_fresh_sel_50pct` | 1,333.0 µs | 1,807.6 µs | 2,898.4 µs | 100.0% |

> **Honest churn takeaway:** At 0.5%–10% selectivity (`<= 2,048` filtered candidates), exact F32 scanning holds `100.0%` recall regardless of tombstones. At 50% selectivity (10,000 candidates entering the HNSW beam), leaving 50% of graph nodes tombstoned without compaction degrades recall to `10.0%` and inflates latency to `5.36 ms`; running `compact_now` (triggered automatically by `drive_background_work` / `flush` at the 25% tombstone threshold) restores `100.0%` recall@10 at `972.9 µs` p50.

## 3. Full-Text (BM25F) & FuzzyLabel Scale (50,000 docs)

Indexed 50,000 docs in `3,177.2 ms` | `data.mdb = 46.48 MiB` | `RSS = 155.8 MiB`.

| Workload | p50 | p95 | p99 | Notes |
|---|---:|---:|---:|---|
| `bm25f_and_2terms_top20` | 1,588.8 µs | 1,667.8 µs | 2,194.8 µs | hits=20 |
| `bm25f_or_3terms_top20` | 2,446.2 µs | 2,834.8 µs | 6,475.6 µs | hits=20 |
| `bm25f_phrase_top20` | 3,029.6 µs | 3,272.8 µs | 3,297.5 µs | hits=20 |
| `fuzzy_label_dist1` | 32.6 µs | 34.7 µs | 38.8 µs | hits=1 |

## 4. Graph Scale (50,000 nodes, 250,000 edges)

Built graph in `2,042.1 ms` | `data.mdb = 132.55 MiB` | `RSS = 478.2 MiB`.

| Workload | p50 | p95 | p99 | Notes |
|---|---:|---:|---:|---|
| `graph_weak_components_repeated` | 1,305.1 µs | 1,495.2 µs | 1,495.2 µs | components=3 |
| `graph_scc_repeated` | 4,056.6 µs | 35,847.3 µs | 35,847.3 µs | sccs=708 |

## 5. Concurrent Write & Watch Fanout Scale

| Workload | p50 | p95 | p99 | Throughput / Notes |
|---|---:|---:|---:|---|
| `write_strict_1threads` | 11,968.1 µs | 16,688.9 µs | 20,239.4 µs | 81.4 commits/s |
| `write_strict_4threads` | 21,874.8 µs | 29,002.1 µs | 31,986.4 µs | 180.0 commits/s |
| `write_strict_16threads` | 24,837.3 µs | 31,948.6 µs | 36,619.9 µs | 630.9 commits/s |
| `write_grouped_1threads` | 60.7 µs | 99.8 µs | 549.8 µs | 12,776.0 commits/s |
| `write_grouped_4threads` | 77.7 µs | 18,000.7 µs | 39,196.2 µs | 550.1 commits/s |
| `write_grouped_16threads` | 7,595.2 µs | 364,342.0 µs | 685,739.1 µs | 190.3 commits/s |
| `watch_notify_100_active` | 42.0 µs | 52.1 µs | 83.7 µs | total_due_after_50=75 |
| `watch_notify_100_steady` | 42.7 µs | 51.5 µs | 58.9 µs | total_due_after_50=25 |
| `watch_notify_1000_active` | 51.3 µs | 66.9 µs | 104.0 µs | total_due_after_50=525 |
| `watch_notify_1000_steady` | 49.5 µs | 62.2 µs | 82.2 µs | total_due_after_50=25 |
| `watch_notify_2000_active` | 84.2 µs | 124.9 µs | 300.3 µs | total_due_after_50=1025 |
| `watch_notify_2000_steady` | 42.3 µs | 57.8 µs | 85.2 µs | total_due_after_50=25 |

> **Notes:**
> - `Strict` throughput scales **7.75×** from 1 thread (`81.4 commits/s`) to 16 threads (`630.9 commits/s`) via leader-follower group-commit coalescing (historical v2 LMDB baseline; removed in v3 hardwood cutover).
> - `Grouped` throughput under 4–16 concurrent writers reflects the bounded periodic sync worker and retained-freelist backpressure cap preventing unbounded unsynced growth.
> - `watch_notify_*_steady` holds flat at `42.3–49.5 µs` p50 from 100 to 2,000 watches because `TopKWatermark` skips invalidating out-of-window `OrderSlice(limit=10)` watches (`total_due_after_50=25` independent of watch count).
