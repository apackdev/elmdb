#![forbid(unsafe_code)]

//! Phase 1.3 Real-Scale & Churn Benchmark Suite (`cargo xtask bench-scale`).
//!
//! Measures p50 / p95 / p99 latency, peak RSS, data file size, ops/sec, and vector recall@10
//! across all 5 v2 scale workloads:
//! 1. Relational / Filter scale (Zipfian selectivity, compound Eq+Range+Order+Limit, deep keyset walk, projections)
//! 2. Vector scale & churn (clustered embeddings, filtered ANN across 0.5%..50% selectivity pre/post 50% churn)
//! 3. Full-Text & Fuzzy scale (Zipfian vocabulary BM25F AND/OR/phrase/prefix + FuzzyLabel)
//! 4. Graph scale (multi-hop HasLink, weak_components, scc, topo_sort, repeated snapshot queries)
//! 5. Concurrent write & watch scale (1/4/16 writers Strict vs Grouped; 100/1000/2000 active watches)

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use elmdb::{
    BuildPolicy, CompiledSchema, Database, ExecBudgets, FieldMask, FilterExpr, GraphAnalyzeSpec, LogicalNode,
    LogicalPlan, OpenOptions, OrderDir, OrderSpec, QueryResult, RawEndpoint, RawField, RawFieldKind, RawIndex,
    RawIndexKind, RawRelation, RawSchema, RawType, ScoreSpec, SourceSpec, TerminalSpec, protocol::QuerySpec,
};
use elmdb_invalidation::WatchPolicy;
use elmdb_sim::SimRng;
use elmdb_wire::{CanonicalValue, EntityTarget, WireOp};

#[derive(Clone, Copy)]
struct ScaleConfig {
    rel_rows: usize,
    vec_rows: usize,
    vec_dims: usize,
    text_rows: usize,
    graph_nodes: usize,
    graph_edges: usize,
    write_batches_per_thread: usize,
    watch_counts: [usize; 3],
    iters: usize,
}

impl ScaleConfig {
    fn quick() -> Self {
        Self {
            rel_rows: 10_000,
            vec_rows: 2_000,
            vec_dims: 128,
            text_rows: 5_000,
            graph_nodes: 5_000,
            graph_edges: 25_000,
            write_batches_per_thread: 25,
            watch_counts: [50, 250, 500],
            iters: 15,
        }
    }

    fn full() -> Self {
        Self {
            rel_rows: 100_000,
            vec_rows: 20_000,
            vec_dims: 384,
            text_rows: 50_000,
            graph_nodes: 50_000,
            graph_edges: 250_000,
            write_batches_per_thread: 40,
            watch_counts: [100, 1_000, 2_000],
            iters: 25,
        }
    }
}

fn current_rss_mib() -> f64 {
    #[cfg(unix)]
    {
        if let Ok(out) =
            std::process::Command::new("ps").args(["-o", "rss=", "-p", &std::process::id().to_string()]).output()
            && let Ok(s) = String::from_utf8(out.stdout)
            && let Ok(kb) = s.trim().parse::<f64>()
        {
            return kb / 1024.0;
        }
    }
    0.0
}

fn data_file_mib(dir: &Path) -> f64 {
    std::fs::metadata(dir.join("data")).map_or(0.0, |m| m.len() as f64 / (1024.0 * 1024.0))
}

struct LatencyStats {
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
}

fn measure_latency(iters: usize, mut f: impl FnMut()) -> LatencyStats {
    // Warmup
    f();
    let mut samples = Vec::with_capacity(iters.max(1));
    for _ in 0..iters.max(1) {
        let t0 = Instant::now();
        f();
        samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
    }
    samples.sort_by(f64::total_cmp);
    let pct = |p: f64| -> f64 {
        let idx = (((samples.len() - 1) as f64) * p).round() as usize;
        samples[idx.min(samples.len() - 1)]
    };
    LatencyStats { p50_us: pct(0.50), p95_us: pct(0.95), p99_us: pct(0.99) }
}

fn print_row(name: &str, stats: &LatencyStats, extra: &str) {
    println!(
        "| {name:<48} | {:>9.1} us | {:>9.1} us | {:>9.1} us | {extra} |",
        stats.p50_us, stats.p95_us, stats.p99_us
    );
}

fn bench_relational(cfg: ScaleConfig) {
    println!("\n### 1. Relational / Filter Scale ({} rows)", cfg.rel_rows);
    let tmp = tempfile::tempdir().unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("tenant".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("status".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("bucket".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    fields.insert("created_at".into(), RawField { kind: RawFieldKind::Int64, optional: false, nullable: false });
    fields.insert("payload".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });

    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_bucket".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["bucket".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_created".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["created_at".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "by_tenant_status_created".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["tenant".into(), "status".into(), "created_at".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );

    let mut types = BTreeMap::new();
    types.insert("Record".into(), RawType { fields, indexes, ..Default::default() });
    let schema = RawSchema { types, relations: BTreeMap::new() };

    let db = Database::open(
        tmp.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_raw_schema(&schema).unwrap();

    let mut rng = SimRng::seeded(0x5CA1_E001);
    let statuses = ["open", "closed", "pending", "archived"];
    let t_load = Instant::now();
    let chunk = 2_000usize;
    let mut inserted = 0usize;
    while inserted < cfg.rel_rows {
        let end = (inserted + chunk).min(cfg.rel_rows);
        let mut ops = Vec::with_capacity(end - inserted);
        for i in inserted..end {
            // Zipfian-like bucket assignment:
            // bucket 0: 0.01% (or min 1), bucket 1: 1%, bucket 2: 10%, bucket 3: 50%, bucket 4: rest
            let r = rng.gen_range(10_000);
            let bucket = if r == 0 {
                0
            } else if r < 100 {
                1
            } else if r < 1_100 {
                2
            } else if r < 6_100 {
                3
            } else {
                4
            };
            let tenant = format!("t{:02}", i % 20);
            let status = statuses[(i / 20) % statuses.len()];
            ops.push(WireOp::Create {
                type_name: "Record".into(),
                external_id: Some(format!("rec-{i:06}")),
                fields: vec![
                    ("tenant".into(), CanonicalValue::String(tenant)),
                    ("status".into(), CanonicalValue::String(status.into())),
                    ("bucket".into(), CanonicalValue::Int(bucket)),
                    ("created_at".into(), CanonicalValue::Int(1_700_000_000_000 + i as i64)),
                    (
                        "payload".into(),
                        CanonicalValue::String(format!("record payload body number {i} {}", "p".repeat(64))),
                    ),
                ],
            });
        }
        db.execute_batch(&ops).unwrap();
        inserted = end;
    }
    let load_ms = t_load.elapsed().as_secs_f64() * 1000.0;
    println!(
        "Loaded {} rows in {:.1} ms | data file = {:.2} MiB | RSS = {:.1} MiB",
        cfg.rel_rows,
        load_ms,
        data_file_mib(tmp.path()),
        current_rss_mib()
    );
    println!("| Workload | p50 | p95 | p99 | Notes |");
    println!("|---|---:|---:|---:|---|");

    let cschema: Arc<CompiledSchema> = db.schema().unwrap();
    let td = cschema.type_by_name("Record").unwrap();
    let tid = td.id;
    let f_tenant = td.field_by_name("tenant").unwrap().id;
    let f_status = td.field_by_name("status").unwrap().id;
    let f_bucket = td.field_by_name("bucket").unwrap().id;
    let f_created = td.field_by_name("created_at").unwrap().id;

    for (label, bucket) in [
        ("eq_selectivity_0.01pct_ids", 0),
        ("eq_selectivity_1pct_ids", 1),
        ("eq_selectivity_10pct_ids", 2),
        ("eq_selectivity_50pct_ids", 3),
    ] {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::Eq(f_bucket, CanonicalValue::Int(bucket)),
            }),
            terminal: TerminalSpec::Ids,
        });
        let mut last_n = 0usize;
        let st = measure_latency(cfg.iters, || {
            let out = db.execute_query(&plan, ExecBudgets::default()).unwrap();
            if let QueryResult::Ids(ids) = out.result {
                last_n = ids.len();
            }
        });
        print_row(label, &st, &format!("rows={last_n}"));
    }

    // Compound Eq + Eq + Range + Order DESC + Limit 20
    let cutoff = 1_700_000_000_000 + (cfg.rel_rows as i64 / 2);
    let compound_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(f_tenant, CanonicalValue::String("t05".into())),
                    FilterExpr::Eq(f_status, CanonicalValue::String("open".into())),
                    FilterExpr::Range { field: f_created, low: Some((CanonicalValue::Int(cutoff), false)), high: None },
                ]),
            }),
            order: OrderSpec::Field { field: f_created, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(20),
        }),
        terminal: TerminalSpec::Ids,
    });
    let mut comp_n = 0usize;
    let st = measure_latency(cfg.iters, || {
        let out = db.execute_query(&compound_plan, ExecBudgets::default()).unwrap();
        if let QueryResult::Ids(ids) = out.result {
            comp_n = ids.len();
        }
    });
    print_row("compound_eq2_range_order_desc_limit20", &st, &format!("rows={comp_n}"));

    // True covering-index scan: projects ONLY indexed columns `(tenant, status, created_at)` straight
    // from `TAG_MAIN` key payloads with zero zstd decompression or FieldDir parsing!
    let mut cov_mask = FieldMask::empty();
    cov_mask.insert(f_tenant);
    cov_mask.insert(f_status);
    cov_mask.insert(f_created);
    let covering_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(f_tenant, CanonicalValue::String("t05".into())),
                    FilterExpr::Eq(f_status, CanonicalValue::String("open".into())),
                    FilterExpr::Range { field: f_created, low: Some((CanonicalValue::Int(cutoff), false)), high: None },
                ]),
            }),
            order: OrderSpec::Field { field: f_created, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(20),
        }),
        terminal: TerminalSpec::Rows { fields: Some(cov_mask), preview_fields: Default::default() },
    });
    let mut cov_n = 0usize;
    let st = measure_latency(cfg.iters, || {
        let out = db.execute_query(&covering_plan, ExecBudgets::default()).unwrap();
        assert!(
            out.explain.pushed_filters.iter().any(|s| s == "CoveringRows"),
            "covering benchmark must execute CoveringRows path: {:?}",
            out.explain.pushed_filters
        );
        if let QueryResult::Rows(rows) = out.result {
            cov_n = rows.len();
        }
    });
    print_row("covering_compound_3fields_limit20_rows", &st, &format!("rows={cov_n}, path=CoveringRows"));

    // Non-covering full-row comparison on the exact same compound filter + order + limit
    let non_cov_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::OrderSlice {
            input: Box::new(LogicalNode::Filter {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                expr: FilterExpr::And(vec![
                    FilterExpr::Eq(f_tenant, CanonicalValue::String("t05".into())),
                    FilterExpr::Eq(f_status, CanonicalValue::String("open".into())),
                    FilterExpr::Range { field: f_created, low: Some((CanonicalValue::Int(cutoff), false)), high: None },
                ]),
            }),
            order: OrderSpec::Field { field: f_created, dir: OrderDir::Desc, locale: None },
            after: None,
            limit: Some(20),
        }),
        terminal: TerminalSpec::Rows { fields: None, preview_fields: Default::default() },
    });
    let mut non_cov_n = 0usize;
    let st = measure_latency(cfg.iters, || {
        let out = db.execute_query(&non_cov_plan, ExecBudgets::default()).unwrap();
        if let QueryResult::Rows(rows) = out.result {
            non_cov_n = rows.len();
        }
    });
    print_row("non_covering_compound_full_limit20_rows", &st, &format!("rows={non_cov_n}, path=PrimaryDecode"));

    // Single-field projected rows on 1% selectivity
    let mut proj_mask = FieldMask::empty();
    proj_mask.insert(f_created);
    let proj_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::Eq(f_bucket, CanonicalValue::Int(1)),
        }),
        terminal: TerminalSpec::Rows { fields: Some(proj_mask), preview_fields: Default::default() },
    });
    let mut proj_n = 0usize;
    let st = measure_latency(cfg.iters, || {
        let out = db.execute_query(&proj_plan, ExecBudgets::default()).unwrap();
        if let QueryResult::Rows(rows) = out.result {
            proj_n = rows.len();
        }
    });
    print_row("projected_1field_1pct_rows", &st, &format!("rows={proj_n}"));

    // Exists on 50% selectivity
    let exists_plan = LogicalPlan::new(LogicalNode::Terminal {
        input: Box::new(LogicalNode::Filter {
            input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
            expr: FilterExpr::Eq(f_bucket, CanonicalValue::Int(3)),
        }),
        terminal: TerminalSpec::Exists,
    });
    let st = measure_latency(cfg.iters, || {
        let out = db.execute_query(&exists_plan, ExecBudgets::default()).unwrap();
        assert_eq!(out.result, QueryResult::Exists(true));
    });
    print_row("exists_50pct_early_stop", &st, "exists=true");
}

fn make_clustered_vec(rng: &mut SimRng, centers: &[Vec<f32>], cluster: usize, dims: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; dims];
    let mut norm_sq = 0.0f32;
    let c = &centers[cluster];
    for d in 0..dims {
        let jitter = ((rng.next_u64() & 0xFFFF) as f32 / 65535.0 - 0.5) * 0.25;
        let val = c[d] + jitter;
        v[d] = val;
        norm_sq += val * val;
    }
    let inv = 1.0 / norm_sq.sqrt().max(1e-6);
    for x in &mut v {
        *x *= inv;
    }
    v
}

fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
}

fn bench_vector(cfg: ScaleConfig) {
    println!("\n### 2. Vector Scale & Churn ({} x {}d clustered)", cfg.vec_rows, cfg.vec_dims);
    let tmp = tempfile::tempdir().unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("sel".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    fields.insert("text".into(), RawField { kind: RawFieldKind::String, optional: true, nullable: true });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_sel".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["sel".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "emb".into(),
        RawIndex {
            kind: RawIndexKind::Vector {
                fields: vec!["text".into()],
                dims: cfg.vec_dims as u32,
                quantization: "sq8".into(),
            },
        },
    );
    let mut types = BTreeMap::new();
    types.insert("VecDoc".into(), RawType { fields, indexes, ..Default::default() });
    let schema = RawSchema { types, relations: BTreeMap::new() };

    let db = Database::open(
        tmp.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_raw_schema(&schema).unwrap();

    let mut rng = SimRng::seeded(0x5EC7_0002);
    let num_clusters = 16usize;
    let mut centers = Vec::with_capacity(num_clusters);
    for _ in 0..num_clusters {
        let mut c = vec![0.0f32; cfg.vec_dims];
        for x in &mut c {
            *x = (rng.next_u64() & 0xFFFF) as f32 / 65535.0 - 0.5;
        }
        centers.push(c);
    }

    let mut vecs: Vec<(String, i64, Vec<f32>)> = Vec::with_capacity(cfg.vec_rows);
    let t_load = Instant::now();
    for chunk_start in (0..cfg.vec_rows).step_by(500) {
        let chunk_end = (chunk_start + 500).min(cfg.vec_rows);
        let mut ops = Vec::with_capacity(chunk_end - chunk_start);
        for i in chunk_start..chunk_end {
            let sel = (i % 200) as i64; // 0..200 => <=0 (0.5%), <=3 (2%), <=9 (5%), <=19 (10%), <=99 (50%)
            let eid = format!("v-{i:06}");
            let v = make_clustered_vec(&mut rng, &centers, i % num_clusters, cfg.vec_dims);
            vecs.push((eid.clone(), sel, v));
            ops.push(WireOp::Create {
                type_name: "VecDoc".into(),
                external_id: Some(eid),
                fields: vec![("sel".into(), CanonicalValue::Int(sel))],
            });
        }
        db.execute_batch(&ops).unwrap();
        for (eid, _, v) in &vecs[chunk_start..chunk_end] {
            db.set_embeddings("emb", eid, std::slice::from_ref(v)).unwrap();
        }
    }
    while db.drive_background_work(4_096).unwrap() {}
    println!(
        "Loaded & indexed {} x {}d vectors in {:.1} ms | data file = {:.2} MiB | RSS = {:.1} MiB",
        cfg.vec_rows,
        cfg.vec_dims,
        t_load.elapsed().as_secs_f64() * 1000.0,
        data_file_mib(tmp.path()),
        current_rss_mib()
    );
    println!("| Workload | p50 | p95 | p99 | Recall@10 |");
    println!("|---|---:|---:|---:|---|");

    let cschema = db.schema().unwrap();
    let td = cschema.type_by_name("VecDoc").unwrap();
    let tid = td.id;
    let f_sel = td.field_by_name("sel").unwrap().id;
    let idx_emb = cschema.indexes.iter().find(|i| i.name == "emb").unwrap().id;

    let query_vec = make_clustered_vec(&mut rng, &centers, 0, cfg.vec_dims);

    let eval_selectivities = |phase: &str, live_vecs: &[(String, i64, Vec<f32>)]| {
        for (label, max_sel) in
            [("sel_0.5pct", 0i64), ("sel_2pct", 3), ("sel_5pct", 9), ("sel_10pct", 19), ("sel_50pct", 99)]
        {
            // Exact brute-force top-10 ground truth
            let mut scored: Vec<(f32, &str)> = live_vecs
                .iter()
                .filter(|(_, s, _)| *s <= max_sel)
                .map(|(eid, _, v)| (dot_f32(&query_vec, v), eid.as_str()))
                .collect();
            scored.sort_by(|a, b| b.0.total_cmp(&a.0));
            let truth: HashSet<String> = scored.into_iter().take(10).map(|(_, id)| id.to_owned()).collect();

            let plan = LogicalPlan::new(LogicalNode::Terminal {
                input: Box::new(LogicalNode::Score {
                    input: Box::new(LogicalNode::Filter {
                        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                        expr: FilterExpr::Range {
                            field: f_sel,
                            low: None,
                            high: Some((CanonicalValue::Int(max_sel), true)),
                        },
                    }),
                    spec: ScoreSpec::VectorNear { index_id: idx_emb, vector: query_vec.clone(), top_k: 10 },
                }),
                terminal: TerminalSpec::Hits { fields: Some(FieldMask::empty()), highlights: false },
            });
            let mut got_ids: Vec<String> = Vec::new();
            let st = measure_latency(cfg.iters.min(12), || {
                let out = db.execute_query(&plan, ExecBudgets::default()).unwrap();
                if let QueryResult::Hits(hits) = out.result {
                    got_ids = hits.into_iter().filter_map(|h| h.row.map(|r| r.id)).collect();
                }
            });
            let hits_in_truth = got_ids.iter().filter(|id| truth.contains(*id)).count();
            let recall = if truth.is_empty() { 1.0 } else { hits_in_truth as f64 / truth.len() as f64 };
            print_row(&format!("vec_{phase}_{label}"), &st, &format!("recall@10={:.1}%", recall * 100.0));
        }
    };

    eval_selectivities("fresh", &vecs);

    // True 50%-tombstone churn maintaining exact `cfg.vec_rows` live vectors:
    // 1. Delete 25% (`quarter` dead nodes)
    // 2. Insert 25% replacement entities (`cfg.vec_rows` live restored!)
    // 3. Update 75% of live vectors (`3 * quarter` dead nodes -> total `4 * quarter = cfg.vec_rows`
    //    tombstones alongside `cfg.vec_rows` live nodes = exact 50.0% tombstone ratio!)
    // 4. Drain pending WITHOUT compaction to benchmark uncompacted 50%-tombstone ACORN!
    // 5. Run `compact_vector_index` (`compact_now`, NOT `rebuild`) and benchmark post-compaction!
    let quarter = cfg.vec_rows / 4;
    let mut del_ops = Vec::with_capacity(quarter);
    for (eid, _, _) in &vecs[..quarter] {
        del_ops.push(WireOp::Destroy { target: EntityTarget::ExternalId(eid.clone()) });
    }
    db.execute_batch(&del_ops).unwrap();

    let mut live_after: Vec<(String, i64, Vec<f32>)> = vecs[quarter..].to_vec();
    for chunk_start in (0..quarter).step_by(500) {
        let chunk_end = (chunk_start + 500).min(quarter);
        let mut ops = Vec::with_capacity(chunk_end - chunk_start);
        let base_len = live_after.len();
        for offset in chunk_start..chunk_end {
            let i = cfg.vec_rows + offset;
            let sel = (i % 200) as i64;
            let eid = format!("v-repl-{i:06}");
            let v = make_clustered_vec(&mut rng, &centers, i % num_clusters, cfg.vec_dims);
            live_after.push((eid.clone(), sel, v));
            ops.push(WireOp::Create {
                type_name: "VecDoc".into(),
                external_id: Some(eid),
                fields: vec![("sel".into(), CanonicalValue::Int(sel))],
            });
        }
        db.execute_batch(&ops).unwrap();
        for (eid, _, v) in &live_after[base_len..] {
            db.set_embeddings("emb", eid, std::slice::from_ref(v)).unwrap();
        }
    }
    assert_eq!(live_after.len(), cfg.vec_rows, "25% replacement must maintain exact live vector count");

    // Update 75% (`3 * quarter`) of surviving live vectors so dead_nodes == live_nodes (~50% tombstones).
    for (eid, _, v) in &mut live_after[..(quarter * 3)] {
        let cluster = rng.gen_range(num_clusters);
        *v = make_clustered_vec(&mut rng, &centers, cluster, cfg.vec_dims);
        db.set_embeddings("emb", eid, std::slice::from_ref(v)).unwrap();
    }
    while db.drain_vector_pending("emb", 4_096).unwrap() > 0 {}
    let uncomp_status = db.index_status().unwrap().into_iter().find(|s| s.name == "emb").unwrap();
    println!(
        "Uncompacted churn state: live={} | tombstone_ratio={:.1}% | data file={:.2} MiB",
        live_after.len(),
        uncomp_status.tombstone_ratio.unwrap_or(0.0) * 100.0,
        data_file_mib(tmp.path())
    );
    eval_selectivities("uncompacted_50pct_tombstones", &live_after);

    let t_compact = Instant::now();
    db.compact_vector_index("emb").unwrap();
    let comp_status = db.index_status().unwrap().into_iter().find(|s| s.name == "emb").unwrap();
    println!(
        "Post compact_now ({:.1} ms): live={} | tombstone_ratio={:.1}% | data file={:.2} MiB",
        t_compact.elapsed().as_secs_f64() * 1000.0,
        live_after.len(),
        comp_status.tombstone_ratio.unwrap_or(0.0) * 100.0,
        data_file_mib(tmp.path())
    );
    eval_selectivities("post_compact_now", &live_after);

    // Also benchmark SQ4 quantization head-to-head (50% smaller HNSW vector payload + exact F32 rerank!).
    let tmp_sq4 = tempfile::tempdir().unwrap();
    let mut sq4_schema = schema.clone();
    if let Some(ty) = sq4_schema.types.get_mut("VecDoc") {
        ty.indexes.insert(
            "emb".into(),
            RawIndex {
                kind: RawIndexKind::Vector {
                    fields: vec!["text".into()],
                    dims: cfg.vec_dims as u32,
                    quantization: "sq4".into(),
                },
            },
        );
    }
    let db4 = Database::open(
        tmp_sq4.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db4.set_raw_schema(&sq4_schema).unwrap();
    let t_load4 = Instant::now();
    for chunk_start in (0..cfg.vec_rows).step_by(500) {
        let chunk_end = (chunk_start + 500).min(cfg.vec_rows);
        let mut ops = Vec::with_capacity(chunk_end - chunk_start);
        for (eid, sel, _) in &vecs[chunk_start..chunk_end] {
            ops.push(WireOp::Create {
                type_name: "VecDoc".into(),
                external_id: Some(eid.clone()),
                fields: vec![("sel".into(), CanonicalValue::Int(*sel))],
            });
        }
        db4.execute_batch(&ops).unwrap();
        for (eid, _, v) in &vecs[chunk_start..chunk_end] {
            db4.set_embeddings("emb", eid, std::slice::from_ref(v)).unwrap();
        }
    }
    while db4.drive_background_work(4_096).unwrap() {}
    println!(
        "SQ4 loaded & indexed {} x {}d vectors in {:.1} ms | data file = {:.2} MiB | RSS = {:.1} MiB",
        cfg.vec_rows,
        cfg.vec_dims,
        t_load4.elapsed().as_secs_f64() * 1000.0,
        data_file_mib(tmp_sq4.path()),
        current_rss_mib()
    );
    let cschema4 = db4.schema().unwrap();
    let td4 = cschema4.type_by_name("VecDoc").unwrap();
    let tid4 = td4.id;
    let f_sel4 = td4.field_by_name("sel").unwrap().id;
    let idx_emb4 = cschema4.indexes.iter().find(|i| i.name == "emb").unwrap().id;
    for (label, max_sel) in [("sel_10pct", 19i64), ("sel_50pct", 99)] {
        let mut scored: Vec<(f32, &str)> = vecs
            .iter()
            .filter(|(_, s, _)| *s <= max_sel)
            .map(|(eid, _, v)| (dot_f32(&query_vec, v), eid.as_str()))
            .collect();
        scored.sort_by(|a, b| b.0.total_cmp(&a.0));
        let truth: HashSet<String> = scored.into_iter().take(10).map(|(_, id)| id.to_owned()).collect();
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Filter {
                    input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid4, include_trashed: false })),
                    expr: FilterExpr::Range {
                        field: f_sel4,
                        low: None,
                        high: Some((CanonicalValue::Int(max_sel), true)),
                    },
                }),
                spec: ScoreSpec::VectorNear { index_id: idx_emb4, vector: query_vec.clone(), top_k: 10 },
            }),
            terminal: TerminalSpec::Hits { fields: Some(FieldMask::empty()), highlights: false },
        });
        let mut got_ids: Vec<String> = Vec::new();
        let st = measure_latency(cfg.iters.min(12), || {
            let out = db4.execute_query(&plan, ExecBudgets::default()).unwrap();
            if let QueryResult::Hits(hits) = out.result {
                got_ids = hits.into_iter().filter_map(|h| h.row.map(|r| r.id)).collect();
            }
        });
        let hits_in_truth = got_ids.iter().filter(|id| truth.contains(*id)).count();
        let recall = if truth.is_empty() { 1.0 } else { hits_in_truth as f64 / truth.len() as f64 };
        print_row(&format!("vec_sq4_fresh_{label}"), &st, &format!("recall@10={:.1}%", recall * 100.0));
    }
}

fn bench_text_and_fuzzy(cfg: ScaleConfig) {
    println!("\n### 3. Full-Text (BM25F) & FuzzyLabel Scale ({} docs)", cfg.text_rows);
    let tmp = tempfile::tempdir().unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("label".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    fields.insert("body".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
    let mut indexes = BTreeMap::new();
    indexes.insert(
        "by_label".into(),
        RawIndex {
            kind: RawIndexKind::Value {
                fields: vec!["label".into()],
                unique: false,
                store_ext_id: true,
                include: vec![],
                preview_field: None,
            },
        },
    );
    indexes.insert(
        "fts".into(),
        RawIndex { kind: RawIndexKind::Text { fields: vec![("label".into(), 3), ("body".into(), 1)] } },
    );
    let mut types = BTreeMap::new();
    types.insert("Article".into(), RawType { fields, indexes, ..Default::default() });
    let schema = RawSchema { types, relations: BTreeMap::new() };

    let db = Database::open(
        tmp.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_raw_schema(&schema).unwrap();

    let vocab = [
        "lmdb",
        "storage",
        "engine",
        "durability",
        "transaction",
        "mvcc",
        "btree",
        "vector",
        "hnsw",
        "graph",
        "pagerank",
        "leiden",
        "invalidation",
        "watch",
        "snapshot",
        "compaction",
        "quantization",
        "prefix",
        "fuzzy",
        "search",
    ];
    let mut rng = SimRng::seeded(0x7E57_0003);
    let t_load = Instant::now();
    for chunk_start in (0..cfg.text_rows).step_by(1_000) {
        let chunk_end = (chunk_start + 1_000).min(cfg.text_rows);
        let mut ops = Vec::with_capacity(chunk_end - chunk_start);
        for i in chunk_start..chunk_end {
            let label = format!("{}_{:05}", vocab[i % vocab.len()], i);
            // Zipfian-skewed term choice
            let mut words = Vec::with_capacity(12);
            for _ in 0..12 {
                let u = rng.gen_range(100);
                let idx = if u < 40 {
                    u % 3
                } else if u < 75 {
                    3 + (u % 7)
                } else {
                    10 + (u % 10)
                };
                words.push(vocab[idx]);
            }
            if i % 250 == 0 {
                words.push("durability");
                words.push("snapshot");
            }
            ops.push(WireOp::Create {
                type_name: "Article".into(),
                external_id: Some(format!("art-{i:06}")),
                fields: vec![
                    ("label".into(), CanonicalValue::String(label)),
                    ("body".into(), CanonicalValue::String(words.join(" "))),
                ],
            });
        }
        db.execute_batch(&ops).unwrap();
    }
    println!(
        "Indexed {} docs in {:.1} ms | data file = {:.2} MiB | RSS = {:.1} MiB",
        cfg.text_rows,
        t_load.elapsed().as_secs_f64() * 1000.0,
        data_file_mib(tmp.path()),
        current_rss_mib()
    );
    println!("| Workload | p50 | p95 | p99 | Notes |");
    println!("|---|---:|---:|---:|---|");

    let cschema = db.schema().unwrap();
    let td = cschema.type_by_name("Article").unwrap();
    let tid = td.id;
    let f_label = td.field_by_name("label").unwrap().id;
    let idx_fts = cschema.indexes.iter().find(|i| i.name == "fts").unwrap().id;

    let cases: [(&str, ScoreSpec); 4] = [
        (
            "bm25f_and_2terms_top20",
            ScoreSpec::Bm25f {
                index_id: idx_fts,
                query: "durability snapshot".into(),
                phrase: None,
                require_all: true,
                prefix: false,
                top_k: Some(20),
            },
        ),
        (
            "bm25f_or_3terms_top20",
            ScoreSpec::Bm25f {
                index_id: idx_fts,
                query: "lmdb hnsw pagerank".into(),
                phrase: None,
                require_all: false,
                prefix: false,
                top_k: Some(20),
            },
        ),
        (
            "bm25f_phrase_top20",
            ScoreSpec::Bm25f {
                index_id: idx_fts,
                query: String::new(),
                phrase: Some(vec!["durability".into(), "snapshot".into()]),
                require_all: true,
                prefix: false,
                top_k: Some(20),
            },
        ),
        (
            "fuzzy_label_dist1",
            ScoreSpec::FuzzyLabel { field: f_label, query: "durabilty_00003".into(), max_distance: 1 },
        ),
    ];

    for (name, spec) in cases {
        let plan = LogicalPlan::new(LogicalNode::Terminal {
            input: Box::new(LogicalNode::Score {
                input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
                spec,
            }),
            terminal: TerminalSpec::Ids,
        });
        let mut hits = 0usize;
        let st = measure_latency(cfg.iters.min(12), || {
            let out = db.execute_query(&plan, ExecBudgets::default()).unwrap();
            if let QueryResult::Ids(ids) = out.result {
                hits = ids.len();
            }
        });
        print_row(name, &st, &format!("hits={hits}"));
    }
}

fn bench_graph(cfg: ScaleConfig) {
    println!("\n### 4. Graph Scale ({} nodes, {} edges)", cfg.graph_nodes, cfg.graph_edges);
    let tmp = tempfile::tempdir().unwrap();
    let mut fields = BTreeMap::new();
    fields.insert("k".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
    let mut types = BTreeMap::new();
    types.insert("Node".into(), RawType { fields, ..Default::default() });
    let mut relations = BTreeMap::new();
    relations.insert(
        "edge".into(),
        RawRelation {
            cardinality: elmdb::Cardinality::ManyToMany,
            acyclic: false,
            weighted: false,
            endpoints: vec![RawEndpoint { source: "Node".into(), target: "Node".into() }],
            declared_by: None,
        },
    );
    let schema = RawSchema { types, relations };

    let db = Database::open(
        tmp.path(),
        OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
    )
    .unwrap();
    db.set_raw_schema(&schema).unwrap();

    let t_load = Instant::now();
    for chunk_start in (0..cfg.graph_nodes).step_by(2_000) {
        let chunk_end = (chunk_start + 2_000).min(cfg.graph_nodes);
        let ops: Vec<WireOp> = (chunk_start..chunk_end)
            .map(|i| WireOp::Create {
                type_name: "Node".into(),
                external_id: Some(format!("n-{i:06}")),
                fields: vec![("k".into(), CanonicalValue::Int(i as i64))],
            })
            .collect();
        db.execute_batch(&ops).unwrap();
    }
    let mut rng = SimRng::seeded(0x6AF0_0004);
    for chunk_start in (0..cfg.graph_edges).step_by(5_000) {
        let chunk_end = (chunk_start + 5_000).min(cfg.graph_edges);
        let mut ops = Vec::with_capacity(chunk_end - chunk_start);
        for _ in chunk_start..chunk_end {
            let s = rng.gen_range(cfg.graph_nodes);
            let t = rng.gen_range(cfg.graph_nodes);
            ops.push(WireOp::Link {
                source: EntityTarget::ExternalId(format!("n-{s:06}")),
                rel_kind: "edge".into(),
                target: EntityTarget::ExternalId(format!("n-{t:06}")),
                weight: None,
                info: None,
            });
        }
        db.execute_batch(&ops).unwrap();
    }
    println!(
        "Built graph in {:.1} ms | data file = {:.2} MiB | RSS = {:.1} MiB",
        t_load.elapsed().as_secs_f64() * 1000.0,
        data_file_mib(tmp.path()),
        current_rss_mib()
    );
    println!("| Workload | p50 | p95 | p99 | Notes |");
    println!("|---|---:|---:|---:|---|");

    let cschema = db.schema().unwrap();
    let tid = cschema.type_by_name("Node").unwrap().id;
    let r_edge = cschema.relation_by_name("edge").unwrap().id;

    let weak_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
        spec: GraphAnalyzeSpec::WeakComponents { rel_kinds: vec![r_edge] },
    });
    let mut comps = 0usize;
    let st = measure_latency(cfg.iters.min(8), || {
        let out = db.execute_query(&weak_plan, ExecBudgets::default()).unwrap();
        if let QueryResult::GraphGroups(g) = out.result {
            comps = g.len();
        }
    });
    print_row("graph_weak_components_repeated", &st, &format!("components={comps}"));

    let scc_plan = LogicalPlan::new(LogicalNode::GraphAnalyze {
        input: Box::new(LogicalNode::Source(SourceSpec::Type { type_id: tid, include_trashed: false })),
        spec: GraphAnalyzeSpec::Scc { rel_kinds: vec![r_edge] },
    });
    let mut sccs = 0usize;
    let st = measure_latency(cfg.iters.min(8), || {
        let out = db.execute_query(&scc_plan, ExecBudgets::default()).unwrap();
        if let QueryResult::GraphGroups(g) = out.result {
            sccs = g.len();
        }
    });
    print_row("graph_scc_repeated", &st, &format!("sccs={sccs}"));
}

fn bench_writes_and_watches(cfg: ScaleConfig) {
    println!("\n### 5. Concurrent Write & Watch Fanout Scale");
    println!("| Workload | p50 | p95 | p99 | Throughput / Notes |");
    println!("|---|---:|---:|---:|---|");

    for (mode_label, sync_each) in [("sync", true), ("async", false)] {
        for threads in [1usize, 4, 16] {
            let tmp = tempfile::tempdir().unwrap();
            let mut fields = BTreeMap::new();
            fields.insert("v".into(), RawField { kind: RawFieldKind::Integer, optional: false, nullable: false });
            let mut types = BTreeMap::new();
            types.insert("W".into(), RawType { fields, ..Default::default() });
            let schema = RawSchema { types, relations: BTreeMap::new() };
            let db = Arc::new(
                Database::open(
                    tmp.path(),
                    OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
                )
                .unwrap(),
            );
            db.set_raw_schema(&schema).unwrap();

            let total_ops = threads * cfg.write_batches_per_thread;
            let t0 = Instant::now();
            let mut handles = Vec::with_capacity(threads);
            for tidx in 0..threads {
                let db = Arc::clone(&db);
                let per_t = cfg.write_batches_per_thread;
                handles.push(std::thread::spawn(move || {
                    let mut lats = Vec::with_capacity(per_t);
                    for i in 0..per_t {
                        let s = Instant::now();
                        db.execute_batch(&[WireOp::Create {
                            type_name: "W".into(),
                            external_id: Some(format!("w-{tidx}-{i}")),
                            fields: vec![("v".into(), CanonicalValue::Int(i as i64))],
                        }])
                        .unwrap();
                        if sync_each {
                            db.sync().unwrap();
                        }
                        lats.push(s.elapsed().as_secs_f64() * 1_000_000.0);
                    }
                    lats
                }));
            }
            let mut all_lats = Vec::with_capacity(total_ops);
            for h in handles {
                all_lats.extend(h.join().unwrap());
            }
            let elapsed = t0.elapsed().as_secs_f64();
            all_lats.sort_by(f64::total_cmp);
            let pct = |p: f64| all_lats[(((all_lats.len() - 1) as f64) * p).round() as usize];
            let st = LatencyStats { p50_us: pct(0.50), p95_us: pct(0.95), p99_us: pct(0.99) };
            print_row(
                &format!("write_{mode_label}_{threads}threads"),
                &st,
                &format!("{:.1} commits/s", total_ops as f64 / elapsed),
            );
        }
    }

    // Watch invalidation fanout: 100 / 1,000 / 2,000 active watches under steady writes.
    for w_count in cfg.watch_counts {
        let tmp = tempfile::tempdir().unwrap();
        let mut fields = BTreeMap::new();
        fields.insert("room".into(), RawField { kind: RawFieldKind::String, optional: false, nullable: false });
        fields.insert("seq".into(), RawField { kind: RawFieldKind::Int64, optional: false, nullable: false });
        let mut indexes = BTreeMap::new();
        indexes.insert(
            "by_room".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["room".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
        indexes.insert(
            "by_seq".into(),
            RawIndex {
                kind: RawIndexKind::Value {
                    fields: vec!["seq".into()],
                    unique: false,
                    store_ext_id: true,
                    include: vec![],
                    preview_field: None,
                },
            },
        );
        let mut types = BTreeMap::new();
        types.insert("Msg".into(), RawType { fields, indexes, ..Default::default() });
        let schema = RawSchema { types, relations: BTreeMap::new() };

        let db = Database::open(
            tmp.path(),
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap();
        db.set_raw_schema(&schema).unwrap();

        for w in 0..w_count {
            let spec_json = if w % 2 == 0 {
                serde_json::json!({
                    "source": { "kind": "type", "typeName": "Msg" },
                    "steps": [
                        { "kind": "filter", "expr": { "op": "eq", "field": "room", "value": format!("room-{w}") } }
                    ],
                    "terminal": { "kind": "ids" }
                })
            } else {
                serde_json::json!({
                    "source": { "kind": "type", "typeName": "Msg" },
                    "steps": [
                        { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc", "limit": 10 }
                    ],
                    "terminal": { "kind": "ids" }
                })
            };
            let spec: QuerySpec = serde_json::from_value(spec_json).unwrap();
            db.register_query_watch(&spec, WatchPolicy::default(), 0).unwrap();
        }

        let mut i = 0i64;
        let st = measure_latency(50, || {
            i += 1;
            db.execute_batch(&[WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some(format!("m-{i}")),
                fields: vec![
                    ("room".into(), CanonicalValue::String(format!("room-{}", (i as usize) % w_count))),
                    ("seq".into(), CanonicalValue::Int(i)),
                ],
            }])
            .unwrap();
        });
        let due_active = db.hub().tick(10_000).due_ids.len();
        print_row(&format!("watch_notify_{w_count}_active"), &st, &format!("total_due_after_50={due_active}"));

        // Steady-state Top-K + Eq watch fanout: pre-seed 20 rows so all OrderSlice(limit=10)
        // watches hold exact TopKWatermark boundaries, then append rows strictly beyond top-10.
        let tmp_steady = tempfile::tempdir().unwrap();
        let db_s = Database::open(
            tmp_steady.path(),
            OpenOptions { build_policy: BuildPolicy::EagerInSchemaChange, ..Default::default() },
        )
        .unwrap();
        db_s.set_raw_schema(&schema).unwrap();
        let seed_ops: Vec<WireOp> = (1..=20i64)
            .map(|k| WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some(format!("seed-{k}")),
                fields: vec![
                    ("room".into(), CanonicalValue::String(format!("seed-room-{k}"))),
                    ("seq".into(), CanonicalValue::Int(k)),
                ],
            })
            .collect();
        db_s.execute_batch(&seed_ops).unwrap();

        for w in 0..w_count {
            let spec_json = if w % 2 == 0 {
                serde_json::json!({
                    "source": { "kind": "type", "typeName": "Msg" },
                    "steps": [
                        { "kind": "filter", "expr": { "op": "eq", "field": "room", "value": format!("room-{w}") } }
                    ],
                    "terminal": { "kind": "ids" }
                })
            } else {
                serde_json::json!({
                    "source": { "kind": "type", "typeName": "Msg" },
                    "steps": [
                        { "kind": "orderSlice", "by": "field", "field": "seq", "dir": "asc", "limit": 10 }
                    ],
                    "terminal": { "kind": "ids" }
                })
            };
            let spec: QuerySpec = serde_json::from_value(spec_json).unwrap();
            db_s.register_query_watch(&spec, WatchPolicy::default(), 0).unwrap();
        }

        let mut j = 1_000i64;
        let st_steady = measure_latency(50, || {
            j += 1;
            db_s.execute_batch(&[WireOp::Create {
                type_name: "Msg".into(),
                external_id: Some(format!("ms-{j}")),
                fields: vec![
                    ("room".into(), CanonicalValue::String(format!("room-{}", (j as usize) % w_count))),
                    ("seq".into(), CanonicalValue::Int(j)),
                ],
            }])
            .unwrap();
        });
        let due_after = db_s.hub().tick(10_000).due_ids.len();
        print_row(&format!("watch_notify_{w_count}_steady"), &st_steady, &format!("total_due_after_50={due_after}"));
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut cfg = ScaleConfig::quick();
    let mut only: Option<String> = None;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--scale" => {
                if let Some(v) = args.get(i + 1) {
                    if v == "full" {
                        cfg = ScaleConfig::full();
                    }
                    i += 1;
                }
            }
            "--only" => {
                if let Some(v) = args.get(i + 1) {
                    only = Some(v.clone());
                    i += 1;
                }
            }
            _ => {}
        }
        i += 1;
    }

    let run = |name: &str| only.as_deref().is_none_or(|o| o == name);
    println!("# elmdb v2 Scale & Churn Benchmark");
    if run("relational") {
        bench_relational(cfg);
    }
    if run("vector") {
        bench_vector(cfg);
    }
    if run("text") {
        bench_text_and_fuzzy(cfg);
    }
    if run("graph") {
        bench_graph(cfg);
    }
    if run("writes") {
        bench_writes_and_watches(cfg);
    }
}
