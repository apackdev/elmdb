//! Public API Criterion benchmarks with case IDs aligned with `main` so `cargo xtask compare`
//! pairs two builds automatically. Setup is excluded from measurement windows.

#[path = "../tests/support/mod.rs"]
mod support;

use std::hint::black_box;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use elmdb::{CanonicalValue, CommitReturnFlags, EntityTarget, ExecBudgets, WireOp, encode_batch};
use elmdb_projections::value::encode_compound_values;
use support::Fixture;

/// The entity counts the maintenance cases run at: 1,000 unless `ELMDB_BENCH_ROWS` lists others,
/// comma-separated (e.g. `1000,10000`) to see how each cost grows with corpus size.
fn sizes() -> Vec<usize> {
    std::env::var("ELMDB_BENCH_ROWS").map_or_else(
        |_| vec![1000],
        |sizes| sizes.split(',').map(|n| n.trim().parse().expect("ELMDB_BENCH_ROWS lists entity counts")).collect(),
    )
}

fn maintenance(c: &mut Criterion) {
    let mut keys = c.benchmark_group("key_encode");
    for size in [16, 128, 1024] {
        let doc = CanonicalValue::String("Doc".into());
        let body = CanonicalValue::String("x".repeat(size));
        let num = CanonicalValue::float(42.0).unwrap();
        let parts = [&doc, &body, &num];
        keys.throughput(Throughput::Bytes(size as u64));
        keys.bench_with_input(BenchmarkId::from_parameter(size), &parts, |b, parts| {
            b.iter(|| black_box(encode_compound_values(black_box(parts))))
        });
    }
    keys.finish();

    let mut wire = c.benchmark_group("wire_encode");
    for size in [16, 128, 1024] {
        let ops = [WireOp::Create {
            type_name: "Doc".into(),
            external_id: Some("Doc-00000001".into()),
            fields: vec![
                ("body".into(), CanonicalValue::String("x".repeat(size))),
                ("n".into(), CanonicalValue::Int(42)),
            ],
        }];
        wire.throughput(Throughput::Bytes(size as u64));
        wire.bench_with_input(BenchmarkId::from_parameter(size), &ops, |b, ops| {
            b.iter(|| black_box(encode_batch(CommitReturnFlags::NONE, black_box(ops))))
        });
    }
    wire.finish();

    for rows in sizes() {
        let fixture = Fixture::new(rows, true, false);
        fixture.assert_limited_query();
        let reads = fixture.limited_query();
        let mut group = c.benchmark_group("maintenance");
        group.throughput(Throughput::Elements(fixture.rows as u64));
        group.bench_function(BenchmarkId::new("value_rebuild", rows), |b| {
            b.iter(|| fixture.db.rebuild(Some("tags")).unwrap())
        });
        group.bench_function(BenchmarkId::new("text_rebuild", rows), |b| {
            b.iter(|| fixture.db.rebuild(Some("text")).unwrap())
        });
        group.bench_function(BenchmarkId::new("export", rows), |b| {
            b.iter(|| {
                let mut count = 0usize;
                fixture
                    .db
                    .visit_primary(|record| {
                        black_box(record);
                        count += 1;
                        Ok(())
                    })
                    .unwrap();
                black_box(count)
            })
        });
        group.finish();

        // A query returns at most 50 IDs; its input corpus size belongs in the ID, not in throughput.
        c.bench_function(&format!("indexed_limit/{rows}"), |b| {
            b.iter(|| black_box(fixture.db.execute_query_spec(black_box(&reads), ExecBudgets::default()).unwrap()))
        });
        assert!(fixture.db.check(None).unwrap().is_clean());
        black_box(&fixture.directory);

        // Five edges per document: running each graph algorithm over it.
        let graph = Fixture::graph(rows, 5);
        let mut group = c.benchmark_group("graph");
        group.throughput(Throughput::Elements(rows as u64));
        for read in [
            "weakComponents",
            "strongComponents",
            "rank",
            "personalized",
            "communities",
            "topological",
            "similar",
            "similarAdamicAdar",
        ] {
            graph.assert_graph_read(read);
            let request = graph.graph_read(read);
            group.bench_function(BenchmarkId::new(read, rows), |b| {
                b.iter(|| black_box(graph.db.execute_query_spec(black_box(&request), ExecBudgets::default()).unwrap()))
            });
        }

        // The same graph with a Rank index: top ten read directly from the index.
        let ranked = Fixture::ranked_graph(rows, 5);
        ranked.assert_graph_read("ranked");
        let request = ranked.graph_read("ranked");
        group.bench_function(BenchmarkId::new("ranked", rows), |b| {
            b.iter(|| black_box(ranked.db.execute_query_spec(black_box(&request), ExecBudgets::default()).unwrap()))
        });
        black_box(&ranked.directory);

        // Incremental link/unlink cost on a Rank index over local, hub, and clustered topologies.
        let local = Fixture::ranked_local_graph(rows, 5);
        local.assert_graph_read("ranked");
        let link_local = [WireOp::Link {
            source: EntityTarget::ExternalId("Doc-00000000".into()),
            rel_kind: "refs".into(),
            target: EntityTarget::ExternalId(format!("Doc-{:08}", rows / 2)),
            weight: None,
            info: None,
        }];
        let unlink_local = [WireOp::Unlink {
            source: EntityTarget::ExternalId("Doc-00000000".into()),
            rel_kind: Some("refs".into()),
            target: Some(EntityTarget::ExternalId(format!("Doc-{:08}", rows / 2))),
        }];
        // Ensure the benchmarked toggle edge is absent before iterating link+unlink pairs.
        local.db.execute_batch(&unlink_local).unwrap();
        while local.db.drive_background_work(10_000).unwrap() {}
        group.bench_function(BenchmarkId::new("rankIndexChange/local", rows), |b| {
            b.iter(|| {
                local.db.execute_batch(black_box(&link_local)).unwrap();
                while local.db.drive_background_work(10_000).unwrap() {}
                local.db.execute_batch(black_box(&unlink_local)).unwrap();
                while local.db.drive_background_work(10_000).unwrap() {}
            })
        });
        assert!(local.db.check(Some("docRank")).unwrap().is_clean());
        black_box(&local.directory);

        let hubs = Fixture::ranked_hub_graph(rows, 5);
        hubs.assert_graph_read("ranked");
        for (name, source) in [("hubs", rows - 1), ("hubSource", 0)] {
            let link = [WireOp::Link {
                source: EntityTarget::ExternalId(format!("Doc-{source:08}")),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId(format!("Doc-{:08}", rows / 2)),
                weight: None,
                info: None,
            }];
            let unlink = [WireOp::Unlink {
                source: EntityTarget::ExternalId(format!("Doc-{source:08}")),
                rel_kind: Some("refs".into()),
                target: Some(EntityTarget::ExternalId(format!("Doc-{:08}", rows / 2))),
            }];
            hubs.db.execute_batch(&unlink).unwrap();
            while hubs.db.drive_background_work(10_000).unwrap() {}
            group.bench_function(BenchmarkId::new(format!("rankIndexChange/{name}"), rows), |b| {
                b.iter(|| {
                    hubs.db.execute_batch(black_box(&link)).unwrap();
                    while hubs.db.drive_background_work(10_000).unwrap() {}
                    hubs.db.execute_batch(black_box(&unlink)).unwrap();
                    while hubs.db.drive_background_work(10_000).unwrap() {}
                })
            });
        }
        assert!(hubs.db.check(Some("docRank")).unwrap().is_clean());
        black_box(&hubs.directory);

        let clustered = Fixture::ranked_clustered_graph(rows, 5);
        clustered.assert_graph_read("ranked");
        for (name, target) in [("clustered", rows - 2), ("clusteredAcross", 0)] {
            let link = [WireOp::Link {
                source: EntityTarget::ExternalId(format!("Doc-{:08}", rows - 1)),
                rel_kind: "refs".into(),
                target: EntityTarget::ExternalId(format!("Doc-{target:08}")),
                weight: None,
                info: None,
            }];
            let unlink = [WireOp::Unlink {
                source: EntityTarget::ExternalId(format!("Doc-{:08}", rows - 1)),
                rel_kind: Some("refs".into()),
                target: Some(EntityTarget::ExternalId(format!("Doc-{target:08}"))),
            }];
            clustered.db.execute_batch(&unlink).unwrap();
            while clustered.db.drive_background_work(10_000).unwrap() {}
            group.bench_function(BenchmarkId::new(format!("rankIndexChange/{name}"), rows), |b| {
                b.iter(|| {
                    clustered.db.execute_batch(black_box(&link)).unwrap();
                    while clustered.db.drive_background_work(10_000).unwrap() {}
                    clustered.db.execute_batch(black_box(&unlink)).unwrap();
                    while clustered.db.drive_background_work(10_000).unwrap() {}
                })
            });
        }
        assert!(clustered.db.check(Some("docRank")).unwrap().is_clean());
        black_box(&clustered.directory);

        let weighted = Fixture::weighted_graph(rows, 5);
        weighted.assert_graph_read("rankWeighted");
        let request = weighted.graph_read("rankWeighted");
        group.bench_function(BenchmarkId::new("rankWeighted", rows), |b| {
            b.iter(|| black_box(weighted.db.execute_query_spec(black_box(&request), ExecBudgets::default()).unwrap()))
        });
        group.finish();
        black_box(&graph.directory);
        black_box(&weighted.directory);
    }
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(20)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    targets = maintenance
}
criterion_main!(benches);
