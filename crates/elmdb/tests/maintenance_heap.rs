//! Isolated `dhat` heap-growth gate: one test per executable so no other test can allocate
//! concurrently inside a measured window.
//!
//! Run with:
//! `cargo test -p elmdb --release --test maintenance_heap -- --ignored --exact maintenance_heap_bounds --nocapture`

mod support;

use std::hint::black_box;
use std::time::Instant;

use elmdb::{ExecBudgets, PrimaryRecord};
use support::Fixture;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

fn measure(name: &str, budget_mib: usize, operation: impl FnOnce()) {
    let t0 = Instant::now();
    let _profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
    operation();
    let stats = dhat::HeapStats::get();
    eprintln!(
        "{name}: peak_heap_bytes={} budget_bytes={} elapsed_ms={}",
        stats.max_bytes,
        budget_mib * 1024 * 1024,
        t0.elapsed().as_millis()
    );
    dhat::assert!(stats.max_bytes <= budget_mib * 1024 * 1024);
}

/// Measures peak heap of `operation` at two corpus sizes and bounds growth per entity between them.
fn measure_growth_on(
    name: &str,
    per_entity_bytes: usize,
    sizes: [usize; 2],
    fixtures: &[Fixture; 2],
    operation: impl Fn(&Fixture),
) {
    let t0 = Instant::now();
    let peaks = [0, 1].map(|idx| {
        let _profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
        operation(&fixtures[idx]);
        dhat::HeapStats::get().max_bytes
    });
    let span = sizes[1] - sizes[0];
    let delta = peaks[1].saturating_sub(peaks[0]);
    let growth = delta / span;
    eprintln!(
        "{name}/{}..{}: peak_heap_bytes={}..{} growth_per_entity_bytes={growth} allowance_bytes={per_entity_bytes} elapsed_ms={}",
        sizes[0],
        sizes[1],
        peaks[0],
        peaks[1],
        t0.elapsed().as_millis()
    );
    assert!(
        delta <= per_entity_bytes * span,
        "{name} grew {:.2} bytes per entity ({delta} / {span}), more than {per_entity_bytes}",
        delta as f64 / span as f64
    );
}

/// Measures heap retained by an open database across two corpus sizes.
///
/// Corpus seeding runs outside `dhat::Profiler` so `dhat` measures steady-state heap retained by
/// opening and exercising a live `Database` over `sizes[0]` vs `sizes[1]` entities rather than
/// historical CoW branch pages accumulated in `hardwood`'s bounded 4 MiB `KEEPS_ABOVE` cache
/// across 60 vs 120 seeding batches (or 15 minutes of DWARF unwinding during fixture setup).
fn measure_kept_growth(
    name: &str,
    per_entity_bytes: usize,
    sizes: [usize; 2],
    make_fixture: impl Fn(usize) -> Fixture,
) {
    let t0 = Instant::now();
    let dirs = sizes.map(|rows| {
        let f = make_fixture(rows);
        f.db.close().unwrap();
        f.directory
    });
    let kept = [0, 1].map(|idx| {
        let _profiler = dhat::Profiler::builder().testing().trim_backtraces(Some(4)).build();
        let db = elmdb::Database::open(dirs[idx].path(), elmdb::OpenOptions::default()).unwrap();
        let _ = black_box(db.get_row("Doc-00000000").unwrap());
        db.execute_batch(&[elmdb::WireOp::Patch {
            target: elmdb::EntityTarget::ExternalId("Doc-00000000".into()),
            fields: vec![("body".into(), elmdb::CanonicalValue::String("warm".into()))],
        }])
        .unwrap();
        let kept = dhat::HeapStats::get().curr_bytes;
        black_box(&db);
        kept
    });
    assert!(kept[1] > 0, "{name} kept nothing at {} entities", sizes[1]);
    let span = sizes[1] - sizes[0];
    let delta = kept[1].saturating_sub(kept[0]);
    let growth = delta / span;
    eprintln!(
        "{name}/{}..{}: kept_heap_bytes={}..{} growth_per_entity_bytes={growth} allowance_bytes={per_entity_bytes} elapsed_ms={}",
        sizes[0],
        sizes[1],
        kept[0],
        kept[1],
        t0.elapsed().as_millis()
    );
    assert!(
        delta <= per_entity_bytes * span,
        "{name} kept {:.2} bytes per entity ({delta} / {span}), more than {per_entity_bytes}",
        delta as f64 / span as f64
    );
}

#[test]
#[ignore = "dedicated heap gate: cargo test -p elmdb --release --test maintenance_heap -- --ignored --exact maintenance_heap_bounds --nocapture"]
fn maintenance_heap_bounds() {
    // Creating/opening the database and deriving initial indexes are outside the profiler window.
    for rows in [1000, 10_000] {
        let fixture = Fixture::new(rows, false, true);
        measure(&format!("export/{rows}"), 4, || {
            let mut entities = 0usize;
            let mut relations = 0usize;
            fixture
                .db
                .visit_primary(|record| {
                    match record {
                        PrimaryRecord::Entity(_) => entities += 1,
                        PrimaryRecord::Relation(_) => relations += 1,
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!((entities, relations), (fixture.rows, fixture.rows));
        });
        let transfer = tempfile::tempdir().unwrap();
        let file = transfer.path().join("records.json");
        measure(&format!("dump/{rows}"), 8, || {
            let report = elmdb::dump::dump(&fixture.db, &file).unwrap();
            assert_eq!((report.entities, report.relations), (rows as u64, rows as u64));
        });
        measure(&format!("load/{rows}"), 32, || {
            let report = elmdb::dump::load(&file, transfer.path().join("restored")).unwrap();
            assert_eq!((report.entities, report.relations), (rows as u64, rows as u64));
        });
        measure(&format!("value_rebuild/{rows}"), 4, || fixture.db.rebuild(Some("tags")).unwrap());
        fixture.assert_limited_query();
        assert!(fixture.db.check(None).unwrap().is_clean());
        black_box(&fixture.directory);
    }

    // `hardwood` R11 keeps up to `KEEPS_ABOVE = 1024` branch pages (4 MiB) + `KEEPS = 256` leaf
    // pages (1 MiB) per `Db`; 10 MiB bounds `text_rebuild` (~8.25 MiB peak) cleanly across platforms.
    for rows in [1000, 10_000] {
        let fixture = Fixture::new(rows, true, false);
        measure(&format!("text_rebuild/{rows}"), 10, || fixture.db.rebuild(Some("text")).unwrap());
        assert!(fixture.db.check(None).unwrap().is_clean());
    }

    // Eight 250-byte Value indexes per entity (~2 KiB indexed data/entity); streaming rebuild and check
    // must stay below 256 B/entity growth, including storage buffers retained across operations.
    let wide = [Fixture::with_tags(6_000, 250, false, false), Fixture::with_tags(12_000, 250, false, false)];
    measure_growth_on("full_rebuild", 256, [6_000, 12_000], &wide, |fixture| fixture.db.rebuild(None).unwrap());
    measure_growth_on("full_check", 256, [6_000, 12_000], &wide, |fixture| {
        assert!(fixture.db.check(None).unwrap().is_clean());
    });
    drop(wide);

    let vectors = [Fixture::with_vectors(1_000, 256), Fixture::with_vectors(2_000, 256)];
    measure_growth_on("vector_rebuild", 1536, [1_000, 2_000], &vectors, |fixture| {
        fixture.db.rebuild(Some("meaning")).unwrap();
    });
    for fixture in &vectors {
        assert!(fixture.db.check(Some("meaning")).unwrap().is_clean());
    }
    drop(vectors);

    // Reuse the immutable 5k and 10k graph fixtures across all read-only graph queries.
    // Run `assert_graph_read` AFTER `measure_growth_on` so both 5k and 10k fixtures start in the
    // exact same CSR-cache state (cold-vs-cold on the first read, warm-vs-warm on subsequent reads).
    let graphs = [Fixture::graph(5_000, 5), Fixture::graph(10_000, 5)];
    for read in
        ["rank", "rankCounted", "weakComponents", "strongComponents", "topological", "similar", "similarAdamicAdar"]
    {
        measure_growth_on(read, 256, [5_000, 10_000], &graphs, |fixture| {
            black_box(fixture.db.execute_query_spec(&fixture.graph_read(read), ExecBudgets::default()).unwrap());
        });
        graphs[0].assert_graph_read(read);
    }
    measure_growth_on("communities", 1024, [5_000, 10_000], &graphs, |fixture| {
        black_box(fixture.db.execute_query_spec(&fixture.graph_read("communities"), ExecBudgets::default()).unwrap());
    });
    graphs[0].assert_graph_read("communities");
    drop(graphs);

    let weighted = [Fixture::weighted_graph(5_000, 5), Fixture::weighted_graph(10_000, 5)];
    measure_growth_on("rankWeighted", 256, [5_000, 10_000], &weighted, |fixture| {
        black_box(fixture.db.execute_query_spec(&fixture.graph_read("rankWeighted"), ExecBudgets::default()).unwrap());
    });
    weighted[0].assert_graph_read("rankWeighted");
    drop(weighted);

    let ranked_fixtures = [Fixture::ranked_graph(5_000, 5), Fixture::ranked_graph(10_000, 5)];
    measure_growth_on("ranked", 16, [5_000, 10_000], &ranked_fixtures, |fixture| {
        black_box(fixture.db.execute_query_spec(&fixture.graph_read("ranked"), ExecBudgets::default()).unwrap());
    });
    ranked_fixtures[0].assert_graph_read("ranked");
    drop(ranked_fixtures);

    // An open database must not retain heap proportional to entity or edge count (CommitRing is bounded).
    measure_kept_growth("graphKept", 32, [5_000, 10_000], |rows| Fixture::graph(rows, 5));
    measure_kept_growth("rankIndexKept", 32, [5_000, 10_000], |rows| Fixture::ranked_graph(rows, 5));
}
