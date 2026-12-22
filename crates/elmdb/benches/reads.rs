//! Read benchmarks over the canonical 10,000-row message store: each workload verifies its exact
//! answer against the deterministic oracle before timing begins.

#[path = "../tests/support/reads.rs"]
mod reads;

use std::hint::black_box;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use reads::Messages;

fn read_bytes(c: &mut Criterion) {
    let messages = Messages::new(10_000);
    let mut group = c.benchmark_group("read_bytes");
    for workload in messages.workloads() {
        workload.assert_answer(&messages.db, messages.rows);
        group.bench_function(BenchmarkId::from_parameter(workload.name), |b| {
            b.iter(|| black_box(workload.execute_raw(black_box(&messages.db))))
        });
    }
    group.finish();
    black_box(&messages.directory);
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(30)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(4));
    targets = read_bytes
}
criterion_main!(benches);
