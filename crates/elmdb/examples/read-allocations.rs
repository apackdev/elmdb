//! Counts heap allocations and bytes allocated per read across the four canonical read workloads
//! (`field`, `page`, `page_projected`, `all_rows`) using `dhat`, and emits the SHA-256 digest of
//! each verified answer so `scripts/check-read-profile.py` proves byte-identical answers with Node.

#[path = "../tests/support/reads.rs"]
mod reads;

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

use sha2::{Digest, Sha256};

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let json = match args.as_slice() {
        [] => false,
        [flag] if flag == "--json" => true,
        _ => panic!("usage: read-allocations [--json]"),
    };
    let messages = reads::Messages::new(10_000);
    let mut measurements = Vec::new();
    for workload in messages.workloads() {
        let canonical = workload.assert_answer(&messages.db, messages.rows);
        let answer = canonical.len();
        let answer_sha256: String = Sha256::digest(&canonical).iter().map(|byte| format!("{byte:02x}")).collect();
        let reads: u64 = if workload.name == "all_rows" { 3 } else { 100 };
        let _profiler = dhat::Profiler::builder().testing().build();
        for _ in 0..reads {
            std::hint::black_box(workload.execute_raw(std::hint::black_box(&messages.db)));
        }
        let stats = dhat::HeapStats::get();
        measurements.push(serde_json::json!({
            "workload": workload.name,
            "iterations": reads,
            "answerBytes": answer,
            "answerSha256": answer_sha256,
            "totalAllocations": stats.total_blocks,
            "totalAllocatedBytes": stats.total_bytes,
            "peakHeapBytes": stats.max_bytes,
        }));
        if !json {
            println!(
                "{}: answer_bytes={answer} allocations_per_read={} allocated_bytes_per_read={} peak_heap_bytes={}",
                workload.name,
                stats.total_blocks / reads,
                stats.total_bytes / reads,
                stats.max_bytes
            );
        }
    }
    if json {
        println!(
            "{}",
            serde_json::json!({
                "schemaVersion": 1,
                "measurement": "rust-read-allocations",
                "fixture": {"version": reads::FIXTURE_VERSION, "rows": messages.rows},
                "instrumentation": "dhat; fixture and warmup excluded; preexisting/native/mapped memory excluded",
                "debugAssertions": cfg!(debug_assertions),
                "workloads": measurements,
            })
        );
    }
    std::hint::black_box(&messages.directory);
}
