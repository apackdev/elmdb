//! Instruction counts of the operations the Criterion benchmarks time (`maintenance.rs`, `reads.rs`),
//! each run once under Valgrind's Callgrind. A count doesn't move with the machine or its load, so two
//! runs of one commit read the same and a change shows in one run of each (`docs/architecture/testing.md`,
//! Instruction counts). Each setup, its fixture, and its answer check are outside the count. Valgrind runs
//! on Linux, so elsewhere this says so and exits.

/// Every allocation of this benchmark, from one address range that only moves forward. glibc's `malloc`
/// costs what the heap's shape makes it, and that shape follows the CPU and the binary. Here an allocation
/// costs the same whatever came before it, so a count moves when the work does; a new allocation still
/// costs its instructions, and `scripts/diagnostics-overhead.py` counts them apart. It frees nothing, so
/// `realloc` always copies. C libraries' own `malloc` stays glibc's. Valgrind runs on Linux x86_64/aarch64.
#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
mod bump {
    use std::alloc::{GlobalAlloc, Layout};
    use std::sync::atomic::{
        AtomicU8, AtomicUsize,
        Ordering::{Acquire, Relaxed, Release},
    };

    /// The range reserved, of which only what is written takes memory: past every case's total, setup
    /// included, and within what Valgrind will map.
    const RESERVED: usize = 4 << 30;
    /// What `malloc` promises, so that a copy or a comparison takes the path it would there.
    const MIN_ALIGN: usize = 16;

    const UNINIT: u8 = 0;
    const INITIALIZING: u8 = 1;
    const READY: u8 = 2;

    pub struct Bump;

    static INIT_STATE: AtomicU8 = AtomicU8::new(UNINIT);
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    static END: AtomicUsize = AtomicUsize::new(0);

    unsafe extern "C" {
        fn mmap(addr: *mut u8, len: usize, prot: i32, flags: i32, fd: i32, offset: i64) -> *mut u8;
        fn write(fd: i32, buf: *const std::ffi::c_void, count: usize) -> isize;
    }

    /// Reserves the range exactly once with Acquire/Release publication and zero allocator reentrancy.
    #[cold]
    fn reserve() {
        if INIT_STATE.compare_exchange(UNINIT, INITIALIZING, Acquire, Acquire).is_ok() {
            const PROT_READ_WRITE: i32 = 1 | 2;
            // Linux x86_64/aarch64 ABI constants: MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE.
            const MAP_PRIVATE_ANONYMOUS_NORESERVE: i32 = 0x02 | 0x20 | 0x4000;
            // SAFETY: a new anonymous mapping at an address the kernel chooses touches nothing existing.
            let base = unsafe {
                mmap(std::ptr::null_mut(), RESERVED, PROT_READ_WRITE, MAP_PRIVATE_ANONYMOUS_NORESERVE, -1, 0)
            };
            if base as isize == -1 || base.is_null() {
                let msg = b"reserving the benchmark's allocations failed\n";
                // SAFETY: raw stderr syscall avoids allocator reentrancy inside GlobalAlloc.
                let _ = unsafe { write(2, msg.as_ptr().cast(), msg.len()) };
                std::process::abort();
            }
            let base_addr = base as usize;
            let Some(end_addr) = base_addr.checked_add(RESERVED) else {
                std::process::abort();
            };
            NEXT.store(base_addr, Relaxed);
            END.store(end_addr, Relaxed);
            INIT_STATE.store(READY, Release);
        } else {
            while INIT_STATE.load(Acquire) != READY {
                std::hint::spin_loop();
            }
        }
    }

    /// Named so that a Callgrind file can count the allocations, and never inlined so that it stays
    /// there to count.
    #[inline(never)]
    fn bump_allocation(layout: Layout) -> *mut u8 {
        if INIT_STATE.load(Acquire) != READY {
            reserve();
        }
        let align = layout.align().max(MIN_ALIGN);
        let mask = align - 1;
        let end_limit = END.load(Relaxed);
        let mut cur = NEXT.load(Relaxed);
        loop {
            let Some(start) = cur.checked_add(mask).map(|v| v & !mask) else {
                std::process::abort();
            };
            let Some(end) = start.checked_add(layout.size()) else {
                std::process::abort();
            };
            if end > end_limit {
                std::process::abort();
            }
            match NEXT.compare_exchange_weak(cur, end, Relaxed, Relaxed) {
                Ok(_) => return start as *mut u8,
                Err(actual) => cur = actual,
            }
        }
    }

    // SAFETY: `reserve()` publishes `NEXT` and `END` with Release/Acquire before any thread allocates;
    // `bump_allocation` hands out non-overlapping, checked, aligned ranges via CAS strictly within the
    // never-unmapped region and aborts on overflow or exhaustion; `dealloc` leaves every range intact.
    unsafe impl GlobalAlloc for Bump {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            bump_allocation(layout)
        }

        unsafe fn dealloc(&self, _ptr: *mut u8, _layout: Layout) {}
    }
}

#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
#[global_allocator]
static ALLOCATOR: bump::Bump = bump::Bump;

#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../tests/support/mod.rs"]
mod support;

#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../tests/support/reads.rs"]
mod reads;

#[cfg(target_os = "linux")]
use std::hint::black_box;

#[cfg(target_os = "linux")]
use elmdb::{CanonicalValue, EntityTarget, ExecBudgets, QueryAnswer, QuerySpec, WireOp};
#[cfg(target_os = "linux")]
use elmdb_projections::value::{EncodedValueTuple, encode_compound_values};
#[cfg(target_os = "linux")]
use gungraun::{library_benchmark, library_benchmark_group, main};

/// The rows the maintenance operations run over: the smaller of the Criterion benchmark's two sizes,
/// which Valgrind's slowdown keeps to seconds.
#[cfg(target_os = "linux")]
const ROWS: usize = 1000;

/// The messages the reads run over, as many as the Criterion read benchmark's.
#[cfg(target_os = "linux")]
const MESSAGES: usize = 10_000;

/// Enough documents that a local link change exercises bounded local Push PageRank updates.
#[cfg(target_os = "linux")]
const NEAR_ROWS: usize = 4000;

#[cfg(target_os = "linux")]
fn key_parts(size: usize) -> [CanonicalValue; 3] {
    [
        CanonicalValue::String("Doc".into()),
        CanonicalValue::String("x".repeat(size)),
        CanonicalValue::float(42.0).unwrap(),
    ]
}

// Sizes aligned with Criterion `maintenance.rs`: 16 and 128 encode exact keys; 1024 exceeds
// `MAX_VALUE_PART_BYTES` (240) and measures the `cut`-capped prefix encoding path.
#[cfg(target_os = "linux")]
#[library_benchmark]
#[benches::bytes(args = [16, 128, 1024], setup = key_parts)]
fn key_encode(parts: [CanonicalValue; 3]) -> EncodedValueTuple {
    let refs = [&parts[0], &parts[1], &parts[2]];
    black_box(encode_compound_values(black_box(&refs)))
}

#[cfg(target_os = "linux")]
fn fixture() -> support::Fixture {
    let fixture = support::Fixture::new(ROWS, true, false);
    fixture.assert_limited_query();
    // The store's directory lives as long as the fixture the benchmark hands back.
    assert!(fixture.directory.path().is_dir());
    fixture
}

#[cfg(target_os = "linux")]
#[library_benchmark]
#[bench::rows(setup = fixture)]
fn value_rebuild(fixture: support::Fixture) -> support::Fixture {
    fixture.db.rebuild(Some("tags")).unwrap();
    fixture
}

#[cfg(target_os = "linux")]
#[library_benchmark]
#[bench::rows(setup = fixture)]
fn text_rebuild(fixture: support::Fixture) -> support::Fixture {
    fixture.db.rebuild(Some("text")).unwrap();
    fixture
}

// Defined outside `#[library_benchmark] fn export` so the closure passed to generic `visit_primary`
// does not live inside `__gungraun_wrapper_mod` (which would otherwise match Callgrind's default
// `--toggle-collect=*::__gungraun_wrapper_mod::*` and toggle collection OFF for `visit_primary`).
#[cfg(target_os = "linux")]
fn run_export(db: &elmdb::Database) -> usize {
    let mut count = 0usize;
    db.visit_primary(|record| {
        black_box(record);
        count += 1;
        Ok(())
    })
    .unwrap();
    count
}

#[cfg(target_os = "linux")]
#[library_benchmark]
#[bench::rows(setup = fixture)]
fn export(fixture: support::Fixture) -> (support::Fixture, usize) {
    let count = run_export(&fixture.db);
    (fixture, black_box(count))
}

#[cfg(target_os = "linux")]
fn limited() -> (support::Fixture, QuerySpec) {
    let fixture = fixture();
    let reads = fixture.limited_query();
    (fixture, reads)
}

#[cfg(target_os = "linux")]
#[library_benchmark]
#[bench::rows(setup = limited)]
fn indexed_limit((fixture, reads): (support::Fixture, QuerySpec)) -> (support::Fixture, QueryAnswer) {
    let answer = fixture.db.execute_query_spec(black_box(&reads), ExecBudgets::default()).unwrap();
    (fixture, black_box(answer))
}

/// The message store and one of its workloads, its exact answer verified before counting begins.
#[cfg(target_os = "linux")]
fn workload(name: &str) -> (reads::Messages, reads::Workload) {
    let messages = reads::Messages::new(MESSAGES);
    let workload = messages.workloads().into_iter().find(|w| w.name == name).expect("a workload of that name");
    workload.assert_answer(&messages.db, messages.rows);
    assert!(messages.directory.path().is_dir());
    (messages, workload)
}

#[cfg(target_os = "linux")]
#[library_benchmark]
#[benches::workload(args = ["field", "page", "page_projected", "all_rows"], setup = workload)]
fn read_bytes((messages, workload): (reads::Messages, reads::Workload)) -> (reads::Messages, reads::RawReadOutput) {
    let answer = workload.execute_raw(black_box(&messages.db));
    (messages, black_box(answer))
}

#[cfg(target_os = "linux")]
library_benchmark_group!(name = keys, benchmarks = [key_encode]);

#[cfg(target_os = "linux")]
library_benchmark_group!(name = maintenance, benchmarks = [value_rebuild, text_rebuild, export, indexed_limit]);

#[cfg(target_os = "linux")]
fn one_write() -> (support::Fixture, Vec<WireOp>) {
    let ops = vec![WireOp::Patch {
        target: EntityTarget::ExternalId("Doc-00000000".into()),
        fields: vec![("body".into(), CanonicalValue::String("changed".into()))],
    }];
    (support::Fixture::new(ROWS, false, false), ops)
}

// One plain write: acquiring the writer, patching one entity, and committing (not synced).
#[cfg(target_os = "linux")]
#[library_benchmark]
#[bench::one(setup = one_write)]
fn small_write((fixture, ops): (support::Fixture, Vec<WireOp>)) -> support::Fixture {
    black_box(fixture.db.execute_batch(black_box(&ops)).unwrap());
    fixture
}

#[cfg(target_os = "linux")]
library_benchmark_group!(name = write, benchmarks = [small_write]);

#[cfg(target_os = "linux")]
library_benchmark_group!(name = read, benchmarks = [read_bytes]);

#[cfg(target_os = "linux")]
fn graph_read(read: &str) -> (support::Fixture, QuerySpec) {
    let fixture = match read {
        "rankWeighted" => support::Fixture::weighted_graph(ROWS, 5),
        "ranked" => support::Fixture::ranked_graph(ROWS, 5),
        _ => support::Fixture::graph(ROWS, 5),
    };
    fixture.assert_graph_read(read);
    let reads = fixture.graph_read(read);
    (fixture, reads)
}

// A graph read over 1,000 documents of five edges each: the graph built from the store and the algorithm
// over it, `rank` again over the same graph weighted, and its top ten read from a rank index over it.
#[cfg(target_os = "linux")]
#[library_benchmark]
#[benches::read(
    args = ["weakComponents", "strongComponents", "rank", "rankWeighted", "ranked", "personalized", "communities", "topological", "similar", "similarAdamicAdar"],
    setup = graph_read
)]
fn graph((fixture, reads): (support::Fixture, QuerySpec)) -> (support::Fixture, QueryAnswer) {
    let answer = fixture.db.execute_query_spec(black_box(&reads), ExecBudgets::default()).unwrap();
    (fixture, black_box(answer))
}

#[cfg(target_os = "linux")]
library_benchmark_group!(name = graphs, benchmarks = [graph]);

#[cfg(target_os = "linux")]
fn rank_change(links: &str) -> (support::Fixture, Vec<WireOp>, Vec<WireOp>) {
    let (fixture, rows) = match links {
        "near" => (support::Fixture::ranked_local_graph(NEAR_ROWS, 5), NEAR_ROWS),
        _ => (support::Fixture::ranked_graph(ROWS, 5), ROWS),
    };
    fixture.assert_graph_read("ranked");
    let target = format!("Doc-{:08}", rows / 2);
    let link = vec![WireOp::Link {
        source: EntityTarget::ExternalId("Doc-00000000".into()),
        rel_kind: "refs".into(),
        target: EntityTarget::ExternalId(target.clone()),
        weight: None,
        info: None,
    }];
    let unlink = vec![WireOp::Unlink {
        source: EntityTarget::ExternalId("Doc-00000000".into()),
        rel_kind: Some("refs".into()),
        target: Some(EntityTarget::ExternalId(target)),
    }];
    // Ensure the toggle edge is absent before counting the link + unlink pair.
    fixture.db.execute_batch(&unlink).unwrap();
    while fixture.db.drive_background_work(10_000).unwrap() {}
    (fixture, link, unlink)
}

// An edge linked and unlinked, each drained synchronously on the Rank index.
#[cfg(target_os = "linux")]
#[library_benchmark]
#[benches::links(args = ["spread", "near"], setup = rank_change)]
fn rank_drain((fixture, link, unlink): (support::Fixture, Vec<WireOp>, Vec<WireOp>)) -> support::Fixture {
    fixture.db.execute_batch(black_box(&link)).unwrap();
    while fixture.db.drive_background_work(10_000).unwrap() {}
    fixture.db.execute_batch(black_box(&unlink)).unwrap();
    while fixture.db.drive_background_work(10_000).unwrap() {}
    fixture
}

// Full rebuild of the Rank index over the same graph topologies.
#[cfg(target_os = "linux")]
#[library_benchmark]
#[benches::links(args = ["spread", "near"], setup = rank_change)]
fn rank_build((fixture, _link, _unlink): (support::Fixture, Vec<WireOp>, Vec<WireOp>)) -> support::Fixture {
    fixture.db.rebuild(Some("docRank")).unwrap();
    fixture
}

#[cfg(target_os = "linux")]
library_benchmark_group!(name = rank_drains, benchmarks = [rank_drain, rank_build]);

#[cfg(target_os = "linux")]
main!(library_benchmark_groups = keys, maintenance, read, write, graphs, rank_drains);

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("The instruction counts run under Valgrind, on Linux: docs/architecture/testing.md, Instruction counts");
}
