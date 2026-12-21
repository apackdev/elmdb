# Testing

What proves elmdb v2 correct today, and where each proof lives.

`cargo nextest run --workspace` runs the Rust suites, each test in its own process (`cargo test --workspace --doc` runs
doc tests); `npm test` runs the N-API binding's suite (`crates/elmdb-node/test/`), then `@elmdb/ears`'s vitest suites
(`packages/ears/tests/`). A test that hangs is killed at its deadline in `.config/nextest.toml`.

## Workspace architecture & static gates

Every pure-Rust crate (`elmdb`, `elmdb-hardwood`, `elmdb-storage`, `elmdb-sim`, `elmdb-wire`, `elmdb-engine`, `elmdb-projections`,
`elmdb-vec`, `elmdb-query`, `elmdb-invalidation`, `elmdb-cli`) enforces `#![forbid(unsafe_code)]`; OS-level platform FFI is
isolated inside `crates/elmdb-os`, and N-API glue inside `crates/elmdb-node`.

Repository-wide static checks run in `ci.yml`'s `repo` job and `cargo xtask pre-push`:

- **`cargo xtask check-sync`**: verifies every production lock, condition variable, atomic, and thread-local in the
  engine crates goes through `elmdb-storage::locks` (except the explicit per-file primitive allowlist justified in
  `xtask/src/sync.rs`'s `UNMODELLED`; adding any unlisted primitive or leaving a stale entry fails the gate).
- **`cargo xtask check-commits`**: verifies non-test Rust code under `crates/` never reintroduces raw `commit_raw()` or
  `mdb_txn_commit` paths (all v3 writes commit exclusively through `KvWrite::commit` backed by `elmdb-hardwood`),
  stripping comments, strings, and individual `#[cfg(test)]` items rather than naively truncating files.
- **`cargo xtask check-napi-vecs`**: verifies `#[napi]` functions in `crates/elmdb-node/src/` never accept bare
  `Vec<T>` parameters (forcing bounded `Unknown<'_>` extraction via `extract_bounded_array`).
- **`cargo xtask check-model-parity`**: verifies `.github/workflows/ci.yml`, `.github/workflows/models.yml`,
  `.github/workflows/model-mutants.yml`, and `scripts/mutants-models.py` declare the exact same Shuttle concurrency
  model set.
- **`cargo xtask check-docs`**: verifies live v2 documentation files (`CLAUDE.md`, `docs/architecture/{v2-design,testing,filesystems,ears}.md`, `docs/evidence/scale-baseline-v2.md`) cite only existing repository paths and valid `cargo xtask` subcommands.
- **`cargo xtask check-fuzz-compile`**: verifies every fuzz target under `fuzz/` compiles cleanly with `--locked`.
- **`cargo xtask check-mutant-exclusions`**: verifies `.cargo/mutants.toml` and inline `// mutant-skip:` comments match live mutants cleanly with zero stale or overly broad patterns.
- **`cargo xtask check-no-lmdb`**: verifies no LMDB crates appear anywhere in the workspace dependency tree.
- **`cargo xtask check-exact`**: verifies exact-pinned tokenizer/collator/graph dependency versions match `Cargo.lock`.
- **`cargo xtask check-diagnostics-off`**: verifies default workspace builds do not pull `tracing` into `elmdb`.
- **`cargo xtask check-failpoints-off`**: verifies default workspace and `elmdb-node` builds never enable the opt-in
  `failpoints` feature via Cargo feature unification.
- **`cargo xtask check-leiden-serial`**: verifies `leiden-rs` stays single-threaded and deterministic.
- **`cargo xtask check-workspace-deps`**: verifies every `[workspace.dependencies]` entry is referenced by at least one
  workspace member.
- **`cargo xtask check-generated`, `check-versions`, `check-notices`**: verify TypeScript/JSON-Schema generated protocol
  artifacts, npm/Cargo version parity across `@elmdb/*` packages, and third-party license notices (`cargo-about`).
- **`cargo deny check bans sources`** (and `advisories` when `Cargo.toml`/`Cargo.lock`/`deny.toml` changes): verifies
  crates.io-only sources and RustSec advisories across all seven shipping targets (`deny.toml`).

## Deterministic simulation (DST) & end-to-end suites

The core engine, storage durability, projections, vector/rank indexes, query planner, and live-query invalidation are
generic over `KvStore`, `Vfs`, and `Clock` (`crates/elmdb-storage`), so the exact same production code runs against both
real Hardwood (`crates/elmdb-hardwood`) and the deterministic pure-Rust simulator (`crates/elmdb-sim`):

- `crates/elmdb-hardwood/tests/durability_worker.rs`: coalescing `DurabilityWorker` verification, epoch-scoped
  watermarks, old-epoch `Lost` vs current-epoch `Durable` settlement, and lazy worker start/shutdown.
- `crates/elmdb-hardwood/src/kv_store/tests.rs`: real `HardwoodStore` MVCC snapshot isolation, savepoints, integer keys,
  durable wait/recovery invariants, and cross-thread concurrency.
- `crates/elmdb-engine/tests/oracle_dst.rs`: randomized CRUD, links, nested savepoints, `beforeCommit` hooks, schema
  evolution, O(1) renames, archive/purge, and `check()` against a reference oracle on `SimKvStore`.
- `crates/elmdb/tests/oracle_state_machine.rs`: shrinking `proptest-state-machine` oracle running on real `Database`
  (`LmdbStore` + `OsVfs`) verifying exact state, exact refusal `ErrorCode`s, nested savepoints, host `beforeCommit`
  cascades, O(1) `rename_field`, archive + `purge_archived`, `dump`/`load` round-trips, `check(None)`, and all five
  deterministic indexes (`Value`, `Unique`, `Order`, `Text`, `Trigram`) with a step-coverage guard; plus an
  approximate-index oracle proving `Vector` (HNSW SQ8), `Rank` (PageRank), `GraphPpr`, and `GraphLeiden` satisfy
  `derived == rebuild(primary)` within strict tolerances and HNSW recall@5 `>= 0.85`.
- `crates/elmdb/tests/multiprocess_stress.rs`: real child-process stress tests exercising Grouped cross-process
  pin-txnid races, concurrent `MAP_RESIZED` adoption across multiple reader and writer processes (`256 KiB -> 4+ MiB`),
  same-process `DatabaseLocked` collision vs. cross-process isolation, hard-killed child lock/reader-slot recovery, and
  cross-process `LiveQueryHub` watch catch-up across creates, patches, destroys, and schema bumps.
- `crates/elmdb/tests/failpoints.rs` (`--features elmdb/failpoints`): zero-cost thread-scoped and path-scoped failpoint
  hooks (`crates/elmdb-storage/src/failpoints.rs`, compiled out in default/release builds) testing real OS/LMDB/durability
  seams (`mdb_txn_commit`, `mdb_env_sync`, `mdb_env_set_mapsize`, sidecar write/fsync/rename, `fs_publish`,
  `close_inner`, and `SKIP_GROUPED_DURABLE_PIN`).
- `crates/elmdb-projections/tests/projections_dst.rs`: Value, Unique, Order (ICU collator), Text (BM25F + highlights),
  and Trigram projections, deferred watermarks, rebuilds, and corruption detection.
- `crates/elmdb-vec/tests/vector_and_rank_dst.rs`: SQ8 HNSW vector index and incremental PageRank (`Rank`) rebuilds,
  drains, and invariants.
- `crates/elmdb-query/tests/query_dst.rs`: planner/executor equivalence across scans, filters, joins, sorting,
  aggregations, graph traversals, Leiden communities, and `ExactSum` float summation.
- `crates/elmdb-invalidation/tests/invalidation_dst.rs`: zero-false-negative differential invalidation across 10 watch
  plan shapes, `CommitRing` catch-up, 3-clock fencing, and sans-I/O `WatchScheduler`.
- `crates/elmdb/tests/v2_e2e.rs` & `crates/elmdb-cli/tests/cli.rs`: real-LMDB `Database` facade, streaming `dump`/`load`,
  `backup_into`, hooks, watches, and CLI end-to-end suites.

## Concurrency models (Loom & Shuttle)

Concurrency models execute production code on deterministic schedulers instead of OS threads:

- **Loom** explores every interleaving up to `LOOM_MAX_PREEMPTIONS` (3 in PR CI, 4 in `models.yml`).
- **Shuttle** runs `ELMDB_SHUTTLE_ITERATIONS` schedules (default 100,000 in PR CI, 10,000,000 in `models.yml`), split
  equally across uniform random schedules, PCT depth 2, and PCT depth 3, printing any failing schedule for
  `shuttle::replay`.

The lock hierarchy in `crates/elmdb-storage/src/locks.rs` has three domains. A thread may take the schema epoch,
writer and metadata locks in that order within a database. Under `--cfg loom` or `--cfg shuttle` the models use the
scheduler's locks, condition variables, atomics and thread-locals through `elmdb_storage::locks::sync`. Normal builds
use `parking_lot` and `std::sync`.

Four production concurrency models run in CI (`ci.yml` `loom` and `shuttle` jobs) and deep runs (`models.yml`):

1. **Lock hierarchy (`crates/elmdb-storage/src/locks_model.rs` — Loom + Shuttle):** L1–L3 ordering,
   `SchemaEpochLock`, `WriterLock`, `MetaLock`, `MetaRwLock`, and cross-database `LockScopeId` isolation.
2. **Durability worker (`crates/elmdb-hardwood/src/durability_model.rs` — Shuttle):** real `DurabilityWorker`
   under concurrent waiter coalescing, cross-epoch `Lost`/watermark isolation, uncommitted future sequence rejection,
   sync refusals, shutdown races, and callback/backend panic isolation.
3. **Database close and replacement (`crates/elmdb/src/lifecycle.rs` & `crates/elmdb/src/db_lifecycle_model.rs` — Loom + Shuttle):**
   real `DbLifecycle<T>` `enter_op()`/`LifecycleGuard`/`close()` `SeqCst` + `Condvar` drain handshake guaranteeing
   `Arc::strong_count == 1` before handle teardown, concurrent `close()` waiter outcome sharing, zero-timeout &
   bounded-yield behavior, and `MarkCloseDone` panic safety. The replacement model holds an active operation while
   another thread requests replacement. A second reader races publication and must see the matching generation
   outside the exclusive callback. The models check that the last guard drains before the callback, that the
   claim clears on either outcome, and that failure preserves the original error and handle.
4. **Live-query hub & scheduler (`crates/elmdb-invalidation/src/model.rs` — Shuttle):** real `LiveQueryHub` +
   `Engine<SimKvStore, SimClock>` + `QueryEngine` verifying zero-false-negative concurrent registration/commit,
   overlapping `rerun_query_watch` `run_id` + 3-clock fencing, and race-free `stop_watches()` / `unregister_watch()`.

```sh
# Fast PR-tier Loom runs
RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
  cargo test -p elmdb-storage --release --lib locks::model
RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
  cargo test -p elmdb --release --lib lifecycle::model

# Fast PR-tier Shuttle runs (100,000 schedules per case by default)
RUSTFLAGS="--cfg shuttle" CARGO_TARGET_DIR=target/shuttle \
  cargo test -p elmdb-storage --release --lib locks::model
RUSTFLAGS="--cfg shuttle" CARGO_TARGET_DIR=target/shuttle \
  cargo test -p elmdb-hardwood --release --lib durability::model
RUSTFLAGS="--cfg shuttle" CARGO_TARGET_DIR=target/shuttle \
  cargo test -p elmdb --release --lib lifecycle::model
RUSTFLAGS="--cfg shuttle" CARGO_TARGET_DIR=target/shuttle \
  cargo test -p elmdb-invalidation --release --lib model
```

Each uses its own `CARGO_TARGET_DIR` (`target/loom`, `target/shuttle`) so model builds never invalidate the default
workspace target directory.

## Power loss (LazyFS), read-only mounts & negative controls

- **`.github/workflows/lossy-filesystem.yml`** mounts LazyFS on Linux and runs `crates/elmdb/tests/power_loss.rs`
  (compiled with `--features failpoints`), covering:
  - **`clear-cache`** (`a_filesystem_that_drops_what_was_not_synced_...`): drops unsynced writes and proves recovery to
    the last `synced.v2` checkpoint (plus an `ELMDB_LOSSY_UNSYNCED=1` negative control that must fail).
  - **`torn-seq`** (`a_filesystem_that_persists_unsynced_data_without_meta_...`): persists ONLY unsynced `D+3`
    data-page writes while crashing LazyFS before any unsynced meta-page write lands, proving the Grouped `MDB_RDONLY`
    durable pin keeps snapshot `D` intact — paired with an `ELMDB_LOSSY_UNPINNED=1` negative control that stays in
    `DurabilityMode::Grouped` with `db.flush()` and disables ONLY the durable pin via `SKIP_GROUPED_DURABLE_PIN` (must
    fail at DB open/check/model verification).
  - **`torn-op`** (`a_filesystem_that_tears_a_write_...`): splits a write to `data.mdb` into 3 parts (`persist=[1,3]`)
    and crashes LazyFS mid-write.
- **`scripts/check-read-only-mount.py`** (`crates/elmdb/tests/read_only_mount.rs`, run in `ci.yml`'s `repo` job) mounts
  a real Linux read-only bind mount (`sudo -n unshare --mount --propagation private`) proving v2 `read_only: true` opens
  succeed without creating `synced.v2.lock` or `lock.mdb`, block writes with `ErrorCode::ReadOnly`, and fail loudly on a
  disposable-copy mutation that attempts writable sidecar locking.
- **`scripts/check-negative-controls.py`** (run in `ci.yml`'s `repo` job) applies disposable-copy mutations (such as
  skipping `wait_durable` in `crates/elmdb-hardwood/src/durability.rs`) and proves core durability assertions fail.

## Sanitizers (Miri, ASan, UBSan)

`.github/workflows/sanitizers.yml` runs weekly and on dispatch:
- Nightly **Miri** on pure-Rust unit tests across `elmdb-wire`, `elmdb-storage`, `elmdb-projections`, `elmdb-vec`,
  `elmdb-query`, `elmdb-invalidation` (unit tests + sans-I/O scheduler suite), and `elmdb-sim` without crossing
  zstd C FFI.
- Nightly Linux **ASan + UBSan** (`CC=clang`) across Rust and the bundled C library (`zstd-sys`).

## Mutation testing

- **Per-PR diff gate** (`.github/workflows/mutants.yml`, `scripts/mutants-in-diff.py`). The planner lists the
  Linux and Windows-only mutations in the diff. A change without Rust spawns no mutation workers. Each worker
  checks its assignment digest before testing. It runs the owning crate’s unit tests first, then the full suite and
  downstream packages on survivors. A missing outcome for any assigned case fails the worker, including
  when a first-stage survivor has no downstream result. The baseline times only the owning crate. When the test run adds
  downstream packages, the automatic test timeout has a 180-second minimum to cover the larger suite.
  Linux runs up to eight workers concurrently with a 25-minute limit per job.
  To reproduce another PR’s sample on a proposed ref, dispatch `mutants.yml` with `base` set to the base
  commit and `sample_pr` set to the PR number. This runs both lanes with the PR seed and checked-in pins.
  Only native pull request runs import previous worker results from that PR.
- **Stable sample.** Each lane tests up to 150 sampled cases, divided proportionally among touched crates with
  one place per crate when possible. The seed is `pr-<number>`. Ranking uses file, operation, function and occurrence
  within identical names. Moving lines or changing discovery order leaves the sample unchanged. A production
  change can change the population or a crate’s quota.
- **Required replays.** Add every matching case in [the regression list](../../scripts/mutant-regressions.txt)
  and the PR’s earlier final misses or damaged builds to the sample, counting overlaps once. A replay must be
  caught. A timeout, unviable build or missing outcome cannot clear it. Other timeouts are reported separately.
  Local and exhaustive runs also enforce the regression list when sampling is disabled.
  Only final misses and damaged builds enter history. Workers record the active final test before starting it
  so a recovery step can save completed misses even if diagnostics are incomplete. Each worker uploads a
  separate result per attempt and shard. The planner and final check combine the newest
  `mutant-replay-<number>` artifacts, including ties, and recover worker uploads absent from the checkpoint.
  A checkpoint covers a run only when every planned shard has a valid result. Partial retries keep the latest
  observation for each unchanged shard. A stale retry requests **Re-run all jobs** to rebuild the plan.
  Failed lookups and invalid archives fail the plan. Recovery depends on Actions retaining uploaded results.
  Locally, `--resume` reuses catches only for the same clean source tree, diff and test options.
  Explicit lists use a separate output directory.
- **Scope.** A replay covers the matching cases in this platform’s current diff after filtering. To pin a case,
  add its final cargo-mutants name and run reference to the regression list. By default, all matches by file,
  operation and function are required. A reviewed `# context:` fingerprint can narrow the match to an
  unchanged group at the pinned column. The unfiltered plan checks that context against the complete file
  and reports missing pins in touched files. If the context changed, review the site and update its pin.
  Worker results record the operation and its surrounding source. If that site can no longer be identified
  among its siblings, review the replacement and put `# replaces: <original full mutant name>` above
  the new pin, before its optional context. The replacement must be a required case in the current diff.
  Exclusions live in `.cargo/mutants.toml` or inline `// mutant-skip: PATTERN`
  comments checked by `cargo xtask check-mutant-exclusions`.
- **Scheduling.** The Linux estimates in `COSTS` come from [run 50501939013](https://github.com/spankyed/elmdb/actions/runs/50501939013)
  and [run 50593420349](https://github.com/spankyed/elmdb/actions/runs/50593420349). Charge the owning crate’s
  mean baseline once per shard. Divide the remaining time, including second stages, by the first-stage cases.
  The query estimate includes an allowance for an interrupted second stage. Budget 205 seconds per distinct
  failure observed in the latest run, the mean of the two observed second-stage survivor costs. Older failures
  and other plausible matches still require proof but pay only the usual case cost. Estimates exclude runner startup.
  Sort by crate and location, then binary-search the smallest time budget that fits all contiguous groups.
  Cutting a group can duplicate one crate setup. Sampled Linux plans add shards, up to 40, until the
  slowest estimate fits 1,000 seconds, leaving 500 seconds for startup and variation. A manual exhaustive
  dispatch can use 40 shards with 12 at once.
- **Post-merge & weekly exhaustive sweep (`.github/workflows/mutants-main.yml`):** runs exhaustive (`--max-mutants 0`,
  up to 40 Linux shards with 20 at once, plus Windows-only) two-stage mutation testing on every push to `main` (per-commit concurrency
  group so back-to-back merges are never evicted) and on a weekly schedule. Failing sweeps open a commit-scoped GitHub
  issue labelled `mutants` with a machine-readable list of misses and unconfirmed assignments by platform.
  Only unfiltered main runs manage issues. Partial reports include known failures and missing shard IDs.
  Oversized reports link to the complete artifact and include its digest. Both require manual review.
  `verify-open-issues` reads every page, locates each reported Linux operation by its unchanged source,
  and distributes the distinct cases across workers. An issue can close only if every case has a confirmed
  catch, the issue is unchanged and the tested commit is still the tip of main. Reports without source
  evidence, ambiguous matches, and Windows cases require manual review.
  `.github/workflows/release.yml` blocks `v*` release tags while any `mutants` or `mutants-model` issue is open.
- **Concurrency-model mutants (`.github/workflows/model-mutants.yml`, `scripts/mutants-models.py`):** runs on a weekly
  cron schedule and on demand (`workflow_dispatch`); mutates the code covered by the four Shuttle models (`locks`,
  `durability`, `lifecycle`, `invalidation`) under `--cfg shuttle` and tests each mutant against its
  Shuttle model alone (200,000 schedules, re-tested at 2,000,000 schedules if missed). `cargo xtask check-model-parity`
  enforces exact model-list parity across `ci.yml`, `models.yml`, `model-mutants.yml`, and `scripts/mutants-models.py`.

The old LMDB `UnitSlot` and its `wait_while_open` method are gone in v3. Its test-only `is_being_claimed` probe was
compiled out under both schedulers. For [#327](https://github.com/spankyed/elmdb/issues/327), the relevant v3
models are `locks::model` for writer exclusion and `lifecycle::model` for the replacement claim and drain.

```sh
# Test diff mutants against a base ref (two-stage by default)
python3 scripts/mutants-in-diff.py origin/main

# Print dynamic sharding / sampling plan without building
python3 scripts/mutants-in-diff.py origin/main --plan --max-mutants 150 --seed pr-299

# Test Shuttle model mutants for one model
python3 scripts/mutants-models.py durability
```

## Binding (`elmdb-node`) & `@elmdb/ears`

- **`crates/elmdb-node/test/`**: N-API binding integration tests (including wire fuzzing, panic catching via
  `ELMDB_TEST_PANIC`, process-claim isolation, process-exit cleanup, off-thread promises, BigInt/number boundaries, and
  surrogate rejection). On Linux, `scripts/check-process-claim-linux.py` and
  `scripts/check-process-publication-mutations.py` verify process claims under minimal container environments and
  negative-control mutations.
- **`packages/ears/tests/`**: vitest fast specs (including a TypeScript reference-model property suite and watch pump
  specs) plus integration specs (`vitest.integration.config.ts`) packing `@elmdb/ears` into a clean consumer with no
  `@types/node` on TypeScript 5.7+. `npm run api:check -w @elmdb/ears` locks public declarations via API Extractor.

## Benchmarks, heap bounds & measurement fidelity

Every benchmark verifies its answer against a deterministic oracle before measuring so a broken optimization never
produces a fast wrong number:

- **Shared Rust fixtures (`crates/elmdb/tests/support/{mod.rs,reads.rs}`) & refusal guard
  (`crates/elmdb/tests/read_measurements.rs`):** deterministic corpus generators (`ELMDB_BENCH_ROWS`, default `1000`,
  supports `1000,10000`) and a 10,000-row message store (`field`, `page`, `page_projected`, `all_rows`).
  `read_measurements.rs` mutates a single middle row (`Message-00000742`) without changing row count or string length
  and asserts every workload refuses to measure the altered fixture.
- **Criterion suites (`crates/elmdb/benches/{maintenance.rs,reads.rs}`):** aligned benchmark IDs (`key_encode`,
  `wire_encode`, `maintenance/{value_rebuild,text_rebuild,export}`, `indexed_limit`, `graph/*`, `read_bytes/*`) so
  `cargo xtask compare` pairs revisions automatically. Smoke-tested with `-- --test` in `ci.yml`'s `heap` job.
- **Isolated `dhat` heap-growth gate (`crates/elmdb/tests/maintenance_heap.rs`, `ci.yml` `heap` job):** dedicated
  `--release` executable (`#[global_allocator] dhat::Alloc`) bounding peak heap for streaming `visit_primary` export,
  selected Value/Text/Vector rebuilds, full rebuild/check (`6k -> 12k`), all graph algorithms (`5k -> 10k`), and
  open-handle kept heap (`graphKept`, `rankIndexKept`, proving `CommitRing` stays O(1) at arbitrary corpus size).
- **Rust/Node cross-validated read profile (`crates/elmdb/examples/read-allocations.rs`,
  `crates/elmdb-node/bench/reads.mjs`, `scripts/{check-read-profile.py,test-read-profile.py}`):** runs in `ci.yml`'s
  `repo` job (`read-profile-smoke` artifact) and asserts byte-identical canonical answer SHA-256 digests between Rust
  `dhat` allocation counts and Node N-API timing runs. Each independently created store has a different dataset ID.
  The page workloads verify that their unmodified cursors return the next 50 IDs, then normalize only the 16-byte
  cursor fingerprint in the comparison. The cursor kind, key, and row payloads remain in the digest.
- **Head-to-head SQLite & recovery benchmarks (`crates/elmdb-node/bench/against-sqlite.mjs`,
  `scripts/measure-recovery.mjs`):** compares elmdb v2 against Node's built-in `node:sqlite` (WAL + FTS5) with exact
  answer agreement (`--notes 2000` smoke-tested in `ci.yml`'s `repo` job), and profiles fresh-process recovery, rebuild,
  backup, dump, and load latency/RSS/disk usage.
- **`@elmdb/ears` benchmarks (`packages/ears/bench/{ears.bench.ts,text.bench.ts,heap.ts,watch-stress.ts}`):** run via
  `npm run bench -w @elmdb/ears`, `npm run bench:heap -w @elmdb/ears`, and `npm run bench:watch -w @elmdb/ears`.
- **Real-scale & churn benchmark (`cargo xtask bench-scale`, `crates/elmdb/examples/bench_scale.rs`,
  `docs/evidence/scale-baseline-v2.md`):** benchmarks relational selectivity + covering-index scans, 20k-vector SQ8/SQ4
  filtered ANN across fresh, uncompacted 50%-tombstone ACORN, and post-`compact_now` states, BM25F/FuzzyLabel, graph
  analytics, and concurrent Strict/Grouped writers + active/steady watch fanout.
- **Head-to-head v1 vs. v2 evidence (`docs/evidence/v1-vs-v2-performance.md`):** reproducible Criterion `xtask compare`,
  Valgrind Callgrind, `dhat` heap, SQLite, recovery, and `@elmdb/ears` measurements comparing `main` against v2.

## Instruction counts

- **Deterministic Callgrind suite (`crates/elmdb/benches/instructions.rs`, Linux only):** runs each shared
  self-verifying operation (`key_encode`, `value_rebuild`, `text_rebuild`, `export`, `indexed_limit`, `read_bytes`,
  `small_write`, `graph`, `rank_drain`, `rank_build`) once under Valgrind Callgrind via `gungraun =0.20.0`.
- **Forward-only `mmap` bump allocator:** lives strictly inside `benches/instructions.rs` (`#![forbid(unsafe_code)]`
  stays intact across all 10 pure-Rust library crates) so Rust allocation instruction counts never drift with glibc
  heap layout or CPU model, and `bump_allocation` can be counted separately by `scripts/callgrind.py`.
- **`full.yml` `instructions` job (`scripts/instruction-counts.py HEAD^1`):** diffs `HEAD^1` vs. `HEAD` and posts a
  Markdown table to `GITHUB_STEP_SUMMARY` (reporting without failing unless a build/run breaks or Valgrind counts `0`
  instructions).
- **`.github/workflows/instruction-determinism.yml` (`scripts/instruction-determinism.py`):** manual dispatch running
  the same binary across 8 runners and checking every gated case in `scripts/instruction_gates.py` stays within
  `max(300, 0.05%)` instructions and spends identically on `bump_allocation`.

## Diagnostics

- **Coarse opt-in spans (`crates/elmdb/src/diagnostics.rs`, `feature = "diagnostics"`, off by default):** reports one
  `tracing` span per `write`, `transact`, or `rebuild` carrying only schema names, durability mode, map-growth count,
  outcome (`durable`, `committed`, `failed`, `abandoned`), `error` code, and `elapsed_us` — never entity values, IDs,
  query payloads, or paths.
- **Zero-cost default builds:** `cargo xtask check-diagnostics-off` proves default workspace builds do not depend on
  `tracing` in `elmdb`.
- **CI & Callgrind overhead gate:**
  - `ci.yml`'s `checks` job runs `cargo clippy` and `cargo nextest run -p elmdb --features diagnostics --profile ci`
    (including `crates/elmdb/tests/diagnostics.rs` proving the engine never installs a collector itself and never leaks
    user data).
  - `full.yml`'s `diagnostics` job runs `python3 -B scripts/test-callgrind.py` and `python3 scripts/diagnostics-overhead.py`,
    measuring every benchmarked operation without `diagnostics` vs. with `diagnostics` (no collector installed) and
    failing if any gated operation grows by more than `max(300, 0.05%)` instructions or spends a single extra
    instruction in `bump_allocation`.

## Build directories & temporary files

- `.cargo/config.toml` points `TMPDIR` / `TMP` / `TEMP` at the checkout's `tmp/` directory.
- `cargo xtask sweep` (invoked by `cargo xtask pre-push`) bounds `target/`, `target/loom`, `target/shuttle`, and the
  scratch target (`cargo xtask scratch-target`); `cargo xtask pre-push` refuses local builds below 20 GB free disk space.
- `cargo xtask compare` alternates commands across two git revisions in isolated worktrees under `target/compare/`.

## Platforms & releases

- **`ci.yml`** runs Linux checks (`checks`, `heap`, `repo`, `loom`, `shuttle`), fast-tier platforms (`macos-15` arm64,
  `windows-latest` x64 via `platforms.yml`), and `@elmdb/ears` across Linux/macOS/Windows; `ci-pass` gates merges.
- **`full.yml`** runs the remaining five shipping targets beyond `ci.yml`'s fast tier (Linux glibc x64/arm64 and macOS
  x64 via `platforms.yml` across Node 22.17.0, Node 24, and Electron 37.2.4 via `scripts/runtime-binding.cjs`, plus
  Linux musl x64/arm64 inside `node:24-alpine` — completing the 7-target matrix), alongside Linux Valgrind Callgrind
  `instructions` (diff vs. `HEAD^1`) and `diagnostics` (uncollected overhead gate); `full-pass` gates ready-for-review
  PRs.
- **`release.yml`** builds manylinux_2_28 glibc, Alpine musl, macOS, and static-CRT Windows platform packages, generates
  CycloneDX SBOMs, and runs `scripts/release-smoke.mjs` on every target.
- **`advisories.yml`** checks RustSec and npm advisories daily.
- **`cla.yml`** runs the read-only `CLAAssistant` check on each pull request, including drafts and forks. It checks
  every commit author against individual signatures, corporate coverage, and the maintainer and bot exemptions.
  A maintainer can start a check on an existing PR by adding a label.
- **`cla-signatures.yml`** uses the default branch to prompt unsigned authors and record their exact signature
  comments in `signatures/version1/cla.json` on `cla-signatures`. A signature or a separate `recheck` comment
  retries a failed check on the same PR head. See [CONTRIBUTING.md](../../CONTRIBUTING.md) for the signature.
  Run `python3 -B scripts/cla.py PR_NUMBER HEAD_SHA` to verify a revision with GitHub CLI access, or
  `python3 -B scripts/test-cla.py` for the offline cases.
