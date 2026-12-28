# Testing

elmdb runs on Hardwood. The suites below cover application behavior, storage integration,
concurrent operations and recovery. See [filesystem support](filesystems.md) for the deployment
assumptions behind these checks.

CI runs `cargo nextest run --workspace --profile ci` with process isolation and deadlines from
`.config/nextest.toml`. It runs documentation tests with `cargo test --workspace --doc`. The root
`npm test` script runs the N-API and Ears suites in order. CI builds the packages and runs those
suites in separate jobs.

## Workspace architecture & static gates

The Rust libraries from `elmdb-wire` through `elmdb`, including `elmdb-hardwood`, and the CLI forbid
unsafe code. The workspace isolates platform FFI in `crates/elmdb-os` and N-API glue in
`crates/elmdb-node`. The [CI workflow](../../.github/workflows/ci.yml) defines the following checks.

| Gate in the `repo` job | What it checks |
|---|---|
| `cargo xtask check-layers` and `check-workspace-deps` | Allowed dependency directions and use of workspace dependencies |
| `cargo xtask check-sync` | Synchronization in modeled code goes through `elmdb-storage::locks`. Exceptions need a reason in `xtask/src/sync.rs`, and stale exceptions fail the check. |
| `cargo xtask check-commits` | Production code under `crates/` cannot call LMDB's raw commit entry points. |
| `cargo xtask check-napi-vecs` | Binding functions use bounded array extraction in place of bare `Vec<T>` parameters. |
| `cargo xtask check-model-parity` | CI, deep runs and mutation testing agree on the Shuttle model list. |
| `cargo xtask check-docs` | Repository paths, relative links and xtask names in the documents selected by `xtask/src/docs.rs` resolve. |
| `cargo xtask check-fuzz-compile` and `check-mutant-exclusions` | Fuzz targets compile with the lockfile, and mutation exclusions match the current source. |
| `cargo xtask check-no-lmdb` | The workspace dependency tree stays free of LMDB. |
| `cargo xtask check-exact` and `check-leiden-serial` | Index-sensitive dependencies are pinned and Leiden runs serially. |
| `cargo xtask check-diagnostics-off`, `check-failpoints-off` and `check-op-counts-off` | Default builds keep optional diagnostics, fault injection and operation counting disabled. |
| `cargo xtask check-generated`, `check-versions` and `check-notices` | Generated protocol artifacts, npm/Cargo versions and third-party notices agree with the source. |
| `cargo deny check bans sources` | Sources follow `deny.toml`, which allows crates.io and the Hardwood repository pinned in `Cargo.toml`. Dependency changes also run the advisory check. |

## Deterministic simulation (DST) & end-to-end suites

The production backend and `SimKvStore` implement the same transaction traits in `crates/elmdb-storage`.
The simulator exercises engine logic against deterministic inputs and clocks. Real file operations,
journal recovery and interactions among processes need separate tests against Hardwood.

### Engine and simulator

- [The engine oracle](../../crates/elmdb-engine/tests/oracle_dst.rs) compares CRUD, relations, nested
  savepoints, hooks, schema changes and integrity checks with a reference model.
- [Projection tests](../../crates/elmdb-projections/tests/projections_dst.rs) cover Value, Unique, Order,
  Text and Trigram indexes, deferred builds and rebuilds. [Vector and rank tests](../../crates/elmdb-vec/tests/vector_and_rank_dst.rs)
  cover HNSW and incremental PageRank.
- [Query tests](../../crates/elmdb-query/tests/query_dst.rs) exercise planning and execution across filters,
  ordering, aggregates and graph algorithms. [Invalidation tests](../../crates/elmdb-invalidation/tests/invalidation_dst.rs)
  compare watch invalidation with recomputation. The full tier also runs deep
  [optimizer equivalence](../../crates/elmdb-query/tests/optimizer_equivalence.rs) and
  [watch soundness](../../crates/elmdb-invalidation/tests/watch_soundness_oracle.rs) suites.

### Hardwood and the public database API

- [Storage tests](../../crates/elmdb-hardwood/src/kv_store/tests.rs) exercise snapshot isolation, savepoints,
  threaded reads and read-only refresh. [Feed and cursor tests](../../crates/elmdb-hardwood/tests/feed_cursors_wake.rs)
  cover bounded scans, cursor advancement, pruning and cross-process notification.
- [Durability worker tests](../../crates/elmdb-hardwood/tests/durability_worker.rs) exercise lazy startup,
  waiter coalescing and shutdown. [Cross-process durability tests](../../crates/elmdb-hardwood/tests/cross_process_durability.rs)
  distinguish durable and lost commits across recovery epochs.
- [The database state machine](../../crates/elmdb/tests/oracle_state_machine.rs) compares rows, indexes,
  refusal codes, savepoints, hooks, schema evolution and dump/load round trips with a shrinking reference
  model. A separate oracle checks approximate indexes against rebuilds and measures vector recall.
- [Multi-process stress tests](../../crates/elmdb/tests/multiprocess_stress.rs) run concurrent writes,
  flushes and reads during file growth. They also cover same-path handle restrictions during a transaction,
  recovery after terminating a child holding a read or write, and watch catch-up across schema changes.
- [Publication and lifecycle failpoints](../../crates/elmdb/tests/failpoints.rs) exercise failure before
  publishing a dump or backup and coordinate close with in-flight work. CI enables `elmdb/failpoints` for
  these cases. [Publication tests](../../crates/elmdb/src/fs_publish.rs) cover interrupted backup replacement,
  recovery of missing or empty targets, ambiguous ownership and complete-file dump publication.
- [Backup fidelity](../../crates/elmdb/tests/backup_fidelity.rs) covers open readers and values hidden by
  schema changes. [Replacement tests](../../crates/elmdb-hardwood/tests/replace_and_backup.rs) exercise
  atomic tree replacement and write fencing. [The facade suite](../../crates/elmdb/tests/e2e.rs)
  retains its historical filename and runs on Hardwood. [CLI tests](../../crates/elmdb-cli/tests/cli.rs)
  cover inspect, check, rebuild, backup, dump and load.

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

## Power loss, read-only mounts and negative controls

[Crash images](../../crates/elmdb/tests/crash_images.rs) exercise reopening Hardwood files with a torn
journal tail. The [power-loss suite](../../crates/elmdb/tests/power_loss.rs) also has a regular test for
tail recovery and an unreadable data header. Its ignored filesystem tests run in the
[Linux LazyFS job](../../.github/workflows/lossy-filesystem.yml), which mounts a pinned FUSE implementation.

| Scenario | Required observation |
|---|---|
| Cache drop after `flush()` | The writer aborts with unsynced commits outstanding. After `clear-cache` and dropping kernel caches, the database reopens cleanly with the exact model at the last completed flush. |
| Cache drop after `wait_durable_async` | The worker first confirms the requested commit is durable. The same recovery check must hold through that barrier. |
| Negative control with `ELMDB_LOSSY_UNSYNCED=1` | Skipping the flush must cause the recovery assertion to fail. An unrelated build or mount failure cannot satisfy the control. |
| Torn journal write | LazyFS splits a write to `journal-0000000000000000` into three parts, persists the first and last and crashes. After remount, the integrity check must pass and recovered data must match the last reported sync or the next complete commit. |

The Linux `repo` job also runs two independent controls.

- [Read-only mount verification](../../scripts/check-read-only-mount.py) runs
  [the bind-mount test](../../crates/elmdb/tests/read_only_mount.rs) in a private mount namespace.
  Opening with `read_only: true` must leave directory entries unchanged, including the absence of new
  `own-*` session files. A point read and integrity check must pass, a write must return `READ_ONLY`,
  and a writable open must fail. A disposable copy that selects a writable backend must fail the
  read-only open assertion.
- [Durability verification](../../scripts/check-negative-controls.py) confirms the worker test detects a
  disposable change that skips the Hardwood durability wait in `crates/elmdb-hardwood/src/durability.rs`.

## Sanitizers (Miri, ASan, UBSan)

`.github/workflows/sanitizers.yml` runs weekly and on dispatch:
- Nightly **Miri** on pure-Rust unit tests, with one job for each of `elmdb-wire`, `elmdb-storage`,
  `elmdb-projections`, `elmdb-vec`, `elmdb-query`, `elmdb-invalidation` (unit tests + sans-I/O scheduler suite) and
  `elmdb-sim`. Miri can't run C, so nothing is compressed with zstd there. A test that goes on for five minutes ends
  there and counts as passed (`miri` in `.config/nextest.toml`).
- Nightly Linux **ASan + UBSan** (`CC=clang`) across Rust and the bundled C library (`zstd-sys`).

## Fuzzing

`.github/workflows/fuzz.yml` runs every target in `fuzz/Cargo.toml` for twenty minutes, weekly and on dispatch. The
targets use a nightly toolchain and [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz), with AddressSanitizer, debug
assertions and overflow checks.

| Target | What it feeds with arbitrary input |
|---|---|
| `fuzz_wire_decode` | The batch and value decoders of `elmdb-wire` |
| `fuzz_row_decompress` | Packed row and edge decoders, and the bounded zstd decompression of stored blobs |
| `fuzz_projection_codecs` | Value index keys, covering values and page cursors. Text input also goes through the text and trigram analyzers. |
| `fuzz_protocol_coerce` | JSON values and query specifications against a schema with every field kind |
| `fuzz_dump_load` | The dump parser and its value conversion |
| `fuzz_query_equivalence` | Queries over a small database, some of it in the trash, which must give the same answer optimized and unoptimized |

A run starts from the inputs that the last run on `main` kept (its `fuzz-corpus-<target>` artifact). A crash, or an input
that takes a minute, fails the job and uploads the input as `fuzz-crash-<target>-attempt-<n>`. Pass that file to
`cargo +nightly fuzz run <target> <file>` to reproduce it, and add a regular test for the case with the fix. Pull requests
only compile the targets (`cargo xtask check-fuzz-compile`).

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
- **Scheduling.** The Linux estimates in `COSTS` come from [run 50501939013](https://github.com/apackdev/elmdb/actions/runs/50501939013)
  and [run 50593420349](https://github.com/apackdev/elmdb/actions/runs/50593420349). Charge the owning crate’s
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
  Shuttle model alone (200,000 schedules, re-tested at 2,000,000 schedules if missed). Each run lists its misses in
  its log and artifacts. Only a run of every model on `main` opens, updates or closes the `mutants-model` issue.
  `cargo xtask check-model-parity` enforces exact model-list parity across `ci.yml`, `models.yml`,
  `model-mutants.yml`, and `scripts/mutants-models.py`.

For [#327](https://github.com/apackdev/elmdb/issues/327), the models are `locks::model` for writer
exclusion and `lifecycle::model` for the replacement claim and drain.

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

Use the answer checks alongside the measurements. Each heap threshold applies to the named operation and
fixture. For example, the `visit_primary` export measurement covers primary iteration. A full portable
round trip also serializes records, uses temporary files on load and rebuilds indexes.
See [transfer resource requirements](filesystems.md#portable-dump-and-load).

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
  selected Value/Text/Vector rebuilds, full rebuild/check (`6k -> 12k`), selected graph algorithms (`5k -> 10k`), and
  open-handle kept heap (`graphKept`, `rankIndexKept` at 5,000 and 10,000 rows).
- **Rust/Node cross-validated read profile (`crates/elmdb/examples/read-allocations.rs`,
  `crates/elmdb-node/bench/reads.mjs`, `scripts/{check-read-profile.py,test-read-profile.py}`):** runs in `ci.yml`'s
  `repo` job (`read-profile-smoke` artifact) and asserts byte-identical canonical answer SHA-256 digests between Rust
  `dhat` allocation counts and Node N-API timing runs. Each independently created store has a different dataset ID.
  The page workloads verify that their unmodified cursors return the next 50 IDs, then normalize only the 16-byte
  cursor fingerprint in the comparison. The cursor kind, key, and row payloads remain in the digest.
- [The SQLite comparison](../../crates/elmdb-node/bench/against-sqlite.mjs) checks answer agreement with
  Node's built-in SQLite using WAL and FTS5. The Linux smoke run uses `--notes 2000 --require-text`.
- **`@elmdb/ears` benchmarks (`packages/ears/bench/{ears.bench.ts,text.bench.ts,heap.ts,watch-stress.ts}`):** run via
  `npm run bench -w @elmdb/ears`, `npm run bench:heap -w @elmdb/ears`, and `npm run bench:watch -w @elmdb/ears`.
- [The scale benchmark](../../crates/elmdb/examples/bench_scale.rs) runs via `cargo xtask bench-scale`.
  It measures relational queries, vector search under churn, text search, graph algorithms, concurrent
  writers with and without an explicit sync after each batch, and watch fanout.

The [scale baseline on LMDB](../evidence/scale-baseline-on-lmdb.md) and
[comparison of both LMDB engines](../evidence/lmdb-engines-compared.md) are historical. The older
`scripts/measure-recovery.mjs` assumes LMDB's data filename and open options. Use the Hardwood suites
above for current recovery evidence.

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

- [Opt-in diagnostics](../../crates/elmdb/src/diagnostics.rs) emit one span per write, transaction or
  rebuild. Fields include outcome, elapsed time, error code and, where applicable, the durability flag
  or index name. The `growths` field is omitted at zero. Entity values, IDs, query payloads and
  filesystem paths stay out of these spans.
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

- On pull requests with code changes, `ci.yml` runs Linux checks (`checks`, `heap`, `repo`, `loom`,
  `shuttle`), macOS arm64 and Windows x64 via `platforms.yml`, and `@elmdb/ears` on Linux x64,
  macOS arm64 and Windows x64. On a pull request with documentation alone, it runs what reads that (`docs`):
  `cargo xtask check-docs`, the README examples and the packed package. The aggregate check is `ci-pass`.
- **`full.yml`** runs the remaining five shipping targets beyond `ci.yml`'s fast tier (Linux glibc x64/arm64 and macOS
  x64 via `platforms.yml` across Node 22.17.0, Node 24, and Electron 37.2.4 via `scripts/runtime-binding.cjs`, plus
  Linux musl x64/arm64 inside `node:24-alpine`). The full tier also runs the deep oracles, Callgrind
  instruction comparison and diagnostics overhead gate on code changes in ready-for-review PRs.
  The aggregate check is `full-pass`.
- **`release.yml`** builds manylinux_2_28 glibc, Alpine musl, macOS, and static-CRT Windows platform packages, generates
  CycloneDX SBOMs, and runs `scripts/release-smoke.mjs` on every target.
- **`advisories.yml`** checks RustSec and npm advisories daily.
- **`cla.yml`** runs the read-only `CLAAssistant` check on each pull request, including drafts and forks. It checks
  the account that opened the pull request and every commit author against individual signatures, corporate coverage,
  and the maintainer and bot exemptions. The opener counts because a commit's author is whatever email its maker wrote.
  A maintainer can start a check on an existing PR by adding a label.
- **`cla-signatures.yml`** uses the default branch to prompt unsigned accounts and record their exact signature
  comments in `signatures/version1/cla.json` on `cla-signatures`. A signature or a separate `recheck` comment
  retries a failed check on the same PR head. See [CONTRIBUTING.md](../../CONTRIBUTING.md) for the signature.
  Run `python3 -B scripts/cla.py PR_NUMBER HEAD_SHA` to verify a revision with GitHub CLI access, or
  `python3 -B scripts/test-cla.py` for the offline cases.
