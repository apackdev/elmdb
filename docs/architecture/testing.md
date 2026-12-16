# Testing

What proves elmdb correct, and where each proof lives. `cargo nextest run --workspace` runs the Rust suites, each test in
its own process (`cargo test --workspace --doc` the doc tests); `npm test` runs the binding's, then EARS'
([EARS](#ears)). A test that hangs is killed at its deadline in `.config/nextest.toml`: ten seconds for the open of a file that lost its commit's meta page; twenty for a watch test (where a regression deadlocks a delivery), graph walk, reader-saturation or idle-reader test; forty for a rank index test (including its random histories); sixty for the open that takes a
map another process grows; fifteen minutes for the model harness; and four minutes for any other; the rest run on. A filter that selects no test fails the run. A test still runs the test binary again where it needs
a second process: the crash harnesses' killed writers, another process's commit, schema change and map growth seen by
this one, a read-only open beside another process's writer, and the process claim.

## The model harness

The acceptance suite is a model harness (`crates/elmdb/src/engine/tests/model/`), ported from EARS' (`packages/ears`,
`tests/_harness/`): random workloads over a small pool of ids, so writes collide, refer to each other and are refused,
checked after every operation against a plain reference model. The workload is a state machine (proptest-state-machine):
each step is chosen from what the model holds — an id it has, an edge it has, a key holding a list — and one write in
eight blind, so the engine is still checked to refuse what the model refuses. A failing case shrinks to its shortest,
dropping a chosen step whose target an earlier deletion removed rather than keeping it as a refusal, and
`generated_workloads_complete_every_kind_of_step_and_make_every_refusal` holds the generation to completing every kind
of step and making every refusal. The engine must hold what the model holds, refuse what it refuses, with the error code
the model's reason for refusing names, and answer every derived read as the model does: a type's entities, count and
trash, value index lookups and their first two, an order by a field and its first one or three, roles, each edge's far
ends, and a text index's matches for a few words. A unit, a savepoint and a refused commit roll back with it. A workload
also rebuilds every index or one now and then: `check()` derives what it compares with the code a rebuild writes with,
so after a rebuild only the model's answers can show that code wrong. It closes the database and gives up now and
then, the store held past the close's wait, which stops the index builder as it works and leaves the database open;
after every step the builds are waited for and every index must then be built, so a wait whose `Ok` isn't true fails
the workload. Ranking is checked separately, against fixed
corpora (`engine/text/tests.rs`, `engine/vector/tests.rs`).

Each commit's change set is checked too: the entities it made, destroyed, trashed or restored, the fields and roles it
wrote (whether or not the value changed), and its relations: each link, unlink, rekey and move, by kind and ends, with a
relation unlinked after the commit made it or rekeyed it one entry, as the engine reports it. A unit's members are
replayed one at a time, so a write a later member reverts is still named, as the engine names it. After every step,
`changedSince` of each type, `Task` and `Note` asked alone, from the start must name each of its entities still there
with the sequence of its last change, the ends of a changed edge included, and its entities destroyed and not made
again; a commit's sequence must increase.

The workload also resets the database now and then: `reset` keeps the schema and clears the rows, and commits no change
set. After a reset the model checks that a reader from before it is told `changedSince` is incomplete, and that a reader
from the commit before the first after it reads what changed since, checked against the model. The boundary itself, the
reader one sequence below the reset, is checked by a deterministic test. It renames a relation kind to another now and
then: its edges move, each end stamped with the rename's sequence. A rename onto an edge of the new kind with the same
ends is refused by the model and the engine alike. The random workload reaches that through `refs` and `blocks`, which
it links between the same ends; a deterministic test pins the refusal through `tags`, which the workload never links,
and the refusal's order against an armed refusal. It renames a `Task` field to a spare one, and back: the entities that
held the field are stamped, and a rename onto a name the entity already holds is refused by both.

The spare field and `tags` are declared and removed again now and then (`setSchema`, a commit that stamps nothing).
While they are removed, the data under them stays, a rename onto them is refused, and a purge takes the data, stamping
the entities that held the field or the ends of the edges; a purge of a declared name is refused before any commit. It
backs the database up and replaces it with the last backup, which acts as a reset to the backup's rows, and renames
`Note` to `Memo`, a type declared with `Note`'s fields and indexes, and back in one commit. Between the two renames
`Memo` must hold what `Note` held, and after them what comes back must be what was there. A reader of `Note` from before
the rename is told the answer is incomplete, and one from it reads what changes after it; a reader of `Task` is told no
more than that the ends of each relation the rename rewrote were stamped with its sequence. A step that has nothing to
act on passes whatever the engine does, so the workload aims its renames and its toggles at data under the spare names,
and the count of steps requires, beside each kind of step and each refusal, 20 purges that took something, 20 type
renames with a `Note` to rename and 20 replacements by a backup that differs from what is there. The renames' one-way
states, a type purge and a role purge are left to deterministic engine tests (`engine/tests/derived.rs`,
`maintenance.rs`), which the model's fixed ids and per-type indexes would otherwise have to be rewritten for. When a
workload ends with them removed, `check()` must report each `Task` holding `spare`, a field its type doesn't declare,
and nothing else; the harness then declares them again, and `check()` must be clean.

It runs in two places:

- in Rust, against the engine directly;
- in EARS, against the engine through the binding (`packages/ears/tests/engine/model-based.spec.ts`), where it also
  checks a watch on every derived read, every row and the whole state against the read run afresh after every op; and
  during apack's move onto elmdb it drove EARS' JavaScript implementation over lmdb-js with the same workloads and
  compared the two (`docs/evidence/phase-9.md`).

## Where a test's files go

`.cargo/config.toml` points `TMPDIR`, and on Windows `TMP` and `TEMP`, at the checkout's `tmp/`, so every temporary
directory a test makes lands there, through cargo and nextest alike. A test killed at a deadline leaves its directory
behind, which `git clean -fdX tmp` removes; a mutation job's land in its own copy of the tree, which cargo-mutants
deletes. `tmp/` is committed, holding only its `.gitignore`, because the compiler and the linker read these variables
too: the directory has to exist before anything is built, in a fresh clone, a worktree building into another target
and a mutation copy alike. A unit test's database is refused growth past 1 GiB (`TEST_MAP_LIMIT`, `MAP_FULL`), which no test nears, so a
mutant that keeps one growing fails its test instead of filling the disk.

## The build directory

Cargo never removes an artifact from a build directory: a build with other dependencies, features (`diagnostics` on
and off), flags (the models' `--cfg`) or profile hashes a new one beside the last, where an edit of a crate's own code
builds over its old one. Branches differ in just those, so a long-lived build directory grows with every branch built
in it. So:

- **A worktree builds into its own `target/`**, and removing the worktree frees it. Pointing several checkouts at one
  build directory with `CARGO_TARGET_DIR` saves a cold build per worktree, but removing a worktree then frees nothing,
  and the shared directory grows with every branch any of them built.
- **Every build directory a checkout uses is swept, by `pre-push` before it builds anything:** the checkout's target,
  the concurrency models' (`target/loom`, `target/shuttle`) and the scratch target. `cargo xtask sweep` removes, through
  `cargo-sweep` (`cargo install cargo-sweep --version '=0.8.0' --locked`), what a toolchain no longer installed made,
  what no build has used for 14 days, and then the oldest until the target and the scratch target are under 15 GB
  each and a model's under 5 GB. It then removes the incremental compilation directories cargo-sweep leaves, one for
  each variant of a crate ever built: those no build has written to for 14 days, and all but the two latest of a
  crate's, leaving any a build wrote to in the last hour, which may be another checkout's running now
  (`xtask/src/build_dir.rs`).
- **A mutated or scratch copy of the tree builds into the scratch target**, `CARGO_TARGET_DIR=$(cargo xtask
  scratch-target)`, beside the checkout's target and not in it: one directory for every such copy, whatever its path,
  which the sweep bounds with the rest, where a target in a copy's own directory would be left behind with it.
- **A run that builds is refused below 20 GB free:** `pre-push` once it has swept, and `scripts/mutants-in-diff.py`,
  whose copies build from cold in the system's temporary directory. Started with less, a run fills the disk part way
  through, and the builds and tests running beside it with it. A CI runner, whose disk is its run's alone and holds
  less than that, isn't held to it (`CI` set).
- **Dev and test builds carry line tables, not full debug info** (`[profile.dev]` in `Cargo.toml`, which has the
  reading): backtraces keep their files and lines, and `CARGO_PROFILE_DEV_DEBUG=full` gives one build a debugger's view
  of locals.

## Crashes and failed syncs

The crash harness (`engine/tests/model/crash.rs`): a child process, the test binary run again, applies a seeded workload
with syncs on and acknowledges each step; the parent kills it with SIGKILL mid-workload, reopens the files and compares
them with the model after the acknowledged steps, or one more. A child whose output ends before the kill and before its
workload did ended on its own, and fails the test with what it wrote to stderr: an assertion a step makes, such as the
type rename's, fails in the child. The child waits to be killed by reading its stdin, which the parent holds, so it ends
with the parent however the parent ends, rather than outliving it. Its temporary directories are inside the parent's: a
child killed in the middle of a rebuild leaves its scratch there, and the parent's cleanup removes it. The failed-sync
harness (`store/sync/tests.rs`) runs random sequences of commits, `durable()` waits, failing syncs and clock advances,
and checks that a wait resolves only once a sync covering its commit succeeded and rejects when the sync it waited on
failed.

## Power loss

`engine/tests/power_loss.rs` replays what a power loss can leave on the data file, without a disk: after each commit of a
workload the file is copied, the pages that differ from one copy to the next are what that commit wrote, and the files a
loss could leave are made from them. In the synced-each-commit mode LMDB writes a commit's pages, syncs, then writes the
meta page that names them, so any part of the next commit's pages with the meta page not yet written leaves the commit
before whole; every such file must open, pass `check()`, and hold the commit before, with any of the next commit's
pages present. In the grouped mode nothing orders the pages written since the last sync, and the workload syncs
every eighth commit: for a loss after each of the commits since a sync, and after the next sync's data, the files
are the synced file with some of the pages written since and the record that sync wrote, opened as of another
boot. Every one must restore the record's commit, pass `check()` and hold that commit's tasks. The same run with the
pin turned off must leave a file that doesn't, the commits after the sync having written over its pages: the pin is
what the replay holds. The synced-each-commit replay keeps its record beside each file, and holds after a grouped writer
that died with commits unsynced as well as alone: that open synced the file and wrote its own record, and the grouped
one would take the file back to a commit the commits since wrote over. A database written with no sync is opened as it
is, alone and after such a writer, and never restored; a backup over a directory whose record says `failed` opens as the
backup, and one that fails before its copy is there leaves the record; and `replaceWith` from a file a loss left takes
the source's last synced commit.
The replay is LMDB's order of writes as its source gives it, on a file: no test of a
disk, a filesystem or a controller that acknowledges a sync it hasn't made. Some torn files would crash the reader
itself: LMDB maps a file whose meta page names pages past its end, and touching one is a SIGBUS. `Store::open` reads
such a file by seeks first (`store/reach.rs`): it walks the trees the meta page names, and refuses the file when a page
they reach is past the end or has a page without its own number and a tree page's kind. A file whose missing pages no tree reaches is healthy, since
LMDB may leave its free tail out of the file, and a writable open extends it to the pages its meta page names. Other
processes may be committing as the file is opened: the walk reads one commit's trees under a read transaction at
that commit, which keeps its pages from a later commit's reuse, and starts again from a later commit when two have
landed and written over the meta page it took; the file is extended under the write lock, where no commit lands, and
only ever made longer (`store/tests.rs` stops an open at each of the two points and commits from another process).
Another process may also grow the file past the map the open holds it in: every transaction the open begins takes
the grown map and is begun again, which the same tests hold by growing the file before the open's first transaction
and after its walk, for a read-only open and a writable one, and before the write transaction a short file is
extended under. A
torn file that is refused counts as a file that didn't survive.

A file torn within its length can end its reader as well. The tests' build has LMDB's assertions on, and LMDB then
aborts on a page that is no page of the tree it is in: one of the grouped mode's replayed files, kept by no pin, did
on Linux (CI, 2026-11-13, `SIGABRT`), and none on Apple silicon, whose pages are larger. A release build has them off,
and reads such a page as it finds it. The replay without the pin reads each file in a child, and counts a file whose
reader aborted as one that didn't survive. It fails on a reader ended by the fault of a read past the file's end,
which the open's check is there to stop and which a file cut to half its pages shows it stopping, and on a child that
says nothing and ended any other way.

`store/kept_tests.rs` holds the rest of what keeps the grouped mode's last synced commit. A child process is ended at
each step of a sync and of a restore: a death after it opens at the newest commit, and a loss after it at the
commit the record on disk names, as the model says (`store/synced_model.rs`). A commit forced between a sync's read
transaction and its reading of that commit's meta page leaves the record naming the later commit. Another process's
pin keeps every page its commit's trees reach as it was through this process's writes of values on overflow pages,
and once ended lets them be written over. A failed sync refuses the next commit and is restored at the next open; an
open beside another process that finds a restore to make is refused, and a read-only open beside a writer with
commits unsynced opens where no boot can be read.

Each night the engine also runs over a filesystem that loses what wasn't synced, rather than a replay of one:
`.github/workflows/lossy-filesystem.yml` mounts LazyFS, which keeps what a process writes in a cache of its own until it
is synced and drops it on a command. A writer in a child process dies in a sync after its data is flushed, or between
syncs; the job drops what wasn't synced and the kernel's copy of the files, and the database opened after, as of another
boot, must hold what the writer's last finished sync held
(`a_filesystem_that_drops_what_was_not_synced_leaves_each_database_at_its_last_sync`). The same run with the pin turned
off must fail. The test also asks whether anything was lost: a writer that died between syncs must leave a file that needs
no restore, and one that died once a sync's data was flushed one that does. Then LazyFS tears a write, mounted again
for each of four rounds told to split one write to the data file in three, persist the first part and the last, and
crash; mounted again as it was, the database must hold what the writer's last finished sync held
(`a_filesystem_that_tears_a_write_leaves_each_database_at_its_last_sync`), and a writer that finished its workload saw no
tear, which fails the round.

## Failpoints

A fault a test injects — a commit refused as on a full disk, a failed sync, a pause before a read takes its snapshot,
a panic in a watch's read — is a named `fail` failpoint (`crates/elmdb/src/failpoints.rs`, the names in its `points`).
`fail`'s registry is the process's and the suite's tests run in parallel, so a site's condition asks `failpoints`
whether the point is armed for it: once on the thread that armed it (`fail_once_here`, `run_once_here`), once for the
database at a path (`fail_once_at`, `run_once_at`), or for a path until a guard drops (`fail_while_at`), for a fault that fires on
another thread, a sync or a commit. A test arms a point only through these, never `fail::cfg`, which would arm it for
every test running at the time; `failpoints`'s own spec shows a point armed on one thread doesn't fire on another.

Only elmdb's tests enable `fail`'s `failpoints` feature (a dev-dependency feature, which the workspace's resolver, 3,
keeps out of every other build), and without it a site is nothing: a release binding holds no point's name and no `fail` symbol
(`docs/evidence/verification-tooling.md`).

## Diagnostics

The engine reports its slow operations as [`tracing`](https://docs.rs/tracing) spans (`crates/elmdb/src/diagnostics.rs`):
`rebuild`, `write`, `begin`, `unit_wait` and `sort`, each with its outcome (`abandoned` for one dropped before it ended),
its elapsed and waited microseconds and its counts, under the target `elmdb`. A span is one operation or phase, never one row, and names no entity value, id, query
or path. The engine never installs a collector: the embedding program does, or nothing is collected. With the
feature, `elmdb::diagnostics::Collector` is one it may install, keeping each span as a JSON object until taken, with its `id` and its parent's `parent_id`.

Diagnostics are off by default, and three checks hold that claim:

- **Off by default.** Without the `diagnostics` feature, `elmdb` doesn't depend on `tracing` and every span compiles to
  nothing. `cargo xtask check-diagnostics-off` fails when a default build of the workspace has `elmdb` depend on
  `tracing` itself — a crate turning the feature on by default. `tracing` is in every build regardless, through
  hannoy, whose own spans are its own.
- **Close to nothing when nobody collects.** Compiled in with no collector, a span is one cached check of its callsite,
  and no clock is read and no field computed. `python3 scripts/diagnostics-overhead.py` counts the instruction-count
  benchmark's operations on one commit without the feature and with it, and fails when a gated case grows more than
  0.05% or 300 instructions, whichever is more, or spends anything more on allocating, naming the functions that grew.
  It refuses a case it doesn't know and a gated case that didn't run. CI's
  `diagnostics overhead` job runs it on every pull request ready for review; from a Mac:

  ```sh
  python3 scripts/linux.py --apt valgrind --apt python3 --unconfined -- sh -c '
    cargo install --locked gungraun-runner --version 0.20.0 && python3 scripts/diagnostics-overhead.py'
  ```

- **The engine never collects for itself.** `tests/diagnostics.rs`, built with the feature, runs every instrumented
  operation and asserts no collector was installed, then runs them again under a test collector and asserts what it
  heard, that collecting changed no answer, and that no field names data.

`cargo nextest run -p elmdb --features diagnostics` runs the engine's suite with the spans compiled in, and
`scripts/mutants-in-diff.py` mutates a crate declaring the feature with it on. The binding's `diagnostics` feature, also
off by default, adds `collectDiagnostics()` and `takeDiagnostics()`, an experiment installing that collector from Node;
`crates/elmdb-node/examples/diagnostics.mjs` runs it. Readings and the gates' firing
cases: `../evidence/diagnostics.md`.

## Mutation testing

cargo-mutants (`.cargo/mutants.toml`) mutates the engine's source — operators, conditions, a function's body — and runs
the engine's suite against each mutant; one the suite passes is a test missing. A run is scoped, never the whole crate,
and reads the configuration `cargo xtask mutant-exclusions` writes and prints the path of, which holds the exclusions
the source's `// mutant-skip:` comments make (below); without it a run reports each of those mutants as missed. Each
command derives it again, since it holds the lines the comments are above as it is written: one kept from before an
edit would excuse whatever the edit moved onto those lines, and report the mutants it moved off them.

The suite a mutation run builds holds none of the concurrency models, which need `--cfg shuttle`, so a mutant only a
model tells apart survives it. `.cargo/mutants.toml` excludes such mutants from the pull request's gate, each saying
which model holds it. A weekly workflow (`.github/workflows/model-mutants.yml`, `scripts/mutants-models.py`) is what
checks that. It mutates each file a Shuttle model holds (the builder's, the reads asked at their call, the unit slot
and the watch) and tests every mutant against that model at 200,000 schedules, and again at ten times as many where
one survives, Shuttle's schedules being random. It reads the source's `// mutant-skip:` comments and none of
`.cargo/mutants.toml`'s, so a mutant that file excludes for a model is tested here. Survivors fail the run and are
listed in the issue labelled `mutants-model`, which a run that catches all of them closes. It gates nothing.

```sh
# Pass 1, every mutant of the files named, against the suite without the model harness (about 25 s idle, 2026-10-28)
cargo mutants --config "$(cargo xtask mutant-exclusions)" -j 3 -o target/mutants --file crates/elmdb/src/engine/trigram.rs -- -- --skip model::machine::the_engine
# Pass 2, only those pass 1 missed, against the whole suite
cargo mutants --config "$(cargo xtask mutant-exclusions)" -j 3 -o target/mutants --file crates/elmdb/src/engine/trigram.rs --iterate
# A branch's own changes, each crate against its own suite, survivors listed (what CI runs on a pull request)
python3 scripts/mutants-in-diff.py main
# One of four shares of them, or only the change's Windows-only code (what CI's runners split)
python3 scripts/mutants-in-diff.py main 3 --shard 1/4
python3 scripts/mutants-in-diff.py main 3 --windows-only
# The same again after a run that was stopped: only the mutants no run of this change has caught yet
python3 scripts/mutants-in-diff.py main 3 --resume
# A narrow local iteration over one file, mutant regex or nextest filter, keeping the disk floor and exclusions
python3 scripts/mutants-in-diff.py main 2 --file crates/elmdb/src/engine/ranks.rs --re 'ranks\.rs:(42|58):' --test-filter 'binary(rank_default)'
# One of CI's four shares alone, on a branch, while the others run or after its runner was lost
gh workflow run mutants.yml --ref BRANCH -f base=origin/main -f shard=2
# What the exclusions leave out of a file
diff <(cargo mutants --list --no-config --file F) <(cargo mutants --list --config "$(cargo xtask mutant-exclusions)" --file F)
# The code a Shuttle model holds, against that model alone (what the weekly model-mutants workflow runs)
python3 scripts/mutants-models.py builder
# The binding's process claim, against elmdb-node's suite rather than the engine's
cargo mutants --config "$(cargo xtask mutant-exclusions)" -j 3 -o target/mutants --file crates/elmdb-node/src/process.rs --test-package elmdb-node
# Some mutants of a file again, after the specs that should kill them: a regex over their names
cargo mutants --config "$(cargo xtask mutant-exclusions)" -j 3 -o target/mutants --file F -F 'F:(LINE|LINE):' -- -- --skip model::machine::the_engine
```

Run cargo-mutants without `CARGO_TARGET_DIR`: it builds each job's copy of the tree in a directory of its own, and one
shared by every copy lets a job run another's test binary, which reports a caught mutant as missed.
`scripts/mutants-in-diff.py` drops it from what it runs, sweeps unlocked `cargo-mutants-*` temporary copies idle past an
hour when no `cargo-mutants` process is running before enforcing the 20 GB disk floor outside CI, and accepts `--file`,
`--re` and `--test-filter` so a narrow iteration stays on the same guarded path.

Code behind `cfg(target_os = "linux")` or `cfg(windows)` doesn't compile on a Mac, so its mutants show as missed there:
the Linux ones are read in a Linux container (`python3 scripts/linux.py -- sh -c 'cargo install --locked
cargo-mutants && cargo mutants …'`), and the Windows ones on a Windows machine, with cargo-mutants and the toolchain installed there
(`docs/evidence/mutation-baseline.md`, The Windows reading).

CI's `mutants` workflow (`.github/workflows/mutants.yml`) runs `scripts/mutants-in-diff.py` on every pull request,
against the base it merges into: each missed mutant is annotated on its line and listed in its job's summary, and fails
the job. A survivor is a test missing, or an equivalent mutant, which a `// mutant-skip:` comment names with why it is
one; a timeout is listed and doesn't fail it, since load alone can cause one. A mutant that failed to build for want
of a file, and not for what it changed, fails the run as untested: cargo-mutants lists it as unviable beside those whose
replacement doesn't compile, and it means the copy of the tree it was built in was damaged, as a temporary directory
cleaned under a long run leaves it. `cargo xtask pre-push` runs it with the
other checks before a push, so the job finds nothing. Linux splits the change's mutants over four runners (`--shard K/4`, each timing its own baseline). A mutant of code a
runner doesn't compile builds unchanged and passes every test, so it would show as missed whatever the tests: the script
reads each changed file's `#[cfg(...)]` items, and Linux leaves out the code compiled only on another platform, while
Windows mutates only the code that compiles on Windows alone (`--windows-only`); a change with none installs nothing
there. macOS-only code is in neither, and is read on a Mac. A change to documentation alone mutates nothing, and
neither does one to EARS' TypeScript alone ([EARS](#ears)).
`mutants-pass`, the workflow's last job, passes when every job before it did, at once for a change with nothing to
mutate, and is the check a merge waits on. A dispatched share reports under another name: it runs on the pull
request's own commit, where one share passing would otherwise stand for all of them until the pull request's run
reported.
`--in-diff` alone would test a binding's or the CLI's mutants against the engine's suite, which `test_package` names, so
the script runs each crate's files against that crate's suite.

Each job builds a copy of the tree under the system's temporary directory, about 1.3 GB on the `mutants` profile (the
test profile without debug info; 2026-10-28), so `-j` is set by the disk as much as the cores. `--iterate` reads what earlier runs
caught from the output directory's `previously_caught.txt`, so a pass is resumed, and narrowed, by running it again into
the same directory.

A survivor is killed by a new test, recorded as a finding, or excluded in the configuration with the reason it answers
exactly what the code does; no assertion is loosened for either. An exclusion names its mutants, not their line's: where
an operator repeats on a line, or a mutant beside it is caught, the pattern carries the line and the mutation. One that names
a line lives in the source and nowhere else: a `// mutant-skip: PATTERN` comment directly above the line it excuses,
followed by its reason, or ` (as above)` where the comment before it gave that. It excuses the mutants matching PATTERN
on the first line of code under it, so it moves with its line through any edit above and through a merge, and two
branches that each add, move or remove one, or shift the lines above one, have no list of line numbers to reconcile:
`.cargo/mutants.toml` holds only the exclusions that name no line. `cargo xtask mutant-exclusions` writes the
configuration a run reads, `target/mutants.toml`, which is that file with a pattern for each comment, carrying the
line the comment is above when it is written; `scripts/mutants-in-diff.py` asks it for one at every run that has
something to mutate, and nothing it writes is committed. A comment can hide a mutant of the same kind that moves onto its line; the `--list --no-config`
diff above shows what each exclusion hides. `cargo xtask check-mutant-exclusions`, a CI step, fails when a comment's
pattern matches no mutant cargo-mutants lists on the line under it, as after code went in between the two or the
mutant's name changed; when an exclusion in `.cargo/mutants.toml` matches none; and when one there names a line, which
every edit above that line would have to rewrite. `cargo xtask mutant-exclusions` writes no configuration from a file
that holds one either, so a mutation run stops at it as the check does.
A pattern carries the mutation where it can, not `.*`. The hand-made mutation scripts that remain
(`scripts/check-process-publication-mutations.py`, `check-maintenance-verification.py`, `check-idle-reader-mutation.py`,
`check-reader-recovery.py`) make changes cargo-mutants doesn't: one expression swapped for another, and heap, timing and
cleanup regressions.

## Derived data

`check()` runs after every model-harness case, so an index that drifts from its primary data fails the case that
caused it. `engine/tests/derived.rs` corrupts derived keys directly and checks that `check()` reports them and
`rebuild()` repairs them; text and vector indexes are checked and rebuilt in their own specs (`engine/text/tests.rs`,
`engine/vector/tests.rs`). A text index's terms hold their places in blocks only past 256 entities, more than the
harness writes, so the blocks have a spec of their own (`engine/text/postings/tests.rs`): with one to four entities a
key, random filings and unfilings of places near and far, each followed by the term's keys held to what filing its
entities in place order emits, which is what a rebuild does; and the blocks that lays out held to their definition. A rank index has its own specs (`engine/tests/rank_index.rs`): random histories of links,
unlinks, weights, creates, trashes, restores and destroys, each followed by `check()` and the index held within its
bound of `rank`; damage `check()` reports; a savepoint rolled back; a drain killed part way through, in a child process,
resumed on open; and an exact-bits golden of a scripted history, which the CI matrix holds. The model harness declares
one too, over every entity and kind of edge its workload writes: after each step it waits for the drain, then holds
the index's nodes to the model's live entities and its scores within their bound of `rank`, and the bound itself within
the tolerance, since every state of the index is within the bound it reports whether its drain ran or not.

The order a value index keeps of its strings has its specs in `engine/tests/order.rs` and `engine/order.rs`
(`../archive/roadmap/string-order.md`). Of its keys: a sort key's bytes held to the collator's comparison over eleven
collations, cut at any room, and every key to 511 bytes over random names, values and strings; a key there while
its entry holds a place, through an entry that passes into blocks and back; the keys of entities filed by their
place; a `rebuild()`, a builder's units of one key each and a build gone on with, each held to the same keys; and
`check()` reporting a key removed, added and moved. Of its marker: a model
(`no_read_trusts_a_build_lacking_a_key_whatever_order_the_units_of_two_elmdbs_come_in`) runs every order of four
units, and three thousand of twelve, drawn from the writes of two elmdbs whose collations differ, a unit of each
one's builder, a `rebuild()` and the index dropped, in one transaction it rolls back, and holds after each unit
that under a whole marker of an elmdb's own stamp the keys are exactly those of the index's strings as that
elmdb's collator files them, and that an unbuilt index has neither marker nor key. It fails on a copy in which a
write files under another stamp's marker, and on one in which a build's number is used twice; a copy in which a
build's units hold the marker to their build and not their stamp passes it, no two builds of a database sharing a
number, so that check is held by no test. Of its reads: `engine/tests/ordered.rs` holds an order, a page, a range
and a count of strings read from the index to the same plan over a field with no index, which is sorted and
filtered from the rows, with what each visited.

## Tracked reads

`engine/tracking/tests.rs` holds the interval index to a brute-force scan of every read set, through random adds,
removals and written keys; `engine/tests/tracked.rs` checks that a commit names exactly the tokens it wrote into,
that a stopped scan is tracked as far as it went, the commit sequence, and `Database::watch`.

## Concurrency models

A model runs production code on a scheduler's threads instead of the operating system's, so a race that a
real-thread test reaches only by luck is reached on purpose. Loom runs every interleaving within a bound; Shuttle runs
schedules, as many as asked, and reaches models too large for Loom: a third of them random, and a third each under PCT
(probabilistic concurrency testing) at depths 2 and 3, which finds a bug needing that many orderings in a row with a
probability it bounds from below, where random schedules give no such bound. The primitives the modelled code
synchronizes with come from `crate::sync` (`src/sync/`): `std`'s and parking_lot's in every build, Loom's in one
built with `--cfg loom`, Shuttle's in one built with `--cfg shuttle`. A model names its threads and its exploration
through `crate::sync::model`, so one model runs under either.

**Every lock goes through `crate::sync`, or says why not.** `cargo xtask check-sync` fails when engine code outside
`src/sync/` locks, waits or keeps per-thread state through `std` or parking_lot directly, unless its file is listed in
xtask's `UNMODELLED` with the reason (a lock no model provides, state no model covers yet, state one thread keeps
for itself, a worker or a turn its own tests cover with a deterministic harness or real threads and killed processes,
a collector the embedding program installs, a test-only failure point), and fails on a listed file that no longer
does. So new shared state is modelable by default, and the list says what
isn't modelled yet: a model of one is how its file leaves the list.

**Every write transaction is committed in one module.** `cargo xtask check-commits` fails when engine code outside
`store/commits.rs` commits one: a unit's, a new environment's first, the vector graphs' databases' and the
checkpoint's after a reset all pass through it. What must hold of every commit is then held in one place
(`../roadmap/synced-commit.md`), and a commit can't be added that the place never hears of.

`store/unit_slot.rs`'s model is whether a unit holds the environment's one write transaction. It holds that a
plain write never goes on to take the writer while a unit is reserved, that of two units one reserves, and that a
waiter returns when the unit ends or once woken after its stop is set. LMDB's writer lock is a Loom mutex in the model:
LMDB, the operating system's locks and other processes are outside it, and the real-process and barrier tests in
`store/tests.rs` still cover them.

`engine/watch/model.rs` is watch delivery and token registration, under Shuttle, against a stand-in store of one key
whose commits do what `finish_commit` does. It holds that commits delivering together leave the listener with the last
answer and never one twice; that once `unwatch` returns from another thread the listener isn't called again and has
been dropped once; that listeners ending their own or each other's watch don't wait on a delivery; and that a commit
racing a tracked read names its token unless the read already saw the write. The engine's reads, LMDB and the
binding are outside it; `engine/tests/tracked.rs` covers them on real threads.

`store/call_reads/model.rs` is the reads `readAsync` asks for at its call (`store/call_reads.rs`), under Shuttle: three
reads asked while commits land, each run on a thread of its own while a growth runs every read still waiting, against
a stand-in reader table of two slots, so reads share their commit's transaction, wait for it, and are refused once it
is full. It holds that every read asked runs once, on a commit between the last before its call and the last after it,
that a refused one never runs, and that no transaction outlives the reads. LMDB and the gate's recursion are outside
it; `store/call_reads/tests.rs` covers the bounds, and `engine/tests/call_reads.rs` and `store/tests.rs` real
databases, a growth in another process among them.

`engine/builder/model.rs` is the index builder's scheduling, under Shuttle: its `Core` — the queue, a rank index's
pause for commits to stop, stopping, failures and the waiters behind `waitForIndexBuilds` — with a stand-in for what a
piece of work does, and a clock the model moves, since Shuttle models no time and its timed waits never time out
(the clock is `store::sync`'s, waited on without a deadline when manual). It holds that work queued runs after it was
queued and waits in the queue once; that work queued while it runs runs again; that a waiter returns only once the work
queued before it is done; that a stop ends the builder waiting, pausing or working, and its waiters; that a failure
reaches the waiter its work wakes; that a rank index's drain starts only once its commits have paused; and that commits
that never pause hold it back no longer than the cap. Of a change to what the builder builds to, a schema change's
(`begin_change`, `end_change`), it holds that a waiter asked as the change is made returns only once the work the
change leaves is done; that work under way as it begins is told to stop and is listed neither as done nor as failed;
that work queued before it never runs after; that the work it leaves, and work queued as it is made, each run once;
that a change made from within a piece of work leaves that work undone and the thread at what the change left; and
that a stop ends a wait for a change that hasn't ended; that work queued as a change is made isn't begun until every
change has ended; and that a change that wasn't made keeps what had failed. Of a close (`begin_close`, `end_close`),
it holds that a waiter asked as one is under way returns only once what a close that gave up left is built, or is
queued with no thread to take it, which its caller starts one for; that a close that closes ends the wait, and one
under way is said to a caller it may be waiting for; and that the thread a close stops ends with no work under way, so
another takes what is queued. Of the thread itself (`claim_start`), it holds that of two that ask to start one at once
one does, and none during a close; and that work under way as its thread is stopped is built or queued again, never
lost. The store, the chunks' units and LMDB are
outside it, and so is what the builder builds to itself, which `database.rs` hands it; the rank index's own specs and the model harness run the
builder on real threads.

```sh
RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=3 CARGO_TARGET_DIR=target/loom \
  cargo test -p elmdb --release --lib store::unit_slot::model
RUSTFLAGS="--cfg shuttle" CARGO_TARGET_DIR=target/shuttle \
  cargo test -p elmdb --release --lib -- store::unit_slot::model store::call_reads::model engine::watch::model \
    engine::builder::model
```

Each has its own target directory, which keeps its flag from rebuilding the everyday one. In those builds every other
test would run on the model's primitives outside a model, so only the models are run. `LOOM_MAX_PREEMPTIONS=3` bounds
how many times a thread is preempted in one interleaving; `ELMDB_SHUTTLE_ITERATIONS` sets Shuttle's schedules per
model, 100,000 by default, and a failure prints its schedule for `shuttle::replay` and its seed for
`SHUTTLE_RANDOM_SEED`. CI's `loom` and `shuttle` jobs run these commands on every push to `main` and every pull
request, and `cargo xtask pre-push` runs them before a push; `models.yml` runs them
on a dispatch, its nightly schedule commented out for now, with deeper bounds (`LOOM_MAX_PREEMPTIONS=4`, ten million Shuttle schedules a model). What mutations showed:
[`../evidence/loom-unit-reservation.md`](../evidence/loom-unit-reservation.md),
[`../evidence/shuttle-watch.md`](../evidence/shuttle-watch.md) and
[`../evidence/shuttle-builder.md`](../evidence/shuttle-builder.md).

## The binding

`crates/elmdb-node/test/`: each operation through JavaScript, and fuzzing (`fuzz.test.mjs`): random bytes and random
msgpack as batches, reads and loads, flipped bytes, arguments of the wrong type, a closed database and an ended unit.
Each must apply or throw: an error carrying an elmdb code when the payload reached elmdb, and N-API's own for an
argument of the wrong JavaScript type; and `check()` stays clean. The TypeScript types are generated
from the Rust ones (`cargo xtask generate`), so a mismatch fails the typecheck before a test runs.
`schema-types.test.mjs` decodes a write's answer and a read's and compares each with a literal the typecheck holds to
its generated type (`Written`, `Answers`): a field renamed in the TypeScript fails the typecheck, one renamed on the
wire the comparison. The Rust side is held whole: `answer::conforms` checks every read the crate's own tests make
against the answer types (the integration tests under `crates/elmdb/tests` build it without them), and
`engine/tests/answers.rs` makes a read of each kind. `client.test.mjs`, typechecked against `client.d.ts`, writes and
reads through the thin client, in a database and in a unit, and reads an answer whose maps hold a key `__proto__`.

A panic in each export is caught (`panics.test.mjs`): for every member the binding's two classes have, the
factory, and the work five exports do on a thread of the pool, a child process is started with `ELMDB_TEST_PANIC`
naming it, which has that export panic the first time it is called. The child calls it, by a table it fails
without an entry of for the name, and expects `PANICKED` naming the export and the place; the handle then refuses
a call, still answers its path and whether it is open, and closes; the unit it had open has ended, whether the
panic was raised in the unit or in the database; and the
database opened again holds what was committed before and none of what the unit or the call wrote, takes a write,
and passes `check()`. The variable is read once, as the addon first runs an export; a value naming no export asks
for nothing; and nothing but that test sets it. That panic is raised at the export's door. One raised inside the
engine, with the write transaction held, a unit's place reserved, a unit half begun, or a unit's commit under
way, is the engine's
own test (`engine/tests/lifecycle.rs`): after each the database takes a unit and a write, and closes.

An answer in bytes reaches JavaScript as a Buffer V8 allocated, copied from elmdb's bytes, never as an external buffer
over them. V8 frees an external buffer's bytes on a thread of its collector, where Node wakes the environment to run
the finalizer, and an environment that is ending closes what that wakes before it stops waking it: Node 24.22.2 on
Windows, whose libuv checks, aborts there (`Assertion failed: !(handle->flags & UV_HANDLE_CLOSING)`).
`answers.test.mjs` holds each export the generated declarations say answers bytes to it, by the mark Node puts on an
external buffer's memory so that it is never transferred to another thread. `exit.test.mjs` ends twenty processes while
V8 is still freeing answers they dropped, which only Windows can fail: with external buffers 24 of 200 such processes
and 19 of 200 runs of the Windows job's benchmark command died, and with copies none of either (Node 24.22.2 on
`windows-latest`, 2026-11-11, [run 42989017095](https://github.com/spankyed/elmdb/actions/runs/42989017095)).

`offthread.test.mjs` holds the four operations that run on the pool, `…Async`, beside their blocking forms. A
`readAsync` answers what `read` would have answered at its call, whatever is written before the pool runs it; a
tracked one that a commit wrote into before it was filed is told to the listener of the builder's commits once it has
settled, and one asked while nothing listens is refused (`NO_LISTENER`). A check, a rebuild
and a backup answer what their blocking forms answer, a rebuild of 20,000 notes leaves timers turning until it
answers, a failure rejects with its code, and a refusal made before the work throws. A rebuild asked for while a unit
is open is refused with `UNIT_OPEN`, and runs once the unit has committed; twenty blocking writes made while a rebuild
of 20,000 notes is on its way each land, in order, with the rebuild one commit among them, and the database checks
clean; a rebuild asked for in the turn the database is closed either runs or rejects as closed, and the database opened
again is whole and checks clean. `exit.test.mjs` asks a rebuild of a child process that then calls `process.exit()`:
the rebuild has committed and ran to its end; and of a child that drops its handle with a rebuild in flight, that the
rebuild is answered after the handle is collected, the child saying it was; and of five children that each make a
read, a durable wait, a check, a rebuild or a backup answering a promise and then drop the handle, that each handle
is collected: napi-rs roots the object of a method that returns a task for the task's sake and never lets it go, so
every promise the binding answers is spawned instead. Each blocking form, the plain name, is the one the rest of the
suite calls.

## EARS

`packages/ears/tests/` (`ears.md`, Tests) holds EARS' specs, under vitest: the black-box specs of its API, each on a
temporary database of its own; the model harness's TypeScript twin, which checks an EARS engine against a reference
model after every op with a watch on every derived read, every row and the whole state; the watch contract's specs,
one with a second process committing into the same database and killed part way; the vocabulary rules; the typed
contract's type assertions, which `typecheck` fails; and the guards. A test or a hook is bounded by a minute
(`testTimeout` and `hookTimeout`), and test files run in parallel. They run in two halves, which `npm test` at the
root runs after the binding's suite (`npm run test:ears` alone):

- **the fast half** (`vitest.config.ts`), every spec but `*.integration.spec.ts`;
- **the integration half** (`vitest.integration.config.ts`, which extends the fast half's), which needs `dist` built:
  it packs the built package into a consumer with `elmdb` beside it and no Node types, compiles the consumer on
  TypeScript 5.7 and on the root's, loads each export in Node, and asks a language service for completions over the
  source and the packed package. TypeScript 5.7, the oldest EARS supports, is `packages/typescript-floor`, a private
  workspace whose one dependency is that compiler, so npm installs it in the workspace's own `node_modules`, and the
  half is given its path as `EARS_TYPESCRIPT_FLOOR`. A floor declared inside `packages/ears` replaced the compiler
  EARS itself builds with.

**The API reports**, `packages/ears/etc/index.api.md` and `database.api.md`, are API Extractor's over the built
declarations, one per entry: `npm run api:check -w @elmdb/ears` fails when either differs from a fresh reading, and
`npm run api:update -w @elmdb/ears` writes them. Their diff is how an export change is reviewed. The change filters of
`ci.yml`, `full.yml` and `mutants.yml` read them as code, though they end in `.md`.

**CI**: `ci.yml`'s `ears` job, on Node 24, which vitest 4.1.12 needs (`^20 || ^22 || >=24`), builds the binding (by
cargo on Windows, as `platforms.yml` builds it there) and `dist`, then runs `typecheck:ears`, `test:ears` and the API
report check. It runs on Linux for every push to `main` and every pull request, and on macOS arm64 and Windows x64
wherever the fast tier's `platforms` job does, and `ci-pass` waits on it. It isn't in the full tier, under Electron or
on each Node the platform jobs load the binding in: EARS holds no native code, so a platform reaches it only through
the binding, which those jobs run. Its runs on elmdb#207 took 3 min 51 s on Linux, 5 min 43 s on macOS and 6 min 50 s
on Windows (2026-11-20), and added nothing to the pull request's wall time. The binding's jobs run the root's
`build:binding`, `typecheck:binding` and `test:binding`, not `build`, `typecheck` and `test`, which take in EARS and its
vitest, on Node 23 there. `cargo xtask pre-push` runs the root's
`build`, `typecheck` and `test` and the API report check, and `npm ci` first when the lockfile is newer than
`node_modules`.

**Mutation testing reads Rust alone.** A change to EARS alone passes `mutants.yml`'s filter, since TypeScript is no
document, and its jobs run `scripts/mutants-in-diff.py`, which hands cargo-mutants the change's Rust, and there is none:
nothing of EARS is mutated, and `mutants-pass` passes. What shows EARS' specs can fail is the scratch copies made when
EARS arrived (elmdb#207): the engine's `SELF_LINK` refusal removed failed 2 specs, `grant` writing a `revoke` op 7,
and a watch a commit marks not set to run again 42. Mutating EARS' TypeScript is one of the openings the move left
(`../archive/roadmap/ears.md`).

## Platforms

CI (`.github/workflows/ci.yml`): format, clippy and tests on every push to `main` and every pull request, on Linux.
Its jobs there: `checks` (on Node 23: format, clippy with and without the `diagnostics` feature, the workspace's suite,
the engine's with `diagnostics`, the doc tests); `heap` (the maintenance heap bound and the benchmarks' smoke runs);
`repo` (on Node 23: `cargo xtask check-generated`, `check-versions`, `check-notices`, `check-one-lmdb`, `check-exact`,
`check-diagnostics-off`, `check-leiden-serial`, `check-sync`, `check-commits` and `check-mutant-exclusions`;
`cargo deny check bans sources`, and `cargo deny check advisories` for a change to `Cargo.lock` or `deny.toml`
(Dependencies, below); the
binding's build, typecheck and suite; the read profile; SQLite's comparison at 2,000 notes; the read-only mount,
idle-reader, reader-recovery, process-claim and publication scripts under `scripts/`; and that the generated loader and
declarations are committed); `loom` and `shuttle` (Concurrency models); and `ears` ([EARS](#ears)).
Every pull request, draft or ready for review, also runs the fast tier's platforms, macOS arm64 and Windows x64. A
pull request ready for review runs the full tier as well (`.github/workflows/full.yml`), which completes the matrix —
macOS (arm64, x64), Linux (x64, arm64; glibc and musl) and Windows x64 — each job building the binding and running
every suite, the model and crash harnesses included, on it, and adds the instruction counts and the diagnostics
overhead. A dispatch of either workflow runs its platforms on a branch, and reports none of the checks a merge waits
on.

A merge waits on three checks, the ones `main`'s branch protection requires: `ci-pass`, the full tier's `full-pass`
and the mutation workflow's `mutants-pass` ([Mutation testing](#mutation-testing)). Each is its workflow's last job:
it passes when every job before it passed or was skipped, and fails when one failed or was cancelled, so a run a newer
push replaced never stands for the one that replaced it. A change to documentation alone passes all three with nothing
run: `ci.yml` and `full.yml` skip their jobs, and the mutation jobs find nothing to mutate. The full tier is a
workflow of its own so that marking a pull request ready starts its jobs and leaves the fast tier's run of the same
commit alone, neither cancelled nor repeated. Only a pull request ready for review reports `full-pass`. A draft's
push reports the full tier's last job under another name, because a check on a draft's head still stands when the
pull request is marked ready, and the run that starts then reports its own only after its last job. A pull request
that is ready therefore merges only after the full tier passed on its head.

`.github/workflows/cla.yml` reports `CLAAssistant` on every pull request: it passes when every author of the pull
request's commits has signed elmdb's Contributor License Agreement (`CLA.md`), is covered by a corporate one
(`CLA-CORPORATE.md`, whose accounts `.github/cla-corporate.json` on `main` lists), or is the maintainer or a bot, and fails
until each other author posts the agreement's sentence in the pull request. It records a signature in
`signatures/version1/cla.json` on the existing `cla-signatures` branch. The read-only `pull_request` job checks the
author of every commit on the event's head, including on forks and drafts. A maintainer can add a label to start
this check on an existing pull request.

`.github/workflows/cla-signatures.yml` uses only the default branch. After a failed check it asks unsigned authors
to sign. A new comment containing the exact agreement sentence records the commenting author's GitHub ID. That
comment or a separate `recheck` comment retries the failed CLA check on the same head. The read-only job computes
the result again. To check a revision locally, run `python3 -B scripts/cla.py PR_NUMBER HEAD_SHA` with GitHub CLI
access. Run `python3 -B scripts/test-cla.py` for the offline cases.

Changing a pull request's base starts no workflow. Its checks stay the ones its head earned against the old base, the
mutants of the old diff among them, so after a base change a push comes before the merge.

Each glibc Linux, macOS and Windows platform job builds once on the supported Node floor, 22.17.0,
then runs the binding suite on that runtime, Node 24 and Electron 37.2.4 (apack's pinned runtime).
The latter two reuse the same binary: `scripts/runtime-binding.cjs` loads through the generated loader
and checks its SHA-256 against the original, so a silent rebuild or selection of another binary fails.
Electron executes with `ELECTRON_RUN_AS_NODE=1`; its own executable runs the test runner and child
processes, without opening an app window. The standalone Node floor comes from the binding manifest;
the verifier reads that manifest and refuses a stale CI floor. The Electron version is an explicit
integration fixture, to update when apack changes its pinned runtime.
Musl jobs retain their existing architecture coverage; this does not claim every Node version on every libc.
These are required checks configured by the workflow, not a claim that a particular run has passed.

Filesystem support requirements and the limits of this platform coverage are in [filesystems.md](filesystems.md).

**Dependencies.** `deny.toml` at the root is cargo-deny's configuration, for the whole workspace on the seven targets
the npm package ships for. It holds three checks, and the command always names them:

- **bans:** no crate is banned by name today. A crate built at more than one version warns and doesn't fail.
- **sources:** a crate comes from crates.io, and from no other registry and no git repository.
- **advisories:** no crate in the lockfile has a RustSec advisory, one marking it unmaintained included. An advisory
  is answered by removing the crate, or by an entry in `deny.toml`'s `ignore` with the advisory's id and why.

Licenses aren't among them: `crates/elmdb-node/about.toml` is the one license policy, which `check-notices` holds. A
bare `cargo deny check` runs a license check with nothing accepted, and fails on every crate.

The `repo` job runs bans and sources on every change. It runs advisories when the `changes` job reports that the
change touches `Cargo.lock`, a `Cargo.toml`, `deny.toml` or the binding's `package.json` (whose `napi.targets`
`deny.toml`'s targets are kept equal to by hand), so a crate with an advisory doesn't merge, and a change that adds an ignore
meets the check it relaxes. An advisory published against a crate already in the tree fails no unrelated pull request:
`advisories.yml` reads them each day on `main`. `cargo xtask pre-push` runs all three with cargo-deny 0.21.0 exactly,
the version CI installs, and says how to install it where it is missing or another. The advisories need the network:
where their database can't be fetched, `pre-push` says they weren't read and goes on, leaving them to CI. A crate
yanked from crates.io warns and doesn't fail, cargo-deny's default.

Eight workflows gate no pull request. `lossy-filesystem.yml` runs each night, and on a pull request that changes it
or its test, as no required check (Power loss). `release.yml` runs on a tag, on each push to `main`, where it publishes the
commit's packages as a prerelease, each Monday, and on a pull request that changes the binding's package or the
workspace's build configuration (Releases). `lmdb-upstream.yml` runs each Monday and fails when OpenLDAP's
`mdb.master` has commits past `scripts/lmdb-upstream-reviewed.txt`, so someone reads what lands upstream of heed's
LMDB (`scripts/lmdb-upstream.py`). `advisories.yml` runs each day and fails on a RustSec advisory against a crate in
the lockfile (`cargo deny check advisories`), or an npm advisory of high severity or above against the binding's build
tooling (`npm audit --audit-level=high`, the root `package-lock.json`; the binding package itself depends only on its own
platform packages, while `@elmdb/ears` depends on `msgpackr`).
`instruction-determinism.yml` is dispatched (Repeatable maintenance measurements),
and so is `models.yml` (Concurrency models). `model-mutants.yml` runs each week and on dispatch (Mutation testing).
`sanitizers.yml` runs each week and on dispatch, running targeted pure-Rust unit tests (key and value codecs, exact
summation, interval tracking, label matching, graph algorithms and watch `CallbackScope` unwind cleanup) under nightly
Miri, and Linux nightly ASan + UBSan (`CC=clang`, `-fno-sanitize=alignment` for LMDB's 2-byte-aligned `EVEN(n)`
pointers) across Rust and the bundled C libraries (`lmdb-master-sys`, `zstd-sys`).

## Releases

A release is npm packages at one version: the binding, `elmdb`; a platform package for each of its targets,
`@elmdb/binding-<platform>`, holding that target's binary; and EARS, `@elmdb/ears`, whose peer `elmdb` names that version
exactly, so npm installs EARS beside that binding and no other. The binding's package holds no binary: it names each
platform package as an optional dependency at exactly its version, and npm installs the one whose `os`, `cpu` and, on
Linux, `libc` match the machine and skips the others, so an install holds one binary rather than seven. napi's loader
takes the binary from the binding's own directory first, where an in-repo build leaves it, and else from the platform
package. The platform packages are in elmdb's own npm scope, named by `napi.packageName` in the binding's
`package.json`, from which napi's generated loader takes the names it requires: only the scope's owner can publish
there, while an unscoped name the registry doesn't hold yet anyone could publish, and an install of elmdb would fetch
that package as its optional dependency and load its binary. `cargo xtask check-versions`, which `ci.yml`'s repo job and `pre-push` run, fails unless the workspace's
`Cargo.toml`, both `package.json`s, EARS' peer and each of the binding's optional dependencies hold one version, and
unless those name the platform package of every target in `napi.targets` and nothing else, in the `@elmdb` scope.

A tag `v<version>` starts `.github/workflows/release.yml`, and the tag is the owner's. It fails unless the tag names
that version, which its first job reads again from the four places, and unless no workflow runs npm's publishing
commands, holds a registry token or asks for the OIDC token npm's trusted publishing takes. It builds the binding for
each of `package.json`'s seven `napi.targets` on a runner of that OS and architecture:

- the glibc Linux binaries in manylinux_2_28 (AlmaLinux 8), so they need no glibc past 2.28, which Node 22's own Linux
  builds need too. A check of each binary's undefined symbols fails on one versioned past 2.28, and on one with no
  version that isn't Node's (`napi_`, `node_api_`), which is what a binary compiled against newer headers than its C
  library leaves: a build with napi-rs's cross toolchain left `__isoc23_strtol` in LMDB's code, and failed to load on
  Ubuntu 22.04's glibc 2.35 (run 44370951746, 2026-11-18);
- the musl ones in Alpine;
- the Windows one with the C runtime linked in (`+crt-static`), as Node's own is. A check of its imports fails on the
  Visual C++ redistributable's `VCRUNTIME140.dll`, which a dynamically linked build needs and many machines lack.

`scripts/release-pack.mjs` packs each binary into its platform package, `elmdb-binding-<platform>-<version>.tgz`, with the
notices `check-notices` holds to the lockfile, and the binding, without a binary, into `elmdb-<version>.tgz`; the
platform packages' manifests are written from the binding's at pack time, so none is committed. It writes each
target's CycloneDX SBOM with cargo-cyclonedx, `elmdb.<platform>.cdx.json`, and builds EARS' `dist` from the checkout
and packs it, `elmdb-ears-<version>.tgz`. Then, on each target, `scripts/release-smoke.mjs` installs the binding and
EARS into an empty project on Node 22.17.0, with npm's strict peers and each platform package overridden by its
tarball, so npm chooses among the packed platform packages as it would among published ones; it fails unless npm
installed that target's platform package and no other, and the binary that answers is that package's. It runs a
database through the binding, a text search, a rank and
`check()`, and another through EARS, its README's example through both its entries; it reads the thin client and the
binding's manifest through the binding's `exports`. The glibc targets install in AlmaLinux 8, at glibc 2.28, and the
musl ones in Alpine; macOS on macOS 15 and Windows on Windows Server 2022. On a tag it drafts a GitHub release holding
all nine packages (the binding, its seven platform packages and EARS), the SBOMs and `SHA256SUMS`. A tag whose release is published fails, and so does one whose draft holds
every file the run would upload; a draft missing one, which a run that failed while uploading leaves, is made again. A
release that can't be read, other than one that isn't there, fails the draft rather than counting as none.

Publishing the draft is the owner's, and so is publishing to npm, from the draft's files, which are what the smoke
installed: `npm publish` of each `elmdb-binding-<platform>-<version>.tgz`, then `npm publish elmdb-<version>.tgz`, whose
optional dependencies name them, then `npm publish elmdb-ears-<version>.tgz`, whose `publishConfig` makes the scoped
package public. No package is `private`, which would make npm refuse the publish; nothing in CI publishes them. Until
the platform packages are published, an install of the workspace asks the registry for them and, finding none, skips
them, as npm does an optional dependency it can't fetch; `package-lock.json` records them so, unresolved.

### Each commit's packages

Each push to `main` runs the build, the pack and every target's smoke for that commit, and then publishes its
packages, `elmdb-<version>.tgz`, each `elmdb-binding-<platform>-<version>.tgz` and `elmdb-ears-<version>.tgz`, with their
`SHA256SUMS`, as a GitHub prerelease tagged `pkg-<commit>`, the commit's full hash. The binding's tarball there is
packed again with its optional dependencies naming the platform packages' tarballs on that same prerelease by URL,
rather than by version, which no registry holds yet; the source manifest keeps the versions, for npm. A consumer, apack
among them, depends on a commit's packages by URL rather than building elmdb from a checkout, and installs the binding's
and EARS' URLs alone, which bring the machine's platform package with them:

```bash
npm install https://github.com/spankyed/elmdb/releases/download/pkg-<commit>/elmdb-0.1.0.tgz \
  https://github.com/spankyed/elmdb/releases/download/pkg-<commit>/elmdb-ears-0.1.0.tgz
```

EARS' peer names the binding's version exactly, which the binding installed from its URL beside it holds, so npm's
strict peers accept the pair; the lockfile records each URL and its integrity, the platform package's among them, and
`npm ci` installs those bytes again. The platform packages and EARS are the files every target's smoke installed, and
the binding's differs from the one it installed in its manifest's optional dependencies alone. Then, on Linux x64 and
macOS arm64, the workflow installs the two by their URLs on the published prerelease and runs the smoke again, which
fails unless the platform package came with them: npm skips an optional dependency it fails to fetch without failing
the install, and the binding would then load nothing. CI makes these prereleases itself, with the run's own
`GITHUB_TOKEN` and `contents: write` in that job alone, which the owner agreed to on 2026-11-21; the rule that no one
tags or creates releases (`CLAUDE.md`) is for people and agents, and a `v<version>` release is still the owner's. A
`pkg-<commit>` is a prerelease and never the latest release, so it isn't taken for one. A run again for the same
commit replaces its files and removes any it no longer makes. A dispatch with `commit` set to a commit on `main`, such
as one from before this, builds that commit and publishes its prerelease the same way; one naming a commit `main`
doesn't hold fails. Nothing goes to npm.

A pull request that changes the workflow, its smoke, the binding's package or loader, EARS' manifest or build, a
crate's manifest or build script, the workspace's manifest, lockfile or Cargo configuration, the root package's tooling
or the toolchain runs everything but the tag's check, the draft and the prerelease, and keeps the packages and SBOMs as
the run's artifacts; so do a dispatch, on any branch, with no `commit`, and a run each Monday on main. A change to Rust
source alone is first built for every target by the push to `main` that merges it.

What an SBOM lists is what Cargo builds that target's binary from. LMDB appears as `lmdb-master-sys`, the crate that
compiles it, and the Rust standard library not at all; both are credited in the package's notices.

Suites the sections above don't name: `store/wait_tests.rs` (what a unit's owner may wait on answers while the unit
is open; `engine.md`, What waits on what), `engine/algorithms/tests.rs` (the graph algorithms against plain references
over random graphs, and Zachary's karate club against networkx 3.4.2's `pagerank`), `tests/rank_default.rs` (a rank
index at the default tolerance holds the top of a graph with hubs to exact PageRank), `tests/read_measurements.rs`
(the read measurements refuse a wrong answer of the right size), `crates/elmdb-cli/tests/cli.rs` (the `elmdb` command
run as a user runs it, on a database the library wrote), xtask's own tests of its checks, and
`scripts/test-callgrind.py` (the Callgrind reading the instruction-count gate rests on, run by the full tier).

## Maintenance memory paths

Forced-small spill budgets exercise value/text/vector single-index rebuilding and dump ordering. Selected rebuilds
must match independently maintained derived bytes; a late unique conflict must roll back every earlier write, and
corrupt shared entity sequences must not collapse distinct holders before validation. Vector journal tests cross
multiple batches and index groups. A streaming-only read fixture refuses collecting range scans during export and
checks creation order and consumer cancellation. External-sort tests check online run compaction, last-insert-wins
across levels, oversized rows and intermediate-merge failure cleanup. These are intermediate-storage assertions, not
an absolute heap or RSS cap for LMDB or hannoy. Dated large-fixture observations and disposable regression failures
are recorded in [maintenance memory evidence](../evidence/maintenance-memory-2026-10-27.md).

## Repeatable maintenance measurements

`cargo bench -p elmdb --bench maintenance` measures deterministic key encoding, selected value/text rebuilds,
export, indexed limit queries, and graph reads and rank-index changes. Criterion reports comparisons; timing is not a CI pass/fail budget.
`cargo test -p elmdb --release --test maintenance_heap -- --ignored --exact maintenance_heap_bounds --nocapture`
runs one isolated dhat test, asserting workload-specific heap allowances for export and selected value/text
rebuilds at 1k/10k entities, and how much a full rebuild, a full check, a selected vector rebuild, a graph read and an
open database's edge mirror grow per entity between two sizes. Linux CI runs this dedicated gate and a benchmark smoke run. Normal executables retain
their allocator.

**Timing.** A comparison is two runs on one host and toolchain, with comparable cache and load:

```sh
cargo bench -p elmdb --bench maintenance -- --save-baseline before
# after the change:
cargo bench -p elmdb --bench maintenance -- --baseline before
# every case built and run once, no baseline:
cargo bench -p elmdb --bench maintenance -- --test
```

Criterion takes 20 samples, a one-second warmup and a three-second window. Fixture creation, the open and the first
derivation are outside the timing; a selected rebuild replaces the same contents again, so it is steady-state
maintenance, not a first build or a recovery. Syncs are off, an export drops its loads without writing a dump, and an
indexed query answers at most 50 ids. The fixture holds eight 96-byte indexed tags per entity and 16 distinct words per
text document, at 1k entities, or at the counts `ELMDB_BENCH_ROWS` lists (`ELMDB_BENCH_ROWS=1000,10000` to see how a
cost grows with the data), and key encoding uses 16, 128 and 1,024-byte strings. Report input sizes,
hardware, toolchain, commit and load with a result, and keep `target/criterion` outside the worktree when comparing
commits. Unchanged code has varied substantially between runs here, so a difference is checked against that variation
before it is acted on. `scripts/measure-recovery.mjs` stays the measure of RSS, populated replacement, disk and scratch,
which Criterion doesn't see.

**A Linux container from a Mac.** `scripts/linux.py` runs a command over a copy of the checkout in `rust:1-bookworm`,
with two CPUs and 6 GiB. Its builds stay in a Docker volume labelled with the checkout's path, so a second run builds
only what changed; the toolchain, Cargo's crates and installed tools are in volumes every checkout shares. A volume whose
checkout is gone is removed at the start of the next run, and a run refuses when Docker has less than 8 GB free. A
container started by hand with `docker run` and a named volume leaves that volume behind for good, which is why the
script is the way in.

**Instruction counts.** `benches/instructions.rs` counts the instructions of the same operations under Valgrind's
Callgrind, through [gungraun](https://github.com/gungraun/gungraun) (the renamed iai-callgrind): each run once, its
setup, fixture and answer check outside the count, the maintenance ones at 1k entities and the reads over the same
10k messages. A count doesn't move with the machine's load, so one run before a change and one after compare, and it
doesn't move with the machine either: the benchmark allocates through a counter that only moves forward, since glibc's
`malloc` costs what the heap's shape makes it and that follows the CPU. So a count here leaves out what an allocator
costs, and an allocation shows at its few fixed instructions; real memory and time are the heap tests' and Criterion's.
The scripts that run it link it without RELRO (`linked_for_valgrind`, `scripts/callgrind.py`): with it the binary has two writable segments, which
are mapped as one where the first ends on a page boundary, and Valgrind 3.22 then reads none of the binary's symbols
and counts nothing in any case. Which binary that happens to follows its size, not what changed in it.
Each setup also lets go of the read it leaves cached, whose 100 ms would otherwise make a count follow how long the setup
took. The `instruction determinism` workflow (`gh workflow run instruction-determinism.yml`), dispatched after a change of
that allocator, the toolchain, Valgrind or the runner image, runs the benchmark on eight runners and fails when they
disagree. Text work is the exception: the tokenizer, charabia, looks words up in a hash map seeded randomly per process, so
`text_rebuild` moves by a small fraction of a percent between runs of one commit
(`../evidence/instruction-counts.md`). `rank_drain` is entered at `build_rank`, on the index's thread, since the benchmark's
own thread does none of a drain's work, so it holds the drains' commits and not the benchmark's. The fixture's build runs there too
and is counted with it; `rank_build` counts that alone, and the drain is one less the other. Valgrind runs on Linux; elsewhere the benchmark says so and exits. From a Mac it
runs in a Linux container, with Valgrind and the runner at the dependency's version installed:

```sh
python3 scripts/linux.py --apt valgrind --unconfined -- sh -c '
  cargo install --locked gungraun-runner --version 0.20.0 && cargo bench -p elmdb --bench instructions'
```

The runner turns off address randomization for each count, a call Docker's default seccomp profile refuses, hence
`--unconfined`. A run compares itself with the one before it in `target/gungraun`;
`-- --save-baseline=<name>` and `-- --baseline=<name>` keep and compare named ones. On every pull request ready for
review CI's `instructions` job runs `scripts/instruction-counts.py`: the base it merges into, then the change against it, each
operation's count and change written to the job's summary. A count is reported and never fails the job, until the
counts' movement across toolchain updates is known.

**Heap.** The heap gate's one ignored test owns a dhat allocator in its own executable, builds each fixture before
profiling and measures only the operation under test. Its allowances are 24 MiB for an export (with an
8 KiB relation payload per entity), 16 MiB for a value rebuild and 32 MiB for a text rebuild, each case printing its
peak: regression allowances for those inputs, not memory limits. Full derivation and a selected vector rebuild keep something per entity
by design, so they are held to growth instead: between 6,000 and 12,000 entities of 250-byte values (each entity's
entries about 2.4 KB, past every sorter's 8 MiB at both sizes), a full rebuild or check may grow 1,024 bytes an entity,
its inventory measuring about 300; between 1,000 and 2,000 vectors of 256 dimensions, a vector rebuild may grow 768,
measuring about 320 to 350, where one decoded vector is 1 KB. They leave out what was live before profiling, native allocations,
LMDB's mappings and RSS. Timing and heap profiling run apart, allocation backtraces distorting CPU time. Criterion 0.8.2
and dhat 0.3.3 are development dependencies only, Criterion without default features, and dhat's allocator is linked
only into that test binary and the `read-allocations` example.

**A CPU profile**, before optimizing a maintenance path:

```sh
cargo build -p elmdb --release --example profile-maintenance
target/release/examples/profile-maintenance 10000 30   # prints PROFILE_READY and its PID once the fixture is built
sample PID 10 1 -file /private/tmp/elmdb-text-rebuild.sample.txt   # macOS, while the rebuilds run
```

Thirty selected text rebuilds of one 10k fixture, with no allocator or sampling loop of its own. Sampling slows it, so
it chooses the next experiment rather than timing one.

**A profile that names Rust functions**, with samply, which records a process it starts without sudo on macOS and on
Linux, and the `profiling` profile, the release build with line tables:

```sh
cargo build -p elmdb --profile profiling --example profile-reads
samply record --save-only --unstable-presymbolicate -o reads.json.gz -- target/profiling/examples/profile-reads page 20000
samply load reads.json.gz   # the Firefox Profiler, in a browser
```

`profile-rank-drain [DOCUMENTS] [CHANGES]` links and unlinks one edge of the rank index's benchmark graph, each change
drained on the database's own thread (`elmdb-index` in a sample), which is where a drain's cost splits between reading
the graph, pushing and writing back. `profile-reads` repeats one of the read benchmark's reads (`field`, `page`, `page_projected`, `all_rows`) after its
fixture is built; `--unstable-presymbolicate` writes the symbols beside the profile, so it can be read without the
binary. `read-allocations` counts each read's allocations with dhat. Readings: `docs/evidence/read-allocation-codec.md`.
`search-cost [NOTES [TIMES]]` prints what a search's best ten, its count and all its ids cost, for a word every note
holds and one a twelfth hold, over 200,000 notes unless told otherwise; with TIMES it reads the first that many times
and prints nothing, for a sampler.
`profile-order FIELD [NOTES [ITERATIONS [DIR]]]` reads every note in the order of `name`, a string no other note
holds, or of `n`, a number, over a million notes as `against-sqlite.mjs` loads them unless told otherwise; it checks
the answer against a sort, then repeats the read, printing each one's milliseconds, and given DIR it loads the notes
there once and reads them again on later runs.

**The gates shown failing.** `scripts/check-maintenance-verification.py --output <new directory>` archives the source
with current changes into a disposable directory, restores the export and value collectors that held whole collections,
buffers text memberships, and slows the timed key encoding by a millisecond: each heap mutation must fail its
assertion and the slowdown must be reported as a regression. Run it serially, in a full history, after
`cargo bench -p elmdb --bench maintenance -- --save-baseline remediation-20261027`, the name it compares with; it reuses `target`, so rebuild afterwards. The
evidence is [measurement tooling evidence](../evidence/maintenance-verification-2026-10-27.md).

## Comparing two revisions

```sh
cargo xtask compare main --runs 2 -- cargo bench -p elmdb --bench maintenance -- 'graph/rankIndexChange/1e-6'
cargo xtask compare main -- cargo run --release -p elmdb --example rank-write-stall -- --edges
cargo xtask compare main -- cargo run --release -p elmdb --example search-cost
```

One command on two revisions, in turn and each run in the other order, each in a worktree under `target/compare/` that stays
between runs so its builds stay warm. The revisions are resolved once, from the checkout, and printed as commits. It prints
each reading on each side, Criterion's medians and any `key=value` a command prints, a run that didn't print one as `-`, beside
the load average as each run ended, and marks a load past the machine's core count. A first run includes its side's build, so
the second is usually the one to read. Alternating is what keeps a spike or a drift in load from reading as a change. It clears
`CARGO_TARGET_DIR` and `RUSTUP_TOOLCHAIN` for the command, which other variables such as `ELMDB_BENCH_ROWS` pass through. It
reports and decides nothing: it fails when the command does, after printing what it read, or when a side prints no reading. A
count that doesn't move with the load is `benches/instructions.rs`'s.

## Against SQLite

```sh
npm run build
node crates/elmdb-node/bench/against-sqlite.mjs --json > report.json   # a million notes; --notes N for fewer
```

One workload on elmdb, through the binding, and on SQLite, through Node's built-in `node:sqlite` with FTS5 and WAL:
notes of a title, a name, a number and a status, the title in a text index and the other three in value indexes, the
name a string no other note holds and the status one of two, loaded in units of 5,000 with neither engine syncing. It
reads what the road to 1.0 tracks per release (`../roadmap.md`): bytes per note as loaded and compacted; a create's
commit at a twentieth of the notes and at all of them, for a note of three terms and a message of thirty, as a median
of wall time and as the process's CPU per commit; the best ten and the count for a word every note holds and one a
twelfth hold, ten of the first word's matches past a cursor near the end of them, and whether it has a match; a
misspelled word; the ten lowest and the ten highest of an indexed number, the ten lowest of the half of the notes a
status keeps, the count of the last 500 of it, a page of fifty near the end of creation order and one near the
end of the number's order, and every note in the number's order; of the names' order, its first ten, a page of fifty
near the end of the loaded notes', the count by a range of the loaded notes' last (200 at a million notes), and every
note in it; a unit that gives each of a thousand notes (a twentieth of them, when fewer) a name
elsewhere in the order, and one that gives each the other status, neither stamping the notes as changed, which
SQLite's table has no column for; a check, a rebuild and a compaction. For elmdb alone it also reads how many
entities each of those plans visited (`visits`, `explain`), which is a count and so the same on any machine, and the
bytes of each value index in every key family it is filed in (`stats()`).

Each engine answers its reads before they are timed, and the run fails when the two answered differently. A search's
best ten are compared as ids for a word ten notes of one length hold from once to ten times, which any ranking
orders alike, as is a page of them past the third; the other searches' matches tie, and are compared as counts. A
page of a search is elmdb's `after`. SQLite's is read two ways, FTS5 having no key to seek a rank by: past an
`OFFSET`, the common idiom, and past the rank and rowid of the cursor, which a caller keeps from the page before and
which, as elmdb's does, scores every match and keeps ten; the second is held to the first's answers. Those ten notes'
numbers are past every other note's, so they are the ten highest, and the last 500 are counted below them. A Node
whose SQLite is built without FTS5 (23.11 is) leaves SQLite's searches out and says so in `host.sqliteText`;
`--require-text` fails the run there instead. The databases are made under `--dir`, the system's temporary directory
unless given, and removed; a million notes need about 4 GB there.

Without `--json` it prints a reading a line as `name=value`, which `cargo xtask compare` reads. The times are readings
of one machine under its load, which the report records before and after: compare two reports from one host, and take
a reading for a release on a quiet one. CI and `cargo xtask pre-push` run it at 2,000 notes, which shows that it runs
and that the engines agree, and is no reading; CI's Node 24 job runs it with `--require-text`, since its Node 23
job compares no search. The readings: `../evidence/million-notes.md`.

## Read allocation and codec reports

The existing four-workload read fixture is shared by Criterion, the Rust allocation executable and
native CPU sampling (`docs/evidence/read-allocation-codec.md`). Each workload checks all returned
values before measuring: rows, order, projected fields, nested objects, bytes, and missing/null values.
The Node benchmark imports the same deterministic rows as Rust and checks its answers independently.
Earlier Node benchmark seeding used create(), which added timestamps absent from the Rust import fixture;
fixture version 2 imports rows without those timestamps and encodes integral scores as integers in both
implementations. Both reports include answer SHA-256 values; validation requires byte-identical answers
for each workload. Historical measurements and fixture versions must not be compared without accounting
for those differences.
These are engine/binding measurements, not end-to-end application action timings.

`cargo run -p elmdb --profile profiling --example read-allocations -- --json` emits schema version 1
JSON with each workload's answer size/checksum, iteration denominator, total allocations, allocated bytes and
peak heap. It reports whether debug assertions are enabled. Fixture creation and warmup precede dhat;
preexisting/native allocations, mappings and RSS are outside that measurement. Keep CPU timing apart
from dhat instrumentation. Normalize totals by the recorded iterations rather than truncated text ratios.

After building the binding, `node crates/elmdb-node/bench/reads.mjs --json` emits raw read and decode
nanosecond samples, answer sizes/checksums, source commit/dirty state, actual loaded binary checksum,
runtime and host information. The fixture version and cache/measurement policy travel with the samples.
Use balanced separate baseline/candidate trials on one host; do not combine unlike manifests. Source
identity plus binary checksum identifies the inputs, but does not independently prove how an arbitrary
binary was built: establish that with a fresh build from the recorded source. A copied source tree
without `.git` can supply `ELMDB_PROFILE_SOURCE_COMMIT` (full SHA) and `ELMDB_PROFILE_SOURCE_DIRTY`
(`true` or `false`); the report labels this as caller-provided provenance rather than Git verification.

`--runs 2` is a bounded execution/format smoke check, not performance evidence. Linux CI runs that
smoke, validates both JSON reports and their equivalence with `scripts/check-read-profile.py`, runs
`scripts/test-read-profile.py`'s malformed/mismatched-report cases, exercises Criterion's reads
once with `--test`, and preserves the reports. Its allocation smoke uses the development profile, marked
in its output, to avoid a second production-profile build. No timing or allocation threshold is inferred
from these smoke reports; comparable production-profile runs remain necessary for optimization claims.

## Idle snapshot release

`store::retention_tests` keeps a read-once child alive without more database calls, then verifies that
fixed-size overwrites reuse pages. It also holds an active snapshot across expiration and a concurrent
commit, verifies a late completion cannot repopulate a cleared cache, holds an uncommitted unit across
expiration, and closes/reopens with cached snapshots. Expiration waits inspect only the private cache,
not a new database read that could hide a missing background release. Nextest bounds these tests at
20 seconds, including the cache worker's tests. Hot reads must actually take the cached transaction,
and both explicit close and Drop must release the worker's shared state. These tests distinguish
useful caching and resource cleanup from merely returning correct database answers.
`scripts/check-idle-reader-mutation.py` runs the idle-child regression on a disposable copy
whose expiry operation renews entries indefinitely; the expected retained-snapshot assertion must fire. Its `--case reuse`, `--case close` and `--case drop`
variants prove the hot-cache and worker-cleanup assertions fire too.
Manual release measurements and their controls are in [the evidence](../evidence/idle-snapshot-retention.md).
