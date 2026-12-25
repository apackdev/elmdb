# EARS in elmdb's repository

Status: done, 2026-11-20: every phase merged. Planned 2026-11-14, revised 2026-11-15
and its list of what changed read again on 2026-11-16. It went through six drafts: five independent reads, each
against both repositories, changed the five before it (What the reviews changed, at the end). The rest of this
document is the plan as it stood before the move; how EARS works now is `../../architecture/ears.md`, and the
boundary with apack `../../architecture/design.md`.

- **Phase 0 is done in apack**, each step merged into apack's `develop`: #579 moved the pin to this repository's
  `main`, #580 cut the ties, #582 typed the builders, the schema, the error table and the port from `elmdb/protocol`,
  #581 wrote EARS' own specs beside it, #584 made packs and generated code import through the SDK, and #585 fixed the
  end-to-end harness, which the gate needed. A backup taken by elmdb `4f134df` was restored by `eb6c6dd` with
  `check()` clean (2,000 entities, 500 relations, 2026-11-20). The rebuild's evidence is apack's `91c92659c1`: a copy
  of a development database the old pin wrote had 854 derived keys differing in the new pin's `check()`, and none
  after `rebuild()`.
- **Phase 1 is merged as elmdb#207**: `packages/apack-ears` split at apack's `92b4a7e387` into `ad7bd9d7`, merged
  under `packages/ears` by a merge commit. The EARS job took 3 min 51 s on Linux, 5 min 43 s on macOS and 6 min 50 s
  on Windows (2026-11-20), and added no wall time to the pull request.
- **Phase 2 is merged in apack as #586**, into its `develop` at `375e00a563`: the pin names this repository's
  `2bebc9d` (#207's merge), apack's packages depend on the linked `@elmdb/ears`, and `packages/apack-ears` and what
  "Goes from apack" lists are deleted. `git log 92b4a7e387..<the deletion's parent> -- packages/apack-ears` in apack
  is empty. The packaged app's native smoke test opens a database and answers a query through the EARS it ships, and
  apack's strict chain (unit, integration, native, acceptance and end-to-end) passed on the branch. On a scratch copy
  of the app packaged from `develop` at `375e00a563` with EARS' `msgpackr` removed, the smoke test fails on EARS'
  probe (`Cannot find package 'msgpackr'`) while the binding's passes; on the app as built, both pass (2026-11-21).
  apack's whole gate, `npm run chain` (native and end-to-end included; the chain has no `--e2e` flag, which phase 0's
  done-when named), passed on `develop` at `375e00a563`, 32 steps in 3,890 s on a 10-core M1 Pro (2026-11-21), as did
  its strict chain on GitHub.
- **Phase 3 is done**: the documents name `@elmdb/ears`, and this plan is archived.

EARS, the entity-attribute-relation system, is the fluent TypeScript API over an elmdb database: what a program
holds (`createEarsEngine({ database })`), its query and write builders, which compile to plans and batches, its
watches, and its typed facades. It is apack's `@apackdev/ears` today: `packages/apack-ears` in `apackdev/apack`,
3,873 lines under `src/` and 4,521 under `tests/` in 20 spec files (`wc -l` and `grep -c '\.spec\.ts$'` over
`git ls-files` at apack's `3d5f18867a`). This plan moves all of it here, as a package of its own beside the binding,
and says what apack keeps.

In this document "the engine" is the Rust crate, as everywhere in this repository. apack calls EARS an engine too
(`createEarsEngine`); that name is one of the decisions left for after the move.

`../../architecture/design.md` (The boundary with apack) decided the opposite in `badd720` (2026-10-24), and named
what would reverse it: "If the builders settle and another program wants them, they move into elmdb then." Neither
condition is met. The move was decided by the repositories' owner on 2026-11-14 for the reasons below; this plan
counts what it costs rather than re-deciding it, and that section of `design.md` is rewritten in phase 3.

## Why move it

- **The builders are the only way anyone uses elmdb from JavaScript.** The binding takes msgpack plans and batches,
  which nobody writes by hand. A database whose usable API lives in its one user's repository has none of its own:
  the README can't show a query, and a second program can't start.
- **EARS' specs are the widest test of the engine from outside, and this repository's CI doesn't run them**: the
  black-box specs, a reference model driven by random workloads with a watch on every read it checks, and the watch
  contract, 16 spec files under `tests/engine/`. They run in apack, in a macOS job, after an engine change has merged
  here and apack's pin has moved to it. The pin moved 85 times between 2026-10-25 and 2026-11-06 and not since
  (`git log --no-merges --since=2026-10-25 -- vendor/elmdb.rev` in apack). apack's CI runs commit `4b67670`, 252
  commits behind `bf4b21b` (`git rev-list --count --no-merges 4b67670..bf4b21b`), and since the pin the binding's
  names changed under it: `6616fd3` (2026-11-12) made `write` answer a promise, which EARS reads at once, and the
  changes of 2026-11-15 made the plain name the blocking one: `write` blocks again, as at the pin, `readSync` becomes
  `read`, and the promise forms are `…Async` (`../../architecture/design.md`, principle 9 and Conventions). EARS calls
  `readSync`, which no longer exists, so EARS as it stands does not run on this repository's `main`, and nothing here
  says so.
- **A protocol change and the builder that uses it become one pull request**, tested together before either merges.

Typing EARS' builders from the binding's generated types is not a reason to move: it can be done where EARS is now,
and is phase 0.

## What it costs

Counted over the 68 commits, merges aside, that touched `packages/apack-ears/src` between 2026-10-25 and 2026-11-06
(`git log --no-merges --since=2026-10-25 -- packages/apack-ears/src` in apack at `3d5f18867a`, each commit's files
read; "other apack code" is any file outside the package that is not a document, a changeset or the lockfile):

| The commit also | Commits | Today | After the move |
|---|---|---|---|
| moved the elmdb pin and touched other apack code | 26 | two repositories | two repositories |
| moved the elmdb pin only | 5 | two repositories | one |
| touched other apack code only | 25 | one | two repositories |
| neither | 12 | one | one |

31 of 68 changes crossed repositories; 51 would have. **On the only data there is, the move makes a change that
crosses repositories more common, not less.** That data is twelve days of building EARS onto elmdb, when every
change touched everything, and EARS' source has not changed since; it is also `design.md`'s own reason for the
boundary it drew, that the builders change with apack's vocabulary. What the move buys for that cost is which half
of a change is whole: today an engine change merges here untested by the API that uses it; afterwards the engine and
its API merge together, tested on three platforms, and apack's half is the SDK and host code that uses them.

The other costs:

- **The typed contract is split.** EARS' `entities.ts`, `runtime.ts` and `typed.ts` are change-controlled with the
  SDK's types and apack's codegen (apack's `TYPED-EARS.md`). The checks that caught what compiling missed, a
  language service asked for completions over two built packs (`facade-typing.integration.spec.ts`), need apack's
  codegen and stay there. A change to those three files here meets them only when apack's pin moves.
- **Code the mutation gate doesn't read.** `mutants-pass` mutates Rust. Nothing proves EARS' specs catch the
  mutants nobody thought of.
- **A second toolchain here**: `tsc`, vitest, fast-check, api-extractor, and a second TypeScript at EARS' floor
  (5.7) for the check that a consumer compiles. apack's build of the package is more than `tsc`
  (`scripts/build-package.ts`: a staged emit, the declarations' import extensions rewritten, every export target
  checked); those steps import apack's host and are written again here.
- **Every EARS change waits on this repository's three required checks**, a TypeScript-only one included.
- **Trying a TypeScript-only EARS change against apack needs an elmdb checkout with a built binding and a built
  `dist`.** Today it needs neither rebuilt.

## The alternatives, and why not

- **Type EARS from `protocol/` where it is, and stop.** Gets the compiler's checks, and leaves the reasons above
  unanswered. It is phase 0, worth having either way.
- **A job here that runs apack's EARS suite against the pull request's binding.** A pull request that changes the
  protocol fails it until apack's EARS follows, which can't merge until the pull request does: the job could only
  ever be advisory, and this repository's CI would read another repository's head.
- **Move the port, the codec and the compilers; leave the typed contract in apack.** `runtime.ts` is the builders'
  interface: it would split each builder from its type across two repositories.
- **A subpath of the binding's package (`elmdb/ears`).** A mismatched pair becomes impossible by construction, but
  the binding stops being napi-rs's generated CommonJS loader with no dependency, in a crate's directory; an exact
  peer range (below) gets the same guarantee at publication.

## What moves, what stays, what goes

**Moves, whole**: `packages/apack-ears`: `src/`, `tests/`, `bench/` (whose readings are already here, in
`../../evidence/phase-9.md` and `../../evidence/next-phase-3.md`), `etc/` (the API reports) and its `CLAUDE.md`, as
`../../architecture/ears.md`. It imports no apack package. What ties it to apack is cut in phase 0:

- `query.ts`: the unindexed-walk warning says "Declare it in the … entry of apack.json". The message names the type
  and the field; apack's `warn` adds where a pack declares an index.
- `calls.ts`: `ENGINE_FRAME` finds EARS' own stack frames by the path `apack-ears` or `@apackdev/ears`, and
  `shortened` cuts paths at `/packages/` and `/packs/`. Both become what its creator passes, with defaults that
  name no program.
- `vitest.config.ts`: two setup files from `packages/apack-testing`, one of which loads apack's SDK, and vitest's
  own deadlines switched off.
- Comments and exported prose naming packs, manifests, codegen and `#generated/ears`.

**Written here, not moved** (they prove EARS' types and published form through apack's packs today; each is written
again over a schema of two made-up types, and apack keeps its own, which test its codegen): the type assertions of
default-setup's `typed-query-builder.spec.ts` and `branded-entity-id.spec.ts`; a completion check through the
language service, as `facade-typing` makes over built packs; the EARS halves of `published-exports`,
`published-sdk-types` and `published-sdk-any` (the packed package, with `elmdb` installed beside it, compiles for a
consumer with no Node types, on TypeScript 5.7 and the current one); and the rule apack's import guard holds inside
EARS' source (`ELMDB_RULES`' second entry), reworded as below.

**Stays in apack**: the bound database and the operations over it (`@apackdev/sdk/ears`), the SDK's `EARS`
namespace with its entity names, codegen, the schema assembled from pack manifests, the Database console, backup,
and their specs. The pack rule that a pack loads no database (`elmdb-imports`) stays, with the new names.

**Changes in apack**:

- `tests/acceptance/packaged-authoring/test-packaged-authoring-author.sh` packs `vendor/elmdb/packages/ears` where
  it packs `apack-ears/publish` now.
- `electron-builder.mjs` excludes the linked package's `src`, `tests`, `bench` and `etc`, as it excludes the
  binding's crate source now.
- The SDK declares `elmdb` as a peer, since its `/testing` entry opens databases and its declarations will name the
  binding's types through EARS' (below).

**Goes from apack** once nothing there builds EARS: its row in the import guard's package table, and `ELMDB_RULES`'
second entry with its fixtures; `SOURCE_PACKAGES`, `PUBLISHED_TREES`, `BUILD_UNITS`, and `INLINED_SOURCE_DIRS`,
which derives a directory from an `@apackdev/` name; its place in the changesets fixed group and the TypeScript
floor's list; `typecheck:ears`, its API reports' check, its vitest project, its unit-suite size, its timeout
exemption, its bench's typecheck leg; the API's `--watch ../apack-ears/src`; the EARS halves of `publish-checks`;
`apack init`'s scaffolded dependency, `shared-ears.ts`'s check for it, and the pack build's refusal of a pack that
can't resolve it (`phase-cache.ts`, `tool-identity.ts`, `checkout-packages.ts`).

## Decisions

**The package is `@elmdb/ears`, in `packages/ears`.** The name people say is EARS. The npm name `ears` is someone
else's (`ears@0.3.1`, an HTTP messaging framework; `npm view`, 2026-11-14), so a local package of that name could
never be published, and until then one mistyped install fetches a stranger's code into an app that runs packs
in-process. `@elmdb/ears`, `elmdb-ears` and `elmdb` answered 404 (same reading); a name being unregistered is not a
name being held, and registering the scope is the owner's, before anything is published. `elmdb-ears` is the name
if it can't be had. It is not under `crates/`, which holds crates; `design.md`'s Packages table, whose rule is one
product name with the host language as the suffix, gains a row and a sentence for a package that is no binding.

```
crates/elmdb, crates/elmdb-node (npm `elmdb`), crates/elmdb-cli, xtask
packages/ears/            npm `@elmdb/ears`, private, 0.0.0, as the binding is
  src/  tests/  bench/  etc/  scripts/dist-current.mjs  package.json  tsconfig*.json  vitest.config.ts
package.json              private; workspaces: crates/elmdb-node, packages/ears; all tooling
```

From the root: `npm ci`, `npm run build` (the binding, then EARS' `dist`), `npm run typecheck`, `npm test` (the
binding's `node --test`, then EARS' vitest), which `cargo xtask pre-push` already runs; `pre-push` also runs `npm ci`
when the lockfile is newer than `node_modules`, since a moved dependency would otherwise test the old one.
`.gitignore` gains `packages/ears/dist/`. Nothing is published: this repository's rule stands, and publishing
`elmdb` and `@elmdb/ears` together is a decision of its own, which apack's SDK already waits on (its published
manifest names `elmdb@0.0.0`, which the registry doesn't hold).

**CI gets an EARS job of its own** rather than EARS joining the binding job. The binding job's Node is 23, which
vitest 4.1.12 doesn't support (`^20 || ^22 || >=24`), and moving it would move the read and SQLite benchmarks in the
same step, which were read on 23. The EARS job builds the binding and `dist`, then runs typecheck, specs, the
consumer compile and the API report check, on Node 24, in the fast tier's three platforms (on Windows by cargo, as
the binding is built there, then `tsc`). It does not run under Electron or on each Node the platform job reads, nor
in the full tier's musl container: EARS has no native code, and a platform difference reaches it only through the
binding, which those jobs already run. The change filter, which reads any `.md` as a document in `ci.yml`,
`full.yml` and `mutants.yml`, stops reading `packages/ears/etc/*.api.md` as one in all three. An npm workspace at
the root leaves apack's link to `crates/elmdb-node` as it is, the generated-files check and the committed loader's
diff check name their paths and are unaffected.

**`elmdb` is EARS' peer, at exactly the version it was built with.** One process holds one binding (`design.md`,
principle 5), and a peer is installed once, beside its dependents, where a dependency may be installed twice. EARS'
`elmdb` and the app's then resolve to one file: from EARS' real path in a checkout, `elmdb` is the workspace's link
to `crates/elmdb-node`, the same file apack's `node_modules/elmdb` links to. That holds only after `npm ci` has run
in the checkout with the workspace in place, which apack's link checks (below). While both are `0.0.0` the range is
`0.0.0`; at publication both take one version and the range stays exact, so no mismatched pair installs.
`msgpackr` is EARS' one dependency; its manifest holds no tooling. npm records a linked package's manifest in
the consumer's lockfile (apack's `vendor/apack-terminal/view` is recorded so), so EARS' `msgpackr` and its peer
appear in apack's `package-lock.json`, and a pin move that changes EARS' manifest changes apack's lockfile with it.

**Two entries, as now, one renamed.** `@elmdb/ears` is the builders and their types: it loads no native code and no
Node module, so a browser bundle can hold its constants and helpers, as apack's frontends do. `@elmdb/ears/database`
is today's `/lmdb` (which opens an elmdb database, not an LMDB one): `openDatabase`, `createTemporaryDatabases` and
`DATABASE_FORMAT`. **The root entry imports types from `elmdb`'s generated protocol, and nothing else of it.** That
is what typing the builders means, and it puts `import type … from 'elmdb/protocol/…'` into EARS' declarations, so
a consumer compiling against them has `elmdb` installed, which a peer guarantees. The rule it replaces said the root
entry imports nothing of `elmdb`; the rule that holds is that it imports no value of it and no Node module, and its
declarations name no `Buffer`. Type imports erase, so a frontend bundle is unchanged.

**The port stays structural, and is checked member by member.** `EarsDatabase` remains EARS' own statement of what
it needs, in `Uint8Array`s, which a spec can wrap with an object of its own; `schema`, `setSchema`, `stats` and
`SchemaChange` take the generated types where they are wider now. Assignment alone checks too little: any return
type is assignable to `void`, so a member turning from synchronous to a promise compiles (`backup` did, in
`6616fd3`). `src/database/port.test-d.ts` asserts for each member that its return type is exactly the binding's,
`Buffer` read as `Uint8Array`, and `openDatabase` returns the binding's `Database` with no `as`.

**The builders are typed at their literals, and the casts are counted.** `write.ts` builds an op without its `id`
and spreads one in; `query.ts` adds `depth` by a computed key and passes search options through as a record. Each is
restructured so that an op or a step is a literal of the generated type, and none is made with `as`. A required
field renamed in Rust then fails the build at every site; an optional field renamed is caught where it is written as
a literal and not where it is spread, which is why the spreads go.

**Every export keeps its name and meaning through the move.** Nothing is renamed, so the moved specs are the proof
that nothing changed, and apack's change is the package's name, which 173 files outside the package name today
(`git grep -l '@apackdev/ears'` at `3d5f18867a`, documents and the lockfile aside).

**A pack names only apack's SDK.** Today a pack depends on `@apackdev/ears` by name: `apack init` scaffolds it, the
generated `#generated/ears` and `#generated/services` import it, and default-setup imports it in four source files.
The SDK exports what those use. Generated code takes `EntityId`, `AttrKind` and the rest from the `EARS` namespace
the SDK already exports, which aliases the same types; `@apackdev/sdk/ears`, which generated code already imports,
gains `defineEars`, `EarsSchema`, `UntypedSchema`, `ShapeOf`, `ShortCode`, `BaseEntity`, `QueryBuilder`,
`WriteBuilder`, `RelationRow`, `RelationMatch`, `RelationStats`, `QueryExplanation` and `RESERVED_ATTRIBUTES`. A
pack then has one dependency whose version the app decides. Whether EARS can then leave apack's shared-instance list
is not shown (Unproven).

**apack consumes it as it consumes the binding**: `"@elmdb/ears": "file:../../vendor/elmdb/packages/ears"`, through
the same link and the one pin. It consumes `dist`; the `@apackdev/source` condition is apack's and goes. A `dist`
is a build output in a checkout whose branch changes, so **this repository owns the check that it is current**:
`packages/ears/scripts/dist-current.mjs` writes a stamp after a build succeeds (the tree id of `packages/ears` at
`HEAD`, whether `git status -- packages/ears` was clean, and the TypeScript version), and answers whether the stamp
matches the checkout now. apack's link script calls it and builds `dist` when it doesn't match, and checks that the
checkout's `node_modules/elmdb` is the workspace's link. One script in one repository, so the two can't disagree.

**The pin names a tested pair in CI, not locally.** apack's CI checks out the pinned commit. A developer's link
points at their checkout, on whatever branch is there, held only to having the pin in its history: on 2026-11-14
apack's link pointed 123 commits past the pin (`git -C vendor/elmdb rev-list --count 4b67670..HEAD` in apack), at a
binding built before `6616fd3`. That stays as it is, with the warning the link already gives when the checkout
differs from the pin, widened to `packages/ears`.

**History comes with it.** `git subtree split -P packages/apack-ears` makes the package's history its own, which
rewrites the commits and drops the empty merges (the package's log holds 225 commits, merges included, 213
without: `git log [--no-merges] --oneline -- packages/apack-ears`; the split's count will differ), and it is merged
here by a merge commit, never squashed, so `git blame` survives. Both repositories are public (`gh repo view`,
2026-11-14), so nothing is published that wasn't. The commits keep their messages; an `#N` in one will link to this
repository's issue of that number, which is wrong and left. The package's licence goes from MIT to this
repository's `MIT OR Apache-2.0`, which is its one author's to do.

## What it unlocks

From phase 2, held by CI: every pull request here runs EARS' specs and model harness on Linux, Apple silicon and
Windows before it merges (they have only ever run in CI on macOS). No plan step exists without a builder, and no
builder waits on a pin. The benchmarks sit beside the records that cite them. The README opens a database and runs
a query.

From phase 0, held by the compiler, and had without the move: an op or a step is a literal of a generated type, so a
required field renamed in Rust fails every builder that writes it; `toElmdbSchema` returns the generated `Schema`;
the error table is checked against the generated `ErrorCode`, so a new refusal is mapped or listed as passed
through; the port's members are held to the binding's, return type by return type.

Not had, and not promised: a read's answers have no generated type. The engine writes each of its 19 kinds by hand
(`grep -o 'w.kind("[a-z_]*")' crates/elmdb/src/engine/reads.rs | sort -u`, at `bf4b21b`). Types for them are new work
in the engine. A write's answer (`results`, `changes`, `sequence`) is generated, as `Written`.

Opened by having both halves in one repository, each to be decided on a reading, none part of the move:

- **Logic in two languages** (`design.md`, principle 1). EARS reads whether an id exists before `write(id)` writes
  (a crossing per write, which `javascript-boundary.md` measured as the largest loop in a chat turn), checks
  relation kind and role names the batch checks again (`names.ts`), checks a short code's form, stamps `updatedAt`,
  and schedules watches.
- **Errors.** EARS renames three of the engine's codes (`UNKNOWN_TYPE`, `RESERVED_FIELD`, `RESERVED_TYPE`) and
  defines three of its own in TypeScript (`NO_VALUE`, `NO_SEARCH`, `NOT_EXPLAINABLE`), against this repository's
  rule that errors are `ErrorCode`s.
- **Names**: `createEarsEngine` and `EarsEngine`, where "engine" means the Rust crate.
- **Answers as Rust types**, generated like the rest.
- **`DATABASE_FORMAT` from the Rust constant**; the binding exports none today.
- **Mutation testing for TypeScript.**

## Phases

0. **In apack, before anything moves** (`apackdev/apack`; each step checked by apack's suites, and each worth having
   if the rest never follows).
   - **The pin moves to this repository's `main`.** Done (Status, at the top); what follows is what that move met,
     kept for the moves after it. Since `4f134df`, to `643ec60` (2026-11-20), the binding's declarations and protocol
     changed only in `waitForIndexBuilds` (the codes listed below; a unit open refused only while there is something
     to build; no wait for an index's string order that another elmdb's writes put off, which `indexStatus` answers as
     `ordered: false`) and by the schema's JSON Schema gaining an `$id` (`git diff 4f134df 643ec60 --
     crates/elmdb-node/index.d.ts crates/elmdb-node/protocol`), and the format only by a derived key, `d/xbr`,
     the place a build of an index has reached (#189): a database without one is built from its type's first entity,
     so no rebuild is owed. The pin moves again before the ties are cut, so that phase 0's other steps are made against
     the binding they will move beside. That is more than a rename. The one rename apack makes is `readSync`
     to `read`, in EARS' port and its call (`src/database.ts`) and in its benchmark; `write` stays as it is, blocking.
     The host's `backup` stays as it is too: it blocks at the pin and on `main` alike, and moving it to `backupAsync` is
     a decision of its own, with the rollback copy an import takes before it replaces a database in view (the host's
     `backup/index.ts`). apack calls neither the binding's `check` nor its `rebuild` today. What else changed between
     the pin and `main` at `2029f9c` (2026-11-16), read from the commits that touched the binding's declarations, its
     protocol or `docs/architecture` (`git log --first-parent 4b67670..<the new pin> -- crates/elmdb-node/index.d.ts
     crates/elmdb-node/protocol docs/architecture`, run again at the move):
     - a change set's `created` and `destroyed` mean something else for an id destroyed and made again, and
       `Changed.destroyed` lists each id once, which the SDK's projections read; `changedSince` answers incomplete to a
       reader from before a `reset`, a `replaceWith` or a `renameType`, which the projections meet after the host's
       import, since it replaces a database, and they branch on `complete`; a relation change carries `movedFrom`;
     - `bulkLoad` refuses a value outside the value spec, which EARS' bulk loads (`bulkLoadAttr`) pass to it; a write to
       an entity of a type the schema no longer declares is refused (`UNKNOWN_TYPE`), and so is a search of a text index
       still being built (`INDEX_BUILDING`);
     - text ranking was rebuilt, which moves hit order and scores, and strings the collation holds equal are ordered
       by their bytes (#138), which moves ties;
     - `PANICKED`, `RESTORE_PENDING`, `SYNC_BEHIND`, `MODE_MISMATCH`, `NO_LISTENER` and `DATABASE_MISMATCH` are new
       codes. apack meets neither of the last two: it calls no `readAsync`, and `DATABASE_MISMATCH` arises only in the
       Rust API. Its error table lists them as passed through;
     - `readAsync` answers what `read` would have answered at its call (#159), rejects a tracked read with
       `NO_LISTENER` while no `hearBuilderCommits` listener is registered, and tells that listener of a commit that
       wrote into a tracked one before it was filed; apack registers the listener (`engine.ts`) and calls no
       `readAsync`, so meets none of it;
     - an open whose data file's meta pages can't be read to check its record is refused with `IO`, and a sync that
       can't read its commit's meta page fails the waits on it with `IO` (#162); apack calls no `durable()`, so meets
       it only at an open, on a disk that fails;
     - the grouped mode keeps its last synced commit, holding a read transaction at it so that no writer reuses its
       pages, and writes that commit's meta page to a record beside the data file (`synced`), from which an open
       restores the commit after a power loss (#145); a sync that fails flushing the data or the record refuses every
       commit after it, and the next open restores the last synced commit; an open makes a restore it finds owed, a
       read-only open included, which then writes the data file, and is refused with `RESTORE_PENDING` where it can't,
       beside another process that has the database open after such a failure or where the data file can't be written.
       apack's read-only opens meet both: the reads of its `db` command and its `db runs`, made beside the running app,
       are refused after such a failure; made once the app has quit, they make a restore that is owed and so write the
       data file, as the backup of its `db` command and the settings read of its pack commands
       (`readSettingsOverrides`), made only while no app runs, do. A `durable` write waits for two syncs, the data's and
       the record's; and a database's directory holds `synced`, `synced.restored`, `open.lock` and `synced.lock` beside
       `data.mdb`;
     - what that read transaction keeps from reuse is bounded: a write past the bound waits for a sync, and is refused
       with `SYNC_BEHIND` once that sync has failed, and `waitForIndexBuilds` throws `SYNC_BEHIND` or `READERS_FULL`
       when the builder is held (#151), and since #182 `CLOSED` on a closed database, where it returned, and
       `DATA_REPLACED` while another process's replacement of every row is not adopted; since #198 `BUILDS_STOPPED`
       where a close at exit gave up and left builds, and `THREAD_REFUSED` where the system won't start the
       builder's thread. apack's `admin.waitForIndexBuilds()`
       passes it through and is called by specs alone, none after a close (read at apack's `master` on 2026-11-19),
       so the changeset of the pin's move names the two codes and nothing else changes;
     - a writable open in another mode than a live writer's is refused with `MODE_MISMATCH` (#156), which apack's specs
       that open a database with `syncs: false` beside a child process no longer meet: since apack's `618983142a`
       (2026-11-16) those children open with `syncs: false`, the parent's mode (`apack-ears`' `watch.spec.ts` and
       `writers-converge.spec.ts`, the SDK's `projections-converge.spec.ts`); each writable open holds `grouped.lock`, `ordered.lock` or
       `unsynced.lock` beside `data.mdb`; under `syncEachCommit` or `syncs: false`, a writable open syncs the record it
       reads, or writes one and syncs the directory where there is none, as apack's temporary databases do on their
       empty directories, and the first in its mode over an existing data file syncs that file too, as `apack-ears`'
       `model-based.spec.ts` does in each case it copies a database for; a backup into a directory removes the record a
       database there left, once the copy is published; and `replaceWith` opens its source as an open does, at its
       record's commit where a loss left one to restore;
     - an open after a restore reports it, `openReport.restored` with the sequence it opened at (null where a read-only
       open couldn't write it), and `openReport.notBorneOut`, until a caller calls `acknowledgeRestore()`, which apack
       doesn't yet, so nothing there shows a restore; the CLI says so on every command's error stream until `elmdb
       acknowledge-restore`; and a writable open that can't write that notice is refused with the failure that stopped
       it, `IO` where the filesystem refused the write (#157).
   - **apack's databases are rebuilt once on the new pin.** Format 1 was edited in place between the pin and `main`, in
     derived data (`../../architecture/format.md`, Versions): a value index's orders, ranges and pages (#95), a compound
     index's order under equalities (#96), a term's places in blocks with lengths by place (#93), a list before a
     compound index's last field (#98) and a value's places in blocks (#108), which an elmdb built after a change may
     misread rather than refuse; and the order of a value index's strings (#139), which the builder builds again
     wherever its marker isn't the builder's own, so it isn't misread. Each of apack's elmdb databases is rebuilt once
     (opened by the new pin, `rebuild()` of everything) or reset, on each machine that holds one, by a step run by hand
     at the move: nothing in a database says which elmdb wrote it, so no open can tell that the step is owed. From then
     on no older elmdb may open it, since it would misread what the new pin wrote. apack's `91c92659c1` showed the
     rebuild's effect on a copy of a development database the old pin wrote: 854 derived keys differed in the new
     pin's `check()`, and none after `rebuild()`. It made the rebuild at an open, marked by a checkpoint naming an elmdb
     revision, and `9a5a89ecec` dropped that mark the same day: a revision isn't the shape of the derived data, so a
     mark not bumped past an in-place change misreads, and one bumped needlessly rebuilds every database. The step
     stays one run by hand while only developers' databases exist.
   - **The ties above are cut.**
   - **The builders, the schema, the error table and the port are typed** as Decisions says, a write's answer decoded
     as `Written` and a unit's write's as `BatchResult`, and the import guard's rule inside EARS is reworded to allow
     type imports from `elmdb/protocol`.
   - **Packs and generated code import through the SDK.**
   - **The specs under "Written here, not moved" are written beside EARS.**

   Done when:
   - apack's gate with its end-to-end suite added, `npm run chain`, which holds it, passes on the new pin, with EARS using no
     setup file from another package;
   - a database the old pin wrote, rebuilt as above, has no derived key missing, extra or differing in the new pin's
     `check()`, and a copy of it not rebuilt is shown with some (shown in `91c92659c1`: 854, and none after);
   - a backup taken by the old pin is restored by the new one;
   - scratch copies of this repository fail apack's `typecheck:ears`, one each for a renamed required field of
     `Op`, `Step`, `Terminal` and `Schema`, a code added to `ErrorCode`, and a port member turned into a promise;
   - `git grep -n ' as ' -- packages/apack-ears/src/write.ts packages/apack-ears/src/query.ts` names no op or step;
   - the import guard passes;
   - no file under `packages/default-setup` or `tests/packs`, and no generated file, names `@apackdev/ears`;
   - `facade-typing.integration.spec.ts` passes, since its completions are what moving generated code onto the
     SDK's namespace could lose;
   - `test:packaged-authoring`, with the scaffold no longer adding EARS, installs and builds a pack.
1. **The package arrives here.** The split and merge, recording the apack commit it was taken at; the workspace; the
   two names; `dist-current.mjs`; the build; the CI job. Done when:
   - every moved spec passes in the EARS job on its three platforms;
   - three scratch copies each fail it (a refusal removed from the engine, a builder writing another op, a watch not
     run again), so the suite is shown able to fail here;
   - the API report differs from apack's at the recorded commit only by the package's name, the entry `/database`,
     and the `elmdb/protocol` import paths;
   - the benchmark and the watch stress run from this repository, and `../../architecture/ears.md` names their commands
     (the dated records in `../../evidence/` are left as they are).
2. **apack switches**, prepared against phase 1's branch so that it merges within the day. Its packages depend on
   the linked `@elmdb/ears`; the changes under "Changes in apack" are made; `packages/apack-ears` and the list under
   "Goes from apack" are deleted; the pin moves. Done when:
   - `git log <the recorded commit>..<the deletion's parent> -- packages/apack-ears` in apack is empty, or each
     commit it lists has been brought here;
   - apack's unit, integration and acceptance suites pass;
   - the packaged app's native smoke test (`build/prod/smoke-native.mjs`), which loads the binding alone today,
     also opens a database and answers a query through the EARS the packaged API loads, and fails on a scratch build
     with EARS' `msgpackr` left out.
3. **The documents.** `design.md`'s boundary, Packages and Vocabulary; `engine.md`, `testing.md` and
   `background.md` where they name apack's package; `CLAUDE.md`'s Layout and Checks; `README.md`, which opens a
   database and runs a query through EARS; `../../architecture/ears.md`, in this repository's vocabulary (a database,
   never a store); and this plan, to `docs/archive/roadmap/`, its entry in `docs/roadmap/README.md` moving to that
   file's list of archived directions. Done when `git grep '@apackdev/ears'` here finds it only under `archive/` and
   `evidence/`.

Phases 1 and 2 are one move in two repositories, and the openings listed above start after 2, each on
its own reading. From phase 1's merge until phase 2's, EARS is changed here only;
phase 2's first condition is what catches a change made in apack meanwhile.

This plan is in no milestone of `../../roadmap.md`, and is not ahead of one.

## Unproven

Settled by phase 1 (elmdb#207, 2026-11-20):

- **Every moved spec passes on Linux, macOS and Windows**, under vitest's deadlines set to a minute a test or hook
  (60 s), in the EARS job's runs.
- **What the EARS job adds**: 3 min 51 s on Linux, 5 min 43 s on macOS and 6 min 50 s on Windows, and nothing to the
  pull request's wall time.
- **Blame survives the split and the rename**: `git blame packages/ears/src/watch.ts` names apack's commits. `git log
  -- packages/ears` shows only the commits made after the move; the history before it is reached through the merge's
  second parent, the split `ad7bd9d7` that `8a7817a0` merged, where the package's files are at the root
  (`git log ad7bd9d7 -- src/watch.ts`).
- **`mutants.yml` on a change to EARS alone**: it passes the filter, since TypeScript is no document, runs
  `scripts/mutants-in-diff.py`, and mutates nothing, the change holding no Rust. What shows EARS' specs can fail is
  the three scratch copies, which failed 2, 7 and 42 specs.
- **The TypeScript floor is a sibling workspace**, `packages/typescript-floor`: one inside `packages/ears` replaced
  EARS' own compiler.
- **The binding's jobs got `:binding` scripts** (`build:binding`, `typecheck:binding`, `test:binding`) once the root's
  `npm test` ran vitest, which their Node 23 doesn't support.

Settled by phase 2: apack's API and CLI bundles inline the linked `dist`, which its strict chain's app,
acceptance and end-to-end suites ran on (apack#586, 2026-11-20).

Still open after the move:

- That EARS can leave apack's shared-instance list once packs import it only through the SDK. The harness that runs
  a pack's dependencies shares EARS by name, and a pack's built facade can name `@elmdb/ears` for an inferred type.
  Until a pack built that way is shown loading one copy, EARS stays on the list under its new name.
- That the linked `dist`'s source maps are good enough for the call sites `calls.ts` reports, and that the
  renderer's dev server serves it from outside its root: neither was checked on its own.

## What the reviews changed

Five independent readers checked the drafts against both repositories, each read changing the draft after it; the
sixth draft has had no outside read.

- **The first read** found that EARS doesn't run on this repository's `main`; that read answers have no generated
  type; that the type work needs no move; that the cost table's caption didn't match its counts, and recounted it to
  31 and 51 of 68; four conditions that could not fail; and missing CI changes. It also confirmed that EARS imports
  no apack package and that packs can reach EARS through the SDK.
- **The second read** found:
  - that typing the builders from the protocol breaks the rule that the root entry names nothing of `elmdb`, so the
    rule is now restated and the guard named in the done-when;
  - that a cast-free port catches only narrowing, not a member turning into a promise, so the port is held return
    type by return type;
  - that the recount phase had no threshold or sample and contradicted a decided move, so it is gone;
  - that the pin move is more than two renames, and the host's `backup` needs no change, so the changes are listed
    and the done-when covers the suites and a restore;
  - that a digest of `src/` proves less than apack's own stamp, so this repository owns one script both use, and
    "a tested pair" is claimed for CI only;
  - that the peer's stated reason was wrong (npm installs a missing peer too), so the reason is now deduplication,
    the range is exact, and the SDK declares the peer;
  - that the history needs a split and a merge commit, and phase 2's log condition could never be empty;
  - that no test runs a query in the packaged app, so one is named;
  - that builders spread ops, so they are typed at their literals and their casts counted;
  - that the CI change filter lives in three workflows, the binding job's benchmarks depend on Node 23, and the
    musl container runs `npm test`, so EARS gets a job of its own;
  - that an Unproven entry was answered by apack's own lockfile, so it is now a fact;
  - and that four figures lacked their commands, and one sentence counted spec files twice.
- **The third read** found:
  - that the host's `backup` needs no change on the new pin and apack calls neither `check` nor `rebuild`, so the one
    rename is `readSync`'s;
  - that format 1 was edited in place since the pin, so apack's databases are rebuilt once at the move, and a check of
    one the old pin wrote is in the done-when;
  - that the list of what changed since the pin left out the durability changes and string ties, and named a
    rebuild's lock, which no call of apack's meets, so the list is anchored at a commit and its command named;
  - that phase 0 named suites by package where apack runs them by tier;
  - and that a figure lacked its command, a date was a day late, and phase 3's check would find the roadmap index's
    entry.
- **The fourth read**, of the third's answers, found:
  - that the read-only open named as meeting `RESTORE_PENDING` opens a backup, which holds only `data.mdb` and so no
    record, so the opens named are now apack's read-only opens of live databases;
  - that `SYNC_BEHIND` was missing from the new codes, and the list's command could not derive it, since #138 and the
    durability changes are written in `engine.md` alone, so the command reads all of `docs/architecture`, and two
    refusals it found (`UNKNOWN_TYPE` for a type no longer declared, `INDEX_BUILDING` for a search) are listed;
  - that only a sync failing at the data's or the record's flush refuses the commits after it;
  - that the order of strings is not misread but built again under its marker, and that nothing marks the open a
    rebuild is owed at, so the rebuild is a step run by hand, and a copy not rebuilt is shown failing `check()`;
  - that apack names its gate, `npm run chain`, rather than suites by tier;
  - and that "the pin" meant both apack's pin and elmdb's read transaction, and "a build" read as an index build.
- **The fifth read**, of the fourth's answers, found:
  - that a restore of an old backup goes through `replaceWith`, which the value spec doesn't hold, so `bulkLoad`'s
    refusal is apack's through EARS' bulk loads;
  - that `changedSince` answering incomplete after a `replaceWith`, which the host's import makes, was missing;
  - that apack's read-only opens include `apack db`'s and `apack db runs`, beside the running app, and the backup and
    the settings read, made while no app runs, which make a restore themselves;
  - that `writer.lock` is not new, the pin making it on macOS;
  - that #95 and #96 also changed derived data in place, and the section of `format.md` is Versions;
  - that "passes `check()`" said nothing of which report, so it now names derived keys;
  - and that "the record" was not defined, the string order's sentence was hard to follow, a rule read as a fact,
    and `waitForIndexBuilds` throws where the plan said it answers.
- **Held through the first two**: the 21 codes, the cast, the two run-time ties and the test setup are as described;
  the SDK export list covers every name packs and generated code use, and adding it brings no new module into a
  frontend and no cycle; an npm workspace here leaves apack's link to the binding alone; the document uses no banned
  word and means the Rust crate by "the engine".
