# `@elmdb/ears`

`@elmdb/ears` (`packages/ears`) is the zero-dependency TypeScript facade over elmdb: immutable algebraic query builders, single-crossing `EWB1` binary batch writers, sans-I/O clock-driven live watches, and compile-time typed facades (`defineEars`).

For storage and durability, see [`seam.md`](seam.md). [`design.md`](design.md) describes the query engine and the indexes. For verification tiers and mutation testing, see [`testing.md`](testing.md).

## Package boundaries

- **Two entrypoints (`packages/ears/package.json`):**
  - `@elmdb/ears` (`packages/ears/src/index.ts`): pure TypeScript builders, `createEarsEngine`, `defineEars`, `EarsError`, `BatchSlot`, and types. It imports **no** native addon and **no** Node built-in modules (`sideEffects: false`), so constants, builders, and types are bundle-safe.
  - `@elmdb/ears/database` (`packages/ears/src/database/index.ts` → `packages/ears/src/database/database.ts`): the Node adapter (`openDatabase`, `createTemporaryDatabases`, `DATABASE_FORMAT`) that binds to the native `elmdb` peer package and leaves a directory watch with a read-only handle, which has no native cross-process notification.
- **Zero runtime npm dependencies:** `@elmdb/ears` ships with zero runtime `dependencies`. Binary `EWB1` framing and lossless canonical `Date`/`Uint8Array` codecs live inside `elmdb/client` (`crates/elmdb-node/client.js`), and `elmdb` is pinned as an exact-version peer dependency (`cargo xtask check-versions`).
- **Strict public `.d.ts` contract:** Zero `any` and zero `@types/node` leakage in public declarations, enforced by API Extractor (`packages/ears/etc/*.api.md`, `npm run api:check -w @elmdb/ears`) and `packages/ears/src/database/port.test-d.ts`.
- **Atomic staged builds & staleness stamp:** `packages/ears/scripts/build.mjs` compiles into a staging directory, rewrites relative `.ts` declaration imports to `.js`, verifies every declared export target and bare specifier, and atomically replaces `dist/`. `packages/ears/scripts/dist-current.mjs` verifies whether `dist/` matches the committed tree (`packages/ears/tests/dist-current.spec.ts`).

## Module map (`packages/ears/src/`)

| File | Responsibility |
|---|---|
| `packages/ears/src/index.ts` | Pure root entrypoint re-exporting engine, query, batch, watch, typed facade, observer, and error symbols |
| `packages/ears/src/options.ts` | The known keys of every options object, and `checkOptions`, which refuses any other key and suggests the closest known one |
| `packages/ears/src/cursors.ts` | `CursorToken`, the change-feed types (`ChangedPosition`, `ChangedEntities`, `CursorValue`, `CursorAdvanceInput`), and the durability of a commit (`DurabilityState`, `SettledDurability`) |
| `packages/ears/src/engine.ts` | `createEarsEngine({ database, clock?, onWatchError?, observer?, watchTurnSliceMs?, autoMaintain?, crossProcessWake? })`: lifecycle (`close()`), `transact` (with savepoint nesting), `admin` (`setSchema`, `stats`, `check`, `rebuild`, `backup`, `dump`, `purgeArchived`, `flush`, `driveBackgroundWork`), and read/write entrypoints |
| `packages/ears/src/database.ts` | Pure `EarsDatabase` port interface and canonical value/delta types (`CommitDelta`, `EntityDeltaEvent`, `EdgeDeltaEvent`, `TransactReceipt`, `EdgeDirection`, `BuildPolicy`, `FusionMethod`, `SortDirection`) |
| `packages/ears/src/query.ts` | Immutable algebraic query builder (`query.of`, `query.ofTypes`, `query.allEntities`, `query.ids`, `query.raw`, `query.rawAsync`), filter predicates, full-text/fuzzy/vector/hybrid/graph steps, opaque cursor pagination, single-crossing `db.query(spec)` execution, and an `AbortSignal` for every `*Async` method |
| `packages/ears/src/batch.ts` | Single-crossing `EWB1` binary write batch builder (`BatchSlot`, `createBatchWriter`, `encodeBatch`) for entity `create`/`patch`/`unset`/`trash`/`restore`/`destroy` and relation `link`/`unlink`/`unlinkAll` |
| `packages/ears/src/watch.ts` | Sans-I/O `WatchPump`, `createSystemClock()`, and clock/wake interfaces (`EarsClock`, `AfterClock`, `CrossProcessWakeSource`): engine-scoped watch ownership (multiple engines on the same `Database` never unregister each other's watches), monotonic clock-driven scheduling (paired with Rust's `MAX_BACKWARD_CLOCK_STEP_MS` guard in `elmdb-invalidation`), and cross-process wake integration |
| `packages/ears/src/timer.ts` | Generation-tagged `TimerSlot` preventing synchronous-clock cancel clobbering and isolating `cancel()` exceptions |
| `packages/ears/src/typed.ts` | Compile-time typed facade generator (`defineEars`) mapping declared entity shapes and relation endpoints onto `EarsEngine` with zero runtime overhead |
| `packages/ears/src/observer.ts` | Lightweight operation observer hook types (`createEarsEngine({ observer })`) exposing operation kind, counts, commit, outcome, and the size of encoded batches without exposing entity payloads. The observer measures time itself, between the start of an operation and its result |
| `packages/ears/src/errors.ts` | `EarsError`, `EarsErrorCode`, `isEarsError`, `isFatalHandleError`, `toEarsError`, `RESERVED_ENTITY_TYPES`, and `RESERVED_FIELDS` |
| `packages/ears/src/database/index.ts` | `@elmdb/ears/database` entrypoint |
| `packages/ears/src/database/database.ts` | Native `elmdb` adapter: `openDatabase`, `createTemporaryDatabases`, lossless canonical `Date`/`Uint8Array` bridge, the directory watch that wakes engines on a read-only handle, and `DATABASE_FORMAT` (`elmdb/1`) |
| `packages/ears/src/database/port.test-d.ts` | Compile-time type check holding `EarsDatabase` to the native `elmdb` binding's generated types |

## Key runtime contracts

- **Lossless JS ↔ Rust canonical boundary:** `Date` values encode as lossless `CanonicalValue::Timestamp` (`ms`/`ns`), `Uint8Array` values encode as `CanonicalValue::Bytes` without JSON array expansion, and non-plain/hostile JS objects (`Map`, `Set`, `RegExp`, `Promise`, `DataView`, `ArrayBuffer`) are rejected cleanly (`packages/ears/tests/hostile-boundary.spec.ts`). A getter is evaluated, and what it throws is the `cause` of the error. An empty slot of an array is stored as `null`. Memory that a Worker shares (`SharedArrayBuffer`) is refused for embeddings and wire batches.
- **One crossing per query or batch:** Every query compiles to a single Rust `db.query(spec)` execution returning a lossless canonical `QueryAnswer`; every `batch` encodes to a single `EWB1` binary frame. In a `transact`, each write call and each `batch` is a crossing of its own, and all of them commit together. After a write, one call asks about all closure watches of the engine. `filterLocal(p).first()` after an `orderBy` may run a second query: the first reads 64 rows, and the second reads all of them if none matched.
- **Per-engine watch isolation:** Each `EarsEngine` owns its own registered watch IDs; `admin.stopWatches()` unregisters only those, via `unregisterWatch(id)`, and never calls `stopWatches()` of the `Database`, which would end the watches of every engine on it (`packages/ears/tests/watch.spec.ts`). `admin.close()` closes the database, for every engine on it.
- **Other processes' commits:** While an engine has watches or `autoMaintain`, it hears commits made by other processes through the database's native `onFoundElsewhere` notification, whether it came from `openEngine` or `createEarsEngine({ database })`. `crossProcessWake: false` turns that off (`packages/ears/tests/watch.spec.ts`).
- **Auto-maintenance & watch liveness:** When `autoMaintain` is enabled, `createEarsEngine` schedules background index maintenance cooperatively without blocking initial reads/writes and yields cleanly on close. Every commit on the same database handle can start it, whichever engine made it, and so can one that another process made. After a slice that fails it tries again, at first after 50 ms and at most 30 s later. Neither that timer nor the one of `idleIntervalMs` keeps the process alive (`packages/ears/tests/engine.spec.ts`, `packages/ears/tests/maintenance.spec.ts`).
- **Failed watches:** A watch that fails with an error that can pass is tried again after 50 ms, then after twice as long each time, up to 30 s. A closure watch is so only if the database itself failed (`IO`, `INTERNAL`, `INDEX_NOT_READY`, `SNAPSHOT_EXPIRED`). An error of its own code would come again, so it runs with the next commit. Until a retry works, the engine is not settled (`packages/ears/tests/watch-time.spec.ts`).
- **Unknown keys and undefined arguments:** Every options object refuses a key it does not know, by name, where it is and the closest known key (`packages/ears/tests/options.spec.ts`). The types of `defineEars` refuse the calls that always fail, such as a string for a number field or `unset` of a required field (`packages/ears/tests/typed.spec.ts`). A field that holds `undefined` in `create`, `patch` or `upsert` counts as left out. A filter operator that holds `undefined` throws, and so does `unlink` with an argument missing. `unlinkAll` is the wide form.
- **Errors nobody handles:** A failed watch or maintenance slice goes to its own `onError`, then to the engine's `onWatchError`, and without either to `console.error`.
- **Stopping a watch from its callback:** A query watch passes its handle as the callback's second argument, since the first delivery comes before `watch()` returns.
- **Zero module-level mutable state:** Importing `@elmdb/ears` allocates no global registries or timers (`packages/ears/tests/no-module-state.spec.ts`).

## Test suite (`packages/ears/tests/`)

| Suite | Coverage |
|---|---|
| `packages/ears/tests/engine.spec.ts` | CRUD, `transact` savepoint nesting, schema changes/declarations, `autoMaintain`, admin operations, and fatal error handling |
| `packages/ears/tests/maintenance.spec.ts` | What starts `autoMaintain`, and how it goes on after a slice fails |
| `packages/ears/tests/timer.spec.ts` | Timers with a delay longer than `setTimeout` keeps |
| `packages/ears/tests/query.spec.ts` | Filters, sorting, opaque cursor paging, covering rows, full-text/fuzzy/vector/hybrid search, graph traversals, and aggregations |
| `packages/ears/tests/batch.spec.ts` | What a batch keeps of the values each call was given, `unlink`, and `unlinkAll` |
| `packages/ears/tests/options.spec.ts` | Refusal of unknown keys in every options object |
| `packages/ears/tests/watch.spec.ts` | Live query watches, deterministic clock scheduling, backward clock jumps, multi-engine watch isolation, cross-process wakeups, and `cancel()` error isolation |
| `packages/ears/tests/watch-time.spec.ts` | When watches run: clocks set ahead or back, `flushSync(laterTime)`, and retries after a failed read |
| `packages/ears/tests/watch-delivery.spec.ts` | Closure watches: `caughtUp` barriers, failures in `read` or `heard`, and delivery after wakes from other processes |
| `packages/ears/tests/runtime-scopes.spec.ts` | Watches of several engines on one handle, reads nested in snapshots, and tokens across rollbacks |
| `packages/ears/tests/consistency.spec.ts` | Two handles on one directory: schemas, hooks and closure watches after the other one's changes |
| `packages/ears/tests/apack-contract.spec.ts` | The parts of the API that `apack` relies on: hooks that derive writes, projection cursors, the change feed and other processes' commits |
| `packages/ears/tests/typed.spec.ts` | `defineEars` compile-time type inference and runtime delegation |
| `packages/ears/tests/model.spec.ts` | Model-based randomized property tests comparing `@elmdb/ears` against an in-memory reference model |
| `packages/ears/tests/hostile-boundary.spec.ts` | Hostile JS inputs (`Date`, `Uint8Array`, sparse arrays, throwing getters, cyclic/deep objects, `DataView`/`Promise`) |
| `packages/ears/tests/no-module-state.spec.ts` | Verifies zero module-level side effects or shared mutable state |
| `packages/ears/tests/dist-current.spec.ts` | Verifies `dist/` staleness detection across clean/dirty/moved git trees |
| `packages/ears/tests/published-package.integration.spec.ts` | Packs and installs `@elmdb/ears` + `elmdb` tarballs in an isolated consumer directory (`packages/ears/tests/_support/packed.ts`), compiles against its types with the oldest supported TypeScript, and runs the README's example |
