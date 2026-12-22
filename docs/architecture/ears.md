# `@elmdb/ears` (v2)

`@elmdb/ears` (`packages/ears`) is the zero-dependency TypeScript facade over **elmdb v2**: immutable algebraic query builders, single-crossing `EWB2` binary batch writers, sans-I/O clock-driven live watches, and compile-time typed facades (`defineEars`).

For storage internals, LMDB durability, indexing, and the Rust query engine, see [`v2-design.md`](v2-design.md). For verification tiers and mutation testing, see [`testing.md`](testing.md).

## Package boundaries

- **Two entrypoints (`packages/ears/package.json`):**
  - `@elmdb/ears` (`packages/ears/src/index.ts`): pure TypeScript builders, `createEarsEngine`, `defineEars`, `EarsError`, `BatchSlot`, and types. It imports **no** native addon and **no** Node built-in modules (`sideEffects: false`), so constants, builders, and types are bundle-safe.
  - `@elmdb/ears/database` (`packages/ears/src/database/index.ts` → `packages/ears/src/database/database.ts`): the Node adapter (`openDatabase`, `createTemporaryDatabases`, `DATABASE_FORMAT`) that binds to the native `elmdb` peer package and leaves a directory watch with a read-only handle, which has no native cross-process notification.
- **Zero runtime npm dependencies:** `@elmdb/ears` ships with zero runtime `dependencies`. Binary `EWB2` framing and lossless canonical `Date`/`Uint8Array` codecs live inside `elmdb/client` (`crates/elmdb-node/client.js`), and `elmdb` is pinned as an exact-version peer dependency (`cargo xtask check-versions`).
- **Strict public `.d.ts` contract:** Zero `any` and zero `@types/node` leakage in public declarations, enforced by API Extractor (`packages/ears/etc/*.api.md`, `npm run api:check -w @elmdb/ears`) and `packages/ears/src/database/port.test-d.ts`.
- **Atomic staged builds & staleness stamp:** `packages/ears/scripts/build.mjs` compiles into a staging directory, rewrites relative `.ts` declaration imports to `.js`, verifies every declared export target and bare specifier, and atomically replaces `dist/`. `packages/ears/scripts/dist-current.mjs` verifies whether `dist/` matches the committed tree (`packages/ears/tests/dist-current.spec.ts`).

## Module map (`packages/ears/src/`)

| File | Responsibility |
|---|---|
| `packages/ears/src/index.ts` | Pure root entrypoint re-exporting engine, query, batch, watch, typed facade, observer, and error symbols |
| `packages/ears/src/engine.ts` | `createEarsEngine({ database, clock?, onWatchError?, observer?, watchTurnSliceMs?, autoMaintain?, crossProcessWake? })`: lifecycle (`close()`), `transact` (with savepoint nesting), `admin` (`setSchema`, `stats`, `check`, `rebuild`, `backup`, `dump`, `purgeArchived`, `flush`, `driveBackgroundWork`), and read/write entrypoints |
| `packages/ears/src/database.ts` | Pure `EarsDatabase` port interface and canonical value/delta types (`CommitDelta`, `EntityDeltaEvent`, `EdgeDeltaEvent`, `BuildPolicy`, `DurabilityMode`, `FusionMethod`, `SortDirection`) |
| `packages/ears/src/query.ts` | Immutable algebraic query builder (`query.of`, `query.ofTypes`, `query.allEntities`, `query.ids`, `query.raw`, `query.rawAsync`), filter predicates, full-text/fuzzy/vector/hybrid/graph stages, opaque cursor pagination, and single-crossing `db.query(spec)` execution |
| `packages/ears/src/batch.ts` | Single-crossing `EWB2` binary write batch builder (`BatchSlot`, `createBatchWriter`, `encodeBatch`) for entity `create`/`patch`/`unset`/`trash`/`restore`/`destroy` and relation `link`/`unlink`/`unlinkAll` |
| `packages/ears/src/watch.ts` | Sans-I/O `WatchPump`, `createSystemClock()`, and clock/wake interfaces (`EarsClock`, `AfterClock`, `CrossProcessWakeSource`): engine-scoped watch ownership (multiple engines on the same `Database` never unregister each other's watches), monotonic clock-driven scheduling (paired with Rust's `MAX_BACKWARD_CLOCK_STEP_MS` guard in `elmdb-invalidation`), and cross-process wake integration |
| `packages/ears/src/timer.ts` | Generation-tagged `TimerSlot` preventing synchronous-clock cancel clobbering and isolating `cancel()` exceptions |
| `packages/ears/src/typed.ts` | Compile-time typed facade generator (`defineEars`) mapping declared entity shapes and relation endpoints onto `EarsEngine` with zero runtime overhead |
| `packages/ears/src/observer.ts` | Lightweight operation observer hook types (`createEarsEngine({ observer })`) exposing operation kind, counts, and timings without exposing entity payloads |
| `packages/ears/src/errors.ts` | `EarsError`, `EarsErrorCode`, `isEarsError`, `isFatalHandleError`, `toEarsError`, `RESERVED_ENTITY_TYPES`, and `RESERVED_FIELDS` |
| `packages/ears/src/database/index.ts` | `@elmdb/ears/database` entrypoint |
| `packages/ears/src/database/database.ts` | Native `elmdb` adapter: `openDatabase`, `createTemporaryDatabases`, lossless canonical `Date`/`Uint8Array` bridge, the directory watch that wakes engines on a read-only handle, and `DATABASE_FORMAT` (`elmdb/3`) |
| `packages/ears/src/database/port.test-d.ts` | Compile-time type check holding `EarsDatabase` to the native `elmdb` binding's generated types |

## Key runtime contracts

- **Lossless JS ↔ Rust canonical boundary:** `Date` values encode as lossless `CanonicalValue::Timestamp` (`ms`/`ns`), `Uint8Array` values encode as `CanonicalValue::Bytes` without JSON array expansion, and non-plain/hostile JS objects (`Map`, `Set`, `RegExp`, `Promise`, `DataView`, `ArrayBuffer`, sparse arrays, getters) are rejected cleanly at the N-API boundary (`packages/ears/tests/hostile-boundary.spec.ts`).
- **One crossing per query or batch:** Every query compiles to a single Rust `db.query(spec)` execution returning a lossless canonical `QueryAnswer`; every `batch` or `transact` write group encodes to a single `EWB2` binary frame.
- **Per-engine watch isolation:** Each `EarsEngine` owns its own registered watch IDs; closing or disposing one engine unregisters only its own watches via `unregisterWatch(id)` and never invokes global `stopWatches()` on a shared `Database` (`packages/ears/tests/watch.spec.ts`).
- **Other processes' commits:** While an engine has watches, it hears commits made by other processes through the database's native `onFoundElsewhere` notification, whether it came from `openEngine` or `createEarsEngine({ database })`. `crossProcessWake: false` turns that off (`packages/ears/tests/watch.spec.ts`).
- **Auto-maintenance & watch liveness:** When `autoMaintain` is enabled, `createEarsEngine` schedules background index maintenance cooperatively without blocking initial reads/writes and yields cleanly on close (`packages/ears/tests/engine.spec.ts`).
- **Zero module-level mutable state:** Importing `@elmdb/ears` allocates no global registries or timers (`packages/ears/tests/no-module-state.spec.ts`).

## Test suite (`packages/ears/tests/`)

| Suite | Coverage |
|---|---|
| `packages/ears/tests/engine.spec.ts` | CRUD, `transact` savepoint nesting, schema changes/declarations, `autoMaintain`, admin operations, and fatal error handling |
| `packages/ears/tests/query.spec.ts` | Filters, sorting, opaque cursor paging, covering rows, full-text/fuzzy/vector/hybrid search, graph traversals, and aggregations |
| `packages/ears/tests/watch.spec.ts` | Live query watches, deterministic clock scheduling, backward clock jumps, multi-engine watch isolation, cross-process wakeups, and `cancel()` error isolation |
| `packages/ears/tests/typed.spec.ts` | `defineEars` compile-time type inference and runtime delegation |
| `packages/ears/tests/model.spec.ts` | Model-based randomized property tests comparing `@elmdb/ears` against an in-memory reference model |
| `packages/ears/tests/hostile-boundary.spec.ts` | Hostile JS inputs (`Date`, `Uint8Array`, sparse arrays, throwing getters, cyclic/deep objects, `DataView`/`Promise`) |
| `packages/ears/tests/no-module-state.spec.ts` | Verifies zero module-level side effects or shared mutable state |
| `packages/ears/tests/dist-current.spec.ts` | Verifies `dist/` staleness detection across clean/dirty/moved git trees |
| `packages/ears/tests/published-package.integration.spec.ts` | Packs and installs `@elmdb/ears` + `elmdb` tarballs in an isolated consumer directory (`packages/ears/tests/_support/packed.ts`) |
