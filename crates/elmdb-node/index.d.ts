import type { Schema } from './protocol/Schema.js'
import type { SchemaChange } from './protocol/SchemaChange.js'
import type { OpenReport } from './protocol/OpenReport.js'
import type { BatchResult } from './protocol/BatchResult.js'
import type { CheckReport } from './protocol/CheckReport.js'
import type { IndexStatus } from './protocol/IndexStatus.js'
import type { RetainedVectors } from './protocol/RetainedVectors.js'
import type { DatabaseStats } from './protocol/DatabaseStats.js'
import type { DumpReport } from './protocol/DumpReport.js'
import type { WatchTick } from './protocol/WatchTick.js'
import type { Row } from './protocol/Row.js'
import type { RelationRow } from './protocol/RelationRow.js'
import type { QuerySpec } from './protocol/QuerySpec.js'
import type { QueryAnswer } from './protocol/QueryAnswer.js'
export type { ErrorCode } from './protocol/ErrorCode.js'
export type { Schema, SchemaChange, OpenReport, BatchResult, CheckReport, IndexStatus, RetainedVectors, DatabaseStats, DumpReport, WatchTick, Row, RelationRow, QuerySpec, QueryAnswer }

/**
 * Which binding artifact the generated loader actually loaded: `'native'` for
 * a native addon, otherwise the `platformArchABI` of the WASI flavor. Every
 * flavor napi-rs can build is listed, because `NAPI_RS_NATIVE_LIBRARY_PATH`
 * can point the loader at a WASI artifact this package does not build itself.
 */
export declare const __napiBindingTarget: 'native' | 'wasm32-wasi' | 'wasm32-wasip1'

/** Handle to an open elmdb database directory. */
export declare class Database {
  /** Opens an existing elmdb database or creates a new one in `dir`. */
  static open(dir: string, options?: OpenOptions | undefined | null): Database
  /** Opens an elmdb database on another thread. */
  static openAsync(dir: string, options?: OpenOptions | undefined | null): Promise<Database>
  /** Loads a portable JSON dump file into a brand-new database directory. */
  static load(dumpFile: string, targetDir: string): DumpReport
  get path(): string
  get readOnly(): boolean
  get openReport(): OpenReport
  setSchema(schema: Schema): SchemaChange
  /** Monotonically declares additional types, fields, indexes, or relations without archiving omitted definitions. */
  declareSchema(partial: Schema): SchemaChange
  getSchema(): Schema
  renameType(oldType: string, newType: string, rewriteIds?: boolean | undefined | null): number
  renameField(typeName: string, oldField: string, newField: string): number
  renameRelation(oldRel: string, newRel: string): number
  /** Executes an atomic `elmdb-wire` binary batch directly (single FFI crossing, zero MsgPack/JSON). */
  executeWireBatch(payload: Uint8Array): BatchResult
  /**
   * Runs a strictly-synchronous read-only callback against ONE pinned MVCC snapshot with zero
   * writer-thread hops (works on both writable and `readOnly: true` databases).
   */
  read(callback: () => unknown): unknown
  /**
   * Executes a strictly-synchronous callback inside a write transaction (or native savepoint when nested).
   *
   * - Reads (`get`, `getEdges`, `query`, `getCounter`) and writes (`executeWireBatch`, `nextCounter`, `setCounter`)
   *   see all uncommitted outer and inner writes immediately (RYOW).
   * - Throwing rolls back this transaction (or nested savepoint only, preserving outer writes).
   * - Returning a Promise or thenable aborts immediately with `ASYNC_CALLBACK_FORBIDDEN`.
   * - `beforeCommit` hooks run once, on the outermost commit, unless that one has `{ runBeforeCommit: false }`.
   * - Pass `{ readOnly: true }` to share ONE zero-hop pinned snapshot across all reads in the callback.
   */
  transact(callback: () => unknown, options?: TransactOptions | undefined | null): unknown
  /**
   * Executes a strictly-synchronous callback inside a write transaction (or native savepoint when nested)
   * and returns a deterministic post-commit receipt `{ value, seq, readSeq, durable }`.
   */
  transactWithReceipt(callback: () => unknown, options?: TransactOptions | undefined | null): { readonly value: unknown; readonly seq: number | null; readonly readSeq: number; readonly durable: boolean }
  /** Returns `true` when currently inside an active `transact()` or `beforeCommit` write unit on this handle. */
  inUnit(): boolean
  /** Returns the newest committed sequence number without computing full `DatabaseStats`. */
  lastCommit(): number
  /**
   * Atomically increments and returns the named persistent counter (`1, 2, 3, ...`).
   * Participates in the active `transact()` / `beforeCommit` savepoint and rolls back on abort.
   */
  nextCounter(name: string): number
  /** Reads the current value of the named persistent counter (`0` if unset), with RYOW inside `transact()`. */
  getCounter(name: string): number
  /**
   * Sets the named persistent counter (e.g. preserving imported high-water marks).
   * Participates in the active `transact()` / `beforeCommit` savepoint and rolls back on abort.
   */
  setCounter(name: string, value: number): void
  /** Sets primary vector embeddings for `extId` on `indexName`. Each is an array of numbers or a `Float32Array`. */
  setEmbeddings(indexName: string, extId: string, vectors: ReadonlyArray<ReadonlyArray<number> | Float32Array>): void
  /** Permanently destroys all entities belonging to an archived type. */
  purgeArchived(typeName: string): number
  /**
   * Lists the embeddings kept for vector indexes that are no longer declared. They come back when an index with the
   * same type, name and dimensions is declared again, and take up space until then.
   */
  retainedVectors(): Array<RetainedVectors>
  /**
   * Permanently deletes the embeddings that `retainedVectors` lists for one index, and returns how many there were.
   * The embeddings of a declared index are never touched.
   */
  purgeRetainedVectors(typeName: string, indexName: string): number
  /**
   * Registers a synchronous same-thread JS `beforeCommit` hook.
   *
   * The callback receives `{ entities, edges }` inside a native nested savepoint:
   * - Full read-your-own-writes (`get`, `getField`, `getEdges`, `query`, `getCounter`, `nextCounter`, `setCounter`,
   *   `executeWireBatch`, and nested `transact`) are available directly inside the hook.
   * - Throwing an error aborts the commit cleanly with `HOOK_ABORTED`.
   * - Returning a `Uint8Array`/`Buffer` containing an `elmdb-wire` batch applies those derived writes
   *   in the same savepoint cascade (up to `MAX_HOOK_ROUNDS`).
   */
  registerBeforeCommit(typeNames: Array<string> | null | undefined, callback: (delta: { entities: Array<{ id: string; typeName: string; op: 'create' | 'update' | 'trash' | 'restore' | 'destroy' }>; edges: Array<{ relKind: string; op: 'link' | 'unlink' | 'update'; sourceId: string; targetId: string }> }) => unknown): number
  unregisterBeforeCommit(hookId: number): boolean
  /** Reads one entity row by external ID with all `EntityRef`s resolved in a single pinned MVCC snapshot. */
  get(extId: string): Row | null
  /**
   * Reads a single field of `extId` via O(log F) `FieldDir` binary search without decoding sibling fields.
   * Returns `undefined` when the entity or field is absent, and `null` when the field value is explicitly `null`.
   */
  getField(extId: string, fieldName: string): unknown
  /** Lists outgoing, incoming, or both-direction relations for `extId`, optionally filtered by `relKind` and `targetId`. */
  getEdges(extId: string, relKind?: string | null | undefined, dir?: string | null | undefined, targetId?: string | null | undefined): Array<RelationRow>
  /** Executes a `QuerySpec` synchronously on a pinned lock-free MVCC read snapshot. */
  query(spec: QuerySpec): QueryAnswer
  /** Executes a `QuerySpec` off-thread on Node's libuv worker pool. */
  queryAsync(spec: QuerySpec, options?: QueryAsyncOptions | undefined | null): Promise<QueryAnswer>
  registerWatch(spec: QuerySpec, policy?: WatchPolicyOptions | undefined | null, nowMs?: number | undefined | null): WatchRegistration
  rerunWatch(watchId: number, spec: QuerySpec, nowMs?: number | undefined | null, costMs?: number | undefined | null): WatchRerun
  /**
   * Reruns a registered watch using its stored canonical query spec (zero JS QuerySpec re-parse).
   * Without `costMs`, this run is timed. The next one waits a multiple of the cost.
   */
  rerunStoredWatch(watchId: number, nowMs?: number | undefined | null, costMs?: number | undefined | null): WatchRerun
  /**
   * Single-crossing watch drain: claims the next due watch and executes its stored query in one
   * N-API call when `expectedWatchCount` matches the database's active watch count.
   */
  drainDueWatch(nowMs?: number | undefined | null, elapsedTurnMs?: number | undefined | null, expectedWatchCount?: number | undefined | null): { kind: 'ownerFilter' } | { kind: 'idle'; nextWakeDelayMs: number | null; settled: boolean } | { kind: 'ran'; watchId: number; answer: QueryAnswer; changed: boolean; costMs: number } | { kind: 'error'; watchId: number; error: { code: string; message: string; path?: string; declaredBy?: string } }
  unregisterWatch(watchId: number): boolean
  catchUpCrossProcess(nowMs?: number | undefined | null): Array<number>
  tickWatches(nowMs?: number | undefined | null): WatchTick
  nextDueWatch(nowMs?: number | undefined | null, elapsedTurnMs?: number | undefined | null): NextDueWatch
  beginWatchRun(watchId: number): boolean
  abortWatchRun(watchId: number, requeueDirty: boolean, nowMs?: number | undefined | null): boolean
  caughtUp(nowMs?: number | undefined | null, soon?: boolean | undefined | null): boolean
  watchesSettled(): boolean
  stopWatches(): void
  /**
   * Executes a synchronous read-only closure watch callback inside ONE zero-hop tracked
   * snapshot (`hardwood::Db::read_tracked`) and stores its exact read ranges under `watch_id`.
   */
  readTrackedWatch(watchId: number, callback: () => unknown): { value: unknown; readSeq: number }
  /**
   * Returns `true` iff any range observed by tracked watch `watch_id` may have changed since
   * its last tracked snapshot. Reads the journal only after a commit that another process or handle made.
   */
  trackedWatchChanged(watchId: number): boolean
  /**
   * Asks `trackedWatchChanged` about every watch in `watchIds` with one call. `commit` is read before the check, so
   * what another process commits meanwhile is never taken for something these watches have seen.
   */
  trackedWatchesChanged(watchIds: ReadonlyArray<number>): TrackedWatchCheck
  /** Releases the tracked read ranges recorded for closure watch `watch_id`. */
  unregisterTrackedWatch(watchId: number): boolean
  driveBackgroundWork(maxEntities?: number | undefined | null): boolean
  sync(): void
  syncAsync(): Promise<void>
  flush(): void
  flushAsync(): Promise<void>
  check(indexName?: string | null | undefined): CheckReport
  checkAsync(indexName?: string | null | undefined): Promise<CheckReport>
  rebuild(indexName?: string | null | undefined): void
  /** As `rebuild`, on a worker thread. It writes, so other writes wait for it. */
  rebuildAsync(indexName?: string | null | undefined): Promise<void>
  stats(): DatabaseStats
  indexStatus(): Array<IndexStatus>
  backup(targetDir: string, overwriteBackup?: boolean | undefined | null): void
  backupAsync(targetDir: string, overwriteBackup?: boolean | undefined | null): Promise<void>
  dump(targetFile: string): DumpReport
  durable(seq: number): 'durable' | 'not_yet' | 'lost'
  waitDurable(seq: number): Promise<{ readonly state: 'durable'; readonly durableSeq: number } | { readonly state: 'lost' }>
  replaceWith(sourceDir: string): void
  clear(): void
  reset(): void
  replacedElsewhere(): number | null
  adoptReplacement(epoch: number): boolean
  changedSince(types: readonly string[], position: { sequence: number; key?: string }, limit: number): { ids: string[]; sequences: number[]; destroyed: string[]; done: boolean; next: { sequence: number; key?: string }; complete: boolean }
  readCursorRaw(name: string): { position: { sequence: number; key?: string } | 'thisCommit'; pass?: number | 'thisCommit'; version: number; nativePin: number; rev: number } | null
  /** Read identity for typed cursors, including absence. Null outside a write unit. */
  cursorReadReceipt(name: string): number | null
  advanceCursorRaw(name: string, expectedNativePin: number | undefined | null, expectedRev: number | undefined | null, spec: { position: { sequence: number; key?: string } | 'thisCommit' | 'readsFrom'; pass?: number | 'thisCommit' | 'readsFrom'; version: number }, readReceipt?: number | undefined | null): { position: { sequence: number; key?: string } | 'thisCommit'; pass?: number | 'thisCommit'; version: number; nativePin: number; rev: number }
  resetCursor(name: string): boolean
  registerFoundElsewhere(callback: () => void): number
  unregisterFoundElsewhere(subId: number): boolean
  changedElsewhere(): boolean
  close(): void
}

/** Return value of `nextDueWatch`. */
export interface NextDueWatch {
  watchId?: number
  nextWakeDelayMs?: number
  settled: boolean
}

/** Options for `Database.open` / `Database.openAsync`. */
export interface OpenOptions {
  readOnly?: boolean
  schema?: Schema
  /** `"deferred"` (default, watermarked background builds) or `"eager"` (build inline on setSchema). */
  buildPolicy?: string
  watchTurnSliceMs?: number
  /**
   * Test-only journal segment retention cap forwarded to `hardwood::Options::feed_cap_segments`
   * (`api-decisions.md` §5, §14).
   */
  unsafeTestFeedCapSegments?: number
  /** Test-only no-sync mode forwarded to `hardwood::Options::test_no_sync` (`api-decisions.md` §6). */
  unsafeTestNoSync?: boolean
}

/** Options for `Database.queryAsync`. */
export interface QueryAsyncOptions {
  /** An `AbortSignal`. Stops the query when it aborts. The promise then rejects with `CANCELLED`, with the signal's `reason` as `cause`. */
  signal?: { readonly aborted: boolean; readonly reason?: unknown; addEventListener(type: 'abort', listener: () => void): void; removeEventListener(type: 'abort', listener: () => void): void }
}

/** Return value of `trackedWatchesChanged`. */
export interface TrackedWatchCheck {
  /** The watches that may read something else now, in the order they were asked about. */
  changed: Array<number>
  /** The other watches would read the same as before at this commit. */
  commit: number
}

/**
 * Options for `Database.transact` and `Database.transactWithReceipt`.
 *
 * Blocking `waitDurable` is intentionally omitted from the Node binding (`apack-state#187` §4):
 * JavaScript callers never block the JS thread on a sync and instead `await admin.waitDurable(...)`.
 */
export interface TransactOptions {
  /**
   * Whether registered `beforeCommit` hooks run when the outermost transaction commits (default `true`).
   * Only the outermost can set it to `false`.
   */
  runBeforeCommit?: boolean
  /**
   * When `true`, runs against ONE zero-hop pinned read-only snapshot (`Database::read_scoped`)
   * without opening a write unit or hopping to the writer thread (default `false`).
   */
  readOnly?: boolean
  /**
   * Optional commit sequence that must still be held in database history under the writer lock
   * before the callback executes. If recovery lost that commit, aborts before running the
   * callback with `DURABILITY_LOST`. Cannot be combined with `readOnly: true` or nested transactions.
   */
  holds?: number
}

/** Watch throttling & delivery mode policy for `registerWatch`. */
export interface WatchPolicyOptions {
  /** `"declarative"` (default, 128-bit result dedup) or `"imperative"` (always deliver on invalidation). */
  mode?: string
  minGapMs?: number
  adaptiveMultiplier?: number
}

/** Return value of `registerWatch`. */
export interface WatchRegistration {
  watchId: number
  answer: QueryAnswer
}

/** Return value of `rerunWatch`. */
export interface WatchRerun {
  answer: QueryAnswer
  changed: boolean
}
