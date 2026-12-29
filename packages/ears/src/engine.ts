/// <reference lib="esnext.disposable" />
import type {
  BatchResult,
  CheckReport,
  DatabaseStats,
  DumpReport,
  IndexStatus,
  OpenReport,
  RelationRow,
  RetainedVectors,
  Schema,
  SchemaChange,
  TransactOptions,
} from 'elmdb';
import { createBatchWriter, encodeBatch, observeRejection, runSyncCallback, type SyncCallback, type BatchWriter, type LinkOptions } from './batch.ts';
import {
  CursorToken,
  CursorUnitTracker,
  type ChangedEntities,
  type ChangedPosition,
  type CursorAdvanceInput,
  type DurabilityState,
  type SettledDurability,
} from './cursors.ts';
import type { CommitDelta, EarsDatabase, EdgeDirection, TransactReceipt } from './database.ts';
import { EarsError, isEarsError, isFatalHandleError, reportUnhandled, toEarsError } from './errors.ts';
import type { EarsOperationObserver } from './observer.ts';
import {
  AUTO_MAINTAIN_KEYS,
  CAUGHT_UP_KEYS,
  checkOptions,
  ENGINE_KEYS,
  GET_EDGES_KEYS,
  readTargetId,
  TRANSACT_KEYS,
  WARN_KEYS,
} from './options.ts';
import { createQueryRoot, type EmbeddingVector, type EntityRow, type QueryRoot } from './query.ts';
import { TimerSlot } from './timer.ts';
import {
  createSystemClock,
  isPassingReadFailure,
  nextBackoffMs,
  WatchGroup,
  WatchPump,
  type AfterClock,
  type CrossProcessWakeSource,
  type EarsClock,
  type EarsWarnOptions,
  type Maintainer,
  type MaintenanceWork,
  type WatchController,
  DEFAULT_TURN_SLICE_MS,
} from './watch.ts';

/**
 * Synchronous hook invoked inside a native nested savepoint before a commit finalizes.
 *
 * - Throw any error to abort the entire commit atomically (`HOOK_ABORTED`).
 * - Return `void`/`undefined` to allow the commit as-is.
 * - Return a `(batch: BatchWriter) => void` callback or an encoded `Uint8Array` to apply derived writes
 *   in the same savepoint cascade.
 */
export type BeforeCommitHook = (
  delta: CommitDelta,
) => void | Uint8Array | ((batch: BatchWriter) => void);

/** Options for `EarsEngine.getEdges`. One that holds `undefined` counts as left out, except `targetId`. */
export interface GetEdgesOptions {
  /** The kind of relation. Default: every kind. */
  readonly relKind?: string;
  /** Whether the relations leave the entity, arrive at it, or either. Default: `'out'`. */
  readonly dir?: EdgeDirection;
  /** The entity at the other end. Default: any. `undefined` throws, since it may be an ID that wasn't found. */
  readonly targetId?: string;
}

/**
 * Options configuring optional cooperative background maintenance on `createEarsEngine`.
 *
 * Maintenance looks for work when the engine is created and after every commit through the same database handle, by this
 * engine, another one or the handle itself. It also does when it hears that another handle or process committed, which
 * `crossProcessWake` tells it. Where that is `false`, `admin.changedElsewhere()` and `watches.catchUpCrossProcess()` do.
 * It waits from the replacement of the database until `admin.adoptReplacement()`.
 */
export interface AutoMaintainOptions {
  /** Cooperative delay (ms) between consecutive active maintenance slices (default `16`). */
  readonly activeDelayMs?: number;
  /**
   * Optional periodic idle polling interval (ms); defaults to `0` (purely commit-driven, zero idle timers).
   * This timer does not keep the process alive. Nor do the slices for work that another process left.
   */
  readonly idleIntervalMs?: number;
  /** Maximum entities / items processed per `driveBackgroundWork` slice (default `64`). */
  readonly maxEntities?: number;
  /**
   * Called when a background maintenance slice fails. Defaults to `console.error`. It is tried again after 50 ms, and
   * after twice as long each time up to 30 s, but no later than `idleIntervalMs` if that is set. A commit on the handle
   * makes it try after `activeDelayMs`. These timers do not keep the process alive.
   */
  readonly onError?: (error: EarsError) => void;
}

/** Options for `createEarsEngine`. */
export interface CreateEarsEngineOptions {
  /** The open database, such as from `openDatabase()`. */
  readonly database: EarsDatabase;
  /** Time and timers for watches and maintenance. Default: the system's. */
  readonly clock?: EarsClock | AfterClock;
  /** Called with the error of a watch that has no `onError` of its own. Defaults to `console.error`. */
  readonly onWatchError?: (error: EarsError) => void;
  /** Optional synchronous operation observer (zero overhead when omitted). */
  readonly observer?: EarsOperationObserver;
  /** How long (ms) watches run in one turn of the event loop before the rest waits for the next (default `8`). */
  readonly watchTurnSliceMs?: number;
  /** Optional cooperative background maintenance scheduler (disabled by default; stops cleanly on `close()`). */
  readonly autoMaintain?: AutoMaintainOptions;
  /**
   * What wakes this engine's watches and its `autoMaintain` when another process commits, subscribed to only while there
   * are watches or `autoMaintain` is on. Defaults to the database's own notification; `false` turns it off, and
   * `watches.catchUpCrossProcess()` then asks for them. A read-only database has a default only if it was opened by
   * `openDatabase` or `openEngine`.
   */
  readonly crossProcessWake?: CrossProcessWakeSource | false;
  /** Optional diagnostic warning sinks (`unindexedWalk`, `slowWatch`; zero overhead when omitted). */
  readonly warn?: EarsWarnOptions;
}

/** Handle returned by closure-based `engine.watch(read, heard)` (`api-decisions.md` §13). Supports `using`. */
export interface ClosureWatchHandle {
  /** Stops this watch immediately and cancels any scheduled rerun timer. */
  stop(): void;
  /**
   * Waits for delivery or proof that the read is unchanged through the commit observed at the call.
   * A failed read rejects the barrier. Stopping or closing releases it. Pass `{ soon: true }` to run sooner.
   */
  caughtUp(options?: { readonly soon?: boolean }): Promise<void>;
  /** As `stop()`. */
  [Symbol.dispose](): void;
}

/** Administrative, schema evolution, and maintenance operations on an `EarsEngine`. */
export interface EarsAdmin {
  /** The directory of the database. */
  readonly path: string;
  /** Whether it was opened with `readOnly: true`. */
  readonly readOnly: boolean;
  /**
   * Has `restored` when a crash had cut a write short: `restored.sequence` is the commit that the database came back to.
   */
  readonly openReport: OpenReport;
  /** Makes `schema` the whole schema. Types, fields and relations it leaves out are archived, with their data. */
  setSchema(schema: Schema): SchemaChange;
  /** Adds what `partial` names to the schema, and archives nothing. */
  declare(partial: Schema): SchemaChange;
  /** The current schema. */
  getSchema(): Schema;
  /**
   * Renames a type and keeps its data. With `rewriteIds`, the ID `Old-1` becomes `New-1` as well. Returns the new
   * `schemaEpoch` of `stats()`.
   */
  renameType(oldType: string, newType: string, rewriteIds?: boolean): number;
  /** Renames a field and keeps its data. Returns the new `schemaEpoch` of `stats()`. */
  renameField(typeName: string, oldField: string, newField: string): number;
  /** Renames a relation and keeps its data. Returns the new `schemaEpoch` of `stats()`. */
  renameRelation(oldRel: string, newRel: string): number;
  /** Deletes the entities of an archived type for good. Returns how many there were. */
  purgeArchived(typeName: string): number;
  /**
   * Embeddings kept for vector indexes that are no longer declared. They come back when an index with the same type,
   * name and dimensions is declared again, and take up space until then.
   */
  retainedVectors(): RetainedVectors[];
  /**
   * Permanently deletes the embeddings that `retainedVectors()` lists for one index, and returns how many there were.
   * The embeddings of a declared index are never touched.
   */
  purgeRetainedVectors(typeName: string, indexName: string): number;
  /**
   * Does a slice of the pending index work, on up to `maxEntities` entities. Returns whether there is more.
   * `autoMaintain` calls this for you.
   */
  driveBackgroundWork(maxEntities?: number): boolean;
  /** Makes every commit so far durable, without doing pending index work. */
  sync(): void;
  /** As `sync()`, off the calling thread. */
  syncAsync(): Promise<void>;
  /** Does all pending index work, and makes every commit so far durable. */
  flush(): void;
  /** As `flush()`, off the calling thread. */
  flushAsync(): Promise<void>;
  /** Compares an index, or every one, with the entities it is built from. */
  check(indexName?: string): CheckReport;
  /** As `check()`, on Node's worker pool. */
  checkAsync(indexName?: string): Promise<CheckReport>;
  /** Builds an index, or every one, again from the entities. */
  rebuild(indexName?: string): void;
  /** As `rebuild()`, on another thread. It writes, so other writes wait for it. */
  rebuildAsync(indexName?: string): Promise<void>;
  /**
   * Counts and sizes of the database, and in `backgroundFailures` what its background work keeps failing with.
   * `typeCounts` counts trashed entities too, as `query.of(type, { includeTrashed: true }).count()` does. Without that
   * option `count()` leaves them out.
   */
  stats(): DatabaseStats;
  /** The state of every index. */
  indexStatus(): IndexStatus[];
  /**
   * Copies the database, as of now, to a new directory. With `overwriteBackup` it replaces the backup that is there.
   */
  backup(targetDir: string, overwriteBackup?: boolean): void;
  /** As `backup()`, on Node's worker pool. */
  backupAsync(targetDir: string, overwriteBackup?: boolean): Promise<void>;
  /** Writes the whole database to a JSON file, which `loadDump()` reads. */
  dump(targetFile: string): DumpReport;
  /** Non-syncing read-only durability query (`'durable' | 'not_yet' | 'lost'`). */
  durable(seq: number): DurabilityState;
  /** Asynchronous off-thread durability wait resolving to `{ state: 'durable', durableSeq }` or `{ state: 'lost' }`. */
  waitDurable(seq: number): Promise<SettledDurability>;
  /**
   * Bounded entity change-feed reader (`api-decisions.md` §14): the entities of `types` that changed after `position`, up
   * to `limit` of them. `ChangedEntities` says how a copy outside the database stays right after a crash.
   */
  changedSince(types: readonly string[], position: ChangedPosition, limit: number): ChangedEntities;
  /** Reads a named projection cursor and mints an opaque, deeply frozen `CursorToken`. */
  cursor(name: string): CursorToken;
  /** Atomically advances (or creates) a projection cursor using a `CursorToken` read in the active unit. */
  advanceCursor(token: CursorToken, value: CursorAdvanceInput): void;
  /** Resets (removes) a named projection cursor cleanly. */
  resetCursor(name: string): void;
  /** Atomically replaces this open database in place with `sourceDir` and refreshes watches. */
  replaceWith(sourceDir: string): void;
  /** Empties all data in place while preserving the declared schema and refreshing watches. */
  clear(): void;
  /** Subscribes a listener invoked when another process commits (even with zero live watches). */
  onFoundElsewhere(listener: () => void): () => void;
  /** Refreshes watches and reports external changes or a gap in retained history once. */
  changedElsewhere(): boolean;
  /** Returns the replacement epoch if another process replaced/cleared/reset the database, else `undefined`. */
  replacedElsewhere(): number | undefined;
  /** Adopts an external replacement epoch, clearing the `DATA_REPLACED` write fence if still current. */
  adoptReplacement(epoch: number): boolean;
  /**
   * Stops all query and closure watches registered on this `EarsEngine` instance without closing
   * the underlying database or affecting watches on sibling `EarsEngine` instances. Cancels armed
   * timers, untracks read sets, and resolves pending `caughtUp()` / `settledAsync()` / `onSettled()`
   * waiters synchronously (including when called mid-flush inside a watch callback). New watches
   * may still be registered afterward while the database remains open.
   */
  stopWatches(): void;
  /** Closes the database, for every engine on it. */
  close(): void;
}

/**
 * Primary instance-scoped EARS engine handle wrapping an `EarsDatabase`.
 *
 * Holds zero module-level state: every write, query, hook, and watch is scoped strictly to this instance.
 */
export interface EarsEngine {
  /** Queries, starting from `query.of(typeName)`. */
  readonly query: QueryRoot;
  /** Drives and inspects the engine's watches. */
  readonly watches: WatchController;
  /** The schema, maintenance, backups, the change feed and `close()`. */
  readonly admin: EarsAdmin;

  /** The entity with this ID, trashed or not, or `null`. */
  get(id: string): EntityRow | null;
  /** One field of an entity: `null` if that is its value, `undefined` if there is no such entity or value. */
  getField(id: string, field: string): unknown;
  /** The relations of an entity. Default: those that leave it. */
  getEdges(id: string, opts?: GetEdgesOptions): RelationRow[];

  /** Creates an entity and returns its ID, which is generated unless `externalId` gives one. */
  create(typeName: string, fields: Record<string, unknown>, externalId?: string): string;
  /**
   * Changes the fields that `fields` names. `null` is stored as a value, and a field that holds `undefined` is left as
   * it is.
   */
  patch(id: string, fields: Record<string, unknown>): BatchResult;
  /**
   * Creates the entity `row.id` with the other fields of `row`, or changes those fields if it exists. Fields that `row`
   * does not name stay as they are.
   */
  upsert(typeName: string, row: { readonly id: string } & Record<string, unknown>): BatchResult;
  /** Removes these fields. Only optional ones can be removed. */
  unset(id: string, fields: readonly string[]): BatchResult;
  /** Hides an entity from queries until `restore()`. `get()` still returns it, with `trashed: true`. */
  trash(id: string): BatchResult;
  /** Takes an entity out of the trash. */
  restore(id: string): BatchResult;
  /** Deletes an entity for good, together with its relations. */
  destroy(id: string): BatchResult;
  /**
   * Adds a relation from `sourceId` to `targetId`. With `manyToMany` each call adds one more. Otherwise a second one
   * between the same two throws `RELATION_ALREADY_EXISTS`.
   */
  link(sourceId: string, relKind: string, targetId: string, opts?: LinkOptions): BatchResult;
  /** Removes the `relKind` relations from `sourceId` to `targetId`. A missing or undefined argument throws; `unlinkAll` is the wide form. */
  unlink(sourceId: string, relKind: string, targetId: string): BatchResult;
  /** Removes every relation leaving `sourceId`, of every kind. Relations that point at it stay. */
  unlinkAll(sourceId: string): BatchResult;
  /** Removes every `relKind` relation leaving `sourceId`. An undefined `relKind` throws. */
  unlinkAll(sourceId: string, relKind: string): BatchResult;
  /** Sets the vectors of an entity in a vector index, in place of those it had. */
  setEmbeddings(indexName: string, id: string, vectors: ReadonlyArray<EmbeddingVector>): void;

  /** Executes a synchronous multi-operation atomic batch in a single `elmdb-wire` FFI crossing. */
  batch(fn: (batch: BatchWriter) => void): BatchResult;
  /** Executes a pre-encoded `elmdb-wire` binary batch directly. */
  executeWireBatch(payload: Uint8Array): BatchResult;

  /**
   * Executes a strictly-synchronous read-only callback against ONE pinned MVCC snapshot with zero
   * writer-thread hops (or joins an active `transact()` for RYOW).
   *
   * Works on both writable and `readOnly: true` databases without touching write-unit state.
   */
  read<T>(fn: SyncCallback<T>): T;
  /**
   * Executes a strictly-synchronous callback inside a write transaction (or native savepoint when nested).
   *
   * - Reads (`get`, `getField`, `getEdges`, `query`, `getCounter`) and writes see all uncommitted writes immediately (RYOW).
   * - Throwing rolls back this transaction (or nested savepoint only, preserving outer writes).
   * - Returning a Promise or thenable aborts immediately with `EarsError('ASYNC_CALLBACK_FORBIDDEN')`.
   * - `beforeCommit` hooks run once, on the outermost commit, unless that one has `{ runBeforeCommit: false }`.
   */
  transact<T>(fn: SyncCallback<T>, opts?: TransactOptions): T;
  /**
   * Executes `fn` inside a transaction (or nested savepoint) and returns `{ value, seq, readSeq, durable }`,
   * where `seq` is the exact committed sequence (`null` on zero-write units or nested savepoints) and
   * `readSeq` is the exact snapshot sequence read by the unit (durability barrier: `seq ?? readSeq`).
   */
  transactWithReceipt<T>(fn: SyncCallback<T>, opts?: TransactOptions): TransactReceipt<T>;
  /** Returns the latest commit without allocating `DatabaseStats`. Read-only handles refresh their snapshot. */
  lastCommit(): number;
  /** Atomically increments and returns the named persistent counter (`1, 2, 3, ...`), participating in `transact()`. */
  nextCounter(name: string): number;
  /** Reads the current value of the named persistent counter (`0` if unset), with RYOW inside `transact()`. */
  getCounter(name: string): number;
  /** Sets the named persistent counter (e.g. preserving imported high-water marks), participating in `transact()`. */
  setCounter(name: string, value: number): void;

  /**
   * Registers a synchronous engine-native `beforeCommit` hook.
   * Pass `null` for `typeNames` to subscribe to all entity/edge mutations.
   * Returns an idempotent unsubscribe function.
   */
  beforeCommit(typeNames: readonly string[] | null, callback: BeforeCommitHook): () => void;
  /**
   * Subscribes a closure-based view watch delivering `(value, commit)` after each committing change
   * with a per-watch `caughtUp({ soon })` barrier (`api-decisions.md` §13). The watches that a commit touches run in one
   * turn of the event loop, as far as `watchTurnSliceMs` goes. If the database itself fails a read, as with `IO`, it is
   * tried again after 50 ms, and then after twice as long each time, up to 30 s. What else a read throws is not: it runs
   * again with the next commit.
   */
  watch<T>(read: SyncCallback<T>, heard: (value: T, commit: number) => void): ClosureWatchHandle;
}

const TYPED_ARRAY_PROTO = Object.getPrototypeOf(Uint8Array.prototype) as object;
const TYPED_ARRAY_TAG_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, Symbol.toStringTag)?.get;
const TYPED_ARRAY_BUFFER_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'buffer')?.get;
const TYPED_ARRAY_BYTE_OFFSET_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'byteOffset')?.get;
const TYPED_ARRAY_BYTE_LENGTH_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'byteLength')?.get;

function asRealUint8Array(value: unknown): Uint8Array | null {
  if (
    value === null
    || typeof value !== 'object'
    || !TYPED_ARRAY_TAG_GETTER
    || !TYPED_ARRAY_BUFFER_GETTER
    || !TYPED_ARRAY_BYTE_OFFSET_GETTER
    || !TYPED_ARRAY_BYTE_LENGTH_GETTER
  ) {
    return null;
  }
  try {
    if (TYPED_ARRAY_TAG_GETTER.call(value) !== 'Uint8Array') return null;
    const buffer = TYPED_ARRAY_BUFFER_GETTER.call(value) as ArrayBufferLike;
    const byteOffset = TYPED_ARRAY_BYTE_OFFSET_GETTER.call(value) as number;
    const byteLength = TYPED_ARRAY_BYTE_LENGTH_GETTER.call(value) as number;
    return new Uint8Array(buffer, byteOffset, byteLength);
  } catch {
    return null;
  }
}

/** Reads the `u32 LE` op count at byte offset `4..8` of an `EWB1` binary wire batch frame. */
function wireBatchOpCount(payload: Uint8Array): number {
  const real = asRealUint8Array(payload);
  if (
    real === null
    || real.byteLength < 8
    || real[0] !== 0x45
    || real[1] !== 0x57
    || real[2] !== 0x42
    || real[3] !== 0x31
  ) {
    return 0;
  }
  const view = new DataView(real.buffer, real.byteOffset, real.byteLength);
  return view.getUint32(4, true);
}

const HNSW_COMPACT_TOMBSTONE_RATIO = 0.25;

function hasPendingIndexMaintenance(statuses: readonly IndexStatus[]): boolean {
  for (const st of statuses) {
    if (st.state === 'building' || st.state === 'rebuilding') return true;
    if (st.pendingCount !== null && st.pendingCount > 0) return true;
    if (st.tombstoneRatio !== null && st.tombstoneRatio >= HNSW_COMPACT_TOMBSTONE_RATIO) return true;
    if (st.rankResidualL1 !== null && st.rankResidualL1 > 0) return true;
  }
  return false;
}

function changesIndexes(change: SchemaChange): boolean {
  return change.addedIndexes.length > 0 || change.removedIndexIds.length > 0;
}

// Multiple engines may share one native database. Keep the savepoint stack
// and watch ID allocator with that database, while tokens stay wrapper-owned.
const databaseState = Symbol.for('@elmdb/ears/databaseState');
interface DatabaseState {
  nextWatchId: number;
  readonly cursors: CursorUnitTracker;
  readonly watches: WatchGroup;
  tracksTransactions: boolean;
  owner?: WatchPump | undefined;
  scopeDepth: number;
  afterScope?: Array<() => void> | undefined;
  maintenanceOwner?: EarsDatabase;
  /** What tells the handle's engines of other processes' writes, where the handle cannot itself */
  wake?: CrossProcessWakeSource | undefined;
}

function stateFor(database: object & { [databaseState]?: DatabaseState }): DatabaseState {
  const existing = database[databaseState];
  if (existing !== undefined) return existing;
  const state: DatabaseState = {
    nextWatchId: 1,
    cursors: new CursorUnitTracker(),
    watches: new WatchGroup(),
    tracksTransactions: false,
    scopeDepth: 0,
  };
  if (!Object.isExtensible(database)) {
    throw new EarsError('INVALID_ARGUMENT', 'attach an engine before sealing the database handle');
  }
  Object.defineProperty(database, databaseState, { value: state });
  return state;
}

// Options can contain getters that invoke the database. Read each option
// exactly once, while those accesses still belong to the caller's scope.
function normalizeTransactOptions(opts?: TransactOptions | null): TransactOptions | undefined {
  if (opts == null) return undefined;
  checkOptions(opts, TRANSACT_KEYS, 'transact() options');
  const { runBeforeCommit, readOnly, holds } = opts;
  const normalized: TransactOptions = {};
  if (runBeforeCommit !== undefined) normalized.runBeforeCommit = runBeforeCommit;
  if (readOnly !== undefined) normalized.readOnly = readOnly;
  if (holds !== undefined) normalized.holds = holds;
  return normalized;
}

// Reads and lazy transactions can both pin the head. Share the outer
// boundary across engines and raw calls, even when a callback aborts.
function inScope<T>(state: DatabaseState, run: () => T): T {
  state.scopeDepth++;
  try {
    return run();
  } finally {
    if (--state.scopeDepth === 0 && state.afterScope) {
      const callbacks = state.afterScope;
      state.afterScope = undefined;
      for (const callback of callbacks) callback();
    }
  }
}

/**
 * The wake source of an engine that is given none: the handle's own notification of other processes' writes, or what was
 * left with the handle because it has none.
 */
function defaultWake(db: EarsDatabase): CrossProcessWakeSource {
  return {
    subscribe(onWake) {
      const { wake } = stateFor(db);
      if (wake !== undefined) return wake.subscribe(onWake);
      let active = true;
      const subId = db.registerFoundElsewhere(() => {
        if (active) onWake();
      });
      return () => {
        if (!active) return;
        active = false;
        try {
          db.unregisterFoundElsewhere(subId);
        } catch {
          // Best-effort if database was already closed.
        }
      };
    },
  };
}

/** `source` for several parts of one engine, with one subscription, since a source may have room for only one. */
function shareWake(source: CrossProcessWakeSource): CrossProcessWakeSource {
  const listeners = new Set<() => void>();
  let unsubscribe: (() => void) | undefined;
  return {
    subscribe(onWake) {
      listeners.add(onWake);
      if (listeners.size === 1) {
        try {
          unsubscribe = source.subscribe(() => {
            for (const listener of [...listeners]) listener();
          });
        } catch (error) {
          listeners.delete(onWake);
          throw error;
        }
      }
      return () => {
        if (!listeners.delete(onWake) || listeners.size > 0) return;
        const end = unsubscribe;
        unsubscribe = undefined;
        end?.();
      };
    },
  };
}

/**
 * Observe committed native writes once per handle. A nested savepoint has
 * no commit sequence and must leave notification to the enclosing unit.
 * `wake` is for a handle with no notification of its own of other processes' writes.
 */
export function prepareNativeDatabase(db: EarsDatabase, wake?: CrossProcessWakeSource): EarsDatabase {
  const state = stateFor(db);
  if (wake !== undefined) state.wake = wake;
  if (state.tracksTransactions) return db;
  const { read, readTrackedWatch, transact, transactWithReceipt, executeWireBatch, purgeArchived, stopWatches, close } = db;
  db.read = fn => inScope(state, () => read.call(db, fn));
  db.readTrackedWatch = (id, fn) => inScope(state, () => readTrackedWatch.call(db, id, fn));
  db.transactWithReceipt = (fn, opts) => {
    const normalized = normalizeTransactOptions(opts);
    const receipt = inScope(state, () => transactWithReceipt.call(db, fn, normalized));
    // A wrapper-owned outer unit notifies after unwinding its local txnDepth.
    if (!state.owner && receipt.seq !== null) {
      state.watches.notifyMutation();
      state.watches.notifyMaintainers('written');
    }
    return receipt;
  };
  db.transact = (fn, opts) => {
    const normalized = normalizeTransactOptions(opts);
    // A read receipt would subscribe an enclosing tracked read to the global head.
    return normalized?.readOnly === true
      ? inScope(state, () => transact.call(db, fn, normalized))
      : db.transactWithReceipt(fn, normalized).value;
  };
  db.executeWireBatch = payload => {
    const result = inScope(state, () => executeWireBatch.call(db, payload));
    if (result.commitSeq !== null) {
      state.watches.notifyMutation();
      state.watches.notifyMaintainers('written');
    }
    return result;
  };
  // Standalone mutators have no transaction receipt. Dispatch only after a
  // successful call and leave savepoints to the outer receipt.
  function standalone<Args extends unknown[], Result>(
    mutate: (...args: Args) => Result,
    { changed = () => true, leavesWork = () => true }: {
      readonly changed?: (result: Result) => boolean;
      readonly leavesWork?: (result: Result) => boolean;
    } = {},
  ): (...args: Args) => Result {
    return (...args) => {
      const standalone = state.watches.listening && !db.inUnit();
      const result = mutate.apply(db, args);
      if (standalone && changed(result)) {
        state.watches.notifyMutation();
        if (leavesWork(result)) state.watches.notifyMaintainers('written');
      }
      return result;
    };
  }
  // No index holds a counter or a cursor.
  db.nextCounter = standalone(db.nextCounter, { leavesWork: () => false });
  db.setCounter = standalone(db.setCounter, { leavesWork: () => false });
  db.resetCursor = standalone(db.resetCursor, { changed: existed => existed, leavesWork: () => false });
  db.clear = standalone(db.clear);
  db.reset = standalone(db.reset);
  db.replaceWith = standalone(db.replaceWith);
  db.setSchema = standalone(db.setSchema);
  db.declareSchema = standalone(db.declareSchema, { leavesWork: changesIndexes });
  // A nonempty purge runs commit hooks, just like a standalone batch. An empty one can still change the schema, since it
  // releases the definition of the type.
  db.purgeArchived = standalone((typeName: string) => inScope(state, () => purgeArchived.call(db, typeName)));
  db.purgeRetainedVectors = standalone(db.purgeRetainedVectors);
  // Maintenance can dirty native watches before failing. Preserve the
  // existing finally notification, including calls through the raw handle.
  function maintenance<Args extends unknown[], Result>(
    mutate: (...args: Args) => Result,
    leavesWork = false,
  ): (...args: Args) => Result {
    return (...args) => {
      const standalone = state.watches.listening && !db.inUnit();
      try { return mutate.apply(db, args); }
      finally {
        if (standalone) {
          state.watches.notifyMutation();
          if (leavesWork) state.watches.notifyMaintainers('written');
        }
      }
    };
  }
  function asyncMaintenance<Args extends unknown[]>(
    mutate: (...args: Args) => Promise<void>,
  ): (...args: Args) => Promise<void> {
    return (...args) => mutate.apply(db, args).finally(() => state.watches.notifyMutation());
  }
  db.driveBackgroundWork = maintenance(db.driveBackgroundWork);
  db.flush = maintenance(db.flush);
  db.flushAsync = asyncMaintenance(db.flushAsync);
  db.rebuild = maintenance(db.rebuild);
  db.rebuildAsync = asyncMaintenance(db.rebuildAsync);
  state.maintenanceOwner = db;
  db.renameType = maintenance(db.renameType, true);
  db.renameField = maintenance(db.renameField, true);
  db.renameRelation = maintenance(db.renameRelation, true);
  db.setEmbeddings = maintenance(db.setEmbeddings, true);
  // These read what another handle or process committed, which may have left work for its indexes.
  const { changedElsewhere, catchUpCrossProcess, adoptReplacement } = db;
  db.changedElsewhere = () => {
    const found = changedElsewhere.call(db);
    if (found) state.watches.notifyMaintainers('found');
    return found;
  };
  db.catchUpCrossProcess = nowMs => {
    const dirtied = catchUpCrossProcess.call(db, nowMs);
    state.watches.notifyMaintainers('found');
    return dirtied;
  };
  db.adoptReplacement = epoch => {
    const adopted = adoptReplacement.call(db, epoch);
    if (adopted) state.watches.notifyMaintainers('found');
    return adopted;
  };
  db.stopWatches = () => {
    stopWatches.call(db);
    state.watches.stopWatches();
  };
  db.close = () => {
    try {
      close.call(db);
    } catch (error) {
      const { code } = toEarsError(error);
      if (code !== 'INVALID_ARGUMENT' && code !== 'READ_ONLY') state.watches.close();
      throw error;
    }
    state.watches.close();
  };
  state.tracksTransactions = true;
  return db;
}

/** Creates an instance-scoped EARS engine over an open `EarsDatabase`. */
export function createEarsEngine(options: CreateEarsEngineOptions): EarsEngine {
  checkOptions(options, ENGINE_KEYS, 'createEarsEngine() options');
  checkOptions(options.autoMaintain, AUTO_MAINTAIN_KEYS, 'autoMaintain', { path: 'autoMaintain' });
  checkOptions(options.warn, WARN_KEYS, 'warn', { path: 'warn' });
  const db = options.database;
  const clock = options.clock ?? createSystemClock();
  const observer = options.observer;
  let txnDepth = 0;
  let hookDepth = 0;
  const shared = stateFor(db);
  // Direct elmdb.Database.open() handles have the same native transaction
  // entrypoints as openDatabase(). Custom ports retain their own methods.
  if (!shared.tracksTransactions && typeof db.cursorReadReceipt === 'function') {
    prepareNativeDatabase(db);
  }
  const cursors = shared.cursors;
  const runTransaction = <T>(fn: () => T): T => shared.tracksTransactions ? fn() : cursors.run(fn);
  const runBatchOrPurge = <T>(fn: () => T): T => shared.tracksTransactions
    ? fn()
    : inScope(shared, () => cursors.hasActiveUnit ? fn() : cursors.run(fn));
  const ownedTokens = new WeakSet<CursorToken>();
  const isInWriteTxn = (): boolean => {
    if (txnDepth > 0 || hookDepth > 0) return true;
    try {
      return db.inUnit();
    } catch {
      return false;
    }
  };
  interface ClosureBarrier {
    readonly target: number;
    readonly soon: boolean;
    readonly resolve: () => void;
    readonly reject: (error: EarsError) => void;
  }
  interface ClosureWatchEntry {
    readonly watchId: number;
    hasTracked: boolean;
    dirty: boolean;
    running: boolean;
    /** Its timer waits out a failure of its last read. */
    retrying: boolean;
    stopped: boolean;
    lastCommit: number;
    readonly timer: TimerSlot;
    readonly waiters: Set<ClosureBarrier>;
    readonly run: () => void;
  }
  const closureWatches = new Set<ClosureWatchEntry>();
  /** Those that a timer is to run, the one that has waited longest first. */
  const waitingClosures = new Set<ClosureWatchEntry>();
  let closureWatchesClosed = false;
  const turnSliceMs = options.watchTurnSliceMs ?? DEFAULT_TURN_SLICE_MS;

  const readMonotonic = (): number | null => {
    try {
      const v = typeof clock.monotonic === 'function' ? clock.monotonic() : clock.now();
      return typeof v === 'number' && Number.isFinite(v) ? v : null;
    } catch {
      return null;
    }
  };

  /**
   * Runs `due`, and in the same turn the others that wait, so that nothing is drawn in between that has a commit in one
   * view and lacks it in another. Those that the turn has no time left for let other work go first, and are the first of
   * a later turn.
   */
  const runClosureTurn = (due: ClosureWatchEntry): void => {
    const start = readMonotonic();
    const others = [...waitingClosures].filter(entry => entry !== due);
    due.run();
    let isOver = false;
    for (const entry of others) {
      if (!entry.timer.armed) continue;
      const now = readMonotonic();
      isOver ||= start !== null && now !== null && now - start >= turnSliceMs;
      entry.timer.cancel();
      if (isOver) scheduleClosureWatch(entry, 0);
      else entry.run();
    }
  };

  const scheduleClosureWatch = (entry: ClosureWatchEntry, delayMs: 0 | 1): void => {
    if (entry.stopped || closureWatchesClosed) return;
    waitingClosures.add(entry);
    entry.retrying = false;
    entry.timer.arm(delayMs, () => runClosureTurn(entry));
  };

  // Return the shortest delay requested by a barrier still awaiting delivery.
  const settleBarriers = (entry: ClosureWatchEntry, readError?: EarsError): 0 | 1 => {
    let delay: 0 | 1 = 1;
    for (const waiter of entry.waiters) {
      if (entry.lastCommit >= waiter.target) waiter.resolve();
      else if (readError !== undefined) waiter.reject(readError);
      else if (entry.stopped) waiter.resolve();
      else {
        if (waiter.soon) delay = 0;
        continue;
      }
      entry.waiters.delete(waiter);
    }
    return delay;
  };

  /**
   * Asks with one native call which of `entries` would read the same as before, and gives those the commit that this
   * holds for as their `lastCommit`. Returns the others, which have to read again. So do all of them where it cannot
   * ask, as inside a write transaction.
   */
  const withoutClean = (entries: readonly ClosureWatchEntry[]): readonly ClosureWatchEntry[] => {
    if (entries.length === 0) return entries;
    try {
      let isChanged: (entry: ClosureWatchEntry) => boolean;
      let commit: number;
      if (db.readOnly) {
        // A read-only refresh can replay the journal, so only an unchanged snapshot counts as clean.
        const head = commit = db.lastCommit();
        isChanged = entry => entry.lastCommit !== head;
      } else {
        if (isInWriteTxn()) return entries;
        const checked = db.trackedWatchesChanged(entries.map(entry => entry.watchId));
        const changed = new Set(checked.changed);
        commit = checked.commit;
        isChanged = entry => changed.has(entry.watchId);
      }
      const others: ClosureWatchEntry[] = [];
      for (const entry of entries) {
        if (!entry.hasTracked || isChanged(entry)) others.push(entry);
        else entry.lastCommit = commit;
      }
      return others;
    } catch {
      return entries;
    }
  };

  const notifyClosureWatches = (): void => {
    if (closureWatchesClosed || closureWatches.size === 0) return;
    const idle = [...closureWatches].filter(entry => entry.hasTracked && !entry.dirty && !entry.running);
    const clean = new Set(idle);
    for (const entry of withoutClean(idle)) clean.delete(entry);
    for (const entry of clean) settleBarriers(entry);
    // A clock may run a watch at once, and so call this again: only the entries found clean above are skipped.
    for (const entry of [...closureWatches]) {
      if (entry.stopped || clean.has(entry)) continue;
      entry.dirty = true;
      if (!entry.running) {
        scheduleClosureWatch(entry, 1);
      }
    }
  };

  const stopAllClosureWatches = (permanent = false, failure?: EarsError): void => {
    if (permanent) {
      closureWatchesClosed = true;
    }
    for (const entry of closureWatches) {
      entry.stopped = true;
      entry.dirty = false;
      entry.timer.dispose();
      try {
        db.unregisterTrackedWatch(entry.watchId);
      } catch {
        // Best-effort if database was already closed.
      }
      settleBarriers(entry, failure);
    }
    closureWatches.clear();
    waitingClosures.clear();
  };

  const wakeSource = options.crossProcessWake === false ? undefined : shareWake(options.crossProcessWake ?? defaultWake(db));
  const pump: WatchPump = new WatchPump(
    db,
    clock,
    options.onWatchError,
    observer,
    options.watchTurnSliceMs,
    isInWriteTxn,
    wakeSource,
    {
      activeCount: () => closureWatches.size,
      isSettled: () => {
        for (const entry of closureWatches) {
          if (!entry.stopped && (entry.dirty || entry.running)) return false;
        }
        return true;
      },
      onMutation: notifyClosureWatches,
      resumePending: () => {
        if (closureWatchesClosed || closureWatches.size === 0) return;
        for (const entry of closureWatches) {
          if (!entry.stopped && entry.dirty && !entry.running && !entry.timer.armed) {
            scheduleClosureWatch(entry, 0);
          }
        }
      },
      flushSync: () => {
        let ran = 0;
        for (const entry of [...closureWatches]) {
          if (!entry.stopped && entry.dirty && !entry.running && !(entry.retrying && entry.timer.armed)) {
            entry.timer.cancel();
            entry.run();
            ran++;
          }
        }
        return ran;
      },
      stopAll: stopAllClosureWatches,
      inScope: () => shared.scopeDepth > 0,
      ownsOuterUnit: () => shared.owner === pump,
      deferUntilScopeExit: callback => {
        if (shared.scopeDepth === 0) return false;
        (shared.afterScope ??= []).push(callback);
        return true;
      },
    },
    options.warn,
    shared.watches,
  );
  const query = createQueryRoot(db, pump, observer, isInWriteTxn, options.warn?.unindexedWalk);

  // Native handles already dispatch through prepareNativeDatabase. Custom
  // ports still need the owner to announce successful standalone mutations.
  const notifyStandalone = (): void => {
    if (!shared.tracksTransactions && !isInWriteTxn()) pump.notifyMutation();
  };

  // An adapter can wrap the native handle and override maintenance methods.
  // Such calls still need an owner notification, including on partial failures.
  const notifyMaintenance = (): void => {
    if (shared.maintenanceOwner !== db) pump.notifyMutation();
  };

  const autoCfg = options.autoMaintain;
  const activeDelayMs =
    autoCfg?.activeDelayMs !== undefined && Number.isFinite(autoCfg.activeDelayMs)
      ? Math.max(0, Math.floor(autoCfg.activeDelayMs))
      : 16;
  const idleIntervalMs =
    autoCfg?.idleIntervalMs !== undefined && Number.isFinite(autoCfg.idleIntervalMs)
      ? Math.max(0, Math.floor(autoCfg.idleIntervalMs))
      : 0;
  const maintMaxEntities =
    autoCfg?.maxEntities !== undefined && Number.isFinite(autoCfg.maxEntities)
      ? Math.min(Number.MAX_SAFE_INTEGER, Math.max(1, Math.floor(autoCfg.maxEntities)))
      : 64;
  let maintClosed = false;
  let maintRunning = false;
  /** What asked for a slice while one ran. */
  let maintQueued: MaintenanceWork | undefined;
  /** The last slice stopped before all of its work was done. */
  let maintMore = false;
  let maintBackoffMs = 0;
  let maintTimerKind: MaintenanceWork | 'retry' | 'idle' | undefined;
  let unsubscribeMaintainer: (() => void) | undefined;
  const maintTimer = new TimerSlot(clock, error => {
    if (!maintTimer.armed) maintTimerKind = undefined;
    reportMaintenanceError(error);
  });

  const stopMaintainer = (): void => {
    if (maintClosed) return;
    maintClosed = true;
    maintQueued = undefined;
    maintTimerKind = undefined;
    shared.watches.maintainers.delete(maintainer);
    maintTimer.dispose();
    try {
      unsubscribeMaintainer?.();
    } catch {
      // Isolate throwing wake unsubscribe.
    }
  };

  const reportMaintenanceError = (error: unknown): void => {
    const err = toEarsError(error);
    // Every call fails with this until the caller adopts the replacement, which wakes maintenance.
    if (err.code === 'DATA_REPLACED') return;
    if (err.code === 'READ_ONLY' || isFatalHandleError(err.code)) {
      stopMaintainer();
      if (err.code === 'CLOSED' || err.code === 'READ_ONLY') return;
    }
    try {
      if (autoCfg?.onError === undefined) reportUnhandled('autoMaintain failed (its onError would get this instead):', err);
      else autoCfg.onError(err);
    } catch {
      // Isolate the optional error sink from committed writes and future slices.
    }
  };

  // Only one timer runs. A commit on this handle preempts every other wait, so that draining is never starved. One found
  // elsewhere preempts the idle wait alone: others may commit all the time, and must not shorten the wait after a failure.
  const scheduleMaintSlice = (kind: MaintenanceWork | 'retry' | 'idle'): void => {
    if (autoCfg === undefined || maintClosed || shared.watches.closed || db.readOnly) {
      return;
    }
    if (maintTimerKind !== undefined) {
      if (maintTimerKind === 'written' || (kind !== 'written' && !(kind === 'found' && maintTimerKind === 'idle'))) return;
      maintTimer.cancel();
    }
    let delayMs = activeDelayMs;
    if (kind === 'idle') delayMs = idleIntervalMs;
    if (kind === 'retry') {
      delayMs = idleIntervalMs > 0 ? Math.min(maintBackoffMs, idleIntervalMs) : maintBackoffMs;
    }
    maintTimerKind = kind;
    maintTimer.arm(delayMs, () => {
      maintTimerKind = undefined;
      runMaintSlice(kind);
    }, 0, kind !== 'written');
  };

  const runMaintSlice = (kind: MaintenanceWork | 'retry' | 'idle'): void => {
    if (maintClosed || db.readOnly) return;
    if (isInWriteTxn()) {
      scheduleMaintSlice(kind === 'found' ? 'found' : 'written');
      return;
    }
    maintRunning = true;
    maintQueued = undefined;
    let failed = false;
    let drove = false;
    try {
      // Whoever committed elsewhere may maintain the indexes too. A slice takes the write lock, so don't for nothing.
      drove = kind !== 'found' || maintMore || hasPendingIndexMaintenance(db.indexStatus());
      maintMore = false;
      if (drove) maintMore = db.driveBackgroundWork(maintMaxEntities);
      maintBackoffMs = 0;
    } catch (error) {
      failed = toEarsError(error).code !== 'DATA_REPLACED';
      reportMaintenanceError(error);
    } finally {
      maintRunning = false;
      if (drove && !maintClosed) notifyMaintenance();
    }
    // A hook or an observer can commit during the slice.
    const queued = maintQueued as MaintenanceWork | undefined;
    if (failed) {
      maintBackoffMs = nextBackoffMs(maintBackoffMs);
      scheduleMaintSlice('retry');
    } else if (queued === 'written' || (maintMore && kind !== 'found')) {
      scheduleMaintSlice('written');
    } else if (queued === 'found' || maintMore) {
      scheduleMaintSlice('found');
    } else if (idleIntervalMs > 0) {
      scheduleMaintSlice('idle');
    }
  };

  const maintainer: Maintainer = {
    wake(work) {
      if (!maintRunning) scheduleMaintSlice(work);
      else if (maintQueued !== 'written') maintQueued = work;
    },
    stop: stopMaintainer,
  };

  // A native handle also tells of commits itself, through prepareNativeDatabase. Being told twice makes no difference.
  const notifyMaintenanceWork = (work: MaintenanceWork = 'written'): void => {
    shared.watches.notifyMaintainers(work);
  };

  const startMaintainer = (): void => {
    if (db.readOnly || shared.watches.closed) return;
    // A read refuses to give the status of indexes, and to subscribe.
    if (shared.scopeDepth > 0) {
      (shared.afterScope ??= []).push(startMaintainer);
      return;
    }
    shared.watches.maintainers.add(maintainer);
    // On startup, perform an O(1) `indexStatus()` check so pre-existing deferred builds, pending HNSW
    // queues, compaction backlog, or dirty PageRank residuals begin converging immediately — even when
    // `idleIntervalMs === 0`!
    let needsImmediate = false;
    try {
      needsImmediate = hasPendingIndexMaintenance(db.indexStatus());
    } catch (error) {
      reportMaintenanceError(error);
    }
    if (needsImmediate) scheduleMaintSlice('written');
    else if (idleIntervalMs > 0) scheduleMaintSlice('idle');
    if (maintClosed || wakeSource === undefined) return;
    try {
      const unsubscribe = wakeSource.subscribe(() => maintainer.wake('found'));
      if (maintClosed) unsubscribe();
      else unsubscribeMaintainer = unsubscribe;
    } catch (error) {
      reportMaintenanceError(error);
    }
  };
  if (autoCfg !== undefined) startMaintainer();

  // Finishing telemetry happens after a mutation may have committed. A
  // failing observer must not mask the result, the receipt or an abort.
  const observeMutation = observer && ((kind: 'write' | 'unit', ops: number, inUnit: boolean) => {
    const finish = observer.start({ kind, ops, watch: false, inUnit });
    return (result: Parameters<typeof finish>[0]): void => {
      try { finish(result); }
      catch { /* Telemetry is best-effort. */ }
    };
  });

  const runBatchPayload = (payload: Uint8Array, ops = 1): BatchResult => {
    const realPayload = asRealUint8Array(payload);
    const requestBytes = realPayload !== null ? realPayload.byteLength : 0;
    const standaloneOuter = !isInWriteTxn();
    const finish = observeMutation?.('write', ops, !standaloneOuter);
    let result: BatchResult;
    try {
      result = runBatchOrPurge(() => db.executeWireBatch(payload));
    } catch (error) {
      const earsErr = toEarsError(error);
      finish?.({
        outcome: 'error',
        requestBytes,
        responseBytes: 0,
        errorCode: earsErr.code,
      });
      if (standaloneOuter) pump.notifyUnitFinished(false, true);
      throw earsErr;
    }
    if (result.commitSeq !== null) {
      if (!shared.tracksTransactions) pump.notifyMutation();
      notifyMaintenanceWork();
    }
    finish?.({
      outcome: 'ok',
      ...(result.commitSeq !== null && { sequence: result.commitSeq }),
      requestBytes,
      responseBytes: 0,
    });
    return result;
  };

  const batch = (fn: (b: BatchWriter) => void): BatchResult => {
    const writer = createBatchWriter();
    runSyncCallback(
      fn,
      writer,
      'Batch callbacks must be synchronous (Promises and async callbacks are forbidden)',
    );
    return runBatchPayload(writer.encode(), writer.length);
  };

  const admin: EarsAdmin = {
    get path(): string {
      return db.path;
    },
    get readOnly(): boolean {
      return db.readOnly;
    },
    get openReport(): OpenReport {
      try {
        return db.openReport;
      } catch (error) {
        throw toEarsError(error);
      }
    },
    setSchema(schema: Schema): SchemaChange {
      let change: SchemaChange;
      try {
        change = db.setSchema(schema);
      } catch (error) {
        throw toEarsError(error);
      }
      notifyStandalone();
      notifyMaintenanceWork();
      return change;
    },
    declare(partial: Schema): SchemaChange {
      let change: SchemaChange;
      try {
        change = db.declareSchema(partial);
      } catch (error) {
        throw toEarsError(error);
      }
      notifyStandalone();
      if (changesIndexes(change)) notifyMaintenanceWork();
      return change;
    },
    getSchema(): Schema {
      try {
        return db.getSchema();
      } catch (error) {
        throw toEarsError(error);
      }
    },
    renameType(oldType: string, newType: string, rewriteIds?: boolean): number {
      try {
        return db.renameType(oldType, newType, rewriteIds);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyStandalone();
      }
    },
    renameField(typeName: string, oldField: string, newField: string): number {
      try {
        return db.renameField(typeName, oldField, newField);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyStandalone();
      }
    },
    renameRelation(oldRel: string, newRel: string): number {
      try {
        return db.renameRelation(oldRel, newRel);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyStandalone();
      }
    },
    purgeArchived(typeName: string): number {
      try {
        return runBatchOrPurge(() => db.purgeArchived(typeName));
      } catch (error) {
        throw toEarsError(error);
      } finally {
        if (!isInWriteTxn()) {
          notifyStandalone();
          notifyMaintenanceWork();
        }
      }
    },
    retainedVectors(): RetainedVectors[] {
      try {
        return db.retainedVectors();
      } catch (error) {
        throw toEarsError(error);
      }
    },
    purgeRetainedVectors(typeName: string, indexName: string): number {
      try {
        return db.purgeRetainedVectors(typeName, indexName);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyStandalone();
      }
    },
    driveBackgroundWork(maxEntities?: number): boolean {
      let more: boolean;
      try {
        more = db.driveBackgroundWork(maxEntities);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyMaintenance();
      }
      return more;
    },
    sync(): void {
      try {
        db.sync();
      } catch (error) {
        throw toEarsError(error);
      }
    },
    async syncAsync(): Promise<void> {
      try {
        await db.syncAsync();
      } catch (error) {
        throw toEarsError(error);
      }
    },
    flush(): void {
      try {
        db.flush();
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyMaintenance();
      }
    },
    async flushAsync(): Promise<void> {
      try {
        await db.flushAsync();
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyMaintenance();
      }
    },
    check(indexName?: string): CheckReport {
      try {
        return db.check(indexName);
      } catch (error) {
        throw toEarsError(error);
      }
    },
    async checkAsync(indexName?: string): Promise<CheckReport> {
      try {
        return await db.checkAsync(indexName);
      } catch (error) {
        throw toEarsError(error);
      }
    },
    rebuild(indexName?: string): void {
      try {
        db.rebuild(indexName);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyMaintenance();
      }
    },
    async rebuildAsync(indexName?: string): Promise<void> {
      try {
        await db.rebuildAsync(indexName);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        notifyMaintenance();
      }
    },
    stats(): DatabaseStats {
      try {
        return db.stats();
      } catch (error) {
        throw toEarsError(error);
      }
    },
    indexStatus(): IndexStatus[] {
      try {
        return db.indexStatus();
      } catch (error) {
        throw toEarsError(error);
      }
    },
    backup(targetDir: string, overwriteBackup?: boolean): void {
      try {
        db.backup(targetDir, overwriteBackup);
      } catch (error) {
        throw toEarsError(error);
      }
    },
    async backupAsync(targetDir: string, overwriteBackup?: boolean): Promise<void> {
      try {
        await db.backupAsync(targetDir, overwriteBackup);
      } catch (error) {
        throw toEarsError(error);
      }
    },
    dump(targetFile: string): DumpReport {
      try {
        return db.dump(targetFile);
      } catch (error) {
        throw toEarsError(error);
      }
    },
    durable(seq: number): DurabilityState {
      try {
        return db.durable(seq);
      } catch (error) {
        throw toEarsError(error);
      }
    },
    async waitDurable(seq: number): Promise<SettledDurability> {
      try {
        return await db.waitDurable(seq);
      } catch (error) {
        throw toEarsError(error);
      }
    },
    changedSince(types: readonly string[], position: ChangedPosition, limit: number): ChangedEntities {
      try {
        return db.changedSince(types, position, limit);
      } catch (error) {
        throw toEarsError(error);
      }
    },
    cursor(name: string): CursorToken {
      const token = cursors.read(
        name,
        (n) => db.readCursorRaw(n),
        () => (db.inUnit() ? db.lastCommit() : null),
        db.cursorReadReceipt?.bind(db),
      );
      ownedTokens.add(token);
      return token;
    },
    advanceCursor(token: CursorToken, value: CursorAdvanceInput): void {
      if (!ownedTokens.has(token)) {
        throw new EarsError('INVALID_ARGUMENT', 'CursorToken must belong to this engine');
      }
      cursors.advance(token, value, db.readOnly, (n, pin, rev, spec, receipt) => db.advanceCursorRaw(n, pin, rev, spec, receipt));
    },
    resetCursor(name: string): void {
      if (cursors.reset(name, db.readOnly, n => db.resetCursor(n))) notifyStandalone();
    },
    replaceWith(sourceDir: string): void {
      try {
        db.replaceWith(sourceDir);
      } catch (error) {
        throw toEarsError(error);
      }
      notifyStandalone();
      notifyMaintenanceWork();
    },
    clear(): void {
      try {
        db.clear();
      } catch (error) {
        throw toEarsError(error);
      }
      notifyStandalone();
      notifyMaintenanceWork();
    },
    onFoundElsewhere(listener: () => void): () => void {
      if (typeof listener !== 'function') {
        throw new EarsError('INVALID_ARGUMENT', 'onFoundElsewhere listener must be a function');
      }
      let subId: number;
      let active = true;
      try {
        subId = db.registerFoundElsewhere(() => {
          if (!active || shared.watches.closed) return;
          try {
            const result: unknown = listener();
            if (result !== undefined) observeRejection(result, () => {});
          } catch {
            // Isolate user listener errors.
          }
        });
      } catch (error) {
        throw toEarsError(error);
      }
      return () => {
        if (!active) return;
        active = false;
        try {
          db.unregisterFoundElsewhere(subId);
        } catch {
          // Best-effort on already-closed handles.
        }
      };
    },
    changedElsewhere(): boolean {
      let found: boolean;
      try {
        found = db.changedElsewhere();
      } catch (error) {
        throw toEarsError(error);
      }
      if (found) {
        pump.notifyMutation();
        notifyMaintenanceWork('found');
      }
      return found;
    },
    replacedElsewhere(): number | undefined {
      try {
        const epoch = db.replacedElsewhere();
        return epoch === null ? undefined : epoch;
      } catch (error) {
        throw toEarsError(error);
      }
    },
    adoptReplacement(epoch: number): boolean {
      let adopted: boolean;
      try {
        adopted = db.adoptReplacement(epoch);
      } catch (error) {
        throw toEarsError(error);
      }
      if (adopted) {
        pump.notifyMutation();
        notifyMaintenanceWork('found');
      }
      return adopted;
    },
    stopWatches(): void {
      pump.stopAll();
    },
    close(): void {
      try {
        db.close();
      } catch (error) {
        const earsErr = toEarsError(error);
        if (earsErr.code !== 'INVALID_ARGUMENT' && earsErr.code !== 'READ_ONLY') {
          stopMaintainer();
          shared.watches.close();
        }
        throw earsErr;
      }
      stopMaintainer();
      shared.watches.close();
    },
  };

  // Preserve user-thrown values verbatim across the native boundary. Errors
  // raised by the port or by thenable validation are mapped to EarsError.
  const invokeScope = <T, R>(
    fn: () => T,
    invoke: (callback: () => T) => R,
    label: 'read' | 'transact',
    finish: ReturnType<EarsOperationObserver['start']> | undefined,
  ): R => {
    let userThrew = false;
    let userError: unknown;
    const call = () => {
      try {
        return fn();
      } catch (err) {
        userThrew = true;
        userError = err;
        throw err;
      }
    };
    try {
      return invoke(() => runSyncCallback(
        call, undefined, `${label}() callbacks must be synchronous (Promises and async callbacks are forbidden)`, fn,
      ));
    } catch (error) {
      const failure = userThrew && Object.is(error, userError) ? error : toEarsError(error);
      finish?.({
        outcome: 'aborted',
        requestBytes: 0,
        responseBytes: 0,
        ...(isEarsError(failure) && { errorCode: failure.code }),
      });
      throw failure;
    }
  };

  const runReadScope = <T, R>(fn: () => T, invoke: (callback: () => T) => R, label: 'read' | 'transact'): R => {
    const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
    const result = invokeScope(fn, callback => inScope(shared, () => cursors.hasActiveUnit
      ? runTransaction(() => invoke(callback))
      : invoke(callback)), label, finish);
    finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
    return result;
  };

  const runReadOnly = <T>(fn: () => T): T =>
    runReadScope(fn, callback => db.read(callback) as T, 'read');

  const runReadOnlyWithReceipt = <T>(fn: () => T, opts?: TransactOptions): TransactReceipt<T> =>
    runReadScope(fn, callback => db.transactWithReceipt(callback, opts) as TransactReceipt<T>, 'transact');

  const runWithReceipt = <T>(fn: () => T, opts?: TransactOptions): TransactReceipt<T> => {
    if (opts?.readOnly === true) {
      return runReadOnlyWithReceipt(fn, opts);
    }
    const isOuter = !isInWriteTxn();
    const finish = isOuter
      ? observeMutation?.('unit', 1, false)
      : undefined;
    let receipt: TransactReceipt<T> | undefined;
    try {
      receipt = invokeScope(fn, callback => inScope(shared, () => {
        if (isOuter) shared.owner = pump;
        txnDepth++;
        try {
          return runTransaction(() => db.transactWithReceipt(callback, opts)) as TransactReceipt<T>;
        } finally {
          txnDepth--;
          // The abort observer can start a new raw transaction as soon as
          // this one unwinds. Its receipt belongs to that independent unit.
          if (isOuter) shared.owner = undefined;
        }
      }), 'transact', finish);
    } finally {
      if (isOuter) {
        const didWrite = receipt?.seq != null;
        pump.notifyUnitFinished(didWrite, receipt === undefined);
        if (didWrite) notifyMaintenanceWork();
      }
    }
    finish?.({
      outcome: 'ok',
      ...(receipt.seq !== null && { sequence: receipt.seq }),
      requestBytes: 0,
      responseBytes: 0,
    });
    return receipt;
  };

  return {
    query,
    watches: pump,
    admin,
    get(id: string): EntityRow | null {
      const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
      let row: EntityRow | null;
      try {
        row = db.get(id);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return row;
    },
    getField(id: string, field: string): unknown {
      const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
      let value: unknown;
      try {
        value = db.getField(id, field);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return value;
    },
    getEdges(id: string, opts?: GetEdgesOptions): RelationRow[] {
      checkOptions(opts, GET_EDGES_KEYS, 'getEdges() options');
      const targetId = readTargetId(opts, 'getEdges() options');
      const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
      let edges: RelationRow[];
      try {
        edges = db.getEdges(id, opts?.relKind, opts?.dir, targetId);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return edges;
    },
    create(typeName: string, fields: Record<string, unknown>, externalId?: string): string {
      const res = batch((b) => {
        b.create(typeName, fields, externalId);
      });
      const created = res.createdIds[0];
      if (created === undefined) {
        throw new EarsError('INTERNAL', 'create batch committed without returning a created entity ID');
      }
      return created;
    },
    patch(id: string, fields: Record<string, unknown>): BatchResult {
      return batch((b) => {
        b.patch(id, fields);
      });
    },
    upsert(typeName: string, row: { readonly id: string } & Record<string, unknown>): BatchResult {
      return batch((b) => {
        b.upsert(typeName, row);
      });
    },
    unset(id: string, fields: readonly string[]): BatchResult {
      return batch((b) => {
        b.unset(id, fields);
      });
    },
    trash(id: string): BatchResult {
      return batch((b) => {
        b.trash(id);
      });
    },
    restore(id: string): BatchResult {
      return batch((b) => {
        b.restore(id);
      });
    },
    destroy(id: string): BatchResult {
      return batch((b) => {
        b.destroy(id);
      });
    },
    link(sourceId: string, relKind: string, targetId: string, opts?: LinkOptions): BatchResult {
      return batch((b) => {
        b.link(sourceId, relKind, targetId, opts);
      });
    },
    unlink(sourceId: string, relKind: string, targetId: string): BatchResult {
      return batch((b) => {
        b.unlink(sourceId, relKind, targetId);
      });
    },
    unlinkAll(...args: [sourceId: string, relKind?: string]): BatchResult {
      return batch((b) => {
        b.unlinkAll(...(args as [string, string]));
      });
    },
    setEmbeddings(indexName: string, id: string, vectors: ReadonlyArray<EmbeddingVector>): void {
      const finish = observeMutation?.('write', 1, isInWriteTxn());
      try {
        // Pass `vectors` directly into the binding's bounded array extractor without allocating
        // intermediate JS copies (defeating sparse `new Array(0xffffffff)` V8 OOM attacks).
        db.setEmbeddings(indexName, id, vectors);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      } finally {
        if (!isInWriteTxn()) {
          notifyStandalone();
          notifyMaintenanceWork();
        }
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
    },
    batch,
    executeWireBatch: (payload: Uint8Array): BatchResult => runBatchPayload(payload, wireBatchOpCount(payload)),
    read: runReadOnly,
    transact<T>(fn: () => T, options?: TransactOptions): T {
      const opts = normalizeTransactOptions(options);
      if (opts?.readOnly === true && opts.holds == null) return runReadOnly(fn);
      return runWithReceipt(fn, opts).value;
    },
    transactWithReceipt<T>(fn: () => T, options?: TransactOptions): TransactReceipt<T> {
      return runWithReceipt(fn, normalizeTransactOptions(options));
    },
    lastCommit(): number {
      const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
      let seq: number;
      try {
        seq = db.lastCommit();
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return seq;
    },
    nextCounter(name: string): number {
      const finish = observeMutation?.('write', 1, isInWriteTxn());
      let val: number;
      try {
        val = db.nextCounter(name);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      notifyStandalone();
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return val;
    },
    getCounter(name: string): number {
      const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
      let val: number;
      try {
        val = db.getCounter(name);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return val;
    },
    setCounter(name: string, value: number): void {
      const finish = observeMutation?.('write', 1, isInWriteTxn());
      try {
        db.setCounter(name, value);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      notifyStandalone();
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
    },
    beforeCommit(typeNames: readonly string[] | null, callback: BeforeCommitHook): () => void {
      let hookId: number;
      try {
        hookId = db.registerBeforeCommit(
          typeNames === null ? null : (typeNames as Array<string>),
          (delta: CommitDelta): unknown => runTransaction(() => {
            hookDepth++;
            try {
              const ret = runSyncCallback(
                callback, delta, 'beforeCommit hooks must be synchronous (Promises and async callbacks are forbidden)',
              );
              return typeof ret === 'function' ? encodeBatch(ret as (b: BatchWriter) => void) : ret;
            } finally {
              hookDepth--;
            }
          }),
        );
      } catch (error) {
        throw toEarsError(error);
      }
      let active = true;
      return () => {
        if (!active) return;
        active = false;
        try {
          db.unregisterBeforeCommit(hookId);
        } catch {
          // Best-effort if database was already closed.
        }
      };
    },
    watch<T>(read: () => T, heard: (value: T, commit: number) => void): ClosureWatchHandle {
      if (typeof read !== 'function' || typeof heard !== 'function') {
        throw new EarsError('INVALID_ARGUMENT', 'watch(read, heard) requires two functions');
      }
      if (closureWatchesClosed || shared.watches.stopped) {
        throw new EarsError('CLOSED', 'Cannot register a watch after the engine has stopped');
      }
      const timer = new TimerSlot(clock, error => {
        // A failed replacement leaves the previous wake intact. If there was
        // no previous wake, allow a later explicit request to try again.
        if (!timer.armed && entry.dirty && !entry.stopped) {
          const failure = toEarsError(error);
          settleBarriers(entry, failure);
          pump.rejectSettlement(failure);
        }
        pump.reportWatchError(error);
      });
      const watchId = shared.nextWatchId++;
      let backoffMs = 0;
      const entry: ClosureWatchEntry = {
        watchId,
        hasTracked: false,
        dirty: true,
        running: false,
        retrying: false,
        stopped: false,
        lastCommit: -1,
        timer,
        waiters: new Set(),
        run(): void {
          waitingClosures.delete(entry);
          if (entry.stopped || closureWatchesClosed || entry.running) return;
          if (shared.scopeDepth > 0 || isInWriteTxn()) {
            // A synchronous clock may fire while the caller still owns the
            // scope. Retry after unwind without recursively entering the clock.
            queueMicrotask(() => {
              if (entry.dirty && !entry.timer.armed) scheduleClosureWatch(entry, 1);
            });
            return;
          }
          if (entry.hasTracked && !db.readOnly && withoutClean([entry]).length === 0) {
            entry.dirty = false;
            settleBarriers(entry);
            pump.notifyClosureSettled();
            return;
          }
          entry.running = true;
          // Consume this wake before invoking user code. Writes during the run
          // own the next wake, even when heard() subsequently throws.
          entry.dirty = false;
          let readError: EarsError | undefined;
          let readCompleted = false;
          let retryMs: number | undefined;
          try {
            const slowWatch = options.warn?.slowWatch;
            const slowThreshold =
              options.warn?.slowWatchThresholdMs !== undefined && Number.isFinite(options.warn.slowWatchThresholdMs)
                ? Math.max(0, options.warn.slowWatchThresholdMs)
                : 16;
            const runStart = slowWatch !== undefined ? readMonotonic() : null;
            let receipt: { value: unknown; readSeq: number };
            for (let attempt = 0; ; attempt++) {
              try {
                receipt = inScope(shared, () => db.readTrackedWatch(entry.watchId, () => runSyncCallback(
                  read, undefined, 'watch(read, heard) read callback must be synchronous',
                )));
                break;
              } catch (error) {
                const mapped = toEarsError(error);
                if (mapped.code === 'SNAPSHOT_EXPIRED' && attempt < 4 && !entry.stopped && !closureWatchesClosed) {
                  continue;
                }
                throw error;
              }
            }
            // readTrackedWatch publishes its ranges after the callback returns.
            // A synchronous stop during the read cannot remove that entry yet.
            if (entry.stopped || closureWatchesClosed) {
              db.unregisterTrackedWatch(entry.watchId);
              return;
            }
            const commit = receipt.readSeq;
            readCompleted = true;
            backoffMs = 0;
            entry.hasTracked = true;
            entry.lastCommit = commit;
            if (slowWatch !== undefined && runStart !== null) {
              const runEnd = readMonotonic();
              if (runEnd !== null) {
                const costMs = Math.max(0, runEnd - runStart);
                if (costMs >= slowThreshold) {
                  try {
                    slowWatch({ watchId: entry.watchId, costMs });
                  } catch {
                    // Isolate user warning callback.
                  }
                }
              }
            }
            if (!entry.stopped && !closureWatchesClosed) {
              const delivered: unknown = heard(receipt.value as T, commit);
              if (delivered !== undefined) observeRejection(delivered, error => pump.reportWatchError(error));
            }
          } catch (error) {
            const earsErr = toEarsError(error);
            if (!readCompleted) {
              if (isPassingReadFailure(error)) retryMs = backoffMs = nextBackoffMs(backoffMs);
              if (earsErr.code !== 'SNAPSHOT_EXPIRED') readError = earsErr;
            }
            if (!readCompleted && isFatalHandleError(earsErr.code)) {
              entry.stopped = true;
              entry.timer.dispose();
              closureWatches.delete(entry);
              try {
                db.unregisterTrackedWatch(entry.watchId);
              } catch {
                // Best-effort on closed handle.
              }
            }
            pump.reportWatchError(earsErr);
          } finally {
            entry.running = false;
            const delay = settleBarriers(entry, readError);
            if (retryMs !== undefined && !entry.dirty && !entry.stopped) {
              entry.dirty = entry.retrying = true;
              entry.timer.arm(retryMs, () => runClosureTurn(entry));
            } else {
              // A second handle may have committed without sending a local wake.
              // An unmet target is itself sufficient reason to run again.
              if (entry.waiters.size > 0) entry.dirty = true;
              if (entry.dirty) scheduleClosureWatch(entry, delay);
            }
            pump.notifyClosureSettled();
          }
        },
      };
      closureWatches.add(entry);
      pump.ensureWakeSubscribed();
      scheduleClosureWatch(entry, 0);
      const stopClosureWatch = (): void => {
        if (entry.stopped) return;
        entry.stopped = true;
        entry.dirty = false;
        entry.timer.dispose();
        closureWatches.delete(entry);
        waitingClosures.delete(entry);
        try {
          db.unregisterTrackedWatch(entry.watchId);
        } catch {
          // Best-effort if database was already closed.
        }
        settleBarriers(entry);
        pump.notifyClosureSettled();
      };
      const caughtUp = (opts?: { readonly soon?: boolean }): Promise<void> => {
        try { checkOptions(opts, CAUGHT_UP_KEYS, 'caughtUp() options'); }
        catch (error) { return Promise.reject(error); }
        if (entry.stopped || closureWatchesClosed) {
          return Promise.resolve();
        }
        // Capture the published head after the outermost snapshot closes.
        if (shared.scopeDepth > 0) {
          const soon = opts?.soon === true;
          return new Promise<void>((resolve, reject) => {
            (shared.afterScope ??= []).push(() => {
              try { resolve(caughtUp({ soon })); }
              catch (error) { reject(error); }
            });
          });
        }
        let head = entry.lastCommit;
        try {
          head = db.lastCommit();
        } catch (error) {
          const err = toEarsError(error);
          return err.code === 'CLOSED' ? Promise.resolve() : Promise.reject(err);
        }
        if (!entry.dirty && !entry.running && entry.lastCommit === head) {
          return Promise.resolve();
        }
        if (!entry.dirty && !entry.running && !isInWriteTxn()) {
          if (entry.hasTracked && !db.readOnly && withoutClean([entry]).length === 0 && entry.lastCommit >= head) {
            return Promise.resolve();
          }
        }
        const soon = opts?.soon === true;
        // Reading an option may synchronously stop or close this watch.
        if (entry.stopped || closureWatchesClosed) return Promise.resolve();
        return new Promise<void>((resolve, reject) => {
          entry.waiters.add({ target: head, soon, resolve, reject });
          if (!entry.running) {
            entry.dirty = true;
            scheduleClosureWatch(entry, soon ? 0 : 1);
          }
        });
      };
      return {
        stop: stopClosureWatch,
        [Symbol.dispose]: stopClosureWatch,
        caughtUp,
      };
    },
  };
}
