/// <reference lib="esnext.disposable" />
import type {
  BatchResult,
  CheckReport,
  DatabaseStats,
  DumpReport,
  IndexStatus,
  OpenReport,
  RelationRow,
  Schema,
  SchemaChange,
  TransactOptions,
} from 'elmdb';
import { createBatchWriter, encodeBatch, isThenable, runSyncCallback, type BatchWriter, type LinkOptions } from './batch.ts';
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
import { EarsError, isEarsError, isFatalHandleError, toEarsError } from './errors.ts';
import type { EarsOperationObserver } from './observer.ts';
import { createQueryRoot, type EntityRow, type QueryRoot } from './query.ts';
import { TimerSlot } from './timer.ts';
import {
  createSystemClock,
  WatchPump,
  type AfterClock,
  type CrossProcessWakeSource,
  type EarsClock,
  type EarsWarnOptions,
  type WatchController,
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

/** Options for `EarsEngine.getEdges`. */
export interface GetEdgesOptions {
  readonly relKind?: string;
  readonly dir?: EdgeDirection;
  readonly targetId?: string;
}

/** Options configuring optional cooperative background maintenance on `createEarsEngine`. */
export interface AutoMaintainOptions {
  /** Cooperative delay (ms) between consecutive active maintenance slices (default `16`). */
  readonly activeDelayMs?: number;
  /** Optional periodic idle polling interval (ms); defaults to `0` (purely mutation-driven, zero idle timers). */
  readonly idleIntervalMs?: number;
  /** Maximum entities / items processed per `driveBackgroundWork` slice (default `64`). */
  readonly maxEntities?: number;
  /** Optional callback invoked if a background maintenance tick fails. */
  readonly onError?: (error: EarsError) => void;
}

/** Options for `createEarsEngine`. */
export interface CreateEarsEngineOptions {
  readonly database: EarsDatabase;
  readonly clock?: EarsClock | AfterClock;
  /** Optional fallback handler for errors thrown inside watch callbacks or reruns. */
  readonly onWatchError?: (error: EarsError) => void;
  /** Optional synchronous operation observer (zero overhead when omitted). */
  readonly observer?: EarsOperationObserver;
  /** Cooperative turn-slice budget (ms) for watch pump drains (default `8`). */
  readonly watchTurnSliceMs?: number;
  /** Optional cooperative background maintenance scheduler (disabled by default; stops cleanly on `close()`). */
  readonly autoMaintain?: AutoMaintainOptions;
  /** Optional cross-process change notification source subscribed lazily while watches are active. */
  readonly crossProcessWake?: CrossProcessWakeSource;
  /** Optional diagnostic warning sinks (`unindexedWalk`, `slowWatch`; zero overhead when omitted). */
  readonly warn?: EarsWarnOptions;
}

/** Handle returned by closure-based `engine.watch(read, heard)` (`api-decisions.md` §13). Supports `using`. */
export interface ClosureWatchHandle {
  /** Stops this watch immediately and cancels any scheduled rerun timer. */
  stop(): void;
  /** Resolves once this watch has run against the latest committed state (pass `{ soon: true }` to preempt debounce). */
  caughtUp(options?: { readonly soon?: boolean }): Promise<void>;
  [Symbol.dispose](): void;
}

/** Administrative, schema evolution, and maintenance operations on an `EarsEngine`. */
export interface EarsAdmin {
  readonly path: string;
  readonly readOnly: boolean;
  readonly openReport: OpenReport;
  setSchema(schema: Schema): SchemaChange;
  declare(partial: Schema): SchemaChange;
  getSchema(): Schema;
  renameType(oldType: string, newType: string, rewriteIds?: boolean): number;
  renameField(typeName: string, oldField: string, newField: string): number;
  renameRelation(oldRel: string, newRel: string): number;
  purgeArchived(typeName: string): number;
  driveBackgroundWork(maxEntities?: number): boolean;
  sync(): void;
  syncAsync(): Promise<void>;
  flush(): void;
  flushAsync(): Promise<void>;
  check(indexName?: string): CheckReport;
  checkAsync(indexName?: string): Promise<CheckReport>;
  rebuild(indexName?: string): void;
  rebuildAsync(indexName?: string): Promise<void>;
  stats(): DatabaseStats;
  indexStatus(): IndexStatus[];
  backup(targetDir: string, overwriteBackup?: boolean): void;
  backupAsync(targetDir: string, overwriteBackup?: boolean): Promise<void>;
  dump(targetFile: string): DumpReport;
  /** Non-syncing read-only durability query (`'durable' | 'not_yet' | 'lost'`). */
  durable(seq: number): DurabilityState;
  /** Asynchronous off-thread durability wait resolving to `{ state: 'durable', durableSeq }` or `{ state: 'lost' }`. */
  waitDurable(seq: number): Promise<SettledDurability>;
  /** Bounded entity change-feed reader (`api-decisions.md` §14). */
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
  /** Returns `true` once when another process committed since the previous call, refreshing active watches. */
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
  close(): void;
}

/**
 * Primary instance-scoped EARS v3 engine handle wrapping an `EarsDatabase`.
 *
 * Holds zero module-level state: every write, query, hook, and watch is scoped strictly to this instance.
 */
export interface EarsEngine {
  readonly query: QueryRoot;
  readonly watches: WatchController;
  readonly admin: EarsAdmin;

  get(id: string): EntityRow | null;
  getField(id: string, field: string): unknown;
  getEdges(id: string, opts?: GetEdgesOptions): RelationRow[];

  create(typeName: string, fields: Record<string, unknown>, externalId?: string): string;
  patch(id: string, fields: Record<string, unknown>): BatchResult;
  upsert(typeName: string, row: { readonly id: string } & Record<string, unknown>): BatchResult;
  unset(id: string, fields: readonly string[]): BatchResult;
  trash(id: string): BatchResult;
  restore(id: string): BatchResult;
  destroy(id: string): BatchResult;
  link(sourceId: string, relKind: string, targetId: string, opts?: LinkOptions): BatchResult;
  unlink(sourceId: string, relKind?: string, targetId?: string): BatchResult;
  setEmbeddings(indexName: string, id: string, vectors: ReadonlyArray<ReadonlyArray<number>>): void;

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
  read<T>(fn: () => T): T;
  /**
   * Executes a strictly-synchronous callback inside a write transaction (or native savepoint when nested).
   *
   * - Reads (`get`, `getField`, `getEdges`, `query`, `getCounter`) and writes see all uncommitted writes immediately (RYOW).
   * - Throwing rolls back this transaction (or nested savepoint only, preserving outer writes).
   * - Returning a Promise or thenable aborts immediately with `EarsError('ASYNC_CALLBACK_FORBIDDEN')`.
   * - `beforeCommit` hooks run once on the outermost commit unless `{ runBeforeCommit: false }`.
   */
  transact<T>(fn: () => T, opts?: TransactOptions): T;
  /**
   * Executes `fn` inside a transaction (or nested savepoint) and returns `{ value, seq, readSeq, durable }`,
   * where `seq` is the exact committed sequence (`null` on zero-write units or nested savepoints) and
   * `readSeq` is the exact snapshot sequence read by the unit (durability barrier: `seq ?? readSeq`).
   */
  transactWithReceipt<T>(fn: () => T, opts?: TransactOptions): TransactReceipt<T>;
  /** Returns the newest committed sequence number in O(1) without allocating full `DatabaseStats`. */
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
   * with a per-watch `caughtUp({ soon })` barrier (`api-decisions.md` §13).
   */
  watch<T>(read: () => T, heard: (value: T, commit: number) => void): ClosureWatchHandle;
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

/** Reads the `u32 LE` op count at byte offset `5..9` of an `EWB2` binary wire batch frame. */
function wireBatchOpCount(payload: Uint8Array): number {
  const real = asRealUint8Array(payload);
  if (
    real === null
    || real.byteLength < 9
    || real[0] !== 0x45
    || real[1] !== 0x57
    || real[2] !== 0x42
    || real[3] !== 0x32
  ) {
    return 0;
  }
  const view = new DataView(real.buffer, real.byteOffset, real.byteLength);
  return view.getUint32(5, true);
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

// Multiple engines may share one native database. Keep the savepoint stack
// and watch ID allocator with that database, while tokens stay wrapper-owned.
const databaseState = Symbol.for('@elmdb/ears/databaseState/v3');
interface DatabaseState {
  nextWatchId: number;
  cursors: CursorUnitTracker;
}

function stateFor(database: object & { [databaseState]?: DatabaseState }): DatabaseState {
  const existing = database[databaseState];
  if (existing !== undefined) return existing;
  const state = { nextWatchId: 1, cursors: new CursorUnitTracker() };
  Object.defineProperty(database, databaseState, { value: state });
  return state;
}

/** Creates an instance-scoped EARS v3 engine over an open `EarsDatabase`. */
export function createEarsEngine(options: CreateEarsEngineOptions): EarsEngine {
  const db = options.database;
  const clock = options.clock ?? createSystemClock();
  const observer = options.observer;
  let txnDepth = 0;
  let hookDepth = 0;
  let ownsOuterUnit = false;
  const shared = stateFor(db);
  const cursors = shared.cursors;
  const ownedTokens = new WeakSet<CursorToken>();
  const isInWriteTxn = (): boolean => {
    if (txnDepth > 0 || hookDepth > 0) return true;
    try {
      return db.inUnit();
    } catch {
      return false;
    }
  };
  interface ClosureWatchEntry {
    readonly watchId: number;
    hasTracked: boolean;
    dirty: boolean;
    running: boolean;
    stopped: boolean;
    lastCommit: number;
    readonly timer: TimerSlot;
    readonly waiters: Array<() => void>;
    readonly run: () => void;
  }
  const closureWatches = new Set<ClosureWatchEntry>();
  let closureWatchesClosed = false;

  const scheduleClosureWatch = (entry: ClosureWatchEntry, delayMs: number): void => {
    if (entry.stopped || closureWatchesClosed) return;
    entry.timer.arm(delayMs, () => {
      if (entry.stopped || closureWatchesClosed) return;
      entry.run();
    });
  };

  /**
   * Returns the pre-check head commit sequence when `entry`'s tracked read ranges are confirmed
   * unchanged through that sequence, or `null` if the watch must re-run (or cannot be checked
   * safely, e.g. while inside a write transaction).
   */
  const checkTrackedCleanHead = (entry: ClosureWatchEntry): number | null => {
    if (!entry.hasTracked || isInWriteTxn()) return null;
    try {
      // Capture `headBefore` BEFORE checking ranges so a concurrent cross-process commit landing
      // after `trackedWatchChanged` can never be marked as already observed.
      const headBefore = db.lastCommit();
      return db.trackedWatchChanged(entry.watchId) ? null : headBefore;
    } catch {
      return null;
    }
  };

  const notifyClosureWatches = (): void => {
    if (closureWatchesClosed || closureWatches.size === 0) return;
    for (const entry of closureWatches) {
      if (entry.stopped) continue;
      if (entry.hasTracked && !entry.dirty && !entry.running) {
        const cleanHead = checkTrackedCleanHead(entry);
        if (cleanHead !== null) {
          entry.lastCommit = cleanHead;
          const pending = entry.waiters.splice(0);
          for (const resolve of pending) resolve();
          continue;
        }
      }
      entry.dirty = true;
      if (!entry.running) {
        scheduleClosureWatch(entry, 1);
      }
    }
  };

  const stopAllClosureWatches = (permanent: boolean): void => {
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
      const pending = entry.waiters.splice(0);
      for (const resolve of pending) resolve();
    }
    closureWatches.clear();
  };

  const stopClosureWatches = (): void => stopAllClosureWatches(true);

  const pump = new WatchPump(
    db,
    clock,
    options.onWatchError,
    observer,
    options.watchTurnSliceMs,
    isInWriteTxn,
    options.crossProcessWake,
    {
      activeCount: () => closureWatches.size,
      isSettled: () => {
        for (const entry of closureWatches) {
          if (!entry.stopped && (entry.dirty || entry.running)) return false;
        }
        return true;
      },
      onMutation: notifyClosureWatches,
      onUnitFinished: (didWrite: boolean) => {
        if (didWrite || closureWatchesClosed || closureWatches.size === 0) return;
        for (const entry of closureWatches) {
          if (!entry.stopped && entry.dirty && !entry.running && !entry.timer.armed) {
            scheduleClosureWatch(entry, 0);
          }
        }
      },
      flushSync: () => {
        let ran = 0;
        for (const entry of [...closureWatches]) {
          if (!entry.stopped && entry.dirty && !entry.running) {
            entry.timer.cancel();
            entry.run();
            ran++;
          }
        }
        return ran;
      },
      stopAll: (permanent = false) => stopAllClosureWatches(permanent),
      ownsOuterUnit: () => ownsOuterUnit,
    },
    options.warn,
  );
  const query = createQueryRoot(db, pump, observer, isInWriteTxn, options.warn?.unindexedWalk);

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
  let maintWorkQueued = false;
  let maintTimerKind: 'active' | 'idle' | null = null;
  const maintTimer = new TimerSlot(clock);

  const cancelPendingMaintTimer = (): void => {
    maintTimerKind = null;
    maintTimer.cancel();
  };

  const stopMaintainer = (): void => {
    maintClosed = true;
    maintWorkQueued = false;
    maintTimerKind = null;
    maintTimer.dispose();
  };

  const scheduleMaintSlice = (kind: 'active' | 'idle'): void => {
    if (autoCfg === undefined || maintClosed || db.readOnly) {
      return;
    }
    if (maintRunning) {
      if (kind === 'active') {
        maintWorkQueued = true;
      }
      return;
    }
    // An active mutation always preempts a longer pending idle timer so drain is never starved!
    if (maintTimerKind === 'active') {
      return;
    }
    if (maintTimerKind === 'idle') {
      if (kind === 'idle') {
        return;
      }
      cancelPendingMaintTimer();
    }
    const delayMs = kind === 'active' ? activeDelayMs : idleIntervalMs;
    maintTimerKind = kind;
    maintTimer.arm(delayMs, () => {
      maintTimerKind = null;
      if (maintClosed || db.readOnly) {
        return;
      }
      if (isInWriteTxn()) {
        scheduleMaintSlice('active');
        return;
      }
      maintRunning = true;
      maintWorkQueued = false;
      let more = false;
      let transientError = false;
      try {
        more = db.driveBackgroundWork(maintMaxEntities);
      } catch (error) {
        const earsErr = toEarsError(error);
        if (earsErr.code === 'READ_ONLY' || isFatalHandleError(earsErr.code)) {
          stopMaintainer();
          if (earsErr.code !== 'CLOSED' && earsErr.code !== 'READ_ONLY') {
            try {
              autoCfg.onError?.(earsErr);
            } catch {
              // Isolate throwing user error handler.
            }
          }
          return;
        }
        transientError = true;
        try {
          autoCfg.onError?.(earsErr);
        } catch {
          // Never allow user error handler exceptions to escape the timer callback or kill idle polling.
        }
      } finally {
        maintRunning = false;
        if (!maintClosed) {
          pump.notifyMutation();
        }
      }
      if (maintClosed || db.readOnly) {
        return;
      }
      if (transientError) {
        if (idleIntervalMs > 0) {
          scheduleMaintSlice('idle');
        }
      } else if (more || maintWorkQueued) {
        maintWorkQueued = false;
        scheduleMaintSlice('active');
      } else if (idleIntervalMs > 0) {
        scheduleMaintSlice('idle');
      }
    });
  };

  const notifyMaintenanceWork = (): void => {
    if (autoCfg !== undefined && !maintClosed && !db.readOnly) {
      scheduleMaintSlice('active');
    }
  };

  // On startup, perform an O(1) `indexStatus()` check so pre-existing deferred builds, pending HNSW
  // queues, compaction backlog, or dirty PageRank residuals begin converging immediately — even when
  // `idleIntervalMs === 0`!
  if (autoCfg !== undefined && !db.readOnly) {
    let needsImmediate = false;
    try {
      needsImmediate = hasPendingIndexMaintenance(db.indexStatus());
    } catch (error) {
      const earsErr = toEarsError(error);
      if (earsErr.code === 'READ_ONLY' || isFatalHandleError(earsErr.code)) {
        stopMaintainer();
        if (earsErr.code !== 'CLOSED' && earsErr.code !== 'READ_ONLY') {
          try {
            autoCfg.onError?.(earsErr);
          } catch {
            // Isolate user error handler.
          }
        }
      } else {
        try {
          autoCfg.onError?.(earsErr);
        } catch {
          // Isolate user error handler.
        }
      }
    }
    if (!maintClosed) {
      if (needsImmediate) {
        scheduleMaintSlice('active');
      } else if (idleIntervalMs > 0) {
        scheduleMaintSlice('idle');
      }
    }
  }

  const runBatchPayload = (payload: Uint8Array, ops = 1): BatchResult => {
    const realPayload = asRealUint8Array(payload);
    const requestBytes = realPayload !== null ? realPayload.byteLength : 0;
    const standaloneOuter = !isInWriteTxn();
    const enteredCursorUnit = !cursors.hasActiveUnit;
    const finish = observer?.start({ kind: 'write', ops, watch: false, inUnit: !standaloneOuter });
    let result: BatchResult;
    if (enteredCursorUnit) {
      cursors.enterOuterUnit();
    }
    try {
      result = db.executeWireBatch(payload);
    } catch (error) {
      const earsErr = toEarsError(error);
      finish?.({
        outcome: 'error',
        requestBytes,
        responseBytes: 0,
        errorCode: earsErr.code,
      });
      throw earsErr;
    } finally {
      if (enteredCursorUnit) {
        cursors.leaveOuterUnit();
      }
      if (!isInWriteTxn()) {
        pump.notifyMutation();
        notifyMaintenanceWork();
      }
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
      pump.notifyMutation();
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
      pump.notifyMutation();
      if (change.addedIndexes.length > 0 || change.removedIndexIds.length > 0) {
        notifyMaintenanceWork();
      }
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
        pump.notifyMutation();
      }
    },
    renameField(typeName: string, oldField: string, newField: string): number {
      try {
        return db.renameField(typeName, oldField, newField);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        pump.notifyMutation();
      }
    },
    renameRelation(oldRel: string, newRel: string): number {
      try {
        return db.renameRelation(oldRel, newRel);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        pump.notifyMutation();
      }
    },
    purgeArchived(typeName: string): number {
      const enteredCursorUnit = !cursors.hasActiveUnit;
      if (enteredCursorUnit) {
        cursors.enterOuterUnit();
      }
      try {
        return db.purgeArchived(typeName);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        if (enteredCursorUnit) {
          cursors.leaveOuterUnit();
        }
        if (!isInWriteTxn()) {
          pump.notifyMutation();
          notifyMaintenanceWork();
        }
      }
    },
    driveBackgroundWork(maxEntities?: number): boolean {
      let more: boolean;
      try {
        more = db.driveBackgroundWork(maxEntities);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        pump.notifyMutation();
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
        pump.notifyMutation();
      }
    },
    async flushAsync(): Promise<void> {
      try {
        await db.flushAsync();
      } catch (error) {
        throw toEarsError(error);
      } finally {
        pump.notifyMutation();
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
        pump.notifyMutation();
      }
    },
    async rebuildAsync(indexName?: string): Promise<void> {
      try {
        await db.rebuildAsync(indexName);
      } catch (error) {
        throw toEarsError(error);
      } finally {
        pump.notifyMutation();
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
      );
      ownedTokens.add(token);
      return token;
    },
    advanceCursor(token: CursorToken, value: CursorAdvanceInput): void {
      if (!ownedTokens.has(token)) {
        throw new EarsError('INVALID_ARGUMENT', 'CursorToken must belong to this engine');
      }
      cursors.advance(token, value, db.readOnly, (n, pin, rev, spec) => db.advanceCursorRaw(n, pin, rev, spec));
    },
    resetCursor(name: string): void {
      cursors.reset(name, db.readOnly, (n) => db.resetCursor(n));
    },
    replaceWith(sourceDir: string): void {
      try {
        db.replaceWith(sourceDir);
      } catch (error) {
        throw toEarsError(error);
      }
      pump.notifyMutation();
      notifyMaintenanceWork();
    },
    clear(): void {
      try {
        db.clear();
      } catch (error) {
        throw toEarsError(error);
      }
      pump.notifyMutation();
      notifyMaintenanceWork();
    },
    onFoundElsewhere(listener: () => void): () => void {
      if (typeof listener !== 'function') {
        throw new EarsError('INVALID_ARGUMENT', 'onFoundElsewhere listener must be a function');
      }
      let subId: number;
      try {
        subId = db.registerFoundElsewhere(() => {
          try {
            listener();
          } catch {
            // Isolate user listener errors.
          }
        });
      } catch (error) {
        throw toEarsError(error);
      }
      let active = true;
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
          stopClosureWatches();
          pump.markClosed();
        }
        throw earsErr;
      }
      stopMaintainer();
      stopClosureWatches();
      pump.markClosed();
    },
  };

  const runReadOnly = <T>(fn: () => T): T => {
    const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
    let userThrew = false;
    let userError: unknown;
    try {
      const value = db.read(() => {
        let result: T;
        try {
          result = fn();
        } catch (err) {
          userThrew = true;
          userError = err;
          throw err;
        }
        let thenable = false;
        try {
          thenable = isThenable(result);
        } catch (err) {
          throw toEarsError(err, 'INVALID_ARGUMENT');
        }
        if (thenable) {
          throw new EarsError(
            'ASYNC_CALLBACK_FORBIDDEN',
            'read() callbacks must be synchronous (Promises and async callbacks are forbidden)',
          );
        }
        return result;
      }) as T;
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return value;
    } catch (error) {
      if (userThrew && Object.is(error, userError)) {
        finish?.({
          outcome: 'aborted',
          requestBytes: 0,
          responseBytes: 0,
          ...(isEarsError(error) && { errorCode: error.code }),
        });
        throw error;
      }
      const earsErr = toEarsError(error);
      finish?.({ outcome: 'aborted', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
      throw earsErr;
    }
  };

  const runReadOnlyWithReceipt = <T>(fn: () => T, opts?: TransactOptions): TransactReceipt<T> => {
    const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
    let userThrew = false;
    let userError: unknown;
    try {
      const receipt = db.transactWithReceipt(() => {
        let result: T;
        try {
          result = fn();
        } catch (err) {
          userThrew = true;
          userError = err;
          throw err;
        }
        let thenable = false;
        try {
          thenable = isThenable(result);
        } catch (err) {
          throw toEarsError(err, 'INVALID_ARGUMENT');
        }
        if (thenable) {
          throw new EarsError(
            'ASYNC_CALLBACK_FORBIDDEN',
            'transact() callbacks must be synchronous (Promises and async callbacks are forbidden)',
          );
        }
        return result;
      }, opts) as TransactReceipt<T>;
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return receipt;
    } catch (error) {
      if (userThrew && Object.is(error, userError)) {
        finish?.({
          outcome: 'aborted',
          requestBytes: 0,
          responseBytes: 0,
          ...(isEarsError(error) && { errorCode: error.code }),
        });
        throw error;
      }
      const earsErr = toEarsError(error);
      finish?.({ outcome: 'aborted', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
      throw earsErr;
    }
  };

  const transactWithReceipt = <T>(fn: () => T, opts?: TransactOptions): TransactReceipt<T> => {
    if (opts?.readOnly === true) {
      return runReadOnlyWithReceipt(fn, opts);
    }
    const isOuter = !isInWriteTxn();
    const enteredCursorUnit = !cursors.hasActiveUnit;
    const finish = isOuter
      ? observer?.start({ kind: 'unit', ops: 1, watch: false, inUnit: false })
      : undefined;
    let receipt: TransactReceipt<T>;
    let committedSeq: number | null = null;
    let aborted = false;
    let userThrew = false;
    let userError: unknown;
    if (enteredCursorUnit) {
      cursors.enterOuterUnit();
    } else {
      cursors.pushSavepoint();
    }
    let savepointSettled = false;
    if (isOuter) {
      ownsOuterUnit = true;
    }
    try {
      txnDepth++;
      try {
        receipt = db.transactWithReceipt(() => {
          let result: T;
          try {
            result = fn();
          } catch (err) {
            userThrew = true;
            userError = err;
            throw err;
          }
          let thenable = false;
          try {
            thenable = isThenable(result);
          } catch (err) {
            throw toEarsError(err, 'INVALID_ARGUMENT');
          }
          if (thenable) {
            throw new EarsError(
              'ASYNC_CALLBACK_FORBIDDEN',
              'transact() callbacks must be synchronous (Promises and async callbacks are forbidden)',
            );
          }
          return result;
        }, opts) as TransactReceipt<T>;
        committedSeq = receipt.seq;
        if (!enteredCursorUnit) {
          cursors.commitSavepoint();
          savepointSettled = true;
        }
      } finally {
        txnDepth--;
      }
    } catch (error) {
      aborted = true;
      if (!enteredCursorUnit && !savepointSettled) {
        cursors.rollbackSavepoint();
        savepointSettled = true;
      }
      if (userThrew && Object.is(error, userError)) {
        finish?.({
          outcome: 'aborted',
          requestBytes: 0,
          responseBytes: 0,
          ...(isEarsError(error) && { errorCode: error.code }),
        });
        throw error;
      }
      const earsErr = toEarsError(error);
      finish?.({ outcome: 'aborted', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
      throw earsErr;
    } finally {
      if (enteredCursorUnit) {
        cursors.leaveOuterUnit();
      }
      if (isOuter) {
        ownsOuterUnit = false;
        const didWrite = committedSeq !== null;
        pump.notifyUnitFinished(didWrite, aborted);
        if (didWrite) {
          notifyMaintenanceWork();
        }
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
      const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: isInWriteTxn() });
      let edges: RelationRow[];
      try {
        edges = db.getEdges(id, opts?.relKind, opts?.dir, opts?.targetId);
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
    unlink(sourceId: string, relKind?: string, targetId?: string): BatchResult {
      return batch((b) => {
        b.unlink(sourceId, relKind, targetId);
      });
    },
    setEmbeddings(indexName: string, id: string, vectors: ReadonlyArray<ReadonlyArray<number>>): void {
      const finish = observer?.start({ kind: 'write', ops: 1, watch: false, inUnit: isInWriteTxn() });
      try {
        // Pass `vectors` directly into the binding's bounded array extractor without allocating
        // intermediate JS copies (defeating sparse `new Array(0xffffffff)` V8 OOM attacks).
        db.setEmbeddings(indexName, id, vectors as Array<Array<number>>);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      } finally {
        if (!isInWriteTxn()) {
          pump.notifyMutation();
          notifyMaintenanceWork();
        }
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
    },
    batch,
    executeWireBatch: (payload: Uint8Array): BatchResult => runBatchPayload(payload, wireBatchOpCount(payload)),
    read: runReadOnly,
    transact<T>(fn: () => T, opts?: TransactOptions): T {
      if (opts?.readOnly === true) {
        if (opts.holds != null) {
          return runReadOnlyWithReceipt(fn, opts).value;
        }
        return runReadOnly(fn);
      }
      return transactWithReceipt(fn, opts).value;
    },
    transactWithReceipt,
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
      const finish = observer?.start({ kind: 'write', ops: 1, watch: false, inUnit: isInWriteTxn() });
      let val: number;
      try {
        val = db.nextCounter(name);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      if (!isInWriteTxn()) {
        pump.notifyMutation();
      }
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
      const finish = observer?.start({ kind: 'write', ops: 1, watch: false, inUnit: isInWriteTxn() });
      try {
        db.setCounter(name, value);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      if (!isInWriteTxn()) {
        pump.notifyMutation();
      }
    },
    beforeCommit(typeNames: readonly string[] | null, callback: BeforeCommitHook): () => void {
      let hookId: number;
      try {
        hookId = db.registerBeforeCommit(
          typeNames === null ? null : (typeNames as Array<string>),
          (delta: CommitDelta): unknown => {
            const enteredCursorUnit = !cursors.hasActiveUnit;
            if (enteredCursorUnit) {
              cursors.enterOuterUnit();
            } else {
              cursors.pushSavepoint();
            }
            let savepointSettled = false;
            hookDepth++;
            try {
              const ret: unknown = callback(delta);
              if (isThenable(ret)) {
                throw new EarsError(
                  'ASYNC_CALLBACK_FORBIDDEN',
                  'beforeCommit hooks must be synchronous (Promises and async callbacks are forbidden)',
                );
              }
              const encoded =
                typeof ret === 'function' ? encodeBatch(ret as (b: BatchWriter) => void) : ret;
              if (!enteredCursorUnit) {
                cursors.commitSavepoint();
                savepointSettled = true;
              }
              // Pass invalid return types straight to the native binding so it raises
              // exact `ASYNC_CALLBACK_FORBIDDEN` / `INVALID_ARGUMENT` error codes cleanly.
              return encoded;
            } catch (error) {
              if (!enteredCursorUnit && !savepointSettled) {
                cursors.rollbackSavepoint();
                savepointSettled = true;
              }
              throw error;
            } finally {
              hookDepth--;
              if (enteredCursorUnit) {
                cursors.leaveOuterUnit();
              }
            }
          },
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
      if (closureWatchesClosed) {
        throw new EarsError('CLOSED', 'database is closed');
      }
      const timer = new TimerSlot(clock);
      const watchId = shared.nextWatchId++;
      const entry: ClosureWatchEntry = {
        watchId,
        hasTracked: false,
        dirty: true,
        running: false,
        stopped: false,
        lastCommit: -1,
        timer,
        waiters: [],
        run(): void {
          if (entry.stopped || closureWatchesClosed || entry.running) return;
          if (isInWriteTxn()) {
            // Never read uncommitted RYOW state inside an active write transaction; defer until exit.
            scheduleClosureWatch(entry, 1);
            return;
          }
          const cleanHead = checkTrackedCleanHead(entry);
          if (cleanHead !== null) {
            entry.dirty = false;
            entry.lastCommit = cleanHead;
            const skippedWaiters = entry.waiters.splice(0);
            for (const resolve of skippedWaiters) resolve();
            pump.notifyClosureSettled();
            return;
          }
          entry.running = true;
          const preRunWaiterCount = entry.waiters.length;
          try {
            const slowWatch = options.warn?.slowWatch;
            const slowThreshold =
              options.warn?.slowWatchThresholdMs !== undefined && Number.isFinite(options.warn.slowWatchThresholdMs)
                ? Math.max(0, options.warn.slowWatchThresholdMs)
                : 16;
            const readMonotonic = (): number | null => {
              try {
                const v = typeof clock.monotonic === 'function' ? clock.monotonic() : clock.now();
                return typeof v === 'number' && Number.isFinite(v) ? v : null;
              } catch {
                return null;
              }
            };
            const runStart = slowWatch !== undefined ? readMonotonic() : null;
            let receipt: { value: unknown; readSeq: number };
            for (let attempt = 0; ; attempt++) {
              try {
                receipt = db.readTrackedWatch(entry.watchId, () => {
                  const value = read();
                  if (isThenable(value)) {
                    throw new EarsError(
                      'ASYNC_CALLBACK_FORBIDDEN',
                      'watch(read, heard) read callback must be synchronous and must not return a Promise or thenable',
                    );
                  }
                  return value;
                });
                break;
              } catch (readError) {
                const mapped = toEarsError(readError);
                if (mapped.code === 'SNAPSHOT_EXPIRED' && attempt < 4 && !entry.stopped && !closureWatchesClosed) {
                  continue;
                }
                throw readError;
              }
            }
            const commit = receipt.readSeq;
            entry.hasTracked = true;
            entry.lastCommit = commit;
            entry.dirty = false;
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
            heard(receipt.value as T, commit);
          } catch (error) {
            const earsErr = toEarsError(error);
            if (earsErr.code !== 'SNAPSHOT_EXPIRED') {
              entry.dirty = false;
            }
            if (isFatalHandleError(earsErr.code)) {
              entry.stopped = true;
              entry.timer.dispose();
              closureWatches.delete(entry);
              try {
                db.unregisterTrackedWatch(entry.watchId);
              } catch {
                // Best-effort on closed handle.
              }
            }
            try {
              options.onWatchError?.(earsErr);
            } catch {
              // Isolate user error handler.
            }
          } finally {
            entry.running = false;
            if (!entry.stopped && !closureWatchesClosed && entry.dirty) {
              // `heard()` itself committed new mutations; re-schedule while resolving pre-run waiters.
              scheduleClosureWatch(entry, 1);
            }
            const settledWaiters = entry.waiters.splice(0, preRunWaiterCount);
            for (const resolve of settledWaiters) resolve();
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
        try {
          db.unregisterTrackedWatch(entry.watchId);
        } catch {
          // Best-effort if database was already closed.
        }
        const pending = entry.waiters.splice(0);
        for (const resolve of pending) resolve();
        pump.notifyClosureSettled();
      };
      return {
        stop: stopClosureWatch,
        [Symbol.dispose]: stopClosureWatch,
        caughtUp(opts?: { readonly soon?: boolean }): Promise<void> {
          if (entry.stopped || closureWatchesClosed) {
            return Promise.resolve();
          }
          let head = entry.lastCommit;
          try {
            head = db.lastCommit();
          } catch {
            // If closed, resolve cleanly.
            return Promise.resolve();
          }
          if (!entry.dirty && !entry.running && entry.lastCommit === head) {
            return Promise.resolve();
          }
          if (!entry.dirty && !entry.running && !isInWriteTxn()) {
            const cleanHead = checkTrackedCleanHead(entry);
            if (cleanHead !== null && cleanHead === head) {
              entry.lastCommit = cleanHead;
              return Promise.resolve();
            }
          }
          if (!entry.running) {
            if (opts?.soon) {
              entry.timer.cancel();
              scheduleClosureWatch(entry, 0);
            } else if (!entry.timer.armed) {
              scheduleClosureWatch(entry, 1);
            }
          }
          return new Promise<void>((resolve) => {
            entry.waiters.push(resolve);
          });
        },
      };
    },
  };
}
