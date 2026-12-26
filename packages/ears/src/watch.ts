/// <reference lib="esnext.disposable" />
import type { QueryAnswer, QuerySpec, WatchPolicyOptions } from 'elmdb';
import type { EarsDatabase } from './database.ts';
import { observeRejection } from './batch.ts';
import { EarsError, isFatalHandleError, reportUnhandled, toEarsError, type EarsErrorCode } from './errors.ts';
import type { EarsOperationObserver } from './observer.ts';
import { TimerSlot, unrefTimer } from './timer.ts';

/** Warning payload emitted by `warn.unindexedWalk` when a filtered query performs a full scan. */
export interface UnindexedWalkWarning {
  /** How the planner reads the entities, such as `'PrimaryScan'`. */
  readonly accessPath: string;
  /** How many entities were read. */
  readonly rowsScanned: number;
  /** How many of them matched. */
  readonly rowsReturned: number;
  /** The query. */
  readonly spec: QuerySpec;
}

/** Warning payload emitted by `warn.slowWatch` when a watch rerun meets or exceeds `slowWatchThresholdMs`. */
export interface SlowWatchWarning {
  /** The `id` of the watch's handle. */
  readonly watchId: number;
  /** How long the rerun took, in milliseconds. */
  readonly costMs: number;
  /** The query, for a query watch. */
  readonly spec?: QuerySpec;
}

/** Optional diagnostic warning sinks (zero runtime overhead when omitted). */
export interface EarsWarnOptions {
  /** Called when a filtered query falls back to an unindexed full scan (`PrimaryScan` with no pushed filters). */
  readonly unindexedWalk?: (info: UnindexedWalkWarning) => void;
  /** Called when a watch rerun takes at least `slowWatchThresholdMs` (default `16` ms). */
  readonly slowWatch?: (info: SlowWatchWarning) => void;
  /** Minimum watch rerun duration in ms before invoking `slowWatch` (default `16`). */
  readonly slowWatchThresholdMs?: number;
}

/**
 * Pure cross-process change notification source subscribed lazily by `WatchPump` whenever at least
 * one watch is active, and unsubscribed immediately when the last watch stops or the engine closes.
 */
export interface CrossProcessWakeSource {
  /** Calls `onWake` whenever another process may have committed. Returns what ends that. */
  subscribe(onWake: () => void): () => void;
}

/**
 * Clock interface matching `@apackdev/clock` / `@apackdev/state` (`now()` + `after(ms, run) => cancel`).
 */
export interface AfterClock {
  /**
   * The time in milliseconds since 1970. It may be set back or ahead: watches then go on from the time they had, as if
   * only what the clock advances afterwards had passed.
   */
  now(): number;
  /** Optional monotonic clock in ms used for watch elapsed-time and cooldown calculations when provided. */
  monotonic?(): number;
  /**
   * Calls `run` after `ms` milliseconds. Returns what cancels that. `background` is true for a timer that should not
   * keep the process alive, such as the idle one of `autoMaintain`.
   */
  after(ms: number, run: () => void, background?: boolean): () => void;
}

/**
 * Injectable clock and timer interface for deterministic sans-I/O watch scheduling.
 * Works identically in Node.js, Electron renderers, browsers, and deterministic unit tests.
 */
export interface EarsClock {
  /**
   * The time in milliseconds since 1970. It may be set back or ahead: watches then go on from the time they had, as if
   * only what the clock advances afterwards had passed.
   */
  now(): number;
  /** Optional monotonic clock in ms used for watch elapsed-time and cooldown calculations when provided. */
  monotonic?(): number;
  /** What it returns is passed to `clearTimeout`. When it has an `unref()`, a background timer calls that. */
  setTimeout(callback: () => void, delayMs: number): unknown;
  /** Cancels what `setTimeout` returned. */
  clearTimeout(handle: unknown): void;
}

/** Delivery mode for live query watches. */
export type WatchMode = 'declarative' | 'imperative';

/** Options configuring a live query watch. */
export interface WatchOptions {
  /** `'declarative'` (default, 128-bit answer dedup) or `'imperative'` (always deliver on invalidation). */
  readonly mode?: WatchMode;
  /** Minimum delay between consecutive reruns of this watch in milliseconds. */
  readonly minGapMs?: number;
  /** Adaptive backoff multiplier applied to rerun duration (default `4`). */
  readonly adaptiveMultiplier?: number;
  /**
   * Whether the callback gets the first answer (default `true`). It does before `watch()` returns, when a variable for the
   * handle has no value yet. To stop the watch from the callback, use the handle that is its second argument.
   */
  readonly immediate?: boolean;
  /**
   * Called when a rerun of this watch or its callback throws, or its callback's promise rejects. Defaults to the engine's
   * `onWatchError`, and without that to `console.error`.
   */
  readonly onError?: (error: EarsError) => void;
}

/** Handle returned when subscribing to a live query watch. Supports explicit resource management (`using`). */
export interface WatchHandle {
  /** Tells this watch from the others on the same database. */
  readonly id: number;
  /** `false` once the watch has stopped. */
  readonly active: boolean;
  /** Stops the watch. Its callback is not called again. */
  stop(): void;
  /** As `stop()`. */
  [Symbol.dispose](): void;
}

/** Engine-level controller for driving and inspecting sans-I/O live watches. */
export interface WatchController {
  /** Number of currently active watches registered through this engine. */
  readonly activeCount: number;
  /** Polls persisted cross-process commits, dirties affected watches, and schedules a pump pass. */
  catchUpCrossProcess(): number[];
  /**
   * Synchronously drains all watches currently due at `nowMs`, a time of the engine's clock (defaults to
   * `clock.monotonic() ?? clock.now()`). Throws `INVALID_ARGUMENT` inside a transaction or a `read()`, as a watch reads
   * the database after it.
   */
  flushSync(nowMs?: number): number;
  /** True when no watches are dirty or currently running. */
  settled(): boolean;
  /** Resolves as soon as all watches are settled (`settled() === true`). */
  settledAsync(): Promise<void>;
  /** True when all watches are caught up (or, with `soon: true`, have no immediately due work). */
  caughtUp(soon?: boolean): boolean;
  /**
   * Registers a one-shot listener invoked as soon as all watches are settled (`settled() === true`).
   * If already settled, invokes `listener` immediately and returns a no-op unsubscribe function.
   */
  onSettled(listener: () => void): () => void;
  /** Unregisters and stops every active watch on this engine. */
  stopAll(): void;
}

/** The latest time that the native watch scheduler takes. It takes a later one for this one. */
const LATEST_NOW_MS = 7_258_118_400_000;

/**
 * The time of a clock that can be set back, as one that only goes on. After a step back it goes on from the last time, by
 * what the clock advances from there. Were it to wait for the clock to get back to that time, so would every watch.
 */
class SteadyTime {
  readonly #read: () => unknown;
  #lastMs = 0;
  /** What to add to a reading of the clock. */
  #offsetMs = 0;

  constructor(read: () => unknown) {
    this.#read = read;
  }

  get lastMs(): number {
    return this.#lastMs;
  }

  now(): number {
    const raw = this.#read();
    if (typeof raw !== 'number' || !Number.isFinite(raw)) return this.#lastMs;
    const readMs = Math.trunc(raw);
    const nowMs = readMs + this.#offsetMs;
    // Past the latest time, time would stand still for the scheduler until the clock is back from there.
    if (nowMs >= this.#lastMs && nowMs <= LATEST_NOW_MS) this.#lastMs = nowMs;
    else this.#offsetMs = this.#lastMs - readMs;
    return this.#lastMs;
  }

  /** The time here when the clock reads `readMs`. */
  at(readMs: number): number {
    return Math.max(0, readMs + this.#offsetMs);
  }
}

/**
 * Creates the default monotonic system clock backed by `performance.now()` (when available, falling
 * back to monotonic `Date.now()`) and global timers, with zero Node-specific type dependencies.
 */
export function createSystemClock(): EarsClock & AfterClock {
  const perf = (globalThis as { readonly performance?: { readonly now?: () => number } }).performance;
  const hasPerf = typeof perf?.now === 'function';
  const startWallMs = Math.max(0, Math.trunc(Date.now()));
  const startPerfMs = hasPerf ? (perf!.now as () => number)() : 0;
  const time = new SteadyTime(() => (hasPerf ? startWallMs + ((perf!.now as () => number)() - startPerfMs) : Date.now()));
  const now = (): number => time.now();
  return {
    now,
    monotonic: now,
    after: (ms, run, background) => {
      const handle = globalThis.setTimeout(run, ms);
      if (background) unrefTimer(handle);
      return () => {
        globalThis.clearTimeout(handle);
      };
    },
    setTimeout: (callback, delayMs) => globalThis.setTimeout(callback, delayMs),
    clearTimeout: (handle) => {
      globalThis.clearTimeout(handle as ReturnType<typeof globalThis.setTimeout>);
    },
  };
}

/**
 * Compile-time exhaustive retry policy for every canonical `EarsErrorCode`.
 * - `'fatal_handle'`: the database handle itself is permanently unusable (`PANICKED`, `POISONED`, `CORRUPTED`,
 *   `DURABILITY_FAILED`); fail-stop the entire watch pump, deactivate all watches, notify all error handlers,
 *   and settle cleanly without calling dead native methods.
 * - `'permanent_watch'`: this watch's query can no longer succeed on the current schema/handle; unregister it.
 * - `'transient'`: apply bounded exponential backoff so failing watches never livelock at 0ms.
 */
type WatchErrorPolicy = 'transient' | 'permanent_watch' | 'fatal_handle';

const WATCH_ERROR_POLICY: Readonly<Record<EarsErrorCode, WatchErrorPolicy>> = Object.freeze({
  INVALID_ARGUMENT: 'permanent_watch',
  INVALID_WIRE_FRAME: 'permanent_watch',
  INVALID_SCHEMA: 'permanent_watch',
  SCHEMA_CHANGED: 'transient',
  UNKNOWN_TYPE: 'permanent_watch',
  TYPE_ARCHIVED: 'permanent_watch',
  UNKNOWN_FIELD: 'permanent_watch',
  UNKNOWN_RELATION: 'permanent_watch',
  UNKNOWN_INDEX: 'permanent_watch',
  ENTITY_NOT_FOUND: 'transient',
  ENTITY_ALREADY_EXISTS: 'transient',
  ENTITY_TRASHED: 'transient',
  ENTITY_NOT_TRASHED: 'transient',
  RELATION_NOT_FOUND: 'transient',
  RELATION_ALREADY_EXISTS: 'transient',
  VALIDATION_FAILED: 'permanent_watch',
  UNIQUE_VIOLATION: 'transient',
  CARDINALITY_VIOLATION: 'transient',
  CYCLE_DETECTED: 'transient',
  REFERENCED: 'transient',
  ENDPOINT_MISMATCH: 'permanent_watch',
  TYPE_MISMATCH: 'permanent_watch',
  HOOK_ABORTED: 'transient',
  HOOK_CYCLE_LIMIT: 'transient',
  ASYNC_CALLBACK_FORBIDDEN: 'permanent_watch',
  INDEX_BUILD_FAILED: 'transient',
  INDEX_NOT_READY: 'transient',
  RESOURCE_LIMIT: 'transient',
  CANCELLED: 'transient',
  STORAGE_FULL: 'transient',
  TXN_FULL: 'transient',
  CORRUPTED: 'fatal_handle',
  DURABILITY_FAILED: 'fatal_handle',
  POISONED: 'fatal_handle',
  IO: 'transient',
  INTERNAL: 'transient',
  CLOSED: 'permanent_watch',
  READ_ONLY: 'transient',
  NO_DATABASE: 'permanent_watch',
  DATABASE_LOCKED: 'transient',
  ALREADY_EXISTS: 'permanent_watch',
  PANICKED: 'fatal_handle',
  ALREADY_LOADED: 'permanent_watch',
  WRONG_FORMAT: 'fatal_handle',
  NOT_A_DATABASE: 'fatal_handle',
  DATA_REPLACED: 'transient',
  WRITE_CONFLICT: 'transient',
  CURSOR_MOVED: 'transient',
  SNAPSHOT_EXPIRED: 'transient',
  DURABILITY_LOST: 'transient',
  NOT_IN_HISTORY: 'transient',
});

const INITIAL_TRANSIENT_BACKOFF_MS = 50;
const MAX_TRANSIENT_BACKOFF_MS = 30_000;
const DEFAULT_TURN_SLICE_MS = 8;
const UNHANDLED_WATCH_ERROR = 'a watch failed (its onError or the engine\'s onWatchError would get this instead):';

type DeliverAnswer = (answer: QueryAnswer, watch: WatchHandle) => void;

interface WatchEntry {
  readonly id: number;
  readonly spec: QuerySpec;
  readonly deliver: (answer: QueryAnswer) => void;
  readonly onError: ((error: EarsError) => void) | undefined;
  active: boolean;
  /** Measured wall-clock duration (ms) of the previous rerun, fed into Rust's adaptive backoff. */
  lastCostMs: number;
  /** Backoff state for transient rerun failures so a broken watch never spins at 0ms. */
  backoffMs: number;
  backoffUntilMs: number;
}

/**
 * Instance-scoped sans-I/O watch pump.
 *
 * All invalidation tracking, coalescing, adaptive throttling, and turn-slicing state lives inside
 * Rust's `LiveQueryHub` on `EarsDatabase`; this pump drives `nextDueWatch` / `rerunWatch` using
 * a single injectable `EarsClock` timer (zero hidden Rust background timer threads).
 */
/** Internal bridge connecting closure `engine.watch(read, heard)` watches to `WatchPump`. */
export interface ClosureWatchBridge {
  readonly activeCount: () => number;
  readonly isSettled: () => boolean;
  readonly onMutation: () => void;
  readonly resumePending: () => void;
  readonly flushSync: () => number;
  readonly stopAll: (permanent?: boolean, failure?: EarsError) => void;
  readonly inScope?: () => boolean;
  readonly ownsOuterUnit?: () => boolean;
  readonly deferUntilScopeExit?: (callback: () => void) => boolean;
}

type DrainDueWatchResult =
  | { readonly kind: 'ownerFilter' }
  | { readonly kind: 'idle'; readonly nextWakeDelayMs: number | null; readonly settled: boolean }
  | {
      readonly kind: 'ran';
      readonly watchId: number;
      readonly answer: QueryAnswer;
      readonly changed: boolean;
      readonly costMs: number;
    }
  | {
      readonly kind: 'error';
      readonly watchId: number;
      readonly error: {
        readonly code: string;
        readonly message: string;
        readonly path?: string;
        readonly declaredBy?: string;
      };
    };

type FastWatchDatabase = EarsDatabase & {
  drainDueWatch?: (
    nowMs?: number | undefined | null,
    elapsedTurnMs?: number | undefined | null,
    expectedWatchCount?: number | undefined | null,
  ) => DrainDueWatchResult;
  rerunStoredWatch?: (
    watchId: number,
    nowMs?: number | undefined | null,
    costMs?: number | undefined | null,
  ) => { readonly answer: QueryAnswer; readonly changed: boolean };
};

function hasDirectNativeWatchMethods(db: EarsDatabase): boolean {
  const proto = Object.getPrototypeOf(db) as Record<string, unknown> | null;
  if (proto === null) return false;
  const rec = db as unknown as Record<string, unknown>;
  return (
    rec['rerunWatch'] === proto['rerunWatch'] &&
    rec['nextDueWatch'] === proto['nextDueWatch'] &&
    rec['tickWatches'] === proto['tickWatches'] &&
    rec['beginWatchRun'] === proto['beginWatchRun'] &&
    rec['abortWatchRun'] === proto['abortWatchRun']
  );
}

/** Shared by all pumps attached to one database. Keep only active owners and pending listeners alive. */
export class WatchGroup {
  readonly owners = new Set<WatchPump>();
  readonly waiting = new Set<WatchPump>();
  readonly unscheduledQueries = new Set<WatchPump>();
  readonly maintenance = new Set<TimerSlot>();
  closed = false;
  stopped = false;

  scheduleQueryWatches(except?: WatchPump): void {
    if (this.stopped || (this.owners.size === 1 && except && this.owners.has(except))) return;
    for (const owner of [...this.owners]) {
      if (owner !== except) owner.scheduleQueryWatches();
    }
  }

  notifyMutation(): void {
    if (this.owners.size === 0) return;
    // A synchronous clock or an error callback may stop a peer during dispatch.
    for (const owner of [...this.owners]) owner.onDatabaseMutation();
  }

  notifySettlement(): void {
    // The native query scheduler is per database. A sibling's drain or unregister
    // can release waiters on any pump, even one with no local timer left to fire.
    if (this.stopped || this.waiting.size === 0) return;
    for (const owner of [...this.waiting]) owner.checkSettlement();
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const timer of this.maintenance) timer.dispose();
    this.maintenance.clear();
    this.stopWatches();
  }

  // The raw scheduler stops permanently. Per-engine stopAll() stays reusable.
  stopWatches(): void {
    if (this.stopped) return;
    this.stopped = true;
    for (const owner of new Set([...this.owners, ...this.waiting])) owner.markClosed();
  }
}

/**
 * What a run adds to the wait before the next one, which is a multiple of it. A clock that is set ahead during a run
 * makes it look like hours, so no run counts for more than the longest backoff.
 */
function countedCost(costMs: number): number {
  return Math.min(MAX_TRANSIENT_BACKOFF_MS, Math.max(1, costMs));
}

interface WakeSubscription {
  unsubscribe?: () => void;
  pending: boolean;
  backoffMs: number;
  retryFailed: boolean;
}

export class WatchPump implements WatchController {
  readonly #db: EarsDatabase;
  readonly #onWatchError: ((error: EarsError) => void) | undefined;
  readonly #observer: EarsOperationObserver | undefined;
  readonly #turnSliceMs: number;
  readonly #isInWriteTxn: (() => boolean) | undefined;
  readonly #crossProcessWake: CrossProcessWakeSource | undefined;
  readonly #closureBridge: ClosureWatchBridge | undefined;
  readonly #warnSlowWatch: ((info: SlowWatchWarning) => void) | undefined;
  readonly #slowWatchThresholdMs: number;
  readonly #timer: TimerSlot;
  readonly #entries = new Map<number, WatchEntry>();
  readonly #group: WatchGroup;
  readonly #settledListeners = new Set<{ readonly run: () => void; readonly fail?: (err: EarsError) => void }>();
  readonly #wakeRetry: TimerSlot;
  #subscription: WakeSubscription | undefined;
  #pumping = false;
  #settlementQueued = false;
  #rescheduleAfterPump = false;
  #stopped = false;
  #stopGeneration = 0;
  readonly #time: SteadyTime;

  constructor(
    db: EarsDatabase,
    clock: EarsClock | AfterClock,
    onWatchError?: (error: EarsError) => void,
    observer?: EarsOperationObserver,
    turnSliceMs = DEFAULT_TURN_SLICE_MS,
    isInWriteTxn?: () => boolean,
    crossProcessWake?: CrossProcessWakeSource,
    closureBridge?: ClosureWatchBridge,
    warn?: EarsWarnOptions,
    group = new WatchGroup(),
  ) {
    if (!Number.isSafeInteger(turnSliceMs) || turnSliceMs < 1) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        `watchTurnSliceMs must be a positive safe integer, got ${String(turnSliceMs)}`,
      );
    }
    this.#db = db;
    this.#group = group;
    this.#time = new SteadyTime(() => (typeof clock.monotonic === 'function' ? clock.monotonic() : clock.now()));
    this.#timer = new TimerSlot(clock, error => this.#queryScheduleFailed(error));
    this.#wakeRetry = new TimerSlot(clock, error => {
      if (this.#subscription?.pending) {
        this.#subscription.retryFailed = true;
        this.rejectSettlement(toEarsError(error));
      }
      this.reportWatchError(error);
    });
    this.#onWatchError = onWatchError;
    this.#observer = observer;
    this.#turnSliceMs = turnSliceMs;
    this.#isInWriteTxn = isInWriteTxn;
    this.#crossProcessWake = crossProcessWake;
    this.#closureBridge = closureBridge;
    this.#warnSlowWatch = warn?.slowWatch;
    const rawThreshold = warn?.slowWatchThresholdMs;
    this.#slowWatchThresholdMs =
      rawThreshold !== undefined && Number.isFinite(rawThreshold) ? Math.max(0, rawThreshold) : 16;
  }

  #hasAnyWatches(): boolean {
    return this.#entries.size > 0 || (this.#closureBridge?.activeCount() ?? 0) > 0;
  }

  ensureWakeSubscribed(): void {
    this.#ensureWakeSubscribed();
  }

  notifyClosureSettled(): void {
    if (!this.#hasAnyWatches()) {
      this.#teardownWakeSubscription();
    }
    if (!this.#pumping) {
      this.#notifySettledIfReady();
    }
  }

  #ensureWakeSubscribed(): void {
    if (this.#stopped || this.#group.stopped || !this.#hasAnyWatches()) return;
    this.#group.owners.add(this);
    if (this.#crossProcessWake === undefined || this.#subscription !== undefined) return;
    // Native subscription is refused inside a read or transaction.
    if (this.#closureBridge?.deferUntilScopeExit?.(() => this.#ensureWakeSubscribed())) return;
    const source: WakeSubscription = { pending: false, backoffMs: 0, retryFailed: false };
    this.#subscription = source;
    try {
      const unsubscribe = this.#crossProcessWake.subscribe(() => {
        if (source !== this.#subscription || (source.pending && !source.retryFailed)) return;
        source.pending = true;
        this.#processWake(source);
      });
      if (source === this.#subscription) source.unsubscribe = unsubscribe;
      else unsubscribe(); // The source may have fired and stopped the pump inline.
    } catch {
      // Never fail watch registration if the optional OS watcher cannot attach.
      if (source === this.#subscription) this.#cancelWakeSubscription();
    }
  }

  #processWake(source: WakeSubscription): void {
    if (source !== this.#subscription || !source.pending) return;
    source.retryFailed = false;
    if (this.#closureBridge?.deferUntilScopeExit?.(() => this.#processWake(source))) return;
    if (!this.#isInWriteTxnNow()) {
      try {
        this.catchUpCrossProcess();
        return;
      } catch (error) {
        const failure = toEarsError(error);
        if (this.#handlePumpReadError(failure) || source !== this.#subscription || !source.pending) return;
        if (WATCH_ERROR_POLICY[failure.code] !== 'transient') {
          source.pending = false;
          this.rejectSettlement(failure);
          this.checkSettlement();
          return;
        }
      }
    }
    // A native wake advances its cursor before notifying us. Keep this hint
    // until catch-up succeeds, even if no further external writes arrive.
    source.backoffMs = source.backoffMs === 0
      ? INITIAL_TRANSIENT_BACKOFF_MS
      : Math.min(MAX_TRANSIENT_BACKOFF_MS, source.backoffMs * 2);
    this.#wakeRetry.arm(source.backoffMs, () => this.#processWake(source));
  }

  #cancelWakeSubscription(): void {
    const source = this.#subscription;
    this.#subscription = undefined;
    this.#wakeRetry.cancel();
    try {
      source?.unsubscribe?.();
    } catch {
      // Isolate throwing wake unsubscribe.
    }
  }

  #teardownWakeSubscription(): void {
    this.#group.owners.delete(this);
    this.#group.unscheduledQueries.delete(this);
    this.#cancelWakeSubscription();
  }

  #nowMs(): number {
    return this.#time.now();
  }

  #emitSlowWatch(entry: WatchEntry, costMs: number): void {
    if (this.#warnSlowWatch !== undefined && costMs >= this.#slowWatchThresholdMs) {
      try {
        this.#warnSlowWatch({ watchId: entry.id, costMs, spec: entry.spec });
      } catch {
        // Isolate user warning callback.
      }
    }
  }

  get activeCount(): number {
    return this.#entries.size + (this.#closureBridge?.activeCount() ?? 0);
  }

  register(
    spec: QuerySpec,
    deliver: DeliverAnswer,
    options?: WatchOptions,
    onSuppressImmediate?: DeliverAnswer,
  ): WatchHandle {
    if (this.#stopped || this.#group.stopped) {
      throw new EarsError('CLOSED', 'Cannot register a watch after the engine has stopped');
    }
    const generation = this.#stopGeneration;
    const policy: WatchPolicyOptions = {};
    if (options?.mode !== undefined) policy.mode = options.mode;
    if (options?.minGapMs !== undefined) policy.minGapMs = options.minGapMs;
    if (options?.adaptiveMultiplier !== undefined) policy.adaptiveMultiplier = options.adaptiveMultiplier;
    // Read remaining option getters BEFORE registering in Rust so a hostile getter never leaks `reg.watchId`.
    const onError = options?.onError;
    const immediate = options?.immediate !== false;

    const nowMs = this.#nowMs();
    const finish = this.#observer?.start({ kind: 'read', ops: 1, watch: true, inUnit: false });
    let reg;
    try {
      reg = this.#db.registerWatch(spec, policy, nowMs);
    } catch (error) {
      const earsErr = toEarsError(error);
      finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
      throw earsErr;
    }

    try {
      try {
        finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      } catch (observerErr) {
        // Never leak an unregistered Rust watch (or wedge settled() to false) if observer.finish throws.
        try {
          this.#db.unregisterWatch(reg.watchId);
        } catch {
          // Best-effort if DB closed.
        }
        throw observerErr;
      }

      const entry: WatchEntry = {
        id: reg.watchId,
        spec,
        deliver: (answer) => {
          const delivered: unknown = deliver(answer, handle);
          if (delivered !== undefined) {
            observeRejection(delivered, error => this.#reportError(entry, toEarsError(error), true));
          }
        },
        onError,
        active: true,
        lastCostMs: 1,
        backoffMs: 0,
        backoffUntilMs: 0,
      };
      const self = this;
      const handle: WatchHandle = {
        get id(): number {
          return entry.id;
        },
        get active(): boolean {
          return entry.active;
        },
        stop(): void {
          self.#unregister(entry.id);
        },
        [Symbol.dispose](): void {
          self.#unregister(entry.id);
        },
      };
      // A clock, observer or wake subscription may stop the owner during
      // registration. Never publish or deliver an abandoned registration.
      this.#entries.set(reg.watchId, entry);
      if (this.#stopped || this.#group.stopped || generation !== this.#stopGeneration) {
        this.#unregister(entry.id);
      } else {
        this.#ensureWakeSubscribed();
      }

      if (entry.active) {
        try {
          if (immediate) entry.deliver(reg.answer);
          else onSuppressImmediate?.(reg.answer, handle);
        } catch (error) {
          try {
            this.#reportError(entry, toEarsError(error), false);
          } catch (handlerError) {
            this.#unregister(entry.id);
            throw handlerError;
          }
        }
      }

      return handle;
    } finally {
      // If a cross-process schema bump during registration or a concurrent write inside the
      // immediate callback dirtied this or any sibling watch, schedule a wake even on error cleanup.
      if (!this.#group.stopped && this.#group.owners.size > 0) {
        try {
          if (!this.#db.watchesSettled()) this.#group.scheduleQueryWatches();
        } catch (err) {
          this.#handlePumpReadError(err);
        }
      }
    }
  }

  notifyMutation(): void {
    this.#group.notifyMutation();
  }

  reportWatchError(error: unknown): void {
    try {
      const reported = toEarsError(error);
      if (this.#onWatchError === undefined) reportUnhandled(UNHANDLED_WATCH_ERROR, reported);
      else this.#onWatchError(reported);
    } catch {
      // An owner's error sink cannot change the writer's result or block other owners.
    }
  }

  onDatabaseMutation(): void {
    if (this.#stopped) return;
    try {
      this.#closureBridge?.onMutation();
    } catch (err) {
      this.reportWatchError(err);
    }
    this.scheduleQueryWatches();
  }

  scheduleQueryWatches(): void {
    if (this.#stopped || this.#entries.size === 0) return;
    if (this.#pumping) {
      this.#rescheduleAfterPump = true;
      return;
    }
    try {
      this.#scheduleNext(this.#nowMs());
    } catch (err) {
      this.#queryScheduleFailed(err);
    }
  }

  #queryScheduleFailed(error: unknown): void {
    if (!this.#timer.armed && this.#entries.size > 0 && !this.#stopped) {
      // All query owners wait for the same native scheduler. Closure-only
      // owners settle independently and must retain their own waiters.
      this.#group.unscheduledQueries.add(this);
      const failure = toEarsError(error);
      for (const owner of this.#group.waiting) owner.rejectSettlement(failure, true);
    }
    this.reportWatchError(error);
  }

  #resumeQuerySettlement(): void {
    if (this.#entries.size === 0 || this.#settledListeners.size === 0) return;
    // A transient clock failure may have left a peer dirty with no timer.
    // Only that peer may claim its watches, using its own clock.
    if (this.#group.unscheduledQueries.size > 0) {
      for (const peer of [...this.#group.unscheduledQueries]) {
        if (peer !== this) peer.scheduleQueryWatches();
      }
    }
    if (!this.#pumping && !this.#timer.armed) this.scheduleQueryWatches();
  }

  notifyUnitFinished(didWrite: boolean, aborted = false): void {
    if (!didWrite) this.#closureBridge?.resumePending();
    if (didWrite) {
      this.notifyMutation();
    } else {
      if (aborted) this.scheduleQueryWatches();
      this.#resumeQuerySettlement();
    }
    if (!this.#pumping) {
      this.#notifySettledIfReady();
    }
  }

  #isInWriteTxnNow(): boolean {
    if (this.#isInWriteTxn?.()) return true;
    try {
      return this.#db.inUnit();
    } catch {
      return false;
    }
  }

  catchUpCrossProcess(): number[] {
    if (this.#stopped) return [];
    let dirtied: number[];
    try {
      dirtied = this.#db.catchUpCrossProcess(this.#nowMs());
    } catch (error) {
      throw toEarsError(error);
    }
    if (this.#subscription?.pending) {
      this.#subscription.pending = false;
      this.#subscription.backoffMs = 0;
      this.#subscription.retryFailed = false;
      this.#wakeRetry.cancel();
    }
    // The native return value contains query IDs only. Closure subscriptions
    // must check their tracked ranges even when there are zero query watches.
    this.notifyMutation();
    this.checkSettlement();
    return dirtied;
  }

  flushSync(nowMs?: number): number {
    if (this.#isInWriteTxnNow()) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        'watches.flushSync() cannot be called inside an active write transaction or beforeCommit hook',
      );
    }
    if (this.#closureBridge?.inScope?.()) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        'watches.flushSync() cannot be called inside read(), a read-only transaction or the read of a watch: call it after that returns',
      );
    }
    if (this.#stopped || !this.#hasAnyWatches()) return 0;
    let startMs: number;
    if (nowMs === undefined) {
      startMs = this.#nowMs();
    } else {
      if (
        typeof nowMs !== 'number'
        || !Number.isFinite(nowMs)
        || nowMs < 0
        || Math.trunc(nowMs) > Number.MAX_SAFE_INTEGER
      ) {
        throw new EarsError(
          'INVALID_ARGUMENT',
          `nowMs must be a non-negative safe integer timestamp, got ${String(nowMs)}`,
        );
      }
      try {
        this.#nowMs();
      } catch {
        // The time given stands in for a clock that throws.
      }
      startMs = this.#time.at(Math.trunc(nowMs));
    }
    let totalRan = 0;
    for (let pass = 0; pass < 16; pass++) {
      const queryRan = this.#entries.size > 0 ? this.#drain(startMs, false) : 0;
      const closureRan = this.#closureBridge?.flushSync() ?? 0;
      const ran = queryRan + closureRan;
      totalRan += ran;
      if (ran === 0 || this.#stopped) break;
    }
    return totalRan;
  }

  settled(): boolean {
    if (this.#stopped || this.#group.stopped) return true;
    if (this.#subscription?.pending) return false;
    if (!this.#hasAnyWatches()) return true;
    if (this.#pumping) return false;
    const closureSettled = this.#closureBridge?.isSettled() ?? true;
    if (!closureSettled) return false;
    if (this.#entries.size === 0) return true;
    try {
      return this.#db.watchesSettled();
    } catch (error) {
      throw toEarsError(error);
    }
  }

  settledAsync(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let alreadySettled = false;
      try {
        alreadySettled = !this.#isInWriteTxnNow() && this.settled();
      } catch (error) {
        reject(toEarsError(error));
        return;
      }
      if (alreadySettled) {
        resolve();
        return;
      }
      const token = { run: resolve, fail: reject };
      this.#settledListeners.add(token);
      this.#group.waiting.add(this);
      this.#resumeSettlement();
    });
  }

  caughtUp(soon?: boolean): boolean {
    if (this.#stopped || this.#group.stopped) return true;
    if (this.#subscription?.pending) return false;
    const closureSettled = this.#closureBridge?.isSettled() ?? true;
    if (!closureSettled) return false;
    if (this.#entries.size === 0) return true;
    try {
      return this.#db.caughtUp(this.#nowMs(), soon ?? false);
    } catch (error) {
      throw toEarsError(error);
    }
  }

  onSettled(listener: () => void): () => void {
    if (!this.#isInWriteTxnNow() && this.settled()) {
      listener();
      return () => {};
    }
    const token = { run: listener };
    this.#settledListeners.add(token);
    this.#group.waiting.add(this);
    this.#resumeSettlement();
    return () => {
      this.#settledListeners.delete(token);
      if (this.#settledListeners.size === 0) this.#group.waiting.delete(this);
    };
  }

  stopAll(): void {
    this.#stopGeneration++;
    this.#rescheduleAfterPump = false;
    this.#timer.cancel();
    this.#teardownWakeSubscription();
    const watchIds = [...this.#entries.keys()];
    for (const watchId of watchIds) {
      this.#unregister(watchId);
    }
    this.#closureBridge?.stopAll(this.#stopped);
    this.#notifySettledIfReady();
  }

  #resumeSettlement(): void {
    if (this.#isInWriteTxnNow()) {
      this.#deferForeignSettlement();
      return;
    }
    if (this.#subscription?.retryFailed) this.#processWake(this.#subscription);
    this.#closureBridge?.resumePending();
    this.#resumeQuerySettlement();
  }

  #deferForeignSettlement(): void {
    if (this.#settlementQueued || this.#closureBridge?.ownsOuterUnit?.()) return;
    // A clock may invoke a zero-delay wake inline, still inside the unit.
    // One microtask lets a synchronous raw or sibling transaction unwind.
    this.#settlementQueued = true;
    queueMicrotask(() => {
      this.#settlementQueued = false;
      if (this.#settledListeners.size === 0) return;
      this.#resumeSettlement();
      this.checkSettlement();
    });
  }

  markClosed(): void {
    this.#stopped = true;
    this.#timer.dispose();
    this.stopAll();
    if (!this.#pumping) this.#notifySettledIfReady();
  }

  checkSettlement(): void {
    if (!this.#pumping) this.#notifySettledIfReady();
  }

  // A failed scheduler must not strand promise waiters. Keep subscriptions
  // registered for the next successful drain or explicit flush.
  rejectSettlement(error: EarsError, queriesOnly = false): void {
    if (queriesOnly && this.#entries.size === 0) return;
    for (const listener of this.#settledListeners) {
      if (listener.fail === undefined) continue;
      this.#settledListeners.delete(listener);
      listener.fail(error);
    }
    if (this.#settledListeners.size === 0) this.#group.waiting.delete(this);
  }

  #notifySettledIfReady(): void {
    if (this.#settledListeners.size === 0) return;
    if (this.#isInWriteTxnNow()) {
      this.#deferForeignSettlement();
      return;
    }
    let isSettled: boolean;
    try {
      isSettled = this.settled();
    } catch (error) {
      const earsErr = toEarsError(error);
      const listeners = [...this.#settledListeners];
      this.#settledListeners.clear();
      this.#group.waiting.delete(this);
      for (const token of listeners) {
        try {
          token.fail?.(earsErr);
        } catch {
          // Isolate listener errors.
        }
      }
      return;
    }
    if (!isSettled) return;
    const listeners = [...this.#settledListeners];
    this.#settledListeners.clear();
    this.#group.waiting.delete(this);
    for (const token of listeners) {
      try {
        token.run();
      } catch {
        // Isolate listener exceptions so remaining settled listeners still run.
      }
    }
  }

  #unregister(watchId: number): void {
    const entry = this.#entries.get(watchId);
    if (!entry) return;
    entry.active = false;
    this.#entries.delete(watchId);
    try {
      this.#db.unregisterWatch(watchId);
    } catch {
      // Ignore if DB was already closed.
    }
    if (this.#entries.size === 0) {
      this.#timer.cancel();
      this.#group.unscheduledQueries.delete(this);
      if (!this.#hasAnyWatches()) {
        this.#teardownWakeSubscription();
      }
    }
    if (!this.#pumping) this.#group.notifySettlement();
  }

  #armTimer(nowMs: number, delayMs: number): void {
    this.#timer.arm(delayMs, () => {
      if (this.#stopped) return;
      let fireNow = this.#time.lastMs;
      try {
        fireNow = this.#nowMs();
      } catch (clockErr) {
        this.reportWatchError(clockErr);
      }
      this.#drain(fireNow, true);
    }, nowMs);
  }

  #computeNextDelay(nowMs: number): number | undefined {
    let tick;
    try {
      tick = this.#db.tickWatches(nowMs);
    } catch (err) {
      this.#handlePumpReadError(err);
      return this.#stopped ? undefined : INITIAL_TRANSIENT_BACKOFF_MS;
    }
    if (tick.dueIds.length === 0 && tick.nextWakeDelayMs === null) {
      return undefined;
    }
    let delayMs: number | undefined;
    if (tick.dueIds.length > 0) {
      // Only consider due watches owned by THIS pump (never spin for sibling engines' watches!).
      let earliestReadyDelay = Infinity;
      for (const id of tick.dueIds) {
        const entry = this.#entries.get(id);
        if (!entry || !entry.active) continue;
        const wait = entry.backoffUntilMs > nowMs ? entry.backoffUntilMs - nowMs : 0;
        if (wait < earliestReadyDelay) earliestReadyDelay = wait;
      }
      if (Number.isFinite(earliestReadyDelay)) {
        delayMs = earliestReadyDelay;
      }
    }
    // Always consider cooldown watches (`nextWakeDelayMs`) alongside backed-off due watches
    // so a failing watch in exponential backoff can never stall healthy watches up to 30s!
    if (tick.nextWakeDelayMs !== null) {
      const cooldown = Math.max(0, tick.nextWakeDelayMs);
      delayMs = delayMs === undefined ? cooldown : Math.min(delayMs, cooldown);
    }
    return delayMs;
  }

  #scheduleNext(nowMs: number): void {
    this.#group.unscheduledQueries.delete(this);
    if (this.#stopped || this.#entries.size === 0) {
      this.#timer.cancel();
      this.#notifySettledIfReady();
      return;
    }
    const delayMs = this.#computeNextDelay(nowMs);
    if (delayMs === undefined) {
      this.#timer.cancel();
      this.#notifySettledIfReady();
      return;
    }
    this.#armTimer(nowMs, delayMs);
  }

  #failStopHandle(error: EarsError, firstEntry?: WatchEntry): void {
    this.#stopped = true;
    this.#timer.dispose();
    this.#teardownWakeSubscription();
    this.#closureBridge?.stopAll(true, error);
    const remaining = [...this.#entries.values()];
    this.#entries.clear();
    if (firstEntry !== undefined) {
      firstEntry.active = false;
    }
    for (const entry of remaining) {
      entry.active = false;
    }
    if (firstEntry !== undefined) {
      this.#reportError(firstEntry, error, true);
    }
    for (const entry of remaining) {
      if (firstEntry === undefined || entry.id !== firstEntry.id) {
        this.#reportError(entry, error, true);
      }
    }
  }

  #handlePumpReadError(err: unknown): boolean {
    const earsErr = toEarsError(err);
    if (isFatalHandleError(earsErr.code)) {
      this.#failStopHandle(earsErr);
      if (!this.#pumping) {
        this.#notifySettledIfReady();
      }
      return true;
    }
    this.reportWatchError(earsErr);
    return false;
  }

  #safeAbortWatchRun(watchId: number, nowMs: number): void {
    try {
      this.#db.abortWatchRun(watchId, true, nowMs);
    } catch {
      // Best-effort if DB closed.
    }
  }

  #applyTransientBackoff(entry: WatchEntry, nowMs: number, failedThisTurn: Set<number>): void {
    failedThisTurn.add(entry.id);
    entry.backoffMs =
      entry.backoffMs === 0
        ? INITIAL_TRANSIENT_BACKOFF_MS
        : Math.min(MAX_TRANSIENT_BACKOFF_MS, entry.backoffMs * 2);
    entry.backoffUntilMs = nowMs + entry.backoffMs;
  }

  #drain(startNowMs: number, scheduleTail: boolean): number {
    if (this.#pumping || this.#stopped) return 0;
    this.#group.unscheduledQueries.delete(this);
    this.#pumping = true;
    this.#rescheduleAfterPump = false;
    let ran = 0;
    let nextWakeDelayMs: number | undefined;
    let sawBackoff = false;
    const failedThisTurn = new Set<number>();

    try {
      const turnStart = startNowMs;
      const maxIterations = Math.max(64, this.#entries.size * 8);
      for (let i = 0; i < maxIterations; i++) {
        if (this.#stopped || this.#entries.size === 0) break;
        let nowMs = startNowMs;
        if (scheduleTail) {
          try {
            nowMs = this.#nowMs();
          } catch (clockErr) {
            this.reportWatchError(clockErr);
          }
        }
        const elapsedTurnMs = Math.max(0, nowMs - turnStart);
        // Enforce the cooperative turn slice across both healthy and backed-off drains.
        if (scheduleTail && ran > 0 && elapsedTurnMs >= this.#turnSliceMs) {
          nextWakeDelayMs = 0;
          break;
        }
        let watchId: number | undefined;
        const fastDb = this.#db as FastWatchDatabase;
        const directNative = hasDirectNativeWatchMethods(this.#db);

        // Single-crossing native fast path (`drainDueWatch`): claims & runs the next due watch
        // using its stored compiled spec in ONE N-API call (down from 3 crossings + JS QuerySpec re-parse).
        let useOwnerFiltered = this.#hasBlockedEntries(nowMs, failedThisTurn);
        if (
          !useOwnerFiltered &&
          directNative &&
          this.#observer === undefined &&
          typeof fastDb.drainDueWatch === 'function'
        ) {
          let runStart = nowMs;
          try {
            runStart = this.#nowMs();
          } catch {
            // Keep `nowMs` if custom clock throws.
          }
          let drained: DrainDueWatchResult;
          try {
            drained = fastDb.drainDueWatch(nowMs, elapsedTurnMs, this.#entries.size);
          } catch (drainErr) {
            if (!this.#handlePumpReadError(drainErr)) {
              nextWakeDelayMs =
                nextWakeDelayMs === undefined
                  ? INITIAL_TRANSIENT_BACKOFF_MS
                  : Math.min(nextWakeDelayMs, INITIAL_TRANSIENT_BACKOFF_MS);
            }
            break;
          }
          if (drained.kind === 'idle') {
            nextWakeDelayMs = drained.nextWakeDelayMs ?? undefined;
            break;
          }
          if (drained.kind === 'ran') {
            const fastEntry = this.#entries.get(drained.watchId);
            if (!fastEntry || !fastEntry.active) {
              continue;
            }
            let runEnd = runStart;
            try {
              runEnd = this.#nowMs();
            } catch {
              // Keep `runStart` if custom clock throws.
            }
            const actualElapsedMs = Math.max(0, runEnd - runStart);
            fastEntry.lastCostMs = countedCost(Math.max(drained.costMs, actualElapsedMs));
            this.#emitSlowWatch(fastEntry, actualElapsedMs);
            fastEntry.backoffMs = 0;
            fastEntry.backoffUntilMs = 0;
            ran++;
            if (fastEntry.active && drained.changed) {
              try {
                fastEntry.deliver(drained.answer);
              } catch (callbackErr) {
                this.#reportError(fastEntry, toEarsError(callbackErr), true);
              }
            }
            continue;
          }
          if (drained.kind === 'error') {
            const fastEntry = this.#entries.get(drained.watchId);
            if (!fastEntry || !fastEntry.active) {
              // Never unregister or fail-stop a watch we do not own (shared-DB race).
              this.#safeAbortWatchRun(drained.watchId, nowMs);
              continue;
            }
            const earsErr = new EarsError(
              drained.error.code as ConstructorParameters<typeof EarsError>[0],
              drained.error.message,
              {
                ...(drained.error.path !== undefined && { path: drained.error.path }),
                ...(drained.error.declaredBy !== undefined && { declaredBy: drained.error.declaredBy }),
              },
            );
            failedThisTurn.add(drained.watchId);
            const policy = WATCH_ERROR_POLICY[earsErr.code];
            if (policy === 'fatal_handle' || earsErr.code === 'CLOSED') {
              this.#failStopHandle(earsErr, fastEntry);
              break;
            }
            if (policy === 'permanent_watch') {
              this.#unregister(drained.watchId);
            } else {
              this.#safeAbortWatchRun(drained.watchId, nowMs);
              this.#applyTransientBackoff(fastEntry, nowMs, failedThisTurn);
              sawBackoff = true;
            }
            this.#reportError(fastEntry, earsErr, true);
            if (this.#allDueBlocked(nowMs, failedThisTurn)) break;
            continue;
          }
          // `drained.kind === 'ownerFilter'`: shared DB handle -> fall into owner-filtered path below.
          useOwnerFiltered = true;
        }

        // Peek read-only via `tickWatches` when needed to detect sibling engines' watches on a shared
        // `EarsDatabase` handle so we NEVER claim, abort, or unregister another engine's watches!
        let peekedTick: ReturnType<EarsDatabase['tickWatches']> | undefined;
        if (!useOwnerFiltered) {
          try {
            peekedTick = this.#db.tickWatches(nowMs);
            for (const candidate of peekedTick.dueIds) {
              const e = this.#entries.get(candidate);
              if (!e || !e.active) {
                useOwnerFiltered = true;
                break;
              }
            }
          } catch {
            // Fall through to `nextDueWatch` so single-engine error handling / mock traps remain identical.
            peekedTick = undefined;
          }
        }

        if (useOwnerFiltered) {
          let tick = peekedTick;
          if (tick === undefined) {
            try {
              tick = this.#db.tickWatches(nowMs);
            } catch (tickErr) {
              if (!this.#handlePumpReadError(tickErr)) {
                nextWakeDelayMs =
                  nextWakeDelayMs === undefined
                    ? INITIAL_TRANSIENT_BACKOFF_MS
                    : Math.min(nextWakeDelayMs, INITIAL_TRANSIENT_BACKOFF_MS);
              }
              break;
            }
          }
          let dbFailed = false;
          for (const candidate of tick.dueIds) {
            const candidateEntry = this.#entries.get(candidate);
            // Skip watches owned by sibling `EarsEngine` instances on the same `Database` handle!
            if (!candidateEntry || !candidateEntry.active) {
              continue;
            }
            if (!failedThisTurn.has(candidate) && candidateEntry.backoffUntilMs <= nowMs) {
              // Mark running & clear dirty atomically (matching nextDueWatch) so rerunWatch
              // does not leave the watch permanently dirty after completing!
              let began: boolean;
              try {
                began = this.#db.beginWatchRun(candidate);
              } catch (beginErr) {
                if (!this.#handlePumpReadError(beginErr)) {
                  nextWakeDelayMs =
                    nextWakeDelayMs === undefined
                      ? INITIAL_TRANSIENT_BACKOFF_MS
                      : Math.min(nextWakeDelayMs, INITIAL_TRANSIENT_BACKOFF_MS);
                }
                dbFailed = true;
                break;
              }
              if (!began) {
                continue;
              }
              watchId = candidate;
              break;
            }
          }
          if (dbFailed) {
            break;
          }
          if (watchId === undefined) {
            sawBackoff = true;
            if (tick.nextWakeDelayMs !== null) {
              nextWakeDelayMs =
                nextWakeDelayMs === undefined
                  ? tick.nextWakeDelayMs
                  : Math.min(nextWakeDelayMs, tick.nextWakeDelayMs);
            }
            break;
          }
        } else {
          let due;
          try {
            due = this.#db.nextDueWatch(nowMs, elapsedTurnMs);
          } catch (dueErr) {
            if (!this.#handlePumpReadError(dueErr)) {
              nextWakeDelayMs =
                nextWakeDelayMs === undefined
                  ? INITIAL_TRANSIENT_BACKOFF_MS
                  : Math.min(nextWakeDelayMs, INITIAL_TRANSIENT_BACKOFF_MS);
            }
            break;
          }
          if (due.watchId === undefined) {
            nextWakeDelayMs = due.nextWakeDelayMs;
            break;
          }
          watchId = due.watchId;
        }

        const entry = this.#entries.get(watchId);
        if (!entry || !entry.active) {
          // Never unregister a watch we don't own; release its `running` slot if claimed via fallback `nextDueWatch`.
          if (!useOwnerFiltered) {
            this.#safeAbortWatchRun(watchId, nowMs);
          }
          continue;
        }

        let needsAbort = true;
        let runStart = nowMs;
        let finishRerun: ReturnType<EarsOperationObserver['start']> | undefined;
        let rerun;
        try {
          try {
            runStart = this.#nowMs();
          } catch (clockErr) {
            this.#safeAbortWatchRun(entry.id, nowMs);
            needsAbort = false;
            this.#applyTransientBackoff(entry, nowMs, failedThisTurn);
            sawBackoff = true;
            this.#reportError(entry, toEarsError(clockErr), true);
            if (this.#allDueBlocked(nowMs, failedThisTurn)) break;
            continue;
          }
          try {
            finishRerun = this.#observer?.start({ kind: 'read', ops: 1, watch: true, inUnit: false });
          } catch (observerErr) {
            this.#reportError(entry, toEarsError(observerErr), true);
          }
          if (!entry.active) {
            needsAbort = false;
            try {
              finishRerun?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
            } catch (observerErr) {
              this.#reportError(entry, toEarsError(observerErr), true);
            }
            continue;
          }
          try {
            rerun =
              directNative && typeof fastDb.rerunStoredWatch === 'function'
                ? fastDb.rerunStoredWatch(entry.id, nowMs, entry.lastCostMs)
                : this.#db.rerunWatch(entry.id, entry.spec, nowMs, entry.lastCostMs);
            needsAbort = false;
          } catch (rerunErr) {
            const earsErr = toEarsError(rerunErr);
            try {
              finishRerun?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
            } catch (observerErr) {
              this.#reportError(entry, toEarsError(observerErr), true);
            }
            failedThisTurn.add(entry.id);
            const policy = WATCH_ERROR_POLICY[earsErr.code];
            if (policy === 'fatal_handle' || earsErr.code === 'CLOSED') {
              needsAbort = false;
              this.#failStopHandle(earsErr, entry);
              break;
            }
            if (policy === 'permanent_watch') {
              needsAbort = false;
              // Permanent schema/compile/closed error: stop this broken watch so it cannot livelock or starve others.
              this.#unregister(entry.id);
            } else {
              // Ensure Rust WatchScheduler clears `running = false` and requeues `dirty = true` even if
              // rerunWatch threw before entering Rust's snapshot executor (preventing permanent wedges).
              this.#safeAbortWatchRun(entry.id, nowMs);
              needsAbort = false;
              // Transient error: exponential backoff instead of 0ms spin.
              this.#applyTransientBackoff(entry, nowMs, failedThisTurn);
              sawBackoff = true;
            }
            this.#reportError(entry, earsErr, true);
            // Break if all remaining due watches are backed off so we don't pop the same watch again in this turn.
            if (this.#allDueBlocked(nowMs, failedThisTurn)) break;
            continue;
          }
        } finally {
          if (needsAbort && entry.active && !this.#stopped) {
            this.#safeAbortWatchRun(entry.id, nowMs);
          }
        }
        try {
          finishRerun?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
        } catch (observerErr) {
          this.#reportError(entry, toEarsError(observerErr), true);
        }
        let runEnd = runStart;
        try {
          runEnd = this.#nowMs();
        } catch (clockErr) {
          this.#reportError(entry, toEarsError(clockErr), true);
        }
        const actualElapsedMs = Math.max(0, runEnd - runStart);
        entry.lastCostMs = countedCost(actualElapsedMs);
        this.#emitSlowWatch(entry, actualElapsedMs);
        entry.backoffMs = 0;
        entry.backoffUntilMs = 0;
        ran++;
        if (entry.active && rerun.changed) {
          try {
            entry.deliver(rerun.answer);
          } catch (callbackErr) {
            this.#reportError(entry, toEarsError(callbackErr), true);
          }
        }
      }
    } finally {
      this.#pumping = false;
    }
    // A rerun can discover a schema bump, including on an error path.
    // Peers must drain their own IDs using their own clocks.
    if (ran > 0 || failedThisTurn.size > 0) this.#group.scheduleQueryWatches(this);

    if (this.#stopped || this.#entries.size === 0) {
      this.#timer.cancel();
      this.#group.notifySettlement();
      return ran;
    }

    // Recompute live next wake delay from the Rust scheduler + current active backoff deadlines
    // (avoiding stale orphan timers if a failing watch stopped itself inside `onError`).
    const candidates: number[] = [];
    if (nextWakeDelayMs !== undefined && !sawBackoff) {
      candidates.push(Math.max(0, nextWakeDelayMs));
    }
    let tailNow = startNowMs;
    if (this.#rescheduleAfterPump || !scheduleTail || sawBackoff || candidates.length === 0) {
      try {
        tailNow = this.#nowMs();
      } catch {
        // Fallback to startNowMs if clock throws during tail scheduling.
      }
      const scheduledDelay = this.#computeNextDelay(tailNow);
      if (scheduledDelay !== undefined) {
        candidates.push(scheduledDelay);
      }
    }
    if (this.#stopped || this.#entries.size === 0) {
      this.#timer.cancel();
      this.#group.notifySettlement();
      return ran;
    }
    if (candidates.length === 0) {
      this.#timer.cancel();
    } else {
      this.#armTimer(tailNow, Math.min(...candidates));
    }
    this.#group.notifySettlement();
    return ran;
  }

  #hasBlockedEntries(nowMs: number, failedThisTurn: ReadonlySet<number>): boolean {
    if (failedThisTurn.size > 0) return true;
    for (const entry of this.#entries.values()) {
      if (entry.backoffUntilMs > nowMs) return true;
    }
    return false;
  }

  #allDueBlocked(nowMs: number, failedThisTurn: ReadonlySet<number>): boolean {
    try {
      const tick = this.#db.tickWatches(nowMs);
      if (tick.dueIds.length === 0) return true;
      return tick.dueIds.every((id) => {
        const entry = this.#entries.get(id);
        // Ignore watches owned by sibling engines on the same `Database` handle.
        if (!entry || !entry.active) return true;
        if (failedThisTurn.has(id)) return true;
        return entry.backoffUntilMs > nowMs;
      });
    } catch (err) {
      this.#handlePumpReadError(err);
      return true;
    }
  }

  #reportError(entry: WatchEntry, error: EarsError, isolateHandler: boolean): void {
    const handler = entry.onError ?? this.#onWatchError;
    if (!handler) {
      reportUnhandled(UNHANDLED_WATCH_ERROR, error);
      return;
    }
    if (!isolateHandler) {
      handler(error);
      return;
    }
    try {
      handler(error);
    } catch {
      // Isolate throwing error handlers during pump drain so healthy watches still get scheduled.
    }
  }
}
