/// <reference types="node" />
/// <reference lib="esnext.disposable" />
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { Database, type DumpReport, type OpenOptions, type Schema } from 'elmdb';
import type { BuildPolicy, EarsDatabase } from '../database.ts';
import { createEarsEngine, prepareNativeDatabase, type AutoMaintainOptions, type EarsEngine } from '../engine.ts';
import { toEarsError, type EarsError } from '../errors.ts';
import type { EarsOperationObserver } from '../observer.ts';
import { checkOptions, type KeysOf } from '../options.ts';
import type { AfterClock, CrossProcessWakeSource, EarsClock, EarsWarnOptions } from '../watch.ts';

/** Canonical elmdb v3 on-disk format identifier. */
export const DATABASE_FORMAT = 'elmdb/3';

/**
 * Non-writing OS directory wake source used ONLY for `readOnly: true` handles (where hardwood
 * writes zero session files so `onFoundElsewhere` is unavailable).
 */
function createReadOnlyFsWake(dir: string): CrossProcessWakeSource {
  return {
    subscribe(onWake: () => void): () => void {
      let closed = false;
      let watcher: fs.FSWatcher | undefined;
      const pollTimer = setInterval(() => {
        if (!closed) onWake();
      }, 250);
      pollTimer.unref?.();
      try {
        watcher = fs.watch(dir, { persistent: false }, () => {
          if (!closed) onWake();
        });
        watcher.on('error', () => {});
      } catch {
        // Fallback poll continues seamlessly.
      }
      return () => {
        closed = true;
        clearInterval(pollTimer);
        if (watcher !== undefined) {
          try {
            watcher.close();
          } catch {
            // Ignore close errors.
          }
          watcher = undefined;
        }
      };
    },
  };
}

/**
 * Built-in native cross-process wake source backed by hardwood's `Db::on_found_elsewhere`
 * (`Database.registerFoundElsewhere`), delivering instant cross-process wakeups without
 * `fs.watch` or periodic `setInterval` polling. Lazily attached ONLY while watches are active
 * and torn down immediately on last unregister / `close()`. Falls back to non-writing directory
 * watch on `readOnly: true` handles (which write zero session files).
 */
function createNativeCrossProcessWake(database: EarsDatabase): CrossProcessWakeSource {
  if (database.readOnly) {
    return createReadOnlyFsWake(database.path);
  }
  return {
    subscribe(onWake: () => void): () => void {
      let active = true;
      const subId = database.registerFoundElsewhere(() => {
        if (active) onWake();
      });
      return () => {
        if (!active) return;
        active = false;
        try {
          database.unregisterFoundElsewhere(subId);
        } catch {
          // Best-effort if database was already closed.
        }
      };
    },
  };
}

/** Options for opening an elmdb v3 database via `@elmdb/ears/database`. */
export interface DatabaseOptions {
  /** Database directory path (created unless `readOnly` is `true`). */
  readonly path: string;
  /** Schema to apply/evolve on open (omitted keeps stored schema; disallowed with `readOnly`). */
  readonly schema?: Schema;
  /** Opens existing database files in read-only mode (writes zero files or locks). */
  readonly readOnly?: boolean;
  /** Index build policy: `'deferred'` (default) or `'eager'`. */
  readonly buildPolicy?: BuildPolicy;
  readonly watchTurnSliceMs?: number;
  /** Test-only journal segment retention cap forwarded to `hardwood::Options::feed_cap_segments`. */
  readonly unsafeTestFeedCapSegments?: number;
  /** Test-only no-sync mode forwarded to `hardwood::Options::test_no_sync` (incompatible with `readOnly`). */
  readonly unsafeTestNoSync?: boolean;
}

/** Options for opening an `EarsEngine` directly in one call. */
export interface OpenEngineOptions extends DatabaseOptions {
  readonly clock?: EarsClock | AfterClock;
  readonly onWatchError?: (error: EarsError) => void;
  readonly observer?: EarsOperationObserver;
  /** Optional cooperative background maintenance scheduler configuration. */
  readonly autoMaintain?: AutoMaintainOptions;
  /**
   * Optional cross-process wake source override. Defaults to the native hardwood
   * `onFoundElsewhere` wake channel; pass `false` to disable automatic cross-process wake.
   */
  readonly crossProcessWake?: CrossProcessWakeSource | false;
  /** Optional diagnostic warning sinks (`unindexedWalk`, `slowWatch`; zero overhead when omitted). */
  readonly warn?: EarsWarnOptions;
}

const DATABASE_KEYS: KeysOf<DatabaseOptions> = Object.freeze({
  path: true,
  schema: true,
  readOnly: true,
  buildPolicy: true,
  watchTurnSliceMs: true,
  unsafeTestFeedCapSegments: true,
  unsafeTestNoSync: true,
});
const OPEN_ENGINE_KEYS: KeysOf<OpenEngineOptions> = Object.freeze({
  ...DATABASE_KEYS,
  clock: true,
  onWatchError: true,
  observer: true,
  autoMaintain: true,
  crossProcessWake: true,
  warn: true,
});

function toNativeOpenOptions(options: DatabaseOptions): OpenOptions {
  const out: OpenOptions = {};
  if (options.readOnly !== undefined) out.readOnly = options.readOnly;
  if (options.schema !== undefined) out.schema = options.schema;
  if (options.buildPolicy !== undefined) out.buildPolicy = options.buildPolicy;
  if (options.watchTurnSliceMs !== undefined) out.watchTurnSliceMs = options.watchTurnSliceMs;
  if (options.unsafeTestFeedCapSegments !== undefined) {
    out.unsafeTestFeedCapSegments = options.unsafeTestFeedCapSegments;
  }
  if (options.unsafeTestNoSync !== undefined) {
    out.unsafeTestNoSync = options.unsafeTestNoSync;
  }
  return out;
}

/**
 * Opens an elmdb v3 database at `options.path` and returns it as an `EarsDatabase` with zero casts.
 */
export function openDatabase(options: DatabaseOptions): EarsDatabase {
  checkOptions(options, DATABASE_KEYS, 'openDatabase() options');
  return openNative(options);
}

function openNative(options: DatabaseOptions): EarsDatabase {
  try {
    return prepareNativeDatabase(Database.open(options.path, toNativeOpenOptions(options)));
  } catch (error) {
    throw toEarsError(error);
  }
}

/**
 * Opens an elmdb v3 database asynchronously on Node's worker pool.
 */
export async function openDatabaseAsync(options: DatabaseOptions): Promise<EarsDatabase> {
  checkOptions(options, DATABASE_KEYS, 'openDatabaseAsync() options');
  return openNativeAsync(options);
}

async function openNativeAsync(options: DatabaseOptions): Promise<EarsDatabase> {
  try {
    return prepareNativeDatabase(await Database.openAsync(options.path, toNativeOpenOptions(options)));
  } catch (error) {
    throw toEarsError(error);
  }
}

/** Opens an elmdb v3 database and wraps it in an `EarsEngine` in a single call. */
export function openEngine(options: OpenEngineOptions): EarsEngine {
  checkOptions(options, OPEN_ENGINE_KEYS, 'openEngine() options');
  const database = openNative(options);
  try {
    const crossProcessWake =
      options.crossProcessWake === false
        ? undefined
        : (options.crossProcessWake ?? createNativeCrossProcessWake(database));
    return createEarsEngine({
      database,
      ...(options.clock !== undefined && { clock: options.clock }),
      ...(options.onWatchError !== undefined && { onWatchError: options.onWatchError }),
      ...(options.observer !== undefined && { observer: options.observer }),
      ...(options.watchTurnSliceMs !== undefined && { watchTurnSliceMs: options.watchTurnSliceMs }),
      ...(options.autoMaintain !== undefined && { autoMaintain: options.autoMaintain }),
      ...(crossProcessWake !== undefined && { crossProcessWake }),
      ...(options.warn !== undefined && { warn: options.warn }),
    });
  } catch (error) {
    try {
      database.close();
    } catch {
      // Preserve original failure.
    }
    throw toEarsError(error);
  }
}

/** Opens an elmdb v3 database asynchronously and wraps it in an `EarsEngine`. */
export async function openEngineAsync(options: OpenEngineOptions): Promise<EarsEngine> {
  checkOptions(options, OPEN_ENGINE_KEYS, 'openEngineAsync() options');
  const database = await openNativeAsync(options);
  try {
    const crossProcessWake =
      options.crossProcessWake === false
        ? undefined
        : (options.crossProcessWake ?? createNativeCrossProcessWake(database));
    return createEarsEngine({
      database,
      ...(options.clock !== undefined && { clock: options.clock }),
      ...(options.onWatchError !== undefined && { onWatchError: options.onWatchError }),
      ...(options.observer !== undefined && { observer: options.observer }),
      ...(options.watchTurnSliceMs !== undefined && { watchTurnSliceMs: options.watchTurnSliceMs }),
      ...(options.autoMaintain !== undefined && { autoMaintain: options.autoMaintain }),
      ...(crossProcessWake !== undefined && { crossProcessWake }),
      ...(options.warn !== undefined && { warn: options.warn }),
    });
  } catch (error) {
    try {
      database.close();
    } catch {
      // Preserve original failure.
    }
    throw toEarsError(error);
  }
}

/** Loads a portable elmdb v3 JSON dump file into a brand-new database directory. */
export function loadDump(dumpFile: string, targetDir: string): DumpReport {
  try {
    return Database.load(dumpFile, targetDir);
  } catch (error) {
    throw toEarsError(error);
  }
}

/** Temporary database handle created by `createTemporaryDatabases()`. Supports `using`. */
export interface TemporaryDatabaseHandle {
  readonly path: string;
  readonly database: EarsDatabase;
  dispose(): void;
  [Symbol.dispose](): void;
}

/** Factory for isolated temporary elmdb v3 databases (tests & ephemeral tooling). */
export interface TemporaryDatabases {
  open(options?: Omit<DatabaseOptions, 'path'>): TemporaryDatabaseHandle;
  disposeAll(): void;
}

/**
 * Creates a temporary database registry whose directories are removed on `dispose()`,
 * `disposeAll()`, or best-effort on process exit.
 */
export function createTemporaryDatabases(): TemporaryDatabases {
  const open = new Map<string, EarsDatabase>();
  let listening = false;

  const detach = (): void => {
    if (!listening) return;
    listening = false;
    process.off('exit', atExit);
  };

  const remove = (dir: string): void => {
    const database = open.get(dir);
    if (!database) return;
    // A scope can refuse close while the database is still usable. Retain
    // both the entry and exit cleanup until close and removal have succeeded.
    try {
      database.close();
      fs.rmSync(dir, { recursive: true, force: true });
    } catch (error) {
      throw toEarsError(error);
    }
    open.delete(dir);
    if (open.size === 0) detach();
  };

  const atExit = (): void => {
    listening = false;
    for (const dir of [...open.keys()]) {
      try {
        remove(dir);
      } catch {
        // Best-effort cleanup at process exit.
      }
    }
  };

  const disposeAll = (): void => {
    const errors: unknown[] = [];
    for (const dir of [...open.keys()]) {
      try {
        remove(dir);
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'Failed to dispose multiple temporary databases');
  };

  return {
    open(options?: Omit<DatabaseOptions, 'path'>): TemporaryDatabaseHandle {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-v3-'));
      let database: EarsDatabase;
      try {
        database = openDatabase({
          ...options,
          buildPolicy: options?.buildPolicy ?? 'eager',
          path: dir,
        });
      } catch (error) {
        fs.rmSync(dir, { recursive: true, force: true });
        throw error;
      }
      open.set(dir, database);
      if (!listening) {
        listening = true;
        process.once('exit', atExit);
      }
      const dispose = (): void => remove(dir);
      return { path: dir, database, dispose, [Symbol.dispose]: dispose };
    },
    disposeAll,
  };
}
