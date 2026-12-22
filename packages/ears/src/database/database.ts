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
 * writes zero session files so `onFoundElsewhere` is unavailable). Attached only while an engine
 * on the handle has watches.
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
  /** How long watches may run in one turn before they yield, in milliseconds. Default: 8. */
  readonly watchTurnSliceMs?: number;
  /** Test-only journal segment retention cap forwarded to `hardwood::Options::feed_cap_segments`. */
  readonly unsafeTestFeedCapSegments?: number;
  /** Test-only no-sync mode forwarded to `hardwood::Options::test_no_sync` (incompatible with `readOnly`). */
  readonly unsafeTestNoSync?: boolean;
}

/** Options for opening an `EarsEngine` directly in one call. */
export interface OpenEngineOptions extends DatabaseOptions {
  /** Time and timers for watches and maintenance. Default: the system's. */
  readonly clock?: EarsClock | AfterClock;
  /** Called with the error of a watch that has no `onError` of its own. Defaults to `console.error`. */
  readonly onWatchError?: (error: EarsError) => void;
  /** Told of each operation as it starts and ends. */
  readonly observer?: EarsOperationObserver;
  /** Optional cooperative background maintenance scheduler configuration. */
  readonly autoMaintain?: AutoMaintainOptions;
  /**
   * What wakes this engine's watches when another process commits. Defaults to the database's own notification, or to
   * watching its directory when it is read-only; `false` turns it off.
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

function prepare(database: EarsDatabase): EarsDatabase {
  return prepareNativeDatabase(database, database.readOnly ? createReadOnlyFsWake(database.path) : undefined);
}

function openNative(options: DatabaseOptions): EarsDatabase {
  try {
    return prepare(Database.open(options.path, toNativeOpenOptions(options)));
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
    return prepare(await Database.openAsync(options.path, toNativeOpenOptions(options)));
  } catch (error) {
    throw toEarsError(error);
  }
}

/** Opens an elmdb v3 database and wraps it in an `EarsEngine` in a single call. */
export function openEngine(options: OpenEngineOptions): EarsEngine {
  checkOptions(options, OPEN_ENGINE_KEYS, 'openEngine() options');
  const database = openNative(options);
  try {
    return createEarsEngine({
      database,
      ...(options.clock !== undefined && { clock: options.clock }),
      ...(options.onWatchError !== undefined && { onWatchError: options.onWatchError }),
      ...(options.observer !== undefined && { observer: options.observer }),
      ...(options.watchTurnSliceMs !== undefined && { watchTurnSliceMs: options.watchTurnSliceMs }),
      ...(options.autoMaintain !== undefined && { autoMaintain: options.autoMaintain }),
      ...(options.crossProcessWake !== undefined && { crossProcessWake: options.crossProcessWake }),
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
    return createEarsEngine({
      database,
      ...(options.clock !== undefined && { clock: options.clock }),
      ...(options.onWatchError !== undefined && { onWatchError: options.onWatchError }),
      ...(options.observer !== undefined && { observer: options.observer }),
      ...(options.watchTurnSliceMs !== undefined && { watchTurnSliceMs: options.watchTurnSliceMs }),
      ...(options.autoMaintain !== undefined && { autoMaintain: options.autoMaintain }),
      ...(options.crossProcessWake !== undefined && { crossProcessWake: options.crossProcessWake }),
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
  /** Its directory. */
  readonly path: string;
  /** The open database. */
  readonly database: EarsDatabase;
  /** Closes the database and deletes its directory. */
  dispose(): void;
  /** As `dispose()`. */
  [Symbol.dispose](): void;
}

/** Factory for isolated temporary elmdb v3 databases (tests & ephemeral tooling). */
export interface TemporaryDatabases {
  /** Opens a new, empty database in a temporary directory. */
  open(options?: Omit<DatabaseOptions, 'path'>): TemporaryDatabaseHandle;
  /** Disposes every database it opened. */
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
