/**
 * Consumer contract suite for apack at the `@elmdb/ears` boundary.
 *
 * Each test states what an apack consumer actually needs — derived from the live call sites in:
 *   1. `apack-sdk/src/runtime/projections.ts` (`changedSince`, cursors, checkpoints)
 *   2. `apack-host/src/services/index.ts` (`onFoundElsewhere`, `changedElsewhere`, `replacedElsewhere`)
 *   3. `apack-host/src/backup/index.ts` & `apack-host/src/services/app-data.ts` (`backup`, `replaceWith`, `clear`, `reset`)
 *   4. `apack-host/src/database/open.ts` (the open report & unreadable/incompatible files)
 *   5. `apack-state/checks/store-elmdb.mts` (`units`, `upsert`, `getRow`, `write`, `findRelations`, `catalog`, `lastCommit`, `watch`/`caughtUp`)
 *
 * All 39 apack v3 contracts are satisfied and run live as regular `it(...)` specs.
 */
import * as crypto from 'node:crypto';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync, spawn } from 'node:child_process';
import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import {
  EarsError,
  createEarsEngine,
  defineEars,
  isEarsError,
  type EarsClock,
  type EarsDatabase,
  type EarsEngine,
  type Schema,
} from '../src/index.ts';
import { hasKnownErrorCode } from '../src/errors.ts';
import {
  createTemporaryDatabases,
  openDatabase,
  openEngine,
} from '../src/database/index.ts';

/**
 * Built `@elmdb/ears/database` entrypoint used by child processes, matching how apack's own
 * external tools (`apack db`, backup helpers) open databases — never coupling to native bindings.
 */
const earsDatabaseModuleUrl = pathToFileURL(
  path.resolve(import.meta.dirname, '..', 'dist', 'database', 'index.js'),
).href;

// ---------------------------------------------------------------------------
// Owed-to-v3 harness: passes ONLY on explicit OwedToV3 marker errors
// ---------------------------------------------------------------------------

class OwedToV3 extends Error {
  constructor(reason: string) {
    super(`Owed to v3: ${reason}`);
    this.name = 'OwedToV3';
  }
}

function requireMethod<T extends (...args: never[]) => unknown>(
  surface: object,
  name: string,
  reason: string,
): T {
  const fn = Reflect.get(surface, name) as unknown;
  if (typeof fn !== 'function') {
    throw new OwedToV3(`${reason} (missing ${name})`);
  }
  return (fn as (...args: unknown[]) => unknown).bind(surface) as unknown as T;
}

function assertOwed(condition: boolean, reason: string): void {
  if (!condition) {
    throw new OwedToV3(reason);
  }
}

// ---------------------------------------------------------------------------
// Minimal consumer capability shapes for contracts owed to v3
// ---------------------------------------------------------------------------

interface ChangedPosition {
  readonly sequence: number;
  readonly key?: string;
}

interface ChangedEntities {
  readonly ids: readonly string[];
  readonly sequences: readonly number[];
  readonly destroyed: readonly string[];
  readonly done: boolean;
  readonly next: ChangedPosition;
  readonly complete: boolean;
}

interface ChangeFeedAdmin {
  changedSince(types: readonly string[], position: ChangedPosition, limit: number): ChangedEntities;
}

interface CursorValue {
  readonly position: ChangedPosition | 'thisCommit';
  readonly pass?: number | 'thisCommit';
  readonly version: number;
}

interface CursorAdvanceInput {
  readonly position: ChangedPosition | 'thisCommit' | 'readsFrom';
  readonly pass?: number | 'thisCommit' | 'readsFrom';
  readonly version: number;
}

/**
 * Opaque branded, deeply frozen, unit-scoped read receipt returned by `admin.cursor(name)` (api-decisions.md §14).
 * Uses a private-brand abstract class (matching `BatchSlot`) so it passes `tsc --declaration` and
 * API Extractor (`ae-forgotten-export`) without leaking a forgeable symbol, and always returns a
 * token even when absent (`value === undefined`).
 */
declare abstract class CursorToken {
  private readonly __cursorTokenBrand: 'CursorToken';
  readonly name: string;
  readonly value: CursorValue | undefined;
}

interface CursorAdmin {
  cursor(name: string): CursorToken;
  advanceCursor(token: CursorToken, value: CursorAdvanceInput): void;
  resetCursor(name: string): void;
}

interface DurabilityAdmin {
  durable(seq: number): 'durable' | 'not_yet' | 'lost';
  waitDurable(seq: number): Promise<{ readonly state: 'durable'; readonly durableSeq: number } | { readonly state: 'lost' }>;
}

interface ElsewhereAdmin {
  onFoundElsewhere(listener: () => void): () => void;
  changedElsewhere(): boolean;
  replacedElsewhere(): unknown;
  adoptReplacement(token?: unknown): boolean;
}

interface LiveLifecycleAdmin {
  replaceWith(sourceDir: string): void;
  clear(): void;
}

interface ResettableDatabase {
  reset(): void;
}

interface ClosureWatchHandle {
  stop(): void;
  caughtUp(options?: { readonly soon?: boolean }): Promise<void>;
}

interface ClosureWatchEngine {
  watch<T>(read: () => T, heard: (value: T, commit: number) => void): ClosureWatchHandle;
}

/** Codes apack-host's `openRunHistory` treats as unreadable database files (`open.ts:91`). */
const UNREADABLE_CODES: readonly string[] = ['NOT_A_DATABASE', 'WRONG_FORMAT', 'CORRUPTED'];

// ---------------------------------------------------------------------------
// Shared test fixtures & helpers
// ---------------------------------------------------------------------------

const temps = createTemporaryDatabases();
const extraDirs: string[] = [];
const openedDbs: EarsDatabase[] = [];
const openedEngines: EarsEngine[] = [];

afterEach(() => {
  for (const engine of openedEngines.splice(0)) {
    try {
      engine.admin.close();
    } catch {
      // Ignore already-closed engines.
    }
  }
  for (const db of openedDbs.splice(0)) {
    try {
      db.close();
    } catch {
      // Ignore already-closed databases.
    }
  }
  temps.disposeAll();
  for (const dir of extraDirs.splice(0)) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function makeTempDir(prefix: string): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  extraDirs.push(dir);
  return dir;
}

function makeFakeClock(initialMs = 1_000): EarsClock & { advance(ms: number): void } {
  let nowMs = initialMs;
  let nextId = 1;
  const timers = new Map<number, { readonly at: number; readonly cb: () => void }>();
  return {
    now: () => nowMs,
    setTimeout(callback: () => void, delayMs: number): unknown {
      const id = nextId++;
      timers.set(id, { at: nowMs + Math.max(0, delayMs), cb: callback });
      return id;
    },
    clearTimeout(handle: unknown): void {
      if (typeof handle === 'number') timers.delete(handle);
    },
    advance(ms: number): void {
      const target = nowMs + ms;
      for (;;) {
        let earliestId: number | undefined;
        let earliestAt = Infinity;
        for (const [id, entry] of timers) {
          if (entry.at <= target && entry.at < earliestAt) {
            earliestAt = entry.at;
            earliestId = id;
          }
        }
        if (earliestId === undefined) break;
        const entry = timers.get(earliestId)!;
        timers.delete(earliestId);
        nowMs = entry.at;
        entry.cb();
      }
      nowMs = target;
    },
  };
}

const CHILD_EXEC_TIMEOUT_MS = 15_000;
const HARDWOOD_JOURNAL_RE = /^journal-[0-9a-f]{16}$/;
const HARDWOOD_SEGMENT_HEADER_BYTES = 44;
const HARDWOOD_RECORD_MIN_BYTES = 40;
const HARDWOOD_RECORD_MAX_BYTES = 1024 * 1024;

function runChildScript(label: string, script: string): void {
  try {
    execFileSync(process.execPath, ['--input-type=module', '-e', script], {
      stdio: 'pipe',
      timeout: CHILD_EXEC_TIMEOUT_MS,
    });
  } catch (err) {
    const execErr = err as { readonly stderr?: Buffer | string; readonly killed?: boolean; readonly signal?: string; readonly message?: string };
    const stderr = Buffer.isBuffer(execErr.stderr) ? execErr.stderr.toString('utf8') : (execErr.stderr ?? '');
    throw new Error(
      `Child helper "${label}" failed (killed=${String(execErr.killed ?? false)}, signal=${String(execErr.signal ?? 'none')}): ${execErr.message ?? String(err)}\n${stderr}`,
    );
  }
}

/** Runs a child Node process that opens the database through `@elmdb/ears/database` and commits a row. */
function commitFromChildProcess(
  dbPath: string,
  typeName: string,
  externalId: string,
  fields: Record<string, unknown>,
): void {
  runChildScript(
    `commit(${externalId})`,
    `import { openEngine } from ${JSON.stringify(earsDatabaseModuleUrl)};
     const engine = openEngine({ path: ${JSON.stringify(dbPath)}, crossProcessWake: false });
     try {
       engine.create(${JSON.stringify(typeName)}, ${JSON.stringify(fields)}, ${JSON.stringify(externalId)});
     } finally {
       engine.admin.close();
     }`,
  );
}

/** Runs a child Node process that opens the database through `@elmdb/ears/database` and calls `database.reset()`. */
function resetFromChildProcess(dbPath: string): void {
  runChildScript(
    'reset',
    `import { openDatabase } from ${JSON.stringify(earsDatabaseModuleUrl)};
     const database = openDatabase({ path: ${JSON.stringify(dbPath)} });
     try {
       database.reset();
     } finally {
       database.close();
     }`,
  );
}

/** Runs a child Node process that opens the database through `@elmdb/ears/database` and calls `admin.replaceWith(sourceDir)`. */
function replaceWithFromChildProcess(dbPath: string, sourceDir: string): void {
  runChildScript(
    'replaceWith',
    `import { openEngine } from ${JSON.stringify(earsDatabaseModuleUrl)};
     const engine = openEngine({ path: ${JSON.stringify(dbPath)}, crossProcessWake: false });
     try {
       engine.admin.replaceWith(${JSON.stringify(sourceDir)});
     } finally {
       engine.admin.close();
     }`,
  );
}

/**
 * Spawns a child process via `@elmdb/ears/database` that takes the writer lock inside `transact()`,
 * prints `HELD` once the write transaction is open, holds it for `holdMs`, then commits and exits.
 */
async function withChildHoldingWriterLock(
  dbPath: string,
  holdMs: number,
  whileHeld: () => void,
): Promise<void> {
  const script = `
    import { openEngine } from ${JSON.stringify(earsDatabaseModuleUrl)};
    const engine = openEngine({ path: ${JSON.stringify(dbPath)}, crossProcessWake: false });
    try {
      engine.transact(() => {
        engine.create('Thread', { topic: 'from-lock-holder' }, 'Thread-holder');
        process.stdout.write('HELD\\n');
        const until = Date.now() + ${holdMs};
        while (Date.now() < until) {}
      });
    } finally {
      engine.admin.close();
    }
  `;
  const child = spawn(process.execPath, ['--input-type=module', '-e', script], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stderr = '';
  child.stderr.on('data', (chunk: Buffer) => {
    stderr += chunk.toString('utf8');
  });

  await new Promise<void>((resolve, reject) => {
    let stdout = '';
    const onData = (chunk: Buffer): void => {
      stdout += chunk.toString('utf8');
      if (stdout.includes('HELD')) {
        child.stdout.off('data', onData);
        resolve();
      }
    };
    child.stdout.on('data', onData);
    child.once('error', reject);
    child.once('exit', (code) => {
      if (!stdout.includes('HELD')) {
        reject(new Error(`writer-lock child exited (${String(code)}) before signaling HELD: ${stderr}`));
      }
    });
  });

  let callbackError: unknown;
  try {
    whileHeld();
  } catch (err) {
    callbackError = err;
  }

  const exitCode = await new Promise<number | null>((resolve, reject) => {
    if (child.exitCode !== null) {
      resolve(child.exitCode);
      return;
    }
    child.once('error', reject);
    child.once('exit', (code) => resolve(code));
  });
  expect(exitCode, `writer-lock child failed: ${stderr}`).toBe(0);
  if (callbackError !== undefined) throw callbackError;
}

const apackContractSchema: Schema = {
  types: {
    Collection: {
      fields: {
        name: { type: 'string' },
        description: { type: 'string', optional: true },
      },
      indexes: {
        byName: { kind: 'value', fields: ['name'] },
      },
    },
    DerivedSummary: {
      fields: {
        sourceId: { type: 'string' },
        label: { type: 'string' },
      },
    },
    Note: {
      fields: {
        title: { type: 'string' },
        body: { type: 'string', optional: true },
      },
      indexes: {
        byTitle: { kind: 'value', fields: ['title'] },
      },
    },
    Thread: {
      fields: {
        topic: { type: 'string' },
        summary: { type: 'string', optional: true },
      },
    },
    Link: {
      fields: {
        kind: { type: 'string', optional: true },
        to: { type: 'string', optional: true },
      },
    },
    Import: {
      fields: {
        state: { type: 'string' },
      },
    },
  },
  relations: {
    parent_of: {
      cardinality: 'manyToMany',
      endpoints: [
        { source: 'Collection', target: 'Collection' },
        { source: 'Thread', target: 'Thread' },
      ],
    },
  },
};

// ===========================================================================
// 1. apack-sdk/src/runtime/projections.ts
//    changedSince, its cursors and checkpoints
// ===========================================================================

describe('apack contract: projections (apack-sdk/src/runtime/projections.ts)', () => {
  it('runs in-write derivation atomically with the primary write, rolls back both on throw, and skips unrelated types', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    const seen: string[] = [];
    let shouldFail = false;

    const unsub = engine.beforeCommit(['Collection'], (delta) => {
      if (shouldFail) {
        throw new Error('projection derivation failed');
      }
      const created = delta.entities.filter((ev) => ev.typeName === 'Collection' && ev.op === 'create');
      if (created.length === 0) return;
      for (const ev of created) seen.push(ev.id);
      return (batch) => {
        for (const ev of created) {
          batch.create('DerivedSummary', { sourceId: ev.id, label: `derived:${ev.id}` }, `DerivedSummary-${ev.id}`);
        }
      };
    });

    // Primary write + derived write commit together in one unit.
    const colId = engine.create('Collection', { name: 'Alpha' }, 'Collection-1');
    expect(seen).toEqual([colId]);
    expect(engine.get(colId)?.fields['name']).toBe('Alpha');
    expect(engine.get(`DerivedSummary-${colId}`)?.fields['label']).toBe(`derived:${colId}`);

    // Unrelated type does not invoke the projection hook.
    engine.create('Note', { title: 'Unrelated' }, 'Note-1');
    expect(seen).toEqual([colId]);

    // Failure inside the projection hook undoes both the primary write and any derived write.
    shouldFail = true;
    expect(() => engine.create('Collection', { name: 'RolledBack' }, 'Collection-2')).toThrow(
      'projection derivation failed',
    );
    expect(engine.get('Collection-2')).toBeNull();
    expect(engine.get('DerivedSummary-Collection-2')).toBeNull();

    unsub();
  });

  it('supports hook-bypassing catch-up units with exact committed seq via transactWithReceipt', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    let hookCalls = 0;
    const unsub = engine.beforeCommit(['Collection'], () => {
      hookCalls++;
    });

    // Catch-up runs in a unit with beforeCommit bypassed and gets its exact committed seq in the receipt.
    const catchUpReceipt = engine.transactWithReceipt(
      () => {
        engine.create('Collection', { name: 'Backlog' }, 'Collection-backlog');
      },
      { runBeforeCommit: false },
    );
    expect(hookCalls).toBe(0);
    expect(catchUpReceipt.seq).toBeTypeOf('number');
    expect(engine.lastCommit()).toBe(catchUpReceipt.seq);

    // A refused catch-up unit must not advance commitSeq or poison the next commit's sequence.
    const beforeAbort = engine.lastCommit();
    expect(() =>
      engine.transactWithReceipt(
        () => {
          engine.create('Collection', { name: 'Aborted' }, 'Collection-aborted');
          throw new Error('commit refused');
        },
        { runBeforeCommit: false },
      ),
    ).toThrow('commit refused');
    expect(engine.lastCommit()).toBe(beforeAbort);
    expect(engine.get('Collection-aborted')).toBeNull();

    // The next real commit takes the sequence cleanly.
    const afterAbort = engine.transactWithReceipt(
      () => {
        engine.create('Collection', { name: 'AfterAbort' }, 'Collection-after');
      },
      { runBeforeCommit: false },
    );
    expect(afterAbort.seq).toBe(beforeAbort + 1);
    expect(engine.lastCommit()).toBe(beforeAbort + 1);

    unsub();
  });

  it('stores, CAS-advances, and resets structured projection cursors atomically via typed CursorToken', () => {
    const dir = makeTempDir('elmdb-contract-cursor-');
    const engine = openEngine({ path: dir, schema: apackContractSchema, crossProcessWake: false });
    openedEngines.push(engine);

    const cursor = requireMethod<CursorAdmin['cursor']>(
      engine.admin,
      'cursor',
      'v3 renames checkpoint(name) to cursor(name): CursorToken so projections read structured feed cursors without colliding with hardwood checkpoints',
    );
    const advanceCursor = requireMethod<CursorAdmin['advanceCursor']>(
      engine.admin,
      'advanceCursor',
      'v3 consumes a CursorToken to persist cursor advances via hardwood Tx::advance CAS atomically in the same unit as derived writes',
    );
    const resetCursor = requireMethod<CursorAdmin['resetCursor']>(
      engine.admin,
      'resetCursor',
      'v3 exposes explicit resetCursor(name) backed by hardwood cursor delete',
    );

    const expectEarsCode = (code: string, fn: () => void): void => {
      let caught: unknown;
      try {
        fn();
      } catch (err) {
        caught = err;
      }
      expect(isEarsError(caught)).toBe(true);
      expect((caught as EarsError).code).toBe(code);
    };
    const expectInvalidArgument = (fn: () => void): void => expectEarsCode('INVALID_ARGUMENT', fn);

    // Seed three real commits so cursor advances target real sequences in hardwood's history
    // (synthesized sequences like `1` are not in history and fail Tx::advance with NOT_IN_HISTORY).
    engine.create('Collection', { name: 'Seed 1' }, 'Collection-1');
    const seq1 = engine.lastCommit();
    engine.create('Collection', { name: 'Seed 2' }, 'Collection-2');
    const seq2 = engine.lastCommit();
    engine.create('Collection', { name: 'Seed 3' }, 'Collection-3');
    const seq3 = engine.lastCommit();

    const name = 'projection:test/derived';
    const otherName = 'projection:test/sibling';
    const outsideToken = cursor(name);
    expect(outsideToken.name).toBe(name);
    expect(outsideToken.value).toBeUndefined();
    expect(Object.isFrozen(outsideToken)).toBe(true);

    // Compile-time + runtime enforcement (api-decisions.md §14):
    // 1. Passing a raw string name instead of a CursorToken fails TypeScript compilation AND throws INVALID_ARGUMENT.
    expectInvalidArgument(() => {
      engine.transact(() => {
        // @ts-expect-error raw cursor name must not be accepted by advanceCursor(token, value)
        advanceCursor(name, { position: { sequence: seq1 }, version: 1 });
      });
    });

    // 2. Passing a forged plain object `{ name, value }` fails TypeScript compilation AND throws INVALID_ARGUMENT.
    expectInvalidArgument(() => {
      engine.transact(() => {
        // @ts-expect-error forged plain object lacks CursorToken private class brand
        advanceCursor({ name, value: undefined }, { position: { sequence: seq1 }, version: 1 });
      });
    });

    // 3. Calling advanceCursor outside any active unit immediately throws INVALID_ARGUMENT without opening a write.
    expectInvalidArgument(() => {
      advanceCursor(outsideToken, { position: { sequence: seq1 }, version: 1 });
    });

    // 4. Passing a CursorToken read outside any active unit into transact() throws INVALID_ARGUMENT.
    expectInvalidArgument(() => {
      engine.transact(() => {
        advanceCursor(outsideToken, { position: { sequence: seq1 }, version: 1 });
      });
    });

    // 5. Reading cursor(name) inside the unit mints a frozen, WeakMap-backed CursorToken (`value === undefined`
    //    for initial create -> `after: None`); verifies anti-tampering (spread/Object.create), sibling-token
    //    invalidation, and multi-cursor isolation.
    let staleFromEarlierUnit!: CursorToken;
    engine.transact(() => {
      const tok1 = cursor(name);
      const tok2 = cursor(name); // sibling token for the same cursor
      const otherTok = cursor(otherName); // independent cursor
      staleFromEarlierUnit = tok1;
      expect(tok1.name).toBe(name);
      expect(tok1.value).toBeUndefined();
      expect(Object.isFrozen(tok1)).toBe(true);

      // Clones, prototype-delegated copies, and Proxy wrappers must fail private WeakMap lookup with INVALID_ARGUMENT.
      expectInvalidArgument(() => {
        advanceCursor({ ...tok1 } as unknown as CursorToken, { position: { sequence: seq1 }, version: 1 });
      });
      expectInvalidArgument(() => {
        advanceCursor(Object.create(tok1) as CursorToken, { position: { sequence: seq1 }, version: 1 });
      });
      expectInvalidArgument(() => {
        advanceCursor(new Proxy(tok1, {}), { position: { sequence: seq1 }, version: 1 });
      });

      engine.create('DerivedSummary', { sourceId: 'Collection-1', label: 'ok' }, 'DerivedSummary-1');
      advanceCursor(tok1, { position: { sequence: seq1 }, version: 1 });

      // Linear consumption + sibling invalidation: BOTH tok1 AND tok2 must throw INVALID_ARGUMENT.
      expectInvalidArgument(() => {
        advanceCursor(tok1, { position: { sequence: seq2 }, version: 1 });
      });
      expectInvalidArgument(() => {
        advanceCursor(tok2, { position: { sequence: seq2 }, version: 1 });
      });

      // Multi-cursor isolation: advancing `name` must not invalidate `otherName`'s token.
      advanceCursor(otherTok, { position: { sequence: seq1 }, version: 1 });
      expect(cursor(otherName).value).toEqual({ position: { sequence: seq1 }, version: 1 });

      const afterAdv = cursor(name);
      expect(afterAdv.value).toEqual({ position: { sequence: seq1 }, version: 1 });
      expect(Object.isFrozen(afterAdv.value)).toBe(true);
      expect(Object.isFrozen(afterAdv.value?.position)).toBe(true);
    });

    // 6. Reusing a CursorToken minted in an earlier committed unit throws INVALID_ARGUMENT.
    expectInvalidArgument(() => {
      engine.transact(() => {
        advanceCursor(staleFromEarlierUnit, { position: { sequence: seq2 }, version: 1 });
      });
    });

    // 7. Non-vacuous live cross-engine token rejection: two fresh engines both on unit #1 (`stateId = 0`)
    //    with `engB.transact` nested inside active `engA.transact` so `engineHandleId` is the sole discriminator.
    const engADir = makeTempDir('elmdb-contract-cursor-eng-a-');
    const engBDir = makeTempDir('elmdb-contract-cursor-eng-b-');
    const engA = openEngine({ path: engADir, schema: apackContractSchema, crossProcessWake: false });
    const engB = openEngine({ path: engBDir, schema: apackContractSchema, crossProcessWake: false });
    openedEngines.push(engA, engB);
    engB.create('Collection', { name: 'B1' }, 'Collection-b1');
    const seqB = engB.lastCommit();
    const cursorA = requireMethod<CursorAdmin['cursor']>(engA.admin, 'cursor', 'engA exposes cursor(name)');
    const advanceCursorB = requireMethod<CursorAdmin['advanceCursor']>(
      engB.admin,
      'advanceCursor',
      'engB exposes advanceCursor(token, value)',
    );
    engA.transact(() => {
      const foreignToken = cursorA(name);
      expectInvalidArgument(() => {
        engB.transact(() => {
          advanceCursorB(foreignToken, { position: { sequence: seqB }, version: 1 });
        });
      });
    });

    // 8. Nested savepoint semantics (ABA-free rollback + committed inner savepoint + nested RO transact):
    engine.transact(() => {
      const outerTok = cursor(name);
      expect(outerTok.value).toEqual({ position: { sequence: seq1 }, version: 1 });
      let rolledBackInnerTok!: CursorToken;
      expect(() =>
        engine.transact(() => {
          advanceCursor(outerTok, { position: { sequence: seq2 }, version: 1 });
          rolledBackInnerTok = cursor(name);
          expect(rolledBackInnerTok.value).toEqual({ position: { sequence: seq2 }, version: 1 });
          throw new Error('rollback inner cursor advance');
        }),
      ).toThrow('rollback inner cursor advance');

      expectInvalidArgument(() => {
        advanceCursor(rolledBackInnerTok, { position: { sequence: seq3 }, version: 1 });
      });
      // Outer token is valid again because savepoint rollback restored `cursorSlots[name].stateId`.
      advanceCursor(outerTok, { position: { sequence: seq2 }, version: 1 });
      // ABA regression check: `nextCursorStateId` is monotonic (never rolled back), so `rolledBackInnerTok`
      // MUST remain dead even after `outerTok` advances again!
      expectInvalidArgument(() => {
        advanceCursor(rolledBackInnerTok, { position: { sequence: seq3 }, version: 1 });
      });

      // Committed inner savepoint keeps outer token invalid while its own read token remains valid in outer unit.
      const preInnerTok = cursor(name);
      const innerReadTok = engine.transact(() => {
        advanceCursor(preInnerTok, { position: { sequence: seq3 }, version: 1 });
        return cursor(name);
      });
      expectInvalidArgument(() => {
        advanceCursor(preInnerTok, { position: { sequence: seq3 }, version: 1 });
      });
      // Nested read-only transact shares the outermost unitId, so tokens minted there stay valid in outer unit.
      const nestedRoTok = engine.transact(() => cursor(name));
      expect(innerReadTok.value).toEqual({ position: { sequence: seq3 }, version: 1 });
      expect(nestedRoTok.value).toEqual({ position: { sequence: seq3 }, version: 1 });
      advanceCursor(nestedRoTok, { position: { sequence: seq3 }, version: 2 });
      expectInvalidArgument(() => {
        advanceCursor(innerReadTok, { position: { sequence: seq3 }, version: 3 });
      });
    });
    expect(cursor(name).value).toEqual({ position: { sequence: seq3 }, version: 2 });

    // 9. `resetCursor(name)` invalidates live tokens, rolls back cleanly in savepoints, and works standalone.
    engine.transact(() => {
      const tok = cursor(name);
      expect(() =>
        engine.transact(() => {
          resetCursor(name);
          expect(cursor(name).value).toBeUndefined();
          expectInvalidArgument(() => {
            advanceCursor(tok, { position: { sequence: seq3 }, version: 3 });
          });
          throw new Error('rollback resetCursor');
        }),
      ).toThrow('rollback resetCursor');
      // After savepoint rollback of resetCursor, `tok` is valid again and cursor value is restored.
      expect(cursor(name).value).toEqual({ position: { sequence: seq3 }, version: 2 });
      advanceCursor(tok, { position: { sequence: seq3 }, version: 3 });
    });
    expect(cursor(name).value).toEqual({ position: { sequence: seq3 }, version: 3 });

    // Rolling back an outer unit rolls back both the cursor advance and derived rows.
    expect(() =>
      engine.transact(() => {
        const tok = cursor(name);
        expect(tok.value).toEqual({ position: { sequence: seq3 }, version: 3 });
        engine.create('DerivedSummary', { sourceId: 'Collection-3', label: 'rolled-back' }, 'DerivedSummary-3');
        advanceCursor(tok, { position: { sequence: seq3 }, version: 4 });
        throw new Error('abort cursor update');
      }),
    ).toThrow('abort cursor update');
    expect(engine.get('DerivedSummary-3')).toBeNull();
    expect(cursor(name).value).toEqual({ position: { sequence: seq3 }, version: 3 });

    // 10. Read-only handle: `cursor(name)` works, while `advanceCursor(tok, ...)` throws READ_ONLY (not INVALID_ARGUMENT).
    engine.admin.close();
    const roEngine = openEngine({ path: dir, readOnly: true, crossProcessWake: false });
    openedEngines.push(roEngine);
    const roCursor = requireMethod<CursorAdmin['cursor']>(roEngine.admin, 'cursor', 'readOnly engine reads cursors');
    const roAdvance = requireMethod<CursorAdmin['advanceCursor']>(
      roEngine.admin,
      'advanceCursor',
      'readOnly engine exposes advanceCursor',
    );
    expect(roCursor(name).value).toEqual({ position: { sequence: seq3 }, version: 3 });
    expectEarsCode('READ_ONLY', () => {
      roEngine.transact(() => {
        const tok = roCursor(name);
        roAdvance(tok, { position: { sequence: seq3 }, version: 4 });
      });
    });
    roEngine.admin.close();

    // Persists across close and reopen, and standalone resetCursor(name) clears it cleanly.
    const reopened = openEngine({ path: dir, crossProcessWake: false });
    openedEngines.push(reopened);
    const readReopened = requireMethod<CursorAdmin['cursor']>(
      reopened.admin,
      'cursor',
      'reopened engine reads persisted cursors',
    );
    const resetReopened = requireMethod<CursorAdmin['resetCursor']>(
      reopened.admin,
      'resetCursor',
      'reopened engine resets persisted cursors',
    );
    expect(readReopened(name).value).toEqual({ position: { sequence: seq3 }, version: 3 });
    resetReopened(name);
    expect(readReopened(name).value).toBeUndefined();
  });

  it(
    'reads chunked changedSince in change order with cursors, commit sequences for self-write filtering, relation endpoints, and destroys',
    () => {
      const handle = temps.open({ schema: apackContractSchema });
      const engine = createEarsEngine({ database: handle.database });

      const changedSince = requireMethod<ChangeFeedAdmin['changedSince']>(
        engine.admin,
        'changedSince',
        'projections catch up on missed commits, backlogs, destroys, and relation endpoints in bounded chunks',
      );

      // Record a known cursor before seeding a backlog in one hook-bypassed unit.
      const beforeBacklog = engine.admin.stats().commitSeq;
      engine.transact(
        () => {
          for (let i = 1; i <= 5; i++) {
            engine.create('Collection', { name: `Item ${i}` }, `Collection-${i}`);
          }
        },
        { runBeforeCommit: false },
      );

      // Pages within one commit in bounded chunks of 2 until done: true.
      const seen: string[] = [];
      let cursor: ChangedPosition = { sequence: beforeBacklog };
      let guard = 0;
      for (;;) {
        guard++;
        expect(guard).toBeLessThanOrEqual(10);
        const page = changedSince(['Collection'], cursor, 2);
        expect(page.complete).toBe(true);
        expect(page.ids.length).toBeLessThanOrEqual(2);
        expect(page.sequences).toHaveLength(page.ids.length);
        seen.push(...page.ids);
        cursor = page.next;
        if (page.done) break;
      }
      expect(new Set(seen)).toEqual(
        new Set(['Collection-1', 'Collection-2', 'Collection-3', 'Collection-4', 'Collection-5']),
      );

      // From a known sequence, linking two Collections marks both endpoints as changed,
      // and destroying a Collection reports it in `destroyed`.
      const highWater = engine.admin.stats().commitSeq;
      engine.transact(
        () => {
          engine.link('Collection-1', 'parent_of', 'Collection-2');
          engine.destroy('Collection-5');
        },
        { runBeforeCommit: false },
      );
      const delta = changedSince(['Collection'], { sequence: highWater }, 50);
      expect(delta.complete).toBe(true);
      expect(delta.done).toBe(true);
      expect(new Set(delta.ids)).toEqual(new Set(['Collection-1', 'Collection-2']));
      expect(delta.destroyed).toContain('Collection-5');

      // Self-write filtering: v3 drops provisional `pendingCommitSeq()` outright (empty rolled-back
      // writes are skipped), so self-write filtering uses `transactWithReceipt`'s exact committed `seq`.
      const beforeSelfWrite = engine.lastCommit();
      const receipt = engine.transactWithReceipt(
        () => {
          const underSnapshot = changedSince(['Collection'], { sequence: beforeSelfWrite }, 50);
          expect(underSnapshot.complete).toBe(true);
          expect(underSnapshot.done).toBe(true);
          engine.patch('Collection-1', { description: 'derived-back' });
        },
        { runBeforeCommit: false },
      );
      expect(typeof receipt.seq).toBe('number');
      expect(receipt.seq as number).toBeGreaterThan(beforeSelfWrite);
      const afterSelf = changedSince(['Collection'], { sequence: beforeSelfWrite }, 50);
      const nonOwn = afterSelf.ids.filter((_, idx) => afterSelf.sequences[idx] !== receipt.seq);
      expect(nonOwn).toEqual([]);
    },
  );

  it(
    'reports complete: false from changedSince when the cursor predates retained hardwood feed_cap history',
    () => {
      // Test-only open option `unsafeTestFeedCapSegments: 1` (never on the production `admin` surface;
      // api-decisions.md §5, §14) sets hardwood's segment retention cap to 1 segment (~1 MiB).
      const dir = makeTempDir('elmdb-contract-feed-cap-');
      const database = openDatabase({
        path: dir,
        schema: apackContractSchema,
        unsafeTestFeedCapSegments: 1,
      });
      openedDbs.push(database);
      const engine = createEarsEngine({ database });

      requireMethod<ChangeFeedAdmin['changedSince']>(
        engine.admin,
        'changedSince',
        'projections rely on complete: false when a cursor falls behind retained history so they trigger a full pass instead of missing destroys',
      );

      const oldSeq = engine.admin.stats().commitSeq;
      engine.create('Collection', { name: 'Before trim' }, 'Collection-old');
      engine.destroy('Collection-old');
      // Write ~38 MiB of incompressible data across commits (120 x ~320 KiB random base64;
      // repeating 'x' compresses to ~20 B under zstd and would never roll hardwood's 16 MiB
      // journal segments) to trigger checkpoints past `unsafeTestFeedCapSegments: 1`.
      const payload = crypto.randomBytes(240 * 1024).toString('base64');
      for (let i = 0; i < 120; i++) {
        engine.create('Collection', { name: `Pad-${i}`, description: payload }, `Collection-pad-${i}`);
      }
      database.close();

      const reopenedDb = openDatabase({
        path: dir,
        unsafeTestFeedCapSegments: 1,
      });
      openedDbs.push(reopenedDb);
      const reopened = createEarsEngine({ database: reopenedDb });
      const changedAfterTrim = requireMethod<ChangeFeedAdmin['changedSince']>(
        reopened.admin,
        'changedSince',
        'reopened engine exposes changedSince',
      );
      const result = changedAfterTrim(['Collection'], { sequence: oldSeq }, 1);
      expect(result.complete).toBe(false);
    },
  );
});

// ===========================================================================
// 2. apack-host/src/services/index.ts
//    onFoundElsewhere, changedElsewhere, replacedElsewhere
// ===========================================================================

describe('apack contract: cross-process awareness (apack-host/src/services/index.ts)', () => {
  it('automatically wakes active live watches when another process commits to the same database', async () => {
    const dir = makeTempDir('elmdb-contract-xproc-watch-');
    const engine = openEngine({ path: dir, schema: apackContractSchema });
    openedEngines.push(engine);

    const seen: string[][] = [];
    let resolveWake: (() => void) | undefined;
    const woke = new Promise<void>((resolve, reject) => {
      resolveWake = resolve;
      const timer = setTimeout(() => reject(new Error('timed out waiting for automatic cross-process watch wake')), 5_000);
      timer.unref?.();
    });

    const handle = engine.query.of('Note').orderById('asc').watchIds((ids) => {
      seen.push(ids);
      if (ids.includes('Note-external')) resolveWake?.();
    });

    expect(seen).toEqual([[]]);

    // Process B commits through `@elmdb/ears` while Process A stays open with an active watch.
    commitFromChildProcess(dir, 'Note', 'Note-external', { title: 'From external process' });

    await woke;
    expect(seen.at(-1)).toEqual(['Note-external']);
    handle.stop();
  });

  it('discovers cross-process commits via manual watches.catchUpCrossProcess() when auto-wake is disabled', () => {
    const dir = makeTempDir('elmdb-contract-xproc-pull-');
    const clock = makeFakeClock();
    const engine = openEngine({
      path: dir,
      schema: apackContractSchema,
      clock,
      crossProcessWake: false,
    });
    openedEngines.push(engine);

    const seen: string[][] = [];
    const handle = engine.query.of('Note').orderById('asc').watchIds((ids) => {
      seen.push(ids);
    });
    expect(seen).toEqual([[]]);

    commitFromChildProcess(dir, 'Note', 'Note-pulled', { title: 'Pulled from external process' });

    const dirtied = engine.watches.catchUpCrossProcess();
    expect(dirtied).toContain(handle.id);
    clock.advance(50);
    expect(seen.at(-1)).toEqual(['Note-pulled']);
    handle.stop();
  });

  it(
    'notifies the host via onFoundElsewhere when another process commits even with zero live watches registered',
    async () => {
      const dir = makeTempDir('elmdb-contract-on-found-elsewhere-');
      const engine = openEngine({ path: dir, schema: apackContractSchema });
      openedEngines.push(engine);

      const onFoundElsewhere = requireMethod<ElsewhereAdmin['onFoundElsewhere']>(
        engine.admin,
        'onFoundElsewhere',
        'host must hear cross-process commits to adopt settings, catch up projections, and emit DATA_CHANGED_ELSEWHERE even with 0 watches',
      );

      let resolveFound: (() => void) | undefined;
      const found = new Promise<void>((resolve, reject) => {
        resolveFound = resolve;
        const timer = setTimeout(() => reject(new Error('timed out waiting for onFoundElsewhere')), 5_000);
        timer.unref?.();
      });

      expect(engine.watches.activeCount).toBe(0);
      const unsub = onFoundElsewhere(() => {
        resolveFound?.();
      });

      commitFromChildProcess(dir, 'Note', 'Note-unwatched', { title: 'Unwatched external write' });
      await found;
      unsub();
    },
  );

  it(
    'reports external commits via changedElsewhere and re-runs active watches while ignoring local commits',
    () => {
      const dir = makeTempDir('elmdb-contract-changed-elsewhere-');
      const clock = makeFakeClock();
      const engine = openEngine({ path: dir, schema: apackContractSchema, clock, crossProcessWake: false });
      openedEngines.push(engine);

      const changedElsewhere = requireMethod<ElsewhereAdmin['changedElsewhere']>(
        engine.admin,
        'changedElsewhere',
        'host refreshes watches and broadcasts DATA_CHANGED_ELSEWHERE only when another process actually committed',
      );

      const seen: string[][] = [];
      const watch = engine.query.of('Note').orderById('asc').watchIds((ids) => {
        seen.push(ids);
      });
      expect(seen).toEqual([[]]);

      // Fresh open and local commits must NOT report external changes.
      expect(changedElsewhere()).toBe(false);
      engine.create('Note', { title: 'Local only' }, 'Note-local');
      clock.advance(50);
      expect(seen.at(-1)).toEqual(['Note-local']);
      expect(changedElsewhere()).toBe(false);

      // Another process's commit IS reported once, re-runs active watches, and clears afterwards.
      commitFromChildProcess(dir, 'Note', 'Note-remote', { title: 'Remote write' });
      expect(changedElsewhere()).toBe(true);
      clock.advance(50);
      expect(seen.at(-1)).toEqual(['Note-local', 'Note-remote']);
      expect(changedElsewhere()).toBe(false);

      watch.stop();
    },
  );

  it(
    'detects whole-database replacement from another process and fences local writes until adopted',
    () => {
      const dir = makeTempDir('elmdb-contract-replaced-elsewhere-');
      const engine = openEngine({ path: dir, schema: apackContractSchema, crossProcessWake: false });
      openedEngines.push(engine);
      engine.create('Note', { title: 'Before external reset' }, 'Note-before');

      const replacedElsewhere = requireMethod<ElsewhereAdmin['replacedElsewhere']>(
        engine.admin,
        'replacedElsewhere',
        'host detects when another process reset or replaced the database before allowing stale writes',
      );
      const adoptReplacement = requireMethod<ElsewhereAdmin['adoptReplacement']>(
        engine.admin,
        'adoptReplacement',
        'host adopts an external replacement after running shutdown hooks',
      );

      expect(replacedElsewhere()).toBeUndefined();

      // Another process resets the database through `@elmdb/ears`, as `apack db reset` does.
      resetFromChildProcess(dir);

      const token = replacedElsewhere();
      expect(token).toBeDefined();

      // A stopping pack's last writes are refused with DATA_REPLACED rather than landing on the replaced data.
      let fencedErr: unknown;
      try {
        engine.create('Note', { title: 'Stale write' }, 'Note-stale');
      } catch (err) {
        fencedErr = err;
      }
      expect(isEarsError(fencedErr)).toBe(true);
      expect((fencedErr as EarsError).code).toBe('DATA_REPLACED');

      // If a second replacement lands while shutdown hooks run, adopting the stale epoch returns false.
      resetFromChildProcess(dir);
      const latestToken = replacedElsewhere();
      expect(latestToken).toBeDefined();
      expect(latestToken).not.toEqual(token);
      expect(adoptReplacement(token)).toBe(false);

      // Once this process adopts the current replacement epoch, writes are accepted again.
      expect(adoptReplacement(latestToken)).toBe(true);
      expect(replacedElsewhere()).toBeUndefined();
      expect(engine.get('Note-before')).toBeNull();
      engine.create('Note', { title: 'After adopt' }, 'Note-adopted');
      expect(engine.get('Note-adopted')?.fields['title']).toBe('After adopt');
    },
  );

  it(
    'surfaces DATA_REPLACED rather than WRITE_CONFLICT when an in-flight lazy unit hits upgrade refusal after a concurrent replaceWith or reset, poisons the unit through normal-return commit, and still surfaces WRITE_CONFLICT on non-replacement conflicts (api-decisions.md §16)',
    () => {
      const dir = makeTempDir('elmdb-contract-replace-precedence-');
      const candidateDir = makeTempDir('elmdb-contract-replace-candidate-');

      const candidate = openEngine({
        path: candidateDir,
        schema: apackContractSchema,
        crossProcessWake: false,
      });
      openedEngines.push(candidate);
      candidate.create('Note', { title: 'Replaced' }, 'Note-replaced');
      candidate.admin.close();

      const engine = openEngine({ path: dir, schema: apackContractSchema, crossProcessWake: false });
      openedEngines.push(engine);
      engine.create('Note', { title: 'Original' }, 'Note-orig');

      const replacedElsewhere = requireMethod<ElsewhereAdmin['replacedElsewhere']>(
        engine.admin,
        'replacedElsewhere',
        'v3 exposes replacedElsewhere() to observe replacement_epoch movement',
      );
      const adoptReplacement = requireMethod<ElsewhereAdmin['adoptReplacement']>(
        engine.admin,
        'adoptReplacement',
        'v3 exposes adoptReplacement(epoch) to clear the DATA_REPLACED write fence',
      );
      requireMethod<LiveLifecycleAdmin['replaceWith']>(
        engine.admin,
        'replaceWith',
        'v3 exposes atomic replaceWith(sourceDir) that increments replacement_epoch',
      );
      expect(hasKnownErrorCode({ code: 'DATA_REPLACED' })).toBe(true);
      expect(hasKnownErrorCode({ code: 'WRITE_CONFLICT' })).toBe(true);

      // Scenario A: in-flight lazy unit reads an existing row, another process concurrently runs
      // replaceWith(candidateDir) (which succeeds because the read phase holds no writer lock),
      // and the first write triggers upgrade refusal. Because replacement_epoch moved, elmdb
      // must surface DATA_REPLACED (never WRITE_CONFLICT).
      let replaceUpgradeErr: unknown;
      let reachedWriteA = false;
      try {
        engine.transact(() => {
          expect(engine.get('Note-orig')?.fields['title']).toBe('Original');
          replaceWithFromChildProcess(dir, candidateDir);
          reachedWriteA = true;
          engine.patch('Note-orig', { title: 'Stale patch' });
        });
      } catch (err) {
        if (!reachedWriteA) throw err;
        replaceUpgradeErr = err;
      }
      expect(isEarsError(replaceUpgradeErr)).toBe(true);
      expect((replaceUpgradeErr as EarsError).code).toBe('DATA_REPLACED');

      const replaceToken = replacedElsewhere();
      expect(replaceToken).toBeDefined();
      expect(adoptReplacement(replaceToken)).toBe(true);
      expect(engine.get('Note-orig')).toBeNull();
      expect(engine.get('Note-replaced')?.fields['title']).toBe('Replaced');

      // Scenario B: in-flight lazy unit reads an absent key, another process concurrently runs
      // database.reset(), the first write throws DATA_REPLACED, a second write in the same unit
      // throws DATA_REPLACED, AND even when BOTH errors are caught so the callback returns normally,
      // the poisoned unit MUST still throw DATA_REPLACED at commit/exit (distinguishing whole-unit
      // poisoning from handle-level write fencing).
      let firstResetErr: unknown;
      let secondResetErr: unknown;
      let commitPoisonErr: unknown;
      let reachedWriteB = false;
      try {
        engine.transact(() => {
          expect(engine.get('Note-absent')).toBeNull();
          resetFromChildProcess(dir);
          reachedWriteB = true;
          try {
            engine.create('Note', { title: 'Stale 1' }, 'Note-stale-1');
          } catch (err) {
            firstResetErr = err;
          }
          try {
            engine.create('Note', { title: 'Stale 2' }, 'Note-stale-2');
          } catch (err) {
            secondResetErr = err;
          }
          return 'swallowed';
        });
      } catch (err) {
        if (!reachedWriteB) throw err;
        commitPoisonErr = err;
      }
      expect(isEarsError(firstResetErr)).toBe(true);
      expect((firstResetErr as EarsError).code).toBe('DATA_REPLACED');
      expect(isEarsError(secondResetErr)).toBe(true);
      expect((secondResetErr as EarsError).code).toBe('DATA_REPLACED');
      expect(isEarsError(commitPoisonErr)).toBe(true);
      expect((commitPoisonErr as EarsError).code).toBe('DATA_REPLACED');

      // Handle stays write-fenced after the poisoned unit unwinds until adoptReplacement(epoch).
      let postUnitFenceErr: unknown;
      try {
        engine.create('Note', { title: 'Still fenced' }, 'Note-still-fenced');
      } catch (err) {
        postUnitFenceErr = err;
      }
      expect(isEarsError(postUnitFenceErr)).toBe(true);
      expect((postUnitFenceErr as EarsError).code).toBe('DATA_REPLACED');

      const resetToken = replacedElsewhere();
      expect(resetToken).toBeDefined();
      expect(adoptReplacement(resetToken)).toBe(true);
      expect(engine.get('Note-stale-1')).toBeNull();
      expect(engine.get('Note-stale-2')).toBeNull();
      expect(engine.get('Note-still-fenced')).toBeNull();
      engine.create('Note', { title: 'Post-adopt write' }, 'Note-post-adopt');
      expect(engine.get('Note-post-adopt')?.fields['title']).toBe('Post-adopt write');

      // Scenario C (falsifiable control): a normal conflicting write from another process WITHOUT
      // replaceWith/reset must surface WRITE_CONFLICT (never DATA_REPLACED), proving the upgrade
      // refusal path distinguishes replacement_epoch movement from ordinary stale reads.
      let conflictControlErr: unknown;
      let reachedWriteC = false;
      try {
        engine.transact(() => {
          expect(engine.get('Note-conflict-control')).toBeNull();
          commitFromChildProcess(dir, 'Note', 'Note-conflict-control', { title: 'External insert' });
          reachedWriteC = true;
          engine.create('Note', { title: 'Local stale insert' }, 'Note-conflict-control');
        });
      } catch (err) {
        if (!reachedWriteC) throw err;
        conflictControlErr = err;
      }
      expect(isEarsError(conflictControlErr)).toBe(true);
      expect((conflictControlErr as EarsError).code).toBe('WRITE_CONFLICT');
    },
  );
});

// ===========================================================================
// 3. apack-host/src/backup/index.ts & apack-host/src/services/app-data.ts
//    backup, replaceWith, clear, reset
// ===========================================================================

describe('apack contract: backup, replaceWith, clear, and reset (apack-host/src/backup/index.ts)', () => {
  it('creates a consistent online backup while open that can be inspected read-only without mutating it', async () => {
    const liveDir = makeTempDir('elmdb-contract-backup-live-');
    const backupDir = path.join(makeTempDir('elmdb-contract-backup-out-'), 'snapshot');

    const engine = openEngine({ path: liveDir, schema: apackContractSchema, crossProcessWake: false });
    openedEngines.push(engine);

    engine.transact(() => {
      engine.create('Note', { title: 'Before backup' }, 'Note-1');
      engine.create('Thread', { topic: 'Parent' }, 'Thread-1');
      engine.create('Thread', { topic: 'Child' }, 'Thread-2');
      engine.link('Thread-1', 'parent_of', 'Thread-2');
    });

    // Online backup while the live engine stays open.
    await engine.admin.backupAsync(backupDir);

    // Further live writes after backup must NOT leak into the backup snapshot.
    engine.create('Note', { title: 'After backup' }, 'Note-2');
    expect(engine.query.of('Note').count()).toBe(2);

    // Preflight inspection of the backup opens it read-only and reads schema & per-type counts.
    const backupDb = openDatabase({ path: backupDir, readOnly: true });
    openedDbs.push(backupDb);
    const backupEngine = createEarsEngine({ database: backupDb });

    expect(backupEngine.admin.readOnly).toBe(true);
    expect(Object.keys(backupEngine.admin.getSchema().types ?? {})).toContain('Note');
    expect(backupEngine.admin.stats().typeCounts['Note']).toBe(1);
    expect(backupEngine.admin.stats().typeCounts['Thread']).toBe(2);
    expect(backupEngine.get('Note-1')?.fields['title']).toBe('Before backup');
    expect(backupEngine.get('Note-2')).toBeNull();
    expect(backupEngine.getEdges('Thread-1', { relKind: 'parent_of', dir: 'out' }).map((e) => e.targetId)).toEqual([
      'Thread-2',
    ]);

    // Read-only backup inspection refuses writes.
    let writeErr: unknown;
    try {
      backupEngine.create('Note', { title: 'Must fail' }, 'Note-ro');
    } catch (err) {
      writeErr = err;
    }
    expect(isEarsError(writeErr)).toBe(true);
    expect((writeErr as EarsError).code).toBe('READ_ONLY');
  });

  it(
    'replaces an open database atomically via replaceWith, refreshes live watches, and rolls back cleanly',
    async () => {
      const liveDir = makeTempDir('elmdb-contract-replace-live-');
      const candidateDir = makeTempDir('elmdb-contract-replace-candidate-');
      const rollbackDir = path.join(makeTempDir('elmdb-contract-replace-rollback-'), 'prev');

      // Prepare candidate backup database.
      const candidate = openEngine({ path: candidateDir, schema: apackContractSchema, crossProcessWake: false });
      candidate.create('Note', { title: 'From candidate' }, 'Note-candidate');
      candidate.admin.close();

      // Open live database with current data and an active watch.
      const clock = makeFakeClock();
      const live = openEngine({ path: liveDir, schema: apackContractSchema, clock, crossProcessWake: false });
      openedEngines.push(live);
      live.create('Note', { title: 'Current data' }, 'Note-current');

      const replaceWith = requireMethod<LiveLifecycleAdmin['replaceWith']>(
        live.admin,
        'replaceWith',
        'backup import replaces an open database in one atomic unit while keeping handles and watches alive',
      );

      const snapshots: string[][] = [];
      const watch = live.query.of('Note').orderById('asc').watchIds((ids) => {
        snapshots.push(ids);
      });
      expect(snapshots).toEqual([['Note-current']]);

      // Save rollback copy before replacing, mirroring importDatabase().
      await live.admin.backupAsync(rollbackDir);

      // Replace live open database with candidate.
      replaceWith(candidateDir);
      expect(live.query.of('Note').ids()).toEqual(['Note-candidate']);
      clock.advance(50);
      expect(snapshots.at(-1)).toEqual(['Note-candidate']);

      // Roll back to previous state when acceptance fails.
      replaceWith(rollbackDir);
      expect(live.query.of('Note').ids()).toEqual(['Note-current']);
      clock.advance(50);
      expect(snapshots.at(-1)).toEqual(['Note-current']);

      watch.stop();
    },
  );

  it(
    'empties an open app database in place via engine.admin.clear() while preserving its schema and notifying watches',
    () => {
      const clock = makeFakeClock();
      const handle = temps.open({ schema: apackContractSchema });
      const engine = createEarsEngine({ database: handle.database, clock });

      engine.transact(() => {
        engine.create('Note', { title: 'Will be cleared' }, 'Note-1');
        engine.create('Thread', { topic: 'A' }, 'Thread-1');
        engine.create('Thread', { topic: 'B' }, 'Thread-2');
        engine.link('Thread-1', 'parent_of', 'Thread-2');
        engine.nextCounter('seq');
      });

      const clear = requireMethod<LiveLifecycleAdmin['clear']>(
        engine.admin,
        'clear',
        'appData.reset() empties the open app database via engine.admin.clear() while preserving its schema',
      );

      const counts: number[] = [];
      const watch = engine.query.of('Note').watchCount((count) => counts.push(count));
      expect(counts).toEqual([1]);

      clear();

      expect(engine.query.of('Note').count()).toBe(0);
      expect(engine.query.of('Thread').count()).toBe(0);
      expect(engine.getEdges('Thread-1')).toEqual([]);
      expect(engine.getCounter('seq')).toBe(0);
      expect(Object.keys(engine.admin.getSchema().types ?? {})).toContain('Note');
      clock.advance(50);
      expect(counts.at(-1)).toBe(0);

      engine.create('Note', { title: 'Fresh after clear' }, 'Note-after');
      expect(engine.get('Note-after')?.fields['title']).toBe('Fresh after clear');
      watch.stop();
    },
  );

  it(
    'empties an open database in place via database.reset(), including from another process while held open',
    () => {
      const dir = makeTempDir('elmdb-contract-db-reset-');
      const database = openDatabase({ path: dir, schema: apackContractSchema });
      openedDbs.push(database);
      const engine = createEarsEngine({ database });

      engine.create('Note', { title: 'Run entry 1' }, 'Note-1');
      expect(engine.query.of('Note').count()).toBe(1);

      // Path 1: `history.database.reset()` in-process (`app-data.ts:55`).
      const reset = requireMethod<ResettableDatabase['reset']>(
        database,
        'reset',
        'appData.reset() and resetRunHistoryInPlace() empty a database via database.reset() while open',
      );
      reset();
      expect(engine.query.of('Note').count()).toBe(0);
      expect(Object.keys(engine.admin.getSchema().types ?? {})).toContain('Note');

      // Path 2: `resetRunHistoryInPlace` from another process while the first holds it open (`open.ts:124-127`).
      engine.create('Note', { title: 'Run entry 2' }, 'Note-2');
      expect(engine.query.of('Note').count()).toBe(1);
      resetFromChildProcess(dir);
      expect(engine.query.of('Note').count()).toBe(0);
    },
  );
});

// ===========================================================================
// 4. apack-host/src/database/open.ts
//    the open report and unreadable / incompatible files
// ===========================================================================

describe('apack contract: open report and unreadable files (apack-host/src/database/open.ts)', () => {
  it('fails with NO_DATABASE on an uninitialized readOnly open and preserves schema across reopen', () => {
    const emptyDir = makeTempDir('elmdb-contract-open-empty-');
    let missingErr: unknown;
    try {
      openDatabase({ path: emptyDir, readOnly: true });
    } catch (err) {
      missingErr = err;
    }
    expect(isEarsError(missingErr)).toBe(true);
    expect((missingErr as EarsError).code).toBe('NO_DATABASE');
    expect(fs.readdirSync(emptyDir)).toEqual([]);

    const dir = makeTempDir('elmdb-contract-open-life-');
    const first = openEngine({ path: dir, schema: apackContractSchema, crossProcessWake: false });
    first.create('Note', { title: 'Persisted' }, 'Note-1');
    first.admin.close();

    const reopened = openEngine({ path: dir, crossProcessWake: false });
    openedEngines.push(reopened);
    expect(reopened.get('Note-1')?.fields['title']).toBe('Persisted');
    expect(Object.keys(reopened.admin.getSchema().types ?? {})).toContain('Note');
  });

  it('refuses damaged database files with an unreadable error code without mutating them on readOnly open', () => {
    const dir = makeTempDir('elmdb-contract-open-corrupt-');
    const setup = openEngine({ path: dir, schema: apackContractSchema, crossProcessWake: false });
    setup.create('Note', { title: 'Will be damaged' }, 'Note-1');
    setup.admin.close();

    // Damage whatever files the database actually wrote (no storage-specific filename assumed).
    const writtenFiles = fs
      .readdirSync(dir, { withFileTypes: true })
      .filter((entry) => entry.isFile())
      .map((entry) => path.join(dir, entry.name));
    expect(writtenFiles.length).toBeGreaterThan(0);

    const garbage = Buffer.from('damaged-non-database-bytes-for-contract-test');
    for (const file of writtenFiles) {
      fs.writeFileSync(file, garbage);
    }

    let roErr: unknown;
    try {
      openDatabase({ path: dir, readOnly: true });
    } catch (err) {
      roErr = err;
    }
    expect(isEarsError(roErr)).toBe(true);
    expect(UNREADABLE_CODES).toContain((roErr as EarsError).code);
    for (const file of writtenFiles) {
      expect(fs.readFileSync(file)).toEqual(garbage);
    }

    let rwErr: unknown;
    try {
      openDatabase({ path: dir });
    } catch (err) {
      rwErr = err;
    }
    expect(isEarsError(rwErr)).toBe(true);
    expect(UNREADABLE_CODES).toContain((rwErr as EarsError).code);
  });

  it(
    'refuses a backup or database in an incompatible storage format with WRONG_FORMAT',
    () => {
      // `backup/index.ts:52` and `open.ts:91` distinguish an incompatible storage format (`WRONG_FORMAT`)
      // from disk corruption (`CORRUPTED`) and non-database files (`NOT_A_DATABASE`).
      assertOwed(
        hasKnownErrorCode({ code: 'WRONG_FORMAT' }),
        'EarsErrorCode does not distinguish WRONG_FORMAT from CORRUPTED yet',
      );

      // Once v3 distinguishes WRONG_FORMAT: opening a legacy v2 LMDB directory (`data.mdb` with no
      // hardwood `data` file) must refuse with EarsError('WRONG_FORMAT') without creating `data`.
      const dir = makeTempDir('elmdb-contract-wrong-format-');
      fs.writeFileSync(path.join(dir, 'data.mdb'), Buffer.from('legacy-lmdb-placeholder'));
      let formatErr: unknown;
      try {
        openDatabase({ path: dir, readOnly: true });
      } catch (err) {
        formatErr = err;
      }
      expect(isEarsError(formatErr)).toBe(true);
      expect((formatErr as EarsError).code).toBe('WRONG_FORMAT');
      expect(fs.existsSync(path.join(dir, 'data'))).toBe(false);
    },
  );

  it('exposes openReport as a readable object property ({ restored? }) without dropped restore-ack gates', () => {
    const dir = makeTempDir('elmdb-contract-open-report-');
    const database = openDatabase({ path: dir, schema: apackContractSchema });
    openedDbs.push(database);
    const engine = createEarsEngine({ database });

    // `api-decisions.md` §4: `database.openReport` & `engine.admin.openReport` are readable object
    // properties `{ restored? }` (storage-agnostic; `acknowledgeRestore()` and `notBorneOut` dropped).
    expect(typeof database.openReport).toBe('object');
    expect(database.openReport).not.toBeNull();
    expect(database.openReport.restored).toBeFalsy();
    expect('acknowledgeRestore' in database).toBe(false);
    expect('notBorneOut' in database.openReport).toBe(false);
    expect(engine.admin.openReport).toEqual(database.openReport);
  });

  it(
    'populates openReport.restored.sequence with recovered commit sequence on torn hardwood journal tail and clears restored after a shorter subsequent write + clean close (api-decisions.md §4)',
    async () => {
      const snapshotSegments = (dbDir: string): Map<string, Buffer> => {
        const out = new Map<string, Buffer>();
        for (const name of fs.readdirSync(dbDir).filter((n) => HARDWOOD_JOURNAL_RE.test(n)).sort()) {
          out.set(name, fs.readFileSync(path.join(dbDir, name)));
        }
        return out;
      };

      /** Walks hardwood's `u32` LE record framing from byte 44 to find the exact live tail offset. */
      const findRecordTailOffset = (buf: Buffer): number => {
        let at = HARDWOOD_SEGMENT_HEADER_BYTES;
        while (at + 4 <= buf.length) {
          const len = buf.readUInt32LE(at);
          if (len < HARDWOOD_RECORD_MIN_BYTES || len > HARDWOOD_RECORD_MAX_BYTES || at + len > buf.length) {
            break;
          }
          at += len;
        }
        return at;
      };

      const dir = makeTempDir('elmdb-contract-open-report-recovery-');
      const db1 = openDatabase({ path: dir, schema: apackContractSchema });
      openedDbs.push(db1);
      const eng1 = createEarsEngine({ database: db1 });
      const durableReceipt = eng1.transactWithReceipt(() => {
        eng1.create('Note', { title: 'Durable' }, 'Note-durable');
      });
      expect(typeof durableReceipt.seq).toBe('number');
      const durableSeq = durableReceipt.seq as number;
      const waitDurable = requireMethod<DurabilityAdmin['waitDurable']>(
        eng1.admin,
        'waitDurable',
        'callers wait for commit durability asynchronously via admin.waitDurable(seq)',
      );
      expect(await waitDurable(durableSeq)).toEqual({ state: 'durable', durableSeq });

      // Hardwood pre-allocates `journal-{number:016x}` segments filled with trailing zeros past `tail`
      // (`crates/kernel/src/journal.rs`, `make`). Walk the exact `u32` LE record lengths in the live
      // tail segment after `Note-durable` (eliminating any `len % 256 === 0` byte-diff off-by-1),
      // write a longer `Note-torn` record, close, and tear `Note-torn`'s valid-length record in place
      // (CRC32C + trailing half) so recovery exercises `Record::read` CRC32C rejection.
      const beforeSegments = snapshotSegments(dir);
      assertOwed(
        beforeSegments.size > 0,
        'hardwood journal-0000000000000000 segments are not present yet on v2 LMDB',
      );
      expect(eng1.lastCommit()).toBe(durableSeq);

      eng1.create('Note', { title: 'Unsynced torn tail', body: 'x'.repeat(256) }, 'Note-torn');
      db1.close();

      const afterSegments = snapshotSegments(dir);
      let tornTarget: { readonly file: string; readonly offset: number; readonly len: number; readonly buf: Buffer } | undefined;
      for (const [name, afterBuf] of afterSegments) {
        const beforeBuf = beforeSegments.get(name);
        const exactTail = beforeBuf ? findRecordTailOffset(beforeBuf) : HARDWOOD_SEGMENT_HEADER_BYTES;
        if (exactTail + 4 <= afterBuf.length) {
          const nextLen = afterBuf.readUInt32LE(exactTail);
          if (
            nextLen >= HARDWOOD_RECORD_MIN_BYTES &&
            nextLen <= HARDWOOD_RECORD_MAX_BYTES &&
            exactTail + nextLen <= afterBuf.length
          ) {
            tornTarget = { file: name, offset: exactTail, len: nextLen, buf: afterBuf };
            break;
          }
        }
      }
      expect(tornTarget).toBeDefined();
      const tornBuf = Buffer.from(tornTarget!.buf);
      // Tear the valid-length record in place: flip CRC32C at `offset + 4` and zero the trailing half
      // so `Reading::whole` accepts `len` and `Record::read` rejects the torn payload/checksum.
      tornBuf[tornTarget!.offset + 4] = (tornBuf[tornTarget!.offset + 4]! ^ 0xff) & 0xff;
      const halfStart = tornTarget!.offset + Math.max(8, Math.floor(tornTarget!.len / 2));
      tornBuf.fill(0x00, halfStart, tornTarget!.offset + tornTarget!.len);
      fs.writeFileSync(path.join(dir, tornTarget!.file), tornBuf);

      const db2 = openDatabase({ path: dir });
      openedDbs.push(db2);
      const report2 = db2.openReport;
      expect(report2.restored).toBeTruthy();
      expect(typeof report2.restored?.sequence).toBe('number');
      expect(report2.restored?.sequence).toBe(durableSeq);

      const eng2 = createEarsEngine({ database: db2 });
      expect(eng2.get('Note-durable')?.fields['title']).toBe('Durable');
      expect(eng2.get('Note-torn')).toBeNull();

      // Write a SHORTER commit than the 256B torn record, close cleanly, and reopen:
      // dead tail remnants past the new shorter tail must NOT falsely re-trigger `openReport.restored`.
      eng2.create('Note', { title: 'ok' }, 'Note-after');
      db2.close();

      const db3 = openDatabase({ path: dir });
      openedDbs.push(db3);
      const report3 = db3.openReport;
      expect(report3.restored).toBeFalsy();
      const eng3 = createEarsEngine({ database: db3 });
      expect(eng3.get('Note-durable')?.fields['title']).toBe('Durable');
      expect(eng3.get('Note-after')?.fields['title']).toBe('ok');
      expect(eng3.get('Note-torn')).toBeNull();
    },
  );

  it(
    'refuses corrupted hardwood journal segment header, data header checksum, or mismatched DB ID with CORRUPTED without mutating files under readOnly and read-write opens (api-decisions.md §4)',
    () => {
      const snapshotAllFiles = (dbDir: string): Map<string, Buffer> => {
        const out = new Map<string, Buffer>();
        for (const name of fs.readdirSync(dbDir).sort()) {
          const full = path.join(dbDir, name);
          if (fs.statSync(full).isFile()) {
            out.set(name, fs.readFileSync(full));
          }
        }
        return out;
      };

      const expectCorruptedAndUnchanged = (dbDir: string, readOnly: boolean): void => {
        const before = snapshotAllFiles(dbDir);
        let caught: unknown;
        try {
          const db = openDatabase({ path: dbDir, readOnly });
          openedDbs.push(db);
        } catch (err) {
          caught = err;
        }
        expect(isEarsError(caught)).toBe(true);
        expect((caught as EarsError).code).toBe('CORRUPTED');
        const after = snapshotAllFiles(dbDir);
        expect([...after.keys()]).toEqual([...before.keys()]);
        for (const [name, buf] of before) {
          expect(after.get(name)?.equals(buf)).toBe(true);
        }
      };

      // Case 1: Corrupting a hardwood journal segment's 44-byte header CRC32C (`bytes[40..44]`)
      // must fail closed with CORRUPTED rather than opening empty or reporting a torn tail.
      const dirBadSeg = makeTempDir('elmdb-contract-corrupt-journal-hdr-');
      const dbSeg = openDatabase({ path: dirBadSeg, schema: apackContractSchema });
      openedDbs.push(dbSeg);
      createEarsEngine({ database: dbSeg }).create('Note', { title: 'Intact' }, 'Note-1');
      dbSeg.close();

      const segName = fs.readdirSync(dirBadSeg).filter((n) => HARDWOOD_JOURNAL_RE.test(n)).sort()[0];
      assertOwed(segName !== undefined, 'hardwood journal segment files are not present yet on v2 LMDB');
      const segPath = path.join(dirBadSeg, segName as string);
      const segBytes = fs.readFileSync(segPath);
      segBytes[40] = (segBytes[40]! ^ 0xff) & 0xff;
      fs.writeFileSync(segPath, segBytes);
      expectCorruptedAndUnchanged(dirBadSeg, true);
      expectCorruptedAndUnchanged(dirBadSeg, false);

      // Case 2: Corrupting the hardwood `data` file's 36-byte header CRC32C (`bytes[32..36]`)
      // while preserving the 8-byte `hardwood` magic must fail closed with CORRUPTED (distinct from NOT_A_DATABASE)
      // and never clobber existing journal files.
      const dirBadData = makeTempDir('elmdb-contract-corrupt-data-hdr-');
      const dbData = openDatabase({ path: dirBadData, schema: apackContractSchema });
      openedDbs.push(dbData);
      createEarsEngine({ database: dbData }).create('Note', { title: 'Intact' }, 'Note-2');
      dbData.close();

      const dataPath = path.join(dirBadData, 'data');
      assertOwed(fs.existsSync(dataPath), 'hardwood data file is not present yet on v2 LMDB');
      const dataBytes = fs.readFileSync(dataPath);
      dataBytes[32] = (dataBytes[32]! ^ 0xff) & 0xff;
      fs.writeFileSync(dataPath, dataBytes);
      expectCorruptedAndUnchanged(dirBadData, true);
      expectCorruptedAndUnchanged(dirBadData, false);

      // Case 3 (`Error::OtherDatabase`): Swapping `data` from a different hardwood database beside
      // this database's `journal-*` must fail closed with CORRUPTED (replacing v1's `notBorneOut`).
      const dirDbA = makeTempDir('elmdb-contract-mismatch-a-');
      const dirDbB = makeTempDir('elmdb-contract-mismatch-b-');
      const dbA = openDatabase({ path: dirDbA, schema: apackContractSchema });
      openedDbs.push(dbA);
      createEarsEngine({ database: dbA }).create('Note', { title: 'A' }, 'Note-a');
      dbA.close();
      const dbB = openDatabase({ path: dirDbB, schema: apackContractSchema });
      openedDbs.push(dbB);
      createEarsEngine({ database: dbB }).create('Note', { title: 'B' }, 'Note-b');
      dbB.close();

      fs.copyFileSync(path.join(dirDbB, 'data'), path.join(dirDbA, 'data'));
      expectCorruptedAndUnchanged(dirDbA, true);
      expectCorruptedAndUnchanged(dirDbA, false);
    },
  );
});

// ===========================================================================
// 5. apack-state/checks/store-elmdb.mts
//    units, upsert, getRow, write, findRelations, catalog, lastCommit, watch
// ===========================================================================

describe('apack contract: state store semantics (apack-state/checks/store-elmdb.mts)', () => {
  it('executes synchronous atomic units with nested savepoints, RYOW, and refuses async callbacks', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    // Inner throw undoes ONLY inner writes while outer writes commit in one commit (rows-check BOTH scenario).
    const beforeBoth = engine.admin.stats().commitSeq;
    engine.transact(() => {
      engine.create('Thread', { topic: 'kept' }, 'Thread-a');
      expect(engine.get('Thread-a')?.fields['topic']).toBe('kept');

      expect(() =>
        engine.transact(() => {
          engine.create('Thread', { topic: 'broken' }, 'Thread-b');
          engine.create('Link', { to: 'nowhere' }, 'Link-b');
          // RYOW sees uncommitted inner writes before throw.
          expect(engine.get('Thread-b')?.fields['topic']).toBe('broken');
          throw new Error('inner handler broke');
        }),
      ).toThrow('inner handler broke');

      // After inner rollback, outer still sees its own writes and no longer sees inner writes.
      expect(engine.get('Thread-a')?.fields['topic']).toBe('kept');
      expect(engine.get('Thread-b')).toBeNull();
      expect(engine.get('Link-b')).toBeNull();
    });
    expect(engine.get('Thread-a')?.fields['topic']).toBe('kept');
    expect(engine.get('Thread-b')).toBeNull();
    expect(engine.admin.stats().commitSeq).toBe(beforeBoth + 1);

    // Outer throw after nested units returned undoes BOTH nested and outer writes (rows-check FORK refusal).
    expect(() =>
      engine.transact(() => {
        engine.transact(() => {
          engine.create('Thread', { topic: 'fork 1' }, 'Thread-f1');
          engine.link('Thread-a', 'parent_of', 'Thread-f1');
        });
        engine.transact(() => {
          engine.create('Thread', { topic: 'fork 2' }, 'Thread-f2');
          engine.link('Thread-a', 'parent_of', 'Thread-f2');
        });
        throw new Error('refused after nested commands returned');
      }),
    ).toThrow('refused after nested commands returned');
    expect(engine.get('Thread-f1')).toBeNull();
    expect(engine.get('Thread-f2')).toBeNull();
    expect(engine.getEdges('Thread-a', { relKind: 'parent_of', dir: 'out' })).toEqual([]);

    // Async callback is refused synchronously and rolls back uncommitted writes.
    let asyncErr: unknown;
    try {
      engine.transact((async () => {
        engine.create('Thread', { topic: 'async-must-rollback' }, 'Thread-async');
      }) as unknown as () => void);
    } catch (err) {
      asyncErr = err;
    }
    expect(isEarsError(asyncErr)).toBe(true);
    expect((asyncErr as EarsError).code).toBe('ASYNC_CALLBACK_FORBIDDEN');
    expect(engine.get('Thread-async')).toBeNull();
  });

  it('does not advance lastCommit on read-only or aborted units and advances by 1 per committing unit', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    const started = engine.admin.stats().commitSeq;

    // Pure read-only units must not commit.
    engine.transact(() => {
      expect(engine.get('Thread-missing')).toBeNull();
    });
    engine.transact(() => {});
    expect(engine.admin.stats().commitSeq).toBe(started);

    // Aborted writing unit must not advance commitSeq.
    expect(() =>
      engine.transact(() => {
        engine.create('Thread', { topic: 'aborted' }, 'Thread-aborted');
        throw new Error('abort');
      }),
    ).toThrow('abort');
    expect(engine.admin.stats().commitSeq).toBe(started);

    // Two nested sub-units inside one outer unit commit once.
    engine.transact(() => {
      engine.transact(() => {
        engine.create('Thread', { topic: 'first' }, 'Thread-1');
      });
      engine.transact(() => {
        engine.create('Thread', { topic: 'second' }, 'Thread-2');
      });
    });
    expect(engine.admin.stats().commitSeq).toBe(started + 1);
  });

  it('reads rows, destroys entities, validates relation endpoints immediately on link, and finds matching relations', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    engine.transact(() => {
      engine.create('Thread', { topic: 'root' }, 'Thread-a');
    });

    // JOIN_AHEAD scenario: linking to a thread not yet created fails immediately where written,
    // aborting its nested handler alone while the outer unit continues and creates the target.
    engine.transact(() => {
      let linkErr: unknown;
      try {
        engine.transact(() => {
          engine.link('Thread-a', 'parent_of', 'Thread-b');
        });
      } catch (err) {
        linkErr = err;
      }
      expect(isEarsError(linkErr)).toBe(true);
      expect((linkErr as EarsError).code).toBe('ENTITY_NOT_FOUND');

      engine.transact(() => {
        engine.create('Thread', { topic: 'created-after' }, 'Thread-b');
      });
    });

    const joined = (from: string, to: string): boolean =>
      engine.getEdges(from, { relKind: 'parent_of', dir: 'out' }).some((edge) => edge.targetId === to);

    expect(joined('Thread-a', 'Thread-b')).toBe(false);
    expect(engine.get('Thread-b')?.fields['topic']).toBe('created-after');

    // Once both endpoints exist, link succeeds and getEdges sees it with RYOW.
    engine.transact(() => {
      engine.link('Thread-a', 'parent_of', 'Thread-b');
      expect(joined('Thread-a', 'Thread-b')).toBe(true);
    });
    expect(joined('Thread-a', 'Thread-b')).toBe(true);

    // Destroying an entity removes the row and its incident edges.
    engine.transact(() => {
      engine.destroy('Thread-b');
    });
    expect(engine.get('Thread-b')).toBeNull();
    expect(joined('Thread-a', 'Thread-b')).toBe(false);
  });

  it('reports per-type entity counts (catalog) and delivers live watch updates after commit while callers read immediately', () => {
    const clock = makeFakeClock();
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database, clock });

    const seen: number[] = [];
    const watch = engine.query.of('Thread').watchCount((count) => {
      seen.push(count);
    });
    expect(seen).toEqual([0]);

    // Caller reads committed row immediately after transact returns, before watch delivery.
    engine.transact(() => {
      engine.create('Thread', { topic: 'watched' }, 'Thread-a');
    });
    expect(engine.get('Thread-a')?.fields['topic']).toBe('watched');
    expect(engine.admin.stats().typeCounts['Thread']).toBe(1);
    expect(seen).toEqual([0]);

    // Watch settles asynchronously after commit.
    let settled = false;
    engine.watches.onSettled(() => {
      settled = true;
    });
    clock.advance(50);
    expect(settled).toBe(true);
    expect(seen).toEqual([0, 1]);

    // Catalog counts reflect destroys.
    engine.destroy('Thread-a');
    expect(engine.admin.stats().typeCounts['Thread'] ?? 0).toBe(0);
    watch.stop();
  });

  it('supports merging upsert(type, { id, ...fields }) leaving omitted and undefined fields intact', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    // Creates when absent, merges when present (preserving fields not passed AND fields passed as undefined),
    // and participates in nested savepoint rollback.
    engine.transact(() => {
      engine.upsert('Thread', { id: 'Thread-a', topic: 'v1', summary: 'initial summary' });
      expect(engine.get('Thread-a')?.fields).toEqual({ topic: 'v1', summary: 'initial summary' });

      // Updating only `topic` keeps `summary` intact; passing `summary: undefined` also leaves it alone.
      engine.upsert('Thread', { id: 'Thread-a', topic: 'v2', summary: undefined });
      expect(engine.get('Thread-a')?.fields).toEqual({ topic: 'v2', summary: 'initial summary' });

      // Omitting `topic` keeps `topic` intact while updating `summary`.
      engine.upsert('Thread', { id: 'Thread-a', summary: 'updated summary' });
      expect(engine.get('Thread-a')?.fields).toEqual({ topic: 'v2', summary: 'updated summary' });

      expect(() =>
        engine.transact(() => {
          engine.upsert('Thread', { id: 'Thread-a', topic: 'rolled-back' });
          expect(engine.get('Thread-a')?.fields['topic']).toBe('rolled-back');
          throw new Error('rollback upsert');
        }),
      ).toThrow('rollback upsert');

      expect(engine.get('Thread-a')?.fields).toEqual({ topic: 'v2', summary: 'updated summary' });
    });

    expect(engine.get('Thread-a')?.fields).toEqual({ topic: 'v2', summary: 'updated summary' });

    // Batch upsert alongside create does not shift BatchSlot indices.
    engine.batch((b) => {
      b.upsert('Thread', { id: 'Thread-a', topic: 'v3' });
      const slot = b.create('Note', { title: 'Slot target' }, 'Note-slot');
      b.patch(slot, { body: 'patched via slot' });
    });
    expect(engine.get('Thread-a')?.fields).toEqual({ topic: 'v3', summary: 'updated summary' });
    expect(engine.get('Note-slot')?.fields).toEqual({ title: 'Slot target', body: 'patched via slot' });
  });

  it(
    'supports engine.watch(read, heard) delivering (value, commit) and per-watch caughtUp({ soon }) Promise',
    async () => {
      const clock = makeFakeClock();
      const handle = temps.open({ schema: apackContractSchema });
      const engine = createEarsEngine({ database: handle.database, clock });

      const watchFn = requireMethod<ClosureWatchEngine['watch']>(
        engine,
        'watch',
        'apack-state and apack-host views subscribe via engine.watch(read, heard) with (value, commit) and per-watch caughtUp({ soon })',
      );

      const seen: Array<{ readonly count: number; readonly commit: number }> = [];
      const watching = watchFn(
        () => engine.query.of('Thread').count(),
        (count: number, commit: number) => {
          seen.push({ count, commit });
        },
      );

      const caughtUp = requireMethod<ClosureWatchHandle['caughtUp']>(
        watching,
        'caughtUp',
        'apack-state and apack-host view subscriptions wait on per-watch caughtUp({ soon }) before releasing a step output',
      );

      const initial = caughtUp({ soon: true });
      clock.advance(10);
      await initial;
      expect(seen.at(-1)?.count).toBe(0);

      engine.create('Thread', { topic: 'first' }, 'Thread-1');
      const expectedCommit = engine.admin.stats().commitSeq;

      const waiting = caughtUp({ soon: true });
      clock.advance(10);
      await waiting;

      expect(seen.at(-1)).toEqual({ count: 1, commit: expectedCommit });
      watching.stop();
    },
  );

  it(
    'does not acquire the writer lock on a writable handle when a unit performs zero writes (lazy writer acquisition)',
    async () => {
      const dir = makeTempDir('elmdb-contract-lazy-writer-');
      const engine = openEngine({ path: dir, schema: apackContractSchema, crossProcessWake: false });
      openedEngines.push(engine);
      engine.create('Thread', { topic: 'existing' }, 'Thread-a');

      // While another process holds the writer lock for 600 ms, a zero-write transact() on this
      // writable handle must complete immediately without blocking on the writer lock.
      let topic: unknown;
      let waitedMs = 0;
      await withChildHoldingWriterLock(dir, 600, () => {
        const started = performance.now();
        topic = engine.transact(() => engine.get('Thread-a')?.fields['topic']);
        waitedMs = performance.now() - started;
      });

      expect(topic).toBe('existing');
      expect(waitedMs).toBeLessThan(200);
    },
  );

  it('supports additive admin.declare(partial) preserving omitted types and refusing incompatible re-declarations (api-decisions.md §1)', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    engine.create('Note', { title: 'Keep me' }, 'Note-1');
    const packWidgetSchema: Schema = {
      types: {
        PackWidget: {
          fields: { label: { type: 'string' }, tag: { type: 'string', optional: true, nullable: true } },
          indexes: { by_label: { kind: 'value', fields: ['label'] } },
        },
      },
      relations: {},
    };
    const firstDeclare = engine.admin.declare(packWidgetSchema);
    expect(firstDeclare.addedIndexes).toContain('by_label');

    // Identical re-declaration is a true idempotent zero-write no-op (no commitSeq or epoch bump).
    const seqBeforeNoop = engine.lastCommit();
    const noopDeclare = engine.admin.declare(packWidgetSchema);
    expect(noopDeclare.epoch).toBe(firstDeclare.epoch);
    expect(engine.lastCommit()).toBe(seqBeforeNoop);

    // Omitted types remain active and readable, and newly declared index is queryable.
    expect(Object.keys(engine.admin.getSchema().types ?? {})).toEqual(expect.arrayContaining(['Note', 'PackWidget']));
    expect(engine.get('Note-1')?.fields['title']).toBe('Keep me');
    engine.create('PackWidget', { label: 'alpha', tag: 'v1' }, 'PW-1');
    expect(engine.query.of('PackWidget').where({ op: 'eq', field: 'label', value: 'alpha' }).ids()).toEqual(['PW-1']);

    // Incompatible re-declaration is refused atomically with INVALID_SCHEMA (valid sibling type not added!).
    let schemaErr: unknown;
    try {
      engine.admin.declare({
        types: {
          ValidSiblingShouldRollback: { fields: { x: { type: 'string' } } },
          PackWidget: { fields: { label: { type: 'integer' } } },
        },
        relations: {},
      });
    } catch (err) {
      schemaErr = err;
    }
    expect(isEarsError(schemaErr)).toBe(true);
    expect((schemaErr as EarsError).code).toBe('INVALID_SCHEMA');
    expect(engine.admin.getSchema().types?.['ValidSiblingShouldRollback']).toBeUndefined();
  });

  it('exposes transactWithReceipt returning { value, seq, readSeq, durable } with null seq on zero-write units (api-decisions.md §2)', async () => {
    const handle = temps.open({ schema: apackContractSchema});
    const engine = createEarsEngine({ database: handle.database });

    // Destructured transact / transactWithReceipt work without `this` binding.
    const { transact, transactWithReceipt } = engine;
    expect(transact(() => 7)).toBe(7);

    // Sync initial schema commit so baseline readSeq is durable.
    await engine.admin.syncAsync();
    const baseSeq = engine.lastCommit();

    // Zero-write outer unit: seq === null, readSeq === baseSeq, durable === true once baseSeq is durable.
    const roReceipt = transactWithReceipt(() => engine.get('Note-missing'));
    expect(roReceipt).toEqual({ value: null, seq: null, readSeq: baseSeq, durable: true });

    // Outer unit whose only write happened in a rolled-back nested savepoint: seq === null, readSeq === baseSeq, durable === true.
    const rolledOnly = transactWithReceipt(() => {
      try {
        transactWithReceipt(() => {
          engine.create('Note', { title: 'Gone' }, 'Note-rolled');
          throw new Error('rollback inner');
        });
      } catch {
        // swallowed
      }
      return 'clean';
    });
    expect(rolledOnly).toEqual({ value: 'clean', seq: null, readSeq: baseSeq, durable: true });
    expect(engine.get('Note-rolled')).toBeNull();

    // Grouped durability returns durable: false immediately (JS thread never blocks on sync).
    const unsynced = transactWithReceipt(() => {
      engine.create('Note', { title: 'Grouped' }, 'Note-g1');
      return 'grouped';
    });
    expect(unsynced.value).toBe('grouped');
    expect(typeof unsynced.seq).toBe('number');
    expect(unsynced.readSeq).toBe(baseSeq);
    expect(unsynced.durable).toBe(false);

    // A zero-write unit reading an unsynced grouped commit reports readSeq === unsynced.seq and durable: false!
    const roUnsynced = transactWithReceipt(() => engine.get('Note-g1'));
    expect(roUnsynced.seq).toBeNull();
    expect(roUnsynced.readSeq).toBe(unsynced.seq);
    expect(roUnsynced.durable).toBe(false);

    // Nested transactWithReceipt returns seq: null, outer readSeq, durable: false (uncommitted).
    const outer = transactWithReceipt(() => {
      const inner = transactWithReceipt(() => {
        engine.create('Note', { title: 'Inner' }, 'Note-inner');
        return 'in';
      });
      expect(inner).toEqual({ value: 'in', seq: null, readSeq: unsynced.seq, durable: false });
      engine.create('Note', { title: 'Outer' }, 'Note-d1');
      return 'ok';
    });
    expect(outer.value).toBe('ok');
    expect(typeof outer.seq).toBe('number');
    expect(outer.readSeq).toBe(unsynced.seq);
    expect(outer.durable).toBe(false);

    // After async sync seals commits, a subsequent zero-write read reports durable: true.
    await engine.admin.syncAsync();
    const roSynced = transactWithReceipt(() => engine.get('Note-d1'));
    expect(roSynced.seq).toBeNull();
    expect(roSynced.readSeq).toBe(outer.seq);
    expect(roSynced.durable).toBe(true);

    // Unsafe durability never lies durable: true on a writing or post-write zero-write unit.
    const unsafeHandle = temps.open({ schema: apackContractSchema});
    const unsafeEngine = createEarsEngine({ database: unsafeHandle.database });
    const unsafeReceipt = unsafeEngine.transactWithReceipt(() => {
      unsafeEngine.create('Note', { title: 'Unsafe' }, 'Note-u1');
      return 1;
    });
    expect(typeof unsafeReceipt.seq).toBe('number');
    expect(unsafeReceipt.durable).toBe(false);
    const unsafeRo = unsafeEngine.transactWithReceipt(() => unsafeEngine.get('Note-u1'));
    expect(unsafeRo.seq).toBeNull();
    expect(unsafeRo.readSeq).toBe(unsafeReceipt.seq);
    expect(unsafeRo.durable).toBe(false);
  });

  it('removes provisional pendingCommitSeq from engine, database, and TypedEars in favor of transactWithReceipt (api-decisions.md §2, §11)', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });
    const typed = defineEars(() => engine);
    expect('pendingCommitSeq' in engine).toBe(false);
    expect('pendingCommitSeq' in handle.database).toBe(false);
    expect('pendingCommitSeq' in typed).toBe(false);
  });

  it('omits provisional commitSeq from beforeCommit CommitDelta (api-decisions.md §12)', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });
    let sawCommitSeqProp = false;
    const unsub = engine.beforeCommit(['Note'], (delta) => {
      sawCommitSeqProp = 'commitSeq' in delta;
    });
    try {
      engine.create('Note', { title: 'Hook' }, 'Note-hook-1');
    } finally {
      unsub();
    }
    expect(sawCommitSeqProp).toBe(false);
  });

  it(
    'supports symbolic thisCommit and readsFrom cursor targets on position and pass with non-leaking read-back, savepoints, resetCursor, and multi-round beforeCommit cascades (api-decisions.md §14)',
    () => {
      const handle = temps.open({ schema: apackContractSchema });
      const engine = createEarsEngine({ database: handle.database });
      const cursor = requireMethod<CursorAdmin['cursor']>(
        engine.admin,
        'cursor',
        'v3 exposes admin.cursor(name): CursorToken',
      );
      const advanceCursor = requireMethod<CursorAdmin['advanceCursor']>(
        engine.admin,
        'advanceCursor',
        'v3 supports symbolic thisCommit and readsFrom cursor targets on position and pass via CursorToken',
      );
      const resetCursor = requireMethod<CursorAdmin['resetCursor']>(
        engine.admin,
        'resetCursor',
        'v3 exposes resetCursor(name) clearing pending thisCommit state',
      );
      const changedSince = requireMethod<ChangeFeedAdmin['changedSince']>(
        engine.admin,
        'changedSince',
        'v3 exposes changedSince(types, position, limit) accepting concrete ChangedPosition',
      );
      const name = 'projection:test/symbolic';
      const receipt = engine.transactWithReceipt(() => {
        const tok = cursor(name);
        expect(tok.value).toBeUndefined();
        engine.create('Note', { title: 'Sym' }, 'Note-sym-1');
        advanceCursor(tok, { position: 'thisCommit', version: 1 });

        // Same-unit read-back after 'thisCommit' returns the symbolic sentinel (never a provisional integer)
        // and TypeScript refuses passing it directly into changedSince without narrowing !== 'thisCommit'.
        const pendingTok = cursor(name);
        expect(pendingTok.value).toEqual({ position: 'thisCommit', version: 1 });
        if (pendingTok.value && pendingTok.value.position !== 'thisCommit') {
          changedSince(['Note'], pendingTok.value.position, 10);
        }
        if (pendingTok.value) {
          const checkCompileError = (): void => {
            // @ts-expect-error symbolic 'thisCommit' position must be narrowed before calling changedSince
            changedSince(['Note'], pendingTok.value!.position, 10);
          };
          expect(typeof checkCompileError).toBe('function');
        }
      });
      expect(typeof receipt.seq).toBe('number');
      expect(cursor(name).value).toEqual({ position: { sequence: receipt.seq }, version: 1 });

      // Savepoint-scoped 'thisCommit' rollback + committed inner savepoint + resetCursor clearing 'thisCommit'.
      const receipt2 = engine.transactWithReceipt(() => {
        const outerTok = cursor(name);
        expect(() =>
          engine.transact(() => {
            advanceCursor(outerTok, { position: { sequence: 0 }, pass: 'thisCommit', version: 2 });
            expect(cursor(name).value).toEqual({ position: { sequence: 0 }, pass: 'thisCommit', version: 2 });
            throw new Error('rollback inner thisCommit');
          }),
        ).toThrow('rollback inner thisCommit');
        // Rollback clears pending 'thisCommit' read-back and restores prior value + outerTok validity.
        expect(cursor(name).value).toEqual({ position: { sequence: receipt.seq }, version: 1 });

        // Committed inner savepoint preserves 'thisCommit' for outer read-back and finalization.
        engine.transact(() => {
          advanceCursor(outerTok, { position: { sequence: 0 }, pass: 'thisCommit', version: 2 });
        });
        expect(cursor(name).value).toEqual({ position: { sequence: 0 }, pass: 'thisCommit', version: 2 });

        // resetCursor clears pending 'thisCommit' so commit does not resurrect the deleted cursor.
        const tempName = 'projection:test/temp-reset';
        const tempTok = cursor(tempName);
        advanceCursor(tempTok, { position: 'thisCommit', version: 1 });
        expect(cursor(tempName).value).toEqual({ position: 'thisCommit', version: 1 });
        resetCursor(tempName);
        expect(cursor(tempName).value).toBeUndefined();
      });
      expect(cursor(name).value).toEqual({ position: { sequence: 0 }, pass: receipt2.seq, version: 2 });
      expect(cursor('projection:test/temp-reset').value).toBeUndefined();

      // Multi-chunk full rebuild start places `pass: 'readsFrom'` and keeps `position: { sequence: 0 }`.
      const beforePass = engine.lastCommit();
      engine.transact(() => {
        const tok = cursor(name);
        expect(tok.value).toEqual({ position: { sequence: 0 }, pass: receipt2.seq, version: 2 });
        advanceCursor(tok, { position: { sequence: 0 }, pass: 'readsFrom', version: 3 });
      });
      expect(cursor(name).value).toEqual({ position: { sequence: 0 }, pass: beforePass, version: 3 });

      // Standalone single-op write invoking a multi-round beforeCommit cascade (txnDepth === 0, hookDepth === 1):
      // Round 1 advances to 'thisCommit' and triggers Round 2; Round 2 observes symbolic 'thisCommit' without crashing.
      const cascadeName = 'projection:test/before-commit-cascade';
      let rounds = 0;
      let sawSymbolicInRound2 = false;
      const unsub = engine.beforeCommit(['Note'], () => {
        rounds++;
        const tok = cursor(cascadeName);
        if (tok.value?.position === 'thisCommit') {
          sawSymbolicInRound2 = true;
          return;
        }
        advanceCursor(tok, { position: 'thisCommit', version: 1 });
        if (rounds === 1) {
          engine.create('Note', { title: 'Cascade round 2' }, 'Note-sym-cascade');
        }
      });
      try {
        engine.create('Note', { title: 'Standalone trigger' }, 'Note-sym-standalone');
      } finally {
        unsub();
      }
      const afterCascadeSeq = engine.lastCommit();
      expect(rounds).toBe(2);
      expect(sawSymbolicInRound2).toBe(true);
      expect(cursor(cascadeName).value).toEqual({ position: { sequence: afterCascadeSeq }, version: 1 });
    },
  );

  it(
    'exposes hardwood admin.durable(seq) and async admin.waitDurable(seq) status checks (api-decisions.md §2)',
    async () => {
      const handle = temps.open({ schema: apackContractSchema });
      const engine = createEarsEngine({ database: handle.database });

      const durable = requireMethod<DurabilityAdmin['durable']>(
        engine.admin,
        'durable',
        'apack-state output gate polls admin.durable(seq)',
      );
      const waitDurable = requireMethod<DurabilityAdmin['waitDurable']>(
        engine.admin,
        'waitDurable',
        'callers wait asynchronously for commit durability via admin.waitDurable(seq)',
      );

      engine.create('Note', { title: 'Check durable 1' }, 'Note-dur-1');
      const seq1 = engine.admin.stats().commitSeq;
      engine.create('Note', { title: 'Check durable 2' }, 'Note-dur-2');
      const seq2 = engine.admin.stats().commitSeq;
      expect(seq2).toBeGreaterThan(seq1);

      const settled = await waitDurable(seq1);
      expect(settled).toEqual({ state: 'durable', durableSeq: seq2 });
      expect(durable(seq1)).toBe('durable');
      expect(durable(seq2)).toBe('durable');

      // Also exercise the async DurabilityWorker coalescing path under grouped durability:
      const grouped = temps.open({ schema: apackContractSchema});
      const groupedEng = createEarsEngine({ database: grouped.database });
      groupedEng.create('Note', { title: 'Grouped 1' }, 'Note-grp-1');
      const gSeq1 = groupedEng.admin.stats().commitSeq;
      groupedEng.create('Note', { title: 'Grouped 2' }, 'Note-grp-2');
      const gSeq2 = groupedEng.admin.stats().commitSeq;
      expect(gSeq2).toBeGreaterThan(gSeq1);
      const groupedSettled = await groupedEng.admin.waitDurable(gSeq1);
      expect(groupedSettled).toEqual({ state: 'durable', durableSeq: gSeq2 });
      expect(groupedEng.admin.durable(gSeq2)).toBe('durable');
      expect(await groupedEng.admin.waitDurable(0)).toEqual({ state: 'durable', durableSeq: 0 });

      // Cross-epoch lost sequence returns `{ state: 'lost' }` with no `durableSeq` property:
      const reopenDir = makeTempDir('elmdb-contract-wait-durable-lost-');
      const dbEp1 = openDatabase({ path: reopenDir, schema: apackContractSchema });
      const engEp1 = createEarsEngine({ database: dbEp1 });
      engEp1.create('Note', { title: 'Ep1' }, 'Note-ep1');
      const ep1Seq = engEp1.admin.stats().commitSeq;
      dbEp1.close();
      const dbEp2 = openDatabase({ path: reopenDir, schema: apackContractSchema });
      openedDbs.push(dbEp2);
      const engEp2 = createEarsEngine({ database: dbEp2 });
      engEp2.create('Note', { title: 'Ep2' }, 'Note-ep2');
      const lostRes = await engEp2.admin.waitDurable(ep1Seq + 99);
      expect(lostRes).toEqual({ state: 'lost' });
      expect('durableSeq' in lostRes).toBe(false);
      // Old-epoch durable sequence stays in epoch 1 (does not leak epoch 2's head):
      expect(await engEp2.admin.waitDurable(ep1Seq)).toEqual({ state: 'durable', durableSeq: ep1Seq });
    },
  );

  it('refuses cross-type upsert ID collisions with TYPE_MISMATCH (api-decisions.md §3)', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    engine.upsert('Note', { id: 'Shared-1', title: 'Original note' });
    let errCaught: unknown;
    try {
      engine.upsert('Thread', { id: 'Shared-1', topic: 'Wrong type' });
    } catch (err) {
      errCaught = err;
    }
    expect(isEarsError(errCaught)).toBe(true);
    expect((errCaught as EarsError).code).toBe('TYPE_MISMATCH');
  });

  it('exposes single-field getField(id, field) without decoding sibling fields (api-decisions.md §6)', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    engine.create('Note', { title: 'Hello', body: 'World' }, 'Note-f1');
    expect(engine.getField('Note-f1', 'title')).toBe('Hello');
    expect(engine.getField('Note-f1', 'missing')).toBeUndefined();
    expect(engine.getField('Note-nonexistent', 'title')).toBeUndefined();

    // Preserves distinction between stored null and absent field (undefined), plus Date/Uint8Array/ref/RYOW.
    engine.admin.declare({
      types: {
        RichNote: {
          additionalFields: true,
          fields: {
            tag: { type: 'string', optional: true, nullable: true },
            when: { type: 'timestamp', optional: true },
            raw: { type: 'bytes', optional: true },
            ref: { type: 'ref', to: ['Note'], optional: true },
            big: { type: 'string', optional: true },
          },
        },
      },
      relations: {},
    });
    const ts = new Date(1_700_000_000_000);
    const bytes = new Uint8Array([1, 2, 3, 4]);
    const bigBlob = 'x'.repeat(5_000);
    engine.transact(() => {
      engine.create(
        'RichNote',
        { tag: null, when: ts, raw: bytes, ref: 'Note-f1', big: bigBlob, extraDyn: 99 },
        'Rich-1',
      );
      // RYOW inside active write unit.
      expect(engine.getField('Rich-1', 'tag')).toBeNull();
      expect(engine.getField('Rich-1', 'other')).toBeUndefined();
      expect(engine.getField('Rich-1', 'when')).toEqual(ts);
      expect(engine.getField('Rich-1', 'raw')).toEqual(bytes);
      expect(engine.getField('Rich-1', 'ref')).toBe('Note-f1');
      expect(engine.getField('Rich-1', 'big')).toBe(bigBlob);
      expect(engine.getField('Rich-1', 'extraDyn')).toBe(99);
    });
    expect(engine.getField('Rich-1', 'ref')).toBe('Note-f1');
    expect(engine.getField('Rich-1', 'big')).toBe(bigBlob);
  });

  it('filters edges by optional targetId in getEdges(id, { relKind, targetId }) (api-decisions.md §9)', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    engine.create('Collection', { name: 'A' }, 'Col-a');
    engine.create('Collection', { name: 'B' }, 'Col-b');
    engine.create('Collection', { name: 'C' }, 'Col-c');
    engine.link('Col-a', 'parent_of', 'Col-b');
    engine.link('Col-a', 'parent_of', 'Col-c');
    engine.link('Col-c', 'parent_of', 'Col-b');

    // Outgoing filter
    const filteredOut = engine.getEdges('Col-a', { relKind: 'parent_of', targetId: 'Col-b' });
    expect(filteredOut.map((e) => e.targetId)).toEqual(['Col-b']);
    expect(engine.getEdges('Col-a', { relKind: 'parent_of', targetId: 'Col-nonexistent' })).toEqual([]);

    // Incoming filter (`targetId` matches the far endpoint `sourceId` on `dir: 'in'`).
    const filteredIn = engine.getEdges('Col-b', { relKind: 'parent_of', dir: 'in', targetId: 'Col-a' });
    expect(filteredIn.map((e) => [e.sourceId, e.targetId])).toEqual([['Col-a', 'Col-b']]);
    expect(engine.getEdges('Col-b', { relKind: 'parent_of', dir: 'in', targetId: 'Col-b' })).toEqual([]);

    // Both directions + RYOW inside transact.
    engine.transact(() => {
      engine.link('Col-b', 'parent_of', 'Col-a');
      const both = engine.getEdges('Col-a', { dir: 'both', targetId: 'Col-b' });
      expect(both).toHaveLength(2);
      expect(both.map((e) => `${e.sourceId}->${e.targetId}`).sort()).toEqual(['Col-a->Col-b', 'Col-b->Col-a']);
    });
  });

  it('exposes O(1) engine.lastCommit() without allocating full DatabaseStats (api-decisions.md §11)', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    const seq0 = engine.lastCommit();
    let inUnitSeq = -1;
    engine.transact(() => {
      engine.create('Note', { title: 'Commit seq' }, 'Note-lc-1');
      // Must not leak provisional uncommitted sequence inside active unit.
      inUnitSeq = engine.lastCommit();
    });
    expect(inUnitSeq).toBe(seq0);
    expect(engine.lastCommit()).toBeGreaterThan(seq0);
    expect(engine.lastCommit()).toBe(engine.admin.stats().commitSeq);
  });

  it('exposes engine.watches.settledAsync() returning a Promise (api-decisions.md §13)', async () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engine = createEarsEngine({ database: handle.database });

    await engine.watches.settledAsync();
    expect(engine.watches.settled()).toBe(true);

    // Proves settledAsync() actually waits when a watch is dirty (settled() === false) and supports concurrent waiters.
    const counts: number[] = [];
    const watch = engine.query.of('Note').watchCount((c) => counts.push(c), { minGapMs: 0 });
    engine.create('Note', { title: 'Watch async' }, 'Note-wa-1');
    expect(engine.watches.settled()).toBe(false);
    await Promise.all([engine.watches.settledAsync(), engine.watches.settledAsync()]);
    expect(engine.watches.settled()).toBe(true);
    expect(counts.at(-1)).toBe(1);

    // Calling settledAsync() inside transact() defers until after the outer unit commits and watches drain.
    let inTxnPromise!: Promise<void>;
    engine.transact(() => {
      engine.create('Note', { title: 'Watch in txn' }, 'Note-wa-2');
      inTxnPromise = engine.watches.settledAsync();
    });
    await inTxnPromise;
    expect(counts.at(-1)).toBe(2);
    watch.stop();
  });

  it('Stage E (H1): exposes per-engine admin.stopWatches() with synchronous mid-flush and mid-heard settlement', async () => {
    const handle = temps.open({ schema: apackContractSchema });
    const engineA = createEarsEngine({ database: handle.database });
    const engineB = createEarsEngine({ database: handle.database });
    const typedA = defineEars(() => engineA);

    expect(typeof engineA.admin.stopWatches).toBe('function');
    expect(typeof typedA.admin().stopWatches).toBe('function');

    // 1. Per-engine isolation: engineA.admin.stopWatches() stops engineA's watches without touching engineB's watches!
    const countsB: number[] = [];
    const wb = engineB.query.of('Note').watchCount((c) => countsB.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
    expect(countsB).toEqual([0]);

    let midPumpSettled = false;
    let onSettledPreFiredSync = false;
    let onSettledPostFiredSync = false;
    let pendingSettledAsync!: Promise<void>;
    let postStopSettledAsync!: Promise<void>;
    const countsA: number[] = [];
    let didStopMidPump = false;
    engineA.query.of('Note').watchCount(
      (c) => {
        countsA.push(c);
        if (c === 1 && !didStopMidPump) {
          didStopMidPump = true;
          // Mutate inside query watch callback so `#rescheduleAfterPump` becomes `true` while `#pumping === true`.
          engineA.create('Note', { title: 'Mid-pump write' }, 'Note-mid-pump');
          let preFired = false;
          engineA.watches.onSettled(() => {
            preFired = true;
          });
          pendingSettledAsync = engineA.watches.settledAsync();
          engineA.admin.stopWatches();
          onSettledPreFiredSync = preFired;
          midPumpSettled = engineA.watches.settled();
          engineA.watches.onSettled(() => {
            onSettledPostFiredSync = true;
          });
          postStopSettledAsync = engineA.watches.settledAsync();
        }
      },
      { minGapMs: 0, adaptiveMultiplier: 0 },
    );
    expect(countsA).toEqual([0]);

    engineA.create('Note', { title: 'Trigger mid-pump' }, 'Note-trig-1');
    engineA.watches.flushSync();
    expect(didStopMidPump).toBe(true);
    expect(midPumpSettled).toBe(true);
    expect(onSettledPreFiredSync).toBe(true);
    expect(onSettledPostFiredSync).toBe(true);
    await Promise.all([pendingSettledAsync, postStopSettledAsync]);

    // Sibling engineB's watch stays alive and receives both writes + subsequent writes!
    engineB.watches.flushSync();
    expect(countsB.at(-1)).toBe(2);
    engineB.create('Note', { title: 'Only B sees this' }, 'Note-only-b');
    engineB.watches.flushSync();
    expect(countsB.at(-1)).toBe(3);
    expect(countsA).toEqual([0, 1]);
    wb.stop();

    // 2. Closure watch `heard()` calling `admin.stopWatches()` resolves `caughtUp()` waiters synchronously,
    //    whereas mutating + calling `w.caughtUp()` without stopping waits for the rescheduled run!
    let heardRuns = 0;
    let nextRunWaiter!: Promise<void>;
    let nextRunResolvedDuringRun1 = false;
    const cw1 = engineA.watch(
      () => engineA.query.of('Note').count(),
      (count) => {
        heardRuns++;
        if (heardRuns === 1) {
          expect(count).toBe(3);
          engineA.create('Note', { title: 'From heard 1' }, 'Note-heard-1');
          nextRunWaiter = cw1.caughtUp().then(() => {
            if (heardRuns === 1) {
              nextRunResolvedDuringRun1 = true;
            }
          });
        }
      },
    );
    await cw1.caughtUp();
    await nextRunWaiter;
    expect(heardRuns).toBe(2);
    expect(nextRunResolvedDuringRun1).toBe(false);
    cw1.stop();

    // Now test synchronous `caughtUp()` resolution when `admin.stopWatches()` is called inside `heard()`:
    let stopSyncCheckDone = false;
    let caughtUpSettledBeforeMicrotask = false;
    let preRunWaiter!: Promise<void>;
    let armStopInHeard = false;
    const cw2 = engineA.watch(
      () => engineA.query.of('Note').count(),
      () => {
        if (armStopInHeard) {
          let resolved = false;
          void preRunWaiter.then(() => {
            resolved = true;
          });
          engineA.admin.stopWatches();
          // Promise resolve() happened synchronously inside stopWatches(), so 1 microtask tick observes `resolved === true`
          // even if we blocked further callbacks; verify `settled()` is already true synchronously!
          expect(engineA.watches.settled()).toBe(true);
          void Promise.resolve().then(() => {
            caughtUpSettledBeforeMicrotask = resolved;
            stopSyncCheckDone = true;
          });
        }
      },
    );
    await cw2.caughtUp();
    armStopInHeard = true;
    engineA.create('Note', { title: 'Trigger stop in heard' }, 'Note-heard-stop');
    preRunWaiter = cw2.caughtUp();
    await preRunWaiter;
    await Promise.resolve();
    expect(stopSyncCheckDone).toBe(true);
    expect(caughtUpSettledBeforeMicrotask).toBe(true);

    // Can register fresh watches afterward while DB remains open:
    const postCounts: number[] = [];
    const postWatch = engineA.query.of('Note').watchCount((c) => postCounts.push(c), { minGapMs: 0 });
    expect(postCounts).toEqual([5]);

    // HIGH-2 regression: calling `settledAsync()` / `onSettled()` and `admin.stopWatches()` inside a
    // mutating `engine.transact()` must never deadlock or fire `onSettled` prematurely mid-unit!
    let settledBeforeStop!: Promise<void>;
    let settledAfterStop!: Promise<void>;
    let onSettledPreEvents = 0;
    let onSettledPostEvents = 0;
    engineA.transact(() => {
      engineA.create('Note', { title: 'Mutate before stopWatches in txn' }, 'Note-in-txn-stop');
      settledBeforeStop = engineA.watches.settledAsync();
      engineA.watches.onSettled(() => {
        onSettledPreEvents++;
      });
      engineA.admin.stopWatches();
      // Still inside active `transact()` — neither `onSettled` should fire before the unit exits!
      expect(onSettledPreEvents).toBe(0);
      engineA.watches.onSettled(() => {
        onSettledPostEvents++;
      });
      expect(onSettledPostEvents).toBe(0);
      settledAfterStop = engineA.watches.settledAsync();
    });
    expect(onSettledPreEvents).toBe(1);
    expect(onSettledPostEvents).toBe(1);
    await Promise.race([
      Promise.all([settledBeforeStop, settledAfterStop]),
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error('settledAsync deadlocked')), 250)),
    ]);

    // HIGH-2b regression: foreign `rawDb.transact(...)` and sibling `engineB.transact(...)` units
    // (including nested `engineA.transact` and single-watch `w.stop()`) must also settle without deadlocking!
    engineA.query.of('Note').watchCount(() => {}, { minGapMs: 0 });
    let foreignSettled!: Promise<void>;
    let foreignOnSettledEvents = 0;
    handle.database.transact(() => {
      engineA.create('Note', { title: 'Foreign unit write' }, 'Note-foreign-stop');
      foreignSettled = engineA.watches.settledAsync();
      engineA.watches.onSettled(() => {
        foreignOnSettledEvents++;
      });
      engineA.admin.stopWatches();
      expect(foreignOnSettledEvents).toBe(0);
    });
    await Promise.race([
      foreignSettled,
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error('foreign rawDb.transact settledAsync deadlocked')), 250)),
    ]);
    expect(foreignOnSettledEvents).toBe(1);

    const singleInSibling = engineA.query.of('Note').watchCount(() => {}, { minGapMs: 50 });
    let siblingSettled!: Promise<void>;
    engineB.transact(() => {
      engineA.transact(() => {
        engineA.create('Note', { title: 'Sibling unit write' }, 'Note-sibling-stop');
      });
      siblingSettled = engineA.watches.settledAsync();
      singleInSibling.stop();
    });
    await Promise.race([
      siblingSettled,
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error('sibling engineB.transact settledAsync deadlocked')), 250)),
    ]);
    postWatch.stop();
  });

  it('Stage E (M3): tracks per-engine cursor units across multi-engine beforeCommit and raw database.transact() wrappers', () => {
    const handle = temps.open({ schema: apackContractSchema });
    const rawDb = handle.database;
    const engineA = createEarsEngine({ database: rawDb });
    const engineB = createEarsEngine({ database: rawDb });

    // 1. Multi-round cross-engine beforeCommit: engineA writes while engineB's beforeCommit hook advances
    //    to `'thisCommit'` AND emits a derived write triggering Round 2; Round 2 MUST observe symbolic `'thisCommit'`!
    let hookRounds = 0;
    let round2SawSymbolic = false;
    const unsubB = engineB.beforeCommit(['Note'], () => {
      hookRounds++;
      const tok = engineB.admin.cursor('proj:multi-engine-hook');
      if (tok.value?.position === 'thisCommit') {
        round2SawSymbolic = true;
        return;
      }
      engineB.admin.advanceCursor(tok, { position: 'thisCommit', pass: 'thisCommit', version: 1 });
      return (b) => {
        b.create('Note', { title: 'Cross-engine derived round 2' }, 'Note-m3-derived');
      };
    });
    try {
      engineA.create('Note', { title: 'Cross-engine trigger' }, 'Note-m3-1');
    } finally {
      unsubB();
    }
    expect(hookRounds).toBe(2);
    expect(round2SawSymbolic).toBe(true);
    const seq1 = engineB.lastCommit();
    expect(engineB.admin.cursor('proj:multi-engine-hook').value).toEqual({
      position: { sequence: seq1 },
      pass: seq1,
      version: 1,
    });

    // 2. Raw `rawDb.transact(...)` wrapping `engineA.transact(...)`: symbolic `'thisCommit'` MUST remain
    //    symbolic across both `engineA` and `engineB` until the outer `rawDb.transact` commits (never leaking
    //    provisional sequence integers), and MUST vanish cleanly if the outer `rawDb.transact` aborts!
    expect(() => {
      rawDb.transact(() => {
        engineA.transact(() => {
          const tok = engineA.admin.cursor('proj:raw-rolled-back');
          engineA.admin.advanceCursor(tok, { position: 'thisCommit', version: 1 });
        });
        expect(engineA.admin.cursor('proj:raw-rolled-back').value).toEqual({
          position: 'thisCommit',
          version: 1,
        });
        expect(engineB.admin.cursor('proj:raw-rolled-back').value).toEqual({
          position: 'thisCommit',
          version: 1,
        });
        throw new Error('rollback-outer-raw');
      });
    }).toThrow('rollback-outer-raw');
    expect(engineA.admin.cursor('proj:raw-rolled-back').value).toBeUndefined();

    rawDb.transact(() => {
      engineA.create('Note', { title: 'Inside rawDb.transact' }, 'Note-m3-2');
      engineA.transact(() => {
        const tok = engineA.admin.cursor('proj:raw-wrapped');
        engineA.admin.advanceCursor(tok, { position: 'thisCommit', version: 2 });
        expect(engineA.admin.cursor('proj:raw-wrapped').value).toEqual({
          position: 'thisCommit',
          version: 2,
        });
      });
      // Still inside uncommitted `rawDb.transact`: must STILL read `'thisCommit'`!
      expect(engineA.admin.cursor('proj:raw-wrapped').value).toEqual({
        position: 'thisCommit',
        version: 2,
      });
    });
    const seq2 = engineA.lastCommit();
    expect(engineA.admin.cursor('proj:raw-wrapped').value).toEqual({
      position: { sequence: seq2 },
      version: 2,
    });
  });
});
