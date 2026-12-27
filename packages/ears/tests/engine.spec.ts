import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import {
  BatchSlot,
  EarsError,
  createEarsEngine,
  defineEars,
  encodeBatch,
  isEarsError,
  type EarsOperation,
  type EarsOperationObserver,
  type EarsOperationResult,
  type Schema,
} from '../src/index.ts';
import { hasKnownErrorCode, toEarsError } from '../src/errors.ts';
import {
  DATABASE_FORMAT,
  createTemporaryDatabases,
  loadDump,
  openDatabase,
  openDatabaseAsync,
  openEngine,
  openEngineAsync,
} from '../src/database/index.ts';

const baseSchema: Schema = {
  types: {
    User: {
      fields: {
        name: { type: 'string' },
        email: { type: 'string', optional: true },
        role: { type: 'string', optional: true },
      },
      indexes: {
        byEmail: { kind: 'value', fields: ['email'], unique: true },
      },
    },
    Task: {
      fields: {
        title: { type: 'string' },
        done: { type: 'boolean' },
        priority: { type: 'integer', optional: true },
        assignee: { type: 'ref', to: ['User'], onDelete: 'setNull', optional: true, nullable: true },
      },
      indexes: {
        byDone: { kind: 'value', fields: ['done'] },
      },
    },
  },
  relations: {
    blocks: {
      cardinality: 'manyToMany',
      endpoints: [{ source: 'Task', target: 'Task' }],
      acyclic: true,
      weighted: true,
    },
  },
};

const temps = createTemporaryDatabases();
const extraDirs: string[] = [];

afterEach(() => {
  temps.disposeAll();
  for (const dir of extraDirs.splice(0)) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe('@elmdb/ears engine, batches, hooks, schema evolution & durability', () => {
  it.each(['dispose', 'disposeAll'])('retains live temporary databases when %s is refused', method => {
    const handle = temps.open({ schema: baseSchema });
    const dispose = method === 'dispose' ? handle.dispose : temps.disposeAll;
    expect(() => handle.database.read(dispose)).toThrowError(expect.objectContaining({ code: 'READ_ONLY' }));
    expect(fs.existsSync(handle.path)).toBe(true);
    expect(handle.database.nextCounter('live')).toBe(1);
    dispose();
    expect(fs.existsSync(handle.path)).toBe(false);
    handle.dispose();
  });

  it('supports CRUD, intra-batch BatchSlot refs, edges, and rejects async batch callbacks', () => {
    expect(DATABASE_FORMAT).toBe('elmdb/3');
    const handle = temps.open({ schema: baseSchema });
    const engine = createEarsEngine({ database: handle.database });

    expect(engine.admin.readOnly).toBe(false);
    expect(engine.admin.openReport.restored).toBeUndefined();

    const res = engine.batch((b) => {
      const u = b.create('User', { name: 'Ada', email: 'ada@example.com' }, 'u-ada');
      expect(u).toBeInstanceOf(BatchSlot);
      const t1 = b.create('Task', { title: 'Design v2', done: false, priority: 1, assignee: 'u-ada' }, 't-1');
      const t2 = b.create('Task', { title: 'Ship v2', done: false, priority: 2, assignee: 'u-ada' }, 't-2');
      b.link(t1, 'blocks', t2, { weight: 3.5, info: { reason: 'milestone' } });
      expect(b.length).toBe(4);
    });
    expect(res.createdIds).toEqual(['u-ada', 't-1', 't-2']);

    const t1Row = engine.get('t-1');
    expect(t1Row).toEqual({
      id: 't-1',
      typeName: 'Task',
      trashed: false,
      fields: { title: 'Design v2', done: false, priority: 1, assignee: 'u-ada' },
    });

    const outEdges = engine.getEdges('t-1', { relKind: 'blocks', dir: 'out' });
    expect(outEdges).toHaveLength(1);
    expect(outEdges[0]?.targetId).toBe('t-2');
    expect(outEdges[0]?.weight).toBe(3.5);

    engine.patch('t-1', { done: true });
    expect(engine.get('t-1')?.fields['done']).toBe(true);

    engine.unset('t-1', ['priority']);
    expect(engine.get('t-1')?.fields['priority']).toBeUndefined();

    engine.trash('t-2');
    expect(engine.get('t-2')?.trashed).toBe(true);
    // stats() counts a trashed entity, and count() only when asked to.
    expect(engine.admin.stats().typeCounts['Task']).toBe(2);
    expect(engine.query.of('Task', { includeTrashed: true }).count()).toBe(2);
    expect(engine.query.of('Task').count()).toBe(1);
    engine.restore('t-2');
    expect(engine.get('t-2')?.trashed).toBe(false);

    // Referential integrity onDelete: setNull clears assignee when u-ada is destroyed!
    engine.destroy('u-ada');
    expect(engine.get('u-ada')).toBeNull();
    expect(engine.get('t-1')?.fields['assignee']).toBeNull();

    // Unlink works cleanly
    engine.unlink('t-1', 'blocks', 't-2');
    expect(engine.getEdges('t-1', { dir: 'out' })).toEqual([]);

    // Async batch callbacks fail synchronously with ASYNC_CALLBACK_FORBIDDEN
    let asyncErr: unknown;
    try {
      encodeBatch((async () => {}) as unknown as () => void);
    } catch (err) {
      asyncErr = err;
    }
    expect(isEarsError(asyncErr)).toBe(true);
    expect((asyncErr as EarsError).code).toBe('ASYNC_CALLBACK_FORBIDDEN');
  });

  it('enforces synchronous beforeCommit hooks inside native savepoints (abort + derived cascade)', () => {
    const handle = temps.open({
      schema: {
        types: {
          Note: { fields: { title: { type: 'string' }, slug: { type: 'string', optional: true } } },
          Audit: { fields: { target: { type: 'string' }, kind: { type: 'string' } } },
        },
        relations: {},
      },
    });
    const engine = createEarsEngine({ database: handle.database });

    const seenOps: string[] = [];
    const unsub = engine.beforeCommit(['Note'], (delta) => {
      for (const ev of delta.entities) {
        seenOps.push(`${ev.op}:${ev.id}`);
        if (ev.id === 'n-bad') {
          throw new Error('forbidden note id');
        }
      }
      if (delta.entities.some((e) => e.op === 'create')) {
        return (b) => {
          for (const ev of delta.entities) {
            if (ev.op === 'create') {
              b.create('Audit', { target: ev.id, kind: 'created' }, `aud-${ev.id}`);
            }
          }
        };
      }
      return undefined;
    });

    engine.create('Note', { title: 'Hello' }, 'n-1');
    expect(engine.get('aud-n-1')?.fields).toEqual({ target: 'n-1', kind: 'created' });
    expect(seenOps).toEqual(['create:n-1']);

    // Throwing in beforeCommit rolls back the entire batch atomically!
    let abortErr: unknown;
    try {
      engine.batch((b) => {
        b.create('Note', { title: 'Good neighbor' }, 'n-neighbor');
        b.create('Note', { title: 'Bad' }, 'n-bad');
      });
    } catch (err) {
      abortErr = err;
    }
    expect(isEarsError(abortErr)).toBe(true);
    expect((abortErr as EarsError).code).toBe('HOOK_ABORTED');
    expect(engine.get('n-neighbor')).toBeNull();
    expect(engine.get('n-bad')).toBeNull();

    // Unsubscribing is idempotent and stops invoking the hook.
    unsub();
    unsub();
    engine.create('Note', { title: 'Allowed now' }, 'n-bad');
    expect(engine.get('n-bad')).not.toBeNull();

    // P1-12: Async beforeCommit callbacks and invalid return types are rejected explicitly
    const unsubAsync = engine.beforeCommit(['Note'], (async () => {}) as unknown as () => void);
    let asyncHookErr: unknown;
    try {
      engine.create('Note', { title: 'Triggers async hook' }, 'n-async');
    } catch (err) {
      asyncHookErr = err;
    }
    expect(isEarsError(asyncHookErr)).toBe(true);
    expect((asyncHookErr as EarsError).code).toBe('ASYNC_CALLBACK_FORBIDDEN');
    expect((asyncHookErr as EarsError).message).toContain('synchronous');
    unsubAsync();
  });

  it('handles O(1) schema renames, archive/purge, backup, dump/load, and async openers', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-v2-admin-'));
    const bakDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-v2-bak-'));
    const dumpFile = path.join(os.tmpdir(), `ears-v2-dump-${Date.now()}-${Math.random().toString(16).slice(2)}.json`);
    const loadedDir = path.join(os.tmpdir(), `ears-v2-loaded-${Date.now()}-${Math.random().toString(16).slice(2)}`);
    extraDirs.push(dir, bakDir, loadedDir);

    try {
      const engine = await openEngineAsync({
        path: dir,
        schema: baseSchema,
        buildPolicy: 'eager',
      });
      engine.create('Task', { title: 'Rename me', done: false }, 't-1');
      const { schemaEpoch } = engine.admin.stats();
      const renamed = engine.admin.renameField('Task', 'title', 'heading');
      expect(renamed).toBeGreaterThan(schemaEpoch);
      expect(engine.admin.stats().schemaEpoch).toBe(renamed);
      expect(engine.get('t-1')?.fields['heading']).toBe('Rename me');

      const gotSchema = engine.admin.getSchema();
      expect(gotSchema.types?.['Task']?.fields?.['heading']).toBeDefined();

      expect((await engine.admin.checkAsync()).clean).toBe(true);
      await engine.admin.flushAsync();
      await engine.admin.rebuildAsync();
      expect(engine.admin.stats().typeCounts['Task']).toBe(1);
      expect(engine.admin.indexStatus().length).toBeGreaterThan(0);

      await engine.admin.backupAsync(bakDir, true);
      const roDb = await openDatabaseAsync({ path: bakDir, readOnly: true });
      expect(roDb.readOnly).toBe(true);
      expect(roDb.get('t-1')?.fields['heading']).toBe('Rename me');
      roDb.close();

      const dumpReport = engine.admin.dump(dumpFile);
      expect(dumpReport.entities).toBe(1);
      const loadReport = loadDump(dumpFile, loadedDir);
      expect(loadReport.entities).toBe(1);

      const loadedEngine = openEngine({ path: loadedDir, readOnly: true });
      expect(loadedEngine.get('t-1')?.fields['heading']).toBe('Rename me');
      loadedEngine.admin.close();

      // Archive User type (dropping Task.assignee ref to User cleanly) and purge
      engine.create('User', { name: 'Gone' }, 'u-gone');
      const { assignee: _removedRef, ...taskFieldsWithoutAssignee } = gotSchema.types!['Task']!.fields!;
      const reduced: Schema = {
        types: {
          Task: {
            ...gotSchema.types!['Task']!,
            fields: taskFieldsWithoutAssignee,
          },
        },
        relations: gotSchema.relations ?? {},
      };
      engine.admin.setSchema(reduced);
      expect(engine.admin.purgeArchived('User')).toBe(1);

      engine.admin.close();

      // Calling openDatabase directly works cleanly too
      const reopened = openDatabase({ path: dir, readOnly: true });
      expect(reopened.get('t-1')?.fields['heading']).toBe('Rename me');
      reopened.close();
    } finally {
      fs.rmSync(dumpFile, { force: true });
    }
  });

  it('supports nested transact(), RYOW, counters, runBeforeCommit: false, and EarsOperationObserver', () => {
    const events: Array<{ op: EarsOperation; res: EarsOperationResult }> = [];
    const observer: EarsOperationObserver = {
      start(op) {
        return (res) => {
          events.push({ op, res });
        };
      },
    };

    const handle = temps.open({ schema: baseSchema });
    const engine = createEarsEngine({ database: handle.database, observer });

    const watchSnapshots: number[] = [];
    const watch = engine.query.of('Task').watchCount((n) => watchSnapshots.push(n), { minGapMs: 0 });
    expect(watchSnapshots).toEqual([0]);

    let hookCount = 0;
    const unsub = engine.beforeCommit(['Task'], (delta) => {
      hookCount++;
      expect('commitSeq' in delta).toBe(false);
      // RYOW inside beforeCommit sees outer + committed inner writes, NOT rolled-back inner writes
      expect(engine.get('t-outer')).not.toBeNull();
      expect(engine.get('t-inner-ok')).not.toBeNull();
      expect(engine.get('t-inner-abort')).toBeNull();
      engine.nextCounter('HOOK');
    });

    class DomainAbortError extends Error {
      readonly tag = 'domain';
    }

    const receipt = engine.transactWithReceipt(() => {
      expect(engine.nextCounter('TASK')).toBe(1);
      engine.create('Task', { title: 'Outer', done: false }, 't-outer');

      engine.transact(() => {
        expect(engine.nextCounter('TASK')).toBe(2);
        engine.create('Task', { title: 'Inner OK', done: false }, 't-inner-ok');
      });

      // Inner abort rolls back ONLY inner savepoint and preserves DomainAbortError verbatim!
      let caughtInner: unknown;
      try {
        engine.transact(() => {
          expect(engine.nextCounter('TASK')).toBe(3);
          engine.create('Task', { title: 'Inner Abort', done: false }, 't-inner-abort');
          expect(engine.get('t-inner-abort')).not.toBeNull();
          throw new DomainAbortError('inner rollback');
        });
      } catch (err) {
        caughtInner = err;
      }
      expect(caughtInner).toBeInstanceOf(DomainAbortError);
      expect((caughtInner as DomainAbortError).tag).toBe('domain');
      expect(engine.get('t-inner-abort')).toBeNull();
      expect(engine.getCounter('TASK')).toBe(2);
      expect(engine.query.of('Task').count()).toBe(2);
      expect(hookCount).toBe(0);
      return 'done';
    });

    expect(receipt.value).toBe('done');
    expect(receipt.seq).toBe(engine.lastCommit());
    expect(hookCount).toBe(1);
    expect(engine.getCounter('TASK')).toBe(2);
    expect(engine.getCounter('HOOK')).toBe(1);

    // WatchPump is notified once outermost transact commits
    expect(engine.watches.settled()).toBe(false);
    engine.watches.flushSync(Date.now() + 100);
    expect(watchSnapshots).toEqual([0, 2]);
    expect(engine.watches.settled()).toBe(true);

    // Returning a Promise from transact aborts immediately with ASYNC_CALLBACK_FORBIDDEN
    let asyncErr: unknown;
    try {
      engine.transact((async () => {
        engine.nextCounter('TASK');
        engine.create('Task', { title: 'Should rollback', done: false }, 't-async');
      }) as unknown as () => void);
    } catch (err) {
      asyncErr = err;
    }
    expect(isEarsError(asyncErr)).toBe(true);
    expect((asyncErr as EarsError).code).toBe('ASYNC_CALLBACK_FORBIDDEN');
    expect(engine.get('t-async')).toBeNull();
    expect(engine.getCounter('TASK')).toBe(2);

    // { runBeforeCommit: false } skips hooks (for projection catch-up chunks)
    engine.transact(
      () => {
        engine.setCounter('IMPORT', 77);
        engine.create('Task', { title: 'No hook', done: true }, 't-no-hook');
      },
      { runBeforeCommit: false },
    );
    expect(hookCount).toBe(1);
    expect(engine.getCounter('IMPORT')).toBe(77);

    // Observer telemetry checks: unit spans, inUnit reads/writes, watch reads, aborted unit
    const unitSpans = events.filter((e) => e.op.kind === 'unit');
    expect(unitSpans.length).toBe(3); // outer ok, async aborted, runBeforeCommit:false ok
    expect(unitSpans[0]?.res.outcome).toBe('ok');
    expect(unitSpans[0]?.res.sequence).toBe(receipt.seq);
    expect(unitSpans[1]?.res.outcome).toBe('aborted');
    expect(unitSpans[1]?.res.errorCode).toBe('ASYNC_CALLBACK_FORBIDDEN');
    expect(events.some((e) => e.op.kind === 'read' && e.op.inUnit)).toBe(true);
    expect(events.some((e) => e.op.kind === 'write' && e.op.inUnit)).toBe(true);
    expect(events.some((e) => e.op.kind === 'read' && e.op.watch)).toBe(true);

    // P2 #11: Read-only transact must NOT report an uncommitted tentative sequence to observer
    const beforeReadOnly = events.length;
    engine.transact(() => engine.get('t-outer'));
    const roUnit = events.slice(beforeReadOnly).find((e) => e.op.kind === 'unit');
    expect(roUnit?.res.outcome).toBe('ok');
    expect(roUnit?.res.sequence).toBeUndefined();

    // P1 #6: Calling engine.admin.close() inside transact rejects without killing WatchPump!
    engine.transact(() => {
      let closeErr: unknown;
      try {
        engine.admin.close();
      } catch (err) {
        closeErr = err;
      }
      expect(isEarsError(closeErr)).toBe(true);
      expect((closeErr as EarsError).code).toBe('INVALID_ARGUMENT');
      engine.create('Task', { title: 'Watch still live', done: false }, 't-after-close');
    });
    engine.watches.flushSync(Date.now() + 200);
    expect(watchSnapshots[watchSnapshots.length - 1]).toBe(4);

    // P1 #9: Throwing observer finisher is called ONCE (never double-finished on throw)
    let finishCalls = 0;
    const throwingObserver: EarsOperationObserver = {
      start() {
        return () => {
          finishCalls++;
          throw new Error('observer boom');
        };
      },
    };
    const obsHandle = temps.open({ schema: baseSchema });
    const obsEngine = createEarsEngine({ database: obsHandle.database, observer: throwingObserver });
    expect(() => obsEngine.get('missing')).toThrow('observer boom');
    expect(finishCalls).toBe(1);

    unsub();
    watch.stop();
  });

  it('gives an aborted commit the error its hook threw as cause, so a caller can tell why', () => {
    class QuotaError extends Error {
      constructor(readonly left: number) {
        super(`only ${left} left`);
      }
    }
    const engine = createEarsEngine({ database: temps.open({ schema: baseSchema }).database });
    const thrown = new QuotaError(3);
    engine.beforeCommit(['Task'], () => { throw thrown; });
    const writes = [
      () => engine.create('Task', { title: 'a', done: false }),
      () => engine.transact(() => { engine.create('Task', { title: 'b', done: false }); }),
    ];
    for (const write of writes) {
      expect(write).toThrowError(expect.objectContaining({ code: 'HOOK_ABORTED', message: 'only 3 left' }));
      try {
        write();
      } catch (error) {
        expect((error as EarsError).cause).toBe(thrown);
      }
    }
  });

  it('preserves JS error messages from throwing beforeCommit hooks and clears pending N-API exceptions (P1-12) and avoids phantom sequence on rolled-back nested transact (P1-15)', () => {
    const events: Array<{ op: EarsOperation; res: EarsOperationResult }> = [];
    const observer: EarsOperationObserver = {
      start(op) {
        return (res) => events.push({ op, res });
      },
    };
    const handle = temps.open({ schema: baseSchema });
    const engine = createEarsEngine({ database: handle.database, observer });

    // P1-12 (a): Standard Error thrown inside beforeCommit preserves message + HOOK_ABORTED
    const unsubErr = engine.beforeCommit(['Task'], () => {
      throw new Error('custom domain violation');
    });
    let caughtBatch: unknown;
    try {
      engine.create('Task', { title: 'Blocked', done: false }, 't-blocked');
    } catch (e) {
      caughtBatch = e;
    }
    expect(isEarsError(caughtBatch)).toBe(true);
    expect((caughtBatch as EarsError).code).toBe('HOOK_ABORTED');
    expect((caughtBatch as EarsError).message).toContain('custom domain violation');

    // Also works inside transact() and leaves N-API env completely clean afterwards!
    let caughtTxn: unknown;
    try {
      engine.transact(() => {
        engine.create('Task', { title: 'Blocked in txn', done: false }, 't-blocked-txn');
      });
    } catch (e) {
      caughtTxn = e;
    }
    expect(isEarsError(caughtTxn)).toBe(true);
    expect((caughtTxn as EarsError).code).toBe('HOOK_ABORTED');
    expect((caughtTxn as EarsError).message).toContain('custom domain violation');
    unsubErr();

    // P1-12 (b): Non-Error string throw and hostile throwing `.message` getter both clear N-API cleanly!
    const unsubStr = engine.beforeCommit(['Task'], () => {
      // eslint-disable-next-line @typescript-eslint/only-throw-error
      throw 'string-hook-abort';
    });
    expect(() => engine.create('Task', { title: 'Str', done: false }, 't-str')).toThrowError(
      expect.objectContaining({ code: 'HOOK_ABORTED', message: expect.stringContaining('string-hook-abort') }),
    );
    unsubStr();

    const unsubHostile = engine.beforeCommit(['Task'], () => {
      const hostile = {
        get message(): string {
          throw new Error('getter explosion');
        },
        toString(): string {
          throw new Error('toString explosion');
        },
      };
      // eslint-disable-next-line @typescript-eslint/only-throw-error
      throw hostile;
    });
    expect(() => engine.create('Task', { title: 'Hostile', done: false }, 't-hostile')).toThrowError(
      expect.objectContaining({ code: 'HOOK_ABORTED' }),
    );
    unsubHostile();

    // Engine remains 100% healthy after all thrown hooks!
    engine.create('Task', { title: 'Healthy after hooks', done: false }, 't-ok');
    expect(engine.get('t-ok')?.fields['title']).toBe('Healthy after hooks');

    // P1-15: Nested transact() rolls back the ONLY write; outer catches & succeeds -> NO phantom sequence!
    const beforeNested = events.length;
    const outcome = engine.transact(() => {
      try {
        engine.transact(() => {
          engine.create('Task', { title: 'Rolled back', done: false }, 't-rb-only');
          throw new Error('inner rollback');
        });
      } catch {
        // Outer recovers and performs no writes of its own!
      }
      return 'recovered';
    });
    expect(outcome).toBe('recovered');
    expect(engine.get('t-rb-only')).toBeNull();
    const nestedUnit = events.slice(beforeNested).find((e) => e.op.kind === 'unit');
    expect(nestedUnit?.res.outcome).toBe('ok');
    expect(nestedUnit?.res.sequence).toBeUndefined();

    // P1-1: Throwing raw JS primitives in engine.transact() rethrows verbatim (never wrapped as INVALID_ARGUMENT)
    for (const prim of ['raw-string-error', 42, null, undefined]) {
      let caught: unknown = Symbol('unthrown');
      try {
        engine.transact(() => {
          engine.create('Task', { title: 'Should rollback', done: false }, 't-prim-rb');
          // eslint-disable-next-line @typescript-eslint/only-throw-error
          throw prim;
        });
      } catch (err) {
        caught = err;
      }
      expect(caught).toBe(prim);
      expect(engine.get('t-prim-rb')).toBeNull();
    }

    // P2-2: Empty engine.batch(() => {}) inside transact() must NOT report a phantom sequence to observer
    const beforeEmptyBatch = events.length;
    engine.transact(() => {
      engine.batch(() => {});
    });
    const emptyUnit = events.slice(beforeEmptyBatch).find((e) => e.op.kind === 'unit');
    expect(emptyUnit?.res.outcome).toBe('ok');
    expect(emptyUnit?.res.sequence).toBeUndefined();

    // ALREADY_LOADED is part of the unified ErrorCode / EarsErrorCode taxonomy
    expect(hasKnownErrorCode({ code: 'ALREADY_LOADED' })).toBe(true);
    const alreadyLoaded = toEarsError({ code: 'ALREADY_LOADED', message: 'another binary claimed process' });
    expect(alreadyLoaded.code).toBe('ALREADY_LOADED');
    expect(alreadyLoaded.message).toContain('another binary');

    // F3: Empty 0-op executeWireBatch inside transact() reads real op_count = 0 (no phantom sequence!)
    //     and non-empty executeWireBatch (including non-zero byteOffset slice) reports exact op_count.
    const beforeEmptyWire = events.length;
    engine.transact(() => {
      engine.executeWireBatch(encodeBatch(() => {}));
    });
    const emptyWireEvents = events.slice(beforeEmptyWire);
    const emptyWireWrite = emptyWireEvents.find((e) => e.op.kind === 'write');
    const emptyWireUnit = emptyWireEvents.find((e) => e.op.kind === 'unit');
    expect(emptyWireWrite?.op.ops).toBe(0);
    expect(emptyWireUnit?.res.outcome).toBe('ok');
    expect(emptyWireUnit?.res.sequence).toBeUndefined();

    const twoOpFrame = encodeBatch((b) => {
      b.create('Task', { title: 'w1', done: false }, 'f3-1');
      b.create('Task', { title: 'w2', done: true }, 'f3-2');
    });
    const padded = new Uint8Array(twoOpFrame.byteLength + 8);
    padded.set(twoOpFrame, 4);
    const slicedView = padded.subarray(4, 4 + twoOpFrame.byteLength);
    const beforeTwoWire = events.length;
    engine.executeWireBatch(slicedView);
    const twoWireWrite = events.slice(beforeTwoWire).find((e) => e.op.kind === 'write');
    expect(twoWireWrite?.op.ops).toBe(2);

    // F4: Hostile throwing `.then` getter on returned object is wrapped as EarsError('INVALID_ARGUMENT')
    //     while real Promises/thenables preserve EarsError('ASYNC_CALLBACK_FORBIDDEN') in both encodeBatch & batch.
    const hostileThenable = Object.defineProperty({}, 'then', {
      get() {
        throw new Error('hostile .then getter');
      },
    });
    expect(() =>
      encodeBatch((() => hostileThenable) as unknown as (b: Parameters<typeof encodeBatch>[0] extends (x: infer W) => void ? W : never) => void),
    ).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT', message: expect.stringContaining('hostile .then') }));
    expect(() =>
      engine.batch((() => hostileThenable) as unknown as Parameters<typeof engine.batch>[0]),
    ).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT', message: expect.stringContaining('hostile .then') }));
    expect(() =>
      encodeBatch((async () => {}) as unknown as Parameters<typeof encodeBatch>[0]),
    ).toThrowError(expect.objectContaining({ code: 'ASYNC_CALLBACK_FORBIDDEN' }));
    expect(() =>
      engine.batch((async () => {}) as unknown as Parameters<typeof engine.batch>[0]),
    ).toThrowError(expect.objectContaining({ code: 'ASYNC_CALLBACK_FORBIDDEN' }));

    // Non-Uint8Array payload with an observer still reports EarsError('INVALID_ARGUMENT') without TypeError on byteLength.
    expect(() => engine.executeWireBatch(null as unknown as Uint8Array)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
  });

  it('PR #268 Batch 3: crash-proof toEarsError/hasKnownErrorCode, beforeCommit ASYNC_CALLBACK_FORBIDDEN, flushSync in txn, and finally notifyMutation', async () => {
    const handle = temps.open({ schema: baseSchema });
    const engine = createEarsEngine({ database: handle.database });

    // 1. Crash-proof `toEarsError` and `hasKnownErrorCode` against `Object.create(null)` & throwing getters.
    const nullProto = Object.create(null) as unknown;
    expect(hasKnownErrorCode(nullProto)).toBe(false);
    const nullErr = toEarsError(nullProto);
    expect(nullErr).toBeInstanceOf(EarsError);
    expect(nullErr.code).toBe('INTERNAL');
    expect(nullErr.message).toBe('[unstringifiable error]');

    const hostileGetters = Object.defineProperties({}, {
      code: {
        get() {
          throw new Error('code getter boom');
        },
      },
      message: {
        get() {
          throw new Error('message getter boom');
        },
      },
      toString: {
        value() {
          throw new Error('toString boom');
        },
      },
    });
    expect(hasKnownErrorCode(hostileGetters)).toBe(false);
    const hostileErr = toEarsError(hostileGetters, 'INVALID_ARGUMENT');
    expect(hostileErr.code).toBe('INVALID_ARGUMENT');
    expect(hostileErr.message).toBe('[unstringifiable error]');

    // Revoked Proxy, hostile `getPrototypeOf` Proxy, and prototype-spoofed `EarsError` must never crash!
    const { proxy: revokedProxy, revoke } = Proxy.revocable({}, {});
    revoke();
    const hostileProtoProxy = new Proxy({}, {
      getPrototypeOf() {
        throw new Error('getPrototypeOf boom');
      },
    });
    const spoofedEarsErr = Object.create(EarsError.prototype) as Record<string, unknown>;
    Object.defineProperty(spoofedEarsErr, 'code', {
      get() {
        throw new Error('spoofed code boom');
      },
    });
    for (const hostile of [revokedProxy, hostileProtoProxy, spoofedEarsErr]) {
      expect(isEarsError(hostile)).toBe(false);
      expect(hasKnownErrorCode(hostile)).toBe(false);
      const wrapped = toEarsError(hostile);
      expect(isEarsError(wrapped)).toBe(true);
      expect(wrapped.code).toBe('INTERNAL');
    }

    // 2. `beforeCommit` callable thenable, async batch builder, AND stateful `.then` getter on Uint8Array
    //    all preserve `ASYNC_CALLBACK_FORBIDDEN`.
    const callableThenable = Object.assign(() => {}, {
      then() {},
    });
    const unsubCallable = engine.beforeCommit(['Task'], () => callableThenable as unknown as void);
    expect(() => engine.create('Task', { title: 'callable-thenable', done: false })).toThrowError(
      expect.objectContaining({ code: 'ASYNC_CALLBACK_FORBIDDEN' }),
    );
    unsubCallable();

    const unsubStatefulThen = engine.beforeCommit(['Task'], () => {
      const payload = encodeBatch((b) => { b.create('Task', { title: 'derived', done: false }); });
      let reads = 0;
      Object.defineProperty(payload, 'then', {
        get() {
          return reads++ === 0 ? () => {} : undefined;
        },
      });
      return payload;
    });
    expect(() => engine.create('Task', { title: 'stateful-then', done: false })).toThrowError(
      expect.objectContaining({ code: 'ASYNC_CALLBACK_FORBIDDEN' }),
    );
    unsubStatefulThen();

    // Prototype-spoofed Uint8Array passed to executeWireBatch throws EarsError('INVALID_ARGUMENT'), not unwrapped TypeError.
    expect(() => engine.executeWireBatch(Object.create(Uint8Array.prototype) as Uint8Array)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );

    const unsubAsyncBuilder = engine.beforeCommit(
      ['Task'],
      () => (async () => {}) as unknown as (b: Parameters<typeof encodeBatch>[0] extends (x: infer W) => void ? W : never) => void,
    );
    expect(() => engine.create('Task', { title: 'async-builder', done: false })).toThrowError(
      expect.objectContaining({ code: 'ASYNC_CALLBACK_FORBIDDEN' }),
    );
    unsubAsyncBuilder();

    // 3. `watches.flushSync()` inside `transact()` fails fast with `INVALID_ARGUMENT` WITHOUT unregistering healthy watches!
    const watchCounts: number[] = [];
    const wh = engine.query.of('Task').watchCount((c) => watchCounts.push(c), {
      minGapMs: 0,
      adaptiveMultiplier: 0,
    });
    expect(watchCounts).toEqual([0]);
    engine.transact(() => {
      engine.create('Task', { title: 'inside-txn', done: false }, 'b3-txn-1');
      expect(() => engine.watches.flushSync()).toThrowError(
        expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
      );
      expect(wh.active).toBe(true);
    });
    expect(wh.active).toBe(true);
    engine.watches.flushSync();
    expect(watchCounts).toEqual([0, 1]);
    wh.stop();

    // 4. `flush()`, `flushAsync()`, and `driveBackgroundWork()` notify watches in `finally` even when throwing after partial progress.
    let notified = 0;
    const rawDb = handle.database;
    const wrappedDb = new Proxy(rawDb, {
      get(target, prop, receiver) {
        if (prop === 'tickWatches') {
          return (nowMs: number) => {
            notified++;
            return target.tickWatches(nowMs);
          };
        }
        if (prop === 'flush') {
          return () => {
            throw new EarsError('IO', 'flush partial failure');
          };
        }
        if (prop === 'flushAsync') {
          return async () => {
            throw new EarsError('IO', 'flushAsync partial failure');
          };
        }
        if (prop === 'driveBackgroundWork') {
          return () => {
            throw new EarsError('IO', 'bg partial failure');
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      },
    });
    const eng2 = createEarsEngine({ database: wrappedDb });
    const wh2 = eng2.query.of('Task').watchCount(() => {}, { minGapMs: 0 });
    notified = 0;
    expect(() => eng2.admin.flush()).toThrowError(expect.objectContaining({ code: 'IO' }));
    expect(notified).toBeGreaterThanOrEqual(1);
    notified = 0;
    await expect(eng2.admin.flushAsync()).rejects.toMatchObject({ code: 'IO' });
    expect(notified).toBeGreaterThanOrEqual(1);
    notified = 0;
    expect(() => eng2.admin.driveBackgroundWork(10)).toThrowError(expect.objectContaining({ code: 'IO' }));
    expect(notified).toBeGreaterThanOrEqual(1);
    wh2.stop();

    // Throwing clock.now() inside `finally { pump.notifyMutation(); }` must NEVER mask the original DB error!
    let failNotifyClock = false;
    const eng3 = createEarsEngine({
      database: wrappedDb,
      clock: {
        now() {
          if (failNotifyClock) throw new Error('clock boom during notify');
          return 1_000;
        },
        setTimeout: globalThis.setTimeout,
        clearTimeout: (h) => globalThis.clearTimeout(h as ReturnType<typeof globalThis.setTimeout>),
      },
    });
    const wh3 = eng3.query.of('Task').watchCount(() => {}, { minGapMs: 0 });
    failNotifyClock = true;
    expect(() => eng3.admin.flush()).toThrowError(
      expect.objectContaining({ code: 'IO', message: 'flush partial failure' }),
    );
    await expect(eng3.admin.flushAsync()).rejects.toMatchObject({
      code: 'IO',
      message: 'flushAsync partial failure',
    });
    wh3.stop();
  });

  it('PR #273 review: preserves user errors in batch/transact, BigInt filterLocal watch, callable thenable beforeCommit', () => {
    const schemaWithBigInt: Schema = {
      ...baseSchema,
      types: {
        ...baseSchema.types,
        Task: {
          ...baseSchema.types!.Task!,
          fields: {
            ...baseSchema.types!.Task!.fields,
            big: { type: 'int64', optional: true },
          },
        },
      },
    };
    const handle = temps.open({ schema: schemaWithBigInt });
    const engine = createEarsEngine({ database: handle.database });

    // 1. `engine.batch()` preserves custom user error without wrapping into EarsError
    class DomainError extends Error {
      readonly tag = 'domain';
      constructor(msg: string) {
        super(msg);
      }
    }
    const batchUserErr = new DomainError('custom batch failure');
    let caughtBatch: unknown;
    try {
      engine.batch(() => {
        throw batchUserErr;
      });
    } catch (err) {
      caughtBatch = err;
    }
    expect(caughtBatch).toBe(batchUserErr);

    // 2. `engine.transact()` preserves a user error even when it carries a known `.code`
    const userCancelled = Object.assign(new Error('user aborted workflow'), { code: 'CANCELLED' });
    let caughtTx: unknown;
    try {
      engine.transact(() => {
        throw userCancelled;
      });
    } catch (err) {
      caughtTx = err;
    }
    expect(caughtTx).toBe(userCancelled);

    // 3. `query.of(...).filterLocal(...).watch(...)` handles BigInt (`int64 > 2^53`) rows without throwing
    const hugeInt = (1n << 60n) + 7n;
    engine.create('Task', { title: 'big-int-row', done: false, big: hugeInt }, 'big-1');
    const seen: unknown[][] = [];
    const wh = engine.query
      .of('Task')
      .filterLocal((row) => row.fields.big === hugeInt)
      .watch(
        (rows) => {
          seen.push(rows);
        },
        { minGapMs: 0 },
      );
    expect(seen).toHaveLength(1);
    expect(seen[0]).toHaveLength(1);
    wh.stop();

    // 4. `defineEars().beforeCommit()` rejects callable thenables with ASYNC_CALLBACK_FORBIDDEN
    const te = defineEars(() => engine);
    const callableThenable = Object.assign(() => {}, { then: () => {} });
    const unreg = te.beforeCommit(['Task'], () => callableThenable as unknown as void);
    try {
      expect(() => engine.create('Task', { title: 't-then', done: false })).toThrowError(
        expect.objectContaining({ code: 'ASYNC_CALLBACK_FORBIDDEN' }),
      );
    } finally {
      unreg();
    }

    // 5. P2-16: transact() returning an object whose `.then` getter throws maps to EarsError('INVALID_ARGUMENT')
    const throwingThen = {
      get then(): never {
        throw new Error('then getter boom');
      },
    };
    expect(() => engine.transact(() => throwingThen)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
  });

  it('autoMaintain cooperatively drains background work on clock ticks and stops cleanly on close()', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-automaintain-'));
    const nativeDb = openDatabase({ path: dir});
    let now = 1_000;
    const timers = new Map<number, { due: number; fn: () => void }>();
    let nextId = 1;
    const clock = {
      now: () => now,
      after: (ms: number, run: () => void) => {
        const id = nextId++;
        timers.set(id, { due: now + ms, fn: run });
        return () => {
          timers.delete(id);
        };
      },
    };
    const advance = (ms: number): void => {
      now += ms;
      for (const [id, entry] of [...timers.entries()]) {
        if (entry.due <= now && timers.has(id)) {
          timers.delete(id);
          entry.fn();
        }
      }
    };

    const errors: unknown[] = [];
    const engine = createEarsEngine({
      database: nativeDb,
      clock,
      autoMaintain: {
        activeDelayMs: 10,
        maxEntities: 64,
        onError: (err) => errors.push(err),
      },
    });
    try {
      engine.admin.setSchema({
        types: {
          Note: {
            fields: {
              title: { type: 'string' },
            },
            indexes: {
              emb: { kind: 'vector', fields: ['title'], dims: 4, quantization: 'sq4' },
            },
          },
        },
        relations: {},
      });
      const id1 = engine.create('Note', { title: 'first' }, 'n1');
      const id2 = engine.create('Note', { title: 'second' }, 'n2');
      engine.setEmbeddings('emb', id1, [[1, 0, 0, 0]]);
      engine.setEmbeddings('emb', id2, [[0, 1, 0, 0]]);

      const beforeStats = engine.admin.stats();
      expect(beforeStats.hnswPendingCount).toBe(2);
      expect(beforeStats.hnswTombstoneRatio).toBe(0);
      expect(beforeStats.rankResidualL1).toBe(0);
      expect(typeof beforeStats.freelistPages).toBe('number');
      const beforeIdx = engine.admin.indexStatus().find((s) => s.name === 'emb');
      expect(beforeIdx?.pendingCount).toBe(2);
      expect(beforeIdx?.tombstoneRatio).toBe(0);

      // Cooperative ticks drain the pending queue cleanly with zero errors.
      advance(10);
      advance(10);
      const afterStats = engine.admin.stats();
      expect(afterStats.hnswPendingCount).toBe(0);
      expect(errors).toEqual([]);

      // Closing cancels any pending maintenance timers cleanly.
      engine.setEmbeddings('emb', id1, [[0.5, 0.5, 0, 0]]);
      expect(timers.size).toBeGreaterThan(0);
      engine.admin.close();
      expect(timers.size).toBe(0);
      advance(100);
      expect(errors).toEqual([]);
    } finally {
      try {
        engine.admin.close();
      } catch {
        // already closed
      }
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('autoMaintain preempts long idle timers on mutation, handles sync clocks, transient errors, and non-finite opts', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-automaint-p1-'));
    try {
      // 1. Idle timer preemption + transient error survival + throwing onError containment + non-finite fallback.
      let now = 0;
      let nextId = 1;
      const timers = new Map<number, { due: number; fn: () => void }>();
      const clock = {
        now: () => now,
        after: (ms: number, fn: () => void) => {
          const id = nextId++;
          timers.set(id, { due: now + ms, fn });
          return () => timers.delete(id);
        },
      };
      const advance = (ms: number) => {
        now += ms;
        while (true) {
          let earliestId: number | null = null;
          let earliestDue = Infinity;
          for (const [id, t] of timers.entries()) {
            if (t.due <= now && t.due < earliestDue) {
              earliestDue = t.due;
              earliestId = id;
            }
          }
          if (earliestId === null) break;
          const entry = timers.get(earliestId)!;
          timers.delete(earliestId);
          entry.fn();
        }
      };

      const rawDb = openDatabase({ path: dir});
      let failOnce = true;
      let driveCalls = 0;
      const wrappedDb = new Proxy(rawDb, {
        get(target, prop) {
          if (prop === 'driveBackgroundWork') {
            return (max?: number) => {
              driveCalls += 1;
              if (failOnce) {
                failOnce = false;
                throw new Error('DATABASE_LOCKED: transient busy');
              }
              return target.driveBackgroundWork(max);
            };
          }
          const value = Reflect.get(target, prop, target);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });

      const seenErrors: string[] = [];
      const engine = createEarsEngine({
        database: wrappedDb,
        clock,
        autoMaintain: {
          activeDelayMs: 10,
          idleIntervalMs: 60_000,
          maxEntities: Number.NaN, // must sanitize to default 64
          onError: (err) => {
            seenErrors.push(err.code);
            throw new Error('user callback threw');
          },
        },
      });
      // Startup scheduled 60s idle timer.
      expect(timers.size).toBe(1);
      expect([...timers.values()][0]!.due).toBe(60_000);

      // Active mutation MUST preempt the 60s idle timer with a 10ms active timer!
      engine.admin.setSchema({
        types: {
          Note: {
            fields: { title: { type: 'string' } },
            indexes: { emb: { kind: 'vector', fields: ['title'], dims: 4, quantization: 'sq4' } },
          },
        },
        relations: {},
      });
      expect(timers.size).toBe(1);
      expect([...timers.values()][0]!.due).toBe(10);

      // First tick throws transient error & throwing onError is contained; it is tried again before the idle timer's time!
      advance(10);
      expect(seenErrors.length).toBe(1);
      expect(timers.size).toBe(1);
      expect([...timers.values()][0]!.due).toBe(60);

      // Next mutation preempts that timer and succeeds cleanly!
      const id = engine.create('Note', { title: 'hi' }, 'n1');
      engine.setEmbeddings('emb', id, [[1, 0, 0, 0]]);
      expect([...timers.values()][0]!.due).toBe(20);
      advance(10);
      advance(10);
      expect(engine.admin.stats().hnswPendingCount).toBe(0);
      expect(driveCalls).toBeGreaterThanOrEqual(2);

      // Archiving then `purgeArchived` also wakes maintenance (preempts idle timer).
      engine.admin.setSchema({ types: {}, relations: {} });
      advance(10);
      expect([...timers.values()][0]!.due).toBe(now + 60_000);
      expect(engine.admin.purgeArchived('Note')).toBe(1);
      expect([...timers.values()][0]!.due).toBe(now + 10);
      engine.admin.close();

      // 2. Synchronous clock firing must never deadlock/wedge future maintenance ticks!
      const dir2 = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-automaint-sync-'));
      try {
        const syncClock = {
          now: () => 0,
          after: (_ms: number, fn: () => void) => {
            fn();
            return () => {};
          },
        };
        const db2 = openDatabase({ path: dir2});
        const eng2 = createEarsEngine({
          database: db2,
          clock: syncClock,
          autoMaintain: { activeDelayMs: 0, idleIntervalMs: Number.POSITIVE_INFINITY },
        });
        eng2.admin.setSchema({
          types: {
            Note: {
              fields: { title: { type: 'string' } },
              indexes: { emb: { kind: 'vector', fields: ['title'], dims: 4, quantization: 'sq4' } },
            },
          },
          relations: {},
        });
        const idA = eng2.create('Note', { title: 'a' }, 'a');
        eng2.setEmbeddings('emb', idA, [[1, 0, 0, 0]]);
        expect(eng2.admin.stats().hnswPendingCount).toBe(0);
        const idB = eng2.create('Note', { title: 'b' }, 'b');
        eng2.setEmbeddings('emb', idB, [[0, 1, 0, 0]]);
        expect(eng2.admin.stats().hnswPendingCount).toBe(0);
        eng2.admin.close();
      } finally {
        fs.rmSync(dir2, { recursive: true, force: true });
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('Stack 4: autoMaintain startup O(1) convergence (idleIntervalMs: 0), fatal handle error stop, maxEntities clamp, and throwing-cancel close', () => {
    // 1. Pre-existing pending HNSW work written in session 1 converges on startup in session 2
    //    even with `idleIntervalMs: 0` and ZERO new mutations!
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-stack4-startup-maint-'));
    try {
      const vecSchema: Schema = {
        types: {
          Doc: {
            fields: { title: { type: 'string' } },
            indexes: { emb: { kind: 'vector', fields: ['title'], dims: 4, quantization: 'sq4' } },
          },
        },
        relations: {},
      };
      const db1 = openDatabase({ path: dir, schema: vecSchema});
      const eng1 = createEarsEngine({ database: db1 });
      const id = eng1.create('Doc', { title: 'pending-on-disk' }, 'd-1');
      eng1.setEmbeddings('emb', id, [[1, 0, 0, 0]]);
      expect(eng1.admin.stats().hnswPendingCount).toBe(1);
      eng1.admin.close();

      // Reopen with `idleIntervalMs: 0` AND extreme `maxEntities: 1e20` (must clamp safely to MAX_SAFE_INTEGER!)
      const timers: Array<() => void> = [];
      let cancelThrows = false;
      const clock = {
        now: () => 1000,
        after: (_ms: number, run: () => void) => {
          timers.push(run);
          return () => {
            if (cancelThrows) throw new Error('hostile timer cancel');
          };
        },
      };
      const db2 = openDatabase({ path: dir});
      const eng2 = createEarsEngine({
        database: db2,
        clock,
        autoMaintain: { activeDelayMs: 5, idleIntervalMs: 0, maxEntities: 1e20 },
      });
      // Startup O(1) indexStatus() check must have armed an active slice immediately!
      expect(timers.length).toBeGreaterThan(0);
      while (timers.length > 0) {
        const fn = timers.shift()!;
        fn();
      }
      expect(eng2.admin.stats().hnswPendingCount).toBe(0);

      // Throwing cancel() during `admin.close()` must NOT abort database close!
      eng2.setEmbeddings('emb', id, [[0, 1, 0, 0]]);
      cancelThrows = true;
      expect(() => eng2.admin.close()).not.toThrow();
      expect(() => db2.stats()).toThrow();
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }

    // 2. autoMaintain stops permanently on ALL fatal handle errors (e.g. PANICKED, CORRUPTED)
    for (const fatalCode of ['PANICKED', 'POISONED', 'CORRUPTED', 'DURABILITY_FAILED'] as const) {
      const { database } = temps.open({ schema: baseSchema });
      const timers: Array<() => void> = [];
      const maintErrors: string[] = [];
      const clock = {
        now: () => 1000,
        after: (_ms: number, run: () => void) => {
          timers.push(run);
          return () => {};
        },
      };
      const proxyDb = new Proxy(database, {
        get(target, prop, receiver) {
          if (prop === 'driveBackgroundWork') {
            return () => {
              throw new EarsError(fatalCode, `injected ${fatalCode}`);
            };
          }
          const value = Reflect.get(target, prop, target) as unknown;
          return typeof value === 'function' ? (value as (...args: unknown[]) => unknown).bind(target) : value;
        },
      });
      const eng = createEarsEngine({
        database: proxyDb,
        clock,
        autoMaintain: {
          activeDelayMs: 5,
          idleIntervalMs: 50,
          onError: (e) => maintErrors.push(e.code),
        },
      });
      expect(timers.length).toBe(1);
      timers.shift()!();
      // Fatal handle error MUST notify onError and stop maintainer immediately (no further rescheduling!)
      expect(timers.length).toBe(0);
      expect(maintErrors).toEqual([fatalCode]);
      eng.admin.close();
    }
  });

  it('invalidates filtered + ordered projected watches on sort-field patch and converges once settled', async () => {
    const orderedSchema: Schema = {
      types: {
        Task: {
          fields: {
            title: { type: 'string' },
            status: { type: 'string' },
            rank: { type: 'integer' },
          },
          indexes: {
            byStatus: { kind: 'value', fields: ['status'] },
            byRank: { kind: 'value', fields: ['rank'] },
          },
        },
      },
      relations: {},
    };
    const { database } = temps.open({ schema: orderedSchema });
    const engine = createEarsEngine({ database });
    engine.batch((b) => {
      for (let i = 0; i < 60; i++) {
        b.create('Task', { title: `T${i}`, status: i % 3 === 0 ? 'open' : 'done', rank: i }, `Task-${i}`);
      }
    });

    let lastRows: Array<{ id: string; fields: { rank?: unknown } }> = [];
    let deliveries = 0;
    const handle = engine.query
      .of('Task')
      .where('status', 'open')
      .orderBy('rank')
      .limit(50)
      .watch(
        (rows) => {
          deliveries++;
          lastRows = rows;
        },
        { fields: ['rank'] },
      );

    expect(deliveries).toBe(1);
    expect(lastRows[0]?.id).toBe('Task-0');
    expect(lastRows[0]?.fields.rank).toBe(0);
    expect(engine.watches.settled()).toBe(true);

    // Patching the sort field marks the filtered+ordered watch dirty immediately.
    engine.patch('Task-0', { rank: -1 });
    expect(engine.watches.settled()).toBe(false);

    // Waiting for `onSettled` drains past the adaptive debounce gap and converges to the latest read.
    await new Promise<void>((resolve) => {
      engine.watches.onSettled(resolve);
    });
    expect(engine.watches.settled()).toBe(true);
    expect(deliveries).toBe(2);
    expect(lastRows).toEqual(
      engine.query.of('Task').where('status', 'open').orderBy('rank').limit(50).all(['rank']),
    );
    expect(lastRows[0]?.fields.rank).toBe(-1);

    // Patching the filter field out of the predicate also invalidates and removes the row.
    engine.patch('Task-0', { status: 'done' });
    expect(engine.watches.settled()).toBe(false);
    await new Promise<void>((resolve) => {
      engine.watches.onSettled(resolve);
    });
    expect(engine.watches.settled()).toBe(true);
    expect(deliveries).toBe(3);
    expect(lastRows[0]?.id).toBe('Task-3');

    handle.stop();
  });

  it('invalidates filtered + ordered top-K watches on out-of-window sort patches, non-sort projections, and compound indexes', async () => {
    const waitSettled = (eng: ReturnType<typeof createEarsEngine>) =>
      new Promise<void>((resolve) => {
        if (eng.watches.settled()) {
          resolve();
          return;
        }
        eng.watches.onSettled(resolve);
      });

    for (const withCompoundIndex of [false, true]) {
      const schema: Schema = {
        types: {
          Task: {
            fields: {
              title: { type: 'string' },
              status: { type: 'string' },
              rank: { type: 'integer' },
            },
            indexes: withCompoundIndex
              ? { byStatusRank: { kind: 'value', fields: ['status', 'rank'] } }
              : {
                  byStatus: { kind: 'value', fields: ['status'] },
                  byRank: { kind: 'value', fields: ['rank'] },
                },
          },
        },
        relations: {},
      };
      const { database } = temps.open({ schema });
      const engine = createEarsEngine({ database });
      // 100 open rows + 20 done rows with limit(10) so 90 open rows sit strictly outside the window.
      engine.batch((b) => {
        for (let i = 0; i < 100; i++) {
          b.create('Task', { title: `Open-${i}`, status: 'open', rank: i }, `Open-${i}`);
        }
        for (let i = 0; i < 20; i++) {
          b.create('Task', { title: `Done-${i}`, status: 'done', rank: i }, `Done-${i}`);
        }
      });

      // Project ONLY a non-sort field (`title`) AND watch IDs-only so TerminalSpec::Rows
      // cannot mask missing sort-field tracking in OrderSlice/TopKHeap/CompoundOrder!
      let lastTitles: Array<{ id: string; fields: { title?: unknown } }> = [];
      let lastIds: string[] = [];
      const hRows = engine.query
        .of('Task')
        .where('status', 'open')
        .orderBy('rank')
        .limit(10)
        .watch((rows) => {
          lastTitles = rows;
        }, { fields: ['title'] });
      const hIds = engine.query
        .of('Task')
        .where('status', 'open')
        .orderBy('rank')
        .limit(10)
        .watchIds((ids) => {
          lastIds = ids;
        });

      expect(lastIds).toHaveLength(10);
      expect(lastIds[0]).toBe('Open-0');
      expect(lastTitles[0]?.fields.title).toBe('Open-0');
      expect(engine.watches.settled()).toBe(true);

      // 1. Mutate a row strictly OUTSIDE the top-10 window so it leaps to rank -1 (#0).
      engine.patch('Open-80', { rank: -1 });
      expect(engine.watches.settled()).toBe(false);
      await waitSettled(engine);
      expect(lastIds[0]).toBe('Open-80');
      expect(lastTitles[0]?.id).toBe('Open-80');
      expect(lastIds).toEqual(engine.query.of('Task').where('status', 'open').orderBy('rank').limit(10).ids());

      // 2. Mutate a 'done' row into 'open' with rank -2 so it enters the top-10 window.
      engine.patch('Done-5', { status: 'open', rank: -2 });
      expect(engine.watches.settled()).toBe(false);
      await waitSettled(engine);
      expect(lastIds[0]).toBe('Done-5');
      expect(lastTitles[0]?.id).toBe('Done-5');
      expect(lastIds).toEqual(engine.query.of('Task').where('status', 'open').orderBy('rank').limit(10).ids());

      // 3. Create a brand new 'open' row with rank -3.
      engine.create('Task', { title: 'Brand-New', status: 'open', rank: -3 }, 'Open-New');
      expect(engine.watches.settled()).toBe(false);
      await waitSettled(engine);
      expect(lastIds[0]).toBe('Open-New');
      expect(lastTitles[0]?.fields.title).toBe('Brand-New');

      hRows.stop();
      hIds.stop();
    }
  });

  it('PR #328 H5: engine.read() and transact({ readOnly: true }) never mutate write-unit state or cursor savepoints', () => {
    const handle = temps.open({ schema: baseSchema });
    const engine = createEarsEngine({ database: handle.database });
    engine.create('Task', { title: 'Seed', done: false }, 't1');

    // 1. engine.read() does not set db.inUnit() and works with read-only snapshot reads.
    const title = engine.read(() => {
      expect(handle.database.inUnit()).toBe(false);
      expect(() => engine.create('Task', { title: 'Nope', done: false }, 't-bad')).toThrowError(
        expect.objectContaining({ code: 'READ_ONLY' }),
      );
      return engine.get('t1')?.fields['title'];
    });
    expect(title).toBe('Seed');

    // 2. engine.transact({ readOnly: true }) and transactWithReceipt({ readOnly: true }) stay read-only.
    const roReceipt = engine.transactWithReceipt(
      () => {
        expect(handle.database.inUnit()).toBe(false);
        return engine.get('t1')?.fields['title'];
      },
      { readOnly: true },
    );
    expect(roReceipt.value).toBe('Seed');
    expect(roReceipt.seq).toBeNull();
    expect(roReceipt.readSeq).toBeGreaterThan(0);

    // 3. Throwing inside engine.read() nested inside a writable engine.transact() must NOT corrupt
    //    the outer write transaction's cursor tracking or savepoint depth.
    engine.transact(() => {
      const tok = engine.admin.cursor('proj-h5');
      expect(() =>
        engine.read(() => {
          throw new Error('read-scope-abort');
        }),
      ).toThrow('read-scope-abort');
      // Outer cursor token must still be valid and advanceable in the outer write transaction!
      engine.admin.advanceCursor(tok, { position: 'thisCommit', version: 1 });
    });
    expect(engine.admin.cursor('proj-h5').value?.version).toBe(1);
  });

  it('enforces { holds: seq } history precondition on engine.transact / transactWithReceipt (Stage 1B)', () => {
    const handle = temps.open({ schema: baseSchema });
    const engine = createEarsEngine({ database: handle.database });
    const r1 = engine.transactWithReceipt(() => {
      engine.create('Task', { title: 'Seed', done: false }, 't1');
    });
    expect(typeof r1.seq).toBe('number');
    const s1 = r1.seq as number;

    // Valid holds succeeds on zero-write (seq: null) and write units.
    const ro = engine.transactWithReceipt(() => engine.get('t1')?.fields['title'], { holds: s1 });
    expect(ro.value).toBe('Seed');
    expect(ro.seq).toBeNull();

    const r2 = engine.transactWithReceipt(
      () => {
        engine.create('Task', { title: 'Second', done: true }, 't2');
      },
      { holds: s1 },
    );
    expect((r2.seq as number) > s1).toBe(true);

    // Lost/future seq throws EarsError('DURABILITY_LOST') before callback runs and writes nothing.
    let ran = false;
    try {
      engine.transactWithReceipt(
        () => {
          ran = true;
          engine.create('Task', { title: 'No', done: false }, 't3');
        },
        { holds: (r2.seq as number) + 1 },
      );
      expect.unreachable('must throw DURABILITY_LOST');
    } catch (err) {
      expect(isEarsError(err)).toBe(true);
      expect((err as EarsError).code).toBe('DURABILITY_LOST');
    }
    expect(ran).toBe(false);
    expect(engine.get('t3')).toBeNull();

    // readOnly + holds and nested holds throw INVALID_ARGUMENT (on both transact and transactWithReceipt),
    // and engine remains healthy after DURABILITY_LOST abort.
    expect(() => engine.transact(() => 1, { readOnly: true, holds: s1 })).toThrow(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
    expect(() => engine.transactWithReceipt(() => 1, { readOnly: true, holds: s1 })).toThrow(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
    expect(() => engine.transact(() => engine.transact(() => 1, { holds: s1 }))).toThrow(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
    const r3 = engine.transactWithReceipt(() => {
      engine.create('Task', { title: 'AfterLost', done: false }, 't4');
    });
    expect(typeof r3.seq).toBe('number');
    expect(engine.get('t4')?.fields['title']).toBe('AfterLost');
  });

  it('Stage 1C: read-only close() leaves watches alive, aborted transact does not dirty closure watches, and watch(read, heard) pins a read-only snapshot', () => {
    const handle = temps.open({ schema: baseSchema });
    const watchErrors: EarsError[] = [];
    const engine = createEarsEngine({
      database: handle.database,
      onWatchError: (e) => watchErrors.push(e),
    });

    // 1. Closure watch runs `read()` inside a read-only pinned snapshot and receives exact `readSeq`:
    const heardCalls: Array<{ count: number; commit: number }> = [];
    let attemptWriteInRead = false;
    const cw = engine.watch(
      () => {
        if (attemptWriteInRead) {
          attemptWriteInRead = false;
          engine.create('Task', { title: 'forbidden', done: false });
        }
        return engine.query.of('Task').count();
      },
      (count, commit) => heardCalls.push({ count, commit }),
    );
    // Before flushing, `watches.caughtUp()` must reflect the dirty closure watch!
    expect(engine.watches.caughtUp()).toBe(false);
    engine.watches.flushSync();
    expect(engine.watches.caughtUp()).toBe(true);
    expect(heardCalls).toHaveLength(1);
    expect(heardCalls[0]).toEqual({ count: 0, commit: handle.database.lastCommit() });

    // 2. An aborted `engine.transact()` must NOT spuriously re-run clean closure watches.
    expect(() =>
      engine.transact(() => {
        engine.create('Task', { title: 'rolled-back', done: false });
        throw new Error('rollback');
      }),
    ).toThrow('rollback');
    expect(engine.watches.caughtUp()).toBe(true);
    engine.watches.flushSync();
    expect(heardCalls).toHaveLength(1);

    // 3. A mutation inside `watch(read, heard)` fails with `READ_ONLY` via `onWatchError` and does NOT
    //    permanently kill the closure watch!
    attemptWriteInRead = true;
    engine.create('Task', { title: 'first', done: false }, 't1');
    engine.watches.flushSync();
    expect(watchErrors.some((e) => e.code === 'READ_ONLY')).toBe(true);
    expect(engine.get('t1')?.fields['title']).toBe('first');
    // Next commit still delivers normally because `READ_ONLY` is NOT a fatal handle error!
    engine.create('Task', { title: 'second', done: false }, 't2');
    engine.watches.flushSync();
    expect(heardCalls).toHaveLength(2);
    expect(heardCalls[1]).toEqual({ count: 2, commit: handle.database.lastCommit() });

    // 4. Calling `engine.admin.close()` inside `engine.read()` throws `READ_ONLY` and does NOT tear down
    //    the WatchPump or closure watches.
    expect(() =>
      engine.read(() => {
        engine.admin.close();
      }),
    ).toThrowError(expect.objectContaining({ code: 'READ_ONLY' }));
    engine.create('Task', { title: 'third', done: false }, 't3');
    engine.watches.flushSync();
    expect(heardCalls).toHaveLength(3);
    expect(heardCalls[2]!.count).toBe(3);

    cw.stop();
  });

  it('Stage 3C: preserves EarsError.path and EarsError.declaredBy on declare() conflicts, supports unsafeTestNoSync, and exposes TypedEars.watch()', async () => {
    // 1. Structured `path` and `declaredBy` on additive schema conflicts
    const handle = temps.open({
      schema: {
        types: {
          Note: {
            fields: { title: { type: 'string' } },
            indexes: { byTitle: { kind: 'value', fields: ['title'] } },
            declaredBy: 'notes-plugin',
          },
        },
        relations: {
          LINKS: { cardinality: 'manyToMany', declaredBy: 'notes-plugin' },
        },
      },
    });
    const engine = createEarsEngine({ database: handle.database });
    let fieldErr: unknown;
    try {
      engine.admin.declare({
        types: { Note: { fields: { title: { type: 'integer' } } } },
        relations: {},
      });
    } catch (err) {
      fieldErr = err;
    }
    expect(isEarsError(fieldErr)).toBe(true);
    expect((fieldErr as EarsError).code).toBe('INVALID_SCHEMA');
    expect((fieldErr as EarsError).path).toBe('types.Note.fields.title');
    expect((fieldErr as EarsError).declaredBy).toBe('notes-plugin');

    let relErr: unknown;
    try {
      engine.admin.declare({
        types: {},
        relations: { LINKS: { cardinality: 'oneToMany', declaredBy: 'other-plugin' } },
      });
    } catch (err) {
      relErr = err;
    }
    expect(isEarsError(relErr)).toBe(true);
    expect((relErr as EarsError).code).toBe('INVALID_SCHEMA');
    expect((relErr as EarsError).path).toBe('relations.LINKS');
    expect((relErr as EarsError).declaredBy).toBe('notes-plugin');

    // 2. `unsafeTestNoSync: true` round-trip, mismatch refusal (`WRONG_FORMAT`), and `readOnly` rejection (`INVALID_ARGUMENT`).
    const noSyncDir = fs.mkdtempSync(path.join(os.tmpdir(), 'elmdb-nosync-'));
    try {
      expect(() => openDatabase({ path: noSyncDir, readOnly: true, unsafeTestNoSync: true })).toThrowError(
        expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
      );
      const nsDb1 = openDatabase({ path: noSyncDir, schema: baseSchema, unsafeTestNoSync: true });
      const nsEng1 = createEarsEngine({ database: nsDb1 });
      const nsRec = nsEng1.transactWithReceipt(() => {
        nsEng1.create('Task', { title: 'fast-test', done: false }, 't-ns');
      });
      // C1 regression: waitDurable and onFoundElsewhere must succeed on unsafeTestNoSync DBs!
      const dur = await nsEng1.admin.waitDurable(nsRec.seq!);
      expect(dur.state).toBe('durable');
      const unsub = nsEng1.admin.onFoundElsewhere(() => {});
      unsub();
      nsDb1.close();

      expect(() => openDatabase({ path: noSyncDir })).toThrowError(
        expect.objectContaining({ code: 'WRONG_FORMAT' }),
      );
      // C2 regression: readOnly open on an unsafeTestNoSync DB must fail with WRONG_FORMAT!
      expect(() => openDatabase({ path: noSyncDir, readOnly: true })).toThrowError(
        expect.objectContaining({ code: 'WRONG_FORMAT' }),
      );

      const nsDb2 = openDatabase({ path: noSyncDir, unsafeTestNoSync: true });
      const nsEng2 = createEarsEngine({ database: nsDb2 });
      expect(nsEng2.get('t-ns')?.fields['title']).toBe('fast-test');
      nsDb2.close();
    } finally {
      fs.rmSync(noSyncDir, { recursive: true, force: true });
    }

    // 3. `NOT_IN_HISTORY` error code + structured metadata round-trip via `toEarsError`,
    //    and L16: Node `fs.ErrnoException.path` is NOT copied onto `EarsError.path`.
    expect(hasKnownErrorCode({ code: 'NOT_IN_HISTORY' })).toBe(true);
    const wrapped = toEarsError({
      code: 'NOT_IN_HISTORY',
      message: 'history trimmed',
      path: 'types.Note.fields.title',
      declaredBy: 'notes-plugin',
    });
    expect(wrapped.code).toBe('NOT_IN_HISTORY');
    expect(wrapped.path).toBe('types.Note.fields.title');
    expect(wrapped.declaredBy).toBe('notes-plugin');
    const fsErr = toEarsError({ code: 'ENOENT', message: 'no such file', path: '/tmp/secret' });
    expect(fsErr.path).toBeUndefined();
    expect(fsErr.declaredBy).toBeUndefined();
  });
});

it('the idle timer of autoMaintain does not keep Node running, and still does its work', async () => {
  const { setTimeout, clearTimeout } = globalThis;
  const clocks = {
    'the default clock': undefined,
    'a clock with setTimeout': { now: Date.now, setTimeout, clearTimeout: (handle: unknown) => clearTimeout(handle as NodeJS.Timeout) },
  };
  // Only the timers that keep Node running are listed.
  const keeping = (): number => process.getActiveResourcesInfo().filter(kind => kind === 'Timeout').length;
  for (const [name, clock] of Object.entries(clocks)) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-idle-'));
    const database = openDatabase({ path: dir, schema: baseSchema });
    try {
      let slices = 0;
      const drive = database.driveBackgroundWork.bind(database);
      database.driveBackgroundWork = max => {
        slices += 1;
        return drive(max);
      };
      const before = keeping();
      createEarsEngine({ database, autoMaintain: { idleIntervalMs: 5 }, ...(clock && { clock }) });
      expect(keeping() - before, name).toBe(0);
      await expect.poll(() => slices, { message: name }).toBeGreaterThan(2);
    } finally {
      database.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  }
});

it('lists and purges the embeddings of an index that is no longer declared', () => {
  const { database } = temps.open();
  const { admin, ...engine } = createEarsEngine({ database });
  const schema = (indexes: NonNullable<NonNullable<Schema['types']>[string]['indexes']>): Schema => ({
    types: { Note: { fields: { title: { type: 'string' } }, indexes } },
    relations: {},
  });
  admin.setSchema(schema({ byMeaning: { kind: 'vector', fields: ['title'], dims: 2 } }));
  engine.create('Note', { title: 'one' }, 'n1');
  engine.setEmbeddings('byMeaning', 'n1', [[1, 0]]);
  expect(admin.retainedVectors()).toEqual([]);

  admin.setSchema(schema({}));
  const retained = [{ typeName: 'Note', indexName: 'byMeaning', dims: 2, embeddings: 1 }];
  expect(admin.retainedVectors()).toEqual(retained);
  expect(() => admin.purgeRetainedVectors('Note', 'other')).toThrow(
    expect.objectContaining({ name: 'EarsError', code: 'UNKNOWN_INDEX' }),
  );
  expect(admin.retainedVectors()).toEqual(retained);
  expect(admin.purgeRetainedVectors('Note', 'byMeaning')).toBe(1);
  expect(admin.retainedVectors()).toEqual([]);
});
