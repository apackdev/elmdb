import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as vm from 'node:vm';
import { execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { afterEach, describe, expect, it } from 'vitest';
import { Database } from 'elmdb';
import {
  EarsError,
  createEarsEngine,
  createSystemClock,
  type AfterClock,
  type EarsClock,
  type EarsDatabase,
  type EarsEngine,
  type Schema,
  type WatchHandle,
} from '../src/index.ts';
import { createFakeClock } from './_support/clock.ts';
import { createTemporaryDatabases, openDatabase, openEngine } from '../src/database/index.ts';

const require = createRequire(import.meta.url);
const nativeElmdbPath = require.resolve('elmdb');
const clientElmdbPath = require.resolve('elmdb/client');

const watchSchema: Schema = {
  types: {
    Task: {
      fields: {
        title: { type: 'string' },
        done: { type: 'boolean' },
      },
      indexes: {
        byDone: { kind: 'value', fields: ['done'] },
      },
    },
    Other: {
      fields: { name: { type: 'string' } },
    },
  },
  relations: {},
};

const temps = createTemporaryDatabases();

afterEach(() => {
  temps.disposeAll();
});

/** Counts the calls into the native handle, whoever makes them. */
function countNativeCalls(database: EarsDatabase): { reset(): void; readonly calls: Readonly<Record<string, number>> } {
  let calls: Record<string, number> = {};
  const target = database as unknown as Record<string, unknown>;
  for (const [name, { value }] of Object.entries(Object.getOwnPropertyDescriptors(Database.prototype))) {
    if (name === 'constructor' || typeof value !== 'function') continue;
    const call = target[name] as (...args: unknown[]) => unknown;
    target[name] = (...args: unknown[]): unknown => {
      calls[name] = (calls[name] ?? 0) + 1;
      return Reflect.apply(call, database, args);
    };
  }
  return { reset: () => { calls = {}; }, get calls() { return calls; } };
}

describe('@elmdb/ears sans-I/O WatchPump', () => {
  it('checks every closure watch after a write in one native call, and reads only those it touched', () => {
    const { database } = temps.open({ schema: watchSchema });
    const native = countNativeCalls(database);
    const clock = createFakeClock();
    const engine = createEarsEngine({ database, clock });
    const heard: string[] = [];
    engine.batch(b => { for (let i = 0; i < 100; i++) b.create('Task', { title: 'a', done: false }, `t${i}`); });
    for (let i = 0; i < 100; i++) {
      engine.watch(() => engine.get(`t${i}`)!.fields.title, title => { heard.push(`t${i}=${String(title)}`); });
    }
    clock.advance(1);
    expect(heard).toHaveLength(100);
    heard.length = 0;

    native.reset();
    engine.create('Other', { name: 'noise' });
    clock.advance(5);
    expect(heard).toEqual([]);
    const { executeWireBatch, ...checks } = native.calls;
    expect(executeWireBatch).toBe(1);
    expect(checks['trackedWatchesChanged']).toBe(1);
    expect(Object.values(checks).reduce((sum, count) => sum + count, 0)).toBeLessThan(10);

    native.reset();
    engine.patch('t7', { title: 'b' });
    clock.advance(5);
    expect(heard).toEqual(['t7=b']);
    expect(native.calls['readTrackedWatch']).toBe(1);
    expect(Object.values(native.calls).reduce((sum, count) => sum + count, 0)).toBeLessThan(20);
  });

  it('captures the published head after default transactions, raw receipts and aborts', async () => {
    const handle = temps.open({ schema: watchSchema });
    const clock = createFakeClock();
    const engine = createEarsEngine({ database: handle.database, clock });
    engine.create('Task', { title: 'initial', done: false }, 'd');
    const values: unknown[] = [];
    const read = () => engine.get('d')!.fields.title;
    const watch = engine.watch(read, value => values.push(value));
    clock.advance(0);
    expect(values).toEqual(['initial']);

    for (const mode of ['engine', 'raw', 'rollback']) {
      let barrier: Promise<unknown> | undefined;
      const unit = () => {
        const before = read();
        const script = `
          const { Database } = require(${JSON.stringify(nativeElmdbPath)});
          const { buildWireBatch } = require(${JSON.stringify(clientElmdbPath)});
          const db = Database.open(${JSON.stringify(handle.path)});
          db.executeWireBatch(buildWireBatch(b => b.patch('d', { title: ${JSON.stringify(mode)} })));
          db.close();
        `;
        execFileSync(process.execPath, ['-e', script], { timeout: 10_000 });
        expect(read()).toEqual(before);
        barrier = watch.caughtUp({ soon: true }).then(() => values.at(-1));
        if (mode === 'rollback') throw new Error('rollback');
      };
      if (mode === 'rollback') expect(() => engine.transact(unit)).toThrow('rollback');
      else if (mode === 'raw') handle.database.transactWithReceipt(unit);
      else engine.transact(unit);
      clock.advance(0);
      await expect(barrier).resolves.toBe(mode);
    }
    expect(values).toEqual(['initial', 'engine', 'raw', 'rollback']);
    watch.stop();
  });

  it('read-only watches observe a peer commit while the writer stays open', async () => {
    const handle = temps.open({ schema: watchSchema });
    const writer = createEarsEngine({ database: handle.database });
    writer.create('Task', { title: 'initial', done: false }, 'd');
    const reader = openEngine({ path: handle.path, readOnly: true });
    try {
      const values: unknown[] = [];
      const watch = reader.watch(() => reader.get('d')!.fields.title, title => values.push(title));
      await watch.caughtUp({ soon: true });
      expect(values.at(-1)).toBe('initial');
      writer.patch('d', { title: 'barrier' });
      await watch.caughtUp({ soon: true });
      expect(values.at(-1)).toBe('barrier');
      writer.patch('d', { title: 'automatic' });
      await expect.poll(() => values.at(-1), { timeout: 5_000 }).toBe('automatic');
      watch.stop();
    } finally {
      reader.admin.close();
    }
  });

  it('delivers initial state, selectively invalidates, deduplicates declarative results, and catches up cross-handle commits', () => {
    const handle = temps.open({ schema: watchSchema});
    const clock = createFakeClock(10_000);
    const engine = createEarsEngine({ database: handle.database, clock });

    const snapshots: string[][] = [];
    const counts: number[] = [];

    const w1 = engine.query
      .of('Task')
      .where('done', false)
      .orderById('asc')
      .watch((rows) => snapshots.push(rows.map((r) => r.id)), { minGapMs: 10 });

    const w2 = engine.query
      .of('Task')
      .where('done', false)
      .watchCount((c) => counts.push(c), { minGapMs: 10 });

    expect(w1.active).toBe(true);
    expect(engine.watches.activeCount).toBe(2);
    expect(snapshots).toEqual([[]]);
    expect(counts).toEqual([0]);
    expect(engine.watches.settled()).toBe(true);

    // Unrelated entity write must NOT dirty Task watches
    engine.create('Other', { name: 'ignore me' }, 'o1');
    clock.advance(50);
    expect(snapshots).toEqual([[]]);
    expect(counts).toEqual([0]);

    // Matching write dirties and delivers after minGapMs
    engine.create('Task', { title: 'One', done: false }, 't1');
    expect(engine.watches.settled()).toBe(false);
    clock.advance(20);
    expect(snapshots).toEqual([[], ['t1']]);
    expect(counts).toEqual([0, 1]);
    expect(engine.watches.settled()).toBe(true);

    // Declarative dedup: changing a field that does not change the matching count must not re-fire watchCount
    engine.patch('t1', { title: 'One renamed' });
    clock.advance(20);
    expect(snapshots).toHaveLength(3); // rows changed (title changed)
    expect(counts).toEqual([0, 1]); // count stayed 1 -> deduplicated!

    // Real cross-process commit caught up from the storage journal
    execFileSync(
      process.execPath,
      [
        '-e',
        `const { Database } = require(${JSON.stringify(nativeElmdbPath)});
         const { buildWireBatch } = require(${JSON.stringify(clientElmdbPath)});
         const db = Database.open(${JSON.stringify(handle.path)});
         try {
           db.executeWireBatch(buildWireBatch((b) => { b.create('Task', { title: 'From other process', done: false }, 't2'); }));
         } finally {
           db.close();
         }`,
      ],
      { stdio: 'inherit' },
    );

    const dirtied = engine.watches.catchUpCrossProcess();
    expect(dirtied.sort((a, b) => a - b)).toEqual([w1.id, w2.id].sort((a, b) => a - b));
    clock.advance(20);
    expect(snapshots[snapshots.length - 1]).toEqual(['t1', 't2']);
    expect(counts[counts.length - 1]).toBe(2);
    expect(engine.watches.caughtUp()).toBe(true);

    w1.stop();
    expect(w1.active).toBe(false);
    expect(engine.watches.activeCount).toBe(1);
    engine.watches.stopAll();
    expect(engine.watches.activeCount).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it('supports immediate: false, imperative mode, flushSync, error isolation, and self-stopping callbacks', () => {
    const handle = temps.open({ schema: watchSchema });
    const clock = createFakeClock(5_000);
    const errors: EarsError[] = [];
    const engine = createEarsEngine({
      database: handle.database,
      clock,
      onWatchError: (e) => errors.push(e),
    });

    const delivered: string[][] = [];
    let selfHandle: { stop(): void } | undefined;
    selfHandle = engine.query
      .of('Task')
      .watchIds(
        (ids) => {
          delivered.push(ids);
          if (ids.length === 1) selfHandle?.stop();
        },
        { immediate: false, mode: 'imperative', minGapMs: 0 },
      );

    expect(delivered).toEqual([]);

    const throwingErrors: EarsError[] = [];
    const throwingWatch = engine.query.of('Task').watchCount(
      () => {
        throw new Error('boom in subscriber');
      },
      { immediate: true, onError: (e) => throwingErrors.push(e) },
    );
    expect(throwingErrors).toHaveLength(1);
    throwingWatch.stop();

    engine.create('Task', { title: 'Trigger', done: false }, 't1');
    const ran = engine.watches.flushSync(5_050);
    expect(ran).toBe(1);
    expect(delivered).toEqual([['t1']]);
    expect(engine.watches.activeCount).toBe(0);
    expect(errors).toEqual([]);
  });

  it('gives every query watch callback its handle, so that even the first delivery can stop the watch', () => {
    const clock = createFakeClock();
    const schema: Schema = {
      types: { Task: { fields: { title: { type: 'string' }, at: { type: 'timestamp' } } } },
      relations: {},
    };
    const engine = createEarsEngine({ database: temps.open({ schema }).database, clock });
    engine.create('Task', { title: 'a', at: new Date(1) }, 'a');
    const tasks = engine.query.of('Task');
    const heard: string[] = [];
    const stopFirst = (name: string) => (answer: unknown, watch: WatchHandle): void => {
      heard.push(name);
      expect(watch.active).toBe(true);
      watch.stop();
      expect(watch.active).toBe(false);
    };
    const watches = [
      tasks.watch(stopFirst('rows')),
      tasks.filterLocal(() => true).watch(stopFirst('local')),
      tasks.watchIds(stopFirst('ids')),
      tasks.recency('at', { nowMs: 1, halfLifeMs: 1 }).watchHits(stopFirst('hits')),
      tasks.watchCount(stopFirst('count')),
    ];
    expect(watches.map(watch => watch.active)).toEqual([false, false, false, false, false]);

    // A later delivery gets the handle that watch() returned.
    const handles: WatchHandle[] = [];
    const lasting = tasks.watchCount((_count, watch) => { handles.push(watch); });
    engine.create('Task', { title: 'b', at: new Date(2) }, 'b');
    clock.advance(1000);
    expect(handles).toEqual([lasting, lasting]);
    lasting.stop();
    expect(heard).toEqual(['rows', 'local', 'ids', 'hits', 'count']);
    expect(engine.watches.activeCount).toBe(0);
  });

  it('prevents livelock on schema-broken watches, clears stale timers after flushSync, and cleans up failed immediate registration', () => {
    const handle = temps.open({ schema: watchSchema });
    const clock = createFakeClock(20_000);
    const engine = createEarsEngine({ database: handle.database, clock });

    const brokenErrors: EarsError[] = [];
    const healthySnapshots: number[] = [];

    const broken = engine.query
      .of('Task')
      .where('title', 'hello')
      .watchIds(() => {}, { minGapMs: 0, onError: (e) => brokenErrors.push(e) });
    const healthy = engine.query
      .of('Task')
      .where('done', false)
      .watchCount((c) => healthySnapshots.push(c), { minGapMs: 0 });

    // Rename 'title' -> 'heading' breaks `broken` watch permanently; healthy watch stays valid!
    engine.admin.renameField('Task', 'title', 'heading');
    engine.create('Task', { heading: 'alive', done: false }, 't-alive');

    // Advancing clock must NOT hang (zero 0ms livelock!) and must report the schema error exactly once.
    clock.advance(100);
    expect(brokenErrors).toHaveLength(1);
    expect(brokenErrors[0]?.code).toBe('UNKNOWN_FIELD');
    expect(broken.active).toBe(false);
    expect(healthy.active).toBe(true);
    expect(healthySnapshots).toEqual([0, 1]);
    expect(clock.pendingTimers).toBe(0);

    // flushSync clears pending timers when settled
    engine.create('Task', { heading: 'second', done: false }, 't-second');
    expect(clock.pendingTimers).toBe(1);
    engine.watches.flushSync(clock.now() + 50);
    expect(healthySnapshots).toEqual([0, 1, 2]);
    expect(clock.pendingTimers).toBe(0);

    // Re-entrant mutation inside flushSync schedules a timer for cooldown watches instead of dropping it
    const reentrantCounts: number[] = [];
    let didMutate = false;
    const reentrant = engine.query.of('Task').watchCount(
      (c) => {
        reentrantCounts.push(c);
        if (!didMutate && c === 3) {
          didMutate = true;
          engine.create('Task', { heading: 'from-callback', done: false }, 't-reentrant');
        }
      },
      { minGapMs: 25 },
    );
    engine.create('Task', { heading: 'trigger-reentrant', done: false }, 't-trigger');
    engine.watches.flushSync(clock.now() + 100);
    expect(reentrantCounts).toEqual([2, 3]);
    expect(clock.pendingTimers).toBe(1);
    clock.advance(200);
    expect(reentrantCounts).toEqual([2, 3, 4]);
    reentrant.stop();

    // Throwing from onError during immediate registration must NOT leak the watch!
    const beforeCount = engine.watches.activeCount;
    expect(() =>
      engine.query.of('Task').watchCount(
        () => {
          throw new Error('initial boom');
        },
        {
          immediate: true,
          onError: (err) => {
            throw err;
          },
        },
      ),
    ).toThrow('initial boom');
    expect(engine.watches.activeCount).toBe(beforeCount);

    healthy.stop();
  });

  it('stopAll unregisters active watches without permanently poisoning the Rust WatchScheduler', () => {
    const handle = temps.open({ schema: watchSchema });
    const clock = createFakeClock(30_000);
    const engine = createEarsEngine({ database: handle.database, clock });

    const firstSnapshots: number[] = [];
    const first = engine.query.of('Task').watchCount((c) => firstSnapshots.push(c), { minGapMs: 0 });
    expect(firstSnapshots).toEqual([0]);
    expect(engine.watches.activeCount).toBe(1);

    engine.watches.stopAll();
    expect(first.active).toBe(false);
    expect(engine.watches.activeCount).toBe(0);

    // Mutating after stopAll must not deliver to the stopped watch.
    engine.create('Task', { title: 'after-stop', done: false }, 't-after-stop');
    clock.advance(50);
    expect(firstSnapshots).toEqual([0]);

    // Registering a brand-new watch after stopAll MUST still receive live updates!
    const secondSnapshots: number[] = [];
    const second = engine.query.of('Task').watchCount((c) => secondSnapshots.push(c), { minGapMs: 0 });
    expect(secondSnapshots).toEqual([1]);
    expect(engine.watches.activeCount).toBe(1);

    engine.create('Task', { title: 'live-again', done: false }, 't-live-again');
    clock.advance(50);
    expect(secondSnapshots).toEqual([1, 2]);
    expect(engine.watches.settled()).toBe(true);

    second.stop();

    // Closing the database permanently stops watches; registering a watch after close throws CLOSED.
    handle.database.close();
    expect(() => engine.query.of('Task').watchCount(() => {})).toThrowError(
      expect.objectContaining({ code: 'CLOSED' }),
    );
  });

  it('supports AfterClock (@apackdev/clock shape), onSettled(), non-stalling backoff, and 8ms turn-slicing while another watch is backed off (P1-16, P2-10)', () => {
    // P2-10: Fake AfterClock (`now()` + `after(ms, run) => cancel`)
    let nowMs = 50_000;
    let nextTimerId = 1;
    const timers = new Map<number, { at: number; run: () => void }>();
    const afterClock = {
      now: () => nowMs,
      after: (ms: number, run: () => void) => {
        const id = nextTimerId++;
        timers.set(id, { at: nowMs + ms, run });
        return () => {
          timers.delete(id);
        };
      },
    };
    const advanceAfter = (deltaMs: number): void => {
      const target = nowMs + deltaMs;
      while (true) {
        let earliestId: number | undefined;
        let earliestAt = Infinity;
        for (const [id, t] of timers) {
          if (t.at <= target && t.at < earliestAt) {
            earliestAt = t.at;
            earliestId = id;
          }
        }
        if (earliestId === undefined) break;
        const entry = timers.get(earliestId)!;
        timers.delete(earliestId);
        nowMs = Math.max(nowMs, entry.at);
        entry.run();
      }
      nowMs = Math.max(nowMs, target);
    };

    const handle = temps.open({ schema: watchSchema });
    // Wrap database so we can inject transient errors on a specific watch ID and simulate slow reruns.
    const realDb = handle.database;
    let transientFailWatchId: number | undefined;
    let rerunCostStepMs = 0;
    const wrappedDb = new Proxy(realDb, {
      get(target, prop, receiver) {
        if (prop === 'rerunWatch') {
          return (watchId: number, spec: unknown, now: number, costMs: number) => {
            if (watchId === transientFailWatchId) {
              throw new EarsError('IO', 'transient simulated I/O error');
            }
            if (rerunCostStepMs > 0) {
              nowMs += rerunCostStepMs;
            }
            return target.rerunWatch(watchId, spec as Parameters<typeof target.rerunWatch>[1], now, costMs);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });

    const engine = createEarsEngine({ database: wrappedDb, clock: afterClock });

    // P2-10: onSettled() fires immediately when already settled!
    let immediateSettled = 0;
    engine.watches.onSettled(() => {
      immediateSettled++;
    });
    expect(immediateSettled).toBe(1);

    const failingErrors: EarsError[] = [];
    const healthyCounts: number[] = [];
    const failingWatch = engine.query.of('Task').watchCount(() => {}, {
      minGapMs: 0,
      onError: (e) => failingErrors.push(e),
    });
    const healthyWatch = engine.query.of('Task').watchCount((c) => healthyCounts.push(c), {
      minGapMs: 10,
    });
    transientFailWatchId = failingWatch.id;

    // Trigger failures on failingWatch so its backoff grows (50ms -> 100ms -> 200ms -> 400ms)!
    engine.create('Task', { title: 't1', done: false }, 't-1');
    advanceAfter(10); // failing fails (50ms backoff), healthy runs at +10ms
    expect(healthyCounts).toEqual([0, 1]);
    expect(failingErrors).toHaveLength(1);

    // Advance 50ms -> failing fails again (100ms backoff); advance 100ms -> fails again (200ms backoff)
    advanceAfter(50);
    expect(failingErrors).toHaveLength(2);
    advanceAfter(100);
    expect(failingErrors).toHaveLength(3);

    // Now failingWatch is in 200ms backoff! Mutate a Task -> healthyWatch has minGapMs: 10 and MUST fire
    // in 10ms, NOT wait 200ms behind failingWatch!
    engine.create('Task', { title: 't2', done: false }, 't-2');
    advanceAfter(15);
    expect(healthyCounts).toEqual([0, 1, 2]);

    // P1-16 (b): Turn-slicing (8ms) is respected even while failingWatch is backed off!
    const healthy2Counts: number[] = [];
    const healthy2 = engine.query.of('Task').watchCount((c) => healthy2Counts.push(c), {
      minGapMs: 0,
      adaptiveMultiplier: 0,
    });
    const healthy3Counts: number[] = [];
    const healthy3 = engine.query.of('Task').watchCount((c) => healthy3Counts.push(c), {
      minGapMs: 0,
      adaptiveMultiplier: 0,
    });
    // Make each rerun advance fake clock by 10ms (> 8ms turn slice!)
    rerunCostStepMs = 10;
    engine.create('Task', { title: 't3', done: false }, 't-3');
    // Fire exactly ONE scheduled timer turn — at most 1 healthy watch runs before yielding the 8ms slice!
    const firstTimerEntry = [...timers.entries()].sort((a, b) => a[1].at - b[1].at)[0]!;
    timers.delete(firstTimerEntry[0]);
    nowMs = Math.max(nowMs, firstTimerEntry[1].at);
    firstTimerEntry[1].run();
    const ranInSingleTurn =
      (healthyCounts.includes(3) ? 1 : 0)
      + (healthy2Counts.includes(3) ? 1 : 0)
      + (healthy3Counts.includes(3) ? 1 : 0);
    expect(ranInSingleTurn).toBe(1);
    // And a continuation timer was armed so remaining healthy watch completes on the next tick!
    expect(timers.size).toBe(1);
    rerunCostStepMs = 0;

    // Clear transient fault and verify onSettled() fires once everything settles!
    transientFailWatchId = undefined;
    let settledCallbacks = 0;
    const cancelNever = engine.watches.onSettled(() => {
      settledCallbacks += 100;
    });
    cancelNever();
    engine.watches.onSettled(() => {
      settledCallbacks++;
    });
    expect(settledCallbacks).toBe(0);
    advanceAfter(500);
    expect(engine.watches.settled()).toBe(true);
    expect(settledCallbacks).toBe(1);
    expect(healthy2Counts[healthy2Counts.length - 1]).toBe(3);
    expect(healthy3Counts[healthy3Counts.length - 1]).toBe(3);

    failingWatch.stop();
    healthyWatch.stop();
    healthy2.stop();
    healthy3.stop();

    // Review regressions (P1-1, P1-3, P2-1, P2-2):
    // 1. Invalid watchTurnSliceMs throws INVALID_ARGUMENT
    for (const badSlice of [Number.NaN, Number.POSITIVE_INFINITY, 0, -5, 1.5]) {
      expect(() =>
        createEarsEngine({ database: handle.database, clock: afterClock, watchTurnSliceMs: badSlice }),
      ).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
    }

    // 2. Stopping a failing watch inside onError fires onSettled AFTER onError (not mid-drain),
    //    leaves zero orphan timers, and duplicate onSettled registrations unsubscribe independently!
    const order: string[] = [];
    const steady = engine.query.of('Task').watchCount(() => {}, { minGapMs: 0, adaptiveMultiplier: 0 });
    const selfStopping = engine.query.of('Task').watchCount(() => {}, {
      minGapMs: 0,
      adaptiveMultiplier: 0,
      onError: () => {
        order.push('onError');
        selfStopping.stop();
      },
    });
    transientFailWatchId = selfStopping.id;
    engine.create('Task', { title: 't4', done: false }, 't-4');
    const sharedListener = (): void => {
      order.push('onSettled');
    };
    const cancelFirst = engine.watches.onSettled(sharedListener);
    engine.watches.onSettled(sharedListener);
    cancelFirst(); // Must NOT cancel the second registration of `sharedListener`!
    advanceAfter(20);
    expect(order).toEqual(['onError', 'onSettled']);
    expect(timers.size).toBe(0);
    steady.stop();
  });

  it('fail-stops and settles all watches on handle-fatal PANICKED/POISONED/DURABILITY_FAILED and pump-level errors (E2)', () => {
    // 1. Realistic latched native handle: once a panic/poison/durability fault occurs inside rerunWatch,
    //    EVERY subsequent native method (watchesSettled, tickWatches, unregisterWatch, etc.) throws too!
    for (const fatalCode of ['PANICKED', 'POISONED', 'DURABILITY_FAILED'] as const) {
      const clock = createFakeClock(20_000);
      const handle = temps.open({ schema: watchSchema });
      const realDb = handle.database;
      let triggerOnRerun = false;
      let handleLatched = false;
      const wrappedDb = new Proxy(realDb, {
        get(target, prop, receiver) {
          if (prop === 'rerunWatch') {
            return (watchId: number, spec: unknown, now: number, costMs: number) => {
              if (triggerOnRerun) {
                handleLatched = true;
                throw new EarsError(fatalCode, `simulated ${fatalCode} fault`);
              }
              return target.rerunWatch(watchId, spec as Parameters<typeof target.rerunWatch>[1], now, costMs);
            };
          }
          const value = Reflect.get(target, prop, receiver);
          if (typeof value !== 'function') return value;
          return (...args: unknown[]) => {
            if (handleLatched) {
              throw new EarsError(fatalCode, `latched ${fatalCode} handle`);
            }
            return (value as (...a: unknown[]) => unknown).apply(target, args);
          };
        },
      });

      const engine = createEarsEngine({ database: wrappedDb, clock });
      const w1Errors: EarsError[] = [];
      const w2Errors: EarsError[] = [];
      const w1 = engine.query.of('Task').watchCount(() => {}, {
        minGapMs: 0,
        onError: (err) => w1Errors.push(err),
      });
      const w2 = engine.query.of('Other').watchCount(() => {}, {
        minGapMs: 0,
        onError: (err) => w2Errors.push(err),
      });

      let settledCalls = 0;
      triggerOnRerun = true;
      engine.create('Task', { title: 'trigger', done: false }, 'p-1');
      engine.watches.onSettled(() => {
        settledCalls++;
      });

      clock.advance(10);
      expect(w1Errors).toHaveLength(1);
      expect(w1Errors[0]!.code).toBe(fatalCode);
      expect(w2Errors).toHaveLength(1);
      expect(w2Errors[0]!.code).toBe(fatalCode);
      expect(w1.active).toBe(false);
      expect(w2.active).toBe(false);
      expect(engine.watches.activeCount).toBe(0);
      expect(engine.watches.settled()).toBe(true);
      expect(settledCalls).toBe(1);
      expect(clock.pendingTimers).toBe(0);

      // Advancing well past any backoff window must never re-invoke onError!
      clock.advance(60_000);
      expect(w1Errors).toHaveLength(1);
      expect(w2Errors).toHaveLength(1);
    }

    // 2. Handle-fatal PANICKED or CLOSED thrown directly from tickWatches (pump-level read)
    //    must also fail-stop, notify every active watch's onError, clear timers, and fire onSettled!
    for (const pumpCode of ['PANICKED', 'CLOSED'] as const) {
      const clock = createFakeClock(30_000);
      const handle = temps.open({ schema: watchSchema });
      const realDb = handle.database;
      let latchTick = false;
      const wrappedDb = new Proxy(realDb, {
        get(target, prop, receiver) {
          const value = Reflect.get(target, prop, receiver);
          if (typeof value !== 'function') return value;
          return (...args: unknown[]) => {
            if (latchTick && (prop === 'watchesSettled' || prop === 'tickWatches')) {
              throw new EarsError(pumpCode, `pump-level ${pumpCode}`);
            }
            return (value as (...a: unknown[]) => unknown).apply(target, args);
          };
        },
      });

      const engine = createEarsEngine({ database: wrappedDb, clock });
      const errs: EarsError[] = [];
      const w = engine.query.of('Task').watchCount(() => {}, {
        minGapMs: 0,
        onError: (err) => errs.push(err),
      });
      engine.create('Task', { title: 't', done: false }, 'pd-1');
      let settled = 0;
      engine.watches.onSettled(() => {
        settled++;
      });
      latchTick = true;
      clock.advance(10);
      expect(errs).toHaveLength(1);
      expect(errs[0]!.code).toBe(pumpCode);
      expect(w.active).toBe(false);
      expect(engine.watches.activeCount).toBe(0);
      expect(engine.watches.settled()).toBe(true);
      expect(settled).toBe(1);
      expect(clock.pendingTimers).toBe(0);
    }
  });

  it('seeds filterLocal baseline unconditionally when immediate: false so unrelated raw mutations never fire spuriously (F2)', () => {
    const clock = createFakeClock(40_000);
    const handle = temps.open({ schema: watchSchema });
    const engine = createEarsEngine({ database: handle.database, clock });

    engine.create('Task', { title: 'initial-done', done: true }, 'f2-init');
    const declDeliveries: Array<readonly string[]> = [];
    const wDecl = engine.query
      .of('Task')
      .filterLocal((r) => r.fields['done'] === true)
      .watch((rows) => declDeliveries.push(rows.map((r) => r.id)), {
        immediate: false,
        minGapMs: 0,
      });

    // 1. No immediate delivery on registration.
    expect(declDeliveries).toEqual([]);

    // 2. Unrelated raw Task mutation filtered OUT by filterLocal must NOT trigger a spurious delivery!
    engine.create('Task', { title: 'not-done', done: false }, 'f2-ignored');
    clock.advance(20);
    expect(declDeliveries).toEqual([]);

    // 3. Mutation that DOES change the filtered output delivers once.
    engine.create('Task', { title: 'second-done', done: true }, 'f2-match');
    clock.advance(20);
    expect(declDeliveries).toEqual([['f2-init', 'f2-match']]);

    // 4. Another filtered-out mutation still does not fire spuriously.
    engine.patch('f2-ignored', { title: 'still-not-done' });
    clock.advance(20);
    expect(declDeliveries).toEqual([['f2-init', 'f2-match']]);

    // 5. Contrast: imperative mode with immediate: false still delivers on invalidation.
    const impDeliveries: number[] = [];
    const wImp = engine.query
      .of('Task')
      .filterLocal((r) => r.fields['done'] === true)
      .watch((rows) => impDeliveries.push(rows.length), {
        immediate: false,
        mode: 'imperative',
        minGapMs: 0,
      });
    expect(impDeliveries).toEqual([]);
    engine.patch('f2-ignored', { title: 'imperative-trigger' });
    clock.advance(20);
    expect(impDeliveries).toEqual([2]);

    wDecl.stop();
    wImp.stop();
  });

  it('delivers a filterLocal watch when only a date or bytes change, whatever realm made the values', () => {
    const noteSchema: Schema = {
      types: { Note: { fields: { at: { type: 'timestamp' }, raw: { type: 'bytes' } } } },
      relations: {},
    };
    // Jest runs a test in a realm of its own, while the native module makes its values in Node's.
    const foreign = vm.runInNewContext('({ date: (ms) => new Date(ms), bytes: (list) => Uint8Array.from(list) })') as {
      date(ms: number): Date;
      bytes(list: Uint8Array): Uint8Array;
    };
    const fromOutside = (value: unknown): unknown => {
      if (value instanceof Date) return foreign.date(value.getTime());
      if (value instanceof Uint8Array) return foreign.bytes(value);
      if (Array.isArray(value)) return value.map(fromOutside);
      if (typeof value !== 'object' || value === null) return value;
      return Object.fromEntries(Object.entries(value).map(([key, held]) => [key, fromOutside(held)]));
    };
    const answering = new Set<string | symbol>(['registerWatch', 'rerunWatch', 'rerunStoredWatch', 'drainDueWatch']);
    const valuesFromOutside = (database: EarsDatabase): EarsDatabase => new Proxy(database, {
      get(target, prop) {
        const value = Reflect.get(target, prop, target) as unknown;
        if (typeof value !== 'function') return value;
        const call = (value as (...args: unknown[]) => unknown).bind(target);
        return answering.has(prop) ? (...args: unknown[]) => fromOutside(call(...args)) : call;
      },
    });
    for (const inside of [true, false]) {
      const { database } = temps.open({ schema: noteSchema });
      const clock = createFakeClock(45_000);
      const engine = createEarsEngine({ database: inside ? database : valuesFromOutside(database), clock });
      engine.create('Note', { at: new Date(1), raw: new Uint8Array([1]) }, 'n');
      const seen: Array<readonly [at: number, raw: string]> = [];
      using watch = engine.query.of('Note').filterLocal(() => true).watch((rows) => {
        const { at, raw } = rows[0]!.fields as { at: Date; raw: Uint8Array };
        expect([at instanceof Date, raw instanceof Uint8Array]).toEqual([inside, inside]);
        seen.push([at.getTime(), String(raw)]);
      }, { minGapMs: 0 });
      engine.patch('n', { at: new Date(2) });
      clock.advance(20);
      engine.patch('n', { raw: new Uint8Array([2]) });
      clock.advance(20);
      // The same values again are no change.
      engine.patch('n', { at: new Date(2), raw: new Uint8Array([2]) });
      clock.advance(20);
      expect(seen).toEqual([[1, '1'], [2, '1'], [2, '2']]);
      expect(watch.active).toBe(true);
    }
  });

  it('PR #268 Batch 3: #computeNextDelay & register watchesSettled route fatal/CLOSED errors and settle onSettled (3.3)', () => {
    for (const code of ['PANICKED', 'CLOSED'] as const) {
      // (a) tickWatches throwing inside #computeNextDelay (via notifyMutation)
      const clock = createFakeClock(50_000);
      const handle = temps.open({ schema: watchSchema });
      const rawDb = handle.database;
      let failTick = false;
      const wrappedDb = new Proxy(rawDb, {
        get(target, prop, receiver) {
          if (prop === 'tickWatches') {
            return (nowMs: number) => {
              if (failTick) throw new EarsError(code, `injected ${code} in tickWatches`);
              return target.tickWatches(nowMs);
            };
          }
          const value = Reflect.get(target, prop, receiver);
          return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
        },
      });
      const seenErrors: string[] = [];
      const engine = createEarsEngine({
        database: wrappedDb,
        clock,
        onWatchError: (e) => seenErrors.push(e.code),
      });
      const w = engine.query.of('Task').watchCount(() => {}, { minGapMs: 0 });
      // Arm an onSettled listener while a mutation is pending, then inject fatal tickWatches!
      let settledCount = 0;
      rawDb.executeWireBatch(
        (require(clientElmdbPath) as { buildWireBatch: (fn: (b: { create: (t: string, f: Record<string, unknown>) => void }) => void) => Uint8Array }).buildWireBatch(
          (b) => { b.create('Task', { title: 'dirty', done: false }); },
        ),
      );
      engine.watches.onSettled(() => {
        settledCount++;
      });
      expect(settledCount).toBe(0);
      failTick = true;
      // Creating via engine triggers notifyMutation -> #scheduleNext -> #computeNextDelay -> tickWatches throws!
      engine.create('Other', { name: 'trigger-notify' });
      expect(seenErrors).toEqual([code]);
      expect(w.active).toBe(false);
      expect(engine.watches.activeCount).toBe(0);
      expect(settledCount).toBe(1);
      expect(clock.pendingTimers).toBe(0);

      // (b) watchesSettled throwing inside register() post-callback check
      const handle2 = temps.open({ schema: watchSchema });
      const rawDb2 = handle2.database;
      let failSettled = false;
      const wrappedDb2 = new Proxy(rawDb2, {
        get(target, prop, receiver) {
          if (prop === 'watchesSettled') {
            return () => {
              if (failSettled) throw new EarsError(code, `injected ${code} in watchesSettled`);
              return target.watchesSettled();
            };
          }
          const value = Reflect.get(target, prop, receiver);
          return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
        },
      });
      const seenErrors2: string[] = [];
      const engine2 = createEarsEngine({
        database: wrappedDb2,
        clock: createFakeClock(60_000),
        onWatchError: (e) => seenErrors2.push(e.code),
      });
      const w2 = engine2.query.of('Task').watchCount(
        () => {
          failSettled = true;
        },
        { minGapMs: 0 },
      );
      expect(seenErrors2).toEqual([code]);
      expect(w2.active).toBe(false);
      expect(engine2.watches.activeCount).toBe(0);
      expect(engine2.watches.settled()).toBe(true);
    }
  });

  it('PR #268 Batch 3: throwing observer.start, finishRerun, and clock.now never wedge watch in running=true (3.4)', () => {
    // 1. Throwing observer.start & finishRerun (both ok and error paths) isolate errors and never wedge watch!
    const clock = createFakeClock(70_000);
    const handle = temps.open({ schema: watchSchema });
    const rawDb = handle.database;
    let throwObsStart = false;
    let throwObsFinish = false;
    let failRerunOnce = false;
    const wrappedDb = new Proxy(rawDb, {
      get(target, prop, receiver) {
        if (prop === 'rerunWatch') {
          return (id: number, spec: Parameters<typeof target.rerunWatch>[1], nowMs?: number, costMs?: number) => {
            if (failRerunOnce) {
              failRerunOnce = false;
              throw new EarsError('IO', 'transient rerun failure');
            }
            return target.rerunWatch(id, spec, nowMs, costMs);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      },
    });
    const errors: string[] = [];
    const counts: number[] = [];
    const engine = createEarsEngine({
      database: wrappedDb,
      clock,
      onWatchError: (e) => errors.push(e.message),
      observer: {
        start(op) {
          if (op.watch && throwObsStart) {
            throw new Error('observer.start boom');
          }
          return () => {
            if (op.watch && throwObsFinish) {
              throw new Error('observer.finish boom');
            }
          };
        },
      },
    });
    const w = engine.query.of('Task').watchCount((c) => counts.push(c), { minGapMs: 0 });
    expect(counts).toEqual([0]);

    // Throw inside observer.start -> watch still reruns and delivers!
    throwObsStart = true;
    engine.create('Task', { title: 'after-start-throw', done: false });
    clock.advance(20);
    expect(counts).toEqual([0, 1]);
    expect(errors.some((m) => m.includes('observer.start boom'))).toBe(true);
    throwObsStart = false;

    // Throw inside observer.finish on transient rerunWatch error -> abortWatchRun MUST still run so watch recovers!
    failRerunOnce = true;
    throwObsFinish = true;
    engine.create('Task', { title: 'after-finish-throw', done: false });
    clock.advance(20);
    expect(counts).toEqual([0, 1]);
    expect(errors.some((m) => m.includes('observer.finish boom'))).toBe(true);
    throwObsFinish = false;
    clock.advance(100);
    expect(counts).toEqual([0, 1, 2]);
    expect(engine.watches.settled()).toBe(true);
    w.stop();

    // 2. Throwing clock.now() right after beginWatchRun() calls abortWatchRun so watch never wedges!
    const baseClock = createFakeClock(80_000);
    let armClockThrowOnce = true;
    let throwOnNextNow = false;
    const flakyClock: EarsClock = {
      now() {
        if (throwOnNextNow) {
          throwOnNextNow = false;
          throw new Error('clock.now boom');
        }
        return baseClock.now();
      },
      setTimeout: (cb, ms) => baseClock.setTimeout(cb, ms),
      clearTimeout: (h) => baseClock.clearTimeout(h),
    };
    const handle2 = temps.open({ schema: watchSchema });
    const rawDb2 = handle2.database;
    let abortCalls = 0;
    const wrappedDb2 = new Proxy(rawDb2, {
      get(target, prop, receiver) {
        if (prop === 'beginWatchRun') {
          return (watchId: number) => {
            const began = target.beginWatchRun(watchId);
            if (armClockThrowOnce && began) {
              armClockThrowOnce = false;
              throwOnNextNow = true;
            }
            return began;
          };
        }
        if (prop === 'abortWatchRun') {
          return (watchId: number, requeueDirty: boolean, nowMs?: number) => {
            abortCalls++;
            return target.abortWatchRun(watchId, requeueDirty, nowMs);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      },
    });
    const clockErrors: string[] = [];
    const counts2: number[] = [];
    const engine2 = createEarsEngine({
      database: wrappedDb2,
      clock: flakyClock,
      onWatchError: (e) => clockErrors.push(e.message),
    });
    const w2 = engine2.query.of('Task').watchCount((c) => counts2.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
    expect(counts2).toEqual([0]);
    engine2.create('Task', { title: 'after-clock-throw', done: false });
    // Run flushSync once: beginWatchRun succeeds, then clock.now() at runStart throws -> abortWatchRun runs!
    baseClock.advance(10);
    engine2.watches.flushSync(baseClock.now());
    expect(abortCalls).toBe(1);
    expect(clockErrors.some((m) => m.includes('clock.now boom'))).toBe(true);
    // Advance past backoff and flush again -> watch is NOT wedged and delivers count = 1!
    baseClock.advance(200);
    engine2.watches.flushSync(baseClock.now());
    expect(counts2).toEqual([0, 1]);
    expect(engine2.watches.settled()).toBe(true);
    w2.stop();
  });

  it('PR #268 Batch 3: createSystemClock is monotonic integer ms and fractional clocks never kill watches (3.6)', () => {
    const sys = createSystemClock();
    const t1 = sys.now();
    const t2 = sys.now();
    expect(Number.isSafeInteger(t1)).toBe(true);
    expect(Number.isSafeInteger(t2)).toBe(true);
    expect(t2).toBeGreaterThanOrEqual(t1);

    // Fractional clock (like raw `performance.now()`) MUST NOT cause INVALID_ARGUMENT or kill watches!
    const handle = temps.open({ schema: watchSchema });
    const base = createFakeClock(1000);
    const fractionalClock: EarsClock = {
      now: () => base.now() + 0.75,
      setTimeout: (cb, ms) => base.setTimeout(cb, ms),
      clearTimeout: (h) => base.clearTimeout(h),
    };
    const errors: EarsError[] = [];
    const counts: number[] = [];
    const engine = createEarsEngine({
      database: handle.database,
      clock: fractionalClock,
      onWatchError: (e) => errors.push(e),
    });
    const w = engine.query.of('Task').watchCount((c) => counts.push(c), { minGapMs: 0 });
    expect(counts).toEqual([0]);
    engine.create('Task', { title: 'frac', done: false });
    base.advance(20);
    expect(counts).toEqual([0, 1]);
    expect(errors).toEqual([]);
    expect(w.active).toBe(true);
    expect(engine.watches.settled()).toBe(true);
    // Out-of-safe-integer `flushSync(1e20)` rejects cleanly with INVALID_ARGUMENT instead of silently swallowing.
    expect(() => engine.watches.flushSync(1e20)).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
    w.stop();

    // Throwing `observer.finish` during `register()` unregisters the Rust watch so `settled()` never wedges false!
    const handle3 = temps.open({ schema: watchSchema });
    const eng3 = createEarsEngine({
      database: handle3.database,
      clock: createFakeClock(90_000),
      observer: {
        start(op) {
          return () => {
            if (op.watch) throw new Error('register finish boom');
          };
        },
      },
    });
    expect(() => eng3.query.of('Task').watchCount(() => {}, { minGapMs: 0 })).toThrow('register finish boom');
    expect(eng3.watches.activeCount).toBe(0);
    eng3.create('Task', { title: 'after-failed-register', done: false });
    expect(eng3.watches.settled()).toBe(true);

    // Throwing `clock.now()` when a scheduled timer fires does NOT crash or strand dirty watches!
    const base4 = createFakeClock(95_000);
    let failTimerNowOnce = false;
    const timerClock: EarsClock = {
      now() {
        if (failTimerNowOnce) {
          failTimerNowOnce = false;
          throw new Error('timer fire clock boom');
        }
        return base4.now();
      },
      setTimeout: (cb, ms) => base4.setTimeout(cb, ms),
      clearTimeout: (h) => base4.clearTimeout(h),
    };
    const handle4 = temps.open({ schema: watchSchema });
    const timerErrors: string[] = [];
    const timerCounts: number[] = [];
    const eng4 = createEarsEngine({
      database: handle4.database,
      clock: timerClock,
      onWatchError: (e) => timerErrors.push(e.message),
    });
    const w4 = eng4.query.of('Task').watchCount((c) => timerCounts.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
    eng4.create('Task', { title: 'timer-resilient', done: false });
    failTimerNowOnce = true;
    base4.advance(10);
    expect(timerErrors.some((m) => m.includes('timer fire clock boom'))).toBe(true);
    expect(timerCounts).toEqual([0, 1]);
    expect(eng4.watches.settled()).toBe(true);
    w4.stop();

    // Cross-batch P2: if a sibling watch is dirtied during `registerWatch` (by a real cross-process
    // `setSchema` bump) and the new watch's `observer.finish` throws, the sibling watch MUST still be
    // scheduled and rerun cleanly without requiring a manual `flushSync()`!
    const handle5 = temps.open({ schema: watchSchema});
    const clock5 = createFakeClock(100_000);
    let failSecondRegisterFinish = false;
    const siblingCounts: number[] = [];
    const eng5 = createEarsEngine({
      database: handle5.database,
      clock: clock5,
      observer: {
        start(op) {
          return () => {
            if (op.watch && failSecondRegisterFinish) {
              failSecondRegisterFinish = false;
              throw new Error('second register finish boom');
            }
          };
        },
      },
    });
    const siblingWatch = eng5.query.of('Task').watchCount((c) => siblingCounts.push(c), {
      minGapMs: 0,
      adaptiveMultiplier: 0,
    });
    expect(siblingCounts).toEqual([0]);

    // Child process bumps schema and inserts a row without eng5 calling catchUpCrossProcess.
    execFileSync(
      process.execPath,
      [
        '-e',
        `const { Database } = require(${JSON.stringify(nativeElmdbPath)});
         const { buildWireBatch } = require(${JSON.stringify(clientElmdbPath)});
         const db = Database.open(${JSON.stringify(handle5.path)});
         try {
           db.setSchema({
             types: {
               Task: {
                 fields: {
                   title: { type: 'string' },
                   done: { type: 'boolean' },
                   priority: { type: 'integer', optional: true },
                 },
                 indexes: { byDone: { kind: 'value', fields: ['done'] } },
               },
               Other: { fields: { name: { type: 'string' } }, indexes: {} },
             },
             relations: {},
           });
           db.executeWireBatch(buildWireBatch((b) => { b.create('Task', { title: 'from-peer', done: false }, 'peer-t1'); }));
         } finally {
           db.close();
         }`,
      ],
      { stdio: 'inherit' },
    );

    // Registering a new watch on eng5 discovers the peer schema bump (dirtying siblingWatch),
    // then throws in `observer.finish`. The new watch is unregistered, AND siblingWatch is scheduled!
    failSecondRegisterFinish = true;
    expect(() => eng5.query.of('Task').watchCount(() => {}, { minGapMs: 0 })).toThrow('second register finish boom');
    expect(eng5.watches.activeCount).toBe(1);
    clock5.advance(10);
    expect(siblingCounts).toEqual([0, 1]);
    expect(eng5.watches.settled()).toBe(true);
    siblingWatch.stop();

    // PR #272 review fixes:
    // (a) Throwing custom clock `clearTimeout` during `register()` cleanup must NOT mask `observer.finish()`'s
    //     error and must still clear active watches & settle `onSettled()`.
    const handle6 = temps.open({ schema: watchSchema });
    const base6 = createFakeClock(110_000);
    let throwOnClearTimeout = false;
    let failSettledFatal = false;
    const hostileClearClock: EarsClock = {
      now: () => base6.now(),
      setTimeout: (cb, ms) => base6.setTimeout(cb, ms),
      clearTimeout(h) {
        base6.clearTimeout(h);
        if (throwOnClearTimeout) throw new Error('clock clearTimeout boom');
      },
    };
    const wrappedDb6 = new Proxy(handle6.database, {
      get(target, prop, receiver) {
        if (prop === 'watchesSettled') {
          return () => {
            if (failSettledFatal) throw new EarsError('PANICKED', 'simulated handle panic');
            return target.watchesSettled();
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      },
    });
    let closeAndThrowInFinish = false;
    let settledResolved = false;
    const eng6 = createEarsEngine({
      database: wrappedDb6,
      clock: hostileClearClock,
      observer: {
        start(op) {
          return () => {
            if (op.watch && closeAndThrowInFinish) {
              closeAndThrowInFinish = false;
              failSettledFatal = true;
              throw new Error('original finish error');
            }
          };
        },
      },
    });
    const w6 = eng6.query.of('Task').watchCount(() => {}, { minGapMs: 500, adaptiveMultiplier: 0 });
    eng6.create('Task', { title: 'arm-timer', done: false }); // arms timer on w6
    const unsubSettled6 = eng6.watches.onSettled(() => {
      settledResolved = true;
    });
    throwOnClearTimeout = true;
    closeAndThrowInFinish = true;
    expect(() => eng6.query.of('Task').watchCount(() => {}, { minGapMs: 0 })).toThrow('original finish error');
    expect(w6.active).toBe(false);
    expect(eng6.watches.activeCount).toBe(0);
    expect(eng6.watches.settled()).toBe(true);
    expect(settledResolved).toBe(true);
    unsubSettled6();

    // (b) Hostile getter on `options.onError` / `options.immediate` fails BEFORE registering in Rust (no leak).
    const handle7 = temps.open({ schema: watchSchema });
    const eng7 = createEarsEngine({ database: handle7.database, clock: createFakeClock(120_000) });
    const hostileOpts = {
      get onError() {
        throw new Error('hostile onError getter');
      },
    };
    expect(() => eng7.query.of('Task').watchCount(() => {}, hostileOpts as never)).toThrow('hostile onError getter');
    expect(eng7.watches.activeCount).toBe(0);
    eng7.create('Task', { title: 'no-leak-7', done: false });
    expect(eng7.watches.settled()).toBe(true);
  });

  it('Phase 0B: clamps backward custom clock steps, rejects cross-engine flushSync in txn, and runs notifyMutation in finally', () => {
    // 1. Custom clock stepping backward MUST clamp monotonically to previous high-water mark!
    const handle1 = temps.open({ schema: watchSchema });
    let currentTime = 50_000;
    const timers = new Map<number, () => void>();
    let nextTimer = 1;
    const backwardClock = {
      now: () => currentTime,
      setTimeout: (cb: () => void, _delay: number) => {
        const id = nextTimer++;
        timers.set(id, cb);
        return id;
      },
      clearTimeout: (id: unknown) => {
        timers.delete(id as number);
      },
    };
    const eng1 = createEarsEngine({ database: handle1.database, clock: backwardClock });
    const counts: number[] = [];
    eng1.query.of('Task').watchCount((c) => counts.push(c), { minGapMs: 100, adaptiveMultiplier: 0 });
    expect(counts).toEqual([0]);
    // Step clock BACKWARD by 40s, then mutate -> clamped nowMs stays 50_000 (not 10_000)!
    currentTime = 10_000;
    eng1.create('Task', { title: 'back-clock', done: false }, 'bc-1');
    // Advancing clock to 50_100 satisfies minGapMs=100 from 50_000 cleanly!
    currentTime = 50_100;
    for (const cb of [...timers.values()]) {
      timers.clear();
      cb();
    }
    expect(counts).toEqual([0, 1]);

    // 2. Cross-engine `watches.flushSync()` sharing the same `Database` handle MUST reject with
    //    `INVALID_ARGUMENT` while the first engine is inside `transact()` (via Rust `pendingCommitSeq()`).
    const eng2 = createEarsEngine({ database: handle1.database, clock: createFakeClock(60_000) });
    eng2.query.of('Task').watchCount(() => {}, { minGapMs: 0 });
    eng1.transact(() => {
      expect(() => eng2.watches.flushSync()).toThrow(
        expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
      );
    });

    // 3. Failing mutating operations (`batch`, `transact`, `setSchema`, `renameType`, `rebuild`, `setEmbeddings`)
    //    still run `notifyMutation()` in `finally` without masking the thrown DB error!
    let nowCalls = 0;
    const probeClock = {
      now: () => {
        nowCalls++;
        return 70_000 + nowCalls;
      },
      setTimeout: (_cb: () => void, _d: number) => 1,
      clearTimeout: () => {},
    };
    const handle3 = temps.open({ schema: watchSchema });
    const eng3 = createEarsEngine({ database: handle3.database, clock: probeClock });
    eng3.query.of('Task').watchCount(() => {}, { minGapMs: 1000, adaptiveMultiplier: 0 });
    const beforeCalls = nowCalls;
    expect(() => eng3.create('NoSuchType', {})).toThrow(expect.objectContaining({ code: 'UNKNOWN_TYPE' }));
    expect(nowCalls).toBeGreaterThan(beforeCalls);

    const beforeTransact = nowCalls;
    expect(() =>
      eng3.transact(() => {
        throw new Error('boom-transact');
      }),
    ).toThrow('boom-transact');
    expect(nowCalls).toBeGreaterThan(beforeTransact);

    const beforeRename = nowCalls;
    expect(() => eng3.admin.renameType('NoSuchType', 'Other')).toThrow(
      expect.objectContaining({ code: 'UNKNOWN_TYPE' }),
    );
    expect(nowCalls).toBeGreaterThan(beforeRename);

    const beforeRebuild = nowCalls;
    expect(() => eng3.admin.rebuild('noSuchIndex')).toThrow(
      expect.objectContaining({ code: 'UNKNOWN_INDEX' }),
    );
    expect(nowCalls).toBeGreaterThan(beforeRebuild);

    const beforeEmbed = nowCalls;
    expect(() => eng3.setEmbeddings('noSuchVec', 'missing', [[1, 0]])).toThrow();
    expect(nowCalls).toBeGreaterThan(beforeEmbed);

    // 4. On `transact()` abort, observer `finish({ outcome: 'aborted' })` runs AFTER `txnDepth--`
    //    so `watches.flushSync()` is permitted inside the abort finish callback.
    let abortFinishCalled = false;
    const handle4 = temps.open({ schema: watchSchema });
    const eng4 = createEarsEngine({
      database: handle4.database,
      clock: createFakeClock(80_000),
      observer: {
        start(op) {
          return (res) => {
            if (op.kind === 'unit' && res.outcome === 'aborted') {
              abortFinishCalled = true;
              expect(() => eng4.watches.flushSync()).not.toThrow();
            }
          };
        },
      },
    });
    expect(() =>
      eng4.transact(() => {
        throw new Error('abort-for-observer');
      }),
    ).toThrow('abort-for-observer');
    expect(abortFinishCalled).toBe(true);

    // 5. P1-10: filterLocal dedup serializer distinguishes BigInt from plain object with __elmdb_dedup_tag__
    const dedupSchema: Schema = {
      types: {
        Item: {
          fields: {
            val: { type: 'any', optional: true },
          },
          indexes: {},
        },
      },
      relations: {},
    };
    const handle5 = temps.open({ schema: dedupSchema });
    const clock5 = createFakeClock(90_000);
    const eng5 = createEarsEngine({ database: handle5.database, clock: clock5 });
    eng5.create('Item', { val: { __elmdb_dedup_tag__: 'bigint', v: '1' } }, 'it-1');
    const deliveries: unknown[] = [];
    const w5 = eng5.query
      .of('Item')
      .filterLocal(() => true)
      .watch((rows) => deliveries.push(rows[0]?.fields['val']), { minGapMs: 0, adaptiveMultiplier: 0 });
    expect(deliveries).toHaveLength(1);
    eng5.patch('it-1', { val: 1 });
    clock5.advance(10);
    expect(deliveries).toHaveLength(2);
    w5.stop();

    // 6. P2-14 & P2-15: Transient tickWatches error notifies onWatchError and schedules bounded retry,
    //    and healthy watch drains honor watchTurnSliceMs cooperatively.
    const handle6 = temps.open({ schema: watchSchema });
    const clock6 = createFakeClock(100_000);
    const errors6: string[] = [];
    let failTickOnce = true;
    const origTick = handle6.database.tickWatches.bind(handle6.database);
    const wrappedDb = new Proxy(handle6.database, {
      get(target, prop) {
        if (prop === 'tickWatches') {
          return (nowMs: number) => {
            if (failTickOnce) {
              failTickOnce = false;
              const err = Object.assign(new Error('transient io hiccup'), { code: 'IO' });
              throw err;
            }
            return origTick(nowMs);
          };
        }
        const val = Reflect.get(target, prop, target) as unknown;
        return typeof val === 'function' ? (val as (...args: unknown[]) => unknown).bind(target) : val;
      },
    });
    const eng6 = createEarsEngine({
      database: wrappedDb,
      clock: clock6,
      onWatchError: (e) => errors6.push(e.code),
      watchTurnSliceMs: 5,
    });
    const counts6: number[] = [];
    const w6 = eng6.query.of('Task').watchCount((c) => counts6.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
    eng6.create('Task', { title: 'after-transient-tick', done: false });
    clock6.advance(10);
    // Transient tick error reported and retried after backoff without dropping watch updates.
    clock6.advance(100);
    expect(errors6).toContain('IO');
    expect(counts6).toEqual([0, 1]);
    w6.stop();
  });

  it('runs all due watches from one list, with an observer or a second engine, and keeps their order', () => {
    for (const shared of [false, true]) {
      const clock = createFakeClock();
      const { database } = temps.open({ schema: watchSchema });
      const native = countNativeCalls(database);
      const engine = createEarsEngine({ database, clock, ...(!shared && { observer: { start: () => () => {} } }) });
      const other = createEarsEngine({ database, clock });
      const theirs: number[] = [];
      if (shared) other.query.of('Task').watchCount((count) => theirs.push(count), { minGapMs: 0, adaptiveMultiplier: 0 });
      const ran: number[] = [];
      const watches = Array.from({ length: 200 }, (_, i) => engine.query.of('Task').watchCount(() => {
        ran.push(i);
        // One that is stopped while it is in the list doesn't run, and one that a callback makes due again does.
        if (i === 10) watches[20]!.stop();
        if (i === 199 && ran.length < 300) engine.create('Task', { title: 'again', done: false });
      }, { immediate: false, minGapMs: 0, adaptiveMultiplier: 0 }));
      engine.create('Task', { title: 'a', done: false });
      native.reset();
      engine.watches.flushSync();
      const once = Array.from({ length: 200 }, (_, i) => i).filter((i) => i !== 20);
      expect(ran).toEqual([...once, ...once]);
      expect(native.calls['beginWatchRun']).toBe(398);
      // As many as there are lists, and some to find that nothing is left.
      expect(native.calls['tickWatches']).toBeLessThan(10);
      expect(theirs).toEqual(shared ? [0] : []);
      clock.advance(10);
      expect(theirs).toEqual(shared ? [0, 2] : []);
      expect(engine.watches.settled()).toBe(true);
    }
  });

  it('does not look at all watches again for each run of a single engine with many', () => {
    for (const watches of [20, 600]) {
      const clock = createFakeClock();
      const database = temps.open({ schema: watchSchema }).database as EarsDatabase & { drainDueWatch(...args: unknown[]): unknown };
      let calls = 0;
      const { drainDueWatch } = database;
      database.drainDueWatch = (...args) => {
        calls++;
        return drainDueWatch.apply(database, args);
      };
      const engine = createEarsEngine({ database, clock });
      const ran: number[] = [];
      for (let i = 0; i < watches; i++) {
        engine.query.of('Task').watchCount(() => ran.push(i), { immediate: false, minGapMs: 0, adaptiveMultiplier: 0 });
      }
      engine.create('Task', { title: 'a', done: false });
      engine.watches.flushSync();
      expect(ran).toEqual(Array.from({ length: watches }, (_, i) => i));
      expect(engine.watches.settled()).toBe(true);
      expect(calls).toBeLessThan(50);
    }
  });

  it('runs healthy watches once each beside many that fail, without asking for the due ones after each failure', () => {
    const clock = createFakeClock();
    const { database } = temps.open({ schema: watchSchema });
    const native = countNativeCalls(database);
    const failing = new Set<number>();
    const rerun = database.rerunWatch.bind(database);
    database.rerunWatch = (watchId, ...rest) => {
      if (failing.has(watchId)) throw new EarsError('IO', 'disk unplugged');
      return rerun(watchId, ...rest);
    };
    const errors: string[] = [];
    const engine = createEarsEngine({ database, clock, onWatchError: (error) => errors.push(error.message) });
    const counts = Array.from({ length: 100 }, () => [] as number[]);
    counts.forEach((seen, i) => {
      const watch = engine.query.of('Task').watchCount((count) => seen.push(count), { minGapMs: 0, adaptiveMultiplier: 0 });
      if (i % 2 === 0) failing.add(watch.id);
    });
    engine.create('Task', { title: 'a', done: false });
    native.reset();
    engine.watches.flushSync();
    expect(errors).toHaveLength(50);
    expect(counts.filter((seen) => seen.length === 2)).toHaveLength(50);
    expect(native.calls['tickWatches']).toBeLessThan(10);
    failing.clear();
    clock.advance(100);
    expect(counts.every((seen) => seen.join() === '0,1')).toBe(true);
    expect(errors).toHaveLength(50);
  });

  it('goes on with watches when the clock is set back or ahead, and does not wait for it to return', () => {
    const minute = 60_000;
    const day = 24 * 60 * minute;
    // Each clock is off by the first amount for a while, and by the second from then on.
    const steps: Record<string, readonly [first: number, then: number]> = {
      'back by 40 s': [-40_000, -40_000],
      'back by 2 h': [-120 * minute, -120 * minute],
      'back to 1970': [-10 * day, -10 * day],
      'ahead by a day, and back': [day, 0],
      'far past every date, and back': [Number.MAX_SAFE_INTEGER, 0],
      'far past every date for good': [Number.MAX_SAFE_INTEGER / 2, Number.MAX_SAFE_INTEGER / 2],
    };
    for (const [name, [first, then]] of Object.entries(steps)) {
      const base = createFakeClock(10 * day);
      let offBy = 0;
      const clock: EarsClock = { now: () => base.now() + offBy, setTimeout: base.setTimeout, clearTimeout: base.clearTimeout };
      const { database } = temps.open({ schema: watchSchema });
      const engine = createEarsEngine({ database, clock });
      const counts: number[] = [];
      using watch = engine.query.of('Task').watchCount((count) => counts.push(count), { minGapMs: 100, adaptiveMultiplier: 0 });
      const add = (): void => { engine.create('Task', { title: 't', done: false }); };
      base.advance(100);
      add();
      base.advance(100);
      expect(counts, name).toEqual([0, 1]);

      offBy = first;
      add();
      base.advance(200);
      offBy = then;
      add();
      base.advance(200);
      add();
      base.advance(200);
      expect(counts, name).toEqual([0, 1, 2, 3, 4]);

      // A time passed to flushSync() is one of this clock, wherever it stands.
      add();
      expect(engine.watches.flushSync(clock.now()), name).toBe(1);
      add();
      expect(engine.watches.flushSync(clock.now() + 99), name).toBe(0);
      expect(engine.watches.flushSync(clock.now() + 100), name).toBe(1);
      expect(counts, name).toEqual([0, 1, 2, 3, 4, 5, 6]);
      expect([watch.active, engine.watches.settled(), base.pendingTimers], name).toEqual([true, true, 0]);
    }
  });

  it('lets the database time a run, and does not charge a run with the cost of the one before', () => {
    // An observer or an adapter turns off the native call that does all in one.
    for (const method of ['rerunStoredWatch', 'rerunWatch'] as const) {
      const clock = createFakeClock();
      const database = temps.open({ schema: watchSchema }).database as EarsDatabase & {
        rerunStoredWatch(watchId: number, nowMs: number, costMs?: number): ReturnType<EarsDatabase['rerunWatch']>;
      };
      const costs: Array<number | null | undefined> = [];
      const { rerunStoredWatch, rerunWatch } = database;
      if (method === 'rerunStoredWatch') {
        database.rerunStoredWatch = (watchId, nowMs, costMs) => {
          costs.push(costMs);
          clock.advance(500);
          return rerunStoredWatch.call(database, watchId, nowMs, costMs);
        };
      } else {
        database.rerunWatch = (watchId, spec, nowMs, costMs) => {
          costs.push(costMs);
          clock.advance(500);
          return rerunWatch.call(database, watchId, spec, nowMs, costMs);
        };
      }
      const engine = createEarsEngine({ database, clock, observer: { start: () => () => {} } });
      const counts: number[] = [];
      engine.query.of('Task').watchCount((count) => counts.push(count));
      for (const title of ['a', 'b', 'c']) {
        engine.create('Task', { title, done: false });
        clock.advance(10_000);
      }
      expect(counts).toEqual([0, 1, 2, 3]);
      expect(costs, method).toEqual([undefined, undefined, undefined]);
    }
  });

  it('does not make a watch wait for days when the clock is set ahead during its run', () => {
    const base = createFakeClock(50_000);
    let offBy = 0;
    let jump = 0;
    const { database } = temps.open({ schema: watchSchema });
    const engine = createEarsEngine({
      database,
      clock: { now: () => base.now() + offBy, setTimeout: base.setTimeout, clearTimeout: base.clearTimeout },
      observer: { start: (op) => () => { if (op.watch) offBy += jump; } },
    });
    const counts: number[] = [];
    using _watch = engine.query.of('Task').watchCount((count) => counts.push(count));
    jump = 24 * 60 * 60 * 1000;
    for (let i = 0; i < 3; i++) {
      engine.create('Task', { title: 't', done: false });
      base.advance(5 * 60_000);
      jump = 0;
    }
    expect(counts).toEqual([0, 1, 2, 3]);
  });

  it('Stack 4: per-handle watch ownership isolates sibling engines, TimerSlot survives sync clocks, and openEngine wakes cross-process automatically', async () => {
    // 1. Two `createEarsEngine` instances sharing ONE `Database`: second engine draining or stopping
    //    MUST NEVER unregister or disturb the first engine's watches!
    const { database } = temps.open({ schema: watchSchema, buildPolicy: 'eager' });
    const clockA = createFakeClock(10_000);
    const clockB = createFakeClock(10_000);
    const engA = createEarsEngine({ database, clock: clockA });
    const engB = createEarsEngine({ database, clock: clockB });

    const seenA: number[] = [];
    const seenB: number[] = [];
    const wA = engA.query.of('Task').watchCount((c) => seenA.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
    const wB = engB.query.of('Task').watchCount((c) => seenB.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
    expect(seenA).toEqual([0]);
    expect(seenB).toEqual([0]);

    engB.create('Task', { title: 'shared-1', done: false }, 'sh-1');
    // Engine B drains its own watch ONLY — Engine A's watch must stay registered and receive the update!
    expect(engB.watches.flushSync(10_100)).toBe(1);
    expect(seenB).toEqual([0, 1]);
    expect(seenA).toEqual([0]);

    // Stopping all watches on Engine B leaves Engine A's watch alive!
    engB.watches.stopAll();
    expect(engB.watches.activeCount).toBe(0);
    expect(engA.watches.activeCount).toBe(1);

    expect(engA.watches.flushSync(10_200)).toBe(1);
    expect(seenA).toEqual([0, 1]);

    engA.create('Task', { title: 'shared-2', done: false }, 'sh-2');
    expect(engA.watches.flushSync(10_300)).toBe(1);
    expect(seenA).toEqual([0, 1, 2]);
    wA.stop();
    wB.stop();

    // 2. Shared TimerSlot sync-clock safety: a synchronous `AfterClock` firing `run()` inline before
    //    returning `cancel` MUST NOT overwrite a re-armed cancel handle!
    const { database: dbSync } = temps.open({ schema: watchSchema, buildPolicy: 'eager' });
    let syncNow = 1000;
    let firstCancelCalls = 0;
    let secondCancelCalls = 0;
    let callIdx = 0;
    const syncAfterClock: AfterClock = {
      now: () => syncNow,
      after: (_ms, run) => {
        const idx = ++callIdx;
        if (idx === 1) {
          syncNow += 50;
          run(); // fires inline before returning cancel!
          return () => {
            firstCancelCalls += 1;
          };
        }
        return () => {
          secondCancelCalls += 1;
        };
      },
    };
    const engSync = createEarsEngine({ database: dbSync, clock: syncAfterClock });
    const seenSync: number[] = [];
    const wSync = engSync.query.of('Task').watchCount((c) => {
      seenSync.push(c);
      if (c === 1) {
        // Trigger a second mutation inside callback so TimerSlot re-arms inside inline `run()`.
        syncNow += 5;
        engSync.create('Task', { title: 'rearm-2', done: false }, 'ra-2');
      }
    }, { minGapMs: 20, adaptiveMultiplier: 0 });
    syncNow += 30;
    engSync.create('Task', { title: 'rearm-1', done: false }, 'ra-1');
    // Stopping must cancel the SECOND (live) timer, NOT the stale first cancel handle!
    wSync.stop();
    expect(firstCancelCalls).toBe(0);
    expect(secondCancelCalls).toBe(1);

    // 3. Built-in cross-process wake via `openEngine`: Process B writes -> Process A's watch fires
    //    automatically WITHOUT Process A manually calling `watches.catchUpCrossProcess()`!
    const xpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-stack4-xpwake-'));
    const engXp = openEngine({ path: xpDir, schema: watchSchema, buildPolicy: 'eager' });
    try {
      const seenXp: number[] = [];
      let resolveWake!: () => void;
      const woke = new Promise<void>((resolve) => {
        resolveWake = resolve;
      });
      const wXp = engXp.query.of('Task').watchCount(
        (c) => {
          seenXp.push(c);
          if (c >= 1) resolveWake();
        },
        { minGapMs: 0, adaptiveMultiplier: 0 },
      );
      expect(seenXp).toEqual([0]);

      execFileSync(
        process.execPath,
        [
          '-e',
          `const { Database } = require(${JSON.stringify(nativeElmdbPath)});
           const { buildWireBatch } = require(${JSON.stringify(clientElmdbPath)});
           const db2 = Database.open(${JSON.stringify(xpDir)});
           try {
             db2.executeWireBatch(buildWireBatch((b) => { b.create('Task', { title: 'auto-wake', done: false }, 'xp-1'); }));
           } finally {
             db2.close();
           }`,
        ],
        { stdio: 'inherit' },
      );

      await Promise.race([
        woke,
        new Promise<never>((_, reject) => {
          setTimeout(() => reject(new Error('timed out waiting for automatic cross-process wake')), 5_000);
        }),
      ]);
      expect(seenXp).toEqual([0, 1]);
      wXp.stop();
    } finally {
      engXp.admin.close();
      fs.rmSync(xpDir, { recursive: true, force: true });
    }
  });

  it('delivers live watch updates during sustained real-clock setImmediate write loops without timer starvation', async () => {
    const handle = temps.open({ schema: watchSchema});
    const engine = createEarsEngine({ database: handle.database });
    engine.create('Task', { title: 'hot', done: false }, 't-hot');

    let deliveriesDuringWrites = 0;
    let measuring = false;
    const watch = engine.query.of('Task').watch(
      () => {
        if (measuring) deliveriesDuringWrites++;
      },
      { minGapMs: 16, adaptiveMultiplier: 0 },
    );
    engine.watches.flushSync();

    measuring = true;
    const started = performance.now();
    let writes = 0;
    await new Promise<void>((resolve, reject) => {
      const step = () => {
        try {
          if (performance.now() - started >= 150 && writes >= 20) {
            resolve();
            return;
          }
          engine.patch('t-hot', { title: `v-${writes}` });
          writes++;
          setImmediate(step);
        } catch (err) {
          reject(err);
        }
      };
      setImmediate(step);
    });
    measuring = false;
    await engine.watches.settledAsync();
    expect(writes).toBeGreaterThanOrEqual(20);
    expect(deliveriesDuringWrites).toBeGreaterThan(0);
    watch.stop();

    // settledAsync() rejects cleanly (never throws synchronously) if watchesSettled() throws a fatal error.
    const handle2 = temps.open({ schema: watchSchema });
    let failSettled = false;
    const throwingDb = new Proxy(handle2.database, {
      get(target, prop) {
        if (prop === 'watchesSettled') {
          return () => {
            if (failSettled) throw new EarsError('PANICKED', 'synthetic fatal handle');
            return target.watchesSettled();
          };
        }
        const val = Reflect.get(target, prop, target);
        return typeof val === 'function' ? val.bind(target) : val;
      },
    });
    const engine2 = createEarsEngine({ database: throwingDb });
    engine2.query.of('Task').watchCount(() => {}, { minGapMs: 0 });
    failSettled = true;
    let syncThrew = false;
    let settledPromise: Promise<void>;
    try {
      settledPromise = engine2.watches.settledAsync();
    } catch {
      syncThrew = true;
      settledPromise = Promise.resolve();
    }
    expect(syncThrew).toBe(false);
    await expect(settledPromise).rejects.toMatchObject({ code: 'PANICKED' });
  });

  it('Stage 1C: flushSync converges closure->query writes and fatal fail-stop tears down closure watches', async () => {
    const handle = temps.open({ schema: watchSchema });
    const clock = createFakeClock(20_000);
    const engine = createEarsEngine({ database: handle.database, clock });

    const queryCounts: number[] = [];
    const qw = engine.query.of('Task').watchCount((c) => queryCounts.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
    expect(queryCounts).toEqual([0]);

    // Closure watch writes a follow-up Task once when it sees 1 task, dirtying the query watch.
    let mirrored = false;
    const cw = engine.watch(
      () => engine.query.of('Task').count(),
      (count) => {
        if (count === 1 && !mirrored) {
          mirrored = true;
          engine.create('Task', { title: 'from-closure-watch', done: true }, 't-mirror');
        }
      },
    );
    engine.watches.flushSync();
    expect(engine.watches.caughtUp()).toBe(true);

    engine.create('Task', { title: 'trigger', done: false }, 't-trigger');
    // One `flushSync()` call must converge BOTH the closure watch's write AND the resulting query watch update!
    engine.watches.flushSync();
    expect(queryCounts[queryCounts.length - 1]).toBe(2);
    expect(engine.watches.caughtUp()).toBe(true);
    qw.stop();
    cw.stop();

    // Fatal handle error on WatchPump must also stop active closure watches (`#failStopHandle -> stopAll()`).
    const handle2 = temps.open({ schema: watchSchema });
    const clock2 = createFakeClock(30_000);
    let failTick = false;
    const flakyDb = new Proxy(handle2.database, {
      get(target, prop) {
        if (prop === 'beginWatchRun') {
          return (watchId: number) => {
            if (failTick) throw new EarsError('PANICKED', 'fatal pump failure');
            return target.beginWatchRun(watchId);
          };
        }
        const val = Reflect.get(target, prop, target);
        return typeof val === 'function' ? val.bind(target) : val;
      },
    });
    const errors2: EarsError[] = [];
    const engine2 = createEarsEngine({ database: flakyDb, clock: clock2, onWatchError: (e) => errors2.push(e) });
    engine2.query.of('Task').watchCount(() => {}, { minGapMs: 0, adaptiveMultiplier: 0 });
    let closureRuns = 0;
    engine2.watch(
      () => engine2.query.of('Task').count(),
      () => {
        closureRuns++;
      },
    );
    engine2.watches.flushSync();
    const runsBeforeFail = closureRuns;
    failTick = true;
    engine2.create('Task', { title: 'boom', done: false });
    engine2.watches.flushSync();
    expect(errors2.some((e) => e.code === 'PANICKED')).toBe(true);
    // Closure watch must now be stopped and must not run on subsequent timer ticks, and registering
    // a new closure watch on the fail-stopped engine must fail cleanly with CLOSED (L1).
    clock2.advance(500);
    expect(closureRuns).toBe(runsBeforeFail);
    expect(() => engine2.watch(() => 1, () => {})).toThrowError(expect.objectContaining({ code: 'CLOSED' }));

    // H2: `settledAsync()` registered during an aborted `transact()` with zero query watches must resolve!
    const handle3 = temps.open({ schema: watchSchema });
    const engine3 = createEarsEngine({ database: handle3.database });
    let settledDuringAbort: Promise<void> | undefined;
    expect(() =>
      engine3.transact(() => {
        settledDuringAbort = engine3.watches.settledAsync();
        throw new Error('abort-settled');
      }),
    ).toThrow('abort-settled');
    expect(settledDuringAbort).toBeDefined();
    // Must resolve on next microtask rather than hanging forever.
    let resolved = false;
    await settledDuringAbort!.then(() => {
      resolved = true;
    });
    expect(resolved).toBe(true);

    // M1: Calling `watches.flushSync()` inside `engine.read()` is refused, and neither fails nor
    // unregisters a dirty query watch.
    const handle4 = temps.open({ schema: watchSchema });
    const clock4 = createFakeClock(40_000);
    const errors4: EarsError[] = [];
    const counts4: number[] = [];
    const engine4 = createEarsEngine({ database: handle4.database, clock: clock4, onWatchError: (e) => errors4.push(e) });
    const qw4 = engine4.query.of('Task').watchCount((c) => counts4.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
    expect(counts4).toEqual([0]);
    engine4.create('Task', { title: 't1', done: false });
    engine4.read(() => {
      expect(() => engine4.watches.flushSync()).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
    });
    expect(errors4).toEqual([]);
    expect(qw4.active).toBe(true);
    // Once outside `engine.read()` the watch delivers the update, with no backoff to wait for.
    engine4.watches.flushSync();
    expect(counts4).toEqual([0, 1]);
    qw4.stop();
  });

  it('closure watch skips unrelated commits (0 reruns) via read_tracked and wakes on related/absent-key/cross-process commits', async () => {
    const clock = createFakeClock(50_000);
    const handle = temps.open({ schema: watchSchema });
    const engine = createEarsEngine({ database: handle.database, clock });
    engine.create('Task', { title: 'init', done: false }, 't-watched');

    let readCalls = 0;
    const heardValues: Array<string | null> = [];
    const wExisting = engine.watch(
      () => {
        readCalls++;
        const row = engine.get('t-watched');
        return row ? (row.fields.title as string) : null;
      },
      (title) => {
        heardValues.push(title);
      },
    );

    let absentReadCalls = 0;
    const absentValues: Array<string | null> = [];
    const wAbsent = engine.watch(
      () => {
        absentReadCalls++;
        const row = engine.get('t-future');
        return row ? (row.fields.title as string) : null;
      },
      (title) => {
        absentValues.push(title);
      },
    );

    // Initial run fires once for each watch.
    clock.advance(5);
    expect(readCalls).toBe(1);
    expect(heardValues).toEqual(['init']);
    expect(absentReadCalls).toBe(1);
    expect(absentValues).toEqual([null]);

    // Unrelated commits to `Other` and sibling `Task` MUST trigger 0 reruns!
    engine.create('Other', { name: 'noise-1' }, 'o-1');
    engine.create('Task', { title: 'sibling', done: true }, 't-sibling');
    clock.advance(100);
    await wExisting.caughtUp({ soon: true });
    await wAbsent.caughtUp({ soon: true });
    expect(readCalls).toBe(1);
    expect(heardValues).toEqual(['init']);
    expect(absentReadCalls).toBe(1);
    expect(absentValues).toEqual([null]);

    // Related patch to `t-watched` re-runs ONLY `wExisting`!
    engine.patch('t-watched', { title: 'updated' });
    clock.advance(10);
    expect(readCalls).toBe(2);
    expect(heardValues).toEqual(['init', 'updated']);
    expect(absentReadCalls).toBe(1);

    // Creating previously absent `t-future` re-runs ONLY `wAbsent`!
    engine.create('Task', { title: 'born', done: false }, 't-future');
    clock.advance(10);
    expect(readCalls).toBe(2);
    expect(absentReadCalls).toBe(2);
    expect(absentValues).toEqual([null, 'born']);

    // Calling `caughtUp()` inside an active `transact()` must NOT deadlock (Critical #1).
    let caughtUpDuringTxn: Promise<void> | undefined;
    engine.transact(() => {
      engine.create('Other', { name: 'inside-txn' }, 'o-txn');
      caughtUpDuringTxn = wExisting.caughtUp({ soon: true });
    });
    clock.advance(10);
    await caughtUpDuringTxn;
    expect(readCalls).toBe(2);

    wExisting.stop();
    wAbsent.stop();

    // Native default cross-process wake (`registerFoundElsewhere`) delivers cross-process commits cleanly!
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'elmdb-stage2d-xproc-'));
    try {
      const reader = openEngine({ path: dir, schema: watchSchema });
      try {
        const seen: number[] = [];
        // The first wake subscription must attach after this read unwinds.
        const w = reader.read(() => reader.watch(
          () => reader.query.of('Task').count(),
          (c) => {
            seen.push(c);
          },
        ));
        await w.caughtUp({ soon: true });
        expect(seen).toEqual([0]);

        // Commit from a separate OS process!
        const script = `
          const { Database } = require(${JSON.stringify(nativeElmdbPath)});
          const { buildWireBatch } = require(${JSON.stringify(clientElmdbPath)});
          const db = Database.open(${JSON.stringify(dir)});
          db.executeWireBatch(buildWireBatch((b) => {
            b.create('Task', { title: 'remote', done: false }, 'xproc-1');
          }));
          db.close();
        `;
        execFileSync(process.execPath, ['-e', script], { stdio: 'pipe' });

        // Wait for native `onFoundElsewhere` wake to deliver count === 1 (no fs.watch/setInterval)!
        const deadline = Date.now() + 5000;
        while (seen[seen.length - 1] !== 1 && Date.now() < deadline) {
          await new Promise((r) => setTimeout(r, 15));
        }
        expect(seen).toEqual([0, 1]);
        w.stop();
      } finally {
        reader.admin.close();
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('createEarsEngine hears other processes on any handle, as openEngine does, unless crossProcessWake is false', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-default-wake-'));
    openDatabase({ path: dir, schema: watchSchema }).close();
    const writer = `
      const { Database } = require(${JSON.stringify(nativeElmdbPath)});
      const { buildWireBatch } = require(${JSON.stringify(clientElmdbPath)});
      const db = Database.open(${JSON.stringify(dir)});
      db.executeWireBatch(buildWireBatch((b) => { b.create('Task', { title: 'remote', done: false }); }));
      db.close();
    `;
    const handles: EarsDatabase[] = [
      openDatabase({ path: dir }),
      openDatabase({ path: dir, readOnly: true }),
      Database.open(dir),
    ];
    const deaf = createEarsEngine({ database: openDatabase({ path: dir }), crossProcessWake: false });
    const engines = handles.map((database) => createEarsEngine({ database }));
    try {
      const count = (engine: EarsEngine, seen: number[]): WatchHandle => engine.query.of('Task').watchCount((n) => seen.push(n));
      const heard = engines.map((): number[] => []);
      const unheard: number[] = [];
      engines.forEach((engine, i) => count(engine, heard[i]!));
      count(deaf, unheard);
      execFileSync(process.execPath, ['-e', writer], { stdio: 'pipe' });
      const deadline = Date.now() + 10_000;
      while (heard.some((seen) => seen.at(-1) !== 1) && Date.now() < deadline) await new Promise((r) => setTimeout(r, 15));
      expect(heard).toEqual([[0, 1], [0, 1], [0, 1]]);
      expect(unheard).toEqual([0]);
      // It can still ask.
      deaf.watches.catchUpCrossProcess();
      deaf.watches.flushSync();
      expect(unheard).toEqual([0, 1]);
    } finally {
      for (const engine of [...engines, deaf]) engine.admin.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('Stage 3B: single-crossing drainDueWatch fast path delivers updates and falls back safely on shared DB', () => {
    const clock = createFakeClock(200_000);
    const handle = temps.open({ schema: watchSchema });
    const engA = createEarsEngine({ database: handle.database, clock });

    const countsA: number[] = [];
    const wA = engA.query.of('Task').watchCount((c) => countsA.push(c), {
      minGapMs: 0,
      adaptiveMultiplier: 0,
    });
    expect(countsA).toEqual([0]);

    // Single-owner engine uses single-crossing `drainDueWatch` fast path.
    engA.create('Task', { title: 'fast-1', done: false });
    clock.advance(5);
    expect(countsA).toEqual([0, 1]);
    expect(engA.watches.settled()).toBe(true);

    // Unchanged rerun (patching an unrelated field on a count watch) delivers 0 duplicate callbacks.
    engA.create('Other', { name: 'unrelated' });
    clock.advance(5);
    expect(countsA).toEqual([0, 1]);

    // Sharing the same Database handle with a second engine triggers `NeedsOwnerFilter` safely so
    // neither engine claims or starves the other engine's watches!
    const engB = createEarsEngine({ database: handle.database, clock });
    const countsB: number[] = [];
    const wB = engB.query.of('Other').watchCount((c) => countsB.push(c), {
      minGapMs: 0,
      adaptiveMultiplier: 0,
    });
    expect(countsB).toEqual([1]);

    engA.create('Task', { title: 'shared-1', done: true });
    engB.create('Other', { name: 'shared-other' });
    clock.advance(10);
    expect(countsA).toEqual([0, 1, 2]);
    expect(countsB).toEqual([1, 2]);
    expect(engA.watches.settled()).toBe(true);
    expect(engB.watches.settled()).toBe(true);

    wB.stop();
    wA.stop();

    // High #3 regression: `nextWakeDelayMs` exceeding `Number.MAX_SAFE_INTEGER` (when `nowMs + minGapMs > 2^53 - 1`)
    // MUST return a JS `number` (never `BigInt`) from both `tickWatches` and `drainDueWatch` without throwing TypeError!
    const hugeHandle = temps.open({ schema: watchSchema });
    const hugeClock = createFakeClock(100_000);
    const hugeEng = createEarsEngine({ database: hugeHandle.database, clock: hugeClock });
    const hugeWatch = hugeEng.query.of('Task').watchCount(() => {}, {
      minGapMs: Number.MAX_SAFE_INTEGER,
      adaptiveMultiplier: 0,
    });
    hugeEng.create('Task', { title: 'huge-gap', done: false });
    const tickRes = hugeHandle.database.tickWatches(1);
    expect(typeof tickRes.nextWakeDelayMs).toBe('number');
    const drainFast = hugeHandle.database as unknown as {
      drainDueWatch: (
        nowMs: number,
        elapsed: number,
        expected: number,
      ) => { readonly kind: string; readonly nextWakeDelayMs?: number | null };
    };
    const drainRes = drainFast.drainDueWatch(1, 0, 1);
    expect(drainRes.kind).toBe('idle');
    expect(typeof drainRes.nextWakeDelayMs).toBe('number');
    hugeClock.advance(5);
    hugeWatch.stop();

    // Medium #5 regression: monkey-patched `beginWatchRun` alone disables `drainDueWatch` fast path cleanly.
    const spyHandle = temps.open({ schema: watchSchema });
    let drainCalls = 0;
    const origBegin = spyHandle.database.beginWatchRun.bind(spyHandle.database);
    const spyRec = spyHandle.database as unknown as Record<string, unknown>;
    spyRec['beginWatchRun'] = (id: number) => origBegin(id);
    const spyProto = Object.getPrototypeOf(spyHandle.database) as Record<string, unknown>;
    const protoDrain = spyProto['drainDueWatch'] as (...args: unknown[]) => unknown;
    spyProto['drainDueWatch'] = function (this: unknown, ...args: unknown[]) {
      if (this === spyHandle.database) drainCalls++;
      return protoDrain.apply(this, args);
    };
    try {
      const spyClock = createFakeClock(300_000);
      const spyEng = createEarsEngine({ database: spyHandle.database, clock: spyClock });
      const spyCounts: number[] = [];
      const spyW = spyEng.query.of('Task').watchCount((c) => spyCounts.push(c), { minGapMs: 0, adaptiveMultiplier: 0 });
      spyEng.create('Task', { title: 'spy-1', done: false });
      spyClock.advance(5);
      expect(spyCounts).toEqual([0, 1]);
      expect(drainCalls).toBe(0);
      spyW.stop();
    } finally {
      spyProto['drainDueWatch'] = protoDrain;
    }
  });

  it('Stage 3C: emits warn.slowWatch using clock.monotonic and supports [Symbol.dispose]()', () => {
    let monoMs = 1000;
    const baseClock = createFakeClock(50_000);
    const monoClock = {
      ...baseClock,
      monotonic: () => monoMs,
    };

    const slowWarnings: Array<{ watchId: number; costMs: number; hasSpec: boolean }> = [];
    const handle = temps.open({ schema: watchSchema });
    const engine = createEarsEngine({
      database: handle.database,
      clock: monoClock,
      warn: {
        slowWatchThresholdMs: 10,
        slowWatch: (w) => {
          slowWarnings.push({ watchId: w.watchId, costMs: w.costMs, hasSpec: w.spec !== undefined });
        },
      },
    });

    // Closure watch exceeding 10ms monotonic elapsed triggers warn.slowWatch (watchId: 0, no spec)
    const closureValues: number[] = [];
    const cw = engine.watch(
      () => {
        monoMs += 25;
        return engine.query.of('Task').count();
      },
      (n) => closureValues.push(n),
    );
    engine.watches.flushSync();
    expect(closureValues).toEqual([0]);
    expect(slowWarnings.some((w) => !w.hasSpec && w.costMs >= 25)).toBe(true);

    // Query watch exceeding 10ms triggers warn.slowWatch with watchId & spec
    const dbRec = handle.database as unknown as {
      drainDueWatch: (now: number, elapsed: number, expected: number) => unknown;
    };
    const realDrain = dbRec.drainDueWatch.bind(handle.database);
    dbRec.drainDueWatch = (now: number, elapsed: number, expected: number) => {
      monoMs += 30;
      return realDrain(now, elapsed, expected);
    };
    const qw = engine.query.of('Task').watchCount(() => {}, { minGapMs: 0, adaptiveMultiplier: 0 });
    engine.create('Task', { title: 'slow-watch', done: false });
    baseClock.advance(5);
    expect(slowWarnings.some((w) => w.hasSpec && w.watchId === qw.id && w.costMs >= 30)).toBe(true);

    // Explicit [Symbol.dispose]() cleans up WatchHandle, ClosureWatchHandle, and TemporaryDatabaseHandle!
    qw[Symbol.dispose]();
    cw[Symbol.dispose]();
    expect(qw.active).toBe(false);
    const countAfterDispose = slowWarnings.length;
    engine.create('Task', { title: 'after-dispose', done: true });
    baseClock.advance(5);
    expect(slowWarnings.length).toBe(countAfterDispose);

    // TemporaryDatabaseHandle [Symbol.dispose]() closes and cleans up cleanly.
    const disposableTemp = temps.open({ schema: watchSchema });
    disposableTemp[Symbol.dispose]();
    expect(() => disposableTemp.database.lastCommit()).toThrowError(
      expect.objectContaining({ code: 'CLOSED' }),
    );

    // H6 & M9 regressions:
    // 1. flushSync(explicitLowMs) with a different clock domain does NOT emit a bogus slowWatch warning,
    //    and `slowWatchThresholdMs: 1` does NOT fire on a 0ms query watch rerun!
    const lowThreshWarnings: number[] = [];
    const h2 = temps.open({ schema: watchSchema });
    const c2 = createFakeClock(100_000);
    const e2 = createEarsEngine({
      database: h2.database,
      clock: { ...c2, monotonic: () => 50_000 },
      warn: {
        slowWatchThresholdMs: 1,
        slowWatch: (w) => lowThreshWarnings.push(w.costMs),
      },
    });
    const w2 = e2.query.of('Task').watchCount(() => {}, { minGapMs: 0, adaptiveMultiplier: 0 });
    e2.create('Task', { title: 'zero-ms', done: false });
    e2.watches.flushSync(500);
    expect(lowThreshWarnings).toEqual([]);
    w2.stop();

    // 2. A throwing `clock.monotonic()` on a closure watch must NOT abort `heard()` delivery!
    const h3 = temps.open({ schema: watchSchema });
    const e3 = createEarsEngine({
      database: h3.database,
      clock: {
        ...createFakeClock(10_000),
        monotonic: () => {
          throw new Error('monotonic broken');
        },
      },
      warn: { slowWatchThresholdMs: 0, slowWatch: () => {} },
    });
    const delivered: number[] = [];
    const cw3 = e3.watch(
      () => e3.query.of('Task').count(),
      (n) => delivered.push(n),
    );
    e3.watches.flushSync(10_000);
    expect(delivered).toEqual([0]);
    cw3.stop();

    // 3. Transient `SNAPSHOT_EXPIRED` from `db.readTrackedWatch` retries transparently before
    //    `heard()` runs without dropping the watch update, resolving `caughtUp()` early, or firing `onWatchError`.
    const h4 = temps.open({ schema: watchSchema });
    const c4 = createFakeClock(20_000);
    let expireRemaining = 2;
    const proxyDb4 = new Proxy(h4.database, {
      get(target, prop) {
        if (prop === 'readTrackedWatch') {
          return (watchId: number, cb: () => unknown) => {
            if (expireRemaining > 0) {
              expireRemaining -= 1;
              cb();
              throw new EarsError('SNAPSHOT_EXPIRED', 'simulated mid-closure snapshot expiry');
            }
            return target.readTrackedWatch(watchId, cb);
          };
        }
        const val = Reflect.get(target, prop, target);
        return typeof val === 'function' ? val.bind(target) : val;
      },
    });
    const errors4: EarsError[] = [];
    const e4 = createEarsEngine({ database: proxyDb4, clock: c4, onWatchError: (err) => errors4.push(err) });
    const heard4: number[] = [];
    const cw4 = e4.watch(
      () => e4.query.of('Task').count(),
      (n) => heard4.push(n),
    );
    e4.watches.flushSync(20_000);
    expect(heard4).toEqual([0]);
    expect(errors4).toEqual([]);

    expireRemaining = 2;
    e4.create('Task', { title: 'after-expiry', done: false });
    e4.watches.flushSync(20_100);
    expect(heard4).toEqual([0, 1]);
    expect(errors4).toEqual([]);
    cw4.stop();
  });

  it('delivers embeddings written in a transaction when it commits, and none of one that failed', () => {
    const clock = createFakeClock();
    const { database } = temps.open({
      schema: {
        types: {
          Note: {
            fields: { title: { type: 'string' } },
            indexes: { byMeaning: { kind: 'vector', fields: ['title'], dims: 2 } },
          },
        },
        relations: {},
      },
    });
    const engine = createEarsEngine({ database, clock });
    engine.create('Note', { title: 'one' }, 'n1');
    engine.create('Note', { title: 'two' }, 'n2');
    engine.setEmbeddings('byMeaning', 'n1', [[1, 0]]);

    const nearest: string[][] = [];
    engine.query.of('Note').near('byMeaning', [0, 1], 1).watchHits((hits) => nearest.push(hits.map((hit) => hit.id)));
    expect(nearest).toEqual([['n1']]);

    expect(() => engine.transact(() => {
      engine.setEmbeddings('byMeaning', 'n2', [[0, 1]]);
      throw new Error('no');
    })).toThrow('no');
    clock.advance(1_000);
    expect(nearest).toEqual([['n1']]);

    engine.transact(() => {
      engine.setEmbeddings('byMeaning', 'n2', [[0, 1]]);
      clock.advance(1_000);
      expect(nearest).toHaveLength(1);
    });
    clock.advance(1_000);
    expect(nearest).toEqual([['n1'], ['n2']]);
  });
});
