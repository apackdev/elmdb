import { afterEach, describe, expect, it } from 'vitest';
import { createEarsEngine, type EarsClock, type EarsDatabase, type Schema } from '../src/index.ts';
import { createTemporaryDatabases } from '../src/database/index.ts';
import { createFakeClock } from './_support/clock.ts';

const schema: Schema = { types: { Task: { fields: {} }, Note: { fields: {} } }, relations: {} };
const START = 1_000_000;
const temps = createTemporaryDatabases();
afterEach(() => temps.disposeAll());

type NativeMethods = Record<string, (...args: unknown[]) => unknown>;

/** Makes `method` of `database` throw an error with `code` while `isFailing()`. Returns how often it was called. */
function failing(database: EarsDatabase, method: string, code: string, isFailing: () => boolean): () => number {
  const native = database as unknown as NativeMethods;
  const original = native[method]!;
  let calls = 0;
  native[method] = (...args) => {
    calls++;
    if (isFailing()) throw Object.assign(new Error(`injected ${code}`), { code });
    return original.apply(database, args);
  };
  return () => calls;
}

describe('watches and time', () => {
  it('runs a due watch on time after the clock was set ahead, though a timer of another watch is armed', () => {
    const base = createFakeClock(START);
    let aheadMs = 0;
    // A clock with `monotonic()` is never set ahead.
    const clock: EarsClock = { now: () => base.now() + aheadMs, setTimeout: base.setTimeout, clearTimeout: base.clearTimeout };
    const engine = createEarsEngine({ database: temps.open({ schema }).database, clock });
    const tasks: number[] = [];
    engine.query.of('Note').watchCount(() => {}, { minGapMs: 60_000 });
    engine.query.of('Task').watchCount(count => tasks.push(count), { minGapMs: 0, adaptiveMultiplier: 0 });
    base.advance(10);
    engine.create('Note', {}); // Waits out its gap, so that a timer is armed for a minute.
    engine.create('Task', {});
    base.advance(1);
    expect(tasks).toEqual([0, 1]);
    aheadMs = 3_600_000;
    engine.create('Task', {});
    base.advance(1);
    expect(tasks).toEqual([0, 1, 2]);
  });

  for (const observer of [undefined, { start: () => () => {} }]) {
    const how = observer ? 'with an observer' : 'without an observer';

    it(`flushSync() for a time to come runs each watch once, and does not put off its next run, ${how}`, () => {
      const clock = createFakeClock(START);
      const { database } = temps.open({ schema });
      let fails = false;
      failing(database, 'rerunStoredWatch', 'IO', () => fails);
      const engine = createEarsEngine({ database, clock, onWatchError: () => {}, ...(observer && { observer }) });
      const counts: number[] = [];
      engine.query.of('Task').watchCount(count => {
        counts.push(count);
        // A watch that makes itself due again must not run on and on within one flush.
        if (count === 1) engine.create('Task', {});
      }, { minGapMs: 1000 });
      engine.create('Task', {});
      expect(engine.watches.flushSync(START + 1_800_000)).toBe(1);
      expect(counts).toEqual([0, 1]);
      clock.advance(1100);
      expect(counts).toEqual([0, 1, 2]);

      fails = true;
      engine.create('Task', {});
      expect(engine.watches.flushSync(START + 3_600_000)).toBe(0);
      fails = false;
      clock.advance(1100);
      expect(counts).toEqual([0, 1, 2, 3]);
    });

    it(`a turn is as long as the engine's watchTurnSliceMs, ${how}`, () => {
      const base = createFakeClock(START);
      let spentMs = 0;
      let turn = 0;
      const clock: EarsClock = {
        now: () => base.now() + spentMs,
        setTimeout: (run, ms) => base.setTimeout(() => { turn++; run(); }, ms),
        clearTimeout: base.clearTimeout,
      };
      const engine = createEarsEngine({
        database: temps.open({ schema }).database, clock, watchTurnSliceMs: 100, ...(observer && { observer }),
      });
      const turns: number[] = [];
      for (let i = 0; i < 20; i++) {
        engine.query.of('Task').watchCount(() => { turns.push(turn); spentMs += 4; }, { immediate: false });
      }
      engine.create('Task', {});
      base.advance(50);
      expect(turns).toHaveLength(20);
      expect(new Set(turns).size).toBe(1);
    });
  }

  it('reads a closure watch again after a failure of the database, later each time, and is not settled until then', async () => {
    for (const code of ['IO', 'SNAPSHOT_EXPIRED']) {
      const clock = createFakeClock(START);
      const { database } = temps.open({ schema });
      let fails = false;
      const reads = failing(database, 'readTrackedWatch', code, () => fails);
      const errors: string[] = [];
      const engine = createEarsEngine({ database, clock, onWatchError: error => errors.push(error.code) });
      const counts: number[] = [];
      const watch = engine.watch(() => engine.query.of('Task').count(), count => { counts.push(count); });
      clock.advance(10);
      expect(counts).toEqual([0]);

      fails = true;
      const before = reads();
      engine.create('Task', {});
      clock.advance(1000);
      // After 1, 51, 151, 351 and 751 ms. An expired snapshot is tried five times at once.
      expect(errors, code).toEqual(Array.from({ length: 5 }, () => code));
      expect(reads() - before).toBe(code === 'IO' ? 5 : 25);
      expect(engine.watches.settled()).toBe(false);
      expect(engine.watches.flushSync()).toBe(0);

      fails = false;
      clock.advance(1000);
      expect(counts).toEqual([0, 1]);
      await engine.watches.settledAsync();

      // The wait starts from the shortest again, and a commit or caughtUp() ends it.
      fails = true;
      engine.create('Task', {});
      clock.advance(1);
      fails = false;
      const caughtUp = watch.caughtUp({ soon: true });
      clock.advance(0);
      await caughtUp;
      expect(counts).toEqual([0, 1, 2]);
      expect(clock.pendingTimers).toBe(0);
    }
  });

  it('leaves a closure watch whose own code throws until the next commit', () => {
    for (const thrown of [new Error('a bug'), Object.assign(new Error('gone'), { code: 'ENTITY_NOT_FOUND' })]) {
      const clock = createFakeClock(START);
      const errors: unknown[] = [];
      const engine = createEarsEngine({
        database: temps.open({ schema }).database, clock, onWatchError: error => errors.push(error.cause),
      });
      const counts: number[] = [];
      engine.watch(() => {
        const count = engine.query.of('Task').count();
        if (count === 1) throw thrown;
        return count;
      }, count => { counts.push(count); });
      clock.advance(10);
      engine.create('Task', {});
      clock.advance(600_000);
      expect(errors).toEqual([thrown]);
      expect(engine.watches.settled()).toBe(true);
      engine.create('Task', {});
      clock.advance(10);
      expect(counts).toEqual([0, 2]);
    }
  });
});
