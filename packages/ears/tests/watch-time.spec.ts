import { afterEach, describe, expect, it } from 'vitest';
import { createEarsEngine, type EarsClock, type Schema } from '../src/index.ts';
import { createTemporaryDatabases } from '../src/database/index.ts';
import { createFakeClock } from './_support/clock.ts';

const schema: Schema = { types: { Task: { fields: {} }, Note: { fields: {} } }, relations: {} };
const START = 1_000_000;
const temps = createTemporaryDatabases();
afterEach(() => temps.disposeAll());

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
});
