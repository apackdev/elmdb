import { afterEach, describe, expect, it } from 'vitest';
import { createEarsEngine, type AfterClock, type EarsClock, type Schema } from '../src/index.ts';
import { createTemporaryDatabases } from '../src/database/index.ts';
import { TimerSlot } from '../src/timer.ts';
import { createFakeClock } from './_support/clock.ts';

const DAY = 24 * 60 * 60 * 1000;
const LONGEST = 2 ** 31 - 1;

const schema: Schema = { types: { Task: { fields: { title: { type: 'string' } } } }, relations: {} };

const temps = createTemporaryDatabases();

afterEach(() => {
  temps.disposeAll();
});

/** A clock whose timers fire after 1 ms when their delay is longer than Node's timers can keep, as Node's do. */
function createNodeLikeClock(): { clock: EarsClock; advance(ms: number): void; readonly pendingTimers: number; readonly delays: number[] } {
  const fake = createFakeClock(1_000);
  const delays: number[] = [];
  return {
    clock: {
      now: fake.now,
      setTimeout(callback, delayMs) {
        delays.push(delayMs);
        // A busy loop would go on for all of the fake time.
        if (delays.length > 100) throw new Error('too many timers');
        return fake.setTimeout(callback, delayMs > LONGEST ? 1 : delayMs);
      },
      clearTimeout: fake.clearTimeout,
    },
    advance: fake.advance,
    get pendingTimers() { return fake.pendingTimers; },
    delays,
  };
}

describe('timers longer than a timer can keep', () => {
  it('waits out a minGapMs of months without a busy loop, and delivers at its end', () => {
    const time = createNodeLikeClock();
    const engine = createEarsEngine({ database: temps.open({ schema }).database, clock: time.clock });
    const counts: number[] = [];
    const watch = engine.query.of('Task').watchCount((count) => counts.push(count), { minGapMs: 60 * DAY, adaptiveMultiplier: 0 });
    engine.create('Task', { title: 'a' });
    time.advance(60 * DAY - 1);
    expect(counts).toEqual([0]);
    expect(time.delays).toEqual([LONGEST, LONGEST, 60 * DAY - 2 * LONGEST]);
    time.advance(1);
    expect(counts).toEqual([0, 1]);

    // Stopping the watch clears the timer of a later part too.
    engine.create('Task', { title: 'b' });
    time.advance(30 * DAY);
    expect(time.pendingTimers).toBe(1);
    watch.stop();
    expect(time.pendingTimers).toBe(0);
  });

  it('runs maintenance only at the end of an idleIntervalMs of a month', () => {
    const time = createNodeLikeClock();
    const { database } = temps.open({ schema });
    let slices = 0;
    const drive = database.driveBackgroundWork.bind(database);
    database.driveBackgroundWork = (max) => {
      slices += 1;
      return drive(max);
    };
    createEarsEngine({ database, clock: time.clock, autoMaintain: { idleIntervalMs: 30 * DAY } });
    time.advance(30 * DAY - 1);
    expect(slices).toBe(0);
    expect(time.delays).toHaveLength(2);
    time.advance(1);
    expect(slices).toBe(1);
  });

  it('keeps each part in the background, and reports a clock that fails at a later one', () => {
    const parts: Array<{ ms: number; background: boolean | undefined; run: () => void }> = [];
    let broken = false;
    const clock: AfterClock = {
      now: () => 0,
      after(ms, run, background) {
        if (broken) throw new Error('no more timers');
        parts.push({ ms, background, run });
        return () => {};
      },
    };
    const errors: unknown[] = [];
    const slot = new TimerSlot(clock, (error) => errors.push(error));
    let fired = 0;
    slot.arm(2 * LONGEST + 5, () => { fired += 1; }, 0, true);
    // A clock that fires a timer twice doesn't shorten the wait.
    parts[0]!.run();
    parts[0]!.run();
    expect(parts.map(({ ms, background }) => [ms, background])).toEqual([[LONGEST, true], [LONGEST, true]]);
    // An earlier deadline still replaces it, and a later one doesn't.
    slot.arm(3 * LONGEST, () => { fired += 10; });
    expect(parts).toHaveLength(2);

    broken = true;
    parts[1]!.run();
    expect([fired, slot.armed, errors.map(String)]).toEqual([0, false, ['Error: no more timers']]);
    broken = false;
    slot.arm(5, () => { fired += 100; });
    for (const { run } of parts) run();
    expect(fired).toBe(100);
  });

  it('fires once when the clock runs every timer at once, however long the delay', () => {
    let arms = 0;
    const clock: AfterClock = {
      now: () => 0,
      after(_ms, run) {
        arms += 1;
        run();
        return () => {};
      },
    };
    const slot = new TimerSlot(clock, (error) => { throw error; });
    let fired = 0;
    slot.arm(20_000 * LONGEST, () => { fired += 1; });
    expect([fired, arms, slot.armed]).toEqual([1, 20_000, false]);
  });
});
