import type { EarsClock } from '../../src/index.ts';

interface FakeClock extends EarsClock {
  advance(ms: number): void;
  readonly pendingTimers: number;
}

export function createFakeClock(initialMs = 1_000): FakeClock {
  let now = initialMs;
  let nextId = 1;
  const timers = new Map<number, { dueAt: number; fn: () => void }>();

  return {
    now: () => now,
    setTimeout(callback, delayMs) {
      const id = nextId++;
      timers.set(id, { dueAt: now + Math.max(0, delayMs), fn: callback });
      return id;
    },
    clearTimeout(handle) {
      timers.delete(handle as number);
    },
    get pendingTimers(): number {
      return timers.size;
    },
    advance(ms: number): void {
      const target = now + ms;
      while (true) {
        let earliestId: number | undefined;
        let earliestDue = Infinity;
        for (const [id, entry] of timers.entries()) {
          if (entry.dueAt <= target && entry.dueAt < earliestDue) {
            earliestDue = entry.dueAt;
            earliestId = id;
          }
        }
        if (earliestId === undefined) break;
        const entry = timers.get(earliestId)!;
        timers.delete(earliestId);
        now = entry.dueAt;
        entry.fn();
      }
      now = target;
    },
  };
}
