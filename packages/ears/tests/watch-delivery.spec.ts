import { expect, test, type TestContext } from 'vitest';
import { createEarsEngine, encodeBatch } from '../src/index.ts';
import { createTemporaryDatabases, openDatabase } from '../src/database/index.ts';
import { createFakeClock } from './_support/clock.ts';

function fixture(t: TestContext) {
  const handle = createTemporaryDatabases().open({
    schema: { types: { Doc: { fields: { n: { type: 'integer' } } } }, relations: {} },
  });
  const db = handle.database;
  const clock = createFakeClock();
  const errors: string[] = [];
  const a = createEarsEngine({ database: db, clock, onWatchError: error => errors.push(error.message) });
  const b = createEarsEngine({ database: db, clock });
  const sibling = () => createEarsEngine({ database: openDatabase({ path: handle.path }), clock });
  let external: ReturnType<typeof sibling> | undefined;
  t.onTestFinished(() => {
    external?.admin.close();
    handle.dispose();
  });
  a.create('Doc', { n: 0 }, 'd');
  const read = () => a.get('d')!.fields.n;
  return { a, b, db, read, clock, errors, otherHandle: () => external ??= sibling() };
}

test('a peer scheduling failure cannot throw after a commit or prevent another delivery', t => {
  const { a, b, db, read, clock } = fixture(t);
  const errors: string[] = [];
  let fail = false;
  const first = createEarsEngine({
    database: db,
    clock: {
      now: clock.now,
      after(delay, callback) {
        const task = clock.setTimeout(callback, delay);
        if (fail) throw new Error('timer unavailable');
        return () => clock.clearTimeout(task);
      },
    },
    onWatchError(error) {
      errors.push(error.message);
      throw new Error('error handler unavailable');
    },
  });
  const retried: unknown[] = [], healthy: unknown[] = [];
  first.watch(read, n => retried.push(n));
  a.watch(read, n => healthy.push(n));
  clock.advance(0);
  fail = true;
  const before = db.lastCommit();
  const receipt = b.transactWithReceipt(() => b.patch('d', { n: b.nextCounter('step') }));
  expect(receipt.seq).toBe(before + 1);
  expect(db.lastCommit()).toBe(receipt.seq);
  expect(b.getCounter('step')).toBe(1);
  expect(errors).toEqual(['timer unavailable']);
  clock.advance(1);
  expect(healthy).toEqual([0, 1]);
  expect(first.watches.settled()).toBe(false);
  fail = false;
  first.watches.flushSync();
  expect(retried).toEqual(healthy);
});

test('caughtUp inside heard includes a commit on an independently opened handle', async t => {
  const { a, read, clock, otherHandle } = fixture(t);
  const writer = otherHandle();
  const initial = a.lastCommit();
  const delivered: number[] = [];
  let target = -1;
  let barrier: Promise<number> | undefined;
  const watch = a.watch(read, (n, commit) => {
    delivered.push(commit);
    if (n === 0) {
      writer.patch('d', { n: 1 });
      target = writer.lastCommit();
      barrier = watch.caughtUp({ soon: true }).then(() => delivered.at(-1)!);
    }
  });
  clock.advance(0);
  expect(delivered).toEqual([initial, target]);
  await expect(barrier).resolves.toBe(target);
});

test('throwing from heard preserves the next delivery and its barrier', async t => {
  const { a, b, read, clock, errors } = fixture(t);
  const values: unknown[] = [];
  let barrier: Promise<void> | undefined;
  let done = false;
  const watch = a.watch(read, n => {
    values.push(n);
    if (n === 0) {
      b.patch('d', { n: 1 });
      barrier = watch.caughtUp().then(() => { done = true; });
      throw new Error('after write');
    }
  });
  clock.advance(0);
  await Promise.resolve();
  expect(errors).toEqual(['after write']);
  expect(done).toBe(false);
  expect(a.watches.settled()).toBe(false);
  clock.advance(1);
  expect(values).toEqual([0, 1]);
  await barrier;
  expect(done).toBe(true);
});

test('a failed read rejects its barrier and the next successful read can settle', async t => {
  const { a, read, clock } = fixture(t);
  let fail = true;
  const watch = a.watch(() => {
    if (fail) throw new Error('read failed');
    return read();
  }, () => {});
  const first = watch.caughtUp();
  clock.advance(0);
  await expect(first).rejects.toThrow('read failed');
  fail = false;
  const next = watch.caughtUp({ soon: true });
  clock.advance(0);
  await next;
});

test('read-only transactions never widen dependencies or postpone a pending wake', t => {
  const { a, b, db, read, clock } = fixture(t);
  const seen: unknown[] = [];
  a.watch(() => db.transact(read, { readOnly: true }), n => seen.push(n));
  clock.advance(0);
  b.create('Doc', { n: 0 }, 'other');
  expect(clock.pendingTimers).toBe(0);
  for (const n of [1, 2]) {
    a.patch('d', { n });
    clock.advance(0.5);
    if (n === 1) db.transact(() => db.get('other'), { readOnly: true });
    else b.patch('other', { n });
    clock.advance(0.5);
    expect(seen.at(-1)).toBe(n);
  }
  expect(seen).toEqual([0, 1, 2]);
  expect(clock.pendingTimers).toBe(0);
});

test('a raw batch wakes each owner and closing the database retires even inactive owners', t => {
  const { a, b, db, read, clock } = fixture(t);
  const inactive = createEarsEngine({ database: db });
  inactive.watch(read, () => {}).stop();
  const seen: unknown[] = [], counts: number[] = [];
  a.watch(read, n => seen.push(n));
  const query = b.query.of('Doc').watchCount(n => counts.push(n), { minGapMs: 0, adaptiveMultiplier: 0 });
  clock.advance(0);
  db.executeWireBatch(encodeBatch(batch => {
    batch.patch('d', { n: 1 });
    batch.create('Doc', { n: 2 }, 'other');
  }));
  clock.advance(1);
  expect(seen).toEqual([0, 1]);
  expect(counts).toEqual([1, 2]);
  db.close();
  expect(query.active).toBe(false);
  expect(a.watches.activeCount).toBe(0);
  expect(() => inactive.watch(read, () => {})).toThrow(expect.objectContaining({ code: 'CLOSED' }));
});

test('a sibling query drain releases onSettled without a polling timer', t => {
  const { a, b, clock } = fixture(t);
  for (const engine of [a, b]) {
    engine.query.of('Doc').watchCount(() => {}, { minGapMs: 0, adaptiveMultiplier: 0 });
  }
  a.create('Doc', { n: 1 }, 'other');
  a.watches.flushSync();
  let settled = 0;
  a.watches.onSettled(() => { settled++; });
  expect(settled).toBe(0);
  b.watches.flushSync();
  expect(settled).toBe(1);
  expect(clock.pendingTimers).toBe(0);
});

test('manual cross-process catch-up checks closure owners even without query IDs', t => {
  const { a, b, clock, read, otherHandle } = fixture(t);
  const seen: unknown[] = [];
  a.watch(read, n => seen.push(n));
  clock.advance(0);
  otherHandle().patch('d', { n: 1 });
  expect(b.watches.catchUpCrossProcess()).toEqual([]);
  clock.advance(1);
  expect(seen).toEqual([0, 1]);
});

test('raw and EARS transactions read option getters once in the caller scope', t => {
  const { db, a } = fixture(t);
  for (const engine of [db, a]) {
    for (const transact of [engine.transact, engine.transactWithReceipt]) {
      const accesses: [string, boolean][] = [];
      transact(() => {}, {
        get readOnly() { accesses.push(['readOnly', db.inUnit()]); return false; },
        get runBeforeCommit() { accesses.push(['runBeforeCommit', db.inUnit()]); return true; },
        get holds() { accesses.push(['holds', db.inUnit()]); return db.lastCommit(); },
      });
      expect(accesses.sort()).toEqual([['holds', false], ['readOnly', false], ['runBeforeCommit', false]]);
    }
  }
});

test('maintenance scheduling failures leave the commit intact and allow a later retry', t => {
  const { db, clock } = fixture(t);
  let fail = true;
  const errors: string[] = [];
  const writer = createEarsEngine({
    database: db,
    autoMaintain: { onError: error => errors.push(error.message) },
    clock: {
      ...clock,
      setTimeout(callback, delay) {
        if (fail) throw new Error('maintenance unavailable');
        return clock.setTimeout(callback, delay);
      },
    },
  });
  const receipt = writer.transactWithReceipt(() => writer.patch('d', { n: 1 }));
  expect(receipt.seq).toBe(db.lastCommit());
  expect(errors).toEqual(['maintenance unavailable']);
  fail = false;
  writer.patch('d', { n: 2 });
  expect(clock.pendingTimers).toBe(1);
  db.close();
  expect(clock.pendingTimers).toBe(0);
});
