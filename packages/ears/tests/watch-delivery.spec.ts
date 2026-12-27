import { expect, test, vi, type TestContext } from 'vitest';
import { EarsError, createEarsEngine, encodeBatch, type EarsDatabase, type WatchHandle } from '../src/index.ts';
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

test('one turn of the event loop delivers a commit to all the watches it touches, and starts none that has no time left', async t => {
  const { a, b, clock, db } = fixture(t);
  const heard: string[] = [];
  const turns = (engine: typeof a, names: readonly string[], ran: (name: string) => void) => {
    for (const name of names) {
      engine.watch(() => engine.get('d')!.fields.n, n => {
        ran(name);
        heard.push(`${name}${String(n)}`);
        queueMicrotask(() => { if (heard.at(-1) !== '|') heard.push('|'); });
      });
    }
  };
  // On the clock of the system, whose timers let microtasks run between two of them.
  const real = createEarsEngine({ database: db });
  turns(real, ['a', 'b', 'c'], () => {});
  await real.watches.settledAsync();
  b.patch('d', { n: 1 });
  await real.watches.settledAsync();
  await Promise.resolve();
  expect(heard).toEqual(['a0', 'b0', 'c0', '|', 'a1', 'b1', 'c1', '|']);
  real.watches.stopAll();

  // Each takes 5 ms of a turn of 8. A commit in the middle has none of those left over wait any longer.
  heard.length = 0;
  let now = 0;
  const timers: Array<() => void> = [];
  const slow = createEarsEngine({
    database: db,
    watchTurnSliceMs: 8,
    clock: {
      now: clock.now,
      monotonic: () => now,
      after(_delay, run) {
        timers.push(run);
        return () => { timers.splice(timers.indexOf(run) >>> 0, 1); };
      },
    },
  });
  turns(slow, ['a', 'b', 'c', 'd', 'e'], () => { now += 5; });
  const turn = async () => {
    heard.length = 0;
    timers.shift()?.();
    await Promise.resolve();
    return heard.join(' ');
  };
  expect(await turn()).toBe('a1 b1 |');
  b.patch('d', { n: 2 });
  expect(await turn()).toBe('c2 d2 |');
  expect(await turn()).toBe('e2 a2 |');
  expect(await turn()).toBe('b2 |');
  expect(await turn()).toBe('');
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

test('a terminal watch read rejects unmet barriers before retiring the watch', async t => {
  const { a, b, read, clock, errors } = fixture(t);
  const delivered: unknown[] = [];
  const watch = a.watch(() => {
    const n = read();
    if (n === 1) throw new EarsError('POISONED', 'cannot read');
    return n;
  }, n => delivered.push(n));
  clock.advance(0);
  b.patch('d', { n: 1 });
  const barrier = watch.caughtUp();
  clock.advance(1);
  await expect(barrier).rejects.toMatchObject({ code: 'POISONED' });
  expect(errors).toEqual(['cannot read']);
  expect(a.watches.activeCount).toBe(0);
  b.patch('d', { n: 2 });
  clock.advance(1);
  expect(delivered).toEqual([0]);
  expect(clock.pendingTimers).toBe(0);
});

// Keep adapter state separate from the wrapped native handle.
function adapterFor(db: EarsDatabase, overrides: Partial<EarsDatabase> = {}): EarsDatabase {
  return new Proxy({} as EarsDatabase, {
    get(target, prop) {
      if (typeof prop === 'symbol') return Reflect.get(target, prop);
      if (prop === 'cursorReadReceipt') return undefined;
      if (Object.hasOwn(overrides, prop)) return Reflect.get(overrides, prop);
      const value = Reflect.get(db, prop, db);
      return typeof value === 'function' ? value.bind(db) : value;
    },
  });
}

test('an adapter defers its first wake and rejects pending delivery on fatal catch-up', async t => {
  const { db, clock, read } = fixture(t);
  const adapter = adapterFor(db, {
    catchUpCrossProcess() { throw new EarsError('POISONED', 'failed wake'); },
  });
  let wake: (() => void) | undefined;
  const owner = createEarsEngine({
    database: adapter, clock,
    crossProcessWake: { subscribe(callback) { wake = callback; return () => { wake = undefined; }; } },
  });
  const delivered: unknown[] = [];
  const watch = owner.read(() => {
    const handle = owner.watch(read, n => delivered.push(n));
    expect(wake).toBeUndefined();
    return handle;
  });
  expect(wake).toBeDefined();
  clock.advance(0);
  owner.patch('d', { n: 1 });
  const barrier = watch.caughtUp();
  wake!();
  await expect(barrier).rejects.toMatchObject({ code: 'POISONED' });
  expect(wake).toBeUndefined();
  clock.advance(1);
  expect(delivered).toEqual([0]);
  expect(owner.watches.activeCount).toBe(0);
});

test('a wake during a unit survives a transient catch-up failure with no later write', async t => {
  const { db, clock, otherHandle } = fixture(t);
  let attempts = 0;
  const errors: string[] = [];
  const adapter = adapterFor(db, {
    catchUpCrossProcess(now) {
      if (++attempts === 1) throw new EarsError('IO', 'try again');
      return db.catchUpCrossProcess(now);
    },
  });
  let wake!: () => void;
  const owner = createEarsEngine({
    database: adapter, clock,
    crossProcessWake: { subscribe(callback) { wake = callback; return () => {}; } },
    onWatchError(error) { errors.push(error.code); },
  });
  const counts: number[] = [], seen: number[] = [];
  owner.query.of('Doc').watchCount(n => counts.push(n), { minGapMs: 0, adaptiveMultiplier: 0 });
  owner.watch(() => owner.query.of('Doc').count(), n => seen.push(n));
  clock.advance(0);
  otherHandle().create('Doc', { n: 1 }, 'external');
  owner.transact(() => {
    wake();
    wake();
    expect(attempts).toBe(0);
  });
  expect(errors).toEqual(['IO']);
  expect(owner.watches.settled()).toBe(false);
  expect(owner.watches.caughtUp()).toBe(false);
  const settled = owner.watches.settledAsync();
  clock.advance(49);
  expect(attempts).toBe(1);
  clock.advance(2);
  expect(attempts).toBe(2);
  expect(counts).toEqual([1, 2]);
  expect(seen).toEqual(counts);
  await settled;
  owner.admin.stopWatches();
  expect(clock.pendingTimers).toBe(0);
});

test('stopping or closing drops a pending wake retry and late callbacks', async t => {
  for (const close of [false, true]) {
    const { db, clock, read } = fixture(t);
    let wake!: () => void;
    let attempts = 0;
    const owner = createEarsEngine({
      database: adapterFor(db, {
        catchUpCrossProcess() { attempts++; throw new EarsError('IO', 'retry'); },
      }),
      clock,
      crossProcessWake: { subscribe(callback) { wake = callback; return () => {}; } },
    });
    owner.watch(read, () => {});
    clock.advance(0);
    wake();
    const pending = owner.watches.settledAsync();
    clock.advance(149);
    expect(attempts).toBe(2);
    if (close) owner.admin.close();
    else owner.admin.stopWatches();
    await pending;
    expect(clock.pendingTimers).toBe(0);
    wake();
    clock.advance(500);
    expect(attempts).toBe(2);
  }
});

test('a purge hook defers barriers and first subscriptions until commit or rollback', async t => {
  for (const mode of ['raw', 'adapter', 'abort']) {
    const { db, clock, otherHandle } = fixture(t);
    db.setSchema({ types: {}, relations: {} });
    const database = mode === 'raw' ? db : adapterFor(db);
    const owner = createEarsEngine({ database, clock });
    const before = owner.lastCommit();
    const seen: number[] = [], late: number[] = [];
    const watch = owner.watch(() => owner.lastCommit(), n => seen.push(n));
    clock.advance(0);
    let wake: (() => void) | undefined;
    const subscriber = createEarsEngine({
      database, clock,
      crossProcessWake: {
        subscribe(callback) {
          if (db.inUnit()) throw new Error('still in a transaction');
          wake = callback;
          return () => {};
        },
      },
    });
    let barrier: Promise<number | undefined> | undefined;
    const off = owner.beforeCommit(null, () => {
      barrier = watch.caughtUp().then(() => seen.at(-1));
      subscriber.watch(() => subscriber.lastCommit(), n => late.push(n));
      if (mode === 'abort') throw new Error('abort purge');
    });
    if (mode === 'abort') expect(() => owner.admin.purgeArchived('Doc')).toThrow();
    else expect(mode === 'raw' ? db.purgeArchived('Doc') : owner.admin.purgeArchived('Doc')).toBe(1);
    off();
    expect(wake).toBeDefined();
    const after = owner.lastCommit();
    // One commit destroys the rows, and one releases the definition of the type.
    expect(after).toBe(before + (mode === 'abort' ? 0 : 2));
    await Promise.resolve();
    clock.advance(1);
    await expect(barrier).resolves.toBe(after);
    expect(late).toEqual([after]);
    const writer = otherHandle();
    writer.nextCounter('step');
    wake!();
    clock.advance(1);
    expect(late).toEqual([after, writer.lastCommit()]);
    subscriber.admin.stopWatches();
    watch.stop();
  }
});

test('a barrier requested by a standalone commit hook waits for the published batch', async t => {
  const { a, b, read, clock } = fixture(t);
  const delivered: unknown[] = [];
  const watch = a.watch(read, value => delivered.push(value));
  clock.advance(0);
  let barrier: Promise<unknown> | undefined;
  const off = b.beforeCommit(['Doc'], () => {
    barrier = watch.caughtUp().then(() => delivered.at(-1));
  });
  b.patch('d', { n: 1 });
  off();
  await Promise.resolve();
  clock.advance(1);
  await expect(barrier).resolves.toBe(1);
  expect(delivered).toEqual([0, 1]);
});

test('stopping a closure watch before the outer read exits cancels wake registration', t => {
  const { a, db, read, clock } = fixture(t);
  let subscriptions = 0;
  const owner = createEarsEngine({
    database: db, clock, crossProcessWake: { subscribe() { subscriptions++; return () => {}; } },
  });
  a.read(() => owner.read(() => owner.watch(read, () => {})).stop());
  expect(subscriptions).toBe(0);
  expect(clock.pendingTimers).toBe(0);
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

test('registration discovering an external schema bump schedules the idle owner on its own clock', async t => {
  const { a, db, clock, otherHandle } = fixture(t);
  const peerClock = createFakeClock();
  const peer = createEarsEngine({ database: db, clock: peerClock });
  const counts: number[] = [];
  const opts = { minGapMs: 0, adaptiveMultiplier: 0 };
  a.query.of('Doc').watchCount(n => counts.push(n), opts);
  const writer = otherHandle();
  writer.admin.setSchema({
    types: { Doc: { fields: { n: { type: 'integer' }, extra: { type: 'string', optional: true } } } },
    relations: {},
  });
  writer.create('Doc', { n: 1 }, 'second');
  peer.query.of('Doc').watchCount(() => {}, opts);
  const settled = peer.watches.settledAsync();
  peerClock.advance(10);
  expect(counts).toEqual([1]);
  clock.advance(10);
  expect(counts).toEqual([1, 2]);
  await settled;
});

test('raw stopWatches retires all owners, timers and barriers without closing the database', async t => {
  const { db, a, b, clock, read } = fixture(t);
  const counts: number[] = [], values: unknown[] = [];
  const query = a.query.of('Doc').watchCount(n => counts.push(n));
  const closure = b.watch(read, n => values.push(n));
  clock.advance(0);
  a.create('Doc', { n: 2 }, 'second');
  b.patch('d', { n: 1 });
  const pending = [a.watches.settledAsync(), b.watches.settledAsync(), closure.caughtUp()];
  db.stopWatches();
  await Promise.all(pending);
  expect(query.active).toBe(false);
  expect(clock.pendingTimers).toBe(0);
  for (const engine of [a, b, createEarsEngine({ database: db, clock })]) {
    expect(engine.watches.activeCount).toBe(0);
    expect(() => engine.watch(read, () => {})).toThrow(expect.objectContaining({ code: 'CLOSED' }));
    expect(() => engine.query.of('Doc').watchCount(() => {})).toThrow(expect.objectContaining({ code: 'CLOSED' }));
  }
  a.patch('d', { n: 3 });
  clock.advance(100);
  expect(read()).toBe(3);
  expect(counts).toEqual([1]);
  expect(values).toEqual([0]);
});

test('queued external-change callbacks respect unsubscribe, close and rejected listeners', async t => {
  const { db, clock } = fixture(t);
  let queued!: () => void;
  const database = adapterFor(db, {
    registerFoundElsewhere(callback) { queued = callback; return 1; },
    unregisterFoundElsewhere() { return true; },
  });
  const owner = createEarsEngine({ database, clock });
  let calls = 0;
  const off = owner.admin.onFoundElsewhere(async () => {
    calls++;
    throw new Error('listener failure');
  });
  queued();
  await Promise.resolve();
  off();
  queued();
  owner.admin.onFoundElsewhere(() => { calls++; });
  owner.admin.close();
  queued();
  expect(calls).toBe(1);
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

test('post-commit observers cannot turn successful writes into failures or mask rollbacks', t => {
  const { a, db, clock, read } = fixture(t);
  const finishes: string[] = [];
  const writer = createEarsEngine({
    database: db,
    clock,
    observer: {
      start: op => result => {
        if (op.kind === 'read') return;
        finishes.push(result.outcome);
        throw new Error('observer failed');
      },
    },
  });
  const seen: [number, unknown][] = [];
  a.watch(() => [a.getCounter('step'), read()] as const, ([n, value]) => seen.push([n, value]));
  clock.advance(0);
  expect(writer.nextCounter('step')).toBe(1);
  clock.advance(1);
  writer.setCounter('step', 5);
  clock.advance(1);
  expect(writer.patch('d', { n: 1 }).commitSeq).toBe(db.lastCommit());
  clock.advance(1);
  const receipt = writer.transactWithReceipt(() => writer.nextCounter('step'));
  expect(receipt).toMatchObject({ value: 6, seq: db.lastCommit() });
  clock.advance(1);
  const failure = new Error('my abort');
  expect(() => writer.transact(() => {
    writer.nextCounter('step');
    throw failure;
  })).toThrow(failure);
  expect(() => writer.create('Missing', {})).toThrow(expect.objectContaining({ code: 'UNKNOWN_TYPE' }));
  expect(finishes).toEqual(['ok', 'ok', 'ok', 'ok', 'ok', 'ok', 'aborted', 'error']);
  expect(db.getCounter('step')).toBe(6);
  expect(seen).toEqual([[0, 0], [1, 0], [5, 0], [5, 1], [6, 1]]);
  expect(clock.pendingTimers).toBe(0);
});

test('a new raw transaction in an abort observer owns its notification', t => {
  const { a, b, db, clock } = fixture(t);
  const writer = createEarsEngine({
    database: db,
    clock,
    observer: {
      start: op => result => {
        if (op.kind === 'unit' && result.outcome === 'aborted') {
          db.transact(() => b.nextCounter('post'));
          throw new Error('observer failed');
        }
      },
    },
  });
  const seen: number[] = [];
  a.watch(() => a.getCounter('post'), value => seen.push(value));
  clock.advance(0);
  expect(() => writer.transact(() => {
    writer.setCounter('post', 50);
    throw new Error('original abort');
  })).toThrow('original abort');
  expect(a.getCounter('post')).toBe(1);
  expect(a.watches.settled()).toBe(false);
  clock.advance(1);
  expect(seen).toEqual([0, 1]);
  expect(a.watches.settled()).toBe(true);
});

test('raw and typed cursor resets dispatch only after a committed change', t => {
  const { a, b, db, clock } = fixture(t);
  const seed = () => b.transact(() => {
    b.admin.advanceCursor(b.admin.cursor('p'), { version: 1, position: 'readsFrom' });
  });
  seed();
  const seen: number[] = [];
  a.watch(() => a.admin.cursor('p').value?.version ?? 0, n => seen.push(n));
  clock.advance(0);
  expect(() => b.transact(() => {
    db.resetCursor('p');
    throw new Error('abort');
  })).toThrow('abort');
  expect(clock.pendingTimers).toBe(0);
  for (const reset of [() => b.admin.resetCursor('p'), () => db.resetCursor('p')]) {
    reset();
    clock.advance(1);
    expect(seen.at(-1)).toBe(0);
    reset();
    expect(clock.pendingTimers).toBe(0);
    seed();
    clock.advance(1);
  }
  expect(seen).toEqual([1, 0, 1, 0, 1]);
});

test('native counter and replacement commits reach the shared dispatcher', t => {
  const { a, db, clock } = fixture(t);
  const seen: number[][] = [];
  a.watch(() => [a.getCounter('step'), a.query.of('Doc').count()], value => seen.push(value));
  clock.advance(0);
  db.nextCounter('step');
  clock.advance(1);
  db.setCounter('step', 7);
  clock.advance(1);
  db.clear();
  clock.advance(1);
  expect(seen).toEqual([[0, 1], [1, 1], [7, 1], [0, 0]]);
});

test('a flush inside a read scope is refused, and leaves pending delivery to run after it', async t => {
  const { a, b, db, clock, errors, read } = fixture(t);
  const seen: unknown[] = [];
  const rows: unknown[] = [];
  a.watch(read, value => seen.push(value));
  const watch = a.query.of('Doc').watch(docs => rows.push(docs[0]!.fields['n']), { minGapMs: 0, adaptiveMultiplier: 0 });
  clock.advance(0);
  const flush = () => {
    for (const nowMs of [undefined, clock.now() + 60_000]) {
      expect(() => a.watches.flushSync(nowMs)).toThrow(expect.objectContaining({
        code: 'INVALID_ARGUMENT',
        message: 'watches.flushSync() cannot be called inside read(), a read-only transaction or the read of a watch: call it after that returns',
      }));
    }
    return 'refused';
  };
  for (const scope of [
    () => a.read(flush),
    () => b.read(flush),
    () => a.transact(flush, { readOnly: true }),
    () => db.transactWithReceipt(flush, { readOnly: true }).value,
    () => db.read(flush),
  ]) {
    const n = seen.length;
    b.patch('d', { n });
    expect(scope()).toBe('refused');
    expect(a.watches.settled()).toBe(false);
    const settled = a.watches.settledAsync();
    clock.advance(1);
    await settled;
    expect([seen.at(-1), rows.at(-1)]).toEqual([n, n]);
  }
  expect(seen).toEqual([0, 1, 2, 3, 4, 5]);
  expect(rows).toEqual(seen);

  // The read of a watch is such a scope too. Its callback is not.
  const inWatch: unknown[] = [];
  a.watch(flush, value => { inWatch.push(value, a.watches.flushSync()); });
  a.watches.flushSync();
  expect(inWatch).toEqual(['refused', 0]);
  expect(watch.active).toBe(true);
  expect(errors).toEqual([]);
});

test('stopping or closing from a slow-watch warning cancels the current query delivery', t => {
  for (const close of [false, true]) {
    const { db, b, clock } = fixture(t);
    const seen: number[] = [];
    const a = createEarsEngine({
      database: db, clock,
      warn: {
        slowWatchThresholdMs: 0,
        slowWatch: () => { if (close) a.admin.close(); else watch.stop(); },
      },
    });
    const watch = a.query.of('Doc').watchCount(n => seen.push(n), { minGapMs: 0, adaptiveMultiplier: 0 });
    b.create('Doc', { n: 1 }, 'second');
    a.watches.flushSync();
    expect(watch.active).toBe(false);
    expect(seen).toEqual([1]);
  }
});

test('a stopped registration cannot deliver or revive itself after a callback returns', t => {
  for (const hook of ['subscribe', 'observer']) for (const close of [false, true]) {
    const { db, clock } = fixture(t);
    const seen: number[] = [];
    const stop = () => { if (close) owner.admin.close(); else owner.admin.stopWatches(); };
    const owner = createEarsEngine({
      database: db, clock,
      ...(hook === 'subscribe'
        ? { crossProcessWake: { subscribe() { stop(); return () => {}; } } }
        : { observer: { start: () => stop } }),
    });
    const watch = owner.query.of('Doc').watchCount(n => seen.push(n));
    expect(seen).toEqual([]);
    expect(owner.watches.activeCount).toBe(0);
    expect(watch.active).toBe(false);
    if (!close) expect(db.watchesSettled()).toBe(true);
  }
});

test('a local predicate can cancel its own query before initial or subsequent delivery', t => {
  for (const op of ['stop', 'stopAll', 'close', 'initial-stopAll', 'initial-close']) {
    const { a, b, errors } = fixture(t);
    const initial = op.startsWith('initial');
    const seen: number[] = [];
    let watch: WatchHandle;
    let remainingPredicates = 0;
    watch = a.query.of('Doc')
      .filterLocal(row => {
        if (initial || row.fields['n'] === 1) {
          if (op === 'stop') watch.stop();
          else if (op.endsWith('close')) a.admin.close();
          else a.admin.stopWatches();
        }
        return true;
      })
      .filterLocal(() => { remainingPredicates++; return true; })
      .watch(rows => seen.push(Number(rows[0]!.fields['n'])), { minGapMs: 0, adaptiveMultiplier: 0 });
    if (!initial) {
      b.patch('d', { n: 1 });
      a.watches.flushSync();
    }
    expect(watch.active).toBe(false);
    expect(seen).toEqual(initial ? [] : [0]);
    expect(remainingPredicates).toBe(seen.length);
    expect(errors).toEqual([]);
  }
});

test('a shared query barrier retries a failed owner and rejects if its clock is still unavailable', async t => {
  for (const source of ['now', 'after']) {
    const { a, b, db, clock } = fixture(t);
    let fail = false;
    const peer = createEarsEngine({
      database: db,
      clock: {
        now() {
          if (fail && source === 'now') throw new Error('clock unavailable');
          return clock.now();
        },
        after(delay, run) {
          if (fail && source === 'after') throw new Error('clock unavailable');
          const id = clock.setTimeout(run, delay);
          return () => clock.clearTimeout(id);
        },
      },
    });
    const local: number[] = [], remote: number[] = [];
    const opts = { minGapMs: 0, adaptiveMultiplier: 0 };
    a.query.of('Doc').watchCount(n => local.push(n), opts);
    const watch = peer.query.of('Doc').watchCount(n => remote.push(n), opts);
    fail = true;
    b.create('Doc', { n: 2 }, 'second');
    clock.advance(0);
    expect(local).toEqual([1, 2]);
    expect(remote).toEqual([1]);
    expect(a.watches.settled()).toBe(false);
    fail = false;
    const recovered = a.watches.settledAsync();
    clock.advance(0);
    await recovered;
    expect(remote).toEqual(local);

    fail = true;
    b.destroy('second');
    await expect(a.watches.settledAsync()).rejects.toThrow('clock unavailable');
    await expect(peer.watches.settledAsync()).rejects.toThrow('clock unavailable');
    watch.stop();
    clock.advance(0);
    await a.watches.settledAsync();
    expect(local).toEqual([1, 2, 1]);
    expect(clock.pendingTimers).toBe(0);
  }
});

test('foreign settlement defers inline clocks until the raw or sibling unit has unwound', async t => {
  const { b, db } = fixture(t);
  let calls = 0;
  const owner = createEarsEngine({
    database: db,
    clock: {
      now: Date.now,
      after(_delay, run) {
        if (++calls > 3) throw new Error('recursive wake');
        run();
        return () => {};
      },
    },
  });
  for (const writer of [b, db]) {
    let pending: Promise<void> | undefined;
    let events = 0;
    writer.transact(() => {
      pending = owner.watches.settledAsync();
      owner.watches.onSettled(() => { events++; });
      expect(events).toBe(0);
    });
    await pending;
    expect(events).toBe(1);
  }
  expect(calls).toBe(0);
});

test('a clock failure preserves an earlier wake and never strands a closure barrier', async t => {
  const { db, b, read, clock } = fixture(t);
  const seen: unknown[] = [], errors: string[] = [];
  let fail = false;
  const owner = createEarsEngine({
    database: db,
    clock: {
      now: clock.now,
      after(delay, callback) {
        const timer = clock.setTimeout(callback, delay);
        if (fail) throw new Error('timer failed');
        return () => clock.clearTimeout(timer);
      },
    },
    onWatchError: e => errors.push(e.message),
  });
  const watch = owner.watch(read, v => seen.push(v));
  clock.advance(0);
  b.patch('d', { n: 1 });
  fail = true;
  const barrier = watch.caughtUp({ soon: true });
  clock.advance(0);
  expect(seen).toEqual([0]);
  clock.advance(1);
  await barrier;
  expect(seen).toEqual([0, 1]);
  b.patch('d', { n: 2 });
  fail = false;
  const settled = owner.watches.settledAsync();
  clock.advance(1);
  await settled;
  expect(seen).toEqual([0, 1, 2]);
  fail = true;
  b.patch('d', { n: 3 });
  await expect(watch.caughtUp()).rejects.toThrow('timer failed');
  await expect(owner.watches.settledAsync()).rejects.toThrow('timer failed');
  fail = false;
  owner.watches.flushSync();
  clock.advance(1);
  expect(seen).toEqual([0, 1, 2, 3]);
  expect(errors).toEqual(Array(5).fill('timer failed'));
  b.patch('d', { n: 4 });
  await watch.caughtUp({ get soon() { watch.stop(); return true; } });
  expect(owner.watches.activeCount).toBe(0);
});

test('barriers inside nested reads capture the published head after the snapshot closes', async t => {
  const { a, b, clock, read, otherHandle } = fixture(t);
  const writer = otherHandle();
  const delivered: unknown[] = [];
  const w = a.watch(read, n => delivered.push(n));
  clock.advance(0);
  expect(delivered).toEqual([0]);
  let barrier: Promise<unknown> | undefined;
  b.read(() => {
    expect(read()).toBe(0);
    writer.patch('d', { n: 1 });
    a.transact(() => {
      barrier = w.caughtUp({ soon: true }).then(() => delivered.at(-1));
    }, { readOnly: true });
    expect(read()).toBe(0);
  });
  // A barrier only needs one request. No cross-process wake is installed.
  clock.advance(0);
  await expect(barrier).resolves.toBe(1);
  expect(delivered).toEqual([0, 1]);
  w.stop();
});

test('raw and admin maintenance wake every owner after completion', async t => {
  const { a, b, db } = fixture(t);
  a.admin.declare({ types: { Doc: { fields: { n: { type: 'integer' } },
    indexes: { sorted: { kind: 'value', fields: ['n'] } } } }, relations: {} });
  const seen: number[][] = [[], []];
  for (const [index, engine] of [a, b].entries()) {
    engine.watch(() => engine.lastCommit(), seq => seen[index]!.push(seq));
    engine.watches.flushSync();
  }
  for (const rebuild of [
    () => db.rebuild('sorted'), () => db.rebuildAsync('sorted'),
    () => a.admin.rebuild('sorted'), () => a.admin.rebuildAsync('sorted'),
  ]) {
    const before = a.lastCommit();
    await rebuild();
    expect(a.lastCommit()).toBeGreaterThan(before);
    for (const engine of [a, b]) {
      engine.watches.flushSync();
      await engine.watches.settledAsync();
    }
    expect(seen[0]!.at(-1)).toBe(a.lastCommit());
    expect(seen[1]).toEqual(seen[0]);
  }
  expect(seen[0]).toHaveLength(5);
});

test('synchronous scopes refuse declared async callbacks before the first edit', async t => {
  const { a, errors, clock, read } = fixture(t);
  let calls = 0;
  const late = async () => {
    calls++;
    await Promise.resolve();
    a.patch('d', { n: 2 });
  };
  const refused = expect.objectContaining({ code: 'ASYNC_CALLBACK_FORBIDDEN' });
  // @ts-expect-error async transactions are invalid even when the result is ignored
  expect(() => a.transact(late)).toThrowError(refused);
  // @ts-expect-error read-only callbacks are synchronous too
  expect(() => a.read(late)).toThrowError(refused);
  // @ts-expect-error direct return of a rejected Promise
  expect(() => a.transactWithReceipt(() => Promise.reject('aborted'))).toThrowError(refused);
  expect(() => a.batch(late)).toThrowError(refused);
  const off = a.beforeCommit(['Doc'], late as () => void);
  expect(() => a.patch('d', { n: 1 })).toThrowError(refused);
  off();
  // @ts-expect-error watch dependencies must be read synchronously
  const w = a.watch(late, () => {});
  clock.advance(0);
  w.stop();
  expect(errors).toHaveLength(1);
  await Promise.resolve();
  expect(calls).toBe(0);
  expect(read()).toBe(0);
});

test('promise rejections from listeners reach their watch error handler', async t => {
  const { a, errors, clock, read } = fixture(t);
  const w = a.watch(read, async () => { throw new Error('closure'); });
  const q = a.query.of('Doc').watch(async () => { throw new Error('query'); });
  clock.advance(0);
  await Promise.resolve();
  expect(errors.sort()).toEqual(['closure', 'query']);
  w.stop();
  q.stop();
});

test('a watch or maintenance error that nothing handles is printed, and a handled one or a close is not', async t => {
  const { db, clock, read, a } = fixture(t);
  const printed = vi.spyOn(console, 'error').mockImplementation(() => {});
  t.onTestFinished(() => printed.mockRestore());
  const messages = (): unknown[] => printed.mock.calls.splice(0).map(([, error]) => (error as EarsError).message);
  const bare = createEarsEngine({ database: db, clock });

  const immediate = bare.query.of('Doc').watchCount(
    (count) => { throw new Error(`delivery ${count}`); },
    { minGapMs: 0, adaptiveMultiplier: 0 },
  );
  expect(messages()).toEqual(['delivery 1']);
  a.create('Doc', { n: 1 }, 'e');
  clock.advance(5);
  expect(messages()).toEqual(['delivery 2']);
  immediate.stop();

  const late = bare.query.of('Doc').watchCount(async () => { throw new Error('rejected'); });
  await Promise.resolve();
  expect(messages()).toEqual(['rejected']);
  late.stop();

  const reading = bare.watch(() => { throw new Error('read'); }, () => {});
  const hearing = bare.watch(read, () => { throw new Error('heard'); });
  clock.advance(1);
  expect(messages().sort()).toEqual(['heard', 'read']);
  reading.stop();
  hearing.stop();

  const maintained = createEarsEngine({ database: db, clock, autoMaintain: { activeDelayMs: 1 } });
  const drive = vi.spyOn(db, 'driveBackgroundWork').mockImplementationOnce(() => { throw new EarsError('INTERNAL', 'maintenance'); });
  maintained.patch('d', { n: 2 });
  clock.advance(5);
  expect(messages()).toEqual(['maintenance']);
  drive.mockRestore();

  const own: string[] = [];
  const handled = bare.query.of('Doc').watchCount(() => { throw new Error('own'); }, { onError: (error) => own.push(error.message) });
  handled.stop();
  expect(own).toEqual(['own']);
  bare.watch(read, () => {});
  db.close();
  clock.advance(100);
  expect(messages()).toEqual([]);
});
