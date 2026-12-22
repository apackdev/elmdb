import { Database } from 'elmdb';
import { expect, test, type TestContext } from 'vitest';
import { createEarsEngine, type CursorToken, type RawStoredCursor } from '../src/index.ts';
import { createTemporaryDatabases } from '../src/database/index.ts';

function shared(t: TestContext) {
  const handle = createTemporaryDatabases().open({
    schema: { types: { Doc: { fields: { title: { type: 'string' } } } }, relations: {} },
  });
  const db = Object.preventExtensions(handle.database);
  const a = createEarsEngine({ database: db });
  const b = createEarsEngine({ database: db });
  t.onTestFinished(() => {
    a.admin.stopWatches();
    b.admin.stopWatches();
    handle.dispose();
  });
  a.create('Doc', { title: 'v1' }, 'd');
  return { a, b, db };
}

test('a sibling write schedules every owner even when the writer has no watches', t => {
  const { a, b, db } = shared(t);
  const seen: unknown[] = [];
  a.watch(() => a.get('d')!.fields.title, value => seen.push(value));
  a.watches.flushSync();
  b.patch('d', { title: 'v2' });
  expect(a.watches.settled()).toBe(false);
  a.watches.flushSync();
  b.transact(() => b.patch('d', { title: 'v3' }));
  a.watches.flushSync();
  db.transact(() => b.patch('d', { title: 'v4' }));
  a.watches.flushSync();
  expect(seen).toEqual(['v1', 'v2', 'v3', 'v4']);
});

test('a single writer barrier drains both owners of dirty query watches', async t => {
  const { a, b } = shared(t);
  const first: number[] = [], second: number[] = [];
  a.query.of('Doc').watchCount(n => first.push(n));
  b.query.of('Doc').watchCount(n => second.push(n));
  a.create('Doc', { title: 'second' }, 'd2');
  await a.watches.settledAsync();
  expect(first).toEqual([1, 2]);
  expect(second).toEqual(first);
  b.watches.stopAll();
  b.destroy('d2');
  await a.watches.settledAsync();
  expect(first).toEqual([1, 2, 1]);
  expect(second).toEqual([1, 2]);
}, 5000);

test('nested snapshot helpers do not subscribe an entity watch to every commit', t => {
  const { a } = shared(t);
  const read = () => a.get('d')!.fields.title;
  const seen: unknown[] = [];
  const receipts: number[] = [];
  a.watch(() => a.read(read), value => seen.push(value));
  a.watch(() => a.transact(read, { readOnly: true }), value => seen.push(value));
  a.watch(() => a.transactWithReceipt(read, { readOnly: true }).readSeq, seq => receipts.push(seq));
  a.watches.flushSync();
  a.create('Doc', { title: 'noise' }, 'other');
  a.watches.flushSync();
  expect(seen).toEqual(['v1', 'v1']);
  expect(receipts).toHaveLength(2);
  expect(receipts[1]).toBe(a.lastCommit());
  a.patch('d', { title: 'v2' });
  a.watches.flushSync();
  expect(seen).toEqual(['v1', 'v1', 'v2', 'v2']);
});

test('a stop inside read suppresses delivery and releases the newly published native read set', t => {
  const { a, db } = shared(t);
  let delivered = 0;
  const w = a.watch(() => { w.stop(); return a.get('d'); }, () => { delivered++; });
  a.watches.flushSync();
  expect(delivered).toBe(0);
  expect(db.unregisterTrackedWatch(1)).toBe(false);
  expect(a.watches.activeCount).toBe(0);
});

test('a caughtUp inside heard settles without another mutation', async t => {
  const { a } = shared(t);
  let barrier: Promise<void> | undefined;
  const w = a.watch(() => a.get('d'), () => { barrier = w.caughtUp(); });
  a.watches.flushSync();
  expect(barrier).toBeDefined();
  await barrier;
}, 5000);

test('raw and wrapper rollbacks expire inner tokens and restore outer tokens', t => {
  const { a, b, db } = shared(t);
  const target = { position: 'thisCommit', version: 1 } as const;
  const transactions = [
    (fn: () => void) => db.transact(fn),
    (fn: () => void) => db.transactWithReceipt(fn),
    (fn: () => void) => b.transact(fn),
  ];
  a.transact(() => {
    for (const [i, run] of transactions.entries()) {
      const name = 'projection-' + i;
      const outer = a.admin.cursor(name);
      let inner!: CursorToken;
      expect(() => run(() => {
        inner = a.admin.cursor(name);
        a.admin.advanceCursor(outer, target);
        throw new Error('rollback');
      })).toThrow('rollback');
      expect(() => a.admin.advanceCursor(inner, target)).toThrow(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
      expect(a.admin.cursor(name).value).toBeUndefined();
      a.admin.advanceCursor(outer, target);
    }
  });
});

test('cursor position and pass are read exactly once, before native mutation', t => {
  const { a } = shared(t);
  const before = a.lastCommit();
  let positions = 0, passes = 0;
  a.transact(() => {
    a.admin.advanceCursor(a.admin.cursor('p'), {
      get position() {
        if (++positions > 1) throw new Error('second position read');
        return 'readsFrom' as const;
      },
      get pass() {
        if (++passes > 1) throw new Error('second pass read');
        return 'thisCommit' as const;
      },
      version: 1,
    });
    expect(a.admin.cursor('p').value).toEqual({ position: { sequence: before }, pass: 'thisCommit', version: 1 });
  });
  expect(a.admin.cursor('p').value?.pass).toBe(a.lastCommit());
  expect([positions, passes]).toEqual([1, 1]);
});

test('an aborted native cursor revision cannot overwrite the next root transaction', t => {
  const { db } = shared(t);
  for (const position of ['thisCommit', 'readsFrom'] as const) {
    let stale!: RawStoredCursor;
    expect(() => db.transact(() => {
      stale = db.advanceCursorRaw(position, null, null, { position, version: 1 });
      throw new Error('abort');
    })).toThrow('abort');
    db.transact(() => db.advanceCursorRaw(position, null, null, { position, version: 2 }));
    expect(() => db.transact(() =>
      db.advanceCursorRaw(position, stale.nativePin, stale.rev, { position, version: 3 }),
    )).toThrow(expect.objectContaining({ code: 'CURSOR_MOVED' }));
    expect(db.readCursorRaw(position)?.version).toBe(2);
  }
});

test('bare native handles coordinate a wrapper opened before a raw savepoint', t => {
  const { db } = shared(t);
  const native = Database.open(db.path);
  t.onTestFinished(() => native.close());
  const engine = createEarsEngine({ database: native });
  engine.transact(() => {
    const before = engine.admin.cursor('p');
    let stale!: CursorToken;
    expect(() => native.transact(() => {
      stale = engine.admin.cursor('p');
      throw new Error('rollback');
    })).toThrow('rollback');
    const target = { position: 'readsFrom', version: 1 } as const;
    expect(() => engine.admin.advanceCursor(stale, target)).toThrow(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
    engine.admin.advanceCursor(before, target);
  });
});

test('pending pin receipts follow the pass when it differs from the position', t => {
  const { db, a } = shared(t);
  const before = a.lastCommit();
  db.transact(() => {
    const first = db.advanceCursorRaw('p', null, null, {
      position: 'thisCommit', pass: 'readsFrom', version: 1,
    });
    expect(first).toMatchObject({ position: 'thisCommit', pass: before, nativePin: before });
    expect(db.readCursorRaw('p')).toEqual(first);
    const second = db.advanceCursorRaw('p', first.nativePin, first.rev, {
      position: 'readsFrom', pass: 'thisCommit', version: 2,
    });
    expect(second).toMatchObject({ position: { sequence: before }, pass: 'thisCommit' });
    expect(second.nativePin).toBeLessThan(0);
    expect(db.readCursorRaw('p')).toEqual(second);
    const token = a.admin.cursor('p');
    expect(token.value).toEqual({ position: { sequence: before }, pass: 'thisCommit', version: 2 });
    a.admin.advanceCursor(token, { position: 'thisCommit', version: 3 });
    const last = db.readCursorRaw('p')!;
    expect(last.position).toBe('thisCommit');
    expect(last.nativePin).toBeLessThan(0);
    expect(() => db.advanceCursorRaw('p', second.nativePin, last.rev, { position: 'readsFrom', version: 4 }))
      .toThrow(expect.objectContaining({ code: 'CURSOR_MOVED' }));
  });
  const sequence = a.lastCommit();
  expect(db.readCursorRaw('p')).toMatchObject({ position: { sequence }, nativePin: sequence, version: 3 });
});

test('a pending receipt is local to its root even when another writer reuses both persisted counters', t => {
  const { db, a } = shared(t);
  const sibling = Database.open(db.path);
  t.onTestFinished(() => sibling.close());
  const writer = createEarsEngine({ database: sibling });
  const before = db.lastCommit();
  const advance = (version: number) => ({ position: 'thisCommit', pass: 'thisCommit', version }) as const;
  let aborted!: RawStoredCursor;
  expect(() => db.transact(() => {
    aborted = db.advanceCursorRaw('p', null, null, advance(1));
    expect(aborted.position).toBe('thisCommit');
    expect(aborted.pass).toBe('thisCommit');
    expect(aborted.nativePin).toBeLessThan(0);
    expect(db.readCursorRaw('p')).toEqual(aborted);
    expect(a.admin.cursor('p').value).toEqual(advance(1));
    throw new Error('abort');
  })).toThrow('abort');
  sibling.transact(() => {
    writer.create('Doc', { title: 'new' }, 'sibling');
    const current = sibling.advanceCursorRaw('p', null, null, advance(2));
    expect(current.nativePin).not.toBe(aborted.nativePin);
    expect(current.rev).not.toBe(aborted.rev);
    expect(sibling.read(() => sibling.readCursorRaw('p'))).toEqual(current);
    expect(() => sibling.advanceCursorRaw('p', aborted.nativePin, aborted.rev, advance(3)))
      .toThrow(expect.objectContaining({ code: 'CURSOR_MOVED' }));
    sibling.advanceCursorRaw('p', current.nativePin, current.rev, advance(4));
  });
  expect(() => db.transact(() => db.advanceCursorRaw('p', aborted.nativePin, aborted.rev, advance(5))))
    .toThrow(expect.objectContaining({ code: 'CURSOR_MOVED' }));
  const sequence = before + 1;
  expect(db.readCursorRaw('p')).toMatchObject({ position: { sequence }, pass: sequence, nativePin: sequence, version: 4 });
  // @ts-expect-error a pending raw position cannot be used as a committed continuation
  expect(() => db.changedSince(['Doc'], aborted.position, 10)).toThrow(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
  expect(db.changedSince(['Doc'], { sequence: before }, 10).ids).toContain('sibling');
});

test('closing a database retires all owners and resolves pending barriers', async t => {
  const { a, b } = shared(t);
  const w = a.watch(() => a.get('d'), () => {});
  const pending = w.caughtUp();
  b.admin.close();
  await pending;
  expect(a.watches.activeCount).toBe(0);
  expect(() => a.watch(() => a.get('d'), () => {})).toThrow(expect.objectContaining({ code: 'CLOSED' }));
}, 5000);

const moved = expect.objectContaining({ code: 'INVALID_ARGUMENT' });

test('option getters run before transaction and child cursor scope entry', t => {
  const { a, db } = shared(t);
  const advance = (token: CursorToken) => a.admin.advanceCursor(token, { version: 1, position: 'readsFrom' });
  for (const tx of [a, db]) {
    let token!: CursorToken;
    expect(() => tx.transact(() => advance(token), {
      get runBeforeCommit() {
        expect(db.inUnit()).toBe(false);
        token = a.admin.cursor('outside');
        return true;
      },
    })).toThrow(moved);
    const name = tx === a ? 'ears' : 'native';
    a.transact(() => {
      const stale = a.admin.cursor(name);
      expect(() => tx.transact(() => { throw new Error('child'); }, {
        get runBeforeCommit() {
          advance(stale);
          a.admin.resetCursor(name);
          token = a.admin.cursor(name);
          return true;
        },
      })).toThrow('child');
      expect(() => advance(stale)).toThrow(moved);
      advance(token);
    });
  }
});

test('raw reset invalidates absent reads even during advance input conversion', t => {
  const { a, db } = shared(t);
  const target = { version: 1, position: 'readsFrom' } as const;
  db.transact(() => {
    const token = a.admin.cursor('empty');
    const other = a.admin.cursor('other');
    db.advanceCursorRaw('empty', null, null, target);
    db.resetCursor('empty');
    expect(() => a.admin.advanceCursor(token, target)).toThrow(moved);
    a.admin.advanceCursor(other, target);
    const next = a.admin.cursor('empty');
    expect(() => a.admin.advanceCursor(next, {
      version: 2,
      get position() {
        db.advanceCursorRaw('empty', null, null, target);
        db.resetCursor('empty');
        return 'readsFrom' as const;
      },
    })).toThrow(moved);
    a.admin.advanceCursor(a.admin.cursor('empty'), target);
  });
});

test('pre-bound transaction and read methods expire rolled-back reads', t => {
  const { db } = shared(t);
  const bare = Database.open(db.path);
  t.onTestFinished(() => bare.close());
  const transact = bare.transact.bind(bare);
  const read = bare.read.bind(bare);
  const engine = createEarsEngine({ database: bare });
  for (const invoke of [transact, read]) {
    const name = invoke === transact ? 'writer' : 'reader';
    engine.transact(() => {
      const live = engine.admin.cursor(name);
      let aborted!: CursorToken;
      expect(() => invoke(() => {
        aborted = engine.admin.cursor(name);
        throw new Error('cancel');
      })).toThrow('cancel');
      const target = { version: 1, position: 'readsFrom' } as const;
      expect(() => engine.admin.advanceCursor(aborted, target)).toThrow(moved);
      engine.admin.advanceCursor(live, target);
    });
  }
});

test('a direct native handle must be attached before sealing', t => {
  const { db } = shared(t);
  const bare = Object.preventExtensions(Database.open(db.path));
  t.onTestFinished(() => bare.close());
  expect(() => createEarsEngine({ database: bare })).toThrow(moved);
});
