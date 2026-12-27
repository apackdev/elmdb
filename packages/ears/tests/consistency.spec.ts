import assert from 'node:assert/strict';
import { cpSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'vitest';
import { createEarsEngine, type EarsDatabase, type Schema, type CursorToken, type EdgeDeltaEvent } from '../src/index.ts';
import { openDatabase, loadDump } from '../src/database/index.ts';

const string = { type: 'string' } as const;
const doc = { fields: { title: string } };
const make = (database: EarsDatabase) => createEarsEngine({ database });
function fixture(t: TestContext, types: Schema['types'] = { Doc: doc }, relations: Schema['relations'] = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-consistency-'));
  const path = join(dir, 'live');
  const handles: EarsDatabase[] = [];
  const cleanup: Array<() => void> = [];
  const open = (location: string, schema?: Schema) => {
    const db = openDatabase({ path: location, schema, buildPolicy: 'eager' });
    handles.push(db);
    return db;
  };
  t.onTestFinished(() => {
    for (const fn of cleanup.reverse()) fn();
    for (const db of handles.reverse()) db.close();
    rmSync(dir, { recursive: true, force: true });
  });
  const db = open(path, { types, relations });
  return { db, engine: make(db), dir, path, open, cleanup };
}

function replace(t: TestContext) {
  const live = fixture(t, { Public: doc });
  live.engine.create('Public', { title: 'public' }, 'old');
  const sibling = live.open(live.path);
  const source = fixture(t, { Private: { fields: { secret: string } } });
  source.engine.create('Private', { secret: 'private-value' }, 'new');
  source.db.sync();
  live.db.replaceWith(source.path);
  const expected = live.db.get('new');
  assert.equal(expected!.typeName, 'Private');
  assert.ok(sibling.replacedElsewhere());
  return { ...live, sibling, expected };
}

test('a sibling handle decodes a replacement with its own schema or fences the read', t => {
  const { sibling, expected } = replace(t);
  let row;
  try { row = sibling.get('new'); }
  catch (err) { return assert.equal((err as { code: string }).code, 'DATA_REPLACED'); }
  assert.deepEqual(row, expected);
});

test('a successful dump from a sibling handle preserves types and fields through load', t => {
  const { dir, open, sibling, expected } = replace(t);
  const dump = join(dir, 'dump.json');
  const dest = join(dir, 'restored');
  try { sibling.dump(dump); }
  catch (err) { return assert.equal((err as { code: string }).code, 'DATA_REPLACED'); }
  loadDump(dump, dest);
  const restored = open(dest);
  assert.deepEqual(restored.get('new'), expected);
});

test('a hook for Z still watches Z when a replacement changes the numeric type order', t => {
  const { db, engine, cleanup } = fixture(t, { Z: doc });
  const seen: string[] = [];
  cleanup.push(engine.beforeCommit(['Z'], delta => {
    for (const e of delta.entities) seen.push(e.typeName);
  }));
  const source = fixture(t, { A: doc, Z: doc });
  source.db.sync();
  db.replaceWith(source.path);
  engine.create('Z', { title: 'first' }, 'z');
  engine.create('A', { title: 'second' }, 'a');
  assert.deepEqual(seen, ['Z']);
});

test('hook registration resolves names against the catalog after reading JS accessors', t => {
  const { db, engine, cleanup } = fixture(t, { Z: doc });
  const source = fixture(t, { A: doc, Z: doc });
  source.db.sync();
  let reads = 0;
  const names = ['Z'];
  Object.defineProperty(names, 0, {
    get() {
      reads++;
      db.replaceWith(source.path);
      return 'Z';
    },
  });
  const seen: string[] = [];
  cleanup.push(engine.beforeCommit(names, delta => {
    for (const e of delta.entities) seen.push(e.typeName);
  }));
  assert.equal(reads, 1);
  engine.create('A', { title: 'ignored' }, 'a');
  engine.create('Z', { title: 'matched' }, 'z');
  assert.deepEqual(seen, ['Z']);
});

function mixed(t: TestContext) {
  const { engine } = fixture(t, { A: doc, B: { fields: { secret: string } } });
  engine.create('A', { title: 'public' }, 'a');
  engine.create('B', { secret: 'gold' }, 'b');
  return engine.query;
}

test('a projection cannot return an unrelated field with the same numeric slot', t => {
  const query = mixed(t);
  const rows = query.ids(['b']).all(['title']);
  assert.deepEqual(rows.flatMap(row => Object.keys(row.fields).filter(k => k !== 'title')), []);
});

test('a mixed filter cannot match a field missing on the candidate type', t => {
  const query = mixed(t);
  assert.deepEqual(query.allEntities().where('title', 'gold').ids(), []);
});

async function observe(f: ReturnType<typeof fixture>, engine: ReturnType<typeof make>, read: () => unknown) {
  const values: unknown[] = [];
  const watch = engine.watch(read, value => values.push(value));
  // The native watch scheduler may unref its timers.
  const timer = setTimeout(() => {}, 10000);
  f.cleanup.push(() => { clearTimeout(timer); watch.stop(); });
  const settle = () => watch.caughtUp({ soon: true });
  await settle();
  return { values, settle };
}

test('two engines on one database retain independent closure watches', async t => {
  const f = fixture(t);
  const a = f.engine, b = make(f.db);
  a.create('Doc', { title: 'original' }, 'x');
  a.create('Doc', { title: 'other' }, 'y');
  const x = await observe(f, a, () => a.get('x')!.fields.title);
  const y = await observe(f, b, () => b.get('y')!.fields.title);
  a.patch('x', { title: 'changed' });
  await Promise.all([x.settle(), y.settle()]);
  assert.equal(y.values.at(-1), 'other');
  assert.equal(x.values.at(-1), a.get('x')!.fields.title);
});

for (const read of ['changedSince', 'lastCommit']) {
  test('a single engine observes ' + read + ' advancing after caughtUp', async t => {
    const f = fixture(t);
    const a = f.engine;
    // Start with an existing feed tree. Creating it can itself invalidate a watch.
    a.create('Doc', { title: 'first' }, 'first');
    const sequence = a.lastCommit();
    const current = read === 'lastCommit' ? () => a.lastCommit()
      : () => a.admin.changedSince(['Doc'], { sequence }, 10).ids;
    const w = await observe(f, a, current);
    a.create('Doc', { title: 'new' }, 'new');
    await w.settle();
    assert.notDeepEqual(w.values[0], current());
    assert.deepEqual(w.values.at(-1), current());
  });
}

for (const by of ['id', 'field']) {
  test('ordered pages preserve repeated IDs when ordered by ' + by, t => {
    const { engine } = fixture(t);
    for (const id of ['a', 'b']) engine.create('Doc', { title: id }, id);
    const source = engine.query.ids(['a', 'a', 'b']);
    const query = by === 'id' ? source.orderById('asc') : source.orderBy('title', 'asc');
    const expected = query.all().map(row => row.id);
    const ids = [];
    let cursor: string | undefined;
    for (let i = 0; i <= expected.length; i++) {
      const page = (cursor ? query.afterCursor(cursor) : query).limit(1).page();
      ids.push(...page.rows.map(row => row.id));
      cursor = page.nextCursor;
      if (!cursor || !page.rows.length) break;
    }
    assert.deepEqual(ids, expected);
  });
}

test('destroy emits an unlink with the original endpoint ID in beforeCommit', t => {
  const { engine, cleanup } = fixture(t, { Doc: doc }, {
    link: { endpoints: [{ source: 'Doc', target: 'Doc' }] },
  });
  for (const id of ['left', 'right']) engine.create('Doc', { title: id }, id);
  engine.link('left', 'link', 'right');
  const edges: EdgeDeltaEvent[] = [];
  cleanup.push(engine.beforeCommit(['Doc'], delta => { edges.push(...delta.edges); }));
  engine.destroy('right');
  assert.deepEqual(edges, [{ op: 'unlink', relKind: 'link', sourceId: 'left', targetId: 'right' }]);
});

function named(t: TestContext) {
  const type = { fields: { name: string } };
  return fixture(t, { Doc: type, Other: type }, { link: { endpoints: [{ source: 'Doc', target: 'Doc' }] } });
}

test('a rolled-back batch cannot issue a commit number belonging to a later writer', t => {
  const { engine, open, path } = named(t);
  const sibling = open(path);
  let result: { commitSeq: number | null } | undefined;
  assert.throws(() => engine.transact(() => {
    result = engine.batch(b => { b.create('Doc', { name: 'aborted' }, 'x'); });
    throw new Error('rollback');
  }), /rollback/);
  const writer = make(sibling);
  const receipt = writer.transactWithReceipt(() => writer.create('Doc', { name: 'real' }, 'y'));
  sibling.sync();
  assert.equal(engine.get('x'), null);
  assert.equal(engine.get('y')!.fields.name, 'real');
  assert.ok(receipt.seq);
  assert.equal(result?.commitSeq, null);
});

test('orderById sorts the public IDs as documented, independent of insertion order', t => {
  const { engine } = named(t);
  for (const id of ['z', 'a']) engine.create('Doc', { name: id }, id);
  const asc = engine.query.of('Doc').orderById('asc');
  assert.deepEqual(asc.ids(), ['a', 'z']);
  assert.deepEqual(asc.offset(1).ids(), ['z']);
  assert.deepEqual(asc.after({ id: 'a' }).ids(), ['z']);
  const first = asc.limit(1).page();
  assert.deepEqual(first.rows.map(row => row.id), ['a']);
  assert.deepEqual(asc.afterCursor(first.nextCursor!).ids(), ['z']);
  assert.deepEqual(engine.query.of('Doc').orderById('desc').ids(), ['z', 'a']);
});

function graph(t: TestContext) {
  const { engine } = named(t);
  for (const id of ['one', 'two', 'three']) engine.create('Doc', { name: id }, id);
  engine.link('one', 'link', 'two');
  engine.create('Other', { name: 'outside' }, 'outside');
  return (seeds: Array<[string, number]>) => engine.query.of('Doc').ppr(seeds, { relKinds: ['link'] }).graphPpr().scores;
}

test('missing PPR seeds and seeds outside the input graph have the same empty support', t => {
  const scores = graph(t);
  assert.equal(scores([]).length, 3);
  assert.deepEqual(scores([['outside', 1]]), []);
  assert.deepEqual(scores([['missing', 1]]), []);
});

test('PPR rejects negative seed weights even if the seed no longer resolves', t => {
  const scores = graph(t);
  for (const id of ['one', 'missing']) {
    assert.throws(() => scores([[id, -1]]), err => (err as { code: string }).code === 'INVALID_ARGUMENT', id);
  }
});

test('a keyset from before clear cannot silently skip rows in the new database', t => {
  const { engine } = named(t);
  for (const id of ['old1', 'old2']) engine.create('Doc', { name: id }, id);
  const first = () => engine.query.of('Doc').orderById('asc').limit(1);
  const token = first().page().nextCursor;
  assert.ok(token);
  engine.admin.clear();
  engine.create('Doc', { name: 'new' }, 'z-new');
  assert.deepEqual(first().ids(), ['z-new']);
  let resumed;
  try { resumed = first().afterCursor(token!).ids(); }
  catch (error) { return assert.ok(['INVALID_ARGUMENT', 'DATA_REPLACED'].includes((error as { code: string }).code)); }
  assert.deepEqual(resumed, ['z-new']);
});

test('a rolled-back token stays invalid when a different wrapper opens the savepoint', t => {
  const { db: database, engine: a } = fixture(t);
  const b = createEarsEngine({ database });
  let stale!: CursorToken;
  let rejected = false, observed, actual;
  a.transact(() => {
    assert.throws(() => b.transact(() => {
      a.admin.advanceCursor(a.admin.cursor('proj'), { position: 'thisCommit', version: 1 });
      stale = a.admin.cursor('proj');
      throw new Error('rollback');
    }), /rollback/);
    assert.equal(a.admin.cursor('proj').value, undefined);
    b.transact(() => b.admin.advanceCursor(b.admin.cursor('proj'), { position: 'thisCommit', version: 2 }));
    observed = a.admin.cursor('proj').value!.version;
    actual = b.admin.cursor('proj').value!.version;
    try {
      a.admin.advanceCursor(stale, { position: 'thisCommit', version: 3 });
    } catch (error) {
      assert.ok(['INVALID_ARGUMENT', 'CURSOR_MOVED'].includes((error as { code: string }).code));
      rejected = true;
    }
  });
  database.sync();
  const committed = a.admin.cursor('proj').value!.version;
  assert.deepEqual([observed, actual, committed, !!rejected], [2, 2, 2, true]);
});

test('a cursor from the newer source must report incomplete history on an older backup in every scope', t => {
  const { db: database, engine, dir, open, path } = fixture(t);
  const reopen = (location: string) => make(open(location));
  engine.create('Doc', { title: 'in backup' }, 'd0');
  database.backup(join(dir, 'backup'));
  database.close();
  const middle = open(path);
  make(middle).create('Doc', { title: 'newer' }, 'd1');
  middle.close();
  const current = reopen(path);
  current.create('Doc', { title: 'latest' }, 'd2');
  const position = { sequence: current.lastCommit() };
  const restored = reopen(join(dir, 'backup'));
  restored.create('Doc', { title: 'post-restore' }, 'other');
  const tip = restored.lastCommit();
  assert.ok(position.sequence > tip);
  const read = () => restored.admin.changedSince(['Doc'], position, 10);
  const modes = {
    standalone: read().complete,
    read: restored.read(read).complete,
    lazy: restored.transact(read).complete,
    writing: restored.transact(() => { restored.nextCounter('n'); return read(); }).complete,
  };
  assert.deepEqual(modes, { standalone: false, read: false, lazy: false, writing: false });
});

test('every committed cursor position can be read back by changedSince', t => {
  const { engine } = fixture(t);
  engine.create('Doc', { title: 'source' }, 'd');
  const position = { sequence: engine.lastCommit(), key: 'invalid-key' };
  assert.throws(() => engine.transact(() => engine.admin.advanceCursor(engine.admin.cursor('proj'), {
    position, version: 1,
  })), { code: 'INVALID_ARGUMENT' });
  assert.equal(engine.admin.cursor('proj').value, undefined);
});

test('a rolled-back nested read expires while an earlier token for the same slot survives', t => {
  const { db, engine: a } = fixture(t);
  const b = make(db);
  a.transact(() => {
    const outer = a.admin.cursor('projection');
    let inner!: CursorToken;
    assert.throws(() => b.transact(() => {
      a.transact(() => { inner = a.admin.cursor('projection'); });
      throw new Error('rollback');
    }), /rollback/);
    const next = { position: 'thisCommit', version: 1 } as const;
    assert.throws(() => a.admin.advanceCursor(inner, next), { code: 'INVALID_ARGUMENT' });
    assert.throws(() => b.admin.advanceCursor(outer, next), { code: 'INVALID_ARGUMENT' });
    a.admin.advanceCursor(outer, next);
  });
});

test('matching catalogs on unrelated databases do not make page tokens portable', t => {
  const a = fixture(t).engine;
  const b = fixture(t).engine;
  for (const db of [a, b]) {
    for (const id of ['a', 'b']) db.create('Doc', { title: id }, id);
  }
  const cursor = a.query.of('Doc').orderById().limit(1).page().nextCursor!;
  assert.throws(() => b.query.of('Doc').orderById().afterCursor(cursor).ids(), { code: 'INVALID_ARGUMENT' });
});

test('mixed aggregates and ordering use the requested name on each row', t => {
  const number = { type: 'integer' } as const;
  const { engine } = fixture(t, { A: { fields: { value: number } }, B: { fields: { other: number } } });
  engine.create('A', { value: 2 }, 'a');
  engine.create('B', { other: 99 }, 'b');
  const all = engine.query.allEntities();
  assert.equal(all.sum('value'), 2);
  assert.deepEqual(all.orderBy('value').ids(), ['b', 'a']);
  assert.deepEqual(all.where('value', { isPresent: true }).ids(), ['a']);
});

test('nested rollback restores earlier patches and the original unindexed blob', t => {
  const { engine } = fixture(t, { Doc: { fields: { body: string, n: { type: 'integer' } } } });
  const body = 'x'.repeat(64 * 1024);
  engine.create('Doc', { body, n: 0 }, 'doc');
  engine.transact(() => {
    engine.patch('doc', { n: 1 });
    assert.throws(() => engine.transact(() => {
      engine.patch('doc', { body: 'y'.repeat(body.length) });
      engine.batch(b => {
        b.patch('doc', { n: 2 });
        b.patch('doc', { n: 3 });
      });
      throw new Error('rollback');
    }), /rollback/);
    assert.deepEqual(engine.get('doc')!.fields, { body, n: 1 });
  });
  assert.deepEqual(engine.get('doc')!.fields, { body, n: 1 });
});

test('repeated IDs continue from a manual keyset, including across changes before the boundary', t => {
  const { engine } = fixture(t);
  for (const id of ['a', 'b', 'c']) engine.create('Doc', { title: id }, id);
  const source = engine.query.ids(['a', 'b', 'b', 'b', 'c']);
  for (const [ordered, start] of [
    [source.orderById(), { id: 'a' }],
    [source.orderBy('title'), { id: 'a', value: 'a' }],
  ] as const) {
    const page1 = ordered.after(start).limit(2).page();
    assert.deepEqual(page1.rows.map(r => r.id), ['b', 'b']);
    assert.deepEqual(ordered.afterCursor(page1.nextCursor!).limit(2).ids(), ['b', 'c']);
    const offset = ordered.offset(2).limit(1).page();
    assert.deepEqual(ordered.afterCursor(offset.nextCursor!).limit(2).ids(), ['b', 'c']);
  }
  const sorted = source.orderBy('title');
  const first = sorted.limit(2).page();
  engine.patch('a', { title: 'z' });
  assert.deepEqual(sorted.afterCursor(first.nextCursor!).limit(4).ids(), ['b', 'b', 'c', 'a']);
});

test('a copy outside the database knows from the read receipt what a crash can still take back', async t => {
  const { engine, dir, path, open } = fixture(t);
  const start = { sequence: engine.lastCommit() };
  engine.create('Doc', { title: 'first' }, 'a');
  engine.create('Doc', { title: 'other' }, 'b');
  await engine.admin.waitDurable(engine.lastCommit());
  // What a crash leaves that takes back all that comes from here on.
  const crashed = join(dir, 'crashed');
  cpSync(path, crashed, { recursive: true });
  engine.patch('a', { title: 'second' });
  const { value, readSeq, durable } = engine.transactWithReceipt(() => {
    const page = engine.admin.changedSince(['Doc'], start, 1);
    return { page, titles: page.ids.map(id => engine.get(id)!.fields['title']) };
  }, { readOnly: true });
  assert.deepEqual(value.titles, ['second']);
  assert.equal(value.page.done, false);
  assert.equal(durable, false);

  const after = make(open(crashed));
  assert.equal(after.get('a')!.fields['title'], 'first');
  assert.equal((await engine.admin.waitDurable(readSeq)).state, 'durable');
  assert.equal(engine.lastCommit(), readSeq);
});
