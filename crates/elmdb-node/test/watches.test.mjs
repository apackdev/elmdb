// Sans-I/O live query watch hub over N-API: registerWatch, tickWatches, nextDueWatch, rerunWatch, cross-process catch-up.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const nativePath = require.resolve('../index.js');
const clientPath = require.resolve('../client.js');
const { Database } = require('../index.js');
const { buildWireBatch } = require('../client.js');

const schema = {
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

test('live watches invalidate selectively, dedup unchanged results, and catch up cross-process commits', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-v2-watch-'));
  let db1 = null;
  t.after(() => {
    try { db1?.close(); } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
  db1 = Database.open(dir, { schema, buildPolicy: 'eager' });

  // Hardwood v3 permits multiple independent handles in the same process without LMDB fcntl hazards.
  const db2 = Database.open(dir);
  db2.close();

  const openTasksSpec = {
    source: { kind: 'type', typeName: 'Task' },
    steps: [{ kind: 'filter', expr: { op: 'eq', field: 'done', value: false } }],
    terminal: { kind: 'ids' },
  };

  const reg = db1.registerWatch(openTasksSpec, { mode: 'declarative', minGapMs: 10 }, 1000);
  assert.deepEqual(reg.answer.ids, []);
  assert.equal(db1.watchesSettled(), true);

  // Unrelated type write must NOT dirty the Task watch!
  db1.executeWireBatch(buildWireBatch((b) => { b.create('Other', { name: 'unrelated' }, 'o1'); }));
  assert.equal(db1.watchesSettled(), true);

  // Matching Task write dirties the watch immediately!
  db1.executeWireBatch(buildWireBatch((b) => { b.create('Task', { title: 'Ship v2', done: false }, 't1'); }));
  assert.equal(db1.watchesSettled(), false);

  const future1 = Date.now() + 60_000;
  const nd = db1.nextDueWatch(future1, 0);
  assert.equal(nd.watchId, reg.watchId);
  const rerun = db1.rerunWatch(reg.watchId, openTasksSpec, future1, 1);
  assert.equal(rerun.changed, true);
  assert.deepEqual(rerun.answer.ids, ['t1']);
  assert.equal(db1.watchesSettled(), true);

  // Real cross-process write caught up selectively via hardwood change journal!
  execFileSync(
    process.execPath,
    [
      '-e',
      `const { Database } = require(${JSON.stringify(nativePath)});
       const { buildWireBatch } = require(${JSON.stringify(clientPath)});
       const db2 = Database.open(${JSON.stringify(dir)});
       try {
         db2.executeWireBatch(buildWireBatch((b) => { b.create('Task', { title: 'Cross-proc', done: false }, 't2'); }));
       } finally {
         db2.close();
       }`,
    ],
    { stdio: 'inherit' },
  );

  const future2 = future1 + 60_000;
  const dirty = db1.catchUpCrossProcess(future2);
  assert.deepEqual(dirty, [reg.watchId]);

  const tick = db1.tickWatches(future2 + 1000);
  assert.deepEqual(tick.dueIds, [reg.watchId]);
  const rerun2 = db1.rerunWatch(reg.watchId, openTasksSpec, future2 + 1000, 1);
  assert.equal(rerun2.changed, true);
  assert.equal(rerun2.answer.ids.length, 2);
  assert.equal(db1.watchesSettled(), true);

  assert.equal(db1.unregisterWatch(reg.watchId), true);

  // P0-7: Failing rerunWatch aborts running=false instead of wedging watchesSettled() forever!
  const reg2 = db1.registerWatch(openTasksSpec, { mode: 'declarative', minGapMs: 0 }, 1000);
  db1.executeWireBatch(buildWireBatch((b) => { b.create('Task', { title: 'Trigger', done: false }, 't3'); }));
  const nd2 = db1.nextDueWatch(future2 + 2000, 0);
  assert.equal(nd2.watchId, reg2.watchId);
  assert.throws(
    () => db1.rerunWatch(reg2.watchId, { source: { kind: 'type', typeName: 'MissingType' }, steps: [], terminal: { kind: 'ids' } }, future2 + 2000, 1),
    (err) => err.code === 'UNKNOWN_TYPE',
  );
  // Watch was cleanly aborted & requeued (not wedged in running=true), so a valid rerun settles it!
  const recovered = db1.rerunWatch(reg2.watchId, openTasksSpec, future2 + 3000, 1);
  assert.equal(recovered.answer.ids.length, 3);
  assert.equal(db1.watchesSettled(), true);

  db1.stopWatches();
});

test('readTrackedWatch / trackedWatchChanged / unregisterTrackedWatch enforce read-only & sync guards', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-v3-tracked-watch-'));
  let db = null;
  t.after(() => {
    try { db?.close(); } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
  db = Database.open(dir, { schema, buildPolicy: 'eager' });
  db.executeWireBatch(buildWireBatch((b) => { b.create('Task', { title: 'a', done: false }, 't1'); }));

  const first = db.readTrackedWatch(1, () => db.get('t1')?.fields.title);
  assert.equal(first.value, 'a');
  assert.ok(first.readSeq > 0);
  assert.equal(db.trackedWatchChanged(1), false);

  // Unrelated write leaves tracked watch clean.
  db.executeWireBatch(buildWireBatch((b) => { b.create('Other', { name: 'noise' }, 'o1'); }));
  assert.equal(db.trackedWatchChanged(1), false);

  // Related patch marks tracked watch dirty.
  db.executeWireBatch(buildWireBatch((b) => { b.patch('t1', { title: 'b' }); }));
  assert.equal(db.trackedWatchChanged(1), true);

  // Async callback rejected with ASYNC_CALLBACK_FORBIDDEN; write inside callback rejected with READ_ONLY.
  assert.throws(
    () => db.readTrackedWatch(2, async () => 'nope'),
    (err) => err.code === 'ASYNC_CALLBACK_FORBIDDEN',
  );
  assert.throws(
    () => db.readTrackedWatch(2, () => {
      db.executeWireBatch(buildWireBatch((b) => { b.create('Other', { name: 'bad' }, 'o2'); }));
    }),
    (err) => err.code === 'READ_ONLY',
  );

  // Custom JS error thrown inside callback is rethrown verbatim.
  assert.throws(
    () => db.readTrackedWatch(2, () => { throw new TypeError('custom-watch-err'); }),
    (err) => err instanceof TypeError && err.message === 'custom-watch-err',
  );

  assert.equal(db.unregisterTrackedWatch(1), true);
  assert.equal(db.unregisterTrackedWatch(1), false);
});

test('trackedWatchesChanged answers for many tracked watches at once, as of a commit read before the check', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-tracked-watches-'));
  const db = Database.open(dir, { schema, unsafeTestNoSync: true });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  const write = (fn) => {
    db.executeWireBatch(buildWireBatch(fn));
    return db.lastCommit();
  };
  write((b) => { for (const id of ['a', 'b', 'c']) b.create('Task', { title: id, done: false }, id); });
  for (const [index, id] of ['a', 'b', 'c'].entries()) db.readTrackedWatch(index + 1, () => db.get(id));
  assert.deepEqual(db.trackedWatchesChanged([1, 2, 3]), { changed: [], commit: db.lastCommit() });

  write((b) => { b.patch('b', { title: 'new' }); });
  const commit = write((b) => { b.create('Other', { name: 'noise' }); });
  assert.deepEqual(db.trackedWatchesChanged([3, 2, 1]), { changed: [2], commit });
  assert.deepEqual(db.trackedWatchesChanged([]), { changed: [], commit });
  // One it knows nothing about has to be read, as trackedWatchChanged says of it.
  assert.deepEqual(db.trackedWatchesChanged([1, 99]), { changed: [99], commit });

  for (const bad of [[0], [1.5], ['1'], [NaN], null, { length: 1 }, new Array(0xffffffff)]) {
    assert.throws(() => db.trackedWatchesChanged(bad), { code: 'INVALID_ARGUMENT' });
  }
  assert.throws(() => db.transact(() => db.trackedWatchesChanged([1])), { code: 'INVALID_ARGUMENT' });
});

test('changedSince refuses a type name that is no type, a former name included, inside and outside a read', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-feed-names-'));
  const db = Database.open(dir, { schema: { types: { Doc: { fields: {} } } }, unsafeTestNoSync: true });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  db.executeWireBatch(buildWireBatch((b) => { b.create('Doc', {}, 'd'); }));
  db.renameType('Doc', 'Page');
  const start = { sequence: 0 };
  const scopes = [(run) => run(), (run) => db.read(run), (run) => db.transact(run)];
  for (const within of scopes) {
    for (const types of [['Doc'], ['Page', 'Doc']]) {
      assert.throws(() => within(() => db.changedSince(types, start, 8)), { code: 'UNKNOWN_TYPE', message: "unknown type 'Doc'" });
    }
    assert.deepEqual(within(() => db.changedSince(['Page'], start, 8)).ids, ['d']);
  }
});
