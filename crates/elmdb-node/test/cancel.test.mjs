// queryAsync with an AbortSignal: the query stops, the promise rejects with CANCELLED, and the signal is left as it was.
import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const { Database } = require('../index.js');
const { buildWireBatch } = require('../client.js');

const source = { kind: 'type', typeName: 'Doc' };
const ROWS = 10_000;
// How many of them are linked in a ring
const RING = 1000;
// Goes through all its rounds unless it is stopped, since what goes around a ring never comes to rest. Every round is
// over all the rows, which is what makes it last.
const slow = { source, steps: [{ kind: 'graphPpr', seeds: [['d0', 1]], damping: 0.9999, iterations: 10_000, tolerance: 0 }] };

const schema = {
  types: { Doc: { fields: { title: { type: 'string' } } } },
  relations: { cites: { cardinality: 'manyToMany', endpoints: [{ source: 'Doc', target: 'Doc' }] } },
};

/** @type {import('../index.js').Database} */
let db;
let dir;
before(() => {
  dir = mkdtempSync(join(tmpdir(), 'elmdb-cancel-'));
  db = Database.open(dir, { schema, unsafeTestNoSync: true });
  db.executeWireBatch(buildWireBatch((b) => {
    for (let i = 0; i < ROWS; i++) b.create('Doc', { title: `t${i}` }, `d${i}`);
    for (let i = 0; i < RING; i++) b.link(`d${i}`, 'cites', `d${(i + 1) % RING}`);
  }));
});
after(() => {
  try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('aborting stops a query, which rejects with CANCELLED and the reason of the signal', async () => {
  for (const reason of [new Error('the user typed on'), 'text', undefined]) {
    const controller = new AbortController();
    const answer = db.queryAsync(slow, { signal: controller.signal });
    setImmediate(() => controller.abort(reason));
    await assert.rejects(answer, (error) => {
      assert.equal(error.code, 'CANCELLED');
      assert.equal(error.message, 'query cancelled');
      assert.equal(error.cause, controller.signal.reason);
      return true;
    });
    assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
    // An aborted signal stops the next query before it starts.
    await assert.rejects(db.queryAsync({ source, terminal: { kind: 'count' } }, { signal: controller.signal }), { code: 'CANCELLED' });
  }
});

test('a query whose signal does not abort is as without one, and leaves no listener behind', async () => {
  const { signal } = new AbortController();
  const count = { source, terminal: { kind: 'count' } };
  const answers = await Promise.all([signal, undefined, null].map((given) => db.queryAsync(count, { signal: given })));
  answers.push(await db.queryAsync(count, undefined), await db.queryAsync(count, null), await db.queryAsync(count));
  for (const answer of answers) assert.equal(answer.count, ROWS);

  await assert.rejects(db.queryAsync({ source: { kind: 'type', typeName: 'Nope' }, terminal: { kind: 'count' } }, { signal }), { code: 'UNKNOWN_TYPE' });
  assert.throws(() => db.queryAsync({ source: { kind: 'nope' } }, { signal }), { code: 'INVALID_ARGUMENT' });
  assert.equal(getEventListeners(signal, 'abort').length, 0);
});

test('what is not an AbortSignal is refused', () => {
  const thrown = new Error('from the getter');
  for (const signal of [5, 'abort', {}, { aborted: false }, new AbortController()]) {
    assert.throws(() => db.queryAsync(slow, { signal }), { code: 'INVALID_ARGUMENT', message: 'signal must be an AbortSignal' });
  }
  assert.throws(() => db.queryAsync(slow, { signal: { get aborted() { throw thrown; } } }), (error) => {
    assert.equal(error.message, 'signal must be an AbortSignal: from the getter');
    assert.equal(error.cause, thrown);
    return true;
  });
  assert.throws(() => db.queryAsync(slow, { singal: new AbortController().signal }), (error) => {
    assert.match(error.message, /unknown key 'singal' in queryAsync options: did you mean 'signal'/);
    return true;
  });
});
