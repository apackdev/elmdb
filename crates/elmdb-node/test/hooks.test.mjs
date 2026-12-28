// What user code throws inside a call into elmdb: a beforeCommit hook, or a getter of an argument. It is the `cause` of
// the error elmdb throws, the very same value.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const { Database } = require('../index.js');
const { buildWireBatch } = require('../client.js');

const schema = { types: { Doc: { fields: { title: { type: 'string' } }, indexes: { by: { kind: 'value', fields: ['title'] } } } } };

function opened(t) {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-thrown-'));
  const db = Database.open(dir, { schema, unsafeTestNoSync: true });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  return db;
}

function caught(run) {
  try {
    run();
  } catch (error) {
    return error;
  }
  return assert.fail('nothing was thrown');
}

class QuotaError extends Error {
  constructor(left) {
    super(`only ${left} left`);
    this.left = left;
  }
}

const create = (db, title) => db.executeWireBatch(buildWireBatch((b) => { b.create('Doc', { title }); }));

test('the cause of HOOK_ABORTED is what the hook threw, for a batch and for a transaction', (t) => {
  const db = opened(t);
  const circular = new Error('its own cause');
  circular.cause = circular;
  const unprintable = { toString() { throw new Error('unprintable'); } };
  for (const thrown of [new QuotaError(3), 'just a string', { reason: 'an object' }, 7, Symbol('s'), circular, unprintable]) {
    const hook = db.registerBeforeCommit(['Doc'], () => { throw thrown; });
    for (const run of [() => create(db, 'a'), () => db.transact(() => create(db, 'b'))]) {
      const error = caught(run);
      assert.equal(error.code, 'HOOK_ABORTED');
      assert.equal(error.cause, thrown);
    }
    db.unregisterBeforeCommit(hook);
  }
  assert.equal(db.query({ source: { kind: 'type', typeName: 'Doc' }, terminal: { kind: 'count' } }).count, 0);
});

test('each failed hook is the cause of its own error', (t) => {
  const db = opened(t);
  let next;
  db.registerBeforeCommit(['Doc'], () => { throw next; });
  const errors = [new Error('same message'), new Error('same message'), new Error('another')].map((thrown) => {
    next = thrown;
    return [thrown, caught(() => create(db, 'a'))];
  });
  for (const [thrown, error] of errors) assert.equal(error.cause, thrown);
});

test('an argument whose getter throws is refused with what it threw', (t) => {
  const db = opened(t);
  const thrown = new QuotaError(1);
  const source = { kind: 'type', typeName: 'Doc' };
  const failing = (key, rest = {}) => ({ ...rest, get [key]() { throw thrown; } });
  const calls = {
    steps: () => db.query(failing('steps', { source })),
    expr: () => db.query({ source, steps: [failing('expr', { kind: 'filter' })] }),
    value: () => db.query({ source, steps: [{ kind: 'filter', expr: failing('value', { op: 'eq', field: 'title' }) }] }),
    limit: () => db.query({ source, steps: [failing('limit', { kind: 'orderSlice', by: 'id', dir: 'asc' })] }),
    types: () => db.setSchema(failing('types')),
    kind: () => db.setSchema({ types: { Doc: { fields: {}, indexes: { by: failing('kind') } } } }),
  };
  for (const [key, run] of Object.entries(calls)) {
    const error = caught(run);
    assert.equal(error.code, 'INVALID_ARGUMENT', key);
    assert.equal(error.message, `failed to read property '${key}': only 1 left`);
    assert.equal(error.cause, thrown);
  }
  // Nothing is left pending for the next call to trip over.
  assert.equal(db.query({ source, terminal: { kind: 'count' } }).count, 0);
});

test('a getter of an options object that throws is not swallowed', (t) => {
  const db = opened(t);
  const thrown = new QuotaError(1);
  assert.equal(caught(() => db.transact(() => 1, { get readOnly() { throw thrown; } })), thrown);
});
