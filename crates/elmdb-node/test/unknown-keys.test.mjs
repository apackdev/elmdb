// @ts-check
// A key nobody reads is refused by name, wherever an object crosses into elmdb: a misspelled option is never dropped.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
/** @type {typeof import('../index.js')} */
const { Database } = require('../index.js');
/** @type {typeof import('../client.js')} */
const { buildWireBatch } = require('../client.js');

const string = { type: 'string' };
const users = { types: { User: { fields: { email: string, age: { type: 'integer', optional: true } } } }, relations: { knows: { endpoints: [{ source: 'User', target: 'User' }] } } };

/** @param {import('node:test').TestContext} t @param {any} [schema] */
function open(t, schema = users) {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-unknown-keys-'));
  const db = Database.open(dir, { schema, unsafeTestNoSync: true });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  return { db, dir };
}

/** @param {string} code @param {string} path @param {RegExp} message */
const refusal = (code, path, message) => (/** @type {any} */ err) => {
  assert.equal(err.code, code, err.message);
  assert.equal(err.path, path);
  assert.match(err.message, message);
  return true;
};

test('a misspelled schema key is refused by open, openAsync, setSchema and declareSchema, and nothing is declared', async (t) => {
  const { db, dir } = open(t);
  const before = db.getSchema();
  const misspelled = /** @type {any} */ ({
    types: { User: { fields: { email: string }, indexes: { byEmail: { kind: 'value', fields: ['email'], uniqe: true } } } },
  });
  const refused = refusal('INVALID_SCHEMA', 'types.User.indexes.byEmail.uniqe', /unknown key 'uniqe'.*did you mean 'unique'/);
  assert.throws(() => db.setSchema(misspelled), refused);
  assert.throws(() => db.declareSchema(misspelled), refused);
  assert.throws(() => Database.open(join(dir, 'other'), { schema: misspelled }), refused);
  await assert.rejects(async () => Database.openAsync(join(dir, 'other'), { schema: misspelled }), refused);
  assert.deepEqual(db.getSchema(), before);
  assert.throws(() => db.setSchema(/** @type {any} */ ([])), refusal('INVALID_SCHEMA', /** @type {any} */ (undefined), /expected an object/));
});

test('a schema written by getSchema is accepted back, and a stored one still opens', (t) => {
  const schema = {
    types: {
      Doc: {
        fields: { title: string, tags: { type: 'list', of: string, optional: true }, owner: { type: 'ref', to: ['Doc'], optional: true, nullable: true } },
        indexes: { byTitle: { kind: 'value', fields: ['title'], unique: true }, order: { kind: 'order', field: 'title', locale: 'en' } },
        shortCode: 'doc',
      },
    },
    relations: { cites: { endpoints: [{ source: 'Doc', target: 'Doc' }], weighted: true } },
  };
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-stored-schema-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const db = Database.open(join(dir, 'db'), { schema: /** @type {any} */ (schema), unsafeTestNoSync: true });
  const stored = db.getSchema();
  // The types say of a key without a value that it is absent, not null.
  assert.doesNotMatch(JSON.stringify(stored), /:null/);
  db.setSchema(stored);
  assert.deepEqual(db.getSchema(), stored);
  db.executeWireBatch(buildWireBatch((b) => { b.create('Doc', { title: 'a' }, 'a'); }));
  db.dump(join(dir, 'dump.json'));
  db.close();
  const again = Database.open(join(dir, 'db'), { unsafeTestNoSync: true });
  assert.deepEqual(again.getSchema(), stored);
  again.close();
  Database.load(join(dir, 'dump.json'), join(dir, 'loaded'));
  const loaded = Database.open(join(dir, 'loaded'));
  assert.deepEqual(loaded.getSchema(), stored);
  loaded.close();
});

test('a misspelled open option is refused instead of opening the database another way', async (t) => {
  const { dir } = open(t);
  const refused = refusal('INVALID_ARGUMENT', 'readonly', /unknown key 'readonly' in open options: did you mean 'readOnly'/);
  assert.throws(() => Database.open(join(dir, 'x'), /** @type {any} */ ({ readonly: true })), refused);
  await assert.rejects(async () => Database.openAsync(join(dir, 'x'), /** @type {any} */ ({ readonly: true })), refused);
  // A key that is present but undefined asks for nothing.
  Database.open(join(dir, 'y'), /** @type {any} */ ({ readonly: undefined, unsafeTestNoSync: true })).close();
});

test('options that are no plain object are refused, not read as an object without keys', async (t) => {
  const { db, dir } = open(t);
  let ran = 0;
  const run = () => { ran += 1; };
  const spec = /** @type {any} */ ({ source: { kind: 'type', typeName: 'User' } });
  const refused = (/** @type {string} */ name) => refusal('INVALID_ARGUMENT', /** @type {any} */ (undefined), new RegExp(`the ${name} must be a plain object`));
  const notPlain = [new Map([['readOnly', true]]), new Date(), Object.create({ readonly: true }), new (class { readOnly = true; })()];
  for (const options of /** @type {any[]} */ ([true, 'readOnly', 1, 1n, Symbol('readOnly'), () => {}, [], [{ readOnly: true }], ...notPlain])) {
    assert.throws(() => Database.open(join(dir, 'x'), options), refused('open options'));
    await assert.rejects(async () => Database.openAsync(join(dir, 'x'), options), refused('open options'));
    assert.throws(() => db.transact(run, options), refused('transact options'));
    assert.throws(() => db.transactWithReceipt(run, options), refused('transact options'));
    assert.throws(() => db.registerWatch(spec, options), refused('watch policy'));
    await assert.rejects(async () => db.queryAsync(spec, options), refused('queryAsync options'));
  }
  assert.equal(ran, 0);
  assert.equal(existsSync(join(dir, 'x')), false);
  for (const options of /** @type {any[]} */ ([undefined, null])) {
    db.transact(run, options);
    assert.deepEqual((await db.queryAsync({ ...spec, terminal: { kind: 'count' } }, options)), { kind: 'count', count: 0 });
  }
  assert.equal(ran, 2);
});

test('a callback that is no function is refused by every call that takes one', (t) => {
  const { db } = open(t);
  const refused = refusal('INVALID_ARGUMENT', /** @type {any} */ (undefined), /^the callback must be a function$/);
  for (const callback of /** @type {any[]} */ ([undefined, null, 5, 'x', {}])) {
    assert.throws(() => db.read(callback), refused);
    assert.throws(() => db.transact(callback), refused);
    assert.throws(() => db.transactWithReceipt(callback), refused);
    assert.throws(() => db.registerBeforeCommit(null, callback), refused);
    assert.throws(() => db.readTrackedWatch(1, callback), refused);
    assert.throws(() => db.registerFoundElsewhere(callback), refused);
  }
});

test('a misspelled key in a query spec is refused with its path, in every call that takes one', async (t) => {
  const { db } = open(t);
  const source = { kind: 'type', typeName: 'User' };
  /** @type {Array<[any, string, string]>} */
  const cases = [
    [{ source: { ...source, includTrashed: true } }, 'source.includTrashed', 'includeTrashed'],
    [{ source, step: [] }, 'step', 'steps'],
    [{ source, steps: [{ kind: 'ofTypes', typeName: ['User'] }] }, 'steps[0].typeName', 'typeNames'],
    [{ source, steps: [{ kind: 'orderSlice', by: 'field', field: 'email', dir: 'asc', limt: 1 }] }, 'steps[0].limt', 'limit'],
    [{ source, steps: [{ kind: 'filter', expr: { op: 'range', field: 'age', low: [1, true], hihg: [2, true] } }] }, 'steps[0].expr.hihg', 'high'],
    [{ source, steps: [{ kind: 'filter', expr: { op: 'and', filters: [{ op: 'eq', field: 'email', value: 'a' }, { op: 'in', field: 'email', value: ['a'] }] } }] }, 'steps[0].expr.filters[1].value', 'values'],
    [{ source, steps: [{ kind: 'filter', exrp: 1, expr: { op: 'isNull', field: 'email' } }] }, 'steps[0].exrp', 'expr'],
    [{ source, terminal: { kind: 'rows', feilds: ['email'] } }, 'terminal.feilds', 'fields'],
  ];
  for (const [spec, path, meant] of cases) {
    const refused = refusal('INVALID_ARGUMENT', path, new RegExp(`did you mean '${meant}'`));
    assert.throws(() => db.query(spec), refused);
    assert.throws(() => db.read(() => db.query(spec)), refused);
    await assert.rejects(async () => db.queryAsync(spec), refused);
    assert.throws(() => db.registerWatch(spec), refused);
  }
  assert.throws(
    () => db.query(/** @type {any} */ ({ source, steps: [{ kind: 'distinct', by: 'id' }] })),
    refusal('INVALID_ARGUMENT', 'steps[0].by', /unknown key 'by' in steps\[0\]/),
  );
  // Undefined values ask for nothing.
  const answer = db.query(/** @type {any} */ ({
    source,
    steps: [{ kind: 'filter', expr: { op: 'range', field: 'age', low: [1, true], high: undefined, hihg: undefined } }],
    terminal: { kind: 'count' },
  }));
  assert.deepEqual(answer, { kind: 'count', count: 0 });
});

test('misspelled transact, watch, position and cursor options are refused before anything runs', (t) => {
  const { db } = open(t);
  let ran = 0;
  const run = () => { ran += 1; };
  const bad = (/** @type {object} */ options) => /** @type {any} */ (options);
  assert.throws(() => db.transact(run, bad({ readonly: true })), refusal('INVALID_ARGUMENT', 'readonly', /transact options: did you mean 'readOnly'/));
  assert.throws(() => db.transactWithReceipt(run, bad({ waitDurabel: true })), refusal('INVALID_ARGUMENT', 'waitDurabel', /known keys: runBeforeCommit, readOnly, holds/));
  assert.equal(ran, 0);
  const spec = /** @type {any} */ ({ source: { kind: 'type', typeName: 'User' } });
  assert.throws(() => db.registerWatch(spec, bad({ minGap: 5 })), refusal('INVALID_ARGUMENT', 'minGap', /watch policy: did you mean 'minGapMs'/));
  assert.throws(() => db.changedSince(['User'], bad({ sequence: 0, kye: 'a' }), 10), refusal('INVALID_ARGUMENT', 'kye', /position: did you mean 'key'/));
});

test('the published JSON Schema forbids the keys the engine refuses', () => {
  const schema = JSON.parse(readFileSync(new URL('../protocol/schema-1.json', import.meta.url), 'utf8'));
  assert.equal(schema.additionalProperties, false);
  const closed = (/** @type {any} */ node) => node.additionalProperties === false || node.unevaluatedProperties === false;
  for (const name of ['TypeDefinition', 'RelationDefinition', 'RelationEndpoint']) {
    assert.ok(closed(schema.$defs[name]), name);
  }
  for (const kind of schema.$defs.IndexDefinition.oneOf) assert.ok(closed(kind), JSON.stringify(kind));
  for (const kind of schema.$defs.FieldSpec.oneOf) assert.ok(closed(kind), JSON.stringify(kind));
  // A field is its type's keys plus `optional` and `nullable`, so only the whole can be closed.
  const field = schema.$defs.FieldDefinition;
  assert.ok(field.unevaluatedProperties === false, JSON.stringify(field).slice(0, 300));
  assert.ok(field.oneOf.every((/** @type {any} */ kind) => kind.additionalProperties !== false));
});

test('a misspelled link option is refused when the link is added to a batch', () => {
  assert.throws(
    () => buildWireBatch((b) => { b.link('a', 'cites', 'b', { wieght: 2 }); }),
    { name: 'TypeError', message: "unknown key 'wieght' in link options (known keys: weight, info)" },
  );
  buildWireBatch((b) => { b.link('a', 'cites', 'b', { weight: 2, wieght: undefined }); });
  // A relation from getEdges() fits as it is.
  const relation = { relKind: 'cites', sourceId: 'a', targetId: 'b', weight: 2, info: { page: 7 } };
  assert.deepEqual(
    buildWireBatch((b) => { b.link('b', 'cites', 'a', relation); }),
    buildWireBatch((b) => { b.link('b', 'cites', 'a', { weight: 2, info: { page: 7 } }); }),
  );
});
