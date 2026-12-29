// Hostile JS <-> N-API boundary stress & property tests:
// throwing getters, hostile Proxies, sparse arrays, deep/huge JS graphs, TypedArrays, BigInt,
// Symbol, non-finite floats, lone UTF-16 surrogates, and concurrent close() racing async ops.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import fc from 'fast-check';

const require = createRequire(import.meta.url);
const { Database } = require('../index.js');
const { buildWireBatch } = require('../client.js');

const baseSchema = {
  types: {
    Note: {
      fields: {
        title: { type: 'string' },
        score: { type: 'integer', optional: true },
        meta: { type: 'any', optional: true },
      },
      indexes: {
        byTitle: { kind: 'value', fields: ['title'] },
        byScore: { kind: 'value', fields: ['score'] },
      },
    },
  },
  relations: {},
};

function makeTempDb(t, prefix = 'elmdb-hostile-') {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  const db = Database.open(dir, { schema: baseSchema, buildPolicy: 'eager' });
  t.after(() => {
    try { db.close(); } catch { /* may already be closed */ }
    rmSync(dir, { recursive: true, force: true });
  });
  return { dir, db };
}

test('throwing getters and hostile Proxy traps fail cleanly without poisoning subsequent calls', (t) => {
  const { db } = makeTempDb(t);
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Note', { title: 'baseline', score: 1 }, 'n1');
  }));

  const throwingGetter = {};
  Object.defineProperty(throwingGetter, 'source', {
    enumerable: true,
    get() {
      throw new RangeError('hostile-getter-boom');
    },
  });
  assert.throws(() => db.query(throwingGetter));

  const throwingOwnKeysProxy = new Proxy({}, {
    ownKeys() {
      throw new TypeError('hostile-ownkeys-boom');
    },
  });
  assert.throws(() => db.query(throwingOwnKeysProxy));

  const throwingGetProxy = new Proxy(
    { source: { kind: 'type', typeName: 'Note' }, steps: [], terminal: { kind: 'ids' } },
    {
      get(target, prop) {
        if (prop === 'steps') throw new Error('hostile-get-steps-boom');
        return target[prop];
      },
    },
  );
  assert.throws(() => db.query(throwingGetProxy));

  const throwingDescriptorProxy = new Proxy({ a: 1 }, {
    getOwnPropertyDescriptor() {
      throw new Error('hostile-descriptor-boom');
    },
  });
  assert.throws(() => db.query({
    source: { kind: 'type', typeName: 'Note' },
    steps: [{ kind: 'filter', expr: { op: 'eq', field: 'meta', value: throwingDescriptorProxy } }],
    terminal: { kind: 'ids' },
  }));

  // Verify zero leaked pending N-API exception: subsequent healthy call must succeed cleanly.
  const ok = db.query({
    source: { kind: 'type', typeName: 'Note' },
    steps: [],
    terminal: { kind: 'ids' },
  });
  assert.deepEqual(ok.ids, ['n1']);
});

test('sparse arrays, deep nesting, oversized node graphs, BigInt, Symbol, TypedArrays, and non-finite floats fail cleanly', (t) => {
  const { db } = makeTempDb(t);
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Note', { title: 'ok', score: 42 }, 'n1');
  }));

  // Sparse array with huge length (> MAX_JS_JSON_NODES = 1_000_000) rejected upfront without OOM.
  const hugeSparse = new Array(1_500_000);
  assert.throws(() => db.query({
    source: { kind: 'type', typeName: 'Note' },
    steps: [{ kind: 'filter', expr: { op: 'in', field: 'title', values: hugeSparse } }],
    terminal: { kind: 'ids' },
  }));

  // Small sparse array with holes converts holes to null cleanly without crashing.
  const smallSparse = ['ok', , 'other']; // eslint-disable-line no-sparse-arrays
  const sparseRes = db.query({
    source: { kind: 'type', typeName: 'Note' },
    steps: [{ kind: 'filter', expr: { op: 'in', field: 'title', values: smallSparse } }],
    terminal: { kind: 'ids' },
  });
  assert.deepEqual(sparseRes.ids, ['n1']);

  // Deep nesting past MAX_JS_JSON_DEPTH (64).
  let deep = { leaf: 1 };
  for (let i = 0; i < 80; i += 1) deep = { child: deep };
  assert.throws(() => db.query({
    source: { kind: 'type', typeName: 'Note' },
    steps: [{ kind: 'filter', expr: { op: 'eq', field: 'meta', value: deep } }],
    terminal: { kind: 'ids' },
  }));

  // Graph with > 1_000_000 total nodes via shared DAG references (alias bomb).
  let shared = [1, 2, 3, 4];
  for (let i = 0; i < 19; i += 1) shared = [shared, shared];
  assert.throws(() => db.query({
    source: { kind: 'type', typeName: 'Note' },
    steps: [{ kind: 'filter', expr: { op: 'eq', field: 'meta', value: shared } }],
    terminal: { kind: 'ids' },
  }));

  // Unsupported JS primitives & out-of-range BigInt: must throw cleanly without poisoning N-API.
  for (const hostile of [
    1n << 80n,
    -(1n << 80n),
    Symbol('nope'),
    () => 1,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
  ]) {
    assert.throws(() => db.query({
      source: { kind: 'type', typeName: 'Note' },
      steps: [{ kind: 'filter', expr: { op: 'eq', field: 'meta', value: hostile } }],
      terminal: { kind: 'ids' },
    }));
  }

  // In-range BigInt and Uint8Array convert cleanly; non-Uint8Array TypedArrays reject cleanly with INVALID_ARGUMENT.
  for (const edgeVal of [123n, -42n, new Uint8Array([1, 2, 3])]) {
    const res = db.query({
      source: { kind: 'type', typeName: 'Note' },
      steps: [{ kind: 'filter', expr: { op: 'eq', field: 'meta', value: edgeVal } }],
      terminal: { kind: 'ids' },
    });
    assert.deepEqual(res.ids, []);
  }
  assert.throws(
    () => db.query({
      source: { kind: 'type', typeName: 'Note' },
      steps: [{ kind: 'filter', expr: { op: 'eq', field: 'meta', value: new Float32Array([1, 2, 3]) } }],
      terminal: { kind: 'ids' },
    }),
    (err) => err.code === 'INVALID_ARGUMENT',
  );

  // Stack 4: sparse `new Array(0xffffffff)` rejected BEFORE allocation on EVERY collection N-API method (zero SIGABRT OOM)!
  const sparse4g = new Array(0xffffffff);
  assert.throws(() => db.setEmbeddings('v', 'n1', sparse4g), (err) => err.code === 'INVALID_ARGUMENT');
  assert.throws(() => db.setEmbeddings('v', 'n1', [sparse4g]), (err) => err.code === 'INVALID_ARGUMENT');
  assert.throws(() => db.registerBeforeCommit(sparse4g, () => null), (err) => err.code === 'INVALID_ARGUMENT');
  assert.throws(
    () => db.query({
      source: { kind: 'type', typeName: 'Note' },
      steps: [{ kind: 'filter', expr: { op: 'in', field: 'title', values: sparse4g } }],
      terminal: { kind: 'ids' },
    }),
    (err) => err.code === 'INVALID_ARGUMENT',
  );

  // Depth strictly beyond MAX_JS_JSON_DEPTH (128) rejected cleanly on structural JSON path.
  let deep135 = { op: 'eq', field: 'title', value: 'x' };
  for (let i = 0; i < 135; i += 1) deep135 = { op: 'not', filter: deep135 };
  assert.throws(
    () => db.query({
      source: { kind: 'type', typeName: 'Note' },
      steps: [{ kind: 'filter', expr: deep135 }],
      terminal: { kind: 'ids' },
    }),
    (err) => err.code === 'INVALID_ARGUMENT',
  );

  // Throwing `.then` getter on transact return value rolls back all writes (`i-then` absent).
  assert.throws(() => {
    db.transact(() => {
      db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'rollback-me', score: 1 }, 'i-then'); }));
      return {
        get then() {
          throw new Error('hostile .then getter');
        },
      };
    });
  });
  assert.equal(db.get('i-then'), null, 'i-then must be completely rolled back on hostile .then getter');

  // Lone UTF-16 surrogates in strings are strictly rejected with INVALID_ARGUMENT without poisoning N-API.
  for (const s of ['\uD800', '\uDFFF', 'pre-\uD800-mid-\uDFFF-post']) {
    assert.throws(
      () => db.query({
        source: { kind: 'type', typeName: 'Note' },
        steps: [{ kind: 'filter', expr: { op: 'eq', field: 'title', value: s } }],
        terminal: { kind: 'ids' },
      }),
      (err) => err.code === 'INVALID_ARGUMENT',
    );
  }

  // Database remains completely healthy after all hostile calls.
  assert.equal(db.get('n1')?.fields.title, 'ok');
});

test('a wire batch is only read from memory that no Worker can write to', (t) => {
  const { db } = makeTempDb(t);
  const batch = (id) => buildWireBatch((b) => { b.create('Note', { title: 'x' }, id); });
  const shared = (bytes) => {
    const copy = new Uint8Array(new SharedArrayBuffer(bytes.length));
    copy.set(bytes);
    return copy;
  };
  assert.throws(() => db.executeWireBatch(shared(batch('s1'))), { code: 'INVALID_ARGUMENT', message: /SharedArrayBuffer/ });
  for (const other of [new Uint8ClampedArray(batch('s1')), new DataView(new ArrayBuffer(8)), [...batch('s1')], 'text', null]) {
    // @ts-expect-error: not a Uint8Array
    assert.throws(() => db.executeWireBatch(other), { code: 'INVALID_ARGUMENT', message: /must be a Uint8Array/ });
  }
  /** @type {Uint8Array | undefined} */
  let derived = shared(batch('s2'));
  // The hook runs again for the writes it derived.
  const hook = db.registerBeforeCommit(null, () => {
    const once = derived;
    derived = undefined;
    return once;
  });
  assert.throws(() => db.executeWireBatch(batch('n1')), { code: 'INVALID_ARGUMENT', message: /beforeCommit hook must return .*SharedArrayBuffer/ });
  assert.equal(db.query({ source: { kind: 'type', typeName: 'Note' }, terminal: { kind: 'count' } }).count, 0);
  derived = Buffer.from(batch('s2'));
  db.executeWireBatch(Buffer.from(batch('n1')));
  assert.deepEqual([db.get('n1')?.id, db.get('s2')?.id], ['n1', 's2']);
  db.unregisterBeforeCommit(hook);
});

test('fast-check property: arbitrary JSON-like payloads never crash N-API boundary', (t) => {
  const { db } = makeTempDb(t);
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Note', { title: 'prop', score: 7 }, 'p1');
  }));

  fc.assert(
    fc.property(
      fc.oneof(
        fc.anything({ maxDepth: 4, maxKeys: 6 }),
        fc.jsonValue({ maxDepth: 4 }),
      ),
      (payload) => {
        try {
          db.query({
            source: { kind: 'type', typeName: 'Note' },
            steps: [{ kind: 'filter', expr: { op: 'eq', field: 'meta', value: payload } }],
            terminal: { kind: 'ids' },
          });
        } catch (err) {
          assert.ok(err instanceof Error);
        }
      },
    ),
    { numRuns: 150, seed: 20261129 },
  );

  assert.equal(db.get('p1')?.fields.score, 7);
});

test('concurrent close() racing off-thread queryAsync, executeWireBatchAsync, and flushAsync never hangs or crashes', async () => {
  for (let round = 0; round < 6; round += 1) {
    const dir = mkdtempSync(join(tmpdir(), `elmdb-close-race-${round}-`));
    const db = Database.open(dir, { schema: baseSchema, buildPolicy: 'eager' });
    try {
      db.executeWireBatch(buildWireBatch((b) => {
        for (let i = 0; i < 40; i += 1) {
          b.create('Note', { title: `row-${i}`, score: i }, `r-${i}`);
        }
      }));

      const inFlight = [];
      for (let i = 0; i < 12; i += 1) {
        inFlight.push(db.queryAsync({
          source: { kind: 'type', typeName: 'Note' },
          steps: [{ kind: 'filter', expr: { op: 'range', field: 'score', low: [0, true], high: [40, true] } }],
          terminal: { kind: 'rows' },
        }));
      }
      for (let i = 0; i < 4; i += 1) {
        inFlight.push(db.checkAsync());
      }
      inFlight.push(db.flushAsync());

      // Race close() while off-thread jobs are active on the libuv pool.
      db.close();

      const settled = await Promise.allSettled(inFlight);
      for (const outcome of settled) {
        if (outcome.status === 'rejected') {
          assert.ok(outcome.reason instanceof Error);
        }
      }
      // Post-close calls must reject/throw deterministically with closed error.
      assert.throws(() => db.get('r-0'), /database is closed/i);
    } finally {
      try { db.close(); } catch { /* already closed */ }
      rmSync(dir, { recursive: true, force: true });
    }
  }
});

test('a query refused within the reading of another leaves the handles of the other as they are', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-scopes-'));
  t.after(() => { rmSync(dir, { recursive: true, force: true }); });
  // The refused query stops within two arrays that hold more handles than V8 keeps in one block. Had elmdb closed the
  // scope of the outer one first, the collector would no longer see the handles with which the other query goes on.
  const ran = spawnSync(process.execPath, ['--expose-gc', '-e', `
    const { Database } = require(${JSON.stringify(require.resolve('../index.js'))});
    const db = Database.open(${JSON.stringify(dir)}, { schema: ${JSON.stringify(baseSchema)}, unsafeTestNoSync: true });
    const matching = (expr) => db.query({
      source: { kind: 'type', typeName: 'Note' }, steps: [{ kind: 'filter', expr }], terminal: { kind: 'ids' },
    });
    const eq = { op: 'eq', field: 'title', value: 'x' };
    const and = (...filters) => ({ op: 'and', filters });
    const many = Array(400).fill(eq);
    const answers = [];
    const between = { op: 'eq', field: 'title', get value() {
      try { matching(and(...many, and(...many, 'not a filter'))); } catch (error) { answers.push(error.code); }
      gc();
      return 'x';
    } };
    answers.push(matching(and(between, eq, eq)).kind);
    db.close();
    console.log(answers.join());
  `], { encoding: 'utf8' });
  assert.deepEqual([ran.status, ran.signal, ran.stdout.trim()], [0, null, 'INVALID_ARGUMENT,ids'], ran.stderr);
});

test('deeply nested arguments do not end the process when the stack is nearly used up', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-stack-'));
  t.after(() => { rmSync(dir, { recursive: true, force: true }); });
  const child = fileURLToPath(new URL('./stack.child.mjs', import.meta.url));
  const ran = spawnSync(process.execPath, ['--gc-interval=40', child, dir], { encoding: 'utf8' });
  assert.deepEqual([ran.status, ran.signal], [0, null], ran.stderr);
});

test('a Float16Array is no Uint8Array', { skip: typeof globalThis.Float16Array === 'undefined' }, (t) => {
  const { db } = makeTempDb(t);
  const Float16 = /** @type {any} */ (globalThis).Float16Array;
  const refused = (err) => err.code === 'INVALID_ARGUMENT';
  const frame = buildWireBatch((b) => { b.create('Note', { title: 'x' }, 'n1'); });
  const padded = new Uint8Array(frame.length * 2);
  padded.set(frame);
  assert.throws(() => db.executeWireBatch(new Float16(padded.buffer, 0, frame.length)), refused);
  assert.equal(db.get('n1'), null);
  const expr = { op: 'eq', field: 'meta', value: new Float16([1, 2]) };
  assert.throws(() => db.query({ source: { kind: 'type', typeName: 'Note' }, steps: [{ kind: 'filter', expr }], terminal: { kind: 'ids' } }), refused);
});
