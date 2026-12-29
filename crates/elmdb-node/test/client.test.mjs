// @ts-check
// Verifies elmdb/client zero-dependency binary wire batch encoder (`elmdb-wire` EWB1).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const require = createRequire(import.meta.url);
/** @type {typeof import('../index.js')} */
const { Database } = require('../index.js');
/** @type {typeof import('../client.js')} */
const { BatchSlot, WireBatchBuilder, buildWireBatch, encodeWireValue, decodeWireValue } = require('../client.js');

/** @type {import('../protocol/Schema.js').Schema} */
const schema = {
  types: {
    Item: {
      fields: {
        title: { type: 'string' },
        count: { type: 'integer', optional: true },
        score: { type: 'number', optional: true },
        when: { type: 'timestamp', optional: true },
        raw: { type: 'bytes', optional: true },
        meta: { type: 'object', optional: true },
        tags: { type: 'list', of: { type: 'string' }, optional: true },
      },
      indexes: {
        byTitle: { kind: 'value', fields: ['title'] },
      },
    },
  },
  relations: {
    links: {
      endpoints: [{ source: 'Item', target: 'Item' }],
      weighted: true,
    },
  },
};

test('WireBatchBuilder encodes all value types, BatchSlot refs, and executes in one crossing', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-client-'));
  const db = Database.open(dir, { schema, buildPolicy: 'eager' });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  const frame = buildWireBatch((b) => {
    const a = b.create('Item', {
      title: 'Alpha',
      count: 42,
      score: 3.14,
      when: new Date(1700000000000),
      raw: new Uint8Array([1, 2, 3, 255]),
      // Unsorted keys test UTF-8 byte sorting parity with Rust
      meta: { z: 1, a: 'ok', nested: { b: true, a: null } },
      tags: ['rust', 'lmdb'],
    }, 'item-a');
    assert.ok(a instanceof BatchSlot);
    const c = b.create('Item', { title: 'Beta', count: 7 }, 'item-b');
    b.link(a, 'links', c, { weight: 2.5, info: { note: 'intra-batch' } });
    b.patch(c, { count: 9 });
  });

  assert.equal(frame[0], 0x45); // 'E'
  assert.equal(frame[1], 0x57); // 'W'
  assert.equal(frame[2], 0x42); // 'B'
  assert.equal(frame[3], 0x31); // '1'

  const res = db.executeWireBatch(frame);
  assert.deepEqual(res.createdIds, ['item-a', 'item-b']);

  const rowA = db.get('item-a');
  assert.ok(rowA);
  assert.equal(rowA.fields.title, 'Alpha');
  assert.equal(rowA.fields.count, 42);

  const rowB = db.get('item-b');
  assert.ok(rowB);
  assert.equal(rowB.fields.count, 9);

  const edges = db.getEdges('item-a', 'links', 'out');
  assert.equal(edges.length, 1);
  assert.equal(edges[0].targetId, 'item-b');
  assert.equal(edges[0].weight, 2.5);
});

test('buildWireBatch rejects async/thenable callbacks, __proto__, non-plain objects, BatchSlot values, and bad flags', () => {
  assert.throws(
    () => buildWireBatch(/** @type {any} */ (async () => {})),
    /synchronous/,
  );
  const b = new WireBatchBuilder();
  assert.throws(() => b.create('Item', { title: 'bad', score: Number.NaN }), /Non-finite/);

  // __proto__ rejected in both top-level fields and nested objects
  const protoField = Object.create(null);
  protoField['__proto__'] = { x: 1 };
  assert.throws(() => buildWireBatch((x) => { x.create('Item', protoField); }), /__proto__/);
  const nestedProto = Object.create(null);
  nestedProto['__proto__'] = 1;
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { title: 'ok', meta: nestedProto }); }), /__proto__/);

  // BatchSlot rejected inside field value
  assert.throws(() => buildWireBatch((x) => {
    const s = x.create('Item', { title: 'a' });
    x.create('Item', { title: 'b', meta: s });
  }), /BatchSlot/);

  // Non-plain objects (Map, Float32Array) and prototype-spoofed Uint8Array/Date rejected
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { title: 'm', meta: new Map() }); }), /Unsupported/);
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { title: 'f', raw: /** @type {any} */ (new Float32Array(2)) }); }), /Unsupported/);
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { title: 's1', raw: Object.create(Uint8Array.prototype) }); }), TypeError);
  assert.throws(() => buildWireBatch((x) => {
    const spoofedView = Object.setPrototypeOf(new Int32Array([1, 2]), Uint8Array.prototype);
    x.create('Item', { title: 's2', raw: spoofedView });
  }), TypeError);
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { title: 's3', ts: Object.create(Date.prototype) }); }), TypeError);

  // Own spoofed `byteLength` on a real Uint8Array is ignored via intrinsic TypedArray getters
  const realWithFakeLen = new Uint8Array([0xaa, 0xbb]);
  Object.defineProperty(realWithFakeLen, 'byteLength', { value: 99999 });
  const encodedReal = buildWireBatch((x) => { x.create('Item', { title: 'ok', raw: realWithFakeLen }); });
  assert.ok(encodedReal.byteLength < 100);

  // Cross-realm Date and Uint8Array encode cleanly via intrinsic brand checks
  const crossRealmDate = vm.runInNewContext('new Date(1700000000000)');
  const crossRealmBytes = vm.runInNewContext('new Uint8Array([1, 2, 3])');
  const encodedCross = buildWireBatch((x) => { x.create('Item', { title: 'xrealm', ts: crossRealmDate, raw: crossRealmBytes }); });
  assert.ok(encodedCross.byteLength > 0);

  // Lone UTF-16 surrogates rejected in field names, nested object keys, type names, IDs, relKinds, and unset fields
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { ['bad\uD800key']: 1 }); }), /surrogate/);
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { title: 'ok', meta: { ['\uD800']: 1, ['\uD801']: 2 } }); }), /surrogate/);
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { title: 'ok', meta: { ['\uDC00']: 1 } }); }), /surrogate/);
  assert.throws(() => buildWireBatch((x) => { x.create('Bad\uD800Type', { title: 'ok' }); }), /surrogate/);
  assert.throws(() => buildWireBatch((x) => { x.create('Item', { title: 'ok' }, 'bad\uD800id'); }), /surrogate/);
  assert.throws(() => buildWireBatch((x) => { x.patch('bad\uDC00id', { title: 'ok' }); }), /surrogate/);
  assert.throws(() => buildWireBatch((x) => { x.unset('item-1', ['bad\uD800field']); }), /surrogate/);
  assert.throws(() => buildWireBatch((x) => { x.link('item-1', 'bad\uD800rel', 'item-2'); }), /surrogate/);
  assert.throws(() => buildWireBatch((x) => { x.unlink('item-1', 'bad\uDC00rel', 'item-2'); }), /surrogate/);
  const validEmoji = buildWireBatch((x) => { x.create('Item', { title: 'ok', meta: { ['😀']: 1 } }); });
  assert.ok(validEmoji.byteLength > 0);

  // BatchSlot ownership: cross-builder slot reuse and manually-constructed detached BatchSlots are rejected
  const ownerA = new WireBatchBuilder();
  const slotFromA = ownerA.create('Item', { title: 'a' });
  const ownerB = new WireBatchBuilder();
  ownerB.create('Item', { title: 'b' });
  assert.throws(() => ownerB.patch(slotFromA, { title: 'hijack' }), /does not belong to this WireBatchBuilder/);

  const ownerC = new WireBatchBuilder();
  ownerC.create('Item', { title: 'c' });
  assert.throws(() => ownerC.link(new BatchSlot(0), 'links', 'other'), /does not belong to this WireBatchBuilder/);

  // An invalid BatchSlot index is rejected
  assert.throws(() => new BatchSlot(-1), RangeError);
  const b2 = new WireBatchBuilder();

  // WireBatchBuilder.upsert hostile inputs: __proto__ bypass, non-plain, missing/empty/inherited id
  assert.throws(
    () => buildWireBatch((x) => { x.upsert('Item', JSON.parse('{"id":"i1","__proto__":null,"title":"hi"}')); }),
    /__proto__/,
  );
  assert.throws(
    () => buildWireBatch((x) => { x.upsert('Item', JSON.parse('{"id":"i1","__proto__":123,"title":"hi"}')); }),
    /__proto__/,
  );
  assert.throws(
    () => buildWireBatch((x) => { x.upsert('Item', JSON.parse('{"id":"i1","__proto__":{"a":1},"title":"hi"}')); }),
    /__proto__/,
  );
  assert.throws(() => buildWireBatch((x) => { x.upsert('Item', /** @type {any} */ ({ id: '' })); }), TypeError);
  assert.throws(() => buildWireBatch((x) => { x.upsert('Item', /** @type {any} */ ({})); }), TypeError);
  assert.throws(() => buildWireBatch((x) => { x.upsert('Item', /** @type {any} */ (null)); }), TypeError);
  const inherited = Object.create({ id: 'inherited-id' });
  assert.throws(() => buildWireBatch((x) => { x.upsert('Item', inherited); }), TypeError);
});

test('examples/diagnostics.mjs runs end-to-end against real Database & WireBatchBuilder without drifting (F5)', (t) => {
  const testDir = dirname(fileURLToPath(import.meta.url));
  const examplePath = join(testDir, '..', 'examples', 'diagnostics.mjs');
  const indexPath = join(testDir, '..', 'index.js');
  const shimDir = mkdtempSync(join(tmpdir(), 'elmdb-diag-shim-'));
  t.after(() => {
    rmSync(shimDir, { recursive: true, force: true });
  });
  const shimPath = join(shimDir, 'diag-binding.cjs');
  writeFileSync(
    shimPath,
    `const { Database } = require(${JSON.stringify(indexPath)});\n`
      + 'module.exports = { Database, collectDiagnostics() {}, takeDiagnostics() { return { spans: [], dropped: 0 }; } };\n',
  );
  const out = execFileSync(process.execPath, [examplePath, shimPath], { encoding: 'utf8' });
  assert.match(out, /0 spans, 0 dropped/);
});

test('Stack 4: symmetric encodeWireValue / decodeWireValue round-trip losslessly', () => {
  const samples = [
    null,
    false,
    true,
    0,
    -42,
    9_007_199_254_740_991,
    9_007_199_254_740_993n,
    -9_007_199_254_740_993n,
    3.1415926535,
    new Date(1_700_000_000_123),
    new Uint8Array([0, 1, 127, 255]),
    new Uint8Array([]),
    'hello 🌍',
    [1, new Date(42), new Uint8Array([9, 8]), { a: true, b: null }],
    { z: new Uint8Array([1, 2]), a: new Date(1000), nested: { k: 'v' } },
  ];
  for (const s of samples) {
    const encoded = encodeWireValue(s);
    assert.ok(encoded instanceof Uint8Array);
    const decoded = decodeWireValue(encoded);
    assert.deepStrictEqual(decoded, s);
  }
  assert.throws(() => decodeWireValue(new Uint8Array([0, 0])), RangeError);
  assert.throws(() => decodeWireValue(new Uint8Array([0x99])), RangeError);
});

test('Stage E (C5 + M4): WireWriter u32/frame/DAG bounds and WireReader canonical validation', (t) => {
  // 1. C5: Shared-ref DAG exceeding 1,000,000 nodes (1,001 * 1,000 + 1,002 = 1,002,002 nodes) fails fast with RangeError
  const sharedLeaf = new Array(1_000).fill(1);
  const dag = new Array(1_001).fill(sharedLeaf);
  assert.throws(() => encodeWireValue({ root: dag }), RangeError);
  assert.throws(() => buildWireBatch((b) => { b.create('Item', { title: 'dag', meta: { root: dag } }); }), RangeError);

  // 2. C5: Frame exceeding MAX_WIRE_BATCH_BYTES (256 MiB) fails fast before copying
  const tooBig = new Uint8Array(256 * 1024 * 1024 + 1);
  assert.throws(() => encodeWireValue(tooBig), RangeError);

  // 3. M4: ECMA Date boundaries (±8_640_000_000_000_000 ms) round-trip; out-of-range Timestamp bytes reject
  for (const boundMs of [-8_640_000_000_000_000, 8_640_000_000_000_000]) {
    const d = new Date(boundMs);
    const enc = encodeWireValue(d);
    const dec = decodeWireValue(enc);
    assert.ok(dec instanceof Date);
    assert.equal(dec.getTime(), boundMs);
  }
  assert.throws(() => encodeWireValue(new Date(Number.NaN)), RangeError);

  const makeTsFrame = (/** @type {bigint} */ ms, ns = 0) => {
    const b = new Uint8Array(13);
    const dv = new DataView(b.buffer);
    b[0] = 5;
    dv.setBigInt64(1, ms, true);
    dv.setUint32(9, ns, true);
    return b;
  };
  assert.throws(() => decodeWireValue(makeTsFrame(8_640_000_000_000_001n)), RangeError);
  assert.throws(() => decodeWireValue(makeTsFrame(-8_640_000_000_000_001n)), RangeError);
  assert.throws(() => decodeWireValue(makeTsFrame(0n, 1_000_000_000)), RangeError);

  // 4. M4: Negative zero (-0.0) float wire bytes rejected; +0.0 accepted as +0
  const posZeroFrame = new Uint8Array([4, 0, 0, 0, 0, 0, 0, 0, 0]);
  const posZero = decodeWireValue(posZeroFrame);
  assert.ok(Object.is(posZero, 0));
  const negZeroFrame = new Uint8Array([4, 0, 0, 0, 0, 0, 0, 0, 0x80]);
  assert.throws(() => decodeWireValue(negZeroFrame), RangeError);

  // 5. M4: Object '__proto__' key, duplicate keys, and unsorted UTF-8 keys (including U+E000 vs U+1F600) rejected
  const encRawObject = (/** @type {Array<[string, number]>} */ pairs) => {
    const te = new TextEncoder();
    /** @type {Array<[Uint8Array, number]>} */
    const parts = [];
    let bodyLen = 4;
    for (const [k, v] of pairs) {
      const kb = te.encode(k);
      parts.push([kb, v]);
      bodyLen += 4 + kb.length + 1; // bool tag 1/2
    }
    const out = new Uint8Array(1 + 4 + bodyLen);
    const dv = new DataView(out.buffer);
    out[0] = 11;
    dv.setUint32(1, bodyLen, true);
    dv.setUint32(5, pairs.length, true);
    let pos = 9;
    for (const [kb, tag] of parts) {
      dv.setUint32(pos, kb.length, true);
      pos += 4;
      out.set(kb, pos);
      pos += kb.length;
      out[pos++] = tag;
    }
    return out;
  };
  assert.throws(() => decodeWireValue(encRawObject([['__proto__', 2]])), RangeError);
  assert.throws(() => decodeWireValue(encRawObject([['a', 1], ['a', 2]])), RangeError);
  assert.throws(() => decodeWireValue(encRawObject([['b', 1], ['a', 2]])), RangeError);
  // UTF-8 byte order: '\uE000' (EE 80 80) < '😀' (F0 9F 98 80), whereas UTF-16 code units have 0xE000 > 0xD83D!
  const validUtf8Order = decodeWireValue(encRawObject([['\uE000', 1], ['😀', 2]]));
  assert.deepStrictEqual(validUtf8Order, { '\uE000': false, '😀': true });
  assert.throws(() => decodeWireValue(encRawObject([['😀', 2], ['\uE000', 1]])), RangeError);

  // 6. Corrupt Array/Object count exceeding byteLen fails fast before allocating/looping
  const badArrCount = new Uint8Array(9);
  badArrCount[0] = 10;
  new DataView(badArrCount.buffer).setUint32(1, 4, true);
  new DataView(badArrCount.buffer).setUint32(5, 999_999, true);
  assert.throws(() => decodeWireValue(badArrCount), RangeError);

  const badObjCount = new Uint8Array(9);
  badObjCount[0] = 11;
  new DataView(badObjCount.buffer).setUint32(1, 4, true);
  new DataView(badObjCount.buffer).setUint32(5, 999_999, true);
  assert.throws(() => decodeWireValue(badObjCount), RangeError);

  // 7. Native N-API `codec.rs` + `coerce.rs` ECMA Date boundary round-trip & out-of-range filter rejection
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-stage-e-dates-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const db = Database.open(dir, { schema, unsafeTestNoSync: true });
  t.after(() => db.close());

  const minDate = new Date(-8_640_000_000_000_000);
  const maxDate = new Date(8_640_000_000_000_000);
  db.executeWireBatch(
    buildWireBatch((b) => {
      b.create('Item', { title: 'min', when: minDate }, 'Item-min');
      b.create('Item', { title: 'max', when: maxDate }, 'Item-max');
    }),
  );
  const gotMin = db.get('Item-min');
  const gotMax = db.get('Item-max');
  assert.ok(gotMin && gotMin.fields.when instanceof Date && gotMin.fields.when.getTime() === -8_640_000_000_000_000);
  assert.ok(gotMax && gotMax.fields.when instanceof Date && gotMax.fields.when.getTime() === 8_640_000_000_000_000);

  const qMax = db.query({
    source: { kind: 'type', typeName: 'Item' },
    steps: [{ kind: 'filter', expr: { op: 'eq', field: 'when', value: maxDate } }],
    terminal: { kind: 'ids' },
  });
  assert.equal(qMax.kind, 'ids');
  assert.deepStrictEqual(qMax.ids, ['Item-max']);

  for (const badTsFilter of [
    8_640_000_000_000_001,
    -8_640_000_000_000_001,
    { ms: 9_007_199_254_740_992 },
    new Date(Number.NaN),
  ]) {
    assert.throws(
      () =>
        db.query({
          source: { kind: 'type', typeName: 'Item' },
          steps: [{ kind: 'filter', expr: { op: 'eq', field: 'when', value: badTsFilter } }],
        }),
      (/** @type {{ code?: string }} */ err) =>
        err.code === 'VALIDATION_FAILED' || err.code === 'INVALID_ARGUMENT',
    );
  }
});

test('a batch keeps the values each call was given, whatever the caller does to them afterwards', () => {
  const nested = { tags: ['first'], at: new Date(1_000), raw: new Uint8Array([1, 2]) };
  const fields = { title: 'one', meta: nested };
  const names = ['score'];
  const row = { id: 'item-3', title: 'three', meta: { deep: { n: 1 } } };
  const info = { note: 'kept' };

  const expected = buildWireBatch((b) => {
    b.create('Item', structuredClone(fields), 'item-1');
    b.patch('item-1', structuredClone(fields));
    b.unset('item-1', ['score']);
    b.upsert('Item', structuredClone(row));
    b.link('item-1', 'links', 'item-3', { weight: 1, info: structuredClone(info) });
  });

  const b = new WireBatchBuilder();
  b.create('Item', fields, 'item-1');
  b.patch('item-1', fields);
  b.unset('item-1', names);
  b.upsert('Item', row);
  b.link('item-1', 'links', 'item-3', { weight: 1, info });

  fields.title = 'changed';
  nested.tags.push('later');
  nested.at.setTime(2_000);
  nested.raw[0] = 99;
  names.push('title');
  names[0] = 'count';
  row.meta.deep.n = 2;
  info.note = 'changed';

  assert.deepEqual(b.encode(), expected);
});

test('one object reused across a loop writes each iteration its own values', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-batch-reuse-'));
  const db = Database.open(dir, { schema, unsafeTestNoSync: true });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  const b = new WireBatchBuilder();
  const fields = { title: '' };
  for (const title of ['a', 'b', 'c']) {
    fields.title = title;
    b.create('Item', fields, `item-${title}`);
  }
  db.executeWireBatch(b.encode());
  assert.deepEqual(['a', 'b', 'c'].map((id) => db.get(`item-${id}`)?.fields.title), ['a', 'b', 'c']);
});

test('a batch call that throws adds nothing, and the batch stays usable', () => {
  const expected = buildWireBatch((b) => {
    const kept = b.create('Item', { title: 'kept' });
    b.link(kept, 'links', b.create('Item', { title: 'second' }));
  });

  const b = new WireBatchBuilder();
  const kept = b.create('Item', { title: 'kept' });
  const boom = new Error('getter failed');
  assert.throws(() => b.create('Item', { title: 'half written', score: Number.NaN }), /Non-finite/);
  assert.throws(() => b.create('Item', { title: 'x', get meta() { throw boom; } }), (err) => err === boom);
  assert.throws(() => b.patch(kept, { title: 'x', meta: new Map() }), /Unsupported/);
  assert.throws(() => b.link(kept, 'links', /** @type {any} */ (7)), TypeError);
  assert.equal(b.length, 1);
  b.link(kept, 'links', b.create('Item', { title: 'second' }));
  assert.equal(b.length, 3);
  assert.deepEqual(b.encode(), expected);
});

test('a getter cannot write to the batch that is reading it', () => {
  const b = new WireBatchBuilder();
  assert.throws(
    () => b.create('Item', { get title() { b.create('Item', { title: 'inner' }); return 'outer'; } }),
    /while it is reading/,
  );
  assert.throws(
    () => b.create('Item', { get title() { b.encode(); return 'outer'; } }),
    /while it is reading/,
  );
  assert.equal(b.length, 0);
  assert.equal(b.create('Item', { title: 'after' }).slot, 0);
});

test('encode() can be repeated, and an earlier frame does not change as the batch grows', () => {
  const b = new WireBatchBuilder();
  b.create('Item', { title: 'one' }, 'item-1');
  const first = b.encode();
  const copy = Uint8Array.from(first);
  assert.deepEqual(b.encode(), first);
  b.create('Item', { title: 'two' }, 'item-2');
  const second = b.encode();
  assert.deepEqual(first, copy);
  assert.equal(new DataView(second.buffer, second.byteOffset).getUint32(4, true), 2);
});

test('a batch refuses its 1,000,001st value with a code, and the database refuses such a frame of another encoder', (t) => {
  const b = new WireBatchBuilder();
  // The list is a value as well.
  b.create('Item', { tags: Array(999_998).fill('') }, 'item-1');
  b.create('Item', { title: 'the last one' }, 'item-2');
  assert.throws(() => b.create('Item', { title: 'x' }), { name: 'RangeError', code: 'RESOURCE_LIMIT' });
  b.create('Item', {}, 'item-3');
  assert.equal(b.length, 3);

  const dir = mkdtempSync(join(tmpdir(), 'elmdb-batch-limit-'));
  const db = Database.open(dir, { schema, unsafeTestNoSync: true });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  // A null takes one byte in a frame, so `meta` is lengthened by `count` of them: an object, a key and a list in 9 bytes.
  const op = buildWireBatch((x) => x.create('Item', { title: '', meta: { nulls: [] } }));
  const list = op.length - 9;
  const object = list - 1 - 4 - 4 - 4 - 'nulls'.length;
  assert.deepEqual([op[object], op[list]], [11, 10]);
  for (const count of [999_997, 999_998]) {
    const frame = new Uint8Array(op.length + count);
    frame.set(op);
    const view = new DataView(frame.buffer);
    for (const at of [object + 1, list + 1, list + 5]) view.setUint32(at, view.getUint32(at, true) + count, true);
    if (count === 999_997) assert.equal(db.executeWireBatch(frame).createdIds.length, 1);
    else assert.throws(() => db.executeWireBatch(frame), { code: 'RESOURCE_LIMIT' });
  }
});

test('an array whose getter changes its length is written with the length it had', () => {
  for (const change of [(/** @type {number[]} */ a) => a.push(9), (/** @type {number[]} */ a) => { a.length = 1; }]) {
    const list = [1, 2];
    Object.defineProperty(list, 0, { enumerable: true, get() { change(list); return 1; } });
    const kept = list.length;
    const [first, second, ...more] = /** @type {unknown[]} */ (decodeWireValue(encodeWireValue(list)));
    assert.deepEqual([kept, first, more], [2, 1, []]);
    assert.ok(second === 2 || second === null);
  }
});

test('a view whose buffer shrank or was transferred is refused, and an empty one is not', () => {
  // TypeScript's ES2022 library knows no buffer that can be resized.
  const buffer = new /** @type {any} */ (ArrayBuffer)(8, { maxByteLength: 8 });
  const [fixed, tracking] = [new Uint8Array(buffer, 2, 4), new Uint8Array(buffer, 2)];
  buffer.resize(4);
  assert.throws(() => encodeWireValue(fixed), /Unsupported value type/);
  assert.equal(/** @type {Uint8Array} */ (decodeWireValue(encodeWireValue(tracking))).length, 2);
  buffer.resize(1);
  assert.throws(() => encodeWireValue(tracking), /Unsupported value type/);
  const moved = new Uint8Array(4);
  structuredClone(moved.buffer, { transfer: [moved.buffer] });
  assert.throws(() => encodeWireValue(moved), /Unsupported value type/);
  assert.deepEqual(decodeWireValue(encodeWireValue(new Uint8Array(0))), new Uint8Array(0));
});

test('unlink needs all three arguments, and a missing one throws instead of removing more', () => {
  const b = new WireBatchBuilder();
  const missing = /** @type {any} */ (undefined);
  assert.throws(() => /** @type {any} */ (b).unlink('item-1'), /unlinkAll/);
  assert.throws(() => /** @type {any} */ (b).unlink('item-1', 'links'), /unlinkAll/);
  assert.throws(() => b.unlink('item-1', 'links', missing), /unlinkAll/);
  assert.throws(() => b.unlink('item-1', missing, 'item-2'), /unlinkAll/);
  assert.throws(() => b.unlink('item-1', 'links', /** @type {any} */ (null)), /unlinkAll/);
  assert.throws(() => b.unlink('item-1', /** @type {any} */ (null), 'item-2'), /unlinkAll/);
  assert.throws(() => b.unlinkAll('item-1', missing), /relKind/);
  assert.throws(() => b.unlinkAll('item-1', /** @type {any} */ (null)), /relKind/);
  assert.throws(() => b.unlinkAll(missing), /Entity target/);
  assert.equal(b.length, 0);
});

test('unlinkAll removes every relation leaving an entity, or every one of a kind', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-unlink-all-'));
  const db = Database.open(dir, {
    schema: {
      types: { Item: { fields: { title: { type: 'string' } } } },
      relations: {
        links: { endpoints: [{ source: 'Item', target: 'Item' }] },
        cites: { endpoints: [{ source: 'Item', target: 'Item' }] },
      },
    },
    unsafeTestNoSync: true,
  });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  const edges = () => db.getEdges('a', null, 'both').map((e) => `${e.sourceId}-${e.relKind}-${e.targetId}`).sort();
  const write = (/** @type {(b: WireBatchBuilder) => void} */ fn) => db.executeWireBatch(buildWireBatch(fn));
  write((b) => {
    for (const id of ['a', 'b', 'c']) b.create('Item', { title: id }, id);
    b.link('a', 'links', 'b').link('a', 'links', 'c').link('a', 'cites', 'b').link('b', 'links', 'a');
  });
  write((b) => { b.unlink('a', 'links', 'c'); });
  assert.deepEqual(edges(), ['a-cites-b', 'a-links-b', 'b-links-a']);
  write((b) => { b.unlinkAll('a', 'links'); });
  assert.deepEqual(edges(), ['a-cites-b', 'b-links-a']);
  write((b) => { b.unlinkAll('a'); });
  assert.deepEqual(edges(), ['b-links-a']);
});

test('a many-to-many relation keeps every link between two entities, and unlink removes them all', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-repeated-link-'));
  const db = Database.open(dir, { schema, unsafeTestNoSync: true });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Item', { title: 'a' }, 'a');
    b.create('Item', { title: 'b' }, 'b');
    b.link('a', 'links', 'b', { info: { via: 1 } }).link('a', 'links', 'b', { info: { via: 2 } }).link('a', 'links', 'b');
  }));
  assert.equal(db.getEdges('a', 'links', 'out', 'b').length, 3);
  db.executeWireBatch(buildWireBatch((b) => { b.unlink('a', 'links', 'b'); }));
  assert.deepEqual(db.getEdges('a', 'links', 'out', 'b'), []);
});

/**
 * Runs `use` with a fresh copy of client.js, whose Date and ArrayBuffer checks count the exceptions that they cause.
 * @param {boolean} nodeTypes whether `process.getBuiltinModule`, which browsers and older Nodes lack, is there
 * @param {(client: typeof import('../client.js')) => Uint8Array} use
 */
function countingRefusals(nodeTypes, use) {
  const path = require.resolve('../client.js');
  const loaded = require.cache[path];
  let refusals = 0;
  /** @type {Array<() => void>} */
  const restore = [];
  for (const [owner, key] of /** @type {const} */ ([[Date.prototype, 'getTime'], [ArrayBuffer.prototype, 'byteLength'], [SharedArrayBuffer.prototype, 'byteLength']])) {
    const original = /** @type {PropertyDescriptor} */ (Object.getOwnPropertyDescriptor(owner, key));
    const read = original.get ?? original.value;
    /** @this {unknown} */
    const counted = function counted() {
      try {
        return read.call(this);
      } catch (error) {
        refusals += 1;
        throw error;
      }
    };
    Object.defineProperty(owner, key, { ...original, ...(original.get ? { get: counted } : { value: counted }) });
    restore.push(() => Object.defineProperty(owner, key, original));
  }
  const { getBuiltinModule } = process;
  try {
    if (!nodeTypes) Object.assign(process, { getBuiltinModule: undefined });
    delete require.cache[path];
    const bytes = use(require('../client.js'));
    return { bytes, refusals };
  } finally {
    Object.assign(process, { getBuiltinModule });
    require.cache[path] = loaded;
    for (const undo of restore) undo();
  }
}

test('encoding plain values throws and catches nothing on the way, and means the same without Node', () => {
  const fields = {
    title: 'a',
    when: new Date(5),
    raw: new Uint8Array([1]),
    tags: ['x', 'y'],
    meta: { nested: { at: new Date(6), list: [{ deep: 1 }] }, far: vm.runInNewContext('({ at: new Date(7) })') },
  };
  /** @param {typeof import('../client.js')} client */
  const encode = (client) => client.buildWireBatch((b) => { b.create('Item', fields, 'a'); });
  const inNode = countingRefusals(true, encode);
  const elsewhere = countingRefusals(false, encode);
  assert.equal(inNode.refusals, 0);
  assert.ok(elsewhere.refusals > 0);
  assert.deepEqual(inNode.bytes, elsewhere.bytes);

  for (const nodeTypes of [true, false]) {
    countingRefusals(nodeTypes, (client) => {
      for (const pretender of [
        Object.setPrototypeOf(new ArrayBuffer(8), Object.prototype),
        Object.setPrototypeOf(new SharedArrayBuffer(8), Object.prototype),
        Object.setPrototypeOf({}, Date.prototype),
      ]) {
        assert.throws(() => client.encodeWireValue(pretender), TypeError);
      }
      return client.encodeWireValue(Object.setPrototypeOf(new Date(5), Object.prototype));
    });
  }
});

test('decodeWireValue keeps a byte order mark that a string or a key starts with', () => {
  for (const value of ['\uFEFFtext', '\uFEFF', { '\uFEFFkey': '\uFEFF\uFEFF' }]) {
    assert.deepEqual(decodeWireValue(encodeWireValue(value)), value);
  }
});
