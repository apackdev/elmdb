// v2 Query engine over N-API: Value/Order/Text(BM25F)/Trigram/Vector/Rank + Graph analytics + Aggregates + queryAsync.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const { Database } = require('../index.js');
const { buildWireBatch } = require('../client.js');

const schema = {
  types: {
    Doc: {
      fields: {
        title: { type: 'string' },
        body: { type: 'string' },
        group: { type: 'string' },
        score: { type: 'integer' },
      },
      indexes: {
        byScore: { kind: 'value', fields: ['score'] },
        byTitle: { kind: 'order', field: 'title', locale: 'en' },
        fts: { kind: 'text', fields: [['title', 3], ['body', 1]] },
        fuzzy: { kind: 'trigram', fields: ['title'] },
        emb: { kind: 'vector', fields: ['body'], dims: 4, quantization: 'sq8' },
        rank: { kind: 'rank', relations: ['cites'] },
      },
    },
  },
  relations: {
    cites: { endpoints: [{ source: 'Doc', target: 'Doc' }] },
  },
};

test('queries cover filters, ICU order, BM25F, trigram, vector, PPR, Leiden, aggregates, and queryAsync', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-v2-q-'));
  const db = Database.open(dir, { schema, buildPolicy: 'eager' });
  t.after(() => {
    try { db.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  db.executeWireBatch(buildWireBatch((b) => {
    const a = b.create('Doc', { title: 'Rust Storage', body: 'LMDB copy on write trees', group: 'sys', score: 10 }, 'd1');
    const c = b.create('Doc', { title: 'Graph Theory', body: 'PageRank and Leiden communities', group: 'algo', score: 20 }, 'd2');
    const d = b.create('Doc', { title: 'Alpha Engine', body: 'Vector HNSW nearest neighbor search', group: 'sys', score: 30 }, 'd3');
    b.link(a, 'cites', c);
    b.link(d, 'cites', c);
  }));
  db.setEmbeddings('emb', 'd1', [[1, 0, 0, 0]]);
  db.setEmbeddings('emb', 'd2', [[0, 1, 0, 0]]);
  db.setEmbeddings('emb', 'd3', [[0, 0, 1, 0]]);
  db.flush();

  // Order + filter + explain
  const ordered = db.query({
    source: { kind: 'type', typeName: 'Doc' },
    steps: [
      { kind: 'filter', expr: { op: 'range', field: 'score', low: [10, true], high: [30, true] } },
      { kind: 'orderSlice', by: 'field', field: 'title', dir: 'asc', locale: 'en' },
    ],
    terminal: { kind: 'ids' },
    explain: true,
  });
  assert.ok(ordered.explain);
  assert.deepEqual(ordered.ids, ['d3', 'd2', 'd1']);

  // BM25F async
  const bm25 = await db.queryAsync({
    source: { kind: 'type', typeName: 'Doc' },
    steps: [{ kind: 'score', spec: { kind: 'bm25f', index: 'fts', query: 'LMDB trees', topK: 5 } }],
    terminal: { kind: 'hits' },
  });
  assert.equal(bm25.hits[0].id, 'd1');

  // Vector near
  const vec = db.query({
    source: { kind: 'type', typeName: 'Doc' },
    steps: [{ kind: 'score', spec: { kind: 'vectorNear', index: 'emb', vector: [0, 0, 0.99, 0.01], topK: 2 } }],
    terminal: { kind: 'hits' },
  });
  assert.equal(vec.hits[0].id, 'd3');

  // Aggregates: count, sum, groupBy
  const cnt = db.query({ source: { kind: 'type', typeName: 'Doc' }, steps: [], terminal: { kind: 'count' } });
  assert.equal(cnt.count, 3);

  const sum = db.query({ source: { kind: 'type', typeName: 'Doc' }, steps: [], terminal: { kind: 'sum', field: 'score' } });
  assert.equal(sum.sum, 60);

  const grouped = db.query({
    source: { kind: 'type', typeName: 'Doc' },
    steps: [],
    terminal: { kind: 'groupBy', field: 'group', countsOnly: true },
  });
  assert.equal(grouped.kind, 'groupCounts');

  // Graph PPR
  const ppr = db.query({
    source: { kind: 'type', typeName: 'Doc' },
    steps: [{ kind: 'graphPpr', relKinds: ['cites'], seeds: [['d1', 1.0]], damping: 0.85, iterations: 20, tolerance: 1e-6 }],
    terminal: { kind: 'hits' },
  });
  assert.ok(ppr.hits.some((h) => h.id === 'd2'));

  // Prefix BM25F + lazy UTF-16 SearchHighlights + projected fields on Hits
  const emojiBody = 'Hi 👋 café authentication 🚀 tokenized';
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Doc', { title: 'Auth Guide', body: emojiBody, group: 'sec', score: 40 }, 'd4');
  }));
  const hlAns = db.query({
    source: { kind: 'type', typeName: 'Doc' },
    steps: [{ kind: 'score', spec: { kind: 'bm25f', index: 'fts', query: 'auth tok', prefix: true, requireAll: true, topK: 5 } }],
    terminal: { kind: 'hits', fields: ['title', 'body'], highlights: true },
  });
  assert.equal(hlAns.hits.length, 1);
  assert.equal(hlAns.hits[0].id, 'd4');
  assert.equal(hlAns.hits[0].row.fields.title, 'Auth Guide');
  assert.equal(hlAns.hits[0].row.fields.group, undefined);
  const bodyMarks = hlAns.hits[0].highlights.body.map(([el, s, e]) => [el, emojiBody.slice(s, e)]);
  assert.deepEqual(bodyMarks, [[0, 'authentication'], [0, 'tokenized']]);
});

test('an embedding can be a Float32Array, which reads the same as the numbers in it', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-f32-'));
  const schema = { types: { Doc: { fields: { text: { type: 'string', optional: true } }, indexes: { emb: { kind: 'vector', fields: ['text'], dims: 3, quantization: 'f32' } } } } };
  const db = Database.open(dir, { schema, unsafeTestNoSync: true });
  t.after(() => {
    db.close();
    rmSync(dir, { recursive: true, force: true });
  });
  db.executeWireBatch(buildWireBatch((b) => { for (const id of ['a', 'b', 'c']) b.create('Doc', {}, id); }));

  const numbers = new Float32Array([9, 0.1, 0.2, 0.3, 9]);
  const middle = numbers.subarray(1, 4);
  db.setEmbeddings('emb', 'a', [middle]);
  db.setEmbeddings('emb', 'b', [Array.from(middle)]);
  db.setEmbeddings('emb', 'c', [[1, 0, 0], new Float32Array([0, 1, 0])]);
  numbers.fill(0); // The database has its own copy.
  db.flush();
  const near = (vector) => {
    const { hits } = db.query({
      source: { kind: 'type', typeName: 'Doc' },
      steps: [{ kind: 'score', spec: { kind: 'vectorNear', index: 'emb', vector, topK: 3 } }],
      terminal: { kind: 'hits' },
    });
    return Object.fromEntries(hits.map(({ id, score }) => [id, score]));
  };
  const scores = near([0.1, 0.2, 0.3]);
  assert.equal(scores.a, scores.b);
  assert.ok(scores.a > 0.999, JSON.stringify(scores));
  assert.ok(near([0, 1, 0]).c > 0.999);

  const refused = [
    [new Float32Array([1, NaN, 0]), /finite/],
    [new Float32Array([1, Infinity, 0]), /finite/],
    [new Float32Array(2), /dimension|dims|length/i],
    [new Float32Array(20_000), /exceeds maximum 16384/],
    [new Float64Array(3), /an embedding must be an Array of numbers or a Float32Array/],
    [new Float32Array(new SharedArrayBuffer(12)), /SharedArrayBuffer/],
    [{ length: 3 }, /an embedding must be an Array of numbers or a Float32Array/],
  ];
  const detached = new Float32Array([1, 0, 0]);
  structuredClone(detached.buffer, { transfer: [detached.buffer] });
  refused.push([detached, /dimension|dims|length/i]);
  for (const [vector, message] of refused) {
    assert.throws(() => db.setEmbeddings('emb', 'a', [vector]), (error) => {
      assert.match(error.message, message);
      return true;
    });
  }
  assert.equal(near([0.1, 0.2, 0.3]).a, scores.a);
});

test('pages in the order of a field go on after a row without a value', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-v2-q-pages-'));
  const fields = { score: { type: 'integer', optional: true } };
  for (const [name, indexes] of Object.entries({ indexed: { byScore: { kind: 'value', fields: ['score'] } }, sorted: {} })) {
    const db = Database.open(join(dir, name), { schema: { types: { Doc: { fields, indexes } } }, buildPolicy: 'eager', unsafeTestNoSync: true });
    t.after(() => {
      db.close();
      rmSync(dir, { recursive: true, force: true });
    });
    db.executeWireBatch(buildWireBatch((b) => {
      for (const id of ['a', 'b', 'c']) b.create('Doc', {}, id);
      for (const score of [1, 2]) b.create('Doc', { score }, `d${score}`);
    }));
    const page = (order) => db.query({
      source: { kind: 'type', typeName: 'Doc' },
      steps: [{ kind: 'orderSlice', by: 'field', field: 'score', limit: 1, ...order }],
      terminal: { kind: 'hits', fields: ['score'] },
    }).hits;
    for (const [dir, all] of Object.entries({ asc: ['a', 'b', 'c', 'd1', 'd2'], desc: ['d2', 'd1'] })) {
      const seen = [];
      let after = {};
      for (let hits; (hits = page({ dir, ...after })).length > 0 && seen.length < 9;) {
        const { id, fields } = hits[0].row;
        seen.push(id);
        after = { afterId: id, afterValue: fields.score ?? null };
      }
      assert.deepEqual(seen.slice(0, all.length), all, `${name}, ${dir}`);
      assert.deepEqual(seen.toSorted(), ['a', 'b', 'c', 'd1', 'd2'], `${name}, ${dir}`);
    }
    assert.throws(() => page({ dir: 'asc', afterId: 'a' }), (error) => error.code === 'INVALID_ARGUMENT' && /requires afterValue/.test(error.message));
  }
});
