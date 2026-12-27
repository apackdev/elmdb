// The four canonical read workloads through the elmdb Node binding:
// `node crates/elmdb-node/bench/reads.mjs [--json] [--runs N]` after `npm run build:binding`.
// Builds the identical 10,000-row message store as `crates/elmdb/tests/support/reads.rs`, checks
// every answer against the oracle, emits canonical answer SHA-256 digests so
// `scripts/check-read-profile.py` proves byte-identical answers with Rust, and times `get`/`query`.
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { createRequire } from 'node:module';
import { tmpdir, cpus, totalmem, loadavg } from 'node:os';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';

const require = createRequire(import.meta.url);
const { Database } = require('../index.js');
const { WireBatchBuilder } = require('../client.js');

const args = process.argv.slice(2);
const json = args[0] === '--json';
if (json) args.shift();
let requestedRuns;
if (args.length) {
  assert.equal(args.shift(), '--runs', 'usage: reads.mjs [--json] [--runs N]');
  requestedRuns = Number(args.shift());
  assert.ok(Number.isSafeInteger(requestedRuns) && requestedRuns >= 1 && requestedRuns <= 100_000, 'runs must be 1..100000');
  assert.equal(args.length, 0, 'unexpected arguments');
}

const ROWS = 10_000;
const PER_CHANNEL = 100;
const WORDS = ['status', 'update', 'deploy', 'review', 'merge', 'branch', 'build', 'release'];
const id = (i) => `Message-${String(i).padStart(8, '0')}`;
const body = (i) => Array.from({ length: 150 }, (_, j) => WORDS[(i + j * 7) % WORDS.length]).join(' ');

function message(i) {
  const fields = {
    channel: `channel-${String(Math.floor(i / PER_CHANNEL)).padStart(4, '0')}`,
    title: `message ${i}`,
    sender: `sender-${i % 13}`,
    body: body(i),
    // Alphabetical keys inside nested object match `crates/elmdb/tests/support/reads.rs`.
    meta: { depth: i % 4, labels: ['inbox', `l${i % 5}`], thread: `thread-${Math.floor(i / 10)}` },
    tags: [0, 1, 2].map((j) => `tag-${(i + j) % 17}`),
    attachment: new Uint8Array(Array.from({ length: 64 }, (_, j) => (i * 31 + j) % 251)),
    score: i / 7,
    read: i % 2 === 0,
  };
  if (i % 5 !== 0) fields.note = i % 3 === 0 ? null : `note ${i}`;
  return fields;
}

function expectedFields(i) {
  const fields = {
    attachment: new Uint8Array(Array.from({ length: 64 }, (_, j) => (i * 31 + j) % 251)),
    body: body(i),
    channel: `channel-${String(Math.floor(i / PER_CHANNEL)).padStart(4, '0')}`,
    meta: { depth: i % 4, labels: ['inbox', `l${i % 5}`], thread: `thread-${Math.floor(i / 10)}` },
  };
  if (i % 5 !== 0) fields.note = i % 3 === 0 ? null : `note ${i}`;
  fields.read = i % 2 === 0;
  fields.score = i / 7;
  fields.sender = `sender-${i % 13}`;
  fields.tags = [0, 1, 2].map((j) => `tag-${(i + j) % 17}`);
  fields.title = `message ${i}`;
  return fields;
}

function expectedRow(i) {
  return { id: id(i), typeName: 'Message', trashed: false, fields: expectedFields(i) };
}

function expectedProjectedRow(i) {
  return {
    id: id(i),
    typeName: 'Message',
    trashed: false,
    fields: { sender: `sender-${i % 13}`, title: `message ${i}` },
  };
}

const schema = {
  types: {
    Message: {
      fields: {
        channel: { type: 'string' },
        title: { type: 'string' },
        sender: { type: 'string' },
        body: { type: 'string' },
        meta: { type: 'object' },
        tags: { type: 'list', of: { type: 'string' } },
        attachment: { type: 'bytes' },
        score: { type: 'number' },
        read: { type: 'boolean' },
        note: { type: 'string', optional: true, nullable: true },
      },
      indexes: {
        channel: { kind: 'value', fields: ['channel'] },
      },
    },
  },
  relations: {},
};

let source, binary;
if (json) {
  const root = fileURLToPath(new URL('../../../', import.meta.url));
  const git = (...gitArgs) => execFileSync('git', gitArgs, { cwd: root, encoding: 'utf8' }).trim();
  const suppliedCommit = process.env.ELMDB_PROFILE_SOURCE_COMMIT;
  const suppliedDirty = process.env.ELMDB_PROFILE_SOURCE_DIRTY;
  assert.equal(suppliedCommit === undefined, suppliedDirty === undefined, 'snapshot commit and dirty state must be supplied together');
  if (suppliedCommit !== undefined) {
    assert.match(suppliedCommit, /^[a-f0-9]{40}$/, 'snapshot commit must be a full Git SHA');
    assert.ok(suppliedDirty === 'true' || suppliedDirty === 'false', 'snapshot dirty state must be explicit');
  }
  source = suppliedCommit === undefined
    ? { commit: git('rev-parse', 'HEAD'), dirty: Boolean(git('status', '--porcelain', '--untracked-files=normal')), provenance: 'git' }
    : { commit: suppliedCommit, dirty: suppliedDirty === 'true', provenance: 'caller-provided snapshot' };
  const binaries = Object.keys(require.cache).filter((p) => p.endsWith('.node') && p.startsWith(fileURLToPath(new URL('../', import.meta.url))));
  assert.equal(binaries.length, 1, 'identify the actual loaded elmdb binary');
  binary = { name: binaries[0].split(/[\\/]/).at(-1), sha256: createHash('sha256').update(readFileSync(binaries[0])).digest('hex') };
}

const dir = mkdtempSync(join(tmpdir(), 'elmdb-read-bench-'));
let db;
try {
  db = Database.open(join(dir, 'db'), {
    schema,
    buildPolicy: 'eager',
  });
  for (let start = 0; start < ROWS; start += 500) {
    const batch = new WireBatchBuilder();
    for (let i = start; i < Math.min(start + 500, ROWS); i++) {
      batch.create('Message', message(i), id(i));
    }
    db.executeWireBatch(batch.encode());
  }

  const pageSpec = (fields) => ({
    source: { kind: 'type', typeName: 'Message' },
    steps: [
      { kind: 'filter', expr: { op: 'eq', field: 'channel', value: 'channel-0007' } },
      { kind: 'orderSlice', by: 'id', dir: 'asc', limit: 50 },
    ],
    terminal: fields ? { kind: 'rows', fields } : { kind: 'rows' },
  });

  const workloads = [
    {
      name: 'field',
      runs: 200,
      exec: () => {
        const row = db.get(id(742));
        return row && 'title' in row.fields
          ? { kind: 'field', present: true, value: row.fields.title }
          : { kind: 'field', present: false, value: null };
      },
      check: (ans) => assert.deepEqual(ans, { kind: 'field', present: true, value: 'message 742' }),
    },
    {
      name: 'page',
      runs: 100,
      exec: () => db.query(pageSpec(undefined)),
      check: (ans) => {
        assert.equal(ans.kind, 'rows');
        assert.equal(ans.rows.length, 50);
        for (let offset = 0; offset < 50; offset++) {
          assert.deepEqual(ans.rows[offset], expectedRow(7 * PER_CHANNEL + offset));
        }
      },
    },
    {
      name: 'page_projected',
      runs: 100,
      exec: () => db.query(pageSpec(['title', 'sender'])),
      check: (ans) => {
        assert.equal(ans.kind, 'rows');
        assert.equal(ans.rows.length, 50);
        for (let offset = 0; offset < 50; offset++) {
          assert.deepEqual(ans.rows[offset], expectedProjectedRow(7 * PER_CHANNEL + offset));
        }
      },
    },
    {
      name: 'all_rows',
      runs: 15,
      exec: () => db.query({
        source: { kind: 'type', typeName: 'Message' },
        steps: [],
        terminal: { kind: 'rows' },
      }),
      check: (ans) => {
        assert.equal(ans.kind, 'rows');
        assert.equal(ans.rows.length, ROWS);
        for (let i = 0; i < ROWS; i++) {
          assert.deepEqual(ans.rows[i], expectedRow(i));
        }
      },
    },
  ];

  const median = (arr) => {
    const sorted = [...arr].sort((a, b) => a - b);
    return sorted[Math.floor(sorted.length / 2)];
  };

  const results = [];
  for (const w of workloads) {
    const answer = w.exec();
    w.check(answer);
    if (w.name === 'page' || w.name === 'page_projected') {
      // See tests/support/reads.rs. Verify the scoped token on its own store
      // before normalizing the 16-byte fingerprint for the comparison.
      assert.match(answer.nextCursor, /^ec1:[0-9a-f]{50}$/);
      const next = pageSpec(w.name === 'page' ? undefined : ['title', 'sender']);
      next.steps[1].afterCursor = answer.nextCursor;
      const rows = db.query(next).rows;
      assert.deepEqual(rows.map(row => row.id), Array.from({ length: 50 }, (_, i) => id(7 * PER_CHANNEL + 50 + i)));
      answer.nextCursor = 'ec1:' + '0'.repeat(32) + answer.nextCursor.slice(36);
    }
    const canonical = Buffer.from(
      JSON.stringify(answer, (_k, v) => (v instanceof Uint8Array ? Array.from(v) : v)),
      'utf8',
    );
    const answerBytes = canonical.length;
    const answerSha256 = createHash('sha256').update(canonical).digest('hex');

    // Warmup
    w.exec();

    const runs = requestedRuns ?? w.runs;
    const readSyncNs = [];
    const decodeNs = [];
    for (let r = 0; r < runs; r++) {
      const t0 = process.hrtime.bigint();
      const res = w.exec();
      const t1 = process.hrtime.bigint();
      assert.ok(res && typeof res === 'object');
      readSyncNs.push(Number(t1 - t0));
      // The binding returns native JS objects directly across N-API with zero JS codec/MsgPack step.
      decodeNs.push(0);
    }

    results.push({ workload: w.name, answerBytes, answerSha256, readSyncNs, decodeNs });
    if (!json) {
      const medUs = (median(readSyncNs) / 1000).toFixed(1);
      console.log(`${w.name}: answer_bytes=${answerBytes} read_us=${medUs} decode_us=0.0`);
    }
  }

  if (json) {
    console.log(JSON.stringify({
      schemaVersion: 1,
      measurement: 'node-read-and-decode',
      fixture: { version: 2, rows: ROWS, perChannel: PER_CHANNEL, syncs: false },
      binary,
      source,
      runtime: {
        node: process.version,
        napi: process.versions.napi ?? 'unknown',
        v8: process.versions.v8 ?? 'unknown',
        platform: process.platform,
        arch: process.arch,
      },
      host: {
        cpu: cpus()[0]?.model ?? process.arch,
        cores: cpus().length,
        memoryBytes: totalmem(),
        loadavg: loadavg(),
      },
      workloads: results,
    }));
  }
} finally {
  if (db) db.close();
  rmSync(dir, { recursive: true, force: true });
}
