// A process that exits with a database still open closes cleanly and flushes grouped writes on
// environment/process teardown. Hardwood uses file locks rather than LMDB `lock.mdb` POSIX semaphores,
// so exiting leaves no `lock.mdb` and allows immediate clean reopen.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createRequire } from 'node:module';

const binding = fileURLToPath(new URL('../index.js', import.meta.url));
const clientPath = fileURLToPath(new URL('../client.js', import.meta.url));
const { Database } = createRequire(import.meta.url)('../index.js');

// A blocked synchronous child prevents the test's own event loop from handling a timeout.
// Fail that case even if the child is stuck in native shutdown.
function runChild(args, timeout = 30_000) {
  return execFileSync(process.execPath, args, { encoding: 'utf8', timeout, killSignal: 'SIGKILL' });
}

test('an open hardwood database creates no LMDB lock.mdb and reopens cleanly after close', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-sem-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const db = Database.open(dir);
  assert.equal(existsSync(join(dir, 'lock.mdb')), false);
  assert.equal(existsSync(join(dir, 'data')), true);
  db.close();
  const reopened = Database.open(dir);
  assert.equal(reopened.openReport.restored, undefined);
  reopened.close();
});

const endings = {
  'calls process.exit': (dir) => [
    `const { Database } = require(${JSON.stringify(binding)});`,
    `const db = Database.open(${JSON.stringify(dir)});`,
    'db.stats();',
    'process.exit(0);',
  ].join('\n'),
  'runs out of work': (dir) => [
    `const { Database } = require(${JSON.stringify(binding)});`,
    `const db = Database.open(${JSON.stringify(dir)});`,
    'db.stats();',
  ].join('\n'),
  'is a worker thread its parent terminates': (dir) => [
    `const { Worker } = require('node:worker_threads');`,
    `const worker = new Worker(${JSON.stringify([
      `const { Database } = require(${JSON.stringify(binding)});`,
      `const db = Database.open(${JSON.stringify(dir)});`,
      'db.stats();',
      `require('node:worker_threads').parentPort.postMessage('open');`,
      'setInterval(() => {}, 1000);',
    ].join('\n'))}, { eval: true });`,
    `worker.once('message', () => worker.terminate());`,
  ].join('\n'),
};

for (const [ends, child] of Object.entries(endings)) {
  test(`a database left open where Node ${ends} closes cleanly and reopens without stale locks`, (t) => {
    const dir = mkdtempSync(join(tmpdir(), 'elmdb-exit-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    runChild(['-e', child(dir)]);
    assert.equal(existsSync(join(dir, 'lock.mdb')), false);
    const db = Database.open(dir);
    try {
      assert.equal(db.openReport.restored, undefined);
    } finally {
      db.close();
    }
  });
}

test('a process that exits with a grouped write persists it cleanly on exit', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-exit-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const schema = { types: { Note: { fields: { title: { type: 'string' } } } }, relations: {} };
  const child = [
    `const { Database } = require(${JSON.stringify(binding)});`,
    `const { buildWireBatch } = require(${JSON.stringify(clientPath)});`,
    `const db = Database.open(${JSON.stringify(dir)}, { schema: ${JSON.stringify(schema)}});`,
    `db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'kept' }, 'Note-1'); }));`,
    'process.stdout.write(String(db.stats().commitSeq));',
    'process.exit(0);',
  ].join('\n');
  const seq = Number(runChild(['-e', child]));
  const db = Database.open(dir);
  const reopened = db.stats().commitSeq;
  const row = db.get('Note-1');
  db.close();
  assert.equal(reopened, seq);
  assert.equal(row.fields.title, 'kept');
});

test('a database opened via openAsync registers for exit cleanup and flushes grouped writes on process.exit', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-exit-async-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const schema = { types: { Note: { fields: { title: { type: 'string' } } } }, relations: {} };
  const child = [
    `const { Database } = require(${JSON.stringify(binding)});`,
    `const { buildWireBatch } = require(${JSON.stringify(clientPath)});`,
    `(async () => {`,
    `  const db = await Database.openAsync(${JSON.stringify(dir)}, { schema: ${JSON.stringify(schema)}});`,
    `  db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'async-kept' }, 'Note-async-1'); }));`,
    `  process.stdout.write(String(db.stats().commitSeq));`,
    `  process.exit(0);`,
    `})();`,
  ].join('\n');
  const seq = Number(runChild(['-e', child]));
  assert.equal(existsSync(join(dir, 'lock.mdb')), false);
  const db = Database.open(dir);
  try {
    assert.equal(db.openReport.restored, undefined);
    assert.equal(db.stats().commitSeq, seq);
    assert.equal(db.get('Note-async-1').fields.title, 'async-kept');
  } finally {
    db.close();
  }
});

test('process.exit() in a callback of a unit, a read or a hook ends at once, and keeps what was committed', (t) => {
  const schema = { types: { Note: { fields: {} } } };
  const calls = {
    read: 'db.read(() => process.exit(0));',
    transact: `db.transact(() => { create('lost'); process.exit(0); });`,
    'nested transact': `db.transact(() => db.transact(() => { create('lost'); process.exit(0); }));`,
    'hook of a batch': `db.registerBeforeCommit(null, () => process.exit(0)); create('lost');`,
    'hook of a transact': `db.registerBeforeCommit(null, () => process.exit(0)); db.transact(() => create('lost'));`,
  };
  for (const [name, call] of Object.entries(calls)) {
    const waits = [];
    // Below the second that a close waits for others, on at least one of three runs: the machine may be busy.
    while (waits.length < 3 && !(Math.min(...waits) < 900)) {
      const dir = mkdtempSync(join(tmpdir(), 'elmdb-exit-inside-'));
      t.after(() => rmSync(dir, { recursive: true, force: true }));
      const exiting = Number(runChild(['-e', [
        `const { Database } = require(${JSON.stringify(binding)});`,
        `const { buildWireBatch } = require(${JSON.stringify(clientPath)});`,
        `const db = Database.open(${JSON.stringify(dir)}, { schema: ${JSON.stringify(schema)} });`,
        `const create = (id) => db.executeWireBatch(buildWireBatch((b) => { b.create('Note', {}, id); }));`,
        `create('kept');`,
        `process.on('exit', () => require('node:fs').writeSync(1, String(Date.now())));`,
        call,
      ].join('\n')]));
      waits.push(Date.now() - exiting);
      const db = Database.open(dir);
      try {
        assert.deepEqual([db.get('kept')?.id, db.get('lost')], ['kept', null], name);
      } finally {
        db.close();
      }
    }
    assert.ok(Math.min(...waits) < 900, `${name}: exit took ${waits} ms`);
  }
});

test('process.exit() in a callback ends the process while a flush, a rebuild, a sync or an open waits for that callback', async (t) => {
  const { promisify } = await import('node:util');
  const run = promisify((await import('node:child_process')).execFile);
  const calls = {
    // An open that comes first changes the schema under the transact, which then has to begin again.
    'a transact': `for (;;) try { db.transact(() => { create('lost'); leave(); }); } catch (e) { if (e.code !== 'WRITE_CONFLICT') throw e; }`,
    'a hook': `db.registerBeforeCommit(null, leave); create('lost');`,
  };
  // An open waits for the writer when it changes the schema.
  const open = 'Database.openAsync(db.path, { schema: { types: { Note: { fields: {} }, Other: { fields: {} } } } })';
  const jobs = ['db.flushAsync()', 'db.rebuildAsync()', 'db.syncAsync()', open];
  await Promise.all(jobs.flatMap((job) => Object.entries(calls).map(async ([name, call]) => {
    const dir = mkdtempSync(join(tmpdir(), 'elmdb-exit-writer-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const ran = run(process.execPath, ['-e', [
      `const { Database } = require(${JSON.stringify(binding)});`,
      `const { buildWireBatch } = require(${JSON.stringify(clientPath)});`,
      `const db = Database.open(${JSON.stringify(dir)}, { schema: { types: { Note: { fields: {} } } } });`,
      `const create = (id) => db.executeWireBatch(buildWireBatch((b) => { b.create('Note', {}, id); }));`,
      // Long enough for the job to start, and to wait for the callback's write.
      'const leave = () => { const until = Date.now() + 200; while (Date.now() < until); process.exit(7); };',
      `create('kept');`,
      // One for each of the threads that such jobs have, and one that waits for a thread.
      `for (let i = 0; i < 5; i++) ${job};`,
      call,
    ].join('\n')], { timeout: 20_000, killSignal: 'SIGKILL' });
    await assert.rejects(ran, (error) => {
      assert.equal(error.code, 7, `${job} beside ${name}: ${error.message}`);
      return true;
    });
    const db = Database.open(dir);
    try {
      assert.deepEqual([db.get('kept')?.id, db.get('lost')], ['kept', null], `${job} beside ${name}`);
    } finally {
      db.close();
    }
  })));
});

test('a worker that ends while it flushes, rebuilds and syncs leaves a database that opens clean', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-exit-worker-'));
  let db;
  t.after(() => {
    db?.close();
    rmSync(dir, { recursive: true, force: true });
  });
  // A crash as the worker's environment goes would end this child.
  runChild(['-e', [
    `const { Worker } = require('node:worker_threads');`,
    'let ended = 0;',
    'const start = () => {',
    `  const worker = new Worker(${JSON.stringify([
      `const { Database } = require(${JSON.stringify(binding)});`,
      `const { buildWireBatch } = require(${JSON.stringify(clientPath)});`,
      `const text = { kind: 'text', fields: [['title', 1]] };`,
      `const Note = { fields: { title: { type: 'string' } }, indexes: { text } };`,
      `const db = Database.open(${JSON.stringify(dir)}, { schema: { types: { Note } } });`,
      `db.executeWireBatch(buildWireBatch((b) => { for (let i = 0; i < 100; i++) b.create('Note', { title: 'word ' + i }); }));`,
      `for (const job of ['flushAsync', 'rebuildAsync', 'syncAsync']) db[job]().catch(() => {});`,
      `require('node:worker_threads').parentPort.postMessage('running');`,
      'setInterval(() => {}, 1000);',
    ].join('\n'))}, { eval: true });`,
    '  worker.once("error", (error) => { throw error; });',
    '  worker.once("message", () => worker.terminate());',
    '  worker.once("exit", () => { if (++ended < 5) start(); });',
    '};',
    'start();',
  ].join('\n')]);
  db = Database.open(dir);
  assert.deepEqual(db.check().mismatches, []);
  assert.deepEqual(db.stats().typeCounts, { Note: 500 });
});

test('handles that ran async jobs are collected by V8 once dropped', (t) => {
  const said = {};
  const calls = {
    query: `db.queryAsync({ source: { kind: 'allEntities' }, steps: [], terminal: { kind: 'count' } })`,
    flush: 'db.flushAsync()',
    check: 'db.checkAsync()',
    rebuild: 'db.rebuildAsync()',
  };
  for (const what of ['query', 'flush', 'check', 'rebuild', 'backup']) {
    const dir = mkdtempSync(join(tmpdir(), 'elmdb-exit-'));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const child = [
      `const { Database } = require(${JSON.stringify(binding)});`,
      `let db = Database.open(${JSON.stringify(join(dir, 'db'))});`,
      'let collected = false;',
      'const registry = new FinalizationRegistry(() => { collected = true; });',
      'registry.register(db, 0);',
      `const asked = ${what === 'backup' ? `db.backupAsync(${JSON.stringify(join(dir, 'copy'))})` : calls[what]};`,
      'db = undefined;',
      'asked.then(() => {',
      '  const until = Date.now() + 20000;',
      '  (function wait() {',
      '    global.gc();',
      '    if (!collected && Date.now() < until) return setImmediate(wait);',
      "    process.stdout.write(collected ? 'collected' : 'kept');",
      '  })();',
      '});',
    ].join('\n');
    said[what] = runChild(['--expose-gc', '-e', child], 60_000);
  }
  assert.deepEqual(said, { query: 'collected', flush: 'collected', check: 'collected', rebuild: 'collected', backup: 'collected' });
});
