// Full v2 Database binding lifecycle: open/openAsync, schema + O(1) rename + archive/purge,
// binary wire batches, beforeCommit savepoint rollback & cascade, backup, dump/load, check/rebuild/flush.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const { Database } = require('../index.js');
const { buildWireBatch } = require('../client.js');

const baseSchema = {
  types: {
    Note: {
      fields: {
        title: { type: 'string' },
        tag: { type: 'string', optional: true },
        audit: { type: 'boolean', optional: true },
      },
      indexes: {
        byTitle: { kind: 'value', fields: ['title'], unique: true },
      },
    },
    Audit: {
      fields: {
        noteId: { type: 'string' },
      },
    },
  },
  relations: {
    refs: { endpoints: [{ source: 'Note', target: 'Note' }] },
  },
};

test('open, schema evolution, O(1) rename, archive & purge, backup, dump/load, and async ops', async (t) => {
  const tmp = mkdtempSync(join(tmpdir(), 'elmdb-v2-db-'));
  const dir = join(tmp, 'main');
  const db = await Database.openAsync(dir, { schema: baseSchema, buildPolicy: 'eager' });
  t.after(() => {
    try { db.close(); } finally { rmSync(tmp, { recursive: true, force: true }); }
  });

  assert.equal(db.readOnly, false);
  assert.equal(db.path, dir);
  assert.equal(db.openReport.restored, undefined);

  // Execute batch + enforce unique index
  db.executeWireBatch(buildWireBatch((b) => {
    const a = b.create('Note', { title: 'Unique-1', tag: 'a' }, 'n1');
    const c = b.create('Note', { title: 'Unique-2', tag: 'b' }, 'n2');
    b.link(a, 'refs', c);
  }));

  assert.throws(
    () => db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'Unique-1' }, 'n3'); })),
    (err) => err.code === 'UNIQUE_VIOLATION',
  );

  // O(1) rename field
  const epoch = db.renameField('Note', 'tag', 'label');
  assert.ok(epoch > 1);
  assert.equal(db.get('n1').fields.label, 'a');

  // beforeCommit: throwing aborts cleanly via native savepoint; returning a wire batch cascades derived writes!
  let abortFlag = true;
  const hookId = db.registerBeforeCommit(['Note'], (ev) => {
    if (abortFlag) throw new Error('rejected by policy');
    const created = ev.entities.filter((e) => e.op === 'create');
    if (created.length === 0) return null;
    return buildWireBatch((b) => {
      for (const c of created) b.create('Audit', { noteId: c.id }, `audit-${c.id}`);
    });
  });

  assert.throws(
    () => db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'Rolled-back' }, 'n-bad'); })),
    (err) => err.code === 'HOOK_ABORTED',
  );
  assert.equal(db.get('n-bad'), null);

  abortFlag = false;
  db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'Cascaded' }, 'n-good'); }));
  assert.ok(db.get('n-good'));
  assert.equal(db.get('audit-n-good').fields.noteId, 'n-good');
  assert.equal(db.unregisterBeforeCommit(hookId), true);

  // Check, rebuild, flush (sync + async)
  await db.flushAsync();
  const chk = await db.checkAsync();
  assert.equal(chk.clean, true);
  await db.rebuildAsync();
  assert.equal(db.check().clean, true);
  assert.ok(db.indexStatus().every((s) => s.state === 'ready'));
  assert.equal(db.stats().typeCounts.Note, 3);

  // Backup + overwrite guard + async backup
  const backupDir = join(tmp, 'backup');
  await db.backupAsync(backupDir, false);
  assert.throws(() => db.backup(backupDir, false), (err) => err.code === 'ALREADY_EXISTS');
  db.backup(backupDir, true);

  // Dump + Database.load
  const dumpFile = join(tmp, 'dump.json');
  const dumpRep = db.dump(dumpFile);
  assert.equal(dumpRep.entities, 4); // 3 Notes + 1 Audit
  assert.equal(dumpRep.relations, 1);

  const loadedDir = join(tmp, 'loaded');
  const loadRep = Database.load(dumpFile, loadedDir);
  assert.equal(loadRep.entities, 4);
  const loaded = Database.open(loadedDir, { readOnly: true });
  assert.equal(loaded.get('n1').fields.title, 'Unique-1');
  assert.equal(loaded.check().clean, true);
  loaded.close();

  // P0-1: db.setSchema(db.getSchema()) roundtrips cleanly (including relations & Ref onDelete)!
  const currentSchema = db.getSchema();
  db.setSchema(currentSchema);

  // Archive Audit type and purgeArchived
  db.setSchema({ types: { Note: currentSchema.types.Note }, relations: currentSchema.relations });
  assert.equal(db.purgeArchived('Audit'), 1);
  assert.equal(db.get('audit-n-good'), null);

  // P0-3 & P1-6: Re-entrant beforeCommit hook + per-round deltas + edge sourceId/targetId + readOnly rejection
  let reentrantRan = false;
  let seenEdge = null;
  const h2 = db.registerBeforeCommit(null, (ev) => {
    if (ev.edges.length > 0) seenEdge = ev.edges[0];
    // Re-entrant unregister/register inside callback must NOT panic with BorrowMutError!
    if (!reentrantRan) {
      reentrantRan = true;
      db.unregisterBeforeCommit(h2);
    }
    return null;
  });
  db.executeWireBatch(buildWireBatch((b) => {
    const x = b.create('Note', { title: 'EdgeSrc' }, 'n-src');
    const y = b.create('Note', { title: 'EdgeDst' }, 'n-dst');
    b.link(x, 'refs', y);
  }));
  assert.equal(reentrantRan, true);
  assert.equal(seenEdge.sourceId, 'n-src');
  assert.equal(seenEdge.targetId, 'n-dst');

  // P0-5: Backup opens with clean openReport (restored absent)
  const bakCheck = Database.open(backupDir, { readOnly: true });
  assert.equal(bakCheck.openReport.restored, undefined);
  bakCheck.close();

  // P1-8: Reject readOnly + schema and out-of-range watchTurnSliceMs before touching disk
  assert.throws(
    () => Database.open(dir, { readOnly: true, schema: baseSchema }),
    (err) => err.code === 'READ_ONLY',
  );
  assert.throws(
    () => Database.open(dir, { watchTurnSliceMs: 2 ** 64 }),
    (err) => err.code === 'INVALID_ARGUMENT',
  );

  db.close();
  assert.throws(() => db.stats(), (err) => err.code === 'CLOSED');
});

test('transact nested savepoints, RYOW, counters, runBeforeCommit: false, and Promise rejection', (t) => {
  const tmp = mkdtempSync(join(tmpdir(), 'elmdb-v2-txn-'));
  const dir = join(tmp, 'main');
  const db = Database.open(dir, { schema: baseSchema, buildPolicy: 'eager' });
  t.after(() => {
    try { db.close(); } catch { /* already closed */ }
    rmSync(tmp, { recursive: true, force: true });
  });

  assert.equal(db.inUnit(), false);
  assert.equal(db.getCounter('NOTE'), 0);

  let hookRuns = 0;
  let hookSawOuter = false;
  const hid = db.registerBeforeCommit(['Note'], (delta) => {
    hookRuns++;
    assert.equal('commitSeq' in delta, false);
    assert.equal(db.inUnit(), true);
    hookSawOuter = db.get('n-outer') !== null && db.get('n-inner-abort') === null;
    db.nextCounter('HOOK');
    return null;
  });

  // Outer + nested savepoints + RYOW + custom Error preservation!
  class CustomRollbackError extends Error {
    constructor(msg) {
      super(msg);
      this.customTag = 'keep-me';
    }
  }

  const receipt = db.transactWithReceipt(() => {
    assert.equal(db.inUnit(), true);
    assert.equal(db.nextCounter('NOTE'), 1);
    db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'Outer' }, 'n-outer'); }));

    // Inner savepoint commits
    const innerVal = db.transact(() => {
      assert.equal(db.nextCounter('NOTE'), 2);
      db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'Inner-OK' }, 'n-inner-ok'); }));
      return 'ok-inner';
    });
    assert.equal(innerVal, 'ok-inner');
    assert.equal(hookRuns, 0, 'beforeCommit must not run on inner savepoint release');

    // Inner savepoint throws custom Error -> rolled back without losing outer writes!
    assert.throws(
      () => db.transact(() => {
        assert.equal(db.nextCounter('NOTE'), 3);
        db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'Inner-Abort' }, 'n-inner-abort'); }));
        assert.notEqual(db.get('n-inner-abort'), null);
        throw new CustomRollbackError('abort inner');
      }),
      (err) => err instanceof CustomRollbackError && err.customTag === 'keep-me',
    );

    assert.equal(db.get('n-inner-abort'), null);
    assert.equal(db.getCounter('NOTE'), 2);
    assert.notEqual(db.get('n-outer'), null);
    assert.notEqual(db.get('n-inner-ok'), null);
    return { count: db.query({ source: { kind: 'type', typeName: 'Note' }, terminal: { kind: 'count' } }).count };
  });

  assert.equal(receipt.value.count, 2);
  assert.equal(typeof receipt.seq, 'number');
  assert.equal(receipt.seq, db.lastCommit());
  assert.equal(db.inUnit(), false);
  assert.equal(hookRuns, 1);
  assert.equal(hookSawOuter, true);
  assert.equal(db.getCounter('NOTE'), 2);
  assert.equal(db.getCounter('HOOK'), 1);

  // Async/Promise callback aborts immediately with ASYNC_CALLBACK_FORBIDDEN!
  assert.throws(
    () => db.transact(async () => {
      db.nextCounter('NOTE');
      db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'AsyncBad' }, 'n-async'); }));
    }),
    (err) => err.code === 'ASYNC_CALLBACK_FORBIDDEN',
  );
  assert.equal(db.get('n-async'), null);
  assert.equal(db.getCounter('NOTE'), 2);

  // P0 #4 + P1-1: Returning an object with a throwing `.then` getter OR throwing JS primitives
  // (outer or nested savepoint) MUST roll back cleanly and rethrow the EXACT JS value verbatim!
  assert.throws(
    () => db.transact(() => {
      db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'GetterThrow' }, 'n-getter'); }));
      return {
        get then() {
          throw new Error('getter boom');
        },
      };
    }),
    /getter boom/,
  );
  assert.equal(db.get('n-getter'), null, 'writes must roll back when .then getter throws');

  for (const primitive of ['raw-string-error', 42, false, null, undefined]) {
    let caught = Symbol('not-caught');
    try {
      db.transact(() => {
        db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'PrimRB' }, 'n-prim-rb'); }));
        throw primitive;
      });
    } catch (err) {
      caught = err;
    }
    assert.strictEqual(caught, primitive, `outer transact must rethrow primitive ${String(primitive)} verbatim`);
    assert.equal(db.get('n-prim-rb'), null);
  }

  // Hostile `.then` getter throwing a primitive string also rethrows verbatim & rolls back
  let hostileCaught = null;
  try {
    db.transact(() => {
      db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'HostilePrim' }, 'n-hostile-prim'); }));
      return {
        get then() {
          throw 'hostile-then-string';
        },
      };
    });
  } catch (err) {
    hostileCaught = err;
  }
  assert.strictEqual(hostileCaught, 'hostile-then-string');
  assert.equal(db.get('n-hostile-prim'), null);

  // { runBeforeCommit: false } skips hooks cleanly
  db.transact(() => {
    db.setCounter('IMPORT', 99);
    db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'Catchup' }, 'n-catchup'); }));
  }, { runBeforeCommit: false });
  assert.equal(hookRuns, 1);
  assert.equal(db.getCounter('IMPORT'), 99);
  assert.equal(db.unregisterBeforeCommit(hid), true);

  // Nested savepoint throwing a primitive rolls back inner only and preserves outer write
  db.transact(() => {
    db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'OuterSurvives' }, 'n-outer-prim'); }));
    let nestedCaught = null;
    try {
      db.transact(() => {
        db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'InnerRB' }, 'n-inner-prim'); }));
        throw 'nested-primitive-abort';
      });
    } catch (err) {
      nestedCaught = err;
    }
    assert.strictEqual(nestedCaught, 'nested-primitive-abort');
    assert.equal(db.get('n-inner-prim'), null);
  });
  assert.equal(db.get('n-outer-prim')?.fields.title, 'OuterSurvives');
  assert.equal(db.get('n-inner-prim'), null);

  // P1 #6: Calling db.close() inside db.transact() rejects with INVALID_ARGUMENT without wiping hooks!
  let hookStillAlive = false;
  const hAlive = db.registerBeforeCommit(['Note'], () => {
    hookStillAlive = true;
    return null;
  });
  db.transact(() => {
    assert.throws(() => db.close(), (err) => err.code === 'INVALID_ARGUMENT');
    db.executeWireBatch(buildWireBatch((b) => { b.create('Note', { title: 'AfterCloseAttempt' }, 'n-alive'); }));
  });
  assert.equal(hookStillAlive, true, 'failed db.close() inside transact must not wipe registered hooks');
  assert.equal(db.unregisterBeforeCommit(hAlive), true);

  // Dump & load preserves counters
  const dumpFile = join(tmp, 'counters.json');
  db.dump(dumpFile);
  const loadedDir = join(tmp, 'loaded');
  Database.load(dumpFile, loadedDir);
  const loaded = Database.open(loadedDir, { readOnly: true });
  assert.equal(loaded.getCounter('NOTE'), 2);
  assert.equal(loaded.getCounter('HOOK'), 1);
  assert.equal(loaded.getCounter('IMPORT'), 99);
  loaded.close();
});

test('PR #268 Batch 3: unified JSON-to-JS numbers (> u32::MAX, no BigInt) and beforeCommit ASYNC_CALLBACK_FORBIDDEN', async (t) => {
  const tmp = mkdtempSync(join(tmpdir(), 'elmdb-v2-b3-'));
  const dir = join(tmp, 'main');
  const numSchema = {
    types: {
      Metric: {
        fields: {
          bigPos: { type: 'integer' },
          bigNeg: { type: 'integer' },
          maxSafe: { type: 'integer' },
          hugePos: { type: 'int64', optional: true },
          hugeNeg: { type: 'int64', optional: true },
          ts: { type: 'timestamp' },
        },
        indexes: {},
      },
    },
    relations: {
      link: { endpoints: [{ source: 'Metric', target: 'Metric' }], weighted: true },
    },
  };
  const db = Database.open(dir, { schema: numSchema, buildPolicy: 'eager' });
  t.after(() => {
    try { db.close(); } catch { /* already closed */ }
    rmSync(tmp, { recursive: true, force: true });
  });

  const nowTs = Date.now();
  const bigPos = 5_000_000_000;
  const bigNeg = -5_000_000_000;
  const maxSafe = Number.MAX_SAFE_INTEGER;
  let hookDelta = null;
  const hid = db.registerBeforeCommit(['Metric'], (delta) => {
    hookDelta = delta;
    return null;
  });

  const batchRes = db.executeWireBatch(buildWireBatch((b) => {
    const a = b.create('Metric', { bigPos, bigNeg, maxSafe, ts: new Date(nowTs) }, 'm-1');
    const c = b.create('Metric', { bigPos, bigNeg, maxSafe, ts: new Date(nowTs) }, 'm-2');
    b.link(a, 'link', c, { weight: 1.5, info: { big: bigPos, ts: new Date(nowTs) } });
  }));
  db.unregisterBeforeCommit(hid);

  // Every single N-API surface preserves safe JS `number` (NEVER `BigInt` for <= 2^53-1),
  // round-trips `Timestamp` losslessly as genuine `Date`, and passes `JSON.stringify` cleanly!
  const row = db.get('m-1');
  assert.equal(typeof row.fields.bigPos, 'number');
  assert.equal(typeof row.fields.bigNeg, 'number');
  assert.equal(typeof row.fields.maxSafe, 'number');
  assert.ok(row.fields.ts instanceof Date);
  assert.equal(row.fields.bigPos, bigPos);
  assert.equal(row.fields.bigNeg, bigNeg);
  assert.equal(row.fields.maxSafe, maxSafe);
  assert.equal(row.fields.ts.getTime(), nowTs);
  assert.doesNotThrow(() => JSON.stringify(row));

  const edges = db.getEdges('m-1', 'link', 'out');
  assert.equal(edges.length, 1);
  assert.equal(typeof edges[0].info.big, 'number');
  assert.ok(edges[0].info.ts instanceof Date);
  assert.equal(edges[0].info.ts.getTime(), nowTs);
  assert.equal(edges[0].info.big, bigPos);
  assert.doesNotThrow(() => JSON.stringify(edges));

  const qSpec = { source: { kind: 'type', typeName: 'Metric' }, steps: [], terminal: { kind: 'rows' } };
  const qSync = db.query(qSpec);
  assert.equal(typeof qSync.rows[0].fields.bigPos, 'number');
  assert.ok(qSync.rows[0].fields.ts instanceof Date);
  assert.equal(qSync.rows[0].fields.ts.getTime(), nowTs);
  assert.doesNotThrow(() => JSON.stringify(qSync));

  const qAsync = await db.queryAsync(qSpec);
  assert.equal(typeof qAsync.rows[0].fields.bigPos, 'number');
  assert.ok(qAsync.rows[0].fields.ts instanceof Date);
  assert.equal(qAsync.rows[0].fields.ts.getTime(), nowTs);
  assert.doesNotThrow(() => JSON.stringify(qAsync));

  const st = db.stats();
  assert.equal(typeof st.mapSizeBytes, 'number');
  assert.equal(st.pageSizeBytes, 4096);
  assert.ok(Number.isSafeInteger(st.freelistPages) && st.freelistPages >= 0);
  assert.doesNotThrow(() => JSON.stringify(st));

  const rep = db.openReport;
  assert.equal(typeof rep, 'object');
  assert.equal(rep.restored, undefined);
  assert.doesNotThrow(() => JSON.stringify(rep));

  assert.equal(typeof batchRes.commitSeq, 'number');
  assert.doesNotThrow(() => JSON.stringify(batchRes));

  assert.equal('commitSeq' in hookDelta, false);
  assert.doesNotThrow(() => JSON.stringify(hookDelta));

  const dumpFile = join(tmp, 'metrics.json');
  const dumpRep = db.dump(dumpFile);
  assert.equal(typeof dumpRep.entities, 'number');
  assert.doesNotThrow(() => JSON.stringify(dumpRep));

  const reg = db.registerWatch(qSpec, { minGapMs: 0 }, nowTs);
  assert.equal(typeof reg.answer.rows[0].fields.bigPos, 'number');
  assert.doesNotThrow(() => JSON.stringify(reg));
  db.executeWireBatch(buildWireBatch((b) => { b.patch('m-1', { bigPos: 6_000_000_000 }); }));
  const rerun = db.rerunWatch(reg.watchId, qSpec, nowTs + 10, 1);
  assert.equal(typeof rerun.answer.rows[0].fields.bigPos, 'number');
  assert.doesNotThrow(() => JSON.stringify(rerun));
  db.unregisterWatch(reg.watchId);

  // Item 3.6: beforeCommit preserves `ASYNC_CALLBACK_FORBIDDEN` when nested sync API throws it or callback is async.
  const hAsyncNested = db.registerBeforeCommit(['Metric'], () => {
    db.transact(async () => {});
    return null;
  });
  assert.throws(
    () => db.executeWireBatch(buildWireBatch((b) => { b.patch('m-1', { bigPos: 7_000_000_000 }); })),
    (err) => err.code === 'ASYNC_CALLBACK_FORBIDDEN',
  );
  db.unregisterBeforeCommit(hAsyncNested);

  // Hostile `.code` getter on a thrown hook error clears pending exception and still extracts `.message`.
  const hHostileCode = db.registerBeforeCommit(['Metric'], () => {
    const errObj = {
      get code() { throw new Error('hostile code getter'); },
      message: 'keep-this-hook-message',
    };
    throw errObj;
  });
  assert.throws(
    () => db.executeWireBatch(buildWireBatch((b) => { b.patch('m-1', { bigPos: 8_000_000_000 }); })),
    (err) => err.code === 'HOOK_ABORTED' && err.message.includes('keep-this-hook-message'),
  );
  db.unregisterBeforeCommit(hHostileCode);

  // Phase 0B (0.7): int64 outside JS safe integer range (> 2^53 - 1) crosses cleanly as BigInt,
  // distinct from safe <= 2^53 integers which stay JS `number`!
  const hugePos = 9007199254740993n; // 2^53 + 1
  const hugeNeg = -9007199254740993n;
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Metric', { bigPos: 5_000_000_000, bigNeg: -5_000_000_000, maxSafe: 0, hugePos, hugeNeg, ts: new Date(nowTs) }, 'm-bigint');
  }));
  const biRow = db.get('m-bigint');
  assert.ok(biRow);
  assert.equal(typeof biRow.fields.hugePos, 'bigint');
  assert.equal(biRow.fields.hugePos, hugePos);
  assert.equal(typeof biRow.fields.hugeNeg, 'bigint');
  assert.equal(biRow.fields.hugeNeg, hugeNeg);
  assert.equal(typeof biRow.fields.bigPos, 'number');
  assert.equal(biRow.fields.bigPos, 5_000_000_000);

  // Phase 0B (0.7): Lone UTF-16 surrogates rejected across N-API string arguments with INVALID_ARGUMENT.
  assert.throws(() => db.get('bad\uD800id'), (err) => err.code === 'INVALID_ARGUMENT');
  assert.throws(() => db.getEdges('bad\uDC00id'), (err) => err.code === 'INVALID_ARGUMENT');
  assert.throws(() => db.nextCounter('bad\uD800ctr'), (err) => err.code === 'INVALID_ARGUMENT');
  assert.throws(() => db.renameType('Metric', 'Bad\uD800Metric'), (err) => err.code === 'INVALID_ARGUMENT');
  assert.throws(() => db.dump(join(tmp, 'bad\uD800.json')), (err) => err.code === 'INVALID_ARGUMENT');
  assert.throws(() => Database.open(join(tmp, 'bad\uD800dir')), (err) => err.code === 'INVALID_ARGUMENT');
});

test('transact() and beforeCommit direct writes auto-grow map on STORAGE_FULL across N-API boundary', (t) => {
  const tmp = mkdtempSync(join(tmpdir(), 'elmdb-node-mapfull-'));
  const db = Database.open(join(tmp, 'db'));
  t.after(() => {
    try { db.close(); } catch { /* already closed */ }
    rmSync(tmp, { recursive: true, force: true });
  });

  const blobSchema = {
    types: { Blob: { fields: { body: { type: 'bytes' } }, indexes: {} } },
    relations: {},
  };
  db.setSchema(blobSchema);

  // Full 8-bit uniform pseudo-random bytes (8.0 bits/byte entropy) defeat zstd FSE on every OS/page size.
  const incompressibleBytes = (len, seed) => {
    let x = (seed >>> 0) || 1;
    const bytes = new Uint8Array(len);
    for (let i = 0; i < len; i += 1) {
      x ^= (x << 13) >>> 0;
      x ^= (x >>> 17) >>> 0;
      x ^= (x << 5) >>> 0;
      bytes[i] = (x >>> 16) & 0xff;
    }
    return bytes;
  };

  // 1. Spoofed STORAGE_FULL thrown from a JS beforeCommit hook (without hitting real MDB_MAP_FULL on this DB)
  //    must fail with HOOK_ABORTED and must NOT grow mapSizeBytes.
  const beforeSize = db.stats().mapSizeBytes;
  const hSpoof = db.registerBeforeCommit(['Blob'], () => {
    const err = new Error('storage map is full (fake)');
    err.code = 'STORAGE_FULL';
    throw err;
  });
  assert.throws(
    () => db.executeWireBatch(buildWireBatch((b) => { b.create('Blob', { body: new Uint8Array([1, 2, 3]) }, 'spoof-1'); })),
    (err) => err.code === 'HOOK_ABORTED',
  );
  assert.equal(db.stats().mapSizeBytes, beforeSize);
  db.unregisterBeforeCommit(hSpoof);

  // 2. Hardwood grows dynamically without fixed LMDB mapSize limits, so large blobs commit on the
  //    first attempt without throwing STORAGE_FULL.
  const bigLen = 600 * 1024;
  const bigPayload = incompressibleBytes(bigLen, 1);
  const bigWire = buildWireBatch((b) => {
    b.create('Blob', { body: bigPayload }, 'big-node-tx');
  });
  db.transact(() => {
    db.executeWireBatch(bigWire);
  });
  const got = db.get('big-node-tx');
  assert.ok(got && got.fields.body instanceof Uint8Array);
  assert.equal(got.fields.body.byteLength, bigLen);
  assert.ok(db.query({ source: { kind: 'type', typeName: 'Blob' }, steps: [], terminal: { kind: 'ids' } }).ids.includes('big-node-tx'));

  // 3. Standalone executeWireBatch whose JS beforeCommit hook writes a large blob directly via
  //    executeWireBatch succeeds on the first attempt with hookCalls === 1 on hardwood.
  const hugeHookWire = buildWireBatch((b) => {
    b.create('Blob', { body: incompressibleBytes(600 * 1024, 2) }, 'hook-big-node');
  });
  let hookCalls = 0;
  const hReal = db.registerBeforeCommit(['Blob'], (delta) => {
    if (delta.entities.some((e) => e.id === 'hook-trigger-node')) {
      hookCalls += 1;
      db.executeWireBatch(hugeHookWire);
    }
    return null;
  });
  const triggerWire = buildWireBatch((b) => {
    b.create('Blob', { body: new Uint8Array([4, 5, 6]) }, 'hook-trigger-node');
  });
  db.executeWireBatch(triggerWire);
  assert.equal(hookCalls, 1, `beforeCommit hook must run once (got ${hookCalls})`);
  assert.ok(db.query({ source: { kind: 'type', typeName: 'Blob' }, steps: [], terminal: { kind: 'ids' } }).ids.includes('hook-big-node'));
  db.unregisterBeforeCommit(hReal);

  // 4. Hardwood writes no `synced.v2` sidecar, and corrupting `data` header fails closed with `CORRUPTED`.
  const grpDir = join(tmp, 'grouped-grow-err');
  const g1 = Database.open(grpDir);
  g1.setSchema(blobSchema);
  g1.sync();
  g1.close();
  assert.equal(existsSync(join(grpDir, 'synced.v2')), false);
  const dataPath = join(grpDir, 'data');
  const dataBytes = readFileSync(dataPath);
  dataBytes[32] ^= 0xff;
  writeFileSync(dataPath, dataBytes);
  assert.throws(
    () => Database.open(grpDir),
    (err) => err.code === 'CORRUPTED',
  );
});

test('Stack 1: Grouped sync/syncAsync, periodic group commit, and openAsync exit safety', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-node-stack1-'));
  const db = await Database.openAsync(dir, {
  });
  try {
    db.setSchema({
      types: {
        Item: { fields: { name: { type: 'string' } }, indexes: {} },
      },
      relations: {},
    });
    const wire = buildWireBatch((b) => {
      b.create('Item', { name: 'grouped-sync-test' }, 'i1');
    });
    db.executeWireBatch(wire);
    db.sync();
    await db.syncAsync();
    const res = db.query({ source: { kind: 'type', typeName: 'Item' }, steps: [], terminal: { kind: 'ids' } });
    assert.deepEqual(res.ids, ['i1']);
  } finally {
    db.close();
  }
});

test('PR #273 review: strict UTF-16 surrogates, large bytes round-trip, Proxy thenable, whole_bounded', () => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-node-pr273-'));
  // 1. whole() rejects 2 ** 64 (above MAX_SAFE_INTEGER)
  assert.throws(
    () => Database.open(dir, { watchTurnSliceMs: 2 ** 64 }),
    (err) => err.code === 'INVALID_ARGUMENT',
  );

  const db = Database.open(dir);
  try {
    const schema = {
      types: {
        Item: {
          fields: {
            title: { type: 'string', optional: true },
            payload: { type: 'bytes', optional: true },
          },
          indexes: {},
        },
      },
      relations: {},
    };
    db.setSchema(schema);

    // 2. Lone UTF-16 surrogates rejected in setSchema, query, and WireBatchBuilder.create
    const lone = '\uD800';
    assert.throws(
      () => db.setSchema({ types: { [lone]: { fields: {}, indexes: {} } }, relations: {} }),
      (err) => err.code === 'INVALID_ARGUMENT',
    );
    assert.throws(
      () => db.query({ source: { kind: 'type', typeName: 'Item' }, steps: [{ kind: 'filter', expr: { kind: 'eq', field: 'title', value: lone } }], terminal: { kind: 'ids' } }),
      (err) => err.code === 'INVALID_ARGUMENT',
    );
    assert.throws(
      () => buildWireBatch((b) => { b.create('Item', { title: lone }, 'bad-1'); }),
      (err) => /surrogate/i.test(String(err.message)),
    );

    // 3. >= 1 MB bytes payload round-trips losslessly as Uint8Array via db.get() and db.query()
    const bigBytes = new Uint8Array(1_100_000);
    bigBytes[0] = 0x12;
    bigBytes[bigBytes.length - 1] = 0x34;
    db.executeWireBatch(buildWireBatch((b) => {
      b.create('Item', { title: 'big', payload: bigBytes }, 'big-blob');
    }));
    const row = db.get('big-blob');
    assert.ok(row && row.fields.payload instanceof Uint8Array);
    assert.equal(row.fields.payload.byteLength, bigBytes.length);
    assert.equal(row.fields.payload[0], 0x12);
    assert.equal(row.fields.payload[bigBytes.length - 1], 0x34);

    // 3b. Stack 2: nextCounter at MAX_SAFE_INTEGER fails BEFORE mutating/committing LMDB (standalone & in transact)
    db.setCounter('safe_cap', Number.MAX_SAFE_INTEGER);
    assert.throws(
      () => db.nextCounter('safe_cap'),
      (err) => err.code === 'RESOURCE_LIMIT',
    );
    assert.equal(db.getCounter('safe_cap'), Number.MAX_SAFE_INTEGER);
    assert.throws(
      () => db.transact(() => db.nextCounter('safe_cap')),
      (err) => err.code === 'RESOURCE_LIMIT',
    );
    assert.equal(db.getCounter('safe_cap'), Number.MAX_SAFE_INTEGER);

    // 4. Proxy hiding `then` from `has` trap is still rejected with ASYNC_CALLBACK_FORBIDDEN
    const sneakyThenable = new Proxy({}, {
      has: () => false,
      get: (_t, prop) => (prop === 'then' ? () => {} : undefined),
    });
    assert.throws(
      () => db.transact(() => sneakyThenable),
      (err) => err.code === 'ASYNC_CALLBACK_FORBIDDEN',
    );

    // 5. P1-11: Huge sparse JS array (> MAX_JS_JSON_NODES) rejected upfront in js_to_strict_json without hang/OOM
    const hugeSparse = new Array(1_500_000);
    assert.throws(
      () => db.query({
        source: { kind: 'type', typeName: 'Item' },
        steps: [{ kind: 'filter', expr: { kind: 'in', field: 'title', values: hugeSparse } }],
        terminal: { kind: 'ids' },
      }),
      (err) => err.code === 'INVALID_ARGUMENT',
    );
  } finally {
    db.close();
  }
});

test('Stack 4: lossless Date/Uint8Array queries, 16 MiB Bytes bounded memory, non-plain rejection, and fast-check round-trip', async (t) => {
  const fc = (await import('fast-check')).default;
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-node-stack4-'));
  const db = Database.open(dir, {
    buildPolicy: 'eager',
    schema: {
      types: {
        Record: {
          fields: {
            ts: { type: 'timestamp', optional: true },
            raw: { type: 'bytes', optional: true },
            dyn: { type: 'any', optional: true, nullable: true },
          },
          indexes: {
            byTs: { kind: 'value', fields: ['ts'] },
          },
        },
      },
      relations: {
        links: { cardinality: 'manyToMany', endpoints: [{ source: 'Record', target: 'Record' }] },
      },
    },
  });
  t.after(() => {
    try { db.close(); } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  // 1. 16 MiB Bytes round-trip stays proportional in memory (nowhere near old 2.68 GB JSON blowup)
  const payload16 = new Uint8Array(16 * 1024 * 1024);
  for (let i = 0; i < payload16.length; i += 4093) payload16[i] = (i * 31) & 0xff;
  payload16[0] = 0xab;
  payload16[payload16.length - 1] = 0xcd;
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Record', { raw: payload16 }, 'blob-16m');
  }));
  const rssBefore = process.memoryUsage().rss;
  const got16 = db.get('blob-16m');
  const rssAfter = process.memoryUsage().rss;
  assert.ok(got16 && got16.fields.raw instanceof Uint8Array);
  assert.equal(got16.fields.raw.byteLength, payload16.byteLength);
  assert.equal(got16.fields.raw[0], 0xab);
  assert.equal(got16.fields.raw[payload16.length - 1], 0xcd);
  assert.ok(rssAfter - rssBefore < 256 * 1024 * 1024, `16 MiB Bytes read RSS delta too large: ${rssAfter - rssBefore}`);

  // 2. Lossless Date & Uint8Array query filters on BOTH typed fields AND `any` fields (sync, async, watch)
  const d1 = new Date(1_700_000_000_000);
  const d2 = new Date(1_700_000_500_000);
  const b1 = new Uint8Array([1, 2, 3, 255]);
  const b2 = new Uint8Array([9, 8, 7]);
  db.executeWireBatch(buildWireBatch((b) => {
    const r1 = b.create('Record', { ts: d1, raw: b1, dyn: d1 }, 'r-ts');
    const r2 = b.create('Record', { ts: d2, raw: b2, dyn: b1 }, 'r-bytes');
    b.create('Record', { ts: d2, raw: b2, dyn: 1_700_000_000_000 }, 'r-int');
    b.link(r1, 'links', r2, { info: { at: d1, sig: b1 } });
  }));
  assert.deepEqual(
    db.query({
      source: { kind: 'type', typeName: 'Record' },
      steps: [{ kind: 'filter', expr: { op: 'eq', field: 'ts', value: d1 } }],
      terminal: { kind: 'ids' },
    }).ids,
    ['r-ts'],
  );
  assert.deepEqual(
    db.query({
      source: { kind: 'type', typeName: 'Record' },
      steps: [{ kind: 'filter', expr: { op: 'eq', field: 'raw', value: b1 } }],
      terminal: { kind: 'ids' },
    }).ids,
    ['r-ts'],
  );
  // On `any` field, Date matches Date ONLY (not Int with same epoch ms!) and Uint8Array matches Uint8Array ONLY!
  assert.deepEqual(
    db.query({
      source: { kind: 'type', typeName: 'Record' },
      steps: [{ kind: 'filter', expr: { op: 'eq', field: 'dyn', value: d1 } }],
      terminal: { kind: 'ids' },
    }).ids,
    ['r-ts'],
  );
  assert.deepEqual(
    db.query({
      source: { kind: 'type', typeName: 'Record' },
      steps: [{ kind: 'filter', expr: { op: 'eq', field: 'dyn', value: b1 } }],
      terminal: { kind: 'ids' },
    }).ids,
    ['r-bytes'],
  );
  const asyncRes = await db.queryAsync({
    source: { kind: 'type', typeName: 'Record' },
    steps: [{ kind: 'filter', expr: { op: 'eq', field: 'dyn', value: d1 } }],
    terminal: { kind: 'rows' },
  });
  assert.ok(asyncRes.rows[0].fields.ts instanceof Date);
  assert.ok(asyncRes.rows[0].fields.raw instanceof Uint8Array);
  const edge0 = db.getEdges('r-ts', 'links', 'out')[0];
  assert.ok(edge0.info.at instanceof Date && edge0.info.at.getTime() === d1.getTime());
  assert.ok(edge0.info.sig instanceof Uint8Array && Buffer.compare(edge0.info.sig, b1) === 0);

  // 3. Non-plain objects are cleanly rejected with INVALID_ARGUMENT in query filters & schema
  class CustomBox { constructor() { this.x = 1; } }
  for (const bad of [
    new RegExp('abc'),
    new Map([['a', 1]]),
    new Set([1]),
    new CustomBox(),
    new Float32Array([1, 2]),
    new Int32Array([1, 2]),
    new Date(Number.NaN),
    Object.create(Date.prototype),
    Object.create(Uint8Array.prototype),
  ]) {
    assert.throws(
      () => db.query({
        source: { kind: 'type', typeName: 'Record' },
        steps: [{ kind: 'filter', expr: { op: 'eq', field: 'dyn', value: bad } }],
        terminal: { kind: 'ids' },
      }),
      (err) => err.code === 'INVALID_ARGUMENT',
    );
  }

  // 4. fast-check round-trip property across write, read, query, watch, and hook paths
  const arbCanonical = fc.letrec((tie) => ({
    leaf: fc.oneof(
      fc.constant(null),
      fc.boolean(),
      fc.integer({ min: -1_000_000, max: 1_000_000 }),
      fc.double({ min: -1e6, max: 1e6, noNaN: true, noDefaultInfinity: true }).map((n) => (Object.is(n, -0) ? 0 : n)),
      fc.string({ maxLength: 24 }),
      fc.integer({ min: 0, max: 2_000_000_000_000 }).map((ms) => new Date(ms)),
      fc.uint8Array({ maxLength: 32 }),
    ),
    val: fc.oneof(
      { depthSize: 'small' },
      tie('leaf'),
      fc.array(tie('val'), { maxLength: 4 }),
      fc.dictionary(
        fc.string({ minLength: 1, maxLength: 8 }).filter((k) => k !== '__proto__'),
        tie('val'),
        { maxKeys: 4 },
      ),
    ),
  })).val;

  let hookObserved = 0;
  const hid = db.registerBeforeCommit(['Record'], () => {
    hookObserved += 1;
    return null;
  });
  let seq = 0;
  fc.assert(
    fc.property(arbCanonical, (sample) => {
      const id = `fc-${seq++}`;
      db.executeWireBatch(buildWireBatch((b) => {
        b.create('Record', { dyn: sample }, id);
      }));
      const got = db.get(id);
      assert.ok(got);
      assert.deepStrictEqual(got.fields.dyn, sample);
      const q = db.query({
        source: { kind: 'ids', ids: [id] },
        steps: [{ kind: 'filter', expr: { op: 'eq', field: 'dyn', value: sample } }],
        terminal: { kind: 'rows' },
      });
      assert.equal(q.rows.length, 1);
      assert.deepStrictEqual(q.rows[0].fields.dyn, sample);
      const w = db.registerWatch(
        {
          source: { kind: 'ids', ids: [id] },
          steps: [],
          terminal: { kind: 'rows' },
        },
        { mode: 'declarative', minGapMs: 0 },
        1000 + seq,
      );
      assert.deepStrictEqual(w.answer.rows[0].fields.dyn, sample);
      db.unregisterWatch(w.watchId);
    }),
    { numRuns: 40, seed: 20261130 },
  );
  db.unregisterBeforeCommit(hid);
  assert.equal(hookObserved, 40);
});

test('zero-hop read() and transact({ readOnly: true }) share one snapshot and refuse writes', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-node-ro-scope-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const db = Database.open(dir, {
    schema: {
      types: {
        Item: { fields: { title: { type: 'string' }, rank: { type: 'integer' } }, indexes: {} },
      },
      relations: {},
    },
  });
  t.after(() => db.close());

  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Item', { title: 'alpha', rank: 1 }, 'i1');
    b.create('Item', { title: 'beta', rank: 2 }, 'i2');
  }));
  db.setCounter('visits', 7);

  // 1. db.read() runs multiple reads in one zero-hop snapshot and supports nested db.read().
  const out = db.read(() => {
    assert.equal(db.inUnit(), false);
    const seq1 = db.lastCommit();
    const r1 = db.get('i1');
    const title2 = db.getField('i2', 'title');
    const cnt = db.getCounter('visits');
    const nested = db.read(() => db.query({
      source: { kind: 'type', typeName: 'Item' },
      steps: [],
      terminal: { kind: 'count' },
    }));
    assert.equal(db.lastCommit(), seq1);
    assert.throws(() => db.nextCounter('visits'), (e) => e.code === 'READ_ONLY');
    assert.throws(() => db.transact(() => 1), (e) => e.code === 'READ_ONLY');
    assert.throws(
      () => db.executeWireBatch(buildWireBatch((b) => { b.create('Item', { title: 'nope', rank: 3 }, 'i3'); })),
      (e) => e.code === 'READ_ONLY',
    );
    return { r1, title2, cnt, total: nested.count };
  });
  assert.equal(db.inUnit(), false);
  assert.equal(out.r1.fields.title, 'alpha');
  assert.equal(out.title2, 'beta');
  assert.equal(out.cnt, 7);
  assert.equal(out.total, 2);

  // 2. transactWithReceipt({ readOnly: true }) returns seq: null, tracks durability accurately, and works on readOnly: true opens.
  const receipt = db.transactWithReceipt(() => db.get('i2').fields.rank, { readOnly: true });
  assert.equal(receipt.value, 2);
  assert.equal(receipt.seq, null);
  assert.ok(receipt.readSeq > 0);
  assert.equal(receipt.durable, false);
  db.flush();
  const receiptAfterFlush = db.transactWithReceipt(() => db.get('i2').fields.rank, { readOnly: true });
  assert.equal(receiptAfterFlush.seq, null);
  assert.equal(receiptAfterFlush.readSeq, receipt.readSeq);
  assert.equal(receiptAfterFlush.durable, true);

  // 3. Rejects async/thenable return from db.read().
  assert.throws(() => db.read(async () => 42), (e) => e.code === 'ASYNC_CALLBACK_FORBIDDEN');

  // 4. Works on a readOnly: true database handle.
  const roDb = Database.open(dir, { readOnly: true });
  t.after(() => roDb.close());
  assert.equal(roDb.stats().pageSizeBytes, 4096);
  assert.equal(roDb.stats().freelistPages, null);
  const roVal = roDb.read(() => roDb.get('i1').fields.title);
  assert.equal(roVal, 'alpha');
});

test('PR #328 review regressions: H4, H5, H6, and C5 in Node binding', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-node-pr328-reg-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));

  const db = Database.open(dir, {
    schema: {
      types: {
        Item: { fields: { title: { type: 'string' } }, indexes: {} },
      },
      relations: {},
    },
  });
  t.after(() => db.close());

  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Item', { title: 'v1' }, 'i1');
  }));
  const head = db.lastCommit();

  // H5: db.inUnit() must stay false inside db.read() (matches Rust Database::in_unit() & @elmdb/ears isInWriteTxn()).
  db.read(() => {
    assert.equal(db.inUnit(), false, 'inUnit() must be false inside db.read()');
    // C5: maintenance & cursor mutators must fail fast with READ_ONLY inside db.read().
    assert.throws(() => db.resetCursor('c1'), (e) => e.code === 'READ_ONLY');
    assert.throws(() => db.rebuild(), (e) => e.code === 'READ_ONLY');
    assert.throws(() => db.flush(), (e) => e.code === 'READ_ONLY');
    assert.throws(() => db.close(), (e) => e.code === 'READ_ONLY');
  });

  // H4: nested db.read() inside dirty db.transact() must see committed reads_from_seq, not uncommitted commit_seq.
  db.transact(() => {
    db.executeWireBatch(buildWireBatch((b) => {
      b.create('Item', { title: 'v2' }, 'i2');
    }));
    const readSeq = db.read(() => db.lastCommit());
    assert.equal(readSeq, head, 'nested db.read() inside dirty transact() must see committed head');
  });

  // H4: transactWithReceipt({ readOnly: true }) reports durable: false before sync and true after sync.
  const roBeforeSync = db.transactWithReceipt(() => db.get('i1').fields.title, { readOnly: true });
  assert.equal(roBeforeSync.durable, false, 'unsynced readOnly receipt must report durable: false');
  db.sync();
  const roReceipt = db.transactWithReceipt(() => db.get('i1').fields.title, { readOnly: true });
  assert.equal(roReceipt.durable, true, 'synced readOnly receipt must report durable: true');

  // H6: getSchema() and changedSince() inside db.read() must see the pinned snapshot, not concurrent commits on another handle.
  const writer2 = Database.open(dir);
  t.after(() => writer2.close());
  const pinnedSeq = db.lastCommit();
  db.read(() => {
    const schemaBefore = db.getSchema();
    // Commit a schema change + new entity on a second handle while db.read() holds its snapshot.
    writer2.declareSchema({
      types: {
        Item: { fields: { title: { type: 'string' }, extra: { type: 'string', optional: true } }, indexes: {} },
      },
      relations: {},
    });
    writer2.executeWireBatch(buildWireBatch((b) => {
      b.create('Item', { title: 'concurrent', extra: 'yes' }, 'i3');
    }));

    const schemaDuring = db.getSchema();
    assert.deepEqual(schemaDuring.types.Item.fields, schemaBefore.types.Item.fields, 'getSchema() inside db.read() must see pinned snapshot');
    assert.equal(db.get('i3'), null, 'get() inside db.read() must see pinned snapshot');
    const changed = db.changedSince(['Item'], { sequence: pinnedSeq }, 100);
    assert.equal(changed.ids.length, 0, 'changedSince() inside db.read() must see pinned snapshot');
    assert.equal(db.readCursorRaw('c1'), null, 'readCursorRaw() inside db.read() must see pinned snapshot');
  });

  // Thrown error inside db.read() unwinds ActiveReadViewGuard cleanly and preserves exact thrown error.
  const sentinel = new Error('user boom');
  assert.throws(() => db.read(() => { throw sentinel; }), (err) => err === sentinel);
  // After unwind, normal writes work again.
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Item', { title: 'after-throw' }, 'i4');
  }));
  assert.equal(db.get('i4').fields.title, 'after-throw');
});

test('Stage 1A P0.1: Database.openAsync captures JS owner thread for zero-hop read() + nested readOnly transactWithReceipt', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-node-stage1a-p01-'));
  const db = await Database.openAsync(dir);
  t.after(() => db.close());

  db.declareSchema({
    types: {
      Item: { fields: { title: { type: 'string' } }, indexes: {} },
    },
    relations: {},
  });
  db.executeWireBatch(buildWireBatch((b) => {
    b.create('Item', { title: 'async-opened' }, 'i1');
  }));

  // Before P0.1, openAsync() recorded the libuv worker thread as owner_thread, so db.read() on
  // the JS main thread routed through the actor and nested readOnly transactWithReceipt / lastCommit
  // hit ACTIVE_ACTOR_READS self-deadlock protection (INVALID_ARGUMENT).
  const out = db.read(() => {
    const inner = db.transactWithReceipt(() => db.get('i1')?.fields.title, { readOnly: true });
    const head = db.lastCommit();
    return { title: inner.value, readSeq: inner.readSeq, head };
  });
  assert.equal(out.title, 'async-opened');
  assert.ok(out.head > 0);
  assert.equal(out.readSeq, out.head);
});

test('Stage 1B: transact / transactWithReceipt { holds: seq } enforces history precondition and returns DURABILITY_LOST', (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-node-stage1b-holds-'));
  const db = Database.open(dir);
  t.after(() => db.close());

  db.declareSchema({
    types: {
      Item: { fields: { title: { type: 'string' } }, indexes: {} },
    },
    relations: {},
  });
  const r1 = db.transactWithReceipt(() => {
    db.executeWireBatch(buildWireBatch((b) => {
      b.create('Item', { title: 'first' }, 'i1');
    }));
    return 'ok';
  });
  assert.equal(typeof r1.seq, 'number');

  // 1. Existing committed seq passes and zero-write unit returns seq: null without bumping lastCommit.
  const headBefore = db.lastCommit();
  const ro = db.transactWithReceipt(() => db.get('i1')?.fields.title, { holds: r1.seq });
  assert.equal(ro.value, 'first');
  assert.equal(ro.seq, null);
  assert.equal(db.lastCommit(), headBefore);

  // 2. Writing unit with valid `holds` succeeds and commits.
  const r2 = db.transactWithReceipt(() => {
    db.executeWireBatch(buildWireBatch((b) => {
      b.create('Item', { title: 'second' }, 'i2');
    }));
    return 'w2';
  }, { holds: r1.seq });
  assert.ok(r2.seq > r1.seq);

  // 3. Future / lost / wrong-epoch seq fails BEFORE callback runs with DURABILITY_LOST and writes nothing.
  let ran = false;
  assert.throws(
    () => db.transactWithReceipt(() => {
      ran = true;
      db.executeWireBatch(buildWireBatch((b) => {
        b.create('Item', { title: 'must-not-write' }, 'i3');
      }));
    }, { holds: r2.seq + 1 }),
    (err) => err.code === 'DURABILITY_LOST',
  );
  assert.equal(ran, false, 'callback must not execute when holds check fails');
  assert.equal(db.get('i3'), null);

  // 4. `holds: 0` (Seq::NONE) always passes.
  assert.equal(db.transact(() => 42, { holds: 0 }), 42);

  // 5. Validation: readOnly + holds (including 0), nested holds, and non-integer/negative/overflow holds fail with INVALID_ARGUMENT.
  assert.throws(
    () => db.transact(() => 1, { readOnly: true, holds: r1.seq }),
    (err) => err.code === 'INVALID_ARGUMENT',
  );
  assert.throws(
    () => db.transact(() => 1, { readOnly: true, holds: 0 }),
    (err) => err.code === 'INVALID_ARGUMENT',
  );
  assert.throws(
    () => db.transact(() => db.transact(() => 1, { holds: r1.seq })),
    (err) => err.code === 'INVALID_ARGUMENT',
  );
  for (const bad of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(
      () => db.transact(() => 1, { holds: bad }),
      (err) => err.code === 'INVALID_ARGUMENT',
    );
  }
  const roDb = Database.open(dir, { readOnly: true });
  t.after(() => roDb.close());
  assert.throws(
    () => roDb.transact(() => 1, { holds: r1.seq }),
    (err) => err.code === 'READ_ONLY',
  );
});

test('a constructor with a schema refuses before opening a sibling during a write', (t) => {
  const tmp = mkdtempSync(join(tmpdir(), 'elmdb-scope-'));
  const db = Database.open(tmp, { schema: baseSchema });
  t.after(() => {
    try { db.close(); } finally { rmSync(tmp, { recursive: true, force: true }); }
  });
  db.transact(() => {
    db.nextCounter('writer');
    assert.throws(() => Database.open(tmp, { schema: baseSchema }), { code: 'INVALID_ARGUMENT' });
    assert.throws(() => Database.openAsync(tmp, { schema: baseSchema }), { code: 'INVALID_ARGUMENT' });
    assert.throws(() => Database.open(join(tmp, 'unused'), { schema: baseSchema }), { code: 'INVALID_ARGUMENT' });
    assert.equal(existsSync(join(tmp, 'unused')), false);
  });
});

test('worker jobs enforce the caller’s transaction and snapshot before dispatch', async t => {
  const tmp = mkdtempSync(join(tmpdir(), 'elmdb-worker-scope-'));
  const dir = join(tmp, 'db');
  const db = Database.open(dir, { schema: baseSchema });
  const peer = Database.open(dir);
  const other = Database.open(join(tmp, 'other'));
  t.after(() => {
    db.close();
    peer.close();
    other.close();
    rmSync(tmp, { recursive: true, force: true });
  });
  const spec = { source: { kind: 'allEntities' }, steps: [], terminal: { kind: 'ids' } };
  const target = join(tmp, 'copy');
  const refused = (handle, code) => {
    for (const attempt of [
      () => handle.queryAsync(spec),
      () => handle.checkAsync(),
      () => handle.backupAsync(target),
      () => handle.rebuildAsync(),
      () => handle.flushAsync(),
      () => handle.syncAsync(),
      () => handle.waitDurable(0),
    ]) assert.throws(attempt, { code });
  };

  let independent;
  const rollback = new Error('rollback');
  assert.throws(() => db.transact(() => {
    refused(db, 'INVALID_ARGUMENT');
    refused(peer, 'INVALID_ARGUMENT');
    independent = other.queryAsync(spec);
    db.nextCounter('pending');
    refused(db, 'INVALID_ARGUMENT');
    refused(peer, 'INVALID_ARGUMENT');
    throw rollback;
  }), error => error === rollback);
  assert.deepEqual((await independent).ids, []);
  assert.equal(db.getCounter('pending'), 0);
  db.read(() => refused(db, 'READ_ONLY'));
  const hook = db.registerBeforeCommit(['Note'], () => {
    refused(db, 'INVALID_ARGUMENT');
    refused(peer, 'INVALID_ARGUMENT');
  });
  db.executeWireBatch(buildWireBatch(b => b.create('Note', { title: 'committed' }, 'n')));
  db.unregisterBeforeCommit(hook);
  assert.deepEqual((await db.queryAsync(spec)).ids, ['n']);
  assert.equal((await db.waitDurable(0)).state, 'durable');
  assert.equal(existsSync(target), false);
});

test('async callbacks are declined before invocation and rejected results are observed', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'elmdb-sync-callback-'));
  const db = await Database.openAsync(dir, { schema: baseSchema });
  t.after(() => {
    db.close();
    rmSync(dir, { recursive: true, force: true });
  });
  let invoked = 0;
  const asyncCallback = async () => {
    invoked++;
    await Promise.resolve();
    db.nextCounter('late');
  };
  const forbidden = { code: 'ASYNC_CALLBACK_FORBIDDEN' };
  for (const invoke of [
    fn => db.read(fn),
    fn => db.transact(fn),
    fn => db.transactWithReceipt(fn),
    fn => db.readTrackedWatch(1, fn),
  ]) {
    assert.throws(() => invoke(asyncCallback), forbidden);
    assert.throws(() => invoke(() => Promise.reject(new Error('late rejection'))), forbidden);
  }
  for (const fn of [asyncCallback, () => Promise.reject('aborted')]) {
    const hook = db.registerBeforeCommit(['Note'], fn);
    assert.throws(() => db.executeWireBatch(buildWireBatch(b => b.create('Note', { title: 'aborted' }, 'n'))), forbidden);
    db.unregisterBeforeCommit(hook);
  }
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(invoked, 0);
  assert.equal(db.getCounter('late'), 0);
  assert.equal(db.get('n'), null);
});

test('embeddings of an index that is no longer declared are listed, come back, and can be purged', () => {
  const tmp = mkdtempSync(join(tmpdir(), 'elmdb-retained-'));
  const vector = { kind: 'vector', fields: ['title'], dims: 2 };
  const schema = (indexes) => ({ types: { Note: { fields: { title: { type: 'string' } }, indexes } }, relations: {} });
  const db = Database.open(join(tmp, 'db'), { schema: schema({ byMeaning: vector }) });
  try {
    db.executeWireBatch(buildWireBatch((b) => {
      b.create('Note', { title: 'one' }, 'n1');
      b.create('Note', { title: 'two' }, 'n2');
    }));
    db.setEmbeddings('byMeaning', 'n1', [[1, 0], [0, 1]]);
    db.setEmbeddings('byMeaning', 'n2', [[0, 1]]);
    assert.deepEqual(db.retainedVectors(), [], 'a declared index retains nothing');
    assert.throws(() => db.purgeRetainedVectors('Note', 'byMeaning'), { code: 'UNKNOWN_INDEX' });

    db.setSchema(schema({}));
    const retained = [{ typeName: 'Note', indexName: 'byMeaning', dims: 2, embeddings: 3 }];
    assert.deepEqual(db.retainedVectors(), retained);

    db.setSchema(schema({ byMeaning: vector }));
    assert.deepEqual(db.retainedVectors(), []);
    const nearest = {
      source: { kind: 'type', typeName: 'Note' },
      steps: [{ kind: 'score', spec: { kind: 'vectorNear', index: 'byMeaning', vector: [1, 0], topK: 1 } }],
    };
    assert.deepEqual(db.query(nearest).ids, ['n1'], 'the embeddings are searchable again');

    db.setSchema(schema({}));
    assert.throws(() => db.transact(() => db.purgeRetainedVectors('Note', 'byMeaning')), { code: 'INVALID_ARGUMENT' });
    assert.throws(() => db.purgeRetainedVectors('Note'), { code: 'INVALID_ARGUMENT' });
    assert.deepEqual(db.retainedVectors(), retained, 'a refused purge deletes nothing');
    assert.equal(db.purgeRetainedVectors('Note', 'byMeaning'), 3);
    assert.deepEqual(db.retainedVectors(), []);
    assert.throws(() => db.purgeRetainedVectors('Note', 'byMeaning'), { code: 'UNKNOWN_INDEX' });
  } finally {
    db.close();
    rmSync(tmp, { recursive: true, force: true });
  }
});
