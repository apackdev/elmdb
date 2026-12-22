// Head-to-head workload on elmdb v2 and SQLite (Node's built-in `node:sqlite`, FTS5 and WAL):
// `node crates/elmdb-node/bench/against-sqlite.mjs [--json] [--notes N] [--dir PATH] [--require-text]`
// after `npm run build:binding`. Neither engine syncs. Both engines must produce identical answers
// for every shared read before timing is accepted.
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, rmSync, statSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createRequire } from 'node:module';
import { tmpdir, cpus, totalmem, loadavg, platform, arch } from 'node:os';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';

const require = createRequire(import.meta.url);
const { Database } = require('../index.js');
const { WireBatchBuilder } = require('../client.js');
const { DatabaseSync } = require('node:sqlite');

const USAGE = 'usage: against-sqlite.mjs [--json] [--notes N] [--dir PATH] [--require-text]';
const args = process.argv.slice(2);
let json = false;
let NOTES = 100_000;
let parent = tmpdir();
let requireText = false;
while (args.length) {
  const arg = args.shift();
  if (arg === '--json') json = true;
  else if (arg === '--notes') NOTES = Number(args.shift());
  else if (arg === '--dir') parent = args.shift();
  else if (arg === '--require-text') requireText = true;
  else assert.fail(USAGE);
}
assert.ok(Number.isSafeInteger(NOTES) && NOTES >= 2000, 'notes must be a whole number, 2000 or more');
assert.ok(NOTES % 7919 !== 0, 'notes must be no multiple of 7919');
assert.ok(parent, USAGE);

const WORDS = ['alpha', 'bravo', 'charlie', 'delta', 'echo', 'foxtrot', 'golf', 'hotel', 'india', 'juliet', 'kilo', 'lima'];
const UNIT = 5000;
const COMMITS = 41;
const id = (i) => `Note-${String(i).padStart(7, '0')}`;
const numberOf = (i) => (i * 7919) % NOTES;
const nameOf = (i) => `${WORDS[i % 12]} ${WORDS[(i * 7) % 12]} ${i}`;
const note = (i) => ({
  id: id(i),
  title: `the ${WORDS[i % 12]} ${WORDS[(i * 7) % 12]} note number ${i}`,
  name: nameOf(i),
  n: numberOf(i),
  status: i % 2 ? 'open' : 'done',
});

const numbered = Uint32Array.from({ length: NOTES }, (_, i) => i).sort((a, b) => numberOf(a) - numberOf(b) || a - b);
const NEAR_END_BY_NUMBER_IDX = numbered[NOTES - 200];
const NEAR_END_BY_NUMBER = id(NEAR_END_BY_NUMBER_IDX);
const lastNamed = Array.from({ length: Math.ceil((NOTES - 11) / 12) }, (_, k) => 11 + 12 * k)
  .sort((a, b) => (String(a) < String(b) ? -1 : 1));
const NEAR_END_BY_NAME = lastNamed[Math.max(0, lastNamed.length - 200)];
const CHANGED = Math.min(1000, Math.floor(NOTES / 20));
const changedIn = (unit) => Array.from({ length: CHANGED }, (_, k) => ((unit * CHANGED + k) * 7919) % NOTES);
const otherNameOf = (i) => `${WORDS[(i + 5) % 12]} ${nameOf(i)}`;
const digest = (ids) => `${ids.length} ${createHash('sha256').update(ids.join(' ')).digest('hex')}`;

const RANKED = Array.from({ length: 10 }, (_, k) => ({
  id: `Note-r${k}`,
  title: [...Array(k + 1).fill('quokka'), ...Array(9 - k).fill('wombat')].join(' '),
  name: `ranked ${k}`,
  n: NOTES + k,
  status: 'open',
}));
const RANKED_BEST = RANKED.map((one) => one.id).reverse();

const RANKED_PAGE = { cursor: RANKED_BEST[2], before: 3 };
const EVERY_PAGE = { cursor: id(NOTES - 200), before: COMMITS + NOTES - 199 };

const ms = (from) => Number(process.hrtime.bigint() - from) / 1e6;
const median = (samples) => [...samples].sort((a, b) => a - b)[Math.floor(samples.length / 2)];
const round = (value, places = 3) => Number(value.toFixed(places));
const seconds = (work) => {
  const from = process.hrtime.bigint();
  work();
  return round(ms(from) / 1000, 2);
};
function timed(runs, work) {
  const samples = [];
  let answer;
  for (let i = 0; i < runs; i++) {
    const from = process.hrtime.bigint();
    answer = work();
    samples.push(ms(from));
  }
  return { ms: round(median(samples)), answer };
}
const progress = (text) => process.stderr.write(`${text}\n`);

const root = mkdtempSync(join(parent, 'elmdb-against-sqlite-'));

function elmdb() {
  const dir = join(root, 'elmdb');
  const schema = {
    types: {
      Note: {
        fields: {
          title: { type: 'string' },
          name: { type: 'string' },
          n: { type: 'number' },
          status: { type: 'enum', values: ['open', 'done'] },
        },
        indexes: {
          status: { kind: 'value', fields: ['status'] },
          name: { kind: 'value', fields: ['name'] },
          n: { kind: 'value', fields: ['n'] },
          text: { kind: 'text', fields: [['title', 100]] },
        },
      },
    },
    relations: {},
  };
  const db = Database.open(dir, {
    schema,
    buildPolicy: 'eager',
  });

  const query = (steps, terminal, explain = false) => db.query({
    source: { kind: 'type', typeName: 'Note' },
    steps,
    terminal,
    explain,
  });

  const bm25 = (text, opts = {}) => ({
    kind: 'score',
    spec: { kind: 'bm25f', index: 'text', query: text, ...opts },
  });

  const scoreCache = new Map();
  const cursorScore = (text, cursorId) => {
    const key = `${text}::${cursorId}`;
    if (!scoreCache.has(key)) {
      const hits = query([bm25(text)], { kind: 'hits' }).hits;
      const found = hits.find((h) => h.id === cursorId);
      assert.ok(found, `cursor ${cursorId} not found in search '${text}'`);
      scoreCache.set(key, found.score);
    }
    return scoreCache.get(key);
  };

  const LOWEST = [{ kind: 'orderSlice', by: 'field', field: 'n', dir: 'asc', limit: 10 }];
  const HIGHEST = [{ kind: 'orderSlice', by: 'field', field: 'n', dir: 'desc', limit: 10 }];
  const OPEN_LOWEST = [{ kind: 'filter', expr: { op: 'eq', field: 'status', value: 'open' } }, ...LOWEST];
  const atLeast = (least) => [{
    kind: 'filter',
    expr: { op: 'range', field: 'n', low: [least, true], high: [NOTES, false] },
  }];
  const pageAfter = (cursor) => [{ kind: 'orderSlice', by: 'id', dir: 'asc', afterId: cursor, limit: 50 }];
  const pageByNumberAfter = (cursor, val) => [{
    kind: 'orderSlice', by: 'field', field: 'n', dir: 'asc', afterId: cursor, afterValue: val, limit: 50,
  }];
  const BY_NUMBER = [{ kind: 'orderSlice', by: 'field', field: 'n', dir: 'asc' }];
  const BY_NAME = [{ kind: 'orderSlice', by: 'field', field: 'name', dir: 'asc' }];
  const FIRST_BY_NAME = [{ kind: 'orderSlice', by: 'field', field: 'name', dir: 'asc', limit: 10 }];
  const pageByNameAfter = (cursor, val) => [{
    kind: 'orderSlice', by: 'field', field: 'name', dir: 'asc', afterId: cursor, afterValue: val, limit: 50,
  }];
  const namesFrom = (least) => [{
    kind: 'filter',
    expr: { op: 'range', field: 'name', low: [least, true], high: ['m', false] },
  }];

  return {
    text: true,
    load: (notes) => {
      const batch = new WireBatchBuilder();
      for (const { id: extId, ...fields } of notes) batch.create('Note', fields, extId);
      db.executeWireBatch(batch.encode());
    },
    create: ({ id: extId, ...fields }) => {
      const batch = new WireBatchBuilder();
      batch.create('Note', fields, extId);
      db.executeWireBatch(batch.encode());
    },
    settle: () => {
      while (db.driveBackgroundWork(10_000)) {}
    },
    best: (text, prefix = false) =>
      query([bm25(text, { prefix, topK: 10 }), { kind: 'orderSlice', by: 'score', dir: 'desc', limit: 10 }], { kind: 'ids' }).ids,
    count: (text) => query([bm25(text)], { kind: 'count' }).count,
    bestAfter: (text, page) => {
      const afterScore = cursorScore(text, page.cursor);
      return query([
        bm25(text),
        { kind: 'orderSlice', by: 'score', dir: 'desc', afterId: page.cursor, afterScore, limit: 10 },
      ], { kind: 'ids' }).ids;
    },
    any: (text) => query([bm25(text)], { kind: 'exists' }).exists,
    lowest: () => query(LOWEST, { kind: 'rows', fields: ['n'] }).rows.map((row) => row.fields.n),
    highest: () => query(HIGHEST, { kind: 'rows', fields: ['n'] }).rows.map((row) => row.fields.n),
    openLowest: () => query(OPEN_LOWEST, { kind: 'rows', fields: ['n'] }).rows.map((row) => row.fields.n),
    atLeast: (least) => query(atLeast(least), { kind: 'count' }).count,
    pageAfter: (cursor) => query(pageAfter(cursor), { kind: 'ids' }).ids,
    pageByNumberAfter: (cursor) => query(pageByNumberAfter(cursor, numberOf(NEAR_END_BY_NUMBER_IDX)), { kind: 'ids' }).ids,
    firstByName: () => query(FIRST_BY_NAME, { kind: 'rows', fields: ['name'] }).rows.map((row) => row.fields.name),
    pageByNameAfter: (cursor) => query(pageByNameAfter(cursor, nameOf(NEAR_END_BY_NAME)), { kind: 'ids' }).ids,
    namesFrom: (least) => query(namesFrom(least), { kind: 'count' }).count,
    allByName: () => query(BY_NAME, { kind: 'ids' }).ids,
    allByNumber: () => query(BY_NUMBER, { kind: 'ids' }).ids,
    rename: (notes) => {
      const batch = new WireBatchBuilder();
      for (const i of notes) batch.patch(id(i), { name: otherNameOf(i) });
      db.executeWireBatch(batch.encode());
    },
    restatus: (notes) => {
      const batch = new WireBatchBuilder();
      for (const i of notes) batch.patch(id(i), { status: i % 2 ? 'done' : 'open' });
      db.executeWireBatch(batch.encode());
    },
    check: () => {
      const report = db.check();
      assert.equal(report.clean, true, `elmdb: check() found mismatches: ${JSON.stringify(report.mismatches)}`);
    },
    rebuild: () => db.rebuild(),
    bytes: () => readdirSync(dir).reduce((sum, name) => sum + statSync(join(dir, name)).size, 0),
    compacted: () => {
      const target = join(root, 'elmdb-compacted');
      db.backup(target);
      return readdirSync(target).reduce((sum, name) => sum + statSync(join(target, name)).size, 0);
    },
    close: () => db.close(),
  };
}

function sqlite() {
  const file = join(root, 'sqlite.db');
  const db = new DatabaseSync(file);
  db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=OFF;');
  db.exec(`
    CREATE TABLE notes(id TEXT PRIMARY KEY, title TEXT NOT NULL, name TEXT NOT NULL, n REAL NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('open','done')));
    CREATE INDEX notes_status ON notes(status);
    CREATE INDEX notes_name ON notes(name);
    CREATE INDEX notes_n ON notes(n);`);
  let text = true;
  try {
    db.exec(`
      CREATE VIRTUAL TABLE notes_fts USING fts5(title, content='notes', content_rowid='rowid');
      CREATE TRIGGER notes_ai AFTER INSERT ON notes BEGIN
        INSERT INTO notes_fts(rowid, title) VALUES (new.rowid, new.title);
      END;`);
  } catch (error) {
    if (!/fts5/i.test(String(error?.message))) throw error;
    text = false;
  }
  const insert = db.prepare('INSERT INTO notes(id, title, name, n, status) VALUES (?, ?, ?, ?, ?)');
  const create = (one) => insert.run(one.id, one.title, one.name, one.n, one.status);
  const best = text && db.prepare('SELECT n.id FROM notes_fts f JOIN notes n ON n.rowid = f.rowid WHERE notes_fts MATCH ? ORDER BY f.rank LIMIT 10');
  const count = text && db.prepare('SELECT count(*) AS n FROM notes_fts WHERE notes_fts MATCH ?');
  const bestAfter = text && db.prepare('SELECT n.id FROM notes_fts f JOIN notes n ON n.rowid = f.rowid WHERE notes_fts MATCH ? ORDER BY f.rank LIMIT 10 OFFSET ?');
  const keyOf = text && db.prepare('SELECT f.rank AS rank, f.rowid AS at FROM notes_fts f JOIN notes n ON n.rowid = f.rowid WHERE notes_fts MATCH ? AND n.id = ?');
  const bestPast = text && db.prepare('SELECT n.id FROM notes_fts f JOIN notes n ON n.rowid = f.rowid WHERE notes_fts MATCH ? AND (f.rank > ? OR (f.rank = ? AND f.rowid > ?)) ORDER BY f.rank, f.rowid LIMIT 10');
  const keys = new Map();
  const any = text && db.prepare('SELECT EXISTS (SELECT 1 FROM notes_fts WHERE notes_fts MATCH ?) AS found');
  const lowest = db.prepare('SELECT n FROM notes ORDER BY n LIMIT 10');
  const highest = db.prepare('SELECT n FROM notes ORDER BY n DESC LIMIT 10');
  const openLowest = db.prepare("SELECT n FROM notes WHERE status = 'open' ORDER BY n LIMIT 10");
  const atLeast = db.prepare('SELECT count(*) AS n FROM notes WHERE n >= ? AND n < ?');
  const pageAfter = db.prepare('SELECT id FROM notes WHERE rowid > (SELECT rowid FROM notes WHERE id = ?) ORDER BY rowid LIMIT 50');
  const pageByNumberAfter = db.prepare(
    'SELECT id FROM notes WHERE (n, rowid) > (SELECT n, rowid FROM notes WHERE id = ?) ORDER BY n, rowid LIMIT 50',
  );
  const firstByName = db.prepare('SELECT name FROM notes ORDER BY name LIMIT 10');
  const pageByNameAfter = db.prepare(
    'SELECT id FROM notes WHERE (name, rowid) > (SELECT name, rowid FROM notes WHERE id = ?) ORDER BY name, rowid LIMIT 50',
  );
  const namesFrom = db.prepare('SELECT count(*) AS n FROM notes WHERE name >= ? AND name < ?');
  const allByName = db.prepare('SELECT id FROM notes ORDER BY name, rowid');
  const allByNumber = db.prepare('SELECT id FROM notes ORDER BY n, rowid');
  const rename = db.prepare('UPDATE notes SET name = ? WHERE id = ?');
  const restatus = db.prepare('UPDATE notes SET status = ? WHERE id = ?');
  const unit = (work) => {
    db.exec('BEGIN');
    work();
    db.exec('COMMIT');
  };
  return {
    version: db.prepare('SELECT sqlite_version() AS v').get().v,
    text,
    load: (notes) => unit(() => notes.forEach(create)),
    create,
    settle: () => {},
    best: (q) => best.all(q).map((row) => row.id),
    count: (q) => count.get(q).n,
    bestAfter: (q, page) => bestAfter.all(q, page.before).map((row) => row.id),
    bestPast: (q, page) => {
      const k = `${q} ${page.cursor}`;
      if (!keys.has(k)) keys.set(k, keyOf.get(q, page.cursor));
      const key = keys.get(k);
      return bestPast.all(q, key.rank, key.rank, key.at).map((row) => row.id);
    },
    any: (q) => any.get(q).found === 1,
    lowest: () => lowest.all().map((row) => row.n),
    highest: () => highest.all().map((row) => row.n),
    openLowest: () => openLowest.all().map((row) => row.n),
    atLeast: (least) => atLeast.get(least, NOTES).n,
    pageAfter: (cursor) => pageAfter.all(cursor).map((row) => row.id),
    pageByNumberAfter: (cursor) => pageByNumberAfter.all(cursor).map((row) => row.id),
    firstByName: () => firstByName.all().map((row) => row.name),
    pageByNameAfter: (cursor) => pageByNameAfter.all(cursor).map((row) => row.id),
    namesFrom: (least) => namesFrom.get(least, 'm').n,
    allByName: () => allByName.all().map((row) => row.id),
    allByNumber: () => allByNumber.all().map((row) => row.id),
    rename: (notes) => unit(() => notes.forEach((i) => rename.run(otherNameOf(i), id(i)))),
    restatus: (notes) => unit(() => notes.forEach((i) => restatus.run(i % 2 ? 'done' : 'open', id(i)))),
    check: () => assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok', 'sqlite: integrity_check'),
    rebuild: () => db.exec(`${text ? "INSERT INTO notes_fts(notes_fts) VALUES ('rebuild');" : ''} REINDEX;`),
    bytes: () => {
      db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
      return statSync(file).size;
    },
    compacted: () => {
      const target = join(root, 'sqlite-compacted.db');
      const escaped = target.replace(/'/g, "''");
      db.exec(`VACUUM INTO '${escaped}'`);
      return statSync(target).size;
    },
    close: () => db.close(),
  };
}

function measure(name, engine) {
  const out = { commits: [] };
  let made = 0;
  let extra = 0;
  let scatter = 0;
  const rare = (count) => Array.from({ length: count }, () => String((scatter++ * 66667 + 13) % made)).join(' ');
  const commits = () => {
    const shapes = {
      small: () => 'the alpha note',
      message: () => `the note number ${WORDS.join(' ')} ${rare(15)}`,
    };
    const reading = { notes: made };
    for (const [shape, title] of Object.entries(shapes)) {
      const samples = [];
      const cpu = process.cpuUsage();
      for (let i = 0; i < COMMITS; i++) {
        const one = { id: `Note-x${extra}`, title: title(), name: `zulu ${extra}`, n: -1 - extra, status: 'open' };
        extra++;
        const from = process.hrtime.bigint();
        engine.create(one);
        samples.push(ms(from));
      }
      const used = process.cpuUsage(cpu);
      reading[`${shape}Ms`] = round(median(samples));
      reading[`${shape}CpuMicros`] = round((used.user + used.system) / COMMITS, 1);
    }
    out.commits.push(reading);
  };
  const loadTo = (count) => {
    let took = 0;
    while (made < count) {
      const notes = Array.from({ length: Math.min(UNIT, count - made) }, (_, i) => note(made + i));
      const from = process.hrtime.bigint();
      engine.load(notes);
      took += ms(from);
      made += notes.length;
    }
    return took;
  };
  let load = loadTo(Math.floor(NOTES / 20));
  commits();
  load += loadTo(NOTES);
  engine.load(RANKED);
  extra += RANKED.length;
  engine.settle();
  out.loadSeconds = round(load / 1000, 2);
  progress(`${name}: ${NOTES} notes loaded in ${out.loadSeconds} s`);
  out.bytesPerNote = Math.round(engine.bytes() / (NOTES + extra));

  const answers = {
    lowest: engine.lowest(),
    highest: engine.highest(),
    openLowest: engine.openLowest(),
    atLeast: engine.atLeast(NOTES - 500),
    page: engine.pageAfter(id(NOTES - 200)),
    pageByNumber: engine.pageByNumberAfter(NEAR_END_BY_NUMBER),
    firstByName: engine.firstByName(),
    pageByName: engine.pageByNameAfter(id(NEAR_END_BY_NAME)),
    namesFrom: engine.namesFrom(nameOf(NEAR_END_BY_NAME)),
    allByName: digest(engine.allByName()),
    allByNumber: digest(engine.allByNumber()),
  };
  if (engine.text) {
    Object.assign(answers, {
      everyCount: engine.count('the'),
      twelfthCount: engine.count('alpha'),
      twelfthBest: engine.best('alpha').length,
      ranked: engine.best('quokka'),
      rankedPage: engine.bestAfter('quokka', RANKED_PAGE),
      everyPage: engine.bestAfter('the', EVERY_PAGE).length,
      everyAny: engine.any('the'),
      noneAny: engine.any('zyzzyva'),
    });
    out.searches = {
      everyBestTenMs: timed(5, () => engine.best('the')).ms,
      everyCountMs: timed(5, () => engine.count('the')).ms,
      everyPageNearEndMs: timed(5, () => engine.bestAfter('the', EVERY_PAGE)).ms,
      everyAnyMs: timed(5, () => engine.any('the')).ms,
      twelfthBestTenMs: timed(5, () => engine.best('alpha')).ms,
      twelfthCountMs: timed(5, () => engine.count('alpha')).ms,
    };
    if (name === 'elmdb') {
      out.searches.prefixMs = timed(5, () => engine.best('foxtro', true)).ms;
      out.searches.prefixFound = engine.best('foxtro', true).length;
    }
    if (engine.bestPast) {
      assert.deepEqual(engine.bestPast('quokka', RANKED_PAGE), answers.rankedPage, `${name} cut a page past a rank elsewhere than past its offset`);
      assert.equal(engine.bestPast('the', EVERY_PAGE).length, answers.everyPage, `${name} read another page past a rank than past its offset`);
      out.searches.everyPageNearEndPastRankMs = timed(5, () => engine.bestPast('the', EVERY_PAGE)).ms;
    }
  }
  out.reads = {
    lowestTenMs: timed(5, () => engine.lowest()).ms,
    highestTenMs: timed(5, () => engine.highest()).ms,
    openLowestTenMs: timed(5, () => engine.openLowest()).ms,
    last500Ms: timed(5, () => engine.atLeast(NOTES - 500)).ms,
    pageNearEndMs: timed(5, () => engine.pageAfter(id(NOTES - 200))).ms,
    pageByNumberNearEndMs: timed(5, () => engine.pageByNumberAfter(NEAR_END_BY_NUMBER)).ms,
    firstTenByNameMs: timed(5, () => engine.firstByName()).ms,
    pageByNameNearEndMs: timed(5, () => engine.pageByNameAfter(id(NEAR_END_BY_NAME))).ms,
    lastNamesMs: timed(5, () => engine.namesFrom(nameOf(NEAR_END_BY_NAME))).ms,
    allByNameMs: timed(3, () => engine.allByName()).ms,
    allByNumberMs: timed(3, () => engine.allByNumber()).ms,
  };
  progress(`${name}: read`);
  commits();
  out.units = { notes: CHANGED };
  const changes = {
    rename: (unit) => engine.rename(changedIn(unit)),
    restatus: (unit) => engine.restatus(changedIn(5 + unit)),
  };
  for (const [change, work] of Object.entries(changes)) {
    const samples = [];
    const cpu = process.cpuUsage();
    for (let unit = 0; unit < 5; unit++) {
      const from = process.hrtime.bigint();
      work(unit);
      samples.push(ms(from));
    }
    const used = process.cpuUsage(cpu);
    out.units[`${change}Ms`] = round(median(samples));
    out.units[`${change}CpuMicros`] = round((used.user + used.system) / 5, 1);
  }
  out.checkSeconds = seconds(engine.check);
  out.rebuildSeconds = seconds(() => {
    engine.rebuild();
    engine.settle();
  });
  out.bytesPerNoteCompacted = Math.round(engine.compacted() / (NOTES + extra));
  progress(`${name}: checked, rebuilt and compacted`);
  return { out, answers };
}

function measureAndClose(name, engine) {
  try {
    return measure(name, engine);
  } finally {
    try { engine.close(); } catch { /* best-effort cleanup */ }
  }
}

const git = (...words) => execFileSync('git', words, { cwd: fileURLToPath(new URL('../../../', import.meta.url)), encoding: 'utf8' }).trim();
const report = {
  benchmark: 'against-sqlite',
  fixtureVersion: 4,
  notes: NOTES,
  source: { commit: git('rev-parse', 'HEAD'), dirty: Boolean(git('status', '--porcelain', '--untracked-files=normal')) },
  host: {
    cpu: cpus()[0]?.model ?? arch(),
    cores: cpus().length,
    memoryBytes: totalmem(),
    platform: `${platform()}-${arch()}`,
    node: process.version,
    loadBefore: round(loadavg()[0], 1),
  },
};
let lite;
try {
  lite = sqlite();
  report.host.sqlite = lite.version;
  report.host.sqliteText = lite.text;
  assert.ok(lite.text || !requireText, 'this Node\'s SQLite has no FTS5, and --require-text was given');
  const ours = measureAndClose('elmdb', elmdb());
  const theirs = measureAndClose('sqlite', lite);
  lite = undefined;
  for (const [read, answer] of Object.entries(theirs.answers)) {
    assert.deepEqual(ours.answers[read], answer, `elmdb and SQLite answered ${read} differently`);
  }
  assert.deepEqual(ours.answers.ranked, RANKED_BEST, 'elmdb ranked the notes holding a word most often out of order');
  assert.deepEqual(ours.answers.rankedPage, RANKED_BEST.slice(3), 'elmdb cut a page of the ranked notes elsewhere than past its cursor');
  assert.deepEqual([ours.answers.everyPage, ours.answers.everyAny, ours.answers.noneAny], [10, true, false]);
  assert.equal(ours.out.searches.prefixFound, 10, 'elmdb found fewer than ten notes for prefix search');
  report.elmdb = ours.out;
  report.sqlite = theirs.out;
  report.host.loadAfter = round(loadavg()[0], 1);
} finally {
  if (lite) {
    try { lite.close(); } catch { /* best-effort cleanup */ }
  }
  rmSync(root, { recursive: true, force: true });
}

if (json) {
  console.log(JSON.stringify(report, null, 2));
} else {
  const lines = (prefix, value) =>
    typeof value === 'object'
      ? Object.entries(value).flatMap(([key, inner]) => lines(Array.isArray(value) ? `${prefix}_at${inner.notes}` : `${prefix}_${key}`, inner))
      : [`${prefix}=${value}`];
  console.log(`notes=${NOTES} commit=${report.source.commit.slice(0, 7)}${report.source.dirty ? '+changes' : ''} sqlite=${report.host.sqlite} load=${report.host.loadBefore}`);
  for (const engine of ['elmdb', 'sqlite']) console.log(lines(engine, report[engine]).join('\n'));
}
