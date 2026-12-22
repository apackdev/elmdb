#!/usr/bin/env node
// Measures elmdb v2 recovery and maintenance operations in isolated fresh Node processes:
// `node scripts/measure-recovery.mjs <seed|check|rebuild|rebuild-value|rebuild-text|rebuild-vector|backup|dump|load> <dir> [--rows N] [--body-bytes N] [--profile text|vector] [--vector-dims N] [--observe-disk]`
import fs from 'node:fs';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { spawn } from 'node:child_process';

const require = createRequire(import.meta.url);
const { Database } = require('../crates/elmdb-node/index.js');
const { WireBatchBuilder } = require('../crates/elmdb-node/client.js');

const [, , mode, root, ...rest] = process.argv;
if (!mode || !root) {
  console.error('usage: measure-recovery.mjs <seed|check|rebuild|rebuild-value|rebuild-text|rebuild-vector|backup|dump|load> <dir> [options]');
  process.exit(2);
}

const opt = (name, fallback) => {
  const idx = rest.indexOf(name);
  return idx >= 0 ? rest[idx + 1] : fallback;
};

const observeDisk = rest.includes('--observe-disk');
const source = join(root, 'source');
const manifestPath = join(root, 'workload.json');

function diskBytes(dir) {
  let total = 0;
  let entries;
  try {
    entries = fs.readdirSync(dir, { withFileTypes: true });
  } catch (err) {
    if (err && err.code === 'ENOENT') return 0;
    throw err;
  }
  for (const entry of entries) {
    const p = join(dir, entry.name);
    if (entry.isDirectory()) {
      total += diskBytes(p);
    } else if (entry.isFile()) {
      try {
        total += fs.statSync(p).size;
      } catch (err) {
        if (!err || err.code !== 'ENOENT') throw err;
      }
    }
  }
  return total;
}

fs.mkdirSync(root, { recursive: true });

if (observeDisk) {
  const scratch = fs.mkdtempSync(join(root, 'scratch-'));
  let peakScratchBytes = 0;
  let peakLogicalDiskBytes = diskBytes(root);
  const timer = setInterval(() => {
    peakScratchBytes = Math.max(peakScratchBytes, diskBytes(scratch));
    peakLogicalDiskBytes = Math.max(peakLogicalDiskBytes, diskBytes(root));
  }, 100);
  let childExitedOk = false;
  let exitCode = 0;
  try {
    const childArgs = [process.argv[1], mode, root, ...rest.filter((a) => a !== '--observe-disk')];
    const child = spawn(process.execPath, childArgs, { env: { ...process.env, TMPDIR: scratch } });
    let output = '';
    let errOut = '';
    child.stdout.on('data', (d) => { output += d; });
    child.stderr.on('data', (d) => { errOut += d; });
    const code = await new Promise((resolve) => child.on('close', resolve));
    clearInterval(timer);
    if (code !== 0) {
      process.stderr.write(errOut || output);
      exitCode = code ?? 1;
    } else {
      const report = JSON.parse(output);
      if (fs.readdirSync(scratch).length) throw new Error(`Scratch cleanup incomplete: ${scratch}`);
      childExitedOk = true;
      console.log(JSON.stringify({
        ...report,
        peakScratchBytes,
        peakLogicalDiskBytes,
        diskSampling: '100 ms metadata observer; sampled peaks are lower bounds',
      }));
    }
  } finally {
    clearInterval(timer);
    if (childExitedOk) fs.rmdirSync(scratch);
    else fs.rmSync(scratch, { recursive: true, force: true });
  }
  process.exit(exitCode);
}

let workload;
if (mode === 'seed') {
  const rows = Number(opt('--rows', '5000'));
  const bodyBytes = Number(opt('--body-bytes', '512'));
  const profile = opt('--profile', 'text');
  const vectorDims = profile === 'vector' ? Number(opt('--vector-dims', '128')) : 0;
  const indexes = {
    slug: { kind: 'value', fields: ['slug'], unique: true },
    state: { kind: 'value', fields: ['state'] },
    text: { kind: 'text', fields: [['title', 200], ['body', 100]] },
  };
  if (vectorDims > 0) {
    indexes.meaning = { kind: 'vector', fields: ['body'], dims: vectorDims, quantization: 'sq8' };
  }
  workload = {
    profile,
    rows,
    bodyBytes,
    vectorDims,
    relations: Math.max(0, rows * 2 - 3),
    embeddings: 0,
    schema: {
      types: {
        Note: {
          fields: {
            title: { type: 'string' },
            body: { type: 'string' },
            slug: { type: 'string' },
            state: { type: 'enum', values: ['open', 'done', 'archived'] },
          },
          indexes,
        },
      },
      relations: {
        refs: { cardinality: 'manyToMany' },
      },
    },
  };
  fs.writeFileSync(manifestPath, JSON.stringify(workload, null, 2));
} else {
  workload = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
}

const beforeBytes = diskBytes(root);
const started = performance.now();
let target;
let preparationMs = 0;
let operationElapsedMs;

if (mode === 'seed') {
  const db = Database.open(source, {
    schema: workload.schema,
    durability: 'grouped',
    buildPolicy: 'eager',
    mapSizeBytes: 512 * 1024 * 1024,
  });
  try {
    for (let first = 0; first < workload.rows; first += 500) {
      const batch = new WireBatchBuilder();
      for (let i = first; i < Math.min(first + 500, workload.rows); ++i) {
        const phrase = `Conversation memory ${i} project agent recovery document message context. `;
        const body = phrase.repeat(Math.ceil(workload.bodyBytes / phrase.length)).slice(0, workload.bodyBytes);
        batch.create('Note', {
          title: `Message ${i}`,
          body,
          slug: `message-${i}`,
          state: ['open', 'done', 'archived'][i % 3],
        }, `Note-${i}`);
        for (const previous of [i - 1, i - 2].filter((n) => n >= 0)) {
          batch.link(`Note-${i}`, 'refs', `Note-${previous}`);
        }
      }
      db.executeWireBatch(batch.encode());
    }
    if (workload.vectorDims > 0) {
      for (let i = 0; i < workload.rows; i++) {
        const vec = Array.from({ length: workload.vectorDims }, (_, j) => Math.sin((i + 1) * (j + 1) * 0.001));
        db.setEmbeddings('meaning', `Note-${i}`, [vec]);
      }
      workload.embeddings = workload.rows;
      fs.writeFileSync(manifestPath, JSON.stringify(workload, null, 2));
    }
    db.flush();
  } finally {
    db.close();
  }
} else if (mode === 'load') {
  const dumpFile = join(root, 'snapshot.json');
  if (!fs.existsSync(dumpFile)) {
    const db = Database.open(source, { readOnly: true });
    try { db.dump(dumpFile); } finally { db.close(); }
  }
  target = join(root, `loaded-${Date.now()}`);
  preparationMs = performance.now() - started;
  const opStart = performance.now();
  Database.load(dumpFile, target);
  operationElapsedMs = performance.now() - opStart;
} else {
  const readOnly = mode === 'check' || mode === 'backup' || mode === 'dump';
  const db = Database.open(source, { readOnly, durability: 'grouped' });
  try {
    if (mode === 'check') {
      const report = db.check();
      if (!report.clean) throw new Error(JSON.stringify(report));
    } else if (mode === 'rebuild') {
      db.rebuild();
    } else if (mode.startsWith('rebuild-')) {
      const index = { 'rebuild-value': 'slug', 'rebuild-text': 'text', 'rebuild-vector': 'meaning' }[mode];
      if (!index) throw new Error(`Unknown rebuild mode: ${mode}`);
      if (mode === 'rebuild-vector' && !workload.vectorDims) throw new Error('This workload has no vector index');
      db.rebuild(index);
    } else if (mode === 'backup') {
      target = fs.mkdtempSync(join(root, 'backup-'));
      db.backup(target);
    } else if (mode === 'dump') {
      target = join(root, `dump-${Date.now()}.json`);
      db.dump(target);
    } else {
      throw new Error(`Unknown mode: ${mode}`);
    }
  } finally {
    db.close();
  }
}

const elapsedMs = performance.now() - started;
console.log(JSON.stringify({
  mode,
  root,
  target,
  profile: workload.profile ?? 'text',
  vectorDims: workload.vectorDims ?? 0,
  embeddings: workload.embeddings ?? 0,
  rows: workload.rows,
  bodyBytes: workload.bodyBytes,
  relations: workload.relations,
  elapsedMs,
  preparationMs,
  operationElapsedMs: operationElapsedMs ?? elapsedMs,
  maxRssKiB: process.resourceUsage().maxRSS,
  sourceFileBytes: fs.statSync(join(source, 'data.mdb')).size,
  logicalDiskBefore: beforeBytes,
  logicalDiskAfter: diskBytes(root),
  conditions: 'fresh Node process; filesystem cache uncontrolled; synthetic data',
}));
