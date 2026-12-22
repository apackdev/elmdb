// Measures JS heap after seeding 50k entities (200k fields) + 100k relations and cold-reopening
// read-only: `npm run bench:heap -w @elmdb/ears`.
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import type { Schema } from '../src/index.ts';

const DIST = '../dist/index.js';
const DIST_DATABASE = '../dist/database/index.js';
const { createEarsEngine } = await import(DIST) as typeof import('../src/index.ts');
const { openDatabase } = await import(DIST_DATABASE) as typeof import('../src/database/index.ts');
const gc = (globalThis as { gc?: () => void }).gc;
if (!gc) throw new Error('Run with node --expose-gc');

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-heap-'));
const dbPath = path.join(dir, 'ears-db');
const STATUSES = ['open', 'done', 'blocked'] as const;
const schema: Schema = {
  types: {
    Task: {
      fields: {
        title: { type: 'string' },
        status: { type: 'string' },
        rank: { type: 'integer' },
        createdAt: { type: 'integer' },
      },
      indexes: {
        byStatus: { kind: 'value', fields: ['status'] },
      },
    },
    Project: {
      fields: {
        title: { type: 'string' },
        status: { type: 'string' },
        rank: { type: 'integer' },
        createdAt: { type: 'integer' },
      },
    },
    Person: {
      fields: {
        title: { type: 'string' },
        status: { type: 'string' },
        rank: { type: 'integer' },
        createdAt: { type: 'integer' },
      },
    },
  },
  relations: {
    contains: { cardinality: 'manyToMany' },
    assigned: { cardinality: 'manyToMany' },
    owner: { cardinality: 'manyToMany' },
    blocks: { cardinality: 'manyToMany' },
  },
};
const mb = (bytes: number) => `${(bytes / 1e6).toFixed(1)} MB`;

let database: ReturnType<typeof openDatabase> | undefined;
let again: ReturnType<typeof openDatabase> | undefined;
try {
  gc();
  const before = process.memoryUsage().heapUsed;
  database = openDatabase({
    path: dbPath,
    schema,
    buildPolicy: 'eager',
  });
  const engine = createEarsEngine({ database });

  const seedType = (typeName: string, count: number, offset: number) => {
    for (let start = 0; start < count; start += 2_000) {
      engine.batch((b) => {
        for (let i = start; i < Math.min(start + 2_000, count); i++) {
          const idx = offset + i;
          b.create(typeName, {
            title: `Row ${idx}`,
            status: STATUSES[idx % 3],
            rank: idx % 100,
            createdAt: 1_700_000_000_000 + idx,
          }, `${typeName}-${i}`);
        }
      });
    }
  };
  seedType('Task', 40_000, 0);
  seedType('Project', 5_000, 40_000);
  seedType('Person', 5_000, 45_000);

  const linkBatch = (count: number, make: (i: number) => [string, string, string]) => {
    for (let start = 0; start < count; start += 2_500) {
      engine.batch((b) => {
        for (let i = start; i < Math.min(start + 2_500, count); i++) {
          const [src, rel, dst] = make(i);
          b.link(src, rel, dst);
        }
      });
    }
  };
  linkBatch(40_000, (i) => [`Project-${i % 5_000}`, 'contains', `Task-${i}`]);
  linkBatch(40_000, (i) => [`Task-${i}`, 'assigned', `Person-${i % 5_000}`]);
  linkBatch(5_000, (i) => [`Project-${i}`, 'owner', `Person-${i}`]);
  linkBatch(15_000, (i) => [`Task-${i}`, 'blocks', `Task-${(i * 7 + 1) % 40_000}`]);

  gc();
  const used = process.memoryUsage().heapUsed - before;
  console.log(`${mb(used)} of heap for ${engine.query.of('Task').count() + 10_000} entities, 200k fields, 100k relations`);

  database.close();
  database = undefined;
  gc();
  const heapBefore = process.memoryUsage().heapUsed;
  const opened = performance.now();
  again = openDatabase({ path: dbPath, readOnly: true });
  const reopened = createEarsEngine({ database: again });
  const stats = reopened.admin.stats();
  const totalEntities = Object.values(stats.typeCounts).reduce((a, b) => a + b, 0);
  const openMs = performance.now() - opened;
  const statsStarted = performance.now();
  reopened.admin.stats();
  const statsMs = performance.now() - statsStarted;
  gc();
  console.log(
    `boot: opened and counted ${totalEntities} entities in ${openMs.toFixed(1)} ms, `
    + `heap ${mb(process.memoryUsage().heapUsed - heapBefore)} after; stats ${statsMs.toFixed(1)} ms; `
    + `${mb(fs.statSync(path.join(dbPath, 'data.mdb')).size)} on disk`,
  );
  again.close();
  again = undefined;
} finally {
  try { database?.close(); } catch { /* best-effort cleanup */ }
  try { again?.close(); } catch { /* best-effort cleanup */ }
  fs.rmSync(dir, { recursive: true, force: true });
}
