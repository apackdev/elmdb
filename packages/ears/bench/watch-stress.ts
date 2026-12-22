// Sustains continuous writes while declarative live watches drain through `WatchPump`, measuring
// commit throughput, event-loop delay, watch convergence, and delivery latency:
// `npm run bench:watch -w @elmdb/ears -- [--seconds N] [--tasks N] [--no-views]`.
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { monitorEventLoopDelay } from 'node:perf_hooks';
import type { Schema } from '../src/index.ts';

const DIST = '../dist/index.js';
const DIST_DATABASE = '../dist/database/index.js';
const { createEarsEngine } = await import(DIST) as typeof import('../src/index.ts');
const { openDatabase } = await import(DIST_DATABASE) as typeof import('../src/database/index.ts');

const args = process.argv.slice(2);
const flag = (name: string, fallback: number) => {
  const idx = args.indexOf(name);
  return idx >= 0 ? Number(args[idx + 1]) : fallback;
};
const SECONDS = flag('--seconds', 3);
const TASKS = flag('--tasks', 5_000);
const HOT = Math.min(20, TASKS);
const NO_VIEWS = args.includes('--no-views');
const STATUSES = ['open', 'done', 'blocked'] as const;

const schema: Schema = {
  types: {
    Task: {
      fields: {
        title: { type: 'string' },
        status: { type: 'string' },
        rank: { type: 'integer' },
      },
      indexes: {
        byStatus: { kind: 'value', fields: ['status'] },
        byRank: { kind: 'value', fields: ['rank'] },
      },
    },
  },
  relations: {},
};

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-watch-stress-'));
let database: ReturnType<typeof openDatabase> | undefined;
let handles: Array<{ stop(): void }> = [];
const delay = monitorEventLoopDelay({ resolution: 1 });

try {
  if (TASKS < 1) throw new Error(`--tasks must be >= 1, got ${TASKS}`);
  database = openDatabase({
    path: path.join(dir, 'ears-db'),
    schema,
    buildPolicy: 'eager',
  });
  const engine = createEarsEngine({ database });

  const ids = Array.from({ length: TASKS }, (_, i) => `Task-${String(i).padStart(5, '0')}`);
  for (let start = 0; start < TASKS; start += 1_000) {
    engine.batch((b) => {
      for (let i = start; i < Math.min(start + 1_000, TASKS); i++) {
        b.create('Task', { title: `Task ${i}`, status: STATUSES[i % 3], rank: i }, ids[i]);
      }
    });
  }
  const hot = ids.filter((_, i) => i % 3 === 0).slice(0, HOT);
  if (hot.length === 0) throw new Error('expected at least one hot task');

  const views = {
    row: {
      read: () => engine.query.ids([hot[0]!]).all(),
      watch: (onValue: (v: unknown) => void) => engine.query.ids([hot[0]!]).watch(onValue),
    },
    page: {
      read: () => engine.query.of('Task').where('status', 'open').limit(50).all(['rank']),
      watch: (onValue: (v: unknown) => void) =>
        engine.query.of('Task').where('status', 'open').limit(50).watch(onValue, { fields: ['rank'] }),
    },
    ordered: {
      read: () => engine.query.of('Task').where('status', 'open').orderBy('rank').limit(50).all(['rank']),
      watch: (onValue: (v: unknown) => void) =>
        engine.query.of('Task').where('status', 'open').orderBy('rank').limit(50).watch(onValue, { fields: ['rank'] }),
    },
  };
  type Name = keyof typeof views;

  const stats = Object.fromEntries(Object.keys(views).map((name) => [name, {
    deliveries: 0,
    last: undefined as unknown,
  }])) as Record<Name, { deliveries: number; last: unknown }>;

  let measuring = false;
  handles = (NO_VIEWS ? [] : Object.keys(views) as Name[]).map((name) =>
    views[name].watch((value) => {
      stats[name].last = value;
      if (measuring) stats[name].deliveries++;
    }));
  engine.watches.flushSync();

  measuring = true;
  delay.enable();
  const cpu = process.cpuUsage();
  const started = performance.now();
  let commits = 0;
  await new Promise<void>((resolve, reject) => {
    const step = () => {
      try {
        if (performance.now() - started >= SECONDS * 1000) {
          resolve();
          return;
        }
        engine.patch(hot[commits % hot.length]!, { rank: -commits });
        commits++;
        setImmediate(step);
      } catch (err) {
        reject(err);
      }
    };
    setImmediate(step);
  });
  const writing = performance.now() - started;
  // Stop write-window delivery counting here so `deliveriesPerSecond` divides by `writing / 1000`
  // accurately without conflating post-write settle deliveries; `stats[name].last` still updates.
  measuring = false;
  const SETTLE_TIMEOUT_MS = 5_000;
  let settledBeforeDeadline = true;
  if (!NO_VIEWS && !engine.watches.settled()) {
    settledBeforeDeadline = await new Promise<boolean>((resolve) => {
      let done = false;
      let unsub: (() => void) | undefined;
      const timer = setTimeout(() => {
        if (done) return;
        done = true;
        unsub?.();
        resolve(false);
      }, SETTLE_TIMEOUT_MS);
      unsub = engine.watches.onSettled(() => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        resolve(true);
      });
    });
  }
  const settledMs = performance.now() - started - writing;
  delay.disable();
  const used = process.cpuUsage(cpu);

  const diverged = NO_VIEWS
    ? []
    : (Object.keys(views) as Name[]).filter(
        (name) => JSON.stringify(stats[name].last) !== JSON.stringify(views[name].read()),
      );
  const converged = NO_VIEWS || (settledBeforeDeadline && diverged.length === 0);

  const seconds = writing / 1000;
  console.log(JSON.stringify({
    date: new Date().toISOString(),
    conditions: `${os.cpus()[0]?.model ?? os.arch()}, ${os.cpus().length} cores, load ${os.loadavg().map((l) => l.toFixed(1)).join('/')}, node ${process.version}, ${TASKS} tasks, ${SECONDS}s writer, grouped durability`,
    commitsPerSecond: Math.round(commits / seconds),
    coreShare: Number(((used.user + used.system) / 1000 / (writing + settledMs)).toFixed(2)),
    eventLoopDelayMs: {
      p50: Number((delay.percentile(50) / 1e6).toFixed(2)),
      p99: Number((delay.percentile(99) / 1e6).toFixed(2)),
      max: Number((delay.max / 1e6).toFixed(2)),
    },
    settledMs: Number(settledMs.toFixed(1)),
    converged,
    views: Object.fromEntries((NO_VIEWS ? [] : Object.keys(views) as Name[]).map((name) => [
      name,
      { deliveries: stats[name].deliveries, deliveriesPerSecond: Math.round(stats[name].deliveries / seconds) },
    ])),
  }));
  if (!settledBeforeDeadline) {
    throw new Error(
      `Watches did not settle within ${SETTLE_TIMEOUT_MS}ms (settledMs=${settledMs.toFixed(1)}; diverged=${diverged.join(',') || 'none'})`,
    );
  }
  if (diverged.length > 0) {
    throw new Error(
      `Watches settled in ${settledMs.toFixed(1)}ms but missed invalidation on: ${diverged.join(', ')}`,
    );
  }
  if (!NO_VIEWS && commits > 0 && SECONDS >= 1) {
    const starved = (Object.keys(views) as Name[]).filter((name) => stats[name].deliveries === 0);
    if (starved.length > 0) {
      throw new Error(
        `Live watch starvation: 0 deliveries during ${SECONDS}s write window (${commits} commits) on: ${starved.join(', ')}`,
      );
    }
  }
} finally {
  delay.disable();
  for (const handle of handles) {
    try { handle.stop(); } catch { /* best-effort cleanup */ }
  }
  try { database?.close(); } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}
