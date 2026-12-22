// Text index scaling benchmark as a chat log grows (1,000, 10,000, and 50,000 messages):
// measures rare, common, and prefix BM25F queries on an immutable corpus of exact size `count`
// (verifying non-empty hits before timing), followed by text-indexed vs text-free message writes.
// Run with `npm run bench -w @elmdb/ears`.
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { bench, describe } from 'vitest';
import type { EarsEngine } from '../src/index.ts';

const DIST = '../dist/index.js';
const DIST_DATABASE = '../dist/database/index.js';
const { createEarsEngine } = await import(/* @vite-ignore */ DIST) as typeof import('../src/index.ts');
const { openDatabase } = await import(/* @vite-ignore */ DIST_DATABASE) as typeof import('../src/database/index.ts');

const SIZES = [1_000, 10_000, 50_000] as const;
const WORDS_PER_MESSAGE = 30;
const VOCABULARY = 5_000;

const COMMON = ['the', 'and', 'to', 'a', 'of', 'is', 'it', 'that', 'in', 'you', 'this', 'for', 'with', 'on', 'we', 'can', 'be', 'not', 'but', 'have'];
const word = (n: number) => COMMON[n] ?? `w${n.toString(36).padStart(4, 'q')}x`;

function random(seed: number) {
  let state = seed >>> 0;
  return () => {
    state = (state * 1_664_525 + 1_013_904_223) >>> 0;
    return state / 2 ** 32;
  };
}

let named = 0;
function messageText(next: () => number): string {
  const words: string[] = [];
  for (let i = 0; i < WORDS_PER_MESSAGE; i++) words.push(word(Math.floor(VOCABULARY ** next()) - 1));
  for (let i = 0; i < 2; i++) words.push(`id${(named++).toString(36).padStart(5, 'k')}`);
  return words.join(' ');
}

function chatLog(count: number) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `ears-text-bench-${count}-`));
  let database: ReturnType<typeof openDatabase> | undefined;
  try {
    database = openDatabase({
      path: path.join(dir, 'ears-db'),
      buildPolicy: 'eager',
      schema: {
        types: {
          Message: {
            fields: {
              text: { type: 'string', optional: true },
            },
            indexes: {
              byText: { kind: 'text', fields: [['text', 100]] },
            },
          },
        },
        relations: {},
      },
    });
    const engine = createEarsEngine({ database });
    const next = random(1);
    // Seed a guaranteed deterministic rare term on the middle message so search oracles always hit.
    const rare = word(3_000);
    const middle = Math.floor(count / 2);
    for (let done = 0; done < count; done += 1_000) {
      engine.batch((b) => {
        for (let i = done; i < Math.min(count, done + 1_000); i++) {
          const text = i === middle ? `${messageText(next)} ${rare}` : messageText(next);
          b.create('Message', { text });
        }
      });
    }
    database.flush();
    return { dir, database, engine, next, rare };
  } catch (err) {
    try {
      database?.close();
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
    throw err;
  }
}

interface ActiveCorpus {
  count: number;
  dir: string;
  database: { close(): void };
  engine: EarsEngine;
  next: () => number;
}

let active: ActiveCorpus | undefined;

function disposeActive(): void {
  if (!active) return;
  const current = active;
  active = undefined;
  try {
    current.database.close();
  } finally {
    if (current.dir) fs.rmSync(current.dir, { recursive: true, force: true });
  }
}

process.once('exit', disposeActive);

function ensureCorpus(count: number, rare: string, common: string, prefix: string): ActiveCorpus {
  if (active && active.count === count) return active;
  disposeActive();
  const ctx = chatLog(count);
  active = { count, dir: ctx.dir, database: ctx.database, engine: ctx.engine, next: ctx.next };
  try {
    // Verify every read workload returns non-empty results on the exact corpus before timing.
    if (ctx.engine.query.of('Message').search('byText', rare, { topK: 20 }).ids().length === 0) {
      throw new Error(`rare search '${rare}' returned no matches at ${count}`);
    }
    if (ctx.engine.query.of('Message').search('byText', common, { topK: 20 }).ids().length === 0) {
      throw new Error(`common search '${common}' returned no matches at ${count}`);
    }
    if (ctx.engine.query.of('Message').search('byText', prefix, { prefix: true, topK: 20 }).ids().length === 0) {
      throw new Error(`prefix search '${prefix}' returned no matches at ${count}`);
    }
  } catch (err) {
    disposeActive();
    throw err;
  }
  return active;
}

for (const count of SIZES) {
  describe(`text, ${count.toLocaleString('en')} messages`, () => {
    let engine!: EarsEngine;
    let next!: () => number;
    const rare = word(3_000);
    const common = word(40);
    const prefix = common.slice(0, 3);
    const setup = () => {
      const ctx = ensureCorpus(count, rare, common, prefix);
      engine = ctx.engine;
      next = ctx.next;
    };

    // Run read-only searches before mutating write benches so the corpus stays at exact size `count`.
    bench(
      `a rare term search at ${count.toLocaleString('en')}`,
      () => {
        engine.query.of('Message').search('byText', rare, { topK: 20 }).ids();
      },
      { setup },
    );
    bench(
      `a common word search at ${count.toLocaleString('en')}`,
      () => {
        engine.query.of('Message').search('byText', common, { topK: 20 }).ids();
      },
      { setup },
    );
    bench(
      `a common word prefix search at ${count.toLocaleString('en')}`,
      () => {
        engine.query.of('Message').search('byText', prefix, { prefix: true, topK: 20 }).ids();
      },
      { setup },
    );
    bench(
      `a message write at ${count.toLocaleString('en')}`,
      () => {
        engine.create('Message', { text: messageText(next) });
      },
      { setup },
    );
    bench(
      `a message with no text at ${count.toLocaleString('en')}`,
      () => {
        engine.create('Message', {});
      },
      {
        setup,
        teardown(_task, mode) {
          if (mode === 'run') disposeActive();
        },
      },
    );
  });
}
