// A misspelled option used to be dropped: the call ran as if it had not been given. Every options object refuses it now.
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { asEntityId, createEarsEngine, defineEars, isEarsError, type EarsDatabase, type EarsEngine, type Schema } from '../src/index.ts';
import {
  createTemporaryDatabases,
  openDatabase,
  openDatabaseAsync,
  openEngine,
  openEngineAsync,
} from '../src/database/index.ts';

const schema: Schema = {
  types: {
    Doc: {
      fields: { title: { type: 'string' }, at: { type: 'integer', optional: true } },
      indexes: { words: { kind: 'text', fields: [['title', 1]] } },
    },
  },
  relations: { cites: { weighted: true }, seeAlso: {} },
};

const temps = createTemporaryDatabases();

afterEach(() => {
  temps.disposeAll();
});

const opened = (database: EarsDatabase = temps.open({ schema }).database): EarsEngine => {
  const engine = createEarsEngine({ database });
  engine.create('Doc', { title: 'a' }, 'a');
  engine.create('Doc', { title: 'b' }, 'b');
  return engine;
};

// The options as untyped JavaScript passes them, which is who a misspelling gets past.
const typo = (options: Record<string, unknown>): never => options as never;

async function refusal(run: () => unknown): Promise<{ code: string; path: string | undefined; message: string }> {
  let answer: unknown;
  try {
    answer = await run();
  } catch (error) {
    if (!isEarsError(error)) throw error;
    return { code: error.code, path: error.path, message: error.message };
  }
  throw new Error(`accepted, answering ${JSON.stringify(answer)}`);
}

describe('@elmdb/ears options', () => {
  it('refuses a key it does not know in every options object, naming it, where it is and the key it is close to', async () => {
    const { database } = temps.open({ schema });
    const engine = opened(database);
    const docs = engine.query.of('Doc');
    const nothing = (): void => {};
    const calls: ReadonlyArray<readonly [run: () => unknown, key: string, of: string, meant: string]> = [
      [() => engine.query.of('Doc', typo({ includeTrash: true })), 'includeTrash', 'of() options', 'includeTrashed'],
      [() => engine.query.ofTypes(['Doc'], typo({ includeTrash: true })), 'includeTrash', 'ofTypes() options', 'includeTrashed'],
      [() => engine.query.allEntities(typo({ includeTrash: true })), 'includeTrash', 'allEntities() options', 'includeTrashed'],
      [() => docs.hasLink(typo({ relKind: ['cites'] })), 'relKind', 'hasLink() options', 'relKinds'],
      [() => docs.search('words', 'a', typo({ requireall: true })), 'requireall', 'search() options', 'requireAll'],
      [() => docs.recency('at', typo({ nowMs: 1, halfLife: 1 })), 'halfLife', 'recency() options', 'halfLifeMs'],
      [() => docs.fuse([], typo({ rrfk: 1 })), 'rrfk', 'fuse() options', 'rrfK'],
      [() => docs.hops(typo({ maxHop: 2, maxHops: 1 })), 'maxHop', 'hops() options', 'maxHops'],
      [() => docs.shortestPath('b', typo({ maxHops: 1, dri: 'in' })), 'dri', 'shortestPath() options', 'dir'],
      [() => docs.ppr([['a', 1]], typo({ dampening: 0.5 })), 'dampening', 'ppr() options', 'damping'],
      [() => docs.leiden(typo({ sed: 1 })), 'sed', 'leiden() options', 'seed'],
      [() => docs.jaccard('a', 1, typo({ relKind: ['cites'] })), 'relKind', 'jaccard() options', 'relKinds'],
      [() => docs.adamicAdar('a', 1, typo({ relKind: ['cites'] })), 'relKind', 'adamicAdar() options', 'relKinds'],
      [() => docs.orderBy('title', 'asc', typo({ local: 'en' })), 'local', 'orderBy() options', 'locale'],
      [() => docs.after(typo({ id: 'a', scor: 1 })), 'scor', 'after() cursor', 'score'],
      [() => docs.degrees(typo({ relKind: ['cites'] })), 'relKind', 'degrees() options', 'relKinds'],
      [() => docs.degreesAsync(typo({ relKind: ['cites'] })), 'relKind', 'degreesAsync() options', 'relKinds'],
      [() => docs.search('words', 'a').hits(typo({ highlight: true })), 'highlight', 'hits() options', 'highlights'],
      [() => docs.search('words', 'a').hitsAsync(typo({ highlight: true })), 'highlight', 'hitsAsync() options', 'highlights'],
      [() => docs.watch(nothing, typo({ feilds: ['title'] })), 'feilds', 'watch() options', 'fields'],
      [() => docs.watchIds(nothing, typo({ onerror: nothing })), 'onerror', 'watchIds() options', 'onError'],
      [() => docs.search('words', 'a').watchHits(nothing, typo({ imediate: false })), 'imediate', 'watchHits() options', 'immediate'],
      [() => docs.watchCount(nothing, typo({ minGap: 1 })), 'minGap', 'watchCount() options', 'minGapMs'],
      [() => engine.getEdges('a', typo({ relkind: 'cites' })), 'relkind', 'getEdges() options', 'relKind'],
      [() => engine.link('a', 'cites', 'b', typo({ wieght: 2 })), 'wieght', 'link() options', 'weight'],
      [() => engine.batch((b) => { b.link('a', 'cites', 'b', typo({ wieght: 2 })); }), 'wieght', 'link() options', 'weight'],
      [() => engine.transact(() => 1, typo({ readonly: true })), 'readonly', 'transact() options', 'readOnly'],
      [() => engine.transactWithReceipt(() => 1, typo({ readonly: true })), 'readonly', 'transact() options', 'readOnly'],
      [() => database.transact(() => 1, typo({ readonly: true })), 'readonly', 'transact() options', 'readOnly'],
      [() => createEarsEngine(typo({ database, onWatchErr: nothing })), 'onWatchErr', 'createEarsEngine() options', 'onWatchError'],
    ];
    for (const [run, key, of, meant] of calls) {
      expect(await refusal(run)).toEqual({
        code: 'INVALID_ARGUMENT',
        path: key,
        message: `unknown key '${key}' in ${of}: did you mean '${meant}'?`,
      });
    }
    // Nothing above ran in part.
    expect(engine.getEdges('a')).toEqual([]);
    expect(engine.watches.activeCount).toBe(0);
  });

  it('takes the last result of a page as the cursor of the next one, whatever else it holds', () => {
    const engine = opened();
    for (const id of ['c', 'd', 'e']) engine.create('Doc', { title: `a ${id}`, at: 1 }, id);
    const pages = <T extends { readonly id: string }>(page: (last: T | undefined) => readonly T[]): string[][] => {
      const seen: string[][] = [];
      for (let last: T | undefined; ;) {
        const results = page(last);
        if (results.length === 0) return seen;
        seen.push(results.map((result) => result.id));
        last = results.at(-1);
      }
    };
    const found = engine.query.of('Doc').search('words', 'a').orderByScore();
    const everyHit = found.ids();
    expect(everyHit).toHaveLength(4);
    for (const options of [{}, { fields: ['title'] }, { fields: ['title'], highlights: true }]) {
      expect(pages((last) => (last === undefined ? found : found.after(last)).limit(3).hits(options)))
        .toEqual([everyHit.slice(0, 3), everyHit.slice(3)]);
    }
    const byId = engine.query.of('Doc').orderById();
    expect(pages((last) => (last === undefined ? byId : byId.after(last)).limit(2).all()))
      .toEqual([['a', 'b'], ['c', 'd'], ['e']]);
  });

  it('copies a relation with the weight and info of one that getEdges() returned', () => {
    const engine = opened();
    engine.link('a', 'cites', 'b', { weight: 3, info: { page: 7 } });
    engine.link('b', 'seeAlso', 'a');
    const [cited, seen] = [engine.getEdges('a', { dir: 'out' })[0]!, engine.getEdges('b', { dir: 'out' })[0]!];
    engine.link('b', 'cites', 'a', cited);
    engine.batch((b) => { b.link('a', 'seeAlso', 'b', seen); });
    expect(engine.getEdges('b', { relKind: 'cites', dir: 'out' }))
      .toEqual([{ relKind: 'cites', sourceId: 'b', targetId: 'a', weight: 3, info: { page: 7 } }]);
    expect(engine.getEdges('a', { relKind: 'seeAlso', dir: 'out' }))
      .toEqual([{ relKind: 'seeAlso', sourceId: 'a', targetId: 'b', weight: 1, info: null }]);
  });

  it('says where a nested option is, and lists the known keys when none is close', async () => {
    const { database } = temps.open({ schema });
    expect(await refusal(() => createEarsEngine({ database, autoMaintain: typo({ idleInterval: 5 }) }))).toMatchObject({
      path: 'autoMaintain.idleInterval',
      message: "unknown key 'idleInterval' in autoMaintain: did you mean 'idleIntervalMs'?",
    });
    expect(await refusal(() => createEarsEngine({ database, warn: typo({ everything: true }) }))).toMatchObject({
      path: 'warn.everything',
      message: "unknown key 'everything' in warn (known keys: unindexedWalk, slowWatch, slowWatchThresholdMs)",
    });
    const engine = createEarsEngine({ database });
    using watch = engine.watch(() => engine.query.of('Doc').count(), () => {});
    expect(await refusal(() => watch.caughtUp(typo({ son: true })))).toMatchObject({ path: 'son' });
  });

  it('refuses a misspelled open option without creating or opening the database', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ears-options-'));
    const at = path.join(dir, 'db');
    try {
      for (const open of [openDatabase, openDatabaseAsync, openEngine, openEngineAsync] as const) {
        expect(await refusal(() => open(typo({ path: at, readonly: true })))).toEqual({
          code: 'INVALID_ARGUMENT',
          path: 'readonly',
          message: `unknown key 'readonly' in ${open.name}() options: did you mean 'readOnly'?`,
        });
      }
      expect(fs.existsSync(at)).toBe(false);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('takes an unknown key holding undefined as omitted, and reads a known option only once', () => {
    const engine = opened();
    expect(engine.query.of('Doc', typo({ includeTrash: undefined })).count()).toBe(2);
    let reads = 0;
    engine.transact(() => 1, { get readOnly() { reads++; return true; } });
    expect(reads).toBe(1);
  });

  it('refuses a targetId that holds nothing, and takes the other options of a relation holding undefined as omitted', async () => {
    const { database } = temps.open({ schema });
    const engine = opened(database);
    const typed = defineEars(() => engine);
    engine.create('Doc', { title: 'c' }, 'c');
    engine.link('a', 'cites', 'b');
    engine.link('a', 'seeAlso', 'c');
    engine.link('c', 'cites', 'a');
    const docs = engine.query.of('Doc').orderById();
    // An ID that was looked up and not found.
    const missing = engine.query.of('Doc').where('title', 'z').ids()[0];
    for (const [value, targetId] of [['undefined', missing], ['null', null as never]] as const) {
      const calls = [
        ['hasLink', () => docs.hasLink({ targetId }).ids()],
        ['hasLink', () => docs.hasLink({ relKinds: ['cites'], dir: 'both', targetId }).ids()],
        ['getEdges', () => engine.getEdges('a', { targetId })],
        ['getEdges', () => typed.getEdges(asEntityId('a'), { relKind: 'cites', targetId: targetId as never })],
      ] as const;
      for (const [method, run] of calls) {
        expect(await refusal(run)).toEqual({
          code: 'INVALID_ARGUMENT',
          path: 'targetId',
          message: `targetId in ${method}() options is ${value}; leave the key out to accept any entity`,
        });
      }
    }
    expect(docs.hasLink({ targetId: 'b' }).ids()).toEqual(['a']);
    expect(engine.getEdges('a', { targetId: 'b' }).map((edge) => edge.targetId)).toEqual(['b']);

    expect(docs.hasLink({ relKinds: undefined, dir: undefined }).ids()).toEqual(docs.hasLink().ids());
    expect(docs.hasLink().ids()).toEqual(['a', 'c']);
    const every = engine.getEdges('a').map((edge) => edge.targetId).sort();
    expect(every).toEqual(['b', 'c']);
    expect(engine.getEdges('a', { relKind: undefined, dir: undefined }).map((edge) => edge.targetId).sort()).toEqual(every);
  });

  it('refuses unknown keys of a query part that ears passes on or copies', async () => {
    const engine = opened();
    const docs = engine.query.of('Doc');
    expect(await refusal(() => docs.where(typo({ op: 'eq', field: 'title', value: 'a', vale: 1 })).ids()))
      .toMatchObject({ code: 'INVALID_ARGUMENT', path: 'steps[0].expr.vale' });
    for (const query of [docs, docs.filterLocal(() => true)]) {
      expect(await refusal(() => query.explain(typo({ kind: 'rows', feilds: ['title'] }))))
        .toMatchObject({ code: 'INVALID_ARGUMENT', path: 'terminal.feilds' });
    }
  });
});
