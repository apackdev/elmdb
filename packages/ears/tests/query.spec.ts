import { getEventListeners } from 'node:events';
import * as vm from 'node:vm';
import { afterEach, describe, expect, it } from 'vitest';
import { EarsError, createEarsEngine, isEarsError, type AsyncQueryOptions, type EntityRow, type FieldPredicate, type QueryAnswer, type Schema } from '../src/index.ts';
import { createTemporaryDatabases } from '../src/database/index.ts';

const querySchema: Schema = {
  types: {
    Doc: {
      fields: {
        title: { type: 'string' },
        body: { type: 'string' },
        category: { type: 'string' },
        score: { type: 'integer' },
        publishedAt: { type: 'integer', optional: true },
        note: { type: 'string', optional: true, nullable: true },
      },
      indexes: {
        byCategory: { kind: 'value', fields: ['category'] },
        byTitle: { kind: 'order', field: 'title', locale: 'en' },
        byScore: { kind: 'value', fields: ['score'] },
        searchIdx: { kind: 'text', fields: [['title', 2.0], ['body', 1.0]] },
        titleTrigram: { kind: 'trigram', fields: ['title'] },
        vecIdx: { kind: 'vector', fields: ['title'], dims: 3 },
      },
    },
  },
  relations: {
    cites: {
      cardinality: 'manyToMany',
      endpoints: [{ source: 'Doc', target: 'Doc' }],
      weighted: true,
    },
  },
};

const temps = createTemporaryDatabases();

afterEach(() => {
  temps.disposeAll();
});

describe('@elmdb/ears algebraic QueryBuilder', () => {
  it('refuses a filter operator that holds undefined, which would leave its condition out and match more', () => {
    const { database } = temps.open({ schema: querySchema });
    const docs = createEarsEngine({ database }).query.of('Doc');
    const operators = ['eq', 'ne', 'in', 'gt', 'gte', 'lt', 'lte', 'startsWith', 'contains', 'regex', 'isNull', 'isPresent'];
    for (const operator of operators) {
      const beside = operator === 'lte' ? { gte: 1 } : { lte: 5 };
      expect(() => docs.where('score', { [operator]: undefined, ...beside })).toThrowError(
        expect.objectContaining({
          code: 'INVALID_ARGUMENT',
          message: `Filter '${operator}' for field 'score' is undefined; leave the key out to filter without it`,
        }),
      );
    }
    let reads = 0;
    docs.where('score', { get lte() { reads++; return 5; } });
    expect(reads).toBe(1);
  });

  it('refuses a cursor without what its order reads, and one with a value that the order does not read', () => {
    const { database } = temps.open({ schema: querySchema });
    const engine = createEarsEngine({ database });
    const scores: Array<[id: string, score: number, publishedAt?: number]> = [['d1', 10, 7], ['d2', 20], ['d3', 30, 8], ['d4', 40], ['d5', 50, 9]];
    for (const [id, score, publishedAt] of scores) {
      engine.create('Doc', { title: `guide ${id}`, body: '', category: 'eng', score, ...(publishedAt !== undefined && { publishedAt }) }, id);
    }
    const docs = engine.query.of('Doc');
    const refused = (message: string) => expect.objectContaining({ code: 'INVALID_ARGUMENT', message });
    const needsValue = (field: string) => refused(
      `after() in the order by field '${field}' needs { id, value }: the last row's ID and its value of '${field}', or null when it has none`,
    );
    const takesNoValue = refused('after() takes a value only in the order by a field: call orderBy(field) before it, or leave the value out');
    const needsScore = refused('after() in the order by score needs { id, score }, which the last hit has');

    // A row and a hit hold the fields under `fields` and `row`, so the order by one of them can't take either as it is.
    const row = docs.orderBy('score').limit(2).all().at(-1)!;
    const found = docs.search('searchIdx', 'guide');
    const hit = found.hits().at(-1)!;
    for (const cursor of [{ id: 'd2' }, { id: 'd2', score: 20 }, row, hit]) {
      for (const ordered of [
        docs.orderBy('score'),
        docs.orderBy('score', 'desc'),
        docs.orderBy('score').limit(2),
        docs.orderBy('score').where('category', 'eng'),
        found.orderBy('score'),
      ]) {
        expect(() => ordered.after(cursor)).toThrowError(needsValue('score'));
      }
    }
    // An order by a field has to come first, and then its value is taken.
    expect(() => docs.after({ id: 'd2', value: 20 })).toThrowError(takesNoValue);
    expect(() => docs.orderById().after({ id: 'd2', value: null })).toThrowError(takesNoValue);
    expect(() => docs.after({ id: 'd2' }).orderBy('score')).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
    expect(() => found.after({ id: hit.id, score: hit.score, value: 20 })).toThrowError(takesNoValue);
    expect(() => found.after(row)).toThrowError(needsScore);
    expect(() => docs.orderBy('score').search('searchIdx', 'guide').after({ id: 'd2', value: 20 })).toThrowError(takesNoValue);

    // What the order reads is enough, before and after limit().
    expect(docs.orderBy('score').limit(2).after({ id: row.id, value: row.fields['score'] }).ids()).toEqual(['d3', 'd4']);
    expect(docs.orderBy('score', 'desc').after({ id: 'd2', value: 20 }).limit(2).ids()).toEqual(['d1']);
    expect(docs.after({ ...row }).ids()).toEqual(['d3', 'd4', 'd5']);
    expect(docs.orderById('desc').after(docs.orderById('desc').hits()[1]!).ids()).toEqual(['d3', 'd2', 'd1']);
    expect(found.after(found.hits()[1]!).ids()).toEqual(found.ids().slice(2));

    // Rows without the field sort as null does, so each way to say so goes on from them.
    const byDate = docs.orderBy('publishedAt');
    expect(byDate.ids()).toEqual(['d2', 'd4', 'd1', 'd3', 'd5']);
    const undated = byDate.limit(2).all();
    expect(undated[1]!.fields['publishedAt']).toBeUndefined();
    expect(byDate.after({ id: 'd4', value: undated[1]!.fields['publishedAt'] }).ids()).toEqual(['d1', 'd3', 'd5']);
    expect(byDate.after({ id: 'd2', value: null }).ids()).toEqual(['d4', 'd1', 'd3', 'd5']);
  });

  it('ignores case in contains, and not in startsWith and regex', () => {
    const { database } = temps.open({ schema: querySchema });
    const engine = createEarsEngine({ database });
    engine.create('Doc', { title: 'Alpha Guide', body: '', category: 'eng', score: 1 }, 'd1');
    const matches = (predicate: FieldPredicate): boolean => engine.query.of('Doc').where('title', predicate).exists();
    expect([matches({ contains: 'alpha g' }), matches({ contains: 'PHA' })]).toEqual([true, true]);
    expect([matches({ startsWith: 'Alpha' }), matches({ startsWith: 'alpha' })]).toEqual([true, false]);
    expect([matches({ regex: '^Alpha' }), matches({ regex: '^alpha' }), matches({ regex: '(?i)^alpha' })]).toEqual([true, false, true]);
  });

  it('scores recency by half for each half-life, and leaves out entities without a time', () => {
    const { database } = temps.open({ schema: querySchema });
    const engine = createEarsEngine({ database });
    for (const [id, publishedAt] of [['later', 1500], ['now', 1000], ['half', 900], ['quarter', 800], ['none', undefined]] as const) {
      engine.create('Doc', { title: id, body: '', category: 'eng', score: 1, ...(publishedAt !== undefined && { publishedAt }) }, id);
    }
    const hits = engine.query.of('Doc').recency('publishedAt', { nowMs: 1000, halfLifeMs: 100 }).hits();
    expect(Object.fromEntries(hits.map(({ id, score }) => [id, score]))).toEqual({ later: 1, now: 1, half: 0.5, quarter: 0.25 });
  });

  it('reads the in shorthand once and gives both spellings one aggregate node budget', () => {
    const { database } = temps.open({ schema: querySchema });
    const docs = createEarsEngine({ database }).query.of('Doc');
    let reads = 0;
    const query = docs.where('score', { get in() { reads++; return [1, 2]; } });
    expect(reads).toBe(1);
    expect(query.toSpec().steps?.[0]).toMatchObject({ expr: { op: 'in', values: [1, 2] } });

    // Four nodes for the filter, op, field and outer array. The remaining
    // 999,996 are 998 groups of 1,001 nodes and a final group of 998.
    const groups = Array<number[]>(998).fill(Array<number>(1000).fill(0));
    const tail = Array<number>(997).fill(0);
    const values = [...groups, tail];
    const raw = () => docs.where({ op: 'in', field: 'score', values });
    const shorthand = () => docs.where('score', { in: values });
    expect(raw).not.toThrow();
    expect(shorthand).not.toThrow();
    tail.push(0);
    expect(raw).toThrow('maximum node count');
    expect(shorthand).toThrow('maximum node count');
    expect(() => docs.where('score', { in: new Array(1_000_001) })).toThrow('maximum length');
  });

  it('owns filter and score inputs and isolates exported specifications across branches', () => {
    const { database } = temps.open({ schema: querySchema });
    const engine = createEarsEngine({ database });
    engine.create('Doc', { title: 'a', body: 'first', category: 'eng', score: 1 }, 'a');
    engine.create('Doc', { title: 'b', body: 'next', category: 'ops', score: 2 }, 'b');
    const filter = { op: 'eq' as const, field: 'category', value: 'eng' };
    const base = engine.query.ids(['a', 'b']).where(filter);
    const branch = base.limit(1);
    filter.value = 'ops';
    expect(base.ids()).toEqual(['a']);
    const exported = base.toSpec();
    const step = exported.steps![0]!;
    if (exported.source.kind !== 'ids' || step.kind !== 'filter' || step.expr.op !== 'eq') {
      throw new Error('expected a literal source and equality filter');
    }
    exported.source.ids[0] = 'b';
    step.expr.value = 'ops';
    expect(base.ids()).toEqual(['a']);
    expect(branch.ids()).toEqual(['a']);
    expect(branch.toSpec().source).toEqual({ kind: 'ids', ids: ['a', 'b'] });

    const vector = [1, 0, 0];
    const score = { kind: 'vectorNear' as const, index: 'vecIdx', vector, topK: 1 };
    const fused = branch.fuse([[score, 1]]);
    const scored = branch.score(score);
    vector[0] = 0;
    score.topK = 2;
    const expected = { ...score, vector: [1, 0, 0], topK: 1 };
    expect(scored.toSpec().steps!.at(-1)).toEqual({ kind: 'score', spec: expected });
    expect(fused.toSpec().steps!.at(-1)).toMatchObject({ spec: { inputs: [[expected, 1]] } });
  });

  it('supports filters, ICU ordering, keyset pagination, aggregates, async terminals, and immutable branching', async () => {
    const { database } = temps.open({ schema: querySchema });
    const engine = createEarsEngine({ database });

    engine.batch((b) => {
      b.create('Doc', { title: 'Alpha Guide', body: 'rust lmdb storage', category: 'eng', score: 10, publishedAt: 1000, note: 'pinned' }, 'd1');
      b.create('Doc', { title: 'beta notes', body: 'typescript query builder', category: 'eng', score: 30, publishedAt: 2000, note: null }, 'd2');
      b.create('Doc', { title: 'Gamma Draft', body: 'graph leiden pagerank', category: 'ops', score: 20, publishedAt: 3000 }, 'd3');
      b.create('Doc', { title: 'Delta Spec', body: 'vector hnsw search', category: 'eng', score: 40, publishedAt: 4000 }, 'd4');
      b.link('d1', 'cites', 'd2', { weight: 1.0 });
      b.link('d2', 'cites', 'd3', { weight: 1.0 });
      b.link('d3', 'cites', 'd1', { weight: 1.0 });
      b.link('d4', 'cites', 'd1', { weight: 1.0 });
    });

    // Base builder is immutable when branched
    const engBase = engine.query.of('Doc').where('category', 'eng');
    const highEng = engBase.where('score', { gte: 25 }).orderBy('score', 'desc');
    const lowEng = engBase.where('score', { lt: 25 });
    expect(highEng.ids()).toEqual(['d4', 'd2']);
    expect(lowEng.ids()).toEqual(['d1']);

    // Predicates: startsWith, contains, regex, in, ne, isNull, isPresent, whereNot, whereAny, hasLink
    expect(engine.query.of('Doc').where('title', { startsWith: 'Alpha' }).ids()).toEqual(['d1']);
    expect(engine.query.of('Doc').where('body', { contains: 'hnsw' }).ids()).toEqual(['d4']);
    expect(engine.query.of('Doc').where('title', { regex: '^Gamma' }).ids()).toEqual(['d3']);
    expect(engine.query.of('Doc').where('category', { in: ['ops'] }).ids()).toEqual(['d3']);
    expect(engine.query.of('Doc').where('category', { ne: 'eng' }).ids()).toEqual(['d3']);
    expect(engine.query.of('Doc').where('note', { isNull: true }).orderById('asc').ids()).toEqual(['d2', 'd3', 'd4']);
    expect(engine.query.of('Doc').where('note', { isPresent: true }).orderById('asc').ids()).toEqual(['d1']);
    expect(engine.query.of('Doc').hasLink({ relKinds: ['cites'], dir: 'out', targetId: 'd2' }).ids()).toEqual(['d1']);
    expect(
      engine.query
        .of('Doc')
        .whereAny([
          { op: 'eq', field: 'score', value: 10 },
          { op: 'eq', field: 'score', value: 40 },
        ])
        .orderById('asc')
        .ids(),
    ).toEqual(['d1', 'd4']);
    expect(engine.query.of('Doc').whereNot({ op: 'eq', field: 'category', value: 'eng' }).ids()).toEqual(['d3']);

    // Keyset pagination
    const page1 = engine.query.of('Doc').orderBy('score', 'asc').limit(2).all();
    expect(page1.map((r) => r.id)).toEqual(['d1', 'd3']);
    const page2 = engine.query
      .of('Doc')
      .orderBy('score', 'asc')
      .after({ id: 'd3', value: 20 })
      .limit(2)
      .all();
    expect(page2.map((r) => r.id)).toEqual(['d2', 'd4']);

    // Aggregates (sync & async)
    expect(engine.query.of('Doc').count()).toBe(4);
    expect(await engine.query.of('Doc').countAsync()).toBe(4);
    expect(engine.query.of('Doc').where('category', 'missing').exists()).toBe(false);
    expect(await engine.query.of('Doc').where('category', 'eng').existsAsync()).toBe(true);
    expect(engine.query.of('Doc').sum('score')).toBe(100);
    expect(await engine.query.of('Doc').sumAsync('score')).toBe(100);
    expect(engine.query.of('Doc').minMax('score')).toEqual({ min: 10, max: 40 });
    expect(await engine.query.of('Doc').minMaxAsync('score')).toEqual({ min: 10, max: 40 });
    expect(new Map(engine.query.of('Doc').groupCounts('category'))).toEqual(
      new Map([
        ['eng', 3],
        ['ops', 1],
      ]),
    );
    expect(engine.query.of('Doc').groupBy('category').length).toBe(2);
    expect(engine.query.of('Doc').degrees({ relKinds: ['cites'], dir: 'in' }).length).toBe(4);
    expect((await engine.query.of('Doc').orderBy('score', 'desc').firstAsync())?.id).toBe('d4');
    expect((await engine.query.of('Doc').orderBy('score', 'asc').idsAsync())[0]).toBe('d1');

    // Explain plan
    const explained = engine.query.of('Doc').where('category', 'eng').explain();
    expect(explained.explain).not.toBeNull();
  });

  it('supports BM25F, trigram fuzzy, vector near/like, score fusion, graph analytics, and explicit filterLocal', async () => {
    const { database } = temps.open({ schema: querySchema });
    const engine = createEarsEngine({ database });

    engine.batch((b) => {
      b.create('Doc', { title: 'Rust LMDB Engine', body: 'zero copy storage btree', category: 'eng', score: 10, publishedAt: 1000 }, 'd1');
      b.create('Doc', { title: 'Vector Search Guide', body: 'hnsw cosine embeddings', category: 'eng', score: 20, publishedAt: 2000 }, 'd2');
      b.create('Doc', { title: 'Graph Community Notes', body: 'leiden pagerank scc', category: 'ops', score: 30, publishedAt: 3000 }, 'd3');
      b.link('d1', 'cites', 'd2');
      b.link('d2', 'cites', 'd3');
      b.link('d3', 'cites', 'd1');
    });

    engine.setEmbeddings('vecIdx', 'd1', [[1, 0, 0]]);
    engine.setEmbeddings('vecIdx', 'd2', [[0, 1, 0]]);
    engine.setEmbeddings('vecIdx', 'd3', [[0, 0, 1]]);

    // BM25F full-text search
    const textHits = engine.query.of('Doc').search('searchIdx', 'rust storage', { topK: 5 }).hits();
    expect(textHits[0]?.id).toBe('d1');

    // Vector near + like + async hits
    const nearHits = await engine.query.of('Doc').near('vecIdx', [0, 0.99, 0.01], 2).hitsAsync();
    expect(nearHits[0]?.id).toBe('d2');
    const likeHits = engine.query.of('Doc').like('vecIdx', 'd1', 2).hits();
    expect(likeHits).toHaveLength(2);
    expect(likeHits.map((h) => h.id)).not.toContain('d1');

    // A Float32Array, as embedding models return it, finds what the same numbers find. The builder keeps its own copy.
    const vector = new Float32Array([0, 0.99, 0.01]);
    const nearVector = engine.query.of('Doc').near('vecIdx', vector, 2);
    vector.fill(0);
    expect(nearVector.hits()).toEqual(nearHits);
    engine.setEmbeddings('vecIdx', 'd2', [new Float32Array([1, 0, 0])]);
    expect(nearVector.hits()[0]?.score).toBeLessThan(nearHits[0]!.score);
    engine.setEmbeddings('vecIdx', 'd2', [[0, 1, 0]]);
    expect(() => engine.query.of('Doc').near('vecIdx', new Float64Array(3) as unknown as number[], 2)).toThrowError(
      /near\(\) vector must be an array of numbers or a Float32Array/,
    );

    // Fuzzy trigram + Levenshtein
    const fuzzyHits = engine.query.of('Doc').fuzzy('title', 'Vectro Search Guide', 2).hits();
    expect(fuzzyHits[0]?.id).toBe('d2');

    // Hybrid score fusion (RRF)
    const fused = engine.query
      .of('Doc')
      .fuse(
        [
          [{ kind: 'bm25f', index: 'searchIdx', query: 'hnsw', topK: 5 }, 1.0],
          [{ kind: 'vectorNear', index: 'vecIdx', vector: [0, 1, 0], topK: 5 }, 1.0],
        ],
        { method: 'rrf', rrfK: 60 },
      )
      .hits();
    expect(fused[0]?.id).toBe('d2');

    // Graph traversals & analytics
    expect(engine.query.ids(['d1']).hops({ relKinds: ['cites'], dir: 'out', minHops: 1, maxHops: 1 }).ids()).toEqual(['d2']);
    expect(engine.query.ids(['d1']).shortestPath('d3', { relKinds: ['cites'], dir: 'out', maxHops: 4 }).ids()).toEqual([
      'd1',
      'd2',
      'd3',
    ]);
    const ppr = engine.query.of('Doc').ppr([['d1', 1.0]], { relKinds: ['cites'] }).graphPpr();
    expect(ppr.scores.length).toBe(3);
    const scc = engine.query.of('Doc').scc(['cites']).graphGroups();
    expect(scc).toHaveLength(1);
    expect(scc[0]?.length).toBe(3);
    const comps = engine.query.of('Doc').weakComponents(['cites']).graphGroups();
    expect(comps).toHaveLength(1);
    const leiden = engine.query.of('Doc').leiden({ relKinds: ['cites'] }).graphGroups();
    expect(leiden.flat().length).toBe(3);
    const topo = engine.query.of('Doc').topoSort(['cites']).graphTopo();
    expect(topo.cycles).toBeGreaterThan(0);

    // Explicit filterLocal works on all()/first() and refuses aggregate/non-row terminals!
    const localRows = engine.query
      .of('Doc')
      .orderById('asc')
      .filterLocal((row) => String(row.fields['title']).includes('Vector'))
      .all();
    expect(localRows.map((r) => r.id)).toEqual(['d2']);

    let refused: unknown;
    try {
      engine.query.of('Doc').filterLocal(() => true).count();
    } catch (err) {
      refused = err;
    }
    expect(isEarsError(refused)).toBe(true);
    expect((refused as EarsError).code).toBe('INVALID_ARGUMENT');

    // P0-2 & P1-7: jaccard, adamicAdar, explain() on graph analytics, and async aggregate/graph parity!
    const jaccardHits = engine.query.of('Doc').jaccard('d1', 5, { relKinds: ['cites'], dir: 'both' }).hits();
    expect(Array.isArray(jaccardHits)).toBe(true);
    const adamicHits = await engine.query.of('Doc').adamicAdar('d1', 5, { relKinds: ['cites'], dir: 'both' }).hitsAsync();
    expect(Array.isArray(adamicHits)).toBe(true);
    expect(engine.query.of('Doc').jaccard('d1', 5, { relKinds: ['cites'] }).explain().explain).not.toBeNull();
    expect(engine.query.of('Doc').leiden({ relKinds: ['cites'] }).explain().explain).not.toBeNull();
    expect((await engine.query.of('Doc').groupByAsync('category')).length).toBe(2);
    expect((await engine.query.of('Doc').groupCountsAsync('category')).length).toBe(2);
    expect((await engine.query.of('Doc').degreesAsync({ relKinds: ['cites'], dir: 'both' })).length).toBe(3);
    expect((await engine.query.of('Doc').scc(['cites']).graphGroupsAsync()).length).toBe(1);
    expect((await engine.query.of('Doc').topoSort(['cites']).graphTopoAsync()).cycles).toBeGreaterThan(0);
    expect((await engine.query.of('Doc').ppr([['d1', 1.0]], { relKinds: ['cites'] }).graphPprAsync()).scores.length).toBe(3);

    // P0-4, P0-5, P1-8, P1-9: validation of conflicting bounds, empty/typo predicates, bad limit/cursor, filterLocal ordering
    expect(() => engine.query.of('Doc').where('score', { gte: 10, gt: 20 })).toThrow(/Conflicting lower range bounds/);
    expect(() => engine.query.of('Doc').where('score', { lte: 10, lt: 20 })).toThrow(/Conflicting upper range bounds/);
    expect(() => engine.query.of('Doc').where('score', {})).toThrow(/Empty filter predicate/);
    expect(() => engine.query.of('Doc').where('score', { gte: 10, typo: 20 } as unknown as { gte: number })).toThrow(
      /Unknown filter predicate key/,
    );
    expect(() => engine.query.of('Doc').where('score', undefined as unknown as number)).toThrow(/cannot be undefined/);
    expect(() => engine.query.of('Doc').limit(Number.NaN)).toThrow(/non-negative safe integer/);
    expect(() => engine.query.of('Doc').limit(-1)).toThrow(/non-negative safe integer/);
    expect(() => engine.query.of('Doc').limit(5).orderBy('score', 'desc')).toThrow(/before limit/);
    expect(() => engine.query.of('Doc').orderBy('score').after({ id: '' })).toThrow(/non-empty string id/);
    expect(() => engine.query.of('Doc').filterLocal(() => true).hops({ maxHops: 1 })).toThrow(/after filterLocal/);
    expect(() => engine.query.of('Doc').filterLocal(() => true).limit(1)).toThrow(/after filterLocal/);
    expect(engine.query.of('Doc').limit(0).first()).toBeNull();
    expect(await engine.query.of('Doc').limit(0).firstAsync()).toBeNull();

    // P2-14: filterLocal + declarative watch deduplicates post-filter results
    const localWatchDeliveries: string[][] = [];
    const lw = engine.query
      .of('Doc')
      .orderById('asc')
      .filterLocal((row) => row.fields['category'] === 'ops')
      .watch((rows) => localWatchDeliveries.push(rows.map((r) => r.id)), { minGapMs: 0 });
    expect(localWatchDeliveries).toEqual([['d3']]);
    // Updating an 'eng' row (rejected by filterLocal) must NOT re-deliver an identical ['d3'] result!
    engine.patch('d1', { score: 999 });
    engine.watches.flushSync(Date.now() + 100);
    expect(localWatchDeliveries).toEqual([['d3']]);
    lw.stop();
  });

  it('normalizes Uint8Array and Date values in where() filters and rejects Invalid Date', () => {
    const typedSchema: Schema = {
      types: {
        BlobItem: {
          fields: {
            raw: { type: 'bytes' },
            createdAt: { type: 'timestamp' },
          },
          indexes: {
            byRaw: { kind: 'value', fields: ['raw'] },
            byCreated: { kind: 'value', fields: ['createdAt'] },
          },
        },
      },
      relations: {},
    };
    const { database } = temps.open({ schema: typedSchema });
    const engine = createEarsEngine({ database });

    const bytesA = new Uint8Array([1, 2, 3, 255]);
    const bytesB = new Uint8Array([9, 8, 7]);
    const tsA = new Date(1_700_000_000_000);
    const tsB = new Date(1_700_000_500_000);

    engine.create('BlobItem', { raw: bytesA, createdAt: tsA }, 'b-a');
    engine.create('BlobItem', { raw: bytesB, createdAt: tsB }, 'b-b');

    expect(engine.query.of('BlobItem').where('raw', bytesA).ids()).toEqual(['b-a']);
    expect(engine.query.of('BlobItem').where('createdAt', { gte: new Date(1_700_000_250_000) }).ids()).toEqual(['b-b']);
    const bytes = new Uint8Array(new SharedArrayBuffer(bytesA.length));
    bytes.set(bytesA);
    const base = engine.query.of('BlobItem').whereAll([
      { op: 'eq', field: 'raw', value: bytes },
      { op: 'eq', field: 'createdAt', value: tsA },
    ]);
    bytes.fill(0);
    tsA.setTime(0);
    const exported = base.toSpec().steps![0]!;
    if (exported.kind !== 'filter' || exported.expr.op !== 'and') throw new Error('expected compound filter');
    const [binary, date] = exported.expr.filters;
    if (binary?.op !== 'eq' || date?.op !== 'eq') throw new Error('expected equality filters');
    (binary.value as Uint8Array).fill(0);
    (date.value as Date).setTime(0);
    expect(base.ids()).toEqual(['b-a']);
    expect(() => engine.query.of('BlobItem').where('createdAt', new Date('invalid'))).toThrow(/Invalid Date/);
  });

  it('supports prefix BM25F search, lazy UTF-16 SearchHighlights, projected fields, and live watchHits', async () => {
    const msgSchema: Schema = {
      types: {
        Message: {
          fields: {
            text: { type: 'string' },
            tags: { type: 'list', of: { type: 'string' }, optional: true },
            sender: { type: 'string' },
            timestamp: { type: 'integer' },
          },
          indexes: {
            fts: { kind: 'text', fields: [['text', 3], ['tags', 1]] },
          },
        },
      },
      relations: {},
    };
    const { database } = temps.open({ schema: msgSchema, buildPolicy: 'eager' });
    const engine = createEarsEngine({ database });

    const text1 = 'Hi 👋 café authentication 🚀 tokenized!';
    engine.batch((b) => {
      b.create(
        'Message',
        { text: text1, tags: ['misc', 'auth-v2'], sender: 'alice', timestamp: 1_700_000_000_000 },
        'm-1',
      );
      b.create(
        'Message',
        { text: 'Authentication only', sender: 'bob', timestamp: 1_700_000_001_000 },
        'm-2',
      );
    });

    const hits = engine.query
      .of('Message')
      .search('fts', 'auth tok', { prefix: true, requireAll: true, topK: 5 })
      .hits({ fields: ['text', 'sender'], highlights: true });
    expect(hits).toHaveLength(1);
    expect(hits[0]?.id).toBe('m-1');
    expect(hits[0]?.row?.fields['sender']).toBe('alice');
    expect(hits[0]?.row?.fields['timestamp']).toBeUndefined();
    const marks = (hits[0]?.highlights?.['text'] ?? []).map(([el, s, e]) => [el, text1.slice(s, e)]);
    expect(marks).toEqual([
      [0, 'authentication'],
      [0, 'tokenized'],
    ]);
    const tagMarks = hits[0]?.highlights?.['tags'] ?? [];
    expect(tagMarks).toHaveLength(1);
    expect(tagMarks[0]?.[0]).toBe(1);
    expect('auth-v2'.slice(tagMarks[0]![1], tagMarks[0]![2])).toBe('auth');

    // Async + fused BM25F + RecencyDecay preserves highlights
    const fused = await engine.query
      .of('Message')
      .fuse([
        [{ kind: 'bm25f', index: 'fts', query: 'auth', prefix: true, topK: 5 }, 2.0],
        [{ kind: 'recencyDecay', field: 'timestamp', nowMs: 1_700_000_002_000, halfLifeMs: 60_000 }, 1.0],
      ])
      .hitsAsync({ fields: ['text'], highlights: true });
    expect(fused).toHaveLength(2);
    expect(fused.every((h) => h.highlights !== undefined && (h.highlights['text']?.length ?? 0) > 0)).toBe(true);

    // Live watchHits with highlights updates when a matching entity is patched
    const seen: Array<Array<[number, number, number]>> = [];
    const handle = engine.query
      .of('Message')
      .search('fts', 'tok', { prefix: true, topK: 5 })
      .watchHits((hs) => seen.push(hs[0]?.highlights?.['text'] ?? []), { fields: ['text'], highlights: true, minGapMs: 0 });
    expect(seen).toHaveLength(1);
    expect(seen[0]).toHaveLength(1);

    engine.patch('m-1', { text: 'token one and token two' });
    expect(engine.watches.settled()).toBe(false);
    engine.watches.flushSync(Date.now() + 100);
    expect(seen).toHaveLength(2);
    expect(seen[1]).toHaveLength(2);
    handle.stop();
  });

  it('preserves orderBy across where().limit()/after(), scopes score across hops(), rejects non-finite/BigInt values, routes limit(0).first() through DB+observer, and supports fields on query.watch()', async () => {
    const obsEvents: Array<{ kind: string; outcome: string }> = [];
    const handle = temps.open({ schema: querySchema });
    const engine = createEarsEngine({
      database: handle.database,
      observer: {
        start(op) {
          return (res) => obsEvents.push({ kind: op.kind, outcome: res.outcome });
        },
      },
    });

    engine.batch((b) => {
      b.create('Doc', { title: 'Alpha', body: 'alpha body', score: 10, category: 'eng' }, 'd1');
      b.create('Doc', { title: 'Beta', body: 'beta body', score: 30, category: 'eng' }, 'd2');
      b.create('Doc', { title: 'Gamma', body: 'gamma body', score: 20, category: 'eng' }, 'd3');
      b.create('Doc', { title: 'Delta', body: 'delta body', score: 50, category: 'ops' }, 'd4');
      b.link('d1', 'cites', 'd2');
      b.link('d2', 'cites', 'd3');
    });

    // P1-13 (a): orderBy().where().limit() preserves orderBy instead of clobbering to id asc!
    const ordered = engine.query.of('Doc').orderBy('score', 'desc').where('category', 'eng').limit(2).ids();
    expect(ordered).toEqual(['d2', 'd3']);

    // P1-13 (b): orderBy().where().after() preserves by: 'field' + dir: 'desc'!
    const paged = engine.query
      .of('Doc')
      .orderBy('score', 'desc')
      .where('category', 'eng')
      .after({ value: 30, id: 'd2' })
      .ids();
    expect(paged).toEqual(['d3', 'd1']);

    // P1-13 (c): search().hops().limit() does NOT reverse hop order with by: 'score', dir: 'desc'!
    const hopLimitSpec = engine.query.of('Doc').search('fts', 'Alpha').hops({ relKinds: ['cites'], maxHops: 2 }).limit(2).toSpec();
    const hopSteps = hopLimitSpec.steps ?? [];
    const lastStep = hopSteps[hopSteps.length - 1];
    expect(lastStep).toEqual({ kind: 'orderSlice', by: 'input', dir: 'asc', limit: 2 });

    // P1-14 / Stage 1C: normalizeQueryValue rejects NaN, Infinity, -Infinity, and out-of-range BigInt with INVALID_ARGUMENT,
    // while accepting signed 64-bit BigInt literals cleanly.
    for (const bad of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, 1n << 63n, -(1n << 63n) - 1n]) {
      expect(() => engine.query.of('Doc').where('score', bad as unknown as number)).toThrowError(
        expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
      );
      expect(() => engine.query.of('Doc').where('score', { gte: bad as unknown as number })).toThrowError(
        expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
      );
      expect(() => engine.query.of('Doc').orderBy('score').after({ id: 'd1', value: bad })).toThrowError(
        expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
      );
    }
    expect(() => engine.query.of('Doc').where('score', 9007199254740993n)).not.toThrow();

    // P2-9: query.watch() supports optional `fields` projection on both initial and live updates!
    const projectedDeliveries: Array<Array<Record<string, unknown>>> = [];
    const projWatch = engine.query
      .of('Doc')
      .where('category', 'ops')
      .watch((rows) => projectedDeliveries.push(rows.map((r) => ({ ...r.fields }))), {
        fields: ['title'],
        minGapMs: 0,
      });
    expect(projectedDeliveries).toEqual([[{ title: 'Delta' }]]);
    engine.patch('d4', { title: 'Delta-2' });
    engine.watches.flushSync(Date.now() + 100);
    expect(projectedDeliveries).toEqual([[{ title: 'Delta' }], [{ title: 'Delta-2' }]]);
    projWatch.stop();

    // P2-8: first() / firstAsync() with .limit(0) still validates schema + notifies observer!
    const obsBefore = obsEvents.length;
    expect(engine.query.of('Doc').limit(0).first()).toBeNull();
    expect(await engine.query.of('Doc').limit(0).firstAsync()).toBeNull();
    expect(obsEvents.length - obsBefore).toBe(2);
    expect(() => engine.query.of('NoSuchType').limit(0).first()).toThrowError(
      expect.objectContaining({ code: 'UNKNOWN_TYPE' }),
    );
    await expect(engine.query.of('NoSuchType').limit(0).firstAsync()).rejects.toMatchObject({
      code: 'UNKNOWN_TYPE',
    });
  });

  it('reads names as the types of ofTypes() declare them, after ids() and hops(), and follows its rows', async () => {
    const { database } = temps.open({
      schema: {
        types: {
          Task: { fields: { title: { type: 'string' }, state: { type: 'enum', values: ['open', 'done'] } }, indexes: { words: { kind: 'text', fields: [['title', 1]] } } },
          Page: { fields: { title: { type: 'string' }, state: { type: 'number' } }, indexes: { words: { kind: 'text', fields: [['title', 1]] } } },
        },
        relations: { has: {} },
      },
    });
    const engine = createEarsEngine({ database });
    engine.create('Task', { title: 'red fish', state: 'open' }, 't1');
    engine.create('Task', { title: 'blue fish', state: 'done' }, 't2');
    engine.create('Page', { title: 'red fish', state: 2 }, 'p1');
    engine.link('t1', 'has', 'p1');
    engine.link('t1', 'has', 't2');

    const some = engine.query.ids(['t2', 'p1', 't1']);
    expect(() => some.all(['state'])).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
    const tasks = some.ofTypes(['Task']);
    expect(tasks.all(['state']).map(({ id, fields }) => [id, fields.state])).toEqual([['t2', 'done'], ['t1', 'open']]);
    expect(tasks.where('state', 'open').ids()).toEqual(['t1']);
    expect(tasks.orderBy('state', 'desc').limit(1).ids()).toEqual(['t1']);
    expect(tasks.search('words', 'blue').hits().map(({ id }) => id)).toEqual(['t2']);
    expect(engine.query.ids(['t1']).hops({ maxHops: 1 }).ofTypes(['Page']).where('state', 2).ids()).toEqual(['p1']);
    expect(some.ofTypes(['Task', 'Page']).count()).toBe(3);

    const seen: string[][] = [];
    const watch = tasks.where('state', 'open').watchIds((ids) => seen.push(ids));
    await expect.poll(() => seen).toEqual([['t1']]);
    engine.patch('t2', { state: 'open' });
    await expect.poll(() => seen).toEqual([['t1'], ['t2', 't1']]);
    watch.stop();
  });

  it('rejects cyclic values, deep nesting (> 64), and non-plain objects in normalizeQueryValue while allowing DAGs (F1)', () => {
    const handle = temps.open({ schema: querySchema });
    const engine = createEarsEngine({ database: handle.database });

    // 1. Cyclic array & cyclic object throw EarsError('INVALID_ARGUMENT') instead of RangeError.
    const cyclicArr: unknown[] = [];
    cyclicArr.push(cyclicArr);
    expect(() => engine.query.of('Doc').where('title', cyclicArr as unknown as string)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT', message: expect.stringContaining('Cyclic') }),
    );
    const cyclicObj: Record<string, unknown> = {};
    cyclicObj['self'] = cyclicObj;
    expect(() => engine.query.of('Doc').where('title', { eq: cyclicObj })).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT', message: expect.stringContaining('Cyclic') }),
    );

    // 2. Nesting depth > 64 throws EarsError('INVALID_ARGUMENT').
    let deep: unknown = 'leaf';
    for (let i = 0; i < 66; i++) {
      deep = [deep];
    }
    expect(() => engine.query.of('Doc').where('title', deep as unknown as string)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT', message: expect.stringContaining('depth') }),
    );

    // 3. Non-plain objects (Map, Set, RegExp, custom class instances, Int32Array, spoofed Date/Uint8Array,
    //    and throwing constructor getters) plus sparse/non-array `in` predicates throw INVALID_ARGUMENT.
    class CustomBox {
      readonly v = 1;
    }
    const throwingCtor = Object.create({
      get constructor(): unknown {
        throw new Error('ctor boom');
      },
    }) as unknown;
    for (const nonPlain of [
      new Map([['a', 1]]),
      new Set([1]),
      /abc/i,
      new CustomBox(),
      new Int32Array([1, 2]),
      Object.create(Date.prototype) as unknown,
      Object.create(Uint8Array.prototype) as unknown,
      Object.setPrototypeOf(new Int32Array([1, 2]), Uint8Array.prototype) as unknown,
      Object.setPrototypeOf(new DataView(new ArrayBuffer(4)), Uint8Array.prototype) as unknown,
      { ['\uD800']: 1 },
      { ['\uDC00']: 1 },
      throwingCtor,
    ]) {
      expect(() => engine.query.of('Doc').where('title', nonPlain as unknown as string)).toThrowError(
        expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
      );
      expect(() => engine.query.of('Doc').where('title', { eq: nonPlain })).toThrowError(
        expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
      );
    }
    expect(() => engine.query.of('Doc').where('title', { in: new Array(3) as unknown[] })).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
    expect(() => engine.query.of('Doc').where('title', { in: 'not-an-array' as unknown as unknown[] })).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );

    // 4. Shared non-cyclic DAG references, Uint8Array, valid Date (including cross-realm Date and reparented Uint8Array),
    //    and allowlisted primitives succeed cleanly.
    const shared = { nested: 'ok' };
    const xRealmDate = vm.runInNewContext('new Date(1700000000000)') as unknown;
    const xRealmBytes = vm.runInNewContext('new Uint8Array([3, 4])') as unknown;
    const reparentedBytes = Object.setPrototypeOf(new Uint8Array([5, 6]), Object.prototype) as unknown;
    const dagSpec = engine.query
      .of('Doc')
      .where('title', { eq: [shared, shared, new Uint8Array([1, 2]), xRealmBytes, new Date(1_700_000_000_000), xRealmDate, null, true, 42] })
      .where('title', xRealmDate as unknown as string)
      .where('title', reparentedBytes as unknown as string)
      .toSpec();
    expect(dagSpec.steps).toHaveLength(3);
  });

  it('Stage 1C: supports exact 64-bit bigint literals in WhereInput and live int64 queries', () => {
    const bigSchema: Schema = {
      types: {
        Event: {
          fields: {
            seq64: { type: 'int64' },
            label: { type: 'string' },
          },
          indexes: {
            bySeq64: { kind: 'value', fields: ['seq64'] },
          },
        },
      },
      relations: {},
    };
    const handle = temps.open({ schema: bigSchema });
    const engine = createEarsEngine({ database: handle.database });
    const bigA = 9007199254740993n; // 2^53 + 1 (not exactly representable as JS number)
    const bigB = 9007199254740995n; // 2^53 + 3
    engine.create('Event', { seq64: bigA, label: 'a' }, 'e1');
    engine.create('Event', { seq64: bigB, label: 'b' }, 'e2');

    const exact = engine.query.of('Event').where('seq64', bigA).all();
    expect(exact.map((r) => r.id)).toEqual(['e1']);
    expect(exact[0]?.fields['seq64']).toBe(bigA);

    const ranged = engine.query.of('Event').where('seq64', { gt: bigA }).all();
    expect(ranged.map((r) => r.id)).toEqual(['e2']);
  });

  it('Stage 3C: supports offset(), afterCursor(), page()/pageAsync(), preview(), rejects limit/offset + filterLocal, and emits warn.unindexedWalk', async () => {
    const schema: Schema = {
      types: {
        Msg: {
          fields: {
            threadId: { type: 'string' },
            seq: { type: 'integer' },
            text: { type: 'string' },
            note: { type: 'string', optional: true },
          },
          indexes: {
            byThreadSeq: {
              kind: 'value',
              fields: ['threadId', 'seq'],
              include: ['text'],
              previewField: ['text', 64],
            },
            ftsText: {
              kind: 'text',
              fields: [['text', 1]],
            },
          },
        },
      },
      relations: {},
    };
    const warnings: Array<{ accessPath: string; rowsScanned: number; rowsReturned: number }> = [];
    const handle = temps.open({ schema, buildPolicy: 'eager' });
    const engine = createEarsEngine({
      database: handle.database,
      warn: {
        unindexedWalk: (w) => {
          warnings.push({ accessPath: w.accessPath, rowsScanned: w.rowsScanned, rowsReturned: w.rowsReturned });
        },
      },
    });

    engine.batch((b) => {
      for (let i = 0; i < 6; i++) {
        b.create(
          'Msg',
          { threadId: 't1', seq: i, text: `msg-${i}-${'x'.repeat(120)}`, note: `n-${i}` },
          `m-${i}`,
        );
      }
    });

    // 1. offset() pagination + validation
    const sliced = engine.query.of('Msg').where('threadId', 't1').orderBy('seq', 'asc').offset(2).limit(2).ids();
    expect(sliced).toEqual(['m-2', 'm-3']);
    expect(() => engine.query.of('Msg').offset(-1)).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
    expect(() => engine.query.of('Msg').offset(1.5)).toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));
    expect(() => engine.query.of('Msg').orderBy('seq', 'asc').after({ id: 'm-0', value: 0 }).offset(1)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
    expect(() => engine.query.of('Msg').orderBy('seq', 'asc').offset(1).afterCursor('deadbeef')).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );

    // 2. limit/offset + filterLocal rejected (prevents silent under-filled pages)
    expect(() => engine.query.of('Msg').limit(2).filterLocal(() => true)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
    expect(() => engine.query.of('Msg').offset(1).filterLocal(() => true)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );

    // 3. page() / pageAsync() + afterCursor() opaque keyset pagination
    const p1 = engine.query.of('Msg').where('threadId', 't1').orderBy('seq', 'asc').limit(2).page(['seq']);
    expect(p1.rows.map((r) => r.id)).toEqual(['m-0', 'm-1']);
    expect(typeof p1.nextCursor).toBe('string');

    const p2 = await engine.query
      .of('Msg')
      .where('threadId', 't1')
      .orderBy('seq', 'asc')
      .afterCursor(p1.nextCursor!)
      .limit(2)
      .pageAsync(['seq']);
    expect(p2.rows.map((r) => r.id)).toEqual(['m-2', 'm-3']);
    expect(typeof p2.nextCursor).toBe('string');

    const p3 = engine.query
      .of('Msg')
      .where('threadId', 't1')
      .orderBy('seq', 'asc')
      .afterCursor(p2.nextCursor!)
      .limit(4)
      .page(['seq']);
    expect(p3.rows.map((r) => r.id)).toEqual(['m-4', 'm-5']);
    expect(typeof p3.nextCursor).toBe('string');

    const p4 = engine.query
      .of('Msg')
      .where('threadId', 't1')
      .orderBy('seq', 'asc')
      .afterCursor(p3.nextCursor!)
      .limit(4)
      .page(['seq']);
    expect(p4.rows).toEqual([]);
    expect(p4.nextCursor).toBeUndefined();

    expect(() => engine.query.of('Msg').afterCursor('')).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );

    // 4. preview(field, maxBytes) on covering index
    const previewed = engine.query
      .of('Msg')
      .where('threadId', 't1')
      .orderBy('seq', 'asc')
      .limit(2)
      .preview('text', 32)
      .all(['seq', 'text']);
    expect(previewed).toHaveLength(2);
    expect(String(previewed[0]?.fields['text']).length).toBeLessThanOrEqual(32);
    // A spec with a rows terminal asks for what all() does. The terminal's own previews come first.
    const cut = engine.query.of('Msg').where('threadId', 't1').orderBy('seq', 'asc').preview('text', 3);
    const rowsOf = (answer: QueryAnswer): unknown[] => ('rows' in answer ? answer.rows.map(row => row.fields) : []);
    const expected = cut.all().map(row => row.fields);
    expect(String(expected[0]?.['text'])).toHaveLength(3);
    expect(rowsOf(engine.query.raw(cut.toSpec({ kind: 'rows' })))).toEqual(expected);
    expect(rowsOf(cut.explain({ kind: 'rows' }))).toEqual(expected);
    expect(rowsOf(cut.filterLocal(() => true).explain({ kind: 'rows' }))).toEqual(expected);
    expect(cut.toSpec({ kind: 'rows', fields: ['text'], previewFields: { text: 2, threadId: 1 } }).terminal).toEqual({
      kind: 'rows', fields: ['text'], previewFields: { text: 2, threadId: 1 },
    });
    expect(cut.toSpec({ kind: 'count' }).terminal).toEqual({ kind: 'count' });
    expect(cut.toSpec().terminal).toBeUndefined();
    expect(() => engine.query.of('Msg').preview('', 32)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
    expect(() => engine.query.of('Msg').preview('text', 0)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );
    expect(() => engine.query.of('Msg').filterLocal(() => true).preview('text', 32)).toThrowError(
      expect.objectContaining({ code: 'INVALID_ARGUMENT' }),
    );

    // 5. warn.unindexedWalk: indexed queries above produced 0 warnings; unindexed filter emits on all/first/limit,
    //    while O(1) ids().where(...) does NOT emit a false positive!
    expect(warnings).toHaveLength(0);
    const unindexed = engine.query.of('Msg').where('note', 'n-3').ids();
    expect(unindexed).toEqual(['m-3']);
    expect(warnings).toHaveLength(1);
    expect(warnings[0]?.accessPath).toBe('PrimaryScan');
    expect(warnings[0]?.rowsScanned).toBe(6);
    expect(warnings[0]?.rowsReturned).toBe(1);

    // H5 regressions: `.first()` (`TypeKeyOrder`) and `.orderBy().limit()` (`TopKHeap`) still emit `unindexedWalk`,
    // whereas `ids().where()` does NOT emit a false positive!
    expect(engine.query.of('Msg').where('note', 'n-2').first()?.id).toBe('m-2');
    expect(warnings).toHaveLength(2);
    expect(engine.query.of('Msg').where('note', 'n-4').orderBy('seq', 'desc').limit(1).ids()).toEqual(['m-4']);
    expect(warnings).toHaveLength(3);
    expect(engine.query.ids(['m-0']).where('note', 'n-0').ids()).toEqual(['m-0']);
    expect(warnings).toHaveLength(3);
    // Round-2 regression: post-score `.search().where()` uses index retrieval and must NOT trigger unindexedWalk!
    expect(engine.query.of('Msg').search('ftsText', 'msg').where('note', 'n-1').ids()).toEqual(['m-1']);
    expect(warnings).toHaveLength(3);
  });
});

it('local predicates read complete rows before projection, explanation and watch deduplication', async () => {
  const { database } = temps.open({ schema: querySchema });
  const engine = createEarsEngine({ database });
  engine.create('Doc', { title: 'Report', category: 'eng', score: 1, body: 'draft' }, 'd');
  const q = engine.query.of('Doc').filterLocal(row => row.fields['score'] === 1);
  const projected = [{ id: 'd', typeName: 'Doc', trashed: false, fields: { title: 'Report' } }];
  expect(q.all(['title', 'note'])).toEqual(projected);
  expect(await q.allAsync(['title'])).toEqual(projected);
  expect(q.first(['title'])).toEqual(projected[0]);
  expect(await q.firstAsync(['title'])).toEqual(projected[0]);
  expect(q.explain({ kind: 'rows', fields: ['title'] })).toMatchObject({ rows: projected });
  expect(() => q.explain({ kind: 'count' })).toThrow(/filterLocal/);

  const seen: unknown[] = [];
  q.watch(rows => seen.push(rows), { fields: ['title'], minGapMs: 0, adaptiveMultiplier: 0 });
  engine.patch('d', { body: 'ready' });
  engine.watches.flushSync();
  expect(seen).toEqual([projected]);
  engine.patch('d', { score: 2 });
  engine.watches.flushSync();
  expect(q.explain()).toMatchObject({ rows: [] });
  engine.patch('d', { score: 1 });
  engine.watches.flushSync();
  expect(seen).toEqual([projected, [], projected]);
});

it('refuses toSpec() after filterLocal(), whose spec would match more than the query', () => {
  const { database } = temps.open({ schema: querySchema });
  const engine = createEarsEngine({ database });
  for (const id of ['a', 'b']) engine.create('Doc', { title: id, category: 'eng', score: 1, body: '' }, id);
  const docs = engine.query.of('Doc').orderById();
  const local = docs.filterLocal((row) => row.id === 'b');
  const refused = expect.objectContaining({
    code: 'INVALID_ARGUMENT',
    message: 'toSpec() cannot be called after filterLocal(): a spec cannot hold its function',
  });
  expect(() => local.toSpec()).toThrowError(refused);
  expect(() => local.toSpec({ kind: 'rows' }, true)).toThrowError(refused);

  // The query before the filter still has a spec, and a watch of the filtered one its rows.
  expect(engine.query.raw(docs.toSpec({ kind: 'ids' }))).toMatchObject({ ids: ['a', 'b'] });
  const seen: string[][] = [];
  using _watch = local.watch((rows) => { seen.push(rows.map((row) => row.id)); });
  expect(seen).toEqual([['b']]);
});

it('snapshots an explicit local projection before a read observer can change it', () => {
  const { database } = temps.open({ schema: querySchema });
  const fields = ['typo'];
  const engine = createEarsEngine({
    database,
    observer: {
      start(op) {
        if (op.kind === 'read') fields[0] = 'title';
        return () => {};
      },
    },
  });
  const query = engine.query.of('Doc').filterLocal(() => true);
  expect(() => query.explain({ kind: 'rows', fields })).toThrowError(expect.objectContaining({ code: 'UNKNOWN_FIELD' }));
  expect(fields).toEqual(['title']);
});

it('projected local filters preserve field validation across empty results and schema changes', async () => {
  const { database } = temps.open({
    schema: { types: { Doc: { fields: { title: { type: 'string' }, score: { type: 'integer' } } } }, relations: {} },
  });
  const errors: string[] = [];
  const engine = createEarsEngine({ database, onWatchError: e => errors.push(e.code) });
  const query = engine.query.of('Doc').filterLocal(row => row.fields['score'] === 1);
  const unknown = expect.objectContaining({ code: 'UNKNOWN_FIELD' });
  expect(() => query.all(['typo'])).toThrowError(unknown);
  expect(() => query.first(['typo'])).toThrowError(unknown);
  await expect(query.allAsync(['typo'])).rejects.toThrowError(unknown);
  expect(() => query.explain({ kind: 'rows', fields: ['typo'] })).toThrowError(unknown);
  expect(() => query.watch(() => {}, { fields: ['typo'] })).toThrowError(unknown);
  expect(engine.watches.activeCount).toBe(0);

  engine.create('Doc', { title: 'Report', score: 1 }, 'd');
  const seen: unknown[] = [];
  const handle = query.watch(rows => seen.push(rows[0]?.fields), {
    fields: ['title'], minGapMs: 0, adaptiveMultiplier: 0,
  });
  engine.admin.renameField('Doc', 'title', 'subject');
  engine.watches.flushSync();
  expect(seen).toEqual([{ title: 'Report' }]);
  expect(errors).toEqual(['UNKNOWN_FIELD']);
  expect(handle.active).toBe(false);
});

it('filters and watches full strings before projecting UTF-8 previews', async () => {
  const { database } = temps.open({ schema: querySchema });
  const engine = createEarsEngine({ database });
  engine.create('Doc', { title: 'a🌲:public', category: 'eng', score: 1, body: '日本語' }, 'd');
  const base = engine.query.of('Doc');
  const q = base.preview('title', 4).preview('body', 6).filterLocal(row => String(row.fields['title']).endsWith('public'));
  const expected = [{ id: 'd', typeName: 'Doc', trashed: false, fields: { title: 'a', score: 1, body: '日本' } }];
  expect(q.all(['score'])).toEqual(expected);
  expect(await q.allAsync(['score'])).toEqual(expected);
  expect(q.first()).toEqual(base.preview('title', 4).preview('body', 6).first());
  expect(q.explain({ kind: 'rows', fields: ['score'], previewFields: { title: 4, body: 6 } }))
    .toMatchObject({ rows: expected });
  expect(() => q.explain({ kind: 'rows', previewFields: { score: 1 } }))
    .toThrowError(expect.objectContaining({ code: 'INVALID_ARGUMENT' }));

  const seen: unknown[] = [];
  const handle = q.watch(rows => seen.push(rows), { fields: ['score'], minGapMs: 0, adaptiveMultiplier: 0 });
  for (const title of ['a🌲:draft', 'a🌲:public', 'a🌲:also-public']) {
    engine.patch('d', { title });
    engine.watches.flushSync();
  }
  handle.stop();
  expect(seen).toEqual([expected, [], expected]);
});

it('slices literal and traversal results in their original order across pages', async () => {
  const { database } = temps.open({ schema: querySchema });
  const e = createEarsEngine({ database });
  e.batch(b => {
    for (const id of ['a', 'z', 'b']) b.create('Doc', { title: id, category: 'eng', score: 1, body: id }, id);
    b.link('z', 'cites', 'b');
    b.link('b', 'cites', 'a');
  });
  const seed = e.query.ids(['z']);
  const graph = { relKinds: ['cites'], dir: 'out' as const, maxHops: 3 };
  const literals = e.query.ids(['z', 'b', 'z', 'a']).where('score', 1);
  const path = seed.shortestPath('a', graph);
  const hops = seed.hops({ ...graph, minHops: 1 });
  expect(literals.ids()).toEqual(['z', 'b', 'z', 'a']);
  expect(path.ids()).toEqual(['z', 'b', 'a']);
  expect(hops.ids()).toEqual(['b', 'a']);
  for (const q of [literals, path, hops]) {
    const ids = q.all().map(row => row.id);
    expect(q.first()?.id).toBe(ids[0]);
    expect((await q.firstAsync())?.id).toBe(ids[0]);
    expect(q.limit(2).ids()).toEqual(ids.slice(0, 2));
    expect(q.offset(1).limit(2).ids()).toEqual(ids.slice(1, 3));
    expect(q.orderById().limit(2).ids()).toEqual([...ids].sort().slice(0, 2));
    const first = q.limit(1).page();
    expect(first.rows.map(row => row.id)).toEqual(ids.slice(0, 1));
    expect(q.afterCursor(first.nextCursor!).ids()).toEqual(ids.slice(1));
  }
});

it('first() after filterLocal() stops at the first match, and reads all rows only when it must', async () => {
  const { database } = temps.open({ schema: querySchema });
  const engine = createEarsEngine({ database });
  engine.batch(b => {
    for (let i = 0; i < 300; i++) b.create('Doc', { title: `t${i}`, body: '', category: 'x', score: i }, `d${999 - i}`);
  });
  let fetched: number[] = [];
  const count = (answer: QueryAnswer): QueryAnswer => {
    if (answer.kind === 'rows') fetched.push(answer.rows.length);
    return answer;
  };
  const { query, queryAsync } = database;
  database.query = spec => count(query.call(database, spec));
  database.queryAsync = async (spec, options) => count(await queryAsync.call(database, spec, options));

  let tested = 0;
  const from = (score: number) => (row: EntityRow): boolean => {
    tested += 1;
    return Number(row.fields['score']) >= score;
  };
  const docs = engine.query.of('Doc');
  const cases = [
    { query: docs.orderBy('score'), score: 10, id: 'd989', fetched: [64], tested: 11 },
    { query: docs.orderBy('score').where('category', 'x'), score: 63, id: 'd936', fetched: [64], tested: 64 },
    { query: docs.orderBy('score'), score: 100, id: 'd899', fetched: [64, 300], tested: 64 + 101 },
    { query: docs.orderBy('score'), score: 300, id: undefined, fetched: [64, 300], tested: 64 + 300 },
    { query: docs.orderBy('score', 'desc').where('score', { gte: 290 }), score: 300, id: undefined, fetched: [10], tested: 10 },
    // Without an order the first row is the first that all() returns, which a limit would change.
    { query: docs, score: 10, id: 'd989', fetched: [300], tested: 11 },
  ];
  for (const expected of cases) {
    const filtered = expected.query.filterLocal(from(expected.score));
    for (const run of [() => filtered.first(['title']), () => filtered.firstAsync(['title'])]) {
      fetched = [];
      tested = 0;
      const row = await run();
      expect({ id: row?.id, fetched, tested }).toEqual({ id: expected.id, fetched: expected.fetched, tested: expected.tested });
      if (row) expect(Object.keys(row.fields)).toEqual(['title']);
      expect(filtered.all()[0]?.id).toBe(expected.id);
    }
  }
});

it('stops any async query when its signal aborts, and leaves no listener on the signal', async () => {
  const errorCodes: unknown[] = [];
  const engine = createEarsEngine({
    database: temps.open({ schema: querySchema }).database,
    observer: { start: () => result => { errorCodes.push(result.errorCode); } },
  });
  engine.create('Doc', { title: 'a', body: 'a', category: 'x', score: 1 }, 'a');
  const docs = engine.query.of('Doc');
  const queries: Record<string, (opts?: AsyncQueryOptions) => Promise<unknown>> = {
    all: opts => docs.allAsync(undefined, opts),
    allFields: opts => docs.allAsync(['title'], opts),
    allLocal: opts => docs.filterLocal(() => true).allAsync(undefined, opts),
    page: opts => docs.limit(1).pageAsync(['title'], opts),
    first: opts => docs.firstAsync(['title'], opts),
    firstLocal: opts => docs.filterLocal(() => true).firstAsync(undefined, opts),
    ids: opts => docs.idsAsync(opts),
    hits: opts => docs.search('searchIdx', 'a').hitsAsync({ fields: ['title'], ...opts }),
    count: opts => docs.countAsync(opts),
    exists: opts => docs.existsAsync(opts),
    sum: opts => docs.sumAsync('score', opts),
    minMax: opts => docs.minMaxAsync('score', opts),
    groupBy: opts => docs.groupByAsync('category', opts),
    groupCounts: opts => docs.groupCountsAsync('category', opts),
    degrees: opts => docs.degreesAsync({ dir: 'both', ...opts }),
    graphGroups: opts => docs.leiden().graphGroupsAsync(opts),
    graphTopo: opts => docs.topoSort().graphTopoAsync(opts),
    graphPpr: opts => docs.ppr([['a', 1]]).graphPprAsync(opts),
    raw: opts => engine.query.rawAsync(docs.toSpec({ kind: 'count' }), opts),
  };
  const reason = new Error('the user typed on');
  for (const [name, run] of Object.entries(queries)) {
    const { signal } = new AbortController();
    expect([name, await run({ signal })]).toEqual([name, await run()]);
    expect(getEventListeners(signal, 'abort')).toEqual([]);

    errorCodes.length = 0;
    const aborted = AbortSignal.abort(reason);
    await expect(run({ signal: aborted }), name).rejects.toMatchObject({ name: 'EarsError', code: 'CANCELLED', cause: reason });
    expect(errorCodes).toEqual(['CANCELLED']);
    expect(getEventListeners(aborted, 'abort')).toEqual([]);

    await expect(run({ singal: signal } as AsyncQueryOptions), name).rejects.toMatchObject({
      code: 'INVALID_ARGUMENT',
      message: expect.stringMatching(/unknown key 'singal' in .* did you mean 'signal'/) as string,
    });
  }
});
