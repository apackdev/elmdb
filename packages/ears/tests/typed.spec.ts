import { afterEach, describe, expect, it } from 'vitest';
import {
  asEntityId,
  createEarsEngine,
  defineEars,
  type DecodedValue,
  type EARS,
  type EarsSchemaShape,
  type Schema,
} from '../src/index.ts';
import { createTemporaryDatabases } from '../src/database/index.ts';

interface WorkspaceSchema extends EarsSchemaShape {
  readonly entities: {
    readonly Project: { readonly name: string; readonly archived?: boolean };
    readonly Issue: { readonly title: string; readonly points: number; readonly projectId?: EARS.EntityId<'Project'> };
  };
  readonly relations: 'belongsTo' | 'dependsOn';
}

const runtimeSchema: Schema = {
  types: {
    Project: {
      fields: {
        name: { type: 'string' },
        archived: { type: 'boolean', optional: true },
      },
    },
    Issue: {
      fields: {
        title: { type: 'string' },
        points: { type: 'integer' },
        projectId: { type: 'ref', to: ['Project'], optional: true },
      },
    },
  },
  relations: {
    belongsTo: {
      cardinality: 'manyToOne',
      endpoints: [{ source: 'Issue', target: 'Project' }],
    },
    dependsOn: {
      cardinality: 'manyToMany',
      endpoints: [{ source: 'Issue', target: 'Issue' }],
    },
  },
};

const temps = createTemporaryDatabases();

afterEach(() => {
  temps.disposeAll();
});

describe('@elmdb/ears defineEars typed facade', () => {
  it('enforces entity shapes, branded IDs, and relation kinds end-to-end', () => {
    const { database } = temps.open({ schema: runtimeSchema });
    const engine = createEarsEngine({ database });
    const typed = defineEars<WorkspaceSchema>(() => engine);

    const projId: EARS.EntityId<'Project'> = typed.create('Project', { name: 'elmdb v2' }, 'proj-1');
    const issueId: EARS.EntityId<'Issue'> = typed.create(
      'Issue',
      { title: 'Rewrite EARS', points: 5, projectId: projId },
      'iss-1',
    );
    typed.link(issueId, 'belongsTo', projId);

    const row = typed.get(issueId);
    expect(row).not.toBeNull();
    const title: string = row!.fields.title;
    const points: number = row!.fields.points;
    expect(title).toBe('Rewrite EARS');
    expect(points).toBe(5);

    const queried = typed.query.of('Issue').where('points', { gte: 5 }).all();
    expect(queried).toHaveLength(1);
    expect(queried[0]?.fields.title).toBe('Rewrite EARS');

    typed.patch(issueId, { points: 8 });
    expect(typed.get(issueId)?.fields.points).toBe(8);

    const explicitId = asEntityId<'Project'>('proj-1');
    expect(typed.query.ids([explicitId]).first()?.fields.name).toBe('elmdb v2');

    typed.batch((b) => {
      const slot = b.create('Issue', { title: 'Docs', points: 2 }, 'iss-2');
      b.patch(slot, { points: 3 });
      b.link(slot, 'dependsOn', issueId);
    });
    expect(typed.get(asEntityId<'Issue'>('iss-2'))?.fields.points).toBe(3);
    expect(typed.getEdges(asEntityId<'Issue'>('iss-2'), { relKind: 'dependsOn', dir: 'out' })).toHaveLength(1);

    // P1-11: Distributive TypedEntityRow union narrowing on ofTypes
    const mixed = typed.query.ofTypes(['Project', 'Issue']).all();
    let seenIssuePoints = 0;
    for (const entry of mixed) {
      if (entry.typeName === 'Issue') {
        seenIssuePoints += entry.fields.points;
      } else {
        expect(typeof entry.fields.name).toBe('string');
      }
    }
    expect(seenIssuePoints).toBe(11);
    expect(typed.admin().stats().typeCounts['Issue']).toBe(2);
    expect(typed.watches().settled()).toBe(true);

    // Typed transactWithReceipt + counters + lastCommit + getField + upsert
    const beforeSeq = typed.lastCommit();
    const receipt = typed.transactWithReceipt(() => {
      expect(typed.nextCounter('ISS')).toBe(1);
      typed.setCounter('ISS', 10);
      expect(typed.getCounter('ISS')).toBe(10);
      return typed.nextCounter('ISS');
    });
    expect(receipt.value).toBe(11);
    expect(typeof receipt.seq).toBe('number');
    expect(receipt.seq).toBeGreaterThan(beforeSeq);
    expect(typed.lastCommit()).toBe(receipt.seq);
    expect(typed.getCounter('ISS')).toBe(11);
    expect(typed.getField(issueId, 'points')).toBe(8);
    typed.upsert('Issue', { id: issueId, points: 4 });
    expect(typed.getField(issueId, 'points')).toBe(4);
    typed.batch((b) => {
      b.upsert('Issue', { id: 'raw-issue-id', title: 'Upserted', points: 5 });
    });
    expect(typed.getEdges(issueId, { relKind: 'belongsTo', targetId: projId })).toHaveLength(1);

    // Stage 3C: runtime `typed.watch(read, heard)` + `[Symbol.dispose]()`
    const watchedCounts: number[] = [];
    const tw = typed.watch(
      () => typed.query.of('Issue').count(),
      (n) => watchedCounts.push(n),
    );
    typed.watches().flushSync();
    expect(watchedCounts).toEqual([3]);
    typed.create('Issue', { title: 'Watched', points: 1 });
    typed.watches().flushSync();
    expect(watchedCounts).toEqual([3, 4]);
    tw[Symbol.dispose]();
    typed.create('Issue', { title: 'After stop', points: 1 });
    typed.watches().flushSync();
    expect(watchedCounts).toEqual([3, 4]);

    // Compile-time negative checks (verified by tsc during `npm run typecheck:ears`):
    const _typeChecks = (): void => {
      // @ts-expect-error raw unbranded string is rejected where EARS.EntityId is required
      typed.get('proj-1');
      // @ts-expect-error wrong branded entity id passed to typed.patch
      typed.patch(projId, { points: 1 });
      // The type name alone decides which IDs fit: an ID of another type is refused even when every field would fit both.
      // @ts-expect-error a Project ID is not an Issue ID
      typed.upsert('Issue', { id: projId });
      // @ts-expect-error a Project ID is not an Issue ID
      typed.create('Issue', { title: 'x', points: 1 }, projId);
      typed.upsert('Project', { id: projId });
      typed.upsert('Issue', { id: 'raw' });
      typed.batch((b) => {
        // @ts-expect-error a Project ID is not an Issue ID
        b.upsert('Issue', { id: projId });
        // @ts-expect-error a Project ID is not an Issue ID
        b.create('Issue', { title: 'x', points: 1 }, projId);
      });
      // @ts-expect-error unknown relation kind rejected in typed.getEdges
      typed.getEdges(issueId, { relKind: 'nonexistentRel' });
      // @ts-expect-error raw unbranded string rejected as targetId in typed.getEdges
      typed.getEdges(issueId, { targetId: 'raw-id' });
      // @ts-expect-error unknown relation kind
      typed.link(issueId, 'nonexistentRel', projId);
      // @ts-expect-error unknown entity type
      typed.query.of('UnknownType');
      typed.batch((b) => {
        const pSlot = b.create('Project', { name: 'P' });
        // @ts-expect-error Issue field rejected on Project TypedBatchSlot
        b.unset(pSlot, ['points']);
      });

      // P2-17 + Stage 3C: Interface entity shapes (no implicit index signature) work with defineEars<T>,
      // static tuple projections preserve requiredness (`title: string`, optional `notes?: string`),
      // and dynamic field arrays yield `PartialProjectedEntityRow`!
      interface InterfaceTask {
        title: string;
        points: number;
        notes?: string;
      }
      interface InterfaceSchema {
        entities: {
          Task: InterfaceTask;
        };
      }
      const ifaceTyped = defineEars<InterfaceSchema>(() => engine);
      const projected = ifaceTyped.query.of('Task').all(['title', 'notes']);
      const requiredTitle: string = projected[0]!.fields.title;
      const optionalNotes: string | undefined = projected[0]!.fields.notes;
      void requiredTitle;
      void optionalNotes;
      // @ts-expect-error unprojected field `points` is omitted from ProjectedEntityRow
      void projected[0]?.fields.points;
      // @ts-expect-error unknown field name is rejected on field-typed QueryBuilder
      ifaceTyped.query.of('Task').where('nonexistent', 'x');
      // @ts-expect-error unknown field name is rejected on orderBy
      ifaceTyped.query.of('Task').orderBy('nonexistent');
      // @ts-expect-error unknown field name is rejected on preview
      ifaceTyped.query.of('Task').preview('nonexistent', 64);
      const dynamicFields: readonly (keyof InterfaceTask)[] = ['title'];
      const dynProjected = ifaceTyped.query.of('Task').first(dynamicFields);
      // @ts-expect-error dynamic field projection yields Partial fields (title may be undefined)
      const _mustNotBeNonNull: string = dynProjected!.fields.title;
      void _mustNotBeNonNull;
      // M10 regression: a tuple containing a union-typed key, open-ended rest spread, or wide `string` degrades to Partial!
      const unionKey = ('title' as 'title' | 'points');
      const unionProjected = ifaceTyped.query.of('Task').all([unionKey]);
      // @ts-expect-error union tuple key degrades to Partial (title may be undefined)
      const _unionTitle: string = unionProjected[0]!.fields.title;
      void _unionTitle;
      const openRest = ifaceTyped.query.of('Task').all(['title', ...dynamicFields]);
      // @ts-expect-error open-ended rest tuple degrades to Partial (points may be undefined)
      const _openPoints: number = openRest[0]!.fields.points;
      void _openPoints;
      // H7 regression: unknown field name is rejected on QueryBuilder.watch()
      // @ts-expect-error unknown field name is rejected on watch()
      ifaceTyped.query.of('Task').watch(() => {}, { fields: ['nonexistent'] });
      const typedWatch = ifaceTyped.watch(
        () => ifaceTyped.query.of('Task').count(),
        (count: number, commit: number) => {
          void count;
          void commit;
        },
      );
      typedWatch[Symbol.dispose]();
    };
    expect(typeof _typeChecks).toBe('function');
  });

  it('compiles the calls that can work, and not those that always fail', () => {
    interface Shape {
      entities: {
        Task: {
          title: string;
          state: 'open' | 'done';
          size: number;
          serial: bigint;
          done: boolean;
          due?: Date;
          hash?: Uint8Array;
          tags?: string[];
          sizes?: number[];
          extra?: { depth: number };
          anything?: unknown;
          parent?: EARS.EntityId<'Task'> | null;
        };
        Note: { title: number };
      };
    }
    const schema: Schema = {
      types: {
        Task: {
          fields: {
            title: { type: 'string' },
            state: { type: 'enum', values: ['open', 'done'] },
            size: { type: 'integer' },
            serial: { type: 'int64' },
            done: { type: 'boolean' },
            due: { type: 'timestamp', optional: true },
            hash: { type: 'bytes', optional: true },
            tags: { type: 'list', of: { type: 'string' }, optional: true },
            sizes: { type: 'list', of: { type: 'integer' }, optional: true },
            extra: { type: 'object', optional: true },
            anything: { type: 'any', optional: true },
            parent: { type: 'ref', to: ['Task'], optional: true, nullable: true },
          },
        },
        Note: { fields: { title: { type: 'integer' } } },
      },
      relations: {},
    };
    const { database } = temps.open({ schema });
    const engine = createEarsEngine({ database });
    const typed = defineEars<Shape>(() => engine);
    const due = new Date(5);
    const id = typed.create('Task', { title: 'a', state: 'open', size: 1, serial: 1n, done: false });
    typed.patch(id, { due, hash: new Uint8Array([1]), tags: ['x'], sizes: [1], extra: { depth: 1 }, anything: 'any', parent: id });

    const tasks = typed.query.of('Task');
    const some: string = 'a';
    const accepted = [
      tasks.where('title', some), tasks.where('title', { gte: 'a', startsWith: 'a', contains: 'a', regex: 'a', in: ['a', null] }),
      tasks.where('state', 'open'), tasks.where('state', { ne: 'done', gt: some, startsWith: 'o' }),
      tasks.where('size', 1), tasks.where('size', { eq: 1n, gt: 0.5 }),
      tasks.where('serial', 1n), tasks.where('serial', { lte: 1 }),
      tasks.where('done', false), tasks.where('done', { lt: true }),
      tasks.where('due', due), tasks.where('due', 5), tasks.where('due', { gte: 5n, lte: { ms: 5, ns: 0 } }),
      tasks.where('hash', new Uint8Array([1])), tasks.where('hash', { eq: [1] }),
      tasks.where('tags', { eq: ['x'], contains: 'x', regex: 'x' }), tasks.where('sizes', { in: [[1]] }),
      tasks.where('extra', { eq: { depth: 1 } }),
      tasks.where('anything', 'any'), tasks.where('anything', { gte: 'any', contains: 'n' }),
      tasks.where('parent', id), tasks.where('parent', { eq: 'Task-1' }), tasks.where('parent', { ne: null, isNull: false }),
    ];
    expect(accepted.map(query => query.count())).toEqual(accepted.map(() => 1));
    expect(tasks.where('title', null).count()).toBe(0);

    const refused: Array<() => unknown> = [
      // @ts-expect-error a string is no title of a note
      () => typed.query.of('Note').where('title', 'a').count(),
      // @ts-expect-error
      () => tasks.where('title', 1).count(),
      // @ts-expect-error
      () => tasks.where('size', 'a').count(),
      // @ts-expect-error
      () => tasks.where('size', { in: [1, 'a'] }).count(),
      // @ts-expect-error
      () => tasks.where('size', { gt: 'a' }).count(),
      // @ts-expect-error
      () => tasks.where('size', { startsWith: '1' }).count(),
      // @ts-expect-error
      () => tasks.where('done', 1).count(),
      // @ts-expect-error
      () => tasks.where('due', '1970-01-01').count(),
      // @ts-expect-error
      () => tasks.where('hash', 'a').count(),
      // @ts-expect-error
      () => tasks.where('hash', { lt: new Uint8Array([1]) }).count(),
      // @ts-expect-error
      () => tasks.where('tags', 'x').count(),
      // @ts-expect-error
      () => tasks.where('tags', { eq: 'x' }).count(),
      // @ts-expect-error
      () => tasks.where('tags', { gt: ['x'] }).count(),
      // @ts-expect-error
      () => tasks.where('tags', { startsWith: 'x' }).count(),
      // @ts-expect-error
      () => tasks.where('sizes', { contains: '1' }).count(),
      // @ts-expect-error
      () => tasks.where('extra', { eq: 'x' }).count(),
      // @ts-expect-error
      () => tasks.where('parent', 1).count(),
      // @ts-expect-error a required field
      () => typed.unset(id, ['title']),
      // @ts-expect-error a required field
      () => typed.batch(b => { b.unset(id, ['due', 'size']); }),
      // @ts-expect-error a required field
      () => typed.create('Task', { title: undefined, state: 'open', size: 1, serial: 1n, done: false }),
      // @ts-expect-error a promise, if only sometimes
      () => typed.transact(() => (some === 'a' ? Promise.resolve(1) : 1)),
      // @ts-expect-error a promise, if only sometimes
      () => typed.read(() => (some === 'a' ? { then: () => {} } as PromiseLike<number> : 1)),
      // @ts-expect-error
      () => typed.transactWithReceipt(async () => 1),
    ];
    for (const call of refused) expect(call, String(call)).toThrow(/expects|needs text|unset required|missing required|synchronous/);

    // `undefined` counts as left out.
    const maybe: { tags?: string[] | undefined } = {};
    typed.patch(id, { due: undefined, tags: maybe.tags });
    typed.upsert('Task', { id, due: undefined, title: undefined, size: 2 });
    typed.batch(b => {
      b.patch(id, { hash: undefined });
      b.upsert('Task', { id, tags: undefined });
      b.create('Task', { title: 'b', state: 'open', size: 1, serial: 1n, done: true, due: undefined }, 'b');
    });
    expect(typed.get(id)?.fields).toMatchObject({ title: 'a', size: 2, due, hash: new Uint8Array([1]), tags: ['x'] });
    expect(typed.get(asEntityId<'Task'>('b'))?.fields).not.toHaveProperty('due');
    typed.unset(id, ['due', 'tags']);
    typed.batch(b => { b.unset(id, ['parent']); });
    expect(typed.get(id)?.fields).not.toHaveProperty('due');

    // What a callback without a promise returns keeps its type.
    const one: 1 = typed.transact(() => 1 as const);
    const looselyTyped: any = JSON.parse('2');
    const two: number = typed.read(() => looselyTyped);
    expect([one, two]).toEqual([1, 2]);
  });

  it('gives back IDs and values with the types that went in', async () => {
    const { database } = temps.open({ schema: runtimeSchema });
    const typed = defineEars<WorkspaceSchema>(() => createEarsEngine({ database }));
    const project = typed.create('Project', { name: 'elmdb' });
    const issue = typed.create('Issue', { title: 'Types', points: 5, projectId: project });
    typed.link(issue, 'belongsTo', project);
    const issues = typed.query.of('Issue');

    // Each of these is used where only an ID of that type is accepted, with no cast.
    const points: number[] = issues.ids().map((id) => typed.get(id)!.fields.points);
    points.push(...(await issues.idsAsync()).map((id) => typed.getField(id, 'points')!));
    const edge = typed.getEdges(issue, { relKind: 'belongsTo' })[0]!;
    typed.unlink(edge.sourceId, edge.relKind, edge.targetId);
    expect(typed.getEdges(issue)).toEqual([]);
    typed.link(edge.sourceId, edge.relKind, edge.targetId);
    for (const { id, score, row } of issues.recency('points', { nowMs: 5, halfLifeMs: 1 }).hits({ fields: ['title'] })) {
      typed.patch(id, { points: score * 5 });
      const title: string | undefined = row!.fields.title;
      expect([id, title]).toEqual([issue, 'Types']);
    }
    for (const [name, ids] of issues.groupBy('title')) {
      const title: string | null = name;
      expect([title, typed.get(ids[0]!)!.fields.points]).toEqual(['Types', 5]);
    }
    const { min, max }: { min: number | null; max: number | null } = issues.minMax('points');
    const counts: Array<[number | null, number]> = issues.groupCounts('points');
    const degrees: Array<[EARS.EntityId<'Issue'>, number]> = issues.degrees({ dir: 'out' });
    expect({ points, min, max, counts, degrees }).toEqual({ points: [5, 5], min: 5, max: 5, counts: [[5, 1]], degrees: [[issue, 1]] });

    const _typeChecks = (): void => {
      // @ts-expect-error an Issue ID is not a Project ID
      typed.patch<'Project'>(issues.ids()[0]!, { name: 'x' });
      // @ts-expect-error points are numbers
      const _text: string | null = issues.minMax('points').min;
      void _text;
      issues.watchIds((ids) => { typed.patch(ids[0]!, { points: 1 }); });
      issues.watchHits((hits) => { typed.patch(hits[0]!.id, { points: 1 }); });
      // A hop can reach any type, so its IDs carry none.
      const reached: string[] = issues.hops({ relKinds: ['belongsTo'], maxHops: 1 }).ids();
      void reached;
    };
    expect(typeof _typeChecks).toBe('function');
  });

  it('decodes a branded primitive to its own type, so that an ID read from a field is an ID', () => {
    type Same<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
    type Email = string & { readonly __brand: 'Email' };
    type Cents = number & { readonly __brand: 'Cents' };
    type Flag = boolean & { readonly __brand: 'Flag' };
    type Serial = bigint & { readonly __brand: 'Serial' };
    // `tsc` checks these: a line whose type differs from the expected one doesn't compile.
    const same: true[] = [
      true satisfies Same<DecodedValue<EARS.EntityId<'Project'>>, EARS.EntityId<'Project'>>,
      true satisfies Same<DecodedValue<Email>, Email>,
      true satisfies Same<DecodedValue<Cents>, Cents>,
      true satisfies Same<DecodedValue<Flag>, Flag>,
      // A stored Int64 comes back as a number when one can hold it, and a number has no brand of a bigint.
      true satisfies Same<DecodedValue<Serial>, number | bigint>,
      true satisfies Same<DecodedValue<Email | Cents | Date | bigint | null | undefined>, Email | Cents | Date | number | bigint | null | undefined>,
      true satisfies Same<DecodedValue<'open' | 'done' | (string & {})>, 'open' | 'done' | (string & {})>,
      true satisfies Same<DecodedValue<`t-${number}`>, `t-${number}`>,
      true satisfies Same<DecodedValue<Email[]>, readonly Email[]>,
      true satisfies Same<DecodedValue<{ to: Email; at?: Date }>, { readonly to: Email; readonly at?: Date }>,
      true satisfies Same<DecodedValue<unknown>, unknown>,
      true satisfies Same<DecodedValue<never>, never>,
    ];
    expect(same.every((held) => held)).toBe(true);

    const { database } = temps.open({ schema: runtimeSchema });
    const typed = defineEars<WorkspaceSchema>(() => createEarsEngine({ database }));
    const project = typed.create('Project', { name: 'elmdb' });
    const issue = typed.create('Issue', { title: 'Types', points: 5, projectId: project });
    // Each read gives an ID that the typed calls take, with no cast.
    const read: Array<EARS.EntityId<'Project'> | null | undefined> = [
      typed.get(issue)!.fields.projectId,
      typed.getField(issue, 'projectId'),
      typed.query.of('Issue').first()!.fields.projectId,
    ];
    for (const id of read) expect(typed.get(id!)!.fields.name).toBe('elmdb');
    typed.link(issue, 'belongsTo', typed.get(issue)!.fields.projectId!);
    const text: string = typed.get(issue)!.fields.projectId!;
    expect(text.toUpperCase()).toBe(project.toUpperCase());
  });

  it('Stack 4: derives TypedEntityRow fields from DecodedValue and matches runtime Date / Uint8Array / BigInt decoding', () => {
    const richSchema: Schema = {
      types: {
        BlobDoc: {
          fields: {
            createdAt: { type: 'timestamp' },
            payload: { type: 'bytes' },
            big: { type: 'int64' },
            meta: { type: 'object', optional: true },
          },
        },
      },
      relations: {},
    };
    interface RichSchemaShape {
      entities: {
        BlobDoc: {
          createdAt: Date;
          payload: Uint8Array;
          big: bigint;
          meta?: { at: Date; raw: Uint8Array };
        };
      };
    }
    const { database } = temps.open({ schema: richSchema });
    const engine = createEarsEngine({ database });
    const rich = defineEars<RichSchemaShape>(() => engine);

    const createdAt = new Date(1_700_000_000_000);
    const payload = new Uint8Array([1, 2, 3, 255]);
    const big = (1n << 60n) + 9n;
    const id = rich.create('BlobDoc', { createdAt, payload, big, meta: { at: createdAt, raw: payload } }, 'bd-1');

    const row = rich.get(id);
    expect(row).not.toBeNull();
    // Compile-time type equality check against DecodedValue output
    const _dateCheck: Date = row!.fields.createdAt;
    const _bytesCheck: Uint8Array = row!.fields.payload;
    const _bigCheck: number | bigint = row!.fields.big;
    const _nestedDate: Date | undefined = row!.fields.meta?.at;
    const _nestedBytes: Uint8Array | undefined = row!.fields.meta?.raw;
    void [_dateCheck, _bytesCheck, _bigCheck, _nestedDate, _nestedBytes];

    // Runtime fidelity check
    expect(row!.fields.createdAt).toBeInstanceOf(Date);
    expect(row!.fields.createdAt.getTime()).toBe(createdAt.getTime());
    expect(row!.fields.payload).toBeInstanceOf(Uint8Array);
    expect(Array.from(row!.fields.payload)).toEqual([1, 2, 3, 255]);
    expect(row!.fields.big).toBe(big);
    expect(row!.fields.meta?.at).toBeInstanceOf(Date);
    expect(row!.fields.meta?.raw).toBeInstanceOf(Uint8Array);

    const queried = rich.query.of('BlobDoc').where('createdAt', createdAt).where('payload', payload).all();
    expect(queried).toHaveLength(1);
    expect(queried[0]?.fields.createdAt).toBeInstanceOf(Date);
    expect(queried[0]?.fields.payload).toBeInstanceOf(Uint8Array);
  });
});
