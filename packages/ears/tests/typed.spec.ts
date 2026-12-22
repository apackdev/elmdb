import { afterEach, describe, expect, it } from 'vitest';
import {
  asEntityId,
  createEarsEngine,
  defineEars,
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
      // @ts-expect-error wrong branded entity id rejected by typed.upsert (prevents TYPE_MISMATCH at compile time)
      typed.upsert('Issue', { id: projId, points: 1 });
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
