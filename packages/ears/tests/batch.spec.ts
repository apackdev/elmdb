import { afterEach, describe, expect, it } from 'vitest';
import { createEarsEngine, defineEars, type EARS, type EarsSchemaShape, type Schema } from '../src/index.ts';
import { createTemporaryDatabases } from '../src/database/index.ts';

const schema: Schema = {
  types: {
    Note: {
      fields: {
        title: { type: 'string' },
        body: { type: 'object', optional: true },
      },
    },
  },
  relations: {
    links: { endpoints: [{ source: 'Note', target: 'Note' }] },
    cites: { endpoints: [{ source: 'Note', target: 'Note' }] },
  },
};

interface NoteSchema extends EarsSchemaShape {
  readonly entities: { readonly Note: { readonly title: string; readonly body?: object } };
  readonly relations: 'links' | 'cites';
}

const temps = createTemporaryDatabases();

afterEach(() => {
  temps.disposeAll();
});

function linkedNotes() {
  const engine = createEarsEngine({ database: temps.open({ schema }).database });
  engine.batch((b) => {
    for (const id of ['a', 'b', 'c']) b.create('Note', { title: id }, id);
    b.link('a', 'links', 'b').link('a', 'links', 'c').link('a', 'cites', 'b').link('b', 'links', 'a');
  });
  const edges = (): string[] =>
    engine.getEdges('a', { dir: 'both' }).map((e) => `${e.sourceId}-${e.relKind}-${e.targetId}`).sort();
  return { engine, edges };
}

describe('batches', () => {
  it('write the values each call was given, not what the caller changed them to later', () => {
    const engine = createEarsEngine({ database: temps.open({ schema }).database });
    engine.batch((b) => {
      const fields = { title: '', body: { step: 0 } };
      for (const step of [1, 2, 3]) {
        fields.title = `note ${step}`;
        fields.body.step = step;
        b.create('Note', fields, `n-${step}`);
      }
      const patch: Record<string, unknown> = { title: 'patched' };
      b.patch('n-1', patch);
      patch['title'] = 'changed after the call';
    });
    expect(engine.query.of('Note').ids()).toHaveLength(3);
    expect(engine.get('n-1')?.fields).toEqual({ title: 'patched', body: { step: 1 } });
    expect(engine.get('n-2')?.fields).toEqual({ title: 'note 2', body: { step: 2 } });
    expect(engine.get('n-3')?.fields).toEqual({ title: 'note 3', body: { step: 3 } });
  });
});

describe('unlink', () => {
  it('throws on a missing or undefined argument and removes nothing', () => {
    const { engine, edges } = linkedNotes();
    const before = edges();
    const unset = undefined as unknown as string;
    const loose = engine as unknown as { unlink(...args: unknown[]): unknown; unlinkAll(...args: unknown[]): unknown };
    const refused = expect.objectContaining({ code: 'INVALID_ARGUMENT' });

    expect(() => engine.unlink('a', 'links', unset)).toThrow(refused);
    expect(() => engine.unlink('a', unset, 'b')).toThrow(refused);
    expect(() => loose.unlink('a')).toThrow(refused);
    expect(() => loose.unlink('a', 'links')).toThrow(refused);
    expect(() => engine.unlinkAll('a', unset)).toThrow(refused);
    expect(() => engine.batch((b) => { b.unlink('a', 'links', unset); })).toThrow(refused);
    expect(() => engine.batch((b) => { b.unlinkAll('a', unset); })).toThrow(refused);
    expect(edges()).toEqual(before);

    const typed = defineEars<NoteSchema>(() => engine);
    const a = 'a' as EARS.EntityId<'Note'>;
    expect(() => typed.unlink(a, 'links', undefined as unknown as EARS.EntityId<'Note'>)).toThrow(refused);
    expect(() => typed.unlinkAll(a, undefined as unknown as 'links')).toThrow(refused);
    // @ts-expect-error -- unlink takes the relation kind and the target; unlinkAll is the wide form
    expect(() => typed.unlink(a)).toThrow(refused);
    expect(edges()).toEqual(before);
  });

  it('removes the relation it names; unlinkAll removes every one leaving the entity, or every one of a kind', () => {
    const { engine, edges } = linkedNotes();
    const typed = defineEars<NoteSchema>(() => engine);
    const a = 'a' as EARS.EntityId<'Note'>;

    typed.unlink(a, 'links', 'c' as EARS.EntityId<'Note'>);
    expect(edges()).toEqual(['a-cites-b', 'a-links-b', 'b-links-a']);
    typed.unlinkAll(a, 'links');
    expect(edges()).toEqual(['a-cites-b', 'b-links-a']);
    engine.batch((b) => { b.unlinkAll('a'); });
    expect(edges()).toEqual(['b-links-a']);
  });
});
