import { afterEach, describe, expect, it } from 'vitest';
import { createEarsEngine, type Schema } from '../src/index.ts';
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
};

const temps = createTemporaryDatabases();

afterEach(() => {
  temps.disposeAll();
});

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
