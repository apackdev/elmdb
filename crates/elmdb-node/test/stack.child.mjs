// Child process spawned by `hostile-boundary.test.mjs` with `--gc-interval`: calls elmdb with deeply nested arguments
// whenever JavaScript's stack has just run out, on the main thread and in a Worker. V8 ends the process if elmdb calls it
// from too far below that point.
import { once } from 'node:events';
import { join } from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { Worker, isMainThread, workerData } from 'node:worker_threads';

const require = createRequire(import.meta.url);
const { Database } = require('../index.js');

const CALLS = 30;

function run(dir) {
  const db = Database.open(dir, {
    schema: { types: { Note: { fields: { title: { type: 'string', optional: true }, meta: { type: 'any', optional: true } } } } },
    unsafeTestNoSync: true,
  });
  const nested = (levels, leaf, ...wraps) => {
    let value = leaf;
    for (let level = 0; level < levels; level += 1) value = wraps[level % wraps.length](value);
    return value;
  };
  const value = nested(60, 1, (part) => [part], (part) => ({ part }));
  const not = (filter) => ({ op: 'not', filter });
  const and = (filter) => ({ op: 'and', filters: [filter] });
  const matching = (expr) => () => db.query({
    source: { kind: 'type', typeName: 'Note' }, steps: [{ kind: 'filter', expr }], terminal: { kind: 'ids' },
  });
  const calls = {
    filters: matching(nested(120, { op: 'eq', field: 'title', value: 'x' }, not, and)),
    'filters around a value': matching(nested(60, { op: 'eq', field: 'meta', value }, not, and)),
    schema: () => db.setSchema({ types: { Note: { fields: { title: { type: nested(120, 1, (part) => [part]) } } } } }),
  };
  for (const [name, call] of Object.entries(calls)) {
    const answers = new Set();
    let left = CALLS;
    const dive = () => {
      try { dive(); } catch (overflow) {
        if (left > 0) {
          try {
            answers.add(JSON.stringify(call()));
            left -= 1;
          } catch (error) {
            // Too little of the stack was left to call anything.
            if (error.code) { answers.add(error.code); left -= 1; }
          }
        }
        throw overflow;
      }
    };
    try { dive(); } catch { /* the overflow */ }
    const expected = name === 'schema' ? 'INVALID_SCHEMA' : '{"kind":"ids","ids":[]}';
    if (left > 0 || answers.size !== 1 || !answers.has(expected)) throw new Error(`${name}: ${left} left, ${[...answers]}`);
  }
  db.close();
}

if (isMainThread) {
  run(join(process.argv[2], 'main'));
  const [code] = await once(new Worker(fileURLToPath(import.meta.url), { workerData: join(process.argv[2], 'worker') }), 'exit');
  process.exitCode = code;
} else {
  run(workerData);
}
