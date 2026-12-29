# @elmdb/ears

A TypeScript API for [elmdb](https://github.com/apackdev/elmdb), an embedded database for Node.js and Electron. It has
query and write builders, live queries, and types for your own entities. It has no dependencies but `elmdb` itself.

```ts
import { defineEars } from '@elmdb/ears';
import { openEngine } from '@elmdb/ears/database';

interface App {
  readonly entities: {
    readonly Task: { readonly title: string; readonly done: boolean; readonly due?: Date };
    readonly Person: { readonly name: string };
  };
  readonly relations: 'assignedTo';
}

const engine = openEngine({
  path: './tasks',
  schema: {
    types: {
      Task: {
        fields: {
          title: { type: 'string' },
          done: { type: 'boolean' },
          due: { type: 'timestamp', optional: true },
        },
        indexes: {
          byDone: { kind: 'value', fields: ['done'] },
          text: { kind: 'text', fields: [['title', 1]] },
        },
      },
      Person: { fields: { name: { type: 'string' } } },
    },
    relations: {
      assignedTo: { cardinality: 'manyToOne', endpoints: [{ source: 'Task', target: 'Person' }] },
    },
  },
});
const db = defineEars<App>(() => engine);

const open = db.query.of('Task').where('done', false);
open.watchCount((count) => console.log(`${count} open`));

const ada = db.create('Person', { name: 'Ada' });
db.batch((b) => {
  const report = b.create('Task', { title: 'Write the report', done: false, due: new Date('2030-01-31') });
  b.create('Task', { title: 'Read the report', done: false });
  b.link(report, 'assignedTo', ada);
});
await db.watches().settledAsync();

for (const { row } of db.query.of('Task').search('text', 'write').hits({ fields: ['title'] })) {
  console.log(row?.fields.title);
}
for (const task of db.query.of('Task').hasLink({ relKinds: ['assignedTo'], targetId: ada }).all()) {
  db.patch(task.id, { done: true });
}
await db.watches().settledAsync();

engine.admin.close();
```

It prints `0 open`, `2 open`, `Write the report` and `1 open`.

## Entry points

- `@elmdb/ears` has the builders, the engine and the types. It loads no native code, so a renderer or a browser bundle
  can import it.
- `@elmdb/ears/database` opens databases: `openEngine`, `openDatabase` and their `Async` forms, `loadDump`, and
  `createTemporaryDatabases` for tests.

## Good to know

- `batch()` makes all its writes in one commit. `transact()` also lets you read in between, and a throw rolls it back. Its
  callback can't be `async`.
- A batch holds at most 1,000,000 values, those inside lists and objects included, and 256 MiB. A larger import takes
  several batches, in one `transact()` if they belong together.
- `query…watch()` runs one query again when its answer may have changed. `engine.watch(read, heard)` does so for any
  function that reads. Both also notice what other processes write.
- Vector and rank indexes do part of their work after the commit: pass `autoMaintain: {}`, or call `flush()`. Until that
  has happened once, `ranked()` fails with `INDEX_NOT_READY`. A vector search is right without it, only slower.
- A watch or `autoMaintain` that fails prints the error with `console.error`, unless you pass `onWatchError` or `onError`.
- The `Async` query methods run on Node's worker pool. They take a `signal` to stop them.
- Every error is an `EarsError` with a `code`, such as `UNIQUE_VIOLATION`. When your own code threw, in a hook or a getter,
  `cause` is what it threw.
- An option or a schema key that elmdb does not know is an error, never ignored.
- Linking the same two entities twice adds two relations if the cardinality is `manyToMany`. `unlink()` removes both.

It needs Node 22.17 or later and the `elmdb` package of the same version.

## License

MIT or Apache 2.0, as you prefer.
