# elmdb

An embedded database for Node.js and Electron, with search, vectors, graphs and live queries built in. It runs inside your
app, with no server, and keeps its data in a directory.

This package is the native binding. Most apps are better off with
[`@elmdb/ears`](https://github.com/spankyed/elmdb/tree/main/packages/ears), which has query and write builders on top of it.

```js
import { Database } from 'elmdb';
import { buildWireBatch } from 'elmdb/client';

const db = Database.open('./notes', {
  schema: {
    types: {
      Note: {
        fields: { title: { type: 'string' }, pinned: { type: 'boolean', optional: true } },
        indexes: { text: { kind: 'text', fields: [['title', 1]] } },
      },
    },
    relations: {
      refersTo: { cardinality: 'manyToMany', endpoints: [{ source: 'Note', target: 'Note' }] },
    },
  },
});

const { createdIds } = db.executeWireBatch(buildWireBatch((b) => {
  const choosing = b.create('Note', { title: 'Choosing a database' });
  const backups = b.create('Note', { title: 'Database backups', pinned: true });
  b.link(backups, 'refersTo', choosing);
}));
console.log(createdIds);

const { hits } = db.query({
  source: { kind: 'type', typeName: 'Note' },
  steps: [{ kind: 'score', spec: { kind: 'bm25f', index: 'text', query: 'backups' } }],
  terminal: { kind: 'hits', fields: ['title'] },
});
console.log(hits[0].row.fields.title);

db.close();
```

It prints `[ 'Note-1', 'Note-2' ]` and `Database backups`.

## Good to know

- `executeWireBatch()` makes all writes of a batch in one commit. `transact(callback)` also lets you read in between, and a
  throw rolls it back. Its callback can't be `async`.
- `queryAsync(spec, { signal })` and the other `Async` methods run on Node's worker pool. `signal` stops the query.
- Vector and rank indexes do part of their work after the commit, in `flush()` or `driveBackgroundWork()`. Until that has
  happened once, a query that uses a rank index fails with `INDEX_NOT_READY`. A vector search is right without it, only
  slower.
- `Date`, `Uint8Array` and `bigint` values come back as what they were. Whole numbers beyond `Number.MAX_SAFE_INTEGER` come
  back as `bigint`.
- Every error has a `code`, such as `UNIQUE_VIOLATION`. `ErrorCode` lists them.
- An option, a schema key or a query key that elmdb does not know is an error, never ignored. `protocol/schema-2.json` is
  the JSON Schema of a schema.
- Several processes can have one database open. In one process, load only one copy of this package.
- Call `close()` when you are done. A process that ends without it closes its databases as it exits.

It needs Node 22.17 or later, or Electron. There are builds for macOS and Linux (glibc and musl) on x64 and arm64, and for
Windows on x64.

## License

MIT or Apache 2.0, as you prefer. `THIRD-PARTY-NOTICES` lists the licenses of what the binding is built from.
