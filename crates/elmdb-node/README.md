# elmdb

An embedded database for Node.js and Electron, with search, vectors, graphs and live queries built in. It runs inside your
app, with no server, and keeps its data in a directory.

This package is the native binding. Most apps are better off with
[`@elmdb/ears`](https://github.com/apackdev/elmdb/tree/main/packages/ears), which has query and write builders on top of it.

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
- A batch holds at most 1,000,000 values, those inside lists and objects included, and 256 MiB. A larger import takes
  several batches, in one `transact()` if they belong together.
- `queryAsync(spec, { signal })` and the other `Async` methods work on another thread. `signal` stops the query.
- Vector and rank indexes do part of their work after the commit, in `flush()` or `driveBackgroundWork()`. Until that has
  happened once, a query that uses a rank index fails with `INDEX_NOT_READY`. A vector search is right without it, only
  slower.
- `Date` and `Uint8Array` values come back as what they were. So does a `bigint` beyond `Number.MAX_SAFE_INTEGER`, which can
  have up to 64 bits with its sign. A smaller one comes back as a number.
- Every error of the database has a `code`, such as `UNIQUE_VIOLATION`. `ErrorCode` lists them. An argument of another
  type than the one declared can fail with a code of Node-API instead, such as `NumberExpected`, and `elmdb/client`
  throws a plain `TypeError` or `RangeError` for a value that it can't encode.
- An option, a schema key or a query key that elmdb does not know is an error, never ignored. `protocol/schema-1.json` is
  the JSON Schema of a schema.
- Several processes can have one database open. In one process, load only one copy of this package.
- Call `close()` when you are done. It waits up to five seconds for calls that still run on other threads, then closes the
  database under them and throws. Await those calls first. A `waitDurable()` that a write in another process holds up is
  rejected with `CLOSED`. If that write also keeps the newest commits of this process from becoming durable, `close()`
  closes the database and throws `DURABILITY_FAILED`. A process that ends without `close()` closes its databases as it
  exits.

It needs Node 22.17 or later, or Electron. There are builds for macOS and Linux (glibc and musl) on x64 and arm64, and for
Windows on x64.

## License

MIT or Apache 2.0, as you prefer. `THIRD-PARTY-NOTICES` lists the licenses of what the binding is built from.
