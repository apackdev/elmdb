<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-dark.svg">
    <img src="docs/assets/banner-light.svg" width="600" alt="elmdb">
  </picture>
  <br>
  <em>Say "LMDB" out loud: that's the name.</em>
</p>

An embedded database for Node.js and Electron, with search, vectors, graphs and live queries built in. It runs inside your app with no server, so you don't need a separate search index or custom cache invalidation. Written in pure Rust on top of `hardwood` (zero LMDB, zero C database dependencies).

- **Zero-dependency wire protocol:** Atomic `elmdb-wire` (`EWB2`) binary write batches in a single FFI crossing — no MsgPack or JSON serialization overhead on writes.
- **Unified search & ranking:** BM25F full-text search (with WAND/block-max), trigram/Levenshtein fuzzy & regex matching, covering `INCLUDE`/`previewField` value indexes, native Hardwood-backed HNSW vector search, and hybrid RRF / linear score fusion.
- **Graphs:** Multi-hop BFS, shortest paths, Personalized PageRank, Leiden communities, SCC, topological sort, Jaccard & Adamic-Adar similarity.
- **Sans-I/O live queries & closure watches:** Coarse-to-fine read-dependency tracking (`query.watch*`) plus `hardwood` tracked-read closure watches (`engine.watch(read, heard)`), 128-bit declarative deduplication, adaptive throttling, and native cross-process wakeups — with zero hidden background timer threads.
- **Enforced schemas & O(1) evolution:** Typed entities, relations with referential integrity (`restrict`, `setNull`, `allowDangling`), O(1) type/field/relation renames, and archived type lifecycle.
- **Repairable derived state.** `check()` compares indexes with primary data. `rebuild()` builds a fresh index tree and atomically switches the catalog to the new generation.

> **Upgrading from v1 or v2?** V3 uses a new storage format. Keep the LMDB directory intact and [migrate into a separate directory](docs/v3/api-decisions.md#moving-data-to-v3). V3 cannot open an LMDB database or load an older dump directly.

## Example (`elmdb`)

```js
import { Database } from 'elmdb';
import { buildWireBatch } from 'elmdb/client';

const db = Database.open('./notes', {
  schema: {
    $schema: 'https://elmdb.dev/schema/2.json',
    types: {
      Note: {
        fields: { title: { type: 'string' } },
        indexes: {
          text: { kind: 'text', fields: [['title', 1.0]] },
          rank: { kind: 'rank', relations: ['refs'] },
        },
      },
    },
    relations: {
      refs: {
        cardinality: 'manyToMany',
        endpoints: [{ source: 'Note', target: 'Note' }],
      },
    },
  },
});

db.executeWireBatch(buildWireBatch((b) => {
  const a = b.create('Note', { title: 'Choosing a database' }, 'Note-a');
  const n2 = b.create('Note', { title: 'Backups' }, 'Note-b');
  const n3 = b.create('Note', { title: 'Database migrations' }, 'Note-c');
  b.link(n2, 'refs', a);
  b.link(n3, 'refs', a);
}));

const found = db.query({
  source: { kind: 'type', typeName: 'Note' },
  steps: [{ kind: 'score', spec: { kind: 'bm25f', index: 'text', query: 'database', topK: 10 } }],
  terminal: { kind: 'hits' },
});
console.log(found.hits);

db.close();
```

## Through `@elmdb/ears`

`@elmdb/ears` is the zero-dependency, strongly-typed fluent TypeScript facade over `elmdb`: immutable algebraic `QueryBuilder`, atomic `batch(...)`, engine-native `beforeCommit` savepoint hooks, clock-driven sans-I/O live watches, and compile-time typed facades via `defineEars`.

```ts
import { createEarsEngine } from '@elmdb/ears';
import { openDatabase } from '@elmdb/ears/database';

const database = openDatabase({
  path: './notes',
  schema: {
    types: {
      Note: {
        fields: { title: { type: 'string' } },
        indexes: { text: { kind: 'text', fields: [['title', 1.0]] } },
      },
    },
    relations: {
      refs: {
        cardinality: 'manyToMany',
        endpoints: [{ source: 'Note', target: 'Note' }],
      },
    },
  },
});

const ears = createEarsEngine({ database });

ears.batch((b) => {
  const choosing = b.create('Note', { title: 'Choosing a database' }, 'note-1');
  const backups = b.create('Note', { title: 'Backups' }, 'note-2');
  const migrations = b.create('Note', { title: 'Database migrations' }, 'note-3');
  b.link(backups, 'refs', choosing);
  b.link(migrations, 'refs', choosing);
});

const hits = ears.query.of('Note').search('text', 'database', { topK: 10 }).hits();
const incoming = ears.query.ids(['note-1']).hops({ relKinds: ['refs'], dir: 'in', maxHops: 1 }).all();

ears.admin.close();
```

## Status & Platform Support

Both `elmdb` and `@elmdb/ears` are built from source in this workspace (not yet published to npm).

```sh
git clone https://github.com/spankyed/elmdb.git && cd elmdb
npm ci && npm run build
```

| | |
|---|---|
| Node | 22.17 or later, and Electron through N-API (ABI-stable across upgrades) |
| Platforms | macOS, Linux (glibc and musl) and Windows on x64; macOS and Linux on arm64 |
| Not in scope | a network server, replication, or access control |

## Durability & Concurrency

Keep read, transaction, batch, hook and watch-read callbacks synchronous. Start worker queries, maintenance and durability waits outside the unit. EARS rejects declared async callbacks before invocation and rejects a Promise returned by a synchronous callback. Returning a Promise rolls the unit back, but JavaScript can still run any work the callback already scheduled. In TypeScript, use `SyncCallback<T>` for generic wrappers around reads and transactions.

A watch barrier requested inside a pinned read checks the published head once the outermost read returns. Direct and admin rebuilds notify every engine sharing the database handle when maintenance finishes.

- **MVCC snapshots:** Readers never block writers; `read()` and `transact({ readOnly: true })` run zero-hop on the owner thread in one snapshot, while `queryAsync`, `checkAsync`, `rebuildAsync`, `backupAsync`, and `flushAsync` run on Node's worker pool without blocking the event loop.
- **Decoupled crash-safe durability (`hardwood`):** Commits return deterministic receipts (`transactWithReceipt`), non-blocking durability queries (`admin.durable(seq)`), off-thread coalesced durability waits (`admin.waitDurable(seq)`), history-guarded transactions (`{ holds: seq }`), and automatic crash-tail reporting (`openReport.restored`).
- **Deterministic Simulation Testing (DST):** The entire engine runs against `elmdb-sim`'s fault-injecting storage substrate and `hardwood` to prove linearizability, crash recovery, index equivalence, and zero-false-negative watch invalidation.

## Docs

- [`docs/v3/api-decisions.md`](docs/v3/api-decisions.md) & [`docs/v3/seam.md`](docs/v3/seam.md): elmdb v3 consumer contract and `hardwood` storage seam.
- [`docs/architecture/v2-design.md`](docs/architecture/v2-design.md): core architecture, algorithms, query IR, wire format, and verification strategy.
- [`docs/README.md`](docs/README.md): full documentation map.
- [`CLAUDE.md`](CLAUDE.md): workspace layout, invariants, and developer checks.

## Develop

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
npm run build && npm run typecheck && npm test
npm run api:check -w @elmdb/ears
cargo run -p elmdb-cli -- inspect DIR
```

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE). Contributions follow [CLA.md](CLA.md).
