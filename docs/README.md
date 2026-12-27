# Docs

What each directory is for, so you know how far to trust what you're reading.

| Directory | Holds | Read it as |
|---|---|---|
| [API decisions](architecture/api-decisions.md) | The `@elmdb/ears` API, errors, moving data, format versions | **current** |
| [On-disk format](architecture/format.md) | Files, trees, keys and values byte by byte, format versions and what a mismatch does | **current** |
| [Storage contract](architecture/seam.md#42-the-accepted-contract), [trash state in keys](architecture/trash-in-key.md) and [covering indexes](architecture/clustering-and-covering.md) | Hardwood integration, durability, cursors, watches and indexes | **current** |
| [`architecture/design.md`](architecture/design.md) | **Core elmdb crate, algorithm, query IR, projection, and wire design** | **current**, but for storage, durability and locks, where it still describes LMDB and the documents above win |
| [`architecture/ears.md`](architecture/ears.md) | `@elmdb/ears`: entrypoints, module map and runtime contracts | **current** |
| [`architecture/testing.md`](architecture/testing.md), [`architecture/filesystems.md`](architecture/filesystems.md) | Verification tiers, CI gates, mutation testing, and filesystem support envelope | **current**: active verification & operational contract |
| [`roadmap/`](roadmap/README.md) | Plans made for the first engine, on LMDB | history, and intent |
| [`evidence/`](evidence/) | measurements behind decisions | dated: true of the commit and machine it names |
| [`archive/`](archive/) | closed goals and historical designs | history |
| [`reviews/`](reviews/) | point-in-time assessments | dated |
| [`assets/`](assets/) | banner and logo images | images |

What is dated or history calls elmdb's first engine v1, its rewrite on LMDB v2 and elmdb on Hardwood v3. It also names
documents that are gone, which git has at
[`4b7cc18e`](https://github.com/apackdev/elmdb/tree/4b7cc18e5f/docs).

[background.md](background.md) explains why elmdb exists.
