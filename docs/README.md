# Docs

What each directory is for, so you know how far to trust what you're reading.

| Directory | Holds | Read it as |
|---|---|---|
| [Migrating to v3](v3/api-decisions.md#moving-data-to-v3) and [API decisions](v3/api-decisions.md) | Moving data from LMDB, format versions, rollback and the `@elmdb/ears` API | **current** |
| [On-disk format](v3/format.md) | Files, trees, keys and values byte by byte, format versions and what a mismatch does | **current** |
| [Storage contract](v3/seam.md#42-accepted-contract-for-v3), [trash state in keys](v3/trash-in-key.md) and [covering indexes](v3/clustering-and-covering.md) | Hardwood integration, durability, cursors, watches and indexes | **current** |
| [v1 vs. v2 measurements](v3/v1-vs-v2-remeasurement.md) | Baseline from before the switch to Hardwood and links to later fixes | **historical** |
| [`architecture/v2-design.md`](architecture/v2-design.md) | **Core elmdb crate, algorithm, query IR, projection, and wire design** | **current (base design)**: superseded on storage/durability/LMDB specifics by [`v3/seam.md`](v3/seam.md) and [`v3/api-decisions.md`](v3/api-decisions.md) |
| [`architecture/ears.md`](architecture/ears.md) | `@elmdb/ears`: entrypoints, module map and runtime contracts | **current** |
| [`architecture/testing.md`](architecture/testing.md), [`architecture/filesystems.md`](architecture/filesystems.md) | Verification tiers, CI gates, mutation testing, and filesystem support envelope | **current**: active verification & operational contract |
| [`architecture/`](architecture/design.md) (`design.md`, `schema.md`, `engine.md`, `search.md`, `format.md`) | Historical v1 deep-dive notes (retained at original paths for archive/roadmap cross-links) | **superseded (v1)**: see the v3 contracts and [base design](architecture/v2-design.md) above |
| [`roadmap.md`](roadmap.md), [`roadmap/`](roadmap/README.md) | historical design plans | archive/intent |
| [`evidence/`](evidence/) | measurements behind decisions | dated: true of the commit and machine it names |
| [`archive/`](archive/) | closed goals and historical designs | history |
| [`reviews/`](reviews/) | point-in-time assessments | dated |
| [`assets/`](assets/) | banner and logo images | images |

[background.md](background.md) explains why elmdb exists.
