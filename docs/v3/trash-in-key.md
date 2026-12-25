# Design Note: Trash State in Key Layout (`v3`)

- **Status:** Implemented (landed at `DB_FORMAT_VERSION = 4`; current `DB_FORMAT_VERSION = 10`, verified by `crates/elmdb/tests/trash_in_key.rs` and `crates/elmdb/tests/oracle_state_machine.rs`)
- **Tracking:** `apackdev/elmdb#299`
- **Prerequisite:** None (uses `hardwood::Snap::count_in`, already wired through `KvRead::count_in`)
- **Scope:** Key layout for `dbs.adj` type-membership lists (`TAG_TYPE_LIVE = 0x05` / `TAG_TYPE_TRASHED = 0x06`) and query/engine operators that count or scan live vs. trashed entities.

---

## 1. Problem Statement

Previously, an entity's trash bit (`FLAG_TRASHED = 0x01`) was stored **only** inside `RowHeader.flags` in `dbs.entities`, while `dbs.adj` maintained a single type-membership list:

```text
TAG_TYPE_LIST (0x05) || TypeId(2B BE) || EntityKey(8B BE)  ->  ""
```

Because `TAG_TYPE_LIST` mixed live and soft-trashed entities in one key range, **every** live-only `TypeCount` or `TypeScan` had to fetch every entity's primary row from `dbs.entities` just to inspect 1 bit (`FLAG_TRASHED`).

With trash state encoded directly in the key tag:
- Live `TypeCount` runs in `O(log n)` via 1 `count_in` call (`0` entity gets, `0` scans).
- `include_trashed: true` `TypeCount` and `Database::stats()` run in `O(log n)` via 2 `count_in` calls (`0` entity gets, `0` scans).
- Live `TypeScan` (`include_trashed: false`) scans `TAG_TYPE_LIVE` directly without reading `RowHeader.flags` from `dbs.entities`.

## 1.1 Mandatory Invariants (Implemented & Asserted)

1. **Single authoritative writer (`apply_entity_trash_state`):** One function in `crates/elmdb-engine/src/commit/ops.rs` mutates both `RowHeader.flags` (`FLAG_TRASHED`) and the `TAG_TYPE_LIVE` / `TAG_TYPE_TRASHED` membership keys in `dbs.adj` in the same call (`Create`, `BulkLoad`, `Trash`, `Restore`, `Destroy`). Nothing else in `commit/` calls `make_trashed_flags` or writes `TAG_TYPE_LIVE` / `TAG_TYPE_TRASHED`.
2. **Bijection verification & savepoint rollback:** `check_primary_integrity` verifies exact bijection (live <-> `TAG_TYPE_LIVE` and absent from `TAG_TYPE_TRASHED`; trashed <-> `TAG_TYPE_TRASHED` and absent from `TAG_TYPE_LIVE`; zero orphans or tag mismatches). `crates/elmdb/tests/oracle_state_machine.rs` exercises `Trash -> Restore -> Destroy` across nested inner rollbacks, outer rollbacks, and outer commits after rolled-back inner savepoints.
3. **Watch invalidation:** `Trash` and `Restore` invalidate watches on **both** live (`includeTrashed: false`) and with-trashed (`includeTrashed: true`) type counts, asserted in `crates/elmdb/tests/trash_in_key.rs`.

---

## 2. Key Layout

`dbs.adj` splits type membership into two disjoint prefix ranges (using tag `0x06`, immediately following `0x05`):

| Tag | Name | Key Format | Value | Meaning |
| :---: | :--- | :--- | :---: | :--- |
| `0x01` | `TAG_ADJ_OUT` | `0x01 \|\| src(8B BE) \|\| rel_kind(2B BE) \|\| rel_key(8B BE)` | `dst(8B BE) \|\| weight(8B LE)` | Outgoing edges (unchanged) |
| `0x02` | `TAG_ADJ_IN` | `0x02 \|\| dst(8B BE) \|\| rel_kind(2B BE) \|\| rel_key(8B BE)` | `src(8B BE) \|\| weight(8B LE)` | Incoming edges (unchanged) |
| `0x03` | `TAG_ADJ_BY_KIND` | `0x03 \|\| rel_kind(2B BE) \|\| rel_key(8B BE)` | `src(8B BE) \|\| dst(8B BE) \|\| weight(8B LE)` | Edges by kind (unchanged) |
| `0x04` | `TAG_REF_IN` | `0x04 \|\| target(8B BE) \|\| src(8B BE) \|\| field(2B BE)` | `""` | Referential integrity back-refs (unchanged) |
| `0x05` | `TAG_TYPE_LIVE` (renamed from `TAG_TYPE_LIST`) | `0x05 \|\| TypeId(2B BE) \|\| EntityKey(8B BE)` | `""` | **Live (non-trashed) entities of `TypeId`** |
| `0x06` | `TAG_TYPE_TRASHED` | `0x06 \|\| TypeId(2B BE) \|\| EntityKey(8B BE)` | `""` | **Soft-trashed entities of `TypeId`** |

### Why separate `TAG_TYPE_LIVE` / `TAG_TYPE_TRASHED` instead of moving `trashed` into `dbs.entities` keys?

1. **Preserves `EntityKey(u64)` stability everywhere.** Moving `trashed` into the `dbs.entities` key would turn `get(id)` / `get_by_key(ek)` into 2 probes (live key, then trashed key) and break `INTEGER_KEY` numeric ordering on `dbs.entities`. Keeping `EntityKey(u64)` as the sole primary key keeps `get(id)` at 2 B-tree lookups (`ext_id` -> `entities`).
2. **Zero change to `RowHeader` decoding or secondary indexes.** Secondary indexes already exclude trashed entities (`Value`, `Order`, `Text`, `Trigram`, `Vector`, `Rank`). `RowHeader.flags` keeps `FLAG_TRASHED` as the authoritative bit for point-key lookups (`get`, `hops`, `AllEntities`).
3. **Exact `O(log n)` counts via `hardwood::Snap::count_in`.**
   - Live count of `type_id`: `count_in(dbs.adj, [0x05, tid_hi, tid_lo] .. [0x05, next_tid])` -> **1 counted-tree call, 0 row reads, 0 scans**.
   - Trashed count of `type_id`: `count_in(dbs.adj, [0x06, tid_hi, tid_lo] .. [0x06, next_tid])` -> **1 counted-tree call, 0 row reads, 0 scans**.
   - `include_trashed: true` count of `type_id`: `live_count + trashed_count` -> **2 counted-tree calls, 0 row reads, 0 scans**.
4. **Live `TypeScan` (`include_trashed: false`) never touches `dbs.entities` for trash filtering.**
   - `StreamOp::TypeScan` with `include_trashed: false` scans `TAG_TYPE_LIVE` directly; every yielded `EntityKey` is guaranteed live, eliminating `ctx.read_header_meta(ek)` on every scanned key.

---

## 3. Mutation Mechanics

All mutations happen atomically inside `Engine`'s write transaction via `apply_entity_trash_state` (`crates/elmdb-engine/src/commit/ops.rs`):

| Operation | `TAG_TYPE_LIVE` (`0x05`) | `TAG_TYPE_TRASHED` (`0x06`) | Write delta vs. prior layout |
| :--- | :--- | :--- | :--- |
| `Create` (live) | `put(0x05 \|\| tid \|\| ek)` | unchanged | 0 extra writes |
| `Create` / `Load` (already trashed) | unchanged | `put(0x06 \|\| tid \|\| ek)` | 0 extra writes |
| `Update` (live -> live) | unchanged | unchanged | 0 extra writes |
| `Trash` (live -> trashed) | `del(0x05 \|\| tid \|\| ek)` | `put(0x06 \|\| tid \|\| ek)` | +1 del, +1 put (rare op) |
| `Restore` (trashed -> live) | `put(0x05 \|\| tid \|\| ek)` | `del(0x06 \|\| tid \|\| ek)` | +1 del, +1 put (rare op) |
| `Destroy` (live) | `del(0x05 \|\| tid \|\| ek)` | unchanged | 0 extra writes |
| `Destroy` (trashed) | unchanged | `del(0x06 \|\| tid \|\| ek)` | 0 extra writes |

Normal `Create` / `Update` / `Destroy` pay zero additional writes.

---

## 4. Query Execution & Correctness Invariants

### 4.1 `TerminalSpec::Count` on `Source::Type` / `Source::Types`
- Gated on `!ctx.force_unoptimized` (`crates/elmdb-query/src/exec/mod.rs`) so differential oracles (`ExecMode::ForceUnoptimizedScan`) always exercise the independent streaming scan path.
- Calls `count_type_keys(ctx.txn, &ctx.dbs, type_id, include_trashed)`:
  - When `Some(cnt)` is returned: records `ctx.recorder.record_type_scan(type_id)` once per unique type, sets `ctx.explain.count_pushdown = true`, and returns `QueryResult::Count(cnt)`.
  - When `None` (backend without counted B-tree, e.g. `SimKvStore`): falls through cleanly without pre-recording `record_type_scan`.

### 4.2 `Source::Type { include_trashed: true }` Ordering
- `scan_type_keys_in_range` yields keys in ascending `EntityKey` order (required by `OrderPlan::TypeKeyOrder` and cursor pagination `after: Cursor::EntityKey`) by scanning up to `limit` keys from `TAG_TYPE_LIVE` and `TAG_TYPE_TRASHED` and merging/deduplicating them in sorted order. When `TAG_TYPE_TRASHED` is empty (the common case), the trashed scan returns immediately on its first probe.

### 4.3 `max_type_key` & `Database::stats`
- `max_type_key(txn, dbs, type_id)` takes `max(last(TAG_TYPE_LIVE(tid)), last(TAG_TYPE_TRASHED(tid)))` — two `O(log n)` reverse seeks.
- `Database::stats()` reports `live + trashed` per type via `count_type_keys(..., true)` (with `scan_type_keys` fallback for uncounted stores).

### 4.4 `check_primary_integrity`
`check_primary_integrity` (`crates/elmdb-engine/src/commit/integrity.rs`) verifies exact bijection:
- Every live entity in `dbs.entities` has an entry in `TAG_TYPE_LIVE` and **not** in `TAG_TYPE_TRASHED`.
- Every trashed entity in `dbs.entities` has an entry in `TAG_TYPE_TRASHED` and **not** in `TAG_TYPE_LIVE`.
- No orphan or mismatched keys exist in either `TAG_TYPE_LIVE` or `TAG_TYPE_TRASHED`.

---

## 5. Format Version & Verification

Because `v3` (`feat/elmdb-v3`) is unshipped and has no production databases:
- `DB_FORMAT_VERSION` was initially bumped to `4` for this layout in `crates/elmdb-engine/src/commit/mod.rs` (subsequently advanced to `DB_FORMAT_VERSION = 10` across subsequent v3 format stages) with zero backward-compatibility shims; older format versions fail closed on open (`ErrorCode::WrongFormat`), verified by `crates/elmdb/tests/trash_in_key.rs`.
- Verified by `crates/elmdb/tests/trash_in_key.rs`, `crates/elmdb/tests/oracle_state_machine.rs`, and `crates/elmdb-query/src/exec/tests.rs` unit tests.
