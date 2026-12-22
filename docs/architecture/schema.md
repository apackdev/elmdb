# Schema

> [!WARNING]
> **Historical v1 reference — superseded by [`v2-design.md`](v2-design.md).**
> Retained at this path to preserve historical cross-links from `docs/archive/` and `docs/roadmap/`. Consult [`v2-design.md`](v2-design.md) for the current elmdb v2 schema system.

What a database holds and the rules it keeps, declared as data. Built: `crates/elmdb/src/schema/`.

## Principles

1. **Declare what the engine acts on, and leave the rest opaque.** A field the engine indexes, sorts, checks or reads
   text from has a type; a field it only stores can be `any`. The engine validates a value's top level, never inside an
   `object` or `any`.
2. **One canonical form.** The schema elmdb takes is verbose JSON with no shorthand and no defaults left implicit to
   the reader. Sugar belongs to whatever writes it (apack's manifest, a builder), never to the format.
3. **Rules live in the schema, not in each call.** Whether a relation may form a cycle, how many edges a pair may hold,
   and which fields a row must have are facts about the data. A caller can't forget a rule it never has to pass.
4. **A schema change never destroys primary data.** Removing a declaration stops writes to it and keeps what is
   stored; deleting it is an explicit admin operation. Derived data (indexes) is rebuilt or dropped freely.
5. **Nothing is inferred that could be wrong.** A rename isn't guessed from a removal and an addition; it is an
   operation a migration runs.
6. **Invalid is loud and complete.** An unknown key, a bad name or a dangling reference refuses the whole schema, with
   every problem listed by its path, not just the first.

## A complete example

```json
{
  "$schema": "https://elmdb.dev/schema/1.json",
  "collation": "root",
  "roles": {
    "assistant_birth": {}
  },
  "relations": {
    "contains":   { "cardinality": "one-to-many" },
    "parent_of":  { "cardinality": "one-to-many", "acyclic": true },
    "references": { "cardinality": "many-to-many", "key": ["via"],
                    "endpoints": [{ "source": "Note", "target": "Note" }] }
  },
  "types": {
    "Thread": {
      "declaredBy": "default-setup",
      "shortCode": { "prefix": "THR" },
      "fields": {
        "topic":                { "type": "string" },
        "pinned":               { "type": "boolean", "optional": true },
        "lastMessageTimestamp": { "type": "number", "optional": true },
        "tags":                 { "type": "list", "of": { "type": "string" }, "optional": true },
        "scratchpad":           { "type": "object", "optional": true }
      },
      "indexes": {
        "pinned": { "kind": "value", "fields": ["pinned"] }
      }
    },
    "Message": {
      "declaredBy": "default-setup",
      "fields": {
        "text":      { "type": "string" },
        "sender":    { "type": "enum", "values": ["user", "assistant", "system", "marker"] },
        "timestamp": { "type": "number" },
        "status":    { "type": "enum", "values": ["queued", "cancelled"], "optional": true, "nullable": true },
        "blocks":    { "type": "any", "optional": true }
      },
      "indexes": {
        "senderByTime": { "kind": "value", "fields": ["sender", "timestamp"] },
        "text":         { "kind": "text", "fields": { "text": { "weight": 1 } } },
        "grams":        { "kind": "trigram", "fields": ["text"] },
        "meaning":      { "kind": "vector", "from": ["text"], "chunk": "paragraph",
                          "dims": 384, "metric": "cosine", "precision": "f32", "model": "bge-small-en-v1.5" }
      }
    },
    "IndexedDoc": {
      "declaredBy": "default-setup",
      "fields": {
        "indexId":  { "type": "ref", "to": ["SearchIndex"] },
        "chunkKey": { "type": "string" }
      },
      "indexes": {
        "chunkKey": { "kind": "value", "fields": ["chunkKey"], "unique": true }
      }
    }
  }
}
```

## The document

| Key | Holds |
|---|---|
| `$schema` | the URL of the published JSON Schema for this version of the schema language, which is also how an editor validates and completes it. A version elmdb doesn't know is refused |
| `collation` | how strings sort: `root` (ICU's root collation, the default) or a locale (`en`, `de`, `de-AT`): a language of two or three lowercase letters, then subtags of two to eight letters or digits, which ICU's collator must take. One per database |
| `types` | entity types by name |
| `relations` | relation kinds by name |
| `roles` | role names, each an object kept for future options |
| `ranks` | rank indexes by name (Rank indexes, below) |

Every object refuses keys it doesn't know, so a typo is an error rather than a rule silently not applied.

## Names

| Declares | Pattern | Examples |
|---|---|---|
| type | PascalCase, `^[A-Z][A-Za-z0-9]*$` | `Thread`, `BrowserTab` |
| field, index | lowerCamelCase, `^[a-z][A-Za-z0-9]*$` | `lastMessageTimestamp`, `senderByTime` |
| relation kind, role | snake_case, `^[a-z][a-z0-9_]*$` | `parent_of`, `assistant_birth` |
| short code prefix | `^[A-Z][A-Z0-9]{0,7}$`, unique across types | `THR` |

The engine's own names can't be declared: the fields `id`, `entityType`, `shortCode`, `createdAt`, `updatedAt`,
`trashedAt` and `role`, the types `Relation` and `Sequence`, which the engine's own ids are written with, and the index names `shortCode` and
`role`, the engine's own indexes.

## Types

```json
"Message": {
  "declaredBy": "default-setup",
  "shortCode": { "prefix": "MSG" },
  "fields": { … },
  "additionalFields": "refuse",
  "indexes": { … },
  "changeOrder": true
}
```

- `declaredBy` is an opaque string the engine puts in every error about the type, so an error names who declared what
  it refused. apack sets it to the pack's id. Relation kinds and roles take one too.
- `shortCode`: the engine numbers each created row `<prefix>-<n>` and never hands a number out twice.
- `additionalFields`: `refuse` (the default) refuses a write to a field the type doesn't declare; `allow` stores it as
  `any`.
- `changeOrder: true`: the engine keeps the type's entities in the order of the commits that last wrote them, which
  is what `changedSince` reads for the type (`engine.md`, Changed since). Each write to one of its entities then moves
  that entity's place in the order. `false` by default.

## Fields

| `type` | Holds | Options |
|---|---|---|
| `string` | text | |
| `number` | a finite double, or an integer kept as given; what compares or sums it (indexes, filters, ranges, orders, groups, sums) reads it as a double, so past 2^53 it is not exact | |
| `integer` | a whole number within ±2^53 | |
| `boolean` | `true` or `false` | |
| `bytes` | binary | |
| `enum` | one of the listed strings | `values` |
| `ref` | an entity's id, held as a value rather than as a relation | `to`: the types it may name |
| `list` | an array | `of`: the element's field type, without `optional` and `nullable` |
| `object` | a map, opaque inside | |
| `any` | anything msgpack holds | |

Every field also takes:

- `optional: true`: the row may lack it. A field that isn't optional is required: `create` refuses a row without it and
  `delete` refuses to remove it.
- `nullable: true`: it may hold `null`.

These are TypeScript's `?` and `| null`, kept apart because they mean different things.

A `ref` lets `check()` report ids that name no entity, and a type rename rewrites it, without the field being
a relation. A relation is the better choice when the link has a kind, info or an order; a `ref` suits a foreign key
such as a chunk's `indexId`. Missing-target auditing also follows nested lists whose declared element type is `ref`;
violations identify the element path. Strings inside `object` and `any` remain opaque.

## Relations

```json
"parent_of": {
  "cardinality": "one-to-many",
  "acyclic": true,
  "endpoints": [{ "source": "Collection", "target": "Collection" }, { "source": "Collection", "target": "Document" }],
  "info": { "type": "object", "optional": true }
}
```

- `cardinality`, from the source's side: `one-to-one`, `one-to-many` (a target has at most one source: a child has one
  parent), `many-to-one` (a source has at most one target), `many-to-many`. It counts far ends, not edges: a second
  edge between the same two ends is no second source. A link past it is refused (`CARDINALITY`);
  moving a child is an unlink and a link in one batch.
- `acyclic: true`: a link that would close a cycle through this kind is refused (`CYCLE`).
- `key`: the info fields that, with its two ends, identify an edge. Absent, the ends alone do: two entities are joined
  by at most one edge of the kind. A key lets a pair be joined by several, one for each value of its fields, as a
  flow's transitions are one for each pair of handles they join: `"key": ["sourceHandle", "targetHandle"]`. A field
  the info doesn't hold, or info that is no map, is null. A key names lowerCamelCase fields once each, on a kind whose
  `info` is an `object` or `any`.
- **A link merges on the identity**: linking two ends with key values an edge between them holds updates that edge,
  replacing its info with any the link gives and its weight with any it gives, and keeps the edge's id and its place;
  otherwise it adds an edge. An edge's info past its key, and its weight, are what the edge holds, never what it is.
  Moving an edge, or changing its key, onto an identity another edge holds is refused (`DUPLICATE_EDGE`).
- `weighted: true`: each edge of this kind has a weight, a number from 0 to 2^960 (so no sum of weights reaches
  infinity), 1 when a link gives none. A weight that isn't one, or a weight on a kind not declared weighted, is refused
  (`VALUE_INVALID`); a weight an edge holds already stays with it when `renameRelation` moves it to a kind not
  declared weighted, where nothing reads it. Linking a pair again with another weight replaces the edge's; a keyed
  kind's edges of one pair add their weights in a rank. `rank` and `communities` read it (`engine.md`, Reads: plans).
- `endpoints`: the type pairs an edge may join. Absent, any.
- `info`: the field type of the edge's info. Absent, `any`.

An entity's edges keep the order they were linked in.

## Indexes

Indexes are declared on the type, named, and separate from the fields, since one index can cover several fields and one
field several indexes. A plan never names a value index: the engine reads a built one for a `where`, a `withRole`, a
`range` or an `orderBy` it can (`engine.md`, Reads: plans). A search step names its text, trigram or vector index only
when the type has more than one.

**Value**: equality lookups, ranges and order, and what `unique` enforces.

```json
"senderByTime": { "kind": "value", "fields": ["sender", "timestamp"], "unique": false }
```

- `fields`: one, or several for a compound index, which enforces `unique` over the fields together. The order of
  several is what a plan reads: equalities on every field but the last, then the last field's order or a range of
  it, so `["status", "n"]` reads the open tasks in `n`'s order and `["n", "status"]` does not (`engine.md`, Reads:
  plans). An equality alone reads an index on its one field. Besides the type's declared fields it may name
  `createdAt` and `updatedAt`, the engine's own, and none twice. A field of any type but `bytes`, `object` or a list of
  those or of lists: of an `any` field the index holds the scalar values, and a lookup for another walks the type's
  rows.
- `unique: true` refuses a write that would give two entities the same values (`UNIQUE`), from the moment it is
  declared: a value the index can't hold (below), or one of rows its build hasn't reached yet, is found by walking the
  type's rows.
- A `list` field is indexed per element. A string longer than 256 bytes (UTF-8) isn't indexed: the type's rows are walked
  for it instead.
- In an index on several fields that isn't `unique`, a list in a field before the last is filed per element too: the
  entity has an entry under each element, and with lists in two of those fields under each pair, so `["tags", "updatedAt"]` reads
  the entities tagged `x` in `updatedAt`'s order. An entity is refiled under each of those when its last field
  changes, so one holding a hundred tags costs a hundred entries each time its `updatedAt` moves, and lists in two
  fields their product. What no equality the index answers can ask for names nothing: a missing value, a null, an
  empty list, and a value the index can't hold, in itself or in a list. A list in the last field has no place in
  its order, and a list in a `unique` index is no one tuple of values to hold an entity to: the index doesn't order
  the entity under the tuples it would be read under (below), and orders every other as before.
- A `unique` index on several fields holds an entity to its tuple of values once each field has one, a null among
  them: two entities with the same values and a null in the same field are refused as any two are.
- An index on one field accounts for every entity of its type: besides its entries, it holds which entities are without
  a value (the field missing or null), which hold a long string (one past 256 bytes) and which hold a value it
  doesn't order (a list, a map, bytes, a timestamp). That is what lets a
  plan read the type in the field's order, or a range of it, from the index alone and leave no entity out. A long
  string is a string: it leaves a range and an order of the field's numbers to the index. Numbers and booleans are read in order from the index's entries, and strings from the order the
  index keeps of them by the schema's collation (`engine.md`, An order of strings), whatever the field is declared. A number field that every entity holds costs nothing more for it; an
  optional one costs a key for each entity without it. An index on several fields accounts the same way for the
  entities an equality on each field but the last can name: those whose fields before the last each hold a value,
  filed without a value under what those fields hold when the last is missing or null.
- Every type has a unique value index on `shortCode` and one on `role`, without declaring them.

**Text**: ranked full-text search (`search.md`).

```json
"text": { "kind": "text", "fields": { "title": { "weight": 3 }, "body": { "weight": 1 } }, "analyzer": "standard" }
```

- `fields`: `string` fields, lists of strings, or `any` fields, each with a weight, a positive number, 1 when none is
  given; an `any` field's value is text when it is a string or a list of strings, and no text otherwise.
- `analyzer`: `standard` (the default: charabia's tokenizing, identifiers split on case and punctuation, case and
  accents folded) or `exact` (whole values, case folded). Stemming is `standard`'s option
  `{ "analyzer": "standard", "stem": "en" }`, in one of eighteen languages (`STEM_LANGUAGES`, `schema/model.rs`).

**Trigram**: substrings and patterns, as they are written (`search.md`, Substrings and patterns as built).

```json
"grams": { "kind": "trigram", "fields": ["text"] }
```

- `fields`: `string` fields, lists of strings, or `any` fields, read as a text index reads them; each string, and each
  element of a list, is matched on its own.
- It has no options. It holds every run of three characters, case folded, and a `containing` or `matching` step reads
  the entities holding the runs a match must, then checks each: what it answers is what checking every entity would.
- A text index finds words, ranked; a trigram index finds what is written, `ETIMEDOUT`, `a1b6603e5a` or `fn need_of(`,
  unranked, in the order of the set it filters. Declare both on a field that wants both.

**Vector**: nearest neighbours (`search.md`).

```json
"meaning": { "kind": "vector", "from": ["title", "body"], "chunk": "paragraph",
             "dims": 384, "metric": "cosine", "precision": "f32", "model": "bge-small-en-v1.5" }
```

- `from`: the `string` fields, lists of strings or `any` fields the text to embed is made of. `chunk`: `whole` (the
  default), `paragraph` or `heading` (Markdown sections).
- `dims`, a whole number from 1 to 4096 (`MAX_DIMS`); `metric`, `cosine` (the default) or `l2`; `precision`, `f32`.
  hannoy's graphs measure cosine and euclidean distance over f32 vectors; a normalized embedding ranks by dot product
  as it does by cosine.
- `model`: an opaque name the engine records with each vector. A changed model makes every vector pending again, and
  a vector written under another model is refused.

## Rank indexes

```json
"ranks": {
  "noteRank": { "types": ["Note"], "relations": ["references"], "direction": "both", "weights": true,
                "damping": 0.85, "tolerance": 1e-5 }
}
```

A rank index holds PageRank over a graph and keeps it current as commits change the graph, so a plan reads scores
rather than computing them (`engine.md`, Reads: plans). It spans types, so it is declared at the top of the schema,
beside `types` and `relations`.

- `types`: the types whose live entities are the graph's nodes; their order is the order ties keep. Each is declared
  and named once, and there is at least one.
- `relations`: the kinds whose edges between two nodes are the graph's edges. Each is declared and named once, and
  there is at least one.
- `direction`: `out` (the default), `in` or `both`, as `rank` takes it.
- `weights`: whether an edge of a kind declared `weighted` counts by its weight, `true` by default.
- `damping`: in (0, 1), `0.85` by default.
- `tolerance`: above 0, `1e-5` by default: the bound on the L1 distance between the index's scores and PageRank once
  its pushes are done. Tighten it where scores close together must come in their true order; loosen it where a change
  should cost less and the top's near ties may swap. Where nearly all scores are alike, a top list takes a tighter
  tolerance to match PageRank's, and at 100,000 documents none tried did (`docs/evidence/rank-index.md`).
- The name is lowerCamelCase, and no type has an index of the same name. A rank index takes a `declaredBy`, as a type
  does.

## Changing a schema

A database stores its schema (`m/schema`) and its canonical hash. Opening with a schema compares the two, applies the
change in one unit, and returns a report of what it did; reading without a schema (`readOnly`, or a tool) uses the
stored one. `setSchema` makes the same change on an open database. A change the table below refuses refuses the whole
schema and leaves the stored one (`SCHEMA_CHANGE_REFUSED`, naming each path), as does any change asked of a read-only
database; `setSchema` while a unit is open is refused (`UNIT_OPEN`).

| Change | What happens |
|---|---|
| A type, field, relation kind, role or index added | applied. A new index builds in the background; plans walk the rows until it's built, and a text index, which has no rows to walk in its place, refuses its reads until then (`INDEX_BUILDING`) |
| A required field added to a type with rows, or a type or relation kind declared again over the data its removal kept | enforced, as a tightened rule is: `check()` reports the rows that break it |
| An index's definition changed | rebuilt in the background under its name; a text index is searched again once it is built, and refused (`INDEX_BUILDING`) until then |
| The collation changed | builds: an index holds its values as written, and the order it keeps of its strings is built again in the background, an `orderBy` of them being sorted as it is read until then |
| An index removed | dropped |
| A rank index added, changed or removed | added, built in the background, a `ranked` read answering from `rank` over its graph until it is, or refusing if it asked to; changed, rebuilt; removed, dropped |
| `weighted` changed on a relation kind a rank index reads with weights | the rank index rebuilt, its graph's weights having changed |
| A field, type, relation kind or role removed | the declaration goes and the data stays: writes to it are refused, every write to an entity of a removed type among them (`UNKNOWN_TYPE`), a trash, a destroy and a link at either end included, but for one: a `destroy` of a declared entity removes its edges, one from a removed type's entity among them, since an edge can't outlast an end and refusing would leave the declared entity undeletable until the type is declared again or purged. An `unlink`, whose ends both stay, is refused. `stats()` counts the data that stays, and `purge` deletes it |
| `weighted` added to or removed from a relation kind | applied, and nothing is rewritten: added, its edges without a weight weigh 1; removed, the weights stay in the rows, and nothing reads them until it is declared again |
| A rule tightened (a field made required or its type narrowed, `additionalFields` made `refuse`, a cardinality, `acyclic` added, a field dropped from a relation's `key`, a relation's `endpoints` or `info` narrowed, an index made `unique`) | enforced on every write from then on. `check()` reports existing rows that break it. A `unique` index whose rows hold duplicates isn't built: `indexStatus()` gives why in its `failure`, naming two entities that hold the same values, and `waitForIndexBuilds` is refused (`INDEX_BUILD_FAILED`) |
| `changeOrder` set or unset on a type | applied in the commit that changes the schema, which builds the order from the entities the type holds, or drops it. The report has no line for it |
| A short code prefix changed or removed, a type declared again with another prefix than its stored codes hold or with none, or a prefix another type's stored codes hold | refused: a code is an entity's identity, and a type that took another's prefix would number from 1 again |
| Anything renamed | not inferred. `renameType`, `renameField` and `renameRelation` rename stored data in one unit, run from a migration |

Rows that predate a tightened rule are reported, not rewritten: fixing them is a migration's job, which knows what the
right value is.

The hash is of the canonical form: keys sorted, every default written out but a `changeOrder` that is false, which
is left out, and the lists whose order means nothing (a relation's endpoints, a `ref`'s types, an `enum`'s values)
sorted with a repeat kept once. So two schemas that mean the same thing have the same hash and an unchanged schema
costs one comparison at open.

## Errors

`SCHEMA_INVALID` lists every problem with its path and, where `declaredBy` is set, who declared it. Problems of form
(an unknown key, a missing or mistyped value) are all listed first; the names, references and index rules need the whole
document to read, so they're checked, and every one of their problems listed, once every value reads: an unknown key
is listed and doesn't stop them, and a missing or mistyped value does:

```
types.Message.indexes.text.fields.body: no such field on Message (declared by default-setup)
relations.parent_of.endpoints[1].target: no such type "Documnet"
```

## Generated from it

elmdb's Rust schema types are the definition. From them `cargo xtask generate` writes, into
`crates/elmdb-node/protocol/`, which the binding's package holds:

- the TypeScript types of the schema (`Schema`, `Schema.d.ts`), as declaration files: types only, which a consumer's
  compiler and API Extractor take as a package's declarations, imported as `elmdb/protocol/Schema.js`;
- the JSON Schema `$schema` names (`schema-1.json`), for an editor to complete and check a schema with. Its `$id` is
  the schema language's URL, `SCHEMA_LANGUAGE`, which `check-generated` holds; nothing is served at that URL
  (`../roadmap/deferred/supply-chain.md`). It is looser
  than the parser: it takes a key it doesn't know, and the `dot` metric and the `f16` and `i8` precisions the
  validator refuses, so a schema is valid once `open` or `setSchema` takes it, not once the JSON Schema does.

## apack's schema

apack doesn't write this document. Codegen reads each pack's manifest and shapes into its registration, and the host
builds the schema from the registered packs' (`toElmdbSchema`, EARS' `packages/ears/src/schema.ts`), refusing a
name two packs declare and naming both:

- **types, short code prefixes and indexes** from each `apack.json` entity entry. Its `indexes: ["pinned"]` is the
  manifest's shorthand for a value index per field, beside its `search` (a text index), `embed` (a vector index) and
  `substrings` (a trigram index);
- **fields** from the TypeScript shape (`rowRulesOf`, apack's `packages/apack-sdk/src/build/module-exports.ts`):
  `string`, `number` and `boolean` as themselves, a union of string literals as `enum`, an id tagged with its types
  (`EARS.EntityId<'X'>`) as `ref` to those the schema declares, `T[]` of one of these as `list`, and anything else — an
  object, a record, `unknown`, a date, a mixed union — as `any`; `?` as `optional` and `| null` as `nullable`, every
  field nullable for a pack that doesn't check nulls. A field a text, vector or trigram index reads is held to text or `any`;
- **relation kinds and roles** from `data.relations` and `data.roles`, every kind many-to-many.

`additionalFields` is `allow` for every apack type: a field written without being in the shape — an untyped write, an
entity with no shape — is taken, as an untyped twin's write must be. The SDK's own entity types carry the row rules the
SDK writes by hand, with no field types (apack's `docs/archive/plans/field-types-from-shapes.md`, Outcome).

## Concurrent processes

Declarations and index changes commit atomically. A schema change evaluates existing primary data under that same
write transaction; another process cannot insert data between the decision and the change. An already open handle
validates its cached schema fingerprint inside each schema-dependent transaction and returns `SCHEMA_CHANGED` when
the stored declaration differs. Close and reopen the handle to adopt it. An explicit `setSchema` evaluates its requested
declaration against the current stored one; it does not silently adopt a conflicting concurrent change.

A stale handle also refuses `setSchema`, including a request identical to the newer stored declaration. Close and
reopen before proposing schema changes; a setter cannot silently adopt or overwrite another process's declaration.
