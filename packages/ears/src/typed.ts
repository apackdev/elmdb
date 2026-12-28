import type { BatchResult, QueryAnswer, QuerySpec, RelationRow, TransactOptions } from 'elmdb';
import { type SyncCallback, type BatchSlot, type BatchWriter, type LinkOptions } from './batch.ts';
import type { CommitDelta, EdgeDirection, TransactReceipt } from './database.ts';
import type { BeforeCommitHook, EarsAdmin, EarsEngine, ClosureWatchHandle } from './engine.ts';
import type { AsyncQueryOptions, EmbeddingVector, EntityRow, QueryBuilder, SourceOptions } from './query.ts';
import type { WatchController } from './watch.ts';

/**
 * Compile-time branded entity ID and intra-batch slot utilities (`EARS.EntityId<'Task'>`).
 * Zero runtime overhead — branded IDs are plain strings and branded slots are `BatchSlot` instances.
 */
export namespace EARS {
  declare const entityTypeBrand: unique symbol;
  declare const batchSlotTypeBrand: unique symbol;

  /**
   * Branded external entity ID carrying its entity type name at compile time.
   * Assignable to `string`, while rejecting raw unbranded `string` values where a typed ID is expected.
   */
  export type EntityId<TName extends string = string> = string & {
    readonly [entityTypeBrand]: TName;
  };

  /**
   * External ID accepted by `upsert`: accepts either a matching branded `EARS.EntityId<TName>`
   * or a raw unbranded string, while rejecting a wrongly-branded `EARS.EntityId<OtherType>`.
   */
  export type UpsertId<TName extends string = string> =
    | EntityId<TName>
    | (string & { readonly [entityTypeBrand]?: never });

  /** Branded intra-batch slot returned by `TypedBatchWriter.create<TName>(...)`. */
  export type TypedBatchSlot<TName extends string = string> = BatchSlot & {
    readonly [batchSlotTypeBrand]: TName;
  };
}

/** Casts a raw string ID into a branded `EARS.EntityId<TName>` at zero runtime cost. */
export function asEntityId<TName extends string>(id: string): EARS.EntityId<TName> {
  return id as EARS.EntityId<TName>;
}

/** Compile-time schema contract accepted by `defineEars<TSchema>`. */
export interface EarsSchemaShape {
  /** The fields of each entity type, by its name. */
  readonly entities: { readonly [typeName: string]: object };
  /** The names of the relations, as a union of strings. */
  readonly relations?: string;
}

/** Entity type names declared in `TSchema`. */
export type EntityTypeName<TSchema extends EarsSchemaShape> = Extract<keyof TSchema['entities'], string>;

/** Relation kind names declared in `TSchema` (defaults to `string` when omitted). */
export type RelationKindName<TSchema extends EarsSchemaShape> =
  TSchema['relations'] extends string ? TSchema['relations'] : string;

/**
 * Runtime decoded value type produced by the symmetric `elmdb-wire` / N-API canonical codec:
 * - `Date` (`Timestamp`) round-trips losslessly as `Date`
 * - `Uint8Array` (`Bytes`) round-trips losslessly as `Uint8Array`
 * - `bigint` (`Int64`) decodes as `number` within JS safe integers and `bigint` outside
 * - other primitives keep their type, with its brand if it has one, as `EARS.EntityId` does
 * - arrays and plain objects decode recursively
 */
export type DecodedValue<T> =
  T extends string | number | boolean ? T
  : T extends Date ? Date
  : T extends Uint8Array ? Uint8Array
  : T extends bigint ? number | bigint
  : T extends readonly (infer U)[] ? readonly DecodedValue<U>[]
  : T extends object ? { readonly [K in keyof T]: DecodedValue<T[K]> }
  : T;

/** Decoded row field record derived directly from `DecodedValue` over entity schema fields. */
export type DecodedFields<TFields extends object> = {
  readonly [K in keyof TFields]: DecodedValue<TFields[K]>;
};

/**
 * Strongly typed entity row for entity type `TName` in `TSchema`.
 * Distributive over union `TName` so `ofTypes(['Project', 'Issue'])` narrows cleanly on `row.typeName`.
 */
export type TypedEntityRow<
  TSchema extends EarsSchemaShape,
  TName extends EntityTypeName<TSchema>,
> = TName extends EntityTypeName<TSchema>
  ? {
      readonly id: EARS.EntityId<TName>;
      readonly typeName: TName;
      readonly trashed: boolean;
      readonly fields: DecodedFields<TSchema['entities'][TName]>;
    }
  : never;

/** The names of the fields of `TFields` that an entity can do without. */
export type OptionalFieldKey<TFields extends object> = {
  [K in keyof TFields]-?: {} extends Pick<TFields, K> ? K : undefined extends TFields[K] ? K : never;
}[keyof TFields] & string;

/** `TFields` with any of them left out. One that holds `undefined` counts as left out. */
export type PartialOrUndefined<TFields extends object> = { [K in keyof TFields]?: TFields[K] | undefined };

/** `TFields`, whose optional ones may also hold `undefined`, which counts as left out. */
export type OptionalOrUndefined<TFields extends object> = {
  [K in keyof TFields]: {} extends Pick<TFields, K> ? TFields[K] | undefined : TFields[K];
};

/** Synchronous `beforeCommit` hook whose derived batch builder is typed to `TSchema`. */
export type TypedBeforeCommitHook<TSchema extends EarsSchemaShape> = (
  delta: CommitDelta,
) => void | Uint8Array | ((batch: TypedBatchWriter<TSchema>) => void);

/** Strongly typed options for `TypedEars.getEdges`. One that holds `undefined` counts as left out, except `targetId`. */
export interface TypedGetEdgesOptions<TSchema extends EarsSchemaShape> {
  /** The kind of relation. Default: every kind. */
  readonly relKind?: RelationKindName<TSchema>;
  /** Whether the relations leave the entity, arrive at it, or either. Default: `'out'`. */
  readonly dir?: EdgeDirection;
  /** The entity at the other end. Default: any. `undefined` throws, since it may be an ID that wasn't found. */
  readonly targetId?: EARS.EntityId<EntityTypeName<TSchema>>;
}

/** A relation returned by `TypedEars.getEdges`, with IDs that can be passed on to any typed call. */
export type TypedRelationRow<TSchema extends EarsSchemaShape> = Omit<RelationRow, 'relKind' | 'sourceId' | 'targetId'> & {
  readonly relKind: RelationKindName<TSchema>;
  readonly sourceId: EARS.EntityId<EntityTypeName<TSchema>>;
  readonly targetId: EARS.EntityId<EntityTypeName<TSchema>>;
};

/** Strongly typed `BatchWriter` scoped to `TSchema`. */
export interface TypedBatchWriter<TSchema extends EarsSchemaShape> {
  /**
   * Creates an entity, with a generated ID unless `externalId` gives one. The slot stands for it in later calls of this
   * batch.
   */
  create<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    fields: OptionalOrUndefined<TSchema['entities'][TName]>,
    externalId?: EARS.UpsertId<NoInfer<TName>>,
  ): EARS.TypedBatchSlot<TName>;
  /**
   * Changes the fields that `fields` names. `null` is stored as a value, and a field that holds `undefined` is left as
   * it is.
   */
  patch<TName extends EntityTypeName<TSchema>>(
    target: EARS.EntityId<TName> | EARS.TypedBatchSlot<TName>,
    fields: PartialOrUndefined<TSchema['entities'][TName]>,
  ): this;
  /**
   * Creates the entity `row.id` with the other fields of `row`, or changes those fields if it exists. Fields that `row`
   * does not name stay as they are.
   */
  upsert<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    row: { readonly id: EARS.UpsertId<NoInfer<TName>> } & Omit<PartialOrUndefined<TSchema['entities'][TName]>, 'id'>,
  ): this;
  /** Removes these fields. Only optional ones can be removed. */
  unset<TName extends EntityTypeName<TSchema>>(
    target: EARS.EntityId<TName> | EARS.TypedBatchSlot<TName>,
    fields: ReadonlyArray<OptionalFieldKey<TSchema['entities'][TName]>>,
  ): this;
  /** Hides an entity from queries until `restore()`. `get()` still returns it, with `trashed: true`. */
  trash(target: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>): this;
  /** Takes an entity out of the trash. */
  restore(target: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>): this;
  /** Deletes an entity for good, together with its relations. */
  destroy(target: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>): this;
  /**
   * Adds a relation from `source` to `target`. With `manyToMany` each call adds one more. Otherwise a second one
   * between the same two throws `RELATION_ALREADY_EXISTS`.
   */
  link(
    source: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>,
    relKind: RelationKindName<TSchema>,
    target: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>,
    opts?: LinkOptions,
  ): this;
  /** Removes the `relKind` relations from `source` to `target`. A missing or undefined argument throws; `unlinkAll` is the wide form. */
  unlink(
    source: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>,
    relKind: RelationKindName<TSchema>,
    target: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>,
  ): this;
  /** Removes every relation leaving `source`, of every kind. */
  unlinkAll(
    source: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>,
  ): this;
  /** Removes every `relKind` relation leaving `source`. An undefined `relKind` throws. */
  unlinkAll(
    source: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>,
    relKind: RelationKindName<TSchema>,
  ): this;
  /** The number of operations so far. */
  readonly length: number;
}

/** Strongly typed query entrypoints scoped to `TSchema`. */
export interface TypedQueryRoot<TSchema extends EarsSchemaShape> {
  /** Starts a query for the entities of one type. */
  of<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    opts?: SourceOptions,
  ): QueryBuilder<TypedEntityRow<TSchema, TName>>;
  /** Starts a query for the entities of any of these types. */
  ofTypes<TName extends EntityTypeName<TSchema>>(
    typeNames: readonly TName[],
    opts?: SourceOptions,
  ): QueryBuilder<TypedEntityRow<TSchema, TName>>;
  /** Starts a query for the entities of every type. Their fields are not typed. */
  allEntities(opts?: SourceOptions): QueryBuilder<EntityRow>;
  /** Starts a query for these entities, in this order. An ID that no entity has is left out. */
  ids<TName extends EntityTypeName<TSchema>>(
    ids: ReadonlyArray<EARS.EntityId<TName>>,
  ): QueryBuilder<TypedEntityRow<TSchema, TName>>;
  /** Runs a `QuerySpec`, such as one from `toSpec()`. */
  raw(spec: QuerySpec): QueryAnswer;
  /** Runs a `QuerySpec` on Node's worker pool. */
  rawAsync(spec: QuerySpec, opts?: AsyncQueryOptions): Promise<QueryAnswer>;
}

/** Strongly typed EARS facade returned by `defineEars<TSchema>(getEngine)`. */
export interface TypedEars<TSchema extends EarsSchemaShape> {
  /** The engine that `defineEars` was given. */
  readonly engine: () => EarsEngine;
  /** Queries, starting from `query.of(typeName)`. */
  readonly query: TypedQueryRoot<TSchema>;
  /** The engine's `watches`. */
  readonly watches: () => WatchController;
  /** The engine's `admin`. */
  readonly admin: () => EarsAdmin;
  /** The entity with this ID, trashed or not, or `null`. */
  get<TName extends EntityTypeName<TSchema>>(
    id: EARS.EntityId<TName>,
  ): TypedEntityRow<TSchema, TName> | null;
  /** One field of an entity: `null` if that is its value, `undefined` if there is no such entity or value. */
  getField<
    TName extends EntityTypeName<TSchema>,
    TField extends Extract<keyof TSchema['entities'][TName], string>,
  >(
    id: EARS.EntityId<TName>,
    field: TField,
  ): DecodedValue<TSchema['entities'][TName][TField]> | undefined;
  /** The relations of an entity. Default: those that leave it. */
  getEdges(
    id: EARS.EntityId<EntityTypeName<TSchema>>,
    opts?: TypedGetEdgesOptions<TSchema>,
  ): TypedRelationRow<TSchema>[];
  /** Creates an entity and returns its ID, which is generated unless `externalId` gives one. */
  create<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    fields: OptionalOrUndefined<TSchema['entities'][TName]>,
    externalId?: EARS.UpsertId<NoInfer<TName>>,
  ): EARS.EntityId<TName>;
  /**
   * Changes the fields that `fields` names. `null` is stored as a value, and a field that holds `undefined` is left as
   * it is.
   */
  patch<TName extends EntityTypeName<TSchema>>(
    id: EARS.EntityId<TName>,
    fields: PartialOrUndefined<TSchema['entities'][TName]>,
  ): BatchResult;
  /**
   * Creates the entity `row.id` with the other fields of `row`, or changes those fields if it exists. Fields that `row`
   * does not name stay as they are.
   */
  upsert<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    row: { readonly id: EARS.UpsertId<NoInfer<TName>> } & Omit<PartialOrUndefined<TSchema['entities'][TName]>, 'id'>,
  ): BatchResult;
  /** Removes these fields. Only optional ones can be removed. */
  unset<TName extends EntityTypeName<TSchema>>(
    id: EARS.EntityId<TName>,
    fields: ReadonlyArray<OptionalFieldKey<TSchema['entities'][TName]>>,
  ): BatchResult;
  /** Hides an entity from queries until `restore()`. `get()` still returns it, with `trashed: true`. */
  trash(id: EARS.EntityId<EntityTypeName<TSchema>>): BatchResult;
  /** Takes an entity out of the trash. */
  restore(id: EARS.EntityId<EntityTypeName<TSchema>>): BatchResult;
  /** Deletes an entity for good, together with its relations. */
  destroy(id: EARS.EntityId<EntityTypeName<TSchema>>): BatchResult;
  /**
   * Adds a relation from `sourceId` to `targetId`. With `manyToMany` each call adds one more. Otherwise a second one
   * between the same two throws `RELATION_ALREADY_EXISTS`.
   */
  link(
    sourceId: EARS.EntityId<EntityTypeName<TSchema>>,
    relKind: RelationKindName<TSchema>,
    targetId: EARS.EntityId<EntityTypeName<TSchema>>,
    opts?: LinkOptions,
  ): BatchResult;
  /** Removes the `relKind` relations from `sourceId` to `targetId`. A missing or undefined argument throws; `unlinkAll` is the wide form. */
  unlink(
    sourceId: EARS.EntityId<EntityTypeName<TSchema>>,
    relKind: RelationKindName<TSchema>,
    targetId: EARS.EntityId<EntityTypeName<TSchema>>,
  ): BatchResult;
  /** Removes every relation leaving `sourceId`, of every kind. Relations that point at it stay. */
  unlinkAll(sourceId: EARS.EntityId<EntityTypeName<TSchema>>): BatchResult;
  /** Removes every `relKind` relation leaving `sourceId`. An undefined `relKind` throws. */
  unlinkAll(sourceId: EARS.EntityId<EntityTypeName<TSchema>>, relKind: RelationKindName<TSchema>): BatchResult;
  /** Sets the vectors of an entity in a vector index, in place of those it had. */
  setEmbeddings(
    indexName: string,
    id: EARS.EntityId<EntityTypeName<TSchema>>,
    vectors: ReadonlyArray<EmbeddingVector>,
  ): void;
  /** As `EarsEngine.batch()`: makes all writes of `fn` in one commit. */
  batch(fn: (batch: TypedBatchWriter<TSchema>) => void): BatchResult;
  /** As `EarsEngine.read()`: runs `fn` on one snapshot. */
  read<T>(fn: SyncCallback<T>): T;
  /** As `EarsEngine.transact()`: runs `fn` in a write transaction, which a throw rolls back. */
  transact<T>(fn: SyncCallback<T>, opts?: TransactOptions): T;
  /** As `EarsEngine.transactWithReceipt()`: a `transact()` that also returns its commit. */
  transactWithReceipt<T>(fn: SyncCallback<T>, opts?: TransactOptions): TransactReceipt<T>;
  /** The latest commit. */
  lastCommit(): number;
  /** Adds 1 to a stored counter and returns it. The first is 1. */
  nextCounter(name: string): number;
  /** The value of a stored counter, or 0. */
  getCounter(name: string): number;
  /** Sets a stored counter. */
  setCounter(name: string, value: number): void;
  /**
   * As `EarsEngine.beforeCommit()`: calls `callback` in every commit that changes these types. Returns what ends that.
   */
  beforeCommit(
    typeNames: readonly EntityTypeName<TSchema>[] | null,
    callback: TypedBeforeCommitHook<TSchema>,
  ): () => void;
  /** As `EarsEngine.watch()`: calls `heard` with what `read` returns, now and whenever that may have changed. */
  watch<T>(read: SyncCallback<T>, heard: (value: T, commit: number) => void): ClosureWatchHandle;
}

/**
 * Creates a strongly-typed facade over a lazily-resolved `EarsEngine` getter.
 * Holds zero module-level state: callers control the engine lifecycle and binding.
 */
export function defineEars<TSchema extends EarsSchemaShape>(
  getEngine: () => EarsEngine,
): TypedEars<TSchema> {
  const query: TypedQueryRoot<TSchema> = {
    of<TName extends EntityTypeName<TSchema>>(typeName: TName, opts?: SourceOptions) {
      return getEngine().query.of(typeName, opts) as unknown as QueryBuilder<
        TypedEntityRow<TSchema, TName>
      >;
    },
    ofTypes<TName extends EntityTypeName<TSchema>>(typeNames: readonly TName[], opts?: SourceOptions) {
      return getEngine().query.ofTypes(typeNames, opts) as unknown as QueryBuilder<
        TypedEntityRow<TSchema, TName>
      >;
    },
    allEntities(opts?: SourceOptions) {
      return getEngine().query.allEntities(opts);
    },
    ids<TName extends EntityTypeName<TSchema>>(ids: ReadonlyArray<EARS.EntityId<TName>>) {
      return getEngine().query.ids(ids) as unknown as QueryBuilder<TypedEntityRow<TSchema, TName>>;
    },
    raw(spec) {
      return getEngine().query.raw(spec);
    },
    rawAsync(spec, opts) {
      return getEngine().query.rawAsync(spec, opts);
    },
  };

  return {
    engine: getEngine,
    query,
    watches: () => getEngine().watches,
    admin: () => getEngine().admin,
    get<TName extends EntityTypeName<TSchema>>(id: EARS.EntityId<TName>) {
      return getEngine().get(id) as TypedEntityRow<TSchema, TName> | null;
    },
    getField<
      TName extends EntityTypeName<TSchema>,
      TField extends Extract<keyof TSchema['entities'][TName], string>,
    >(id: EARS.EntityId<TName>, field: TField) {
      return getEngine().getField(id, field) as DecodedValue<TSchema['entities'][TName][TField]> | undefined;
    },
    getEdges(id, opts) {
      return getEngine().getEdges(id, opts) as TypedRelationRow<TSchema>[];
    },
    create<TName extends EntityTypeName<TSchema>>(
      typeName: TName,
      fields: OptionalOrUndefined<TSchema['entities'][TName]>,
      externalId?: EARS.EntityId<TName> | string,
    ): EARS.EntityId<TName> {
      return getEngine().create(typeName, fields as Record<string, unknown>, externalId) as EARS.EntityId<TName>;
    },
    patch(id, fields) {
      return getEngine().patch(id, fields as Record<string, unknown>);
    },
    upsert(typeName, row) {
      return getEngine().upsert(typeName, row as { readonly id: string } & Record<string, unknown>);
    },
    unset(id, fields) {
      return getEngine().unset(id, fields);
    },
    trash(id) {
      return getEngine().trash(id);
    },
    restore(id) {
      return getEngine().restore(id);
    },
    destroy(id) {
      return getEngine().destroy(id);
    },
    link(sourceId, relKind, targetId, opts) {
      return getEngine().link(sourceId, relKind, targetId, opts);
    },
    unlink(sourceId, relKind, targetId) {
      return getEngine().unlink(sourceId, relKind, targetId);
    },
    unlinkAll(...args: [sourceId: string, relKind?: string]) {
      return getEngine().unlinkAll(...(args as [string, string]));
    },
    setEmbeddings(indexName, id, vectors) {
      getEngine().setEmbeddings(indexName, id, vectors);
    },
    batch(fn) {
      return getEngine().batch(fn as unknown as (writer: BatchWriter) => void);
    },
    read(fn) {
      return getEngine().read(fn);
    },
    transact(fn, opts) {
      return getEngine().transact(fn, opts);
    },
    transactWithReceipt(fn, opts) {
      return getEngine().transactWithReceipt(fn, opts);
    },
    lastCommit() {
      return getEngine().lastCommit();
    },
    nextCounter(name) {
      return getEngine().nextCounter(name);
    },
    getCounter(name) {
      return getEngine().getCounter(name);
    },
    setCounter(name, value) {
      getEngine().setCounter(name, value);
    },
    beforeCommit(typeNames, callback) {
      // The typed writer is a compile-time view of the same runtime writer.
      // Preserve callback identity for the synchronous callback check.
      return getEngine().beforeCommit(typeNames, callback as unknown as BeforeCommitHook);
    },
    watch(read, heard) {
      return getEngine().watch(read, heard);
    },
  };
}
