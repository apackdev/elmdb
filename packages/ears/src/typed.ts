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
  readonly entities: { readonly [typeName: string]: object };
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
 * - arrays and plain objects decode recursively
 */
export type DecodedValue<T> =
  T extends Date ? Date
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

/** Synchronous `beforeCommit` hook whose derived batch builder is typed to `TSchema`. */
export type TypedBeforeCommitHook<TSchema extends EarsSchemaShape> = (
  delta: CommitDelta,
) => void | Uint8Array | ((batch: TypedBatchWriter<TSchema>) => void);

/** Strongly typed options for `TypedEars.getEdges`. */
export interface TypedGetEdgesOptions<TSchema extends EarsSchemaShape> {
  readonly relKind?: RelationKindName<TSchema>;
  readonly dir?: EdgeDirection;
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
  create<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    fields: TSchema['entities'][TName],
    externalId?: EARS.UpsertId<NoInfer<TName>>,
  ): EARS.TypedBatchSlot<TName>;
  patch<TName extends EntityTypeName<TSchema>>(
    target: EARS.EntityId<TName> | EARS.TypedBatchSlot<TName>,
    fields: Partial<TSchema['entities'][TName]>,
  ): this;
  upsert<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    row: { readonly id: EARS.UpsertId<NoInfer<TName>> } & Omit<Partial<TSchema['entities'][TName]>, 'id'>,
  ): this;
  unset<TName extends EntityTypeName<TSchema>>(
    target: EARS.EntityId<TName> | EARS.TypedBatchSlot<TName>,
    fields: ReadonlyArray<Extract<keyof TSchema['entities'][TName], string>>,
  ): this;
  trash(target: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>): this;
  restore(target: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>): this;
  destroy(target: EARS.EntityId<EntityTypeName<TSchema>> | EARS.TypedBatchSlot<EntityTypeName<TSchema>>): this;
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
  readonly length: number;
}

/** Strongly typed query entrypoints scoped to `TSchema`. */
export interface TypedQueryRoot<TSchema extends EarsSchemaShape> {
  of<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    opts?: SourceOptions,
  ): QueryBuilder<TypedEntityRow<TSchema, TName>>;
  ofTypes<TName extends EntityTypeName<TSchema>>(
    typeNames: readonly TName[],
    opts?: SourceOptions,
  ): QueryBuilder<TypedEntityRow<TSchema, TName>>;
  allEntities(opts?: SourceOptions): QueryBuilder<EntityRow>;
  ids<TName extends EntityTypeName<TSchema>>(
    ids: ReadonlyArray<EARS.EntityId<TName>>,
  ): QueryBuilder<TypedEntityRow<TSchema, TName>>;
  raw(spec: QuerySpec): QueryAnswer;
  rawAsync(spec: QuerySpec, opts?: AsyncQueryOptions): Promise<QueryAnswer>;
}

/** Strongly typed EARS facade returned by `defineEars<TSchema>(getEngine)`. */
export interface TypedEars<TSchema extends EarsSchemaShape> {
  readonly engine: () => EarsEngine;
  readonly query: TypedQueryRoot<TSchema>;
  readonly watches: () => WatchController;
  readonly admin: () => EarsAdmin;
  get<TName extends EntityTypeName<TSchema>>(
    id: EARS.EntityId<TName>,
  ): TypedEntityRow<TSchema, TName> | null;
  getField<
    TName extends EntityTypeName<TSchema>,
    TField extends Extract<keyof TSchema['entities'][TName], string>,
  >(
    id: EARS.EntityId<TName>,
    field: TField,
  ): DecodedValue<TSchema['entities'][TName][TField]> | undefined;
  getEdges(
    id: EARS.EntityId<EntityTypeName<TSchema>>,
    opts?: TypedGetEdgesOptions<TSchema>,
  ): TypedRelationRow<TSchema>[];
  create<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    fields: TSchema['entities'][TName],
    externalId?: EARS.UpsertId<NoInfer<TName>>,
  ): EARS.EntityId<TName>;
  patch<TName extends EntityTypeName<TSchema>>(
    id: EARS.EntityId<TName>,
    fields: Partial<TSchema['entities'][TName]>,
  ): BatchResult;
  upsert<TName extends EntityTypeName<TSchema>>(
    typeName: TName,
    row: { readonly id: EARS.UpsertId<NoInfer<TName>> } & Omit<Partial<TSchema['entities'][TName]>, 'id'>,
  ): BatchResult;
  unset<TName extends EntityTypeName<TSchema>>(
    id: EARS.EntityId<TName>,
    fields: ReadonlyArray<Extract<keyof TSchema['entities'][TName], string>>,
  ): BatchResult;
  trash(id: EARS.EntityId<EntityTypeName<TSchema>>): BatchResult;
  restore(id: EARS.EntityId<EntityTypeName<TSchema>>): BatchResult;
  destroy(id: EARS.EntityId<EntityTypeName<TSchema>>): BatchResult;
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
  setEmbeddings(
    indexName: string,
    id: EARS.EntityId<EntityTypeName<TSchema>>,
    vectors: ReadonlyArray<EmbeddingVector>,
  ): void;
  batch(fn: (batch: TypedBatchWriter<TSchema>) => void): BatchResult;
  read<T>(fn: SyncCallback<T>): T;
  transact<T>(fn: SyncCallback<T>, opts?: TransactOptions): T;
  transactWithReceipt<T>(fn: SyncCallback<T>, opts?: TransactOptions): TransactReceipt<T>;
  lastCommit(): number;
  nextCounter(name: string): number;
  getCounter(name: string): number;
  setCounter(name: string, value: number): void;
  beforeCommit(
    typeNames: readonly EntityTypeName<TSchema>[] | null,
    callback: TypedBeforeCommitHook<TSchema>,
  ): () => void;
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
      fields: TSchema['entities'][TName],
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
