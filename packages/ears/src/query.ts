import type { QueryAnswer, QuerySpec, Row } from 'elmdb';
import type { Hit } from 'elmdb/protocol/Hit.js';
import type { QueryFilter } from 'elmdb/protocol/QueryFilter.js';
import type { QueryScore } from 'elmdb/protocol/QueryScore.js';
import type { QuerySource } from 'elmdb/protocol/QuerySource.js';
import type { QueryStep } from 'elmdb/protocol/QueryStep.js';
import type { QueryTerminal } from 'elmdb/protocol/QueryTerminal.js';
import type { EarsDatabase, EdgeDirection, FusionMethod, SortDirection } from './database.ts';
import { EarsError, toEarsError } from './errors.ts';
import type { EarsOperationObserver } from './observer.ts';
import {
  ASYNC_QUERY_KEYS,
  checkOptions,
  DEGREES_ASYNC_KEYS,
  DEGREES_KEYS,
  FUSE_KEYS,
  HAS_LINK_KEYS,
  HITS_ASYNC_KEYS,
  HITS_KEYS,
  HOPS_KEYS,
  KEYSET_CURSOR_KEYS,
  LEIDEN_KEYS,
  ORDER_BY_KEYS,
  PPR_KEYS,
  readTargetId,
  RECENCY_KEYS,
  RESULT_KEYS,
  SEARCH_KEYS,
  SHORTEST_PATH_KEYS,
  SIMILARITY_KEYS,
  SOURCE_KEYS,
  WATCH_HITS_KEYS,
  WATCH_KEYS,
  WATCH_ROWS_KEYS,
} from './options.ts';
import type { WatchHandle, WatchOptions, WatchPump, UnindexedWalkWarning } from './watch.ts';

const TYPED_ARRAY_PROTO = Object.getPrototypeOf(Uint8Array.prototype) as Pick<Uint8Array, 'keys'>;
const TYPED_ARRAY_TAG_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, Symbol.toStringTag)?.get;
const TYPED_ARRAY_BUFFER_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'buffer')?.get;
const TYPED_ARRAY_BYTE_OFFSET_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'byteOffset')?.get;
const TYPED_ARRAY_BYTE_LENGTH_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'byteLength')?.get;
const DATE_GET_TIME = Date.prototype.getTime;
/** Node's own type checks where there are any: they need no exception to say no, as the getters below do. */
const NODE_TYPES = (globalThis as {
  process?: { getBuiltinModule?(id: string): { types?: NodeTypeChecks } | undefined };
}).process?.getBuiltinModule?.('node:util')?.types;

interface NodeTypeChecks {
  isDate(value: unknown): boolean;
  isAnyArrayBuffer(value: unknown): boolean;
}

function asRealDateMs(value: unknown): number | null {
  if (value === null || typeof value !== 'object') return null;
  if (NODE_TYPES && !NODE_TYPES.isDate(value)) return null;
  try {
    return DATE_GET_TIME.call(value);
  } catch {
    return null;
  }
}

/** The memory of `value` when it is a typed array of kind `tag`, whatever realm made it and whatever it pretends to be. */
function typedArrayMemory(value: unknown, tag: string): [ArrayBufferLike, number, number] | null {
  if (
    value === null
    || typeof value !== 'object'
    || !TYPED_ARRAY_TAG_GETTER
    || !TYPED_ARRAY_BUFFER_GETTER
    || !TYPED_ARRAY_BYTE_OFFSET_GETTER
    || !TYPED_ARRAY_BYTE_LENGTH_GETTER
  ) {
    return null;
  }
  try {
    if (TYPED_ARRAY_TAG_GETTER.call(value) !== tag) return null;
    const buffer = TYPED_ARRAY_BUFFER_GETTER.call(value) as ArrayBufferLike;
    const byteOffset = TYPED_ARRAY_BYTE_OFFSET_GETTER.call(value) as number;
    const byteLength = TYPED_ARRAY_BYTE_LENGTH_GETTER.call(value) as number;
    // Throws for a view that lies outside its buffer, which has shrunk or been transferred. Its length reads as 0.
    if (byteLength === 0) TYPED_ARRAY_PROTO.keys.call(value);
    return [buffer, byteOffset, byteLength];
  } catch {
    return null;
  }
}

function asRealUint8Array(value: unknown): Uint8Array | null {
  const memory = typedArrayMemory(value, 'Uint8Array');
  return memory && new Uint8Array(...memory);
}

function hasLoneSurrogate(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    const code = s.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = i + 1 < s.length ? s.charCodeAt(i + 1) : 0;
      if (next >= 0xdc00 && next <= 0xdfff) {
        i++;
      } else {
        return true;
      }
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return true;
    }
  }
  return false;
}

/** Canonical entity row returned by `get` and row-returning queries. */
export type EntityRow<
  TName extends string = string,
  TFields extends object = Record<string, unknown>,
> = {
  readonly id: string;
  readonly typeName: TName;
  readonly trashed: boolean;
  readonly fields: Readonly<TFields>;
};

/** Valid field name union for `TResult` (falls back to `string` for untyped `EntityRow`). */
export type EntityFieldKey<TResult extends EntityRow> = TResult extends EntityRow
  ? Extract<keyof TResult['fields'], string>
  : never;

/**
 * Entity row whose `fields` are narrowed to a statically-known projected subset of keys,
 * preserving requiredness on required fields and optionality on optional fields.
 * When passed a tuple `TKeys` containing any union-typed element (e.g. `[cond ? 'a' : 'b']`),
 * automatically degrades to `PartialProjectedEntityRow` for soundness.
 */
export type ProjectedEntityRow<
  TResult extends EntityRow,
  TKey extends string | readonly string[] = string,
> = TKey extends readonly string[]
  ? number extends TKey['length']
    ? PartialProjectedEntityRow<TResult, TKey[number]>
    : true extends {
          [I in Extract<keyof TKey, `${number}`>]: [TKey[I]] extends [infer Elem extends string]
            ? string extends Elem
              ? true
              : { [K in Elem]: [Elem] extends [K] ? false : true }[Elem]
            : false;
        }[Extract<keyof TKey, `${number}`>]
      ? PartialProjectedEntityRow<TResult, TKey[number]>
      : TResult extends EntityRow
        ? Omit<TResult, 'fields'> & {
            readonly fields: Readonly<
              Pick<
                TResult['fields'],
                string extends TKey[number] ? keyof TResult['fields'] : Extract<TKey[number], keyof TResult['fields']>
              >
            >;
          }
        : never
  : TResult extends EntityRow
    ? Omit<TResult, 'fields'> & {
        readonly fields: Readonly<
          Pick<
            TResult['fields'],
            string extends TKey ? keyof TResult['fields'] : Extract<TKey, keyof TResult['fields']>
          >
        >;
      }
    : never;

/**
 * Entity row returned when projecting with a dynamic runtime field array (`readonly K[]`)
 * whose exact keys are not statically known, so every field may be omitted (`Partial`).
 */
export type PartialProjectedEntityRow<
  TResult extends EntityRow,
  TKey extends string = string,
> = TResult extends EntityRow
  ? Omit<TResult, 'fields'> & {
      readonly fields: Readonly<
        Partial<
          Pick<
            TResult['fields'],
            string extends TKey ? keyof TResult['fields'] : Extract<TKey, keyof TResult['fields']>
          >
        >
      >;
    }
  : never;

/** A scored entity returned by `QueryBuilder.hits()`. `row` is there when the options name `fields`. */
export type EntityHit<TResult extends EntityRow = EntityRow> = TResult extends EntityRow
  ? Omit<Hit, 'id' | 'row'> & {
      id: TResult['id'];
      row?: PartialProjectedEntityRow<TResult>;
    }
  : never;

/** Type of the values that `field` holds in the entities of a query. */
export type EntityFieldValue<
  TResult extends EntityRow,
  TField extends EntityFieldKey<TResult>,
> = TResult extends EntityRow
  ? TField extends keyof TResult['fields'] ? NonNullable<TResult['fields'][TField]> : never
  : never;

/** What `field` of the entities of a query can be filtered by. */
export type EntityFieldFilter<
  TResult extends EntityRow,
  TField extends EntityFieldKey<TResult>,
> = WhereInput<TResult extends EntityRow ? (TField extends keyof TResult['fields'] ? TResult['fields'][TField] : never) : never>;

/** An embedding: one number for each of the vector index's `dims`. */
export type EmbeddingVector = readonly number[] | Float32Array;

/** Page result returned by `QueryBuilder.page()` and `QueryBuilder.pageAsync()`. */
export interface QueryPage<TResult> {
  /** The rows of this page, in order. */
  readonly rows: TResult[];
  /**
   * Where the next page starts, for `afterCursor()`. A page with rows of a query with a `limit()` has one, the last
   * page too: the page after that is empty and has none.
   */
  readonly nextCursor?: string;
}

/** Options for source selectors (`of`, `ofTypes`, `allEntities`). */
export interface SourceOptions {
  /** Whether trashed entities are included. Default: `false`. */
  readonly includeTrashed?: boolean;
}

/**
 * What a filter can compare a field with that holds `TValue`: any value of that kind. So any string will do for a field
 * of certain strings or of references. A timestamp can be given in milliseconds, or as `{ ms, ns }`.
 */
export type FilterValue<TValue> =
  unknown extends TValue ? unknown
  : TValue extends string ? string
  : TValue extends number | bigint ? number | bigint
  : TValue extends boolean ? boolean
  : TValue extends Date ? Date | number | bigint | { readonly ms: number | bigint; readonly ns?: number }
  : TValue extends Uint8Array ? Uint8Array | readonly number[]
  : TValue extends readonly (infer TItem)[] ? readonly (FilterValue<TItem> | null)[]
  : TValue extends object ? object
  : never;

/** The bound of a range of the values that a field with `TValue` holds: `null`, which fits none, for one without an order. */
export type FilterBound<TValue> =
  unknown extends TValue ? unknown
  : (TValue extends string | number | bigint | boolean | Date ? FilterValue<TValue> : never) | null;

/** The operand of a filter by a part of a text, for a field that holds `TValue`: only one with strings has a text. */
export type FilterText<TValue> =
  unknown extends TValue ? string : TValue extends string ? string : never;

/**
 * Ergonomic field filter operator shorthand accepted by `QueryBuilder.where(field, predicate)`, for a field that holds
 * `TValue`. The operators given are all required to match, and one that holds `undefined` throws.
 *
 * `gt`, `gte`, `lt` and `lte` compare strings, numbers, booleans and timestamps. On a field of references, bytes, lists
 * or objects they throw `INVALID_ARGUMENT`.
 */
export interface FieldPredicate<TValue = unknown> {
  /** Equal to this value. */
  readonly eq?: FilterValue<TValue> | null;
  /** Not equal to this value. */
  readonly ne?: FilterValue<TValue> | null;
  /** Equal to one of these values. */
  readonly in?: readonly (FilterValue<TValue> | null)[];
  /** Greater than this value. */
  readonly gt?: FilterBound<TValue>;
  /** Greater than or equal to this value. */
  readonly gte?: FilterBound<TValue>;
  /** Less than this value. */
  readonly lt?: FilterBound<TValue>;
  /** Less than or equal to this value. */
  readonly lte?: FilterBound<TValue>;
  /** A string that starts with this one, in the same case. */
  readonly startsWith?: FilterText<TValue>;
  /** A string that this one is part of in any case, or a list with such a string. */
  readonly contains?: FilterText<TValue | ListItem<TValue>>;
  /**
   * A string that this regular expression matches, or a list with such a string. Case counts, unless it starts with
   * `(?i)`. It can't look ahead or behind, nor refer back to a group.
   */
  readonly regex?: FilterText<TValue | ListItem<TValue>>;
  /** `true` for entities whose value is `null` or missing, `false` for the others. */
  readonly isNull?: boolean;
  /** `true` for entities with a value that is not `null`, `false` for the others. */
  readonly isPresent?: boolean;
}

/** The items of `TValue` if it is a list. */
export type ListItem<TValue> = TValue extends readonly (infer TItem)[] ? TItem : never;

/**
 * Value or predicate shorthand accepted by `QueryBuilder.where(field, valueOrPredicate)`, for a field that holds `TValue`.
 */
export type WhereInput<TValue = unknown> =
  | Extract<string | number | bigint | boolean | Uint8Array | Date, FilterValue<TValue>>
  | null
  | FieldPredicate<TValue>;

/** Options for `QueryBuilder.search(...)` (BM25F full-text search). */
export interface SearchOptions {
  /** Whether an entity has to have every word of the query instead of any. Default: `false`. */
  readonly requireAll?: boolean;
  /** Whether a word of the query also stands for the words that start with it. Default: `false`. */
  readonly prefix?: boolean;
  /** Words that an entity also has to have, next to each other and in this order. */
  readonly phrase?: readonly string[];
  /** Keeps the best `topK` matches. Default: all of them. */
  readonly topK?: number;
}

/** What a query asks of an `AbortSignal`. Named here, so that these types need neither the DOM's nor Node's. */
export interface AbortSignalLike {
  /** Whether the signal has aborted. */
  readonly aborted: boolean;
  /** What it was aborted with. */
  readonly reason?: unknown;
  /** Calls `listener` once the signal aborts. */
  addEventListener(type: 'abort', listener: () => void): void;
  /** Takes back `addEventListener` with the same `listener`. */
  removeEventListener(type: 'abort', listener: () => void): void;
}

/** Options that every `*Async` query method takes. */
export interface AsyncQueryOptions {
  /**
   * Stops the query when it aborts, as `AbortController.signal` or `AbortSignal.timeout(ms)` does. Once the query has
   * stopped, its promise rejects with `CANCELLED`, whose `cause` is the signal's `reason`.
   */
  readonly signal?: AbortSignalLike | undefined;
}

/** Options for `QueryBuilder.hits(...)` and `QueryBuilder.hitsAsync(...)`. */
export interface HitsOptions {
  /** Gives each hit a `row` with these fields. Without it hits have no `row`. */
  readonly fields?: readonly string[];
  /**
   * Whether each hit says where the words of `search()` were found: for each field a list of `[element, start, end]`,
   * with `start` and `end` in UTF-16 units as in `slice()`. `element` is the position in a field that is an array, or
   * 0. Default: `false`.
   */
  readonly highlights?: boolean;
}

/** Options for `QueryBuilder.watchHits(...)`. */
export interface WatchHitsOptions extends WatchOptions, HitsOptions {}

/** Options for `QueryBuilder.watch(...)`. */
export interface WatchRowsOptions<TField extends string = string> extends WatchOptions {
  /** Optional list of field names to project on delivered rows. */
  readonly fields?: readonly TField[];
}

/** Options for `QueryBuilder.recency(...)`. */
export interface RecencyOptions {
  /** The time to measure age from, in milliseconds since 1970. */
  readonly nowMs: number;
  /** The age at which the score is a half, in milliseconds. */
  readonly halfLifeMs: number;
}

/** Options for `QueryBuilder.fuse(...)`. */
export interface FuseOptions {
  /** `'rrf'` adds up reciprocal ranks, `'linear'` normalized scores. Default: `'rrf'`. */
  readonly method?: FusionMethod;
  /** The constant `k` of `'rrf'`: the higher, the less the first ranks stand out. Default: 60. */
  readonly rrfK?: number;
}

/** Options for `QueryBuilder.hops(...)`. */
export interface HopsOptions {
  /** The kinds of relation to follow. Default: every kind. */
  readonly relKinds?: readonly string[];
  /** Which relations to follow, seen from the entity. Default: `'out'`. */
  readonly dir?: EdgeDirection;
  /** The least number of relations between a result and a start. 0 includes the starts. Default: 1. */
  readonly minHops?: number;
  /** The most relations to follow from a start. */
  readonly maxHops: number;
}

/** Options for `QueryBuilder.shortestPath(...)`. */
export interface ShortestPathOptions {
  /** The kinds of relation to follow. Default: every kind. */
  readonly relKinds?: readonly string[];
  /** Which relations to follow, seen from the entity. Default: `'out'`. */
  readonly dir?: EdgeDirection;
  /** The most relations that the path may have. Without a path that short there are no results. */
  readonly maxHops: number;
}

/** Options for `QueryBuilder.hasLink(...)`. One that holds `undefined` counts as left out, except `targetId`. */
export interface HasLinkOptions {
  /** The kinds of relation that count. Default: every kind. */
  readonly relKinds?: readonly string[];
  /** Whether the relation leaves the entity, arrives at it, or either. Default: `'out'`. */
  readonly dir?: EdgeDirection;
  /** The entity at the other end. Default: any. `undefined` throws, since it may be an ID that wasn't found. */
  readonly targetId?: string;
}

/** Options for `QueryBuilder.orderBy(...)`. */
export interface OrderByOptions {
  /** Sorts strings as this language does, such as `'de'` or `'sv'`. Default: by code point. */
  readonly locale?: string;
}

/** Keyset pagination cursor for `QueryBuilder.after(...)`: what the order reads of the last row that was seen. */
export interface KeysetCursor {
  /** Its ID, which every order needs. */
  readonly id: string;
  /** Its score. An order by score needs it, and the others ignore it. */
  readonly score?: number;
  /**
   * Its value of the field that the order is by. An order by a field needs this key, with `null` or `undefined` for a row
   * that has no value. The others refuse a value.
   */
  readonly value?: unknown;
}

/** Options for `QueryBuilder.ppr(...)` (Personalized PageRank). */
export interface PprOptions {
  /** The kinds of relation to follow. Default: every kind. */
  readonly relKinds?: readonly string[];
  /** Whether a relation counts for its `weight` instead of for 1. Default: `false`. */
  readonly weighted?: boolean;
  /** The chance of following a relation instead of going back to a seed. Default: 0.85. */
  readonly damping?: number;
  /** The most rounds to compute, at most 10,000. Default: 50. */
  readonly iterations?: number;
  /** Stops once a round changes the scores by less than this in total. Default: 1e-6. */
  readonly tolerance?: number;
}

/** Options for `QueryBuilder.leiden(...)` community detection. */
export interface LeidenOptions {
  /** The kinds of relation to follow. Default: every kind. */
  readonly relKinds?: readonly string[];
  /** Whether a relation counts for its `weight` instead of for 1. Default: `false`. */
  readonly weighted?: boolean;
  /** Higher gives more and smaller groups. Default: 1. */
  readonly resolution?: number;
  /** The start of the random choices. The same seed gives the same groups. Default: 42. */
  readonly seed?: number;
  /** The most rounds to compute, at most 10,000. Default: 10. */
  readonly iterations?: number;
}

/** Options for `QueryBuilder.jaccard(...)` and `QueryBuilder.adamicAdar(...)`. */
export interface SimilarityOptions {
  /** The kinds of relation that count. Default: every kind. */
  readonly relKinds?: readonly string[];
  /** Which relations count, seen from the entity. Default: `'both'`. */
  readonly dir?: EdgeDirection;
}

/** Options for `QueryBuilder.degrees(...)`. */
export interface DegreesOptions {
  /** The kinds of relation that count. Default: every kind. */
  readonly relKinds?: readonly string[];
  /** Which relations count, seen from the entity. Default: `'both'`. */
  readonly dir?: EdgeDirection;
}

/** Result of `QueryBuilder.minMax(...)`. Both are `null` when no entity has a value. */
export interface MinMaxResult<TValue = unknown> {
  /** The least value. */
  readonly min: TValue | null;
  /** The greatest value. */
  readonly max: TValue | null;
}

/** Result of `QueryBuilder.graphTopo()`. */
export interface GraphTopoResult {
  /** All entities, each before those it has relations to. The entities of a cycle are next to each other. */
  readonly order: string[];
  /** The number of groups of entities that reach each other and so have no order. */
  readonly cycles: number;
}

/** Result of `QueryBuilder.graphPpr()`. */
export interface GraphPprResult {
  /** The entities with their scores, the highest first. */
  readonly scores: Hit[];
  /** Whether the scores came to rest, within `tolerance`, before `iterations` ran out. */
  readonly converged: boolean;
  /** How many rounds were computed. */
  readonly iterations: number;
}

const PREDICATE_KEYS: Readonly<Record<keyof FieldPredicate, true>> = Object.freeze({
  eq: true,
  ne: true,
  in: true,
  gt: true,
  gte: true,
  lt: true,
  lte: true,
  startsWith: true,
  contains: true,
  regex: true,
  isNull: true,
  isPresent: true,
});

const GRAPH_ANALYZE_STEP_KINDS: Readonly<Record<string, true>> = Object.freeze({
  graphPpr: true,
  graphWeakComponents: true,
  graphScc: true,
  graphTopoSort: true,
  graphLeiden: true,
  graphJaccard: true,
  graphAdamicAdar: true,
});

const MAX_INPUT_ARRAY_LEN = 1_000_000;
/** How many rows `first()` reads for `filterLocal()` to find one in, before it reads them all */
const FIRST_LOCAL_ROWS = 64;

const arrayBufferByteLengthGetter = Object.getOwnPropertyDescriptor(
  ArrayBuffer.prototype,
  'byteLength',
)?.get;

const sharedArrayBufferByteLengthGetter =
  typeof SharedArrayBuffer === 'function'
    ? Object.getOwnPropertyDescriptor(SharedArrayBuffer.prototype, 'byteLength')?.get
    : undefined;

function isRealBinaryBuffer(value: unknown): boolean {
  if (typeof value !== 'object' || value === null) return false;
  if (ArrayBuffer.isView(value)) return true;
  if (NODE_TYPES) return NODE_TYPES.isAnyArrayBuffer(value);
  if (arrayBufferByteLengthGetter !== undefined) {
    try {
      arrayBufferByteLengthGetter.call(value);
      return true;
    } catch {
      // Not an ArrayBuffer instance.
    }
  }
  if (sharedArrayBufferByteLengthGetter !== undefined) {
    try {
      sharedArrayBufferByteLengthGetter.call(value);
      return true;
    } catch {
      // Not a SharedArrayBuffer instance.
    }
  }
  return false;
}

type RowsTerminal = Extract<QueryTerminal, { kind: 'rows' }>;
type LocalProjection = (row: Row) => Row;

function copyBoundedArray<T>(values: readonly T[], label: string): T[] {
  if (!Array.isArray(values)) {
    throw new EarsError('INVALID_ARGUMENT', `${label} must be an array`);
  }
  if (values.length > MAX_INPUT_ARRAY_LEN) {
    throw new EarsError('INVALID_ARGUMENT', `${label} exceeds maximum length (${MAX_INPUT_ARRAY_LEN})`);
  }
  const out = new Array<T>(values.length);
  for (let i = 0; i < values.length; i += 1) {
    out[i] = values[i] as T;
  }
  return out;
}

/** A copy of an embedding as the plain numbers a `QuerySpec` holds, so its caller may reuse the array */
function copyVector(vector: EmbeddingVector): number[] {
  const memory = typedArrayMemory(vector, 'Float32Array');
  if (memory === null && !Array.isArray(vector)) {
    throw new EarsError('INVALID_ARGUMENT', 'near() vector must be an array of numbers or a Float32Array');
  }
  if (memory === null) return copyBoundedArray(vector as readonly number[], 'near() vector');
  const [buffer, byteOffset, byteLength] = memory;
  return copyBoundedArray(Array.from(new Float32Array(buffer, byteOffset, byteLength / 4)), 'near() vector');
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (
    typeof value !== 'object'
    || value === null
    || Array.isArray(value)
    || isRealBinaryBuffer(value)
    || asRealDateMs(value) !== null
  ) {
    return false;
  }
  const proto = Object.getPrototypeOf(value) as unknown;
  return proto === Object.prototype || proto === null;
}

const MAX_QUERY_VALUE_DEPTH = 64;
// A raw filter can wrap a literal in up to 128 filter nodes, each with
// an intervening filters array. The native codec enforces each limit.
const MAX_QUERY_TREE_DEPTH = 2 * 128 + MAX_QUERY_VALUE_DEPTH;

function copyQueryInput<T extends QueryFilter | QueryScore>(value: T, maxDepth = MAX_QUERY_TREE_DEPTH): T {
  // Use the same literal copier for raw filters as for field predicates.
  // In particular, copy only the visible bytes, including shared views.
  return normalizeQueryValue(value, {
    seen: new Set<object>(), maxDepth, remaining: MAX_INPUT_ARRAY_LEN,
  }) as T;
}

function normalizeQueryValue(
  value: unknown,
  state = { seen: new Set<object>(), maxDepth: MAX_QUERY_VALUE_DEPTH, remaining: MAX_INPUT_ARRAY_LEN },
  depth = 0,
): unknown {
  if (state.remaining-- === 0) {
    throw new EarsError('INVALID_ARGUMENT', 'Query input exceeds maximum node count');
  }
  if (value === null || typeof value === 'boolean' || typeof value === 'string') {
    return value;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new EarsError('INVALID_ARGUMENT', `Query numeric value must be finite (got ${String(value)})`);
    }
    return value;
  }
  if (value === undefined) {
    throw new EarsError('INVALID_ARGUMENT', 'Query value cannot be undefined');
  }
  if (typeof value === 'bigint') {
    if (value < -9223372036854775808n || value > 9223372036854775807n) {
      throw new EarsError('INVALID_ARGUMENT', 'BigInt query value is outside signed 64-bit integer range');
    }
    return value;
  }
  if (typeof value === 'symbol' || typeof value === 'function') {
    throw new EarsError('INVALID_ARGUMENT', `Unsupported query value type '${typeof value}'`);
  }
  const realBytes = asRealUint8Array(value);
  if (realBytes !== null) {
    // Pass a clean same-realm Uint8Array copy directly into the lossless canonical query codec.
    return new Uint8Array(realBytes);
  }
  const dateMs = asRealDateMs(value);
  if (dateMs !== null) {
    if (!Number.isFinite(dateMs)) {
      throw new EarsError('INVALID_ARGUMENT', 'Invalid Date passed to query filter or cursor');
    }
    // Pass a genuine Date directly into the lossless canonical query codec.
    return new Date(Math.trunc(dateMs));
  }
  if (Array.isArray(value) || isPlainRecord(value)) {
    if (depth >= state.maxDepth) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        `Query value exceeds maximum nesting depth (${state.maxDepth})`,
      );
    }
    if (state.seen.has(value)) {
      throw new EarsError('INVALID_ARGUMENT', 'Cyclic reference in query value');
    }
    state.seen.add(value);
    try {
      if (Array.isArray(value)) {
        const length = value.length;
        if (length > MAX_INPUT_ARRAY_LEN) {
          throw new EarsError(
            'INVALID_ARGUMENT',
            `Query value array exceeds maximum length (${MAX_INPUT_ARRAY_LEN})`,
          );
        }
        const out: unknown[] = [];
        for (let i = 0; i < length; i++) {
          out.push(normalizeQueryValue(value[i], state, depth + 1));
        }
        return out;
      }
      const out: Record<string, unknown> = {};
      for (const key of Object.keys(value)) {
        if (key === '__proto__') {
          throw new EarsError('INVALID_ARGUMENT', "Reserved key '__proto__' is not allowed in query values");
        }
        if (hasLoneSurrogate(key)) {
          throw new EarsError('INVALID_ARGUMENT', 'Query object key contains an unpaired UTF-16 surrogate');
        }
        const v = value[key];
        if (v !== undefined) out[key] = normalizeQueryValue(v, state, depth + 1);
      }
      return out;
    } finally {
      state.seen.delete(value);
    }
  }
  let ctorName: string = typeof value;
  try {
    if (typeof value === 'object' && value !== null && value.constructor && typeof value.constructor.name === 'string') {
      ctorName = value.constructor.name;
    }
  } catch {
    ctorName = 'object';
  }
  throw new EarsError('INVALID_ARGUMENT', `Unsupported non-plain query value of type '${ctorName}'`);
}

function compileFieldPredicate(field: string, valueOrPredicate: unknown): QueryFilter {
  if (valueOrPredicate === undefined) {
    throw new EarsError('INVALID_ARGUMENT', `Filter value for field '${field}' cannot be undefined`);
  }
  if (!isPlainRecord(valueOrPredicate)) {
    return { op: 'eq', field, value: normalizeQueryValue(valueOrPredicate) };
  }

  const keys = Object.keys(valueOrPredicate);
  if (keys.length === 0) {
    throw new EarsError(
      'INVALID_ARGUMENT',
      `Empty filter predicate for field '${field}' (use where({ op: 'eq', field: '${field}', value: {} }) to match an empty object)`,
    );
  }
  const unknownKeys = keys.filter((k) => !Object.prototype.hasOwnProperty.call(PREDICATE_KEYS, k));
  if (unknownKeys.length > 0) {
    throw new EarsError(
      'INVALID_ARGUMENT',
      `Unknown filter predicate key(s) for field '${field}': ${unknownKeys.join(', ')} (use { eq: obj } to match a plain object value)`,
    );
  }

  // Each operator is read once, so that what is checked here is what is compiled below.
  const given: Record<string, unknown> = {};
  for (const key of keys) {
    const operand = valueOrPredicate[key];
    if (operand === undefined) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        `Filter '${key}' for field '${field}' is undefined; leave the key out to filter without it`,
      );
    }
    given[key] = operand;
  }
  const pred = given as FieldPredicate;
  if (pred.gt !== undefined && pred.gte !== undefined) {
    throw new EarsError(
      'INVALID_ARGUMENT',
      `Conflicting lower range bounds for field '${field}': specify either 'gt' or 'gte', not both`,
    );
  }
  if (pred.lt !== undefined && pred.lte !== undefined) {
    throw new EarsError(
      'INVALID_ARGUMENT',
      `Conflicting upper range bounds for field '${field}': specify either 'lt' or 'lte', not both`,
    );
  }

  const filters: QueryFilter[] = [];
  if (pred.eq !== undefined) {
    filters.push({ op: 'eq', field, value: normalizeQueryValue(pred.eq) });
  }
  if (pred.ne !== undefined) {
    filters.push({ op: 'ne', field, value: normalizeQueryValue(pred.ne) });
  }
  const values = pred.in;
  if (values !== undefined) {
    if (!Array.isArray(values)) {
      throw new EarsError('INVALID_ARGUMENT', `Filter 'in' predicate for field '${field}' must be an array`);
    }
    // Budget the whole filter as in the raw spelling. The filter and its
    // values array wrap each literal in two additional containers.
    filters.push(copyQueryInput({ op: 'in', field, values }, MAX_QUERY_VALUE_DEPTH + 2));
  }
  if (pred.gt !== undefined || pred.gte !== undefined || pred.lt !== undefined || pred.lte !== undefined) {
    const low: [unknown, boolean] | undefined =
      pred.gte !== undefined
        ? [normalizeQueryValue(pred.gte), true]
        : pred.gt !== undefined
          ? [normalizeQueryValue(pred.gt), false]
          : undefined;
    const high: [unknown, boolean] | undefined =
      pred.lte !== undefined
        ? [normalizeQueryValue(pred.lte), true]
        : pred.lt !== undefined
          ? [normalizeQueryValue(pred.lt), false]
          : undefined;
    filters.push({
      op: 'range',
      field,
      ...(low !== undefined && { low }),
      ...(high !== undefined && { high }),
    });
  }
  if (pred.startsWith !== undefined) {
    filters.push({ op: 'startsWith', field, prefix: pred.startsWith });
  }
  if (pred.contains !== undefined) {
    filters.push({ op: 'contains', field, needle: pred.contains });
  }
  if (pred.regex !== undefined) {
    filters.push({ op: 'regex', field, pattern: pred.regex });
  }
  if (pred.isNull !== undefined) {
    filters.push(
      pred.isNull
        ? { op: 'isNull', field }
        : { op: 'not', filter: { op: 'isNull', field } },
    );
  }
  if (pred.isPresent !== undefined) {
    filters.push(
      pred.isPresent
        ? { op: 'isPresent', field }
        : { op: 'not', filter: { op: 'isPresent', field } },
    );
  }
  if (filters.length === 0) {
    throw new EarsError('INVALID_ARGUMENT', `Empty filter predicate for field '${field}'`);
  }
  return filters.length === 1 ? filters[0]! : { op: 'and', filters };
}

function isGraphAnalyzeStep(step: QueryStep | undefined): boolean {
  return step !== undefined && Object.prototype.hasOwnProperty.call(GRAPH_ANALYZE_STEP_KINDS, step.kind);
}

function isGraphHitsStep(step: QueryStep | undefined): boolean {
  return step !== undefined && (step.kind === 'graphJaccard' || step.kind === 'graphAdamicAdar');
}

/**
 * Immutable algebraic fluent query builder compiling 1:1 to elmdb `QuerySpec`.
 *
 * Every combinator returns a new `QueryBuilder` so base queries can be safely shared and branched.
 */
export interface QueryBuilder<TResult extends EntityRow = EntityRow> {
  /** Adds a raw `QueryFilter` AST or a `where(field, valueOrPredicate)` filter step. */
  where(filter: QueryFilter): QueryBuilder<TResult>;
  /** Keeps the entities whose `field` equals a value or fits a predicate such as `{ gte: 3, lt: 7 }`. */
  where<TField extends EntityFieldKey<TResult>>(
    field: TField,
    valueOrPredicate: EntityFieldFilter<TResult, TField>,
  ): QueryBuilder<TResult>;
  /** Adds a negated filter step (`NOT filter`). */
  whereNot(filter: QueryFilter): QueryBuilder<TResult>;
  /** Adds a disjunctive filter step (`OR filters`). */
  whereAny(filters: readonly QueryFilter[]): QueryBuilder<TResult>;
  /** Adds a conjunctive filter step (`AND filters`). */
  whereAll(filters: readonly QueryFilter[]): QueryBuilder<TResult>;
  /** Filters to entities having a matching relation edge. */
  hasLink(opts?: HasLinkOptions): QueryBuilder<TResult>;

  /** BM25F full-text search scoring step. */
  search(index: string, query: string, opts?: SearchOptions): QueryBuilder<TResult>;
  /**
   * Scores by how near an embedding is to `vector`, and keeps the best `topK`. Approximate up to a `topK` of 128, or
   * 64 for an index with `sq4`. Above that every vector is compared.
   */
  near(index: string, vector: EmbeddingVector, topK: number): QueryBuilder<TResult>;
  /** As `near()`, with the embedding of the entity `seedId`. */
  like(index: string, seedId: string, topK: number): QueryBuilder<TResult>;
  /**
   * Scores by a rank index. Fails with `INDEX_NOT_READY` until its scores have been computed once, which `flush()`,
   * `driveBackgroundWork()` and `autoMaintain` do. Later writes count from the next such run on, until which a new
   * entity scores 0.
   */
  ranked(index: string): QueryBuilder<TResult>;
  /** Scores by how few edits, at most `maxDistance`, turn `query` into the field's text. A value index on the field helps. */
  fuzzy(field: EntityFieldKey<TResult>, query: string, maxDistance: 0 | 1 | 2): QueryBuilder<TResult>;
  /**
   * Scores by how recent the time in `field` is: 1 at `nowMs` or after it, and half as much for each `halfLifeMs` before
   * it. The time is a timestamp, or any number of milliseconds since 1970, with a fraction or without. Entities that have
   * neither are left out, and a field that can hold neither is refused.
   */
  recency(field: EntityFieldKey<TResult>, opts: RecencyOptions): QueryBuilder<TResult>;
  /** Multi-signal score fusion (Reciprocal Rank Fusion or normalized linear blend). */
  fuse(inputs: ReadonlyArray<readonly [QueryScore, number]>, opts?: FuseOptions): QueryBuilder<TResult>;
  /** Appends an arbitrary `QueryScore` step. */
  score(spec: QueryScore): QueryBuilder<TResult>;

  /**
   * Keeps the entities of these types. Up to the next traversal, the steps and the terminal after it read each field
   * and index as these types declare it. After `ids()` and `hops()` this is what makes a field usable that other types
   * declare as another kind of value.
   */
  ofTypes(typeNames: readonly string[]): QueryBuilder<TResult>;

  /** Multi-hop BFS graph traversal (returns untyped `EntityRow` since hops can cross types). */
  hops(opts: HopsOptions): QueryBuilder<EntityRow>;
  /** Shortest-path traversal to `targetId`. */
  shortestPath(targetId: string, opts: ShortestPathOptions): QueryBuilder<EntityRow>;
  /** Deduplicates entities in the stream. */
  distinct(): QueryBuilder<TResult>;
  /** Personalized PageRank graph analytics step. */
  ppr(seeds: ReadonlyArray<readonly [string, number]>, opts?: PprOptions): QueryBuilder<EntityRow>;
  /** Weakly connected components graph analytics step. */
  weakComponents(relKinds?: readonly string[]): QueryBuilder<EntityRow>;
  /** Tarjan strongly connected components graph analytics step. */
  scc(relKinds?: readonly string[]): QueryBuilder<EntityRow>;
  /** Topological sort (with cycle count) graph analytics step. */
  topoSort(relKinds?: readonly string[]): QueryBuilder<EntityRow>;
  /** Leiden community detection graph analytics step. */
  leiden(opts?: LeidenOptions): QueryBuilder<EntityRow>;
  /** Top-K Jaccard neighborhood similarity graph step (consume via `hits()` / `hitsAsync()`). */
  jaccard(seedId: string, topK: number, opts?: SimilarityOptions): QueryBuilder<EntityRow>;
  /** Top-K Adamic-Adar neighborhood similarity graph step (consume via `hits()` / `hitsAsync()`). */
  adamicAdar(seedId: string, topK: number, opts?: SimilarityOptions): QueryBuilder<EntityRow>;

  /**
   * Orders results by a field (with optional ICU collation `locale`). A field of references has a stable order that keeps
   * the entities with the same target together, but it is not the order of the IDs.
   */
  orderBy(field: EntityFieldKey<TResult>, dir?: SortDirection, opts?: OrderByOptions): QueryBuilder<TResult>;
  /** Orders results by computed score (default `'desc'`). */
  orderByScore(dir?: SortDirection): QueryBuilder<TResult>;
  /** Orders results by external ID (default `'asc'`). */
  orderById(dir?: SortDirection): QueryBuilder<TResult>;
  /**
   * Starts after the last row that was seen, in the order that the query has at this point. By score, the last hit of a
   * page can be passed as it is. By ID, its last row or hit can. By a field, neither holds what the order reads: pass
   * `{ id, value }`, where `value` is what the row has in that field.
   */
  after(cursor: KeysetCursor): QueryBuilder<TResult>;
  /** Opaque keyset pagination cursor returned by `page().nextCursor` / `QueryAnswer.nextCursor`. */
  afterCursor(cursor: string): QueryBuilder<TResult>;
  /**
   * Skips the first `n` ordered results. Counted `Value` and `Order` indexes seek in O(log N).
   * A cold group of G truncated keys adds O(G log G) sorting. External ID order skips visible rows.
   * Use either an offset or a keyset (`after` or `afterCursor`).
   */
  offset(n: number): QueryBuilder<TResult>;
  /** Caps the number of returned results (must be a non-negative safe integer). */
  limit(n: number): QueryBuilder<TResult>;
  /**
   * Requests UTF-8 byte-prefix truncation (`1..=65535` bytes) for string `field` on row-returning
   * terminals (`all`, `first`, `page`, `watch`), allowing covering `previewField` indexes to satisfy
   * list views with zero primary-row reads.
   */
  preview(field: EntityFieldKey<TResult>, maxBytes: number): QueryBuilder<TResult>;

  /**
   * Explicit single-snapshot JavaScript post-filter applied to materialized rows (`all`/`first`/`watch`).
   * Must be placed at the end of the pipeline and cannot be combined with `limit()` or `offset()`
   * (chaining further Rust steps or calling non-row terminals throws `INVALID_ARGUMENT`).
   * The predicate should depend on the row alone: how often it is called for one row is not defined.
   */
  filterLocal(predicate: (row: TResult) => boolean): QueryBuilder<TResult>;

  /**
   * Compiles this builder into the wire `QuerySpec` without executing it. Without a `terminal` it asks for IDs. A `rows`
   * terminal also gets the `preview()`s of this query, except for fields that its own `previewFields` has. A query with
   * a `filterLocal()` throws `INVALID_ARGUMENT`: a spec can't hold a function, and without it the query would match more.
   */
  toSpec(terminal?: QueryTerminal, explain?: boolean): QuerySpec;
  /** Executes this query with `explain: true` and returns the full `QueryAnswer` including its plan. */
  explain(terminal?: QueryTerminal): QueryAnswer;

  /** Materializes matching entity rows synchronously. */
  all(): TResult[];
  /** As `all()`. Its rows have only the fields that `fields` names. */
  all<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
  ): ProjectedEntityRow<TResult, TKeys>[];
  /**
   * As `all()`. Its rows have only the fields that `fields` names. Which ones is not known here, so each is optional.
   */
  all(fields?: readonly EntityFieldKey<TResult>[]): PartialProjectedEntityRow<TResult>[];
  /** Materializes matching entity rows asynchronously on Node's worker pool. */
  allAsync(fields?: undefined, opts?: AsyncQueryOptions): Promise<TResult[]>;
  /** As `allAsync()`. Its rows have only the fields that `fields` names. */
  allAsync<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
    opts?: AsyncQueryOptions,
  ): Promise<ProjectedEntityRow<TResult, TKeys>[]>;
  /**
   * As `allAsync()`. Its rows have only the fields that `fields` names. Which ones is not known here, so each is
   * optional.
   */
  allAsync(fields?: readonly EntityFieldKey<TResult>[], opts?: AsyncQueryOptions): Promise<PartialProjectedEntityRow<TResult>[]>;
  /** Materializes one page of rows alongside its opaque `nextCursor` (when available) synchronously. */
  page(): QueryPage<TResult>;
  /** As `page()`. Its rows have only the fields that `fields` names. */
  page<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
  ): QueryPage<ProjectedEntityRow<TResult, TKeys>>;
  /**
   * As `page()`. Its rows have only the fields that `fields` names. Which ones is not known here, so each is optional.
   */
  page(fields?: readonly EntityFieldKey<TResult>[]): QueryPage<PartialProjectedEntityRow<TResult>>;
  /** Materializes one page of rows alongside its opaque `nextCursor` (when available) asynchronously. */
  pageAsync(fields?: undefined, opts?: AsyncQueryOptions): Promise<QueryPage<TResult>>;
  /** As `pageAsync()`. Its rows have only the fields that `fields` names. */
  pageAsync<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
    opts?: AsyncQueryOptions,
  ): Promise<QueryPage<ProjectedEntityRow<TResult, TKeys>>>;
  /**
   * As `pageAsync()`. Its rows have only the fields that `fields` names. Which ones is not known here, so each is
   * optional.
   */
  pageAsync(fields?: readonly EntityFieldKey<TResult>[], opts?: AsyncQueryOptions): Promise<QueryPage<PartialProjectedEntityRow<TResult>>>;
  /** Materializes the first matching entity row (or `null`) synchronously. */
  first(): TResult | null;
  /** As `first()`. Its rows have only the fields that `fields` names. */
  first<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
  ): ProjectedEntityRow<TResult, TKeys> | null;
  /**
   * As `first()`. Its rows have only the fields that `fields` names. Which ones is not known here, so each is optional.
   */
  first(fields?: readonly EntityFieldKey<TResult>[]): PartialProjectedEntityRow<TResult> | null;
  /** Materializes the first matching entity row (or `null`) asynchronously. */
  firstAsync(fields?: undefined, opts?: AsyncQueryOptions): Promise<TResult | null>;
  /** As `firstAsync()`. Its rows have only the fields that `fields` names. */
  firstAsync<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
    opts?: AsyncQueryOptions,
  ): Promise<ProjectedEntityRow<TResult, TKeys> | null>;
  /**
   * As `firstAsync()`. Its rows have only the fields that `fields` names. Which ones is not known here, so each is
   * optional.
   */
  firstAsync(fields?: readonly EntityFieldKey<TResult>[], opts?: AsyncQueryOptions): Promise<PartialProjectedEntityRow<TResult> | null>;
  /** Returns matching entity IDs synchronously. */
  ids(): Array<TResult['id']>;
  /** Returns matching entity IDs asynchronously. */
  idsAsync(opts?: AsyncQueryOptions): Promise<Array<TResult['id']>>;
  /** Returns scored `{ id, score, row?, highlights? }` hits synchronously (also consumes `jaccard` / `adamicAdar`). */
  hits(opts?: HitsOptions): EntityHit<TResult>[];
  /** Returns scored `{ id, score, row?, highlights? }` hits asynchronously (also consumes `jaccard` / `adamicAdar`). */
  hitsAsync(opts?: HitsOptions & AsyncQueryOptions): Promise<EntityHit<TResult>[]>;
  /** Returns count of matching entities synchronously. */
  count(): number;
  /** Returns count of matching entities asynchronously. */
  countAsync(opts?: AsyncQueryOptions): Promise<number>;
  /** Returns whether any entity matches synchronously. */
  exists(): boolean;
  /** Returns whether any entity matches asynchronously. */
  existsAsync(opts?: AsyncQueryOptions): Promise<boolean>;
  /** Computes numeric sum of `field` synchronously. */
  sum(field: EntityFieldKey<TResult>): number;
  /** Computes numeric sum of `field` asynchronously. */
  sumAsync(field: EntityFieldKey<TResult>, opts?: AsyncQueryOptions): Promise<number>;
  /** Computes `{ min, max }` of `field` synchronously. A field of references has neither, and throws `INVALID_ARGUMENT`. */
  minMax<TField extends EntityFieldKey<TResult>>(field: TField): MinMaxResult<EntityFieldValue<TResult, TField>>;
  /** Computes `{ min, max }` of `field` asynchronously. A field of references has neither, and throws `INVALID_ARGUMENT`. */
  minMaxAsync<TField extends EntityFieldKey<TResult>>(
    field: TField,
    opts?: AsyncQueryOptions,
  ): Promise<MinMaxResult<EntityFieldValue<TResult, TField>>>;
  /** Groups matching entity IDs by `field` synchronously. Entities with no value are in the group `null`. */
  groupBy<TField extends EntityFieldKey<TResult>>(field: TField): Array<[EntityFieldValue<TResult, TField> | null, Array<TResult['id']>]>;
  /** Groups matching entity IDs by `field` asynchronously. */
  groupByAsync<TField extends EntityFieldKey<TResult>>(
    field: TField,
    opts?: AsyncQueryOptions,
  ): Promise<Array<[EntityFieldValue<TResult, TField> | null, Array<TResult['id']>]>>;
  /** Counts matching entities grouped by `field` synchronously. Entities with no value are counted under `null`. */
  groupCounts<TField extends EntityFieldKey<TResult>>(field: TField): Array<[EntityFieldValue<TResult, TField> | null, number]>;
  /** Counts matching entities grouped by `field` asynchronously. */
  groupCountsAsync<TField extends EntityFieldKey<TResult>>(
    field: TField,
    opts?: AsyncQueryOptions,
  ): Promise<Array<[EntityFieldValue<TResult, TField> | null, number]>>;
  /** Computes per-entity edge degrees synchronously. */
  degrees(opts?: DegreesOptions): Array<[TResult['id'], number]>;
  /** Computes per-entity edge degrees asynchronously. */
  degreesAsync(opts?: DegreesOptions & AsyncQueryOptions): Promise<Array<[TResult['id'], number]>>;
  /** Executes a community / component graph query (`leiden`, `scc`, `weakComponents`) synchronously. */
  graphGroups(): string[][];
  /** Executes a community / component graph query (`leiden`, `scc`, `weakComponents`) asynchronously. */
  graphGroupsAsync(opts?: AsyncQueryOptions): Promise<string[][]>;
  /** Executes a `topoSort` graph query synchronously. */
  graphTopo(): GraphTopoResult;
  /** Executes a `topoSort` graph query asynchronously. */
  graphTopoAsync(opts?: AsyncQueryOptions): Promise<GraphTopoResult>;
  /** Executes a `ppr` graph query synchronously. */
  graphPpr(): GraphPprResult;
  /** Executes a `ppr` graph query asynchronously. */
  graphPprAsync(opts?: AsyncQueryOptions): Promise<GraphPprResult>;

  /**
   * Subscribes to live row updates driven by the engine's sans-I/O `WatchPump`. The callback of this and the other
   * `watch*` methods gets the watch's handle as its second argument.
   */
  watch(
    callback: (rows: TResult[], watch: WatchHandle) => void,
    opts?: Omit<WatchRowsOptions<EntityFieldKey<TResult>>, 'fields'> & { readonly fields?: undefined },
  ): WatchHandle;
  /** As `watch()`. Its rows have only the fields that `fields` names. */
  watch<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    callback: (rows: ProjectedEntityRow<TResult, TKeys>[], watch: WatchHandle) => void,
    opts: Omit<WatchRowsOptions<EntityFieldKey<TResult>>, 'fields'> & { readonly fields: TKeys },
  ): WatchHandle;
  /**
   * As `watch()`. Its rows have only the fields that `fields` names. Which ones is not known here, so each is optional.
   */
  watch(
    callback: (rows: PartialProjectedEntityRow<TResult>[], watch: WatchHandle) => void,
    opts?: WatchRowsOptions<EntityFieldKey<TResult>>,
  ): WatchHandle;
  /** Subscribes to live ID list updates. */
  watchIds(callback: (ids: Array<TResult['id']>, watch: WatchHandle) => void, opts?: WatchOptions): WatchHandle;
  /** Subscribes to live scored hit updates (with optional projected fields and UTF-16 highlights). */
  watchHits(callback: (hits: EntityHit<TResult>[], watch: WatchHandle) => void, opts?: WatchHitsOptions): WatchHandle;
  /** Subscribes to live count updates. */
  watchCount(callback: (count: number, watch: WatchHandle) => void, opts?: WatchOptions): WatchHandle;
}

/** Root query entrypoints bound to an `EarsEngine`. */
export interface QueryRoot {
  /** Starts a query for the entities of one type. */
  of(typeName: string, opts?: SourceOptions): QueryBuilder<EntityRow>;
  /** Starts a query for the entities of any of these types. */
  ofTypes(typeNames: readonly string[], opts?: SourceOptions): QueryBuilder<EntityRow>;
  /** Starts a query for the entities of every type. */
  allEntities(opts?: SourceOptions): QueryBuilder<EntityRow>;
  /** Starts a query for these entities, in this order. An ID that no entity has is left out. */
  ids(ids: readonly string[]): QueryBuilder<EntityRow>;
  /** Runs a `QuerySpec`, such as one from `toSpec()`. */
  raw(spec: QuerySpec): QueryAnswer;
  /** Runs a `QuerySpec` on Node's worker pool. */
  rawAsync(spec: QuerySpec, opts?: AsyncQueryOptions): Promise<QueryAnswer>;
}

/** The one place that calls the binding's `queryAsync` */
function queryAsync(db: EarsDatabase, spec: QuerySpec, opts: AsyncQueryOptions | undefined): Promise<QueryAnswer> {
  checkOptions(opts, ASYNC_QUERY_KEYS, 'async query options');
  const signal = opts?.signal;
  return signal === undefined ? db.queryAsync(spec) : db.queryAsync(spec, { signal });
}

class QueryBuilderImpl<TResult extends EntityRow> implements QueryBuilder<TResult> {
  readonly #db: EarsDatabase;
  readonly #pump: WatchPump;
  readonly #source: QuerySource;
  readonly #steps: readonly QueryStep[];
  readonly #localFilters: ReadonlyArray<(row: TResult) => boolean>;
  readonly #implicitOrderSlice: boolean;
  readonly #observer: EarsOperationObserver | undefined;
  readonly #inUnit: () => boolean;
  readonly #previewFields: Readonly<Record<string, number>> | undefined;
  readonly #warnUnindexedWalk: ((info: UnindexedWalkWarning) => void) | undefined;

  constructor(
    db: EarsDatabase,
    pump: WatchPump,
    source: QuerySource,
    steps: readonly QueryStep[] = [],
    localFilters: ReadonlyArray<(row: TResult) => boolean> = [],
    implicitOrderSlice = false,
    observer?: EarsOperationObserver,
    inUnit: () => boolean = () => false,
    previewFields?: Readonly<Record<string, number>>,
    warnUnindexedWalk?: (info: UnindexedWalkWarning) => void,
  ) {
    this.#db = db;
    this.#pump = pump;
    this.#source = source;
    this.#steps = steps;
    this.#localFilters = localFilters;
    this.#implicitOrderSlice = implicitOrderSlice;
    this.#observer = observer;
    this.#inUnit = inUnit;
    this.#previewFields = previewFields;
    this.#warnUnindexedWalk = warnUnindexedWalk;
  }

  #assertNoLocalFilters(stepName: string): void {
    if (this.#localFilters.length > 0) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        `Cannot chain '${stepName}()' after filterLocal() — place filterLocal() at the end of the pipeline`,
      );
    }
  }

  #withStep(step: QueryStep, implicitOrderSlice = false): QueryBuilderImpl<TResult> {
    this.#assertNoLocalFilters(step.kind);
    return new QueryBuilderImpl<TResult>(
      this.#db,
      this.#pump,
      this.#source,
      [...this.#steps, step],
      [],
      implicitOrderSlice,
      this.#observer,
      this.#inUnit,
      this.#previewFields,
      this.#warnUnindexedWalk,
    );
  }

  #withUntypedStep(step: QueryStep): QueryBuilderImpl<EntityRow> {
    this.#assertNoLocalFilters(step.kind);
    return new QueryBuilderImpl<EntityRow>(
      this.#db,
      this.#pump,
      this.#source,
      [...this.#steps, step],
      [],
      false,
      this.#observer,
      this.#inUnit,
      undefined,
      this.#warnUnindexedWalk,
    );
  }

  #withOrderStep(step: Extract<QueryStep, { kind: 'orderSlice' }>): QueryBuilderImpl<TResult> {
    this.#assertNoLocalFilters('orderBy');
    if (this.#implicitOrderSlice) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        'Call orderBy() / orderByScore() / orderById() before limit(), offset(), after(), or afterCursor()',
      );
    }
    return this.#withStep(step, false);
  }

  // The order at this point, and the step that chose it, if one did. A traversal defines a new order. Filters preserve
  // the upstream one, including a user sort, literal list, or score order.
  #currentOrder(): { readonly by: string; readonly step?: Extract<QueryStep, { kind: 'orderSlice' }> } {
    for (let i = this.#steps.length - 1; i >= 0; i--) {
      const s = this.#steps[i];
      if (s?.kind === 'score') return { by: 'score' };
      if (s?.kind === 'orderSlice') return { by: s.by, step: s };
      if (s?.kind === 'hops' || s?.kind === 'shortestPath') return { by: 'input' };
    }
    return { by: this.#source.kind === 'ids' ? 'input' : 'id' };
  }

  #withUpdatedOrderSlice(
    patch: {
      readonly resetCursor?: boolean;
      readonly afterId?: string;
      readonly afterScore?: number;
      readonly afterValue?: unknown | null;
      readonly afterCursor?: string;
      readonly offset?: number;
      readonly limit?: number;
    },
  ): QueryBuilderImpl<TResult> {
    const label =
      patch.limit !== undefined
        ? 'limit'
        : patch.offset !== undefined
          ? 'offset'
          : patch.afterCursor !== undefined
            ? 'afterCursor'
            : 'after';
    this.#assertNoLocalFilters(label);
    const last = this.#steps[this.#steps.length - 1];
    if (last && last.kind === 'orderSlice') {
      const hasExistingAfter = last.afterId !== undefined || last.afterCursor !== undefined;
      if (patch.offset !== undefined && hasExistingAfter) {
        throw new EarsError('INVALID_ARGUMENT', 'offset() cannot be combined with after() or afterCursor()');
      }
      if ((patch.afterId !== undefined || patch.afterCursor !== undefined) && last.offset !== undefined) {
        throw new EarsError('INVALID_ARGUMENT', `${label}() cannot be combined with offset()`);
      }
      const next: Extract<QueryStep, { kind: 'orderSlice' }> = {
        kind: 'orderSlice',
        by: last.by,
        dir: last.dir,
        ...(last.field !== undefined && { field: last.field }),
        ...(last.locale !== undefined && { locale: last.locale }),
        ...(!patch.resetCursor && last.afterId !== undefined && { afterId: last.afterId }),
        ...(!patch.resetCursor && last.afterScore !== undefined && { afterScore: last.afterScore }),
        ...(!patch.resetCursor && last.afterValue !== undefined && { afterValue: last.afterValue }),
        ...(!patch.resetCursor && last.afterCursor !== undefined && { afterCursor: last.afterCursor }),
        ...(last.offset !== undefined && { offset: last.offset }),
        ...(last.limit !== undefined && { limit: last.limit }),
        ...(patch.afterId !== undefined && { afterId: patch.afterId }),
        ...(patch.afterScore !== undefined && { afterScore: patch.afterScore }),
        ...(patch.afterValue !== undefined && { afterValue: patch.afterValue }),
        ...(patch.afterCursor !== undefined && { afterCursor: patch.afterCursor }),
        ...(patch.offset !== undefined && { offset: patch.offset }),
        ...(patch.limit !== undefined && { limit: patch.limit }),
      };
      return new QueryBuilderImpl<TResult>(
        this.#db,
        this.#pump,
        this.#source,
        [...this.#steps.slice(0, -1), next],
        [],
        this.#implicitOrderSlice,
        this.#observer,
        this.#inUnit,
        this.#previewFields,
        this.#warnUnindexedWalk,
      );
    }
    const { step: priorOrder, by } = this.#currentOrder();
    const created: Extract<QueryStep, { kind: 'orderSlice' }> = {
      kind: 'orderSlice',
      by,
      dir: priorOrder?.dir ?? (by === 'score' ? 'desc' : 'asc'),
      ...(priorOrder?.field !== undefined && { field: priorOrder.field }),
      ...(priorOrder?.locale !== undefined && { locale: priorOrder.locale }),
      ...(patch.afterId !== undefined && { afterId: patch.afterId }),
      ...(patch.afterScore !== undefined && { afterScore: patch.afterScore }),
      ...(patch.afterValue !== undefined && { afterValue: patch.afterValue }),
      ...(patch.afterCursor !== undefined && { afterCursor: patch.afterCursor }),
      ...(patch.offset !== undefined && { offset: patch.offset }),
      ...(patch.limit !== undefined && { limit: patch.limit }),
    };
    return this.#withStep(created, priorOrder === undefined);
  }

  #forbidLocalFilter(terminalName: string): void {
    if (this.#localFilters.length > 0) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        `filterLocal() cannot be combined with '${terminalName}()' because non-row terminals do not materialize rows for local filtering`,
      );
    }
  }

  // A local predicate can observe any field. Keep the full row in the native
  // read (and its watch dependencies), then project only the matching rows.
  #prepareRows(terminal: RowsTerminal): { terminal: QueryTerminal; project?: LocalProjection } {
    const { fields, previewFields } = terminal;
    if (this.#localFilters.length === 0 || (fields === undefined && previewFields === undefined)) return { terminal };
    // Leave names and byte limits in the wire spec for snapshot validation.
    const selected = fields === undefined ? undefined : new Set(fields);
    const previews = Object.entries(previewFields ?? {});
    for (const [name] of previews) selected?.add(name);
    // encodeInto stops at a complete code point. Reuse a single bounded
    // buffer, even when a predicate reads a multi-megabyte string.
    let scratch: Uint8Array | undefined;
    let encoder: TextEncoder | undefined;
    const project = (row: Row): Row => {
      const output = selected
        ? Object.fromEntries(Object.entries(row.fields).filter(([name]) => selected.has(name)))
        : { ...row.fields };
      for (const [name, bytes] of previews) {
        const value = output[name];
        if (typeof value !== 'string') continue;
        if (!scratch || scratch.length < bytes) scratch = new Uint8Array(bytes);
        encoder ??= new TextEncoder();
        const { read } = encoder.encodeInto(value, scratch.subarray(0, bytes));
        output[name] = value.slice(0, read);
      }
      return { ...row, fields: output };
    };
    return { terminal: { ...terminal, kind: 'rowsForLocalFilter' }, project };
  }

  #applyLocalFilters(
    rows: Row[],
    project?: LocalProjection,
    watch?: Pick<WatchHandle, 'active'>,
    most = Infinity,
  ): Row[] {
    if (this.#localFilters.length === 0) return rows.slice();
    const result: Row[] = [];
    rows: for (const row of rows) {
      if (result.length === most) break;
      for (const predicate of this.#localFilters) {
        const keep = predicate(row as TResult);
        if (watch && !watch.active) return [];
        if (!keep) continue rows;
      }
      result.push(project ? project(row) : row);
    }
    return result;
  }

  /**
   * The queries that `first()` makes after `filterLocal()`, until one has a row to return: for the first rows in the
   * order that was asked for, then for all rows. Each finds its row in one snapshot. Without an order there is only the
   * second, since a limit would bring an order of its own.
   */
  #firstLocalQueries(): ReadonlyArray<{ readonly query: QueryBuilderImpl<TResult>; readonly limit: number }> {
    const everything = { query: this, limit: Infinity };
    const unfiltered = new QueryBuilderImpl<TResult>(
      this.#db,
      this.#pump,
      this.#source,
      this.#steps,
      [],
      this.#implicitOrderSlice,
      this.#observer,
      this.#inUnit,
      this.#previewFields,
      this.#warnUnindexedWalk,
    );
    const few = unfiltered.#withUpdatedOrderSlice({ limit: FIRST_LOCAL_ROWS });
    return few.#implicitOrderSlice ? [everything] : [{ query: few, limit: FIRST_LOCAL_ROWS }, everything];
  }

  /** What `first()` returns for the answer to one of those queries, or `undefined` when it has to ask the next */
  #firstLocalRow(answer: QueryAnswer, limit: number, project?: LocalProjection): Row | null | undefined {
    if (answer.kind !== 'rows') throw new EarsError('INTERNAL', `Expected 'rows' query answer, got '${answer.kind}'`);
    const [row] = this.#applyLocalFilters(answer.rows, project, undefined, 1);
    return row ?? (answer.rows.length < limit ? null : undefined);
  }

  #existingZeroLimit(): boolean {
    const last = this.#steps[this.#steps.length - 1];
    return last !== undefined && last.kind === 'orderSlice' && last.limit === 0;
  }

  where(filter: QueryFilter): QueryBuilder<TResult>;
  where<TField extends EntityFieldKey<TResult>>(
    field: TField,
    valueOrPredicate: EntityFieldFilter<TResult, TField>,
  ): QueryBuilder<TResult>;
  where(filterOrField: QueryFilter | string, valueOrPredicate?: unknown): QueryBuilder<TResult> {
    const expr =
      typeof filterOrField === 'string'
        ? compileFieldPredicate(filterOrField, valueOrPredicate)
        : copyQueryInput(filterOrField);
    return this.#withStep({ kind: 'filter', expr });
  }

  whereNot(filter: QueryFilter): QueryBuilder<TResult> {
    return this.where({ op: 'not', filter });
  }

  whereAny(filters: readonly QueryFilter[]): QueryBuilder<TResult> {
    return this.where({ op: 'or', filters: copyBoundedArray(filters, 'whereAny() filters') });
  }

  whereAll(filters: readonly QueryFilter[]): QueryBuilder<TResult> {
    return this.where({ op: 'and', filters: copyBoundedArray(filters, 'whereAll() filters') });
  }

  ofTypes(typeNames: readonly string[]): QueryBuilder<TResult> {
    return this.#withStep({ kind: 'ofTypes', typeNames: copyBoundedArray(typeNames, 'ofTypes() typeNames') });
  }

  hasLink(opts?: HasLinkOptions): QueryBuilder<TResult> {
    checkOptions(opts, HAS_LINK_KEYS, 'hasLink() options');
    const targetId = readTargetId(opts, 'hasLink() options');
    return this.#withStep({
      kind: 'filter',
      expr: {
        op: 'hasLink',
        dir: opts?.dir ?? 'out',
        ...(opts?.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'hasLink() relKinds') }),
        ...(targetId !== undefined && { targetId }),
      },
    });
  }

  search(index: string, query: string, opts?: SearchOptions): QueryBuilder<TResult> {
    checkOptions(opts, SEARCH_KEYS, 'search() options');
    return this.#withScore({
      kind: 'bm25f',
      index,
      query,
      ...(opts?.requireAll !== undefined && { requireAll: opts.requireAll }),
      ...(opts?.prefix !== undefined && { prefix: opts.prefix }),
      ...(opts?.phrase !== undefined && { phrase: copyBoundedArray(opts.phrase, 'search() phrase') }),
      ...(opts?.topK !== undefined && { topK: opts.topK }),
    });
  }

  near(index: string, vector: EmbeddingVector, topK: number): QueryBuilder<TResult> {
    return this.#withScore({ kind: 'vectorNear', index, vector: copyVector(vector), topK });
  }

  like(index: string, seedId: string, topK: number): QueryBuilder<TResult> {
    return this.#withScore({ kind: 'vectorLike', index, seedId, topK });
  }

  ranked(index: string): QueryBuilder<TResult> {
    return this.#withScore({ kind: 'rankIndex', index });
  }

  fuzzy(field: string, query: string, maxDistance: 0 | 1 | 2): QueryBuilder<TResult> {
    return this.#withScore({ kind: 'fuzzyLabel', field, query, maxDistance });
  }

  recency(field: string, opts: RecencyOptions): QueryBuilder<TResult> {
    checkOptions(opts, RECENCY_KEYS, 'recency() options');
    return this.#withScore({
      kind: 'recencyDecay',
      field,
      nowMs: opts.nowMs,
      halfLifeMs: opts.halfLifeMs,
    });
  }

  fuse(inputs: ReadonlyArray<readonly [QueryScore, number]>, opts?: FuseOptions): QueryBuilder<TResult> {
    checkOptions(opts, FUSE_KEYS, 'fuse() options');
    const bounded = copyBoundedArray(inputs, 'fuse() inputs');
    return this.score({
      kind: 'fuse',
      inputs: bounded.map(([s, w]) => [s, w]),
      ...(opts?.method !== undefined && { method: opts.method }),
      ...(opts?.rrfK !== undefined && { rrfK: opts.rrfK }),
    });
  }

  score(spec: QueryScore): QueryBuilder<TResult> {
    return this.#withScore(copyQueryInput(spec));
  }

  #withScore(spec: QueryScore): QueryBuilder<TResult> {
    return this.#withStep({ kind: 'score', spec });
  }

  hops(opts: HopsOptions): QueryBuilder<EntityRow> {
    checkOptions(opts, HOPS_KEYS, 'hops() options');
    return this.#withUntypedStep({
      kind: 'hops',
      dir: opts.dir ?? 'out',
      minHops: opts.minHops ?? 1,
      maxHops: opts.maxHops,
      ...(opts.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'hops() relKinds') }),
    });
  }

  shortestPath(targetId: string, opts: ShortestPathOptions): QueryBuilder<EntityRow> {
    checkOptions(opts, SHORTEST_PATH_KEYS, 'shortestPath() options');
    return this.#withUntypedStep({
      kind: 'shortestPath',
      dir: opts.dir ?? 'out',
      targetId,
      maxHops: opts.maxHops,
      ...(opts.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'shortestPath() relKinds') }),
    });
  }

  distinct(): QueryBuilder<TResult> {
    return this.#withStep({ kind: 'distinct' });
  }

  ppr(seeds: ReadonlyArray<readonly [string, number]>, opts?: PprOptions): QueryBuilder<EntityRow> {
    checkOptions(opts, PPR_KEYS, 'ppr() options');
    const bounded = copyBoundedArray(seeds, 'ppr() seeds');
    return this.#withUntypedStep({
      kind: 'graphPpr',
      seeds: bounded.map(([id, w]) => [id, w]),
      damping: opts?.damping ?? 0.85,
      iterations: opts?.iterations ?? 50,
      tolerance: opts?.tolerance ?? 1e-6,
      ...(opts?.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'ppr() relKinds') }),
      ...(opts?.weighted !== undefined && { weighted: opts.weighted }),
    });
  }

  weakComponents(relKinds?: readonly string[]): QueryBuilder<EntityRow> {
    return this.#withUntypedStep({
      kind: 'graphWeakComponents',
      ...(relKinds !== undefined && { relKinds: copyBoundedArray(relKinds, 'weakComponents() relKinds') }),
    });
  }

  scc(relKinds?: readonly string[]): QueryBuilder<EntityRow> {
    return this.#withUntypedStep({
      kind: 'graphScc',
      ...(relKinds !== undefined && { relKinds: copyBoundedArray(relKinds, 'scc() relKinds') }),
    });
  }

  topoSort(relKinds?: readonly string[]): QueryBuilder<EntityRow> {
    return this.#withUntypedStep({
      kind: 'graphTopoSort',
      ...(relKinds !== undefined && { relKinds: copyBoundedArray(relKinds, 'topoSort() relKinds') }),
    });
  }

  leiden(opts?: LeidenOptions): QueryBuilder<EntityRow> {
    checkOptions(opts, LEIDEN_KEYS, 'leiden() options');
    return this.#withUntypedStep({
      kind: 'graphLeiden',
      resolution: opts?.resolution ?? 1.0,
      seed: opts?.seed ?? 42,
      iterations: opts?.iterations ?? 10,
      ...(opts?.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'leiden() relKinds') }),
      ...(opts?.weighted !== undefined && { weighted: opts.weighted }),
    });
  }

  jaccard(seedId: string, topK: number, opts?: SimilarityOptions): QueryBuilder<EntityRow> {
    checkOptions(opts, SIMILARITY_KEYS, 'jaccard() options');
    return this.#withUntypedStep({
      kind: 'graphJaccard',
      dir: opts?.dir ?? 'both',
      seedId,
      topK,
      ...(opts?.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'jaccard() relKinds') }),
    });
  }

  adamicAdar(seedId: string, topK: number, opts?: SimilarityOptions): QueryBuilder<EntityRow> {
    checkOptions(opts, SIMILARITY_KEYS, 'adamicAdar() options');
    return this.#withUntypedStep({
      kind: 'graphAdamicAdar',
      dir: opts?.dir ?? 'both',
      seedId,
      topK,
      ...(opts?.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'adamicAdar() relKinds') }),
    });
  }

  orderBy(field: string, dir: SortDirection = 'asc', opts?: OrderByOptions): QueryBuilder<TResult> {
    checkOptions(opts, ORDER_BY_KEYS, 'orderBy() options');
    return this.#withOrderStep({
      kind: 'orderSlice',
      by: 'field',
      field,
      dir,
      ...(opts?.locale !== undefined && { locale: opts.locale }),
    });
  }

  orderByScore(dir: SortDirection = 'desc'): QueryBuilder<TResult> {
    return this.#withOrderStep({ kind: 'orderSlice', by: 'score', dir });
  }

  orderById(dir: SortDirection = 'asc'): QueryBuilder<TResult> {
    return this.#withOrderStep({ kind: 'orderSlice', by: 'externalId', dir });
  }

  after(cursor: KeysetCursor): QueryBuilder<TResult> {
    checkOptions(cursor, KEYSET_CURSOR_KEYS, 'after() cursor', { unread: RESULT_KEYS });
    if (typeof cursor.id !== 'string' || cursor.id.length === 0) {
      throw new EarsError('INVALID_ARGUMENT', 'Keyset cursor requires a non-empty string id');
    }
    if (cursor.score !== undefined && !Number.isFinite(cursor.score)) {
      throw new EarsError('INVALID_ARGUMENT', 'Keyset cursor score must be a finite number');
    }
    const { by, step } = this.#currentOrder();
    const value: unknown = cursor.value;
    if (by === 'field') {
      const field = `'${step?.field ?? ''}'`;
      if (!('value' in cursor)) {
        throw new EarsError(
          'INVALID_ARGUMENT',
          `after() in the order by field ${field} needs { id, value }: the last row's ID and its value of ${field}, or null when it has none`,
        );
      }
    } else if (value !== undefined) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        'after() takes a value only in the order by a field: call orderBy(field) before it, or leave the value out',
      );
    }
    if (by === 'score' && cursor.score === undefined) {
      throw new EarsError('INVALID_ARGUMENT', 'after() in the order by score needs { id, score }, which the last hit has');
    }
    return this.#withUpdatedOrderSlice({
      resetCursor: true,
      afterId: cursor.id,
      ...(cursor.score !== undefined && { afterScore: cursor.score }),
      ...(by === 'field' && { afterValue: value === undefined ? null : normalizeQueryValue(value) }),
    });
  }

  afterCursor(cursor: string): QueryBuilder<TResult> {
    if (typeof cursor !== 'string' || cursor.length === 0) {
      throw new EarsError('INVALID_ARGUMENT', 'afterCursor() requires a non-empty opaque cursor string');
    }
    return this.#withUpdatedOrderSlice({ resetCursor: true, afterCursor: cursor });
  }

  offset(n: number): QueryBuilder<TResult> {
    if (!Number.isSafeInteger(n) || n < 0) {
      throw new EarsError('INVALID_ARGUMENT', `offset() requires a non-negative safe integer, got ${String(n)}`);
    }
    return this.#withUpdatedOrderSlice({ offset: n });
  }

  limit(n: number): QueryBuilder<TResult> {
    if (!Number.isSafeInteger(n) || n < 0) {
      throw new EarsError('INVALID_ARGUMENT', `limit() requires a non-negative safe integer, got ${String(n)}`);
    }
    return this.#withUpdatedOrderSlice({ limit: n });
  }

  preview(field: EntityFieldKey<TResult>, maxBytes: number): QueryBuilder<TResult> {
    this.#assertNoLocalFilters('preview');
    if (typeof field !== 'string' || field.length === 0) {
      throw new EarsError('INVALID_ARGUMENT', 'preview() requires a non-empty string field name');
    }
    if (!Number.isSafeInteger(maxBytes) || maxBytes < 1 || maxBytes > 65_535) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        `preview() maxBytes must be an integer in 1..=65535, got ${String(maxBytes)}`,
      );
    }
    return new QueryBuilderImpl<TResult>(
      this.#db,
      this.#pump,
      this.#source,
      this.#steps,
      this.#localFilters,
      this.#implicitOrderSlice,
      this.#observer,
      this.#inUnit,
      { ...this.#previewFields, [field]: maxBytes },
      this.#warnUnindexedWalk,
    );
  }

  filterLocal(predicate: (row: TResult) => boolean): QueryBuilder<TResult> {
    if (this.#steps.some((s) => s.kind === 'orderSlice' && (s.limit !== undefined || s.offset !== undefined))) {
      throw new EarsError(
        'INVALID_ARGUMENT',
        'Cannot call filterLocal() after limit() or offset() — slicing before a JS post-filter truncates results',
      );
    }
    return new QueryBuilderImpl<TResult>(
      this.#db,
      this.#pump,
      this.#source,
      this.#steps,
      [...this.#localFilters, predicate],
      this.#implicitOrderSlice,
      this.#observer,
      this.#inUnit,
      this.#previewFields,
      this.#warnUnindexedWalk,
    );
  }

  #rowsTerminal(fields?: readonly string[], label = 'all()'): RowsTerminal {
    return {
      kind: 'rows',
      ...(fields !== undefined && { fields: copyBoundedArray(fields, `${label} fields`) }),
      ...(this.#previewFields !== undefined && { previewFields: { ...this.#previewFields } }),
    };
  }

  /** `terminal`, with the previews of this query if it gives rows. */
  #withPreviews(terminal: QueryTerminal | undefined): QueryTerminal | undefined {
    if (terminal?.kind !== 'rows' || this.#previewFields === undefined) return terminal;
    return { ...terminal, previewFields: { ...this.#previewFields, ...terminal.previewFields } };
  }

  #canTriggerUnindexedWalk(): boolean {
    if (this.#warnUnindexedWalk === undefined || this.#source.kind === 'ids') return false;
    for (const step of this.#steps) {
      if (step.kind === 'filter') return true;
      if (
        step.kind === 'score' ||
        step.kind === 'hops' ||
        step.kind === 'shortestPath' ||
        step.kind === 'graphPpr' ||
        step.kind === 'graphWeakComponents' ||
        step.kind === 'graphScc' ||
        step.kind === 'graphTopoSort' ||
        step.kind === 'graphLeiden' ||
        step.kind === 'graphJaccard' ||
        step.kind === 'graphAdamicAdar'
      ) {
        return false;
      }
    }
    return false;
  }

  #maybeWarnUnindexedWalk(spec: QuerySpec, answer: QueryAnswer): void {
    const warnFn = this.#warnUnindexedWalk;
    if (warnFn === undefined || !this.#canTriggerUnindexedWalk()) return;
    if (typeof answer.explain !== 'object' || answer.explain === null) return;
    const exp = answer.explain as Record<string, unknown>;
    const accessPath = typeof exp['access_path'] === 'string' ? exp['access_path'] : '';
    const pushed = Array.isArray(exp['pushed_filters']) ? exp['pushed_filters'] : [];
    const hasIndexFilterPushdown = pushed.some(
      (tag) =>
        typeof tag === 'string' &&
        tag !== 'TypeKeyOrder' &&
        tag !== 'TypesKeyOrder' &&
        tag !== 'TopKHeap' &&
        tag !== 'CsrCacheHit' &&
        tag !== 'BidirShortestPath',
    );
    if (accessPath !== 'PrimaryScan' || hasIndexFilterPushdown) return;
    const rowsScanned = typeof exp['rows_scanned'] === 'number' ? exp['rows_scanned'] : 0;
    const rowsReturned = typeof exp['rows_returned'] === 'number' ? exp['rows_returned'] : 0;
    try {
      warnFn({ accessPath, rowsScanned, rowsReturned, spec: structuredClone(spec) });
    } catch {
      // Isolate user warning callback.
    }
  }

  toSpec(terminal?: QueryTerminal, explain?: boolean): QuerySpec {
    if (this.#localFilters.length > 0) {
      throw new EarsError('INVALID_ARGUMENT', 'toSpec() cannot be called after filterLocal(): a spec cannot hold its function');
    }
    return this.#ownSpec(this.#withPreviews(terminal), explain);
  }

  #ownSpec(terminal?: QueryTerminal, explain?: boolean): QuerySpec {
    return structuredClone(this.#spec(terminal, explain));
  }

  // Keep owned steps shared across branches and normal executions. Exports,
  // diagnostic callbacks and watch registrations receive their own copies.
  #spec(terminal?: QueryTerminal, explain?: boolean): QuerySpec {
    return {
      source: this.#source,
      ...(this.#steps.length > 0 && { steps: [...this.#steps] }),
      ...(terminal !== undefined && { terminal }),
      ...(explain !== undefined && { explain }),
    };
  }

  #run(terminal?: QueryTerminal, explain?: boolean): QueryAnswer {
    const finish = this.#observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: this.#inUnit() });
    const wantExplain = explain ?? (this.#canTriggerUnindexedWalk() ? true : undefined);
    const spec = this.#spec(terminal, wantExplain);
    let answer: QueryAnswer;
    try {
      answer = this.#db.query(spec);
    } catch (error) {
      const earsErr = toEarsError(error);
      finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
      throw earsErr;
    }
    finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
    this.#maybeWarnUnindexedWalk(spec, answer);
    return answer;
  }

  async #runAsync(terminal: QueryTerminal | undefined, opts: AsyncQueryOptions | undefined): Promise<QueryAnswer> {
    const finish = this.#observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: false });
    const spec = this.#spec(terminal, this.#canTriggerUnindexedWalk() ? true : undefined);
    let answer: QueryAnswer;
    try {
      answer = await queryAsync(this.#db, spec, opts);
    } catch (error) {
      const earsErr = toEarsError(error);
      finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
      throw earsErr;
    }
    finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
    this.#maybeWarnUnindexedWalk(spec, answer);
    return answer;
  }

  #hitsTerminal(opts?: HitsOptions): QueryTerminal | undefined {
    const last = this.#steps[this.#steps.length - 1];
    if (isGraphHitsStep(last) && opts?.fields === undefined && opts?.highlights !== true) {
      return undefined;
    }
    return {
      kind: 'hits',
      ...(opts?.fields !== undefined && { fields: copyBoundedArray(opts.fields, 'hits() fields') }),
      ...(opts?.highlights !== undefined && { highlights: opts.highlights }),
    };
  }

  explain(terminal?: QueryTerminal): QueryAnswer {
    const last = this.#steps[this.#steps.length - 1];
    const effectiveTerminal = this.#withPreviews(terminal ?? (isGraphAnalyzeStep(last) ? undefined : this.#rowsTerminal()));
    if (this.#localFilters.length === 0) return this.#run(effectiveTerminal, true);
    if (effectiveTerminal?.kind !== 'rows') {
      throw new EarsError('INVALID_ARGUMENT', 'filterLocal() requires a rows terminal for explain()');
    }
    // Explicit terminals belong to the caller. Snapshot before observer.start
    // can change the fields that native validation and local projection share.
    const { fields, previewFields, ...rest } = effectiveTerminal;
    const { terminal: full, project } = this.#prepareRows({
      ...rest,
      ...(fields !== undefined && { fields: copyBoundedArray(fields, 'explain() fields') }),
      ...(previewFields !== undefined && { previewFields: { ...previewFields } }),
    });
    const answer = this.#run(full, true);
    if (answer.kind !== 'rows') throw new EarsError('INTERNAL', 'Expected rows from explain()');
    return { ...answer, rows: this.#applyLocalFilters(answer.rows, project) };
  }

  all(): TResult[];
  all<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
  ): ProjectedEntityRow<TResult, TKeys>[];
  all(fields?: readonly EntityFieldKey<TResult>[]): PartialProjectedEntityRow<TResult>[];
  all(fields?: readonly string[]): TResult[] | PartialProjectedEntityRow<TResult>[] {
    const { terminal: term, project } = this.#prepareRows(this.#rowsTerminal(fields, 'all()'));
    const ans = this.#run(term);
    if (ans.kind !== 'rows') {
      throw new EarsError('INTERNAL', `Expected 'rows' query answer, got '${ans.kind}'`);
    }
    return this.#applyLocalFilters(ans.rows, project) as TResult[];
  }

  allAsync(fields?: undefined, opts?: AsyncQueryOptions): Promise<TResult[]>;
  allAsync<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
    opts?: AsyncQueryOptions,
  ): Promise<ProjectedEntityRow<TResult, TKeys>[]>;
  allAsync(fields?: readonly EntityFieldKey<TResult>[], opts?: AsyncQueryOptions): Promise<PartialProjectedEntityRow<TResult>[]>;
  async allAsync(fields?: readonly string[], opts?: AsyncQueryOptions): Promise<TResult[] | PartialProjectedEntityRow<TResult>[]> {
    const { terminal: term, project } = this.#prepareRows(this.#rowsTerminal(fields, 'allAsync()'));
    const ans = await this.#runAsync(term, opts);
    if (ans.kind !== 'rows') {
      throw new EarsError('INTERNAL', `Expected 'rows' query answer, got '${ans.kind}'`);
    }
    return this.#applyLocalFilters(ans.rows, project) as TResult[];
  }

  page(): QueryPage<TResult>;
  page<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
  ): QueryPage<ProjectedEntityRow<TResult, TKeys>>;
  page(fields?: readonly EntityFieldKey<TResult>[]): QueryPage<PartialProjectedEntityRow<TResult>>;
  page(fields?: readonly string[]): QueryPage<TResult> | QueryPage<PartialProjectedEntityRow<TResult>> {
    this.#forbidLocalFilter('page');
    const term = this.#rowsTerminal(fields, 'page()');
    const ans = this.#run(term);
    if (ans.kind !== 'rows') {
      throw new EarsError('INTERNAL', `Expected 'rows' query answer, got '${ans.kind}'`);
    }
    const rows = ans.rows as unknown as TResult[];
    return {
      rows,
      ...(ans.nextCursor !== undefined && { nextCursor: ans.nextCursor }),
    };
  }

  pageAsync(fields?: undefined, opts?: AsyncQueryOptions): Promise<QueryPage<TResult>>;
  pageAsync<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
    opts?: AsyncQueryOptions,
  ): Promise<QueryPage<ProjectedEntityRow<TResult, TKeys>>>;
  pageAsync(fields?: readonly EntityFieldKey<TResult>[], opts?: AsyncQueryOptions): Promise<QueryPage<PartialProjectedEntityRow<TResult>>>;
  async pageAsync(
    fields?: readonly string[],
    opts?: AsyncQueryOptions,
  ): Promise<QueryPage<TResult> | QueryPage<PartialProjectedEntityRow<TResult>>> {
    this.#forbidLocalFilter('pageAsync');
    const term = this.#rowsTerminal(fields, 'pageAsync()');
    const ans = await this.#runAsync(term, opts);
    if (ans.kind !== 'rows') {
      throw new EarsError('INTERNAL', `Expected 'rows' query answer, got '${ans.kind}'`);
    }
    const rows = ans.rows as unknown as TResult[];
    return {
      rows,
      ...(ans.nextCursor !== undefined && { nextCursor: ans.nextCursor }),
    };
  }

  first(): TResult | null;
  first<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
  ): ProjectedEntityRow<TResult, TKeys> | null;
  first(fields?: readonly EntityFieldKey<TResult>[]): PartialProjectedEntityRow<TResult> | null;
  first(fields?: readonly string[]): TResult | PartialProjectedEntityRow<TResult> | null {
    const typedFields = fields as readonly EntityFieldKey<TResult>[] | undefined;
    if (this.#localFilters.length === 0) {
      return (this.#existingZeroLimit() ? this : this.limit(1)).all(typedFields)[0] ?? null;
    }
    const { terminal, project } = this.#prepareRows(this.#rowsTerminal(fields, 'first()'));
    for (const { query, limit } of this.#firstLocalQueries()) {
      const row = this.#firstLocalRow(query.#run(terminal), limit, project);
      if (row !== undefined) return row as TResult | null;
    }
    return null;
  }

  firstAsync(fields?: undefined, opts?: AsyncQueryOptions): Promise<TResult | null>;
  firstAsync<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    fields: TKeys,
    opts?: AsyncQueryOptions,
  ): Promise<ProjectedEntityRow<TResult, TKeys> | null>;
  firstAsync(fields?: readonly EntityFieldKey<TResult>[], opts?: AsyncQueryOptions): Promise<PartialProjectedEntityRow<TResult> | null>;
  async firstAsync(fields?: readonly string[], opts?: AsyncQueryOptions): Promise<TResult | PartialProjectedEntityRow<TResult> | null> {
    const typedFields = fields as readonly EntityFieldKey<TResult>[] | undefined;
    if (this.#localFilters.length === 0) {
      return (await (this.#existingZeroLimit() ? this : this.limit(1)).allAsync(typedFields, opts))[0] ?? null;
    }
    const { terminal, project } = this.#prepareRows(this.#rowsTerminal(fields, 'firstAsync()'));
    for (const { query, limit } of this.#firstLocalQueries()) {
      const row = this.#firstLocalRow(await query.#runAsync(terminal, opts), limit, project);
      if (row !== undefined) return row as TResult | null;
    }
    return null;
  }

  ids(): Array<TResult['id']> {
    this.#forbidLocalFilter('ids');
    const ans = this.#run({ kind: 'ids' });
    if (ans.kind !== 'ids') {
      throw new EarsError('INTERNAL', `Expected 'ids' query answer, got '${ans.kind}'`);
    }
    return ans.ids as Array<TResult['id']>;
  }

  async idsAsync(opts?: AsyncQueryOptions): Promise<Array<TResult['id']>> {
    this.#forbidLocalFilter('idsAsync');
    const ans = await this.#runAsync({ kind: 'ids' }, opts);
    if (ans.kind !== 'ids') {
      throw new EarsError('INTERNAL', `Expected 'ids' query answer, got '${ans.kind}'`);
    }
    return ans.ids as Array<TResult['id']>;
  }

  hits(opts?: HitsOptions): EntityHit<TResult>[] {
    checkOptions(opts, HITS_KEYS, 'hits() options');
    this.#forbidLocalFilter('hits');
    const ans = this.#run(this.#hitsTerminal(opts));
    if (ans.kind !== 'hits') {
      throw new EarsError('INTERNAL', `Expected 'hits' query answer, got '${ans.kind}'`);
    }
    return ans.hits as unknown as EntityHit<TResult>[];
  }

  async hitsAsync(opts?: HitsOptions & AsyncQueryOptions): Promise<EntityHit<TResult>[]> {
    checkOptions(opts, HITS_ASYNC_KEYS, 'hitsAsync() options');
    this.#forbidLocalFilter('hitsAsync');
    const ans = await this.#runAsync(this.#hitsTerminal(opts), { signal: opts?.signal });
    if (ans.kind !== 'hits') {
      throw new EarsError('INTERNAL', `Expected 'hits' query answer, got '${ans.kind}'`);
    }
    return ans.hits as unknown as EntityHit<TResult>[];
  }

  count(): number {
    this.#forbidLocalFilter('count');
    const ans = this.#run({ kind: 'count' });
    if (ans.kind !== 'count') {
      throw new EarsError('INTERNAL', `Expected 'count' query answer, got '${ans.kind}'`);
    }
    return ans.count;
  }

  async countAsync(opts?: AsyncQueryOptions): Promise<number> {
    this.#forbidLocalFilter('countAsync');
    const ans = await this.#runAsync({ kind: 'count' }, opts);
    if (ans.kind !== 'count') {
      throw new EarsError('INTERNAL', `Expected 'count' query answer, got '${ans.kind}'`);
    }
    return ans.count;
  }

  exists(): boolean {
    this.#forbidLocalFilter('exists');
    const ans = this.#run({ kind: 'exists' });
    if (ans.kind !== 'exists') {
      throw new EarsError('INTERNAL', `Expected 'exists' query answer, got '${ans.kind}'`);
    }
    return ans.exists;
  }

  async existsAsync(opts?: AsyncQueryOptions): Promise<boolean> {
    this.#forbidLocalFilter('existsAsync');
    const ans = await this.#runAsync({ kind: 'exists' }, opts);
    if (ans.kind !== 'exists') {
      throw new EarsError('INTERNAL', `Expected 'exists' query answer, got '${ans.kind}'`);
    }
    return ans.exists;
  }

  sum(field: string): number {
    this.#forbidLocalFilter('sum');
    const ans = this.#run({ kind: 'sum', field });
    if (ans.kind !== 'sum') {
      throw new EarsError('INTERNAL', `Expected 'sum' query answer, got '${ans.kind}'`);
    }
    return ans.sum;
  }

  async sumAsync(field: string, opts?: AsyncQueryOptions): Promise<number> {
    this.#forbidLocalFilter('sumAsync');
    const ans = await this.#runAsync({ kind: 'sum', field }, opts);
    if (ans.kind !== 'sum') {
      throw new EarsError('INTERNAL', `Expected 'sum' query answer, got '${ans.kind}'`);
    }
    return ans.sum;
  }

  minMax<TField extends EntityFieldKey<TResult>>(field: TField): MinMaxResult<EntityFieldValue<TResult, TField>> {
    this.#forbidLocalFilter('minMax');
    const ans = this.#run({ kind: 'minMax', field });
    if (ans.kind !== 'minMax') {
      throw new EarsError('INTERNAL', `Expected 'minMax' query answer, got '${ans.kind}'`);
    }
    return { min: ans.min, max: ans.max } as MinMaxResult<EntityFieldValue<TResult, TField>>;
  }

  async minMaxAsync<TField extends EntityFieldKey<TResult>>(
    field: TField,
    opts?: AsyncQueryOptions,
  ): Promise<MinMaxResult<EntityFieldValue<TResult, TField>>> {
    this.#forbidLocalFilter('minMaxAsync');
    const ans = await this.#runAsync({ kind: 'minMax', field }, opts);
    if (ans.kind !== 'minMax') {
      throw new EarsError('INTERNAL', `Expected 'minMax' query answer, got '${ans.kind}'`);
    }
    return { min: ans.min, max: ans.max } as MinMaxResult<EntityFieldValue<TResult, TField>>;
  }

  groupBy<TField extends EntityFieldKey<TResult>>(field: TField): Array<[EntityFieldValue<TResult, TField> | null, Array<TResult['id']>]> {
    this.#forbidLocalFilter('groupBy');
    const ans = this.#run({ kind: 'groupBy', field, countsOnly: false });
    if (ans.kind !== 'groups') {
      throw new EarsError('INTERNAL', `Expected 'groups' query answer, got '${ans.kind}'`);
    }
    return ans.groups as Array<[EntityFieldValue<TResult, TField> | null, Array<TResult['id']>]>;
  }

  async groupByAsync<TField extends EntityFieldKey<TResult>>(
    field: TField,
    opts?: AsyncQueryOptions,
  ): Promise<Array<[EntityFieldValue<TResult, TField> | null, Array<TResult['id']>]>> {
    this.#forbidLocalFilter('groupByAsync');
    const ans = await this.#runAsync({ kind: 'groupBy', field, countsOnly: false }, opts);
    if (ans.kind !== 'groups') {
      throw new EarsError('INTERNAL', `Expected 'groups' query answer, got '${ans.kind}'`);
    }
    return ans.groups as Array<[EntityFieldValue<TResult, TField> | null, Array<TResult['id']>]>;
  }

  groupCounts<TField extends EntityFieldKey<TResult>>(field: TField): Array<[EntityFieldValue<TResult, TField> | null, number]> {
    this.#forbidLocalFilter('groupCounts');
    const ans = this.#run({ kind: 'groupBy', field, countsOnly: true });
    if (ans.kind !== 'groupCounts') {
      throw new EarsError('INTERNAL', `Expected 'groupCounts' query answer, got '${ans.kind}'`);
    }
    return ans.groups as Array<[EntityFieldValue<TResult, TField> | null, number]>;
  }

  async groupCountsAsync<TField extends EntityFieldKey<TResult>>(
    field: TField,
    opts?: AsyncQueryOptions,
  ): Promise<Array<[EntityFieldValue<TResult, TField> | null, number]>> {
    this.#forbidLocalFilter('groupCountsAsync');
    const ans = await this.#runAsync({ kind: 'groupBy', field, countsOnly: true }, opts);
    if (ans.kind !== 'groupCounts') {
      throw new EarsError('INTERNAL', `Expected 'groupCounts' query answer, got '${ans.kind}'`);
    }
    return ans.groups as Array<[EntityFieldValue<TResult, TField> | null, number]>;
  }

  degrees(opts?: DegreesOptions): Array<[TResult['id'], number]> {
    checkOptions(opts, DEGREES_KEYS, 'degrees() options');
    this.#forbidLocalFilter('degrees');
    const ans = this.#run({
      kind: 'degrees',
      dir: opts?.dir ?? 'both',
      ...(opts?.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'degrees() relKinds') }),
    });
    if (ans.kind !== 'degrees') {
      throw new EarsError('INTERNAL', `Expected 'degrees' query answer, got '${ans.kind}'`);
    }
    return ans.degrees as Array<[TResult['id'], number]>;
  }

  async degreesAsync(opts?: DegreesOptions & AsyncQueryOptions): Promise<Array<[TResult['id'], number]>> {
    checkOptions(opts, DEGREES_ASYNC_KEYS, 'degreesAsync() options');
    this.#forbidLocalFilter('degreesAsync');
    const ans = await this.#runAsync({
      kind: 'degrees',
      dir: opts?.dir ?? 'both',
      ...(opts?.relKinds !== undefined && { relKinds: copyBoundedArray(opts.relKinds, 'degreesAsync() relKinds') }),
    }, { signal: opts?.signal });
    if (ans.kind !== 'degrees') {
      throw new EarsError('INTERNAL', `Expected 'degrees' query answer, got '${ans.kind}'`);
    }
    return ans.degrees as Array<[TResult['id'], number]>;
  }

  graphGroups(): string[][] {
    this.#forbidLocalFilter('graphGroups');
    const ans = this.#run();
    if (ans.kind !== 'graphGroups') {
      throw new EarsError('INTERNAL', `Expected 'graphGroups' query answer, got '${ans.kind}'`);
    }
    return ans.groups;
  }

  async graphGroupsAsync(opts?: AsyncQueryOptions): Promise<string[][]> {
    this.#forbidLocalFilter('graphGroupsAsync');
    const ans = await this.#runAsync(undefined, opts);
    if (ans.kind !== 'graphGroups') {
      throw new EarsError('INTERNAL', `Expected 'graphGroups' query answer, got '${ans.kind}'`);
    }
    return ans.groups;
  }

  graphTopo(): GraphTopoResult {
    this.#forbidLocalFilter('graphTopo');
    const ans = this.#run();
    if (ans.kind !== 'graphTopo') {
      throw new EarsError('INTERNAL', `Expected 'graphTopo' query answer, got '${ans.kind}'`);
    }
    return { order: ans.order, cycles: ans.cycles };
  }

  async graphTopoAsync(opts?: AsyncQueryOptions): Promise<GraphTopoResult> {
    this.#forbidLocalFilter('graphTopoAsync');
    const ans = await this.#runAsync(undefined, opts);
    if (ans.kind !== 'graphTopo') {
      throw new EarsError('INTERNAL', `Expected 'graphTopo' query answer, got '${ans.kind}'`);
    }
    return { order: ans.order, cycles: ans.cycles };
  }

  graphPpr(): GraphPprResult {
    this.#forbidLocalFilter('graphPpr');
    const ans = this.#run();
    if (ans.kind !== 'graphPpr') {
      throw new EarsError('INTERNAL', `Expected 'graphPpr' query answer, got '${ans.kind}'`);
    }
    return { scores: ans.scores, converged: ans.converged, iterations: ans.iterations };
  }

  async graphPprAsync(opts?: AsyncQueryOptions): Promise<GraphPprResult> {
    this.#forbidLocalFilter('graphPprAsync');
    const ans = await this.#runAsync(undefined, opts);
    if (ans.kind !== 'graphPpr') {
      throw new EarsError('INTERNAL', `Expected 'graphPpr' query answer, got '${ans.kind}'`);
    }
    return { scores: ans.scores, converged: ans.converged, iterations: ans.iterations };
  }

  watch(
    callback: (rows: TResult[], watch: WatchHandle) => void,
    opts?: Omit<WatchRowsOptions<EntityFieldKey<TResult>>, 'fields'> & { readonly fields?: undefined },
  ): WatchHandle;
  watch<const TKeys extends readonly [EntityFieldKey<TResult>, ...EntityFieldKey<TResult>[]]>(
    callback: (rows: ProjectedEntityRow<TResult, TKeys>[], watch: WatchHandle) => void,
    opts: Omit<WatchRowsOptions<EntityFieldKey<TResult>>, 'fields'> & { readonly fields: TKeys },
  ): WatchHandle;
  watch(
    callback: (rows: PartialProjectedEntityRow<TResult>[], watch: WatchHandle) => void,
    opts?: WatchRowsOptions<EntityFieldKey<TResult>>,
  ): WatchHandle;
  watch(callback: (rows: never[], watch: WatchHandle) => void, opts?: WatchRowsOptions): WatchHandle {
    checkOptions(opts, WATCH_ROWS_KEYS, 'watch() options');
    const deliver = callback as unknown as (rows: TResult[], watch: WatchHandle) => void;
    const { terminal: term, project } = this.#prepareRows(this.#rowsTerminal(opts?.fields, 'watch()'));
    const spec = this.#ownSpec(term);
    const dedupPostFilter = this.#localFilters.length > 0 && opts?.mode !== 'imperative';
    let lastFilteredJson: string | undefined;
    const computeFiltered = (answer: QueryAnswer, watch: Pick<WatchHandle, 'active'>): TResult[] => {
      if (answer.kind !== 'rows') {
        throw new EarsError('INTERNAL', `Expected 'rows' watch answer, got '${answer.kind}'`);
      }
      return this.#applyLocalFilters(answer.rows, project, watch) as TResult[];
    };
    const serializeForDedup = (value: unknown): string => {
      if (value === null) return 'L';
      if (value === undefined) return 'U';
      switch (typeof value) {
        case 'boolean':
          return value ? 'T' : 'F';
        case 'number':
          return `N:${Object.is(value, -0) ? '-0' : String(value)}`;
        case 'bigint':
          return `B:${value.toString()}`;
        case 'string':
          return `S:${JSON.stringify(value)}`;
        case 'object': {
          if (Array.isArray(value)) {
            return `A:[${value.map((item) => serializeForDedup(item)).join(',')}]`;
          }
          // The database's values can come from another realm than this module's, as they do under Jest.
          const bytes = asRealUint8Array(value);
          if (bytes !== null) {
            return `Y:[${bytes.join(',')}]`;
          }
          const dateMs = asRealDateMs(value);
          if (dateMs !== null) {
            return `D:${String(dateMs)}`;
          }
          const rec = value as Record<string, unknown>;
          const keys = Object.keys(rec).sort();
          const parts: string[] = [];
          for (const k of keys) {
            const v = rec[k];
            if (v !== undefined) {
              parts.push(`${JSON.stringify(k)}:${serializeForDedup(v)}`);
            }
          }
          return `O:{${parts.join(',')}}`;
        }
        default:
          return `X:${String(value)}`;
      }
    };
    return this.#pump.register(
      spec,
      (answer, watch) => {
        const filtered = computeFiltered(answer, watch);
        if (dedupPostFilter) {
          const serialized = serializeForDedup(filtered);
          if (serialized === lastFilteredJson) return;
          lastFilteredJson = serialized;
        }
        if (watch.active) return deliver(filtered, watch);
      },
      opts,
      dedupPostFilter
        ? (initialAnswer, watch) => {
            lastFilteredJson = serializeForDedup(computeFiltered(initialAnswer, watch));
          }
        : undefined,
    );
  }

  watchIds(callback: (ids: Array<TResult['id']>, watch: WatchHandle) => void, opts?: WatchOptions): WatchHandle {
    checkOptions(opts, WATCH_KEYS, 'watchIds() options');
    this.#forbidLocalFilter('watchIds');
    return this.#pump.register(
      this.toSpec({ kind: 'ids' }),
      (answer, watch) => {
        if (answer.kind !== 'ids') {
          throw new EarsError('INTERNAL', `Expected 'ids' watch answer, got '${answer.kind}'`);
        }
        return callback(answer.ids, watch);
      },
      opts,
    );
  }

  watchHits(callback: (hits: EntityHit<TResult>[], watch: WatchHandle) => void, opts?: WatchHitsOptions): WatchHandle {
    checkOptions(opts, WATCH_HITS_KEYS, 'watchHits() options');
    this.#forbidLocalFilter('watchHits');
    return this.#pump.register(
      this.toSpec(this.#hitsTerminal(opts)),
      (answer, watch) => {
        if (answer.kind !== 'hits') {
          throw new EarsError('INTERNAL', `Expected 'hits' watch answer, got '${answer.kind}'`);
        }
        return callback(answer.hits as unknown as EntityHit<TResult>[], watch);
      },
      opts,
    );
  }

  watchCount(callback: (count: number, watch: WatchHandle) => void, opts?: WatchOptions): WatchHandle {
    checkOptions(opts, WATCH_KEYS, 'watchCount() options');
    this.#forbidLocalFilter('watchCount');
    return this.#pump.register(
      this.toSpec({ kind: 'count' }),
      (answer, watch) => {
        if (answer.kind !== 'count') {
          throw new EarsError('INTERNAL', `Expected 'count' watch answer, got '${answer.kind}'`);
        }
        return callback(answer.count, watch);
      },
      opts,
    );
  }
}

/** Creates the `QueryRoot` bound to an `EarsDatabase` and `WatchPump`. */
export function createQueryRoot(
  db: EarsDatabase,
  pump: WatchPump,
  observer?: EarsOperationObserver,
  inUnit: () => boolean = () => false,
  warnUnindexedWalk?: (info: UnindexedWalkWarning) => void,
): QueryRoot {
  return {
    of(typeName, opts) {
      checkOptions(opts, SOURCE_KEYS, 'of() options');
      return new QueryBuilderImpl(
        db,
        pump,
        {
          kind: 'type',
          typeName,
          ...(opts?.includeTrashed !== undefined && { includeTrashed: opts.includeTrashed }),
        },
        [],
        [],
        false,
        observer,
        inUnit,
        undefined,
        warnUnindexedWalk,
      );
    },
    ofTypes(typeNames, opts) {
      checkOptions(opts, SOURCE_KEYS, 'ofTypes() options');
      return new QueryBuilderImpl(
        db,
        pump,
        {
          kind: 'types',
          typeNames: copyBoundedArray(typeNames, 'ofTypes() typeNames'),
          ...(opts?.includeTrashed !== undefined && { includeTrashed: opts.includeTrashed }),
        },
        [],
        [],
        false,
        observer,
        inUnit,
        undefined,
        warnUnindexedWalk,
      );
    },
    allEntities(opts) {
      checkOptions(opts, SOURCE_KEYS, 'allEntities() options');
      return new QueryBuilderImpl(
        db,
        pump,
        {
          kind: 'allEntities',
          ...(opts?.includeTrashed !== undefined && { includeTrashed: opts.includeTrashed }),
        },
        [],
        [],
        false,
        observer,
        inUnit,
        undefined,
        warnUnindexedWalk,
      );
    },
    ids(ids) {
      return new QueryBuilderImpl(
        db,
        pump,
        { kind: 'ids', ids: copyBoundedArray(ids, 'ids()') },
        [],
        [],
        false,
        observer,
        inUnit,
        undefined,
        warnUnindexedWalk,
      );
    },
    raw(spec) {
      const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: inUnit() });
      let answer: QueryAnswer;
      try {
        answer = db.query(spec);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return answer;
    },
    async rawAsync(spec, opts) {
      const finish = observer?.start({ kind: 'read', ops: 1, watch: false, inUnit: false });
      let answer: QueryAnswer;
      try {
        answer = await queryAsync(db, spec, opts);
      } catch (error) {
        const earsErr = toEarsError(error);
        finish?.({ outcome: 'error', requestBytes: 0, responseBytes: 0, errorCode: earsErr.code });
        throw earsErr;
      }
      finish?.({ outcome: 'ok', requestBytes: 0, responseBytes: 0 });
      return answer;
    },
  };
}
