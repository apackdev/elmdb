import type { RelationRow, Row, TransactOptions } from 'elmdb';
import type { LinkOptions } from 'elmdb/client';
import type { Hit } from 'elmdb/protocol/Hit.js';
import type { AutoMaintainOptions, CreateEarsEngineOptions, GetEdgesOptions } from './engine.ts';
import { EarsError } from './errors.ts';
import type {
  AsyncQueryOptions,
  DegreesOptions,
  FuseOptions,
  HasLinkOptions,
  HitsOptions,
  HopsOptions,
  KeysetCursor,
  LeidenOptions,
  OrderByOptions,
  PprOptions,
  RecencyOptions,
  SearchOptions,
  ShortestPathOptions,
  SimilarityOptions,
  SourceOptions,
  WatchHitsOptions,
  WatchRowsOptions,
} from './query.ts';
import type { EarsWarnOptions, WatchOptions } from './watch.ts';

/** Every key of an options type, required and optional alike: a table that misses one does not compile */
export type KeysOf<T> = Readonly<Record<keyof T, true>>;

const RELATIONS = Object.freeze({ relKinds: true, dir: true } as const);
const WATCH: KeysOf<WatchOptions> = Object.freeze({
  mode: true,
  minGapMs: true,
  adaptiveMultiplier: true,
  immediate: true,
  onError: true,
});
const HITS: KeysOf<HitsOptions> = Object.freeze({ fields: true, highlights: true });

export const TRANSACT_KEYS: KeysOf<TransactOptions> = Object.freeze({ runBeforeCommit: true, readOnly: true, holds: true });
export const LINK_KEYS: KeysOf<LinkOptions> = Object.freeze({ weight: true, info: true });
/** The other keys of a relation from `getEdges()`, which fits `LinkOptions` as it is */
export const RELATION_ROW_KEYS: KeysOf<Omit<RelationRow, keyof LinkOptions>> = Object.freeze({
  relKind: true,
  sourceId: true,
  targetId: true,
});
export const GET_EDGES_KEYS: KeysOf<GetEdgesOptions> = Object.freeze({ relKind: true, dir: true, targetId: true });
export const AUTO_MAINTAIN_KEYS: KeysOf<AutoMaintainOptions> = Object.freeze({
  activeDelayMs: true,
  idleIntervalMs: true,
  maxEntities: true,
  onError: true,
});
export const WARN_KEYS: KeysOf<EarsWarnOptions> = Object.freeze({
  unindexedWalk: true,
  slowWatch: true,
  slowWatchThresholdMs: true,
});
export const ENGINE_KEYS: KeysOf<CreateEarsEngineOptions> = Object.freeze({
  database: true,
  clock: true,
  onWatchError: true,
  observer: true,
  watchTurnSliceMs: true,
  autoMaintain: true,
  crossProcessWake: true,
  warn: true,
});
export const CAUGHT_UP_KEYS: KeysOf<{ readonly soon?: boolean }> = Object.freeze({ soon: true });
export const SOURCE_KEYS: KeysOf<SourceOptions> = Object.freeze({ includeTrashed: true });
export const HAS_LINK_KEYS: KeysOf<HasLinkOptions> = Object.freeze({ ...RELATIONS, targetId: true });
export const SEARCH_KEYS: KeysOf<SearchOptions> = Object.freeze({ requireAll: true, prefix: true, phrase: true, topK: true });
export const RECENCY_KEYS: KeysOf<RecencyOptions> = Object.freeze({ nowMs: true, halfLifeMs: true });
export const FUSE_KEYS: KeysOf<FuseOptions> = Object.freeze({ method: true, rrfK: true });
export const HOPS_KEYS: KeysOf<HopsOptions> = Object.freeze({ ...RELATIONS, minHops: true, maxHops: true });
export const SHORTEST_PATH_KEYS: KeysOf<ShortestPathOptions> = Object.freeze({ ...RELATIONS, maxHops: true });
export const PPR_KEYS: KeysOf<PprOptions> = Object.freeze({
  relKinds: true,
  weighted: true,
  damping: true,
  iterations: true,
  tolerance: true,
});
export const LEIDEN_KEYS: KeysOf<LeidenOptions> = Object.freeze({
  relKinds: true,
  weighted: true,
  resolution: true,
  seed: true,
  iterations: true,
});
export const SIMILARITY_KEYS: KeysOf<SimilarityOptions> = RELATIONS;
export const DEGREES_KEYS: KeysOf<DegreesOptions> = RELATIONS;
export const DEGREES_ASYNC_KEYS: KeysOf<DegreesOptions & AsyncQueryOptions> = Object.freeze({ ...RELATIONS, signal: true });
export const ORDER_BY_KEYS: KeysOf<OrderByOptions> = Object.freeze({ locale: true });
export const KEYSET_CURSOR_KEYS: KeysOf<KeysetCursor> = Object.freeze({ id: true, score: true, value: true });
/** The other keys of a hit and of a row, which fit `KeysetCursor` as they are */
export const RESULT_KEYS: KeysOf<Omit<Hit & Row, keyof KeysetCursor>> = Object.freeze({
  row: true,
  highlights: true,
  typeName: true,
  trashed: true,
  fields: true,
});
export const HITS_KEYS: KeysOf<HitsOptions> = HITS;
export const HITS_ASYNC_KEYS: KeysOf<HitsOptions & AsyncQueryOptions> = Object.freeze({ ...HITS, signal: true });
export const ASYNC_QUERY_KEYS: KeysOf<AsyncQueryOptions> = Object.freeze({ signal: true });
export const WATCH_KEYS: KeysOf<WatchOptions> = WATCH;
export const WATCH_ROWS_KEYS: KeysOf<WatchRowsOptions> = Object.freeze({ ...WATCH, fields: true });
export const WATCH_HITS_KEYS: KeysOf<WatchHitsOptions> = Object.freeze({ ...WATCH, ...HITS });

/** How many characters to add, drop, change or swap with their neighbour to turn `a` into `b` */
function edits(a: string, b: string): number {
  let beforeLast: number[] = [];
  let last = Array.from({ length: b.length + 1 }, (_, j) => j);
  for (let i = 1; i <= a.length; i++) {
    const row = [i];
    for (let j = 1; j <= b.length; j++) {
      let least = Math.min(last[j - 1]! + (a[i - 1] === b[j - 1] ? 0 : 1), last[j]! + 1, row[j - 1]! + 1);
      if (i > 1 && j > 1 && a[i - 1] === b[j - 2] && a[i - 2] === b[j - 1]) least = Math.min(least, beforeLast[j - 2]! + 1);
      row.push(least);
    }
    beforeLast = last;
    last = row;
  }
  return last[b.length]!;
}

/** The known key `key` is most likely a misspelling of, or all of them: worded as the native engine words it */
function hint(key: string, known: readonly string[]): string {
  const lower = key.slice(0, 64).toLowerCase();
  let near: string | undefined;
  let fewest = Math.max(1, Math.floor(lower.length / 3)) + 1;
  for (const name of known) {
    const count = edits(lower, name.toLowerCase());
    if (count < fewest) [near, fewest] = [name, count];
  }
  return near === undefined ? ` (known keys: ${known.join(', ')})` : `: did you mean '${near}'?`;
}

/**
 * Throws `INVALID_ARGUMENT` when `options` has a key that nothing would read, since a misspelled option otherwise does
 * nothing and says nothing. An unknown key holding `undefined` passes, as an omitted one does. `of` names the options in
 * the message, and `path` is where they are when they are part of others. `unread` has the keys that pass although
 * nothing reads them, since a caller may give a result of the library as the options.
 */
export function checkOptions<T extends object>(
  options: T | null | undefined,
  keys: KeysOf<T>,
  of: string,
  { path, unread = {} }: { readonly path?: string; readonly unread?: Readonly<Record<string, true>> } = {},
): void {
  if (options === undefined || options === null) return;
  if (typeof options !== 'object') {
    throw new EarsError('INVALID_ARGUMENT', `${of} must be an object, got ${typeof options}`);
  }
  for (const key of Object.keys(options)) {
    if (Object.prototype.hasOwnProperty.call(keys, key) || Object.prototype.hasOwnProperty.call(unread, key)) continue;
    if ((options as Record<string, unknown>)[key] === undefined) continue;
    throw new EarsError('INVALID_ARGUMENT', `unknown key '${key}' in ${of}${hint(key, Object.keys(keys))}`, {
      path: path === undefined ? key : `${path}.${key}`,
    });
  }
}

/**
 * The `targetId` of `options`. Throws `INVALID_ARGUMENT` when it is there and holds nothing. Other options that hold
 * `undefined` are taken as left out, but this one names an entity: without it, relations to every entity match.
 */
export function readTargetId(options: { readonly targetId?: string } | null | undefined, of: string): string | undefined {
  if (!options || !('targetId' in options)) return undefined;
  const { targetId } = options;
  if (targetId !== undefined && targetId !== null) return targetId;
  throw new EarsError('INVALID_ARGUMENT', `targetId in ${of} is ${String(targetId)}; leave the key out to accept any entity`, {
    path: 'targetId',
  });
}
