import type {
  BatchResult,
  CheckReport,
  DatabaseStats,
  DumpReport,
  IndexStatus,
  NextDueWatch,
  OpenReport,
  QueryAnswer,
  QuerySpec,
  RelationRow,
  RetainedVectors,
  Row,
  Schema,
  SchemaChange,
  TransactOptions,
  WatchPolicyOptions,
  WatchRegistration,
  WatchRerun,
  WatchTick,
} from 'elmdb';
import type { AsyncQueryOptions, EmbeddingVector } from './query.ts';
import type {
  ChangedEntities,
  ChangedPosition,
  CursorAdvanceInput,
  DurabilityState,
  RawStoredCursor,
  SettledDurability,
} from './cursors.ts';

/** Graph traversal / edge listing direction. */
export type EdgeDirection = 'out' | 'in' | 'both';

/** Sort direction for ordered queries and scores. */
export type SortDirection = 'asc' | 'desc';

/** Multi-signal score fusion method. */
export type FusionMethod = 'rrf' | 'linear';

/** Index build policy for `openDatabase` / `openEngine`. */
export type BuildPolicy = 'deferred' | 'eager';

/** Entity mutation event delivered inside a synchronous `beforeCommit` hook. */
export interface EntityDeltaEvent {
  /** What happened to the entity. */
  readonly op: 'create' | 'update' | 'trash' | 'restore' | 'destroy';
  /** The entity's ID. */
  readonly id: string;
  /** The entity's type. */
  readonly typeName: string;
}

/** Relation mutation event delivered inside a synchronous `beforeCommit` hook. */
export interface EdgeDeltaEvent {
  /** What happened to the relation. `'update'` is a new weight or info. */
  readonly op: 'link' | 'unlink' | 'update';
  /** The relation's kind. */
  readonly relKind: string;
  /** The entity it leaves. */
  readonly sourceId: string;
  /** The entity it arrives at. */
  readonly targetId: string;
}

/** Per-round primary delta payload passed to a `beforeCommit` hook inside a native savepoint. */
export interface CommitDelta {
  /** The entities that were written. */
  readonly entities: readonly EntityDeltaEvent[];
  /** The relations that were written. */
  readonly edges: readonly EdgeDeltaEvent[];
}

/** Deterministic post-commit receipt returned by `transactWithReceipt`. */
export interface TransactReceipt<T = unknown> {
  /** What the callback returned. */
  readonly value: T;
  /** The commit, or `null` if there was nothing to commit or an outer unit will commit it. */
  readonly seq: number | null;
  /** The latest commit that the callback could see. */
  readonly readSeq: number;
  /** Whether the commit was already durable. If not, `admin.waitDurable()` waits for it. */
  readonly durable: boolean;
}

/**
 * Pure port interface for an open elmdb v3 database handle.
 *
 * Kept free of native runtime imports so `@elmdb/ears` (root entrypoint) works in browser/renderer
 * contexts or over custom transports, while `elmdb.Database` satisfies this interface with zero casts.
 */
export interface EarsDatabase {
  /** The directory of the database. */
  readonly path: string;
  /** Whether it was opened with `readOnly: true`. */
  readonly readOnly: boolean;
  /**
   * Has `restored` when a crash had cut a write short: `restored.sequence` is the commit that the database came back to.
   */
  readonly openReport: OpenReport;
  /** Makes `schema` the whole schema. Types, fields and relations it leaves out are archived, with their data. */
  setSchema(schema: Schema): SchemaChange;
  /** Adds what `partial` names to the schema, and archives nothing. */
  declareSchema(partial: Schema): SchemaChange;
  /** The current schema. */
  getSchema(): Schema;
  /**
   * Renames a type and keeps its data. With `rewriteIds`, the ID `Old-1` becomes `New-1` as well. Returns the new
   * `schemaEpoch` of `stats()`.
   */
  renameType(oldType: string, newType: string, rewriteIds?: boolean | undefined | null): number;
  /** Renames a field and keeps its data. Returns the new `schemaEpoch` of `stats()`. */
  renameField(typeName: string, oldField: string, newField: string): number;
  /** Renames a relation and keeps its data. Returns the new `schemaEpoch` of `stats()`. */
  renameRelation(oldRel: string, newRel: string): number;
  /** Makes the writes of an encoded batch in one commit. */
  executeWireBatch(payload: Uint8Array): BatchResult;
  /** Runs `callback` on one snapshot. */
  read(callback: () => unknown): unknown;
  /**
   * Runs `callback` in a write transaction, which a throw rolls back. In another `transact()` it is a savepoint of it.
   */
  transact(callback: () => unknown, options?: TransactOptions | undefined | null): unknown;
  /** A `transact()` that also returns its commit. */
  transactWithReceipt(
    callback: () => unknown,
    options?: TransactOptions | undefined | null,
  ): TransactReceipt<unknown>;
  /** Whether this is called inside a `transact()` or a `beforeCommit` hook. */
  inUnit(): boolean;
  /** The latest commit. */
  lastCommit(): number;
  /** Adds 1 to a stored counter and returns it. The first is 1. */
  nextCounter(name: string): number;
  /** The value of a stored counter, or 0. */
  getCounter(name: string): number;
  /** Sets a stored counter. */
  setCounter(name: string, value: number): void;
  /** Sets the vectors of an entity in a vector index, in place of those it had. */
  setEmbeddings(indexName: string, extId: string, vectors: ReadonlyArray<EmbeddingVector>): void;
  /** Deletes the entities of an archived type for good. Returns how many there were. */
  purgeArchived(typeName: string): number;
  /** Embeddings kept for vector indexes that are no longer declared. */
  retainedVectors(): Array<RetainedVectors>;
  /** Permanently deletes the embeddings that `retainedVectors()` lists for one index. Returns how many there were. */
  purgeRetainedVectors(typeName: string, indexName: string): number;
  /** Calls `callback` in every commit that changes these types, or any. Returns the hook's ID. */
  registerBeforeCommit(
    typeNames: Array<string> | undefined | null,
    callback: (delta: CommitDelta) => unknown,
  ): number;
  /** Removes a hook. Returns whether there was one. */
  unregisterBeforeCommit(hookId: number): boolean;
  /** The entity with this ID, trashed or not, or `null`. */
  get(extId: string): Row | null;
  /** One field of an entity: `null` if that is its value, `undefined` if there is no such entity or value. */
  getField(extId: string, fieldName: string): unknown;
  /** The relations of an entity. Default: those that leave it. */
  getEdges(
    extId: string,
    relKind?: string | undefined | null,
    dir?: string | undefined | null,
    targetId?: string | undefined | null,
  ): Array<RelationRow>;
  /** Runs a query. */
  query(spec: QuerySpec): QueryAnswer;
  /** Runs a query on Node's worker pool. */
  queryAsync(spec: QuerySpec, options?: AsyncQueryOptions | undefined | null): Promise<QueryAnswer>;
  /** Runs a query and starts to track what it depends on. `nowMs` is the clock's time. */
  registerWatch(
    spec: QuerySpec,
    policy?: WatchPolicyOptions | undefined | null,
    nowMs?: number | undefined | null,
  ): WatchRegistration;
  /**
   * Runs a watch's query again, and says whether its answer changed. `costMs` is what this run costs, of which the watch
   * waits a multiple before the next one. Without it the run is timed. `nowMs` is the clock's time.
   */
  rerunWatch(
    watchId: number,
    spec: QuerySpec,
    nowMs?: number | undefined | null,
    costMs?: number | undefined | null,
  ): WatchRerun;
  /** Ends a watch. Returns whether there was one. */
  unregisterWatch(watchId: number): boolean;
  /**
   * Reads what other processes committed, and returns the watches that this may have changed. `nowMs` is the clock's
   * time.
   */
  catchUpCrossProcess(nowMs?: number | undefined | null): Array<number>;
  /** The watches that are due, and when the next one is. `nowMs` is the clock's time. */
  tickWatches(nowMs?: number | undefined | null): WatchTick;
  /**
   * The first watch that is due, if any, and when the next one is. `elapsedTurnMs` is how long the caller has been
   * running watches. `nowMs` is the clock's time.
   */
  nextDueWatch(
    nowMs?: number | undefined | null,
    elapsedTurnMs?: number | undefined | null,
  ): NextDueWatch;
  /** Marks a watch as running. Returns `false` if it can't run now. */
  beginWatchRun(watchId: number): boolean;
  /** Ends a run that failed. With `requeueDirty` the watch is due again. `nowMs` is the clock's time. */
  abortWatchRun(watchId: number, requeueDirty: boolean, nowMs?: number | undefined | null): boolean;
  /** Whether no watch has a change to deliver or, with `soon`, none that is due now. `nowMs` is the clock's time. */
  caughtUp(nowMs?: number | undefined | null, soon?: boolean | undefined | null): boolean;
  /** Whether no watch is waiting or running. */
  watchesSettled(): boolean;
  /** Ends every watch on this handle, those of other engines too. */
  stopWatches(): void;
  /** Runs `callback` on one snapshot and keeps what it read under `watchId`. */
  readTrackedWatch(watchId: number, callback: () => unknown): { value: unknown; readSeq: number };
  /** Whether what `readTrackedWatch` kept may have changed since. */
  trackedWatchChanged(watchId: number): boolean;
  /**
   * As `trackedWatchChanged` for several watches: those that may have changed, and the latest commit before the check.
   */
  trackedWatchesChanged(watchIds: ReadonlyArray<number>): { changed: Array<number>; commit: number };
  /** Forgets what `readTrackedWatch` kept. */
  unregisterTrackedWatch(watchId: number): boolean;
  /**
   * Does a slice of the pending index work, on up to `maxEntities` entities. Returns whether there is more.
   * `autoMaintain` calls this for you.
   */
  driveBackgroundWork(maxEntities?: number | undefined | null): boolean;
  /** Makes every commit so far durable, without doing pending index work. */
  sync(): void;
  /** As `sync()`, off the calling thread. */
  syncAsync(): Promise<void>;
  /** Does all pending index work, and makes every commit so far durable. */
  flush(): void;
  /** As `flush()`, off the calling thread. */
  flushAsync(): Promise<void>;
  /** Compares an index, or every one, with the entities it is built from. */
  check(indexName?: string | undefined | null): CheckReport;
  /** As `check()`, on Node's worker pool. */
  checkAsync(indexName?: string | undefined | null): Promise<CheckReport>;
  /** Builds an index, or every one, again from the entities. */
  rebuild(indexName?: string | undefined | null): void;
  /** As `rebuild()`, on Node's worker pool. It writes, so other writes wait for it. */
  rebuildAsync(indexName?: string | undefined | null): Promise<void>;
  /** Counts and sizes of the database. */
  stats(): DatabaseStats;
  /** The state of every index. */
  indexStatus(): Array<IndexStatus>;
  /**
   * Copies the database, as of now, to a new directory. With `overwriteBackup` it replaces the backup that is there.
   */
  backup(targetDir: string, overwriteBackup?: boolean | undefined | null): void;
  /** As `backup()`, on Node's worker pool. */
  backupAsync(targetDir: string, overwriteBackup?: boolean | undefined | null): Promise<void>;
  /** Writes the whole database to a JSON file, which `loadDump()` reads. */
  dump(targetFile: string): DumpReport;
  /** Whether a commit is durable, without waiting. */
  durable(seq: number): DurabilityState;
  /** Resolves once a commit is durable, or lost. */
  waitDurable(seq: number): Promise<SettledDurability>;
  /** Replaces the contents with those of another database. Other handles can't write until they adopt that. */
  replaceWith(sourceDir: string): void;
  /** Deletes all data and keeps the schema. Other handles can't write until they adopt that. */
  clear(): void;
  /** As `clear()`. */
  reset(): void;
  /** The epoch of a replacement by another handle that this one has not adopted, or `null`. */
  replacedElsewhere(): number | null;
  /**
   * Goes on with the contents that replaced those of this handle. Returns `false` if they were replaced again since.
   */
  adoptReplacement(epoch: number): boolean;
  /**
   * The entities of `types` that changed after `position`, up to `limit` of them. A name that is no type's throws
   * `UNKNOWN_TYPE`.
   */
  changedSince(types: readonly string[], position: ChangedPosition, limit: number): ChangedEntities;
  /** A native read receipt includes absent slots and expires on savepoint rollback. */
  cursorReadReceipt?(name: string): number | null;
  /** A stored cursor, or `null`. */
  readCursorRaw(name: string): RawStoredCursor | null;
  /**
   * Writes a stored cursor, if it is still what the caller read: `expectedNativePin` and `expectedRev`, or neither for
   * none.
   */
  advanceCursorRaw(
    name: string,
    expectedNativePin: number | undefined | null,
    expectedRev: number | undefined | null,
    spec: CursorAdvanceInput,
    readReceipt?: number | undefined | null,
  ): RawStoredCursor;
  /** Removes a stored cursor. Returns whether there was one. */
  resetCursor(name: string): boolean;
  /** Calls `callback` when another process commits. Returns the subscription's ID. */
  registerFoundElsewhere(callback: () => void): number;
  /** Ends such a subscription. Returns whether there was one. */
  unregisterFoundElsewhere(subId: number): boolean;
  /** Whether another process has committed since the last call. Brings the watches up to date. */
  changedElsewhere(): boolean;
  /** Closes the database. */
  close(): void;
}
