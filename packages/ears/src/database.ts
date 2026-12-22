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
  readonly op: 'create' | 'update' | 'trash' | 'restore' | 'destroy';
  readonly id: string;
  readonly typeName: string;
}

/** Relation mutation event delivered inside a synchronous `beforeCommit` hook. */
export interface EdgeDeltaEvent {
  readonly op: 'link' | 'unlink' | 'update';
  readonly relKind: string;
  readonly sourceId: string;
  readonly targetId: string;
}

/** Per-round primary delta payload passed to a `beforeCommit` hook inside a native savepoint. */
export interface CommitDelta {
  readonly entities: readonly EntityDeltaEvent[];
  readonly edges: readonly EdgeDeltaEvent[];
}

/** Deterministic post-commit receipt returned by `transactWithReceipt`. */
export interface TransactReceipt<T = unknown> {
  readonly value: T;
  readonly seq: number | null;
  readonly readSeq: number;
  readonly durable: boolean;
}

/**
 * Pure port interface for an open elmdb v3 database handle.
 *
 * Kept free of native runtime imports so `@elmdb/ears` (root entrypoint) works in browser/renderer
 * contexts or over custom transports, while `elmdb.Database` satisfies this interface with zero casts.
 */
export interface EarsDatabase {
  readonly path: string;
  readonly readOnly: boolean;
  readonly openReport: OpenReport;
  setSchema(schema: Schema): SchemaChange;
  declareSchema(partial: Schema): SchemaChange;
  getSchema(): Schema;
  renameType(oldType: string, newType: string, rewriteIds?: boolean | undefined | null): number;
  renameField(typeName: string, oldField: string, newField: string): number;
  renameRelation(oldRel: string, newRel: string): number;
  executeWireBatch(payload: Uint8Array): BatchResult;
  read(callback: () => unknown): unknown;
  transact(callback: () => unknown, options?: TransactOptions | undefined | null): unknown;
  transactWithReceipt(
    callback: () => unknown,
    options?: TransactOptions | undefined | null,
  ): TransactReceipt<unknown>;
  inUnit(): boolean;
  lastCommit(): number;
  nextCounter(name: string): number;
  getCounter(name: string): number;
  setCounter(name: string, value: number): void;
  setEmbeddings(indexName: string, extId: string, vectors: ReadonlyArray<EmbeddingVector>): void;
  purgeArchived(typeName: string): number;
  retainedVectors(): Array<RetainedVectors>;
  purgeRetainedVectors(typeName: string, indexName: string): number;
  registerBeforeCommit(
    typeNames: Array<string> | undefined | null,
    callback: (delta: CommitDelta) => unknown,
  ): number;
  unregisterBeforeCommit(hookId: number): boolean;
  get(extId: string): Row | null;
  getField(extId: string, fieldName: string): unknown;
  getEdges(
    extId: string,
    relKind?: string | undefined | null,
    dir?: string | undefined | null,
    targetId?: string | undefined | null,
  ): Array<RelationRow>;
  query(spec: QuerySpec): QueryAnswer;
  queryAsync(spec: QuerySpec, options?: AsyncQueryOptions | undefined | null): Promise<QueryAnswer>;
  registerWatch(
    spec: QuerySpec,
    policy?: WatchPolicyOptions | undefined | null,
    nowMs?: number | undefined | null,
  ): WatchRegistration;
  rerunWatch(
    watchId: number,
    spec: QuerySpec,
    nowMs?: number | undefined | null,
    costMs?: number | undefined | null,
  ): WatchRerun;
  unregisterWatch(watchId: number): boolean;
  catchUpCrossProcess(nowMs?: number | undefined | null): Array<number>;
  tickWatches(nowMs?: number | undefined | null): WatchTick;
  nextDueWatch(
    nowMs?: number | undefined | null,
    elapsedTurnMs?: number | undefined | null,
  ): NextDueWatch;
  beginWatchRun(watchId: number): boolean;
  abortWatchRun(watchId: number, requeueDirty: boolean, nowMs?: number | undefined | null): boolean;
  caughtUp(nowMs?: number | undefined | null, soon?: boolean | undefined | null): boolean;
  watchesSettled(): boolean;
  stopWatches(): void;
  readTrackedWatch(watchId: number, callback: () => unknown): { value: unknown; readSeq: number };
  trackedWatchChanged(watchId: number): boolean;
  trackedWatchesChanged(watchIds: ReadonlyArray<number>): { changed: Array<number>; commit: number };
  unregisterTrackedWatch(watchId: number): boolean;
  driveBackgroundWork(maxEntities?: number | undefined | null): boolean;
  sync(): void;
  syncAsync(): Promise<void>;
  flush(): void;
  flushAsync(): Promise<void>;
  check(indexName?: string | undefined | null): CheckReport;
  checkAsync(indexName?: string | undefined | null): Promise<CheckReport>;
  rebuild(indexName?: string | undefined | null): void;
  rebuildAsync(indexName?: string | undefined | null): Promise<void>;
  stats(): DatabaseStats;
  indexStatus(): Array<IndexStatus>;
  backup(targetDir: string, overwriteBackup?: boolean | undefined | null): void;
  backupAsync(targetDir: string, overwriteBackup?: boolean | undefined | null): Promise<void>;
  dump(targetFile: string): DumpReport;
  durable(seq: number): DurabilityState;
  waitDurable(seq: number): Promise<SettledDurability>;
  replaceWith(sourceDir: string): void;
  clear(): void;
  reset(): void;
  replacedElsewhere(): number | null;
  adoptReplacement(epoch: number): boolean;
  changedSince(types: readonly string[], position: ChangedPosition, limit: number): ChangedEntities;
  /** A native read receipt includes absent slots and expires on savepoint rollback. */
  cursorReadReceipt?(name: string): number | null;
  readCursorRaw(name: string): RawStoredCursor | null;
  advanceCursorRaw(
    name: string,
    expectedNativePin: number | undefined | null,
    expectedRev: number | undefined | null,
    spec: CursorAdvanceInput,
    readReceipt?: number | undefined | null,
  ): RawStoredCursor;
  resetCursor(name: string): boolean;
  registerFoundElsewhere(callback: () => void): number;
  unregisterFoundElsewhere(subId: number): boolean;
  changedElsewhere(): boolean;
  close(): void;
}
