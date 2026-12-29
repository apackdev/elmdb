/**
 * `@elmdb/ears/database` — native elmdb database openers (`openDatabase`, `openEngine`,
 * `loadDump`, `createTemporaryDatabases`).
 *
 * This is the sole entrypoint in `@elmdb/ears` that loads the native `elmdb` addon.
 *
 * @packageDocumentation
 */

export {
  DATABASE_FORMAT,
  createTemporaryDatabases,
  loadDump,
  openDatabase,
  openDatabaseAsync,
  openEngine,
  openEngineAsync,
  type DatabaseOptions,
  type OpenEngineOptions,
  type TemporaryDatabaseHandle,
  type TemporaryDatabases,
} from './database.ts';

export type {
  BuildPolicy,
  CommitDelta,
  EarsDatabase,
  EdgeDeltaEvent,
  EdgeDirection,
  EntityDeltaEvent,
  TransactReceipt,
} from '../database.ts';
export {
  CursorToken,
  type ChangedEntities,
  type ChangedPosition,
  type CursorAdvanceInput,
  type CursorValue,
  type DurabilityState,
  type RawStoredCursor,
  type SettledDurability,
} from '../cursors.ts';
export type {
  AutoMaintainOptions,
  BeforeCommitHook,
  ClosureWatchHandle,
  EarsAdmin,
  EarsEngine,
  GetEdgesOptions,
} from '../engine.ts';
export type { EarsError, EarsErrorCode } from '../errors.ts';
export type {
  EarsOperation,
  EarsOperationKind,
  EarsOperationObserver,
  EarsOperationResult,
} from '../observer.ts';
export type {
  AbortSignalLike,
  AsyncQueryOptions,
  DegreesOptions,
  EmbeddingVector,
  EntityFieldFilter,
  EntityFieldKey,
  EntityFieldValue,
  EntityHit,
  EntityRow,
  FieldPredicate,
  FilterBound,
  FilterText,
  FilterValue,
  FuseOptions,
  GraphPprResult,
  GraphTopoResult,
  HasLinkOptions,
  HitsOptions,
  HopsOptions,
  KeysetCursor,
  LeidenOptions,
  ListItem,
  MinMaxResult,
  OrderByOptions,
  PartialProjectedEntityRow,
  PprOptions,
  ProjectedEntityRow,
  QueryBuilder,
  QueryPage,
  QueryRoot,
  RecencyOptions,
  SearchOptions,
  ShortestPathOptions,
  SimilarityOptions,
  SourceOptions,
  WatchHitsOptions,
  WatchRowsOptions,
  WhereInput,
} from '../query.ts';
export type { BatchSlot, BatchWriter, EntityTarget, LinkOptions, SyncCallback } from '../batch.ts';
export type {
  AfterClock,
  CrossProcessWakeSource,
  EarsClock,
  EarsWarnOptions,
  SlowWatchWarning,
  UnindexedWalkWarning,
  WatchController,
  WatchHandle,
  WatchMode,
  WatchOptions,
} from '../watch.ts';
export type {
  BatchResult,
  CheckReport,
  DatabaseStats,
  DumpReport,
  ErrorCode,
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
export type { Hit } from 'elmdb/protocol/Hit.js';
export type { QueryFilter } from 'elmdb/protocol/QueryFilter.js';
export type { QueryScore } from 'elmdb/protocol/QueryScore.js';
export type { QueryStep } from 'elmdb/protocol/QueryStep.js';
export type { QueryTerminal } from 'elmdb/protocol/QueryTerminal.js';
export type { FusionMethod, SortDirection } from '../database.ts';
