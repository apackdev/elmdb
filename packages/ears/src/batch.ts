import { BatchSlot, WireBatchBuilder, type EntityTarget, type LinkOptions } from 'elmdb/client';
import { EarsError, toEarsError } from './errors.ts';
import { checkOptions, LINK_KEYS, RELATION_ROW_KEYS } from './options.ts';

export { BatchSlot };
export type { EntityTarget, LinkOptions };

/**
 * Fluent builder for constructing a single atomic `elmdb-wire` (`EWB1`) binary write batch.
 *
 * Every mutation inside a batch executes in a single Hardwood write transaction and a single FFI crossing.
 * Entities created in the batch return a `BatchSlot` that subsequent `patch`/`link`/`unlink` operations
 * in the same batch can target without waiting for a commit.
 *
 * Each call encodes its values before it returns, so changing an object afterwards does not change the batch. A call
 * that throws adds nothing. A batch holds at most 1,000,000 values, those inside lists and objects included, and 256 MiB.
 * A call beyond that throws `RESOURCE_LIMIT`.
 */
export interface BatchWriter {
  /**
   * Creates an entity, with a generated ID unless `externalId` gives one. The slot stands for it in later calls of this
   * batch.
   */
  create(typeName: string, fields: Record<string, unknown>, externalId?: string): BatchSlot;
  /**
   * Changes the fields that `fields` names. `null` is stored as a value, and a field that holds `undefined` is left as
   * it is.
   */
  patch(target: EntityTarget, fields: Record<string, unknown>): this;
  /** Removes these fields. Only optional ones can be removed. */
  unset(target: EntityTarget, fields: readonly string[]): this;
  /** Hides an entity from queries until `restore()`. `get()` still returns it, with `trashed: true`. */
  trash(target: EntityTarget): this;
  /** Takes an entity out of the trash. */
  restore(target: EntityTarget): this;
  /** Deletes an entity for good, together with its relations. */
  destroy(target: EntityTarget): this;
  /**
   * Adds a relation from `source` to `target`. With `manyToMany` each call adds one more. Otherwise a second one
   * between the same two throws `RELATION_ALREADY_EXISTS`. A relation from `getEdges()` can be passed as `opts`, which
   * copies its weight and info.
   */
  link(source: EntityTarget, relKind: string, target: EntityTarget, opts?: LinkOptions): this;
  /** Removes the `relKind` relations from `source` to `target`. A missing or undefined argument throws; `unlinkAll` is the wide form. */
  unlink(source: EntityTarget, relKind: string, target: EntityTarget): this;
  /** Removes every relation leaving `source`, of every kind. */
  unlinkAll(source: EntityTarget): this;
  /** Removes every `relKind` relation leaving `source`. An undefined `relKind` throws. */
  unlinkAll(source: EntityTarget, relKind: string): this;
  /**
   * Creates the entity `row.id` with the other fields of `row`, or changes those fields if it exists. Fields that `row`
   * does not name stay as they are.
   */
  upsert(typeName: string, row: { readonly id: string } & Record<string, unknown>): this;
  /** The number of operations so far. */
  readonly length: number;
  /** The batch as bytes for `executeWireBatch()`. `engine.batch()` does this itself. */
  encode(): Uint8Array;
}

const MAX_BATCH_INPUT_ARRAY_LEN = 1_000_000;

function wrapBuilderOp<T>(fn: () => T): T {
  try {
    return fn();
  } catch (error) {
    throw toEarsError(error, 'INVALID_ARGUMENT');
  }
}

class WireBatchWriterImpl implements BatchWriter {
  readonly #inner = new WireBatchBuilder();

  create(typeName: string, fields: Record<string, unknown>, externalId?: string): BatchSlot {
    return wrapBuilderOp(() =>
      externalId === undefined
        ? this.#inner.create(typeName, fields)
        : this.#inner.create(typeName, fields, externalId),
    );
  }

  patch(target: EntityTarget, fields: Record<string, unknown>): this {
    wrapBuilderOp(() => {
      this.#inner.patch(target, fields);
    });
    return this;
  }

  unset(target: EntityTarget, fields: readonly string[]): this {
    wrapBuilderOp(() => {
      if (!Array.isArray(fields)) {
        throw new TypeError('unset() fields must be an array of field names');
      }
      if (fields.length > MAX_BATCH_INPUT_ARRAY_LEN) {
        throw new RangeError(`unset() fields exceeds maximum length (${MAX_BATCH_INPUT_ARRAY_LEN})`);
      }
      const copy = new Array<string>(fields.length);
      for (let i = 0; i < fields.length; i += 1) {
        copy[i] = fields[i] as string;
      }
      this.#inner.unset(target, copy);
    });
    return this;
  }

  trash(target: EntityTarget): this {
    wrapBuilderOp(() => {
      this.#inner.trash(target);
    });
    return this;
  }

  restore(target: EntityTarget): this {
    wrapBuilderOp(() => {
      this.#inner.restore(target);
    });
    return this;
  }

  destroy(target: EntityTarget): this {
    wrapBuilderOp(() => {
      this.#inner.destroy(target);
    });
    return this;
  }

  link(source: EntityTarget, relKind: string, target: EntityTarget, opts?: LinkOptions): this {
    checkOptions(opts, LINK_KEYS, 'link() options', { unread: RELATION_ROW_KEYS });
    wrapBuilderOp(() => {
      if (opts === undefined) this.#inner.link(source, relKind, target);
      else this.#inner.link(source, relKind, target, opts);
    });
    return this;
  }

  unlink(source: EntityTarget, relKind: string, target: EntityTarget): this {
    wrapBuilderOp(() => {
      this.#inner.unlink(source, relKind, target);
    });
    return this;
  }

  // The arguments are passed on as given: an undefined relation kind has to reach the encoder to be refused there.
  unlinkAll(...args: [source: EntityTarget, relKind?: string]): this {
    wrapBuilderOp(() => {
      this.#inner.unlinkAll(...(args as [EntityTarget, string]));
    });
    return this;
  }

  upsert(typeName: string, row: { readonly id: string } & Record<string, unknown>): this {
    wrapBuilderOp(() => {
      this.#inner.upsert(typeName, row);
    });
    return this;
  }

  get length(): number {
    return this.#inner.length;
  }

  encode(): Uint8Array {
    return wrapBuilderOp(() => this.#inner.encode());
  }
}

/** Creates a standalone `BatchWriter` backed by the canonical `elmdb-wire` binary encoder. */
export function createBatchWriter(): BatchWriter {
  return new WireBatchWriterImpl();
}

/** A callback that returns no promise, not even sometimes: a synchronous operation cannot wait for one. */
export type SyncCallback<T> = () => T & (
  0 extends 1 & T ? unknown // `any`, which may be anything
  : [Extract<T, PromiseLike<unknown>>] extends [never] ? unknown
  : never
);

// Browser-compatible. Checking before invocation stops declared async functions,
// including bound callbacks, from scheduling writes beyond the unit's lifetime.
const asyncFunctionPrototype = Object.getPrototypeOf(async () => undefined) as object;

export function observeRejection(value: unknown, onError: (error: unknown) => void): void {
  if (value === null || typeof value !== 'object') return;
  try {
    // Use the intrinsic on genuine Promises, without calling arbitrary thenables
    // or reading a user-provided .then getter a second time.
    Promise.prototype.then.call(value, undefined, onError);
  } catch {
    // Other returned objects have no native Promise rejection to observe.
  }
}

/** Internal helper detecting Promise/thenable return values from synchronous-only callbacks. */
export function isThenable(value: unknown): boolean {
  if (value === null || (typeof value !== 'object' && typeof value !== 'function')) return false;
  return typeof (value as { readonly then?: unknown }).then === 'function';
}

/**
 * Invokes a synchronous callback, allowing user callback exceptions to propagate verbatim while
 * rejecting Promises/thenables with `EarsError('ASYNC_CALLBACK_FORBIDDEN')` and wrapping hostile
 * throwing `.then` getters as `EarsError('INVALID_ARGUMENT')`.
 */
export function runSyncCallback<TArg, TResult>(
  fn: (arg: TArg) => TResult,
  arg: TArg,
  asyncErrorMessage: string,
  original: Function = fn,
): TResult {
  if (Object.prototype.isPrototypeOf.call(asyncFunctionPrototype, original)) {
    throw new EarsError('ASYNC_CALLBACK_FORBIDDEN', asyncErrorMessage);
  }
  const returned = fn(arg);
  let thenable: boolean;
  try {
    thenable = isThenable(returned);
  } catch (error) {
    throw toEarsError(error, 'INVALID_ARGUMENT');
  }
  if (thenable) {
    observeRejection(returned, () => undefined);
    throw new EarsError('ASYNC_CALLBACK_FORBIDDEN', asyncErrorMessage);
  }
  return returned;
}

/**
 * Synchronously populates and encodes an atomic `elmdb-wire` binary batch.
 * Rejects Promises/thenables with `EarsError('ASYNC_CALLBACK_FORBIDDEN')`.
 */
export function encodeBatch(fn: (batch: BatchWriter) => void): Uint8Array {
  const writer = createBatchWriter();
  runSyncCallback(
    fn,
    writer,
    'Batch callbacks must be synchronous (Promises and async callbacks are forbidden)',
  );
  return writer.encode();
}
