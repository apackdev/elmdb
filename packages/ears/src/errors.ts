import type { ErrorCode } from 'elmdb';

/**
 * Canonical error codes produced by elmdb v3 and `@elmdb/ears`.
 * Single source of truth generated from `crates/elmdb-wire/src/error.rs`.
 */
export type EarsErrorCode = ErrorCode;

/**
 * Names to avoid for a field. The database refuses only `__proto__`. The others are names of a row's own properties, and
 * `upsert()` takes `id` for the entity's ID, so it can't set a field of that name.
 */
export const RESERVED_FIELDS: readonly string[] = Object.freeze([
  '__proto__',
  'id',
  'typeName',
  'trashed',
]);

/** Names that the database refuses for an entity type. It also refuses a name with a `-` in it. */
export const RESERVED_ENTITY_TYPES: readonly string[] = Object.freeze([
  '__proto__',
]);

const KNOWN_ERROR_CODES: Readonly<Record<ErrorCode, true>> = Object.freeze({
  INVALID_ARGUMENT: true,
  INVALID_WIRE_FRAME: true,
  INVALID_SCHEMA: true,
  SCHEMA_CHANGED: true,
  UNKNOWN_TYPE: true,
  TYPE_ARCHIVED: true,
  UNKNOWN_FIELD: true,
  UNKNOWN_RELATION: true,
  UNKNOWN_INDEX: true,
  ENTITY_NOT_FOUND: true,
  ENTITY_ALREADY_EXISTS: true,
  ENTITY_TRASHED: true,
  ENTITY_NOT_TRASHED: true,
  RELATION_NOT_FOUND: true,
  RELATION_ALREADY_EXISTS: true,
  VALIDATION_FAILED: true,
  UNIQUE_VIOLATION: true,
  CARDINALITY_VIOLATION: true,
  CYCLE_DETECTED: true,
  REFERENCED: true,
  ENDPOINT_MISMATCH: true,
  HOOK_ABORTED: true,
  HOOK_CYCLE_LIMIT: true,
  ASYNC_CALLBACK_FORBIDDEN: true,
  INDEX_BUILD_FAILED: true,
  INDEX_NOT_READY: true,
  RESOURCE_LIMIT: true,
  CANCELLED: true,
  STORAGE_FULL: true,
  TXN_FULL: true,
  CORRUPTED: true,
  DURABILITY_FAILED: true,
  POISONED: true,
  IO: true,
  INTERNAL: true,
  CLOSED: true,
  READ_ONLY: true,
  NO_DATABASE: true,
  DATABASE_LOCKED: true,
  ALREADY_EXISTS: true,
  PANICKED: true,
  ALREADY_LOADED: true,
  TYPE_MISMATCH: true,
  WRONG_FORMAT: true,
  NOT_A_DATABASE: true,
  DATA_REPLACED: true,
  WRITE_CONFLICT: true,
  CURSOR_MOVED: true,
  SNAPSHOT_EXPIRED: true,
  DURABILITY_LOST: true,
  NOT_IN_HISTORY: true,
});

const NAPI_INVALID_ARG_CODES: Readonly<Record<string, true>> = Object.freeze({
  InvalidArg: true,
  ObjectExpected: true,
  StringExpected: true,
  NameExpected: true,
  FunctionExpected: true,
  NumberExpected: true,
  BooleanExpected: true,
  ArrayExpected: true,
  DateExpected: true,
  BigIntExpected: true,
});

const EARS_ERROR_BRAND = Symbol('elmdb.EarsError');

/**
 * Typed error raised by `@elmdb/ears` carrying a canonical `EarsErrorCode`.
 */
export class EarsError extends Error {
  /** Which error it is. */
  readonly code: EarsErrorCode;
  /** The place in the schema or the options that is wrong, such as `types.Task.fields.title`. */
  readonly path?: string;
  /** The `declaredBy` of the definition that is wrong. */
  readonly declaredBy?: string;

  constructor(
    code: EarsErrorCode,
    message: string,
    options?: {
      readonly cause?: unknown;
      readonly path?: string;
      readonly declaredBy?: string;
    },
  ) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = 'EarsError';
    this.code = code;
    if (options?.path !== undefined) {
      this.path = options.path;
    }
    if (options?.declaredBy !== undefined) {
      this.declaredBy = options.declaredBy;
    }
    Object.defineProperty(this, EARS_ERROR_BRAND, {
      value: true,
      writable: false,
      enumerable: false,
      configurable: false,
    });
  }
}

/**
 * Returns `true` when `code` indicates that the underlying database handle can no longer serve
 * background work (`CLOSED`, `PANICKED`, `POISONED`, `CORRUPTED`, `DURABILITY_FAILED`).
 * Shared across `WatchPump` and `autoMaintain` so fatal errors always fail-stop cleanly.
 */
export function isFatalHandleError(code: EarsErrorCode): boolean {
  return (
    code === 'CLOSED'
    || code === 'PANICKED'
    || code === 'POISONED'
    || code === 'CORRUPTED'
    || code === 'DURABILITY_FAILED'
  );
}

/** Type guard for `EarsError`, safe against revoked/hostile Proxies and prototype-spoofed objects. */
export function isEarsError(error: unknown): error is EarsError {
  if (typeof error !== 'object' || error === null) return false;
  try {
    if (!(error instanceof EarsError)) return false;
    const desc = Object.getOwnPropertyDescriptor(error, EARS_ERROR_BRAND);
    if (desc?.value !== true || desc.configurable !== false || desc.writable !== false) return false;
    const code = (error as { readonly code?: unknown }).code;
    return typeof code === 'string' && Object.prototype.hasOwnProperty.call(KNOWN_ERROR_CODES, code);
  } catch {
    return false;
  }
}

/**
 * Prints an error of background work that the program gave no handler for, so that a broken watch or maintainer is not a
 * silent one. It is not thrown: most such errors are retried, and an uncaught one would end a Node process. `CLOSED` is
 * left out, since background work that meets a closed database has only been stopped.
 */
export function reportUnhandled(what: string, error: EarsError): void {
  if (error.code === 'CLOSED') return;
  const { console } = globalThis as { readonly console?: { readonly error?: (...data: unknown[]) => void } };
  console?.error?.(`@elmdb/ears: ${what}`, error);
}

function safeReadProperty(obj: object, prop: string): unknown {
  try {
    return (obj as Record<string, unknown>)[prop];
  } catch {
    return undefined;
  }
}

function safeStringify(value: unknown): string {
  if (typeof value === 'string') return value;
  if (typeof value === 'symbol') return value.toString();
  try {
    return String(value);
  } catch {
    return '[unstringifiable error]';
  }
}

/**
 * Returns true if `error` is an `EarsError` or carries a canonical elmdb / N-API error code.
 * Used by `transact()` to wrap engine errors into `EarsError` while preserving user domain errors verbatim.
 */
export function hasKnownErrorCode(error: unknown): boolean {
  if (isEarsError(error)) return true;
  if (typeof error === 'object' && error !== null) {
    const maybeCode = safeReadProperty(error, 'code');
    if (typeof maybeCode === 'string') {
      return (
        Object.prototype.hasOwnProperty.call(KNOWN_ERROR_CODES, maybeCode)
        || Object.prototype.hasOwnProperty.call(NAPI_INVALID_ARG_CODES, maybeCode)
      );
    }
  }
  return false;
}

/**
 * Normalizes any thrown error (native `elmdb` N-API error or JS error) into an `EarsError`
 * while preserving its canonical `code` and original error as `cause`. For `HOOK_ABORTED` the `cause` is what the
 * `beforeCommit` hook threw, and for `CANCELLED` the `reason` of the signal.
 */
export function toEarsError(error: unknown, fallbackCode: EarsErrorCode = 'INTERNAL'): EarsError {
  if (isEarsError(error)) return error;
  if (typeof error === 'object' && error !== null) {
    const maybeCode = safeReadProperty(error, 'code');
    const maybeMessage = safeReadProperty(error, 'message');
    let code: EarsErrorCode = fallbackCode;
    let isKnownElmdbCode = false;
    if (typeof maybeCode === 'string') {
      if (Object.prototype.hasOwnProperty.call(KNOWN_ERROR_CODES, maybeCode)) {
        code = maybeCode as EarsErrorCode;
        isKnownElmdbCode = true;
      } else if (Object.prototype.hasOwnProperty.call(NAPI_INVALID_ARG_CODES, maybeCode)) {
        code = 'INVALID_ARGUMENT';
      }
    }
    const message = typeof maybeMessage === 'string' && maybeMessage.length > 0 ? maybeMessage : safeStringify(error);
    const maybePath = isKnownElmdbCode ? safeReadProperty(error, 'path') : undefined;
    const maybeDeclaredBy = isKnownElmdbCode ? safeReadProperty(error, 'declaredBy') : undefined;
    const path = typeof maybePath === 'string' && maybePath.length > 0 ? maybePath : undefined;
    const declaredBy = typeof maybeDeclaredBy === 'string' && maybeDeclaredBy.length > 0 ? maybeDeclaredBy : undefined;
    return new EarsError(code, message, {
      cause: code === 'HOOK_ABORTED' || code === 'CANCELLED' ? (safeReadProperty(error, 'cause') ?? error) : error,
      ...(path !== undefined && { path }),
      ...(declaredBy !== undefined && { declaredBy }),
    });
  }
  return new EarsError(fallbackCode, safeStringify(error), { cause: error });
}
