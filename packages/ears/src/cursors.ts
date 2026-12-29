import { EarsError, toEarsError } from './errors.ts';

/** Read-only durability state returned by `admin.durable(seq)`. */
export type DurabilityState = 'durable' | 'not_yet' | 'lost';

/** Settled durability outcome returned by `admin.waitDurable(seq)`. */
export type SettledDurability =
  | { readonly state: 'durable'; readonly durableSeq: number }
  | { readonly state: 'lost' };

/** Cursor position within the change feed (`api-decisions.md` §14). */
export interface ChangedPosition {
  /** The commit. */
  sequence: number;
  /** Where to go on within that commit, when a page ended in the middle of it. */
  key?: string;
}

/**
 * Bounded change-feed page returned by `admin.changedSince(...)` (`api-decisions.md` §14).
 *
 * A copy outside the database, such as a search service, must take over only what is durable, since a crash can take the
 * latest commits back. `next` is no help there: the page and its entities can show commits after it. So read both in one
 * `transactWithReceipt(fn, { readOnly: true })`, and store them with `next` once `admin.waitDurable(receipt.readSeq)` says
 * `'durable'`. If it says `'lost'`, drop them and ask again from the position before.
 *
 * A copy inside the database needs no wait if `admin.advanceCursor()` moves its cursor in the unit that writes it. A crash
 * then takes back both.
 */
export interface ChangedEntities {
  /**
   * The entities that were created or changed, one entry for each commit that did so. Look each of them up in the unit
   * that read the page: one that is not there was destroyed since, and one that is may stand in `destroyed` as well,
   * if it was made again.
   */
  ids: string[];
  /** The commit of each entry of `ids`. */
  sequences: number[];
  /** The entities that were destroyed. What `ids` names as well exists only if the lookup finds it. */
  destroyed: string[];
  /** Whether these are the last changes so far. If not, ask again from `next`. */
  done: boolean;
  /** Where the next call starts. If `done` is `false`, it can be before the commit that the page was read from. */
  next: ChangedPosition;
  /**
   * `false` when changes after the position are no longer kept, or a crash took back the commit of the position. The only
   * way to catch up is then to read everything again.
   */
  complete: boolean;
}

/**
 * Structured value of a projection cursor returned on `CursorToken.value` (`api-decisions.md` §14).
 *
 * Inside an uncommitted unit after advancing to `'thisCommit'`, `.position` and/or `.pass` carry
 * the symbolic `'thisCommit'` sentinel (never a provisional integer) until commit finalization.
 */
export interface CursorValue {
  /** How far the reader has come in the change feed. */
  readonly position: ChangedPosition | 'thisCommit';
  /** The commit up to which the reader is now reading, if it keeps one. */
  readonly pass?: number | 'thisCommit';
  /** A number that the reader chooses, such as the version of its own code. */
  readonly version: number;
}

/** Target value passed to `admin.advanceCursor(token, value)` (`api-decisions.md` §14). */
export interface CursorAdvanceInput {
  /**
   * How far the reader has come in the change feed. `'thisCommit'` is the commit of this unit, `'readsFrom'` the last
   * one that it can see.
   */
  readonly position: ChangedPosition | 'thisCommit' | 'readsFrom';
  /** The commit up to which the reader is now reading, if it keeps one. It takes the same two words. */
  readonly pass?: number | 'thisCommit' | 'readsFrom';
  /** A number that the reader chooses, such as the version of its own code. */
  readonly version: number;
}

/**
 * Raw cursor returned by `readCursorRaw` and `advanceCursorRaw`. Pending
 * coordinates stay symbolic until a fresh read after commit. Only concrete
 * positions can resume a change-feed scan.
 */
export interface RawStoredCursor {
  /** How far the reader has come, or `'thisCommit'` in the unit that wrote it. */
  position: ChangedPosition | 'thisCommit';
  /** The commit up to which the reader is now reading, if it keeps one. */
  pass?: number | 'thisCommit';
  /** A number that the reader chooses. */
  version: number;
  /** Return this opaque pin together with rev. A pending pin expires with its unit. */
  nativePin: number;
  /** Opaque CAS receipt. A pending revision expires when its unit ends. Read again after commit. */
  rev: number;
}

/**
 * Opaque, deeply frozen, unit-scoped read receipt returned by `admin.cursor(name)` (`api-decisions.md` §14).
 *
 * Uses a private-brand abstract class (matching `BatchSlot`) backed by a database-scoped `WeakMap`
 * so raw strings, plain objects, spread clones, `Object.create` copies, `Proxy` wrappers,
 * cross-engine tokens, outside-unit tokens, and rolled-back savepoint tokens are rejected both at
 * compile time and at runtime with `EarsError('INVALID_ARGUMENT')`.
 */
export abstract class CursorToken {
  declare private readonly __cursorTokenBrand: 'CursorToken';
  /** The name that `cursor()` was called with. */
  readonly name: string;
  /** What the cursor holds, or `undefined` if it was never advanced. */
  readonly value: CursorValue | undefined;

  protected constructor(name: string, value: CursorValue | undefined) {
    this.name = name;
    this.value = value;
  }
}

class LiveCursorToken extends CursorToken {
  constructor(name: string, value: CursorValue | undefined) {
    super(name, value);
    Object.freeze(this);
  }
}

interface TokenScope {
  readonly parent: TokenScope | undefined;
  readonly undoStart: number;
  aborted: boolean;
}

interface NativeReceipt {
  readonly readReceipt: number;
  readonly nativePin: number | null;
  readonly rev: number | null;
}

interface TokenMeta {
  readonly scope: TokenScope | undefined;
  readonly unitId: number;
  readonly name: string;
  readonly stateId: number;
  readonly nativePin: number | null;
  readonly rev: number | null;
}

function freezePosition(pos: ChangedPosition): ChangedPosition {
  return Object.freeze(pos.key !== undefined ? { sequence: pos.sequence, key: pos.key } : { sequence: pos.sequence });
}

function freezeCursorValue(val: CursorValue): CursorValue {
  const pos = val.position === 'thisCommit' ? 'thisCommit' : freezePosition(val.position);
  return Object.freeze(
    val.pass !== undefined
      ? { position: pos, pass: val.pass, version: val.version }
      : { position: pos, version: val.version },
  );
}

function projectRawCursorValue(raw: RawStoredCursor, activeReadsFrom: number | null): CursorValue {
  if (activeReadsFrom === null) return freezeCursorValue(raw);
  // Older custom ports may still encode a pending coordinate numerically.
  const { position, pass, version } = raw;
  return freezeCursorValue({
    position: position !== 'thisCommit' && position.sequence > activeReadsFrom ? 'thisCommit' : position,
    pass: typeof pass === 'number' && pass > activeReadsFrom ? 'thisCommit' : pass,
    version,
  });
}

/**
 * A slot identifies the current generation of one cursor. Record just the
 * changes since each savepoint, including writes in committed children. Tokens
 * minted by a failed scope expire even if that scope only read existing slots.
 * Neither a slot generation nor a unit ID is ever rewound on rollback.
 */
export class CursorUnitTracker {
  readonly #tokenMeta = new WeakMap<CursorToken, TokenMeta | NativeReceipt>();
  #nextUnitId = 1;
  #nextStateId = 1;
  #activeUnitId: number | null = null;
  readonly #slots = new Map<string, number>();
  readonly #undo: Array<[name: string, previous: number | undefined]> = [];
  #scope: TokenScope | undefined;

  get hasActiveUnit(): boolean {
    return this.#activeUnitId !== null;
  }

  run<T>(fn: () => T): T {
    if (this.#activeUnitId === null) {
      this.#activeUnitId = this.#nextUnitId++;
      try {
        return fn();
      } finally {
        this.#activeUnitId = null;
        this.#slots.clear();
      }
    }
    const scope = { parent: this.#scope, undoStart: this.#undo.length, aborted: false };
    this.#scope = scope;
    try {
      return fn();
    } catch (error) {
      scope.aborted = true;
      while (this.#undo.length > scope.undoStart) {
        const [name, previous] = this.#undo.pop()!;
        if (previous === undefined) this.#slots.delete(name);
        else this.#slots.set(name, previous);
      }
      throw error;
    } finally {
      this.#scope = scope.parent;
      if (!scope.parent) this.#undo.length = 0;
    }
  }

  #replaceSlot(name: string): number {
    if (this.#scope !== undefined) this.#undo.push([name, this.#slots.get(name)]);
    const stateId = this.#nextStateId++;
    this.#slots.set(name, stateId);
    return stateId;
  }

  read(
    name: string,
    readRaw: (cursorName: string) => RawStoredCursor | null,
    getActiveReadsFrom?: () => number | null,
    readReceipt?: ((name: string) => number | null | undefined) | undefined,
  ): CursorToken {
    if (typeof name !== 'string' || name.length === 0) {
      throw new EarsError('INVALID_ARGUMENT', 'cursor name must be a non-empty string');
    }
    let raw: RawStoredCursor | null;
    try {
      raw = readRaw(name);
    } catch (error) {
      throw toEarsError(error);
    }
    let activeReadsFrom: number | null = null;
    if (!readReceipt && raw !== null && getActiveReadsFrom !== undefined) {
      try {
        activeReadsFrom = getActiveReadsFrom();
      } catch (error) {
        throw toEarsError(error);
      }
    }

    const value = raw === null ? undefined : projectRawCursorValue(raw, activeReadsFrom);
    const tok = new LiveCursorToken(name, value);
    if (readReceipt) {
      const id = readReceipt(name);
      if (id != null) this.#tokenMeta.set(tok, {
        readReceipt: id,
        nativePin: raw?.nativePin ?? null,
        rev: raw?.rev ?? null,
      });
      return tok;
    }
    // Custom ports without native receipt support track wrapper-owned scopes locally.
    if (this.#activeUnitId === null) return tok;
    this.#tokenMeta.set(tok, {
      unitId: this.#activeUnitId,
      scope: this.#scope,
      name,
      stateId: this.#slots.get(name) ?? this.#replaceSlot(name),
      nativePin: raw?.nativePin ?? null,
      rev: raw?.rev ?? null,
    });
    return tok;
  }

  advance(
    token: CursorToken,
    input: CursorAdvanceInput,
    readOnly: boolean,
    advanceRaw: (
      name: string,
      expectedNativePin: number | null,
      expectedRev: number | null,
      spec: CursorAdvanceInput,
      readReceipt?: number,
    ) => RawStoredCursor,
  ): void {
    if (typeof token !== 'object' || token === null) {
      throw new EarsError('INVALID_ARGUMENT', 'advanceCursor requires a valid CursorToken from admin.cursor(name)');
    }
    const meta = this.#tokenMeta.get(token);
    if (meta === undefined) {
      throw new EarsError('INVALID_ARGUMENT', 'advanceCursor requires a valid CursorToken from admin.cursor(name)');
    }
    if ('readReceipt' in meta) {
      if (readOnly) throw new EarsError('READ_ONLY', 'cannot advanceCursor on a read-only database');
      try {
        advanceRaw(token.name, meta.nativePin, meta.rev, input, meta.readReceipt);
      } catch (error) {
        throw toEarsError(error);
      }
      return;
    }
    if (this.#activeUnitId === null) {
      throw new EarsError('INVALID_ARGUMENT', 'advanceCursor must be called inside an active transact() unit');
    }
    // A read can reuse an unchanged outer slot. Its lifetime still ends when
    // any enclosing savepoint rolls back, even after an inner commit.
    for (let scope = meta.scope; scope !== undefined; scope = scope.parent) {
      if (scope.aborted) throw new EarsError('INVALID_ARGUMENT', 'CursorToken belongs to an aborted savepoint');
    }
    if (meta.unitId !== this.#activeUnitId) {
      throw new EarsError('INVALID_ARGUMENT', 'CursorToken does not belong to the active unit on this engine');
    }
    if (readOnly) {
      throw new EarsError('READ_ONLY', 'cannot advanceCursor on a read-only database');
    }
    if (this.#slots.get(meta.name) !== meta.stateId) {
      throw new EarsError('INVALID_ARGUMENT', 'CursorToken is stale or has already been consumed');
    }

    // The binding consumes the input exactly once. Derive symbolic positions
    // from the native read-back, never from getters after the write succeeded.
    try {
      advanceRaw(meta.name, meta.nativePin, meta.rev, input);
    } catch (error) {
      throw toEarsError(error);
    }
    this.#replaceSlot(meta.name);
  }

  reset(name: string, readOnly: boolean, resetRaw: (cursorName: string) => boolean): boolean {
    if (readOnly) {
      throw new EarsError('READ_ONLY', 'cannot resetCursor on a read-only database');
    }
    if (typeof name !== 'string' || name.length === 0) {
      throw new EarsError('INVALID_ARGUMENT', 'cursor name must be a non-empty string');
    }
    let existed: boolean;
    try {
      existed = resetRaw(name);
    } catch (error) {
      throw toEarsError(error);
    }
    if (this.#activeUnitId !== null) {
      this.#replaceSlot(name);
    }
    return existed;
  }
}
