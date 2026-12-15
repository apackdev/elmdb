import { EarsError, toEarsError } from './errors.ts';

/** Read-only durability state returned by `admin.durable(seq)`. */
export type DurabilityState = 'durable' | 'not_yet' | 'lost';

/** Settled durability outcome returned by `admin.waitDurable(seq)`. */
export type SettledDurability =
  | { readonly state: 'durable'; readonly durableSeq: number }
  | { readonly state: 'lost' };

/** Cursor position within the change feed (`api-decisions.md` §14). */
export interface ChangedPosition {
  sequence: number;
  key?: string;
}

/** Bounded change-feed page returned by `admin.changedSince(...)` (`api-decisions.md` §14). */
export interface ChangedEntities {
  ids: string[];
  sequences: number[];
  destroyed: string[];
  done: boolean;
  next: ChangedPosition;
  complete: boolean;
}

/**
 * Structured value of a projection cursor returned on `CursorToken.value` (`api-decisions.md` §14).
 *
 * Inside an uncommitted unit after advancing to `'thisCommit'`, `.position` and/or `.pass` carry
 * the symbolic `'thisCommit'` sentinel (never a provisional integer) until commit finalization.
 */
export interface CursorValue {
  readonly position: ChangedPosition | 'thisCommit';
  readonly pass?: number | 'thisCommit';
  readonly version: number;
}

/** Target value passed to `admin.advanceCursor(token, value)` (`api-decisions.md` §14). */
export interface CursorAdvanceInput {
  readonly position: ChangedPosition | 'thisCommit' | 'readsFrom';
  readonly pass?: number | 'thisCommit' | 'readsFrom';
  readonly version: number;
}

/** Raw persisted cursor payload returned by the native binding's `readCursorRaw` / `advanceCursorRaw`. */
export interface RawStoredCursor {
  position: ChangedPosition;
  pass?: number;
  version: number;
  nativePin: number;
  rev: number;
}

/**
 * Opaque, deeply frozen, unit-scoped read receipt returned by `admin.cursor(name)` (`api-decisions.md` §14).
 *
 * Uses a private-brand abstract class (matching `BatchSlot`) backed by a module-private `WeakMap`
 * so raw strings, plain objects, spread clones, `Object.create` copies, `Proxy` wrappers,
 * cross-engine tokens, outside-unit tokens, and rolled-back savepoint tokens are rejected both at
 * compile time and at runtime with `EarsError('INVALID_ARGUMENT')`.
 */
export abstract class CursorToken {
  declare private readonly __cursorTokenBrand: 'CursorToken';
  readonly name: string;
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
  parent: TokenScope | undefined;
  aborted: boolean;
}

interface TokenMeta {
  readonly scope?: TokenScope | undefined;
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

interface CursorSlotState {
  readonly stateId: number;
  readonly symbolic?: CursorValue;
  readonly symbolicRev?: number;
}

function projectRawCursorValue(raw: RawStoredCursor, activeReadsFrom: number | null): CursorValue {
  const pos: ChangedPosition | 'thisCommit' =
    activeReadsFrom !== null && raw.position.sequence > activeReadsFrom
      ? 'thisCommit'
      : raw.position;
  const pass: number | 'thisCommit' | undefined =
    raw.pass === undefined
      ? undefined
      : activeReadsFrom !== null && raw.pass > activeReadsFrom
        ? 'thisCommit'
        : raw.pass;
  return freezeCursorValue({
    position: pos,
    ...(pass !== undefined && { pass }),
    version: raw.version,
  });
}

/**
 * Per-database ABA-free cursor token and savepoint tracker (`api-decisions.md` §14).
 *
 * - `nextStateId` is strictly monotonic (never rolled back on savepoint abort), eliminating ABA
 *   token resurrection.
 * - Savepoint stack snapshots `slots` on entry and restores on rollback, keeping outer tokens
 *   valid after an inner savepoint aborts while invalidating every token minted inside the aborted
 *   inner savepoint.
 * - Preserves symbolic `'thisCommit'` read-back inside the uncommitted unit without leaking
 *   provisional commit sequences.
 */
export class CursorUnitTracker {
  readonly #tokenMeta = new WeakMap<CursorToken, TokenMeta>();
  #nextUnitId = 1;
  #nextStateId = 1;
  #activeUnitId: number | null = null;
  #slots = new Map<string, CursorSlotState>();
  #savepoints: Array<{ slots: Map<string, CursorSlotState>; scope: TokenScope }> = [];

  get hasActiveUnit(): boolean {
    return this.#activeUnitId !== null;
  }

  enterOuterUnit(): void {
    this.#activeUnitId = this.#nextUnitId++;
    this.#slots = new Map();
    this.#savepoints = [];
  }

  leaveOuterUnit(): void {
    this.#activeUnitId = null;
    this.#slots = new Map();
    this.#savepoints = [];
  }

  pushSavepoint(): void {
    const scope = { parent: this.#savepoints.at(-1)?.scope, aborted: false };
    this.#savepoints.push({ slots: new Map(this.#slots), scope });
  }

  commitSavepoint(): void {
    this.#savepoints.pop();
  }

  rollbackSavepoint(): void {
    const prev = this.#savepoints.pop();
    if (prev !== undefined) {
      prev.scope.aborted = true;
      this.#slots = prev.slots;
    }
  }

  read(
    name: string,
    readRaw: (cursorName: string) => RawStoredCursor | null,
    getActiveReadsFrom?: () => number | null,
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
    if (raw !== null && getActiveReadsFrom !== undefined) {
      try {
        activeReadsFrom = getActiveReadsFrom();
      } catch (error) {
        throw toEarsError(error);
      }
    }

    if (this.#activeUnitId === null) {
      const value = raw === null ? undefined : projectRawCursorValue(raw, activeReadsFrom);
      const tok = new LiveCursorToken(name, value);
      this.#tokenMeta.set(tok, {
        unitId: 0,
        name,
        stateId: 0,
        nativePin: raw?.nativePin ?? null,
        rev: raw?.rev ?? null,
      });
      return tok;
    }

    let slot = this.#slots.get(name);
    if (slot === undefined) {
      slot = { stateId: this.#nextStateId++ };
      this.#slots.set(name, slot);
    }

    let value: CursorValue | undefined;
    if (slot.symbolic !== undefined && raw !== null && slot.symbolicRev === raw.rev) {
      value = freezeCursorValue(slot.symbolic);
    } else if (raw !== null) {
      value = projectRawCursorValue(raw, activeReadsFrom);
    }

    const tok = new LiveCursorToken(name, value);
    this.#tokenMeta.set(tok, {
      unitId: this.#activeUnitId,
      scope: this.#savepoints.at(-1)?.scope,
      name,
      stateId: slot.stateId,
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
    ) => RawStoredCursor,
  ): void {
    if (typeof token !== 'object' || token === null) {
      throw new EarsError('INVALID_ARGUMENT', 'advanceCursor requires a valid CursorToken from admin.cursor(name)');
    }
    const meta = this.#tokenMeta.get(token);
    if (meta === undefined) {
      throw new EarsError('INVALID_ARGUMENT', 'advanceCursor requires a valid CursorToken from admin.cursor(name)');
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
    const currentSlot = this.#slots.get(meta.name);
    if (currentSlot === undefined || currentSlot.stateId !== meta.stateId) {
      throw new EarsError('INVALID_ARGUMENT', 'CursorToken is stale or has already been consumed');
    }

    let stored: RawStoredCursor;
    try {
      stored = advanceRaw(meta.name, meta.nativePin, meta.rev, input);
    } catch (error) {
      throw toEarsError(error);
    }

    const hasSymbolic = input.position === 'thisCommit' || input.pass === 'thisCommit';
    const symbolic: CursorValue | undefined = hasSymbolic
      ? {
          position: input.position === 'thisCommit' ? 'thisCommit' : stored.position,
          ...(input.pass !== undefined && {
            pass: input.pass === 'thisCommit' ? 'thisCommit' : stored.pass,
          }),
          version: stored.version,
        }
      : undefined;

    this.#slots.set(meta.name, {
      stateId: this.#nextStateId++,
      ...(symbolic !== undefined && { symbolic, symbolicRev: stored.rev }),
    });
  }

  reset(name: string, readOnly: boolean, resetRaw: (cursorName: string) => boolean): void {
    if (readOnly) {
      throw new EarsError('READ_ONLY', 'cannot resetCursor on a read-only database');
    }
    if (typeof name !== 'string' || name.length === 0) {
      throw new EarsError('INVALID_ARGUMENT', 'cursor name must be a non-empty string');
    }
    try {
      resetRaw(name);
    } catch (error) {
      throw toEarsError(error);
    }
    if (this.#activeUnitId !== null) {
      this.#slots.set(name, { stateId: this.#nextStateId++ });
    }
  }
}
