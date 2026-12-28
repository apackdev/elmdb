// elmdb's zero-dependency binary wire batch encoder declarations (`elmdb-wire` EWB1).

/** Branded intra-batch entity reference returned by `WireBatchBuilder.create(...)`. */
export declare class BatchSlot {
  readonly slot: number
  constructor(index: number)
}

export type EntityTarget = string | BatchSlot

/** A relation from `getEdges()` fits as it is, to copy its weight and info. */
export interface LinkOptions {
  weight?: number
  info?: unknown
}

/**
 * Fluent builder encoding atomic `elmdb-wire` (`EWB1`) binary batch frames for `Database.executeWireBatch`.
 *
 * Each call encodes its values before it returns, so changing an object afterwards does not change the batch. A call
 * that throws adds nothing. A batch holds at most 1,000,000 values, those inside lists and objects included, and 256 MiB.
 * A call beyond that throws `RESOURCE_LIMIT`.
 */
export declare class WireBatchBuilder {
  constructor()
  create(typeName: string, fields: Record<string, unknown>, externalId?: string): BatchSlot
  patch(target: EntityTarget, fields: Record<string, unknown>): this
  unset(target: EntityTarget, fields: string[]): this
  trash(target: EntityTarget): this
  restore(target: EntityTarget): this
  destroy(target: EntityTarget): this
  link(source: EntityTarget, relKind: string, target: EntityTarget, opts?: LinkOptions): this
  /** Removes the `relKind` relations from `source` to `target`. A missing or undefined argument throws; `unlinkAll` is the wide form. */
  unlink(source: EntityTarget, relKind: string, target: EntityTarget): this
  /** Removes every relation leaving `source`, of every kind. */
  unlinkAll(source: EntityTarget): this
  /** Removes every `relKind` relation leaving `source`. An undefined `relKind` throws. */
  unlinkAll(source: EntityTarget, relKind: string): this
  upsert(typeName: string, row: { readonly id: string } & Record<string, unknown>): this
  readonly length: number
  encode(): Uint8Array
}

/**
 * Synchronously builds and encodes an `elmdb-wire` binary batch frame.
 * Throws `TypeError` if `fn` returns a Promise/thenable.
 */
export declare function buildWireBatch(fn: (batch: WireBatchBuilder) => void): Uint8Array

/** Encodes a single JS value into `elmdb-wire` canonical binary format (symmetric with `decodeWireValue`). */
export declare function encodeWireValue(value: unknown): Uint8Array

/** Decodes an `elmdb-wire` canonical binary value into a native JS value (`Date`, `Uint8Array`, safe `number`/`bigint`). */
export declare function decodeWireValue(bytes: Uint8Array): unknown
