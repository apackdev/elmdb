import type { EarsErrorCode } from './errors.ts';

/** Category of an observed `@elmdb/ears` engine operation. `'unit'` is a `transact()`. Nothing reports `'load'` yet. */
export type EarsOperationKind = 'read' | 'write' | 'unit' | 'load';

/** Metadata describing an `@elmdb/ears` operation when it starts. */
export interface EarsOperation {
  /** What kind of operation starts. */
  readonly kind: EarsOperationKind;
  /** The number of writes in a batch, and 1 for everything else. */
  readonly ops: number;
  /** Whether a query watch runs this read. */
  readonly watch: boolean;
  /** Whether it runs inside a `transact()`. */
  readonly inUnit: boolean;
  /** Not set. The commit is in the result. */
  readonly sequence?: number;
}

/** Completion outcome passed to the finisher returned by `EarsOperationObserver.start`. */
export interface EarsOperationResult {
  /** How it ended. `'aborted'` is a unit whose callback threw. */
  readonly outcome: 'ok' | 'error' | 'aborted';
  /** The commit, for a write or a unit that made one. */
  readonly sequence?: number;
  /** The size of an encoded batch, and 0 for everything else. */
  readonly requestBytes: number;
  /** Always 0: answers come back as JavaScript values, not as bytes. */
  readonly responseBytes: number;
  /** The code of the error, when `outcome` is `'error'`. */
  readonly errorCode?: EarsErrorCode;
}

/**
 * Opt-in synchronous operation observer for telemetry (e.g. OpenTelemetry `ears.*` spans)
 * or test operation counting. Incurs zero overhead when omitted.
 */
export interface EarsOperationObserver {
  /** Called as an operation starts. The function it returns is called as the operation ends. */
  start(operation: EarsOperation): (result: EarsOperationResult) => void;
}
