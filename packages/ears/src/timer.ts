import type { AfterClock, EarsClock } from './watch.ts';

/**
 * Shared single-timer slot with monotonic generation tokens, synchronous-clock safety,
 * `try/catch`-isolated cancellation, and idempotent disposal.
 *
 * Used by both `WatchPump` and `createEarsEngine` (`autoMaintain`) so a synchronous test clock
 * (`clock.after(ms, run)` invoking `run()` inline before returning its cancel handle) can never
 * overwrite a newly armed timer handle, and a throwing `cancel()` can never bypass `close()`.
 */
export class TimerSlot {
  readonly #clock: EarsClock | AfterClock;
  readonly #onError: (error: unknown) => void;
  #cancel: (() => void) | undefined = undefined;
  #gen = 0;
  #disposed = false;

  constructor(clock: EarsClock | AfterClock, onError: (error: unknown) => void) {
    this.#clock = clock;
    this.#onError = onError;
  }

  get armed(): boolean {
    return this.#cancel !== undefined;
  }

  get disposed(): boolean {
    return this.#disposed;
  }

  arm(delayMs: number, onFire: () => void): void {
    if (this.#disposed) return;
    this.cancel();
    const myGen = ++this.#gen;
    const safeDelay = Number.isFinite(delayMs) ? Math.max(0, Math.floor(delayMs)) : 0;
    let fired = false;

    const run = (): void => {
      if (fired || this.#disposed || this.#gen !== myGen) return;
      fired = true;
      this.#cancel = undefined;
      onFire();
    };

    let cancelHandle: () => void;
    try {
      if ('after' in this.#clock && typeof this.#clock.after === 'function') {
        cancelHandle = this.#clock.after(safeDelay, run);
      } else {
        const clock = this.#clock as EarsClock;
        const handle = clock.setTimeout(run, safeDelay);
        cancelHandle = () => clock.clearTimeout(handle);
      }
    } catch (error) {
      // A clock may enqueue the callback before throwing. Retire only this
      // generation so a synchronous re-arm remains usable.
      if (this.#gen === myGen) this.#gen++;
      this.#onError(error);
      return;
    }

    // Only store the returned cancel handle if the timer has NOT already fired synchronously,
    // has NOT been cancelled/re-armed inside `run()`, and this slot has NOT been disposed.
    if (!fired && !this.#disposed && this.#gen === myGen) {
      this.#cancel = cancelHandle;
    }
  }

  cancel(): void {
    this.#gen++;
    if (this.#cancel !== undefined) {
      const cancel = this.#cancel;
      this.#cancel = undefined;
      try {
        cancel();
      } catch {
        // Never let a throwing clock cancel function mask errors or wedge cleanup/close.
      }
    }
  }

  dispose(): void {
    this.#disposed = true;
    this.cancel();
  }
}
