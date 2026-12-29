import type { AfterClock, EarsClock } from './watch.ts';

/** The longest delay that `setTimeout` can keep. It fires after 1 ms when given more. */
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1;

interface Wake {
  readonly deadlineMs: number;
  readonly delayMs: number;
  cancel?: () => void;
}

/**
 * Single, earliest-deadline timer. Wake identity rejects stale callbacks,
 * even when a clock enqueues before throwing or fires during registration.
 * A delay longer than a timer can keep is waited for in parts.
 */
export class TimerSlot {
  readonly #clock: EarsClock | AfterClock;
  readonly #onError: (error: unknown) => void;
  #wake?: Wake;
  #disposed = false;

  constructor(clock: EarsClock | AfterClock, onError: (error: unknown) => void) {
    this.#clock = clock;
    this.#onError = onError;
  }

  get armed(): boolean {
    return this.#wake !== undefined;
  }

  // Monotonic time is only needed when comparing absolute deadlines.
  // Closure watches coalesce 1ms wakes and only upgrade to immediate.
  // A background timer does not keep the process alive.
  arm(delayMs: number, onFire: () => void, nowMs = 0, background = false): void {
    if (this.#disposed) return;
    let safeDelay = Number.isFinite(delayMs) ? Math.max(0, Math.floor(delayMs)) : 0;
    const previous = this.#wake;
    if (previous) {
      // The timer of `previous` does not follow a clock that is set ahead: past its deadline it can still have its whole
      // delay to go. So it is kept only if that delay is no longer than this one.
      if (previous.delayMs <= safeDelay) return;
      safeDelay = Math.min(safeDelay, Math.max(0, previous.deadlineMs - nowMs));
    }

    const wake: Wake = { deadlineMs: nowMs + safeDelay, delayMs: safeDelay };
    this.#wake = wake;
    let leftMs = safeDelay;
    const waitForNextPart = (): void => {
      // A clock can fire a part while it arms it. This loops then, as the parts of a long delay would fill the stack.
      for (;;) {
        const partMs = Math.min(leftMs, MAX_TIMER_DELAY_MS);
        leftMs -= partMs;
        let arming = true;
        let elapsed = false;
        const cancelHandle = this.#start(partMs, () => {
          if (this.#wake !== wake || elapsed) return;
          elapsed = true;
          if (leftMs > 0) {
            if (!arming) waitOn();
            return;
          }
          this.#wake = undefined;
          onFire();
        }, background);
        arming = false;
        if (this.#wake !== wake) {
          if (!elapsed) cancelSafely(cancelHandle);
          return;
        }
        if (!elapsed) {
          wake.cancel = cancelHandle;
          return;
        }
      }
    };
    const waitOn = (): void => {
      try {
        waitForNextPart();
      } catch (error) {
        if (this.#wake === wake) this.#wake = undefined;
        this.#onError(error);
      }
    };

    try {
      waitForNextPart();
    } catch (error) {
      // Restore both the handle and deadline only while this arm owns the slot.
      if (this.#wake === wake) this.#wake = previous;
      else cancelSafely(previous?.cancel);
      this.#onError(error);
      return;
    }
    cancelSafely(previous?.cancel);
  }

  #start(delayMs: number, run: () => void, background: boolean): () => void {
    if ('after' in this.#clock && typeof this.#clock.after === 'function') {
      return this.#clock.after(delayMs, run, background);
    }
    const clock = this.#clock as EarsClock;
    const handle = clock.setTimeout(run, delayMs);
    if (background) unrefTimer(handle);
    return () => clock.clearTimeout(handle);
  }

  cancel(): void {
    const pending = this.#wake;
    this.#wake = undefined;
    cancelSafely(pending?.cancel);
  }

  dispose(): void {
    this.#disposed = true;
    this.cancel();
  }
}

/** Lets the process end while the timer is pending. Browsers have numbers for handles, and nothing to end. */
export function unrefTimer(handle: unknown): void {
  (handle as { readonly unref?: () => void } | null | undefined)?.unref?.();
}

function cancelSafely(cancel?: () => void): void {
  try { cancel?.(); }
  catch { /* A clock cancellation failure must not interrupt cleanup. */ }
}
