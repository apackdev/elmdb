import type { AfterClock, EarsClock } from './watch.ts';

interface Wake {
  readonly deadlineMs: number;
  cancel?: () => void;
}

/**
 * Single, earliest-deadline timer. Wake identity rejects stale callbacks,
 * even when a clock enqueues before throwing or fires during registration.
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
    const safeDelay = Number.isFinite(delayMs) ? Math.max(0, Math.floor(delayMs)) : 0;
    const previous = this.#wake;
    const deadlineMs = nowMs + safeDelay;
    if (previous && previous.deadlineMs <= deadlineMs) return;

    const wake: Wake = { deadlineMs };
    this.#wake = wake;
    let fired = false;
    const run = (): void => {
      if (this.#wake !== wake) return;
      fired = true;
      this.#wake = undefined;
      onFire();
    };

    let cancelHandle: () => void;
    try {
      if ('after' in this.#clock && typeof this.#clock.after === 'function') {
        cancelHandle = this.#clock.after(safeDelay, run, background);
      } else {
        const clock = this.#clock as EarsClock;
        const handle = clock.setTimeout(run, safeDelay);
        if (background) unrefTimer(handle);
        cancelHandle = () => clock.clearTimeout(handle);
      }
    } catch (error) {
      // Restore both the handle and deadline only while this arm owns the slot.
      if (this.#wake === wake) this.#wake = previous;
      else cancelSafely(previous?.cancel);
      this.#onError(error);
      return;
    }

    if (this.#wake === wake) wake.cancel = cancelHandle;
    else if (!fired) cancelSafely(cancelHandle);
    cancelSafely(previous?.cancel);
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
