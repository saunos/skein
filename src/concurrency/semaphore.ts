import { CancelledError, onAbort } from "./scope.ts";

/**
 * One permit of a `Semaphore`. Dispose it (or call `release()`) to give the
 * permit back. Both are idempotent, so a permit cannot be released twice.
 */
export interface Permit extends Disposable {
  release(): void;
}

/** A waiting `acquire` call. `grant` gives it a permit. */
interface Waiter {
  grant(): void;
  fail(error: CancelledError): void;
}

/**
 * A counting semaphore: at most `permits` holders at the same time. With
 * `permits = 1` it is a mutex (a mutual-exclusion lock).
 *
 * ```ts
 * const lock = new Semaphore(1);
 * {
 *   using _ = await lock.acquire(signal);
 *   await writeTransaction();
 * } // the permit goes back here, also if the block throws
 * ```
 *
 * - Fairness: waiters get permits in FIFO order. `release()` gives the
 *   permit directly to the oldest waiter ("hand-off"), so a new caller of
 *   `tryAcquire()` cannot take it first ("barging").
 * - Cancellation: `acquire` accepts an `AbortSignal`. If the signal aborts
 *   first, the waiter leaves the queue and `acquire` throws a
 *   `CancelledError`. A `Scope` does not count `CancelledError` as a failure.
 * - `close()` makes all waiters and all later `acquire` calls throw a
 *   `CancelledError`. Permits that holders have now stay valid.
 *   `using sem = new Semaphore(n)` closes on scope exit.
 *
 * Unlike `Channel`, `acquire` throws instead of returning a flag. The reason
 * is that code which ignores a "not acquired" flag would run without the
 * lock, and a `using` declaration cannot check a flag.
 */
export class Semaphore implements Disposable {
  #available: number;
  readonly #waiters = new Set<Waiter>();
  #closed = false;

  /**
   * @param permits - The number of holders allowed at the same time. Must be
   *   an integer >= 1.
   * @throws RangeError if `permits` is not an integer >= 1.
   */
  constructor(readonly permits: number) {
    if (!Number.isInteger(permits) || permits < 1)
      throw new RangeError("permits must be an integer >= 1");
    this.#available = permits;
  }

  /** The number of permits that nobody holds now. */
  get available(): number {
    return this.#available;
  }

  /** The number of `acquire` calls that wait for a permit. */
  get waiting(): number {
    return this.#waiters.size;
  }

  get closed(): boolean {
    return this.#closed;
  }

  /**
   * Takes a permit without waiting.
   *
   * @returns A permit, or `undefined` if no permit is free, other callers
   *   wait already (FIFO order), or the semaphore is closed.
   */
  tryAcquire(): Permit | undefined {
    if (this.#closed || this.#available === 0 || this.#waiters.size > 0)
      return undefined;
    this.#available--;
    return this.#permit();
  }

  /**
   * Takes a permit, and waits while none is free.
   *
   * @param signal - Stops the wait, for example when a client disconnects.
   * @returns A permit. Release it exactly once (`using` does this for you).
   * @throws CancelledError if `signal` aborts or the semaphore closes before
   *   a permit is free. Its `reason` is the abort reason of the signal, or an
   *   `Error("semaphore closed")`.
   */
  async acquire(signal?: AbortSignal): Promise<Permit> {
    if (signal?.aborted) throw new CancelledError(signal.reason);
    if (this.#closed) throw closedError();
    const permit = this.tryAcquire();
    if (permit) return permit;

    const { promise, resolve, reject } = Promise.withResolvers<void>();
    const waiter: Waiter = { grant: resolve, fail: reject };
    this.#waiters.add(waiter);
    // `#release` and `close` remove the waiter from the set before they
    // settle the promise. So if the abort comes after a grant, this callback
    // finds nothing to delete and its reject is a no-op: the permit is not
    // lost, and the caller gets it.
    using _ = onAbort(signal, () => {
      if (this.#waiters.delete(waiter)) reject(new CancelledError(signal?.reason));
    });
    await promise;
    return this.#permit();
  }

  /**
   * Makes all waiters and all later `acquire` calls throw a `CancelledError`.
   * Idempotent. Holders keep their permits and can release them as usual.
   */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    const waiters = [...this.#waiters];
    this.#waiters.clear();
    for (const waiter of waiters) waiter.fail(closedError());
  }

  [Symbol.dispose](): void {
    this.close();
  }

  /**
   * Makes the handle for one permit that the caller already counted.
   * The `released` flag makes release idempotent, so a second `release()`
   * (or a `release()` and then a dispose) does not add a permit.
   */
  #permit(): Permit {
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      this.#release();
    };
    return { release, [Symbol.dispose]: release };
  }

  /** Gives one permit back: to the oldest waiter if there is one, else to the pool. */
  #release(): void {
    for (const waiter of this.#waiters) {
      this.#waiters.delete(waiter);
      // Hand-off: the permit goes from the holder to the waiter, so
      // `#available` does not change.
      waiter.grant();
      return;
    }
    this.#available++;
  }
}

function closedError(): CancelledError {
  return new CancelledError(new Error("semaphore closed"));
}
