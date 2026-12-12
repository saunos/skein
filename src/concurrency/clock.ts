/**
 * Injectable time source.
 *
 * Code that waits for time asks a `Clock` instead of calling `setTimeout`
 * directly. Production code uses `systemClock`. A test gives a `TestClock`
 * and moves the time with `advance`, so a 5-minute timeout completes in a
 * few milliseconds of real time and timers fire in a known order. This is
 * the "virtual time" or "fake timers" pattern (compare `TestClock` in ZIO and
 * Effect, and `TestScheduler` in RxJS), but it is scoped: only code that gets
 * the clock sees the virtual time. Global `setTimeout` stays real.
 */

/** A source of time and timers. */
export interface Clock {
  /** The time now in milliseconds. Only differences between two values are meaningful. */
  now(): number;
  /**
   * Wait `ms`, or less if `signal` aborts first. Never rejects.
   * Resolves `true` if the full time passed, `false` if the signal aborted.
   */
  sleep(ms: number, signal?: AbortSignal): Promise<boolean>;
}

/** The real clock: `performance.now()` and `setTimeout`. */
export const systemClock: Clock = {
  now: () => performance.now(),
  sleep(ms, signal) {
    if (signal?.aborted) return Promise.resolve(false);
    const { promise, resolve } = Promise.withResolvers<boolean>();
    const onAbort = () => {
      clearTimeout(timer);
      resolve(false);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve(true);
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
    return promise;
  },
};

/** One pending `TestClock.sleep`. */
interface TestTimer {
  /** The virtual time at which the timer fires. */
  readonly at: number;
  /** Registration order. It breaks ties between timers with the same `at`. */
  readonly seq: number;
  readonly fire: () => void;
}

/** Let all pending promise callbacks run: resolves after one event loop turn. */
const drainMicrotasks = () =>
  new Promise<void>((resolve) => setImmediate(resolve));

/**
 * A clock for tests. Its time moves only when you call `advance`.
 *
 *   const clock = new TestClock();
 *   const done = program.runAsyncWith({ clock });
 *   await clock.advance(5 * 60_000); // the 5-minute timeout fires now
 *   await done;
 *
 * A sleep fires only inside `advance`, also `sleep(0)`: nothing moves on
 * its own, so a test that forgets to advance hangs instead of passing by
 * chance.
 */
export class TestClock implements Clock {
  #now: number;
  #seq = 0;
  readonly #timers = new Set<TestTimer>();

  /** `start` is the value of `now()` before the first `advance`. */
  constructor(start = 0) {
    this.#now = start;
  }

  now(): number {
    return this.#now;
  }

  /** The number of sleeps that wait now. Useful to check that the code under test waits. */
  get pending(): number {
    return this.#timers.size;
  }

  sleep(ms: number, signal?: AbortSignal): Promise<boolean> {
    if (signal?.aborted) return Promise.resolve(false);
    const { promise, resolve } = Promise.withResolvers<boolean>();
    const onAbort = () => {
      this.#timers.delete(timer);
      resolve(false);
    };
    const timer: TestTimer = {
      at: this.#now + Math.max(0, ms),
      seq: this.#seq++,
      fire: () => {
        signal?.removeEventListener("abort", onAbort);
        resolve(true);
      },
    };
    this.#timers.add(timer);
    signal?.addEventListener("abort", onAbort, { once: true });
    return promise;
  }

  /**
   * Move the time forward by `ms`, and fire each timer that becomes due, in
   * time order (registration order for the same time). Before each timer,
   * `now()` is the time of that timer.
   *
   * After each timer, and once before the first, it waits one event loop
   * turn. Thus the code that a timer woke runs, and can set its next timer,
   * before the time moves on. A timer that such code sets inside the window
   * also fires in this call. Resolves when no due timer is left; then
   * `now()` is the old time plus `ms`.
   *
   * Code that does real I/O between two sleeps can need more than one turn.
   * Such code is not deterministic with any fake clock.
   */
  async advance(ms: number): Promise<void> {
    if (!(ms >= 0)) throw new RangeError("advance: ms must be >= 0");
    const target = this.#now + ms;
    await drainMicrotasks();
    for (;;) {
      const next = this.#nextDue(target);
      if (!next) break;
      this.#timers.delete(next);
      this.#now = next.at;
      next.fire();
      await drainMicrotasks();
    }
    this.#now = target;
  }

  /** The earliest timer at or before `target`, or `undefined`. A linear scan: test timers are few. */
  #nextDue(target: number): TestTimer | undefined {
    let best: TestTimer | undefined;
    for (const t of this.#timers) {
      if (t.at > target) continue;
      if (!best || t.at < best.at || (t.at === best.at && t.seq < best.seq))
        best = t;
    }
    return best;
  }
}
