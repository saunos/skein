import { CLOSED } from "./channel.ts";
import { onAbort } from "./scope.ts";

/**
 * One reader of a `Watch`. Dispose it to unsubscribe: a pending `next()`
 * then returns `CLOSED`.
 */
export interface WatchSubscription<T> extends Disposable, AsyncIterable<T> {
  /**
   * Waits until the value changes after the last value this subscription
   * saw, then returns the newest value. If several `set` calls come between
   * two `next` calls, the subscription gets only the newest value.
   * A subscription has one reader: do not call `next` again before the
   * last call resolves (use one subscription per reader).
   *
   * @param signal - Stops the wait.
   * @returns The newest value, or `CLOSED` when the watch closes (and the
   *   subscription saw the last value), the subscription is disposed, or
   *   `signal` aborts.
   */
  next(signal?: AbortSignal): Promise<T | typeof CLOSED>;

  /** Reads values as an async generator until `next` returns `CLOSED`. */
  stream(signal?: AbortSignal): AsyncGenerator<T, void, undefined>;
}

/** The state that `Watch` keeps for one subscription. */
interface Reader {
  /** The version of the last value that this reader returned. */
  seen: number;
  /** Set while a `next()` call waits. `set` and `close` call it. */
  wake?: () => void;
}

/**
 * A value that changes, with readers that wait for the change. This is a
 * "watch channel" (`tokio::sync::watch` in Rust) or a conflating broadcast.
 *
 * ```ts
 * using rev = new Watch(0);
 * using changes = rev.subscribe();
 * send(load()); // the initial snapshot
 * for await (const _ of changes.stream(signal)) send(load());
 * // somewhere else: rev.set(rev.value + 1);
 * ```
 *
 * - Conflation: the watch keeps one value, not a queue. A slow reader
 *   misses intermediate values and gets the newest one. So `set` never
 *   waits, and memory does not grow with slow readers.
 * - A new subscription counts the current value as seen. Its first `next()`
 *   waits for the next `set`. Read `watch.value` to get the current value.
 * - Every `set` is a change, also when the new value is equal to the old one.
 * - `close()` stops new values. A reader that did not see the last value
 *   gets it first, and then `CLOSED` (the same "drain, then CLOSED" rule as
 *   `Channel`). `using w = new Watch(v)` closes on scope exit.
 */
export class Watch<T> implements Disposable {
  #value: T;
  #version = 0;
  #closed = false;
  readonly #readers = new Set<Reader>();

  constructor(initial: T) {
    this.#value = initial;
  }

  /** The current value. It stays readable after `close()`. */
  get value(): T {
    return this.#value;
  }

  /** The number of `set` calls that changed the value. Starts at 0. */
  get version(): number {
    return this.#version;
  }

  /** The number of open subscriptions. */
  get subscribers(): number {
    return this.#readers.size;
  }

  get closed(): boolean {
    return this.#closed;
  }

  /**
   * Replaces the value and wakes every waiting reader. Never waits.
   *
   * @returns False if the watch is closed (the value does not change).
   */
  set(value: T): boolean {
    if (this.#closed) return false;
    this.#value = value;
    this.#version++;
    this.#wakeAll();
    return true;
  }

  /**
   * Adds a reader. On a closed watch, its `next()` returns `CLOSED` at once.
   */
  subscribe(): WatchSubscription<T> {
    const reader: Reader = { seen: this.#version };
    let disposed = false;
    if (!this.#closed) this.#readers.add(reader);

    const next = async (signal?: AbortSignal): Promise<T | typeof CLOSED> => {
      while (true) {
        if (disposed || signal?.aborted) return CLOSED;
        if (reader.seen < this.#version) {
          reader.seen = this.#version;
          return this.#value;
        }
        if (this.#closed) return CLOSED;
        // Nothing new: wait until `set`, `close`, dispose or abort calls
        // `wake`, then check again from the top of the loop.
        const { promise, resolve } = Promise.withResolvers<void>();
        reader.wake = resolve;
        {
          using _ = onAbort(signal, resolve);
          await promise;
        }
        reader.wake = undefined;
      }
    };

    async function* stream(signal?: AbortSignal) {
      while (true) {
        const value = await next(signal);
        if (value === CLOSED) return;
        yield value;
      }
    }

    return {
      next,
      stream,
      [Symbol.asyncIterator]: () => stream(),
      [Symbol.dispose]: () => {
        if (disposed) return;
        disposed = true;
        this.#readers.delete(reader);
        reader.wake?.();
      },
    };
  }

  /**
   * Stops new values. Idempotent. Waiting readers wake up: they get the
   * last value if they did not see it, else `CLOSED`.
   */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#wakeAll();
    // A closed watch has no more changes to give, so it forgets its readers.
    // Their `next()` still returns an unseen last value, because `next`
    // compares versions and does not need the set.
    this.#readers.clear();
  }

  [Symbol.dispose](): void {
    this.close();
  }

  #wakeAll(): void {
    for (const reader of this.#readers) reader.wake?.();
  }
}
