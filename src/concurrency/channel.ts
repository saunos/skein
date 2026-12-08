import { onAbort } from "./scope.ts";

/** Returned by `Channel.take()` once nothing more will come: closed and drained, or aborted. */
export const CLOSED: unique symbol = Symbol("closed");

/**
 * Returned by `Channel.tryTake()` when no value is there now, but the
 * channel is still open. A symbol, not `undefined`, because `undefined` can
 * be a value in the channel.
 */
export const EMPTY: unique symbol = Symbol("empty");

/** Remove and return the oldest element of a Set (Sets iterate in insertion order). */
function shift<T>(set: Set<T>): T | undefined {
  for (const first of set) {
    set.delete(first);
    return first;
  }
  return undefined;
}

/**
 * A bounded async FIFO queue between producers and consumers, in the style of
 * Go channels.
 *
 * - Backpressure: `send` resolves only once there is room, so fast producers
 *   slow down to the consumer's pace instead of buffering without bound.
 * - Cancellation: `send` and `take` accept an `AbortSignal` and give up
 *   (false / `CLOSED`) when it aborts, so a stopped task never stays stuck
 *   on a full or empty queue.
 * - `close()` stops new sends, lets consumers drain what is buffered, then
 *   makes `take()` return `CLOSED`. `using ch = new Channel(n)` closes on
 *   scope exit.
 * - Async-iterable: `for await (const v of ch)` reads until closed and drained.
 */
export class Channel<T> implements Disposable, AsyncIterable<T> {
  readonly #buffer: T[] = [];
  /** Consumers waiting for a value (the buffer is empty). */
  readonly #takers = new Set<(value: T | typeof CLOSED) => void>();
  /** Producers waiting for room (the buffer is full). */
  readonly #senders = new Set<{ value: T; resolve: (sent: boolean) => void }>();
  #closed = false;

  constructor(readonly capacity: number) {
    if (capacity < 1) throw new RangeError("capacity must be >= 1");
  }

  get size(): number {
    return this.#buffer.length;
  }

  get closed(): boolean {
    return this.#closed;
  }

  /** Enqueue without waiting. False if full or closed: the caller decides whether to drop. */
  trySend(value: T): boolean {
    if (this.#closed) return false;
    const taker = shift(this.#takers);
    if (taker)
      taker(value); // hand off directly, the buffer stays empty
    else if (this.#buffer.length < this.capacity) this.#buffer.push(value);
    else return false;
    return true;
  }

  /** Enqueue, waiting while full. False if the channel closes or `signal` aborts first. */
  async send(value: T, signal?: AbortSignal): Promise<boolean> {
    if (signal?.aborted) return false;
    if (this.trySend(value)) return true;
    if (this.#closed) return false;

    const { promise, resolve } = Promise.withResolvers<boolean>();
    const waiting = { value, resolve };
    this.#senders.add(waiting);
    using _ = onAbort(signal, () => {
      this.#senders.delete(waiting);
      resolve(false);
    });
    return await promise;
  }

  /**
   * Dequeue the oldest value without waiting.
   *
   * @returns The value; `CLOSED` if the channel is closed and drained; or
   *   `EMPTY` if no value is there now and the channel is still open.
   */
  tryTake(): T | typeof CLOSED | typeof EMPTY {
    if (this.#buffer.length > 0) {
      const value = this.#buffer.shift() as T;
      // A slot just freed up: admit the longest-waiting sender.
      const sender = shift(this.#senders);
      if (sender) {
        this.#buffer.push(sender.value);
        sender.resolve(true);
      }
      return value;
    }
    return this.#closed ? CLOSED : EMPTY;
  }

  /** Dequeue the oldest value, waiting while empty. `CLOSED` once closed and drained, or if `signal` aborts. */
  async take(signal?: AbortSignal): Promise<T | typeof CLOSED> {
    const now = this.tryTake();
    if (now !== EMPTY) return now;
    if (signal?.aborted) return CLOSED;

    const { promise, resolve } = Promise.withResolvers<T | typeof CLOSED>();
    this.#takers.add(resolve);
    // If a value was handed off just before the abort, resolve(CLOSED) is a no-op: nothing is lost.
    using _ = onAbort(signal, () => {
      this.#takers.delete(resolve);
      resolve(CLOSED);
    });
    return await promise;
  }

  /** Read values as an async generator until the channel is closed and drained, or `signal` aborts. */
  async *stream(signal?: AbortSignal): AsyncGenerator<T, void, undefined> {
    while (true) {
      const value = await this.take(signal);
      if (value === CLOSED) return;
      yield value;
    }
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return this.stream();
  }

  /** Idempotent. Buffered values stay available to `take()`; blocked senders get false. */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    // Invariant: takers wait only on an empty buffer, senders only on a full one,
    // so at most one of these loops has anything to do and their order is irrelevant.
    for (const taker of this.#takers) taker(CLOSED);
    for (const sender of this.#senders) sender.resolve(false);
    this.#takers.clear();
    this.#senders.clear();
  }

  [Symbol.dispose](): void {
    this.close();
  }
}
