/**
 * Structured concurrency on top of `AbortSignal` and explicit resource
 * management (`using` / `await using`, TC39 stage 4).
 *
 * The rule structured concurrency enforces: no task outlives the block that
 * started it. Tasks are spawned into a `Scope`, and leaving a block that
 * `await using`s the scope cancels whatever is still running and waits for it
 * to finish. Lifetimes then nest like the code does, so there are no stray
 * background promises and no forgotten timers. Prior art: Trio's nurseries,
 * Kotlin's `coroutineScope`, Java's `StructuredTaskScope`.
 *
 * Cancellation is cooperative: a task gets an `AbortSignal` and passes it to
 * whatever it blocks on (`sleep`, `Channel.send/take`, `fetch`, ...).
 */

/**
 * Run `fn` once when `signal` aborts. Disposing the result removes the
 * listener, so `using _ = onAbort(...)` scopes it to the enclosing block.
 * Without a signal it is a no-op.
 */
export function onAbort(signal: AbortSignal | undefined, fn: () => void): Disposable {
  if (!signal) return { [Symbol.dispose]() {} };
  signal.addEventListener("abort", fn, { once: true });
  return { [Symbol.dispose]: () => signal.removeEventListener("abort", fn) };
}

/**
 * Wait `ms`, or less if `signal` aborts first. Never rejects.
 * Resolves true if the full time passed, false if aborted.
 */
export async function sleep(ms: number, signal?: AbortSignal): Promise<boolean> {
  if (signal?.aborted) return false;
  const { promise, resolve } = Promise.withResolvers<boolean>();
  const timer = setTimeout(resolve, ms, true);
  using _ = onAbort(signal, () => {
    clearTimeout(timer);
    resolve(false);
  });
  return await promise;
}

/**
 * Put `key → value` into `map` for the lifetime of the enclosing block:
 * `using _ = hold(running, id, task)`. It is removed on dispose, unless
 * something else has replaced it meanwhile.
 */
export function hold<K, V>(map: Map<K, V>, key: K, value: V): Disposable {
  map.set(key, value);
  return {
    [Symbol.dispose]: () => {
      if (map.get(key) === value) map.delete(key);
    },
  };
}

/** What a task body sees of its own task. Not generic, so `spawn` can infer `T` from the body's return type. */
export interface TaskHandle {
  readonly name: string;
  readonly signal: AbortSignal;
  cancel(reason?: unknown): void;
}

/**
 * One unit of concurrent work inside a `Scope`. Its signal aborts when the
 * task is cancelled on its own (`cancel()`) or when its scope is.
 * Disposing a task cancels it and waits for it to settle.
 */
export class Task<T> implements TaskHandle, AsyncDisposable {
  readonly #controller = new AbortController();
  readonly signal: AbortSignal;
  readonly result: Promise<T>;

  /** Use `Scope.spawn`. The body starts synchronously, running until its first `await`. */
  constructor(
    readonly name: string,
    parent: AbortSignal,
    body: (task: TaskHandle) => Promise<T>,
  ) {
    this.signal = AbortSignal.any([parent, this.#controller.signal]);
    // The async IIFE turns a synchronous throw in `body` into a rejection.
    this.result = (async () => body(this))();
  }

  cancel(reason?: unknown): void {
    this.#controller.abort(reason);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.cancel();
    await this.result.catch(() => {});
  }
}

/**
 * A task group. Tasks are spawned into it, and its lifetime bounds theirs:
 *
 *   await using scope = new Scope("work");
 *   scope.spawn("a", (task) => doA(task.signal));
 *   scope.spawn("b", (task) => doB(task.signal));
 *   // leaving the block: cancel a and b if still running, wait for both
 *
 * Fail-fast: if a task rejects, the whole scope (siblings and child scopes)
 * is cancelled, the failure propagates to the parent scope, and disposing
 * rethrows the first error. A task that should not take its siblings down
 * catches its own errors.
 */
export class Scope implements AsyncDisposable {
  readonly #controller = new AbortController();
  readonly #tasks = new Set<Task<unknown>>();
  readonly #children = new Set<Scope>();
  readonly #parent: Scope | undefined;
  #failure: { error: unknown } | undefined;
  readonly signal: AbortSignal;

  constructor(
    readonly name: string,
    parent?: Scope,
  ) {
    this.#parent = parent;
    this.signal = parent ? AbortSignal.any([parent.signal, this.#controller.signal]) : this.#controller.signal;
  }

  /** A nested scope: cancelled with this one, disposed before this one finishes disposing. */
  child(name: string): Scope {
    const child = new Scope(name, this);
    this.#children.add(child);
    return child;
  }

  /** Start `body` as a task of this scope. Throws if the scope is already cancelled. */
  spawn<T>(name: string, body: (task: TaskHandle) => Promise<T>): Task<T> {
    if (this.signal.aborted) throw new Error(`cannot spawn "${name}": scope "${this.name}" is cancelled`);
    const task = new Task(name, this.signal, body);
    this.#tasks.add(task);
    // Attaching this handler also marks the rejection as handled, so a failed
    // task never becomes an "unhandled rejection". It surfaces from dispose instead.
    task.result.then(
      () => this.#tasks.delete(task),
      (error) => {
        this.#tasks.delete(task);
        this.#fail(error);
      },
    );
    return task;
  }

  cancel(reason?: unknown): void {
    this.#controller.abort(reason);
  }

  #fail(error: unknown): void {
    if (this.#failure) return;
    this.#failure = { error };
    this.cancel(error);
    if (this.#parent) this.#parent.#fail(error);
  }

  /** Cancel everything still running, wait for all of it, rethrow the first failure. */
  async [Symbol.asyncDispose](): Promise<void> {
    this.cancel();
    // spawn() refuses once cancelled, so these sets only shrink; loop until empty.
    while (this.#children.size > 0 || this.#tasks.size > 0) {
      await Promise.allSettled([
        ...[...this.#children].map((child) => child[Symbol.asyncDispose]()),
        ...[...this.#tasks].map((task) => task.result),
      ]);
    }
    if (this.#parent) this.#parent.#children.delete(this);
    if (this.#failure) throw this.#failure.error;
  }
}
