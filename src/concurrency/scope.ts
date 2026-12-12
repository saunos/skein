/**
 * Structured concurrency on top of `AbortSignal` and explicit resource
 * management (`using` / `await using`, TC39 stage 4).
 *
 * The rule structured concurrency enforces: no task outlives the block that
 * started it. Tasks are spawned into a `Scope`, and leaving a block that
 * `await using`s the scope stops whatever is still running, in reverse order
 * of registration, and waits for it to finish. Lifetimes then nest like the code does, so there are no stray
 * background promises and no forgotten timers. Prior art: Trio's nurseries,
 * Kotlin's `coroutineScope`, Java's `StructuredTaskScope`.
 *
 * Cancellation is cooperative: a task gets an `AbortSignal` and passes it to
 * whatever it blocks on (`sleep`, `Channel.send/take`, `fetch`, ...).
 */

import { type Clock, systemClock } from "./clock.ts";

/**
 * Thrown when a run stops because its signal aborted. `reason` is the
 * abort reason of the signal.
 */
export class CancelledError extends Error {
  override readonly name = "CancelledError";
  constructor(readonly reason?: unknown) {
    super(
      reason instanceof Error ? `cancelled: ${reason.message}` : "cancelled",
      { cause: reason },
    );
  }
}

/**
 * Run `fn` once when `signal` aborts. Disposing the result removes the
 * listener, so `using _ = onAbort(...)` scopes it to the enclosing block.
 * Without a signal it is a no-op.
 */
export function onAbort(
  signal: AbortSignal | undefined,
  fn: () => void,
): Disposable {
  if (!signal) return { [Symbol.dispose]() {} };
  signal.addEventListener("abort", fn, { once: true });
  return { [Symbol.dispose]: () => signal.removeEventListener("abort", fn) };
}

/**
 * Wait `ms` on `systemClock`, or less if `signal` aborts first. Never rejects.
 * Resolves true if the full time passed, false if aborted.
 * For code that a test must control, use `task.clock.sleep` (or
 * `scope.clock.sleep`) instead.
 */
export function sleep(ms: number, signal?: AbortSignal): Promise<boolean> {
  return systemClock.sleep(ms, signal);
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
  /** The clock of the scope of the task. Wait with `task.clock.sleep(ms, task.signal)`. */
  readonly clock: Clock;
  cancel(reason?: unknown): void;
  /**
   * What the task waits on now, for diagnostics (`Scope.snapshot`). A free
   * text label, or `undefined` when unknown. Plain async code can set it;
   * effect tasks that `scoped` spawns set it automatically.
   */
  waitingOn: string | undefined;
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
  /** Resolves when the task stops, also if it fails. Never rejects, so it is safe to give to `Scope.defer`. */
  readonly settled: Promise<void>;
  /** What the task waits on now, for diagnostics. See `TaskHandle.waitingOn`. */
  waitingOn: string | undefined = undefined;

  /** Use `Scope.spawn`. The body starts synchronously, running until its first `await`. */
  constructor(
    readonly name: string,
    parent: AbortSignal,
    body: (task: TaskHandle) => Promise<T>,
    readonly clock: Clock = systemClock,
  ) {
    this.signal = AbortSignal.any([parent, this.#controller.signal]);
    // The async IIFE turns a synchronous throw in `body` into a rejection.
    this.result = (async () => body(this))();
    this.settled = this.result.then(
      () => {},
      () => {},
    );
  }

  cancel(reason?: unknown): void {
    this.#controller.abort(reason);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.cancel();
    await this.settled;
  }
}

/** Options of `new Scope(name, options)`. */
export interface ScopeOptions {
  /** The parent scope: it cancels this scope, and a failure here cancels it. */
  readonly parent?: Scope;
  /** The time source. Default: the clock of `parent`, else `systemClock`. */
  readonly clock?: Clock;
}

/**
 * A task group and a resource stack in one object. A scope owns an
 * `AsyncDisposableStack`, and every task, child scope and resource that you
 * give to the scope goes onto that stack:
 *
 *   await using scope = new Scope("pipeline");
 *   const queue = new Channel<Job>(100);
 *   const consumer = scope.spawn("consumer", (task) => drain(queue, task.signal));
 *   scope.defer(() => consumer.settled); // 3. wait until the consumer drains the queue
 *   scope.use(queue); // 2. close the queue
 *   scope.spawn("producer", (task) => produce(queue, task.signal)); // 1. stop the producer
 *
 * Disposal unwinds the stack in reverse order (LIFO), one entry at a time.
 * A task entry cancels that task and waits for it. A task that the unwind has
 * not reached yet continues to run. Thus the registration order is the
 * shutdown order, and a graceful shutdown (stop the producers, close the
 * queue, let the consumers drain) needs no hand-written code.
 *
 * Fail-fast: if a task rejects, the scope cancels its signal at once. All
 * tasks and child scopes see the abort together, and the failure propagates to
 * the parent scope. The unwind continues, and disposal rethrows the first
 * failure. If a cleanup step also throws, disposal throws a `SuppressedError`
 * (the same convention as `AsyncDisposableStack`): `error` is the cleanup
 * error and `suppressed` is the task failure. A task that must not stop its
 * siblings catches its own errors.
 */
export class Scope implements AsyncDisposable {
  readonly #controller = new AbortController();
  readonly #stack = new AsyncDisposableStack();
  readonly #parent: Scope | undefined;
  /** Tasks that have not settled, in spawn order. For `snapshot` only. */
  readonly #tasks = new Set<Task<unknown>>();
  /** Child scopes that have not finished their unwind, in creation order. For `snapshot` only. */
  readonly #children = new Set<Scope>();
  #failure: { error: unknown } | undefined;
  #closing = false;
  readonly signal: AbortSignal;
  /** The time source of the scope. Its tasks and child scopes get the same clock. */
  readonly clock: Clock;

  /**
   * `options` can also be the parent scope (the older form). Prefer
   * `parent.child(name)` to make a child scope: it also puts the child on
   * the stack of the parent.
   */
  constructor(
    readonly name: string,
    options?: ScopeOptions | Scope,
  ) {
    const { parent, clock } =
      options instanceof Scope ? { parent: options, clock: undefined } : (options ?? {});
    this.#parent = parent;
    this.clock = clock ?? parent?.clock ?? systemClock;
    this.signal = parent
      ? AbortSignal.any([parent.signal, this.#controller.signal])
      : this.#controller.signal;
  }

  /** True after disposal starts. After that, the scope accepts no new tasks or resources. */
  get closing(): boolean {
    return this.#closing;
  }

  /**
   * Put a resource on the stack, and return it. Disposal of the scope
   * disposes the resource after all entries that you add later.
   * `null` and `undefined` are accepted and ignored, as in `AsyncDisposableStack.use`.
   * Throws if disposal has started. In that case the caller still owns the resource.
   */
  use<T extends AsyncDisposable | Disposable | null | undefined>(
    resource: T,
  ): T {
    this.#assertOpen("use a resource");
    return this.#stack.use(resource);
  }

  /** Put a value that is not disposable on the stack, with the function that cleans it up. */
  adopt<T>(value: T, onDispose: (value: T) => PromiseLike<void> | void): T {
    this.#assertOpen("adopt a value");
    return this.#stack.adopt(value, onDispose);
  }

  /** Put a cleanup function on the stack. Disposal awaits it if it returns a promise. */
  defer(onDispose: () => PromiseLike<void> | void): void {
    this.#assertOpen("defer a cleanup");
    this.#stack.defer(onDispose);
  }

  /**
   * Make a nested scope and put it on the stack. The parent cancels the child,
   * and a failure in the child cancels the parent. When the unwind of the
   * parent gets to the child, the child unwinds its own stack.
   */
  child(name: string): Scope {
    this.#assertOpen(`make child scope "${name}"`);
    const child = new Scope(name, { parent: this });
    this.#children.add(child);
    // Use #unwind, not dispose: a failure in the child already got to this
    // scope through #fail, so a rethrow here would report it two times.
    // Errors from the cleanup steps of the child still come through.
    this.#stack.defer(() => child.#unwind());
    return child;
  }

  /**
   * Start `body` as a task of this scope, and put the task on the stack.
   * Throws if the scope is cancelled or if disposal has started.
   */
  spawn<T>(name: string, body: (task: TaskHandle) => Promise<T>): Task<T> {
    this.#assertOpen(`spawn "${name}"`);
    if (this.signal.aborted)
      throw new Error(
        `cannot spawn "${name}": scope "${this.name}" is cancelled`,
      );
    const task = new Task(name, this.signal, body, this.clock);
    // An AsyncDisposableStack cannot remove entries. So the stack entry holds
    // the task through this variable, and the variable is cleared when the task
    // settles. A scope that runs many short tasks then keeps only one small
    // closure for each finished task, not the task and its result.
    let running: Task<T> | undefined = task;
    // The same rule for the list that `snapshot` reads: a settled task leaves it.
    this.#tasks.add(task);
    // A rejection handler here also marks the rejection as handled, so a failed
    // task never becomes an "unhandled rejection". It comes out of dispose instead.
    // A task that ends with `CancelledError` after its signal aborted did what
    // it was told: it stopped. That is not a failure, so it does not abort the
    // scope. An uncaught `CancelledError` while the task itself was not cancelled
    // (e.g. an internal timeout inside the task) is still a real failure.
    task.result.then(
      () => {
        running = undefined;
        this.#tasks.delete(task);
      },
      (error) => {
        running = undefined;
        this.#tasks.delete(task);
        if (!(error instanceof CancelledError && task.signal.aborted))
          this.#fail(error);
      },
    );
    this.#stack.defer(() => running?.[Symbol.asyncDispose]());
    return task;
  }

  /** Abort the signal of the scope: all its tasks and child scopes see the abort together. */
  cancel(reason?: unknown): void {
    this.#controller.abort(reason);
  }

  #assertOpen(action: string): void {
    if (this.#closing)
      throw new Error(`cannot ${action}: scope "${this.name}" is closing`);
  }

  #fail(error: unknown): void {
    if (this.#failure) return;
    this.#failure = { error };
    this.cancel(error);
    if (this.#parent) this.#parent.#fail(error);
  }

  /**
   * Unwind the stack in LIFO order, then abort the signal. Throws only the
   * errors of the cleanup steps; task failures go through #fail. A second call
   * does nothing, because `disposeAsync` on a disposed stack does nothing.
   */
  async #unwind(): Promise<void> {
    this.#closing = true;
    try {
      await this.#stack.disposeAsync();
    } finally {
      // Every entry has stopped. The abort is for code that holds the signal after this point.
      this.cancel();
      // Nothing of this scope runs now, so the snapshot of the parent leaves it out.
      if (this.#parent) this.#parent.#children.delete(this);
    }
  }

  /**
   * A tree of what runs in this scope now, for diagnostics: the tasks that
   * have not settled, and the child scopes that have not finished their
   * unwind, each in start order. A plain object that you can log or send
   * as JSON. `formatSnapshot` makes text of it.
   *
   * A task is `"cancelling"` when its signal has aborted but it has not
   * settled yet (it runs its cleanup).
   */
  snapshot(): ScopeSnapshot {
    return {
      name: this.name,
      closing: this.#closing,
      cancelled: this.signal.aborted,
      tasks: [...this.#tasks].map((task) => ({
        name: task.name,
        state: task.signal.aborted ? "cancelling" : "running",
        ...(task.waitingOn === undefined ? {} : { waitingOn: task.waitingOn }),
      })),
      children: [...this.#children].map((child) => child.snapshot()),
    };
  }

  /**
   * `console.log(scope)` and `util.inspect(scope)` in Bun and Node show the
   * text tree of `formatSnapshot`. The key is the documented symbol that
   * both runtimes look for.
   */
  [Symbol.for("nodejs.util.inspect.custom")](): string {
    return formatSnapshot(this.snapshot());
  }

  /** Unwind the stack, then rethrow the first task failure (see the class comment for `SuppressedError`). */
  async [Symbol.asyncDispose](): Promise<void> {
    let cleanup: { error: unknown } | undefined;
    try {
      await this.#unwind();
    } catch (error) {
      cleanup = { error };
    }
    if (this.#failure && cleanup) {
      throw new SuppressedError(
        cleanup.error,
        this.#failure.error,
        `scope "${this.name}": cleanup failed after a task failed`,
      );
    }
    if (this.#failure) throw this.#failure.error;
    if (cleanup) throw cleanup.error;
  }
}

/** One task in a `ScopeSnapshot`. */
export interface TaskSnapshot {
  readonly name: string;
  /** `"cancelling"`: the signal of the task has aborted, but the task has not settled. */
  readonly state: "running" | "cancelling";
  /** What the task waits on now (see `TaskHandle.waitingOn`). Absent when unknown. */
  readonly waitingOn?: string;
}

/** What `Scope.snapshot` returns: a scope, its running tasks and its child scopes. */
export interface ScopeSnapshot {
  readonly name: string;
  /** True after disposal of the scope started. */
  readonly closing: boolean;
  /** True when the signal of the scope has aborted. */
  readonly cancelled: boolean;
  readonly tasks: readonly TaskSnapshot[];
  readonly children: readonly ScopeSnapshot[];
}

/**
 * Make an indented text tree of a snapshot, for logs:
 *
 *   scope "server" (open)
 *   ├─ task "accept" running, waiting on skein/Await
 *   └─ scope "conn-42" (cancelled)
 *      └─ task "handler" cancelling, waiting on db/Query
 *
 * Tasks come before child scopes. Names are quoted as JSON strings, so a
 * name with a quote or a line break cannot break the tree.
 */
export function formatSnapshot(snapshot: ScopeSnapshot): string {
  return snapshotLines(snapshot).join("\n");
}

/**
 * The lines of one scope: its own line, then its tasks and child scopes as
 * the branches of a tree. Recursive: the lines of a child scope come back
 * without indentation, and this level puts the branch characters in front
 * of them. The last entry gets "└─" and spaces below it; the others get
 * "├─" and a "│" line below them.
 */
function snapshotLines(scope: ScopeSnapshot): string[] {
  const entries: string[][] = [
    ...scope.tasks.map((task) => [formatTask(task)]),
    ...scope.children.map((child) => snapshotLines(child)),
  ];
  const lines = [scopeLine(scope)];
  entries.forEach((entry, i) => {
    const last = i === entries.length - 1;
    entry.forEach((line, j) => {
      const branch = j === 0 ? (last ? "└─ " : "├─ ") : last ? "   " : "│  ";
      lines.push(branch + line);
    });
  });
  return lines;
}

/** The first line of a scope: its name and its state. */
function scopeLine(scope: ScopeSnapshot): string {
  const states = [
    ...(scope.closing ? ["closing"] : []),
    ...(scope.cancelled ? ["cancelled"] : []),
  ];
  return `scope ${JSON.stringify(scope.name)} (${states.length ? states.join(", ") : "open"})`;
}

/** The line of a task: its name, its state and what it waits on. */
function formatTask(task: TaskSnapshot): string {
  const waiting =
    task.waitingOn === undefined ? "" : `, waiting on ${task.waitingOn}`;
  return `task ${JSON.stringify(task.name)} ${task.state}${waiting}`;
}
