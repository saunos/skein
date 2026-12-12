/**
 * Structured concurrency as effects.
 *
 * A program asks for scope operations (`spawn`, `join`, `use`, `defer`,
 * `child`) as effects, and `scoped(name, body)` interprets them with a `Scope`.
 * So the body says *what* runs concurrently, and `scoped` decides *where* it
 * runs and when it stops.
 *
 *   const pipeline = scoped("pipeline", function* () {
 *     const queue = new Channel<number>(10);
 *     const consumer = yield* spawn("consumer", consume.with(queue));
 *     yield* defer(() => consumer.settled); // 3. wait until the consumer drains the queue
 *     yield* use(queue);                    // 2. close the queue
 *     yield* spawn("producer", produce.with(queue)); // 1. stop the producer
 *     yield* promise((signal) => sleep(1000, signal));
 *   });
 *   await pipeline.handle(Log, (m) => (console.log(m), resume())).runAsyncWith({ signal });
 *
 * Effects of spawned programs (and `child` handles) bubble out into the type
 * of `scoped` alongside the body's own effects. Attach handlers normally with
 * `.handle()` or `.handleAll()` on `scoped` or on any enclosing `Program`:
 *
 * - Both the body and every spawned program see the enclosing handlers
 *   (a spawned program's own `.handle()` handlers still run first).
 * - If an enclosing handler returns `cancel(value)` inside a spawned task,
 *   the scope aborts and unwinds all siblings and resources, and the cancel
 *   routes cleanly back to the owning `.handle()` frame.
 * - When the body ends, the scope unwinds its stack in LIFO order (see `Scope`).
 * - A task that fails aborts the scope. The body stops at its next await, the
 *   scope unwinds, and the run fails with the error of the task.
 * - A cancel of the run cancels the scope at once (a hard stop). Then the
 *   scope unwinds, and the run rejects with `CancelledError`.
 * - A task that ends with `CancelledError` after being cancelled is not a
 *   failure of the scope.
 */

import {
  Await,
  CancelToFrame,
  Program,
  promise,
  cancel,
  cancelToFrame,
  captureHandlers,
  catchExternalCancel,
  currentClock,
  currentSignal,
  effect,
  getCurrentRun,
  isPromiseLike,
  resume,
  settleOrAbort,
  withHandlerEnv,
  type AnyEffect,
  type AwaitEffect,
  type AwaitThunk,
  type BoundHandler,
  type Control,
  type Effect,
  type HandlerEnv,
  type Handlers,
  type RunOptions,
  type Settled,
} from "./effect.ts";
import {
  CancelledError,
  Scope,
  onAbort,
  type ScopeSnapshot,
  type Task,
  type TaskHandle,
} from "../concurrency/scope.ts";

// ---------------------------------------------------------------------------
// The effects
// ---------------------------------------------------------------------------

const SCOPE_PREFIX = "skein/scope/";

/** All scope effects have a tag with this prefix. */
type ScopeTag = `${typeof SCOPE_PREFIX}${string}`;

/** The payload of `spawn`. It keeps `E`, so that `scoped` can bubble the effects of spawned programs outward. */
export interface SpawnRequest<E extends AnyEffect, R> {
  readonly name: string;
  readonly program: Program<E, R, []>;
}

/** Start a program as a task of the scope. `E` is the effects of that program. */
export interface SpawnEffect<
  E extends AnyEffect = AnyEffect,
  R = unknown,
> extends Effect<"skein/scope/spawn", SpawnRequest<E, R>, Task<R>> {}
/** Put a resource on the stack of the scope. */
export type UseEffect<T = unknown> = Effect<"skein/scope/use", T, T>;
/** The payload of `acquire`: a lazy resource factory and an optional custom releaser. */
export interface AcquireRequest<T = unknown> {
  readonly make: (signal: AbortSignal) => PromiseLike<T> | T;
  readonly release?: (resource: T) => PromiseLike<void> | void;
}
/** Lazily acquire a resource and put it on the stack of the scope. */
export type AcquireEffect<T = unknown> = Effect<
  "skein/scope/acquire",
  AcquireRequest<T>,
  T
>;
/** Put a cleanup step on the stack of the scope. */
export type DeferEffect = Effect<
  "skein/scope/defer",
  () => PromiseLike<void> | void,
  void
>;
/** Make a nested scope for code that is not an effect. `E` is the effects of the programs that it spawns. */
export interface ChildEffect<E extends AnyEffect = AnyEffect> extends Effect<
  "skein/scope/child",
  string,
  ScopeHandle<E>
> {}

/** Get a snapshot of the enclosing scope, for diagnostics. */
export type ScopeSnapshotEffect = Effect<
  "skein/scope/snapshot",
  void,
  ScopeSnapshot
>;

/** Scope effects whose nested spawns and child handles are bounded to effects in `E` (plus Await and scope effects). */
export type ScopeEffectOf<E extends AnyEffect = never> =
  | SpawnEffect<E | AwaitEffect | ScopeEffectOf<E>, any>
  | UseEffect<any>
  | AcquireEffect<any>
  | DeferEffect
  | ChildEffect<E>
  | ScopeSnapshotEffect;

/** Any scope effect. */
export type ScopeEffect = ScopeEffectOf<any>;

const ANONYMOUS = "anonymous";

/**
 * A nested scope, for code that is not an effect (a request handler, a
 * timer callback). It can spawn programs and cancel, but it cannot dispose:
 * the parent scope disposes it. After that, `spawn` throws.
 */
export interface ScopeHandle<E extends AnyEffect> {
  readonly name: string;
  readonly signal: AbortSignal;
  /** Start `program` as a task of this scope. It uses the enclosing handlers of `scoped`. */
  spawn<R>(
    program: Program<E | AwaitEffect | ScopeEffectOf<E>, R, []>,
  ): Task<R>;
  /** Start `program` as a named task of this scope. It uses the enclosing handlers of `scoped`. */
  spawn<R>(
    name: string,
    program: Program<E | AwaitEffect | ScopeEffectOf<E>, R, []>,
  ): Task<R>;
  cancel(reason?: unknown): void;
  /** What runs in this scope now (see `Scope.snapshot`). Works also after the scope closed. */
  snapshot(): ScopeSnapshot;
}

// Each helper is generic per call (as `promise` is), so each effect resumes
// with its own type. The `effect(...)` defs below are the untyped makers.
const SpawnDef = effect("skein/scope/spawn")<
  SpawnRequest<AnyEffect, unknown>,
  Task<unknown>
>();
const UseDef = effect("skein/scope/use")<unknown, unknown>();
const AcquireDef = effect("skein/scope/acquire")<
  AcquireRequest<unknown>,
  unknown
>();
const DeferDef = effect("skein/scope/defer")<
  () => PromiseLike<void> | void,
  void
>();
const ChildDef = effect("skein/scope/child")<string, ScopeHandle<AnyEffect>>();
const SnapshotDef = effect("skein/scope/snapshot")<void, ScopeSnapshot>();

/**
 * Start `program` as a task of the enclosing scope, and get its `Task`.
 * The program runs concurrently with the body, inheriting the enclosing
 * `.handle()` handlers of `scoped` (after the program's own handlers).
 * Throws at the `yield*` if the scope is closing or cancelled.
 */
export function spawn<E extends AnyEffect, R>(
  program: Program<E, R, []>,
): SpawnEffect<E, R>;
export function spawn<E extends AnyEffect, R>(
  name: string,
  program: Program<E, R, []>,
): SpawnEffect<E, R>;
export function spawn<E extends AnyEffect, R>(
  nameOrProgram: string | Program<E, R, []>,
  maybeProgram?: Program<E, R, []>,
): SpawnEffect<E, R> {
  const name = typeof nameOrProgram === "string" ? nameOrProgram : ANONYMOUS;
  const program =
    typeof nameOrProgram === "string"
      ? (maybeProgram as Program<E, R, []>)
      : nameOrProgram;
  return SpawnDef({ name, program } as SpawnRequest<
    AnyEffect,
    unknown
  >) as unknown as SpawnEffect<E, R>;
}

/** Wait for a task, and get its result. Rejects as the task does. */
export function join<R>(task: Task<R>): AwaitEffect<R> {
  return promise(() => task.result, `skein/join(${JSON.stringify(task.name)})`);
}

/** Put `resource` on the stack of the scope, and get it back. The scope disposes it when it unwinds. */
export function use<T extends AsyncDisposable | Disposable | null | undefined>(
  resource: T,
): UseEffect<T> {
  return UseDef(resource) as UseEffect<T>;
}

/**
 * Lazily acquire a resource inside the enclosing scope and register it for
 * LIFO disposal when the scope unwinds.
 *
 * Unlike `use(resource)`, `make` is a thunk that only runs when the effect is
 * interpreted (so an `AcquireEffect` value can be reused across runs or
 * yielded multiple times). `make` receives the run/task `AbortSignal` and may
 * be synchronous or asynchronous.
 *
 * - Single-argument overload: `make` returns a `Disposable`, `AsyncDisposable`,
 *   `null`, or `undefined` (or a promise thereof), disposed via `scope.use`.
 * - Two-argument overload: `make` returns any value (or promise thereof),
 *   cleaned up with `release` via `scope.adopt`.
 *
 * If the scope closes or `signal` aborts while `make` is in flight, the
 * acquired resource is released immediately so it cannot leak.
 */
export function acquire<
  R extends
    | AsyncDisposable
    | Disposable
    | null
    | undefined
    | PromiseLike<AsyncDisposable | Disposable | null | undefined>,
>(make: (signal: AbortSignal) => R): AcquireEffect<Awaited<R>>;
export function acquire<R>(
  make: (signal: AbortSignal) => R,
  release: (resource: Awaited<R>) => PromiseLike<void> | void,
): AcquireEffect<Awaited<R>>;
export function acquire<R>(
  make: (signal: AbortSignal) => R,
  release?: (resource: Awaited<R>) => PromiseLike<void> | void,
): AcquireEffect<Awaited<R>> {
  return AcquireDef({
    make,
    release,
  } as AcquireRequest<unknown>) as unknown as AcquireEffect<Awaited<R>>;
}

/** Put a cleanup step on the stack of the scope. The unwind awaits it if it returns a promise. */
export function defer(onDispose: () => PromiseLike<void> | void): DeferEffect {
  return DeferDef(onDispose) as DeferEffect;
}

/**
 * Make a nested scope, and get a handle to it for code that is not an
 * effect. `E` is the effects of the programs that the handle spawns; those
 * effects bubble out of `scoped` so enclosing `.handle()` calls cover them.
 */
export function child<E extends AnyEffect = never>(
  name: string,
): ChildEffect<E> {
  return ChildDef(name) as unknown as ChildEffect<E>;
}

/**
 * Get a snapshot of the enclosing scope: its running tasks (with what each
 * one waits on) and its child scopes. For diagnostics; give it to
 * `formatSnapshot` from `@saunos/skein/concurrency` for a text tree.
 */
export function scopeSnapshot(): ScopeSnapshotEffect {
  return SnapshotDef() as ScopeSnapshotEffect;
}

// ---------------------------------------------------------------------------
// Types of `scoped`
// ---------------------------------------------------------------------------

/**
 * The effects of all programs that `E` can start: through `spawn`, through a
 * `child` handle, and recursively through the effects of those programs.
 * `C | Spawned<C>` is a recursive conditional type; the recursion stops at
 * programs that spawn nothing.
 */
type Spawned<E> =
  E extends SpawnEffect<infer C, any>
    ? C | Spawned<C>
    : E extends ChildEffect<infer C>
      ? C | Spawned<C>
      : never;

/**
 * What a `scoped` program needs from outer handlers: every effect of the body
 * and of every spawned program / child handle, minus scope effects, plus Await.
 */
type ScopedEffects<E extends AnyEffect> =
  Exclude<E | Spawned<E>, AwaitEffect | { tag: ScopeTag }> | AwaitEffect;

// ---------------------------------------------------------------------------
// `scoped`
// ---------------------------------------------------------------------------

/** The cancel value of the Await handler when a task failure stops the body. Never leaves `scoped`. */
const INTERRUPTED: unique symbol = Symbol("interrupted");

/** Given to thunks of shielded awaits: a signal that never aborts. */
const SHIELDED: AbortSignal = new AbortController().signal;

/**
 * Make a program that runs `body` in a new `Scope` called `name`.
 *
 * The body and every program spawned in the scope (also from `child` handles)
 * inherit the handlers attached with `.handle()` / `.handleAll()` on this
 * program or any enclosing program. Effects of spawned programs bubble out
 * into the result type alongside the body's own effects.
 *
 * Each run makes its own scope. When the body ends (it returns, throws, or
 * is stopped), the scope unwinds. If a task failed, the error of the task
 * wins over the body's result. If the body also threw a different error,
 * the run throws a `SuppressedError` with the body's error as `suppressed`.
 *
 * The result is an async program: run it with `runAsync` / `runAsyncWith`.
 */
export function scoped<E extends AnyEffect, R, Args extends unknown[] = []>(
  body: (...args: Args) => Generator<E, R, unknown>,
): Program<ScopedEffects<E>, R, Args>;
export function scoped<E extends AnyEffect, R, Args extends unknown[] = []>(
  name: string,
  body: (...args: Args) => Generator<E, R, unknown>,
): Program<ScopedEffects<E>, R, Args>;
export function scoped<E extends AnyEffect, R, Args extends unknown[] = []>(
  nameOrBody: string | ((...args: Args) => Generator<E, R, unknown>),
  maybeBody?: (...args: Args) => Generator<E, R, unknown>,
): Program<ScopedEffects<E>, R, Args> {
  const body =
    typeof nameOrBody === "string"
      ? (maybeBody as (...args: Args) => Generator<E, R, unknown>)
      : nameOrBody;
  const name =
    typeof nameOrBody === "string" ? nameOrBody : body.name || ANONYMOUS;
  return new Program(function* (...args: Args) {
    // Capture all enclosing `.handle()` / `.handleAll()` handlers (innermost
    // wins), excluding `Await` and outer `skein/scope/*` handlers so nested
    // scopes do not leak each other's internal handlers.
    const captured = yield* captureHandlers();
    const env = new Map<string, BoundHandler>();
    for (const [tag, bound] of captured) {
      if (tag !== Await.tag && !tag.startsWith(SCOPE_PREFIX))
        env.set(tag, bound);
    }

    // The signal of the run. Inside an outer `scoped`, it is the signal that
    // the outer Await handler gives, so an outer interrupt reaches us too.
    const runSignal = yield* currentSignal();
    // `currentClock` reads the run context: the clock of this run.
    const scope = new Scope(name, { clock: yield* currentClock() });
    let interrupted = false;
    // Rule: a cancel of the run is a hard stop. All tasks see it at once.
    const stopOnRunAbort = onAbort(runSignal, () =>
      scope.cancel(runSignal.reason),
    );
    // One signal for the body's awaits: the run, or a task failure.
    const interruptSignal = AbortSignal.any([runSignal, scope.signal]);

    /**
     * The Await handler of the body. It is how a task failure interrupts the
     * body: each await races `interruptSignal`, and if the signal wins, the
     * handler cancels the body with INTERRUPTED. The body then unwinds, and
     * its cleanup awaits come back here and run shielded.
     *
     * Not an `async` function: when the answer is known at once (a thunk
     * that returns a plain value, or an aborted signal), it returns the
     * `Control` synchronously, so the driver can take its fast path. An
     * `async` function would always give a promise.
     */
    type AwaitControl = Control<unknown, typeof INTERRUPTED>;
    const toControl = (settled: Settled): AwaitControl => {
      if (
        settled.kind === "aborted" ||
        (settled.kind === "throw" && settled.value instanceof CancelToFrame)
      ) {
        interrupted = true;
        return cancel(INTERRUPTED);
      }
      if (settled.kind === "throw") throw settled.value;
      return resume(settled.value);
    };
    const awaitHandler = (
      start: AwaitThunk,
      outerSignal: AbortSignal,
    ): AwaitControl | Promise<AwaitControl> => {
      // Shielded cleanup: either we were interrupted by a task failure, or the
      // outer driver is unwinding us (its signal is now NEVER_ABORTED/SHIELDED
      // even though `runSignal` already aborted).
      if (interrupted || (runSignal.aborted && !outerSignal.aborted)) {
        interrupted = true;
        const value = start(SHIELDED);
        return isPromiseLike(value)
          ? Promise.resolve(value).then((v) => resume(v))
          : resume(value);
      }
      if (scope.signal.aborted) {
        interrupted = true;
        return cancel(INTERRUPTED);
      }
      const settled = settleOrAbort(start, interruptSignal);
      return settled instanceof Promise
        ? settled.then(toControl)
        : toControl(settled);
    };

    // Layer `awaitHandler` outside `bodyProg` (which holds `env`) so that
    // async handlers from outer `.handleAsync()` calls are also interrupted
    // and receive `interruptSignal` if a sibling task fails.
    const bodyProg = withHandlerEnv(
      new Program<AnyEffect | AcquireEffect, unknown>(() => body(...args))
        .handleAsync(AcquireDef, acquireHandler(scope))
        .handleAll(scopeHandlers(scope, env) as Handlers<AnyEffect>),
      env,
    );
    // `interruptibleBy`: the awaitHandler sees a task failure only at an
    // await. This makes the body also stop at its next sync effect, with
    // the same result (INTERRUPTED). `interrupted = true` makes the cleanup
    // awaits of the body shielded, as after an interrupt at an await.
    const inner = new Program<AnyEffect | AwaitEffect, unknown>(function* () {
      return yield* bodyProg;
    })
      .handleAsync(
        Await,
        // Cast: the public `AsyncHandler` type wants a promise, but the
        // driver also accepts a `Control` that is returned synchronously.
        awaitHandler as (
          start: AwaitThunk,
          signal: AbortSignal,
        ) => Promise<AwaitControl>,
      )
      .interruptibleBy(interruptSignal, () => {
        interrupted = true;
        return INTERRUPTED;
      });

    // Set if the body throws, so that a dispose error can carry it.
    let bodyFailure: { error: unknown } | undefined;
    let interruptedError: CancelledError | undefined;
    try {
      const result = yield* inner;
      // Interrupted without a task failure: only a run cancel aborts the
      // scope, and the dispose below then throws nothing.
      if (result === INTERRUPTED) {
        interruptedError = new CancelledError(scope.signal.reason);
        throw interruptedError;
      }
      return result;
    } catch (error) {
      bodyFailure = { error };
      throw error;
    } finally {
      const disposed = yield* disposeShielded(scope);
      stopOnRunAbort[Symbol.dispose]();
      if (!disposed.ok) {
        const err = disposed.error;
        if (err instanceof CancelToFrame) {
          // A spawned task triggered `cancel(value)` on an enclosing handler
          // frame. Route the cancel there (skipping intermediate catch blocks).
          yield* cancelToFrame(err.frame, err.value);
        }
        // If cleanup failed after a CancelToFrame, report the cleanup error
        // without exposing the internal CancelToFrame sentinel.
        const scopeError =
          err instanceof SuppressedError &&
          err.suppressed instanceof CancelToFrame
            ? err.error
            : err;
        const bodyError = bodyFailure?.error;
        // The interruptedError above only says "interrupted"; the task error replaces it.
        if (
          !bodyFailure ||
          bodyError === scopeError ||
          (interruptedError && bodyError === interruptedError)
        ) {
          throw scopeError;
        }
        throw new SuppressedError(
          scopeError,
          bodyError,
          `scope "${name}": the scope failed after the body failed`,
        );
      }
    }
  }) as unknown as Program<ScopedEffects<E>, R, Args>;
}

// ---------------------------------------------------------------------------
// Internals
// ---------------------------------------------------------------------------

type AnyHandlerFn = (payload: any) => any;

/**
 * Dispose `scope` and wait for the end, also if the driver stops the run
 * during the wait. Returns how the dispose ended; never throws.
 *
 * Why the second wait: the first wait is an ordinary await, so the driver
 * races it with the run signal. If the run is cancelled during the wait, the
 * driver calls `return()`, which runs the inner `finally`. The driver then
 * unwinds, so that second wait is shielded and runs to the end.
 */
function* disposeShielded(scope: Scope) {
  const disposing = scope[Symbol.asyncDispose]().then(
    () => ({ ok: true as const }),
    (error: unknown) => ({ ok: false as const, error }),
  );
  let outcome: Awaited<typeof disposing> | undefined;
  try {
    outcome = yield* promise(() => disposing, "skein/scope/dispose");
  } finally {
    if (!outcome)
      outcome = yield* promise(() => disposing, "skein/scope/dispose");
  }
  return outcome;
}

/**
 * The handlers of the scope effects for one scope. `env` is the captured
 * enclosing handlers of `scoped`; spawned programs inherit them alongside
 * scope handlers for the scope that they run in.
 */
function scopeHandlers(
  scope: Scope,
  env: HandlerEnv,
): Record<string, AnyHandlerFn> {
  return {
    [SpawnDef.tag]: ({ name, program }: SpawnRequest<AnyEffect, unknown>) => {
      // Read the options now: this handler runs inside a step of the run
      // that spawns. The task body starts later, on its own driver.
      const options = inheritedRunOptions();
      return resume(
        scope.spawn(name, (task) =>
          runTask(program, scope, env, taskRunOptions(options, task)),
        ),
      );
    },
    [UseDef.tag]: (resource: AsyncDisposable | Disposable | null | undefined) =>
      resume(scope.use(resource)),
    [DeferDef.tag]: (onDispose: () => PromiseLike<void> | void) => (
      scope.defer(onDispose),
      resume()
    ),
    [ChildDef.tag]: (name: string) =>
      resume(handleOf(scope.child(name), env, inheritedRunOptions())),
    [SnapshotDef.tag]: () => resume(scope.snapshot()),
  };
}

/** Release a resource immediately when acquisition finished after cancellation or scope close. */
async function disposeImmediately(
  resource: unknown,
  release?: (resource: unknown) => PromiseLike<void> | void,
): Promise<void> {
  if (release) {
    await release(resource);
  } else if (resource != null) {
    const asyncDispose = (resource as Partial<AsyncDisposable>)[
      Symbol.asyncDispose
    ];
    if (typeof asyncDispose === "function") {
      await asyncDispose.call(resource);
    } else {
      const syncDispose = (resource as Partial<Disposable>)[Symbol.dispose];
      if (typeof syncDispose === "function") syncDispose.call(resource);
    }
  }
}

/**
 * Async handler for `acquire` in one scope.
 *
 * Refuses to start acquisition if the scope is already closing. If the scope
 * starts closing or `signal` aborts while `make(signal)` is pending, the
 * resource is disposed immediately instead of leaking.
 */
function acquireHandler(scope: Scope) {
  return async (
    { make, release }: AcquireRequest<unknown>,
    signal: AbortSignal,
  ): Promise<Control<unknown, never>> => {
    if (scope.closing) {
      throw new Error(
        `cannot acquire a resource: scope "${scope.name}" is closing`,
      );
    }
    const resource = await make(signal);
    if (scope.closing || signal.aborted) {
      await disposeImmediately(resource, release);
      if (scope.closing) {
        throw new Error(
          `cannot acquire a resource: scope "${scope.name}" is closing`,
        );
      }
      throw new CancelledError(signal.reason);
    }
    if (release) {
      scope.adopt(resource, release);
    } else {
      scope.use(resource as AsyncDisposable | Disposable | null | undefined);
    }
    return resume(resource);
  };
}

/** The run options that a task gets from the run that spawns it. */
type InheritedRunOptions = Pick<
  RunOptions,
  "interruptAt" | "yieldEvery" | "clock"
>;

/**
 * The options of the run of one task: the inherited options, the signal of
 * the task, and a hook that keeps `task.waitingOn` up to date for
 * `Scope.snapshot`.
 */
function taskRunOptions(
  options: InheritedRunOptions,
  task: TaskHandle,
): RunOptions {
  return {
    ...options,
    signal: task.signal,
    onSuspend: (label) => {
      task.waitingOn = label;
    },
  };
}

/**
 * Get the options of the run that executes the caller, for a task that the
 * caller spawns. The options are run-wide: a task, also in a nested
 * `scoped`, uses the values of the run. Outside of a run, the defaults.
 */
function inheritedRunOptions(): InheritedRunOptions {
  const run = getCurrentRun();
  return run
    ? { interruptAt: run.interruptAt, yieldEvery: run.yieldEvery, clock: run.clock }
    : {};
}

/**
 * Run a spawned program on its own driver, with the task's signal and the
 * options of the run that spawned it.
 *
 * The program is nested inside a wrapper with scope handlers and `env`, so
 * handlers that the program attached itself with `.handle()` run first, and
 * `env` handles whatever is left. Any `cancel(value)` targeting an enclosing
 * frame outside the task is caught cleanly (unwinding the task's `finally`
 * blocks) and rethrown as `CancelToFrame` so the scope aborts and routes it
 * back to that frame.
 */
function runTask<R>(
  program: Program<AnyEffect, R, []>,
  scope: Scope,
  env: HandlerEnv,
  options: RunOptions,
): Promise<R> {
  const withScope = new Program<AnyEffect | AcquireEffect, R>(function* () {
    return yield* program;
  })
    .handleAsync(AcquireDef, acquireHandler(scope))
    .handleAll(scopeHandlers(scope, env) as Handlers<AnyEffect>);
  const root = catchExternalCancel(withHandlerEnv(withScope, env));
  return (root as unknown as Program<AwaitEffect, R | CancelToFrame>)
    .runAsyncWith(options)
    .then((result) => {
      if (result instanceof CancelToFrame) throw result;
      return result;
    });
}

/** The `ScopeHandle` for a child scope: spawn and cancel, no dispose. */
function handleOf(
  scope: Scope,
  env: HandlerEnv,
  options: InheritedRunOptions,
): ScopeHandle<AnyEffect> {
  function spawnInChild<R>(program: Program<AnyEffect, R, []>): Task<R>;
  function spawnInChild<R>(
    name: string,
    program: Program<AnyEffect, R, []>,
  ): Task<R>;
  function spawnInChild<R>(
    nameOrProgram: string | Program<AnyEffect, R, []>,
    maybeProgram?: Program<AnyEffect, R, []>,
  ): Task<R> {
    const name = typeof nameOrProgram === "string" ? nameOrProgram : ANONYMOUS;
    const program =
      typeof nameOrProgram === "string"
        ? (maybeProgram as Program<AnyEffect, R, []>)
        : nameOrProgram;
    return scope.spawn(name, (task) =>
      runTask(program, scope, env, taskRunOptions(options, task)),
    );
  }
  return {
    name: scope.name,
    signal: scope.signal,
    snapshot: () => scope.snapshot(),
    spawn: spawnInChild,
    cancel: (reason) => scope.cancel(reason),
  };
}
