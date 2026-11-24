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
  currentSignal,
  effect,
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
} from "./effect.ts";
import {
  CancelledError,
  Scope,
  onAbort,
  type Task,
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

/** Scope effects whose nested spawns and child handles are bounded to effects in `E` (plus Await and scope effects). */
export type ScopeEffectOf<E extends AnyEffect = never> =
  | SpawnEffect<E | AwaitEffect | ScopeEffectOf<E>, any>
  | UseEffect<any>
  | DeferEffect
  | ChildEffect<E>;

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
}

// Each helper is generic per call (as `promise` is), so each effect resumes
// with its own type. The `effect(...)` defs below are the untyped makers.
const SpawnDef = effect("skein/scope/spawn")<
  SpawnRequest<AnyEffect, unknown>,
  Task<unknown>
>();
const UseDef = effect("skein/scope/use")<unknown, unknown>();
const DeferDef = effect("skein/scope/defer")<
  () => PromiseLike<void> | void,
  void
>();
const ChildDef = effect("skein/scope/child")<string, ScopeHandle<AnyEffect>>();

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
  return promise(() => task.result);
}

/** Put `resource` on the stack of the scope, and get it back. The scope disposes it when it unwinds. */
export function use<T extends AsyncDisposable | Disposable | null | undefined>(
  resource: T,
): UseEffect<T> {
  return UseDef(resource) as UseEffect<T>;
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
    const scope = new Scope(name);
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
     */
    const awaitHandler = async (
      start: AwaitThunk,
      outerSignal: AbortSignal,
    ): Promise<Control<unknown, typeof INTERRUPTED>> => {
      // Shielded cleanup: either we were interrupted by a task failure, or the
      // outer driver is unwinding us (its signal is now NEVER_ABORTED/SHIELDED
      // even though `runSignal` already aborted).
      if (interrupted || (runSignal.aborted && !outerSignal.aborted)) {
        interrupted = true;
        return resume(await start(SHIELDED));
      }
      if (scope.signal.aborted) {
        interrupted = true;
        return cancel(INTERRUPTED);
      }
      const settled = await settleOrAbort(start, interruptSignal);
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

    // Layer `awaitHandler` outside `bodyProg` (which holds `env`) so that
    // async handlers from outer `.handleAsync()` calls are also interrupted
    // and receive `interruptSignal` if a sibling task fails.
    const bodyProg = withHandlerEnv(
      new Program<AnyEffect, unknown>(() => body(...args)).handleAll(
        scopeHandlers(scope, env) as Handlers<AnyEffect>,
      ),
      env,
    );
    const inner = new Program<AnyEffect | AwaitEffect, unknown>(function* () {
      return yield* bodyProg;
    }).handleAsync(Await, awaitHandler);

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
    outcome = yield* promise(() => disposing);
  } finally {
    if (!outcome) outcome = yield* promise(() => disposing);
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
    [SpawnDef.tag]: ({ name, program }: SpawnRequest<AnyEffect, unknown>) =>
      resume(
        scope.spawn(name, (task) => runTask(program, scope, env, task.signal)),
      ),
    [UseDef.tag]: (resource: AsyncDisposable | Disposable | null | undefined) =>
      resume(scope.use(resource)),
    [DeferDef.tag]: (onDispose: () => PromiseLike<void> | void) => (
      scope.defer(onDispose),
      resume()
    ),
    [ChildDef.tag]: (name: string) => resume(handleOf(scope.child(name), env)),
  };
}

/**
 * Run a spawned program on its own driver, with the task's signal.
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
  signal: AbortSignal,
): Promise<R> {
  const withScope = new Program<AnyEffect, R>(function* () {
    return yield* program;
  }).handleAll(scopeHandlers(scope, env) as Handlers<AnyEffect>);
  const root = catchExternalCancel(withHandlerEnv(withScope, env));
  return (root as unknown as Program<AwaitEffect, R | CancelToFrame>)
    .runAsyncWith({ signal })
    .then((result) => {
      if (result instanceof CancelToFrame) throw result;
      return result;
    });
}

/** The `ScopeHandle` for a child scope: spawn and cancel, no dispose. */
function handleOf(scope: Scope, env: HandlerEnv): ScopeHandle<AnyEffect> {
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
      runTask(program, scope, env, task.signal),
    );
  }
  return {
    name: scope.name,
    signal: scope.signal,
    spawn: spawnInChild,
    cancel: (reason) => scope.cancel(reason),
  };
}
