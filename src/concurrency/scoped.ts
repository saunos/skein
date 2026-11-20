/**
 * Structured concurrency as effects.
 *
 * A program asks for scope operations (`spawn`, `join`, `use`, `defer`,
 * `child`) as effects, and `scoped(name, handlers, body)` interprets them
 * with a `Scope`. So the body says *what* runs concurrently, and `scoped`
 * decides *where* it runs and when it stops.
 *
 *   const pipeline = scoped("pipeline", { Log: (m) => resume(console.log(m)) }, function* () {
 *     const queue = new Channel<number>(10);
 *     const consumer = yield* spawn("consumer", consume.with(queue));
 *     yield* defer(() => consumer.settled); // 3. wait until the consumer drains the queue
 *     yield* use(queue);                    // 2. close the queue
 *     yield* spawn("producer", produce.with(queue)); // 1. stop the producer
 *     yield* awaitP((signal) => sleep(1000, signal));
 *   });
 *   await pipeline.runAsyncWith({ signal });
 *
 * The rules:
 * - When the body ends, the scope unwinds its stack in LIFO order (see `Scope`).
 * - A task that fails aborts the scope. The body stops at its next await, the
 *   scope unwinds, and the run fails with the error of the task.
 * - A cancel of the run cancels the scope at once (a hard stop). Then the
 *   scope unwinds, and the run rejects with `CancelledError`.
 * - A task that ends with `CancelledError` is not a failure of the scope.
 *
 * The limit: a spawned program runs on its own `runAsyncWith`, so it cannot
 * get to handlers that the parent attached with `.handle()`. It gets only the
 * handler table of `scoped`. The types make a spawned program with an effect
 * that the table does not handle a compile error.
 */

import {
  Await,
  CancelledError,
  Program,
  awaitP,
  cancel,
  currentSignal,
  effect,
  resume,
  settleOrAbort,
  type AnyEffect,
  type AwaitEffect,
  type AwaitThunk,
  type CancelOfHandler,
  type Effect,
  type Handlers,
} from "../effect.ts";
import { Scope, onAbort, type Task } from "./scope.ts";

// ---------------------------------------------------------------------------
// The effects
// ---------------------------------------------------------------------------

/** All scope effects have a tag with this prefix. */
type ScopeTag = `eff/scope/${string}`;

/** The payload of `spawn`. It keeps `E`, so that `scoped` can check the effects of the program. */
export interface SpawnRequest<E extends AnyEffect, R> {
  readonly name: string;
  readonly program: Program<E, R, []>;
}

/** Start a program as a task of the scope. `E` is the effects of that program. */
export type SpawnEffect<E extends AnyEffect = AnyEffect, R = unknown> = Effect<"eff/scope/spawn", SpawnRequest<E, R>, Task<R>>;
/** Put a resource on the stack of the scope. */
export type UseEffect<T = unknown> = Effect<"eff/scope/use", T, T>;
/** Put a cleanup step on the stack of the scope. */
export type DeferEffect = Effect<"eff/scope/defer", () => PromiseLike<void> | void, void>;
/** Make a nested scope for code that is not an effect. `E` is the effects of the programs that it spawns. */
export type ChildEffect<E extends AnyEffect = AnyEffect> = Effect<"eff/scope/child", string, ScopeHandle<E>>;

/** Any scope effect. */
export type ScopeEffect = SpawnEffect<any, any> | UseEffect<any> | DeferEffect | ChildEffect<any>;

/**
 * A nested scope, for code that is not an effect (a request handler, a
 * timer callback). It can spawn programs and cancel, but it cannot dispose:
 * the parent scope disposes it. After that, `spawn` throws.
 */
export interface ScopeHandle<E extends AnyEffect> {
  readonly name: string;
  readonly signal: AbortSignal;
  /** Start `program` as a task of this scope. It uses the handler table of the `scoped` that made the handle. */
  spawn<R>(name: string, program: Program<E | AwaitEffect | ScopeEffect, R, []>): Task<R>;
  cancel(reason?: unknown): void;
}

// Each helper is generic per call (as `awaitP` is), so each effect resumes
// with its own type. The `effect(...)` defs below are the untyped makers.
const SpawnDef = effect("eff/scope/spawn")<SpawnRequest<AnyEffect, unknown>, Task<unknown>>();
const UseDef = effect("eff/scope/use")<unknown, unknown>();
const DeferDef = effect("eff/scope/defer")<() => PromiseLike<void> | void, void>();
const ChildDef = effect("eff/scope/child")<string, ScopeHandle<AnyEffect>>();

/**
 * Start `program` as a task of the enclosing scope, and get its `Task`.
 * The program runs concurrently with the body, with the handler table of the scope.
 * Throws at the `yield*` if the scope is closing or cancelled.
 */
export function spawn<E extends AnyEffect, R>(name: string, program: Program<E, R, []>): SpawnEffect<E, R> {
  return SpawnDef({ name, program } as SpawnRequest<AnyEffect, unknown>) as unknown as SpawnEffect<E, R>;
}

/** Wait for a task, and get its result. Rejects as the task does. */
export function join<R>(task: Task<R>): AwaitEffect<R> {
  return awaitP(() => task.result);
}

/** Put `resource` on the stack of the scope, and get it back. The scope disposes it when it unwinds. */
export function use<T extends AsyncDisposable | Disposable | null | undefined>(resource: T): UseEffect<T> {
  return UseDef(resource) as UseEffect<T>;
}

/** Put a cleanup step on the stack of the scope. The unwind awaits it if it returns a promise. */
export function defer(onDispose: () => PromiseLike<void> | void): DeferEffect {
  return DeferDef(onDispose) as DeferEffect;
}

/**
 * Make a nested scope, and get a handle to it for code that is not an
 * effect. `E` is the effects of the programs that the handle spawns. The
 * handler table of `scoped` must handle them.
 */
export function child<E extends AnyEffect = never>(name: string): ChildEffect<E> {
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
  E extends SpawnEffect<infer C, any> ? C | Spawned<C> : E extends ChildEffect<infer C> ? C | Spawned<C> : never;

/** The effects that the handler table may handle: everything except Await and the scope effects. */
type TableEffects<E extends AnyEffect> = Exclude<E | Spawned<E>, AwaitEffect | { tag: ScopeTag }>;

/** Effects of spawned programs that nothing handles: Await, the scope effects and the table are excluded. */
type Uncovered<E, H> = Exclude<Spawned<E>, AwaitEffect | { tag: ScopeTag } | { tag: keyof H }>;

/**
 * The rest parameters of `scoped`: none if the table covers every spawned
 * program. Else one more required parameter, so the call fails to compile
 * ("Expected 4 arguments, but got 3", with the note "Arguments for the rest
 * parameter 'missing_handlers_for_spawned_effects' were not provided"). The
 * type of that parameter names the missing tags.
 *
 * Why not a constraint on `handlers` (`H & Check<H>`): `H` is inferred from
 * that argument, so a check on the same argument breaks the inference.
 */
type CheckCovered<E, H> = [Uncovered<E, H>] extends [never]
  ? []
  : [tags: Uncovered<E, H>["tag"]];

/** What a `scoped` program still needs: the body's effects that the table does not handle, plus Await. */
type ScopedEffects<E extends AnyEffect, H> = Exclude<E, AwaitEffect | { tag: ScopeTag } | { tag: keyof H }> | AwaitEffect;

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
 * `handlers` is one handler table, for the body and for every program that
 * is spawned in the scope (also from `child` handles). The body's own
 * effects that the table does not handle stay in the result type, for outer
 * handlers. A spawned program cannot reach outer handlers, so each effect
 * that it performs must be in the table; else the call does not compile.
 *
 * Each run makes its own scope. When the body ends (it returns, throws, or
 * is stopped), the scope unwinds. If a task failed, the error of the task
 * wins over the body's result. If the body also threw a different error,
 * the run throws a `SuppressedError` with the body's error as `suppressed`.
 *
 * The result is an async program: run it with `runAsync` / `runAsyncWith`.
 */
export function scoped<E extends AnyEffect, R, H extends Handlers<TableEffects<E>>>(
  name: string,
  handlers: H,
  body: () => Generator<E, R, unknown>,
  ...missing_handlers_for_spawned_effects: CheckCovered<E, H>
): Program<ScopedEffects<E, H>, R | CancelOfHandler<H[keyof H]>, []> {
  const table = handlers as Record<string, AnyHandlerFn>;
  return new Program(function* () {
    // The signal of the run. Inside an outer `scoped`, it is the signal that
    // the outer Await handler gives, so an outer interrupt reaches us too.
    const runSignal = yield* currentSignal();
    const scope = new Scope(name);
    // Rule: a cancel of the run is a hard stop. All tasks see it at once.
    const stopOnRunAbort = onAbort(runSignal, () => scope.cancel(runSignal.reason));
    // One signal for the body's awaits: the run, or a task failure.
    const interruptSignal = AbortSignal.any([runSignal, scope.signal]);
    let interrupted = false;

    /**
     * The Await handler of the body. It is how a task failure interrupts the
     * body: each await races `interruptSignal`, and if the signal wins, the
     * handler cancels the body with INTERRUPTED. The body then unwinds, and
     * its cleanup awaits come back here.
     *
     * Those cleanup awaits are shielded (no race, a signal that never
     * aborts), else each of them would be interrupted again. The handler
     * knows that the body unwinds in two cases: it interrupted the body
     * itself, or the run signal aborted (then the driver unwinds the run).
     * In the second case, an await that the body starts after the abort
     * but before the driver stops it is not cancelled. The driver abandons it.
     */
    const awaitHandler = async (start: AwaitThunk) => {
      if (interrupted || runSignal.aborted) return resume(await start(SHIELDED));
      const settled = await settleOrAbort(start, interruptSignal);
      if (settled.kind === "aborted") {
        interrupted = true;
        return cancel(INTERRUPTED);
      }
      if (settled.kind === "throw") throw settled.value;
      return resume(settled.value);
    };

    const inner = new Program<AnyEffect, unknown>(body).handleAll({
      ...table,
      ...scopeHandlers(scope, table),
      [Await.tag]: awaitHandler,
    } as Handlers<AnyEffect>);

    // Set if the body throws, so that a dispose error can carry it.
    let bodyFailure: { error: unknown } | undefined;
    try {
      const result = yield* inner;
      // Interrupted without a task failure: only a run cancel aborts the
      // scope, and the dispose below then throws nothing.
      if (result === INTERRUPTED) throw new CancelledError(scope.signal.reason);
      return result;
    } catch (error) {
      bodyFailure = { error };
      throw error;
    } finally {
      const disposed = yield* disposeShielded(scope);
      stopOnRunAbort[Symbol.dispose]();
      if (!disposed.ok) {
        const bodyError = bodyFailure?.error;
        // The CancelledError above only says "interrupted"; the task error replaces it.
        if (!bodyFailure || bodyError === disposed.error || bodyError instanceof CancelledError) throw disposed.error;
        throw new SuppressedError(disposed.error, bodyError, `scope "${name}": the scope failed after the body failed`);
      }
    }
  }) as unknown as Program<ScopedEffects<E, H>, R | CancelOfHandler<H[keyof H]>, []>;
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
    outcome = yield* awaitP(() => disposing);
  } finally {
    if (!outcome) outcome = yield* awaitP(() => disposing);
  }
  return outcome;
}

/**
 * The handlers of the scope effects for one scope. `table` is the handler
 * table of `scoped`; spawned programs get it, plus scope handlers for the
 * scope that they run in.
 */
function scopeHandlers(scope: Scope, table: Record<string, AnyHandlerFn>): Record<string, AnyHandlerFn> {
  return {
    [SpawnDef.tag]: ({ name, program }: SpawnRequest<AnyEffect, unknown>) =>
      resume(scope.spawn(name, (task) => runTask(program, scope, table, task.signal))),
    [UseDef.tag]: (resource: AsyncDisposable | Disposable | null | undefined) => resume(scope.use(resource)),
    [DeferDef.tag]: (onDispose: () => PromiseLike<void> | void) => (scope.defer(onDispose), resume()),
    [ChildDef.tag]: (name: string) => resume(handleOf(scope.child(name), table)),
  };
}

/**
 * Run a spawned program on its own driver, with the task's signal.
 *
 * The program is nested in a wrapper (`yield* program`), and the wrapper
 * gets the table. So handlers that the program attached itself with
 * `.handle()` handle first, and the table gets only what is left.
 * (`program.handleAll(table)` would replace those handlers.)
 */
function runTask<R>(
  program: Program<AnyEffect, R, []>,
  scope: Scope,
  table: Record<string, AnyHandlerFn>,
  signal: AbortSignal,
): Promise<R> {
  const wrapper = new Program<AnyEffect, R>(function* () {
    return yield* program;
  }).handleAll({ ...table, ...scopeHandlers(scope, table) } as Handlers<AnyEffect>);
  return (wrapper as unknown as Program<AwaitEffect, R>).runAsyncWith({ signal });
}

/** The `ScopeHandle` for a child scope: spawn and cancel, no dispose. */
function handleOf(scope: Scope, table: Record<string, AnyHandlerFn>): ScopeHandle<AnyEffect> {
  return {
    name: scope.name,
    signal: scope.signal,
    spawn: (name, program) => scope.spawn(name, (task) => runTask(program, scope, table, task.signal)),
    cancel: (reason) => scope.cancel(reason),
  };
}
