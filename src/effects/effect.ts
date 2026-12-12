/**
 * A tiny algebraic-effects library built on generators, modelled on corophage
 * (https://corophage.rs/).
 *
 * The idea in one paragraph: a *program* is a generator function. Whenever it
 * needs something from the outside world it `yield*`s an *effect* value
 * (a request, e.g. "read file X"). Execution suspends at that point — the
 * generator is a one-shot delimited continuation. A *handler* chosen by the
 * caller interprets the request and either *resumes* the program with a value
 * or *cancels* it with a final result. The program never knows which handler
 * runs; it only knows the effect's signature. That is what makes effects
 * "algebraic": the operations are declared separately from their meaning.
 *
 * Typing trick: TypeScript infers a generator function's yield type as the
 * union of everything it yields, so the set of effects a program may perform
 * falls out of type inference for free. `Program<E, R>` then tracks which
 * effects are still unhandled; `.run()` only type-checks once `E` is `never`.
 */

import { type Clock, systemClock } from "../concurrency/clock.ts";
import { CancelledError } from "../concurrency/scope.ts";

/** Phantom brand carrying an effect's resume type; never set at runtime. */
declare const ResumeType: unique symbol;

/**
 * One performed effect: a tagged payload plus (at the type level) the type of
 * value the handler must resume with.
 *
 * It is iterable so that `yield* effect` works: the iterator yields the effect
 * itself, and whatever the driver passes to `next()` becomes the value of the
 * `yield*` expression. That is how `const n = yield* Ask("age")` gets `n`.
 */
export interface Effect<
  Tag extends string = string,
  Payload = unknown,
  Resume = unknown,
> {
  readonly tag: Tag;
  readonly payload: Payload;
  readonly [ResumeType]?: Resume;
  [Symbol.iterator](): Generator<Effect<Tag, Payload, Resume>, Resume, unknown>;
}

export type AnyEffect = Effect<string, any, any>;

export type PayloadOf<E> =
  E extends Effect<string, infer P, unknown> ? P : never;
export type ResumeOf<E> =
  E extends Effect<string, unknown, infer R> ? R : never;

/** The constructor returned by `effect(...)`. Call it to perform the effect. */
export interface EffectDef<Tag extends string, Payload, Resume> {
  (
    ...args: [Payload] extends [void] ? [] : [payload: Payload]
  ): Effect<Tag, Payload, Resume>;
  readonly tag: Tag;
}

/**
 * Declare an effect.
 *
 * Curried so the tag literal is inferred while payload/resume are given
 * explicitly — TypeScript cannot mix inferred and explicit type arguments in
 * a single call (no partial type-argument inference).
 *
 * @example
 *   const Ask = effect("Ask")<string, number>(); // payload string, resumes number
 *   const n = yield* Ask("how old are you?");
 */
export function effect<const Tag extends string>(tag: Tag) {
  return <Payload = void, Resume = void>(): EffectDef<Tag, Payload, Resume> => {
    const make = (payload?: Payload): Effect<Tag, Payload, Resume> => ({
      tag,
      payload: payload as Payload,
      *[Symbol.iterator]() {
        return (yield this) as Resume;
      },
    });
    return Object.assign(make, { tag }) as EffectDef<Tag, Payload, Resume>;
  };
}

// ---------------------------------------------------------------------------
// Control: what a handler tells the driver to do next.
// ---------------------------------------------------------------------------

export type Resume<T> = { readonly kind: "resume"; readonly value: T };
export type Cancel<C> = { readonly kind: "cancel"; readonly value: C };
export type Control<T, C = never> = Resume<T> | Cancel<C>;

/** Continue the suspended program, making `value` the result of its `yield*`. */
export function resume(): Resume<void>;
export function resume<T>(value: T): Resume<T>;
export function resume<T>(value?: T): Resume<T | undefined> {
  return { kind: "resume", value };
}

/** Abort the program; `run()` returns `value` instead of the program's result. */
export function cancel<C>(value: C): Cancel<C> {
  return { kind: "cancel", value };
}

type CancelOf<Ctl> = Ctl extends Cancel<infer C> ? C : never;

// ---------------------------------------------------------------------------
// Await: promises as an effect.
// ---------------------------------------------------------------------------

/**
 * "Wait for this promise." Programs stay synchronous generators; waiting is
 * just another effect, interpreted by `runAsync()` (which really awaits) or by
 * any user handler (e.g. a test that resumes with canned data).
 *
 * The payload is a thunk (a zero-argument function that starts the work), not
 * a promise: a promise is already running when created, so a handler could
 * only replace its result, never prevent the I/O. With a thunk, the work
 * starts only if the interpreter calls it — `runAsync()` does, a mock doesn't.
 *
 * The thunk gets the `AbortSignal` of the run (see `runAsyncWith`), so the
 * work can stop when the run is cancelled: `promise((signal) => fetch(url, { signal }))`.
 * While the program unwinds after a cancel, the signal never aborts, so
 * cleanup work runs to the end. A thunk with no parameter is also accepted.
 *
 * The thunk can also return a plain value (not a promise), when the answer
 * is already there. Then the driver resumes the program at once, with no
 * microtask: `promise((s) => sem.tryAcquire() ?? sem.acquire(s))`.
 *
 * The tag is namespaced so it cannot collide with a user-declared effect.
 */
export type AwaitEffect<T = unknown> = Effect<"skein/Await", AwaitThunk<T>, T>;

/**
 * The payload of `Await`: starts the work, given the signal of the run.
 * Returns a promise, or the value itself if it is already there (the
 * synchronous fast path).
 */
export type AwaitThunk<T = unknown> = (
  signal: AbortSignal,
) => T | PromiseLike<T>;

const AwaitDef = effect("skein/Await")<AwaitThunk, unknown>();

/**
 * Effect definition for `Await`, so it can be handled like any other:
 * `.handle(Await, ...)`. That catches *every* await in the program; to
 * intercept one specific operation, declare a named effect for it instead.
 */
export const Await: { readonly tag: "skein/Await" } = AwaitDef;

/**
 * Perform an Await: `const res = yield* promise(() => fetch(url))`.
 *
 * Generic per call (unlike `effect(...)` defs) so each await resumes with its
 * own promise's type.
 *
 * `label` names what the await waits on, for diagnostics: the driver gives
 * it to `RunOptions.onSuspend`, and a task in `scoped` shows it in the scope
 * snapshot (`waitingOn`). Without a label, it is `skein/Await`.
 */
export function promise<T>(start: AwaitThunk<T>, label?: string): AwaitEffect<T> {
  const eff = AwaitDef(start) as AwaitEffect<T>;
  // The label is a runtime-only property, not part of the `AwaitEffect`
  // type, so that the type stays the same for every Await.
  if (label !== undefined) (eff as Labeled).label = label;
  return eff;
}

/** An Await effect object that `promise` gave a label. */
interface Labeled {
  label?: string;
}

/**
 * The diagnostic label of an effect that leads to a wait: the label of an
 * Await (or `skein/Await`), or the tag of any other effect (an effect with
 * an async handler waits on that handler).
 */
function labelOf(eff: AnyEffect): string {
  return eff.tag === Await.tag
    ? ((eff as Labeled).label ?? Await.tag)
    : eff.tag;
}

/**
 * Get the `AbortSignal` of the current run, for code that is not an effect
 * (a `fetch`, a `Channel.take`, a `Scope`). Under `runAsync()` with no
 * options, and while the program unwinds, the signal never aborts.
 */
export function currentSignal(): AwaitEffect<AbortSignal> {
  return promise((signal) => signal);
}

/**
 * Get the clock of the current run (`RunOptions.clock`), or `systemClock`
 * outside of a run. Use it with `yield*`: `const clock = yield* currentClock()`.
 *
 * It is a generator function, not an effect: it reads the run context
 * while the program steps, so it needs no handler and costs no await. It
 * yields nothing.
 */
export function* currentClock(): Generator<never, Clock, unknown> {
  return currentRun?.clock ?? systemClock;
}

/**
 * Wait `ms` on the clock of the current run: `yield* delay(1000)`. With a
 * `TestClock` in `RunOptions.clock`, the wait ends when the test moves the
 * clock. An abort of the run stops the wait as any other await does.
 *
 * A generator function: it reads the clock when the program gets to it,
 * so a task in `scoped` uses the clock of its own run.
 */
export function* delay(ms: number): Generator<AwaitEffect<boolean>, void, unknown> {
  const clock = currentRun?.clock ?? systemClock;
  yield* promise((signal) => clock.sleep(ms, signal), `skein/delay(${ms})`);
}

/**
 * A signal that never aborts. Thunks get it under `runAsync()` with no
 * signal, and while a program unwinds (shielded cleanup).
 */
const NEVER_ABORTED: AbortSignal = new AbortController().signal;

/** How one await ended. `aborted` means the signal won the race. */
export type Settled =
  | { readonly kind: "next"; readonly value: unknown }
  | { readonly kind: "throw"; readonly value: unknown }
  | { readonly kind: "aborted" };

/**
 * Start `start(signal)` and wait for it or for `signal` to abort, whichever
 * comes first. Never rejects.
 *
 * Returns the result synchronously when it is known at once (the fast
 * path): the signal has already aborted, the thunk throws synchronously,
 * the thunk aborts the signal while it runs, or the thunk returns a value
 * that is not a promise. Otherwise returns a promise of the result.
 *
 * If the signal has already aborted, the work does not start. If the signal
 * wins, the work is abandoned. A later rejection of it is already handled
 * here (the `then` below), so it never becomes an unhandled rejection.
 * A thunk that throws synchronously counts as a rejection.
 * If the thunk aborts the signal while it runs, the signal wins.
 */
export function settleOrAbort(
  start: AwaitThunk,
  signal: AbortSignal,
): Settled | Promise<Settled> {
  if (signal.aborted) return { kind: "aborted" };

  let result: unknown;
  try {
    result = start(signal);
  } catch (value) {
    return { kind: "throw", value };
  }
  const isPromise = isPromiseLike(result);
  // A promise from here on is the work. Its rejection is always handled
  // (the second callback), also if the work is abandoned below.
  const work: Promise<Settled> | undefined = isPromise
    ? Promise.resolve(result).then(
        (value) => ({ kind: "next", value }),
        (value) => ({ kind: "throw", value }),
      )
    : undefined;

  // `start` is user code, and it can abort the signal synchronously
  // (directly, or through code that it calls). The `abort` event fires only
  // once, and no listener existed while `start` ran, so check the flag now.
  // No other code runs between this check and `addEventListener` below,
  // so an abort cannot be lost. (Checking after the call is cheaper than a
  // listener around the call: the fast path then needs no listener at all.)
  if (signal.aborted) return { kind: "aborted" };
  if (!work) return { kind: "next", value: result };

  // A signal that cannot abort needs no listener and no race.
  if (signal === NEVER_ABORTED) return work;
  const { promise: aborted, resolve } = Promise.withResolvers<Settled>();
  const onAbort = () => resolve({ kind: "aborted" });
  signal.addEventListener("abort", onAbort, { once: true });
  // Remove the listener when the race ends, so a long-lived signal does
  // not collect one listener for each await.
  return Promise.race([work, aborted]).finally(() =>
    signal.removeEventListener("abort", onAbort),
  );
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/** A synchronous handler for effect E. */
export type Handler<E, C = unknown> = (
  payload: PayloadOf<E>,
) => Control<ResumeOf<E>, C>;

/**
 * An async handler for effect E. Requires `runAsync()` / `runAsyncWith()`.
 *
 * Receives the `AbortSignal` of the current run (or a never-aborting signal
 * while unwinding) so in-flight work can stop when the run or enclosing scope
 * is cancelled. Not invoked at all if the signal has already aborted.
 */
export type AsyncHandler<E, C = unknown> = (
  payload: PayloadOf<E>,
  signal: AbortSignal,
) => PromiseLike<Control<ResumeOf<E>, C>>;

/** Handler table keyed by tag, for handling several synchronous effects in one call. */
export type Handlers<E extends AnyEffect> = {
  [Tag in E["tag"]]?: Handler<Extract<E, { tag: Tag }>>;
};

/** Handler table keyed by tag, for handling several async effects in one call. */
export type AsyncHandlers<E extends AnyEffect> = {
  [Tag in E["tag"]]?: AsyncHandler<Extract<E, { tag: Tag }>>;
};

/** Tags in `H` whose handler is definitely present (not optional / `undefined`). */
type HandledTags<H> = {
  [K in keyof H]-?: undefined extends H[K] ? never : K;
}[keyof H];

/** What a handler may cancel with, read off its (possibly async) return type. */
export type CancelOfHandler<H> = H extends (...args: never[]) => infer Ret
  ? CancelOf<Awaited<Ret>>
  : never;

// ---------------------------------------------------------------------------
// Internal handler-environment protocol (used by `scoped` to share `.handle()`
// / `.handleAsync()` handlers with concurrent tasks and route `cancel()` back
// to the owning frame)
// ---------------------------------------------------------------------------

const CAPTURE_HANDLERS_TAG = "skein/CaptureHandlers";
const CANCEL_FRAME_TAG = "skein/CancelFrame";
/**
 * Internal effect that `perform` yields when the interrupt signal of the
 * current slot has aborted. Its payload is that slot. The frame that owns
 * the slot stops its program. A slot that no frame owns is the slot of the
 * run itself, and the driver stops the run. User handlers never see it.
 */
const INTERRUPT_TAG = "skein/Interrupt";

/**
 * The interrupt signal that `perform` checks at each effect, and who owns
 * it. Matching is by object identity, so each run and each frame makes its
 * own slot object.
 */
interface InterruptSlot {
  readonly signal: AbortSignal;
}

/**
 * A frame that can be interrupted by its own signal (see
 * `Program.interruptibleBy`). `onInterrupt` gives the value that the frame
 * cancels its program with.
 */
interface InterruptSource {
  readonly signal: AbortSignal;
  readonly onInterrupt: () => unknown;
}

interface CancelFramePayload {
  readonly frame: symbol;
  readonly value: unknown;
}

type AnySyncHandler = (payload: unknown) => Control<unknown, unknown>;
type AnyAsyncHandler = (
  payload: unknown,
  signal: AbortSignal,
) => PromiseLike<Control<unknown, unknown>>;

/** Stored handler entry, distinguishing sync handlers from lazy async handlers. */
export type HandlerEntry =
  | { readonly async: false; readonly fn: AnySyncHandler }
  | { readonly async: true; readonly fn: AnyAsyncHandler };

type HandlerTable = Record<
  string,
  AnySyncHandler | AnyAsyncHandler | undefined
>;

/** One layer of handlers on a Program: either a static map or a per-run factory. */
type HandlerLayer =
  | { readonly kind: "static"; readonly entries: ReadonlyMap<string, HandlerEntry> }
  | { readonly kind: "factory"; readonly async: boolean; readonly make: () => HandlerTable };

const EMPTY_HANDLERS: ReadonlyMap<string, HandlerEntry> = new Map();

/** A handler captured from an enclosing `Program` frame, paired with that run's frame token. */
export interface BoundHandler {
  readonly entry: HandlerEntry;
  readonly frame: symbol;
}

/** Enclosing handlers keyed by effect tag (innermost wins). */
export type HandlerEnv = ReadonlyMap<string, BoundHandler>;

/**
 * Box carrying a cross-task `cancel(value)` targeting an enclosing handler
 * frame. Used internally between spawned tasks and `scoped`.
 */
export class CancelToFrame {
  constructor(
    readonly frame: symbol,
    readonly value: unknown,
  ) {}
}

/**
 * Collect all handlers attached to enclosing `Program` frames (innermost wins).
 * Handled internally by `Program.perform` and `run` / `runAsyncWith`.
 */
export function* captureHandlers(): Generator<never, HandlerEnv, unknown> {
  const env = new Map<string, BoundHandler>();
  return (yield {
    tag: CAPTURE_HANDLERS_TAG,
    payload: env,
  } as never) as HandlerEnv;
}

/**
 * Route a `cancel(value)` up to the enclosing `Program` frame identified by
 * `frame`, skipping intermediate `catch` blocks and running `finally` blocks.
 */
export function* cancelToFrame(
  frame: symbol,
  value: unknown,
): Generator<never, never, unknown> {
  yield {
    tag: CANCEL_FRAME_TAG,
    payload: { frame, value } satisfies CancelFramePayload,
  } as never;
  throw new Error("unreachable: cancelToFrame was resumed");
}

/**
 * True if `value` is a promise or another "thenable" (an object with a
 * `then` method). Await treats every thenable as a promise.
 *
 * @internal Not exported from the package entry point.
 */
export function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (
    value instanceof Promise ||
    (typeof value === "object" &&
      value !== null &&
      "then" in value &&
      typeof (value as PromiseLike<unknown>).then === "function")
  );
}

// ---------------------------------------------------------------------------
// Program: a generator plus the handlers attached to it so far.
// ---------------------------------------------------------------------------

type ProgramFn<E extends AnyEffect, R, Args extends unknown[]> = (
  ...args: Args
) => Generator<E, R, unknown>;
// `any[]` params: the erased body must accept every concrete `ProgramFn<E, R, Args>`.
type AnyBody = (...args: any[]) => Generator<AnyEffect, unknown, unknown>;

/**
 * The type `[Symbol.iterator]()` returns: a real iterator only when the
 * program needs no (more) arguments. Otherwise a non-iterator type, which
 * makes `yield* programNeedingArgs` a compile error ("must have a
 * '[Symbol.iterator]()' method that returns an iterator") — call `.with()`.
 * `[] extends Args` (not the reverse) so all-optional parameters still pass.
 */
type IteratorOf<E, R, Args extends unknown[]> = [] extends Args
  ? Generator<E, R, unknown>
  : { readonly "call .with(...args) before yield*": Args };

/**
 * A program that may perform effects `E`, finishes with `R`, and takes
 * parameters `Args`.
 *
 * Immutable: every `.handle()` / `.handleAsync()` returns a new Program with
 * one fewer effect in `E` (a "typestate" builder), so partially handled
 * programs can be passed around and finished elsewhere. Arguments are supplied
 * last — at `run()`, or via `.with()` — so handlers are attached once and
 * reused across calls.
 *
 * A Program without pending arguments is iterable, so `yield* subProgram`
 * inside another program runs it with its own handlers and forwards any
 * unhandled effects outward — that is how handlers compose across scopes.
 */
export class Program<E extends AnyEffect, R, Args extends unknown[] = []> {
  constructor(
    private readonly body: AnyBody,
    private readonly layers: readonly HandlerLayer[] = [],
    /** Arguments bound by `.with()`; `undefined` until then. */
    private readonly boundArgs?: readonly unknown[],
    /** Captured outer handlers used as fallbacks underneath this program's handlers. */
    private readonly inherited?: HandlerEnv,
    /** Set by `interruptibleBy`: a signal that stops this frame's program at any effect. */
    private readonly interruptSource?: InterruptSource,
  ) {}

  /**
   * Make this frame stop its program at the next effect when `signal`
   * aborts, and cancel it with the value that `onInterrupt` gives. The
   * program unwinds as for a handler `cancel`: `finally` blocks run, and
   * `catch` blocks do not.
   *
   * The check is active only while this frame runs its program forward
   * (the main loop of `iterate`), not while the program unwinds, so
   * cleanup is never stopped by this signal. It has no effect when the
   * run uses `interruptAt: "await"`.
   *
   * `scoped` uses this so that a task failure stops a body that only does
   * sync effects.
   *
   * @internal Not part of the public API.
   */
  interruptibleBy(
    signal: AbortSignal,
    onInterrupt: () => unknown,
  ): Program<E, R, Args> {
    return new Program(this.body, this.layers, this.boundArgs, this.inherited, {
      signal,
      onInterrupt,
    });
  }

  /** Append static entries, merging into the top layer when it is also static. */
  private withStaticEntries(
    add: (map: Map<string, HandlerEntry>) => void,
  ): readonly HandlerLayer[] {
    const last = this.layers[this.layers.length - 1];
    if (last?.kind === "static") {
      const merged = new Map(last.entries);
      add(merged);
      return [...this.layers.slice(0, -1), { kind: "static", entries: merged }];
    }
    const entries = new Map<string, HandlerEntry>();
    add(entries);
    return [...this.layers, { kind: "static", entries }];
  }

  /** Materialize this program's handlers for a single run, invoking any factories. */
  private resolveHandlers(): ReadonlyMap<string, HandlerEntry> {
    if (this.layers.length === 0) return EMPTY_HANDLERS;
    if (this.layers.length === 1 && this.layers[0]!.kind === "static") {
      return this.layers[0]!.entries;
    }
    const resolved = new Map<string, HandlerEntry>();
    for (const layer of this.layers) {
      if (layer.kind === "static") {
        for (const [tag, entry] of layer.entries) resolved.set(tag, entry);
      } else {
        const table = layer.make();
        for (const [tag, fn] of Object.entries(table)) {
          if (fn) {
            resolved.set(
              tag,
              layer.async
                ? { async: true, fn: fn as AnyAsyncHandler }
                : { async: false, fn: fn as AnySyncHandler },
            );
          }
        }
      }
    }
    return resolved;
  }

  /** Attach a synchronous handler for one effect, removing it from the unhandled set. */
  handle<Tag extends E["tag"], H extends Handler<Extract<E, { tag: Tag }>>>(
    def: { readonly tag: Tag },
    handler: H,
  ): Program<Exclude<E, { tag: Tag }>, R | CancelOfHandler<H>, Args> {
    const layers = this.withStaticEntries((m) =>
      m.set(def.tag, { async: false, fn: handler as AnySyncHandler }),
    );
    return new Program(
      this.body,
      layers,
      this.boundArgs,
      this.inherited,
      this.interruptSource,
    );
  }

  /**
   * Attach an async handler for one effect, removing it from the unhandled set
   * and adding `AwaitEffect` (so `.run()` is a compile error; use `runAsync()`
   * or `runAsyncWith()`).
   *
   * Unlike `.handle()`, the handler is invoked lazily through an `Await` thunk:
   * it receives the run's `AbortSignal` (or a non-aborting signal while
   * unwinding) and is never called if the signal has already aborted.
   */
  handleAsync<
    Tag extends E["tag"],
    H extends AsyncHandler<Extract<E, { tag: Tag }>>,
  >(
    def: { readonly tag: Tag },
    handler: H,
  ): Program<
    Exclude<E, { tag: Tag }> | AwaitEffect,
    R | CancelOfHandler<H>,
    Args
  > {
    const layers = this.withStaticEntries((m) =>
      m.set(def.tag, { async: true, fn: handler as AnyAsyncHandler }),
    );
    return new Program(
      this.body,
      layers,
      this.boundArgs,
      this.inherited,
      this.interruptSource,
    );
  }

  /** Attach several synchronous handlers at once, keyed by effect tag. */
  handleAll<H extends Handlers<E>>(
    handlers: H,
  ): Program<
    Exclude<E, { tag: HandledTags<H> }>,
    R | CancelOfHandler<H[keyof H]>,
    Args
  > {
    const layers = this.withStaticEntries((merged) => {
      for (const [tag, h] of Object.entries(handlers)) {
        if (h) merged.set(tag, { async: false, fn: h as AnySyncHandler });
      }
    });
    return new Program(
      this.body,
      layers,
      this.boundArgs,
      this.inherited,
      this.interruptSource,
    );
  }

  /** Attach several async handlers at once, keyed by effect tag. */
  handleAllAsync<H extends AsyncHandlers<E>>(
    handlers: H,
  ): Program<
    | Exclude<E, { tag: HandledTags<H> }>
    | (Exclude<H[keyof H], undefined> extends never ? never : AwaitEffect),
    R | CancelOfHandler<H[keyof H]>,
    Args
  > {
    const layers = this.withStaticEntries((merged) => {
      for (const [tag, h] of Object.entries(handlers)) {
        if (h) merged.set(tag, { async: true, fn: h as AnyAsyncHandler });
      }
    });
    return new Program(
      this.body,
      layers,
      this.boundArgs,
      this.inherited,
      this.interruptSource,
    );
  }

  /**
   * Attach a per-run factory of synchronous handlers.
   *
   * `makeHandlers` is called fresh on every run (including every `yield*` of a
   * nested program), so stateful closures stay isolated per run and the
   * resulting `Program` remains referentially transparent.
   */
  handleWith<H extends Handlers<E>>(
    makeHandlers: () => H,
  ): Program<
    Exclude<E, { tag: HandledTags<H> }>,
    R | CancelOfHandler<H[keyof H]>,
    Args
  > {
    const layers: readonly HandlerLayer[] = [
      ...this.layers,
      { kind: "factory", async: false, make: makeHandlers as () => HandlerTable },
    ];
    return new Program(
      this.body,
      layers,
      this.boundArgs,
      this.inherited,
      this.interruptSource,
    );
  }

  /**
   * Attach a per-run factory of async handlers.
   *
   * `makeHandlers` is called fresh on every run (including every `yield*` of a
   * nested program), keeping stateful async handlers isolated per run. Adds
   * `AwaitEffect` if at least one handler is defined.
   */
  handleAsyncWith<H extends AsyncHandlers<E>>(
    makeHandlers: () => H,
  ): Program<
    | Exclude<E, { tag: HandledTags<H> }>
    | (Exclude<H[keyof H], undefined> extends never ? never : AwaitEffect),
    R | CancelOfHandler<H[keyof H]>,
    Args
  > {
    const layers: readonly HandlerLayer[] = [
      ...this.layers,
      { kind: "factory", async: true, make: makeHandlers as () => HandlerTable },
    ];
    return new Program(
      this.body,
      layers,
      this.boundArgs,
      this.inherited,
      this.interruptSource,
    );
  }

  /**
   * Bind arguments, giving a program that needs none — which is what
   * `yield*` (nesting) requires. Each iteration of the result is a fresh run.
   */
  with(...args: Args): Program<E, R, []> {
    return new Program(
      this.body,
      this.layers,
      args,
      this.inherited,
      this.interruptSource,
    );
  }

  /**
   * Run to completion with synchronous handlers.
   *
   * The `this:` parameter is the typestate gate: it is only satisfiable when
   * every effect has a handler and none of them is async (`E` is `never`).
   */
  run(this: Program<never, R, Args>, ...args: Args): R {
    // A sync run cannot be aborted and cannot give the event loop a turn.
    const ctx = makeRunContext({ interruptAt: "await", yieldEvery: 0 });
    const it = this.iterate(args);
    let step = enterRun(ctx, () => it.next());
    while (!step.done && step.value.tag === CAPTURE_HANDLERS_TAG) {
      const payload = step.value.payload;
      step = enterRun(ctx, () => it.next(payload));
    }
    if (step.done) return step.value as R;
    // Stop the program. A `finally` block that performs an effect gets
    // nothing here (no handler can answer it), so each further `return()`
    // stops that block too, until the program is done.
    ctx.shielded = true;
    enterRun(ctx, () => {
      for (let s = it.return(undefined); !s.done; s = it.return(undefined));
    });
    throw new UnhandledEffectError(step.value);
  }

  /**
   * Run to completion, interpreting Await effects (from `promise` or from
   * async handlers) by actually awaiting them. Every other effect must be
   * handled. A rejected promise is thrown into the program at its `yield*`.
   * Same as `runAsyncWith({}, ...args)`.
   */
  runAsync(this: Program<AwaitEffect, R, Args>, ...args: Args): Promise<R> {
    return this.runAsyncWith({}, ...args);
  }

  /**
   * `runAsync` that can be cancelled with `options.signal`.
   *
   * - After the signal aborts, the run stops at the next effect that a
   *   handler handles, or at the next await (see `RunOptions.interruptAt`).
   *   Each await also races the signal: if the signal aborts first, the
   *   driver stops waiting. The driver then calls `return()` on the
   *   program, so its `finally` blocks run. Then the promise rejects with
   *   `CancelledError`.
   * - Shielded cleanup: while the program unwinds, its awaits run to the end
   *   and are not raced. Their thunks get a signal that never aborts.
   * - If a `finally` block throws during that unwind, the promise rejects
   *   with a `SuppressedError`: `error` is the cleanup error, `suppressed` the
   *   `CancelledError` (the convention of `DisposableStack`).
   * - If the signal has already aborted, the body does not start.
   *
   * An unhandled effect also stops the program in the same way, and the
   * promise then rejects with `UnhandledEffectError`.
   */
  async runAsyncWith(
    this: Program<AwaitEffect, R, Args>,
    options: RunOptions,
    ...args: Args
  ): Promise<R> {
    const ctx = makeRunContext(options);
    const { signal } = ctx;
    if (signal.aborted) throw new CancelledError(signal.reason);
    const it = this.iterate(args);
    // Set when the driver stops the program. The run throws it after the unwind.
    let stopped: { error: unknown } | undefined;
    // Awaits in a row that took the synchronous fast path.
    let syncStreak = 0;
    // A diagnostics hook must not break the run: if it throws, the program
    // would stay suspended and never unwind. So its errors are ignored.
    const notifySuspend = (label: string | undefined) => {
      try {
        options.onSuspend?.(label);
      } catch {}
    };

    // Move the program one step. Errors from the program itself must
    // propagate, not be thrown back into it, so only this call is in the try.
    // `enterRun` makes `ctx` the current run while the program executes.
    const advance = (move: () => IteratorResult<AnyEffect, unknown>) => {
      try {
        return enterRun(ctx, move);
      } catch (error) {
        if (stopped)
          throw new SuppressedError(
            error,
            stopped.error,
            "cleanup failed after the run stopped",
          );
        throw error;
      }
    };
    const stop = (error: unknown) => {
      // The first reason to stop wins. A second one (an unhandled effect in a
      // `finally` block) only stops that block.
      stopped ??= { error };
      ctx.shielded = true;
      return advance(() => it.return(undefined));
    };

    let step = advance(() => it.next());
    while (!step.done) {
      const eff = step.value;
      if (eff.tag === CAPTURE_HANDLERS_TAG) {
        step = advance(() => it.next(eff.payload));
        continue;
      }
      if (eff.tag === INTERRUPT_TAG) {
        // No frame owns the slot, so it is the slot of the run.
        const { signal: interrupted } = eff.payload as InterruptSlot;
        step = stop(new CancelledError(interrupted.reason));
        continue;
      }
      if (eff.tag !== Await.tag) {
        step = stop(new UnhandledEffectError(eff));
        continue;
      }
      // The driver knows that the program unwinds, because it called
      // `return()` itself. So that is when the shield goes up.
      const pending = settleOrAbort(
        eff.payload as AwaitThunk,
        stopped ? NEVER_ABORTED : signal,
      );
      let settled: Settled;
      if (pending instanceof Promise) {
        notifySuspend(labelOf(eff));
        settled = await pending;
        notifySuspend(undefined);
        syncStreak = 0;
      } else {
        // Fast path: no `await`, so no microtask. Two guards keep a loop of
        // such awaits from starving other work (see SYNC_AWAIT_BUDGET).
        settled = pending;
        if (++syncStreak >= SYNC_AWAIT_BUDGET) {
          syncStreak = 0;
          await undefined; // one microtask turn
        }
        if (!stopped && ctx.yieldEvery > 0 && ++ctx.ops >= ctx.yieldEvery) {
          ctx.ops = 0;
          await nextTurn(); // one event loop turn
        }
      }
      if (settled.kind === "aborted")
        step = stop(new CancelledError(signal.reason));
      else if (settled.kind === "throw")
        step = advance(() => it.throw(settled.value));
      else step = advance(() => it.next(settled.value));
    }
    if (stopped) throw stopped.error;
    return step.value as R;
  }

  /** Iterate a fresh run; see `iterate`. Typed so only argument-free programs are iterable. */
  [Symbol.iterator](): IteratorOf<E, R, Args> {
    return this.iterate([]) as IteratorOf<E, R, Args>;
  }

  /**
   * Run with these handlers, yielding unhandled effects to whoever iterates
   * us (an enclosing program via `yield*`, or `run`/`runAsync`).
   * Arguments bound by `.with()` take precedence over `args`.
   *
   * A generator cannot await, so when a handler returns a Promise we yield
   * it upward as an Await effect and let the outermost driver await it — the
   * answer comes back through `yield` like any forwarded effect.
   */
  private *iterate(
    args: readonly unknown[],
  ): Generator<AnyEffect, unknown, unknown> {
    const handlers = this.resolveHandlers();
    const it = this.body(...(this.boundArgs ?? args));
    const frame = Symbol("frame");
    // The interrupt slot of this frame for this run, if `interruptibleBy`
    // gave it a signal. A new object for each run, because slots match by
    // identity.
    const slot: InterruptSlot | undefined = this.interruptSource && {
      signal: this.interruptSource.signal,
    };
    // With a slot, move the program forward with our slot active, so that
    // `perform` in the frames inside the program checks our signal. Only
    // the main loop does this: `unwind` (cleanup) runs without our slot.
    // Without a slot (most frames), call the iterator directly.
    // Performance: this loop is hot. Do not put an arrow function here that
    // captures `it` or `outcome`: the engine then allocates a scope object
    // for each iteration, also when the arrow function is never created.
    // That is why `stepInSlot` takes its values as arguments.
    let done = false;
    try {
      let step = slot ? stepInSlot(slot, it, undefined) : it.next();
      while (!step.done) {
        const outcome = yield* this.perform(step.value, frame, handlers, slot);
        if (outcome.kind === "cancel") return outcome.value; // `finally` stops the program
        if (slot) step = stepInSlot(slot, it, outcome);
        else
          step =
            outcome.kind === "throw"
              ? it.throw(outcome.value)
              : it.next(outcome.value);
      }
      done = true;
      return step.value;
    } finally {
      // Reached on cancel, or when an outer driver cancels/abandons us:
      // run the program's own `finally` blocks. Those blocks can perform
      // effects too (a cleanup that logs or awaits), so `return()` can give
      // back an effect instead of `done`. We keep handling effects with the
      // same handlers until the program is done, as in the main loop.
      if (!done) yield* this.unwind(it, frame, handlers, slot);
    }
  }

  /**
   * Stop the program with `it.return()`, and drive its `finally` blocks to
   * the end. A handler that cancels while the program unwinds stops the
   * current `finally` block with one more `return()`. That is the same thing
   * that a cancel does in the main loop. The first cancel value stays the result.
   */
  private *unwind(
    it: Generator<AnyEffect, unknown, unknown>,
    frame: symbol,
    handlers: ReadonlyMap<string, HandlerEntry>,
    slot: InterruptSlot | undefined,
  ): Generator<AnyEffect, void, unknown> {
    let step = it.return(undefined);
    while (!step.done) {
      let outcome: Outcome;
      let yielded = true;
      try {
        outcome = yield* this.perform(step.value, frame, handlers, slot);
        yielded = false;
      } finally {
        // If an outer driver stops us mid-perform (e.g. an unhandled effect in
        // a `finally` block), keep unwinding any outer `finally` blocks of `it`.
        if (yielded) yield* this.unwind(it, frame, handlers, slot);
      }
      if (outcome.kind === "cancel") step = it.return(undefined);
      else
        step =
          outcome.kind === "throw"
            ? it.throw(outcome.value)
            : it.next(outcome.value);
    }
  }

  /**
   * Interpret one effect that the program yielded.
   *
   * Returns what to do with the program next: give it a value (`next`),
   * throw an error into it (`throw`), or stop it (`cancel`). An effect that
   * has no handler here goes to the enclosing driver, and its answer comes back.
   *
   * `slot` is the interrupt slot of this frame (see `interruptibleBy`). An
   * `skein/Interrupt` for that slot comes from a program inside this frame,
   * and this frame then cancels its program.
   */
  private *perform(
    eff: AnyEffect,
    frame: symbol,
    handlers: ReadonlyMap<string, HandlerEntry>,
    slot: InterruptSlot | undefined,
  ): Generator<AnyEffect, Outcome, unknown> {
    if (eff.tag === CAPTURE_HANDLERS_TAG) {
      const collected = eff.payload as Map<string, BoundHandler>;
      for (const [tag, entry] of handlers) {
        if (tag !== CANCEL_FRAME_TAG && !collected.has(tag))
          collected.set(tag, { entry, frame });
      }
      if (this.inherited) {
        for (const [tag, bound] of this.inherited) {
          if (tag !== CANCEL_FRAME_TAG && !collected.has(tag))
            collected.set(tag, bound);
        }
      }
      return { kind: "next", value: yield eff };
    }
    if (eff.tag === CANCEL_FRAME_TAG) {
      const req = eff.payload as CancelFramePayload;
      if (req.frame === frame) return { kind: "cancel", value: req.value };
    }
    const local = handlers.get(eff.tag);
    const bound = local ? undefined : this.inherited?.get(eff.tag);
    let entry = local ?? bound?.entry;
    if (!entry) {
      // `skein/Interrupt` for our own slot: stop our program. Any other
      // `skein/Interrupt` is forwarded below, like any effect that has no
      // handler here. Most frames have no slot, so for them this costs one
      // test, also for every effect that they forward.
      if (slot && eff.payload === slot && eff.tag === INTERRUPT_TAG)
        return { kind: "cancel", value: this.interruptSource!.onInterrupt() };
    } else if (eff.tag === INTERRUPT_TAG) {
      // A user handler registered for the internal tag. Ignore it: only
      // the owner of the slot may handle an interrupt.
      entry = undefined;
    }
    // Interrupt point and preemption point. Only the frame that handles the
    // effect does this, so each effect counts once, not once per frame that
    // forwards it. Outside the `try`: this is not a handler failure.
    // `checkpoint` is a plain function, not a generator, because it runs
    // for every handled effect and nearly always has nothing to yield.
    if (entry) {
      const pending = checkpoint();
      if (pending) {
        yield pending;
        // An interrupt is never resumed: its owner stops the program.
        if (pending.tag === INTERRUPT_TAG)
          throw new Error("unreachable: skein/Interrupt was resumed");
      }
    }
    let ctl: Control<unknown, unknown>;
    try {
      // Not ours: forward to the enclosing handler, pass its answer back.
      if (!entry) return { kind: "next", value: yield eff };
      if (entry.async) {
        // Yield as a lazy Await thunk so the driver passes its AbortSignal and
        // skips invoking the handler if the signal has already aborted.
        // The label of the original effect goes with the thunk, so that
        // diagnostics name what really waits, not the wrapper Await.
        ctl = (yield promise(
          (signal) => entry.fn(eff.payload, signal),
          labelOf(eff),
        )) as Control<unknown, unknown>;
      } else {
        ctl = entry.fn(eff.payload);
      }
    } catch (err) {
      // A handler failure (here or further out) surfaces inside the
      // program at the `yield*` site, so it can try/catch it.
      return { kind: "throw", value: err };
    }
    if (isPromiseLike(ctl)) {
      Promise.resolve(ctl).then(undefined, () => {});
      throw new TypeError(
        `Handler for "${eff.tag}" returned a Promise; use handleAsync() instead of handle()`,
      );
    }
    if (ctl.kind === "cancel") {
      if (bound) yield* cancelToFrame(bound.frame, ctl.value);
      return ctl;
    }
    return { kind: "next", value: ctl.value };
  }
}

/**
 * Wrap `prog` so any effect it does not handle itself falls back to `env`.
 * Cancels from handlers in `env` route back to their original owning frame.
 */
export function withHandlerEnv<R>(
  prog: Program<AnyEffect, R, []>,
  env: HandlerEnv,
): Program<AnyEffect, R, []> {
  return new Program(
    function* () {
      return yield* prog;
    },
    [],
    undefined,
    env,
  );
}

/**
 * Catch any `cancelToFrame` targeting a frame outside `prog`, cancelling `prog`
 * cleanly (running its `finally` blocks, skipping its `catch` blocks) and
 * returning a `CancelToFrame` box so the caller can forward it upward.
 */
export function catchExternalCancel<R>(
  prog: Program<AnyEffect, R, []>,
): Program<AnyEffect, R | CancelToFrame, []> {
  return new Program<AnyEffect, R | CancelToFrame>(function* () {
    return yield* prog;
  }).handle(
    { tag: CANCEL_FRAME_TAG } as { readonly tag: string },
    (payload) => {
      const { frame, value } = payload as CancelFramePayload;
      return cancel(new CancelToFrame(frame, value));
    },
  );
}

// ---------------------------------------------------------------------------
// Run context register
// ---------------------------------------------------------------------------

/**
 * What code inside a run (a program body, `perform`, a sync handler) can
 * know about the run that drives it. The driver makes one for each run.
 *
 * @internal Not exported from the package entry point.
 */
export interface RunContext {
  /** The signal of the run. `NEVER_ABORTED` under `run()` and `runAsync()` without a signal. */
  readonly signal: AbortSignal;
  /**
   * True after the driver stopped the program, while it unwinds the
   * `finally` blocks. Cleanup must then run to the end.
   */
  shielded: boolean;
  /** Where the run checks for an interrupt (see `RunOptions.interruptAt`). */
  readonly interruptAt: "await" | "effect";
  /** Give the event loop a turn after this many handled effects. `0` means never. */
  readonly yieldEvery: number;
  /** Handled effects since the last turn that the run gave to the event loop. */
  ops: number;
  /** The time source of the run (see `RunOptions.clock`). */
  readonly clock: Clock;
  /** The slot of the run itself (with `signal`). The driver owns it. */
  readonly root: InterruptSlot;
  /**
   * The interrupt slot that `perform` checks now. It is `root` unless a
   * frame made by `interruptibleBy` steps its program, which puts the
   * frame's own slot here (`stepInSlot`).
   */
  interrupt: InterruptSlot;
}

/** Make the context of a new run from its options. */
function makeRunContext(options: RunOptions): RunContext {
  const signal = options.signal ?? NEVER_ABORTED;
  const yieldEvery = options.yieldEvery ?? 0;
  if (!Number.isInteger(yieldEvery) || yieldEvery < 0)
    throw new RangeError("yieldEvery must be an integer >= 0");
  const root: InterruptSlot = { signal };
  return {
    signal,
    shielded: false,
    interruptAt: options.interruptAt ?? "effect",
    yieldEvery,
    ops: 0,
    clock: options.clock ?? systemClock,
    root,
    interrupt: root,
  };
}

/**
 * The context of the innermost run that is executing now. This is a
 * "dynamic register": a module-level variable that the driver sets before
 * it resumes the program and restores after.
 *
 * Why this is correct: JS runs on one thread, and a generator only runs
 * inside the `next()` / `throw()` / `return()` call that resumes it. All
 * code between two driver steps runs inside `enterRun`, so it sees the
 * context of its own run. A run that starts inside another run (a sync
 * `run()` in a handler, or a task that `spawn` starts) saves the outer
 * value and restores it, so the register always holds the innermost run.
 *
 * Why not pass the context as an argument: a nested `yield* prog` enters
 * `iterate([])` through `[Symbol.iterator]`, which takes no arguments, and
 * `Program` objects are shared between runs.
 */
let currentRun: RunContext | undefined;

/**
 * Get the context of the run that executes the caller, or `undefined`
 * outside of a driver step (for example, inside an async handler after its
 * first `await`).
 *
 * @internal Not exported from the package entry point.
 */
export function getCurrentRun(): RunContext | undefined {
  return currentRun;
}

/**
 * Call `step` with `run` as the current run, and restore the previous run
 * after, also when `step` throws.
 */
function enterRun<T>(run: RunContext, step: () => T): T {
  const previous = currentRun;
  currentRun = run;
  try {
    return step();
  } finally {
    currentRun = previous;
  }
}

/**
 * Move `it` one step with `slot` as the interrupt slot of the current run,
 * and restore the previous slot after, also when the step throws. Gives
 * `outcome` to the program, or starts it when `outcome` is `undefined`.
 * Outside of a run, just move `it`.
 */
function stepInSlot(
  slot: InterruptSlot,
  it: Generator<AnyEffect, unknown, unknown>,
  outcome: Outcome | undefined,
): IteratorResult<AnyEffect, unknown> {
  // Keep the run object: a nested run inside the step changes `currentRun`
  // and restores it, but the slot to restore belongs to this run.
  const run = currentRun;
  if (!run) return outcome ? resumeWith(it, outcome) : it.next();
  const previous = run.interrupt;
  run.interrupt = slot;
  try {
    return outcome ? resumeWith(it, outcome) : it.next();
  } finally {
    run.interrupt = previous;
  }
}

/**
 * After this many awaits in a row on the synchronous fast path, the driver
 * awaits once anyway (one microtask).
 *
 * Why: before the fast path, every await gave other promise callbacks (other
 * tasks, resolved sends and takes) a turn. A loop whose awaits always have
 * their value at once (for example, a producer on a channel that has room)
 * would otherwise run without any turn for the others. The value only bounds
 * the starvation. It is large, so that the fast path keeps its gain.
 * Timers and I/O need a real event loop turn: that is `yieldEvery`.
 */
const SYNC_AWAIT_BUDGET = 1024;

/** Resolve after the event loop had one turn (timers and I/O callbacks can run). */
const nextTurn = () =>
  new Promise<void>((resolve) => setImmediate(resolve));

/**
 * The interrupt point and preemption point that `perform` runs before a
 * handler handles an effect. Returns the effect that `perform` must yield
 * first, or `undefined` (nearly always). Returns `undefined` outside of a
 * run, or while the run is shielded (cleanup must run to the end).
 *
 * - Interrupt: with `interruptAt: "effect"`, if the signal of the current
 *   slot has aborted, return `skein/Interrupt` with that slot. The owner of
 *   the slot (a frame, or the driver) stops the program, so `perform` is
 *   never resumed after it yields this. If the signal of the run itself has
 *   aborted, the root slot wins over a frame slot: a stop of the whole run
 *   must go to the driver, because only the driver shields the cleanup.
 *   (A frame signal such as the one of `scoped` usually also aborts when
 *   the run aborts, so the order of the checks matters.)
 * - Preemption: with `yieldEvery > 0`, after that many handled effects,
 *   return an `Await` of `nextTurn`, so that timers, I/O and other tasks
 *   can run during a long run of sync effects.
 */
function checkpoint(): AnyEffect | undefined {
  const run = currentRun;
  if (!run || run.shielded) return undefined;
  if (run.interruptAt === "effect") {
    // `signal.aborted` is a native getter and this runs for each handled
    // effect, so read as few as possible. Outside of a frame slot (the
    // common case), `run.interrupt` is `run.root`: one read.
    const current = run.interrupt;
    let slot: InterruptSlot | undefined;
    if (current === run.root) {
      if (current.signal.aborted) slot = current;
    } else if (run.signal.aborted) {
      slot = run.root; // The stop of the run wins over the frame.
    } else if (current.signal.aborted) {
      slot = current;
    }
    if (slot) return { tag: INTERRUPT_TAG, payload: slot } as AnyEffect;
  }
  if (run.yieldEvery > 0 && ++run.ops >= run.yieldEvery) {
    run.ops = 0;
    return promise(nextTurn, "skein/yield");
  }
  return undefined;
}

/** Give the program the outcome of an effect: its value, or its error. */
function resumeWith(
  it: Generator<AnyEffect, unknown, unknown>,
  outcome: Outcome,
): IteratorResult<AnyEffect, unknown> {
  return outcome.kind === "throw"
    ? it.throw(outcome.value)
    : it.next(outcome.value);
}

/** Options of `runAsyncWith`. */
export interface RunOptions {
  /** Aborting it cancels the run (see `runAsyncWith`). */
  readonly signal?: AbortSignal;
  /**
   * Where the run can stop after the signal aborts.
   *
   * - `"effect"` (default): at the next effect that a handler handles, and
   *   at the next `Await`. A loop of sync effects stops at once.
   * - `"await"`: only at the next `Await`. The code between two `Await`s
   *   cannot be interrupted. This was the behavior before 0.2.0.
   *
   * In both modes, cleanup in `finally` blocks after a stop runs to the end.
   * `scoped` and its tasks use the value of the run.
   */
  readonly interruptAt?: "await" | "effect";
  /**
   * Give the event loop a turn (`setImmediate`) after this many handled
   * effects, so that timers, I/O and other tasks can run during a long run
   * of sync effects. `0` (default) means never. Must be an integer >= 0.
   * `scoped` and its tasks use the value of the run.
   */
  readonly yieldEvery?: number;
  /**
   * Diagnostics hook. The driver calls it with a label when it starts to
   * wait on a promise, and with `undefined` when the wait ends. Awaits that
   * take the synchronous fast path do not call it. The label is the one of
   * `promise(thunk, label)`, `skein/Await` without one, the tag of an
   * effect that an async handler handles, or `skein/yield` for a
   * `yieldEvery` turn. `scoped` uses it to fill `Task.waitingOn`. It must
   * be cheap; its errors are ignored.
   */
  readonly onSuspend?: (label: string | undefined) => void;
  /**
   * The time source of the run. `delay` and `currentClock` use it, and
   * `scoped` gives it to its `Scope`. Default: `systemClock`. Give a
   * `TestClock` to control time in tests. `scoped` and its tasks use the
   * value of the run.
   */
  readonly clock?: Clock;
}

/** What `perform` tells the frame to do with its program next. */
type Outcome =
  | { readonly kind: "next"; readonly value: unknown }
  | { readonly kind: "throw"; readonly value: unknown }
  | Cancel<unknown>;

export class UnhandledEffectError extends Error {
  constructor(readonly effect: AnyEffect) {
    super(
      effect.tag === Await.tag
        ? "Unhandled effect: skein/Await (async handler or promise); use runAsync()"
        : `Unhandled effect: ${effect.tag}`,
    );
  }
}

/**
 * Wrap a generator function as a Program. Effects, result type and
 * parameters are all inferred from the generator.
 *
 * @example
 *   const greet = program(function* (name: string) {
 *     const age = yield* Ask(`${name}'s age?`);
 *     yield* Log(`hi ${name}`);
 *     return age;
 *   }); // Program<Effect<"Ask",...> | Effect<"Log",...>, number, [name: string]>
 *   greet.handle(...).handle(...).run("Ada");
 */
export function program<E extends AnyEffect, R, Args extends unknown[]>(
  body: ProgramFn<E, R, Args>,
): Program<E, R, Args> {
  return new Program<E, R, Args>(body);
}
