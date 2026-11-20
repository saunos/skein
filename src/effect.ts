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
export interface Effect<Tag extends string = string, Payload = unknown, Resume = unknown> {
  readonly tag: Tag;
  readonly payload: Payload;
  readonly [ResumeType]?: Resume;
  [Symbol.iterator](): Generator<Effect<Tag, Payload, Resume>, Resume, unknown>;
}

export type AnyEffect = Effect<string, any, any>;

export type PayloadOf<E> = E extends Effect<string, infer P, unknown> ? P : never;
export type ResumeOf<E> = E extends Effect<string, unknown, infer R> ? R : never;

/** The constructor returned by `effect(...)`. Call it to perform the effect. */
export interface EffectDef<Tag extends string, Payload, Resume> {
  (...args: [Payload] extends [void] ? [] : [payload: Payload]): Effect<Tag, Payload, Resume>;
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
 * The tag is namespaced so it cannot collide with a user-declared effect.
 */
export type AwaitEffect<T = unknown> = Effect<"eff/Await", () => PromiseLike<T>, T>;

const AwaitDef = effect("eff/Await")<() => PromiseLike<unknown>, unknown>();

/**
 * Effect definition for `Await`, so it can be handled like any other:
 * `.handle(Await, ...)`. That catches *every* await in the program; to
 * intercept one specific operation, declare a named effect for it instead.
 */
export const Await: { readonly tag: "eff/Await" } = AwaitDef;

/**
 * Perform an Await: `const res = yield* awaitP(() => fetch(url))`.
 *
 * Generic per call (unlike `effect(...)` defs) so each await resumes with its
 * own promise's type.
 */
export function awaitP<T>(start: () => PromiseLike<T>): AwaitEffect<T> {
  return AwaitDef(start) as AwaitEffect<T>;
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/** A handler for effect E. May be async; async handlers require `runAsync()`. */
export type Handler<E, C = unknown> = (
  payload: PayloadOf<E>,
) => Control<ResumeOf<E>, C> | Promise<Control<ResumeOf<E>, C>>;

/** Handler table keyed by tag, for handling several effects in one call. */
export type Handlers<E extends AnyEffect> = {
  [Tag in E["tag"]]?: Handler<Extract<E, { tag: Tag }>>;
};

/** What a handler may cancel with, read off its (possibly async) return type. */
type CancelOfHandler<H> = H extends (...args: never[]) => infer Ret ? CancelOf<Awaited<Ret>> : never;

/**
 * `AwaitEffect` if the handler can return a Promise, else `never`.
 *
 * Attaching an async handler doesn't remove the need for async — it turns the
 * handled effect into an Await, which still has to be interpreted. Tracking it
 * in `E` makes `.run()` a compile error for such programs instead of a
 * runtime one. Distributes over unions of handlers and of return types.
 */
type AsyncOf<H> = H extends (...args: never[]) => infer Ret
  ? Ret extends PromiseLike<unknown>
    ? AwaitEffect
    : never
  : never;

// ---------------------------------------------------------------------------
// Program: a generator plus the handlers attached to it so far.
// ---------------------------------------------------------------------------

type ProgramFn<E extends AnyEffect, R, Args extends unknown[]> = (...args: Args) => Generator<E, R, unknown>;
// `any[]` params: the erased body must accept every concrete `ProgramFn<E, R, Args>`.
type AnyBody = (...args: any[]) => Generator<AnyEffect, unknown, unknown>;
type AnyHandler = (payload: unknown) => Control<unknown, unknown> | Promise<Control<unknown, unknown>>;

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
 * Immutable: every `.handle()` returns a new Program with one fewer effect in
 * `E` (a "typestate" builder), so partially handled programs can be passed
 * around and finished elsewhere. Arguments are supplied last — at `run()`, or
 * via `.with()` — so handlers are attached once and reused across calls.
 *
 * A Program without pending arguments is iterable, so `yield* subProgram`
 * inside another program runs it with its own handlers and forwards any
 * unhandled effects outward — that is how handlers compose across scopes.
 */
export class Program<E extends AnyEffect, R, Args extends unknown[] = []> {
  constructor(
    private readonly body: AnyBody,
    private readonly handlers: ReadonlyMap<string, AnyHandler> = new Map(),
    /** Arguments bound by `.with()`; `undefined` until then. */
    private readonly boundArgs?: readonly unknown[],
  ) {}

  /**
   * Attach a handler for one effect, removing it from the unhandled set.
   * An async handler adds `AwaitEffect` to the set (see `AsyncOf`).
   */
  handle<Tag extends E["tag"], H extends Handler<Extract<E, { tag: Tag }>>>(
    def: { readonly tag: Tag },
    handler: H,
  ): Program<Exclude<E, { tag: Tag }> | AsyncOf<H>, R | CancelOfHandler<H>, Args> {
    const handlers = new Map(this.handlers).set(def.tag, handler as AnyHandler);
    return new Program(this.body, handlers, this.boundArgs);
  }

  /** Attach several handlers at once, keyed by effect tag. */
  handleAll<H extends Handlers<E>>(
    handlers: H,
  ): Program<
    Exclude<E, { tag: keyof H }> | AsyncOf<H[keyof H]>,
    R | CancelOfHandler<H[keyof H]>,
    Args
  > {
    const merged = new Map(this.handlers);
    for (const [tag, h] of Object.entries(handlers)) if (h) merged.set(tag, h as AnyHandler);
    return new Program(this.body, merged, this.boundArgs);
  }

  /**
   * Bind arguments, giving a program that needs none — which is what
   * `yield*` (nesting) requires. Each iteration of the result is a fresh run.
   */
  with(...args: Args): Program<E, R, []> {
    return new Program(this.body, this.handlers, args);
  }

  /**
   * Run to completion with synchronous handlers.
   *
   * The `this:` parameter is the typestate gate: it is only satisfiable when
   * every effect has a handler and none of them is async (`E` is `never`).
   */
  run(this: Program<never, R, Args>, ...args: Args): R {
    const it = this.iterate(args);
    const step = it.next();
    if (step.done) return step.value as R;
    it.return(undefined);
    throw new UnhandledEffectError(step.value);
  }

  /**
   * Run to completion, interpreting Await effects (from `awaitP` or from
   * async handlers) by actually awaiting them. Every other effect must be
   * handled. A rejected promise is thrown into the program at its `yield*`.
   */
  async runAsync(this: Program<AwaitEffect, R, Args>, ...args: Args): Promise<R> {
    const it = this.iterate(args);
    let step = it.next();
    while (!step.done) {
      const eff = step.value;
      if (eff.tag !== Await.tag) {
        it.return(undefined);
        throw new UnhandledEffectError(eff);
      }
      // Only the await sits in the try: errors from resuming the program
      // itself must propagate, not be thrown back into it.
      let value: unknown;
      let failed = false;
      try {
        value = await eff.payload();
      } catch (err) {
        value = err;
        failed = true;
      }
      step = failed ? it.throw(value) : it.next(value);
    }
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
  private *iterate(args: readonly unknown[]): Generator<AnyEffect, unknown, unknown> {
    const it = this.body(...(this.boundArgs ?? args));
    let done = false;
    try {
      let step = it.next();
      while (!step.done) {
        const outcome = yield* this.perform(step.value);
        if (outcome.kind === "cancel") return outcome.value; // `finally` stops the program
        step = outcome.kind === "throw" ? it.throw(outcome.value) : it.next(outcome.value);
      }
      done = true;
      return step.value;
    } finally {
      // Reached on cancel, or when an outer driver cancels/abandons us:
      // run the program's own `finally` blocks. Those blocks can perform
      // effects too (a cleanup that logs or awaits), so `return()` can give
      // back an effect instead of `done`. We keep handling effects with the
      // same handlers until the program is done, as in the main loop.
      if (!done) yield* this.unwind(it);
    }
  }

  /**
   * Stop the program with `it.return()`, and drive its `finally` blocks to
   * the end. A handler that cancels while the program unwinds stops the
   * current `finally` block with one more `return()`. That is the same thing
   * that a cancel does in the main loop. The first cancel value stays the result.
   */
  private *unwind(it: Generator<AnyEffect, unknown, unknown>): Generator<AnyEffect, void, unknown> {
    let step = it.return(undefined);
    while (!step.done) {
      const outcome = yield* this.perform(step.value);
      if (outcome.kind === "cancel") step = it.return(undefined);
      else step = outcome.kind === "throw" ? it.throw(outcome.value) : it.next(outcome.value);
    }
  }

  /**
   * Interpret one effect that the program yielded.
   *
   * Returns what to do with the program next: give it a value (`next`),
   * throw an error into it (`throw`), or stop it (`cancel`). An effect that
   * has no handler here goes to the enclosing driver, and its answer comes back.
   */
  private *perform(eff: AnyEffect): Generator<AnyEffect, Outcome, unknown> {
    const handler = this.handlers.get(eff.tag);
    try {
      // Not ours: forward to the enclosing handler, pass its answer back.
      if (!handler) return { kind: "next", value: yield eff };
      let ctl = handler(eff.payload);
      if (ctl instanceof Promise) {
        const pending = ctl; // const: a closure over the reassigned `let` loses the narrowing
        ctl = (yield awaitP(() => pending)) as Control<unknown, unknown>;
      }
      return ctl.kind === "cancel" ? ctl : { kind: "next", value: ctl.value };
    } catch (err) {
      // A handler failure (here or further out) surfaces inside the
      // program at the `yield*` site, so it can try/catch it.
      return { kind: "throw", value: err };
    }
  }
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
        ? "Unhandled effect: eff/Await (async handler or awaitP); use runAsync()"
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
