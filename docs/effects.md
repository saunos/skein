# Algebraic Effects

`@saunos/skein/effects` implements algebraic effects in TypeScript using synchronous generators, modelled on [corophage](https://corophage.rs/).

## Mental Model

A **program** is a generator function. Whenever it needs I/O, configuration, logging, or early termination, it `yield*`s an **effect**—a plain tagged request describing *what* it wants without specifying *how* to do it.

Execution suspends at the `yield*` point (the generator acts as a one-shot delimited continuation). A **handler** attached by the caller interprets the request and returns a `Control` instruction:

- `resume(value)` — continues the program, making `value` the result of the `yield*` expression.
- `cancel(value)` — stops the program, runs its `finally` blocks, and makes `run()` / `runAsync()` return `value`.

TypeScript infers a generator's yielded union automatically, so `Program<E, R, Args>` tracks the exact set of unhandled effects `E`. Calling `.run()` is a compile-time error until `E` is `never` (and `.runAsync()` requires `E` to contain at most `AwaitEffect`).

## Declaring Effects

Use `effect(tag)<Payload, Resume>()` to declare an effect constructor:

```ts
import { effect } from "@saunos/skein/effects";

const Ask = effect("Ask")<string, number>();   // payload: string, resumes with: number
const Log = effect("Log")<string>();           // payload: string, resumes with: void
const Tick = effect("Tick")();                 // payload: void,   resumes with: void
const Fail = effect("Fail")<string, never>();  // payload: string, never resumes
```

Why is `effect` curried? TypeScript does not support partial type-argument inference. Splitting `effect("Ask")` from `<string, number>()` lets the literal tag `"Ask"` be inferred via a `const` type parameter while you specify the payload and resume types explicitly.

- When `Payload` is `void` (the default), the constructor takes zero arguments: `yield* Tick()`.
- When `Resume` is `never`, the expression has type `never`—TypeScript narrows control flow after `yield* Fail("bad input")`, knowing execution cannot continue past it.
- Effect constructors expose a readonly `.tag` property matching the string literal.

## Writing Programs & Attaching Handlers

Wrap a generator function with `program(...)`:

```ts
import { effect, program, resume } from "@saunos/skein/effects";

const Ask = effect("Ask")<string, number>();
const Log = effect("Log")<string>();

const greet = program(function* () {
  const age = yield* Ask("age?");
  yield* Log(`age is ${age}`);
  return age * 2;
});
// Inferred type: Program<Effect<"Ask", string, number> | Effect<"Log", string, void>, number, []>
```

`Program` is **immutable**. Every `.handle()` or `.handleAll()` returns a new `Program` with the handled tag removed from `E`:

```ts
// Attach handlers one by one
const result = greet
  .handle(Ask, (question) => resume(question.length))
  .handle(Log, (msg) => {
    console.log(msg);
    return resume();
  })
  .run(); // 8

// Or attach several synchronous handlers at once
const alt = greet
  .handleAll({
    Ask: () => resume(21),
    Log: () => resume(),
  })
  .run(); // 42
```

Because `Program` is immutable, you can attach shared handlers once and reuse the partially handled program in multiple places with different remaining handlers.

## Control Flow: `resume`, `cancel`, and Errors

### Resuming

`resume()` (for `void` effects) and `resume(value)` continue execution at the `yield*` site:

```ts
const doubled = greet
  .handle(Ask, () => resume(10))
  .handle(Log, () => resume())
  .run(); // 20
```

### Cancelling

`cancel(value)` aborts the program and returns `value` as the result of the run, widening the program's return type from `R` to `R | typeof value`:

```ts
import { cancel, effect, program, resume } from "@saunos/skein/effects";

const Fail = effect("Fail")<string, never>();
const Log = effect("Log")<string>();

const work = program(function* () {
  try {
    yield* Fail("disk full");
    return "ok" as const;
  } finally {
    // Cleanup runs on cancel and can perform effects too
    yield* Log("cleaning up");
  }
});

const out = work
  .handle(Fail, (reason) => cancel({ error: reason }))
  .handle(Log, (msg) => (console.log(msg), resume()))
  .run();
// Type: "ok" | { error: string }
// Value: { error: "disk full" }
```

Key details on `cancel`:

- **Skipped `catch`, executed `finally`**: Under the hood, cancellation calls `generator.return(undefined)`. `catch` blocks are bypassed, while every active `finally` block runs innermost-first.
- **Effects in `finally`**: A `finally` block can yield both sync and async effects; they are interpreted by the same handlers attached to the program.
- **Cancel during unwind**: If a handler returns `cancel(...)` while a `finally` block is already unwinding, that `finally` block is cut short, outer `finally` blocks still run, and the **original** cancel value remains the result.

### Thrown Errors

If a handler throws an exception (or an async handler / `promise` thunk rejects), the error is thrown **inside the program at the `yield*` site**. The program can `try`/`catch` it normally:

```ts
const safe = program(function* () {
  try {
    return yield* Ask("age?");
  } catch (err) {
    return -1;
  }
});

safe
  .handle(Ask, () => {
    throw new Error("no input");
  })
  .run(); // -1
```

If the program does not catch the error, it propagates out of `.run()` / `.runAsync()`.

## Program Arguments & Nesting

### Arguments

Parameters on the generator function become arguments to `run(...)`, `runAsync(...)`, `runAsyncWith(options, ...)`, or `.with(...)`:

```ts
const askScaled = program(function* (question: string, factor: number) {
  const n = yield* Ask(question);
  yield* Log(`answer=${n}`);
  return n * factor;
}).handle(Ask, (q) => resume(q.length));
// Program<Effect<"Log", string, void>, number, [question: string, factor: number]>

const runner = askScaled.handle(Log, () => resume());
runner.run("abc", 10); // 30
runner.run("hello", 2); // 10
```

Attach handlers once and invoke the program repeatedly with different inputs.

### Nesting Programs

Any `Program` with no required arguments is iterable, so you can compose programs with `yield*`:

```ts
const parent = program(function* (name: string) {
  // Bind arguments with .with() before nesting
  const score = yield* askScaled.with(name, 3);
  yield* Log(`done for ${name}`);
  return score;
});
```

- **Effect forwarding**: `askScaled` already handled `Ask`, so `parent` only inherits `Log` (plus any effects `parent` yields itself).
- **Handler shadowing**: A nested program's own `.handle()` handlers run first; anything it leaves unhandled bubbles up to the enclosing program's handlers.
- **Compile-time safety**: Writing `yield* askScaled` without `.with(...)` is a compile error unless all parameters are optional.
- **Outer cancel unwinds inner `finally`**: If an outer handler cancels while inside a nested program, the nested program's `finally` blocks run before the outer program's `finally` blocks.

## Async Effects & Handlers

Programs are **always synchronous generators** (`function*`, never `async function*`). Waiting on asynchronous work is modeled as an effect (`AwaitEffect`, tag `"skein/Await"`).

### `promise`

Use `promise` to await a promise inside a program:

```ts
import { promise, program } from "@saunos/skein/effects";

const fetchStatus = program(function* (url: string) {
  const res = yield* promise((signal) => fetch(url, { signal }));
  return res.status;
});

const status = await fetchStatus.runAsync("https://example.com");
```

`promise` takes a **thunk** `(signal: AbortSignal) => T | PromiseLike<T>` rather than an already-created `Promise`:

- A raw `Promise` starts executing immediately on creation, so a test handler could never prevent the side effect.
- With a thunk, work starts only when the interpreter invokes it—`runAsync()` / `runAsyncWith()` invokes it (passing the run's `AbortSignal`), while a mock handler for `Await` does not.
- Thunks that don't need the signal can ignore the parameter: `promise(() => res.json())`.

#### Synchronous fast path

The thunk can also return the value itself, not a promise, when the answer is already there. Then the driver resumes the program at once, with no microtask. This is about 2 times faster than an await of a resolved promise (see `bench/README.md`). Use it with the non-waiting methods of the concurrency primitives, and wait only when you must:

```ts
import { EMPTY } from "@saunos/skein/concurrency";

const permit = yield* promise((signal) => sem.tryAcquire() ?? sem.acquire(signal));
yield* promise((signal) => queue.trySend(job) || queue.send(job, signal));
const next = yield* promise((signal) => {
  const now = queue.tryTake();
  return now === EMPTY ? queue.take(signal) : now;
});
```

- The thunk type is `(signal: AbortSignal) => T | PromiseLike<T>`. Any object with a `then` method counts as a promise.
- All other rules stay the same: an aborted signal skips the thunk, an abort inside the thunk wins, and a synchronous throw is thrown into the program.
- A loop whose awaits always take the fast path does not wait for other work. The driver therefore awaits one microtask after 1024 fast-path awaits in a row. To let timers and I/O run too, use `yieldEvery` (see `RunOptions`), which also counts fast-path awaits.

### `handleAsync` & `handleAllAsync`

Use `.handleAsync()` or `.handleAllAsync()` whenever a handler performs async work:

```ts
import { effect, program, resume } from "@saunos/skein/effects";

const Fetch = effect("Fetch")<string, Response>();

const loadUsers = program(function* () {
  const res = yield* Fetch("https://api.example.com/users");
  return yield* promise(() => res.json());
});

// Production: async handler receives (payload, signal)
const users = await loadUsers
  .handleAsync(Fetch, async (url, signal) =>
    resume(await fetch(url, { signal })),
  )
  .runAsync();

// Test: synchronous mock handler — no network, still runs under runAsync because of promise
const mocked = await loadUsers
  .handle(Fetch, () => resume(Response.json([{ id: 1 }])))
  .runAsync();
```

Rules for async handlers:

1. **Sync vs async separation**: `.handle()` / `.handleAll()` accept synchronous handlers only. Passing an async function is a compile-time type error, and returning a `PromiseLike` at runtime throws a `TypeError` (suppressing any unhandled rejection from the stray promise).
2. **Typestate enforcement**: `.handleAsync()` / `.handleAllAsync()` add `AwaitEffect` to the program's effect union, so `.run()` becomes a compile error—you must run with `.runAsync()` or `.runAsyncWith()`.
3. **Lazy invocation with `AbortSignal`**: Async handlers are yielded upward as an `Await` thunk. They receive the run's `AbortSignal` (or a non-aborting signal during shielded `finally` cleanup) and are **never invoked** if the signal has already aborted.
4. **Works in nested programs**: A nested program with an async handler yields the thunk up to the outermost `runAsync()` / `runAsyncWith()` driver.

> **Tip:** Prefer declaring a domain effect (like `Fetch`) and giving it an async handler in production and a sync mock in tests, rather than intercepting the global `Await` effect (which catches *every* `promise` and async handler in the program).

## Stateful Handlers

Handlers attached with `.handle()` / `.handleAll()` are plain closures, so any mutable variable they close over is shared across runs. When you want a reusable, referentially transparent `Program` whose stateful handlers start fresh on every run (and every `yield*` of a nested program), use `.handleWith()` or `.handleAsyncWith()`:

```ts
const Get = effect("Get")<void, number>();
const Put = effect("Put")<number>();

const inc = program(function* () {
  const n = yield* Get();
  yield* Put(n + 1);
  return yield* Get();
});

const runner = inc.handleWith(() => {
  let state = 10;
  return {
    Get: () => resume(state),
    Put: (next) => {
      state = next;
      return resume();
    },
  };
});

runner.run(); // 11
runner.run(); // 11 — fresh state on every run
```

For async stateful handlers (e.g. a per-run cache or connection pool), use `.handleAsyncWith(() => ({ ... }))`, which adds `AwaitEffect` just like `.handleAllAsync()`.
