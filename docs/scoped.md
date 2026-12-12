# Scoped Effects

`scoped` bridges algebraic effects (`@saunos/skein/effects`) with structured concurrency (`@saunos/skein/concurrency`). Instead of managing a `Scope` imperatively, a generator program yields scope operations (`spawn`, `join`, `use`, `defer`, `child`) as effects, and `scoped(name, body)` interprets them with a fresh `Scope` on each run.

## Overview

```ts
import { CLOSED, Channel, sleep } from "@saunos/skein/concurrency";
import {
  promise,
  defer,
  effect,
  program,
  resume,
  scoped,
  spawn,
  use,
} from "@saunos/skein/effects";

const Log = effect("Log")<string>();

const pipeline = scoped("pipeline", function* () {
  const queue = new Channel<number>(10);
  const consumer = yield* spawn("consumer", consume(queue));
  yield* defer(() => consumer.settled);        // 3. wait for consumer to drain
  yield* use(queue);                           // 2. close queue
  yield* spawn("producer", produce(queue));    // 1. stop producer

  yield* promise((signal) => sleep(50, signal));
  yield* Log("body done — unwinding scope");
  return consumer;
});
// Inferred type: Program<Effect<"Log", string, void> | AwaitEffect, Task<number[]>, []>

const consumer = await pipeline
  .handle(Log, (line) => (console.log(line), resume()))
  .runAsync();
```

Because `scoped` manages async scope disposal, the returned `Program` always includes `AwaitEffect` and must be run with `runAsync(...)` or `runAsyncWith(options, ...)`.

## Scope Effects

All seven helpers are exported from `@saunos/skein/effects`:

| Helper | Yields | Resumes with | Behavior |
| --- | --- | --- | --- |
| `spawn(prog)` / `spawn(name, prog)` | `SpawnEffect<E, R>` | `Task<R>` | Starts `prog` (must take 0 args—use `.with(...)` if needed) concurrently in the enclosing scope. `name` defaults to `"anonymous"`. Throws at the `yield*` if the scope is closing or cancelled. |
| `join(task)` | `AwaitEffect<R>` | `R` | Shorthand for `promise(() => task.result)`. Waits for `task` and returns its value or throws its error at the `yield*` site. |
| `use(resource)` | `UseEffect<T>` | `T` | Pushes a `Disposable` / `AsyncDisposable` (or `null`/`undefined`) onto the scope stack and returns it. |
| `acquire(make)` / `acquire(make, release)` | `AcquireEffect<T>` | `T` | Lazily runs `make(signal)` (sync or async) and registers the resource on the scope stack for LIFO disposal (`scope.use` for disposables, `scope.adopt` with `release` for arbitrary values). If cancelled mid-acquire, disposes the resource immediately. |
| `defer(fn)` | `DeferEffect` | `void` | Pushes a sync or async cleanup callback onto the scope stack. |
| `child<E>(name)` | `ChildEffect<E>` | `ScopeHandle<E>` | Creates a nested scope handle for non-effect imperative code (callbacks, event handlers, HTTP request handlers). |
| `scopeSnapshot()` | `ScopeSnapshotEffect` | `ScopeSnapshot` | The snapshot of the enclosing scope: running tasks, what each one waits on, and child scopes. See "Diagnostics" below. |

`scoped(body)` also accepts an omitted name—when omitted, it uses `body.name` if the generator is named, or `"anonymous"` otherwise.

## Effect Bubbling & Handler Inheritance

### Automatic Effect Bubbling

The type of `scoped(name, body)` (or `scoped(body)`) computes `ScopedEffects<E>`:

- Every effect yielded by `body`, **plus**
- Every effect yielded by any `Program` passed to `spawn(...)`, **plus**
- Every effect declared on `child<E>(name)` (recursively if spawned programs themselves spawn more tasks),
- **Minus** all internal scope effects (`skein/scope/*`), **plus** `AwaitEffect`.

If a spawned task yields `Log`, then `scoped(...)` requires a `Log` handler before `.runAsync()` will type-check.

### Shared Handlers & Precedence

When `scoped` starts, it dynamically captures all enclosing `.handle()` / `.handleAsync()` / `.handleAll()` / `.handleAllAsync()` handlers from the `scoped` program itself and any outer `Program` frames.

Both the scope body and every spawned task (including tasks spawned through `child` handles) use those captured handlers with standard lexical precedence:

1. **Task-local handlers first**: Handlers attached directly to a spawned program with `.handle()` / `.handleAsync()` always take precedence over enclosing handlers.
2. **Innermost enclosing handler next**: Among outer `Program` frames, the closest enclosing handler wins (shadowing outer ones).
3. **Async handler signals**: Enclosing `.handleAsync()` handlers invoked inside a spawned task receive that **task's** `AbortSignal` (or a shielded signal during `finally` cleanup). Cancelling one task aborts its in-flight async handler without affecting siblings.

### Program Arguments

`scoped` supports generator parameters just like `program`:

```ts
const fetchBoth = scoped(function* (a: string, b: string) {
  const t1 = yield* spawn(fetchOne.with(a));
  const t2 = yield* spawn(fetchOne.with(b));
  return [yield* join(t1), yield* join(t2)] as const;
});

await fetchBoth.handleAsync(Fetch, ...).runAsync("/u/1", "/u/2");
// Or nested in another program:
// yield* fetchBoth.with("/u/1", "/u/2");
```

## Cross-Task `cancel(value)`

If an enclosing handler attached outside `scoped` returns `cancel(value)` in response to an effect performed inside a **spawned task**:

1. The spawned task unwinds cleanly (its `finally` blocks run; its `catch` blocks are skipped).
2. The enclosing `Scope` aborts and unwinds all sibling tasks and resources in LIFO order.
3. The cancel routes cleanly back to the owning `.handle()` frame—skipping intermediate `catch` blocks—and that frame returns `value` as its result.

```ts
const Fail = effect("Fail")<string, never>();

const prog = scoped("work", function* () {
  yield* spawn("worker", program(function* () {
    yield* Fail("auth expired");
  }));
  yield* promise((signal) => sleep(10_000, signal));
  return "completed";
});

const out = await prog
  .handle(Fail, (reason) => cancel(`stopped: ${reason}`))
  .runAsync();
// out === "stopped: auth expired"
```

- A task-local `.handle(Fail, () => cancel(...))` cancels **only that task**, returning the cancel value as `task.result` without aborting the scope.
- If a cleanup step throws while unwinding after a cross-task cancel, the cleanup error is thrown directly (without exposing the internal cancel sentinel).

## Imperative Callbacks with `child<E>(name)`

Sometimes concurrent work must be spawned from outside a generator (for instance, inside an HTTP handler, WebSocket `onmessage`, or timer callback). Use `child<E>(name)` to obtain a `ScopeHandle<E>`:

```ts
const RequestEffect = effect("Log")<string>();

const server = scoped("server", function* () {
  const requests = yield* child<ReturnType<typeof RequestEffect>>("requests");

  // Imperative callback can spawn typed Programs into the child scope:
  const onRequest = (id: string) =>
    requests.spawn(`req-${id}`, handleRequest.with(id));

  // ... wire onRequest to server, wait for shutdown ...
});
```

`ScopeHandle<E>` provides:

- `name: string`
- `signal: AbortSignal`
- `spawn(program)` / `spawn(name, program)` — spawns a program whose effects are within `E | AwaitEffect | ScopeEffectOf<E>`, inheriting the enclosing handlers of `scoped`.
- `cancel(reason?)` — cancels the child scope without disposing it directly.

The parent `scoped` owns disposal of the child scope. Once the parent `scoped` finishes or begins closing, `handle.spawn(...)` throws.

## Failures, Interruption & Nested Scopes

- **Task failure interrupts the body**: When any spawned task fails, `scope.signal` aborts immediately. The body's awaits (and any enclosing async handlers running in the body) race `AbortSignal.any([runSignal, scope.signal])`, and the body frame checks the same signal at each handled effect. So the body stops at its current await or its next effect, runs its `finally` blocks shielded, unwinds the scope, and rejects with the task's error (not `CancelledError`). With `interruptAt: "await"`, only awaits stop the body.
- **Run options**: Spawned tasks (also in nested `scoped` blocks and through `child` handles) use the `interruptAt` and `yieldEvery` options of the run.
- **Body failure + scope failure**: If the body threw error `B` and scope disposal also failed with error `S` (and `B !== S`), `scoped` throws `SuppressedError(S, B, ...)`. If the body was merely interrupted by the task failure, the task error `S` is thrown directly.
- **Run cancellation**: Aborting the signal passed to `runAsyncWith({ signal })` cancels the `Scope` immediately (all tasks see the abort together), unwinds the scope via shielded disposal, and rejects with `CancelledError`.
- **Nested `scoped`**: A `scoped` program nested via `yield* innerScoped` behaves like any other program—if `innerScoped` fails, its error is thrown at the outer `yield*` site where the outer body can `try`/`catch` it without necessarily failing the outer scope.

## Diagnostics: What Does Each Task Wait On?

Each task that `scoped` spawns runs with an `onSuspend` hook, which keeps `task.waitingOn` up to date. So a snapshot of the scope shows what each task waits on now:

- the `label` of `promise(thunk, label)`, or `skein/Await` without a label;
- the tag of an effect that an async handler handles, for example `db/Query`;
- `skein/join("worker")` while a task waits in `join(worker)`;
- `skein/yield` during a `yieldEvery` turn.

Awaits on the synchronous fast path never wait, so they do not change the label.

```ts
const server = scoped("server", function* () {
  yield* spawn("accept", acceptLoop);
  const requests = yield* child("requests");
  debugEndpoint.onRequest(() => formatSnapshot(requests.snapshot())); // from outside code
  // ...
  const snap = yield* scopeSnapshot(); // from the body or a task
  yield* Log(formatSnapshot(snap));
});
```

`scopeSnapshot()` gives the snapshot of the scope that runs the program: the body or a task. `ScopeHandle.snapshot()` (from `child`) works from code that is not an effect, also after the scope closed. `formatSnapshot` comes from `@saunos/skein/concurrency`.

## Controlling Time in Tests

`yield* delay(ms)` waits on the clock of the run. Give a `TestClock` in `RunOptions.clock`, and the test moves the time with `advance`. `scoped` gives the clock of the run to its `Scope` and to every task, also in nested `scoped` programs. `yield* currentClock()` gives the clock to code that is not an effect.

```ts
const clock = new TestClock();
const done = scoped(function* () {
  const slow = yield* spawn("slow", program(function* () { yield* delay(300); return "slow"; }));
  const fast = yield* spawn("fast", program(function* () { yield* delay(100); return "fast"; }));
  return [yield* join(slow), yield* join(fast)];
}).runAsyncWith({ clock });
await clock.advance(300); // "fast" wakes at 100, "slow" at 300
await done; // ["slow", "fast"]
```

## Caveat: Recording Committed Work on Cancellation

As demonstrated in [`examples/pipeline.ts`](../examples/pipeline.ts), when an abort and a promise resolution occur in the same tick, the abort can win the race. Code after `yield* promise(...)` will then not execute even though the underlying operation succeeded.

Record state transitions that must stay in sync with the underlying side effect **inside the thunk**:

```ts
// Good: count only increments when send actually accepted the value, even if
// cancellation wins the race in the same tick.
yield* promise((signal) =>
  queue.send(stats.sent, signal).then((ok) => ok && void stats.sent++),
);
```
