# @saunos/skein

TypeScript utilities for Bun. The package has two entry points:

| import path                 | contents                                                                                              |
| --------------------------- | ----------------------------------------------------------------------------------------------------- |
| `@saunos/skein/effects`     | Algebraic effects on generators. A program yields effects, and handlers resume or cancel the program. |
| `@saunos/skein/concurrency` | Structured concurrency: task scopes, bounded channels, semaphores, watches and `AbortSignal` helpers. |

`concurrency` imports nothing. `effects` imports `concurrency`, because the Scope effects (`scoped`, `spawn`, ...) run on a `Scope`. `bun run build` compiles the source with `tsc` into `dist`, and the exports point to `dist`.

```sh
bun install
bun test
bun run typecheck   # tsc 7.1 beta
bun run example     # examples/basic.ts
bun examples/pipeline.ts  # Scope effects: a graceful producer/consumer shutdown
```

An example app that uses both entry points is in the sibling directory `../eff-app`.

## Effects

A tiny prototype of algebraic effects for TypeScript, modelled on [corophage](https://corophage.rs/). Programs are generators that `yield*` effects. Handlers decide what each effect means, and either `resume` the program with a value or `cancel` it.

```ts
const Ask = effect("Ask")<string, number>(); // payload string, resumes with number
const Log = effect("Log")<string>(); // resumes with void

const prog = program(function* () {
  const age = yield* Ask("age?");
  yield* Log(`age is ${age}`);
  return age * 2;
}); // Program<Ask | Log, number>

prog
  .handle(Ask, () => resume(21))
  .handle(Log, (m) => (console.log(m), resume()))
  .run(); // 42; .run() is a type error until every effect is handled
```

- `cancel(x)` aborts the program, runs its `finally` blocks, and makes `run()` return `x`. The result type widens to `R | X`. A `finally` block can perform effects too (log, await). The same handlers handle them.
- `handleAll({ Tag: handler, ... })` attaches several handlers at once.
- If a handler throws, the error is thrown inside the program at the `yield*` site.
- A partially handled program is iterable. `yield* sub` inside another program forwards `sub`'s unhandled effects to the outer handlers.

### Arguments

Generator parameters become program arguments. Attach handlers once, then give the arguments when you run it:

```ts
const askTwice = program(function* (q: string, times: number) { ... })
  .handle(Ask, (q) => resume(q.length)); // Program<Log, number, [q: string, times: number]>

askTwice.handle(Log, ...).run("abc", 2);

// nesting: bind the arguments with .with(), then yield*
const parent = program(function* (who: string) {
  return yield* askTwice.with(who, 2);   // Log flows up into parent's effects
});
```

`yield* askTwice` without `.with()` is a compile error. Programs whose parameters are all optional can be nested directly.

### Async

Programs are always sync generators. Waiting on a promise is itself an effect, `Await`:

```ts
const prog = program(function* () {
  const res = yield* promise(() => fetch(url)); // Response
  return res.status;
});
await prog.runAsync(); // really awaits
prog.handle(Await, () => resume(fakeResponse)).run(); // or mock it; fetch is never called
```

- `promise` takes a function that starts the work, not a promise. A promise would already be running when the effect is performed. With a function, the work starts only if the interpreter calls it: `runAsync()` does, a mock doesn't.
- `runAsync()` interprets `Await` effects. A rejected promise is thrown inside the program at the `yield*` site.
- Use `.handleAsync(Def, async (payload, signal) => ...)` (or `.handleAllAsync({ ... })`) for async handlers. `.handle()` / `.handleAll()` are synchronous only. An async handler adds `AwaitEffect` to the program's type, so `.run()` is a compile error and only `runAsync()` / `runAsyncWith()` is allowed.
- Async handlers are invoked lazily through an `Await` thunk: they receive the run's `AbortSignal` (or a never-aborting signal while unwinding) and are not started if the signal has already aborted.
- Nested programs can have async handlers. The thunk is yielded upward as an `Await` effect, and the outermost `runAsync()` / `runAsyncWith()` runs and awaits it.

`.handle(Await, ...)` catches _every_ await in the program. To intercept one specific operation, declare a named effect for it, and give it an async handler in production:

```ts
const Fetch = effect("Fetch")<string, Response>();

const prog = program(function* () {
  const res = yield* Fetch("https://api/users"); // what to do, not a running promise
  return yield* promise(() => res.json()); // a plain await, not intercepted
});

prog
  .handleAsync(Fetch, async (url, signal) =>
    resume(await fetch(url, { signal })),
  )
  .runAsync(); // production
prog.handle(Fetch, () => resume(Response.json([]))).runAsync(); // test: no network
```

### Cancellation

`runAsyncWith({ signal }, ...args)` is `runAsync` that you can cancel. `runAsync(...args)` is the same with no signal.

```ts
const prog = program(function* () {
  try {
    const res = yield* promise((signal) => fetch(url, { signal })); // the thunk gets the signal of the run
    return res.status;
  } finally {
    yield* promise(() => flushLogs()); // shielded: runs to the end, also after an abort
  }
});

await prog.runAsyncWith({ signal: AbortSignal.timeout(1000) }); // rejects with CancelledError on timeout
```

- The run stops at the next effect after the signal aborts: at the next await, or at the next effect that a handler handles. A loop of sync effects thus stops at once. Each await also races the signal: if the signal aborts first, the driver stops waiting. In both cases the driver calls `return()` on the program, and the promise rejects with `CancelledError`. Its `reason` is the abort reason.
- `interruptAt: "await"` keeps the behavior before 0.2.0: the run stops only at an await, and the code between two awaits cannot be interrupted.
- `yieldEvery: n` gives the event loop a turn after every `n` handled effects, so that timers, I/O and other tasks can run during a long loop of sync effects. The default is `0` (never).
- The thunk of `promise` gets the signal of the run, so the work can stop too. A thunk with no parameter also works.
- A thunk can also return the value itself, not a promise, when the answer is already there (`sem.tryAcquire() ?? sem.acquire(signal)`). The program then resumes at once, without a microtask. See "Synchronous fast path" in `docs/effects.md`.
- Cleanup is shielded. While the program unwinds, its awaits run to the end and are not raced. Their thunks get a signal that never aborts.
- If a `finally` block throws during the unwind, the promise rejects with a `SuppressedError`: `error` is the cleanup error, `suppressed` is the `CancelledError`.
- If the signal has already aborted, the body does not start.
- `currentSignal()` gives the signal of the run to code that is not an effect: `const signal = yield* currentSignal()`.
- If the abort and the end of the work come in the same tick, the abort can win. Then the code after the `yield*` does not run, although the work is done. Work that must be recorded (for example, "this value was sent") records it inside the thunk.

## Concurrency

Structured concurrency for TypeScript, on top of `AbortSignal` and explicit resource management (`using` and `await using`).

The rule of structured concurrency: a task cannot live longer than the block that started it. Trio calls this a "nursery". Kotlin has `coroutineScope`, and Java has `StructuredTaskScope`.

### Scope

A `Scope` is a task group and a resource stack in one object. It owns an `AsyncDisposableStack`. Each task, child scope and resource that you give to the scope goes onto that stack. When you leave a block that has `await using scope`, the scope unwinds the stack in reverse order, one entry at a time:

- For a task, it cancels the task and waits for the task to stop.
- For a resource, it disposes the resource.

```ts
import { Channel, Scope, sleep } from "@saunos/skein/concurrency";

{
  await using scope = new Scope("pipeline");
  const queue = new Channel<Job>(100);
  const consumer = scope.spawn("consumer", (task) => drain(queue, task.signal));
  scope.defer(() => consumer.settled); // 3. wait until the consumer drains the queue
  scope.use(queue); // 2. close the queue
  scope.spawn("producer", (task) => produce(queue, task.signal)); // 1. stop the producer
  await untilShutdown();
} // here, the producer is stopped, the queue is closed and drained, and the consumer is finished
```

The registration order is the shutdown order. A task that the unwind has not reached yet continues to run. Thus, in the example, the consumer reads all the values in the queue before it stops.

- `scope.use(resource)`, `scope.adopt(value, fn)` and `scope.defer(fn)` work as they do on an `AsyncDisposableStack`.
- `task.settled` resolves when the task stops, also if the task fails. It never rejects, so you can give it to `scope.defer`.
- If a task throws an error (other than `CancelledError`), the scope cancels its signal immediately, and all tasks see the abort at the same time. Disposal of the scope then throws the first error again. If a cleanup step also throws an error, disposal throws a `SuppressedError`: `error` is the cleanup error and `suppressed` is the task error.
- `scope.child(name)` makes a nested scope and puts it on the stack. The parent cancels the child, and an error in the child cancels the parent.
- `task.cancel()` cancels one task. The scope continues.
- After disposal starts, the scope does not accept new tasks or resources.
- Cancellation is cooperative. Give `task.signal` to each operation that can wait.

### Scope effects

A program can ask for scope operations as effects. `scoped(name, body)` interprets them with a new `Scope` for each run:

```ts
import {
  Channel,
  defer,
  scoped,
  sleep,
  spawn,
  use,
} from "@saunos/skein/concurrency";
import { promise, resume } from "@saunos/skein/effects";

const pipeline = scoped("pipeline", function* () {
  const queue = new Channel<number>(10);
  const consumer = yield* spawn("consumer", consume(queue)); // consume(queue) is a Program
  yield* defer(() => consumer.settled); // 3. wait until the consumer drains the queue
  yield* use(queue); // 2. close the queue
  yield* spawn("producer", produce(queue)); // 1. stop the producer
  yield* promise((signal) => sleep(1000, signal));
}); // Program<Log | AwaitEffect, void>

await pipeline
  .handle(Log, (m) => (console.log(m), resume()))
  .runAsyncWith({ signal });
```

| Effect                 | Gives back       | What it does                                                                                                                                                |
| ---------------------- | ---------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `spawn(name, program)` | `Task<R>`        | Starts `program` as a task of the scope.                                                                                                                    |
| `join(task)`           | `R`              | Waits for the task, and gives its result.                                                                                                                   |
| `use(resource)`        | the resource     | Puts the resource on the stack of the scope.                                                                                                                |
| `defer(fn)`            | nothing          | Puts a cleanup step on the stack.                                                                                                                           |
| `child<E>(name)`       | `ScopeHandle<E>` | Makes a nested scope for code that is not an effect (a callback). The handle can `spawn` and `cancel`, but not dispose. After the run, it refuses new work. |

The rules:

- Effects of spawned programs (and `child<E>()` handles) bubble out into the result type of `scoped` alongside the body's own effects. Handlers attached with `.handle()` / `.handleAsync()` (or `.handleAll()` / `.handleAllAsync()`) on `scoped`—or on any enclosing `Program`—are shared with both the body and every spawned task (a spawned task's own handlers still run first). Async handlers receive the task's or scope's `AbortSignal`, so in-flight handler work is notified on cancellation.
- If an enclosing handler returns `cancel(value)` inside a spawned task, the scope aborts and unwinds all siblings and resources, and the cancel routes cleanly back to the owning `.handle()` frame.
- When the body ends, the scope unwinds its stack in reverse order, as a `Scope` does. A `scoped` program is therefore async: run it with `runAsync` or `runAsyncWith`.
- If a task fails, the scope aborts. The body stops at its next await or its next handled effect, its cleanup runs (shielded), the scope unwinds, and the run fails with the error of the task (not with `CancelledError`).
- Tasks use the `interruptAt`, `yieldEvery` and `clock` options of the run.
- `yield* delay(ms)` waits on the clock of the run. Give `runAsyncWith({ clock: new TestClock() })` and call `clock.advance(ms)` to control time in tests.
- `yield* scopeSnapshot()` (or `handle.snapshot()` on a `child` handle) shows the running tasks and what each one waits on. `formatSnapshot` makes a text tree of it, and `console.log(scope)` prints the same tree for a plain `Scope`.
- A cancel of the run is a hard stop. All tasks see the abort at the same time. Then the scope unwinds, and the run rejects with `CancelledError`.
- A task that ends with `CancelledError` after being cancelled is not a failure of the scope. A task that is stopped does not return a value: its `result` rejects with `CancelledError`.

See `examples/pipeline.ts` for a complete graceful shutdown.

### Channel

A `Channel<T>` is a bounded async FIFO queue, similar to a Go channel.

- `send(value, signal?)` waits while the queue is full. This gives backpressure. It returns `false` if the channel closes or the signal aborts.
- `take(signal?)` waits while the queue is empty. It returns `CLOSED` after the channel closes and is empty, or if the signal aborts.
- `trySend(value)` does not wait. It returns `false` if the queue is full.
- `close()` stops new values. Consumers can still read the values in the buffer.
- `for await (const value of channel)` reads until the channel is closed and empty.
- `using channel = new Channel(n)` closes the channel at the end of the block.

### Semaphore

A `Semaphore` lets at most `permits` holders run at the same time. `new Semaphore(1)` is a mutex.

```ts
const lock = new Semaphore(1);
{
  using _ = await lock.acquire(signal);
  await writeTransaction();
} // the permit goes back here, also if the block throws
```

- `acquire(signal?)` waits for a permit. It throws `CancelledError` if the signal aborts or the semaphore closes first.
- `tryAcquire()` does not wait. It returns `undefined` if no permit is free.
- Waiters get permits in FIFO order. A release gives the permit directly to the oldest waiter.
- `release()` and dispose of a permit are idempotent.
- `close()` makes waiters and later calls of `acquire` throw. Holders keep their permits.

### Watch

A `Watch<T>` holds one value that changes. Each subscriber waits for the next change and then gets the newest value. A slow subscriber does not get the values between (this is "conflation"), so `set` never waits. Prior art: `tokio::sync::watch`.

```ts
using revision = new Watch(0);
using changes = revision.subscribe();
for await (const value of changes.stream(signal)) render(value);
// somewhere else: revision.set(revision.value + 1);
```

- `set(value)` replaces the value and wakes all subscribers. It returns `false` after `close()`.
- `subscribe()` counts the current value as seen. Read `watch.value` for it.
- `next(signal?)` returns the newest value after a change. It returns `CLOSED` after the watch closes and the subscriber has the last value, after dispose, or if the signal aborts.
- Dispose a subscription to unsubscribe.

### Helpers

- `sleep(ms, signal?)` returns `true` after `ms`. It returns `false` immediately when the signal aborts. It never rejects.
- `onAbort(signal, fn)` adds an abort listener. Dispose the result to remove the listener.
- `hold(map, key, value)` adds an entry to a `Map`. Dispose the result to remove the entry.
