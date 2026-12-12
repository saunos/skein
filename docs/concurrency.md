# Structured Concurrency

`@saunos/skein/concurrency` provides standalone structured concurrency built on standard `AbortSignal` and TC39 explicit resource management (`using` / `await using` and `AsyncDisposableStack`). It has no dependency on `@saunos/skein/effects` and can be used directly in plain `async`/`await` code.

## Core Principle

> **No task outlives the block that started it.**

Tasks are spawned into a `Scope`. When execution leaves an `await using scope = new Scope(...)` block—whether normally, via `return`, or via an exception—the scope unwinds every registered task, child scope, and resource in reverse order and waits for them all to finish. Lifetimes mirror lexical block structure, preventing orphaned promises, leaked timers, and dangling connections.

Cancellation is **cooperative**: each task receives an `AbortSignal` (`task.signal`) and passes it to blocking operations (`sleep`, `Channel.send`/`take`, `fetch`, etc.).

## `Scope`: Task Group + Resource Stack

A `Scope` owns an `AsyncDisposableStack`. Every task, child scope, resource, and cleanup callback registered on the scope is pushed onto that single stack.

```ts
import { Channel, Scope, sleep } from "@saunos/skein/concurrency";

{
  await using scope = new Scope("pipeline");

  const queue = new Channel<number>(10);
  const consumer = scope.spawn("consumer", async (task) => {
    for await (const value of queue.stream(task.signal)) {
      await processItem(value);
    }
  });
  scope.defer(() => consumer.settled); // 3. wait for consumer to drain
  scope.use(queue);                    // 2. close queue
  scope.spawn("producer", async (task) => { // 1. stop producer
    let i = 0;
    while (await queue.send(i++, task.signal)) {
      await sleep(5, task.signal);
    }
  });

  await sleep(100);
}
// Guaranteed here:
// 1. Producer stopped first (no more sends)
// 2. Queue closed second (buffered items still readable)
// 3. Consumer drained every buffered item and exited cleanly
```

### LIFO Unwinding = Shutdown Order

When `scope` disposes:

1. `scope.closing` becomes `true` immediately; any subsequent `spawn`, `use`, `adopt`, `defer`, or `child` throws an `Error`.
2. Entries are unwound **one at a time, in reverse (LIFO) registration order**:
   - A **task** entry cancels that task's signal and awaits `task.settled`. Tasks registered earlier stay alive until the unwind reaches them.
   - A **child scope** unwinds its own LIFO stack.
   - A **`use` / `adopt` / `defer`** entry disposes the resource or awaits the cleanup callback.
3. Once all entries have unwound, `scope.cancel()` is called so any code still holding `scope.signal` sees it as aborted.

### Registering Resources & Cleanups

`Scope` mirrors the `AsyncDisposableStack` API:

- `scope.use(resource)` — registers a `Disposable`, `AsyncDisposable`, `null`, or `undefined` and returns it.
- `scope.adopt(value, onDispose)` — registers a non-disposable value with a sync or async cleanup callback and returns `value`.
- `scope.defer(onDispose)` — registers a sync or async cleanup callback.
- `scope.child(name)` — creates a nested `Scope` whose signal aborts when the parent aborts, and pushes it onto the parent's stack.

### Task Lifecycle (`Task<T>` and `TaskHandle`)

`scope.spawn(name, body)` starts `body` **synchronously** (up to its first `await`) and returns a `Task<T>`:

- `task.name` — diagnostic name.
- `task.signal` — `AbortSignal.any([scope.signal, taskController.signal])`. Aborts when either the task itself or any enclosing scope is cancelled.
- `task.result` — `Promise<T>` resolving or rejecting with the body's outcome.
- `task.settled` — `Promise<void>` that resolves once the task ends, even if it rejected. Safe to pass to `scope.defer(() => task.settled)` without risking unhandled rejections.
- `task.cancel(reason?)` — cancels **only this task** without affecting siblings or the scope.
- `await task[Symbol.asyncDispose]()` — cancels the task and awaits `task.settled`.

When a spawned task finishes early, the scope clears its reference to the `Task` so long-lived scopes spawning many short tasks do not retain completed task objects or results.

### Failure & Cancellation Rules

- **Fail-fast**: If a task throws an error, the scope immediately records the first failure, cancels `scope.signal` (aborting all siblings and child scopes at once), and propagates the failure up to its parent scope.
- **No unhandled rejections**: `Scope.spawn` attaches a rejection handler to `task.result`, routing task failures through scope disposal instead of producing unhandled promise rejections.
- **Cancelled tasks are not failures**: If a task rejects with `CancelledError` **while `task.signal.aborted` is `true`**, the scope treats it as an orderly stop rather than a failure. An uncaught `CancelledError` thrown while `task.signal.aborted` is `false` (for example, from an unrelated inner timeout) *is* treated as a real task failure.
- **Single reporting across child scopes**: A child task failure propagates to the parent via `#fail`; when the parent later unwinds the child, it does not rethrow the same task failure twice, though child cleanup errors still propagate.
- **`SuppressedError` on cleanup failure**: If a cleanup step throws during disposal after a task already failed, disposal throws a `SuppressedError` following the `AsyncDisposableStack` convention:
  - `err.error` = cleanup error
  - `err.suppressed` = first task failure
- **Closed / cancelled scopes reject new work**: Calling `spawn` on a cancelled or closing scope throws immediately.

### Diagnostics: `snapshot()` and `formatSnapshot`

`scope.snapshot()` returns a plain object tree of what runs in the scope now: the tasks that have not settled and the child scopes that have not finished their unwind, each in start order. A task is `"cancelling"` when its signal has aborted but it has not settled yet. `task.waitingOn` is a free text label that you can set, to show what the task waits on:

```ts
import { Scope, formatSnapshot, sleep } from "@saunos/skein/concurrency";

await using server = new Scope("server");
server.spawn("accept", async (task) => {
  task.waitingOn = "socket accept";
  await sleep(10_000, task.signal);
});
const conn = server.child("conn-42");
conn.spawn("handler", (task) => sleep(10_000, task.signal));

console.log(formatSnapshot(server.snapshot()));
// scope "server" (open)
// ├─ task "accept" running, waiting on socket accept
// └─ scope "conn-42" (open)
//    └─ task "handler" running
```

`console.log(scope)` shows the same text, because `Scope` implements `Symbol.for("nodejs.util.inspect.custom")`. The snapshot is a plain object, so you can also send it as JSON (for example, from a debug endpoint).

## `Channel<T>`, `CLOSED` & `EMPTY`

`Channel<T>` is a bounded async FIFO queue (Go-style channel) with backpressure and `AbortSignal` cancellation.

```ts
import { CLOSED, Channel, EMPTY } from "@saunos/skein/concurrency";

using ch = new Channel<string>(4); // closes automatically at end of block

const ok = await ch.send("hello", signal); // waits if full; false if closed or aborted
const pushed = ch.trySend("world");        // never waits; false if full or closed

const item = await ch.take(signal);        // waits if empty; CLOSED if closed+drained or aborted
const now = ch.tryTake();                  // never waits; EMPTY if open and empty
if (item !== CLOSED) {
  console.log(item);
}
```

### Channel Guarantees

- **Capacity ≥ 1**: `new Channel(capacity)` throws a `RangeError` if `capacity < 1`.
- **Direct hand-off**: If a consumer is already blocked in `take()` when `send()` or `trySend()` is called, the value is handed directly to the oldest waiting consumer without touching the buffer.
- **Backpressure**: When `size === capacity`, `send()` suspends until a `take()` frees a slot, the channel closes, or `signal` aborts.
- **Graceful draining**: `close()` is idempotent. It immediately wakes blocked senders with `false` and blocked takers (on an empty buffer) with `CLOSED`, while letting consumers drain any values already in the buffer before `take()` returns `CLOSED`.
- **No lost values on abort**: If an abort races with an accepted hand-off, the value is not silently dropped; an aborted waiter removes itself cleanly from the queue.
- **Async iteration**:
  - `for await (const v of ch)` iterates until closed and drained.
  - `for await (const v of ch.stream(signal))` also stops cleanly when `signal` aborts.
- **Explicit disposal**: Implements `Disposable` (`[Symbol.dispose]()` calls `close()`), so `using ch = new Channel(n)` or `scope.use(ch)` closes it automatically.

## `Semaphore` & `Permit`

`Semaphore` is a counting semaphore. `new Semaphore(1)` is a mutex.

```ts
import { Semaphore } from "@saunos/skein/concurrency";

const pool = new Semaphore(4);

using permit = await pool.acquire(signal); // waits while all 4 are held
const maybe = pool.tryAcquire();           // never waits; undefined if none is free
```

### Semaphore Guarantees

- **Permits ≥ 1**: `new Semaphore(permits)` throws a `RangeError` if `permits` is not an integer ≥ 1.
- **FIFO and no barging**: Waiters get permits in arrival order. `release()` hands the permit directly to the oldest waiter, so `tryAcquire()` cannot take it first, and `tryAcquire()` returns `undefined` while there are waiters.
- **Throws, does not return a flag**: `acquire()` throws a `CancelledError` when `signal` aborts (`reason` = the abort reason) or the semaphore closes (`reason` = `Error("semaphore closed")`). A caller that ignored a flag would run without the lock, and a `using` declaration cannot check a flag. A `Scope` does not count `CancelledError` as a task failure.
- **No lost permits on abort**: If an abort races with a hand-off that was already granted, `acquire()` returns the permit. An aborted waiter removes itself from the queue.
- **Idempotent release**: `permit.release()` and `permit[Symbol.dispose]()` give the permit back once; more calls do nothing.
- **Close**: `close()` is idempotent. It rejects all waiters and later `acquire()` calls. Holders keep their permits and release them as usual. `using sem = new Semaphore(n)` or `scope.use(sem)` closes it automatically.

## `Watch<T>` & `WatchSubscription<T>`

`Watch<T>` holds one value that changes, and subscribers wait for the change. It is a "watch channel" (`tokio::sync::watch`) or a conflating broadcast.

```ts
import { CLOSED, Watch } from "@saunos/skein/concurrency";

using revision = new Watch(0);
using sub = revision.subscribe();

revision.set(1);
revision.set(2);
await sub.next(signal); // 2: the subscriber gets only the newest value
```

### Watch Guarantees

- **Conflation**: The watch keeps one value, not a queue. `set()` never waits, and a slow subscriber costs no memory. It misses intermediate values and gets the newest one.
- **Every `set` is a change**: `version` goes up on each `set()`, also when the new value is equal to the old one.
- **Subscribe sees the current value**: A new subscription counts the current value as seen, so its first `next()` waits for the next `set()`. Read `watch.value` to get the current value.
- **Drain, then `CLOSED`**: `close()` is idempotent and stops new values (`set()` returns `false`). A subscriber that did not see the last value gets it first, then `CLOSED`, the same rule as `Channel`. `value` stays readable after close.
- **Cancellation**: `next(signal)` returns `CLOSED` if `signal` aborts. The subscription stays usable for later calls.
- **Unsubscribe**: Disposing a subscription removes it (`subscribers` goes down) and wakes a pending `next()` with `CLOSED`.
- **One reader per subscription**: Do not call `next()` again before the last call resolves. Make one subscription for each reader.
- **Async iteration**: `for await (const v of sub)` and `sub.stream(signal)` read until `next()` returns `CLOSED`.

## Time: `Clock`, `systemClock` & `TestClock`

Code that waits for time can ask a `Clock` instead of calling `setTimeout` directly. Then a test can give a `TestClock` and move the time itself. A 5-minute timeout completes in a few milliseconds, and timers fire in a known order.

- A `Scope` has a `clock`: `new Scope(name, { clock })`. The default is `systemClock`. Child scopes and tasks get the clock of their scope, and a task sees it as `task.clock`.
- `TestClock.advance(ms)` fires the due timers in time order. After each timer it waits one event loop turn, so the woken code can set its next timer before the time moves on.
- Only code that gets the clock sees the virtual time. Global `setTimeout`, and `sleep` below, stay real.

```ts
const clock = new TestClock();
await using scope = new Scope("poller", { clock });
const polls: number[] = [];
scope.spawn("poll", async (task) => {
  while (await task.clock.sleep(60_000, task.signal)) polls.push(clock.now());
});
await clock.advance(5 * 60_000);
// polls: [60000, 120000, 180000, 240000, 300000]
```

## `AbortSignal` & Resource Helpers

### `sleep(ms, signal?)`

Waits `ms` milliseconds on `systemClock`, or resolves immediately if `signal` aborts first. **Never rejects.**

- Resolves `true` if the full duration elapsed.
- Resolves `false` if `signal` was already aborted or aborted before the timer fired (clearing the underlying timer).

```ts
while (await sleep(1000, task.signal)) {
  await poll();
}
```

### `onAbort(signal, fn)`

Registers a one-shot `abort` listener and returns a `Disposable` that removes it on disposal (a no-op if `signal` is `undefined`):

```ts
using _ = onAbort(signal, () => socket.destroy());
await waitForData(socket);
// Listener is automatically removed when leaving the block
```

### `hold(map, key, value)`

Inserts `key → value` into a `Map` for the lifetime of the enclosing block, deleting `key` on dispose only if `map.get(key) === value` (so it won't clobber a newer entry):

```ts
using _ = hold(activeConnections, conn.id, conn);
```
