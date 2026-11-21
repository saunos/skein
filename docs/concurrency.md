# Structured Concurrency

`@saunos/effects/concurrency` provides standalone structured concurrency built on standard `AbortSignal` and TC39 explicit resource management (`using` / `await using` and `AsyncDisposableStack`). It has no dependency on `@saunos/effects/effects` and can be used directly in plain `async`/`await` code.

## Core Principle

> **No task outlives the block that started it.**

Tasks are spawned into a `Scope`. When execution leaves an `await using scope = new Scope(...)` block—whether normally, via `return`, or via an exception—the scope unwinds every registered task, child scope, and resource in reverse order and waits for them all to finish. Lifetimes mirror lexical block structure, preventing orphaned promises, leaked timers, and dangling connections.

Cancellation is **cooperative**: each task receives an `AbortSignal` (`task.signal`) and passes it to blocking operations (`sleep`, `Channel.send`/`take`, `fetch`, etc.).

## `Scope`: Task Group + Resource Stack

A `Scope` owns an `AsyncDisposableStack`. Every task, child scope, resource, and cleanup callback registered on the scope is pushed onto that single stack.

```ts
import { Channel, Scope, sleep } from "@saunos/effects/concurrency";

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

## `Channel<T>` & `CLOSED`

`Channel<T>` is a bounded async FIFO queue (Go-style channel) with backpressure and `AbortSignal` cancellation.

```ts
import { CLOSED, Channel } from "@saunos/effects/concurrency";

using ch = new Channel<string>(4); // closes automatically at end of block

const ok = await ch.send("hello", signal); // waits if full; false if closed or aborted
const pushed = ch.trySend("world");        // never waits; false if full or closed

const item = await ch.take(signal);        // waits if empty; CLOSED if closed+drained or aborted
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

## `AbortSignal` & Resource Helpers

### `sleep(ms, signal?)`

Waits `ms` milliseconds, or resolves immediately if `signal` aborts first. **Never rejects.**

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
