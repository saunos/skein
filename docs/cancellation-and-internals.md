# Cancellation & Internals

This document covers the cancellation semantics of `runAsyncWith`, shielded cleanup, error suppression rules, and the internal protocols that make generator unwinding and cross-task effects work.

## Cancellation Semantics (`runAsyncWith`)

`prog.runAsyncWith({ signal }, ...args)` runs an async program with cooperative cancellation. `prog.runAsync(...args)` is equivalent to `prog.runAsyncWith({}, ...args)` using an internal `NEVER_ABORTED` signal.

### Lifecycle of a Cancelled Run

1. **Already aborted before start**: If `signal.aborted` is `true` when `runAsyncWith` is called, the generator body is **never started** and the returned promise rejects immediately with `new CancelledError(signal.reason)`.
2. **Racing awaits (`settleOrAbort`)**: Each `Await` effect (whether from `promise` or from an async handler) is executed via `settleOrAbort(thunk, activeSignal)`:
   - If `activeSignal.aborted` is already `true`, the thunk is **not called** and `{ kind: "aborted" }` is returned immediately.
   - Otherwise, `thunk(activeSignal)` is called. Then `activeSignal.aborted` is checked again, because the thunk can abort the signal while it runs, and no listener existed then. If it aborted, the result is `{ kind: "aborted" }`.
   - **Fast path**: if the thunk returned a value that is not a promise (not a thenable), the result is `{ kind: "next", value }`, **synchronously**. There is no listener and no race, and the driver does not `await`. See "Synchronous Fast Path" below.
   - Otherwise the promise is raced against `activeSignal`'s `"abort"` event. No code runs between the second check and `addEventListener`, so an abort cannot be lost.
   - The `"abort"` listener is removed in `.finally(...)` so long-lived signals never accumulate listeners across many awaits.
   - If the thunk throws synchronously, the result is `{ kind: "throw", value }` (thrown into the generator at `yield*`), synchronously.
   - If the signal wins the race, the abandoned promise still has `.then(...)` handlers attached inside `settleOrAbort`, so a late rejection never becomes an unhandled promise rejection.
3. **Unwinding & Shielded Cleanup**: When `settleOrAbort` returns `{ kind: "aborted" }`:
   - The driver records `stopped = { error: new CancelledError(signal.reason) }` and calls `it.return(undefined)`.
   - The generator enters its `finally` blocks.
   - Because `stopped` is now set, every subsequent `Await` yielded during unwinding is executed with `NEVER_ABORTED` instead of `signal`.
   - Cleanup awaits and cleanup async handlers therefore **run to completion** (shielded) and receive a non-aborting `AbortSignal`.
4. **Final rejection**: Once the generator finishes unwinding, `runAsyncWith` throws `stopped.error` (`CancelledError`).

Step 2 is one of two interrupt points. The other one is at each handled effect, below. Both lead to the same step 3.

### Synchronous Fast Path

`settleOrAbort` returns `Settled | Promise<Settled>`. The driver `await`s only a promise. When it gets a plain result, it resumes the program in the same JS task. That saves the microtask hop, the `Promise.race` and the abort listener of each await.

- **Microtask budget**: before the fast path, each await gave other promise callbacks a turn. After 1024 fast-path awaits in a row (`SYNC_AWAIT_BUDGET`), the driver awaits once (one microtask). This bounds the starvation of other tasks by a loop whose awaits always have their value.
- **`yieldEvery`**: fast-path awaits count toward `yieldEvery`, like handled effects, so that timers and I/O also get a turn.
- **`scoped`**: the Await handler of a `scoped` body is not an `async` function. It returns its `Control` synchronously when it can, so awaits in a `scoped` body also take the fast path. The public `AsyncHandler` type still requires a promise.

### Interrupt Points (`interruptAt`)

With `interruptAt: "effect"` (the default since 0.2.0), a run also stops at the next effect that a handler handles. With `interruptAt: "await"`, only step 2 above applies, and the code between two awaits cannot be interrupted.

- **Where the check is**: `perform` calls `checkpoint()` before a handler handles an effect. Only the frame that handles the effect checks, so each effect is checked once, not once for each frame that forwards it.
- **What it checks**: the signal of the current *interrupt slot* in the run context. Outside of a frame slot (see below), this is the slot of the run itself (`root`, with the run signal).
- **What it does**: if the signal has aborted, `perform` yields the internal effect `skein/Interrupt` with the slot as payload. Every frame forwards it, except the frame that owns the slot. When the run's own slot gets to the driver, the driver does step 3 with `new CancelledError(signal.reason)`.
- **No check while shielded**: while the driver unwinds (`shielded`), `checkpoint()` does nothing, so cleanup runs to the end.
- **User handlers cannot catch it**: a handler that is registered for `skein/Interrupt` is ignored.

#### Frame slots (`interruptibleBy`)

A frame can have its own interrupt signal (internal `Program.interruptibleBy(signal, onInterrupt)`). While the frame moves its program forward (the main loop of `iterate`), it puts its own slot in the run context, and restores the previous slot after the step (`stepInSlot`). If the signal of that slot has aborted at a handled effect, the `skein/Interrupt` goes up to this frame, and the frame cancels its program with the value of `onInterrupt()`. This is the same as a handler `cancel`: `finally` blocks run, `catch` blocks do not. The frame does not put its slot in the run context while its program unwinds, so the cleanup is not checked against the frame signal.

`scoped` uses a frame slot with `AbortSignal.any([runSignal, scope.signal])`, so that a task failure also stops a body that loops on sync effects. The cancel value is `INTERRUPTED`, the same as when the Await handler of the body sees the task failure.

**The stop of the run wins.** A frame signal such as the one of `scoped` usually also aborts when the run aborts. If the run signal has aborted, `checkpoint()` uses the run's own slot, not the frame slot. Only the driver shields the cleanup, so a stop of the whole run must go to the driver.

### Preemption (`yieldEvery`)

With `yieldEvery: n`, `checkpoint()` counts handled effects in the run context. After `n` effects, `perform` first yields an internal `Await` of a promise that resolves on `setImmediate`. That gives timers, I/O callbacks and other tasks a turn during a long loop of sync effects. The count is run-wide, and spawned tasks get the value of the run.

### `SuppressedError` Rules

Consistent with TC39 `DisposableStack` / `AsyncDisposableStack`, cleanup/secondary errors wrap the primary error in `SuppressedError(error, suppressed, message)`:

| Situation | `SuppressedError.error` | `SuppressedError.suppressed` |
| --- | --- | --- |
| `finally` throws after run cancellation in `runAsyncWith` | Cleanup error | `CancelledError` |
| `finally` throws after an unhandled effect stops `runAsyncWith` | Cleanup error | `UnhandledEffectError` |
| Cleanup entry throws during `Scope` disposal after a task failed | Cleanup error | First task error |
| `scoped` disposal fails with `S` after body already threw `B` (`B !== S`) | Scope error (`S`) | Body error (`B`) |

### `currentSignal()`

`currentSignal()` (exported from `src/effects/effect.ts`) is implemented as `promise((signal) => Promise.resolve(signal))`. It exposes the run's active `AbortSignal` to non-effect code:

- Under `runAsync()` (no signal) or inside a shielded `finally` block, it returns a signal that never aborts.
- Inside a `scoped` body, it returns the signal passed to the `scoped` run so outer aborts propagate into the scope.

## Generator Driver Architecture

Each `Program` instance wraps a generator function `body`, an immutable `Map<string, HandlerEntry>` of local handlers, optional `boundArgs` (from `.with()`), and optional `inherited` handlers (from `withHandlerEnv`).

### `iterate` → `perform` → `unwind`

```mermaid
flowchart TD
  A["iterate(args)<br/>create frame = Symbol('frame')"] --> B["step = it.next()"]
  B --> C{step.done?}
  C -- Yes --> D["done = true; return step.value"]
  C -- No --> E["outcome = yield* perform(step.value, frame)"]
  E --> F{outcome.kind}
  F -- cancel --> G["return outcome.value<br/>(triggers finally → unwind)"]
  F -- throw --> H["step = it.throw(outcome.value)"]
  F -- next --> I["step = it.next(outcome.value)"]
  H --> C
  I --> C
  G --> U["finally: if (!done) yield* unwind(it, frame)"]
```

Key mechanics inside `src/effects/effect.ts`:

- **Forwarding**: If `perform` finds no handler for `eff.tag` in `this.handlers` or `this.inherited`, it executes `yield eff`, delegating upward to an enclosing `Program` frame or the outermost `run` / `runAsyncWith` driver.
- **Lazy async handlers**: When a handler entry has `async: true`, `perform` yields `promise((signal) => entry.fn(eff.payload, signal))` rather than calling `entry.fn` immediately. That guarantees the outermost driver supplies the right `AbortSignal` (or `NEVER_ABORTED` during cleanup) and skips invocation if already aborted.
- **Unwinding nested `finally` blocks**: Inside `unwind(it, frame)`, calling `perform` is itself wrapped in `try { ...; yielded = false } finally { if (yielded) yield* this.unwind(it, frame) }`. If an outer driver abandons `perform` mid-cleanup (for example, an unhandled effect inside an inner `finally` block), outer `finally` blocks of `it` still get driven to completion.

### Run Context Register

Sync effects never reach the driver. Nested `Program` frames handle them in `perform`. So that `perform` and the program body can know which run drives them, the driver keeps a module-level register, `currentRun` (read with the internal `getCurrentRun()`).

- `run` and `runAsyncWith` each make one `RunContext` for each run: `signal`, `shielded`, `interruptAt`, `yieldEvery`, the effect count `ops`, the run's own interrupt slot `root`, and the current slot `interrupt`.
- The driver sets the register before each `next()` / `throw()` / `return()` call on the program and restores the previous value after it, also when the call throws (`enterRun`).
- This is correct because JS runs on one thread, and a generator runs only inside the call that resumes it. A run that starts inside another run (a sync `run()` in a handler, or a task that `spawn` starts) saves the outer value and restores it. Thus the register always holds the innermost run.
- `shielded` becomes `true` when the driver stops the program. It stays `true` while the `finally` blocks run.
- Outside a driver step the register is `undefined`. An example is an async handler after its first `await`.

The context is not passed as an argument, because a nested `yield* prog` enters `iterate([])` through `[Symbol.iterator]`, which takes no arguments. Also, one `Program` object can be in many runs.

## How `scoped` Shares Handlers & Routes Cross-Task Cancels

Spawned tasks run concurrently on independent `runAsyncWith` drivers rather than on the parent generator's call stack. Two internal effects in `src/effects/effect.ts` bridge this gap transparently:

### 1. Dynamic Handler Capture (`skein/CaptureHandlers`)

When `scoped` starts, it runs `yield* captureHandlers()`.

- The internal effect carries a mutable `Map<string, BoundHandler>` upward through every enclosing `Program.perform` frame until it reaches `run` / `runAsyncWith` (which resumes it with the populated map).
- Each enclosing `Program` adds its handlers paired with its per-run `frame = Symbol("frame")` token, **without overwriting** keys already present—so innermost enclosing handlers win.
- `scoped` filters out `skein/Await` and `skein/scope/*` so nested scopes do not leak each other's internal handlers.
- Both the scope body and every spawned task are wrapped with `withHandlerEnv(prog, env)`, giving them fallback access to `env` beneath their own `.handle()` handlers.

### 2. Cross-Task Cancel Routing (`skein/CancelFrame`)

Suppose an outer `Program` frame `F` attaches `.handle(Fail, (r) => cancel(r))` outside `scoped`, and a spawned task yields `Fail("boom")`:

```mermaid
sequenceDiagram
  participant Outer as Enclosing Frame F (.handle(Fail))
  participant Scoped as scoped() body & finally
  participant Scope as Scope
  participant Task as Spawned Task (runTask)

  Task->>Task: yield* Fail("boom")
  Note over Task: Handled via env entry bound to frame F → returns cancel("boom")
  Task->>Task: yield* cancelToFrame(F, "boom")
  Note over Task: catchExternalCancel catches skein/CancelFrame,<br/>unwinds task finally blocks, returns CancelToFrame(F, "boom")
  Task-->>Scope: runTask throws CancelToFrame(F, "boom")
  Scope->>Scope: #fail(CancelToFrame) → aborts scope.signal & siblings
  Scoped->>Scoped: awaitHandler sees scope.signal aborted → cancels body with INTERRUPTED
  Scoped->>Scope: finally: yield* disposeShielded(scope)
  Scope-->>Scoped: dispose rejects with CancelToFrame(F, "boom")
  Scoped->>Outer: yield* cancelToFrame(F, "boom")
  Note over Outer: Frame F matches req.frame === frame → returns cancel("boom")
```

This protocol guarantees:

- The task's `finally` blocks run (and its `catch` blocks are skipped).
- Every sibling task and scope resource unwinds in LIFO order before control returns to frame `F`.
- Intermediate `catch` blocks between `scoped` and frame `F` cannot accidentally swallow the cancel.
- If a nested `scoped` sits inside a spawned task, `CancelToFrame` bubbles cleanly out of both scopes to `F`.

### 3. Shielded Scope Disposal (`disposeShielded`)

Inside `scoped`'s `finally` block, `disposeShielded(scope)` starts `scope[Symbol.asyncDispose]()` once and awaits it with a two-stage pattern:

```ts
let outcome;
try {
  outcome = yield* promise(() => disposing);
} finally {
  if (!outcome) outcome = yield* promise(() => disposing);
}
```

If the outer run was **not** cancelled when the body ended, the first `promise` is an ordinary await (still raced against `runSignal`). If `runSignal` aborts *while* the scope is in the middle of disposing, `runAsyncWith` cancels the first await and invokes `return()`, entering the inner `finally` block—where the driver is now unwinding with the shield up (`NEVER_ABORTED`), so the second `promise` waits for the exact same `disposing` promise to finish cleanly.

## Type-Level Design Notes

- **Phantom `ResumeType` brand**: `Effect<Tag, Payload, Resume>` stores `readonly [ResumeType]?: Resume` using a `declare const unique symbol` so TypeScript preserves the resume type structurally without any runtime field.
- **Typestate `this:` gates**: `run(this: Program<never, R, Args>, ...)` and `runAsync(this: Program<AwaitEffect, R, Args>, ...)` use TypeScript's `this` parameter constraint to prevent running a program with unhandled effects.
- **Readable missing-`.with()` error**: `[Symbol.iterator]()` returns `IteratorOf<E, R, Args>`. When `[] extends Args` is false (required arguments remain), `IteratorOf` resolves to `{ readonly "call .with(...args) before yield*": Args }`, surfacing an instructive compile error at the `yield*` site.
- **Recursive `Spawned<E>`**: Extracts effects from `SpawnEffect<C, any>` and `ChildEffect<C>` recursively (`C | Spawned<C>`), terminating at programs that perform no further spawns.
- **`HandledTags<H>`**: Excludes optional/`undefined` keys in `handleAll({ ... })` / `handleAllAsync({ ... })` so `{ Log: undefined }` does not falsely mark `Log` as handled.
