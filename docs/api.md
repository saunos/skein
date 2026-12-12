# API Reference

## `@saunos/skein/effects`

Public exports from [`src/effects/index.ts`](../src/effects/index.ts).

### Declaring & Running Programs

#### `effect<const Tag extends string>(tag: Tag)`

Returns a generic factory `<Payload = void, Resume = void>() => EffectDef<Tag, Payload, Resume>`.

- Call the returned constructor to create an iterable `Effect<Tag, Payload, Resume>` for `yield*`.
- When `Payload` is `void`, the constructor takes zero arguments.
- `.tag` holds the literal `Tag`.

#### `program<E extends AnyEffect, R, Args extends unknown[]>(body)`

Wraps a generator function `(...args: Args) => Generator<E, R, unknown>` in an immutable `Program<E, R, Args>`. Effects `E`, return type `R`, and parameter tuple `Args` are all inferred.

#### `resume()` / `resume<T>(value: T)`

Returns `Resume<void>` or `Resume<T>`. Tells the driver to resume the suspended generator with `value`.

#### `cancel<C>(value: C)`

Returns `Cancel<C>`. Tells the driver to unwind the generator (running `finally` blocks) and return `value` as the frame's result, widening the program's return type to `R | C`.

#### `promise<T>(start: (signal: AbortSignal) => T | PromiseLike<T>, label?: string): AwaitEffect<T>`

Yields an `AwaitEffect<T>` (`tag: "skein/Await"`). Invoked lazily by `runAsync()` / `runAsyncWith()` with the run's `AbortSignal` (or a non-aborting signal during shielded cleanup). A thunk that returns a plain value takes the synchronous fast path. `label` names the wait for diagnostics (`RunOptions.onSuspend`, `TaskSnapshot.waitingOn`); the default is `skein/Await`.

#### `delay(ms: number)` and `currentClock()`

Generator functions; use them with `yield*`. `yield* delay(ms)` waits `ms` on the clock of the run (`RunOptions.clock`), as an await with the label `skein/delay(<ms>)`. An abort of the run stops the wait. `yield* currentClock()` returns that `Clock` (`systemClock` by default) without an await. Both read the clock when the program gets to them, so a task in `scoped` uses the clock of its own run.

### `Program<E, R, Args>`

Exported as `type Program` from `@saunos/skein/effects` (construct via `program(...)` or `scoped(...)`). Every builder method returns a new immutable `Program`.

| Method | Signature / Behavior |
| --- | --- |
| `.handle(def, handler)` | Attaches a synchronous handler `(payload) => Control<Resume, C>` for `def.tag`. Removes `def.tag` from `E` and widens `R` to `R \| C`. |
| `.handleAsync(def, handler)` | Attaches an async handler `(payload, signal) => PromiseLike<Control<Resume, C>>`. Removes `def.tag` from `E`, adds `AwaitEffect`, and widens `R` to `R \| C`. |
| `.handleAll(handlers)` | Attaches a record of synchronous handlers keyed by tag. Only non-`undefined` entries remove their tags from `E`. |
| `.handleAllAsync(handlers)` | Attaches a record of async handlers keyed by tag. Adds `AwaitEffect` if at least one handler is defined. |
| `.handleWith(makeHandlers)` | Attaches a per-run factory `() => Handlers<E>` called fresh on every run (and every nested `yield*`), keeping stateful synchronous handlers isolated per run. |
| `.handleAsyncWith(makeHandlers)` | Attaches a per-run factory `() => AsyncHandlers<E>` called fresh on every run. Adds `AwaitEffect` if at least one handler is defined. |
| `.with(...args)` | Binds `Args`, returning `Program<E, R, []>` (required before nesting with `yield*` or passing to `spawn` when arguments are non-optional). |
| `.run(...args)` | Requires `E = never`. Executes synchronously and returns `R`. Throws `UnhandledEffectError` if an effect escapes at runtime. |
| `.runAsync(...args)` | Requires `E ⊆ AwaitEffect`. Executes asynchronously and returns `Promise<R>`. Equivalent to `runAsyncWith({}, ...args)`. |
| `.runAsyncWith(options, ...args)` | Requires `E ⊆ AwaitEffect`. Options: see `RunOptions` below. Stops at the next effect after `signal` aborts, races awaits against `signal`, shields `finally` cleanup, and rejects with `CancelledError` (or `SuppressedError` if cleanup also throws). |
| `[Symbol.iterator]()` | Available when `[] extends Args`. Allows nesting via `yield* subProgram`. |

### `RunOptions`

| Field | Default | Description |
| --- | --- | --- |
| `signal?: AbortSignal` | none (never aborts) | Aborting it cancels the run. |
| `interruptAt?: "await" \| "effect"` | `"effect"` | `"effect"`: the run stops at the next await or the next handled effect after the signal aborts. `"await"`: only at the next await (the behavior before 0.2.0). |
| `yieldEvery?: number` | `0` | Give the event loop a turn (`setImmediate`) after this many handled effects. `0` means never. Must be an integer >= 0. Throws `RangeError` otherwise. |
| `onSuspend?: (label: string \| undefined) => void` | none | Diagnostics hook: called with a label when the driver starts to wait on a promise, and with `undefined` when the wait ends. Not called on the synchronous fast path. Its errors are ignored. |
| `clock?: Clock` | `systemClock` | The time source of the run, for `delay` and `currentClock`. `scoped` gives it to its `Scope`. Give a `TestClock` to control time in tests. |

`scoped` tasks use the `interruptAt`, `yieldEvery` and `clock` of the run, and their own `onSuspend`, which keeps `Task.waitingOn` up to date. Cleanup after a stop runs to the end in both modes.

Wait labels: the `label` of `promise`, else `skein/Await`; the tag of an effect that an async handler handles (for example `db/Query`); `skein/join("<task name>")` for `join`; `skein/scope/dispose` while `scoped` waits for its scope to unwind; `skein/yield` for a `yieldEvery` turn.

### Scope Effects

| Function | Signature | Description |
| --- | --- | --- |
| `scoped` | `scoped<E, R, Args>(body)` / `scoped<E, R, Args>(name: string, body)` → `Program<ScopedEffects<E>, R, Args>` | Runs `body` inside a fresh `Scope`, interpreting scope effects and sharing enclosing handlers with spawned tasks. When `name` is omitted, defaults to `body.name \|\| "anonymous"`. |
| `spawn` | `spawn<E, R>(program: Program<E, R, []>)` / `spawn<E, R>(name: string, program: Program<E, R, []>)` → `SpawnEffect<E, R>` | Starts `program` concurrently in the enclosing scope; resumes with `Task<R>`. When `name` is omitted, defaults to `"anonymous"`. |
| `join` | `join<R>(task: Task<R>): AwaitEffect<R>` | Waits for `task.result`; resumes with `R` or throws the task's error. |
| `use` | `use<T extends AsyncDisposable \| Disposable \| null \| undefined>(resource: T): UseEffect<T>` | Pushes `resource` onto the scope's LIFO disposal stack; resumes with `resource`. |
| `acquire` | `acquire(make)` / `acquire(make, release)` → `AcquireEffect<T>` | Lazily runs `make(signal)` (sync or async) and registers the resource on the scope stack (`use` for disposables, `adopt` with `release` for arbitrary resources). Disposes immediately if cancelled mid-acquire. |
| `defer` | `defer(onDispose: () => PromiseLike<void> \| void): DeferEffect` | Pushes a cleanup callback onto the scope's LIFO disposal stack; resumes with `void`. |
| `child` | `child<E extends AnyEffect = never>(name: string): ChildEffect<E>` | Creates a nested child scope for imperative code; resumes with `ScopeHandle<E>`. |
| `scopeSnapshot` | `scopeSnapshot(): ScopeSnapshotEffect` | Resumes with the `ScopeSnapshot` of the enclosing scope (see `Scope.snapshot`). |

### Exported Types (`@saunos/skein/effects`)

- `Program<E, R, Args>`
- `SpawnRequest<E, R>` — `{ readonly name: string; readonly program: Program<E, R, []> }`
- `SpawnEffect<E, R>` — `Effect<"skein/scope/spawn", SpawnRequest<E, R>, Task<R>>`
- `UseEffect<T>` — `Effect<"skein/scope/use", T, T>`
- `AcquireRequest<T>` — `{ readonly make: (signal: AbortSignal) => PromiseLike<T> | T; readonly release?: (resource: T) => PromiseLike<void> | void }`
- `AcquireEffect<T>` — `Effect<"skein/scope/acquire", AcquireRequest<T>, T>`
- `DeferEffect` — `Effect<"skein/scope/defer", () => PromiseLike<void> | void, void>`
- `ChildEffect<E>` — `Effect<"skein/scope/child", string, ScopeHandle<E>>`
- `ScopeSnapshotEffect` — `Effect<"skein/scope/snapshot", void, ScopeSnapshot>`
- `ScopeEffectOf<E>` — union of scope effects bounded to `E`
- `ScopeEffect` — `ScopeEffectOf<any>`
- `ScopeHandle<E>` — `{ readonly name: string; readonly signal: AbortSignal; spawn<R>(program: Program<E | AwaitEffect | ScopeEffectOf<E>, R, []>): Task<R>; spawn<R>(name: string, program: Program<E | AwaitEffect | ScopeEffectOf<E>, R, []>): Task<R>; cancel(reason?: unknown): void; snapshot(): ScopeSnapshot }`

---

## `@saunos/skein/concurrency`

Public exports from [`src/concurrency/index.ts`](../src/concurrency/index.ts).

### `Scope` (`implements AsyncDisposable`)

`new Scope(name: string, options?: ScopeOptions | Scope)`

`ScopeOptions` is `{ readonly parent?: Scope; readonly clock?: Clock }`. The default clock is the clock of `parent`, else `systemClock`. A `Scope` as the second argument is the older form of `{ parent }`. Prefer `parent.child(name)`: it also puts the child on the stack of the parent.

| Member | Type / Signature | Description |
| --- | --- | --- |
| `name` | `readonly string` | Diagnostic scope name. |
| `signal` | `readonly AbortSignal` | Aborts on `cancel()`, task failure, parent abort, or end of unwind. |
| `clock` | `readonly Clock` | The time source. Tasks and child scopes get the same clock. |
| `closing` | `get closing(): boolean` | `true` once disposal begins; prevents new registrations. |
| `spawn(name, body)` | `<T>(name: string, body: (task: TaskHandle) => Promise<T>) => Task<T>` | Starts `body` synchronously and pushes the task onto the stack. Throws if closing or cancelled. |
| `use(resource)` | `<T extends AsyncDisposable \| Disposable \| null \| undefined>(resource: T) => T` | Pushes a disposable onto the stack and returns it. |
| `adopt(value, onDispose)` | `<T>(value: T, onDispose: (value: T) => PromiseLike<void> \| void) => T` | Registers a value with a custom cleanup function and returns it. |
| `defer(onDispose)` | `(onDispose: () => PromiseLike<void> \| void) => void` | Registers a cleanup function on the stack. |
| `child(name)` | `(name: string) => Scope` | Creates a linked child scope and pushes it onto the stack. |
| `cancel(reason?)` | `(reason?: unknown) => void` | Aborts `this.signal` (and all tasks/child scopes). |
| `snapshot()` | `() => ScopeSnapshot` | A tree of the tasks that have not settled and the child scopes that have not finished their unwind, in start order. For diagnostics. |
| `[Symbol.for("nodejs.util.inspect.custom")]()` | `() => string` | `console.log(scope)` in Bun and Node shows `formatSnapshot(scope.snapshot())`. |
| `[Symbol.asyncDispose]()` | `() => Promise<void>` | Unwinds the stack in LIFO order, then rethrows the first task failure (or `SuppressedError` if cleanup also failed). |

### `Task<T>` (`implements TaskHandle, AsyncDisposable`) & `TaskHandle`

`TaskHandle` exposes `{ readonly name: string; readonly signal: AbortSignal; readonly clock: Clock; cancel(reason?: unknown): void; waitingOn: string | undefined }`. `clock` is the clock of the scope: wait with `task.clock.sleep(ms, task.signal)`. `waitingOn` is a free text label of what the task waits on now, for `Scope.snapshot`. Plain async code can set it. Effect tasks of `scoped` set it automatically.

`Task<T>` adds:

- `readonly result: Promise<T>` — settles with the task body's return value or error.
- `readonly settled: Promise<void>` — always resolves once the task ends (never rejects).
- `[Symbol.asyncDispose](): Promise<void>` — cancels the task and awaits `settled`.

### `Clock`, `systemClock` & `TestClock`

`Clock` is `{ now(): number; sleep(ms: number, signal?: AbortSignal): Promise<boolean> }`. `sleep` resolves `true` after `ms`, or `false` when `signal` aborts first. It never rejects. Only differences between two `now()` values are meaningful.

- `systemClock`: `performance.now()` and `setTimeout`.
- `new TestClock(start = 0)`: virtual time that moves only on `advance`.

| Member | Type / Signature | Description |
| --- | --- | --- |
| `now()` | `() => number` | The virtual time. |
| `sleep(ms, signal?)` | `(ms: number, signal?: AbortSignal) => Promise<boolean>` | Adds a timer at `now() + ms`. An abort removes it and resolves `false`. |
| `pending` | `get pending(): number` | The number of sleeps that wait now. |
| `advance(ms)` | `(ms: number) => Promise<void>` | Moves the time by `ms` and fires each due timer in time order (registration order for the same time). Before each timer, `now()` is the time of that timer. After each timer it waits one event loop turn, so that the woken code can set its next timer. Timers set inside the window also fire. Throws `RangeError` if `ms < 0`. |

### `Channel<T>` (`implements Disposable, AsyncIterable<T>`), `CLOSED` & `EMPTY`

`new Channel<T>(capacity: number)` (throws `RangeError` if `capacity < 1`).

| Member | Type / Signature | Description |
| --- | --- | --- |
| `CLOSED` | `unique symbol` | Sentinel returned by `take()` when closed and drained, or aborted. |
| `EMPTY` | `unique symbol` | Sentinel returned by `tryTake()` when no value is there now and the channel is still open. |
| `capacity` | `readonly number` | Maximum buffered items. |
| `size` | `get size(): number` | Current number of buffered items. |
| `closed` | `get closed(): boolean` | Whether `close()` has been called. |
| `trySend(value)` | `(value: T) => boolean` | Non-blocking send; returns `false` if full or closed. |
| `send(value, signal?)` | `(value: T, signal?: AbortSignal) => Promise<boolean>` | Waits for space; returns `false` if closed or `signal` aborts. |
| `tryTake()` | `() => T \| typeof CLOSED \| typeof EMPTY` | Non-blocking take; returns `EMPTY` if open and empty, `CLOSED` if closed and drained. Admits a waiting sender when it frees a slot. |
| `take(signal?)` | `(signal?: AbortSignal) => Promise<T \| typeof CLOSED>` | Waits for an item; returns `CLOSED` if closed+drained or aborted. |
| `stream(signal?)` | `(signal?: AbortSignal) => AsyncGenerator<T, void, undefined>` | Async generator yielding items until closed+drained or aborted. |
| `[Symbol.asyncIterator]()` | `() => AsyncIterator<T>` | Alias for `stream()`. |
| `close()` | `() => void` | Idempotent. Wakes blocked senders (`false`) and empty-buffer takers (`CLOSED`); buffered items remain readable. |
| `[Symbol.dispose]()` | `() => void` | Calls `close()`. |

### Helpers & Errors

| Export | Signature | Description |
| --- | --- | --- |
| `sleep` | `sleep(ms: number, signal?: AbortSignal): Promise<boolean>` | `systemClock.sleep`: resolves `true` after `ms`, or `false` immediately on abort. Never rejects. Use `task.clock.sleep` for code that a test must control. |
| `onAbort` | `onAbort(signal: AbortSignal \| undefined, fn: () => void): Disposable` | Adds a `{ once: true }` abort listener; disposing removes it. |
| `hold` | `hold<K, V>(map: Map<K, V>, key: K, value: V): Disposable` | Sets `map.set(key, value)` and deletes `key` on dispose if unchanged. |
| `CancelledError` | `class CancelledError extends Error` (`readonly reason?: unknown`, `name = "CancelledError"`) | Error thrown when a run stops due to `AbortSignal` cancellation. |
| `formatSnapshot` | `formatSnapshot(snapshot: ScopeSnapshot): string` | An indented text tree of a snapshot, for logs. Names are quoted as JSON strings. |

### Snapshot Types

- `ScopeSnapshot` — `{ readonly name: string; readonly closing: boolean; readonly cancelled: boolean; readonly tasks: readonly TaskSnapshot[]; readonly children: readonly ScopeSnapshot[] }`
- `TaskSnapshot` — `{ readonly name: string; readonly state: "running" | "cancelling"; readonly waitingOn?: string }`. `"cancelling"`: the signal of the task has aborted, but the task has not settled.

---

## Other exports of `@saunos/skein/effects`

- `Await: { readonly tag: "skein/Await" }` — effect tag token for intercepting all awaits via `.handle(Await, ...)`.
- `currentSignal(): AwaitEffect<AbortSignal>` — reads the active run's `AbortSignal`.
- `UnhandledEffectError` — `Error` subclass with `readonly effect: AnyEffect`, thrown when an unhandled effect escapes `.run()` or `.runAsync*()`.
- Types: `Effect`, `AnyEffect`, `EffectDef`, `PayloadOf`, `ResumeOf`, `Resume`, `Cancel`, `Control`, `AwaitEffect`, `Handler`, `AsyncHandler`, `Handlers`, `AsyncHandlers`, `RunOptions`.

`Handlers<E>` and `AsyncHandlers<E>` have optional keys. `handleAll()` and `handleAllAsync()` remove an effect from the program's type only when its handler is definitely present, so for a complete table of handlers use `Required<AsyncHandlers<E>>`.
