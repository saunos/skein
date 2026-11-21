# @saunos/effects Documentation

`@saunos/effects` is a lightweight TypeScript library combining **algebraic effects on generators** with **structured concurrency** built on `AbortSignal` and explicit resource management (`using` / `await using`).

## Package Entry Points

The package exposes two entry points (plus `src/index.ts` re-exporting both internally):

| Import path | Purpose |
| --- | --- |
| `@saunos/effects/effects` | Algebraic effects (`effect`, `program`, `resume`, `cancel`, `promise`) and structured concurrency effects (`scoped`, `spawn`, `join`, `use`, `defer`, `child`). |
| `@saunos/effects/concurrency` | Standalone structured concurrency primitives: `Scope`, `Task`, bounded `Channel` / `CLOSED`, `sleep`, `onAbort`, `hold`, and `CancelledError`. |

### Dependency Direction

```mermaid
flowchart LR
  scope["concurrency/scope.ts<br/>(Scope, Task, CancelledError, sleep, onAbort, hold)"]
  channel["concurrency/channel.ts<br/>(Channel, CLOSED)"]
  effect["effects/effect.ts<br/>(effect, program, Program, promise, resume, cancel)"]
  scoped["effects/scoped.ts<br/>(scoped, spawn, join, use, defer, child)"]

  channel --> scope
  effect --> scope
  scoped --> effect
  scoped --> scope
```

`src/concurrency` has no dependency on `src/effects` and uses only standard Web/ES APIs (`AbortSignal`, `AbortController`, `AsyncDisposableStack`, `SuppressedError`, `Promise.withResolvers`).

## Guides & References

| Document | What it covers |
| --- | --- |
| [Algebraic Effects](./effects.md) | Declaring effects, writing generator programs, sync & async handlers, `resume` / `cancel`, arguments, nesting, and testing patterns. |
| [Structured Concurrency](./concurrency.md) | `Scope` as a LIFO task & resource stack, `Task`, fail-fast error propagation, bounded `Channel`, and `AbortSignal` helpers. |
| [Scoped Effects](./scoped.md) | Combining effects with structured concurrency via `scoped`, effect bubbling, handler inheritance, cross-task `cancel`, and `child` handles. |
| [Cancellation & Internals](./cancellation-and-internals.md) | `AbortSignal` racing, shielded cleanup, `SuppressedError` rules, generator unwinding, cross-task cancel routing, and type-level design. |
| [API Reference](./api.md) | Complete signatures and behavior for `@saunos/effects/effects` and `@saunos/effects/concurrency`. |
| [Interactive Visualizer](./vis/index.html) | Standalone browser visualization of effects, scopes, channels, and cancellation flows. |

## Quick Start

```sh
bun install
bun run build             # build dist/ (.js + .d.ts + sourcemaps)
bun test                  # run test suite
bun run typecheck         # tsc --noEmit
bun examples/basic.ts     # sync + async effect handlers
bun examples/pipeline.ts  # graceful producer/consumer shutdown with scoped
```

### Minimal Example

```ts
import { cancel, effect, program, resume } from "@saunos/effects/effects";

const Log = effect("Log")<string>();
const ReadConfig = effect("ReadConfig")<string, string>();
const Abort = effect("Abort")<string, never>();

const load = program(function* (path: string) {
  yield* Log(`reading ${path}`);
  const text = yield* ReadConfig(path);
  if (!text) yield* Abort("empty config");
  return text.trim();
});

// Synchronous interpretation (e.g. unit test)
const syncResult = load
  .handle(Log, () => resume())
  .handle(ReadConfig, () => resume("port = 8080\n"))
  .handle(Abort, (reason) => cancel(new Error(reason)))
  .run("app.toml");

// Asynchronous interpretation (e.g. production)
const asyncResult = await load
  .handleAll({
    Log: (msg) => (console.log(msg), resume()),
    Abort: (reason) => cancel(`aborted: ${reason}`),
  })
  .handleAsync(ReadConfig, async (path) =>
    resume(await Bun.file(path).text().catch(() => "")),
  )
  .runAsync("app.toml");
```
