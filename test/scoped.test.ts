import { describe, expect, test } from "bun:test";
import { CLOSED, Channel } from "../src/concurrency/channel.ts";
import { sleep } from "../src/concurrency/scope.ts";
import { child, defer, join, scoped, spawn, use } from "../src/concurrency/scoped.ts";
import { CancelledError, type Program, awaitP, effect, program, resume } from "../src/effect.ts";

const Log = effect("Log")<string>();
const Ask = effect("Ask")<void, number>();

/** A program that waits until its run is cancelled, then logs `stopped`. */
const waitForCancel = (name: string, log: string[]) =>
  program(function* () {
    try {
      yield* awaitP((signal) => sleep(10_000, signal));
    } finally {
      log.push(`${name} stopped`);
    }
  });

describe("scoped: the resource stack", () => {
  test("when the body returns, tasks, resources and cleanups unwind in reverse order", async () => {
    const log: string[] = [];
    const prog = scoped("test", {}, function* () {
      yield* spawn("a", waitForCancel("a", log));
      yield* defer(() => void log.push("deferred"));
      yield* use({ [Symbol.dispose]: () => void log.push("resource") });
      yield* spawn("b", waitForCancel("b", log));
      yield* awaitP(() => sleep(5));
      return "done";
    });
    expect(await prog.runAsync()).toBe("done");
    expect(log).toEqual(["b stopped", "resource", "deferred", "a stopped"]);
  });

  test("a graceful drain: stop the producer, close the queue, let the consumer read everything", async () => {
    const consumed: number[] = [];
    let produced = 0;
    const consume = (queue: Channel<number>) =>
      program(function* () {
        while (true) {
          // The signal of the task aborts only after the deferred wait below.
          const n = yield* awaitP((signal) => queue.take(signal));
          if (n === CLOSED) return;
          yield* awaitP(() => sleep(1));
          consumed.push(n);
        }
      });
    const produce = (queue: Channel<number>) =>
      program(function* () {
        // Count inside the thunk: if the abort wins the race in the same tick
        // as an accepted send, code after the yield* does not run.
        while (true) yield* awaitP((signal) => queue.send(produced, signal).then((ok) => ok && void produced++));
      });
    const prog = scoped("pipeline", {}, function* () {
      const queue = new Channel<number>(5);
      const consumer = yield* spawn("consumer", consume(queue));
      yield* defer(() => consumer.settled);
      yield* use(queue);
      yield* spawn("producer", produce(queue));
      yield* awaitP(() => sleep(20));
    });
    await prog.runAsync();
    expect(produced).toBeGreaterThan(5);
    expect(consumed).toEqual(Array.from({ length: produced }, (_, i) => i));
  });

  test("a closing scope refuses spawn: it throws at the yield*", async () => {
    let error: unknown;
    const prog = scoped("test", {}, function* () {
      yield* spawn(
        "spawner",
        program(function* () {
          try {
            yield* awaitP((signal) => sleep(10_000, signal));
          } finally {
            // The scope is unwinding: it refuses new tasks.
            try {
              yield* spawn("late", program(function* () {}));
            } catch (e) {
              error = e;
            }
          }
        }),
      );
    });
    await prog.runAsync();
    expect(String(error)).toMatch(/closing/);
  });

  test("join gives the result of a task", async () => {
    const prog = scoped("test", {}, function* () {
      const task = yield* spawn(
        "answer",
        program(function* () {
          yield* awaitP(() => sleep(1));
          return 42;
        }),
      );
      return yield* join(task);
    });
    expect(await prog.runAsync()).toBe(42);
  });
});

describe("scoped: failures and cancellation", () => {
  test("a failing task cancels its siblings and the body; the run rejects with the task error, quickly", async () => {
    const log: string[] = [];
    const prog = scoped("test", {}, function* () {
      yield* spawn("sibling", waitForCancel("sibling", log));
      yield* spawn(
        "boom",
        program(function* () {
          yield* awaitP(() => sleep(5));
          throw new Error("boom");
        }),
      );
      try {
        yield* awaitP((signal) => sleep(10_000, signal));
        log.push("unreachable");
      } finally {
        // The cleanup of the body is shielded: this await runs to the end.
        yield* awaitP((signal) => sleep(5, signal));
        log.push("body cleanup");
      }
    });
    const started = performance.now();
    const error = await prog.runAsync().catch((e) => e);
    expect(error).toBeInstanceOf(Error);
    expect(error).not.toBeInstanceOf(CancelledError);
    expect(error.message).toBe("boom");
    // Fail-fast: the sibling sees the abort at once, so the order of the two is not fixed.
    expect(log.toSorted()).toEqual(["body cleanup", "sibling stopped"]);
    expect(performance.now() - started).toBeLessThan(1000);
  });

  test("a cleanup error after a task failure gives a SuppressedError", async () => {
    const prog = scoped("test", {}, function* () {
      yield* defer(() => {
        throw new Error("cleanup");
      });
      yield* spawn(
        "boom",
        program(function* () {
          throw new Error("boom");
        }),
      );
      yield* awaitP((signal) => sleep(10_000, signal));
    });
    const error = await prog.runAsync().catch((e) => e);
    expect(error).toBeInstanceOf(SuppressedError);
    expect(error.error.message).toBe("cleanup");
    expect(error.suppressed.message).toBe("boom");
  });

  test("a run cancel stops all tasks at once and rejects with CancelledError", async () => {
    const log: string[] = [];
    let sawAbortTogether: boolean | undefined;
    const prog = scoped("test", {}, function* () {
      const a = yield* spawn("a", waitForCancel("a", log));
      const b = yield* spawn("b", waitForCancel("b", log));
      // The unwind stops b first; with a hard stop, a has already seen the abort.
      yield* defer(() => void (sawAbortTogether = a.signal.aborted && b.signal.aborted));
      yield* awaitP((signal) => sleep(10_000, signal));
    });
    const controller = new AbortController();
    setTimeout(() => controller.abort("shutdown"), 5);
    const started = performance.now();
    const error = await prog.runAsyncWith({ signal: controller.signal }).catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("shutdown");
    expect(sawAbortTogether).toBe(true);
    expect(log.toSorted()).toEqual(["a stopped", "b stopped"]);
    expect(performance.now() - started).toBeLessThan(1000);
  });

  test("a cancelled task is not a failure of the scope", async () => {
    const prog = scoped("test", {}, function* () {
      const task = yield* spawn("t", waitForCancel("t", []));
      task.cancel("not needed");
      const error = yield* awaitP(() => task.result.then(() => undefined, (e: unknown) => e));
      yield* awaitP(() => sleep(1));
      return error;
    });
    expect(await prog.runAsync()).toBeInstanceOf(CancelledError);
  });

  test("a nested scoped: its failure is an ordinary error that the outer body can catch", async () => {
    const inner = scoped("inner", {}, function* () {
      yield* spawn(
        "boom",
        program(function* () {
          throw new Error("inner boom");
        }),
      );
      yield* awaitP((signal) => sleep(10_000, signal));
    });
    const outer = scoped("outer", {}, function* () {
      try {
        yield* inner;
        return "unreachable";
      } catch (e) {
        return `caught ${(e as Error).message}`;
      }
    });
    expect(await outer.runAsync()).toBe("caught inner boom");
  });
});

describe("scoped: the handler table", () => {
  test("the body and spawned programs use the table; the program's own handlers come first", async () => {
    const logs: string[] = [];
    const worker = (name: string) =>
      program(function* () {
        yield* Log(`${name}: ${yield* Ask()}`);
      });
    const prog = scoped("test", { Log: (m) => (logs.push(m), resume()), Ask: () => resume(1) }, function* () {
      const a = yield* spawn("a", worker("a"));
      const b = yield* spawn("b", worker("b").handle(Ask, () => resume(2)));
      yield* join(a);
      yield* join(b);
      yield* Log(`body: ${yield* Ask()}`);
    });
    await prog.runAsync();
    expect(logs.toSorted()).toEqual(["a: 1", "b: 2", "body: 1"]);
  });

  test("a child handle spawns from outside code, and after the run it refuses work", async () => {
    const logs: string[] = [];
    let handle: { spawn: (name: string, p: any) => unknown } | undefined;
    const prog = scoped("test", { Log: (m) => (logs.push(m), resume()) }, function* () {
      const h = yield* child<ReturnType<typeof Log>>("requests");
      handle = h;
      // Outside code (a callback) spawns into the child scope.
      const task = h.spawn(
        "request",
        program(function* () {
          yield* Log("from the handle");
          return 7;
        }),
      );
      return yield* join(task);
    });
    expect(await prog.runAsync()).toBe(7);
    expect(logs).toEqual(["from the handle"]);
    expect(() => handle?.spawn("late", program(function* () {}))).toThrow(/closing/);
  });

  test("body effects that the table does not handle stay for outer handlers", async () => {
    const logs: string[] = [];
    const prog = scoped("test", { Ask: () => resume(3) }, function* () {
      yield* Log(`ask=${yield* Ask()}`);
    });
    await prog.handle(Log, (m) => (logs.push(m), resume())).runAsync();
    expect(logs).toEqual(["ask=3"]);
  });

  test("type-level checks", () => {
    const logs = program(function* () {
      yield* Log("x");
    });
    // A spawned program with an effect that the table does not handle does not compile.
    // @ts-expect-error — Log is not in the table, and a spawned program cannot reach outer handlers.
    scoped("t", {}, function* () {
      yield* spawn("logs", logs);
    });
    // With Log in the table it compiles.
    scoped("t", { Log: () => resume() }, function* () {
      yield* spawn("logs", logs);
    });

    // The result removes the scope effects and the table's effects, and adds Await.
    const p = scoped("t", { Ask: () => resume(1) }, function* () {
      yield* use(null);
      yield* Log(`${yield* Ask()}`);
      return 1;
    });
    type Left = EffectsOf<typeof p>["tag"];
    const left: Left[] = ["Log", "eff/Await"];
    // @ts-expect-error — Ask is handled by the table.
    const ask: Left = "Ask";
    // @ts-expect-error — the scope effects are handled by scoped.
    const use_: Left = "eff/scope/use";
    // @ts-expect-error — the program is async: run() needs E = never.
    () => p.handle(Log, () => resume()).run();
    const ok: () => Promise<number> = () => p.handle(Log, () => resume()).runAsync();
    void [left, ask, use_, ok];
  });
});

/** The effects that a program still needs. */
type EffectsOf<P> = P extends Program<infer E, any, any> ? E : never;
