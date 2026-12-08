import { describe, expect, test } from "bun:test";
import { CLOSED, Channel } from "../src/concurrency/channel.ts";
import { CancelledError, sleep } from "../src/concurrency/scope.ts";
import {
  type Program,
  acquire,
  promise,
  cancel,
  child,
  defer,
  effect,
  join,
  program,
  resume,
  scoped,
  spawn,
  use,
} from "../src/effects/index.ts";

const Log = effect("Log")<string>();
const Ask = effect("Ask")<void, number>();
const Fail = effect("Fail")<string, never>();

/** A program that waits until its run is cancelled, then logs `stopped`. */
const waitForCancel = (name: string, log: string[]) =>
  program(function* () {
    try {
      yield* promise((signal) => sleep(10_000, signal));
    } finally {
      log.push(`${name} stopped`);
    }
  });

describe("scoped: the resource stack", () => {
  test("when the body returns, tasks, resources and cleanups unwind in reverse order", async () => {
    const log: string[] = [];
    const prog = scoped("test", function* () {
      yield* spawn("a", waitForCancel("a", log));
      yield* defer(() => void log.push("deferred"));
      yield* use({ [Symbol.dispose]: () => void log.push("resource") });
      yield* spawn("b", waitForCancel("b", log));
      yield* promise(() => sleep(5));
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
          const n = yield* promise((signal) => queue.take(signal));
          if (n === CLOSED) return;
          yield* promise(() => sleep(1));
          consumed.push(n);
        }
      });
    const produce = (queue: Channel<number>) =>
      program(function* () {
        // Count inside the thunk: if the abort wins the race in the same tick
        // as an accepted send, code after the yield* does not run.
        while (true)
          yield* promise((signal) =>
            queue.send(produced, signal).then((ok) => ok && void produced++),
          );
      });
    const prog = scoped("pipeline", function* () {
      const queue = new Channel<number>(5);
      const consumer = yield* spawn("consumer", consume(queue));
      yield* defer(() => consumer.settled);
      yield* use(queue);
      yield* spawn("producer", produce(queue));
      yield* promise(() => sleep(20));
    });
    await prog.runAsync();
    expect(produced).toBeGreaterThan(5);
    expect(consumed).toEqual(Array.from({ length: produced }, (_, i) => i));
  });

  test("a closing scope refuses spawn: it throws at the yield*", async () => {
    let error: unknown;
    const prog = scoped("test", function* () {
      yield* spawn(
        "spawner",
        program(function* () {
          try {
            yield* promise((signal) => sleep(10_000, signal));
          } finally {
            // The scope is unwinding: it refuses new tasks.
            try {
              yield* spawn(
                "late",
                program(function* () {}),
              );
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
    const prog = scoped("test", function* () {
      const task = yield* spawn(
        "answer",
        program(function* () {
          yield* promise(() => sleep(1));
          return 42;
        }),
      );
      return yield* join(task);
    });
    expect(await prog.runAsync()).toBe(42);
  });

  test("scoped supports program arguments via runAsync and .with()", async () => {
    const logs: string[] = [];
    const run = scoped("args", function* (label: string, n: number) {
      const t = yield* spawn(
        "worker",
        program(function* () {
          yield* Log(`${label}:${n}`);
          return n * 2;
        }),
      );
      return yield* join(t);
    });
    expect(
      await run.handle(Log, (m) => (logs.push(m), resume())).runAsync("a", 3),
    ).toBe(6);

    const outer = program(function* () {
      return yield* run.with("b", 5);
    });
    expect(
      await outer.handle(Log, (m) => (logs.push(m), resume())).runAsync(),
    ).toBe(10);
    expect(logs).toEqual(["a:3", "b:5"]);
  });
});

describe("scoped: failures and cancellation", () => {
  test("an abort inside an await thunk of the body stops the run (regression)", async () => {
    const log: string[] = [];
    const controller = new AbortController();
    const prog = scoped("test", function* () {
      yield* spawn("sibling", waitForCancel("sibling", log));
      // The thunk aborts the run synchronously, and its work never settles.
      yield* promise(() => {
        controller.abort("inside");
        return new Promise<never>(() => {});
      });
    });
    const error = await Promise.race([
      prog.runAsyncWith({ signal: controller.signal }).catch((e) => e),
      Bun.sleep(1000).then(() => new Error("did not settle within 1000 ms")),
    ]);
    expect(error).toBeInstanceOf(CancelledError);
    expect(log).toEqual(["sibling stopped"]);
  });

  test("a failing task cancels its siblings and the body; the run rejects with the task error, quickly", async () => {
    const log: string[] = [];
    const prog = scoped("test", function* () {
      yield* spawn("sibling", waitForCancel("sibling", log));
      yield* spawn(
        "boom",
        program(function* () {
          yield* promise(() => sleep(5));
          throw new Error("boom");
        }),
      );
      try {
        yield* promise((signal) => sleep(10_000, signal));
        log.push("unreachable");
      } finally {
        // The cleanup of the body is shielded: this await runs to the end.
        yield* promise((signal) => sleep(5, signal));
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

  test("a failing task interrupts the body and aborts its in-flight async handler's signal", async () => {
    const Fetch = effect("Fetch")<string, string>();
    const log: string[] = [];
    let handlerSignal: AbortSignal | undefined;
    let handlerStopped = false;
    const prog = scoped("test", function* () {
      yield* spawn(
        "boom",
        program(function* () {
          yield* promise(() => sleep(5));
          throw new Error("task boom");
        }),
      );
      try {
        yield* Fetch("slow");
        log.push("unreachable");
      } finally {
        log.push("body cleanup");
      }
    });
    const started = performance.now();
    const error = await prog
      .handleAsync(Fetch, async (_url, signal) => {
        handlerSignal = signal;
        await sleep(10_000, signal);
        handlerStopped = true;
        return resume("late");
      })
      .runAsync()
      .catch((e) => e);
    expect(error).toBeInstanceOf(Error);
    expect(error.message).toBe("task boom");
    expect(log).toEqual(["body cleanup"]);
    expect(handlerSignal?.aborted).toBe(true);
    expect(performance.now() - started).toBeLessThan(1000);
    await sleep(1);
    expect(handlerStopped).toBe(true);
  });

  test("a cleanup error after a task failure gives a SuppressedError", async () => {
    const prog = scoped("test", function* () {
      yield* defer(() => {
        throw new Error("cleanup");
      });
      yield* spawn(
        "boom",
        program(function* () {
          throw new Error("boom");
        }),
      );
      yield* promise((signal) => sleep(10_000, signal));
    });
    const error = await prog.runAsync().catch((e) => e);
    expect(error).toBeInstanceOf(SuppressedError);
    expect(error.error.message).toBe("cleanup");
    expect(error.suppressed.message).toBe("boom");
  });

  test("a run cancel stops all tasks at once and rejects with CancelledError", async () => {
    const log: string[] = [];
    let sawAbortTogether: boolean | undefined;
    const prog = scoped("test", function* () {
      const a = yield* spawn("a", waitForCancel("a", log));
      const b = yield* spawn("b", waitForCancel("b", log));
      // The unwind stops b first; with a hard stop, a has already seen the abort.
      yield* defer(
        () => void (sawAbortTogether = a.signal.aborted && b.signal.aborted),
      );
      yield* promise((signal) => sleep(10_000, signal));
    });
    const controller = new AbortController();
    setTimeout(() => controller.abort("shutdown"), 5);
    const started = performance.now();
    const error = await prog
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("shutdown");
    expect(sawAbortTogether).toBe(true);
    expect(log.toSorted()).toEqual(["a stopped", "b stopped"]);
    expect(performance.now() - started).toBeLessThan(1000);
  });

  test("aborting synchronously before an await does not start the work or leak rejections", async () => {
    const controller = new AbortController();
    let started = false;
    const log: string[] = [];
    const prog = scoped("test", function* () {
      controller.abort("sync");
      try {
        yield* promise(() => {
          started = true;
          return Promise.reject(new Error("should never run"));
        });
      } finally {
        yield* promise(() => sleep(1));
        log.push("cleanup");
      }
    });
    const error = await prog
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("sync");
    expect(started).toBe(false);
    expect(log).toEqual(["cleanup"]);
  });

  test("a cancelled task is not a failure of the scope", async () => {
    const prog = scoped("test", function* () {
      const task = yield* spawn("t", waitForCancel("t", []));
      task.cancel("not needed");
      const error = yield* promise(() =>
        task.result.then(
          () => undefined,
          (e: unknown) => e,
        ),
      );
      yield* promise(() => sleep(1));
      return error;
    });
    expect(await prog.runAsync()).toBeInstanceOf(CancelledError);
  });

  test("a body-thrown CancelledError is preserved in SuppressedError if scope also fails", async () => {
    const prog = scoped("test", function* () {
      yield* defer(() => {
        throw new Error("cleanup");
      });
      throw new CancelledError("own timeout");
    });
    const error = await prog.runAsync().catch((e) => e);
    expect(error).toBeInstanceOf(SuppressedError);
    expect(error.error.message).toBe("cleanup");
    expect(error.suppressed).toBeInstanceOf(CancelledError);
    expect(error.suppressed.reason).toBe("own timeout");
  });

  test("a nested scoped: its failure is an ordinary error that the outer body can catch", async () => {
    const inner = scoped("inner", function* () {
      yield* spawn(
        "boom",
        program(function* () {
          throw new Error("inner boom");
        }),
      );
      yield* promise((signal) => sleep(10_000, signal));
    });
    const outer = scoped("outer", function* () {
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

describe("scoped: handlers via .handle()", () => {
  test("the body and spawned programs inherit .handle() handlers; a program's own handlers come first", async () => {
    const logs: string[] = [];
    const worker = (name: string) =>
      program(function* () {
        yield* Log(`${name}: ${yield* Ask()}`);
      });
    const prog = scoped("test", function* () {
      const a = yield* spawn("a", worker("a"));
      const b = yield* spawn(
        "b",
        worker("b").handle(Ask, () => resume(2)),
      );
      yield* join(a);
      yield* join(b);
      yield* Log(`body: ${yield* Ask()}`);
    });
    await prog
      .handle(Log, (m) => (logs.push(m), resume()))
      .handle(Ask, () => resume(1))
      .runAsync();
    expect(logs.toSorted()).toEqual(["a: 1", "b: 2", "body: 1"]);
  });

  test("handlers attached to an outer program reach spawned tasks, with innermost shadowing", async () => {
    const logs: string[] = [];
    const inner = scoped("inner", function* () {
      const t = yield* spawn(
        "worker",
        program(function* () {
          yield* Log(`ask=${yield* Ask()}`);
        }),
      );
      yield* join(t);
    }).handle(Ask, () => resume(10));

    const outer = program(function* () {
      yield* inner;
      yield* Log(`outer=${yield* Ask()}`);
    });

    await outer
      .handle(Log, (m) => (logs.push(m), resume()))
      .handle(Ask, () => resume(99))
      .runAsync();
    expect(logs).toEqual(["ask=10", "outer=99"]);
  });

  test("async handlers attached via .handleAsync() work inside spawned tasks", async () => {
    const logs: string[] = [];
    const prog = scoped("test", function* () {
      const t = yield* spawn(
        "worker",
        program(function* () {
          const n = yield* Ask();
          yield* Log(`got ${n}`);
          return n;
        }),
      );
      return yield* join(t);
    });
    const result = await prog
      .handleAsync(Ask, async () => {
        await sleep(5);
        return resume(42);
      })
      .handle(Log, (m) => (logs.push(m), resume()))
      .runAsync();
    expect(result).toBe(42);
    expect(logs).toEqual(["got 42"]);
  });

  test("scope termination aborts the AbortSignal of an in-flight async handler in a spawned task", async () => {
    const Fetch = effect("Fetch")<string, string>();
    const aborted: string[] = [];
    const prog = scoped("test", function* () {
      yield* spawn(
        "worker",
        program(function* () {
          yield* Fetch("slow");
        }),
      );
      yield* promise(() => sleep(5));
      return "done";
    });
    const result = await prog
      .handleAsync(Fetch, async (url, signal) => {
        const finished = await sleep(10_000, signal);
        if (!finished) aborted.push(url);
        return resume("late");
      })
      .runAsync();
    expect(result).toBe("done");
    await sleep(1);
    expect(aborted).toEqual(["slow"]);
  });

  test("cancelling a single task aborts its in-flight async handler without affecting siblings", async () => {
    const Fetch = effect("Fetch")<string, string>();
    let cancelledSignal: AbortSignal | undefined;
    let siblingAbortedDuringWork: boolean | undefined;
    const prog = scoped("test", function* () {
      const a = yield* spawn(
        "a",
        program(function* () {
          return yield* Fetch("a");
        }),
      );
      const b = yield* spawn(
        "b",
        program(function* () {
          return yield* Fetch("b");
        }),
      );
      yield* promise(() => sleep(2));
      a.cancel("drop a");
      return yield* join(b);
    });
    const result = await prog
      .handleAsync(Fetch, async (url, signal) => {
        if (url === "a") {
          cancelledSignal = signal;
          await sleep(10_000, signal);
          return resume("late");
        }
        await sleep(10, signal);
        siblingAbortedDuringWork = signal.aborted;
        return resume("ok-b");
      })
      .runAsync();
    expect(result).toBe("ok-b");
    expect(cancelledSignal?.aborted).toBe(true);
    expect(cancelledSignal?.reason).toBe("drop a");
    expect(siblingAbortedDuringWork).toBe(false);
  });

  test("async handlers in task and body finally blocks receive a shielded signal during scope termination", async () => {
    const Flush = effect("Flush")<string>();
    const flushed: Array<{ label: string; aborted: boolean }> = [];
    const prog = scoped("test", function* () {
      yield* spawn(
        "worker",
        program(function* () {
          try {
            yield* promise((signal) => sleep(10_000, signal));
          } finally {
            yield* Flush("worker");
          }
        }),
      );
      try {
        yield* promise((signal) => sleep(10_000, signal));
      } finally {
        yield* Flush("body");
      }
    });
    const controller = new AbortController();
    setTimeout(() => controller.abort("shutdown"), 5);
    const error = await prog
      .handleAsync(Flush, async (label, signal) => {
        await sleep(5, signal);
        flushed.push({ label, aborted: signal.aborted });
        return resume();
      })
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(flushed.toSorted((a, b) => a.label.localeCompare(b.label))).toEqual([
      { label: "body", aborted: false },
      { label: "worker", aborted: false },
    ]);
  });

  test("sync abort before an async handler in scoped body never invokes the handler", async () => {
    const Fetch = effect("Fetch")<string, string>();
    const controller = new AbortController();
    let started = false;
    const log: string[] = [];
    const prog = scoped("test", function* () {
      controller.abort("sync");
      try {
        yield* Fetch("never");
      } finally {
        yield* promise(() => sleep(1));
        log.push("cleanup");
      }
    });
    const error = await prog
      .handleAsync(Fetch, async () => {
        started = true;
        return resume("nope");
      })
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("sync");
    expect(started).toBe(false);
    expect(log).toEqual(["cleanup"]);
  });

  test("a child handle spawns from outside code, inherits .handle() handlers, and refuses work after the run", async () => {
    const logs: string[] = [];
    let handle: { spawn: (name: string, p: any) => unknown } | undefined;
    const prog = scoped("test", function* () {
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
    expect(
      await prog.handle(Log, (m) => (logs.push(m), resume())).runAsync(),
    ).toBe(7);
    expect(logs).toEqual(["from the handle"]);
    expect(() =>
      handle?.spawn(
        "late",
        program(function* () {}),
      ),
    ).toThrow(/closing/);
  });

  test("cancel() from an enclosing .handle() inside a spawned task unwinds the scope and returns the cancel value", async () => {
    const log: string[] = [];
    const worker = program(function* () {
      try {
        yield* promise(() => sleep(5));
        yield* Fail("db down");
        return 42;
      } catch {
        log.push("worker catch (must not run)");
        return -1;
      } finally {
        log.push("worker finally");
      }
    });

    const inner = scoped("test", function* () {
      yield* spawn("sibling", waitForCancel("sibling", log));
      yield* defer(() => void log.push("deferred"));
      const t = yield* spawn("worker", worker);
      try {
        const n: number = yield* join(t);
        return n + 1;
      } catch {
        log.push("body catch (must not run)");
        return -1;
      } finally {
        log.push("body finally");
      }
    });

    const outer = program(function* () {
      try {
        return yield* inner;
      } catch {
        log.push("outer catch (must not run)");
        return -1;
      } finally {
        log.push("outer finally");
      }
    });

    const result: number | string = await outer
      .handle(Fail, (msg) => cancel(`failed: ${msg}`))
      .runAsync();
    expect(result).toBe("failed: db down");
    expect(log).not.toContain("worker catch (must not run)");
    expect(log).not.toContain("body catch (must not run)");
    expect(log).not.toContain("outer catch (must not run)");
    expect(log).toContain("worker finally");
    expect(log).toContain("body finally");
    expect(log).toContain("sibling stopped");
    expect(log).toContain("deferred");
    expect(log.at(-1)).toBe("outer finally");
  });

  test("cancel() routes out of a nested scoped inside a spawned task, while local .handle() cancels only locally", async () => {
    const localWorker = scoped("nested", function* () {
      const t = yield* spawn(
        "gc",
        program(function* () {
          yield* Fail("local");
          return 1;
        }),
      );
      return yield* join(t);
    }).handle(Fail, (m) => cancel(`local:${m}`));

    const outerCancelWorker = scoped("nested-outer", function* () {
      const t = yield* spawn(
        "gc",
        program(function* () {
          yield* Fail("escaped");
          return 1;
        }),
      );
      return yield* join(t);
    });

    const prog1 = scoped("outer", function* () {
      const t = yield* spawn("local", localWorker);
      return yield* join(t);
    });
    expect(await prog1.runAsync()).toBe("local:local");

    const prog2 = scoped("outer", function* () {
      const t = yield* spawn("esc", outerCancelWorker);
      return yield* join(t);
    });
    expect(
      await prog2.handle(Fail, (m) => cancel(`outer:${m}`)).runAsync(),
    ).toBe("outer:escaped");
  });

  test("cleanup error after a cross-task cancel reports the cleanup error directly", async () => {
    const prog = scoped("test", function* () {
      yield* defer(() => {
        throw new Error("cleanup boom");
      });
      yield* spawn(
        "w",
        program(function* () {
          yield* Fail("stop");
        }),
      );
      yield* promise((signal) => sleep(10_000, signal));
    });
    const err = await prog
      .handle(Fail, (m) => cancel(m))
      .runAsync()
      .catch((e) => e);
    expect(err).toBeInstanceOf(Error);
    expect(err).not.toBeInstanceOf(SuppressedError);
    expect(err.message).toBe("cleanup boom");
  });

  test("type-level checks", () => {
    const logs = program(function* () {
      yield* Log("x");
    });

    // Spawned program's effects bubble out of scoped into the Program type.
    const s = scoped("t", function* () {
      yield* spawn("logs", logs);
    });
    // @ts-expect-error — Log from spawned task is still unhandled.
    () => s.runAsync();
    const sOk: () => Promise<void> = () =>
      s.handle(Log, () => resume()).runAsync();

    // Scope effects are removed, spawned & body effects remain, and Await is added.
    const p = scoped("t", function* () {
      yield* use(null);
      yield* Log(`${yield* Ask()}`);
      return 1;
    });
    type Left = EffectsOf<typeof p>["tag"];
    const left: Left[] = ["Log", "Ask", "skein/Await"];
    // @ts-expect-error — the scope effects are handled by scoped.
    const use_: Left = "skein/scope/use";
    const handledP = p.handle(Log, () => resume()).handle(Ask, () => resume(1));
    // @ts-expect-error — the program is async: run() needs E = never.
    () => handledP.run();
    const ok: () => Promise<number> = () =>
      p
        .handle(Log, () => resume())
        .handle(Ask, () => resume(1))
        .runAsync();

    // child<E>() prevents smuggling unhandled effects through nested spawn().
    scoped("child-check", function* () {
      const h = yield* child<never>("c");
      const sneaky = program(function* () {
        yield* spawn("inner", logs);
      });
      // @ts-expect-error — sneaky spawns a program needing Log, which is not in child<never>.
      h.spawn("sneaky", sneaky);
      // @ts-expect-error — unnamed ScopeHandle.spawn also rejects unhandled effects.
      h.spawn(sneaky);
    });

    // Unnamed scoped() and spawn() preserve effect bubbling and argument types.
    const unnamed = scoped(function* (n: number) {
      const t = yield* spawn(logs);
      yield* join(t);
      return n * 2;
    });
    // @ts-expect-error — Log from unnamed spawn() is still unhandled.
    () => unnamed.runAsync(1);
    const unnamedOk: () => Promise<number> = () =>
      unnamed.handle(Log, () => resume()).runAsync(21);

    void [sOk, left, use_, ok, unnamedOk];
  });
});

describe("scoped and spawn without name", () => {
  test("scoped(body) and spawn(program) work with arguments, handlers, and default names", async () => {
    const logs: string[] = [];
    const worker = program(function* (label: string) {
      yield* Log(`worker:${label}`);
      return label.length;
    });

    const prog = scoped(function* (prefix: string) {
      const task = yield* spawn(worker.with(prefix));
      expect(task.name).toBe("anonymous");
      const len = yield* join(task);
      yield* Log(`len:${len}`);
      return len;
    });

    const result = await prog
      .handle(Log, (msg) => {
        logs.push(msg);
        return resume();
      })
      .runAsync("hello");

    expect(result).toBe(5);
    expect(logs).toEqual(["worker:hello", "len:5"]);
  });

  test("scoped(namedGenerator) uses the generator function name in diagnostics", async () => {
    const prog = scoped(function* myPipeline() {
      yield* defer(() => {
        throw new Error("cleanup");
      });
      throw new Error("body");
    });

    const err = await prog.runAsync().catch((e) => e);
    expect(err).toBeInstanceOf(SuppressedError);
    expect(err.message).toContain('scope "myPipeline"');
  });

  test("ScopeHandle.spawn(program) spawns without a name", async () => {
    const logs: string[] = [];
    const prog = scoped(function* () {
      const handle = yield* child<ReturnType<typeof Log>>("requests");
      const task = handle.spawn(
        program(function* () {
          yield* Log("from child");
          return 99;
        }),
      );
      expect(task.name).toBe("anonymous");
      return yield* join(task);
    });

    const result = await prog
      .handle(Log, (msg) => {
        logs.push(msg);
        return resume();
      })
      .runAsync();

    expect(result).toBe(99);
    expect(logs).toEqual(["from child"]);
  });

  test("scoped with handleWith isolates state across concurrent runs while sharing within one run", async () => {
    const Next = effect("Next")<void, number>();
    const prog = scoped("per-run-state", function* () {
      const a = yield* spawn(
        "a",
        program(function* () {
          yield* promise(() => sleep(2));
          return yield* Next();
        }),
      );
      const b = yield* spawn(
        "b",
        program(function* () {
          yield* promise(() => sleep(1));
          return yield* Next();
        }),
      );
      const first = yield* Next();
      return [first, yield* join(a), yield* join(b)].sort((x, y) => x - y);
    }).handleWith(() => {
      let counter = 0;
      return {
        Next: () => resume(++counter),
      };
    });

    const [run1, run2] = await Promise.all([prog.runAsync(), prog.runAsync()]);
    expect(run1).toEqual([1, 2, 3]);
    expect(run2).toEqual([1, 2, 3]);
  });

  test("cancel() from a handleWith handler inside a spawned task unwinds the scope cleanly", async () => {
    const prog = scoped("cancel-from-handleWith", function* () {
      yield* spawn(
        "worker",
        program(function* () {
          yield* Fail("limit reached");
        }),
      );
      yield* promise((sig) => sleep(10_000, sig));
      return "done";
    }).handleWith(() => {
      const prefix = "aborted";
      return {
        Fail: (reason) => cancel(`${prefix}: ${reason}`),
      };
    });

    expect(await prog.runAsync()).toBe("aborted: limit reached");
  });
});

describe("scoped: lazy acquire", () => {
  test("acquire is lazy and reusable (referentially transparent)", async () => {
    const log: string[] = [];
    let nextId = 0;

    const openConn = acquire(
      () => {
        const id = ++nextId;
        log.push(`open:${id}`);
        return {
          id,
          [Symbol.dispose]: () => void log.push(`close:${id}`),
        };
      },
    );

    // Constructing the effect does not run the thunk.
    expect(log).toEqual([]);

    const prog = scoped("reuse", function* () {
      const a = yield* openConn;
      const b = yield* openConn;
      return [a.id, b.id];
    });

    expect(await prog.runAsync()).toEqual([1, 2]);
    expect(log).toEqual(["open:1", "open:2", "close:2", "close:1"]);

    // Running the same program again acquires fresh resources.
    log.length = 0;
    expect(await prog.runAsync()).toEqual([3, 4]);
    expect(log).toEqual(["open:3", "open:4", "close:4", "close:3"]);
  });

  test("supports async Disposable / AsyncDisposable and null/undefined", async () => {
    const log: string[] = [];
    const prog = scoped("async-disposable", function* () {
      const res = yield* acquire(async () => {
        await sleep(1);
        log.push("acquired");
        return {
          name: "db",
          [Symbol.asyncDispose]: async () => {
            await sleep(1);
            log.push("disposed");
          },
        };
      });
      const nothing = yield* acquire(() => null);
      const undef = yield* acquire(async () => undefined);
      expect(nothing).toBeNull();
      expect(undef).toBeUndefined();
      return res.name;
    });

    expect(await prog.runAsync()).toBe("db");
    expect(log).toEqual(["acquired", "disposed"]);
  });

  test("two-argument overload acquires arbitrary resource and calls release in LIFO order", async () => {
    const log: string[] = [];
    const prog = scoped("custom-release", function* () {
      yield* defer(() => void log.push("defer:first"));
      const a = yield* acquire(
        () => {
          log.push("make:a");
          return { handle: "A" };
        },
        (r) => {
          log.push(`release:${r.handle}`);
        },
      );
      const b = yield* acquire(
        async () => {
          await sleep(1);
          log.push("make:b");
          return { handle: "B" };
        },
        async (r) => {
          await sleep(1);
          log.push(`release:${r.handle}`);
        },
      );
      return `${a.handle}+${b.handle}`;
    });

    expect(await prog.runAsync()).toBe("A+B");
    expect(log).toEqual([
      "make:a",
      "make:b",
      "release:B",
      "release:A",
      "defer:first",
    ]);
  });

  test("passes AbortSignal to make in both body and spawned tasks", async () => {
    let bodySignal: AbortSignal | undefined;
    let taskSignal: AbortSignal | undefined;
    const ac = new AbortController();

    const prog = scoped("signals", function* () {
      const worker = yield* spawn(
        "worker",
        program(function* () {
          yield* acquire(
            (sig) => {
              taskSignal = sig;
              return { ok: true };
            },
            () => {},
          );
          yield* promise((sig) => sleep(10_000, sig));
        }),
      );
      yield* acquire(
        (sig) => {
          bodySignal = sig;
          return { ok: true };
        },
        () => {},
      );
      ac.abort("stop");
      yield* join(worker);
    });

    await expect(prog.runAsyncWith({ signal: ac.signal })).rejects.toThrow(
      CancelledError,
    );
    expect(bodySignal).toBeDefined();
    expect(taskSignal).toBeDefined();
    expect(bodySignal!.aborted).toBe(true);
    expect(taskSignal!.aborted).toBe(true);
  });

  test("releases immediately if cancelled while async make is in flight", async () => {
    const released: string[] = [];
    const { promise: pending, resolve } = Promise.withResolvers<{ id: string }>();
    const ac = new AbortController();

    const prog = scoped("cancel-mid-acquire", function* () {
      // make ignores signal and resolves after cancellation
      return yield* acquire(
        () => pending,
        (r) => {
          released.push(r.id);
        },
      );
    });

    const run = prog.runAsyncWith({ signal: ac.signal });
    await sleep(5);
    ac.abort("too slow");
    await expect(run).rejects.toThrow(CancelledError);

    // Late resolution of make must still release the resource immediately.
    resolve({ id: "late-conn" });
    await sleep(5);
    expect(released).toEqual(["late-conn"]);
  });

  test("disposes AsyncDisposable immediately if cancelled while make is in flight", async () => {
    let disposed = false;
    const { promise: pending, resolve } = Promise.withResolvers<AsyncDisposable>();
    const ac = new AbortController();

    const prog = scoped("cancel-mid-disposable", function* () {
      return yield* acquire(() => pending);
    });

    const run = prog.runAsyncWith({ signal: ac.signal });
    await sleep(5);
    ac.abort("cancelled");
    await expect(run).rejects.toThrow(CancelledError);

    resolve({
      [Symbol.asyncDispose]: async () => {
        disposed = true;
      },
    });
    await sleep(5);
    expect(disposed).toBe(true);
  });

  test("errors in make are thrown at the yield* site and release is not called", async () => {
    let releaseCalled = false;
    const prog = scoped("acquire-error", function* () {
      try {
        yield* acquire(
          async () => {
            await sleep(1);
            throw new Error("connect failed");
          },
          () => {
            releaseCalled = true;
          },
        );
        return "unreachable";
      } catch (e) {
        return `caught:${(e as Error).message}`;
      }
    });

    expect(await prog.runAsync()).toBe("caught:connect failed");
    expect(releaseCalled).toBe(false);
  });

  test("refuses acquire on a closing scope without invoking make", async () => {
    let makeCalled = false;
    let error: unknown;

    const prog = scoped("closing-acquire", function* () {
      yield* spawn(
        "worker",
        program(function* () {
          try {
            yield* promise((signal) => sleep(10_000, signal));
          } finally {
            try {
              yield* acquire(
                () => {
                  makeCalled = true;
                  return { id: 1 };
                },
                () => {},
              );
            } catch (e) {
              error = e;
            }
          }
        }),
      );
    });

    await prog.runAsync();
    expect(makeCalled).toBe(false);
    expect(String(error)).toMatch(/closing/);
  });

  test("type error when non-disposable resource has no release function", () => {
    // @ts-expect-error — plain object is not Disposable/AsyncDisposable; provide a release function.
    const _bad = () => acquire(() => ({ plain: 1 }));
    void _bad;
  });
});

/** The effects that a program still needs. */
type EffectsOf<P> = P extends Program<infer E, any, any> ? E : never;
