import { describe, expect, test } from "bun:test";
import { CancelledError } from "../src/concurrency/scope.ts";
import {
  Await,
  promise,
  cancel,
  currentSignal,
  effect,
  program,
  resume,
  settleOrAbort,
} from "../src/effects/effect.ts";

const Ask = effect("Ask")<string, number>();
const Log = effect("Log")<string>();
const Fail = effect("Fail")<string, never>();
const Tick = effect("Tick")();

const greet = program(function* () {
  const age = yield* Ask("age?");
  yield* Log(`age is ${age}`);
  return age * 2;
});

test("resumes with handler values", () => {
  const logs: string[] = [];
  const result = greet
    .handle(Ask, (q) => resume(q.length))
    .handle(Log, (msg) => {
      logs.push(msg);
      return resume();
    })
    .run();
  expect(result).toBe(8);
  expect(logs).toEqual(["age is 4"]);
});

test("same program, different interpretation", () => {
  const result = greet
    .handleAll({ Ask: () => resume(21), Log: () => resume() })
    .run();
  expect(result).toBe(42);
});

test("cancel short-circuits and runs finally", () => {
  let cleaned = false;
  const prog = program(function* () {
    try {
      yield* Fail("boom");
      return "unreachable";
    } finally {
      cleaned = true;
    }
  });
  const result: string = prog
    .handle(Fail, (msg) => cancel(`failed: ${msg}`))
    .run();
  expect(result).toBe("failed: boom");
  expect(cleaned).toBe(true);
});

test("handler errors are thrown at the perform site", () => {
  const prog = program(function* () {
    try {
      return yield* Ask("x");
    } catch (e) {
      return -1;
    }
  });
  const result = prog
    .handle(Ask, () => {
      throw new Error("nope");
    })
    .run();
  expect(result).toBe(-1);
});

test("async handlers via handleAsync and runAsync", async () => {
  const result = await greet
    .handleAsync(Ask, async () => {
      await Bun.sleep(1);
      return resume(5);
    })
    .handle(Log, () => resume())
    .runAsync();
  expect(result).toBe(10);
});

test("handleAllAsync handles multiple async effects", async () => {
  const logs: string[] = [];
  const result = await greet
    .handleAllAsync({
      Ask: async (q) => {
        await Bun.sleep(1);
        return resume(q.length);
      },
      Log: async (msg) => {
        logs.push(msg);
        return resume();
      },
    })
    .runAsync();
  expect(result).toBe(8);
  expect(logs).toEqual(["age is 4"]);
});

test("async handler under sync run is a type error (and throws)", () => {
  const prog = greet
    .handleAsync(Ask, async () => resume(1))
    .handle(Log, () => resume());
  // @ts-expect-error — async handler adds AwaitEffect, so only runAsync() is allowed.
  expect(() => prog.run()).toThrow(/runAsync/);
});

test("passing an async handler to sync handle() is a type error (and throws TypeError at runtime)", () => {
  const prog = greet
    // @ts-expect-error — handle() only accepts synchronous handlers; use handleAsync().
    .handle(Ask, async () => resume(1))
    .handle(Log, () => resume());
  expect(() => (prog as any).run()).toThrow(TypeError);
});

test("promise: programs await promises as an effect", async () => {
  const prog = program(function* () {
    const a = yield* promise(() => Promise.resolve(20));
    const b = yield* Ask("b?");
    return a + b;
  });
  const result: number = await prog.handle(Ask, () => resume(22)).runAsync();
  expect(result).toBe(42);
});

test("promise: rejection is thrown at the yield* site", async () => {
  const prog = program(function* () {
    try {
      return yield* promise(() => Promise.reject(new Error("net down")));
    } catch (e) {
      return (e as Error).message;
    }
  });
  expect(await prog.runAsync()).toBe("net down");
});

test("Await mock resumes without starting the work", () => {
  let started = false;
  const prog = program(function* () {
    return yield* promise(() => {
      started = true;
      return Promise.resolve("real");
    });
  });
  expect(prog.handle(Await, () => resume("mocked")).run()).toBe("mocked");
  expect(started).toBe(false);
});

test("named effect intercepts one operation; other awaits still run", async () => {
  const Fetch = effect("Fetch")<string, Response>();
  const prog = program(function* () {
    const res = yield* Fetch("https://api.example/users");
    return yield* promise(() => res.json() as Promise<string[]>);
  });
  const seen: string[] = [];
  const result = await prog
    .handle(Fetch, (url) => (seen.push(url), resume(Response.json(["ada"]))))
    .runAsync();
  expect(result).toEqual(["ada"]);
  expect(seen).toEqual(["https://api.example/users"]);
  // @ts-expect-error — json() is still an Await, so only runAsync() is allowed.
  () => prog.handle(Fetch, () => resume(Response.json([]))).run();
});

test("nested program with async handler works under runAsync", async () => {
  const logs: string[] = [];
  const inner = greet.handleAsync(Ask, async (q) => {
    await Bun.sleep(1);
    return resume(q.length);
  });
  const outer = program(function* () {
    const x = yield* inner;
    return x + 1;
  });
  const result = await outer
    .handle(Log, (m) => (logs.push(m), resume()))
    .runAsync();
  expect(result).toBe(9);
  expect(logs).toEqual(["age is 4"]);
});

test("nested async handler can cancel and reject", async () => {
  const inner = greet.handleAsync(Ask, async () => cancel("no age" as const));
  const outer = program(function* () {
    return yield* inner;
  });
  expect(await outer.handle(Log, () => resume()).runAsync()).toBe("no age");

  const failing = program(function* () {
    try {
      return yield* greet.handleAsync(Ask, async () => {
        throw new Error("lookup failed");
      });
    } catch (e) {
      return (e as Error).message;
    }
  });
  expect(await failing.handle(Log, () => resume()).runAsync()).toBe(
    "lookup failed",
  );
});

test("outer cancel runs nested program's finally", () => {
  const order: string[] = [];
  const inner = program(function* () {
    try {
      yield* Fail("stop");
    } finally {
      order.push("inner finally");
    }
  });
  const outer = program(function* () {
    yield* inner;
    return "unreachable";
  });
  expect(outer.handle(Fail, (m) => cancel(m)).run()).toBe("stop");
  expect(order).toEqual(["inner finally"]);
});

test("nested programs forward unhandled effects outward", () => {
  const logs: string[] = [];
  // Inner scope handles Ask locally; Log escapes to the outer handler.
  const inner = greet.handle(Ask, () => resume(1));
  const outer = program(function* () {
    const a = yield* inner;
    yield* Tick();
    const b = yield* inner;
    return a + b;
  });
  let ticks = 0;
  const result = outer
    .handle(Log, (m) => (logs.push(m), resume()))
    .handle(Tick, () => (ticks++, resume()))
    .run();
  expect(result).toBe(4);
  expect(ticks).toBe(1);
  expect(logs).toEqual(["age is 1", "age is 1"]);
});

test("stateful handler via closure (state effect)", () => {
  const Get = effect("Get")<void, number>();
  const Put = effect("Put")<number>();
  const counter = program(function* () {
    for (let i = 0; i < 3; i++) yield* Put((yield* Get()) + 1);
    return yield* Get();
  });
  let state = 10;
  const result = counter
    .handle(Get, () => resume(state))
    .handle(Put, (n) => ((state = n), resume()))
    .run();
  expect(result).toBe(13);
});

test("type-level checks", () => {
  // @ts-expect-error — Log is still unhandled, so run() is not callable.
  () => greet.handle(Ask, () => resume(1)).run();
  // @ts-expect-error — Ask must resume with a number.
  () => greet.handle(Ask, () => resume("nope"));
  // @ts-expect-error — Tick is not an effect of this program.
  () => greet.handle(Tick, () => resume());
  // @ts-expect-error — undefined in handleAll does not handle Log.
  () => greet.handleAll({ Ask: () => resume(1), Log: undefined }).run();
});

const askTwice = program(function* (q: string, times: number) {
  let sum = 0;
  for (let i = 0; i < times; i++) sum += yield* Ask(q);
  yield* Log(`sum=${sum}`);
  return sum;
}).handle(Ask, (q) => resume(q.length));

test("program arguments: handlers attached once, args given at run", () => {
  const logs: string[] = [];
  const handled = askTwice.handle(Log, (m) => (logs.push(m), resume()));
  expect(handled.run("abc", 2)).toBe(6);
  expect(handled.run("a", 3)).toBe(3);
  expect(logs).toEqual(["sum=6", "sum=3"]);
});

test("program arguments: runAsync takes args too", async () => {
  const prog = program(function* (url: string) {
    return yield* promise(() => Promise.resolve(url.toUpperCase()));
  });
  expect(await prog.runAsync("x")).toBe("X");
});

test("nested programs with arguments via .with()", () => {
  const logs: string[] = [];
  const parent = program(function* (who: string) {
    const a = yield* askTwice.with(who, 2);
    const b = yield* askTwice.with("hello", 1);
    return a + b;
  });
  const result: number = parent
    .handle(Log, (m) => (logs.push(m), resume()))
    .run("Martin");
  expect(result).toBe(17);
  expect(logs).toEqual(["sum=12", "sum=5"]);
});

test("optional parameters can be omitted", () => {
  const prog = program(function* (n: number = 7) {
    return n;
  });
  expect(prog.run()).toBe(7);
  expect(prog.run(1)).toBe(1);
  const nested = program(function* () {
    return yield* prog;
  });
  expect(nested.run()).toBe(7);
});

test("type-level checks: arguments", () => {
  const handled = askTwice.handle(Log, () => resume());
  // @ts-expect-error — missing arguments.
  () => handled.run("a");
  // @ts-expect-error — wrong argument type.
  () => handled.run("a", "2");
  // @ts-expect-error — Log unhandled, even though args are pending (phantom E brand).
  () => askTwice.run("a", 1);
  program(function* () {
    // @ts-expect-error — must bind arguments with .with() before yield*.
    yield* askTwice;
  });
  // @ts-expect-error — .with() arguments are checked.
  () => askTwice.with(1, 1);
});

test("a finally block can perform a sync effect after a cancel", () => {
  const logs: string[] = [];
  const prog = program(function* () {
    try {
      yield* Fail("stop");
      return "unreachable";
    } finally {
      yield* Log("cleanup");
    }
  });
  const result = prog
    .handle(Fail, (m) => cancel(m))
    .handle(Log, (m) => (logs.push(m), resume()))
    .run();
  expect(result).toBe("stop");
  expect(logs).toEqual(["cleanup"]);
});

test("a finally block can await after a cancel (runAsync)", async () => {
  const order: string[] = [];
  const prog = program(function* () {
    try {
      yield* Fail("stop");
    } finally {
      const v = yield* promise(() => Bun.sleep(1).then(() => "awaited"));
      order.push(v);
    }
  });
  expect(await prog.handle(Fail, (m) => cancel(m)).runAsync()).toBe("stop");
  expect(order).toEqual(["awaited"]);
});

test("nested finally blocks run innermost first, and their effects reach the outer handlers", () => {
  const logs: string[] = [];
  const inner = program(function* () {
    try {
      yield* Fail("stop");
    } finally {
      yield* Log("inner");
    }
  });
  const outer = program(function* () {
    try {
      yield* inner;
      return "unreachable";
    } finally {
      yield* Log("outer");
    }
  });
  const result = outer
    .handle(Fail, (m) => cancel(m))
    .handle(Log, (m) => (logs.push(m), resume()))
    .run();
  expect(result).toBe("stop");
  expect(logs).toEqual(["inner", "outer"]);
});

describe("cancelling a run with an AbortSignal", () => {
  const forever = (signal: AbortSignal) =>
    new Promise<never>((_, reject) =>
      signal.addEventListener("abort", () => reject(signal.reason), {
        once: true,
      }),
    );

  test("an abort during an await stops the run, runs finally, and rejects with CancelledError", async () => {
    const order: string[] = [];
    let thunkSignal: AbortSignal | undefined;
    const prog = program(function* () {
      try {
        yield* promise((signal) => ((thunkSignal = signal), Bun.sleep(10_000)));
        order.push("unreachable");
      } finally {
        order.push("finally");
      }
    });
    const controller = new AbortController();
    const started = performance.now();
    const run = prog.runAsyncWith({ signal: controller.signal });
    setTimeout(() => controller.abort("stop"), 5);
    const error = await run.catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("stop");
    expect(order).toEqual(["finally"]);
    expect(thunkSignal?.aborted).toBe(true);
    expect(performance.now() - started).toBeLessThan(1000);
  });

  test("an already aborted signal does not start the body", async () => {
    let started = false;
    const prog = program(function* () {
      started = true;
      return yield* promise(() => Promise.resolve(1));
    });
    const error = await prog
      .runAsyncWith({ signal: AbortSignal.abort("early") })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("early");
    expect(started).toBe(false);
  });

  test("a finally block that awaits after an abort runs to the end (shielded)", async () => {
    const order: string[] = [];
    let cleanupSignal: AbortSignal | undefined;
    const prog = program(function* () {
      try {
        yield* promise(forever);
      } finally {
        cleanupSignal = yield* currentSignal();
        yield* promise((signal) => sleepUnlessAborted(10, signal));
        order.push("cleanup done");
      }
    });
    const controller = new AbortController();
    const run = prog.runAsyncWith({ signal: controller.signal });
    setTimeout(() => controller.abort(), 1);
    expect(run).rejects.toBeInstanceOf(CancelledError);
    await run.catch(() => {});
    expect(order).toEqual(["cleanup done"]);
    expect(cleanupSignal?.aborted).toBe(false);
  });

  test("a cleanup that throws after an abort gives a SuppressedError", async () => {
    const prog = program(function* () {
      try {
        yield* promise(forever);
      } finally {
        yield* promise(() => Bun.sleep(1));
        throw new Error("cleanup failed");
      }
    });
    const error = await prog
      .runAsyncWith({ signal: AbortSignal.timeout(5) })
      .catch((e) => e);
    expect(error).toBeInstanceOf(SuppressedError);
    expect(error.error.message).toBe("cleanup failed");
    expect(error.suppressed).toBeInstanceOf(CancelledError);
  });

  test("a late rejection of the abandoned work is not an unhandled rejection", async () => {
    const prog = program(function* () {
      yield* promise(() =>
        Bun.sleep(5).then(() => Promise.reject(new Error("late"))),
      );
    });
    expect(
      prog.runAsyncWith({ signal: AbortSignal.timeout(1) }),
    ).rejects.toBeInstanceOf(CancelledError);
    await Bun.sleep(20); // bun test fails the run on an unhandled rejection
  });

  /** Fail fast instead of waiting for the test timeout if `p` never settles. */
  const settlesWithin = <T>(p: Promise<T>, ms = 1000) =>
    Promise.race([
      p,
      Bun.sleep(ms).then(() => {
        throw new Error(`did not settle within ${ms} ms`);
      }),
    ]);

  test("an abort inside the thunk itself stops the run (regression)", async () => {
    const order: string[] = [];
    const controller = new AbortController();
    const prog = program(function* () {
      try {
        // The thunk aborts synchronously, and its work never settles.
        yield* promise(() => {
          controller.abort("inside");
          return new Promise<never>(() => {});
        });
        order.push("unreachable");
      } finally {
        order.push("finally");
      }
    });
    const error = await settlesWithin(
      prog.runAsyncWith({ signal: controller.signal }),
    ).catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("inside");
    expect(order).toEqual(["finally"]);
  });

  test("settleOrAbort: an abort inside the thunk wins over a value that is already there", async () => {
    const controller = new AbortController();
    const settled = await settleOrAbort(() => {
      controller.abort();
      return Promise.resolve(1);
    }, controller.signal);
    expect(settled).toEqual({ kind: "aborted" });
  });

  test("settleOrAbort: a thunk that throws synchronously still gives a throw", async () => {
    const controller = new AbortController();
    const boom = new Error("boom");
    const settled = await settleOrAbort(() => {
      throw boom;
    }, controller.signal);
    expect(settled).toEqual({ kind: "throw", value: boom });
  });

  test("without a signal, thunks get one that never aborts", async () => {
    const prog = program(function* () {
      return yield* currentSignal();
    });
    expect((await prog.runAsync()).aborted).toBe(false);
  });

  test("handleAsync receives the run's AbortSignal and stops when aborted", async () => {
    let handlerSignal: AbortSignal | undefined;
    let handlerStopped = false;
    const prog = program(function* () {
      return yield* Ask("slow");
    }).handleAsync(Ask, async (_q, signal) => {
      handlerSignal = signal;
      await sleepUnlessAborted(10_000, signal);
      handlerStopped = true;
      return resume(1);
    });
    const controller = new AbortController();
    const run = prog.runAsyncWith({ signal: controller.signal });
    setTimeout(() => controller.abort("stop"), 5);
    const error = await run.catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("stop");
    expect(handlerSignal?.aborted).toBe(true);
    expect(handlerSignal?.reason).toBe("stop");
    await Bun.sleep(1);
    expect(handlerStopped).toBe(true);
  });

  test("handleAsync is not invoked when the signal already aborted synchronously", async () => {
    const controller = new AbortController();
    let started = false;
    const prog = program(function* () {
      controller.abort("sync");
      return yield* Ask("x");
    }).handleAsync(Ask, async () => {
      started = true;
      await Bun.sleep(1);
      throw new Error("should never run");
    });
    const error = await prog
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("sync");
    expect(started).toBe(false);
    await Bun.sleep(10);
  });

  test("handleAsync inside a finally block gets a shielded signal and runs to completion", async () => {
    let cleanupSignal: AbortSignal | undefined;
    const order: string[] = [];
    const prog = program(function* () {
      try {
        yield* promise(forever);
      } finally {
        yield* Log("flush");
      }
    }).handleAsync(Log, async (msg, signal) => {
      cleanupSignal = signal;
      await sleepUnlessAborted(10, signal);
      order.push(msg);
      return resume();
    });
    const controller = new AbortController();
    const run = prog.runAsyncWith({ signal: controller.signal });
    setTimeout(() => controller.abort("shutdown"), 1);
    const error = await run.catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(cleanupSignal?.aborted).toBe(false);
    expect(order).toEqual(["flush"]);
  });

  test("a late rejection from an aborted in-flight handleAsync is not an unhandled rejection", async () => {
    const prog = program(function* () {
      return yield* Ask("x");
    }).handleAsync(Ask, async () => {
      await Bun.sleep(5);
      throw new Error("late handler failure");
    });
    const error = await prog
      .runAsyncWith({ signal: AbortSignal.timeout(1) })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    await Bun.sleep(20); // bun test fails the run on an unhandled rejection
  });

  test("an unhandled effect inside a finally block still runs outer finally blocks", () => {
    const order: string[] = [];
    const prog = program(function* () {
      try {
        try {
          yield* Fail("stop");
        } finally {
          order.push("inner finally");
          yield* Tick();
        }
      } finally {
        order.push("outer finally");
      }
    }).handle(Fail, (m) => cancel(m));
    expect(() => (prog as any).run()).toThrow(/Tick/);
    expect(order).toEqual(["inner finally", "outer finally"]);
  });
});

describe("per-run stateful handlers (handleWith / handleAsyncWith)", () => {
  const Get = effect("Get")<void, number>();
  const Put = effect("Put")<number>();

  const inc = program(function* (delta: number) {
    const n = yield* Get();
    yield* Put(n + delta);
    return yield* Get();
  });

  test("handleWith creates fresh state on every run()", () => {
    const prog = inc.handleWith(() => {
      let state = 10;
      return {
        Get: () => resume(state),
        Put: (next) => {
          state = next;
          return resume();
        },
      };
    });

    expect(prog.run(1)).toBe(11);
    expect(prog.run(1)).toBe(11);
    expect(prog.run(5)).toBe(15);
  });

  test("handleWith creates fresh state on every yield* of a nested program", () => {
    const counter = program(function* () {
      const a = yield* Get();
      yield* Put(a + 1);
      const b = yield* Get();
      return [a, b] as const;
    }).handleWith(() => {
      let state = 0;
      return {
        Get: () => resume(state),
        Put: (next) => {
          state = next;
          return resume();
        },
      };
    });

    const outer = program(function* () {
      const first = yield* counter;
      const second = yield* counter;
      return [first, second] as const;
    });

    expect(outer.run()).toEqual([
      [0, 1],
      [0, 1],
    ]);
  });

  test("handleWith supports cancel() and widens the return type", () => {
    const prog = program(function* () {
      yield* Put(1);
      yield* Put(2);
      yield* Put(3);
      return "completed" as const;
    }).handleWith(() => {
      let writes = 0;
      return {
        Put: (n) => {
          writes++;
          if (writes > 2) return cancel({ stoppedAt: n });
          return resume();
        },
      };
    });

    const out: "completed" | { stoppedAt: number } = prog.run();
    expect(out).toEqual({ stoppedAt: 3 });
    // Re-running starts with writes = 0 again.
    expect(prog.run()).toEqual({ stoppedAt: 3 });
  });

  test("layer precedence: later .handle() / .handleWith() overrides earlier ones", () => {
    const prog = program(function* () {
      const a = yield* Ask("a");
      const b = yield* Get();
      return [a, b] as const;
    });

    // Static -> Factory -> Static
    const p1 = prog
      .handle(Ask, () => resume(1))
      .handleWith(() => {
        let count = 10;
        return { Get: () => resume(++count) };
      });
    expect(p1.run()).toEqual([1, 11]);
    expect(p1.run()).toEqual([1, 11]);

    // Factory -> Static (static handles remaining effect)
    const p2 = prog
      .handleWith(() => {
        let count = 20;
        return { Get: () => resume(++count) };
      })
      .handle(Ask, () => resume(2));
    expect(p2.run()).toEqual([2, 21]);
    expect(p2.run()).toEqual([2, 21]);
  });

  test("handleAsyncWith creates fresh async state per run and passes AbortSignal", async () => {
    let factoryCalls = 0;
    const seenSignals: AbortSignal[] = [];

    const prog = inc.handleAsyncWith(() => {
      factoryCalls++;
      let state = 100;
      return {
        Get: async (_payload, signal) => {
          seenSignals.push(signal);
          await Bun.sleep(1);
          return resume(state);
        },
        Put: async (next, signal) => {
          seenSignals.push(signal);
          await Bun.sleep(1);
          state = next;
          return resume();
        },
      };
    });

    const [r1, r2] = await Promise.all([prog.runAsync(1), prog.runAsync(5)]);
    expect(r1).toBe(101);
    expect(r2).toBe(105);
    expect(factoryCalls).toBe(2);
    expect(seenSignals.length).toBe(6);

    // @ts-expect-error — handleAsyncWith adds AwaitEffect, so .run() is disallowed.
    expect(() => prog.run(1)).toThrow(/runAsync/);
  });

  test("handleAsyncWith factory is not invoked if signal is already aborted", async () => {
    let factoryCalled = false;
    const prog = program(function* () {
      return yield* Ask("x");
    }).handleAsyncWith(() => {
      factoryCalled = true;
      return {
        Ask: async () => resume(1),
      };
    });

    await expect(
      prog.runAsyncWith({ signal: AbortSignal.abort("already") }),
    ).rejects.toThrow(CancelledError);
    expect(factoryCalled).toBe(false);
  });

  test("handleAsyncWith returning empty table does not add AwaitEffect", () => {
    const pure = program(function* () {
      return 42;
    }).handleAsyncWith(() => ({}));

    expect(pure.run()).toBe(42);
  });
});

/** Like Bun.sleep, but resolves early if the signal aborts. */
function sleepUnlessAborted(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener("abort", () => (clearTimeout(timer), resolve()), {
      once: true,
    });
  });
}
