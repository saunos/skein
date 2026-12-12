import { describe, expect, test } from "bun:test";
import { CancelledError, sleep } from "../src/concurrency/scope.ts";
import { Semaphore } from "../src/concurrency/semaphore.ts";
import {
  currentSignal,
  effect,
  program,
  promise,
  resume,
  settleOrAbort,
} from "../src/effects/effect.ts";
import { scoped, spawn } from "../src/effects/scoped.ts";

describe("Await fast path", () => {
  test("a thunk that returns a plain value resumes without a microtask hop", async () => {
    const order: string[] = [];
    const result = await program(function* () {
      queueMicrotask(() => order.push("microtask"));
      const value = yield* promise(() => 42);
      order.push("after await");
      return value;
    }).runAsync();
    expect(result).toBe(42);
    // The program went on before the microtask ran.
    expect(order).toEqual(["after await", "microtask"]);
  });

  test("a thunk that returns a promise still waits (no change)", async () => {
    const order: string[] = [];
    await program(function* () {
      queueMicrotask(() => order.push("microtask"));
      yield* promise(() => Promise.resolve(1));
      order.push("after await");
    }).runAsync();
    expect(order).toEqual(["microtask", "after await"]);
  });

  test("the type of a promise thunk is the awaited value", async () => {
    await program(function* () {
      const n: number = yield* promise(() => Promise.resolve(1));
      const m: number = yield* promise(() => 2);
      // @ts-expect-error: the value is a number, not a string.
      const s: string = yield* promise(() => Promise.resolve(3));
      return [n, m, s];
    }).runAsync();
  });

  test("a thunk that throws synchronously still throws into the program", async () => {
    const caught = await program(function* () {
      try {
        yield* promise(() => {
          throw new Error("sync");
        });
        return "no error";
      } catch (e) {
        return (e as Error).message;
      }
    }).runAsync();
    expect(caught).toBe("sync");
  });

  test("an aborted signal still skips the thunk", async () => {
    const controller = new AbortController();
    let called = false;
    const error = await program(function* () {
      controller.abort("stop");
      yield* promise(() => {
        called = true;
        return 1;
      });
    })
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(called).toBe(false);
  });

  test("an abort inside a thunk that returns a plain value wins", async () => {
    const controller = new AbortController();
    const log: string[] = [];
    const error = await program(function* () {
      try {
        yield* promise(() => {
          controller.abort("inside");
          return 1;
        });
        log.push("unreachable");
      } finally {
        log.push("finally");
      }
    })
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("inside");
    expect(log).toEqual(["finally"]);
  });

  test("settleOrAbort is synchronous on the fast path", () => {
    const signal = new AbortController().signal;
    expect(settleOrAbort(() => 1, signal)).toEqual({ kind: "next", value: 1 });
    const aborted = new AbortController();
    aborted.abort();
    expect(settleOrAbort(() => 1, aborted.signal)).toEqual({ kind: "aborted" });
    expect(settleOrAbort(() => Promise.resolve(1), signal)).toBeInstanceOf(
      Promise,
    );
  });

  test("currentSignal is synchronous", async () => {
    const controller = new AbortController();
    const order: string[] = [];
    const signal = await program(function* () {
      queueMicrotask(() => order.push("microtask"));
      const s = yield* currentSignal();
      order.push("after");
      return s;
    }).runAsyncWith({ signal: controller.signal });
    expect(signal).toBe(controller.signal);
    expect(order).toEqual(["after", "microtask"]);
  });

  test("a long loop of synchronous awaits still gives microtasks a turn", async () => {
    let microtaskRan = false;
    const seenAt = await program(function* () {
      queueMicrotask(() => (microtaskRan = true));
      for (let i = 0; i < 10_000; i++) {
        yield* promise(() => i);
        if (microtaskRan) return i;
      }
      return -1;
    }).runAsync();
    expect(seenAt).toBeGreaterThanOrEqual(0);
    expect(seenAt).toBeLessThanOrEqual(1024);
  });

  test("synchronous awaits count toward yieldEvery, so a timer fires", async () => {
    let fired = false;
    setTimeout(() => (fired = true), 0);
    const seenAt = await program(function* () {
      for (let i = 0; i < 1_000_000; i++) {
        yield* promise(() => i);
        if (fired) return i;
      }
      return -1;
    }).runAsyncWith({ yieldEvery: 100 });
    expect(seenAt).toBeGreaterThanOrEqual(0);
  });

  test("semaphore: tryAcquire on the fast path, acquire when it must wait", async () => {
    const sem = new Semaphore(1);
    const order: string[] = [];
    await program(function* () {
      queueMicrotask(() => order.push("microtask"));
      const first = yield* promise((s) => sem.tryAcquire() ?? sem.acquire(s));
      order.push("first permit");
      // No permit is free now: the second call waits for the release.
      setTimeout(() => first.release(), 1);
      const second = yield* promise((s) => sem.tryAcquire() ?? sem.acquire(s));
      order.push("second permit");
      second.release();
    }).runAsync();
    expect(order).toEqual(["first permit", "microtask", "second permit"]);
  });
});

describe("Await fast path in scoped", () => {
  test("a scoped body resumes without a microtask hop", async () => {
    const order: string[] = [];
    await scoped(function* () {
      queueMicrotask(() => order.push("microtask"));
      yield* promise(() => 1);
      order.push("after await");
    }).runAsync();
    expect(order).toEqual(["after await", "microtask"]);
  });

  test("a task failure still stops a body that only does synchronous awaits", async () => {
    const log: string[] = [];
    let awaits = 0;
    const error = await scoped(function* () {
      yield* spawn(
        program(function* () {
          yield* promise(() => sleep(5));
          throw new Error("boom");
        }),
      );
      try {
        for (let i = 0; i < 10_000_000; i++) {
          yield* promise(() => i);
          awaits++;
        }
      } finally {
        yield* promise(() => sleep(1));
        log.push("cleanup");
      }
    })
      .runAsyncWith({ yieldEvery: 1000 })
      .catch((e) => e);
    expect(error.message).toBe("boom");
    expect(awaits).toBeLessThan(10_000_000);
    expect(log).toEqual(["cleanup"]);
  });

  test("an async handler in a scoped body still works", async () => {
    const Fetch = effect("Fetch")<string, string>();
    const result = await scoped(function* () {
      return yield* Fetch("x");
    })
      .handleAsync(Fetch, async (url) => resume(`got ${url}`))
      .runAsync();
    expect(result).toBe("got x");
  });
});
