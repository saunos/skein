import { describe, expect, test } from "bun:test";
import { TestClock, systemClock } from "../src/concurrency/clock.ts";
import { CancelledError, Scope } from "../src/concurrency/scope.ts";
import {
  currentClock,
  delay,
  program,
  promise,
} from "../src/effects/effect.ts";
import { join, scoped, spawn } from "../src/effects/scoped.ts";

describe("TestClock", () => {
  test("time moves only on advance", async () => {
    const clock = new TestClock(100);
    let done = false;
    clock.sleep(50).then(() => (done = true));
    expect(clock.now()).toBe(100);
    await clock.advance(49);
    expect(done).toBe(false);
    expect(clock.now()).toBe(149);
    await clock.advance(1);
    expect(done).toBe(true);
    expect(clock.now()).toBe(150);
    expect(clock.pending).toBe(0);
  });

  test("timers fire in time order, ties in registration order", async () => {
    const clock = new TestClock();
    const log: string[] = [];
    const at = (name: string) => () => log.push(`${name}@${clock.now()}`);
    clock.sleep(30).then(at("c"));
    clock.sleep(10).then(at("a"));
    clock.sleep(20).then(at("b1"));
    clock.sleep(20).then(at("b2"));
    await clock.advance(100);
    expect(log).toEqual(["a@10", "b1@20", "b2@20", "c@30"]);
  });

  test("a timer that a woken sleeper sets inside the window also fires", async () => {
    const clock = new TestClock();
    const log: number[] = [];
    (async () => {
      for (let i = 0; i < 3; i++) {
        await clock.sleep(10);
        log.push(clock.now());
      }
    })();
    await clock.advance(25);
    expect(log).toEqual([10, 20]);
    await clock.advance(5);
    expect(log).toEqual([10, 20, 30]);
  });

  test("an abort removes the timer and resolves false", async () => {
    const clock = new TestClock();
    const controller = new AbortController();
    const slept = clock.sleep(10, controller.signal);
    expect(clock.pending).toBe(1);
    controller.abort();
    expect(await slept).toBe(false);
    expect(clock.pending).toBe(0);
    expect(await clock.sleep(10, controller.signal)).toBe(false);
  });

  test("advance refuses a negative time", async () => {
    await expect(new TestClock().advance(-1)).rejects.toThrow(RangeError);
  });
});

describe("systemClock", () => {
  test("sleeps and stops on abort", async () => {
    expect(await systemClock.sleep(1)).toBe(true);
    const controller = new AbortController();
    const slept = systemClock.sleep(10_000, controller.signal);
    controller.abort();
    expect(await slept).toBe(false);
  });
});

describe("Scope clock", () => {
  test("tasks and child scopes get the clock of the scope", async () => {
    const clock = new TestClock();
    await using scope = new Scope("root", { clock });
    expect(scope.clock).toBe(clock);
    expect(scope.child("child").clock).toBe(clock);
    const task = scope.spawn("t", async (t) => {
      expect(t.clock).toBe(clock);
      return t.clock.sleep(1000, t.signal);
    });
    await clock.advance(1000);
    expect(await task.result).toBe(true);
  });

  test("the default is systemClock; the older parent argument still works", async () => {
    await using parent = new Scope("parent");
    expect(parent.clock).toBe(systemClock);
    const child = new Scope("child", parent);
    parent.cancel("stop");
    expect(child.signal.aborted).toBe(true);
  });
});

describe("delay and RunOptions.clock", () => {
  test("a 5-minute timeout completes at once with a TestClock", async () => {
    const clock = new TestClock();
    const started = performance.now();
    const done = program(function* () {
      yield* delay(5 * 60_000);
      return (yield* currentClock()).now();
    }).runAsyncWith({ clock });
    await clock.advance(5 * 60_000);
    expect(await done).toBe(5 * 60_000);
    expect(performance.now() - started).toBeLessThan(1000);
  });

  test("currentClock is systemClock by default", async () => {
    const clock = await program(function* () {
      return yield* currentClock();
    }).runAsync();
    expect(clock).toBe(systemClock);
  });

  test("an abort of the run stops a delay", async () => {
    const clock = new TestClock();
    const controller = new AbortController();
    const done = program(function* () {
      yield* delay(1000);
    })
      .runAsyncWith({ clock, signal: controller.signal })
      .catch((e) => e);
    await clock.advance(0);
    expect(clock.pending).toBe(1);
    controller.abort("stop");
    expect(await done).toBeInstanceOf(CancelledError);
    expect(clock.pending).toBe(0);
  });

  test("two tasks fire in time order, not in spawn order", async () => {
    const clock = new TestClock();
    const log: string[] = [];
    const sleeper = (name: string, ms: number) =>
      program(function* () {
        yield* delay(ms);
        log.push(`${name}@${(yield* currentClock()).now()}`);
      });
    const done = scoped(function* () {
      const slow = yield* spawn("slow", sleeper("slow", 300));
      const fast = yield* spawn("fast", sleeper("fast", 100));
      yield* join(slow);
      yield* join(fast);
    }).runAsyncWith({ clock });
    await clock.advance(300);
    await done;
    expect(log).toEqual(["fast@100", "slow@300"]);
  });

  test("a nested scoped gives the run clock to its scope and tasks", async () => {
    const clock = new TestClock();
    const seen = await scoped(function* () {
      const task = yield* spawn(
        scoped(function* () {
          const inner = yield* spawn(
            program(function* () {
              return yield* currentClock();
            }),
          );
          return yield* join(inner);
        }),
      );
      return yield* join(task);
    }).runAsyncWith({ clock });
    expect(seen).toBe(clock);
  });

  test("a scoped body can give the scope clock to plain async code", async () => {
    const clock = new TestClock();
    const done = scoped(function* () {
      const c = yield* currentClock();
      return yield* promise((signal) => c.sleep(50, signal));
    }).runAsyncWith({ clock });
    await clock.advance(50);
    expect(await done).toBe(true);
  });
});
