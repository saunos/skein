import { describe, expect, test } from "bun:test";
import { CLOSED, Channel } from "../src/concurrency/channel.ts";
import {
  CancelledError,
  Scope,
  hold,
  sleep,
} from "../src/concurrency/scope.ts";

describe("Scope", () => {
  test("leaving the block cancels running tasks and waits for them", async () => {
    const log: string[] = [];
    {
      await using scope = new Scope("test");
      scope.spawn("forever", async (task) => {
        while (await sleep(5, task.signal)) log.push("tick");
        log.push("cancelled");
      });
      await sleep(20);
    }
    // Nothing runs after the block: the task finished inside the dispose.
    expect(log.at(-1)).toBe("cancelled");
    const length = log.length;
    await sleep(20);
    expect(log).toHaveLength(length);
  });

  test("a failing task cancels its siblings, and dispose rethrows", async () => {
    let siblingCancelled = false;
    const run = async () => {
      await using scope = new Scope("test");
      scope.spawn("sibling", async (task) => {
        await sleep(10_000, task.signal);
        siblingCancelled = task.signal.aborted;
      });
      scope.spawn("boom", async () => {
        await sleep(5);
        throw new Error("boom");
      });
      await sleep(10_000, scope.signal); // the failure aborts the scope, ending this wait early
    };
    expect(run()).rejects.toThrow("boom");
    await sleep(30);
    expect(siblingCancelled).toBe(true);
  });

  test("child scopes are cancelled with their parent, and failures propagate up", async () => {
    const parent = new Scope("parent");
    const child = parent.child("child");
    const task = child.spawn("t", (t) => sleep(10_000, t.signal));
    await parent[Symbol.asyncDispose]();
    expect(await task.result).toBe(false);

    const root = new Scope("root");
    root.child("child").spawn("boom", async () => {
      throw new Error("child failed");
    });
    await sleep(0);
    expect(root.signal.aborted).toBe(true);
    expect(root[Symbol.asyncDispose]()).rejects.toThrow("child failed");
  });

  test("a single task can be cancelled without touching the scope", async () => {
    await using scope = new Scope("test");
    const task = scope.spawn("t", (t) => sleep(10_000, t.signal));
    task.cancel();
    expect(await task.result).toBe(false);
    expect(scope.signal.aborted).toBe(false);
  });

  test("a cancelled or closing scope refuses new work", async () => {
    const cancelled = new Scope("test");
    cancelled.cancel();
    expect(() => cancelled.spawn("late", async () => {})).toThrow(/cancelled/);

    const closed = new Scope("test");
    await closed[Symbol.asyncDispose]();
    expect(closed.closing).toBe(true);
    expect(() => closed.spawn("late", async () => {})).toThrow(/closing/);
    expect(() => closed.defer(() => {})).toThrow(/closing/);
    expect(() => closed.use({ [Symbol.dispose]() {} })).toThrow(/closing/);
  });
});

describe("Scope as a resource stack", () => {
  test("disposal unwinds tasks, resources and cleanups in reverse order, one at a time", async () => {
    const log: string[] = [];
    const task = (name: string) => async (t: { signal: AbortSignal }) => {
      await sleep(10_000, t.signal);
      log.push(`${name} stopped`);
    };
    {
      await using scope = new Scope("test");
      scope.spawn("a", task("a"));
      scope.defer(() => void log.push("deferred"));
      scope.use({ [Symbol.dispose]: () => void log.push("resource") });
      scope.adopt("value", (v) => void log.push(`adopted ${v}`));
      scope.spawn("b", task("b"));
      await sleep(5);
    }
    expect(log).toEqual([
      "b stopped",
      "adopted value",
      "resource",
      "deferred",
      "a stopped",
    ]);
  });

  test("a graceful shutdown: stop the producer, close the queue, let the consumer drain", async () => {
    const consumed: number[] = [];
    let produced = 0;
    {
      await using scope = new Scope("pipeline");
      const queue = new Channel<number>(5);
      const consumer = scope.spawn("consumer", async (t) => {
        // The consumer reads until the queue is closed and empty. Its signal
        // aborts only after the deferred wait below, so it is never cut short.
        for (
          let n = await queue.take(t.signal);
          n !== CLOSED;
          n = await queue.take(t.signal)
        ) {
          await sleep(1);
          consumed.push(n);
        }
      });
      scope.defer(() => consumer.settled);
      scope.use(queue);
      scope.spawn("producer", async (t) => {
        while (await queue.send(produced, t.signal)) produced++;
      });
      await sleep(20);
    }
    expect(produced).toBeGreaterThan(5);
    // Every value that the queue accepted got to the consumer.
    expect(consumed).toEqual(Array.from({ length: produced }, (_, i) => i));
  });

  test("a failure cancels every entry at once, and a cleanup error is reported with it", async () => {
    let stillRunningWhenCleanupRan: boolean | undefined;
    const scope = new Scope("test");
    const sibling = scope.spawn("sibling", (t) => sleep(10_000, t.signal));
    scope.defer(() => {
      stillRunningWhenCleanupRan = !sibling.signal.aborted;
      throw new Error("cleanup");
    });
    scope.spawn("boom", async () => {
      throw new Error("boom");
    });
    await sleep(0);
    expect(sibling.signal.aborted).toBe(true);

    const error = await scope[Symbol.asyncDispose]().catch((e) => e);
    expect(error).toBeInstanceOf(SuppressedError);
    expect(error.error.message).toBe("cleanup");
    expect(error.suppressed.message).toBe("boom");
    expect(stillRunningWhenCleanupRan).toBe(false);
  });

  test("the parent reports a child failure once, and a child cleanup error as such", async () => {
    const parent = new Scope("parent");
    parent.child("child").spawn("boom", async () => {
      throw new Error("boom");
    });
    await sleep(0);
    const error = await parent[Symbol.asyncDispose]().catch((e) => e);
    expect(error).not.toBeInstanceOf(SuppressedError);
    expect(error.message).toBe("boom");

    const other = new Scope("parent");
    other.child("child").defer(() => {
      throw new Error("child cleanup");
    });
    expect(other[Symbol.asyncDispose]()).rejects.toThrow("child cleanup");
  });

  test("a finished task leaves the scope running", async () => {
    await using scope = new Scope("test");
    const task = scope.spawn("quick", async () => 42);
    expect(await task.result).toBe(42);
    expect(scope.signal.aborted).toBe(false);
  });

  test("an uncaught CancelledError from an uncancelled task still fails the scope", async () => {
    const scope = new Scope("test");
    scope.spawn("inner-timeout", async () => {
      throw new CancelledError("internal timeout");
    });
    await sleep(0);
    expect(scope.signal.aborted).toBe(true);
    const error = await scope[Symbol.asyncDispose]().catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("internal timeout");
  });
});

test("sleep resolves false as soon as its signal aborts", async () => {
  const started = performance.now();
  expect(await sleep(10_000, AbortSignal.timeout(10))).toBe(false);
  expect(performance.now() - started).toBeLessThan(1000);
  expect(await sleep(1)).toBe(true);
});

test("hold keeps an entry for the lifetime of a block", () => {
  const map = new Map<string, number>();
  {
    using _ = hold(map, "a", 1);
    expect(map.get("a")).toBe(1);
  }
  expect(map.has("a")).toBe(false);

  // A replaced entry is left alone.
  {
    using _ = hold(map, "a", 1);
    map.set("a", 2);
  }
  expect(map.get("a")).toBe(2);
});
