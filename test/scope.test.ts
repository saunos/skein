import { describe, expect, test } from "bun:test";
import { Scope, hold, sleep } from "../src/concurrency/scope.ts";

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

  test("spawning into a cancelled scope throws", async () => {
    const scope = new Scope("test");
    await scope[Symbol.asyncDispose]();
    expect(() => scope.spawn("late", async () => {})).toThrow(/cancelled/);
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
