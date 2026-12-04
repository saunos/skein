import { describe, expect, test } from "bun:test";
import { CancelledError, Scope } from "../src/concurrency/scope.ts";
import { Semaphore } from "../src/concurrency/semaphore.ts";

/** Resolves on the next macrotask: lets pending promise callbacks run. */
const flush = () => new Promise((r) => setTimeout(r, 0));

describe("Semaphore", () => {
  test("permits must be an integer >= 1", () => {
    expect(() => new Semaphore(0)).toThrow(RangeError);
    expect(() => new Semaphore(1.5)).toThrow(RangeError);
  });

  test("gives at most `permits` holders, and release frees a permit", async () => {
    const sem = new Semaphore(2);
    const a = await sem.acquire();
    await sem.acquire();
    expect(sem.available).toBe(0);
    expect(sem.tryAcquire()).toBeUndefined();
    a.release();
    expect(sem.available).toBe(1);
  });

  test("release is idempotent", async () => {
    const sem = new Semaphore(1);
    const permit = await sem.acquire();
    permit.release();
    permit.release();
    permit[Symbol.dispose]();
    expect(sem.available).toBe(1);
  });

  test("`using` releases the permit at the end of the block, also on throw", async () => {
    const sem = new Semaphore(1);
    const run = async () => {
      using _ = await sem.acquire();
      expect(sem.available).toBe(0);
      throw new Error("boom");
    };
    await expect(run()).rejects.toThrow("boom");
    expect(sem.available).toBe(1);
  });

  test("a mutex runs critical sections one at a time", async () => {
    const lock = new Semaphore(1);
    let inside = 0;
    let most = 0;
    const work = async () => {
      using _ = await lock.acquire();
      inside++;
      most = Math.max(most, inside);
      await flush();
      inside--;
    };
    await Promise.all([work(), work(), work()]);
    expect(most).toBe(1);
  });

  test("waiters get permits in FIFO order, and tryAcquire cannot barge", async () => {
    const sem = new Semaphore(1);
    const first = await sem.acquire();
    const order: string[] = [];
    const b = sem.acquire().then((p) => (order.push("b"), p));
    const c = sem.acquire().then((p) => (order.push("c"), p));
    await flush();
    expect(sem.waiting).toBe(2);

    first.release();
    // The permit went to "b" by hand-off, so it is not free for a new caller.
    expect(sem.tryAcquire()).toBeUndefined();
    (await b).release();
    (await c).release();
    expect(order).toEqual(["b", "c"]);
    expect(sem.available).toBe(1);
  });

  test("an aborted acquire throws CancelledError and leaves the queue", async () => {
    const sem = new Semaphore(1);
    const held = await sem.acquire();
    const controller = new AbortController();
    const pending = sem.acquire(controller.signal);
    await flush();
    controller.abort("stop");

    const error = await pending.catch((e: unknown) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect((error as CancelledError).reason).toBe("stop");
    expect(sem.waiting).toBe(0);
    held.release();
    expect(sem.available).toBe(1);
  });

  test("an already aborted signal throws at once", async () => {
    const sem = new Semaphore(1);
    await expect(sem.acquire(AbortSignal.abort())).rejects.toBeInstanceOf(
      CancelledError,
    );
    expect(sem.available).toBe(1);
  });

  test("an abort after the hand-off does not lose the permit", async () => {
    const sem = new Semaphore(1);
    const held = await sem.acquire();
    const controller = new AbortController();
    const pending = sem.acquire(controller.signal);
    await flush();
    held.release(); // grants the permit to the waiter ...
    controller.abort(); // ... before its continuation runs
    const permit = await pending;
    expect(sem.available).toBe(0);
    permit.release();
    expect(sem.available).toBe(1);
  });

  test("close fails waiters and later acquires, but holders keep permits", async () => {
    const sem = new Semaphore(1);
    const held = await sem.acquire();
    const waiter = sem.acquire();
    sem.close();
    await expect(waiter).rejects.toBeInstanceOf(CancelledError);
    await expect(sem.acquire()).rejects.toBeInstanceOf(CancelledError);
    expect(sem.tryAcquire()).toBeUndefined();
    held.release();
    expect(sem.available).toBe(1);
  });

  test("a Scope does not count a cancelled acquire as a failure", async () => {
    const sem = new Semaphore(1);
    const held = await sem.acquire();
    {
      await using scope = new Scope("s");
      scope.spawn("waiter", async (task) => {
        using _ = await sem.acquire(task.signal);
      });
      await flush();
      scope.cancel();
    }
    held.release();
    expect(sem.available).toBe(1);
  });
});
