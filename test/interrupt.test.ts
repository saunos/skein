import { describe, expect, test } from "bun:test";
import { CancelledError, sleep } from "../src/concurrency/scope.ts";
import {
  type Program,
  effect,
  getCurrentRun,
  program,
  promise,
  resume,
} from "../src/effects/effect.ts";
import { join, scoped, spawn } from "../src/effects/scoped.ts";

const Tick = effect("Tick")<void, void>();

/**
 * A program that performs `Tick` until it is stopped (or `limit` times),
 * then waits once. Its `finally` block performs two `Tick`s and one await,
 * and logs "cleanup" at the end.
 */
const ticker = (log: string[], limit = Infinity) =>
  program(function* () {
    try {
      for (let i = 0; i < limit; i++) yield* Tick();
      yield* promise(() => Promise.resolve());
      log.push("after loop");
    } finally {
      yield* Tick();
      yield* promise(() => sleep(1));
      yield* Tick();
      log.push("cleanup");
    }
  });

/** A `Tick` handler that counts, and aborts `controller` at tick number `abortAt`. */
const counting = (controller: AbortController, abortAt: number) => {
  const state = { ticks: 0 };
  const handler = () => {
    state.ticks++;
    if (state.ticks === abortAt) controller.abort("stop");
    return resume();
  };
  return { state, handler };
};

describe("interrupt at effects (interruptAt)", () => {
  test("default: an abort during a loop of sync effects stops the loop at the next effect", async () => {
    const controller = new AbortController();
    const log: string[] = [];
    const { state, handler } = counting(controller, 5);
    const error = await ticker(log)
      .handle(Tick, handler)
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(error.reason).toBe("stop");
    // 5 ticks in the loop, then 2 ticks in the cleanup.
    expect(state.ticks).toBe(7);
    expect(log).toEqual(["cleanup"]);
  });

  test('interruptAt "await": the loop runs to the next await (behavior before 0.2.0)', async () => {
    const controller = new AbortController();
    const log: string[] = [];
    const { state, handler } = counting(controller, 5);
    const error = await ticker(log, 20)
      .handle(Tick, handler)
      .runAsyncWith({ signal: controller.signal, interruptAt: "await" })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    // All 20 ticks of the loop, then 2 ticks in the cleanup.
    expect(state.ticks).toBe(22);
    expect(log).toEqual(["cleanup"]);
  });

  test("cleanup after an interrupt runs to the end: its sync effects and awaits are not stopped", async () => {
    const controller = new AbortController();
    const log: string[] = [];
    const { state, handler } = counting(controller, 1);
    await ticker(log)
      .handle(Tick, handler)
      .runAsyncWith({ signal: controller.signal })
      .catch(() => {});
    expect(state.ticks).toBe(3);
    expect(log).toEqual(["cleanup"]);
  });

  test("a user handler cannot catch the internal interrupt effect", async () => {
    const controller = new AbortController();
    const { handler } = counting(controller, 3);
    // Cast: a handler for an internal tag, which the effect types do not allow.
    const sneaky = (ticker([]) as unknown as Program<any, void, []>)
      .handle(Tick, handler)
      .handle({ tag: "skein/Interrupt" }, () => resume());
    const error = await sneaky
      .runAsyncWith({ signal: controller.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
  });

  test("a sync run() is not affected (its signal never aborts)", () => {
    let ticks = 0;
    const result = program(function* () {
      for (let i = 0; i < 10; i++) yield* Tick();
      return "done";
    })
      .handle(Tick, () => (ticks++, resume()))
      .run();
    expect(result).toBe("done");
    expect(ticks).toBe(10);
  });
});

describe("interruptibleBy (frame interrupt)", () => {
  test("the frame stops its program at the next effect and cancels with onInterrupt", async () => {
    const frameSignal = new AbortController();
    const log: string[] = [];
    const { state, handler } = counting(frameSignal, 5);
    const framed = program(function* () {
      return yield* ticker(log).handle(Tick, handler);
    }).interruptibleBy(frameSignal.signal, () => "interrupted");
    // The run signal never aborts: only the frame signal does.
    // Cast: `interruptibleBy` is internal, and its type does not add the cancel value to the result.
    const result: unknown = await framed.runAsync();
    expect(result).toBe("interrupted");
    // The cleanup is not checked against the frame signal.
    expect(state.ticks).toBe(7);
    expect(log).toEqual(["cleanup"]);
  });

  test("the abort of the run wins over the frame: the run rejects, and cleanup is shielded", async () => {
    const run = new AbortController();
    const log: string[] = [];
    const { handler } = counting(run, 5);
    // The frame signal follows the run signal, as in `scoped`.
    const framed = program(function* () {
      return yield* ticker(log).handle(Tick, handler);
    }).interruptibleBy(AbortSignal.any([run.signal]), () => "interrupted");
    const error = await framed
      .runAsyncWith({ signal: run.signal })
      .catch((e) => e);
    expect(error).toBeInstanceOf(CancelledError);
    expect(log).toEqual(["cleanup"]);
  });
});

describe("preemption (yieldEvery)", () => {
  /** Count `Tick`s until `fired()` is true, or `limit` ticks. Returns the count. */
  const tickUntil = (fired: () => boolean, limit: number) =>
    program(function* () {
      let i = 0;
      while (i < limit && !fired()) {
        yield* Tick();
        i++;
      }
      return i;
    }).handle(Tick, () => resume());

  test("a timer fires during a long loop of sync effects", async () => {
    let fired = false;
    setTimeout(() => (fired = true), 0);
    const ticks = await tickUntil(() => fired, 1_000_000).runAsyncWith({
      yieldEvery: 100,
    });
    expect(fired).toBe(true);
    expect(ticks).toBeLessThan(1_000_000);
  });

  test("without yieldEvery, the loop does not give the timer a turn", async () => {
    let fired = false;
    const timer = setTimeout(() => (fired = true), 0);
    const ticks = await tickUntil(() => fired, 10_000).runAsync();
    clearTimeout(timer);
    expect(ticks).toBe(10_000);
  });

  test("yieldEvery must be an integer >= 0", async () => {
    const prog = tickUntil(() => false, 1);
    await expect(prog.runAsyncWith({ yieldEvery: -1 })).rejects.toBeInstanceOf(
      RangeError,
    );
    await expect(prog.runAsyncWith({ yieldEvery: 1.5 })).rejects.toBeInstanceOf(
      RangeError,
    );
  });
});

describe("scoped and the run options", () => {
  test("a task in a nested scoped gets the options of the run", async () => {
    const seen = await scoped(function* () {
      return yield* scoped(function* () {
        const task = yield* spawn(
          program(function* () {
            const run = getCurrentRun()!;
            return { interruptAt: run.interruptAt, yieldEvery: run.yieldEvery };
          }),
        );
        return yield* join(task);
      });
    }).runAsyncWith({ interruptAt: "await", yieldEvery: 7 });
    expect(seen).toEqual({ interruptAt: "await", yieldEvery: 7 });
  });

  test("a sibling task failure stops a body that loops on sync effects, and the body cleanup runs to the end", async () => {
    const log: string[] = [];
    let ticks = 0;
    const prog = scoped(function* () {
      yield* spawn(
        program(function* () {
          yield* promise(() => sleep(5));
          throw new Error("boom");
        }),
      );
      try {
        // Only sync effects. With yieldEvery, the event loop gets turns,
        // so the timer of the task can fire.
        for (let i = 0; i < 10_000_000; i++) yield* Tick();
      } finally {
        yield* Tick();
        yield* promise(() => sleep(1));
        log.push("cleanup");
      }
    }).handle(Tick, () => (ticks++, resume()));
    const error = await prog.runAsyncWith({ yieldEvery: 1000 }).catch((e) => e);
    expect(error).toBeInstanceOf(Error);
    expect(error.message).toBe("boom");
    expect(ticks).toBeLessThan(10_000_000);
    expect(log).toEqual(["cleanup"]);
  });
});
