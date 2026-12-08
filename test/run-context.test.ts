import { describe, expect, test } from "bun:test";
import { CancelledError } from "../src/concurrency/scope.ts";
import {
  type Program,
  type RunContext,
  effect,
  getCurrentRun,
  program,
  promise,
  resume,
} from "../src/effects/effect.ts";
import { join, scoped, spawn } from "../src/effects/scoped.ts";

const Probe = effect("Probe")<void, RunContext | undefined>();
const Inner = effect("Inner")<void, void>();

/** A sync handler that answers with the run context that it sees. */
const probeHandler = () => resume(getCurrentRun());

describe("run context register", () => {
  test("is undefined outside of a run", () => {
    expect(getCurrentRun()).toBeUndefined();
  });

  test("program body and sync handlers see the context of runAsyncWith", async () => {
    const controller = new AbortController();
    const seen = await program(function* () {
      const inBody = getCurrentRun();
      yield* promise(() => Promise.resolve());
      // After an await, the driver resumes the body in a new step.
      const afterAwait = getCurrentRun();
      const inHandler = yield* Probe();
      return { inBody, afterAwait, inHandler };
    })
      .handle(Probe, probeHandler)
      .runAsyncWith({ signal: controller.signal });

    expect(seen.inBody?.signal).toBe(controller.signal);
    expect(seen.afterAwait).toBe(seen.inBody);
    expect(seen.inHandler).toBe(seen.inBody);
    expect(seen.inBody?.shielded).toBe(false);
    expect(getCurrentRun()).toBeUndefined();
  });

  test("a sync run() inside a handler has its own context, and the outer context comes back", async () => {
    const controller = new AbortController();
    const inner = program(function* () {
      return yield* Probe();
    }).handle(Probe, probeHandler);

    const seen = await program(function* () {
      const outer = getCurrentRun();
      yield* Inner();
      return { outer, afterInner: getCurrentRun() };
    })
      .handle(Inner, () => {
        const innerCtx = inner.run();
        expect(innerCtx).toBeDefined();
        expect(innerCtx?.signal).not.toBe(controller.signal);
        expect(innerCtx?.signal.aborted).toBe(false);
        // Back in the outer run after the inner run returns.
        expect(getCurrentRun()?.signal).toBe(controller.signal);
        return resume();
      })
      .runAsyncWith({ signal: controller.signal });

    expect(seen.afterInner).toBe(seen.outer);
  });

  test("a spawned task has its own context, and the body keeps its context", async () => {
    const controller = new AbortController();
    const seen = await scoped(function* () {
      const before = getCurrentRun();
      const task = yield* spawn(
        program(function* () {
          return getCurrentRun();
        }),
      );
      const after = getCurrentRun();
      const inTask = yield* join(task);
      return { before, after, inTask };
    }).runAsyncWith({ signal: controller.signal });

    expect(seen.before?.signal).toBe(controller.signal);
    expect(seen.after).toBe(seen.before);
    expect(seen.inTask).toBeDefined();
    expect(seen.inTask).not.toBe(seen.before);
  });

  test("shielded is true while a cancelled run unwinds", async () => {
    const controller = new AbortController();
    const flags: boolean[] = [];
    const running = program(function* () {
      try {
        flags.push(getCurrentRun()!.shielded);
        // Abort on a later tick. An abort inside the thunk itself is not
        // seen (a known bug in `settleOrAbort`, outside of this test).
        yield* promise(() => {
          setTimeout(() => controller.abort(), 0);
          return new Promise(() => {});
        });
      } finally {
        flags.push(getCurrentRun()!.shielded);
        // A cleanup await resumes in a new driver step, still shielded.
        yield* promise(() => Promise.resolve());
        flags.push(getCurrentRun()!.shielded);
      }
    }).runAsyncWith({ signal: controller.signal });

    await expect(running).rejects.toBeInstanceOf(CancelledError);
    expect(flags).toEqual([false, true, true]);
    expect(getCurrentRun()).toBeUndefined();
  });

  test("shielded is true while run() unwinds after an unhandled effect", () => {
    const flags: boolean[] = [];
    const prog = program(function* () {
      try {
        flags.push(getCurrentRun()!.shielded);
        yield* Inner();
      } finally {
        flags.push(getCurrentRun()!.shielded);
      }
    });
    // Cast: the effect is left unhandled on purpose, which the typestate gate of `run` forbids.
    const unchecked = prog as unknown as Program<never, void, []>;
    expect(() => unchecked.run()).toThrow("Unhandled effect: Inner");
    expect(flags).toEqual([false, true]);
    expect(getCurrentRun()).toBeUndefined();
  });

  test("the previous context comes back when a step throws", async () => {
    const failing = program(function* () {
      throw new Error("boom");
    });
    await expect(failing.runAsync()).rejects.toThrow("boom");
    expect(() => failing.run()).toThrow("boom");
    expect(getCurrentRun()).toBeUndefined();
  });
});
