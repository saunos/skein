import { describe, expect, test } from "bun:test";
import { type ScopeSnapshot, sleep } from "../src/concurrency/scope.ts";
import { effect, program, promise, resume } from "../src/effects/effect.ts";
import {
  child,
  join,
  scopeSnapshot,
  scoped,
  spawn,
} from "../src/effects/scoped.ts";

/** Resolves after pending promise callbacks and timers of 0 ms have run. */
const flush = () => sleep(1);

describe("snapshots of effect tasks in scoped", () => {
  const Query = effect("db/Query")<string, string>();

  test("a stuck task shows the effect or label that it waits on", async () => {
    const snap = await scoped("server", function* () {
      yield* spawn(
        "labelled",
        program(function* () {
          yield* promise((s) => sleep(10_000, s), "cache/fill");
        }),
      );
      yield* spawn(
        "unlabelled",
        program(function* () {
          yield* promise((s) => sleep(10_000, s));
        }),
      );
      yield* spawn(
        "query",
        program(function* () {
          return yield* Query("select 1");
        }),
      );
      yield* promise(() => flush());
      return yield* scopeSnapshot();
    })
      .handleAsync(Query, async (_sql, signal) => {
        await sleep(10_000, signal);
        return resume("row");
      })
      .runAsync();

    expect(snap.tasks).toEqual([
      { name: "labelled", state: "running", waitingOn: "cache/fill" },
      { name: "unlabelled", state: "running", waitingOn: "skein/Await" },
      { name: "query", state: "running", waitingOn: "db/Query" },
    ]);
  });

  test("the label follows the current wait, and a join is labelled with the task name", async () => {
    const snap = await scoped(function* () {
      const worker = yield* spawn(
        "worker",
        program(function* () {
          yield* promise(() => sleep(1), "step 1");
          yield* promise((s) => sleep(10_000, s), "step 2");
        }),
      );
      yield* spawn(
        "waiter",
        program(function* () {
          yield* join(worker);
        }),
      );
      yield* promise(() => sleep(20));
      return yield* scopeSnapshot();
    }).runAsync();
    expect(snap.tasks).toEqual([
      { name: "worker", state: "running", waitingOn: "step 2" },
      { name: "waiter", state: "running", waitingOn: 'skein/join("worker")' },
    ]);
  });

  test("a child handle gives the snapshot of its scope, also from outside code", async () => {
    let handleSnapshot: (() => ScopeSnapshot) | undefined;
    const outer = await scoped("root", function* () {
      const requests = yield* child("requests");
      handleSnapshot = requests.snapshot;
      requests.spawn(
        "req-1",
        program(function* () {
          yield* promise((s) => sleep(10_000, s), "http/read");
        }),
      );
      yield* promise(() => flush());
      return { fromHandle: requests.snapshot(), fromBody: yield* scopeSnapshot() };
    }).runAsync();

    expect(outer.fromHandle.tasks).toEqual([
      { name: "req-1", state: "running", waitingOn: "http/read" },
    ]);
    expect(outer.fromBody.children).toEqual([outer.fromHandle]);
    // After the run, the child scope has unwound: no tasks are left.
    expect(handleSnapshot!().tasks).toEqual([]);
  });
});

describe("RunOptions.onSuspend", () => {
  test("is called with the label at the start of a wait and with undefined at the end", async () => {
    const calls: (string | undefined)[] = [];
    await program(function* () {
      yield* promise(() => sleep(1), "first");
      yield* promise(() => 42, "fast path: no call");
      yield* promise(() => Promise.resolve(), undefined);
    }).runAsyncWith({ onSuspend: (label) => calls.push(label) });
    expect(calls).toEqual([
      "first",
      undefined,
      "skein/Await",
      undefined,
    ]);
  });

  test("its errors do not break the run", async () => {
    const result = await program(function* () {
      return yield* promise(() => Promise.resolve("ok"));
    }).runAsyncWith({
      onSuspend: () => {
        throw new Error("hook failed");
      },
    });
    expect(result).toBe("ok");
  });
});
