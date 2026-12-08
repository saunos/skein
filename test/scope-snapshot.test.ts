import { describe, expect, test } from "bun:test";
import {
  type ScopeSnapshot,
  Scope,
  formatSnapshot,
  sleep,
} from "../src/concurrency/scope.ts";

/** Resolves after pending promise callbacks and timers of 0 ms have run. */
const flush = () => sleep(1);

describe("Scope.snapshot (plain async)", () => {
  test("shows running tasks with their label, and leaves out settled tasks", async () => {
    await using scope = new Scope("server");
    scope.spawn("accept", async (task) => {
      task.waitingOn = "socket accept";
      await sleep(10_000, task.signal);
    });
    const done = scope.spawn("quick", async () => {});
    await done.settled;
    expect(scope.snapshot()).toEqual({
      name: "server",
      closing: false,
      cancelled: false,
      tasks: [{ name: "accept", state: "running", waitingOn: "socket accept" }],
      children: [],
    });
  });

  test("a cancelled task that still cleans up is cancelling", async () => {
    await using scope = new Scope("s");
    const { promise: release, resolve } = Promise.withResolvers<void>();
    const task = scope.spawn("slow-stop", async (t) => {
      await sleep(10_000, t.signal);
      await release; // cleanup that takes a while
    });
    task.cancel();
    await flush();
    expect(scope.snapshot().tasks).toEqual([
      { name: "slow-stop", state: "cancelling" },
    ]);
    resolve();
    await task.settled;
    expect(scope.snapshot().tasks).toEqual([]);
  });

  test("shows child scopes until their unwind ends", async () => {
    await using scope = new Scope("root");
    const conn = scope.child("conn-1");
    conn.spawn("handler", (t) => sleep(10_000, t.signal));
    expect(scope.snapshot().children.map((c) => c.name)).toEqual(["conn-1"]);
    expect(scope.snapshot().children[0]!.tasks.map((t) => t.name)).toEqual([
      "handler",
    ]);
    conn.cancel("closed");
    expect(scope.snapshot().children[0]!.cancelled).toBe(true);
    await conn[Symbol.asyncDispose]();
    expect(scope.snapshot().children).toEqual([]);
  });

  test("closing is true after disposal started", async () => {
    const scope = new Scope("s");
    const disposing = scope[Symbol.asyncDispose]();
    expect(scope.snapshot().closing).toBe(true);
    await disposing;
  });
});

describe("formatSnapshot", () => {
  const snapshot: ScopeSnapshot = {
    name: "server",
    closing: false,
    cancelled: false,
    tasks: [{ name: "accept", state: "running", waitingOn: "skein/Await" }],
    children: [
      {
        name: "conn-42",
        closing: false,
        cancelled: true,
        tasks: [
          { name: "handler", state: "cancelling", waitingOn: "db/Query" },
          { name: "logger", state: "running" },
        ],
        children: [],
      },
      {
        name: "conn-43",
        closing: true,
        cancelled: true,
        tasks: [],
        children: [],
      },
    ],
  };

  test("gives an indented text tree", () => {
    expect(formatSnapshot(snapshot)).toBe(
      [
        'scope "server" (open)',
        '├─ task "accept" running, waiting on skein/Await',
        '├─ scope "conn-42" (cancelled)',
        '│  ├─ task "handler" cancelling, waiting on db/Query',
        '│  └─ task "logger" running',
        '└─ scope "conn-43" (closing, cancelled)',
      ].join("\n"),
    );
  });

  test("quotes names, so a line break in a name cannot break the tree", () => {
    const text = formatSnapshot({
      ...snapshot,
      name: 'a"b\nc',
      tasks: [],
      children: [],
    });
    expect(text).toBe('scope "a\\"b\\nc" (open)');
  });

  test("console.log of a Scope shows the tree", async () => {
    await using scope = new Scope("s");
    scope.spawn("t", (task) => sleep(10_000, task.signal));
    expect(Bun.inspect(scope)).toBe(formatSnapshot(scope.snapshot()));
    expect(Bun.inspect(scope)).toBe('scope "s" (open)\n└─ task "t" running');
  });
});
