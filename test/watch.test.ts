import { describe, expect, test } from "bun:test";
import { CLOSED } from "../src/concurrency/channel.ts";
import { Watch } from "../src/concurrency/watch.ts";

/** Resolves on the next macrotask: lets pending promise callbacks run. */
const flush = () => new Promise((r) => setTimeout(r, 0));

describe("Watch", () => {
  test("holds a value and counts versions", () => {
    const w = new Watch("a");
    expect(w.value).toBe("a");
    expect(w.version).toBe(0);
    w.set("b");
    expect(w.value).toBe("b");
    expect(w.version).toBe(1);
  });

  test("a new subscription waits for the next set", async () => {
    const w = new Watch(0);
    using sub = w.subscribe();
    let got: number | typeof CLOSED | undefined;
    const pending = sub.next().then((v) => (got = v));
    await flush();
    expect(got).toBeUndefined();
    w.set(1);
    await pending;
    expect(got).toBe(1);
  });

  test("conflates: a slow reader gets only the newest value", async () => {
    const w = new Watch(0);
    using sub = w.subscribe();
    w.set(1);
    w.set(2);
    w.set(3);
    expect(await sub.next()).toBe(3);
  });

  test("every subscriber sees the change", async () => {
    const w = new Watch(0);
    using a = w.subscribe();
    using b = w.subscribe();
    expect(w.subscribers).toBe(2);
    const both = Promise.all([a.next(), b.next()]);
    w.set(7);
    expect(await both).toEqual([7, 7]);
  });

  test("a set of an equal value is still a change", async () => {
    const w = new Watch(1);
    using sub = w.subscribe();
    w.set(1);
    expect(await sub.next()).toBe(1);
    expect(w.version).toBe(1);
  });

  test("close drains the last unseen value, then reports CLOSED", async () => {
    const w = new Watch(0);
    using sub = w.subscribe();
    w.set(5);
    w.close();
    expect(w.set(6)).toBe(false);
    expect(w.value).toBe(5);
    expect(await sub.next()).toBe(5);
    expect(await sub.next()).toBe(CLOSED);
  });

  test("close wakes a waiting reader with CLOSED", async () => {
    const w = new Watch(0);
    const sub = w.subscribe();
    const pending = sub.next();
    w.close();
    expect(await pending).toBe(CLOSED);
    expect(w.subscribers).toBe(0);
  });

  test("subscribe on a closed watch ends at once", async () => {
    const w = new Watch(0);
    w.close();
    const sub = w.subscribe();
    expect(await sub.next()).toBe(CLOSED);
    expect(w.subscribers).toBe(0);
  });

  test("dispose unsubscribes and wakes a waiting next with CLOSED", async () => {
    const w = new Watch(0);
    const sub = w.subscribe();
    const pending = sub.next();
    sub[Symbol.dispose]();
    expect(await pending).toBe(CLOSED);
    expect(w.subscribers).toBe(0);
    w.set(1);
    expect(await sub.next()).toBe(CLOSED);
  });

  test("an abort makes next return CLOSED, and the subscription stays usable", async () => {
    const w = new Watch(0);
    using sub = w.subscribe();
    const controller = new AbortController();
    const pending = sub.next(controller.signal);
    controller.abort();
    expect(await pending).toBe(CLOSED);
    w.set(1);
    expect(await sub.next()).toBe(1);
  });

  test("stream yields changes until close", async () => {
    const w = new Watch(0);
    using sub = w.subscribe();
    const seen: number[] = [];
    const reading = (async () => {
      for await (const v of sub) seen.push(v);
    })();
    w.set(1);
    await flush();
    w.set(2);
    await flush();
    w.close();
    await reading;
    expect(seen).toEqual([1, 2]);
  });
});
