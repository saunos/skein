import { describe, expect, test } from "bun:test";
import { CLOSED, Channel, EMPTY } from "../src/concurrency/channel.ts";

/** Resolves on the next macrotask: lets pending promise callbacks run. */
const flush = () => new Promise((r) => setTimeout(r, 0));

describe("Channel", () => {
  test("FIFO within capacity", async () => {
    const ch = new Channel<number>(3);
    await ch.send(1);
    await ch.send(2);
    expect(await ch.take()).toBe(1);
    expect(await ch.take()).toBe(2);
  });

  test("send blocks while full, until a take frees a slot", async () => {
    const ch = new Channel<number>(1);
    await ch.send(1);
    let sent = false;
    const blocked = ch.send(2).then((ok) => (sent = ok));
    await flush();
    expect(sent).toBe(false);
    expect(await ch.take()).toBe(1);
    await blocked;
    expect(sent).toBe(true);
    expect(await ch.take()).toBe(2);
  });

  test("take blocks while empty, and gets a direct hand-off", async () => {
    const ch = new Channel<string>(1);
    const pending = ch.take();
    await ch.send("x");
    expect(await pending).toBe("x");
    expect(ch.size).toBe(0);
  });

  test("close drains buffered values, then reports CLOSED", async () => {
    const ch = new Channel<number>(2);
    await ch.send(1);
    ch.close();
    expect(await ch.send(2)).toBe(false);
    expect(await ch.take()).toBe(1);
    expect(await ch.take()).toBe(CLOSED);
  });

  test("close releases blocked takers and senders", async () => {
    const empty = new Channel<number>(1);
    const taker = empty.take();
    empty.close();
    expect(await taker).toBe(CLOSED);

    const full = new Channel<number>(1);
    await full.send(1);
    const sender = full.send(2);
    full.close();
    expect(await sender).toBe(false);
  });

  test("an aborted send or take gives up and leaves the queue intact", async () => {
    const full = new Channel<number>(1);
    await full.send(1);
    expect(await full.send(2, AbortSignal.timeout(5))).toBe(false);
    expect(await full.take()).toBe(1);
    expect(full.size).toBe(0); // the aborted value was never enqueued

    const empty = new Channel<number>(1);
    expect(await empty.take(AbortSignal.timeout(5))).toBe(CLOSED);
    await empty.send(7); // no stale taker swallows it
    expect(await empty.take()).toBe(7);
  });

  test("trySend never waits", () => {
    const ch = new Channel<number>(1);
    expect(ch.trySend(1)).toBe(true);
    expect(ch.trySend(2)).toBe(false);
  });

  test("for await reads until closed and drained; using closes", async () => {
    const received: number[] = [];
    {
      using ch = new Channel<number>(5);
      for (const n of [1, 2, 3]) await ch.send(n);
      queueMicrotask(() => ch.close());
      for await (const n of ch) received.push(n);
    }
    expect(received).toEqual([1, 2, 3]);

    let leaked: Channel<number>;
    {
      using ch = new Channel<number>(1);
      leaked = ch;
    }
    expect(leaked.closed).toBe(true);
  });
});

describe("Channel.tryTake", () => {
  test("gives a buffered value, EMPTY when open and empty, CLOSED when closed and drained", () => {
    const ch = new Channel<number>(2);
    expect(ch.tryTake()).toBe(EMPTY);
    ch.trySend(1);
    expect(ch.tryTake()).toBe(1);
    expect(ch.tryTake()).toBe(EMPTY);
    ch.trySend(2);
    ch.close();
    expect(ch.tryTake()).toBe(2);
    expect(ch.tryTake()).toBe(CLOSED);
  });

  test("undefined is a value, not EMPTY", () => {
    const ch = new Channel<undefined>(1);
    ch.trySend(undefined);
    expect(ch.tryTake()).toBeUndefined();
    expect(ch.tryTake()).toBe(EMPTY);
  });

  test("admits a waiting sender when it frees a slot", async () => {
    const ch = new Channel<number>(1);
    ch.trySend(1);
    const sent = ch.send(2); // waits: the buffer is full
    expect(ch.tryTake()).toBe(1);
    expect(await sent).toBe(true);
    expect(ch.tryTake()).toBe(2);
  });
});
