/**
 * A producer and a consumer task in `scoped`, connected by a buffered
 * channel. This is the "real pipeline" case: spawn, the scope Await
 * handler, the race with the task signal, and the channel wait queues.
 */
import { CLOSED, Channel, EMPTY } from "../src/concurrency/channel.ts";
import { program, promise } from "../src/effects/effect.ts";
import { join, scoped, spawn } from "../src/effects/scoped.ts";
import type { Case } from "./harness.ts";

const N = 50_000;
const CAPACITY = 64;

/**
 * One run of the pipeline. Makes a new channel each time, so the rounds are
 * independent. With `fast`, send and take try the synchronous path first
 * (`trySend`, `tryTake`) and wait only when they must.
 */
function pipeline(fast: boolean) {
  return scoped(function* () {
    const queue = new Channel<number>(CAPACITY);
    const consumer = yield* spawn(
      "consumer",
      program(function* () {
        let sum = 0;
        while (true) {
          const value = yield* promise((signal) => {
            if (!fast) return queue.take(signal);
            const now = queue.tryTake();
            return now === EMPTY ? queue.take(signal) : now;
          });
          if (value === CLOSED) return sum;
          sum += value;
        }
      }),
    );
    for (let i = 0; i < N; i++) {
      yield* promise((signal) =>
        fast && queue.trySend(i) ? true : queue.send(i, signal),
      );
    }
    queue.close();
    return yield* join(consumer);
  });
}

export const channelCases: Case[] = [
  {
    name: "channel pipeline, scoped, 2 tasks",
    ops: N,
    round: () => pipeline(false).runAsync(),
  },
  {
    name: "channel pipeline, trySend/tryTake",
    ops: N,
    round: () => pipeline(true).runAsync(),
  },
];
