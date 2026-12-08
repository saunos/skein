/**
 * Cost of acquire and release on a semaphore with no contention. A permit
 * is always free, so a fast path could resume without waiting.
 */
import { Semaphore } from "../src/concurrency/semaphore.ts";
import { program, promise } from "../src/effects/effect.ts";
import type { Case } from "./harness.ts";

const N = 100_000;

const sem = new Semaphore(1);
const live = new AbortController();

/** Plain `async`/`await`, as a lower bound for comparison. */
async function plainAcquire() {
  for (let i = 0; i < N; i++) (await sem.acquire(live.signal)).release();
}

const effectAcquire = program(function* () {
  for (let i = 0; i < N; i++) {
    const permit = yield* promise((signal) => sem.acquire(signal));
    permit.release();
  }
});

/** Try the fast path first; wait only when no permit is free. */
const effectTryAcquire = program(function* () {
  for (let i = 0; i < N; i++) {
    const permit = yield* promise(
      (signal) => sem.tryAcquire() ?? sem.acquire(signal),
    );
    permit.release();
  }
});

export const semaphoreCases: Case[] = [
  { name: "semaphore, plain await (reference)", ops: N, round: plainAcquire },
  {
    name: "semaphore, Await, with signal",
    ops: N,
    round: () => effectAcquire.runAsyncWith({ signal: live.signal }),
  },
  {
    name: "semaphore, tryAcquire fast path",
    ops: N,
    round: () => effectTryAcquire.runAsyncWith({ signal: live.signal }),
  },
];
