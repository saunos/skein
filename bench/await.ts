/**
 * Cost of one `Await` whose promise is already resolved. This is the
 * per-await overhead of the driver: the `await`, the microtask hop and, with
 * a signal, the race and the abort listener in `settleOrAbort`.
 */
import { program, promise } from "../src/effects/effect.ts";
import type { Case } from "./harness.ts";

const N = 100_000;

const awaits = program(function* () {
  for (let i = 0; i < N; i++) yield* promise(() => Promise.resolve(i));
});

/** The thunk returns the value itself: the synchronous fast path. */
const syncAwaits = program(function* () {
  for (let i = 0; i < N; i++) yield* promise(() => i);
});

/** A signal that can abort, so the driver takes the race path. Nobody aborts it. */
const live = new AbortController();

/** Plain `async`/`await`, as a lower bound for comparison. */
async function plainAwaits() {
  for (let i = 0; i < N; i++) await Promise.resolve(i);
}

export const awaitCases: Case[] = [
  { name: "plain await (reference)", ops: N, round: plainAwaits },
  { name: "Await, no signal", ops: N, round: () => awaits.runAsync() },
  {
    name: "Await, with signal",
    ops: N,
    round: () => awaits.runAsyncWith({ signal: live.signal }),
  },
  {
    name: "Await, plain value, with signal",
    ops: N,
    round: () => syncAwaits.runAsyncWith({ signal: live.signal }),
  },
];
