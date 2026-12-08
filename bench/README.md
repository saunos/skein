# Benchmarks

These benchmarks measure the overhead of the effect driver and of the
concurrency primitives. Use them to compare one version of the driver with
the next version on the same machine. Do not compare numbers from different
machines.

Run:

```sh
bun run bench
```

Each case runs 2 warm-up rounds and 7 timed rounds. The table shows the
median round.

## Cases

| File | What it measures |
| --- | --- |
| `sync-effects.ts` | Sync-handled effects through `run` and `runAsync`. "Depth 10" puts the handler 10 `Program` frames away from the effect. |
| `await.ts` | One `Await` of a promise that is already resolved, with and without a signal. "Plain await" is the lower bound. |
| `semaphore.ts` | Acquire and release with no contention. |
| `channel-pipeline.ts` | A producer and a consumer task in `scoped`, connected by a channel with capacity 64. |

## Baseline

Before the driver changes in `.local/plan.md` (steps 1 to 3).
Bun 1.4.5, darwin/arm64.

| case                               | median ms | ops/s      |
| ---------------------------------- | --------- | ---------- |
| sync effect, run, depth 1          | 48.00     | 4,166,924  |
| sync effect, run, depth 10         | 202.51    | 987,614    |
| sync effect, runAsync, depth 1     | 55.59     | 3,598,066  |
| sync effect, runAsync, depth 10    | 210.33    | 950,866    |
| plain await (reference)            | 2.56      | 39,126,830 |
| Await, no signal                   | 42.61     | 2,347,124  |
| Await, with signal                 | 88.23     | 1,133,347  |
| semaphore, plain await (reference) | 7.89      | 12,672,464 |
| semaphore, Await, with signal      | 93.58     | 1,068,624  |
| channel pipeline, scoped, 2 tasks  | 165.20    | 302,662    |

## What the baseline shows

- One `Await` costs about 17 times a plain `await` with no signal, and
  about 35 times with a signal. The signal path adds a `Promise.race` and
  an abort listener for each await.
- Forwarding is expensive. Each `Program` frame between an effect and its
  handler adds about 0.08 µs per effect. With 10 frames, sync effects are
  about 4 times slower than with 1 frame.
- The channel pipeline does about 300k items per second. Each item costs
  two `Await`s (send and take) and the scope Await handler of the body.
