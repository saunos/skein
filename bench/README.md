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

## After step 2 (interrupt at effects)

Each handled effect now runs an interrupt check (and, with `yieldEvery`,
a counter). Same machine as the baseline.

| case                               | median ms | ops/s      |
| ---------------------------------- | --------- | ---------- |
| sync effect, run, depth 1          | 48.84     | 4,094,644  |
| sync effect, run, depth 10         | 208.85    | 957,624    |
| sync effect, runAsync, depth 1     | 57.82     | 3,459,125  |
| sync effect, runAsync, depth 10    | 217.89    | 917,895    |
| plain await (reference)            | 2.38      | 41,945,570 |
| Await, no signal                   | 40.22     | 2,486,343  |
| Await, with signal                 | 86.64     | 1,154,143  |
| semaphore, plain await (reference) | 7.43      | 13,467,032 |
| semaphore, Await, with signal      | 95.23     | 1,050,092  |
| channel pipeline, scoped, 2 tasks  | 169.91    | 294,277    |

- Sync effects through `runAsync` cost about 4% more (about 10 ns for
  each handled effect: one read of `signal.aborted`). `run()` does not
  check, because its signal never aborts.
- Do not put an arrow function in the main loop of `iterate` that
  captures `it` or `outcome`. A first version did, and it made sync
  effects about 10% slower at depth 10, because the engine allocated a
  scope object for each loop iteration.
- Awaits, the semaphore and the pipeline are within run-to-run noise.

## After step 3 (synchronous fast path)

New cases: a thunk that returns a plain value, `tryAcquire` before
`acquire`, and the pipeline with `trySend` / `tryTake`. Same machine.

| case                               | median ms | ops/s      |
| ---------------------------------- | --------- | ---------- |
| sync effect, run, depth 1          | 49.51     | 4,039,415  |
| sync effect, run, depth 10         | 210.61    | 949,615    |
| sync effect, runAsync, depth 1     | 58.75     | 3,404,258  |
| sync effect, runAsync, depth 10    | 219.69    | 910,394    |
| plain await (reference)            | 2.42      | 41,308,095 |
| Await, no signal                   | 42.53     | 2,351,489  |
| Await, with signal                 | 88.61     | 1,128,591  |
| Await, plain value, with signal    | 38.30     | 2,611,040  |
| semaphore, plain await (reference) | 7.95      | 12,582,177 |
| semaphore, Await, with signal      | 94.78     | 1,055,088  |
| semaphore, tryAcquire fast path    | 39.64     | 2,522,564  |
| channel pipeline, scoped, 2 tasks  | 172.67    | 289,569    |
| channel pipeline, trySend/tryTake  | 81.61     | 612,692    |

- An await of a plain value costs about 0.38 µs, against 0.88 µs for an
  await of a resolved promise with a signal: 2.3 times faster.
- `tryAcquire` first: 2.4 times faster than `acquire` alone.
- The pipeline with `trySend` / `tryTake`: 2.1 times faster.
- Awaits of promises did not change: they still need the race and the
  microtask.

## After steps 4 and 5 (clock, scope snapshot)

All steps of the plan are done. Same machine.

| case                               | median ms | ops/s      |
| ---------------------------------- | --------- | ---------- |
| sync effect, run, depth 1          | 49.35     | 4,052,699  |
| sync effect, run, depth 10         | 213.18    | 938,163    |
| sync effect, runAsync, depth 1     | 59.03     | 3,387,883  |
| sync effect, runAsync, depth 10    | 219.97    | 909,229    |
| plain await (reference)            | 2.48      | 40,334,095 |
| Await, no signal                   | 42.41     | 2,358,157  |
| Await, with signal                 | 89.94     | 1,111,839  |
| Await, plain value, with signal    | 36.58     | 2,733,681  |
| semaphore, plain await (reference) | 8.04      | 12,445,487 |
| semaphore, Await, with signal      | 93.76     | 1,066,500  |
| semaphore, tryAcquire fast path    | 39.45     | 2,535,087  |
| channel pipeline, scoped, 2 tasks  | 173.74    | 287,779    |
| channel pipeline, trySend/tryTake  | 81.34     | 614,713    |

- Against step 3: no change. All differences are in the noise (about 2%).
  The snapshot hook (`onSuspend`) and the clock field add no measurable
  cost.
- Against the baseline, the full plan:
  - Sync effects cost 3 to 6% more. This is the interrupt check at each
    handled effect (step 2).
  - Awaits of promises and the semaphore with `acquire`: no change (0 to 2%).
  - The pipeline in `scoped` costs about 5% more. The cost was already
    there after step 3 (172.67 ms), so it does not come from the snapshot.
    With `trySend` / `tryTake` the pipeline is 2.1 times faster than the
    baseline pipeline.
  - An await of a plain value is 2.4 times faster than an await of a
    resolved promise with a signal.
