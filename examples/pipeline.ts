/**
 * A graceful producer/consumer shutdown with the Scope effects.
 *
 * The body registers three entries on the scope's stack. When the body ends,
 * the scope unwinds them in reverse order:
 *   1. stop the producer,
 *   2. close the queue,
 *   3. wait until the consumer has read every value in the queue.
 * So no value that the queue accepted is lost.
 *
 * Run: bun examples/pipeline.ts
 */
import { CLOSED, Channel, sleep } from "@saunos/effects/concurrency";
import {
  promise,
  defer,
  effect,
  program,
  resume,
  scoped,
  spawn,
  use,
} from "@saunos/effects/effects";

/** Report progress. Attached with `.handle(Log, ...)` when running the pipeline. */
const Log = effect("Log")<string>();

/** What the producer got into the queue. */
const stats = { sent: 0 };

/**
 * Send 0, 1, 2, ... until the task is stopped.
 *
 * A stopped task does not return: the driver stops waiting at once, and
 * the run of the task rejects with `CancelledError` (that is not a failure
 * of the scope). So the count is done inside the thunk, when `send` really
 * accepts the value, and not after the `yield*`. Code after the `yield*`
 * does not run if the abort wins the race, also when `send` has accepted the value.
 */
const produce = (queue: Channel<number>) =>
  program(function* () {
    try {
      while (true) {
        yield* promise((signal) =>
          queue.send(stats.sent, signal).then((ok) => ok && void stats.sent++),
        );
      }
    } finally {
      // Cleanup can perform effects, also after a cancel.
      yield* Log(`producer: stopped after ${stats.sent} values`);
    }
  });

/** Read until the queue is closed and empty. Returns the values, in order. */
const consume = (queue: Channel<number>) =>
  program(function* () {
    const seen: number[] = [];
    while (true) {
      const value = yield* promise((signal) => queue.take(signal));
      if (value === CLOSED) break;
      yield* promise(() => sleep(1)); // slow work: the queue fills up
      seen.push(value);
    }
    yield* Log(`consumer: drained, ${seen.length} values`);
    return seen;
  });

const pipeline = scoped("pipeline", function* () {
  const queue = new Channel<number>(10);
  const consumer = yield* spawn("consumer", consume(queue));
  yield* defer(() => consumer.settled); // 3. wait until the consumer drains the queue
  yield* use(queue); //                    2. close the queue
  yield* spawn("producer", produce(queue)); // 1. stop the producer

  yield* promise((signal) => sleep(50, signal));
  yield* Log("body: done, the scope now shuts down");
  // The tasks still run here. The scope stops them after the body returns.
  return consumer;
});

const consumer = await pipeline
  .handle(Log, (line) => (console.log(line), resume()))
  .runAsync();
const sent = stats.sent;
const seen = await consumer.result;
const lost = sent - seen.length;
const inOrder = seen.every((value, i) => value === i);
console.log(
  `sent ${sent}, received ${seen.length}, lost ${lost}, in order: ${inOrder}`,
);
if (lost !== 0 || !inOrder) process.exit(1);
