/**
 * Cost of sync-handled effects: through the sync driver (`run`) and through
 * the async driver (`runAsync`) when the program never awaits.
 *
 * The "depth 10" cases put the handler 10 `Program` frames away from the
 * effect. Each frame between them forwards the effect with `yield`, so these
 * cases show the cost of forwarding.
 */
import { type Program, effect, program, resume } from "../src/effects/effect.ts";
import type { Case } from "./harness.ts";

const N = 200_000;

const Tick = effect("Tick")<void, void>();
/** An effect that nobody performs. Each wrapper frame handles it, so each frame has a handler table to look in. */
const Other = effect("Other")<void, void>();

const loop = program(function* () {
  for (let i = 0; i < N; i++) yield* Tick();
});

/**
 * Wrap `inner` in `depth - 1` frames that do not handle `Tick`, then
 * handle `Tick` in the outermost frame.
 *
 * The wrapper loop loses the precise effect type, so the result is cast to
 * a program with no effects left. That is true: only `Tick` is performed,
 * and the outermost frame handles it.
 */
function nest(inner: Loose, depth: number): Program<never, void, []> {
  let current = inner;
  for (let i = 1; i < depth; i++) {
    const child = current;
    current = program(function* () {
      yield* child;
    }).handle(Other, () => resume()) as Loose;
  }
  return current.handle(Tick, () => resume()) as Program<never, void, []>;
}

/**
 * A program with an effect set that the type checker does not follow.
 * `any` here is deliberate: the effect set changes in a loop, which the
 * typestate builder cannot express.
 */
type Loose = Program<any, void, []>;

const depth1 = nest(loop, 1);
const depth10 = nest(loop, 10);

export const syncEffectCases: Case[] = [
  { name: "sync effect, run, depth 1", ops: N, round: () => depth1.run() },
  { name: "sync effect, run, depth 10", ops: N, round: () => depth10.run() },
  {
    name: "sync effect, runAsync, depth 1",
    ops: N,
    round: () => depth1.runAsync(),
  },
  {
    name: "sync effect, runAsync, depth 10",
    ops: N,
    round: () => depth10.runAsync(),
  },
];
