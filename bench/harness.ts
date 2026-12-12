/**
 * A small benchmark harness. It is not part of `bun test`.
 *
 * Why not a benchmark library: the package has no runtime dependencies, and
 * these benchmarks only compare one version of the driver with the next one
 * on the same machine. A median of a few timed rounds is enough for that.
 */

/** One benchmark: a name, the number of operations in one round, and the round. */
export interface Case {
  readonly name: string;
  /** Operations in one call of `round`. Used to compute ops/s. */
  readonly ops: number;
  /** Do `ops` operations. Can be sync or async. */
  readonly round: () => unknown;
}

/** The result of one benchmark. */
export interface Result {
  readonly name: string;
  /** Median duration of one round, in milliseconds. */
  readonly medianMs: number;
  /** Operations per second, from the median round. */
  readonly opsPerSec: number;
}

const WARMUP_ROUNDS = 2;
const TIMED_ROUNDS = 7;

/**
 * Run each case: first some warm-up rounds (so the JIT compiles the hot
 * code), then timed rounds. Report the median round, because the median
 * ignores single slow rounds (for example, a garbage collection).
 *
 * Runs the cases one after the other, never at the same time, so that one
 * case cannot slow down another.
 */
export async function runCases(cases: readonly Case[]): Promise<Result[]> {
  const results: Result[] = [];
  for (const c of cases) {
    for (let i = 0; i < WARMUP_ROUNDS; i++) await c.round();
    const times: number[] = [];
    for (let i = 0; i < TIMED_ROUNDS; i++) {
      const start = Bun.nanoseconds();
      await c.round();
      times.push((Bun.nanoseconds() - start) / 1e6);
    }
    times.sort((a, b) => a - b);
    const medianMs = times[Math.floor(times.length / 2)]!;
    results.push({
      name: c.name,
      medianMs,
      opsPerSec: c.ops / (medianMs / 1000),
    });
  }
  return results;
}

/** Print the results as a Markdown table, so it can go into `bench/README.md`. */
export function printTable(results: readonly Result[]): void {
  const rows = results.map((r) => [
    r.name,
    r.medianMs.toFixed(2),
    Math.round(r.opsPerSec).toLocaleString("en-US"),
  ]);
  const header = ["case", "median ms", "ops/s"];
  const widths = header.map((h, i) =>
    Math.max(h.length, ...rows.map((row) => row[i]!.length)),
  );
  const line = (cells: readonly string[]) =>
    `| ${cells.map((cell, i) => cell.padEnd(widths[i]!)).join(" | ")} |`;
  console.log(line(header));
  console.log(`| ${widths.map((w) => "-".repeat(w)).join(" | ")} |`);
  for (const row of rows) console.log(line(row));
}
