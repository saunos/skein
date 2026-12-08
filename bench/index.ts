/**
 * Run all benchmarks and print one Markdown table.
 *
 * Run: bun run bench
 */
import { awaitCases } from "./await.ts";
import { channelCases } from "./channel-pipeline.ts";
import { printTable, runCases } from "./harness.ts";
import { semaphoreCases } from "./semaphore.ts";
import { syncEffectCases } from "./sync-effects.ts";

const results = await runCases([
  ...syncEffectCases,
  ...awaitCases,
  ...semaphoreCases,
  ...channelCases,
]);
console.log(`Bun ${Bun.version}, ${process.platform}/${process.arch}\n`);
printTable(results);
