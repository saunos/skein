import { cancel, effect, program, resume } from "@saunos/effects/effects";

// 1. Declare effects: tag, payload type, resume type.
const Log = effect("Log")<string>();
const FileRead = effect("FileRead")<string, string>();
const Cancel = effect("Cancel")<string, never>();

// 2. Write the program. Its effect set is inferred from what it yields.
const readConfig = program(function* () {
  yield* Log("Starting...");
  const config = yield* FileRead("config.toml");
  if (config.length === 0) yield* Cancel("empty config");
  yield* Log(`Read ${config.length} bytes`);
  return config.trim();
});

// 3. Attach handlers. `.run()` only type-checks once every effect is handled.
const result = readConfig
  .handle(Log, (msg) => {
    console.log(`[log] ${msg}`);
    return resume();
  })
  .handle(FileRead, (path) => resume(`# ${path}\nkey = "value"\n`))
  .handle(Cancel, (reason) => cancel(new Error(reason)))
  .run();

console.log("sync result:", result);

// Same program, async interpretation backed by the real filesystem.
const real = await readConfig
  .handleAll({
    Log: (msg) => (console.log(`[log] ${msg}`), resume()),
    Cancel: (reason) => cancel(`cancelled: ${reason}`),
  })
  .handleAsync(FileRead, async (path) =>
    resume(
      await Bun.file(path)
        .text()
        .catch(() => ""),
    ),
  )
  .runAsync();

console.log("async result:", real);
