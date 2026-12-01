import { expect } from "bun:test";

import { Effect, Schema } from "effect";

import { read, write } from "../../../shared/access-files.ts";
import {
  EXIT_CODE_AFTER_SIGINT,
  EXIT_CODE_AFTER_SIGTERM,
} from "../../../shared/exit-codes-after-stop-signals.ts";
import { makeProject } from "../../../shared/make-projects.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { startTaskProcess } from "../../../shared/run-task-processes.ts";
import {
  killWhenDone,
  parseProcessIds,
  SPAWNING_SERVER,
  waitUntilEnded,
} from "../../../shared/watch-run-processes.ts";

const RECORDING_STOPS_UNTIL_GO = `import { appendFileSync, existsSync } from "node:fs";
const isRunProcess = Bun.main.endsWith("start-the-run.ts");
if (Bun.isMainThread) {
  for (const signal of ["SIGINT", "SIGTERM"]) {
    process.on(signal, () => {
      if (isRunProcess) {
        appendFileSync("received", \`\${signal}\\n\`);
      } else {
        console.error(\`supervisor got \${signal}\`);
      }
    });
  }
  if (isRunProcess) {
    console.error(\`starting \${process.pid}\`);
    while (!existsSync("go")) {
      Bun.sleepSync(50);
    }
  }
}`;

const decodeProcessId = Schema.decodeUnknownEffect(
  Schema.TupleWithRest(Schema.Tuple([Schema.Finite]), [Schema.Finite]),
);

export const stopsInOrderBeforeReady = makeTest(
  "SIGINT then SIGTERM to a run whose process is still starting are held until it is ready, and the run never receives SIGTERM before SIGINT",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "bunfig.toml": 'preload = ["./record-stops.ts"]\n',
        "record-stops.ts": RECORDING_STOPS_UNTIL_GO,
        "main.ts": SPAWNING_SERVER("spawned"),
      });
      const command = yield* startTaskProcess(project, "main.ts");
      const [starting] = yield* decodeProcessId(
        parseProcessIds(yield* command.waitForLine("starting")),
      );
      yield* killWhenDone([starting]);
      yield* command.sendSignal("INT");
      yield* command.waitForLine("supervisor got SIGINT");
      yield* command.sendSignal("TERM");
      yield* command.waitForLine("supervisor got SIGTERM");
      yield* write(`${project.directory}/go`, "");
      const exited = yield* command.waitForExit;
      const received = yield* read(`${project.directory}/received`);
      const endedOnSigterm = exited.exitCode === EXIT_CODE_AFTER_SIGTERM;
      expect(received).toBe(endedOnSigterm ? "SIGINT\nSIGTERM\n" : received);
      expect(["SIGINT\n", "SIGINT\nSIGTERM\n"]).toContain(received);
      expect(endedOnSigterm ? EXIT_CODE_AFTER_SIGTERM : EXIT_CODE_AFTER_SIGINT).toBe(
        exited.exitCode,
      );
      yield* waitUntilEnded(starting);
    }),
  ),
);
