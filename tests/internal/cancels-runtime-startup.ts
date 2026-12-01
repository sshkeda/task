import { expect } from "bun:test";

import { Effect } from "effect";

import {
  EXIT_CODE_AFTER_SIGHUP,
  EXIT_CODE_AFTER_SIGINT,
  EXIT_CODE_AFTER_SIGTERM,
} from "../shared/exit-codes-after-stop-signals.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { startTaskProcess } from "../shared/run-task-processes.ts";
import {
  expectNoRunDirectoryOrBothRunLines,
  linesBetweenTheRunLines,
} from "../shared/split-run-lines.ts";

const STOP_SIGNALS = [
  ["INT", EXIT_CODE_AFTER_SIGINT, "stopping: press ctrl-c again to force"],
  ["TERM", EXIT_CODE_AFTER_SIGTERM, "stopping: send SIGTERM or press ctrl-c again to force"],
  ["HUP", EXIT_CODE_AFTER_SIGHUP, "stopping: send SIGTERM or press ctrl-c to force"],
] as const;

const PAUSED_DISCOVERY_SOURCE = `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (!import.meta.main && Bun.isMainThread) {
  process.stderr.write("discovery paused\\n");
  await new Promise(() => {});
}
export default Task.make({ name: "main", run: Effect.log("ROOT EXECUTED") });`;

export const discovery = makeTest(
  "SIGINT, SIGTERM and SIGHUP cancel task discovery",
  Effect.scoped(
    Effect.gen(function* () {
      for (const [signal, exitCode, stoppingLine] of STOP_SIGNALS) {
        const project = yield* makeProject({ "main.ts": PAUSED_DISCOVERY_SOURCE });
        const command = yield* startTaskProcess(project, "main.ts");
        yield* command.waitForLine("discovery paused");
        yield* command.sendSignal(signal);
        const result = yield* command.waitForExit;
        expect(result.exitCode, result.standardError).toBe(exitCode);
        expect(linesBetweenTheRunLines(result.standardError)).toEqual([
          "discovery paused",
          stoppingLine,
          "stopped: 0 of 0 tasks, <seconds>",
        ]);
        yield* expectNoRunDirectoryOrBothRunLines(result.standardError);
      }
    }),
  ),
);
