import { expect } from "bun:test";

import { Effect } from "effect";

import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { runTaskProcess } from "../shared/run-task-processes.ts";
import { linesBetweenTheRunLines } from "../shared/split-run-lines.ts";

const failsAtABoundary = (source: string, expectedLines: readonly string[]) =>
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({ "main.ts": source });
      const result = yield* runTaskProcess(project, "main.ts");
      expect(result.exitCode, result.standardError).toBe(1);
      expect(linesBetweenTheRunLines(result.standardError)).toEqual([...expectedLines]);
    }),
  );

export const moduleImport = makeTest(
  "discovery import failures name the module and the cause",
  failsAtABoundary(
    `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (!import.meta.main && Bun.isMainThread) {
  throw new Error("injected import failure");
}
export default Task.make({ name: "main", run: Effect.void });`,
    [
      "error: main.ts:4:13: Error: injected import failure",
      "error: could not import task module",
      "failed: 0 of 0 tasks, <seconds>",
    ],
  ),
);

export const workerImport = makeTest(
  "worker import failures report the task instead of hanging its result",
  failsAtABoundary(
    `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (!Bun.isMainThread) {
  throw new Error("injected worker import failure");
}
export default Task.make({ name: "main", run: Effect.void });`,
    [
      "error: [main] main.ts:4:13: Error: injected worker import failure",
      "error: [main] could not import task module",
      "error: [main] its output is in <run folder>/1.output",
      "ended: [main], <seconds>, failed",
      "recap: [main] 1.output | main.ts:4:13: Error: injected worker import failure",
      "failed: [main] (1 of 1 task), <seconds>",
    ],
  ),
);

export const workerExport = makeTest(
  "a task missing from the worker's registry reports its task",
  failsAtABoundary(
    `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Bun.isMainThread ? Task.make({ name: "main", run: Effect.void }) : undefined;`,
    [
      "error: [main] main.ts: TaskNotRegisteredInWorker: importing this file in a worker made no task named [main]",
      "error: [main] its output is in <run folder>/1.output",
      "ended: [main], <seconds>, failed",
      "recap: [main] 1.output | main.ts: TaskNotRegisteredInWorker: importing this file in a worker made no task named [main]",
      "failed: [main] (1 of 1 task), <seconds>",
    ],
  ),
);
