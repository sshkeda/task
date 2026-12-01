import { expect } from "bun:test";

import { Effect } from "effect";

import { read } from "../shared/access-files.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { findRunLinePath } from "../shared/name-output-files.ts";
import { runTaskProcess, startTaskProcess } from "../shared/run-task-processes.ts";

const FILE_LINE_COUNT = 5000;

const TIMED_OUT_LINE_COUNT = 300;

const SHOWN_FAILURE_CHARACTERS = 2000;

const expectedLines = (count: number) =>
  Array.from({ length: count }, (_unused, line) => `[main] line ${String(line)}`);

const readOutputFileLines = (standardError: string) =>
  Effect.map(read(`${findRunLinePath(standardError) ?? ""}1.output`), (file) =>
    file.trimEnd().split("\n"),
  );

const expectLinesThenPointerThenEnded = (fileLines: readonly string[], loggedCount: number) => {
  const pointerIndex = fileLines.findIndex((line) =>
    line.startsWith("error: [main] its output is in "),
  );
  expect(fileLines[0]).toStartWith("started: [main], ");
  expect(fileLines.filter((line) => line.startsWith("[main] "))).toEqual(
    expectedLines(loggedCount),
  );
  expect(pointerIndex).toBeGreaterThan(
    fileLines.lastIndexOf(`[main] line ${String(loggedCount - 1)}`),
  );
  expect(fileLines.at(-1)).toStartWith("ended: [main], ");
};

export const passedTaskFileComplete = makeTest(
  "a passed task's file holds its started line, every logged line in order and its ended line last",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  for (let line = 0; line < ${FILE_LINE_COUNT}; line++) yield* Effect.log(\`line \${line}\`);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError.slice(-SHOWN_FAILURE_CHARACTERS)).toBe(0);
      const fileLines = yield* readOutputFileLines(ran.standardError);
      expect(fileLines[0]).toStartWith("started: [main], ");
      expect(fileLines.slice(1, -1)).toEqual(expectedLines(FILE_LINE_COUNT));
      expect(fileLines.at(-1)).toStartWith("ended: [main], ");
    }),
  ),
);

export const failedTaskFileComplete = makeTest(
  "a failed task's file holds every logged line in order before the line that points at it, and holds them all once that line prints",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { TaskError } from "@sshkeda/task/errors";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  for (let line = 0; line < ${FILE_LINE_COUNT}; line++) yield* Effect.log(\`line \${line}\`);
  return yield* new TaskError({ message: "broke after logging" });
}) });`,
      });
      const started = yield* startTaskProcess(project, "main.ts");
      const pointerLine = yield* started.waitForLine("error: [main] its output is in ");
      const filePath = pointerLine.slice(pointerLine.indexOf("/"));
      const fileWhenPointed = (yield* read(filePath)).split("\n");
      expect(fileWhenPointed.filter((line) => line.startsWith("[main] "))).toEqual(
        expectedLines(FILE_LINE_COUNT),
      );
      const ran = yield* started.waitForExit;
      expect(ran.exitCode, ran.standardError.slice(-SHOWN_FAILURE_CHARACTERS)).toBe(1);
      expectLinesThenPointerThenEnded(
        yield* readOutputFileLines(ran.standardError),
        FILE_LINE_COUNT,
      );
    }),
  ),
);

export const timedOutTaskFileComplete = makeTest(
  "a timed-out task's terminal and file hold every line it logged before its timeout, in order, and the file holds them before the line that points at it and its ended line last",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", timeout: "1 second", run: Effect.gen(function* () {
  for (let line = 0; line < ${TIMED_OUT_LINE_COUNT}; line++) yield* Effect.log(\`line \${line}\`);
  yield* Effect.never;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError.slice(-SHOWN_FAILURE_CHARACTERS)).toBe(1);
      expect(ran.standardError).toContain("TaskTimedOut: timed out after 1s");
      expect(ran.standardError.split("\n").filter((line) => line.startsWith("[main] "))).toEqual(
        expectedLines(TIMED_OUT_LINE_COUNT),
      );
      expectLinesThenPointerThenEnded(
        yield* readOutputFileLines(ran.standardError),
        TIMED_OUT_LINE_COUNT,
      );
    }),
  ),
);
