import { expect } from "bun:test";

import { Effect, FileSystem } from "effect";

import { exists, read, write } from "../shared/access-files.ts";
import { EXIT_CODE_AFTER_SIGINT } from "../shared/exit-codes-after-stop-signals.ts";
import { expectOneOfTheOrders } from "../shared/expect-one-of-the-orders.ts";
import { findKilledProcesses } from "../shared/find-killed-processes.ts";
import { findTaskFileName } from "../shared/find-task-file-names.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { findRunDirectoryPath, withSecondsNamed } from "../shared/name-output-files.ts";
import { readAttribute, readProjectRunsDirectory, readTraces } from "../shared/read-trace-files.ts";
import { runTaskProcess, startTaskProcess } from "../shared/run-task-processes.ts";
import { linesBetweenTheRunLines } from "../shared/split-run-lines.ts";

const COMMAND_EXIT_CODE = 3;

const STARTED_LINE_FILE_NAME = /^started: .*, (?<fileName>\d+\.output)$/u;

const PARALLEL_TASK_COUNT = 6;

const STARTED_OR_ENDED_LINE = /^(?:started|ended): /u;

const TASK_NAME_AFTER_LABEL = /^(?<label>started|ended|closed): \[(?<name>[^\]]+)\]/u;

const linesOf = (standardError: string) => withSecondsNamed(standardError).split("\n");

const startedAndEndedLinesOf = (standardError: string) =>
  linesOf(standardError).filter((line) => STARTED_OR_ENDED_LINE.test(line));

const ENDED_LINE = /^ended: \[(?<name>[^\]]+)\], \d+\.\d+s, (?<state>\w+)$/u;

const expectEachEndedLineToSayItsTaskState = (
  project: Effect.Success<ReturnType<typeof makeProject>>,
  ran: { readonly standardError: string; readonly exitCode: number },
) =>
  Effect.gen(function* () {
    const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
    const endedLines = ran.standardError.split("\n").flatMap((line) => {
      const groups = ENDED_LINE.exec(line)?.groups;
      return groups === undefined ? [] : [groups];
    });
    expect(endedLines, ran.standardError).not.toEqual([]);
    for (const { name = "", state } of endedLines) {
      const spanState = readAttribute(
        trace?.findTaskSpan("task", name)?.attributes ?? [],
        "sshkeda_task.state",
      );
      expect(state, name).toBe(String(spanState));
    }
  });

const indexOfLine = (standardError: string, wanted: string) => {
  const index = linesOf(standardError).indexOf(wanted);
  expect(index, standardError).toBeGreaterThan(-1);
  return index;
};

const lastIndexOfLineStarting = (standardError: string, prefix: string) => {
  const index = linesOf(standardError).findLastIndex((line) => line.startsWith(prefix));
  expect(index, standardError).toBeGreaterThan(-1);
  return index;
};

export const startedBeforeAndEndedAfterTheTaskLines = makeTest(
  "a task's file opens with its started line before its first line and closes with its ended line after its last, each with the seconds since the run began, while the terminal prints neither for a task that passed",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const build = Task.make({ name: "build", run: Effect.gen(function* () {
  yield* Effect.log("first");
  yield* Task.exec("sh", ["-c", "echo compiled"]);
  yield* Effect.log("last");
}) });
export default Task.make({ name: "main", run: build });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(startedAndEndedLinesOf(ran.standardError)).toEqual([]);
      const runDirectoryPath = findRunDirectoryPath(ran.standardError);
      expect(withSecondsNamed(yield* read(`${runDirectoryPath}/1.output`))).toBe(
        ["started: [main], <seconds>, 1.output", "ended: [main], <seconds>, passed", ""].join("\n"),
      );
      expect(withSecondsNamed(yield* read(`${runDirectoryPath}/2.output`))).toBe(
        [
          "started: [build], <seconds>, 2.output",
          "[build] first",
          "[build] compiled",
          "[build] last",
          "ended: [build], <seconds>, passed",
          "",
        ].join("\n"),
      );
    }),
  ),
);

export const failedTaskEndsAfterItsLastErrorLine = makeTest(
  "a task whose command fails prints its ended line right after the last line of its error, the one naming its file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Task.exec("sh", ["-c", "echo first; echo second; exit ${COMMAND_EXIT_CODE}"]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(COMMAND_EXIT_CODE);
      const endedIndex = indexOfLine(ran.standardError, "ended: [main], <seconds>, failed");
      const lines = linesOf(ran.standardError);
      expect(lastIndexOfLineStarting(ran.standardError, "error: [main] ")).toBe(endedIndex - 1);
      expect(lines[endedIndex - 1]).toBe(
        `error: [main] its output is in ${findRunDirectoryPath(ran.standardError)}/1.output`,
      );
      expect(lines[endedIndex + 1]).toBe(
        `recap: [main] 1.output | main.ts:2:52: CommandFailed: sh exited with code ${COMMAND_EXIT_CODE}`,
      );
      const recapOutputLines = ["recap: [main] first", "recap: [main] second"];
      const recapOutputStart = endedIndex + 1 + 1;
      const summaryIndex = recapOutputStart + recapOutputLines.length;
      expect(lines.slice(recapOutputStart, summaryIndex)).toEqual(recapOutputLines);
      expect(lines[summaryIndex]).toStartWith("failed: [main] ");
      yield* expectEachEndedLineToSayItsTaskState(project, ran);
    }),
  ),
);

export const failedCleanupEndsAfterItsErrorLines = makeTest(
  "a task whose cleanup fails prints its ended line after the cleanup's error lines",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "db", run: Effect.gen(function* () {
  yield* Effect.addFinalizer(() => Effect.die(new Error("could not drop the test database")));
  yield* Effect.log("seeded");
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "[db] seeded",
        "error: [db] main.ts:4:51: Error: could not drop the test database",
        "error: [db] its cleanup failed",
        "error: [db] its output is in <run folder>/1.output",
        "ended: [db], <seconds>, failed",
        "recap: [db] 1.output | main.ts:4:51: Error: could not drop the test database",
        "failed: [db] (1 of 1 task), <seconds>",
      ]);
      yield* expectEachEndedLineToSayItsTaskState(project, ran);
    }),
  ),
);

export const timedOutTaskEnds = makeTest(
  "a task that times out prints its ended line after its timeout error",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "slow", timeout: "300 millis", run: Effect.never });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "error: [slow] main.ts:3:21: TaskTimedOut: timed out after 300ms",
        "error: [slow] no command was running",
        "error: [slow] its output is in <run folder>/1.output",
        "ended: [slow], <seconds>, failed",
        "recap: [slow] 1.output | main.ts:3:21: TaskTimedOut: timed out after 300ms",
        "recap: [slow] no command was running",
        "failed: [slow] (1 of 1 task), <seconds>",
      ]);
      yield* expectEachEndedLineToSayItsTaskState(project, ran);
    }),
  ),
);

export const timedOutTaskNamesItsRunningCommands = makeTest(
  "a task that times out names each command still running, where it was called and for how long, in its error and its recap",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "migrate", timeout: "1 second", run: Effect.gen(function* () {
  yield* Effect.forkChild(Task.exec("sleep", ["30"]));
  yield* Effect.sleep("300 millis");
  yield* Task.exec("sh", ["-c", "echo applying 002_users.sql; sleep 30"]);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "[migrate] applying 002_users.sql",
        "error: [migrate] main.ts:3:21: TaskTimedOut: timed out after 1s",
        "error: [migrate] sleep was still running, called at main.ts:4:32, for <seconds>",
        "error: [migrate] sh was still running, called at main.ts:6:15, for <seconds>",
        "error: [migrate] its output is in <run folder>/1.output",
        "ended: [migrate], <seconds>, failed",
        "recap: [migrate] 1.output | main.ts:3:21: TaskTimedOut: timed out after 1s",
        "recap: [migrate] sleep was still running, called at main.ts:4:32, for <seconds>",
        "recap: [migrate] sh was still running, called at main.ts:6:15, for <seconds>",
        "failed: [migrate] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const timedOutTaskWithOnlyEndedCommands = makeTest(
  "a task that times out after its commands have ended says that no command was running",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "e2e", timeout: "1 second", run: Effect.gen(function* () {
  yield* Task.exec("sh", ["-c", "echo build done"]);
  yield* Effect.never;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toContain(
        "error: [e2e] no command was running",
      );
      expect(linesBetweenTheRunLines(ran.standardError)).toContain(
        "recap: [e2e] no command was running",
      );
    }),
  ),
);

export const timedOutTaskWithCommandWhoseUsageFailed = makeTest(
  "a task that times out after a command exited but its resource usage could not be read says that no command was running",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Cause, Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "e2e", timeout: "1 second", run: Effect.gen(function* () {
  const originalSpawn = Bun.spawn;
  Bun.spawn = (...args) => new Proxy(originalSpawn(...args), {
    get: (target, property) => {
      if (property === "resourceUsage") {
        return () => { throw new Error("usage unreadable"); };
      }
      const value = Reflect.get(target, property, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  yield* Task.exec("sh", ["-c", "exit 0"]).pipe(
    Effect.catchCause((cause) => Effect.log(\`caught \${String(Cause.squash(cause)).split("\\n")[0]}\`)),
    Effect.ensuring(Effect.sync(() => { Bun.spawn = originalSpawn; })),
  );
  yield* Effect.never;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "[e2e] caught PlatformError: Unknown: ChildProcess.resourceUsage (sh): Error: usage unreadable",
        "error: [e2e] main.ts:3:21: TaskTimedOut: timed out after 1s",
        "error: [e2e] no command was running",
        "error: [e2e] its output is in <run folder>/1.output",
        "ended: [e2e], <seconds>, failed",
        "recap: [e2e] 1.output | main.ts:3:21: TaskTimedOut: timed out after 1s",
        "recap: [e2e] no command was running",
        "failed: [e2e] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const timedOutTaskWithCommandWhoseGroupListingFailed = makeTest(
  "a task that times out after a command exited but its process group could not be listed says that no command was running",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Cause, Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "e2e", timeout: "1 second", run: Effect.gen(function* () {
  const originalKill = process.kill;
  process.kill = (processId, signal) => {
    if (processId < 0 && signal === 0) {
      throw Object.assign(new Error("group unlistable"), { code: "EIO" });
    }
    return originalKill(processId, signal);
  };
  yield* Task.exec("sh", ["-c", "exit 0"]).pipe(
    Effect.catchCause((cause) => Effect.log(\`caught \${String(Cause.squash(cause)).split("\\n")[0]}\`)),
    Effect.ensuring(Effect.sync(() => { process.kill = originalKill; })),
  );
  yield* Effect.never;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "[e2e] caught PlatformError: Unknown: ChildProcess.exited (sh): group unlistable",
        "error: [e2e] main.ts:3:21: TaskTimedOut: timed out after 1s",
        "error: [e2e] no command was running",
        "error: [e2e] its output is in <run folder>/1.output",
        "ended: [e2e], <seconds>, failed",
        "recap: [e2e] 1.output | main.ts:3:21: TaskTimedOut: timed out after 1s",
        "recap: [e2e] no command was running",
        "failed: [e2e] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const timedOutTaskWithCommandWhoseGroupProbeHangs = makeTest(
  "a task that times out while Task is still probing the process group of a command that exited after Task recorded it names the command started after it as still running but not the one that exited",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import * as fs from "node:fs";
import { Effect, Stream } from "effect";
import { ChildProcess } from "effect/process";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "e2e", timeout: "1 second", run: Effect.scoped(Effect.gen(function* () {
  const originalKill = process.kill;
  const pause = new Int32Array(new SharedArrayBuffer(4));
  process.kill = (processId, signal) => {
    if (processId < 0 && signal === 0) {
      fs.writeFileSync(\`\${import.meta.dir}/probed\`, "");
    }
    while (processId < 0 && signal === 0 && !fs.existsSync(\`\${import.meta.dir}/release\`)) {
      Atomics.wait(pause, 0, 0, 10);
    }
    return originalKill(processId, signal);
  };
  yield* Effect.addFinalizer(() => Effect.sync(() => { process.kill = originalKill; }));
  const exiting = yield* ChildProcess.make("sh", ["-c", "read line"], { stdout: "ignore", stderr: "ignore" });
  yield* ChildProcess.make("sleep", ["30"], { stdout: "ignore", stderr: "ignore" });
  yield* Stream.run(Stream.make(new TextEncoder().encode("go\\n")), exiting.stdin);
  yield* Effect.never;
})) });`,
      });
      const started = yield* startTaskProcess(project, "main.ts");
      yield* started.waitForLine("error: [e2e] main.ts:5:21: TaskTimedOut: timed out after 1s");
      expect(yield* exists(`${project.directory}/probed`)).toBe(true);
      yield* write(`${project.directory}/release`, "");
      const ran = yield* started.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(
        linesBetweenTheRunLines(ran.standardError).filter((line) => !line.startsWith("killed: ")),
      ).toEqual([
        "error: [e2e] main.ts:5:21: TaskTimedOut: timed out after 1s",
        "error: [e2e] sleep was still running, for <seconds>",
        "error: [e2e] its output is in <run folder>/1.output",
        "ended: [e2e], <seconds>, failed",
        "recap: [e2e] 1.output | main.ts:5:21: TaskTimedOut: timed out after 1s",
        "recap: [e2e] sleep was still running, for <seconds>",
        "failed: [e2e] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const timedOutTaskWithExitedCommandBunCouldNotWaitFor = makeTest(
  "a task that times out names a command as still running after Bun could not wait for it, even when it has exited, as on main",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Cause, Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "e2e", timeout: "1 second", run: Effect.gen(function* () {
  const originalSpawn = Bun.spawn;
  Bun.spawn = (...args) => new Proxy(originalSpawn(...args), {
    get: (target, property) => {
      if (property === "exited") {
        return target.exited.then(() => {
          throw Object.assign(new Error("waitpid: operation not permitted"), { code: "EPERM" });
        });
      }
      if (property === "exitCode" || property === "signalCode") {
        return null;
      }
      const value = Reflect.get(target, property, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  yield* Task.exec("sh", ["-c", "exit 0"]).pipe(
    Effect.catchCause((cause) => Effect.log(\`caught \${String(Cause.squash(cause)).split("\\n")[0]}\`)),
    Effect.ensuring(Effect.sync(() => { Bun.spawn = originalSpawn; })),
  );
  yield* Effect.never;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "[e2e] caught PlatformError: Unknown: ChildProcess.exited (sh): Error: waitpid: operation not permitted",
        "error: [e2e] main.ts:3:21: TaskTimedOut: timed out after 1s",
        "error: [e2e] sh was still running, called at main.ts:19:15, for <seconds>",
        "error: [e2e] its output is in <run folder>/1.output",
        "ended: [e2e], <seconds>, failed",
        "recap: [e2e] 1.output | main.ts:3:21: TaskTimedOut: timed out after 1s",
        "recap: [e2e] sh was still running, called at main.ts:19:15, for <seconds>",
        "failed: [e2e] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const timedOutTaskWithCommandWhoseExitWasNotObservedWhileRunning = makeTest(
  "a task that times out after Bun could not wait for a command that is still running names that command as still running",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Cause, Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "e2e", timeout: "1 second", run: Effect.gen(function* () {
  const originalSpawn = Bun.spawn;
  Bun.spawn = (...args) => new Proxy(originalSpawn(...args), {
    get: (target, property) => {
      if (property === "exited") {
        return Promise.reject(Object.assign(new Error("waitpid: operation not permitted"), { code: "EPERM" }));
      }
      if (property === "exitCode" || property === "signalCode") {
        return null;
      }
      const value = Reflect.get(target, property, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  yield* Task.exec("sh", ["-c", "exec sleep 30"]).pipe(
    Effect.catchCause((cause) => Effect.log(\`caught \${String(Cause.squash(cause)).split("\\n")[0]}\`)),
    Effect.ensuring(Effect.sync(() => { Bun.spawn = originalSpawn; })),
  );
  yield* Effect.never;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(
        linesBetweenTheRunLines(ran.standardError).filter((line) => !line.startsWith("killed: ")),
      ).toEqual([
        "error: [e2e] main.ts:3:21: TaskTimedOut: timed out after 1s",
        "error: [e2e] sh was still running, called at main.ts:17:15, for <seconds>",
        "error: [e2e] its output is in <run folder>/1.output",
        "ended: [e2e], <seconds>, failed",
        "recap: [e2e] 1.output | main.ts:3:21: TaskTimedOut: timed out after 1s",
        "recap: [e2e] sh was still running, called at main.ts:17:15, for <seconds>",
        "failed: [e2e] (1 of 1 task), <seconds>",
      ]);
      expect(
        findKilledProcesses(ran.standardError).map(({ command, by }) => ({ command, by })),
      ).toEqual([{ command: "sleep", by: "[e2e]" }]);
    }),
  ),
);

export const timedOutTaskWithCommandWhoseSpanUpdateFailed = makeTest(
  "a task that times out after a command exited but a tracer the body supplies failed to record its process ID says that no command was running",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Cause, Effect, Tracer } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "e2e", timeout: "1 second", run: Effect.gen(function* () {
  const underlying = yield* Effect.tracer;
  const tracer = Tracer.make({ span: (options) => {
    const span = underlying.span(options);
    const attribute = span.attribute.bind(span);
    span.attribute = (key, value) => {
      if (key === "process.pid") {
        throw new Error("tracer rejected the process ID");
      }
      attribute(key, value);
    };
    return span;
  } });
  yield* Task.exec("sh", ["-c", "exit 0"]).pipe(
    Effect.withTracer(tracer),
    Effect.catchCause((cause) => Effect.log(\`caught \${String(Cause.squash(cause)).split("\\n")[0]}\`)),
  );
  yield* Effect.never;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "[e2e] caught Error: tracer rejected the process ID",
        "error: [e2e] main.ts:3:21: TaskTimedOut: timed out after 1s",
        "error: [e2e] no command was running",
        "error: [e2e] its output is in <run folder>/1.output",
        "ended: [e2e], <seconds>, failed",
        "recap: [e2e] 1.output | main.ts:3:21: TaskTimedOut: timed out after 1s",
        "recap: [e2e] no command was running",
        "failed: [e2e] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const servingTaskGetsNoEndedLine = makeTest(
  "a task that serves prints its serving and closed lines in that order, and its file holds its started line and no ended line, while the file of the task that used it ends",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const web = Task.make({ name: "web", output: Schema.String, run: Task.serve("http://web.test/") });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.log(\`using \${yield* web}\`);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      const webLines = linesOf(ran.standardError).filter((line) => line.includes(": [web]"));
      expect(webLines).toEqual(["serving: [web], <seconds>", "closed: [web]"]);
      expect(startedAndEndedLinesOf(ran.standardError)).toEqual([]);
      const runDirectoryPath = findRunDirectoryPath(ran.standardError);
      const fileLines = (fileName: string) =>
        read(`${runDirectoryPath}/${fileName}`).pipe(
          Effect.map((text) => linesOf(text).filter((line) => STARTED_OR_ENDED_LINE.test(line))),
        );
      expect(yield* fileLines("1.output")).toEqual([
        "started: [main], <seconds>, 1.output",
        "ended: [main], <seconds>, passed",
      ]);
      expect(yield* fileLines("2.output")).toEqual(["started: [web], <seconds>, 2.output"]);
    }),
  ),
);

export const stoppedTasksEnd = makeTest(
  "Ctrl-C prints an ended line for each task it stopped and closed for a task that served, before the summary, and no ended line for a task that passed",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const quick = Task.make({ name: "quick", run: Effect.void });
const web = Task.make({ name: "web", output: Schema.String, run: Task.serve("http://web.test/") });
const waiting = Task.make({ name: "waiting", run: Effect.log("started").pipe(Effect.andThen(Effect.never)) });
export default Task.make({ name: "dev", run: Effect.gen(function* () {
  yield* quick;
  yield* web;
  yield* Effect.log("waiting");
  return yield* waiting;
}) });`,
      });
      const command = yield* startTaskProcess(project, "main.ts");
      yield* command.waitForLine("[waiting] started");
      yield* command.sendSignal("INT");
      const exited = yield* command.waitForExit;
      expect(exited.exitCode, exited.standardError).toBe(EXIT_CODE_AFTER_SIGINT);
      const lines = linesOf(exited.standardError.trimEnd());
      expect(lines.filter((line) => line.startsWith("ended: ")).toSorted()).toEqual([
        "ended: [dev], <seconds>, stopped",
        "ended: [waiting], <seconds>, stopped",
      ]);
      expect(lines.filter((line) => line.startsWith("closed: "))).toEqual(["closed: [web]"]);
      const summaryIndex = lines.findIndex((line) => line.startsWith("stopped: "));
      expect(lines.slice(summaryIndex + 1).map((line) => line.split(" ")[0])).toEqual(["run:"]);
      expect(lastIndexOfLineStarting(exited.standardError, "ended: ")).toBeLessThan(summaryIndex);
      expect(lines.filter((line) => line.startsWith("started: "))).toEqual([]);
      yield* expectEachEndedLineToSayItsTaskState(project, exited);
    }),
  ),
);

const SECONDS_AT_THE_END = /, (?<seconds>\d+\.\d)s(?:, \d+\.output|, passed)?$/u;

const secondsOf = (line: string) => Number(SECONDS_AT_THE_END.exec(line)?.groups?.["seconds"]);

const STEP_COUNT = 8;

const LINES_PER_PASSED_TASK = 2;

export const startedAndEndedTimesNeverGoBack = makeTest(
  "the seconds on the started lines in the task files never go down from one file to the next, each ended line's seconds are at least its started line's, the root's ended line is at or after every ended line of the tasks it awaited, and none pass the summary's",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const tasks = Array.from({ length: ${STEP_COUNT} }, (_, index) => Task.make({ name: \`step-\${index}\`, run: Effect.sleep(\`\${index * 30} millis\`) }));
export default Task.make({ name: "main", run: Task.all(tasks) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      const runDirectoryPath = findRunDirectoryPath(ran.standardError);
      const filesInStartOrder = yield* Effect.forEach(
        Array.from({ length: STEP_COUNT + 1 }, (_unused, index) => `${index + 1}.output`),
        (fileName) =>
          read(`${runDirectoryPath}/${fileName}`).pipe(
            Effect.map((text) =>
              text
                .split("\n")
                .filter((line) => STARTED_OR_ENDED_LINE.test(line))
                .map((line) => secondsOf(line)),
            ),
          ),
      );
      for (const fileSeconds of filesInStartOrder) {
        expect(fileSeconds, ran.standardError).toHaveLength(LINES_PER_PASSED_TASK);
        expect(fileSeconds, ran.standardError).toEqual(
          fileSeconds.toSorted((left, right) => left - right),
        );
      }
      const startedSeconds = filesInStartOrder.map((fileSeconds) => fileSeconds[0] ?? Number.NaN);
      expect(startedSeconds, ran.standardError).toEqual(
        startedSeconds.toSorted((left, right) => left - right),
      );
      const [rootSeconds = [], ...stepSeconds] = filesInStartOrder;
      expect(rootSeconds.at(-1) ?? Number.NaN, ran.standardError).toBeGreaterThanOrEqual(
        Math.max(...stepSeconds.map((fileSeconds) => fileSeconds.at(-1) ?? Number.NaN)),
      );
      const summarySeconds = secondsOf(
        ran.standardError.split("\n").find((line) => line.startsWith("passed: ")) ?? "",
      );
      expect(Math.max(...filesInStartOrder.flat()), ran.standardError).toBeLessThanOrEqual(
        summarySeconds,
      );
    }),
  ),
);

export const runLineOpensAndClosesTheRun = makeTest(
  "a run's first line and last line are the same run line, and each task has a different file in the run folder whose first line is its started line naming that file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const tasks = Array.from({ length: ${PARALLEL_TASK_COUNT} }, (_, index) => Task.make({ name: \`step-\${index}\`, run: Effect.log("ran") }));
export default Task.make({ name: "main", run: Task.all(tasks) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      const runDirectoryPath = findRunDirectoryPath(ran.standardError) ?? "";
      const lines = ran.standardError.trimEnd().split("\n");
      expect(lines[0]).toBe(`run: ${runDirectoryPath}/`);
      expect(lines.at(-1)).toBe(lines[0]);
      const fileNames = (yield* (yield* FileSystem.FileSystem).readDirectory(runDirectoryPath))
        .filter((fileName) => fileName.endsWith(".output"))
        .toSorted();
      expect(fileNames).toHaveLength(PARALLEL_TASK_COUNT + 1);
      const startedTaskNames = new Set<string>();
      for (const fileName of fileNames) {
        const firstLine = (yield* read(`${runDirectoryPath}/${fileName}`)).split("\n")[0] ?? "";
        expect(STARTED_LINE_FILE_NAME.exec(firstLine)?.groups?.["fileName"], firstLine).toBe(
          fileName,
        );
        startedTaskNames.add(TASK_NAME_AFTER_LABEL.exec(firstLine)?.groups?.["name"] ?? "");
      }
      expect(startedTaskNames.size, ran.standardError).toBe(PARALLEL_TASK_COUNT + 1);
    }),
  ),
);

export const commandOutputReachesTheFileAsItIsWritten = makeTest(
  "a running command's line is in its task's file while the command still runs",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Task.exec("sh", ["-c", "echo first line; until [ -e go ]; do sleep 0.05; done; echo last line"], { print: true }) });`,
      });
      const command = yield* startTaskProcess(project, "main.ts");
      const printed = yield* command.waitForStandardError("[main] first line\n");
      const lines = printed.split("\n");
      const runDirectoryPath = lines[0]?.replace(/^run: /u, "") ?? "";
      const fileName = (yield* findTaskFileName(runDirectoryPath, "main")) ?? "";
      expect(yield* read(`${runDirectoryPath}${fileName}`)).toContain("\n[main] first line\n");
      yield* write(`${project.directory}/go`, "");
      const exited = yield* command.waitForExit;
      expect(exited.exitCode, exited.standardError).toBe(0);
      expect(withSecondsNamed(yield* read(`${runDirectoryPath}${fileName}`))).toBe(
        [
          `started: [main], <seconds>, ${fileName}`,
          "[main] first line",
          "[main] last line",
          "ended: [main], <seconds>, passed",
          "",
        ].join("\n"),
      );
    }),
  ),
);

const SEQUENTIAL_PROJECT = `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const build = Task.make({ name: "build", run: Effect.log("built") });
export default Task.make({ name: "main", run: build });`;

export const runLineComesBeforeWhatTheTaskFileWritesWhileItLoads = makeTest(
  "a run's first line is its run line, before anything its task file writes straight to standard error while the run imports it on the main thread",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (Bun.main !== import.meta.path && isMainThread) {
  console.error("loading on the main thread");
  await Bun.write(Bun.stderr, "written to standard error on the main thread\\n");
}
export default Task.make({ name: "main", run: Effect.void });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "loading on the main thread",
        "written to standard error on the main thread",
        "passed: 1 task, <seconds>",
      ]);
    }),
  ),
);

export const passingRunPrintsNoProgressLines = makeTest(
  "a passing run prints no started or ended line on the terminal, and each task's file still opens with its started line and closes with its ended line",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({ "main.ts": SEQUENTIAL_PROJECT });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      const runDirectoryPath = findRunDirectoryPath(ran.standardError);
      expect(withSecondsNamed(ran.standardError.trimEnd())).toBe(
        [
          `run: ${runDirectoryPath}/`,
          "[build] built",
          "passed: 2 tasks, <seconds>",
          `run: ${runDirectoryPath}/`,
        ].join("\n"),
      );
      expect(withSecondsNamed(yield* read(`${runDirectoryPath}/1.output`))).toBe(
        ["started: [main], <seconds>, 1.output", "ended: [main], <seconds>, passed", ""].join("\n"),
      );
      expect(withSecondsNamed(yield* read(`${runDirectoryPath}/2.output`))).toBe(
        [
          "started: [build], <seconds>, 2.output",
          "[build] built",
          "ended: [build], <seconds>, passed",
          "",
        ].join("\n"),
      );
    }),
  ),
);

export const onlyFailedTasksPrintEndedLines = makeTest(
  "when one of two tasks fails, the failed task and the task awaiting it print ended lines on the terminal, the passed task prints none, no task prints a started line, and each task's file holds its own started and ended lines",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const lint = Task.make({ name: "lint", run: Effect.void });
const e2e = Task.make({ name: "e2e", run: lint.pipe(Effect.andThen(Effect.fail(new Error("expected 200, got 500")))) });
export default Task.make({ name: "ci", run: Task.allSettled([lint, e2e]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      const beforeTheEnds = ["error: [e2e] main.ts:4:84: Error: expected 200, got 500"];
      const e2eEnd = [
        "error: [e2e] its output is in <run folder>/3.output",
        "ended: [e2e], <seconds>, failed",
      ];
      const ciEnd = ["ended: [ci], <seconds>, failed"];
      const afterTheEnds = [
        "recap: [e2e] 3.output | main.ts:4:84: Error: expected 200, got 500",
        "failed: [e2e] (1 of 3 tasks), <seconds>",
      ];
      expectOneOfTheOrders(linesBetweenTheRunLines(ran.standardError), [
        [...beforeTheEnds, ...e2eEnd, ...ciEnd, ...afterTheEnds],
        [...beforeTheEnds, ...ciEnd, ...e2eEnd, ...afterTheEnds],
      ]);
      yield* expectEachEndedLineToSayItsTaskState(project, ran);
      const runDirectoryPath = findRunDirectoryPath(ran.standardError);
      for (const [fileName, taskName, state] of [
        ["1.output", "ci", "failed"],
        ["2.output", "lint", "passed"],
        ["3.output", "e2e", "failed"],
      ] as const) {
        const fileLines = withSecondsNamed(yield* read(`${runDirectoryPath}/${fileName}`))
          .trimEnd()
          .split("\n");
        expect(fileLines[0]).toBe(`started: [${taskName}], <seconds>, ${fileName}`);
        expect(fileLines.at(-1)).toBe(`ended: [${taskName}], <seconds>, ${state}`);
      }
    }),
  ),
);

export const hiddenLinesStillEndPartLines = makeTest(
  "a line task code left unfinished ends where a task starts or passes, though the terminal prints no line for either",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const write = (text: string) => Effect.sync(() => { process.stdout.write(text); });
const lookup = Task.make({ name: "lookup", run: Effect.void });
const download = Task.make({ name: "download", run: write("no newline from task code") });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* write("asking ");
  yield* lookup;
  yield* write("answered\\n");
  yield* download;
  yield* Effect.log("after the download");
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "output: asking ",
        "output: answered",
        "output: no newline from task code",
        "[main] after the download",
        "passed: 3 tasks, <seconds>",
      ]);
    }),
  ),
);
