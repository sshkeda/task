import { expect } from "bun:test";

import { Effect } from "effect";

import { write } from "../shared/access-files.ts";
import {
  AWAIT_SIGNALS_SOURCE,
  taskAwaitingTaskFileLineSource,
} from "../shared/await-signals-in-fixtures.ts";
import { failureAsValue } from "../shared/failure-as-value.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import {
  numberedLines,
  numberTexts,
  readFirstTaskFile,
  runMainTask,
  withLocationsNamed,
} from "../shared/run-main-task-with-command-output.ts";
import { runTaskProcess, startTaskProcess } from "../shared/run-task-processes.ts";
import { linesBetweenTheRunLines } from "../shared/split-run-lines.ts";
import { typeCheckSource } from "../shared/type-check-source.ts";

const BYTES_WAITING_TO_BE_WRITTEN = 16_777_216;

const FAILED_COMMAND_EXIT_CODE = 3;

const PRINTED_FAILED_COMMAND_EXIT_CODE = 4;

const throughTheEndedLine = (printed: readonly string[]) =>
  printed.slice(0, printed.indexOf("ended: [main], <seconds>, failed") + 1);

export const passingCommand = makeTest(
  "a command that passes prints none of its output but keeps it in its task's file and returns it",
  Effect.scoped(
    Effect.gen(function* () {
      const ran =
        yield* runMainTask(`  const listed = yield* Task.exec("bash", ["-c", "echo one; sleep 0.1; echo two >&2; sleep 0.1; echo three"]);
  yield* Effect.log(\`returned \${JSON.stringify(listed)}\`);`);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        String.raw`[main] returned "one\nthree\n"`,
        "passed: 1 task, <seconds>",
      ]);
      expect(yield* readFirstTaskFile(ran.standardError)).toEqual([
        "started: [main], <seconds>, 1.output",
        "[main] one",
        "[main] two",
        "[main] three",
        String.raw`[main] returned "one\nthree\n"`,
        "ended: [main], <seconds>, passed",
      ]);
    }),
  ),
);

export const failingCommand = makeTest(
  "a command that fails its task prints its output right before the task's error, and its task's file keeps that output once",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(
        `  yield* Task.exec("bash", ["-c", "echo one; sleep 0.1; printf 'two\\\\nthr' >&2; sleep 0.1; echo ee >&2; exit ${String(FAILED_COMMAND_EXIT_CODE)}"]);`,
      );
      expect(ran.exitCode, ran.standardError).toBe(FAILED_COMMAND_EXIT_CODE);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      expect(printed).toEqual([
        "[main] one",
        "[main] two",
        "[main] three",
        `error: [main] main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        `recap: [main] 1.output | main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "recap: [main] one",
        "recap: [main] two",
        "recap: [main] three",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
      expect(withLocationsNamed(yield* readFirstTaskFile(ran.standardError))).toEqual([
        "started: [main], <seconds>, 1.output",
        ...throughTheEndedLine(printed),
      ]);
    }),
  ),
);

export const caughtFailedCommand = makeTest(
  "a failed command whose error the task catches prints none of its output when the task passes, though the message the task reads carries it",
  Effect.scoped(
    Effect.gen(function* () {
      const ran =
        yield* runMainTask(`  const caught = yield* Task.exec("bash", ["-c", "echo expected-problem; exit 1"]).pipe(
    Effect.catchTag("CommandFailed", (failure) => Effect.succeed(failure.standardOutput)),
  );
  yield* Effect.log(JSON.stringify(caught));`);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        String.raw`[main] "expected-problem\n"`,
        "passed: 1 task, <seconds>",
      ]);
    }),
  ),
);

export const wrappedFailedCommand = makeTest(
  "a task that fails prints the output of every command of it that did not pass, caught ones included, before its errors and one line naming its file",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(`  yield* Task.exec("echo", ["passed"]);
  const caught = yield* Task.exec("bash", ["-c", "echo caught-error >&2; exit 1"]).pipe(
    Effect.as("passed"),
    Effect.catchTag("CommandFailed", (failure) => Effect.succeed(failure.message)),
  );
  yield* Effect.log(JSON.stringify(caught));
  yield* Task.exec("bash", ["-c", "echo wrapped-error >&2; exit 1"]).pipe(
    Effect.mapError((failure) => new Error("the deploy failed", { cause: failure })),
  );`);
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(withLocationsNamed(linesBetweenTheRunLines(ran.standardError))).toEqual([
        String.raw`[main] "bash exited with code 1\nstandard error:\ncaught-error"`,
        "[main] caught-error",
        "[main] wrapped-error",
        "error: [main] main.ts:<location>: Error: the deploy failed",
        "error: [main] caused by CommandFailed: bash exited with code 1",
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        "recap: [main] 1.output | main.ts:<location>: Error: the deploy failed",
        "recap: [main] caused by CommandFailed: bash exited with code 1",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

const TIMED_OUT_COMMAND_LINES = ["[main] listening", "[main] request failed"] as const;

export const timedOutCommand = makeTest(
  "a task that times out prints what its running command wrote so far before its error and one line naming its file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
${taskAwaitingTaskFileLineSource("listening", "[main] listening")}
${taskAwaitingTaskFileLineSource("requestFailed", "[main] request failed")}
export default Task.make({ name: "main", timeout: "1 second", run: Effect.all([listening, requestFailed, Task.exec("bash", ["-c", "echo listening; echo request failed >&2; exec sleep 30"])], { concurrency: "unbounded", discard: true }) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      const outputLines = printed.slice(0, TIMED_OUT_COMMAND_LINES.length);
      expect(outputLines.toSorted()).toEqual(TIMED_OUT_COMMAND_LINES.toSorted());
      expect(printed).toEqual([
        ...outputLines,
        "error: [main] main.ts:<location>: TaskTimedOut: timed out after 1s",
        "error: [main] bash was still running, called at main.ts:<location>, for <seconds>",
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        "recap: [main] 1.output | main.ts:<location>: TaskTimedOut: timed out after 1s",
        "recap: [main] bash was still running, called at main.ts:<location>, for <seconds>",
        "failed: [main] (1 of 3 tasks), <seconds>",
      ]);
    }),
  ),
);

export const outputAfterTimeout = makeTest(
  "a task that times out prints what a command its cleanup runs writes after the timeout error, before the line naming its file",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(
        `  yield* Effect.never.pipe(
    Effect.onInterrupt(() => Effect.ignore(Task.exec("sh", ["-c", "echo while-stopping; exit 1"]))),
  );`,
        'timeout: "1 second", ',
      );
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(withLocationsNamed(linesBetweenTheRunLines(ran.standardError))).toEqual([
        "error: [main] main.ts:<location>: TaskTimedOut: timed out after 1s",
        "error: [main] no command was running",
        "[main] while-stopping",
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        "recap: [main] 1.output | main.ts:<location>: TaskTimedOut: timed out after 1s",
        "recap: [main] no command was running",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const failedCleanupAfterFailedCommand = makeTest(
  "a task whose command fails and whose cleanup then fails prints the line naming its file once, after both errors",
  Effect.scoped(
    Effect.gen(function* () {
      const ran =
        yield* runMainTask(`  yield* Effect.addFinalizer(() => Effect.die(new Error("finalizer broke")));
  yield* Task.exec("sh", ["-c", "echo body-output; exit 1"]);`);
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(withLocationsNamed(linesBetweenTheRunLines(ran.standardError))).toEqual([
        "[main] body-output",
        "error: [main] main.ts:<location>: CommandFailed: sh exited with code 1",
        "error: [main] main.ts:<location>: Error: finalizer broke",
        "error: [main] its cleanup failed",
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        "recap: [main] 1.output | main.ts:<location>: Error: finalizer broke",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const servingCleanupCommand = makeTest(
  "a serving task whose cleanup command fails prints that command's output before its error",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const server = Task.make({ name: "server", output: Schema.String, run: Effect.gen(function* () {
  yield* Effect.addFinalizer(() => Task.exec("sh", ["-c", "echo cleanup-output; exit 1"]));
  return yield* Task.serve("up");
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () { yield* server; }) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(
        withLocationsNamed(linesBetweenTheRunLines(ran.standardError)).filter((line) =>
          line.includes("[server]"),
        ),
      ).toEqual([
        "serving: [server], <seconds>",
        "closed: [server]",
        "[server] cleanup-output",
        "error: [server] main.ts:<location>: CommandFailed: sh exited with code 1",
        "error: [server] its body failed after serving",
        "error: [server] its output is in <run folder>/2.output",
        "recap: [server] 2.output | main.ts:<location>: CommandFailed: sh exited with code 1",
        "recap: [server] cleanup-output",
        "failed: [server] (1 of 2 tasks), <seconds>",
      ]);
    }),
  ),
);

const CRASHING_SERVER = `${AWAIT_SIGNALS_SOURCE}
const server = Task.make({ name: "server", output: Schema.String, run: Effect.gen(function* () {
  yield* Effect.forkScoped(Task.exec("sh", ["-c", "echo 'error: missing setting databaseUrl' >&2; echo '    at loadConfig (src/config.ts:17)' >&2; exit 1"]));
  yield* awaitTaskFileLine("[server]     at loadConfig (src/config.ts:17)");
  return yield* Task.serve("up");
}) });`;

const runAwaitingCrashingServer = (tasks: string) =>
  Effect.gen(function* () {
    const project = yield* makeProject({
      "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${CRASHING_SERVER}
${tasks}`,
    });
    return yield* runTaskProcess(project, "main.ts");
  });

export const awaitedServerCrash = makeTest(
  "a task that times out awaiting a server whose quiet command crashed prints that command's output under the server's name before its errors",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runAwaitingCrashingServer(
        `export default Task.make({ name: "e2e", timeout: "1 second", run: Effect.gen(function* () { yield* server; yield* Effect.never; }) });`,
      );
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(withLocationsNamed(linesBetweenTheRunLines(ran.standardError))).toEqual([
        "serving: [server], <seconds>",
        "[server] error: missing setting databaseUrl",
        "[server]     at loadConfig (src/config.ts:17)",
        "error: [e2e] main.ts:<location>: TaskTimedOut: timed out after 1s",
        "error: [e2e] no command was running",
        "error: [e2e] its output is in <run folder>/1.output",
        "ended: [e2e], <seconds>, failed",
        "closed: [server]",
        "recap: [e2e] 1.output | main.ts:<location>: TaskTimedOut: timed out after 1s",
        "recap: [e2e] no command was running",
        "failed: [e2e] (1 of 2 tasks), <seconds>",
      ]);
    }),
  ),
);

export const serverAwaitedByTwoFailedTasks = makeTest(
  "two tasks that time out awaiting one server whose quiet command crashed print that command's output once",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runAwaitingCrashingServer(
        `const awaitServer = (name: string) => Task.make({ name, timeout: "1 second", run: Effect.gen(function* () { yield* server; yield* Effect.never; }) });
export default Task.make({ name: "main", run: Task.allSettled([awaitServer("a"), awaitServer("b")]) });`,
      );
      expect(ran.exitCode, ran.standardError).toBe(1);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      expect(printed.filter((line) => line.startsWith("[server]"))).toEqual([
        "[server] error: missing setting databaseUrl",
        "[server]     at loadConfig (src/config.ts:17)",
      ]);
      expect(printed).toContain("serving: [server], <seconds>");
      expect(
        printed
          .filter((line) => line.startsWith("error: [") && line.includes(": TaskTimedOut: "))
          .toSorted(),
      ).toEqual([
        "error: [a] main.ts:<location>: TaskTimedOut: timed out after 1s",
        "error: [b] main.ts:<location>: TaskTimedOut: timed out after 1s",
      ]);
      expect(printed.at(-1)).toBe("failed: [a] [b] (2 of 4 tasks), <seconds>");
    }),
  ),
);

const ONLY_E2E_FAILED = "failed: [e2e] (1 of 4 tasks), <seconds>";

export const healthyServerAfterAwaitingTaskFailed = makeTest(
  "a healthy server prints what it held when a task that awaited it fails, and nothing it writes after that",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const server = Task.make({ name: "server", output: Schema.String, run: Effect.gen(function* () {
  yield* Effect.forkScoped(Task.exec("sh", ["-c", "echo before; end=$(($(date +%s) + 15)); until [ -e failure-printed ]; do if [ $(date +%s) -ge $end ]; then echo 'waited 15 seconds for the file failure-printed, which never came' >&2; exit 1; fi; sleep 0.01; done; echo after; exec sleep 30"]));
  return yield* Task.serve("up");
}) });
const e2e = Task.make({ name: "e2e", run: Effect.gen(function* () {
  yield* server;
  yield* awaitTaskFileLine("[server] before");
  return yield* Effect.die(new Error("e2e failed"));
}) });
const other = Task.make({ name: "other", run: Effect.gen(function* () {
  yield* server;
  yield* awaitSignal(() => signalFileSystem.existsSync("failure-printed") && isInATaskFile("[server] after"), 'the file failure-printed and the line "[server] after" in a task\\'s .output file');
}) });
export default Task.make({ name: "main", run: Task.allSettled([e2e, other]) });`,
      });
      const command = yield* startTaskProcess(project, "main.ts");
      yield* command.waitForLine(": Error: e2e failed");
      yield* write(`${project.directory}/failure-printed`, "");
      const ran = yield* command.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(1);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      expect(printed.filter((line) => line.startsWith("[server]"))).toEqual(["[server] before"]);
      expect(printed.at(-1)).toBe(ONLY_E2E_FAILED);
      expect(printed.filter((line) => line.startsWith("error: [e2e] "))).toEqual([
        "error: [e2e] main.ts:<location>: Error: e2e failed",
        "error: [e2e] its output is in <run folder>/2.output",
      ]);
    }),
  ),
);

export const healthyServerAfterAwaitingTaskTimedOut = makeTest(
  "a healthy server prints what it held when a task that awaited it times out, and nothing it writes after that",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const server = Task.make({ name: "server", output: Schema.String, run: Effect.gen(function* () {
  yield* Effect.forkScoped(Task.exec("sh", ["-c", "echo before; end=$(($(date +%s) + 15)); until [ -e failure-printed ]; do if [ $(date +%s) -ge $end ]; then echo 'waited 15 seconds for the file failure-printed, which never came' >&2; exit 1; fi; sleep 0.01; done; echo after; exec sleep 30"]));
  yield* awaitTaskFileLine("[server] before");
  return yield* Task.serve("up");
}) });
const e2e = Task.make({ name: "e2e", timeout: "1 second", run: Effect.gen(function* () {
  yield* server;
  yield* Effect.never;
}) });
const other = Task.make({ name: "other", run: Effect.gen(function* () {
  yield* server;
  yield* awaitSignal(() => signalFileSystem.existsSync("failure-printed") && isInATaskFile("[server] after"), 'the file failure-printed and the line "[server] after" in a task\\'s .output file');
}) });
export default Task.make({ name: "main", run: Task.allSettled([e2e, other]) });`,
      });
      const command = yield* startTaskProcess(project, "main.ts");
      yield* command.waitForLine("error: [e2e] ");
      yield* write(`${project.directory}/failure-printed`, "");
      const ran = yield* command.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(1);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      expect(printed.filter((line) => line.startsWith("[server]"))).toEqual(["[server] before"]);
      expect(printed.at(-1)).toBe(ONLY_E2E_FAILED);
      expect(printed.filter((line) => line.startsWith("error: [e2e] "))).toEqual([
        "error: [e2e] main.ts:<location>: TaskTimedOut: timed out after 1s",
        "error: [e2e] no command was running",
        "error: [e2e] its output is in <run folder>/2.output",
      ]);
      expect(printed.indexOf("[server] before")).toBeLessThan(
        printed.indexOf("error: [e2e] main.ts:<location>: TaskTimedOut: timed out after 1s"),
      );
    }),
  ),
);

export const serverAwaitedByPassingTask = makeTest(
  "a task that passes awaiting a server whose quiet command crashed prints none of that command's output",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runAwaitingCrashingServer(
        `export default Task.make({ name: "main", run: Effect.gen(function* () { yield* server; yield* Effect.sleep("200 millis"); }) });`,
      );
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "serving: [server], <seconds>",
        "closed: [server]",
        "passed: 2 tasks, <seconds>",
      ]);
    }),
  ),
);

export const outputAfterAStopSignal = makeTest(
  "a failed task whose cleanup runs a failing command after ctrl-c prints neither that command's output nor the line naming its file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.addFinalizer(() => Effect.gen(function* () {
    yield* Effect.log("cleanup-waiting");
    yield* Effect.sleep("400 millis");
    yield* Effect.ignore(Task.exec("sh", ["-c", "echo after-signal; exit 1"]));
  }));
  yield* Task.exec("sh", ["-c", "echo body-output; exit 1"]);
}) });`,
      });
      const command = yield* startTaskProcess(project, "main.ts");
      yield* command.waitForLine("[main] cleanup-waiting");
      yield* command.sendSignal("INT");
      const exited = yield* command.waitForExit;
      expect(withLocationsNamed(linesBetweenTheRunLines(exited.standardError))).toEqual([
        "[main] body-output",
        "error: [main] main.ts:<location>: CommandFailed: sh exited with code 1",
        "[main] cleanup-waiting",
        "stopping: press ctrl-c again to force",
        "ended: [main], <seconds>, failed",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const interleavedCommand = makeTest(
  "a command's output that is not printed keeps its place in its task's file among console lines and printed commands' output",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(`  console.log("first console line");
  yield* Task.exec("echo", ["first quiet line"]);
  yield* Task.exec("echo", ["printed command line"], { print: true });
  console.log("second console line");
  yield* Task.exec("bash", ["-c", "echo second quiet line >&2"]);
  yield* Effect.log("logged line");`);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "[main] first console line",
        "[main] printed command line",
        "[main] second console line",
        "[main] logged line",
        "passed: 1 task, <seconds>",
      ]);
      expect(yield* readFirstTaskFile(ran.standardError)).toEqual([
        "started: [main], <seconds>, 1.output",
        "[main] first console line",
        "[main] first quiet line",
        "[main] printed command line",
        "[main] second console line",
        "[main] second quiet line",
        "[main] logged line",
        "ended: [main], <seconds>, passed",
      ]);
    }),
  ),
);

const QUIET_LINES = 4400;

const QUIET_LINE_DIGITS = 4095;

const QUIET_OUTPUT_BYTES = QUIET_LINES * (QUIET_LINE_DIGITS + 1);

export const longCommand = makeTest(
  "a command that writes more output than task holds back for standard error, without printing it, passes without waiting on standard error",
  Effect.scoped(
    Effect.gen(function* () {
      expect(QUIET_OUTPUT_BYTES).toBeGreaterThan(BYTES_WAITING_TO_BE_WRITTEN);
      const ran = yield* runMainTask(
        `  const written = yield* Task.exec("bash", ["-c", "seq -f %0${String(QUIET_LINE_DIGITS)}g 1 ${String(QUIET_LINES)}"]);
  yield* Effect.log(\`returned \${String(written.length)} characters\`);`,
      );
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        `[main] returned ${String(QUIET_OUTPUT_BYTES)} characters`,
        "passed: 1 task, <seconds>",
      ]);
    }),
  ),
);

const HELD_COMMAND_OUTPUT_BYTES = 1_048_576;

const CUT_COMMAND_LINES = 1100;

const CUT_COMMAND_LINE_DIGITS = 1000;

const CUT_RECAPPED_OUTPUT_LINES = 3;

const MOST_CODE_UNITS_OF_A_RECAPPED_LINE = 200;

const CUT_RECAP_NOTE = ` (${String(CUT_COMMAND_LINE_DIGITS)} more characters are not shown)`;

const CUT_RECAPPED_DIGITS = MOST_CODE_UNITS_OF_A_RECAPPED_LINE - CUT_RECAP_NOTE.length;

const CUT_RECAPPED_NUMBER_LINE = `recap: [main] ${"0".repeat(CUT_RECAPPED_DIGITS)} (${String(CUT_COMMAND_LINE_DIGITS - CUT_RECAPPED_DIGITS)} more characters are not shown)`;

const RUNS_OF_A_CUT_STANDARD_OUTPUT = 4;

const BYTES_EACH_RUN_OF_HELD_OUTPUT_COSTS = 16;

const cutCommandLineText = (lineNumber: number) =>
  String(lineNumber).padStart(CUT_COMMAND_LINE_DIGITS, "0");

export const cutCommandOutput = makeTest(
  "a command that writes more than 1 MiB and then fails prints a warning naming its task's file, then only its last whole lines, close to but not over 1 MiB of them, and its task's file keeps every line",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(
        `  yield* Task.exec("bash", ["-c", "seq -f %0${String(CUT_COMMAND_LINE_DIGITS)}g 1 ${String(CUT_COMMAND_LINES)}; exit ${String(FAILED_COMMAND_EXIT_CODE)}"]);`,
      );
      expect(ran.exitCode, ran.standardError).toBe(FAILED_COMMAND_EXIT_CODE);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      const kept = numberedLines(printed);
      const firstKept = kept[0] ?? 0;
      expect(printed[0]).toBe(
        "warning: [main] only the last 1 MiB of its commands' output prints, and the rest is in <run folder>/1.output",
      );
      expect(printed.slice(1 + kept.length)).toEqual([
        `error: [main] main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        `recap: [main] 1.output | main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        CUT_RECAPPED_NUMBER_LINE,
        `recap: [main] (${String(CUT_COMMAND_LINES - CUT_RECAPPED_OUTPUT_LINES)} lines are not shown)`,
        CUT_RECAPPED_NUMBER_LINE,
        CUT_RECAPPED_NUMBER_LINE,
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
      expect(firstKept).toBeGreaterThan(1);
      expect(kept).toEqual(
        Array.from(
          { length: CUT_COMMAND_LINES - firstKept + 1 },
          (_unused, index) => firstKept + index,
        ),
      );
      expect(numberTexts(printed)).toEqual(
        Array.from({ length: CUT_COMMAND_LINES - firstKept + 1 }, (_unused, index) =>
          cutCommandLineText(firstKept + index),
        ),
      );
      const keptBytes = numberTexts(printed).reduce((bytes, text) => bytes + text.length + 1, 0);
      expect(keptBytes).toBeLessThanOrEqual(HELD_COMMAND_OUTPUT_BYTES);
      expect(keptBytes).toBeGreaterThan(
        HELD_COMMAND_OUTPUT_BYTES -
          CUT_COMMAND_LINE_DIGITS -
          1 -
          RUNS_OF_A_CUT_STANDARD_OUTPUT * BYTES_EACH_RUN_OF_HELD_OUTPUT_COSTS,
      );
      expect(numberTexts(yield* readFirstTaskFile(ran.standardError))).toEqual(
        Array.from({ length: CUT_COMMAND_LINES }, (_unused, index) =>
          cutCommandLineText(index + 1),
        ),
      );
    }),
  ),
);

export const cutPassingCommandOutput = makeTest(
  "a command that writes more than 1 MiB and passes leaves no cut warning when a later command fails its task, which prints only the failed command's output",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(
        `  yield* Task.exec("bash", ["-c", "seq -f %0${String(CUT_COMMAND_LINE_DIGITS)}g 1 ${String(CUT_COMMAND_LINES)}"]);
  yield* Task.exec("bash", ["-c", "echo small; exit ${String(FAILED_COMMAND_EXIT_CODE)}"]);`,
      );
      expect(ran.exitCode, ran.standardError).toBe(FAILED_COMMAND_EXIT_CODE);
      expect(withLocationsNamed(linesBetweenTheRunLines(ran.standardError))).toEqual([
        "[main] small",
        `error: [main] main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        `recap: [main] 1.output | main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "recap: [main] small",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

const PROMPT_LINE = "[main] name?";

export const promptAfterCutCommandOutput = makeTest(
  "a command that writes more than 1 MiB to standard output, then an unfinished prompt line to standard error, and fails prints that prompt line once after the cut",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(
        `  yield* Task.exec("bash", ["-c", "seq -f %0${String(CUT_COMMAND_LINE_DIGITS)}g 1 ${String(CUT_COMMAND_LINES)}; printf 'name?' >&2; exit ${String(FAILED_COMMAND_EXIT_CODE)}"]);`,
      );
      expect(ran.exitCode, ran.standardError).toBe(FAILED_COMMAND_EXIT_CODE);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      const kept = numberedLines(printed.filter((line) => line !== PROMPT_LINE));
      expect(kept.at(-1)).toBe(CUT_COMMAND_LINES);
      expect(printed.filter((line) => !line.startsWith("[main] 0"))).toEqual([
        "warning: [main] only the last 1 MiB of its commands' output prints, and the rest is in <run folder>/1.output",
        PROMPT_LINE,
        `error: [main] main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        `recap: [main] 1.output | main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        CUT_RECAPPED_NUMBER_LINE,
        `recap: [main] (${String(CUT_COMMAND_LINES + 1 - CUT_RECAPPED_OUTPUT_LINES)} lines are not shown)`,
        CUT_RECAPPED_NUMBER_LINE,
        `recap: ${PROMPT_LINE}`,
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
    }),
  ),
);

export const failedCommandByteOrderMarks = makeTest(
  "a failed command's printed output and its task's file leave out a byte order mark at the start of a stream and keep one later in it",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(
        `  yield* Task.exec("bash", ["-c", "printf '\\\\357\\\\273\\\\277start\\\\n'; printf 'middle\\\\n\\\\357\\\\273\\\\277kept\\\\n'; exit ${String(FAILED_COMMAND_EXIT_CODE)}"]);`,
      );
      expect(ran.exitCode, ran.standardError).toBe(FAILED_COMMAND_EXIT_CODE);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      expect(printed).toEqual([
        "[main] start",
        "[main] middle",
        "[main] \uFEFFkept",
        `error: [main] main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        `recap: [main] 1.output | main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "recap: [main] start",
        "recap: [main] middle",
        "recap: [main] \uFEFFkept",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
      expect(withLocationsNamed(yield* readFirstTaskFile(ran.standardError))).toEqual([
        "started: [main], <seconds>, 1.output",
        ...throughTheEndedLine(printed),
      ]);
    }),
  ),
);

const LINES_OF_TWO_STREAMS = ["[main] \uFFFD", "[main] later"] as const;

export const failedCommandStreamEnds = makeTest(
  "a command that fails prints a stream that ended inside a character as a line of its own, next to what its other stream wrote in whichever order Task read them, in the same order as its task's file, and its recap lists standard output before standard error",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(
        `  yield* Task.exec("sh", ["-c", "printf '\\\\342'; exec 1>&-; echo later >&2; exit ${String(FAILED_COMMAND_EXIT_CODE)}"]);`,
      );
      expect(ran.exitCode, ran.standardError).toBe(FAILED_COMMAND_EXIT_CODE);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      const outputLines = printed.slice(0, LINES_OF_TWO_STREAMS.length);
      expect(outputLines.toSorted()).toEqual(LINES_OF_TWO_STREAMS.toSorted());
      expect(printed).toEqual([
        ...outputLines,
        `error: [main] main.ts:<location>: CommandFailed: sh exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        `recap: [main] 1.output | main.ts:<location>: CommandFailed: sh exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "recap: [main] \uFFFD",
        "recap: [main] later",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
      expect(withLocationsNamed(yield* readFirstTaskFile(ran.standardError))).toEqual([
        "started: [main], <seconds>, 1.output",
        ...throughTheEndedLine(printed),
      ]);
    }),
  ),
);

export const printedCommand = makeTest(
  "a command with print: true prints its output as it writes it, and a failure does not print it again, though its error's message carries its standard error",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(`  yield* Task.exec("echo", ["live"], { print: true });
  yield* Effect.log("after the first command");
  yield* Task.exec("bash", ["-c", "echo once >&2; exit ${String(PRINTED_FAILED_COMMAND_EXIT_CODE)}"], { print: true });`);
      expect(ran.exitCode, ran.standardError).toBe(PRINTED_FAILED_COMMAND_EXIT_CODE);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      expect(printed).toEqual([
        "[main] live",
        "[main] after the first command",
        "[main] once",
        `error: [main] main.ts:<location>: CommandFailed: bash exited with code ${String(PRINTED_FAILED_COMMAND_EXIT_CODE)}`,
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        `recap: [main] 1.output | main.ts:<location>: CommandFailed: bash exited with code ${String(PRINTED_FAILED_COMMAND_EXIT_CODE)}`,
        "recap: [main] once",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
      expect(withLocationsNamed(yield* readFirstTaskFile(ran.standardError))).toEqual([
        "started: [main], <seconds>, 1.output",
        ...throughTheEndedLine(printed),
      ]);
    }),
  ),
);

export const printOptionTypes = makeTest(
  'Task.exec takes print, secret or stdio: "inherit", but no two of them together',
  Effect.scoped(
    Effect.gen(function* () {
      const failed = yield* failureAsValue(
        typeCheckSource(`import { Effect, Redacted } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const listed: string = yield* Task.exec("ls", [], { print: true });
  const hidden: Redacted.Redacted = yield* Task.exec("ls", [], { secret: true });
  yield* Task.exec("ls", [], { print: true, secret: true });
  yield* Task.exec("ls", [], { print: true, stdio: "inherit" });
  yield* Task.exec("ls", [], { secret: true, stdio: "inherit" });
  const printAndSecret = { print: true, secret: true } as const;
  yield* Task.exec("ls", [], printAndSecret);
  const printAndStdio = { print: true, stdio: "inherit" } as const;
  yield* Task.exec("ls", [], printAndStdio);
  const secretAndStdio = { secret: true, stdio: "inherit" } as const;
  yield* Task.exec("ls", [], secretAndStdio);
  yield* Effect.log(listed, hidden);
}) });`),
      );
      expect(failed.message).toContain(
        "main.ts(6,45): error TS2322: Type 'true' is not assignable to type 'undefined'.",
      );
      expect(failed.message).toContain(
        "main.ts(7,32): error TS2322: Type 'true' is not assignable to type 'never'.",
      );
      expect(failed.message).toContain(
        "main.ts(8,32): error TS2322: Type 'true' is not assignable to type 'never'.",
      );
      const compilerLines = failed.message.split("\n").map((compilerLine) => compilerLine.trim());
      for (const [options, key] of [
        ["{ readonly print: true; readonly secret: true; }", "print"],
        [`{ readonly print: true; readonly stdio: "inherit"; }`, "print"],
        [`{ readonly secret: true; readonly stdio: "inherit"; }`, "secret"],
      ] as const) {
        const errorLine = compilerLines.findIndex((compilerLine) =>
          compilerLine.includes(`error TS2345: Argument of type '${options}' is not assignable`),
        );
        const reasons = [
          `Types of property '${key}' are incompatible.`,
          "Type 'true' is not assignable to type 'never'.",
        ];
        expect(errorLine).toBeGreaterThan(-1);
        expect(compilerLines.slice(errorLine + 1, errorLine + 1 + reasons.length)).toEqual(reasons);
      }
      expect(failed.message).not.toContain("main.ts(4,");
      expect(failed.message).not.toContain("main.ts(5,");
    }),
  ),
);
