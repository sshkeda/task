import { expect } from "bun:test";

import { Effect, FileSystem } from "effect";

import { exists, write } from "../shared/access-files.ts";
import { AWAIT_SIGNALS_SOURCE } from "../shared/await-signals-in-fixtures.ts";
import { copyTheTaskPackageInto } from "../shared/copy-the-task-package.ts";
import { findMisprintedErrorLines } from "../shared/find-misprinted-error-lines.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeScratchDirectory } from "../shared/make-temporary-directories.ts";
import { makeTest } from "../shared/make-tests.ts";
import { runTaskProcess, startTaskProcess } from "../shared/run-task-processes.ts";
import { linesBetweenTheRunLines } from "../shared/split-run-lines.ts";

export const duplicate = makeTest(
  "two tasks with one name are refused",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "same", run: Effect.void });
export const b = Task.make({ name: "same", run: Effect.void });`,
      });

      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:3:21: TaskMadeMoreThanOnce: makes the task [same], which 2 Task.make() calls make",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:4:23: TaskMadeMoreThanOnce: makes the task [same], which 2 Task.make() calls make",
      );
    }),
  ),
);

export const importCycle = makeTest(
  "task files that import each other run, with one worker or many",
  Effect.forEach(
    ["1", "4"],
    (workerCount) =>
      Effect.scoped(
        Effect.gen(function* () {
          const project = yield* makeProject({
            "build.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { lint } from "./main.ts";
export const build = Task.make({ name: "build", run: Effect.gen(function* () { yield* lint; yield* Effect.log("build ran"); }) });`,
            "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { build } from "./build.ts";
export const lint = Task.make({ name: "lint", run: Effect.log("lint ran") });
export const busy = Task.make({ name: "busy", run: Effect.sleep("1 second") });
export default Task.make({ name: "main", run: Task.all([busy, build, lint]) });`,
          });

          const ran = yield* runTaskProcess(project, "main.ts", {
            SSHKEDA_TASK_WORKERS: workerCount,
          });
          expect(ran.exitCode, `${workerCount}\n${ran.standardError}`).toBe(0);
          expect(ran.standardError, workerCount).toContain("[lint] lint ran");
          expect(ran.standardError, workerCount).toContain("[build] build ran");
        }),
      ),
    { concurrency: "unbounded", discard: true },
  ),
);

export const unexported = makeTest(
  "tasks that are not exported run, including one made in a module that is only imported transitively",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "steps.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const hiddenStep = Task.make({ name: "hidden-step", run: Effect.log("hidden step ran") });
export const steps = Task.all([hiddenStep]);`,
        "group.ts": `export { steps } from "./steps.ts";`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { steps } from "./group.ts";
const helper = Task.make({ name: "helper", run: Effect.log("helper ran") });
const hidden = Task.make({ name: "hidden", run: Effect.all([helper, steps], { discard: true }) });
export default hidden;`,
      });

      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardError).toContain("[helper] helper ran");
      expect(ran.standardError).toContain("[hidden-step] hidden step ran");
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const duplicateWithoutExports = makeTest(
  "two unexported tasks with one name in different modules are refused",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "other.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
Task.make({ name: "same", run: Effect.void });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import "./other.ts";
const same = Task.make({ name: "same", run: Effect.log("body ran") });
export default same;`,
      });

      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: other.ts:3:6: TaskMadeMoreThanOnce: makes the task [same], which 2 Task.make() calls make",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:4:19: TaskMadeMoreThanOnce: makes the task [same], which 2 Task.make() calls make",
      );
      expect(ran.standardError).not.toContain("body ran");
    }),
  ),
);

export const madeAnywhere = makeTest(
  "tasks made in a function, a loop, a dynamically imported file or with a computed name run",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "checks.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const makeChecks = (names: readonly string[]) =>
  names.map((name) => Task.make({ name, run: Effect.log(\`\${name} ran\`) }));`,
        "loaded.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const loaded = Task.make({ name: "loaded", run: Effect.log("loaded ran") });`,
        "main.ts": `import { Effect } from "effect";
import * as taskLibrary from "@sshkeda/task";
import { makeChecks } from "./checks.ts";
const where = "./loaded.ts";
const { loaded } = await import(where);
function make() {
  return taskLibrary.Task.make({ name: "inner", run: Effect.log("inner ran") });
}
export default taskLibrary.Task.make({ name: "main", run: taskLibrary.Task.all([make(), loaded, ...makeChecks(["lint", "test"])]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      for (const line of [
        "[inner] inner ran",
        "[loaded] loaded ran",
        "[lint] lint ran",
        "[test] test ran",
      ]) {
        expect(ran.standardError).toContain(line);
      }
      expect(ran.exitCode, ran.standardError).toBe(0);
    }),
  ),
);

export const madeTwiceByPackage = makeTest(
  "a task that a package function makes twice is refused at each caller",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/checks/package.json":
          '{ "name": "checks", "type": "module", "exports": "./index.ts" }',
        "node_modules/checks/index.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = (rules: readonly string[]) => Task.make({ name: "check", run: Effect.log(rules.join(", ")) });`,
        "main.ts": `import { Task } from "@sshkeda/task";
import { check } from "checks";
const first = check(["taste"]);
const second = check(["taste", "team"]);
export default first;`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:3:15: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:4:16: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
      );
      expect(ran.standardError).not.toContain("taste");
    }),
  ),
);

export const madeTwiceUnderCustomFormatter = makeTest(
  "two tasks with one name are refused at each Task.make() call in their file while the project formats stack traces itself",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "formatter.ts": `Error.prepareStackTrace = () => "formatted by the project";`,
        "tasks.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const a = Task.make({ name: "same", run: Effect.void });
export const b = Task.make({ name: "same", run: Effect.void });`,
        "main.ts": `import "./formatter.ts";
import { a } from "./tasks.ts";
export default a;`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: tasks.ts:3:23: TaskMadeMoreThanOnce: makes the task [same], which 2 Task.make() calls make",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: tasks.ts:4:23: TaskMadeMoreThanOnce: makes the task [same], which 2 Task.make() calls make",
      );
    }),
  ),
);

export const madeTwiceAtTopOfPackage = makeTest(
  "two tasks with one name made at the top of an installed package's file are refused at each Task.make() call in that file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/checks/package.json":
          '{ "name": "checks", "type": "module", "exports": "./index.ts" }',
        "node_modules/checks/index.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const a = Task.make({ name: "check", run: Effect.void });
export const b = Task.make({ name: "check", run: Effect.void });`,
        "main.ts": `import { a } from "checks";
export default a;`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: node_modules/checks/index.ts:3:23: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: node_modules/checks/index.ts:4:23: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
      );
    }),
  ),
);

const makeFromCodeOutsideAnyFile = (makeCall: string) =>
  makeProject({
    "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
await new Promise((resolve) => setTimeout(new Function("Task", "Effect", "resolve", '${makeCall}; resolve();'), 0, Task, Effect, resolve));
export default Task.make({ name: "main", run: Effect.log("main ran") });`,
  });

export const madeOutsideAnyFile = makeTest(
  "a task made by code that no source file holds is refused, since its package is unknown",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeFromCodeOutsideAnyFile(
        'Task.make({ name: "hidden", run: Effect.void })',
      );
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: TaskMadeAtUnknownLocation: makes the task [hidden], but no source file is named for its Task.make() call in the call stack task can read, so task cannot tell which package the task belongs to",
      );
      expect(ran.standardError).not.toContain("main ran");
    }),
  ),
);

export const definitionNotGivenOutsideAnyFile = makeTest(
  "Task.make() given a string by code that no source file holds is refused with TaskDefinitionNotGiven without a location",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeFromCodeOutsideAnyFile('Task.make("check")');
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError).toMatch(
        /^error: (?:\[main\] )?TaskDefinitionNotGiven: calls Task\.make\(\) with "check", which is not a task definition$/mu,
      );
    }),
  ),
);

export const madeByCodeEffectRuns = makeTest(
  "a task made by generated code that Effect runs is refused as made at an unknown location instead of being placed inside Effect",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const makeHidden = new Function("Task", "Effect", 'return Task.make({ name: "hidden", run: Effect.void })');
await Effect.runPromise(Effect.yieldNow.pipe(Effect.andThen(Effect.sync(() => makeHidden(Task, Effect)))));
export default Task.make({ name: "main", run: Effect.log("main ran") });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError).toMatch(
        /^error: TaskMadeAtUnknownLocation: makes the task \[hidden\]/mu,
      );
      expect(ran.standardError).not.toContain("node_modules/effect");
      expect(ran.standardError).not.toContain("main ran");
    }),
  ),
);

export const rootListNamedLikeATask = makeTest(
  "a task named like the file whose default export lists it is refused at its Task.make() call and at that file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const named = Task.make({ name: "main.ts", run: Effect.void });
export default Task.all([named]);`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:3:20: TaskMadeMoreThanOnce: makes the task [main.ts], which 2 Task.make() calls make",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts: TaskMadeMoreThanOnce: makes the task [main.ts], which 2 Task.make() calls make",
      );
      expect(ran.standardError).not.toContain("node_modules/effect");
    }),
  ),
);

export const formatterAccessor = makeTest(
  "a project that defines Error.prepareStackTrace as an accessor keeps its formatter after Task.make(), and its tasks are refused as made at an unknown location",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "formatter.ts": `const formatters: unknown[] = [() => "formatted by the project"];
Object.defineProperty(Error, "prepareStackTrace", { configurable: true, get: () => formatters.at(-1), set: (formatter) => { formatters.push(formatter); } });
export const readFormatter = () => formatters.at(-1);`,
        "main.ts": `import { readFormatter } from "./formatter.ts";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const main = Task.make({ name: "main", run: Effect.void });
console.log(\`formatter after Task.make: \${String(readFormatter())}\`);
export default main;`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardOutput).toContain(
        'formatter after Task.make: () => "formatted by the project"',
      );
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError).toMatch(
        /^error: TaskMadeAtUnknownLocation: makes the task \[main\]/mu,
      );
    }),
  ),
);

export const readOnlyStackTraceLimit = makeTest(
  "a project whose Error.stackTraceLimit is read-only can make tasks and keeps its own stack formatter after Task.make()",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "formatter.ts": `Object.defineProperty(Error, "stackTraceLimit", { value: 10, writable: false, configurable: true });
Error.prepareStackTrace = () => "formatted by the project";`,
        "main.ts": `import "./formatter.ts";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const main = Task.make({ name: "main", run: Effect.void });
console.log(\`stack after Task.make: \${String(new Error("checked").stack)}\`);
export default main;`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardOutput).toContain("stack after Task.make: formatted by the project");
      expect(ran.standardError).not.toContain("Attempted to assign to readonly property");
    }),
  ),
);

export const badNames = makeTest(
  "a task whose name is empty or not a string is refused",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "", run: Effect.log("body ran") });
export const numbered = Task.make({ name: 42, run: Effect.void });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:3:21: TaskNameEmpty: calls Task.make() with an empty name",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:4:30: TaskNameNotString: calls Task.make() with the name 42, which is not a string",
      );
      expect(ran.standardError).not.toContain("body ran");
    }),
  ),
);

export const blank = makeTest(
  "a task whose name is only whitespace is refused",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "  ", run: Effect.void });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:3:21: TaskNameBlank: calls Task.make() with a name of only whitespace",
      );
    }),
  ),
);

export const madeInBody = makeTest(
  "a task made inside another task's body runs when that body awaits it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Task.make({ name: "late", run: Effect.log("late ran") });
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardError).toContain("[late] late ran");
      expect(ran.standardError).toMatch(/^passed: 2 tasks, [\d.]+s$/mu);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

const projectLoadingLateFile = (lateTaskOptions: string) =>
  makeProject({
    "late.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const late = Task.make({ name: "late", run: Effect.log("late ran")${lateTaskOptions} });`,
    "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const { late } = yield* Effect.promise(() => import("./late.ts"));
  yield* late;
}) });`,
  });

export const madeByLateImport = makeTest(
  "a task in a file that a task body loads with import() runs when that body awaits it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* projectLoadingLateFile("");
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardError).toContain("[late] late ran");
      expect(ran.standardError).toMatch(/^passed: 2 tasks, [\d.]+s$/mu);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const brokenByLateImport = makeTest(
  "a task with an invalid timeout in a file that a task body loads with import() is refused when that body awaits it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* projectLoadingLateFile(", timeout: -1");
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: [late] TaskTimeoutInvalid: has the timeout -1, which is not a duration above 0",
      );
      expect(ran.standardError).not.toContain("late ran");
    }),
  ),
);

const SETUP_LIMIT_SHORTER_THAN_THE_TEST = { SSHKEDA_TASK_SETUP_LIMIT: "5 seconds" } as const;

export const lateImportThrowsOnTheMainThread = makeTest(
  "a file that a task body loads with import() and that throws only when the main thread loads it fails the body that awaits it with that exception at the line that threw, and the task it makes is not counted",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  throw new Error("late module refuses the main thread");
}
export const late = Task.make({ name: "late", run: Effect.log("late ran") });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const { late } = yield* Effect.promise(() => import("./late.ts"));
  yield* late;
}) });`,
      });
      const started = yield* startTaskProcess(
        project,
        "main.ts",
        SETUP_LIMIT_SHORTER_THAN_THE_TEST,
      );
      const ran = yield* started.waitForExit.pipe(
        Effect.onInterrupt(() => started.sendSignal("KILL")),
      );
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "error: [main] late.ts:5:13: Error: late module refuses the main thread",
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        "recap: [main] 1.output | late.ts:5:13: Error: late module refuses the main thread",
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
  "30 seconds",
);

const CHECK_MADE_IN_FIRST_AND_SECOND =
  "TaskMadeInTwoFiles: Task found the task [check] made in first.ts and in second.ts; give each task name one file";

export const duplicateCheckImportThrowsOnTheMainThread = makeTest(
  "a second file with a task named like one that already ran, which a body loads with import() and which throws only when the main thread loads it, is refused as made in two files without the main thread loading it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("first ran") });`,
        "second.ts": `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  throw new Error("second module refuses the main thread");
}
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* first.check;
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check;
}) });`,
      });
      const started = yield* startTaskProcess(
        project,
        "main.ts",
        SETUP_LIMIT_SHORTER_THAN_THE_TEST,
      );
      const ran = yield* started.waitForExit.pipe(
        Effect.onInterrupt(() => started.sendSignal("KILL")),
      );
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "[check] first ran",
        `error: second.ts:7:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
        "ended: [main], <seconds>, stopped",
        "failed: 0 of 2 tasks, 1 stopped, <seconds>",
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
  "30 seconds",
);

const SECOND_FILE_THAT_HANGS_ON_THE_MAIN_THREAD = `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  await new Promise(() => {});
}
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`;

const SETUP_LIMIT_LONGER_THAN_A_SLOW_START = { SSHKEDA_TASK_SETUP_LIMIT: "10 seconds" } as const;

const FIRST_FILE_THAT_RUNS = `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("first ran") });`;

const errorLinesOfTheRun = (ran: { readonly standardError: string }) =>
  linesBetweenTheRunLines(ran.standardError).filter((line) => line.startsWith("error: "));

export const duplicateCheckImportHangsOnTheMainThread = makeTest(
  "a second file with a task named like one that already ran, which a body loads with import() and which never finishes loading on the main thread, is refused as made in two files at once with one error line",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": FIRST_FILE_THAT_RUNS,
        "second.ts": SECOND_FILE_THAT_HANGS_ON_THE_MAIN_THREAD,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* first.check;
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check;
}) });`,
      });
      const started = yield* startTaskProcess(
        project,
        "main.ts",
        SETUP_LIMIT_LONGER_THAN_A_SLOW_START,
      );
      const ran = yield* started.waitForExit.pipe(
        Effect.onInterrupt(() => started.sendSignal("KILL")),
      );
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: second.ts:7:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
  "45 seconds",
);

export const duplicateCheckImportHangsWhileTheFirstRuns = makeTest(
  "a second file with a task named like one that is still running, which a body loads with import() and which never finishes loading on the main thread, is refused as made in two files at once with one error line and fails no other request, with one worker or many",
  Effect.forEach(
    ["1", "4"],
    (workerCount) =>
      Effect.scoped(
        Effect.gen(function* () {
          const project = yield* makeProject({
            "first.ts": `import { writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.gen(function* () {
  writeFileSync("check-running", "");
  yield* Effect.never;
}) });`,
            "second.ts": SECOND_FILE_THAT_HANGS_ON_THE_MAIN_THREAD,
            "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const left = Task.make({ name: "left", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* first.check;
}) });
const right = Task.make({ name: "right", run: Effect.gen(function* () {
  yield* awaitFile("check-running");
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check;
}) });
export default Task.make({ name: "main", run: Task.allSettled([left, right]) });`,
          });
          const started = yield* startTaskProcess(project, "main.ts", {
            ...SETUP_LIMIT_LONGER_THAN_A_SLOW_START,
            SSHKEDA_TASK_WORKERS: workerCount,
          });
          const ran = yield* started.waitForExit.pipe(
            Effect.onInterrupt(() => started.sendSignal("KILL")),
          );
          expect(errorLinesOfTheRun(ran), workerCount).toEqual([
            `error: second.ts:7:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
          ]);
          expect(ran.exitCode, workerCount).toBe(1);
        }),
      ),
    { discard: true },
  ),
  "90 seconds",
);

export const duplicateCheckImportHangsUnderACatchingBody = makeTest(
  "a second file with a task named like one that already ran, which never finishes loading on the main thread, is refused as made in two files at once and fails the run even when the body that awaits its task catches the failure",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": FIRST_FILE_THAT_RUNS,
        "second.ts": SECOND_FILE_THAT_HANGS_ON_THE_MAIN_THREAD,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* first.check;
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check.pipe(Effect.catchCause(() => Effect.log("main caught the failure")));
}) });`,
      });
      const started = yield* startTaskProcess(
        project,
        "main.ts",
        SETUP_LIMIT_LONGER_THAN_A_SLOW_START,
      );
      const ran = yield* started.waitForExit.pipe(
        Effect.onInterrupt(() => started.sendSignal("KILL")),
      );
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: second.ts:7:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
  "45 seconds",
);

export const sameNameInTwoLateFiles = makeTest(
  "a second task with a name another file's task already ran under is refused when a body loads it with import() and awaits it, instead of being skipped",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("first ran") });`,
        "second.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* first.check;
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(ran.standardError).toContain("[check] first ran\n");
      expect(ran.standardError.split("\n")).toContain(
        `error: second.ts:3:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
      );
      expect(ran.standardError).not.toContain("second ran");
      expect(ran.standardError).not.toMatch(/^passed: /mu);
    }),
  ),
);

const MADE_IN_TWO_FILES_LINES = [
  `error: second.ts:3:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
] as const;

export const sameNameWhileTheFirstFileIsHeld = makeTest(
  "a task a body requests from a second file while the main thread holds a first file with a task of that name before it makes that task is refused with one TaskMadeInTwoFiles line naming both files",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": `import { existsSync, writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  writeFileSync("first-held-on-main-thread", "");
  await new Promise<void>((resolve) => { const interval = setInterval(() => { if (existsSync("release-first")) { clearInterval(interval); resolve(); } }, 10); });
}
export const check = Task.make({ name: "check", run: Effect.log("first ran") });`,
        "second.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`,
        "main.ts": `import { existsSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const awaitFile = (path: string) => Effect.callback<void>((resume) => {
  const interval = setInterval(() => { if (existsSync(path)) { clearInterval(interval); resume(Effect.void); } }, 10);
  return Effect.sync(() => clearInterval(interval));
});
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* first.check;
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  yield* awaitFile("first-held-on-main-thread");
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check;
}) });
export default Task.make({ name: "main", run: Task.allSettled([left, right]) });`,
      });
      const started = yield* startTaskProcess(project, "main.ts");
      const ran = yield* Effect.gen(function* () {
        yield* started.waitForLines(MADE_IN_TWO_FILES_LINES);
        yield* write(`${project.directory}/release-first`, "");
        return yield* started.waitForExit;
      }).pipe(Effect.onInterrupt(() => started.sendSignal("KILL")));
      expect(
        linesBetweenTheRunLines(ran.standardError).filter((line) => line.startsWith("error: ")),
      ).toEqual([...MADE_IN_TWO_FILES_LINES]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
  "30 seconds",
);

export const sameNameAsAnUnrunLoadedTask = makeTest(
  "a task a body loads with import() under the name of a task loaded at startup that has not run is refused when that body awaits it, and the run ends",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("first ran") });`,
        "second.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import "./first.ts";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check;
}) });`,
      });
      const started = yield* startTaskProcess(project, "main.ts");
      const ran = yield* started.waitForExit.pipe(
        Effect.onInterrupt(() => started.sendSignal("KILL")),
      );
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        `error: second.ts:3:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
        "ended: [main], <seconds>, stopped",
        "failed: 0 of 1 task, 1 stopped, <seconds>",
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
  "30 seconds",
);

export const sameNameInOneSettledList = makeTest(
  "two tasks with one name from two files that an isolated task loads with import() and passes to Task.allSettled() are refused, instead of the list keeping only the last",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.fail({ _tag: "FirstFailed" }) });`,
        "second.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", worker: "isolated", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* Task.allSettled([first.check, second.check]);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(ran.standardError).toMatch(
        /^error: \S+: TaskMadeInTwoFiles: Task found the task \[check\] made in first\.ts and in second\.ts; give each task name one file$/mu,
      );
      expect(ran.standardError).not.toMatch(/^passed: /mu);
    }),
  ),
);

const LATE_FILE_HELD_ON_THE_MAIN_THREAD = `import { writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  writeFileSync("late-held-on-main-thread", "");
  await new Promise(() => {});
}
export const check = Task.make({ name: "check", output: Schema.String, run: Effect.log("late ran").pipe(Effect.as("late value")) });`;

const CHECK_MADE_IN_LATE_AND_MAIN =
  "TaskMadeInTwoFiles: Task found the task [check] made in late.ts and in main.ts; give each task name one file";

const bodyTaskNamedLikeAHeldLateTask = (catchFailure: string) =>
  makeProject({
    "late.ts": LATE_FILE_HELD_ON_THE_MAIN_THREAD,
    "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const late = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.log(\`got \${yield* late.check${catchFailure}}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  yield* awaitFile("late-held-on-main-thread");
  const check = Task.make({ name: "check", output: Schema.String, run: Effect.log("in-body ran").pipe(Effect.as("in-body value")) });
  yield* Effect.log(\`got \${yield* check${catchFailure}}\`);
}) });
export default Task.make({ name: "main", run: Task.allSettled([left, right]) });`,
  });

export const bodyTaskNamedLikeALateTaskOfAnotherFile = makeTest(
  "a task made in a body under the name of a late task of another file that the main thread is still loading for another body is refused with TaskMadeInTwoFiles instead of sharing the late task's result",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* bodyTaskNamedLikeAHeldLateTask("");
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: main.ts:31:22: ${CHECK_MADE_IN_LATE_AND_MAIN}`,
      ]);
      expect(ran.standardError).not.toContain("ran");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const bodyTaskNamedLikeALateTaskOfAnotherFileCaught = makeTest(
  "a task made in a body under the name of a late task of another file that the main thread is still loading fails the run with TaskMadeInTwoFiles even when both bodies that await the task catch their failures",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* bodyTaskNamedLikeAHeldLateTask(
        '.pipe(Effect.catch(() => Effect.succeed("caught")))',
      );
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: main.ts:31:22: ${CHECK_MADE_IN_LATE_AND_MAIN}`,
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const lateTaskNamedLikeABodyTaskOfAnotherFile = makeTest(
  "a late task requested under the name of a task that a body of another file made and is still running is refused with TaskMadeInTwoFiles without the main thread loading the late file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": `import { writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  writeFileSync("late-loaded-on-main-thread", "");
}
export const check = Task.make({ name: "check", output: Schema.String, run: Effect.log("late ran").pipe(Effect.as("late value")) });`,
        "main.ts": `import { writeFileSync } from "node:fs";
import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  const check = Task.make({ name: "check", output: Schema.String, run: Effect.gen(function* () {
    writeFileSync("body-task-running", "");
    return yield* Effect.never;
  }) });
  yield* Effect.log(\`got \${yield* check}\`);
}) });
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  yield* awaitFile("body-task-running");
  const late = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.log(\`got \${yield* late.check}\`);
}) });
export default Task.make({ name: "main", run: Task.allSettled([left, right]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: late.ts:8:27: ${CHECK_MADE_IN_LATE_AND_MAIN}`,
      ]);
      expect(yield* exists(`${project.directory}/late-loaded-on-main-thread`)).toBe(false);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const helperTaskNamedLikeALateTask = makeTest(
  "a task that a late file's helper makes with return Task.make() inside a body is attributed to the calling file and refused with TaskMadeInTwoFiles when the late file's own task of that name was requested first",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": `import { writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  writeFileSync("late-held-on-main-thread", "");
  await new Promise(() => {});
}
export const check = Reflect.get(globalThis, "skipModuleCheck") === true ? undefined : Task.make({ name: "check", output: Schema.String, run: Effect.log("module check ran").pipe(Effect.as("module value")) });
export const makeOther = () => Task.make({ name: "check", output: Schema.String, run: Effect.log("helper check ran").pipe(Effect.as("helper value")) });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const late = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.log(\`got \${yield* late.check!}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  yield* awaitFile("late-held-on-main-thread");
  Reflect.set(globalThis, "skipModuleCheck", true);
  const late = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.log(\`got \${yield* late.makeOther()}\`);
}) });
export default Task.make({ name: "main", run: Task.allSettled([left, right]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: main.ts:33:40: ${CHECK_MADE_IN_LATE_AND_MAIN}`,
      ]);
      expect(ran.standardError).not.toContain("check ran");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

const SECOND_FILE_THAT_MARKS_A_MAIN_THREAD_LOAD = `import { writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  writeFileSync("second-loaded-on-main-thread", "");
}
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`;

export const sameNameWhileTheFirstLateFileLoads = makeTest(
  "a task from a second late file that a body requests while the main thread still loads a first late file with a task of that name is refused with TaskMadeInTwoFiles without the main thread loading the second file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": `import { writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  writeFileSync("first-held-on-main-thread", "");
  await new Promise(() => {});
}
export const check = Task.make({ name: "check", run: Effect.log("first ran") });`,
        "second.ts": SECOND_FILE_THAT_MARKS_A_MAIN_THREAD_LOAD,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* first.check;
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  yield* awaitFile("first-held-on-main-thread");
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check;
}) });
export default Task.make({ name: "main", run: Task.allSettled([left, right]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: second.ts:8:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
      ]);
      expect(yield* exists(`${project.directory}/second-loaded-on-main-thread`)).toBe(false);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const sameNameAfterTheLoadedTaskRan = makeTest(
  "a task from a second file that a body requests after the task of that name loaded at startup from a first file has run is refused with TaskMadeInTwoFiles without the main thread loading the second file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": FIRST_FILE_THAT_RUNS,
        "second.ts": SECOND_FILE_THAT_MARKS_A_MAIN_THREAD_LOAD,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { check } from "./first.ts";
const later = Task.make({ name: "later", worker: "isolated", run: Effect.gen(function* () {
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check;
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* check;
  yield* later;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const firstRanThenSecondRefused = [
        "[check] first ran",
        `error: second.ts:8:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
      ];
      expect(
        linesBetweenTheRunLines(ran.standardError).slice(0, firstRanThenSecondRefused.length),
      ).toEqual(firstRanThenSecondRefused);
      expect(errorLinesOfTheRun(ran)).toHaveLength(1);
      expect(yield* exists(`${project.directory}/second-loaded-on-main-thread`)).toBe(false);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const rootListOfATaskSplitByThread = makeTest(
  "a root task list whose file takes a task of one name from one file on the main thread and from another file on workers is refused with TaskMadeInTwoFiles",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": FIRST_FILE_THAT_RUNS,
        "second.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`,
        "cli.ts": `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const { check } = await (isMainThread ? import("./first.ts") : import("./second.ts"));
export const other = Task.make({ name: "other", run: Effect.log("other ran") });
export default Task.all([check, other]);`,
      });
      const ran = yield* runTaskProcess(project, "cli.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: second.ts:3:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
      ]);
      expect(ran.standardError).not.toContain("first ran");
      expect(ran.standardError).not.toContain("second ran");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const packageHelperKeepingItsFrameCalledFromTwoFiles = makeTest(
  "a task that a package helper keeping its own stack frame makes for one project file on the main thread and for another on a worker is refused at both calling files when a body awaits it, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/factory/package.json": `{ "name": "factory", "type": "module", "exports": "./index.ts" }`,
        "node_modules/factory/index.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
export const makeCheck = (value: string) => {
  const made = Task.make({ name: "check", output: Schema.String, run: Effect.log(\`\${value} ran\`).pipe(Effect.as(value)) });
  console.debug(made.name);
  return [made][0]!;
};`,
        "a.ts": `import { makeCheck } from "factory";
export const check = Bun.isMainThread ? makeCheck("a value") : undefined;`,
        "b.ts": `import { makeCheck } from "factory";
export const check = Bun.isMainThread ? undefined : makeCheck("b value");`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { check as fromA } from "./a.ts";
import { check as fromB } from "./b.ts";
const check = (fromA ?? fromB)!;
const requester = Task.make({ name: "requester", worker: "isolated", run: Effect.gen(function* () { yield* Effect.log(\`got \${yield* check}\`); }) });
export default Task.make({ name: "main", run: Effect.asVoid(requester) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        "error: a.ts:2:41: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
        "error: b.ts: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
      ]);
      expect(ran.standardError).not.toContain("value ran");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

const BUILDS_MADE_BY_ONE_PACKAGE_HELPER = {
  "node_modules/builds/package.json": `{ "name": "builds", "type": "module", "exports": "./index.ts" }`,
  "node_modules/builds/index.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const builds: unknown[] = [];
export const makeBuild = (target: string) => {
  const made = Task.make({ name: "build", output: Schema.String, run: Effect.log(\`building \${target}\`).pipe(Effect.as(target)) });
  builds.push(made);
  return made;
};`,
  "first.ts": `import { makeBuild } from "builds";
export const build = makeBuild("first");`,
  "second.ts": `import { makeBuild } from "builds";
export const build = makeBuild("second");`,
} as const;

const buildMadeMoreThanOnceAt = (location: string) =>
  `error: ${location}: TaskMadeMoreThanOnce: makes the task [build], which 2 Task.make() calls make`;

const SIBLING_HOLDS_A_WORKER_WHILE_THE_APP_LOADS_SECOND = `import { Deferred, Effect, Fiber } from "effect";
import { Task } from "@sshkeda/task";
import { build as first } from "./first.ts";
export default Task.make({ name: "app", run: Effect.gen(function* () {
  const ready = yield* Deferred.make<void>();
  const sibling = Task.make({ name: "sibling", run: Deferred.succeed(ready, undefined).pipe(Effect.andThen(Effect.sleep("500 millis"))) });
  const running = yield* Effect.forkChild(sibling);
  yield* Deferred.await(ready);
  const { build } = yield* Effect.promise(() => import("./second.ts"));
  yield* Effect.log(\`requested second; got \${yield* build}\`);
  yield* Fiber.join(running);
  void first;
}) });`;

const expectRefusedBeforeBuildRuns = (
  ran: Effect.Success<ReturnType<typeof runTaskProcess>>,
  errorLines: readonly string[],
) => {
  expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([...errorLines]);
  expect(ran.standardError).not.toContain("[build] building");
  expect(ran.standardError).not.toContain("requested second");
  expect(ran.exitCode).toBe(1);
};

export const packageHelperMakingAStartupTaskAgainForALateFile = makeTest(
  "a task that a package helper makes for a file loaded at startup is refused at both calling files when a body loads another file that makes it through the same helper and awaits it, instead of getting the first file's result, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "main.ts": SIBLING_HOLDS_A_WORKER_WHILE_THE_APP_LOADS_SECOND,
      });
      expectRefusedBeforeBuildRuns(yield* runTaskProcess(project, "main.ts"), [
        buildMadeMoreThanOnceAt("first.ts:2:22"),
        buildMadeMoreThanOnceAt("second.ts:2:22"),
      ]);
    }),
  ),
);

export const packageHelperMakingAStartupTaskAgainOnlyOnWorkers = makeTest(
  "a task that a package helper makes for a file loaded at startup is refused at both calling files when a body loads another file that makes it through the same helper only off the main thread and awaits it, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "second.ts": `import { makeBuild } from "builds";
export const build = Bun.isMainThread ? undefined : makeBuild("second");`,
        "main.ts": SIBLING_HOLDS_A_WORKER_WHILE_THE_APP_LOADS_SECOND,
      });
      expectRefusedBeforeBuildRuns(yield* runTaskProcess(project, "main.ts"), [
        buildMadeMoreThanOnceAt("first.ts:2:22"),
        buildMadeMoreThanOnceAt("second.ts"),
      ]);
    }),
  ),
);

export const packageDefaultTaskMadeAgainForALateFile = makeTest(
  "a task that a package makes at module scope through its own factory is refused at both Task.make() calls when a body loads a project file that calls the factory again and awaits it, instead of getting the package's task, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/build-kit/package.json": `{ "name": "build-kit", "type": "module", "exports": "./index.ts" }`,
        "node_modules/build-kit/index.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const builds: unknown[] = [];
export const makeBuild = (target: string) => {
  const made = Task.make({ name: "build", output: Schema.String, run: Effect.log(\`building \${target}\`).pipe(Effect.as(target)) });
  builds.push(made);
  return made;
};
export const defaultBuild = makeBuild("default");`,
        "first.ts": `export { defaultBuild as build } from "build-kit";`,
        "second.ts": `import { makeBuild } from "build-kit";
export const build = makeBuild("custom");`,
        "main.ts": SIBLING_HOLDS_A_WORKER_WHILE_THE_APP_LOADS_SECOND,
      });
      expectRefusedBeforeBuildRuns(yield* runTaskProcess(project, "main.ts"), [
        buildMadeMoreThanOnceAt("node_modules/build-kit/index.ts:5:21"),
        buildMadeMoreThanOnceAt("second.ts:2:22"),
      ]);
    }),
  ),
);

export const caughtPackageHelperTaskMadeAgain = makeTest(
  "a task that a package helper makes for two files is refused at both calling files and fails the run even when the body that awaits it catches the failure, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { build as first } from "./first.ts";
export default Task.make({ name: "app", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./second.ts"));
  yield* Effect.log(\`got \${yield* build.pipe(Effect.catchTag("AwaitedTaskFailed", () => Effect.succeed("fallback")))}\`);
  void first;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("first.ts:2:22"),
        buildMadeMoreThanOnceAt("second.ts:2:22"),
      ]);
      expect(ran.standardError).not.toContain("TaskRegisteredAgainInWorker");
      expect(ran.standardError).not.toMatch(/^passed: /mu);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const packageHelperMakingALateTaskAgainForAnotherLateFile = makeTest(
  "a task that a package helper makes for a file a body loads with import() is refused at both calling files when another body loads a second file that makes it through the same helper and awaits it, instead of getting the first file's result, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./second.ts"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
export default Task.make({ name: "app", run: Effect.gen(function* () {
  yield* left;
  yield* right;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const firstRan = ["[build] building first", "[left] got first"];
      expect(
        linesBetweenTheRunLines(ran.standardError).slice(0, firstRan.length),
        ran.standardError,
      ).toEqual(firstRan);
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("first.ts:2:22"),
        buildMadeMoreThanOnceAt("second.ts:2:22"),
      ]);
      expect(ran.standardError).not.toContain("building second");
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const memoizingPackageHelperConfiguredForTwoFiles = makeTest(
  "a task that a package helper makes once and then hands out again is refused at both calling files for a body that configures it for a second file while the first file's task still runs, instead of getting the first file's result, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/builds/package.json": `{ "name": "builds", "type": "module", "exports": "./index.ts" }`,
        "node_modules/builds/index.ts": `import { writeFileSync } from "node:fs";
import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
let made: Task.Task<string> | undefined;
export const configureBuild = (target: string) => {
  made ??= Task.make({ name: "build", output: Schema.String, run: Effect.sync(() => writeFileSync("build-started", "")).pipe(Effect.andThen(Effect.log(\`building \${target}\`)), Effect.andThen(Effect.sleep("600 millis")), Effect.as(target)) });
  return made;
};`,
        "first.ts": `import { configureBuild } from "builds";
export const build = configureBuild("first");`,
        "second.ts": `import { configureBuild } from "builds";
export const build = configureBuild("second");`,
        "main.ts": `import { existsSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  while (!existsSync("build-started")) yield* Effect.sleep("10 millis");
  const { build } = yield* Effect.promise(() => import("./second.ts"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
export default Task.allSettled([left, right]);`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("first.ts:2:22"),
        buildMadeMoreThanOnceAt("second.ts"),
      ]);
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const packageHelperTaskAwaitingItsNameFromAnotherFile = makeTest(
  "a task that a package helper makes for one file and that awaits the task the helper makes for another file is refused at both calling files and fails the run even when it catches the failure, instead of waiting on itself, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/builds/package.json": `{ "name": "builds", "type": "module", "exports": "./index.ts" }`,
        "node_modules/builds/index.ts": `import { Task } from "@sshkeda/task";
import type { Effect } from "effect";
const builds: unknown[] = [];
export const makeBuild = (run: Effect.Effect<void>) => {
  const made = Task.make({ name: "build", run });
  builds.push(made);
  return made;
};`,
        "first.ts": `import { Effect } from "effect";
import { makeBuild } from "builds";
export const build = makeBuild(Effect.gen(function* () {
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.build.pipe(Effect.catch((error) => Effect.log(\`caught \${error._tag}\`)));
}));`,
        "second.ts": `import { Effect } from "effect";
import { makeBuild } from "builds";
export const build = makeBuild(Effect.log("second ran"));`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { build } from "./first.ts";
export default Task.make({ name: "ci", run: Effect.asVoid(build) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("first.ts:3:22"),
        buildMadeMoreThanOnceAt("second.ts:3:22"),
      ]);
      expect(ran.standardError).not.toContain("TaskWaitsOnItself");
      expect(ran.standardError).not.toContain("second ran");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

const PRESET_PACKAGE_RE_EXPORTED_BY_TWO_FILES = {
  "node_modules/build-preset/package.json": `{ "name": "build-preset", "main": "index.cjs" }`,
  "node_modules/build-preset/index.cjs": `const { Task } = require("@sshkeda/task");
const { Effect, Schema } = require("effect");
exports.build = Task.make({ name: "build", output: Schema.String, run: Effect.log("preset ran").pipe(Effect.as("preset")) });`,
  "preset-a.ts": `export const build = require("build-preset").build;`,
  "preset-b.ts": `export const build = require("build-preset").build;`,
} as const;

export const commonJsPackageTaskReExportedByTwoFiles = makeTest(
  "a task that a CommonJS package makes once at module scope runs once when two project files re-export it and a body on another worker awaits it through the second file",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...PRESET_PACKAGE_RE_EXPORTED_BY_TWO_FILES,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const launcher = Task.make({ name: "launcher", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./preset-b.ts"));
  yield* Effect.log(\`received \${yield* build}\`);
}) });
export default Task.make({ name: "root", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./preset-a.ts"));
  yield* Effect.log(\`available \${build.name}\`);
  yield* launcher;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(linesBetweenTheRunLines(ran.standardError), ran.standardError).toEqual([
        "[root] available build",
        "[build] preset ran",
        "[launcher] received preset",
        "passed: 3 tasks, <seconds>",
      ]);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const commonJsPackageTaskAfterADroppedRequest = makeTest(
  "a task that a CommonJS package makes once at module scope runs for a body that awaits it through a second re-exporting file after a first body stopped waiting for it while its own re-exporting file loaded",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...PRESET_PACKAGE_RE_EXPORTED_BY_TWO_FILES,
        "preset-a.ts": `await Bun.sleep(1000);
export const build = require("build-preset").build;`,
        "main.ts": `import { Effect, Option } from "effect";
import { Task } from "@sshkeda/task";
const first = Task.make({ name: "first", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./preset-a.ts"));
  const outcome = yield* build.pipe(Effect.timeoutOption("100 millis"));
  yield* Effect.log(\`first \${Option.getOrElse(outcome, () => "cancelled")}\`);
}) });
const second = Task.make({ name: "second", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./preset-b.ts"));
  yield* Effect.log(\`second got \${yield* build}\`);
}) });
export default Task.make({ name: "root", run: Effect.gen(function* () {
  yield* first;
  yield* second;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(linesBetweenTheRunLines(ran.standardError), ran.standardError).toEqual([
        "[first] first cancelled",
        "[build] preset ran",
        "[second] second got preset",
        "passed: 4 tasks, <seconds>",
      ]);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

const ABANDONED_BUILD_AFTER_A_FAILED_FILE_CHECK = (
  slowFileAfterBothEnded: string,
  rootWaits: string,
) => ({
  "node_modules/builds/package.json":
    BUILDS_MADE_BY_ONE_PACKAGE_HELPER["node_modules/builds/package.json"],
  "node_modules/builds/index.ts": BUILDS_MADE_BY_ONE_PACKAGE_HELPER["node_modules/builds/index.ts"],
  "slow.ts": `import { existsSync, writeFileSync } from "node:fs";
import { makeBuild } from "builds";
if (Bun.isMainThread) {
  writeFileSync("asked", "");
  while (!existsSync("both-ended")) await Bun.sleep(10);
  ${slowFileAfterBothEnded}
}
export const build = makeBuild("abandoned");`,
  "throws.ts": `import { makeBuild } from "builds";
if (Bun.isMainThread) throw new Error("optional file unavailable");
export const build = makeBuild("optional");`,
  "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect, Option } from "effect";
import { Task } from "@sshkeda/task";
const fileAppears = (file: string) => Effect.gen(function* () {
  while (!existsSync(file)) yield* Effect.sleep("5 millis");
});
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./slow.ts"));
  const value = yield* Effect.raceFirst(build.pipe(Effect.asSome), fileAppears("right-done").pipe(Effect.as(Option.none())));
  yield* Effect.log(\`left \${Option.getOrElse(value, () => "cancelled")}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  yield* fileAppears("asked");
  const { build } = yield* Effect.promise(() => import("./throws.ts"));
  const value = yield* build.pipe(Effect.catchDefect((defect) => Effect.succeed(String(defect))));
  yield* Effect.log(\`right \${value}\`);
  writeFileSync("right-done", "");
}) });
export default Task.make({ name: "root", run: Effect.gen(function* () {
  yield* Task.allSettled([left, right]);
  yield* Effect.log("both requests ended");
  writeFileSync("both-ended", "");
  yield* Effect.sleep("${rootWaits}");
}) });`,
});

const ABANDONED_BUILD_IS_DROPPED_LINES = [
  "[right] right Error: optional file unavailable",
  "[left] left cancelled",
  "[root] both requests ended",
  "passed: 3 tasks, <seconds>",
] as const;

export const lateTaskDroppedAfterAFailedFileCheckAndACancel = makeTest(
  "a task whose file loads late runs no body when one body that awaits it stops waiting because its own file throws on the main thread and the other body then stops waiting, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject(
        ABANDONED_BUILD_AFTER_A_FAILED_FILE_CHECK("", "500 millis"),
      );
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(linesBetweenTheRunLines(ran.standardError), ran.standardError).toEqual([
        ...ABANDONED_BUILD_IS_DROPPED_LINES,
      ]);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const lateTaskDroppedAfterAFailedFileCheckAndACancelPassesTheSetupLimit = makeTest(
  "a task whose file loads late past the setup limit fails nothing when one body that awaits it stops waiting because its own file throws on the main thread and the other body then stops waiting, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject(
        ABANDONED_BUILD_AFTER_A_FAILED_FILE_CHECK("await Bun.sleep(3000);", "2500 millis"),
      );
      const ran = yield* runTaskProcess(project, "main.ts", {
        SSHKEDA_TASK_SETUP_LIMIT: "2 seconds",
      });
      expect(linesBetweenTheRunLines(ran.standardError), ran.standardError).toEqual([
        ...ABANDONED_BUILD_IS_DROPPED_LINES,
      ]);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const cachedPackageTaskThroughTwoWrappers = makeTest(
  "a task that a package hands out from one cache runs once for a body that awaits it through one re-exporting file and then a body that awaits it through the file the main thread found it in",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/fixed-build/package.json": `{ "name": "fixed-build", "type": "module", "exports": "./index.ts" }`,
        "node_modules/fixed-build/index.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
let cached: Task.Task<string> | undefined;
export const getBuild = () => {
  cached ??= Task.make({ name: "build", output: Schema.String, run: Effect.log("body ran").pipe(Effect.as("fixed")) });
  return cached;
};`,
        "wrap-a.ts": `import { getBuild } from "fixed-build";
export const build = getBuild();`,
        "wrap-b.ts": `import { getBuild } from "fixed-build";
export const build = getBuild();`,
        "warm.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { build } from "./wrap-b.ts";
export { build };
export const prepare = Task.make({ name: "prepare", run: Effect.log(\`available \${build.name}\`) });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const viaA = Task.make({ name: "viaA", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./wrap-a.ts"));
  yield* Effect.log(\`A got \${yield* build}\`);
}) });
export default Task.make({ name: "app", run: Effect.gen(function* () {
  const warm = yield* Effect.promise(() => import("./warm.ts"));
  yield* warm.prepare;
  yield* viaA;
  yield* Effect.log(\`B got \${yield* warm.build}\`);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(linesBetweenTheRunLines(ran.standardError), ran.standardError).toEqual([
        "[prepare] available build",
        "[build] body ran",
        "[viaA] A got fixed",
        "[app] B got fixed",
        "passed: 4 tasks, <seconds>",
      ]);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const commonJsPackageTaskWhileAnotherRequestIsCancelled = makeTest(
  "a task that a CommonJS package makes once runs for a body that awaits it through a second re-exporting file while the main thread still loads the first body's file, after the first body stops waiting for it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...PRESET_PACKAGE_RE_EXPORTED_BY_TWO_FILES,
        "preset-a.ts": `import { existsSync, writeFileSync } from "node:fs";
if (Bun.isMainThread) {
  writeFileSync("first-loading", "");
  while (!existsSync("first-stopped")) await Bun.sleep(10);
  await Bun.sleep(450);
}
export const build = require("build-preset").build;`,
        "preset-b.ts": `import { existsSync } from "node:fs";
if (Bun.isMainThread) {
  while (!existsSync("first-stopped")) await Bun.sleep(10);
  await Bun.sleep(40);
}
export const build = require("build-preset").build;`,
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect, Option } from "effect";
import { Task } from "@sshkeda/task";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./preset-a.ts"));
  const value = yield* build.pipe(Effect.timeoutOption("480 millis"));
  yield* Effect.log(\`left \${Option.getOrElse(value, () => "cancelled")}\`);
  writeFileSync("first-stopped", "");
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  while (!existsSync("first-loading")) yield* Effect.sleep("5 millis");
  const { build } = yield* Effect.promise(() => import("./preset-b.ts"));
  yield* Effect.log(\`right got \${yield* build}\`);
}) });
export default Task.allSettled([left, right]);`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(linesBetweenTheRunLines(ran.standardError), ran.standardError).toEqual([
        "[left] left cancelled",
        "[build] preset ran",
        "[right] right got preset",
        "passed: 4 tasks, <seconds>",
      ]);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const packageHelperTaskOfAFileLoadedTwice = makeTest(
  "a task that a package helper makes for a file a body loads with import() twice runs once and gives both awaits its result",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "app", run: Effect.gen(function* () {
  const once = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* once.build}\`);
  const again = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* again.build}\`);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(linesBetweenTheRunLines(ran.standardError), ran.standardError).toEqual([
        "[build] building first",
        "[app] got first",
        "[app] got first",
        "passed: 2 tasks, <seconds>",
      ]);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const packageHelperTaskMadeInABodyAfterALateFileRanIt = makeTest(
  "a task that a package helper keeping its own stack frame makes in a body is refused when a body on another worker already ran the task the helper made for a file loaded with import(), instead of getting that task's result, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { makeBuild } from "builds";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  const build = makeBuild("in body");
  yield* Effect.log(\`got \${yield* build}\`);
}) });
export default Task.make({ name: "app", run: Effect.gen(function* () {
  yield* left;
  yield* right;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const firstRan = ["[build] building first", "[left] got first"];
      expect(
        linesBetweenTheRunLines(ran.standardError).slice(0, firstRan.length),
        ran.standardError,
      ).toEqual(firstRan);
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.standardError).not.toContain("building in body");
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("first.ts:2:22"),
        buildMadeMoreThanOnceAt("main.ts:9:17"),
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const packageHelperTaskMadeOnlyOnWorkersJoinsALateLoad = makeTest(
  "a task that a package helper keeping its own stack frame makes for a file only off the main thread fails with TaskNotMadeWhileLoading for a body that awaits it while the main thread still loads another file that makes it through the same helper, instead of getting that file's result, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "wrap-a.ts": `import { existsSync, writeFileSync } from "node:fs";
import { makeBuild } from "builds";
if (Bun.isMainThread) {
  writeFileSync("a-loading", "");
  const givesUpAt = Date.now() + 5000;
  while (!existsSync("right-ended")) {
    if (Date.now() > givesUpAt) throw new Error("right never stopped waiting for build");
    await Bun.sleep(10);
  }
}
export const build = makeBuild("a");`,
        "wrap-b.ts": `import { makeBuild } from "builds";
export const build = Bun.isMainThread ? undefined : makeBuild("b");`,
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./wrap-a.ts"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  while (!existsSync("a-loading")) yield* Effect.sleep("5 millis");
  const { build } = yield* Effect.promise(() => import("./wrap-b.ts"));
  const value = yield* build.pipe(Effect.ensuring(Effect.sync(() => writeFileSync("right-ended", ""))));
  yield* Effect.log(\`got \${value}\`);
}) });
export default Task.allSettled([left, right]);`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const lines = linesBetweenTheRunLines(ran.standardError);
      expect(lines, ran.standardError).toContain(
        "error: [right] main.ts:8:20: TaskNotMadeWhileLoading: the task [build] was not made while the task files loaded, so no worker thread can run it",
      );
      expect(lines).toContain("[left] got a");
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const packageHelperTaskMadeInABodyWhileALateFileLoads = makeTest(
  "a task that a package helper keeping its own stack frame makes in a body is refused when a body on another worker is still waiting for the main thread to load a file that makes the task through the same helper, instead of either body getting the other's result",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "first.ts": `import { existsSync } from "node:fs";
import { makeBuild } from "builds";
if (Bun.isMainThread) {
  await Bun.write("first-loading", "");
  const givesUpAt = Date.now() + 5000;
  while (!existsSync("right-ended")) {
    if (Date.now() > givesUpAt) throw new Error("right never stopped waiting for build");
    await Bun.sleep(10);
  }
}
export const build = makeBuild("first");`,
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { makeBuild } from "builds";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  while (!existsSync("first-loading")) yield* Effect.sleep("5 millis");
  const build = makeBuild("in body");
  const value = yield* build.pipe(Effect.ensuring(Effect.sync(() => writeFileSync("right-ended", ""))));
  yield* Effect.log(\`got \${value}\`);
}) });
export default Task.allSettled([left, right]);`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("first.ts:11:22"),
        buildMadeMoreThanOnceAt("main.ts:11:17"),
      ]);
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.standardError).not.toContain("building in body");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const packageHelperTaskOfALateFileRequiredAgainInABody = makeTest(
  "a task that a package helper makes for a CommonJS file is refused for a body that loads the file with require() and awaits it after a body on another worker loaded the file with import() and ran the task, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUILDS_MADE_BY_ONE_PACKAGE_HELPER,
        "late.cjs": `const { makeBuild } = require("builds");
exports.build = makeBuild("first");`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./late.cjs"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  const { build } = require("./late.cjs");
  yield* Effect.log(\`got \${yield* build}\`);
}) });
export default Task.make({ name: "app", run: Effect.gen(function* () {
  yield* left;
  yield* right;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const firstRan = ["[build] building first", "[left] got first"];
      expect(
        linesBetweenTheRunLines(ran.standardError).slice(0, firstRan.length),
        ran.standardError,
      ).toEqual(firstRan);
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("late.cjs:2:17"),
        buildMadeMoreThanOnceAt("late.cjs:2:17"),
      ]);
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

const APP_RUNS_LEFT_THEN_RIGHT = `export default Task.make({ name: "app", run: Effect.gen(function* () {
  yield* left;
  yield* right;
}) });`;

export const secondTaskOfALateFileMadeInABody = makeTest(
  "a task that a late file's function keeping its own stack frame makes in a body is refused when a body on another worker already ran the task of that name that the file makes at module scope, instead of getting that task's result, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
export const check = Reflect.get(globalThis, "skipModuleCheck") === true ? undefined : Task.make({ name: "check", output: Schema.String, run: Effect.log("module check ran").pipe(Effect.as("module value")) });
const made: unknown[] = [];
export const makeOther = () => {
  const other = Task.make({ name: "check", output: Schema.String, run: Effect.log("helper check ran").pipe(Effect.as("helper value")) });
  made.push(other);
  return other;
};`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const late = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.log(\`got \${yield* late.check!}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  Reflect.set(globalThis, "skipModuleCheck", true);
  const late = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.log(\`got \${yield* late.makeOther()}\`);
}) });
${APP_RUNS_LEFT_THEN_RIGHT}`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const firstRan = ["[check] module check ran", "[left] got module value"];
      expect(
        linesBetweenTheRunLines(ran.standardError).slice(0, firstRan.length),
        ran.standardError,
      ).toEqual(firstRan);
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        "error: late.ts:3:93: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
        "error: late.ts:6:22: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
      ]);
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.standardError).not.toContain("helper check ran");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const packageHelperPickingBetweenTwoTasksFromOneCallSite = makeTest(
  "a task that a package helper picks from two Task.make() calls is refused in a body when a body on another worker already ran the other call's task through the same project function, instead of getting that task's result, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/kinds/package.json": `{ "name": "kinds", "type": "module", "exports": "./index.ts" }`,
        "node_modules/kinds/index.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const builds: unknown[] = [];
export const makeBuild = (kind: string) => {
  const made = kind === "first"
    ? Task.make({ name: "build", output: Schema.String, run: Effect.log("building first").pipe(Effect.as("first")) })
    : Task.make({ name: "build", output: Schema.String, run: Effect.log("building in body").pipe(Effect.as("in body")) });
  builds.push(made);
  return made;
};`,
        "first.ts": `import { makeBuild } from "kinds";
const made: unknown[] = [];
export const make = (kind: string) => {
  const build = makeBuild(kind);
  made.push(build);
  return build;
};
export const build = Reflect.get(globalThis, "skipFirstBuild") === true ? undefined : make("first");`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* first.build!}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  Reflect.set(globalThis, "skipFirstBuild", true);
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* first.make("in body")}\`);
}) });
${APP_RUNS_LEFT_THEN_RIGHT}`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const firstRan = ["[build] building first", "[left] got first"];
      expect(
        linesBetweenTheRunLines(ran.standardError).slice(0, firstRan.length),
        ran.standardError,
      ).toEqual(firstRan);
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("first.ts:4:17"),
        buildMadeMoreThanOnceAt("first.ts:4:17"),
      ]);
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.standardError).not.toContain("building in body");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const commonJsPackageTaskRequiredInABodyThroughAnotherFile = makeTest(
  "a task that a CommonJS package makes once is refused for a body that loads it through a second re-exporting file with require() and awaits it after a body on another worker loaded it through a first re-exporting file with import() and ran it, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...PRESET_PACKAGE_RE_EXPORTED_BY_TWO_FILES,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const { build } = yield* Effect.promise(() => import("./preset-a.ts"));
  yield* Effect.log(\`got \${yield* build}\`);
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  const { build } = require("./preset-b.ts");
  yield* Effect.log(\`got \${yield* build}\`);
}) });
${APP_RUNS_LEFT_THEN_RIGHT}`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const firstRan = ["[build] preset ran", "[left] got preset"];
      expect(
        linesBetweenTheRunLines(ran.standardError).slice(0, firstRan.length),
        ran.standardError,
      ).toEqual(firstRan);
      expect(errorLinesOfTheRun(ran), ran.standardError).toEqual([
        buildMadeMoreThanOnceAt("preset-a.ts:1:22"),
        buildMadeMoreThanOnceAt("preset-b.ts:1:22"),
      ]);
      expect(ran.standardError).not.toContain("[right] got");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const taskAwaitingItsNameFromAnotherFile = makeTest(
  "a task that awaits a task of its own name from another file is refused with TaskMadeInTwoFiles and fails the run even when it catches the failure, instead of waiting on itself",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.gen(function* () {
  const second = yield* Effect.promise(() => import("./second.ts"));
  yield* second.check.pipe(Effect.catch(() => Effect.log("caught")));
}) });`,
        "second.ts": SECOND_FILE_THAT_MARKS_A_MAIN_THREAD_LOAD,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { check } from "./first.ts";
export default Task.make({ name: "main", run: Effect.asVoid(check) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: second.ts:8:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
      ]);
      expect(yield* exists(`${project.directory}/second-loaded-on-main-thread`)).toBe(false);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

const requesterMakingCheckInBody = (file: string) => `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const requester = Task.make({ name: "${file}-requester", worker: "isolated", run: Effect.gen(function* () {
  const check = Task.make({ name: "check", run: Effect.log("${file} check ran") });
  yield* check;
}) });`;

export const bodiesOfTwoFilesOnTwoWorkers = makeTest(
  "tasks of one name that bodies on two isolated workers make in two known files are refused with one TaskMadeInTwoFiles line instead of one TaskMadeMoreThanOnce line per Task.make() call",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": requesterMakingCheckInBody("first"),
        "second.ts": requesterMakingCheckInBody("second"),
        "main.ts": `import { Task } from "@sshkeda/task";
import { requester as firstRequester } from "./first.ts";
import { requester as secondRequester } from "./second.ts";
export default Task.make({ name: "main", run: Task.allSettled([firstRequester, secondRequester]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect([
        [`error: first.ts:4:22: ${CHECK_MADE_IN_FIRST_AND_SECOND}`],
        [`error: second.ts:4:22: ${CHECK_MADE_IN_FIRST_AND_SECOND}`],
      ]).toContainEqual(errorLinesOfTheRun(ran));
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

const FACTORY_KEEPING_ITS_FRAME = `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const makeCheck = (label: string) => {
  const check = Task.make({ name: "check", run: Effect.log(label) });
  console.debug(check.name);
  return [check][0]!;
};`;

export const bodyTaskNamedLikeALateTaskTheMainThreadAttributedElsewhere = makeTest(
  "a task made in a body under the name of a late task that already ran is refused with TaskMadeInTwoFiles naming the file the late task was claimed from, not the file the main thread's own load of it named",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "node_modules/factory/claimed.ts": FACTORY_KEEPING_ITS_FRAME,
        "node_modules/factory/main-thread.ts": FACTORY_KEEPING_ITS_FRAME,
        "late.ts": `import { makeCheck as claimed } from "./node_modules/factory/claimed.ts";
import { makeCheck as mainThread } from "./node_modules/factory/main-thread.ts";
export const check = (Bun.isMainThread ? mainThread : claimed)("late check ran");`,
        "main.ts": `import { writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const late = yield* Effect.promise(() => import("./late.ts"));
  yield* late.check;
  writeFileSync("late-check-ran", "");
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  yield* awaitFile("late-check-ran");
  const check = Task.make({ name: "check", run: Effect.log("body check ran") });
  yield* check;
}) });
export default Task.make({ name: "main", run: Task.allSettled([left, right]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        "error: main.ts:33:22: TaskMadeInTwoFiles: Task found the task [check] made in main.ts and in node_modules/factory/claimed.ts; give each task name one file",
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const isolatedBodyTaskNamedLikeAHeldLateTask = makeTest(
  "a task made in a body with worker isolated under the name of a late task of another file that the main thread is still loading is refused with TaskMadeInTwoFiles alone, not with TaskIsolatedInBody",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": LATE_FILE_HELD_ON_THE_MAIN_THREAD,
        "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${AWAIT_SIGNALS_SOURCE}
const left = Task.make({ name: "left", worker: "isolated", run: Effect.gen(function* () {
  const late = yield* Effect.promise(() => import("./late.ts"));
  yield* late.check.pipe(Effect.catch(() => Effect.void));
}) });
const right = Task.make({ name: "right", worker: "isolated", run: Effect.gen(function* () {
  yield* awaitFile("late-held-on-main-thread");
  const check = Task.make({ name: "check", worker: "isolated", output: Schema.String, run: Effect.succeed("in-body value") });
  yield* check.pipe(Effect.catch(() => Effect.void));
}) });
export default Task.make({ name: "main", run: Task.allSettled([left, right]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        `error: main.ts:31:22: ${CHECK_MADE_IN_LATE_AND_MAIN}`,
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const bodyTaskNamedLikeATaskFoundAtStartup = makeTest(
  "a task made in a body under the name of a task of another file found at startup is refused with one TaskMadeInTwoFiles line, or with one TaskMadeMoreThanOnce line per call when the body's worker also made the startup task",
  Effect.scoped(
    Effect.gen(function* () {
      for (const [startupCheck, refusalLines] of [
        [
          'Task.make({ name: "check", run: Effect.log("first ran") })',
          [
            "error: first.ts:3:27: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
            "error: main.ts:5:22: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
          ],
        ],
        [
          'Bun.isMainThread ? Task.make({ name: "check", run: Effect.log("first ran") }) : undefined',
          [
            "error: main.ts:5:22: TaskMadeInTwoFiles: Task found the task [check] made in first.ts and in main.ts; give each task name one file",
          ],
        ],
      ] as const) {
        const project = yield* makeProject({
          "first.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = ${startupCheck};`,
          "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { check as startupCheck } from "./first.ts";
const requester = Task.make({ name: "requester", worker: "isolated", run: Effect.gen(function* () {
  const check = Task.make({ name: "check", run: Effect.log("body check ran") });
  yield* check;
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.log(startupCheck === undefined ? "no startup check" : "startup check made");
  yield* requester;
}) });`,
        });
        const ran = yield* runTaskProcess(project, "main.ts");
        expect(errorLinesOfTheRun(ran)).toEqual([...refusalLines]);
        expect(ran.exitCode).toBe(1);
      }
    }),
  ),
);

export const bodyTaskMadeTwiceNamedLikeATaskFoundAtStartup = makeTest(
  "a task made twice in one body under the name of a task of another file found at startup is refused with one TaskMadeMoreThanOnce line per Task.make() call in the body",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "first.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("first ran") });`,
        "second.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const requester = Task.make({ name: "requester", worker: "isolated", run: Effect.gen(function* () {
  const check = Task.make({ name: "check", run: Effect.log("body check ran") });
  const again = Task.make({ name: "check", run: Effect.log("body check ran again") });
  yield* check;
  yield* Effect.log(again === check ? "same" : "different");
}) });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { check as startupCheck } from "./first.ts";
import { requester } from "./second.ts";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.log(startupCheck === undefined ? "no startup check" : "startup check made");
  yield* requester;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(errorLinesOfTheRun(ran)).toEqual([
        "error: first.ts:3:27: TaskMadeMoreThanOnce: makes the task [check], which 3 Task.make() calls make",
        "error: second.ts:4:22: TaskMadeMoreThanOnce: makes the task [check], which 3 Task.make() calls make",
        "error: second.ts:5:22: TaskMadeMoreThanOnce: makes the task [check], which 3 Task.make() calls make",
      ]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const definitionNotGiven = makeTest(
  "Task.make() given a string where its definition belongs is refused with TaskDefinitionNotGiven at that call, naming what it was given, whether that task is the default export or one it uses",
  Effect.scoped(
    Effect.gen(function* () {
      for (const [defaultExport, refusalLine] of [
        [
          'Task.make("check")',
          /^error: main\.ts:2:\d+: TaskDefinitionNotGiven: calls Task\.make\(\) with "check", which is not a task definition$/u,
        ],
        [
          'Task.make({ name: "main", run: Task.make("check") })',
          /^error: main\.ts:2:\d+: TaskDefinitionNotGiven: calls Task\.make\(\) with "check", which is not a task definition$/u,
        ],
      ] as const) {
        const project = yield* makeProject({
          "main.ts": `import { Task } from "@sshkeda/task";
export default ${defaultExport};`,
        });
        const ran = yield* runTaskProcess(project, "main.ts");
        expect(ran.exitCode, ran.standardError).toBe(1);
        expect(ran.standardError.split("\n").filter((line) => refusalLine.test(line))).toHaveLength(
          1,
        );
        expect(ran.standardError).not.toContain("InternalInvariantBroken");
      }
    }),
  ),
);

export const defaultTaskNameNotString = makeTest(
  "a default export whose task name is not a string is refused with TaskNameNotString at its Task.make() call, and no task starts",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: 42, run: Effect.log("body ran") });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardError).toBe(
        "error: main.ts:3:21: TaskNameNotString: calls Task.make() with the name 42, which is not a string",
      );
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const misspelledSharedOptions = makeTest(
  "misspelled options in shared objects are refused instead of dropped",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const shared = { timeout: "1 minute", cleanup: "5 seconds", cach: true } as const;
const misspelledTwice = { timout: "1 minute", cleenup: "5 seconds" } as const;
export const built = Task.make({ name: "built", run: Effect.log("built ran"), ...misspelledTwice });
export default Task.make({ name: "main", run: Effect.log("body ran"), ...shared });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:6:21: TaskOptionsUnknown: task [main] has the option cach outside the task options (timeout, cleanup, worker)",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:5:27: TaskOptionsUnknown: task [built] has the options timout, cleenup outside the task options (timeout, cleanup, worker)",
      );
      expect(ran.standardError).not.toContain("body ran");
    }),
  ),
);

export const secondTaskPackageCopy = makeTest(
  "a task made with a second copy of the task package than the one that starts the run is refused",
  Effect.scoped(
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const secondCopy = yield* makeScratchDirectory;
      yield* copyTheTaskPackageInto(secondCopy);
      const project = yield* makeProject({
        "library/tasks.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const other = Task.make({ name: "other", run: Effect.log("other ran") });`,
        "main.ts": `import { Task } from "@sshkeda/task";
import { other } from "./library/tasks.ts";
export default Task.make({ name: "main", run: other });`,
      });
      yield* fileSystem.makeDirectory(`${project.directory}/library/node_modules/@sshkeda`, {
        recursive: true,
      });
      yield* fileSystem.symlink(
        secondCopy,
        `${project.directory}/library/node_modules/@sshkeda/task`,
      );
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: [main] main.ts:3:21: TaskMadeByAnotherCopy: the task [other] was made by another copy of @sshkeda/task, so this copy can't run it",
      );
      expect(ran.standardError).not.toContain("other ran");
    }),
  ),
);

export const piped = makeTest(
  "piping a task makes an ordinary Effect that awaits the task, while the task keeps its options",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const main = Task.make({ name: "main", run: Effect.log("main ran"), timeout: "1 minute", cleanup: "1 second" });
const afterMain = main.pipe(Effect.andThen(Effect.log("after main")));
export default Task.make({ name: "root", run: afterMain });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardError).toContain("[main] main ran");
      expect(ran.standardError).toContain("[root] after main");
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const grouped = makeTest(
  "an exported Effect that is not a task runs as part of the task that uses it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const a = Task.make({ name: "a", run: Effect.log("a ran") });
export const tests = Effect.all([a], { discard: true });
export default Task.make({ name: "main", run: tests });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardError).toContain("[a] a ran");
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const invalidRootDurations = makeTest(
  "invalid root task durations are collected as definition violations instead of throwing during import",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.log("body ran"), timeout: "5 secnds", cleanup: "soon" });
console.error("definitions loaded");`,
      });
      const failedRun = yield* runTaskProcess(project, "main.ts");
      expect(failedRun.exitCode).toBe(1);
      expect(failedRun.standardError).toContain("definitions loaded");
      expect(failedRun.standardError).toContain(
        `error: [main] TaskTimeoutInvalid: has the timeout '5 secnds', which is not a duration above 0`,
      );
      expect(failedRun.standardError).toContain(
        `error: [main] TaskCleanupInvalid: has the cleanup 'soon', which is not a duration of 0 or more`,
      );
      expect(findMisprintedErrorLines(failedRun.standardError)).toEqual([]);
      expect(failedRun.standardError).toMatch(/^failed: 0 of 0 tasks, [\d.]+s$/mu);
      expect(failedRun.standardError).not.toContain("body ran");
    }),
  ),
);

export const invalidInheritedWorker = makeTest(
  "a definition that inherits an invalid worker from a getter on its class is refused, as if it set it itself",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
class MainDefinition {
  name = "main";
  run = Effect.log("body ran");
  get worker() {
    return "yes";
  }
}
export default Task.make(new MainDefinition());`,
      });
      const failedRun = yield* runTaskProcess(project, "main.ts");
      expect(failedRun.exitCode).toBe(1);
      expect(
        failedRun.standardError.split("\n").filter((line) => line.startsWith("error: ")),
      ).toEqual([
        `error: [main] TaskWorkerInvalid: sets worker to 'yes', which must be "isolated" or "parent"`,
      ]);
      expect(failedRun.standardError).not.toContain("body ran");
    }),
  ),
);

export const inheritedDurationsIgnored = makeTest(
  "a definition whose class has a cleanup method and inherits a timeout value runs with the default limits, as those are not its own options",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
class MainDefinition {
  name = "main";
  run = Effect.sleep("200 millis").pipe(Effect.andThen(Effect.log("body ran")));
  cleanup() {
    return "removed the build folder";
  }
}
Object.assign(MainDefinition.prototype, { timeout: 1 });
export default Task.make(new MainDefinition());`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError.split("\n").filter((line) => line.startsWith("error: "))).toEqual(
        [],
      );
      expect(ran.standardError.split("\n")).toContain("[main] body ran");
    }),
  ),
);

export const invalidImportedDuration = makeTest(
  "an imported task with an invalid duration is refused before the root task starts",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "dependency.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const dependency = Task.make({ name: "dependency", run: Effect.void, timeout: "invalid", cleanup: "1 second" });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { dependency } from "./dependency.ts";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.log("body ran");
  yield* dependency;
}) });`,
      });
      const failedRun = yield* runTaskProcess(project, "main.ts");
      expect(failedRun.exitCode).toBe(1);
      expect(failedRun.standardError).toContain(
        `error: [dependency] TaskTimeoutInvalid: has the timeout 'invalid', which is not a duration above 0`,
      );
      expect(failedRun.standardError).toMatch(/^failed: 0 of 0 tasks, [\d.]+s$/mu);
      expect(failedRun.standardError).not.toContain("body ran");
    }),
  ),
);

export const durationsOutOfRange = makeTest(
  "a zero or negative timeout and a negative cleanup are refused as definition violations before any task starts",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const zero = Task.make({ name: "zero", run: Effect.log("zero ran"), timeout: 0, cleanup: 0 });
export const negative = Task.make({ name: "negative", run: Effect.log("negative ran"), timeout: "-1 seconds", cleanup: -5 });
export default Task.make({ name: "main", run: Task.all([zero, negative]) });`,
      });
      const failedRun = yield* runTaskProcess(project, "main.ts");
      expect(failedRun.exitCode).toBe(1);
      for (const line of [
        "error: [zero] TaskTimeoutInvalid: has the timeout 0, which is not a duration above 0",
        "error: [negative] TaskTimeoutInvalid: has the timeout '-1 seconds', which is not a duration above 0",
        "error: [negative] TaskCleanupInvalid: has the cleanup -5, which is not a duration of 0 or more",
      ]) {
        expect(failedRun.standardError).toContain(line);
      }
      expect(failedRun.standardError).not.toContain("zero: TaskCleanupInvalid");
      expect(findMisprintedErrorLines(failedRun.standardError)).toEqual([]);
      expect(failedRun.standardError).toMatch(/^failed: 0 of 0 tasks, [\d.]+s$/mu);
      expect(failedRun.standardError).not.toContain(" ran\n");
    }),
  ),
);

export const supportedDurationForms = makeTest(
  "discovery accepts all supported duration forms, cleanup zero and an infinite cleanup without changing task identity",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Duration, Effect } from "effect";
import { Task } from "@sshkeda/task";
export const milliseconds = Task.make({ name: "milliseconds", run: Effect.void, timeout: 60000, cleanup: 0 });
export const nanoseconds = Task.make({ name: "nanoseconds", run: Effect.void, timeout: 60000000000n, cleanup: "0 millis" });
export const tuple = Task.make({ name: "tuple", run: Effect.void, timeout: [60, 0], cleanup: [0, 0] });
export const object = Task.make({ name: "object", run: Effect.void, timeout: { minutes: 1 }, cleanup: { seconds: 0 } });
export const parsed = Task.make({ name: "parsed", run: Effect.void, timeout: Duration.minutes(1), cleanup: Duration.zero });
export const infinite = Task.make({ name: "infinite", run: Task.exec("true", []), timeout: Duration.infinity, cleanup: Duration.infinity });
export default Task.make({ name: "main", run: Task.all([milliseconds, nanoseconds, tuple, object, parsed, infinite]), timeout: "1 minute", cleanup: "5 seconds" });`,
      });
      const successfulRun = yield* runTaskProcess(project, "main.ts");
      expect(successfulRun.exitCode).toBe(0);
      expect(successfulRun.standardError).toMatch(/^passed: 7 tasks, [\d.]+s$/mu);
      expect(successfulRun.standardError).not.toMatch(/ error \w+: /u);
    }),
  ),
);
