import { expect } from "bun:test";

import { Effect } from "effect";

import { read } from "../shared/access-files.ts";
import { countOccurrences } from "../shared/count-occurrences.ts";
import { EXIT_CODE_AFTER_SIGINT } from "../shared/exit-codes-after-stop-signals.ts";
import { findMisprintedErrorLines } from "../shared/find-misprinted-error-lines.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { readAttribute, readProjectRunsDirectory, readTraces } from "../shared/read-trace-files.ts";
import { runTaskProcess, startTaskProcess } from "../shared/run-task-processes.ts";

const projectWithMain = (main: string) =>
  makeProject({
    "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${main}`,
  });

export const nested = makeTest(
  "a task made in a body awaits tasks made while loading and tasks made in other bodies, and each runs once",
  Effect.scoped(
    Effect.gen(function* () {
      const project =
        yield* projectWithMain(`export const lint = Task.make({ name: "lint", run: Effect.log("lint ran") });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const inner = Task.make({ name: "inner", output: Schema.Finite, run: Effect.gen(function* () { yield* lint; yield* Effect.log("inner ran"); return 2; }) });
  const outer = Task.make({ name: "outer", output: Schema.Finite, run: Effect.gen(function* () { yield* lint; return (yield* inner) + 1; }) });
  const [outerResult, innerResult] = yield* Effect.all([outer, inner], { concurrency: "unbounded" });
  yield* Effect.log(\`main got \${outerResult} and \${innerResult}\`);
}) });`);
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.standardError).toContain("[main] main got 3 and 2");
      expect(countOccurrences(ran.standardError, "[lint] lint ran")).toBe(1);
      expect(countOccurrences(ran.standardError, "[inner] inner ran")).toBe(1);
      expect(ran.standardError).toMatch(/^passed: 4 tasks, [\d.]+s$/mu);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const oneWorker = makeTest(
  "tasks made in a body share the worker that made them, so they run with one worker",
  Effect.scoped(
    Effect.gen(function* () {
      const project =
        yield* projectWithMain(`const other = Task.make({ name: "other", run: Effect.log("other ran") });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const made = ["first", "second", "third"].map((name) => Task.make({ name, run: Effect.sleep("100 millis").pipe(Effect.andThen(Effect.log(\`\${name} ran\`))) }));
  yield* Task.all([other, ...made]);
}) });`);
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      for (const name of ["other", "first", "second", "third"]) {
        expect(ran.standardError).toContain(`[${name}] ${name} ran`);
      }
      expect(ran.standardError).toMatch(/^passed: 5 tasks, [\d.]+s$/mu);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

export const madeTwiceInBodies = makeTest(
  "two bodies that make tasks with one name are refused at each Task.make() call, on one worker or two",
  Effect.scoped(
    Effect.gen(function* () {
      for (const workerCount of ["1", "2"]) {
        const project =
          yield* projectWithMain(`const first = Task.make({ name: "first", run: Effect.gen(function* () { yield* Task.make({ name: "made", run: Effect.log("made by first") }); }) });
const second = Task.make({ name: "second", run: Effect.gen(function* () { yield* Effect.sleep("300 millis"); yield* Task.make({ name: "made", run: Effect.log("made by second") }); }) });
export default Task.make({ name: "main", run: Task.all([first, second]) });`);
        const ran = yield* runTaskProcess(project, "main.ts", {
          SSHKEDA_TASK_WORKERS: workerCount,
        });
        expect(ran.exitCode).toBe(1);
        expect(ran.standardError.split("\n")).toContain(
          "error: main.ts:3:85: TaskMadeMoreThanOnce: makes the task [made], which 2 Task.make() calls make",
        );
        expect(ran.standardError.split("\n")).toContain(
          "error: main.ts:4:122: TaskMadeMoreThanOnce: makes the task [made], which 2 Task.make() calls make",
        );
        expect(ran.standardError).not.toContain("made by second");
        expect(findMisprintedErrorLines(ran.standardError)).toEqual([]);
      }
    }),
  ),
);

export const madeAgainInBody = makeTest(
  "a task made in a body with the name of a task made while loading is refused at both Task.make() calls",
  Effect.scoped(
    Effect.gen(function* () {
      const project =
        yield* projectWithMain(`export const lint = Task.make({ name: "lint", run: Effect.log("loaded lint ran") });
export default Task.make({ name: "main", run: Effect.gen(function* () { yield* Task.make({ name: "lint", run: Effect.log("body lint ran") }); }) });`);
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:3:26: TaskMadeMoreThanOnce: makes the task [lint], which 2 Task.make() calls make",
      );
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:4:85: TaskMadeMoreThanOnce: makes the task [lint], which 2 Task.make() calls make",
      );
      expect(ran.standardError).not.toContain("lint ran");
    }),
  ),
);

export const brokenInBody = makeTest(
  "a task made in a body with invalid options is refused when that body awaits it",
  Effect.scoped(
    Effect.gen(function* () {
      const project =
        yield* projectWithMain(`export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Task.make({ name: "made", run: Effect.log("made ran"), timeout: -1 });
}) });`);
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: [made] TaskTimeoutInvalid: has the timeout -1, which is not a duration above 0",
      );
      expect(ran.standardError).not.toContain("made ran");
    }),
  ),
);

export const timedOutInBody = makeTest(
  "a task made in a body keeps its timeout",
  Effect.scoped(
    Effect.gen(function* () {
      const project =
        yield* projectWithMain(`export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Task.make({ name: "made", run: Effect.never, timeout: "1 second" });
}) });`);
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: [made] main.ts:4:15: TaskTimedOut: timed out after 1s",
      );
      expect(ran.standardError).not.toContain("AwaitedTaskFailed");
    }),
  ),
);

export const stoppedInBody = makeTest(
  "Ctrl-C stops a task made in a body and runs its finalizers",
  Effect.scoped(
    Effect.gen(function* () {
      const project =
        yield* projectWithMain(`export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Task.make({ name: "made", run: Effect.gen(function* () {
    yield* Effect.addFinalizer(() => Effect.log("made cleaned up"));
    yield* Effect.log("made sleeping");
    yield* Effect.never;
  }) });
}) });`);
      const command = yield* startTaskProcess(project, "main.ts");
      yield* command.waitForLine("[made] made sleeping");
      yield* command.sendSignal("INT");
      const exited = yield* command.waitForExit;
      expect(exited.exitCode).toBe(EXIT_CODE_AFTER_SIGINT);
      expect(exited.standardError).toContain("[made] made cleaned up");
      expect(exited.standardError).toMatch(
        /\nstopped: \[main\] \[made\] \(2 of 2 tasks\), [\d.]+s\nrun: .+\/$/u,
      );
    }),
  ),
);

export const madeOutsideTheBodyFiber = makeTest(
  "a task made in a promise callback inside a body is still refused, since no task body was running when it was made",
  Effect.scoped(
    Effect.gen(function* () {
      const project =
        yield* projectWithMain(`export default Task.make({ name: "main", run: Effect.gen(function* () {
  const made = yield* Effect.promise(async () => {
    await Promise.resolve();
    return Task.make({ name: "made", run: Effect.log("made ran") });
  });
  yield* made;
}) });`);
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: [main] main.ts:3:21: TaskNotMadeWhileLoading: the task [made] was not made while the task files loaded, so no worker thread can run it",
      );
      expect(ran.standardError).not.toContain("made ran");
    }),
  ),
);

export const importedByTwoBodies = makeTest(
  "a task in a file that bodies on two workers load with import() runs once rather than counting as made in a body",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const late = Task.make({ name: "late", run: Effect.sleep("300 millis").pipe(Effect.andThen(Effect.log("late ran"))) });`,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const awaitLate = Effect.gen(function* () {
  const { late } = yield* Effect.promise(() => import("./late.ts"));
  yield* late;
});
const first = Task.make({ name: "first", run: awaitLate });
const second = Task.make({ name: "second", run: Effect.sleep("100 millis").pipe(Effect.andThen(awaitLate)) });
export default Task.make({ name: "main", run: Task.all([first, second]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "2" });
      expect(countOccurrences(ran.standardError, "[late] late ran")).toBe(1);
      expect(ran.standardError).toMatch(/^passed: 4 tasks, [\d.]+s$/mu);
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

const LATE_FILE_HELD_ON_THE_MAIN_THREAD = `import { existsSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  while (!existsSync("release")) await Bun.sleep(10);
}
export const child = Task.make({ name: "child", run: Effect.log("child ran") });`;

const LATE_FILE_HANGING_ON_THE_MAIN_THREAD = `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  await new Promise(() => {});
}
export const child = Task.make({ name: "child", run: Effect.log("child ran") });`;

export const lateRequestCancelled = makeTest(
  "a body that stops waiting for a task whose file is still loading on the main thread leaves that task unstarted and uncounted",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": LATE_FILE_HANGING_ON_THE_MAIN_THREAD,
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  const answer = yield* child.pipe(Effect.timeoutOption("200 millis"));
  yield* Effect.log(\`stopped waiting with \${answer._tag}\`);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[main] stopped waiting with None\n");
      expect(ran.standardError).not.toContain("[child]");
      expect(ran.standardError).toMatch(/^passed: 1 task, [\d.]+s$/mu);
    }),
  ),
);

export const lateRequestDetachedFromItsBody = makeTest(
  "a task whose file is still loading on the main thread is left unstarted and uncounted when a detached request for it stops waiting after the body that made the request has ended",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": LATE_FILE_HELD_ON_THE_MAIN_THREAD,
        "main.ts": `import { writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const starter = Task.make({ name: "starter", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.forkDetach(child.pipe(Effect.timeoutOption("400 millis")));
  yield* Effect.sleep("200 millis");
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* starter;
  yield* Effect.sleep("600 millis");
  writeFileSync("release", "");
  yield* Effect.sleep("300 millis");
  yield* Effect.log("released");
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[main] released\n");
      expect(ran.standardError).not.toContain("[child]");
      expect(ran.standardError).toMatch(/^passed: 2 tasks, [\d.]+s$/mu);
    }),
  ),
);

const NANOSECONDS_PER_MILLISECOND = 1_000_000n;

export const lateRequestCancelledByOneOfTwo = makeTest(
  "a task whose file is still loading on the main thread keeps the run that another body started for the body that joined it, when that other body stops waiting",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": LATE_FILE_HELD_ON_THE_MAIN_THREAD,
        "main.ts": `import { writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const quitter = Task.make({ name: "quitter", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  const answer = yield* child.pipe(Effect.timeoutOption("600 millis"));
  yield* Effect.log(\`quitter stopped waiting with \${answer._tag}\`);
  writeFileSync("release", "");
}) });
const keeper = Task.make({ name: "keeper", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.sleep("150 millis");
  writeFileSync("keeper-requested", String(Date.now()));
  yield* child;
  yield* Effect.log("keeper got the child");
}) });
export default Task.make({ name: "main", run: Task.all([quitter, keeper]) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[quitter] quitter stopped waiting with None\n");
      expect(countOccurrences(ran.standardError, "[child] child ran\n")).toBe(1);
      expect(ran.standardError).toContain("[keeper] keeper got the child\n");
      expect(ran.standardError).toMatch(/^passed: 4 tasks, [\d.]+s$/mu);
      const keeperRequestedAtMilliseconds = Number(
        yield* read(`${project.directory}/keeper-requested`),
      );
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      const childSpan = trace?.findTaskSpan("task", "child");
      expect(readAttribute(childSpan?.attributes ?? [], "sshkeda_task.state")).toBe("passed");
      expect(
        BigInt(childSpan?.startTimeUnixNano ?? "0") / NANOSECONDS_PER_MILLISECOND,
        ran.standardError,
      ).toBeLessThan(BigInt(keeperRequestedAtMilliseconds));
    }),
  ),
);

const outputFileNamesOf = (
  project: Parameters<typeof readProjectRunsDirectory>[0],
  ran: Effect.Success<ReturnType<typeof runTaskProcess>>,
) =>
  readProjectRunsDirectory(project, ran).pipe(
    Effect.map((runs) =>
      runs.files
        .map((file) => file.path.split("/").at(-1) ?? "")
        .filter((name) => name.endsWith(".output")),
    ),
  );

const expectOnlyTheRequesterFailed = (
  project: Parameters<typeof readProjectRunsDirectory>[0],
  headline: RegExp,
) =>
  Effect.gen(function* () {
    const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
    expect(ran.exitCode, ran.standardError).toBe(1);
    expect(ran.standardError.match(new RegExp(headline.source, "gmu"))).toHaveLength(1);
    expect(ran.standardError).toMatch(/^error: \[main\] its output is in .+\/1\.output$/mu);
    expect(ran.standardError).toMatch(/^recap: \[main\] 1\.output \| /mu);
    expect(ran.standardError).toMatch(/^failed: \[main\] \(1 of 1 task\), [\d.]+s$/mu);
    expect(ran.standardError).not.toMatch(/^[a-z]+: \[child\]|^\[child\] /mu);
    expect(yield* outputFileNamesOf(project, ran)).toEqual(["1.output"]);
    return ran;
  });

const expectTheCatchToPass = (
  project: Parameters<typeof readProjectRunsDirectory>[0],
  caught: string,
) =>
  Effect.gen(function* () {
    const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
    expect(ran.exitCode, ran.standardError).toBe(0);
    expect(ran.standardError).toContain(`[main] ${caught}\n[main] continued\n`);
    expect(ran.standardError).not.toContain("[child]");
    expect(ran.standardError).toMatch(/^passed: 1 task, [\d.]+s$/mu);
    expect(yield* outputFileNamesOf(project, ran)).toEqual(["1.output"]);
  });

const mainAwaitingTheLateChild = (awaitChild: string) => `import { Cause, Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  yield* ${awaitChild};
  yield* Effect.log("continued");
}) });`;

const LATE_FILE_MISSING_THE_TASK_ON_THE_MAIN_THREAD = `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const child = isMainThread ? undefined : Task.make({ name: "child", run: Effect.log("child ran") });`;

const LATE_FILE_THROWING_ON_THE_MAIN_THREAD = `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) throw new Error("late import boom");
export const child = Task.make({ name: "child", run: Effect.log("child ran") });`;

export const lateTaskMissingOnTheMainThread = makeTest(
  "a task whose file a body loads with import() but that the main thread's import of that file does not make fails only the body that awaits it, which can catch it",
  Effect.scoped(
    Effect.gen(function* () {
      yield* expectTheCatchToPass(
        yield* makeProject({
          "late.ts": LATE_FILE_MISSING_THE_TASK_ON_THE_MAIN_THREAD,
          "main.ts": mainAwaitingTheLateChild(
            `child.pipe(Effect.catchTag("TaskNotMadeWhileLoading", (error) => Effect.log(\`caught \${error._tag}\`)))`,
          ),
        }),
        "caught TaskNotMadeWhileLoading",
      );
      yield* expectOnlyTheRequesterFailed(
        yield* makeProject({
          "late.ts": LATE_FILE_MISSING_THE_TASK_ON_THE_MAIN_THREAD,
          "main.ts": mainAwaitingTheLateChild("child"),
        }),
        /^error: \[main\] main\.ts:\d+:\d+: TaskNotMadeWhileLoading: the task \[child\] was not made while the task files loaded, so no worker thread can run it$/mu,
      );
    }),
  ),
);

export const lateImportThrowsOnTheMainThread = makeTest(
  "a task whose file a body loads with import() but that throws when the main thread imports it fails only the body that awaits it, which can catch it, and the error names where the import threw",
  Effect.scoped(
    Effect.gen(function* () {
      yield* expectTheCatchToPass(
        yield* makeProject({
          "late.ts": LATE_FILE_THROWING_ON_THE_MAIN_THREAD,
          "main.ts": mainAwaitingTheLateChild(
            `child.pipe(Effect.catchCause((cause) => Effect.log(\`caught \${String(Cause.squash(cause))}\`)))`,
          ),
        }),
        "caught Error: late import boom",
      );
      const ran = yield* expectOnlyTheRequesterFailed(
        yield* makeProject({
          "late.ts": LATE_FILE_THROWING_ON_THE_MAIN_THREAD,
          "main.ts": mainAwaitingTheLateChild("child"),
        }),
        /^error: \[main\] late\.ts:4:29: Error: late import boom$/mu,
      );
      expect(ran.standardError).toMatch(
        /^recap: \[main\] 1\.output \| late\.ts:4:29: Error: late import boom$/mu,
      );
    }),
  ),
);

const LATE_FILE_THROWING_WITHOUT_A_READABLE_STACK_ON_THE_MAIN_THREAD = `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
class DomainError extends Error { override name = "DomainError"; }
if (isMainThread) {
  const error = new DomainError("late import boom");
  Object.defineProperty(error, "stack", { get() { throw new Error("stack unreadable"); } });
  throw error;
}
export const child = Task.make({ name: "child", run: Effect.log("child ran") });`;

export const lateImportThrowsWithoutAReadableStack = makeTest(
  "a task whose file throws an error with an unreadable stack when the main thread imports it still gives the awaiting body that error's name and message",
  Effect.scoped(
    Effect.gen(function* () {
      yield* expectTheCatchToPass(
        yield* makeProject({
          "late.ts": LATE_FILE_THROWING_WITHOUT_A_READABLE_STACK_ON_THE_MAIN_THREAD,
          "main.ts": mainAwaitingTheLateChild(
            `child.pipe(Effect.catchCause((cause) => { const error = Cause.squash(cause); return error instanceof Error && error.name === "DomainError" ? Effect.log(\`caught \${error.name}: \${error.message}\`) : Effect.failCause(cause); }))`,
          ),
        }),
        "caught DomainError: late import boom",
      );
    }),
  ),
);

const LATE_FILE_BREAKING_THE_CHECK_ON_THE_MAIN_THREAD = `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const child = Task.make({ name: "child", run: Effect.log("child ran") });
if (isMainThread) Object.defineProperty(child, "options", { get() { throw new Error("check boom"); } });`;

export const lateTaskCheckThrowsOnTheMainThread = makeTest(
  "a task whose file a body loads with import() and whose definition throws while the main thread checks it after the import fails the run and is named, even when the body catches the error",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "late.ts": LATE_FILE_BREAKING_THE_CHECK_ON_THE_MAIN_THREAD,
        "main.ts": mainAwaitingTheLateChild(
          `child.pipe(Effect.catchCause((cause) => Effect.log(\`caught \${String(Cause.squash(cause))}\`)))`,
        ),
      });
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(ran.standardError).toContain("[main] caught Error: check boom\n[main] continued\n");
      expect(ran.standardError).toMatch(/^error: \[child\] late\.ts:5:\d+: Error: check boom$/mu);
      expect(ran.standardError).toMatch(
        /^recap: \[child\] 2\.output \| late\.ts:5:\d+: Error: check boom$/mu,
      );
      expect(ran.standardError).toMatch(/^failed: \[child\] \(1 of 2 tasks\), [\d.]+s$/mu);
      expect(yield* outputFileNamesOf(project, ran)).toEqual(["1.output", "2.output"]);
    }),
  ),
);

const SECOND_FILE_MAKING_THE_CHILD = `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const child = Task.make({ name: "child", run: Effect.log("second child ran") });`;

export const droppedLateTaskKeepsItsFile = makeTest(
  "a task whose late load from one file was stopped, missing or threw is still refused as made in two files when a body then awaits it from another file, even with a catch handler",
  Effect.scoped(
    Effect.forEach(
      [
        [
          "stopped",
          LATE_FILE_HANGING_ON_THE_MAIN_THREAD,
          `const answer = yield* child.pipe(Effect.timeoutOption("200 millis"));
  yield* Effect.log(\`first stopped waiting with \${answer._tag}\`);`,
        ],
        [
          "missing",
          LATE_FILE_MISSING_THE_TASK_ON_THE_MAIN_THREAD,
          `yield* child.pipe(Effect.catchCause(() => Effect.log("first caught")));`,
        ],
        [
          "threw",
          LATE_FILE_THROWING_ON_THE_MAIN_THREAD,
          `yield* child.pipe(Effect.catchCause(() => Effect.log("first caught")));`,
        ],
      ] as const,
      ([variant, late, firstAwait]) =>
        Effect.gen(function* () {
          const project = yield* makeProject({
            "late.ts": late,
            "second.ts": SECOND_FILE_MAKING_THE_CHILD,
            "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const first = Task.make({ name: "first", worker: "isolated", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  ${firstAwait}
}) });
const second = Task.make({ name: "second", worker: "isolated", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./second.ts"));
  yield* child.pipe(Effect.catchCause(() => Effect.log("second caught")));
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* first;
  yield* second;
}) });`,
          });
          const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "2" });
          expect(ran.exitCode, `${variant}\n${ran.standardError}`).toBe(1);
          expect(ran.standardError, variant).toMatch(
            /^error: second\.ts:3:\d+: TaskMadeInTwoFiles: Task found the task \[child\] made in late\.ts and in second\.ts; give each task name one file$/mu,
          );
          expect(ran.standardError, variant).not.toContain("second child ran");
        }),
      { discard: true },
    ),
  ),
);
