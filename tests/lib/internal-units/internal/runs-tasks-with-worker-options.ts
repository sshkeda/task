import { expect } from "bun:test";

import { Effect } from "effect";

import { edit, exists, write } from "../../../shared/access-files.ts";
import {
  AWAIT_SIGNALS_SOURCE,
  AWAIT_TASK_FILE_LINE_STARTING_SOURCE,
} from "../../../shared/await-signals-in-fixtures.ts";
import { encodeJson } from "../../../shared/encode-json.ts";
import { EXIT_CODE_AFTER_SIGINT } from "../../../shared/exit-codes-after-stop-signals.ts";
import { readTaskFileText } from "../../../shared/find-task-file-names.ts";
import { listTaskBodiesOnWorkers } from "../../../shared/list-task-bodies-on-workers.ts";
import { makeProjectWithEngine } from "../../../shared/make-projects.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { findRunDirectoryPath } from "../../../shared/name-output-files.ts";
import {
  readAttribute,
  readProjectRunsDirectory,
  readTraces,
} from "../../../shared/read-trace-files.ts";
import { runTaskProcess, startTaskProcess } from "../../../shared/run-task-processes.ts";

const ONE_WORKER = Object.freeze({ SSHKEDA_TASK_WORKERS: "1" });

const FOUR_WORKERS = Object.freeze({ SSHKEDA_TASK_WORKERS: "4" });

const FILE_SIGNALS = `const awaitFile = (path: string) => Effect.callback<void>((resume) => {
  const resumeIfWritten = () => {
    if (!existsSync(path)) return;
    clearInterval(interval);
    resume(Effect.void);
  };
  const interval = setInterval(resumeIfWritten, 10);
  resumeIfWritten();
  return Effect.sync(() => clearInterval(interval));
});
const signal = (path: string) => Effect.sync(() => writeFileSync(path, ""));
`;

const acknowledgeRequest = Effect.fn(function* (
  engine: string,
  requester: string,
  dependency: string,
  signalPath: string,
) {
  const request = "taskRun.bodyRequestedTaskNames.add(requested.dependencyTaskName);";
  const path = yield* encodeJson(signalPath);
  yield* edit(
    `${engine}/src/lib/main-thread/lib/run-tasks-on-workers/internal/handle-worker-events.ts`,
    request,
    `${request}
        if (requested.taskName === "${requester}" && requested.dependencyTaskName === "${dependency}") {
          require("node:fs").writeFileSync(${path}, "");
        }`,
  );
});

export const isolatedTasksWaitForTheLimit = makeTest(
  "with one worker, two isolated tasks take turns running on their own workers",
  Effect.scoped(
    Effect.gen(function* () {
      const { engine, project } = yield* makeProjectWithEngine({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect, Fiber } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const { first, second } = yield* Effect.promise(() => import("./isolated.ts"));
  const running = yield* Effect.forkChild(first);
  yield* awaitFile("first-started");
  yield* second;
  yield* Fiber.join(running);
}) });
`,
        "isolated.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
export const first = Task.make({ name: "first", worker: "isolated", run: Effect.gen(function* () {
  yield* signal("first-started");
  yield* awaitFile("second-queued");
}), timeout: "3 seconds" });
export const second = Task.make({ name: "second", worker: "isolated", run: Effect.sync(() => {
  if (!existsSync("first-finished")) throw new Error("second ran before first finished");
}) });
`,
      });
      const wait = "if (awaitsFreeWorkerSlot) {";
      const queued = yield* encodeJson(`${project.directory}/second-queued`);
      yield* edit(
        `${engine}/src/lib/main-thread/shared/provide-worker-pool.ts`,
        wait,
        `${wait}
          if (taskName === "second") require("node:fs").writeFileSync(${queued}, "");`,
      );
      const ended = "keepStackFramesOf(ended.taskName, ended.result).pipe(";
      const finished = yield* encodeJson(`${project.directory}/first-finished`);
      yield* edit(
        `${engine}/src/lib/main-thread/lib/run-tasks-on-workers/internal/handle-worker-events.ts`,
        ended,
        `Effect.sync(() => {
          if (ended.taskName === "first") require("node:fs").writeFileSync(${finished}, "");
        }).pipe(
          Effect.andThen(keepStackFramesOf(ended.taskName, ended.result)),`,
      );
      const ran = yield* runTaskProcess(project, "main.ts", ONE_WORKER);
      expect(ran.exitCode, ran.standardError).toBe(0);
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "first on 1",
        "main on 0",
        "second on 2",
      ]);
    }),
  ),
);

export const stoppingBeforeParentTaskStarts = makeTest(
  "Ctrl-C exits after a reserved task is interrupted before its fiber starts",
  Effect.scoped(
    Effect.gen(function* () {
      const { engine, project } = yield* makeProjectWithEngine({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const child = Task.make({ name: "child", worker: "parent", run: Effect.log("child ran") });
export default Task.make({ name: "main", worker: "isolated", run: Effect.gen(function* () {
  yield* Effect.forkDetach(child);
  yield* Effect.never;
}) });`,
      });
      const launch = `        { startImmediately: false },
      );`;
      const afterLaunch = `    }),
  );

const findDependencyPathToRequestingTask`;
      const requests = `${engine}/src/lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/run-requested-tasks.ts`;
      yield* edit(
        requests,
        launch,
        `${launch.slice(0, -1)}.pipe(Effect.tap((fiber) => Effect.sync(() => {
        if (taskName === "child") fiber.interruptUnsafe();
      })));`,
      );
      yield* edit(
        requests,
        afterLaunch,
        `      if (taskName === "child") {
        process.stderr.write("child interrupted before startup, cached result settled: " + Deferred.isDoneUnsafe(resultDeferred) + "\\n");
      }
${afterLaunch}`,
      );
      const command = yield* startTaskProcess(project, "main.ts", ONE_WORKER);
      yield* command.waitForLine("child interrupted before startup");
      yield* command.sendSignal("INT");
      const ran = yield* command.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(EXIT_CODE_AFTER_SIGINT);
      expect(ran.standardError).toContain(
        "child interrupted before startup, cached result settled: true",
      );
      expect(ran.standardError).not.toContain("[child] child ran");
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      const child = trace?.findTaskSpan("task", "child");
      expect(readAttribute(child?.attributes ?? [], "sshkeda_task.state")).toBe("stopped");
    }),
  ),
  "10 seconds",
);

const terminateStarterAfterItEnds = (engine: string) => {
  const recordTaskEnded = "yield* Effect.suspend(() => workers.recordTaskEnded(workerId));";
  return edit(
    `${engine}/src/lib/main-thread/lib/run-tasks-on-workers/internal/handle-worker-events.ts`,
    recordTaskEnded,
    `${recordTaskEnded}
    if (taskName === "starter") {
      yield* require("../../../shared/provide-worker-pool.ts").WorkerPool.use((workerPool) =>
        workerPool.requestWorkerTermination(workerId, "before the child is assigned", taskName),
      );
    }`,
  );
};

const makeDetachedParentProject = (workerEnding: "crashed" | "normal" | "terminated") =>
  Effect.gen(function* () {
    const { engine, project } = yield* makeProjectWithEngine({
      "setup-gate.ts": `import { writeFileSync } from "node:fs";
import { Effect } from "effect";
${AWAIT_SIGNALS_SOURCE}
${AWAIT_TASK_FILE_LINE_STARTING_SOURCE}
const assignmentAllowed = ${workerEnding === "normal" ? 'awaitTaskFileLineStarting("ended: [starter], ")' : "Effect.never"};
await Effect.runPromise(Effect.sync(() => writeFileSync("setup-paused", "")).pipe(Effect.andThen(assignmentAllowed)));`,
      "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const child = Task.make({ name: "child", worker: "parent", run: Effect.log("child ran") });
const unrelated = Task.make({ name: "unrelated", run: Effect.log("unrelated ran") });
const starter = Task.make({ name: "starter", worker: "isolated", run: Effect.gen(function* () {
  yield* Effect.forkDetach(child);
  yield* awaitFile("setup-paused");
  ${workerEnding === "crashed" ? "process.exit(23);" : ""}
}) });
export default Task.make({ name: "main", timeout: "5 seconds", run: Effect.gen(function* () {
  yield* starter;
  yield* awaitFile("allow-unrelated");
  yield* unrelated;
}) });`,
    });
    const printStart = "yield* taskRunsState.printStart(taskName);";
    const gatePath = yield* encodeJson(`${project.directory}/setup-gate.ts`);
    yield* edit(
      `${engine}/src/lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/execute-task.ts`,
      printStart,
      `${printStart}
      if (taskName === "child") {
        yield* Effect.promise(() => import(${gatePath}));
      }`,
    );
    if (workerEnding === "terminated") {
      yield* terminateStarterAfterItEnds(engine);
    }
    return project;
  });

export const detachedParentTaskKeepsItsWorker = makeTest(
  "a detached parent task keeps its isolated worker while waiting for assignment",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeDetachedParentProject("normal");
      const command = yield* startTaskProcess(project, "main.ts", FOUR_WORKERS);
      yield* command.waitForLine("[child] child ran");
      yield* write(`${project.directory}/allow-unrelated`, "");
      const ran = yield* command.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[unrelated] unrelated ran\n");
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "child on 1",
        "main on 0",
        "starter on 1",
        "unrelated on 0",
      ]);
    }),
  ),
);

export const missingParentWorkerDoesNotBlockOtherTasks = makeTest(
  "a missing parent worker fails its pending task and leaves other tasks free to start",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeDetachedParentProject("terminated");
      const command = yield* startTaskProcess(project, "main.ts", FOUR_WORKERS);
      yield* command.waitForLine(
        "TaskWorkerUnavailable: cannot start because its required worker 1 is no longer available",
      );
      yield* write(`${project.directory}/allow-unrelated`, "");
      const ran = yield* command.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(
        yield* readTaskFileText(findRunDirectoryPath(ran.standardError) ?? "", "starter"),
      ).toMatch(/^ended: \[starter\], /mu);
      expect(ran.standardError).toContain("[unrelated] unrelated ran\n");
      expect(ran.standardError).not.toContain("[child] child ran");
    }),
  ),
);

export const crashedParentWorkerFailsPendingTask = makeTest(
  "an isolated worker crash fails a parent task still preparing on that worker",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeDetachedParentProject("crashed");
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(ran.standardError).toContain(
        "WorkerExited: its worker exited on its own with code 23",
      );
      expect(ran.standardError).toContain(
        "TaskWorkerUnavailable: cannot start because its required worker 1 is no longer available",
      );
      expect(ran.standardError).not.toContain("[child] child ran");
    }),
  ),
);

const makeBlockedDiscoveryProject = (afterStarter: string) =>
  makeProjectWithEngine({
    "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const starter = Task.make({ name: "starter", worker: "isolated", run: Effect.gen(function* () {
  process.on("exit", () => writeFileSync("starter-worker-exited", ""));
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.forkDetach(child);
  yield* awaitFile("discovery-paused");
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* starter;
  ${afterStarter}
}) });`,
    "late.ts": `import { writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  writeFileSync("discovery-paused", "");
  await new Promise(() => {});
}
export const child = Task.make({ name: "child", worker: "parent", run: Effect.log("child ran") });`,
  });

export const blockedDiscoveryTimesOut = makeTest(
  "blocked late discovery times out and releases the isolated requester's worker",
  Effect.scoped(
    Effect.gen(function* () {
      const { engine, project } = yield* makeBlockedDiscoveryProject("yield* Effect.never;");
      const exitAll = "  const requestExitOfAllWorkers = Effect.forEach(";
      yield* edit(
        `${engine}/src/lib/main-thread/shared/provide-worker-pool.ts`,
        exitAll,
        `  const requestExitOfAllWorkers = Effect.gen(function* () {
    const isolated = [...workersById.values()].find((worker) => worker.isIsolated);
    if (isolated !== undefined) yield* Deferred.await(isolated.exitedDeferred);
    yield* exitAllWorkers;
  });
  const exitAllWorkers = Effect.forEach(`,
      );
      const ran = yield* runTaskProcess(project, "main.ts", {
        ...FOUR_WORKERS,
        SSHKEDA_TASK_SETUP_LIMIT: "2 seconds",
      });
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(
        yield* readTaskFileText(findRunDirectoryPath(ran.standardError) ?? "", "starter"),
      ).toMatch(/^ended: \[starter\], /mu);
      expect(ran.standardError).toContain("TaskSetupTimedOut:");
      expect(ran.standardError).toContain(`loading ${project.directory}/late.ts`);
      expect(ran.standardError).not.toContain("[child] child ran");
      expect(yield* exists(`${project.directory}/starter-worker-exited`)).toBe(true);
    }),
  ),
  "10 seconds",
);

export const retryOfFailedLateDiscoveryJoinsCachedResult = makeTest(
  "a retry joins a failed late task's cached result and checks another file for duplicates",
  Effect.scoped(
    Effect.gen(function* () {
      const { engine, project } = yield* makeBlockedDiscoveryProject(`
  yield* awaitFile("retry-child");
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.log("retry received " + (yield* Effect.flip(child))._tag);
  const duplicate = yield* Effect.promise(() => import("./duplicate.ts"));
  yield* duplicate.child;`);
      yield* write(
        `${project.directory}/duplicate.ts`,
        `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const child = Task.make({ name: "child", run: Effect.log("duplicate ran") });`,
      );
      yield* terminateStarterAfterItEnds(engine);
      const command = yield* startTaskProcess(project, "main.ts", FOUR_WORKERS);
      yield* command.waitForLine(
        "TaskWorkerUnavailable: cannot start because its required worker 1 is no longer available",
      );
      yield* write(`${project.directory}/retry-child`, "");
      const ran = yield* command.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(ran.standardError).toContain("[main] retry received AwaitedTaskFailed");
      expect(ran.standardError).toContain("TaskMadeInTwoFiles:");
      expect(ran.standardError).toContain("late.ts");
      expect(ran.standardError).toContain("duplicate.ts");
      expect(ran.standardError).not.toContain("[child] duplicate ran");
    }),
  ),
  "10 seconds",
);

export const lateParentTaskKeepsFirstRequester = makeTest(
  "a detached late parent task keeps the worker of its first requester",
  Effect.scoped(
    Effect.gen(function* () {
      const { engine, project } = yield* makeProjectWithEngine({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const starter = Task.make({ name: "starter", worker: "isolated", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  globalThis.model = "starter";
  yield* Effect.forkDetach(child);
  yield* awaitFile("discovery-paused");
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* starter;
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  globalThis.model = "main";
  yield* Effect.log(yield* child);
}) });`,
        "late.ts": `import { existsSync, writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
if (isMainThread) {
  await Effect.runPromise(signal("discovery-paused").pipe(Effect.andThen(awaitFile("main-requested-child"))));
}
export const child = Task.make({
  name: "child",
  worker: "parent",
  output: Schema.String,
  run: Effect.sync(() => globalThis.model),
});`,
      });
      yield* acknowledgeRequest(
        engine,
        "main",
        "child",
        `${project.directory}/main-requested-child`,
      );
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[main] starter\n");
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "child on 1",
        "main on 0",
        "starter on 1",
      ]);
    }),
  ),
);

export const overlappingParentRequestsUseFirstWorker = makeTest(
  "overlapping requests run a parent task once on the first requester's worker",
  Effect.scoped(
    Effect.gen(function* () {
      const { engine, project } = yield* makeProjectWithEngine({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
let model = "unset";
const reader = Task.make({
  name: "reader",
  worker: "parent",
  output: Schema.String,
  run: Effect.gen(function* () {
    yield* signal("reader-started");
    yield* awaitFile("second-requested-reader");
    return model;
  }),
});
const first = Task.make({ name: "first", worker: "isolated", run: Effect.gen(function* () {
  model = "first";
  yield* Effect.log(yield* reader);
}) });
const second = Task.make({ name: "second", worker: "isolated", run: Effect.gen(function* () {
  model = "second";
  yield* awaitFile("reader-started");
  yield* Effect.log(yield* reader);
}) });
export default Task.make({ name: "main", run: Task.all([first, second]) });`,
      });
      yield* acknowledgeRequest(
        engine,
        "second",
        "reader",
        `${project.directory}/second-requested-reader`,
      );
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[first] first\n");
      expect(ran.standardError).toContain("[second] first\n");
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      const bodyWorker = (name: string) =>
        readAttribute(trace?.findTaskSpan("body", name)?.attributes ?? [], "sshkeda_task.worker");
      const firstWorker = bodyWorker("first");
      const secondWorker = bodyWorker("second");
      expect(typeof firstWorker).toBe("number");
      expect(typeof secondWorker).toBe("number");
      expect(firstWorker).not.toBe(secondWorker);
      expect(bodyWorker("reader")).toBe(firstWorker);
      expect(
        listTaskBodiesOnWorkers(trace).filter((body) => body.startsWith("reader on ")),
      ).toEqual([`reader on ${String(firstWorker)}`]);
    }),
  ),
);
