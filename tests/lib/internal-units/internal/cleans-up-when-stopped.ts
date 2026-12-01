import { expect } from "bun:test";

import { Effect, Schema } from "effect";

import { editOnce, exists, read, write } from "../../../shared/access-files.ts";
import { encodeJson } from "../../../shared/encode-json.ts";
import { EXIT_CODE_AFTER_SIGINT } from "../../../shared/exit-codes-after-stop-signals.ts";
import { failureAsValue } from "../../../shared/failure-as-value.ts";
import { FAKE_SERVICES_FILE } from "../../../shared/fake-worker-pools-and-process-groups.ts";
import { REPOSITORY_DIRECTORY } from "../../../shared/find-repository-directory.ts";
import { makeProject, makeProjectWithEngine } from "../../../shared/make-projects.ts";
import { makeScratchDirectory } from "../../../shared/make-temporary-directories.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import {
  readAttribute,
  readProjectRunsDirectory,
  readTraces,
} from "../../../shared/read-trace-files.ts";
import { runTaskProcess, startTaskProcess } from "../../../shared/run-task-processes.ts";

const TaskState = Schema.Struct({ status: Schema.String, outcome: Schema.String });

const DrivenStop = Schema.Struct({
  calls: Schema.Struct({
    startTaskFiber: Schema.Int,
    stopTaskFiber: Schema.Int,
    requestWorkerTermination: Schema.Int,
    killForTask: Schema.Int,
    recordTaskEnded: Schema.Int,
  }),
  requested: TaskState,
  runFailed: Schema.Boolean,
  cleanupLimitsPassed: Schema.Array(Schema.String),
  lines: Schema.Array(Schema.String),
});

const REQUESTED_CLEANUP_MILLISECONDS = 50;

const runDriver = (scenario: string) =>
  Effect.gen(function* () {
    const repository = yield* REPOSITORY_DIRECTORY;
    const runState = "lib/main-thread/lib/run-tasks-on-workers/shared";
    const files = [
      `${runState}/define-task-run-state.ts`,
      `${runState}/define-task-stop-stage.ts`,
      `${runState}/stop-task.ts`,
      "lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/execute-task.ts",
      "lib/main-thread/shared/fail-run.ts",
      "lib/main-thread/shared/provide-process-groups.ts",
      "lib/main-thread/shared/provide-run-root-task-config.ts",
      "lib/main-thread/shared/provide-stop-state.ts",
      "lib/main-thread/shared/provide-worker-pool.ts",
      "lib/main-thread/shared/write-task-output-files.ts",
      "shared/print-to-standard-error.ts",
      "shared/task-spans.ts",
    ] as const;
    const encodedPaths = new Map<string, string>();
    for (const file of files) {
      encodedPaths.set(file, yield* encodeJson(`${repository}/src/${file}`));
    }
    const source = (file: (typeof files)[number]) => encodedPaths.get(file) ?? "";
    const encodedScenario = yield* encodeJson(scenario);
    const fakes = yield* encodeJson(FAKE_SERVICES_FILE);
    const project = yield* makeProject({
      "drive.ts": `import { Clock, Deferred, Duration, Effect, Fiber, Queue, Tracer } from "effect";
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import * as BunStdio from "@effect/platform-bun/BunStdio";
import { makeTaskRunsState } from ${source(`${runState}/define-task-run-state.ts`)};
import { TaskStopEvent } from ${source(`${runState}/define-task-stop-stage.ts`)};
import { stopTask } from ${source(`${runState}/stop-task.ts`)};
import { executeTask } from ${source("lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/execute-task.ts")};
import { failRunOnFailure } from ${source("lib/main-thread/shared/fail-run.ts")};
import { ProcessGroups } from ${source("lib/main-thread/shared/provide-process-groups.ts")};
import { RunRootTaskConfig } from ${source("lib/main-thread/shared/provide-run-root-task-config.ts")};
import { StopState, StopStateLive } from ${source("lib/main-thread/shared/provide-stop-state.ts")};
import { WorkerPool } from ${source("lib/main-thread/shared/provide-worker-pool.ts")};
import { TaskOutputFiles, makeTaskOutputFiles } from ${source("lib/main-thread/shared/write-task-output-files.ts")};
import { standardErrorLinesDeferred } from ${source("shared/print-to-standard-error.ts")};
import { startTaskSpan } from ${source("shared/task-spans.ts")};
import { makeCountedWorkerPool } from ${fakes};

const runDirectoryPath = process.cwd() + "/run";
const cleanupLimitsPassed = [];
const program = Effect.gen(function* () {
  const lines = yield* Queue.unbounded();
  yield* Deferred.succeed(standardErrorLinesDeferred, lines);
  const taskOutputFiles = yield* makeTaskOutputFiles({ runDirectoryPath, isRunDirectoryWritable: true, hasStopSignal: Effect.succeed(false) });
  yield* Effect.gen(function* () {
    const taskRunsState = yield* makeTaskRunsState;
    const scenario = ${encodedScenario};
    const isWorkerSelected = scenario === "worker-selected";
    const reached = Deferred.makeUnsafe();
    const clock = yield* Clock.Clock;
    const clockGate = { selectingFiber: null, isClosed: false };
    const blockingClock = {
      currentTimeMillisUnsafe: () => clock.currentTimeMillisUnsafe(),
      currentTimeNanosUnsafe: () => clock.currentTimeNanosUnsafe(),
      currentTimeNanos: clock.currentTimeNanos,
      sleep: (duration) => clock.sleep(duration),
      currentTimeMillis: Effect.withFiber((fiber) => {
        if (fiber !== clockGate.selectingFiber || clockGate.isClosed) {
          return clock.currentTimeMillis;
        }
        clockGate.isClosed = true;
        return Deferred.succeed(reached, undefined).pipe(Effect.andThen(Effect.never));
      }),
    };
    const { calls, workerPool, processGroups, stopPorts } = makeCountedWorkerPool({
      select: (recordAssignment) =>
        isWorkerSelected
          ? recordAssignment(1).pipe(
              Effect.andThen(Effect.withFiber((fiber) => Effect.sync(() => {
                clockGate.selectingFiber = fiber;
              }))),
              Effect.as(1),
            )
          : recordAssignment(1).pipe(
              Effect.andThen(Deferred.succeed(reached, undefined)),
              Effect.andThen(Effect.never),
            ),
      stop: (taskName) => taskRunsState.runsByTaskName.get(taskName).stop.move(TaskStopEvent.cases.StopBeforeBody.make({})),
    });
    taskRunsState.discoveredTasksByName.set("requested", { cleanupDuration: Duration.millis(${REQUESTED_CLEANUP_MILLISECONDS}), timeoutDuration: null, filePath: process.cwd() + "/drive.ts", madeOnWorkerId: null, worker: "parent" });
    taskRunsState.createRecord("requested", yield* startTaskSpan("task", "requested", { parent: null }));
    yield* Effect.gen(function* () {
      const execution = yield* Effect.forkChild(executeTask(taskRunsState, "requested", 1, Effect.void, undefined, null).pipe(Effect.provideService(Clock.Clock, blockingClock)));
      yield* Deferred.await(reached);
      yield* Fiber.interrupt(execution);
      yield* stopTask(taskRunsState, "requested", () => Effect.void, stopPorts).pipe(failRunOnFailure(taskRunsState.markFailed));
    }).pipe(
      Effect.provideService(WorkerPool, workerPool),
      Effect.provideService(ProcessGroups, processGroups),
    );
    const stateOf = (taskName) => {
      const taskRun = taskRunsState.runsByTaskName.get(taskName);
      return { status: taskRun.status._tag, outcome: taskRun.outcome._tag };
    };
    const printed = yield* Queue.clear(lines);
    console.log(JSON.stringify({
      calls,
      requested: stateOf("requested"),
      runFailed: yield* (yield* StopState).hasFailed,
      cleanupLimitsPassed,
      lines: printed.flatMap((line) => line.output.text.split("\\n")),
    }));
  }).pipe(Effect.provide(StopStateLive), Effect.provideService(TaskOutputFiles, taskOutputFiles));
}).pipe(
  Effect.withSpan("run"),
  (effect) => Effect.flatMap(Effect.tracer, (tracer) =>
    effect.pipe(Effect.withTracer(Tracer.make({
      span: (options) => {
        const span = tracer.span(options);
        const recordEvent = span.event.bind(span);
        span.event = (name, startTime, attributes) => {
          recordEvent(name, startTime, attributes);
          if (name === "cleanup limit passed") {
            cleanupLimitsPassed.push(options.name);
          }
        };
        return span;
      },
      context: tracer.context,
    }))),
  ),
  Effect.scoped,
  Effect.provideService(RunRootTaskConfig, {
    runStartedAtMilliseconds: Date.now(),
    rootTaskName: "main",
    rootTaskFilePath: process.cwd() + "/drive.ts",
    rootTaskPackageJsonDirectoryPath: process.cwd(),
    setupLimit: Duration.minutes(1),
  }),
  Effect.provide([BunFileSystem.layer, BunPath.layer, BunStdio.layer]),
);
await Effect.runPromise(program);
`,
      "run/.keep": "",
    });
    const ran = yield* runTaskProcess(project, "drive.ts");
    expect(ran.exitCode, ran.standardError).toBe(0);
    return yield* Schema.decodeEffect(Schema.fromJsonString(DrivenStop))(
      ran.standardOutput.trimEnd().split("\n").at(-1) ?? "",
    );
  });

const expectStoppedWithoutCleanupFailure = (
  driven: typeof DrivenStop.Type,
  calls: typeof DrivenStop.Type.calls,
) => {
  const printed = driven.lines.join("\n");
  expect(driven.calls, printed).toEqual(calls);
  expect(driven.requested, printed).toEqual({ status: "Finished", outcome: "Cancelled" });
  expect(driven.runFailed, printed).toBe(false);
  expect(driven.cleanupLimitsPassed, printed).toEqual([]);
};

export const taskStoppedBeforeItsWorkerSelectionReturnsEndsAtOnce = makeTest(
  "a task stopped after it is assigned to a worker and before that worker's selection returns ends at once, without a stop, a cleanup failure or a worker termination, and gives back no place on that worker",
  Effect.scoped(
    Effect.map(runDriver("assigned-in-selection"), (driven) => {
      expectStoppedWithoutCleanupFailure(driven, {
        startTaskFiber: 0,
        stopTaskFiber: 0,
        requestWorkerTermination: 0,
        killForTask: 0,
        recordTaskEnded: 0,
      });
    }),
  ),
);

export const taskStoppedAfterItsWorkerIsSelectedAndBeforeItsStartIsHandedOffEndsAtOnce = makeTest(
  "a task stopped after its worker selection returns and before its start is handed to the worker pool ends at once, without a stop, a cleanup failure or a worker termination, and gives back its place on that worker",
  Effect.scoped(
    Effect.map(runDriver("worker-selected"), (driven) => {
      expectStoppedWithoutCleanupFailure(driven, {
        startTaskFiber: 0,
        stopTaskFiber: 0,
        requestWorkerTermination: 0,
        killForTask: 0,
        recordTaskEnded: 1,
      });
    }),
  ),
);

const SETUP_LIMIT = "5 seconds";

const EXIT_CODE_AFTER_FAILURE = 1;

const HELD_MARKER = "child held before its start reached its worker";

const holdChild = `Effect.sync(() => process.stderr.write("${HELD_MARKER}\\n")).pipe(Effect.andThen(Effect.never))`;

const awaitFileInEngine = (path: string) =>
  `Effect.callback((resume) => {
    const resumeIfWritten = () => {
      if (!require("node:fs").existsSync(${path})) return;
      clearInterval(interval);
      resume(Effect.void);
    };
    const interval = setInterval(resumeIfWritten, 10);
    resumeIfWritten();
    return Effect.sync(() => clearInterval(interval));
  })`;

const makeRequesterProject = (cleanupAwaitsFile: string | null) =>
  makeProjectWithEngine({
    "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const awaitLateStart = ${cleanupAwaitsFile === null ? "Effect.void" : awaitFileInEngine(`import.meta.dir + "/${cleanupAwaitsFile}"`)};
const child = Task.make({
  name: "child",
  worker: "parent",
  cleanup: "1 second",
  run: Effect.sync(() => writeFileSync(import.meta.dir + "/child-ran", "")),
});
export default Task.make({
  name: "main",
  worker: "isolated",
  cleanup: "30 seconds",
  run: Effect.asVoid(child).pipe(
    Effect.ensuring(
      awaitLateStart.pipe(
        Effect.andThen(Effect.sleep("2 seconds")),
        Effect.andThen(Effect.sync(() => writeFileSync(import.meta.dir + "/main-cleaned", ""))),
      ),
    ),
  ),
});
`,
  });

const runWhileChildIsHeld = <Failure extends { readonly _tag: string }, Services>(
  holdInEngine: (engine: string, project: string) => Effect.Effect<void, Failure, Services>,
  options: {
    readonly stoppedBy: "Ctrl-C" | "setup limit";
    readonly cleanupAwaitsFile: string | null;
  },
) =>
  Effect.gen(function* () {
    const { engine, project } = yield* makeRequesterProject(options.cleanupAwaitsFile);
    yield* holdInEngine(engine, project.directory);
    const isStoppedBySetupLimit = options.stoppedBy === "setup limit";
    const command = yield* startTaskProcess(project, "main.ts", {
      SSHKEDA_TASK_WORKERS: "1",
      ...(isStoppedBySetupLimit ? { SSHKEDA_TASK_SETUP_LIMIT: SETUP_LIMIT } : {}),
    });
    yield* command.waitForLine(HELD_MARKER);
    if (!isStoppedBySetupLimit) {
      yield* command.sendSignal("INT");
    }
    return { directory: project.directory, ran: yield* command.waitForExit };
  });

const expectRequesterCleanedUp = (
  held: Effect.Success<ReturnType<typeof runWhileChildIsHeld>>,
  stoppedBy: "Ctrl-C" | "setup limit",
) =>
  Effect.gen(function* () {
    const { directory, ran } = held;
    const isStoppedBySetupLimit = stoppedBy === "setup limit";
    expect(ran.exitCode, ran.standardError).toBe(
      isStoppedBySetupLimit ? EXIT_CODE_AFTER_FAILURE : EXIT_CODE_AFTER_SIGINT,
    );
    expect(ran.standardError.includes("TaskSetupTimedOut"), ran.standardError).toBe(
      isStoppedBySetupLimit,
    );
    expect(ran.standardError).not.toContain("TaskCleanupNotStarted");
    expect(ran.standardError).not.toContain("terminated");
    expect(yield* exists(`${directory}/main-cleaned`), ran.standardError).toBe(true);
    expect(yield* exists(`${directory}/child-ran`), ran.standardError).toBe(false);
  });

const runStoppedWhileChildIsHeld = <Failure extends { readonly _tag: string }, Services>(
  holdInEngine: (engine: string, project: string) => Effect.Effect<void, Failure, Services>,
  options: {
    readonly stoppedBy: "Ctrl-C" | "setup limit";
    readonly cleanupAwaitsFile: string | null;
  },
) =>
  Effect.gen(function* () {
    const held = yield* runWhileChildIsHeld(holdInEngine, options);
    yield* expectRequesterCleanedUp(held, options.stoppedBy);
    return { directory: held.directory, standardError: held.ran.standardError };
  });

const EXECUTE_TASK =
  "src/lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/execute-task.ts";

const WORKER_POOL = "src/lib/main-thread/shared/provide-worker-pool.ts";

const holdAfter = (file: string, anchor: string) => (engine: string) =>
  editOnce(
    `${engine}/${file}`,
    anchor,
    `${anchor}
      if (taskName === "child") {
        yield* ${holdChild};
      }`,
  );

const START_CALL = `callWorker(workerId, "StartTaskFiber", (client) => client.StartTaskFiber(start)),`;

const holdAfterTheWorkerSelection = holdAfter(
  EXECUTE_TASK,
  "      yield* setupClock.recordWorkerAssignment(workerId);",
);

const holdTheStartForever = (engine: string) =>
  editOnce(
    `${engine}/${WORKER_POOL}`,
    START_CALL,
    `callWorker(workerId, "StartTaskFiber", (client) => start.taskName === "child" ? ${holdChild} : client.StartTaskFiber(start)),`,
  );

const SETUP_CLOCK =
  "src/lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/make-task-setup-clock.ts";

const STOP_CALL = `callWorker(workerId, "StopTaskFiber", (client) => client.StopTaskFiber({ taskName })),`;

const wrapTheAssignment = (engine: string, wrapper: string) =>
  Effect.gen(function* () {
    const assignment = "(selectedWorkerId) =>";
    yield* editOnce(`${engine}/${EXECUTE_TASK}`, assignment, `(${wrapper})(${assignment}`);
    const nextArgument = "discoveredTask.madeOnWorkerId ??";
    yield* editOnce(`${engine}/${EXECUTE_TASK}`, nextArgument, `), ${nextArgument}`);
  });

const SETUP_EXITED = "child-setup-exited";

const holdUntilTheSetupWaitExpires =
  <Failure extends { readonly _tag: string }, Services>(
    holdAt: (engine: string, hold: string) => Effect.Effect<void, Failure, Services>,
  ) =>
  (engine: string, project: string) =>
    Effect.gen(function* () {
      const waitExpired = yield* encodeJson(`${project}/child-setup-wait-expired`);
      const finalized = yield* encodeJson(`${project}/child-finalized-as`);
      const resumed = yield* encodeJson(`${project}/child-setup-resumed`);
      const exited = yield* encodeJson(`${project}/${SETUP_EXITED}`);
      const poolCalls = yield* encodeJson(`${project}/child-pool-calls`);
      const childStatus = `taskRunsState.runsByTaskName.get("child")?.status._tag ?? ""`;
      const failuresAnchor = "      if (failures.reasons.length > 0) {";
      yield* editOnce(
        `${engine}/${SETUP_CLOCK}`,
        failuresAnchor,
        `      if (taskName === "child" && failures.reasons.length > 0) require("node:fs").writeFileSync(${waitExpired}, "");
${failuresAnchor}`,
      );
      yield* editOnce(
        `${engine}/${SETUP_CLOCK}`,
        "(restore(setup), {",
        `(restore(Effect.onExit(setup, () => Effect.sync(() => { if (taskName === "child") require("node:fs").writeFileSync(${exited}, ${childStatus}); }))), {`,
      );
      yield* editOnce(
        `${engine}/${EXECUTE_TASK}`,
        "Effect.onExit(() => endTaskNeverStarted),",
        `Effect.onExit(() => Effect.andThen(endTaskNeverStarted, Effect.sync(() => { if (taskName === "child") require("node:fs").writeFileSync(${finalized}, ${childStatus}); }))),`,
      );
      yield* editOnce(
        `${engine}/${WORKER_POOL}`,
        START_CALL,
        `Effect.andThen(Effect.sync(() => { if (start.taskName === "child") require("node:fs").appendFileSync(${poolCalls}, "StartTaskFiber\\n"); }), ${START_CALL.slice(0, -1)}),`,
      );
      yield* editOnce(
        `${engine}/${WORKER_POOL}`,
        STOP_CALL,
        `Effect.andThen(Effect.sync(() => { if (taskName === "child") require("node:fs").appendFileSync(${poolCalls}, "StopTaskFiber\\n"); }), ${STOP_CALL.slice(0, -1)}),`,
      );
      yield* holdAt(
        engine,
        `Effect.sync(() => process.stderr.write("${HELD_MARKER}\\n")).pipe(Effect.andThen(${awaitFileInEngine(waitExpired)}), Effect.andThen(${awaitFileInEngine(finalized)}), Effect.andThen(Effect.sync(() => require("node:fs").writeFileSync(${resumed}, ""))))`,
      );
    });

const runCtrlCWhileTheSetupWaitExpires = <Failure extends { readonly _tag: string }, Services>(
  holdAt: (engine: string, hold: string) => Effect.Effect<void, Failure, Services>,
  finalizedAs: string,
) =>
  Effect.gen(function* () {
    const held = yield* runWhileChildIsHeld(holdUntilTheSetupWaitExpires(holdAt), {
      stoppedBy: "Ctrl-C",
      cleanupAwaitsFile: SETUP_EXITED,
    });
    const { directory, ran } = held;
    const poolCalls = `${directory}/child-pool-calls`;
    const poolCallsForChild = (yield* exists(poolCalls)) ? yield* read(poolCalls) : "";
    expect(poolCallsForChild, ran.standardError).toBe("");
    expect(yield* read(`${directory}/child-finalized-as`), ran.standardError).toBe(finalizedAs);
    expect(yield* exists(`${directory}/child-setup-wait-expired`), ran.standardError).toBe(true);
    expect(yield* exists(`${directory}/child-setup-resumed`), ran.standardError).toBe(true);
    expect(yield* read(`${directory}/${SETUP_EXITED}`), ran.standardError).toBe(finalizedAs);
    yield* expectRequesterCleanedUp(held, "Ctrl-C");
  });

export const ctrlCWhileTheStartHandoffIsHeldPastTheSetupWaitLetsTheRequesterCleanUp = makeTest(
  "Ctrl-C while a parent task's setup is held inside its start handoff until the wait for that setup has expired and the task has ended without its worker: the setup then publishes nothing, the worker pool sees neither a start nor a stop for it, and its requester's 2s cleanup on the same worker finishes",
  Effect.scoped(
    runCtrlCWhileTheSetupWaitExpires(
      (engine, hold) =>
        editOnce(
          `${engine}/${EXECUTE_TASK}`,
          "yield* Effect.uninterruptible(",
          `yield* ((region) => taskName === "child" ? Effect.uninterruptible(Effect.andThen(${hold}, region)) : Effect.uninterruptible(region))(`,
        ),
      "Finished",
    ),
  ),
  "20 seconds",
);

export const ctrlCWhileTheAssignmentIsHeldPastTheSetupWaitLetsTheRequesterCleanUp = makeTest(
  "Ctrl-C while a parent task's setup is held inside its worker assignment until the wait for that setup has expired and the task has been finalized: the setup then publishes nothing, the task stays unassigned, the worker pool sees neither a start nor a stop for it, and its requester's 2s cleanup on the same worker finishes",
  Effect.scoped(
    runCtrlCWhileTheSetupWaitExpires(
      (engine, hold) =>
        wrapTheAssignment(
          engine,
          `(record) => (selectedWorkerId) => taskName === "child" ? Effect.uninterruptible(Effect.andThen(${hold}, record(selectedWorkerId))) : record(selectedWorkerId)`,
        ),
      "Preparing",
    ),
  ),
  "20 seconds",
);

export const ctrlCInsideTheWorkerSelectionLetsTheRequesterCleanUp = makeTest(
  "Ctrl-C while a parent task is assigned inside the real worker pool's selection ends that task at once, so its requester's 2s cleanup on the same worker finishes and the run exits 130",
  Effect.scoped(
    runStoppedWhileChildIsHeld(
      holdAfter(WORKER_POOL, "        yield* recordAssignment(workerId);"),
      { stoppedBy: "Ctrl-C", cleanupAwaitsFile: null },
    ),
  ),
  "20 seconds",
);

export const ctrlCAfterTheWorkerSelectionLetsTheRequesterCleanUp = makeTest(
  "Ctrl-C after the real worker pool selects a parent task's worker and before its start is handed off ends that task at once, so its requester's 2s cleanup on the same worker finishes and the run exits 130",
  Effect.scoped(
    runStoppedWhileChildIsHeld(holdAfterTheWorkerSelection, {
      stoppedBy: "Ctrl-C",
      cleanupAwaitsFile: null,
    }),
  ),
  "20 seconds",
);

export const ctrlCWhileTheStartIsNeverPostedLetsTheRequesterCleanUp = makeTest(
  "Ctrl-C while the real worker pool holds a parent task's start and never posts it ends that task when its worker answers the stop, so its requester's 2s cleanup on the same worker finishes and the run exits 130",
  Effect.scoped(
    runStoppedWhileChildIsHeld(holdTheStartForever, {
      stoppedBy: "Ctrl-C",
      cleanupAwaitsFile: null,
    }),
  ),
  "20 seconds",
);

export const ctrlCWhileTheStartIsPostedAfterTheStopLetsTheRequesterCleanUp = makeTest(
  "Ctrl-C while the real worker pool holds a parent task's start until its worker has handled the stop: the worker answers the late start without loading the task, the main thread receives exactly one end for it, and its requester's 2s cleanup on the same worker finishes and the run exits 130",
  Effect.scoped(
    Effect.gen(function* () {
      const held = yield* runStoppedWhileChildIsHeld(
        (engine, project) =>
          Effect.gen(function* () {
            const stopHandled = yield* encodeJson(`${project}/child-stop-handled`);
            const startReplied = yield* encodeJson(`${project}/child-start-replied`);
            const loaderRan = yield* encodeJson(`${project}/child-loader-ran`);
            const endedEvents = yield* encodeJson(`${project}/child-ended-events`);
            yield* editOnce(
              `${engine}/${WORKER_POOL}`,
              START_CALL,
              `callWorker(workerId, "StartTaskFiber", (client) => start.taskName === "child" ? Effect.sync(() => process.stderr.write("${HELD_MARKER}\\n")).pipe(Effect.andThen(${awaitFileInEngine(stopHandled)}), Effect.andThen(client.StartTaskFiber(start)), Effect.andThen(Effect.sync(() => require("node:fs").writeFileSync(${startReplied}, "")))) : client.StartTaskFiber(start)),`,
            );
            const stopAnchor = "          taskNamesAskedToStop.add(taskName);";
            yield* editOnce(
              `${engine}/src/lib/worker-thread/shared/provide-worker-state.ts`,
              stopAnchor,
              `${stopAnchor}
          if (taskName === "child") require("node:fs").writeFileSync(${stopHandled}, "");`,
            );
            const loadingAnchor = `    yield* reportToMainThread(
      TaskEvent.cases.TaskFiberLoading.make({ taskName: startMessage.taskName }),
    );`;
            yield* editOnce(
              `${engine}/src/lib/worker-thread/internal/run-task-body.ts`,
              loadingAnchor,
              `    if (startMessage.taskName === "child") require("node:fs").writeFileSync(${loaderRan}, "");
${loadingAnchor}`,
            );
            const endedAnchor = `      TaskFiberEnded: (ended) =>
        keepStackFramesOf(ended.taskName, ended.result).pipe(`;
            yield* editOnce(
              `${engine}/src/lib/main-thread/lib/run-tasks-on-workers/internal/handle-worker-events.ts`,
              endedAnchor,
              `      TaskFiberEnded: (ended) =>
        Effect.sync(() => {
          if (ended.taskName === "child") require("node:fs").appendFileSync(${endedEvents}, "TaskFiberEnded\\n");
        }).pipe(Effect.andThen(keepStackFramesOf(ended.taskName, ended.result))).pipe(`,
            );
          }),
        { stoppedBy: "Ctrl-C", cleanupAwaitsFile: "child-start-replied" },
      );
      expect(yield* exists(`${held.directory}/child-start-replied`), held.standardError).toBe(true);
      expect(yield* exists(`${held.directory}/child-loader-ran`), held.standardError).toBe(false);
      expect(yield* read(`${held.directory}/child-ended-events`), held.standardError).toBe(
        "TaskFiberEnded\n",
      );
    }),
  ),
  "20 seconds",
);

export const setupLimitAfterTheWorkerSelectionLetsTheRequesterCleanUp = makeTest(
  "a setup limit that passes after the real worker pool selects a parent task's worker and before its start is handed off ends that task at once, so its requester's 2s cleanup on the same worker finishes and the run fails with TaskSetupTimedOut",
  Effect.scoped(
    runStoppedWhileChildIsHeld(holdAfterTheWorkerSelection, {
      stoppedBy: "setup limit",
      cleanupAwaitsFile: null,
    }),
  ),
  "20 seconds",
);

export const setupLimitWhileTheStartIsNeverPostedLetsTheRequesterCleanUp = makeTest(
  "a setup limit that passes while the real worker pool holds a parent task's start and never posts it ends that task when its worker answers the stop, so its requester's 2s cleanup on the same worker finishes and the run fails with TaskSetupTimedOut",
  Effect.scoped(
    runStoppedWhileChildIsHeld(holdTheStartForever, {
      stoppedBy: "setup limit",
      cleanupAwaitsFile: null,
    }),
  ),
  "20 seconds",
);

const SMALLEST_OPERATION_BUDGET = 3;

const LARGEST_OPERATION_BUDGET = 15;

const runStoppedAsTheChildIsAssigned = (budget: number) =>
  Effect.gen(function* () {
    const { engine, project } = yield* makeRequesterProject(null);
    const forkSetup = "Effect.runForkWith(context)(restore(setup), { uninterruptible: true }),";
    yield* editOnce(
      `${engine}/src/lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/make-task-setup-clock.ts`,
      forkSetup,
      `Effect.runForkWith(context)(Effect.provideService(restore(setup), require("effect/Scheduler").MaxOpsBeforeYield, ${budget}), { uninterruptible: true }),`,
    );
    yield* wrapTheAssignment(
      engine,
      `(record) => (selectedWorkerId) => record(selectedWorkerId).pipe(Effect.tap(() => taskName === "child" ? Effect.forkDetach(StopState.use((stopState) => stopState.requestStop("SIGINT"))) : Effect.void))`,
    );
    const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
    const traces = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
    return {
      budget,
      exitCode: ran.exitCode,
      cleanupNotStarted: ran.standardError.includes("TaskCleanupNotStarted"),
      mentionsTermination: ran.standardError.includes("terminated"),
      tracedTerminations: traces.flatMap((trace) =>
        trace.spans
          .filter((span) => readAttribute(span.attributes, "error.type") === "WorkerTerminated")
          .map((span) => span.name),
      ),
      childRan: yield* exists(`${project.directory}/child-ran`),
      mainCleaned: yield* exists(`${project.directory}/main-cleaned`),
    };
  });

export const stopRequestedAsAParentTaskIsAssignedLetsTheRequesterCleanUp = makeTest(
  "a stop requested as the real worker pool assigns a parent task, with 3 to 15 operations between yields in its setup, never runs that task's body and never terminates the worker in its output or trace, so its requester's 2s cleanup on the same worker finishes and the run exits 130",
  Effect.scoped(
    Effect.gen(function* () {
      const budgets = Array.from(
        { length: LARGEST_OPERATION_BUDGET - SMALLEST_OPERATION_BUDGET + 1 },
        (_unused, index) => SMALLEST_OPERATION_BUDGET + index,
      );
      const results = yield* Effect.forEach(budgets, runStoppedAsTheChildIsAssigned);
      expect(results).toEqual(
        budgets.map((budget) => ({
          budget,
          exitCode: EXIT_CODE_AFTER_SIGINT,
          cleanupNotStarted: false,
          mentionsTermination: false,
          tracedTerminations: [],
          childRan: false,
          mainCleaned: true,
        })),
      );
    }),
  ),
  "120 seconds",
);

export const engineEditsRefuseARepeatedAnchor = makeTest(
  "an engine edit whose anchor appears twice in the file fails with RepeatedText and leaves the file as it was",
  Effect.scoped(
    Effect.gen(function* () {
      const file = `${yield* makeScratchDirectory}/engine.ts`;
      yield* write(file, "anchor\nanchor\n");
      const failure = yield* failureAsValue(editOnce(file, "anchor", "edited"));
      expect(failure._tag).toBe("RepeatedText");
      expect(yield* read(file)).toBe("anchor\nanchor\n");
    }),
  ),
);
