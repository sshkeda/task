import { expect } from "bun:test";

import { Deferred, Effect, Exit, Ref, Schema } from "effect";

import {
  acquireOrJoin,
  joinedWithoutConflict,
} from "../../../../src/lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/run-requested-tasks.ts";
import { encodeJson } from "../../../shared/encode-json.ts";
import { FAKE_SERVICES_FILE } from "../../../shared/fake-worker-pools-and-process-groups.ts";
import { REPOSITORY_DIRECTORY } from "../../../shared/find-repository-directory.ts";
import { makeProject } from "../../../shared/make-projects.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { runTaskProcess } from "../../../shared/run-task-processes.ts";

const claimShared = (
  taskResults: Parameters<typeof acquireOrJoin<string, never, never>>[0],
  start: (resultDeferred: Deferred.Deferred<string>) => Effect.Effect<void>,
) =>
  joinedWithoutConflict(
    acquireOrJoin(
      taskResults,
      "shared",
      () => ({
        filePath: null,
        discovered: undefined,
        discoveredDefinition: null,
        requestedDefinition: null,
        refusal: null,
      }),
      start,
    ),
  );

export const awaitedAtTheSameMoment = makeTest(
  "two tasks that await one task at the same moment start it once and share its result, even when starting it yields",
  Effect.gen(function* () {
    const taskResults: Parameters<typeof acquireOrJoin<string, never, never>>[0] = new Map();
    const startCount = yield* Ref.make(0);
    const start = (resultDeferred: Deferred.Deferred<string>) =>
      Ref.update(startCount, (count) => count + 1).pipe(
        Effect.andThen(Effect.yieldNow),
        Effect.andThen(Deferred.succeed(resultDeferred, "shared ran")),
        Effect.asVoid,
      );
    const [left, right] = yield* Effect.all(
      [claimShared(taskResults, start), claimShared(taskResults, start)],
      { concurrency: "unbounded" },
    );
    expect(left).toBe(right);
    expect(yield* Ref.get(startCount)).toBe(1);
    expect(yield* Deferred.await(left)).toBe("shared ran");
  }),
);

export const requesterCancelledWhileStarting = makeTest(
  "a requester cancelled while it starts a task still starts it, so a later requester gets that task's result",
  Effect.gen(function* () {
    const taskResults: Parameters<typeof acquireOrJoin<string, never, never>>[0] = new Map();
    const startCount = yield* Ref.make(0);
    const starting = yield* Deferred.make<void>();
    const start = (resultDeferred: Deferred.Deferred<string>) =>
      Ref.update(startCount, (count) => count + 1).pipe(
        Effect.andThen(Deferred.done(starting, Exit.void)),
        Effect.andThen(Effect.yieldNow),
        Effect.andThen(Deferred.succeed(resultDeferred, "shared ran")),
        Effect.asVoid,
      );
    yield* claimShared(taskResults, start).pipe(Effect.raceFirst(Deferred.await(starting)));
    const later = yield* claimShared(taskResults, start);
    expect(yield* Deferred.isDone(later)).toBe(true);
    expect(yield* Deferred.await(later)).toBe("shared ran");
    expect(yield* Ref.get(startCount)).toBe(1);
  }),
);

const SMALLEST_OPERATION_BUDGET = 3;

const LARGEST_OPERATION_BUDGET = 15;

const EVERY_BUDGET_COUNT = LARGEST_OPERATION_BUDGET - SMALLEST_OPERATION_BUDGET + 1;

const SECOND_WORKER_ID = 2;

const RequestedTogether = Schema.Array(
  Schema.Struct({
    budget: Schema.Int,
    exits: Schema.Array(Schema.String),
    violations: Schema.Array(Schema.String),
    runCount: Schema.Int,
    awaitedAfterEachRequestEnded: Schema.Array(Schema.Array(Schema.String)),
    refusedAfterClaim: Schema.Boolean,
    firstFailure: Schema.optionalKey(Schema.NullOr(Schema.String)),
  }),
);

const atEveryBudget = (outcome: {
  readonly exits: readonly string[];
  readonly violations: readonly string[];
  readonly runCount: number;
  readonly awaitedAfterEachRequestEnded: readonly (readonly string[])[];
  readonly firstFailure?: string;
}) =>
  Array.from(
    { length: LARGEST_OPERATION_BUDGET - SMALLEST_OPERATION_BUDGET + 1 },
    (_unused, index) => ({
      budget: SMALLEST_OPERATION_BUDGET + index,
      ...outcome,
    }),
  );

const SETUP_LIMIT_OF_THE_REQUESTS_MILLISECONDS = 5000;

const SETUP_LIMIT_AFTER_THE_MODULE_HANGS_MILLISECONDS = 100;

const HANG_MARKER = "second-reached-its-hang";

const requestCheckFromTwoWorkersTogether = (
  leftFile: string,
  rightFile: string,
  secondFilePrelude = "",
  setupLimitMilliseconds = SETUP_LIMIT_OF_THE_REQUESTS_MILLISECONDS,
  hangMarker = "",
) =>
  Effect.gen(function* () {
    const repository = yield* REPOSITORY_DIRECTORY;
    const files = [
      "lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/run-requested-tasks.ts",
      "lib/main-thread/lib/run-tasks-on-workers/shared/define-task-run-state.ts",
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
    const fakes = yield* encodeJson(FAKE_SERVICES_FILE);
    const encodedLeftFile = yield* encodeJson(leftFile);
    const encodedRightFile = yield* encodeJson(rightFile);
    const encodedHangMarker = yield* encodeJson(hangMarker);
    const project = yield* makeProject({
      "first.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("first ran") });`,
      "second.ts": `${secondFilePrelude}import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", run: Effect.log("second ran") });`,
      "drive.ts": `import { existsSync } from "node:fs";
import { basename } from "node:path";
import { Cause, Deferred, Duration, Effect, Exit, FiberSet, Queue } from "effect";
import { MaxOpsBeforeYield } from "effect/Scheduler";
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import * as BunStdio from "@effect/platform-bun/BunStdio";
import { runRequestedDependencyTask } from ${source("lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/run-requested-tasks.ts")};
import { makeTaskRunsState } from ${source("lib/main-thread/lib/run-tasks-on-workers/shared/define-task-run-state.ts")};
import { RunRootTaskConfig } from ${source("lib/main-thread/shared/provide-run-root-task-config.ts")};
import { StopState, StopStateLive } from ${source("lib/main-thread/shared/provide-stop-state.ts")};
import { WorkerPool } from ${source("lib/main-thread/shared/provide-worker-pool.ts")};
import { TaskOutputFiles, makeTaskOutputFiles } from ${source("lib/main-thread/shared/write-task-output-files.ts")};
import { makeUnusedWorkerPool } from ${fakes};
import { standardErrorLinesDeferred } from ${source("shared/print-to-standard-error.ts")};
import { startTaskSpan } from ${source("shared/task-spans.ts")};

const request = (taskName, file) => ({
  taskName,
  dependencyTaskName: "check",
  dependencyTaskFilePath: process.cwd() + "/" + file,
  dependencyTaskMadeInBody: null,
  dependencyTaskDefinition: null,
  dependencyUsesParentWorker: false,
  dependencyRequestId: 0,
});
const describeExit = (exit) => {
  if (Exit.isSuccess(exit)) return "succeeded";
  if (Cause.hasInterruptsOnly(exit.cause)) return "interrupted";
  const squashed = Cause.squash(exit.cause);
  return squashed._tag ?? String(squashed);
};
const program = Effect.gen(function* () {
  const lines = yield* Queue.unbounded();
  yield* Deferred.succeed(standardErrorLinesDeferred, lines);
  const taskOutputFiles = yield* makeTaskOutputFiles({ runDirectoryPath: process.cwd() + "/run", isRunDirectoryWritable: true, hasStopSignal: Effect.succeed(false) });
  const outcomes = [];
  if (${encodedHangMarker} !== "") {
    void import(process.cwd() + "/second.ts");
    yield* Effect.callback((resume) => {
      const interval = setInterval(() => { if (existsSync(${encodedHangMarker})) { clearInterval(interval); resume(Effect.void); } }, 10);
      return Effect.sync(() => clearInterval(interval));
    });
  }
  for (let budget = ${SMALLEST_OPERATION_BUDGET}; budget <= ${LARGEST_OPERATION_BUDGET}; budget++) {
  yield* Effect.gen(function* () {
    const closedTaskFibers = yield* Effect.scoped(FiberSet.make());
    const taskRunsState = { ...(yield* makeTaskRunsState), taskFibers: closedTaskFibers };
    for (const requestingTaskName of ["left", "right"]) {
      taskRunsState.createRecord(requestingTaskName, yield* startTaskSpan("task", requestingTaskName, { parent: null }));
    }
    const taskResults = new Map();
    const handled = yield* Effect.all(
      [request("left", ${encodedLeftFile}), request("right", ${encodedRightFile})].map((requested) =>
        runRequestedDependencyTask(taskRunsState, taskResults, requested, 1),
      ),
      { concurrency: "unbounded" },
    ).pipe(Effect.provideService(MaxOpsBeforeYield, budget));
    const exits = yield* Effect.forEach(handled, (requestHandled) => Effect.exit(requestHandled.awaitResult));
    const refusedAfterClaim = handled.some((requestHandled, index) => describeExit(exits[index]) === "AwaitedTaskFailed" && requestHandled.endRequest !== undefined);
    for (const requestHandled of handled) {
      requestHandled.endRequest?.();
    }
    const outcome = yield* (yield* StopState).outcome;
    outcomes.push({
      budget,
      exits: exits.map(describeExit),
      violations: (outcome?.violations ?? []).map((violation) => violation._tag + " " + basename(violation.location)),
      runCount: taskRunsState.runsByTaskName.size - 2,
      awaitedAfterEachRequestEnded: ["left", "right"].map((requestingTaskName) => [...taskRunsState.runsByTaskName.get(requestingTaskName).awaitedTaskNames]),
      refusedAfterClaim,
      ...(${encodedHangMarker} === "" ? {} : { firstFailure: outcome === null ? null : outcome._tag + " " + outcome.taskName }),
    });
  }).pipe(Effect.provideService(TaskOutputFiles, taskOutputFiles), Effect.provide(StopStateLive));
  }
  console.log(JSON.stringify(outcomes));
}).pipe(
  Effect.withSpan("run"),
  Effect.scoped,
  Effect.provideService(WorkerPool, makeUnusedWorkerPool()),
  Effect.provideService(RunRootTaskConfig, { runStartedAtMilliseconds: Date.now(), rootTaskName: "main", setupLimit: Duration.millis(${String(setupLimitMilliseconds)}) }),
  Effect.provide([BunFileSystem.layer, BunPath.layer, BunStdio.layer]),
);
await Effect.runPromise(program);
`,
      "run/.keep": "",
    });
    const ran = yield* runTaskProcess(project, "drive.ts");
    expect(ran.exitCode, ran.standardError).toBe(0);
    return yield* Schema.decodeEffect(Schema.fromJsonString(RequestedTogether))(
      ran.standardOutput.trimEnd().split("\n").at(-1) ?? "",
    );
  });

const withoutRefusalPath = (outcomes: typeof RequestedTogether.Type) =>
  outcomes.map(({ refusedAfterClaim: _refusedAfterClaim, ...outcome }) => outcome);

const budgetsRefusedAfterClaim = (outcomes: typeof RequestedTogether.Type) =>
  outcomes.filter((outcome) => outcome.refusedAfterClaim).map((outcome) => outcome.budget);

export const sameNameFromTwoFilesRequestedTogether = makeTest(
  "two requests for one task name from two files, handled together with 3 to 15 operations between yields, end in TaskMadeMoreThanOnce naming both files instead of the second sharing the first's run, in either order, with each request's dependency removed when it ends, and at least one budget refuses the second after it reached the first's claim",
  Effect.scoped(
    Effect.gen(function* () {
      for (const [winnerFile, loserFile] of [
        ["first.ts", "second.ts"],
        ["second.ts", "first.ts"],
      ] as const) {
        const outcomes = yield* requestCheckFromTwoWorkersTogether(winnerFile, loserFile);
        expect(withoutRefusalPath(outcomes)).toEqual(
          atEveryBudget({
            exits: ["interrupted", "AwaitedTaskFailed"],
            violations: [`TaskMadeMoreThanOnce ${winnerFile}`, `TaskMadeMoreThanOnce ${loserFile}`],
            runCount: 1,
            awaitedAfterEachRequestEnded: [[], []],
          }),
        );
        expect(budgetsRefusedAfterClaim(outcomes)).not.toEqual([]);
      }
    }),
  ),
);

export const sameFileRequestedTogetherSharesOneRun = makeTest(
  "two requests for one task name from one file, handled together with 3 to 15 operations between yields, share one run of that task",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckFromTwoWorkersTogether("first.ts", "first.ts");
      expect(withoutRefusalPath(outcomes)).toEqual(
        atEveryBudget({
          exits: ["interrupted", "interrupted"],
          violations: [],
          runCount: 1,
          awaitedAfterEachRequestEnded: [[], []],
        }),
      );
      expect(budgetsRefusedAfterClaim(outcomes)).toEqual([]);
    }),
  ),
);

export const secondFileHangingOnTheMainThreadRequestedTogether = makeTest(
  "two requests for one task name from two files, handled together with 3 to 15 operations between yields, refuse the second and fail the run with TaskSetupTimedOut when its file has already reached a hang on the main thread, and at least one budget refuses it after it reached the first's claim",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckFromTwoWorkersTogether(
        "first.ts",
        "second.ts",
        `import { writeFileSync } from "node:fs";\nwriteFileSync("${HANG_MARKER}", "");\nawait new Promise(() => {});\n`,
        SETUP_LIMIT_AFTER_THE_MODULE_HANGS_MILLISECONDS,
        HANG_MARKER,
      );
      expect(withoutRefusalPath(outcomes)).toEqual(
        atEveryBudget({
          exits: ["interrupted", "AwaitedTaskFailed"],
          violations: [],
          runCount: 1,
          awaitedAfterEachRequestEnded: [[], []],
          firstFailure: "TaskSetupTimedOut right",
        }),
      );
      expect(budgetsRefusedAfterClaim(outcomes)).not.toEqual([]);
    }),
  ),
  "30 seconds",
);

const SECOND_FILE_THAT_THROWS_ON_THE_MAIN_THREAD = `throw new Error("second refuses the main thread");\n`;

export const secondFileThrowingWithoutDefinitionsRequestedTogether = makeTest(
  "two requests for one task name from two files that carry no definition file, handled together with 3 to 15 operations between yields, load the second file on the main thread and fail the second request with its exception",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckFromTwoWorkersTogether(
        "first.ts",
        "second.ts",
        SECOND_FILE_THAT_THROWS_ON_THE_MAIN_THREAD,
      );
      expect(withoutRefusalPath(outcomes)).toEqual(
        atEveryBudget({
          exits: ["interrupted", "Error: second refuses the main thread"],
          violations: [],
          runCount: 1,
          awaitedAfterEachRequestEnded: [[], []],
        }),
      );
    }),
  ),
);

const RequestedWithDefinitions = Schema.Array(
  Schema.Struct({
    budget: Schema.Int,
    exits: Schema.Array(Schema.String),
    errorLines: Schema.Array(Schema.String),
    claimCount: Schema.Int,
    expectedFile: Schema.NullOr(Schema.String),
    reservedWorkerIds: Schema.Array(Schema.Int),
    selectedWorkers: Schema.Array(
      Schema.Struct({ requiredWorkerId: Schema.NullOr(Schema.Int), isIsolated: Schema.Boolean }),
    ),
    startedFiles: Schema.Array(Schema.Array(Schema.NullOr(Schema.String))),
    filesMadeOnMainThread: Schema.Array(Schema.String),
    awaitedAfterEachRequestEnded: Schema.Array(Schema.Array(Schema.String)),
  }),
);

const madeCheckSource = (budget: number, ranText: string) => `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
await Reflect.get(globalThis, "lateImportReleased");
export const check = Task.make({ name: "check-${String(budget)}", run: Effect.log("${ranText}") });`;

const requestCheckWithDefinitionsTogether = (
  requests: string,
  replies:
    | "awaited after the late import ends before the second"
    | "awaited after the late import ends inside the second"
    | "awaited"
    | "cancelled" = "awaited",
) =>
  Effect.gen(function* () {
    const repository = yield* REPOSITORY_DIRECTORY;
    const files = [
      "lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/run-requested-tasks.ts",
      "lib/main-thread/lib/run-tasks-on-workers/shared/define-task-run-state.ts",
      "lib/main-thread/shared/provide-run-root-task-config.ts",
      "lib/main-thread/shared/provide-stop-state.ts",
      "lib/main-thread/shared/provide-worker-pool.ts",
      "lib/main-thread/shared/write-task-output-files.ts",
      "shared/print-to-standard-error.ts",
      "shared/record-tasks-made.ts",
      "shared/start-directory-path.ts",
      "shared/task-spans.ts",
    ] as const;
    const encodedPaths = new Map<string, string>();
    for (const file of files) {
      encodedPaths.set(file, yield* encodeJson(`${repository}/src/${file}`));
    }
    const source = (file: (typeof files)[number]) => encodedPaths.get(file) ?? "";
    const fakes = yield* encodeJson(FAKE_SERVICES_FILE);
    const budgetFiles: Record<string, string> = {};
    for (const budget of Array.from(
      { length: EVERY_BUDGET_COUNT },
      (_unused, index) => SMALLEST_OPERATION_BUDGET + index,
    )) {
      for (const name of ["first", "second", "third"]) {
        budgetFiles[`${String(budget)}/${name}.ts`] = madeCheckSource(budget, `${name} ran`);
      }
    }
    const project = yield* makeProject({
      ...budgetFiles,
      "drive.ts": `import { basename } from "node:path";
import { Cause, Clock, Deferred, Duration, Effect, Exit, FiberSet, Queue } from "effect";
import { MaxOpsBeforeYield } from "effect/Scheduler";
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import * as BunStdio from "@effect/platform-bun/BunStdio";
import { runRequestedDependencyTask } from ${source("lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/run-requested-tasks.ts")};
import { makeTaskRunsState } from ${source("lib/main-thread/lib/run-tasks-on-workers/shared/define-task-run-state.ts")};
import { RunRootTaskConfig } from ${source("lib/main-thread/shared/provide-run-root-task-config.ts")};
import { StopState, StopStateLive } from ${source("lib/main-thread/shared/provide-stop-state.ts")};
import { WorkerPool } from ${source("lib/main-thread/shared/provide-worker-pool.ts")};
import { TaskOutputFiles, makeTaskOutputFiles } from ${source("lib/main-thread/shared/write-task-output-files.ts")};
import { makeRecordingWorkerPool } from ${fakes};
import { standardErrorLinesDeferred } from ${source("shared/print-to-standard-error.ts")};
import { listTasksMadeWithName } from ${source("shared/record-tasks-made.ts")};
import { setStartDirectoryPath } from ${source("shared/start-directory-path.ts")};
import { startTaskSpan } from ${source("shared/task-spans.ts")};

const isLateImportHeld = ${String(replies.startsWith("awaited after"))};
const isLateImportEndedFirst = ${String(replies === "awaited after the late import ends before the second")};
const NO_OPTIONS = { timeout: { _tag: "Valid", duration: null }, cleanup: { _tag: "Valid", duration: null }, worker: null, unknownOptionNames: [] };
const late = (taskName, file, workerId) => (budget) => {
  const path = process.cwd() + "/" + budget + "/" + file;
  return { workerId, requested: { taskName, dependencyTaskName: "check-" + budget, dependencyTaskFilePath: path, dependencyTaskMadeInBody: null, dependencyTaskDefinition: { file: path, location: path + ":3:27" }, dependencyUsesParentWorker: false, dependencyRequestId: 0 } };
};
const inBody = (taskName, file, worker, workerId) => (budget) => {
  const path = process.cwd() + "/" + budget + "/" + file;
  return { workerId, requested: { taskName, dependencyTaskName: "check-" + budget, dependencyTaskFilePath: null, dependencyTaskMadeInBody: { locations: [path + ":9:9"], options: { ...NO_OPTIONS, worker } }, dependencyTaskDefinition: { file: path, location: path + ":9:9" }, dependencyUsesParentWorker: worker === "parent", dependencyRequestId: 0 } };
};
const inBodyOfUnknownFile = (taskName, file, worker, workerId) => (budget) => {
  const request = inBody(taskName, file, worker, workerId)(budget);
  return { workerId, requested: { ...request.requested, dependencyTaskDefinition: null } };
};
const throughHelper = (taskName, file, workerId) => (budget) => {
  const request = late(taskName, file, workerId)(budget);
  const helper = process.cwd() + "/node_modules/helper/index.ts";
  return { workerId, requested: { ...request.requested, dependencyTaskDefinition: { file: helper, location: request.requested.dependencyTaskFilePath + ":4:27" } } };
};
const describeExit = (exit) => {
  if (Exit.isSuccess(exit)) return "succeeded";
  if (Cause.hasInterruptsOnly(exit.cause)) return "interrupted";
  return Cause.squash(exit.cause)._tag;
};
const program = Effect.gen(function* () {
  yield* setStartDirectoryPath(process.cwd());
  const lines = yield* Queue.unbounded();
  yield* Deferred.succeed(standardErrorLinesDeferred, lines);
  const taskOutputFiles = yield* makeTaskOutputFiles({ runDirectoryPath: process.cwd() + "/run", isRunDirectoryWritable: true, hasStopSignal: Effect.succeed(false) });
  const outcomes = [];
  for (let budget = ${SMALLEST_OPERATION_BUDGET}; budget <= ${LARGEST_OPERATION_BUDGET}; budget++) {
    const taskName = "check-" + budget;
    const requests = ${requests}.map((request) => request(budget));
    const seen = { reservedWorkerIds: [], selectedWorkers: [], startedFiles: [] };
    const started = yield* Deferred.make();
    const lateImport = Promise.withResolvers();
    globalThis.lateImportReleased = lateImport.promise;
    if (!isLateImportHeld) lateImport.resolve();
    const workerPool = makeRecordingWorkerPool({
      reserved: (workerId) => {
        seen.reservedWorkerIds.push(workerId);
      },
      selected: (requiredWorkerId, isIsolated) => {
        seen.selectedWorkers.push({ requiredWorkerId, isIsolated });
      },
      started: (start) =>
        Effect.sync(() => seen.startedFiles.push([basename(start.taskFilePath), start.taskDefinitionFile === null ? null : basename(start.taskDefinitionFile)])).pipe(
          Effect.andThen(Deferred.succeed(started, undefined)),
        ),
    });
    yield* Effect.scoped(Effect.gen(function* () {
      const taskFibers = yield* FiberSet.make();
      const taskRunsState = { ...(yield* makeTaskRunsState), taskFibers };
      for (const { workerId, requested } of requests) {
        taskRunsState.createRecord(requested.taskName, yield* startTaskSpan("task", requested.taskName, { parent: null }));
        yield* taskRunsState.recordWorkerAssignment(requested.taskName, workerId);
      }
      const taskResults = new Map();
      const handle = ({ workerId, requested }) =>
        runRequestedDependencyTask(taskRunsState, taskResults, requested, workerId).pipe(
          Effect.catch((error) => Effect.succeed({ awaitResult: Effect.fail(error) })),
        );
      const clock = yield* Clock.Clock;
      const endingLateImport = Effect.sync(() => lateImport.resolve()).pipe(Effect.andThen(Deferred.await(started)), Effect.andThen(clock.currentTimeNanos));
      const handled = yield* (isLateImportHeld
        ? Effect.all([handle(requests[0]), isLateImportEndedFirst ? endingLateImport.pipe(Effect.andThen(handle(requests[1]))) : handle(requests[1]).pipe(Effect.provideService(Clock.Clock, { ...clock, currentTimeNanos: endingLateImport }))])
        : Effect.all(requests.map(handle), { concurrency: "unbounded" })
      ).pipe(Effect.provideService(MaxOpsBeforeYield, budget));
      yield* Deferred.await(started);
      yield* FiberSet.clear(taskFibers);
      const exits = ${String(replies === "cancelled")}
        ? handled.map(() => "cancelled")
        : (yield* Effect.forEach(handled, (requestHandled) => Effect.exit(requestHandled.awaitResult))).map(describeExit);
      for (const requestHandled of handled) {
        requestHandled.endRequest?.();
      }
      const claim = taskResults.get(taskName);
      outcomes.push({
        budget,
        exits,
        errorLines: (yield* Queue.clear(lines))
          .flatMap((line) => line.output.text.split("\\n"))
          .filter((text) => text.startsWith("error: "))
          .map((text) => text.replaceAll(budget + "/", "").replaceAll(taskName + "]", "check]")),
        claimCount: taskResults.size,
        expectedFile: claim?.expected == null ? null : basename(claim.expected.file),
        ...seen,
        filesMadeOnMainThread: listTasksMadeWithName(taskName).map((made) => basename(made.definitionFile)),
        awaitedAfterEachRequestEnded: requests.map(({ requested }) => [...taskRunsState.runsByTaskName.get(requested.taskName).awaitedTaskNames]),
      });
    })).pipe(Effect.provideService(WorkerPool, workerPool), Effect.provideService(TaskOutputFiles, taskOutputFiles), Effect.provide(StopStateLive));
  }
  console.log(JSON.stringify(outcomes));
}).pipe(
  Effect.withSpan("run"),
  Effect.scoped,
  Effect.provideService(RunRootTaskConfig, { runStartedAtMilliseconds: Date.now(), rootTaskName: "main", rootTaskFilePath: process.cwd() + "/drive.ts", rootTaskPackageJsonDirectoryPath: process.cwd(), setupLimit: Duration.millis(${String(SETUP_LIMIT_OF_THE_REQUESTS_MILLISECONDS)}) }),
  Effect.provide([BunFileSystem.layer, BunPath.layer, BunStdio.layer]),
);
await Effect.runPromise(program);
`,
      "run/.keep": "",
    });
    const ran = yield* runTaskProcess(project, "drive.ts");
    expect(ran.exitCode, ran.standardError).toBe(0);
    const outcomes = yield* Schema.decodeEffect(Schema.fromJsonString(RequestedWithDefinitions))(
      ran.standardOutput.trimEnd().split("\n").at(-1) ?? "",
    );
    return outcomes.map(({ budget: _budget, ...outcome }) => outcome);
  });

const atEveryBudgetWithDefinitions = (
  outcome: Effect.Success<ReturnType<typeof requestCheckWithDefinitionsTogether>>[number],
) => Array.from({ length: EVERY_BUDGET_COUNT }, () => outcome);

const madeInTwoFilesLine = (location: string, firstFile: string, secondFile: string) =>
  `error: ${location}: TaskMadeInTwoFiles: Task found the task [check] made in ${firstFile} and in ${secondFile}; give each task name one file`;

const lateRequestWins = (
  exits: readonly string[],
  lateFile: string,
  errorLines: readonly string[],
): Effect.Success<ReturnType<typeof requestCheckWithDefinitionsTogether>>[number] => ({
  exits,
  errorLines,
  claimCount: 1,
  expectedFile: lateFile,
  reservedWorkerIds: [],
  selectedWorkers: [{ requiredWorkerId: null, isIsolated: false }],
  startedFiles: [[lateFile, lateFile]],
  filesMadeOnMainThread: [lateFile],
  awaitedAfterEachRequestEnded: exits.map(() => []),
});

const bodyRequestWins = (
  exits: readonly string[],
  bodyFile: string,
  workerId: number,
  reservedWorkerIds: readonly number[],
  errorLines: readonly string[],
): Effect.Success<ReturnType<typeof requestCheckWithDefinitionsTogether>>[number] => ({
  exits,
  errorLines,
  claimCount: 1,
  expectedFile: bodyFile,
  reservedWorkerIds,
  selectedWorkers: [{ requiredWorkerId: workerId, isIsolated: false }],
  startedFiles: [[bodyFile, bodyFile]],
  filesMadeOnMainThread: [],
  awaitedAfterEachRequestEnded: exits.map(() => []),
});

const LEFT_WINS = ["interrupted", "AwaitedTaskFailed"] as const;

const RIGHT_WINS = ["AwaitedTaskFailed", "interrupted"] as const;

const BOTH_SHARE = ["interrupted", "interrupted"] as const;

const BODY_REFUSED_AFTER_LATE_CLAIM = [
  "error: first.ts:3:27: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
  "error: first.ts:9:9: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
] as const;

const MADE_IN_BODY_AND_LATE_FILE_LINES = {
  bodyRefused: [madeInTwoFilesLine("main.ts:9:9", "first.ts", "main.ts")],
  lateRefused: [madeInTwoFilesLine("first.ts:3:27", "first.ts", "main.ts")],
} as const;

export const twoKnownFilesRequestedTogether = makeTest(
  "two requests for one task name from two known files, handled together with 3 to 15 operations between yields, refuse the second with one TaskMadeInTwoFiles line without loading its file, in either order, and the first runs from its own file with no worker reserved and no dependency left",
  Effect.scoped(
    Effect.gen(function* () {
      for (const [winnerFile, loserFile] of [
        ["first.ts", "second.ts"],
        ["second.ts", "first.ts"],
      ] as const) {
        const outcomes = yield* requestCheckWithDefinitionsTogether(
          `[late("left", "${winnerFile}", 1), late("right", "${loserFile}", 2)]`,
        );
        expect(outcomes).toEqual(
          atEveryBudgetWithDefinitions(
            lateRequestWins(LEFT_WINS, winnerFile, [
              madeInTwoFilesLine(`${loserFile}:3:27`, "first.ts", "second.ts"),
            ]),
          ),
        );
      }
    }),
  ),
);

export const cancelledRefusalRequestedTogether = makeTest(
  "two requests for one task name from two known files, handled together with 3 to 15 operations between yields, print the second's TaskMadeInTwoFiles line when it is refused even if both replies are cancelled before they are awaited",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckWithDefinitionsTogether(
        `[late("left", "first.ts", 1), late("right", "second.ts", 2)]`,
        "cancelled",
      );
      expect(outcomes).toEqual(
        atEveryBudgetWithDefinitions(
          lateRequestWins(["cancelled", "cancelled"], "first.ts", [
            madeInTwoFilesLine("second.ts:3:27", "first.ts", "second.ts"),
          ]),
        ),
      );
    }),
  ),
);

export const lateImportEndingInsideABodyRequestOfItsFile = makeTest(
  "a request for a task from a late file and then a request for a task of that name that a body made from that file, handled with 3 to 15 operations between yields while the late file finishes loading on the main thread between the second request's checks and its claim, refuse the second with one TaskMadeMoreThanOnce line per Task.make() call, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckWithDefinitionsTogether(
        `[late("left", "first.ts", 1), inBody("right", "first.ts", "parent", 2)]`,
        "awaited after the late import ends inside the second",
      );
      expect(outcomes).toEqual(
        atEveryBudgetWithDefinitions(
          lateRequestWins(LEFT_WINS, "first.ts", BODY_REFUSED_AFTER_LATE_CLAIM),
        ),
      );
    }),
  ),
);

export const lateImportEndedBeforeABodyRequestOfItsFile = makeTest(
  "a request for a task from a late file and then a request for a task of that name that a body made from that file, handled with 3 to 15 operations between yields after the late file finished loading on the main thread, refuse the second with one TaskMadeMoreThanOnce line per Task.make() call, as in 3.1.0",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckWithDefinitionsTogether(
        `[late("left", "first.ts", 1), inBody("right", "first.ts", "parent", 2)]`,
        "awaited after the late import ends before the second",
      );
      expect(outcomes).toEqual(
        atEveryBudgetWithDefinitions(
          lateRequestWins(LEFT_WINS, "first.ts", BODY_REFUSED_AFTER_LATE_CLAIM),
        ),
      );
    }),
  ),
);

export const lateImportEndingInsideABodyRequestOfAnUnknownFile = makeTest(
  "a request for a task from a late file and then a request for a task of that name that a body made in a file it could not name, handled with 3 to 15 operations between yields while the late file finishes loading between the second request's checks and its claim, still refuse the second with one TaskMadeMoreThanOnce line per Task.make() call",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckWithDefinitionsTogether(
        `[late("left", "first.ts", 1), inBodyOfUnknownFile("right", "first.ts", "parent", 2)]`,
        "awaited after the late import ends inside the second",
      );
      expect(outcomes).toEqual(
        atEveryBudgetWithDefinitions(
          lateRequestWins(LEFT_WINS, "first.ts", [
            "error: first.ts:4:27: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
            "error: first.ts:9:9: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make",
          ]),
        ),
      );
    }),
  ),
);

export const oneLinePerFilePairRequestedTogether = makeTest(
  "requests for one task name from a first, a second, the second again and a third known file, handled together with 3 to 15 operations between yields, print one TaskMadeInTwoFiles line for each pair of files and refuse every request after the first",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckWithDefinitionsTogether(
        `[late("left", "first.ts", 1), late("right", "second.ts", 2), late("again", "second.ts", 3), late("other", "third.ts", 4)]`,
      );
      expect(outcomes).toEqual(
        atEveryBudgetWithDefinitions(
          lateRequestWins(
            ["interrupted", "AwaitedTaskFailed", "AwaitedTaskFailed", "AwaitedTaskFailed"],
            "first.ts",
            [
              madeInTwoFilesLine("second.ts:3:27", "first.ts", "second.ts"),
              madeInTwoFilesLine("third.ts:3:27", "first.ts", "third.ts"),
            ],
          ),
        ),
      );
    }),
  ),
);

export const oneKnownFileRequestedTogether = makeTest(
  "two requests for one task name from one known file, handled together with 3 to 15 operations between yields, share one run of that file's task",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckWithDefinitionsTogether(
        `[late("left", "first.ts", 1), late("right", "first.ts", 2)]`,
      );
      expect(outcomes).toEqual(
        atEveryBudgetWithDefinitions(lateRequestWins(BOTH_SHARE, "first.ts", [])),
      );
    }),
  ),
);

const madeMoreThanOnceAt = (location: string) =>
  `error: ${location}: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make`;

export const twoFilesThroughOneHelperRequestedTogether = makeTest(
  "two requests for one task name from two files that one package helper made it for, handled together with 3 to 15 operations between yields, refuse the second with one TaskMadeMoreThanOnce line per file once the main thread has loaded both, in either order, instead of the second sharing the first's run",
  Effect.scoped(
    Effect.gen(function* () {
      for (const [winnerFile, loserFile] of [
        ["first.ts", "second.ts"],
        ["second.ts", "first.ts"],
      ] as const) {
        const outcomes = yield* requestCheckWithDefinitionsTogether(
          `[throughHelper("left", "${winnerFile}", 1), throughHelper("right", "${loserFile}", 2)]`,
        );
        expect(outcomes).toEqual(
          atEveryBudgetWithDefinitions({
            ...lateRequestWins(LEFT_WINS, winnerFile, [
              madeMoreThanOnceAt(`${winnerFile}:4:27`),
              madeMoreThanOnceAt(`${loserFile}:4:27`),
            ]),
            expectedFile: "index.ts",
            startedFiles: [[winnerFile, "index.ts"]],
            filesMadeOnMainThread: [winnerFile, loserFile],
          }),
        );
      }
    }),
  ),
);

export const lateFileAndBodyOfAnotherFileRequestedTogether = makeTest(
  "a request for a task from a late file and a request for a task of that name made in a body of another file, handled together with 3 to 15 operations between yields in either order, run the task of whichever claims it first from that request's own file and worker and refuse the other with TaskMadeInTwoFiles",
  Effect.scoped(
    Effect.gen(function* () {
      const lateFirstOutcomes = yield* requestCheckWithDefinitionsTogether(
        `[late("left", "first.ts", 1), inBody("right", "main.ts", null, 2)]`,
      );
      for (const outcome of lateFirstOutcomes) {
        expect([
          lateRequestWins(LEFT_WINS, "first.ts", MADE_IN_BODY_AND_LATE_FILE_LINES.bodyRefused),
          bodyRequestWins(
            RIGHT_WINS,
            "main.ts",
            SECOND_WORKER_ID,
            [],
            MADE_IN_BODY_AND_LATE_FILE_LINES.lateRefused,
          ),
        ]).toContainEqual(outcome);
      }
      const bodyFirstOutcomes = yield* requestCheckWithDefinitionsTogether(
        `[inBody("left", "main.ts", null, 1), late("right", "first.ts", 2)]`,
      );
      for (const outcome of bodyFirstOutcomes) {
        expect([
          lateRequestWins(RIGHT_WINS, "first.ts", MADE_IN_BODY_AND_LATE_FILE_LINES.bodyRefused),
          bodyRequestWins(
            LEFT_WINS,
            "main.ts",
            1,
            [],
            MADE_IN_BODY_AND_LATE_FILE_LINES.lateRefused,
          ),
        ]).toContainEqual(outcome);
      }
    }),
  ),
);

export const lateFileAndBodyOfThatFileRequestedTogether = makeTest(
  "a request for a task from a late file and a request for a task of that name that a body on another worker made from that file with worker parent, handled together with 3 to 15 operations between yields in either order, share one run that reserves, pins and loads only what the body's request found when it claims the run first, and refuse the body's request with one TaskMadeMoreThanOnce line per Task.make() call when the late request claims it first",
  Effect.scoped(
    Effect.gen(function* () {
      const lateFirstOutcomes = yield* requestCheckWithDefinitionsTogether(
        `[late("left", "first.ts", 1), inBody("right", "first.ts", "parent", 2)]`,
      );
      for (const outcome of lateFirstOutcomes) {
        expect([
          lateRequestWins(LEFT_WINS, "first.ts", BODY_REFUSED_AFTER_LATE_CLAIM),
          bodyRequestWins(BOTH_SHARE, "first.ts", SECOND_WORKER_ID, [SECOND_WORKER_ID], []),
        ]).toContainEqual(outcome);
      }
      const bodyFirstOutcomes = yield* requestCheckWithDefinitionsTogether(
        `[inBody("left", "first.ts", "parent", 1), late("right", "first.ts", 2)]`,
      );
      for (const outcome of bodyFirstOutcomes) {
        expect([
          lateRequestWins(RIGHT_WINS, "first.ts", BODY_REFUSED_AFTER_LATE_CLAIM),
          bodyRequestWins(BOTH_SHARE, "first.ts", 1, [1], []),
        ]).toContainEqual(outcome);
      }
      const sameWorkerOutcomes = yield* requestCheckWithDefinitionsTogether(
        `[inBody("left", "first.ts", "parent", 1), inBody("right", "first.ts", "parent", 1)]`,
      );
      expect(sameWorkerOutcomes).toEqual(
        atEveryBudgetWithDefinitions(bodyRequestWins(BOTH_SHARE, "first.ts", 1, [1], [])),
      );
    }),
  ),
);

export const bodiesOnTwoWorkersRequestedTogether = makeTest(
  "requests for one task name that bodies on two workers made from one file, handled together with 3 to 15 operations between yields, refuse the second with one TaskMadeMoreThanOnce line per Task.make() call",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* requestCheckWithDefinitionsTogether(
        `[inBody("left", "main.ts", null, 1), inBody("right", "main.ts", null, 2)]`,
      );
      const madeMoreThanOnceLine =
        "error: main.ts:9:9: TaskMadeMoreThanOnce: makes the task [check], which 2 Task.make() calls make";
      expect(outcomes).toEqual(
        atEveryBudgetWithDefinitions(
          bodyRequestWins(
            LEFT_WINS,
            "main.ts",
            1,
            [],
            [madeMoreThanOnceLine, madeMoreThanOnceLine],
          ),
        ),
      );
    }),
  ),
);
