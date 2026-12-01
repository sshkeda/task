import { expect } from "bun:test";

import { Effect, Schema } from "effect";

import { editOnce } from "../../../shared/access-files.ts";
import { encodeJson } from "../../../shared/encode-json.ts";
import { FAKE_SERVICES_FILE } from "../../../shared/fake-worker-pools-and-process-groups.ts";
import { REPOSITORY_DIRECTORY } from "../../../shared/find-repository-directory.ts";
import { makeProject, makeProjectWithEngine } from "../../../shared/make-projects.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { runTaskProcess } from "../../../shared/run-task-processes.ts";
import { linesBetweenTheRunLines } from "../../../shared/split-run-lines.ts";

const SMALLEST_OPERATION_BUDGET = 3;

const LARGEST_OPERATION_BUDGET = 15;

const RefusedTogether = Schema.Array(
  Schema.Struct({
    order: Schema.String,
    budget: Schema.Int,
    printed: Schema.Array(Schema.String),
    firstFailure: Schema.NullOr(Schema.String),
    unreported: Schema.Array(Schema.String),
  }),
);

const REFUSAL_LINE =
  "error: second.ts:3:27: TaskMadeInTwoFiles: Task found the task [check] made in first.ts and in second.ts; give each task name one file";

const ORDERS = [
  "main thread first",
  "worker first",
  "main thread interrupted at its first yield, then the worker refused",
] as const;

const refuseOnBothThreadsTogether = Effect.gen(function* () {
  const encodedOrders = yield* encodeJson(ORDERS);
  const repository = yield* REPOSITORY_DIRECTORY;
  const files = [
    "lib/main-thread/lib/run-tasks-on-workers/shared/refuse-task-made-in-two-files.ts",
    "lib/main-thread/lib/run-tasks-on-workers/shared/define-task-run-state.ts",
    "lib/main-thread/shared/provide-run-root-task-config.ts",
    "lib/main-thread/shared/provide-stop-state.ts",
    "lib/main-thread/shared/provide-worker-pool.ts",
    "lib/main-thread/shared/write-task-output-files.ts",
    "shared/print-to-standard-error.ts",
    "shared/report-cause.ts",
    "shared/task-errors.ts",
  ] as const;
  const encodedPaths = new Map<string, string>();
  for (const file of files) {
    encodedPaths.set(file, yield* encodeJson(`${repository}/src/${file}`));
  }
  const source = (file: (typeof files)[number]) => encodedPaths.get(file) ?? "";
  const fakes = yield* encodeJson(FAKE_SERVICES_FILE);
  const project = yield* makeProject({
    "drive.ts": `import { Cause, Deferred, Duration, Effect, Fiber, FiberSet, Queue } from "effect";
import { MaxOpsBeforeYield } from "effect/Scheduler";
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import * as BunStdio from "@effect/platform-bun/BunStdio";
import { refuseOnAWorker, refuseOnTheMainThread } from ${source("lib/main-thread/lib/run-tasks-on-workers/shared/refuse-task-made-in-two-files.ts")};
import { makeTaskRunsState } from ${source("lib/main-thread/lib/run-tasks-on-workers/shared/define-task-run-state.ts")};
import { RunRootTaskConfig } from ${source("lib/main-thread/shared/provide-run-root-task-config.ts")};
import { StopState, StopStateLive } from ${source("lib/main-thread/shared/provide-stop-state.ts")};
import { WorkerPool } from ${source("lib/main-thread/shared/provide-worker-pool.ts")};
import { TaskOutputFiles, makeTaskOutputFiles } from ${source("lib/main-thread/shared/write-task-output-files.ts")};
import { makeUnusedWorkerPool } from ${fakes};
import { standardErrorLinesDeferred } from ${source("shared/print-to-standard-error.ts")};
import { reportCause } from ${source("shared/report-cause.ts")};
import { TaskBodyFailed } from ${source("shared/task-errors.ts")};

const ORDERS = ${encodedOrders};
const location = process.cwd() + "/second.ts:3:27";
const definitionFiles = [process.cwd() + "/first.ts", process.cwd() + "/second.ts"];
const program = Effect.gen(function* () {
  const lines = yield* Queue.unbounded();
  yield* Deferred.succeed(standardErrorLinesDeferred, lines);
  const taskOutputFiles = yield* makeTaskOutputFiles({ runDirectoryPath: process.cwd() + "/run", isRunDirectoryWritable: true, hasStopSignal: Effect.succeed(false) });
  const outcomes = [];
  for (const order of ORDERS) {
  for (let budget = ${SMALLEST_OPERATION_BUDGET}; budget <= ${LARGEST_OPERATION_BUDGET}; budget++) {
  yield* Effect.gen(function* () {
    const closedTaskFibers = yield* Effect.scoped(FiberSet.make());
    const taskRunsState = { ...(yield* makeTaskRunsState), taskFibers: closedTaskFibers };
    const workerFailure = new TaskBodyFailed({ taskName: "check", ...reportCause(Cause.fail(new Error("worker refused check"))) });
    const onTheMainThread = Effect.exit(refuseOnTheMainThread(taskRunsState, "check", location, definitionFiles));
    const onAWorker = refuseOnAWorker(taskRunsState, "check", workerFailure, location, definitionFiles, Effect.void);
    const interruptedOnTheMainThread = Effect.gen(function* () {
      const mainThreadFiber = yield* Effect.forkChild(onTheMainThread.pipe(Effect.provideService(MaxOpsBeforeYield, budget)));
      yield* Effect.yieldNow;
      yield* Fiber.interrupt(mainThreadFiber);
      yield* onAWorker;
    });
    yield* (order === "main thread interrupted at its first yield, then the worker refused"
      ? interruptedOnTheMainThread
      : Effect.all(
          order === "main thread first" ? [onTheMainThread, onAWorker] : [onAWorker, onTheMainThread],
          { concurrency: "unbounded" },
        ).pipe(Effect.provideService(MaxOpsBeforeYield, budget)));
    const stopState = yield* StopState;
    const outcome = yield* stopState.outcome;
    outcomes.push({
      order,
      budget,
      printed: (yield* Queue.clear(lines)).map((line) => line.output.text),
      firstFailure: outcome === null ? null : outcome._tag,
      unreported: outcome === null ? [] : yield* stopState.formatUnreportedFailures(Cause.combine(Cause.fail(outcome), Cause.fail(workerFailure))),
    });
  }).pipe(Effect.provideService(TaskOutputFiles, taskOutputFiles), Effect.provide(StopStateLive));
  }
  }
  console.log(JSON.stringify(outcomes));
}).pipe(
  Effect.withSpan("run"),
  Effect.scoped,
  Effect.provideService(WorkerPool, makeUnusedWorkerPool()),
  Effect.provideService(RunRootTaskConfig, { runStartedAtMilliseconds: Date.now(), rootTaskName: "main", setupLimit: Duration.seconds(5) }),
  Effect.provide([BunFileSystem.layer, BunPath.layer, BunStdio.layer]),
);
await Effect.runPromise(program);
`,
    "run/.keep": "",
  });
  const ran = yield* runTaskProcess(project, "drive.ts");
  expect(ran.exitCode, ran.standardError).toBe(0);
  return yield* Schema.decodeEffect(Schema.fromJsonString(RefusedTogether))(
    ran.standardOutput.trimEnd().split("\n").at(-1) ?? "",
  );
});

export const refusedOnBothThreadsTogether = makeTest(
  "a task made in two files and refused on the main thread and on a worker together, with 3 to 15 operations between yields, prints its refusal once and fails the run with it in either order and when the main thread is interrupted at its first yield, leaving final reporting nothing to print",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* refuseOnBothThreadsTogether;
      expect(outcomes).toEqual(
        ORDERS.flatMap((order) =>
          Array.from(
            { length: LARGEST_OPERATION_BUDGET - SMALLEST_OPERATION_BUDGET + 1 },
            (_unused, index) => ({
              order,
              budget: SMALLEST_OPERATION_BUDGET + index,
              printed: [REFUSAL_LINE],
              firstFailure: "BrokenTasksFound",
              unreported: [],
            }),
          ),
        ),
      );
    }),
  ),
);

const RepliedAfterRecording = Schema.Array(
  Schema.Struct({
    budget: Schema.Int,
    failureAtReply: Schema.NullOr(Schema.String),
    events: Schema.Array(Schema.String),
  }),
);

const replyToTheRequesterOfARefusal = Effect.gen(function* () {
  const repository = yield* REPOSITORY_DIRECTORY;
  const source = (file: string) => encodeJson(`${repository}/src/${file}`);
  const fakes = yield* encodeJson(FAKE_SERVICES_FILE);
  const project = yield* makeProject({
    "drive.ts": `import { Cause, Deferred, Duration, Effect, FiberSet, Queue } from "effect";
import { MaxOpsBeforeYield } from "effect/Scheduler";
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import * as BunStdio from "@effect/platform-bun/BunStdio";
import { refuseOnAWorker } from ${yield* source("lib/main-thread/lib/run-tasks-on-workers/shared/refuse-task-made-in-two-files.ts")};
import { makeTaskRunsState } from ${yield* source("lib/main-thread/lib/run-tasks-on-workers/shared/define-task-run-state.ts")};
import { RunRootTaskConfig } from ${yield* source("lib/main-thread/shared/provide-run-root-task-config.ts")};
import { StopState, StopStateLive } from ${yield* source("lib/main-thread/shared/provide-stop-state.ts")};
import { WorkerPool } from ${yield* source("lib/main-thread/shared/provide-worker-pool.ts")};
import { TaskOutputFiles, makeTaskOutputFiles } from ${yield* source("lib/main-thread/shared/write-task-output-files.ts")};
import { makeUnusedWorkerPool } from ${fakes};
import { standardErrorLinesDeferred } from ${yield* source("shared/print-to-standard-error.ts")};
import { reportCause } from ${yield* source("shared/report-cause.ts")};
import { TaskBodyFailed } from ${yield* source("shared/task-errors.ts")};

const location = process.cwd() + "/second.ts:3:27";
const definitionFiles = [process.cwd() + "/first.ts", process.cwd() + "/second.ts"];
const program = Effect.gen(function* () {
  yield* Deferred.succeed(standardErrorLinesDeferred, yield* Queue.unbounded());
  const taskOutputFiles = yield* makeTaskOutputFiles({ runDirectoryPath: process.cwd() + "/run", isRunDirectoryWritable: true, hasStopSignal: Effect.succeed(false) });
  const outcomes = [];
  for (let budget = ${SMALLEST_OPERATION_BUDGET}; budget <= ${LARGEST_OPERATION_BUDGET}; budget++) {
  yield* Effect.gen(function* () {
    const stopState = yield* StopState;
    const closedTaskFibers = yield* Effect.scoped(FiberSet.make());
    const taskRunsState = { ...(yield* makeTaskRunsState), taskFibers: closedTaskFibers };
    const workerFailure = new TaskBodyFailed({ taskName: "check", ...reportCause(Cause.fail(new Error("worker refused check"))) });
    const events = [];
    let failureAtReply = null;
    yield* Effect.forkChild(stopState.awaitFailure.pipe(Effect.andThen(Effect.sync(() => events.push("shutdown woke")))));
    yield* Effect.yieldNow;
    const reply = Effect.gen(function* () {
      const outcome = yield* stopState.outcome;
      failureAtReply = outcome === null ? null : outcome._tag;
      yield* Effect.yieldNow;
      yield* Effect.yieldNow;
      events.push("replied");
    });
    yield* refuseOnAWorker(taskRunsState, "check", workerFailure, location, definitionFiles, reply);
    yield* Effect.yieldNow;
    yield* Effect.yieldNow;
    outcomes.push({ budget, failureAtReply, events });
  }).pipe(Effect.provideService(MaxOpsBeforeYield, budget), Effect.provideService(TaskOutputFiles, taskOutputFiles), Effect.provide(StopStateLive));
  }
  console.log(JSON.stringify(outcomes));
}).pipe(
  Effect.withSpan("run"),
  Effect.scoped,
  Effect.provideService(WorkerPool, makeUnusedWorkerPool()),
  Effect.provideService(RunRootTaskConfig, { runStartedAtMilliseconds: Date.now(), rootTaskName: "main", setupLimit: Duration.seconds(5) }),
  Effect.provide([BunFileSystem.layer, BunPath.layer, BunStdio.layer]),
);
await Effect.runPromise(program);
`,
    "run/.keep": "",
  });
  const ran = yield* runTaskProcess(project, "drive.ts");
  expect(ran.exitCode, ran.standardError).toBe(0);
  return yield* Schema.decodeEffect(Schema.fromJsonString(RepliedAfterRecording))(
    ran.standardOutput.trimEnd().split("\n").at(-1) ?? "",
  );
});

export const refusedOnAWorkerRecordsBeforeReplying = makeTest(
  "a task refused on its worker as made in two files, with 3 to 15 operations between yields, has failed the run when the tasks awaiting it get their reply, and shutdown starts only after that reply",
  Effect.scoped(
    Effect.gen(function* () {
      const outcomes = yield* replyToTheRequesterOfARefusal;
      expect(outcomes).toEqual(
        Array.from(
          { length: LARGEST_OPERATION_BUDGET - SMALLEST_OPERATION_BUDGET + 1 },
          (_unused, index) => ({
            budget: SMALLEST_OPERATION_BUDGET + index,
            failureAtReply: "BrokenTasksFound",
            events: ["replied", "shutdown woke"],
          }),
        ),
      );
    }),
  ),
);

const CHECK_FILES = Object.fromEntries(
  ["first", "second"].map((name) => [
    `${name}.ts`,
    `import { Effect } from "effect";\nimport { Task } from "@sshkeda/task";\nexport const check = Task.make({ name: "check", run: Effect.log("${name} ran") });`,
  ]),
);

const REQUESTED_FROM_ANOTHER_FILE = {
  files: {
    ...CHECK_FILES,
    "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const requester = Task.make({ name: "requester", worker: "isolated", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* first.check;
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.promise(() => import("./second.ts"));
  yield* requester;
}) });`,
  },
  commandLine: ["main.ts"],
} as const;

const RUN_BY_NAME_FROM_ANOTHER_FILE = {
  files: {
    ...CHECK_FILES,
    "cli.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { isMainThread } from "node:worker_threads";
await (isMainThread ? import("./first.ts") : import("./second.ts"));
export default Task.make({ name: "root", run: Effect.void });`,
  },
  commandLine: ["cli.ts", "check"],
} as const;

const runRefusedOnAWorkerWithBudget =
  (run: typeof REQUESTED_FROM_ANOTHER_FILE | typeof RUN_BY_NAME_FROM_ANOTHER_FILE) =>
  (budget: number) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { engine, project } = yield* makeProjectWithEngine(run.files);
        const provideStopState = "Effect.provide(mainThread.StopStateLive),";
        yield* editOnce(
          `${engine}/src/lib/task/internal/run-root-task.ts`,
          provideStopState,
          `${provideStopState} Effect.provideService(require("effect/Scheduler").MaxOpsBeforeYield, ${budget}),`,
        );
        const [file, ...scriptArguments] = run.commandLine;
        const ran = yield* runTaskProcess(
          project,
          file,
          { SSHKEDA_TASK_WORKERS: "1" },
          project.directory,
          scriptArguments,
        );
        const lines = linesBetweenTheRunLines(ran.standardError);
        return {
          budget,
          printed: lines.filter((line) => line.startsWith("error: ") || line.startsWith("recap: ")),
          endedLines: lines.filter((line) => line.startsWith("ended: [check]")),
          requesterEndedLines: lines.filter((line) => line.startsWith("ended: [requester]")),
          closingLine: lines.at(-1),
          exitCode: ran.exitCode,
        };
      }),
    );

export const refusedOnAWorkerCountsAsFailed = makeTest(
  "a task refused on its worker as made in two files, with 3 to 15 operations between yields on the main thread, prints its refusal once, counts as failed on the closing line and fails the run",
  Effect.gen(function* () {
    const budgets = Array.from(
      { length: LARGEST_OPERATION_BUDGET - SMALLEST_OPERATION_BUDGET + 1 },
      (_unused, index) => SMALLEST_OPERATION_BUDGET + index,
    );
    const outcomes = yield* Effect.forEach(
      budgets,
      runRefusedOnAWorkerWithBudget(REQUESTED_FROM_ANOTHER_FILE),
    );
    for (const outcome of outcomes) {
      const refused = {
        budget: outcome.budget,
        printed: [REFUSAL_LINE],
        endedLines: ["ended: [check], <seconds>, failed"],
        exitCode: 1,
      };
      const requesterStopped = "ended: [requester], <seconds>, stopped";
      expect(outcome).toEqual(
        outcome.requesterEndedLines.includes(requesterStopped)
          ? {
              ...refused,
              requesterEndedLines: [requesterStopped],
              closingLine: "failed: [check] (1 of 3 tasks), 2 stopped, <seconds>",
            }
          : {
              ...refused,
              requesterEndedLines: ["ended: [requester], <seconds>, failed"],
              closingLine: "failed: [check] (1 of 3 tasks), 1 stopped, <seconds>",
            },
      );
    }
    expect(outcomes.map((outcome) => outcome.budget)).toEqual(budgets);
  }),
  "200 seconds",
);

const SMALLEST_ROOT_OPERATION_BUDGET = 20;

const LARGEST_ROOT_OPERATION_BUDGET = 30;

export const rootRefusedOnAWorkerCountsAsFailed = makeTest(
  "a task run by name and refused on its worker as made in two files, with 20 to 30 operations between yields on the main thread, prints its refusal once, ends as failed rather than stopped and fails the run",
  Effect.gen(function* () {
    const budgets = Array.from(
      { length: LARGEST_ROOT_OPERATION_BUDGET - SMALLEST_ROOT_OPERATION_BUDGET + 1 },
      (_unused, index) => SMALLEST_ROOT_OPERATION_BUDGET + index,
    );
    const outcomes = yield* Effect.forEach(
      budgets,
      runRefusedOnAWorkerWithBudget(RUN_BY_NAME_FROM_ANOTHER_FILE),
    );
    expect(outcomes).toEqual(
      budgets.map((budget) => ({
        budget,
        printed: [REFUSAL_LINE],
        endedLines: ["ended: [check], <seconds>, failed"],
        requesterEndedLines: [],
        closingLine: "failed: [check] (1 of 1 task), <seconds>",
        exitCode: 1,
      })),
    );
  }),
  "200 seconds",
);
