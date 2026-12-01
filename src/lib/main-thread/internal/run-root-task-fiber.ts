import { Cause, Array as Arrays, Clock, Effect, Exit, Schema, Fiber } from "effect";

import { formatSeconds } from "../../../shared/format-seconds.ts";
import { dieOnInvariantFailure } from "../../../shared/invariant-errors.ts";
import { labelLine, nameTask } from "../../../shared/label-lines.ts";
import { TASK_TRACE_LABEL_PREFIX } from "../../../shared/names-from-package-json.ts";
import {
  offerLineList,
  readLastStandardErrorWrite,
} from "../../../shared/print-to-standard-error.ts";
import { availableParallelism } from "../../../shared/read-environment-config.ts";
import { TaskBodyFailed } from "../../../shared/task-errors.ts";
import { endTaskSpan } from "../../../shared/task-spans.ts";
import { TaskRuns } from "../lib/run-tasks-on-workers/index.ts";
import { failRun } from "../shared/fail-run.ts";
import {
  NoTaskStarted,
  RootTaskWorkingDirectoryUnavailable,
  StopRequested,
  TasksNeverRan,
  UnawaitedTasksFailed,
} from "../shared/main-thread-errors.ts";
import { DiscoveredTasks } from "../shared/provide-discovered-tasks.ts";
import { RunRootTaskConfig } from "../shared/provide-run-root-task-config.ts";
import { StopState } from "../shared/provide-stop-state.ts";
import { readTerminalCommands } from "../shared/track-terminal-commands.ts";
import { TaskOutputFiles } from "../shared/write-task-output-files.ts";
import { decideNoTaskStarted } from "./decide-no-task-started.ts";
import { formatRunningLine, printRunningLinesWhileQuiet } from "./print-running-lines.ts";

const isStopRequested = Schema.is(StopRequested);

const isTaskBodyFailed = Schema.is(TaskBodyFailed);

const LARGEST_PROCESS_EXIT_CODE = 255;

const MOST_NAMED_TASKS = 3;

const BYTES_PER_KILOBYTE = 1024;

const countTasks = (count: number) => `${count} ${count === 1 ? "task" : "tasks"}`;

const nameSomeTasks = (taskNames: readonly string[], total: number) => {
  const named = taskNames.slice(0, MOST_NAMED_TASKS).map((taskName) => nameTask(taskName));
  const unnamedCount = taskNames.length - named.length;
  return [
    ...named,
    ...(unnamedCount === 0 ? [] : [`and ${unnamedCount} more`]),
    `(${taskNames.length} of ${countTasks(total)})`,
  ].join(" ");
};

export const formatSummaryLine = (run: {
  readonly runPassed: boolean;
  readonly isStopped: boolean;
  readonly total: number;
  readonly failedTaskNames: readonly string[];
  readonly stoppedTaskNames: readonly string[];
  readonly elapsedMilliseconds: number;
}) => {
  const failedCount = run.failedTaskNames.length;
  const stoppedCount = run.stoppedTaskNames.length;
  const stopped = stoppedCount === 0 ? [] : [`${stoppedCount} stopped`];
  const seconds = formatSeconds(run.elapsedMilliseconds);
  if (run.runPassed) {
    const caughtFailures =
      failedCount === 0
        ? []
        : [`${failedCount} caught ${failedCount === 1 ? "failure" : "failures"}`];
    return labelLine(
      "passed",
      null,
      [countTasks(run.total), ...caughtFailures, ...stopped, seconds].join(", "),
    );
  }
  const isStoppedWithoutFailures = run.isStopped && failedCount === 0;
  if (isStoppedWithoutFailures) {
    const stoppedTasks =
      stoppedCount === 0
        ? `0 of ${countTasks(run.total)}`
        : nameSomeTasks(run.stoppedTaskNames, run.total);
    return labelLine("stopped", null, [stoppedTasks, seconds].join(", "));
  }
  const failedTasks =
    failedCount === 0
      ? `0 of ${countTasks(run.total)}`
      : nameSomeTasks(run.failedTaskNames, run.total);
  return labelLine("failed", null, [failedTasks, ...stopped, seconds].join(", "));
};

const exitCodeOfRunEndingFailure = (
  runEndingFailure:
    | Effect.Success<ReturnType<TaskRuns["Service"]["endRun"]>>
    | NoTaskStarted
    | TasksNeverRan
    | UnawaitedTasksFailed
    | null,
  rootTaskName: string,
) => {
  if (runEndingFailure === null) {
    return 0;
  }
  if (isStopRequested(runEndingFailure)) {
    return runEndingFailure.exitCode;
  }
  const isRootTaskBodyFailure =
    isTaskBodyFailed(runEndingFailure) && runEndingFailure.taskName === rootTaskName;
  const failedCommandExitCode = isRootTaskBodyFailure
    ? runEndingFailure.failedCommandExitCode
    : undefined;
  const isFailedCommandExitCodeUsable =
    failedCommandExitCode !== undefined &&
    failedCommandExitCode >= 1 &&
    failedCommandExitCode <= LARGEST_PROCESS_EXIT_CODE;
  return isFailedCommandExitCodeUsable ? failedCommandExitCode : 1;
};

export const runRootTaskFiber = Effect.gen(function* () {
  const runRootTaskConfig = yield* RunRootTaskConfig;
  const { rootTaskName } = runRootTaskConfig;
  const runSpan = yield* Effect.currentSpan.pipe(
    dieOnInvariantFailure("main-thread tracing", "the run has a parent span"),
  );
  const shutdown = yield* StopState;
  const discoveredTasks = yield* DiscoveredTasks;
  const taskRuns = yield* TaskRuns;
  if (discoveredTasks.brokenTasks !== null) {
    yield* shutdown.recordRunFailure(discoveredTasks.brokenTasks);
    yield* failRun(discoveredTasks.brokenTasks, taskRuns.markFailed);
  }
  const workerEventHandlingFiber = yield* taskRuns.handleWorkerEventsAsTheyArrive.pipe(
    Effect.withParentSpan(runSpan),
    Effect.forkScoped,
  );
  const runningLinesFiber = yield* printRunningLinesWhileQuiet({
    readLastWrite: readLastStandardErrorWrite,
    readTerminalCommands,
    describe: (nowMilliseconds) =>
      Effect.gen(function* () {
        return formatRunningLine({
          isStopping: yield* shutdown.isStopping,
          ...(yield* taskRuns.describeOwnWork(nowMilliseconds)),
          runMilliseconds: nowMilliseconds - runRootTaskConfig.runStartedAtMilliseconds,
        });
      }),
    print: (lines) => offerLineList("status", lines),
  }).pipe(Effect.forkScoped);
  if (discoveredTasks.tasksByName !== null) {
    yield* Effect.gen(function* () {
      yield* Effect.try({
        try: () => {
          process.chdir(runRootTaskConfig.rootTaskPackageJsonDirectoryPath);
        },
        catch: (cause) =>
          new RootTaskWorkingDirectoryUnavailable({
            packageJsonDirectoryPath: runRootTaskConfig.rootTaskPackageJsonDirectoryPath,
            cause,
          }),
      });
      yield* taskRuns.requestRootTaskResult(rootTaskName);
      yield* taskRuns.awaitServingTaskClosure(rootTaskName);
    }).pipe(
      Effect.matchEffect({
        onFailure: (error) => shutdown.recordFirstFailure(error),
        onSuccess: (success) => Effect.succeed(success),
      }),
      Effect.raceFirst(shutdown.awaitFailure),
    );
  }

  yield* Fiber.interrupt(runningLinesFiber);
  const failure = yield* taskRuns.endRun(workerEventHandlingFiber);
  const taskRunCounts = yield* taskRuns.counts;
  const elapsedMilliseconds =
    (yield* Clock.currentTimeMillis) - runRootTaskConfig.runStartedAtMilliseconds;
  const unawaitedFailedTaskNames = failure === null ? taskRunCounts.unawaitedFailedTaskNames : [];
  const unawaitedTasksFailed = Arrays.isArrayNonEmpty(unawaitedFailedTaskNames)
    ? new UnawaitedTasksFailed({ failedTaskNames: unawaitedFailedTaskNames })
    : null;
  const isEveryRootFileTaskDue =
    failure === null && unawaitedTasksFailed === null && runRootTaskConfig.checksForgottenTasks;
  const neverRanTaskNames = isEveryRootFileTaskDue
    ? discoveredTasks.rootFileTaskNames.unexported.filter(
        (taskName) => !taskRunCounts.taskNames.includes(taskName),
      )
    : [];
  const tasksNeverRan = Arrays.isArrayNonEmpty(neverRanTaskNames)
    ? new TasksNeverRan({
        taskNames: neverRanTaskNames,
        filePath: runRootTaskConfig.rootTaskFilePath,
      })
    : null;
  const notStartedTaskNames = decideNoTaskStarted({
    madeTaskNames: discoveredTasks.rootFileTaskNames.made,
    startedTaskNames: taskRunCounts.taskNames,
    rootTaskGroup: runRootTaskConfig.rootTaskGroup,
    runAlreadyFailed: failure !== null || unawaitedTasksFailed !== null || tasksNeverRan !== null,
  });
  const noTaskStarted =
    notStartedTaskNames === null
      ? null
      : new NoTaskStarted({
          madeTaskNames: notStartedTaskNames,
          filePath: runRootTaskConfig.rootTaskFilePath,
        });
  const runEndingFailure = failure ?? unawaitedTasksFailed ?? tasksNeverRan ?? noTaskStarted;
  const summaryLine = formatSummaryLine({
    runPassed: runEndingFailure === null,
    isStopped: isStopRequested(runEndingFailure),
    total: taskRunCounts.total,
    failedTaskNames: taskRunCounts.failedTaskNames,
    stoppedTaskNames: taskRunCounts.stoppedTaskNames,
    elapsedMilliseconds,
  });
  const exitCode = exitCodeOfRunEndingFailure(runEndingFailure, rootTaskName);
  for (const [key, value] of Object.entries({
    "process.exit.code": exitCode,
    [`${TASK_TRACE_LABEL_PREFIX}.elapsed.milliseconds`]: elapsedMilliseconds,
    [`${TASK_TRACE_LABEL_PREFIX}.workers.started`]: taskRunCounts.startedWorkerCount,
    [`${TASK_TRACE_LABEL_PREFIX}.workers.limit`]: runRootTaskConfig.workerCount,
    [`${TASK_TRACE_LABEL_PREFIX}.workers.available`]: yield* availableParallelism,
    [`${TASK_TRACE_LABEL_PREFIX}.memory.peak_bytes`]:
      process.resourceUsage().maxRSS * BYTES_PER_KILOBYTE,
  })) {
    runSpan.attribute(key, value);
  }
  yield* endTaskSpan(runSpan, runEndingFailure === null ? Exit.void : Exit.fail(runEndingFailure));
  const taskOutputFiles = yield* TaskOutputFiles;
  return {
    exitCode,
    summaryLine,
    printRecapLines:
      runEndingFailure === null
        ? Effect.void
        : taskOutputFiles.printRecapLines(taskRunCounts.failedTaskNames),
    runEndingCause: runEndingFailure === null ? null : Cause.fail(runEndingFailure),
  };
});
