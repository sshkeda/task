import {
  Cause,
  Clock,
  Deferred,
  Duration,
  Effect,
  Exit,
  FiberSet,
  Option,
  Ref,
  Scheduler,
  Schema,
} from "effect";

import { formatSeconds } from "../../../../../../../shared/format-seconds.ts";
import { dieOnInvariantFailure } from "../../../../../../../shared/invariant-errors.ts";
import { labelLine, nameTask } from "../../../../../../../shared/label-lines.ts";
import { TASK_TRACE_LABEL_PREFIX } from "../../../../../../../shared/names-from-package-json.ts";
import { WorkerExited } from "../../../../../../../shared/process-errors.ts";
import { TaskSetupTimedOut, TaskTimedOut } from "../../../../../../../shared/task-errors.ts";
import { withTaskSpan } from "../../../../../../../shared/task-spans.ts";
import type { TaskNotMadeWhileLoading, AwaitedTaskFailed } from "../../../../../../errors/index.ts";
import { failRun, failTask } from "../../../../../shared/fail-run.ts";
import { WorkerTerminatedForAnotherTask } from "../../../../../shared/main-thread-errors.ts";
import type { TaskWorkerUnavailable } from "../../../../../shared/main-thread-errors.ts";
import { ProcessGroups } from "../../../../../shared/provide-process-groups.ts";
import { RunRootTaskConfig } from "../../../../../shared/provide-run-root-task-config.ts";
import { StopState } from "../../../../../shared/provide-stop-state.ts";
import { FromWorker, WorkerPool } from "../../../../../shared/provide-worker-pool.ts";
import { reportTaskFailure } from "../../../../../shared/report-task-failure.ts";
import { printTaskLines, TaskOutputFiles } from "../../../../../shared/write-task-output-files.ts";
import type { makeTaskRun, makeTaskRunsState } from "../../../shared/define-task-run-state.ts";
import {
  isBeforeBody,
  isOnWorker,
  TaskRunEvent,
  TaskRunOutcome,
  TaskRunStatus,
} from "../../../shared/define-task-run-status.ts";
import type { makeStopwatch } from "../../../shared/make-stopwatch.ts";
import { stopTask } from "../../../shared/stop-task.ts";
import { awaitWithinCountedLimit } from "./await-within-counted-limit.ts";
import { makeTaskSetupClock } from "./make-task-setup-clock.ts";

const isTaskTimedOut = Schema.is(TaskTimedOut);

const isTaskSetupTimedOut = Schema.is(TaskSetupTimedOut);

const RUN_ENDED_EVENT = "run ended before it finished";

const taskTimedOut = Effect.fn(function* (
  taskName: string,
  timeoutDuration: Duration.Duration,
  taskRun: ReturnType<typeof makeTaskRun>,
) {
  const nowMilliseconds = yield* Clock.currentTimeMillis;
  return new TaskTimedOut({
    taskName,
    timeoutMilliseconds: Duration.toMillis(timeoutDuration),
    runningCommands: [...taskRun.runningCommandsById.values()].map((command) => ({
      programName: command.programName,
      calledAt: command.calledAt,
      runningMilliseconds: nowMilliseconds - command.startedAtMilliseconds,
    })),
  });
});

const awaitWithinTimeout = <Success, Failure, Services>(
  awaiting: Effect.Effect<Success, Failure, Services>,
  bodyWaitingOnRequestedTasks: ReturnType<typeof makeStopwatch>,
  bodyStartedAtMilliseconds: number,
  timeoutDuration: Duration.Duration,
) =>
  awaitWithinCountedLimit(awaiting, Duration.toMillis(timeoutDuration), (nowMilliseconds) =>
    Effect.succeed(
      nowMilliseconds -
        bodyStartedAtMilliseconds -
        bodyWaitingOnRequestedTasks.readMilliseconds(nowMilliseconds),
    ),
  );

const failRunWhenCleanupOutlastsTimeout = Effect.fn(function* (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  timeoutDuration: Duration.Duration,
) {
  const taskRun = yield* Effect.fromNullishOr(taskRunsState.runsByTaskName.get(taskName)).pipe(
    dieOnInvariantFailure("task timeouts", "a task whose cleanup is timed has a run"),
  );
  const bodyStartedAtMilliseconds = yield* Deferred.await(
    taskRun.bodyStartedAtMillisecondsDeferred,
  ).pipe(Effect.raceFirst(Deferred.await(taskRun.bodyFinishedDeferred).pipe(Effect.as(null))));
  if (bodyStartedAtMilliseconds === null) {
    return;
  }
  const bodyFinished = yield* awaitWithinTimeout(
    Deferred.await(taskRun.bodyFinishedDeferred),
    taskRun.bodyWaitingOnRequestedTasks,
    bodyStartedAtMilliseconds,
    timeoutDuration,
  );
  if (Option.isNone(bodyFinished)) {
    yield* failRun(
      yield* taskTimedOut(taskName, timeoutDuration, taskRun),
      taskRunsState.markFailed,
    );
  }
});

const endsRunDirectly = Schema.is(
  Schema.Union([TaskSetupTimedOut, WorkerExited, WorkerTerminatedForAnotherTask]),
);

export const executeTask = <Services>(
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  requestingWorkerId: number | null,
  prepareTask: Effect.Effect<
    void,
    AwaitedTaskFailed | TaskNotMadeWhileLoading | TaskSetupTimedOut,
    Services
  >,
  awaitWorkerUnavailable: Effect.Effect<never, TaskWorkerUnavailable> | undefined,
  taskDefinitionFile: string | null,
) => {
  const ownTaskRun = taskRunsState.runsByTaskName.get(taskName);
  return Effect.gen(function* () {
    yield* prepareTask;
    yield* Effect.logInfo("task started").pipe(
      Effect.annotateLogs(`${TASK_TRACE_LABEL_PREFIX}.task`, taskName),
    );
    const discoveredTask = yield* Effect.fromNullishOr(
      taskRunsState.discoveredTasksByName.get(taskName),
    ).pipe(dieOnInvariantFailure("task execution", "the requested task is registered and started"));
    const taskRun = yield* Effect.fromNullishOr(taskRunsState.runsByTaskName.get(taskName)).pipe(
      dieOnInvariantFailure("task execution", "the requested task is registered and started"),
    );

    const { rootTaskFilePath, rootTaskPackageJsonDirectoryPath } = yield* RunRootTaskConfig;
    const { commandRecapDirectoryPath } = yield* TaskOutputFiles;
    const setupClock = yield* makeTaskSetupClock(
      taskRunsState,
      taskName,
      discoveredTask.cleanupDuration,
    );
    const waitingForWorkerIdRef = yield* Ref.make<number | null>(null);
    const workerSelectedRef = yield* Ref.make(false);
    const startClaimRef = yield* Ref.make<
      | { readonly claim: "assigned" | "handedOff"; readonly workerId: number }
      | { readonly claim: "endedLocally" | "waiting"; readonly workerId: null }
    >({ claim: "waiting", workerId: null });
    const publishUnlessEndedLocally = <Failure, PublicationServices>(
      claimedFrom: "assigned" | "waiting",
      claim: "assigned" | "handedOff",
      workerId: number,
      publication: Effect.Effect<unknown, Failure, PublicationServices>,
    ) =>
      Ref.getAndUpdate(startClaimRef, (start) =>
        start.claim === claimedFrom ? { claim, workerId } : start,
      ).pipe(
        Effect.flatMap((start) =>
          start.claim === claimedFrom ? Effect.asVoid(publication) : Effect.interrupt,
        ),
        Effect.provideService(Scheduler.PreventSchedulerYield, true),
      );
    const endTaskNeverStarted = Effect.gen(function* () {
      const start = yield* Ref.getAndUpdate(startClaimRef, (claimed) =>
        claimed.claim === "handedOff"
          ? claimed
          : ({ claim: "endedLocally", workerId: null } as const),
      );
      if (start.claim !== "assigned") {
        return;
      }
      yield* taskRunsState.moveTaskRun(taskName, TaskRunEvent.cases.End.make({}));
      taskRunsState.refreshBodyClocks(taskName, yield* Clock.currentTimeMillis);
      if (yield* Ref.get(workerSelectedRef)) {
        yield* (yield* WorkerPool).recordTaskEnded(start.workerId);
      }
      yield* taskRunsState.endTaskSpanAfterWorker(taskName);
    });
    const describeStepBeforeBody = () => {
      const waitingForWorkerId = Ref.getUnsafe(waitingForWorkerIdRef);
      if (!isBeforeBody(taskRun.status)) {
        return null;
      }
      if (waitingForWorkerId === null) {
        return "starting a worker";
      }
      return TaskRunStatus.guards.Loading(taskRun.status)
        ? `loading ${rootTaskFilePath}`
        : `waiting for worker ${waitingForWorkerId} to take it`;
    };
    const awaitBodyStart = Effect.gen(function* () {
      yield* taskRunsState.printStart(taskName);
      const workerPool = yield* WorkerPool;
      const workerId = yield* workerPool
        .selectWorkerIdForTask(
          taskName,
          taskRunsState.readWorkerLoad,
          (selectedWorkerId) =>
            Effect.uninterruptible(
              publishUnlessEndedLocally(
                "waiting",
                "assigned",
                selectedWorkerId,
                taskRunsState.recordWorkerAssignment(taskName, selectedWorkerId),
              ),
            ),
          discoveredTask.madeOnWorkerId ??
            (discoveredTask.worker === "parent" ? requestingWorkerId : null),
          discoveredTask.worker === "isolated",
          taskRunsState.awaitNextWorkerLoadChange,
        )
        .pipe(
          Effect.tap(() => Ref.set(workerSelectedRef, true)),
          withTaskSpan("setup", "wait for worker"),
        );
      yield* setupClock.recordWorkerAssignment(workerId);
      yield* Effect.gen(function* () {
        yield* Effect.uninterruptible(
          publishUnlessEndedLocally(
            "assigned",
            "handedOff",
            workerId,
            workerPool.startTaskFiber(workerId, {
              taskName,
              rootTaskFilePath,
              taskFilePath: discoveredTask.filePath,
              taskDefinitionFile,
              runDirectoryPath: rootTaskPackageJsonDirectoryPath,
              commandRecapDirectoryPath,
              cleanup: discoveredTask.cleanupDuration,
              traceId: taskRun.taskSpan.traceId,
              spanId: taskRun.taskSpan.spanId,
              standardInput: taskRunsState.rootTaskStandardInput.standardInput,
            }),
          ),
        );
        yield* Ref.set(waitingForWorkerIdRef, workerId);
        yield* Deferred.await(taskRun.bodyStartedAtMillisecondsDeferred).pipe(
          Effect.raceFirst(Deferred.await(taskRun.bodyFinishedDeferred)),
        );
      }).pipe(
        withTaskSpan("setup", "start task", { [`${TASK_TRACE_LABEL_PREFIX}.worker`]: workerId }),
      );
    }).pipe(
      (setup) =>
        setupClock.limit(setup, () => describeStepBeforeBody() ?? "waiting for its body to start"),
      Effect.onExit(() => endTaskNeverStarted),
    );
    const timeoutDuration = discoveredTask.timeoutDuration;
    const awaitBodyOutcome = Effect.gen(function* () {
      yield* awaitBodyStart;
      const awaitOutcome = Deferred.await(taskRun.bodyOutcomeDeferred);
      const bodyStartedAtMilliseconds = yield* Deferred.poll(
        taskRun.bodyStartedAtMillisecondsDeferred,
      ).pipe(Effect.flatMap(Effect.transposeOption));
      const hasNoBodyTimeout = timeoutDuration === null || Option.isNone(bodyStartedAtMilliseconds);
      if (hasNoBodyTimeout) {
        return yield* awaitOutcome;
      }
      const outcome = yield* awaitWithinTimeout(
        awaitOutcome,
        taskRun.bodyWaitingOnRequestedTasks,
        bodyStartedAtMilliseconds.value,
        timeoutDuration,
      );
      if (Option.isNone(outcome)) {
        const timedOut = yield* taskTimedOut(taskName, timeoutDuration, taskRun);
        yield* failTask(timedOut, taskRunsState.markFailed);
        yield* FiberSet.run(
          taskRunsState.taskFibers,
          stopTask(
            taskRunsState,
            taskName,
            (watch) => FiberSet.run(taskRunsState.taskFibers, watch).pipe(Effect.asVoid),
            { workers: yield* WorkerPool, processes: yield* ProcessGroups },
          ),
        );
        return yield* timedOut;
      }
      return outcome.value;
    });
    const outcome = yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const outcomeExit = yield* Effect.exit(restore(awaitBodyOutcome));
        const cleanupMayOutlastTimeout =
          Exit.isFailure(outcomeExit) &&
          timeoutDuration !== null &&
          isOnWorker(taskRun.status) &&
          !Option.exists(
            Exit.findErrorOption(outcomeExit),
            (failure) => isTaskTimedOut(failure) || isTaskSetupTimedOut(failure),
          );
        if (cleanupMayOutlastTimeout) {
          yield* FiberSet.run(
            taskRunsState.taskFibers,
            failRunWhenCleanupOutlastsTimeout(taskRunsState, taskName, timeoutDuration),
          );
        }
        return yield* outcomeExit;
      }),
    );
    const taskBodyStartedAtMilliseconds = yield* Deferred.await(
      taskRun.bodyStartedAtMillisecondsDeferred,
    );
    if (FromWorker.guards.TaskFiberServed(outcome)) {
      const servingAfterMilliseconds =
        (yield* Clock.currentTimeMillis) - taskBodyStartedAtMilliseconds;
      yield* printTaskLines(
        taskName,
        labelLine(
          "serving",
          null,
          `${nameTask(taskName)}, ${formatSeconds(servingAfterMilliseconds)}`,
        ),
      );
      return outcome.value;
    }

    yield* taskRunsState.markPassed(taskName);
    return outcome.value;
  }).pipe(
    (execution) =>
      awaitWorkerUnavailable === undefined
        ? execution
        : Effect.raceFirst(execution, awaitWorkerUnavailable),
    Effect.scoped,
    Effect.onExit((taskExit) =>
      Effect.gen(function* () {
        const taskRun = taskRunsState.runsByTaskName.get(taskName);
        const isOwnTaskRunMissing = taskRun === undefined || taskRun !== ownTaskRun;
        if (isOwnTaskRunMissing) {
          return;
        }

        taskRunsState.markEndedFromExit(taskName, taskExit);
        if (TaskRunOutcome.guards.Cancelled(taskRun.outcome)) {
          taskRun.taskSpan.event(RUN_ENDED_EVENT, yield* Clock.currentTimeNanos, {});
        }
        const failure = Exit.findErrorOption(taskExit);
        const failedUnreportedWithMoreThanInterrupts =
          Exit.isFailure(taskExit) &&
          !Cause.hasInterruptsOnly(taskExit.cause) &&
          !Option.exists(failure, isTaskTimedOut);
        if (failedUnreportedWithMoreThanInterrupts) {
          yield* reportTaskFailure(taskName, taskExit.cause);
        }
        const failureEndsRun = Option.isSome(failure) && endsRunDirectly(failure.value);
        if (failureEndsRun) {
          yield* (yield* StopState).recordFirstFailure(failure.value);
        }
        yield* taskRunsState.endTaskSpanAfterExecution(taskName);
      }),
    ),
  );
};
