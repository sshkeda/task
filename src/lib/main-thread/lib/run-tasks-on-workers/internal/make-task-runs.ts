import {
  Cause,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  FiberSet,
  Option,
  Schema,
  Stream,
} from "effect";
import type { FileSystem, Path } from "effect";

import { TASK_PACKAGE } from "../../../../../shared/task-package.ts";
import { failRunOnFailure, failTask } from "../../../shared/fail-run.ts";
import {
  ServingTaskRequestsItself,
  StopRequested,
  TaskCleanupCutOff,
} from "../../../shared/main-thread-errors.ts";
import { DiscoveredTasks } from "../../../shared/provide-discovered-tasks.ts";
import { ProcessGroups } from "../../../shared/provide-process-groups.ts";
import type { RunRootTaskConfig } from "../../../shared/provide-run-root-task-config.ts";
import { StopState } from "../../../shared/provide-stop-state.ts";
import { WorkerPool } from "../../../shared/provide-worker-pool.ts";
import type { FromWorker, WorkerEvent } from "../../../shared/provide-worker-pool.ts";
import { reportTaskFailure } from "../../../shared/report-task-failure.ts";
import { TaskOutputFiles } from "../../../shared/write-task-output-files.ts";
import type { TraceFile } from "../../../shared/write-trace-file.ts";
import {
  runRequestedTask,
  runRequestedDependencyTask,
} from "../lib/run-requested-task-once/index.ts";
import { makeTaskRunsState } from "../shared/define-task-run-state.ts";
import { isInBody, TaskRunOutcome, TaskRunStatus } from "../shared/define-task-run-status.ts";
import { hasCleanupLimitPassed, TaskStopEvent } from "../shared/define-task-stop-stage.ts";
import { interruptDependencyRequests, stopTask } from "../shared/stop-task.ts";
import { splitWorkerEvents } from "./handle-worker-events.ts";

const isStopRequested = Schema.is(StopRequested);

export const makeTaskRuns = Effect.gen(function* () {
  const taskExecutionServices = yield* Effect.context<
    | FileSystem.FileSystem
    | Path.Path
    | ProcessGroups
    | RunRootTaskConfig
    | StopState
    | TaskOutputFiles
    | TraceFile
    | WorkerPool
  >();
  const taskRunsState = yield* makeTaskRunsState;
  const { tasksByName } = yield* DiscoveredTasks;
  for (const [taskName, discoveredTask] of tasksByName ?? []) {
    taskRunsState.discoveredTasksByName.set(taskName, discoveredTask);
  }
  yield* (yield* StopState).readTaskLocationsFrom(taskRunsState.discoveredTasksByName);
  yield* (yield* TaskOutputFiles).readAwaitedTasksFrom(taskRunsState.runsByTaskName);
  const taskResults: Parameters<typeof runRequestedTask>[1] = new Map();
  const {
    discoveredTasksByName,
    taskNamesWhoseFailureReachedAnAwaitingTask,
    runsByTaskName: taskRunsByName,
    markFailed,
  } = taskRunsState;
  const prepareDependencyRequest = (
    requested: typeof FromWorker.cases.TaskFiberRequestedTask.Type,
    workerId: number,
  ) =>
    runRequestedDependencyTask(taskRunsState, taskResults, requested, workerId).pipe(
      Effect.map((request) => ({
        ...request,
        awaitResult: request.awaitResult.pipe(Effect.provide(taskExecutionServices)),
      })),
      Effect.catch((error) => Effect.succeed({ awaitResult: Effect.fail(error) })),
      Effect.provide(taskExecutionServices),
    );
  const handleWorkerEvents = (events: readonly (typeof WorkerEvent.Type)[]) =>
    Effect.forEach(
      splitWorkerEvents(
        taskRunsState,
        prepareDependencyRequest,
        {
          workers: Context.get(taskExecutionServices, WorkerPool),
          processes: Context.get(taskExecutionServices, ProcessGroups),
        },
        events,
      ),
      (step) => step.pipe(failRunOnFailure(markFailed), Effect.provide(taskExecutionServices)),
      { discard: true },
    );
  const stopAll = Effect.gen(function* () {
    const stopState = yield* StopState;
    const isEndedByAStop = isStopRequested(yield* stopState.outcome);
    yield* stopState.begin;
    if (isEndedByAStop) {
      for (const [taskName, taskRun] of taskRunsByName) {
        if (TaskRunStatus.guards.Serving(taskRun.status)) {
          yield* taskRunsState.markServedStopped(taskName);
        }
      }
    }
    yield* FiberSet.clear(taskRunsState.taskFibers);
    yield* Effect.forEach(
      taskRunsByName.values(),
      (taskRun) =>
        taskRun.stop
          .move(TaskStopEvent.cases.EndRun.make({}))
          .pipe(
            Effect.flatMap(([, action]) =>
              action === "interruptRequests"
                ? interruptDependencyRequests(
                    taskRun,
                    Context.get(taskExecutionServices, WorkerPool),
                  )
                : Effect.void,
            ),
          ),
      { discard: true },
    );
    const workerWatches = yield* FiberSet.make<void, never>();
    const unorderedStops = Array.from(taskRunsByName, ([taskName, taskRun]) => ({
      taskName,
      isServing: TaskRunStatus.guards.Serving(taskRun.status),
      isCompleted: TaskRunOutcome.guards.Passed(taskRun.outcome),
      requestedTaskNames: taskRun.bodyRequestedTaskNames,
      stopped: Deferred.makeUnsafe<void>(),
    }));
    const stopsByTaskName = new Map(unorderedStops.map((stop) => [stop.taskName, stop]));
    const requestersByStop = new Map(
      unorderedStops.map((stop) => [stop, new Array<(typeof unorderedStops)[number]>()]),
    );
    for (const requester of unorderedStops) {
      for (const taskName of requester.requestedTaskNames) {
        const requested = stopsByTaskName.get(taskName);
        if (requested !== undefined) {
          requestersByStop.get(requested)?.push(requester);
        }
      }
    }
    const servingTasksReachedByStop = new Map(
      unorderedStops.map((stop) => [stop, new Array<(typeof unorderedStops)[number]>()]),
    );
    for (const served of unorderedStops.filter((stop) => stop.isServing)) {
      const reached = new Set<(typeof unorderedStops)[number]>();
      const toWalk = [served];
      for (const stop of toWalk) {
        for (const requester of requestersByStop.get(stop) ?? []) {
          if (!reached.has(requester)) {
            reached.add(requester);
            if (requester !== served) {
              servingTasksReachedByStop.get(requester)?.push(served);
            }
            if (requester.isCompleted) {
              toWalk.push(requester);
            }
          }
        }
      }
    }
    const findServingTasksReachedBy = (requester: (typeof unorderedStops)[number]) =>
      servingTasksReachedByStop.get(requester) ?? [];
    const requestedBeforeRequesters = new Array<(typeof unorderedStops)[number]>();
    const visitedStops = new Set<(typeof unorderedStops)[number]>();
    const requestPath = new Array<(typeof unorderedStops)[number]>();
    const servingCycles = new Array<ServingTaskRequestsItself>();
    const visit = (stop: (typeof unorderedStops)[number]) => {
      if (visitedStops.has(stop)) {
        return;
      }
      visitedStops.add(stop);
      requestPath.push(stop);
      for (const requested of findServingTasksReachedBy(stop)) {
        if (requestPath.includes(requested)) {
          servingCycles.push(
            new ServingTaskRequestsItself({
              taskName: stop.taskName,
              cycle: [stop, ...requestPath.slice(requestPath.indexOf(requested))].map(
                (cycleStop) => cycleStop.taskName,
              ),
            }),
          );
        }
        visit(requested);
      }
      requestPath.pop();
      requestedBeforeRequesters.push(stop);
    };
    for (const stop of unorderedStops) {
      visit(stop);
    }
    yield* Effect.forEach(
      servingCycles,
      (servingCycle) =>
        stopState
          .recordFirstFailure(servingCycle)
          .pipe(Effect.andThen(failTask(servingCycle, markFailed))),
      { discard: true },
    );
    const stops = requestedBeforeRequesters.toReversed();
    const earlierStops = new Set<(typeof unorderedStops)[number]>();
    const earlierRequestersByStop = new Map<
      (typeof unorderedStops)[number],
      (typeof unorderedStops)[number][]
    >();
    for (const requester of stops) {
      earlierStops.add(requester);
      for (const served of findServingTasksReachedBy(requester)) {
        if (!earlierStops.has(served)) {
          const earlierRequesters = earlierRequestersByStop.get(served) ?? [];
          earlierRequesters.push(requester);
          earlierRequestersByStop.set(served, earlierRequesters);
        }
      }
    }
    yield* Effect.forEach(
      stops,
      (stop) =>
        Effect.forEach(
          earlierRequestersByStop.get(stop) ?? [],
          (requester) => Deferred.await(requester.stopped),
          { discard: true },
        ).pipe(
          Effect.andThen(
            stopTask(
              taskRunsState,
              stop.taskName,
              (watch) => FiberSet.run(workerWatches, watch).pipe(Effect.asVoid),
              {
                workers: Context.get(taskExecutionServices, WorkerPool),
                processes: Context.get(taskExecutionServices, ProcessGroups),
              },
            ),
          ),
          failRunOnFailure(markFailed),
          Effect.ensuring(Deferred.done(stop.stopped, Exit.void)),
        ),
      { concurrency: "unbounded", discard: true },
    );
  }).pipe(Effect.scoped, Effect.provide(taskExecutionServices));
  const findTaskNamesStillInBodyOrCleanup = Effect.sync(() =>
    [...taskRunsByName]
      .filter(
        ([, taskRun]) =>
          isInBody(taskRun.status) && !hasCleanupLimitPassed(taskRun.stop.readStage()),
      )
      .map(([taskName]) => taskName),
  );
  const reportStopsCutOff = (cutOffTaskNames: readonly string[]) =>
    Effect.forEach(
      cutOffTaskNames,
      (taskName) => {
        const cutOff = new TaskCleanupCutOff({ taskName });
        return markFailed(taskName, cutOff).pipe(
          Effect.andThen(taskRunsState.recordCleanupFailure(taskName, cutOff)),
          Effect.andThen(reportTaskFailure(taskName, Cause.fail(cutOff))),
        );
      },
      { discard: true },
    ).pipe(Effect.provide(taskExecutionServices));
  const endRun = Effect.fn(function* (workerEventHandlingFiber: Fiber.Fiber<void>) {
    const shutdown = yield* StopState;
    const workerPool = Context.get(taskExecutionServices, WorkerPool);
    yield* stopAll.pipe(Effect.raceFirst(shutdown.awaitForcedStop));
    const processGroups = Context.get(taskExecutionServices, ProcessGroups);
    const killAllProcessGroups = shutdown.isForced.pipe(
      Effect.flatMap(processGroups.killAll),
      failRunOnFailure(markFailed),
    );
    const finalizerCommandsWouldEndUnreportedWithTheirWorkers = yield* shutdown.isForced;
    if (finalizerCommandsWouldEndUnreportedWithTheirWorkers) {
      yield* workerPool.awaitPostedBodyStartsHandled;
      const cutOffTaskNames = yield* findTaskNamesStillInBodyOrCleanup;
      yield* workerPool.terminateAllWorkers;
      yield* killAllProcessGroups;
      yield* reportStopsCutOff(cutOffTaskNames);
    }
    yield* workerPool.requestExitOfAllWorkers;
    const workersGone = yield* Deferred.make<false>();
    yield* Effect.all(
      [
        workerPool.awaitWorkerShutdown.pipe(Effect.ensuring(Deferred.succeed(workersGone, false))),
        Effect.raceFirst(
          shutdown.awaitForcedStop.pipe(Effect.as(true)),
          Deferred.await(workersGone),
        ).pipe(Effect.flatMap((forced) => (forced ? killAllProcessGroups : Effect.void))),
      ],
      { concurrency: "unbounded", discard: true },
    );
    yield* killAllProcessGroups;
    yield* Fiber.await(workerEventHandlingFiber);
    return yield* shutdown.outcome;
  });
  return {
    requestRootTaskResult: (taskName: string) =>
      runRequestedTask(taskRunsState, taskResults, taskName).pipe(
        Effect.tapError(() =>
          Effect.sync(() => taskNamesWhoseFailureReachedAnAwaitingTask.add(taskName)),
        ),
        Effect.provide(taskExecutionServices),
      ),
    handleWorkerEventsAsTheyArrive: Effect.suspend(() =>
      Context.get(taskExecutionServices, WorkerPool).events.pipe(
        Stream.groupByKey((workerEvent) => workerEvent.workerId),
        Stream.mapEffect(([, events]) => Stream.runForEachArray(events, handleWorkerEvents), {
          concurrency: "unbounded",
        }),
        Stream.runDrain,
      ),
    ),
    endRun,
    awaitServingTaskClosure: (taskName: string) =>
      Effect.gen(function* () {
        const taskRun = taskRunsByName.get(taskName);
        const isNotServing = taskRun === undefined || !TaskRunStatus.guards.Serving(taskRun.status);
        if (isNotServing) {
          return;
        }
        yield* Deferred.await(taskRun.bodyFinishedDeferred);
      }),
    markFailed,
    describeOwnWork: (nowMilliseconds: number) =>
      Effect.gen(function* () {
        const ownWork: { readonly taskName: string; readonly milliseconds: number }[] = [];
        for (const [taskName, taskRun] of taskRunsByName) {
          const isRunningItsBodyOrCleanup =
            TaskRunStatus.guards.Running(taskRun.status) ||
            TaskRunStatus.guards.Failing(taskRun.status);
          const isDoingOwnWork =
            isRunningItsBodyOrCleanup &&
            taskRun.requestFibersByDependencyRequestId.size === 0 &&
            !taskRun.hasEnded;
          const bodyStartedAtMilliseconds = isDoingOwnWork
            ? yield* Deferred.poll(taskRun.bodyStartedAtMillisecondsDeferred).pipe(
                Effect.flatMap(Effect.transposeOption),
              )
            : Option.none();
          if (Option.isSome(bodyStartedAtMilliseconds)) {
            ownWork.push({
              taskName,
              milliseconds:
                nowMilliseconds -
                bodyStartedAtMilliseconds.value -
                taskRun.bodyWaitingOnRequestedTasks.readMilliseconds(nowMilliseconds),
            });
          }
        }
        const endedTaskCount = [...taskRunsByName.values()].filter(
          (taskRun) => taskRun.hasEnded,
        ).length;
        return { ownWork, endedTaskCount };
      }),
    counts: Effect.gen(function* () {
      const startedWorkerCount = yield* Context.get(taskExecutionServices, WorkerPool)
        .startedWorkerCount;
      const taskRuns = [...taskRunsByName];
      const taskNames = [...new Set([...discoveredTasksByName.keys(), ...taskRunsByName.keys()])];
      return {
        total: taskRunsByName.size,
        taskNames: taskRuns.map(([taskName]) => taskName),
        failedTaskNames: taskNames.filter((taskName) => {
          const taskRun = taskRunsByName.get(taskName);
          return (
            taskRun !== undefined &&
            TaskRunOutcome.guards.Failed(taskRun.outcome) &&
            !taskRun.outcome.causedByAwaitedTasks
          );
        }),
        stoppedTaskNames: taskNames.filter((taskName) => {
          const taskRun = taskRunsByName.get(taskName);
          return taskRun !== undefined && TaskRunOutcome.guards.Cancelled(taskRun.outcome);
        }),
        unawaitedFailedTaskNames: taskRuns
          .filter(
            ([taskName, taskRun]) =>
              TaskRunOutcome.guards.Failed(taskRun.outcome) &&
              !taskNamesWhoseFailureReachedAnAwaitingTask.has(taskName),
          )
          .map(([taskName]) => taskName),
        startedWorkerCount,
      };
    }),
  };
});

export class TaskRuns extends Context.Service<TaskRuns, Effect.Success<typeof makeTaskRuns>>()(
  `${TASK_PACKAGE.name}/TaskRuns`,
) {}
