import {
  Array as Arrays,
  Cause,
  Clock,
  Deferred,
  Duration,
  Effect,
  Exit,
  FiberSet,
  Match,
  Predicate,
  Result,
  Schema,
} from "effect";
import type { Fiber } from "effect";

import { filePathOfLocation } from "../../../../../../../shared/find-user-locations-in-stack-traces.ts";
import { dieOnInvariantFailure } from "../../../../../../../shared/invariant-errors.ts";
import { TASK_TRACE_LABEL_PREFIX } from "../../../../../../../shared/names-from-package-json.ts";
import type { TaskDefinition, TaskMadeInBody } from "../../../../../../../shared/rpc.ts";
import { TaskFileImportThrew, TaskSetupTimedOut } from "../../../../../../../shared/task-errors.ts";
import { discardTaskSpan, startTaskSpan } from "../../../../../../../shared/task-spans.ts";
import {
  AwaitedTaskFailed,
  TaskNotMadeWhileLoading,
  TaskWaitsOnItself,
} from "../../../../../../errors/index.ts";
import { failRun } from "../../../../../shared/fail-run.ts";
import {
  checkTaskMadeLate,
  checkTasksMadeWithName,
  importTaskFileLate,
} from "../../../../../shared/find-tasks-made-by-root-task-file.ts";
import {
  BrokenTasksFound,
  TaskIsolatedInBody,
  TaskMadeMoreThanOnce,
} from "../../../../../shared/main-thread-errors.ts";
import type { TaskDefinitionViolation } from "../../../../../shared/main-thread-errors.ts";
import { RunRootTaskConfig } from "../../../../../shared/provide-run-root-task-config.ts";
import { StopState } from "../../../../../shared/provide-stop-state.ts";
import { WorkerPool } from "../../../../../shared/provide-worker-pool.ts";
import type { FromWorker } from "../../../../../shared/provide-worker-pool.ts";
import { TaskOutputFiles } from "../../../../../shared/write-task-output-files.ts";
import { findAssignedWorkerId, lateRequestKey } from "../../../shared/define-task-run-state.ts";
import type { makeTaskRun, makeTaskRunsState } from "../../../shared/define-task-run-state.ts";
import { refuseOnTheMainThread } from "../../../shared/refuse-task-made-in-two-files.ts";
import { executeTask } from "./execute-task.ts";

const requestedTaskNotDiscovered = (requestedTaskName: string, requestingTaskName: string) =>
  new TaskNotMadeWhileLoading({ taskName: requestingTaskName, requestedTaskName });

const refuseBrokenTask = Effect.fn(function* (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  violations: Arrays.NonEmptyReadonlyArray<typeof TaskDefinitionViolation.Type>,
) {
  const brokenTasks = new BrokenTasksFound({ violations });
  yield* (yield* StopState).recordRunFailure(brokenTasks);
  yield* failRun(brokenTasks, taskRunsState.markFailed);
  return yield* new AwaitedTaskFailed({ awaitedTaskName: taskName });
});

const encodeDefectWithStack = Schema.encodeUnknownEffect(Schema.Defect({ includeStack: true }));

const encodeDefect = Schema.encodeUnknownEffect(Schema.Defect());

const readText = (read: () => unknown, unreadable: string) =>
  Result.getOrElse(
    Result.try(() => String(read())),
    () => unreadable,
  );

const findTaskMadeLateWithinSetupLimit = Effect.fn(function* (
  taskName: string,
  taskFilePath: string,
  timedOutTaskName: string,
) {
  const { setupLimit } = yield* RunRootTaskConfig;
  return yield* importTaskFileLate(taskFilePath).pipe(
    Effect.catchDefect((thrown) => {
      const readStack = () =>
        Result.getOrUndefined(
          Result.try(() => (Predicate.isError(thrown) ? thrown.stack : undefined)),
        );
      return encodeDefectWithStack(thrown).pipe(
        Effect.catchCause(() =>
          encodeDefect(thrown).pipe(
            Effect.map((encoded) => {
              const stack = readStack();
              const isEncodedObject =
                typeof encoded === "object" && encoded !== null && !Array.isArray(encoded);
              const keepsStack = isEncodedObject && typeof stack === "string";
              return keepsStack
                ? Object.fromEntries([...Object.entries(encoded), ["stack", stack]])
                : encoded;
            }),
          ),
        ),
        Effect.catchCause(() =>
          Effect.sync(() => {
            const stack = readStack();
            return {
              name: readText(() => (Predicate.isError(thrown) ? thrown.name : "Error"), "Error"),
              message: readText(
                () => (Predicate.isError(thrown) ? thrown.message : thrown),
                "the late import threw a value that could not be read",
              ),
              ...(typeof stack === "string" ? { stack } : {}),
            };
          }),
        ),
        Effect.flatMap((encoded) => Effect.fail(new TaskFileImportThrew({ thrown: encoded }))),
      );
    }),
    Effect.map(() => checkTaskMadeLate(taskName)),
    Effect.timeoutOrElse({
      duration: setupLimit,
      orElse: () =>
        Effect.fail(
          new TaskSetupTimedOut({
            taskName: timedOutTaskName,
            limitMilliseconds: Duration.toMillis(setupLimit),
            unfinishedStep: `loading ${taskFilePath}`,
          }),
        ),
    }),
  );
});

const publishTaskMadeLate = Effect.fn(function* (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  requestingTaskName: string,
  checked: Effect.Success<ReturnType<typeof findTaskMadeLateWithinSetupLimit>>,
) {
  if (Arrays.isReadonlyArrayNonEmpty(checked.violations)) {
    return yield* refuseBrokenTask(taskRunsState, taskName, checked.violations);
  }
  if (checked.discovered === null) {
    return yield* requestedTaskNotDiscovered(taskName, requestingTaskName);
  }
  taskRunsState.discoveredTasksByName.set(taskName, checked.discovered);
});

const checkRequestedFile = (taskName: string, taskFilePath: string, requestingTaskName: string) =>
  findTaskMadeLateWithinSetupLimit(taskName, taskFilePath, requestingTaskName).pipe(
    Effect.catchTags({
      TaskSetupTimedOut: (setupTimedOut) =>
        Effect.gen(function* () {
          const stopState = yield* StopState;
          yield* stopState.recordRunFailure(setupTimedOut);
          yield* stopState.recordFirstFailure(setupTimedOut);
          return yield* new AwaitedTaskFailed({ awaitedTaskName: taskName });
        }),
      TaskFileImportThrew: (threw) => Effect.die(threw.defect),
    }),
  );

const refuseTaskMadeAgainElsewhere = Effect.fn(function* (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  firstLocation: string,
  secondTaskFilePath: string,
  requestingTaskName: string,
) {
  const checked = yield* checkRequestedFile(taskName, secondTaskFilePath, requestingTaskName);
  const violations = Arrays.isReadonlyArrayNonEmpty(checked.violations)
    ? checked.violations
    : Arrays.make(
        new TaskMadeMoreThanOnce({ taskName, location: firstLocation, madeCount: 2 }),
        new TaskMadeMoreThanOnce({ taskName, location: secondTaskFilePath, madeCount: 2 }),
      );
  return yield* refuseBrokenTask(taskRunsState, taskName, violations);
});

const joinFromAnotherWorker = (joinedLocation: string, madeInBodyLocation: string) => ({
  joinedLocation,
  madeInBodyLocation,
});

const refuseJoinFromAnotherWorker = (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  { joinedLocation, madeInBodyLocation }: ReturnType<typeof joinFromAnotherWorker>,
) =>
  refuseBrokenTask(
    taskRunsState,
    taskName,
    Arrays.make(
      new TaskMadeMoreThanOnce({ taskName, location: joinedLocation, madeCount: 2 }),
      new TaskMadeMoreThanOnce({ taskName, location: madeInBodyLocation, madeCount: 2 }),
    ),
  );

const definitionOf = (
  discovered: ReturnType<Effect.Success<typeof makeTaskRunsState>["discoveredTasksByName"]["get"]>,
) => {
  if (discovered === undefined) {
    return null;
  }
  const { definitionFile, location } = discovered;
  return definitionFile === null ? null : { file: definitionFile, location };
};

const definitionConflict = (
  expected: typeof TaskDefinition.Type | null,
  requested: typeof TaskDefinition.Type | null,
) => {
  const isMadeInAnotherFile =
    expected !== null && requested !== null && expected.file !== requested.file;
  return isMadeInAnotherFile ? { expected, requested } : null;
};

const refuseClaim = (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  refusal: NonNullable<ReturnType<Parameters<typeof acquireOrJoin>[2]>["refusal"]>,
) =>
  Effect.flip(
    "expected" in refusal
      ? refuseOnTheMainThread(taskRunsState, taskName, refusal.requested.location ?? undefined, [
          refusal.expected.file,
          refusal.requested.file,
        ])
      : refuseBrokenTask(taskRunsState, taskName, refusal),
  ).pipe(Effect.map(Effect.fail));

const checkTaskMadeInBody = (
  taskName: string,
  requestingTaskName: string,
  madeInBody: typeof TaskMadeInBody.Type,
  definitionFile: string | null,
  workerId: number | null,
  discovered: Parameters<typeof definitionOf>[0],
) => {
  const isOnlyTaskWithNameOnWorker = madeInBody.locations.length === 1;
  const isAlreadyDiscovered = discovered?.madeOnWorkerId === workerId && isOnlyTaskWithNameOnWorker;
  if (isAlreadyDiscovered) {
    return { discovered, violations: [] };
  }
  const isDiscoveredTaskListedByWorker =
    discovered === undefined ||
    ((discovered.madeOnWorkerId === null || discovered.madeOnWorkerId === workerId) &&
      !isOnlyTaskWithNameOnWorker);
  const tasksMadeInBody = madeInBody.locations.map((location) => ({
    location: location ?? undefined,
    options: madeInBody.options,
    definitionFile,
  }));
  const checked = checkTasksMadeWithName(
    taskName,
    isDiscoveredTaskListedByWorker
      ? tasksMadeInBody
      : [
          {
            location: discovered.location,
            options: madeInBody.options,
            definitionFile: discovered.definitionFile,
          },
          ...tasksMadeInBody,
        ],
    workerId,
  );
  return {
    discovered: checked.discovered ?? discovered,
    violations: [
      ...checked.violations,
      ...(madeInBody.options.worker === "isolated"
        ? [new TaskIsolatedInBody({ taskName, madeInTaskName: requestingTaskName })]
        : []),
    ],
  };
};

const REQUESTED_TASK_EVENT = "requested task";

export const acquireOrJoin = <Success, Failure, Services>(
  taskResults: Map<
    string,
    {
      readonly filePath: string | null;
      readonly expected: typeof TaskDefinition.Type | null;
      readonly discovered: Parameters<typeof definitionOf>[0];
      readonly deferred: Deferred.Deferred<Success, Failure>;
    }
  >,
  taskName: string,
  prepareClaim: (
    existingResult:
      | {
          readonly expected: typeof TaskDefinition.Type | null;
          readonly discovered: Parameters<typeof definitionOf>[0];
        }
      | undefined,
  ) => {
    readonly filePath: string | null;
    readonly discovered: Parameters<typeof definitionOf>[0];
    readonly discoveredDefinition: typeof TaskDefinition.Type | null;
    readonly requestedDefinition: typeof TaskDefinition.Type | null;
    readonly madeInBody?: { readonly workerId: number; readonly location: string } | null;
    readonly refusal:
      | Arrays.NonEmptyReadonlyArray<typeof TaskDefinitionViolation.Type>
      | ReturnType<typeof definitionConflict>;
    readonly onClaimed?: (
      resultDeferred: Deferred.Deferred<Success, Failure>,
      isNewClaim: boolean,
    ) => void;
  },
  start: (
    resultDeferred: Deferred.Deferred<Success, Failure>,
    expected: typeof TaskDefinition.Type | null,
    discovered: Parameters<typeof definitionOf>[0],
  ) => Effect.Effect<void, never, Services>,
) =>
  Effect.gen(function* () {
    const existingResult = taskResults.get(taskName);
    const claim = prepareClaim(existingResult);
    if (claim.refusal !== null) {
      return Result.fail<
        | NonNullable<ReturnType<typeof prepareClaim>["refusal"]>
        | ReturnType<typeof joinFromAnotherWorker>
      >(claim.refusal);
    }
    if (existingResult !== undefined) {
      const { madeInBody } = claim;
      const isMadeInBodyOnAnotherWorker =
        madeInBody !== undefined &&
        madeInBody !== null &&
        existingResult.discovered?.madeOnWorkerId !== madeInBody.workerId;
      if (isMadeInBodyOnAnotherWorker) {
        return Result.fail<
          | NonNullable<ReturnType<typeof prepareClaim>["refusal"]>
          | ReturnType<typeof joinFromAnotherWorker>
        >(
          joinFromAnotherWorker(
            existingResult.expected?.location ??
              existingResult.discovered?.location ??
              existingResult.filePath ??
              madeInBody.location,
            madeInBody.location,
          ),
        );
      }
      claim.onClaimed?.(existingResult.deferred, false);
      return Result.succeed(existingResult.deferred);
    }
    const resultDeferred = Deferred.makeUnsafe<Success, Failure>();
    const { filePath, discovered, discoveredDefinition, requestedDefinition } = claim;
    const expected = discoveredDefinition ?? requestedDefinition;
    taskResults.set(taskName, { filePath, expected, discovered, deferred: resultDeferred });
    claim.onClaimed?.(resultDeferred, true);
    yield* start(resultDeferred, expected, discovered).pipe(
      Effect.onExit((startExit) =>
        Exit.isFailure(startExit)
          ? Deferred.failCause(resultDeferred, startExit.cause)
          : Effect.void,
      ),
    );
    return Result.succeed(resultDeferred);
  }).pipe(Effect.uninterruptible);

export const joinedWithoutConflict = <Success, Conflict, Services>(
  claimed: Effect.Effect<Result.Result<Success, Conflict>, never, Services>,
) =>
  claimed.pipe(
    Effect.flatMap(Effect.fromResult),
    dieOnInvariantFailure("task requests", "a request with no definition file never conflicts"),
  );

const isTaskFileImportThrew = Schema.is(TaskFileImportThrew);

const isImportThrowReason = <Failure>(reason: Cause.Reason<Failure>) =>
  Cause.isDieReason(reason) && isTaskFileImportThrew(reason.defect);

const isOtherDieReason = <Failure>(reason: Cause.Reason<Failure>) =>
  Cause.isDieReason(reason) && !isTaskFileImportThrew(reason.defect);

const isOwnReason = <Failure>(reason: Cause.Reason<Failure>) => !isImportThrowReason(reason);

const failIfImportThrow = (die: Cause.Die) =>
  isTaskFileImportThrew(die.defect) ? Cause.makeFailReason(die.defect) : die;

const failImportThrows = <Failure>(cause: Cause.Cause<Failure>) => {
  if (!cause.reasons.some(isImportThrowReason)) {
    return cause;
  }
  if (cause.reasons.some(isOtherDieReason)) {
    return Cause.fromReasons(cause.reasons.filter(isOwnReason));
  }
  return Cause.fromReasons<Failure | TaskFileImportThrew>(
    cause.reasons.map((reason) => (Cause.isDieReason(reason) ? failIfImportThrow(reason) : reason)),
  );
};

const makeLateLoad = (
  load: ReturnType<typeof findTaskMadeLateWithinSetupLimit>,
  publish: (
    checked: Effect.Success<ReturnType<typeof findTaskMadeLateWithinSetupLimit>>,
  ) => ReturnType<typeof publishTaskMadeLate>,
  dropClaim: (
    taskRun: Parameters<Effect.Success<typeof makeTaskRunsState>["dropRecord"]>[1] | null,
  ) => void,
  cancelsOfLateRequests: Effect.Success<typeof makeTaskRunsState>["cancelsOfLateRequests"],
): {
  stage: "dropped" | "loaded" | "loading";
  readonly load: typeof load;
  readonly publish: typeof publish;
  readonly waitingRequests: Set<string>;
  taskRun: Parameters<typeof dropClaim>[0];
  fiber: Fiber.Fiber<unknown, unknown> | null;
  readonly dropClaim: typeof dropClaim;
  readonly cancelsOfLateRequests: typeof cancelsOfLateRequests;
} => ({
  stage: "loading",
  load,
  publish,
  waitingRequests: new Set(),
  taskRun: null,
  fiber: null,
  dropClaim,
  cancelsOfLateRequests,
});

const settleLateLoad = (lateLoad: ReturnType<typeof makeLateLoad>) => {
  for (const waitingRequest of lateLoad.waitingRequests) {
    lateLoad.cancelsOfLateRequests.delete(waitingRequest);
  }
  lateLoad.waitingRequests.clear();
};

const dropLateLoad = (lateLoad: ReturnType<typeof makeLateLoad>) => {
  lateLoad.stage = "dropped";
  settleLateLoad(lateLoad);
  lateLoad.dropClaim(lateLoad.taskRun);
};

const lateLoadsByClaim = new WeakMap<
  Deferred.Deferred<
    Effect.Success<ReturnType<typeof executeTask>>,
    Effect.Error<ReturnType<typeof executeTask>>
  >,
  ReturnType<typeof makeLateLoad>
>();

const waitOnLateLoad = (lateLoad: ReturnType<typeof makeLateLoad>, waitingRequest: string) => {
  if (lateLoad.stage !== "loading") {
    return;
  }
  lateLoad.waitingRequests.add(waitingRequest);
  lateLoad.cancelsOfLateRequests.set(waitingRequest, () => {
    lateLoad.cancelsOfLateRequests.delete(waitingRequest);
    const wasWaiting = lateLoad.waitingRequests.delete(waitingRequest);
    const isLastWaitingRequest =
      wasWaiting && lateLoad.stage === "loading" && lateLoad.waitingRequests.size === 0;
    if (isLastWaitingRequest) {
      dropLateLoad(lateLoad);
      lateLoad.fiber?.interruptUnsafe();
    }
  });
};

const loadUnlessDropped = (
  taskName: string,
  lateLoad: ReturnType<typeof makeLateLoad>,
  taskSpan: Parameters<TaskOutputFiles["Service"]["recordTaskSpan"]>[1],
) =>
  Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      const loadExit = yield* Effect.exit(
        lateLoad.stage === "loading"
          ? restore(lateLoad.load).pipe(
              Effect.catchTag("TaskFileImportThrew", (threw) => Effect.die(threw)),
            )
          : Effect.interrupt,
      );
      const isTaskNotMade =
        Exit.isSuccess(loadExit) &&
        loadExit.value.discovered === null &&
        !Arrays.isReadonlyArrayNonEmpty(loadExit.value.violations);
      const isImportThrow =
        Exit.isFailure(loadExit) &&
        isTaskFileImportThrew(Result.getOrUndefined(Cause.findDefect(loadExit.cause)));
      const reachesOnlyRequesters =
        lateLoad.stage === "loading" && (isTaskNotMade || isImportThrow);
      if (reachesOnlyRequesters) {
        dropLateLoad(lateLoad);
      }
      if (lateLoad.stage === "dropped") {
        lateLoad.dropClaim(lateLoad.taskRun);
        const abandoned = isTaskNotMade ? lateLoad.publish(loadExit.value) : Effect.interrupt;
        return yield* Exit.isSuccess(loadExit) ? abandoned : loadExit;
      }
      lateLoad.stage = "loaded";
      settleLateLoad(lateLoad);
      yield* TaskOutputFiles.use((taskOutputFiles) =>
        taskOutputFiles.recordTaskSpan(taskName, taskSpan),
      );
      return yield* lateLoad.publish(yield* loadExit);
    }),
  );

const claimingLateLoad =
  (
    taskRunsState: Effect.Success<typeof makeTaskRunsState>,
    taskResults: Parameters<
      typeof acquireOrJoin<
        Effect.Success<ReturnType<typeof executeTask>>,
        Effect.Error<ReturnType<typeof executeTask>>,
        never
      >
    >[0],
    taskName: string,
    loadTask: {
      readonly load: Parameters<typeof makeLateLoad>[0];
      readonly publish: Parameters<typeof makeLateLoad>[1];
    } | null,
    waitingRequest: string,
    prepareClaim: Parameters<
      typeof acquireOrJoin<
        Effect.Success<ReturnType<typeof executeTask>>,
        Effect.Error<ReturnType<typeof executeTask>>,
        never
      >
    >[2],
  ): Parameters<
    typeof acquireOrJoin<
      Effect.Success<ReturnType<typeof executeTask>>,
      Effect.Error<ReturnType<typeof executeTask>>,
      never
    >
  >[2] =>
  (existingResult) => ({
    ...prepareClaim(existingResult),
    onClaimed: (resultDeferred, isNewClaim) => {
      const startsLateLoad = isNewClaim && loadTask !== null;
      if (startsLateLoad) {
        lateLoadsByClaim.set(
          resultDeferred,
          makeLateLoad(
            loadTask.load,
            loadTask.publish,
            (taskRun) => {
              if (taskRun !== null) {
                taskRunsState.dropRecord(taskName, taskRun);
                discardTaskSpan(taskRun.taskSpan);
              }
              const claim = taskResults.get(taskName);
              if (claim?.deferred === resultDeferred) {
                taskResults.delete(taskName);
                taskRunsState.claimsOfDroppedTasks.set(taskName, {
                  filePath: claim.filePath,
                  expected: claim.expected,
                });
              }
            },
            taskRunsState.cancelsOfLateRequests,
          ),
        );
      }
      const lateLoad = lateLoadsByClaim.get(resultDeferred);
      if (lateLoad !== undefined) {
        waitOnLateLoad(lateLoad, waitingRequest);
      }
    },
  });

const runTaskOnce = (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskResults: Parameters<
    typeof acquireOrJoin<
      Effect.Success<ReturnType<typeof executeTask>>,
      Effect.Error<ReturnType<typeof executeTask>>,
      never
    >
  >[0],
  taskName: string,
  prepareClaim: Parameters<
    typeof acquireOrJoin<
      Effect.Success<ReturnType<typeof executeTask>>,
      Effect.Error<ReturnType<typeof executeTask>>,
      never
    >
  >[2],
  requestingWorkerId: number | null,
  reserveParentWorker: boolean,
) =>
  acquireOrJoin(taskResults, taskName, prepareClaim, (resultDeferred, expected, discovered) =>
    Effect.gen(function* () {
      if (discovered !== undefined) {
        taskRunsState.discoveredTasksByName.set(taskName, discovered);
      }
      const taskSpan = yield* startTaskSpan("task", taskName, {
        parent: taskRunsState.runSpan,
        attributes: { [`${TASK_TRACE_LABEL_PREFIX}.task`]: taskName },
      });
      const taskRun = taskRunsState.createRecord(taskName, taskSpan);
      const lateLoad = lateLoadsByClaim.get(resultDeferred);
      if (lateLoad === undefined) {
        yield* TaskOutputFiles.use((taskOutputFiles) =>
          taskOutputFiles.recordTaskSpan(taskName, taskSpan),
        );
      } else {
        lateLoad.taskRun = taskRun;
      }
      const shouldReserve = requestingWorkerId !== null && reserveParentWorker;
      const reservation = shouldReserve
        ? yield* WorkerPool.use((pool) => pool.reserveWorkerForTask(requestingWorkerId, taskName))
        : null;
      const context = yield* Effect.context<RunRootTaskConfig | TaskOutputFiles>();
      const prepareTask =
        lateLoad === undefined ? Effect.void : loadUnlessDropped(taskName, lateLoad, taskSpan);
      const fiber = yield* FiberSet.run(
        taskRunsState.taskFibers,
        executeTask(
          taskRunsState,
          taskName,
          requestingWorkerId,
          prepareTask,
          reservation?.awaitUnavailable,
          expected?.file ?? null,
        ).pipe(Effect.withParentSpan(taskSpan)),
        { startImmediately: false },
      );
      if (lateLoad !== undefined) {
        lateLoad.fiber = fiber;
      }
      fiber.addObserver((taskExit) => {
        if (lateLoad !== undefined) {
          settleLateLoad(lateLoad);
          lateLoadsByClaim.delete(resultDeferred);
        }
        const finishUnstartedTask = Effect.suspend(() => {
          const isOwnUnfinishedRecord =
            !taskRun.hasExecutionEnded && taskRunsState.runsByTaskName.get(taskName) === taskRun;
          if (!isOwnUnfinishedRecord) {
            return Effect.void;
          }
          taskRunsState.markEndedFromExit(taskName, taskExit);
          return taskRunsState.endTaskSpanAfterExecution(taskName);
        });
        Effect.runForkWith(context)(
          finishUnstartedTask.pipe(
            Effect.ensuring(reservation?.finish ?? Effect.void),
            Effect.ensuring(Deferred.done(resultDeferred, taskExit)),
          ),
        );
      });
    }),
  );

const findDependencyPathToRequestingTask = (
  taskRunsByName: ReadonlyMap<string, ReturnType<typeof makeTaskRun>>,
  dependencyTaskName: string,
  requestingTaskName: string,
): readonly string[] | null => {
  const visitedTaskNames = new Set<string>();
  const findDependencyPath = (currentTaskName: string): readonly string[] | null => {
    if (currentTaskName === requestingTaskName) {
      return [currentTaskName];
    }
    if (visitedTaskNames.has(currentTaskName)) {
      return null;
    }

    visitedTaskNames.add(currentTaskName);
    for (const nextDependencyTaskName of taskRunsByName.get(currentTaskName)?.awaitedTaskNames ??
      []) {
      const remainingDependencyPath = findDependencyPath(nextDependencyTaskName);
      if (remainingDependencyPath !== null) {
        return [currentTaskName, ...remainingDependencyPath];
      }
    }
    return null;
  };
  return findDependencyPath(dependencyTaskName);
};

export const runRequestedTask = Effect.fn(function* (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskResults: Parameters<typeof runTaskOnce>[1],
  taskName: string,
) {
  const discoveredTask = taskRunsState.discoveredTasksByName.get(taskName);
  if (discoveredTask === undefined) {
    return yield* requestedTaskNotDiscovered(taskName, taskName);
  }
  const resultDeferred = yield* runTaskOnce(
    taskRunsState,
    taskResults,
    taskName,
    () => ({
      filePath: discoveredTask.filePath,
      discovered: discoveredTask,
      discoveredDefinition: definitionOf(discoveredTask),
      requestedDefinition: null,
      refusal: null,
    }),
    null,
    false,
  ).pipe(joinedWithoutConflict);
  return yield* Deferred.await(resultDeferred);
});

export const runRequestedDependencyTask = Effect.fn(function* (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskResults: Parameters<typeof runTaskOnce>[1],
  requested: typeof FromWorker.cases.TaskFiberRequestedTask.Type,
  workerId: number,
) {
  const {
    taskName: requestingTaskName,
    dependencyTaskName,
    dependencyTaskFilePath,
    dependencyTaskMadeInBody,
    dependencyTaskDefinition,
    dependencyUsesParentWorker,
  } = requested;
  const requestingTaskRun = taskRunsState.runsByTaskName.get(requestingTaskName);
  const bodyWorkerId =
    dependencyTaskMadeInBody === null
      ? null
      : yield* Effect.fromNullishOr(
          requestingTaskRun === undefined ? null : findAssignedWorkerId(requestingTaskRun.status),
        ).pipe(
          dieOnInvariantFailure(
            "task requests",
            "a task body that requests a task runs on a worker",
          ),
        );
  const prepareClaim: Parameters<typeof runTaskOnce>[3] = (currentClaim) => {
    const droppedClaim =
      currentClaim === undefined
        ? taskRunsState.claimsOfDroppedTasks.get(dependencyTaskName)
        : undefined;
    const claimed =
      currentClaim ??
      (droppedClaim === undefined ? undefined : { ...droppedClaim, discovered: undefined });
    const discovered = taskRunsState.discoveredTasksByName.get(dependencyTaskName);
    const isJoinOfKnownFiles =
      (claimed?.expected ?? null) !== null && dependencyTaskDefinition !== null;
    const recordOfLateImport = isJoinOfKnownFiles ? undefined : discovered;
    const madeInBody =
      dependencyTaskMadeInBody === null
        ? { discovered, violations: [] }
        : checkTaskMadeInBody(
            dependencyTaskName,
            requestingTaskName,
            dependencyTaskMadeInBody,
            dependencyTaskDefinition?.file ?? null,
            bodyWorkerId,
            claimed === undefined ? discovered : (claimed.discovered ?? recordOfLateImport),
          );
    const discoveredDefinition = definitionOf(discovered);
    const expected = claimed === undefined ? discoveredDefinition : claimed.expected;
    const isMadeInBodyOnWorker = dependencyTaskMadeInBody !== null && bodyWorkerId !== null;
    return {
      filePath: madeInBody.discovered?.filePath ?? dependencyTaskFilePath,
      discovered: madeInBody.discovered,
      discoveredDefinition,
      requestedDefinition: dependencyTaskDefinition,
      madeInBody: isMadeInBodyOnWorker
        ? {
            workerId: bodyWorkerId,
            location:
              dependencyTaskMadeInBody.locations[0] ??
              dependencyTaskDefinition?.location ??
              requestingTaskName,
          }
        : null,
      refusal:
        ((dependencyTaskMadeInBody?.locations.length ?? 1) === 1
          ? definitionConflict(expected, dependencyTaskDefinition)
          : null) ??
        (Arrays.isReadonlyArrayNonEmpty(madeInBody.violations) ? madeInBody.violations : null),
    };
  };
  const existingResult = taskResults.get(dependencyTaskName);
  const priorClaim = existingResult ?? taskRunsState.claimsOfDroppedTasks.get(dependencyTaskName);
  const preview = prepareClaim(existingResult);
  if (preview.refusal !== null) {
    return {
      awaitResult: yield* refuseClaim(taskRunsState, dependencyTaskName, preview.refusal),
    };
  }
  const discoveredWithName = preview.discovered;
  const firstFilePath = priorClaim?.filePath ?? discoveredWithName?.filePath ?? null;
  const firstDefinition =
    priorClaim === undefined ? preview.discoveredDefinition : priorClaim.expected;
  const isDefinitionFileUnknown = firstDefinition === null || dependencyTaskDefinition === null;
  const comparedFilePath = isDefinitionFileUnknown
    ? firstFilePath
    : (discoveredWithName?.filePath ?? null);
  const isMadeAgainElsewhere =
    dependencyTaskMadeInBody === null &&
    comparedFilePath !== null &&
    dependencyTaskFilePath !== null &&
    comparedFilePath !== dependencyTaskFilePath;
  if (isMadeAgainElsewhere) {
    return {
      awaitResult: refuseTaskMadeAgainElsewhere(
        taskRunsState,
        dependencyTaskName,
        discoveredWithName?.filePath === comparedFilePath
          ? discoveredWithName.location
          : comparedFilePath,
        dependencyTaskFilePath,
        requestingTaskName,
      ),
    };
  }
  const hasNoFileToDiscover = discoveredWithName === undefined && dependencyTaskFilePath === null;
  if (hasNoFileToDiscover) {
    return yield* requestedTaskNotDiscovered(dependencyTaskName, requestingTaskName);
  }
  const isMadeLate = discoveredWithName === undefined && dependencyTaskFilePath !== null;
  const loadTask = isMadeLate
    ? {
        load: findTaskMadeLateWithinSetupLimit(
          dependencyTaskName,
          dependencyTaskFilePath,
          dependencyTaskName,
        ),
        publish: (checked: Effect.Success<ReturnType<typeof findTaskMadeLateWithinSetupLimit>>) =>
          publishTaskMadeLate(taskRunsState, dependencyTaskName, requestingTaskName, checked),
      }
    : null;
  const isTaskRunInProgress =
    existingResult !== undefined && !Deferred.isDoneUnsafe(existingResult.deferred);
  if (isTaskRunInProgress) {
    const dependencyCycle = findDependencyPathToRequestingTask(
      taskRunsState.runsByTaskName,
      dependencyTaskName,
      requestingTaskName,
    );
    if (dependencyCycle !== null) {
      return yield* new TaskWaitsOnItself({
        taskName: requestingTaskName,
        cycle: [requestingTaskName, ...dependencyCycle],
      });
    }
  }
  requestingTaskRun?.taskSpan.event(REQUESTED_TASK_EVENT, yield* Clock.currentTimeNanos, {
    [`${TASK_TRACE_LABEL_PREFIX}.wanted_task`]: dependencyTaskName,
  });
  const requestingTaskDependencies = requestingTaskRun?.awaitedTaskNames;
  requestingTaskDependencies?.push(dependencyTaskName);
  const { rootTaskGroup } = yield* RunRootTaskConfig;
  const waitingRequest = lateRequestKey(
    workerId,
    requestingTaskName,
    requested.dependencyRequestId,
  );
  const stopWaiting = Effect.sync(() => {
    taskRunsState.cancelsOfLateRequests.get(waitingRequest)?.();
  });
  const requestingWorkerId = rootTaskGroup?.name === requestingTaskName ? null : workerId;
  const claimed = yield* runTaskOnce(
    taskRunsState,
    taskResults,
    dependencyTaskName,
    claimingLateLoad(
      taskRunsState,
      taskResults,
      dependencyTaskName,
      loadTask,
      waitingRequest,
      prepareClaim,
    ),
    requestingWorkerId,
    discoveredWithName === undefined
      ? dependencyUsesParentWorker
      : discoveredWithName.worker === "parent",
  );
  const endRequest = () => {
    if (requestingTaskDependencies !== undefined) {
      requestingTaskDependencies.splice(requestingTaskDependencies.indexOf(dependencyTaskName), 1);
    }
  };
  if (Result.isFailure(claimed)) {
    return {
      awaitResult:
        "madeInBodyLocation" in claimed.failure
          ? refuseJoinFromAnotherWorker(taskRunsState, dependencyTaskName, claimed.failure)
          : yield* refuseClaim(taskRunsState, dependencyTaskName, claimed.failure),
      endRequest,
    };
  }
  const claim = taskResults.get(dependencyTaskName);
  const claimedFilePath = claim?.filePath ?? null;
  const isClaimDefinitionFileUnknown =
    (claim?.expected ?? null) === null || dependencyTaskDefinition === null;
  const discoveredAfterClaim = taskRunsState.discoveredTasksByName.get(dependencyTaskName);
  const madeElsewhereAt = isClaimDefinitionFileUnknown
    ? claimedFilePath
    : (discoveredAfterClaim?.location ?? null);
  const isClaimedFromAnotherFile =
    dependencyTaskMadeInBody === null &&
    madeElsewhereAt !== null &&
    dependencyTaskFilePath !== null &&
    filePathOfLocation(madeElsewhereAt) !== dependencyTaskFilePath;
  if (isClaimedFromAnotherFile) {
    return {
      awaitResult: refuseTaskMadeAgainElsewhere(
        taskRunsState,
        dependencyTaskName,
        madeElsewhereAt,
        dependencyTaskFilePath,
        requestingTaskName,
      ).pipe(Effect.ensuring(stopWaiting)),
      endRequest,
    };
  }
  const isJoinedBeforeDiscovery =
    !isClaimDefinitionFileUnknown &&
    discoveredAfterClaim === undefined &&
    dependencyTaskMadeInBody === null &&
    claimedFilePath !== null &&
    dependencyTaskFilePath !== null &&
    claimedFilePath !== dependencyTaskFilePath;
  const awaitClaim = Deferred.await(claimed.success).pipe(
    Effect.catchCause((cause) => Effect.failCause(failImportThrows(cause))),
    Effect.mapBoth({
      onSuccess: (result) => structuredClone(result),
      onFailure: (failure) =>
        Match.value(failure).pipe(
          Match.tag("TaskNotMadeWhileLoading", () =>
            requestedTaskNotDiscovered(dependencyTaskName, requestingTaskName),
          ),
          Match.tag("TaskFileImportThrew", (threw) => threw),
          Match.orElse(() => new AwaitedTaskFailed({ awaitedTaskName: dependencyTaskName })),
        ),
    }),
  );
  return {
    awaitResult: isJoinedBeforeDiscovery
      ? checkRequestedFile(dependencyTaskName, dependencyTaskFilePath, requestingTaskName).pipe(
          Effect.flatMap((checked) =>
            Effect.gen(function* () {
              if (Arrays.isReadonlyArrayNonEmpty(checked.violations)) {
                return yield* refuseBrokenTask(
                  taskRunsState,
                  dependencyTaskName,
                  checked.violations,
                );
              }
              if (checked.discovered === null) {
                return yield* requestedTaskNotDiscovered(dependencyTaskName, requestingTaskName);
              }
            }),
          ),
          Effect.onError(() => stopWaiting),
          Effect.andThen(awaitClaim),
        )
      : awaitClaim,
    endRequest,
  };
});
