import { Cause, Effect } from "effect";

import { AwaitedTaskFailed } from "../../../../errors/index.ts";
import { failRun } from "../../../shared/fail-run.ts";
import { StopState } from "../../../shared/provide-stop-state.ts";
import type { makeTaskRunsState } from "./define-task-run-state.ts";

export const refuseOnTheMainThread = Effect.fn(function* (
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  location: string | undefined,
  definitionFiles: readonly [string, string],
) {
  const brokenTasks = taskRunsState.refusalOfDefinitionFiles(taskName, location, definitionFiles);
  yield* (yield* StopState).recordRunFailure(brokenTasks);
  yield* failRun(brokenTasks, taskRunsState.markFailed);
  return yield* new AwaitedTaskFailed({ awaitedTaskName: taskName });
}, Effect.uninterruptible);

export const refuseOnAWorker = <Failure, Services>(
  taskRunsState: Effect.Success<typeof makeTaskRunsState>,
  taskName: string,
  workerFailure: Parameters<StopState["Service"]["recordFirstFailure"]>[0],
  location: string | undefined,
  definitionFiles: readonly [string, string],
  answerTasksAwaitingIt: Effect.Effect<void, Failure, Services>,
) =>
  Effect.gen(function* () {
    const stopState = yield* StopState;
    yield* stopState.recordTaskFailure(taskName, Cause.fail(workerFailure), []);
    const brokenTasks = taskRunsState.refusalOfDefinitionFiles(taskName, location, definitionFiles);
    yield* stopState.recordRunFailure(brokenTasks);
    yield* stopState.recordFirstFailureBeforeWaking(brokenTasks);
    yield* taskRunsState.markFailed(taskName, workerFailure);
    yield* answerTasksAwaitingIt.pipe(Effect.ensuring(stopState.recordFirstFailure(brokenTasks)));
  }).pipe(Effect.uninterruptible);
