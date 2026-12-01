import { Effect } from "effect";
import type { Stream } from "effect";
import { constVoid } from "effect/Function";

import type { splitWorkerEvents } from "../../src/lib/main-thread/lib/run-tasks-on-workers/internal/handle-worker-events.ts";
import type { stopTask } from "../../src/lib/main-thread/lib/run-tasks-on-workers/shared/stop-task.ts";
import type { ProcessGroups } from "../../src/lib/main-thread/shared/provide-process-groups.ts";
import type { StopState } from "../../src/lib/main-thread/shared/provide-stop-state.ts";
import type { WorkerPool } from "../../src/lib/main-thread/shared/provide-worker-pool.ts";
import type { TraceFile } from "../../src/lib/main-thread/shared/write-trace-file.ts";

export const FAKE_SERVICES_FILE = import.meta.path;

const notFaked = (member: string) => () => Effect.die(`${member} is not faked`);

export const makeStopPortsThatOnlyKill = (
  kill: Parameters<typeof stopTask>[3]["processes"]["killForTask"],
): Parameters<typeof stopTask>[3] => ({
  workers: {
    stopTaskFiber: () => Effect.succeed(true),
    awaitAnswer: () => Effect.never,
    requestWorkerTermination: () => Effect.void,
    answerDependencyRequest: notFaked("answerDependencyRequest"),
  },
  processes: { killForTask: kill },
});

export const makeCountedWorkerPool = (choices: {
  readonly select: (
    recordAssignment: Parameters<WorkerPool["Service"]["selectWorkerIdForTask"]>[2],
  ) => ReturnType<WorkerPool["Service"]["selectWorkerIdForTask"]>;
  readonly stop: (taskName: string) => Effect.Effect<unknown>;
}) => {
  const calls = {
    startTaskFiber: 0,
    stopTaskFiber: 0,
    requestWorkerTermination: 0,
    killForTask: 0,
    recordTaskEnded: 0,
  };
  const workerPool = {
    selectWorkerIdForTask: (_taskName, _readWorkerLoad, recordAssignment) =>
      choices.select(recordAssignment),
    startTaskFiber: () =>
      Effect.sync(() => {
        calls.startTaskFiber++;
        return true;
      }),
    stopTaskFiber: (_workerId, taskName) =>
      Effect.suspend(() => {
        calls.stopTaskFiber++;
        return choices.stop(taskName);
      }).pipe(Effect.as(true)),
    awaitAnswer: () => Effect.never,
    requestWorkerTermination: () =>
      Effect.sync(() => {
        calls.requestWorkerTermination++;
      }),
    recordTaskEnded: () =>
      Effect.sync(() => {
        calls.recordTaskEnded++;
      }),
  } satisfies Pick<
    WorkerPool["Service"],
    | "awaitAnswer"
    | "recordTaskEnded"
    | "requestWorkerTermination"
    | "selectWorkerIdForTask"
    | "startTaskFiber"
    | "stopTaskFiber"
  >;
  const processGroups = {
    killForTask: () =>
      Effect.sync(() => {
        calls.killForTask++;
      }),
  } satisfies Pick<ProcessGroups["Service"], "killForTask">;
  return {
    calls,
    workerPool,
    processGroups,
    stopPorts: {
      workers: { ...workerPool, answerDependencyRequest: notFaked("answerDependencyRequest") },
      processes: processGroups,
    } satisfies Parameters<typeof stopTask>[3],
  };
};

export const makeUnusedWorkerPool = (): Pick<WorkerPool["Service"], never> => ({});

export const makeRecordingWorkerPool = (recorded: {
  readonly reserved: (workerId: number) => void;
  readonly selected: (requiredWorkerId: number | null, isIsolated: boolean) => void;
  readonly started: (
    start: Parameters<WorkerPool["Service"]["startTaskFiber"]>[1],
  ) => Effect.Effect<boolean>;
}): Pick<
  WorkerPool["Service"],
  "recordTaskEnded" | "reserveWorkerForTask" | "selectWorkerIdForTask" | "startTaskFiber"
> => ({
  reserveWorkerForTask: (workerId) =>
    Effect.sync(() => {
      recorded.reserved(workerId);
      return { finish: Effect.succeed(true), awaitUnavailable: Effect.never };
    }),
  selectWorkerIdForTask: (
    _taskName,
    _readWorkerLoad,
    recordAssignment,
    requiredWorkerId,
    isIsolated,
  ) =>
    Effect.sync(() => {
      recorded.selected(requiredWorkerId, isIsolated);
    }).pipe(
      Effect.andThen(recordAssignment(requiredWorkerId ?? 0)),
      Effect.as(requiredWorkerId ?? 0),
    ),
  startTaskFiber: (_workerId, start) => recorded.started(start),
  recordTaskEnded: () => Effect.void,
});

export const makeUnusedProcessGroups = (): Parameters<
  typeof splitWorkerEvents
>[2]["processes"] => ({
  killForTask: notFaked("killForTask"),
  record: notFaked("record"),
  recordLeaderExit: notFaked("recordLeaderExit"),
  claimProcessesToReport: notFaked("claimProcessesToReport"),
});

export const makeWorkerEventPortsThatReleaseBytes = (): Parameters<
  typeof splitWorkerEvents
>[2] => ({
  workers: {
    releaseTaskOutputBytes: () => Effect.void,
    acknowledgeProcessRecorded: notFaked("acknowledgeProcessRecorded"),
    answerDependencyRequest: notFaked("answerDependencyRequest"),
    answerReportClaim: notFaked("answerReportClaim"),
    answerStandardInputRead: notFaked("answerStandardInputRead"),
    failPendingWorkerReservations: notFaked("failPendingWorkerReservations"),
    recordBodyStartHandled: notFaked("recordBodyStartHandled"),
    recordTaskEnded: notFaked("recordTaskEnded"),
  },
  processes: makeUnusedProcessGroups(),
});

export const makeWorkerPoolOfEvents = (
  events: WorkerPool["Service"]["events"] extends Stream.Stream<infer Event, infer Failure>
    ? Stream.Stream<Event, Failure>
    : never,
): Pick<WorkerPool["Service"], "events" | "releaseTaskOutputBytes"> => ({
  events,
  releaseTaskOutputBytes: () => Effect.void,
});

export const makeTraceFileOfWorkerLogRecords = (): Pick<
  TraceFile["Service"],
  "writeWorkerLogRecord"
> => ({ writeWorkerLogRecord: constVoid });

export const makeStopStateThatReadsNoLocations = (): Pick<
  StopState["Service"],
  "readTaskLocationsFrom"
> => ({ readTaskLocationsFrom: () => Effect.void });
