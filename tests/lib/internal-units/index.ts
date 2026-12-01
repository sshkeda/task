import { Task } from "@sshkeda/task";

import * as startupCancellationUnits from "./internal/cancels-runtime-startup.ts";
import * as cancelledWorkerRequests from "./internal/cleans-up-cancelled-worker-requests.ts";
import * as stopsBeforeStart from "./internal/cleans-up-when-stopped.ts";
import * as bunVersionRange from "./internal/configures-runtime-state-directory.ts";
import * as taskRunEnds from "./internal/ends-each-task-run-once.ts";
import * as taskLifecycleTypes from "./internal/enforces-task-lifecycle-types.ts";
import * as outputFileAppends from "./internal/keeps-each-task-output-in-a-file.ts";
import * as processListing from "./internal/lists-processes.ts";
import * as packageFields from "./internal/matches-its-package-json.ts";
import * as commandEnds from "./internal/owns-command-end-decisions.ts";
import * as leftoverProcessTransitions from "./internal/owns-leftover-process-transitions.ts";
import * as noTaskStartedDecisions from "./internal/owns-no-task-started-decisions.ts";
import * as shutdownTransitions from "./internal/owns-shutdown-transitions.ts";
import * as standardInputTransitions from "./internal/owns-standard-input-transitions.ts";
import * as supervisorTransitions from "./internal/owns-supervisor-transitions.ts";
import * as taskRunTransitions from "./internal/owns-task-run-transitions.ts";
import * as trackedProcessGroupTransitions from "./internal/owns-tracked-process-group-transitions.ts";
import * as workerLifeTransitions from "./internal/owns-worker-life-transitions.ts";
import * as runningLines from "./internal/prints-a-running-line-while-the-run-is-quiet.ts";
import * as refusalsPrintedOnce from "./internal/prints-a-task-made-in-two-files-once.ts";
import * as heldCommandOutput from "./internal/prints-command-output-when-asked-or-when-its-task-fails.ts";
import * as outputDecoding from "./internal/prints-lines-in-one-format.ts";
import * as taskErrorSources from "./internal/prints-task-errors.ts";
import * as taskLogBudgets from "./internal/prints-task-logs.ts";
import * as delayedRunLines from "./internal/prints-when-each-task-starts-and-ends.ts";
import * as traceFileOrderings from "./internal/records-run-traces.ts";
import * as definitionFiles from "./internal/records-the-file-that-makes-each-task.ts";
import * as killedOnce from "./internal/reports-each-killed-process-once.ts";
import * as runtimeBoundaryFailureUnits from "./internal/reports-runtime-boundary-failures.ts";
import * as supervisorSocketMessages from "./internal/reports-startup-resource-failures.ts";
import * as workingDirectoryRechecks from "./internal/runs-commands.ts";
import * as dependencyRequests from "./internal/runs-task-dependencies.ts";
import * as workerOptionOrderings from "./internal/runs-tasks-with-worker-options.ts";
import * as stopsBeforeReady from "./internal/supervises-each-run.ts";
import * as leftoverGroupRaces from "./internal/terminates-leftover-process-groups.ts";
import * as workerTraceWriter from "./internal/traces-workers-from-the-main-thread.ts";
import * as packedSourceRoots from "./internal/type-checks-a-strict-consumer-against-the-packed-source.ts";
import * as appendBatches from "./internal/writes-each-batch-of-lines-in-one-append.ts";

export const runtimeBoundaryFailureUnitSuite = Task.make({
  name: "runtime-boundary-failure-units",
  run: Task.all(runtimeBoundaryFailureUnits, { concurrency: 1 }),
});

export const INTERNAL_UNIT_TESTS = [
  startupCancellationUnits,
  cancelledWorkerRequests,
  stopsBeforeStart,
  bunVersionRange,
  outputFileAppends,
  traceFileOrderings,
  definitionFiles,
  runtimeBoundaryFailureUnitSuite,
  supervisorSocketMessages,
  workingDirectoryRechecks,
  stopsBeforeReady,
  workerTraceWriter,
  packedSourceRoots,
  taskRunEnds,
  taskLifecycleTypes,
  processListing,
  packageFields,
  commandEnds,
  leftoverProcessTransitions,
  noTaskStartedDecisions,
  shutdownTransitions,
  standardInputTransitions,
  supervisorTransitions,
  taskRunTransitions,
  trackedProcessGroupTransitions,
  workerLifeTransitions,
  runningLines,
  heldCommandOutput,
  outputDecoding,
  taskErrorSources,
  taskLogBudgets,
  delayedRunLines,
  killedOnce,
  dependencyRequests,
  refusalsPrintedOnce,
  workerOptionOrderings,
  leftoverGroupRaces,
  appendBatches,
];
