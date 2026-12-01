import { expect } from "bun:test";

import { Effect } from "effect";

import { write } from "../shared/access-files.ts";
import {
  AWAIT_SIGNALS_SOURCE,
  AWAIT_TASK_FILE_LINE_STARTING_SOURCE,
} from "../shared/await-signals-in-fixtures.ts";
import { EXIT_CODE_AFTER_SIGINT } from "../shared/exit-codes-after-stop-signals.ts";
import { expectOneOfTheOrders, withEitherEndFirst } from "../shared/expect-one-of-the-orders.ts";
import { failureAsValue } from "../shared/failure-as-value.ts";
import { listTaskBodiesOnWorkers } from "../shared/list-task-bodies-on-workers.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { readAttribute, readProjectRunsDirectory, readTraces } from "../shared/read-trace-files.ts";
import { runMainWithArguments } from "../shared/run-main-with-arguments.ts";
import { runTaskProcess, startTaskProcess } from "../shared/run-task-processes.ts";
import { linesBetweenTheRunLines } from "../shared/split-run-lines.ts";
import { typeCheckSource } from "../shared/type-check-source.ts";

const ONE_WORKER = Object.freeze({ SSHKEDA_TASK_WORKERS: "1" });

const FOUR_WORKERS = Object.freeze({ SSHKEDA_TASK_WORKERS: "4" });

const NAMED_GROUP_WORKER_COUNT = 2;

const MISSING_TIMESTAMP = 0n;

const FILE_SIGNALS = `${AWAIT_SIGNALS_SOURCE}
const signal = (path: string) => Effect.sync(() => writeFileSync(path, ""));
`;

const expectTasksOnDifferentWorkers = (
  trace: Effect.Success<ReturnType<typeof readTraces>>[number] | undefined,
  taskNames: readonly string[],
) => {
  const workers = taskNames.map((taskName) =>
    readAttribute(trace?.findTaskSpan("body", taskName)?.attributes ?? [], "sshkeda_task.worker"),
  );
  expect(workers.every((worker) => typeof worker === "number")).toBe(true);
  expect(new Set(workers).size).toBe(taskNames.length);
};

const makeChangingProject = (worker?: "isolated") =>
  makeProject({
    "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const changer = Task.make({
  name: "changer",
  ${worker === undefined ? "" : `worker: "${worker}",`}
  run: Effect.sync(() => {
    const original = Error.prepareStackTrace;
    Error.prepareStackTrace = function replaced(error, frames) {
      return original === undefined ? \`\${String(error)}\\n    at \${frames.join("\\n    at ")}\` : original(error, frames);
    };
    globalThis.changedByTask = "changer";
  }),
});
const reader = Task.make({
  name: "reader",
  run: Effect.suspend(() =>
    Effect.log(\`prepareStackTrace replaced: \${Error.prepareStackTrace?.name === "replaced"}, global: \${String(globalThis.changedByTask)}\`),
  ),
});
export default Task.make({
  name: "main",
  run: Effect.gen(function* () {
    yield* changer;
    yield* reader;
  }),
});
`,
  });

export const sharedWorkerKeepsChanges = makeTest(
  "with one worker, a task that replaces Error.prepareStackTrace and sets a global leaves both for the next task on the shared worker",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runTaskProcess(yield* makeChangingProject(), "main.ts", ONE_WORKER);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain(
        "[reader] prepareStackTrace replaced: true, global: changer\n",
      );
    }),
  ),
);

export const isolatedWorkerDropsChanges = makeTest(
  'with one worker, a task with worker: "isolated" leaves its changes on its own worker',
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeChangingProject("isolated");
      const ran = yield* runTaskProcess(project, "main.ts", ONE_WORKER);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain(
        "[reader] prepareStackTrace replaced: false, global: undefined\n",
      );
      expect(ran.standardError).toMatch(/^passed: 3 tasks, [\d.]+s$/mu);
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "changer on 1",
        "main on 0",
        "reader on 0",
      ]);
    }),
  ),
);

export const inheritedIsolatedWorker = makeTest(
  'with one worker, a task whose definition inherits worker: "isolated" from a getter on its class, or owns it as a non-enumerable property, runs on its own worker',
  Effect.scoped(
    Effect.gen(function* () {
      for (const changerSource of [
        `class ChangerDefinition {
  name = "changer";
  run = Effect.sync(() => {
    globalThis.changedByTask = "changer";
  });
  get worker() {
    return "isolated";
  }
}
const changer = Task.make(new ChangerDefinition());`,
        `const changer = Task.make(
  Object.defineProperty(
    {
      name: "changer",
      run: Effect.sync(() => {
        globalThis.changedByTask = "changer";
      }),
    },
    "worker",
    { value: "isolated" },
  ),
);`,
      ]) {
        const project = yield* makeProject({
          "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${changerSource}
const reader = Task.make({
  name: "reader",
  run: Effect.suspend(() => Effect.log(\`global: \${String(globalThis.changedByTask)}\`)),
});
export default Task.make({
  name: "main",
  run: Effect.gen(function* () {
    yield* changer;
    yield* reader;
  }),
});
`,
        });
        const ran = yield* runTaskProcess(project, "main.ts", ONE_WORKER);
        expect(ran.exitCode, ran.standardError).toBe(0);
        expect(ran.standardError.split("\n")).toContain("[reader] global: undefined");
        const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
        expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
          "changer on 1",
          "main on 0",
          "reader on 0",
        ]);
      }
    }),
  ),
);

export const isolatedWorkerEnds = makeTest(
  "a worker exits after its isolated task ends and keeps the last output it printed",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const compile = Task.make({
  name: "compile",
  worker: "isolated",
  run: Effect.sync(() => {
    process.on("exit", () => writeFileSync("isolated-worker-exited", ""));
    process.stdout.write("compile printed this last\\n");
  }),
});
const after = Task.make({
  name: "after",
  run: Effect.gen(function* () {
    yield* awaitFile("isolated-worker-exited");
    yield* Effect.log("the isolated worker exited");
  }),
});
export default Task.make({
  name: "main",
  run: Effect.gen(function* () {
    yield* compile;
    yield* after;
  }),
});
`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardOutput).toBe("");
      expect(ran.standardError).toContain("output: compile printed this last\n");
      expect(ran.standardError).toContain("[after] the isolated worker exited\n");
      expect(ran.standardError).toMatch(/^passed: 3 tasks, [\d.]+s$/mu);
    }),
  ),
);

export const isolatedTaskRequestedWhileAnotherRuns = makeTest(
  "with one worker, an isolated task requested while another isolated task runs still runs, each on its own worker",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect, Fiber } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const { first, second } = yield* Effect.promise(() => import("./isolated.ts"));
  const running = yield* Effect.forkChild(first);
  yield* awaitFile("first-started");
  yield* second;
  yield* Fiber.join(running);
}) });
`,
        "isolated.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
${AWAIT_TASK_FILE_LINE_STARTING_SOURCE}
export const first = Task.make({ name: "first", worker: "isolated", run: Effect.gen(function* () {
  yield* signal("first-started");
  yield* awaitTaskFileLineStarting("started: [second], ");
}) });
export const second = Task.make({ name: "second", worker: "isolated", run: Effect.void });
`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", ONE_WORKER);
      expect(ran.exitCode, ran.standardError).toBe(0);
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "first on 1",
        "main on 0",
        "second on 2",
      ]);
    }),
  ),
);

export const isolatedTasksTakeTurnsUnderTheLimit = makeTest(
  "with one worker, the body of an isolated task requested while another isolated task's body runs starts only after that body ends",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect, Fiber } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const { first, second } = yield* Effect.promise(() => import("./isolated.ts"));
  const running = yield* Effect.forkChild(first);
  yield* awaitFile("first-started");
  yield* second;
  yield* Fiber.join(running);
}) });
`,
        "isolated.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
${AWAIT_TASK_FILE_LINE_STARTING_SOURCE}
export const first = Task.make({ name: "first", worker: "isolated", run: Effect.gen(function* () {
  yield* signal("first-started");
  yield* awaitTaskFileLineStarting("started: [second], ");
}) });
export const second = Task.make({ name: "second", worker: "isolated", run: Effect.void });
`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", ONE_WORKER);
      expect(ran.exitCode, ran.standardError).toBe(0);
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      const firstEnded = BigInt(trace?.findTaskSpan("body", "first")?.endTimeUnixNano ?? "0");
      const secondStarted = BigInt(trace?.findTaskSpan("body", "second")?.startTimeUnixNano ?? "0");
      expect(firstEnded).toBeGreaterThan(MISSING_TIMESTAMP);
      expect(secondStarted).toBeGreaterThanOrEqual(firstEnded);
    }),
  ),
);

export const sharedTaskUnblocksIsolatedParent = makeTest(
  "a shared task unblocks a parent child on an isolated worker with a one-worker limit",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect, Fiber } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const child = Task.make({
  name: "child",
  worker: "parent",
  run: signal("child-started").pipe(Effect.andThen(awaitFile("shared-ran"))),
});
const shared = Task.make({ name: "shared", run: signal("shared-ran") });
export default Task.make({ name: "main", worker: "isolated", run: Effect.gen(function* () {
  const runningChild = yield* Effect.forkChild(child);
  yield* awaitFile("child-started");
  yield* shared;
  yield* Fiber.join(runningChild);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", ONE_WORKER);
      expect(ran.exitCode, ran.standardError).toBe(0);
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "child on 0",
        "main on 0",
        "shared on 1",
      ]);
    }),
  ),
  "10 seconds",
);

const LATE_ISOLATED_TASKS = `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
export const first = Task.make({
  name: "first",
  worker: "isolated",
  timeout: "3 seconds",
  run: signal("first-ran").pipe(Effect.andThen(awaitFile("second-ran"))),
});
export const second = Task.make({
  name: "second",
  worker: "isolated",
  timeout: "3 seconds",
  run: signal("second-ran").pipe(Effect.andThen(awaitFile("first-ran"))),
});
`;

export const lateIsolatedTasksUseAvailableWorkers = makeTest(
  "isolated tasks discovered after launch can start together below the worker limit",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  const { first, second } = yield* Effect.promise(() => import("./isolated.ts"));
  yield* Task.all([first, second]);
}) });`,
        "isolated.ts": LATE_ISOLATED_TASKS,
      });
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(0);
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expectTasksOnDifferentWorkers(trace, ["main", "first", "second"]);
    }),
  ),
);

export const noDeadlockWithOneWorker = makeTest(
  "with one worker, shared and isolated tasks can await each other and tasks made in their bodies",
  Effect.scoped(
    Effect.gen(function* () {
      const sharedAwaitsIsolated = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const isolated = Task.make({ name: "isolated", worker: "isolated", run: Effect.log("isolated ran") });
export default Task.make({ name: "main", run: Effect.gen(function* () { yield* isolated; }) });
`,
      });
      const first = yield* runTaskProcess(sharedAwaitsIsolated, "main.ts", ONE_WORKER);
      expect(first.exitCode, first.standardError).toBe(0);
      expect(first.standardError).toContain("[isolated] isolated ran\n");
      expect(first.standardError).toMatch(/^passed: 2 tasks, [\d.]+s$/mu);
      const isolatedAwaitsShared = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const shared = Task.make({ name: "shared", run: Effect.log("shared ran") });
const isolated = Task.make({
  name: "isolated",
  worker: "isolated",
  run: Effect.gen(function* () {
    yield* shared;
    yield* Task.make({ name: "made", run: Effect.log("made ran") });
  }),
});
export default Task.make({ name: "main", run: Effect.gen(function* () { yield* isolated; }) });
`,
      });
      const second = yield* runTaskProcess(isolatedAwaitsShared, "main.ts", ONE_WORKER);
      expect(second.exitCode, second.standardError).toBe(0);
      expect(second.standardError).toContain("[shared] shared ran\n");
      expect(second.standardError).toContain("[made] made ran\n");
      expect(second.standardError).toMatch(/^passed: 4 tasks, [\d.]+s$/mu);
      const [trace] = yield* readTraces(
        yield* readProjectRunsDirectory(isolatedAwaitsShared, second),
      );
      expect(
        listTaskBodiesOnWorkers(trace).toSorted((left, right) => left.localeCompare(right)),
      ).toEqual(["isolated on 1", "made on 1", "main on 0", "shared on 0"]);
    }),
  ),
);

export const keptWhileAwaitingInParallel = makeTest(
  "an isolated task keeps its worker while awaiting a shared task and a task made in its body",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const shared = Task.make({
  name: "shared",
  run: signal("shared-started").pipe(Effect.andThen(awaitFile("local-ran"))),
});
const isolated = Task.make({ name: "isolated", worker: "isolated", run: Effect.gen(function* () {
  const local = Task.make({ name: "local", run: Effect.gen(function* () {
    yield* awaitFile("shared-started");
    yield* Effect.log("local ran");
    yield* signal("local-ran");
  }) });
  yield* Task.all([local, shared]);
  yield* Effect.log("after both");
}) });
export default Task.make({ name: "main", run: isolated });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[local] local ran\n");
      expect(ran.standardError).toContain("[isolated] after both\n");
      expect(ran.standardError).toMatch(/^passed: 4 tasks, [\d.]+s$/mu);
    }),
  ),
);

export const isolatedServerKeepsItsWorker = makeTest(
  "a serving isolated task keeps its worker until the run stops it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const server = Task.make({
  name: "server",
  worker: "isolated",
  output: Schema.String,
  run: Effect.gen(function* () {
    process.on("exit", () => writeFileSync("server-worker-exited", ""));
    yield* Effect.addFinalizer(() => Effect.log("server stopped"));
    return yield* Task.serve("up");
  }),
});
const after = Task.make({
  name: "after",
  run: Effect.suspend(() => Effect.log(\`server worker exited: \${existsSync("server-worker-exited")}\`)),
});
export default Task.make({
  name: "main",
  run: Effect.gen(function* () {
    yield* Effect.log(\`server is \${yield* server}\`);
    yield* after;
  }),
});
`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[main] server is up\n");
      expect(ran.standardError).toContain("[after] server worker exited: false\n");
      expect(ran.standardError).toContain("[server] server stopped\n");
      expect(ran.standardError).toContain("closed: [server]\n");
    }),
  ),
);

export const forcedStopCutsOffIsolatedCleanup = makeTest(
  "a second Ctrl-C during an isolated task's finalizer reports its cleanup as cut off",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const deploy = Task.make({
  name: "deploy",
  worker: "isolated",
  run: Effect.gen(function* () {
    yield* Effect.addFinalizer(() => Effect.gen(function* () {
      yield* Effect.log("releasing lock");
      yield* Effect.never;
    }));
    yield* Effect.log("deploying");
    yield* Effect.never;
  }),
});
export default Task.make({ name: "main", run: Effect.gen(function* () { yield* deploy; }) });
`,
      });
      const command = yield* startTaskProcess(project, "main.ts");
      yield* command.waitForLine("[deploy] deploying");
      yield* command.sendSignal("INT");
      yield* command.waitForLine("[deploy] releasing lock");
      yield* command.sendSignal("INT");
      const exited = yield* command.waitForExit;
      expect(exited.exitCode, exited.standardError).toBe(EXIT_CODE_AFTER_SIGINT);
      expect(exited.standardError).toContain(
        "\nerror: [deploy] main.ts:3:21: TaskCleanupCutOff: its cleanup was cut off because the stop was forced\n",
      );
      expect(exited.standardError).toMatch(
        /\nfailed: \[deploy\] (?:\[main\] \(2 of 2 tasks\)|\(1 of 2 tasks\), 1 stopped), [\d.]+s\nrun: \S+\/$/u,
      );
    }),
  ),
);

export const parentTasksShareMemory = makeTest(
  "two parent tasks share the state set by the task that starts them",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
let model = "unset";
const server = Task.make({ name: "server", run: Task.serve(undefined) });
const readModel = (name: string) => Task.make({
  name,
  worker: "parent",
  run: Effect.suspend(() => Effect.log(model)),
});
const first = readModel("first");
const second = readModel("second");
export default Task.make({ name: "main", run: Effect.gen(function* () {
  model = "ready";
  yield* server;
  yield* Task.all([first, second]);
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[first] ready\n");
      expect(ran.standardError).toContain("[second] ready\n");
    }),
  ),
);

export const parentTasksWithoutAParent = makeTest(
  "a parent task runs when selected by name or as the default task",
  Effect.scoped(
    Effect.gen(function* () {
      for (const name of ["named", "main"]) {
        const argumentsToRun = name === "named" ? [name] : [];
        const project = yield* makeProject({
          "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "${name}", worker: "parent", run: Effect.gen(function* () {
  const { first, second } = yield* Effect.promise(() => import("./isolated.ts"));
  yield* Task.all([first, second]);
}) });`,
          "isolated.ts": LATE_ISOLATED_TASKS,
        });
        const ran = yield* runMainWithArguments(project, argumentsToRun, FOUR_WORKERS);
        expect(ran.exitCode, ran.standardError).toBe(0);
        const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
        expect(listTaskBodiesOnWorkers(trace)).toContain(`${name} on 0`);
        expectTasksOnDifferentWorkers(trace, [name, "first", "second"]);
      }
    }),
  ),
);

export const namedParentTasksUseFreeWorkers = makeTest(
  "parent tasks selected together by name use free workers",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const first = Task.make({
  name: "first",
  worker: "parent",
  run: signal("first-ran").pipe(Effect.andThen(awaitFile("second-ran"))),
});
const second = Task.make({
  name: "second",
  worker: "parent",
  run: signal("second-ran").pipe(Effect.andThen(awaitFile("first-ran"))),
});
export default Task.make({ name: "main", run: Task.all([first, second]) });`,
      });
      const ran = yield* runMainWithArguments(project, ["first", "second"], FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(0);
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expectTasksOnDifferentWorkers(trace, ["first", "second"]);
    }),
  ),
);

export const defaultListParentTasksUseFreeWorkers = makeTest(
  "parent tasks in a default list use free workers",
  Effect.scoped(
    Effect.gen(function* () {
      for (const list of ["Task.all", "Task.allSettled"]) {
        const project = yield* makeProject({
          "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const first = Task.make({
  name: "first",
  worker: "parent",
  run: signal("first-ran").pipe(Effect.andThen(awaitFile("second-ran"))),
});
const second = Task.make({
  name: "second",
  worker: "parent",
  run: signal("second-ran").pipe(Effect.andThen(awaitFile("first-ran"))),
});
export default ${list}([first, second]);`,
        });
        const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
        expect(ran.exitCode, ran.standardError).toBe(0);
        const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
        expectTasksOnDifferentWorkers(trace, ["first", "second"]);
      }
    }),
  ),
);

export const parentTasksNeedOnlyOneWorker = makeTest(
  "a run of parent tasks starts only one worker",
  Effect.scoped(
    Effect.gen(function* () {
      const files = {
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const exchange = (name: string, other: string) => Task.make({
  name,
  worker: "parent",
  run: signal(name).pipe(Effect.andThen(awaitFile(other))),
});
export const first = exchange("first", "second");
export const second = exchange("second", "first");
const server = Task.make({ name: "server", worker: "parent", run: Task.serve(undefined) });
export default Task.make({ name: "main", worker: "parent", run: Effect.gen(function* () {
  yield* Task.all([first, second]);
  yield* server;
  const { late } = yield* Effect.promise(() => import("./late.ts"));
  yield* late;
}) });`,
        "late.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const late = Task.make({ name: "late", worker: "parent", run: Effect.log("late ran") });`,
      };
      const project = yield* makeProject(files);
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[late] late ran\n");
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(
        readAttribute(trace?.findRunSpan()?.attributes ?? [], "sshkeda_task.workers.started"),
      ).toBe(1);
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "first on 0",
        "late on 0",
        "main on 0",
        "second on 0",
        "server on 0",
      ]);

      const selected = yield* makeProject(files);
      const selectedRun = yield* runMainWithArguments(selected, ["first", "second"], FOUR_WORKERS);
      expect(selectedRun.exitCode, selectedRun.standardError).toBe(0);
      const [selectedTrace] = yield* readTraces(
        yield* readProjectRunsDirectory(selected, selectedRun),
      );
      expect(
        readAttribute(
          selectedTrace?.findRunSpan()?.attributes ?? [],
          "sshkeda_task.workers.started",
        ),
      ).toBe(NAMED_GROUP_WORKER_COUNT);
    }),
  ),
);

export const fileSignalsWorkWithoutWatchEvents = makeTest(
  "a file signal written after the waiter starts works without watch events",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync as fileExists, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const watch = () => ({ on: () => {}, close: () => {} });
const existsSync = (path: string) => {
  const exists = fileExists(path);
  if (!exists && !fileExists("checked")) {
    writeFileSync("checked", "");
    console.log("waiting for signal file");
  }
  return exists;
};
${FILE_SIGNALS}
export default Task.make({ name: "main", timeout: "3 seconds", run: awaitSignal(() => existsSync("signal-file"), "the file signal-file") });`,
      });
      const command = yield* startTaskProcess(project, "main.ts", ONE_WORKER);
      yield* command.waitForLine("[main] waiting for signal file");
      yield* write(`${project.directory}/signal-file`, "");
      const ran = yield* command.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(0);
    }),
  ),
);

export const parentTasksLeaveRoomForIsolatedWorker = makeTest(
  "a parent task can await an isolated task while its parent keeps working",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const isolated = Task.make({ name: "isolated", worker: "isolated", run: signal("isolated-ran") });
const child = Task.make({ name: "child", worker: "parent", run: Effect.gen(function* () {
  yield* Effect.forkChild(Task.serve(undefined));
  yield* awaitFile("parent-resumed");
  yield* isolated;
  yield* Effect.never;
}) });
export default Task.make({ name: "main", worker: "parent", timeout: "5 seconds", run: Effect.gen(function* () {
  yield* child;
  yield* signal("parent-resumed");
  yield* awaitFile("isolated-ran");
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(0);
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "child on 0",
        "isolated on 1",
        "main on 0",
      ]);
    }),
  ),
);

export const parentTaskRunsOnFirstIsolatedRequester = makeTest(
  "a parent task runs once on the isolated worker of its first requester",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
let model = "unset";
const reader = Task.make({
  name: "reader",
  worker: "parent",
  output: Schema.String,
  run: Effect.sync(() => model),
});
const readModel = (name: string) => Task.make({
  name,
  worker: "isolated",
  run: Effect.gen(function* () {
    model = name;
    yield* Effect.log(yield* reader);
  }),
});
const first = readModel("first");
const second = readModel("second");
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* first;
  yield* second;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(ran.standardError).toContain("[first] first\n");
      expect(ran.standardError).toContain("[second] first\n");
      const [trace] = yield* readTraces(yield* readProjectRunsDirectory(project, ran));
      expect(listTaskBodiesOnWorkers(trace).toSorted()).toEqual([
        "first on 1",
        "main on 0",
        "reader on 1",
        "second on 2",
      ]);
    }),
  ),
);

const CRASHED_WORKER_EXIT_CODE = 23;

export const parentTaskFailsWhenItsWorkerCrashes = makeTest(
  "a parent task running on its isolated requester's worker fails with that worker's exit when the worker crashes, and the run fails",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const child = Task.make({ name: "child", worker: "parent", run: signal("child-started").pipe(Effect.andThen(Effect.never)) });
const starter = Task.make({ name: "starter", worker: "isolated", run: Effect.gen(function* () {
  yield* Effect.forkDetach(child);
  yield* awaitFile("child-started");
  process.exit(${String(CRASHED_WORKER_EXIT_CODE)});
}) });
export default Task.make({ name: "main", timeout: "5 seconds", run: Effect.gen(function* () {
  yield* Effect.ignore(starter);
  yield* child;
}) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", FOUR_WORKERS);
      expect(ran.exitCode, ran.standardError).toBe(1);
      const lines = linesBetweenTheRunLines(ran.standardError);
      expect(lines).toContain(
        `error: [starter] main.ts:29:22: WorkerExited: its worker exited on its own with code ${String(CRASHED_WORKER_EXIT_CODE)}`,
      );
      expect(lines).toContain(
        `error: [child] main.ts:28:20: WorkerExited: its worker exited on its own with code ${String(CRASHED_WORKER_EXIT_CODE)}`,
      );
      expect(lines).toContain("ended: [starter], <seconds>, failed");
      expect(lines).toContain("ended: [child], <seconds>, failed");
    }),
  ),
);

const LATE_LOADING_PARENT_TASK_FILES = {
  "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const starter = Task.make({ name: "starter", worker: "isolated", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.forkDetach(child);
  yield* awaitFile("discovery-paused");
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* starter;
  yield* Effect.never;
}) });`,
  "late.ts": `import { writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (isMainThread) {
  writeFileSync("discovery-paused", "");
  await new Promise(() => {});
}
export const child = Task.make({ name: "child", worker: "parent", run: Effect.log("child ran") });`,
};

export const blockedLateParentTaskTimesOut = makeTest(
  "a parent task whose file never finishes loading when an isolated task imports it during the run fails at the setup limit without running, and the run fails",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject(LATE_LOADING_PARENT_TASK_FILES);
      const ran = yield* runTaskProcess(project, "main.ts", {
        ...FOUR_WORKERS,
        SSHKEDA_TASK_SETUP_LIMIT: "2 seconds",
      });
      expect(ran.exitCode, ran.standardError).toBe(1);
      const lines = linesBetweenTheRunLines(ran.standardError);
      expect(lines).toContain(
        `error: [child] TaskSetupTimedOut: setup timed out after 2s while loading ${project.directory}/late.ts`,
      );
      expect(lines).not.toContain("[child] child ran");
    }),
  ),
  "10 seconds",
);

export const lateLoadFailureCountsAsFailed = makeTest(
  "a parent task whose file times out while loading late counts as a failed task in the summary and gets a recap line",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject(LATE_LOADING_PARENT_TASK_FILES);
      const ran = yield* runTaskProcess(project, "main.ts", {
        ...FOUR_WORKERS,
        SSHKEDA_TASK_SETUP_LIMIT: "2 seconds",
      });
      expect(ran.exitCode, ran.standardError).toBe(1);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        `error: [child] TaskSetupTimedOut: setup timed out after 2s while loading ${project.directory}/late.ts`,
        "error: [child] its output is in <run folder>/3.output",
        "ended: [main], <seconds>, stopped",
        `recap: [child] 3.output | TaskSetupTimedOut: setup timed out after 2s while loading ${project.directory}/late.ts`,
        "failed: [child] (1 of 3 tasks), 1 stopped, <seconds>",
      ]);
    }),
  ),
  "10 seconds",
);

export const lateParentTaskFailsWhenItsWorkerIsGone = makeTest(
  "a parent task whose file is still loading when its isolated requester's worker crashes fails because that worker is gone, and the run fails",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { existsSync, writeFileSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
const starter = Task.make({ name: "starter", worker: "isolated", run: Effect.gen(function* () {
  const { child } = yield* Effect.promise(() => import("./late.ts"));
  yield* Effect.forkDetach(child);
  yield* awaitFile("discovery-paused");
  process.exit(${String(CRASHED_WORKER_EXIT_CODE)});
}) });
export default Task.make({ name: "main", run: Effect.ignore(starter) });`,
        "late.ts": `import { existsSync, writeFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
${FILE_SIGNALS}
if (isMainThread) {
  await Effect.runPromise(signal("discovery-paused").pipe(Effect.andThen(awaitFile("release-late"))));
}
export const child = Task.make({ name: "child", worker: "parent", run: Effect.log("child ran") });`,
      });
      const command = yield* startTaskProcess(project, "main.ts", FOUR_WORKERS);
      yield* command.waitForLine(
        "error: [child] TaskWorkerUnavailable: cannot start because its required worker 1 is no longer available",
      );
      yield* write(`${project.directory}/release-late`, "");
      const ran = yield* command.waitForExit;
      expect(ran.exitCode, ran.standardError).toBe(1);
      expectOneOfTheOrders(
        linesBetweenTheRunLines(ran.standardError),
        withEitherEndFirst(
          [],
          [
            "error: [child] TaskWorkerUnavailable: cannot start because its required worker 1 is no longer available",
            "error: [child] its output is in <run folder>/3.output",
          ],
          [
            `error: [starter] main.ts:28:22: WorkerExited: its worker exited on its own with code ${String(CRASHED_WORKER_EXIT_CODE)}`,
            "error: [starter] its output is in <run folder>/2.output",
            "ended: [starter], <seconds>, failed",
          ],
          [
            "ended: [main], <seconds>, stopped",
            `recap: [starter] 2.output | main.ts:28:22: WorkerExited: its worker exited on its own with code ${String(CRASHED_WORKER_EXIT_CODE)}`,
            "recap: [child] 3.output | TaskWorkerUnavailable: cannot start because its required worker 1 is no longer available",
            "failed: [starter] [child] (2 of 3 tasks), 1 stopped, <seconds>",
          ],
        ),
      );
    }),
  ),
);

export const invalidWorker = makeTest(
  "an invalid worker option is refused before any task runs",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.log("main ran"), worker: "yes" });
`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        `error: [main] TaskWorkerInvalid: sets worker to 'yes', which must be "isolated" or "parent"`,
      );
      expect(ran.standardError).not.toContain("main ran");
    }),
  ),
);

export const removedWorkerOption = makeTest(
  "the removed worker option is refused as an unknown option",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.log("main ran"), isolated: true });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: main.ts:3:21: TaskOptionsUnknown: task [main] has the option isolated outside the task options (timeout, cleanup, worker)",
      );
      expect(ran.standardError).not.toContain("main ran");
    }),
  ),
);

export const isolatedInBody = makeTest(
  'a task made in a task body with worker: "isolated" is refused when awaited',
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({
  name: "main",
  run: Effect.gen(function* () {
    yield* Task.make({ name: "made", worker: "isolated", run: Effect.log("made ran") });
    yield* Effect.log("main went on");
  }),
});
`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError.split("\n")).toContain(
        "error: [made] TaskIsolatedInBody: is made inside the body of [main], so it cannot run on a worker of its own",
      );
      expect(ran.standardError).not.toContain("made ran");
      expect(ran.standardError).not.toContain("main went on");
    }),
  ),
);

export const mistypedWorker = makeTest(
  "an invalid worker option does not compile",
  Effect.scoped(
    Effect.gen(function* () {
      const failed = yield* failureAsValue(
        typeCheckSource(`import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.void, worker: "yes" });`),
      );
      expect(failed.message).toContain(
        `main.ts(3,60): error TS2322: Type '"yes"' is not assignable to type`,
      );
    }),
  ),
);
