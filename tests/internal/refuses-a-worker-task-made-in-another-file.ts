import { expect } from "bun:test";

import { Task } from "@sshkeda/task";
import { Effect, FileSystem } from "effect";

import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { runTaskProcess } from "../shared/run-task-processes.ts";
import { linesBetweenTheRunLines } from "../shared/split-run-lines.ts";

const CHECK_MADE_IN_FIRST_AND_SECOND =
  "TaskMadeInTwoFiles: Task found the task [check] made in first.ts and in second.ts; give each task name one file";

const REFUSED_IN_SECOND = `error: second.ts:3:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`;

const ONE_OF_ONE_FAILED = "failed: [check] (1 of 1 task), <seconds>";

const REQUESTER_STOPPED = "ended: [requester], <seconds>, stopped";

const ONE_OF_THREE_FAILED = {
  whenTheShutdownStopsTheRequester: "failed: [check] (1 of 3 tasks), 2 stopped, <seconds>",
  requesterEndedLinesWhenItsAnswerComesFirst: ["ended: [requester], <seconds>, failed"],
  whenTheRequesterGetsItsAnswerFirst: "failed: [check] (1 of 3 tasks), 1 stopped, <seconds>",
} as const;

const ONE_OF_THREE_FAILED_AFTER_THE_REQUESTER_CAUGHT_IT = {
  whenTheShutdownStopsTheRequester: "failed: [check] (1 of 3 tasks), 2 stopped, <seconds>",
  requesterEndedLinesWhenItsAnswerComesFirst: [],
  whenTheRequesterGetsItsAnswerFirst: "failed: [check] (1 of 3 tasks), 1 stopped, <seconds>",
  requesterOutcome: {
    linePrefix: "[requester] got ",
    whenItCatchesTheRefusal: "[requester] got caught",
  },
} as const;

const ONE_OF_FOUR_FAILED_AFTER_THE_REQUESTER_CAUGHT_IT = {
  whenTheShutdownStopsTheRequester: "failed: [check] (1 of 4 tasks), 2 stopped, <seconds>",
  requesterEndedLinesWhenItsAnswerComesFirst: [],
  whenTheRequesterGetsItsAnswerFirst: "failed: [check] (1 of 4 tasks), 1 stopped, <seconds>",
  requesterOutcome: {
    linePrefix: "[requester] settled ",
    whenItCatchesTheRefusal: "[requester] settled caught",
  },
} as const;

const checkFile = (value: string) => `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
export const check = Task.make({ name: "check", output: Schema.String, run: Effect.log("${value} ran").pipe(Effect.as("${value} value")) });`;

const TWO_CHECK_FILES = { "first.ts": checkFile("first"), "second.ts": checkFile("second") };

const requestFirstAfterSecond = (requesterBody: string, mainBody: string) => ({
  ...TWO_CHECK_FILES,
  "main.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const other = Task.make({ name: "other", output: Schema.String, run: Effect.log("other ran").pipe(Effect.as("other value")) });
const requester = Task.make({ name: "requester", worker: "isolated", run: Effect.gen(function* () {
  const first = yield* Effect.promise(() => import("./first.ts"));
  ${requesterBody}
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.promise(() => import("./second.ts"));
  ${mainBody}
}) });`,
});

const BUG_B = requestFirstAfterSecond(
  'yield* Effect.log("got " + (yield* first.check));',
  "yield* requester;",
);

const FIRST_ON_MAIN_THREAD_SECOND_ON_WORKERS = {
  ...TWO_CHECK_FILES,
  "conditional.ts": `import { isMainThread } from "node:worker_threads";
export const { check } = await (isMainThread ? import("./first.ts") : import("./second.ts"));`,
};

const FACTORY_PACKAGE = {
  "node_modules/factory/package.json":
    '{ "name": "factory", "type": "module", "exports": "./index.ts" }',
  "node_modules/factory/index.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export const makeCheck = (value: string) => Task.make({ name: "check", run: Effect.log(\`\${value} ran\`) });`,
} as const;

const KEPT_FRAME_HELPER = (value: string) => `import { Task } from "@sshkeda/task";
import { Effect } from "effect";
export const make = () => { try { return Task.make({ name: "check", run: Effect.log("${value} ran") }); } finally { trace(); } };
function trace() {}`;

const expectRefusedBeforeTheBody = (
  ran: Effect.Success<ReturnType<typeof runTaskProcess>>,
  refusal: string,
  failedLine:
    | string
    | {
        readonly whenTheShutdownStopsTheRequester: string;
        readonly requesterEndedLinesWhenItsAnswerComesFirst: readonly string[];
        readonly whenTheRequesterGetsItsAnswerFirst: string;
        readonly requesterOutcome?: {
          readonly linePrefix: string;
          readonly whenItCatchesTheRefusal: string;
        };
      },
) => {
  const lines = linesBetweenTheRunLines(ran.standardError);
  expect(
    lines.filter((line) => line.startsWith("error: ") || line.startsWith("recap: ")),
    ran.standardError,
  ).toEqual([refusal]);
  if (typeof failedLine === "string") {
    expect(lines.at(-1), ran.standardError).toBe(failedLine);
  } else {
    const requesterEndedLines = lines.filter((line) => line.startsWith("ended: [requester]"));
    const { requesterOutcome } = failedLine;
    const requesterOutcomeLines =
      requesterOutcome === undefined
        ? []
        : lines.filter((line) => line.startsWith(requesterOutcome.linePrefix));
    const stopped = requesterEndedLines.includes(REQUESTER_STOPPED);
    const loggedNoOutcome = requesterOutcome === undefined || requesterOutcomeLines.length === 0;
    expect(
      { requesterEndedLines, requesterOutcomeLines, closingLine: lines.at(-1) },
      ran.standardError,
    ).toEqual(
      stopped
        ? {
            requesterEndedLines: [REQUESTER_STOPPED],
            requesterOutcomeLines: loggedNoOutcome
              ? []
              : [requesterOutcome.whenItCatchesTheRefusal],
            closingLine: failedLine.whenTheShutdownStopsTheRequester,
          }
        : {
            requesterEndedLines: [...failedLine.requesterEndedLinesWhenItsAnswerComesFirst],
            requesterOutcomeLines:
              requesterOutcome === undefined ? [] : [requesterOutcome.whenItCatchesTheRefusal],
            closingLine: failedLine.whenTheRequesterGetsItsAnswerFirst,
          },
    );
  }
  expect(
    lines.filter((line) => line.startsWith("[check] ")),
    ran.standardError,
  ).toEqual([]);
  expect(ran.exitCode).toBe(1);
};

const refusedOnAWorker = (
  name: string,
  workerCounts: readonly string[],
  files: Readonly<Record<string, string>>,
  commandLine: readonly [string, ...string[]],
  refusal: string,
  failedLine: Parameters<typeof expectRefusedBeforeTheBody>[2],
) =>
  makeTest(
    name,
    Effect.forEach(
      workerCounts,
      (workerCount) =>
        Effect.scoped(
          Effect.gen(function* () {
            const project = yield* makeProject(files);
            const [file, ...scriptArguments] = commandLine;
            const ran = yield* runTaskProcess(
              project,
              file,
              { SSHKEDA_TASK_WORKERS: workerCount },
              project.directory,
              scriptArguments,
            );
            expectRefusedBeforeTheBody(ran, refusal, failedLine);
          }),
        ),
      { concurrency: "unbounded", discard: true },
    ),
  );

export const workerLoadsAnotherFile = refusedOnAWorker(
  "a task a body requests from one file is refused before its body starts when its worker made that task in another file, with one worker or many",
  ["1", "4"],
  BUG_B,
  ["main.ts"],
  REFUSED_IN_SECOND,
  ONE_OF_THREE_FAILED,
);

export const namedTaskFromAnotherFileOnWorkers = refusedOnAWorker(
  "a task run by name is refused before its body starts when the main thread made it in one file and its worker in another",
  ["1"],
  {
    ...TWO_CHECK_FILES,
    "cli.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { isMainThread } from "node:worker_threads";
await (isMainThread ? import("./first.ts") : import("./second.ts"));
export default Task.make({ name: "root", run: Effect.void });`,
  },
  ["cli.ts", "check"],
  REFUSED_IN_SECOND,
  ONE_OF_ONE_FAILED,
);

export const conditionalReexport = refusedOnAWorker(
  "a task run by name through a re-export that picks its file per thread is refused before its body starts",
  ["1"],
  {
    ...FIRST_ON_MAIN_THREAD_SECOND_ON_WORKERS,
    "cli.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export { check } from "./conditional.ts";
export default Task.make({ name: "root", run: Effect.void });`,
  },
  ["cli.ts", "check"],
  REFUSED_IN_SECOND,
  ONE_OF_ONE_FAILED,
);

export const claimedFileMakesNothingOnTheWorker = refusedOnAWorker(
  "a task a body requests from a file that makes it only when requested is refused before its body starts when its worker made that task in another file",
  ["1"],
  {
    "second.ts": checkFile("second"),
    "first.ts": `import { Effect, Schema } from "effect";
import { Task } from "@sshkeda/task";
const isRequested = Bun.isMainThread || Reflect.get(globalThis, "requestsCheck") === true;
export const check = isRequested ? Task.make({ name: "check", output: Schema.String, run: Effect.log("first ran").pipe(Effect.as("first value")) }) : undefined;`,
    "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const requester = Task.make({ name: "requester", worker: "isolated", run: Effect.gen(function* () {
  Reflect.set(globalThis, "requestsCheck", true);
  const first = yield* Effect.promise(() => import("./first.ts"));
  yield* Effect.log(\`got \${yield* first.check!}\`);
}) });
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.promise(() => import("./second.ts"));
  yield* requester;
}) });`,
  },
  ["main.ts"],
  REFUSED_IN_SECOND,
  ONE_OF_THREE_FAILED,
);

const TAIL_FACTORY_TWO_ADAPTERS = {
  ...FACTORY_PACKAGE,
  "a.ts": `import { makeCheck } from "factory";
export const check = Bun.isMainThread ? makeCheck("a value") : undefined;`,
  "b.ts": `import { makeCheck } from "factory";
export const check = Bun.isMainThread ? undefined : makeCheck("b value");`,
  "main.ts": `import { check as fromA } from "./a.ts";
import { check as fromB } from "./b.ts";
export default fromA ?? fromB;`,
};

const REFUSED_IN_B =
  "error: b.ts:2:53: TaskMadeInTwoFiles: Task found the task [check] made in a.ts and in b.ts; give each task name one file";

export const tailFactoryRoot = refusedOnAWorker(
  "a root task that a package factory makes through one adapter file on the main thread and another on its worker is refused before its body starts",
  ["1"],
  TAIL_FACTORY_TWO_ADAPTERS,
  ["main.ts"],
  REFUSED_IN_B,
  ONE_OF_ONE_FAILED,
);

export const tailFactoryByName = refusedOnAWorker(
  "a task run by name that a package factory makes through one adapter file on the main thread and another on its worker is refused before its body starts",
  ["1"],
  TAIL_FACTORY_TWO_ADAPTERS,
  ["main.ts", "check"],
  REFUSED_IN_B,
  ONE_OF_ONE_FAILED,
);

export const fileThatThrowsOffTheMainThread = refusedOnAWorker(
  "a task run by name from a file that throws on workers is refused before its body starts when its worker made the task in another file",
  ["1"],
  {
    ...FACTORY_PACKAGE,
    "discovery.ts": `import { isMainThread } from "node:worker_threads";
import { makeCheck } from "factory";
if (!isMainThread) throw new Error("discovery.ts loads on the main thread only");
export const check = makeCheck("discovery");`,
    "worker.ts": `import { makeCheck } from "factory";
export const check = makeCheck("worker");`,
    "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { isMainThread } from "node:worker_threads";
export const { check } = await (isMainThread ? import("./discovery.ts") : import("./worker.ts"));
export default Task.make({ name: "root", run: Effect.void });`,
  },
  ["main.ts", "check"],
  "error: worker.ts:2:22: TaskMadeInTwoFiles: Task found the task [check] made in discovery.ts and in worker.ts; give each task name one file",
  ONE_OF_ONE_FAILED,
);

export const tailAdaptersPerWorker = refusedOnAWorker(
  "a task a body requests through one adapter file is refused before its body starts when the worker that runs it loaded another adapter file",
  ["1"],
  {
    "factory.ts": `import { Task } from "@sshkeda/task";
import { Effect, Schema } from "effect";
export const factory = () => Task.make({ name: "check", output: Schema.String, run: Effect.log("factory ran").pipe(Effect.as("shared")) });`,
    "adapter-run.ts": `import { factory } from "./factory.ts";
export const check = factory();`,
    "adapter-request.ts": `import { factory } from "./factory.ts";
export const check = factory();`,
    "main.ts": `import { Task } from "@sshkeda/task";
import { Effect } from "effect";
import { workerData } from "node:worker_threads";
const { check } = await (workerData?.workerId !== 0 ? import("./adapter-request.ts") : import("./adapter-run.ts"));
const requester = Task.make({ name: "requester", worker: "isolated", run: Effect.gen(function* () {
  yield* Effect.log(\`got \${yield* check}\`);
}) });
export default Task.make({ name: "root", run: Effect.asVoid(requester) });`,
  },
  ["main.ts"],
  "error: adapter-run.ts:2:22: TaskMadeInTwoFiles: Task found the task [check] made in adapter-request.ts and in adapter-run.ts; give each task name one file",
  ONE_OF_THREE_FAILED,
);

export const packageHelperPerThread = refusedOnAWorker(
  "a root task that one package helper makes on the main thread and another package helper makes on its worker is refused before its body starts",
  ["1"],
  {
    "node_modules/first-helper/package.json":
      '{ "name": "first-helper", "type": "module", "exports": "./index.ts" }',
    "node_modules/first-helper/index.ts": KEPT_FRAME_HELPER("first helper"),
    "node_modules/second-helper/package.json":
      '{ "name": "second-helper", "type": "module", "exports": "./index.ts" }',
    "node_modules/second-helper/index.ts": KEPT_FRAME_HELPER("second helper"),
    "main.ts": `import { isMainThread } from "node:worker_threads";
import { make as a } from "first-helper";
import { make as b } from "second-helper";
const factory = isMainThread ? a : b;
export default factory();`,
  },
  ["main.ts"],
  "error: main.ts:5:16: TaskMadeInTwoFiles: Task found the task [check] made in node_modules/first-helper/index.ts and in node_modules/second-helper/index.ts; give each task name one file",
  ONE_OF_ONE_FAILED,
);

export const requesterCatchesTheRefusal = refusedOnAWorker(
  "a task refused on its worker as made in two files fails the run with a catch handler installed in the body that requested it",
  ["1"],
  requestFirstAfterSecond(
    'const value = yield* first.check.pipe(Effect.catchTag("AwaitedTaskFailed", () => Effect.succeed("caught")));\n  yield* Effect.log("got " + value);',
    "yield* requester;",
  ),
  ["main.ts"],
  REFUSED_IN_SECOND,
  ONE_OF_THREE_FAILED_AFTER_THE_REQUESTER_CAUGHT_IT,
);

export const parentCatchesTheRefusal = refusedOnAWorker(
  "a task refused on its worker as made in two files fails the run with a catch handler installed in the parent of the body that requested it",
  ["1"],
  requestFirstAfterSecond(
    'yield* Effect.log("got " + (yield* first.check));',
    'const outcome = yield* requester.pipe(Effect.as("ok"), Effect.catchTag("AwaitedTaskFailed", () => Effect.succeed("caught")));\n  yield* Effect.log("parent " + outcome);',
  ),
  ["main.ts"],
  REFUSED_IN_SECOND,
  ONE_OF_THREE_FAILED,
);

export const allSettledCatchesTheRefusal = refusedOnAWorker(
  "a task refused on its worker as made in two files fails the run with Task.allSettled() and a catch handler installed in the body that requested it",
  ["1"],
  requestFirstAfterSecond(
    'const outcome = yield* Task.allSettled([first.check, other]).pipe(Effect.as("ok"), Effect.catch(() => Effect.succeed("caught")));\n  yield* Effect.log("settled " + outcome);',
    "yield* other;\n  yield* requester;",
  ),
  ["main.ts"],
  REFUSED_IN_SECOND,
  ONE_OF_FOUR_FAILED_AFTER_THE_REQUESTER_CAUGHT_IT,
);

export const uninterruptibleRequesterFinalizes = makeTest(
  "a body that awaits uninterruptibly a task refused on its worker as made in two files gets the failure and runs its finalizer before the run fails",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject(
        requestFirstAfterSecond(
          'yield* Effect.uninterruptible(first.check).pipe(Effect.ensuring(Effect.log("requester finalizer ran")));',
          "yield* requester;",
        ),
      );
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      const lines = linesBetweenTheRunLines(ran.standardError);
      expect(lines, ran.standardError).toContain("[requester] requester finalizer ran");
      expect(ran.standardError).not.toContain("TaskCleanupTimedOut");
      expect(
        lines.filter((line) => line.startsWith("error: ") || line.startsWith("recap: ")),
        ran.standardError,
      ).toEqual([REFUSED_IN_SECOND]);
      expect(ran.exitCode).toBe(1);
    }),
  ),
);

export const transformOnOneThread = refusedOnAWorker(
  "a root task whose helper file a loader plugin on the main thread changes so the helper loses its stack frame is refused as made in two files, an accepted limit",
  ["1"],
  {
    "factory.ts": `import { Task } from "@sshkeda/task";
import { Effect } from "effect";
export const make = () => {
  try { return Task.make({ name: "check", run: Effect.log("factory ran") }); }
  finally { trace(); }
};
function trace() {}`,
    "main.ts": `import { isMainThread } from "node:worker_threads";
import { readFileSync } from "node:fs";
if (isMainThread) Bun.plugin({ name: "omit empty instrumentation", setup(build) {
  build.onLoad({ filter: /factory\\.ts$/ }, ({ path }) => ({
    contents: readFileSync(path, "utf8").replace("try { return ", "return ").replace("}); }\\n  finally { trace(); }", "});"),
    loader: "ts",
  }));
} });
const { make } = await import("./factory.ts");
export default make();`,
  },
  ["main.ts"],
  "error: factory.ts:4:21: TaskMadeInTwoFiles: Task found the task [check] made in factory.ts and in main.ts; give each task name one file",
  ONE_OF_ONE_FAILED,
);

export const hardLinkPerThread = makeTest(
  "a root task that the main thread loads from a file and its worker loads through a hard link to that file is refused as made in two files, an accepted limit",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "direct.mjs": `import { Task } from "@sshkeda/task";
import { Effect } from "effect";
export const check = Task.make({ name: "check", run: Effect.log("direct ran") });`,
        "main.ts": `import { isMainThread } from "node:worker_threads";
const { check } = await (isMainThread ? import("./direct.mjs") : import("./same-inode.mjs"));
export default check;`,
      });
      const fileSystem = yield* FileSystem.FileSystem;
      yield* fileSystem.link(
        `${project.directory}/direct.mjs`,
        `${project.directory}/same-inode.mjs`,
      );
      const ran = yield* runTaskProcess(project, "main.ts");
      expectRefusedBeforeTheBody(
        ran,
        "error: same-inode.mjs:3:27: TaskMadeInTwoFiles: Task found the task [check] made in direct.mjs and in same-inode.mjs; give each task name one file",
        ONE_OF_ONE_FAILED,
      );
    }),
  ),
);

export const sourceMapOnOneThread = makeTest(
  "a root task from a built file whose inline source map only the main thread loads is refused as made in two files, an accepted limit",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "mapped-origin.ts": `import { Task } from "@sshkeda/task";
import { Effect } from "effect";
export const check = Task.make({ name: "check", run: Effect.log("built ran") });`,
        "build.ts": `for (const sourcemap of ["none", "inline"] as const) {
  const { success, outputs, logs } = await Bun.build({
    entrypoints: ["./mapped-origin.ts"], external: ["@sshkeda/task", "effect"],
    target: "bun", format: "esm", minify: true, sourcemap, write: false,
  });
  if (!success) throw logs;
  await Bun.write("bundle.mjs" + (sourcemap === "inline" ? ".mapped" : ""), await outputs[0].text());
}`,
        "main.ts": `import { isMainThread } from "node:worker_threads";
import { readFileSync } from "node:fs";
if (isMainThread) Bun.plugin({ name: "add existing source map", setup(build) {
  build.onLoad({ filter: /bundle\\.mjs$/ }, ({ path }) => ({ contents: readFileSync(path + ".mapped", "utf8"), loader: "js" }));
} });
const { check } = await import("./bundle.mjs");
export default check;`,
      });
      yield* Task.exec(process.execPath, ["build.ts"], { cwd: project.directory });
      const ran = yield* runTaskProcess(project, "main.ts");
      expectRefusedBeforeTheBody(
        ran,
        "error: bundle.mjs:2:82: TaskMadeInTwoFiles: Task found the task [check] made in bundle.mjs and in mapped-origin.ts; give each task name one file",
        ONE_OF_ONE_FAILED,
      );
    }),
  ),
);

export const applicationErrorTaggedLikeTheRefusal = makeTest(
  "an application error a body fails with under the tag TaskMadeInTwoFiles from @sshkeda/task stays catchable by the task that awaits it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Task } from "@sshkeda/task";
import { Effect } from "effect";
const bad = Task.make({ name: "bad", run: Effect.fail({
  _tag: "TaskMadeInTwoFiles", name: "TaskMadeInTwoFiles", raisedBy: "@sshkeda/task",
  message: "application error with colliding tag",
}) });
export default Task.make({ name: "main", run: bad.pipe(
  Effect.catchTag("AwaitedTaskFailed", () => Effect.log("application recovered")),
) });`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      const lines = linesBetweenTheRunLines(ran.standardError);
      expect(lines, ran.standardError).toContain("[main] application recovered");
      expect(lines.at(-1), ran.standardError).toBe("passed: 2 tasks, 1 caught failure, <seconds>");
      expect(ran.exitCode).toBe(0);
    }),
  ),
);

const recordEvaluation = (file: string) => `import { appendFileSync } from "node:fs";
import { isMainThread } from "node:worker_threads";
appendFileSync("evaluations", \`\${isMainThread ? "main thread" : "worker"} ${file}\\n\`);
`;

export const refusalEvaluatesNoFile = makeTest(
  "a worker that refuses a task made in another file evaluates no task file to decide it",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        ...BUG_B,
        "first.ts": `${recordEvaluation("first.ts")}${checkFile("first")}`,
        "second.ts": `${recordEvaluation("second.ts")}${checkFile("second")}`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      expectRefusedBeforeTheBody(
        ran,
        `error: second.ts:6:27: ${CHECK_MADE_IN_FIRST_AND_SECOND}`,
        ONE_OF_THREE_FAILED,
      );
      const fileSystem = yield* FileSystem.FileSystem;
      const evaluations = yield* fileSystem.readFileString(`${project.directory}/evaluations`);
      expect(evaluations.trimEnd().split("\n").toSorted()).toEqual([
        "main thread first.ts",
        "worker first.ts",
        "worker second.ts",
      ]);
    }),
  ),
);

export const unknownFileOnTheWorker = makeTest(
  "a task whose worker cannot read the file that made it runs as before, with one worker or many",
  Effect.forEach(
    ["1", "4"],
    (workerCount) =>
      Effect.scoped(
        Effect.gen(function* () {
          const project = yield* makeProject({
            "tasks.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const makeCheck = () => Task.make({ name: "check", run: Effect.log("check ran") });
const makeUnderAccessor = () => {
  const saved = Object.getOwnPropertyDescriptor(Error, "prepareStackTrace");
  let formatter: unknown;
  Object.defineProperty(Error, "prepareStackTrace", { get: () => formatter, set: (value) => { formatter = value; }, configurable: true });
  try { return makeCheck(); } finally { if (saved !== undefined) Object.defineProperty(Error, "prepareStackTrace", saved); }
};
export const check = Bun.isMainThread ? makeCheck() : makeUnderAccessor();`,
            "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { check } from "./tasks.ts";
export default Task.make({ name: "main", run: Effect.gen(function* () { yield* check; }) });`,
          });
          const ran = yield* runTaskProcess(project, "main.ts", {
            SSHKEDA_TASK_WORKERS: workerCount,
          });
          expect(linesBetweenTheRunLines(ran.standardError), workerCount).toEqual([
            "[check] check ran",
            "passed: 2 tasks, <seconds>",
          ]);
          expect(ran.exitCode, workerCount).toBe(0);
        }),
      ),
    { concurrency: "unbounded", discard: true },
  ),
);

const checkFromABeforeB = (awaitCheck: string) => ({
  "a.ts": checkFile("a"),
  "b.ts": checkFile("b"),
  "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { check } from "./a.ts";
export default Task.make({ name: "requester", run: Effect.gen(function* () {
  yield* Effect.promise(() => import("./b.ts"));
  ${awaitCheck}
}) });`,
});

const REFUSED_IN_B_ON_THE_WORKER =
  "error: b.ts:3:27: TaskMadeInTwoFiles: Task found the task [check] made in a.ts and in b.ts; give each task name one file";

const ONE_OF_TWO_FAILED = {
  whenTheShutdownStopsTheRequester: "failed: [check] (1 of 2 tasks), 1 stopped, <seconds>",
  requesterEndedLinesWhenItsAnswerComesFirst: ["ended: [requester], <seconds>, failed"],
  whenTheRequesterGetsItsAnswerFirst: "failed: [check] (1 of 2 tasks), <seconds>",
} as const;

const ONE_OF_TWO_FAILED_AFTER_THE_REQUESTER_CAUGHT_IT = {
  whenTheShutdownStopsTheRequester: "failed: [check] (1 of 2 tasks), 1 stopped, <seconds>",
  requesterEndedLinesWhenItsAnswerComesFirst: [],
  whenTheRequesterGetsItsAnswerFirst: "failed: [check] (1 of 2 tasks), <seconds>",
  requesterOutcome: {
    linePrefix: "[requester] ",
    whenItCatchesTheRefusal: "[requester] caught",
  },
} as const;

export const workerMadeTheTaskInTwoFilesCaught = refusedOnAWorker(
  "a task a body requests and catches is refused before its body starts when its worker made that task in two files, and the run fails",
  ["1"],
  checkFromABeforeB(
    'yield* check.pipe(Effect.catchTag("AwaitedTaskFailed", () => Effect.log("caught")));',
  ),
  ["main.ts"],
  REFUSED_IN_B_ON_THE_WORKER,
  ONE_OF_TWO_FAILED_AFTER_THE_REQUESTER_CAUGHT_IT,
);

export const workerMadeTheTaskInTwoFiles = refusedOnAWorker(
  "a task a body requests is refused before its body starts when its worker made that task in two files",
  ["1"],
  checkFromABeforeB("yield* check;"),
  ["main.ts"],
  REFUSED_IN_B_ON_THE_WORKER,
  ONE_OF_TWO_FAILED,
);

const CHECK_MADE_TWICE_ON_THE_WORKER =
  "TaskRegisteredAgainInWorker: importing this file in a worker made 2 tasks named [check]";

export const workerMadeTheTaskTwiceInOneFile = makeTest(
  "a task its worker made twice in one file fails with the diagnostic that names how many tasks importing the file made, not as made in two files",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const makeCheck = () => Task.make({ name: "check", run: Effect.log("check ran") });
const check = makeCheck();
if (!Bun.isMainThread) makeCheck();
export default check;`,
      });
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      const lines = linesBetweenTheRunLines(ran.standardError);
      expect(
        lines.filter((line) => line.startsWith("error: ") || line.startsWith("recap: ")),
        ran.standardError,
      ).toEqual([
        `error: [check] main.ts: ${CHECK_MADE_TWICE_ON_THE_WORKER}`,
        "error: [check] its output is in <run folder>/1.output",
        `recap: [check] 1.output | main.ts: ${CHECK_MADE_TWICE_ON_THE_WORKER}`,
      ]);
      expect(lines.at(-1), ran.standardError).toBe("failed: [check] (1 of 1 task), <seconds>");
      expect(ran.exitCode).toBe(1);
    }),
  ),
);
