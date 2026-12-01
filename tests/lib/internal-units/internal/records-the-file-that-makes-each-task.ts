import { expect } from "bun:test";

import { Duration, Effect, FileSystem, Schema } from "effect";

import { StartTaskFiber } from "../../../../src/shared/rpc.ts";
import { editOnce, read } from "../../../shared/access-files.ts";
import { encodeJson } from "../../../shared/encode-json.ts";
import { makeProject, makeProjectWithEngine } from "../../../shared/make-projects.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { runTaskProcess } from "../../../shared/run-task-processes.ts";

const TasksMade = Schema.Array(
  Schema.Struct({
    name: Schema.String,
    locationFile: Schema.NullOr(Schema.String),
    definitionFile: Schema.NullOr(Schema.String),
  }),
);

const TasksMadeOnEachThread = Schema.Struct({ main: TasksMade, worker: TasksMade });

const LIST_TASKS_MADE = `import { listTasksMade } from "./node_modules/@sshkeda/task/src/shared/record-tasks-made.ts";
import { filePathOfLocation } from "./node_modules/@sshkeda/task/src/shared/find-user-locations-in-stack-traces.ts";
const listCaptured = () => listTasksMade().flatMap(([name, made]) => made.map((madeTask) => ({
  name,
  locationFile: madeTask.location === undefined ? null : filePathOfLocation(madeTask.location),
  definitionFile: "definitionFile" in madeTask ? madeTask.definitionFile : "not recorded",
})));
`;

const PRINT_TASKS_MADE = `console.log(JSON.stringify(listCaptured()));`;

const PRINT_TASKS_MADE_ON_EACH_THREAD = `if (isMainThread) {
  const worker = new Worker(import.meta.path);
  const onWorker = await new Promise((resolve) => worker.once("message", resolve));
  await worker.terminate();
  console.log(JSON.stringify({ main: listCaptured(), worker: onWorker }));
} else {
  parentPort.postMessage(listCaptured());
}`;

const MAKE_CHECK = `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
`;

const runDrive = (
  files: Readonly<Record<string, string>>,
  drive: string,
  options: {
    readonly links?: Readonly<Record<string, string>>;
    readonly bunArgumentList?: readonly string[];
  } = {},
) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const project = yield* makeProject({ ...files, "drive.ts": `${LIST_TASKS_MADE}${drive}\n` });
    for (const [link, target] of Object.entries(options.links ?? {})) {
      yield* fileSystem.symlink(`${project.directory}/${target}`, `${project.directory}/${link}`);
    }
    const ran = yield* runTaskProcess(
      project,
      "drive.ts",
      {},
      project.directory,
      [],
      "ignore",
      options.bunArgumentList ?? [],
    );
    expect(ran.exitCode, ran.standardError).toBe(0);
    return {
      directory: project.directory,
      printed: ran.standardOutput.trimEnd().split("\n").at(-1) ?? "",
    };
  });

const captureTasksMade = (
  files: Readonly<Record<string, string>>,
  load: string,
  options?: Parameters<typeof runDrive>[2],
) =>
  runDrive(files, `${load}\n${PRINT_TASKS_MADE}`, options).pipe(
    Effect.flatMap(({ directory, printed }) =>
      Schema.decodeEffect(Schema.fromJsonString(TasksMade))(printed).pipe(
        Effect.map((made) => ({ directory, made })),
      ),
    ),
  );

const captureTasksMadeOnEachThread = (files: Readonly<Record<string, string>>, load: string) =>
  runDrive(
    files,
    `import { isMainThread, parentPort, Worker } from "node:worker_threads";\n${load}\n${PRINT_TASKS_MADE_ON_EACH_THREAD}`,
  ).pipe(
    Effect.flatMap(({ directory, printed }) =>
      Schema.decodeEffect(Schema.fromJsonString(TasksMadeOnEachThread))(printed).pipe(
        Effect.map((made) => ({ directory, made })),
      ),
    ),
  );

const madeIn = (locationFile: string | null, definitionFile: string | null) => [
  { name: "check", locationFile, definitionFile },
];

export const madeDirectly = makeTest(
  "a task made directly in a file records that file as its definition file, and its location stays in that file",
  Effect.scoped(
    Effect.gen(function* () {
      const { directory, made } = yield* captureTasksMade(
        {
          "tasks.ts": `${MAKE_CHECK}export const check = Task.make({ name: "check", run: Effect.log("check ran") });`,
        },
        `await import("./tasks.ts");`,
      );
      expect(made).toEqual(madeIn(`${directory}/tasks.ts`, `${directory}/tasks.ts`));
    }),
  ),
);

export const madeByAHelperThatReturnsTheMake = makeTest(
  "a task made by a helper that ends in return Task.make(...) records the calling file as its definition file, since Bun drops the helper's stack frame",
  Effect.scoped(
    Effect.gen(function* () {
      const { directory, made } = yield* captureTasksMade(
        {
          "helper.ts": `${MAKE_CHECK}export const makeCheck = () => {
  return Task.make({ name: "check", run: Effect.log("check ran") });
};`,
          "adapter.ts": `import { makeCheck } from "./helper.ts";
export const check = makeCheck();`,
        },
        `await import("./adapter.ts");`,
      );
      expect(made).toEqual(madeIn(`${directory}/adapter.ts`, `${directory}/adapter.ts`));
    }),
  ),
);

export const madeByAPackageHelperThatKeepsItsFrame = makeTest(
  "a task made by a package helper under node_modules that keeps its stack frame records the package file as its definition file, while its location still skips node_modules to the calling file",
  Effect.scoped(
    Effect.gen(function* () {
      const { directory, made } = yield* captureTasksMade(
        {
          "node_modules/helper-package/package.json": `{ "name": "helper-package", "type": "module", "exports": "./index.ts" }`,
          "node_modules/helper-package/index.ts": `${MAKE_CHECK}export const makeCheck = () => {
  try {
    return Task.make({ name: "check", run: Effect.log("check ran") });
  } finally {
    Date.now();
  }
};`,
          "adapter.ts": `import { makeCheck } from "helper-package";
export const check = makeCheck();`,
        },
        `await import("./adapter.ts");`,
      );
      expect(made).toEqual(
        madeIn(`${directory}/adapter.ts`, `${directory}/node_modules/helper-package/index.ts`),
      );
    }),
  ),
);

export const madeInACommonJsModule = makeTest(
  "a task made at the top of a CommonJS module records that module as its definition file, whether the module is loaded with import or with require() inside a function",
  Effect.forEach(
    [`await import("./tasks.cjs");`, `const load = () => require("./tasks.cjs");\nload();`],
    (load) =>
      Effect.scoped(
        Effect.gen(function* () {
          const { directory, made } = yield* captureTasksMade(
            {
              "tasks.cjs": `const { Effect } = require("effect");
const { Task } = require("@sshkeda/task");
exports.check = Task.make({ name: "check", run: Effect.log("check ran") });`,
            },
            load,
          );
          expect(made, load).toEqual(madeIn(`${directory}/tasks.cjs`, `${directory}/tasks.cjs`));
        }),
      ),
    { discard: true },
  ),
);

export const madeInAFileReachedThroughASymbolicLink = makeTest(
  "a task made in a file imported through a symbolic link records the path Bun reports, the target path by default and the link path under --preserve-symlinks, as both its definition file and its location",
  Effect.forEach(
    [
      { bunArgumentList: [], reportedDirectory: "real" },
      { bunArgumentList: ["--preserve-symlinks"], reportedDirectory: "linked" },
    ],
    ({ bunArgumentList, reportedDirectory }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const { directory, made } = yield* captureTasksMade(
            {
              "real/tasks.ts": `${MAKE_CHECK}export const check = Task.make({ name: "check", run: Effect.log("check ran") });`,
            },
            `await import("./linked/tasks.ts");`,
            { links: { linked: "real" }, bunArgumentList },
          );
          const reportedFile = `${directory}/${reportedDirectory}/tasks.ts`;
          expect(made, reportedDirectory).toEqual(madeIn(reportedFile, reportedFile));
        }),
      ),
    { discard: true },
  ),
);

export const madeInAFileImportedWithAQuery = makeTest(
  "a task made in a file imported with a query string records the file path without the query as both its definition file and its location",
  Effect.scoped(
    Effect.gen(function* () {
      const { directory, made } = yield* captureTasksMade(
        {
          "tasks.ts": `${MAKE_CHECK}export const check = Task.make({ name: "check", run: Effect.log("check ran") });`,
        },
        `await import("./tasks.ts?x");`,
      );
      expect(made).toEqual(madeIn(`${directory}/tasks.ts`, `${directory}/tasks.ts`));
    }),
  ),
);

export const madeWithoutAStack = makeTest(
  "a task made while an Error.prepareStackTrace accessor is installed records no definition file and no location",
  Effect.scoped(
    Effect.gen(function* () {
      const { made } = yield* captureTasksMade(
        {
          "tasks.ts": `${MAKE_CHECK}let formatter: unknown;
Object.defineProperty(Error, "prepareStackTrace", { get: () => formatter, set: (value) => { formatter = value; }, configurable: true });
export const check = Task.make({ name: "check", run: Effect.log("check ran") });`,
        },
        `await import("./tasks.ts");`,
      );
      expect(made).toEqual(madeIn(null, null));
    }),
  ),
);

export const helperTransformedOnlyOnTheMainThread = makeTest(
  "a loader plugin on the main thread only that turns a frame-keeping helper into return Task.make(...) makes the main thread record the calling file and a worker record the helper's file",
  Effect.scoped(
    Effect.gen(function* () {
      const tailHelper = yield* encodeJson(
        `${MAKE_CHECK}export const makeCheck = () => {\n  return Task.make({ name: "check", run: Effect.log("check ran") });\n};`,
      );
      const { directory, made } = yield* captureTasksMadeOnEachThread(
        {
          "factory.ts": `${MAKE_CHECK}export const makeCheck = () => {
  try {
    return Task.make({ name: "check", run: Effect.log("check ran") });
  } finally {
    Date.now();
  }
};`,
          "adapter.ts": `import { makeCheck } from "./factory.ts";
export const check = makeCheck();`,
        },
        `if (isMainThread) Bun.plugin({ name: "drop the try", setup(build) {
  build.onLoad({ filter: /factory\\.ts$/ }, () => ({ loader: "ts", contents: ${tailHelper} }));
} });
await import("./adapter.ts");`,
      );
      expect(made).toEqual({
        main: madeIn(`${directory}/adapter.ts`, `${directory}/adapter.ts`),
        worker: madeIn(`${directory}/factory.ts`, `${directory}/factory.ts`),
      });
    }),
  ),
);

export const sourceMapSuppliedOnlyOnTheMainThread = makeTest(
  "a loader plugin on the main thread only that supplies a built file's inline source map makes the main thread record the source file and a worker record the built file",
  Effect.scoped(
    Effect.gen(function* () {
      const { directory, made } = yield* captureTasksMadeOnEachThread(
        {
          "origin.ts": `${MAKE_CHECK}export const check = Task.make({ name: "check", run: Effect.log("check ran") });`,
        },
        `if (isMainThread) {
  for (const sourcemap of ["none", "inline"] as const) {
    const built = await Bun.build({ entrypoints: [import.meta.dir + "/origin.ts"], external: ["@sshkeda/task", "effect"], target: "bun", format: "esm", minify: true, sourcemap });
    if (!built.success) throw new AggregateError(built.logs);
    await Bun.write(import.meta.dir + (sourcemap === "none" ? "/bundle.mjs" : "/bundle-with-map.txt"), await built.outputs[0].text());
  }
  Bun.plugin({ name: "supply the source map", setup(build) {
    build.onLoad({ filter: /bundle\\.mjs$/ }, async () => ({ loader: "js", contents: await Bun.file(import.meta.dir + "/bundle-with-map.txt").text() }));
  } });
}
await import("./bundle.mjs");`,
      );
      expect(made).toEqual({
        main: madeIn(`${directory}/origin.ts`, `${directory}/origin.ts`),
        worker: madeIn(`${directory}/bundle.mjs`, `${directory}/bundle.mjs`),
      });
    }),
  ),
);

const DEFINITION_FILE = "/project/tasks.ts";

const START_CLEANUP_SECONDS = 5;

const roundTrip = <Value>(schema: Schema.Codec<Value, unknown>, value: Value) =>
  Schema.encodeEffect(schema)(value).pipe(
    Effect.map((encoded) => structuredClone(encoded)),
    Effect.flatMap((encoded) => Schema.decodeEffect(schema)(encoded)),
  );

export const startMessageCarriesTheDefinitionFile = makeTest(
  "the message that starts a task on a worker carries its definition file, known or null, unchanged through its codec",
  Effect.forEach(
    [DEFINITION_FILE, null],
    (taskDefinitionFile) =>
      Effect.gen(function* () {
        const start = {
          taskName: "check",
          rootTaskFilePath: "/project/main.ts",
          taskFilePath: DEFINITION_FILE,
          taskDefinitionFile,
          runDirectoryPath: "/project",
          commandRecapDirectoryPath: null,
          cleanup: Duration.seconds(START_CLEANUP_SECONDS),
          traceId: "trace",
          spanId: "span",
          standardInput: { isTerminal: false, rootTaskName: "main" },
        };
        expect(yield* roundTrip(StartTaskFiber, start), String(taskDefinitionFile)).toEqual(start);
      }),
    { discard: true },
  ),
);

const DefinitionsSeenInARun = Schema.Array(
  Schema.Union([
    Schema.Struct({ requested: Schema.String, sent: Schema.NullOr(Schema.Json) }),
    Schema.Struct({ executed: Schema.String, definitionFile: Schema.NullOr(Schema.String) }),
  ]),
);

const RUN_REQUESTED_TASKS =
  "src/lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/run-requested-tasks.ts";

const EXECUTE_TASK =
  "src/lib/main-thread/lib/run-tasks-on-workers/lib/run-requested-task-once/internal/execute-task.ts";

export const definitionsSentAndDiscoveredInARun = makeTest(
  "in a real run, each dependency request a worker sends carries the requested task's definition file and location, and each task the main thread runs is discovered with its definition file, for a root task group, a task made at the top of a module, a task in a file a body loads with import() and a task made inside a body",
  Effect.scoped(
    Effect.gen(function* () {
      const { engine, project } = yield* makeProjectWithEngine({
        "tasks.ts": `${MAKE_CHECK}export const moduleTask = Task.make({ name: "module-task", run: Effect.log("module ran") });`,
        "late.ts": `${MAKE_CHECK}export const lateTask = Task.make({ name: "late-task", run: Effect.log("late ran") });`,
        "main.ts": `${MAKE_CHECK}import { moduleTask } from "./tasks.ts";
export const main = Task.make({ name: "main", run: Effect.gen(function* () {
  yield* moduleTask;
  const { lateTask } = yield* Effect.promise(() => import("./late.ts"));
  yield* lateTask;
  yield* Task.make({ name: "body-task", run: Effect.log("body ran") });
}) });
export default Task.all([main]);`,
      });
      const seen = yield* encodeJson(`${project.directory}/seen.jsonl`);
      const record = (value: string) =>
        `require("node:fs").appendFileSync(${seen}, JSON.stringify(${value}) + "\\n");`;
      yield* editOnce(
        `${engine}/${RUN_REQUESTED_TASKS}`,
        "    dependencyUsesParentWorker,\n  } = requested;\n",
        `    dependencyUsesParentWorker,\n  } = requested;\n  ${record("{ requested: dependencyTaskName, sent: requested.dependencyTaskDefinition }")}\n`,
      );
      yield* editOnce(
        `${engine}/${EXECUTE_TASK}`,
        `).pipe(dieOnInvariantFailure("task execution", "the requested task is registered and started"));\n    const taskRun`,
        `).pipe(dieOnInvariantFailure("task execution", "the requested task is registered and started"));\n    ${record("{ executed: taskName, definitionFile: discoveredTask.definitionFile }")}\n    const taskRun`,
      );
      const ran = yield* runTaskProcess(project, "main.ts", { SSHKEDA_TASK_WORKERS: "1" });
      expect(ran.exitCode, ran.standardError).toBe(0);
      const seenLines = (yield* read(`${project.directory}/seen.jsonl`)).trimEnd().split("\n");
      const file = (name: string) => `${project.directory}/${name}`;
      expect(
        yield* Schema.decodeEffect(Schema.fromJsonString(DefinitionsSeenInARun))(
          `[${seenLines.join(",")}]`,
        ),
      ).toEqual([
        { executed: "main.ts", definitionFile: file("main.ts") },
        { requested: "main", sent: { file: file("main.ts"), location: file("main.ts:4:26") } },
        { executed: "main", definitionFile: file("main.ts") },
        {
          requested: "module-task",
          sent: { file: file("tasks.ts"), location: file("tasks.ts:3:32") },
        },
        { executed: "module-task", definitionFile: file("tasks.ts") },
        { requested: "late-task", sent: { file: file("late.ts"), location: file("late.ts:3:30") } },
        { executed: "late-task", definitionFile: file("late.ts") },
        {
          requested: "body-task",
          sent: { file: file("main.ts"), location: file("main.ts:8:15") },
        },
        { executed: "body-task", definitionFile: file("main.ts") },
      ]);
    }),
  ),
);
