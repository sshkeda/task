import { expect } from "bun:test";

import { Effect, FileSystem } from "effect";

import { edit } from "../../../shared/access-files.ts";
import { encodeJson } from "../../../shared/encode-json.ts";
import { REPOSITORY_DIRECTORY } from "../../../shared/find-repository-directory.ts";
import { makeProjectUsingTaskFrom } from "../../../shared/make-projects.ts";
import { makeScratchDirectory } from "../../../shared/make-temporary-directories.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { runTaskProcess } from "../../../shared/run-task-processes.ts";

export const workerOpensNoTraceFile = makeTest(
  "workers open no trace file and the main thread writes their spans and log records",
  Effect.scoped(
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const repository = yield* REPOSITORY_DIRECTORY;
      const engine = yield* makeScratchDirectory;
      yield* fileSystem.copy(`${repository}/src`, `${engine}/src`);
      yield* fileSystem.copyFile(`${repository}/package.json`, `${engine}/package.json`);
      yield* fileSystem.symlink(`${repository}/node_modules`, `${engine}/node_modules`);
      const workerOpenedTraceFile = `${engine}/worker-opened-trace-file`;
      yield* edit(
        `${engine}/src/lib/main-thread/shared/write-trace-file.ts`,
        "  const fileSystem = yield* FileSystem.FileSystem;\n",
        `  if (!Bun.isMainThread) yield* Effect.sync(() => Bun.write(${yield* encodeJson(workerOpenedTraceFile)}, ""));\n  const fileSystem = yield* FileSystem.FileSystem;\n`,
      );
      const project = yield* makeProjectUsingTaskFrom({
        taskPackageDirectoryPath: engine,
        files: {
          "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.gen(function* () {
  yield* Effect.log("first worker log");
  yield* Effect.log("second worker log");
}) });`,
        },
      });
      const result = yield* runTaskProcess(project, "main.ts");
      expect(result.exitCode).toBe(0);
      expect(yield* fileSystem.exists(workerOpenedTraceFile)).toBe(false);
      expect(result.standardError).not.toContain("the trace file is incomplete");
      const projectRunsDirectory = `${project.home}/.sshkeda-task/runs/project`;
      const runDirectoryNames = yield* fileSystem.readDirectory(projectRunsDirectory);
      expect(runDirectoryNames).toHaveLength(1);
      expect(result.standardError).toEndWith(
        `\nrun: ${projectRunsDirectory}/${String(runDirectoryNames[0])}/`,
      );
      const trace = yield* fileSystem.readFileString(
        `${projectRunsDirectory}/${String(runDirectoryNames[0])}/trace.jsonl`,
      );
      expect(trace).toContain('"stringValue":"main-thread"');
      expect(trace).toContain('"stringValue":"second worker log"');
      expect(
        trace
          .split("\n")
          .filter((line) => line.includes('"resourceSpans"'))
          .join("\n"),
      ).toContain('"stringValue":"worker"');
    }),
  ),
);
