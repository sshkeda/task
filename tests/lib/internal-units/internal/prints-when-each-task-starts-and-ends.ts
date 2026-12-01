import { expect } from "bun:test";

import { Effect, FileSystem } from "effect";

import { edit } from "../../../shared/access-files.ts";
import { REPOSITORY_DIRECTORY } from "../../../shared/find-repository-directory.ts";
import { makeProjectUsingTaskFrom } from "../../../shared/make-projects.ts";
import { makeScratchDirectory } from "../../../shared/make-temporary-directories.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { runTaskProcess } from "../../../shared/run-task-processes.ts";
import { linesBetweenTheRunLines } from "../../../shared/split-run-lines.ts";

const HELD_BACK_WRITE = "200 millis";

export const runLineComesBeforeWhatTheTaskFileWritesAsItLoads = makeTest(
  "the run line is written before the run process imports the task file, even when each write to standard error is held back, so lines the task file writes straight to standard error as it loads there come after it",
  Effect.scoped(
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const repository = yield* REPOSITORY_DIRECTORY;
      const engine = yield* makeScratchDirectory;
      yield* fileSystem.copy(`${repository}/src`, `${engine}/src`);
      yield* fileSystem.copyFile(`${repository}/package.json`, `${engine}/package.json`);
      yield* fileSystem.symlink(`${repository}/node_modules`, `${engine}/node_modules`);
      yield* edit(
        `${engine}/src/lib/task/internal/run-root-task.ts`,
        "Stream.run(stdio.stderr()),",
        `Stream.tap(() => Effect.sleep("${HELD_BACK_WRITE}")), Stream.run(stdio.stderr()),`,
      );
      const project = yield* makeProjectUsingTaskFrom({
        taskPackageDirectoryPath: engine,
        files: {
          "main.ts": `import { isMainThread } from "node:worker_threads";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
if (Bun.main !== import.meta.path && isMainThread) {
  console.error("loading in the run process");
  await Bun.write(Bun.stderr, "written to standard error in the run process\\n");
}
export default Task.make({ name: "main", run: Effect.void });`,
        },
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode, ran.standardError).toBe(0);
      expect(linesBetweenTheRunLines(ran.standardError)).toEqual([
        "loading in the run process",
        "written to standard error in the run process",
        "passed: 1 task, <seconds>",
      ]);
    }),
  ),
);
