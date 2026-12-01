import { expect } from "bun:test";

import { Effect } from "effect";

import { exists } from "../shared/access-files.ts";
import { findMisprintedErrorLines } from "../shared/find-misprinted-error-lines.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { runTaskProcess } from "../shared/run-task-processes.ts";

export const removedRootFile = makeTest(
  "a root task file removed before run fails startup with the original filename",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { unlinkSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
unlinkSync(import.meta.filename);
export default Task.make({ name: "main", run: Effect.log("body ran") });`,
      });
      const failedRun = yield* runTaskProcess(project, "main.ts");
      expect(failedRun.exitCode).toBe(1);
      expect(failedRun.standardError).toContain(
        "main.ts: Error: ENOENT: no such file or directory, lstat ",
      );
      expect(failedRun.standardError).toContain(
        " (ENOENT)\nerror: could not resolve the root task file",
      );
      expect(failedRun.standardError).not.toContain("FileSystem.");
      expect(findMisprintedErrorLines(failedRun.standardError)).toEqual([]);
      expect(failedRun.standardError).not.toContain("body ran");
      expect(failedRun.standardError).not.toContain("PlatformError");
    }),
  ),
);

export const inaccessibleWorkingDirectory = makeTest(
  "a chdir failure after task discovery reports the package directory before any body starts, followed by a failed summary of no tasks and the run line naming the run folder",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const changeWorkingDirectory = process.chdir;
process.chdir = (directory) => changeWorkingDirectory(directory + "/missing-directory");
export default Task.make({ name: "main", run: Effect.log("body ran") });`,
      });
      const failedRun = yield* runTaskProcess(project, "main.ts");
      expect(failedRun.exitCode).toBe(1);
      const [firstRunLine, errorLine, contextLine, summaryLine, runLine, ...linesAfterIt] =
        failedRun.standardError.split("\n");
      expect(firstRunLine).toBe(runLine);
      expect(summaryLine).toMatch(/^failed: 0 of 0 tasks, \d+\.\ds$/u);
      expect(runLine).toStartWith(`run: ${project.home}/.sshkeda-task/runs/project/`);
      expect(runLine).toEndWith("/");
      expect(linesAfterIt).toEqual([]);
      expect(yield* exists(`${runLine?.slice("run: ".length)}trace.jsonl`)).toBe(true);
      expect(errorLine).toBe(
        `error: Error: ENOENT: no such file or directory, chdir '${project.directory}' -> '${project.directory}/missing-directory' (ENOENT)`,
      );
      expect(contextLine).toBe(`error: could not enter root task directory "${project.directory}"`);
      expect(findMisprintedErrorLines(failedRun.standardError)).toEqual([]);
      expect(failedRun.standardError).not.toContain("body ran");
    }),
  ),
);

const SOCKET_PATH = "/tmp/sshkeda_task-supervisor-test/supervisor.sock";

const errorLinesOfFailure = (failure: string) =>
  Effect.gen(function* () {
    const project = yield* makeProject({
      "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.fail(${failure}) });`,
    });
    const ran = yield* runTaskProcess(project, "main.ts");
    expect(ran.exitCode, ran.standardError).toBe(1);
    return ran.standardError
      .split("\n")
      .filter((line) => line.startsWith("error: ") || line.startsWith("recap: "))
      .filter((line) => !line.startsWith("error: [main] its output is in "));
  });

export const locatedSystemError = makeTest(
  "a system error that names its file keeps both the file and its error code",
  Effect.scoped(
    Effect.gen(function* () {
      expect(
        yield* errorLinesOfFailure(
          `{ filePath: "${SOCKET_PATH}", message: "permission denied", code: "EPERM", errno: 1, syscall: "open" }`,
        ),
      ).toEqual([
        `error: [main] main.ts:3:21: UntaggedFailure: ${SOCKET_PATH} permission denied (EPERM)`,
        `recap: [main] 1.output | main.ts:3:21: UntaggedFailure: ${SOCKET_PATH} permission denied (EPERM)`,
      ]);
    }),
  ),
);

export const applicationErrorCode = makeTest(
  "an error code from the task's own error is not printed as a system error code",
  Effect.scoped(
    Effect.gen(function* () {
      expect(yield* errorLinesOfFailure(`{ code: "EXPIRED", message: "session ended" }`)).toEqual([
        "error: [main] main.ts:3:21: UntaggedFailure: session ended",
        "recap: [main] 1.output | main.ts:3:21: UntaggedFailure: session ended",
      ]);
    }),
  ),
);

export const packageSearch = makeTest(
  "a package manifest symlink loop fails the package search with its path and cause",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { unlinkSync, symlinkSync } from "node:fs";
import { Effect } from "effect";
import { Task } from "@sshkeda/task";
const packageJsonFilePath = import.meta.dir + "/package.json";
unlinkSync(packageJsonFilePath);
symlinkSync(packageJsonFilePath, packageJsonFilePath);
export default Task.make({ name: "main", run: Effect.log("body ran") });`,
      });
      const failedRun = yield* runTaskProcess(project, "main.ts");
      expect(failedRun.exitCode).toBe(1);
      expect(failedRun.standardError).toContain(
        "package.json: Error: ELOOP: too many symbolic links encountered, access ",
      );
      expect(failedRun.standardError).toContain(
        " (ELOOP)\nerror: could not check for package.json",
      );
      expect(failedRun.standardError).not.toContain("FileSystem.");
      expect(findMisprintedErrorLines(failedRun.standardError)).toEqual([]);
      expect(failedRun.standardError).not.toContain("body ran");
      expect(failedRun.standardError).not.toContain("PlatformError");
    }),
  ),
);

export const supervisorSocketDirectoryMissing = makeTest(
  "a run whose TMPDIR does not exist cannot open the socket it reports to its supervisor on, so it prints the OS error with its code and that context and exits 1 before any body starts",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.log("body ran") });`,
      });
      const missingDirectory = `${project.directory}/missing-temporary-directory`;
      const failedRun = yield* runTaskProcess(project, "main.ts", { TMPDIR: missingDirectory });
      expect(failedRun.exitCode).toBe(1);
      const [errorLine, contextLine, ...linesAfterIt] = failedRun.standardError.split("\n");
      expect(errorLine).toStartWith(
        `error: Error: ENOENT: no such file or directory, mkdtemp '${missingDirectory}/`,
      );
      expect(errorLine).toEndWith("' (ENOENT)");
      expect(contextLine).toBe(
        "error: could not open the socket the run reports to its supervisor on",
      );
      expect(linesAfterIt).toEqual([]);
      expect(findMisprintedErrorLines(failedRun.standardError)).toEqual([]);
    }),
  ),
);
