import { Effect } from "effect";

import { read } from "./access-files.ts";
import { makeProject } from "./make-projects.ts";
import {
  findRunDirectoryPath,
  withRunLinePathNamed,
  withSecondsNamed,
} from "./name-output-files.ts";
import { runTaskProcess } from "./run-task-processes.ts";
import { withoutStackFrames } from "./without-stack-frames.ts";

export const readFirstTaskFile = (printed: string) =>
  read(`${findRunDirectoryPath(printed)}/1.output`).pipe(
    Effect.map((written) =>
      withRunLinePathNamed(withSecondsNamed(withoutStackFrames(written)), printed)
        .trimEnd()
        .split("\n"),
    ),
  );

export const withLocationsNamed = (lines: readonly string[]) =>
  lines.map((line) => line.replace(/main\.ts:\d+:\d+/u, "main.ts:<location>"));

export const runMainTask = (body: string, options = "") =>
  Effect.gen(function* () {
    const project = yield* makeProject({
      "main.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", ${options}run: Effect.gen(function* () {
${body}
}) });`,
    });
    return yield* runTaskProcess(project, "main.ts");
  });

export const numberTexts = (printed: readonly string[]) =>
  printed.filter((line) => line.startsWith("[main] ")).map((line) => line.slice("[main] ".length));

export const numberedLines = (printed: readonly string[]) =>
  numberTexts(printed).map((text) => Number(text));
