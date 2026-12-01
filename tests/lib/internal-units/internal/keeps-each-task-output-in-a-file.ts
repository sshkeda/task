import { expect } from "bun:test";

import { Task } from "@sshkeda/task";
import { Deferred, Effect, FileSystem, Path, Queue } from "effect";
import type { Cause } from "effect";

import { makeTaskOutputFiles } from "../../../../src/lib/main-thread/shared/write-task-output-files.ts";
import { standardErrorLinesDeferred } from "../../../../src/shared/print-to-standard-error.ts";
import type { makeStandardErrorLine } from "../../../../src/shared/print-to-standard-error.ts";

export const commandOutputBatchIsOneAppend = Task.make({
  name: "a batch of command output pieces is written to the task's file in one append and offered to standard error together",
  worker: "isolated",
  timeout: "1 minute",
  cleanup: "5 seconds",
  run: Effect.gen(function* () {
    const appendedTexts: string[] = [];
    const lines = yield* Queue.unbounded<ReturnType<typeof makeStandardErrorLine>, Cause.Done>();
    yield* Deferred.succeed(standardErrorLinesDeferred, lines);
    const taskOutputFiles = yield* makeTaskOutputFiles({
      runDirectoryPath: "/run",
      isRunDirectoryWritable: true,
      hasStopSignal: Effect.succeed(false),
    }).pipe(
      Effect.provideService(
        FileSystem.FileSystem,
        FileSystem.makeNoop({
          writeFile: (_filePath, data) =>
            Effect.sync(() => {
              appendedTexts.push(new TextDecoder().decode(data));
            }),
        }),
      ),
      Effect.provideService(Path.Path, yield* Path.Path.pipe(Effect.provide(Path.layer))),
    );
    const pieces = [
      { text: "one", continuesLine: false, endsLine: true },
      { text: "two", continuesLine: false, endsLine: true },
      { text: "thr", continuesLine: false, endsLine: false },
      { text: "ee", continuesLine: true, endsLine: true },
    ];
    yield* taskOutputFiles.printStreamOutput("build", 1, pieces, Effect.void, "terminal and file");
    expect(appendedTexts).toEqual(["[build] one\n[build] two\n[build] three\n"]);
    expect(yield* Queue.size(lines)).toBe(pieces.length);
  }),
});

export const replacedStackFramesAreWritten = Task.make({
  name: "a stack frame block replaced after it was written, with the block count unchanged, is written again so the task's file keeps the new frames",
  worker: "isolated",
  timeout: "1 minute",
  cleanup: "5 seconds",
  run: Effect.gen(function* () {
    const appendedTexts: string[] = [];
    const lines = yield* Queue.unbounded<ReturnType<typeof makeStandardErrorLine>, Cause.Done>();
    yield* Deferred.succeed(standardErrorLinesDeferred, lines);
    const taskOutputFiles = yield* makeTaskOutputFiles({
      runDirectoryPath: "/run",
      isRunDirectoryWritable: true,
      hasStopSignal: Effect.succeed(false),
    }).pipe(
      Effect.provideService(
        FileSystem.FileSystem,
        FileSystem.makeNoop({
          writeFile: (_filePath, data) =>
            Effect.sync(() => {
              appendedTexts.push(new TextDecoder().decode(data));
            }),
        }),
      ),
      Effect.provideService(Path.Path, yield* Path.Path.pipe(Effect.provide(Path.layer))),
    );
    yield* taskOutputFiles.keepStackFrames("build", [
      { error: "Error: bad", frames: ["at first"] },
    ]);
    yield* taskOutputFiles.printTaskErrors("build", [{ printedTaskName: "build", text: "bad" }]);
    yield* taskOutputFiles.keepStackFrames("build", [
      { error: "Error: bad", frames: ["at second"] },
    ]);
    yield* taskOutputFiles.printTaskErrors("build", [{ printedTaskName: "build", text: "worse" }]);
    const written = appendedTexts.join("");
    expect(written).toContain("error: [build] at first\n");
    expect(written).toContain("error: [build] at second\n");
  }),
});
