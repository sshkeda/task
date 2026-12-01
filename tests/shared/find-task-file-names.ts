import { Effect, FileSystem } from "effect";

import { read } from "./access-files.ts";

const OUTPUT_FILE_NAME = /^\d+\.output$/u;

const readTaskFiles = (runDirectoryPath: string) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const fileNames = (yield* fileSystem.readDirectory(runDirectoryPath))
      .filter((fileName) => OUTPUT_FILE_NAME.test(fileName))
      .toSorted((left, right) => left.localeCompare(right, "en", { numeric: true }));
    return yield* Effect.forEach(fileNames, (fileName) =>
      read(`${runDirectoryPath}/${fileName}`).pipe(Effect.map((text) => ({ fileName, text }))),
    );
  });

const findTaskFile = (runDirectoryPath: string, taskName: string) =>
  readTaskFiles(runDirectoryPath).pipe(
    Effect.map((files) => files.find(({ text }) => text.startsWith(`started: [${taskName}], `))),
  );

export const findTaskFileName = (runDirectoryPath: string, taskName: string) =>
  findTaskFile(runDirectoryPath, taskName).pipe(Effect.map((file) => file?.fileName ?? null));

export const readTaskFileText = (runDirectoryPath: string, taskName: string) =>
  findTaskFile(runDirectoryPath, taskName).pipe(Effect.map((file) => file?.text ?? ""));

export const readStartedLines = (runDirectoryPath: string) =>
  readTaskFiles(runDirectoryPath).pipe(
    Effect.map((files) =>
      files.flatMap(({ text }) => text.split("\n").filter((line) => line.startsWith("started: "))),
    ),
  );
