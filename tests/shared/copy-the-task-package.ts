import { Effect, FileSystem } from "effect";

import packageJson from "../../package.json" with { type: "json" };
import { REPOSITORY_DIRECTORY } from "./find-repository-directory.ts";

export const copyTheTaskPackageInto = (destination: string) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const repository = yield* REPOSITORY_DIRECTORY;
    yield* Effect.forEach(
      packageJson.files,
      (file) => fileSystem.copy(`${repository}/${file}`, `${destination}/${file}`),
      { discard: true },
    );
    yield* fileSystem.copyFile(`${repository}/package.json`, `${destination}/package.json`);
    yield* fileSystem.symlink(`${repository}/node_modules`, `${destination}/node_modules`);
  });
