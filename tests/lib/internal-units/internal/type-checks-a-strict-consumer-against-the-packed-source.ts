import { expect } from "bun:test";

import { Task } from "@sshkeda/task";
import { Effect, FileSystem, Path, Record } from "effect";

import packageJson from "../../../../package.json" with { type: "json" };
import { encodeJson } from "../../../shared/encode-json.ts";
import { REPOSITORY_DIRECTORY } from "../../../shared/find-repository-directory.ts";
import { makeScratchDirectory } from "../../../shared/make-temporary-directories.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { packPackageTarballInto } from "../../../shared/pack-package-tarball.ts";
import { runTaskProcess } from "../../../shared/run-task-processes.ts";
import {
  CONSUMER_SOURCE_FILES,
  STRICT_CONSUMER_TSCONFIG_FILES,
} from "../../../shared/strict-consumer-files.ts";

const PACKAGE_FILES_LOADED_BY_PATH = [
  "src/lib/worker-thread/index.ts",
  "src/lib/task/internal/start-the-run.ts",
  "src/lib/supervise-the-run/internal/start-watching-the-supervisor.ts",
].map((packageFile) => `node_modules/${packageJson.name}/${packageFile}`);

const CONSUMER_TSCONFIG_FILES = Record.map(STRICT_CONSUMER_TSCONFIG_FILES, (tsconfig) => ({
  ...tsconfig,
  files: PACKAGE_FILES_LOADED_BY_PATH,
}));

export const strictConsumerUsesPackedTarball = makeTest(
  "consumers with strict tsconfigs, a bun condition, only the ESNext lib or no target or module option type-check the packed TypeScript source without errors, emit declarations that name the package, and run tasks with Bun",
  Effect.scoped(
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const repository = yield* REPOSITORY_DIRECTORY;
      const tarballDirectory = yield* fileSystem.makeTempDirectoryScoped();
      const consumer = yield* fileSystem.realPath(yield* fileSystem.makeTempDirectoryScoped());
      const tarball = yield* packPackageTarballInto(tarballDirectory);
      const consumerPackageJson = {
        name: "strict-consumer",
        type: "module",
        dependencies: {
          [packageJson.name]: `file:${tarball}`,
          effect: packageJson.devDependencies.effect,
          "@types/bun": packageJson.devDependencies["@types/bun"],
        },
      };
      for (const [fileName, json] of Object.entries({
        "package.json": consumerPackageJson,
        ...CONSUMER_TSCONFIG_FILES,
      })) {
        yield* fileSystem.writeFileString(path.join(consumer, fileName), yield* encodeJson(json));
      }
      for (const [fileName, text] of Object.entries(CONSUMER_SOURCE_FILES)) {
        yield* fileSystem.writeFileString(path.join(consumer, fileName), text);
      }
      yield* Task.exec("bun", ["install"], { cwd: consumer });
      const packedSourceDirectory = path.join(consumer, "node_modules", packageJson.name, "src");
      const shippedSourceFiles = (yield* fileSystem.readDirectory(packedSourceDirectory, {
        recursive: true,
      }))
        .filter((sourceFile) => sourceFile.endsWith(".ts"))
        .map((sourceFile) => path.join(packedSourceDirectory, sourceFile));
      for (const tsconfigFileName of Object.keys(CONSUMER_TSCONFIG_FILES)) {
        const typeCheckedFiles = (yield* Task.exec(
          path.join(repository, "node_modules/.bin/tsc"),
          ["--project", tsconfigFileName, "--listFiles"],
          { cwd: consumer },
        )).split("\n");
        const taskPackageFiles = typeCheckedFiles.filter((typeCheckedFile) =>
          typeCheckedFile.includes(`/node_modules/${packageJson.name}/`),
        );
        for (const shippedSourceFile of shippedSourceFiles) {
          expect(taskPackageFiles, tsconfigFileName).toContain(shippedSourceFile);
        }
      }
      const emittedDeclarations = yield* fileSystem.readFileString(
        path.join(consumer, "declarations/tasks.d.ts"),
      );
      expect(emittedDeclarations).toContain(`import { Task, Tasks } from "${packageJson.name}";`);
      expect(emittedDeclarations).toContain(`from "${packageJson.name}/errors"`);
      expect(emittedDeclarations).not.toMatch(/import\("\.\.\/|from "\.\.\//u);
      expect(
        yield* fileSystem.readFileString(path.join(consumer, "declarations/count-lines.d.ts")),
      ).toContain(`import("${packageJson.name}").Tasks`);
      const ran = yield* runTaskProcess(
        { directory: consumer, home: yield* makeScratchDirectory, scope: yield* Effect.scope },
        "run.ts",
      );
      expect(ran.exitCode).toBe(0);
      expect(ran.standardError).toContain("[main] strict consumer saw echoed");
      expect(ran.standardError).toContain("[main] strict consumer with stubbed Tasks saw stubbed");
    }),
  ),
  "2 minutes",
);
