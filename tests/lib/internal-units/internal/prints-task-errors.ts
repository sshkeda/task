import { expect } from "bun:test";

import { Effect, FileSystem, Schema } from "effect";

import { REPOSITORY_DIRECTORY } from "../../../shared/find-repository-directory.ts";
import { makeTest } from "../../../shared/make-tests.ts";

const FEWEST_EXPECTED_ERROR_CLASSES = 50;

const USER_CONSTRUCTED_ERROR_CLASSES = new Set(["TaskError", "ReportedErrors"]);

export const everyTaskErrorTagIsConstructedInSource = makeTest(
  "every Task error class is tagged with its own name and constructed in src, so searching the shipped source for new <Tag>( finds where it is raised",
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const repository = yield* REPOSITORY_DIRECTORY;
    const sourceFilePaths = (yield* fileSystem.readDirectory(`${repository}/src`, {
      recursive: true,
    })).filter((sourceFilePath) => sourceFilePath.endsWith(".ts"));
    const sourceText = (yield* Effect.forEach(sourceFilePaths, (sourceFilePath) =>
      fileSystem.readFileString(`${repository}/src/${sourceFilePath}`),
    )).join("\n");
    const declarations = yield* Effect.forEach(
      sourceText.matchAll(
        /class (?<className>\w+) extends Schema\.TaggedError<\k<className>>\(\)\(\s*(?:"(?<tagLiteral>\w+)"|(?<tagConstant>\w+))/gu,
      ),
      (declaration) =>
        Schema.decodeUnknownEffect(
          Schema.Tuple([
            Schema.String,
            Schema.String,
            Schema.UndefinedOr(Schema.String),
            Schema.UndefinedOr(Schema.String),
          ]),
        )([...declaration]).pipe(
          Effect.map(([, className, tagLiteral, tagConstant]) => ({
            className,
            tagLiteral,
            tagConstant,
          })),
        ),
    );
    expect(declarations.length).toBeGreaterThan(FEWEST_EXPECTED_ERROR_CLASSES);
    expect(
      declarations.filter(({ className, tagLiteral, tagConstant }) =>
        tagLiteral === undefined
          ? !sourceText.includes(`const ${tagConstant} = "${className}";`)
          : tagLiteral !== className,
      ),
    ).toEqual([]);
    expect(
      declarations
        .map(({ className }) => className)
        .filter(
          (className) =>
            !USER_CONSTRUCTED_ERROR_CLASSES.has(className) &&
            !sourceText.includes(`new ${className}(`),
        ),
    ).toEqual([]);
  }),
);
