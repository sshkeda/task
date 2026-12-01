import { Struct } from "effect";

export const STRICT_COMPILER_OPTIONS = {
  target: "ESNext",
  module: "NodeNext",
  strict: true,
  noUncheckedIndexedAccess: true,
  noPropertyAccessFromIndexSignature: true,
  exactOptionalPropertyTypes: true,
  noImplicitReturns: true,
  noUnusedLocals: true,
  noUnusedParameters: true,
  noImplicitOverride: true,
  noFallthroughCasesInSwitch: true,
  allowUnreachableCode: false,
  allowUnusedLabels: false,
  erasableSyntaxOnly: true,
  verbatimModuleSyntax: true,
  rewriteRelativeImportExtensions: true,
  allowImportingTsExtensions: true,
  types: ["bun"],
} as const;

export const CONSUMER_SOURCE_FILES = {
  "tasks.ts": `import { Effect, Layer, Schema } from "effect";
import { Task, Tasks } from "@sshkeda/task";
import { CommandFailed, type PrintableError } from "@sshkeda/task/errors";
export const echoOptions = { timeout: "1 minute", cleanup: "5 seconds" } as const;
export const echoed = Task.make({ name: "echoed", output: Schema.String, run: Task.exec("echo", ["echoed"]), ...echoOptions });
export const main = Task.make({ name: "main", run: Effect.gen(function* () {
  const printed = yield* echoed;
  yield* Effect.log(\`strict consumer saw \${printed.trim()}\`);
  const stubbed = yield* Task.exec("echo", ["stubbed"]).pipe(Effect.provide(stubbedTasks));
  yield* Effect.log(\`strict consumer with stubbed Tasks saw \${stubbed.trim()}\`);
}) });
export const stubbedTasks = Layer.succeed(Tasks, {
  requestResult: () => Effect.die("the stub requests no tasks"),
});
export const isCommandFailure = (failure: unknown): failure is CommandFailed =>
  failure instanceof CommandFailed;
export const commandFailureLocation = (failure: { readonly location?: string }) => failure.location;
export const describedCommandFailure = (failure: CommandFailed) => commandFailureLocation(failure);
export const commandFailureStdio = (failure: CommandFailed): { readonly stdio?: "inherit" } => failure;
export const printableErrorFields = (printable: PrintableError): {
  readonly taskName?: string;
  readonly context?: readonly string[];
  readonly outputLines?: readonly (string | null)[];
} => printable;
export const echoedText = (text: string) => Task.exec("echo", [text]);
`,
  "count-lines.ts": `import { Effect } from "effect";
import { echoedText } from "./tasks.ts";
export const echoedLineCount = (text: string) =>
  echoedText(text).pipe(Effect.map((printed) => printed.split("\\n").length));
`,
  "refused.ts": `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
import { CommandFailed } from "@sshkeda/task/errors";
// @ts-expect-error
export const dated = Task.make({ name: "dated", output: Date, run: Effect.succeed(new Date()) });
export const commandEnd = { command: "sh", code: 1, standardOutput: "", standardError: "" };
export const plainFailure = new CommandFailed(commandEnd);
// @ts-expect-error
export const nestedFailure = new CommandFailed({ ...commandEnd, nestedRecapLines: [] });
`,
  "run.ts": `import { main } from "./tasks.ts";
export default main;
`,
} as const;

export const STRICT_CONSUMER_TSCONFIG_FILES = {
  "tsconfig.json": {
    compilerOptions: {
      ...STRICT_COMPILER_OPTIONS,
      declaration: true,
      emitDeclarationOnly: true,
      outDir: "declarations",
    },
    include: Object.keys(CONSUMER_SOURCE_FILES),
  },
  "tsconfig.bun-condition-node-next.json": {
    compilerOptions: { ...STRICT_COMPILER_OPTIONS, noEmit: true, customConditions: ["bun"] },
    include: Object.keys(CONSUMER_SOURCE_FILES),
  },
  "tsconfig.bun-init-without-dom.json": {
    compilerOptions: {
      ...STRICT_COMPILER_OPTIONS,
      lib: ["ESNext"],
      skipLibCheck: true,
      module: "Preserve",
      moduleResolution: "Bundler",
      noEmit: true,
    },
    include: Object.keys(CONSUMER_SOURCE_FILES),
  },
  "tsconfig.without-target-or-module.json": {
    compilerOptions: Struct.omit({ ...STRICT_COMPILER_OPTIONS, noEmit: true }, [
      "target",
      "module",
    ]),
    include: Object.keys(CONSUMER_SOURCE_FILES),
  },
  "tsconfig.bun-condition-bundler.json": {
    compilerOptions: {
      ...STRICT_COMPILER_OPTIONS,
      module: "Preserve",
      moduleResolution: "Bundler",
      noEmit: true,
      customConditions: ["bun"],
    },
    include: Object.keys(CONSUMER_SOURCE_FILES),
  },
};
