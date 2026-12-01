import { inspect } from "node:util";

import { Duration, Option, Schema } from "effect";

export const TASK_OPTION_NAMES = [
  "timeout",
  "cleanup",
  "worker",
] as const satisfies readonly (keyof Parameters<typeof resolveTaskOptions>[0])[];

export const TaskWorker = Schema.Literals(["isolated", "parent"]);

export const resolveTaskOptions = (options: {
  readonly timeout?: Duration.Input | undefined;
  readonly cleanup?: Duration.Input | undefined;
  readonly worker?: typeof TaskWorker.Type | undefined;
}) =>
  Object.freeze({
    timeout: options.timeout ?? null,
    cleanup: options.cleanup ?? null,
    worker: options.worker,
    unknownOptionNames: Object.freeze(
      Object.keys(options).filter(
        (optionName) => !TASK_OPTION_NAMES.some((knownName) => knownName === optionName),
      ),
    ),
  });

export const TaskDurationOption = Schema.TaggedUnion({
  Valid: { duration: Schema.NullOr(Schema.Duration) },
  Invalid: { text: Schema.String },
});

export const TaskOptionsRead = Schema.Struct({
  timeout: TaskDurationOption,
  cleanup: TaskDurationOption,
  worker: Schema.Union([Schema.NullOr(TaskWorker), Schema.Struct({ invalidText: Schema.String })]),
  unknownOptionNames: Schema.Array(Schema.String),
});

const isTaskWorker = Schema.is(TaskWorker);

const readWorkerOption = (worker: ReturnType<typeof resolveTaskOptions>["worker"]) => {
  if (worker === undefined) {
    return null;
  }
  return isTaskWorker(worker) ? worker : { invalidText: inspect(worker) };
};

const readDurationOption = (
  input: Duration.Input | null,
  isAllowed: (duration: Duration.Duration) => boolean,
) =>
  input === null
    ? TaskDurationOption.cases.Valid.make({ duration: null })
    : Option.match(Option.filter(Duration.fromInput(input), isAllowed), {
        onNone: () => TaskDurationOption.cases.Invalid.make({ text: inspect(input) }),
        onSome: (duration) => TaskDurationOption.cases.Valid.make({ duration }),
      });

export const readTaskOptions = (
  options: ReturnType<typeof resolveTaskOptions>,
): typeof TaskOptionsRead.Type => ({
  timeout: readDurationOption(options.timeout, Duration.isPositive),
  cleanup: readDurationOption(
    options.cleanup,
    (duration) => Duration.isZero(duration) || Duration.isPositive(duration),
  ),
  worker: readWorkerOption(options.worker),
  unknownOptionNames: options.unknownOptionNames,
});
