import { Task } from "@sshkeda/task";
import { Effect, FileSystem, Option, Schema } from "effect";

const TRACE_FILE_NAME = "trace.jsonl";

const TASK_ATTRIBUTE = "sshkeda_task.task";

const ROLE_ATTRIBUTE = "sshkeda_task.span.role";

const PEAK_MEMORY_ATTRIBUTE = "sshkeda_task.process.memory.peak.bytes";

const RUN_PEAK_MEMORY_ATTRIBUTE = "sshkeda_task.memory.peak_bytes";

const SLOW_TEST_MILLISECONDS = 5000;

const SLOWEST_SHOWN = 20;

const NANOSECONDS_PER_MICROSECOND = 1000n;

const MICROSECONDS_PER_MILLISECOND = 1000;

const MILLISECONDS_PER_SECOND = 1000;

const BYTES_PER_MEBIBYTE = 1_048_576;

const TextValue = Schema.Struct({ stringValue: Schema.String });

const NumberValue = Schema.Union([
  Schema.Struct({ intValue: Schema.Union([Schema.Finite, Schema.FiniteFromString]) }),
  Schema.Struct({ doubleValue: Schema.Finite }),
]);

const decodeTextValue = Schema.decodeUnknownOption(TextValue);

const decodeNumberValue = Schema.decodeUnknownOption(NumberValue);

const Span = Schema.Struct({
  spanId: Schema.String,
  parentSpanId: Schema.optionalKey(Schema.String),
  name: Schema.String,
  startTimeUnixNano: Schema.BigIntFromString,
  endTimeUnixNano: Schema.BigIntFromString,
  attributes: Schema.Array(Schema.Struct({ key: Schema.String, value: Schema.Unknown })),
  events: Schema.optionalKey(Schema.Array(Schema.Struct({ name: Schema.String }))),
});

const TraceLine = Schema.fromJsonString(
  Schema.Struct({
    resourceSpans: Schema.optionalKey(
      Schema.Array(
        Schema.Struct({ scopeSpans: Schema.Array(Schema.Struct({ spans: Schema.Array(Span) })) }),
      ),
    ),
  }),
);

const findValue = (span: typeof Span.Type, key: string) =>
  span.attributes.find((attribute) => attribute.key === key)?.value;

const readText = (span: typeof Span.Type, key: string) =>
  decodeTextValue(findValue(span, key)).pipe(
    Option.map((value) => value.stringValue),
    Option.getOrUndefined,
  );

const readNumber = (span: typeof Span.Type, key: string) =>
  decodeNumberValue(findValue(span, key)).pipe(
    Option.map((value) => ("intValue" in value ? value.intValue : value.doubleValue)),
    Option.getOrUndefined,
  );

const millisecondsOf = (span: typeof Span.Type) =>
  Number((span.endTimeUnixNano - span.startTimeUnixNano) / NANOSECONDS_PER_MICROSECOND) /
  MICROSECONDS_PER_MILLISECOND;

const formatSeconds = (milliseconds: number, digits = 1) =>
  `${(milliseconds / MILLISECONDS_PER_SECOND).toFixed(digits)}s`;

const MEDIAN_DIGITS = 2;

const MEDIAN_RANK = 0.5;

const readSpans = (runDirectory: string) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const text = yield* fileSystem.readFileString(`${runDirectory}/${TRACE_FILE_NAME}`);
    const lines = yield* Effect.forEach(
      text.split("\n").filter((line) => line.length > 0),
      (line) => Schema.decodeEffect(TraceLine)(line),
    );
    return lines.flatMap((line) =>
      (line.resourceSpans ?? []).flatMap((resource) =>
        resource.scopeSpans.flatMap((scope) => scope.spans),
      ),
    );
  });

const measureSpans = (spans: readonly (typeof Span.Type)[]) => {
  const withRole = (role: string) =>
    spans.filter((span) => readText(span, ROLE_ATTRIBUTE) === role);
  const run = withRole("run")[0];
  const taskNamesThatStartOthers = new Set(
    withRole("task")
      .filter((span) => (span.events ?? []).some((event) => event.name === "requested task"))
      .map((span) => readText(span, TASK_ATTRIBUTE)),
  );
  const tests = withRole("body")
    .filter((span) => !taskNamesThatStartOthers.has(readText(span, TASK_ATTRIBUTE)))
    .map((span) => ({
      name: readText(span, TASK_ATTRIBUTE) ?? span.name,
      milliseconds: millisecondsOf(span),
    }))
    .toSorted((left, right) => right.milliseconds - left.milliseconds);
  const spansById = new Map(spans.map((span) => [span.spanId, span]));
  const findTaskName = (span: typeof Span.Type | undefined): string | undefined => {
    if (span === undefined) {
      return undefined;
    }
    return (
      readText(span, TASK_ATTRIBUTE) ??
      findTaskName(span.parentSpanId === undefined ? undefined : spansById.get(span.parentSpanId))
    );
  };
  const processes = withRole("process").flatMap((span) => {
    const peakBytes = readNumber(span, PEAK_MEMORY_ATTRIBUTE);
    return peakBytes === undefined ? [] : [{ span, peakBytes }];
  });
  const peakProcess = processes.toSorted((left, right) => right.peakBytes - left.peakBytes)[0];
  return {
    wallMilliseconds: run === undefined ? undefined : millisecondsOf(run),
    workersStarted: run === undefined ? undefined : readNumber(run, "sshkeda_task.workers.started"),
    workersLimit: run === undefined ? undefined : readNumber(run, "sshkeda_task.workers.limit"),
    tests,
    testMilliseconds: tests.reduce((total, test) => total + test.milliseconds, 0),
    slowTestCount: tests.filter((test) => test.milliseconds > SLOW_TEST_MILLISECONDS).length,
    runPeakBytes: run === undefined ? undefined : readNumber(run, RUN_PEAK_MEMORY_ATTRIBUTE),
    peakProcess:
      peakProcess === undefined
        ? undefined
        : {
            command: peakProcess.span.name,
            mebibytes: peakProcess.peakBytes / BYTES_PER_MEBIBYTE,
            taskName: findTaskName(peakProcess.span),
          },
  };
};

const findMedianMilliseconds = (tests: readonly { readonly milliseconds: number }[]) => {
  const middle = tests.length * MEDIAN_RANK;
  const upper = tests[Math.floor(middle)];
  const lower = tests[Math.ceil(middle) - 1];
  const isEmpty = upper === undefined || lower === undefined;
  return isEmpty ? undefined : (upper.milliseconds + lower.milliseconds) * MEDIAN_RANK;
};

const describeMeasures = (measures: ReturnType<typeof measureSpans>) => {
  const median = findMedianMilliseconds(measures.tests);
  return [
    measures.wallMilliseconds === undefined
      ? "wall: the trace has no run span, so the run did not finish writing it"
      : `wall: ${formatSeconds(measures.wallMilliseconds)}, ${measures.workersStarted} workers started, configured limit ${measures.workersLimit}`,
    `tests: ${measures.tests.length} task bodies that start no other task, ${formatSeconds(measures.testMilliseconds)} in all, median ${median === undefined ? "none" : formatSeconds(median, MEDIAN_DIGITS)}`,
    `over ${formatSeconds(SLOW_TEST_MILLISECONDS)}: ${measures.slowTestCount} tests`,
    `slowest ${SLOWEST_SHOWN}:`,
    ...measures.tests
      .slice(0, SLOWEST_SHOWN)
      .map((test) => `  ${formatSeconds(test.milliseconds)} [${test.name}]`),
    measures.runPeakBytes === undefined
      ? "peak memory of Task: not recorded, since this run predates sshkeda_task.memory.peak_bytes"
      : `peak memory of Task: ${(measures.runPeakBytes / BYTES_PER_MEBIBYTE).toFixed(0)} MiB for its main thread and workers, which share one process`,
    measures.peakProcess === undefined
      ? "peak memory of a command: the trace records none"
      : `peak memory of a command: ${measures.peakProcess.mebibytes.toFixed(0)} MiB in one ${measures.peakProcess.command} command of [${measures.peakProcess.taskName ?? "no task"}], which on Linux can include its peak before exec`,
  ];
};

export const measureRun = Task.make({
  name: "measure-run",
  flags: Schema.Struct({
    run: Schema.String.annotate({ description: "the run directory that holds trace.jsonl" }),
  }),
  run: ({ run }) =>
    Effect.gen(function* () {
      const measures = measureSpans(yield* readSpans(run));
      yield* Effect.log(describeMeasures(measures).join("\n"));
    }),
});
