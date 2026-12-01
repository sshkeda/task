import { expect } from "bun:test";

import { Effect } from "effect";

import { encodeJson } from "../shared/encode-json.ts";
import { REPOSITORY_DIRECTORY } from "../shared/find-repository-directory.ts";
import { makeProject } from "../shared/make-projects.ts";
import { makeTest } from "../shared/make-tests.ts";
import { runMainWithArguments } from "../shared/run-main-with-arguments.ts";

const ONE_SECOND_NANOSECONDS = 1_000_000_000n;

const FAST_TEST_SECONDS = 1n;

const SLOW_TEST_SECONDS = 9n;

const RUN_SECONDS = 12n;

const WORKERS_STARTED = 10;

const WORKERS_LIMIT = 8;

const TASK_PEAK_BYTES = 209_715_200;

const COMMAND_PEAK_BYTES = 52_428_800;

const textAttribute = (key: string, stringValue: string) => ({ key, value: { stringValue } });

const numberAttribute = (key: string, intValue: number) => ({ key, value: { intValue } });

const makeSpan = (
  spanId: string,
  seconds: bigint,
  attributes: readonly {
    readonly key: string;
    readonly value: Readonly<Record<string, number | string>>;
  }[],
  parentSpanId?: string,
) => ({
  spanId,
  ...(parentSpanId === undefined ? {} : { parentSpanId }),
  name: spanId,
  startTimeUnixNano: "0",
  endTimeUnixNano: String(seconds * ONE_SECOND_NANOSECONDS),
  attributes,
});

const makeBodySpan = (
  taskName: string,
  seconds: bigint,
  attributes: readonly {
    readonly key: string;
    readonly value: Readonly<Record<string, number | string>>;
  }[] = [],
) =>
  makeSpan(taskName, seconds, [
    textAttribute("sshkeda_task.span.role", "body"),
    textAttribute("sshkeda_task.task", taskName),
    ...attributes,
  ]);

const measureTrace = (spans: readonly ReturnType<typeof makeSpan>[]) =>
  Effect.gen(function* () {
    const project = yield* makeProject({
      "main.ts": `export { default } from "${yield* REPOSITORY_DIRECTORY}/scripts/measure-run.ts";\n`,
      "measured/trace.jsonl": yield* encodeJson({
        resourceSpans: [{ scopeSpans: [{ spans }] }],
      }),
    });
    const ran = yield* runMainWithArguments(project, ["--run", "measured"]);
    expect(ran.exitCode, ran.standardError).toBe(0);
    return ran.standardError.split("\n").filter((line) => line.startsWith("[measure-run] "));
  });

export const evenMedian = makeTest(
  "measure-run prints the median of an even number of tests as the mean of the middle two",
  Effect.scoped(
    Effect.gen(function* () {
      const printed = yield* measureTrace([
        makeBodySpan("fast", FAST_TEST_SECONDS),
        makeBodySpan("slow", SLOW_TEST_SECONDS),
      ]);
      expect(printed).toContain(
        "[measure-run] tests: 2 task bodies that start no other task, 10.0s in all, median 5.00s",
      );
    }),
  ),
);

export const nonFiniteAttributes = makeTest(
  "measure-run measures a trace whose spans hold infinite and not-a-number attributes, which Task writes as strings",
  Effect.scoped(
    Effect.gen(function* () {
      const printed = yield* measureTrace([
        makeSpan("run", RUN_SECONDS, [
          textAttribute("sshkeda_task.span.role", "run"),
          numberAttribute("sshkeda_task.workers.started", WORKERS_STARTED),
          numberAttribute("sshkeda_task.workers.limit", WORKERS_LIMIT),
          numberAttribute("sshkeda_task.memory.peak_bytes", TASK_PEAK_BYTES),
        ]),
        makeBodySpan("fast", FAST_TEST_SECONDS, [
          { key: "ratio", value: { doubleValue: "Infinity" } },
          { key: "score", value: { doubleValue: "NaN" } },
        ]),
        makeBodySpan("slow", SLOW_TEST_SECONDS),
        makeSpan(
          "sh",
          FAST_TEST_SECONDS,
          [
            textAttribute("sshkeda_task.span.role", "process"),
            numberAttribute("sshkeda_task.process.memory.peak.bytes", COMMAND_PEAK_BYTES),
          ],
          "slow",
        ),
      ]);
      expect(printed).toEqual([
        "[measure-run] wall: 12.0s, 10 workers started, configured limit 8",
        "[measure-run] tests: 2 task bodies that start no other task, 10.0s in all, median 5.00s",
        "[measure-run] over 5.0s: 1 tests",
        "[measure-run] slowest 20:",
        "[measure-run]   9.0s [slow]",
        "[measure-run]   1.0s [fast]",
        "[measure-run] peak memory of Task: 200 MiB for its main thread and workers, which share one process",
        "[measure-run] peak memory of a command: 50 MiB in one sh command of [slow], which on Linux can include its peak before exec",
      ]);
    }),
  ),
);
