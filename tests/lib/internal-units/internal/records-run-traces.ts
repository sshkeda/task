import { expect } from "bun:test";

import { Effect, FileSystem } from "effect";
import { OtlpExporter, OtlpSerialization } from "effect/observability";

import { makeTraceFile } from "../../../../src/lib/main-thread/shared/write-trace-file.ts";
import { WorkerTraceRecord } from "../../../../src/shared/rpc.ts";
import { countOccurrences } from "../../../shared/count-occurrences.ts";
import { makeTemporaryDirectory } from "../../../shared/make-temporary-directories.ts";
import { makeTest } from "../../../shared/make-tests.ts";

const TRACE_ID_LENGTH = 32;

const WORKER_ENDED_AT = 3n;

const startedWorkerSpanOf = (spanId: string) => ({
  traceId: "0".repeat(TRACE_ID_LENGTH),
  spanId,
  parentSpanId: null,
  name: `span ${spanId}`,
  kind: "internal" as const,
  startTimeUnixNano: "1",
  attributes: [["sshkeda_task.span.role", "body"] as const],
});

const startedWorkerSpan = (spanId: string) =>
  WorkerTraceRecord.cases.TaskSpanStarted.make({ span: startedWorkerSpanOf(spanId) });

const endedWorkerSpan = (spanId: string) => WorkerTraceRecord.cases.TaskSpanEnded.make({ spanId });

const exportedWorkerSpanJson = (spanId: string) =>
  `{"traceId":"${"0".repeat(TRACE_ID_LENGTH)}","spanId":"${spanId}","name":"span ${spanId}","kind":1,"startTimeUnixNano":"1","endTimeUnixNano":"2","attributes":[],"droppedAttributesCount":0,"events":[],"droppedEventsCount":0,"status":{"code":0},"links":[],"droppedLinksCount":0}`;

export const workerSpansLeftOpen = makeTest(
  "the trace file makes up a worker's Task span only when nothing ended or exported it by the time the file closes, in whatever order its worker's reports and exit arrive",
  Effect.scoped(
    Effect.gen(function* () {
      const directory = yield* makeTemporaryDirectory();
      const traceFilePath = `${directory}/run/trace.jsonl`;
      const [exported, endedAfterExit, startedAfterExit, leftOpen] = [
        "000000000000000a",
        "000000000000000b",
        "000000000000000c",
        "000000000000000d",
      ];
      yield* Effect.scoped(
        Effect.gen(function* () {
          const traceFile = yield* makeTraceFile({ traceFilePath, createdBelow: directory });
          traceFile.recordWorkerTrace(0, startedWorkerSpan(exported));
          traceFile.recordWorkerTrace(
            0,
            WorkerTraceRecord.cases.SpanExported.make({
              spanJson: exportedWorkerSpanJson(exported),
              spanId: exported,
              isTaskSpan: true,
            }),
          );
          traceFile.recordWorkerTrace(0, startedWorkerSpan(endedAfterExit));
          traceFile.recordWorkerTrace(0, startedWorkerSpan(leftOpen));
          traceFile.recordWorkerEnded(0, WORKER_ENDED_AT, {
            errorType: "WorkerExited",
            message: "worker 0 exited with code 7 before this span ended",
          });
          traceFile.recordWorkerTrace(0, endedWorkerSpan(endedAfterExit));
          traceFile.recordWorkerTrace(0, endedWorkerSpan(exported));
          traceFile.recordWorkerTrace(0, startedWorkerSpan(startedAfterExit));
          traceFile.recordWorkerTrace(0, endedWorkerSpan(startedAfterExit));
        }).pipe(Effect.provide([OtlpExporter.layerFlusher, OtlpSerialization.layerJson])),
      );
      const text = yield* (yield* FileSystem.FileSystem).readFileString(traceFilePath);
      expect(
        [exported, endedAfterExit, startedAfterExit, leftOpen].map((spanId) =>
          countOccurrences(text, `"spanId":"${spanId}"`),
        ),
      ).toEqual([1, 0, 0, 1]);
      expect(countOccurrences(text, '"key":"error.type"')).toBe(1);
    }),
  ),
);
