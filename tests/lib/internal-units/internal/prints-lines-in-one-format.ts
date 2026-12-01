import { expect } from "bun:test";

import { Duration, Effect, Stream } from "effect";

import { decodeOutputText, splitOutputPieces } from "../../../../src/shared/label-output.ts";
import { makeProject } from "../../../shared/make-projects.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { runTaskProcess } from "../../../shared/run-task-processes.ts";

export const runProcessDefectPrintsAsAnError = makeTest(
  "a defect that escapes the run process prints as Task's error line, not as Effect's log line",
  Effect.scoped(
    Effect.gen(function* () {
      const project = yield* makeProject({
        "main.ts": `import "./node_modules/@sshkeda/task/src/lib/task/internal/start-the-run.ts";`,
      });
      const ran = yield* runTaskProcess(project, "main.ts");
      expect(ran.exitCode).toBe(1);
      expect(ran.standardError).toBe(
        "error: InternalInvariantBroken: run process broke the internal invariant that the supervisor passes the run argument",
      );
    }),
  ),
);

const LETTER_A = 0x61;

const INVALID_BYTE = 0xff;

const LARGE_CHUNK_MEBIBYTES = 16;

const BYTES_PER_MEBIBYTE = 1_048_576;

const LARGE_CHUNK_BYTES = LARGE_CHUNK_MEBIBYTES * BYTES_PER_MEBIBYTE;

const SLOWDOWN_ALLOWED_FOR_ONE_INVALID_BYTE = 5;

const TIMED_DECODES_OF_EACH_CHUNK = 3;

const MILLISECONDS_ALLOWED_BESIDES = 500;

const splitTexts = (texts: readonly string[]) =>
  Stream.fromIterable(texts).pipe(splitOutputPieces, Stream.runCollect);

export const emptyTextKeepsTheLineBreakAfterIt = makeTest(
  "an empty text, like a write of only a byte order mark, leaves the next line break its own line, and a carriage return still pairs with a line feed across it",
  Effect.gen(function* () {
    expect(yield* splitTexts(["", "\nOK\n"])).toEqual([
      { text: "", continuesLine: false, endsLine: true },
      { text: "OK", continuesLine: false, endsLine: true },
    ]);
    expect(yield* splitTexts(["a\r", "", "\nb\n"])).toEqual([
      { text: "a", continuesLine: false, endsLine: true },
      { text: "b", continuesLine: false, endsLine: true },
    ]);
  }),
);

const textEncoder = new TextEncoder();

export const byteOrderMarkWriteThenLineBreak = makeTest(
  "a command's write of only a byte order mark, decoded as Task decodes command output and then split, leaves the line break written next an empty line of its own",
  Effect.gen(function* () {
    const pieces = yield* Stream.fromIterable([
      textEncoder.encode("\uFEFF"),
      textEncoder.encode("\nOK\n"),
    ]).pipe(Stream.decodeText, splitOutputPieces, Stream.runCollect);
    expect(pieces).toEqual([
      { text: "", continuesLine: false, endsLine: true },
      { text: "OK", continuesLine: false, endsLine: true },
    ]);
  }),
);

const decodeOnce = (chunk: Uint8Array) =>
  Stream.make(chunk).pipe(
    decodeOutputText,
    Stream.runCollect,
    Effect.map((texts) => texts.join("")),
    Effect.timed,
    Effect.map(([took, decoded]) => ({ milliseconds: Duration.toMillis(took), decoded })),
  );

export const oneInvalidByteKeepsDecodingLinear = makeTest(
  String.raw`a 16 MiB write whose last byte is not UTF-8 decodes about as fast as the same write with every byte valid, and prints that byte as \xFF`,
  Effect.gen(function* () {
    const valid = new Uint8Array(LARGE_CHUNK_BYTES).fill(LETTER_A);
    const invalidAtTheEnd = Uint8Array.from(valid);
    invalidAtTheEnd.set([INVALID_BYTE], LARGE_CHUNK_BYTES - 1);
    const timings = yield* Effect.forEach(Array.from({ length: TIMED_DECODES_OF_EACH_CHUNK }), () =>
      Effect.all([decodeOnce(valid), decodeOnce(invalidAtTheEnd)]),
    );
    const fastest = (index: 0 | 1) =>
      Math.min(...timings.map((timing) => timing[index].milliseconds));
    expect(timings[0]?.[1].decoded).toBe(`${"a".repeat(LARGE_CHUNK_BYTES - 1)}${String.raw`\xFF`}`);
    expect(fastest(1)).toBeLessThanOrEqual(
      SLOWDOWN_ALLOWED_FOR_ONE_INVALID_BYTE * fastest(0) + MILLISECONDS_ALLOWED_BESIDES,
    );
  }),
);
