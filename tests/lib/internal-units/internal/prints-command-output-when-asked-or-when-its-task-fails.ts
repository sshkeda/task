import { expect } from "bun:test";

import { Task } from "@sshkeda/task";
import { Deferred, Effect, Exit, PlatformError, Stream } from "effect";

import {
  makeHeldCommandOutput,
  RUN_COST_BYTES,
} from "../../../../src/lib/main-thread/shared/hold-command-output.ts";
import { TaskLines } from "../../../../src/shared/mark-task-worker-thread-contexts.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import {
  numberedLines,
  numberTexts,
  readFirstTaskFile,
  runMainTask,
  withLocationsNamed,
} from "../../../shared/run-main-task-with-command-output.ts";
import { linesBetweenTheRunLines } from "../../../shared/split-run-lines.ts";

const HELD_COMMAND_OUTPUT_BYTES = 1_048_576;

const FAILED_COMMAND_EXIT_CODE = 3;

const LINES_PAST_THE_HELD_BYTES = 1100;

const DIGITS_PER_LINE = 1000;

const RUNS_OF_A_CUT_STANDARD_OUTPUT = 4;

const RECAPPED_OUTPUT_LINES = 3;

const MOST_CODE_UNITS_OF_A_RECAPPED_LINE = 200;

const RECAP_NOTE_OF_A_WHOLE_NUMBER_LINE = ` (${String(DIGITS_PER_LINE)} more characters are not shown)`;

const RECAPPED_DIGITS =
  MOST_CODE_UNITS_OF_A_RECAPPED_LINE - RECAP_NOTE_OF_A_WHOLE_NUMBER_LINE.length;

const RECAPPED_NUMBER_LINE = `recap: [main] ${"0".repeat(RECAPPED_DIGITS)} (${String(DIGITS_PER_LINE - RECAPPED_DIGITS)} more characters are not shown)`;

export const cutCommand = makeTest(
  "a command that writes more than task holds and then fails prints only the last of it, after a line that names its task's file, which keeps all of it",
  Effect.scoped(
    Effect.gen(function* () {
      const ran = yield* runMainTask(
        `  yield* Task.exec("bash", ["-c", "seq -f %0${String(DIGITS_PER_LINE)}g 1 ${String(LINES_PAST_THE_HELD_BYTES)}; exit ${String(FAILED_COMMAND_EXIT_CODE)}"]);`,
      );
      expect(ran.exitCode, ran.standardError).toBe(FAILED_COMMAND_EXIT_CODE);
      const printed = withLocationsNamed(linesBetweenTheRunLines(ran.standardError));
      const kept = numberedLines(printed);
      const firstKept = kept[0] ?? 0;
      const linesBeforeTheKeptOutput = [
        "warning: [main] only the last 1 MiB of its commands' output prints, and the rest is in <run folder>/1.output",
      ];
      expect(printed.slice(0, linesBeforeTheKeptOutput.length)).toEqual(linesBeforeTheKeptOutput);
      expect(printed.slice(linesBeforeTheKeptOutput.length + kept.length)).toEqual([
        `error: [main] main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        "error: [main] its output is in <run folder>/1.output",
        "ended: [main], <seconds>, failed",
        `recap: [main] 1.output | main.ts:<location>: CommandFailed: bash exited with code ${String(FAILED_COMMAND_EXIT_CODE)}`,
        RECAPPED_NUMBER_LINE,
        `recap: [main] (${String(LINES_PAST_THE_HELD_BYTES - RECAPPED_OUTPUT_LINES)} lines are not shown)`,
        RECAPPED_NUMBER_LINE,
        RECAPPED_NUMBER_LINE,
        "failed: [main] (1 of 1 task), <seconds>",
      ]);
      expect(firstKept).toBeGreaterThan(1);
      expect(kept).toEqual(
        Array.from(
          { length: LINES_PAST_THE_HELD_BYTES - firstKept + 1 },
          (_unused, index) => firstKept + index,
        ),
      );
      const keptBytes = numberTexts(printed).reduce((bytes, text) => bytes + text.length + 1, 0);
      expect(keptBytes).toBeLessThanOrEqual(HELD_COMMAND_OUTPUT_BYTES);
      expect(keptBytes).toBeGreaterThan(
        HELD_COMMAND_OUTPUT_BYTES -
          DIGITS_PER_LINE -
          1 -
          RUNS_OF_A_CUT_STANDARD_OUTPUT * RUN_COST_BYTES,
      );
      expect(numberedLines(yield* readFirstTaskFile(ran.standardError))).toEqual(
        Array.from({ length: LINES_PAST_THE_HELD_BYTES }, (_unused, index) => index + 1),
      );
    }),
  ),
);

const MANY_WRITES = 20_000;

const SMALL_BLOCK_BYTES = 64;

const SMALL_HELD_BYTES = 1024;

const STREAMS = 2;

const textEncoder = new TextEncoder();

export const heldOutputBound = makeTest(
  "what task holds of a command's output stays within its bound however many lines or stream switches the command writes",
  Effect.sync(() => {
    const sizes = { boundBytes: SMALL_HELD_BYTES, blockBytes: SMALL_BLOCK_BYTES };
    const blocksAtMost = SMALL_HELD_BYTES / SMALL_BLOCK_BYTES + 1;
    const oneLinePerWrite = makeHeldCommandOutput(sizes);
    const line = textEncoder.encode("x\n");
    for (const written of Array.from({ length: MANY_WRITES }, () => line)) {
      oneLinePerWrite.hold(0, written);
    }
    const oneLine = oneLinePerWrite.measure();
    expect({ heldBytes: oneLine.heldBytes, runs: oneLine.runs }).toEqual({
      heldBytes: SMALL_HELD_BYTES - RUN_COST_BYTES,
      runs: 1,
    });
    expect(oneLine.blocks).toBeLessThanOrEqual(blocksAtMost);
    const switchingStreams = makeHeldCommandOutput(sizes);
    const byte = textEncoder.encode("y");
    for (const write of Array.from({ length: MANY_WRITES }).keys()) {
      switchingStreams.hold(write % STREAMS, byte);
    }
    const switched = switchingStreams.measure();
    expect(switched.heldBytes + switched.runs * RUN_COST_BYTES).toBeLessThanOrEqual(
      SMALL_HELD_BYTES,
    );
    expect(switched.blocks).toBeLessThanOrEqual(blocksAtMost);
  }),
);

const SMALL_BOUND_BYTES = 60;

const HELD_LINES = 20;

export const heldOutputReplay = makeTest(
  "what task holds of a command's output replays each stream from its first whole line once its start was dropped",
  Effect.sync(() => {
    const held = makeHeldCommandOutput({ boundBytes: SMALL_BOUND_BYTES });
    for (const number of Array.from({ length: HELD_LINES }, (_unused, index) => index + 1)) {
      held.hold(0, textEncoder.encode(`line ${String(number)}\n`));
    }
    held.hold(1, textEncoder.encode("prompt> "));
    expect(held.isCut()).toBe(true);
    expect(
      [...held.replay()].map(({ streamId, pieces }) => ({
        streamId,
        texts: pieces.map((piece) => piece.text),
      })),
    ).toEqual([
      { streamId: 0, texts: ["line 19", "line 20"] },
      { streamId: 1, texts: ["prompt> "] },
      { streamId: 1, texts: [""] },
    ]);
  }),
);

const BYTE_ORDER_MARK = "\uFEFF";

const piecesOfReplay = (held: ReturnType<typeof makeHeldCommandOutput>) =>
  [...held.replay()].map(({ streamId, pieces }) => ({
    streamId,
    texts: pieces.map((piece) => piece.text),
  }));

export const heldOutputByteOrderMark = makeTest(
  "what task holds of a command's output drops a byte order mark only at the start of a stream, as its task's file does, and keeps one after a cut",
  Effect.sync(() => {
    const fromTheStart = makeHeldCommandOutput();
    fromTheStart.hold(0, textEncoder.encode(`${BYTE_ORDER_MARK}start\n`));
    expect(piecesOfReplay(fromTheStart)).toEqual([{ streamId: 0, texts: ["start"] }]);
    const afterACut = makeHeldCommandOutput({ boundBytes: SMALL_BOUND_BYTES });
    afterACut.hold(
      0,
      textEncoder.encode(`${"x".repeat(SMALL_BOUND_BYTES)}\n${BYTE_ORDER_MARK}keep\n`),
    );
    expect(afterACut.isCut()).toBe(true);
    expect(piecesOfReplay(afterACut)).toEqual([{ streamId: 0, texts: [`${BYTE_ORDER_MARK}keep`] }]);
  }),
);

export const heldOutputRelease = makeTest(
  "what task holds of its commands' output lets go of a stream it releases and keeps the rest in order",
  Effect.sync(() => {
    const held = makeHeldCommandOutput();
    const [first, released, last] = [0, 1, STREAMS];
    held.hold(first, textEncoder.encode("kept one\n"));
    held.hold(released, textEncoder.encode("released\n"));
    held.hold(last, textEncoder.encode("kept two\n"));
    held.release(new Set([released]));
    expect(piecesOfReplay(held)).toEqual([
      { streamId: first, texts: ["kept one"] },
      { streamId: last, texts: ["kept two"] },
    ]);
    held.release(new Set([first, last]));
    expect(held.isEmpty()).toBe(true);
    expect(held.measure()).toEqual({ heldBytes: 0, runs: 0, blocks: 0, trackedStreams: 0 });
  }),
);

const EVICTING_BOUND_BYTES = 60;

const EVICTED_STREAM_BYTES = 100;

export const heldOutputReleaseOfEvictedStreams = makeTest(
  "what task holds of its commands' output is no longer cut once every stream it cut is released",
  Effect.sync(() => {
    const held = makeHeldCommandOutput({ boundBytes: EVICTING_BOUND_BYTES });
    held.hold(0, new Uint8Array(EVICTED_STREAM_BYTES));
    held.hold(1, new Uint8Array(EVICTED_STREAM_BYTES));
    held.release(new Set([0]));
    held.release(new Set([1]));
    expect({ isEmpty: held.isEmpty(), isCut: held.isCut() }).toEqual({
      isEmpty: true,
      isCut: false,
    });
  }),
);

const FAILED_COMMANDS = 10_000;

const STREAMS_STILL_HELD_AT_MOST = 4;

export const heldOutputOfManyFailedCommands = makeTest(
  "what task holds of many failed commands' output keeps state only for the streams it still holds, and stays cut",
  Effect.sync(() => {
    const held = makeHeldCommandOutput({ boundBytes: EVICTING_BOUND_BYTES });
    for (const streamId of Array.from({ length: FAILED_COMMANDS }).keys()) {
      held.hold(streamId, new Uint8Array(EVICTED_STREAM_BYTES));
      held.endStream(streamId);
      held.keepFailed(new Set([streamId]));
    }
    expect(held.measure().trackedStreams).toBeLessThanOrEqual(STREAMS_STILL_HELD_AT_MOST);
    expect(held.isCut()).toBe(true);
  }),
);

const COMMANDS_PER_ENDING = 3;

const passWhateverTheCommandDid = <Requirements>(
  command: Effect.Effect<unknown, Effect.Error<ReturnType<typeof Task.exec>>, Requirements>,
) =>
  command.pipe(
    Effect.asVoid,
    Effect.catchTags({
      CommandFailed: () => Effect.void,
      CommandNotStarted: () => Effect.void,
      CommandStandardInputFailed: () => Effect.void,
      PlatformError: () => Effect.void,
    }),
  );

const settleEachCommand = <Failure, Requirements>(
  runCommand: (firstOutput: Deferred.Deferred<void>) => Effect.Effect<void, Failure, Requirements>,
) =>
  Effect.gen(function* () {
    const taskLines = yield* TaskLines;
    const outcomes: string[] = [];
    for (const commandIndex of Array.from({ length: COMMANDS_PER_ENDING }).keys()) {
      const firstOutput = yield* Deferred.make<void>();
      yield* runCommand(firstOutput).pipe(
        Effect.provideService(TaskLines, {
          ...taskLines,
          printStreamOutput: (streamId, pieces, printedTo) =>
            taskLines
              .printStreamOutput(streamId, pieces, printedTo)
              .pipe(Effect.andThen(Deferred.done(firstOutput, Exit.void))),
          settleHeldOutput: (streamIds, outcome) =>
            Effect.sync(() => {
              outcomes[commandIndex] = `${streamIds.length} streams ${outcome}`;
            }),
        }),
      );
    }
    return outcomes;
  });

export const interruptedCommandsSettle = makeTest(
  "a quiet command interrupted after it wrote settles its held output once as not passed",
  Effect.gen(function* () {
    const outcomes = yield* settleEachCommand((firstOutput) =>
      Effect.raceFirst(
        passWhateverTheCommandDid(Task.exec("sh", ["-c", "echo started; exec sleep 30"])),
        Deferred.await(firstOutput),
      ),
    );
    expect(outcomes).toEqual(Array.from({ length: COMMANDS_PER_ENDING }, () => "2 streams failed"));
  }),
);

export const failedStandardInputSettles = makeTest(
  "a quiet command whose standard input fails after it wrote settles its held output once as not passed",
  Effect.gen(function* () {
    const outcomes = yield* settleEachCommand((firstOutput) =>
      passWhateverTheCommandDid(
        Task.exec("sh", ["-c", "echo started; cat > /dev/null; sleep 30"], {
          stdin: Stream.fromEffect(Deferred.await(firstOutput)).pipe(
            Stream.flatMap(() =>
              Stream.fail(
                PlatformError.systemError({
                  _tag: "NotFound",
                  module: "FileSystem",
                  method: "stream",
                  description: "input file missing",
                }),
              ),
            ),
          ),
        }),
      ),
    );
    expect(outcomes).toEqual(Array.from({ length: COMMANDS_PER_ENDING }, () => "2 streams failed"));
  }),
);

export const passedCommandSettles = makeTest(
  "a quiet command that passes settles its held output once as passed",
  Effect.gen(function* () {
    const outcomes = yield* settleEachCommand(() => Effect.asVoid(Task.exec("echo", ["done"])));
    expect(outcomes).toEqual(Array.from({ length: COMMANDS_PER_ENDING }, () => "2 streams passed"));
  }),
);

const CUT_CHARACTER_LEAD_BYTE = 0xe2;

export const heldOutputStreamEnds = makeTest(
  "what task holds of a command's output ends each stream where it ended, before what other streams wrote later",
  Effect.sync(() => {
    const held = makeHeldCommandOutput();
    held.hold(0, Uint8Array.of(CUT_CHARACTER_LEAD_BYTE));
    held.endStream(0);
    held.hold(1, textEncoder.encode("later\n"));
    held.endStream(1);
    expect(piecesOfReplay(held)).toEqual([
      { streamId: 0, texts: ["\uFFFD", ""] },
      { streamId: 1, texts: ["later"] },
    ]);
  }),
);
