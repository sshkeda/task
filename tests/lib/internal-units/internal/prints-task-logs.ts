import { expect } from "bun:test";

import { Task } from "@sshkeda/task";
import { Effect, Option } from "effect";

import { joinOutput, OutputToJoin } from "../../../../src/shared/label-output.ts";
import {
  reserveTaskOutputBytes,
  liftTaskOutputBudget,
  makeTaskOutputBudget,
  takeTaskOutputBytes,
  tryToTakeTaskOutputBytes,
  waitForTaskOutputBudgetChange,
} from "../../../../src/shared/task-output-budget.ts";
import { makeTest } from "../../../shared/make-tests.ts";

const FULL_BUDGET_BYTES = 16_777_216;

export const liftBetweenReadAndWait = Task.make({
  name: "a command held by a full output budget goes on when the budget is lifted after it read the budget and before it started to wait",
  timeout: "10 seconds",
  cleanup: "5 seconds",
  run: Effect.gen(function* () {
    const budget = makeTaskOutputBudget();
    expect(tryToTakeTaskOutputBytes(budget, FULL_BUDGET_BYTES)).toEqual({
      taken: FULL_BUDGET_BYTES,
    });
    const attempt = tryToTakeTaskOutputBytes(budget, 1);
    expect(attempt).toEqual({ waitWhile: FULL_BUDGET_BYTES });
    liftTaskOutputBudget(budget);
    expect(yield* waitForTaskOutputBudgetChange(budget, FULL_BUDGET_BYTES)).toBe("not-equal");
    expect(yield* takeTaskOutputBytes(budget, 1)).toBe(0);
    const waitingBudget = makeTaskOutputBudget();
    tryToTakeTaskOutputBytes(waitingBudget, FULL_BUDGET_BYTES);
    const [woken] = yield* Effect.all(
      [
        waitForTaskOutputBudgetChange(waitingBudget, FULL_BUDGET_BYTES),
        Effect.yieldNow.pipe(
          Effect.andThen(
            Effect.sync(() => {
              liftTaskOutputBudget(waitingBudget);
            }),
          ),
        ),
      ],
      { concurrency: "unbounded" },
    );
    expect(woken).toBe("ok");
  }),
});

const ALTERNATING_PIECE_COUNT = 70_000;

const PROBE_TASK_NAME_LENGTH = 245;

export const alternatingPartialLinesAreReserved = makeTest(
  "command output that alternates partial lines between standard output and standard error never prints more bytes than it reserved from the output budget, even under a long task name",
  Effect.sync(() => {
    const taskName = "n".repeat(PROBE_TASK_NAME_LENGTH);
    const sources = [`[${taskName}] 0`, `[${taskName}] 1`];
    const totals = {
      openSource: Option.none<string>().pipe(Option.getOrNull),
      joinedBytes: 0,
      reservedBytes: 0,
    };
    for (const index of Array.from({ length: ALTERNATING_PIECE_COUNT }).keys()) {
      const piece = { text: "x", continuesLine: index >= sources.length, endsLine: false };
      const [openSource, texts] = joinOutput(
        totals.openSource,
        OutputToJoin.cases.Piece.make({
          source: sources[index % sources.length] ?? "",
          taskName,
          piece,
        }),
      );
      totals.openSource = openSource;
      totals.joinedBytes += Buffer.byteLength(texts.join(""));
      totals.reservedBytes += reserveTaskOutputBytes(taskName, [piece]);
    }
    const closingLineBreakBytes = totals.openSource === null ? 0 : 1;
    expect(totals.joinedBytes + closingLineBreakBytes).toBeLessThanOrEqual(totals.reservedBytes);
  }),
);
