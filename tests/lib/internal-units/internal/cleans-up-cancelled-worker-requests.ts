import { expect } from "bun:test";

import { Effect, Exit, Fiber, Ref } from "effect";
import type { Deferred } from "effect";

import { awaitPendingAnswer } from "../../../../src/lib/main-thread/shared/await-pending-answers.ts";
import { exitAsValue } from "../../../shared/failure-as-value.ts";
import { makeTest } from "../../../shared/make-tests.ts";

export const workerRequestCancelledAsItIsSentLeavesNothingPending = makeTest(
  "a worker request cancelled just as it is sent leaves no pending answer and sends its cancel",
  Effect.gen(function* () {
    const sent: string[] = [];
    const pendingAnswers = new Map<number, Deferred.Deferred<void>>();
    const nextAnswerId = yield* Ref.make(0);
    const request = yield* Effect.forkChild(
      Effect.withFiber((fiber) =>
        awaitPendingAnswer({
          nextAnswerId,
          pendingAnswers,
          send: (message: string) => {
            sent.push(message);
            if (message === "request 0") {
              fiber.interruptUnsafe();
            }
          },
          makeMessage: (answerId) => `request ${answerId}`,
          makeCancelledMessage: (answerId) => `cancel ${answerId}`,
        }),
      ),
    );
    expect(Exit.hasInterrupts(yield* exitAsValue(Fiber.join(request)))).toBe(true);
    expect(pendingAnswers.size).toBe(0);
    expect(sent).toEqual(["request 0", "cancel 0"]);
  }),
);
