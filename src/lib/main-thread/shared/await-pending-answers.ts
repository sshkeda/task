import { Deferred, Effect, Ref } from "effect";

export const awaitPendingAnswer = <Success, Failure, Message>(options: {
  readonly nextAnswerId: Ref.Ref<number>;
  readonly pendingAnswers: Map<number, Deferred.Deferred<Success, Failure>>;
  readonly send: (message: Message) => void;
  readonly makeMessage: (answerId: number) => Message;
  readonly makeCancelledMessage: ((answerId: number) => Message) | null;
}) =>
  Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      const answerId = yield* Ref.getAndUpdate(options.nextAnswerId, (id) => id + 1);
      const answer = yield* Deferred.make<Success, Failure>();
      options.pendingAnswers.set(answerId, answer);
      options.send(options.makeMessage(answerId));
      return yield* restore(Deferred.await(answer)).pipe(
        Effect.onInterrupt(() =>
          Effect.sync(() => {
            if (options.makeCancelledMessage !== null) {
              options.send(options.makeCancelledMessage(answerId));
            }
          }),
        ),
        Effect.ensuring(
          Effect.sync(() => {
            options.pendingAnswers.delete(answerId);
          }),
        ),
      );
    }),
  );
