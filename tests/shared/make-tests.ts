import { Task } from "@sshkeda/task";
import type { Serving } from "@sshkeda/task";
import type { Duration, Effect } from "effect";

export const makeTest = (
  name: string,
  body: Effect.Effect<
    void,
    { readonly _tag: string },
    Exclude<Task.Task extends Task.Task<unknown, infer Services> ? Services : never, Serving>
  >,
  timeout: Duration.Input = "1 minute",
) => Task.make({ name, run: body, timeout, cleanup: "5 seconds" });
