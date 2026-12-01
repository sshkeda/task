import { Task } from "@sshkeda/task";
import { Effect, Schedule } from "effect";

import { failTestCleanup } from "./fail-test-cleanup.ts";
import { isProcessAlive } from "./is-process-alive.ts";

export const SPAWNING_SERVER = (label: string) => `import { Effect } from "effect";
import { Task } from "@sshkeda/task";
export default Task.make({ name: "main", run: Effect.sync(() => Bun.spawn(["sleep", "1000"]).pid).pipe(
  Effect.flatMap((processId) => Effect.log(\`run \${process.pid} ${label} \${processId}\`)),
  Effect.andThen(Effect.never),
) });`;

export const parseProcessIds = (line: string) =>
  Array.from(line.matchAll(/\b\d+\b/gu), ([processId]) => Number(processId));

const killIfAlive = (processId: number) =>
  isProcessAlive(processId).pipe(
    Effect.flatMap((alive) =>
      alive ? Task.exec("kill", ["-KILL", String(processId)]) : Effect.void,
    ),
    failTestCleanup(`kill test process ${processId}`),
  );

export const killWhenDone = (processIds: readonly number[]) =>
  Effect.forEach(processIds, (processId) => Effect.addFinalizer(() => killIfAlive(processId)), {
    discard: true,
  });

export const pollProcessState = (processId: number, until: (state: string) => boolean) =>
  Task.exec("ps", ["-o", "stat=", "-p", String(processId)]).pipe(
    Effect.map((state) => state.trim()),
    Effect.catchTag("CommandFailed", () => Effect.succeed("")),
    Effect.repeat({ until, schedule: Schedule.spaced("50 millis") }),
    Effect.timeout("10 seconds"),
  );

export const waitUntilEnded = (processId: number) =>
  pollProcessState(processId, (state) => state === "" || state.startsWith("Z"));
