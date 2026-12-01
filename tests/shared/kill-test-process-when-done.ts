import { Task } from "@sshkeda/task";
import { Effect } from "effect";

import { failTestCleanup } from "./fail-test-cleanup.ts";
import { isProcessAlive } from "./is-process-alive.ts";

export const killTestProcessWhenDone = (processId: number) =>
  Effect.addFinalizer(() =>
    isProcessAlive(processId).pipe(
      Effect.flatMap((alive) =>
        alive ? Task.exec("kill", ["-KILL", String(processId)]) : Effect.void,
      ),
      failTestCleanup(`kill test process ${processId}`),
    ),
  );
