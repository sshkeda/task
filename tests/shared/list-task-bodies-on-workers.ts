import type { Effect } from "effect";

import { readAttribute } from "./read-trace-files.ts";
import type { readTraces } from "./read-trace-files.ts";

export const listTaskBodiesOnWorkers = (
  trace: Effect.Success<ReturnType<typeof readTraces>>[number] | undefined,
) =>
  (trace?.spans ?? []).flatMap((span) => {
    const worker = readAttribute(span.attributes, "sshkeda_task.worker");
    const name = readAttribute(span.attributes, "sshkeda_task.task");
    const isTaskBodyOnAWorker =
      span.role === "body" && typeof worker === "number" && typeof name === "string";
    return isTaskBodyOnAWorker ? [`${name} on ${worker}`] : [];
  });
