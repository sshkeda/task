import { nameTask } from "./label-lines.ts";
import { relativeToStartDirectory } from "./start-directory-path.ts";

export const describeTaskMadeInTwoFiles = (
  taskName: string,
  definitionFiles: readonly [string, string],
) =>
  `Task found the task ${nameTask(taskName)} made in ${definitionFiles
    .map((definitionFile) => relativeToStartDirectory(definitionFile))
    .toSorted()
    .join(" and in ")}; give each task name one file`;
