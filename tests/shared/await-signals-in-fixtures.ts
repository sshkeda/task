export const AWAIT_SIGNALS_SOURCE = `import * as signalFileSystem from "node:fs";
const awaitSignal = (isSignalled: () => boolean, awaited: string) => Effect.callback<void>((resume) => {
  const givesUpAt = Date.now() + 15_000;
  const resumeIfSignalled = () => {
    if (isSignalled()) {
      clearInterval(interval);
      resume(Effect.void);
    } else if (Date.now() > givesUpAt) {
      clearInterval(interval);
      resume(Effect.die(new Error(\`waited 15 seconds for \${awaited}, which never came\`)));
    }
  };
  const interval = setInterval(resumeIfSignalled, 10);
  resumeIfSignalled();
  return Effect.sync(() => clearInterval(interval));
});
const signalRuns = \`\${process.env.HOME}/.sshkeda-task/runs/project\`;
const isInATaskFile = (line: string) => signalFileSystem.readdirSync(signalRuns).some((run) =>
  signalFileSystem.readdirSync(\`\${signalRuns}/\${run}\`).some((file) =>
    file.endsWith(".output") && signalFileSystem.readFileSync(\`\${signalRuns}/\${run}/\${file}\`, "utf8").split("\\n").includes(line)));
const awaitTaskFileLine = (line: string) => awaitSignal(() => isInATaskFile(line), \`the line \${JSON.stringify(line)} in a task's .output file\`);
const awaitFile = (path: string) => awaitSignal(() => signalFileSystem.existsSync(path), \`the file \${path}\`);`;

export const taskAwaitingTaskFileLineSource = (taskName: string, line: string) =>
  `const ${taskName} = Task.make({ name: "${taskName}", worker: "parent", run: awaitTaskFileLine("${line}") });`;

export const taskAwaitingFileSource = (taskName: string, path: string) =>
  `const ${taskName} = Task.make({ name: "${taskName}", worker: "parent", run: awaitFile("${path}") });`;

export const AWAIT_TASK_FILE_LINE_STARTING_SOURCE = `const awaitTaskFileLineStarting = (start: string) => awaitSignal(() => signalFileSystem.readdirSync(signalRuns).some((run) => signalFileSystem.readdirSync(\`\${signalRuns}/\${run}\`).some((file) => file.endsWith(".output") && signalFileSystem.readFileSync(\`\${signalRuns}/\${run}/\${file}\`, "utf8").split("\\n").some((line) => line.startsWith(start)))), \`a line starting \${JSON.stringify(start)} in a task's .output file\`);`;
