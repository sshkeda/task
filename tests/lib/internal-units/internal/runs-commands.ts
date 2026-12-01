import { expect } from "bun:test";

import { Effect, FileSystem, PlatformError, Predicate, Schema } from "effect";

import {
  checkWorkingDirectoryBeforeSpawn,
  recheckWorkingDirectoryAfterSpawnFailure,
} from "../../../../src/lib/worker-thread/lib/provide-task-services/internal/spawn-commands-with-bun.ts";
import { read } from "../../../shared/access-files.ts";
import { encodeJson } from "../../../shared/encode-json.ts";
import { failTestCleanup } from "../../../shared/fail-test-cleanup.ts";
import { failureAsValue } from "../../../shared/failure-as-value.ts";
import { REPOSITORY_DIRECTORY } from "../../../shared/find-repository-directory.ts";
import { isProcessAlive } from "../../../shared/is-process-alive.ts";
import { makeProject } from "../../../shared/make-projects.ts";
import { makeTemporaryDirectory } from "../../../shared/make-temporary-directories.ts";
import { makeTest } from "../../../shared/make-tests.ts";
import { runTaskProcess } from "../../../shared/run-task-processes.ts";

export const workingDirectoryRemovedBetweenCheckAndSpawn = makeTest(
  "a working directory removed after the check and before the spawn is named as the cause, with Bun's spawn error inside, while a spawn failure in a directory that still exists keeps Bun's error unchanged",
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const directory = yield* makeTemporaryDirectory();
    const removed = `${directory}/removed`;
    yield* fileSystem.makeDirectory(removed);
    yield* checkWorkingDirectoryBeforeSpawn("true", directory, removed);
    yield* fileSystem.remove(removed, { recursive: true });
    const spawnFailure = yield* Effect.try({
      try: () => Bun.spawn(["/usr/bin/true"], { cwd: removed }),
      catch: (cause) =>
        PlatformError.systemError({
          _tag: "NotFound",
          module: "ChildProcess",
          method: "spawn",
          pathOrDescriptor: "true",
          description: String(cause),
          cause,
        }),
    }).pipe(failureAsValue);
    expect(spawnFailure.message).toContain("posix_spawn");
    const blamed = yield* recheckWorkingDirectoryAfterSpawnFailure(
      "true",
      directory,
      removed,
      spawnFailure,
    ).pipe(failureAsValue);
    expect(blamed.message).toBe(
      "NotFound: ChildProcess.spawn (true): the working directory removed doesn't exist",
    );
    expect(Predicate.isTagged(blamed.reason.cause, "WorkingDirectoryUnusable")).toBe(true);
    expect(
      Predicate.hasProperty(blamed.reason.cause, "cause") ? blamed.reason.cause.cause : null,
    ).toBe(spawnFailure);
    const kept = yield* recheckWorkingDirectoryAfterSpawnFailure(
      "true",
      directory,
      directory,
      spawnFailure,
    ).pipe(failureAsValue);
    expect(kept).toBe(spawnFailure);
  }),
);

const DrivenCommand = Schema.Struct({
  membersAtLeaderExit: Schema.Array(Schema.Int),
  warnings: Schema.Array(Schema.String),
  errors: Schema.Array(Schema.String),
  output: Schema.String,
});

export const groupChildEndedBeforeTheListing = makeTest(
  "when a command leaves a child in its process group that ends by itself after Task records it and a child that left the group holds the output open, Task prints only the warning that another process held the output, without saying no process was left in the group",
  Effect.scoped(
    Effect.gen(function* () {
      const repository = yield* REPOSITORY_DIRECTORY;
      const spawnSource = yield* encodeJson(
        `${repository}/src/lib/worker-thread/lib/provide-task-services/internal/spawn-commands-with-bun.ts`,
      );
      const workerStateSource = yield* encodeJson(
        `${repository}/src/lib/worker-thread/shared/provide-worker-state.ts`,
      );
      const taskLinesSource = yield* encodeJson(
        `${repository}/src/shared/mark-task-worker-thread-contexts.ts`,
      );
      const project = yield* makeProject({
        "drive.ts": `import { Duration, Effect, Stream } from "effect";
import { ChildProcess } from "effect/process";
import * as BunServices from "@effect/platform-bun/BunServices";
import { spawnWithBun } from ${spawnSource};
import { WorkerState } from ${workerStateSource};
import { TaskLines } from ${taskLinesSource};

const warnings = [];
const errors = [];
const membersAtLeaderExit = [];
const command = ChildProcess.make("perl", ["-MPOSIX", "-e", "if (fork) { select(undef, undef, undef, 0.01) until -e 'writer-pid'; exit } my $child = fork; if ($child == 0) { open my $release, '<', 'release' or die; my $line = <$release>; exit } open my $file, '>', 'group-child-pid.tmp' or die; print $file $child; close $file; rename 'group-child-pid.tmp', 'group-child-pid'; defined POSIX::setsid() or die; open $file, '>', 'writer-pid.tmp' or die; print $file $$; close $file; rename 'writer-pid.tmp', 'writer-pid'; waitpid($child, 0); open my $reaped, '>', 'reaped' or die; print $reaped 'reaped'; close $reaped; sleep 600"], { env: { PATH: process.env.PATH } });
const program = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const { handle } = yield* spawnWithBun(command, "main", null, process.cwd(), Duration.millis(500), {
    onNativeExit: Effect.void,
    onLeaderExited: (processId, members) =>
      Effect.gen(function* () {
        membersAtLeaderExit.push(...members.map((member) => member.processId));
        yield* Effect.promise(() => Bun.spawn(["sh", "-c", "printf go > release"]).exited);
        yield* Effect.promise(() => Bun.spawn(["cat", "reaped"], { stdout: "ignore" }).exited);
      }),
    killMembersLeftByLeader: () => Effect.void,
  }).pipe(
    Effect.provideService(WorkerState, {
      provideRuntimeServices: (effect) => Effect.provide(effect, BunServices.layer),
      runMarker: null,
      forkInWorkerScope: (effect, options) => Effect.forkIn(effect, scope, options),
    }),
  );
  const output = yield* handle.all.pipe(Stream.decodeText, Stream.mkString);
  console.log(JSON.stringify({ membersAtLeaderExit, warnings, errors, output }));
}).pipe(
  Effect.scoped,
  Effect.provideService(TaskLines, {
    ...TaskLines.defaultValue(),
    printWarning: (text) => Effect.sync(() => { warnings.push(text); }),
    printError: (text) => Effect.sync(() => { errors.push(text); }),
  }),
);
await Effect.runPromise(program);
`,
      });
      yield* Effect.forEach(["release", "reaped"], (name) =>
        Effect.promise(() => Bun.spawn(["mkfifo", `${project.directory}/${name}`]).exited),
      );
      const ran = yield* runTaskProcess(project, "drive.ts");
      const writer = Number((yield* read(`${project.directory}/writer-pid`)).trim());
      yield* Effect.addFinalizer(() =>
        isProcessAlive(writer).pipe(
          Effect.flatMap((alive) =>
            alive ? Effect.sync(() => process.kill(writer, "SIGKILL")) : Effect.void,
          ),
          failTestCleanup(`kill test process ${writer}`),
        ),
      );
      expect(ran.exitCode, ran.standardError).toBe(0);
      const groupChild = Number((yield* read(`${project.directory}/group-child-pid`)).trim());
      const driven = yield* Schema.decodeEffect(Schema.fromJsonString(DrivenCommand))(
        ran.standardOutput.trimEnd().split("\n").at(-1) ?? "",
      );
      expect(driven).toEqual({
        membersAtLeaderExit: [groupChild],
        warnings: [
          "perl exited, but another process held its output open for 500ms, so @sshkeda/task stopped reading it",
        ],
        errors: [],
        output: "",
      });
    }),
  ),
);
