import { expect } from "bun:test";

import { Task } from "@sshkeda/task";
import { Deferred, Effect, Schema, Stream } from "effect";
import { ChildProcess } from "effect/process";
import { RpcTest } from "effect/rpc";

import {
  forgetEndedProcessGroups,
  killTaskProcessGroups,
  recordLeaderExit,
  signalRunProcesses,
  startedProcessGroup,
} from "../../../../src/lib/kill-leftover-processes/index.ts";
import type { TrackedProcessGroup } from "../../../../src/lib/kill-leftover-processes/index.ts";
import { listProcesses } from "../../../../src/lib/kill-leftover-processes/internal/list-processes.ts";
import { createRunMarker } from "../../../../src/lib/kill-leftover-processes/internal/mark-run-processes.ts";
import { makeProcessGroupsListingWith } from "../../../../src/lib/main-thread/shared/provide-process-groups.ts";
import { processGroupsSharedWithTheSupervisor } from "../../../../src/lib/supervise-the-run/index.ts";
import {
  SupervisorRpcs,
  supervisorConnectionDeferred,
} from "../../../../src/lib/supervise-the-run/internal/talk-to-the-supervisor.ts";
import { makeProcessReportClaimer } from "../../../../src/shared/claim-processes-to-report.ts";
import { markCommandOfTask } from "../../../../src/shared/run-marker.ts";
import { isProcessAlive, waitUntilProcessEnds } from "../../../shared/is-process-alive.ts";
import { killTestProcessWhenDone } from "../../../shared/kill-test-process-when-done.ts";
import { makeTest } from "../../../shared/make-tests.ts";

const REGISTRATION = 1;

const readStartTimeOfThisProcess = listProcesses(null).pipe(
  Effect.flatMap((listed) => Effect.fromNullishOr(listed.get(process.pid))),
  Effect.map((listed) => listed.startTime),
);

const LEAVE_A_GROUP_WHOSE_LEADER_EXITED =
  'my $leader = fork(); if ($leader == 0) { setpgrp(0, 0); my $member = fork(); if ($member == 0) { open(STDOUT, ">", "/dev/null"); open(STDERR, ">", "/dev/null"); exec("sleep", "1000"); } print "$$ $member"; exit 0; } waitpid($leader, 0);';

const startGroupWhoseLeaderExited = Effect.gen(function* () {
  const [processGroupId, member] = yield* Schema.decodeUnknownEffect(
    Schema.Tuple([Schema.FiniteFromString, Schema.FiniteFromString]),
  )((yield* Task.exec("perl", ["-e", LEAVE_A_GROUP_WHOSE_LEADER_EXITED])).split(" "));
  yield* killTestProcessWhenDone(member);
  const listedMember = yield* Effect.fromNullishOr((yield* listProcesses(null)).get(member));
  expect(listedMember.processGroupId).toBe(processGroupId);
  expect((yield* listProcesses(null)).has(processGroupId)).toBe(false);
  return { processGroupId, member };
});

const listedAsAnEarlierProcess = (processId: number, earlierStartTime: string) =>
  ((taskName: string | null) =>
    listProcesses(taskName).pipe(
      Effect.map(
        (listed) =>
          new Map(
            [...listed].map(([listedProcessId, listedProcess]) => [
              listedProcessId,
              listedProcessId === processId
                ? { ...listedProcess, startTime: earlierStartTime }
                : listedProcess,
            ]),
          ),
      ),
    )) satisfies typeof listProcesses;

export const reusedProcessGroupId = makeTest(
  "a recorded process group ID that an unrelated group, whose leader has exited, now holds is never signaled, whether task saw its own leader exit or not",
  Effect.scoped(
    Effect.gen(function* () {
      const unrelated = yield* startGroupWhoseLeaderExited;
      const earlierStartTime = yield* readStartTimeOfThisProcess;
      const { claimProcessesToReport } = makeProcessReportClaimer();
      for (const membersAtLeaderExit of [
        null,
        [{ processId: process.pid, startTime: earlierStartTime }],
      ]) {
        yield* killTaskProcessGroups(
          new Map([
            [
              unrelated.processGroupId,
              startedProcessGroup(REGISTRATION, "leaver", earlierStartTime, membersAtLeaderExit),
            ],
          ]),
          "leaver",
          claimProcessesToReport,
          null,
        );
        expect(yield* isProcessAlive(unrelated.member)).toBe(true);
      }
    }),
  ),
);

export const reusedProcessGroupIdAfterRecordedMembersEnded = makeTest(
  "a recorded process group ID that an unrelated group now holds is never signaled after the members task saw at its leader's exit have ended, even when the unrelated group's member started between the leader and those members",
  Effect.scoped(
    Effect.gen(function* () {
      const leaderStartTime = yield* readStartTimeOfThisProcess;
      const unrelated = yield* startGroupWhoseLeaderExited;
      const endedMember = yield* ChildProcess.make("sleep", ["1000"]);
      const listedEndedMember = yield* Effect.fromNullishOr(
        (yield* listProcesses(null)).get(endedMember.pid),
      );
      yield* endedMember.kill({ killSignal: "SIGKILL" });
      yield* waitUntilProcessEnds(endedMember.pid);
      yield* killTaskProcessGroups(
        new Map([
          [
            unrelated.processGroupId,
            startedProcessGroup(REGISTRATION, "leaver", leaderStartTime, [
              { processId: endedMember.pid, startTime: listedEndedMember.startTime },
            ]),
          ],
        ]),
        "leaver",
        makeProcessReportClaimer().claimProcessesToReport,
        null,
      );
      expect(yield* isProcessAlive(unrelated.member)).toBe(true);
    }),
  ),
);

export const leaderExitRecordedDuringKill = makeTest(
  "a process group whose leader exit is recorded while a kill of its task looks at the group stays tracked, so the next kill stops the members its leader left",
  Effect.scoped(
    Effect.gen(function* () {
      const group = yield* startGroupWhoseLeaderExited;
      const leaderStartTime = yield* readStartTimeOfThisProcess;
      const listedMember = yield* Effect.fromNullishOr(
        (yield* listProcesses(null)).get(group.member),
      );
      const startedProcessGroups = new Map([
        [group.processGroupId, startedProcessGroup(REGISTRATION, "leaver", leaderStartTime, null)],
      ]);
      const killAndForget = (listProcessesNow: typeof listProcesses) =>
        killTaskProcessGroups(
          startedProcessGroups,
          "leaver",
          makeProcessReportClaimer().claimProcessesToReport,
          null,
          listProcessesNow,
        ).pipe(Effect.flatMap(forgetEndedProcessGroups(startedProcessGroups)));
      yield* killAndForget((taskName) =>
        Effect.sync(() =>
          recordLeaderExit(startedProcessGroups, group.processGroupId, "leaver", [
            { processId: group.member, startTime: listedMember.startTime },
          ]),
        ).pipe(Effect.andThen(listProcesses(taskName))),
      );
      expect(startedProcessGroups.get(group.processGroupId)).toEqual(
        startedProcessGroup(REGISTRATION, "leaver", leaderStartTime, [
          { processId: group.member, startTime: listedMember.startTime },
        ]),
      );
      yield* killAndForget(listProcesses);
      yield* waitUntilProcessEnds(group.member);
      expect(startedProcessGroups.has(group.processGroupId)).toBe(false);
    }),
  ),
);

const supervisorMirror = new Map<number, typeof TrackedProcessGroup.Type>();

const actAsTheSupervisor = Effect.gen(function* () {
  const handlers = yield* SupervisorRpcs.toHandlers({
    ReportReady: () => Effect.void,
    AcknowledgeStop: () => Effect.void,
    ShareProcessGroup: ({ processGroupId, startedGroup }) =>
      Effect.sync(() => {
        if (startedGroup === null) {
          supervisorMirror.delete(processGroupId);
        } else {
          supervisorMirror.set(processGroupId, startedGroup);
        }
      }),
    RunInTerminal: () => Effect.die("the test supervisor runs no terminal commands"),
    AwaitTerminalCommandExit: () => Effect.void,
    ClaimUnknownOwnership: ({ processes }) => Effect.succeed(processes),
    SweepBeforeExit: () => Effect.succeed([]),
  });
  const supervisor = yield* RpcTest.makeClient(SupervisorRpcs).pipe(
    Effect.provideContext(handlers),
  );
  yield* Deferred.succeed(supervisorConnectionDeferred, supervisor);
});

export const supervisorKeepsLeaderExitRecordedDuringKill = makeTest(
  "the supervisor keeps the leader exit the run records while a kill of the task looks at the group, and drops the group once a later kill ends it",
  Effect.scoped(
    Effect.gen(function* () {
      yield* actAsTheSupervisor;
      const group = yield* startGroupWhoseLeaderExited;
      const leaderStartTime = yield* readStartTimeOfThisProcess;
      const listedMember = yield* Effect.fromNullishOr(
        (yield* listProcesses(null)).get(group.member),
      );
      const runConfig = { ownsSession: true, runMarker: null, runProcessId: process.pid };
      const processGroups = makeProcessGroupsListingWith(runConfig, listProcesses);
      const processGroupsRacingALeaderExit = makeProcessGroupsListingWith(runConfig, (taskName) =>
        processGroups
          .recordLeaderExit(group.processGroupId, "leaver", [
            { processId: group.member, startTime: listedMember.startTime },
          ])
          .pipe(Effect.andThen(listProcesses(taskName))),
      );
      yield* processGroups.record(group.processGroupId, "leaver", leaderStartTime);
      yield* processGroupsRacingALeaderExit.killForTask("leaver");
      const tracked = yield* Effect.fromNullishOr(
        processGroupsSharedWithTheSupervisor.get(group.processGroupId),
      );
      expect(tracked.membersAtLeaderExit).toEqual([
        { processId: group.member, startTime: listedMember.startTime },
      ]);
      expect(supervisorMirror.get(group.processGroupId)).toEqual(tracked);
      yield* processGroups.killForTask("leaver");
      yield* waitUntilProcessEnds(group.member);
      expect(processGroupsSharedWithTheSupervisor.has(group.processGroupId)).toBe(false);
      expect(supervisorMirror.has(group.processGroupId)).toBe(false);
    }),
  ),
);

export const reusedProcessId = makeTest(
  "a process at a PID the process list showed for an earlier process task started is never signaled, by PID or by group",
  Effect.scoped(
    Effect.gen(function* () {
      const sleep = yield* ChildProcess.make("sleep", ["1000"]);
      yield* killTestProcessWhenDone(sleep.pid);
      const earlierStartTime = yield* readStartTimeOfThisProcess;
      const { claimProcessesToReport } = makeProcessReportClaimer();
      yield* killTaskProcessGroups(
        new Map([[sleep.pid, startedProcessGroup(REGISTRATION, "leaver", earlierStartTime, null)]]),
        "leaver",
        claimProcessesToReport,
        null,
        listedAsAnEarlierProcess(sleep.pid, earlierStartTime),
      );
      expect(yield* isProcessAlive(sleep.pid)).toBe(true);
    }),
  ),
);

export const reusedRunProcessId = makeTest(
  "the supervisor never signals a process at a PID its process list showed for an earlier process or process group of the run",
  Effect.scoped(
    Effect.gen(function* () {
      const sleep = yield* ChildProcess.make("sleep", ["1000"]);
      yield* killTestProcessWhenDone(sleep.pid);
      const listedSleep = yield* Effect.fromNullishOr((yield* listProcesses(null)).get(sleep.pid));
      expect(listedSleep.sessionId).toBe(sleep.pid);
      const earlierStartTime = yield* readStartTimeOfThisProcess;
      yield* signalRunProcesses(
        {
          sessionId: listedSleep.sessionId,
          descendantsOfProcessId: null,
          startedProcessGroups: new Map([
            [sleep.pid, startedProcessGroup(REGISTRATION, "leaver", earlierStartTime, null)],
          ]),
          runMarker: null,
          sparedProcessId: null,
        },
        "SIGKILL",
        listedAsAnEarlierProcess(sleep.pid, earlierStartTime),
      );
      expect(yield* isProcessAlive(sleep.pid)).toBe(true);
    }),
  ),
);

const SPAWN_UNMARKED_MEMBER = `const member = Bun.spawn([process.execPath, "-e", "setInterval(() => {}, 1000)"], { env: {}, stdio: ["ignore", "ignore", "ignore"] });
console.log(member.pid);
setInterval(() => {}, 1000);`;

export const markerOfAnEarlierProcess = makeTest(
  "the supervisor never signals a process group whose only marked member is listed with the identity of an earlier process at its PID, so the group's other members stay running",
  Effect.scoped(
    Effect.gen(function* () {
      const runMarker = yield* Effect.fromNullishOr(yield* createRunMarker([]));
      const leader = yield* ChildProcess.make(
        "env",
        [
          `SSHKEDA_TASK_RUN_MARKERS=${markCommandOfTask(runMarker, "leaver")}`,
          process.execPath,
          "-e",
          SPAWN_UNMARKED_MEMBER,
        ],
        { stdout: "pipe", stderr: "ignore" },
      );
      yield* killTestProcessWhenDone(leader.pid);
      const member = Number(
        yield* Effect.fromOption(
          yield* leader.stdout.pipe(Stream.decodeText, Stream.splitLines, Stream.runHead),
        ),
      );
      yield* killTestProcessWhenDone(member);
      const earlierStartTime = yield* readStartTimeOfThisProcess;
      yield* signalRunProcesses(
        {
          sessionId: -1,
          descendantsOfProcessId: null,
          startedProcessGroups: new Map([
            [leader.pid, startedProcessGroup(REGISTRATION, "leaver", earlierStartTime, [])],
          ]),
          runMarker,
          sparedProcessId: null,
        },
        "SIGKILL",
        listedAsAnEarlierProcess(leader.pid, earlierStartTime),
      );
      expect(yield* isProcessAlive(member)).toBe(true);
    }),
  ),
);
