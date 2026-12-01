import { expect } from "bun:test";

import { Task } from "@sshkeda/task";
import { Effect } from "effect";
import { SocketServer } from "effect/socket";

import { supervisorSocketNotListening } from "../../../../src/lib/supervise-the-run/internal/supervise-run.ts";

const SOCKET_PATH = "/tmp/sshkeda_task-supervisor-test/supervisor.sock";

const listenError = (message: string) =>
  Object.assign(new Error(message), { code: "EPERM", errno: 1, syscall: "listen" });

const supervisorSocketMessage = (message: string) =>
  supervisorSocketNotListening(
    new SocketServer.SocketServerError({
      reason: new SocketServer.SocketServerOpenError({ cause: listenError(message) }),
    }),
  ).message;

export const supervisorSocket = Task.make({
  name: "a supervisor socket that cannot listen names the listen failure and its error code",
  run: Effect.sync(() => {
    expect(supervisorSocketMessage(`Failed to listen at ${SOCKET_PATH}`)).toBe(
      `Failed to listen at ${SOCKET_PATH} (EPERM)\ncould not open the socket the run reports to its supervisor on`,
    );
    expect(supervisorSocketMessage(`listen EPERM: operation not permitted ${SOCKET_PATH}`)).toBe(
      `listen EPERM: operation not permitted ${SOCKET_PATH} (EPERM)\ncould not open the socket the run reports to its supervisor on`,
    );
  }),
});
