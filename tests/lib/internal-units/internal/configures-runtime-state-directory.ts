import { expect } from "bun:test";

import { Effect } from "effect";

import packageJson from "../../../../package.json" with { type: "json" };
import { requireSupportedBunVersion } from "../../../../src/shared/read-environment-config.ts";
import { failureAsValue } from "../../../shared/failure-as-value.ts";
import { makeTest } from "../../../shared/make-tests.ts";

export const bunVersionRange = makeTest(
  "a Bun older than the package's engines.bun range, or a prerelease the range does not accept, fails startup naming the package and both versions",
  Effect.gen(function* () {
    for (const unsupportedVersion of ["1.3.14", "1.4.2-canary.12+0d9b296af"]) {
      const refused = yield* failureAsValue(
        requireSupportedBunVersion(unsupportedVersion, ">=1.4.2"),
      );
      expect(refused._tag).toBe("BunVersionUnsupported");
      expect(refused.message).toBe(
        `${packageJson.name} ${packageJson.version} needs Bun >=1.4.2, but Bun ${unsupportedVersion} is running`,
      );
    }
    for (const supportedVersion of ["1.4.2", "1.5.0", "1.4.2+0d9b296af", Bun.version]) {
      yield* requireSupportedBunVersion(supportedVersion, ">=1.4.2");
    }
    yield* requireSupportedBunVersion(Bun.version);
  }),
);
