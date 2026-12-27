import rawDemoReplayFixture from "./demoReplayFixture.json";
import {
  MonarchReplayFixtureSchema,
  type MonarchReplayFixture,
} from "./readSideApiSchemas";
import { decodeValue } from "./readSideSchemas";

/**
 * Loads the domain-neutral isomorphic `MonarchReplayFixture` JSON through the strict Zod
 * boundary decoder (matches Scala `Wave2b2E2eHarness.MonarchReplayFixture` byte-for-byte).
 */
export function loadBuiltInReplayFixture(): MonarchReplayFixture | undefined {
  const decoded = decodeValue(rawDemoReplayFixture, MonarchReplayFixtureSchema);
  return decoded.ok ? decoded.value : undefined;
}
