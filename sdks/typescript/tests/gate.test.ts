import { expect, it } from "vitest";
import { gateCassettes } from "../src/index.js";

it("distinguishes policy failures from invalid inputs", () => {
  const fixture = "../../tests/fixtures/valid_llm_mcp_workflow.ctrace";
  expect(gateCassettes(fixture, fixture, { maxLatencyMs: 39 }).passed).toBe(true);
  expect(gateCassettes(fixture, fixture, { maxLatencyMs: 0 }).failures).toEqual(["latency_budget"]);
  expect(() => gateCassettes(fixture, fixture + ".missing")).toThrow("CT102");
});
