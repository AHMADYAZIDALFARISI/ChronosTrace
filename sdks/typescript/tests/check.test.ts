import { expect, it } from "vitest";
import { checkCassettes } from "../src/index.js";

it("distinguishes failed checks from invocation errors", () => {
  const base = "../../tests/fixtures/valid_llm_mcp_workflow.ctrace";
  const stream = "../../tests/fixtures/valid_sse_v2_stream.ctrace";
  expect(checkCassettes(base, base, { strict: true, maxTotalIncreaseMs: 0 }).passed).toBe(true);
  expect(checkCassettes(base, stream).passed).toBe(false);
  expect(() => checkCassettes(base, base, { maxStepIncreaseMs: -1 })).toThrow(RangeError);
  expect(() => checkCassettes(base, "missing")).toThrow();
});
