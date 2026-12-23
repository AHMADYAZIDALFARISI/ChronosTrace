# Catch a slow workflow before merging

Run these examples in a checkout with Rust 1.88+ and a POSIX shell. No API keys or server required.

```sh
cargo build --locked -p chronostrace-cli
export CHRONOSTRACE_BIN_PATH="$PWD/target/debug/chronostrace"
trace=tests/fixtures/valid_llm_mcp_workflow.ctrace
"$CHRONOSTRACE_BIN_PATH" verify --cassette "$trace" --require-scrubbed --rescan
"$CHRONOSTRACE_BIN_PATH" gate --baseline "$trace" --candidate "$trace" --max-latency-ms 39
```

The two recorded steps take 24 and 15 ms. Lower the budget to 38 to see
`latency_budget` and exit 2. Comparing the fixture with itself checks setup only.
For CI, keep an approved baseline and supply a **fresh** candidate from the workflow under test.

```sh
# Use the gate as the last command so CI preserves its exit status.
"$CHRONOSTRACE_BIN_PATH" gate --baseline "$trace" --candidate "${CANDIDATE:?set candidate path}" \
  --strict --max-increase-ms 10 --format junit > gate.xml
```

Choose JSON (default, schema version 1) for per-step changes, JUnit for a single CI test,
or `--format html > gate.html` for a standalone expandable comparison with a filter.
Report bodies omit identifiers, headers, payloads and tool names. Review metrics and
workflow structure before sharing. Use `diff` locally for sensitive field-level details.
Run `verify` separately on both inputs. A successful gate does not certify redaction.

| Condition | Outcome |
|---|---|
| Compatible graph, all budgets met | Exit 0 |
| Empty trace, incompatible graph, exceeded budget, unavailable required usage | Exit 2 with report |
| File, parsing or latency overflow error | Exit 1, diagnostic on stderr |
| Invalid CLI arguments | Exit 2 without report |

## What counts

- The existing graph diff defines compatibility. Add `--strict` to reject reconciled prompt drift too.
- Latency sums all recorded steps, including parallel calls. This measures aggregate recorded work. It cannot predict wall time or proxy throughput.
- All budgets are inclusive. `--max-increase-ms` compares the sums. `--max-tokens` uses candidate LLM responses with integer `usage.total_tokens` or both `usage.input_tokens` and `usage.output_tokens` (plus separate Anthropic cache creation and read counts when provided). Gemini-style `usageMetadata.totalTokenCount` and Ollama `prompt_eval_count` plus `eval_count` are also recognized. Recognizing a token field does not establish native provider routing.
- Missing usage (including unsupported streams) or arithmetic overflow gives JSON null and fails any dependent limit. Tool-only traces count zero LLM tokens.
- Example pricing flags are `--micro-usd-per-token 3 --max-cost-micro-usd 15000`. At a blended $3 per million tokens, 5,000 tokens cost $0.015. This estimate trusts the recording and ignores separate cache rates, provider discounts and non-token charges.

## SDK assertions

Use matching SDK and CLI builds from this checkout. Set the binary path as above.
Both APIs return failed policy reports and throw on operational errors.

```python
from pytest_chronostrace import gate_cassettes

def test_recording():
    report = gate_cassettes("baseline.ctrace", "candidate.ctrace", max_increase_ms=10)
    assert report["passed"], report["failures"]
```

```ts
import { gateCassettes } from "@chronostrace/test";
import { expect, test } from "vitest";

test("recording", () => {
  const report = gateCassettes("baseline.ctrace", "candidate.ctrace", { maxIncreaseMs: 10 });
  expect(report.failures).toEqual([]);
});
```

For CT101 or CT102, verify the baseline or candidate respectively. CT103 means
the sum of latencies exceeds a 64-bit unsigned integer. For CT201 check file access,
CT202 check syntax, and CT203 check version, parent links and hashes against
the [format guide](../cassette-format.md). Recover from a trusted copy before retrying.
