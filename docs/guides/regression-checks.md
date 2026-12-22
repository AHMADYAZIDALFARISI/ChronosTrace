# Gate agent regressions offline

Build the CLI and both SDKs from the same revision. The check command needs no account, model, network or API key. Keep the baseline under review separately from candidate generation. A passing comparison against a replaced baseline proves little.

## Try the two-step refund example

From the repository root in a POSIX shell:

```sh
cargo build --locked -p chronostrace-cli
ct=target/debug/chronostrace
base=tests/fixtures/valid_llm_mcp_workflow.ctrace
"$ct" verify -c "$base" --require-scrubbed --rescan
sed 's/latency_ms: 15/latency_ms: 27/;s/Refund approved/Refund delayed/' "$base" > candidate.ctrace
"$ct" check "$base" candidate.ctrace --max-step-increase-ms 5 --format html > report.html
```

The final command intentionally exits 2. Open report.html locally. Step 2 changes its MCP response and exceeds the per-step budget by 7 ms. The sum rises from 39 to 51 ms. Compare the baseline to itself for a passing example. Avoid redirecting output onto an input path.

## Rules

- A schema, argument, response or graph divergence blocks the check. A reconciled text edit passes unless you set `--strict`. A changed role, model, tool output or generation parameter cannot qualify as a text edit.
- Set `--max-step-increase-ms N` for aligned pairs, or `--max-total-increase-ms N` for the sum across all nodes. Both are optional. Increases equal to N pass. A faster step cannot offset a slower one under the per-step rule. The sum includes parallel branches and is **not elapsed wall time**. A missing or added step already fails topology checks.
- Use a nonempty baseline. Exit 0 means pass, 2 with a valid report means policy failure, 1 means an execution error. Clap also uses 2 for invalid arguments without a report. Treat missing or invalid JSON as an error.
- JSON v1 stores millisecond values as decimal strings to preserve integers in JavaScript. Step numbers are one-based in comparison order. Counts include changed fields, never values, field names, model names, tool names, IDs or free text. Timing and counts may still be sensitive. Do not publish raw cassettes, stderr or detailed diff output without review.
- Keep using `diff` locally to inspect actual fields. Use `verify --require-scrubbed --rescan` on both files before sharing. Heuristic scrubbing can miss secrets.

## Test runners

```python
from pytest_chronostrace import check_cassettes

report = check_cassettes("baseline.ctrace", "candidate.ctrace", max_step_increase_ms=25)
assert report["passed"], report
```

```ts
import { checkCassettes } from "@chronostrace/test";

const result = checkCassettes("baseline.ctrace", "candidate.ctrace", { strict: true });
if (!result.passed) throw new Error(JSON.stringify(result));
```

Both synchronous wrappers use the same native policy and a 120-second timeout. They return failed verdicts and throw on execution errors. Set CHRONOSTRACE_BIN_PATH to an absolute path for local development.

For an n8n workflow, run the CLI on a trusted worker with fixed input paths. Send only the parsed JSON report to an IF node testing the boolean `passed`. Route missing reports to an operational error branch. Keep model credentials and recordings off the webhook. This recipe requires no third-party community node.

## Multi-agent suites and local viewers

Use the Python SDK from this revision with Python 3.10+ and the matching CLI on PATH. For a source checkout, run from the repository root:

```sh
export CHRONOSTRACE_BIN_PATH="$PWD/target/debug/chronostrace"
export PYTHONPATH="$PWD/sdks/python"
python -m pytest_chronostrace.studio baseline/ candidate/ --workers 2 --strict
python -m pytest_chronostrace.studio baseline/ candidate/ --view terminal
python -m pytest_chronostrace.studio --view desktop
```

Store each agent session as a separate file under a stable relative name such as `support/refund.ctrace` in both folders. Compare only trusted local directories. Use immutable snapshots when gathering files from distributed workers. Process one pair by default or up to four in parallel. Every added or missing file blocks the suite. The JSON result numbers cases by the sorted union of relative paths and excludes filenames. Use a single pair for a detailed CLI report. This checks recorded behavior per agent, without reconstructing cross-machine event ordering.

Use N/P to page, F to filter failures and Q to exit the terminal viewer. Desktop mode requires Tk and a graphical display. Select both paths in the window. Desktop is for manual inspection. Use JSON mode for automation and process exit codes.
