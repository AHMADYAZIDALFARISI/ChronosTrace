# Getting Started with ChronosTrace

This guide walks through building ChronosTrace from source, recording a trajectory, replaying it offline with chaos faults, verifying scrubbed cassettes, and running a trajectory diff.

## 1. Build the CLI

Requires Rust **1.88+**:

```bash
git clone https://github.com/AHMADYAZIDALFARISI/ChronosTrace.git
cd ChronosTrace
cargo build --release --package chronostrace-cli
./target/release/chronostrace --version
```

On Windows PowerShell, replace `./target/release/chronostrace` with `.\target\release\chronostrace.exe`.

## 2. Verify an Existing Fixture Cassette

```bash
./target/release/chronostrace verify \
  --cassette tests/fixtures/valid_llm_mcp_workflow.ctrace \
  --require-scrubbed \
  --rescan
```

This validates the DAG structure, confirms `metadata.scrubbed == true`, and re-runs `chronostrace-scrub` across every stored payload and response header.

## 3. Record an HTTP LLM Workflow

Start the proxy in `--mode record` pointing at an OpenAI-compatible or Anthropic-compatible upstream server:

```bash
./target/release/chronostrace replay \
  --mode record \
  --upstream https://api.openai.com \
  --cassette my-workflow.ctrace \
  --bind 127.0.0.1:8787
```

Point your application or test runner at `OPENAI_BASE_URL=http://127.0.0.1:8787/v1` (or `ANTHROPIC_BASE_URL=http://127.0.0.1:8787`), run your workflow once using **test-only credentials**, and stop the proxy with `Ctrl+C` (or `SIGTERM`). On shutdown, ChronosTrace scrubs all captured requests, responses, SSE streams, and safe headers, then atomically writes `my-workflow.ctrace`.

## 4. Replay Deterministically Offline

```bash
./target/release/chronostrace replay \
  --cassette my-workflow.ctrace \
  --bind 127.0.0.1:8787
```

- Exact requests match at **Tier 1** (`exact_request_hash`).
- Minor prompt copy-edits (with `>= 5` normalized tokens and unchanged tool schemas and safety-critical values) match at **Tier 3** (SimHash).
- Any change to amounts, order/user IDs, URLs, paths, SQL clauses, booleans, or tool arguments fails closed with **HTTP `412 Precondition Failed`**.
- For parallel tests sharing one proxy, send a distinct `X-ChronosTrace-Session: <id>` header per client so each session gets its own DAG parent pointer and independent chaos PRNG fork.

## 5. Test Resilience with Seeded Chaos

```bash
./target/release/chronostrace replay \
  --cassette my-workflow.ctrace \
  --bind 127.0.0.1:8787 \
  --chaos-profile http-429 \
  --chaos-probability 0.5 \
  --chaos-seed 42
```

Because the fault sequence is seeded, your test suite encounters the exact same `429 Retry-After` failures on every CI run.

## 6. Diff Cassettes in CI

```bash
./target/release/chronostrace diff baseline.ctrace candidate.ctrace --format markdown
```

Exit code `0` means compatible (`Identical` or `PromptDriftReconciled`); exit code `2` indicates a breaking regression (`ToolArgumentMutated`, `ToolSchemaMutated`, `ResponseDiverged`, or `TopologyDiverged`).
