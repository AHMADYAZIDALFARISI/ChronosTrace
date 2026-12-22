<div align="center">
  <img src="./assets/logo.png" alt="ChronosTrace Logo" width="132" height="132" />
</div>

# ChronosTrace

**Deterministic VCR replay, graph-aware trajectory diffing, and seeded chaos fault injection for LLM and Model Context Protocol (MCP) workflows.**

[![CI](https://github.com/AHMADYAZIDALFARISI/ChronosTrace/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/AHMADYAZIDALFARISI/ChronosTrace/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](./LICENSE)

ChronosTrace records multi-turn LLM completions (JSON and SSE streams) and MCP JSON-RPC 2.0 interactions into content-addressed, schema-validated `.ctrace` cassettes, then replays them deterministically offline in CI. It is implemented in pure-Rust crates (`rustls`, zero OpenSSL dependency) with thin Python (`pytest-chronostrace`) and TypeScript (`@chronostrace/test`) test harnesses.

## Check an agent change before merging

From a source checkout, run the same fixture on both sides for a passing smoke test. Replace the second path with a candidate recording to catch changes.

```sh
cargo run --locked -p chronostrace-cli -- check tests/fixtures/valid_llm_mcp_workflow.ctrace tests/fixtures/valid_llm_mcp_workflow.ctrace --max-step-increase-ms 25
```

Use `--format html > report.html` for a self-contained offline report or `--format json` for CI. [Try a failing MCP example and the Python and TypeScript integrations](docs/guides/regression-checks.md).

[Compare multi-agent folders in the terminal or desktop viewer](docs/guides/regression-checks.md#multi-agent-suites-and-local-viewers).

## What ChronosTrace Is (and Is Not)

- **Is:** A deterministic replay proxy, MCP `stdio`/HTTP interceptor, DAG trajectory differ, seeded chaos injector, and best-effort secret scrubber for testing LLM/MCP applications offline.
- **Is not:** An agent orchestration framework, production API gateway, prompt evaluation benchmark suite, or hosted observability platform. See [`docs/PRODUCT_POSITIONING.md`](./docs/PRODUCT_POSITIONING.md) for a technical comparison with VCR.py, Polly.js, WireMock, Hoverfly, and evaluation tools.

## Architecture

```mermaid
flowchart LR
    Test["Test Suite (pytest / Vitest / CLI)"] -->|HTTP POST /v1/* or /mcp*| Proxy["chronostrace-proxy (Axum + rustls)"]
    Test -->|JSON-RPC 2.0 stdio| McpWrap["chronostrace mcp-wrap"]

    subgraph Engine["ChronosTrace Core Engine"]
        Scrub["chronostrace-scrub\n(Regex + Entropy + Headers)"]
        Core["chronostrace-core\n(3-Tier DAG Matcher + Diff)"]
        Chaos["chronostrace-chaos\n(Seeded SplitMix64 + Xorshift64*)"]
    end

    Proxy <--> Scrub
    Proxy <--> Core
    Proxy <--> Chaos
    McpWrap <--> Scrub
    McpWrap <--> Core
    McpWrap <--> Chaos

    Core <--> Cassette[".ctrace Cassette (YAML/JSON v1.0)"]
    Cassette --> Diff["chronostrace diff / verify"]
```

## Key Capabilities

1. **Deterministic Offline Replay:** Replay recorded OpenAI (`/v1/chat/completions`, `/v1/responses`), Anthropic (`/v1/messages`), and MCP (`/mcp`, `/mcp/call`, and `stdio`) workflows without live API keys or network access.
2. **Three-Tier Safety-Aware Matching:**
   - **Tier 1 (Exact):** Canonical JSON (exact 64-bit integer preservation, recursive key sort) + SHA-256 match at the active DAG parent.
   - **Tier 2 (Structural & Safety):** Strict exact match on `InteractionKind`, tool schema/method (`structural_tool_hash`), and all safety-critical values (`safety_critical_hash`: amounts, IDs, booleans, URLs, emails, paths, SQL clauses, currencies). For `McpToolCall`, any tool argument mutation fails closed.
   - **Tier 3 (Semantic Prompt Drift):** For `LlmCompletion` prompts with at least 5 normalized tokens whose Tier-2 safety constraints match 100%, 64-bit FNV-1a 3-word shingle SimHash tolerates minor phrasing edits above `similarity_threshold`. Unmatched requests fail closed with HTTP `412` or JSON-RPC `-32004`.
3. **Incremental SSE Recording & Replay:** Byte-level UTF-8-safe streaming parser (WHATWG `\r`/`\r\n`/`\n` + BOM handling, 16 MiB frame cap, CRLF-smuggling prevention) storing structured v2 SSE events while maintaining v1 replay compatibility.
4. **Graph-Aware Trajectory Diffing:** Topological DAG alignment (parent-before-child) with O(N) fingerprint indexing, forged-hash protection, HTTP status/header diffing, and sanitized `terminal`, `markdown`, and `json` reports.
5. **Seeded Deterministic Chaos Engineering:** Unified fault profiles (`http-429`, `service-503`, `latency`, `truncated`, `drop-field`) with deterministic per-session PRNG forks (`SplitMix64` + `Xorshift64*`) across HTTP replay and MCP `stdio`.
6. **Best-Effort Secret Scrubbing (`1.3.0-entropy-regex-jwt-url`):** Redacts sensitive field/header names (while preserving LLM token usage counters), major provider tokens, PEM blocks, URL userinfo/query secrets, and high-entropy tokens (`>= 32` chars, Shannon entropy `>= 4.25` bits/char) with custom `--redact-regex` support.

## Installation & Distribution

The checks, suite viewers and provider routes in this source tree target **0.3.0**. The 0.2.0 download examples below are for the previous stable release. Build all components from the same revision to use new commands.

Official prebuilt artifacts are published on **[GitHub Releases](https://github.com/AHMADYAZIDALFARISI/ChronosTrace/releases)** with `SHA256SUMS`, a CycloneDX SBOM (`chronostrace-sbom.cdx.json`), and SLSA build provenance attestations:

- **Prebuilt CLI Binary (Linux `x86_64`/`aarch64` static `musl`, macOS `x86_64`/`arm64`, Windows `x86_64`):**
  Download the archive for your platform from [GitHub Releases](https://github.com/AHMADYAZIDALFARISI/ChronosTrace/releases/latest), verify its checksum against `SHA256SUMS`, and place `chronostrace` (or `chronostrace.exe`) on your `PATH`.
- **Python `pytest` Plugin (includes bundled native CLI binary):**
  Install the platform wheel directly from [GitHub Releases](https://github.com/AHMADYAZIDALFARISI/ChronosTrace/releases/latest), for example on Linux `x86_64`:
  ```bash
  pip install https://github.com/AHMADYAZIDALFARISI/ChronosTrace/releases/download/v0.2.0/pytest_chronostrace-0.2.0-py3-none-manylinux_2_28_x86_64.whl
  chronostrace --version
  ```
- **TypeScript SDK (`@chronostrace/test`):**
  Install the verified ESM+CJS tarball from [GitHub Releases](https://github.com/AHMADYAZIDALFARISI/ChronosTrace/releases/latest) (with the `chronostrace` CLI binary on `PATH` or via `CHRONOSTRACE_BIN_PATH`):
  ```bash
  npm install --save-dev https://github.com/AHMADYAZIDALFARISI/ChronosTrace/releases/download/v0.2.0/chronostrace-test-0.2.0.tgz
  ```
- **Build from Source:** Requires Rust **1.88+** (see Quick Start below).

*(Public PyPI, npm, and crates.io registry mirrors are not yet enabled; see [`docs/release/release-process.md`](./docs/release/release-process.md).)*

## Quick Start (5 Minutes)

### Prerequisites

- Rust **1.88+** (`cargo`, Edition 2021)
- Optional for SDKs: Python **3.10–3.12**, Node.js **20+**

### 1. Build the CLI from Source

```bash
git clone https://github.com/AHMADYAZIDALFARISI/ChronosTrace.git
cd ChronosTrace
cargo build --release --package chronostrace-cli
./target/release/chronostrace --version
```

*(On Windows, the binary is `.\target\release\chronostrace.exe`.)*

### 2. Verify a Fixture Cassette

```bash
./target/release/chronostrace verify \
  --cassette tests/fixtures/valid_llm_mcp_workflow.ctrace \
  --require-scrubbed \
  --rescan
```

### 3. Record and Replay an HTTP LLM Endpoint

See the [Gemini and Ollama routes](docs/compatibility.md#additional-provider-routes-source-builds) for header authentication, endpoint restrictions, and a local recording example.

```bash
# Record against a local or upstream OpenAI/Anthropic-compatible server (Ctrl+C writes atomically)
./target/release/chronostrace replay \
  --mode record \
  --upstream https://api.openai.com \
  --cassette refund.ctrace

# Replay deterministically offline (loopback-only by default; --bind 127.0.0.1:0 --print-bind-addr for dynamic ports)
./target/release/chronostrace replay \
  --cassette refund.ctrace \
  --bind 127.0.0.1:8787
```

### 4. Wrap an MCP JSON-RPC 2.0 `stdio` Server

```bash
# Record tool calls from a live MCP stdio server
./target/release/chronostrace mcp-wrap \
  --mode record \
  --cassette mcp.ctrace -- python my_mcp_server.py

# Replay deterministically offline with 100% deterministic 503 outage chaos
./target/release/chronostrace mcp-wrap \
  --mode replay \
  --cassette mcp.ctrace \
  --chaos-profile service-503 \
  --chaos-probability 1.0 \
  --chaos-seed 42
```

### 5. Diff Two Cassettes in CI

```bash
./target/release/chronostrace diff baseline.ctrace candidate.ctrace --format markdown
# Exit 0: compatible (Identical or PromptDriftReconciled)
# Exit 2: breaking regression (ToolArgumentMutated, ToolSchemaMutated, ResponseDiverged, TopologyDiverged)
# Exit 1: operational or I/O error
```

## SDK Usage

### Python (`pytest-chronostrace`)

```python
import pytest

@pytest.mark.chronostrace(
    cassette="tests/fixtures/valid_llm_mcp_workflow.ctrace",
    chaos_profile="http-429",
    chaos_probability=0.5,
    chaos_seed=42,
)
def test_refund_workflow_resilience(chronostrace):
    # `chronostrace` yields base_url, openai_base_url, anthropic_base_url, mcp_http_url.
    # OPENAI_BASE_URL / ANTHROPIC_BASE_URL / CHRONOSTRACE_MCP_PROXY are scoped to this test
    # unless inject_env=False is passed.
    assert chronostrace.openai_base_url.endswith("/v1")
```

### TypeScript (`@chronostrace/test` — Vitest & Node.js)

```ts
import { withChronosTrace, McpStdioTestClient, diffCassettes } from "@chronostrace/test";

await withChronosTrace(
  { cassette: "tests/fixtures/valid_llm_mcp_workflow.ctrace", chaosProfile: "http-429", chaosProbability: 0.5, chaosSeed: 42 },
  async (ctx) => {
    // ctx provides baseUrl, openAiBaseUrl, anthropicBaseUrl, mcpHttpUrl
    const response = await fetch(`${ctx.openAiBaseUrl}/chat/completions`, { /* ... */ });
  }
);
```

## Compatibility Matrix

| Component | Supported Versions / Targets | Verification Scope |
| --- | --- | --- |
| Rust workspace | MSRV **1.88** (Edition 2021), stable | Local Windows + GitHub Actions CI (`ubuntu-latest`, `macos-15`, `windows-latest`, MSRV 1.88 job) |
| Python SDK (`pytest-chronostrace`) | Python **3.10, 3.11, 3.12** (`pytest >= 7.4`) | Local Windows venv + wheel build/clean-install + CI Linux matrix |
| TypeScript SDK (`@chronostrace/test`) | Node.js **20.x, 22.x+** (ESM + CJS) | Local Windows (`npm ci`, ESM/CJS smoke, Vitest E2E) + CI Linux matrix |
| Cassette Schema | `.ctrace` **v1.0** (JSON Schema Draft 2020-12) | `scripts/validate_schema.py` against real Rust-serialized fixtures |

See [`docs/compatibility.md`](./docs/compatibility.md) for full details.

## Security & Known Limitations

- **Loopback-only by default:** `chronostrace replay` refuses non-loopback `--bind` addresses unless `--allow-non-loopback` is explicitly supplied, and enforces loopback `Host`-header validation to mitigate DNS rebinding.
- **SSRF guards in record mode:** `--upstream` blocks cloud metadata IPs (`169.254.169.254`, `100.100.100.200`, `fd00:ec2::254`, `metadata.google.internal`), embedded credentials, query strings, and redirects.
- **Best-effort scrubbing only:** Regex and Shannon-entropy scrubbing **cannot guarantee 100% detection** of short, low-entropy, split, or custom-encoded secrets. Always record with disposable test credentials and review cassettes (including `verify --require-scrubbed --rescan`) before committing.
- **Unsupported HTTP endpoints:** Only POST to `/v1/chat/completions`, `/v1/messages`, `/v1/responses`, `/mcp/call`, and `/mcp` are supported. GET streams, WebSockets, multipart file uploads, and batch APIs are out of scope.
- **Security reporting:** See [`SECURITY.md`](./SECURITY.md) and [`SECURITY_THREAT_MODEL.md`](./SECURITY_THREAT_MODEL.md).

## Documentation Index

- **Guides:** [Getting Started](./docs/guides/getting-started.md) · [MCP Integration](./docs/guides/mcp-integration.md) · [Chaos Engineering](./docs/guides/chaos-engineering.md) · [Troubleshooting](./docs/troubleshooting/common-issues.md)
- **Architecture & Decisions:** [Architecture Overview](./docs/architecture.md) · [ADR-001: Pure-Rust TLS (`rustls`)](./docs/architecture/adr-001-rustls-tls.md) · [ADR-002: Cassette v1.0 Evolution](./docs/architecture/adr-002-cassette-evolution.md)
- **Reference:** [CLI Reference](./docs/reference/cli.md) · [Cassette Format v1.0](./docs/cassette-format.md) · [Compatibility Matrix](./docs/compatibility.md) · [Reproducible Benchmarks](./docs/benchmarks.md)
- **Project Governance & Audits:** [Product Positioning](./docs/PRODUCT_POSITIONING.md) · [Roadmap](./ROADMAP.md) · [Open Source Readiness](./docs/OPEN_SOURCE_READINESS.md) · [Release Process](./docs/release/release-process.md) · [Security Review](./docs/security/SECURITY_REVIEW.md) · [Contributing](./CONTRIBUTING.md) · [Changelog](./CHANGELOG.md)

## License

Licensed under the Apache License, Version 2.0 ([LICENSE](./LICENSE)).
