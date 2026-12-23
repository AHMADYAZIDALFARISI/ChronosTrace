# CLI Reference (`chronostrace`)

Single executable binary built from `crates/chronostrace-cli`.

```text
Usage: chronostrace <COMMAND>

Commands:
  timeline  Inspect a payload-free timeline and parent links offline
  fork      Create an independent replay branch without overwriting existing files
  doctor    Check this binary and optionally validate a recording
  gate      Compare two recordings against offline regression budgets
  replay    Start deterministic offline HTTP replay proxy (or live HTTP recorder) for LLM & MCP calls
  mcp-wrap  Wrap an MCP stdio server for recording, offline replay, or chaos injection
  diff      Compare two .ctrace cassettes and detect trajectory regressions
  verify    Verify cassette DAG/hash integrity and scrub status (--rescan re-checks all payloads and headers)
  help      Print this message or the help of the given subcommand(s)

Options:
  -h, --help     Print help
  -V, --version  Print version
```

---

## Local inspection and regression tests

See the [offline lab](../guides/offline-lab.md) for doctor, timeline, fork and
the read-only MCP companion. The [gate reference](../guides/regression-gates.md)
covers budgets, JSON and JUnit output, exit status and SDK examples.

## `chronostrace replay`

Starts the HTTP replay/record proxy serving POST routes `/v1/chat/completions`, `/v1/messages`, `/v1/responses`, `/api/chat` and `/api/generate` (Ollama JSON with `stream: false`), `/mcp/call`, and `/mcp`.

| Flag | Default | Description |
| --- | --- | --- |
| `-c, --cassette <PATH>` | *(required)* | Path to `.ctrace` cassette file. |
| `-b, --bind <ADDR>` | `127.0.0.1:8787` | Listen socket address. Loopback-only unless `--allow-non-loopback` is set. Use `127.0.0.1:0` for OS-assigned ephemeral ports. |
| `--allow-non-loopback` | `false` | Explicitly allow binding outside loopback (e.g. `0.0.0.0`) and disable loopback `Host`-header filtering. Use only in isolated networks. |
| `--print-bind-addr` | `false` | Print `CHRONOSTRACE_LISTENING=http://<addr>` on stdout once bound (used by SDKs with `--bind 127.0.0.1:0`). |
| `-m, --mode <MODE>` | `replay` | `replay` (offline) or `record` (forward to `--upstream` and save scrubbed cassette atomically on Ctrl+C / SIGTERM). |
| `--upstream <URL>` | *(none)* | Required in `--mode record`. Blocks cloud metadata endpoints, embedded credentials, queries, and fragments. |
| `--similarity-threshold <FLOAT>` | `0.85` | Finite threshold in `[0.5, 1.0]` used when `--mode record` creates a new cassette. |
| `--chaos-profile <PROFILE>` | *(none)* | One of `http-429`, `service-503`, `latency`, `truncated`, `drop-field`. Requires `--chaos-probability`. |
| `--chaos-probability <FLOAT>` | *(none)* | Injection probability in `[0.0, 1.0]`. Requires `--chaos-profile`. |
| `--chaos-seed <U64>` | `42` | Deterministic PRNG seed. |
| `--chaos-delay-ms <U64>` | `500` | Latency delay in milliseconds (`--chaos-profile latency` only). |
| `--chaos-keep-ratio <FLOAT>` | `0.5` | Fraction `[0.1, 0.9]` of JSON kept (`--chaos-profile truncated` only). |
| `--chaos-field <NAME>` | *(none)* | JSON field name to drop recursively (required for `--chaos-profile drop-field`). |
| `--redact-regex <REGEX>` | *(repeatable)* | Extra regex patterns redacted to `[REDACTED_CUSTOM]`. Invalid regexes fail fast. |

---

## `chronostrace mcp-wrap`

Wraps a single-session MCP JSON-RPC 2.0 `stdio` stream.

| Flag | Default | Description |
| --- | --- | --- |
| `-c, --cassette <PATH>` | *(required)* | Path to `.ctrace` cassette file. |
| `-m, --mode <MODE>` | `replay` | `replay`, `record`, or `passthrough`. |
| `--similarity-threshold <FLOAT>` | `0.85` | Finite threshold in `[0.5, 1.0]` for newly created cassettes. |
| `--simulate-latency` | `false` | Sleep `recorded_latency_ms` (capped at 60 s) before replaying each frame. |
| `--chaos-*` / `--redact-regex` | *(same as `replay`)* | Unified chaos and custom redaction flags. |
| `-- <CHILD_COMMAND...>` | *(none)* | Child MCP server executable and arguments (required in `record` and `passthrough` modes). |

---

## `chronostrace diff`

Compares two `.ctrace` cassettes using topological DAG alignment and payload-verified hashes.

```bash
chronostrace diff <BASELINE> <CANDIDATE> [--format terminal|markdown|json] [--fail-on-divergence[=true|false]]
```

| Flag | Default | Description |
| --- | --- | --- |
| `<BASELINE>` | *(required)* | Path to baseline `.ctrace` file. |
| `<CANDIDATE>` | *(required)* | Path to candidate `.ctrace` file. |
| `-f, --format <FORMAT>` | `terminal` | `terminal` (ANSI-sanitized), `markdown` (escaped table), or `json` (`TrajectoryDiffReport`). |
| `--fail-on-divergence[=<BOOL>]` | `true` | Exit `2` when breaking divergences exist (`false` exits `0` while still printing the report). |

**Exit Codes:**
- `0`: Compatible trajectory (`Identical` or `PromptDriftReconciled`), or `--fail-on-divergence=false`.
- `1`: Operational, validation, or I/O error.
- `2`: Breaking divergence (`ToolSchemaMutated`, `ToolArgumentMutated`, `ResponseDiverged`, or `TopologyDiverged`).

---

## `chronostrace verify`

Validates `.ctrace` file size, schema constraints, DAG acyclicity, `exact_request_hash` integrity, and secret-scrubbing status.

```bash
chronostrace verify --cassette <PATH> [--require-scrubbed] [--rescan] [--redact-regex <REGEX>...]
```

| Flag | Default | Description |
| --- | --- | --- |
| `-c, --cassette <PATH>` | *(required)* | Path to `.ctrace` cassette file. |
| `--require-scrubbed` | `false` | Exit `2` if `metadata.scrubbed` is `false` (recommended for CI gates). |
| `--rescan` | `false` | Re-run `chronostrace-scrub` across every node's request/response payloads, nested SSE JSON, `response_headers`, and IDs; exit `2` on any remaining hit. |
| `--redact-regex <REGEX>` | *(repeatable)* | Extra custom secret patterns evaluated during `--rescan`. |

**Exit Codes:**
- `0`: Cassette loaded cleanly and passed all requested checks.
- `1`: Operational, I/O, or DAG/integrity load failure.
- `2`: Policy failure (`--require-scrubbed` on unscrubbed cassette, or `--rescan` detected residual hits).
