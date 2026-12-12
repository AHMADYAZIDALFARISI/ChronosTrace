# `.ctrace` Cassette Format Specification (v1.0)

ChronosTrace cassettes are UTF-8 YAML (or valid JSON, as a YAML subset) files validated against [`schemas/ctrace-v1.schema.json`](../schemas/ctrace-v1.schema.json) (JSON Schema Draft 2020-12).

Hexadecimal digest fields accept upper- and lowercase ASCII. Replay and trajectory diff compare their values independent of case. Payload text, tool names and node IDs retain their original case.

## Top-Level Structure

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `version` | `string` | Yes | Format constant `"1.0"`. Rejected if any other value is present. |
| `cassette_id` | `string` | Yes | Non-empty identifier for the recorded workflow. |
| `metadata` | `object` | Yes | Creation timestamp, matching threshold, and scrub provenance. |
| `nodes` | `array<TraceNode>` | Yes | Directed Acyclic Graph (DAG) of recorded interactions (max `100,000` nodes). |

### `metadata`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `created_at` | `string` (ISO-8601 UTC) | Yes | Cassette creation timestamp (e.g. `2026-01-01T00:00:00Z`). |
| `similarity_threshold` | `number` | Yes | Finite SimHash threshold in `[0.5, 1.0]` (default `0.85`). |
| `scrubbed` | `boolean` | Yes | `true` only when `SecretScrubber` ran before persistence. Synthetic builders emit `false`. |
| `scrubber_policy_version` | `string` | No | Policy version string (currently `1.3.0-entropy-regex-jwt-url`, or `none`/`unverified`). |
| `redaction_count` | `integer >= 0` | No | Cumulative count of redactions applied when saving. |

### `nodes[]` (`TraceNode`)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `node_id` | `string` | Yes | Unique non-empty identifier within the cassette (`node_NNNN_<hash8>`). |
| `parent_id` | `string \| null` | Yes | Previous node ID in the trajectory, or `null` for root interactions. Must reference an existing node and must not form cycles. |
| `kind` | `enum` | Yes | `"LlmCompletion"`, `"McpToolCall"`, or `"HttpToolCall"`. |
| `exact_request_hash` | `string` (`^[0-9a-fA-F]{64}$`) | Yes | SHA-256 hex digest of canonicalized `request_payload`. Verified against `request_payload` on load. |
| `prompt_simhash` | `string` (`^[0-9a-fA-F]{16}$`) | Yes | 64-bit FNV-1a 3-word shingle SimHash hex digest of normalized prompt text. |
| `structural_tool_hash` | `string` (`^[0-9a-fA-F]{64}$`) | Yes | SHA-256 hex digest of tool schemas (LLM) or `{method, tool/params}` structure (MCP). |
| `safety_critical_hash` | `string` (`^[0-9a-fA-F]{64}$`) | No | SHA-256 hex digest of extracted safety-critical values. Recomputed unconditionally in memory on load. |
| `request_payload` | `object` | Yes | Scrubbed JSON request payload (root JSON-RPC `id` stripped for MCP). |
| `response_payload` | `any JSON` | Yes | Scrubbed JSON response body, plain string (for non-JSON HTTP errors), or `_chronostrace_sse` object (for recorded SSE streams). |
| `response_status` | `integer (100..=599) \| null` | No | Captured HTTP status code. Omitted when absent (legacy v0.1.0 `null` accepted); omitted/null replays as `200`. |
| `response_headers` | `object<string,string> \| null` | No | Scrubbed allowlisted response headers (`content-type`, `retry-after`, `x-request-id`, `mcp-session-id`). Omitted when absent. |
| `recorded_latency_ms` | `integer >= 0` | Yes | Observed upstream/child latency in milliseconds at record time. |

## SSE Stream Encoding (`_chronostrace_sse`)

HTTP `text/event-stream` responses are persisted inside `response_payload` under `_chronostrace_sse`:

- **Version 2 (current):**
  ```yaml
  response_payload:
    _chronostrace_sse:
      version: 2
      events:
        - event: message
          id: "1"
          data: '{"choices":[{"delta":{"content":"Approved"}}]}'
        - data: "[DONE]"
  ```
- **Version 1 (legacy replay compatibility):** Bare `chunks: [string, ...]` arrays continue replaying as data-only SSE events.

## Persistence & Load-Time Integrity Rules

- **Atomic writes (`save_to_file`):** Refuses symlink targets, creates a unique temporary file with `O_EXCL` (`create_new(true)`) and `0o600` permissions on Unix, flushes and syncs to disk, then atomically renames over the destination.
- **Strict loading (`load_from_file`):** Enforces regular-file check, 64 MiB maximum file size, `100,000` node cap, `version == "1.0"`, finite threshold in `[0.5, 1.0]`, hex hash syntax, HTTP status bounds, acyclic DAG validation, and `exact_request_hash` recomputation against `request_payload`.
- **Schema validation:** Validate any `.ctrace` file locally via:
  ```bash
  python3 scripts/validate_schema.py path/to/cassette.ctrace
  ```
