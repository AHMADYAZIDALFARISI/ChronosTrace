# Seeded Chaos Engineering Guide

ChronosTrace includes a deterministic fault-injection engine (`chronostrace-chaos`) available uniformly across HTTP replay (`chronostrace replay`), MCP `stdio` replay (`chronostrace mcp-wrap`), the Python `pytest` plugin, and the TypeScript SDK.

## Fault Profiles

| `--chaos-profile` | Extra Flags | HTTP Replay Behavior | MCP `stdio` Behavior |
| --- | --- | --- | --- |
| `http-429` | *(none)* | Returns HTTP `429 Too Many Requests` with `Retry-After` header and rate-limit JSON error body. Preserves DAG parent pointer for retries. | Returns an MCP tool error frame (`result.isError: true`) preserving DAG parent pointer. |
| `service-503` | *(none)* | Returns HTTP `503 Service Unavailable` JSON error body. Preserves DAG parent pointer. | Returns an MCP tool error frame (`result.isError: true`) preserving DAG parent pointer. |
| `latency` | `--chaos-delay-ms <MS>` (default `500`) | Sleeps `delay_ms` before returning payload. Parent pointer advances **only after** the delay completes (cancellation-safe). | Sleeps `delay_ms` (capped at 60 s) before writing response frame. |
| `truncated` | `--chaos-keep-ratio <FLOAT>` (`0.1`–`0.9`, default `0.5`) | Serializes JSON response and truncates at a valid UTF-8 character boundary to test malformed-response handling. | Returns truncated payload frame. |
| `drop-field` | `--chaos-field <NAME>` (required) | Recursively deletes all JSON object keys matching `<NAME>` (bounded recursion depth) to test schema-drift handling. | Removes `<NAME>` recursively from the MCP JSON response. |

## Determinism & Per-Session Isolation

- **Seed mixing:** Seeds are mixed via `SplitMix64` into an `Xorshift64*` PRNG so low sequential seeds (`0`, `1`, `2`, `42`) exhibit independent fault streams.
- **Per-session forks:** When HTTP clients send `X-ChronosTrace-Session: <id>`, ChronosTrace derives an independent deterministic `ChaosEngine` fork (`fork_for_session`) per session so parallel tests never perturb each other's fault sequence.
- **Fail-safe invalid floats:** `NaN` probability fails safe (never injects); out-of-range probabilities clamp cleanly to `[0.0, 1.0]`.
- **SSE streams:** Recorded `text/event-stream` responses explicitly bypass chaos injection and replay recorded events verbatim.

## CLI Examples

```bash
# Deterministic 50% rate-limit storm on HTTP replay
chronostrace replay --cassette refund.ctrace \
  --chaos-profile http-429 --chaos-probability 0.5 --chaos-seed 42

# Deterministic 250 ms latency spike
chronostrace replay --cassette refund.ctrace \
  --chaos-profile latency --chaos-probability 1.0 --chaos-delay-ms 250 --chaos-seed 7

# Drop a required JSON response field to test defensive parsing
chronostrace replay --cassette refund.ctrace \
  --chaos-profile drop-field --chaos-probability 1.0 --chaos-field tool_calls
```
