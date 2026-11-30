# MCP Integration Guide (`stdio` and Streamable HTTP)

ChronosTrace supports Model Context Protocol (MCP) JSON-RPC 2.0 workflows over both `stdio` (`chronostrace mcp-wrap`) and HTTP (`POST /mcp` and `POST /mcp/call` on `chronostrace replay`).

## 1. MCP `stdio` Recording & Replay (`mcp-wrap`)

### Record a Live MCP Server

```bash
chronostrace mcp-wrap \
  --mode record \
  --cassette mcp-tools.ctrace \
  -- python path/to/my_mcp_server.py
```

Key protocol guarantees in `record` mode:

- **Request-order DAG chaining:** Nodes are chained in the order the host issued requests, even if the child MCP server replies out of order.
- **Bidirectional deadlock freedom:** `child_stdin` and `host_stdout` run on dedicated writer tasks so slow consumers never deadlock the relay loop.
- **Half-close draining:** When the host closes `stdin` after piping requests, `mcp-wrap` closes `child_stdin` and continues draining in-flight responses from the child until all pending IDs complete (or the child exits).
- **JSON-RPC `id` normalization:** Root JSON-RPC `id` fields are stripped before hashing/storing and rehydrated with the caller's request `id` on replay. Nested `id` fields inside tool arguments (e.g., `params.arguments.id`) are **preserved** so entity IDs are never silently ignored.
- **Batch arrays:** JSON-RPC 2.0 batch arrays are supported on replay, skipping notifications cleanly.
- **Clean subprocess teardown:** Child processes are configured with `kill_on_drop(true)` and reaped even if cassette persistence fails.

### Replay Offline

```bash
chronostrace mcp-wrap \
  --mode replay \
  --cassette mcp-tools.ctrace \
  --simulate-latency
```

- Unmatched requests return JSON-RPC error code `-32004`.
- Requests with `id: null` or missing `method` are rejected safely without crashing.
- Any mutation to MCP tool arguments fails closed (non-exact fuzzy matching is disabled for `McpToolCall`).

### Inject Chaos into MCP Tool Calls

```bash
chronostrace mcp-wrap \
  --mode replay \
  --cassette mcp-tools.ctrace \
  --chaos-profile service-503 \
  --chaos-probability 1.0 \
  --chaos-seed 42
```

Injected `http-429` and `service-503` faults surface as MCP tool error frames (`result.isError: true`) while preserving the active DAG parent pointer so retries still align against the same recorded node.

## 2. MCP over Streamable HTTP (`/mcp` and `/mcp/call`)

`chronostrace replay` exposes both `POST /mcp` and `POST /mcp/call`:

- Strips volatile root JSON-RPC `id` before matching and rehydrates the caller's `id` in the replayed JSON response.
- Forwards and replays `mcp-session-id` (and forwards `mcp-protocol-version` and `accept` in record mode).
- Supports empty `202 Accepted` and `204 No Content` MCP notification acknowledgements.
- Uses `X-ChronosTrace-Session` (if sent) to isolate concurrent client trajectories.

## 3. Using `McpStdioTestClient` in TypeScript

```ts
import { McpStdioTestClient } from "@chronostrace/test";

const client = new McpStdioTestClient({
  cassette: "mcp-tools.ctrace",
  chaosProfile: "service-503",
  chaosProbability: 1.0,
  chaosSeed: 42,
});
await client.start();
try {
  const res = await client.callTool("verify_order", { order_id: "ORD-900" });
  console.log(res);
} finally {
  await client.close();
}
```
