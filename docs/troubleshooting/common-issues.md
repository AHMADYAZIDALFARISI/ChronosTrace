# Troubleshooting & Common Issues

## 1. HTTP `412 Precondition Failed` (`CHRONOSTRACE_REPLAY_MISS`)

Replay failed closed because no recorded node matched the incoming request at the active DAG parent.

- **Cause A — Safety-critical value changed:** A numeric literal, amount, order/user ID, URL, email, file path, SQL clause, currency, or boolean differed from the recording. Tier-3 SimHash never overrides `safety_critical_hash`. Update the cassette if the change is intentional.
- **Cause B — Short prompt (`< 5` normalized tokens):** Prompts with fewer than 5 normalized tokens require exact canonical matches to avoid SimHash collisions.
- **Cause C — Parallel tests sharing one proxy without session isolation:** Send a distinct `X-ChronosTrace-Session: <unique-id>` header per concurrent test so each client tracks its own DAG parent pointer.
- **Cause D — MCP tool argument changed:** `McpToolCall` requires exact tool arguments; any argument mutation returns a miss (HTTP `412` or JSON-RPC `-32004`).

## 2. HTTP `403 Forbidden` on `chronostrace replay`

- **Cause:** The request carried a non-loopback `Host` header (DNS-rebinding protection).
- **Fix:** Connect via `127.0.0.1`, `localhost`, or `[::1]`. If intentionally running inside a container network behind a non-loopback hostname, start the proxy with `--bind 0.0.0.0:<PORT> --allow-non-loopback`.

## 3. `Refusing to bind non-loopback address` on Startup

- **Cause:** `chronostrace replay` refuses non-loopback `--bind` addresses by default to prevent accidental LAN exposure of unauthenticated local test proxies.
- **Fix:** Bind to `127.0.0.1:8787` (or `127.0.0.1:0 --print-bind-addr`), or opt in explicitly with `--allow-non-loopback` inside an isolated container/CI network.

## 4. `Invalid --upstream URL` in Record Mode

- **Cause:** `--upstream` blocks cloud metadata endpoints (`169.254.169.254`, `100.100.100.200`, `fd00:ec2::254`, `metadata.google.internal`), embedded credentials (`user:pass@host`), query strings, and fragments.
- **Fix:** Pass a clean base URL such as `https://api.openai.com` or `http://127.0.0.1:8000` and supply API keys via standard request headers (`Authorization`, `x-api-key`).

## 5. `Invalid DAG structure` or `exact_request_hash mismatch` on Load

- **Cause:** A `.ctrace` file was edited manually without recomputing `exact_request_hash`, exceeds `64 MiB`, contains a parent cycle, or has a corrupted field.
- **Fix:** Re-record the cassette, rebuild it via `CassetteBuilder` / `Cassette::record_node`, or validate structure using `python3 scripts/validate_schema.py <file>`.

## 6. `chronostrace verify --require-scrubbed` Exits Non-Zero

- **Cause:** `metadata.scrubbed` is `false` (for example, cassettes synthesized by TypeScript `CassetteBuilder` or legacy unscrubbed files), or `--rescan` detected a remaining secret pattern / high-entropy token.
- **Fix:** Re-record through `chronostrace` (which runs `chronostrace-scrub` automatically) or inspect and redact the flagged node/field before committing.

## 7. Windows Store `python3` Alias Errors

- **Cause:** On Windows, Microsoft's `AppData\Local\Microsoft\WindowsApps\python3.exe` stub exits with code `9009` if Python wasn't installed from the Store.
- **Fix:** Use `python` or `py`, or disable the App Execution Alias in Windows Settings. ChronosTrace's integration tests automatically verify `python3 --version` succeeds before selecting it and fall back to `python` / `py`.
