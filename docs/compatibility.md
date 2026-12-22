# Compatibility & Support Policy

## Runtime & Toolchain Requirements

| Component | Minimum Supported Version | Verified Matrix |
| --- | --- | --- |
| **Rust (Workspace & CLI)** | **MSRV 1.88** (Edition 2021) | Rust `1.88.0` (CI MSRV check) and current stable on Linux, macOS, Windows |
| **Python SDK (`pytest-chronostrace`)** | **Python 3.10+**, `pytest >= 7.4` | Python `3.10`, `3.11`, `3.12` (CI Linux matrix + local Windows 3.11 venv & wheel install) |
| **TypeScript SDK (`@chronostrace/test`)** | **Node.js 20.0+**, ESM & CommonJS | Node.js `20.x`, `22.x` (CI Linux matrix + local Windows Node `24.x` ESM/CJS & Vitest) |
| **Cassette Schema** | `.ctrace` **v1.0** | Backwards-compatible with v0.1.0 cassettes (including legacy `null` optional fields & SSE v1 chunks) |

> **MSRV Note:** Prior documentation listed Rust `1.78`, which drifted behind transitive dependencies in `Cargo.lock` (`icu_*` / `encoding_rs`). The workspace `rust-version` is pinned to `1.88` and enforced by the `msrv-check` CI job.

## Operating System & Architecture Targets

| Target Triple | Distribution Artifact | Verification Status |
| --- | --- | --- |
| `x86_64-unknown-linux-musl` | Static CLI `.tar.gz`, npm `@chronostrace/cli-linux-x64-musl` (glibc + musl) | CI-configured (`ubuntu-latest`, `cargo-zigbuild`, pure-Rust `rustls`) |
| `aarch64-unknown-linux-musl` | Static CLI `.tar.gz`, npm `@chronostrace/cli-linux-arm64-musl` | CI-configured (`ubuntu-latest`, `cargo-zigbuild`, pure-Rust `rustls`) |
| `x86_64-apple-darwin` | CLI `.tar.gz`, npm `@chronostrace/cli-darwin-x64`, macOS wheel | CI-configured (cross-compiled on `macos-15`) |
| `aarch64-apple-darwin` | CLI `.tar.gz`, npm `@chronostrace/cli-darwin-arm64`, macOS wheel | CI-configured (`macos-15`) |
| `x86_64-pc-windows-msvc` | CLI `.zip`, npm `@chronostrace/cli-win32-x64-msvc`, Windows wheel | **Locally verified** (Windows 11 `x86_64`) + CI (`windows-latest`) |

## Supported HTTP & MCP Protocol Surfaces

- **HTTP POST Routes:** `/v1/chat/completions`, `/v1/messages`, `/v1/responses`, `/mcp/call`, `/mcp`.
- **HTTP Content Types:** `application/json` (and `+json` structured suffixes), `text/event-stream` (SSE recording & replay), plain-text non-2xx error bodies, and empty `202`/`204` MCP acknowledgements.
- **MCP `stdio`:** JSON-RPC 2.0 single requests, notifications, batch arrays, and out-of-order server responses over newline-delimited `stdin`/`stdout`.
- **Unsupported Surfaces:** GET SSE endpoints, WebSockets, multipart file uploads, OpenAI Batch APIs, and HTTP/3.

## Semantic Versioning & Compatibility Policy

- While on `0.x`, public Rust crate APIs and CLI flags preserve backwards compatibility where feasible; breaking CLI or `.ctrace` schema changes require an explicit migration note in [`CHANGELOG.md`](../CHANGELOG.md).
- Legacy v0.1.0 cassettes (omitting `safety_critical_hash`, containing `response_status: null`, or storing SSE v1 `chunks`) remain readable by v1.0 loaders.

## Additional provider routes (source builds)

| Provider | Allowed POST target | Requirement |
| --- | --- | --- |
| Gemini | `/v1beta/models/{model}:generateContent` | Use the `x-goog-api-key` request header, never query credentials |
| Gemini SSE | `/v1beta/models/{model}:streamGenerateContent?alt=sse` | Only this exact query is accepted |
| Ollama | `/api/chat`, `/api/generate` | Explicit JSON `"stream":false` required. NDJSON is unsupported |

Use a separate process, upstream and cassette per provider. For example, start a local Ollama recording with:

```sh
chronostrace replay --mode record --upstream http://127.0.0.1:11434 --cassette local.ctrace
```

In another terminal, replace the model with one available locally and run:

```sh
curl -sS http://127.0.0.1:8787/api/chat -H 'Content-Type: application/json' \
  -d '{"model":"local","stream":false,"messages":[{"role":"user","content":"Hello"}]}'
```

Stop recording with Ctrl+C. Run `chronostrace replay --cassette local.ctrace` and repeat the same request offline. For Gemini use the base URL `https://generativelanguage.googleapis.com` during recording. Only use trusted upstreams and disposable test credentials. Additional query parameters are rejected.

The provider envelope records the route and scrubbed body for exact comparison. The upstream receives the original body. The top-level key `_chronostrace_body` is reserved by the proxy. Existing OpenAI-compatible endpoints keep their original matching behavior for text edits. These adapters are tested with local fixtures. Model quality, live provider availability and SDK-specific authentication flows are outside those tests.
