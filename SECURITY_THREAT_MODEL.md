# ChronosTrace Threat Model

This document describes the trust boundaries, adversary model, implemented security controls, and honest residual risks for ChronosTrace. For the concrete code-level audit and remediation log, see [`docs/security/SECURITY_REVIEW.md`](./docs/security/SECURITY_REVIEW.md).

## 1. Trust Boundaries

1. **Test Process <-> Local Proxy (`127.0.0.1` HTTP / `stdio` pipes):**
   - Local developer machines and CI runners communicate with `chronostrace replay` over loopback HTTP and `chronostrace mcp-wrap` over `stdin`/`stdout` pipes.
   - Untrusted browser tabs running on the same workstation can attempt DNS rebinding or cross-origin requests against localhost ports.
2. **Record Proxy <-> Upstream LLM/MCP Endpoints:**
   - In `--mode record`, the proxy forwards requests to a user-supplied `--upstream` URL and parses untrusted HTTP headers, JSON payloads, text error bodies, and Server-Sent Events (SSE) streams.
3. **ChronosTrace <-> `.ctrace` Cassettes in Version Control:**
   - `.ctrace` files are typically committed into Git repositories (including public repositories). Any unredacted credential, cookie, or token persisted to disk becomes a permanent leak.
   - Conversely, `.ctrace` files checked out from untrusted pull requests are untrusted YAML/JSON inputs parsed by `chronostrace-core`, `chronostrace diff`, and `chronostrace verify`.
4. **MCP Wrapper <-> Child Subprocess:**
   - `chronostrace mcp-wrap --mode record|passthrough -- <cmd>` executes a caller-specified subprocess and consumes arbitrary line-delimited JSON-RPC 2.0 frames from its `stdout`.
5. **CI/CD & Artifact Distribution:**
   - Build workflows produce release binaries, Python wheels, and npm packages that downstream engineers execute in CI and local environments.

## 2. Implemented Security Controls

| Threat Class | Control Implemented | Component |
| --- | --- | --- |
| **Credential leakage into Git cassettes** | Best-effort `SecretScrubber` (`1.3.0-entropy-regex-jwt-url`): normalized sensitive key/header matching (preserving LLM token usage counters), provider token regexes (OpenAI, Anthropic, GitHub classic & fine-grained, AWS `AKIA`/`ASIA`, Google `AIza`, Stripe, Slack, HuggingFace, GitLab, PyPI, npm, JWT, `Basic`/`Bearer`, PEM/PGP blocks, URL userinfo & sensitive query params), Shannon entropy filter (`>= 32` chars, `>= 4.25` bits/char), repeatable `--redact-regex`, text-error & SSE field scrubbing, and re-scrubbing legacy unscrubbed cassettes on append. | `chronostrace-scrub`, `chronostrace-proxy`, `chronostrace-cli` |
| **Replay bypass on safety-critical values** | Tier-2 `safety_critical_hash` enforces exact matching over normalized safety keys, booleans, numbers/amounts, IDs, URLs, emails, paths, SQL clauses, and currencies before Tier-3 SimHash can match. `McpToolCall` forbids `Null` structural wildcard fallback and requires exact tool arguments. Prompts with `< 5` normalized tokens require exact matching. | `chronostrace-core` |
| **Forged cassette hashes & hostile YAML** | `Cassette::load_from_file` enforces 64 MiB max file size, regular-file check, `version == "1.0"`, finite threshold in `[0.5, 1.0]`, hex hash formats, valid HTTP status (`100..=599`), acyclic DAG validation, `exact_request_hash` integrity verification, and unconditional `safety_critical_hash` recomputation. `diff_cassettes` recomputes request/safety hashes directly from payloads. | `chronostrace-core` |
| **Local socket exposure & DNS rebinding** | `replay` refuses non-loopback `--bind` without `--allow-non-loopback`, enforces loopback `Host`-header filtering, and caps incoming JSON bodies at 32 MiB. | `chronostrace-proxy`, `chronostrace-cli` |
| **SSRF & hostile upstream responses** | `--upstream` blocks cloud metadata IPs/hosts (`169.254.169.254`, `100.100.100.200`, `fd00:ec2::254`, `metadata.google.internal`), embedded credentials, queries, fragments, and HTTP redirects; enforces 10 s connect / 60 s read timeouts, 32 MiB body cap, 16 MiB SSE line buffer cap, and strict safe response header allowlists during both record and replay. | `chronostrace-proxy` |
| **Symlink / temp-file clobbering** | Atomic `save_to_file` refuses symlink targets, creates unique temp files with `O_EXCL` (`create_new(true)`), `0o600` permissions on Unix, fsyncs, and renames. | `chronostrace-core`, `@chronostrace/test` |
| **Terminal / PR Markdown injection** | `diff` strips ANSI/control escape sequences in terminal mode and escapes Markdown table delimiters/controls in Markdown mode. | `chronostrace-cli` |
| **Supply chain & OpenSSL breakage** | Pure-Rust `rustls-tls` (`deny.toml` bans `openssl-sys`/`native-tls`), SHA-pinned GitHub Actions with least-privilege permissions, `cargo-deny` CI job, OIDC Trusted Publishing, CycloneDX SBOM, and SLSA build provenance attestations. | `Cargo.toml`, `deny.toml`, `.github/workflows/` |

## 3. Residual Risks & Out-of-Scope Threats

- **Best-effort secret scrubbing is NOT 100% coverage:** Short, low-entropy secrets (e.g., 8-character passwords inside free-form prose), secrets split across multiple messages/chunks, or custom-encoded secrets may evade detection. Always record with disposable test credentials, run `chronostrace verify --require-scrubbed --rescan`, and inspect diffs before committing cassettes.
- **No authentication on loopback proxy:** Any process on the local machine that can connect to the bound loopback port can query the proxy during a test run. Do not expose `chronostrace replay` to untrusted networks (`--allow-non-loopback` should only be used inside isolated containers/test networks).
- **Subprocess trust in `mcp-wrap`:** The child command passed after `--` executes with the caller's OS privileges. Only wrap trusted MCP server commands.
- **HTTP upstream SSRF to private LANs:** In `--mode record`, private RFC 1918/loopback targets (such as `http://127.0.0.1:8000` for local Ollama/vLLM or mock test servers) are intentionally permitted because local LLM recording is a primary workflow; only cloud metadata endpoints and malformed URLs are blocked unconditionally.
