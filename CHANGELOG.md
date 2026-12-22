# Changelog

All notable changes to ChronosTrace are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - Release candidate

### Added
- Multi-agent folder comparison with bounded worker count, a terminal viewer and an optional Tk desktop interface.
- Exact-only provider routes for Gemini JSON and SSE, plus Ollama non-streaming chat and generation. The proxy reserves the top-level key `_chronostrace_body`.
- Offline regression checks with optional strict wording and step/total latency budgets, terminal, JSON and standalone HTML reports, and Python and TypeScript helpers.

### Fixed
- Raised the serde_json dependency floor to 1.0.157 following the dependency audit.
- Keep the Python virtual environment directory when resolving the bundled CLI via a symlinked interpreter.
- Restrict fuzzy LLM replay and prompt reconciliation to paired text edits. Structural changes such as message roles and model selection now require a new recording. Existing cassette files remain readable.

## [0.2.0] - 2026-11-30

### Security
- Replaced `reqwest` default `native-tls` / OpenSSL stack with pure-Rust `rustls-tls` (`default-features = false`) and added `deny.toml` bans for `openssl-sys` and `native-tls`.
- Enforced loopback-only `--bind` by default on `chronostrace replay` (requiring explicit `--allow-non-loopback` to expose non-loopback sockets) and added loopback `Host`-header DNS-rebinding defense plus a 32 MiB request body cap.
- Hardened `--upstream` URL validation in record mode to block cloud metadata endpoints (`169.254.169.254`, `100.100.100.200`, `fd00:ec2::254`, `metadata.google.internal`), embedded credentials, queries, and fragments, with bounded connect/read timeouts and 32 MiB response size limits.
- Hardened cassette persistence (`save_to_file`) with `O_EXCL` (`create_new`), `0o600` file permissions on Unix, non-colliding temporary names, symlink refusal, and `load_from_file` limits (64 MiB max file size, regular-file check, `exact_request_hash` integrity verification, unconditional `safety_critical_hash` refresh).
- Upgraded `chronostrace-scrub` (`1.3.0-entropy-regex-jwt-url`) with `OnceLock` compiled regex caching, `camelCase`/`kebab-case` key normalization, expanded provider patterns (Stripe, GitHub fine-grained, AWS `ASIA`, Google `AIza`, Slack, HuggingFace, GitLab, PyPI, npm, `Basic` auth, PGP/PEM blocks, URL userinfo and sensitive query params), whitespace-preserving entropy scanning, `[REDACTED_...]:secret` bypass fix, strict idempotency, and response header/text-error/SSE field scrubbing.
- Added `--require-scrubbed` to `chronostrace verify`, expanded `--rescan` to inspect nested SSE JSON, `response_headers`, and IDs, and re-scrubbed legacy unscrubbed cassettes on record-append.
- Sanitized ANSI escape sequences and Markdown table delimiters in `chronostrace diff` terminal and Markdown renderers.
- Pinned all GitHub Actions workflows to verified commit SHAs with least-privilege permissions and removed unsafe `${{ github.ref_name }}` shell interpolation.

### Fixed
- **Core Matching & Diff:** Fixed `canonicalize_json` to preserve exact 64-bit integers (`i64`/`u64`) without lossy `f64` rounding; prevented `McpToolCall` `Null` structural wildcard fallback; scoped JSON-RPC `id` stripping to root envelope only; expanded safety-critical extraction (booleans, URLs, emails, paths, SQL clauses, currencies); added `< 5` token guard against short-prompt SimHash collisions; implemented topological DAG sorting and O(N) fingerprint indexing in `diff_cassettes` (cutting 1,000-node flat-cassette diff time from >60 s to ~65 ms); added HTTP status/header diffing and anti-forging hash recomputation.
- **SSE & HTTP Proxy:** Replaced quadratic `SseParser` with a linear byte-level UTF-8-safe incremental parser (WHATWG `\r`/`\r\n`/`\n` + BOM, 16 MiB cap), prevented CRLF smuggling in SSE serialization, added client-disconnect cancellation and mid-stream error propagation, fixed cancellation-safe `LatencySpike` parent advancement, added `SessionLocks` weak-ref pruning and bounded FIFO session eviction, fixed MCP HTTP JSON-RPC `id` rehydration and `202`/`204` empty responses, and extracted Anthropic `system` and OpenAI Responses `instructions` prompts.
- **MCP `stdio` Wrapper:** Fixed piped `HostEof` half-close draining of in-flight child responses, decoupled child/host writers to prevent stdin/stdout deadlocks, preserved parent pointer on injected chaos errors, rejected `id: null` and missing `method` in offline replay, added JSON-RPC batch array support, fixed clean child exit with open stdin, and fixed Windows `python3` Store-alias detection in integration tests.
- **Chaos Engine:** Added SplitMix64 seed mixing, `fork_for_session` per-session deterministic chaos streams, NaN-safe probability/keep-ratio guards, and bounded JSON recursion depth.
- **Cassette Schema:** Omitted `None` optional fields (`response_status`, `response_headers`) on serialization and widened `schemas/ctrace-v1.schema.json` to accept legacy v0.1.0 `null` fields cleanly.
- **SDKs & Release Pipeline:** Eliminated ephemeral-port TOCTOU via `--bind 127.0.0.1:0 --print-bind-addr` and added bounded `stderr` draining in both Python and TypeScript SDKs; added `py.typed`, `__init__.py`, and `chronostrace` fixture in Python; fixed CJS/ESM dual builds (`exports`, `--shims`), `anthropicBaseUrl`, `CassetteBuilder` `scrubbed: false`, `diffCassettes` exit-code handling, and cross-platform `npm ci` lockfile in TypeScript; fixed retired `macos-13` runners, npm Linux `libc` exclusion, `optionalDependencies` sync, SBOM generation, and clean-install verification in `release.yml`.

### Changed
- Updated declared workspace Rust MSRV from `1.78` to `1.88` to match actual `Cargo.lock` dependency requirements, and added an automated MSRV `1.88` check job in CI.
- Migrated all documentation, comments, and governance guides to English with structured guides, ADRs, fixtures, and reproducible release benchmarks.

## [0.1.0] - 2026-11-01

### Added
- Deterministic 3-tier DAG matching engine with `safety_critical_hash` enforcement in `chronostrace-core`.
- Atomic `.ctrace` cassette persistence and cycle-free DAG validation.
- Seeded chaos fault-injection engine (`Http429RateLimit`, `ServiceUnavailable503`, `LatencySpike`, `TruncatedJsonPayload`, `DropSchemaField`) in `chronostrace-chaos`.
- Regex and Shannon-entropy secret scrubbing pipeline with metadata policy tracking in `chronostrace-scrub`.
- HTTP record/replay proxy (with SSE support) and bidirectional MCP `stdio` JSON-RPC 2.0 wrapper (`chronostrace mcp-wrap`) in `chronostrace-proxy`.
- Unified CLI (`replay`, `mcp-wrap`, `diff`, `verify`) in `chronostrace-cli`.
- Python `pytest-chronostrace` plugin and TypeScript `@chronostrace/test` SDK.
