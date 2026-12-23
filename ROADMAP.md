# ChronosTrace Roadmap

This roadmap reflects the real engineering state of ChronosTrace without fabricated release dates or speculative enterprise promises.

See the [50 product decisions and acceptance checks](docs/upgrade.md) for planned work and verification gaps.

## Completed (v0.1.0 + Current Hardening Initiative)

- **Core Deterministic Engine (`chronostrace-core`):** 3-tier safety-aware matching, exact 64-bit canonical JSON hashing, DAG cycle/integrity validation, atomic `O_EXCL` / `0o600` cassette writes, topological O(N) trajectory diffing with HTTP status/header comparison and forged-hash resistance.
- **Best-Effort Secret Scrubber (`chronostrace-scrub`):** Policy `1.3.0-entropy-regex-jwt-url` with `OnceLock` cached patterns, normalized key/header detection, expanded provider rules, URL credential/query redaction, whitespace-preserving entropy scanning, strict idempotency, and property tests.
- **Seeded Chaos Engine (`chronostrace-chaos`):** All 5 fault profiles (`http-429`, `service-503`, `latency`, `truncated`, `drop-field`) with `SplitMix64` mixing, per-session deterministic forks, and NaN/depth safety.
- **Protocol Proxy & MCP Wrapper (`chronostrace-proxy`):** Pure-Rust `rustls` TLS (zero OpenSSL), linear UTF-8-safe streaming SSE v2 recorder/replayer, loopback Host guard, SSRF metadata blocking, bounded session locks, MCP HTTP JSON-RPC ID rehydration, MCP `stdio` half-close draining, decoupled writers, and batch support.
- **SDKs & CI/CD:** Hardened Python (`pytest-chronostrace`) and TypeScript (`@chronostrace/test`) SDKs with `--print-bind-addr` TOCTOU elimination, dual ESM/CJS builds, SHA-pinned CI/release workflows, MSRV `1.88` gate, `cargo-deny`, CycloneDX SBOM, and clean-install verification jobs.

## Near-Term (Next Milestones)

1. **First Public Registry Release (`v0.2.0`):**
   - Run a full `workflow_dispatch` (`dry_run: true`) release validation across Linux (`x86_64`/`aarch64` musl), macOS (`x86_64`/`aarch64`), and Windows (`x86_64`).
   - Publish signed GitHub Releases, `pytest-chronostrace` wheels on PyPI (OIDC), `@chronostrace/test` + platform packages on npm (provenance), and Rust library crates on crates.io.
2. **Nightly Continuous Fuzzing:**
   - Wire `fuzz/` (`fuzz_cassette_yaml`, `fuzz_sse_parser`, `fuzz_scrubber`) into scheduled GitHub Actions Linux nightly fuzzing with regression corpus archiving.
3. **Extended Provider & MCP Coverage:**
   - Optional Google Gemini REST endpoint (`/v1beta/models/*:generateContent` / `:streamGenerateContent`) record/replay adapter if demand warrants.
   - MCP Streamable HTTP SSE (`text/event-stream` responses from `/mcp`) session-header propagation tests.

## Long-Term Considerations

- **Cassette Format v2 (only if breaking changes are required):** Separate binary/blob attachments or optional compression for multi-megabyte multimodal traces while retaining v1.0 read compatibility.
- **IDE / CI PR Comment Action:** Thin GitHub Action wrapper posting `chronostrace diff --format markdown` summaries onto pull requests.

## Explicitly Out of Scope

To keep ChronosTrace focused, fast, and maintainable, we will **not** build:

- A hosted SaaS observability dashboard or telemetry collector.
- An LLM agent orchestration framework (ChronosTrace tests frameworks such as LangGraph, CrewAI, or custom agents; it does not replace them).
- A production internet-facing API gateway or reverse proxy.
- LLM-as-a-judge semantic scoring (ChronosTrace stays 100% deterministic and offline).

## Known Limitations

- Secret scrubbing is heuristic and best-effort; it cannot guarantee 100% detection of short low-entropy or custom-encoded secrets.
- HTTP proxy handles JSON/SSE POST endpoints only (no GET SSE, WebSockets, multipart file uploads, or batch APIs).
- Chaos fault injection applies to JSON HTTP replays and MCP `stdio` frames; recorded SSE streams replay verbatim.
- `mcp-wrap` handles one stdio session per process; multi-client MCP HTTP tests should use `chronostrace replay` with `X-ChronosTrace-Session`.
