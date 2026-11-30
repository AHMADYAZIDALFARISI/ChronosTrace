# ChronosTrace Architecture

ChronosTrace separates its deterministic core engine from transport adapters, CLI presentation, and language-specific test harnesses.

```mermaid
flowchart TB
    CLI["chronostrace-cli\n(clap CLI, diff renderers, verify)"]
    PY["sdks/python\n(pytest-chronostrace)"]
    TS["sdks/typescript\n(@chronostrace/test)"]

    PROXY["chronostrace-proxy\n(Axum HTTP + SSE v2 + MCP stdio)"]
    CORE["chronostrace-core\n(Cassette DAG, 3-Tier Matcher, Diff)"]
    SCRUB["chronostrace-scrub\n(Regex + Entropy + Headers)"]
    CHAOS["chronostrace-chaos\n(SplitMix64 + Xorshift64*)"]

    PY --> CLI
    TS --> CLI
    CLI --> PROXY
    CLI --> CORE
    CLI --> SCRUB
    CLI --> CHAOS
    PROXY --> CORE
    PROXY --> SCRUB
    PROXY --> CHAOS
```

## Workspace Crate Boundaries

1. **`chronostrace-core`** (`crates/chronostrace-core/`)
   - Zero network or async runtime dependencies.
   - Owns the `.ctrace` v1.0 data model (`Cassette`, `CassetteMetadata`, `TraceNode`, `InteractionKind`), atomic persistence (`save_to_file` with `O_EXCL`/`0o600`), strict load validation (`load_from_file` with 64 MiB limit, regular-file check, DAG acyclicity, `exact_request_hash` integrity check, and `safety_critical_hash` refresh).
   - Owns exact 64-bit JSON canonicalization (`canonicalize_json`, `sha256_canonical_json`), safety-critical extraction (`compute_safety_critical_hash`), 64-bit FNV-1a 3-word shingle SimHash (`simhash.rs`), 3-tier matching (`match_request`), and topological O(N) graph diffing (`diff.rs`).
2. **`chronostrace-scrub`** (`crates/chronostrace-scrub/`)
   - Zero network dependencies.
   - Owns best-effort credential redaction (`SecretScrubber`, policy `1.3.0-entropy-regex-jwt-url`) over JSON trees, HTTP header maps, URLs, and arbitrary strings using `OnceLock`-cached regexes, normalized key names, and whitespace-preserving Shannon entropy filtering (`>= 32` chars, `>= 4.25` bits/char).
3. **`chronostrace-chaos`** (`crates/chronostrace-chaos/`)
   - Zero network dependencies.
   - Owns deterministic fault injection (`ChaosEngine`, `ChaosProfile`, `FaultKind`, `ChaosOutcome`) with `SplitMix64` seed mixing, per-session PRNG forks (`fork_for_session`), NaN-safe probability handling, and bounded JSON recursion.
4. **`chronostrace-proxy`** (`crates/chronostrace-proxy/`)
   - Owns the loopback Axum HTTP server (`build_router`, `build_router_with_options`), pure-Rust `reqwest` (`rustls-tls`) record forwarding, SSRF-hardened `UpstreamTarget`, weak-ref auto-pruning `SessionLocks` (capped at `4,096` tracked sessions), linear UTF-8-safe `SseParser` (`http_record.rs`), and bidirectional MCP JSON-RPC 2.0 `stdio` wrapper (`mcp_stdio.rs`).
5. **`chronostrace-cli`** (`crates/chronostrace-cli/`)
   - Single binary entry point (`chronostrace`) wiring `replay`, `mcp-wrap`, `diff`, and `verify`, loopback bind guard (`--allow-non-loopback`), `--print-bind-addr`, and ANSI/Markdown-sanitized diff output (`diff_render.rs`).

## Key Design Decisions

- **Pure-Rust TLS (`rustls`):** Eliminates `openssl-sys` and `native-tls` so Linux static `musl` binaries and cross-platform wheels build cleanly without host OpenSSL headers. See [ADR-001](./architecture/adr-001-rustls-tls.md).
- **Additive Cassette Evolution:** `.ctrace` v1.0 stays backwards-compatible with v0.1.0 files while enforcing stronger load-time integrity checks. See [ADR-002](./architecture/adr-002-cassette-evolution.md).
- **Concurrency Model:** HTTP sessions identified by `X-ChronosTrace-Session` serialize per-session turns via `Weak`-referenced async mutexes inside `SessionLocks` while distinct sessions execute concurrently with isolated parent pointers and forked deterministic `ChaosEngine` streams.
- **Process Lifecycle Safety:** `mcp-wrap` separates `child_stdin` and `host_stdout` into dedicated bounded writer tasks to eliminate bidirectional pipe deadlocks, drains in-flight responses cleanly on piped host EOF, and reaps child processes even on persistence errors.
