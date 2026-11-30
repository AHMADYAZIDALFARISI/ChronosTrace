# ChronosTrace — Initial Engineering Assessment (Phase Zero Baseline)

**Assessment Date:** 2026-11-30  
**Repository:** `https://github.com/AHMADYAZIDALFARISI/ChronosTrace`  
**Evaluated Commit:** `a05d571a940cfd518858ba95985d96c4bd8c7032` (`master`, tag `v0.1.0`)  
**Remote Context:** Unmerged branch `origin/remediation/audit-hardening-v0.1` (`48a126e`) exists on origin; all findings below were independently verified against `master` (`a05d571`).  
**Evaluation Environment:** Windows 11 (`10.0.26200`), AMD Ryzen 3 7320U (4C/8T), `rustc 1.100.0`, `cargo 1.100.0`, `Python 3.11.9`, `Node v24.20.0`, `npm 11.19.0`, `gh 2.102.0`.

---

## 1. Executive Summary

ChronosTrace has a coherent, differentiated technical identity: a Rust-backed deterministic VCR replay engine, graph-aware trajectory diffing tool, seeded chaos injector, and MCP JSON-RPC 2.0 `stdio` wrapper with Python and TypeScript testing bindings. Previous recovery (`CT-001..016`) and hardening (`CT-HARDEN-001..009`) cycles replaced the initial stubs with real implementations across all five crates.

However, independent multi-discipline verification (Principal Architect & Rust Systems Engineer, Distributed Systems & Protocol Engineer, Application & Supply-Chain Security Engineer, and SDK/Release/OSS Maintainer Strategist) plus live baseline execution on Windows and inspection of GitHub Actions history show that **ChronosTrace at `v0.1.0` (`a05d571`) is NOT yet production- or adoption-ready**:

- **Zero published artifacts:** GitHub Release workflow run `41423882765` for tag `v0.1.0` **failed** (Linux `musl` zigbuild and Linux `manylinux` Python wheels failed compiling `openssl-sys`; `x86_64-apple-darwin` CLI and wheel jobs timed out after 24 hours queued for the retired `macos-13` runner). PyPI (`pytest-chronostrace`), npm (`@chronostrace/test`), crates.io (`chronostrace-core`), and GitHub Releases all return 404 / empty.
- **Critical correctness & safety defects (P0):**
  1. `canonicalize_json` casts exact 64-bit `i64`/`u64` integers through `f64`, causing SHA-256 hash collisions and false `MatchResult::Exact` hits for distinct IDs above `2^53` (`CORE-001`).
  2. `InteractionKind::McpToolCall` Tier-2 structural fallback ignores `safety_critical_hash` and HTTP `/mcp` drops JSON-RPC `method` and `id` normalization, causing cross-method collisions (`tools/list` matching `resources/list` as `Exact`) (`MATCH-001` / `PROTO-001`).
  3. `mcp-wrap` immediately breaks and kills the child on `HostEof` without draining in-flight responses, dropping responses and cassette nodes while returning exit code `0` (`MCP-001`).
  4. Non-JSON/malformed-JSON HTTP error bodies, non-JSON SSE `data:` payloads, and SSE `event:`/`id:` fields bypass `SecretScrubber`, persisting raw credentials into `scrubbed: true` cassettes (`SEC-001`, `SEC-002`).
  5. `scrub_str` exempts entire `http://`/`https://` URLs (leaking URL credentials and query keys), exempts `[REDACTED` prefixes, misses major token formats, and destroys all whitespace/newlines (`SEC-003`, `SEC-005`).
  6. `.github/workflows/release.yml` grants top-level `contents: write`, `id-token: write`, and `attestations: write` to every build job (`SUPPLY-001`).
- **Windows baseline breakage:** All 4 `mcp_lifecycle.rs` integration tests fail on Windows because `python_cmd()` checks `output().is_ok()` without checking `status.success()`, hitting the Windows Store `python3.exe` alias. `sdks/typescript` fails `npm ci` on Windows due to a Linux-only `package-lock.json` missing `@esbuild/win32-x64`.
- **Schema contract breakage:** Rust `TraceNode` serializes `response_status: null` and `response_headers: null` (missing `skip_serializing_if = "Option::is_none"`), which fails `schemas/ctrace-v1.schema.json` validation (`INVALID: None is not of type 'integer'`).

### Baseline Command Results (`master` @ `a05d571`)

| Check | Outcome | Evidence |
|---|---|---|
| `cargo fmt --all -- --check` | **PASS** | Exit 0 |
| `cargo check --workspace --all-targets --all-features` | **PASS** (with 3 warnings) | Exit 0; 3 `unused_workspace_package_fields` warnings (`license`, `repository`, `rust-version`) |
| `cargo clippy --workspace --all-targets --all-features -- -D warnings` | **PASS** (with 3 manifest warnings) | Exit 0 |
| `cargo test --workspace --all-features --no-fail-fast` | **FAIL** | Exit 101: 79 passed (`chaos`: 1, `cli` unit: 11, `core`: 10 + 1 bench, `proxy`: 49, `scrub`: 7), **4 failed** (`chronostrace-cli --test mcp_lifecycle`) |
| `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps` | **PASS** | Exit 0 (minimal rustdoc coverage; 0 doc-tests) |
| `cargo test --release -p chronostrace-core --test benchmark_suite -- --nocapture` | **PASS** | Exit 0; 10n: 5.80/21.80 µs, 100n: 6.80/24.40 µs, 1k: 10.30/37.90 µs, 10k: 185.20/1157.70 µs (exact/fuzzy P50) |
| `python -m py_compile sdks/python/pytest_chronostrace/plugin.py` | **PASS** | Exit 0 |
| `pytest -v` (isolated venv, `sdks/python`) | **PASS** | Exit 0: 4 passed (unit helpers only; zero E2E tests) |
| `npm ci` (`sdks/typescript`) | **FAIL** | Exit 1: lockfile missing `@esbuild/win32-x64@0.21.5` and other platform packages |
| `jsonschema` validation of Rust-serialized node shape | **FAIL** | `INVALID: None is not of type 'integer'` on `response_status: null` |
| GitHub Actions CI run `41422717962` (`master` @ `a05d571`) | **PASS** | Passed on GitHub runners (missed Windows alias, schema null bug, CJS bundle, MSRV, release tests) |
| GitHub Actions Release run `41423882765` (tag `v0.1.0`) | **FAIL** | Failed on Linux musl zigbuild & manylinux wheels (`openssl-sys`), 24h timeout on retired `macos-13` |

---

## 2. Product Maturity Assessment

| Capability | Baseline State | Notes |
|---|---|---|
| Core DAG cassette & 3-tier matching | **Implemented / Defective on edge cases** | Works on standard ASCII/small-integer prompts; P0 bugs in 64-bit integer canonicalization and HTTP MCP structural fallback; P1 gaps in safety-critical extraction (`id`, booleans, URLs/paths/SQL, camelCase) and short-prompt SimHash collisions. |
| Graph-aware trajectory diffing | **Implemented / Defective on edge cases** | Fails on valid non-topologically ordered DAGs, mispairs duplicate-target siblings, ignores `response_status`/`response_headers`, trusts forged `exact_request_hash`, misclassifies non-prompt mutations as `PromptDriftReconciled`. |
| HTTP proxy (record + replay) | **Implemented / Incomplete protocol coverage** | Supports 5 POST routes; breaks on MCP Streamable HTTP `202`/`204` and missing `Accept`/`Mcp-Session-Id`; drops Anthropic top-level `system` and Responses `instructions`; no upstream timeouts or response size bounds. |
| SSE streaming | **Implemented / Spec & safety bugs** | Streams incrementally on happy paths; corrupts split multi-byte UTF-8, mishandles standalone `\r` and BOM, masks late upstream errors as clean 200 EOF, leaks session lock on client abort, and skips scrubbing on non-JSON SSE `data:`/`event:`/`id:`. |
| MCP stdio wrapper | **Implemented / Lifecycle race** | Handles child crash, cancellation, and ID collision well; P0 `HostEof` race drops piped in-flight responses; chaos advances parent before error check; clean child exit with open stdin hangs Tokio runtime; ABBA pipe deadlock possible on large frames. |
| Chaos fault injection | **Implemented / Safety & concurrency bugs** | All 5 profiles exposed uniformly via CLI; `NaN` probability injects 100%; shared global PRNG breaks multi-session determinism; unmixed small seeds are linearly correlated; `LatencySpike` advances parent before sleep (cancellation-unsafe). |
| Secret scrubbing | **Implemented / Critical bypasses** | Good intent and honest best-effort framing; bypassed by non-JSON HTTP errors, non-JSON SSE, URLs, camelCase/hyphenated keys, hex secrets; `scrub_str` destroys newlines; `verify --rescan` false-positives on already-redacted keys. |
| Python & TypeScript SDKs | **Prototype / Packaging broken** | Python lacks `__init__.py`, binary discovery, E2E tests, and has a stderr pipe deadlock. TypeScript crashes on CommonJS load (`createRequire(import.meta.url)`), lacks `exports` map, hardcodes `scrubbed: true`, and fails `npm ci` on Windows. |
| Distribution & Releases | **Broken** | Zero published packages; `release.yml` fails on 4 of 5 binary/wheel targets and has npm `libc`/`optionalDependencies` defects. |

---

## 3. Architecture Assessment

- **Strengths:** Clean 5-crate separation (`core`, `scrub`, `chaos`, `proxy`, `cli`), zero `unsafe` in first-party Rust code, clear separation between offline replay state machine and network/stdio transports, zero external server/database dependencies.
- **Weaknesses:**
  - **Workspace metadata disconnected (`ARCH-001`):** Root `Cargo.toml` defines `license`, `repository`, and `rust-version = "1.78"`, but none of the 5 member crates inherit them; declared MSRV 1.78 is false (code uses Rust 1.82 `Option::is_none_or`; `Cargo.lock` requires Rust 1.88 via `icu_* 2.4.0` and `encoding_rs 0.8.44`).
  - **Deprecated transitive C-backed YAML parser in public API (`ARCH-002` / `SUPPLY-004`):** `serde_yaml 0.9.34+deprecated` (`RUSTSEC-2024-0320`, backed by `unsafe-libyaml`) is exposed directly in `TraceError::Yaml(#[from] serde_yaml::Error)`.
  - **Dual TLS stack (`SUPPLY-005`):** `reqwest` enables default `native-tls` (`openssl-sys` on Linux) while `Cargo.lock` also carries `rustls`, breaking static `musl` cross-compilation and `manylinux` wheels.
  - **Leaky crate boundaries (`ARCH-003`):** `strip_jsonrpc_id` lives inside `chronostrace_core::diff` and is imported by `mcp_stdio`; `regex::Regex` leaks through `chronostrace-scrub` and `chronostrace-proxy` APIs into `chronostrace-cli`; dead types (`UpstreamResponse`, unused `InteractionKind::HttpToolCall`) remain.
  - **Coarse locking (`CONC-003`):** `Arc<std::sync::Mutex<ProxyState>>` wraps both mutable state and immutable/concurrent services (`upstream`, `scrubber`, `session_locks`), using `.expect("... mutex poisoned")` at 11 call sites.

---

## 4. Code Quality Assessment

- **Formatting & Linting:** Clean under `rustfmt` and `clippy -D warnings` (except 3 workspace manifest warnings).
- **Panic Safety (`RUST-001`):** 11 `.lock().expect(...)` mutex-poisoning panic sites, unchecked `u64` latency sum and `u64 as i64` subtraction in `diff`/`diff_render`, `.expect(...)` on signal handlers, unbounded JSON recursion, and `tokio::time::sleep(Duration::from_millis(u64::MAX))` panic from untrusted cassettes.
- **Rust API Ergonomics (`RUST-002`):** Missing `Debug`/`Clone`/`PartialEq`/`Copy` on public types (`ChaosEngine`, `SecretScrubber`, `Cassette`, `InteractionKind`, `DiffKind`, etc.); `run_mcp_stdio_wrapper` returns non-`Send` `Box<dyn Error>`; `SecretScrubber::new()` recompiles regexes on every call; minimal rustdoc comments and zero doc-tests.
- **Language Hygiene:** Indonesian comments remain in `crates/chronostrace-proxy/src/lib.rs:268,872` and public JSDoc in `sdks/typescript/src/index.ts:59,412`.

---

## 5. Security Assessment

Detailed adversarial threat modeling is documented in [`docs/security/SECURITY_REVIEW.md`](../security/SECURITY_REVIEW.md). Key findings:
- **P0 Scrubbing Bypasses:** Unscrubbed non-JSON/malformed HTTP error bodies (`SEC-001`), unscrubbed non-JSON SSE `data:` and SSE `event:`/`id:` (`SEC-002`), URL credential/query exemption and `[REDACTED` prefix bypass (`SEC-003`).
- **P0 Release Supply-Chain:** Top-level write/OIDC/attestation permissions in `release.yml` (`SUPPLY-001`).
- **P1 Security Controls:** Missing camelCase/hyphenated sensitive keys (`SEC-004`), `verify --rescan` false positives & `scrub_str` newline corruption (`SEC-005`), unscrubbed `response_headers` & rescan blind spots (`SEC-006`), metadata laundering in `CassetteBuilder` and record-append (`SEC-007`), forged hash bypass in `diff` & nested `"id"` skip (`SEC-008`), unguarded non-loopback `--bind` & DNS rebinding (`SEC-009`), `--upstream` SSRF/metadata/credential leak (`SEC-010`), predictable temp file symlink overwrite & `0644` permissions (`SEC-011`), unbounded memory/DoS vectors (`SEC-012`), unpinned actions & command interpolation (`SUPPLY-002`, `SUPPLY-003`), deprecated `serde_yaml` (`SUPPLY-004`).
- **P2 Defense-in-Depth:** Unfiltered replay headers & SSE CRLF smuggling (`SEC-013`), SDK port hijack TOCTOU & Windows CWD binary hijack (`SEC-014`), terminal ANSI & Markdown injection in `diff_render` (`SEC-015`).

---

## 6. Reliability Assessment

- **Concurrency (`CONC-001..004`):** `SessionLocks` and `ProxyState::sessions` grow without bound; `LatencySpike` advances parent before awaiting sleep (breaking retry on client timeout); single global `ChaosEngine` breaks multi-session seeded determinism; mutex poisoning kills graceful shutdown persistence.
- **Streaming (`SSE-001..005`):** Split multi-byte UTF-8 corruption, standalone `\r` line-ending corruption, $O(N^2)$ buffer reallocations, masked late upstream errors, and leaked upstream connections/session locks on client disconnect.
- **MCP Process Lifecycle (`MCP-001..006`):** `HostEof` drops in-flight piped requests; clean child exit with open host stdin hangs Tokio shutdown; single-task `select!` inline writes risk ABBA pipe deadlocks; `id: null` stalls `OrderedRecorder`; persist errors leak orphaned children.
- **Upstream Resilience (`PROTO-006`):** Zero connect/read timeouts on `reqwest::Client`, causing stalled upstreams to lock sessions indefinitely.

---

## 7. Testing Maturity

- **Rust:** 79 unit/integration tests pass; 4 Windows `mcp_lifecycle` tests fail due to `python3` alias handling. Good coverage of CT-HARDEN-001..009 happy paths, but **zero** property-based tests, **zero** fuzz targets/corpus tests, **zero** adversarial matching matrices (64-bit ints, nested IDs, URLs, paths, SQL, booleans, camelCase), **zero** non-topological DAG diff tests, **zero** HTTP timeout/disconnect/DoS tests, and **zero** real Rust-serialized schema validation tests.
- **Python:** 4 unit helper tests only; zero integration/E2E tests of `@pytest.mark.chronostrace`, HTTP replay, chaos, or wheel installation.
- **TypeScript:** 5 Vitest E2E tests against `src/index.ts` (never testing built `dist/index.js` or `dist/index.cjs`); zero unit tests for `bin-path.ts`, timeout/error teardown, or CJS compatibility; `npm ci` broken on Windows.

---

## 8. SDK Assessment

- **Python (`sdks/python`):** Missing `__init__.py` and `py.typed`; bare `"chronostrace"` command without `CHRONOSTRACE_BIN_PATH` or venv Scripts/bin discovery; stderr pipe deadlock; unconditional env mutation without exposing fixture context; only `chaos_rate_limit_prob` supported; ephemeral-port TOCTOU race.
- **TypeScript (`sdks/typescript`):** `bin-path.ts` top-level `createRequire(import.meta.url)` crashes under CommonJS (`dist/index.cjs`); missing `"exports"` map; `package.json` overclaims Jest/Playwright support; `McpStdioTestClient` never drains stderr and lacks `error` event handling; `withChronosTrace`/`close()` hang 1s on already-exited child; `CassetteBuilder` falsely sets `scrubbed: true`, omits `safety_critical_hash`, and has PID-only temp file races; `examples/langgraph-refund-agent/src/agent.ts` does not use LangGraph.

---

## 9. CI/CD Assessment

- **CI (`.github/workflows/ci.yml`):** Covers `fmt`, `clippy`, debug tests on Linux/macOS/Windows, and Python/TS on Ubuntu, but misses `--release` tests, `cargo doc -D warnings`, MSRV enforcement, real serialized-cassette schema validation, Python package installation, TS `npm ci` + `npm run build` + ESM/CJS verification, and dependency/security audits (`cargo-audit`/`cargo-deny`/`npm audit`).
- **Release (`.github/workflows/release.yml`):** Non-functional on `v0.1.0` due to `openssl-sys` + retired `macos-13`; over-privileged top-level write/OIDC permissions; broken npm `libc: ["musl"]` (skips glibc Linux), unsynced `optionalDependencies` versions, `npm ci` after `npm version`, direct `${{ github.ref_name }}` shell interpolation, unpinned actions, and zero clean-install verification gates.

---

## 10. Documentation Assessment

- `README.md` is honest about distribution status and CLI flags, but lacks a quickstart tutorial, architecture diagram, MCP/SSE/chaos end-to-end recipes, and complete provider compatibility matrix.
- Core technical documentation (`docs/architecture.md`, `docs/cassette-format.md`, `docs/compatibility.md`, `SECURITY_THREAT_MODEL.md`, `CHANGELOG.md`) consists of 6–14 line **Indonesian** stubs, blocking international adoption, and `CHANGELOG.md` omits all post-`01ce706` features (HTTP record, SSE v2, unified chaos, `--redact-regex`, `verify --rescan`).
- Root directory is cluttered with historical audit logs (`AUDIT_BASELINE.md`, `HARDENING_*.md`, `PROGRESS.md`).

---

## 11. Open-Source Readiness

Assessed against OpenSSF Best Practices Badge criteria (detailed in `docs/OPEN_SOURCE_READINESS.md`):
- **Present:** Apache-2.0 `LICENSE`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md`, bug report & PR templates, active CI.
- **Missing:** `ROADMAP.md`, `.github/CODEOWNERS`, `.github/dependabot.yml`, feature/docs issue templates + `config.yml`, enforcement contact in `CODE_OF_CONDUCT.md`, Architecture Decision Records (`docs/adr/`), automated SCA/vulnerability checks, reproducible working release pipeline, and international documentation.

---

## 12. Major Risks

1. **Silent wrong-response replay** via 64-bit integer canonicalization collisions (`CORE-001`), HTTP MCP method collisions (`MATCH-001`), or nested `"id"`/non-numeric safety bypasses (`MATCH-002`, `MATCH-003`).
2. **Credential leakage into Git repositories** via unscrubbed HTTP error bodies (`SEC-001`), non-JSON SSE streams (`SEC-002`), URL credentials/query parameters (`SEC-003`), `response_headers` (`SEC-006`), or `CassetteBuilder` / record-append metadata laundering (`SEC-007`).
3. **Supply-chain compromise & broken releases** via top-level write/OIDC permissions (`SUPPLY-001`), unpinned actions, `openssl-sys` build failures, and retired `macos-13` runners.
4. **Data loss & hangs in developer workflows** via `HostEof` piped response dropping (`MCP-001`), SDK stderr pipe deadlocks, missing upstream timeouts, and unbounded session lock leaks (`CONC-001`).

---

## 13. Technical Debt

- Deprecated `serde_yaml 0.9.34+deprecated` (`unsafe-libyaml`) coupled into `TraceError::Yaml`.
- Dual TLS stacks (`native-tls` + `rustls`) pulled by `reqwest`.
- Missing workspace metadata inheritance across all 5 crates and false MSRV `1.78` declaration.
- Duplicated / drifting prompt & hash extraction logic between Rust proxy, Rust MCP stdio, and TypeScript `CassetteBuilder`.
- Missing unit/property/fuzz coverage for parser, matcher, scrubber, and diff edge cases.

---

## 14. Prioritized Remediation Roadmap

| Priority | Phase | Scope | Key Findings Addressed |
|---|---|---|---|
| **P0** | Phase B | Core hashing, MCP matching, MCP HostEof draining, scrubbing bypasses, release permissions | `CORE-001`, `MATCH-001`, `PROTO-001`, `MCP-001`, `SEC-001`, `SEC-002`, `SEC-003`, `SUPPLY-001` |
| **P1** | Phase B–C | Safety hash expansion, schema `skip_serializing_if`, integrity checks, diff topological sort + status/headers + sibling ranking, SSE UTF-8/CR/error/disconnect, Chaos NaN + per-session determinism, loopback bind guard, SSRF/timeouts, symlink-safe `0600` saves, bounded sessions/DoS limits, Windows `mcp_lifecycle` fix, `reqwest` `rustls-tls`, MSRV honesty | `CORE-002`, `CORE-003`, `MATCH-002`, `MATCH-003`, `DIFF-001..003`, `CHAOS-001..002`, `PROTO-002..004`, `SSE-001..005`, `MCP-002..004`, `CONC-001..002`, `SEC-004..012`, `ARCH-001`, `SUPPLY-002..005` |
| **P2** | Phase D–E | Rust API traits/panic safety, `diff_render` sanitization, Python & TS SDK hardening (CJS fix, `exports`, pipe safety, `--print-bind-addr`, E2E tests, clean lockfile/wheel verification), CI/CD & release workflow remediation | `ARCH-002..003`, `CORE-004`, `MATCH-004`, `DIFF-004`, `CHAOS-003`, `PROTO-005..006`, `MCP-005..006`, `CONC-003..004`, `SEC-013..015`, `RUST-001..002` |
| **P3** | Phase F–G | Comprehensive benchmarks & performance report, international `README.md` & `docs/` suite, `ROADMAP.md`, `PRODUCT_POSITIONING.md`, `OPEN_SOURCE_READINESS.md`, governance templates, final verification report | `CORE-005`, `RUST-003`, OSS & DX gaps |
