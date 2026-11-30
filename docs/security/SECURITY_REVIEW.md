# ChronosTrace — Adversarial Security Review & Threat Model

**Review Date:** 2026-11-30  
**Evaluated Baseline:** `master` @ `a05d571a940cfd518858ba95985d96c4bd8c7032`  
**Scope:** `chronostrace-core`, `chronostrace-scrub`, `chronostrace-chaos`, `chronostrace-proxy`, `chronostrace-cli`, `schemas/ctrace-v1.schema.json`, Python SDK (`sdks/python`), TypeScript SDK (`sdks/typescript`), GitHub Actions CI/CD (`.github/workflows/`), and transitive dependency supply chain (`Cargo.lock`, `package-lock.json`).

---

## 1. Assets

1. **Upstream Provider Credentials:** API keys (`Authorization: Bearer ...`, `x-api-key`, query keys, request-body credentials) passed by tests or developers during record mode.
2. **Recorded `.ctrace` Cassettes:** Version-controlled YAML/JSON files containing prompts, tool arguments, tool outputs, error responses, and SSE streams that may contain PII, proprietary business logic, or sensitive tokens if not scrubbed.
3. **Replay Safety Integrity:** The guarantee that a semantically similar prompt cannot authorize replay of a materially different safety-critical action (amounts, IDs, URLs, file paths, SQL, permissions, boolean flags).
4. **Developer & CI Host Integrity:** Local filesystem, loopback services, subprocess execution environment (MCP child servers), and terminal/PR rendering surfaces.
5. **Release & Package Supply Chain:** GitHub Actions build runners, GitHub Releases, OIDC publishing tokens, SHA-256 checksums, SLSA build provenance, Python wheels, and npm platform packages.

---

## 2. Threat Actors

- **T1 — Compromised or Hostile Upstream / MCP Server:** Returns crafted HTTP headers, non-JSON/SSE bodies containing credentials or CRLF sequences, oversized/endless streams, slowloris stalls, or malformed JSON-RPC lines.
- **T2 — Malicious Contributor / Untrusted Cassette Author:** Submits crafted `.ctrace` files in a pull request containing forged hashes, YAML/JSON bombs, deeply nested structures, `u64::MAX` latencies, injected response headers, ANSI terminal escapes, or Markdown injection payloads.
- **T3 — Accidental Credential Committer (Developer Misconfiguration):** Records against live APIs with real credentials in prompts, headers, URLs, or error bodies, or accidentally binds the proxy to `0.0.0.0`.
- **T4 — Co-Located Local Process / Browser Tab (DNS Rebinding):** Another local process on a shared CI/dev machine attempting symlink overwrites in `/tmp`, ephemeral port hijacking, or a malicious webpage using DNS rebinding to reach `127.0.0.1:8787`.
- **T5 — Supply-Chain Attacker:** Targets unpinned GitHub Actions, over-privileged workflow jobs, transitive dependencies, or release scripts to tamper with published binaries or exfiltrate registry tokens.

---

## 3. Trust Boundaries

```text
+---------------------------+       Boundary 1 (Loopback HTTP / stdio)       +---------------------------+
|  Test Process / AI Agent  | <============================================> |   ChronosTrace Runtime    |
|  (Python / TS / CLI)      |                                                |  (Proxy + MCP Wrapper)    |
+---------------------------+                                                +-------------+-------------+
                                                                                           |
          +--------------------------------------------------------------------------------+
          |                                       |                                        |
  Boundary 2 (Outbound Net)           Boundary 3 (Subprocess)                 Boundary 4 (Persistence/Git)
          v                                       v                                        v
+---------------------------+       +---------------------------+            +---------------------------+
| Upstream LLM / MCP API    |       | Wrapped MCP Child Server  |            | .ctrace Cassette on Disk  |
| (Record Mode Only)        |       | (stdio JSON-RPC 2.0)      |            | (YAML/JSON -> Git / CI)   |
+---------------------------+       +---------------------------+            +---------------------------+
```

- **Boundary 1 (Client <-> ChronosTrace Proxy/Wrapper):** Loopback HTTP (`127.0.0.1`) or local `stdio` pipes. Must reject unintended non-loopback exposure and DNS rebinding.
- **Boundary 2 (ChronosTrace <-> Live Upstream):** Record mode forwards live credentials to `--upstream`. Must prevent SSRF against cloud metadata/link-local addresses, reject URL userinfo/query smuggling, enforce timeouts and response size bounds, and never follow redirects.
- **Boundary 3 (ChronosTrace <-> MCP Child Subprocess):** Child stdout/stderr is untrusted protocol data. `stdout` must carry only JSON-RPC frames; logs go strictly to `stderr`; child processes must be cleanly terminated on exit/error.
- **Boundary 4 (ChronosTrace <-> `.ctrace` Files):** Cassettes cross trust boundaries when shared via Git or PRs. Persistence must be scrubbed, atomic, symlink-safe, and mode-restricted (`0600` on Unix); loading must enforce size, depth, DAG, and hash integrity limits.
- **Boundary 5 (CI/CD & Release Pipeline):** Build jobs must run with minimal read-only permissions, isolated from OIDC/publish scopes.

---

## 4. Attack Surfaces & Baseline Findings Summary

| Finding ID | Sev | Surface | Baseline Vulnerability |
|---|---|---|---|
| **SEC-001** | P0 | HTTP Record Error Path | Non-JSON and malformed-JSON upstream error bodies stored completely unscrubbed (`proxy/src/lib.rs:449-459`). |
| **SEC-002** | P0 | SSE Record Path | Non-JSON SSE `data:` and SSE `event:`/`id:` fields stored unscrubbed (`proxy/src/http_record.rs:297-319`). |
| **SEC-003** | P0 | Secret Scrubber | Blanket `http://`/`https://` exemption leaks URL userinfo & query keys; `[REDACTED` prefix bypass; missing `Basic`, `AIza`, `github_pat_`, `ASIA`, `xox*`, `sk_live_`, `hf_`, DB URLs, PGP/SSH PEM; pure-hex secrets mathematically below 4.25 entropy threshold. |
| **SUPPLY-001** | P0 | Release Workflow | Top-level `contents: write`, `id-token: write`, `attestations: write` granted to all build jobs (`.github/workflows/release.yml:15-18`). |
| **SEC-004** | P1 | JSON Key Scrubbing | Misses camelCase (`accessToken`, `privateKey`), hyphenated keys (`api-key`, `x-auth-token`, `proxy-authorization`), and credential fields (`private_key`, `database_url`, `credentials`). |
| **SEC-005** | P1 | Scrubber & `verify --rescan` | `scrub_str` destroys all newlines/tabs/indentation; `verify --rescan` unconditionally false-positives (exit 2) on already-redacted sensitive keys. |
| **SEC-006** | P1 | Response Headers & Rescan | `response_headers` persisted without scrubbing; `verify --rescan` ignores `response_headers`, metadata, and JSON-inside-SSE `data:`. |
| **SEC-007** | P1 | Metadata Integrity | TS `CassetteBuilder` hardcodes `scrubbed: true` without scrubbing; record-append flips `scrubbed: false` -> `true` without scrubbing existing nodes; `load_from_file` does not validate `version`/`similarity_threshold`. |
| **SEC-008** | P1 | Hash & Safety Integrity | `diff_cassettes` trusts stored `exact_request_hash` over `request_payload`; `load_from_file` does not verify hashes; `compute_safety_critical_hash` skips `"id"` at all nesting depths. |
| **SEC-009** | P1 | Network Bind | `--bind 0.0.0.0:8787` allowed with zero auth/opt-in; no loopback `Host` header check (DNS rebinding). |
| **SEC-010** | P1 | Upstream SSRF & Timeouts | `--upstream` permits cloud metadata IPs (`169.254.169.254`, `[fd00:ec2::254]`, `metadata.google.internal`), URL userinfo (leaked in 502 errors), query/fragment smuggling, and has no timeouts. |
| **SEC-011** | P1 | Filesystem Persistence | Predictable temp filenames opened without `O_EXCL` (`create_new`), vulnerable to symlink overwrite; world-readable `0644` cassette permissions on Unix. |
| **SEC-012** | P1 | Resource Exhaustion / DoS | `u64::MAX` `recorded_latency_ms` panics Tokio sleep; unbounded `SessionLocks`/`sessions`, file reads, upstream responses, SSE buffers ($O(N^2)$), stdio lines, and nested safety-key cloning. |
| **SUPPLY-002** | P1 | CI/CD Pinning & Audits | Unpinned actions/tools (`cargo-zigbuild`, `pip`, `npm install`), missing `cargo-audit`/`cargo-deny`/`npm audit`. |
| **SUPPLY-003** | P1 | Release Shell & npm Safety | `${{ github.ref_name }}` interpolated in shell; `NPM_TOKEN` exposed to `npm ci`; unsynced `optionalDependencies`. |
| **SUPPLY-004** | P1 | Transitive Dependencies | Deprecated unmaintained `serde_yaml 0.9.34+deprecated` (`RUSTSEC-2024-0320`, `unsafe-libyaml`). |
| **SEC-013** | P2 | Replay Headers & SSE Wire | Replay emits arbitrary headers from cassette `response_headers` without allowlist filtering; SSE replay permits `\r`/`\n` event smuggling. |
| **SEC-014** | P2 | SDK Process Security | Ephemeral port TOCTOU hijack window; Windows CWD `chronostrace.exe` hijacking; Python/TS stderr pipe deadlock; unawaited child kills. |
| **SEC-015** | P2 | CLI Rendering | Terminal ANSI escape injection and Markdown table/PR-comment injection in `diff_render.rs`. |
| **SUPPLY-005** | P2 | TLS Stack | `reqwest` default `native-tls` pulls C `openssl-sys` (extra attack surface + breaks musl/manylinux builds). |

---

## 5. Honest Secret Scrubbing Scope & Limitations

**ChronosTrace's `SecretScrubber` is a defense-in-depth, best-effort redaction layer. It does NOT provide a 100% guarantee that no secret remains in a cassette.**

### What IS Detected
- Sensitive JSON field names (normalized across `snake_case`, `camelCase`, and `kebab-case`): `api_key`, `apikey`, `authorization`, `proxy_authorization`, `www_authenticate`, `x_api_key`, `cookie`, `set_cookie`, `secret`, `password`, `passwd`, `pwd`, `passphrase`, `private_key`, `signing_key`, `encryption_key`, `credential`/`credentials`, `session_id`, `connection_string`, `database_url`, `dsn`, `aws_access_key_id`, `token`, `*_token`, `token_*` (while deliberately preserving LLM token usage metrics: `max_tokens`, `prompt_tokens`, `completion_tokens`, `total_tokens`, `tokens_used`, `input_tokens`, `output_tokens`, `cache_*_tokens`).
- Known credential formats: Anthropic (`sk-ant-...`), OpenAI/LLM (`sk-...`), GitHub (`gh[pousr]_...`, `github_pat_...`), AWS (`AKIA...`, `ASIA...`), Google (`AIza...`), Slack (`xox[baprs]-...`), Stripe (`sk_live_...`, `rk_live_...`, `whsec_...`), Hugging Face (`hf_...`), GitLab (`glpat-...`), PyPI (`pypi-...`), npm (`npm_...`), `Bearer ...`, `Basic ...`, JWT (`eyJ...`), PEM private keys (including RSA/EC/OPENSSH/PGP blocks), URL userinfo credentials (`scheme://user:pass@`), and sensitive URL query parameters (`?api_key=`, `?token=`, `?X-Amz-Signature=`, etc.).
- Caller-supplied patterns via repeatable `--redact-regex <REGEX>`.
- High-entropy standalone tokens (`>= 32` chars, Shannon entropy `>= 4.25` bits/char) and high-entropy query-parameter values.

### What Is NOT Guaranteed to Be Detected
- Short, low-entropy secrets in non-sensitive free-text fields (e.g., `"the PIN is 1234"` or `"my password is bluehorse"` inside a `"note"` field).
- Pure hexadecimal secrets in unkeyed free text without a recognizable prefix or key/value delimiter (because max Shannon entropy for hex is $\log_2(16) = 4.0 < 4.25$).
- Secrets split across multiple streaming tokens/chunks, reversed, encrypted, or custom-encoded without high entropy.
- Application-specific PII (names, addresses, custom internal identifiers) unless covered by `--redact-regex`.

### User Responsibilities
1. **Always use disposable, scoped test credentials** when recording cassettes — never production secrets.
2. **Review `.ctrace` diffs before committing** to version control and run `chronostrace verify --rescan` in CI.
3. **Treat recorded cassettes as potentially sensitive** until audited; do not expose the proxy outside loopback unless intentionally isolated.

---

## 6. Recommended Controls & Verification Plan

All P0, P1, and P2 controls are scheduled for immediate implementation in this initiative with dedicated regression tests:
1. Scrub every persistence path (HTTP JSON/non-JSON errors, SSE JSON/non-JSON `data:`/`event:`/`id:`, `response_headers`) and re-scrub pre-existing nodes on record-append.
2. Preserve whitespace/newlines in `scrub_str`, fix `verify --rescan` idempotency and blind spots, and set `CassetteBuilder` `scrubbed: false`.
3. Enforce `exact_request_hash` verification on load, unconditional `safety_critical_hash` recomputation, expanded safety-critical extraction (nested `"id"`, booleans, URLs/paths/SQL/emails/camelCase), and strict 64-bit integer canonicalization.
4. Enforce loopback-only `--bind` by default (`--allow-non-loopback` opt-in), loopback `Host` header validation, SSRF/metadata/userinfo/query blocking on `--upstream`, explicit upstream connect/read timeouts, and bounded file/body/SSE/session limits.
5. Switch cassette saves to `O_EXCL` (`create_new(true)`) + `0600` permissions on Unix and reject direct symlink target overwrites.
6. Switch `reqwest` to `rustls-tls`, scope `release.yml` permissions per job with read-only top-level defaults, eliminate shell interpolation of `${{ github.ref_name }}`, isolate `NPM_TOKEN`, and add automated SCA checks to CI.
7. Eliminate SDK ephemeral-port TOCTOU via `--bind 127.0.0.1:0 --print-bind-addr`, fix stderr pipe deadlocks, sanitize `diff_render.rs` terminal/Markdown output, and document `serde_yaml` (`RUSTSEC-2024-0320`) residual risk / migration plan (or migrate to pure-Rust YAML if verified cleanly).
