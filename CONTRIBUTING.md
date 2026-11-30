# Contributing to ChronosTrace

Thank you for your interest in contributing to ChronosTrace. This guide describes the local verification gates, engineering standards, and pull request expectations used across the project.

## Development Prerequisites

- **Rust:** `1.88+` (Edition 2021) with `rustfmt` and `clippy`
- **Python (for schema checks & Python SDK):** `3.10+` (`pytest`, `pyyaml`, `jsonschema`)
- **Node.js (for TypeScript SDK):** `20.x` or `22.x+`

## Local Verification Checklist

Before opening a pull request, run the relevant checks from the repository root and confirm each command exits with status `0`:

```bash
# 1. Rust formatting, lints, API docs, and tests
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps
cargo test --workspace --all-features
cargo build --release --package chronostrace-cli

# 2. Cassette JSON Schema validation against real Rust-serialized fixtures
python3 scripts/validate_schema.py
```

### Python SDK (`sdks/python`)

```bash
export CHRONOSTRACE_BIN_PATH="$(pwd)/target/release/chronostrace"
cd sdks/python
python3 -m py_compile pytest_chronostrace/__init__.py pytest_chronostrace/plugin.py
pytest -v -p pytest_chronostrace.plugin
```

### TypeScript SDK (`sdks/typescript`)

```bash
export CHRONOSTRACE_BIN_PATH="$(pwd)/target/release/chronostrace"
cd sdks/typescript
npm ci
npm run typecheck
npm run build
npm test
```

## Engineering Standards

1. **No placeholder implementations:** Do not introduce `todo!()`, `unimplemented!()`, silent error swallowing, or stubbed handlers.
2. **Evidence before claims:** Only report tests, benchmarks, or cross-platform checks as passing when the exact command was executed and passed.
3. **Preserve safety invariants:**
   - Never weaken `safety_critical_hash` enforcement or allow non-exact MCP tool argument replay.
   - Never reintroduce `openssl-sys` or `native-tls` (`deny.toml` enforces pure-Rust `rustls`).
   - Do not introduce `unsafe` Rust without a documented `SAFETY:` invariant and dedicated tests.
4. **No real secrets in the repository:** Never commit real API keys, tokens, or unscrubbed production cassettes. Use synthetic credentials in tests and fixtures.
5. **Tests with every change:** Any change to matching, diffing, scrubbing, chaos injection, protocol handling, CLI flags, or SDK wrappers must include focused regression tests.
6. **Keep documentation accurate:** Update `README.md`, `CHANGELOG.md` (`[Unreleased]`), `schemas/ctrace-v1.schema.json`, and `docs/` whenever user-visible behavior, flags, or cassette fields change.
7. **Keep build outputs untracked:** Never stage `target/`, `node_modules/`, `dist/`, `.pytest_cache/`, or temporary cassette files.

## Pull Request Scope

- Keep each PR focused on a single logical change with a clear rationale.
- Include reproduction steps or test evidence in the PR description (see `.github/pull_request_template.md`).
- Security vulnerabilities must **never** be opened as public issues or pull requests; follow [`SECURITY.md`](./SECURITY.md).
