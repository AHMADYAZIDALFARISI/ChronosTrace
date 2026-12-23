# Release Process & Artifact Verification

ChronosTrace's automated release pipeline lives in [`.github/workflows/release.yml`](../../.github/workflows/release.yml).

## Distribution Channels (Target)

1. **GitHub Releases (Active):** Prebuilt static CLI archives (`.tar.gz` for Linux/macOS, `.zip` for Windows), multi-platform Python `.whl` wheels (embedding the native binary), verified `@chronostrace/test` `.tgz` tarball, per-archive `.sha256`, unified `SHA256SUMS`, CycloneDX SBOM (`chronostrace-sbom.cdx.json`), and SLSA build provenance attestations (`actions/attest-build-provenance`).
2. **PyPI (`pytest-chronostrace`, Opt-In):** Enabled when the repository variable `ENABLE_PYPI_PUBLISH=true` is set and a PyPI Trusted Publisher is linked to GitHub environment `pypi`.
3. **npm (`@chronostrace/test` + `@chronostrace/cli-*`, Opt-In):** Enabled when the repository variable `ENABLE_NPM_PUBLISH=true` is set and `NPM_TOKEN` is configured in GitHub environment `npm`. Static Linux `musl` packages intentionally omit `libc` so both `glibc` and `musl` Linux distributions install them seamlessly.

> **Registry Opt-In:** When `ENABLE_PYPI_PUBLISH` and `ENABLE_NPM_PUBLISH` are unset, pushing a `vX.Y.Z` tag publishes the full multi-platform **GitHub Release** cleanly and skips PyPI/npm publish jobs without failing the workflow.

## Target Build Matrix

| Platform | Binary Target | Python Wheel | npm Binary Package |
| --- | --- | --- | --- |
| Linux `x86_64` | `x86_64-unknown-linux-musl` (`cargo-zigbuild`) | `manylinux_2_28` `x86_64` | `@chronostrace/cli-linux-x64-musl` |
| Linux `aarch64` | `aarch64-unknown-linux-musl` (`cargo-zigbuild`) | `manylinux_2_28` `aarch64` | `@chronostrace/cli-linux-arm64-musl` |
| macOS `x86_64` | `x86_64-apple-darwin` (native on `macos-15-intel`) | `macos-15-intel` `x86_64` | `@chronostrace/cli-darwin-x64` |
| macOS `aarch64` | `aarch64-apple-darwin` (`macos-15`) | `macos-15` `aarch64` | `@chronostrace/cli-darwin-arm64` |
| Windows `x86_64` | `x86_64-pc-windows-msvc` (`windows-latest`) | `windows-latest` `x64` | `@chronostrace/cli-win32-x64-msvc` |

## Pre-Release Checklist

1. Verify all CI jobs on `master` are green (`lint-and-schema`, `supply-chain-audit`, `msrv-check`, `rust-test-matrix`, `sdk-python-e2e`, `sdk-typescript-e2e`).
2. Bump versions consistently in:
   - Root `Cargo.toml` (`[workspace.package].version`) and internal path dependency versions in `crates/chronostrace-proxy/Cargo.toml` and `crates/chronostrace-cli/Cargo.toml`
   - `sdks/python/pyproject.toml` and `sdks/python/pytest_chronostrace/__init__.py`
   - `sdks/typescript/package.json` (run `npm install --package-lock-only` in `sdks/typescript/` so `package-lock.json` stays synced)
3. Update `CHANGELOG.md` moving `[Unreleased]` entries under the new version heading and date.
4. Trigger **Release & Publish** via `workflow_dispatch` with `dry_run: true` and verify:
   - All 5 native binaries build (`--locked`) and native smoke tests pass.
   - All 5 Python wheels build and `verify-python-wheels` passes inside a clean virtualenv.
   - `stage-and-verify-npm` passes `npm ci`, `typecheck`, `build`, ESM/CJS runtime imports, and `npm pack --dry-run` for all 5 platform packages and the root package.
5. Create and push an annotated/signed tag (`git tag -s vX.Y.Z -m "Release vX.Y.Z"`).

## Verifying a Downloaded Release Artifact

```bash
# Verify archive checksum against SHA256SUMS
shasum -a 256 -c SHA256SUMS --ignore-missing

# Verify SLSA provenance attestation (requires GitHub CLI `gh`)
gh attestation verify chronostrace-vX.Y.Z-x86_64-unknown-linux-musl.tar.gz \
  --owner AHMADYAZIDALFARISI
```
