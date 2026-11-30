# Security Policy

## Supported Versions

| Version / Branch | Supported | Notes |
| --- | --- | --- |
| `0.2.x` / `master` | Yes | Active maintenance and hardening |
| `0.1.x` | No | Upgrade to `0.2.0`+ |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues, discussions, or pull requests.

Report vulnerabilities privately via GitHub Security Advisories:

https://github.com/AHMADYAZIDALFARISI/ChronosTrace/security/advisories/new

Please include:

1. Affected component (`chronostrace-core`, `chronostrace-scrub`, `chronostrace-chaos`, `chronostrace-proxy`, `chronostrace-cli`, `pytest-chronostrace`, `@chronostrace/test`, or CI/release workflows).
2. A clear description of the vulnerability and potential impact.
3. Minimal reproduction steps or a synthetic test fixture (**never** include real API keys, tokens, or production cassettes).
4. Expected versus actual behavior, and any suggested remediation if known.

### Target Response Timeline

- **Acknowledgment:** Within 72 hours.
- **Initial triage & severity assessment:** Within 7 days.
- **Remediation & coordinated disclosure:** Target 30 days for High/Critical issues, coordinated with the reporter prior to public advisory publication.

## Threat Model & Known Security Boundaries

See [`SECURITY_THREAT_MODEL.md`](./SECURITY_THREAT_MODEL.md) and [`docs/security/SECURITY_REVIEW.md`](./docs/security/SECURITY_REVIEW.md) for the full threat model, trust boundaries, implemented mitigations, and audited findings.

Key operational expectations:

- **Loopback default:** `chronostrace replay` binds to loopback addresses only unless `--allow-non-loopback` is explicitly supplied, and enforces loopback `Host`-header validation to mitigate browser DNS rebinding.
- **Best-effort secret scrubbing:** Regex plus Shannon-entropy scrubbing is a defense-in-depth safeguard, **not** a 100% guarantee against leaking short, low-entropy, split, or custom-encoded secrets. Always record with disposable test credentials, run `chronostrace verify --require-scrubbed --rescan`, and review cassettes before committing them to version control.
- **Untrusted cassettes:** Treat third-party `.ctrace` files as untrusted input. `chronostrace-core` enforces file size limits (64 MiB), DAG acyclicity, version/field bounds, and `exact_request_hash` verification on load.

## Distribution & Artifact Provenance

Official ChronosTrace prebuilt CLI archives, Python wheels, and TypeScript SDK tarballs are published exclusively through **GitHub Releases** on `https://github.com/AHMADYAZIDALFARISI/ChronosTrace/releases` with `SHA256SUMS`, CycloneDX SBOMs (`chronostrace-sbom.cdx.json`), and SLSA build provenance attestations (`actions/attest-build-provenance`). Public PyPI, npm, and crates.io mirrors are opt-in via maintainer-configured OIDC/Trusted Publishing workflows. Do not trust unofficial third-party mirrors or pre-built binaries.
