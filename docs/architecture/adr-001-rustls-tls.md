# ADR-001: Replace `native-tls` / OpenSSL with Pure-Rust `rustls`

- **Status:** Accepted and implemented
- **Affected components:** `Cargo.toml`, `crates/chronostrace-proxy`, `deny.toml`, `.github/workflows/ci.yml`, `.github/workflows/release.yml`

## Context

In `v0.1.0`, `reqwest` used its default feature set, which enabled `default-tls` (`native-tls` -> `openssl-sys` on Linux). When GitHub Actions attempted to build release artifacts for `v0.1.0` (run `41423882765`):

1. Static Linux `musl` cross-compilation (`x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl` via `cargo-zigbuild`) failed because `openssl-sys` attempted to locate target OpenSSL C libraries and headers.
2. Linux `manylinux_2_28` Python wheel builds via `PyO3/maturin-action` failed for the same OpenSSL linking reason.
3. Shipping dynamically linked OpenSSL binaries introduces cross-distro `libssl.so` ABI mismatches and native C memory-safety exposure.

## Decision

Configure `reqwest` in the root workspace manifest as:

```toml
reqwest = { version = "0.12", default-features = false, features = ["rustls-tls", "http2", "json", "stream"] }
```

Enforce the decision structurally via:

1. `deny.toml` banning both `openssl-sys` and `native-tls`.
2. A CI guard in `.github/workflows/ci.yml` checking `cargo tree -p chronostrace-proxy` for `openssl-sys` or `native-tls`.

## Consequences

- **Positive:** Fully self-contained static Linux `musl` binaries run cleanly on both `glibc` and `musl` Linux distributions; Python `manylinux` wheels compile cleanly without container OpenSSL packages; eliminates C TLS memory-safety surface.
- **Trade-off:** Uses bundled Mozilla root certificates (`webpki-roots`) rather than host OS custom enterprise CA stores. Enterprise users recording against internal TLS endpoints signed by private corporate CAs would need native root store opt-in (`rustls-tls-native-roots`) if requested in a future release.
