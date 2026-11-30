# ChronosTrace Fuzz Targets

These targets use [`cargo-fuzz`](https://rust-fuzz.github.io/book/cargo-fuzz.html) (`libfuzzer-sys`) on a Linux or macOS Rust nightly toolchain to fuzz untrusted inputs:

- `fuzz_cassette_yaml`: Deserializes arbitrary YAML bytes into `chronostrace_core::Cassette` and runs `validate_dag()`.
- `fuzz_sse_parser`: Feeds arbitrary byte slices in variable chunk sizes into `chronostrace_proxy::http_record::SseParser`.
- `fuzz_scrubber`: Fuzzes `chronostrace_scrub::SecretScrubber::scrub_str` and asserts panic-freedom and strict idempotency.

## Running Locally (Linux / macOS + Nightly Rust)

```bash
cargo install cargo-fuzz
cargo +nightly fuzz run fuzz_cassette_yaml -- -max_total_time=60
cargo +nightly fuzz run fuzz_sse_parser -- -max_total_time=60
cargo +nightly fuzz run fuzz_scrubber -- -max_total_time=60
```

> Note: On stable toolchains and Windows, deterministic `proptest` and adversarial corpus tests run automatically inside `cargo test --workspace --all-features`.
