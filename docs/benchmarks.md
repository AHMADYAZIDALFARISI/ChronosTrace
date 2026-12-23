# ChronosTrace Reproducible Benchmarks

All benchmarks live as normal Rust integration tests and run in `--release` mode without external services or proprietary fixtures. Pass `-- --nocapture` to print full percentile tables.

## Environment of Measured Run

- **Date:** 2026-11-30
- **Hardware:** AMD Ryzen 3 7320U (4 cores / 8 threads, consumer laptop)
- **OS:** Windows 11 (`10.0.26200`, `x86_64-pc-windows-msvc`)
- **Build Profile:** Cargo `release` (default optimization settings)
- **Methodology:** Nearest-rank percentiles over sorted per-operation wall-clock durations after untimed warmup iterations. Numbers are single-host indicative measurements, not cross-hardware SLA guarantees — re-run on your target CI hardware for capacity decisions.

## 1. Three-Tier Matching Latency (`chronostrace-core`)

Worst-case flat DAG (all nodes share `parent_id = None` and identical tool schemas; target is the last node in the cassette; `similarity_threshold = 0.80`; 100 warmup iterations):

| Nodes | Payload (bytes) | Iters | Exact P50 (µs) | Exact P95 (µs) | Exact P99 (µs) | Fuzzy P50 (µs) | Fuzzy P95 (µs) | Fuzzy P99 (µs) | Fuzzy Sim |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 7,768 | 1,000 | 4.90 | 5.50 | 7.70 | 40.10 | 59.10 | 87.60 | 0.9688 |
| 100 | 76,039 | 1,000 | 4.60 | 4.80 | 5.60 | 67.70 | 120.60 | 267.90 | 0.9531 |
| 1,000 | 760,090 | 1,000 | 12.10 | 15.20 | 101.60 | 74.30 | 115.20 | 375.90 | 0.9375 |
| 10,000 | 7,618,142 | 500 | 204.20 | 649.40 | 792.40 | 1,060.60 | 2,411.80 | 2,859.20 | 0.8906 |

## 2. Core Primitives, Persistence & Graph Diff (`chronostrace-core`)

| Operation | Iters | P50 (µs) | P95 (µs) | P99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| `canonical_json + sha256` | 2,000 | 7.40 | 11.80 | 17.60 |
| `simhash_compute + compare` | 5,000 | 7.90 | 10.60 | 12.00 |
| `cassette_save` (100 nodes, atomic YAML + fsync) | 20 | 9,640.00 | 12,728.20 | 12,802.50 |
| `cassette_load` (100 nodes, YAML + DAG + integrity) | 20 | 8,416.60 | 13,566.20 | 21,431.70 |
| `diff_cassettes` (100 flat nodes, 1 prompt edit) | 50 | 5,880.90 | 7,859.80 | 8,180.70 |
| `cassette_save` (1,000 nodes, atomic YAML + fsync) | 5 | 39,389.70 | 43,570.00 | 43,570.00 |
| `cassette_load` (1,000 nodes, YAML + DAG + integrity) | 5 | 79,277.10 | 92,639.30 | 92,639.30 |
| `diff_cassettes` (1,000 flat nodes, 1 prompt edit) | 10 | 64,712.40 | 88,607.30 | 88,607.30 |

### Measured Algorithmic Fix Caught by This Benchmark

During this initiative, adding `diff_cassettes` to `benchmark_suite.rs` revealed an `O(N²)` rehashing bottleneck in sibling alignment (recomputing SHA-256 and safety hashes inside pairwise comparison closures):

- **`diff_cassettes` (100 flat nodes):** **172.41 ms** before -> **5.88 ms** after (**29.3× speedup**)
- **`diff_cassettes` (1,000 flat nodes):** **>60,000 ms** (timed out) before -> **64.71 ms** after (**>900× speedup**, linear O(N) scaling)

## 3. Secret Scrubbing Throughput (`chronostrace-scrub`)

692-byte realistic multi-message JSON payload containing URL credentials, OpenAI key, JWT, GitHub token, normal prose, and token usage counters (50 warmup, 500 timed iterations):

| Metric | Measured Value |
| --- | --- |
| P50 latency | **23.80 µs** |
| P95 latency | **43.20 µs** |
| P99 latency | **71.80 µs** |
| Sustained throughput | **22.72 MiB/s** |

## 4. Loopback HTTP Replay & SSE Streaming (`chronostrace-proxy`)

Real TCP loopback (`127.0.0.1`) Axum server + `reqwest` client (20 warmup requests):

| Benchmark | Workload | Measured Result |
| --- | --- | --- |
| Sequential HTTP replay (`POST /v1/chat/completions`) | 200 sequential requests | P50 **193.00 µs**, P95 **647.30 µs**, P99 **790.00 µs**, **3,940.5 req/s** |
| Concurrent multi-session HTTP replay | 8 concurrent workers × 40 reqs (320 total) | **66.48 ms** elapsed, **4,813.4 req/s** |
| Streaming `SseParser` (128-byte chunk splits) | 10,000 SSE events (777,780 bytes) | **10.45 ms** elapsed, **70.96 MiB/s** |

## Reproduction Commands

```bash
cargo test --release -p chronostrace-core --test benchmark_suite -- --nocapture
cargo test --release -p chronostrace-scrub --test bench_scrub -- --nocapture
cargo test --release -p chronostrace-proxy --test adversarial_and_perf -- --nocapture
```

## Linux cloud sample for the offline workflow changes

One Linux x86_64 run on a shared Intel Xeon Platinum 8573C host with a four-CPU
quota and stable Rust 1.100.1. The benchmark ran serially with a release build,
threshold 0.80 and 100 warmup iterations. These are core operation timings.
Host contention and sample size affect the tail. Do not infer an improvement
from the separate Windows run.

```sh
cargo test --locked --release -p chronostrace-core --test benchmark_suite -- --test-threads=1 --nocapture
```

| Nodes | Samples | Exact p50 µs | Exact p95 µs | Fuzzy p50 µs | Fuzzy p95 µs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 1000 | 2.09 | 3.46 | 17.53 | 57.78 |
| 100 | 1000 | 2.46 | 3.21 | 18.89 | 53.86 |
| 1000 | 1000 | 5.64 | 8.83 | 33.10 | 114.66 |
| 10000 | 500 | 141.03 | 433.42 | 422.26 | 915.31 |
