//! Reproducible secret-scrubbing benchmarks and adversarial corpus tests.

use chronostrace_scrub::SecretScrubber;
use serde_json::json;
use std::time::{Duration, Instant};

fn percentile_us(sorted: &[Duration], p: f64) -> f64 {
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize;
    let index = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[index].as_nanos() as f64 / 1_000.0
}

#[test]
fn benchmark_scrubber_throughput() {
    let scrubber = SecretScrubber::default();
    let synthetic_openai = format!("{}{}", "sk-proj-", "abcdefghijklmnopqrstuvwxyz1234567890");
    let synthetic_gh = format!("{}{}", "ghp_", "1234567890abcdefghijklmnopqrstuvwxyzABCD");
    let payload = json!({
        "model": "gpt-4o-mini",
        "messages": [
            {
                "role": "system",
                "content": format!("You are a refund specialist. Never leak https://admin:s3cr3tPass@db.internal:5432/orders?api_key={synthetic_openai}")
            },
            {
                "role": "user",
                "content": "Order ORD-99213 token Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIiwibmFtZSI6IkFsaWNlIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"
            },
            {
                "role": "assistant",
                "content": "Processing normal refund prose without secrets across several words and structured identifiers like order_12345 and status=approved."
            }
        ],
        "metadata": {
            "apiKey": synthetic_gh,
            "completion_tokens": 128,
            "prompt_tokens": 412,
            "total_tokens": 540
        }
    });
    let payload_bytes = serde_json::to_vec(&payload).unwrap().len();

    // Warmup
    for _ in 0..50 {
        let _ = scrubber.scrub_json(&payload);
    }

    let iters = 500usize;
    let mut samples = Vec::with_capacity(iters);
    let total_start = Instant::now();
    for _ in 0..iters {
        let before = scrubber.total_redactions();
        let start = Instant::now();
        let cleaned = scrubber.scrub_json(&payload);
        samples.push(start.elapsed());
        assert!(scrubber.total_redactions() - before >= 4);
        assert_eq!(cleaned["metadata"]["total_tokens"], 540);
    }
    let total_secs = total_start.elapsed().as_secs_f64();
    samples.sort_unstable();
    let mb_per_sec = (payload_bytes * iters) as f64 / (1024.0 * 1024.0) / total_secs.max(1e-9);

    println!();
    println!("ChronosTrace scrubber benchmark");
    println!(
        "payload_B={} iters={} P50_us={:.2} P95_us={:.2} P99_us={:.2} throughput_MiB_s={:.2}",
        payload_bytes,
        iters,
        percentile_us(&samples, 50.0),
        percentile_us(&samples, 95.0),
        percentile_us(&samples, 99.0),
        mb_per_sec,
    );
}

#[test]
fn adversarial_scrubber_corpus_never_panics_and_is_idempotent() {
    let scrubber = SecretScrubber::default();
    let synthetic_pem = format!(
        "{}\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC\n{}",
        "-----BEGIN PRIVATE KEY-----", "-----END PRIVATE KEY-----"
    );
    let synthetic_ant = format!(
        "\u{feff}{}{}",
        "sk-ant-api03-", "1234567890abcdefghijklmnopqrstuvwxyz1234567890"
    );
    let corpus = [
        "",
        "http://",
        "https://:@",
        "http://🔥:🔒@example.com/path?token=🔑&key=A9kL2mP8qR4sT6vW1xY3zB5cD7eF0gH2",
        &":".repeat(2048),
        &"=".repeat(2048),
        "prefix:[REDACTED_HIGH_ENTROPY_SECRET]:A9kL2mP8qR4sT6vW1xY3zB5cD7eF0gH2",
        &synthetic_pem,
        "Basic dXNlcjpzdXBlcnNlY3JldHBhc3N3b3JkMTIz",
        &synthetic_ant,
    ];

    for input in corpus {
        let first = scrubber.scrub_str(input);
        let before = scrubber.total_redactions();
        let second = scrubber.scrub_str(&first);
        let second_count = scrubber.total_redactions() - before;
        assert_eq!(
            first, second,
            "scrubber must be idempotent for input: {input:?}"
        );
        assert_eq!(
            second_count, 0,
            "second pass should report 0 redactions for input: {input:?}"
        );
    }
}
