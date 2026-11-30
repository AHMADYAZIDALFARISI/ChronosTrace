//! Adversarial protocol tests and reproducible proxy/SSE performance benchmarks.

use chronostrace_core::{Cassette, InteractionKind};
use chronostrace_proxy::http_record::{
    serialize_sse_events, SseEvent, SseParser, MAX_SSE_BUFFER_BYTES,
};
use chronostrace_proxy::{build_router, ProxyState, SessionLocks};
use chronostrace_scrub::SecretScrubber;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

fn percentile_us(sorted: &[Duration], p: f64) -> f64 {
    let rank = (p / 100.0 * sorted.len() as f64).ceil() as usize;
    let index = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[index].as_nanos() as f64 / 1_000.0
}

fn parse_sse_with_chunk_size(input: &[u8], chunk_size: usize) -> Vec<SseEvent> {
    let mut parser = SseParser::new();
    let mut out = Vec::new();
    for chunk in input.chunks(chunk_size.max(1)) {
        out.extend(parser.feed(chunk));
    }
    if let Some(tail) = parser.finish() {
        out.push(tail);
    }
    out
}

#[test]
fn adversarial_sse_chunk_split_invariance_utf8_bom_and_crlf() {
    // Includes leading UTF-8 BOM, multi-byte UTF-8 (emoji + CJK), mixed CR/CRLF/LF,
    // comment lines, multi-line data, and an unterminated final event.
    let raw = concat!(
        "\u{feff}",
        ": heartbeat comment\r\n",
        "event: delta\r\n",
        "id: evt-1\r",
        "retry: 1500\n",
        "data: {\"text\":\"こんにちは 🚀\"}\r\n",
        "data: line-two\r\n",
        "\r\n",
        "event: done\n",
        "data: [DONE]"
    )
    .as_bytes();

    let baseline = parse_sse_with_chunk_size(raw, raw.len());
    assert_eq!(baseline.len(), 2);
    assert_eq!(baseline[0].event.as_deref(), Some("delta"));
    assert_eq!(baseline[0].id.as_deref(), Some("evt-1"));
    assert_eq!(baseline[0].retry, Some(1500));
    assert_eq!(baseline[0].data, "{\"text\":\"こんにちは 🚀\"}\nline-two");
    assert_eq!(baseline[1].event.as_deref(), Some("done"));
    assert_eq!(baseline[1].data, "[DONE]");

    // Every single chunk boundary size 1..=raw.len() must yield the exact same events.
    for step in 1..=raw.len() {
        let parsed = parse_sse_with_chunk_size(raw, step);
        assert_eq!(parsed, baseline, "mismatch at chunk size {step}");
    }
}

#[test]
fn adversarial_sse_crlf_injection_and_overflow_cap() {
    let malicious = vec![SseEvent {
        event: Some("msg\r\ndata: injected".to_string()),
        id: Some("id-1\nevent: forged".to_string()),
        retry: Some(100),
        data: "safe-line-1\nsafe-line-2".to_string(),
    }];
    let wire = serialize_sse_events(&malicious);
    let reparsed = parse_sse_with_chunk_size(wire.as_bytes(), 7);
    assert_eq!(
        reparsed.len(),
        1,
        "CRLF in event/id must never forge a 2nd event"
    );
    assert!(!reparsed[0].data.contains("injected"));

    // Verify 16 MiB line buffer overflow protection engages cleanly without panicking.
    let mut parser = SseParser::new();
    let chunk = vec![b'a'; 1024 * 1024];
    for _ in 0..=(MAX_SSE_BUFFER_BYTES / chunk.len()) {
        let _ = parser.feed(&chunk);
    }
    assert!(parser.is_overflowed());
    assert!(parser.finish().is_none());
}

#[tokio::test]
async fn adversarial_http_deep_json_host_rebinding_and_invalid_mcp() {
    let cassette = Cassette::new("adversarial-http", 0.85);
    let state = Arc::new(Mutex::new(ProxyState {
        cassette,
        current_parent_id: None,
        sessions: std::collections::HashMap::new(),
        chaos: None,
        scrubber: SecretScrubber::default(),
        upstream: None,
        session_locks: SessionLocks::default(),
    }));
    let app = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::new();

    // 1. DNS rebinding / hostile Host header rejected with 403.
    let resp = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .header("host", "evil.example.com")
        .json(&json!({"model": "gpt-4o-mini", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);

    // 2. Hostile suffix lookalike host rejected with 403.
    let resp = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .header("host", "127.0.0.1.attacker.test")
        .json(&json!({"model": "gpt-4o-mini", "messages": []}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);

    // 3. Deeply nested JSON (> 128 levels) does not stack-overflow the proxy.
    let mut nested = json!("leaf");
    for _ in 0..160 {
        nested = json!({"a": nested});
    }
    let resp = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .json(&json!({"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}], "extra": nested}))
        .send()
        .await
        .unwrap();
    assert!(
        resp.status() == reqwest::StatusCode::PRECONDITION_FAILED
            || resp.status() == reqwest::StatusCode::BAD_REQUEST,
        "unexpected status for deep JSON: {}",
        resp.status()
    );

    // 4. Malformed JSON body returns 400 (never 500).
    let resp = client
        .post(format!("http://{addr}/v1/chat/completions"))
        .header("content-type", "application/json")
        .body("{not-valid-json")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

    // 5. MCP HTTP request with JSON-RPC `id: null` or missing `method` never panics.
    let resp = client
        .post(format!("http://{addr}/mcp"))
        .json(&json!({"jsonrpc": "2.0", "id": Value::Null, "method": "tools/call", "params": {"name": "x"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::PRECONDITION_FAILED);

    server.abort();
}

#[tokio::test]
async fn benchmark_proxy_http_replay_and_concurrent_sessions() {
    let mut cassette = Cassette::new("proxy-perf", 0.85);
    let req_body = json!({
        "model": "gpt-4o-mini",
        "messages": [
            {"role": "system", "content": "You are a deterministic benchmark assistant."},
            {"role": "user", "content": "Confirm order ORD-77777 for 25 dollars"}
        ]
    });
    let resp_body = json!({
        "id": "chatcmpl-bench",
        "choices": [{"message": {"role": "assistant", "content": "Confirmed."}}]
    });
    cassette.record_node(
        None,
        InteractionKind::LlmCompletion,
        "You are a deterministic benchmark assistant.\nConfirm order ORD-77777 for 25 dollars",
        &Value::Null,
        req_body.clone(),
        resp_body,
        5,
    );

    let state = Arc::new(Mutex::new(ProxyState {
        cassette,
        current_parent_id: None,
        sessions: std::collections::HashMap::new(),
        chaos: None,
        scrubber: SecretScrubber::default(),
        upstream: None,
        session_locks: SessionLocks::default(),
    }));
    let app = build_router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::new();
    let url = format!("http://{addr}/v1/chat/completions");

    // Warmup
    for i in 0..20 {
        let r = client
            .post(&url)
            .header("x-chronostrace-session", format!("warm-{i}"))
            .json(&req_body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::OK);
    }

    // 1. Sequential loopback HTTP replay latency (200 requests, distinct sessions so each hits root node).
    let seq_iters = 200usize;
    let mut seq_samples = Vec::with_capacity(seq_iters);
    let seq_start = Instant::now();
    for i in 0..seq_iters {
        let t0 = Instant::now();
        let r = client
            .post(&url)
            .header("x-chronostrace-session", format!("seq-{i}"))
            .json(&req_body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), reqwest::StatusCode::OK);
        let _body: Value = r.json().await.unwrap();
        seq_samples.push(t0.elapsed());
    }
    let seq_secs = seq_start.elapsed().as_secs_f64();
    seq_samples.sort_unstable();

    // 2. Concurrent multi-session throughput (8 workers x 40 requests = 320 requests).
    let workers = 8usize;
    let per_worker = 40usize;
    let conc_start = Instant::now();
    let mut handles = Vec::with_capacity(workers);
    for w in 0..workers {
        let client = client.clone();
        let url = url.clone();
        let body = req_body.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..per_worker {
                let r = client
                    .post(&url)
                    .header("x-chronostrace-session", format!("conc-{w}-{i}"))
                    .json(&body)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.status(), reqwest::StatusCode::OK);
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let conc_secs = conc_start.elapsed().as_secs_f64();
    let conc_rps = (workers * per_worker) as f64 / conc_secs.max(1e-9);

    // 3. Streaming SSE parser throughput (10,000 events fed in 128-byte network chunks).
    let mut sse_wire = String::new();
    for i in 0..10_000 {
        sse_wire.push_str(&format!(
            "event: delta\nid: {i}\ndata: {{\"choices\":[{{\"delta\":{{\"content\":\"tok-{i}\"}}}}]}}\r\n\r\n"
        ));
    }
    let sse_bytes = sse_wire.as_bytes();
    let sse_start = Instant::now();
    let parsed = parse_sse_with_chunk_size(sse_bytes, 128);
    let sse_secs = sse_start.elapsed().as_secs_f64();
    assert_eq!(parsed.len(), 10_000);
    let sse_mib_s = sse_bytes.len() as f64 / (1024.0 * 1024.0) / sse_secs.max(1e-9);

    println!();
    println!("ChronosTrace proxy & SSE performance benchmark");
    println!(
        "http_replay_seq: iters={} P50_us={:.2} P95_us={:.2} P99_us={:.2} rps={:.1}",
        seq_iters,
        percentile_us(&seq_samples, 50.0),
        percentile_us(&seq_samples, 95.0),
        percentile_us(&seq_samples, 99.0),
        seq_iters as f64 / seq_secs.max(1e-9),
    );
    println!(
        "http_replay_concurrent: workers={} total_reqs={} elapsed_ms={:.2} rps={:.1}",
        workers,
        workers * per_worker,
        conc_secs * 1_000.0,
        conc_rps,
    );
    println!(
        "sse_parser_10k_events: bytes={} elapsed_ms={:.2} throughput_MiB_s={:.2}",
        sse_bytes.len(),
        sse_secs * 1_000.0,
        sse_mib_s,
    );

    server.abort();
}
