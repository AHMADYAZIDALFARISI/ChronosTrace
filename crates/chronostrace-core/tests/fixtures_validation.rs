//! Fixture integrity and adversarial cassette validation tests.

use chronostrace_core::{Cassette, InteractionKind, TraceError};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("tests")
        .join("fixtures")
}

fn build_valid_llm_mcp_cassette() -> Cassette {
    let mut c = Cassette::new("valid-llm-mcp-workflow", 0.85);
    c.metadata.created_at = "2026-01-01T00:00:00Z".to_string();
    c.metadata.scrubbed = true;
    c.metadata.scrubber_policy_version = "1.3.0-entropy-regex-jwt-url".to_string();

    let tools = json!([
        {"name": "lookup_order", "description": "Look up customer order status"},
        {"name": "issue_refund", "description": "Issue refund for a verified order"}
    ]);
    let llm_prompt = "You are a refund specialist.\nCustomer requested refund for order ORD-40210 amount 45 dollars.";
    let llm_req = json!({
        "model": "gpt-4o-mini",
        "temperature": 0.0,
        "messages": [
            {"role": "system", "content": "You are a refund specialist."},
            {"role": "user", "content": "Customer requested refund for order ORD-40210 amount 45 dollars."}
        ],
        "tools": tools
    });
    let llm_resp = json!({
        "id": "chatcmpl-fixture-1",
        "choices": [{
            "message": {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "id": "call_1",
                    "type": "function",
                    "function": {"name": "issue_refund", "arguments": "{\"order_id\":\"ORD-40210\",\"amount\":45}"}
                }]
            }
        }]
    });
    let n1 = c.record_node(
        None,
        InteractionKind::LlmCompletion,
        llm_prompt,
        &tools,
        llm_req,
        llm_resp,
        24,
    );

    let mcp_req = json!({
        "jsonrpc": "2.0",
        "method": "tools/call",
        "params": {"name": "issue_refund", "arguments": {"order_id": "ORD-40210", "amount": 45}}
    });
    let mcp_resp = json!({
        "jsonrpc": "2.0",
        "result": {"content": [{"type": "text", "text": "Refund approved for ORD-40210"}]}
    });
    let mut headers = BTreeMap::new();
    headers.insert("content-type".to_string(), "application/json".to_string());
    c.record_node_full(
        Some(n1),
        InteractionKind::McpToolCall,
        "tools/call issue_refund ORD-40210 45",
        &json!({"method": "tools/call", "tool": "issue_refund"}),
        mcp_req,
        mcp_resp,
        15,
        Some(200),
        Some(headers),
    );
    c
}

fn build_valid_sse_v2_cassette() -> Cassette {
    let mut c = Cassette::new("valid-sse-v2-stream", 0.85);
    c.metadata.created_at = "2026-01-01T00:00:00Z".to_string();
    c.metadata.scrubbed = true;
    c.metadata.scrubber_policy_version = "1.3.0-entropy-regex-jwt-url".to_string();

    let req = json!({
        "model": "gpt-4o-mini",
        "stream": true,
        "messages": [{"role": "user", "content": "Stream refund status for order ORD-40210"}]
    });
    let resp = json!({
        "_chronostrace_sse": {
            "version": 2,
            "events": [
                {"event": "message", "id": "1", "data": "{\"choices\":[{\"delta\":{\"content\":\"Approved \"}}]}"},
                {"event": "message", "id": "2", "data": "{\"choices\":[{\"delta\":{\"content\":\"for ORD-40210.\"}}]}"},
                {"data": "[DONE]"}
            ]
        }
    });
    let mut headers = BTreeMap::new();
    headers.insert("content-type".to_string(), "text/event-stream".to_string());
    c.record_node_full(
        None,
        InteractionKind::LlmCompletion,
        "Stream refund status for order ORD-40210",
        &Value::Null,
        req,
        resp,
        31,
        Some(200),
        Some(headers),
    );
    c
}

#[test]
fn valid_fixtures_load_and_match_canonical_definitions() {
    let dir = fixtures_dir();
    let wf_path = dir.join("valid_llm_mcp_workflow.ctrace");
    let sse_path = dir.join("valid_sse_v2_stream.ctrace");

    if std::env::var("CHRONOSTRACE_UPDATE_FIXTURES").as_deref() == Ok("1") {
        std::fs::create_dir_all(&dir).unwrap();
        build_valid_llm_mcp_cassette()
            .save_to_file(&wf_path)
            .unwrap();
        build_valid_sse_v2_cassette()
            .save_to_file(&sse_path)
            .unwrap();
    }

    let wf = Cassette::load_from_file(&wf_path).expect("valid workflow fixture must load");
    assert_eq!(wf.nodes.len(), 2);
    assert_eq!(wf.nodes[0].response_status, None);
    assert_eq!(wf.nodes[1].response_status, Some(200));

    let wf_yaml = std::fs::read_to_string(&wf_path).unwrap();
    assert!(
        !wf_yaml.contains("response_status: null"),
        "serialized cassette must omit null response_status"
    );

    let sse = Cassette::load_from_file(&sse_path).expect("valid SSE v2 fixture must load");
    assert_eq!(sse.nodes.len(), 1);
    assert_eq!(sse.nodes[0].response_status, Some(200));
}

#[test]
fn adversarial_fixtures_are_rejected() {
    let dir = fixtures_dir();

    let cycle_err = Cassette::load_from_file(dir.join("adversarial_cycle.ctrace"))
        .expect_err("cyclic DAG fixture must fail validation");
    assert!(
        matches!(cycle_err, TraceError::InvalidDag(_)),
        "expected InvalidDag error for cyclic fixture, got {cycle_err:?}"
    );

    let tamper_err = Cassette::load_from_file(dir.join("adversarial_tampered_hash.ctrace"))
        .expect_err("tampered exact_request_hash fixture must fail integrity validation");
    assert!(
        matches!(tamper_err, TraceError::InvalidDag(_)),
        "expected InvalidDag error for tampered hash fixture, got {tamper_err:?}"
    );
}
