use serde_json::Value;
use std::{
    path::PathBuf,
    process::{Command, Output},
};

const FIX: &str = "valid_llm_mcp_workflow.ctrace";
fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
}
fn cli() -> Command {
    Command::new(env!("CARGO_BIN_EXE_chronostrace"))
}
fn check(candidate: &str, args: &[&str], code: i32) -> Output {
    let o = cli()
        .arg("gate")
        .arg("--baseline")
        .arg(fixture(FIX))
        .arg("--candidate")
        .arg(fixture(candidate))
        .args(args)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(code), "{o:?}");
    o
}
#[test]
fn inclusive_budget_and_unknown_usage() {
    let o = check(
        FIX,
        &["--max-latency-ms", "39", "--max-increase-ms", "0"],
        0,
    );
    let r: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(r["candidate_ms"], 39);
    assert!(r["candidate_tokens"].is_null());
    assert_eq!(r["steps"].as_array().unwrap().len(), 2);
    let o = check(FIX, &["--max-latency-ms", "38", "--max-tokens", "99"], 2);
    assert_eq!(
        serde_json::from_slice::<Value>(&o.stdout).unwrap()["failures"],
        serde_json::json!(["latency_budget", "usage_unavailable"])
    );
}
#[test]
fn invalid_input_and_divergence_are_distinct() {
    let bad = check("adversarial_cycle.ctrace", &[], 1);
    assert!(String::from_utf8_lossy(&bad.stderr).contains("CT102"));
    let o = check("valid_sse_v2_stream.ctrace", &["--format", "junit"], 2);
    assert!(String::from_utf8_lossy(&o.stdout).contains("failure message=\"trajectory_diverged\""));
}
#[test]
fn reports_never_echo_cassette_identifiers() {
    let mut cassette = chronostrace_core::Cassette::load_from_file(fixture(FIX)).unwrap();
    cassette.cassette_id = "private-marker".into();
    cassette.nodes[0].response_payload["usage"] = serde_json::json!({"total_tokens":10});
    let path = std::env::temp_dir().join(format!("ct-gate-{}.ctrace", std::process::id()));
    let file = std::fs::File::create_new(&path).unwrap();
    serde_yaml::to_writer(file, &cassette).unwrap();
    for format in ["html", "json", "junit"] {
        let o = cli()
            .arg("gate")
            .arg("--baseline")
            .arg(&path)
            .arg("--candidate")
            .arg(&path)
            .args([
                "--format",
                format,
                "--micro-usd-per-token",
                "3",
                "--max-cost-micro-usd",
                "29",
            ])
            .output()
            .unwrap();
        assert_eq!(o.status.code(), Some(2), "{o:?}");
        let s = String::from_utf8(o.stdout).unwrap();
        assert!(s.contains("cost_budget"));
        for secret in ["private-marker", "ORD-40210", "node_0001", "issue_refund"] {
            assert!(!s.contains(secret));
        }
    }
    let o = cli()
        .args(["verify", "--rescan", "--cassette"])
        .arg(&path)
        .output()
        .unwrap();
    std::fs::remove_file(path).unwrap();
    assert!(o.status.success());
    assert!(!String::from_utf8(o.stdout)
        .unwrap()
        .contains("private-marker"));
}

#[test]
fn invalid_identifiers_stay_out_of_verification_errors() {
    let path = std::env::temp_dir().join(format!("ct-invalid-{}.ctrace", std::process::id()));
    let mut cassette = chronostrace_core::Cassette::load_from_file(fixture(FIX)).unwrap();
    cassette.nodes[0].node_id = "private-marker".into();
    cassette.nodes[0].exact_request_hash.clear();
    serde_yaml::to_writer(std::fs::File::create_new(&path).unwrap(), &cassette).unwrap();
    let o = cli()
        .args(["verify", "--rescan", "--cassette"])
        .arg(&path)
        .output()
        .unwrap();
    std::fs::remove_file(path).unwrap();
    assert_eq!(o.status.code(), Some(1));
    assert!(!String::from_utf8(o.stderr)
        .unwrap()
        .contains("private-marker"));
}
