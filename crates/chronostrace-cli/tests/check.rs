use serde_json::Value;
use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
};

fn check(label: &str, transform: impl FnOnce(String) -> String, args: &[&str]) -> Output {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/valid_llm_mcp_workflow.ctrace");
    let candidate =
        std::env::temp_dir().join(format!("ct-check-{}-{label}.ctrace", std::process::id()));
    fs::write(&candidate, transform(fs::read_to_string(&base).unwrap())).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_chronostrace"))
        .arg("check")
        .arg(base)
        .arg(&candidate)
        .args(args)
        .output()
        .unwrap();
    fs::remove_file(candidate).unwrap();
    output
}

#[test]
fn thresholds_are_inclusive_and_local_slowdowns_cannot_hide() {
    let slower = |s: String| {
        s.replace("latency_ms: 15", "latency_ms: 25")
            .replace("latency_ms: 24", "latency_ms: 14")
    };
    assert!(check(
        "boundary",
        slower,
        &[
            "--max-total-increase-ms",
            "0",
            "--max-step-increase-ms",
            "10"
        ]
    )
    .status
    .success());
    let out = check(
        "step",
        slower,
        &["--max-step-increase-ms", "9", "-f", "json"],
    );
    assert_eq!(out.status.code(), Some(2));
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["steps"][1]["slow"], true);
    assert_eq!(report["blocked_steps"], 1);
}

#[test]
fn total_limit_works_beyond_u64() {
    let out = check(
        "total",
        |s| s.replace("latency_ms: 15", "latency_ms: 18446744073709551615"),
        &[
            "--max-total-increase-ms",
            "18446744073709551600",
            "-f",
            "json",
        ],
    );
    assert_eq!(out.status.code(), Some(0));
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["after_ms"], "18446744073709551639");
    let out = check(
        "sum",
        |s| s.replace("latency_ms: 15", "latency_ms: 17"),
        &["--max-total-increase-ms", "1"],
    );
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn summaries_exclude_payloads_and_names() {
    for format in ["terminal", "json", "html"] {
        let out = check(
            format,
            |s| s.replace("Refund approved", "</script>PRIVATE"),
            &["-f", format],
        );
        assert_eq!(out.status.code(), Some(2));
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(text.contains("ResponseDiverged"));
        for secret in [
            "PRIVATE",
            "issue_refund",
            "ORD-40210",
            "valid-llm-mcp-workflow",
            "__REPORT__",
        ] {
            assert!(!text.contains(secret));
        }
    }
}

#[test]
fn malformed_input_is_an_execution_error() {
    let out = check("invalid", |_| String::from("broken"), &["-f", "json"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
}
