use chronostrace_core::{diff::diff_cassettes, Cassette, InteractionKind};
use serde_json::{json, Value};
use std::{io::Write, path::PathBuf, process::ExitCode};

#[derive(Clone, clap::ValueEnum)]
enum Format {
    Json,
    Junit,
    Html,
}

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    baseline: PathBuf,
    #[arg(long)]
    candidate: PathBuf,
    /// Maximum sum of recorded node latencies, including tools.
    #[arg(long)]
    max_latency_ms: Option<u64>,
    /// Maximum increase in summed latency over baseline.
    #[arg(long)]
    max_increase_ms: Option<u64>,
    /// Fail closed when any LLM response lacks supported usage data.
    #[arg(long)]
    max_tokens: Option<u64>,
    /// Blended price in USD microdollars per token (= dollars per million tokens).
    #[arg(long)]
    micro_usd_per_token: Option<u64>,
    #[arg(long, requires = "micro_usd_per_token")]
    max_cost_micro_usd: Option<u64>,
    /// Reject even reconciled prompt drift.
    #[arg(long)]
    strict: bool,
    #[arg(long, value_enum, default_value = "json")]
    format: Format,
}

fn display_latency(present: bool, ms: u64) -> String {
    if present {
        format!("{ms} ms")
    } else {
        "absent".into()
    }
}

fn usage(response: &Value) -> Option<u64> {
    if let Some(metadata) = response.get("usageMetadata") {
        return metadata.get("totalTokenCount")?.as_u64();
    }
    if let Some(prompt) = response.get("prompt_eval_count") {
        return prompt
            .as_u64()?
            .checked_add(response.get("eval_count")?.as_u64()?);
    }
    let u = response.get("usage")?;
    if let Some(total) = u.get("total_tokens") {
        return total.as_u64();
    }
    let total = u
        .get("input_tokens")?
        .as_u64()?
        .checked_add(u.get("output_tokens")?.as_u64()?)?;
    // Anthropic reports cache reads and writes separately from uncached input.
    ["cache_creation_input_tokens", "cache_read_input_tokens"]
        .iter()
        .try_fold(total, |sum, key| match u.get(*key) {
            Some(value) => sum.checked_add(value.as_u64()?),
            None => Some(sum),
        })
}

fn tokens(c: &Cassette) -> Option<u64> {
    c.nodes
        .iter()
        .filter(|n| n.kind == InteractionKind::LlmCompletion)
        .try_fold(0u64, |sum, n| sum.checked_add(usage(&n.response_payload)?))
}

fn latency(c: &Cassette) -> Result<u64, &'static str> {
    c.nodes
        .iter()
        .try_fold(0u64, |sum, n| sum.checked_add(n.recorded_latency_ms))
        .ok_or("CT103 latency overflow")
}

pub fn run(a: Args) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let b = Cassette::load_from_file(a.baseline)
        .map_err(|_| "CT101 invalid baseline; check path and run verify locally")?;
    let c = Cassette::load_from_file(a.candidate)
        .map_err(|_| "CT102 invalid candidate; check path and run verify locally")?;
    let before = latency(&b)?;
    let after = latency(&c)?;
    let report = diff_cassettes(&b, &c);
    let count = tokens(&c);
    let cost = count
        .zip(a.micro_usd_per_token)
        .and_then(|(n, p)| n.checked_mul(p));
    let mut failures = Vec::new();
    if b.nodes.is_empty() || c.nodes.is_empty() {
        failures.push("empty_trace")
    }
    if !report.is_compatible() {
        failures.push("trajectory_diverged")
    }
    if a.strict && report.reconciled_drift_count > 0 {
        failures.push("prompt_drift")
    }
    if a.max_latency_ms.is_some_and(|n| after > n) {
        failures.push("latency_budget")
    }
    if a.max_increase_ms
        .is_some_and(|n| after.saturating_sub(before) > n)
    {
        failures.push("latency_increase")
    }
    if let Some(limit) = a.max_tokens {
        match count {
            None => failures.push("usage_unavailable"),
            Some(n) if n > limit => failures.push("token_budget"),
            _ => (),
        }
    }
    if let Some(limit) = a.max_cost_micro_usd {
        match cost {
            None => failures.push("cost_unavailable"),
            Some(n) if n > limit => failures.push("cost_budget"),
            _ => (),
        }
    }
    let passed = failures.is_empty();
    let summary = if passed {
        "PASS".into()
    } else {
        failures.join(", ")
    };
    let mut out = std::io::stdout().lock();
    // Only fixed enum names, policy codes and numbers may enter exported reports.
    match a.format {
        Format::Junit => {
            writeln!(
                out,
                r#"<testsuite name="ChronosTrace" tests="1" failures="{}"><testcase name="gate">"#,
                u8::from(!passed)
            )?;
            if !passed {
                writeln!(out, r#"<failure message="{summary}"/>"#)?;
            }
            writeln!(out, "</testcase></testsuite>")?;
        }
        Format::Json => {
            let steps: Vec<_> = report.steps.iter().map(|s| json!({
              "index":s.step_index,"transport":s.interaction_kind,"change":s.kind,"reason":s.topology_reason,
              "baseline_ms":s.baseline_node_id.as_ref().map(|_|s.baseline_latency_ms),
              "candidate_ms":s.candidate_node_id.as_ref().map(|_|s.candidate_latency_ms)
            })).collect();
            serde_json::to_writer(
                &mut out,
                &json!({"schema_version":1,"passed":passed,"failures":failures,
            "baseline_ms":before,"candidate_ms":after,"baseline_tokens":tokens(&b),"candidate_tokens":count,
            "estimated_micro_usd":cost,"steps":steps}),
            )?;
            writeln!(out)?;
        }
        Format::Html => {
            writeln!(out, "{}", include_str!("gate.html"))?;
            writeln!(out,"<h1>{summary}</h1><p>Recorded latency · {before} → {after} ms</p><p>Candidate tokens · {} &nbsp; Estimated µUSD · {}</p>",json!(count),json!(cost))?;
            writeln!(
                out,
                r#"<input type="checkbox" id="filter"><label for="filter"> Hide unchanged steps</label>"#
            )?;
            for s in report.steps {
                let class = if s.kind == chronostrace_core::diff::DiffKind::Identical
                    && s.baseline_latency_ms == s.candidate_latency_ms
                {
                    "same"
                } else {
                    "changed"
                };
                writeln!(
                    out,
                    r#"<details class="{class}"><summary>#{} · {:?} · {:?}</summary>Baseline {} → candidate {}. {}</details>"#,
                    s.step_index,
                    s.interaction_kind,
                    s.kind,
                    display_latency(s.baseline_node_id.is_some(), s.baseline_latency_ms),
                    display_latency(s.candidate_node_id.is_some(), s.candidate_latency_ms),
                    s.topology_reason
                        .map(|r| format!("{r:?}"))
                        .unwrap_or_default()
                )?;
            }
            writeln!(out, "</main></body></html>")?;
        }
    }
    out.flush()?;
    Ok(ExitCode::from(if passed { 0 } else { 2 }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn supported_and_invalid_usage() {
        assert_eq!(
            usage(&json!({"usageMetadata":{"totalTokenCount":16}})),
            Some(16)
        );
        assert_eq!(
            usage(&json!({"prompt_eval_count":3,"eval_count":7})),
            Some(10)
        );
        assert_eq!(
            usage(
                &json!({"usage":{"input_tokens":2,"output_tokens":1,"cache_creation_input_tokens":4,"cache_read_input_tokens":5}})
            ),
            Some(12)
        );
        assert_eq!(
            usage(&json!({"usage":{"input_tokens":4,"output_tokens":7}})),
            Some(11)
        );
        assert_eq!(usage(&json!({"usage":{"total_tokens":0}})), Some(0));
        assert_eq!(usage(&json!({"usage":{"total_tokens":-2}})), None);
        assert_eq!(
            usage(&json!({"usage":{"input_tokens":u64::MAX,"output_tokens":1}})),
            None
        );
        assert_eq!(usage(&json!({"usage":{"input_tokens":1}})), None);
    }
}
