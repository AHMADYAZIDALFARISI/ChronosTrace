use chronostrace_core::{
    diff::{diff_cassettes, DiffKind},
    Cassette,
};
use clap::{Args, ValueEnum};
use serde_json::json;
use std::{path::PathBuf, process::ExitCode};

#[derive(Clone, ValueEnum)]
enum Format {
    Terminal,
    Json,
    Html,
}

#[derive(Args)]
pub(super) struct Check {
    baseline: PathBuf,
    candidate: PathBuf,
    /// Fail even on reconciled wording changes.
    #[arg(long)]
    strict: bool,
    /// Maximum increase in the sum of recorded step durations (ms).
    #[arg(long)]
    max_total_increase_ms: Option<u64>,
    /// Maximum increase for any aligned step (ms).
    #[arg(long)]
    max_step_increase_ms: Option<u64>,
    #[arg(short,long,value_enum,default_value_t=Format::Terminal)]
    format: Format,
}

impl Check {
    pub(super) fn run(self) -> Result<ExitCode, Box<dyn std::error::Error>> {
        let base = Cassette::load_from_file(self.baseline)?;
        let candidate = Cassette::load_from_file(self.candidate)?;
        if base.nodes.is_empty() {
            return Err("empty regression baseline".into());
        }
        let report = diff_cassettes(&base, &candidate);
        // Compute in u128 so saturated u64 totals cannot mask regressions.
        let sum = |c: &Cassette| {
            c.nodes
                .iter()
                .map(|n| u128::from(n.recorded_latency_ms))
                .sum::<u128>()
        };
        let before = sum(&base);
        let after = sum(&candidate);
        let over_total = self
            .max_total_increase_ms
            .is_some_and(|n| after.saturating_sub(before) > u128::from(n));
        let mut blocked = 0;
        let mut rows = Vec::with_capacity(report.steps.len());
        for step in &report.steps {
            let slow = step.baseline_node_id.is_some()
                && step.candidate_node_id.is_some()
                && self.max_step_increase_ms.is_some_and(|n| {
                    step.candidate_latency_ms
                        .saturating_sub(step.baseline_latency_ms)
                        > n
                });
            let failed = slow
                || match step.kind {
                    DiffKind::Identical => false,
                    DiffKind::PromptDriftReconciled => self.strict,
                    _ => true,
                };
            blocked += usize::from(failed);
            // Only enumerations, booleans and counts enter export formats.
            // Even target names, JSON paths and cassette identifiers can contain secrets.
            rows.push(json!({
                "step":step.step_index+1,"interaction":step.interaction_kind,"kind":step.kind,
                "reason":step.topology_reason,"slow":slow,"failed":failed,
                "before_ms":step.baseline_latency_ms.to_string(),"after_ms":step.candidate_latency_ms.to_string(),
                "request_changes":step.argument_deltas.len(),"response_changes":step.response_deltas.len()
            }));
        }
        let passed = blocked == 0 && !over_total;
        let summary = json!({"version":1,"passed":passed,"blocked_steps":blocked,"over_total":over_total,
            "before_ms":before.to_string(),"after_ms":after.to_string(),"strict":self.strict,
            "max_total_increase_ms":self.max_total_increase_ms.map(|n|n.to_string()),
            "max_step_increase_ms":self.max_step_increase_ms.map(|n|n.to_string()),"steps":rows});
        match self.format {
            Format::Json => println!("{summary}"),
            Format::Html => println!(
                "{}",
                include_str!("check.html")
                    .replace("__REPORT__", &summary.to_string().replace('<', "\\u003c"))
            ),
            Format::Terminal => {
                println!(
                    "{}  |  {} steps  |  {blocked} blocked  |  {before} -> {after} ms",
                    if passed { "PASS" } else { "FAIL" },
                    report.steps.len()
                );
                if over_total {
                    println!("Total latency budget exceeded");
                }
                for row in rows
                    .iter()
                    .filter(|r| r["failed"] == true || r["kind"] != "Identical")
                {
                    println!(
                        "#{} {} · {}{}{} ({} -> {} ms)",
                        row["step"],
                        row["interaction"].as_str().unwrap_or_default(),
                        row["kind"].as_str().unwrap_or_default(),
                        if row["slow"] == true { " · slow" } else { "" },
                        if row["failed"] == true {
                            " · blocked"
                        } else {
                            ""
                        },
                        row["before_ms"].as_str().unwrap_or_default(),
                        row["after_ms"].as_str().unwrap_or_default()
                    );
                }
            }
        }
        Ok(ExitCode::from(if passed { 0 } else { 2 }))
    }
}
