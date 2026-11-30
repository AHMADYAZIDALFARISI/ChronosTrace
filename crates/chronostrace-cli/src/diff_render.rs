//! Terminal and GitHub-Flavored Markdown renderers for [`TrajectoryDiffReport`].
//!
//! All untrusted cassette fields (`baseline_id`, `candidate_id`, `target_name`,
//! JSON paths and values) are sanitized before output to prevent terminal ANSI
//! escape injection and Markdown table/PR-comment breakout (`SEC-015`).

use chronostrace_core::diff::{DiffKind, TopologyReason, TrajectoryDiffReport};

const RESET: &str = "\x1b[0m";
const BOLD: &str = "\x1b[1m";
const DIM: &str = "\x1b[2m";
const GREEN: &str = "\x1b[32m";
const YELLOW: &str = "\x1b[33m";
const RED: &str = "\x1b[31m";
const CYAN: &str = "\x1b[36m";

/// Strips ASCII/Unicode control characters (including ESC `\x1b`, CR `\r`, BEL
/// `\x07`, and newlines) from untrusted strings before terminal output.
fn sanitize_terminal(input: &str) -> String {
    input
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

/// Sanitizes untrusted strings for safe inline inclusion inside Markdown
/// headings, backticks, and table cells.
fn sanitize_markdown_cell(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for c in input.chars() {
        if c.is_control() {
            out.push(' ');
            continue;
        }
        match c {
            '|' | '`' | '\\' | '<' | '>' | '[' | ']' => {
                out.push('\\');
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

fn topology_reason_label(reason: Option<TopologyReason>) -> &'static str {
    match reason {
        Some(TopologyReason::MissingInCandidate) => "missing in candidate",
        Some(TopologyReason::AddedInCandidate) => "added in candidate",
        Some(TopologyReason::ReorderedOrParentChanged) => "reordered or parent changed",
        Some(TopologyReason::PromptDriftBelowThreshold) => "prompt drift below threshold",
        None => "",
    }
}

/// Renders a colored ANSI terminal report of `report`.
pub fn render_terminal_diff(report: &TrajectoryDiffReport) -> String {
    let mut out = String::new();

    out.push_str(&format!(
        "\n{BOLD}ChronosTrace Trajectory Comparison{RESET}\n"
    ));
    out.push_str(&format!(
        "  Baseline : {CYAN}{}{RESET} ({} steps, {} ms)\n",
        sanitize_terminal(&report.baseline_id),
        report.total_baseline_steps,
        report.baseline_total_latency_ms
    ));
    out.push_str(&format!(
        "  Candidate: {CYAN}{}{RESET} ({} steps, {} ms)\n\n",
        sanitize_terminal(&report.candidate_id),
        report.total_candidate_steps,
        report.candidate_total_latency_ms
    ));

    for (idx, step) in report.steps.iter().enumerate() {
        let is_last = idx + 1 == report.steps.len();
        let branch_glyph = if is_last { "└──" } else { "├──" };
        let pipe_glyph = if is_last { "   " } else { "│  " };

        let (badge, color) = match step.kind {
            DiffKind::Identical => ("EXACT MATCH", GREEN),
            DiffKind::PromptDriftReconciled => ("PROMPT DRIFT (RECONCILED)", YELLOW),
            DiffKind::ToolSchemaMutated => ("TOOL SCHEMA MUTATED", RED),
            DiffKind::ToolArgumentMutated => ("TOOL ARG MUTATED", RED),
            DiffKind::ResponseDiverged => ("RESPONSE DIVERGED", RED),
            DiffKind::TopologyDiverged => ("TOPOLOGY DIVERGED", RED),
        };

        let latency_delta =
            i128::from(step.candidate_latency_ms) - i128::from(step.baseline_latency_ms);
        let latency_str = if latency_delta >= 0 {
            format!("+{latency_delta}ms")
        } else {
            format!("{latency_delta}ms")
        };

        let reason_suffix = match step.topology_reason {
            Some(r) => format!(" [{}]", topology_reason_label(Some(r))),
            None => String::new(),
        };

        out.push_str(&format!(
            "{branch_glyph} Step {:02} [{color}{BOLD}{badge}{RESET}] {BOLD}{}{RESET}{reason_suffix} {DIM}(sim={:.2}, Δt={latency_str}){RESET}\n",
            step.step_index + 1,
            sanitize_terminal(&step.target_name),
            step.prompt_similarity
        ));

        if matches!(
            step.kind,
            DiffKind::ToolSchemaMutated
                | DiffKind::ToolArgumentMutated
                | DiffKind::TopologyDiverged
        ) {
            for delta in &step.argument_deltas {
                let path = sanitize_terminal(&delta.path);
                let base_v = sanitize_terminal(&delta.baseline_value.to_string());
                let cand_v = sanitize_terminal(&delta.candidate_value.to_string());
                out.push_str(&format!("{pipe_glyph}   {RED}- {path}: {base_v}{RESET}\n"));
                out.push_str(&format!(
                    "{pipe_glyph}   {GREEN}+ {path}: {cand_v}{RESET}\n"
                ));
            }
        }

        if step.kind == DiffKind::ResponseDiverged {
            for delta in step.response_deltas.iter().take(4) {
                let path = sanitize_terminal(&delta.path);
                let base_v = sanitize_terminal(&delta.baseline_value.to_string());
                let cand_v = sanitize_terminal(&delta.candidate_value.to_string());
                out.push_str(&format!(
                    "{pipe_glyph}   {YELLOW}~ {path}: {base_v} => {cand_v}{RESET}\n"
                ));
            }
        }
    }

    let verdict = if report.is_compatible() {
        format!("{GREEN}{BOLD}PASS (Trajectory Compatible){RESET}")
    } else {
        format!("{RED}{BOLD}FAIL (Breaking Trajectory Divergence Detected){RESET}")
    };

    out.push_str(&format!(
        "\n{BOLD}Summary:{RESET} {} identical, {} reconciled drift, {} arg/schema mutations, {} response diffs, {} topology breaks -> {verdict}\n",
        report.identical_count,
        report.reconciled_drift_count,
        report.mutated_args_count,
        report.response_diverged_count,
        report.topology_diverged_count
    ));

    out
}

/// Renders a GitHub-Flavored Markdown table summary of `report`.
pub fn render_markdown_diff(report: &TrajectoryDiffReport) -> String {
    let status_icon = if report.is_compatible() { "✅" } else { "❌" };
    let mut md = format!(
        "### {status_icon} ChronosTrace Trajectory Diff: `{}` vs `{}`\n\n",
        sanitize_markdown_cell(&report.baseline_id),
        sanitize_markdown_cell(&report.candidate_id)
    );

    md.push_str("| Step | Target | Classification | Prompt Sim | Latency Delta |\n");
    md.push_str("|---:|---|---|---:|---:|\n");

    for step in &report.steps {
        let base_label = match step.kind {
            DiffKind::Identical => "🟢 Identical",
            DiffKind::PromptDriftReconciled => "🟡 Prompt Drift (Safe)",
            DiffKind::ToolSchemaMutated => "🔴 Tool Schema Mutated",
            DiffKind::ToolArgumentMutated => "🔴 Tool Arg Mutated",
            DiffKind::ResponseDiverged => "🔴 Response Diverged",
            DiffKind::TopologyDiverged => "🔴 Topology Diverged",
        };
        let label = match step.topology_reason {
            Some(r) => format!("{base_label} ({})", topology_reason_label(Some(r))),
            None => base_label.to_string(),
        };
        let delta_ms = i128::from(step.candidate_latency_ms) - i128::from(step.baseline_latency_ms);
        md.push_str(&format!(
            "| {} | `{}` | {} | {:.2} | {:+} ms |\n",
            step.step_index + 1,
            sanitize_markdown_cell(&step.target_name),
            label,
            step.prompt_similarity,
            delta_ms
        ));
    }

    md
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronostrace_core::diff::{StepDiff, TrajectoryDiffReport};
    use chronostrace_core::InteractionKind;

    #[test]
    fn sec015_sanitizes_ansi_escapes_and_markdown_table_injection() {
        let report = TrajectoryDiffReport {
            baseline_id: "base\x1b[32mPASS\x1b[0m".into(),
            candidate_id: "cand`|fake\n![x](https://evil.example)".into(),
            total_baseline_steps: 1,
            total_candidate_steps: 1,
            identical_count: 0,
            reconciled_drift_count: 0,
            mutated_args_count: 0,
            response_diverged_count: 0,
            topology_diverged_count: 1,
            baseline_total_latency_ms: u64::MAX,
            candidate_total_latency_ms: 0,
            steps: vec![StepDiff {
                step_index: 0,
                baseline_node_id: Some("n1".into()),
                candidate_node_id: None,
                interaction_kind: InteractionKind::McpToolCall,
                target_name: "mcp:tools/call(a`|b\n![img](http://evil))".into(),
                kind: DiffKind::TopologyDiverged,
                topology_reason: Some(TopologyReason::MissingInCandidate),
                prompt_similarity: 0.0,
                baseline_latency_ms: u64::MAX,
                candidate_latency_ms: 0,
                argument_deltas: vec![],
                response_deltas: vec![],
            }],
        };

        let term = render_terminal_diff(&report);
        assert!(
            !term.contains("\x1b[32mPASS"),
            "untrusted ANSI sequence must be stripped from terminal output"
        );

        let md = render_markdown_diff(&report);
        // Header + blank + table header + separator + 1 row = 5 non-empty lines max;
        // injected newlines must not split rows.
        let table_rows: Vec<&str> = md.lines().filter(|l| l.starts_with('|')).collect();
        assert_eq!(table_rows.len(), 3, "Markdown table must stay intact: {md}");
        assert!(md.contains("\\|"), "pipe must be escaped in Markdown cells");
    }
}
