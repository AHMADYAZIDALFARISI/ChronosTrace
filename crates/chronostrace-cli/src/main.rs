mod diff_render;
mod gate;
mod workflow;

use chronostrace_chaos::{ChaosEngine, ChaosProfile, FaultKind};
use chronostrace_core::diff::{diff_cassettes, TrajectoryDiffReport};
use chronostrace_core::{compute_safety_critical_hash, sha256_canonical_json, Cassette};
use chronostrace_proxy::http_record::{
    scrub_sse_data, sse_chunks_from_payload, sse_events_from_payload,
};
use chronostrace_proxy::mcp_stdio::{run_mcp_stdio_wrapper, McpStdioConfig, McpWrapMode};
use chronostrace_proxy::{build_router_with_options, ProxyState, SessionLocks, UpstreamTarget};
use chronostrace_scrub::{is_sensitive_key, SecretScrubber};
use clap::{Parser, Subcommand, ValueEnum};
use diff_render::{render_markdown_diff, render_terminal_diff};
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

#[derive(Parser)]
#[command(
    name = "chronostrace",
    version,
    about = "Deterministic VCR replay, trajectory diffing & chaos fault injector for AI & MCP workflows"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, ValueEnum)]
enum ReplayModeArg {
    Replay,
    Record,
}

#[derive(Clone, ValueEnum)]
enum WrapModeArg {
    Record,
    Replay,
    Passthrough,
}

/// Chaos fault profiles, shared by `replay` (HTTP) and `mcp-wrap` (stdio frames).
#[derive(Clone, ValueEnum, PartialEq, Eq)]
enum ChaosProfileArg {
    #[value(name = "http-429")]
    Http429,
    #[value(name = "latency")]
    Latency,
    #[value(name = "truncated")]
    Truncated,
    #[value(name = "drop-field")]
    DropField,
    #[value(name = "service-503")]
    Service503,
}

impl ChaosProfileArg {
    fn name(&self) -> &'static str {
        match self {
            ChaosProfileArg::Http429 => "http-429",
            ChaosProfileArg::Latency => "latency",
            ChaosProfileArg::Truncated => "truncated",
            ChaosProfileArg::DropField => "drop-field",
            ChaosProfileArg::Service503 => "service-503",
        }
    }
}

/// Chaos flags, flattened into both `replay` and `mcp-wrap` so both transports
/// expose an identical configuration surface.
#[derive(clap::Args)]
struct ChaosArgs {
    #[arg(long)]
    chaos_profile: Option<ChaosProfileArg>,
    #[arg(long)]
    chaos_probability: Option<f64>,
    #[arg(long, default_value_t = 42)]
    chaos_seed: u64,
    #[arg(long)]
    chaos_field: Option<String>,
    #[arg(long)]
    chaos_delay_ms: Option<u64>,
    #[arg(long)]
    chaos_keep_ratio: Option<f32>,
}

/// Custom redaction patterns, flattened into `replay`, `mcp-wrap`, and `verify`.
#[derive(clap::Args)]
struct RedactArgs {
    #[arg(long)]
    redact_regex: Vec<String>,
}

fn parse_redact_patterns(args: &RedactArgs) -> Result<Vec<regex::Regex>, String> {
    let mut out = Vec::new();
    for (index, pattern) in args.redact_regex.iter().enumerate() {
        out.push(
            regex::Regex::new(pattern)
                .map_err(|_| format!("CT204 invalid --redact-regex at index {index}"))?,
        );
    }
    Ok(out)
}

fn build_scrubber(args: &RedactArgs) -> Result<SecretScrubber, String> {
    Ok(SecretScrubber::new().with_extra_patterns(&parse_redact_patterns(args)?))
}

fn validate_similarity_threshold(threshold: f64) -> Result<f64, String> {
    if !threshold.is_finite() || !(0.5..=1.0).contains(&threshold) {
        return Err(format!(
            "--similarity-threshold must be finite and between 0.5 and 1.0 (got {threshold})"
        ));
    }
    Ok(threshold)
}

fn build_chaos(args: &ChaosArgs) -> Result<Option<ChaosEngine>, String> {
    let (profile, probability) = match (&args.chaos_profile, args.chaos_probability) {
        (None, None) => return Ok(None),
        (None, Some(_)) => {
            return Err("--chaos-probability requires --chaos-profile".to_string());
        }
        (Some(_), None) => {
            return Err("--chaos-profile requires --chaos-probability".to_string());
        }
        (Some(p), Some(prob)) => (p.clone(), prob),
    };
    if !probability.is_finite() || !(0.0..=1.0).contains(&probability) {
        return Err(format!(
            "--chaos-probability must be between 0.0 and 1.0 (got {probability})"
        ));
    }
    if args.chaos_delay_ms.is_some() && profile != ChaosProfileArg::Latency {
        return Err("--chaos-delay-ms only applies to --chaos-profile latency".to_string());
    }
    if args.chaos_keep_ratio.is_some() && profile != ChaosProfileArg::Truncated {
        return Err("--chaos-keep-ratio only applies to --chaos-profile truncated".to_string());
    }
    if args.chaos_field.is_some() && profile != ChaosProfileArg::DropField {
        return Err("--chaos-field only applies to --chaos-profile drop-field".to_string());
    }
    if let Some(ratio) = args.chaos_keep_ratio {
        if !ratio.is_finite() || !(0.1..=0.9).contains(&ratio) {
            return Err(format!(
                "--chaos-keep-ratio must be finite and between 0.1 and 0.9 (got {ratio})"
            ));
        }
    }
    let fault = match &profile {
        ChaosProfileArg::Http429 => FaultKind::Http429RateLimit {
            retry_after_secs: 60,
        },
        ChaosProfileArg::Latency => FaultKind::LatencySpike {
            delay_ms: args.chaos_delay_ms.unwrap_or(500),
        },
        ChaosProfileArg::Truncated => FaultKind::TruncatedJsonPayload {
            keep_ratio: args.chaos_keep_ratio.unwrap_or(0.5),
        },
        ChaosProfileArg::DropField => FaultKind::DropSchemaField {
            field_name: args
                .chaos_field
                .clone()
                .ok_or("--chaos-profile drop-field requires --chaos-field <NAME>".to_string())?,
        },
        ChaosProfileArg::Service503 => FaultKind::ServiceUnavailable503,
    };
    Ok(Some(ChaosEngine::new(ChaosProfile {
        name: format!("cli_{}", profile.name()),
        seed: args.chaos_seed,
        probability,
        fault,
    })))
}

#[derive(Clone, ValueEnum)]
enum DiffFormatArg {
    Terminal,
    Markdown,
    Json,
}

#[derive(Subcommand)]
enum Commands {
    /// Inspect a payload-free timeline and parent links offline.
    Timeline(workflow::Timeline),
    /// Create an independent replay branch without overwriting existing files.
    Fork(workflow::Fork),
    /// Check this binary and optionally validate a recording.
    Doctor {
        #[arg(long)]
        cassette: Option<PathBuf>,
    },
    /// Compare two recordings against offline regression budgets.
    Gate(gate::Args),
    /// Start deterministic offline HTTP replay proxy (or live HTTP recorder) for LLM & MCP calls
    Replay {
        #[arg(short, long)]
        cassette: PathBuf,
        #[arg(short, long, default_value = "127.0.0.1:8787")]
        bind: String,
        /// Explicitly allow binding outside loopback (e.g. 0.0.0.0).
        /// WARNING: the proxy is unauthenticated; use only in isolated networks.
        #[arg(long, default_value_t = false)]
        allow_non_loopback: bool,
        /// Print `CHRONOSTRACE_LISTENING=http://<addr>` to stdout once bound
        /// (used by SDKs with `--bind 127.0.0.1:0` to avoid ephemeral-port races).
        #[arg(long, default_value_t = false)]
        print_bind_addr: bool,
        #[command(flatten)]
        chaos: ChaosArgs,
        #[command(flatten)]
        redact: RedactArgs,
        /// Replay recorded responses (default), or forward to a live upstream
        /// and record scrubbed traffic into the cassette.
        #[arg(short, long, value_enum, default_value_t = ReplayModeArg::Replay)]
        mode: ReplayModeArg,
        /// Upstream base URL for record mode, e.g. http://127.0.0.1:8000.
        #[arg(long)]
        upstream: Option<String>,
        /// Similarity threshold for a cassette created fresh in record mode.
        #[arg(long, default_value_t = 0.85)]
        similarity_threshold: f64,
    },
    /// Wrap an MCP stdio server for recording, offline replay, or chaos injection
    McpWrap {
        #[arg(short, long)]
        cassette: PathBuf,
        #[arg(short, long, value_enum, default_value_t = WrapModeArg::Replay)]
        mode: WrapModeArg,
        #[arg(long, default_value_t = 0.85)]
        similarity_threshold: f64,
        #[arg(long, default_value_t = false)]
        simulate_latency: bool,
        #[command(flatten)]
        chaos: ChaosArgs,
        #[command(flatten)]
        redact: RedactArgs,
        #[arg(last = true)]
        child_command: Vec<String>,
    },
    /// Compare two .ctrace cassettes and detect trajectory regressions
    Diff {
        baseline: PathBuf,
        candidate: PathBuf,
        #[arg(short, long, value_enum, default_value_t = DiffFormatArg::Terminal)]
        format: DiffFormatArg,
        #[arg(
            long,
            default_value_t = true,
            default_missing_value = "true",
            num_args = 0..=1,
            require_equals = true
        )]
        fail_on_divergence: bool,
    },
    /// Verify cassette DAG/hash integrity and scrub status (--rescan re-checks all payloads and headers)
    Verify {
        #[arg(short, long)]
        cassette: PathBuf,
        /// Re-scan every stored payload, SSE event, header, and identifier with
        /// the scrubber and exit 2 if any hits remain.
        #[arg(long, default_value_t = false)]
        rescan: bool,
        /// Exit with code 2 when `metadata.scrubbed` is false (recommended for CI gates).
        #[arg(long, default_value_t = false)]
        require_scrubbed: bool,
        #[command(flatten)]
        redact: RedactArgs,
    },
}

fn validate_bind_address(bind: &str, allow_non_loopback: bool) -> Result<(), String> {
    if allow_non_loopback {
        return Ok(());
    }
    if let Ok(addr) = bind.parse::<SocketAddr>() {
        if !addr.ip().is_loopback() {
            return Err(format!(
                "refusing to bind unauthenticated proxy to non-loopback address {addr}; pass --allow-non-loopback to opt in explicitly"
            ));
        }
        return Ok(());
    }
    // Hostname form such as `localhost:8787`: reject obvious non-loopback hosts early.
    let host = bind
        .rsplit_once(':')
        .map(|(h, _)| h)
        .unwrap_or(bind)
        .trim_matches(['[', ']']);
    if !host.eq_ignore_ascii_case("localhost") && host != "127.0.0.1" && host != "::1" {
        return Err(format!(
            "refusing to bind unauthenticated proxy to non-loopback host '{host}'; pass --allow-non-loopback to opt in explicitly"
        ));
    }
    Ok(())
}

/// Re-scrubs pre-existing nodes when appending to a cassette that was not
/// previously marked scrubbed, preventing metadata laundering (`SEC-007`).
fn rescrub_unscrubbed_cassette(cassette: &mut Cassette, scrubber: &SecretScrubber) {
    if cassette.metadata.scrubbed || cassette.nodes.is_empty() {
        return;
    }
    for node in &mut cassette.nodes {
        node.request_payload = scrubber.scrub_json(&node.request_payload);
        node.response_payload = scrubber.scrub_json(&node.response_payload);
        if let Some(ref headers) = node.response_headers {
            node.response_headers = Some(scrubber.scrub_headers(headers));
        }
        node.exact_request_hash = sha256_canonical_json(&node.request_payload);
        node.safety_critical_hash = compute_safety_critical_hash(&node.request_payload);
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();

    match execute_cli(cli).await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("Error: {err}");
            ExitCode::from(1)
        }
    }
}

async fn execute_cli(cli: Cli) -> Result<ExitCode, Box<dyn std::error::Error>> {
    match cli.command {
        Commands::Timeline(args) => workflow::timeline(args),
        Commands::Fork(args) => workflow::fork(args),
        Commands::Doctor { cassette } => workflow::doctor(cassette),
        Commands::Gate(args) => gate::run(args),
        Commands::Replay {
            cassette,
            bind,
            allow_non_loopback,
            print_bind_addr,
            chaos,
            redact,
            mode,
            upstream,
            similarity_threshold,
        } => {
            let similarity_threshold = validate_similarity_threshold(similarity_threshold)?;
            validate_bind_address(&bind, allow_non_loopback)?;

            let is_record = matches!(mode, ReplayModeArg::Record);
            let upstream_target = if is_record {
                let base = upstream.ok_or("record mode requires --upstream <base-url>")?;
                Some(UpstreamTarget::new(&base)?)
            } else {
                None
            };

            let chaos = build_chaos(&chaos).map_err(|e| format!("chaos config: {e}"))?;
            let scrubber = build_scrubber(&redact).map_err(|e| format!("redact config: {e}"))?;

            let mut loaded = if cassette.exists() {
                Cassette::load_from_file(&cassette)?
            } else if is_record {
                let stem = cassette
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("chronostrace");
                Cassette::new(stem.to_string(), similarity_threshold)
            } else {
                return Err(format!("cassette not found: {}", cassette.display()).into());
            };

            if is_record {
                rescrub_unscrubbed_cassette(&mut loaded, &scrubber);
            }

            let initial_parent = if is_record {
                loaded.nodes.last().map(|n| n.node_id.clone())
            } else {
                None
            };

            let state = Arc::new(Mutex::new(ProxyState {
                cassette: loaded,
                current_parent_id: initial_parent,
                sessions: std::collections::HashMap::new(),
                scrubber,
                chaos,
                upstream: upstream_target,
                session_locks: SessionLocks::default(),
            }));

            let state_for_save = state.clone();
            let app = build_router_with_options(state, !allow_non_loopback);
            let listener = tokio::net::TcpListener::bind(&bind).await?;
            let actual_addr = listener.local_addr()?;
            if !allow_non_loopback && !actual_addr.ip().is_loopback() {
                return Err(format!(
                    "resolved bind address {actual_addr} is non-loopback; pass --allow-non-loopback to opt in explicitly"
                )
                .into());
            }
            if allow_non_loopback && !actual_addr.ip().is_loopback() {
                tracing::warn!(
                    "ChronosTrace proxy bound to non-loopback address {actual_addr}; traffic is unauthenticated"
                );
            }
            if print_bind_addr {
                println!("CHRONOSTRACE_LISTENING=http://{actual_addr}");
                let _ = std::io::stdout().flush();
            }
            tracing::info!(
                "ChronosTrace HTTP {} daemon listening on http://{actual_addr}",
                if is_record { "record" } else { "replay" }
            );
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await?;
            if is_record {
                let mut guard = state_for_save
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let policy = guard.scrubber.policy_version();
                let redactions = guard.scrubber.total_redactions();
                guard.cassette.mark_scrubbed(policy, redactions);
                guard.cassette.save_to_file(&cassette)?;
                tracing::info!(
                    "ChronosTrace recorded cassette saved to {} ({} nodes)",
                    cassette.display(),
                    guard.cassette.nodes.len()
                );
            }
            Ok(ExitCode::SUCCESS)
        }

        Commands::McpWrap {
            cassette,
            mode,
            similarity_threshold,
            simulate_latency,
            chaos,
            redact,
            child_command,
        } => {
            let similarity_threshold = validate_similarity_threshold(similarity_threshold)?;
            let wrap_mode = match mode {
                WrapModeArg::Record => McpWrapMode::Record,
                WrapModeArg::Replay => McpWrapMode::Replay,
                WrapModeArg::Passthrough => McpWrapMode::PassthroughOnMiss,
            };

            let chaos = build_chaos(&chaos).map_err(|e| format!("chaos config: {e}"))?;
            let extra_patterns =
                parse_redact_patterns(&redact).map_err(|e| format!("redact config: {e}"))?;

            let cfg = McpStdioConfig {
                mode: wrap_mode,
                cassette_path: cassette,
                similarity_threshold,
                simulate_recorded_latency: simulate_latency,
                chaos,
                extra_patterns,
                child_command,
            };

            // Tokio's blocking stdin thread can keep the runtime alive if the
            // host leaves stdin open after the child exits cleanly or crashes
            // (MCP-003). Flush stdio and exit directly on both outcomes once
            // cassette persistence and child reaping are complete.
            match run_mcp_stdio_wrapper(cfg).await {
                Ok(()) => {
                    let _ = std::io::stdout().flush();
                    let _ = std::io::stderr().flush();
                    std::process::exit(0);
                }
                Err(e) => {
                    eprintln!("Error: {e:?}");
                    let _ = std::io::stderr().flush();
                    std::process::exit(1);
                }
            }
        }

        Commands::Diff {
            baseline,
            candidate,
            format,
            fail_on_divergence,
        } => {
            let base_cassette = Cassette::load_from_file(&baseline)?;
            let cand_cassette = Cassette::load_from_file(&candidate)?;
            let report = diff_cassettes(&base_cassette, &cand_cassette);

            match format {
                DiffFormatArg::Terminal => print!("{}", render_terminal_diff(&report)),
                DiffFormatArg::Markdown => println!("{}", render_markdown_diff(&report)),
                DiffFormatArg::Json => println!("{}", serde_json::to_string_pretty(&report)?),
            }

            Ok(ExitCode::from(diff_exit_code(&report, fail_on_divergence)))
        }

        Commands::Verify {
            cassette,
            rescan,
            require_scrubbed,
            redact,
        } => {
            let loaded = Cassette::load_from_file(&cassette).map_err(|error| {
                use chronostrace_core::TraceError;
                // Parser and validation messages may contain untrusted identifiers.
                match error {
                    TraceError::Io(_) => "CT201 cannot read cassette; check path and permissions",
                    TraceError::Yaml(_) | TraceError::Json(_) => {
                        "CT202 malformed cassette; check syntax and field types"
                    }
                    _ => "CT203 invalid cassette; check version, DAG links and request hashes",
                }
            })?;
            let scrubber = build_scrubber(&redact).map_err(|e| format!("redact config: {e}"))?;
            println!(
                "Verified cassette (v{}): {} DAG nodes, threshold >= {:.2}, scrub metadata flag={}",
                loaded.version,
                loaded.nodes.len(),
                loaded.metadata.similarity_threshold,
                loaded.metadata.scrubbed
            );
            if !loaded.metadata.scrubbed {
                if require_scrubbed {
                    eprintln!(
                        "Error: cassette has metadata.scrubbed=false (--require-scrubbed enabled)."
                    );
                    return Ok(ExitCode::from(2));
                }
                println!(
                    "Warning: metadata.scrubbed is false; pass --require-scrubbed in CI to fail on unscrubbed cassettes."
                );
            }
            if !rescan {
                println!(
                    "Note: this confirms DAG/hash validity and the scrub metadata flag only; stored payloads were not re-scanned. Use --rescan to re-check payloads and headers."
                );
                return Ok(ExitCode::SUCCESS);
            }

            let mut flagged: Vec<(String, usize)> = Vec::new();
            let mut total_hits = 0usize;

            // Rescan cassette-level identifier too (SEC-006).
            {
                let before = scrubber.total_redactions();
                let scrubbed_id = scrubber.scrub_str(&loaded.cassette_id);
                let hits = scrubber.total_redactions() - before;
                if hits > 0 || scrubbed_id != loaded.cassette_id {
                    let count = hits.max(1);
                    total_hits += count;
                    flagged.push(("metadata.cassette_id".to_string(), count));
                }
            }

            for (name, value) in [
                ("created_at", &loaded.metadata.created_at),
                (
                    "scrubber_policy_version",
                    &loaded.metadata.scrubber_policy_version,
                ),
            ] {
                if scrubber.scrub_str(value) != *value {
                    flagged.push((format!("metadata.{name}"), 1));
                    total_hits += 1;
                }
            }
            for (index, node) in loaded.nodes.iter().enumerate() {
                let mut node_hits = 0usize;

                // Node identifier
                {
                    let before = scrubber.total_redactions();
                    let scrubbed_nid = scrubber.scrub_str(&node.node_id);
                    let hits = scrubber.total_redactions() - before;
                    if hits > 0 || scrubbed_nid != node.node_id {
                        node_hits += hits.max(1);
                    }
                }

                // Request and response JSON payloads
                for payload in [&node.request_payload, &node.response_payload] {
                    let before = scrubber.total_redactions();
                    let scrubbed = scrubber.scrub_json(payload);
                    let hits = scrubber.total_redactions() - before;
                    if hits > 0 || scrubbed != *payload {
                        node_hits += hits.max(1);
                    }
                }

                // Stringified JSON payloads nested inside recorded SSE v2/v1 streams (SEC-006)
                if let Some(events) = sse_events_from_payload(&node.response_payload) {
                    for event in events {
                        let before = scrubber.total_redactions();
                        let cleaned_data = scrub_sse_data(&scrubber, &event.data);
                        let hits = scrubber.total_redactions() - before;
                        if hits > 0 || cleaned_data != event.data {
                            node_hits += hits.max(1);
                        }
                    }
                } else if let Some(chunks) = sse_chunks_from_payload(&node.response_payload) {
                    for chunk in chunks {
                        let before = scrubber.total_redactions();
                        let cleaned_chunk = scrub_sse_data(&scrubber, &chunk);
                        let hits = scrubber.total_redactions() - before;
                        if hits > 0 || cleaned_chunk != chunk {
                            node_hits += hits.max(1);
                        }
                    }
                }

                // Recorded response headers (both header names and values) (SEC-006)
                if let Some(ref headers) = node.response_headers {
                    for (name, value) in headers {
                        if scrubber.scrub_str(name) != *name {
                            node_hits += 1;
                        }
                        let before = scrubber.total_redactions();
                        if is_sensitive_key(name) && value != "[REDACTED_SENSITIVE_FIELD]" {
                            node_hits += 1;
                            continue;
                        }
                        let scrubbed_val = scrubber.scrub_str(value);
                        let hits = scrubber.total_redactions() - before;
                        if hits > 0 || scrubbed_val != *value {
                            node_hits += hits.max(1);
                        }
                    }
                }

                if node_hits > 0 {
                    total_hits += node_hits;
                    flagged.push((format!("nodes[{index}]"), node_hits));
                }
            }

            if flagged.is_empty() {
                println!(
                    "Rescan: no remaining secret-pattern or high-entropy hits found in stored payloads or headers (best-effort check, not proof of absence)."
                );
                Ok(ExitCode::SUCCESS)
            } else {
                println!(
                    "Rescan: {total_hits} remaining hit(s) in {} item(s):",
                    flagged.len()
                );
                for (node_id, hits) in &flagged {
                    println!("  {node_id}: {hits} hit(s)");
                }
                Ok(ExitCode::from(2))
            }
        }
    }
}

fn diff_exit_code(report: &TrajectoryDiffReport, fail_on_divergence: bool) -> u8 {
    if fail_on_divergence && !report.is_compatible() {
        2
    } else {
        0
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::warn!(error = %err, "Failed to listen for Ctrl+C signal");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                let _ = sig.recv().await;
            }
            Err(err) => {
                tracing::warn!(error = %err, "Failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronostrace_core::InteractionKind;
    use serde_json::{json, Value};
    use std::collections::BTreeMap;

    fn fixture_cassette(id: &str, prompt: &str, response: Value) -> Cassette {
        let mut cassette = Cassette::new(id, 0.80);
        let tools = json!([{"name": "verify_order"}]);
        cassette.record_node(
            None,
            InteractionKind::LlmCompletion,
            prompt,
            &tools,
            json!({"model": "gpt-4o", "messages": [{"content": prompt}], "tools": tools}),
            response,
            10,
        );
        cassette
    }

    fn write_cassette(name: &str, cassette: &Cassette) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "chronostrace-cli-test-{}-{name}",
            std::process::id()
        ));
        cassette.save_to_file(&path).unwrap();
        path
    }

    #[test]
    fn cli_parses_replay_defaults() {
        let cli =
            Cli::try_parse_from(["chronostrace", "replay", "--cassette", "a.ctrace"]).unwrap();
        match cli.command {
            Commands::Replay {
                cassette,
                bind,
                allow_non_loopback,
                print_bind_addr,
                chaos,
                redact,
                mode,
                upstream,
                similarity_threshold,
            } => {
                assert_eq!(cassette, PathBuf::from("a.ctrace"));
                assert_eq!(bind, "127.0.0.1:8787");
                assert!(!allow_non_loopback);
                assert!(!print_bind_addr);
                assert!(chaos.chaos_profile.is_none());
                assert!(chaos.chaos_probability.is_none());
                assert!(redact.redact_regex.is_empty());
                assert!(matches!(mode, ReplayModeArg::Replay));
                assert!(upstream.is_none());
                assert_eq!(similarity_threshold, 0.85);
            }
            _ => panic!("expected Replay"),
        }

        let cli = Cli::try_parse_from([
            "chronostrace",
            "replay",
            "--cassette",
            "b.ctrace",
            "--mode",
            "record",
            "--upstream",
            "http://127.0.0.1:9000",
        ])
        .unwrap();
        match cli.command {
            Commands::Replay { mode, upstream, .. } => {
                assert!(matches!(mode, ReplayModeArg::Record));
                assert_eq!(upstream.as_deref(), Some("http://127.0.0.1:9000"));
            }
            _ => panic!("expected Replay"),
        }
    }

    #[test]
    fn sec009_validate_bind_address_blocks_non_loopback_without_opt_in() {
        assert!(validate_bind_address("127.0.0.1:8787", false).is_ok());
        assert!(validate_bind_address("127.0.0.1:0", false).is_ok());
        assert!(validate_bind_address("[::1]:8787", false).is_ok());
        assert!(validate_bind_address("localhost:8787", false).is_ok());

        assert!(validate_bind_address("0.0.0.0:8787", false).is_err());
        assert!(validate_bind_address("[::]:8787", false).is_err());
        assert!(validate_bind_address("192.168.1.10:8787", false).is_err());
        assert!(validate_bind_address("0.0.0.0:8787", true).is_ok());
    }

    #[test]
    fn cli_parses_mcp_wrap_defaults_and_modes() {
        let cli = Cli::try_parse_from(["chronostrace", "mcp-wrap", "-c", "x.ctrace"]).unwrap();
        match cli.command {
            Commands::McpWrap {
                mode,
                similarity_threshold,
                simulate_latency,
                chaos,
                child_command,
                ..
            } => {
                assert!(matches!(mode, WrapModeArg::Replay));
                assert_eq!(similarity_threshold, 0.85);
                assert!(!simulate_latency);
                assert!(chaos.chaos_profile.is_none());
                assert!(chaos.chaos_probability.is_none());
                assert!(child_command.is_empty());
            }
            _ => panic!("expected McpWrap"),
        }

        let cli = Cli::try_parse_from([
            "chronostrace",
            "mcp-wrap",
            "-c",
            "x.ctrace",
            "-m",
            "passthrough",
        ])
        .unwrap();
        match cli.command {
            Commands::McpWrap { mode, .. } => assert!(matches!(mode, WrapModeArg::Passthrough)),
            _ => panic!("expected McpWrap"),
        }
    }

    fn chaos_args(
        profile: Option<ChaosProfileArg>,
        probability: Option<f64>,
        field: Option<&str>,
        delay_ms: Option<u64>,
        keep_ratio: Option<f32>,
    ) -> ChaosArgs {
        ChaosArgs {
            chaos_profile: profile,
            chaos_probability: probability,
            chaos_seed: 42,
            chaos_field: field.map(str::to_string),
            chaos_delay_ms: delay_ms,
            chaos_keep_ratio: keep_ratio,
        }
    }

    #[test]
    fn cli_parses_unified_chaos_flags() {
        let cli = Cli::try_parse_from([
            "chronostrace",
            "replay",
            "--cassette",
            "a.ctrace",
            "--chaos-profile",
            "drop-field",
            "--chaos-probability",
            "0.5",
            "--chaos-field",
            "result",
            "--chaos-seed",
            "7",
        ])
        .unwrap();
        match cli.command {
            Commands::Replay { chaos, .. } => {
                assert!(matches!(
                    chaos.chaos_profile,
                    Some(ChaosProfileArg::DropField)
                ));
                assert_eq!(chaos.chaos_probability, Some(0.5));
                assert_eq!(chaos.chaos_field.as_deref(), Some("result"));
                assert_eq!(chaos.chaos_seed, 7);
                assert!(build_chaos(&chaos).is_ok());
            }
            _ => panic!("expected Replay"),
        }
        assert!(Cli::try_parse_from([
            "chronostrace",
            "replay",
            "--cassette",
            "a.ctrace",
            "--chaos-rate-limit-prob",
            "0.5",
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "chronostrace",
            "mcp-wrap",
            "-c",
            "x.ctrace",
            "--chaos-service-outage-prob",
            "0.5",
        ])
        .is_err());
    }

    #[test]
    fn build_chaos_rejects_invalid_combinations() {
        assert!(build_chaos(&chaos_args(None, None, None, None, None))
            .unwrap()
            .is_none());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Http429),
            None,
            None,
            None,
            None
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(None, Some(0.5), None, None, None)).is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Http429),
            Some(1.5),
            None,
            None,
            None
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Http429),
            Some(f64::NAN),
            None,
            None,
            None
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::DropField),
            Some(1.0),
            None,
            None,
            None
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Http429),
            Some(1.0),
            Some("x"),
            None,
            None
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Latency),
            Some(1.0),
            None,
            None,
            Some(0.5)
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Http429),
            Some(1.0),
            None,
            Some(100),
            None
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Truncated),
            Some(1.0),
            None,
            None,
            Some(0.0)
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Truncated),
            Some(1.0),
            None,
            None,
            Some(0.95)
        ))
        .is_err());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Latency),
            Some(1.0),
            None,
            Some(100),
            None
        ))
        .is_ok());
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::Truncated),
            Some(1.0),
            None,
            None,
            Some(0.25)
        ))
        .is_ok());
        for profile in [
            ChaosProfileArg::Http429,
            ChaosProfileArg::Latency,
            ChaosProfileArg::Truncated,
            ChaosProfileArg::Service503,
        ] {
            assert!(build_chaos(&chaos_args(Some(profile), Some(1.0), None, None, None)).is_ok());
        }
        assert!(build_chaos(&chaos_args(
            Some(ChaosProfileArg::DropField),
            Some(1.0),
            Some("result"),
            None,
            None
        ))
        .is_ok());
    }

    #[test]
    fn cli_parses_diff_defaults_and_fail_flag_forms() {
        let cli = Cli::try_parse_from(["chronostrace", "diff", "a", "b"]).unwrap();
        match cli.command {
            Commands::Diff {
                format,
                fail_on_divergence,
                ..
            } => {
                assert!(matches!(format, DiffFormatArg::Terminal));
                assert!(fail_on_divergence);
            }
            _ => panic!("expected Diff"),
        }

        let cli = Cli::try_parse_from(["chronostrace", "diff", "a", "b", "--fail-on-divergence"])
            .unwrap();
        match cli.command {
            Commands::Diff {
                fail_on_divergence, ..
            } => assert!(fail_on_divergence),
            _ => panic!("expected Diff"),
        }

        let cli = Cli::try_parse_from([
            "chronostrace",
            "diff",
            "a",
            "b",
            "--fail-on-divergence=false",
        ])
        .unwrap();
        match cli.command {
            Commands::Diff {
                fail_on_divergence, ..
            } => assert!(!fail_on_divergence),
            _ => panic!("expected Diff"),
        }

        let cli = Cli::try_parse_from(["chronostrace", "diff", "a", "b", "-f", "json"]).unwrap();
        match cli.command {
            Commands::Diff { format, .. } => assert!(matches!(format, DiffFormatArg::Json)),
            _ => panic!("expected Diff"),
        }
    }

    #[test]
    fn cli_rejects_missing_and_invalid_args() {
        assert!(Cli::try_parse_from(["chronostrace"]).is_err());
        assert!(Cli::try_parse_from(["chronostrace", "diff"]).is_err());
        assert!(Cli::try_parse_from(["chronostrace", "diff", "a", "b", "-f", "xml"]).is_err());
    }

    #[test]
    fn diff_exit_code_matrix() {
        let same = fixture_cassette("ok", "You are a helpful refund agent.", json!({"ok": true}));
        let compatible = diff_cassettes(&same, &same);
        assert!(compatible.is_compatible());
        assert_eq!(diff_exit_code(&compatible, true), 0);
        assert_eq!(diff_exit_code(&compatible, false), 0);

        let diverged = diff_cassettes(
            &same,
            &fixture_cassette(
                "bad",
                "You are a helpful refund agent.",
                json!({"ok": false}),
            ),
        );
        assert!(!diverged.is_compatible());
        assert_eq!(diff_exit_code(&diverged, true), 2);
        assert_eq!(diff_exit_code(&diverged, false), 0);
    }

    #[tokio::test]
    async fn execute_cli_diff_and_verify() {
        let base = fixture_cassette("ok", "You are a helpful refund agent.", json!({"ok": true}));
        let bad = fixture_cassette(
            "bad",
            "You are a helpful refund agent.",
            json!({"ok": false}),
        );
        let p_base = write_cassette("base", &base);
        let p_bad = write_cassette("bad", &bad);

        let res = execute_cli(Cli {
            command: Commands::Diff {
                baseline: p_base.clone(),
                candidate: p_base.clone(),
                format: DiffFormatArg::Terminal,
                fail_on_divergence: true,
            },
        })
        .await;
        assert!(res.is_ok());

        let res = execute_cli(Cli {
            command: Commands::Diff {
                baseline: p_base.clone(),
                candidate: p_bad.clone(),
                format: DiffFormatArg::Json,
                fail_on_divergence: false,
            },
        })
        .await;
        assert!(res.is_ok());

        let res = execute_cli(Cli {
            command: Commands::Verify {
                cassette: p_base.clone(),
                rescan: false,
                require_scrubbed: false,
                redact: RedactArgs {
                    redact_regex: vec![],
                },
            },
        })
        .await;
        assert!(res.is_ok());

        // --require-scrubbed fails on unscrubbed fixture.
        let res = execute_cli(Cli {
            command: Commands::Verify {
                cassette: p_base.clone(),
                rescan: false,
                require_scrubbed: true,
                redact: RedactArgs {
                    redact_regex: vec![],
                },
            },
        })
        .await;
        assert_eq!(res.unwrap(), ExitCode::from(2));

        let res = execute_cli(Cli {
            command: Commands::Verify {
                cassette: std::env::temp_dir()
                    .join("chronostrace-cli-test-definitely-missing.ctrace"),
                rescan: false,
                require_scrubbed: false,
                redact: RedactArgs {
                    redact_regex: vec![],
                },
            },
        })
        .await;
        assert!(res.is_err());

        std::fs::remove_file(&p_base).ok();
        std::fs::remove_file(&p_bad).ok();
    }

    #[tokio::test]
    async fn execute_cli_verify_rescan_flags_planted_secret() {
        let mut planted = Cassette::new("rescan_fixture", 0.80);
        let tools = json!([{"name": "noop"}]);
        planted.record_node(
            None,
            InteractionKind::McpToolCall,
            "root",
            &tools,
            json!({"tools": tools}),
            json!({"result": "key sk-proj-abcdefghijklmnopqrstuvwx"}),
            1,
        );
        let p_planted = write_cassette("rescan_planted", &planted);

        let res = execute_cli(Cli {
            command: Commands::Verify {
                cassette: p_planted.clone(),
                rescan: false,
                require_scrubbed: false,
                redact: RedactArgs {
                    redact_regex: vec![],
                },
            },
        })
        .await;
        assert_eq!(res.unwrap(), ExitCode::SUCCESS);

        let res = execute_cli(Cli {
            command: Commands::Verify {
                cassette: p_planted.clone(),
                rescan: true,
                require_scrubbed: false,
                redact: RedactArgs {
                    redact_regex: vec![],
                },
            },
        })
        .await;
        assert_eq!(res.unwrap(), ExitCode::from(2));

        // Clean already-scrubbed cassette (with previously redacted sensitive key)
        // must pass --rescan cleanly (SEC-005).
        let scrubber = SecretScrubber::new();
        let scrubbed_req = scrubber.scrub_json(&json!({
            "api_key": "live-key",
            "model": "gpt-4o",
            "messages": [{"content": "Line one\n    Line two"}]
        }));
        let mut clean = Cassette::new("rescan_clean_scrubbed", 0.80);
        clean.record_node(
            None,
            InteractionKind::LlmCompletion,
            "Line one\n    Line two",
            &Value::Null,
            scrubbed_req,
            json!({"ok": true}),
            5,
        );
        clean.mark_scrubbed(scrubber.policy_version(), scrubber.total_redactions());
        let p_clean = write_cassette("rescan_clean", &clean);
        let res = execute_cli(Cli {
            command: Commands::Verify {
                cassette: p_clean.clone(),
                rescan: true,
                require_scrubbed: true,
                redact: RedactArgs {
                    redact_regex: vec![],
                },
            },
        })
        .await;
        assert_eq!(res.unwrap(), ExitCode::SUCCESS);

        // Secret planted in response_headers must be caught by --rescan (SEC-006).
        let mut header_leak = Cassette::new("rescan_hdr_leak", 0.80);
        let mut bad_headers = BTreeMap::new();
        bad_headers.insert(
            "x-request-id".to_string(),
            "sk-proj-abcdefghijklmnopqrstuvwx".to_string(),
        );
        header_leak.record_node_full(
            None,
            InteractionKind::LlmCompletion,
            "hi",
            &Value::Null,
            json!({"model": "gpt-4o", "messages": [{"content": "hi"}]}),
            json!({"ok": true}),
            5,
            Some(500),
            Some(bad_headers),
        );
        let p_hdr = write_cassette("rescan_hdr", &header_leak);
        let res = execute_cli(Cli {
            command: Commands::Verify {
                cassette: p_hdr.clone(),
                rescan: true,
                require_scrubbed: false,
                redact: RedactArgs {
                    redact_regex: vec![],
                },
            },
        })
        .await;
        assert_eq!(res.unwrap(), ExitCode::from(2));

        std::fs::remove_file(&p_planted).ok();
        std::fs::remove_file(&p_clean).ok();
        std::fs::remove_file(&p_hdr).ok();
    }

    #[test]
    fn redact_regex_parses_and_rejects_invalid() {
        let args = RedactArgs {
            redact_regex: vec!["INTERNAL-[0-9]+".to_string(), "SECRET-[A-Z]+".to_string()],
        };
        assert_eq!(parse_redact_patterns(&args).unwrap().len(), 2);
        let bad = RedactArgs {
            redact_regex: vec!["[".to_string()],
        };
        assert!(parse_redact_patterns(&bad).is_err());
        let cli = Cli::try_parse_from([
            "chronostrace",
            "replay",
            "--cassette",
            "a.ctrace",
            "--redact-regex",
            "INTERNAL-[0-9]+",
            "--redact-regex",
            "SECRET-[A-Z]+",
        ])
        .unwrap();
        match cli.command {
            Commands::Replay { redact, .. } => {
                assert_eq!(redact.redact_regex.len(), 2);
            }
            _ => panic!("expected Replay"),
        }
    }

    #[tokio::test]
    async fn execute_cli_verify_rejects_invalid_redact_regex() {
        let clean = fixture_cassette("ok", "You are a helpful refund agent.", json!({"ok": true}));
        let p_clean = write_cassette("redact_bad", &clean);
        let res = execute_cli(Cli {
            command: Commands::Verify {
                cassette: p_clean.clone(),
                rescan: false,
                require_scrubbed: false,
                redact: RedactArgs {
                    redact_regex: vec!["[".to_string()],
                },
            },
        })
        .await;
        assert!(res.is_err());
        std::fs::remove_file(&p_clean).ok();
    }
}
