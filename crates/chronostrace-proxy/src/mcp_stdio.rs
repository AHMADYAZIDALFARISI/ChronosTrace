//! Bidirectional MCP JSON-RPC 2.0 `stdio` wrapper supporting offline replay,
//! deterministic recording (ordered by host request causality), and
//! passthrough-on-miss.
//!
//! **Protocol invariant:** `stdout` carries exclusively JSON-RPC 2.0 lines;
//! all diagnostics and error messages go to `stderr`.

use chronostrace_chaos::{ChaosEngine, ChaosOutcome};
use chronostrace_core::diff::strip_jsonrpc_id;
use chronostrace_core::{Cassette, InteractionKind, MatchResult, TraceError};
use chronostrace_scrub::SecretScrubber;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;

/// Maximum JSON-RPC line length accepted on stdio (16 MiB).
const MAX_STDIO_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Maximum simulated recorded latency sleep (60 seconds) to prevent overflow
/// panics or indefinite hangs on crafted cassettes.
const MAX_SIMULATED_LATENCY_MS: u64 = 60_000;

/// Maximum concurrent in-flight MCP requests tracked per stdio session.
const MAX_IN_FLIGHT_REQUESTS: usize = 4_096;

/// Grace period to wait for in-flight child responses after `host_stdin` EOF.
const HOST_EOF_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// Operating mode for [`run_mcp_stdio_wrapper`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum McpWrapMode {
    Record,
    Replay,
    PassthroughOnMiss,
}

/// Configuration for [`run_mcp_stdio_wrapper`].
#[derive(Debug)]
pub struct McpStdioConfig {
    pub mode: McpWrapMode,
    pub cassette_path: PathBuf,
    pub similarity_threshold: f64,
    pub simulate_recorded_latency: bool,
    pub chaos: Option<ChaosEngine>,
    /// Caller-supplied redaction patterns (see `--redact-regex`).
    pub extra_patterns: Vec<regex::Regex>,
    pub child_command: Vec<String>,
}

struct InFlightRequest {
    req_id: Value,
    scrubbed_request_no_id: Value,
    prompt_text: String,
    structural_tools: Value,
    started_at: Instant,
    seq: u64,
}

/// A recorded MCP interaction waiting for its turn in host request order.
struct PendingRecord {
    prompt_text: String,
    structural_tools: Value,
    scrubbed_request_no_id: Value,
    scrubbed_response_no_id: Value,
    elapsed_ms: u64,
}

/// Chains recorded MCP nodes in the order the host issued requests, not
/// the order child responses arrived.
#[derive(Default)]
struct OrderedRecorder {
    next_seq: u64,
    next_to_record: u64,
    pending: HashMap<u64, PendingRecord>,
    cancelled: HashSet<u64>,
}

impl OrderedRecorder {
    fn assign_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    fn cancel_seq(
        &mut self,
        seq: u64,
        cassette: &mut Cassette,
        current_parent_id: &mut Option<String>,
    ) {
        self.cancelled.insert(seq);
        self.drain(cassette, current_parent_id);
    }

    fn push(
        &mut self,
        seq: u64,
        record: PendingRecord,
        cassette: &mut Cassette,
        current_parent_id: &mut Option<String>,
    ) {
        if self.pending.len() < MAX_IN_FLIGHT_REQUESTS {
            self.pending.insert(seq, record);
        }
        self.drain(cassette, current_parent_id);
    }

    fn drain(&mut self, cassette: &mut Cassette, current_parent_id: &mut Option<String>) {
        loop {
            while self.cancelled.remove(&self.next_to_record) {
                self.next_to_record += 1;
            }
            let Some(record) = self.pending.remove(&self.next_to_record) else {
                break;
            };
            let new_node_id = cassette.record_node(
                current_parent_id.clone(),
                InteractionKind::McpToolCall,
                &record.prompt_text,
                &record.structural_tools,
                record.scrubbed_request_no_id,
                record.scrubbed_response_no_id,
                record.elapsed_ms,
            );
            *current_parent_id = Some(new_node_id);
            self.next_to_record += 1;
        }
    }

    fn flush(&mut self, cassette: &mut Cassette, current_parent_id: &mut Option<String>) {
        let mut seqs: Vec<u64> = self.pending.keys().copied().collect();
        seqs.sort_unstable();
        for seq in seqs {
            if let Some(record) = self.pending.remove(&seq) {
                let new_node_id = cassette.record_node(
                    current_parent_id.clone(),
                    InteractionKind::McpToolCall,
                    &record.prompt_text,
                    &record.structural_tools,
                    record.scrubbed_request_no_id,
                    record.scrubbed_response_no_id,
                    record.elapsed_ms,
                );
                *current_parent_id = Some(new_node_id);
            }
        }
        self.next_to_record = self.next_seq;
    }
}

/// Runs the MCP JSON-RPC 2.0 stdio wrapper according to `config`.
pub async fn run_mcp_stdio_wrapper(
    mut config: McpStdioConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    match config.mode {
        McpWrapMode::Replay => run_offline_replay(&mut config).await,
        McpWrapMode::Record | McpWrapMode::PassthroughOnMiss => {
            run_bidirectional_child_proxy(&mut config).await
        }
    }
}

/// Extracts a valid JSON-RPC 2.0 / MCP request ID (string or number, never `null`).
fn valid_jsonrpc_id(msg: &Value) -> Option<Value> {
    match msg.get("id") {
        Some(v @ (Value::String(_) | Value::Number(_))) => Some(v.clone()),
        _ => None,
    }
}

/// Reads one newline-delimited line up to `MAX_STDIO_LINE_BYTES` without OOMing
/// on unbounded input.
async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
) -> std::io::Result<Option<String>> {
    buf.clear();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            return Ok(Some(String::from_utf8_lossy(buf).into_owned()));
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(nl_pos) > MAX_STDIO_LINE_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stdio JSON-RPC frame exceeded maximum line length",
                ));
            }
            buf.extend_from_slice(&available[..nl_pos]);
            reader.consume(nl_pos + 1);
            if buf.ends_with(b"\r") {
                buf.pop();
            }
            return Ok(Some(String::from_utf8_lossy(buf).into_owned()));
        }
        let chunk_len = available.len();
        if buf.len().saturating_add(chunk_len) > MAX_STDIO_LINE_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stdio JSON-RPC frame exceeded maximum line length",
            ));
        }
        buf.extend_from_slice(available);
        reader.consume(chunk_len);
    }
}

async fn run_offline_replay(
    config: &mut McpStdioConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let cassette = Cassette::load_from_file(&config.cassette_path)?;
    let scrubber = SecretScrubber::new().with_extra_patterns(&config.extra_patterns);
    let mut current_parent_id: Option<String> = None;

    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);
    let mut line_buf = Vec::new();

    while let Some(line) = read_bounded_line(&mut reader, &mut line_buf).await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let raw_msg: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, "Ignoring malformed JSON-RPC line on stdin");
                continue;
            }
        };

        // Handle JSON-RPC batch arrays gracefully in offline replay.
        if let Value::Array(items) = raw_msg {
            let mut responses = Vec::new();
            for item in items {
                if let Some(resp) = replay_single_mcp_message(
                    &cassette,
                    &scrubber,
                    config,
                    &mut current_parent_id,
                    &item,
                )
                .await
                {
                    responses.push(resp);
                }
            }
            if !responses.is_empty() {
                write_jsonrpc_line(&mut stdout, &Value::Array(responses)).await?;
            }
            continue;
        }

        if let Some(frame) = replay_single_mcp_message(
            &cassette,
            &scrubber,
            config,
            &mut current_parent_id,
            &raw_msg,
        )
        .await
        {
            write_jsonrpc_line(&mut stdout, &frame).await?;
        }
    }

    Ok(())
}

async fn replay_single_mcp_message(
    cassette: &Cassette,
    scrubber: &SecretScrubber,
    config: &mut McpStdioConfig,
    current_parent_id: &mut Option<String>,
    raw_msg: &Value,
) -> Option<Value> {
    // Only method-bearing messages with a non-null string/number ID are requests.
    raw_msg.get("method").and_then(|m| m.as_str())?;
    let req_id = valid_jsonrpc_id(raw_msg)?;

    let scrubbed_no_id = scrubber.scrub_json(&strip_jsonrpc_id(raw_msg));
    let (prompt_text, structural_tools) = extract_mcp_matching_features(&scrubbed_no_id);

    match cassette.match_request(
        current_parent_id,
        &InteractionKind::McpToolCall,
        &prompt_text,
        &structural_tools,
        &scrubbed_no_id,
    ) {
        Ok(match_res) => {
            let node = match match_res {
                MatchResult::Exact(n) => n,
                MatchResult::SemanticFuzzy { node, .. } => node,
            };

            if config.simulate_recorded_latency && node.recorded_latency_ms > 0 {
                let capped = node.recorded_latency_ms.min(MAX_SIMULATED_LATENCY_MS);
                tokio::time::sleep(Duration::from_millis(capped)).await;
            }

            let (response_frame, is_injected_error) =
                apply_chaos_or_rehydrate_id(&mut config.chaos, &req_id, &node.response_payload)
                    .await;

            // Preserve parent pointer on injected chaos errors so client retries
            // match the same DAG node (consistent with HTTP replay semantics).
            if !is_injected_error {
                *current_parent_id = Some(node.node_id.clone());
            }

            Some(response_frame)
        }
        Err(err) => Some(json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {
                "code": -32004,
                "message": format!("ChronosTrace Replay Miss: {err}"),
                "data": { "parent_node_id": *current_parent_id }
            }
        })),
    }
}

/// Why the bidirectional proxy loop ended.
enum BreakReason {
    /// Host closed stdin AND child finished draining (or drain timed out).
    HostEofDrained { timed_out: bool },
    /// Child closed stdout before host closed stdin.
    ChildEof,
    /// Process received Ctrl+C or SIGTERM.
    Signal,
}

/// Waits for Ctrl+C, or SIGTERM on Unix, without panicking if a signal handler
/// fails to install in a restricted environment.
async fn wait_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    res = tokio::signal::ctrl_c() => {
                        if res.is_err() {
                            let _ = terminate.recv().await;
                        }
                    }
                    _ = terminate.recv() => {},
                }
            }
            Err(_) => {
                if tokio::signal::ctrl_c().await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        if tokio::signal::ctrl_c().await.is_err() {
            // In console-less Windows environments, never spuriously abort recording.
            std::future::pending::<()>().await;
        }
    }
}

/// Re-scrubs any pre-existing nodes when appending to a cassette that was not
/// previously marked scrubbed, preventing metadata laundering (SEC-007).
fn rescrub_existing_cassette_if_needed(cassette: &mut Cassette, scrubber: &SecretScrubber) {
    if cassette.metadata.scrubbed || cassette.nodes.is_empty() {
        return;
    }
    for node in &mut cassette.nodes {
        node.request_payload = scrubber.scrub_json(&node.request_payload);
        node.response_payload = scrubber.scrub_json(&node.response_payload);
        if let Some(ref headers) = node.response_headers {
            node.response_headers = Some(scrubber.scrub_headers(headers));
        }
        node.exact_request_hash = chronostrace_core::sha256_canonical_json(&node.request_payload);
        node.safety_critical_hash =
            chronostrace_core::compute_safety_critical_hash(&node.request_payload);
    }
}

async fn run_bidirectional_child_proxy(
    config: &mut McpStdioConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if config.child_command.is_empty() {
        return Err(
            "Record/Passthrough mode requires a child MCP server command after `--`".into(),
        );
    }

    let mut cassette = if config.cassette_path.exists() {
        Cassette::load_from_file(&config.cassette_path)?
    } else {
        let stem = config
            .cassette_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("mcp_session");
        Cassette::new(stem, config.similarity_threshold)
    };

    let scrubber = SecretScrubber::new().with_extra_patterns(&config.extra_patterns);
    rescrub_existing_cassette_if_needed(&mut cassette, &scrubber);

    let exe = &config.child_command[0];
    let args = &config.child_command[1..];

    let mut child = Command::new(exe)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;

    let mut child_stdin = child.stdin.take().expect("Failed to open child stdin");
    let child_stdout = child.stdout.take().expect("Failed to open child stdout");

    // Dedicated writer tasks prevent ABBA OS-pipe deadlocks when both directions
    // transmit large JSON-RPC payloads simultaneously (MCP-004).
    let (child_stdin_tx_raw, mut child_stdin_rx) = mpsc::channel::<Vec<u8>>(64);
    let child_writer_task = tokio::spawn(async move {
        while let Some(buf) = child_stdin_rx.recv().await {
            if child_stdin.write_all(&buf).await.is_err() {
                break;
            }
            if child_stdin.flush().await.is_err() {
                break;
            }
        }
        // Dropping `child_stdin` here delivers EOF cleanly to the child process.
        drop(child_stdin);
    });

    let (host_stdout_tx, mut host_stdout_rx) = mpsc::channel::<Vec<u8>>(64);
    let host_writer_task = tokio::spawn(async move {
        let mut host_stdout = tokio::io::stdout();
        while let Some(buf) = host_stdout_rx.recv().await {
            if host_stdout.write_all(&buf).await.is_err() {
                break;
            }
            if host_stdout.flush().await.is_err() {
                break;
            }
        }
    });

    let mut child_stdin_tx = Some(child_stdin_tx_raw);
    let mut host_stdin_reader = BufReader::new(tokio::io::stdin());
    let mut child_stdout_reader = BufReader::new(child_stdout);
    let mut host_line_buf = Vec::new();
    let mut child_line_buf = Vec::new();

    let mut current_parent_id: Option<String> = None;
    let mut in_flight: HashMap<String, InFlightRequest> = HashMap::new();
    let mut recorder = OrderedRecorder::default();

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        wait_shutdown_signal().await;
        let _ = shutdown_tx.send(());
    });

    let mut host_eof = false;
    let mut drain_deadline: Option<tokio::time::Instant> = None;

    let loop_outcome: Result<BreakReason, Box<dyn std::error::Error + Send + Sync>> = async {
        loop {
            let drain_sleep = async {
                match drain_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            };

            tokio::select! {
                host_line = read_bounded_line(&mut host_stdin_reader, &mut host_line_buf), if !host_eof => {
                    match host_line {
                        Ok(Some(line)) => {
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            if let Ok(raw_req) = serde_json::from_str::<Value>(trimmed) {
                                let method = raw_req.get("method").and_then(|m| m.as_str());
                                if method == Some("notifications/cancelled") {
                                    if let Some(cancel_id) = raw_req
                                        .get("params")
                                        .and_then(|p| p.get("requestId"))
                                        .cloned()
                                    {
                                        if let Ok(id_key) = serde_json::to_string(&cancel_id) {
                                            if let Some(tracked) = in_flight.remove(&id_key) {
                                                recorder.cancel_seq(
                                                    tracked.seq,
                                                    &mut cassette,
                                                    &mut current_parent_id,
                                                );
                                            }
                                        }
                                    }
                                } else if method.is_some() {
                                    if let Some(req_id) = valid_jsonrpc_id(&raw_req) {
                                        let scrubbed_no_id = scrubber.scrub_json(&strip_jsonrpc_id(&raw_req));
                                        let (prompt_text, structural_tools) =
                                            extract_mcp_matching_features(&scrubbed_no_id);

                                        if config.mode == McpWrapMode::PassthroughOnMiss && in_flight.is_empty() {
                                            if let Ok(matched) = cassette.match_request(
                                                &current_parent_id,
                                                &InteractionKind::McpToolCall,
                                                &prompt_text,
                                                &structural_tools,
                                                &scrubbed_no_id,
                                            ) {
                                                let node = match matched {
                                                    MatchResult::Exact(n) => n,
                                                    MatchResult::SemanticFuzzy { node, .. } => node,
                                                };
                                                if config.simulate_recorded_latency && node.recorded_latency_ms > 0 {
                                                    let capped = node.recorded_latency_ms.min(MAX_SIMULATED_LATENCY_MS);
                                                    tokio::time::sleep(Duration::from_millis(capped)).await;
                                                }
                                                let (response_frame, is_injected_error) = apply_chaos_or_rehydrate_id(
                                                    &mut config.chaos,
                                                    &req_id,
                                                    &node.response_payload,
                                                ).await;
                                                if !is_injected_error {
                                                    current_parent_id = Some(node.node_id.clone());
                                                }
                                                send_jsonrpc_frame(&host_stdout_tx, &response_frame).await?;
                                                continue;
                                            }
                                        }

                                        let id_key = serde_json::to_string(&req_id)?;
                                        if in_flight.len() < MAX_IN_FLIGHT_REQUESTS {
                                            if let std::collections::hash_map::Entry::Vacant(slot) =
                                                in_flight.entry(id_key)
                                            {
                                                slot.insert(InFlightRequest {
                                                    req_id: req_id.clone(),
                                                    scrubbed_request_no_id: scrubbed_no_id,
                                                    prompt_text,
                                                    structural_tools,
                                                    started_at: Instant::now(),
                                                    seq: recorder.assign_seq(),
                                                });
                                            }
                                        }
                                    }
                                }
                            }

                            if let Some(ref tx) = child_stdin_tx {
                                let mut payload = line.into_bytes();
                                payload.push(b'\n');
                                if tx.send(payload).await.is_err() {
                                    break Ok(BreakReason::ChildEof);
                                }
                            }
                        }
                        Ok(None) => {
                            // Half-close: close child stdin and keep draining child stdout
                            // until the child finishes answering in-flight requests and
                            // reaches EOF (or the bounded drain timeout fires) (MCP-001).
                            host_eof = true;
                            drop(child_stdin_tx.take());
                            drain_deadline = Some(tokio::time::Instant::now() + HOST_EOF_DRAIN_TIMEOUT);
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                child_line = read_bounded_line(&mut child_stdout_reader, &mut child_line_buf) => {
                    match child_line {
                        Ok(Some(line)) => {
                            let trimmed = line.trim();
                            if !trimmed.is_empty() {
                                if let Ok(raw_resp) = serde_json::from_str::<Value>(trimmed) {
                                    // Only method-less lines with a valid ID are responses.
                                    if raw_resp.get("method").is_none() {
                                        if let Some(resp_id) = valid_jsonrpc_id(&raw_resp) {
                                            let id_key = serde_json::to_string(&resp_id)?;
                                            if let Some(tracked) = in_flight.remove(&id_key) {
                                                let elapsed_ms = tracked.started_at.elapsed().as_millis() as u64;
                                                let scrubbed_resp_no_id =
                                                    scrubber.scrub_json(&strip_jsonrpc_id(&raw_resp));

                                                recorder.push(
                                                    tracked.seq,
                                                    PendingRecord {
                                                        prompt_text: tracked.prompt_text,
                                                        structural_tools: tracked.structural_tools,
                                                        scrubbed_request_no_id: tracked.scrubbed_request_no_id,
                                                        scrubbed_response_no_id: scrubbed_resp_no_id,
                                                        elapsed_ms,
                                                    },
                                                    &mut cassette,
                                                    &mut current_parent_id,
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                            let mut payload = line.into_bytes();
                            payload.push(b'\n');
                            let _ = host_stdout_tx.send(payload).await;
                        }
                        Ok(None) => {
                            if host_eof {
                                break Ok(BreakReason::HostEofDrained { timed_out: false });
                            } else {
                                break Ok(BreakReason::ChildEof);
                            }
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                _ = drain_sleep, if host_eof => {
                    break Ok(BreakReason::HostEofDrained { timed_out: true });
                }
                _ = &mut shutdown_rx => {
                    break Ok(BreakReason::Signal);
                }
            }
        }
    }
    .await;

    // Close child stdin writer cleanly so the child sees EOF if still running.
    drop(child_stdin_tx.take());
    let _ = tokio::time::timeout(Duration::from_secs(2), child_writer_task).await;

    match loop_outcome {
        Ok(BreakReason::ChildEof) => {
            // Capture dropped count BEFORE writing error frames so broken host
            // stdout pipes cannot hide dropped pending requests (MCP-006).
            let dropped = in_flight.len();
            for tracked in in_flight.values() {
                let frame = json!({
                    "jsonrpc": "2.0",
                    "id": tracked.req_id,
                    "error": {
                        "code": -32603,
                        "message": "ChronosTrace: child MCP server exited before responding",
                    }
                });
                let _ = send_jsonrpc_frame(&host_stdout_tx, &frame).await;
            }
            in_flight.clear();
            drop(host_stdout_tx);
            let _ = tokio::time::timeout(Duration::from_secs(2), host_writer_task).await;

            recorder.flush(&mut cassette, &mut current_parent_id);
            cassette.mark_scrubbed(scrubber.policy_version(), scrubber.total_redactions());
            let persist_result = persist_cassette(&cassette, &config.cassette_path);
            let status = reap_child(&mut child, Duration::from_secs(5)).await;

            if let Err(e) = persist_result {
                return Err(Box::new(e));
            }
            let child_failed = match &status {
                Some(s) => !s.success(),
                None => true,
            };
            if dropped > 0 && child_failed {
                return Err(format!(
                    "child MCP server exited unsuccessfully ({}) and dropped {} pending request(s)",
                    status.map(|s| s.to_string()).unwrap_or_default(),
                    dropped
                )
                .into());
            }
            if child_failed {
                return Err(format!(
                    "child MCP server exited unsuccessfully ({})",
                    status.map(|s| s.to_string()).unwrap_or_default()
                )
                .into());
            }
            if dropped > 0 {
                return Err(format!(
                    "child MCP server exited before responding to {} pending request(s)",
                    dropped
                )
                .into());
            }
            Ok(())
        }
        Ok(BreakReason::Signal) => {
            drop(host_stdout_tx);
            let _ = tokio::time::timeout(Duration::from_secs(1), host_writer_task).await;
            recorder.flush(&mut cassette, &mut current_parent_id);
            cassette.mark_scrubbed(scrubber.policy_version(), scrubber.total_redactions());
            let persist_result = persist_cassette(&cassette, &config.cassette_path);
            let _ = child.kill().await;
            let _ = child.wait().await;
            persist_result?;
            Err("interrupted by signal; partial cassette persisted".into())
        }
        Ok(BreakReason::HostEofDrained { timed_out }) => {
            drop(host_stdout_tx);
            let _ = tokio::time::timeout(Duration::from_secs(2), host_writer_task).await;
            recorder.flush(&mut cassette, &mut current_parent_id);
            cassette.mark_scrubbed(scrubber.policy_version(), scrubber.total_redactions());
            let persist_result = persist_cassette(&cassette, &config.cassette_path);
            let grace = if timed_out {
                Duration::from_millis(200)
            } else {
                Duration::from_secs(2)
            };
            let _ = reap_child(&mut child, grace).await;
            persist_result?;
            Ok(())
        }
        Err(e) => {
            drop(host_stdout_tx);
            let _ = tokio::time::timeout(Duration::from_secs(1), host_writer_task).await;
            recorder.flush(&mut cassette, &mut current_parent_id);
            cassette.mark_scrubbed(scrubber.policy_version(), scrubber.total_redactions());
            let _ = persist_cassette(&cassette, &config.cassette_path);
            let _ = child.kill().await;
            let _ = child.wait().await;
            Err(e)
        }
    }
}

async fn reap_child(
    child: &mut tokio::process::Child,
    grace: Duration,
) -> Option<std::process::ExitStatus> {
    match tokio::time::timeout(grace, child.wait()).await {
        Ok(Ok(status)) => Some(status),
        Ok(Err(_)) => None,
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            None
        }
    }
}

fn persist_cassette(cassette: &Cassette, path: &Path) -> Result<(), TraceError> {
    cassette.save_to_file(path)?;
    Ok(())
}

/// Extracts `(prompt_text, structural_tool_payload)` for an MCP JSON-RPC 2.0
/// request (with `"id"` already stripped), preserving BOTH `method` and full
/// `params` in the structural payload.
pub fn extract_mcp_matching_features(scrubbed_no_id: &Value) -> (String, Value) {
    let method = scrubbed_no_id
        .get("method")
        .and_then(|m| m.as_str())
        .unwrap_or("");
    let params = scrubbed_no_id.get("params").cloned().unwrap_or(Value::Null);

    let prompt_text = if method == "sampling/createMessage" || method == "prompts/get" {
        params.to_string()
    } else {
        format!("{method}:{params}")
    };
    (
        prompt_text,
        json!({
            "method": method,
            "params": params
        }),
    )
}

/// Applies optional chaos fault injection and rehydrates the JSON-RPC `id`.
/// Returns `(frame, is_injected_error)`.
async fn apply_chaos_or_rehydrate_id(
    chaos: &mut Option<ChaosEngine>,
    req_id: &Value,
    recorded_response_no_id: &Value,
) -> (Value, bool) {
    let outcome = chaos
        .as_mut()
        .map(|c| c.apply(recorded_response_no_id))
        .unwrap_or_else(|| ChaosOutcome::PassThrough(recorded_response_no_id.clone()));

    match outcome {
        ChaosOutcome::PassThrough(payload) | ChaosOutcome::MutatedPayload(payload) => {
            (inject_jsonrpc_id(payload, req_id), false)
        }
        ChaosOutcome::DelayThenPassThrough { delay_ms, payload } => {
            let capped = delay_ms.min(MAX_SIMULATED_LATENCY_MS);
            tokio::time::sleep(Duration::from_millis(capped)).await;
            (inject_jsonrpc_id(payload, req_id), false)
        }
        ChaosOutcome::InjectedError {
            status_code, body, ..
        } => (
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "isError": true,
                    "content": [
                        {
                            "type": "text",
                            "text": format!("[ChronosTrace Chaos Fault HTTP {}]: {}", status_code, body)
                        }
                    ]
                }
            }),
            true,
        ),
    }
}

pub(crate) fn inject_jsonrpc_id(mut payload: Value, req_id: &Value) -> Value {
    if let Value::Object(ref mut map) = payload {
        map.insert("jsonrpc".to_string(), Value::String("2.0".to_string()));
        map.insert("id".to_string(), req_id.clone());
    }
    payload
}

async fn send_jsonrpc_frame(
    tx: &mpsc::Sender<Vec<u8>>,
    frame: &Value,
) -> Result<(), std::io::Error> {
    let mut serialized = serde_json::to_vec(frame)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    serialized.push(b'\n');
    tx.send(serialized)
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "host stdout closed"))
}

async fn write_jsonrpc_line(
    stdout: &mut tokio::io::Stdout,
    frame: &Value,
) -> Result<(), std::io::Error> {
    let mut serialized = serde_json::to_vec(frame)?;
    serialized.push(b'\n');
    stdout.write_all(&serialized).await?;
    stdout.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use chronostrace_chaos::{ChaosProfile, FaultKind};

    fn mcp_req(method: &str, params: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params })
    }

    #[test]
    fn prompts_get_structural_includes_full_params() {
        let a = extract_mcp_matching_features(&strip_jsonrpc_id(&mcp_req(
            "prompts/get",
            json!({"name": "greeting", "arguments": {"style": "formal"}}),
        )));
        let b = extract_mcp_matching_features(&strip_jsonrpc_id(&mcp_req(
            "prompts/get",
            json!({"name": "farewell", "arguments": {"style": "formal"}}),
        )));
        assert_ne!(a.1, b.1);
        assert_eq!(a.1["params"]["name"], "greeting");
        let a2 = extract_mcp_matching_features(&strip_jsonrpc_id(&mcp_req(
            "prompts/get",
            json!({"name": "greeting", "arguments": {"style": "formal"}}),
        )));
        assert_eq!(a.1, a2.1);
    }

    #[test]
    fn sampling_create_message_structural_includes_full_params() {
        let a = extract_mcp_matching_features(&strip_jsonrpc_id(&mcp_req(
            "sampling/createMessage",
            json!({"messages": [{"role": "user", "content": "hello"}]}),
        )));
        let b = extract_mcp_matching_features(&strip_jsonrpc_id(&mcp_req(
            "sampling/createMessage",
            json!({"messages": [{"role": "user", "content": "goodbye"}]}),
        )));
        assert_ne!(a.1, b.1);
    }

    #[test]
    fn prompts_get_param_change_is_a_replay_miss_not_a_match() {
        let mut cassette = Cassette::new("prompts_get_regression", 0.80);
        let req_a = strip_jsonrpc_id(&mcp_req(
            "prompts/get",
            json!({"name": "greeting", "arguments": {}}),
        ));
        let (prompt_a, structural_a) = extract_mcp_matching_features(&req_a);
        cassette.record_node(
            None,
            InteractionKind::McpToolCall,
            &prompt_a,
            &structural_a,
            req_a.clone(),
            json!({"result": "hello"}),
            5,
        );

        let (prompt_a2, structural_a2) = extract_mcp_matching_features(&req_a);
        assert!(matches!(
            cassette.match_request(
                &None,
                &InteractionKind::McpToolCall,
                &prompt_a2,
                &structural_a2,
                &req_a
            ),
            Ok(MatchResult::Exact(_))
        ));

        let req_b = strip_jsonrpc_id(&mcp_req(
            "prompts/get",
            json!({"name": "farewell", "arguments": {}}),
        ));
        let (prompt_b, structural_b) = extract_mcp_matching_features(&req_b);
        assert!(cassette
            .match_request(
                &None,
                &InteractionKind::McpToolCall,
                &prompt_b,
                &structural_b,
                &req_b
            )
            .is_err());
    }

    fn pending_record(name: &str) -> PendingRecord {
        PendingRecord {
            prompt_text: format!("tools/call:{name}"),
            structural_tools: json!({"method": "tools/call", "params": {"name": name}}),
            scrubbed_request_no_id: json!({"method": "tools/call", "params": {"name": name}}),
            scrubbed_response_no_id: json!({"result": name}),
            elapsed_ms: 1,
        }
    }

    #[test]
    fn ordered_recorder_chains_in_request_order_despite_response_order() {
        let mut cassette = Cassette::new("order_recorder", 0.80);
        let mut parent: Option<String> = None;
        let mut recorder = OrderedRecorder::default();
        let s0 = recorder.assign_seq();
        let s1 = recorder.assign_seq();
        recorder.push(s1, pending_record("second"), &mut cassette, &mut parent);
        assert!(cassette.nodes.is_empty());
        assert!(parent.is_none());
        recorder.push(s0, pending_record("first"), &mut cassette, &mut parent);
        assert_eq!(cassette.nodes.len(), 2);
        assert!(cassette.nodes[0].parent_id.is_none());
        assert_eq!(
            cassette.nodes[1].parent_id,
            Some(cassette.nodes[0].node_id.clone())
        );
        assert_eq!(parent, Some(cassette.nodes[1].node_id.clone()));
        assert_eq!(cassette.nodes[0].response_payload["result"], "first");
        assert_eq!(cassette.nodes[1].response_payload["result"], "second");
    }

    #[test]
    fn ordered_recorder_flush_drains_leftovers() {
        let mut cassette = Cassette::new("order_flush", 0.80);
        let mut parent: Option<String> = None;
        let mut recorder = OrderedRecorder::default();
        let _s0 = recorder.assign_seq();
        let s1 = recorder.assign_seq();
        recorder.push(s1, pending_record("second"), &mut cassette, &mut parent);
        assert!(cassette.nodes.is_empty());
        recorder.flush(&mut cassette, &mut parent);
        assert_eq!(cassette.nodes.len(), 1);
        assert_eq!(cassette.nodes[0].response_payload["result"], "second");
    }

    #[test]
    fn cancelled_sequence_unblocks_drain() {
        let mut cassette = Cassette::new("order_cancel", 0.80);
        let mut parent: Option<String> = None;
        let mut recorder = OrderedRecorder::default();
        let s0 = recorder.assign_seq();
        let s1 = recorder.assign_seq();
        recorder.push(s1, pending_record("second"), &mut cassette, &mut parent);
        assert!(cassette.nodes.is_empty());
        recorder.cancel_seq(s0, &mut cassette, &mut parent);
        assert_eq!(cassette.nodes.len(), 1);
        assert_eq!(cassette.nodes[0].response_payload["result"], "second");
        assert!(cassette.nodes[0].parent_id.is_none());
        let s2 = recorder.assign_seq();
        recorder.push(s2, pending_record("third"), &mut cassette, &mut parent);
        assert_eq!(cassette.nodes.len(), 2);
        assert_eq!(
            cassette.nodes[1].parent_id,
            Some(cassette.nodes[0].node_id.clone())
        );
    }

    #[tokio::test]
    async fn harden008_mcp_stdio_supports_all_chaos_profiles() {
        let recorded = json!({"result": {"content": [{"type": "text", "text": "ok"}]}});
        let req_id = json!(9);
        let run = |fault: FaultKind| {
            let recorded = recorded.clone();
            let req_id = req_id.clone();
            async move {
                let mut chaos = Some(ChaosEngine::new(ChaosProfile {
                    name: "m".into(),
                    seed: 11,
                    probability: 1.0,
                    fault,
                }));
                apply_chaos_or_rehydrate_id(&mut chaos, &req_id, &recorded).await
            }
        };

        let (f429, is_err) = run(FaultKind::Http429RateLimit {
            retry_after_secs: 60,
        })
        .await;
        assert!(is_err);
        assert_eq!(f429["id"], 9);
        assert_eq!(f429["result"]["isError"], true);
        assert!(f429["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("HTTP 429"));

        let (f503, is_err) = run(FaultKind::ServiceUnavailable503).await;
        assert!(is_err);
        assert_eq!(f503["result"]["isError"], true);
        assert!(f503["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("HTTP 503"));

        let started = Instant::now();
        let (flat, is_err) = run(FaultKind::LatencySpike { delay_ms: 80 }).await;
        assert!(!is_err);
        assert!(started.elapsed() >= Duration::from_millis(60));
        assert_eq!(flat["id"], 9);
        assert_eq!(flat["result"]["content"][0]["text"], "ok");

        let (ftrunc, is_err) = run(FaultKind::TruncatedJsonPayload { keep_ratio: 0.5 }).await;
        assert!(!is_err);
        assert!(ftrunc.get("_chronostrace_corrupted_raw").is_some());

        let (fdrop, is_err) = run(FaultKind::DropSchemaField {
            field_name: "content".to_string(),
        })
        .await;
        assert!(!is_err);
        assert!(fdrop["result"].get("content").is_none());
    }

    #[tokio::test]
    async fn mcp002_injected_error_preserves_parent_for_retry() {
        let mut cassette = Cassette::new("mcp_retry", 0.80);
        let req = strip_jsonrpc_id(&mcp_req("tools/call", json!({"name": "ping"})));
        let (prompt, structural) = extract_mcp_matching_features(&req);
        cassette.record_node(
            None,
            InteractionKind::McpToolCall,
            &prompt,
            &structural,
            req,
            json!({"result": "pong"}),
            5,
        );

        let scrubber = SecretScrubber::new();
        let mut parent = None;
        let mut cfg = McpStdioConfig {
            mode: McpWrapMode::Replay,
            cassette_path: PathBuf::from("unused.ctrace"),
            similarity_threshold: 0.80,
            simulate_recorded_latency: false,
            chaos: Some(ChaosEngine::new(ChaosProfile {
                name: "outage".into(),
                seed: 1,
                probability: 1.0,
                fault: FaultKind::ServiceUnavailable503,
            })),
            extra_patterns: vec![],
            child_command: vec![],
        };

        let wire_req = mcp_req("tools/call", json!({"name": "ping"}));
        let frame1 =
            replay_single_mcp_message(&cassette, &scrubber, &mut cfg, &mut parent, &wire_req)
                .await
                .unwrap();
        assert_eq!(frame1["result"]["isError"], true);
        assert!(
            parent.is_none(),
            "parent must not advance when chaos injects an error"
        );

        cfg.chaos = None;
        let frame2 =
            replay_single_mcp_message(&cassette, &scrubber, &mut cfg, &mut parent, &wire_req)
                .await
                .unwrap();
        assert_eq!(frame2["result"], "pong");
        assert!(parent.is_some());
    }

    #[test]
    fn mcp005_valid_jsonrpc_id_rejects_null() {
        assert_eq!(valid_jsonrpc_id(&json!({"id": 1})), Some(json!(1)));
        assert_eq!(
            valid_jsonrpc_id(&json!({"id": "req-1"})),
            Some(json!("req-1"))
        );
        assert_eq!(valid_jsonrpc_id(&json!({"id": null})), None);
        assert_eq!(
            valid_jsonrpc_id(&json!({"method": "notifications/initialized"})),
            None
        );
    }
}
