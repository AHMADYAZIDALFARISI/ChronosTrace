//! Loopback HTTP record/replay proxy, incremental SSE recorder, and MCP
//! JSON-RPC 2.0 `stdio` wrapper for ChronosTrace.

pub mod http_record;
pub mod mcp_stdio;

use axum::{
    body::Body,
    extract::{DefaultBodyLimit, State},
    http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use chronostrace_chaos::{ChaosEngine, ChaosOutcome};
use chronostrace_core::diff::strip_jsonrpc_id;
use chronostrace_core::{Cassette, InteractionKind, MatchResult};
use chronostrace_scrub::SecretScrubber;
use futures_util::{stream, StreamExt};
use http_record::{
    collect_forwardable_headers, collect_safe_response_headers,
    collect_scrubbed_safe_response_headers, is_json_content_type, is_safe_response_header,
    is_sse_content_type, scrub_sse_event, send_upstream_request, serialize_sse_events,
    serialize_sse_v1_chunks, sse_chunks_from_payload, sse_events_from_payload,
    sse_marker_payload_v2, SseParser, MAX_SSE_EVENTS,
};
use mcp_stdio::{extract_mcp_matching_features, inject_jsonrpc_id};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

/// Maximum incoming HTTP JSON request body size accepted by the proxy (32 MiB).
pub const MAX_PROXY_REQUEST_BYTES: usize = 32 * 1024 * 1024;

/// Maximum upstream HTTP response body buffered by record mode (32 MiB).
pub const MAX_UPSTREAM_BODY_BYTES: usize = 32 * 1024 * 1024;

/// Maximum distinct `X-ChronosTrace-Session` entries tracked concurrently.
pub const MAX_TRACKED_SESSIONS: usize = 4_096;

/// Maximum byte length of a `X-ChronosTrace-Session` header value.
const MAX_SESSION_KEY_LEN: usize = 256;

/// Default upstream TCP connect timeout for HTTP record mode.
pub const DEFAULT_UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Default upstream idle read timeout for HTTP record mode (compatible with streaming SSE).
pub const DEFAULT_UPSTREAM_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Live upstream for HTTP record mode. Absent in replay mode.
#[derive(Debug, Clone)]
pub struct UpstreamTarget {
    pub base_url: String,
    pub client: reqwest::Client,
}

impl UpstreamTarget {
    /// Validates `base_url` and builds the forwarding client with default
    /// timeouts ([`DEFAULT_UPSTREAM_CONNECT_TIMEOUT`], [`DEFAULT_UPSTREAM_READ_TIMEOUT`]).
    ///
    /// Security controls:
    /// - Permits only `http` or `https` schemes.
    /// - Rejects embedded URL credentials (`user:pass@`), query strings, and fragments.
    /// - Blocks cloud metadata and link-local hosts/IPs (IPv4 `169.254.0.0/16`,
    ///   `100.100.100.200`, IPv6 `fe80::/10`, `fd00:ec2::254`, IPv4-mapped IPv6
    ///   equivalents, and `metadata.google.internal`).
    /// - Connects directly (`no_proxy`) and never follows redirects.
    pub fn new(base_url: &str) -> Result<Self, String> {
        Self::with_timeouts(
            base_url,
            DEFAULT_UPSTREAM_CONNECT_TIMEOUT,
            DEFAULT_UPSTREAM_READ_TIMEOUT,
        )
    }

    /// Validates `base_url` and builds the forwarding client with explicit timeouts.
    pub fn with_timeouts(
        base_url: &str,
        connect_timeout: Duration,
        read_timeout: Duration,
    ) -> Result<Self, String> {
        let trimmed = base_url.trim().trim_end_matches('/');
        let parsed =
            reqwest::Url::parse(trimmed).map_err(|e| format!("invalid upstream URL: {e}"))?;
        if parsed.scheme() != "http" && parsed.scheme() != "https" {
            return Err("upstream URL must use http or https".into());
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(
                "upstream URL must not contain embedded credentials (pass auth via headers)".into(),
            );
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err("upstream URL must not contain a query string or fragment".into());
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| "upstream URL must include a host".to_string())?;
        if is_blocked_upstream_host(host) {
            return Err(format!(
                "upstream host '{host}' is blocked (link-local or cloud metadata endpoint)"
            ));
        }

        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(connect_timeout)
            .read_timeout(read_timeout)
            .tcp_keepalive(Duration::from_secs(30))
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            base_url: parsed.to_string().trim_end_matches('/').to_string(),
            client,
        })
    }
}

/// Returns `true` if `host` points to a link-local or cloud metadata address.
pub fn is_blocked_upstream_host(host: &str) -> bool {
    let trimmed = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.');
    let lower = trimmed.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "metadata.google.internal" | "metadata.goog" | "metadata" | "instance-data"
    ) {
        return true;
    }
    if let Ok(ip) = lower.parse::<IpAddr>() {
        return is_blocked_upstream_ip(ip);
    }
    false
}

fn is_blocked_upstream_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_ipv4(v4),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_blocked_ipv4(mapped);
            }
            is_blocked_ipv6(v6)
        }
    }
}

fn is_blocked_ipv4(v4: Ipv4Addr) -> bool {
    // 169.254.0.0/16 (RFC 3927 link-local, AWS/GCP/Azure IMDS) and 100.100.100.200 (Alibaba IMDS)
    v4.is_link_local() || v4 == Ipv4Addr::new(100, 100, 100, 200)
}

fn is_blocked_ipv6(v6: Ipv6Addr) -> bool {
    let segs = v6.segments();
    // fe80::/10 link-local or fd00:ec2::254 (AWS IPv6 IMDS)
    (segs[0] & 0xffc0) == 0xfe80 || v6 == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
}

/// Shared proxy state guarded behind a mutex.
#[derive(Debug)]
pub struct ProxyState {
    pub cassette: Cassette,
    pub current_parent_id: Option<String>,
    /// Per-session DAG parents, keyed by the `X-ChronosTrace-Session` header.
    /// Requests without the header use `current_parent_id`.
    pub sessions: HashMap<String, Option<String>>,
    pub scrubber: SecretScrubber,
    pub chaos: Option<ChaosEngine>,
    pub upstream: Option<UpstreamTarget>,
    /// Cancellation-safe, weak-referenced per-session async locks plus bounded
    /// session eviction and per-session deterministic chaos stream tracking.
    pub session_locks: SessionLocks,
}

/// Per-session async locks using [`Weak`] references so idle sessions are
/// automatically pruned and cannot leak memory under unbounded unique session IDs.
///
/// Also coordinates bounded FIFO eviction for `ProxyState::sessions` and
/// independent deterministic [`ChaosEngine`] forks per session.
#[derive(Debug, Default)]
pub struct SessionLocks {
    map: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    session_order: Mutex<VecDeque<String>>,
    session_chaos: Mutex<HashMap<String, (chronostrace_chaos::ChaosProfile, ChaosEngine)>>,
}

impl SessionLocks {
    /// Acquires (or allocates) the async lock for `session`, automatically
    /// pruning expired weak entries when the table grows.
    pub fn lock_for(&self, session: &Option<String>) -> Arc<tokio::sync::Mutex<()>> {
        let key = session.clone().unwrap_or_default();
        let mut map = lock_unpoisoned(&self.map);
        if let Some(existing) = map.get(&key).and_then(Weak::upgrade) {
            return existing;
        }
        if map.len() >= 128 {
            map.retain(|_, weak| weak.strong_count() > 0);
        }
        let arc = Arc::new(tokio::sync::Mutex::new(()));
        map.insert(key, Arc::downgrade(&arc));
        arc
    }

    /// Returns the number of live (currently referenced) session locks.
    pub fn live_lock_count(&self) -> usize {
        let mut map = lock_unpoisoned(&self.map);
        map.retain(|_, weak| weak.strong_count() > 0);
        map.len()
    }

    /// Records a session parent pointer in `sessions` while enforcing
    /// [`MAX_TRACKED_SESSIONS`] via FIFO eviction.
    fn record_session_parent(
        &self,
        sessions: &mut HashMap<String, Option<String>>,
        key: String,
        parent: Option<String>,
    ) {
        let is_new = !sessions.contains_key(&key);
        sessions.insert(key.clone(), parent);
        if is_new {
            let mut order = lock_unpoisoned(&self.session_order);
            order.push_back(key);
            while sessions.len() > MAX_TRACKED_SESSIONS {
                if let Some(oldest) = order.pop_front() {
                    sessions.remove(&oldest);
                    lock_unpoisoned(&self.session_chaos).remove(&oldest);
                } else {
                    break;
                }
            }
        }
    }

    /// Evaluates chaos for `session` using a per-session deterministic fork of
    /// `root_chaos` so concurrent sessions never perturb each other's PRNG stream.
    fn apply_chaos_for_session(
        &self,
        session: &Option<String>,
        root_chaos: &mut Option<ChaosEngine>,
        payload: &Value,
    ) -> ChaosOutcome {
        let Some(base_engine) = root_chaos.as_mut() else {
            return ChaosOutcome::PassThrough(payload.clone());
        };
        let Some(session_key) = session else {
            return base_engine.apply(payload);
        };
        let profile = base_engine.profile().clone();
        let mut chaos_map = lock_unpoisoned(&self.session_chaos);
        let entry = chaos_map.entry(session_key.clone()).or_insert_with(|| {
            let forked = base_engine.fork_for_session(session_key);
            (profile.clone(), forked)
        });
        if entry.0 != profile {
            *entry = (profile.clone(), base_engine.fork_for_session(session_key));
        }
        entry.1.apply(payload)
    }
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| {
        tracing::error!("Recovering from poisoned mutex in chronostrace-proxy");
        poisoned.into_inner()
    })
}

/// Supported HTTP routes, driving one generic dispatch. Only POST is served:
/// GET routes, SSE GET streams, websockets, uploads, and batch APIs are
/// explicitly unsupported.
const HTTP_ROUTES: &[(&str, InteractionKind)] = &[
    ("/v1/chat/completions", InteractionKind::LlmCompletion),
    ("/v1/messages", InteractionKind::LlmCompletion),
    ("/v1/responses", InteractionKind::LlmCompletion),
    ("/api/chat", InteractionKind::LlmCompletion),
    ("/api/generate", InteractionKind::LlmCompletion),
    ("/mcp/call", InteractionKind::McpToolCall),
    ("/mcp", InteractionKind::McpToolCall),
];

/// Builds the proxy [`Router`] with loopback `Host`-header protection (DNS
/// rebinding defense) and a 32 MiB JSON request body limit.
pub fn build_router(state: Arc<Mutex<ProxyState>>) -> Router {
    build_router_with_options(state, true)
}

/// Builds the proxy [`Router`], allowing callers bound intentionally to
/// non-loopback interfaces (`--allow-non-loopback`) to opt out of loopback
/// `Host`-header filtering.
pub fn build_router_with_options(
    state: Arc<Mutex<ProxyState>>,
    enforce_loopback_host: bool,
) -> Router {
    let mut router = Router::new();
    for (path, kind) in HTTP_ROUTES {
        let path = *path;
        let kind = *kind;
        router = router.route(
            path,
            post(
                move |State(state): State<Arc<Mutex<ProxyState>>>,
                      headers: HeaderMap,
                      Json(payload): Json<Value>| async move {
                    if enforce_loopback_host && !is_allowed_loopback_host(&headers) {
                        return (
                            StatusCode::FORBIDDEN,
                            Json(json!({
                                "error": "CHRONOSTRACE_FORBIDDEN_HOST",
                                "message": "Refusing non-loopback Host header on loopback proxy (DNS rebinding protection)"
                            })),
                        )
                            .into_response();
                    }
                    dispatch(state, kind, path, headers, payload).await
                },
            ),
        );
    }
    router
        .layer(DefaultBodyLimit::max(MAX_PROXY_REQUEST_BYTES))
        .with_state(state)
}

fn is_allowed_loopback_host(headers: &HeaderMap) -> bool {
    let Some(raw) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        // Direct unit calls / HTTP/1.0 without Host pass through.
        return true;
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    let host_only = if let Some(rest) = trimmed.strip_prefix('[') {
        match rest.split_once(']') {
            Some((ipv6, _)) => ipv6,
            None => return false,
        }
    } else {
        trimmed.split(':').next().unwrap_or("")
    };
    let lower = host_only.to_ascii_lowercase();
    if lower == "localhost" || lower == "::1" {
        return true;
    }
    if let Ok(ip) = lower.parse::<IpAddr>() {
        return ip.is_loopback();
    }
    false
}

fn session_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-chronostrace-session")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.len() <= MAX_SESSION_KEY_LEN {
                s.to_string()
            } else {
                // Truncate safely on a UTF-8 char boundary.
                let mut end = MAX_SESSION_KEY_LEN;
                while !s.is_char_boundary(end) {
                    end -= 1;
                }
                s[..end].to_string()
            }
        })
}

// Ollama defaults to NDJSON. Require a single JSON response and bind the
// recorded request to a route without forwarding the envelope upstream.
fn ollama(path: &str) -> bool {
    matches!(path, "/api/chat" | "/api/generate")
}

fn replay_payload(path: &str, body: Value) -> Value {
    if ollama(path) {
        json!({"endpoint":path,"body":body})
    } else {
        body
    }
}

async fn dispatch(
    state: Arc<Mutex<ProxyState>>,
    kind: InteractionKind,
    path: &str,
    headers: HeaderMap,
    payload: Value,
) -> Response {
    if ollama(path) && payload.get("stream").and_then(Value::as_bool) != Some(false) {
        return (StatusCode::BAD_REQUEST,Json(json!({"error":"CHRONOSTRACE_STREAM_UNSUPPORTED","message":"Ollama requires stream: false"}))).into_response();
    }
    let session = session_key(&headers);
    let forwarded_headers = collect_forwardable_headers(&headers);
    let (is_record, session_mutex) = {
        let guard = lock_unpoisoned(&state);
        (
            guard.upstream.is_some(),
            guard.session_locks.lock_for(&session),
        )
    };
    // Hold the session's lock for the whole interaction. For SSE record the
    // guard moves into the pump task and is held until the stream's node is
    // recorded, so same-session requests chain in arrival order. Different
    // sessions never block each other.
    let guard = session_mutex.lock_owned().await;
    if is_record {
        record_interaction(
            state,
            kind,
            session,
            path,
            forwarded_headers,
            payload,
            Some(guard),
        )
        .await
    } else {
        process_interaction(state, kind, session, replay_payload(path, payload)).await
    }
}

/// Replays a single HTTP LLM or MCP interaction from `state.cassette`.
pub async fn process_interaction(
    state: Arc<Mutex<ProxyState>>,
    kind: InteractionKind,
    session: Option<String>,
    raw_request: Value,
) -> Response {
    enum Outcome {
        Miss(String),
        Sse(String),
        Replay {
            node_id: String,
            should_advance: bool,
            status: u16,
            headers: HeaderMap,
            payload: Value,
            delay_ms: u64,
        },
    }

    let incoming_mcp_id = if kind == InteractionKind::McpToolCall {
        raw_request.get("id").cloned()
    } else {
        None
    };

    let outcome = {
        let mut guard = lock_unpoisoned(&state);
        let normalized_req = if kind == InteractionKind::McpToolCall {
            strip_jsonrpc_id(&raw_request)
        } else {
            raw_request
        };
        let scrubbed_req = guard.scrubber.scrub_json(&normalized_req);
        let (prompt_text, structural_tools) = extract_features_for_kind(kind, &scrubbed_req);

        let parent_id: Option<String> = match &session {
            Some(key) => guard.sessions.get(key).cloned().flatten(),
            None => guard.current_parent_id.clone(),
        };

        let matched = guard.cassette.match_request(
            &parent_id,
            &kind,
            &prompt_text,
            &structural_tools,
            &scrubbed_req,
        );

        match matched {
            Ok(res) => {
                let (node_id, resp_payload, recorded_status, recorded_headers) = match res {
                    MatchResult::Exact(node) => (
                        node.node_id.clone(),
                        node.response_payload.clone(),
                        node.response_status.unwrap_or(200),
                        node.response_headers.clone().unwrap_or_default(),
                    ),
                    MatchResult::SemanticFuzzy { node, similarity } => {
                        tracing::info!(
                            node_id = %node.node_id,
                            similarity = %format!("{similarity:.3}"),
                            "ChronosTrace matched via SimHash prompt tolerance"
                        );
                        (
                            node.node_id.clone(),
                            node.response_payload.clone(),
                            node.response_status.unwrap_or(200),
                            node.response_headers.clone().unwrap_or_default(),
                        )
                    }
                };
                // SSE recordings stream back as event streams; chaos applies to
                // JSON payloads only so a mutated marker cannot corrupt SSE.
                let sse_text = sse_events_from_payload(&resp_payload)
                    .map(|events| serialize_sse_events(&events))
                    .or_else(|| {
                        sse_chunks_from_payload(&resp_payload)
                            .map(|chunks| serialize_sse_v1_chunks(&chunks))
                    });
                if let Some(text) = sse_text {
                    advance_parent_locked(&mut guard, &session, node_id);
                    Outcome::Sse(text)
                } else {
                    let chaos_res = {
                        let ProxyState {
                            ref mut chaos,
                            ref session_locks,
                            ..
                        } = *guard;
                        session_locks.apply_chaos_for_session(&session, chaos, &resp_payload)
                    };

                    // Filter replayed headers through SAFE_RESPONSE_HEADERS so a
                    // crafted cassette cannot inject Set-Cookie, Location, etc. (SEC-013).
                    let mut recorded_header_map = HeaderMap::new();
                    for (name, value) in &recorded_headers {
                        if !is_safe_response_header(name) {
                            continue;
                        }
                        if let (Ok(header_name), Ok(header_value)) = (
                            HeaderName::from_bytes(name.as_bytes()),
                            HeaderValue::from_str(value),
                        ) {
                            recorded_header_map.insert(header_name, header_value);
                        }
                    }

                    let (status, headers, mut payload, delay_ms, should_advance) = match chaos_res {
                        ChaosOutcome::PassThrough(payload)
                        | ChaosOutcome::MutatedPayload(payload) => {
                            (recorded_status, recorded_header_map, payload, 0, true)
                        }
                        ChaosOutcome::DelayThenPassThrough { delay_ms, payload } => {
                            // Commit parent advance AFTER sleep so client cancellation
                            // during a latency spike does not corrupt session state (CONC-002).
                            (
                                recorded_status,
                                recorded_header_map,
                                payload,
                                delay_ms,
                                true,
                            )
                        }
                        ChaosOutcome::InjectedError {
                            status_code,
                            retry_after_secs,
                            body,
                        } => {
                            // Preserve DAG parent pointer on injected errors so client
                            // retries match the same node.
                            let mut injected_headers = HeaderMap::new();
                            if let Some(secs) = retry_after_secs {
                                if let Ok(val) = HeaderValue::from_str(&secs.to_string()) {
                                    injected_headers.insert(header::RETRY_AFTER, val);
                                }
                            }
                            (status_code, injected_headers, body, 0, false)
                        }
                    };

                    // Rehydrate incoming JSON-RPC `id` on HTTP MCP replay unless
                    // the response is a corrupted-raw chaos marker.
                    if kind == InteractionKind::McpToolCall {
                        if let Some(ref req_id) = incoming_mcp_id {
                            if payload.is_object()
                                && payload.get("_chronostrace_corrupted_raw").is_none()
                                && payload.get("error").and_then(|e| e.get("type")).is_none()
                            {
                                payload = inject_jsonrpc_id(payload, req_id);
                            }
                        }
                    }

                    // Advance synchronously only when there is no pre-response delay.
                    if should_advance && delay_ms == 0 {
                        advance_parent_locked(&mut guard, &session, node_id.clone());
                    }

                    Outcome::Replay {
                        node_id,
                        should_advance: should_advance && delay_ms > 0,
                        status,
                        headers,
                        payload,
                        delay_ms,
                    }
                }
            }
            Err(err) => Outcome::Miss(err.to_string()),
        }
    };

    match outcome {
        Outcome::Miss(err_msg) => (
            StatusCode::PRECONDITION_FAILED,
            Json(json!({
                "error": "CHRONOSTRACE_REPLAY_MISS",
                "message": err_msg
            })),
        )
            .into_response(),
        Outcome::Sse(text) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from(text))
            .unwrap_or_else(|_| (StatusCode::OK, "stream error").into_response()),
        Outcome::Replay {
            node_id,
            should_advance,
            status,
            headers,
            payload,
            delay_ms,
        } => {
            if delay_ms > 0 {
                let capped = delay_ms.min(60_000);
                tokio::time::sleep(Duration::from_millis(capped)).await;
                if should_advance {
                    let mut guard = lock_unpoisoned(&state);
                    advance_parent_locked(&mut guard, &session, node_id);
                }
            }
            let status_code = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
            let recorded_ct = headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if payload.is_null() && matches!(status, 202 | 204) {
                (status_code, headers, Body::empty()).into_response()
            } else if let Some(text) = payload.as_str() {
                if !recorded_ct.is_empty() && is_json_content_type(recorded_ct) {
                    (status_code, headers, Json(payload)).into_response()
                } else {
                    let mut headers = headers;
                    if !headers.contains_key(header::CONTENT_TYPE) {
                        headers
                            .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
                    }
                    (status_code, headers, Body::from(text.to_string())).into_response()
                }
            } else {
                (status_code, headers, Json(payload)).into_response()
            }
        }
    }
}

fn advance_parent_locked(guard: &mut ProxyState, session: &Option<String>, node_id: String) {
    match session {
        Some(key) => {
            let ProxyState {
                ref mut sessions,
                ref session_locks,
                ..
            } = *guard;
            session_locks.record_session_parent(sessions, key.clone(), Some(node_id));
        }
        None => {
            guard.current_parent_id = Some(node_id);
        }
    }
}

/// Record-mode counterpart of [`process_interaction`]: forwards the ORIGINAL
/// request to the configured upstream, stores the scrubbed request/response as
/// a new cassette node, and returns the upstream response to the client verbatim.
pub async fn record_interaction(
    state: Arc<Mutex<ProxyState>>,
    kind: InteractionKind,
    session: Option<String>,
    path: &str,
    forwarded_headers: Vec<(String, String)>,
    raw_request: Value,
    session_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
) -> Response {
    let (base_url, client) = {
        let guard = lock_unpoisoned(&state);
        match &guard.upstream {
            Some(up) => (up.base_url.clone(), up.client.clone()),
            None => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({
                        "error": "CHRONOSTRACE_NOT_RECORDING",
                        "message": "record mode is not configured"
                    })),
                )
                    .into_response();
            }
        }
    };

    let (scrubbed_req, parent_id) = {
        let guard = lock_unpoisoned(&state);
        let to_store = if kind == InteractionKind::McpToolCall {
            strip_jsonrpc_id(&raw_request)
        } else {
            replay_payload(path, raw_request.clone())
        };
        let scrubbed = guard.scrubber.scrub_json(&to_store);
        let parent = match &session {
            Some(key) => guard.sessions.get(key).cloned().flatten(),
            None => guard.current_parent_id.clone(),
        };
        (scrubbed, parent)
    };

    let started = Instant::now();
    let upstream =
        match send_upstream_request(&client, &base_url, path, &raw_request, &forwarded_headers)
            .await
        {
            Ok(resp) => resp,
            Err(message) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({
                        "error": "CHRONOSTRACE_UPSTREAM_ERROR",
                        "message": message
                    })),
                )
                    .into_response();
            }
        };

    let status = upstream.status();
    let upstream_headers = upstream.headers().clone();
    let content_type = upstream_headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    if !status.is_success() {
        let body = match read_bounded_body(upstream, MAX_UPSTREAM_BODY_BYTES).await {
            Ok(b) => b,
            Err(message) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({
                        "error": "CHRONOSTRACE_UPSTREAM_ERROR",
                        "message": message
                    })),
                )
                    .into_response();
            }
        };
        let (safe_headers, payload) = {
            let guard = lock_unpoisoned(&state);
            let safe_h = collect_scrubbed_safe_response_headers(&upstream_headers, &guard.scrubber);
            let scrubbed_payload = if is_json_content_type(&content_type) {
                match serde_json::from_slice::<Value>(&body) {
                    Ok(value) => guard.scrubber.scrub_json(&value),
                    Err(_) => {
                        // SEC-001: scrub malformed JSON error bodies before persisting.
                        let text = String::from_utf8_lossy(&body);
                        Value::String(guard.scrubber.scrub_str(&text))
                    }
                }
            } else {
                // SEC-001: scrub non-JSON (text/HTML) error bodies before persisting.
                let text = String::from_utf8_lossy(&body);
                Value::String(guard.scrubber.scrub_str(&text))
            };
            (safe_h, scrubbed_payload)
        };
        record_node_and_advance(
            &state,
            &session,
            &parent_id,
            kind,
            &scrubbed_req,
            payload,
            started.elapsed().as_millis() as u64,
            Some(status.as_u16()),
            Some(safe_headers),
        );

        let mut builder = Response::builder().status(status);
        let live_safe = collect_safe_response_headers(&upstream_headers);
        for (name, value) in &live_safe {
            if !value.is_empty() {
                builder = builder.header(name.as_str(), value.as_str());
            }
        }
        if status.is_redirection() {
            if let Some(loc) = upstream_headers
                .get(header::LOCATION)
                .and_then(|v| v.to_str().ok())
            {
                builder = builder.header(header::LOCATION, loc);
            }
        }
        return builder
            .body(Body::from(body))
            .unwrap_or_else(|_| (status, "upstream error").into_response());
    }

    if is_sse_content_type(&content_type) {
        return stream_sse_record(
            state,
            session,
            parent_id,
            kind,
            scrubbed_req,
            upstream,
            started,
            session_guard,
        )
        .await;
    }

    // MCP Streamable HTTP notifications commonly return 202 Accepted or
    // 204 No Content with an empty body (PROTO-002).
    if status == StatusCode::ACCEPTED || status == StatusCode::NO_CONTENT {
        let body = match read_bounded_body(upstream, MAX_UPSTREAM_BODY_BYTES).await {
            Ok(b) => b,
            Err(message) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({
                        "error": "CHRONOSTRACE_UPSTREAM_ERROR",
                        "message": message
                    })),
                )
                    .into_response();
            }
        };
        if body.is_empty() {
            let safe_headers = {
                let guard = lock_unpoisoned(&state);
                collect_scrubbed_safe_response_headers(&upstream_headers, &guard.scrubber)
            };
            let stored_headers = if safe_headers.is_empty() {
                None
            } else {
                Some(safe_headers)
            };
            record_node_and_advance(
                &state,
                &session,
                &parent_id,
                kind,
                &scrubbed_req,
                Value::Null,
                started.elapsed().as_millis() as u64,
                Some(status.as_u16()),
                stored_headers,
            );
            let mut builder = Response::builder().status(status);
            for (name, value) in collect_safe_response_headers(&upstream_headers) {
                if !value.is_empty() {
                    builder = builder.header(name.as_str(), value.as_str());
                }
            }
            return builder
                .body(Body::empty())
                .unwrap_or_else(|_| status.into_response());
        }
        // If 202 carried a JSON payload, record it as JSON; otherwise reject unsupported content.
        if is_json_content_type(&content_type) {
            return record_json_2xx_response(
                &state,
                &session,
                &parent_id,
                kind,
                &scrubbed_req,
                status,
                &upstream_headers,
                &content_type,
                body,
                started,
            );
        }
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "error": "CHRONOSTRACE_UPSTREAM_ERROR",
                "message": "upstream 202/204 response carried non-JSON body; not recorded"
            })),
        )
            .into_response();
    }

    if is_json_content_type(&content_type) {
        let body = match read_bounded_body(upstream, MAX_UPSTREAM_BODY_BYTES).await {
            Ok(b) => b,
            Err(message) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({
                        "error": "CHRONOSTRACE_UPSTREAM_ERROR",
                        "message": message
                    })),
                )
                    .into_response();
            }
        };
        return record_json_2xx_response(
            &state,
            &session,
            &parent_id,
            kind,
            &scrubbed_req,
            status,
            &upstream_headers,
            &content_type,
            body,
            started,
        );
    }

    (
        StatusCode::BAD_GATEWAY,
        Json(json!({
            "error": "CHRONOSTRACE_UPSTREAM_ERROR",
            "message": "upstream content type is neither JSON nor SSE; not recorded"
        })),
    )
        .into_response()
}

#[allow(clippy::too_many_arguments)]
fn record_json_2xx_response(
    state: &Arc<Mutex<ProxyState>>,
    session: &Option<String>,
    parent_id: &Option<String>,
    kind: InteractionKind,
    scrubbed_req: &Value,
    status: StatusCode,
    upstream_headers: &HeaderMap,
    content_type: &str,
    body: Vec<u8>,
    started: Instant,
) -> Response {
    let raw_json: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => {
            return (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": "CHRONOSTRACE_UPSTREAM_ERROR",
                    "message": "upstream claimed JSON but the body did not parse"
                })),
            )
                .into_response();
        }
    };
    let (scrubbed_resp, stored_headers) = {
        let guard = lock_unpoisoned(state);
        let to_store = if kind == InteractionKind::McpToolCall {
            strip_jsonrpc_id(&raw_json)
        } else {
            raw_json.clone()
        };
        let scrubbed = guard.scrubber.scrub_json(&to_store);
        // Persist extra safe headers (e.g. mcp-session-id) when present on 2xx.
        let safe_h = collect_scrubbed_safe_response_headers(upstream_headers, &guard.scrubber);
        let has_extra = safe_h.keys().any(|k| k != "content-type");
        (scrubbed, has_extra.then_some(safe_h))
    };
    let stored_status = if status == StatusCode::OK {
        None
    } else {
        Some(status.as_u16())
    };
    record_node_and_advance(
        state,
        session,
        parent_id,
        kind,
        scrubbed_req,
        scrubbed_resp,
        started.elapsed().as_millis() as u64,
        stored_status,
        stored_headers,
    );
    let mut builder = Response::builder().status(status);
    let live_safe = collect_safe_response_headers(upstream_headers);
    if !live_safe.contains_key("content-type") && !content_type.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, content_type);
    }
    for (name, value) in &live_safe {
        if !value.is_empty() {
            builder = builder.header(name.as_str(), value.as_str());
        }
    }
    builder
        .body(Body::from(body))
        .unwrap_or_else(|_| (status, Json(raw_json)).into_response())
}

async fn read_bounded_body(
    upstream: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    if let Some(len) = upstream.content_length() {
        if len > max_bytes as u64 {
            return Err(format!(
                "upstream response body ({len} bytes) exceeds limit ({max_bytes} bytes)"
            ));
        }
    }
    let mut stream = upstream.bytes_stream();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let bytes = chunk.map_err(|e| e.without_url().to_string())?;
        if out.len().saturating_add(bytes.len()) > max_bytes {
            return Err(format!(
                "upstream response body exceeded maximum allowed size ({max_bytes} bytes)"
            ));
        }
        out.extend_from_slice(&bytes);
    }
    Ok(out)
}

/// Streams an SSE record: pumps upstream bytes to the client as they arrive
/// while parsing events incrementally, and records the node only when the
/// stream ends cleanly with an active client.
///
/// - Client disconnect immediately cancels upstream reading via `tx.closed()`
///   and releases `_session_guard` without recording a partial stream (`SSE-004`).
/// - Upstream mid-stream error propagates a body stream error downstream so
///   the client never mistakes a truncated stream for clean EOF (`SSE-003`).
#[allow(clippy::too_many_arguments)]
async fn stream_sse_record(
    state: Arc<Mutex<ProxyState>>,
    session: Option<String>,
    parent_id: Option<String>,
    kind: InteractionKind,
    scrubbed_req: Value,
    upstream: reqwest::Response,
    started: Instant,
    session_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
) -> Response {
    let content_type = upstream
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("text/event-stream")
        .to_string();
    let mut byte_stream = upstream.bytes_stream();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(16);
    tokio::spawn(async move {
        let _session_guard = session_guard;
        let mut parser = SseParser::new();
        let mut events = Vec::new();
        let mut overflowed = false;

        loop {
            tokio::select! {
                biased;
                _ = tx.closed() => {
                    // Client disconnected while waiting for upstream: abort immediately
                    // and leave the cassette and session parent untouched.
                    return;
                }
                next = byte_stream.next() => {
                    match next {
                        Some(Ok(bytes)) => {
                            if !overflowed {
                                let parsed = parser.feed(&bytes);
                                if parser.is_overflowed() || events.len().saturating_add(parsed.len()) > MAX_SSE_EVENTS {
                                    overflowed = true;
                                    events.clear();
                                } else {
                                    events.extend(parsed);
                                }
                            }
                            if tx.send(Ok(bytes)).await.is_err() {
                                return;
                            }
                        }
                        Some(Err(e)) => {
                            // Propagate mid-stream transport failure downstream so the
                            // client does not see a clean 200 OK EOF on a truncated stream.
                            let _ = tx.send(Err(std::io::Error::other(e.without_url().to_string()))).await;
                            return;
                        }
                        None => break,
                    }
                }
            }
        }

        if tx.is_closed() || overflowed || parser.is_overflowed() {
            return;
        }
        if let Some(event) = parser.finish() {
            if events.len() < MAX_SSE_EVENTS {
                events.push(event);
            } else {
                return;
            }
        }
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let stored_events = {
            let guard = lock_unpoisoned(&state);
            events
                .iter()
                .map(|e| scrub_sse_event(&guard.scrubber, e))
                .collect::<Vec<_>>()
        };
        let payload = sse_marker_payload_v2(stored_events);
        record_node_and_advance(
            &state,
            &session,
            &parent_id,
            kind,
            &scrubbed_req,
            payload,
            elapsed_ms,
            None,
            None,
        );
    });
    let body_stream = stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from_stream(body_stream))
        .unwrap_or_else(|_| (StatusCode::OK, "stream error").into_response())
}

#[allow(clippy::too_many_arguments)]
fn record_node_and_advance(
    state: &Arc<Mutex<ProxyState>>,
    session: &Option<String>,
    parent_id: &Option<String>,
    kind: InteractionKind,
    scrubbed_req: &Value,
    response_payload: Value,
    elapsed_ms: u64,
    response_status: Option<u16>,
    response_headers: Option<BTreeMap<String, String>>,
) {
    let mut guard = lock_unpoisoned(state);
    let (prompt_text, structural_tools) = extract_features_for_kind(kind, scrubbed_req);
    let node_id = guard.cassette.record_node_full(
        parent_id.clone(),
        kind,
        &prompt_text,
        &structural_tools,
        scrubbed_req.clone(),
        response_payload,
        elapsed_ms,
        response_status,
        response_headers,
    );
    advance_parent_locked(&mut guard, session, node_id);
}

/// Derive matching inputs from a normalized, scrubbed request for recording or editing.
pub fn extract_features_for_kind(kind: InteractionKind, scrubbed_req: &Value) -> (String, Value) {
    if kind == InteractionKind::McpToolCall {
        return extract_mcp_matching_features(scrubbed_req);
    }
    (
        extract_prompt_text(scrubbed_req),
        extract_structural_tools(scrubbed_req),
    )
}

fn extract_text_blocks(blocks: &[Value], include_input_text: bool) -> Vec<String> {
    blocks
        .iter()
        .flat_map(|b| {
            let block_type = b.get("type").and_then(|t| t.as_str());
            if block_type == Some("text")
                || (include_input_text && block_type == Some("input_text"))
            {
                b.get("text")
                    .and_then(|t| t.as_str())
                    .map(|s| vec![s.to_string()])
                    .unwrap_or_default()
            } else if block_type == Some("tool_result") {
                match b.get("content") {
                    Some(Value::String(s)) => vec![s.clone()],
                    Some(Value::Array(nested)) => extract_text_blocks(nested, include_input_text),
                    _ => Vec::new(),
                }
            } else {
                Vec::new()
            }
        })
        .collect()
}

fn extract_prompt_text(req: &Value) -> String {
    if let Some(messages) = req.get("messages").and_then(|m| m.as_array()) {
        let mut parts = Vec::new();
        // Anthropic Messages API carries system prompts in a top-level `system` field.
        if let Some(system) = req.get("system") {
            match system {
                Value::String(s) if !s.is_empty() => parts.push(s.clone()),
                Value::Array(blocks) => parts.extend(extract_text_blocks(blocks, false)),
                _ => {}
            }
        }
        for m in messages {
            match m.get("content") {
                Some(Value::String(s)) => parts.push(s.clone()),
                Some(Value::Array(blocks)) => parts.extend(extract_text_blocks(blocks, false)),
                _ => {}
            }
        }
        if !parts.is_empty() {
            return parts.join("\n");
        }
    }
    // OpenAI Responses API: top-level `instructions` + `input` (string or item array).
    if let Some(input) = req.get("input") {
        let mut parts = Vec::new();
        if let Some(instructions) = req.get("instructions").and_then(|v| v.as_str()) {
            if !instructions.is_empty() {
                parts.push(instructions.to_string());
            }
        }
        match input {
            Value::String(s) => parts.push(s.clone()),
            Value::Array(items) => {
                for item in items {
                    match item {
                        Value::String(s) => parts.push(s.clone()),
                        Value::Object(_) => {
                            if item.get("type").and_then(|t| t.as_str())
                                == Some("function_call_output")
                            {
                                if let Some(output) = item.get("output").and_then(|o| o.as_str()) {
                                    parts.push(output.to_string());
                                }
                            } else {
                                match item.get("content") {
                                    Some(Value::String(s)) => parts.push(s.clone()),
                                    Some(Value::Array(blocks)) => {
                                        parts.extend(extract_text_blocks(blocks, true));
                                    }
                                    _ => {}
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        if !parts.is_empty() {
            return parts.join("\n");
        }
    }
    req.to_string()
}

fn extract_structural_tools(req: &Value) -> Value {
    // Native Ollama has a different tool/options schema. Require an exact
    // body match until a provider-specific fuzzy contract is available.
    if req
        .get("endpoint")
        .and_then(Value::as_str)
        .is_some_and(ollama)
        && req.get("body").is_some()
    {
        return req.clone();
    }
    if let Some(tools) = req.get("tools") {
        return tools.clone();
    }
    if let Some(params) = req.get("params") {
        return params.clone();
    }
    Value::Null
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::Path;
    use axum::response::sse::{Event, Sse};
    use chronostrace_chaos::{ChaosProfile, FaultKind};

    fn sample_proxy_state(chaos: Option<ChaosEngine>) -> Arc<Mutex<ProxyState>> {
        let mut cassette = Cassette::new("proxy_unit_test", 0.80);
        let tools = json!([{"name": "verify_order"}]);
        let prompt = "You are a helpful financial refund agent. Verify order ORD-900 for $50.";
        let req = json!({
            "model": "gpt-4o",
            "messages": [{"role": "system", "content": prompt}],
            "tools": tools
        });
        let resp = json!({"choices": [{"message": {"content": "Verified ORD-900"}}]});
        cassette.record_node(
            None,
            InteractionKind::LlmCompletion,
            prompt,
            &tools,
            req,
            resp,
            15,
        );

        Arc::new(Mutex::new(ProxyState {
            cassette,
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos,
            upstream: None,
            session_locks: SessionLocks::default(),
        }))
    }

    async fn response_json(resp: Response) -> (StatusCode, HeaderMap, Value) {
        let (parts, body) = resp.into_parts();
        let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        (
            parts.status,
            parts.headers,
            serde_json::from_slice(&bytes).unwrap(),
        )
    }

    async fn response_text(resp: Response) -> (StatusCode, HeaderMap, String) {
        let (parts, body) = resp.into_parts();
        let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        (
            parts.status,
            parts.headers,
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }

    #[tokio::test]
    async fn proxy_returns_200_on_exact_and_fuzzy_match() {
        let state = sample_proxy_state(None);
        let req = json!({
            "model": "gpt-4o",
            "messages": [{"role": "system", "content": "You are a helpful financial refund assistant! Verify order ORD-900 for $50."}],
            "tools": [{"name": "verify_order"}]
        });

        let (status, _, body) = response_json(
            process_interaction(state.clone(), InteractionKind::LlmCompletion, None, req).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["choices"][0]["message"]["content"], "Verified ORD-900");
        assert!(state.lock().unwrap().current_parent_id.is_some());
    }

    #[tokio::test]
    async fn proxy_returns_412_on_safety_critical_amount_mutation() {
        let state = sample_proxy_state(None);
        let mutated_req = json!({
            "model": "gpt-4o",
            "messages": [{"role": "system", "content": "You are a helpful financial refund agent. Verify order ORD-900 for $500."}],
            "tools": [{"name": "verify_order"}]
        });

        let (status, _, body) = response_json(
            process_interaction(state, InteractionKind::LlmCompletion, None, mutated_req).await,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(body["error"], "CHRONOSTRACE_REPLAY_MISS");
    }

    #[tokio::test]
    async fn proxy_injects_http_429_with_retry_after_header_and_preserves_parent_id() {
        let chaos = ChaosEngine::new(ChaosProfile {
            name: "rate_limit_test".into(),
            seed: 7,
            probability: 1.0,
            fault: FaultKind::Http429RateLimit {
                retry_after_secs: 3,
            },
        });
        let state = sample_proxy_state(Some(chaos));
        let req = json!({
            "model": "gpt-4o",
            "messages": [{"role": "system", "content": "You are a helpful financial refund agent. Verify order ORD-900 for $50."}],
            "tools": [{"name": "verify_order"}]
        });

        let (status, headers, _) = response_json(
            process_interaction(state.clone(), InteractionKind::LlmCompletion, None, req).await,
        )
        .await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            headers.get(header::RETRY_AFTER).unwrap().to_str().unwrap(),
            "3"
        );
        // Parent pointer must not advance when HTTP 429 fails the step so retries still match.
        assert!(state.lock().unwrap().current_parent_id.is_none());
    }

    // CT-HARDEN-008: every chaos profile manifests through HTTP replay
    // (429 is also covered by the dedicated test above; this is the
    // full support matrix in one place).
    #[tokio::test]
    async fn harden008_http_replay_supports_all_chaos_profiles() {
        let matching_req = || {
            json!({
                "model": "gpt-4o",
                "messages": [{"role": "system", "content": "You are a helpful financial refund agent. Verify order ORD-900 for $50."}],
                "tools": [{"name": "verify_order"}]
            })
        };
        let recorded_resp = json!({"choices": [{"message": {"content": "Verified ORD-900"}}]});

        // http-429: injected error replaces the response entirely.
        let state = sample_proxy_state(Some(ChaosEngine::new(ChaosProfile {
            name: "m429".into(),
            seed: 11,
            probability: 1.0,
            fault: FaultKind::Http429RateLimit {
                retry_after_secs: 60,
            },
        })));
        let (status, headers, _) = response_json(
            process_interaction(state, InteractionKind::LlmCompletion, None, matching_req()).await,
        )
        .await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            headers.get(header::RETRY_AFTER).unwrap().to_str().unwrap(),
            "60"
        );

        // latency: the recorded payload passes through after the delay.
        let state = sample_proxy_state(Some(ChaosEngine::new(ChaosProfile {
            name: "mlat".into(),
            seed: 11,
            probability: 1.0,
            fault: FaultKind::LatencySpike { delay_ms: 200 },
        })));
        let started = Instant::now();
        let (status, _, body) = response_json(
            process_interaction(state, InteractionKind::LlmCompletion, None, matching_req()).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, recorded_resp);
        assert!(
            started.elapsed() >= Duration::from_millis(150),
            "latency fault must actually delay the replay"
        );

        // truncated: the payload is replaced by a corrupted prefix.
        let state = sample_proxy_state(Some(ChaosEngine::new(ChaosProfile {
            name: "mtrunc".into(),
            seed: 11,
            probability: 1.0,
            fault: FaultKind::TruncatedJsonPayload { keep_ratio: 0.5 },
        })));
        let (status, _, body) = response_json(
            process_interaction(state, InteractionKind::LlmCompletion, None, matching_req()).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let raw = serde_json::to_string(&recorded_resp).unwrap();
        let corrupted = body["_chronostrace_corrupted_raw"].as_str().unwrap();
        assert!(raw.starts_with(corrupted));
        assert!(corrupted.len() < raw.len());

        // drop-field: the named field is gone at every depth.
        let state = sample_proxy_state(Some(ChaosEngine::new(ChaosProfile {
            name: "mdrop".into(),
            seed: 11,
            probability: 1.0,
            fault: FaultKind::DropSchemaField {
                field_name: "content".to_string(),
            },
        })));
        let (status, _, body) = response_json(
            process_interaction(state, InteractionKind::LlmCompletion, None, matching_req()).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["choices"][0]["message"].get("content").is_none());

        // service-503: injected error, no retry-after.
        let state = sample_proxy_state(Some(ChaosEngine::new(ChaosProfile {
            name: "m503".into(),
            seed: 11,
            probability: 1.0,
            fault: FaultKind::ServiceUnavailable503,
        })));
        let (status, headers, _) = response_json(
            process_interaction(state, InteractionKind::LlmCompletion, None, matching_req()).await,
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(headers.get(header::RETRY_AFTER).is_none());
    }

    #[test]
    fn session_key_parses_header_and_ignores_blank() {
        let mut headers = HeaderMap::new();
        assert!(session_key(&headers).is_none());
        headers.insert(
            "x-chronostrace-session",
            HeaderValue::from_static("  session-a  "),
        );
        assert_eq!(session_key(&headers).as_deref(), Some("session-a"));
        headers.insert("x-chronostrace-session", HeaderValue::from_static("   "));
        assert!(session_key(&headers).is_none());
    }

    #[tokio::test]
    async fn proxy_sessions_have_independent_dag_parents() {
        let state = sample_proxy_state(None);
        let node_id = state.lock().unwrap().cassette.nodes[0].node_id.clone();
        let req = || {
            json!({
                "model": "gpt-4o",
                "messages": [{"role": "system", "content": "You are a helpful financial refund agent. Verify order ORD-900 for $50."}],
                "tools": [{"name": "verify_order"}]
            })
        };

        // Session A matches the root node and advances only its own pointer.
        let (status, _, _) = response_json(
            process_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                Some("session-a".to_string()),
                req(),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // Session B replays the same trajectory independently: its parent
        // is still None, so it matches the root node again.
        let (status, _, _) = response_json(
            process_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                Some("session-b".to_string()),
                req(),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        // Session A replaying the same request again now misses: its parent
        // advanced past the root node, and no child was recorded.
        let (status, _, _) = response_json(
            process_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                Some("session-a".to_string()),
                req(),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);

        let guard = state.lock().unwrap();
        assert_eq!(
            guard.sessions.get("session-a").cloned().flatten(),
            Some(node_id.clone())
        );
        assert_eq!(
            guard.sessions.get("session-b").cloned().flatten(),
            Some(node_id)
        );
        // The default pointer was never touched by session traffic.
        assert!(guard.current_parent_id.is_none());
    }

    #[tokio::test]
    async fn proxy_http_mcp_prompts_get_param_change_misses() {
        // The HTTP handler derives structural tools from the full params,
        // so unlike the old stdio extractor it never had the method-only
        // hole. This test locks that behavior in.
        let mut cassette = Cassette::new("http_mcp_prompts", 0.80);
        let req_a = json!({"jsonrpc": "2.0", "method": "prompts/get", "params": {"name": "greeting", "arguments": {}}});
        let resp = json!({"result": "hello"});
        cassette.record_node(
            None,
            InteractionKind::McpToolCall,
            &req_a.to_string(),
            &req_a["params"],
            req_a.clone(),
            resp,
            5,
        );
        let state = Arc::new(Mutex::new(ProxyState {
            cassette,
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: None,
            upstream: None,
            session_locks: SessionLocks::default(),
        }));
        let (status, _, _) = response_json(
            process_interaction(
                state.clone(),
                InteractionKind::McpToolCall,
                None,
                req_a.clone(),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let req_b = json!({"jsonrpc": "2.0", "method": "prompts/get", "params": {"name": "farewell", "arguments": {}}});
        let (status, _, _) = response_json(
            process_interaction(state, InteractionKind::McpToolCall, None, req_b).await,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
    }

    /// Fake upstream server for record-mode tests: a JSON echo endpoint
    /// that requires a bearer token, an SSE endpoint, and a failing
    /// endpoint. Returns its base URL; the server task lives until the
    /// test runtime shuts down.
    async fn fake_upstream() -> String {
        let app = Router::new()
            .route(
                "/v1/chat/completions",
                post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                    if headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        != Some("Bearer test-key")
                    {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"error": "unauthorized"})),
                        );
                    }
                    (StatusCode::OK, Json(json!({"echo": body})))
                }),
            )
            .route(
                "/v1/stream",
                post(|Json(_body): Json<Value>| async {
                    let events = vec!["{\"delta\":\"hi\"}", "{\"delta\":\"there\"}", "[DONE]"];
                    let stream = stream::iter(
                        events
                            .into_iter()
                            .map(|c| Ok::<_, std::convert::Infallible>(Event::default().data(c))),
                    );
                    Sse::new(stream)
                }),
            )
            .route(
                "/v1/fail",
                post(|Json(_body): Json<Value>| async {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({"error": "boom"})),
                    )
                }),
            )
            .route(
                "/v1/body-key",
                post(|Json(body): Json<Value>| async move {
                    if body.get("api_key").and_then(|v| v.as_str()) != Some("live-key-123") {
                        return (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"error": "body api_key missing or wrong"})),
                        );
                    }
                    (StatusCode::OK, Json(json!({"echo": body})))
                }),
            )
            .route(
                "/v1/anthropic",
                post(|headers: HeaderMap, Json(_body): Json<Value>| async move {
                    let key_ok =
                        headers.get("x-api-key").and_then(|v| v.to_str().ok()) == Some("ant-key-1");
                    let version_ok = headers
                        .get("anthropic-version")
                        .and_then(|v| v.to_str().ok())
                        == Some("2023-06-01");
                    if key_ok && version_ok {
                        (StatusCode::OK, Json(json!({"ok": true})))
                    } else {
                        (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"error": "anthropic headers missing"})),
                        )
                    }
                }),
            )
            .route(
                "/v1/broken-stream",
                post(|Json(_body): Json<Value>| async move {
                    let chunks: Vec<Result<axum::body::Bytes, std::io::Error>> = vec![
                        Ok(axum::body::Bytes::from("data: {\"delta\":\"first\"}\n\n")),
                        Err(std::io::Error::other("boom")),
                    ];
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(stream::iter(chunks)),
                    )
                }),
            )
            .route(
                "/v1/messy-stream",
                post(|Json(_body): Json<Value>| async move {
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from("garbage line\nretry: not-a-number\nid: bad\0id\ndata: ok\n\n"),
                    )
                }),
            )
            .route(
                "/v1/err/:code",
                post(
                    |Path(code): Path<u16>, Json(_body): Json<Value>| async move {
                        let status =
                            StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                        let body = json!({"error": format!("upstream error {code}")});
                        if status == StatusCode::TOO_MANY_REQUESTS {
                            (status, [(header::RETRY_AFTER, "5")], Json(body)).into_response()
                        } else {
                            (status, Json(body)).into_response()
                        }
                    },
                ),
            )
            .route(
                "/v1/err-text",
                post(|Json(_body): Json<Value>| async move {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(header::CONTENT_TYPE, "text/plain")],
                        Body::from("boom text"),
                    )
                }),
            )
            .route(
                "/v1/slow",
                post(|Json(body): Json<Value>| async move {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    (StatusCode::OK, Json(json!({"echo": body})))
                }),
            )
            .route(
                "/v1/echo-headers",
                post(|headers: HeaderMap, Json(_body): Json<Value>| async move {
                    let mut echoed = serde_json::Map::new();
                    for (name, value) in headers.iter() {
                        if name.as_str() == "host" || name.as_str() == "content-length" {
                            continue;
                        }
                        if let Ok(v) = value.to_str() {
                            echoed.insert(name.as_str().to_string(), Value::String(v.to_string()));
                        }
                    }
                    (StatusCode::OK, Json(Value::Object(echoed)))
                }),
            )
            .route(
                "/v1/responses",
                post(|Json(body): Json<Value>| async move {
                    (StatusCode::OK, Json(json!({"echo": body})))
                }),
            )
            .route(
                "/mcp",
                post(|Json(body): Json<Value>| async move {
                    (StatusCode::OK, Json(json!({"echo": body})))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    /// Gated SSE upstream for the incremental-streaming proof: it emits
    /// one Anthropic-style event, then waits for the test to release the
    /// gate before emitting the rest. If the proxy buffered the whole
    /// upstream body, the test could never observe the first event
    /// before releasing the gate.
    async fn gated_sse_upstream() -> (String, Arc<tokio::sync::Notify>) {
        let notify = Arc::new(tokio::sync::Notify::new());
        let notify_for_route = notify.clone();
        let notify_for_broken = notify.clone();
        let app = Router::new()
            .route(
                "/v1/gated-broken",
                post(move |Json(_body): Json<Value>| {
                    let notify = notify_for_broken.clone();
                    async move {
                        // Raw body stream (not axum Sse) so the error
                        // item reaches the wire exactly as a body error.
                        let stream = stream::unfold((0u8, notify), |(step, notify)| async move {
                            match step {
                                0 => Some((
                                    Ok::<_, std::io::Error>(axum::body::Bytes::from(
                                        "data: {\"delta\":\"first\"}\n\n",
                                    )),
                                    (1, notify),
                                )),
                                1 => {
                                    notify.notified().await;
                                    Some((
                                        Err::<_, std::io::Error>(std::io::Error::other("boom")),
                                        (2, notify),
                                    ))
                                }
                                _ => None,
                            }
                        });
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from_stream(stream),
                        )
                    }
                }),
            )
            .route(
                "/v1/gated-stream",
                post(move |Json(_body): Json<Value>| {
                    let notify = notify_for_route.clone();
                    async move {
                        let stream = stream::unfold((0u8, notify), |(step, notify)| async move {
                            match step {
                                0 => Some((
                                    Ok::<_, std::convert::Infallible>(
                                        Event::default()
                                            .event("content_block_delta")
                                            .data("{\"delta\":\"first\"}"),
                                    ),
                                    (1, notify),
                                )),
                                1 => {
                                    notify.notified().await;
                                    Some((
                                        Ok::<_, std::convert::Infallible>(
                                            Event::default()
                                                .event("message_stop")
                                                .data("{\"type\":\"message_stop\"}"),
                                        ),
                                        (2, notify),
                                    ))
                                }
                                2 => Some((
                                    Ok::<_, std::convert::Infallible>(
                                        Event::default().data("[DONE]"),
                                    ),
                                    (3, notify),
                                )),
                                _ => None,
                            }
                        });
                        Sse::new(stream)
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), notify)
    }

    fn bearer_headers() -> Vec<(String, String)> {
        vec![("authorization".to_string(), "Bearer test-key".to_string())]
    }

    fn record_state(base_url: String) -> Arc<Mutex<ProxyState>> {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        Arc::new(Mutex::new(ProxyState {
            cassette: Cassette::new("record_test", 0.80),
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: None,
            upstream: Some(UpstreamTarget { base_url, client }),
            session_locks: SessionLocks::default(),
        }))
    }

    #[tokio::test]
    async fn record_mode_forwards_json_and_records_node() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
        let (status, _, body) = response_json(
            record_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                "/v1/chat/completions",
                bearer_headers(),
                req,
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["echo"]["model"], "gpt-4o");
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 1);
        assert!(guard.current_parent_id.is_some());
    }

    #[tokio::test]
    async fn record_mode_records_errors_and_passes_them_through() {
        let base = fake_upstream().await;
        let state = record_state(base);
        // Missing bearer token: the upstream 401 passes through AND is recorded.
        // (CT-HARDEN-004 changed this on purpose: unrecorded errors used
        // to replay as 200. The client still sees the verbatim response.)
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
        let (status, _, body) = response_json(
            record_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                "/v1/chat/completions",
                vec![],
                req,
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body["error"], "unauthorized");
        // Upstream 500: same treatment.
        let (status, _, _) = response_json(
            record_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                "/v1/fail",
                bearer_headers(),
                json!({}),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 2);
        assert_eq!(guard.cassette.nodes[0].response_status, Some(401));
        assert_eq!(guard.cassette.nodes[1].response_status, Some(500));
    }

    // CT-HARDEN-001 reproduction: the upstream needs a body api_key to
    // authenticate. Scrubbing before forwarding redacts it, so the
    // upstream rejects the request and nothing is recorded.
    #[tokio::test]
    async fn harden001_body_credential_reaches_upstream_but_not_cassette() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let req = json!({"model": "gpt-4o", "api_key": "live-key-123", "messages": [{"role": "user", "content": "hi"}]});
        let (status, _, body) = response_json(
            record_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                "/v1/body-key",
                vec![],
                req,
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["echo"]["model"], "gpt-4o");
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 1);
        let stored = guard.cassette.nodes[0].request_payload.to_string();
        assert!(
            !stored.contains("live-key-123"),
            "cassette must never persist the live credential: {stored}"
        );
    }

    // CT-HARDEN-001 reproduction: a secret inside prompt text must reach
    // the upstream verbatim (the upstream echoes it) while the stored
    // node holds only the redacted form.
    #[tokio::test]
    async fn harden001_secret_prompt_reaches_upstream_verbatim() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let secret = "sk-proj-abcdefghijklmnopqrstuvwx";
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": format!("my key is {secret}")}]});
        let (status, _, body) = response_json(
            record_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                "/v1/chat/completions",
                bearer_headers(),
                req,
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let echoed = body["echo"].to_string();
        assert!(
            echoed.contains(secret),
            "upstream must receive the original prompt, got: {echoed}"
        );
        let guard = state.lock().unwrap();
        let stored = guard.cassette.nodes[0].request_payload.to_string();
        assert!(
            !stored.contains(secret),
            "cassette leaked the secret: {stored}"
        );
    }

    // CT-HARDEN-002 reproduction (handler path): an Anthropic-style
    // upstream requires x-api-key + anthropic-version. The current
    // forwarder drops both, so dispatch must fail with 401 today.
    #[tokio::test]
    async fn harden002_anthropic_headers_reach_upstream_via_dispatch() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let mut headers = HeaderMap::new();
        headers.insert("x-api-key", HeaderValue::from_static("ant-key-1"));
        headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
        let (status, _, _) = response_json(
            dispatch(
                state.clone(),
                InteractionKind::LlmCompletion,
                "/v1/anthropic",
                headers,
                json!({"model": "claude-test", "messages": [{"role": "user", "content": "hi"}]}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(state.lock().unwrap().cassette.nodes.len(), 1);
    }

    // CT-HARDEN-002 guard: headers outside the allowlist must never be
    // forwarded, even when the client sends them.
    #[tokio::test]
    async fn harden002_non_allowlisted_headers_are_dropped() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let mut headers = HeaderMap::new();
        headers.insert("authorization", HeaderValue::from_static("Bearer test-key"));
        headers.insert("cookie", HeaderValue::from_static("session=secret"));
        headers.insert(
            "x-custom-secret",
            HeaderValue::from_static("should-not-arrive"),
        );
        let (status, _, body) = response_json(
            dispatch(
                state.clone(),
                InteractionKind::LlmCompletion,
                "/v1/echo-headers",
                headers,
                json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["authorization"], "Bearer test-key");
        assert!(body.get("cookie").is_none());
        assert!(body.get("x-custom-secret").is_none());
    }

    #[tokio::test]
    async fn record_mode_records_sse_events_and_replays_as_event_stream() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}], "stream": true});
        let (status, headers, text) = response_text(
            record_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                "/v1/stream",
                bearer_headers(),
                req.clone(),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/event-stream"));
        assert!(text.contains("data: {\"delta\":\"hi\"}"));
        assert!(text.contains("data: [DONE]"));
        // The stored node carries the version-2 SSE marker, not the
        // raw stream, with the events preserved structurally.
        {
            let guard = state.lock().unwrap();
            assert_eq!(guard.cassette.nodes.len(), 1);
            let events =
                sse_events_from_payload(&guard.cassette.nodes[0].response_payload).unwrap();
            let datas: Vec<&str> = events.iter().map(|e| e.data.as_str()).collect();
            assert_eq!(
                datas,
                vec!["{\"delta\":\"hi\"}", "{\"delta\":\"there\"}", "[DONE]"]
            );
        }
        // Replay the same request (now in replay mode) streams the events
        // back instead of returning JSON.
        {
            let mut guard = state.lock().unwrap();
            guard.upstream = None;
            guard.current_parent_id = None;
        }
        let (status, headers, text) = response_text(
            process_interaction(state.clone(), InteractionKind::LlmCompletion, None, req).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/event-stream"));
        assert!(text.contains("data: {\"delta\":\"there\"}"));
        assert!(text.contains("data: [DONE]"));
    }

    // CT-HARDEN-003: the first event must arrive while the upstream is
    // still gated (incremental streaming, not full buffering), and the
    // recorded node must preserve event names structurally.
    #[tokio::test]
    async fn harden003_record_streams_incrementally_and_preserves_event_fields() {
        let (base, gate) = gated_sse_upstream().await;
        let state = record_state(base);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}], "stream": true});
        let resp = record_interaction(
            state.clone(),
            InteractionKind::LlmCompletion,
            None,
            "/v1/gated-stream",
            vec![],
            req,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let (_, body) = resp.into_parts();
        let mut data_stream = body.into_data_stream();
        // Accumulate until the first event is fully visible. The
        // upstream cannot emit anything else until the gate releases,
        // so everything seen here is the first event, however chunked.
        let mut first = String::new();
        while !(first.contains("content_block_delta") && first.contains("first")) {
            let chunk = data_stream.next().await.expect("stream must yield");
            first.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        // Gate still closed at this point: a buffering proxy could not
        // have delivered anything yet.
        gate.notify_one();
        let mut rest = String::new();
        while let Some(chunk) = data_stream.next().await {
            rest.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        assert!(rest.contains("message_stop"));
        assert!(rest.contains("[DONE]"));
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 1);
        let events = sse_events_from_payload(&guard.cassette.nodes[0].response_payload).unwrap();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].event.as_deref(), Some("content_block_delta"));
        assert_eq!(events[0].data, "{\"delta\":\"first\"}");
        assert_eq!(events[1].event.as_deref(), Some("message_stop"));
        assert_eq!(events[2].data, "[DONE]");
    }

    // CT-HARDEN-003: an interrupted stream must not be recorded.
    // Immediate breakage surfaces in reqwest as a send() error
    // (hyper reports IncompleteMessage), so the proxy answers 502
    // rather than a truncated 200 — and records nothing.
    #[tokio::test]
    async fn harden003_interrupted_stream_records_nothing() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}], "stream": true});
        let resp = record_interaction(
            state.clone(),
            InteractionKind::LlmCompletion,
            None,
            "/v1/broken-stream",
            vec![],
            req,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);
        let guard = state.lock().unwrap();
        assert!(guard.cassette.nodes.is_empty());
        assert!(guard.current_parent_id.is_none());
    }

    // CT-HARDEN-003: a stream that breaks AFTER the first event must
    // still not be recorded, and the client must see the prefix it
    // already received (200 with a truncated body), not an error.
    #[tokio::test]
    async fn harden003_late_break_records_nothing() {
        let (base, gate) = gated_sse_upstream().await;
        let state = record_state(base);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}], "stream": true});
        let resp = record_interaction(
            state.clone(),
            InteractionKind::LlmCompletion,
            None,
            "/v1/gated-broken",
            vec![],
            req,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let (_, body) = resp.into_parts();
        let mut data_stream = body.into_data_stream();
        let mut first = String::new();
        while !first.contains("first") {
            let chunk = data_stream.next().await.expect("stream must yield");
            first.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        gate.notify_one();
        let mut rest = String::new();
        let mut saw_stream_error = false;
        while let Some(chunk) = data_stream.next().await {
            match chunk {
                Ok(bytes) => rest.push_str(&String::from_utf8_lossy(&bytes)),
                Err(_) => {
                    saw_stream_error = true;
                    break;
                }
            }
        }
        assert!(
            saw_stream_error,
            "mid-stream upstream failure must surface as a stream error, not clean EOF"
        );
        assert!(!rest.contains("second"));
        let guard = state.lock().unwrap();
        assert!(guard.cassette.nodes.is_empty());
        assert!(guard.current_parent_id.is_none());
    }

    // CT-HARDEN-003: malformed SSE lines never become events.
    #[tokio::test]
    async fn harden003_malformed_stream_lines_are_ignored() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}], "stream": true});
        let resp = record_interaction(
            state.clone(),
            InteractionKind::LlmCompletion,
            None,
            "/v1/messy-stream",
            vec![],
            req,
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let (_, _, _) = response_text(resp).await;
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 1);
        let events = sse_events_from_payload(&guard.cassette.nodes[0].response_payload).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "ok");
        assert_eq!(events[0].event, None);
        assert_eq!(events[0].retry, None);
    }

    // CT-HARDEN-003: version-1 recordings (bare chunks) still replay as
    // data-only events.
    #[tokio::test]
    async fn harden003_v1_recordings_still_replay() {
        let mut cassette = Cassette::new("v1_replay", 0.80);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
        let payload =
            json!({"_chronostrace_sse": {"version": 1, "chunks": ["{\"a\":1}", "[DONE]"]}});
        cassette.record_node(
            None,
            InteractionKind::LlmCompletion,
            "hi",
            &Value::Null,
            req.clone(),
            payload,
            5,
        );
        let state = Arc::new(Mutex::new(ProxyState {
            cassette,
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: None,
            upstream: None,
            session_locks: SessionLocks::default(),
        }));
        let (status, headers, text) = response_text(
            process_interaction(state, InteractionKind::LlmCompletion, None, req).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/event-stream"));
        assert!(text.contains("data: {\"a\":1}"));
        assert!(text.contains("data: [DONE]"));
    }

    // CT-HARDEN-003/008: SSE replay ignores chaos even at probability
    // 1.0 — a mutated marker must never corrupt the stream.
    #[tokio::test]
    async fn harden003_sse_replay_ignores_chaos() {
        let chaos = ChaosEngine::new(ChaosProfile {
            name: "chaos-429".into(),
            seed: 1,
            probability: 1.0,
            fault: FaultKind::Http429RateLimit {
                retry_after_secs: 2,
            },
        });
        let state = sample_proxy_state(Some(chaos));
        let req = json!({"model": "gpt-4o", "messages": [{"role": "system", "content": "You are a helpful financial refund agent. Verify order ORD-900 for $50."}], "tools": [{"name": "verify_order"}]});
        let payload = json!({"_chronostrace_sse": {"version": 2, "events": [{"event": "delta", "data": "hello"}]}});
        {
            let mut guard = state.lock().unwrap();
            guard.cassette.nodes.clear();
            guard.cassette.record_node(
                None,
                InteractionKind::LlmCompletion,
                "You are a helpful financial refund agent. Verify order ORD-900 for $50.",
                &json!([{"name": "verify_order"}]),
                req.clone(),
                payload,
                5,
            );
        }
        let (status, _, text) = response_text(
            process_interaction(state, InteractionKind::LlmCompletion, None, req).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(text.contains("event: delta"));
        assert!(text.contains("data: hello"));
        assert!(!text.contains("rate_limit"));
    }

    // CT-HARDEN-004: recorded error statuses must replay as the same
    // status, not as 200.
    #[tokio::test]
    async fn harden004_error_statuses_round_trip() {
        let base = fake_upstream().await;
        for code in [400u16, 401, 429, 500, 503] {
            let state = record_state(base.clone());
            let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
            let path = format!("/v1/err/{code}");
            let (status, _, body) = response_json(
                record_interaction(
                    state.clone(),
                    InteractionKind::LlmCompletion,
                    None,
                    &path,
                    vec![],
                    req.clone(),
                    None,
                )
                .await,
            )
            .await;
            assert_eq!(status.as_u16(), code, "record client status");
            assert_eq!(body["error"], format!("upstream error {code}"));
            {
                let guard = state.lock().unwrap();
                assert_eq!(guard.cassette.nodes.len(), 1);
                assert_eq!(guard.cassette.nodes[0].response_status, Some(code));
                if code == 429 {
                    assert_eq!(
                        guard.cassette.nodes[0]
                            .response_headers
                            .as_ref()
                            .unwrap()
                            .get("retry-after")
                            .map(String::as_str),
                        Some("5")
                    );
                }
            }
            {
                let mut guard = state.lock().unwrap();
                guard.upstream = None;
                guard.current_parent_id = None;
            }
            let (status, headers, _) = response_json(
                process_interaction(state.clone(), InteractionKind::LlmCompletion, None, req).await,
            )
            .await;
            assert_eq!(status.as_u16(), code, "replay status");
            if code == 429 {
                assert_eq!(
                    headers
                        .get(header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok()),
                    Some("5")
                );
            }
        }
    }

    // CT-HARDEN-004: a non-JSON error body replays as text with its
    // recorded content type.
    #[tokio::test]
    async fn harden004_text_error_round_trips() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
        let (status, _, text) = response_text(
            record_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                "/v1/err-text",
                vec![],
                req.clone(),
                None,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(text, "boom text");
        {
            let guard = state.lock().unwrap();
            assert_eq!(guard.cassette.nodes.len(), 1);
            assert_eq!(guard.cassette.nodes[0].response_status, Some(500));
            assert_eq!(
                guard.cassette.nodes[0].response_payload,
                Value::String("boom text".to_string())
            );
        }
        {
            let mut guard = state.lock().unwrap();
            guard.upstream = None;
            guard.current_parent_id = None;
        }
        let (status, headers, text) = response_text(
            process_interaction(state.clone(), InteractionKind::LlmCompletion, None, req).await,
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/plain"));
        assert_eq!(text, "boom text");
    }

    // CT-HARDEN-004: nodes recorded before status capture (no status
    // fields) keep replaying as 200.
    #[tokio::test]
    async fn harden004_old_nodes_replay_as_200() {
        let mut cassette = Cassette::new("old_node", 0.80);
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]});
        cassette.record_node(
            None,
            InteractionKind::LlmCompletion,
            "hi",
            &Value::Null,
            req.clone(),
            json!({"ok": true}),
            5,
        );
        let state = Arc::new(Mutex::new(ProxyState {
            cassette,
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: None,
            upstream: None,
            session_locks: SessionLocks::default(),
        }));
        let (status, _, body) = response_json(
            process_interaction(state, InteractionKind::LlmCompletion, None, req).await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ok"], true);
    }

    // CT-HARDEN-005: concurrent same-session records must chain
    // linearly in arrival order, never as siblings. The assertion is
    // structural (chain shape), not about which request won the race.
    #[tokio::test]
    async fn harden005_same_session_records_chain_linearly() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let started = Instant::now();
        let mut tasks = Vec::new();
        for i in 0..4 {
            let state = state.clone();
            let mut headers = HeaderMap::new();
            headers.insert("x-chronostrace-session", HeaderValue::from_static("s1"));
            let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": format!("req-{i}")}]});
            tasks.push(tokio::spawn(async move {
                dispatch(
                    state,
                    InteractionKind::LlmCompletion,
                    "/v1/slow",
                    headers,
                    req,
                )
                .await
            }));
        }
        for task in tasks {
            let resp = task.await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }
        eprintln!(
            "harden005 same-session 4x200ms records took {:?} (serialized expectation ~800ms)",
            started.elapsed()
        );
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 4);
        assert!(guard.cassette.nodes[0].parent_id.is_none());
        for i in 1..4 {
            assert_eq!(
                guard.cassette.nodes[i].parent_id,
                Some(guard.cassette.nodes[i - 1].node_id.clone()),
                "node {i} must chain from node {}",
                i - 1
            );
        }
        let mut contents: Vec<String> = guard
            .cassette
            .nodes
            .iter()
            .map(|n| {
                n.request_payload["messages"][0]["content"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        contents.sort();
        assert_eq!(contents, vec!["req-0", "req-1", "req-2", "req-3"]);
    }

    // CT-HARDEN-005: different sessions never block each other — four
    // slow records across four sessions finish in roughly one slow
    // round trip, and each session gets its own root node.
    #[tokio::test]
    async fn harden005_different_sessions_run_in_parallel() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let started = Instant::now();
        let mut tasks = Vec::new();
        for i in 0..4 {
            let state = state.clone();
            let mut headers = HeaderMap::new();
            headers.insert(
                "x-chronostrace-session",
                HeaderValue::from_str(&format!("sess-{i}")).unwrap(),
            );
            let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": format!("req-{i}")}]});
            tasks.push(tokio::spawn(async move {
                dispatch(
                    state,
                    InteractionKind::LlmCompletion,
                    "/v1/slow",
                    headers,
                    req,
                )
                .await
            }));
        }
        for task in tasks {
            let resp = task.await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }
        eprintln!(
            "harden005 four-session 4x200ms records took {:?} (parallel expectation ~200ms)",
            started.elapsed()
        );
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 4);
        assert!(guard.cassette.nodes.iter().all(|n| n.parent_id.is_none()));
        assert_eq!(guard.sessions.len(), 4);
    }

    // CT-HARDEN-005: sessionless (default pointer) concurrent records
    // chain linearly too.
    #[tokio::test]
    async fn harden005_sessionless_records_chain_linearly() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let mut tasks = Vec::new();
        for i in 0..4 {
            let state = state.clone();
            let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": format!("req-{i}")}]});
            tasks.push(tokio::spawn(async move {
                dispatch(
                    state,
                    InteractionKind::LlmCompletion,
                    "/v1/slow",
                    HeaderMap::new(),
                    req,
                )
                .await
            }));
        }
        for task in tasks {
            assert_eq!(task.await.unwrap().status(), StatusCode::OK);
        }
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 4);
        assert!(guard.cassette.nodes[0].parent_id.is_none());
        for i in 1..4 {
            assert_eq!(
                guard.cassette.nodes[i].parent_id,
                Some(guard.cassette.nodes[i - 1].node_id.clone())
            );
        }
    }

    // CT-HARDEN-005: retry after an injected 429 matches the same node
    // (parent preserved), then succeeds once chaos is off, and the
    // next step matches the following node.
    #[tokio::test]
    async fn harden005_retry_after_injected_error_matches_same_node() {
        let chaos = ChaosEngine::new(ChaosProfile {
            name: "chaos-429".into(),
            seed: 1,
            probability: 1.0,
            fault: FaultKind::Http429RateLimit {
                retry_after_secs: 2,
            },
        });
        let mut cassette = Cassette::new("retry_chain", 0.80);
        let req1 =
            json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "step one"}]});
        let req2 =
            json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "step two"}]});
        let prompt1 = extract_prompt_text(&req1);
        let prompt2 = extract_prompt_text(&req2);
        let node1 = cassette.record_node(
            None,
            InteractionKind::LlmCompletion,
            &prompt1,
            &extract_structural_tools(&req1),
            req1.clone(),
            json!({"step": 1}),
            5,
        );
        cassette.record_node(
            Some(node1.clone()),
            InteractionKind::LlmCompletion,
            &prompt2,
            &extract_structural_tools(&req2),
            req2.clone(),
            json!({"step": 2}),
            5,
        );
        let state = Arc::new(Mutex::new(ProxyState {
            cassette,
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: Some(chaos),
            upstream: None,
            session_locks: SessionLocks::default(),
        }));
        // Attempt 1 and retry: 429 both times, parent stays None.
        for _ in 0..2 {
            let (status, _, _) = response_json(
                process_interaction(
                    state.clone(),
                    InteractionKind::LlmCompletion,
                    None,
                    req1.clone(),
                )
                .await,
            )
            .await;
            assert_eq!(status.as_u16(), 429);
            assert!(state.lock().unwrap().current_parent_id.is_none());
        }
        // Chaos off: the same request succeeds and advances to node1,
        // then step two matches node2.
        state.lock().unwrap().chaos = None;
        let (status, _, body) = response_json(
            process_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                req1.clone(),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["step"], 1);
        assert_eq!(state.lock().unwrap().current_parent_id, Some(node1.clone()));
        let (status, _, body) = response_json(
            process_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                None,
                req2.clone(),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["step"], 2);
    }

    // CT-HARDEN-005: the SSE pump holds its session guard until its
    // node is recorded, so a second same-session stream cannot read a
    // stale parent and record a sibling.
    #[tokio::test]
    async fn harden005_sse_pump_guard_keeps_session_chain_linear() {
        let (base, gate) = gated_sse_upstream().await;
        let state = record_state(base);
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-chronostrace-session",
            HeaderValue::from_static("sse-session"),
        );
        let req = json!({"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}], "stream": true});
        // First stream: dispatch returns immediately (pump spawned),
        // then its first event arrives while gated.
        let resp1 = dispatch(
            state.clone(),
            InteractionKind::LlmCompletion,
            "/v1/gated-stream",
            headers.clone(),
            req.clone(),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::OK);
        let (_, body1) = resp1.into_parts();
        let mut stream1 = body1.into_data_stream();
        let mut first = String::new();
        while !first.contains("first") {
            let chunk = stream1.next().await.expect("stream must yield");
            first.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        // Second stream in the same session: its dispatch blocks on the
        // session lock until the first pump finishes, so it cannot read
        // a stale parent.
        let state2 = state.clone();
        let headers2 = headers.clone();
        let req2 = req.clone();
        let task2 = tokio::spawn(async move {
            dispatch(
                state2,
                InteractionKind::LlmCompletion,
                "/v1/gated-stream",
                headers2,
                req2,
            )
            .await
        });
        // Release the first stream; it records node 1 and frees the lock.
        gate.notify_one();
        let mut rest1 = String::new();
        while let Some(chunk) = stream1.next().await {
            rest1.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        assert!(rest1.contains("[DONE]"));
        // Now the second stream proceeds; release its gate too.
        let resp2 = task2.await.unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);
        let (_, body2) = resp2.into_parts();
        let mut stream2 = body2.into_data_stream();
        let mut first2 = String::new();
        while !first2.contains("first") {
            let chunk = stream2.next().await.expect("stream must yield");
            first2.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        gate.notify_one();
        while let Some(chunk) = stream2.next().await {
            let _ = chunk.unwrap();
        }
        let guard = state.lock().unwrap();
        assert_eq!(guard.cassette.nodes.len(), 2);
        assert!(guard.cassette.nodes[0].parent_id.is_none());
        assert_eq!(
            guard.cassette.nodes[1].parent_id,
            Some(guard.cassette.nodes[0].node_id.clone())
        );
    }

    #[test]
    fn mcp_feature_extractor_handles_tools_call_and_sampling() {
        let tool_req = json!({
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {"name": "verify_order", "arguments": {"order_id": "ORD-900"}}
        });
        let (prompt, structural) = extract_mcp_matching_features(&tool_req);
        assert!(prompt.contains("tools/call"));
        assert_eq!(structural["method"], "tools/call");
        assert_eq!(structural["params"]["name"], "verify_order");
    }

    // CT-HARDEN-007 unit: Anthropic content blocks yield their text
    // parts; non-text blocks are skipped.
    #[test]
    fn extract_prompt_text_reads_anthropic_content_blocks() {
        let req = json!({
            "model": "claude-sonnet-4-5",
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "hello blocks"},
                    {"type": "image", "source": {"type": "base64", "data": "xx"}}
                ]
            }]
        });
        assert_eq!(extract_prompt_text(&req), "hello blocks");
    }

    // CT-HARDEN-007 unit: Responses API `input`, string and array.
    #[test]
    fn extract_prompt_text_reads_responses_input() {
        let string_input = json!({"model": "gpt-5", "input": "summarize this"});
        assert_eq!(extract_prompt_text(&string_input), "summarize this");
        let array_input = json!({"model": "gpt-5", "input": [
            {"role": "user", "content": [{"type": "input_text", "text": "first part"}]},
            "trailing",
            {"role": "user", "content": [{"type": "output_text", "text": "ignored"}]}
        ]});
        assert_eq!(extract_prompt_text(&array_input), "first part\ntrailing");
    }

    // CT-HARDEN-007 guard: plain chat string content is unchanged.
    #[test]
    fn extract_prompt_text_keeps_chat_string_content() {
        let req = json!({"messages": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "hi"}
        ]});
        assert_eq!(extract_prompt_text(&req), "sys\nhi");
    }

    // CT-HARDEN-007: the new routes serve through build_router in both
    // record and replay mode; an unknown path 404s and GET on a known
    // path 405s. Before this fix both POSTs 404'd (no route existed).
    #[tokio::test]
    async fn harden007_responses_and_mcp_http_routes_record_and_replay() {
        let base = fake_upstream().await;
        let state = record_state(base);
        let app = build_router(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("http://{addr}");

        let responses_req = json!({"model": "gpt-5", "input": "hello responses"});
        let resp_body: Value = client
            .post(format!("{url}/v1/responses"))
            .json(&responses_req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(resp_body["echo"]["input"], "hello responses");
        let mcp_req = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                             "params": {"name": "verify_order"}});
        let mcp_body: Value = client
            .post(format!("{url}/mcp"))
            .json(&mcp_req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(mcp_body["echo"]["params"]["name"], "verify_order");

        let recorded = state.lock().unwrap().cassette.clone();
        assert_eq!(recorded.nodes.len(), 2);
        assert_eq!(recorded.nodes[0].kind, InteractionKind::LlmCompletion);
        assert_eq!(recorded.nodes[1].kind, InteractionKind::McpToolCall);
        assert_eq!(
            recorded.nodes[0].request_payload["input"],
            "hello responses"
        );

        // Replay the same bodies through the same router from the
        // recorded cassette (no upstream): both return the recorded
        // echo in chain order.
        let replay_state = Arc::new(Mutex::new(ProxyState {
            cassette: recorded,
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: None,
            upstream: None,
            session_locks: SessionLocks::default(),
        }));
        let replay_app = build_router(replay_state);
        let replay_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let replay_addr = replay_listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(replay_listener, replay_app).await.unwrap();
        });
        let replay_url = format!("http://{replay_addr}");
        let replayed: Value = client
            .post(format!("{replay_url}/v1/responses"))
            .json(&responses_req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(replayed["echo"]["input"], "hello responses");
        let replayed_mcp: Value = client
            .post(format!("{replay_url}/mcp"))
            .json(&mcp_req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(replayed_mcp["echo"]["params"]["name"], "verify_order");

        let unknown = client
            .post(format!("{replay_url}/v1/unknown"))
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
        let wrong_method = client
            .get(format!("{replay_url}/v1/responses"))
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_method.status(), StatusCode::METHOD_NOT_ALLOWED);
    }

    #[tokio::test]
    async fn proto001_http_mcp_distinguishes_methods_and_rehydrates_jsonrpc_id() {
        let mut cassette = Cassette::new("http_mcp_methods", 0.80);
        let req_tools =
            strip_jsonrpc_id(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}));
        let (p, s) = extract_mcp_matching_features(&req_tools);
        cassette.record_node(
            None,
            InteractionKind::McpToolCall,
            &p,
            &s,
            req_tools,
            json!({"result": {"tools": ["verify_order"]}}),
            5,
        );
        let state = Arc::new(Mutex::new(ProxyState {
            cassette,
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: None,
            upstream: None,
            session_locks: SessionLocks::default(),
        }));

        // Different method with omitted params must NOT collide with tools/list.
        let (status, _, _) = response_json(
            process_interaction(
                state.clone(),
                InteractionKind::McpToolCall,
                None,
                json!({"jsonrpc": "2.0", "id": 99, "method": "resources/list"}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);

        // Matching method with a different JSON-RPC ID must match and rehydrate id=42.
        let (status, _, body) = response_json(
            process_interaction(
                state,
                InteractionKind::McpToolCall,
                None,
                json!({"jsonrpc": "2.0", "id": 42, "method": "tools/list"}),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["id"], 42);
        assert_eq!(body["result"]["tools"][0], "verify_order");
    }

    #[tokio::test]
    async fn proto002_mcp_202_accepted_and_sec001_text_error_scrubbing() {
        let app = Router::new()
            .route(
                "/mcp",
                post(|headers: HeaderMap, Json(_body): Json<Value>| async move {
                    assert!(headers.contains_key("accept"));
                    (
                        StatusCode::ACCEPTED,
                        [("mcp-session-id", "sess-mcp-42")],
                        Body::empty(),
                    )
                }),
            )
            .route(
                "/v1/secret-err",
                post(|Json(_body): Json<Value>| async move {
                    (
                        StatusCode::UNAUTHORIZED,
                        [
                            (header::CONTENT_TYPE, "text/plain"),
                            (
                                HeaderName::from_static("x-request-id"),
                                "req-sk-proj-abcdefghijklmnopqrstuvwx",
                            ),
                        ],
                        Body::from("Invalid API key sk-proj-abcdefghijklmnopqrstuvwx"),
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let base = format!("http://{addr}");
        let state = record_state(base);

        // 202 Accepted empty body on /mcp
        let mut h = HeaderMap::new();
        h.insert(
            "accept",
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        let resp = dispatch(
            state.clone(),
            InteractionKind::McpToolCall,
            "/mcp",
            h,
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        assert_eq!(
            resp.headers()
                .get("mcp-session-id")
                .and_then(|v| v.to_str().ok()),
            Some("sess-mcp-42")
        );

        // Non-JSON error body & header scrubbing (SEC-001, SEC-006)
        let resp = record_interaction(
            state.clone(),
            InteractionKind::LlmCompletion,
            Some("err-sess".to_string()),
            "/v1/secret-err",
            vec![],
            json!({"model": "gpt-4o", "messages": [{"content": "hi"}]}),
            None,
        )
        .await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let guard = state.lock().unwrap();
        let err_node = guard.cassette.nodes.last().unwrap();
        let stored_body = err_node.response_payload.as_str().unwrap();
        assert!(!stored_body.contains("sk-proj-"));
        let stored_req_id = err_node
            .response_headers
            .as_ref()
            .unwrap()
            .get("x-request-id")
            .unwrap();
        assert!(!stored_req_id.contains("sk-proj-"));
    }

    #[test]
    fn proto004_extract_prompt_text_includes_anthropic_system_and_responses_instructions() {
        let ant = json!({
            "model": "claude-sonnet-4-5",
            "system": "Never approve refunds above $50.",
            "messages": [{"role": "user", "content": "Hello"}]
        });
        let text = extract_prompt_text(&ant);
        assert!(text.contains("Never approve refunds above $50."));
        assert!(text.contains("Hello"));

        let resp_api = json!({
            "model": "gpt-5",
            "instructions": "Be concise and safe.",
            "input": "Check status"
        });
        let rtext = extract_prompt_text(&resp_api);
        assert!(rtext.contains("Be concise and safe."));
        assert!(rtext.contains("Check status"));
    }

    #[test]
    fn sec010_upstream_target_rejects_ssrf_metadata_credentials_and_queries() {
        for bad in [
            "ftp://example.com",
            "https://user:pass@api.openai.com",
            "https://api.openai.com?foo=bar",
            "https://api.openai.com#frag",
            "http://169.254.169.254",
            "http://169.254.170.2",
            "http://100.100.100.200",
            "http://[::ffff:169.254.169.254]",
            "http://[fd00:ec2::254]",
            "http://[fe80::1]",
            "http://metadata.google.internal",
        ] {
            assert!(
                UpstreamTarget::new(bad).is_err(),
                "UpstreamTarget::new must reject {bad}"
            );
        }
        assert!(UpstreamTarget::new("http://127.0.0.1:8000").is_ok());
        assert!(UpstreamTarget::new("https://api.openai.com").is_ok());
    }

    #[tokio::test]
    async fn sec009_and_sec013_loopback_host_guard_and_safe_replay_headers() {
        let mut cassette = Cassette::new("hdr_filter", 0.80);
        let req = json!({"model": "gpt-4o", "messages": [{"content": "hello"}]});
        let mut forged_headers = BTreeMap::new();
        forged_headers.insert("set-cookie".to_string(), "sid=evil".to_string());
        forged_headers.insert("location".to_string(), "https://evil.example".to_string());
        forged_headers.insert("retry-after".to_string(), "7".to_string());
        cassette.record_node_full(
            None,
            InteractionKind::LlmCompletion,
            "hello",
            &Value::Null,
            req.clone(),
            json!({"ok": true}),
            5,
            Some(429),
            Some(forged_headers),
        );
        let state = Arc::new(Mutex::new(ProxyState {
            cassette,
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: None,
            upstream: None,
            session_locks: SessionLocks::default(),
        }));
        let app = build_router(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();

        // DNS rebinding Host header must be rejected with 403 Forbidden.
        let reb = client
            .post(format!("http://{addr}/v1/chat/completions"))
            .header(header::HOST, "rebind.evil.example:8787")
            .json(&req)
            .send()
            .await
            .unwrap();
        assert_eq!(reb.status(), StatusCode::FORBIDDEN);

        // Valid loopback Host replays safe headers only (drops set-cookie and location).
        let ok = client
            .post(format!("http://{addr}/v1/chat/completions"))
            .json(&req)
            .send()
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            ok.headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("7")
        );
        assert!(ok.headers().get(header::SET_COOKIE).is_none());
        assert!(ok.headers().get(header::LOCATION).is_none());
    }

    #[tokio::test]
    async fn conc001_and_conc002_session_locks_prune_and_latency_cancel_preserves_parent() {
        let locks = SessionLocks::default();
        for i in 0..500 {
            let guard = locks.lock_for(&Some(format!("ephemeral-{i}")));
            drop(guard);
        }
        assert_eq!(
            locks.live_lock_count(),
            0,
            "dropped session locks must be pruned automatically"
        );

        // CONC-002: aborting a request during a LatencySpike sleep must NOT advance parent_id.
        let state = sample_proxy_state(Some(ChaosEngine::new(ChaosProfile {
            name: "slow_cancel".into(),
            seed: 1,
            probability: 1.0,
            fault: FaultKind::LatencySpike { delay_ms: 500 },
        })));
        let req = json!({
            "model": "gpt-4o",
            "messages": [{"role": "system", "content": "You are a helpful financial refund agent. Verify order ORD-900 for $50."}],
            "tools": [{"name": "verify_order"}]
        });
        let timed_out = tokio::time::timeout(
            Duration::from_millis(50),
            process_interaction(
                state.clone(),
                InteractionKind::LlmCompletion,
                Some("cancel-sess".to_string()),
                req.clone(),
            ),
        )
        .await;
        assert!(
            timed_out.is_err(),
            "request must time out during latency spike"
        );
        assert!(
            !state.lock().unwrap().sessions.contains_key("cancel-sess"),
            "aborted latency request must not advance session parent pointer"
        );

        // Retry with chaos disabled succeeds on the same node.
        state.lock().unwrap().chaos = None;
        let (status, _, _) = response_json(
            process_interaction(
                state,
                InteractionKind::LlmCompletion,
                Some("cancel-sess".to_string()),
                req,
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }
}
