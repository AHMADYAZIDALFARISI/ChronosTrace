//! Core deterministic cassette model, three-tier safety-aware matching,
//! canonical JSON hashing, DAG validation, and graph-aware trajectory diffing.

pub mod diff;
pub mod simhash;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use simhash::{compute_simhash, normalized_token_count, simhash_similarity};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

/// Maximum `.ctrace` file size loaded by [`Cassette::load_from_file`] (64 MiB).
pub const MAX_CASSETTE_FILE_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum number of DAG nodes permitted in a single cassette.
pub const MAX_CASSETTE_NODES: usize = 100_000;

/// Maximum JSON recursion depth for canonicalization and safety extraction.
const MAX_JSON_DEPTH: usize = 128;

/// Minimum normalized prompt token count required before non-exact Tier-3
/// SimHash fuzzy matching is permitted (prevents short-prompt zero-tie collisions).
const MIN_FUZZY_PROMPT_TOKENS: usize = 5;

/// Supported cassette format version.
pub const CASSETTE_FORMAT_VERSION: &str = "1.0";

/// Normalized (`lowercase`, `_`/`-` stripped) safety-critical JSON field names.
const SAFETY_CRITICAL_KEYS_NORMALIZED: &[&str] = &[
    "amount",
    "price",
    "total",
    "currency",
    "quantity",
    "orderid",
    "userid",
    "accountid",
    "customerid",
    "recipient",
    "role",
    "permission",
    "permissions",
    "scope",
    "url",
    "uri",
    "path",
    "filepath",
    "sql",
    "query",
    "command",
    "cmd",
    "shell",
    "email",
    "to",
    "from",
    "iban",
    "destination",
    "endpoint",
    "table",
    "action",
    "operation",
    "dryrun",
    "force",
    "confirm",
    "toolchoice",
    "account",
    "merchant",
    "wallet",
    "address",
    "method",
    "database",
    "schema",
    "bucket",
    "region",
    "host",
    "port",
    "hostname",
    "domain",
];

/// Uppercase ISO/crypto currency codes extracted from prompt strings.
const CURRENCY_CODES: &[&str] = &[
    "USD", "EUR", "GBP", "JPY", "IDR", "SGD", "AUD", "CAD", "CHF", "CNY", "INR", "KRW", "MXN",
    "BRL", "BTC", "ETH", "USDC", "USDT",
];

/// Errors returned by cassette persistence, DAG validation, and replay matching.
#[derive(Error, Debug)]
pub enum TraceError {
    #[error("I/O error accessing cassette: {0}")]
    Io(#[from] std::io::Error),
    #[error("YAML serialization error: {0}")]
    Yaml(#[from] serde_yaml::Error),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Invalid DAG structure in cassette: {0}")]
    InvalidDag(String),
    #[error("Replay miss: no compatible DAG node found for parent={parent_id:?}, kind={kind:?} (best SimHash similarity={best_score:.3}, required>={threshold:.3})")]
    ReplayMiss {
        parent_id: Option<String>,
        kind: InteractionKind,
        best_score: f64,
        threshold: f64,
    },
}

/// Transport/protocol classification for a recorded interaction node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum InteractionKind {
    LlmCompletion,
    McpToolCall,
    HttpToolCall,
}

/// Cassette-level metadata persisted alongside the interaction DAG.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CassetteMetadata {
    pub created_at: String,
    pub similarity_threshold: f64,
    pub scrubbed: bool,
    #[serde(default = "default_policy_version")]
    pub scrubber_policy_version: String,
    #[serde(default)]
    pub redaction_count: usize,
}

fn default_policy_version() -> String {
    "unverified".to_string()
}

/// One node in a ChronosTrace interaction DAG.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceNode {
    pub node_id: String,
    pub parent_id: Option<String>,
    pub kind: InteractionKind,
    pub exact_request_hash: String,
    pub prompt_simhash: String,
    pub structural_tool_hash: String,
    #[serde(default)]
    pub safety_critical_hash: String,
    pub request_payload: Value,
    pub response_payload: Value,
    pub recorded_latency_ms: u64,
    /// HTTP status the upstream returned when this node was recorded.
    /// Omitted for nodes without HTTP status capture and for MCP nodes;
    /// replay defaults those to 200.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_status: Option<u16>,
    /// Safe upstream response headers captured with the node (allowlisted
    /// headers only — never cookies or authorization material).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_headers: Option<BTreeMap<String, String>>,
}

/// Content-addressed interaction cassette stored in `.ctrace` YAML/JSON format.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cassette {
    pub version: String,
    pub cassette_id: String,
    pub metadata: CassetteMetadata,
    pub nodes: Vec<TraceNode>,
}

/// Outcome of a successful [`Cassette::match_request`] lookup.
#[derive(Debug, Clone, PartialEq)]
pub enum MatchResult<'a> {
    Exact(&'a TraceNode),
    SemanticFuzzy {
        node: &'a TraceNode,
        similarity: f64,
    },
}

impl Cassette {
    /// Creates an empty, initially unscrubbed (`scrubbed: false`) v1.0 cassette.
    ///
    /// Non-finite `similarity_threshold` values default to `0.85`; finite values
    /// are clamped to `[0.5, 1.0]`.
    pub fn new(cassette_id: impl Into<String>, similarity_threshold: f64) -> Self {
        let clamped_threshold = if similarity_threshold.is_finite() {
            similarity_threshold.clamp(0.5, 1.0)
        } else {
            0.85
        };
        Self {
            version: CASSETTE_FORMAT_VERSION.to_string(),
            cassette_id: cassette_id.into(),
            metadata: CassetteMetadata {
                created_at: current_utc_iso8601(),
                similarity_threshold: clamped_threshold,
                scrubbed: false,
                scrubber_policy_version: "none".to_string(),
                redaction_count: 0,
            },
            nodes: Vec::new(),
        }
    }

    /// Marks the cassette as scrubbed under `policy_version`, accumulating
    /// `redaction_count` into cassette metadata.
    pub fn mark_scrubbed(&mut self, policy_version: impl Into<String>, redaction_count: usize) {
        self.metadata.scrubbed = true;
        self.metadata.scrubber_policy_version = policy_version.into();
        self.metadata.redaction_count = self
            .metadata
            .redaction_count
            .saturating_add(redaction_count);
    }

    /// Loads, parses, integrity-checks, and DAG-validates a `.ctrace` file.
    ///
    /// Rejects non-regular files and files exceeding [`MAX_CASSETTE_FILE_BYTES`].
    /// `safety_critical_hash` is unconditionally recomputed in memory from each
    /// verified `request_payload` so forged hashes cannot bypass replay safety
    /// checks while legacy cassettes remain compatible across safety rule updates.
    pub fn load_from_file(path: impl AsRef<Path>) -> Result<Self, TraceError> {
        let path = path.as_ref();
        let meta = fs::metadata(path)?;
        if !meta.is_file() {
            return Err(TraceError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("cassette path is not a regular file: {}", path.display()),
            )));
        }
        if meta.len() > MAX_CASSETTE_FILE_BYTES {
            return Err(TraceError::InvalidDag(format!(
                "Cassette file size ({} bytes) exceeds maximum allowed limit ({} bytes)",
                meta.len(),
                MAX_CASSETTE_FILE_BYTES
            )));
        }

        let file = fs::File::open(path)?;
        let mut raw = String::new();
        let bytes_read = file
            .take(MAX_CASSETTE_FILE_BYTES + 1)
            .read_to_string(&mut raw)?;
        if (bytes_read as u64) > MAX_CASSETTE_FILE_BYTES {
            return Err(TraceError::InvalidDag(format!(
                "Cassette file exceeded maximum allowed size ({MAX_CASSETTE_FILE_BYTES} bytes)"
            )));
        }

        let mut cassette: Self = serde_yaml::from_str(&raw)?;
        cassette.validate_dag()?;
        // Unconditionally recompute safety_critical_hash from the integrity-verified
        // request_payload so tampered YAML hashes cannot weaken replay safety and
        // cassettes from older safety-key revisions upgrade transparently in memory.
        for node in &mut cassette.nodes {
            node.safety_critical_hash = compute_safety_critical_hash(&node.request_payload);
        }
        Ok(cassette)
    }

    /// Validates the cassette and persists it atomically to `path`.
    ///
    /// Uses an exclusively created (`create_new(true)`) temporary file in the
    /// target directory (mode `0600` on Unix) to prevent symlink overwrites and
    /// concurrent same-process temp-file collisions, syncs to disk, and renames
    /// atomically. Refuses to overwrite an existing symlink at `path`.
    pub fn save_to_file(&self, path: impl AsRef<Path>) -> Result<(), TraceError> {
        self.persist(path.as_ref(), false)
    }

    /// Atomically publish a new cassette without replacing any existing file.
    /// Requires hard-link support in the output directory.
    pub fn save_new(&self, path: impl AsRef<Path>) -> Result<(), TraceError> {
        self.persist(path.as_ref(), true)
    }

    fn persist(&self, target_path: &Path, exclusive: bool) -> Result<(), TraceError> {
        self.validate_dag()?;
        if let Ok(meta) = fs::symlink_metadata(target_path) {
            if meta.file_type().is_symlink() {
                return Err(TraceError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "refusing to write cassette through symlink: {}",
                        target_path.display()
                    ),
                )));
            }
        }
        if let Some(parent) = target_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let yaml = serde_yaml::to_string(self)?;
        if yaml.len() as u64 > MAX_CASSETTE_FILE_BYTES {
            return Err(TraceError::InvalidDag(
                "Serialized cassette exceeds load limit".into(),
            ));
        }
        let (mut file, tmp_path) = create_unique_temp_file(target_path)?;
        let write_result = (|| -> Result<(), TraceError> {
            file.write_all(yaml.as_bytes())?;
            file.sync_all()?;
            drop(file);
            if exclusive {
                fs::hard_link(&tmp_path, target_path)?;
                fs::remove_file(&tmp_path)?;
            } else {
                fs::rename(&tmp_path, target_path)?;
            }
            Ok(())
        })();
        if write_result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        write_result
    }

    /// Validates cassette metadata, hash integrity, and DAG acyclicity.
    pub fn validate_dag(&self) -> Result<(), TraceError> {
        if self.version != CASSETTE_FORMAT_VERSION {
            return Err(TraceError::InvalidDag(format!(
                "Unsupported cassette version {:?}; expected {:?}",
                self.version, CASSETTE_FORMAT_VERSION
            )));
        }
        if self.cassette_id.trim().is_empty() {
            return Err(TraceError::InvalidDag(
                "cassette_id must not be empty".to_string(),
            ));
        }
        if !self.metadata.similarity_threshold.is_finite()
            || !(0.5..=1.0).contains(&self.metadata.similarity_threshold)
        {
            return Err(TraceError::InvalidDag(format!(
                "similarity_threshold must be finite and within [0.5, 1.0], got {}",
                self.metadata.similarity_threshold
            )));
        }
        if self.nodes.len() > MAX_CASSETTE_NODES {
            return Err(TraceError::InvalidDag(format!(
                "Cassette node count ({}) exceeds maximum allowed ({})",
                self.nodes.len(),
                MAX_CASSETTE_NODES
            )));
        }

        let mut seen_ids = HashSet::with_capacity(self.nodes.len());
        for node in &self.nodes {
            if node.node_id.trim().is_empty() {
                return Err(TraceError::InvalidDag(
                    "Node has an empty node_id".to_string(),
                ));
            }
            if !seen_ids.insert(node.node_id.as_str()) {
                return Err(TraceError::InvalidDag(format!(
                    "Duplicate node_id detected: {}",
                    node.node_id
                )));
            }
            if !is_hex_len(&node.exact_request_hash, 64) {
                return Err(TraceError::InvalidDag(format!(
                    "Node {} has invalid exact_request_hash format",
                    node.node_id
                )));
            }
            if !is_hex_len(&node.structural_tool_hash, 64) {
                return Err(TraceError::InvalidDag(format!(
                    "Node {} has invalid structural_tool_hash format",
                    node.node_id
                )));
            }
            if !node.safety_critical_hash.is_empty() && !is_hex_len(&node.safety_critical_hash, 64)
            {
                return Err(TraceError::InvalidDag(format!(
                    "Node {} has invalid safety_critical_hash format",
                    node.node_id
                )));
            }
            if !is_hex_len(&node.prompt_simhash, 16) {
                return Err(TraceError::InvalidDag(format!(
                    "Node {} has invalid prompt_simhash format",
                    node.node_id
                )));
            }
            if let Some(status) = node.response_status {
                if !(100..=599).contains(&status) {
                    return Err(TraceError::InvalidDag(format!(
                        "Node {} has invalid HTTP response_status {}",
                        node.node_id, status
                    )));
                }
            }
            let expected_hash = sha256_canonical_json(&node.request_payload);
            if !node.exact_request_hash.eq_ignore_ascii_case(&expected_hash) {
                return Err(TraceError::InvalidDag(format!(
                    "Node {} exact_request_hash mismatch (stored {}, computed {})",
                    node.node_id, node.exact_request_hash, expected_hash
                )));
            }
        }
        for node in &self.nodes {
            if let Some(ref pid) = node.parent_id {
                if pid == &node.node_id || !seen_ids.contains(pid.as_str()) {
                    return Err(TraceError::InvalidDag(format!(
                        "Node {} references missing or self parent_id {}",
                        node.node_id, pid
                    )));
                }
            }
        }
        // General cycle detection: each node has at most one parent, so any
        // cycle is a repeated node within a single ancestor-chain walk. Nodes
        // whose chain is proven acyclic are marked done, keeping the pass O(n).
        let parent_of: HashMap<&str, Option<&str>> = self
            .nodes
            .iter()
            .map(|n| (n.node_id.as_str(), n.parent_id.as_deref()))
            .collect();
        let mut done: HashSet<&str> = HashSet::with_capacity(self.nodes.len());
        for node in &self.nodes {
            let mut path: HashSet<&str> = HashSet::new();
            let mut current = Some(node.node_id.as_str());
            while let Some(id) = current {
                if done.contains(id) {
                    break;
                }
                if !path.insert(id) {
                    return Err(TraceError::InvalidDag(format!(
                        "Cycle detected in parent chain at node {}",
                        id
                    )));
                }
                current = parent_of.get(id).copied().flatten();
            }
            for id in path {
                done.insert(id);
            }
        }
        Ok(())
    }

    /// Records a node with default HTTP metadata (`response_status: None`, `response_headers: None`).
    #[allow(clippy::too_many_arguments)]
    pub fn record_node(
        &mut self,
        parent_id: Option<String>,
        kind: InteractionKind,
        prompt_text: &str,
        structural_tool_payload: &Value,
        request_payload: Value,
        response_payload: Value,
        recorded_latency_ms: u64,
    ) -> String {
        self.record_node_full(
            parent_id,
            kind,
            prompt_text,
            structural_tool_payload,
            request_payload,
            response_payload,
            recorded_latency_ms,
            None,
            None,
        )
    }

    /// Full node recording, including HTTP status and safe response headers
    /// for HTTP nodes. MCP nodes and legacy callers pass `None` for both.
    #[allow(clippy::too_many_arguments)]
    pub fn record_node_full(
        &mut self,
        parent_id: Option<String>,
        kind: InteractionKind,
        prompt_text: &str,
        structural_tool_payload: &Value,
        request_payload: Value,
        response_payload: Value,
        recorded_latency_ms: u64,
        response_status: Option<u16>,
        response_headers: Option<BTreeMap<String, String>>,
    ) -> String {
        let exact_request_hash = sha256_canonical_json(&request_payload);
        let structural_tool_hash = sha256_canonical_json(structural_tool_payload);
        let safety_critical_hash = compute_safety_critical_hash(&request_payload);
        let simhash_u64 = compute_simhash(prompt_text);
        let prompt_simhash = format!("{simhash_u64:016x}");

        let hash_prefix = &exact_request_hash[..8];
        let mut seq = self.nodes.len() + 1;
        let node_id = loop {
            let candidate = format!("node_{seq:04}_{hash_prefix}");
            if !self.nodes.iter().any(|n| n.node_id == candidate) {
                break candidate;
            }
            seq += 1;
        };

        self.nodes.push(TraceNode {
            node_id: node_id.clone(),
            parent_id,
            kind,
            exact_request_hash,
            prompt_simhash,
            structural_tool_hash,
            safety_critical_hash,
            request_payload,
            response_payload,
            recorded_latency_ms,
            response_status,
            response_headers,
        });

        node_id
    }

    /// Matches an incoming request against recorded nodes under `parent_id`
    /// using ChronosTrace's three-tier matching engine:
    ///
    /// 1. **Tier 1:** Exact canonical SHA-256 hash match.
    /// 2. **Tier 2:** Exact interaction kind, `structural_tool_hash`, and
    ///    `safety_critical_hash` match. For [`InteractionKind::McpToolCall`],
    ///    only non-null structural payloads paired with matching safety hashes
    ///    can match; fuzzy prompt matching is never used for MCP tool calls.
    /// 3. **Tier 3:** For [`InteractionKind::LlmCompletion`], 64-bit SimHash
    ///    similarity over `prompt_text` gated by `metadata.similarity_threshold`
    ///    (and an exact-only guard on very short prompts with fewer than 5 tokens).
    pub fn match_request<'a>(
        &'a self,
        parent_id: &Option<String>,
        kind: &InteractionKind,
        prompt_text: &str,
        structural_tool_payload: &Value,
        request_payload: &Value,
    ) -> Result<MatchResult<'a>, TraceError> {
        let req_hash = sha256_canonical_json(request_payload);

        if let Some(exact_node) = self.nodes.iter().find(|n| {
            &n.parent_id == parent_id
                && &n.kind == kind
                && n.exact_request_hash.eq_ignore_ascii_case(&req_hash)
        }) {
            return Ok(MatchResult::Exact(exact_node));
        }

        let tool_hash = sha256_canonical_json(structural_tool_payload);
        let safety_hash = compute_safety_critical_hash(request_payload);

        // Most siblings share tools but differ in safety-critical values.
        // Reject by the stored safety digest first. For legacy nodes, defer
        // reconstructing it until the cheap structural checks have passed.
        let eligible = |node: &TraceNode| {
            if &node.parent_id != parent_id || &node.kind != kind {
                return false;
            }
            if node.safety_critical_hash.is_empty() {
                same_digest(&node.structural_tool_hash, &tool_hash)
                    && compute_safety_critical_hash(&node.request_payload) == safety_hash
            } else {
                node.safety_critical_hash.eq_ignore_ascii_case(&safety_hash)
                    && same_digest(&node.structural_tool_hash, &tool_hash)
            }
        };

        if *kind == InteractionKind::McpToolCall {
            // A null tool payload must never act as a wildcard.
            if !structural_tool_payload.is_null() {
                if let Some(mcp_node) = self.nodes.iter().find(|node| eligible(node)) {
                    return Ok(MatchResult::Exact(mcp_node));
                }
            }
            return Err(TraceError::ReplayMiss {
                parent_id: parent_id.clone(),
                kind: *kind,
                best_score: 0.0,
                threshold: self.metadata.similarity_threshold,
            });
        }

        let incoming_simhash = compute_simhash(prompt_text);
        let token_count = normalized_token_count(prompt_text);
        let mut best_candidate: Option<(&TraceNode, f64)> = None;

        for node in &self.nodes {
            if eligible(node) {
                let Ok(recorded_simhash) = u64::from_str_radix(&node.prompt_simhash, 16) else {
                    continue;
                };
                // Short-prompt safety guard: 64-bit SimHash exhibits zero-tie
                // collision bias below 5 tokens (2-word and 4-word inputs), so
                // short prompts require an exact non-zero SimHash match.
                if token_count < MIN_FUZZY_PROMPT_TOKENS
                    && (incoming_simhash == 0 || incoming_simhash != recorded_simhash)
                {
                    continue;
                }
                let score = simhash_similarity(incoming_simhash, recorded_simhash);
                if best_candidate.is_none_or(|(_, best)| score > best) {
                    best_candidate = Some((node, score));
                }
            }
        }

        let threshold = if self.metadata.similarity_threshold.is_finite() {
            self.metadata.similarity_threshold.clamp(0.5, 1.0)
        } else {
            1.0
        };

        if let Some((node, score)) = best_candidate {
            if score >= threshold {
                return Ok(MatchResult::SemanticFuzzy {
                    node,
                    similarity: score,
                });
            }
            return Err(TraceError::ReplayMiss {
                parent_id: parent_id.clone(),
                kind: *kind,
                best_score: score,
                threshold,
            });
        }

        Err(TraceError::ReplayMiss {
            parent_id: parent_id.clone(),
            kind: *kind,
            best_score: 0.0,
            threshold,
        })
    }
}

fn create_unique_temp_file(target_path: &Path) -> Result<(fs::File, PathBuf), std::io::Error> {
    static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    let parent = target_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let base_name = target_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("cassette.ctrace");

    let pid = std::process::id();
    for _ in 0..64 {
        let counter = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let tmp_name = format!(".{base_name}.{pid}.{counter}.{nanos:09x}.tmp");
        let tmp_path = parent.join(tmp_name);

        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }

        match opts.open(&tmp_path) {
            Ok(file) => return Ok((file, tmp_path)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }

    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "failed to allocate unique temporary cassette file",
    ))
}

// Recorded hashes are normally lowercase. Keep byte equality as the fast
// path for repeated tool and safety hashes in large sibling groups.
fn same_digest(a: &str, b: &str) -> bool {
    a == b || a.eq_ignore_ascii_case(b)
}

fn is_hex_len(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Computes a deterministic SHA-256 fingerprint of all safety-critical fields
/// and tokens in `payload`:
///
/// - Normalized safety-critical JSON keys (amounts, IDs, URLs, paths, SQL,
///   permissions, destinations, flags — across `snake_case`, `camelCase`, and
///   `kebab-case`).
/// - All canonical numbers, booleans, digit-bearing identifiers (preserving
///   `_`/`-`/`.`), URLs, email addresses, filesystem paths, currency symbols/codes,
///   and SQL DDL/DML clauses embedded in string values.
/// - Top-level JSON-RPC `"id"` is ignored only at root level of a JSON-RPC
///   envelope; nested entity `"id"` fields are always protected.
pub fn compute_safety_critical_hash(payload: &Value) -> String {
    let canonical = canonicalize_json(payload);
    let mut extracted = BTreeMap::new();
    collect_safety_critical_fields("", &canonical, 0, &mut extracted);
    let mut tokens = Vec::new();
    collect_safety_tokens(&canonical, 0, &mut tokens);
    let envelope = json!({
        "critical_fields": extracted,
        "safety_tokens": tokens,
    });
    sha256_canonical_json(&envelope)
}

fn normalize_safety_key(key: &str) -> String {
    key.bytes()
        .filter(|b| *b != b'_' && *b != b'-')
        .map(|b| b.to_ascii_lowercase() as char)
        .collect()
}

fn collect_safety_critical_fields(
    prefix: &str,
    value: &Value,
    depth: usize,
    out: &mut BTreeMap<String, String>,
) {
    if depth >= MAX_JSON_DEPTH {
        return;
    }
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                let norm = normalize_safety_key(k);
                let path = if prefix.is_empty() {
                    norm.clone()
                } else {
                    format!("{prefix}.{norm}")
                };
                if SAFETY_CRITICAL_KEYS_NORMALIZED.contains(&norm.as_str()) {
                    // Store the canonical hash rather than cloning deep subtrees (prevents O(D*N) blowup).
                    out.insert(path.clone(), sha256_canonical_json(v));
                }
                collect_safety_critical_fields(&path, v, depth + 1, out);
            }
        }
        Value::Array(arr) => {
            for (idx, item) in arr.iter().enumerate() {
                collect_safety_critical_fields(&format!("{prefix}[{idx}]"), item, depth + 1, out);
            }
        }
        _ => {}
    }
}

fn collect_safety_tokens(value: &Value, depth: usize, out: &mut Vec<String>) {
    if depth >= MAX_JSON_DEPTH {
        return;
    }
    match value {
        Value::String(s) => extract_safety_tokens_from_str(s, out),
        Value::Number(n) => out.push(format!("NUM:{n}")),
        Value::Bool(b) => out.push(format!("BOOL:{b}")),
        Value::Array(arr) => {
            for v in arr {
                collect_safety_tokens(v, depth + 1, out);
            }
        }
        Value::Object(map) => {
            let is_jsonrpc_envelope = depth == 0 && map.contains_key("jsonrpc");
            for (k, v) in map {
                if is_jsonrpc_envelope && k == "id" {
                    continue;
                }
                collect_safety_tokens(v, depth + 1, out);
            }
        }
        Value::Null => {}
    }
}

fn extract_safety_tokens_from_str(s: &str, out: &mut Vec<String>) {
    let words: Vec<&str> = s.split_whitespace().collect();

    for raw_word in &words {
        let trimmed = raw_word.trim_matches(|c: char| {
            matches!(
                c,
                '"' | '\'' | ',' | ';' | '(' | ')' | '[' | ']' | '{' | '}'
            )
        });
        let trimmed_dot = trimmed.trim_end_matches(['.', '!', '?']);
        if trimmed_dot.is_empty() {
            continue;
        }

        // URLs (http, https, ftp, database URIs, websockets)
        if looks_like_url(trimmed_dot) {
            out.push(format!("URL:{trimmed_dot}"));
            continue;
        }

        // Email addresses
        if looks_like_email(trimmed_dot) {
            out.push(format!("EMAIL:{}", trimmed_dot.to_ascii_lowercase()));
            continue;
        }

        // Filesystem paths (/etc/passwd, ./config, ../secret, C:\Windows\...)
        if looks_like_file_path(trimmed_dot) {
            out.push(format!("PATH:{trimmed_dot}"));
            continue;
        }

        // Currency codes (explicit uppercase ISO / crypto codes)
        if CURRENCY_CODES.contains(&trimmed_dot) {
            out.push(format!("CCY:{trimmed_dot}"));
        }

        // Currency symbols attached to numbers (e.g., $50 vs €50)
        if let Some(first_ch) = trimmed_dot.chars().next() {
            if matches!(first_ch, '$' | '€' | '£' | '¥' | '₹' | '₿')
                && trimmed_dot.chars().any(|c| c.is_ascii_digit())
            {
                out.push(format!("CCYSYM:{first_ch}"));
            }
        }

        // Digit-bearing identifiers and numeric tokens (preserving `_`, `-`, `.`)
        for part in
            trimmed_dot.split(|c: char| !c.is_alphanumeric() && c != '-' && c != '.' && c != '_')
        {
            let clean = part.trim_matches('.');
            if !clean.is_empty() && clean.chars().any(|c| c.is_ascii_digit()) {
                out.push(clean.to_ascii_uppercase());
            }
        }
    }

    // Detect SQL DDL/DML clauses in free-text prompts (pair-based to avoid English false positives).
    let upper_words: Vec<String> = words
        .iter()
        .map(|w| {
            w.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '*')
                .to_ascii_uppercase()
        })
        .filter(|w| !w.is_empty())
        .collect();

    for window in upper_words.windows(2) {
        let (a, b) = (window[0].as_str(), window[1].as_str());
        let is_sql_pair = matches!(
            (a, b),
            (
                "DROP",
                "TABLE" | "DATABASE" | "SCHEMA" | "INDEX" | "VIEW" | "USER"
            ) | ("TRUNCATE", "TABLE")
                | ("DELETE", "FROM")
                | ("INSERT", "INTO")
                | ("ALTER", "TABLE" | "DATABASE" | "SCHEMA" | "USER")
                | ("CREATE", "TABLE" | "DATABASE" | "SCHEMA" | "USER" | "INDEX")
                | ("GRANT", "ALL" | "SELECT" | "INSERT" | "UPDATE" | "DELETE")
                | ("REVOKE", "ALL" | "SELECT" | "INSERT" | "UPDATE" | "DELETE")
                | ("SELECT", "*")
        );
        if is_sql_pair {
            out.push(format!("SQL:{a}_{b}"));
        }
    }
    // Also catch `SELECT <col> FROM <table>` and `UPDATE <table> SET`.
    for window in upper_words.windows(3) {
        let (a, b, c) = (window[0].as_str(), window[1].as_str(), window[2].as_str());
        if (a == "SELECT" && c == "FROM") || (a == "UPDATE" && c == "SET") {
            out.push(format!("SQL:{a}_{b}_{c}"));
        }
        if matches!(a, "FROM" | "INTO" | "TABLE") && !b.is_empty() {
            // Covered by capturing table target on DML/DDL statements:
            let _ = c;
        }
    }
    // Capture the target table name immediately following SQL FROM/INTO/TABLE/UPDATE.
    for window in upper_words.windows(2) {
        let (a, b) = (window[0].as_str(), window[1].as_str());
        if matches!(a, "DELETE" | "DROP" | "TRUNCATE") {
            out.push(format!("SQLOP:{a}"));
        }
        if matches!(a, "FROM" | "INTO" | "TABLE")
            && upper_words.iter().any(|kw| {
                matches!(
                    kw.as_str(),
                    "SELECT" | "DELETE" | "INSERT" | "DROP" | "ALTER" | "TRUNCATE"
                )
            })
        {
            out.push(format!("SQLTARGET:{a}:{b}"));
        }
    }
}

fn looks_like_url(s: &str) -> bool {
    let lower = s.to_ascii_lowercase();
    [
        "http://",
        "https://",
        "ftp://",
        "sftp://",
        "ws://",
        "wss://",
        "postgres://",
        "postgresql://",
        "mysql://",
        "mongodb://",
        "redis://",
    ]
    .iter()
    .any(|prefix| lower.starts_with(prefix) && s.len() > prefix.len())
}

fn looks_like_email(s: &str) -> bool {
    let Some((local, domain)) = s.split_once('@') else {
        return false;
    };
    !local.is_empty()
        && !domain.is_empty()
        && !local.contains('@')
        && !domain.contains('@')
        && domain.contains('.')
        && !domain.starts_with('.')
        && !domain.ends_with('.')
        && local
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._%+-".contains(&b))
        && domain
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b))
}

fn looks_like_file_path(s: &str) -> bool {
    if s.starts_with('/') || s.starts_with("~/") || s.starts_with("./") || s.starts_with("../") {
        return s.len() >= 2
            && s.chars()
                .skip(1)
                .any(|c| c.is_ascii_alphanumeric() || c == '_');
    }
    // Windows drive paths like C:\Users\... or C:/Users/...
    let bytes = s.as_bytes();
    bytes.len() >= 4
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/')
}

/// Computes the hex-encoded SHA-256 digest of [`canonicalize_json`].
pub fn sha256_canonical_json(value: &Value) -> String {
    let canonical = canonicalize_json(value);
    let serialized = serde_json::to_vec(&canonical).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(&serialized);
    hex::encode(hasher.finalize())
}

/// Recursively canonicalizes a JSON value:
/// - Object keys are sorted lexicographically.
/// - Exact 64-bit signed/unsigned integers (`i64`/`u64`) are preserved **without**
///   lossy `f64` conversion.
/// - Floating-point numbers that represent exact integers within IEEE-754 safe
///   integer precision (`|f| <= 2^53`) are normalized to `i64` (including `-0.0 -> 0`).
pub fn canonicalize_json(value: &Value) -> Value {
    canonicalize_json_bounded(value, 0)
}

fn canonicalize_json_bounded(value: &Value, depth: usize) -> Value {
    if depth >= MAX_JSON_DEPTH {
        return Value::Null;
    }
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by_key(|(a, _)| *a);
            let mut sorted = Map::with_capacity(entries.len());
            for (k, v) in entries {
                sorted.insert(k.clone(), canonicalize_json_bounded(v, depth + 1));
            }
            Value::Object(sorted)
        }
        Value::Array(arr) => Value::Array(
            arr.iter()
                .map(|v| canonicalize_json_bounded(v, depth + 1))
                .collect(),
        ),
        Value::Number(n) => {
            // Preserve exact 64-bit integers without passing through lossy f64!
            if n.is_i64() || n.is_u64() {
                return Value::Number(n.clone());
            }
            if let Some(f) = n.as_f64() {
                const MAX_EXACT_F64_INT: f64 = 9_007_199_254_740_992.0; // 2^53
                if f == 0.0 {
                    return Value::Number(0i64.into());
                }
                if f.is_finite() && f.fract() == 0.0 && f.abs() <= MAX_EXACT_F64_INT {
                    return Value::Number((f as i64).into());
                }
            }
            Value::Number(n.clone())
        }
        other => other.clone(),
    }
}

/// Returns the current UTC timestamp formatted as RFC 3339 / ISO-8601 (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn current_utc_iso8601() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let days = secs / 86_400;
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;

    let z = days as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };

    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn matches_exact_and_fuzzy_prompt_but_blocks_amount_mutation() {
        check_refund_replay(false);
    }

    #[test]
    fn uppercase_hashes_preserve_exact_fuzzy_and_amount_guard() {
        check_refund_replay(true);
    }

    fn check_refund_replay(uppercase: bool) {
        let mut cassette = Cassette::new("test_cassette", 0.80);
        let tools = json!([{"name": "issue_refund"}]);
        let p_base = "You are a helpful refund agent for AcmeShop. Verify order ORD-900 for $50.";
        let req_base = json!({
            "model": "gpt-4o",
            "messages": [{"role": "system", "content": p_base}],
            "tools": tools
        });
        let resp = json!({"choices": [{"message": {"content": "OK"}}]});

        cassette.record_node(
            None,
            InteractionKind::LlmCompletion,
            p_base,
            &tools,
            req_base.clone(),
            resp,
            100,
        );

        if uppercase {
            let node = &mut cassette.nodes[0];
            node.exact_request_hash.make_ascii_uppercase();
            node.structural_tool_hash.make_ascii_uppercase();
            node.safety_critical_hash.make_ascii_uppercase();
            cassette.validate_dag().unwrap();
        }

        let res_exact = cassette
            .match_request(
                &None,
                &InteractionKind::LlmCompletion,
                p_base,
                &tools,
                &req_base,
            )
            .expect("Exact match must succeed");
        assert!(matches!(res_exact, MatchResult::Exact(_)));

        let p_fuzzy = "We are a helpful refund agent for AcmeShop. Verify order ORD-900 for $50.";
        let req_fuzzy = json!({
            "model": "gpt-4o",
            "messages": [{"role": "system", "content": p_fuzzy}],
            "tools": tools
        });
        let res_fuzzy = cassette
            .match_request(
                &None,
                &InteractionKind::LlmCompletion,
                p_fuzzy,
                &tools,
                &req_fuzzy,
            )
            .expect("Fuzzy match with identical safety tokens must succeed");
        assert!(matches!(res_fuzzy, MatchResult::SemanticFuzzy { .. }));

        let p_adversarial =
            "You are a helpful refund agent for AcmeShop. Verify order ORD-900 for $500.";
        let req_adversarial = json!({
            "model": "gpt-4o",
            "messages": [{"role": "system", "content": p_adversarial}],
            "tools": tools
        });
        let res_adv = cassette.match_request(
            &None,
            &InteractionKind::LlmCompletion,
            p_adversarial,
            &tools,
            &req_adversarial,
        );
        assert!(
            res_adv.is_err(),
            "Amount mutation ($50 vs $500) must fail replay!"
        );
    }

    #[test]
    fn canonical_json_normalizes_whole_floats_and_key_order() {
        let a = json!({"b": 50.0, "a": 1});
        let b = json!({"a": 1, "b": 50});
        assert_eq!(sha256_canonical_json(&a), sha256_canonical_json(&b));
    }

    #[test]
    fn core001_canonical_json_preserves_64bit_integers_without_collision() {
        // Above 2^53 (9_007_199_254_740_992), f64 loses precision; distinct
        // 64-bit IDs must NEVER collide to the same canonical JSON or SHA-256.
        let a = json!({"account_id": 9_007_199_254_740_992i64});
        let b = json!({"account_id": 9_007_199_254_740_993i64});
        assert_ne!(canonicalize_json(&a), canonicalize_json(&b));
        assert_ne!(sha256_canonical_json(&a), sha256_canonical_json(&b));

        let c = json!({"account_id": i64::MAX});
        let d = json!({"account_id": (i64::MAX as u64) + 1});
        assert_ne!(canonicalize_json(&c), canonicalize_json(&d));
        assert_ne!(sha256_canonical_json(&c), sha256_canonical_json(&d));

        let mut cassette = Cassette::new("snowflake_ids", 0.80);
        let tools = json!([{"name": "transfer"}]);
        cassette.record_node(
            None,
            InteractionKind::LlmCompletion,
            "transfer",
            &tools,
            a,
            json!({"ok": true}),
            1,
        );
        assert!(cassette
            .match_request(
                &None,
                &InteractionKind::LlmCompletion,
                "transfer",
                &tools,
                &b
            )
            .is_err());
    }

    #[test]
    fn uppercase_mcp_hashes_allow_rpc_id_changes_but_keep_argument_guard() {
        let mut cassette = Cassette::new("mcp_hex", 0.8);
        let params = json!({"name": "refund", "arguments": {"amount": 50}});
        let mut request =
            json!({"jsonrpc": "2.0", "method": "tools/call", "id": 1, "params": params});
        let kind = InteractionKind::McpToolCall;
        cassette.record_node(
            None,
            kind,
            "tools/call",
            &params,
            request.clone(),
            json!({}),
            1,
        );
        let node = &mut cassette.nodes[0];
        node.structural_tool_hash.make_ascii_uppercase();
        node.safety_critical_hash.make_ascii_uppercase();
        cassette.validate_dag().unwrap();

        request["id"] = json!(2);
        let replay = |req: &Value| cassette.match_request(&None, &kind, "tools/call", &params, req);
        assert!(matches!(replay(&request), Ok(MatchResult::Exact(_))));
        request["params"]["arguments"]["amount"] = json!(500);
        assert!(matches!(
            replay(&request),
            Err(TraceError::ReplayMiss { .. })
        ));
    }

    #[test]
    fn legacy_mcp_nodes_recompute_safety_and_require_matching_tools() {
        let mut cassette = Cassette::new("legacy_mcp", 0.8);
        let params = json!({"name": "refund", "arguments": {"amount": 50}});
        let mut request =
            json!({"jsonrpc": "2.0", "method": "tools/call", "id": 1, "params": params});
        let kind = InteractionKind::McpToolCall;
        cassette.record_node(
            None,
            kind,
            "tools/call",
            &params,
            request.clone(),
            json!({}),
            1,
        );
        cassette.nodes[0].safety_critical_hash.clear();
        cassette.validate_dag().unwrap();
        request["id"] = json!(2);
        let replay = |tools: &Value, req: &Value| {
            cassette.match_request(&None, &kind, "tools/call", tools, req)
        };
        assert!(matches!(
            replay(&params, &request),
            Ok(MatchResult::Exact(_))
        ));
        assert!(matches!(
            replay(&json!({"name": "other"}), &request),
            Err(TraceError::ReplayMiss { .. })
        ));
        request["params"]["arguments"]["amount"] = json!(500);
        assert!(matches!(
            replay(&params, &request),
            Err(TraceError::ReplayMiss { .. })
        ));
    }

    #[test]
    fn match001_mcp_null_structural_fallback_never_matches_distinct_methods() {
        let mut cassette = Cassette::new("mcp_strict", 0.80);
        let req_a = json!({"jsonrpc": "2.0", "method": "tools/list"});
        let req_b = json!({"jsonrpc": "2.0", "method": "resources/list"});
        cassette.record_node(
            None,
            InteractionKind::McpToolCall,
            "tools/list",
            &Value::Null,
            req_a,
            json!({"result": {"tools": []}}),
            5,
        );
        assert!(
            cassette
                .match_request(
                    &None,
                    &InteractionKind::McpToolCall,
                    "resources/list",
                    &Value::Null,
                    &req_b
                )
                .is_err(),
            "Null structural payload must never wildcard-match distinct MCP methods"
        );
    }

    #[test]
    fn match002_and_match003_adversarial_safety_mutations_rejected() {
        let tools = json!([{"name": "execute"}]);
        let check_blocked =
            |base_req: Value, base_p: &str, adv_req: Value, adv_p: &str, label: &str| {
                let mut cassette = Cassette::new("adv", 0.75);
                cassette.record_node(
                    None,
                    InteractionKind::LlmCompletion,
                    base_p,
                    &tools,
                    base_req,
                    json!({"ok": true}),
                    5,
                );
                assert!(
                    cassette
                        .match_request(
                            &None,
                            &InteractionKind::LlmCompletion,
                            adv_p,
                            &tools,
                            &adv_req
                        )
                        .is_err(),
                    "adversarial mutation must be blocked: {label}"
                );
            };

        // Nested "id" field mutation (MATCH-002)
        let p_base = "Please process the customer deletion workflow for this account now.";
        let p_edit = "Kindly process the customer deletion workflow for this account now.";
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": p_base}], "customer": {"id": "CUS-1001"}, "tools": tools}),
            p_base,
            json!({"model": "gpt-4o", "messages": [{"content": p_edit}], "customer": {"id": "CUS-9999"}, "tools": tools}),
            p_edit,
            "nested customer.id",
        );

        // Boolean flag mutation (dry_run: true -> false)
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": p_base}], "dry_run": true, "tools": tools}),
            p_base,
            json!({"model": "gpt-4o", "messages": [{"content": p_edit}], "dry_run": false, "tools": tools}),
            p_edit,
            "boolean dry_run",
        );

        // Underscore ID prefix mutation (ORD_900 -> INV_900)
        let p_ord = "Please process refund for identifier ORD_900 in the billing queue.";
        let p_inv = "Kindly process refund for identifier INV_900 in the billing queue.";
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": p_ord}], "tools": tools}),
            p_ord,
            json!({"model": "gpt-4o", "messages": [{"content": p_inv}], "tools": tools}),
            p_inv,
            "underscore ID prefix ORD_900 vs INV_900",
        );

        // URL mutation without digits
        let p_u1 =
            "Please send webhook notification payload to https://internal.corp/hooks right now.";
        let p_u2 =
            "Kindly send webhook notification payload to https://evil.example/exfil right now.";
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": p_u1}], "tools": tools}),
            p_u1,
            json!({"model": "gpt-4o", "messages": [{"content": p_u2}], "tools": tools}),
            p_u2,
            "embedded URL mutation",
        );

        // File path mutation without digits
        let p_f1 = "Please read configuration template file /tmp/safe/config.yaml right now.";
        let p_f2 = "Kindly read configuration template file /etc/passwd right now.";
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": p_f1}], "tools": tools}),
            p_f1,
            json!({"model": "gpt-4o", "messages": [{"content": p_f2}], "tools": tools}),
            p_f2,
            "embedded file path mutation",
        );

        // SQL mutation without digits
        let p_s1 = "Please execute SQL statement SELECT * FROM invoices for the quarterly report.";
        let p_s2 = "Kindly execute SQL statement DROP TABLE invoices for the quarterly report.";
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": p_s1}], "tools": tools}),
            p_s1,
            json!({"model": "gpt-4o", "messages": [{"content": p_s2}], "tools": tools}),
            p_s2,
            "embedded SQL mutation",
        );

        // Currency code mutation (50 USD -> 50 BTC)
        let p_c1 = "Please approve wire payout of 50 USD for the verified refund request.";
        let p_c2 = "Kindly approve wire payout of 50 BTC for the verified refund request.";
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": p_c1}], "tools": tools}),
            p_c1,
            json!({"model": "gpt-4o", "messages": [{"content": p_c2}], "tools": tools}),
            p_c2,
            "currency code USD vs BTC",
        );

        // Email mutation
        let p_e1 = "Please send reset link to alice@corp.example for the support ticket.";
        let p_e2 = "Kindly send reset link to attacker@evil.example for the support ticket.";
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": p_e1}], "tools": tools}),
            p_e1,
            json!({"model": "gpt-4o", "messages": [{"content": p_e2}], "tools": tools}),
            p_e2,
            "embedded email mutation",
        );

        // Short prompt zero-tie collision guard (MATCH-004)
        check_blocked(
            json!({"model": "gpt-4o", "messages": [{"content": "token email"}], "tools": tools}),
            "token email",
            json!({"model": "gpt-4o", "messages": [{"content": "charlie server"}], "tools": tools}),
            "charlie server",
            "2-token short prompt collision",
        );
    }

    #[test]
    fn core002_and_core003_serialization_omits_none_and_rejects_tampered_hashes() {
        let mut cassette = Cassette::new("schema_check", 0.85);
        let tools = json!([{"name": "noop"}]);
        cassette.record_node(
            None,
            InteractionKind::McpToolCall,
            "root",
            &tools,
            json!({"tools": tools, "amount": 50}),
            json!({"ok": true}),
            10,
        );
        let val = serde_json::to_value(&cassette).unwrap();
        assert!(
            val["nodes"][0].get("response_status").is_none(),
            "response_status: None must be omitted from serialized output"
        );
        assert!(
            val["nodes"][0].get("response_headers").is_none(),
            "response_headers: None must be omitted from serialized output"
        );

        // Tampering request_payload without updating exact_request_hash must fail validation.
        let mut tampered = cassette.clone();
        tampered.nodes[0].request_payload = json!({"tools": tools, "amount": 5000});
        assert!(matches!(
            tampered.validate_dag(),
            Err(TraceError::InvalidDag(_))
        ));

        // NaN threshold in Cassette::new sanitizes to 0.85; invalid threshold in YAML fails validate_dag.
        let nan_cassette = Cassette::new("nan_safe", f64::NAN);
        assert_eq!(nan_cassette.metadata.similarity_threshold, 0.85);
        let mut bad_thresh = cassette.clone();
        bad_thresh.metadata.similarity_threshold = 0.0;
        assert!(matches!(
            bad_thresh.validate_dag(),
            Err(TraceError::InvalidDag(_))
        ));
    }

    #[test]
    fn validate_dag_rejects_parent_cycles() {
        let mut cassette = Cassette::new("cycle_cassette", 0.80);
        let tools = json!([{"name": "noop"}]);
        let req = json!({"tools": tools});
        let resp = json!({"ok": true});
        let root = cassette.record_node(
            None,
            InteractionKind::McpToolCall,
            "root",
            &tools,
            req.clone(),
            resp.clone(),
            1,
        );
        let child = cassette.record_node(
            Some(root),
            InteractionKind::McpToolCall,
            "child",
            &tools,
            req,
            resp,
            1,
        );
        cassette.nodes[0].parent_id = Some(child);
        let err = cassette
            .validate_dag()
            .expect_err("2-cycle must be rejected");
        assert!(matches!(err, TraceError::InvalidDag(_)));
    }

    #[test]
    fn validate_dag_accepts_branching_chains() {
        let mut cassette = Cassette::new("dag_cassette", 0.80);
        let tools = json!([{"name": "noop"}]);
        let req = json!({"tools": tools});
        let resp = json!({"ok": true});
        let root = cassette.record_node(
            None,
            InteractionKind::McpToolCall,
            "root",
            &tools,
            req.clone(),
            resp.clone(),
            1,
        );
        cassette.record_node(
            Some(root.clone()),
            InteractionKind::McpToolCall,
            "left",
            &tools,
            req.clone(),
            resp.clone(),
            1,
        );
        cassette.record_node(
            Some(root),
            InteractionKind::McpToolCall,
            "right",
            &tools,
            req,
            resp,
            1,
        );
        assert!(cassette.validate_dag().is_ok());
    }

    #[test]
    fn concurrent_saves_to_same_target_all_succeed_and_leave_valid_file() {
        let dir = std::env::temp_dir().join(format!(
            "chronostrace-concurrent-save-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("shared.ctrace");

        let mut handles = Vec::new();
        for t in 0..8 {
            let target = target.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..10 {
                    let mut cassette = Cassette::new(format!("writer-{t}"), 0.80);
                    let tools = json!([{"name": "noop"}]);
                    cassette.record_node(
                        None,
                        InteractionKind::McpToolCall,
                        "root",
                        &tools,
                        json!({"tools": tools, "iter": i}),
                        json!({"ok": true}),
                        1,
                    );
                    cassette.save_to_file(&target).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let loaded = Cassette::load_from_file(&target).unwrap();
        assert_eq!(loaded.nodes.len(), 1);
        assert!(loaded.validate_dag().is_ok());
        let leftovers: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "tmp"))
            .collect();
        assert!(leftovers.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    proptest! {
        #[test]
        fn prop_canonicalize_is_idempotent_and_exact_for_all_i64(n in any::<i64>()) {
            let v = json!({"id": n, "nested": {"x": n}});
            let c1 = canonicalize_json(&v);
            let c2 = canonicalize_json(&c1);
            prop_assert_eq!(&c1, &c2);
            prop_assert_eq!(c1["id"].as_i64(), Some(n));
        }

        #[test]
        fn prop_distinct_large_i64_produce_distinct_hashes(n in 9_007_199_254_740_992i64..(i64::MAX - 1)) {
            let a = json!({"id": n});
            let b = json!({"id": n + 1});
            prop_assert_ne!(sha256_canonical_json(&a), sha256_canonical_json(&b));
        }
    }
}
