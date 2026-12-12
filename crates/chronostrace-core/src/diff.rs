//! Graph-aware trajectory diffing between baseline and candidate cassettes.
//!
//! Aligns DAG nodes in topological order (never relying on raw array indices),
//! ranks duplicate-target siblings by exactness/similarity, recomputes request
//! and safety-critical hashes from payloads (preventing forged-hash bypasses),
//! and compares HTTP response status and safe headers in addition to bodies.

use crate::simhash::simhash_similarity;
use crate::{
    canonicalize_json, compute_safety_critical_hash, sha256_canonical_json, Cassette,
    InteractionKind, TraceNode,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

const MAX_DIFF_DEPTH: usize = 128;

/// High-level regression classification for one trajectory step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DiffKind {
    Identical,
    PromptDriftReconciled,
    ToolSchemaMutated,
    ToolArgumentMutated,
    ResponseDiverged,
    TopologyDiverged,
}

/// Fine-grained reason attached when `kind == DiffKind::TopologyDiverged`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TopologyReason {
    MissingInCandidate,
    AddedInCandidate,
    ReorderedOrParentChanged,
    PromptDriftBelowThreshold,
}

/// Field-level difference between a baseline and candidate payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldDelta {
    pub path: String,
    pub baseline_value: Value,
    pub candidate_value: Value,
}

/// Diff details for a single aligned or unmatched DAG step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StepDiff {
    pub step_index: usize,
    pub baseline_node_id: Option<String>,
    pub candidate_node_id: Option<String>,
    pub interaction_kind: InteractionKind,
    pub target_name: String,
    pub kind: DiffKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology_reason: Option<TopologyReason>,
    pub prompt_similarity: f64,
    pub baseline_latency_ms: u64,
    pub candidate_latency_ms: u64,
    pub argument_deltas: Vec<FieldDelta>,
    pub response_deltas: Vec<FieldDelta>,
}

/// Complete trajectory comparison summary between two cassettes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TrajectoryDiffReport {
    pub baseline_id: String,
    pub candidate_id: String,
    pub total_baseline_steps: usize,
    pub total_candidate_steps: usize,
    pub identical_count: usize,
    pub reconciled_drift_count: usize,
    pub mutated_args_count: usize,
    pub response_diverged_count: usize,
    pub topology_diverged_count: usize,
    pub baseline_total_latency_ms: u64,
    pub candidate_total_latency_ms: u64,
    pub steps: Vec<StepDiff>,
}

impl TrajectoryDiffReport {
    /// Returns `true` when no step experienced argument/schema mutation,
    /// response divergence, or topology/threshold break.
    pub fn is_compatible(&self) -> bool {
        self.mutated_args_count == 0
            && self.response_diverged_count == 0
            && self.topology_diverged_count == 0
    }
}

type ExactReqRespKey<'a> = (InteractionKind, &'a str, Option<&'a str>, &'a str, &'a str);
type ExactReqKey<'a> = (InteractionKind, &'a str, Option<&'a str>, &'a str);
type SiblingKey<'a> = (InteractionKind, &'a str, Option<&'a str>);

/// Precomputed per-node hashes/features so DAG alignment and diffing stay O(N)
/// for identical/near-identical trajectories instead of rehashing inside O(N²) loops.
struct NodeFingerprints {
    target_name: String,
    req_hash: String,
    resp_hash: String,
    safety_hash: String,
    simhash: Option<u64>,
}

impl NodeFingerprints {
    fn compute(node: &TraceNode) -> Self {
        Self {
            target_name: extract_target_name(&node.request_payload),
            req_hash: sha256_canonical_json(&node.request_payload),
            resp_hash: response_fingerprint(node),
            safety_hash: compute_safety_critical_hash(&node.request_payload),
            simhash: u64::from_str_radix(&node.prompt_simhash, 16).ok(),
        }
    }
}

/// Compares `baseline` and `candidate` cassettes using topological DAG alignment.
pub fn diff_cassettes(baseline: &Cassette, candidate: &Cassette) -> TrajectoryDiffReport {
    let raw_threshold = baseline
        .metadata
        .similarity_threshold
        .max(candidate.metadata.similarity_threshold);
    let threshold = if raw_threshold.is_finite() {
        raw_threshold.clamp(0.5, 1.0)
    } else {
        1.0
    };

    let mut matched_cand_indices = HashSet::new();
    let baseline_pos: HashMap<&str, usize> = baseline
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.node_id.as_str(), i))
        .collect();
    let mut base_to_cand: HashMap<usize, usize> = HashMap::new();
    let mut steps = Vec::new();

    let mut identical_count = 0;
    let mut reconciled_drift_count = 0;
    let mut mutated_args_count = 0;
    let mut response_diverged_count = 0;
    let mut topology_diverged_count = 0;

    let baseline_total_latency_ms: u64 = baseline
        .nodes
        .iter()
        .fold(0u64, |acc, n| acc.saturating_add(n.recorded_latency_ms));
    let candidate_total_latency_ms: u64 = candidate
        .nodes
        .iter()
        .fold(0u64, |acc, n| acc.saturating_add(n.recorded_latency_ms));

    // Precompute canonical hashes, targets, and SimHashes once per node (O(N))
    // so alignment avoids O(N^2) rehashing on flat/wide DAGs while still
    // recomputing hashes from payloads (SEC-008).
    let base_fps: Vec<NodeFingerprints> = baseline
        .nodes
        .iter()
        .map(NodeFingerprints::compute)
        .collect();
    let cand_fps: Vec<NodeFingerprints> = candidate
        .nodes
        .iter()
        .map(NodeFingerprints::compute)
        .collect();

    // O(1) lookup indices for candidate siblings sharing (kind, target, parent_id).
    let mut exact_req_resp_index: HashMap<ExactReqRespKey<'_>, VecDeque<usize>> = HashMap::new();
    let mut exact_req_index: HashMap<ExactReqKey<'_>, VecDeque<usize>> = HashMap::new();
    let mut sibling_group_index: HashMap<SiblingKey<'_>, Vec<usize>> = HashMap::new();
    let mut cand_kind_targets: HashSet<(InteractionKind, &str)> = HashSet::new();
    let mut base_kind_targets: HashSet<(InteractionKind, &str)> = HashSet::new();

    for (bi, b) in baseline.nodes.iter().enumerate() {
        base_kind_targets.insert((b.kind, base_fps[bi].target_name.as_str()));
    }
    for (ci, c) in candidate.nodes.iter().enumerate() {
        let fp = &cand_fps[ci];
        let parent = c.parent_id.as_deref();
        cand_kind_targets.insert((c.kind, fp.target_name.as_str()));
        exact_req_resp_index
            .entry((
                c.kind,
                fp.target_name.as_str(),
                parent,
                fp.req_hash.as_str(),
                fp.resp_hash.as_str(),
            ))
            .or_default()
            .push_back(ci);
        exact_req_index
            .entry((
                c.kind,
                fp.target_name.as_str(),
                parent,
                fp.req_hash.as_str(),
            ))
            .or_default()
            .push_back(ci);
        sibling_group_index
            .entry((c.kind, fp.target_name.as_str(), parent))
            .or_default()
            .push(ci);
    }

    let topo_order = topological_indices(&baseline.nodes, &baseline_pos);

    for b_idx in topo_order {
        let base = &baseline.nodes[b_idx];
        let base_fp = &base_fps[b_idx];

        let expected_cand_parent: Option<Option<&str>> = match base.parent_id.as_deref() {
            None => Some(None),
            Some(bp) => baseline_pos
                .get(bp)
                .and_then(|p_idx| base_to_cand.get(p_idx))
                .and_then(|&c_mapped| candidate.nodes.get(c_mapped))
                .map(|n| Some(n.node_id.as_str())),
        };

        let aligned_cand_idx = expected_cand_parent.and_then(|cand_parent| {
            select_best_candidate(
                base,
                base_fp,
                cand_parent,
                candidate,
                &cand_fps,
                &matched_cand_indices,
                &mut exact_req_resp_index,
                &mut exact_req_index,
                &sibling_group_index,
            )
        });

        if let Some(c_idx) = aligned_cand_idx {
            matched_cand_indices.insert(c_idx);
            base_to_cand.insert(b_idx, c_idx);
            let cand = &candidate.nodes[c_idx];
            let step = compare_node_pair(
                steps.len(),
                base,
                base_fp,
                cand,
                &cand_fps[c_idx],
                threshold,
            );
            match step.kind {
                DiffKind::Identical => identical_count += 1,
                DiffKind::PromptDriftReconciled => reconciled_drift_count += 1,
                DiffKind::ToolSchemaMutated | DiffKind::ToolArgumentMutated => {
                    mutated_args_count += 1
                }
                DiffKind::ResponseDiverged => response_diverged_count += 1,
                DiffKind::TopologyDiverged => topology_diverged_count += 1,
            }
            steps.push(step);
        } else {
            topology_diverged_count += 1;
            let exists_elsewhere =
                cand_kind_targets.contains(&(base.kind, base_fp.target_name.as_str()));
            let reason = if exists_elsewhere {
                TopologyReason::ReorderedOrParentChanged
            } else {
                TopologyReason::MissingInCandidate
            };
            steps.push(StepDiff {
                step_index: steps.len(),
                baseline_node_id: Some(base.node_id.clone()),
                candidate_node_id: None,
                interaction_kind: base.kind,
                target_name: base_fp.target_name.clone(),
                kind: DiffKind::TopologyDiverged,
                topology_reason: Some(reason),
                prompt_similarity: 0.0,
                baseline_latency_ms: base.recorded_latency_ms,
                candidate_latency_ms: 0,
                argument_deltas: vec![],
                response_deltas: vec![],
            });
        }
    }

    for (c_idx, cand) in candidate.nodes.iter().enumerate() {
        if !matched_cand_indices.contains(&c_idx) {
            topology_diverged_count += 1;
            let exists_in_base =
                base_kind_targets.contains(&(cand.kind, cand_fps[c_idx].target_name.as_str()));
            let reason = if exists_in_base {
                TopologyReason::ReorderedOrParentChanged
            } else {
                TopologyReason::AddedInCandidate
            };
            steps.push(StepDiff {
                step_index: steps.len(),
                baseline_node_id: None,
                candidate_node_id: Some(cand.node_id.clone()),
                interaction_kind: cand.kind,
                target_name: cand_fps[c_idx].target_name.clone(),
                kind: DiffKind::TopologyDiverged,
                topology_reason: Some(reason),
                prompt_similarity: 0.0,
                baseline_latency_ms: 0,
                candidate_latency_ms: cand.recorded_latency_ms,
                argument_deltas: vec![],
                response_deltas: vec![],
            });
        }
    }

    TrajectoryDiffReport {
        baseline_id: baseline.cassette_id.clone(),
        candidate_id: candidate.cassette_id.clone(),
        total_baseline_steps: baseline.nodes.len(),
        total_candidate_steps: candidate.nodes.len(),
        identical_count,
        reconciled_drift_count,
        mutated_args_count,
        response_diverged_count,
        topology_diverged_count,
        baseline_total_latency_ms,
        candidate_total_latency_ms,
        steps,
    }
}

/// Returns node indices in topological parent-before-child order, preserving
/// original array order among peers. Any unreachable/cyclic nodes are appended
/// in original index order so every node is visited exactly once.
fn topological_indices(nodes: &[TraceNode], pos_by_id: &HashMap<&str, usize>) -> Vec<usize> {
    let n = nodes.len();
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut in_degree = vec![0usize; n];

    for (idx, node) in nodes.iter().enumerate() {
        if let Some(pid) = node.parent_id.as_deref() {
            if let Some(&p_idx) = pos_by_id.get(pid) {
                if p_idx != idx {
                    children[p_idx].push(idx);
                    in_degree[idx] += 1;
                }
            }
        }
    }

    let mut queue = VecDeque::new();
    for (idx, &deg) in in_degree.iter().enumerate() {
        if deg == 0 {
            queue.push_back(idx);
        }
    }

    let mut order = Vec::with_capacity(n);
    let mut visited = vec![false; n];
    while let Some(u) = queue.pop_front() {
        if visited[u] {
            continue;
        }
        visited[u] = true;
        order.push(u);
        for &v in &children[u] {
            in_degree[v] = in_degree[v].saturating_sub(1);
            if in_degree[v] == 0 {
                queue.push_back(v);
            }
        }
    }

    for (idx, &seen) in visited.iter().enumerate() {
        if !seen {
            order.push(idx);
        }
    }
    order
}

/// Ranks eligible candidate siblings sharing `(kind, target_name, mapped_parent)`
/// using O(1) exact-hash indices first and precomputed fingerprints for fallback
/// ranking so swapped or parallel same-target branches pair cleanly in O(N).
#[allow(clippy::too_many_arguments)]
fn select_best_candidate<'a>(
    base: &TraceNode,
    base_fp: &'a NodeFingerprints,
    cand_parent: Option<&'a str>,
    candidate: &Cassette,
    cand_fps: &[NodeFingerprints],
    matched_cand_indices: &HashSet<usize>,
    exact_req_resp_index: &mut HashMap<ExactReqRespKey<'a>, VecDeque<usize>>,
    exact_req_index: &mut HashMap<ExactReqKey<'a>, VecDeque<usize>>,
    sibling_group_index: &HashMap<SiblingKey<'a>, Vec<usize>>,
) -> Option<usize> {
    // Tier 4 (O(1)): exact request AND exact response match.
    if let Some(queue) = exact_req_resp_index.get_mut(&(
        base.kind,
        base_fp.target_name.as_str(),
        cand_parent,
        base_fp.req_hash.as_str(),
        base_fp.resp_hash.as_str(),
    )) {
        while let Some(c_idx) = queue.pop_front() {
            if !matched_cand_indices.contains(&c_idx) {
                return Some(c_idx);
            }
        }
    }

    // Tier 3 (O(1)): exact request match (response diverged).
    if let Some(queue) = exact_req_index.get_mut(&(
        base.kind,
        base_fp.target_name.as_str(),
        cand_parent,
        base_fp.req_hash.as_str(),
    )) {
        while let Some(c_idx) = queue.pop_front() {
            if !matched_cand_indices.contains(&c_idx) {
                return Some(c_idx);
            }
        }
    }

    // Tiers 2 & 1: rank unmatched siblings using precomputed hashes/SimHashes.
    let group = sibling_group_index.get(&(base.kind, base_fp.target_name.as_str(), cand_parent))?;
    let mut best: Option<(usize, (u8, i64))> = None;
    for &c_idx in group {
        if matched_cand_indices.contains(&c_idx) {
            continue;
        }
        let cand = &candidate.nodes[c_idx];
        let cand_fp = &cand_fps[c_idx];
        let sim = match (base_fp.simhash, cand_fp.simhash) {
            (Some(bs), Some(cs)) => (simhash_similarity(bs, cs) * 1_000_000.0) as i64,
            _ => 0,
        };
        let tier = if cand
            .structural_tool_hash
            .eq_ignore_ascii_case(&base.structural_tool_hash)
            && cand_fp.safety_hash == base_fp.safety_hash
        {
            2u8
        } else {
            1u8
        };
        let rank = (tier, sim);
        match best {
            None => best = Some((c_idx, rank)),
            Some((_, best_rank)) if rank > best_rank => best = Some((c_idx, rank)),
            _ => {}
        }
    }
    best.map(|(idx, _)| idx)
}

fn response_fingerprint(node: &TraceNode) -> String {
    let effective_status = node.response_status.unwrap_or(200);
    let headers: BTreeMap<&str, &str> = node
        .response_headers
        .as_ref()
        .map(|h| h.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect())
        .unwrap_or_default();
    sha256_canonical_json(&json!({
        "status": effective_status,
        "headers": headers,
        "payload": &node.response_payload,
    }))
}

fn compare_node_pair(
    step_index: usize,
    base: &TraceNode,
    base_fp: &NodeFingerprints,
    cand: &TraceNode,
    cand_fp: &NodeFingerprints,
    threshold: f64,
) -> StepDiff {
    let prompt_similarity = match (base_fp.simhash, cand_fp.simhash) {
        (Some(base_sim), Some(cand_sim)) => simhash_similarity(base_sim, cand_sim),
        _ => 0.0,
    };

    let base_req_hash = &base_fp.req_hash;
    let cand_req_hash = &cand_fp.req_hash;
    let base_resp_hash = &base_fp.resp_hash;
    let cand_resp_hash = &cand_fp.resp_hash;
    let base_safety = &base_fp.safety_hash;
    let cand_safety = &cand_fp.safety_hash;

    let mut argument_deltas = Vec::new();
    if base_req_hash != cand_req_hash {
        diff_json_values(
            "request",
            &canonicalize_json(&base.request_payload),
            &canonicalize_json(&cand.request_payload),
            &mut argument_deltas,
        );
    }

    let mut response_deltas = Vec::new();
    if base_resp_hash != cand_resp_hash {
        let base_status = base.response_status.unwrap_or(200);
        let cand_status = cand.response_status.unwrap_or(200);
        if base_status != cand_status {
            response_deltas.push(FieldDelta {
                path: "response.status".to_string(),
                baseline_value: json!(base_status),
                candidate_value: json!(cand_status),
            });
        }
        let base_headers = base
            .response_headers
            .as_ref()
            .map(|h| serde_json::to_value(h).unwrap_or(Value::Null))
            .unwrap_or_else(|| json!({}));
        let cand_headers = cand
            .response_headers
            .as_ref()
            .map(|h| serde_json::to_value(h).unwrap_or(Value::Null))
            .unwrap_or_else(|| json!({}));
        diff_json_values(
            "response.headers",
            &base_headers,
            &cand_headers,
            &mut response_deltas,
        );
        diff_json_values(
            "response",
            &canonicalize_json(&base.response_payload),
            &canonicalize_json(&cand.response_payload),
            &mut response_deltas,
        );
    }

    let only_prompt_fields_changed = !argument_deltas.is_empty()
        && argument_deltas
            .iter()
            .all(|d| is_prompt_delta_path(&d.path));

    let (kind, topology_reason) =
        if base.kind != cand.kind || base_fp.target_name != cand_fp.target_name {
            (
                DiffKind::TopologyDiverged,
                Some(TopologyReason::ReorderedOrParentChanged),
            )
        } else if base_req_hash == cand_req_hash && base_resp_hash == cand_resp_hash {
            (DiffKind::Identical, None)
        } else if !base
            .structural_tool_hash
            .eq_ignore_ascii_case(&cand.structural_tool_hash)
        {
            if base.kind == InteractionKind::LlmCompletion {
                (DiffKind::ToolSchemaMutated, None)
            } else {
                (DiffKind::ToolArgumentMutated, None)
            }
        } else if base_safety != cand_safety {
            (DiffKind::ToolArgumentMutated, None)
        } else if base_resp_hash != cand_resp_hash {
            (DiffKind::ResponseDiverged, None)
        } else if base.kind == InteractionKind::LlmCompletion
            && only_prompt_fields_changed
            && prompt_similarity >= threshold
        {
            (DiffKind::PromptDriftReconciled, None)
        } else if base.kind == InteractionKind::LlmCompletion && !only_prompt_fields_changed {
            (DiffKind::ToolArgumentMutated, None)
        } else {
            (
                DiffKind::TopologyDiverged,
                Some(TopologyReason::PromptDriftBelowThreshold),
            )
        };

    let display_target = if base_fp.target_name == cand_fp.target_name {
        base_fp.target_name.clone()
    } else {
        format!("{} -> {}", base_fp.target_name, cand_fp.target_name)
    };

    StepDiff {
        step_index,
        baseline_node_id: Some(base.node_id.clone()),
        candidate_node_id: Some(cand.node_id.clone()),
        interaction_kind: cand.kind,
        target_name: display_target,
        kind,
        topology_reason,
        prompt_similarity,
        baseline_latency_ms: base.recorded_latency_ms,
        candidate_latency_ms: cand.recorded_latency_ms,
        argument_deltas,
        response_deltas,
    }
}

fn is_prompt_delta_path(path: &str) -> bool {
    path.starts_with("request.messages")
        || path.starts_with("request.input")
        || path.starts_with("request.system")
        || path.starts_with("request.instructions")
}

/// Extracts a human-readable target name (e.g. `llm:gpt-4o`, `mcp:tools/call(verify_order)`).
pub fn extract_target_name(payload: &Value) -> String {
    if let Some(method) = payload.get("method").and_then(|v| v.as_str()) {
        if method == "tools/call" {
            if let Some(tool_name) = payload
                .get("params")
                .and_then(|p| p.get("name"))
                .and_then(|n| n.as_str())
            {
                return format!("mcp:tools/call({tool_name})");
            }
        }
        return format!("mcp:{method}");
    }
    if let Some(model) = payload.get("model").and_then(|v| v.as_str()) {
        return format!("llm:{model}");
    }
    "unknown_target".to_string()
}

/// Computes recursive field-level deltas between two JSON values.
pub fn diff_json_values(prefix: &str, base: &Value, cand: &Value, out: &mut Vec<FieldDelta>) {
    diff_json_values_bounded(prefix, base, cand, 0, out);
}

fn diff_json_values_bounded(
    prefix: &str,
    base: &Value,
    cand: &Value,
    depth: usize,
    out: &mut Vec<FieldDelta>,
) {
    if base == cand {
        return;
    }
    if depth >= MAX_DIFF_DEPTH {
        out.push(FieldDelta {
            path: prefix.to_string(),
            baseline_value: base.clone(),
            candidate_value: cand.clone(),
        });
        return;
    }
    match (base, cand) {
        (Value::Object(b_map), Value::Object(c_map)) => {
            let is_jsonrpc_root = prefix == "request"
                && (b_map.contains_key("jsonrpc") || c_map.contains_key("jsonrpc"));
            let keys: BTreeSet<&String> = b_map.keys().chain(c_map.keys()).collect();
            for key in keys {
                if is_jsonrpc_root && key == "id" {
                    continue;
                }
                let next_path = format!("{prefix}.{key}");
                match (b_map.get(key), c_map.get(key)) {
                    (Some(bv), Some(cv)) => {
                        diff_json_values_bounded(&next_path, bv, cv, depth + 1, out)
                    }
                    (Some(bv), None) => out.push(FieldDelta {
                        path: next_path,
                        baseline_value: bv.clone(),
                        candidate_value: Value::Null,
                    }),
                    (None, Some(cv)) => out.push(FieldDelta {
                        path: next_path,
                        baseline_value: Value::Null,
                        candidate_value: cv.clone(),
                    }),
                    (None, None) => unreachable!(),
                }
            }
        }
        (Value::Array(b_arr), Value::Array(c_arr)) => {
            let max_i = b_arr.len().max(c_arr.len());
            for i in 0..max_i {
                let next_path = format!("{prefix}[{i}]");
                match (b_arr.get(i), c_arr.get(i)) {
                    (Some(bv), Some(cv)) => {
                        diff_json_values_bounded(&next_path, bv, cv, depth + 1, out)
                    }
                    (Some(bv), None) => out.push(FieldDelta {
                        path: next_path,
                        baseline_value: bv.clone(),
                        candidate_value: Value::Null,
                    }),
                    (None, Some(cv)) => out.push(FieldDelta {
                        path: next_path,
                        baseline_value: Value::Null,
                        candidate_value: cv.clone(),
                    }),
                    (None, None) => unreachable!(),
                }
            }
        }
        _ => out.push(FieldDelta {
            path: prefix.to_string(),
            baseline_value: base.clone(),
            candidate_value: cand.clone(),
        }),
    }
}

/// Removes the top-level JSON-RPC `"id"` field from an object payload so
/// volatile correlation IDs do not break deterministic request hashing.
pub fn strip_jsonrpc_id(payload: &Value) -> Value {
    if let Value::Object(map) = payload {
        let mut cloned = map.clone();
        cloned.remove("id");
        Value::Object(cloned)
    } else {
        payload.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn detects_reconciled_prompt_drift_and_tool_arg_mutations() {
        let mut baseline = Cassette::new("refund_baseline", 0.80);
        let mut candidate = Cassette::new("refund_candidate", 0.80);

        let p1_base = "You are a helpful financial refund agent. Verify order_id before refunding.";
        let p1_cand = "We are a helpful financial refund agent. Verify order_id before refunding.";
        let tool_schema = json!([{"name": "verify_order"}]);
        let llm_resp =
            json!({"tool_calls": [{"name": "verify_order", "arguments": {"order_id": "ORD-900"}}]});

        let b_n1 = baseline.record_node(
            None,
            InteractionKind::LlmCompletion,
            p1_base,
            &tool_schema,
            json!({"model": "gpt-4o", "messages": [{"content": p1_base}]}),
            llm_resp.clone(),
            420,
        );
        let c_n1 = candidate.record_node(
            None,
            InteractionKind::LlmCompletion,
            p1_cand,
            &tool_schema,
            json!({"model": "gpt-4o", "messages": [{"content": p1_cand}]}),
            llm_resp,
            390,
        );

        let mcp_req_base = strip_jsonrpc_id(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "issue_refund", "arguments": { "order_id": "ORD-900", "amount": 50.0 } }
        }));
        let mcp_req_cand = strip_jsonrpc_id(&json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "tools/call",
            "params": { "name": "issue_refund", "arguments": { "order_id": "ORD-900", "amount": 500.0 } }
        }));
        let mcp_resp = json!({"result": {"status": "ok"}});
        let mcp_params_base = mcp_req_base["params"].clone();
        let mcp_params_cand = mcp_req_cand["params"].clone();

        baseline.record_node(
            Some(b_n1),
            InteractionKind::McpToolCall,
            "tools/call",
            &mcp_params_base,
            mcp_req_base,
            mcp_resp.clone(),
            18,
        );
        candidate.record_node(
            Some(c_n1),
            InteractionKind::McpToolCall,
            "tools/call",
            &mcp_params_cand,
            mcp_req_cand,
            mcp_resp,
            21,
        );

        let report = diff_cassettes(&baseline, &candidate);
        assert_eq!(report.steps[0].kind, DiffKind::PromptDriftReconciled);
        assert_eq!(report.steps[1].kind, DiffKind::ToolArgumentMutated);
        assert!(!report.is_compatible());

        candidate.nodes[0]
            .structural_tool_hash
            .make_ascii_uppercase();
        let mixed = diff_cassettes(&baseline, &candidate);
        assert_eq!(mixed.steps[0].kind, DiffKind::PromptDriftReconciled);
        assert_eq!(mixed.steps[1].kind, DiffKind::ToolArgumentMutated);
    }

    fn mcp_call(name: &str, args: Value) -> (Value, Value) {
        let params = json!({ "name": name, "arguments": args });
        let req = json!({
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": params
        });
        (params, strip_jsonrpc_id(&req))
    }

    #[test]
    fn same_target_different_parents_is_topology_diverged_not_identical() {
        let mut baseline = Cassette::new("chain_baseline", 0.80);
        let mut candidate = Cassette::new("chain_candidate", 0.80);

        let llm_req = json!({"model": "gpt-4o", "messages": [{"content": "root"}]});
        let llm_resp = json!({"ok": true});
        let schema = json!([{"name": "verify_order"}]);
        let (v_params, v_req) = mcp_call("verify_order", json!({ "order_id": "ORD-900" }));
        let (c_params, c_req) =
            mcp_call("charge", json!({ "order_id": "ORD-900", "amount": 50.0 }));

        let b_r = baseline.record_node(
            None,
            InteractionKind::LlmCompletion,
            "root",
            &schema,
            llm_req.clone(),
            llm_resp.clone(),
            1,
        );
        let b_v1 = baseline.record_node(
            Some(b_r.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &v_params,
            v_req.clone(),
            json!({"result": "ok"}),
            1,
        );
        let b_ch = baseline.record_node(
            Some(b_v1.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &c_params,
            c_req.clone(),
            json!({"result": "ok"}),
            1,
        );
        baseline.record_node(
            Some(b_ch.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &v_params,
            v_req.clone(),
            json!({"result": "ok"}),
            1,
        );

        let c_r = candidate.record_node(
            None,
            InteractionKind::LlmCompletion,
            "root",
            &schema,
            llm_req.clone(),
            llm_resp.clone(),
            1,
        );
        let c_v1 = candidate.record_node(
            Some(c_r.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &v_params,
            v_req.clone(),
            json!({"result": "ok"}),
            1,
        );
        let c_ch = candidate.record_node(
            Some(c_v1.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &c_params,
            c_req.clone(),
            json!({"result": "ok"}),
            1,
        );
        candidate.record_node(
            Some(c_r.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &v_params,
            v_req.clone(),
            json!({"result": "ok"}),
            1,
        );
        let _ = c_ch;

        let report = diff_cassettes(&baseline, &candidate);
        assert_eq!(report.steps.len(), 5);
        assert_eq!(report.steps[0].kind, DiffKind::Identical);
        assert_eq!(report.steps[1].kind, DiffKind::Identical);
        assert_eq!(report.steps[2].kind, DiffKind::Identical);
        assert_eq!(report.steps[3].kind, DiffKind::TopologyDiverged);
        assert!(report.steps[3].candidate_node_id.is_none());
        assert_eq!(report.steps[4].kind, DiffKind::TopologyDiverged);
        assert!(report.steps[4].baseline_node_id.is_none());
        assert_eq!(report.topology_diverged_count, 2);
        assert!(!report.is_compatible());
    }

    #[test]
    fn reordered_steps_are_topology_diverged_not_mispaired() {
        let mut baseline = Cassette::new("order_baseline", 0.80);
        let mut candidate = Cassette::new("order_candidate", 0.80);

        let llm_req = json!({"model": "gpt-4o", "messages": [{"content": "root"}]});
        let schema = json!([{"name": "verify_order"}]);
        let (v_params, v_req) = mcp_call("verify_order", json!({ "order_id": "ORD-900" }));
        let (c_params, c_req) =
            mcp_call("charge", json!({ "order_id": "ORD-900", "amount": 50.0 }));

        let b_r = baseline.record_node(
            None,
            InteractionKind::LlmCompletion,
            "root",
            &schema,
            llm_req.clone(),
            json!({"ok": true}),
            1,
        );
        let b_a = baseline.record_node(
            Some(b_r.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &v_params,
            v_req.clone(),
            json!({"result": "ok"}),
            1,
        );
        baseline.record_node(
            Some(b_a.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &c_params,
            c_req.clone(),
            json!({"result": "ok"}),
            1,
        );

        let c_r = candidate.record_node(
            None,
            InteractionKind::LlmCompletion,
            "root",
            &schema,
            llm_req.clone(),
            json!({"ok": true}),
            1,
        );
        let c_b = candidate.record_node(
            Some(c_r.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &c_params,
            c_req.clone(),
            json!({"result": "ok"}),
            1,
        );
        candidate.record_node(
            Some(c_b.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &v_params,
            v_req.clone(),
            json!({"result": "ok"}),
            1,
        );

        let report = diff_cassettes(&baseline, &candidate);
        assert_eq!(report.steps[0].kind, DiffKind::Identical);
        assert_eq!(report.steps[1].kind, DiffKind::TopologyDiverged);
        assert!(report.steps[1].candidate_node_id.is_none());
        assert_eq!(report.steps[2].kind, DiffKind::TopologyDiverged);
        assert!(report.steps[2].candidate_node_id.is_none());
        assert_eq!(report.topology_diverged_count, 4);
        assert!(!report.is_compatible());
    }

    #[test]
    fn diff001_handles_non_topologically_ordered_valid_dags() {
        let mut cassette = Cassette::new("out_of_order_dag", 0.80);
        let schema = json!([{"name": "verify_order"}]);
        let r = cassette.record_node(
            None,
            InteractionKind::LlmCompletion,
            "root",
            &schema,
            json!({"model": "gpt-4o", "messages": [{"content": "root"}]}),
            json!({"ok": true}),
            5,
        );
        let (v_params, v_req) = mcp_call("verify_order", json!({"order_id": "ORD-1"}));
        cassette.record_node(
            Some(r),
            InteractionKind::McpToolCall,
            "tools/call",
            &v_params,
            v_req,
            json!({"ok": true}),
            5,
        );
        // Reverse array order so child precedes parent (still a valid DAG).
        cassette.nodes.reverse();
        assert!(cassette.validate_dag().is_ok());

        let report = diff_cassettes(&cassette, &cassette);
        assert!(report.is_compatible());
        assert_eq!(report.identical_count, 2);
        assert_eq!(report.topology_diverged_count, 0);
    }

    #[test]
    fn diff002_detects_response_status_and_header_divergence() {
        let mut base = Cassette::new("status_base", 0.80);
        let mut cand = Cassette::new("status_cand", 0.80);
        let req = json!({"model": "gpt-4o", "messages": [{"content": "hi"}]});
        base.record_node_full(
            None,
            InteractionKind::LlmCompletion,
            "hi",
            &Value::Null,
            req.clone(),
            json!({"msg": "ok"}),
            10,
            Some(200),
            None,
        );
        let mut h = BTreeMap::new();
        h.insert("retry-after".to_string(), "5".to_string());
        cand.record_node_full(
            None,
            InteractionKind::LlmCompletion,
            "hi",
            &Value::Null,
            req,
            json!({"msg": "ok"}),
            10,
            Some(429),
            Some(h),
        );

        let report = diff_cassettes(&base, &cand);
        assert!(!report.is_compatible());
        assert_eq!(report.response_diverged_count, 1);
        assert_eq!(report.steps[0].kind, DiffKind::ResponseDiverged);
        assert!(report.steps[0]
            .response_deltas
            .iter()
            .any(|d| d.path == "response.status"));
    }

    #[test]
    fn diff003_swapped_parallel_same_target_siblings_align_cleanly() {
        let mut base = Cassette::new("par_base", 0.80);
        let mut cand = Cassette::new("par_cand", 0.80);
        let schema = json!([{"name": "verify_order"}]);
        let llm_req = json!({"model": "gpt-4o", "messages": [{"content": "root"}]});
        let (p1, r1) = mcp_call("verify_order", json!({"order_id": "ORD-1"}));
        let (p2, r2) = mcp_call("verify_order", json!({"order_id": "ORD-2"}));

        let br = base.record_node(
            None,
            InteractionKind::LlmCompletion,
            "root",
            &schema,
            llm_req.clone(),
            json!({"ok": true}),
            1,
        );
        base.record_node(
            Some(br.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &p1,
            r1.clone(),
            json!({"order": 1}),
            1,
        );
        base.record_node(
            Some(br),
            InteractionKind::McpToolCall,
            "tools/call",
            &p2,
            r2.clone(),
            json!({"order": 2}),
            1,
        );

        let cr = cand.record_node(
            None,
            InteractionKind::LlmCompletion,
            "root",
            &schema,
            llm_req,
            json!({"ok": true}),
            1,
        );
        // Reverse sibling execution order in candidate
        cand.record_node(
            Some(cr.clone()),
            InteractionKind::McpToolCall,
            "tools/call",
            &p2,
            r2,
            json!({"order": 2}),
            1,
        );
        cand.record_node(
            Some(cr),
            InteractionKind::McpToolCall,
            "tools/call",
            &p1,
            r1,
            json!({"order": 1}),
            1,
        );

        let report = diff_cassettes(&base, &cand);
        assert!(report.is_compatible());
        assert_eq!(report.identical_count, 3);
    }

    #[test]
    fn sec008_forged_exact_hash_and_non_prompt_param_mutation_never_pass_diff() {
        let mut base = Cassette::new("sec008_base", 0.80);
        let req = json!({"model": "gpt-4o", "messages": [{"content": "Please verify my order."}], "temperature": 0.0});
        base.record_node(
            None,
            InteractionKind::LlmCompletion,
            "Please verify my order.",
            &Value::Null,
            req,
            json!({"ok": true}),
            5,
        );

        // Forged hash: mutate request_payload while keeping exact_request_hash identical.
        let mut forged = base.clone();
        forged.nodes[0].request_payload = json!({"model": "gpt-4o", "messages": [{"content": "Please verify my order."}], "amount": 9999});
        let report_forged = diff_cassettes(&base, &forged);
        assert!(!report_forged.is_compatible());
        assert_ne!(report_forged.steps[0].kind, DiffKind::Identical);

        // Non-prompt parameter mutation (temperature 0.0 -> 1.0) must not pass as PromptDriftReconciled.
        let mut param_mut = Cassette::new("sec008_param", 0.80);
        param_mut.record_node(
            None,
            InteractionKind::LlmCompletion,
            "Please verify my order.",
            &Value::Null,
            json!({"model": "gpt-4o", "messages": [{"content": "Please verify my order."}], "temperature": 1.0}),
            json!({"ok": true}),
            5,
        );
        let report_param = diff_cassettes(&base, &param_mut);
        assert!(!report_param.is_compatible());
        assert_eq!(report_param.steps[0].kind, DiffKind::ToolArgumentMutated);
    }
}
