use chronostrace_core::{
    compute_safety_critical_hash, sha256_canonical_json, simhash::compute_simhash, Cassette,
};
use chronostrace_scrub::SecretScrubber;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

type ResultCode = Result<ExitCode, Box<dyn std::error::Error>>;

#[derive(clap::Args)]
pub struct Timeline {
    #[arg(long)]
    cassette: PathBuf,
    /// Render standalone HTML instead of JSON.
    #[arg(long)]
    html: bool,
}

#[derive(clap::Args)]
pub struct Fork {
    #[arg(long)]
    cassette: PathBuf,
    /// Zero-based index from timeline.
    #[arg(long)]
    step: usize,
    #[arg(long)]
    output: PathBuf,
    /// Select a root-to-step path, this step alone, or a subtree rooted at this step.
    #[arg(long, value_enum, default_value = "path")]
    scope: Scope,
    /// Replace the normalized request object with JSON from stdin.
    #[arg(long)]
    request_stdin: bool,
    #[arg(long)]
    latency_ms: Option<u64>,
}

#[derive(Clone, clap::ValueEnum)]
enum Scope {
    Path,
    Step,
    Subtree,
    All,
}

fn load(path: &Path) -> Result<Cassette, &'static str> {
    Cassette::load_from_file(path).map_err(|_| "CT301 invalid recording; run verify locally")
}

fn parents(c: &Cassette) -> Vec<Option<usize>> {
    let by_id: HashMap<_, _> = c
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.node_id.as_str(), i))
        .collect();
    c.nodes
        .iter()
        .map(|n| n.parent_id.as_deref().map(|id| by_id[id]))
        .collect()
}

pub fn fork(a: Fork) -> ResultCode {
    let mut c = load(&a.cassette)?;
    let links = parents(&c);
    let node = c
        .nodes
        .get_mut(a.step)
        .ok_or("CT302 step outside timeline")?;
    if let Some(ms) = a.latency_ms {
        node.recorded_latency_ms = ms;
    }
    if a.request_stdin {
        const LIMIT: u64 = 1024 * 1024;
        let mut bytes = Vec::new();
        std::io::stdin().take(LIMIT + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > LIMIT {
            return Err("CT303 request exceeds 1 MiB".into());
        }
        let raw: Value =
            serde_json::from_slice(&bytes).map_err(|_| "CT304 expected JSON request object")?;
        if !raw.is_object() {
            return Err("CT304 expected JSON request object".into());
        }
        let request = SecretScrubber::new().scrub_json(&raw);
        let (prompt, tools) = chronostrace_proxy::extract_features_for_kind(node.kind, &request);
        node.structural_tool_hash = sha256_canonical_json(&tools);
        node.prompt_simhash = format!("{:016x}", compute_simhash(&prompt));
        node.exact_request_hash = sha256_canonical_json(&request);
        node.safety_critical_hash = compute_safety_critical_hash(&request);
        node.request_payload = request;
        // User-supplied data has not passed a full cassette privacy review.
        c.metadata.scrubbed = false;
    }
    let mut keep = vec![false; links.len()];
    keep[a.step] = true;
    match a.scope {
        Scope::All => keep.fill(true),
        Scope::Step => node.parent_id = None,
        Scope::Path => {
            let mut current = a.step;
            while let Some(parent) = links[current] {
                keep[parent] = true;
                current = parent;
            }
        }
        Scope::Subtree => {
            node.parent_id = None;
            let mut children = vec![vec![]; links.len()];
            for (i, parent) in links.iter().enumerate() {
                if let Some(p) = parent {
                    children[*p].push(i)
                }
            }
            let mut stack = vec![a.step];
            while let Some(i) = stack.pop() {
                keep[i] = true;
                stack.extend(children[i].iter().copied());
            }
        }
    }
    let mut selected = keep.into_iter();
    c.nodes.retain(|_| selected.next().unwrap_or(false));
    c.save_new(a.output).map_err(|_|"CT305 cannot publish branch; choose an unused path on a writable filesystem with hard links")?;
    println!(
        "{}",
        json!({"steps":c.nodes.len(),"scrubbed":c.metadata.scrubbed})
    );
    Ok(ExitCode::SUCCESS)
}

pub fn timeline(a: Timeline) -> ResultCode {
    let c = load(&a.cassette)?;
    // Only enums and bounded numbers enter the document, never recorded strings.
    let rows:Vec<_>=c.nodes.iter().zip(parents(&c)).enumerate().map(|(i,(n,parent))|json!({
        "index":i,"parent":parent,"kind":n.kind,"ms":n.recorded_latency_ms.to_string(),
        "status":n.response_status,"rpc_error":n.response_payload.get("error").is_some_and(|e|!e.is_null())
    })).collect();
    let mut out = std::io::stdout().lock();
    if a.html {
        let (head, tail) = include_str!("timeline.html")
            .split_once("<!--ROWS-->")
            .expect("timeline data slot");
        write!(out, "{head}")?;
        serde_json::to_writer(&mut out, &rows)?;
        writeln!(out, "{tail}")?;
    } else {
        serde_json::to_writer(&mut out, &json!({"schema_version":1,"steps":rows}))?;
        writeln!(out)?;
    }
    Ok(ExitCode::SUCCESS)
}

pub fn doctor(path: Option<PathBuf>) -> ResultCode {
    let mut probe = Cassette::new("local", 0.85);
    probe.record_node(
        None,
        chronostrace_core::InteractionKind::LlmCompletion,
        "hello",
        &Value::Null,
        json!({"input":"hello"}),
        json!({"ok":true}),
        1,
    );
    let healthy = probe.validate_dag().is_ok()
        && chronostrace_core::diff::diff_cassettes(&probe, &probe).is_compatible();
    let valid = path.map(|p| load(&p).is_ok());
    let ok = healthy && valid != Some(false);
    println!(
        "{}",
        json!({"ok":ok,"version":env!("CARGO_PKG_VERSION"),"platform":std::env::consts::OS,"arch":std::env::consts::ARCH,"core_self_test":healthy,"cassette_valid":valid,"format":chronostrace_core::CASSETTE_FORMAT_VERSION})
    );
    Ok(ExitCode::from(if ok { 0 } else { 1 }))
}
