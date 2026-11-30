# ADR-002: Additive `.ctrace` v1.0 Schema Evolution & Integrity Enforcement

- **Status:** Accepted and implemented
- **Affected components:** `crates/chronostrace-core`, `schemas/ctrace-v1.schema.json`, `scripts/validate_schema.py`

## Context

In `v0.1.0`, `TraceNode` serialized `response_status: None` and `response_headers: None` as explicit YAML/JSON `null` values, which violated `schemas/ctrace-v1.schema.json` (`type: "integer"` / `type: "object"`). Furthermore, `Cassette::load_from_file` did not verify `exact_request_hash` against `request_payload`, did not enforce file size limits, and trusted stored `safety_critical_hash` values (which could be stale or forged).

## Decision

Keep `.ctrace` at version `"1.0"` with strictly additive, backwards-compatible hardening:

1. **Omit absent optional fields on write:** Annotate `TraceNode::response_status` and `TraceNode::response_headers` with `#[serde(default, skip_serializing_if = "Option::is_none")]`.
2. **Accept legacy v0.1.0 `null` fields in schema:** Widen `schemas/ctrace-v1.schema.json` to allow `["integer", "null"]` and `["object", "null"]` so older v0.1.0 cassettes continue validating cleanly.
3. **Validate real serialized output in CI:** Replace hand-written Python dictionary checks with `scripts/validate_schema.py`, which validates real Rust-serialized `.ctrace` files under `tests/fixtures/` using Draft 2020-12 JSON Schema.
4. **Enforce integrity on load:** `Cassette::load_from_file` verifies `MAX_CASSETTE_FILE_BYTES` (64 MiB), regular-file metadata, `version == "1.0"`, finite threshold in `[0.5, 1.0]`, hex hash formats, HTTP status in `100..=599`, DAG acyclicity, and `exact_request_hash == sha256_canonical_json(&request_payload)`. `safety_critical_hash` is unconditionally refreshed in memory on load so older cassettes upgrade transparently.

## Consequences

- **Positive:** Zero breaking migration for honest v0.1.0 cassettes; eliminates forged-hash bypasses (`SEC-008`) and schema drift (`CORE-002`).
- **Trade-off:** Cassettes hand-edited in a text editor without updating `exact_request_hash` will now fail fast on load instead of silently disagreeing with their payload hash.
