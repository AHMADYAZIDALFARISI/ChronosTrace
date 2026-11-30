//! HTTP record mode helpers: header allowlists, linear UTF-8-safe incremental
//! SSE parser, SSE wire serializer, upstream forwarding, and SSE scrubbing.
//!
//! Two upstream response shapes are supported:
//!
//! * JSON (`application/json` and `+json` structured suffixes): stored as the
//!   node's JSON response payload.
//! * SSE (`text/event-stream`): events are stored structurally (see
//!   [`SseEvent`]) under the `_chronostrace_sse` marker (version 2), and
//!   replay re-serializes them with their fields. Legacy version-1 recordings
//!   (bare `chunks` arrays) continue replaying as data-only events.

use axum::http::HeaderMap;
use chronostrace_scrub::SecretScrubber;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// Marker key under which SSE recordings are stored in a node's response payload.
pub const SSE_MARKER_KEY: &str = "_chronostrace_sse";

/// Maximum pending line buffer size inside [`SseParser`] (16 MiB).
pub const MAX_SSE_BUFFER_BYTES: usize = 16 * 1024 * 1024;

/// Maximum number of SSE events buffered for a single recorded stream.
pub const MAX_SSE_EVENTS: usize = 100_000;

/// Headers that may be forwarded to an upstream provider, matched
/// case-insensitively against incoming header names. Everything else (cookies,
/// tracing headers, arbitrary custom secrets) is dropped. `Content-Type` is
/// set explicitly to `application/json` because request bodies are re-serialized JSON.
pub const FORWARDABLE_HEADERS: &[&str] = &[
    "authorization",
    "x-api-key",
    "anthropic-version",
    "anthropic-beta",
    "accept",
    "mcp-session-id",
    "mcp-protocol-version",
    "openai-organization",
    "openai-project",
    "openai-beta",
];

/// Response headers that are safe to store in a cassette and replay.
/// Everything else — `set-cookie`, `www-authenticate`, `authorization`,
/// rate-limit internals — is dropped during both record AND replay.
pub const SAFE_RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "retry-after",
    "x-request-id",
    "mcp-session-id",
];

/// Returns `true` if `name` is on the safe response header allowlist.
pub fn is_safe_response_header(name: &str) -> bool {
    SAFE_RESPONSE_HEADERS
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(name))
}

/// Returns `true` if `content_type` denotes a JSON media type (RFC 9110
/// case-insensitive, including `+json` structured suffixes such as
/// `application/problem+json`).
pub fn is_json_content_type(content_type: &str) -> bool {
    let media_type = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    media_type == "application/json" || media_type.ends_with("+json")
}

/// Returns `true` if `content_type` denotes an SSE stream (`text/event-stream`).
pub fn is_sse_content_type(content_type: &str) -> bool {
    let media_type = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    media_type == "text/event-stream"
}

/// Collects the safe subset of upstream response headers, keyed by lowercase name.
/// Values that are not valid UTF-8 are skipped.
pub fn collect_safe_response_headers(headers: &HeaderMap) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for name in SAFE_RESPONSE_HEADERS {
        if let Some(value) = headers.get(*name).and_then(|v| v.to_str().ok()) {
            out.insert((*name).to_string(), value.to_string());
        }
    }
    out
}

/// Collects safe upstream response headers and scrubs their values before persistence.
pub fn collect_scrubbed_safe_response_headers(
    headers: &HeaderMap,
    scrubber: &SecretScrubber,
) -> BTreeMap<String, String> {
    let raw = collect_safe_response_headers(headers);
    scrubber.scrub_headers(&raw)
}

/// Collects the forwardable subset of incoming headers, preserving all values
/// for multi-value headers (e.g. repeated `anthropic-beta`). Non-UTF-8 values
/// are skipped.
pub fn collect_forwardable_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for name in FORWARDABLE_HEADERS {
        for value in headers.get_all(*name).iter() {
            if let Ok(v) = value.to_str() {
                out.push(((*name).to_string(), v.to_string()));
            }
        }
    }
    out
}

/// One SSE event with its protocol fields. `data` holds the event's `data:`
/// lines joined with `\n`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SseEvent {
    pub data: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<u64>,
}

/// Linear, streaming, UTF-8-chunk-safe SSE parser compliant with WHATWG
/// EventSource line endings (`\r\n`, `\r`, `\n`) and leading UTF-8 BOM stripping.
///
/// Raw bytes are buffered until an ASCII line terminator (`\r` or `\n`) is
/// encountered, which prevents splitting multi-byte UTF-8 characters across TCP
/// chunk boundaries. A trailing lone `\r` at chunk end is held back until the
/// next chunk arrives (or [`Self::finish`] is called) so split `\r\n` pairs are
/// treated as a single line ending.
#[derive(Debug, Default)]
pub struct SseParser {
    raw_buf: Vec<u8>,
    bom_checked: bool,
    cur_data: Vec<String>,
    cur_event: Option<String>,
    cur_id: Option<String>,
    cur_retry: Option<u64>,
    overflowed: bool,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if the internal line buffer exceeded [`MAX_SSE_BUFFER_BYTES`].
    pub fn is_overflowed(&self) -> bool {
        self.overflowed
    }

    /// Feeds raw bytes from the upstream stream and returns any events completed
    /// by this chunk.
    pub fn feed(&mut self, bytes: &[u8]) -> Vec<SseEvent> {
        if self.overflowed || bytes.is_empty() {
            return Vec::new();
        }
        if self.raw_buf.len().saturating_add(bytes.len()) > MAX_SSE_BUFFER_BYTES {
            self.overflowed = true;
            self.raw_buf.clear();
            return Vec::new();
        }
        self.raw_buf.extend_from_slice(bytes);

        // Strip a single leading UTF-8 BOM (0xEF 0xBB 0xBF) per WHATWG SSE §9.2.6.
        if !self.bom_checked {
            if self.raw_buf.len() >= 3 {
                if self.raw_buf.starts_with(&[0xEF, 0xBB, 0xBF]) {
                    self.raw_buf.drain(..3);
                }
                self.bom_checked = true;
            } else if !self
                .raw_buf
                .starts_with(&[0xEF][..self.raw_buf.len().min(1)])
                || (self.raw_buf.len() == 2 && self.raw_buf != [0xEF, 0xBB])
            {
                self.bom_checked = true;
            } else {
                // Wait for more bytes to decide if this is a split leading BOM.
                return Vec::new();
            }
        }

        let mut events = Vec::new();
        let mut cursor = 0usize;
        let len = self.raw_buf.len();

        while cursor < len {
            let mut pos = cursor;
            while pos < len && self.raw_buf[pos] != b'\n' && self.raw_buf[pos] != b'\r' {
                pos += 1;
            }
            if pos == len {
                // Incomplete line: keep remaining bytes in raw_buf.
                break;
            }
            if self.raw_buf[pos] == b'\r' && pos + 1 == len {
                // Trailing lone CR at chunk boundary: hold back to check for split CRLF.
                break;
            }

            let line = String::from_utf8_lossy(&self.raw_buf[cursor..pos]).into_owned();
            if self.raw_buf[pos] == b'\r' && self.raw_buf[pos + 1] == b'\n' {
                cursor = pos + 2;
            } else {
                cursor = pos + 1;
            }

            if let Some(event) = self.process_line(&line) {
                events.push(event);
            }
        }

        if cursor > 0 {
            self.raw_buf.drain(..cursor);
        }
        events
    }

    /// Flushes any pending line or unterminated event at clean stream end.
    ///
    /// Deliberate fidelity choice over browser EventSource behavior: a cleanly
    /// terminated upstream whose final event omitted the trailing blank line is
    /// preserved so replay reproduces the complete response.
    pub fn finish(mut self) -> Option<SseEvent> {
        if self.overflowed {
            return None;
        }
        if !self.bom_checked && self.raw_buf.starts_with(&[0xEF, 0xBB, 0xBF]) {
            self.raw_buf.drain(..3);
        }
        self.bom_checked = true;

        // Handle any remaining line (including a held-back trailing CR).
        if !self.raw_buf.is_empty() {
            let tail = std::mem::take(&mut self.raw_buf);
            let mut cursor = 0usize;
            while cursor < tail.len() {
                let mut pos = cursor;
                while pos < tail.len() && tail[pos] != b'\n' && tail[pos] != b'\r' {
                    pos += 1;
                }
                let line = String::from_utf8_lossy(&tail[cursor..pos]).into_owned();
                if let Some(evt) = self.process_line(&line) {
                    return Some(evt);
                }
                if pos < tail.len() {
                    if tail[pos] == b'\r' && pos + 1 < tail.len() && tail[pos + 1] == b'\n' {
                        cursor = pos + 2;
                    } else {
                        cursor = pos + 1;
                    }
                } else {
                    break;
                }
            }
        }

        self.dispatch_current()
    }

    fn process_line(&mut self, line: &str) -> Option<SseEvent> {
        if line.is_empty() {
            return self.dispatch_current();
        }
        if line.starts_with(':') {
            return None;
        }
        let (field, value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            "data" => self.cur_data.push(value.to_string()),
            "event" => self.cur_event = Some(value.to_string()),
            "id" => {
                if !value.contains('\0') {
                    self.cur_id = Some(value.to_string());
                }
            }
            "retry" if !value.is_empty() && value.chars().all(|c| c.is_ascii_digit()) => {
                if let Ok(n) = value.parse::<u64>() {
                    self.cur_retry = Some(n);
                }
            }
            _ => {}
        }
        None
    }

    fn dispatch_current(&mut self) -> Option<SseEvent> {
        if self.cur_data.is_empty() {
            // Per WHATWG SSE spec: reset event type on empty dispatch while
            // preserving id/retry for subsequent events.
            self.cur_event = None;
            return None;
        }
        let event = SseEvent {
            data: self.cur_data.join("\n"),
            event: self.cur_event.take(),
            id: self.cur_id.take(),
            retry: self.cur_retry.take(),
        };
        self.cur_data.clear();
        Some(event)
    }
}

fn sanitize_sse_header_value(raw: &str) -> String {
    raw.chars()
        .filter(|&c| c != '\r' && c != '\n' && c != '\0')
        .collect()
}

/// Splits an SSE data payload across all WHATWG line terminators (`\r\n`, `\n`, `\r`).
pub fn split_sse_data_lines(data: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let bytes = data.as_bytes();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'\r' {
            lines.push(&data[start..i]);
            if i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                i += 2;
            } else {
                i += 1;
            }
            start = i;
        } else if bytes[i] == b'\n' {
            lines.push(&data[start..i]);
            i += 1;
            start = i;
        } else {
            i += 1;
        }
    }
    lines.push(&data[start..]);
    lines
}

/// Serializes stored events back to SSE wire text in canonical field order
/// (`event:`, `id:`, `retry:`, then one `data:` line per data line), stripping
/// `\r`/`\n`/`\0` from `event` and `id` to prevent frame smuggling.
pub fn serialize_sse_events(events: &[SseEvent]) -> String {
    let mut out = String::new();
    for event in events {
        if let Some(name) = &event.event {
            let safe_name = sanitize_sse_header_value(name);
            out.push_str(&format!("event: {safe_name}\n"));
        }
        if let Some(id) = &event.id {
            let safe_id = sanitize_sse_header_value(id);
            out.push_str(&format!("id: {safe_id}\n"));
        }
        if let Some(retry) = &event.retry {
            out.push_str(&format!("retry: {retry}\n"));
        }
        for line in split_sse_data_lines(&event.data) {
            out.push_str(&format!("data: {line}\n"));
        }
        out.push('\n');
    }
    out
}

/// Serializes legacy version-1 SSE chunks safely, splitting any embedded
/// `\r`/`\n` lines so each line carries a `data:` prefix.
pub fn serialize_sse_v1_chunks(chunks: &[String]) -> String {
    let mut out = String::new();
    for chunk in chunks {
        for line in split_sse_data_lines(chunk) {
            out.push_str(&format!("data: {line}\n"));
        }
        out.push('\n');
    }
    out
}

/// Builds the version-2 response payload for a recorded SSE stream.
pub fn sse_marker_payload_v2(events: Vec<SseEvent>) -> Value {
    json!({
        SSE_MARKER_KEY: {
            "version": 2,
            "events": events,
        }
    })
}

/// Extracts version-2 SSE events from a recorded response payload.
pub fn sse_events_from_payload(payload: &Value) -> Option<Vec<SseEvent>> {
    let marker = payload.get(SSE_MARKER_KEY)?;
    if marker.get("version")?.as_u64()? != 2 {
        return None;
    }
    let events = marker.get("events")?.as_array()?;
    let mut out = Vec::with_capacity(events.len());
    for event in events {
        out.push(serde_json::from_value::<SseEvent>(event.clone()).ok()?);
    }
    Some(out)
}

/// Builds the legacy version-1 response payload (bare data chunks).
/// Kept so old recordings remain readable; new recordings use version 2.
pub fn sse_marker_payload(chunks: Vec<String>) -> Value {
    json!({
        SSE_MARKER_KEY: {
            "version": 1,
            "chunks": chunks,
        }
    })
}

/// Extracts version-1 SSE chunks from a recorded response payload.
pub fn sse_chunks_from_payload(payload: &Value) -> Option<Vec<String>> {
    let marker = payload.get(SSE_MARKER_KEY)?;
    if marker.get("version")?.as_u64()? != 1 {
        return None;
    }
    let chunks = marker.get("chunks")?.as_array()?;
    let mut out = Vec::with_capacity(chunks.len());
    for chunk in chunks {
        out.push(chunk.as_str()?.to_string());
    }
    Some(out)
}

/// POSTs a JSON body to `{base_url}{path}` and returns the live upstream
/// response without consuming its body. Errors are sanitized with
/// `without_url()` so upstream URL details are never reflected into 502 responses.
pub async fn send_upstream_request(
    client: &reqwest::Client,
    base_url: &str,
    path: &str,
    body: &Value,
    headers: &[(String, String)],
) -> Result<reqwest::Response, String> {
    let url = format!("{base_url}{path}");
    let mut req = client
        .post(&url)
        .body(serde_json::to_vec(body).map_err(|e| e.to_string())?);
    for (name, value) in headers {
        req = req.header(name.as_str(), value.as_str());
    }
    let resp = req
        .header("Content-Type", "application/json")
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;
    Ok(resp)
}

/// Scrubs one SSE `data:` payload for storage:
/// - JSON payloads run through [`SecretScrubber::scrub_json`].
/// - Non-JSON payloads run through [`SecretScrubber::scrub_str`] (preserving
///   newlines and leaving sentinel strings such as `[DONE]` intact).
pub fn scrub_sse_data(scrubber: &SecretScrubber, data: &str) -> String {
    match serde_json::from_str::<Value>(data) {
        Ok(value) => {
            let scrubbed = scrubber.scrub_json(&value);
            serde_json::to_string(&scrubbed).unwrap_or_else(|_| scrubber.scrub_str(data))
        }
        Err(_) => scrubber.scrub_str(data),
    }
}

/// Scrubs a recorded SSE event (`data`, `event`, and `id`) before storage.
pub fn scrub_sse_event(scrubber: &SecretScrubber, event: &SseEvent) -> SseEvent {
    SseEvent {
        data: scrub_sse_data(scrubber, &event.data),
        event: event.event.as_deref().map(|e| scrubber.scrub_str(e)),
        id: event.id.as_deref().map(|i| scrubber.scrub_str(i)),
        retry: event.retry,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parser_handles_openai_style_stream() {
        let mut parser = SseParser::new();
        let events = parser
            .feed(b"data: {\"delta\":\"hi\"}\n\ndata: {\"delta\":\"there\"}\n\ndata: [DONE]\n\n");
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].data, "{\"delta\":\"hi\"}");
        assert_eq!(events[0].event, None);
        assert_eq!(events[2].data, "[DONE]");
        assert!(parser.finish().is_none());
    }

    #[test]
    fn parser_handles_anthropic_style_events_ids_and_retry() {
        let mut parser = SseParser::new();
        let events = parser.feed(
            b"event: message_start\ndata: {\"type\":\"message_start\"}\n\nid: evt_1\nretry: 3000\nevent: content_block_delta\ndata: {\"type\":\"delta\"}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
        );
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].event.as_deref(), Some("message_start"));
        assert_eq!(events[1].event.as_deref(), Some("content_block_delta"));
        assert_eq!(events[1].id.as_deref(), Some("evt_1"));
        assert_eq!(events[1].retry, Some(3000));
        assert_eq!(events[2].event.as_deref(), Some("message_stop"));
    }

    #[test]
    fn parser_handles_crlf_comments_unknown_fields_and_multiline_data() {
        let mut parser = SseParser::new();
        let events = parser.feed(
            b": keep-alive\r\n\r\ndata: line one\r\ndata: line two\r\n\r\nevent: ignored-event\r\n: comment\r\nweird-field: nope\r\ndata: after\r\n\r\n",
        );
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].data, "line one\nline two");
        assert_eq!(events[0].event, None);
        assert_eq!(events[1].event.as_deref(), Some("ignored-event"));
        assert_eq!(events[1].data, "after");
    }

    #[test]
    fn parser_handles_split_chunks_and_malformed_lines() {
        let mut parser = SseParser::new();
        let mut events = Vec::new();
        events.extend(parser.feed(b"data: {\"del"));
        events.extend(parser.feed(b"ta\":\"hi\"}\n"));
        events.extend(parser.feed(b"\r"));
        assert!(events.is_empty());
        events.extend(parser.feed(b"\ndata: second"));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "{\"delta\":\"hi\"}");
        events.extend(parser.feed(b"\n\n"));
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].data, "second");

        let mut parser = SseParser::new();
        let events = parser.feed(b"garbage line\nretry: not-a-number\nid: bad\0id\ndata: ok\n\n");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "ok");
        assert_eq!(events[0].retry, None);
        assert_eq!(events[0].id, None);
    }

    #[test]
    fn sse001_parser_preserves_split_multibyte_utf8_and_strips_leading_bom() {
        // Rocket emoji 🚀 is 4 UTF-8 bytes: F0 9F 9A 80, split across chunks.
        let mut parser = SseParser::new();
        let mut events = Vec::new();
        events.extend(parser.feed(b"\xEF\xBB\xBFdata: {\"t\":\"\xF0\x9F"));
        events.extend(parser.feed(b"\x9A\x80\"}\n\n"));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "{\"t\":\"🚀\"}");
    }

    #[test]
    fn sse002_parser_handles_standalone_cr_line_endings() {
        let mut parser = SseParser::new();
        let mut events = parser.feed(b"data: one\r\rdata: two\r\r");
        if let Some(tail) = parser.finish() {
            events.push(tail);
        }
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].data, "one");
        assert_eq!(events[1].data, "two");
    }

    #[test]
    fn parser_resets_event_name_on_dataless_blocks_but_keeps_id() {
        let mut parser = SseParser::new();
        let events = parser.feed(b"event: stray\n\nid: evt_keep\ndata: real\n\n");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event, None);
        assert_eq!(events[0].id.as_deref(), Some("evt_keep"));
        assert_eq!(events[0].data, "real");
    }

    #[test]
    fn parser_finish_flushes_unterminated_event_and_ignores_empty_tail() {
        let mut parser = SseParser::new();
        assert!(parser.feed(b"data: partial").is_empty());
        let flushed = parser
            .finish()
            .expect("unterminated event with data flushes");
        assert_eq!(flushed.data, "partial");

        let mut parser = SseParser::new();
        assert!(parser.feed(b"data: done\n\n").len() == 1);
        assert!(parser.finish().is_none());
        let mut parser = SseParser::new();
        assert!(parser.feed(b": only a comment\n\n").is_empty());
        assert!(parser.finish().is_none());
    }

    #[test]
    fn serialize_round_trips_events_with_fields_and_blocks_crlf_smuggling() {
        let events = vec![
            SseEvent {
                data: "line one\nline two".to_string(),
                event: Some("delta".to_string()),
                id: Some("evt_9".to_string()),
                retry: Some(1500),
            },
            SseEvent {
                data: "[DONE]".to_string(),
                event: None,
                id: None,
                retry: None,
            },
        ];
        let text = serialize_sse_events(&events);
        assert_eq!(
            text,
            "event: delta\nid: evt_9\nretry: 1500\ndata: line one\ndata: line two\n\ndata: [DONE]\n\n"
        );
        let mut parser = SseParser::new();
        let reparsed = parser.feed(text.as_bytes());
        assert_eq!(reparsed, events);

        // Smuggled newlines/CR in event/id/data must stay within a single event.
        let hostile = vec![SseEvent {
            data: "a\rb".to_string(),
            event: Some("x\ndata: spoofed".to_string()),
            id: Some("1\r\nretry: 0".to_string()),
            retry: None,
        }];
        let wire = serialize_sse_events(&hostile);
        let mut parser = SseParser::new();
        let reparsed = parser.feed(wire.as_bytes());
        assert_eq!(reparsed.len(), 1);
        assert_eq!(reparsed[0].data, "a\nb");
    }

    #[test]
    fn v2_marker_round_trips_and_v1_stays_distinct() {
        let events = vec![SseEvent {
            data: "hi".to_string(),
            event: Some("greet".to_string()),
            id: None,
            retry: None,
        }];
        let payload = sse_marker_payload_v2(events.clone());
        assert_eq!(sse_events_from_payload(&payload), Some(events));
        assert_eq!(sse_chunks_from_payload(&payload), None);

        let legacy = sse_marker_payload(vec!["a".to_string()]);
        assert_eq!(
            sse_chunks_from_payload(&legacy),
            Some(vec!["a".to_string()])
        );
        assert_eq!(sse_events_from_payload(&legacy), None);
        assert_eq!(sse_events_from_payload(&json!({"ok": true})), None);
    }

    #[test]
    fn sec002_scrub_sse_event_redacts_json_non_json_event_and_id_while_keeping_done() {
        let scrubber = SecretScrubber::new();
        let scrubbed = scrub_sse_data(
            &scrubber,
            "{\"token\": \"sk-proj-abcdefghijklmnopqrstuvwx\"}",
        );
        assert!(!scrubbed.contains("sk-proj-"));
        assert_eq!(scrub_sse_data(&scrubber, "[DONE]"), "[DONE]");

        let evt = SseEvent {
            data: "plain error sk-ant-api03-AAAAAAAAAAAAAAAAAAAAAAAA".to_string(),
            event: Some("ev aB3$kL9!mN2@pQ5^rT8&vW1*xY4(zC7)dF0_gH6".to_string()),
            id: Some("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c".to_string()),
            retry: None,
        };
        let cleaned = scrub_sse_event(&scrubber, &evt);
        assert!(!cleaned.data.contains("sk-ant-api03"));
        assert!(!cleaned.event.unwrap().contains("aB3$kL9!"));
        assert!(!cleaned.id.unwrap().contains("eyJhbGciOi"));
    }
}
