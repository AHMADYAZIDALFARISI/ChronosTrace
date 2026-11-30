//! Best-effort credential redaction for ChronosTrace cassettes.
//!
//! [`SecretScrubber`] combines normalized sensitive-key detection, compiled
//! credential regexes, URL userinfo/query scrubbing, and a whitespace-preserving
//! Shannon entropy scan.
//!
//! **Important limitation:** heuristic redaction (keys + regex + entropy) is a
//! defense-in-depth control and cannot guarantee 100% detection of short,
//! low-entropy, or obfuscated secrets. Always record with disposable test
//! credentials and review cassettes before committing them.

use regex::Regex;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

/// Scrubber rule-set identifier stored in cassette metadata.
pub const SCRUBBER_POLICY_VERSION: &str = "1.3.0-entropy-regex-jwt-url";

const REDACTED_SENSITIVE_FIELD: &str = "[REDACTED_SENSITIVE_FIELD]";
const MAX_SCRUB_DEPTH: usize = 128;

/// Built-in compiled patterns, initialized once per process.
fn builtin_patterns() -> &'static [(Regex, &'static str)] {
    static PATTERNS: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();
    PATTERNS.get_or_init(|| {
        vec![
            // PEM private keys (RSA, EC, OPENSSH, PGP, encrypted variants).
            (
                Regex::new(
                    r"-----BEGIN [A-Z0-9 ]+ PRIVATE KEY(?: BLOCK)?-----[\s\S]*?-----END [A-Z0-9 ]+ PRIVATE KEY(?: BLOCK)?-----",
                )
                .expect("valid PEM regex"),
                "[REDACTED_PRIVATE_KEY]",
            ),
            // URL userinfo credentials (HTTP, HTTPS, FTP, SFTP, Postgres, MySQL, MongoDB, Redis, AMQP, MSSQL).
            // Matches up to the final `@` inside the authority so passwords containing `@` are also redacted.
            (
                Regex::new(
                    r"(?i)((?:https?|ftps?|sftp|postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|rediss?|amqps?|mssql)://)([^:\s/@\x22']+):([^\s/\x22']+)@",
                )
                .expect("valid URL userinfo regex"),
                "${1}[REDACTED_CREDENTIALS]@",
            ),
            // Sensitive URL query parameters.
            (
                Regex::new(
                    r"(?i)([?&](?:api[_-]?key|apikey|key|token|access[_-]?token|refresh[_-]?token|id[_-]?token|auth|sig|signature|secret|password|passwd|pwd|x-amz-signature|x-amz-credential|x-amz-security-token)=)([^&#\s\x22']+)",
                )
                .expect("valid URL query secret regex"),
                "${1}[REDACTED_QUERY_SECRET]",
            ),
            // Anthropic keys first so generic sk- does not swallow them.
            (
                Regex::new(r"sk-ant-[a-zA-Z0-9_\-]{20,}").expect("valid Anthropic key regex"),
                "[REDACTED_ANTHROPIC_KEY]",
            ),
            // OpenAI / generic sk- LLM keys.
            (
                Regex::new(r"sk-[a-zA-Z0-9_\-]{20,}").expect("valid LLM key regex"),
                "[REDACTED_LLM_KEY]",
            ),
            // Stripe keys and webhook signing secrets.
            (
                Regex::new(r"\b(?:sk|pk|rk)_(?:live|test)_[0-9A-Za-z]{24,}")
                    .expect("valid Stripe key regex"),
                "[REDACTED_STRIPE_KEY]",
            ),
            (
                Regex::new(r"\bwhsec_[0-9A-Za-z]{24,}").expect("valid webhook secret regex"),
                "[REDACTED_WEBHOOK_SECRET]",
            ),
            // GitHub classic & fine-grained PATs.
            (
                Regex::new(r"\b(?:gh[pousr]_[a-zA-Z0-9]{20,}|github_pat_[a-zA-Z0-9_]{22,})")
                    .expect("valid GitHub token regex"),
                "[REDACTED_GITHUB_TOKEN]",
            ),
            // AWS long-term (AKIA) and temporary STS (ASIA) access key IDs.
            (
                Regex::new(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b").expect("valid AWS key regex"),
                "[REDACTED_AWS_KEY_ID]",
            ),
            // Google / Gemini API keys.
            (
                Regex::new(r"\bAIza[0-9A-Za-z\-_]{35,}\b").expect("valid Google API key regex"),
                "[REDACTED_GOOGLE_API_KEY]",
            ),
            // Slack tokens.
            (
                Regex::new(r"\bxox[baprs]-[0-9A-Za-z\-]{10,}").expect("valid Slack token regex"),
                "[REDACTED_SLACK_TOKEN]",
            ),
            // Hugging Face, GitLab, PyPI, npm tokens.
            (
                Regex::new(r"\bhf_[0-9A-Za-z]{24,}\b").expect("valid HF token regex"),
                "[REDACTED_HF_TOKEN]",
            ),
            (
                Regex::new(r"\bglpat-[0-9A-Za-z_\-]{20,}\b").expect("valid GitLab token regex"),
                "[REDACTED_GITLAB_TOKEN]",
            ),
            (
                Regex::new(r"\bpypi-[0-9A-Za-z_\-]{20,}\b").expect("valid PyPI token regex"),
                "[REDACTED_PYPI_TOKEN]",
            ),
            (
                Regex::new(r"\bnpm_[0-9A-Za-z]{20,}\b").expect("valid npm token regex"),
                "[REDACTED_NPM_TOKEN]",
            ),
            // Bearer tokens.
            (
                Regex::new(r"(?i)\bbearer\s+[a-zA-Z0-9_\-\.=+/:~]{16,}")
                    .expect("valid Bearer token regex"),
                "Bearer [REDACTED_TOKEN]",
            ),
            // Basic auth credentials.
            (
                Regex::new(r"(?i)\bbasic\s+[A-Za-z0-9+/=]{8,}")
                    .expect("valid Basic auth regex"),
                "Basic [REDACTED_BASIC_AUTH]",
            ),
            // Explicit JWT (header.payload.signature, base64url).
            (
                Regex::new(r"eyJ[A-Za-z0-9_-]*\.eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+")
                    .expect("valid JWT regex"),
                "[REDACTED_JWT]",
            ),
            // Sensitive inline assignments with long hex secrets (pure hex max entropy is 4.0 < 4.25).
            (
                Regex::new(
                    r"(?i)\b((?:api[_-]?key|secret|token|password|passwd|pwd|hmac|signature|sig|private[_-]?key|signing[_-]?key)\s*[:=]\s*)([0-9a-f]{32,})\b",
                )
                .expect("valid hex assignment regex"),
                "${1}[REDACTED_HEX_SECRET]",
            ),
        ]
    })
}

/// Best-effort credential scrubber combining key-name rules, regex patterns,
/// URL credential/query stripping, and Shannon entropy filtering.
#[derive(Debug)]
pub struct SecretScrubber {
    extra_patterns: Vec<(Regex, &'static str)>,
    entropy_threshold: f64,
    redaction_counter: AtomicUsize,
}

impl Clone for SecretScrubber {
    fn clone(&self) -> Self {
        Self {
            extra_patterns: self.extra_patterns.clone(),
            entropy_threshold: self.entropy_threshold,
            redaction_counter: AtomicUsize::new(self.redaction_counter.load(Ordering::Relaxed)),
        }
    }
}

impl Default for SecretScrubber {
    fn default() -> Self {
        Self::new()
    }
}

impl SecretScrubber {
    /// Creates a scrubber with all built-in credential patterns and the default
    /// Shannon entropy threshold (`4.25` bits/char for tokens of length >= 32).
    pub fn new() -> Self {
        Self {
            extra_patterns: Vec::new(),
            entropy_threshold: 4.25,
            redaction_counter: AtomicUsize::new(0),
        }
    }

    /// Appends caller-supplied compiled redaction patterns (replacement
    /// `[REDACTED_CUSTOM]`). Applied after the built-in patterns.
    pub fn with_extra_patterns(mut self, patterns: &[Regex]) -> Self {
        for pattern in patterns {
            self.extra_patterns
                .push((pattern.clone(), "[REDACTED_CUSTOM]"));
        }
        self
    }

    /// Compiles and appends caller-supplied regex strings (replacement
    /// `[REDACTED_CUSTOM]`), returning an error if any regex is invalid.
    pub fn with_extra_pattern_strs<S: AsRef<str>>(
        mut self,
        patterns: &[S],
    ) -> Result<Self, regex::Error> {
        for raw in patterns {
            let compiled = Regex::new(raw.as_ref())?;
            self.extra_patterns.push((compiled, "[REDACTED_CUSTOM]"));
        }
        Ok(self)
    }

    /// Returns the scrubber policy version string recorded in cassette metadata.
    pub fn policy_version(&self) -> &'static str {
        SCRUBBER_POLICY_VERSION
    }

    /// Returns the cumulative number of redactions performed by this instance.
    pub fn total_redactions(&self) -> usize {
        self.redaction_counter.load(Ordering::Relaxed)
    }

    /// Recursively scrubs a JSON value.
    ///
    /// Already-redacted sensitive fields (`"[REDACTED_SENSITIVE_FIELD]"`) are
    /// kept idempotently without incrementing [`Self::total_redactions`].
    pub fn scrub_json(&self, value: &Value) -> Value {
        self.scrub_json_bounded(value, 0)
    }

    fn scrub_json_bounded(&self, value: &Value, depth: usize) -> Value {
        if depth >= MAX_SCRUB_DEPTH {
            return Value::String("[REDACTED_MAX_DEPTH]".into());
        }
        match value {
            Value::Object(map) => {
                let mut cleaned = serde_json::Map::with_capacity(map.len());
                for (k, v) in map {
                    if is_sensitive_key(k) {
                        if matches!(v, Value::String(s) if s == REDACTED_SENSITIVE_FIELD) {
                            cleaned.insert(k.clone(), v.clone());
                        } else {
                            self.redaction_counter.fetch_add(1, Ordering::Relaxed);
                            cleaned
                                .insert(k.clone(), Value::String(REDACTED_SENSITIVE_FIELD.into()));
                        }
                    } else {
                        cleaned.insert(k.clone(), self.scrub_json_bounded(v, depth + 1));
                    }
                }
                Value::Object(cleaned)
            }
            Value::Array(arr) => Value::Array(
                arr.iter()
                    .map(|v| self.scrub_json_bounded(v, depth + 1))
                    .collect(),
            ),
            Value::String(s) => Value::String(self.scrub_str_bounded(s, depth + 1)),
            other => other.clone(),
        }
    }

    /// Scrubs a map of HTTP headers, redacting values whose header name is
    /// sensitive and running [`Self::scrub_str`] on all other header values.
    pub fn scrub_headers(&self, headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for (name, value) in headers {
            if is_sensitive_key(name) {
                if value == REDACTED_SENSITIVE_FIELD {
                    out.insert(name.clone(), value.clone());
                } else {
                    self.redaction_counter.fetch_add(1, Ordering::Relaxed);
                    out.insert(name.clone(), REDACTED_SENSITIVE_FIELD.to_string());
                }
            } else {
                out.insert(name.clone(), self.scrub_str(value));
            }
        }
        out
    }

    /// Scrubs a string in-place while preserving all original whitespace,
    /// newlines, and indentation.
    ///
    /// If `input` is a valid JSON object or array string (for example OpenAI
    /// `tool_calls[].function.arguments`), it is scrubbed structurally so nested
    /// secrets are caught without false-positiving on compact JSON syntax.
    pub fn scrub_str(&self, input: &str) -> String {
        self.scrub_str_bounded(input, 0)
    }

    fn scrub_str_bounded(&self, input: &str, depth: usize) -> String {
        let trimmed = input.trim();
        if depth < MAX_SCRUB_DEPTH
            && ((trimmed.starts_with('{') && trimmed.ends_with('}'))
                || (trimmed.starts_with('[') && trimmed.ends_with(']')))
        {
            if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                if matches!(parsed, Value::Object(_) | Value::Array(_)) {
                    let before = self.total_redactions();
                    let scrubbed = self.scrub_json_bounded(&parsed, depth + 1);
                    if self.total_redactions() == before {
                        return input.to_string();
                    }
                    return serde_json::to_string(&scrubbed).unwrap_or_else(|_| input.to_string());
                }
            }
        }

        let mut output = input.to_string();

        for (regex, replacement) in builtin_patterns().iter().chain(self.extra_patterns.iter()) {
            let replaced = regex.replace_all(&output, *replacement);
            if replaced.as_ref() != output.as_str() {
                // Count each replaced match, ignoring matches whose replacement is identical.
                let changes = regex
                    .find_iter(&output)
                    .filter(|m| {
                        let single = regex.replace(m.as_str(), *replacement);
                        single.as_ref() != m.as_str()
                    })
                    .count()
                    .max(1);
                self.redaction_counter.fetch_add(changes, Ordering::Relaxed);
                output = replaced.into_owned();
            }
        }

        self.scrub_high_entropy_preserving_whitespace(&output)
    }

    fn scrub_high_entropy_preserving_whitespace(&self, input: &str) -> String {
        let mut out = String::with_capacity(input.len());
        let mut idx = 0usize;
        let bytes = input.as_bytes();

        while idx < bytes.len() {
            let ch = input[idx..].chars().next().expect("valid UTF-8 boundary");
            if ch.is_whitespace() {
                let start = idx;
                idx += ch.len_utf8();
                while idx < bytes.len() {
                    let next_ch = input[idx..].chars().next().expect("valid UTF-8 boundary");
                    if !next_ch.is_whitespace() {
                        break;
                    }
                    idx += next_ch.len_utf8();
                }
                out.push_str(&input[start..idx]);
            } else {
                let start = idx;
                idx += ch.len_utf8();
                while idx < bytes.len() {
                    let next_ch = input[idx..].chars().next().expect("valid UTF-8 boundary");
                    if next_ch.is_whitespace() {
                        break;
                    }
                    idx += next_ch.len_utf8();
                }
                let token = &input[start..idx];
                self.push_scrubbed_token(token, &mut out);
            }
        }
        out
    }

    fn push_scrubbed_token(&self, token: &str, out: &mut String) {
        let trim_chars = |c: char| matches!(c, '"' | '\'' | ',' | ';');
        let trimmed_start = token.trim_start_matches(trim_chars);
        let leading_len = token.len() - trimmed_start.len();
        let clean = trimmed_start.trim_end_matches(trim_chars);
        let trailing_len = trimmed_start.len() - clean.len();
        let leading = &token[..leading_len];
        let trailing = &token[token.len() - trailing_len..];

        if clean.is_empty() || is_exact_redaction_placeholder(clean) {
            out.push_str(token);
            return;
        }

        // For HTTP(S) URLs, preserve normal scheme/host/path but scan query/fragment
        // values so arbitrary high-entropy query secrets cannot hide behind a URL prefix.
        if starts_with_http_scheme(clean) {
            out.push_str(leading);
            out.push_str(&self.scrub_url_query_entropy(clean));
            out.push_str(trailing);
            return;
        }

        // Check `prefix:secret` or `prefix=secret` (including `[REDACTED_...]:<secret>` bypasses).
        if let Some(sep_idx) = clean.find([':', '=']) {
            let lhs = &clean[..sep_idx];
            let sep = &clean[sep_idx..sep_idx + 1];
            let rhs = &clean[sep_idx + 1..];
            if is_exact_redaction_placeholder(rhs) {
                // Already redacted on RHS: do not re-score the placeholder literal
                // as high entropy, preserving idempotency.
                out.push_str(token);
                return;
            }
            if !rhs.is_empty()
                && !starts_with_http_scheme(rhs)
                && rhs.len() >= 32
                && shannon_entropy(rhs) >= self.entropy_threshold
            {
                self.redaction_counter.fetch_add(1, Ordering::Relaxed);
                out.push_str(leading);
                out.push_str(lhs);
                out.push_str(sep);
                out.push_str("[REDACTED_HIGH_ENTROPY_SECRET]");
                out.push_str(trailing);
                return;
            }
        }

        if clean.len() >= 32 && shannon_entropy(clean) >= self.entropy_threshold {
            self.redaction_counter.fetch_add(1, Ordering::Relaxed);
            out.push_str(leading);
            out.push_str("[REDACTED_HIGH_ENTROPY_SECRET]");
            out.push_str(trailing);
        } else {
            out.push_str(token);
        }
    }

    fn scrub_url_query_entropy(&self, url: &str) -> String {
        let Some(q_pos) = url.find(['?', '#']) else {
            return url.to_string();
        };
        let (base, rest) = url.split_at(q_pos);
        let delim = &rest[..1];
        let tail = &rest[1..];
        let mut rebuilt = String::with_capacity(url.len());
        rebuilt.push_str(base);
        rebuilt.push_str(delim);

        for (i, part) in tail.split('&').enumerate() {
            if i > 0 {
                rebuilt.push('&');
            }
            if let Some((k, v)) = part.split_once('=') {
                if !is_exact_redaction_placeholder(v)
                    && v.len() >= 32
                    && shannon_entropy(v) >= self.entropy_threshold
                {
                    self.redaction_counter.fetch_add(1, Ordering::Relaxed);
                    rebuilt.push_str(k);
                    rebuilt.push_str("=[REDACTED_HIGH_ENTROPY_SECRET]");
                } else {
                    rebuilt.push_str(part);
                }
            } else if !is_exact_redaction_placeholder(part)
                && part.len() >= 32
                && shannon_entropy(part) >= self.entropy_threshold
            {
                self.redaction_counter.fetch_add(1, Ordering::Relaxed);
                rebuilt.push_str("[REDACTED_HIGH_ENTROPY_SECRET]");
            } else {
                rebuilt.push_str(part);
            }
        }
        rebuilt
    }
}

/// Returns `true` if `key` matches a sensitive field or HTTP header name after
/// normalizing `camelCase` and `kebab-case` to `snake_case`, while explicitly
/// preserving non-secret LLM token usage counters (`max_tokens`, `prompt_tokens`, etc.).
pub fn is_sensitive_key(key: &str) -> bool {
    let norm = normalize_key_name(key);
    if is_usage_token_counter(&norm) {
        return false;
    }

    let is_token_key = norm == "token" || norm.ends_with("_token") || norm.starts_with("token_");

    norm.contains("api_key")
        || norm.contains("apikey")
        || norm.contains("secret")
        || norm.contains("password")
        || norm.contains("passwd")
        || norm.contains("pwd")
        || norm.contains("passphrase")
        || norm.contains("private_key")
        || norm.contains("signing_key")
        || norm.contains("encryption_key")
        || norm.contains("master_key")
        || norm.contains("ssh_key")
        || norm.contains("credential")
        || norm.contains("connection_string")
        || norm.contains("database_url")
        || norm.contains("access_key")
        || matches!(
            norm.as_str(),
            "authorization"
                | "proxy_authorization"
                | "www_authenticate"
                | "cookie"
                | "set_cookie"
                | "session_id"
                | "sessionid"
                | "dsn"
                | "bearer"
                | "basic_auth"
        )
        || is_token_key
}

fn is_usage_token_counter(normalized_key: &str) -> bool {
    matches!(
        normalized_key,
        "max_tokens"
            | "max_completion_tokens"
            | "max_output_tokens"
            | "tokens_used"
            | "prompt_tokens"
            | "completion_tokens"
            | "total_tokens"
            | "input_tokens"
            | "output_tokens"
            | "cached_tokens"
            | "cache_read_input_tokens"
            | "cache_creation_input_tokens"
            | "reasoning_tokens"
            | "audio_tokens"
    )
}

/// Normalizes `camelCase` and `kebab-case` identifiers into lowercase `snake_case`.
fn normalize_key_name(key: &str) -> String {
    let mut out = String::with_capacity(key.len() + 4);
    let mut prev_is_lower_or_digit = false;
    for ch in key.chars() {
        if ch == '-' || ch == ' ' || ch == '.' {
            if !out.ends_with('_') {
                out.push('_');
            }
            prev_is_lower_or_digit = false;
        } else if ch.is_ascii_uppercase() {
            if prev_is_lower_or_digit && !out.ends_with('_') {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
            prev_is_lower_or_digit = false;
        } else {
            out.push(ch.to_ascii_lowercase());
            prev_is_lower_or_digit = ch.is_ascii_lowercase() || ch.is_ascii_digit();
        }
    }
    out
}

fn starts_with_http_scheme(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"http://"))
        || bytes
            .get(..8)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"https://"))
}

fn is_exact_redaction_placeholder(s: &str) -> bool {
    let Some(inner) = s
        .strip_prefix("[REDACTED_")
        .and_then(|r| r.strip_suffix(']'))
    else {
        return false;
    };
    !inner.is_empty()
        && inner
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

/// Computes Shannon entropy in bits per Unicode scalar value.
pub fn shannon_entropy(s: &str) -> f64 {
    if s.is_empty() {
        return 0.0;
    }
    let mut counts = HashMap::new();
    let mut total = 0.0;
    for ch in s.chars() {
        *counts.entry(ch).or_insert(0usize) += 1;
        total += 1.0;
    }
    counts.values().fold(0.0, |acc, &count| {
        let p = (count as f64) / total;
        acc - p * p.log2()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;

    #[test]
    fn scrubs_known_patterns_headers_and_high_entropy_secrets() {
        let scrubber = SecretScrubber::new();
        let payload = json!({
            "Authorization": "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
            "nested": {
                "prompt": "My key is sk-proj-1234567890abcdefghijklmnop and token ghp_1234567890abcdefghijklmnopqrstuv",
                "high_entropy": "aB3$kL9!mN2@pQ5^rT8&vW1*xY4(zC7)dF0_gH6"
            }
        });

        let scrubbed = scrubber.scrub_json(&payload);
        let serialized = scrubbed.to_string();
        assert!(!serialized.contains("sk-proj-"));
        assert!(!serialized.contains("ghp_12345"));
        assert!(!serialized.contains("aB3$kL9!"));
        assert!(scrubber.total_redactions() >= 4);
    }

    #[test]
    fn token_key_rules_redact_tokens_but_not_usage_counts() {
        let scrubber = SecretScrubber::new();
        let payload = json!({
            "token": "tok-secret-value",
            "refresh_token": "refresh-secret-value",
            "id_token": "id-secret-value",
            "my_token": "my-secret-value",
            "token_value": "token-secret-value",
            "access_token": "access-secret-value",
            "accessToken": "camel-access-secret",
            "refresh-token": "kebab-refresh-secret",
            "x-auth-token": "header-auth-secret",
            "api-key": "kebab-api-key",
            "proxy-authorization": "Basic dXNlcjpwYXNz",
            "privateKey": "priv-secret",
            "database_url": "postgres://user:pass@db.internal:5432/prod",
            "max_tokens": 4096,
            "tokens_used": 123,
            "usage": {"prompt_tokens": 10, "completion_tokens": 20, "input_tokens": 5, "output_tokens": 7}
        });
        let scrubbed = scrubber.scrub_json(&payload);
        for key in [
            "token",
            "refresh_token",
            "id_token",
            "my_token",
            "token_value",
            "access_token",
            "accessToken",
            "refresh-token",
            "x-auth-token",
            "api-key",
            "proxy-authorization",
            "privateKey",
            "database_url",
        ] {
            assert_eq!(
                scrubbed[key], "[REDACTED_SENSITIVE_FIELD]",
                "{key} must be redacted"
            );
        }
        assert_eq!(scrubbed["max_tokens"], 4096);
        assert_eq!(scrubbed["tokens_used"], 123);
        assert_eq!(scrubbed["usage"]["prompt_tokens"], 10);
        assert_eq!(scrubbed["usage"]["completion_tokens"], 20);
        assert_eq!(scrubbed["usage"]["input_tokens"], 5);
        assert_eq!(scrubbed["usage"]["output_tokens"], 7);
    }

    #[test]
    fn passwd_and_pwd_keys_redact() {
        let scrubber = SecretScrubber::new();
        let payload = json!({
            "password": "pw-secret",
            "passwd": "passwd-secret",
            "pwd": "pwd-secret",
            "db_pwd_hash": "hash-secret"
        });
        let scrubbed = scrubber.scrub_json(&payload);
        for key in ["password", "passwd", "pwd", "db_pwd_hash"] {
            assert_eq!(scrubbed[key], "[REDACTED_SENSITIVE_FIELD]");
        }
    }

    #[test]
    fn jwt_pattern_and_anthropic_label() {
        let scrubber = SecretScrubber::new();
        let jwt = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c";
        let scrubbed = scrubber.scrub_str(&format!("auth {jwt} end"));
        assert!(!scrubbed.contains("eyJhbGciOi"));
        assert!(scrubbed.contains("[REDACTED_JWT]"));
        let scrubbed = scrubber.scrub_str("key sk-ant-api03-AAAAAAAAAAAAAAAAAAAAAAAA end");
        assert!(scrubbed.contains("[REDACTED_ANTHROPIC_KEY]"));
        assert!(!scrubbed.contains("sk-ant-api03"));
        let scrubbed = scrubber.scrub_str("key sk-AAAAAAAAAAAAAAAAAAAAAAAA end");
        assert!(scrubbed.contains("[REDACTED_LLM_KEY]"));
    }

    #[test]
    fn private_key_block_redacts() {
        let scrubber = SecretScrubber::new();
        let block =
            "-----BEGIN RSA PRIVATE KEY-----\nMIIEFAKEKEYDATA\n-----END RSA PRIVATE KEY-----";
        let scrubbed = scrubber.scrub_str(&format!("cert:\n{block}\ndone"));
        assert!(scrubbed.contains("[REDACTED_PRIVATE_KEY]"));
        assert!(!scrubbed.contains("MIIEFAKEKEYDATA"));
        // Whitespace/newlines around the block must be preserved (SEC-005).
        assert_eq!(scrubbed, "cert:\n[REDACTED_PRIVATE_KEY]\ndone");

        let pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----\nFAKEPGPDATA\n-----END PGP PRIVATE KEY BLOCK-----";
        assert_eq!(scrubber.scrub_str(pgp), "[REDACTED_PRIVATE_KEY]");

        let payload = json!({"nested": {"key_material": block}});
        let scrubbed = scrubber.scrub_json(&payload);
        assert!(!scrubbed.to_string().contains("MIIEFAKEKEYDATA"));
    }

    #[test]
    fn custom_patterns_redact_with_custom_label() {
        let scrubber =
            SecretScrubber::new().with_extra_patterns(&[Regex::new(r"INTERNAL-[0-9]+").unwrap()]);
        let scrubbed = scrubber.scrub_str("ref INTERNAL-4242 and plain text");
        assert!(scrubbed.contains("[REDACTED_CUSTOM]"));
        assert!(!scrubbed.contains("INTERNAL-4242"));
        assert!(scrubbed.contains("plain text"));
    }

    #[test]
    fn short_low_entropy_unkeyed_secret_survives_by_design() {
        let scrubber = SecretScrubber::new();
        let payload = json!({"note": "the code is abc123"});
        let scrubbed = scrubber.scrub_json(&payload);
        assert_eq!(scrubbed["note"], "the code is abc123");
    }

    #[test]
    fn sec003_scrubs_url_credentials_query_secrets_and_redacted_prefix_bypass() {
        let scrubber = SecretScrubber::new();

        // URL userinfo + query secret + database URL
        let u1 = scrubber
            .scrub_str("connect https://admin:SuperSecretPass123@api.example.com/v1?api_key=my_fake_key_99&ok=1");
        assert!(!u1.contains("SuperSecretPass123"), "leaked userinfo: {u1}");
        assert!(!u1.contains("my_fake_key_99"), "leaked query key: {u1}");
        assert!(u1.contains("ok=1"), "non-secret param lost: {u1}");

        // Arbitrary high-entropy query param on HTTPS URL (URL-safe high-entropy value)
        let u2 = scrubber.scrub_str(
            "fetch https://api.example.com/v1?opaque=aB3kL9mN2pQ5rT8vW1xY4zC7dF0gH6jK8L2M9",
        );
        assert!(!u2.contains("aB3kL9mN2"), "high-entropy query leaked: {u2}");

        // Normal documentation URL survives intact
        let benign = "see https://docs.example.com/en/latest/guides/replay-engine";
        assert_eq!(scrubber.scrub_str(benign), benign);

        // Database URI
        let db = scrubber.scrub_str("postgres://svc_user:P@ssw0rdSecret!@db.internal:5432/prod");
        assert!(!db.contains("P@ssw0rdSecret"), "DB creds leaked: {db}");

        // [REDACTED prefix concatenation bypass
        let bypass = "[REDACTED_LLM_KEY]:aB3$kL9!mN2@pQ5^rT8&vW1*xY4(zC7)dF0_gH6";
        let scrubbed_bypass = scrubber.scrub_str(bypass);
        assert!(
            !scrubbed_bypass.contains("aB3$kL9!"),
            "prefix bypass leaked secret: {scrubbed_bypass}"
        );

        // Additional formats: Basic auth, Google AIza, GitHub fine-grained, AWS ASIA, Stripe, Slack, HF, hex secret.
        // Assembled dynamically so synthetic test fixtures do not trigger static secret-scanning push protection.
        let synthetic_google = format!("{}{}", "AIza", "SyFakeKey1234567890abcdef1234567890");
        let synthetic_gh_pat = format!("{}{}", "github_pat_", "11AAAAAA0123456789abcdef_XYZ");
        let synthetic_aws = format!("{}{}", "ASIA", "1234567890ABCDEF");
        let synthetic_stripe = format!("{}{}", "sk_live_", "FAKE1234567890abcdefghij1234");
        let synthetic_slack = format!("{}{}", "xoxb-", "1234567890-abcdefghij");
        let synthetic_hf = format!("{}{}", "hf_", "FAKE1234567890abcdefghijklmno");
        let sample = format!(
            "Basic dXNlcjpwYXNz {synthetic_google} {synthetic_gh_pat} {synthetic_aws} \
             {synthetic_stripe} {synthetic_slack} {synthetic_hf} secret=0123456789abcdef0123456789abcdef"
        );
        let extra = scrubber.scrub_str(&sample);
        for leaked in [
            "dXNlcjpwYXNz",
            "SyFakeKey",
            "11AAAAAA",
            "1234567890ABCDEF",
            "FAKE1234567890abcdefghij",
            "1234567890-abcdefghij",
            "FAKE1234567890abcdefghijklmno",
            "0123456789abcdef0123456789abcdef",
        ] {
            assert!(!extra.contains(leaked), "leaked {leaked} in: {extra}");
        }
    }

    #[test]
    fn sec005_preserves_multiline_whitespace_and_is_idempotent_on_rescan() {
        let scrubber = SecretScrubber::new();
        let original = json!({
            "Authorization": "Bearer sk-proj-1234567890abcdefghijklmnop",
            "api_key": "live-secret",
            "code": "def refund(order_id):\n    if order_id:\n        return True\n"
        });

        let once = scrubber.scrub_json(&original);
        assert_eq!(
            once["code"], "def refund(order_id):\n    if order_id:\n        return True\n",
            "multiline indentation must survive scrubbing verbatim"
        );
        assert!(scrubber.total_redactions() >= 2);

        // Second pass (verify --rescan simulation) must produce ZERO new redactions.
        let rescan = SecretScrubber::new();
        let twice = rescan.scrub_json(&once);
        assert_eq!(twice, once);
        assert_eq!(
            rescan.total_redactions(),
            0,
            "already-scrubbed payload must not trigger false-positive rescan hits"
        );
    }

    #[test]
    fn nested_json_tool_call_arguments_scrub_secrets_without_false_positives() {
        let scrubber = SecretScrubber::new();
        let benign = r#"{"order_id":"ORD-40210","amount":45}"#;
        let out_benign = scrubber.scrub_str(benign);
        assert_eq!(out_benign, benign);
        assert_eq!(scrubber.total_redactions(), 0);

        let secret_args = r#"{"order_id":"ORD-40210","password":"short","api_key":"sk-123456789012345678901234567890"}"#;
        let out_secret = scrubber.scrub_str(secret_args);
        assert!(out_secret.contains("ORD-40210"));
        assert!(!out_secret.contains("short"));
        assert!(!out_secret.contains("sk-1234567890"));
        assert_eq!(scrubber.total_redactions(), 2);

        let rescan = SecretScrubber::new();
        let twice = rescan.scrub_str(&out_secret);
        assert_eq!(twice, out_secret);
        assert_eq!(rescan.total_redactions(), 0);
    }

    proptest! {
        #[test]
        fn prop_scrub_str_is_idempotent_and_never_panics(s in "\\PC{0,256}") {
            let s1 = SecretScrubber::new();
            let once = s1.scrub_str(&s);
            let s2 = SecretScrubber::new();
            let twice = s2.scrub_str(&once);
            prop_assert_eq!(once, twice);
            prop_assert_eq!(s2.total_redactions(), 0);
        }
    }
}
