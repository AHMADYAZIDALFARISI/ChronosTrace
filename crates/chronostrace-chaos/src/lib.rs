//! Seeded deterministic chaos fault-injection engine for ChronosTrace.
//!
//! [`ChaosEngine`] evaluates a [`ChaosProfile`] against recorded responses
//! using a SplitMix64-seeded Xorshift64* generator, making fault schedules
//! reproducible across CI runs and across isolated sessions via
//! [`ChaosEngine::fork_for_session`].

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const MAX_MUTATION_DEPTH: usize = 128;

/// Fault behavior injected when a chaos roll triggers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FaultKind {
    /// Returns HTTP `429 Too Many Requests` with a `Retry-After` header.
    Http429RateLimit { retry_after_secs: u64 },
    /// Delays the response by `delay_ms` milliseconds before returning it.
    LatencySpike { delay_ms: u64 },
    /// Truncates serialized JSON at `keep_ratio` (clamped to `[0.1, 0.9]`) on a UTF-8 boundary.
    TruncatedJsonPayload { keep_ratio: f32 },
    /// Recursively removes `field_name` from objects in the response payload.
    DropSchemaField { field_name: String },
    /// Returns HTTP `503 Service Unavailable` (or an MCP `isError: true` frame).
    ServiceUnavailable503,
}

/// Configuration for a deterministic chaos run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChaosProfile {
    pub name: String,
    pub seed: u64,
    pub probability: f64,
    pub fault: FaultKind,
}

/// Outcome returned by [`ChaosEngine::apply`].
#[derive(Debug, Clone, PartialEq)]
pub enum ChaosOutcome {
    PassThrough(Value),
    DelayThenPassThrough {
        delay_ms: u64,
        payload: Value,
    },
    InjectedError {
        status_code: u16,
        retry_after_secs: Option<u64>,
        body: Value,
    },
    MutatedPayload(Value),
}

/// Deterministic fault-injection state machine backed by a seeded Xorshift64* PRNG.
#[derive(Debug, Clone, PartialEq)]
pub struct ChaosEngine {
    profile: ChaosProfile,
    rng_state: u64,
}

impl ChaosEngine {
    /// Creates a new chaos engine from `profile`.
    ///
    /// Non-finite (`NaN`) probabilities sanitize safely to `0.0` (disabled)
    /// rather than injecting faults; finite values clamp to `[0.0, 1.0]`.
    pub fn new(mut profile: ChaosProfile) -> Self {
        profile.probability = sanitize_probability(profile.probability);
        let initial_seed = mix_seed(profile.seed);
        Self {
            profile,
            rng_state: initial_seed,
        }
    }

    /// Returns the active [`ChaosProfile`].
    pub fn profile(&self) -> &ChaosProfile {
        &self.profile
    }

    /// Derives an independent, deterministically seeded [`ChaosEngine`] for a
    /// named session so concurrent HTTP sessions do not perturb each other's
    /// fault schedule.
    pub fn fork_for_session(&self, session: &str) -> Self {
        let mut derived = self.profile.clone();
        derived.seed = derive_session_seed(self.profile.seed, session);
        Self::new(derived)
    }

    fn next_f64(&mut self) -> f64 {
        let mut x = self.rng_state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng_state = x;
        let out = x.wrapping_mul(0x2545_F491_4F6C_DD1Du64);
        (out >> 11) as f64 / ((1u64 << 53) as f64)
    }

    /// Evaluates the fault profile against `original_response`.
    pub fn apply(&mut self, original_response: &Value) -> ChaosOutcome {
        let prob = self.profile.probability;
        if !prob.is_finite() || prob <= 0.0 {
            return ChaosOutcome::PassThrough(original_response.clone());
        }
        let roll = self.next_f64();
        if roll >= prob {
            return ChaosOutcome::PassThrough(original_response.clone());
        }

        match &self.profile.fault {
            FaultKind::Http429RateLimit { retry_after_secs } => ChaosOutcome::InjectedError {
                status_code: 429,
                retry_after_secs: Some(*retry_after_secs),
                body: json!({
                    "error": {
                        "type": "rate_limit_error",
                        "message": "ChronosTrace Chaos: Rate limit exceeded.",
                        "retry_after": retry_after_secs
                    }
                }),
            },
            FaultKind::LatencySpike { delay_ms } => ChaosOutcome::DelayThenPassThrough {
                delay_ms: *delay_ms,
                payload: original_response.clone(),
            },
            FaultKind::TruncatedJsonPayload { keep_ratio } => {
                let raw = serde_json::to_string(original_response).unwrap_or_default();
                let sanitized = if keep_ratio.is_finite() {
                    *keep_ratio
                } else {
                    0.5
                };
                let clamped = sanitized.clamp(0.1, 0.9);
                let cut_bytes = ((raw.len() as f32) * clamped) as usize;
                let safe_cut = raw
                    .char_indices()
                    .map(|(i, _)| i)
                    .take_while(|&i| i <= cut_bytes)
                    .last()
                    .unwrap_or(0);
                ChaosOutcome::MutatedPayload(json!({
                    "_chronostrace_corrupted_raw": &raw[..safe_cut]
                }))
            }
            FaultKind::DropSchemaField { field_name } => {
                let mut cloned = original_response.clone();
                drop_field_recursive(&mut cloned, field_name, 0);
                ChaosOutcome::MutatedPayload(cloned)
            }
            FaultKind::ServiceUnavailable503 => ChaosOutcome::InjectedError {
                status_code: 503,
                retry_after_secs: None,
                body: json!({
                    "error": {
                        "type": "service_unavailable",
                        "message": "ChronosTrace Chaos: Upstream service unavailable."
                    }
                }),
            },
        }
    }
}

fn sanitize_probability(p: f64) -> f64 {
    if p.is_nan() {
        0.0
    } else {
        p.clamp(0.0, 1.0)
    }
}

/// SplitMix64 mixer to eliminate small-seed linearity in Xorshift64* while
/// ensuring a non-zero initial state.
fn mix_seed(seed: u64) -> u64 {
    let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    if z == 0 {
        0xDEAD_BEEF_CAFE_BABEu64
    } else {
        z
    }
}

fn derive_session_seed(base_seed: u64, session: &str) -> u64 {
    const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0100_0000_01b3;
    let mut h = FNV_OFFSET_BASIS ^ base_seed;
    for &b in session.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    mix_seed(h)
}

fn drop_field_recursive(value: &mut Value, field_name: &str, depth: usize) {
    if depth >= MAX_MUTATION_DEPTH {
        return;
    }
    match value {
        Value::Object(map) => {
            map.remove(field_name);
            for v in map.values_mut() {
                drop_field_recursive(v, field_name, depth + 1);
            }
        }
        Value::Array(arr) => {
            for v in arr {
                drop_field_recursive(v, field_name, depth + 1);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_five_chaos_fault_profiles_execute_deterministically() {
        let sample = json!({"status": "ok", "refundable_amount": 50});

        let mut c429 = ChaosEngine::new(ChaosProfile {
            name: "t1".into(),
            seed: 1,
            probability: 1.0,
            fault: FaultKind::Http429RateLimit {
                retry_after_secs: 2,
            },
        });
        assert!(matches!(
            c429.apply(&sample),
            ChaosOutcome::InjectedError {
                status_code: 429,
                retry_after_secs: Some(2),
                ..
            }
        ));

        let mut c503 = ChaosEngine::new(ChaosProfile {
            name: "t2".into(),
            seed: 1,
            probability: 1.0,
            fault: FaultKind::ServiceUnavailable503,
        });
        assert!(matches!(
            c503.apply(&sample),
            ChaosOutcome::InjectedError {
                status_code: 503,
                ..
            }
        ));

        let mut clat = ChaosEngine::new(ChaosProfile {
            name: "t3".into(),
            seed: 1,
            probability: 1.0,
            fault: FaultKind::LatencySpike { delay_ms: 25 },
        });
        assert!(matches!(
            clat.apply(&sample),
            ChaosOutcome::DelayThenPassThrough { delay_ms: 25, .. }
        ));

        let mut cdrop = ChaosEngine::new(ChaosProfile {
            name: "t4".into(),
            seed: 1,
            probability: 1.0,
            fault: FaultKind::DropSchemaField {
                field_name: "refundable_amount".into(),
            },
        });
        if let ChaosOutcome::MutatedPayload(val) = cdrop.apply(&sample) {
            assert!(val.get("refundable_amount").is_none());
        } else {
            panic!("Expected MutatedPayload");
        }

        let mut ctrunc = ChaosEngine::new(ChaosProfile {
            name: "t5".into(),
            seed: 1,
            probability: 1.0,
            fault: FaultKind::TruncatedJsonPayload { keep_ratio: 0.5 },
        });
        let raw = serde_json::to_string(&sample).unwrap();
        if let ChaosOutcome::MutatedPayload(val) = ctrunc.apply(&sample) {
            let corrupted = val
                .get("_chronostrace_corrupted_raw")
                .and_then(|v| v.as_str())
                .expect("truncated payload must carry _chronostrace_corrupted_raw");
            assert!(raw.starts_with(corrupted));
            assert!(corrupted.len() < raw.len());
        } else {
            panic!("Expected MutatedPayload");
        }
    }

    #[test]
    fn nan_probability_never_injects_and_nan_keep_ratio_falls_back_cleanly() {
        let sample = json!({"status": "ok", "value": 12345});
        let mut nan_prob = ChaosEngine::new(ChaosProfile {
            name: "nan".into(),
            seed: 42,
            probability: f64::NAN,
            fault: FaultKind::ServiceUnavailable503,
        });
        for _ in 0..20 {
            assert_eq!(
                nan_prob.apply(&sample),
                ChaosOutcome::PassThrough(sample.clone())
            );
        }

        let mut nan_ratio = ChaosEngine::new(ChaosProfile {
            name: "nan_ratio".into(),
            seed: 42,
            probability: 1.0,
            fault: FaultKind::TruncatedJsonPayload {
                keep_ratio: f32::NAN,
            },
        });
        if let ChaosOutcome::MutatedPayload(val) = nan_ratio.apply(&sample) {
            let raw = val["_chronostrace_corrupted_raw"].as_str().unwrap();
            assert!(
                !raw.is_empty(),
                "NaN keep_ratio must fall back to 0.5, not empty"
            );
        } else {
            panic!("expected MutatedPayload");
        }
    }

    #[test]
    fn forked_sessions_are_deterministic_and_independent() {
        let base = ChaosEngine::new(ChaosProfile {
            name: "session_test".into(),
            seed: 42,
            probability: 0.5,
            fault: FaultKind::ServiceUnavailable503,
        });
        let sample = json!({"ok": true});

        let mut a1 = base.fork_for_session("session-a");
        let mut a2 = base.fork_for_session("session-a");
        let mut b1 = base.fork_for_session("session-b");

        let seq_a1: Vec<_> = (0..16).map(|_| a1.apply(&sample)).collect();
        let seq_a2: Vec<_> = (0..16).map(|_| a2.apply(&sample)).collect();
        let seq_b1: Vec<_> = (0..16).map(|_| b1.apply(&sample)).collect();

        assert_eq!(seq_a1, seq_a2, "same session key must replay identically");
        assert_ne!(seq_a1, seq_b1, "distinct sessions should diverge");
    }
}
