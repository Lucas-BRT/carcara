use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Maximum samples accepted per HTTP batch.
pub const MAX_BATCH_SIZE: usize = 200;
/// Minimum single-model 5h samples before publishing empirical weights.
pub const MIN_SAMPLES_FOR_WEIGHTS: usize = 4;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IngestBatch {
    pub samples: Vec<QuotaSampleIn>,
}

/// Anonymized numeric quota-drop sample sent by opt-in `toly` clients.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct QuotaSampleIn {
    pub toly_version: String,
    #[serde(default = "default_parser_revision")]
    pub parser_revision: i64,
    pub provider: String,
    pub model: String,
    #[serde(default = "default_plan_kind")]
    pub plan_kind: String,
    pub window_name: String,
    #[serde(default)]
    pub bucket: String,
    pub quota_delta_pct: i64,
    pub uncached_input: i64,
    pub cache_read: i64,
    #[serde(default)]
    pub cache_write: i64,
    pub output_tokens: i64,
    pub turns_delta: i64,
    #[serde(default)]
    pub peak_context_tokens: i64,
    #[serde(default)]
    pub cold_miss_turns: i64,
    #[serde(default)]
    pub compactions_in_interval: i64,
    #[serde(default = "default_true")]
    pub single_model: bool,
    /// Optional client-side timestamp bucket (minute precision) for deduplication.
    #[serde(default)]
    pub interval_key: String,
}

fn default_parser_revision() -> i64 {
    2
}

fn default_plan_kind() -> String {
    "subscription".to_owned()
}

fn default_true() -> bool {
    true
}

/// Canonicalizes provider window labels (e.g. Codex `300m` -> `5h`, `10080m` -> `weekly`).
pub fn normalize_window(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "300m" | "5h" | "5hr" | "5hours" => "5h".to_owned(),
        "10080m" | "7d" | "week" | "weekly" => "weekly".to_owned(),
        other => other.to_owned(),
    }
}

impl QuotaSampleIn {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.provider.trim().is_empty() || self.provider.len() > 64 {
            return Err("invalid provider");
        }
        if self.model.trim().is_empty() || self.model.len() > 128 {
            return Err("invalid model");
        }
        if self.window_name.trim().is_empty() || self.window_name.len() > 32 {
            return Err("invalid window_name");
        }
        if self.quota_delta_pct <= 0 || self.quota_delta_pct > 100 {
            return Err("quota_delta_pct must be in 1..=100");
        }
        if self.uncached_input < 0
            || self.cache_read < 0
            || self.cache_write < 0
            || self.output_tokens < 0
            || self.turns_delta <= 0
        {
            return Err("token/turn counts must be non-negative (turns > 0)");
        }
        if self.uncached_input + self.cache_read + self.cache_write + self.output_tokens == 0 {
            return Err("zero total tokens");
        }
        Ok(())
    }

    /// Deterministic deduplication hash without storing any client identity.
    pub fn dedup_hash(&self) -> String {
        let mut h = Sha256::new();
        for part in [
            self.provider.as_str(),
            self.model.as_str(),
            self.window_name.as_str(),
            self.interval_key.as_str(),
        ] {
            h.update(part.as_bytes());
            h.update(b"|");
        }
        for n in [
            self.quota_delta_pct,
            self.uncached_input,
            self.cache_read,
            self.cache_write,
            self.output_tokens,
            self.turns_delta,
            self.peak_context_tokens,
        ] {
            h.update(n.to_le_bytes());
        }
        hex::encode(h.finalize())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct IngestResponse {
    pub accepted: usize,
    pub duplicates: usize,
    pub rejected: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct ModelWeightReport {
    pub provider: String,
    pub model: String,
    pub window_name: String,
    pub samples: usize,
    pub total_turns: i64,
    pub total_quota_pct: i64,
    pub avg_quota_per_turn: f64,
    pub uncached_pct_per_mtok: f64,
    pub cache_read_pct_per_mtok: f64,
    pub output_pct_per_mtok: f64,
    pub cache_read_ratio: f64,
    pub output_ratio: f64,
    pub mae_pct: f64,
    pub confidence: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct PublicReport {
    pub generated_at: String,
    pub total_samples: usize,
    pub total_turns: i64,
    pub models: Vec<ModelWeightReport>,
}

#[derive(Debug, Clone, Copy)]
pub struct FitRow {
    pub quota_pct: f64,
    pub uncached_mtok: f64,
    pub cache_read_mtok: f64,
    pub output_mtok: f64,
}

/// Non-negative least squares (projected gradient descent) for `% quota / 1M tokens`.
pub fn fit_nnls_weights(rows: &[FitRow]) -> ([f64; 3], f64) {
    if rows.is_empty() {
        return ([0.0, 0.0, 0.0], 0.0);
    }
    let mut w = [1.0_f64, 0.15, 3.0];
    let lr = 1e-4_f64;
    for _ in 0..40_000 {
        let mut g = [0.0_f64; 3];
        for r in rows {
            let pred = w[0] * r.uncached_mtok + w[1] * r.cache_read_mtok + w[2] * r.output_mtok;
            let err = pred - r.quota_pct;
            g[0] += 2.0 * err * r.uncached_mtok;
            g[1] += 2.0 * err * r.cache_read_mtok;
            g[2] += 2.0 * err * r.output_mtok;
        }
        for i in 0..3 {
            w[i] = (w[i] - lr * g[i]).max(0.0);
        }
    }
    let mae = rows
        .iter()
        .map(|r| {
            let pred = w[0] * r.uncached_mtok + w[1] * r.cache_read_mtok + w[2] * r.output_mtok;
            (pred - r.quota_pct).abs()
        })
        .sum::<f64>()
        / rows.len() as f64;
    (w, mae)
}

pub fn confidence_label(samples: usize) -> &'static str {
    if samples >= 25 {
        "high"
    } else if samples >= 10 {
        "medium"
    } else if samples >= MIN_SAMPLES_FOR_WEIGHTS {
        "early"
    } else {
        "low"
    }
}
