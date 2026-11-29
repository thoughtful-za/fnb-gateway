//! Runtime configuration from environment variables set by the SAM template.

use gateway_core::sync::WindowConfig;
use gateway_store::WebhookMode;

#[derive(Debug, Clone)]
pub struct Config {
    pub stage: String,
    /// Deploy-time flag. The mock feed runs only if this is true AND the stage is `sandbox`.
    pub mock_feed_allowed: bool,
    pub poll_interval_seconds: u64,
    pub window: WindowConfig,
    pub reversal_window_days: i64,
    pub fnb_live_calls_enabled: bool,
    pub fnb_base_url: String,
    pub fnb_token_url: String,
    pub fnb_credentials_secret: String,
    pub fnb_tokens_secret: String,
    pub webhook_delivery: WebhookMode,
    pub alert_topic_arn: Option<String>,
    pub c3_principals: Vec<String>,
    pub smoke_principals: Vec<String>,
    pub c3_webhook_url: String,
    pub c3_webhook_secret_id: String,
    pub c3_webhook_key_id: String,
    pub version: String,
}

fn env(k: &str, d: &str) -> String {
    std::env::var(k).unwrap_or_else(|_| d.to_string())
}
fn env_num<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}
fn list(k: &str) -> Vec<String> {
    env(k, "")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

pub fn parse_mode(s: &str) -> WebhookMode {
    match s {
        "live" => WebhookMode::Live,
        "dry_run" => WebhookMode::DryRun,
        _ => WebhookMode::Disabled,
    }
}

impl Config {
    pub fn from_env() -> Self {
        Self {
            stage: env("STAGE", "sandbox"),
            mock_feed_allowed: env("MOCK_FEED_ALLOWED", "false") == "true",
            poll_interval_seconds: env_num("POLL_INTERVAL_SECONDS", 300),
            window: WindowConfig {
                overlap_days: env_num("OVERLAP_DAYS", 3),
                deep_reread_days: env_num("DEEP_REREAD_DAYS", 14),
                backfill_days: env_num("BACKFILL_DAYS", 7),
                max_range_days: env_num("MAX_RANGE_DAYS", 31),
            },
            reversal_window_days: env_num("REVERSAL_WINDOW_DAYS", 30),
            fnb_live_calls_enabled: env("FNB_LIVE_CALLS_ENABLED", "false") == "true",
            fnb_base_url: env("FNB_BASE_URL", ""),
            fnb_token_url: env("FNB_TOKEN_URL", ""),
            fnb_credentials_secret: env("FNB_CREDENTIALS_SECRET", "fnb-gateway/fnb-credentials"),
            fnb_tokens_secret: env("FNB_TOKENS_SECRET", ""),
            webhook_delivery: parse_mode(&env("WEBHOOK_DELIVERY", "disabled")),
            alert_topic_arn: std::env::var("ALERT_TOPIC_ARN")
                .ok()
                .filter(|s| !s.is_empty()),
            c3_principals: list("C3_PRINCIPALS"),
            smoke_principals: list("SMOKE_PRINCIPALS"),
            c3_webhook_url: env("C3_WEBHOOK_URL", ""),
            c3_webhook_secret_id: env("C3_WEBHOOK_SECRET_ID", ""),
            c3_webhook_key_id: env("C3_WEBHOOK_KEY_ID", "c3-sandbox-1"),
            version: std::env::var("RELEASE")
                .ok()
                .filter(|v| !v.is_empty() && v != "unreleased")
                .unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_string()),
        }
    }

    /// The single gate for the synthetic feed. Prod can never satisfy it: the stage check is
    /// here, and the template refuses `MockFeed=true` for any stage but sandbox.
    pub fn mock_allowed(&self) -> bool {
        self.stage == "sandbox" && self.mock_feed_allowed
    }

    pub fn for_tests() -> Self {
        let mut c = Self::from_env();
        c.stage = "sandbox".into();
        c.mock_feed_allowed = true;
        c.webhook_delivery = WebhookMode::DryRun;
        c.fnb_live_calls_enabled = false;
        c
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mock_gate() {
        let mut c = Config::for_tests();
        assert!(c.mock_allowed());
        c.stage = "prod".into();
        assert!(!c.mock_allowed(), "never in prod even if the flag is set");
        c.stage = "sandbox".into();
        c.mock_feed_allowed = false;
        assert!(!c.mock_allowed());
    }
}
