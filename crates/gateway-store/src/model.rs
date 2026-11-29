use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AccountSource {
    #[default]
    Fnb,
    /// Synthetic sandbox feed. Refused by the poller outside the sandbox stage.
    Mock,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    pub account_id: String,
    pub label: String,
    /// Last 4 digits only. The full number lives in Secrets Manager.
    pub masked_number: String,
    pub currency: String,
    pub business_id: String,
    pub source: AccountSource,
    pub simulated: bool,
    pub enabled: bool,
    pub history_starts_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WebhookMode {
    #[default]
    Disabled,
    /// Builds and signs every delivery but does not send it.
    DryRun,
    Live,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct WebhookConfig {
    pub url: String,
    /// Secrets Manager name or ARN holding the HMAC key.
    pub secret_id: String,
    pub key_id: String,
    pub mode: WebhookMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Consumer {
    pub consumer_id: String,
    /// IAM principals (role or user ARNs) that authenticate as this consumer via SigV4.
    pub principals: Vec<String>,
    pub allowed_account_ids: Vec<String>,
    pub webhook: Option<WebhookConfig>,
    pub description: String,
}

impl Consumer {
    pub fn may_see(&self, account_id: &str) -> bool {
        self.allowed_account_ids.iter().any(|a| a == account_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MockState {
    pub account_id: String,
    pub scenario: String,
    pub anchor_date: String,
    pub step: u32,
    pub page_size: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    Pending,
    Delivered,
    DryRun,
    Dead,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Delivery {
    pub consumer_id: String,
    pub event_id: String,
    pub seq: u64,
    pub status: DeliveryStatus,
    pub attempts: u32,
    pub next_attempt_at: i64,
    pub created_at: i64,
    pub last_error: Option<String>,
    pub last_status: Option<u16>,
}
