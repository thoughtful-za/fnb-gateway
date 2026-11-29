//! Client for the RMB/FNB Transaction History API v2.
//!
//! - One endpoint: `GET {base}/transaction-history/retrieve/v2/{accountNumber}?fromDate&toDate&lastItemKey`.
//! - `X-Request-ID` is new on every HTTP attempt; `X-Idempotency-ID` is fixed per logical page
//!   request and reused on every retry of it.
//! - 204 ("still being processed"), 429/423 (rate limits), 5xx and network errors are retried
//!   with capped exponential backoff and jitter; 401 triggers exactly one single-flight refresh.
//! - 403 maps to `consent_revoked`, a failed refresh to `reauth_required`. Nothing retries forever.
//!
//! Secrets never appear in `Debug` output or logs.

pub mod token;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::NaiveDate;
use gateway_core::fnb_wire::{Entry, Report};
use rand::Rng;
use reqwest::StatusCode;
use thiserror::Error;

pub use token::{ClientAuth, TokenManager, TokenPersistence, TokenSet};

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FnbError {
    #[error("FNB still processing the request (204) after retries")]
    StillProcessing,
    #[error("rate limited ({status})")]
    RateLimited {
        status: u16,
        retry_after_secs: Option<u64>,
    },
    #[error("re-authorisation required: {0}")]
    ReauthRequired(String),
    #[error("consent revoked or forbidden (403)")]
    ConsentRevoked,
    #[error("FNB server error ({0})")]
    Server(u16),
    #[error("request rejected ({0})")]
    Client(u16),
    #[error("network error")]
    Network,
    #[error("bad response: {0}")]
    BadResponse(String),
    #[error("pagination error: {0}")]
    Pagination(String),
    #[error("not configured: {0}")]
    NotConfigured(String),
}

impl FnbError {
    /// Short, secret-free error class for `sync-status`.
    pub fn class(&self) -> &'static str {
        match self {
            Self::StillProcessing => "still_processing",
            Self::RateLimited { .. } => "rate_limited",
            Self::ReauthRequired(_) => "reauth_required",
            Self::ConsentRevoked => "consent_revoked",
            Self::Server(_) => "server_error",
            Self::Client(_) => "client_error",
            Self::Network => "network",
            Self::BadResponse(_) => "bad_response",
            Self::Pagination(_) => "pagination",
            Self::NotConfigured(_) => "not_configured",
        }
    }
}

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub max_204_attempts: u32,
    pub max_rate_limit_attempts: u32,
    pub max_server_attempts: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_204_attempts: 5,
            max_rate_limit_attempts: 3,
            max_server_attempts: 3,
            base_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(20),
        }
    }
}

impl RetryPolicy {
    fn delay(&self, attempt: u32) -> Duration {
        let exp = self.base_delay.saturating_mul(1u32 << attempt.min(10));
        let capped = exp.min(self.max_delay);
        // Full jitter between 50% and 100% of the capped delay.
        let ms = capped.as_millis() as u64;
        let jitter = if ms > 1 {
            rand::thread_rng().gen_range(ms / 2..=ms)
        } else {
            ms
        };
        Duration::from_millis(jitter)
    }
}

#[derive(Clone)]
pub struct FnbClient {
    http: reqwest::Client,
    base_url: String,
    tokens: Arc<TokenManager>,
    retry: RetryPolicy,
    max_pages: usize,
}

/// Masks an account number for logs: only the last 4 characters survive.
pub fn mask_account(n: &str) -> String {
    let tail: String = n
        .chars()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("****{tail}")
}

impl FnbClient {
    pub fn new(
        http: reqwest::Client,
        base_url: &str,
        tokens: Arc<TokenManager>,
        retry: RetryPolicy,
    ) -> Self {
        Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            tokens,
            retry,
            max_pages: 1000,
        }
    }

    pub fn default_http() -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(25))
            .connect_timeout(Duration::from_secs(5))
            .user_agent("fnb-gateway/1")
            .build()
            .expect("http client")
    }

    /// Fetches one page, applying the full retry policy. The idempotency id is generated once
    /// here and reused for every retry of this page.
    pub async fn fetch_page(
        &self,
        account_number: &str,
        from: NaiveDate,
        to: NaiveDate,
        last_item_key: Option<&str>,
    ) -> Result<Report, FnbError> {
        let idempotency_id = uuid::Uuid::new_v4().to_string();
        let url = format!(
            "{}/transaction-history/retrieve/v2/{}",
            self.base_url, account_number
        );
        let mut query = vec![
            ("fromDate", from.format("%Y-%m-%d").to_string()),
            ("toDate", to.format("%Y-%m-%d").to_string()),
        ];
        if let Some(k) = last_item_key {
            query.push(("lastItemKey", k.to_string()));
        }
        let (mut n204, mut nrate, mut nserver) = (0u32, 0u32, 0u32);
        let mut refreshed = false;
        loop {
            let (token, generation) = self.tokens.access_token().await?;
            let request_id = uuid::Uuid::new_v4().to_string();
            let resp = self
                .http
                .get(&url)
                .query(&query)
                .bearer_auth(&token)
                .header("X-Request-ID", &request_id)
                .header("X-Idempotency-ID", &idempotency_id)
                .header("Accept", "application/json")
                .send()
                .await;
            let resp = match resp {
                Ok(r) => r,
                Err(_) => {
                    nserver += 1;
                    if nserver >= self.retry.max_server_attempts {
                        return Err(FnbError::Network);
                    }
                    tokio::time::sleep(self.retry.delay(nserver)).await;
                    continue;
                }
            };
            let status = resp.status();
            tracing::debug!(status = status.as_u16(), account = %mask_account(account_number), "fnb page response");
            match status {
                StatusCode::OK => {
                    let bytes = resp.bytes().await.map_err(|_| FnbError::Network)?;
                    if bytes.iter().all(|b| b.is_ascii_whitespace()) {
                        return Ok(Report::default());
                    }
                    return serde_json::from_slice(&bytes).map_err(|e| {
                        FnbError::BadResponse(format!("json: {}", e.classify() as u8))
                    });
                }
                StatusCode::NO_CONTENT => {
                    n204 += 1;
                    if n204 >= self.retry.max_204_attempts {
                        return Err(FnbError::StillProcessing);
                    }
                    tokio::time::sleep(self.retry.delay(n204)).await;
                }
                StatusCode::UNAUTHORIZED => {
                    if refreshed {
                        return Err(FnbError::ReauthRequired("401_after_refresh".into()));
                    }
                    refreshed = true;
                    self.tokens.refresh_after_401(generation).await?;
                }
                StatusCode::TOO_MANY_REQUESTS | StatusCode::LOCKED => {
                    nrate += 1;
                    let retry_after = resp
                        .headers()
                        .get("Retry-After")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.trim().parse::<u64>().ok());
                    if nrate >= self.retry.max_rate_limit_attempts {
                        return Err(FnbError::RateLimited {
                            status: status.as_u16(),
                            retry_after_secs: retry_after,
                        });
                    }
                    let d = retry_after
                        .map(Duration::from_secs)
                        .unwrap_or_else(|| self.retry.delay(nrate))
                        .min(self.retry.max_delay);
                    tokio::time::sleep(d).await;
                }
                StatusCode::FORBIDDEN => return Err(FnbError::ConsentRevoked),
                s if s.is_server_error() => {
                    nserver += 1;
                    if nserver >= self.retry.max_server_attempts {
                        return Err(FnbError::Server(s.as_u16()));
                    }
                    tokio::time::sleep(self.retry.delay(nserver)).await;
                }
                s => return Err(FnbError::Client(s.as_u16())),
            }
        }
    }

    /// Fetches every page of a window. Fails (so the caller does not advance its watermark)
    /// unless the last page is reached.
    pub async fn fetch_window(
        &self,
        account_number: &str,
        from: NaiveDate,
        to: NaiveDate,
    ) -> Result<Vec<Entry>, FnbError> {
        let mut out = Vec::new();
        let mut key: Option<String> = None;
        for _ in 0..self.max_pages {
            let r = self
                .fetch_page(account_number, from, to, key.as_deref())
                .await?;
            out.extend(r.entry);
            let p = r
                .group_header
                .and_then(|g| g.pagination)
                .unwrap_or_default();
            // A missing indicator is treated as the last page (single-page responses).
            if p.last_page_indicator.unwrap_or(true) {
                return Ok(out);
            }
            match p.last_item_key {
                Some(k) if Some(&k) != key.as_ref() && !k.is_empty() => key = Some(k),
                _ => {
                    return Err(FnbError::Pagination(
                        "missing or repeated lastItemKey".into(),
                    ))
                }
            }
        }
        Err(FnbError::Pagination("too many pages".into()))
    }
}

/// A source of bank entries for one account: the real FNB client or the sandbox mock feed.
#[async_trait]
pub trait HistorySource: Send + Sync {
    async fn fetch_window(&self, from: NaiveDate, to: NaiveDate) -> Result<Vec<Entry>, FnbError>;
    fn simulated(&self) -> bool;
}

/// Binds an [`FnbClient`] to one account number.
pub struct FnbAccountSource {
    pub client: FnbClient,
    pub account_number: String,
}

#[async_trait]
impl HistorySource for FnbAccountSource {
    async fn fetch_window(&self, from: NaiveDate, to: NaiveDate) -> Result<Vec<Entry>, FnbError> {
        self.client
            .fetch_window(&self.account_number, from, to)
            .await
    }
    fn simulated(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks() {
        assert_eq!(mask_account("62001231234"), "****1234");
        assert_eq!(mask_account("12"), "****12");
    }

    #[test]
    fn classes_are_stable() {
        assert_eq!(FnbError::ConsentRevoked.class(), "consent_revoked");
        assert_eq!(
            FnbError::RateLimited {
                status: 423,
                retry_after_secs: None
            }
            .class(),
            "rate_limited"
        );
    }
}
