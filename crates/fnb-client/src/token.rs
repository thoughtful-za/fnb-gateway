//! OAuth 2.0 token handling for FNB (authorisation-code grant, then refresh).
//!
//! Refresh is single-flight: callers hold the generation number of the token they used; on
//! 401 only the first caller for that generation refreshes, the others reuse its result. This
//! matters if FNB rotates refresh tokens (not documented by the bank): two racing refreshes could
//! burn the token. Across Lambda invocations the poller lease provides the same guarantee.
//! New tokens are persisted before they are used.
//!
//! The exact token request format is not fully documented by the bank ("JWT signed tokens").
//! `ClientAuth` makes it configurable; `Basic` and `Post` follow RFC 6749.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::FnbError;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TokenSet {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub obtained_at: DateTime<Utc>,
}

impl fmt::Debug for TokenSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenSet")
            .field("access_token", &"<redacted>")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ClientAuth {
    /// HTTP Basic with client id and secret (RFC 6749 §2.3.1).
    #[default]
    Basic,
    /// client_id and client_secret in the form body.
    Post,
}

#[async_trait]
pub trait TokenPersistence: Send + Sync {
    async fn load(&self) -> Result<Option<TokenSet>, FnbError>;
    async fn save(&self, t: &TokenSet) -> Result<(), FnbError>;
}

#[derive(Clone)]
pub struct OAuthConfig {
    pub token_url: String,
    pub client_id: String,
    pub client_secret: String,
    pub auth: ClientAuth,
    /// Refresh proactively when the token expires within this margin.
    pub refresh_margin: Duration,
}

impl fmt::Debug for OAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OAuthConfig")
            .field("token_url", &self.token_url)
            .field("client_id", &"<redacted>")
            .field("client_secret", &"<redacted>")
            .field("auth", &self.auth)
            .finish()
    }
}

struct Inner {
    current: Option<TokenSet>,
    generation: u64,
    loaded: bool,
}

pub struct TokenManager {
    http: reqwest::Client,
    cfg: OAuthConfig,
    store: Arc<dyn TokenPersistence>,
    inner: Mutex<Inner>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    refresh_token: Option<String>,
    expires_in: Option<i64>,
}

impl TokenManager {
    pub fn new(http: reqwest::Client, cfg: OAuthConfig, store: Arc<dyn TokenPersistence>) -> Self {
        Self {
            http,
            cfg,
            store,
            inner: Mutex::new(Inner {
                current: None,
                generation: 0,
                loaded: false,
            }),
        }
    }

    /// Returns a usable access token and its generation.
    pub async fn access_token(&self) -> Result<(String, u64), FnbError> {
        let mut g = self.inner.lock().await;
        if !g.loaded {
            g.current = self.store.load().await?;
            g.loaded = true;
        }
        let Some(cur) = g.current.clone() else {
            return Err(FnbError::ReauthRequired("no_tokens".into()));
        };
        let near_expiry = cur
            .expires_at
            .map(|e| e - self.cfg.refresh_margin <= Utc::now())
            .unwrap_or(false);
        if near_expiry {
            self.refresh_locked(&mut g).await?;
        }
        let t = g
            .current
            .as_ref()
            .map(|t| t.access_token.clone())
            .unwrap_or_default();
        Ok((t, g.generation))
    }

    /// Called after a 401 with the generation of the token that was rejected. Only refreshes
    /// if nobody else has refreshed since (single flight).
    pub async fn refresh_after_401(&self, seen_generation: u64) -> Result<(), FnbError> {
        let mut g = self.inner.lock().await;
        if g.generation != seen_generation {
            return Ok(());
        }
        self.refresh_locked(&mut g).await
    }

    async fn refresh_locked(&self, g: &mut Inner) -> Result<(), FnbError> {
        let refresh = g
            .current
            .as_ref()
            .and_then(|t| t.refresh_token.clone())
            .ok_or_else(|| FnbError::ReauthRequired("no_refresh_token".into()))?;
        let mut form: Vec<(&str, String)> = vec![
            ("grant_type", "refresh_token".into()),
            ("refresh_token", refresh),
        ];
        let mut req = self.http.post(&self.cfg.token_url);
        match self.cfg.auth {
            ClientAuth::Basic => {
                req = req.basic_auth(&self.cfg.client_id, Some(&self.cfg.client_secret));
            }
            ClientAuth::Post => {
                form.push(("client_id", self.cfg.client_id.clone()));
                form.push(("client_secret", self.cfg.client_secret.clone()));
            }
        }
        let resp = req
            .form(&form)
            .send()
            .await
            .map_err(|_| FnbError::Network)?;
        let status = resp.status();
        if status.is_success() {
            let tr: TokenResponse = resp
                .json()
                .await
                .map_err(|_| FnbError::BadResponse("token json".into()))?;
            let now = Utc::now();
            let new = TokenSet {
                access_token: tr.access_token,
                // Keep the old refresh token if the server does not rotate it.
                refresh_token: tr
                    .refresh_token
                    .or_else(|| g.current.as_ref().and_then(|t| t.refresh_token.clone())),
                expires_at: tr.expires_in.map(|s| now + Duration::seconds(s)),
                obtained_at: now,
            };
            self.store.save(&new).await?;
            g.current = Some(new);
            g.generation += 1;
            Ok(())
        } else if status.as_u16() == 400 || status.as_u16() == 401 {
            // invalid_grant or rejected client: a human has to redo the subscribe flow.
            Err(FnbError::ReauthRequired(format!(
                "refresh_rejected_{}",
                status.as_u16()
            )))
        } else if status.as_u16() == 429 || status.as_u16() == 423 {
            Err(FnbError::RateLimited {
                status: status.as_u16(),
                retry_after_secs: None,
            })
        } else if status.is_server_error() {
            Err(FnbError::Server(status.as_u16()))
        } else {
            Err(FnbError::Client(status.as_u16()))
        }
    }
}
