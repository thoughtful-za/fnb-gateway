//! AWS-backed adapters: Secrets Manager (FNB credentials, tokens, webhook keys), SNS alerts,
//! and the real FNB source factory.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use fnb_client::token::OAuthConfig;
use fnb_client::{
    ClientAuth, FnbAccountSource, FnbClient, FnbError, HistorySource, RetryPolicy, TokenManager,
    TokenPersistence, TokenSet,
};
use gateway_store::Account;
use serde::Deserialize;
use tokio::sync::Mutex;

use crate::admin::FnbSourceFactory;
use crate::config::Config;
use crate::dispatcher::{Alerter, SecretSource};
use crate::sources::RefusedSource;

pub struct AwsSecrets {
    pub c: aws_sdk_secretsmanager::Client,
    cache: Mutex<HashMap<String, String>>,
}

impl AwsSecrets {
    pub fn new(c: aws_sdk_secretsmanager::Client) -> Self {
        Self {
            c,
            cache: Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait]
impl SecretSource for AwsSecrets {
    async fn get_string(&self, id: &str) -> anyhow::Result<String> {
        if let Some(v) = self.cache.lock().await.get(id) {
            return Ok(v.clone());
        }
        let r = self.c.get_secret_value().secret_id(id).send().await?;
        let v = r
            .secret_string()
            .ok_or_else(|| anyhow::anyhow!("secret has no string value"))?
            .to_string();
        self.cache.lock().await.insert(id.to_string(), v.clone());
        Ok(v)
    }
}

pub struct SnsAlerter {
    pub c: aws_sdk_sns::Client,
    pub topic: Option<String>,
}

#[async_trait]
impl Alerter for SnsAlerter {
    async fn alert(&self, subject: &str, message: &str) {
        tracing::warn!(subject, message, "ALERT");
        if let Some(t) = &self.topic {
            let _ = self
                .c
                .publish()
                .topic_arn(t)
                .subject(subject)
                .message(message)
                .send()
                .await;
        }
    }
}

/// Token pair persisted in Secrets Manager (`fnb-gateway/<stage>/fnb-tokens`).
pub struct SecretsTokens {
    pub c: aws_sdk_secretsmanager::Client,
    pub secret_id: String,
}

#[async_trait]
impl TokenPersistence for SecretsTokens {
    async fn load(&self) -> Result<Option<TokenSet>, FnbError> {
        let r = self
            .c
            .get_secret_value()
            .secret_id(&self.secret_id)
            .send()
            .await
            .map_err(|_| FnbError::NotConfigured("token_secret_unreadable".into()))?;
        Ok(r.secret_string()
            .and_then(|s| serde_json::from_str::<TokenSet>(s).ok()))
    }
    async fn save(&self, t: &TokenSet) -> Result<(), FnbError> {
        let body =
            serde_json::to_string(t).map_err(|_| FnbError::BadResponse("token encode".into()))?;
        self.c
            .put_secret_value()
            .secret_id(&self.secret_id)
            .secret_string(body)
            .send()
            .await
            .map_err(|_| FnbError::NotConfigured("token_secret_unwritable".into()))?;
        Ok(())
    }
}

/// Shape of `fnb-gateway/fnb-credentials`. Placeholder until RMB issues sandbox credentials.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct FnbCredentials {
    #[serde(default)]
    client_id: String,
    #[serde(default)]
    client_secret: String,
    #[serde(default)]
    client_auth: ClientAuth,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    token_url: Option<String>,
    /// gateway accountId -> full FNB account number. Only ever held in Secrets Manager.
    #[serde(default)]
    accounts: HashMap<String, String>,
}

type Built = (FnbClient, HashMap<String, String>);

pub struct AwsFnbFactory {
    pub cfg: Config,
    pub secrets: aws_sdk_secretsmanager::Client,
    client: Mutex<Option<Built>>,
}

impl AwsFnbFactory {
    pub fn new(cfg: Config, secrets: aws_sdk_secretsmanager::Client) -> Self {
        Self {
            cfg,
            secrets,
            client: Mutex::new(None),
        }
    }

    async fn build(&self) -> Result<Built, FnbError> {
        if !self.cfg.fnb_live_calls_enabled {
            return Err(FnbError::NotConfigured("fnb_live_calls_disabled".into()));
        }
        let raw = self
            .secrets
            .get_secret_value()
            .secret_id(&self.cfg.fnb_credentials_secret)
            .send()
            .await
            .map_err(|_| FnbError::NotConfigured("fnb_credentials_unreadable".into()))?;
        let creds: FnbCredentials = raw
            .secret_string()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();
        if creds.client_id.is_empty() || creds.client_secret.is_empty() {
            return Err(FnbError::NotConfigured("fnb_credentials_pending".into()));
        }
        // Bank endpoints come from the credentials secret or deploy-time config, never the repo.
        let token_url = creds
            .token_url
            .clone()
            .unwrap_or_else(|| self.cfg.fnb_token_url.clone());
        let base = creds
            .base_url
            .clone()
            .unwrap_or_else(|| self.cfg.fnb_base_url.clone());
        if token_url.is_empty() || base.is_empty() {
            return Err(FnbError::NotConfigured("fnb_endpoints_pending".into()));
        }
        let http = FnbClient::default_http();
        let tokens = TokenManager::new(
            http.clone(),
            OAuthConfig {
                token_url,
                client_id: creds.client_id,
                client_secret: creds.client_secret,
                auth: creds.client_auth,
                refresh_margin: chrono::Duration::seconds(120),
            },
            Arc::new(SecretsTokens {
                c: self.secrets.clone(),
                secret_id: self.cfg.fnb_tokens_secret.clone(),
            }),
        );
        Ok((
            FnbClient::new(http, &base, Arc::new(tokens), RetryPolicy::default()),
            creds.accounts,
        ))
    }
}

#[async_trait]
impl FnbSourceFactory for AwsFnbFactory {
    async fn source_for(&self, a: &Account) -> Box<dyn HistorySource> {
        let mut g = self.client.lock().await;
        if g.is_none() {
            match self.build().await {
                Ok(x) => *g = Some(x),
                Err(e) => return Box::new(RefusedSource(e)),
            }
        }
        let Some((client, accounts)) = g.as_ref() else {
            return Box::new(RefusedSource(FnbError::NotConfigured("fnb_client".into())));
        };
        match accounts.get(&a.account_id) {
            Some(n) => Box::new(FnbAccountSource {
                client: client.clone(),
                account_number: n.clone(),
            }),
            None => Box::new(RefusedSource(FnbError::NotConfigured(
                "account_number_missing".into(),
            ))),
        }
    }
}
