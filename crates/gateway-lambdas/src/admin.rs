//! Poller entry logic: the scheduled poll of every account, plus operator actions invoked
//! directly on the poller Lambda (never exposed through the consumer API):
//!
//! - `{"action":"seed"}`: create or update the configured consumers and, in sandbox, the
//!   labelled mock account.
//! - `{"action":"mock_replay","step":1}`: set the mock scenario step (anchored on today) and
//!   poll the mock account immediately. Refused outside sandbox.
//! - `{"action":"set_webhook_mode","consumerId":"c3","mode":"live|dry_run|disabled"}`
//! - `{"action":"status"}`
//!
//! Everything runs under the poller lease, so the poller stays the single event writer.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use fnb_client::{FnbError, HistorySource};
use gateway_core::ids::new_account_id;
use gateway_core::mock::MOCK_LABEL;
use gateway_core::time::{fmt_date, jhb_today, rfc3339};
use gateway_store::{
    Account, AccountSource, Consumer, MockState, Store, WebhookConfig, WebhookMode,
};
use serde_json::{json, Value};

use crate::config::{parse_mode, Config};
use crate::sources::{MockSource, RefusedSource};
use crate::syncer::{Syncer, POLLER_LEASE};

/// Builds the history source for a real FNB account (AWS-backed in production).
#[async_trait]
pub trait FnbSourceFactory: Send + Sync {
    async fn source_for(&self, account: &Account) -> Box<dyn HistorySource>;
}

/// Used where FNB is not configured: every FNB account reports `not_configured`.
pub struct NoFnb;
#[async_trait]
impl FnbSourceFactory for NoFnb {
    async fn source_for(&self, _: &Account) -> Box<dyn HistorySource> {
        Box::new(RefusedSource(FnbError::NotConfigured(
            "fnb_credentials_pending".into(),
        )))
    }
}

pub struct Poller {
    pub store: Arc<dyn Store>,
    pub cfg: Config,
    pub fnb: Arc<dyn FnbSourceFactory>,
}

impl Poller {
    fn syncer(&self) -> Syncer {
        Syncer {
            store: self.store.clone(),
            cfg: self.cfg.clone(),
        }
    }

    async fn source(&self, a: &Account) -> Box<dyn HistorySource> {
        match a.source {
            AccountSource::Mock if self.cfg.mock_allowed() => Box::new(MockSource {
                store: self.store.clone(),
                account_id: a.account_id.clone(),
            }),
            AccountSource::Mock => Box::new(RefusedSource(FnbError::NotConfigured(
                "mock_feed_forbidden".into(),
            ))),
            AccountSource::Fnb => self.fnb.source_for(a).await,
        }
    }

    pub async fn handle(
        &self,
        event: Value,
        now: DateTime<Utc>,
        owner: &str,
    ) -> anyhow::Result<Value> {
        if !self
            .store
            .acquire_lease(POLLER_LEASE, owner, now.timestamp(), 240)
            .await?
        {
            return Ok(json!({"skipped": "lease_held"}));
        }
        let r = self.handle_locked(event, now).await;
        self.store.release_lease(POLLER_LEASE, owner).await?;
        r
    }

    async fn handle_locked(&self, event: Value, now: DateTime<Utc>) -> anyhow::Result<Value> {
        match event.get("action").and_then(Value::as_str) {
            None | Some("poll") => self.poll_all(now, false).await,
            Some("seed") => self.seed(now).await,
            Some("mock_replay") => self.mock_replay(&event, now).await,
            Some("set_webhook_mode") => self.set_webhook_mode(&event).await,
            Some("status") => {
                let mut out = Vec::new();
                for a in self.store.list_accounts().await? {
                    out.push(
                        json!({"account": a, "sync": self.store.get_sync(&a.account_id).await?}),
                    );
                }
                let consumers: Vec<Value> = self
                    .store
                    .list_consumers()
                    .await?
                    .into_iter()
                    .map(|c| json!({"consumerId": c.consumer_id, "principals": c.principals.len(), "accounts": c.allowed_account_ids, "webhookMode": c.webhook.map(|w| w.mode)}))
                    .collect();
                Ok(
                    json!({"stage": self.cfg.stage, "mockAllowed": self.cfg.mock_allowed(), "accounts": out, "consumers": consumers}),
                )
            }
            Some(other) => anyhow::bail!("unknown action {other}"),
        }
    }

    pub async fn poll_all(&self, now: DateTime<Utc>, force: bool) -> anyhow::Result<Value> {
        let s = self.syncer();
        let mut out = Vec::new();
        for a in self
            .store
            .list_accounts()
            .await?
            .into_iter()
            .filter(|a| a.enabled)
        {
            let src = self.source(&a).await;
            match s.sync_account(&a, src.as_ref(), now, force).await {
                Ok(o) => out.push(serde_json::to_value(o)?),
                Err(e) => {
                    tracing::error!(account = %a.account_id, error = %e, "sync pass failed");
                    out.push(json!({"accountId": a.account_id, "error": "internal"}));
                }
            }
        }
        Ok(json!({"passes": out}))
    }

    async fn mock_account(&self) -> anyhow::Result<Option<Account>> {
        Ok(self
            .store
            .list_accounts()
            .await?
            .into_iter()
            .find(|a| a.source == AccountSource::Mock))
    }

    pub async fn seed(&self, now: DateTime<Utc>) -> anyhow::Result<Value> {
        let mut mock_id = None;
        if self.cfg.mock_allowed() {
            let a = match self.mock_account().await? {
                Some(a) => a,
                None => {
                    let a = Account {
                        account_id: new_account_id(),
                        label: MOCK_LABEL.into(),
                        masked_number: "MOCK".into(),
                        currency: "ZAR".into(),
                        business_id: "thought".into(),
                        source: AccountSource::Mock,
                        simulated: true,
                        enabled: true,
                        history_starts_at: None,
                        created_at: rfc3339(now),
                    };
                    self.store.put_account(&a).await?;
                    a
                }
            };
            mock_id = Some(a.account_id);
        }
        let existing = self.store.list_consumers().await?;
        let find = |id: &str| existing.iter().find(|c| c.consumer_id == id).cloned();
        let merge = |mut v: Vec<String>, add: &Option<String>| {
            if let Some(a) = add {
                if !v.contains(a) {
                    v.push(a.clone());
                }
            }
            v
        };
        let c3_prev = find("c3");
        let c3 = Consumer {
            consumer_id: "c3".into(),
            principals: self.cfg.c3_principals.clone(),
            allowed_account_ids: merge(
                c3_prev
                    .as_ref()
                    .map(|c| c.allowed_account_ids.clone())
                    .unwrap_or_default(),
                &mock_id,
            ),
            webhook: if self.cfg.c3_webhook_secret_id.is_empty()
                || self.cfg.c3_webhook_url.is_empty()
            {
                None
            } else {
                Some(WebhookConfig {
                    url: self.cfg.c3_webhook_url.clone(),
                    secret_id: self.cfg.c3_webhook_secret_id.clone(),
                    key_id: self.cfg.c3_webhook_key_id.clone(),
                    // Keep an operator's later choice; default is dry run.
                    mode: c3_prev
                        .as_ref()
                        .and_then(|c| c.webhook.as_ref())
                        .map(|w| w.mode)
                        .unwrap_or(WebhookMode::DryRun),
                })
            },
            description: "ChingChing.Club (thoughtful-za/c3)".into(),
        };
        self.store.put_consumer(&c3).await?;
        if !self.cfg.smoke_principals.is_empty() {
            let prev = find("smoke");
            let smoke = Consumer {
                consumer_id: "smoke".into(),
                principals: self.cfg.smoke_principals.clone(),
                allowed_account_ids: merge(
                    prev.map(|c| c.allowed_account_ids).unwrap_or_default(),
                    &mock_id,
                ),
                webhook: None,
                description: "Deploy smoke tests (sandbox)".into(),
            };
            self.store.put_consumer(&smoke).await?;
        }
        Ok(
            json!({"mockAccountId": mock_id, "consumers": ["c3", "smoke"], "c3Principals": self.cfg.c3_principals.len()}),
        )
    }

    async fn mock_replay(&self, ev: &Value, now: DateTime<Utc>) -> anyhow::Result<Value> {
        if !self.cfg.mock_allowed() {
            anyhow::bail!("mock feed is disabled in this stage");
        }
        let a = self
            .mock_account()
            .await?
            .ok_or_else(|| anyhow::anyhow!("no mock account; run seed"))?;
        let step = ev.get("step").and_then(Value::as_u64).unwrap_or(1) as u32;
        let prev = self.store.get_mock_state(&a.account_id).await?;
        let anchor = ev
            .get("anchorDate")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| prev.as_ref().map(|p| p.anchor_date.clone()))
            .unwrap_or_else(|| fmt_date(jhb_today(now)));
        let m = MockState {
            account_id: a.account_id.clone(),
            scenario: ev
                .get("scenario")
                .and_then(Value::as_str)
                .unwrap_or("basic")
                .into(),
            anchor_date: anchor,
            step,
            page_size: ev.get("pageSize").and_then(Value::as_u64).unwrap_or(3) as usize,
        };
        self.store.put_mock_state(&m).await?;
        let src = self.source(&a).await;
        let o = self
            .syncer()
            .sync_account(&a, src.as_ref(), now, true)
            .await?;
        Ok(json!({"mock": m, "pass": o}))
    }

    async fn set_webhook_mode(&self, ev: &Value) -> anyhow::Result<Value> {
        let id = ev.get("consumerId").and_then(Value::as_str).unwrap_or("");
        let mode = parse_mode(ev.get("mode").and_then(Value::as_str).unwrap_or("disabled"));
        let mut c = self
            .store
            .list_consumers()
            .await?
            .into_iter()
            .find(|c| c.consumer_id == id)
            .ok_or_else(|| anyhow::anyhow!("unknown consumer"))?;
        let w = c
            .webhook
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("consumer has no webhook"))?;
        w.mode = mode;
        self.store.put_consumer(&c).await?;
        Ok(
            json!({"consumerId": id, "mode": mode, "note": "the stage WEBHOOK_DELIVERY setting still caps this"}),
        )
    }
}
