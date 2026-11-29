//! Webhook dispatcher: copies in-scope events from the log into per-consumer deliveries, then
//! sends due deliveries. One event per POST, at most 256 KB, HMAC-SHA256 signed. The same
//! `eventId` and the same body are used on every retry. Retries use capped exponential backoff
//! for 24 hours, then the delivery is dead-lettered and an alert is raised.
//!
//! Effective mode is the stricter of the stage setting (`WEBHOOK_DELIVERY`) and the consumer's
//! own mode: `disabled` creates nothing, `dry_run` builds and signs but never sends.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use gateway_core::events::{StoredEvent, MAX_EVENT_BYTES};
use gateway_core::sync::backoff_seconds;
use gateway_core::webhook::{
    sign, HEADER_EVENT_ID, HEADER_KEY_ID, HEADER_SIGNATURE, HEADER_TIMESTAMP,
};
use gateway_store::{Consumer, Delivery, DeliveryStatus, Store, WebhookMode};
use serde::Serialize;

pub const RETRY_WINDOW_SECS: i64 = 24 * 3600;

#[async_trait]
pub trait SecretSource: Send + Sync {
    async fn get_string(&self, id: &str) -> anyhow::Result<String>;
}

#[async_trait]
pub trait Sender: Send + Sync {
    /// Returns the HTTP status, or an error string for transport failures.
    async fn post(
        &self,
        url: &str,
        headers: &[(&str, String)],
        body: Vec<u8>,
    ) -> Result<u16, String>;
}

#[async_trait]
pub trait Alerter: Send + Sync {
    async fn alert(&self, subject: &str, message: &str);
}

pub struct NoAlerts;
#[async_trait]
impl Alerter for NoAlerts {
    async fn alert(&self, subject: &str, message: &str) {
        tracing::warn!(subject, message, "alert");
    }
}

pub struct HttpSender(pub reqwest::Client);

impl HttpSender {
    pub fn new() -> Self {
        Self(
            reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .user_agent("fnb-gateway-webhooks/1")
                .build()
                .expect("http client"),
        )
    }
}

impl Default for HttpSender {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Sender for HttpSender {
    async fn post(
        &self,
        url: &str,
        headers: &[(&str, String)],
        body: Vec<u8>,
    ) -> Result<u16, String> {
        let mut r = self
            .0
            .post(url)
            .header("Content-Type", "application/json")
            .body(body);
        for (k, v) in headers {
            r = r.header(*k, v);
        }
        r.send().await.map(|x| x.status().as_u16()).map_err(|e| {
            if e.is_timeout() {
                "timeout".to_string()
            } else {
                "transport_error".to_string()
            }
        })
    }
}

fn rank(m: WebhookMode) -> u8 {
    match m {
        WebhookMode::Disabled => 0,
        WebhookMode::DryRun => 1,
        WebhookMode::Live => 2,
    }
}

pub fn effective_mode(global: WebhookMode, consumer: WebhookMode) -> WebhookMode {
    if rank(global) <= rank(consumer) {
        global
    } else {
        consumer
    }
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchReport {
    pub consumers: usize,
    pub queued: usize,
    pub delivered: usize,
    pub dry_run: usize,
    pub retried: usize,
    pub dead: usize,
    pub modes: HashMap<String, String>,
}

pub struct Dispatcher {
    pub store: Arc<dyn Store>,
    pub secrets: Arc<dyn SecretSource>,
    pub sender: Arc<dyn Sender>,
    pub alerter: Arc<dyn Alerter>,
    pub global_mode: WebhookMode,
}

impl Dispatcher {
    pub async fn run_once(&self, now: DateTime<Utc>) -> anyhow::Result<DispatchReport> {
        let mut rep = DispatchReport::default();
        for c in self.store.list_consumers().await? {
            let Some(wh) = c.webhook.clone() else {
                continue;
            };
            let mode = effective_mode(self.global_mode, wh.mode);
            rep.modes.insert(c.consumer_id.clone(), format!("{mode:?}"));
            if mode == WebhookMode::Disabled {
                continue;
            }
            rep.consumers += 1;
            self.enqueue(&c, now, &mut rep).await?;
            self.deliver(&c, mode, now, &mut rep).await?;
        }
        Ok(rep)
    }

    async fn enqueue(
        &self,
        c: &Consumer,
        now: DateTime<Utc>,
        rep: &mut DispatchReport,
    ) -> anyhow::Result<()> {
        let mut cursor = self.store.get_dispatch_cursor(&c.consumer_id).await?;
        loop {
            let batch = self.store.events_after(cursor, 500).await?;
            if batch.is_empty() {
                break;
            }
            for e in &batch {
                if c.may_see(&e.account_id) {
                    let d = Delivery {
                        consumer_id: c.consumer_id.clone(),
                        event_id: e.event_id.clone(),
                        seq: e.seq,
                        status: DeliveryStatus::Pending,
                        attempts: 0,
                        next_attempt_at: now.timestamp(),
                        created_at: now.timestamp(),
                        last_error: None,
                        last_status: None,
                    };
                    if self.store.create_delivery(&d).await? {
                        rep.queued += 1;
                    }
                }
                cursor = e.seq;
            }
            self.store
                .put_dispatch_cursor(&c.consumer_id, cursor)
                .await?;
            if batch.len() < 500 {
                break;
            }
        }
        Ok(())
    }

    async fn deliver(
        &self,
        c: &Consumer,
        mode: WebhookMode,
        now: DateTime<Utc>,
        rep: &mut DispatchReport,
    ) -> anyhow::Result<()> {
        let Some(wh) = &c.webhook else { return Ok(()) };
        let due = self
            .store
            .due_deliveries(&c.consumer_id, now.timestamp(), 100)
            .await?;
        if due.is_empty() {
            return Ok(());
        }
        let key = self.secrets.get_string(&wh.secret_id).await?;
        for mut d in due {
            let ev: Option<StoredEvent> = self
                .store
                .events_after(d.seq.saturating_sub(1), 1)
                .await?
                .into_iter()
                .find(|e| e.seq == d.seq);
            let Some(ev) = ev else {
                d.status = DeliveryStatus::Dead;
                d.last_error = Some("event_expired".into());
                self.store.put_delivery(&d).await?;
                rep.dead += 1;
                continue;
            };
            let body = ev.body_bytes();
            if body.len() > MAX_EVENT_BYTES {
                d.status = DeliveryStatus::Dead;
                d.last_error = Some("too_large".into());
                self.store.put_delivery(&d).await?;
                self.alerter
                    .alert(
                        "fnb-gateway webhook dead letter",
                        &format!("event {} too large for {}", d.event_id, c.consumer_id),
                    )
                    .await;
                rep.dead += 1;
                continue;
            }
            let ts = now.timestamp();
            let sig = sign(key.as_bytes(), ts, &body);
            d.attempts += 1;
            if mode == WebhookMode::DryRun {
                d.status = DeliveryStatus::DryRun;
                d.last_error = None;
                d.last_status = None;
                tracing::info!(consumer = %c.consumer_id, event_id = %d.event_id, bytes = body.len(), "dry_run: signed, not sent");
                self.store.put_delivery(&d).await?;
                rep.dry_run += 1;
                continue;
            }
            let headers = [
                (HEADER_TIMESTAMP, ts.to_string()),
                (HEADER_KEY_ID, wh.key_id.clone()),
                (HEADER_SIGNATURE, sig),
                (HEADER_EVENT_ID, d.event_id.clone()),
            ];
            match self.sender.post(&wh.url, &headers, body).await {
                Ok(s) if (200..300).contains(&s) => {
                    d.status = DeliveryStatus::Delivered;
                    d.last_status = Some(s);
                    d.last_error = None;
                    rep.delivered += 1;
                }
                res => {
                    let (status, err) = match res {
                        Ok(s) => (Some(s), format!("http_{s}")),
                        Err(e) => (None, e),
                    };
                    d.last_status = status;
                    d.last_error = Some(err);
                    if now.timestamp() - d.created_at >= RETRY_WINDOW_SECS {
                        d.status = DeliveryStatus::Dead;
                        rep.dead += 1;
                        self.alerter
                            .alert(
                                "fnb-gateway webhook dead letter",
                                &format!(
                                    "event {} to {} failed for 24h",
                                    d.event_id, c.consumer_id
                                ),
                            )
                            .await;
                    } else {
                        d.next_attempt_at =
                            now.timestamp() + backoff_seconds(d.attempts, 30, 3600) as i64;
                        rep.retried += 1;
                    }
                }
            }
            self.store.put_delivery(&d).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mode_is_the_stricter_one() {
        use WebhookMode::*;
        assert_eq!(effective_mode(Live, DryRun), DryRun);
        assert_eq!(effective_mode(DryRun, Live), DryRun);
        assert_eq!(effective_mode(Disabled, Live), Disabled);
        assert_eq!(effective_mode(Live, Live), Live);
    }
}
