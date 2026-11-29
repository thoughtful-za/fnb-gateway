//! Event envelopes. The same JSON is delivered by webhook (one event per POST) and returned by
//! `GET /v1/events`. `eventId` is stable and reused on every retry.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::time::rfc3339;

pub const MAX_EVENT_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventType {
    #[serde(rename = "transaction.created")]
    TransactionCreated,
    #[serde(rename = "transaction.reversed_suspected")]
    TransactionReversedSuspected,
    #[serde(rename = "transaction.observed_changed")]
    TransactionObservedChanged,
    #[serde(rename = "sync.status")]
    SyncStatus,
}

impl EventType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TransactionCreated => "transaction.created",
            Self::TransactionReversedSuspected => "transaction.reversed_suspected",
            Self::TransactionObservedChanged => "transaction.observed_changed",
            Self::SyncStatus => "sync.status",
        }
    }
}

/// A stored event. `seq` is a monotonic sequence assigned by the single writer (the poller,
/// which holds a lease), used as the `GET /v1/events?after=` cursor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredEvent {
    pub seq: u64,
    pub event_id: String,
    pub event_type: EventType,
    pub occurred_at: String,
    pub account_id: String,
    pub simulated: bool,
    /// Type-specific fields merged into the envelope.
    pub data: Map<String, Value>,
}

impl StoredEvent {
    pub fn new(
        seq: u64,
        event_id: String,
        event_type: EventType,
        at: DateTime<Utc>,
        account_id: &str,
        simulated: bool,
        data: Value,
    ) -> Self {
        let data = match data {
            Value::Object(m) => m,
            other => {
                let mut m = Map::new();
                m.insert("data".into(), other);
                m
            }
        };
        Self {
            seq,
            event_id,
            event_type,
            occurred_at: rfc3339(at),
            account_id: account_id.to_string(),
            simulated,
            data,
        }
    }

    /// The wire envelope.
    pub fn envelope(&self) -> Value {
        let mut m = Map::new();
        m.insert("eventId".into(), json!(self.event_id));
        m.insert("type".into(), json!(self.event_type.as_str()));
        m.insert("occurredAt".into(), json!(self.occurred_at));
        m.insert("accountId".into(), json!(self.account_id));
        m.insert("simulated".into(), json!(self.simulated));
        m.insert("apiVersion".into(), json!("v1"));
        for (k, v) in &self.data {
            m.insert(k.clone(), v.clone());
        }
        Value::Object(m)
    }

    pub fn body_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&self.envelope()).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_shape() {
        let e = StoredEvent::new(
            3,
            "ev_1".into(),
            EventType::TransactionCreated,
            Utc::now(),
            "acc_1",
            true,
            json!({"transaction": {"id": "gt_1"}, "backfill": false, "lateArrival": false}),
        );
        let v = e.envelope();
        assert_eq!(v["type"], "transaction.created");
        assert_eq!(v["eventId"], "ev_1");
        assert_eq!(v["transaction"]["id"], "gt_1");
        assert_eq!(v["backfill"], false);
        assert!(v.get("seq").is_none());
    }
}
