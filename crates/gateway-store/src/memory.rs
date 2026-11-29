//! In-memory [`Store`] with the same semantics as DynamoDB. Used by tests and contract tests.

use std::collections::{BTreeMap, HashMap};

use async_trait::async_trait;
use gateway_core::dedupe::dedupe_sort_key;
use gateway_core::events::StoredEvent;
use gateway_core::sync::SyncState;
use gateway_core::txn::StoredTxn;
use tokio::sync::Mutex;

use crate::{
    date_sort_key, Account, Consumer, DateField, Delivery, DeliveryStatus, InsertOutcome,
    MockState, PageKey, Store,
};

#[derive(Default)]
struct Data {
    accounts: BTreeMap<String, Account>,
    consumers: BTreeMap<String, Consumer>,
    mock: HashMap<String, MockState>,
    sync: HashMap<String, SyncState>,
    leases: HashMap<String, (String, i64)>,
    counters: HashMap<String, u64>,
    dedupe: HashMap<(String, String), String>,
    txns: HashMap<String, StoredTxn>,
    events: BTreeMap<u64, StoredEvent>,
    cursors: HashMap<String, u64>,
    deliveries: BTreeMap<(String, String), Delivery>,
}

#[derive(Default)]
pub struct MemoryStore {
    d: Mutex<Data>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
    pub async fn txn_count(&self) -> usize {
        self.d.lock().await.txns.len()
    }
    pub async fn all_deliveries(&self) -> Vec<Delivery> {
        self.d.lock().await.deliveries.values().cloned().collect()
    }
}

#[async_trait]
impl Store for MemoryStore {
    async fn list_accounts(&self) -> anyhow::Result<Vec<Account>> {
        Ok(self.d.lock().await.accounts.values().cloned().collect())
    }
    async fn get_account(&self, id: &str) -> anyhow::Result<Option<Account>> {
        Ok(self.d.lock().await.accounts.get(id).cloned())
    }
    async fn put_account(&self, a: &Account) -> anyhow::Result<()> {
        self.d
            .lock()
            .await
            .accounts
            .insert(a.account_id.clone(), a.clone());
        Ok(())
    }
    async fn list_consumers(&self) -> anyhow::Result<Vec<Consumer>> {
        Ok(self.d.lock().await.consumers.values().cloned().collect())
    }
    async fn put_consumer(&self, c: &Consumer) -> anyhow::Result<()> {
        self.d
            .lock()
            .await
            .consumers
            .insert(c.consumer_id.clone(), c.clone());
        Ok(())
    }
    async fn get_mock_state(&self, id: &str) -> anyhow::Result<Option<MockState>> {
        Ok(self.d.lock().await.mock.get(id).cloned())
    }
    async fn put_mock_state(&self, m: &MockState) -> anyhow::Result<()> {
        self.d
            .lock()
            .await
            .mock
            .insert(m.account_id.clone(), m.clone());
        Ok(())
    }
    async fn get_sync(&self, id: &str) -> anyhow::Result<Option<SyncState>> {
        Ok(self.d.lock().await.sync.get(id).cloned())
    }
    async fn put_sync(&self, s: &SyncState) -> anyhow::Result<()> {
        self.d
            .lock()
            .await
            .sync
            .insert(s.account_id.clone(), s.clone());
        Ok(())
    }
    async fn acquire_lease(
        &self,
        name: &str,
        owner: &str,
        now: i64,
        ttl: i64,
    ) -> anyhow::Result<bool> {
        let mut d = self.d.lock().await;
        match d.leases.get(name) {
            Some((o, exp)) if o != owner && *exp > now => Ok(false),
            _ => {
                d.leases
                    .insert(name.to_string(), (owner.to_string(), now + ttl));
                Ok(true)
            }
        }
    }
    async fn release_lease(&self, name: &str, owner: &str) -> anyhow::Result<()> {
        let mut d = self.d.lock().await;
        if d.leases.get(name).map(|(o, _)| o == owner).unwrap_or(false) {
            d.leases.remove(name);
        }
        Ok(())
    }
    async fn next_seq(&self, counter: &str) -> anyhow::Result<u64> {
        let mut d = self.d.lock().await;
        let c = d.counters.entry(counter.to_string()).or_insert(0);
        *c += 1;
        Ok(*c)
    }
    async fn insert_txn(&self, t: &StoredTxn) -> anyhow::Result<InsertOutcome> {
        let mut d = self.d.lock().await;
        let key = (
            t.account_id.clone(),
            dedupe_sort_key(&t.content_hash, t.occ),
        );
        if let Some(existing) = d.dedupe.get(&key) {
            return Ok(InsertOutcome::Exists(existing.clone()));
        }
        d.dedupe.insert(key, t.id.clone());
        d.txns.insert(t.id.clone(), t.clone());
        Ok(InsertOutcome::Inserted)
    }
    async fn get_txn(&self, id: &str) -> anyhow::Result<Option<StoredTxn>> {
        Ok(self.d.lock().await.txns.get(id).cloned())
    }
    async fn update_annotations(&self, t: &StoredTxn) -> anyhow::Result<bool> {
        let mut d = self.d.lock().await;
        match d.txns.get_mut(&t.id) {
            Some(cur) if cur.annotation_version + 1 == t.annotation_version => {
                cur.reversal = t.reversal.clone();
                cur.observations = t.observations.clone();
                cur.annotation_version = t.annotation_version;
                Ok(true)
            }
            _ => Ok(false),
        }
    }
    async fn list_range(
        &self,
        account_id: &str,
        field: DateField,
        from: &str,
        to: &str,
        after: Option<PageKey>,
        limit: usize,
    ) -> anyhow::Result<(Vec<StoredTxn>, bool)> {
        let d = self.d.lock().await;
        let p = if field == DateField::Booking {
            'b'
        } else {
            'v'
        };
        let date = |t: &StoredTxn| match field {
            DateField::Booking => t.booking_date.clone(),
            DateField::Value => t.value_date.clone(),
        };
        let after_key = after.map(|(dt, s)| date_sort_key(p, &dt, s));
        let mut rows: Vec<(String, StoredTxn)> = d
            .txns
            .values()
            .filter(|t| t.account_id == account_id)
            .filter(|t| {
                let x = date(t);
                x.as_str() >= from && x.as_str() <= to
            })
            .map(|t| (date_sort_key(p, &date(t), t.ingest_seq), t.clone()))
            .filter(|(k, _)| after_key.as_ref().map(|a| k > a).unwrap_or(true))
            .collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        let more = rows.len() > limit;
        rows.truncate(limit);
        Ok((rows.into_iter().map(|(_, t)| t).collect(), more))
    }
    async fn append_event(&self, e: &StoredEvent) -> anyhow::Result<()> {
        self.d.lock().await.events.insert(e.seq, e.clone());
        Ok(())
    }
    async fn events_after(&self, after: u64, limit: usize) -> anyhow::Result<Vec<StoredEvent>> {
        let d = self.d.lock().await;
        Ok(d.events
            .range(after + 1..)
            .take(limit)
            .map(|(_, e)| e.clone())
            .collect())
    }
    async fn get_dispatch_cursor(&self, c: &str) -> anyhow::Result<u64> {
        Ok(self.d.lock().await.cursors.get(c).copied().unwrap_or(0))
    }
    async fn put_dispatch_cursor(&self, c: &str, seq: u64) -> anyhow::Result<()> {
        self.d.lock().await.cursors.insert(c.to_string(), seq);
        Ok(())
    }
    async fn create_delivery(&self, dl: &Delivery) -> anyhow::Result<bool> {
        let mut d = self.d.lock().await;
        let k = (dl.consumer_id.clone(), dl.event_id.clone());
        if d.deliveries.contains_key(&k) {
            return Ok(false);
        }
        d.deliveries.insert(k, dl.clone());
        Ok(true)
    }
    async fn due_deliveries(
        &self,
        c: &str,
        now: i64,
        limit: usize,
    ) -> anyhow::Result<Vec<Delivery>> {
        let d = self.d.lock().await;
        let mut v: Vec<Delivery> = d
            .deliveries
            .values()
            .filter(|x| {
                x.consumer_id == c
                    && x.status == DeliveryStatus::Pending
                    && x.next_attempt_at <= now
            })
            .cloned()
            .collect();
        v.sort_by_key(|x| (x.next_attempt_at, x.seq));
        v.truncate(limit);
        Ok(v)
    }
    async fn put_delivery(&self, dl: &Delivery) -> anyhow::Result<()> {
        self.d
            .lock()
            .await
            .deliveries
            .insert((dl.consumer_id.clone(), dl.event_id.clone()), dl.clone());
        Ok(())
    }
    async fn get_delivery(&self, c: &str, e: &str) -> anyhow::Result<Option<Delivery>> {
        Ok(self
            .d
            .lock()
            .await
            .deliveries
            .get(&(c.to_string(), e.to_string()))
            .cloned())
    }
}
