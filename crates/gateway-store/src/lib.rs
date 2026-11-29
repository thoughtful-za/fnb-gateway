//! Persistence. [`Store`] is implemented by [`dynamo::DynamoStore`] (production) and
//! [`memory::MemoryStore`] (tests, contract tests, local runs). Both share these semantics:
//!
//! - Transactions are inserted once per `(accountId, contentHash, occ)`; the dedupe record and
//!   the transaction are written atomically, conditional on the dedupe record not existing.
//! - Bank fields are never updated. Only annotations (reversal, observations) change, with an
//!   optimistic `annotationVersion` check.
//! - Range listing is ordered by `(bookingDate | valueDate, ingestSeq)`.

pub mod dynamo;
pub mod memory;
pub mod model;

use async_trait::async_trait;
use gateway_core::events::StoredEvent;
use gateway_core::sync::SyncState;
use gateway_core::txn::StoredTxn;

pub use model::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InsertOutcome {
    Inserted,
    /// The (hash, occ) already existed; carries the existing gateway id.
    Exists(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateField {
    Booking,
    Value,
}

/// Position after which a range listing continues: (date, ingestSeq).
pub type PageKey = (String, u64);

#[async_trait]
pub trait Store: Send + Sync {
    // Accounts, consumers, config
    async fn list_accounts(&self) -> anyhow::Result<Vec<Account>>;
    async fn get_account(&self, account_id: &str) -> anyhow::Result<Option<Account>>;
    async fn put_account(&self, a: &Account) -> anyhow::Result<()>;
    async fn list_consumers(&self) -> anyhow::Result<Vec<Consumer>>;
    async fn put_consumer(&self, c: &Consumer) -> anyhow::Result<()>;
    async fn get_mock_state(&self, account_id: &str) -> anyhow::Result<Option<MockState>>;
    async fn put_mock_state(&self, m: &MockState) -> anyhow::Result<()>;

    // Sync state and leases
    async fn get_sync(&self, account_id: &str) -> anyhow::Result<Option<SyncState>>;
    async fn put_sync(&self, s: &SyncState) -> anyhow::Result<()>;
    /// Acquires (or renews, for the same owner) a named lease until `now + ttl`.
    async fn acquire_lease(
        &self,
        name: &str,
        owner: &str,
        now_epoch: i64,
        ttl_secs: i64,
    ) -> anyhow::Result<bool>;
    async fn release_lease(&self, name: &str, owner: &str) -> anyhow::Result<()>;
    /// Atomically increments and returns a named counter (starts at 1).
    async fn next_seq(&self, counter: &str) -> anyhow::Result<u64>;

    // Transactions
    async fn insert_txn(&self, t: &StoredTxn) -> anyhow::Result<InsertOutcome>;
    async fn get_txn(&self, id: &str) -> anyhow::Result<Option<StoredTxn>>;
    /// Writes new annotations if `t.annotation_version - 1` is the stored version.
    async fn update_annotations(&self, t: &StoredTxn) -> anyhow::Result<bool>;
    async fn list_range(
        &self,
        account_id: &str,
        field: DateField,
        from: &str,
        to: &str,
        after: Option<PageKey>,
        limit: usize,
    ) -> anyhow::Result<(Vec<StoredTxn>, bool)>;

    // Events and deliveries
    async fn append_event(&self, e: &StoredEvent) -> anyhow::Result<()>;
    async fn events_after(&self, after_seq: u64, limit: usize) -> anyhow::Result<Vec<StoredEvent>>;
    async fn get_dispatch_cursor(&self, consumer_id: &str) -> anyhow::Result<u64>;
    async fn put_dispatch_cursor(&self, consumer_id: &str, seq: u64) -> anyhow::Result<()>;
    /// Creates a delivery if none exists for (consumer, event). Returns true if created.
    async fn create_delivery(&self, d: &Delivery) -> anyhow::Result<bool>;
    async fn due_deliveries(
        &self,
        consumer_id: &str,
        now_epoch: i64,
        limit: usize,
    ) -> anyhow::Result<Vec<Delivery>>;
    async fn put_delivery(&self, d: &Delivery) -> anyhow::Result<()>;
    async fn get_delivery(
        &self,
        consumer_id: &str,
        event_id: &str,
    ) -> anyhow::Result<Option<Delivery>>;
}

/// Lists a whole range (all pages). Used by the poller for windows of a few weeks.
pub async fn list_all(
    store: &dyn Store,
    account_id: &str,
    field: DateField,
    from: &str,
    to: &str,
) -> anyhow::Result<Vec<StoredTxn>> {
    let mut out: Vec<StoredTxn> = Vec::new();
    let mut after: Option<PageKey> = None;
    loop {
        let (page, more) = store
            .list_range(account_id, field, from, to, after.clone(), 500)
            .await?;
        if let Some(last) = page.last() {
            let d = match field {
                DateField::Booking => last.booking_date.clone(),
                DateField::Value => last.value_date.clone(),
            };
            after = Some((d, last.ingest_seq));
        }
        let empty = page.is_empty();
        out.extend(page);
        if !more || empty {
            return Ok(out);
        }
    }
}

pub fn date_sort_key(prefix: char, date: &str, seq: u64) -> String {
    format!("{prefix}#{date}#{seq:012}")
}
