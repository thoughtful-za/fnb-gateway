//! DynamoDB implementation of [`Store`].
//!
//! Tables (names from configuration, all prefixed `fnb-gateway-<stage>-`):
//! - `transactions`: pk=`pk` (accountId), sk=`sk`. Transaction items use sk `b#<bookingDate>#<seq>`
//!   with GSI `byId` (gtId) and GSI `byValue` (pk, vsk=`v#<valueDate>#<seq>`). Dedupe items use
//!   sk `h#<contentHash>#<occ>` and point at the transaction via `refId`.
//! - `events`: pk=`pk` ("log"), sk=`seq` (number). TTL attribute `ttl`.
//! - `deliveries`: pk=`consumerId`, sk=`eventId`. Sparse GSI `due` (pendingConsumer, nextAttemptAt).
//! - `meta`: pk=`pk`, sk=`sk`, generic JSON `doc` (accounts, consumers, sync, leases, counters).

use std::collections::HashMap;

use anyhow::{anyhow, Context};
use async_trait::async_trait;
use aws_sdk_dynamodb::types::{AttributeValue, Put, ReturnValue, TransactWriteItem};
use aws_sdk_dynamodb::Client;
use gateway_core::dedupe::dedupe_sort_key;
use gateway_core::events::StoredEvent;
use gateway_core::sync::SyncState;
use gateway_core::txn::StoredTxn;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::{
    date_sort_key, Account, Consumer, DateField, Delivery, DeliveryStatus, InsertOutcome,
    MockState, PageKey, Store,
};

#[derive(Debug, Clone)]
pub struct Tables {
    pub transactions: String,
    pub events: String,
    pub deliveries: String,
    pub meta: String,
}

impl Tables {
    pub fn from_env() -> anyhow::Result<Self> {
        let get = |k: &str| std::env::var(k).with_context(|| format!("missing env {k}"));
        Ok(Self {
            transactions: get("TABLE_TRANSACTIONS")?,
            events: get("TABLE_EVENTS")?,
            deliveries: get("TABLE_DELIVERIES")?,
            meta: get("TABLE_META")?,
        })
    }
}

pub struct DynamoStore {
    c: Client,
    t: Tables,
    event_ttl_days: i64,
}

fn s(v: impl Into<String>) -> AttributeValue {
    AttributeValue::S(v.into())
}
fn n(v: impl ToString) -> AttributeValue {
    AttributeValue::N(v.to_string())
}
type Item = HashMap<String, AttributeValue>;

fn doc<T: DeserializeOwned>(item: &Item) -> anyhow::Result<T> {
    let raw = item
        .get("doc")
        .and_then(|v| v.as_s().ok())
        .ok_or_else(|| anyhow!("item without doc"))?;
    Ok(serde_json::from_str(raw)?)
}
fn to_doc<T: Serialize>(v: &T) -> anyhow::Result<AttributeValue> {
    Ok(s(serde_json::to_string(v)?))
}

const ACCOUNTS: &str = "ACCOUNTS";
const CONSUMERS: &str = "CONSUMERS";
const MOCK: &str = "MOCK";
const SYNC: &str = "SYNC";
const LEASE: &str = "LEASE";
const COUNTER: &str = "COUNTER";
const DISPATCH: &str = "DISPATCH";
const LOG: &str = "log";

impl DynamoStore {
    pub fn new(c: Client, t: Tables) -> Self {
        Self {
            c,
            t,
            event_ttl_days: 90,
        }
    }

    async fn meta_get<T: DeserializeOwned>(&self, pk: &str, sk: &str) -> anyhow::Result<Option<T>> {
        let r = self
            .c
            .get_item()
            .table_name(&self.t.meta)
            .key("pk", s(pk))
            .key("sk", s(sk))
            .consistent_read(true)
            .send()
            .await?;
        match r.item {
            Some(i) => Ok(Some(doc(&i)?)),
            None => Ok(None),
        }
    }

    async fn meta_put<T: Serialize>(&self, pk: &str, sk: &str, v: &T) -> anyhow::Result<()> {
        self.c
            .put_item()
            .table_name(&self.t.meta)
            .item("pk", s(pk))
            .item("sk", s(sk))
            .item("doc", to_doc(v)?)
            .send()
            .await?;
        Ok(())
    }

    async fn meta_list<T: DeserializeOwned>(&self, pk: &str) -> anyhow::Result<Vec<T>> {
        let mut out = Vec::new();
        let mut esk: Option<Item> = None;
        loop {
            let r = self
                .c
                .query()
                .table_name(&self.t.meta)
                .key_condition_expression("pk = :p")
                .expression_attribute_values(":p", s(pk))
                .consistent_read(true)
                .set_exclusive_start_key(esk)
                .send()
                .await?;
            for i in r.items() {
                out.push(doc(i)?);
            }
            esk = r.last_evaluated_key;
            if esk.is_none() {
                return Ok(out);
            }
        }
    }

    fn txn_item(&self, t: &StoredTxn) -> anyhow::Result<Item> {
        let mut m = Item::new();
        m.insert("pk".into(), s(&t.account_id));
        m.insert(
            "sk".into(),
            s(date_sort_key('b', &t.booking_date, t.ingest_seq)),
        );
        m.insert(
            "vsk".into(),
            s(date_sort_key('v', &t.value_date, t.ingest_seq)),
        );
        m.insert("gtId".into(), s(&t.id));
        m.insert("annotationVersion".into(), n(t.annotation_version));
        m.insert("doc".into(), to_doc(t)?);
        Ok(m)
    }

    fn delivery_item(&self, d: &Delivery) -> anyhow::Result<Item> {
        let mut m = Item::new();
        m.insert("consumerId".into(), s(&d.consumer_id));
        m.insert("eventId".into(), s(&d.event_id));
        m.insert("doc".into(), to_doc(d)?);
        if d.status == DeliveryStatus::Pending {
            m.insert("pendingConsumer".into(), s(&d.consumer_id));
            m.insert("nextAttemptAt".into(), n(d.next_attempt_at));
        }
        Ok(m)
    }
}

#[async_trait]
impl Store for DynamoStore {
    async fn list_accounts(&self) -> anyhow::Result<Vec<Account>> {
        self.meta_list(ACCOUNTS).await
    }
    async fn get_account(&self, id: &str) -> anyhow::Result<Option<Account>> {
        self.meta_get(ACCOUNTS, id).await
    }
    async fn put_account(&self, a: &Account) -> anyhow::Result<()> {
        self.meta_put(ACCOUNTS, &a.account_id, a).await
    }
    async fn list_consumers(&self) -> anyhow::Result<Vec<Consumer>> {
        self.meta_list(CONSUMERS).await
    }
    async fn put_consumer(&self, c: &Consumer) -> anyhow::Result<()> {
        self.meta_put(CONSUMERS, &c.consumer_id, c).await
    }
    async fn get_mock_state(&self, id: &str) -> anyhow::Result<Option<MockState>> {
        self.meta_get(MOCK, id).await
    }
    async fn put_mock_state(&self, m: &MockState) -> anyhow::Result<()> {
        self.meta_put(MOCK, &m.account_id, m).await
    }
    async fn get_sync(&self, id: &str) -> anyhow::Result<Option<SyncState>> {
        self.meta_get(SYNC, id).await
    }
    async fn put_sync(&self, st: &SyncState) -> anyhow::Result<()> {
        self.meta_put(SYNC, &st.account_id, st).await
    }

    async fn acquire_lease(
        &self,
        name: &str,
        owner: &str,
        now: i64,
        ttl: i64,
    ) -> anyhow::Result<bool> {
        let r = self
            .c
            .put_item()
            .table_name(&self.t.meta)
            .item("pk", s(LEASE))
            .item("sk", s(name))
            .item("owner", s(owner))
            .item("expiresAt", n(now + ttl))
            .item("doc", s("{}"))
            .condition_expression("attribute_not_exists(pk) OR expiresAt < :now OR #o = :owner")
            .expression_attribute_names("#o", "owner")
            .expression_attribute_values(":now", n(now))
            .expression_attribute_values(":owner", s(owner))
            .send()
            .await;
        match r {
            Ok(_) => Ok(true),
            Err(e) => {
                let se = e.into_service_error();
                if se.is_conditional_check_failed_exception() {
                    Ok(false)
                } else {
                    Err(se.into())
                }
            }
        }
    }

    async fn release_lease(&self, name: &str, owner: &str) -> anyhow::Result<()> {
        let r = self
            .c
            .delete_item()
            .table_name(&self.t.meta)
            .key("pk", s(LEASE))
            .key("sk", s(name))
            .condition_expression("#o = :owner")
            .expression_attribute_names("#o", "owner")
            .expression_attribute_values(":owner", s(owner))
            .send()
            .await;
        match r {
            Ok(_) => Ok(()),
            Err(e) => {
                let se = e.into_service_error();
                if se.is_conditional_check_failed_exception() {
                    Ok(())
                } else {
                    Err(se.into())
                }
            }
        }
    }

    async fn next_seq(&self, counter: &str) -> anyhow::Result<u64> {
        let r = self
            .c
            .update_item()
            .table_name(&self.t.meta)
            .key("pk", s(COUNTER))
            .key("sk", s(counter))
            .update_expression("ADD n :one")
            .expression_attribute_values(":one", n(1))
            .return_values(ReturnValue::UpdatedNew)
            .send()
            .await?;
        let v = r
            .attributes()
            .and_then(|a| a.get("n"))
            .and_then(|v| v.as_n().ok())
            .ok_or_else(|| anyhow!("counter without value"))?;
        Ok(v.parse()?)
    }

    async fn insert_txn(&self, t: &StoredTxn) -> anyhow::Result<InsertOutcome> {
        let dkey = dedupe_sort_key(&t.content_hash, t.occ);
        let dedupe = Put::builder()
            .table_name(&self.t.transactions)
            .item("pk", s(&t.account_id))
            .item("sk", s(&dkey))
            .item("refId", s(&t.id))
            .condition_expression("attribute_not_exists(pk)")
            .build()?;
        let txn = Put::builder()
            .table_name(&self.t.transactions)
            .set_item(Some(self.txn_item(t)?))
            .condition_expression("attribute_not_exists(pk)")
            .build()?;
        let r = self
            .c
            .transact_write_items()
            .transact_items(TransactWriteItem::builder().put(dedupe).build())
            .transact_items(TransactWriteItem::builder().put(txn).build())
            .send()
            .await;
        match r {
            Ok(_) => Ok(InsertOutcome::Inserted),
            Err(e) => {
                let se = e.into_service_error();
                if se.is_transaction_canceled_exception() {
                    let g = self
                        .c
                        .get_item()
                        .table_name(&self.t.transactions)
                        .key("pk", s(&t.account_id))
                        .key("sk", s(&dkey))
                        .consistent_read(true)
                        .send()
                        .await?;
                    let id = g
                        .item
                        .as_ref()
                        .and_then(|i| i.get("refId"))
                        .and_then(|v| v.as_s().ok())
                        .cloned()
                        .ok_or_else(|| {
                            anyhow!("transaction cancelled but no dedupe record: {se}")
                        })?;
                    Ok(InsertOutcome::Exists(id))
                } else {
                    Err(se.into())
                }
            }
        }
    }

    async fn get_txn(&self, id: &str) -> anyhow::Result<Option<StoredTxn>> {
        let r = self
            .c
            .query()
            .table_name(&self.t.transactions)
            .index_name("byId")
            .key_condition_expression("gtId = :id")
            .expression_attribute_values(":id", s(id))
            .send()
            .await?;
        match r.items().first() {
            Some(i) => Ok(Some(doc(i)?)),
            None => Ok(None),
        }
    }

    async fn update_annotations(&self, t: &StoredTxn) -> anyhow::Result<bool> {
        let prev = t
            .annotation_version
            .checked_sub(1)
            .ok_or_else(|| anyhow!("version must be bumped"))?;
        let r = self
            .c
            .update_item()
            .table_name(&self.t.transactions)
            .key("pk", s(&t.account_id))
            .key("sk", s(date_sort_key('b', &t.booking_date, t.ingest_seq)))
            .update_expression("SET #d = :doc, annotationVersion = :v")
            .condition_expression("annotationVersion = :prev")
            .expression_attribute_names("#d", "doc")
            .expression_attribute_values(":doc", to_doc(t)?)
            .expression_attribute_values(":v", n(t.annotation_version))
            .expression_attribute_values(":prev", n(prev))
            .send()
            .await;
        match r {
            Ok(_) => Ok(true),
            Err(e) => {
                let se = e.into_service_error();
                if se.is_conditional_check_failed_exception() {
                    Ok(false)
                } else {
                    Err(se.into())
                }
            }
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
        let (p, attr, index) = match field {
            DateField::Booking => ('b', "sk", None),
            DateField::Value => ('v', "vsk", Some("byValue")),
        };
        let lo = match after {
            Some((d, seq)) => date_sort_key(p, &d, seq + 1),
            None => date_sort_key(p, from, 0),
        };
        let hi = format!("{p}#{to}#999999999999");
        if lo > hi {
            return Ok((Vec::new(), false));
        }
        let mut out: Vec<StoredTxn> = Vec::new();
        let mut esk: Option<Item> = None;
        loop {
            let r = self
                .c
                .query()
                .table_name(&self.t.transactions)
                .set_index_name(index.map(str::to_string))
                .key_condition_expression(format!("pk = :a AND {attr} BETWEEN :lo AND :hi"))
                .expression_attribute_values(":a", s(account_id))
                .expression_attribute_values(":lo", s(&lo))
                .expression_attribute_values(":hi", s(&hi))
                .limit((limit + 1).min(1000) as i32)
                .set_exclusive_start_key(esk)
                .send()
                .await?;
            for i in r.items() {
                out.push(doc(i)?);
            }
            esk = r.last_evaluated_key;
            if out.len() > limit || esk.is_none() {
                break;
            }
        }
        let more = out.len() > limit;
        out.truncate(limit);
        Ok((out, more))
    }

    async fn append_event(&self, e: &StoredEvent) -> anyhow::Result<()> {
        let ttl = chrono::Utc::now().timestamp() + self.event_ttl_days * 86400;
        self.c
            .put_item()
            .table_name(&self.t.events)
            .item("pk", s(LOG))
            .item("seq", n(e.seq))
            .item("eventId", s(&e.event_id))
            .item("doc", to_doc(e)?)
            .item("ttl", n(ttl))
            .condition_expression("attribute_not_exists(seq)")
            .send()
            .await?;
        Ok(())
    }

    async fn events_after(&self, after: u64, limit: usize) -> anyhow::Result<Vec<StoredEvent>> {
        let r = self
            .c
            .query()
            .table_name(&self.t.events)
            .key_condition_expression("pk = :p AND seq > :a")
            .expression_attribute_values(":p", s(LOG))
            .expression_attribute_values(":a", n(after))
            .limit(limit.clamp(1, 1000) as i32)
            .consistent_read(true)
            .send()
            .await?;
        r.items().iter().map(doc).collect()
    }

    async fn get_dispatch_cursor(&self, c: &str) -> anyhow::Result<u64> {
        Ok(self.meta_get::<u64>(DISPATCH, c).await?.unwrap_or(0))
    }
    async fn put_dispatch_cursor(&self, c: &str, seq: u64) -> anyhow::Result<()> {
        self.meta_put(DISPATCH, c, &seq).await
    }

    async fn create_delivery(&self, d: &Delivery) -> anyhow::Result<bool> {
        let r = self
            .c
            .put_item()
            .table_name(&self.t.deliveries)
            .set_item(Some(self.delivery_item(d)?))
            .condition_expression("attribute_not_exists(eventId)")
            .send()
            .await;
        match r {
            Ok(_) => Ok(true),
            Err(e) => {
                let se = e.into_service_error();
                if se.is_conditional_check_failed_exception() {
                    Ok(false)
                } else {
                    Err(se.into())
                }
            }
        }
    }

    async fn due_deliveries(
        &self,
        c: &str,
        now: i64,
        limit: usize,
    ) -> anyhow::Result<Vec<Delivery>> {
        let r = self
            .c
            .query()
            .table_name(&self.t.deliveries)
            .index_name("due")
            .key_condition_expression("pendingConsumer = :c AND nextAttemptAt <= :now")
            .expression_attribute_values(":c", s(c))
            .expression_attribute_values(":now", n(now))
            .limit(limit.clamp(1, 1000) as i32)
            .send()
            .await?;
        r.items().iter().map(doc).collect()
    }

    async fn put_delivery(&self, d: &Delivery) -> anyhow::Result<()> {
        self.c
            .put_item()
            .table_name(&self.t.deliveries)
            .set_item(Some(self.delivery_item(d)?))
            .send()
            .await?;
        Ok(())
    }

    async fn get_delivery(&self, c: &str, e: &str) -> anyhow::Result<Option<Delivery>> {
        let r = self
            .c
            .get_item()
            .table_name(&self.t.deliveries)
            .key("consumerId", s(c))
            .key("eventId", s(e))
            .consistent_read(true)
            .send()
            .await?;
        match r.item {
            Some(i) => Ok(Some(doc(&i)?)),
            None => Ok(None),
        }
    }
}
