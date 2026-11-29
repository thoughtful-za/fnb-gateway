//! One poll pass per account: fetch the window, dedupe, store, annotate, emit events, update
//! sync state. The poller holds a global lease while it runs, so it is the single writer of
//! the event log (which keeps event `seq` strictly increasing and gap-free in order).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use fnb_client::{FnbError, HistorySource};
use gateway_core::dedupe::assign_keys;
use gateway_core::events::{EventType, StoredEvent};
use gateway_core::ids::{new_event_id, new_transaction_id};
use gateway_core::reversal;
use gateway_core::sync::{backoff_seconds, next_window, SyncHealth, SyncState};
use gateway_core::time::{fmt_date, jhb_today, parse_date, rfc3339};
use gateway_core::txn::{
    observed_fields_of, IngestFlags, Observation, ParsedEntry, ReversalRole, StoredTxn,
};
use gateway_store::{list_all, Account, DateField, InsertOutcome, Store};
use serde::Serialize;
use serde_json::{json, Value};

use crate::config::Config;

pub const POLLER_LEASE: &str = "poller";
pub const EVENTS_COUNTER: &str = "events";

#[derive(Debug, Default, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PassOutcome {
    pub account_id: String,
    pub skipped: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub backfill: bool,
    pub deep: bool,
    pub fetched: usize,
    pub inserted: usize,
    pub existing: usize,
    pub observed_changed: usize,
    pub not_returned: usize,
    pub reversals_suspected: usize,
    pub events: usize,
    pub parse_errors: usize,
    pub state: String,
    pub error_class: Option<String>,
}

pub struct Syncer {
    pub store: Arc<dyn Store>,
    pub cfg: Config,
}

impl Syncer {
    async fn emit(
        &self,
        now: DateTime<Utc>,
        t: EventType,
        account: &str,
        simulated: bool,
        data: Value,
    ) -> anyhow::Result<()> {
        let seq = self.store.next_seq(EVENTS_COUNTER).await?;
        let e = StoredEvent::new(seq, new_event_id(), t, now, account, simulated, data);
        self.store.append_event(&e).await
    }

    /// Writes new annotations with optimistic concurrency (one reload-and-retry).
    async fn annotate(
        &self,
        mut t: StoredTxn,
        f: impl Fn(&mut StoredTxn),
    ) -> anyhow::Result<StoredTxn> {
        for _ in 0..2 {
            let mut next = t.clone();
            f(&mut next);
            next.annotation_version = t.annotation_version + 1;
            if self.store.update_annotations(&next).await? {
                return Ok(next);
            }
            t = self
                .store
                .get_txn(&t.id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("txn vanished"))?;
        }
        anyhow::bail!("annotation conflict on {}", t.id)
    }

    pub async fn sync_account(
        &self,
        account: &Account,
        source: &dyn HistorySource,
        now: DateTime<Utc>,
        force: bool,
    ) -> anyhow::Result<PassOutcome> {
        let id = account.account_id.as_str();
        let mut out = PassOutcome {
            account_id: id.to_string(),
            ..Default::default()
        };
        let mut st = self
            .store
            .get_sync(id)
            .await?
            .unwrap_or_else(|| SyncState::new(id, self.cfg.poll_interval_seconds));
        st.poll_interval_seconds = self.cfg.poll_interval_seconds;
        if !force && !st.may_poll(now) {
            out.skipped = Some("backoff".into());
            out.state = st.state.as_str().into();
            return Ok(out);
        }
        let prev_state = st.state;
        let prev_covered = st.covered_through.clone();
        let today = jhb_today(now);
        let w = next_window(&st, today, self.cfg.window);
        out.from = Some(fmt_date(w.from));
        out.to = Some(fmt_date(w.to));
        out.backfill = w.backfill;
        out.deep = w.deep;
        st.last_attempt_at = Some(rfc3339(now));
        let poll_id = format!("poll_{}", uuid::Uuid::new_v4().simple());
        let simulated = source.simulated();

        let entries = match source.fetch_window(w.from, w.to).await {
            Ok(e) => e,
            Err(e) => {
                self.record_failure(&mut st, &e, now);
                out.error_class = st.error_class.clone();
                out.state = st.state.as_str().into();
                self.store.put_sync(&st).await?;
                if st.state != prev_state {
                    self.emit_sync(&st, now, simulated, "state_changed").await?;
                    out.events += 1;
                }
                return Ok(out);
            }
        };
        out.fetched = entries.len();

        let keys = assign_keys(id, &entries);
        let existing: HashMap<(String, u32), StoredTxn> = list_all(
            self.store.as_ref(),
            id,
            DateField::Booking,
            &fmt_date(w.from),
            &fmt_date(w.to),
        )
        .await?
        .into_iter()
        .map(|t| ((t.content_hash.clone(), t.occ), t))
        .collect();
        let mut seen: HashSet<(String, u32)> = HashSet::new();
        let mut new_txns: Vec<StoredTxn> = Vec::new();

        for (entry, (hash, occ)) in entries.iter().zip(keys) {
            let parsed = match ParsedEntry::from_entry(entry) {
                Ok(p) => p,
                Err(err) => {
                    tracing::warn!(account = id, error = %err, "unparseable bank entry; window not advanced");
                    out.parse_errors += 1;
                    continue;
                }
            };
            let key = (hash.clone(), occ);
            seen.insert(key.clone());
            if let Some(ex) = existing.get(&key) {
                out.existing += 1;
                if self
                    .observe_changes(ex.clone(), &parsed, now, &poll_id, &mut out)
                    .await?
                {
                    out.observed_changed += 1;
                }
                continue;
            }
            let seq = self.store.next_seq(&format!("ingest#{id}")).await?;
            let late = !w.backfill
                && prev_covered
                    .as_deref()
                    .and_then(parse_date)
                    .map(|c| parsed.booking_date < c)
                    .unwrap_or(false);
            let t = StoredTxn::new(
                new_transaction_id(),
                id,
                &parsed,
                hash,
                occ,
                seq,
                now,
                &poll_id,
                IngestFlags {
                    simulated,
                    backfill: w.backfill,
                    late_arrival: late,
                },
            );
            match self.store.insert_txn(&t).await? {
                InsertOutcome::Inserted => {
                    out.inserted += 1;
                    self.emit(
                        now,
                        EventType::TransactionCreated,
                        id,
                        simulated,
                        json!({"transaction": t.to_resource(now), "backfill": t.backfill, "lateArrival": t.late_arrival}),
                    )
                    .await?;
                    out.events += 1;
                    new_txns.push(t);
                }
                InsertOutcome::Exists(gt) => {
                    // Seen outside the listed booking range (for example if FNB filters on
                    // valueDate). Still never a second id.
                    out.existing += 1;
                    if let Some(ex) = self.store.get_txn(&gt).await? {
                        if self
                            .observe_changes(ex, &parsed, now, &poll_id, &mut out)
                            .await?
                        {
                            out.observed_changed += 1;
                        }
                    }
                }
            }
        }

        // Entries we hold for this fully read window that FNB no longer returned.
        if out.parse_errors == 0 {
            for (k, t) in &existing {
                if !seen.contains(k) && !t.observations.iter().any(|o| o.kind == "not_returned") {
                    let obs = Observation {
                        kind: "not_returned".into(),
                        field: None,
                        before: None,
                        after: None,
                        observed_at: rfc3339(now),
                        poll_id: poll_id.clone(),
                    };
                    let o2 = obs.clone();
                    let t2 = self
                        .annotate(t.clone(), move |x| x.observations.push(o2.clone()))
                        .await?;
                    self.emit(
                        now,
                        EventType::TransactionObservedChanged,
                        id,
                        t2.simulated,
                        json!({"transaction": t2.to_resource(now), "observation": obs}),
                    )
                    .await?;
                    out.not_returned += 1;
                    out.events += 1;
                }
            }
        }

        // Suspected reversals for new debits.
        for d in new_txns
            .iter()
            .filter(|t| t.credit_debit == gateway_core::CreditDebit::Debit)
        {
            let Some(dd) = parse_date(&d.booking_date) else {
                continue;
            };
            let from = fmt_date(dd - Duration::days(self.cfg.reversal_window_days));
            let earlier = list_all(
                self.store.as_ref(),
                id,
                DateField::Booking,
                &from,
                &d.booking_date,
            )
            .await?;
            let Some(f) = reversal::detect(d, &earlier, self.cfg.reversal_window_days) else {
                continue;
            };
            let reason = "Heuristic: a later DEBIT matches an earlier CREDIT. RMB documents no reversal marker; c3 decides.".to_string();
            let fc = f.clone();
            let r2 = reason.clone();
            let debit = self
                .annotate(d.clone(), move |x| {
                    x.reversal.suspected = true;
                    x.reversal.role = Some(ReversalRole::Reversal);
                    x.reversal.related_transaction_id = fc.best.clone();
                    x.reversal.reason = Some(r2.clone());
                    x.reversal.match_basis = fc.match_basis.clone();
                    x.reversal.confidence = Some(fc.confidence);
                    x.reversal.candidates = fc.candidates.clone();
                })
                .await?;
            let mut original_res = Value::Null;
            if let Some(best) = &f.best {
                if let Some(c) = self.store.get_txn(best).await? {
                    let fc = f.clone();
                    let did = debit.id.clone();
                    let r3 = reason.clone();
                    let credit = self
                        .annotate(c, move |x| {
                            x.reversal.suspected = true;
                            x.reversal.role = Some(ReversalRole::Original);
                            x.reversal.related_transaction_id = Some(did.clone());
                            x.reversal.reason = Some(r3.clone());
                            x.reversal.match_basis = fc.match_basis.clone();
                            x.reversal.confidence = Some(fc.confidence);
                        })
                        .await?;
                    original_res = credit.to_resource(now);
                }
            }
            self.emit(
                now,
                EventType::TransactionReversedSuspected,
                id,
                simulated,
                json!({
                    "transaction": debit.to_resource(now),
                    "originalTransactionId": f.best,
                    "originalTransaction": original_res,
                    "matchBasis": f.match_basis,
                    "confidence": f.confidence,
                    "candidates": f.candidates,
                }),
            )
            .await?;
            out.reversals_suspected += 1;
            out.events += 1;
        }

        // Sync state.
        if out.parse_errors == 0 {
            st.state = SyncHealth::Ok;
            st.error_class = None;
            st.consecutive_failures = 0;
            st.next_poll_not_before = None;
            st.last_successful_poll_at = Some(rfc3339(now));
            let to = fmt_date(w.to);
            st.covered_through = Some(match st.covered_through.take() {
                Some(c) if c > to => c,
                _ => to,
            });
            let from = fmt_date(w.from);
            st.covered_from = Some(match st.covered_from.take() {
                Some(c) if c < from => c,
                _ => from,
            });
            if w.deep {
                st.last_deep_reread_date = Some(fmt_date(today));
            }
        } else {
            st.state = SyncHealth::Degraded;
            st.error_class = Some("bad_entry".into());
            st.consecutive_failures += 1;
        }
        self.store.put_sync(&st).await?;
        let reason = if st.state != prev_state {
            Some(if st.state == SyncHealth::Ok {
                "recovered"
            } else {
                "state_changed"
            })
        } else if w.backfill && st.state == SyncHealth::Ok {
            Some("catch_up_finished")
        } else {
            None
        };
        if let Some(r) = reason {
            let r = if prev_state == SyncHealth::NeverPolled && st.state == SyncHealth::Ok {
                "catch_up_finished"
            } else {
                r
            };
            self.emit_sync(&st, now, simulated, r).await?;
            out.events += 1;
        }
        out.state = st.state.as_str().into();
        out.error_class = st.error_class.clone();
        Ok(out)
    }

    async fn emit_sync(
        &self,
        st: &SyncState,
        now: DateTime<Utc>,
        simulated: bool,
        reason: &str,
    ) -> anyhow::Result<()> {
        self.emit(
            now,
            EventType::SyncStatus,
            &st.account_id,
            simulated,
            json!({"sync": st.to_json(now), "reason": reason, "lastSuccessfulPollAt": st.last_successful_poll_at}),
        )
        .await
    }

    fn record_failure(&self, st: &mut SyncState, e: &FnbError, now: DateTime<Utc>) {
        st.consecutive_failures += 1;
        st.error_class = Some(e.class().to_string());
        st.state = match e {
            FnbError::ReauthRequired(_) => SyncHealth::ReauthRequired,
            FnbError::ConsentRevoked => SyncHealth::ConsentRevoked,
            _ => SyncHealth::Degraded,
        };
        let base = self.cfg.poll_interval_seconds.max(60);
        let mut wait = backoff_seconds(st.consecutive_failures, base, 6 * 3600);
        if let FnbError::RateLimited {
            retry_after_secs: Some(s),
            ..
        } = e
        {
            wait = wait.max(*s);
        }
        // Re-auth and consent problems need a human; poll rarely until fixed.
        if matches!(
            st.state,
            SyncHealth::ReauthRequired | SyncHealth::ConsentRevoked
        ) {
            wait = wait.max(3600);
        }
        st.next_poll_not_before = Some(rfc3339(now + Duration::seconds(wait as i64)));
    }

    /// Compares non-key fields on a re-read. Keeps the original, records the observation once
    /// per distinct new value, and emits `transaction.observed_changed`.
    async fn observe_changes(
        &self,
        ex: StoredTxn,
        parsed: &ParsedEntry,
        now: DateTime<Utc>,
        poll_id: &str,
        out: &mut PassOutcome,
    ) -> anyhow::Result<bool> {
        let before = ex.observed_fields();
        let after = observed_fields_of(parsed);
        let mut new_obs = Vec::new();
        for ((field, b), (_, a)) in before.into_iter().zip(after) {
            if a == b {
                continue;
            }
            let already = ex.observations.iter().any(|o| {
                o.kind == "field_changed"
                    && o.field.as_deref() == Some(field)
                    && o.after.as_ref() == Some(&a)
            });
            if !already {
                new_obs.push(Observation {
                    kind: "field_changed".into(),
                    field: Some(field.to_string()),
                    before: Some(b),
                    after: Some(a),
                    observed_at: rfc3339(now),
                    poll_id: poll_id.to_string(),
                });
            }
        }
        if new_obs.is_empty() {
            return Ok(false);
        }
        let n2 = new_obs.clone();
        let t2 = self
            .annotate(ex, move |x| x.observations.extend(n2.clone()))
            .await?;
        for obs in new_obs {
            self.emit(
                now,
                EventType::TransactionObservedChanged,
                &t2.account_id,
                t2.simulated,
                json!({"transaction": t2.to_resource(now), "observation": obs}),
            )
            .await?;
            out.events += 1;
        }
        Ok(true)
    }
}
