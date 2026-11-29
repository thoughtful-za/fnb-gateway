//! Parsed bank entries, the stored transaction record, and the consumer-facing resource.
//!
//! Bank fields are immutable once stored. Only the gateway annotations (`reversal`,
//! `observations`) may change, and they are versioned by `annotation_version`.

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;

use crate::fnb_wire::Entry;
use crate::money::{parse_cents, validate_currency, MoneyError};
use crate::time::{fmt_date, jhb_today, parse_date, rfc3339, rfc3339_jhb};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum CreditDebit {
    Credit,
    Debit,
}

impl CreditDebit {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "CREDIT" => Some(Self::Credit),
            "DEBIT" => Some(Self::Debit),
            _ => None,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Credit => "CREDIT",
            Self::Debit => "DEBIT",
        }
    }
    pub fn sign(self) -> i64 {
        match self {
            Self::Credit => 1,
            Self::Debit => -1,
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("missing or invalid bookingDate")]
    BookingDate,
    #[error("missing or invalid valueDate")]
    ValueDate,
    #[error("missing amount")]
    MissingAmount,
    #[error("invalid amount: {0}")]
    Amount(MoneyError),
    #[error("missing or invalid creditDebitIndicator")]
    CreditDebit,
    #[error("invalid availability: {0}")]
    Availability(MoneyError),
}

/// A bank entry validated and converted to integer cents. Raw strings are kept for hashing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedEntry {
    pub raw: Entry,
    pub booking_date: NaiveDate,
    pub value_date: NaiveDate,
    pub amount_cents: i64,
    pub currency: String,
    pub credit_debit: CreditDebit,
    pub availability: Option<Availability>,
    pub remittance: Option<String>,
    pub end_to_end_id: Option<String>,
    pub entry_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Availability {
    /// Magnitude in cents.
    pub cents: i64,
    pub credit_debit: CreditDebit,
}

impl Availability {
    /// Signed balance: positive for CREDIT (zero counts as CREDIT per the Spec), negative for DEBIT.
    pub fn signed(&self) -> i64 {
        self.cents * self.credit_debit.sign()
    }
}

impl ParsedEntry {
    pub fn from_entry(e: &Entry) -> Result<Self, ParseError> {
        let booking_date = e
            .booking_date
            .as_ref()
            .and_then(|d| d.date.as_deref())
            .and_then(parse_date)
            .ok_or(ParseError::BookingDate)?;
        let value_date = e
            .value_date
            .as_ref()
            .and_then(|d| d.date.as_deref())
            .and_then(parse_date)
            .ok_or(ParseError::ValueDate)?;
        let amt = e.amount.as_ref().ok_or(ParseError::MissingAmount)?;
        let amount_cents =
            parse_cents(amt.amount.as_deref().unwrap_or("")).map_err(ParseError::Amount)?;
        let currency = amt.currency.clone().unwrap_or_else(|| "ZAR".to_string());
        validate_currency(&currency).map_err(ParseError::Amount)?;
        let credit_debit = e
            .credit_debit_indicator
            .as_deref()
            .and_then(CreditDebit::parse)
            .ok_or(ParseError::CreditDebit)?;
        let availability = match &e.availability {
            Some(a) if a.amount.is_some() => Some(Availability {
                cents: parse_cents(a.amount.as_deref().unwrap_or(""))
                    .map_err(ParseError::Availability)?,
                credit_debit: a
                    .credit_debit_indicator
                    .as_deref()
                    .and_then(CreditDebit::parse)
                    .unwrap_or(CreditDebit::Credit),
            }),
            _ => None,
        };
        Ok(Self {
            raw: e.clone(),
            booking_date,
            value_date,
            amount_cents,
            currency,
            credit_debit,
            availability,
            remittance: e.remittance().map(str::to_string),
            end_to_end_id: e.end_to_end_id().map(str::to_string),
            entry_id: e.entry_id.clone(),
        })
    }

    pub fn signed_amount(&self) -> i64 {
        self.amount_cents * self.credit_debit.sign()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Confidence {
    Low,
    Medium,
    High,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Candidate {
    pub transaction_id: String,
    pub match_basis: Vec<String>,
    pub confidence: Confidence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReversalRole {
    /// This is the earlier CREDIT that appears to have been reversed.
    Original,
    /// This is the later DEBIT that appears to reverse an earlier CREDIT.
    Reversal,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReversalAnnotation {
    pub suspected: bool,
    pub role: Option<ReversalRole>,
    pub related_transaction_id: Option<String>,
    pub reason: Option<String>,
    #[serde(default)]
    pub match_basis: Vec<String>,
    pub confidence: Option<Confidence>,
    #[serde(default)]
    pub candidates: Vec<Candidate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Observation {
    /// `field_changed` (a re-read returned different non-key fields) or `not_returned`
    /// (a re-read of a fully covered window no longer returned this entry).
    pub kind: String,
    pub field: Option<String>,
    pub before: Option<Value>,
    pub after: Option<Value>,
    pub observed_at: String,
    pub poll_id: String,
}

/// The record as persisted. Serialised into the store as JSON plus key attributes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredTxn {
    pub id: String,
    pub account_id: String,
    pub booking_date: String,
    pub value_date: String,
    pub amount_cents: i64,
    pub currency: String,
    pub credit_debit: CreditDebit,
    pub availability: Option<Availability>,
    pub availability_currency: Option<String>,
    pub remittance: Option<String>,
    pub end_to_end_id: Option<String>,
    pub entry_id: Option<String>,
    pub content_hash: String,
    pub occ: u32,
    pub ingest_seq: u64,
    pub seen_at: String,
    pub poll_id: String,
    pub raw: Entry,
    pub simulated: bool,
    pub backfill: bool,
    pub late_arrival: bool,
    #[serde(default)]
    pub reversal: ReversalAnnotation,
    #[serde(default)]
    pub observations: Vec<Observation>,
    #[serde(default)]
    pub annotation_version: u32,
}

/// Flags decided by the poller when an entry is first stored.
#[derive(Debug, Clone, Copy, Default)]
pub struct IngestFlags {
    pub simulated: bool,
    pub backfill: bool,
    pub late_arrival: bool,
}

impl StoredTxn {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: String,
        account_id: &str,
        p: &ParsedEntry,
        content_hash: String,
        occ: u32,
        ingest_seq: u64,
        seen_at: DateTime<Utc>,
        poll_id: &str,
        flags: IngestFlags,
    ) -> Self {
        Self {
            id,
            account_id: account_id.to_string(),
            booking_date: fmt_date(p.booking_date),
            value_date: fmt_date(p.value_date),
            amount_cents: p.amount_cents,
            currency: p.currency.clone(),
            credit_debit: p.credit_debit,
            availability: p.availability,
            availability_currency: p.raw.availability.as_ref().and_then(|a| a.currency.clone()),
            remittance: p.remittance.clone(),
            end_to_end_id: p.end_to_end_id.clone(),
            entry_id: p.entry_id.clone(),
            content_hash,
            occ,
            ingest_seq,
            seen_at: rfc3339(seen_at),
            poll_id: poll_id.to_string(),
            raw: p.raw.clone(),
            simulated: flags.simulated,
            backfill: flags.backfill,
            late_arrival: flags.late_arrival,
            reversal: ReversalAnnotation::default(),
            observations: Vec::new(),
            annotation_version: 0,
        }
    }

    pub fn signed_amount(&self) -> i64 {
        self.amount_cents * self.credit_debit.sign()
    }

    pub fn is_future_dated(&self, now: DateTime<Utc>) -> bool {
        parse_date(&self.value_date)
            .map(|v| v > jhb_today(now))
            .unwrap_or(false)
    }

    /// The consumer-facing Transaction resource (CONSUMER-API.md plus the locked changes).
    /// `dedupeKey`, `contentHash`, `occ` and the raw bank payload are deliberately not exposed.
    pub fn to_resource(&self, now: DateTime<Utc>) -> Value {
        let seen_local = DateTime::parse_from_rfc3339(&self.seen_at)
            .map(|t| rfc3339_jhb(t.with_timezone(&Utc)))
            .ok();
        json!({
            "id": self.id,
            "accountId": self.account_id,
            "bookingDate": self.booking_date,
            "valueDate": self.value_date,
            "amount": { "cents": self.amount_cents, "currency": self.currency },
            "creditDebit": self.credit_debit.as_str(),
            "availability": self.availability.map(|a| json!({
                "cents": a.cents,
                "currency": self.availability_currency.clone().unwrap_or_else(|| self.currency.clone()),
                "creditDebit": a.credit_debit.as_str(),
            })),
            "remittanceUnstructured": self.remittance,
            "endToEndId": self.end_to_end_id,
            "entryId": self.entry_id,
            "seenAt": self.seen_at,
            "seenAtLocal": seen_local,
            "ingestSeq": self.ingest_seq,
            "futureDated": self.is_future_dated(now),
            "simulated": self.simulated,
            "backfill": self.backfill,
            "lateArrival": self.late_arrival,
            "reversal": self.reversal,
            "observations": self.observations,
        })
    }

    /// Non-key bank fields compared on re-read to detect amendments.
    pub fn observed_fields(&self) -> Vec<(&'static str, Value)> {
        vec![(
            "availability",
            serde_json::to_value(self.availability).unwrap_or(Value::Null),
        )]
    }
}

pub fn observed_fields_of(p: &ParsedEntry) -> Vec<(&'static str, Value)> {
    vec![(
        "availability",
        serde_json::to_value(p.availability).unwrap_or(Value::Null),
    )]
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn entry() -> Entry {
        Entry::build(
            "E1",
            "2026-11-27",
            "2026-11-30",
            "250.00",
            "CREDIT",
            Some("c3-ab2k-14"),
            None,
            "1000.00",
            "CREDIT",
        )
    }

    #[test]
    fn parses_and_renders() {
        let p = ParsedEntry::from_entry(&entry()).unwrap();
        assert_eq!(p.amount_cents, 25000);
        let now = Utc.with_ymd_and_hms(2026, 11, 28, 10, 0, 0).unwrap();
        let t = StoredTxn::new(
            "gt_X".into(),
            "acc_1",
            &p,
            "h".into(),
            0,
            7,
            now,
            "poll1",
            IngestFlags::default(),
        );
        let r = t.to_resource(now);
        assert_eq!(r["amount"]["cents"], 25000);
        assert_eq!(r["futureDated"], true);
        assert_eq!(r["ingestSeq"], 7);
        assert!(r.get("dedupeKey").is_none());
        assert!(r.get("contentHash").is_none());
        assert!(r.get("raw").is_none());
        assert_eq!(r["seenAtLocal"], "2026-11-28T12:00:00+02:00");
    }

    #[test]
    fn rejects_bad_cdi_and_subcent() {
        let mut e = entry();
        e.credit_debit_indicator = Some("C".into());
        assert_eq!(ParsedEntry::from_entry(&e), Err(ParseError::CreditDebit));
        let mut e = entry();
        e.amount.as_mut().unwrap().amount = Some("1.001".into());
        assert!(matches!(
            ParsedEntry::from_entry(&e),
            Err(ParseError::Amount(_))
        ));
    }
}
