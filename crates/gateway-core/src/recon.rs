//! Reconciliation against FNB's per-entry running `availability` balance. There is no
//! balance endpoint, so "opening" is derived from the first entry of the day and "closing"
//! from the last. Breaks are reported; history is never edited to make them tie.

use serde::Serialize;
use serde_json::{json, Value};

use crate::txn::{CreditDebit, StoredTxn};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChainBreak {
    pub transaction_id: String,
    pub previous_transaction_id: Option<String>,
    pub expected_cents: i64,
    pub reported_cents: i64,
    pub reason: String,
}

/// Checks `availability[i] == availability[i-1] + signed(amount[i])` over entries in bank
/// order (ingest order). Entries without availability break the chain as `cannot_verify`.
pub fn chain_check(txns: &[&StoredTxn]) -> (Vec<ChainBreak>, bool) {
    let mut breaks = Vec::new();
    let mut verifiable = true;
    for w in txns.windows(2) {
        let (prev, cur) = (w[0], w[1]);
        match (prev.availability, cur.availability) {
            (Some(p), Some(c)) => {
                let expected = p.signed() + cur.signed_amount();
                if expected != c.signed() {
                    breaks.push(ChainBreak {
                        transaction_id: cur.id.clone(),
                        previous_transaction_id: Some(prev.id.clone()),
                        expected_cents: expected,
                        reported_cents: c.signed(),
                        reason: if cur.late_arrival {
                            "late_arrival_out_of_order"
                        } else {
                            "chain_mismatch"
                        }
                        .to_string(),
                    });
                }
            }
            _ => verifiable = false,
        }
    }
    (breaks, verifiable)
}

/// Daily report for one account and one booking date. `day` must be sorted by ingest order;
/// `previous_close` is the signed availability of the last entry on an earlier day, if known.
pub fn daily_report(
    account_id: &str,
    date: &str,
    day: &[&StoredTxn],
    previous_close: Option<i64>,
) -> Value {
    let credits: i64 = day
        .iter()
        .filter(|t| t.credit_debit == CreditDebit::Credit)
        .map(|t| t.amount_cents)
        .sum();
    let debits: i64 = day
        .iter()
        .filter(|t| t.credit_debit == CreditDebit::Debit)
        .map(|t| t.amount_cents)
        .sum();
    let opening = day
        .first()
        .and_then(|t| t.availability.map(|a| a.signed() - t.signed_amount()));
    let closing = day.last().and_then(|t| t.availability.map(|a| a.signed()));
    let expected_close = opening.map(|o| o + credits - debits);
    let (mut breaks, verifiable) = chain_check(day);
    if let (Some(prev), Some(open), Some(first)) = (previous_close, opening, day.first()) {
        if prev != open {
            breaks.insert(
                0,
                ChainBreak {
                    transaction_id: first.id.clone(),
                    previous_transaction_id: None,
                    expected_cents: prev,
                    reported_cents: open,
                    reason: "opening_differs_from_previous_close".to_string(),
                },
            );
        }
    }
    let ties = matches!((expected_close, closing), (Some(e), Some(c)) if e == c);
    let status = if day.is_empty() || !verifiable || opening.is_none() {
        "cannot_verify"
    } else if ties && breaks.is_empty() {
        "ties"
    } else {
        "break"
    };
    json!({
        "accountId": account_id,
        "date": date,
        "entryCount": day.len(),
        "openingAvailabilityCents": opening,
        "closingAvailabilityCents": closing,
        "creditsCents": credits,
        "debitsCents": debits,
        "expectedCloseCents": expected_close,
        "ties": ties && breaks.is_empty(),
        "status": status,
        "breaks": breaks,
        "basis": "Opening and closing are derived from the first and last entry's availability; FNB has no balance endpoint.",
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fnb_wire::Entry;
    use crate::money::format_cents;
    use crate::txn::{IngestFlags, ParsedEntry};

    fn t(id: &str, cents: i64, cdi: &str, avail: i64) -> StoredTxn {
        let e = Entry::build(
            id,
            "2026-11-27",
            "2026-11-27",
            &format_cents(cents),
            cdi,
            None,
            None,
            &format_cents(avail),
            "CREDIT",
        );
        let p = ParsedEntry::from_entry(&e).unwrap();
        StoredTxn::new(
            id.into(),
            "acc",
            &p,
            "h".into(),
            0,
            1,
            chrono::Utc::now(),
            "p",
            IngestFlags::default(),
        )
    }

    #[test]
    fn ties_when_chain_holds() {
        let a = t("a", 100, "CREDIT", 1100);
        let b = t("b", 50, "DEBIT", 1050);
        let r = daily_report("acc", "2026-11-27", &[&a, &b], Some(1000));
        assert_eq!(r["status"], "ties");
        assert_eq!(r["openingAvailabilityCents"], 1000);
        assert_eq!(r["expectedCloseCents"], 1050);
    }

    #[test]
    fn detects_missing_entry() {
        let a = t("a", 100, "CREDIT", 1100);
        let c = t("c", 50, "DEBIT", 1000); // a 50 debit is missing between them
        let r = daily_report("acc", "2026-11-27", &[&a, &c], None);
        assert_eq!(r["status"], "break");
        assert_eq!(r["breaks"][0]["reason"], "chain_mismatch");
    }

    #[test]
    fn previous_close_mismatch_and_empty_day() {
        let a = t("a", 100, "CREDIT", 1100);
        let r = daily_report("acc", "2026-11-27", &[&a], Some(900));
        assert_eq!(r["status"], "break");
        let r = daily_report("acc", "2026-11-27", &[], None);
        assert_eq!(r["status"], "cannot_verify");
    }
}
