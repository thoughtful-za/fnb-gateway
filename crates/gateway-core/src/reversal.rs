//! Suspected-reversal heuristic. The bank API documents no reversal marker or link, so this
//! only flags; it never edits history. c3 treats every DEBIT as possibly relevant anyway.

use chrono::NaiveDate;

use crate::search::normalise;
use crate::time::parse_date;
use crate::txn::{Candidate, Confidence, CreditDebit, StoredTxn};

const KEYWORDS: &[&str] = &[
    "reversal", "reverse", "return", "recall", "unpaid", "rtd", "refund",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finding {
    pub candidates: Vec<Candidate>,
    /// Set only when exactly one candidate has the top confidence.
    pub best: Option<String>,
    pub confidence: Confidence,
    pub match_basis: Vec<String>,
}

fn basis_for(debit: &StoredTxn, credit: &StoredTxn) -> (Vec<String>, Confidence) {
    let mut basis = Vec::new();
    let mut conf = Confidence::Low;
    let dn = debit
        .remittance
        .as_deref()
        .map(normalise)
        .unwrap_or_default();
    let cn = credit
        .remittance
        .as_deref()
        .map(normalise)
        .unwrap_or_default();
    if !cn.is_empty() && dn == cn {
        basis.push("amount+reference".to_string());
        conf = Confidence::High;
    } else if cn.len() >= 4 && dn.contains(&cn) {
        basis.push("amount+reference_contained".to_string());
        conf = conf.max(Confidence::Medium);
    }
    match (&debit.end_to_end_id, &credit.end_to_end_id) {
        (Some(a), Some(b)) if !a.trim().is_empty() && normalise(a) == normalise(b) => {
            basis.push("amount+endToEndId".to_string());
            conf = Confidence::High;
        }
        _ => {}
    }
    if basis.is_empty() {
        if KEYWORDS.iter().any(|k| dn.contains(k)) {
            basis.push("amount+reversal_keyword".to_string());
            conf = Confidence::Medium;
        } else {
            basis.push("amount+window".to_string());
        }
    }
    (basis, conf)
}

/// Looks for earlier CREDITs that this DEBIT may undo: same amount and currency, booked on or
/// before the debit and within `window_days`. Returns a finding only at medium or high
/// confidence; amount-only matches are too common (ordinary payments) to raise an event.
pub fn detect(debit: &StoredTxn, earlier: &[StoredTxn], window_days: i64) -> Option<Finding> {
    if debit.credit_debit != CreditDebit::Debit {
        return None;
    }
    let dd: NaiveDate = parse_date(&debit.booking_date)?;
    let mut cands: Vec<Candidate> = earlier
        .iter()
        .filter(|c| c.credit_debit == CreditDebit::Credit)
        .filter(|c| c.id != debit.id && c.account_id == debit.account_id)
        .filter(|c| c.amount_cents == debit.amount_cents && c.currency == debit.currency)
        .filter(|c| {
            parse_date(&c.booking_date)
                .map(|cd| cd <= dd && (dd - cd).num_days() <= window_days)
                .unwrap_or(false)
        })
        // A credit already paired with another reversal is not offered again.
        .filter(|c| c.reversal.related_transaction_id.is_none())
        .map(|c| {
            let (match_basis, confidence) = basis_for(debit, c);
            Candidate {
                transaction_id: c.id.clone(),
                match_basis,
                confidence,
            }
        })
        .filter(|c| c.confidence >= Confidence::Medium)
        .collect();
    if cands.is_empty() {
        return None;
    }
    cands.sort_by(|a, b| {
        b.confidence
            .cmp(&a.confidence)
            .then(a.transaction_id.cmp(&b.transaction_id))
    });
    let top = cands[0].confidence;
    let tops: Vec<&Candidate> = cands.iter().filter(|c| c.confidence == top).collect();
    let best = (tops.len() == 1).then(|| tops[0].transaction_id.clone());
    let match_basis = cands[0].match_basis.clone();
    Some(Finding {
        best,
        confidence: top,
        match_basis,
        candidates: cands,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fnb_wire::Entry;
    use crate::txn::{IngestFlags, ParsedEntry};

    fn t(
        id: &str,
        day: u32,
        cents: i64,
        cdi: &str,
        rem: Option<&str>,
        e2e: Option<&str>,
    ) -> StoredTxn {
        let e = Entry::build(
            id,
            &format!("2026-11-{day:02}"),
            &format!("2026-11-{day:02}"),
            &crate::money::format_cents(cents),
            cdi,
            rem,
            e2e,
            "0.00",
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
    fn high_on_reference_or_e2e() {
        let c = t(
            "gt_c",
            20,
            50000,
            "CREDIT",
            Some("C3 PQ7R 15"),
            Some("E2E1"),
        );
        let d = t("gt_d", 21, 50000, "DEBIT", Some("c3-pq7r-15"), None);
        let f = detect(&d, std::slice::from_ref(&c), 30).unwrap();
        assert_eq!(f.best.as_deref(), Some("gt_c"));
        assert_eq!(f.confidence, Confidence::High);
        let d2 = t("gt_d2", 21, 50000, "DEBIT", Some("zzz"), Some("E2E1"));
        assert_eq!(
            detect(&d2, &[c], 30).unwrap().match_basis,
            vec!["amount+endToEndId"]
        );
    }

    #[test]
    fn keyword_is_medium_and_ambiguous_has_no_best() {
        let c1 = t("gt_1", 20, 100, "CREDIT", Some("aa"), None);
        let c2 = t("gt_2", 20, 100, "CREDIT", Some("bb"), None);
        let d = t("gt_d", 22, 100, "DEBIT", Some("RECALL"), None);
        let f = detect(&d, &[c1, c2], 30).unwrap();
        assert_eq!(f.confidence, Confidence::Medium);
        assert_eq!(f.candidates.len(), 2);
        assert!(f.best.is_none());
    }

    #[test]
    fn ignores_amount_only_outside_window_and_later_credits() {
        let c = t("gt_c", 1, 100, "CREDIT", Some("x"), None);
        let d = t("gt_d", 25, 100, "DEBIT", Some("supplier"), None);
        assert!(
            detect(&d, std::slice::from_ref(&c), 30).is_none(),
            "amount-only is low"
        );
        let d = t("gt_d", 25, 100, "DEBIT", Some("x"), None);
        assert!(
            detect(&d, std::slice::from_ref(&c), 10).is_none(),
            "outside window"
        );
        let later = t("gt_l", 26, 100, "CREDIT", Some("x"), None);
        assert!(detect(&d, &[later], 30).is_none());
    }
}
