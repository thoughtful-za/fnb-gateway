//! Reference search used by `GET /v1/transactions`. The gateway only finds candidate entries;
//! c3 applies its own boundary rule and normalisation before deciding ownership.

use serde::{Deserialize, Serialize};

use crate::txn::StoredTxn;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MatchMode {
    #[default]
    Exact,
    Contains,
}

impl MatchMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "exact" => Some(Self::Exact),
            "contains" => Some(Self::Contains),
            _ => None,
        }
    }
}

/// Case-insensitive, with all whitespace and dashes removed: `C3 AB2K 14` == `c3-ab2k-14`.
pub fn normalise(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_whitespace() && *c != '-')
        .flat_map(char::to_lowercase)
        .collect()
}

fn prep(s: &str, norm: bool) -> String {
    if norm {
        normalise(s)
    } else {
        s.to_string()
    }
}

/// Returns which field matched (`remittance` first, then `endToEndId`), or `None`.
pub fn match_reference(
    t: &StoredTxn,
    reference: &str,
    mode: MatchMode,
    norm: bool,
) -> Option<&'static str> {
    let q = prep(reference, norm);
    if q.is_empty() {
        return None;
    }
    let test = |field: &Option<String>| -> bool {
        match field {
            Some(v) => {
                let v = prep(v, norm);
                match mode {
                    MatchMode::Exact => v == q,
                    MatchMode::Contains => v.contains(&q),
                }
            }
            None => false,
        }
    };
    if test(&t.remittance) {
        Some("remittance")
    } else if test(&t.end_to_end_id) {
        Some("endToEndId")
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fnb_wire::Entry;
    use crate::txn::{IngestFlags, ParsedEntry};

    fn t(rem: Option<&str>, e2e: Option<&str>) -> StoredTxn {
        let e = Entry::build(
            "1",
            "2026-11-27",
            "2026-11-27",
            "1.00",
            "CREDIT",
            rem,
            e2e,
            "1.00",
            "CREDIT",
        );
        let p = ParsedEntry::from_entry(&e).unwrap();
        StoredTxn::new(
            "gt_1".into(),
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
    fn exact_normalised() {
        let x = t(Some("c3-ab2k-14"), None);
        assert_eq!(
            match_reference(&x, "C3 AB2K 14", MatchMode::Exact, true),
            Some("remittance")
        );
        assert_eq!(
            match_reference(&x, "c3-ab2k-1", MatchMode::Exact, true),
            None
        );
        assert_eq!(
            match_reference(&x, "C3 AB2K 14", MatchMode::Exact, false),
            None
        );
    }

    #[test]
    fn contains_returns_prefix_candidates_for_c3_to_filter() {
        // c3 applies "code not followed by a digit"; the gateway returns both candidates.
        let x = t(Some("c3-ab2k-14"), None);
        assert_eq!(
            match_reference(&x, "c3-ab2k-1", MatchMode::Contains, true),
            Some("remittance")
        );
        let y = t(Some("Payment c3-ab2k-1 thanks"), None);
        assert_eq!(
            match_reference(&y, "c3-ab2k-1", MatchMode::Contains, true),
            Some("remittance")
        );
    }

    #[test]
    fn falls_back_to_end_to_end_id() {
        let x = t(Some("something"), Some("C3AB2K14"));
        assert_eq!(
            match_reference(&x, "c3-ab2k-14", MatchMode::Exact, true),
            Some("endToEndId")
        );
        assert_eq!(match_reference(&x, "", MatchMode::Contains, true), None);
    }
}
