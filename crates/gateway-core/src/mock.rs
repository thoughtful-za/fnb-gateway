//! Labelled synthetic mock feed with fixture replay (locked contract item 7). Sandbox only:
//! the poller refuses to use it unless the stage is exactly `sandbox` AND the deploy-time flag
//! is on, and the SAM template forbids the flag for any other stage.
//!
//! A scenario is a list of steps. Replaying step N makes the feed return every entry from
//! steps 1..=N, dated relative to the replay anchor date, with a running availability computed
//! in posting order (so a late arrival breaks the booking-order chain, as a real one would).

use chrono::{Duration, NaiveDate};
use serde::Deserialize;

use crate::fnb_wire::{Entry, Pagination, Report};
use crate::money::format_cents;
use crate::time::fmt_date;

pub const MOCK_ENTRY_PREFIX: &str = "MOCK";
pub const MOCK_LABEL: &str = "SYNTHETIC MOCK FEED - sandbox only, not real bank data";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Scenario {
    pub name: String,
    pub label: String,
    pub opening_balance_cents: i64,
    pub steps: Vec<Step>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Step {
    pub step: u32,
    pub description: String,
    pub entries: Vec<MockEntry>,
    #[serde(default)]
    pub amend: Vec<Amend>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MockEntry {
    pub key: String,
    pub entry_id: String,
    pub booking_offset: i64,
    pub value_offset: i64,
    pub cents: i64,
    pub cd: String,
    pub remittance: Option<String>,
    pub end_to_end_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Amend {
    pub key: String,
    pub availability_delta_cents: i64,
}

pub fn scenario(name: &str) -> Option<Scenario> {
    let raw = match name {
        "basic" => include_str!("../../../fixtures/mock/basic.json"),
        "demo-operating" => include_str!("../../../fixtures/mock/demo-operating.json"),
        "demo-collections" => include_str!("../../../fixtures/mock/demo-collections.json"),
        _ => return None,
    };
    serde_json::from_str(raw).ok()
}

/// Every entry visible at `step`, in bank posting order, with running availability.
pub fn materialise(s: &Scenario, anchor: NaiveDate, step: u32) -> Vec<Entry> {
    let mut balance = s.opening_balance_cents;
    let mut out: Vec<(String, Entry)> = Vec::new();
    for st in s.steps.iter().filter(|st| st.step <= step) {
        for m in &st.entries {
            balance += if m.cd == "CREDIT" { m.cents } else { -m.cents };
            let (avail, avail_cd) = if balance >= 0 {
                (format_cents(balance), "CREDIT")
            } else {
                (format_cents(-balance), "DEBIT")
            };
            assert!(
                m.entry_id.starts_with(MOCK_ENTRY_PREFIX),
                "mock entries must be labelled"
            );
            out.push((
                m.key.clone(),
                Entry::build(
                    &m.entry_id,
                    &fmt_date(anchor + Duration::days(m.booking_offset)),
                    &fmt_date(anchor + Duration::days(m.value_offset)),
                    &format_cents(m.cents),
                    &m.cd,
                    m.remittance.as_deref(),
                    m.end_to_end_id.as_deref(),
                    &avail,
                    avail_cd,
                ),
            ));
        }
        for a in &st.amend {
            if let Some((_, e)) = out.iter_mut().find(|(k, _)| *k == a.key) {
                if let Some(av) = e.availability.as_mut() {
                    let cur =
                        crate::money::parse_cents(av.amount.as_deref().unwrap_or("0")).unwrap_or(0);
                    av.amount = Some(format_cents(cur + a.availability_delta_cents));
                }
            }
        }
    }
    out.into_iter().map(|(_, e)| e).collect()
}

/// Returns one page of the mock feed for a booking-date window, like the FNB endpoint:
/// `last_item_key` is an index into the filtered list, `lastPageIndicator` marks the end.
pub fn page(
    s: &Scenario,
    anchor: NaiveDate,
    step: u32,
    from: NaiveDate,
    to: NaiveDate,
    last_item_key: Option<&str>,
    page_size: usize,
) -> Report {
    let all: Vec<Entry> = materialise(s, anchor, step)
        .into_iter()
        .filter(|e| {
            e.booking_date
                .as_ref()
                .and_then(|d| d.date.as_deref())
                .and_then(crate::time::parse_date)
                .map(|d| d >= from && d <= to)
                .unwrap_or(false)
        })
        .collect();
    let start: usize = last_item_key.and_then(|k| k.parse().ok()).unwrap_or(0);
    let end = (start + page_size.max(1)).min(all.len());
    let last = end >= all.len();
    Report {
        entry: all.get(start..end).map(|s| s.to_vec()).unwrap_or_default(),
        group_header: Some(crate::fnb_wire::GroupHeader {
            pagination: Some(Pagination {
                last_page_indicator: Some(last),
                last_item_key: if last { None } else { Some(end.to_string()) },
            }),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_scenario_loads_and_is_labelled() {
        let s = scenario("basic").unwrap();
        assert_eq!(s.label, MOCK_LABEL);
        let anchor = NaiveDate::from_ymd_opt(2026, 11, 29).unwrap();
        let e1 = materialise(&s, anchor, 1);
        assert_eq!(e1.len(), 7);
        let e2 = materialise(&s, anchor, 2);
        assert_eq!(e2.len(), 9);
        assert!(e2
            .iter()
            .all(|e| e.entry_id.as_deref().unwrap().starts_with("MOCK")));
        // amendment changed c4's availability only in step 2
        assert_ne!(e1[5].availability, e2[5].availability);
        assert_eq!(e1[0], e2[0]);
    }

    #[test]
    fn pages_cover_everything_once() {
        let s = scenario("basic").unwrap();
        let anchor = NaiveDate::from_ymd_opt(2026, 11, 29).unwrap();
        let (from, to) = (anchor - Duration::days(7), anchor);
        let mut key: Option<String> = None;
        let mut n = 0;
        loop {
            let r = page(&s, anchor, 2, from, to, key.as_deref(), 3);
            n += r.entry.len();
            let p = r.group_header.unwrap().pagination.unwrap();
            if p.last_page_indicator == Some(true) {
                break;
            }
            key = p.last_item_key;
        }
        assert_eq!(n, 9);
    }

    #[test]
    fn demo_scenarios_are_labelled_and_balances_chain() {
        let anchor = NaiveDate::from_ymd_opt(2026, 11, 29).unwrap();
        for name in ["demo-operating", "demo-collections"] {
            let s = scenario(name).unwrap();
            assert_eq!(s.label, MOCK_LABEL);
            let e1 = materialise(&s, anchor, 1);
            let e2 = materialise(&s, anchor, 2);
            assert!(e2.len() > e1.len());
            // Step 2 only appends: everything seen in step 1 is unchanged.
            assert_eq!(e1[..], e2[..e1.len()]);
            let mut bal = s.opening_balance_cents;
            for e in &e2 {
                let amt = crate::money::parse_cents(
                    e.amount.as_ref().unwrap().amount.as_deref().unwrap(),
                )
                .unwrap();
                bal += if e.credit_debit_indicator.as_deref() == Some("CREDIT") {
                    amt
                } else {
                    -amt
                };
                let av = e.availability.as_ref().unwrap();
                assert_eq!(
                    crate::money::parse_cents(av.amount.as_deref().unwrap()).unwrap(),
                    bal.abs()
                );
            }
        }
    }
}
