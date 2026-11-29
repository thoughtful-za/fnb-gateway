//! Dedupe identity: a content hash plus an occurrence index (locked contract item 1).
//!
//! `position` in the bank page is NOT used: it depends on the date window and page boundaries,
//! which move on every overlapping poll. Instead, entries with identical content within one
//! poll pass are numbered 0, 1, 2... in response order. Identical rows are interchangeable by
//! definition, so a re-read of an overlapping window maps onto the same (hash, occ) keys and
//! only genuinely new occurrences are inserted.

use sha2::{Digest, Sha256};
use std::collections::HashMap;

use crate::fnb_wire::Entry;

fn put_field(h: &mut Sha256, v: Option<&str>) {
    match v {
        None => h.update([0u8]),
        Some(s) => {
            h.update([1u8]);
            h.update((s.len() as u64).to_be_bytes());
            h.update(s.as_bytes());
        }
    }
}

/// SHA-256 over length-prefixed raw fields. Raw strings, no trimming or rounding. `None` and
/// empty string hash differently. `availability` is deliberately excluded (it may change).
pub fn content_hash(account_id: &str, e: &Entry) -> String {
    let mut h = Sha256::new();
    h.update(b"fnbgw-v1");
    put_field(&mut h, Some(account_id));
    put_field(
        &mut h,
        e.booking_date.as_ref().and_then(|d| d.date.as_deref()),
    );
    put_field(
        &mut h,
        e.value_date.as_ref().and_then(|d| d.date.as_deref()),
    );
    put_field(&mut h, e.amount.as_ref().and_then(|a| a.amount.as_deref()));
    put_field(
        &mut h,
        e.amount.as_ref().and_then(|a| a.currency.as_deref()),
    );
    put_field(&mut h, e.credit_debit_indicator.as_deref());
    put_field(&mut h, e.remittance());
    put_field(&mut h, e.end_to_end_id());
    put_field(&mut h, e.entry_id.as_deref());
    hex::encode(h.finalize())
}

/// Assigns `(content_hash, occ)` to every entry of one complete poll pass (all pages, in
/// response order). Returns keys in the same order as the input.
pub fn assign_keys(account_id: &str, entries: &[Entry]) -> Vec<(String, u32)> {
    let mut counts: HashMap<String, u32> = HashMap::new();
    entries
        .iter()
        .map(|e| {
            let h = content_hash(account_id, e);
            let c = counts.entry(h.clone()).or_insert(0);
            let occ = *c;
            *c += 1;
            (h, occ)
        })
        .collect()
}

pub fn dedupe_sort_key(hash: &str, occ: u32) -> String {
    format!("h#{hash}#{occ:05}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn e(id: &str, day: u32, cents: u32, cdi: &str, rem: Option<&str>) -> Entry {
        Entry::build(
            id,
            &format!("2026-11-{day:02}"),
            &format!("2026-11-{day:02}"),
            &crate::money::format_cents(cents as i64),
            cdi,
            rem,
            None,
            "0.00",
            "CREDIT",
        )
    }

    #[test]
    fn identical_rows_get_distinct_occurrences() {
        let a = e("1", 1, 100, "CREDIT", Some("x"));
        let keys = assign_keys(
            "acc",
            &[a.clone(), a.clone(), e("2", 1, 100, "CREDIT", Some("x"))],
        );
        assert_eq!(keys[0].0, keys[1].0);
        assert_eq!((keys[0].1, keys[1].1), (0, 1));
        assert_ne!(keys[0].0, keys[2].0);
    }

    #[test]
    fn hash_distinguishes_none_and_empty_and_account() {
        let a = e("1", 1, 100, "CREDIT", None);
        let b = e("1", 1, 100, "CREDIT", Some(""));
        assert_ne!(content_hash("acc", &a), content_hash("acc", &b));
        assert_ne!(content_hash("acc", &a), content_hash("acc2", &a));
    }

    #[test]
    fn hash_ignores_availability() {
        let a = e("1", 1, 100, "CREDIT", None);
        let mut b = a.clone();
        b.availability.as_mut().unwrap().amount = Some("999.00".into());
        assert_eq!(content_hash("acc", &a), content_hash("acc", &b));
    }

    /// Simulates the store: insert keys not yet present, count gt ids minted.
    fn ingest(store: &mut BTreeMap<(String, u32), usize>, minted: &mut usize, pass: &[Entry]) {
        for k in assign_keys("acc", pass) {
            store.entry(k).or_insert_with(|| {
                *minted += 1;
                *minted
            });
        }
    }

    fn arb_entry() -> impl Strategy<Value = Entry> {
        // Small domains on purpose, so duplicate-looking rows are frequent.
        (
            0u8..3,
            1u32..6,
            1u32..4,
            prop::bool::ANY,
            prop::option::of(0u8..3),
        )
            .prop_map(|(id, day, amt, credit, rem)| {
                let rem = rem.map(|r| format!("c3-ab2k-{r}"));
                e(
                    &id.to_string(),
                    day,
                    amt * 100,
                    if credit { "CREDIT" } else { "DEBIT" },
                    rem.as_deref(),
                )
            })
    }

    fn by_day(entries: &[Entry], from: u32, to: u32) -> Vec<Entry> {
        entries
            .iter()
            .filter(|x| {
                let d: u32 = x.booking_date.as_ref().unwrap().date.as_ref().unwrap()[8..10]
                    .parse()
                    .unwrap();
                d >= from && d <= to
            })
            .cloned()
            .collect()
    }

    proptest! {
        /// Re-reading the same bank state any number of times, in any order, never mints a
        /// second id: the stored set equals the multiset of distinct rows.
        #[test]
        fn repeated_and_shuffled_passes_are_idempotent(
            bank in prop::collection::vec(arb_entry(), 0..30),
            shuffles in prop::collection::vec(any::<u64>(), 1..5),
        ) {
            let mut store = BTreeMap::new();
            let mut minted = 0usize;
            ingest(&mut store, &mut minted, &bank);
            let after_first = minted;
            for seed in shuffles {
                let mut pass = bank.clone();
                // deterministic shuffle
                let n = pass.len();
                let mut s = seed;
                for i in (1..n).rev() {
                    s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    let j = (s >> 33) as usize % (i + 1);
                    pass.swap(i, j);
                }
                ingest(&mut store, &mut minted, &pass);
            }
            prop_assert_eq!(minted, after_first);
            prop_assert_eq!(minted, bank.len());
        }

        /// Overlapping windows (day ranges that share days) over a bank that only grows
        /// produce exactly one stored record per bank row, never more.
        #[test]
        fn overlapping_windows_store_each_row_once(
            bank in prop::collection::vec(arb_entry(), 0..40),
            overlap in 0u32..4,
        ) {
            let mut store = BTreeMap::new();
            let mut minted = 0usize;
            // Windows [1..=2], [2-overlap..=3], [3-overlap..=5] etc, always full days.
            let mut from = 1u32;
            for to in [2u32, 3, 4, 5] {
                let pass = by_day(&bank, from.max(1), to);
                ingest(&mut store, &mut minted, &pass);
                from = to.saturating_sub(overlap).max(1);
            }
            // Full deep re-read at the end.
            ingest(&mut store, &mut minted, &by_day(&bank, 1, 5));
            prop_assert_eq!(minted, bank.len());
            let distinct: BTreeSet<_> = assign_keys("acc", &bank).into_iter().collect();
            prop_assert_eq!(store.len(), distinct.len());
        }

        /// A later pass that sees one more identical copy inserts exactly one new record.
        #[test]
        fn new_identical_copy_inserts_once(row in arb_entry(), copies in 1usize..5) {
            let mut store = BTreeMap::new();
            let mut minted = 0usize;
            let pass: Vec<Entry> = std::iter::repeat_n(row.clone(), copies).collect();
            ingest(&mut store, &mut minted, &pass);
            let mut pass2 = pass.clone();
            pass2.push(row);
            ingest(&mut store, &mut minted, &pass2);
            ingest(&mut store, &mut minted, &pass2);
            prop_assert_eq!(minted, copies + 1);
        }
    }
}
