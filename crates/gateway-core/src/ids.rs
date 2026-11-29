//! Opaque gateway identifiers. ULIDs are random and time-ordered; they are never reused and
//! never derived from bank data, so they cannot be recomputed (the store is authoritative).

pub fn new_transaction_id() -> String {
    format!("gt_{}", ulid::Ulid::new())
}

pub fn new_event_id() -> String {
    format!("ev_{}", ulid::Ulid::new())
}

pub fn new_account_id() -> String {
    format!("acc_{}", ulid::Ulid::new())
}

pub fn is_transaction_id(s: &str) -> bool {
    s.starts_with("gt_")
        && s.len() <= 64
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
