//! Pure domain logic for FNB Gateway. Nothing in this crate performs IO, so all of it is
//! unit and property tested without AWS or the bank.

pub mod dedupe;
pub mod events;
pub mod fnb_wire;
pub mod ids;
pub mod mock;
pub mod money;
pub mod recon;
pub mod reversal;
pub mod search;
pub mod sync;
pub mod time;
pub mod txn;
pub mod webhook;

pub use money::{Money, MoneyError};
pub use txn::{CreditDebit, StoredTxn};
