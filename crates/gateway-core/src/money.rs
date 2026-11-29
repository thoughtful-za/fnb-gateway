//! Exact decimal-string to integer-cents conversion. Never rounds: the Spec says 2 decimals,
//! the YAML pattern allows up to 5, so extra digits are accepted only when they are zeros.

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MoneyError {
    #[error("empty amount")]
    Empty,
    #[error("amount is not a plain decimal")]
    NotDecimal,
    #[error("amount has more than 2 significant decimal places")]
    SubCent,
    #[error("amount out of range")]
    Overflow,
    #[error("currency must be a 3-letter ISO code")]
    Currency,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Money {
    pub cents: i64,
}

/// Parses a non-negative bank decimal string such as `"1000.50"` into cents.
pub fn parse_cents(raw: &str) -> Result<i64, MoneyError> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(MoneyError::Empty);
    }
    let (int_part, frac_part) = match s.split_once('.') {
        Some((i, f)) => (i, f),
        None => (s, ""),
    };
    if int_part.is_empty()
        || int_part.len() > 13
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || frac_part.len() > 5
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
        || (s.contains('.') && frac_part.is_empty())
    {
        return Err(MoneyError::NotDecimal);
    }
    let (cents_digits, rest) = if frac_part.len() > 2 {
        frac_part.split_at(2)
    } else {
        (frac_part, "")
    };
    if rest.bytes().any(|b| b != b'0') {
        return Err(MoneyError::SubCent);
    }
    let units: i64 = int_part.parse().map_err(|_| MoneyError::Overflow)?;
    let mut frac: i64 = if cents_digits.is_empty() {
        0
    } else {
        cents_digits.parse().unwrap_or(0)
    };
    if cents_digits.len() == 1 {
        frac *= 10;
    }
    units
        .checked_mul(100)
        .and_then(|v| v.checked_add(frac))
        .ok_or(MoneyError::Overflow)
}

pub fn validate_currency(c: &str) -> Result<(), MoneyError> {
    if c.len() == 3 && c.bytes().all(|b| b.is_ascii_uppercase()) {
        Ok(())
    } else {
        Err(MoneyError::Currency)
    }
}

/// Formats cents as a 2-decimal string (used by the mock feed).
pub fn format_cents(cents: i64) -> String {
    let sign = if cents < 0 { "-" } else { "" };
    let a = cents.unsigned_abs();
    format!("{sign}{}.{:02}", a / 100, a % 100)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn parses_valid() {
        assert_eq!(parse_cents("1000.50"), Ok(100050));
        assert_eq!(parse_cents("1000.5"), Ok(100050));
        assert_eq!(parse_cents("1000"), Ok(100000));
        assert_eq!(parse_cents("0.01"), Ok(1));
        assert_eq!(parse_cents("12.34000"), Ok(1234));
    }

    #[test]
    fn rejects_invalid() {
        assert_eq!(parse_cents(""), Err(MoneyError::Empty));
        assert_eq!(parse_cents("1.005"), Err(MoneyError::SubCent));
        assert_eq!(parse_cents("-1.00"), Err(MoneyError::NotDecimal));
        assert_eq!(parse_cents("1,00"), Err(MoneyError::NotDecimal));
        assert_eq!(parse_cents("1."), Err(MoneyError::NotDecimal));
        assert_eq!(parse_cents(".5"), Err(MoneyError::NotDecimal));
        assert_eq!(parse_cents("1e3"), Err(MoneyError::NotDecimal));
        assert_eq!(
            parse_cents("12345678901234.00"),
            Err(MoneyError::NotDecimal)
        );
    }

    #[test]
    fn currency() {
        assert!(validate_currency("ZAR").is_ok());
        assert!(validate_currency("zar").is_err());
    }

    proptest! {
        #[test]
        fn roundtrip(c in 0i64..9_999_999_999_999i64) {
            prop_assert_eq!(parse_cents(&format_cents(c)), Ok(c));
        }
    }
}
