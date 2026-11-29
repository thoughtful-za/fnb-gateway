//! Africa/Johannesburg is a fixed UTC+2 zone with no daylight saving, so a fixed offset is exact.

use chrono::{DateTime, Duration, FixedOffset, NaiveDate, Utc};

pub fn jhb() -> FixedOffset {
    FixedOffset::east_opt(2 * 3600).expect("valid offset")
}

pub fn jhb_today(now: DateTime<Utc>) -> NaiveDate {
    now.with_timezone(&jhb()).date_naive()
}

pub fn parse_date(s: &str) -> Option<NaiveDate> {
    // FNB documents valueDate as "date and time" but formats it yyyy-mm-dd; accept a datetime
    // by taking the date part only. The raw string is still what gets hashed and stored.
    let head = s.get(0..10)?;
    NaiveDate::parse_from_str(head, "%Y-%m-%d").ok()
}

pub fn fmt_date(d: NaiveDate) -> String {
    d.format("%Y-%m-%d").to_string()
}

pub fn rfc3339(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

pub fn rfc3339_jhb(t: DateTime<Utc>) -> String {
    t.with_timezone(&jhb())
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, false)
}

pub fn days(n: i64) -> Duration {
    Duration::days(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn jhb_date_rolls_at_22_utc() {
        let t = Utc.with_ymd_and_hms(2026, 11, 29, 21, 59, 0).unwrap();
        assert_eq!(fmt_date(jhb_today(t)), "2026-11-29");
        let t = Utc.with_ymd_and_hms(2026, 11, 29, 22, 0, 0).unwrap();
        assert_eq!(fmt_date(jhb_today(t)), "2026-11-30");
    }

    #[test]
    fn parse_date_accepts_datetime() {
        assert_eq!(
            parse_date("2026-11-27T10:00:00").map(fmt_date).as_deref(),
            Some("2026-11-27")
        );
        assert!(parse_date("27/11/2026").is_none());
    }
}
