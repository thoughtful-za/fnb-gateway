//! Per-account sync state, health, poll windows and backoff.

use chrono::{DateTime, Duration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::time::{fmt_date, parse_date, rfc3339};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SyncHealth {
    #[default]
    NeverPolled,
    Ok,
    Degraded,
    Stalled,
    ReauthRequired,
    ConsentRevoked,
}

impl SyncHealth {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NeverPolled => "never_polled",
            Self::Ok => "ok",
            Self::Degraded => "degraded",
            Self::Stalled => "stalled",
            Self::ReauthRequired => "reauth_required",
            Self::ConsentRevoked => "consent_revoked",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SyncState {
    pub account_id: String,
    pub state: SyncHealth,
    pub last_attempt_at: Option<String>,
    pub last_successful_poll_at: Option<String>,
    /// Earliest booking date we hold a complete read for.
    pub covered_from: Option<String>,
    /// Latest booking date for which a complete pass (through the last page) succeeded.
    pub covered_through: Option<String>,
    pub error_class: Option<String>,
    pub consecutive_failures: u32,
    pub next_poll_not_before: Option<String>,
    pub last_deep_reread_date: Option<String>,
    pub poll_interval_seconds: u64,
}

impl SyncState {
    pub fn new(account_id: &str, poll_interval_seconds: u64) -> Self {
        Self {
            account_id: account_id.to_string(),
            poll_interval_seconds,
            ..Default::default()
        }
    }

    pub fn lag_seconds(&self, now: DateTime<Utc>) -> Option<i64> {
        let t = DateTime::parse_from_rfc3339(self.last_successful_poll_at.as_deref()?).ok()?;
        Some((now - t.with_timezone(&Utc)).num_seconds().max(0))
    }

    /// Health as seen by consumers: an `ok` state older than 3 poll intervals reads as stalled.
    pub fn effective_state(&self, now: DateTime<Utc>) -> SyncHealth {
        if self.state == SyncHealth::Ok {
            let limit = (self.poll_interval_seconds.max(60) * 3) as i64;
            if self.lag_seconds(now).map(|l| l > limit).unwrap_or(true) {
                return SyncHealth::Stalled;
            }
        }
        self.state
    }

    pub fn healthy(&self, now: DateTime<Utc>) -> bool {
        self.effective_state(now) == SyncHealth::Ok
    }

    pub fn to_json(&self, now: DateTime<Utc>) -> Value {
        let eff = self.effective_state(now);
        json!({
            "accountId": self.account_id,
            "state": eff.as_str(),
            "ok": eff == SyncHealth::Ok,
            "lastSuccessfulPollAt": self.last_successful_poll_at,
            "lastAttemptAt": self.last_attempt_at,
            "lagSeconds": self.lag_seconds(now),
            "coveredFrom": self.covered_from,
            "coveredThrough": self.covered_through,
            "errorClass": self.error_class,
            "pollIntervalSeconds": self.poll_interval_seconds,
            "nextPollNotBefore": self.next_poll_not_before,
        })
    }

    pub fn may_poll(&self, now: DateTime<Utc>) -> bool {
        match self
            .next_poll_not_before
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        {
            Some(t) => now >= t.with_timezone(&Utc),
            None => true,
        }
    }
}

/// Aggregated sync summary for list and search responses (locked contract item 3).
pub fn summary(states: &[SyncState], now: DateTime<Utc>) -> Value {
    let healthy = !states.is_empty() && states.iter().all(|s| s.healthy(now));
    let covered: Option<String> = if states.iter().all(|s| s.covered_through.is_some()) {
        states
            .iter()
            .filter_map(|s| s.covered_through.clone())
            .min()
    } else {
        None
    };
    let worst = states
        .iter()
        .map(|s| s.effective_state(now))
        .find(|s| *s != SyncHealth::Ok)
        .unwrap_or(if states.is_empty() {
            SyncHealth::NeverPolled
        } else {
            SyncHealth::Ok
        });
    json!({
        "state": worst.as_str(),
        "healthy": healthy,
        "coveredThrough": covered,
        "syncedAt": rfc3339(now),
        "accounts": states.iter().map(|s| s.to_json(now)).collect::<Vec<_>>(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollWindow {
    pub from: NaiveDate,
    pub to: NaiveDate,
    pub deep: bool,
    pub backfill: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct WindowConfig {
    pub overlap_days: i64,
    pub deep_reread_days: i64,
    pub backfill_days: i64,
    pub max_range_days: i64,
}

impl Default for WindowConfig {
    fn default() -> Self {
        Self {
            overlap_days: 3,
            deep_reread_days: 14,
            backfill_days: 7,
            max_range_days: 31,
        }
    }
}

/// Decides the next window. Initial pass: a backfill from `today - backfill_days`. Normal pass:
/// `coveredThrough - overlap` to today. Once per day: a deep re-read of `deep_reread_days`.
/// The range is clamped to `max_range_days` (the bank does not document a maximum range); a clamped
/// backfill continues from where it stopped on the next run.
pub fn next_window(s: &SyncState, today: NaiveDate, cfg: WindowConfig) -> PollWindow {
    let covered = s.covered_through.as_deref().and_then(parse_date);
    let backfill = covered.is_none();
    let deep = !backfill && s.last_deep_reread_date.as_deref() != Some(fmt_date(today).as_str());
    let from = match covered {
        None => today - Duration::days(cfg.backfill_days),
        Some(c) if deep => {
            (c - Duration::days(cfg.overlap_days)).min(today - Duration::days(cfg.deep_reread_days))
        }
        Some(c) => c - Duration::days(cfg.overlap_days),
    };
    let to = (from + Duration::days(cfg.max_range_days - 1)).min(today);
    PollWindow {
        from,
        to,
        deep,
        backfill,
    }
}

/// Exponential backoff with a cap, in seconds. `failures` counts consecutive failed passes.
pub fn backoff_seconds(failures: u32, base: u64, cap: u64) -> u64 {
    let exp = failures.saturating_sub(1).min(16);
    base.saturating_mul(1u64 << exp).min(cap)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn d(s: &str) -> NaiveDate {
        parse_date(s).unwrap()
    }

    #[test]
    fn windows() {
        let cfg = WindowConfig::default();
        let mut s = SyncState::new("a", 300);
        let w = next_window(&s, d("2026-11-29"), cfg);
        assert!(w.backfill);
        assert_eq!(fmt_date(w.from), "2026-11-22");
        s.covered_through = Some("2026-11-29".into());
        s.last_deep_reread_date = Some("2026-11-29".into());
        let w = next_window(&s, d("2026-11-29"), cfg);
        assert!(!w.deep && !w.backfill);
        assert_eq!(
            (fmt_date(w.from), fmt_date(w.to)),
            ("2026-11-26".into(), "2026-11-29".into())
        );
        let w = next_window(&s, d("2026-11-30"), cfg);
        assert!(w.deep);
        assert_eq!(fmt_date(w.from), "2026-11-16");
    }

    #[test]
    fn backoff_caps() {
        assert_eq!(backoff_seconds(1, 60, 3600), 60);
        assert_eq!(backoff_seconds(3, 60, 3600), 240);
        assert_eq!(backoff_seconds(30, 60, 3600), 3600);
    }

    #[test]
    fn stale_ok_reads_as_stalled() {
        let now = Utc.with_ymd_and_hms(2026, 11, 29, 12, 0, 0).unwrap();
        let mut s = SyncState::new("a", 300);
        s.state = SyncHealth::Ok;
        s.last_successful_poll_at = Some(rfc3339(now - Duration::seconds(100)));
        assert!(s.healthy(now));
        s.last_successful_poll_at = Some(rfc3339(now - Duration::seconds(1000)));
        assert_eq!(s.effective_state(now), SyncHealth::Stalled);
        let sum = summary(&[s], now);
        assert_eq!(sum["healthy"], false);
    }
}
