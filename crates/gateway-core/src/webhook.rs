//! Webhook signing. The signed message is `"{timestamp}.{raw body}"` with HMAC-SHA256, sent as:
//!
//! - `X-Gateway-Timestamp`: unix seconds
//! - `X-Gateway-Key-Id`: id of the key in Secrets Manager (rotation-friendly)
//! - `X-Gateway-Signature`: `v1=<lowercase hex>`
//! - `X-Gateway-Event-Id`: the envelope `eventId`
//!
//! Consumers recompute the HMAC over the exact bytes received and reject timestamps older than
//! their tolerance (recommended 300 s).

use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

pub const HEADER_TIMESTAMP: &str = "X-Gateway-Timestamp";
pub const HEADER_KEY_ID: &str = "X-Gateway-Key-Id";
pub const HEADER_SIGNATURE: &str = "X-Gateway-Signature";
pub const HEADER_EVENT_ID: &str = "X-Gateway-Event-Id";

pub fn sign(key: &[u8], timestamp: i64, body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac accepts any key length");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    format!("v1={}", hex::encode(mac.finalize().into_bytes()))
}

/// Verifies a signature in constant time and checks the timestamp tolerance.
pub fn verify(
    key: &[u8],
    timestamp: i64,
    body: &[u8],
    signature: &str,
    now: i64,
    tolerance_secs: i64,
) -> bool {
    if (now - timestamp).abs() > tolerance_secs {
        return false;
    }
    let Some(hexsig) = signature.strip_prefix("v1=") else {
        return false;
    };
    let Ok(bytes) = hex::decode(hexsig) else {
        return false;
    };
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac accepts any key length");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    mac.verify_slice(&bytes).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vector() {
        // RFC 4231-style sanity: deterministic output for a fixed key and message.
        let s = sign(b"secret", 1700000000, b"{\"a\":1}");
        assert!(s.starts_with("v1="));
        assert_eq!(s.len(), 3 + 64);
        assert_eq!(s, sign(b"secret", 1700000000, b"{\"a\":1}"));
    }

    #[test]
    fn verify_roundtrip_and_rejections() {
        let s = sign(b"k", 100, b"body");
        assert!(verify(b"k", 100, b"body", &s, 150, 300));
        assert!(!verify(b"k", 100, b"body2", &s, 150, 300));
        assert!(!verify(b"k2", 100, b"body", &s, 150, 300));
        assert!(!verify(b"k", 100, b"body", &s, 1000, 300), "stale");
        assert!(
            !verify(b"k", 101, b"body", &s, 150, 300),
            "timestamp is signed"
        );
    }
}
