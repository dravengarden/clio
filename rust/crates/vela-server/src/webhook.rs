//! Deterministic HMAC-SHA256 signing and constant-time verification for
//! outbound Vela webhooks (`spec/openapi.yaml`).

use hmac::{Hmac, Mac};
use sha2::Sha256;
use thiserror::Error;
use vela_core::{MAX_WEBHOOK_PAYLOAD_BYTES, WebhookEvent};

type HmacSha256 = Hmac<Sha256>;

pub const HEADER_DELIVERY_ID: &str = "X-Vela-Delivery-Id";
pub const HEADER_TIMESTAMP: &str = "X-Vela-Timestamp";
pub const HEADER_SIGNATURE: &str = "X-Vela-Signature";

pub const LEGACY_HEADER_DELIVERY_ID: &str = "X-Clio-Delivery-Id";
pub const LEGACY_HEADER_TIMESTAMP: &str = "X-Clio-Timestamp";
pub const LEGACY_HEADER_SIGNATURE: &str = "X-Clio-Signature";

/// Resolve a webhook header accepting the canonical `X-Vela-*` name or its
/// legacy `X-Clio-*` transition alias, rejecting conflicting dual values.
pub fn resolve_compat_header<'a>(
    primary: Option<&'a str>,
    legacy: Option<&'a str>,
) -> Result<Option<&'a str>, VerifyError> {
    match (primary, legacy) {
        (Some(p), Some(l)) if p != l => Err(VerifyError::ConflictingHeaders),
        (Some(p), _) => Ok(Some(p)),
        (None, Some(l)) => Ok(Some(l)),
        (None, None) => Ok(None),
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum VerifyError {
    #[error("conflicting X-Vela-* and legacy X-Clio-* headers")]
    ConflictingHeaders,
    #[error("invalid timestamp header")]
    InvalidTimestamp,
    #[error("timestamp outside allowed replay window ({skew_seconds}s > {max_skew_seconds}s)")]
    TimestampSkew {
        skew_seconds: u64,
        max_skew_seconds: u64,
    },
    #[error("invalid signature format (expected sha256=<64-lowercase-hex>)")]
    InvalidSignatureFormat,
    #[error("signature mismatch")]
    SignatureMismatch,
    #[error("invalid webhook event JSON: {0}")]
    InvalidPayload(String),
    #[error("X-Vela-Delivery-Id header does not match authenticated body event_id")]
    DeliveryIdMismatch,
    #[error("raw webhook body exceeds {MAX_WEBHOOK_PAYLOAD_BYTES} bytes")]
    PayloadTooLarge,
}

/// Compute `X-Vela-Signature` (`sha256=<64-lowercase-hex>`) for `"{timestamp}.{raw_body}"`.
#[must_use]
pub fn sign_webhook(secret: &[u8], timestamp: &str, raw_body: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(raw_body);
    let digest = mac.finalize().into_bytes();
    let mut out = String::with_capacity(7 + 64);
    out.push_str("sha256=");
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Verify payload size (`<= 4096` bytes), `X-Vela-Timestamp` replay window, and
/// `X-Vela-Signature` in constant time before hashing.
///
/// Receivers that also want schema validation and `X-Vela-Delivery-Id == event_id`
/// verification should call [`verify_and_parse_webhook`].
pub fn verify_webhook(
    secret: &[u8],
    timestamp: &str,
    signature_header: &str,
    raw_body: &[u8],
    now_unix_seconds: u64,
    max_skew_seconds: u64,
) -> Result<(), VerifyError> {
    if raw_body.len() > MAX_WEBHOOK_PAYLOAD_BYTES {
        return Err(VerifyError::PayloadTooLarge);
    }
    // Match OpenAPI contract (`^[0-9]{10,13}$`): no whitespace, sign, or excessive zeros (#27).
    if !(10..=13).contains(&timestamp.len()) || !timestamp.bytes().all(|b| b.is_ascii_digit()) {
        return Err(VerifyError::InvalidTimestamp);
    }
    let ts: u64 = timestamp
        .parse()
        .map_err(|_| VerifyError::InvalidTimestamp)?;
    let skew = now_unix_seconds.abs_diff(ts);
    if skew > max_skew_seconds {
        return Err(VerifyError::TimestampSkew {
            skew_seconds: skew,
            max_skew_seconds,
        });
    }
    let hex_part = signature_header
        .strip_prefix("sha256=")
        .ok_or(VerifyError::InvalidSignatureFormat)?;
    if hex_part.len() != 64 {
        return Err(VerifyError::InvalidSignatureFormat);
    }
    let provided = decode_lower_hex(hex_part).ok_or(VerifyError::InvalidSignatureFormat)?;
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(raw_body);
    mac.verify_slice(&provided)
        .map_err(|_| VerifyError::SignatureMismatch)
}

/// Verify timestamp skew, constant-time HMAC signature, payload schema, and
/// exact equality between `X-Vela-Delivery-Id` and the authenticated `event_id`.
pub fn verify_and_parse_webhook(
    secret: &[u8],
    delivery_id_header: &str,
    timestamp: &str,
    signature_header: &str,
    raw_body: &[u8],
    now_unix_seconds: u64,
    max_skew_seconds: u64,
) -> Result<WebhookEvent, VerifyError> {
    if raw_body.len() > MAX_WEBHOOK_PAYLOAD_BYTES {
        return Err(VerifyError::PayloadTooLarge);
    }
    verify_webhook(
        secret,
        timestamp,
        signature_header,
        raw_body,
        now_unix_seconds,
        max_skew_seconds,
    )?;
    let event: WebhookEvent =
        serde_json::from_slice(raw_body).map_err(|e| VerifyError::InvalidPayload(e.to_string()))?;
    event
        .validate()
        .map_err(|e| VerifyError::InvalidPayload(e.to_string()))?;
    if delivery_id_header != event.event_id {
        return Err(VerifyError::DeliveryIdMismatch);
    }
    Ok(event)
}

fn decode_lower_hex(hex: &str) -> Option<Vec<u8>> {
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::collections::BTreeMap;

    #[derive(Deserialize)]
    struct SignedVector {
        secret: String,
        headers: BTreeMap<String, String>,
        raw_body: String,
        event: WebhookEvent,
    }

    #[test]
    fn matches_deterministic_openapi_signing_vector() {
        let vec: SignedVector =
            serde_json::from_str(include_str!("webhook_vector.json")).expect("parse vector");

        let did = &vec.headers[HEADER_DELIVERY_ID];
        let ts = &vec.headers[HEADER_TIMESTAMP];
        let expected_sig = &vec.headers[HEADER_SIGNATURE];
        let computed = sign_webhook(vec.secret.as_bytes(), ts, vec.raw_body.as_bytes());
        assert_eq!(&computed, expected_sig);

        let ts_num: u64 = ts.parse().unwrap();
        let parsed = verify_and_parse_webhook(
            vec.secret.as_bytes(),
            did,
            ts,
            expected_sig,
            vec.raw_body.as_bytes(),
            ts_num + 10,
            300,
        )
        .unwrap();
        assert_eq!(parsed, vec.event);

        assert_eq!(
            verify_and_parse_webhook(
                vec.secret.as_bytes(),
                "forged-delivery-id",
                ts,
                expected_sig,
                vec.raw_body.as_bytes(),
                ts_num,
                300,
            ),
            Err(VerifyError::DeliveryIdMismatch)
        );
        assert_eq!(
            verify_webhook(
                vec.secret.as_bytes(),
                ts,
                expected_sig,
                vec.raw_body.as_bytes(),
                ts_num + 301,
                300,
            ),
            Err(VerifyError::TimestampSkew {
                skew_seconds: 301,
                max_skew_seconds: 300,
            })
        );
        assert_eq!(
            verify_webhook(
                b"wrong-secret",
                ts,
                expected_sig,
                vec.raw_body.as_bytes(),
                ts_num,
                300,
            ),
            Err(VerifyError::SignatureMismatch)
        );
    }
}

#[test]
fn verify_webhook_rejects_oversized_body_before_hashing() {
    let big = vec![b'a'; MAX_WEBHOOK_PAYLOAD_BYTES + 1];
    let err = verify_webhook(
        b"secret",
        "1796000000",
        "sha256=00",
        &big,
        1_796_000_000,
        300,
    )
    .unwrap_err();
    assert!(matches!(err, VerifyError::PayloadTooLarge));
}

#[cfg(test)]
#[test]
fn verify_webhook_enforces_exact_10_to_13_ascii_digit_timestamp() {
    let secret = b"test-secret";
    let body = b"{}";
    for bad_ts in ["+1796000000", " 1796000000", "00001796000000", "12345"] {
        let sig = sign_webhook(secret, bad_ts, body);
        assert_eq!(
            verify_webhook(secret, bad_ts, &sig, body, 1_796_000_000, 300),
            Err(VerifyError::InvalidTimestamp),
            "expected InvalidTimestamp for `{bad_ts}`"
        );
    }
}

#[cfg(test)]
#[test]
fn resolve_compat_header_accepts_legacy_and_rejects_conflicts() {
    assert_eq!(resolve_compat_header(Some("a"), None), Ok(Some("a")));
    assert_eq!(resolve_compat_header(None, Some("a")), Ok(Some("a")));
    assert_eq!(resolve_compat_header(Some("a"), Some("a")), Ok(Some("a")));
    assert_eq!(resolve_compat_header(None, None), Ok(None));
    assert_eq!(
        resolve_compat_header(Some("a"), Some("b")),
        Err(VerifyError::ConflictingHeaders)
    );
}
