use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignatureError {
    MissingOrMalformed,
    TimestampExpired,
    InvalidSignature,
}

/// Computes lowercase hex HMAC-SHA256(secret, "<timestamp>.<raw_body>").
pub fn compute_signature_hex(secret: &str, timestamp: i64, raw_body: &[u8]) -> String {
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any size");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(raw_body);
    hex::encode(mac.finalize().into_bytes())
}

/// Verifies `X-Signature: t=<unix_seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>`
/// using constant-time byte comparison and a ±tolerance_seconds replay window.
pub fn verify_webhook_signature(
    header_value: &str,
    secret: &str,
    raw_body: &[u8],
    now_unix_secs: i64,
    tolerance_seconds: i64,
) -> Result<i64, SignatureError> {
    let mut timestamp: Option<i64> = None;
    let mut v1_sigs: Vec<String> = Vec::new();

    for part in header_value.split(',') {
        let trimmed = part.trim();
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        match k.trim() {
            "t" => {
                if let Ok(ts) = v.trim().parse::<i64>() {
                    timestamp = Some(ts);
                } else {
                    return Err(SignatureError::MissingOrMalformed);
                }
            }
            "v1" => {
                let sig = v.trim().to_ascii_lowercase();
                if !sig.is_empty() {
                    v1_sigs.push(sig);
                }
            }
            _ => {}
        }
    }

    let ts = timestamp.ok_or(SignatureError::MissingOrMalformed)?;
    if v1_sigs.is_empty() {
        return Err(SignatureError::MissingOrMalformed);
    }

    if (now_unix_secs - ts).abs() > tolerance_seconds {
        return Err(SignatureError::TimestampExpired);
    }

    let expected_hex = compute_signature_hex(secret, ts, raw_body);
    let expected_bytes = expected_hex.as_bytes();

    let mut matched = false;
    for candidate in &v1_sigs {
        let cand_bytes = candidate.as_bytes();
        if cand_bytes.len() == expected_bytes.len() && cand_bytes.ct_eq(expected_bytes).into() {
            matched = true;
        }
    }

    if matched {
        Ok(ts)
    } else {
        Err(SignatureError::InvalidSignature)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifies_valid_and_rejects_tampered_or_stale_signatures() {
        let secret = "whsec_aiopen_r2_test";
        let body = br#"{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"abc","amount":100}}"#;
        let now = 1_700_000_000;
        let sig = compute_signature_hex(secret, now, body);
        let header = format!("t={now}, v1={sig}");

        assert_eq!(
            verify_webhook_signature(&header, secret, body, now + 10, 300),
            Ok(now)
        );
        // Tampered whitespace fails HMAC
        let tampered = br#"{"id": "evt_1","type":"payment.succeeded","data":{"order_id":"abc","amount":100}}"#;
        assert_eq!(
            verify_webhook_signature(&header, secret, tampered, now + 10, 300),
            Err(SignatureError::InvalidSignature)
        );
        // Replayed outside 300s window fails
        assert_eq!(
            verify_webhook_signature(&header, secret, body, now + 301, 300),
            Err(SignatureError::TimestampExpired)
        );
    }
}
