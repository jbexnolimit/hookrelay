use anyhow::{Context, Result};
use hmac::{Hmac, Mac};
use reqwest::Response;
use sha2::Sha256;

pub(crate) const MAX_RESPONSE_BODY_CHARS: usize = 2_000;
const MAX_RESPONSE_BODY_BYTES: usize = 8 * 1024;

#[cfg(test)]
pub(crate) fn truncate_response_body(body: String) -> String {
    body.chars().take(MAX_RESPONSE_BODY_CHARS).collect()
}

pub(crate) async fn read_bounded_response_body(mut response: Response) -> String {
    let mut bytes = Vec::with_capacity(MAX_RESPONSE_BODY_BYTES.min(1024));

    while bytes.len() < MAX_RESPONSE_BODY_BYTES {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = MAX_RESPONSE_BODY_BYTES - bytes.len();
                bytes.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                if chunk.len() >= remaining {
                    break;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }

    String::from_utf8_lossy(&bytes)
        .chars()
        .take(MAX_RESPONSE_BODY_CHARS)
        .collect()
}

pub(crate) fn delivery_idempotency_key(delivery_id: i64) -> String {
    format!("hookrelay-delivery-{delivery_id}")
}

pub(crate) fn webhook_signature(
    secret: &str,
    timestamp: &str,
    delivery_id: i64,
    body: &[u8],
) -> Result<String> {
    let message = format!("{timestamp}.{delivery_id}.");
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).context("Invalid webhook signing key")?;
    mac.update(message.as_bytes());
    mac.update(body);
    Ok(format!("v1={}", hex::encode(mac.finalize().into_bytes())))
}
