use crate::config::Config;
use crate::heartbeat::wait_for_active_claim;
use crate::models::{DeliveryResult, DeliveryTask};

use anyhow::{Context, Result, bail};
use hmac::{Hmac, Mac};
use reqwest::{Client, Response, Url, redirect::Policy};
use serde_json::json;
use sha2::Sha256;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::lookup_host;
use tokio::time::sleep;
use tracing::{info, warn};

const MAX_RESPONSE_BODY_CHARS: usize = 2_000;
const MAX_RESPONSE_BODY_BYTES: usize = 8 * 1024;
const CALLBACK_RETRY_SECONDS: u64 = 5;
const MAX_CONNECT_TIMEOUT_SECONDS: u64 = 5;

#[cfg(test)]
fn truncate_response_body(body: String) -> String {
    body.chars().take(MAX_RESPONSE_BODY_CHARS).collect()
}

async fn read_bounded_response_body(mut response: Response) -> String {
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

fn delivery_idempotency_key(delivery_id: i64) -> String {
    format!("hookrelay-delivery-{delivery_id}")
}

fn webhook_signature(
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

async fn fetch_signing_secret(
    client: &Client,
    config: &Config,
    task: &DeliveryTask,
) -> Result<String> {
    let url = format!(
        "{}/api/deliveries/{}/signing-secret/",
        config.django_api_base_url.trim_end_matches('/'),
        task.delivery_id,
    );
    let response = client
        .post(url)
        .header("X-HookRelay-Worker-Secret", &config.worker_secret)
        .json(&json!({"claim_token": task.claim_token}))
        .send()
        .await
        .context("Failed to retrieve webhook signing secret")?
        .error_for_status()
        .context("Webhook signing secret request was rejected")?;

    let data: serde_json::Value = response
        .json()
        .await
        .context("Invalid signing-secret API response")?;
    data.get("signing_secret")
        .and_then(serde_json::Value::as_str)
        .filter(|secret| !secret.is_empty())
        .map(str::to_owned)
        .context("Signing-secret API response did not contain a secret")
}

// Conservative IPv4 policy: reject private, local, shared, documentation,
// benchmarking, protocol-assignment, multicast, and reserved ranges.
fn is_public_ipv4(address: Ipv4Addr) -> bool {
    let octets = address.octets();

    !(address.is_private()
        || address.is_loopback()
        || address.is_link_local()
        || address.is_unspecified()
        || address.is_multicast()
        || address == Ipv4Addr::BROADCAST
        || octets[0] == 0
        || octets[0] >= 240
        || (octets[0] == 100 && (octets[1] & 0xc0) == 0x40) // 100.64.0.0/10
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0)
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 2)
        || (octets[0] == 192 && octets[1] == 88 && octets[2] == 99)
        || (octets[0] == 198 && (octets[1] == 18 || octets[1] == 19))
        || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100)
        || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113))
}

fn is_public_ipv6(address: Ipv6Addr) -> bool {
    if let Some(mapped) = address.to_ipv4_mapped() {
        return is_public_ipv4(mapped);
    }

    let segments = address.segments();

    // Require global-unicast space 2000::/3, then conservatively exclude
    // special-purpose, documentation, transition, and benchmarking ranges.
    (segments[0] & 0xe000) == 0x2000
        && !(segments[0] == 0x2001 && segments[1] <= 0x01ff) // 2001::/23
        && !(segments[0] == 0x2001 && segments[1] == 0x0db8) // documentation
        && segments[0] != 0x2002 // 6to4 transition
        && !(segments[0] == 0x3fff && (segments[1] & 0xf000) == 0) // documentation
}

fn is_public_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_public_ipv4(address),
        IpAddr::V6(address) => is_public_ipv6(address),
    }
}

async fn build_webhook_client(
    destination: &str,
    timeout_seconds: u64,
    allow_private_destinations: bool,
) -> Result<Client> {
    let url = Url::parse(destination).context("Webhook destination URL is malformed")?;

    if !matches!(url.scheme(), "http" | "https") {
        bail!("Webhook destination must use HTTP or HTTPS");
    }
    if !url.username().is_empty() || url.password().is_some() {
        bail!("Webhook destination must not contain embedded credentials");
    }

    let host = url
        .host_str()
        .context("Webhook destination must include a hostname")?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();

    let port = url
        .port_or_known_default()
        .context("Webhook destination must include a valid port")?;

    // Resolve once and validate every answer. Pin those addresses in reqwest
    // so a later DNS answer cannot silently change the connection destination.
    let resolved: Vec<SocketAddr> = lookup_host((host.as_str(), port))
        .await
        .context("Could not resolve webhook destination hostname")?
        .collect();

    if resolved.is_empty() {
        bail!("Webhook destination hostname did not resolve to any addresses");
    }

    if !allow_private_destinations && resolved.iter().any(|address| !is_public_ip(address.ip())) {
        bail!("Webhook destination resolves to a non-public IP address");
    }

    let is_ip_literal = host.parse::<IpAddr>().is_ok();
    let pinned_addresses: Vec<SocketAddr> = resolved
        .iter()
        .map(|address| SocketAddr::new(address.ip(), 0))
        .collect();

    let connect_timeout =
        Duration::from_secs(timeout_seconds.clamp(1, MAX_CONNECT_TIMEOUT_SECONDS));

    let mut builder = Client::builder()
        .timeout(Duration::from_secs(timeout_seconds))
        .connect_timeout(connect_timeout)
        .redirect(Policy::none())
        // Avoid environment-configured proxies bypassing destination checks.
        .no_proxy();

    if !is_ip_literal {
        builder = builder.resolve_to_addrs(&host, &pinned_addresses);

        let normalized_host = host.trim_end_matches('.');
        if normalized_host != host {
            builder = builder.resolve_to_addrs(normalized_host, &pinned_addresses);
        }
    }

    builder
        .build()
        .context("Failed to create restricted webhook HTTP client")
}

pub async fn process_delivery(client: &Client, config: &Config, task: &DeliveryTask) -> Result<()> {
    let opted_in =
        std::env::var("HOOKRELAY_DEV_ALLOW_PRIVATE_WEBHOOK_DESTINATIONS").as_deref() == Ok("true");
    let allow_private = opted_in
        && Url::parse(&task.webhook_url)
            .ok()
            .and_then(|url| url.host_str().map(str::to_owned))
            .is_some_and(|host| host.eq_ignore_ascii_case("mock-receiver"));
    process_delivery_with_policy(client, config, task, allow_private).await
}

#[cfg(test)]
mod private_destination_dev_policy_tests {
    use reqwest::Url;

    fn allowed(destination: &str, opted_in: bool) -> bool {
        opted_in
            && Url::parse(destination)
                .ok()
                .and_then(|url| url.host_str().map(str::to_owned))
                .is_some_and(|host| host.eq_ignore_ascii_case("mock-receiver"))
    }

    #[test]
    fn requires_explicit_opt_in_for_mock_receiver() {
        assert!(!allowed("http://mock-receiver:8080/test", false));
        assert!(allowed("http://mock-receiver:8080/test", true));
    }

    #[test]
    fn opt_in_does_not_allow_other_hosts_or_invalid_urls() {
        assert!(!allowed("http://api:8000/test", true));
        assert!(!allowed("http://example.com/test", true));
        assert!(!allowed("not-a-url", true));
    }
}

// Tests explicitly opt into loopback destinations for their local mock server.
// This helper is compiled only for tests and cannot enable a production bypass.
#[cfg(test)]
pub(super) async fn process_delivery_allow_private_destinations_for_test(
    client: &Client,
    config: &Config,
    task: &DeliveryTask,
) -> Result<()> {
    process_delivery_with_policy(client, config, task, true).await
}

async fn process_delivery_with_policy(
    client: &Client,
    config: &Config,
    task: &DeliveryTask,
    allow_private_destinations: bool,
) -> Result<()> {
    if !wait_for_active_claim(client, config, task).await {
        return Ok(());
    }

    let started = Instant::now();
    let event_body = serde_json::to_vec(&json!({
        "event_id": task.event_id,
        "event_type": &task.event_type,
        "payload": &task.payload,
    }))
    .context("Failed to serialize webhook payload")?;

    let attempt_id = uuid::Uuid::new_v4();
    let idempotency_key = delivery_idempotency_key(task.delivery_id);

    let result = match (
        fetch_signing_secret(client, config, task).await,
        build_webhook_client(
            &task.webhook_url,
            config.http_timeout_seconds,
            allow_private_destinations,
        )
        .await,
    ) {
        (Ok(signing_secret), Ok(webhook_client)) => {
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .context("System clock is before Unix epoch")?
                .as_secs()
                .to_string();
            let signature =
                webhook_signature(&signing_secret, &timestamp, task.delivery_id, &event_body)?;

            match webhook_client
                .post(&task.webhook_url)
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", &idempotency_key)
                .header("X-HookRelay-Timestamp", &timestamp)
                .header("X-HookRelay-Signature", signature)
                .header("X-HookRelay-Delivery", task.delivery_id.to_string())
                .body(event_body)
                .send()
                .await
            {
                Ok(response) => {
                    let status = response.status();
                    let body = read_bounded_response_body(response).await;
                    let success = status.is_success();

                    DeliveryResult {
                        attempt_id,
                        claim_token: task.claim_token,
                        success,
                        http_status_code: Some(status.as_u16()),
                        response_time_ms: started.elapsed().as_millis() as u64,
                        response_body: body,
                        error_message: if success {
                            String::new()
                        } else {
                            format!("Webhook returned HTTP {status}")
                        },
                    }
                }
                Err(error) => DeliveryResult {
                    attempt_id,
                    claim_token: task.claim_token,
                    success: false,
                    http_status_code: None,
                    response_time_ms: started.elapsed().as_millis() as u64,
                    response_body: String::new(),
                    error_message: error.to_string(),
                },
            }
        }
        (Err(error), _) => DeliveryResult {
            attempt_id,
            claim_token: task.claim_token,
            success: false,
            http_status_code: None,
            response_time_ms: started.elapsed().as_millis() as u64,
            response_body: String::new(),
            error_message: format!("Webhook signing-secret retrieval failed: {error:#}"),
        },
        (_, Err(error)) => DeliveryResult {
            attempt_id,
            claim_token: task.claim_token,
            success: false,
            http_status_code: None,
            response_time_ms: started.elapsed().as_millis() as u64,
            response_body: String::new(),
            error_message: format!("Webhook destination rejected: {error:#}"),
        },
    };

    // Internal Django requests deliberately use the separate internal client.
    let callback_url = format!(
        "{}/api/deliveries/{}/result/",
        config.django_api_base_url.trim_end_matches('/'),
        task.delivery_id,
    );

    let callback_started = Instant::now();
    let mut callback_attempt: u64 = 0;

    loop {
        if !wait_for_active_claim(client, config, task).await {
            return Ok(());
        }

        callback_attempt += 1;

        match client
            .post(&callback_url)
            .header("X-HookRelay-Worker-Secret", &config.worker_secret)
            .json(&result)
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => {
                info!(
                    delivery_id = task.delivery_id,
                    event_id = task.event_id,
                    success = result.success,
                    http_status = ?result.http_status_code,
                    callback_attempt,
                    callback_total_elapsed_ms = callback_started.elapsed().as_millis() as u64,
                    "Delivery result recorded by Django"
                );

                return Ok(());
            }
            Ok(response) => {
                let status = response.status();
                let body = read_bounded_response_body(response).await;

                warn!(
                    delivery_id = task.delivery_id,
                    callback_attempt,
                    callback_total_elapsed_ms = callback_started.elapsed().as_millis() as u64,
                    status = %status,
                    response = %body,
                    "Django rejected the delivery result; will retry"
                );
            }
            Err(error) => {
                warn!(
                    delivery_id = task.delivery_id,
                    callback_attempt,
                    callback_total_elapsed_ms = callback_started.elapsed().as_millis() as u64,
                    error = %error,
                    "Could not report delivery result to Django; will retry"
                );
            }
        }

        sleep(Duration::from_secs(CALLBACK_RETRY_SECONDS)).await;
    }
}

#[cfg(test)]
#[path = "tests/worker_tests.rs"]
mod tests;
