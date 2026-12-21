use crate::config::Config;
use crate::heartbeat::wait_for_active_claim;
use crate::models::{DeliveryResult, DeliveryTask};
use crate::webhook_client::build_webhook_client;
use crate::webhook_support::{
    delivery_idempotency_key, read_bounded_response_body, webhook_signature,
};

use anyhow::{Context, Result};
use reqwest::{Client, Url};
use serde_json::json;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;
use tracing::{info, warn};

const CALLBACK_RETRY_SECONDS: u64 = 5;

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
