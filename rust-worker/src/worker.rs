use crate::config::Config;
use crate::heartbeat::wait_for_active_claim;
use crate::models::{DeliveryResult, DeliveryTask};

use anyhow::Result;
use reqwest::Client;
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tracing::{info, warn};

const MAX_RESPONSE_BODY_CHARS: usize = 2_000;
const CALLBACK_RETRY_SECONDS: u64 = 5;

fn truncate_response_body(body: String) -> String {
    body.chars().take(MAX_RESPONSE_BODY_CHARS).collect()
}

fn delivery_idempotency_key(delivery_id: i64) -> String {
    format!("hookrelay-delivery-{delivery_id}")
}

pub async fn process_delivery(client: &Client, config: &Config, task: &DeliveryTask) -> Result<()> {
    if !wait_for_active_claim(client, config, task).await {
        return Ok(());
    }

    let started = Instant::now();

    // Send the business event to the destination webhook.
    let event_body = json!({
        "event_id": task.event_id,
        "event_type": &task.event_type,
        "payload": &task.payload,
    });

    let attempt_id = uuid::Uuid::new_v4();

    // Keep the key stable across Kafka replays of this logical delivery.
    let idempotency_key = delivery_idempotency_key(task.delivery_id);

    let result = match client
        .post(&task.webhook_url)
        .header("Idempotency-Key", &idempotency_key)
        .json(&event_body)
        .send()
        .await
    {
        Ok(response) => {
            let status = response.status();

            let body = response
                .text()
                .await
                .unwrap_or_else(|error| format!("Could not read receiver response: {error}"));

            let success = status.is_success();

            DeliveryResult {
                attempt_id,
                claim_token: task.claim_token,
                success,
                http_status_code: Some(status.as_u16()),
                response_time_ms: started.elapsed().as_millis() as u64,
                response_body: truncate_response_body(body),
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
    };

    // Report the result to the existing Django delivery-result endpoint.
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
                let body = response.text().await.unwrap_or_default();
                let body = truncate_response_body(body);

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
