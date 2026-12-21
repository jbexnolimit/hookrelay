use crate::config::Config;
use crate::heartbeat::wait_for_active_claim;
use crate::models::{DeliveryResult, DeliveryTask};
use crate::webhook_support::read_bounded_response_body;

use anyhow::Result;
use reqwest::Client;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tracing::{info, warn};

const CALLBACK_RETRY_SECONDS: u64 = 5;

pub async fn report_delivery_result(
    client: &Client,
    config: &Config,
    task: &DeliveryTask,
    result: &DeliveryResult,
) -> Result<()> {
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
            .json(result)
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
