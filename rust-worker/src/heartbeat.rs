use crate::config::Config;
use crate::models::DeliveryTask;

use reqwest::Client;
use serde_json::json;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{info, warn};

const HEARTBEAT_RETRY_SECONDS: u64 = 5;

enum HeartbeatStatus {
    Active,
    Inactive,
    Unavailable,
}

/// Verify the current Django claim before doing work or reporting a result.
/// An unavailable or malformed response never authorizes delivery progress.
async fn refresh_heartbeat(
    client: &Client,
    config: &Config,
    task: &DeliveryTask,
) -> HeartbeatStatus {
    let heartbeat_url = format!(
        "{}/api/deliveries/{}/heartbeat/",
        config.django_api_base_url.trim_end_matches('/'),
        task.delivery_id,
    );

    match client
        .post(&heartbeat_url)
        .header("X-HookRelay-Worker-Secret", &config.worker_secret)
        .json(&json!({ "claim_token": task.claim_token }))
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => {
            match response.json::<serde_json::Value>().await {
                Ok(body) => match body.get("active").and_then(|value| value.as_bool()) {
                    Some(true) => HeartbeatStatus::Active,
                    Some(false) => {
                        info!(
                            delivery_id = task.delivery_id,
                            "Delivery claim is no longer active; stopping worker"
                        );
                        HeartbeatStatus::Inactive
                    }
                    None => {
                        warn!(
                            delivery_id = task.delivery_id,
                            "Heartbeat response omitted the active flag; retrying"
                        );
                        HeartbeatStatus::Unavailable
                    }
                },
                Err(error) => {
                    warn!(
                        delivery_id = task.delivery_id,
                        error = %error,
                        "Could not parse heartbeat response; retrying"
                    );
                    HeartbeatStatus::Unavailable
                }
            }
        }
        Ok(response) => {
            warn!(
                delivery_id = task.delivery_id,
                status = %response.status(),
                "Heartbeat request was rejected; retrying"
            );
            HeartbeatStatus::Unavailable
        }
        Err(error) => {
            warn!(
                delivery_id = task.delivery_id,
                error = %error,
                "Could not refresh worker heartbeat; retrying"
            );
            HeartbeatStatus::Unavailable
        }
    }
}

/// Wait until the claim is active, or stop if Django confirms it is inactive.
pub async fn wait_for_active_claim(client: &Client, config: &Config, task: &DeliveryTask) -> bool {
    loop {
        match refresh_heartbeat(client, config, task).await {
            HeartbeatStatus::Active => return true,
            HeartbeatStatus::Inactive => return false,
            HeartbeatStatus::Unavailable => {
                sleep(Duration::from_secs(HEARTBEAT_RETRY_SECONDS)).await;
            }
        }
    }
}
