use reqwest::Client;
use serde_json::json;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tracing::{error, info};
use uuid::Uuid;

const HEARTBEAT_INTERVAL_SECONDS: u64 = 10;

#[derive(Clone, Debug)]
pub struct KafkaTelemetry {
    pub status: String,
    pub consumer_lag: Option<u64>,
    pub assigned_partitions: Option<usize>,
}

impl Default for KafkaTelemetry {
    fn default() -> Self {
        Self {
            status: "unknown".to_string(),
            consumer_lag: None,
            assigned_partitions: None,
        }
    }
}

pub type SharedKafkaTelemetry = Arc<RwLock<KafkaTelemetry>>;

pub async fn run(
    client: Client,
    api_base_url: String,
    worker_secret: String,
    instance_id: Uuid,
    telemetry: SharedKafkaTelemetry,
) {
    let url = format!(
        "{}/api/worker/heartbeat/",
        api_base_url.trim_end_matches('/')
    );

    loop {
        let snapshot = telemetry
            .read()
            .map(|value| value.clone())
            .unwrap_or_default();

        let result = client
            .post(&url)
            .header("X-HookRelay-Worker-Secret", &worker_secret)
            .json(&json!({
                "instance_id": instance_id,
                "kafka_status": snapshot.status,
                "consumer_lag": snapshot.consumer_lag,
                "assigned_partitions": snapshot.assigned_partitions,
            }))
            .send()
            .await;

        match result {
            Ok(response) if response.status().is_success() => {
                info!(%instance_id, "Worker-instance heartbeat accepted");
            }
            Ok(response) => {
                error!(
                    %instance_id,
                    status = %response.status(),
                    "Worker-instance heartbeat rejected"
                );
            }
            Err(error) => {
                error!(
                    %instance_id,
                    error = %error,
                    "Worker-instance heartbeat request failed"
                );
            }
        }

        tokio::time::sleep(Duration::from_secs(HEARTBEAT_INTERVAL_SECONDS)).await;
    }
}
