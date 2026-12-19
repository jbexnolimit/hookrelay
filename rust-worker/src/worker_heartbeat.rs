use reqwest::Client;
use serde_json::json;
use std::time::Duration;
use tracing::{error, info};
use uuid::Uuid;

const HEARTBEAT_INTERVAL_SECONDS: u64 = 10;

pub async fn run(client: Client, api_base_url: String, worker_secret: String, instance_id: Uuid) {
    let url = format!(
        "{}/api/worker/heartbeat/",
        api_base_url.trim_end_matches('/')
    );

    loop {
        let result = client
            .post(&url)
            .header("X-HookRelay-Worker-Secret", &worker_secret)
            .json(&json!({ "instance_id": instance_id }))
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
