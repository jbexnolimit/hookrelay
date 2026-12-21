mod config;
mod dlq;
mod heartbeat;
mod kafka_consumer;
mod kafka_telemetry;
mod models;
mod webhook_client;
mod webhook_support;
mod worker;
mod worker_callback;
mod worker_heartbeat;
mod worker_shutdown;

use anyhow::{Context, Result};
use config::Config;
use reqwest::redirect::Policy;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tracing::info;
use tracing_subscriber::EnvFilter;
use worker_heartbeat::{KafkaTelemetry, SharedKafkaTelemetry};

fn build_internal_http_client(timeout: Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(timeout.as_secs().clamp(1, 5)))
        .redirect(Policy::none())
        .no_proxy()
        .build()
        .context("Failed to create internal HTTP client")
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::from_env()?;

    let http_client = build_internal_http_client(Duration::from_secs(config.http_timeout_seconds))?;

    info!("Starting HookRelay Rust worker");

    let instance_id = uuid::Uuid::new_v4();

    info!(%instance_id, "Worker instance registered");

    let telemetry: SharedKafkaTelemetry = Arc::new(RwLock::new(KafkaTelemetry::default()));

    let heartbeat_task = tokio::spawn(worker_heartbeat::run(
        http_client.clone(),
        config.django_api_base_url.clone(),
        config.worker_secret.clone(),
        instance_id,
        telemetry.clone(),
    ));

    let result = kafka_consumer::run(config, http_client, telemetry).await;
    heartbeat_task.abort();
    result
}

#[cfg(test)]
mod internal_http_client_tests {
    use super::build_internal_http_client;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn internal_client_does_not_follow_redirects() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = [0_u8; 1024];
            let _ = stream.read(&mut buffer).await.unwrap();

            stream
                .write_all(
                    b"HTTP/1.1 302 Found\r\n\
                      Location: /redirect-target\r\n\
                      Content-Length: 0\r\n\
                      Connection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });

        let client = build_internal_http_client(Duration::from_secs(3))
            .expect("internal client should build");

        let response = client
            .get(format!("http://{address}/start"))
            .send()
            .await
            .expect("redirect response should be returned directly");

        assert_eq!(response.status(), reqwest::StatusCode::FOUND);
        server.await.unwrap();
    }
}
