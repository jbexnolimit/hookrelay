mod config;
mod dlq;
mod heartbeat;
mod kafka_consumer;
mod models;
mod worker;

use anyhow::{Context, Result};
use config::Config;
use reqwest::redirect::Policy;
use std::time::Duration;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::from_env()?;

    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(config.http_timeout_seconds))
        .connect_timeout(Duration::from_secs(config.http_timeout_seconds.clamp(1, 5)))
        .redirect(Policy::none())
        .no_proxy()
        .build()
        .context("Failed to create internal HTTP client")?;

    info!("Starting HookRelay Rust worker");

    kafka_consumer::run(config, http_client).await
}
