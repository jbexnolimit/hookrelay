use crate::config::Config;
use crate::dlq::publish_rejected_message;
use crate::models::DeliveryTask;
use crate::worker;
use anyhow::{Context, Result};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::FutureProducer;

use std::time::Duration;
use tokio::time::sleep;
use tracing::{error, info};

async fn wait_for_shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let mut terminate =
            signal(SignalKind::terminate()).context("Failed to install SIGTERM handler")?;

        tokio::select! {
            result = tokio::signal::ctrl_c() => {
                result.context("Failed to listen for Ctrl+C")
            }
            _ = terminate.recv() => Ok(()),
        }
    }

    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .context("Failed to listen for Ctrl+C")
    }
}

pub async fn run(config: Config, http_client: reqwest::Client) -> Result<()> {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("acks", "all")
        .set("request.timeout.ms", "10000")
        .set("delivery.timeout.ms", "30000")
        .create()
        .context("Failed to create Kafka DLQ producer")?;

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", &config.kafka_group_id)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .create()
        .context("Failed to create Kafka consumer")?;

    consumer
        .subscribe(&[config.kafka_topic.as_str()])
        .context("Failed to subscribe to Kafka topic")?;

    info!(
        brokers = %config.kafka_brokers,
        topic = %config.kafka_topic,
        group = %config.kafka_group_id,
        "HookRelay Rust worker started; waiting for tasks"
    );

    let shutdown_signal = wait_for_shutdown_signal();
    tokio::pin!(shutdown_signal);

    loop {
        let message = tokio::select! {
            result = &mut shutdown_signal => {
                result?;
                info!("Shutdown signal received; stopping worker");
                break;
            }
            result = consumer.recv() => match result {
                Ok(message) => message,
                Err(error) => {
                    error!(error = %error, "Kafka receive error");
                    sleep(Duration::from_secs(2)).await;
                    continue;
                }
            }
        };

        let payload = match message.payload() {
            Some(payload) => payload,
            None => {
                publish_rejected_message(
                    &producer,
                    &config.kafka_dlq_topic,
                    &message,
                    "Kafka message has no payload",
                    None,
                )
                .await?;

                consumer
                    .commit_message(&message, CommitMode::Sync)
                    .context("Failed to commit dead-lettered empty Kafka message")?;
                continue;
            }
        };

        let task = match serde_json::from_slice::<DeliveryTask>(payload) {
            Ok(task) => task,
            Err(error) => {
                error!(
                    error = %error,
                    offset = message.offset(),
                    "Invalid delivery task JSON; sending message to DLQ"
                );

                publish_rejected_message(
                    &producer,
                    &config.kafka_dlq_topic,
                    &message,
                    &format!("Invalid delivery task JSON: {error}"),
                    Some(payload),
                )
                .await?;

                consumer
                    .commit_message(&message, CommitMode::Sync)
                    .context("Failed to commit dead-lettered invalid Kafka message")?;
                continue;
            }
        };

        info!(
            delivery_id = task.delivery_id,
            event_id = task.event_id,
            event_type = %task.event_type,
            "Received delivery task"
        );

        // Do not commit the Kafka offset until Django accepts the result.
        // If shutdown wins, cancel processing and leave the message uncommitted
        // so Kafka can redeliver it after the worker restarts.
        let processing_completed = tokio::select! {
            result = worker::process_delivery(&http_client, &config, &task) => {
                result?;
                true
            }
            result = &mut shutdown_signal => {
                result?;
                info!(
                    delivery_id = task.delivery_id,
                    "Shutdown signal received during delivery; leaving Kafka offset uncommitted"
                );
                false
            }
        };

        if !processing_completed {
            break;
        }

        consumer
            .commit_message(&message, CommitMode::Sync)
            .context("Failed to commit processed Kafka message")?;

        info!(delivery_id = task.delivery_id, "Kafka task committed");
    }

    Ok(())
}
