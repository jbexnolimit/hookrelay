use crate::config::Config;
use crate::dlq::publish_rejected_message;
use crate::kafka_telemetry::refresh_kafka_telemetry;
use crate::models::DeliveryTask;
use crate::worker;
use crate::worker_heartbeat::SharedKafkaTelemetry;
use crate::worker_shutdown::{restart_delay_seconds, wait_for_shutdown_signal};
use anyhow::{Context, Result};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::FutureProducer;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use tokio::time::sleep;
use tracing::{error, info};

const KAFKA_MAX_POLL_INTERVAL_MS: &str = "300000";

enum SessionOutcome {
    Restart,
    Shutdown,
    Fatal(anyhow::Error),
}

pub async fn run(
    config: Config,
    http_client: reqwest::Client,
    telemetry: SharedKafkaTelemetry,
) -> Result<()> {
    // Keep one shutdown listener alive across all consumer sessions.
    let shutdown_signal = wait_for_shutdown_signal();
    tokio::pin!(shutdown_signal);

    let mut consecutive_failures = 0_u32;

    loop {
        match run_consumer_session(
            &config,
            &http_client,
            shutdown_signal.as_mut(),
            &mut consecutive_failures,
            &telemetry,
        )
        .await
        {
            Ok(SessionOutcome::Shutdown) => {
                info!("Worker stopped cleanly");
                return Ok(());
            }
            Ok(SessionOutcome::Fatal(error)) => {
                return Err(error);
            }
            Ok(SessionOutcome::Restart) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                info!(
                    consecutive_failures,
                    "Restarting Kafka consumer after processing timeout"
                );
            }
            Err(error) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                error!(
                    error = %error,
                    consecutive_failures,
                    "Kafka consumer session failed; will restart"
                );
            }
        }

        let delay = restart_delay_seconds(consecutive_failures);
        info!(
            delay_seconds = delay,
            "Waiting before starting another Kafka consumer session"
        );

        tokio::select! {
            _ = sleep(Duration::from_secs(delay)) => {}
            result = shutdown_signal.as_mut() => {
                result.context("Shutdown signal failed during consumer restart delay")?;
                info!("Shutdown signal received during consumer restart delay");
                return Ok(());
            }
        }
    }
}

async fn run_consumer_session<F>(
    config: &Config,
    http_client: &reqwest::Client,
    mut shutdown_signal: Pin<&mut F>,
    consecutive_failures: &mut u32,
    telemetry: &SharedKafkaTelemetry,
) -> Result<SessionOutcome>
where
    F: Future<Output = Result<()>>,
{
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
        .set("max.poll.interval.ms", KAFKA_MAX_POLL_INTERVAL_MS)
        .create()
        .context("Failed to create Kafka consumer")?;

    consumer
        .subscribe(&[config.kafka_topic.as_str()])
        .context("Failed to subscribe to Kafka topic")?;

    info!(
        brokers = %config.kafka_brokers,
        topic = %config.kafka_topic,
        group = %config.kafka_group_id,
        "Kafka consumer session started; waiting for tasks"
    );

    let mut restart_consumer = false;
    let mut telemetry_interval = tokio::time::interval(Duration::from_secs(10));
    telemetry_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        let message = tokio::select! {
            _ = telemetry_interval.tick() => {
                refresh_kafka_telemetry(&consumer, &config.kafka_topic, telemetry);
                continue;
            }
            result = shutdown_signal.as_mut() => {
                match result {
                    Ok(()) => {
                        info!("Shutdown signal received; stopping worker");
                        break;
                    }
                    Err(error) => {
                        return Ok(SessionOutcome::Fatal(
                            error.context("Shutdown signal listener failed")
                        ));
                    }
                }
            }
            result = consumer.recv() => match result {
                Ok(message) => message,
                Err(error) => {
                    return Err(error).context("Kafka receive failed");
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

        // Commit only after Django accepts the result. On timeout or shutdown,
        // leave the message uncommitted so Kafka can replay it.
        let processing_completed = tokio::select! {
            result = tokio::time::timeout(
                Duration::from_secs(config.delivery_processing_timeout_seconds),
                worker::process_delivery(http_client, config, &task),
            ) => {
                match result {
                    Ok(result) => {
                        result?;
                        true
                    }
                    Err(_) => {
                        error!(
                            delivery_id = task.delivery_id,
                            timeout_seconds = config.delivery_processing_timeout_seconds,
                            "Delivery processing timed out; leaving Kafka offset uncommitted and restarting consumer"
                        );
                        restart_consumer = true;
                        false
                    }
                }
            }
            result = shutdown_signal.as_mut() => {
                match result {
                    Ok(()) => {
                        info!(
                            delivery_id = task.delivery_id,
                            "Shutdown signal received during delivery; leaving Kafka offset uncommitted"
                        );
                        false
                    }
                    Err(error) => {
                        return Ok(SessionOutcome::Fatal(
                            error.context("Shutdown signal listener failed")
                        ));
                    }
                }
            }
        };

        if !processing_completed {
            break;
        }

        consumer
            .commit_message(&message, CommitMode::Sync)
            .context("Failed to commit processed Kafka message")?;

        // Reset backoff after a delivery completes and its offset is committed.
        *consecutive_failures = 0;

        info!(delivery_id = task.delivery_id, "Kafka task committed");
    }

    if restart_consumer {
        drop(consumer);
        drop(producer);
        return Ok(SessionOutcome::Restart);
    }

    Ok(SessionOutcome::Shutdown)
}
