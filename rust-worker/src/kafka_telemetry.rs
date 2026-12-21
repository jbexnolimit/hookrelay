use crate::worker_heartbeat::{KafkaTelemetry, SharedKafkaTelemetry};
use anyhow::{Context, Result};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::topic_partition_list::Offset;
use std::time::Duration;

pub(crate) fn refresh_kafka_telemetry(
    consumer: &StreamConsumer,
    topic: &str,
    shared: &SharedKafkaTelemetry,
) {
    let result = (|| -> Result<(u64, usize)> {
        let assignment = consumer
            .assignment()
            .context("Failed to read Kafka partition assignment")?;
        let partitions: Vec<(String, i32)> = assignment
            .elements()
            .into_iter()
            .filter(|partition| partition.topic() == topic)
            .map(|partition| (partition.topic().to_string(), partition.partition()))
            .collect();

        if partitions.is_empty() {
            anyhow::bail!("No Kafka partitions assigned for the delivery topic");
        }

        let committed = consumer
            .committed(Duration::from_secs(2))
            .context("Failed to read Kafka committed offsets")?;

        let mut total_lag = 0_u64;
        for (partition_topic, partition_id) in &partitions {
            let (low, high) = consumer
                .fetch_watermarks(partition_topic, *partition_id, Duration::from_secs(2))
                .context("Failed to fetch Kafka partition watermarks")?;

            if low < 0 || high < 0 || high < low {
                anyhow::bail!("Kafka returned invalid partition watermarks");
            }

            let committed_offset = committed
                .find_partition(partition_topic, *partition_id)
                .and_then(|entry| match entry.offset() {
                    Offset::Offset(offset) if offset >= 0 => Some(offset),
                    _ => None,
                })
                .ok_or_else(|| anyhow::anyhow!("Kafka committed offset is unavailable"))?;

            total_lag =
                total_lag.saturating_add(high.saturating_sub(committed_offset).max(0) as u64);
        }

        Ok((total_lag, partitions.len()))
    })();

    let snapshot = match result {
        Ok((consumer_lag, assigned_partitions)) => KafkaTelemetry {
            status: "healthy".to_string(),
            consumer_lag: Some(consumer_lag),
            assigned_partitions: Some(assigned_partitions),
        },
        Err(error) => {
            tracing::warn!(error = %error, "Kafka telemetry is unavailable");
            KafkaTelemetry {
                status: "unavailable".to_string(),
                consumer_lag: None,
                assigned_partitions: None,
            }
        }
    };

    if let Ok(mut current) = shared.write() {
        *current = snapshot;
    } else {
        tracing::warn!("Kafka telemetry state lock is poisoned");
    }
}
