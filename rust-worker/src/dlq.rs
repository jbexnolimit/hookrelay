use anyhow::{Context, Result};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use serde::Serialize;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{error, warn};

#[derive(Debug, Serialize)]
struct DlqEnvelope {
    source_topic: String,
    source_partition: i32,
    source_offset: i64,
    rejection_reason: String,
    rejected_at_unix_ms: u64,
    original_payload: Option<Vec<u8>>,
}

fn build_dlq_envelope(
    source_topic: &str,
    source_partition: i32,
    source_offset: i64,
    rejection_reason: &str,
    original_payload: Option<&[u8]>,
) -> DlqEnvelope {
    let rejected_at_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    DlqEnvelope {
        source_topic: source_topic.to_string(),
        source_partition,
        source_offset,
        rejection_reason: rejection_reason.to_string(),
        rejected_at_unix_ms,
        original_payload: original_payload.map(<[u8]>::to_vec),
    }
}

pub async fn publish_rejected_message(
    producer: &FutureProducer,
    dlq_topic: &str,
    message: &impl Message,
    rejection_reason: &str,
    original_payload: Option<&[u8]>,
) -> Result<()> {
    let envelope = build_dlq_envelope(
        message.topic(),
        message.partition(),
        message.offset(),
        rejection_reason,
        original_payload,
    );

    let key = format!(
        "{}-{}-{}",
        envelope.source_topic, envelope.source_partition, envelope.source_offset
    );

    let payload =
        serde_json::to_vec(&envelope).context("Failed to serialize dead-letter envelope")?;

    let publish_result = producer
        .send(
            FutureRecord::to(dlq_topic).key(&key).payload(&payload),
            Timeout::After(Duration::from_secs(5)),
        )
        .await;

    if let Err((error, _)) = publish_result {
        error!(
            source_topic = %envelope.source_topic,
            source_partition = envelope.source_partition,
            source_offset = envelope.source_offset,
            dlq_topic = %dlq_topic,
            error = %error,
            "DLQ publication failed; source message will not be committed"
        );

        return Err(anyhow::anyhow!(error))
            .context("Failed to publish rejected message to dead-letter topic");
    }

    warn!(
        source_topic = %envelope.source_topic,
        partition = envelope.source_partition,
        offset = envelope.source_offset,
        dlq_topic = %dlq_topic,
        "Rejected message published to dead-letter queue"
    );

    Ok(())
}

#[cfg(test)]
#[path = "tests/dlq_tests.rs"]
mod tests;
