use super::build_dlq_envelope;

#[test]
fn envelope_preserves_metadata_and_original_bytes() {
    let original = [0_u8, 255, 10, 128];

    let envelope = build_dlq_envelope(
        "hookrelay.delivery-tasks",
        2,
        123,
        "Invalid JSON",
        Some(&original),
    );

    let json = serde_json::to_value(&envelope).unwrap();

    assert_eq!(json["source_topic"], "hookrelay.delivery-tasks");
    assert_eq!(json["source_partition"], 2);
    assert_eq!(json["source_offset"], 123);
    assert_eq!(json["rejection_reason"], "Invalid JSON");
    assert!(json["rejected_at_unix_ms"].as_u64().is_some());
    assert_eq!(
        json["original_payload"],
        serde_json::json!([0, 255, 10, 128])
    );
}

#[test]
fn envelope_records_missing_payload_as_null() {
    let envelope = build_dlq_envelope(
        "hookrelay.delivery-tasks",
        0,
        9,
        "Kafka message has no payload",
        None,
    );

    let json = serde_json::to_value(&envelope).unwrap();

    assert_eq!(json["source_partition"], 0);
    assert_eq!(json["source_offset"], 9);
    assert_eq!(json["rejection_reason"], "Kafka message has no payload");
    assert!(json["original_payload"].is_null());
}
