use super::process_delivery_allow_private_destinations_for_test as process_delivery;
use crate::config::Config;
use crate::models::DeliveryTask;
use crate::webhook_client::{build_webhook_client, is_public_ip};
use crate::webhook_support::{
    MAX_RESPONSE_BODY_CHARS, delivery_idempotency_key, read_bounded_response_body,
    truncate_response_body, webhook_signature,
};
use reqwest::Client;
use serde_json::json;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn read_http_request(stream: &mut TcpStream) -> String {
    let mut data = Vec::new();
    let mut buffer = [0_u8; 1024];

    loop {
        let count = stream.read(&mut buffer).await.unwrap();
        if count == 0 {
            break;
        }

        data.extend_from_slice(&buffer[..count]);

        if let Some(header_end) = data.windows(4).position(|w| w == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&data[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);

            if data.len() >= header_end + 4 + content_length {
                break;
            }
        }
    }

    String::from_utf8_lossy(&data).into_owned()
}

fn assert_worker_secret_header(request: &str) {
    let (headers, _) = request
        .split_once("\r\n\r\n")
        .expect("internal request must contain HTTP headers");
    let expected = "test-worker-secret-that-is-at-least-32-bytes";

    assert!(
        headers.lines().any(|line| {
            let Some((name, value)) = line.split_once(':') else {
                return false;
            };
            name.eq_ignore_ascii_case("X-HookRelay-Worker-Secret") && value.trim() == expected
        }),
        "internal request must contain the expected worker-secret header"
    );
}

async fn respond_ok(stream: &mut TcpStream) {
    let body = r#"{"active":true,"signing_secret":"test-signing-secret"}"#;
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(response.as_bytes()).await.unwrap();
}

#[test]
fn webhook_signature_matches_known_hmac_sha256_vector() {
    let body = br#"{"event_id":7,"event_type":"order.created","payload":{"order_id":"ORD-1001"}}"#;

    let signature = webhook_signature("test-signing-secret", "1700000000", 42, body).unwrap();

    assert_eq!(
        signature,
        "v1=d0544f00c82995548532068635721227c911e3d017743ec1189ec86a6987b9d6"
    );
}

#[test]
fn idempotency_key_is_stable_for_the_same_delivery() {
    assert_eq!(delivery_idempotency_key(42), "hookrelay-delivery-42");
    assert_eq!(delivery_idempotency_key(42), delivery_idempotency_key(42));
}

#[test]
fn different_deliveries_have_different_idempotency_keys() {
    assert_ne!(delivery_idempotency_key(42), delivery_idempotency_key(43));
}

#[tokio::test]
async fn webhook_request_sends_stable_idempotency_key() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let base_url = format!("http://{address}");

    // Requests: heartbeat, signing secret, webhook, heartbeat, result callback.
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();

        for _ in 0..5 {
            let (mut stream, _) = listener.accept().await.unwrap();
            requests.push(read_http_request(&mut stream).await);
            respond_ok(&mut stream).await;
        }

        requests
    });

    let client = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();

    let config = Config {
        kafka_brokers: String::new(),
        kafka_topic: String::new(),
        kafka_dlq_topic: String::new(),
        kafka_group_id: String::new(),
        django_api_base_url: base_url.clone(),
        worker_secret: "test-worker-secret-that-is-at-least-32-bytes".to_string(),
        http_timeout_seconds: 3,
        delivery_processing_timeout_seconds: 240,
    };

    let task = DeliveryTask {
        delivery_id: 42,
        claim_token: uuid::Uuid::new_v4(),
        event_id: 7,
        event_type: "order.created".to_string(),
        payload: json!({"order_id": "ORD-1001"}),
        webhook_url: format!("{base_url}/receiver"),
    };

    process_delivery(&client, &config, &task)
        .await
        .expect("delivery and result callback should succeed");

    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 5);
    assert!(requests[0].contains("/api/deliveries/42/heartbeat/"));
    assert!(requests[1].contains("/api/deliveries/42/signing-secret/"));
    assert!(requests[2].contains("POST /receiver "));
    assert!(requests[3].contains("/api/deliveries/42/heartbeat/"));
    assert!(requests[4].contains("/api/deliveries/42/result/"));

    // Every internal callback must authenticate with the dedicated worker secret.
    for index in [0, 1, 3, 4] {
        assert_worker_secret_header(&requests[index]);
    }

    let webhook_request = &requests[2];
    let (headers, body) = webhook_request
        .split_once("\r\n\r\n")
        .expect("webhook request must contain HTTP headers and a body");

    let header_value = |name: &str| {
        headers.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim())
        })
    };

    assert_eq!(
        header_value("Idempotency-Key"),
        Some("hookrelay-delivery-42")
    );
    assert_eq!(header_value("X-HookRelay-Delivery"), Some("42"));

    let timestamp =
        header_value("X-HookRelay-Timestamp").expect("webhook request must contain a timestamp");
    assert!(
        timestamp.parse::<u64>().is_ok(),
        "timestamp must be a Unix timestamp"
    );

    let signature =
        header_value("X-HookRelay-Signature").expect("webhook request must contain a signature");
    let expected_signature =
        webhook_signature("test-signing-secret", timestamp, 42, body.as_bytes())
            .expect("signature calculation should succeed");

    assert_eq!(
        signature, expected_signature,
        "signature must match the exact HTTP request body"
    );
}

#[test]
fn response_body_truncation_respects_character_limit() {
    let body = "a".repeat(MAX_RESPONSE_BODY_CHARS + 100);

    let truncated = truncate_response_body(body);

    assert_eq!(truncated.chars().count(), MAX_RESPONSE_BODY_CHARS);
}

#[tokio::test]
async fn temporary_heartbeat_failure_waits_for_recovery_before_webhook() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let base_url = format!("http://{address}");

    let server = tokio::spawn(async move {
        let mut requests = Vec::new();

        // First heartbeat fails temporarily.
        let (mut stream, _) = listener.accept().await.unwrap();
        requests.push(read_http_request(&mut stream).await);
        stream
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        drop(stream);

        // Recovery heartbeat, secret fetch, webhook, heartbeat, result callback.
        for _ in 0..5 {
            let (mut stream, _) = listener.accept().await.unwrap();
            requests.push(read_http_request(&mut stream).await);
            respond_ok(&mut stream).await;
        }

        requests
    });

    let client = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();

    let config = Config {
        kafka_brokers: String::new(),
        kafka_topic: String::new(),
        kafka_dlq_topic: String::new(),
        kafka_group_id: String::new(),
        django_api_base_url: base_url.clone(),
        worker_secret: "test-worker-secret-that-is-at-least-32-bytes".to_string(),
        http_timeout_seconds: 3,
        delivery_processing_timeout_seconds: 240,
    };

    let task = DeliveryTask {
        delivery_id: 42,
        claim_token: uuid::Uuid::new_v4(),
        event_id: 7,
        event_type: "order.created".to_string(),
        payload: json!({"order_id": "ORD-1001"}),
        webhook_url: format!("{base_url}/receiver"),
    };

    process_delivery(&client, &config, &task)
        .await
        .expect("delivery should resume after heartbeat recovery");

    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 6);
    assert!(requests[0].contains("POST /api/deliveries/42/heartbeat/"));
    assert!(requests[1].contains("POST /api/deliveries/42/heartbeat/"));
    assert!(requests[2].contains("/api/deliveries/42/signing-secret/"));
    assert!(
        requests[3].contains("POST /receiver "),
        "webhook should be called only after heartbeat recovery"
    );
    assert!(requests[4].contains("POST /api/deliveries/42/heartbeat/"));
    assert!(requests[5].contains("POST /api/deliveries/42/result/"));
}

#[tokio::test]
async fn callback_retry_reuses_attempt_id_without_repeating_webhook() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let base_url = format!("http://{address}");

    let server = tokio::spawn(async move {
        let mut requests = Vec::new();

        // Expected order:
        // heartbeat, secret, webhook, heartbeat, failed callback,
        // heartbeat, successful callback.
        for index in 0..7 {
            let (mut stream, _) = listener.accept().await.unwrap();
            requests.push(read_http_request(&mut stream).await);

            if index == 4 {
                stream
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
            } else {
                respond_ok(&mut stream).await;
            }
        }

        requests
    });

    let client = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();

    let config = Config {
        kafka_brokers: String::new(),
        kafka_topic: String::new(),
        kafka_dlq_topic: String::new(),
        kafka_group_id: String::new(),
        django_api_base_url: base_url.clone(),
        worker_secret: "test-worker-secret-that-is-at-least-32-bytes".to_string(),
        http_timeout_seconds: 3,
        delivery_processing_timeout_seconds: 240,
    };

    let claim_token = uuid::Uuid::new_v4();
    let task = DeliveryTask {
        delivery_id: 42,
        claim_token,
        event_id: 7,
        event_type: "order.created".to_string(),
        payload: json!({"order_id": "ORD-1001"}),
        webhook_url: format!("{base_url}/receiver"),
    };

    process_delivery(&client, &config, &task)
        .await
        .expect("delivery should succeed after callback recovery");

    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 7);

    assert!(requests[0].contains("/api/deliveries/42/heartbeat/"));
    assert!(requests[1].contains("/api/deliveries/42/signing-secret/"));
    assert!(requests[2].contains("POST /receiver "));
    assert!(requests[3].contains("/api/deliveries/42/heartbeat/"));
    assert!(requests[4].contains("/api/deliveries/42/result/"));
    assert!(requests[5].contains("/api/deliveries/42/heartbeat/"));
    assert!(requests[6].contains("/api/deliveries/42/result/"));

    let callback_body = |request: &str| -> serde_json::Value {
        let (_, body) = request
            .split_once("\r\n\r\n")
            .expect("HTTP request should contain a body separator");
        serde_json::from_str(body).expect("callback body should be valid JSON")
    };

    let first_result = callback_body(&requests[4]);
    let second_result = callback_body(&requests[6]);

    assert_eq!(
        first_result["attempt_id"], second_result["attempt_id"],
        "callback retries must reuse the same attempt ID"
    );
    assert_eq!(
        first_result["claim_token"], second_result["claim_token"],
        "callback retries must reuse the same claim token"
    );
    assert_eq!(
        first_result["success"], true,
        "the successful webhook response should be reported"
    );
    assert_eq!(
        requests
            .iter()
            .filter(|request| request.contains("POST /receiver "))
            .count(),
        1,
        "callback retries must not repeat the webhook request"
    );
}

#[tokio::test]
async fn inactive_claim_after_webhook_stops_before_result_callback() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let base_url = format!("http://{address}");

    let server = tokio::spawn(async move {
        let mut requests = Vec::new();

        for request_index in 0..4 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;

            let (status, body) = match request_index {
                0 => ("200 OK", r#"{"active":true}"#),
                1 => ("200 OK", r#"{"signing_secret":"test-signing-secret"}"#),
                2 => ("200 OK", r#"{"received":true}"#),
                3 => ("200 OK", r#"{"active":false}"#),
                _ => unreachable!(),
            };

            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            requests.push(request);
        }

        requests
    });

    let client = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();

    let config = Config {
        kafka_brokers: String::new(),
        kafka_topic: String::new(),
        kafka_dlq_topic: String::new(),
        kafka_group_id: String::new(),
        django_api_base_url: base_url.clone(),
        worker_secret: "test-worker-secret-that-is-at-least-32-bytes".to_string(),
        http_timeout_seconds: 3,
        delivery_processing_timeout_seconds: 240,
    };

    let task = DeliveryTask {
        delivery_id: 42,
        claim_token: uuid::Uuid::new_v4(),
        event_id: 7,
        event_type: "order.created".to_string(),
        payload: json!({"order_id": "ORD-1001"}),
        webhook_url: format!("{base_url}/receiver"),
    };

    process_delivery(&client, &config, &task)
        .await
        .expect("inactive claim should stop processing without an error");

    let requests = server.await.unwrap();

    assert_eq!(requests.len(), 4, "unexpected number of HTTP requests");
    assert!(requests[0].contains("POST /api/deliveries/42/heartbeat/"));
    assert!(requests[1].contains("/api/deliveries/42/signing-secret/"));
    assert!(requests[2].contains("POST /receiver"));
    assert!(requests[3].contains("POST /api/deliveries/42/heartbeat/"));
    assert!(
        !requests
            .iter()
            .any(|request| request.contains("/api/deliveries/42/result/")),
        "worker must not report a result after the claim becomes inactive"
    );
}

#[tokio::test]
async fn rejected_signing_secret_never_sends_unsigned_webhook() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let base_url = format!("http://{address}");

    let server =
        tokio::spawn(async move {
            let mut requests = Vec::new();

            for index in 0..4 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut stream).await;
                requests.push(request);

                if index == 1 {
                    stream.write_all(
                    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                ).await.unwrap();
                } else {
                    respond_ok(&mut stream).await;
                }
            }

            requests
        });

    let client = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();

    let config = Config {
        kafka_brokers: String::new(),
        kafka_topic: String::new(),
        kafka_dlq_topic: String::new(),
        kafka_group_id: String::new(),
        django_api_base_url: base_url.clone(),
        worker_secret: "test-worker-secret-that-is-at-least-32-bytes".to_string(),
        http_timeout_seconds: 3,
        delivery_processing_timeout_seconds: 240,
    };

    let task = DeliveryTask {
        delivery_id: 42,
        claim_token: uuid::Uuid::new_v4(),
        event_id: 7,
        event_type: "order.created".to_string(),
        payload: json!({"order_id": "ORD-1001"}),
        webhook_url: format!("{base_url}/receiver"),
    };

    process_delivery(&client, &config, &task)
        .await
        .expect("failed delivery should still be reported to Django");

    let requests = tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("mock server timed out")
        .unwrap();

    assert_eq!(requests.len(), 4);
    assert!(requests[0].contains("/api/deliveries/42/heartbeat/"));
    assert!(requests[1].contains("/api/deliveries/42/signing-secret/"));
    assert!(requests[2].contains("/api/deliveries/42/heartbeat/"));
    assert!(requests[3].contains("/api/deliveries/42/result/"));
    assert!(
        !requests
            .iter()
            .any(|request| request.contains("POST /receiver")),
        "webhook must never be sent without a signing secret"
    );

    let result_body = requests[3]
        .split_once("\r\n\r\n")
        .expect("result request should contain a body separator")
        .1;
    let result: serde_json::Value =
        serde_json::from_str(result_body).expect("result body should be valid JSON");

    assert_eq!(result["success"], false);
    assert!(
        result["error_message"]
            .as_str()
            .unwrap_or_default()
            .contains("signing-secret retrieval failed")
    );
}

#[tokio::test]
async fn inactive_claim_stops_before_calling_webhook() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let base_url = format!("http://{address}");

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_http_request(&mut stream).await;
        let body = r#"{"active":false}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        request
    });

    let client = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();

    let config = Config {
        kafka_brokers: String::new(),
        kafka_topic: String::new(),
        kafka_dlq_topic: String::new(),
        kafka_group_id: String::new(),
        django_api_base_url: base_url.clone(),
        worker_secret: "test-worker-secret-that-is-at-least-32-bytes".to_string(),
        http_timeout_seconds: 3,
        delivery_processing_timeout_seconds: 240,
    };

    let task = DeliveryTask {
        delivery_id: 42,
        claim_token: uuid::Uuid::new_v4(),
        event_id: 7,
        event_type: "order.created".to_string(),
        payload: json!({"order_id": "ORD-1001"}),
        webhook_url: format!("{base_url}/receiver"),
    };

    process_delivery(&client, &config, &task)
        .await
        .expect("inactive claim should stop processing without an error");

    let request = server.await.unwrap();
    assert!(request.contains("POST /api/deliveries/42/heartbeat/"));
    assert!(
        !request.contains("/receiver"),
        "inactive claim should stop processing before calling the webhook"
    );
}

// Production webhook security regression tests.

#[test]
fn public_ip_policy_rejects_local_and_special_addresses() {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    let rejected = [
        "0.0.0.0",
        "10.0.0.1",
        "100.64.0.1",
        "100.127.255.255",
        "127.0.0.1",
        "169.254.169.254",
        "172.16.0.1",
        "192.0.2.1",
        "192.168.1.1",
        "198.18.0.1",
        "198.19.255.255",
        "198.51.100.1",
        "203.0.113.1",
        "224.0.0.1",
        "255.255.255.255",
        "::",
        "100::1",
        "100:0:0:1::1",
        "64:ff9b::1",
        "64:ff9b:1::1",
        "::1",
        "::ffff:127.0.0.1",
        "::ffff:10.0.0.1",
        "::ffff:192.0.2.1",
        "fc00::1",
        "fe80::1",
        "2001:db8::1",
        "2001:2::1",
        "2001:20::1",
        "2001:30::1",
        "2001:1ff:ffff::1",
        "3fff:0:f::1",
        "2002::1",
    ];

    for raw in rejected {
        let address: IpAddr = raw.parse().expect("test address should parse");
        assert!(
            !is_public_ip(address),
            "special or non-public address was accepted: {raw}"
        );
    }

    let accepted = [
        "1.1.1.1",
        "8.8.8.8",
        "2606:4700:4700::1111",
        "::ffff:8.8.8.8",
    ];

    for raw in accepted {
        let address: IpAddr = raw.parse().expect("test address should parse");
        assert!(
            is_public_ip(address),
            "expected globally routable address to be accepted: {raw}"
        );
    }

    // Keep the explicit types exercised in this test easy to recognize
    // when extending the policy's IPv4 and IPv6 coverage.
    let _: Ipv4Addr = "192.168.1.1".parse().unwrap();
    let _: Ipv6Addr = "::1".parse().unwrap();
}

#[tokio::test]
async fn production_webhook_client_rejects_loopback_destination() {
    let result = build_webhook_client("http://127.0.0.1:8001/receiver", 3, false).await;

    assert!(
        result.is_err(),
        "production webhook client must reject loopback destinations"
    );
}

#[tokio::test]
async fn production_webhook_client_rejects_localhost_destination() {
    let result = build_webhook_client("http://localhost:8001/receiver", 3, false).await;

    assert!(
        result.is_err(),
        "production webhook client must reject localhost resolving to loopback"
    );
}

#[tokio::test]
async fn webhook_client_does_not_follow_redirects() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let url = format!("http://{address}/start");

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_http_request(&mut stream).await;

        stream
            .write_all(
                b"HTTP/1.1 302 Found\r\nLocation: /second\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();

        request
    });

    let client = build_webhook_client(&url, 3, true)
        .await
        .expect("test client should allow its local mock destination");

    let response = client
        .get(&url)
        .send()
        .await
        .expect("redirect response should be returned directly");

    assert_eq!(response.status(), reqwest::StatusCode::FOUND);

    let request = server.await.unwrap();
    assert!(request.starts_with("GET /start "));
}

#[tokio::test]
async fn response_body_reader_returns_at_most_the_character_limit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _request = read_http_request(&mut stream).await;

        let body = "x".repeat(20_000);
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );

        stream.write_all(response.as_bytes()).await.unwrap();
    });

    let response = Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap()
        .get(format!("http://{address}/large-response"))
        .send()
        .await
        .expect("mock response should be received");

    let body = read_bounded_response_body(response).await;

    assert_eq!(body.chars().count(), MAX_RESPONSE_BODY_CHARS);
    server.await.unwrap();
}
