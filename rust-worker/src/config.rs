use anyhow::{Context, Result};
use reqwest::Url;
use std::env;
use std::net::IpAddr;

#[derive(Debug, Clone)]
pub struct Config {
    pub kafka_brokers: String,
    pub kafka_topic: String,
    pub kafka_dlq_topic: String,
    pub kafka_group_id: String,
    pub django_api_base_url: String,
    pub worker_secret: String,
    pub http_timeout_seconds: u64,
    pub delivery_processing_timeout_seconds: u64,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let worker_secret =
            env::var("HOOKRELAY_WORKER_SECRET").context("HOOKRELAY_WORKER_SECRET must be set")?;

        if worker_secret.trim().len() < 32 {
            anyhow::bail!(
                "HOOKRELAY_WORKER_SECRET must contain at least 32 non-whitespace characters"
            );
        }

        let http_timeout_seconds = env::var("HTTP_TIMEOUT_SECONDS")
            .unwrap_or_else(|_| "10".to_string())
            .parse::<u64>()
            .context("HTTP_TIMEOUT_SECONDS must be a positive integer")?;

        if http_timeout_seconds == 0 {
            anyhow::bail!("HTTP_TIMEOUT_SECONDS must be greater than zero");
        }

        let delivery_processing_timeout_seconds = env::var("DELIVERY_PROCESSING_TIMEOUT_SECONDS")
            .unwrap_or_else(|_| "240".to_string())
            .parse::<u64>()
            .context("DELIVERY_PROCESSING_TIMEOUT_SECONDS must be a positive integer")?;
        let delivery_processing_timeout_seconds =
            validate_delivery_processing_timeout(delivery_processing_timeout_seconds)?;

        let django_api_base_url = env_or("DJANGO_API_BASE_URL", "http://127.0.0.1:8001");
        let api_url = Url::parse(&django_api_base_url)
            .context("DJANGO_API_BASE_URL must be a valid absolute URL")?;
        if !matches!(api_url.scheme(), "http" | "https")
            || api_url.host_str().is_none()
            || !api_url.username().is_empty()
            || api_url.password().is_some()
        {
            anyhow::bail!(
                "DJANGO_API_BASE_URL must be an HTTP(S) URL without embedded credentials"
            );
        }

        let host = api_url.host_str().unwrap_or_default();
        let local_http_allowed = host.eq_ignore_ascii_case("localhost")
            || host.eq_ignore_ascii_case("localhost.")
            || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
        if api_url.scheme() != "https" && !local_http_allowed {
            anyhow::bail!("DJANGO_API_BASE_URL must use HTTPS outside loopback development");
        }

        Ok(Self {
            kafka_brokers: env_or("KAFKA_BROKERS", "127.0.0.1:9092"),
            kafka_topic: env_or("KAFKA_TOPIC", "hookrelay.delivery-tasks"),
            kafka_dlq_topic: env_or("KAFKA_DLQ_TOPIC", "hookrelay.delivery-tasks.dlq"),
            kafka_group_id: env_or("KAFKA_GROUP_ID", "hookrelay-rust-worker"),
            django_api_base_url,
            worker_secret,
            http_timeout_seconds,
            delivery_processing_timeout_seconds,
        })
    }
}

const MAX_DELIVERY_PROCESSING_TIMEOUT_SECONDS: u64 = 270;

fn validate_delivery_processing_timeout(seconds: u64) -> Result<u64> {
    if seconds == 0 {
        anyhow::bail!("DELIVERY_PROCESSING_TIMEOUT_SECONDS must be greater than zero");
    }
    if seconds > MAX_DELIVERY_PROCESSING_TIMEOUT_SECONDS {
        anyhow::bail!(
            "DELIVERY_PROCESSING_TIMEOUT_SECONDS must not exceed {} seconds (Kafka maximum poll interval: 300 seconds)",
            MAX_DELIVERY_PROCESSING_TIMEOUT_SECONDS
        );
    }
    Ok(seconds)
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

#[cfg(test)]
mod config_timeout_tests {
    use super::{MAX_DELIVERY_PROCESSING_TIMEOUT_SECONDS, validate_delivery_processing_timeout};

    #[test]
    fn accepts_default_processing_timeout() {
        assert_eq!(validate_delivery_processing_timeout(240).unwrap(), 240);
    }

    #[test]
    fn accepts_safe_timeout_limit() {
        assert_eq!(
            validate_delivery_processing_timeout(MAX_DELIVERY_PROCESSING_TIMEOUT_SECONDS).unwrap(),
            270
        );
    }

    #[test]
    fn rejects_zero_processing_timeout() {
        assert!(validate_delivery_processing_timeout(0).is_err());
    }

    #[test]
    fn rejects_timeout_above_safe_limit() {
        assert!(validate_delivery_processing_timeout(271).is_err());
    }

    #[test]
    fn rejects_kafka_poll_interval_timeout() {
        assert!(validate_delivery_processing_timeout(300).is_err());
    }
}
