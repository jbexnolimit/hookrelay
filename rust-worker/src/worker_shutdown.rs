use anyhow::{Context, Result};

const CONSUMER_RESTART_DELAY_SECONDS: u64 = 2;
const MAX_RESTART_DELAY_SECONDS: u64 = 30;

pub fn restart_delay_seconds(failures: u32) -> u64 {
    let exponent = failures.saturating_sub(1).min(4);
    (CONSUMER_RESTART_DELAY_SECONDS * (1_u64 << exponent)).min(MAX_RESTART_DELAY_SECONDS)
}

pub async fn wait_for_shutdown_signal() -> Result<()> {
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

#[cfg(test)]
mod tests {
    use super::restart_delay_seconds;

    #[test]
    fn restart_delay_uses_bounded_exponential_backoff() {
        for (failures, expected) in [
            (0, 2),
            (1, 2),
            (2, 4),
            (3, 8),
            (4, 16),
            (5, 30),
            (6, 30),
            (100, 30),
        ] {
            assert_eq!(restart_delay_seconds(failures), expected);
        }
    }
}
