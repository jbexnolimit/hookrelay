use anyhow::{Context, Result, bail};
use reqwest::{Client, Url, redirect::Policy};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;
use tokio::net::lookup_host;

const MAX_CONNECT_TIMEOUT_SECONDS: u64 = 5;

// Conservative IPv4 policy: reject private, local, shared, documentation,
// benchmarking, protocol-assignment, multicast, and reserved ranges.
fn is_public_ipv4(address: Ipv4Addr) -> bool {
    let octets = address.octets();

    !(address.is_private()
        || address.is_loopback()
        || address.is_link_local()
        || address.is_unspecified()
        || address.is_multicast()
        || address == Ipv4Addr::BROADCAST
        || octets[0] == 0
        || octets[0] >= 240
        || (octets[0] == 100 && (octets[1] & 0xc0) == 0x40) // 100.64.0.0/10
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0)
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 2)
        || (octets[0] == 192 && octets[1] == 88 && octets[2] == 99)
        || (octets[0] == 198 && (octets[1] == 18 || octets[1] == 19))
        || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100)
        || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113))
}

fn is_public_ipv6(address: Ipv6Addr) -> bool {
    if let Some(mapped) = address.to_ipv4_mapped() {
        return is_public_ipv4(mapped);
    }

    let segments = address.segments();

    // Require global-unicast space 2000::/3, then conservatively exclude
    // special-purpose, documentation, transition, and benchmarking ranges.
    (segments[0] & 0xe000) == 0x2000
        && !(segments[0] == 0x2001 && segments[1] <= 0x01ff) // 2001::/23
        && !(segments[0] == 0x2001 && segments[1] == 0x0db8) // documentation
        && segments[0] != 0x2002 // 6to4 transition
        && !(segments[0] == 0x3fff && (segments[1] & 0xf000) == 0) // documentation
}

pub(crate) fn is_public_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_public_ipv4(address),
        IpAddr::V6(address) => is_public_ipv6(address),
    }
}

pub(crate) async fn build_webhook_client(
    destination: &str,
    timeout_seconds: u64,
    allow_private_destinations: bool,
) -> Result<Client> {
    let url = Url::parse(destination).context("Webhook destination URL is malformed")?;

    if !matches!(url.scheme(), "http" | "https") {
        bail!("Webhook destination must use HTTP or HTTPS");
    }
    if !url.username().is_empty() || url.password().is_some() {
        bail!("Webhook destination must not contain embedded credentials");
    }

    let host = url
        .host_str()
        .context("Webhook destination must include a hostname")?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();

    let port = url
        .port_or_known_default()
        .context("Webhook destination must include a valid port")?;

    // Resolve once and validate every answer. Pin those addresses in reqwest
    // so a later DNS answer cannot silently change the connection destination.
    let resolved: Vec<SocketAddr> = lookup_host((host.as_str(), port))
        .await
        .context("Could not resolve webhook destination hostname")?
        .collect();

    if resolved.is_empty() {
        bail!("Webhook destination hostname did not resolve to any addresses");
    }

    if !allow_private_destinations && resolved.iter().any(|address| !is_public_ip(address.ip())) {
        bail!("Webhook destination resolves to a non-public IP address");
    }

    let is_ip_literal = host.parse::<IpAddr>().is_ok();
    let pinned_addresses: Vec<SocketAddr> = resolved
        .iter()
        .map(|address| SocketAddr::new(address.ip(), 0))
        .collect();

    let connect_timeout =
        Duration::from_secs(timeout_seconds.clamp(1, MAX_CONNECT_TIMEOUT_SECONDS));

    let mut builder = Client::builder()
        .timeout(Duration::from_secs(timeout_seconds))
        .connect_timeout(connect_timeout)
        .redirect(Policy::none())
        // Avoid environment-configured proxies bypassing destination checks.
        .no_proxy();

    if !is_ip_literal {
        builder = builder.resolve_to_addrs(&host, &pinned_addresses);

        let normalized_host = host.trim_end_matches('.');
        if normalized_host != host {
            builder = builder.resolve_to_addrs(normalized_host, &pinned_addresses);
        }
    }

    builder
        .build()
        .context("Failed to create restricted webhook HTTP client")
}
