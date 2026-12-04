use immich_core::{with_timeout, ApiError, ApiResult, TimeoutPolicy};
use reqwest::header::HeaderMap;
use reqwest::{Method, Response};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;
use url::Url;

pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 1024 * 1024; // 1 MiB

#[derive(Debug, Clone)]
pub struct ValidatedTarget {
    pub url: Url,
    pub host: String,
    pub port: u16,
    pub addrs: Vec<SocketAddr>,
}

#[derive(Debug, Clone)]
pub struct HttpResponseData {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

/// Outbound SSRF guard enforcing:
/// - `http`/`https` scheme only
/// - explicit host allowlist matching
/// - connect-time DNS resolution with timeout
/// - unconditional rejection of loopback, RFC1918 private, link-local / cloud metadata,
///   ULA, unspecified, multicast, CGNAT, and other reserved IP ranges
/// - DNS-pinned `reqwest` client with redirects disabled and bounded response size
#[derive(Debug, Clone)]
pub struct SsrfGuard {
    allowed_hosts: Vec<String>,
    max_response_bytes: usize,
    timeouts: TimeoutPolicy,
}

impl SsrfGuard {
    pub fn new(allowed_hosts: Vec<String>, timeouts: TimeoutPolicy) -> Self {
        Self {
            allowed_hosts,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            timeouts,
        }
    }

    pub fn with_max_response_bytes(mut self, max_bytes: usize) -> Self {
        self.max_response_bytes = max_bytes.max(1);
        self
    }

    pub fn allowed_hosts(&self) -> &[String] {
        &self.allowed_hosts
    }

    /// Validate that `host` matches at least one configured `allowed_hosts` pattern.
    /// Empty `allowed_hosts` denies all hosts (fail closed).
    pub fn check_host_allowed(&self, host: &str) -> ApiResult<()> {
        let normalized = normalize_host(host);
        if normalized.is_empty() {
            return Err(ApiError::BadRequest("URL host must not be empty".into()));
        }
        if self.allowed_hosts.is_empty() {
            return Err(ApiError::Forbidden(format!(
                "outbound host '{normalized}' is not permitted: allowed_hosts is empty"
            )));
        }
        let allowed = self
            .allowed_hosts
            .iter()
            .any(|pattern| host_matches_pattern(&normalized, pattern));
        if !allowed {
            return Err(ApiError::Forbidden(format!(
                "outbound host '{normalized}' is not in allowed_hosts"
            )));
        }
        Ok(())
    }

    /// Validate an `allowed_hosts` entry configured on a plugin method or workflow.
    /// Rejects bare wildcards (`*`), localhost, and non-public IP literals.
    pub fn validate_allowed_host_pattern(pattern: &str) -> ApiResult<String> {
        let trimmed = pattern.trim().to_ascii_lowercase();
        if trimmed.is_empty() {
            return Err(ApiError::BadRequest("allowed_hosts entry must not be empty".into()));
        }
        if trimmed == "*" || trimmed == "*.*" {
            return Err(ApiError::Forbidden(
                "blanket wildcard '*' in allowed_hosts is forbidden".into(),
            ));
        }
        if trimmed == "localhost" || trimmed.ends_with(".localhost") {
            return Err(ApiError::Forbidden(format!(
                "loopback host '{trimmed}' cannot be allowlisted"
            )));
        }
        let bare = trimmed.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = bare.parse::<IpAddr>() {
            validate_public_ip(ip)?;
        }
        Ok(trimmed)
    }

    /// Parse URL, enforce scheme + allowlist, resolve DNS with timeout, and validate every resolved IP.
    pub async fn validate_url(&self, raw_url: &str) -> ApiResult<ValidatedTarget> {
        let url = Url::parse(raw_url.trim())
            .map_err(|e| ApiError::BadRequest(format!("invalid outbound URL: {e}")))?;

        match url.scheme() {
            "http" | "https" => {}
            other => {
                return Err(ApiError::Forbidden(format!(
                    "disallowed URL scheme '{other}'; only http/https are permitted"
                )));
            }
        }

        if !url.username().is_empty() || url.password().is_some() {
            return Err(ApiError::Forbidden(
                "embedded credentials in outbound URLs are forbidden".into(),
            ));
        }

        let host_raw = url
            .host_str()
            .ok_or_else(|| ApiError::BadRequest("outbound URL missing host".into()))?;
        let host = normalize_host(host_raw);
        let port = url
            .port_or_known_default()
            .ok_or_else(|| ApiError::BadRequest("outbound URL missing port".into()))?;

        // 1) Enforce host allowlist before touching DNS
        self.check_host_allowed(&host)?;

        // 2) If host is an IP literal, validate directly without DNS
        if let Ok(ip) = host.parse::<IpAddr>() {
            validate_public_ip(ip)?;
            return Ok(ValidatedTarget {
                url,
                host,
                port,
                addrs: vec![SocketAddr::new(ip, port)],
            });
        }

        if host == "localhost" || host.ends_with(".localhost") {
            return Err(ApiError::Forbidden(format!(
                "SSRF blocked loopback hostname '{host}'"
            )));
        }

        // 3) Connect-time DNS resolution bounded by TimeoutPolicy::outbound_http()
        let lookup_target = (host.clone(), port);
        let resolved: Vec<SocketAddr> = with_timeout(
            self.timeouts.outbound_http(),
            "ssrf dns lookup",
            async move {
                let iter = tokio::net::lookup_host(lookup_target)
                    .await
                    .map_err(|e| ApiError::BadRequest(format!("DNS lookup failed: {e}")))?;
                Ok(iter.collect())
            },
        )
        .await?;

        if resolved.is_empty() {
            return Err(ApiError::BadRequest(format!(
                "DNS lookup returned no addresses for '{host}'"
            )));
        }

        // Reject if ANY resolved address is non-public (prevents multi-record SSRF bypass)
        for addr in &resolved {
            validate_public_ip(addr.ip())?;
        }

        Ok(ValidatedTarget {
            url,
            host,
            port,
            addrs: resolved,
        })
    }

    /// Validate a list of `allowed_hosts` entries (used by Extism plugins).
    /// Non-wildcard hostnames are also resolved at validation time to reject private DNS records.
    pub async fn validate_allowed_hosts_list(
        hosts: &[String],
        timeouts: &TimeoutPolicy,
    ) -> ApiResult<Vec<String>> {
        let mut validated = Vec::with_capacity(hosts.len());
        for entry in hosts {
            let clean = Self::validate_allowed_host_pattern(entry)?;
            if !clean.contains('*') {
                if let Ok(ip) = clean
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<IpAddr>()
                {
                    validate_public_ip(ip)?;
                } else {
                    let target = (clean.clone(), 443u16);
                    let addrs: Vec<SocketAddr> = with_timeout(
                        timeouts.outbound_http(),
                        "plugin allowed_host dns check",
                        async move {
                            let iter = tokio::net::lookup_host(target)
                                .await
                                .map_err(|e| ApiError::BadRequest(format!("DNS lookup failed: {e}")))?;
                            Ok(iter.collect())
                        },
                    )
                    .await?;
                    if addrs.is_empty() {
                        return Err(ApiError::BadRequest(format!(
                            "allowed_host '{clean}' resolved to no addresses"
                        )));
                    }
                    for addr in addrs {
                        validate_public_ip(addr.ip())?;
                    }
                }
            }
            validated.push(clean);
        }
        Ok(validated)
    }

    /// Execute an outbound HTTP request pinned to the connect-time validated IP addresses,
    /// with redirects disabled, explicit timeout, and bounded response body size.
    pub async fn send_request(
        &self,
        method: Method,
        raw_url: &str,
        headers: Option<&HeaderMap>,
        body: Option<Vec<u8>>,
    ) -> ApiResult<HttpResponseData> {
        let target = self.validate_url(raw_url).await?;
        let timeout = self.timeouts.outbound_http();
        let connect_timeout = Duration::from_millis(self.timeouts.ml_connect_ms.min(self.timeouts.outbound_http_ms));

        let mut builder = reqwest::Client::builder()
            .timeout(timeout)
            .connect_timeout(connect_timeout)
            .redirect(reqwest::redirect::Policy::none());

        if target.host.parse::<IpAddr>().is_err() {
            builder = builder.resolve_to_addrs(&target.host, &target.addrs);
        }

        let client = builder
            .build()
            .map_err(|e| ApiError::Internal(format!("build outbound http client: {e}")))?;

        let mut req = client.request(method, target.url);
        if let Some(h) = headers {
            req = req.headers(h.clone());
        }
        if let Some(b) = body {
            req = req.body(b);
        }

        let response = with_timeout(timeout, "outbound http request", async move {
            req.send()
                .await
                .map_err(|e| ApiError::BadRequest(format!("outbound request failed: {e}")))
        })
        .await?;

        self.read_bounded_response(response).await
    }

    async fn read_bounded_response(&self, mut response: Response) -> ApiResult<HttpResponseData> {
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let max_bytes = self.max_response_bytes;

        if let Some(cl) = response.content_length()
            && cl > max_bytes as u64
        {
            return Err(ApiError::PayloadTooLarge(format!(
                "outbound response Content-Length {cl} exceeds limit {max_bytes}"
            )));
        }

        let timeout = self.timeouts.outbound_http();
        let body = with_timeout(timeout, "outbound http response body", async move {
            let mut buf = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|e| ApiError::BadRequest(format!("read response chunk: {e}")))?
            {
                if buf.len().saturating_add(chunk.len()) > max_bytes {
                    return Err(ApiError::PayloadTooLarge(format!(
                        "outbound response body exceeded {max_bytes} bytes"
                    )));
                }
                buf.extend_from_slice(&chunk);
            }
            Ok(buf)
        })
        .await?;

        Ok(HttpResponseData {
            status,
            headers,
            body,
        })
    }
}

fn normalize_host(host: &str) -> String {
    host.trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

fn host_matches_pattern(host: &str, pattern: &str) -> bool {
    let pat = normalize_host(pattern);
    if pat.is_empty() {
        return false;
    }
    if pat == "*" {
        return true;
    }
    if let Some(suffix) = pat.strip_prefix("*.") {
        return host == suffix || (host.len() > suffix.len() && host.ends_with(&format!(".{suffix}")));
    }
    host == pat
}

/// Returns `Ok(())` strictly for globally routable public IPs; rejects all private,
/// loopback, link-local, metadata, ULA, unspecified, multicast, CGNAT, and reserved ranges.
pub fn validate_public_ip(ip: IpAddr) -> ApiResult<()> {
    if is_public_ip(ip) {
        Ok(())
    } else {
        Err(ApiError::Forbidden(format!(
            "SSRF blocked non-public IP address: {ip}"
        )))
    }
}

pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_ipv4(v4),
        IpAddr::V6(v6) => is_public_ipv6(v6),
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    // 0.0.0.0/8 ("this network" / unspecified)
    if o[0] == 0 {
        return false;
    }
    // 10.0.0.0/8 (RFC1918)
    if o[0] == 10 {
        return false;
    }
    // 100.64.0.0/10 (CGNAT RFC6598)
    if o[0] == 100 && (64..=127).contains(&o[1]) {
        return false;
    }
    // 127.0.0.0/8 (loopback)
    if o[0] == 127 {
        return false;
    }
    // 169.254.0.0/16 (link-local & cloud metadata 169.254.169.254)
    if o[0] == 169 && o[1] == 254 {
        return false;
    }
    // 172.16.0.0/12 (RFC1918)
    if o[0] == 172 && (16..=31).contains(&o[1]) {
        return false;
    }
    // 192.0.0.0/24 (IETF protocol assignments)
    if o[0] == 192 && o[1] == 0 && o[2] == 0 {
        return false;
    }
    // 192.0.2.0/24 (TEST-NET-1)
    if o[0] == 192 && o[1] == 0 && o[2] == 2 {
        return false;
    }
    // 192.168.0.0/16 (RFC1918)
    if o[0] == 192 && o[1] == 168 {
        return false;
    }
    // 198.18.0.0/15 (benchmarking)
    if o[0] == 198 && (o[1] == 18 || o[1] == 19) {
        return false;
    }
    // 198.51.100.0/24 (TEST-NET-2)
    if o[0] == 198 && o[1] == 51 && o[2] == 100 {
        return false;
    }
    // 203.0.113.0/24 (TEST-NET-3)
    if o[0] == 203 && o[1] == 0 && o[2] == 113 {
        return false;
    }
    // 224.0.0.0/4 (multicast) & 240.0.0.0/4 (reserved/broadcast)
    if o[0] >= 224 {
        return false;
    }
    true
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(mapped) = ip.to_ipv4_mapped() {
        return is_public_ipv4(mapped);
    }
    if ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() {
        return false;
    }
    let segs = ip.segments();
    // fc00::/7 (Unique Local Address)
    if (segs[0] & 0xfe00) == 0xfc00 {
        return false;
    }
    // fe80::/10 (Link-Local)
    if (segs[0] & 0xffc0) == 0xfe80 {
        return false;
    }
    // fec0::/10 (Deprecated site-local)
    if (segs[0] & 0xffc0) == 0xfec0 {
        return false;
    }
    // 2001:db8::/32 (Documentation)
    if segs[0] == 0x2001 && segs[1] == 0x0db8 {
        return false;
    }
    // ::ffff:0:0/96 or 64:ff9b::/96 NAT64 well-known prefix
    if segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2] == 0 && segs[3] == 0 && segs[4] == 0 && segs[5] == 0 {
        let embedded = Ipv4Addr::new(
            (segs[6] >> 8) as u8,
            (segs[6] & 0xff) as u8,
            (segs[7] >> 8) as u8,
            (segs[7] & 0xff) as u8,
        );
        return is_public_ipv4(embedded);
    }
    true
}
