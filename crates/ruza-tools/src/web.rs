//! SSRF-safe `web_fetch` and `web_search` tools.

use regex::Regex;
use std::{
    fmt::Write as _,
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, OnceLock},
    time::Duration,
};

const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;
const MAX_TEXT_CHARS: usize = 50_000;
const MAX_REDIRECTS: usize = 5;
const DEFAULT_SEARCH_RESULTS: usize = 8;
const MAX_SEARCH_RESULTS: usize = 20;
const USER_AGENT: &str = concat!("ruza/", env!("CARGO_PKG_VERSION"));

/// Returns `true` only when `ip` is a globally routable unicast address safe for outbound fetches.
///
/// Rejects loopback, unspecified, RFC1918 private ranges, link-local and cloud metadata IMDS
/// (`169.254.0.0/16`, `fe80::/10`, `fd00:ec2::254`), CGNAT (`100.64.0.0/10`), multicast,
/// broadcast/reserved, documentation/benchmark ranges, IPv6 ULA (`fc00::/7`), and unwraps
/// IPv4-mapped, NAT64, and 6to4 IPv6 addresses before checking.
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => is_public_ipv4(v4),
        IpAddr::V6(v6) => is_public_ipv6(v6),
    }
}

fn is_public_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    if ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_multicast()
        || ip.is_broadcast()
        || ip.is_documentation()
    {
        return false;
    }
    // 0.0.0.0/8 ("this network", RFC 1122)
    if octets[0] == 0 {
        return false;
    }
    // 100.64.0.0/10 (Carrier-Grade NAT, RFC 6598; also covers 100.100.100.200 cloud metadata)
    if octets[0] == 100 && (octets[1] & 0b1100_0000) == 64 {
        return false;
    }
    // 192.0.0.0/24 (IETF Protocol Assignments, RFC 6890)
    if octets[0] == 192 && octets[1] == 0 && octets[2] == 0 {
        return false;
    }
    // 192.88.99.0/24 (Deprecated 6to4 Relay Anycast, RFC 7526)
    if octets[0] == 192 && octets[1] == 88 && octets[2] == 99 {
        return false;
    }
    // 198.18.0.0/15 (Benchmarking, RFC 2544)
    if octets[0] == 198 && (octets[1] & 0xfe) == 18 {
        return false;
    }
    // 240.0.0.0/4 (Reserved for Future Use, RFC 1112)
    if (octets[0] & 0xf0) == 240 {
        return false;
    }
    true
}

fn is_public_ipv6(ip: Ipv6Addr) -> bool {
    if let Some(mapped) = ip.to_ipv4_mapped() {
        return is_public_ipv4(mapped);
    }
    let segments = ip.segments();
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() || ip.is_unicast_link_local() {
        return false;
    }
    // ::/96 (unspecified, loopback, and deprecated IPv4-compatible IPv6)
    if segments[..6] == [0, 0, 0, 0, 0, 0] {
        return false;
    }
    // ::ffff:0:0/96 (IPv4-translated addresses, RFC 2765)
    if segments[..6] == [0, 0, 0, 0, 0xffff, 0] {
        let v4 = Ipv4Addr::new(
            (segments[6] >> 8) as u8,
            segments[6] as u8,
            (segments[7] >> 8) as u8,
            segments[7] as u8,
        );
        return is_public_ipv4(v4);
    }
    // 64:ff9b::/96 (NAT64 Well-Known Prefix, RFC 6052) and 64:ff9b:1::/48 (Local-Use NAT64, RFC 8215)
    if segments[0] == 0x0064 && segments[1] == 0xff9b {
        if segments[2..6] == [0, 0, 0, 0] {
            let v4 = Ipv4Addr::new(
                (segments[6] >> 8) as u8,
                segments[6] as u8,
                (segments[7] >> 8) as u8,
                segments[7] as u8,
            );
            return is_public_ipv4(v4);
        }
        return false;
    }
    // 100::/64 (Discard-Only Address Block, RFC 6666)
    if segments[..4] == [0x0100, 0, 0, 0] {
        return false;
    }
    // 2001::/23 (IETF Protocol Assignments, including Teredo 2001::/32 and Benchmarking 2001:2::/48)
    if segments[0] == 0x2001 && segments[1] < 0x0200 {
        return false;
    }
    // 2001:db8::/32 and 3fff::/20 (Documentation, RFC 3849 / RFC 9637)
    if (segments[0] == 0x2001 && segments[1] == 0x0db8)
        || (segments[0] == 0x3fff && (segments[1] & 0xf000) == 0)
    {
        return false;
    }
    // 2002::/16 (6to4, RFC 3056: embeds IPv4 in segments[1..=2])
    if segments[0] == 0x2002 {
        let v4 = Ipv4Addr::new(
            (segments[1] >> 8) as u8,
            segments[1] as u8,
            (segments[2] >> 8) as u8,
            segments[2] as u8,
        );
        return is_public_ipv4(v4);
    }
    // fc00::/7 (Unique Local Addresses, RFC 4193; includes AWS EC2 IMDS fd00:ec2::254)
    if (segments[0] & 0xfe00) == 0xfc00 {
        return false;
    }
    // fec0::/10 (Deprecated Site-Local, RFC 3879)
    if (segments[0] & 0xffc0) == 0xfec0 {
        return false;
    }
    true
}

fn is_blocked_hostname(host: &str) -> bool {
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    lower.is_empty()
        || lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.ends_with(".local")
        || lower == "metadata.google.internal"
}

fn is_local_endpoint(url: &reqwest::Url) -> bool {
    let Some(raw_host) = url.host_str() else {
        return false;
    };
    let host = raw_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host);
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    lower == "localhost"
        || lower.ends_with(".localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn validate_public_url(url: &reqwest::Url) -> Result<(), String> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err("url must be an absolute http or https URL.".into());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("url must not contain embedded credentials.".into());
    }
    let raw_host = url
        .host_str()
        .ok_or_else(|| "url must include a valid host.".to_owned())?;
    let host = raw_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(raw_host);
    if let Ok(ip) = host.parse::<IpAddr>() {
        if !is_public_ip(ip) {
            return Err(format!("refusing to connect to non-public IP address {ip}"));
        }
        return Ok(());
    }
    if raw_host.starts_with('[') || is_blocked_hostname(host) {
        return Err(format!("refusing to connect to non-public host {raw_host}"));
    }
    Ok(())
}

/// DNS resolver that rejects any hostname resolving to a non-public IP address, eliminating
/// time-of-check/time-of-use DNS rebinding windows.
struct PublicDnsResolver;

impl reqwest::dns::Resolve for PublicDnsResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let raw = name.as_str().to_owned();
        Box::pin(async move {
            let host = raw
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(&raw);
            if let Ok(ip) = host.parse::<IpAddr>() {
                if !is_public_ip(ip) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("refusing to connect to non-public IP address {ip}"),
                    )
                    .into());
                }
                let addrs: reqwest::dns::Addrs = Box::new(std::iter::once(SocketAddr::new(ip, 0)));
                return Ok(addrs);
            }
            if is_blocked_hostname(host) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("refusing to connect to non-public host {host}"),
                )
                .into());
            }
            let resolved: Vec<SocketAddr> = tokio::net::lookup_host((host, 0)).await?.collect();
            if resolved.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no addresses resolved for {host}"),
                )
                .into());
            }
            for addr in &resolved {
                if !is_public_ip(addr.ip()) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!(
                            "refusing to connect to {host}: resolved to non-public IP {}",
                            addr.ip()
                        ),
                    )
                    .into());
                }
            }
            let addrs: reqwest::dns::Addrs = Box::new(resolved.into_iter());
            Ok(addrs)
        })
    }
}

fn public_client() -> Result<&'static reqwest::Client, String> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client);
    }
    let built = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(PublicDnsResolver))
        .user_agent(USER_AGENT)
        .build()
        .map_err(|error| format!("cannot create an HTTP client: {error}"))?;
    let _ = CLIENT.set(built);
    CLIENT
        .get()
        .ok_or_else(|| "cannot initialize HTTP client".into())
}

fn searxng_client() -> Result<&'static reqwest::Client, String> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client);
    }
    let built = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent(USER_AGENT)
        .build()
        .map_err(|error| format!("cannot create an HTTP client: {error}"))?;
    let _ = CLIENT.set(built);
    CLIENT
        .get()
        .ok_or_else(|| "cannot initialize HTTP client".into())
}

fn is_supported_text_content_type(content_type: &str) -> bool {
    let essence = content_type.split(';').next().unwrap_or("").trim();
    essence.is_empty()
        || essence.contains("html")
        || essence.starts_with("text/")
        || [
            "json",
            "xml",
            "javascript",
            "ecmascript",
            "typescript",
            "yaml",
            "toml",
            "x-sh",
            "shellscript",
            "csv",
            "markdown",
        ]
        .iter()
        .any(|token| essence.contains(token))
}

fn truncate_text_chars(text: &str, max_chars: usize) -> String {
    match text.char_indices().nth(max_chars) {
        Some((byte_idx, _)) => format!(
            "{}\n… content truncated at {max_chars} characters",
            &text[..byte_idx]
        ),
        None => text.to_owned(),
    }
}

async fn read_bounded_body(
    response: &mut reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = max_bytes.saturating_sub(body.len());
                if chunk.len() > remaining {
                    body.extend_from_slice(&chunk[..remaining]);
                    break;
                }
                body.extend_from_slice(&chunk);
                if body.len() >= max_bytes {
                    break;
                }
            }
            Ok(None) => break,
            Err(error) => return Err(format!("reading the response failed: {error}")),
        }
    }
    Ok(body)
}

/// Fetches `url` and returns readable text. Failures are returned as `Error:` text.
pub async fn fetch(url: &str) -> String {
    fetch_cancellable(url, std::future::pending()).await
}

/// Fetches `url` with cooperative cancellation support.
pub async fn fetch_cancellable(url: &str, cancelled: impl Future<Output = ()>) -> String {
    tokio::pin!(cancelled);
    tokio::select! {
        biased;
        () = &mut cancelled => "Error: request was cancelled.".into(),
        output = fetch_inner(url) => output,
    }
}

async fn fetch_inner(url: &str) -> String {
    let mut current = match reqwest::Url::parse(url.trim()) {
        Ok(parsed) => parsed,
        Err(_) => return "Error: url must be an absolute http or https URL.".into(),
    };
    if let Err(reason) = validate_public_url(&current) {
        return format!("Error: {reason}");
    }
    let client = match public_client() {
        Ok(client) => client,
        Err(error) => return format!("Error: {error}"),
    };

    let mut response = {
        let mut hops = 0usize;
        loop {
            let resp = match client.get(current.clone()).send().await {
                Ok(resp) => resp,
                Err(error) => return format!("Error: request failed: {error}"),
            };
            let status = resp.status();
            if matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308) {
                if hops >= MAX_REDIRECTS {
                    return format!("Error: too many redirects (maximum {MAX_REDIRECTS}).");
                }
                let Some(location) = resp
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|value| value.to_str().ok())
                else {
                    return format!("Error: HTTP {status} redirect without a Location header.");
                };
                current = match current.join(location) {
                    Ok(next) => next,
                    Err(error) => {
                        return format!("Error: invalid redirect Location {location}: {error}");
                    }
                };
                if let Err(reason) = validate_public_url(&current) {
                    return format!("Error: redirect blocked: {reason}");
                }
                hops += 1;
                continue;
            }
            break resp;
        }
    };

    let status = response.status();
    if !status.is_success() {
        return format!("Error: HTTP {status}");
    }

    let kind = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let essence = kind.split(';').next().unwrap_or("").trim();
    if !is_supported_text_content_type(&kind) {
        return format!("Error: unsupported content type {kind}");
    }

    let body = match read_bounded_body(&mut response, MAX_BODY_BYTES).await {
        Ok(body) => body,
        Err(error) => return format!("Error: {error}"),
    };
    if essence.is_empty() && body.contains(&0) {
        return "Error: response appears to be binary data (missing text Content-Type).".into();
    }

    let text = if essence.contains("html") {
        let raw_html = String::from_utf8_lossy(&body);
        if status.as_u16() == 202 || is_explicit_challenge_gate(&raw_html) {
            return "Error: the target page presented an anti-bot or CAPTCHA challenge and cannot be fetched automatically.".into();
        }
        html2text::from_read(body.as_slice(), 100).unwrap_or_else(|_| raw_html.into_owned())
    } else {
        String::from_utf8_lossy(&body).into_owned()
    };

    truncate_text_chars(&text, MAX_TEXT_CHARS)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SearchResult {
    title: String,
    url: String,
    snippet: String,
}

/// Searches the web for `query` and returns formatted results.
pub async fn search(query: &str, max_results: Option<usize>) -> String {
    search_cancellable(query, max_results, std::future::pending()).await
}

/// Searches the web for `query` with cooperative cancellation support.
pub async fn search_cancellable(
    query: &str,
    max_results: Option<usize>,
    cancelled: impl Future<Output = ()>,
) -> String {
    tokio::pin!(cancelled);
    tokio::select! {
        biased;
        () = &mut cancelled => "Error: search was cancelled.".into(),
        output = search_inner(query, max_results) => output,
    }
}

async fn search_inner(query: &str, max_results: Option<usize>) -> String {
    let query = query.trim();
    if query.is_empty() {
        return "Error: query must not be empty.".into();
    }
    let limit = max_results
        .unwrap_or(DEFAULT_SEARCH_RESULTS)
        .clamp(1, MAX_SEARCH_RESULTS);

    if let Some(key) = non_empty_env("BRAVE_API_KEY") {
        return match search_brave(&key, query, limit).await {
            Ok(results) => format_search_results(query, &results),
            Err(error) => format!("Error: {error}"),
        };
    }
    if let Some(key) = non_empty_env("TAVILY_API_KEY") {
        return match search_tavily(&key, query, limit).await {
            Ok(results) => format_search_results(query, &results),
            Err(error) => format!("Error: {error}"),
        };
    }
    if let Some(base_url) = non_empty_env("SEARXNG_URL") {
        return match search_searxng(&base_url, query, limit).await {
            Ok(results) => format_search_results(query, &results),
            Err(error) => format!("Error: {error}"),
        };
    }

    match search_duckduckgo(query, limit).await {
        Ok(results) => format_search_results(query, &results),
        Err(error) => format!("Error: {error}"),
    }
}

fn non_empty_env(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty())
}

async fn search_brave(
    api_key: &str,
    query: &str,
    limit: usize,
) -> Result<Vec<SearchResult>, String> {
    let client = public_client()?;
    let mut response = client
        .get("https://api.search.brave.com/res/v1/web/search")
        .header(reqwest::header::ACCEPT, "application/json")
        .header("X-Subscription-Token", api_key)
        .query(&[("q", query), ("count", &limit.to_string())])
        .send()
        .await
        .map_err(|error| format!("Brave search request failed: {error}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("Brave search failed with HTTP {status}"));
    }
    let body = read_bounded_body(&mut response, MAX_BODY_BYTES).await?;
    let payload: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|error| format!("invalid Brave search JSON: {error}"))?;
    let mut results = Vec::new();
    if let Some(items) = payload["web"]["results"].as_array() {
        for item in items.iter().take(limit) {
            let Some(url) = item["url"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let title = clean_html_fragment(item["title"].as_str().unwrap_or(""));
            let snippet = clean_html_fragment(item["description"].as_str().unwrap_or(""));
            results.push(SearchResult {
                title,
                url: url.to_owned(),
                snippet: truncate_snippet(&snippet),
            });
        }
    }
    Ok(results)
}

async fn search_tavily(
    api_key: &str,
    query: &str,
    limit: usize,
) -> Result<Vec<SearchResult>, String> {
    let client = public_client()?;
    let payload = serde_json::json!({
        "api_key": api_key,
        "query": query,
        "max_results": limit,
        "search_depth": "basic",
        "include_answer": false,
    });
    let mut response = client
        .post("https://api.tavily.com/search")
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {api_key}"))
        .json(&payload)
        .send()
        .await
        .map_err(|error| format!("Tavily search request failed: {error}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("Tavily search failed with HTTP {status}"));
    }
    let body = read_bounded_body(&mut response, MAX_BODY_BYTES).await?;
    let json: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|error| format!("invalid Tavily search JSON: {error}"))?;
    let mut results = Vec::new();
    if let Some(items) = json["results"].as_array() {
        for item in items.iter().take(limit) {
            let Some(url) = item["url"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let title = clean_html_fragment(item["title"].as_str().unwrap_or(""));
            let snippet = clean_html_fragment(item["content"].as_str().unwrap_or(""));
            results.push(SearchResult {
                title,
                url: url.to_owned(),
                snippet: truncate_snippet(&snippet),
            });
        }
    }
    Ok(results)
}

async fn search_searxng(
    base_url: &str,
    query: &str,
    limit: usize,
) -> Result<Vec<SearchResult>, String> {
    let mut url = reqwest::Url::parse(base_url.trim())
        .map_err(|error| format!("invalid SEARXNG_URL: {error}"))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("SEARXNG_URL must use http or https".into());
    }
    if url.path().is_empty() || url.path() == "/" {
        url.set_path("/search");
    }
    url.query_pairs_mut()
        .append_pair("q", query)
        .append_pair("format", "json");

    let client = if is_local_endpoint(&url) {
        searxng_client()?
    } else {
        validate_public_url(&url)?;
        public_client()?
    };
    let mut response = client
        .get(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|error| format!("SearXNG search request failed: {error}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("SearXNG search failed with HTTP {status}"));
    }
    let body = read_bounded_body(&mut response, MAX_BODY_BYTES).await?;
    let json: serde_json::Value =
        serde_json::from_slice(&body).map_err(|error| format!("invalid SearXNG JSON: {error}"))?;
    let mut results = Vec::new();
    if let Some(items) = json["results"].as_array() {
        for item in items.iter().take(limit) {
            let Some(url) = item["url"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let title = clean_html_fragment(item["title"].as_str().unwrap_or(""));
            let raw_snippet = item["content"]
                .as_str()
                .or_else(|| item["snippet"].as_str())
                .unwrap_or("");
            let snippet = clean_html_fragment(raw_snippet);
            results.push(SearchResult {
                title,
                url: url.to_owned(),
                snippet: truncate_snippet(&snippet),
            });
        }
    }
    Ok(results)
}

const DDG_CHALLENGE_MESSAGE: &str = "DuckDuckGo rate-limited or challenged this automated search request. \
Configure BRAVE_API_KEY, TAVILY_API_KEY, or SEARXNG_URL to use an official search API.";

async fn search_duckduckgo(query: &str, limit: usize) -> Result<Vec<SearchResult>, String> {
    let client = public_client()?;
    let endpoint = reqwest::Url::parse("https://html.duckduckgo.com/html/")
        .map_err(|error| error.to_string())?;
    validate_public_url(&endpoint)?;

    let mut response = client
        .post(endpoint)
        .header(reqwest::header::ACCEPT, "text/html")
        .form(&[("q", query)])
        .send()
        .await
        .map_err(|error| format!("DuckDuckGo search request failed: {error}"))?;

    let status = response.status();
    if matches!(status.as_u16(), 202 | 403 | 429 | 503) {
        return Err(format!("{DDG_CHALLENGE_MESSAGE} (HTTP {status})"));
    }
    if !status.is_success() {
        return Err(format!("DuckDuckGo search failed with HTTP {status}"));
    }

    let body = read_bounded_body(&mut response, MAX_BODY_BYTES).await?;
    let html = String::from_utf8_lossy(&body);
    if is_ddg_challenge(&html) {
        return Err(DDG_CHALLENGE_MESSAGE.into());
    }
    Ok(parse_ddg_html(&html, limit))
}

fn is_explicit_challenge_gate(html: &str) -> bool {
    let lower = html.to_ascii_lowercase();
    (lower.contains("cf-turnstile")
        || lower.contains("challenge-platform")
        || lower.contains("verify you are human"))
        && lower.len() < 32_768
}

fn is_ddg_challenge(html: &str) -> bool {
    let lower = html.to_ascii_lowercase();
    if lower.contains("anomaly-modal")
        || lower.contains("cc=botnet")
        || lower.contains("bots use duckduckgo")
        || lower.contains("id=\"challenge-form\"")
    {
        return true;
    }
    !lower.contains("result__a")
        && (lower.contains("captcha")
            || lower.contains("cf-turnstile")
            || lower.contains("g-recaptcha")
            || lower.contains("hcaptcha")
            || lower.contains("verify you are human"))
}

fn parse_ddg_html(html: &str, limit: usize) -> Vec<SearchResult> {
    static ANCHOR_RE: OnceLock<Regex> = OnceLock::new();
    static SNIPPET_RE: OnceLock<Regex> = OnceLock::new();

    let anchor_re = ANCHOR_RE
        .get_or_init(|| Regex::new(r"(?is)<a\b([^>]*)>(.*?)</a>").expect("valid anchor regex"));
    let snippet_re = SNIPPET_RE.get_or_init(|| {
        Regex::new(r"(?is)<(?:a|div|span)\b([^>]*)>(.*?)</(?:a|div|span)>")
            .expect("valid snippet regex")
    });

    let result_anchors: Vec<(usize, usize, String, String)> = anchor_re
        .captures_iter(html)
        .filter_map(|cap| {
            let full = cap.get(0)?;
            let attrs = cap.get(1)?.as_str();
            if !has_html_class(attrs, "result__a") {
                return None;
            }
            let href = extract_html_attr(attrs, "href")?;
            let title_html = cap.get(2)?.as_str();
            Some((
                full.start(),
                full.end(),
                href,
                clean_html_fragment(title_html),
            ))
        })
        .collect();

    let mut results = Vec::new();
    for (idx, (_, end_pos, raw_href, title)) in result_anchors.iter().enumerate() {
        if results.len() >= limit {
            break;
        }
        let Some(url) = unwrap_ddg_url(raw_href) else {
            continue;
        };
        if results
            .iter()
            .any(|existing: &SearchResult| existing.url == url)
        {
            continue;
        }
        let next_start = result_anchors
            .get(idx + 1)
            .map(|(start, _, _, _)| *start)
            .unwrap_or(html.len());
        let window_end = next_start.min(end_pos.saturating_add(4096)).min(html.len());
        let window = &html[*end_pos..window_end];
        let snippet = snippet_re
            .captures_iter(window)
            .find_map(|cap| {
                let attrs = cap.get(1)?.as_str();
                if has_html_class(attrs, "result__snippet") {
                    Some(clean_html_fragment(cap.get(2)?.as_str()))
                } else {
                    None
                }
            })
            .unwrap_or_default();

        results.push(SearchResult {
            title: title.clone(),
            url,
            snippet: truncate_snippet(&snippet),
        });
    }
    results
}

fn unwrap_ddg_url(raw_href: &str) -> Option<String> {
    let decoded_href = decode_html_entities(raw_href.trim());
    if decoded_href.is_empty() || decoded_href.contains("/y.js") {
        return None;
    }
    let base = reqwest::Url::parse("https://duckduckgo.com").ok()?;
    let parsed = base.join(&decoded_href).ok()?;
    if let Some(host) = parsed.host_str()
        && (host == "duckduckgo.com" || host.ends_with(".duckduckgo.com"))
    {
        if let Some((_, target)) = parsed.query_pairs().find(|(key, _)| key == "uddg") {
            let target_url = reqwest::Url::parse(target.trim()).ok()?;
            if matches!(target_url.scheme(), "http" | "https") {
                return Some(String::from(target_url));
            }
        }
        return None;
    }
    if matches!(parsed.scheme(), "http" | "https") {
        Some(String::from(parsed))
    } else {
        None
    }
}

fn has_html_class(attrs: &str, wanted: &str) -> bool {
    extract_html_attr(attrs, "class")
        .is_some_and(|classes| classes.split_whitespace().any(|token| token == wanted))
}

fn extract_html_attr(attrs: &str, attr_name: &str) -> Option<String> {
    let bytes = attrs.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        let name_start = i;
        while i < bytes.len()
            && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'-' | b'_' | b':'))
        {
            i += 1;
        }
        if i == name_start {
            i += 1;
            continue;
        }
        let name = &attrs[name_start..i];
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            continue;
        }
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let value = if bytes[i] == b'"' || bytes[i] == b'\'' {
            let quote = bytes[i];
            i += 1;
            let val_start = i;
            while i < bytes.len() && bytes[i] != quote {
                i += 1;
            }
            let slice = &attrs[val_start..i];
            if i < bytes.len() {
                i += 1;
            }
            slice
        } else {
            let val_start = i;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() && bytes[i] != b'>' {
                i += 1;
            }
            &attrs[val_start..i]
        };
        if name.eq_ignore_ascii_case(attr_name) {
            return Some(value.to_owned());
        }
    }
    None
}

fn clean_html_fragment(fragment: &str) -> String {
    static TAG_RE: OnceLock<Regex> = OnceLock::new();
    let tag_re = TAG_RE.get_or_init(|| Regex::new(r"(?s)<[^>]+>").expect("valid tag regex"));
    let stripped = tag_re.replace_all(fragment, " ");
    let decoded = decode_html_entities(&stripped);
    decoded.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn decode_html_entities(input: &str) -> String {
    if !input.contains('&') {
        return input.to_owned();
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        rest = &rest[amp + 1..];
        if let Some(semi) = rest.find(';') {
            let entity = &rest[..semi];
            if entity.len() <= 16
                && let Some(ch) = resolve_html_entity(entity)
            {
                out.push(ch);
                rest = &rest[semi + 1..];
                continue;
            }
        }
        out.push('&');
    }
    out.push_str(rest);
    out
}

fn resolve_html_entity(entity: &str) -> Option<char> {
    match entity {
        "amp" => Some('&'),
        "lt" => Some('<'),
        "gt" => Some('>'),
        "quot" => Some('"'),
        "apos" | "#39" => Some('\''),
        "nbsp" => Some(' '),
        _ => {
            if let Some(hex) = entity
                .strip_prefix("#x")
                .or_else(|| entity.strip_prefix("#X"))
            {
                u32::from_str_radix(hex, 16).ok().and_then(char::from_u32)
            } else if let Some(dec) = entity.strip_prefix('#') {
                dec.parse::<u32>().ok().and_then(char::from_u32)
            } else {
                None
            }
        }
    }
}

fn truncate_snippet(snippet: &str) -> String {
    const MAX_SNIPPET_CHARS: usize = 360;
    match snippet.char_indices().nth(MAX_SNIPPET_CHARS) {
        Some((idx, _)) => format!("{}…", &snippet[..idx]),
        None => snippet.to_owned(),
    }
}

fn format_search_results(query: &str, results: &[SearchResult]) -> String {
    if results.is_empty() {
        return format!("No web search results found for \"{query}\".");
    }
    let mut out = String::new();
    for (index, item) in results.iter().enumerate() {
        if index > 0 {
            out.push('\n');
        }
        let title = if item.title.is_empty() {
            item.url.as_str()
        } else {
            item.title.as_str()
        };
        let _ = writeln!(out, "{}. {title}", index + 1);
        let _ = writeln!(out, "   URL: {}", item.url);
        if !item.snippet.is_empty() {
            let _ = writeln!(out, "   {}", item.snippet);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn rejects_non_http_urls() {
        assert!(fetch("file:///etc/passwd").await.starts_with("Error:"));
        assert!(fetch("not a url").await.starts_with("Error:"));
    }

    #[test]
    fn public_ip_filter_rejects_private_metadata_and_mapped_ranges() {
        for blocked in [
            "127.0.0.1",
            "127.255.255.254",
            "0.0.0.0",
            "0.1.2.3",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.169.254",
            "169.254.0.1",
            "100.64.0.1",
            "100.100.100.200",
            "100.127.255.254",
            "192.0.0.1",
            "192.0.2.1",
            "198.51.100.1",
            "203.0.113.1",
            "198.18.0.1",
            "198.19.255.254",
            "224.0.0.1",
            "240.0.0.1",
            "255.255.255.255",
            "::1",
            "::",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.1",
            "fe80::1",
            "fec0::1",
            "fc00::1",
            "fd00:ec2::254",
            "ff02::1",
            "2001:db8::1",
            "2001:2::1",
            "2001::1",
            "2002:7f00:1::",
            "64:ff9b::a9fe:a9fe",
            "64:ff9b:1::1",
            "3fff::1",
        ] {
            let ip: IpAddr = blocked.parse().unwrap();
            assert!(
                !is_public_ip(ip),
                "{blocked} must be rejected as non-public"
            );
        }

        for allowed in [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.215.14",
            "172.32.0.1",
            "100.128.0.1",
            "198.20.0.1",
            "::ffff:93.184.215.14",
            "2606:4700:4700::1111",
        ] {
            let ip: IpAddr = allowed.parse().unwrap();
            assert!(is_public_ip(ip), "{allowed} should be permitted as public");
        }
    }

    #[tokio::test]
    async fn ssrf_blocks_loopback_imds_mapped_ipv6_and_private_urls_before_connecting() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        for target in [
            format!("http://127.0.0.1:{}/secret", addr.port()),
            format!("http://localhost:{}/secret", addr.port()),
            "http://169.254.169.254/latest/meta-data/".to_owned(),
            "http://[::ffff:127.0.0.1]/".to_owned(),
            "http://[fd00:ec2::254]/latest/meta-data/".to_owned(),
            "http://10.0.0.1/".to_owned(),
        ] {
            let res = fetch(&target).await;
            assert!(
                res.starts_with("Error:") && res.contains("non-public"),
                "expected SSRF block for {target}, got: {res}"
            );
        }

        // Confirm the loopback listener never received a single TCP connection.
        let accepted = tokio::time::timeout(Duration::from_millis(30), listener.accept()).await;
        assert!(
            accepted.is_err(),
            "SSRF guard allowed a loopback socket connection"
        );
    }

    #[test]
    fn ddg_html_parser_unwraps_uddg_skips_ads_and_detects_challenges() {
        let html = r##"
        <div class="result results_links">
          <a class="result__a" href="//duckduckgo.com/y.js?ad_domain=ad.example.com">Sponsored Ad</a>
          <a class="result__snippet">Buy things</a>
        </div>
        <div class="result results_links">
          <h2 class="result__title">
            <a rel="nofollow" class="result__a" href="//duckduckgo.com/l/?uddg=https%3A%2F%2Fwww.rust-lang.org%2Flearn&amp;rut=1234">
              Learn <b>Rust</b> &amp; Cargo
            </a>
          </h2>
          <a class="result__snippet" href="#">Official Rust documentation &amp; guides.</a>
        </div>
        "##;
        assert!(!is_ddg_challenge(html));
        let results = parse_ddg_html(html, 5);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].title, "Learn Rust & Cargo");
        assert_eq!(results[0].url, "https://www.rust-lang.org/learn");
        assert_eq!(results[0].snippet, "Official Rust documentation & guides.");

        let challenge = r#"<html><body><div class="anomaly-modal">Unfortunately, bots use DuckDuckGo too.</div></body></html>"#;
        assert!(is_ddg_challenge(challenge));
    }

    #[tokio::test]
    async fn searxng_provider_formats_json_results_from_explicit_endpoint() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut req = [0u8; 1024];
            let _ = stream.read(&mut req).await;
            let body = r#"{"results":[{"title":"Rust Book","url":"https://doc.rust-lang.org/book/","content":"The <b>Rust</b> Programming Language."}]}"#;
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        });

        let results = search_searxng(&format!("http://{addr}"), "rust book", 5)
            .await
            .unwrap();
        server.await.unwrap();
        let formatted = format_search_results("rust book", &results);
        assert!(formatted.contains("1. Rust Book"), "{formatted}");
        assert!(formatted.contains("URL: https://doc.rust-lang.org/book/"));
        assert!(formatted.contains("The Rust Programming Language."));
    }

    #[test]
    fn content_types_and_utf8_char_truncation() {
        for supported in [
            "",
            "text/plain; charset=utf-8",
            "text/markdown",
            "application/javascript",
            "application/x-yaml",
            "application/toml",
            "application/x-sh",
            "text/csv",
            "application/markdown",
            "application/json",
            "application/xml",
        ] {
            assert!(is_supported_text_content_type(supported), "{supported}");
        }
        assert!(!is_supported_text_content_type("application/octet-stream"));
        assert!(!is_supported_text_content_type("image/png"));

        let multi = "é🦀中a";
        let truncated = truncate_text_chars(multi, 3);
        assert!(truncated.starts_with("é🦀中\n… content truncated at 3 characters"));
    }
}
