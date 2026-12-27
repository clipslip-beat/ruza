//! Model discovery against custom OpenAI-compatible, Anthropic, Gemini and Ollama endpoints.
//!
//! Credentials are kept strictly in memory for outbound HTTP headers and are never logged,
//! persisted, or included in error messages or JSON reports.

use crate::local::{SUPPORTED_PROVIDERS, key_variable};
use serde::Serialize;
use serde_json::Value;
use std::{collections::HashSet, time::Duration};

/// Maximum response payload read from an upstream model listing endpoint (4 MiB).
const MAX_DISCOVERY_BODY_BYTES: usize = 4 * 1024 * 1024;
/// Network timeout for a single discovery request.
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);
/// Default Anthropic API version header used for `/v1/models`.
const ANTHROPIC_API_VERSION: &str = "2023-06-01";
/// Maximum number of discovered models automatically registered into the interactive catalog.
pub const MAX_AUTO_REGISTERED_MODELS: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DiscoveredModel {
    /// Raw model identifier returned by the upstream endpoint (e.g. `gpt-4o-mini`).
    pub id: String,
    /// Fully qualified `provider/model` identifier ready for `--model` or `config.toml`.
    pub qualified: String,
    /// Provider dialect associated with this model.
    pub provider: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owned_by: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct DiscoveryRequest {
    pub provider: Option<String>,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DiscoveryResult {
    pub provider: String,
    pub base_url: String,
    pub endpoint: String,
    pub models: Vec<DiscoveredModel>,
}

/// Default base URL environment variable for a provider.
pub fn base_url_variable(provider: &str) -> Option<&'static str> {
    match provider {
        "openai" | "openai-chat" | "openai-compatible" => Some("OPENAI_BASE_URL"),
        "anthropic" => Some("ANTHROPIC_BASE_URL"),
        "gemini" => Some("GEMINI_BASE_URL"),
        "deepseek" => Some("DEEPSEEK_BASE_URL"),
        "openrouter" => Some("OPENROUTER_BASE_URL"),
        "ollama" => Some("OLLAMA_API_BASE_URL"),
        "groq" => Some("GROQ_BASE_URL"),
        "mistral" => Some("MISTRAL_BASE_URL"),
        "xai" => Some("XAI_BASE_URL"),
        "minimax" | "minimax-cn" => Some("MINIMAX_ANTHROPIC_API_BASE"),
        _ => None,
    }
}

/// Built-in default upstream base URL for a known provider when no custom URL is supplied.
pub fn default_base_url(provider: &str) -> Option<&'static str> {
    match provider {
        "openai" | "openai-chat" => Some("https://api.openai.com/v1"),
        "anthropic" => Some("https://api.anthropic.com"),
        "gemini" => Some("https://generativelanguage.googleapis.com"),
        "deepseek" => Some("https://api.deepseek.com/v1"),
        "openrouter" => Some("https://openrouter.ai/api/v1"),
        "ollama" => Some("http://127.0.0.1:11434"),
        "groq" => Some("https://api.groq.com/openai/v1"),
        "mistral" => Some("https://api.mistral.ai/v1"),
        "xai" => Some("https://api.x.ai/v1"),
        "minimax" => Some("https://api.minimax.io/anthropic"),
        "minimax-cn" => Some("https://api.minimaxi.com/anthropic"),
        _ => None,
    }
}

/// Whether `url` points at a local loopback/LAN-local host that may omit an API key.
pub fn is_local_endpoint(url: &str) -> bool {
    let trimmed = url.trim();
    let Some(rest) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let host = if let Some(bracketed) = host_port.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or_default()
    } else {
        host_port.split(':').next().unwrap_or_default()
    };
    let host = host.to_ascii_lowercase();
    host == "localhost"
        || host == "::1"
        || host == "0.0.0.0"
        || host == "host.docker.internal"
        || host.starts_with("127.")
        || host.ends_with(".localhost")
        || host.ends_with(".local")
}

/// Validates and normalizes an upstream base URL while rejecting embedded credentials.
pub fn validate_base_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err("base_url must not be empty".into());
    }
    let parsed = reqwest::Url::parse(trimmed)
        .map_err(|error| format!("invalid base_url {trimmed:?}: {error}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!(
            "unsupported base_url scheme {:?}; use http:// or https://",
            parsed.scheme()
        ));
    }
    if parsed.host_str().is_none() {
        return Err(format!("base_url {trimmed:?} has no host"));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(
            "base_url must not embed credentials; pass the API key via environment variable or --api-key"
                .into(),
        );
    }
    Ok(trimmed.to_owned())
}

/// Resolves the target provider and base URL for discovery without making network calls.
pub fn resolve_discovery_target(
    request: &DiscoveryRequest,
) -> Result<(String, String, Option<String>), String> {
    let explicit_base = request
        .base_url
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    let provider = if let Some(explicit) = request
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if !SUPPORTED_PROVIDERS.contains(&explicit) {
            return Err(format!(
                "unsupported provider {explicit}; supported providers: {}",
                SUPPORTED_PROVIDERS.join(", ")
            ));
        }
        explicit.to_owned()
    } else if let Some(url) = &explicit_base {
        infer_provider_from_url(url).to_owned()
    } else if let Some((provider, _)) = infer_provider_from_env() {
        provider.to_owned()
    } else {
        return Err(
            "cannot determine provider for model discovery; pass --base-url, --provider, or export a provider API key"
                .into(),
        );
    };

    let base_url = explicit_base
        .or_else(|| {
            base_url_variable(&provider)
                .and_then(|var| std::env::var(var).ok())
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        })
        .or_else(|| default_base_url(&provider).map(str::to_owned))
        .ok_or_else(|| {
            format!("provider {provider} requires --base-url, RUZA_BASE_URL, or OPENAI_BASE_URL")
        })?;
    let base_url = validate_base_url(&base_url)?;

    let api_key = resolve_discovery_key(&provider, request.api_key.as_deref());
    let keyless_ok = provider == "ollama"
        || (matches!(provider.as_str(), "openai-compatible" | "openai-chat")
            && is_local_endpoint(&base_url));
    if api_key.is_none() && !keyless_ok {
        let hint = key_variable(&provider).unwrap_or("RUZA_API_KEY");
        return Err(format!(
            "{hint} or RUZA_API_KEY is not set (or pass --api-key) to query models from {base_url}"
        ));
    }

    Ok((provider, base_url, api_key))
}

/// Checks whether automatic model discovery can be attempted from the current arguments/config/env.
pub fn has_auto_discovery_hint(
    explicit_model: Option<&str>,
    explicit_base_url: Option<&str>,
) -> bool {
    if let Some(model) = explicit_model.map(str::trim).filter(|m| !m.is_empty()) {
        return is_auto_model_spec(model);
    }
    if explicit_base_url.is_some_and(|u| !u.trim().is_empty()) {
        return true;
    }
    [
        "OPENAI_BASE_URL",
        "ANTHROPIC_BASE_URL",
        "OLLAMA_API_BASE_URL",
        "DEEPSEEK_BASE_URL",
        "OPENROUTER_BASE_URL",
        "GEMINI_BASE_URL",
    ]
    .iter()
    .any(|var| {
        std::env::var(var)
            .ok()
            .is_some_and(|v| !v.trim().is_empty())
    })
}

/// Whether a `--model` / `config.toml` model value requests auto-discovery (`auto` or `<provider>/auto`).
pub fn is_auto_model_spec(model: &str) -> bool {
    let trimmed = model.trim();
    if trimmed.eq_ignore_ascii_case("auto") {
        return true;
    }
    matches!(trimmed.split_once('/'), Some((_, name)) if name.eq_ignore_ascii_case("auto"))
}

/// Extracts an explicit provider from `<provider>/auto` or `<provider>/<model>`.
pub fn provider_from_model_spec(model: &str) -> Option<&str> {
    let trimmed = model.trim();
    if trimmed.eq_ignore_ascii_case("auto") {
        return None;
    }
    trimmed
        .split_once('/')
        .map(|(provider, _)| provider)
        .filter(|provider| !provider.is_empty())
}

fn infer_provider_from_url(url: &str) -> &'static str {
    if let Ok(parsed) = reqwest::Url::parse(url.trim()) {
        if parsed.port() == Some(11434) {
            return "ollama";
        }
        if let Some(host) = parsed.host_str() {
            let host = host.to_ascii_lowercase();
            if host.contains("anthropic") {
                return "anthropic";
            }
            if host.contains("generativelanguage.googleapis.com") {
                return "gemini";
            }
        }
    }
    "openai-compatible"
}

fn infer_provider_from_env() -> Option<(&'static str, Option<String>)> {
    let url_candidates = [
        ("openai-compatible", "OPENAI_BASE_URL"),
        ("anthropic", "ANTHROPIC_BASE_URL"),
        ("ollama", "OLLAMA_API_BASE_URL"),
        ("deepseek", "DEEPSEEK_BASE_URL"),
        ("openrouter", "OPENROUTER_BASE_URL"),
        ("gemini", "GEMINI_BASE_URL"),
        ("groq", "GROQ_BASE_URL"),
        ("mistral", "MISTRAL_BASE_URL"),
        ("xai", "XAI_BASE_URL"),
    ];
    for (provider, var) in url_candidates {
        if let Ok(value) = std::env::var(var)
            && !value.trim().is_empty()
        {
            return Some((provider, Some(value.trim().to_owned())));
        }
    }
    let key_candidates = [
        ("openai", "OPENAI_API_KEY"),
        ("anthropic", "ANTHROPIC_API_KEY"),
        ("gemini", "GEMINI_API_KEY"),
        ("deepseek", "DEEPSEEK_API_KEY"),
        ("openrouter", "OPENROUTER_API_KEY"),
        ("groq", "GROQ_API_KEY"),
        ("mistral", "MISTRAL_API_KEY"),
        ("xai", "XAI_API_KEY"),
    ];
    for (provider, var) in key_candidates {
        if let Ok(value) = std::env::var(var)
            && !value.trim().is_empty()
        {
            return Some((provider, None));
        }
    }
    None
}

fn resolve_discovery_key(provider: &str, explicit: Option<&str>) -> Option<String> {
    if let Some(key) = explicit.map(str::trim).filter(|value| !value.is_empty()) {
        return Some(key.to_owned());
    }
    if let Some(var) = key_variable(provider)
        && let Ok(value) = std::env::var(var)
        && !value.trim().is_empty()
    {
        return Some(value);
    }
    std::env::var("RUZA_API_KEY")
        .ok()
        .filter(|value| !value.trim().is_empty())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dialect {
    OpenAi,
    Anthropic,
    Gemini,
    Ollama,
}

fn dialect_for(provider: &str) -> Dialect {
    match provider {
        "anthropic" | "minimax" | "minimax-cn" => Dialect::Anthropic,
        "gemini" => Dialect::Gemini,
        "ollama" => Dialect::Ollama,
        _ => Dialect::OpenAi,
    }
}

fn candidate_endpoints(dialect: Dialect, base_url: &str) -> Vec<(String, Dialect)> {
    let base = base_url.trim_end_matches('/');
    match dialect {
        Dialect::OpenAi => {
            let mut urls = vec![(format!("{base}/models"), Dialect::OpenAi)];
            if !base.ends_with("/v1") && !base.ends_with("/v1beta") {
                urls.push((format!("{base}/v1/models"), Dialect::OpenAi));
            }
            urls
        }
        Dialect::Anthropic => {
            if base.ends_with("/v1") {
                vec![(format!("{base}/models"), Dialect::Anthropic)]
            } else {
                vec![
                    (format!("{base}/v1/models"), Dialect::Anthropic),
                    (format!("{base}/models"), Dialect::Anthropic),
                ]
            }
        }
        Dialect::Gemini => {
            if base.ends_with("/v1beta") || base.ends_with("/v1") {
                vec![(format!("{base}/models"), Dialect::Gemini)]
            } else {
                vec![(format!("{base}/v1beta/models"), Dialect::Gemini)]
            }
        }
        Dialect::Ollama => {
            if let Some(root) = base.strip_suffix("/v1") {
                vec![
                    (format!("{base}/models"), Dialect::OpenAi),
                    (format!("{root}/api/tags"), Dialect::Ollama),
                ]
            } else {
                vec![
                    (format!("{base}/api/tags"), Dialect::Ollama),
                    (format!("{base}/v1/models"), Dialect::OpenAi),
                ]
            }
        }
    }
}

/// Fetches available models from the resolved provider endpoint.
pub async fn discover(request: &DiscoveryRequest) -> Result<DiscoveryResult, String> {
    let (provider, base_url, api_key) = resolve_discovery_target(request)?;
    let client = reqwest::Client::builder()
        .timeout(DISCOVERY_TIMEOUT)
        .build()
        .map_err(|error| format!("cannot build HTTP client for model discovery: {error}"))?;

    let endpoints = candidate_endpoints(dialect_for(&provider), &base_url);
    let mut last_error: Option<String> = None;

    for (index, (endpoint, wire_dialect)) in endpoints.iter().enumerate() {
        let mut req = client.get(endpoint).header("accept", "application/json");
        if let Some(key) = api_key.as_deref() {
            match wire_dialect {
                Dialect::Anthropic => {
                    req = req
                        .header("x-api-key", key)
                        .header("anthropic-version", ANTHROPIC_API_VERSION);
                }
                Dialect::Gemini => {
                    req = req.header("x-goog-api-key", key);
                }
                Dialect::OpenAi | Dialect::Ollama => {
                    req = req.bearer_auth(key);
                }
            }
        } else if *wire_dialect == Dialect::Anthropic {
            req = req.header("anthropic-version", ANTHROPIC_API_VERSION);
        }

        let response = match req.send().await {
            Ok(response) => response,
            Err(error) => {
                let message = format!("request to {endpoint} failed: {}", sanitize_error(error));
                last_error = Some(message);
                continue;
            }
        };

        let status = response.status();
        let body = read_bounded_body(response, endpoint).await?;

        if status.is_success() {
            let parsed: Value = serde_json::from_slice(&body)
                .map_err(|error| format!("endpoint {endpoint} returned invalid JSON: {error}"))?;
            let models = parse_models(&provider, *wire_dialect, &parsed)?;
            let api_base_url = resolved_api_base_url(dialect_for(&provider), endpoint, &base_url);
            return Ok(DiscoveryResult {
                provider,
                base_url: api_base_url,
                endpoint: endpoint.clone(),
                models,
            });
        }

        let detail = extract_error_detail(&body);
        let message = if detail.is_empty() {
            format!("endpoint {endpoint} returned HTTP {}", status.as_u16())
        } else {
            format!(
                "endpoint {endpoint} returned HTTP {}: {detail}",
                status.as_u16()
            )
        };
        let try_fallback = matches!(status.as_u16(), 404 | 405) && index + 1 < endpoints.len();
        last_error = Some(message);
        if !try_fallback {
            break;
        }
    }

    Err(last_error.unwrap_or_else(|| format!("model discovery failed for {base_url}")))
}

fn resolved_api_base_url(dialect: Dialect, endpoint: &str, fallback: &str) -> String {
    let trimmed = endpoint.trim_end_matches('/');
    let resolved = match dialect {
        // OpenAI-compatible completion clients append `/chat/completions` directly to `base_url`,
        // so when discovery fell back from `/models` to `/v1/models`, keep the `/v1` suffix.
        Dialect::OpenAi => trimmed.strip_suffix("/models"),
        // Anthropic, Gemini and Ollama clients append their own API prefix (`/v1/messages`,
        // `/v1beta/models/...`, `/v1/chat/completions`), so normalize back to the API root.
        Dialect::Anthropic => trimmed
            .strip_suffix("/v1/models")
            .or_else(|| trimmed.strip_suffix("/models")),
        Dialect::Gemini => trimmed
            .strip_suffix("/v1beta/models")
            .or_else(|| trimmed.strip_suffix("/v1/models"))
            .or_else(|| trimmed.strip_suffix("/models")),
        Dialect::Ollama => trimmed
            .strip_suffix("/api/tags")
            .or_else(|| trimmed.strip_suffix("/v1/models"))
            .or_else(|| trimmed.strip_suffix("/models")),
    };
    resolved
        .filter(|value| !value.is_empty())
        .unwrap_or(fallback)
        .to_owned()
}

async fn read_bounded_body(
    mut response: reqwest::Response,
    endpoint: &str,
) -> Result<Vec<u8>, String> {
    if let Some(len) = response.content_length()
        && len as usize > MAX_DISCOVERY_BODY_BYTES
    {
        return Err(format!(
            "endpoint {endpoint} returned a response larger than {} bytes",
            MAX_DISCOVERY_BODY_BYTES
        ));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| {
        format!(
            "failed reading response from {endpoint}: {}",
            sanitize_error(error)
        )
    })? {
        if bytes.len().saturating_add(chunk.len()) > MAX_DISCOVERY_BODY_BYTES {
            return Err(format!(
                "endpoint {endpoint} returned a response larger than {} bytes",
                MAX_DISCOVERY_BODY_BYTES
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn sanitize_error(error: reqwest::Error) -> String {
    error.without_url().to_string()
}

fn extract_error_detail(body: &[u8]) -> String {
    if let Ok(value) = serde_json::from_slice::<Value>(body)
        && let Some(message) = value["error"]["message"]
            .as_str()
            .or_else(|| value["error"].as_str())
            .or_else(|| value["message"].as_str())
            .or_else(|| value["detail"].as_str())
    {
        return truncate(message.trim(), 200);
    }
    let text = String::from_utf8_lossy(body);
    truncate(text.trim(), 200)
}

fn truncate(text: &str, max_chars: usize) -> String {
    let single_line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.chars().count() > max_chars {
        let cut: String = single_line.chars().take(max_chars).collect();
        format!("{cut}…")
    } else {
        single_line
    }
}

fn parse_models(
    provider: &str,
    dialect: Dialect,
    payload: &Value,
) -> Result<Vec<DiscoveredModel>, String> {
    let items: &[Value] = if let Some(data) = payload.get("data").and_then(Value::as_array) {
        data
    } else if let Some(models) = payload.get("models").and_then(Value::as_array) {
        models
    } else if let Some(root) = payload.as_array() {
        root
    } else {
        return Err(
            "unexpected model list response format (expected JSON object with `data` or `models` array)"
                .into(),
        );
    };

    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let raw_id = match item {
            Value::String(text) => Some(text.as_str()),
            Value::Object(_) => match dialect {
                Dialect::Gemini => item["name"].as_str().or_else(|| item["id"].as_str()),
                Dialect::Ollama => item["model"]
                    .as_str()
                    .or_else(|| item["name"].as_str())
                    .or_else(|| item["id"].as_str()),
                Dialect::OpenAi | Dialect::Anthropic => item["id"]
                    .as_str()
                    .or_else(|| item["model"].as_str())
                    .or_else(|| item["name"].as_str()),
            },
            _ => None,
        };
        let Some(raw_id) = raw_id.map(str::trim).filter(|id| !id.is_empty()) else {
            continue;
        };
        let id = if dialect == Dialect::Gemini {
            raw_id.strip_prefix("models/").unwrap_or(raw_id)
        } else {
            raw_id
        };
        if id.is_empty() || !seen.insert(id.to_owned()) {
            continue;
        }
        let name = item
            .get("display_name")
            .or_else(|| item.get("displayName"))
            .or_else(|| item.get("name"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|label| !label.is_empty() && *label != id && *label != raw_id)
            .map(str::to_owned);
        let owned_by = item
            .get("owned_by")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|owner| !owner.is_empty())
            .map(str::to_owned);
        out.push(DiscoveredModel {
            id: id.to_owned(),
            qualified: format!("{provider}/{id}"),
            provider: provider.to_owned(),
            name,
            owned_by,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    async fn spawn_mock_http(
        handler: impl Fn(String, String) -> (u16, String) + Send + Sync + 'static,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = std::sync::Arc::new(handler);
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = handler.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let raw = String::from_utf8_lossy(&buf[..n]).into_owned();
                    let first_line = raw.lines().next().unwrap_or_default();
                    let path = first_line
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or("/")
                        .to_owned();
                    let (status, body) = handler(path, raw);
                    let reason = match status {
                        200 => "OK",
                        401 => "Unauthorized",
                        404 => "Not Found",
                        _ => "Error",
                    };
                    let response = format!(
                        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    #[test]
    fn validate_base_url_rejects_embedded_credentials_and_bad_schemes() {
        assert_eq!(
            validate_base_url("https://api.example.com/v1/").unwrap(),
            "https://api.example.com/v1"
        );
        assert!(validate_base_url("https://user:secret@api.example.com/v1").is_err());
        assert!(validate_base_url("ftp://api.example.com/v1").is_err());
        assert!(validate_base_url("   ").is_err());
    }

    #[test]
    fn auto_model_spec_and_provider_parsing() {
        assert!(is_auto_model_spec("auto"));
        assert!(is_auto_model_spec("openai-compatible/auto"));
        assert!(is_auto_model_spec("ollama/AUTO"));
        assert!(!is_auto_model_spec("openai-compatible/gpt-4o"));
        assert_eq!(provider_from_model_spec("auto"), None);
        assert_eq!(
            provider_from_model_spec("anthropic/auto"),
            Some("anthropic")
        );
    }

    #[tokio::test]
    async fn discovers_openai_compatible_models_with_v1_fallback_and_bearer_auth() {
        let base = spawn_mock_http(|path, headers| {
            let lower = headers.to_ascii_lowercase();
            if !lower.contains("authorization: bearer sk-test-custom") {
                return (401, r#"{"error":{"message":"missing bearer"}}"#.into());
            }
            if path == "/v1/models" {
                (
                    200,
                    r#"{"data":[{"id":"gpt-4o-mini","owned_by":"proxy"},{"id":"claude-sonnet-4","owned_by":"proxy"},{"id":"gpt-4o-mini"}]}"#
                        .into(),
                )
            } else {
                (404, r#"{"error":"not found"}"#.into())
            }
        })
        .await;

        let result = discover(&DiscoveryRequest {
            provider: None,
            base_url: Some(base.clone()),
            api_key: Some("sk-test-custom".into()),
        })
        .await
        .unwrap();

        assert_eq!(result.provider, "openai-compatible");
        assert_eq!(result.base_url, format!("{base}/v1"));
        assert_eq!(result.endpoint, format!("{base}/v1/models"));
        assert_eq!(result.models.len(), 2);
        assert_eq!(result.models[0].qualified, "openai-compatible/gpt-4o-mini");
        assert_eq!(
            result.models[1].qualified,
            "openai-compatible/claude-sonnet-4"
        );
    }

    #[tokio::test]
    async fn discovers_anthropic_gemini_and_ollama_dialects() {
        let anthropic_base = spawn_mock_http(|path, headers| {
            let lower = headers.to_ascii_lowercase();
            if path == "/v1/models"
                && lower.contains("x-api-key: sk-ant-test")
                && lower.contains("anthropic-version: 2023-06-01")
            {
                (
                    200,
                    r#"{"data":[{"id":"claude-sonnet-4-5","display_name":"Claude Sonnet 4.5"}]}"#
                        .into(),
                )
            } else {
                (401, r#"{"error":{"message":"bad auth"}}"#.into())
            }
        })
        .await;
        let ant = discover(&DiscoveryRequest {
            provider: Some("anthropic".into()),
            base_url: Some(anthropic_base),
            api_key: Some("sk-ant-test".into()),
        })
        .await
        .unwrap();
        assert_eq!(ant.models[0].qualified, "anthropic/claude-sonnet-4-5");
        assert_eq!(ant.models[0].name.as_deref(), Some("Claude Sonnet 4.5"));

        let gemini_base = spawn_mock_http(|path, headers| {
            let lower = headers.to_ascii_lowercase();
            if path == "/v1beta/models" && lower.contains("x-goog-api-key: gem-key") {
                (
                    200,
                    r#"{"models":[{"name":"models/gemini-2.5-pro","displayName":"Gemini 2.5 Pro"}]}"#
                        .into(),
                )
            } else {
                (401, "{}".into())
            }
        })
        .await;
        let gem = discover(&DiscoveryRequest {
            provider: Some("gemini".into()),
            base_url: Some(gemini_base),
            api_key: Some("gem-key".into()),
        })
        .await
        .unwrap();
        assert_eq!(gem.models[0].qualified, "gemini/gemini-2.5-pro");
        assert_eq!(gem.models[0].name.as_deref(), Some("Gemini 2.5 Pro"));

        let ollama_base = spawn_mock_http(|path, _| {
            if path == "/api/tags" {
                (
                    200,
                    r#"{"models":[{"name":"qwen3:8b","model":"qwen3:8b"},{"name":"llama3.3:latest"}]}"#
                        .into(),
                )
            } else {
                (404, "{}".into())
            }
        })
        .await;
        let ol = discover(&DiscoveryRequest {
            provider: Some("ollama".into()),
            base_url: Some(ollama_base),
            api_key: None,
        })
        .await
        .unwrap();
        assert_eq!(ol.models.len(), 2);
        assert_eq!(ol.models[0].qualified, "ollama/qwen3:8b");
        assert_eq!(ol.models[1].qualified, "ollama/llama3.3:latest");
    }
}
